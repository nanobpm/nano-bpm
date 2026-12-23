//! Mixed-binary upgrade harness for capability latches (#2052).
//!
//! Runs a REAL 3-node, RF=3 Raft cluster that mixes the previous released
//! server binary (`NANO_UPGRADE_OLD_BIN`, built by
//! `scripts/upgrade-harness.sh` from the newest release tag that predates the
//! latch's capability) with the current build, and checks the latch contract
//! end to end — the property the capability unit tests can only simulate with
//! the current binary:
//!
//! 1. **before the latch** — while any old member is present the latch is never
//!    recorded and the replicas never diverge (the product's own replica-digest
//!    comparison, ADR 0066 #1664, runs between old and new members);
//! 2. **rolling upgrade** — members are replaced one by one; the latch is
//!    recorded only once every member runs the new binary;
//! 3. **recovery** — a member restarted from snapshot + journal on either side
//!    of the latch rejoins without divergence; after the latch EVERY member
//!    (the last-upgraded one included) is restarted in turn and must rejoin
//!    ACTIVE with its log matching the leader prefix and fresh digest claims
//!    still verifying (#2058). Before each of those restarts the harness forces
//!    a journal snapshot on every partition the member journals, grows a journal
//!    tail past it, and asserts the restart restored exactly that snapshot and
//!    replayed the tail;
//! 4. **rollback refusal** — after the latch an old binary started on a
//!    member's data is refused by the cluster with a clear error instead of
//!    silently misapplying the post-latch log.
//!
//! `adhoc_script_tools_survive_a_real_rolling_upgrade` (#3177) runs the same
//! phases for `adhoc-script-tools-v1` with ad-hoc script-tool traffic: the
//! deployment is fenced while an old member remains, a script tool evaluates
//! after the upgrade, and its scope state survives snapshot recovery.
//!
//! `signal_output_staging_survives_a_real_rolling_upgrade` (#4103, RELEASE.md
//! section 1e2) runs them for `signal-output-staging-v1` (cluster version 21):
//! no marked entry while an old member is present, a really oversized signal
//! recipient staged after the upgrade, restart replay, a snapshot install on a
//! member behind the purge point, and refusal by the old binary.
//!
//! Ignored by default: it needs the old binary. Run it through
//! `scripts/upgrade-harness.sh run <outdir>` (nightly workflow
//! `upgrade-harness-nightly.yml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover non-#[test] \
helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nano_server_raft::raft::{FIRST_REGISTRATION_LOG, FIRST_TICK_LOG, HOLD_REGISTRATION_ENV};

const NODES: usize = 3;
const PARTITIONS: u64 = 3;

/// Log line a new member writes when it refuses an old peer because the
/// replicated state already depends on the latched capability
/// (`JoinRejection::MissingFeature`, `src/falcon.rs`).
const REFUSAL: &str = "incompatible peer binary: the cluster's replicated state requires feature";
/// Log line of a replica-digest mismatch (ADR 0066 #1664).
const DIVERGENCE: &str = "REPLICA DIVERGENCE";

fn feature() -> String {
    std::env::var("NANO_UPGRADE_FEATURE").unwrap_or_else(|_| "message-correlation-ack-v1".into())
}

/// The replicated-item envelope field the selected capability's latch stamps
/// (`nano-server-raft` `raft.rs`). An unsupported capability name fails the
/// test instead of silently checking another latch's bit.
fn envelope_field() -> &'static str {
    match feature().as_str() {
        "message-correlation-ack-v1" => "remote_buffered_delivery",
        "message-correlation-ack-v2" => "message_correlation_ack_v2",
        "start-dispatch-ack-v1" => "start_dispatch_ack",
        "adhoc-script-tools-v1" => "adhoc_script_tools",
        "signal-output-staging-v1" => "signal_output_staging",
        other => panic!("unsupported NANO_UPGRADE_FEATURE {other:?}"),
    }
}

/// Whether `bin` (a server binary's bytes) carries the capability literal
/// `feature`. A binary that supports a replicated-command feature embeds its
/// name (it advertises it in `x-nano-cluster-features`); one that predates it
/// cannot contain it.
fn binary_carries_feature(bin: &[u8], feature: &str) -> bool {
    let needle = feature.as_bytes();
    !needle.is_empty() && bin.windows(needle.len()).any(|w| w == needle)
}

/// Precondition of every latch scenario (#2655, #2656, root cause #2691): the
/// old binary must PREDATE the latch under test. When it already ships the
/// feature, every member advertises it from the first boot, the latch commits
/// immediately, and the scenario fails with a misleading safety assertion
/// ("journaled … before the latch committed", "the old binary kept running on
/// post-latch data") instead of naming the real defect: the harness picked
/// the wrong old binary. Checked against the binary itself, independently of
/// how `scripts/upgrade-harness.sh old-ref` selected it.
fn assert_old_binary_predates_feature() {
    let path = Bin::Old.path();
    let bytes = std::fs::read(&path)
        .unwrap_or_else(|e| panic!("cannot read the old binary {}: {e}", path.display()));
    let feature = feature();
    assert!(
        !binary_carries_feature(&bytes, &feature),
        "harness precondition: the old binary {} already ships {feature:?}, so it cannot \
         exercise the latch (the old-ref selection is wrong, not the latch)",
        path.display()
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bin {
    Old,
    New,
}

impl Bin {
    fn path(self) -> PathBuf {
        match self {
            Bin::Old => PathBuf::from(
                std::env::var("NANO_UPGRADE_OLD_BIN")
                    .expect("NANO_UPGRADE_OLD_BIN must name the previous release's server binary"),
            ),
            Bin::New => common::server_bin(),
        }
    }
}

/// One cluster member's fixed identity (port, data dir, log file) across
/// binary swaps.
struct Member {
    id: usize,
    port: u16,
    data: PathBuf,
    child: Option<(Child, Bin)>,
    /// One log file per boot, so assertions can target a single boot.
    boots: Vec<(Bin, PathBuf)>,
}

struct Cluster {
    root: PathBuf,
    nodes: String,
    members: Vec<Member>,
    /// Extra environment every member boots with (scenario-specific knobs).
    extra_env: Vec<(&'static str, String)>,
    /// Extra environment for every member boot (a binary that does not know a
    /// variable ignores it).
    env: Vec<(&'static str, &'static str)>,
}

impl Cluster {
    fn new(name: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::var("NANO_UPGRADE_SCRATCH")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir())
            .join(format!(
                "nano-upgrade-{name}-{}-{nanos}",
                std::process::id()
            ));
        std::fs::create_dir_all(&root).unwrap();
        let ports = ports::reserve_node_ports::<NODES>();
        let nodes = ports
            .iter()
            .map(|p| format!("http://127.0.0.1:{p}"))
            .collect::<Vec<_>>()
            .join(",");
        let members = ports
            .iter()
            .enumerate()
            .map(|(id, &port)| Member {
                id,
                port,
                data: root.join(format!("node{id}")),
                child: None,
                boots: Vec::new(),
            })
            .collect();
        eprintln!("[upgrade] scratch {}", root.display());
        Self {
            root,
            nodes,
            members,
            extra_env: Vec::new(),
            env: Vec::new(),
        }
    }

    fn start(&mut self, id: usize, bin: Bin) {
        let m = &mut self.members[id];
        assert!(m.child.is_none(), "node {id} already running");
        std::fs::create_dir_all(&m.data).unwrap();
        let log = self
            .root
            .join(format!("node{id}-boot{}-{bin:?}.log", m.boots.len()));
        let file = std::fs::File::create(&log).unwrap();
        // The new binary goes through the shared spawn defaults; the old one
        // mirrors them (stdio is redirected to the per-boot log below).
        let mut cmd = match bin {
            Bin::New => common::server_command(),
            Bin::Old => Command::new(bin.path()),
        };
        cmd.env("NANOBPMN_DATA_DIR", &m.data)
            .env("NANOBPMN_NODES", &self.nodes)
            // #2302: a multi-node topology refuses to start without a secret.
            .env("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret")
            // Both binaries share one transport mode. No baseline predating
            // v0.19.0 can be mixed in: v0.19.0 is a recorded upgrade boundary
            // (#2674 moved `/cluster` to the internal port), so
            // scripts/upgrade-harness.sh never selects one for a rolling run.
            .env("NANOBPMN_CLUSTER_TLS", "off")
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPMN_RF", NODES.to_string())
            .env("NANOBPMN_PARTITIONS", PARTITIONS.to_string())
            .env("NANOBPMN_RAFT", "1")
            // #2116: hold Raft bootstrap until the first clock tick, so the
            // empty-registry tick window is exercised deterministically.
            // Previous-release binaries ignore it.
            .env(HOLD_REGISTRATION_ENV, "1")
            .env("PORT", m.port.to_string())
            // Journal snapshots only when the harness forces one through
            // `POST /debug/journal-snapshot` (#2058), so the snapshot a restart
            // recovers from is a recorded, deterministic checkpoint.
            .env("NANOBPMN_SNAPSHOT_INTERVAL_MS", "3600000")
            // The forced-snapshot endpoint is opt-in (off by default).
            .env("NANOBPMN_DEBUG_JOURNAL_SNAPSHOT", "1")
            .envs(self.extra_env.iter().map(|(k, v)| (k, v)))
            // #3592: switch off the ADR-0020 Tier-1 fsync guard. All three
            // members share the runner's one disk, so the members in a recovery
            // window (a restarted owner, a failover incumbent) inflate the
            // fsync latency of the one member that is not. Tier-1 relaxes only
            // on recovering members, so that healthy member alone sheds every
            // forwarded create with a 503, and `create_on_every_partition`
            // never lands one on the partition it leads (CI: landed per
            // partition `[0, 30, 30]` with only Tier-1 refusals, every member
            // reachable and equally weighted). On real hardware each member has
            // its own disk; admission control is not what this harness tests.
            // Binaries without the knob ignore it.
            .env("NANOBPMN_TIER1", "0")
            .envs(self.env.iter().copied())
            .stdin(Stdio::null())
            .stdout(file.try_clone().unwrap())
            .stderr(file);
        #[cfg(unix)]
        if bin == Bin::Old {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        let child = cmd.spawn().expect("spawn server");
        eprintln!(
            "[upgrade] node {id} started as {bin:?} (log {})",
            log.display()
        );
        m.child = Some((child, bin));
        m.boots.push((bin, log));
    }

    /// SIGKILL (crash) — recovery must come from snapshot + journal.
    fn kill(&mut self, id: usize) {
        if let Some((mut child, _)) = self.members[id].child.take() {
            #[cfg(unix)]
            // SAFETY: children are process-group leaders (see `start`).
            unsafe {
                libc::kill(-(child.id() as i32), libc::SIGKILL);
            }
            #[cfg(not(unix))]
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// The exit status once the member's process has exited on its own.
    fn exited(&mut self, id: usize) -> Option<ExitStatus> {
        let (child, _) = self.members[id].child.as_mut()?;
        let status = child.try_wait().unwrap()?;
        self.members[id].child = None;
        Some(status)
    }

    fn running(&mut self, id: usize) -> bool {
        match &mut self.members[id].child {
            Some((child, _)) => child.try_wait().unwrap().is_none(),
            None => false,
        }
    }

    fn port(&self, id: usize) -> u16 {
        self.members[id].port
    }

    fn log_of_boot(&self, id: usize, boot: usize) -> String {
        std::fs::read_to_string(&self.members[id].boots[boot].1).unwrap_or_default()
    }

    fn last_boot(&self, id: usize) -> usize {
        self.members[id].boots.len() - 1
    }

    /// Every log of every boot, concatenated.
    fn all_logs(&self) -> String {
        let mut out = String::new();
        for m in &self.members {
            for (i, (bin, path)) in m.boots.iter().enumerate() {
                out.push_str(&format!("===== node {} boot {i} ({bin:?}) =====\n", m.id));
                out.push_str(&std::fs::read_to_string(path).unwrap_or_default());
            }
        }
        out
    }

    fn assert_no_divergence(&self, phase: &str) {
        let logs = self.all_logs();
        assert!(
            !logs.contains(DIVERGENCE),
            "{phase}: a replica diverged\n{}",
            tail(&logs)
        );
    }

    /// How many times a new member has refused a peer for lacking a latched
    /// capability — i.e. a latch is recorded on that member. Any named
    /// capability counts: `check_join` reports only the FIRST missing one in
    /// `required_cluster_features` order, so an old binary lacking both ack-v1
    /// and ack-v2 is refused naming ack-v1 even when ack-v2 is the selected
    /// latch. The selected latch itself is verified independently by its
    /// envelope bit in [`assert_latch_ordering`].
    fn latch_refusals(&self) -> usize {
        let needle = format!("{REFUSAL} \"");
        self.members
            .iter()
            .flat_map(|m| m.boots.iter())
            .filter(|(bin, _)| *bin == Bin::New)
            .map(|(_, p)| {
                std::fs::read_to_string(p)
                    .unwrap_or_default()
                    .matches(&needle)
                    .count()
            })
            .sum()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for id in 0..NODES {
            self.kill(id);
        }
        if !std::thread::panicking() && std::env::var_os("NANO_UPGRADE_KEEP").is_none() {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
}

fn tail(s: &str) -> &str {
    let start = s.len().saturating_sub(12_000);
    let mut i = start;
    while !s.is_char_boundary(i) {
        i += 1;
    }
    &s[i..]
}

fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(15))).ok()?;
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).ok()?;
    let raw = String::from_utf8_lossy(&raw);
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b.to_string())?;
    Some((status, body))
}

fn wait_for(what: &str, limit: Duration, mut f: impl FnMut() -> bool, c: &Cluster) {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    panic!("timed out waiting for {what}\n{}", tail(&c.all_logs()));
}

/// Creates `n` `demo` instances through `via`, retrying transient errors
/// (leader election after a member swap). Returns the instance keys.
fn create_instances(c: &Cluster, via: usize, n: usize) -> Vec<String> {
    let mut keys = Vec::new();
    for _ in 0..n {
        let mut key = None;
        wait_for(
            "a committed create",
            Duration::from_secs(60),
            || match request(
                c.port(via),
                "POST",
                "/v2/process-instances",
                Some(r#"{"processDefinitionId":"demo"}"#),
            ) {
                Some((200, body)) => {
                    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
                    key = v["processInstanceKey"].as_str().map(str::to_string);
                    key.is_some()
                }
                _ => false,
            },
            c,
        );
        keys.extend(key);
    }
    keys
}

/// Every member answers every instance as ACTIVE. All callers expect every
/// member to be running, so an exited member fails the phase instead of
/// silently shrinking it to two replicas. (A local miss may be forwarded to a
/// peer, so per-member replication is proven separately on the raw Raft logs
/// by `assert_latch_ordering`.)
///
/// One exception, for OLD-binary members only (#2130): released builds route a
/// by-key read to the partition's current Raft LEADER, but only the partition's
/// static owner projects it into a read model, so while a non-owner leads the
/// partition an old non-owner member answers a false 404. The fixed build routes
/// reads to the owner. Through an old member, a key whose partition is led by a
/// non-owner is therefore not asserted; every new member and the owner still
/// serve it.
fn assert_visible_everywhere(c: &mut Cluster, keys: &[String]) {
    assert_visible_on(c, keys, &(0..NODES).collect::<Vec<_>>());
}

/// [`assert_visible_everywhere`], restricted to `members`.
fn assert_visible_on(c: &mut Cluster, keys: &[String], members: &[usize]) {
    for &id in members {
        assert!(
            c.running(id),
            "node {id} exited unexpectedly\n{}",
            tail(&c.all_logs())
        );
        let old = c.members[id].child.as_ref().map(|x| x.1) == Some(Bin::Old);
        for key in keys {
            let port = c.port(id);
            let path = format!("/v2/process-instances/{key}");
            let partition = key.parse::<u64>().map(nanobpmn_engine_core::partition_of);
            let mut last: Option<(u16, String)>;
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                if old
                    && let Ok(p) = partition
                    && p as usize % NODES != id
                    && raft_status(c, id).is_some_and(|s| {
                        s.get(p as usize).is_some_and(|&(leader, _)| {
                            leader >= 0 && leader != (p as usize % NODES) as i128
                        })
                    })
                {
                    break;
                }
                last = request(port, "GET", &path, None);
                if let Some((200, body)) = &last
                    && serde_json::from_str::<serde_json::Value>(body)
                        .is_ok_and(|v| v["state"] == "ACTIVE")
                {
                    break;
                }
                // Name the member's last answer and its Raft view, so a
                // timeout tells a missing read-model row (404) from a
                // forwarding failure or a leaderless partition.
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for instance {key} on node {id}: last answer \
                         {last:?}; node {id} (leader, applied) per partition: {:?}\n{}",
                    raft_status(c, id),
                    tail(&c.all_logs())
                );
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

/// Waits until every member reports a known leader on every partition.
/// `/v2/topology` answers before a member's raft groups exist (each forming
/// member waits out a settle grace first), so `wait_ready` alone lets the
/// harness kill node 0 before it has formed partition 0 — leaving no group
/// its peers could re-elect in.
fn wait_all_partitions_led(c: &Cluster) {
    wait_for(
        "every member to see a leader on every partition",
        Duration::from_secs(90),
        || {
            (0..NODES).all(|j| {
                raft_status(c, j).is_some_and(|s| s.iter().all(|&(leader, _)| leader >= 0))
            })
        },
        c,
    );
}

fn wait_ready(c: &Cluster, id: usize) {
    let port = c.port(id);
    wait_for(
        &format!("node {id} ready"),
        Duration::from_secs(90),
        || matches!(request(port, "GET", "/v2/topology", None), Some((200, _))),
        c,
    );
}

/// One replicated command as recorded in a member's on-disk Raft log.
#[derive(Debug, PartialEq, Eq)]
struct LoggedItem {
    index: u64,
    /// The selected latch's new-format envelope bit ([`envelope_field`]):
    /// what an old member would apply differently.
    stamped: bool,
    /// The whole replicated item, so entries with different commands never
    /// compare equal.
    payload: String,
    /// The batch-level replicated fields next to `items` in
    /// `payload.Normal` (the leader's `digest` claim and `digest_cutover`):
    /// byte-identical on every replica, so the prefix comparison covers them.
    /// The node-local `raft_state` digest is deliberately NOT read here.
    batch: String,
}

/// Reads `<data>/raft/p<partition>/seg-*.ndjson` (one JSON entry per line;
/// later lines for the same index supersede earlier ones after a truncation).
/// Returns one `payload.Normal` batch per index, the whole replicated batch
/// included.
fn raft_batches(data: &Path, partition: u64) -> Vec<(u64, serde_json::Value)> {
    let dir = data.join("raft").join(format!("p{partition}"));
    let mut segs: Vec<PathBuf> = std::fs::read_dir(&dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("seg-") && n.ends_with(".ndjson"))
        })
        .collect();
    segs.sort();
    let mut by_index = std::collections::BTreeMap::new();
    for seg in segs {
        for line in std::fs::read_to_string(&seg).unwrap_or_default().lines() {
            let Ok(entry) = serde_json::from_str::<serde_json::Value>(line) else {
                continue; // a torn tail line from a SIGKILL
            };
            let Some(index) = entry["log_id"]["index"].as_u64() else {
                continue;
            };
            by_index.insert(index, entry["payload"]["Normal"].clone());
        }
    }
    // Entries at or below `last_purged` (`state.json`) are gone from the log
    // even while the segment file still holds their lines (it is pruned
    // lazily). After a snapshot install the follower never held the
    // snapshot's own last index, so reading those stale lines would compare a
    // purged prefix with a gap in it against a peer's live log.
    let purged = std::fs::read_to_string(dir.join("state.json"))
        .ok()
        .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
        .and_then(|v| v["last_purged"]["index"].as_u64());
    by_index
        .into_iter()
        .filter(|(i, _)| purged.is_none_or(|purged| *i > purged))
        .collect()
}

/// Every replicated command in a member's Raft log, each carrying its batch's
/// replicated fields (see [`LoggedItem::batch`]).
fn raft_items(data: &Path, partition: u64) -> Vec<LoggedItem> {
    let mut out = Vec::new();
    for (index, normal) in raft_batches(data, partition) {
        let mut batch = normal.clone();
        if let Some(obj) = batch.as_object_mut() {
            obj.remove("items");
        }
        let batch = batch.to_string();
        for item in normal["items"].as_array().into_iter().flatten() {
            out.push(LoggedItem {
                index,
                stamped: item[envelope_field()].as_bool() == Some(true),
                payload: item.to_string(),
                batch: batch.clone(),
            });
        }
    }
    out
}

/// Once no old member remains, every member's log must carry the SAME
/// `digest_cutover` batch at the SAME index per partition: that is what makes
/// the replicas' digest chains comparable, so `assert_no_divergence` is
/// proven active rather than passing vacuously. A cutover can already land in
/// the all-old phase (v0.13.0 supports it), so additionally every member must
/// hold a post-`barrier[p]` (post-upgrade) batch carrying a `digest` claim, and
/// every member's claim at each such index must agree — proving the ledger
/// actually checked post-upgrade traffic on every partition and member.
fn assert_digest_cutover_agreed(c: &Cluster, barrier: &[u64]) {
    for p in 0..PARTITIONS {
        let after = barrier[p as usize];
        let claims: Vec<std::collections::BTreeMap<u64, serde_json::Value>> = c
            .members
            .iter()
            .map(|m| {
                raft_batches(&m.data, p)
                    .into_iter()
                    .filter(|(i, b)| *i > after && !b["digest"].is_null())
                    .map(|(i, b)| (i, b["digest"].clone()))
                    .collect()
            })
            .collect();
        for (id, mine) in claims.iter().enumerate() {
            assert!(
                !mine.is_empty(),
                "partition {p}: node {id} logged no post-upgrade digest claim (divergence check vacuous)"
            );
            for (other, theirs) in claims.iter().enumerate() {
                for (i, d) in mine {
                    if let Some(t) = theirs.get(i) {
                        assert_eq!(
                            d, t,
                            "partition {p}: digest claims of nodes {id} and {other} differ at index {i}"
                        );
                    }
                }
            }
        }
        let cutovers: Vec<Option<(u64, serde_json::Value)>> = c
            .members
            .iter()
            .map(|m| {
                raft_batches(&m.data, p)
                    .into_iter()
                    .find(|(_, b)| b["digest_cutover"].as_bool() == Some(true))
            })
            .collect();
        let first = cutovers[0].clone().unwrap_or_else(|| {
            panic!("partition {p}: node 0 never logged a digest_cutover (divergence check vacuous)")
        });
        for (id, cut) in cutovers.iter().enumerate() {
            assert_eq!(
                cut.as_ref(),
                Some(&first),
                "partition {p}: node {id}'s digest_cutover disagrees with node 0's"
            );
        }
        eprintln!(
            "[upgrade] partition {p}: digest cutover at index {}",
            first.0
        );
    }
}

/// Per member, per partition: the highest Raft log index on disk.
fn log_heads(c: &Cluster) -> Vec<Vec<u64>> {
    c.members
        .iter()
        .map(|m| {
            (0..PARTITIONS)
                .map(|p| {
                    raft_batches(&m.data, p)
                        .last()
                        .map(|(i, _)| *i)
                        .unwrap_or_default()
                })
                .collect()
        })
        .collect()
}

/// Crash member `id` and wait until every surviving member reports, on every
/// partition, a leader that is NOT `id` — i.e. the peers' election timers fired
/// and they elected among themselves while `id` was down.
///
/// This pins the restart into the window that stalled the cluster in #2063
/// (and diverged it in #2054): the restarted member boots into a group whose
/// leadership has already moved on, so its tick runs before its Raft registry
/// is populated. Restarting immediately only hits that window when the host is
/// slow (macOS fsync), which made the defect look intermittent; waiting for the
/// re-election makes every upgrade and recovery step exercise it.
fn kill_and_await_reelection(c: &mut Cluster, id: usize) {
    c.kill(id);
    let survivors: Vec<usize> = (0..NODES)
        .filter(|&j| j != id && c.members[j].child.is_some())
        .collect();
    wait_for(
        &format!("the peers of node {id} to elect a leader without it"),
        Duration::from_secs(60),
        || {
            survivors.iter().all(|&j| {
                raft_status(c, j).is_some_and(|s| {
                    s.iter()
                        .all(|&(leader, _)| leader >= 0 && leader != id as i128)
                })
            })
        },
        c,
    );
}

/// The member every live node reports as partition 0's leader, if they agree.
fn partition0_leader(c: &Cluster) -> Option<usize> {
    partition_leader(c, 0)
}

/// The member every live node reports as partition `p`'s leader, if they agree.
fn partition_leader(c: &Cluster, p: u64) -> Option<usize> {
    let mut seen = None;
    for j in (0..NODES).filter(|&j| c.members[j].child.is_some()) {
        let leader = usize::try_from(raft_status(c, j)?.get(p as usize)?.0).ok()?;
        if seen.is_some_and(|s| s != leader) {
            return None;
        }
        seen = Some(leader);
    }
    seen
}

/// Makes partition 0's leader a member running [`Bin::New`] while the single
/// remaining old member stays in the cluster: when it leads, it is crashed so
/// the (all-upgraded) survivors elect one of their own, then restarted on the
/// old binary (it rejoins as a follower of the stable new leader). Callers must
/// have exactly one old member left, or the re-election could pick another
/// old member.
fn ensure_partition0_led_by_new(c: &mut Cluster) {
    ensure_partition0_led_by(c, Bin::New);
}

/// Makes partition 0's leader a member running `bin` while exactly one member
/// runs the other binary: when that member leads, it is crashed so the
/// survivors (all on `bin`) elect one of their own, then restarted on its
/// binary as a follower of the stable leader.
fn ensure_partition0_led_by(c: &mut Cluster, bin: Bin) {
    let others = (0..NODES)
        .filter(|&j| c.members[j].child.as_ref().is_some_and(|x| x.1 != bin))
        .count();
    assert_eq!(
        others, 1,
        "ensure_partition0_led_by({bin:?}) needs exactly one member on the other binary \
         to guarantee a {bin:?} leader"
    );
    let runs = |c: &Cluster, j: usize| c.members[j].child.as_ref().map(|x| x.1) == Some(bin);
    let mut leader = None;
    wait_for(
        "every live member to agree on partition 0's leader",
        Duration::from_secs(60),
        || {
            leader = partition0_leader(c);
            leader.is_some()
        },
        c,
    );
    let Some(other) = leader.filter(|&l| !runs(c, l)) else {
        return;
    };
    let other_bin = c.members[other]
        .child
        .as_ref()
        .map(|x| x.1)
        .expect("the leader runs");
    kill_and_await_reelection(c, other);
    c.start(other, other_bin);
    wait_ready(c, other);
    wait_for(
        &format!("a {bin:?} member to lead partition 0 with the {other_bin:?} member back"),
        Duration::from_secs(60),
        || partition0_leader(c).is_some_and(|l| runs(c, l)),
        c,
    );
}

/// Checks one boot log (#2116): the node's first clock tick happened while its
/// Raft registry was still empty — before [`FIRST_REGISTRATION_LOG`] — and took
/// the Raft path. A build without the #2054 fix ticks that window through the
/// local path (or, predating the markers, logs neither), so it fails here.
fn ticked_before_first_registration(log: &str) -> Result<(), String> {
    let log = strip_ansi(log);
    let tick = log
        .find(FIRST_TICK_LOG)
        .ok_or("no first-tick marker in the boot log")?;
    let reg = log
        .find(FIRST_REGISTRATION_LOG)
        .ok_or("no first-registration marker in the boot log")?;
    if reg < tick {
        return Err("the first registry insertion preceded the first tick".into());
    }
    let line = log[tick..].lines().next().unwrap_or_default();
    if !line.contains("registry_empty=true") {
        return Err(format!("first tick did not see an empty registry: {line}"));
    }
    if !line.contains("path=Raft") {
        return Err(format!("mid-bootstrap tick took a non-Raft path: {line}"));
    }
    Ok(())
}

/// Waits for node `id`'s current boot to register its first partition, then
/// asserts [`ticked_before_first_registration`] on that boot's log.
fn assert_ticked_before_first_registration(c: &Cluster, id: usize) {
    let boot = c.last_boot(id);
    wait_for(
        &format!("node {id} to register its first Raft partition"),
        Duration::from_secs(90),
        || strip_ansi(&c.log_of_boot(id, boot)).contains(FIRST_REGISTRATION_LOG),
        c,
    );
    let log = c.log_of_boot(id, boot);
    if let Err(e) = ticked_before_first_registration(&log) {
        panic!("node {id} restart (boot {boot}): {e}\n{}", tail(&log));
    }
}

#[test]
fn first_tick_check_accepts_raft_tick_before_registration() {
    let log = format!(
        "boot\n{FIRST_TICK_LOG} path=Raft registry_empty=true\n{FIRST_REGISTRATION_LOG} partition=0\n"
    );
    assert_eq!(ticked_before_first_registration(&log), Ok(()));
}

#[test]
fn first_tick_check_rejects_unfixed_and_unordered_builds() {
    // An unfixed (#2054) build ticks the empty-registry window locally.
    let local = format!(
        "{FIRST_TICK_LOG} path=Local registry_empty=true\n{FIRST_REGISTRATION_LOG} partition=0\n"
    );
    assert!(ticked_before_first_registration(&local).is_err());
    // A build predating the markers logs neither.
    assert!(ticked_before_first_registration("boot\nready\n").is_err());
    // Registration first: the window was never exercised.
    let late = format!(
        "{FIRST_REGISTRATION_LOG} partition=0\n{FIRST_TICK_LOG} path=Raft registry_empty=false\n"
    );
    assert!(ticked_before_first_registration(&late).is_err());
}

/// How an old binary started on post-latch data has (so far) responded.
#[derive(Debug, PartialEq, Eq)]
enum RollbackRefusal {
    /// Neither refusal is visible yet: keep polling.
    Pending,
    /// The data was refused: the process failed closed on a record it cannot
    /// replay, or (still running) refused every partition on the committed-
    /// cluster-version check (#2404) and so applies nothing.
    Refused,
    /// The old binary did something unsafe or unclear.
    Wrong(&'static str),
}

/// Pure classifier for the rollback-refusal phase (#2655). Either refusal is
/// correct downgrade protection: a journal carrying a record the old binary
/// cannot decode fails closed on replay (the process exits non-zero), while a
/// journal it CAN still read is refused per partition by the committed-
/// cluster-version check: the process stays up (it logs `forming best-effort`
/// and keeps running) but hosts none of its partitions. Every rollback phase
/// shares this one definition, so no scenario can again assume "refusal means
/// exit" and time out on the still-running-but-refusing path.
fn classify_rollback(exited_ok: Option<bool>, log: &str) -> RollbackRefusal {
    let fail_closed = log.contains("cannot replay") && log.contains("fail-closed");
    // Every partition is refused (it hosts nothing, so applies nothing), and
    // at least one refusal is the committed-cluster-version check. A partition
    // whose installed snapshot the old binary cannot even decode (#4103: a
    // member that caught up by snapshot install) is refused before that check,
    // with the decode error.
    // Each partition's hosting failures must ALL be one of the two known
    // refusals; a missing-file or permission error (RELEASE.md §1e2 excludes
    // those) on any partition is not downgrade protection.
    let reasons: Vec<Vec<&str>> = (0..PARTITIONS)
        .map(|p| {
            let prefix = format!("failed to host partition {p}: ");
            log.lines()
                .filter_map(|l| l.split_once(prefix.as_str()).map(|(_, r)| r))
                .collect()
        })
        .collect();
    let unrelated = reasons
        .iter()
        .flatten()
        .any(|r| !is_version_refusal(r) && !is_snapshot_decode_refusal(r));
    let version_refused = !unrelated
        && reasons.iter().all(|r| !r.is_empty())
        && reasons.iter().flatten().any(|r| is_version_refusal(r));
    if unrelated {
        return RollbackRefusal::Wrong("failed to host a partition for an unrelated reason");
    }
    match exited_ok {
        Some(true) => RollbackRefusal::Wrong("exited successfully"),
        Some(false) if fail_closed || version_refused => RollbackRefusal::Refused,
        Some(false) => RollbackRefusal::Wrong("exited without a clear refusal error"),
        None if version_refused => RollbackRefusal::Refused,
        None => RollbackRefusal::Pending,
    }
}

/// The committed-cluster-version refusal (#2404).
fn is_version_refusal(reason: &str) -> bool {
    reason.contains("replicated entry carries committed cluster version")
        && reason.contains("downgrading is not supported")
}

/// A serde decode error of a snapshot the old binary cannot read (#4103), as
/// opposed to an I/O error (missing file, permission denied).
fn is_snapshot_decode_refusal(reason: &str) -> bool {
    [
        "missing field `",
        "unknown field `",
        "unknown variant `",
        "invalid type: ",
    ]
    .iter()
    .any(|k| reason.starts_with(k))
        && reason.contains(" at line ")
        && reason.contains(" column ")
}

/// Wait (bounded) for the old binary on member `id` to refuse `what`, then
/// make sure it is stopped.
fn await_rollback_refusal(c: &mut Cluster, id: usize, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let exited_ok = c.exited(id).map(|s| s.success());
        let log = c.log_of_boot(id, c.last_boot(id));
        match classify_rollback(exited_ok, &log) {
            RollbackRefusal::Refused => break,
            RollbackRefusal::Wrong(why) => {
                panic!("the old binary {why} on {what}\n{}", tail(&log))
            }
            RollbackRefusal::Pending => {}
        }
        assert!(
            Instant::now() < deadline,
            "the old binary kept running on {what} without refusing it\n{}",
            tail(&log)
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    if c.exited(id).is_none() {
        c.kill(id);
    }
}

/// #2655 red/green: the exact refusal the previous release logged in CI run
/// 50142708919 (still running, every partition refused by the committed-
/// cluster-version check) must count as a refusal, not a timeout.
#[test]
fn rollback_classifier_accepts_a_running_binary_that_refused_every_partition() {
    let refuse = |p: u64| {
        format!(
            "ERROR raft: failed to host partition {p}: replicated entry carries committed \
             cluster version 12, but this binary supports at most 8: the cluster has been \
             upgraded past this release and downgrading is not supported; start a binary at \
             least as new as the one that committed the transition\n"
        )
    };
    let all: String = (0..PARTITIONS).map(refuse).collect::<String>()
        + "INFO raft settle: forming best-effort\nINFO post-recovery GC skipped\n";
    assert_eq!(classify_rollback(None, &all), RollbackRefusal::Refused);
    assert_eq!(
        classify_rollback(Some(false), &all),
        RollbackRefusal::Refused
    );
    // Only some partitions refused yet: keep waiting.
    let some: String = (0..PARTITIONS - 1).map(refuse).collect();
    assert_eq!(classify_rollback(None, &some), RollbackRefusal::Pending);
    // #4103: a partition whose installed snapshot the old binary cannot
    // decode is refused with the decode error; the others by version.
    let undecodable = "ERROR raft: failed to host partition 0: missing field `control` at line 1 \
                       column 30601\n"
        .to_string()
        + &(1..PARTITIONS).map(refuse).collect::<String>();
    assert_eq!(
        classify_rollback(None, &undecodable),
        RollbackRefusal::Refused
    );
    // A decode failure alone, with no version refusal anywhere, is not enough.
    let decode_only: String = (0..PARTITIONS)
        .map(|p| {
            format!(
                "ERROR raft: failed to host partition {p}: missing field `x` at line 1 column 2\n"
            )
        })
        .collect();
    assert_eq!(
        classify_rollback(None, &decode_only),
        RollbackRefusal::Pending
    );
    // A version refusal plus unrelated hosting errors (missing file,
    // permission denied) on the other partitions is NOT a refusal.
    for unrelated in [
        "No such file or directory (os error 2)",
        "Permission denied (os error 13)",
    ] {
        let mixed = format!("ERROR raft: failed to host partition 0: {unrelated}\n")
            + &(1..PARTITIONS).map(refuse).collect::<String>();
        for exited in [None, Some(false)] {
            assert!(
                matches!(classify_rollback(exited, &mixed), RollbackRefusal::Wrong(_)),
                "{unrelated} ({exited:?}) must not count as a refusal"
            );
        }
    }
    // Fail-closed replay exit.
    let replay = "cannot replay journal record; fail-closed\n";
    assert_eq!(
        classify_rollback(Some(false), replay),
        RollbackRefusal::Refused
    );
    assert_eq!(classify_rollback(None, replay), RollbackRefusal::Pending);
    assert!(matches!(
        classify_rollback(Some(true), replay),
        RollbackRefusal::Wrong(_)
    ));
    assert!(matches!(
        classify_rollback(Some(false), "boot\n"),
        RollbackRefusal::Wrong(_)
    ));
}

/// One member's `/debug/raft` view: per partition, `(leader, applied)` —
/// the member's current leader (-1 if unknown) and its locally applied index
/// (-1 if none). `None` while the member does not answer.
fn raft_status(c: &Cluster, id: usize) -> Option<Vec<(i128, i128)>> {
    let (code, body) = request(c.port(id), "GET", "/debug/raft", None)?;
    if code != 200 {
        return None;
    }
    let mut out = vec![(-1i128, -1i128); PARTITIONS as usize];
    for line in body.lines() {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
                .and_then(|v| v.parse::<i128>().ok())
        };
        let (Some(p), Some(leader), Some(applied)) =
            (field("partition"), field("leader"), field("applied"))
        else {
            continue;
        };
        if let Some(slot) = usize::try_from(p).ok().and_then(|p| out.get_mut(p)) {
            *slot = (leader, applied);
        }
    }
    Some(out)
}

/// Per partition, the lowest applied index over every member: every entry at
/// or below it is committed (applied implies committed) and held, applied, by
/// ALL members. `None` while any member does not answer.
fn committed_floor(c: &Cluster) -> Option<Vec<i128>> {
    let all: Option<Vec<Vec<(i128, i128)>>> = (0..NODES).map(|id| raft_status(c, id)).collect();
    let all = all?;
    Some(
        (0..PARTITIONS as usize)
            .map(|p| all.iter().map(|s| s[p].1).min().unwrap_or(-1))
            .collect(),
    )
}

/// Log message of a recovered journal partition (`seglog::RECOVERED_PARTITION`).
const RECOVERED: &str = "journal partition recovered";

/// Drops ANSI SGR escapes (`ESC [ ... m`) the tracing formatter may wrap field
/// names in, so `key=value` pairs parse.
fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/// The `u64` value of `key=` in a whitespace-separated `key=value` line.
fn kv(line: &str, key: &str) -> Option<u64> {
    line.split_whitespace()
        .find_map(|t| t.strip_prefix(key)?.strip_prefix('='))
        .and_then(|v| v.parse().ok())
}

/// Forces a journal snapshot on EVERY partition whose engine journal member
/// `id` holds (its owned partitions) and returns each `(partition, boundary)`
/// the durable snapshot now covers — non-empty, every boundary > 0.
fn force_journal_snapshot(c: &Cluster, id: usize) -> Vec<(usize, u64)> {
    let (code, body) = request(c.port(id), "POST", "/debug/journal-snapshot", None)
        .expect("node answers /debug/journal-snapshot");
    assert_eq!(
        code, 200,
        "forced journal snapshot on node {id} failed: {body}"
    );
    let out: Vec<(usize, u64)> = body
        .lines()
        .filter_map(|line| {
            let p = usize::try_from(kv(line, "partition")?).ok()?;
            Some((p, kv(line, "snapshot_index")?))
        })
        .collect();
    assert!(
        !out.is_empty() && out.iter().all(|(p, i)| *p < PARTITIONS as usize && *i > 0),
        "node {id}: the forced snapshot must cover a non-empty prefix of every owned partition, got {out:?}\n{body}"
    );
    out
}

/// Grows a journal tail after member `id`'s snapshot checkpoint: creates
/// instances (bounded) until the member has locally applied a new `Normal`
/// (command) entry on every checkpointed partition past
/// `applied_at_checkpoint`, so each one's journal holds events the snapshot does not cover.
fn grow_tail_past_checkpoint(
    c: &Cluster,
    id: usize,
    checkpoint: &[(usize, u64)],
    applied_at_checkpoint: &[(i128, i128)],
    keys: &mut Vec<String>,
) {
    for _ in 0..30 {
        let advanced = raft_status(c, id).is_some_and(|now| {
            checkpoint.iter().all(|(p, _)| {
                normal_applied_past(
                    &c.members[id].data,
                    *p,
                    applied_at_checkpoint[*p].1,
                    now[*p].1,
                )
            })
        });
        if advanced {
            return;
        }
        keys.extend(create_instances(c, id, 1));
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "node {id}: no journal tail on every partition after the snapshot checkpoint ({:?} -> {:?})\n{}",
        applied_at_checkpoint,
        raft_status(c, id),
        tail(&c.all_logs())
    );
}

/// Whether member data `data` holds, on partition `p`, a locally applied
/// `Normal` Raft entry (an engine command batch, which journals events) in
/// `(from, to]`. A bare applied-index increase is not enough: a `Blank`
/// (election) entry advances `applied` without journaling anything.
fn normal_applied_past(data: &Path, p: usize, from: i128, to: i128) -> bool {
    raft_batches(data, p as u64).iter().any(|(i, b)| {
        let i = i128::from(*i);
        i > from && i <= to && !b.is_null()
    })
}

/// The restart of member `id` went snapshot + journal: on every checkpointed
/// partition the boot log reports recovery FROM exactly the recorded
/// boundary and a non-empty replayed journal tail after it.
fn assert_recovered_from_checkpoint(c: &Cluster, id: usize, checkpoint: &[(usize, u64)]) {
    let log = strip_ansi(&c.log_of_boot(id, c.last_boot(id)));
    let mut seen = vec![None; PARTITIONS as usize];
    for line in log.lines().filter(|l| l.contains(RECOVERED)) {
        if let (Some(p), Some(snap), Some(replayed)) = (
            kv(line, "partition"),
            kv(line, "snapshot_index"),
            kv(line, "replayed_entries"),
        ) && let Some(slot) = usize::try_from(p).ok().and_then(|p| seen.get_mut(p))
        {
            *slot = Some((snap, replayed));
        }
    }
    for &(p, want) in checkpoint {
        match seen[p] {
            Some((snap, replayed)) => {
                assert_eq!(
                    snap,
                    want,
                    "node {id} partition {p}: recovery did not load the recorded snapshot checkpoint\n{}",
                    tail(&log)
                );
                assert!(
                    replayed > 0,
                    "node {id} partition {p}: recovery replayed no journal tail after the snapshot\n{}",
                    tail(&log)
                );
            }
            None => panic!(
                "node {id} partition {p}: no `{RECOVERED}` line in the restart log\n{}",
                tail(&log)
            ),
        }
    }
}

/// After a post-latch restart from snapshot + journal, member `id` must have
/// caught up and agree with EVERY peer over the committed prefix. Per
/// partition: the actual leader is resolved through `/debug/raft` (agreed by
/// the restarted member and the leader itself) and its applied index captured
/// as the target; the restarted member must locally APPLY up to that target,
/// and its on-disk log must equal every peer's — whole `payload.Normal` per
/// index (items plus `digest` / `digest_cutover`), compared BY LOG INDEX so a
/// purged log prefix still aligns — at every index up to the committed floor
/// (lowest applied index across members). Comparing against all peers (never
/// a "longest log" pick, which could be the restarted member itself) and only
/// over committed entries (an ex-leader's uncommitted tail is excluded by
/// construction) makes the check neither vacuous nor timing-dependent; it is
/// polled only to let replication and apply catch up.
fn assert_restarted_matches_prefix(c: &Cluster, id: usize) {
    use std::collections::BTreeMap;
    for p in 0..PARTITIONS as usize {
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut target: Option<i128> = None;
        let mut last = String::from("no /debug/raft answer yet");
        loop {
            let done = (|| {
                let mine = raft_status(c, id)?[p];
                if target.is_none() {
                    let leader = usize::try_from(mine.0).ok().filter(|l| *l < NODES)?;
                    let theirs = raft_status(c, leader)?[p];
                    if theirs.0 != mine.0 {
                        last = format!("leader disagreement: {} vs {}", mine.0, theirs.0);
                        return None;
                    }
                    target = Some(theirs.1);
                }
                let want = target?;
                if mine.1 < want {
                    last = format!("applied {} < leader's applied {want}", mine.1);
                    return None;
                }
                let floor = committed_floor(c)?[p];
                if floor < want {
                    last = format!("committed floor {floor} < target {want}");
                    return None;
                }
                let floor = u64::try_from(floor).ok()?;
                let logs: Vec<BTreeMap<u64, serde_json::Value>> = c
                    .members
                    .iter()
                    .map(|m| {
                        raft_batches(&m.data, p as u64)
                            .into_iter()
                            .filter(|(i, _)| *i <= floor)
                            .collect()
                    })
                    .collect();
                for (other, theirs) in logs.iter().enumerate() {
                    if other == id {
                        continue;
                    }
                    // Require a NON-EMPTY shared committed interval: from the
                    // later of the two retained-log starts (purge boundary) up
                    // to the floor, both logs must cover the SAME indices with
                    // equal payloads. Disjoint or empty logs keep polling.
                    let (Some(a), Some(b)) = (logs[id].keys().next(), theirs.keys().next()) else {
                        last = format!("node {id} or node {other} holds no committed batch");
                        return None;
                    };
                    let lo = *a.max(b);
                    let mine_iv: Vec<_> = logs[id].range(lo..).collect();
                    let their_iv: Vec<_> = theirs.range(lo..).collect();
                    if mine_iv.is_empty() {
                        last = format!("no shared committed interval with node {other}");
                        return None;
                    }
                    if mine_iv != their_iv {
                        panic!(
                            "partition {p}: restarted node {id} disagrees with node {other} over \
                             committed interval [{lo}, {floor}]: {mine_iv:?} vs {their_iv:?}\n{}",
                            tail(&c.all_logs())
                        );
                    }
                }
                Some(())
            })();
            if done.is_some() {
                break;
            }
            if Instant::now() >= deadline {
                panic!(
                    "partition {p}: restarted node {id} never caught up with the leader: {last}\n{}",
                    tail(&c.all_logs())
                );
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// Post-restart digest claims keep verifying, on every partition and member:
/// each member holds a NEW `digest` claim beyond its pre-restart head
/// `before` that it has locally APPLIED (index at or below its own
/// `/debug/raft` applied index — a stored-but-unapplied claim proves
/// nothing), and claims agree across members at every committed index.
/// Creates may land on fewer than all partitions while leadership recovers,
/// so coverage is polled, driving bounded extra traffic, before it fails; a
/// disagreement fails at once.
fn assert_fresh_digest_claims(
    c: &Cluster,
    before: &[Vec<u64>],
    restarted: usize,
    keys: &mut Vec<String>,
) {
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut round = 0usize;
    loop {
        match fresh_digest_gap(c, before, restarted) {
            None => return,
            Some(gap) if Instant::now() >= deadline => panic!(
                "after node {restarted}'s post-latch restart: {gap} (divergence check vacuous)\n{}",
                tail(&c.all_logs())
            ),
            Some(_) => {
                round += 1;
                keys.extend(create_instances(
                    c,
                    (restarted + round) % NODES,
                    PARTITIONS as usize,
                ));
                std::thread::sleep(Duration::from_millis(500));
            }
        }
    }
}

/// The first missing fresh, locally applied claim (`None` = full coverage).
/// Panics on a claim disagreement at a committed index.
fn fresh_digest_gap(c: &Cluster, before: &[Vec<u64>], restarted: usize) -> Option<String> {
    let status: Vec<Vec<(i128, i128)>> = match (0..NODES).map(|id| raft_status(c, id)).collect() {
        Some(s) => s,
        None => return Some("a member did not answer /debug/raft".into()),
    };
    for p in 0..PARTITIONS as usize {
        let applied: Vec<u64> = status
            .iter()
            .map(|s| u64::try_from(s[p].1).unwrap_or(0))
            .collect();
        let floor = applied.iter().copied().min().unwrap_or(0);
        let claims: Vec<std::collections::BTreeMap<u64, serde_json::Value>> = c
            .members
            .iter()
            .enumerate()
            .map(|(id, m)| {
                let head = before[id][p];
                raft_batches(&m.data, p as u64)
                    .into_iter()
                    .filter(|(i, b)| *i > head && *i <= applied[id] && !b["digest"].is_null())
                    .map(|(i, b)| (i, b["digest"].clone()))
                    .collect()
            })
            .collect();
        for (id, mine) in claims.iter().enumerate() {
            for (other, theirs) in claims.iter().enumerate() {
                for (i, d) in mine.range(..=floor) {
                    if let Some(t) = theirs.get(i) {
                        assert_eq!(
                            d, t,
                            "partition {p}: after node {restarted}'s restart, digest claims of \
                             nodes {id} and {other} differ at index {i}"
                        );
                    }
                }
            }
        }
        if let Some(id) = claims.iter().position(|m| m.is_empty()) {
            return Some(format!(
                "partition {p}: node {id} has no locally applied digest claim past its \
                 pre-restart head"
            ));
        }
    }
    None
}

/// The latch's ordering contract over every member's Raft log, per partition:
/// no new-format item at or below `barrier[p]` — the partition's last Raft
/// log index when the last old member stopped (all prior submissions had been
/// awaited, so nothing was pending) — replicas agree entry for entry, and
/// both sides of the latch actually carried traffic (non-vacuous).
fn assert_latch_ordering(c: &Cluster, barrier: &[u64]) {
    for p in 0..PARTITIONS {
        let all_new_at = barrier[p as usize];
        let logs: Vec<Vec<LoggedItem>> = c.members.iter().map(|m| raft_items(&m.data, p)).collect();
        let longest = logs.iter().max_by_key(|l| l.len()).unwrap();
        for (id, log) in logs.iter().enumerate() {
            // Every member must itself hold both sides of the latch (an empty
            // or pre-latch-only follower fails), agree with its peers item for
            // item (payload included) over its whole log, and obey the
            // ordering contract on its own log.
            assert_eq!(
                log[..],
                longest[..log.len()],
                "partition {p}: node {id}'s raft log disagrees with its peers"
            );
            let early = log.iter().filter(|i| i.index <= all_new_at).count();
            let late_stamped = log.iter().filter(|i| i.stamped).count();
            assert!(
                early > 0,
                "partition {p}: node {id} has no pre-latch traffic (vacuous)"
            );
            assert!(
                late_stamped > 0,
                "partition {p}: node {id} never saw the latch open (vacuous)"
            );
            if let Some(bad) = log.iter().find(|i| i.stamped && i.index <= all_new_at) {
                panic!(
                    "partition {p}: node {id}: new-format output while an old member was \
                     present: {bad:?}"
                );
            }
        }
        let early = longest.iter().filter(|i| i.index <= all_new_at).count();
        let late_stamped = longest.iter().filter(|i| i.stamped).count();
        // The envelope is NOT one-way: a leader re-decides it per batch and
        // drops it while a peer is unreachable (e.g. the recovery restart).
        // The latch itself is one-way in engine state — later disabled
        // envelopes are ignored (`Engine::set_remote_buffered_delivery`) — and
        // its one-way-ness is what phase 4 (rollback refusal) observes.
        let first = longest.iter().position(|i| i.stamped).unwrap();
        eprintln!(
            "[upgrade] partition {p}: {early} pre-latch item(s), latch at index {}, \
             {late_stamped} post-latch item(s)",
            longest[first].index
        );
    }
}

/// Makes a phase's workload deterministic (#2065): keeps creating instances
/// (through every member in turn, so routing and leadership timing cannot
/// starve a partition) until `covered(member data dir, partition)` holds for
/// EVERY member and EVERY partition, as read from the on-disk Raft logs.
/// `covered` also receives that member's locally applied index for the
/// partition (from `/debug/raft`): appending precedes applying, so a predicate
/// must only count entries at or below it — log presence alone would let a
/// follower pass before it has applied the item. A member that does not
/// answer counts as not covered. Bounded by a timeout. The vacuity guards in [`assert_latch_ordering`] and
/// [`assert_digest_cutover_agreed`] stay as they are and now hold by
/// construction instead of by routing luck.
fn drive_until_covered(
    c: &mut Cluster,
    keys: &mut Vec<String>,
    what: &str,
    covered: impl Fn(&Path, u64, u64) -> bool,
) {
    let all = |c: &Cluster| {
        c.members.iter().enumerate().all(|(id, m)| {
            let Some(status) = raft_status(c, id) else {
                return false;
            };
            (0..PARTITIONS).all(|p| {
                u64::try_from(status[p as usize].1)
                    .is_ok_and(|applied| covered(&m.data, p, applied))
            })
        })
    };
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut via = 0;
    while !all(c) {
        assert!(
            Instant::now() < deadline,
            "{what} did not reach every partition on every member\n{}",
            tail(&c.all_logs())
        );
        keys.extend(create_instances(c, via, 2));
        via = (via + 1) % NODES;
        // Wait until the new instances are applied everywhere, so the check
        // reads every member's settled log rather than a lagging one.
        assert_visible_everywhere(c, keys);
        // Every blocking step inside a round is itself bounded (60 s), so a
        // round always returns; re-checking here makes the phase budget a hard
        // limit, so a slow round that overshoots it fails rather than passes.
        assert!(
            Instant::now() < deadline,
            "{what} exceeded its 180 s budget\n{}",
            tail(&c.all_logs())
        );
    }
}

/// The whole latch contract in one rolling-upgrade lifecycle (bounded: three
/// small batches of instances, one member swap at a time).
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn capability_latch_survives_a_real_mixed_binary_rolling_upgrade() {
    if feature() == ENFORCEMENT_FEATURE || feature() == SEQUENCE_FLOW_IDS_FEATURE {
        eprintln!("[upgrade] skipped: {} is not a capability latch", feature());
        return;
    }
    envelope_field(); // fail fast on an unsupported NANO_UPGRADE_FEATURE
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("latch");

    // ---- Phase 0: all-old cluster.
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // ---- Phase 1: rolling upgrade, one member at a time. While any old
    // member remains, no new member may record the latch (it would refuse
    // the old peer) and nothing may diverge.
    // Per-partition log barrier at the moment the last old member stopped:
    // every earlier submission was awaited (`assert_visible_everywhere`), so
    // nothing is pending and every entry at or below it was proposed while an
    // old member was present. Log indices, not clock stamps, order this.
    let mut barrier = vec![0u64; PARTITIONS as usize];
    for id in 0..NODES {
        if id + 1 == NODES {
            // Pre-latch side: every member holds a locally
            // APPLIED item on every partition before the barrier is taken
            // (so its index is <= the barrier).
            drive_until_covered(
                &mut c,
                &mut keys,
                "the pre-latch workload",
                |d, p, applied| raft_items(d, p).iter().any(|i| i.index <= applied),
            );
        }
        kill_and_await_reelection(&mut c, id);
        if id + 1 == NODES {
            for (p, b) in barrier.iter_mut().enumerate() {
                *b = c
                    .members
                    .iter()
                    .flat_map(|m| raft_items(&m.data, p as u64))
                    .map(|i| i.index)
                    .max()
                    .unwrap_or_default();
            }
        }
        c.start(id, Bin::New);
        wait_ready(&c, id);
        keys.extend(create_instances(&c, id, 4));
        assert_visible_everywhere(&mut c, &keys);
        let old_left =
            (0..NODES).any(|j| c.members[j].child.as_ref().map(|x| x.1) == Some(Bin::Old));
        if old_left {
            assert_eq!(
                c.latch_refusals(),
                0,
                "latch recorded while an old member is present\n{}",
                tail(&c.all_logs())
            );
            // Recovery BEFORE the latch: crash + restart the upgraded member.
            kill_and_await_reelection(&mut c, id);
            c.start(id, Bin::New);
            wait_ready(&c, id);
            // #2116: restarted on the fixed build next to previous-release
            // peers, it must tick (Raft path) before its first registration.
            assert_ticked_before_first_registration(&c, id);
            keys.extend(create_instances(&c, (id + 1) % NODES, 2));
            assert_visible_everywhere(&mut c, &keys);
        }
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }

    // ---- Phase 2: fully upgraded. New traffic applies under the enabling
    // envelope, which records the latch.
    keys.extend(create_instances(&c, 0, 6));
    assert_visible_everywhere(&mut c, &keys);
    // Post-latch side: every member holds, on every partition, a stamped
    // (latched) item and a post-barrier batch carrying a digest claim.
    drive_until_covered(
        &mut c,
        &mut keys,
        "the post-latch workload",
        |d, p, applied| {
            let after = barrier[p as usize];
            raft_items(d, p)
                .iter()
                .any(|i| i.stamped && i.index <= applied)
                && raft_batches(d, p)
                    .iter()
                    .any(|(i, b)| *i > after && *i <= applied && !b["digest"].is_null())
        },
    );
    c.assert_no_divergence("after the latch");
    assert_digest_cutover_agreed(&c, &barrier);

    // ---- Phase 3: recovery AFTER the latch, for EVERY member (#2058) —
    // including the last-upgraded one, whose log history differs (it ran the
    // old binary longest). Sequential, one member down at a time, so quorum
    // holds and the runtime stays within the nightly budget.
    for id in 0..NODES {
        // Deterministic snapshot checkpoint on every partition of this
        // member, then a journal tail past it, so the restart must go
        // snapshot + journal (not journal-only).
        let checkpoint = force_journal_snapshot(&c, id);
        // Read AFTER the snapshot: an entry applied past this is never covered.
        let applied_at_checkpoint = raft_status(&c, id).expect("node answers /debug/raft");
        grow_tail_past_checkpoint(&c, id, &checkpoint, &applied_at_checkpoint, &mut keys);
        let before = log_heads(&c);
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        assert_recovered_from_checkpoint(&c, id, &checkpoint);
        // Drive traffic; `assert_fresh_digest_claims` adds bounded extra
        // creates until every partition and member holds a fresh claim.
        keys.extend(create_instances(&c, (id + 1) % NODES, PARTITIONS as usize));
        assert_restarted_matches_prefix(&c, id);
        assert_fresh_digest_claims(&c, &before, id, &mut keys);
        assert_visible_everywhere(&mut c, &keys);
        c.assert_no_divergence(&format!("after post-latch recovery of node {id}"));
    }

    // ---- Phase 4: rollback refusal. Latches are one-way: the OLD binary
    // started on node 2's post-latch data must refuse it instead of silently
    // applying the post-latch log with legacy semantics. Two refusals are
    // correct downgrade protection:
    // - a journal carrying a record the old binary cannot decode fails closed
    //   on replay, and the process exits non-zero;
    // - a journal it CAN still read (this scenario deploys only `demo`, so
    //   e.g. the `adhoc-script-tools-v1` cell leaves no undecodable record)
    //   is refused per partition by the committed-cluster-version check
    //   (#2404). Released binaries log that refusal for every partition and
    //   keep the process up with NO partition hosted, so whether the process
    //   also exits depends on whether the version-carrying entry sits in the
    //   journal tail (fatal replay) or only in the Raft log (per-partition
    //   refusal) — a race on snapshot timing, not a property of the latch.
    //   Waiting only for an exit made this cell fail intermittently.
    c.kill(2);
    c.start(2, Bin::Old);
    await_rollback_refusal(&mut c, 2, "post-latch data");

    assert_latch_ordering(&c, &barrier);

    // An old binary REPLACING a member (fresh disk, so it has no post-latch
    // record of its own) is refused at the join handshake by the latched
    // members, naming the capability.
    std::fs::remove_dir_all(&c.members[2].data).unwrap();
    let before = c.latch_refusals();
    c.start(2, Bin::Old);
    wait_for(
        "the latched members to refuse an old replacement member",
        Duration::from_secs(60),
        || c.latch_refusals() > before,
        &c,
    );
    // The two latched members keep quorum and keep serving.
    keys.extend(create_instances(&c, 0, 2));
    c.kill(2);
    c.assert_no_divergence("after the rollback attempts");
}

/// A one-step BPMN process (with DI) whose instances complete on creation.
fn straight_through_bpmn(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="200" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="200" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Deploys one named resource through `via` as multipart, retrying transient
/// errors (a leader election after a member swap) until it is accepted.
fn deploy_resource(c: &Cluster, via: usize, filename: &str, content: &str) {
    wait_for(
        &format!("deployment of {filename} through node {via}"),
        Duration::from_secs(90),
        || deploy_attempt(c, via, filename, content).is_some_and(|(status, _)| status == 200),
        c,
    );
}

/// One multipart deployment attempt through `via`: the HTTP status and the
/// whole raw response, or `None` when the member did not answer.
fn deploy_attempt(c: &Cluster, via: usize, filename: &str, content: &str) -> Option<(u16, String)> {
    let boundary = "----nanoUpgradeBoundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n{content}\r\n\
         --{boundary}--\r\n"
    );
    let mut s = TcpStream::connect(("127.0.0.1", c.port(via))).ok()?;
    let _ = s.set_read_timeout(Some(Duration::from_secs(30)));
    let req = format!(
        "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: multipart/form-data; boundary={boundary}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    let _ = s.read_to_end(&mut raw);
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    Some((status, raw))
}

/// Creates instances of `process` through `via` until the created keys cover
/// every partition (each create may land on any partition), so a definition
/// missing from ANY partition's engine fails the call instead of hiding behind
/// another partition. Returns the keys.
fn create_on_every_partition(c: &Cluster, via: usize, process: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut landed = vec![0usize; PARTITIONS as usize];
    let mut refused: Vec<String> = Vec::new();
    let body = format!(r#"{{"processDefinitionId":"{process}"}}"#);
    let mut attempts = 0;
    while landed.contains(&0) {
        attempts += 1;
        if attempts > 20 * PARTITIONS as usize {
            panic!(
                "creates of {process} through node {via} never covered every partition \
                 (creates landed per partition: {landed:?}; refused attempts: {refused:?})\n\
                 {}\n{}",
                placement_diagnostics(c),
                tail(&c.all_logs())
            );
        }
        let mut key = None;
        wait_for(
            &format!("a committed create of {process} through node {via}"),
            Duration::from_secs(90),
            || match request(c.port(via), "POST", "/v2/process-instances", Some(&body)) {
                Some((200, resp)) => {
                    let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
                    key = v["processInstanceKey"].as_str().map(str::to_string);
                    key.is_some()
                }
                other => {
                    // Keep the first few refusals verbatim: a create that never
                    // reaches a partition is either refused here or rerouted.
                    if refused.len() < 8 {
                        refused.push(format!("{other:?}"));
                    }
                    false
                }
            },
            c,
        );
        let key = key.unwrap();
        let p = nanobpmn_engine_core::partition_of(key.parse::<u64>().unwrap());
        landed[p as usize] += 1;
        keys.push(key);
    }
    keys
}

/// Every member's view of create placement, for a coverage failure: who leads
/// each partition (`/debug/raft`) and the gossiped peer create-load that
/// weighted placement reads (`/debug/peers`). A partition that creates never
/// reach is either led somewhere the ingress does not forward to, or its leader
/// is weighted out (gossiped as shedding) or unreachable from the ingress
/// (#3592). Unreachable members are reported as such.
fn placement_diagnostics(c: &Cluster) -> String {
    let mut out = String::from("placement diagnostics (#3592):");
    for id in 0..NODES {
        for path in ["/debug/raft", "/debug/peers"] {
            let answer = match request(c.port(id), "GET", path, None) {
                Some((code, body)) => format!("{code} {body}"),
                None => "no answer".to_string(),
            };
            out.push_str(&format!("\n  node {id} {path}: {answer}"));
        }
    }
    out
}

/// #2284: deployments delivered through every partition's own Raft log stay
/// correct across a REAL previous-release → HEAD upgrade of an RF3 cluster.
/// HEAD crosses the 0.16.0 `deployment-raft-log (#2229)` determinism boundary,
/// so the ledger mandates a quiesced all-members upgrade (the join gate refuses
/// a mixed cluster across it); this drives exactly that, then a rolling
/// restart on HEAD over the retained logs. It covers every finding of the
/// PR's review round 5:
///
/// - the snapshot cutover of legacy NONZERO partitions: each owner compacts
///   its pre-upgrade log to a snapshot and every other replica resyncs from it,
///   so pre-upgrade instances stay visible and the legacy definition keeps
///   resolving on every partition, with no replica divergence;
/// - the versioned partition-install frame, leader discovery through the
///   replica set, the partition-0 barrier and the batched reconciler: a
///   deployment made after the upgrade — and one made while a member is down
///   (deferred, then reconciled) — reaches every partition, through every
///   member;
/// - the deduplicated resource listing (one row per resource, not one per
///   owned partition).
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn partition_log_deployments_survive_a_real_quiesced_upgrade() {
    let mut c = Cluster::new("deploy-log");
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    // Pre-upgrade: a legacy deployment, used on every partition.
    deploy_resource(&c, 0, "legacy.bpmn", &straight_through_bpmn("legacy_proc"));
    deploy_demo(&c, 0);
    for id in 0..NODES {
        create_on_every_partition(&c, id, "legacy_proc");
    }
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // Quiesced all-members upgrade over the retained legacy logs.
    for id in 0..NODES {
        c.kill(id);
    }
    for id in 0..NODES {
        c.start(id, Bin::New);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    assert_visible_everywhere(&mut c, &keys);
    for id in 0..NODES {
        create_on_every_partition(&c, id, "legacy_proc");
    }
    c.assert_no_divergence("after the upgrade");

    // A deployment after the upgrade, and one made while a member is down.
    let mut deployed = vec!["after_upgrade".to_string()];
    deploy_resource(
        &c,
        1,
        "after_upgrade.bpmn",
        &straight_through_bpmn("after_upgrade"),
    );
    kill_and_await_reelection(&mut c, 2);
    deploy_resource(
        &c,
        0,
        "while_down.bpmn",
        &straight_through_bpmn("while_down"),
    );
    deployed.push("while_down".to_string());
    c.start(2, Bin::New);
    wait_ready(&c, 2);
    wait_all_partitions_led(&c);
    for process in &deployed {
        for id in 0..NODES {
            create_on_every_partition(&c, id, process);
        }
    }

    // One resource row per resource, through every member.
    deploy_resource(&c, 0, "notes.txt", "hello");
    for id in 0..NODES {
        wait_for(
            &format!("one notes.txt row through node {id}"),
            Duration::from_secs(60),
            || {
                let found = request(
                    c.port(id),
                    "POST",
                    "/v2/resources/search",
                    Some(r#"{"filter":{"resourceId":"notes.txt"}}"#),
                );
                matches!(&found, Some((200, body))
                    if serde_json::from_str::<serde_json::Value>(body)
                        .is_ok_and(|v| v["page"]["totalItems"] == 1
                            && v["items"].as_array().is_some_and(|a| a.len() == 1)))
            },
            &c,
        );
    }

    // Rolling restart on HEAD over the retained logs (pre-upgrade entries
    // included): every definition still resolves on every partition.
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        wait_all_partitions_led(&c);
        create_on_every_partition(&c, id, "legacy_proc");
        for process in &deployed {
            create_on_every_partition(&c, id, process);
        }
        keys.extend(create_instances(&c, id, 2));
        assert_visible_everywhere(&mut c, &keys);
        c.assert_no_divergence(&format!("after restarting node {id} on HEAD"));
    }
}

// ---------------------------------------------------------------------------
// #4128: sequence-flow ids across a REAL rolling upgrade.
// ---------------------------------------------------------------------------

/// `NANO_UPGRADE_FEATURE` of the #4128 scenario. Not a capability: the CI
/// matrix pins the old release, once from before v0.24.0 (which drops the
/// `flow_id` of a replicated definition) and once from v0.24.0 to v0.27.0
/// (which writes it unconditionally). HEAD must match both.
const SEQUENCE_FLOW_IDS_FEATURE: &str = "sequence-flow-ids";
/// The v0.24.0 capability HEAD gates replicated flow ids on.
const SEQUENCE_FLOW_IDS_GATE: &str = "resource-deletion-drain-v1";

/// Deploys `id` through `via` and runs it on every partition through every
/// live member: each straight-through instance journals a
/// `SequenceFlowTaken` from the replicated definition.
fn deploy_and_run(c: &Cluster, via: usize, id: &str) {
    deploy_resource(c, via, &format!("{id}.bpmn"), &straight_through_bpmn(id));
    for j in (0..NODES).filter(|&j| c.members[j].child.is_some()) {
        create_on_every_partition(c, j, id);
    }
}

/// Asserts whether the replicated definition of `process` carries its
/// sequence-flow id (`flow_id`) in `member`'s Raft log, on every partition
/// that holds it: the deployment on partition 0 and every install copy
/// distributed to the others. At least one carrier must exist, so the check
/// never passes vacuously.
///
/// A commit needs only a quorum, and a create through `member` is served by
/// the partition's leader, so a member that has just restarted may still be
/// catching up: the check first waits for the deployment to reach its log.
fn assert_replicated_flow_ids(c: &Cluster, member: usize, process: &str, expected: bool) {
    for (p, index, carries) in replicated_flow_ids(c, member, process) {
        assert_eq!(
            carries,
            expected,
            "node {member} partition {p} entry {index} for {process}: expected the \
             replicated definition {} sequence-flow ids",
            if expected { "to carry" } else { "to omit" }
        );
    }
}

/// Deploys and runs `{prefix}_1`, `{prefix}_2`, ... through `via` until a
/// definition replicates with its sequence-flow id, and returns every process
/// it deployed. A HEAD leader also omits the ids while a member is
/// unreachable, and a member that answers `wait_ready` may still be behind a
/// peer's open circuit breaker, so the first deployments may omit them. It
/// must not stay that way: the ids have to appear within a minute.
fn deploy_until_flow_ids(c: &Cluster, via: usize, member: usize, prefix: &str) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut deployed = Vec::new();
    loop {
        let process = format!("{prefix}_{}", deployed.len() + 1);
        deploy_and_run(c, via, &process);
        let carried = replicated_flow_ids(c, member, &process)
            .iter()
            .all(|(_, _, carries)| *carries);
        deployed.push(process);
        if carried {
            return deployed;
        }
        assert!(
            Instant::now() < deadline,
            "no deployment replicated its sequence-flow ids within 60 s: {deployed:?}"
        );
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// Every replicated definition of `process` in `member`'s Raft log, as
/// (partition, index, whether it carries a `flow_id`). Never empty.
fn replicated_flow_ids(c: &Cluster, member: usize, process: &str) -> Vec<(u64, u64, bool)> {
    let name = format!("\"{process}\"");
    // Every logged item that carries the definition, as (partition, index,
    // payload). Reads the batches directly: `raft_items` stamps each item with
    // the latch envelope field, which this non-latch feature has none of.
    let carriers = || -> Vec<(u64, u64, String)> {
        let mut found = Vec::new();
        for p in 0..PARTITIONS {
            for (index, normal) in raft_batches(&c.members[member].data, p) {
                for raw in normal["items"].as_array().into_iter().flatten() {
                    let payload = raw.to_string();
                    // A definition-carrying item (a deploy or an install copy)
                    // names the process and lists its `elements`; a create
                    // names only the id.
                    if payload.contains(&name) && payload.contains("\"elements\"") {
                        found.push((p, index, payload));
                    }
                }
            }
        }
        found
    };
    wait_for(
        &format!("node {member} to hold a replicated definition of {process} in its Raft log"),
        Duration::from_secs(60),
        || !carriers().is_empty(),
        c,
    );
    carriers()
        .into_iter()
        .map(|(p, index, payload)| (p, index, payload.contains("\"flow_id\"")))
        .collect()
}

#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn sequence_flow_ids_agree_across_a_real_rolling_upgrade() {
    if feature() != SEQUENCE_FLOW_IDS_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={SEQUENCE_FLOW_IDS_FEATURE})",
            feature()
        );
        return;
    }
    let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
    let old_writes_ids = binary_carries_feature(&old, SEQUENCE_FLOW_IDS_GATE);
    eprintln!(
        "[upgrade] old binary {} sequence-flow ids",
        if old_writes_ids {
            "writes (v0.24.0 or later)"
        } else {
            "drops (before v0.24.0)"
        }
    );
    let mut c = Cluster::new("flow-ids");
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    let mut deployed = Vec::new();
    deploy_and_run(&c, 0, "all_old");
    deployed.push("all_old".to_string());
    assert_replicated_flow_ids(&c, 0, "all_old", old_writes_ids);
    c.assert_no_divergence("on the all-old cluster");

    // One member upgraded: an old leader deploys and runs, the new
    // follower applies its entries.
    kill_and_await_reelection(&mut c, 0);
    c.start(0, Bin::New);
    wait_ready(&c, 0);
    wait_all_partitions_led(&c);
    ensure_partition0_led_by(&mut c, Bin::Old);
    deploy_and_run(&c, 0, "old_leader");
    deployed.push("old_leader".to_string());
    assert_replicated_flow_ids(&c, 0, "old_leader", old_writes_ids);
    c.assert_no_divergence("with an old leader and a new follower");

    // Two members upgraded: a new leader deploys and runs, the old follower
    // applies its entries.
    kill_and_await_reelection(&mut c, 1);
    c.start(1, Bin::New);
    wait_ready(&c, 1);
    wait_all_partitions_led(&c);
    ensure_partition0_led_by(&mut c, Bin::New);
    if old_writes_ids {
        deployed.extend(deploy_until_flow_ids(&c, 2, 0, "new_leader"));
    } else {
        deploy_and_run(&c, 2, "new_leader");
        deployed.push("new_leader".to_string());
        assert_replicated_flow_ids(&c, 0, "new_leader", false);
    }
    c.assert_no_divergence("with a new leader and an old follower");

    // Every member upgraded: a restart replays every retained entry, old
    // and new, and the cluster keeps deploying and running.
    kill_and_await_reelection(&mut c, 2);
    c.start(2, Bin::New);
    wait_ready(&c, 2);
    wait_all_partitions_led(&c);
    deployed.extend(deploy_until_flow_ids(&c, 1, 0, "all_new"));
    c.assert_no_divergence("on the all-new cluster");
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        wait_all_partitions_led(&c);
        for process in &deployed {
            create_on_every_partition(&c, id, process);
        }
        c.assert_no_divergence(&format!("after restarting node {id} on HEAD"));
    }
}

// ---------------------------------------------------------------------------
// #2404: the `start-dispatch-ack-v1` latch across a REAL rolling upgrade.
// ---------------------------------------------------------------------------

/// The message whose start event dispatches a keyed cross-partition start.
const PROBE_MSG: &str = "start-dispatch-probe";
const PROBE_PROCESS: &str = "start_dispatch_probe";
/// Engine events only the acknowledgement protocol journals: none may appear
/// on any member before the latch commits (an old member cannot replay them).
const ACK_EVENTS: [&str; 3] = [
    "StartDispatchAckActivated",
    "StartInstanceDispatchDelivered",
    "StartInstanceDispatchAcknowledged",
];

/// `message start (PROBE_MSG) -> service task -> end`, with DI. Each start
/// parks at its job, so every started instance stays countable.
fn message_start_bpmn() -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-probe" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:message id="probe_msg" name="{PROBE_MSG}" />
  <bpmn:process id="{PROBE_PROCESS}" isExecutable="true">
    <bpmn:startEvent id="ms"><bpmn:outgoing>f1</bpmn:outgoing><bpmn:messageEventDefinition id="ms_def" messageRef="probe_msg" /></bpmn:startEvent>
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="start-dispatch-work" /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="ms" targetRef="work" />
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-probe">
    <bpmndi:BPMNPlane id="pl-probe" bpmnElement="{PROBE_PROCESS}">
      <bpmndi:BPMNShape id="ms_di" bpmnElement="ms"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="work_di" bpmnElement="work"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="340" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="340" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Deploys the `demo` process the shared workload helpers create (and expect
/// to stay ACTIVE). A replicated cluster no longer seeds a built-in `demo`
/// (#2224: a deployment is a command in partition 0's log), so an old build
/// cut after #2224 — e.g. the merge base under `allow-unreleased` — starts
/// without it and every create would 404. Older releases still seed one;
/// deploying over it just adds a version with the same parked shape.
fn deploy_demo(c: &Cluster, via: usize) {
    deploy_resource(c, via, "demo.bpmn", &parked_bpmn("demo"));
}

/// `none start -> service task -> end`, with DI: its instances stay ACTIVE.
fn parked_bpmn(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="{id}-work" /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="work" />
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="work_di" bpmnElement="work"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="340" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="340" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Publishes `n` start messages, each with a unique correlation key and
/// message id, through `via` (or, while `via` is down, the next running
/// member). A retry after an ambiguous outcome reuses the SAME message id, so
/// the engine's message-id dedup answers "already published" instead of
/// starting a second instance: every counted publication starts exactly one
/// instance, and a duplicate in the final count is a product defect.
fn publish_starts(c: &mut Cluster, via: usize, published: &mut usize, n: usize) {
    for _ in 0..n {
        let seq = *published;
        let body = format!(
            r#"{{"name":"{PROBE_MSG}","correlationKey":"ck-{seq}","messageId":"probe-{seq}","timeToLive":3600000}}"#
        );
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut target = via;
        let mut last = None;
        loop {
            assert!(
                Instant::now() < deadline,
                "publication {seq} was never accepted (last {last:?})\n{}",
                tail(&c.all_logs())
            );
            if !c.running(target) {
                target = (target + 1) % NODES;
                continue;
            }
            last = request(
                c.port(target),
                "POST",
                "/v2/messages/publication",
                Some(&body),
            );
            match &last {
                Some((200, _)) => break,
                Some((409, b)) if b.contains("already published") => break,
                _ => std::thread::sleep(Duration::from_millis(250)),
            }
        }
        *published += 1;
    }
}

/// Whether any file under the member's data dir, outside its Raft log, names
/// `needle` — i.e. the engine journaled (or snapshotted) it. The journal is
/// plaintext unless `NANOBPMN_JOURNAL_COMPRESS` is set, which the harness never
/// does; the post-latch positive control keeps this check from passing
/// vacuously if that ever changes.
fn journal_mentions(data: &Path, needle: &str) -> bool {
    let mut stack = vec![data.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().and_then(|n| n.to_str()) != Some("raft") {
                    stack.push(path);
                }
            } else if std::fs::read(&path)
                .is_ok_and(|b| String::from_utf8_lossy(&b).contains(needle))
            {
                return true;
            }
        }
    }
    false
}

/// Before the transition commits: no member journals an acknowledgement-
/// protocol event and no member's Raft log carries a `start_dispatch_ack`
/// stamped entry, so an old member (present, or rolled back to) can apply
/// and replay everything.
fn assert_start_dispatch_pre_latch(c: &Cluster, phase: &str) {
    for m in &c.members {
        for event in ACK_EVENTS {
            assert!(
                !journal_mentions(&m.data, event),
                "{phase}: node {} journaled {event} before the latch committed\n{}",
                m.id,
                tail(&c.all_logs())
            );
        }
        for p in 0..PARTITIONS {
            if let Some(bad) = raft_items(&m.data, p).iter().find(|i| i.stamped) {
                panic!(
                    "{phase}: node {}: partition {p} carries a start_dispatch_ack entry \
                     before every member advertises the feature: {bad:?}",
                    m.id
                );
            }
        }
    }
}

/// Correlation key -> distinct instance keys started for it, from every
/// member's journal (`MessageStartEventCorrelated` is journaled by the
/// partition that minted the instance; a partition journaled by several
/// members contributes the same key again, which the set absorbs).
fn journaled_probe_starts(
    c: &Cluster,
) -> std::collections::BTreeMap<String, std::collections::BTreeSet<u64>> {
    const TAG: &str = "{\"MessageStartEventCorrelated\":";
    let mut starts: std::collections::BTreeMap<String, std::collections::BTreeSet<u64>> =
        std::collections::BTreeMap::new();
    for m in &c.members {
        let Ok(bytes) = std::fs::read(m.data.join("journal.jsonl")) else {
            continue;
        };
        for line in String::from_utf8_lossy(&bytes).lines() {
            let Some(at) = line.find(TAG) else { continue };
            let Ok(v) = serde_json::from_str::<serde_json::Value>(&line[at..]) else {
                continue;
            };
            let e = &v["MessageStartEventCorrelated"];
            if e["process_id"] != PROBE_PROCESS {
                continue;
            }
            if let (Some(ck), Some(key)) =
                (e["correlation_key"].as_str(), e["instance_key"].as_u64())
            {
                starts.entry(ck.to_string()).or_default().insert(key);
            }
        }
    }
    starts
}

/// No start lost, none duplicated: every accepted publication `ck-0..n`
/// started exactly one instance (journal ground truth, so a duplicate mint
/// under another key cannot hide), still so after a grace period (a late
/// re-delivery would show up), and every instance answers by key through
/// the API. The starts must also span more than one partition (cross-partition
/// dispatch actually exercised).
fn assert_starts_exactly_once(c: &mut Cluster, published: usize) {
    let expected: std::collections::BTreeSet<String> =
        (0..published).map(|s| format!("ck-{s}")).collect();
    let mut starts = std::collections::BTreeMap::new();
    for round in 0..2 {
        if round == 1 {
            std::thread::sleep(Duration::from_secs(10));
        }
        wait_for(
            &format!("{published} journaled probe starts"),
            Duration::from_secs(120),
            || {
                starts = journaled_probe_starts(&*c);
                starts
                    .keys()
                    .cloned()
                    .collect::<std::collections::BTreeSet<_>>()
                    == expected
            },
            c,
        );
        for (ck, keys) in &starts {
            assert_eq!(
                keys.len(),
                1,
                "{ck} started {} instances: {keys:?}",
                keys.len()
            );
        }
    }
    let keys: Vec<u64> = starts.values().flatten().copied().collect();
    let key_strings: Vec<String> = keys.iter().map(u64::to_string).collect();
    assert_visible_everywhere(c, &key_strings);
    let partitions: std::collections::BTreeSet<u64> = keys
        .iter()
        .map(|k| nanobpmn_engine_core::partition_of(*k))
        .collect();
    assert!(
        partitions.len() > 1,
        "every start landed on one partition ({partitions:?}): no cross-partition dispatch"
    );
}

/// #2404: the replicated `start-dispatch-ack-v1` latch over a REAL rolling
/// upgrade (previous build <-> HEAD, 3-node Raft), with cross-partition
/// message starts dispatched throughout:
///
/// 1. all members on the previous build;
/// 2. members rolled to HEAD one at a time, starts dispatched before, during
///    (member down) and after each swap. While any member does not advertise
///    the feature, nothing of the ack protocol is journaled and no Raft entry
///    is stamped;
/// 3. **rollback before commit**: a HEAD member restarted on the previous
///    build before the transition commits rejoins and keeps serving starts;
/// 4. once every member advertises the feature, the latch commits (every
///    member journals `StartDispatchAckActivated`, stamped entries only past
///    the barrier) and the ack protocol runs (receipts and acks journaled);
/// 5. throughout, every publication started exactly one instance.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn start_dispatch_latch_survives_a_real_rolling_upgrade() {
    if feature() != "start-dispatch-ack-v1" {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs an old build \
             lacking start-dispatch-ack-v1)",
            feature()
        );
        return;
    }
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("start-dispatch");
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_resource(&c, 0, "start-dispatch-probe.bpmn", &message_start_bpmn());
    deploy_demo(&c, 0);
    let mut published = 0;
    publish_starts(&mut c, 0, &mut published, 6);
    let mut keys = create_instances(&c, 0, 3);
    assert_visible_everywhere(&mut c, &keys);

    let mut barrier = vec![0u64; PARTITIONS as usize];
    for id in 0..NODES {
        let other = (id + 1) % NODES;
        publish_starts(&mut c, other, &mut published, 3);
        if id + 1 == NODES {
            drive_until_covered(
                &mut c,
                &mut keys,
                "the pre-latch workload",
                |d, p, applied| raft_items(d, p).iter().any(|i| i.index <= applied),
            );
        }
        kill_and_await_reelection(&mut c, id);
        if id + 1 == NODES {
            for (p, b) in barrier.iter_mut().enumerate() {
                *b = c
                    .members
                    .iter()
                    .flat_map(|m| raft_items(&m.data, p as u64))
                    .map(|i| i.index)
                    .max()
                    .unwrap_or_default();
            }
        }
        // Starts dispatched while the member is down, mid-swap: the down
        // member last advertised the previous build, so nothing may latch.
        publish_starts(&mut c, other, &mut published, 3);
        assert_start_dispatch_pre_latch(&c, &format!("node {id} down for its upgrade"));
        c.start(id, Bin::New);
        wait_ready(&c, id);
        publish_starts(&mut c, id, &mut published, 3);
        let old_left =
            (0..NODES).any(|j| c.members[j].child.as_ref().map(|x| x.1) == Some(Bin::Old));
        if old_left {
            assert_eq!(
                c.latch_refusals(),
                0,
                "latch recorded while an old member is present\n{}",
                tail(&c.all_logs())
            );
            assert_start_dispatch_pre_latch(&c, &format!("after upgrading node {id}"));
            if id == 1 {
                // Rollback before commit: HEAD node 1 goes back to the
                // previous build on its own data and keeps working.
                kill_and_await_reelection(&mut c, 1);
                c.start(1, Bin::Old);
                wait_ready(&c, 1);
                wait_all_partitions_led(&c);
                publish_starts(&mut c, 1, &mut published, 3);
                publish_starts(&mut c, 0, &mut published, 3);
                keys.extend(create_instances(&c, 1, 2));
                assert_visible_everywhere(&mut c, &keys);
                assert!(
                    c.running(1),
                    "the previous build refused node 1's pre-latch HEAD data\n{}",
                    tail(&c.log_of_boot(1, c.last_boot(1)))
                );
                assert_start_dispatch_pre_latch(&c, "after rolling node 1 back");
                c.assert_no_divergence("after rolling node 1 back before the latch");
                // ... and rolls forward again.
                kill_and_await_reelection(&mut c, 1);
                c.start(1, Bin::New);
                wait_ready(&c, 1);
                publish_starts(&mut c, 1, &mut published, 3);
                assert_start_dispatch_pre_latch(&c, "after rolling node 1 forward again");
            }
        }
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }
    // Pre-latch traffic really dispatched starts (non-vacuous).
    assert!(
        c.members
            .iter()
            .any(|m| journal_mentions(&m.data, "StartInstanceDispatched")),
        "no cross-partition start was dispatched before the latch\n{}",
        tail(&c.all_logs())
    );

    // Every member advertises the feature now: the transition commits.
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut via = 0;
    // Every member journals the latch; the receipts and acks land in the
    // journals of the members that write the target and sender partitions
    // (a member journals only the partitions it writes), so those are
    // checked cluster-wide.
    let committed = |c: &Cluster| {
        c.members
            .iter()
            .all(|m| journal_mentions(&m.data, ACK_EVENTS[0]))
            && ACK_EVENTS[1..]
                .iter()
                .all(|e| c.members.iter().any(|m| journal_mentions(&m.data, e)))
    };
    while !committed(&c) {
        assert!(
            Instant::now() < deadline,
            "the start-dispatch-ack latch never committed on every member\n{}",
            tail(&c.all_logs())
        );
        publish_starts(&mut c, via, &mut published, 2);
        via = (via + 1) % NODES;
        std::thread::sleep(Duration::from_millis(500));
    }
    drive_until_covered(
        &mut c,
        &mut keys,
        "the post-latch workload",
        |d, p, applied| {
            raft_items(d, p)
                .iter()
                .any(|i| i.stamped && i.index <= applied)
        },
    );
    c.assert_no_divergence("after the latch");
    assert_latch_ordering(&c, &barrier);
    assert_starts_exactly_once(&mut c, published);
}

/// Process id of the ad-hoc script-tool probe (#3177).
const SCRIPT_TOOLS_PROCESS: &str = "upg_script_tools";
/// Job type of the probe's AI Agent container (the agent job).
const SCRIPT_TOOLS_AGENT: &str = "upg-script-tools-agent";
/// Job type of the probe's `Hold` tool step, which keeps a seeded script-tool
/// path (and its scope) live across snapshot recovery.
const SCRIPT_TOOLS_HOLD: &str = "upg-script-tools-hold";

/// An AI Agent ad-hoc container (agent job type [`SCRIPT_TOOLS_AGENT`]) with
/// one inline-FEEL script-task tool `Script` (#2906) chained to a service
/// task `Hold` (job type [`SCRIPT_TOOLS_HOLD`]), with DI. Its instances park
/// on the agent job; a turn that activates `Script` with a
/// `toolCall {id, a, b}` evaluates `3 * (a + b)` into the path's scope, then
/// parks on `Hold` with that seeded path scope live; completing `Hold` ends
/// the path and collects `{id, content}` into `toolCallResults`.
fn script_tools_bpmn() -> String {
    let id = SCRIPT_TOOLS_PROCESS;
    let agent = SCRIPT_TOOLS_AGENT;
    let hold = SCRIPT_TOOLS_HOLD;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:adHocSubProcess id="AI_Agent">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="{agent}" />
        <zeebe:adHoc outputCollection="toolCallResults" outputElement="={{id: toolCall.id, content: toolCallResult}}" />
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:scriptTask id="Script">
        <bpmn:extensionElements>
          <zeebe:script expression="=3 * (inputA + inputB)" resultVariable="toolCallResult" />
          <zeebe:ioMapping>
            <zeebe:input source="=toolCall.a" target="inputA" />
            <zeebe:input source="=toolCall.b" target="inputB" />
          </zeebe:ioMapping>
        </bpmn:extensionElements>
        <bpmn:outgoing>s1</bpmn:outgoing>
      </bpmn:scriptTask>
      <bpmn:serviceTask id="Hold">
        <bpmn:extensionElements><zeebe:taskDefinition type="{hold}" /></bpmn:extensionElements>
        <bpmn:incoming>s1</bpmn:incoming>
      </bpmn:serviceTask>
      <bpmn:sequenceFlow id="s1" sourceRef="Script" targetRef="Hold" />
    </bpmn:adHocSubProcess>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="AI_Agent" />
    <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="AI_Agent_di" bpmnElement="AI_Agent" isExpanded="true"><dc:Bounds x="200" y="100" width="300" height="200" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Script_di" bpmnElement="Script"><dc:Bounds x="230" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Hold_di" bpmnElement="Hold"><dc:Bounds x="370" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="s1_di" bpmnElement="s1"><di:waypoint x="330" y="200" /><di:waypoint x="370" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="570" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="200" /><di:waypoint x="200" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="500" y="200" /><di:waypoint x="570" y="200" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Activates up to 32 agent jobs of the script-tool probe through `via`
/// (short lease, so an unanswered job is re-activatable later). Returns
/// `(jobKey, toolCallResults)` per job; empty on a transient error.
fn activate_agent_jobs(c: &Cluster, via: usize) -> Vec<(String, serde_json::Value)> {
    activate_jobs(c, via, SCRIPT_TOOLS_AGENT, "toolCallResults")
}

/// Activates up to 32 `job_type` jobs through `via` (short lease, so an
/// unanswered job is re-activatable later). Returns `(jobKey, variables[var])`
/// per job; empty on a transient error.
fn activate_jobs(
    c: &Cluster,
    via: usize,
    job_type: &str,
    var: &str,
) -> Vec<(String, serde_json::Value)> {
    let body = format!(
        r#"{{"type":"{job_type}","worker":"upgrade-harness","timeout":3000,"maxJobsToActivate":32}}"#
    );
    let Some((200, resp)) = request(c.port(via), "POST", "/v2/jobs/activation", Some(&body)) else {
        return Vec::new();
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&resp) else {
        return Vec::new();
    };
    v["jobs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|j| {
            let key = match &j["jobKey"] {
                serde_json::Value::String(k) => k.clone(),
                serde_json::Value::Number(n) => n.to_string(),
                _ => return None,
            };
            Some((key, j["variables"][var].clone()))
        })
        .collect()
}

/// Whether `results` (an agent job's `toolCallResults`) holds the script
/// tool's evaluated output for `toolCall {id: "call-1", a: 3, b: 5}`.
fn holds_script_result(results: &serde_json::Value) -> bool {
    results.as_array().is_some_and(|rs| {
        rs.iter()
            .any(|r| r["id"] == "call-1" && r["content"].as_f64() == Some(24.0))
    })
}

/// Starts one agent turn on each of `n` parked script-tool probe instances:
/// every first-turn agent job (empty `toolCallResults`) is completed with an
/// ad-hoc result activating the script tool `Script`; then waits until `n`
/// distinct `Hold` jobs are activatable carrying the script's evaluated
/// `toolCallResult`. Proves a script tool evaluates inline on the cluster and
/// leaves each seeded tool path live (parked on `Hold`) for the snapshot.
///
/// Termination keys only on the observed `Hold` jobs, never on a successful
/// completion response: a completion that commits but whose response is lost
/// still produces its `Hold` job.
fn start_script_tool_turns(c: &Cluster, n: usize) {
    let complete = r#"{"result":{"type":"adHocSubProcess","activateElements":[{"elementId":"Script","variables":{"toolCall":{"id":"call-1","a":3,"b":5},"toolCallResult":""}}]}}"#;
    let mut held = std::collections::BTreeSet::new();
    let mut via = 0;
    wait_for(
        &format!("{n} script-tool paths to evaluate and park on Hold"),
        Duration::from_secs(180),
        || {
            for (key, results) in activate_agent_jobs(c, via) {
                if results.as_array().is_some_and(Vec::is_empty) {
                    let path = format!("/v2/jobs/{key}/completion");
                    let _ = request(c.port(via), "POST", &path, Some(complete));
                }
            }
            for (key, result) in activate_jobs(c, via, SCRIPT_TOOLS_HOLD, "toolCallResult") {
                if result.as_f64() == Some(24.0) {
                    held.insert(key);
                }
            }
            via = (via + 1) % NODES;
            held.len() >= n
        },
        c,
    );
}

/// After recovery: completes every parked `Hold` job (whose `toolCallResult`
/// must still be the script's output, i.e. the seeded path scope survived),
/// then waits until `n` re-emitted agent jobs carry the collected result,
/// which the container's `outputElement` reads from that recovered path
/// scope. Termination keys on the evaluated agent jobs only, so a lost
/// completion response cannot wedge the wait.
fn finish_held_script_tools(c: &Cluster, n: usize, phase: &str) {
    let mut evaluated = std::collections::BTreeSet::new();
    let mut via = 0;
    wait_for(
        &format!("{n} held script-tool paths to finish {phase}"),
        Duration::from_secs(180),
        || {
            for (key, result) in activate_jobs(c, via, SCRIPT_TOOLS_HOLD, "toolCallResult") {
                assert_eq!(
                    result.as_f64(),
                    Some(24.0),
                    "a held script-tool path lost its scope {phase} (job {key})\n{}",
                    tail(&c.all_logs())
                );
                let path = format!("/v2/jobs/{key}/completion");
                let _ = request(c.port(via), "POST", &path, Some("{}"));
            }
            for (key, results) in activate_agent_jobs(c, via) {
                if holds_script_result(&results) {
                    evaluated.insert(key);
                }
            }
            via = (via + 1) % NODES;
            evaluated.len() >= n
        },
        c,
    );
}

/// #3177: ad-hoc script tools (#2906, `adhoc-script-tools-v1`) on a real
/// 3-node, RF=3 mixed-binary cluster, rolled from a build that predates the
/// capability onto HEAD:
///
/// 1. **fencing** — while any member runs the old binary, a deployment
///    carrying a script-task ad-hoc tool is refused (it would wedge the old
///    member's apply) and nothing diverges;
/// 2. **replay across the upgrade** — once every member runs HEAD the
///    deployment is accepted, the leader marks entries `adhoc_script_tools`,
///    a script tool evaluates inline on every partition and its path parks
///    on `Hold` with the result in its seeded scope, and the raw Raft logs
///    order every
///    pre-upgrade entry before the first marked one;
/// 3. **snapshot recovery** — every member in turn is restarted from a forced
///    journal snapshot plus a tail, holding the live seeded tool paths, and
///    rejoins with its log matching the leader prefix and fresh digest claims
///    on every partition; the held paths then finish from their recovered
///    scope and the result reaches the agent's `toolCallResults`;
/// 4. **rollback refusal** — the old binary on post-upgrade data exits
///    instead of applying it, and an old replacement member is refused at the
///    join handshake.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn adhoc_script_tools_survive_a_real_rolling_upgrade() {
    if feature() != "adhoc-script-tools-v1" {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs an old build \
             lacking adhoc-script-tools-v1)",
            feature()
        );
        return;
    }
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("script-tools");
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // ---- Phase 1: rolling upgrade; a script-tool deployment is fenced while
    // an old member remains.
    let mut barrier = vec![0u64; PARTITIONS as usize];
    for id in 0..NODES {
        if id + 1 == NODES {
            drive_until_covered(
                &mut c,
                &mut keys,
                "the pre-upgrade workload",
                |d, p, applied| raft_items(d, p).iter().any(|i| i.index <= applied),
            );
        }
        kill_and_await_reelection(&mut c, id);
        if id + 1 == NODES {
            for (p, b) in barrier.iter_mut().enumerate() {
                *b = c
                    .members
                    .iter()
                    .flat_map(|m| raft_items(&m.data, p as u64))
                    .map(|i| i.index)
                    .max()
                    .unwrap_or_default();
            }
        }
        c.start(id, Bin::New);
        wait_ready(&c, id);
        keys.extend(create_instances(&c, id, 2));
        assert_visible_everywhere(&mut c, &keys);
        let old_left = (0..NODES)
            .filter(|&j| c.members[j].child.as_ref().map(|x| x.1) == Some(Bin::Old))
            .count();
        // Probe once exactly one old member remains: crashing that sole old
        // member (if it leads partition 0) leaves only upgraded voters, so the
        // re-election is guaranteed to land on an upgraded member. With two
        // old members left, crashing the old leader can elect the other one.
        if old_left == 1 {
            // The capability fence runs where partition 0 accepts writes: a
            // deployment through an upgraded member is forwarded to the
            // partition-0 leader, and an old leader would parse (and journal)
            // the script as a plain service-task tool instead of fencing it.
            // Pin the probe to an upgraded partition-0 leader.
            ensure_partition0_led_by_new(&mut c);
            // A definite answer from the upgraded member: the script-tool
            // deployment must be refused, naming the capability. The fence
            // answers 503 (DEPLOY_MODEL_CAPABILITY_UNAVAILABLE), so a 5xx that
            // names the capability is definite; other 5xx are retried.
            let mut answer = None;
            wait_for(
                &format!("a definite answer to a mixed-cluster script-tool deploy via node {id}"),
                Duration::from_secs(90),
                || {
                    answer = deploy_attempt(&c, id, "script-tools.bpmn", &script_tools_bpmn())
                        .filter(|(status, raw)| {
                            *status < 500 || raw.contains("adhoc-script-tools-v1")
                        });
                    answer.is_some()
                },
                &c,
            );
            let (status, raw) = answer.expect("answered");
            assert_ne!(
                status, 200,
                "a script-tool deployment was accepted while an old member is present\n{raw}"
            );
            assert!(
                raw.contains("adhoc-script-tools-v1"),
                "the mixed-cluster refusal does not name adhoc-script-tools-v1 ({status})\n{raw}"
            );
            assert_eq!(
                c.latch_refusals(),
                0,
                "latch recorded while an old member is present\n{}",
                tail(&c.all_logs())
            );
            assert!(
                !c.members
                    .iter()
                    .any(|m| journal_mentions(&m.data, SCRIPT_TOOLS_PROCESS)),
                "a refused script-tool deployment reached a journal\n{}",
                tail(&c.all_logs())
            );
        }
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }

    // ---- Phase 2: fully upgraded. The deployment is accepted (retried until
    // the leaders see every member advertise the capability), and a script
    // tool evaluates on every partition.
    deploy_resource(&c, 0, "script-tools.bpmn", &script_tools_bpmn());
    let probes = create_on_every_partition(&c, 1, SCRIPT_TOOLS_PROCESS);
    keys.extend(probes.iter().cloned());
    assert_visible_everywhere(&mut c, &keys);
    start_script_tool_turns(&c, probes.len());
    drive_until_covered(
        &mut c,
        &mut keys,
        "the post-upgrade workload",
        |d, p, applied| {
            raft_items(d, p)
                .iter()
                .any(|i| i.stamped && i.index <= applied)
        },
    );
    c.assert_no_divergence("after the script-tool turns");

    // ---- Phase 3: snapshot recovery of every member, with script-tool
    // scope state in the snapshot.
    for id in 0..NODES {
        let checkpoint = force_journal_snapshot(&c, id);
        let applied_at_checkpoint = raft_status(&c, id).expect("node answers /debug/raft");
        grow_tail_past_checkpoint(&c, id, &checkpoint, &applied_at_checkpoint, &mut keys);
        let before = log_heads(&c);
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        assert_recovered_from_checkpoint(&c, id, &checkpoint);
        keys.extend(create_instances(&c, (id + 1) % NODES, PARTITIONS as usize));
        assert_restarted_matches_prefix(&c, id);
        // Every partition and member holds a fresh, locally applied digest
        // claim, so the no-divergence check below compares restored state.
        assert_fresh_digest_claims(&c, &before, id, &mut keys);
        assert_visible_everywhere(&mut c, &keys);
        c.assert_no_divergence(&format!("after snapshot recovery of node {id}"));
    }
    finish_held_script_tools(&c, probes.len(), "after every member's snapshot recovery");

    // ---- Phase 4: rollback refusal.
    c.kill(2);
    c.start(2, Bin::Old);
    await_rollback_refusal(&mut c, 2, "post-upgrade script-tool data");
    assert_latch_ordering(&c, &barrier);
    std::fs::remove_dir_all(&c.members[2].data).unwrap();
    let before = c.latch_refusals();
    c.start(2, Bin::Old);
    wait_for(
        "the upgraded members to refuse an old replacement member",
        Duration::from_secs(60),
        || c.latch_refusals() > before,
        &c,
    );
    keys.extend(create_instances(&c, 0, 2));
    c.kill(2);
    c.assert_no_divergence("after the rollback attempts");
}

/// Capability of the #4103 scenario: staged signal recipient output
/// (#3611 / #4052, `CLUSTER_VERSION` 21).
const SIGNAL_STAGING_FEATURE: &str = "signal-output-staging-v1";
/// Process id of the signal-recipient probe (#4103).
const SIGNAL_STAGING_PROCESS: &str = "upg_signal_staging";
/// Signal the probe's catch event waits for.
const SIGNAL_STAGING_SIGNAL: &str = "upg-signal-staging";
/// Output mappings on the probe's catch event. Each copies the instance's
/// `chunk` 2048 times (a FEEL evaluation is capped at 10M allocated elements), so the recipient's mapped output is
/// `OUTPUTS * 2048 * chunk` characters.
const SIGNAL_STAGING_OUTPUTS: usize = 48;
/// Journal bytes of one fan-out command, taken from the engine itself so the
/// size guard tracks production. A recipient whose output journals more than
/// this is staged across commands once the cluster runs version 21.
const FANOUT_BYTE_BUDGET: u64 = nanobpmn_engine_core::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND;
/// Journal records of a staged delivery (`Event::SignalOutputStaged`,
/// `Event::SignalOutputCommitted`), as externally tagged JSON variant names.
const STAGED_RECORD: &str = "\"SignalOutputStaged\"";
const COMMITTED_RECORD: &str = "\"SignalOutputCommitted\"";
/// The leader's mark on a staged-output entry and the cluster version it
/// implies (`nano-server-raft` `command.rs`), as serialized in a Raft log item.
const STAGING_MARK: &str = "\"signal_output_staging\":true";
const VERSION_21_STAMP: &str = "\"cluster_version\":21";
/// openraft's INFO line (target `openraft::core::sm::worker`) once a state
/// machine installed a snapshot streamed from the leader.
const SNAPSHOT_INSTALLED: &str = "Done install complete snapshot";

/// `start -> signal catch (SIGNAL_STAGING_OUTPUTS output mappings) -> end`,
/// with DI. Instances wait for [`SIGNAL_STAGING_SIGNAL`]; on delivery each
/// mapping writes `copy<i>` = 2048 copies of the instance's `chunk`, then the
/// instance completes (which drops its variables from hot state, so the large
/// output does not stay in every later snapshot).
fn signal_staging_bpmn() -> String {
    let id = SIGNAL_STAGING_PROCESS;
    let signal = SIGNAL_STAGING_SIGNAL;
    let outputs: String = (0..SIGNAL_STAGING_OUTPUTS)
        .map(|i| {
            format!(
                r#"<zeebe:output source="=string join(for i in 1..2048 return chunk)" target="copy{i}" />"#
            )
        })
        .collect();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:signal id="sig" name="{signal}" />
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:intermediateCatchEvent id="await">
      <bpmn:extensionElements><zeebe:ioMapping>{outputs}</zeebe:ioMapping></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:signalEventDefinition signalRef="sig" />
    </bpmn:intermediateCatchEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="await" />
    <bpmn:sequenceFlow id="f2" sourceRef="await" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="await_di" bpmnElement="await"><dc:Bounds x="200" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="300" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="200" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="236" y="118" /><di:waypoint x="300" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// The create body of a probe instance whose `chunk` is `n` copies of U+0001.
/// The control character serializes as the six-byte escape `\u0001`, so an
/// `n = 1024` recipient journals about `48 * 2048 * 1024 * 6` bytes (576 MiB),
/// above [`FANOUT_BYTE_BUDGET`] (512 MiB): really oversized, with no
/// test-only budget override in the binary.
fn signal_waiter_body(n: usize) -> String {
    format!(
        r#"{{"processDefinitionId":"{SIGNAL_STAGING_PROCESS}","variables":{{"chunk":"{}"}}}}"#,
        "\\u0001".repeat(n)
    )
}

/// Characters of `chunk` for an oversized recipient.
const OVERSIZED_CHUNK: usize = 1024;

#[test]
fn oversized_signal_recipient_exceeds_the_fanout_byte_budget() {
    // The JSON body of the mapped output alone, without record overhead.
    let journal_bytes = (SIGNAL_STAGING_OUTPUTS * 2048 * OVERSIZED_CHUNK * "\\u0001".len()) as u64;
    assert!(
        journal_bytes > FANOUT_BYTE_BUDGET + FANOUT_BYTE_BUDGET / 20,
        "the oversized probe ({journal_bytes} B) must exceed the fan-out budget \
         ({FANOUT_BYTE_BUDGET} B) by a clear margin, or it would not be staged"
    );
    // A small recipient stays far below it.
    assert!((SIGNAL_STAGING_OUTPUTS * 2048 * 6) as u64 * 100 < FANOUT_BYTE_BUDGET);
}

/// Creates one probe instance (`chunk` of `n` characters) through `via`,
/// retrying transient errors. Returns its key.
fn create_signal_waiter(c: &Cluster, via: usize, n: usize) -> String {
    let body = signal_waiter_body(n);
    let mut key = None;
    wait_for(
        &format!("a committed signal-waiter create through node {via}"),
        Duration::from_secs(90),
        || match request(c.port(via), "POST", "/v2/process-instances", Some(&body)) {
            Some((200, resp)) => {
                let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
                key = v["processInstanceKey"].as_str().map(str::to_string);
                key.is_some()
            }
            _ => false,
        },
        c,
    );
    key.unwrap()
}

/// Small probe waiters (`chunk` = 1 character) until one waits on every
/// partition, so every partition's fan-out delivers recipient output.
fn small_waiters_on_every_partition(c: &Cluster, via: usize) -> Vec<String> {
    let mut keys = Vec::new();
    let mut landed = vec![false; PARTITIONS as usize];
    for _ in 0..20 * PARTITIONS {
        if landed.iter().all(|l| *l) {
            return keys;
        }
        let key = create_signal_waiter(c, via, 1);
        landed[nanobpmn_engine_core::partition_of(key.parse::<u64>().unwrap()) as usize] = true;
        keys.push(key);
    }
    assert!(
        landed.iter().all(|l| *l),
        "signal waiters never covered every partition ({landed:?})\n{}",
        placement_diagnostics(c)
    );
    keys
}

/// The state (`ACTIVE`, `COMPLETED`, ...) member `id` answers for `key`.
fn instance_state(c: &Cluster, id: usize, key: &str) -> Option<String> {
    let (code, body) = request(
        c.port(id),
        "GET",
        &format!("/v2/process-instances/{key}"),
        None,
    )?;
    (code == 200)
        .then(|| serde_json::from_str::<serde_json::Value>(&body).ok())
        .flatten()
        .and_then(|v| v["state"].as_str().map(str::to_string))
}

/// Broadcasts [`SIGNAL_STAGING_SIGNAL`] through `via` and waits until every
/// waiter in `keys` is `COMPLETED` (read through `via`, an upgraded member).
/// The broadcast is re-sent only after a long quiet period, since an
/// oversized delivery may outlast the request's read timeout: a waiter is
/// delivered at most once whatever the number of broadcasts.
fn broadcast_and_await(c: &Cluster, via: usize, keys: &[String], phase: &str) {
    let body = format!(r#"{{"signalName":"{SIGNAL_STAGING_SIGNAL}"}}"#);
    let mut last_broadcast: Option<Instant> = None;
    wait_for(
        &format!("{} signal waiter(s) to complete {phase}", keys.len()),
        Duration::from_secs(600),
        || {
            if last_broadcast.is_none_or(|t| t.elapsed() > Duration::from_secs(120)) {
                let answer = request(c.port(via), "POST", "/v2/signals/broadcast", Some(&body));
                eprintln!("[upgrade] signal broadcast {phase}: {answer:?}");
                // A 500 "outcome is unknown" may still have been applied:
                // wait out the same quiet period before re-sending.
                last_broadcast = Some(Instant::now());
                let _ = answer;
            }
            for k in keys {
                if let Some((200, body)) = request(
                    c.port(via),
                    "GET",
                    &format!("/v2/process-instances/{k}"),
                    None,
                ) {
                    assert!(
                        !body.contains(r#""hasIncident":true"#),
                        "signal waiter {k} raised an incident {phase}: {body}"
                    );
                }
            }
            keys.iter()
                .all(|k| instance_state(c, via, k).as_deref() == Some("COMPLETED"))
        },
        c,
    );
}

/// How many times `needle` occurs in the files under the member's data dir
/// outside its Raft log (the engine journal). Streams in bounded chunks:
/// an oversized delivery makes single journal records hundreds of MiB long.
fn journal_count(data: &Path, needle: &str) -> usize {
    let needle = needle.as_bytes();
    let mut count = 0;
    let mut stack = vec![data.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().and_then(|n| n.to_str()) != Some("raft") {
                    stack.push(path);
                }
                continue;
            }
            let Ok(mut f) = std::fs::File::open(&path) else {
                continue;
            };
            // `carry` keeps the last `needle.len() - 1` bytes so a match
            // straddling two reads is counted exactly once.
            let mut carry: Vec<u8> = Vec::new();
            let mut buf = vec![0u8; 8 << 20];
            loop {
                let n = match f.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                carry.extend_from_slice(&buf[..n]);
                count += carry.windows(needle.len()).filter(|w| *w == needle).count();
                let keep = carry.len().min(needle.len() - 1);
                carry.drain(..carry.len() - keep);
            }
        }
    }
    count
}

#[test]
fn journal_count_finds_records_straddling_read_chunks() {
    let dir = std::env::temp_dir().join(format!("nano-journal-count-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("raft")).unwrap();
    let mut body = vec![b'x'; (8 << 20) - 5];
    body.extend_from_slice(STAGED_RECORD.as_bytes());
    body.extend_from_slice(STAGED_RECORD.as_bytes());
    std::fs::write(dir.join("journal.ndjson"), &body).unwrap();
    // The Raft log is not the journal.
    std::fs::write(dir.join("raft").join("seg-0.ndjson"), STAGED_RECORD).unwrap();
    assert_eq!(journal_count(&dir, STAGED_RECORD), 2);
    assert_eq!(journal_count(&dir, COMMITTED_RECORD), 0);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Per partition, the instance and job state counts member `id` holds in its
/// engine (`/debug/instances`, the `instances={..} jobs={..}` part).
fn engine_states(c: &Cluster, id: usize) -> Option<Vec<String>> {
    let (code, body) = request(c.port(id), "GET", "/debug/instances", None)?;
    if code != 200 {
        return None;
    }
    let mut out = vec![String::new(); PARTITIONS as usize];
    let mut current = None;
    for line in body.lines() {
        if let Some(p) = line.strip_prefix("partition=") {
            current = p
                .split_whitespace()
                .next()
                .and_then(|p| p.parse::<usize>().ok());
        } else if let (Some(p), Some(rest)) = (current, line.trim().strip_prefix("instances=")) {
            let summary = rest.split(" activated_idx=").next().unwrap_or(rest);
            if let Some(slot) = out.get_mut(p) {
                *slot = format!("instances={summary}");
            }
        }
    }
    Some(out)
}

/// Every running member holds the same instance and job states on every
/// partition (polled while followers apply the tail).
fn assert_same_engine_states(c: &Cluster, phase: &str) {
    let live: Vec<usize> = (0..NODES)
        .filter(|&j| c.members[j].child.is_some())
        .collect();
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let last: Vec<Option<Vec<String>>> = live.iter().map(|&j| engine_states(c, j)).collect();
        if last.iter().all(Option::is_some)
            && last.windows(2).all(|w| w[0] == w[1])
            && last[0]
                .as_ref()
                .is_some_and(|s| s.iter().all(|p| !p.is_empty()))
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{phase}: members hold different engine states: {last:#?}\n{}",
            tail(&c.all_logs())
        );
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// Per partition, `purged` from member `id`'s Raft debug view (-1 if none).
fn raft_purged(c: &Cluster, id: usize) -> Option<Vec<i128>> {
    let (code, body) = request(c.port(id), "GET", "/debug/raft", None)?;
    if code != 200 {
        return None;
    }
    let mut out = vec![-1i128; PARTITIONS as usize];
    for line in body.lines() {
        let p = kv(line, "partition").and_then(|p| usize::try_from(p).ok());
        let purged = line
            .split_whitespace()
            .find_map(|t| t.strip_prefix("purged=")?.parse::<i128>().ok());
        if let (Some(p), Some(purged)) = (p, purged)
            && let Some(slot) = out.get_mut(p)
        {
            *slot = purged;
        }
    }
    Some(out)
}

/// The member whose data dir projects partition `p`'s read model: the
/// partition's owner, the one member journaling its engine events.
fn journal_owner(c: &Cluster, p: u64) -> usize {
    c.members
        .iter()
        .position(|m| m.data.join(format!("read-model.p{p}.sqlite")).exists())
        .unwrap_or_else(|| panic!("no member projects partition {p}"))
}

/// On partition `p`, every member's Raft log carries the same, non-empty set
/// of entries marked `signal_output_staging` (version 21).
fn assert_marked_entries_agree(c: &Cluster, p: u64) {
    // Compare only through a common applied cutoff: a marked tail entry may
    // still be replicating to one member while the prefix already agrees.
    // Wait until that cutoff covers every marked entry any member holds, so
    // the comparison cannot pass vacuously on a lagging floor.
    let mut floor = -1i128;
    wait_for(
        &format!("partition {p}: every member to apply the marked entries"),
        Duration::from_secs(120),
        || {
            let Some(f) = committed_floor(c).map(|f| f[p as usize]) else {
                return false;
            };
            let newest = c
                .members
                .iter()
                .flat_map(|m| raft_items(&m.data, p))
                .filter(|i| i.payload.contains(STAGING_MARK))
                .map(|i| i128::from(i.index))
                .max();
            floor = f;
            newest.is_some_and(|n| n <= f)
        },
        c,
    );
    let marked: Vec<Vec<u64>> = c
        .members
        .iter()
        .map(|m| {
            raft_items(&m.data, p)
                .into_iter()
                .filter(|i| i128::from(i.index) <= floor && i.payload.contains(STAGING_MARK))
                .map(|i| i.index)
                .collect()
        })
        .collect();
    eprintln!("[upgrade] partition {p}: marked entries through {floor} per member {marked:?}");
    assert!(
        !marked[0].is_empty() && marked.windows(2).all(|w| w[0] == w[1]),
        "partition {p}: members disagree on (or lack) the marked staged-output entries: {marked:?}"
    );
}

/// Waits until member `id` has applied, on every partition, at least what
/// the partition's leader had applied when the wait started.
fn wait_caught_up(c: &Cluster, id: usize) {
    wait_all_partitions_led(c);
    let mut target: Vec<Option<i128>> = vec![None; PARTITIONS as usize];
    wait_for(
        &format!("node {id} to catch up with every partition leader"),
        Duration::from_secs(180),
        || {
            let Some(mine) = raft_status(c, id) else {
                return false;
            };
            (0..PARTITIONS as usize).all(|p| {
                if target[p].is_none() {
                    target[p] = usize::try_from(mine[p].0)
                        .ok()
                        .filter(|l| *l < NODES)
                        .and_then(|leader| raft_status(c, leader))
                        .map(|s| s[p].1);
                }
                target[p].is_some_and(|want| mine[p].1 >= want)
            })
        },
        c,
    );
}

/// No member's Raft log carries a staged-output mark or the version-21 stamp.
fn assert_no_version_21_entry(c: &Cluster, phase: &str) {
    for m in &c.members {
        for p in 0..PARTITIONS {
            for item in raft_items(&m.data, p) {
                assert!(
                    !item.payload.contains(STAGING_MARK)
                        && !item.payload.contains(VERSION_21_STAMP),
                    "{phase}: node {} partition {p} logged a version-21 entry while an old member \
                     is present: {item:?}",
                    m.id
                );
            }
        }
    }
}

/// #4103 (RELEASE.md section 1e2): staged signal recipient output
/// (`signal-output-staging-v1`, cluster version 21) on a real 3-node, RF=3
/// cluster rolled from the previous release (which predates it) onto HEAD:
///
/// 1. **mixed cluster** — with one old member and two upgraded ones, a signal
///    broadcast delivers a small recipient on every partition and one
///    recipient whose output is above the fan-out byte budget. The leaders
///    propose no marked (version-21) entry, nothing is staged, every member
///    holds the same engine state and nothing diverges;
/// 2. **fully upgraded** — the leaders mark entries
///    `signal_output_staging` (version 21), and an oversized recipient is
///    really staged: the journal holds `SignalOutputStaged` records followed
///    by `SignalOutputCommitted` on every member, and every member agrees;
/// 3. **restart and replay** — every member in turn is restarted and replays
///    its journal (staged records included) to the same state as its peers,
///    with fresh agreeing digest claims;
/// 4. **snapshot install** — one member is stopped, the leaders' logs are
///    compacted past its last applied index, and on restart it catches up by
///    installing a snapshot streamed from the leader, to the same state;
/// 5. **rollback refusal** — the previous release's binary started on that
///    upgraded data directory refuses it with an explicit incompatibility
///    error, and an old replacement member is refused at the join handshake.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn signal_output_staging_survives_a_real_rolling_upgrade() {
    if feature() != SIGNAL_STAGING_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs an old build \
             lacking {SIGNAL_STAGING_FEATURE})",
            feature()
        );
        return;
    }
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("signal-staging");
    // openraft's snapshot-install line is INFO; keep the rest at the default.
    c.env.push((
        "RUST_LOG",
        "info,openraft=warn,openraft::core::sm::worker=info",
    ));
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    deploy_resource(&c, 0, "signal-staging.bpmn", &signal_staging_bpmn());
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // ---- Step 1: two members upgraded, one old member present.
    for id in 0..NODES - 1 {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        keys.extend(create_instances(&c, id, 2));
        assert_visible_everywhere(&mut c, &keys);
    }
    // The old member may lead every partition, and then the broadcast never
    // reaches an upgraded leader's capability gate. Restart it on the OLD
    // binary: while it is down only upgraded members can win the elections.
    let old_member = NODES - 1;
    let restart_old = |c: &mut Cluster| {
        kill_and_await_reelection(c, old_member);
        c.start(old_member, Bin::Old);
        wait_ready(c, old_member);
        wait_all_partitions_led(c);
    };
    restart_old(&mut c);
    let mut waiters = small_waiters_on_every_partition(&c, 0);
    let oversized_mixed = create_signal_waiter(&c, 0, OVERSIZED_CHUNK);
    waiters.push(oversized_mixed.clone());
    let mixed_partition =
        nanobpmn_engine_core::partition_of(oversized_mixed.parse::<u64>().unwrap());
    let led_by_upgraded = |c: &Cluster| {
        let mut leader = None;
        wait_for(
            &format!("every live member to agree on partition {mixed_partition}'s leader"),
            Duration::from_secs(60),
            || {
                leader = partition_leader(c, mixed_partition);
                leader.is_some()
            },
            c,
        );
        leader
    };
    const MAX_RESTARTS: usize = 5;
    let mut leader = led_by_upgraded(&c);
    let mut restarts = 0;
    while leader.is_some_and(|l| l >= old_member) && restarts < MAX_RESTARTS {
        restart_old(&mut c);
        restarts += 1;
        leader = led_by_upgraded(&c);
    }
    assert!(
        leader.is_some_and(|l| l < old_member),
        "partition {mixed_partition} (the oversized waiter's) is led by node {leader:?}, not an \
         upgraded member, after {restarts} restart(s) of old node {old_member}: the mixed \
         broadcast would not exercise the upgraded leader's capability gate"
    );
    broadcast_and_await(&c, 0, &waiters, "with an old member present");
    let leader_after = led_by_upgraded(&c);
    assert!(
        leader_after.is_some_and(|l| l < old_member),
        "partition {mixed_partition} (the oversized waiter's) moved to node {leader_after:?} \
         during the mixed broadcast: it was not handled by an upgraded leader"
    );
    assert_eq!(
        c.latch_refusals(),
        0,
        "latch recorded while an old member is present\n{}",
        tail(&c.all_logs())
    );
    assert_same_engine_states(&c, "mixed cluster");
    assert_no_version_21_entry(&c, "mixed cluster");
    for m in &c.members {
        assert_eq!(
            journal_count(&m.data, STAGED_RECORD),
            0,
            "node {} staged signal output while an old member is present",
            m.id
        );
    }
    c.assert_no_divergence("mixed cluster");

    // ---- Step 2: upgrade the last member; marked entries and a staged
    // oversized recipient.
    let last = NODES - 1;
    drive_until_covered(
        &mut c,
        &mut keys,
        "the pre-upgrade workload",
        |d, p, applied| raft_items(d, p).iter().any(|i| i.index <= applied),
    );
    kill_and_await_reelection(&mut c, last);
    let mut barrier = vec![0u64; PARTITIONS as usize];
    for (p, b) in barrier.iter_mut().enumerate() {
        *b = c
            .members
            .iter()
            .flat_map(|m| raft_items(&m.data, p as u64))
            .map(|i| i.index)
            .max()
            .unwrap_or_default();
    }
    c.start(last, Bin::New);
    wait_ready(&c, last);
    keys.extend(create_instances(&c, last, 2));
    assert_visible_everywhere(&mut c, &keys);
    drive_until_covered(
        &mut c,
        &mut keys,
        "the post-upgrade workload",
        |d, p, applied| {
            let after = barrier[p as usize];
            raft_items(d, p)
                .iter()
                .any(|i| i.stamped && i.index <= applied && i.payload.contains(VERSION_21_STAMP))
                && raft_batches(d, p)
                    .iter()
                    .any(|(i, b)| *i > after && *i <= applied && !b["digest"].is_null())
        },
    );
    let staged_partition =
        |key: &str| nanobpmn_engine_core::partition_of(key.parse::<u64>().unwrap());
    let mut waiters = small_waiters_on_every_partition(&c, 0);
    let oversized = create_signal_waiter(&c, 0, OVERSIZED_CHUNK);
    let p = staged_partition(&oversized);
    // Only the partition's owner journals its events (and projects its read
    // model); the other members hold its replicated Raft log.
    let owner = journal_owner(&c, p);
    let staged_before = journal_count(&c.members[owner].data, STAGED_RECORD);
    let committed_before = journal_count(&c.members[owner].data, COMMITTED_RECORD);
    waiters.push(oversized.clone());
    broadcast_and_await(&c, 0, &waiters, "after the upgrade");
    assert_same_engine_states(&c, "after the staged delivery");
    let staged = journal_count(&c.members[owner].data, STAGED_RECORD) - staged_before;
    let committed = journal_count(&c.members[owner].data, COMMITTED_RECORD) - committed_before;
    eprintln!(
        "[upgrade] partition {p} (owner node {owner}): {staged} SignalOutputStaged and \
         {committed} SignalOutputCommitted record(s) for the oversized recipient"
    );
    // Over the budget, the output cannot fit one command: at least two
    // staged pieces, then the commit.
    assert!(
        staged >= 2 && committed >= 1,
        "the oversized recipient {oversized} was not staged on partition {p} \
         ({staged} staged, {committed} committed record(s))\n{}",
        tail(&c.all_logs())
    );
    // Every member replicated the same marked entries of the staged delivery.
    assert_marked_entries_agree(&c, p);
    c.assert_no_divergence("after the staged delivery");
    assert_digest_cutover_agreed(&c, &barrier);
    // Read before compaction (step 4) purges the logs: nothing marked at or
    // below the barrier, marked entries after it, replicas agree.
    assert_latch_ordering(&c, &barrier);

    // ---- Step 3: restart every member in turn; each replays its journal
    // (staged records included) to its peers' state. From here on the Raft
    // logs keep no entries below a snapshot, so step 4's follower must
    // install one.
    for id in 0..NODES {
        let before = log_heads(&c);
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        // Wait for the restarted member to catch up before reading its log.
        assert_restarted_matches_prefix(&c, id);
        let log = strip_ansi(&c.log_of_boot(id, c.last_boot(id)));
        let recovered = log.lines().filter(|l| l.contains(RECOVERED)).count();
        assert!(
            recovered > 0,
            "node {id}: no `{RECOVERED}` line after its restart\n{}",
            tail(&log)
        );
        assert_fresh_digest_claims(&c, &before, id, &mut keys);
        assert_visible_everywhere(&mut c, &keys);
        assert_same_engine_states(&c, &format!("after the restart of node {id}"));
        assert_eq!(
            instance_state(&c, id, &oversized).as_deref(),
            Some("COMPLETED"),
            "node {id} lost the staged delivery on replay"
        );
        c.assert_no_divergence(&format!("after the restart of node {id}"));
    }

    // ---- Step 4: a member that falls behind the purge point catches up by
    // installing a snapshot.
    // The leaders keep no log entry below their snapshot and snapshot
    // whenever the log is quiet, so a stopped member falls behind the purge
    // point. Every member restarts with that setting first. (With the whole
    // log purged there is no shared log interval left to compare, so these
    // members are checked by applied index and engine state.)
    c.env.push(("NANOBPMN_RAFT_KEEP_LOGS", "0"));
    c.env.push(("NANOBPMN_RAFT_LAGGING_RETAIN", "0"));
    c.env.push(("NANOBPMN_RAFT_PURGE_BATCH", "1"));
    c.env.push(("NANOBPMN_RAFT_COMPACT_TICK_MS", "1000"));
    c.env.push(("NANOBPMN_RAFT_SNAPSHOT_LOGS", "50"));
    c.env.push(("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0"));
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        wait_caught_up(&c, id);
    }
    let behind = NODES - 1;
    let applied_before = raft_status(&c, behind).expect("node answers the raft debug view");
    kill_and_await_reelection(&mut c, behind);
    // Plain traffic grows every partition's log past the stopped member. (A
    // signal broadcast is best-effort while a partition's owner is down, so it
    // is not part of this step.)
    wait_for(
        &format!("every partition leader to purge its log past node {behind}'s applied index"),
        Duration::from_secs(420),
        || {
            let Some(status) = raft_status(&c, 0) else {
                return false;
            };
            let purged = (0..PARTITIONS as usize).all(|p| {
                usize::try_from(status[p].0)
                    .ok()
                    .and_then(|leader| raft_purged(&c, leader))
                    .is_some_and(|purged| purged[p] > applied_before[p].1)
            });
            if !purged {
                // Grow the logs until the next snapshot purges them.
                keys.extend(create_instances(&c, 0, 15));
            }
            purged
        },
        &c,
    );
    c.start(behind, Bin::New);
    wait_ready(&c, behind);
    // Caught up first, then its log is read.
    wait_caught_up(&c, behind);
    let log = strip_ansi(&c.log_of_boot(behind, c.last_boot(behind)));
    let installs = log.matches(SNAPSHOT_INSTALLED).count();
    assert!(
        installs >= PARTITIONS as usize,
        "node {behind}: {installs} snapshot install(s) for {PARTITIONS} partitions behind the \
         purge point\n{}",
        tail(&log)
    );
    keys.extend(create_instances(&c, behind, PARTITIONS as usize));
    assert_visible_everywhere(&mut c, &keys);
    assert_same_engine_states(&c, "after the snapshot install");
    c.assert_no_divergence("after the snapshot install");

    // ---- Step 5: the previous release refuses the upgraded data directory.
    c.kill(behind);
    c.start(behind, Bin::Old);
    await_rollback_refusal(&mut c, behind, "post-upgrade signal-staging data");
    std::fs::remove_dir_all(&c.members[behind].data).unwrap();
    let before = c.latch_refusals();
    c.start(behind, Bin::Old);
    wait_for(
        "the upgraded members to refuse an old replacement member",
        Duration::from_secs(60),
        || c.latch_refusals() > before,
        &c,
    );
    keys.extend(create_instances(&c, 0, 2));
    c.kill(behind);
    c.assert_no_divergence("after the rollback attempts");
}

/// Old binary of the #3954 enforcement scenario: the newest release that has
/// the replicated enforcement policy (`authz-enforcement-policy-v3`) but no
/// operator setting to turn it on (#4083). Selected by
/// `NANO_UPGRADE_FEATURE=engine-authorization-enforcement` with the release
/// pinned in `.github/workflows/upgrade-harness-nightly.yml`, since the
/// setting is not a cluster capability `scripts/upgrade-harness.sh old-ref`
/// can derive a release from.
const ENFORCEMENT_FEATURE: &str = "engine-authorization-enforcement";
/// The setting's environment variable (`server/src/engine_enforcement.rs`).
const ENFORCEMENT_ENV: &str = "NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT";
/// A process the harness's caller is never granted to start: creating one is
/// the unauthorized write.
const ENFORCEMENT_PROBE: &str = "upg_enforcement_probe";

/// One JSON `POST` through `via`; `None` when the member did not answer.
fn post(c: &Cluster, via: usize, path: &str, body: &str) -> Option<(u16, String)> {
    request(c.port(via), "POST", path, Some(body))
}

/// Grants the harness's caller (the gateway's built-in `loopback` principal,
/// an engine `CLIENT`) `permissions` on `resource_type`/`resource_id`,
/// retrying until the grant commits.
fn grant_loopback(c: &Cluster, via: usize, resource_type: &str, resource_id: &str, perms: &[&str]) {
    let body = serde_json::json!({
        "ownerId": "loopback",
        "ownerType": "CLIENT",
        "resourceType": resource_type,
        "resourceId": resource_id,
        "permissionTypes": perms,
    })
    .to_string();
    wait_for(
        &format!("a {resource_type} grant to loopback through node {via}"),
        Duration::from_secs(60),
        || post(c, via, "/v2/authorizations", &body).is_some_and(|(s, _)| (200..300).contains(&s)),
        c,
    );
}

/// A definite answer to creating an instance of `process` through `via`: the
/// status once it is not a transient 5xx / no answer.
fn create_answer(c: &Cluster, via: usize, process: &str) -> (u16, String) {
    let body = format!(r#"{{"processDefinitionId":"{process}"}}"#);
    let mut answer = None;
    wait_for(
        &format!("a definite answer to creating {process} via node {via}"),
        Duration::from_secs(90),
        || {
            answer = post(c, via, "/v2/process-instances", &body).filter(|(s, _)| *s < 500);
            answer.is_some()
        },
        c,
    );
    answer.expect("answered")
}

/// An authorization write by the administrator (the `loopback` client holds
/// every `AUTHORIZATION` permission on `*`) through `via`: its definite status.
fn admin_write_answer(c: &Cluster, via: usize, n: usize) -> (u16, String) {
    let body = serde_json::json!({
        "ownerId": format!("upg-granted-{n}"),
        "ownerType": "USER",
        "resourceType": "MESSAGE",
        "resourceId": "*",
        "permissionTypes": ["CREATE"],
    })
    .to_string();
    let mut answer = None;
    wait_for(
        &format!("a definite answer to an administrator write via node {via}"),
        Duration::from_secs(90),
        || {
            answer = post(c, via, "/v2/authorizations", &body).filter(|(s, _)| *s < 500);
            answer.is_some()
        },
        c,
    );
    answer.expect("answered")
}

/// Engine enforcement holds through every running member: the administrator's
/// write and a granted create commit, an ungranted create is refused with 403.
fn assert_enforcing_everywhere(c: &mut Cluster, phase: &str, writes: &mut usize) {
    for id in 0..NODES {
        if !c.running(id) {
            continue;
        }
        *writes += 1;
        let (status, body) = admin_write_answer(c, id, *writes);
        assert!(
            (200..300).contains(&status),
            "{phase}: an authorized write via node {id} was refused ({status})\n{body}"
        );
        let (status, body) = create_answer(c, id, "demo");
        assert_eq!(
            status, 200,
            "{phase}: a granted create via node {id} was refused\n{body}"
        );
        let (status, body) = create_answer(c, id, ENFORCEMENT_PROBE);
        assert_eq!(
            status, 403,
            "{phase}: an ungranted create via node {id} was not rejected\n{body}"
        );
    }
}

/// #3954 case 1: the opt-in engine enforcement setting (#4083) on a rolling
/// upgrade from a release that predates it.
///
/// 0. **old cluster** — every member runs the old release (enforcement off);
///    the harness's caller is made administrator (every `AUTHORIZATION`
///    permission on `*`) and granted to start `demo` instances and read them,
///    and an ungranted create still commits (nothing is enforced yet);
/// 1. **rolling upgrade** — each member restarts on HEAD with the setting on.
///    While an old member remains, the granted workload keeps committing
///    through every member and no replica diverges, whether or not the
///    partition-0 reconcile has already turned the policy on;
/// 2. **fully upgraded** — the policy is on: through every member an
///    authorized write commits and an unauthorized one is rejected with 403;
/// 3. **rollback refusal** — a member restarted on the old release refuses
///    the enforcing data (it carries a committed cluster version the old
///    release does not support), so a rollback cannot serve the partitions
///    without the policy; the member then rejoins on HEAD and enforces.
///
/// Case 2 of #3954 (an enforcing cluster rolled from an old release that
/// itself enforces) needs a release that ships the setting.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn engine_enforcement_turns_on_across_a_real_rolling_upgrade() {
    if feature() != ENFORCEMENT_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={ENFORCEMENT_FEATURE})",
            feature()
        );
        return;
    }
    let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
    assert!(
        !binary_carries_feature(&old, ENFORCEMENT_ENV),
        "harness precondition: the old binary already ships the {ENFORCEMENT_ENV} setting"
    );
    assert!(
        binary_carries_feature(&old, "authz-enforcement-policy-v3"),
        "harness precondition: the old binary predates the replicated enforcement policy \
         (authz-enforcement-policy-v3); this scenario covers the release after it"
    );
    let mut c = Cluster::new("engine-enforcement");
    c.env.push((ENFORCEMENT_ENV, "true"));
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);

    // ---- Phase 0: the administrator and the grants exist before the setting.
    deploy_demo(&c, 0);
    deploy_resource(
        &c,
        0,
        "enforcement-probe.bpmn",
        &parked_bpmn(ENFORCEMENT_PROBE),
    );
    grant_loopback(
        &c,
        0,
        "AUTHORIZATION",
        "*",
        &["CREATE", "READ", "UPDATE", "DELETE"],
    );
    grant_loopback(
        &c,
        0,
        "PROCESS_DEFINITION",
        "demo",
        &["CREATE_PROCESS_INSTANCE"],
    );
    grant_loopback(
        &c,
        0,
        "PROCESS_DEFINITION",
        "*",
        &["READ_PROCESS_DEFINITION", "READ_PROCESS_INSTANCE"],
    );
    let (status, body) = create_answer(&c, 1, ENFORCEMENT_PROBE);
    assert_eq!(
        status, 200,
        "an ungranted create was refused before enforcement was turned on\n{body}"
    );
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // ---- Phase 1: rolling upgrade onto HEAD with the setting on.
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        for via in 0..NODES {
            keys.extend(create_instances(&c, via, 1));
        }
        assert_visible_everywhere(&mut c, &keys);
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }

    // ---- Phase 2: fully upgraded; the reconcile has turned the policy on.
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let last = post(
            &c,
            0,
            "/v2/process-instances",
            &format!(r#"{{"processDefinitionId":"{ENFORCEMENT_PROBE}"}}"#),
        );
        if last.as_ref().is_some_and(|(s, _)| *s == 403) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "engine enforcement never rejected an ungranted create; last answer {last:?}\n{}",
            tail(&c.all_logs())
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    let mut writes = 0;
    assert_enforcing_everywhere(&mut c, "after the rolling upgrade", &mut writes);
    assert_visible_everywhere(&mut c, &keys);
    c.assert_no_divergence("after enforcement turned on");

    // ---- Phase 3: rollback refusal. The old release cannot host the
    // enforcing data; the member rejoins on HEAD and enforces. First wait
    // for node 2 to apply every partition up to its leader, so the fencing
    // entries are local before it is stopped (a quorum ack alone does not
    // guarantee that).
    //
    // This does not isolate the enforcement-policy downgrade fence: every
    // release that can start this test also refuses newer version stamps
    // (e.g. `scope_teardown_stages`), so the refusal may come from an
    // unrelated stamp. The fence-specific rollback check is case 2 of
    // https://github.com/nanobpm/nano-bpm/issues/3954; the fence and its
    // stamp are pinned at unit level in `nano-server-raft`.
    assert_restarted_matches_prefix(&c, 2);
    c.kill(2);
    c.start(2, Bin::Old);
    await_rollback_refusal(&mut c, 2, "enforcing post-upgrade data");
    c.start(2, Bin::New);
    wait_ready(&c, 2);
    wait_all_partitions_led(&c);
    keys.extend(create_instances(&c, 2, 2));
    assert_visible_everywhere(&mut c, &keys);
    assert_enforcing_everywhere(&mut c, "after node 2 rejoined on HEAD", &mut writes);
    c.assert_no_divergence("after the rollback attempt");
}

/// #2691 defect class: the latch precondition must recognise a binary that
/// already ships the feature. HEAD ships every supported capability, so used
/// as the "old" binary it must be rejected; a binary without the literal (a
/// release predating the latch) must be accepted.
#[test]
fn latch_precondition_detects_an_old_binary_that_already_ships_the_feature() {
    let head = std::fs::read(common::server_bin()).expect("read the HEAD server binary");
    for feature in [
        "message-correlation-ack-v1",
        "message-correlation-ack-v2",
        "start-dispatch-ack-v1",
        "signal-output-staging-v1",
    ] {
        assert!(
            binary_carries_feature(&head, feature),
            "HEAD must be detected as shipping {feature}"
        );
        assert!(!binary_carries_feature(
            b"nanobpm message-correlation-ack-",
            feature
        ));
    }
    assert!(!binary_carries_feature(b"anything", ""));
}

/// #3399 (openraft 0.10 port): a member-by-member rolling upgrade from the
/// previous build (openraft 0.9) to this build, with traffic and visibility
/// checks while the cluster runs mixed binaries, then a crash of an upgraded
/// member. No capability latch is involved, so any old build works as
/// `NANO_UPGRADE_OLD_BIN`.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn raft_core_survives_a_real_mixed_binary_rolling_upgrade() {
    let mut c = Cluster::new("raft-rolling");
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // Replace members one at a time; after each swap the cluster runs mixed
    // binaries and must keep committing through every member.
    for id in (0..NODES).rev() {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        wait_all_partitions_led(&c);
        for via in 0..NODES {
            keys.extend(create_instances(&c, via, 2));
        }
        assert_visible_everywhere(&mut c, &keys);
        // Reads may be forwarded, so prove the replaced member itself applied
        // and agrees with every peer over the committed prefix.
        assert_restarted_matches_prefix(&c, id);
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }

    // Fully upgraded: crash a member, keep writing, bring it back.
    kill_and_await_reelection(&mut c, 1);
    keys.extend(create_instances(&c, 0, 4));
    c.start(1, Bin::New);
    wait_ready(&c, 1);
    wait_all_partitions_led(&c);
    assert_visible_everywhere(&mut c, &keys);
    assert_restarted_matches_prefix(&c, 1);
    c.assert_no_divergence("after the post-upgrade crash");
}

/// #3399: crash/recovery soak. Each round SIGKILLs one member (rotating),
/// every other round racing a forced journal snapshot request on it (a
/// best-effort race, not a phase barrier: the kill may land before, during or
/// after the tick, so these rounds add timing variety rather than guarantee an
/// interrupted snapshot),
/// keeps writing through the survivors, restarts it and checks that every
/// instance is visible on every member, that the restarted member locally
/// applied and matches every peer's committed prefix, and that no replica
/// diverged. Runs the
/// binary named by `NANO_SOAK_BIN` (`new`, default, or `old` for the baseline
/// on the previous build) for `NANO_SOAK_ROUNDS` rounds (default 9).
#[test]
#[ignore = "soak; run explicitly (NANO_SOAK_BIN=old also needs NANO_UPGRADE_OLD_BIN)"]
fn raft_core_crash_recovery_soak() {
    let bin = match std::env::var("NANO_SOAK_BIN").as_deref() {
        Ok("old") => Bin::Old,
        _ => Bin::New,
    };
    let rounds: usize = std::env::var("NANO_SOAK_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9);
    let mut c = Cluster::new("raft-soak");
    for id in 0..NODES {
        c.start(id, bin);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_instances(&c, 0, 3);
    for round in 0..rounds {
        let victim = round % NODES;
        let writer = (victim + 1) % NODES;
        keys.extend(create_instances(&c, victim, 2));
        if round % 2 == 1 {
            // Race the kill against a forced journal snapshot on the victim
            // (best-effort timing variety; see the doc comment).
            let port = c.port(victim);
            let t = std::thread::spawn(move || {
                let _ = request(port, "POST", "/debug/journal-snapshot", None);
            });
            std::thread::sleep(Duration::from_millis(5 + 7 * round as u64 % 40));
            kill_and_await_reelection(&mut c, victim);
            let _ = t.join();
        } else {
            kill_and_await_reelection(&mut c, victim);
        }
        keys.extend(create_instances(&c, writer, 3));
        c.start(victim, bin);
        wait_ready(&c, victim);
        wait_all_partitions_led(&c);
        assert_visible_everywhere(&mut c, &keys);
        assert_restarted_matches_prefix(&c, victim);
        c.assert_no_divergence(&format!("soak round {round} ({bin:?})"));
        eprintln!(
            "[soak] round {round}: killed node {victim}, {} instances visible on all members",
            keys.len()
        );
    }
}

// ---- #3675: snapshot install across a mixed 0.9/0.10-binary cluster ----

/// Per partition, member `id`'s `(snapshot, purged)` indices from
/// `/debug/raft` (-1 when none). `None` while the member does not answer.
fn raft_snapshot_status(c: &Cluster, id: usize) -> Option<Vec<(i128, i128)>> {
    let (code, body) = request(c.port(id), "GET", "/debug/raft", None)?;
    if code != 200 {
        return None;
    }
    let mut out = vec![(-1i128, -1i128); PARTITIONS as usize];
    for line in body.lines() {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
                .and_then(|v| v.parse::<i128>().ok())
        };
        let (Some(p), Some(snapshot), Some(purged)) =
            (field("partition"), field("snapshot"), field("purged"))
        else {
            continue;
        };
        if let Some(slot) = usize::try_from(p).ok().and_then(|p| out.get_mut(p)) {
            *slot = (snapshot, purged);
        }
    }
    Some(out)
}

/// One mixed-binary snapshot catch-up: `sender` (the only other member left
/// running) must ship a snapshot to `lagger`, restarted EMPTY as `lagger_bin`.
///
/// First, with every member up, instances are created through every member
/// until `sender` has compacted and purged its Raft log on every partition.
/// `lagger` is then stopped and its data wiped, so it can only catch up from a
/// snapshot. Then the third member is stopped: `sender` is the sole up-to-date
/// member and must lead every partition (an empty member can never win an
/// election against it), so every partition's snapshot crosses `sender`'s
/// binary -> `lagger_bin`. With `NANOBPMN_RAFT_MAX_RPC_BYTES` at its 64 KiB
/// floor each chunk carries at most 8 KiB, so every transfer is multi-chunk.
/// `lagger` must install a snapshot covering `sender`'s purge point on every
/// partition and answer every instance.
fn mixed_snapshot_catch_up(
    c: &mut Cluster,
    keys: &mut Vec<String>,
    sender: usize,
    lagger: usize,
    lagger_bin: Bin,
) {
    let third = (0..NODES).find(|&j| j != sender && j != lagger).unwrap();
    let sender_bin = c.members[sender].child.as_ref().map(|x| x.1).unwrap();
    let third_bin = c.members[third].child.as_ref().map(|x| x.1).unwrap();
    eprintln!("[upgrade] snapshot {sender_bin:?} node {sender} -> {lagger_bin:?} node {lagger}");

    // Grow the log past the snapshot threshold until the sender purged it on
    // every partition. This runs while every member is up: an old release
    // places a create only on a partition its receiving node owns, so with
    // the lagger down nothing ever reached the lagger's own partition and it
    // never purged. Creating through every member reaches every partition
    // under both placement policies. The lagger's data is wiped below, so it
    // still restarts empty and can only catch up from a snapshot.
    let deadline = Instant::now() + Duration::from_secs(180);
    let purged = loop {
        if let Some(s) = raft_snapshot_status(c, sender)
            && s.iter().all(|&(_, purged)| purged > 0)
        {
            break s.iter().map(|&(_, purged)| purged).collect::<Vec<_>>();
        }
        for id in 0..NODES {
            keys.extend(create_instances(c, id, 3));
        }
        assert!(
            Instant::now() < deadline,
            "node {sender} never purged its Raft log on every partition: {:?}\n{}",
            raft_snapshot_status(c, sender),
            tail(&c.all_logs())
        );
    };
    kill_and_await_reelection(c, lagger);
    let _ = std::fs::remove_dir_all(&c.members[lagger].data);

    // The third member restarts below behind the sender's purge point, so it
    // also catches up from a snapshot. A release before v0.22.0 never projects
    // what an installed snapshot carries (#3024), so let it apply every
    // instance first: its own journal then re-exports them on restart, and
    // the snapshot carries nothing it has not already projected.
    assert_receiver_caught_up(c, sender, third);
    c.kill(third);
    c.start(lagger, lagger_bin);
    wait_ready(c, lagger);
    wait_for(
        &format!("node {lagger} to install node {sender}'s snapshot on every partition"),
        Duration::from_secs(180),
        || {
            raft_snapshot_status(c, lagger).is_some_and(|s| {
                s.iter()
                    .zip(&purged)
                    .all(|(&(snapshot, _), &p)| snapshot >= p)
            })
        },
        c,
    );
    for (p, &(leader, _)) in raft_status(c, lagger).unwrap().iter().enumerate() {
        assert_eq!(
            leader, sender as i128,
            "partition {p}: the snapshot must come from node {sender}"
        );
    }

    c.start(third, third_bin);
    wait_ready(c, third);
    wait_all_partitions_led(c);
    // The restarted third member catches up from a snapshot as well. Let it
    // finish before creating more: a create committed while it is still
    // installing reaches it only through that snapshot, which a release
    // before v0.22.0 never projects (#3024).
    assert_receiver_caught_up(c, sender, third);
    let installed_keys = keys.len();
    keys.extend(create_instances(c, lagger, 3));
    if lagger_bin == Bin::Old && !old_receiver_projects_installed_snapshot() {
        // Releases before v0.22.0 never reseed their read model from a Raft
        // snapshot installed at runtime (fixed by #3024, first released in
        // v0.22.0), so such an old receiver answers 404 for instances that
        // only its snapshot carries, whichever binary sent it. That is the
        // old binary's own behaviour, not a cross-version defect: assert what
        // the install must deliver on the receiver instead — its Raft state
        // caught up with the sender and its engine state agrees with the
        // replica digests — and the full read-model visibility everywhere else.
        //
        // Reads are routed to a partition's static owner, the only member
        // that projects it (#2130), so the instances of the lagger's OWN
        // partition that only the installed snapshot carries are absent from
        // every member's answer, not just the lagger's. Instances created
        // after the install are exported normally and stay asserted.
        assert_receiver_caught_up(c, sender, lagger);
        let servable = servable_after_unprojected_install(keys, installed_keys, lagger);
        assert_visible_everywhere(c, &servable);
    } else {
        assert_visible_everywhere(c, keys);
    }
    c.assert_no_divergence("mixed snapshot catch-up");
}

/// The keys a cluster still serves after `lagger`, an old receiver that never
/// projects an installed snapshot (releases before v0.22.0), installed one:
/// all but those of the first `installed` keys (the ones only the snapshot
/// carries) on a partition `lagger` statically owns, since by-key reads are
/// answered by the owner's read model (#2130).
fn servable_after_unprojected_install(
    keys: &[String],
    installed: usize,
    lagger: usize,
) -> Vec<String> {
    keys.iter()
        .enumerate()
        .filter(|&(i, key)| {
            i >= installed
                || key
                    .parse::<u64>()
                    .map(nanobpmn_engine_core::partition_of)
                    .is_ok_and(|p| p as usize % NODES != lagger)
        })
        .map(|(_, key)| key.clone())
        .collect()
}

#[test]
fn unprojected_install_drops_only_snapshot_carried_keys_of_the_lagger_partition() {
    // Keys minted on partitions 0, 1 and 2 (the partition lives in the high
    // bits; partition p's first key is p << 51 | 1).
    let on = |p: u64, n: u64| ((p << 51) | n).to_string();
    for p in 0..PARTITIONS {
        assert_eq!(nanobpmn_engine_core::partition_of((p << 51) | 7), p);
    }
    let keys = vec![on(0, 1), on(1, 1), on(2, 1), on(2, 5), on(1, 9)];
    // The first four predate the install; the lagger (node 2) owns partition 2.
    assert_eq!(
        servable_after_unprojected_install(&keys, 4, 2),
        vec![on(0, 1), on(1, 1), on(1, 9)]
    );
    // A key of the lagger's partition created after the install stays asserted.
    let mut later = keys.clone();
    later.push(on(2, 13));
    assert_eq!(
        servable_after_unprojected_install(&later, 5, 2),
        vec![on(0, 1), on(1, 1), on(1, 9), on(2, 13)]
    );
}

/// First release whose receiver reseeds its read model from a Raft snapshot
/// installed at runtime (#3024).
const RUNTIME_SNAPSHOT_RESEED_RELEASE: (u64, u64, u64) = (0, 22, 0);

/// Parses a release tag `vX.Y.Z` (an optional pre-release suffix ignored).
fn parse_release_tag(tag: &str) -> Option<(u64, u64, u64)> {
    let core = tag.trim().strip_prefix('v')?;
    let core = core.split(['-', '+']).next()?;
    let mut parts = core.split('.').map(|p| p.parse::<u64>().ok());
    let v = (parts.next()??, parts.next()??, parts.next()??);
    parts.next().is_none().then_some(v)
}

/// Whether an old receiver at `tag` projects an installed snapshot into its
/// read model. Fails closed: an unknown or unparseable tag keeps the full
/// visibility assertion.
fn release_projects_installed_snapshot(tag: Option<&str>) -> bool {
    tag.and_then(parse_release_tag)
        .is_none_or(|v| v >= RUNTIME_SNAPSHOT_RESEED_RELEASE)
}

fn old_receiver_projects_installed_snapshot() -> bool {
    release_projects_installed_snapshot(std::env::var("NANO_UPGRADE_OLD_TAG").ok().as_deref())
}

#[test]
fn snapshot_reseed_rule_relaxes_only_releases_before_the_fix() {
    assert!(!release_projects_installed_snapshot(Some("v0.21.0")));
    assert!(!release_projects_installed_snapshot(Some("v0.20.3-rc.1")));
    assert!(release_projects_installed_snapshot(Some("v0.22.0")));
    assert!(release_projects_installed_snapshot(Some("v0.27.0")));
    assert!(release_projects_installed_snapshot(Some("v1.0.0")));
    // Fail closed: no tag, or one that does not parse, keeps the full check.
    assert!(release_projects_installed_snapshot(None));
    assert!(release_projects_installed_snapshot(Some("main")));
    assert!(release_projects_installed_snapshot(Some("v0.21")));
    assert!(release_projects_installed_snapshot(Some("v0.21.0.1")));
}

/// The receiver's Raft state caught up with the sender's on every partition:
/// same leader, and applied at least as far as the sender had applied when
/// checked. Engine-state agreement is checked by the replica digests
/// (`assert_no_divergence`).
fn assert_receiver_caught_up(c: &Cluster, sender: usize, lagger: usize) {
    let target = raft_status(c, sender).expect("sender answers /debug/raft");
    wait_for(
        &format!("node {lagger} to apply up to node {sender} on every partition"),
        Duration::from_secs(120),
        || {
            raft_status(c, lagger).is_some_and(|s| {
                s.iter()
                    .zip(&target)
                    .all(|(&(leader, applied), &(t_leader, t_applied))| {
                        leader >= 0 && leader == t_leader && applied >= t_applied
                    })
            })
        },
        c,
    );
}

/// #3675: the app-side `full_snapshot` sender (openraft 0.10, #3400) and the
/// 0.9 chunked receiver interoperate across a REAL mixed-binary cluster, in
/// both directions, with forced multi-chunk transfers: an old (0.9) leader
/// installs its snapshot into an empty new member, and a new leader installs
/// its snapshot into an empty old member. The interrupted-transfer and
/// size-scaled-deadline cases run in-process
/// (`nano-server-raft` `raft::tests::snapshot_transfer`).
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn snapshot_install_crosses_a_real_mixed_binary_cluster() {
    let mut c = Cluster::new("snapshot");
    c.extra_env = vec![
        // 64 KiB RPC cap (the floor): snapshot chunks of at most 8 KiB.
        ("NANOBPMN_RAFT_MAX_RPC_BYTES", "65536".into()),
        // Snapshot and purge the whole log after a handful of entries.
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "8".into()),
        ("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0".into()),
        ("NANOBPMN_RAFT_KEEP_LOGS", "0".into()),
        // Disable the P3 interim window and purge every entry (#3404).
        ("NANOBPMN_RAFT_LAGGING_RETAIN", "0".into()),
        ("NANOBPMN_RAFT_PURGE_BATCH", "1".into()),
    ];
    c.start(0, Bin::New);
    c.start(1, Bin::Old);
    c.start(2, Bin::New);
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // Old sender -> new receiver.
    mixed_snapshot_catch_up(&mut c, &mut keys, 1, 2, Bin::New);
    // New sender -> old receiver.
    mixed_snapshot_catch_up(&mut c, &mut keys, 0, 2, Bin::Old);
}

/// Control for the new -> old leg above: the same catch-up into an empty OLD
/// receiver, with only old binaries in the cluster. Whatever the old receiver
/// does with an installed snapshot here is the old release's own behaviour, so
/// the relaxed receiver assertion for releases before v0.22.0 must hold (and
/// the full one for later releases) without any new binary involved.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn snapshot_install_between_old_binaries_control() {
    let mut c = Cluster::new("snapshot-all-old");
    c.extra_env = vec![
        ("NANOBPMN_RAFT_MAX_RPC_BYTES", "65536".into()),
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "8".into()),
        ("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0".into()),
        ("NANOBPMN_RAFT_KEEP_LOGS", "0".into()),
        // Disable the P3 interim window and purge every entry (#3404).
        ("NANOBPMN_RAFT_LAGGING_RETAIN", "0".into()),
        ("NANOBPMN_RAFT_PURGE_BATCH", "1".into()),
    ];
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);
    mixed_snapshot_catch_up(&mut c, &mut keys, 0, 2, Bin::Old);
}
