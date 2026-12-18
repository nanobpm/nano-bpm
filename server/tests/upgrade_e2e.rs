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
    for id in 0..NODES {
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
            let mut last = None;
            wait_for(
                &format!("instance {key} on node {id}"),
                Duration::from_secs(60),
                || {
                    if old
                        && let Ok(p) = partition
                        && p as usize % NODES != id
                        && raft_status(c, id).is_some_and(|s| {
                            s.get(p as usize).is_some_and(|&(leader, _)| {
                                leader >= 0 && leader != (p as usize % NODES) as i128
                            })
                        })
                    {
                        return true;
                    }
                    last = request(port, "GET", &path, None);
                    match &last {
                        Some((200, body)) => serde_json::from_str::<serde_json::Value>(body)
                            .is_ok_and(|v| v["state"] == "ACTIVE"),
                        _ => false,
                    }
                },
                c,
            );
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
    by_index.into_iter().collect()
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
    // started on node 2's post-latch data must refuse it (fail closed on the
    // journal record it cannot replay) instead of silently applying the
    // post-latch log with legacy semantics.
    c.kill(2);
    c.start(2, Bin::Old);
    let deadline = Instant::now() + Duration::from_secs(90);
    let status = loop {
        if let Some(status) = c.exited(2) {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "the old binary kept running on post-latch data\n{}",
            tail(&c.log_of_boot(2, c.last_boot(2)))
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    let old_log = c.log_of_boot(2, c.last_boot(2));
    assert!(
        !status.success(),
        "the old binary exited successfully on post-latch data\n{}",
        tail(&old_log)
    );
    assert!(
        old_log.contains("cannot replay") && old_log.contains("fail-closed"),
        "the old binary did not refuse post-latch data with a clear error\n{}",
        tail(&old_log)
    );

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
    let boundary = "----nanoUpgradeBoundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n{content}\r\n\
         --{boundary}--\r\n"
    );
    wait_for(
        &format!("deployment of {filename} through node {via}"),
        Duration::from_secs(90),
        || {
            let Ok(mut s) = TcpStream::connect(("127.0.0.1", c.port(via))) else {
                return false;
            };
            let _ = s.set_read_timeout(Some(Duration::from_secs(30)));
            let req = format!(
                "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
                 Content-Type: multipart/form-data; boundary={boundary}\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            if s.write_all(req.as_bytes()).is_err() {
                return false;
            }
            let mut raw = Vec::new();
            let _ = s.read_to_end(&mut raw);
            String::from_utf8_lossy(&raw).split_whitespace().nth(1) == Some("200")
        },
        c,
    );
}

/// Creates instances of `process` through `via` until the created keys cover
/// every partition (each create may land on any partition), so a definition
/// missing from ANY partition's engine fails the call instead of hiding behind
/// another partition. Returns the keys.
fn create_on_every_partition(c: &Cluster, via: usize, process: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut covered = vec![false; PARTITIONS as usize];
    let body = format!(r#"{{"processDefinitionId":"{process}"}}"#);
    let mut attempts = 0;
    while !covered.iter().all(|c| *c) {
        attempts += 1;
        assert!(
            attempts <= 20 * PARTITIONS as usize,
            "creates of {process} through node {via} never covered every partition \
             ({covered:?})\n{}",
            tail(&c.all_logs())
        );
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
                _ => false,
            },
            c,
        );
        let key = key.unwrap();
        let p = nanobpmn_engine_core::partition_of(key.parse::<u64>().unwrap());
        covered[p as usize] = true;
        keys.push(key);
    }
    keys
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
/// While `lagger` is down, instances are created until `sender` has
/// compacted and purged its Raft log on every partition, so `lagger` can only
/// catch up from a snapshot. Then the third member is stopped: `sender` is the
/// sole up-to-date member and must lead every partition (an empty member can
/// never win an election against it), so every partition's snapshot crosses
/// `sender`'s binary -> `lagger_bin`. With `NANOBPMN_RAFT_MAX_RPC_BYTES` at its
/// 64 KiB floor each chunk carries at most 8 KiB, so every transfer is
/// multi-chunk. `lagger` must install a snapshot covering `sender`'s purge
/// point on every partition and answer every instance.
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
    kill_and_await_reelection(c, lagger);

    // Grow the log past the snapshot threshold until the sender purged it.
    let deadline = Instant::now() + Duration::from_secs(180);
    let purged = loop {
        keys.extend(create_instances(c, sender, 6));
        if let Some(s) = raft_snapshot_status(c, sender)
            && s.iter().all(|&(_, purged)| purged > 0)
        {
            break s.iter().map(|&(_, purged)| purged).collect::<Vec<_>>();
        }
        assert!(
            Instant::now() < deadline,
            "node {sender} never purged its Raft log on every partition\n{}",
            tail(&c.all_logs())
        );
    };
    let _ = std::fs::remove_dir_all(&c.members[lagger].data);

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
    keys.extend(create_instances(c, lagger, 3));
    assert_visible_everywhere(c, keys);
    c.assert_no_divergence("mixed snapshot catch-up");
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
