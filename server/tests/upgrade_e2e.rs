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
//! `scope_teardown_stages_survive_a_real_rolling_upgrade` (#4063) runs the
//! five steps of RELEASE.md §1e2 for cluster version 20
//! (`scope-teardown-stages-v1`) with interrupting signal teardowns of a scope
//! holding many sibling containers, including a snapshot install on a member
//! behind the leader's purge point.
//!
//! `signal_output_staging_survives_a_real_rolling_upgrade` (#4103, RELEASE.md
//! section 1e2) runs them for `signal-output-staging-v1` (cluster version 21):
//! no marked entry while an old member is present, a really oversized signal
//! recipient staged after the upgrade, restart replay, a snapshot install on a
//! member behind the purge point, and refusal by the old binary.
//!
//! `adhoc_container_outputs_survive_a_real_rolling_upgrade` (#4222, RELEASE.md
//! section 1e2) runs them for `adhoc-container-outputs-v1` (cluster version
//! 22): an ad-hoc sub-process completes without its output mappings while an
//! old member is present (no version-22 entry), with them once every member
//! is upgraded, the result survives snapshot recovery, and the old binary
//! refuses the upgraded data.
//!
//! `an_event_subprocess_in_an_adhoc_subprocess_survives_a_real_rolling_upgrade`
//! (#4850) covers cluster version 27 (`adhoc-event-subprocess-v1`): an upgraded
//! member refuses such a deployment with a `503` and writes nothing while an old
//! member remains; afterwards an interrupting event sub-process fires, before
//! and after every member restarts, and the old binary refuses the storage.
//!
//! `nested_adhoc_end_listeners_survive_a_real_rolling_upgrade` (#4868) covers
//! cluster version 28 (`adhoc-nested-end-listeners-v1`) the same way: afterwards
//! the `end` listeners of a nested ad-hoc sub-process run once each, before the
//! parent container collects its result, also when a restart interrupts them.
//!
//! `a_promoted_observer_admits_no_ungranted_caller_after_a_real_rolling_upgrade`
//! (#4304) adds an observer (ADR 0072) that lags the roll of an enforcing
//! cluster: once the voters delegate to the engine its links carry no command,
//! and after its own upgrade and promotion it admits no ungranted caller.
//!
//! `a_former_leader_waits_for_a_new_snapshot_of_a_leader_without_the_refresh` and
//! `a_former_leader_rejoins_once_the_leader_without_the_refresh_is_upgraded`
//! (#4880) cover `leader-durable`: an upgraded former leader refuses the old
//! leader's snapshot from before the hand-off, never leads beside it, and
//! rejoins once that leader takes a new snapshot or is upgraded.
//!
//! `a_follower_completes_its_first_copy_from_an_older_leader_before_it_leads` and
//! `an_older_peer_does_not_vouch_for_its_copy` (#4995) stop a restarted
//! follower's first copy in `leader-durable` mode: beside a release that does not
//! track first copies, an upgraded follower does not lead from part of one.
//!
//! `a_cluster_adopts_its_layout_across_a_real_rolling_upgrade` (#4715) covers the
//! stored cluster layout. Three more scenarios interrupt the adoption (#4848): an
//! upgraded member is killed while others run the old release, one goes back to
//! the old release for a while, and every member is killed after each step of the
//! agreement and the commit that it has written to its disk.
//!
//! `an_upgraded_leader_finishes_the_broadcast_of_an_old_originator` and
//! `an_old_leader_with_a_slow_commit_never_doubles_an_upgraded_originators_broadcast`
//! (#4700) hold back the commit of a signal broadcast's first partition until
//! its client was answered, between a release without the background delivery
//! of #4575 and this build.
//!
//! Ignored by default: it needs the old binary. Run it through
//! `scripts/upgrade-harness.sh run <outdir>` (workflow
//! `upgrade-harness.yml`, nightly and on merge batches).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover non-#[test] \
helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/server_env.rs"]
mod server_env;
mod server_guard;
#[path = "support/standby_attach.rs"]
mod standby_attach;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nano_server_raft::layout_group::{
    DEBUG_LAYOUT_PARKED_LINE, DEBUG_PARK_LAYOUT_ENV, LAYOUT_MILESTONES,
};
use nano_server_raft::raft::{
    DEBUG_CORE_RELEASED_LINE, DEBUG_CORE_STALLED_LINE, DEBUG_CUT_COPY_ENV,
    DEBUG_INSTALL_PARKED_LINE, DEBUG_PARK_INSTALL_ENV, DEBUG_STALL_CORE_ENV,
    FIRST_REGISTRATION_LOG, FIRST_TICK_LOG, HOLD_REGISTRATION_ENV,
};

/// The voting members of every cluster (also its RF). Observers, when a
/// scenario adds them ([`Cluster::with_observer`]), take the ids after them.
const NODES: usize = 3;
const PARTITIONS: u64 = 3;
/// The observer's member id in a [`Cluster::with_observer`] cluster.
const OBSERVER: usize = NODES;

const ELECTION_MAX_ENV: &str = "NANOBPMN_RAFT_ELECTION_MAX_MS";
/// Election timers for a scenario that holds back Raft answers: no follower
/// may start an election meanwhile. They also slow down every election the
/// scenario needs, so its waits go through [`Cluster::through_elections`].
const SLOW_ELECTIONS: [(&str, &str); 2] = [
    ("NANOBPMN_RAFT_ELECTION_MIN_MS", "15000"),
    (ELECTION_MAX_ENV, "20000"),
];
/// How many election rounds a wait for a leader allows for. A split vote costs
/// one round, and so does a peer with a shorter log that campaigns first and
/// loses, so a single lost round must not use up the wait (#5126).
const ELECTION_ROUNDS: u32 = 5;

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
    let feature = feature();
    envelope_field_of(&feature)
        .unwrap_or_else(|| panic!("unsupported NANO_UPGRADE_FEATURE {feature:?}"))
}

/// `NANO_UPGRADE_FEATURE` values that select a scenario but name no capability
/// latch, so the generic latch test skips them.
const NOT_A_LATCH: [&str; 14] = [
    ENFORCEMENT_FEATURE,
    DELEGATION_FEATURE,
    SEQUENCE_FLOW_IDS_FEATURE,
    STANDBY_ATTACH_FEATURE,
    LAYOUT_ADOPTION_FEATURE,
    HAND_OFF_REJOIN_FEATURE,
    FIRST_COPY_FEATURE,
    FENCED_READ_FEATURE,
    SLOW_BROADCAST_FEATURE,
    // Capabilities that gate a deployment ([`GatedModel`]), not latches: their
    // entries carry a cluster version but no envelope field.
    COMPENSATION_FEATURE,
    NESTED_SUBPROCESS_FEATURE,
    TOOL_PRIORITY_FEATURE,
    EVENT_SUBPROCESS_FEATURE,
    END_LISTENERS_FEATURE,
];

/// [`envelope_field`] of `feature`; `None` when it is no supported latch.
fn envelope_field_of(feature: &str) -> Option<&'static str> {
    Some(match feature {
        "message-correlation-ack-v1" => "remote_buffered_delivery",
        "message-correlation-ack-v2" => "message_correlation_ack_v2",
        "start-dispatch-ack-v1" => "start_dispatch_ack",
        "adhoc-script-tools-v1" => "adhoc_script_tools",
        SCOPE_TEARDOWN_FEATURE => "scope_teardown_stages",
        "signal-output-staging-v1" => "signal_output_staging",
        "adhoc-container-outputs-v1" => "adhoc_container_outputs",
        ACTIVATION_FEATURE => "activate_capabilities",
        _ => return None,
    })
}

/// Each workflow lane runs every test of this file, so a lane whose feature is
/// neither a supported latch nor in [`NOT_A_LATCH`] fails in the generic latch
/// test even when its own scenario passes.
#[test]
fn every_workflow_lane_selects_a_known_feature() {
    let workflow =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/upgrade-harness.yml");
    let workflow = std::fs::read_to_string(workflow).expect("read upgrade-harness.yml");
    let lanes: Vec<&str> = workflow
        .lines()
        .filter_map(|l| l.trim().strip_prefix("- feature: "))
        .map(str::trim)
        .collect();
    assert!(lanes.contains(&STANDBY_ATTACH_FEATURE), "lanes: {lanes:?}");
    for lane in lanes {
        assert!(
            envelope_field_of(lane).is_some() != NOT_A_LATCH.contains(&lane),
            "upgrade-harness.yml lane {lane:?} must be exactly one of: a latch with an \
             envelope field, or listed in NOT_A_LATCH"
        );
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
    child: Option<(server_guard::ServerGuard, Bin)>,
    /// One log file per boot, so assertions can target a single boot.
    boots: Vec<(Bin, PathBuf)>,
}

struct Cluster {
    root: PathBuf,
    /// Overrides the binary [`Bin::New`] members run (this build's), for a
    /// scenario that needs an optimized one.
    new_bin: Option<PathBuf>,
    nodes: String,
    /// `NANOBPMN_OBSERVERS` for every member (ADR 0072): the ids of the
    /// non-voting members, empty when there are none.
    observers: String,
    members: Vec<Member>,
    /// Extra environment every member boots with (scenario-specific knobs).
    extra_env: Vec<(&'static str, String)>,
    /// Extra environment for every member boot (a binary that does not know a
    /// variable ignores it).
    env: Vec<(&'static str, &'static str)>,
}

impl Cluster {
    /// [`NODES`] voters and no observer.
    fn new(name: &str) -> Self {
        Self::on_ports(name, &ports::reserve_node_ports::<NODES>())
    }

    /// [`NODES`] voters and one observer (ADR 0072), member [`OBSERVER`].
    fn with_observer(name: &str) -> Self {
        Self::on_ports(name, &ports::reserve_node_ports::<{ NODES + 1 }>())
    }

    /// One member per port: the first [`NODES`] vote, the others observe.
    fn on_ports(name: &str, ports: &[u16]) -> Self {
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
        let nodes = ports
            .iter()
            .map(|p| format!("http://127.0.0.1:{p}"))
            .collect::<Vec<_>>()
            .join(",");
        let observers = (NODES..ports.len())
            .map(|id| id.to_string())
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
            new_bin: None,
            nodes,
            observers,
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
            Bin::New => match &self.new_bin {
                Some(path) => common::server_command_for(path),
                None => common::server_command(),
            },
            Bin::Old => Command::new(bin.path()),
        };
        // A knob set in the runner's shell must not change what is tested.
        server_env::scrub_inherited_server_env(&mut cmd);
        cmd.env("NANOBPMN_DATA_DIR", &m.data)
            .env(
                DEBUG_CUT_COPY_ENV,
                self.root.join(format!("node{id}-copy-limits")),
            )
            .env("NANOBPMN_NODES", &self.nodes)
            .env("NANOBPMN_OBSERVERS", &self.observers)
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
        // #4560: a release before this fix leaves cold-spilled instances out
        // of `/debug/instances`, so it must keep every instance resident for
        // `assert_same_engine_states` to compare it with its peers.
        if bin == Bin::Old {
            cmd.env("NANOBPMN_COLD_SPILL", "0");
        }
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
        m.child = Some((server_guard::ServerGuard::new(child), bin));
        m.boots.push((bin, log));
    }

    /// `limit` for a wait that can include an election (#5126): extended by
    /// [`ELECTION_ROUNDS`] rounds of the election timeout this scenario set.
    /// Before the first round, the lease of the lost leader also has to expire;
    /// openraft makes it as long as the longest timeout. Unchanged with the
    /// default timers: their rounds take a second and fit in every limit.
    fn through_elections(&self, limit: Duration) -> Duration {
        // As in a member's environment, the last entry wins.
        let timeout = self.env.iter().rev().find(|(k, _)| *k == ELECTION_MAX_ENV);
        let timeout = timeout.map_or(Duration::ZERO, |(_, ms)| {
            Duration::from_millis(ms.parse().expect("an election timeout in ms"))
        });
        limit + timeout * (1 + ELECTION_ROUNDS)
    }

    /// SIGKILL (crash) — recovery must come from snapshot + journal.
    fn kill(&mut self, id: usize) {
        self.members[id].child = None;
    }

    /// The exit status once the member's process has exited on its own.
    fn exited(&mut self, id: usize) -> Option<ExitStatus> {
        let (child, _) = self.members[id].child.as_mut()?;
        let status = child.exited()?;
        self.members[id].child = None;
        Some(status)
    }

    fn running(&mut self, id: usize) -> bool {
        match &mut self.members[id].child {
            Some((child, _)) => child.exited().is_none(),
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
        for id in 0..self.members.len() {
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
    request_within(Duration::from_secs(15), port, method, path, body)
}

/// [`request`], waiting up to `limit` for each read of the answer.
fn request_within(
    limit: Duration,
    port: u16,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Option<(u16, String)> {
    request_as(limit, port, None, method, path, body)
}

/// [`request_within`] as the static-token caller `token` (`None`: the
/// header-less loopback caller).
fn request_as(
    limit: Duration,
    port: u16,
    token: Option<&str>,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Option<(u16, String)> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(limit)).ok()?;
    let body = body.unwrap_or("");
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         {auth}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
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

fn wait_for(what: &str, limit: Duration, f: impl FnMut() -> bool, c: &Cluster) {
    if !holds_within(limit, f) {
        panic!(
            "timed out waiting for {what}\n{}\n{}",
            progress_diagnostics(c),
            tail(&c.all_logs())
        );
    }
}

/// How far every member got, for a timed-out wait (#4575): per partition the
/// Raft last-log and applied indexes (`/debug/raft`), the engine's instance
/// states, its pending fan-out keys and the read-model position
/// (`/debug/instances`). An applied index behind the last-log index is Raft
/// lagging; a pending fan-out key is staged work still to run; finished engine
/// instances that the REST answer still shows running are a projection that
/// lags; an engine instance still active with none of these never received the
/// command. The files on disk settle that last case: whether each member's Raft
/// log holds the signal broadcast, and whether its journal holds the broadcast,
/// the teardown's stage fence and its continuation records. The per-instance
/// samples are left out: ids can be very long.
fn progress_diagnostics(c: &Cluster) -> String {
    let mut out = String::from("member progress (#4575):");
    for id in 0..NODES {
        for path in ["/debug/raft", "/debug/instances"] {
            out.push_str(&format!("\n  node {id} {path}:"));
            match request_within(DIAGNOSTIC_READ_LIMIT, c.port(id), "GET", path, None) {
                Some((200, body)) => body
                    .lines()
                    .filter(|l| !l.trim_start().starts_with("inst="))
                    .for_each(|l| out.push_str(&format!("\n    {l}"))),
                Some((code, body)) => out.push_str(&format!(" {code} {body}")),
                None => out.push_str(" no answer"),
            }
        }
        let data = &c.members[id].data;
        for p in 0..PARTITIONS {
            // Raw batches, not `raft_items`: that reads the selected
            // feature's latch field and panics for a feature without one,
            // which would hide this report.
            let logged = raft_batches(data, p)
                .iter()
                .flat_map(|(_, normal)| normal["items"].as_array().cloned().unwrap_or_default())
                .filter(|i| i.to_string().contains(SIGNAL_COMMAND))
                .count();
            out.push_str(&format!(
                "\n  node {id} Raft log p{p}: {SIGNAL_COMMAND} x{logged}"
            ));
        }
        let records = [SIGNAL_RECORD, SCOPE_STAGE_FENCE, STAGE_RECORD];
        let journaled = journal_occurrences(data, &records);
        out.push_str(&format!(
            "\n  node {id} journal: {records:?} x{journaled:?}"
        ));
    }
    out
}

/// The read limit of each diagnostic request: short, so a stalled member
/// cannot hold back the report of an already-failed wait (6 requests, at most
/// 12 s, against the 15 s limit of a regular request each).
const DIAGNOSTIC_READ_LIMIT: Duration = Duration::from_secs(2);

/// The signal broadcast command as a Raft log entry names it.
const SIGNAL_COMMAND: &str = "\"BroadcastSignal\"";
/// The journal record of a broadcast a partition applied.
const SIGNAL_RECORD: &str = "{\"SignalBroadcast\":";

/// Polls `f` until it holds; `false` once `limit` passes.
fn holds_within(limit: Duration, mut f: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    false
}

/// Creates `n` `demo` instances through `via`, retrying transient errors
/// (leader election after a member swap). Returns the instance keys.
fn create_instances(c: &Cluster, via: usize, n: usize) -> Vec<String> {
    let mut keys = Vec::new();
    for _ in 0..n {
        let mut key = None;
        wait_for(
            "a committed create",
            c.through_elections(Duration::from_secs(60)),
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
    let all: Vec<usize> = (0..NODES).collect();
    assert_state_on(c, &all, keys, "ACTIVE");
}

/// Waits until every member reports a known leader on every partition.
/// `/v2/topology` answers before a member's raft groups exist (each forming
/// member waits out a settle grace first), so `wait_ready` alone lets the
/// harness kill node 0 before it has formed partition 0 — leaving no group
/// its peers could re-elect in.
fn wait_all_partitions_led(c: &Cluster) {
    wait_for(
        "every member to see a leader on every partition",
        c.through_elections(Duration::from_secs(90)),
        || (0..NODES).all(|j| knows_every_leader(c, j)),
        c,
    );
}

/// Whether member `id` answers and reports a known leader on every partition
/// (a partition it has not hosted yet has none, see [`raft_status`]).
fn knows_every_leader(c: &Cluster, id: usize) -> bool {
    raft_status(c, id).is_some_and(|s| s.iter().all(|&(leader, _)| leader >= 0))
}

/// Waits until the ingress `via` can place creates on every partition: it
/// reports a known leader for each (#4559). [`wait_ready`] returns before a
/// restarted member has hosted its Raft members; until then `via` forwards a
/// partition's creates to its static owner, which may lead other partitions
/// only, so a fixed number of creates can all miss a partition. Only `via` is
/// asked: a caller may run with another member down. Panics with the placement
/// diagnostics once `limit`, extended by [`Cluster::through_elections`], passes.
fn wait_ingress_knows_every_leader(limit: Duration, c: &Cluster, via: usize) {
    if !holds_within(c.through_elections(limit), || knows_every_leader(c, via)) {
        panic!(
            "timed out waiting for node {via} to report a leader for every partition\n{}\n{}",
            placement_diagnostics(c),
            tail(&c.all_logs())
        );
    }
}

fn wait_ready(c: &Cluster, id: usize) {
    wait_ready_within(Duration::from_secs(90), c, id);
}

fn wait_ready_within(limit: Duration, c: &Cluster, id: usize) {
    let port = c.port(id);
    wait_for(
        &format!("node {id} ready"),
        limit,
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
    let purged = raft_last_purged(data, partition);
    by_index
        .into_iter()
        .filter(|(i, _)| purged.is_none_or(|purged| *i > purged))
        .collect()
}

/// The index a member's log for `partition` is purged through
/// (`last_purged` in `state.json`); after a snapshot install, the snapshot's
/// last index. `None` when nothing was purged.
fn raft_last_purged(data: &Path, partition: u64) -> Option<u64> {
    let path = data
        .join("raft")
        .join(format!("p{partition}"))
        .join("state.json");
    let state: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()?;
    state["last_purged"]["index"].as_u64()
}

/// Per partition, the last Raft log index the member with data directory `data`
/// holds, applied or not: its last entry, else its purge point (-1 for an empty
/// log). This, and not its applied index, decides whether a restarted member
/// needs a snapshot: a peer that still has the next entry just sends it.
fn held_log_ends(data: &Path) -> Vec<i128> {
    (0..PARTITIONS)
        .map(|p| {
            raft_batches(data, p)
                .last()
                .map(|(i, _)| *i)
                .or_else(|| raft_last_purged(data, p))
                .map_or(-1, i128::from)
        })
        .collect()
}

/// [`held_log_ends`] of member `id`, which must be stopped: a running member
/// can still receive entries after the read.
fn held_by_stopped(c: &Cluster, id: usize) -> Vec<i128> {
    assert!(
        c.members[id].child.is_none(),
        "node {id} must be stopped before its log end is read"
    );
    held_log_ends(&c.members[id].data)
}

/// Whether every member's purge points are past `held` on every partition.
fn all_purged_past(purged: &[Vec<i128>], held: &[i128]) -> bool {
    purged
        .iter()
        .all(|member| member.iter().zip(held).all(|(purged, held)| purged > held))
}

/// Closes `gate` at a moment when no entry of partition 0 is on its way, and
/// returns what member `id` has applied by then. An entry that a follower
/// acknowledged just before still commits, and a leader writes entries of its
/// own: its clock tick records the capability latches some time after a start.
/// So this looks only once the gate is closed, and opens it again to let such an
/// entry commit. An entry written later cannot commit while the gate is closed.
fn hold_with_nothing_in_flight(c: &Cluster, gate: &RaftAnswerGate, id: usize) -> Vec<i128> {
    let mut baseline = None;
    wait_for(
        "the answers to be held with no entry of partition 0 on its way",
        Duration::from_secs(60),
        || {
            gate.set_held(true);
            let ends: Vec<i128> = c
                .members
                .iter()
                .map(|m| held_log_ends(&m.data)[0])
                .collect();
            baseline =
                raft_field(c, id, "applied").filter(|applied| all_applied(&ends, applied[0]));
            if baseline.is_none() {
                gate.set_held(false);
            }
            baseline.is_some()
        },
        c,
    );
    baseline.expect("set when the wait ends")
}

/// Whether the logs that end at `ends` hold no entry past `applied`. A follower
/// writes an entry before it acknowledges it, so then none is acknowledged.
fn all_applied(ends: &[i128], applied: i128) -> bool {
    ends.iter().all(|&end| end == applied)
}

/// The failed run: node 2 had applied through 4 when the answers were held, and
/// entry 5, already on its way, committed all the same.
#[test]
fn an_entry_on_any_member_past_the_applied_index_is_in_flight() {
    assert!(!all_applied(&[5, 4, 4], 4));
    assert!(!all_applied(&[5, 5, 4], 4));
    assert!(!all_applied(&[5, 5, 5], 4));
    assert!(all_applied(&[5, 5, 5], 5));
}

/// #5091, with the indices of the failed run: the stopped member applied
/// through 4 on partition 0 but held entry 5. A peer purged through 5 still has
/// entry 6, the next one the member needs, so no snapshot is due yet.
#[test]
fn a_member_is_behind_the_purge_point_only_past_its_last_held_entry() {
    let dir = tempfile::tempdir().unwrap();
    let write = |p: u64, purged: Option<u64>, log: &str| {
        let part = dir.path().join("raft").join(format!("p{p}"));
        std::fs::create_dir_all(&part).unwrap();
        let purged = purged.map(|index| serde_json::json!({ "index": index }));
        let state = serde_json::json!({ "last_purged": purged });
        std::fs::write(part.join("state.json"), state.to_string()).unwrap();
        std::fs::write(part.join("seg-0.ndjson"), log).unwrap();
    };
    let entry = |i: u64| format!("{{\"log_id\":{{\"index\":{i}}},\"payload\":\"Blank\"}}\n");
    // Entries past the applied index 4, the last one torn by the SIGKILL.
    let torn = r#"{"log_id":{"index":6},"payl"#;
    write(0, None, &format!("{}{}{torn}", entry(4), entry(5)));
    write(1, None, &entry(3));
    // Purged through its last entry, whose line is still in the segment.
    write(2, Some(5), &entry(5));

    let held = held_log_ends(dir.path());
    assert_eq!(held, [5, 3, 5]);
    let applied = [4, 3, 5];
    let purged = [vec![5, 8, 8], vec![8, 8, 8]];
    assert!(all_purged_past(&purged, &applied));
    assert!(!all_purged_past(&purged, &held));
    assert!(all_purged_past(&[vec![6, 8, 8], vec![8, 8, 8]], &held));

    let empty = tempfile::tempdir().unwrap();
    assert_eq!(held_log_ends(empty.path()), [-1, -1, -1]);
}

/// The variant name of every replicated item in a `payload.Normal` batch
/// (the externally-tagged key, or the bare string of a unit variant), and
/// `"<empty batch>"` for a batch with no items (a leader's blank entry).
fn batch_item_kinds(normal: &serde_json::Value) -> Vec<String> {
    let mut kinds = Vec::new();
    for item in normal["items"].as_array().into_iter().flatten() {
        let kind = match item {
            serde_json::Value::Object(o) => o.keys().next().cloned(),
            serde_json::Value::String(s) => Some(s.clone()),
            _ => None,
        };
        kinds.push(kind.unwrap_or_else(|| item.to_string()));
    }
    if kinds.is_empty() {
        kinds.push(String::from("<empty batch>"));
    }
    kinds
}

/// Every replicated command in a member's Raft log, each carrying its batch's
/// replicated fields (see [`LoggedItem::batch`]).
fn raft_items(data: &Path, partition: u64) -> Vec<LoggedItem> {
    // A scenario without a latch has no envelope field, so no stamped item.
    let field = (!NOT_A_LATCH.contains(&feature().as_str())).then(envelope_field);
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
                // A mark is `true`, or a non-empty list of capability names
                // (`activate_capabilities`).
                stamped: field.is_some_and(|field| match &item[field] {
                    serde_json::Value::Array(names) => !names.is_empty(),
                    mark => mark.as_bool() == Some(true),
                }),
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
    await_reelection(Duration::from_secs(60), c, id, &survivors);
}

/// Waits until each of `survivors` reports, on every partition, a leader other
/// than the stopped member `id`. `limit` is extended by
/// [`Cluster::through_elections`].
fn await_reelection(limit: Duration, c: &Cluster, id: usize, survivors: &[usize]) {
    wait_for(
        &format!("the peers of node {id} to elect a leader without it"),
        c.through_elections(limit),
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

/// #5126: with raised election timers, one split vote used up the fixed wait
/// for a leader. The waits must last several rounds of the timers the scenario
/// set, and still fail when nobody is elected.
#[test]
fn waits_for_a_leader_outlast_split_votes_with_the_scenarios_election_timers() {
    let limit = Duration::from_secs(60);
    let mut c = Cluster::new("slow-election");
    assert_eq!(c.through_elections(limit), limit, "default timers");
    c.env.extend(SLOW_ELECTIONS);
    // The failed run: a lease and a timeout of up to 20 s each, then a split
    // vote and another round, 60 s in all without any slack.
    assert_eq!(c.through_elections(limit), Duration::from_secs(180));

    // On stubs with short timers: node 2 is down, and its peers report the next
    // leader a second later, past `short` but within the rounds allowed for.
    let short = Duration::from_millis(1);
    c.env.push((ELECTION_MAX_ENV, "1000"));
    let killed = Instant::now();
    for peer in [0, 1] {
        stub_ingress(&c, peer, move |_| {
            let elected = killed.elapsed() >= Duration::from_secs(1);
            let leader = if elected { 0 } else { 2 };
            (0..PARTITIONS)
                .map(|p| format!("partition={p} node={peer} leader={leader} applied=1\n"))
                .collect()
        });
    }
    await_reelection(short, &c, 2, &[0, 1]);
    assert!(killed.elapsed() >= Duration::from_secs(1));

    // Nobody but the stopped member ever leads: the wait still fails.
    c.env.push((ELECTION_MAX_ENV, "100"));
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        await_reelection(short, &c, 0, &[1]);
    }))
    .expect_err("node 0 stays the leader");
    let failure = failure.downcast_ref::<String>().unwrap();
    assert!(
        failure.contains("the peers of node 0 to elect a leader without it"),
        "{failure}"
    );
}

/// The member every live node reports as partition 0's leader, if they agree.
fn partition0_leader(c: &Cluster) -> Option<usize> {
    partition_leader(c, 0)
}

/// The member every live node reports as partition `p`'s leader, if they agree.
fn partition_leader(c: &Cluster, p: u64) -> Option<usize> {
    let voters: Vec<usize> = (0..NODES)
        .filter(|&j| c.members[j].child.is_some())
        .collect();
    partition_leader_seen_by(c, &voters, p)
}

/// The member every one of `members` reports as partition `p`'s leader, if they
/// agree.
fn partition_leader_seen_by(c: &Cluster, members: &[usize], p: u64) -> Option<usize> {
    let mut seen = None;
    for &j in members {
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
///
/// `newer_snapshot`: the data directory holds a snapshot at a format the old
/// binary predates (#4222). It cannot read that snapshot, so when the snapshot
/// is also an adopted Raft base (the member caught up by snapshot install) it
/// exits because "no readable journal snapshot holds that base". The same
/// message with no newer snapshot on disk means the snapshot is missing or
/// corrupt, which is not downgrade protection.
fn classify_rollback(exited_ok: Option<bool>, log: &str, newer_snapshot: bool) -> RollbackRefusal {
    let unreadable_base = newer_snapshot
        && log.contains("no readable journal snapshot holds that base")
        && log.contains("refusing to recover");
    let fail_closed =
        (log.contains("cannot replay") && log.contains("fail-closed")) || unreadable_base;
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

/// Whether `data` holds a journal snapshot at a format every pre-#4222 release
/// refuses.
fn holds_newer_format_snapshot(data: &Path) -> bool {
    std::fs::read_dir(data)
        .expect("read the data directory")
        .map(|e| e.expect("read a directory entry").path())
        .filter(|p| {
            p.file_name().and_then(|n| n.to_str()).is_some_and(|n| {
                n == "msnapshot.bin" || (n.starts_with("snapshot.") && n.ends_with(".bin"))
            })
        })
        .any(|p| {
            nano_server_storage::seglog::peek_snapshot_format_version(&p)
                .expect("read a snapshot header")
                .is_some_and(|v| {
                    v > nanobpmn_engine_core::PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION
                })
        })
}

/// Wait (bounded) for the old binary on member `id` to refuse `what`, then
/// make sure it is stopped.
fn await_rollback_refusal(c: &mut Cluster, id: usize, what: &str) {
    let newer_snapshot = holds_newer_format_snapshot(&c.members[id].data);
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let exited_ok = c.exited(id).map(|s| s.success());
        let log = c.log_of_boot(id, c.last_boot(id));
        match classify_rollback(exited_ok, &log, newer_snapshot) {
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
    assert_eq!(
        classify_rollback(None, &all, false),
        RollbackRefusal::Refused
    );
    assert_eq!(
        classify_rollback(Some(false), &all, false),
        RollbackRefusal::Refused
    );
    // Only some partitions refused yet: keep waiting.
    let some: String = (0..PARTITIONS - 1).map(refuse).collect();
    assert_eq!(
        classify_rollback(None, &some, false),
        RollbackRefusal::Pending
    );
    // #4103: a partition whose installed snapshot the old binary cannot
    // decode is refused with the decode error; the others by version.
    let undecodable = "ERROR raft: failed to host partition 0: missing field `control` at line 1 \
                       column 30601\n"
        .to_string()
        + &(1..PARTITIONS).map(refuse).collect::<String>();
    assert_eq!(
        classify_rollback(None, &undecodable, false),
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
        classify_rollback(None, &decode_only, false),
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
                matches!(
                    classify_rollback(exited, &mixed, false),
                    RollbackRefusal::Wrong(_)
                ),
                "{unrelated} ({exited:?}) must not count as a refusal"
            );
        }
    }
    // Fail-closed replay exit.
    let replay = "cannot replay journal record; fail-closed\n";
    assert_eq!(
        classify_rollback(Some(false), replay, false),
        RollbackRefusal::Refused
    );
    assert_eq!(
        classify_rollback(None, replay, false),
        RollbackRefusal::Pending
    );
    assert!(matches!(
        classify_rollback(Some(true), replay, false),
        RollbackRefusal::Wrong(_)
    ));
    assert!(matches!(
        classify_rollback(Some(false), "boot\n", false),
        RollbackRefusal::Wrong(_)
    ));
    // #4222: an adopted base the old binary cannot read is a refusal only when
    // a newer-format snapshot is really on disk.
    let base = "journal partition 2 was rebased onto an adopted Raft snapshot at 1261 but no \
                readable journal snapshot holds that base (found None); the journal's own \
                history lacks the adopted state, so refusing to recover\n";
    assert_eq!(
        classify_rollback(Some(false), base, true),
        RollbackRefusal::Refused
    );
    assert_eq!(
        classify_rollback(None, base, true),
        RollbackRefusal::Pending
    );
    assert!(matches!(
        classify_rollback(Some(false), base, false),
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
/// every member at one term, see [`CatchUpTarget`]) and its applied index
/// captured as the target; the restarted member must locally APPLY up to that target,
/// and its on-disk log must equal every peer's — whole `payload.Normal` per
/// index (items plus `digest` / `digest_cutover`), compared BY LOG INDEX so a
/// purged log prefix still aligns — at every index up to the committed floor
/// (lowest applied index across members). Comparing against all peers (never
/// a "longest log" pick, which could be the restarted member itself) and only
/// over committed entries (an ex-leader's uncommitted tail is excluded by
/// construction) makes the check neither vacuous nor timing-dependent; it is
/// polled only to let replication and apply catch up.
///
/// A member that caught up by snapshot install holds no Raft entry through
/// the snapshot (the install purges its whole log), and neither does a peer
/// that purged eagerly, so a pair can share no committed interval until new
/// entries commit (#4445). With `drive`, whenever a pair shares no non-empty
/// interval the check commits fresh `demo` instances on every partition
/// through `id` (keys appended to `drive`) and polls again; without it (a
/// test whose creates may be refused) it only polls. A missing interval
/// never passes: it keeps polling until the deadline fails the test, and a
/// differing interval fails at once.
fn assert_restarted_matches_prefix(c: &Cluster, id: usize, drive: Option<&mut Vec<String>>) {
    if let Err(e) = restarted_matches_prefix(c, id, drive, Duration::from_secs(60)) {
        panic!("{e}");
    }
}

/// [`assert_restarted_matches_prefix`] without the panic on a timeout: `Err`
/// names the partition and the last unmet condition once `limit` passes on
/// one partition. A differing interval still panics at once.
fn restarted_matches_prefix(
    c: &Cluster,
    id: usize,
    mut drive: Option<&mut Vec<String>>,
    limit: Duration,
) -> Result<(), String> {
    use std::collections::BTreeMap;
    for p in 0..PARTITIONS as usize {
        let deadline = Instant::now() + limit;
        let mut target = CatchUpTarget::default();
        let mut last = String::from("no /debug/raft answer yet");
        let mut last_drive: Option<Instant> = None;
        loop {
            let mut starved = false;
            let done = (|| {
                let views: Vec<LeaderView> = leader_views(c)?.iter().map(|m| m[p]).collect();
                let Some(want) = target.agreed(&views) else {
                    last = format!("no agreed leader, [leader, term, applied]: {views:?}");
                    return None;
                };
                let applied = views[id][2];
                if applied < want {
                    last = format!("applied {applied} < leader's applied {want}");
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
                // Require a NON-EMPTY shared committed interval with every
                // peer (see `catch_up_step`); a differing one fails at once.
                match catch_up_step(&logs, id, drive.is_some()) {
                    CatchUp::Done => {}
                    CatchUp::Wait(other) => {
                        last = format!("no shared committed interval with node {other}");
                        return None;
                    }
                    CatchUp::Drive(other) => {
                        last = format!("no shared committed interval with node {other}");
                        starved = true;
                        return None;
                    }
                    CatchUp::Diverged(other, lo) => panic!(
                        "partition {p}: restarted node {id} disagrees with node {other} over \
                         committed interval [{lo}, {floor}]: {:?} vs {:?}\n{}",
                        logs[id].range(lo..).collect::<Vec<_>>(),
                        logs[other].range(lo..).collect::<Vec<_>>(),
                        tail(&c.all_logs())
                    ),
                }
                Some(())
            })();
            if done.is_some() {
                break;
            }
            if starved
                && let Some(keys) = drive.as_deref_mut()
                && last_drive.is_none_or(|t| t.elapsed() >= Duration::from_secs(1))
            {
                // New committed entries on every partition give each pair a
                // shared interval past any snapshot install or purge.
                keys.extend(create_on_every_partition(c, id, "demo"));
                last_drive = Some(Instant::now());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "partition {p}: restarted node {id} never caught up with the leader: {last}\n{}",
                    tail(&c.all_logs())
                ));
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    Ok(())
}

/// How two members' committed logs (already cut at the committed floor)
/// relate over their shared interval: from the later retained-log start
/// (purge boundary) on, both must cover the same indices with equal
/// payloads. An empty shared interval is `Starved` (never a pass).
#[derive(Debug, PartialEq, Eq)]
enum SharedInterval {
    Starved,
    Matches,
    Differs(u64),
}

fn shared_interval(
    mine: &std::collections::BTreeMap<u64, serde_json::Value>,
    theirs: &std::collections::BTreeMap<u64, serde_json::Value>,
) -> SharedInterval {
    let (Some(a), Some(b)) = (mine.keys().next(), theirs.keys().next()) else {
        return SharedInterval::Starved;
    };
    let lo = *a.max(b);
    let mine_iv: Vec<_> = mine.range(lo..).collect();
    let their_iv: Vec<_> = theirs.range(lo..).collect();
    if mine_iv.is_empty() {
        SharedInterval::Starved
    } else if mine_iv != their_iv {
        SharedInterval::Differs(lo)
    } else {
        SharedInterval::Matches
    }
}

/// One step of the restarted member's catch-up check over the logs of every
/// member (cut at the committed floor): `Done` when it shares a non-empty,
/// matching committed interval with every peer. When it shares none with a
/// peer it is starved (the snapshot-install case, #4445): a passive check
/// can only `Wait`, which never passes, so the check must `Drive` fresh
/// committed entries through the member when it may (#4452).
#[derive(Debug, PartialEq, Eq)]
enum CatchUp {
    Done,
    Wait(usize),
    Drive(usize),
    Diverged(usize, u64),
}

fn catch_up_step(
    logs: &[std::collections::BTreeMap<u64, serde_json::Value>],
    id: usize,
    may_drive: bool,
) -> CatchUp {
    for (other, theirs) in logs.iter().enumerate() {
        if other == id {
            continue;
        }
        match shared_interval(&logs[id], theirs) {
            SharedInterval::Starved if may_drive => return CatchUp::Drive(other),
            SharedInterval::Starved => return CatchUp::Wait(other),
            SharedInterval::Differs(lo) => return CatchUp::Diverged(other, lo),
            SharedInterval::Matches => {}
        }
    }
    CatchUp::Done
}

/// #4452 red/green on a deterministic log fixture (the live cluster keeps
/// committing after an install, so it cannot hold a member starved): a member
/// whose log was purged through an installed snapshot, while a peer retains a
/// committed entry past it, never passes a passive check, and the driving
/// check asks for fresh entries; once one is committed through it, it passes.
#[test]
fn catch_up_step_drives_a_member_starved_by_snapshot_install() {
    use std::collections::BTreeMap;
    let log = |es: &[(u64, i64)]| -> BTreeMap<u64, serde_json::Value> {
        es.iter().map(|(i, v)| (*i, serde_json::json!(v))).collect()
    };
    // Node 2 installed through 10 (log empty); the peers retain 11.
    let starved = vec![log(&[(11, 11)]), log(&[(11, 11)]), log(&[])];
    // Red: the passive check (the old behaviour) cannot pass.
    assert_eq!(catch_up_step(&starved, 2, false), CatchUp::Wait(0));
    // The fix: the driving check asks for fresh committed entries.
    assert_eq!(catch_up_step(&starved, 2, true), CatchUp::Drive(0));
    // Green: an entry committed through node 2 gives a matching interval.
    let driven = vec![
        log(&[(11, 11), (12, 12)]),
        log(&[(11, 11), (12, 12)]),
        log(&[(12, 12)]),
    ];
    assert_eq!(catch_up_step(&driven, 2, true), CatchUp::Done);
    assert_eq!(catch_up_step(&driven, 2, false), CatchUp::Done);
    // A differing committed entry still fails at once.
    let split = vec![log(&[(12, 12)]), log(&[(12, 12)]), log(&[(12, 13)])];
    assert_eq!(catch_up_step(&split, 2, true), CatchUp::Diverged(0, 12));
}

#[test]
fn shared_interval_classifies_starved_matching_and_differing_logs() {
    use std::collections::BTreeMap;
    let log = |es: &[(u64, i64)]| -> BTreeMap<u64, serde_json::Value> {
        es.iter().map(|(i, v)| (*i, serde_json::json!(v))).collect()
    };
    // Empty on either side: starved (the snapshot-install case, #4445).
    assert_eq!(
        shared_interval(&log(&[]), &log(&[(1, 1)])),
        SharedInterval::Starved
    );
    assert_eq!(
        shared_interval(&log(&[(1, 1)]), &log(&[])),
        SharedInterval::Starved
    );
    // Restarted member's log ends before the peer's purge boundary: starved.
    assert_eq!(
        shared_interval(&log(&[(1, 1), (2, 2)]), &log(&[(5, 5)])),
        SharedInterval::Starved
    );
    // After driving, a new entry gives a shared interval that matches.
    assert_eq!(
        shared_interval(&log(&[(6, 6)]), &log(&[(5, 5), (6, 6)])),
        SharedInterval::Matches
    );
    // A differing payload in the shared interval fails at its start.
    assert_eq!(
        shared_interval(&log(&[(5, 5), (6, 7)]), &log(&[(5, 5), (6, 6)])),
        SharedInterval::Differs(5)
    );
}

/// #4539: a member on this build is SIGKILLed while it installs a snapshot
/// streamed by peers on the previous release. The member is stopped while
/// its old peers purge their logs past it, then restarted with
/// [`DEBUG_PARK_INSTALL_ENV`], so its first install parks after the body is
/// received and before it is published; the harness waits for
/// [`DEBUG_INSTALL_PARKED_LINE`] (an observable install state, not a sleep)
/// and kills the process there. Restarted without the hook, the member must
/// boot, catch up by snapshot install and agree with its peers.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn member_killed_mid_snapshot_install_from_an_old_peer_recovers() {
    let mut c = Cluster::new("kill-mid-install");
    c.env.extend(PURGE_TUNING);
    c.env.push(("NANOBPMN_RAFT_SNAPSHOT_LOGS", "1"));
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_on_every_partition(&c, 0, "demo");
    assert_visible_everywhere(&mut c, &keys);

    // The old peers purge past the stopped member, so it can only catch up
    // from a snapshot one of them streams.
    let lagging = NODES - 1;
    let up: Vec<usize> = (0..lagging).collect();
    kill_and_await_reelection(&mut c, lagging);
    let held = drive_until_purged_past(&c, &up, lagging, &mut keys);
    await_tip_snapshots(&c, &up, &mut keys);

    // Upgrade boot with the park armed; kill it once an install is in flight.
    c.env.push((DEBUG_PARK_INSTALL_ENV, "1"));
    c.start(lagging, Bin::New);
    c.env.retain(|(k, _)| *k != DEBUG_PARK_INSTALL_ENV);
    let parked_boot = c.last_boot(lagging);
    wait_for(
        &format!("node {lagging} to park a snapshot install from an old peer"),
        Duration::from_secs(180),
        || strip_ansi(&c.log_of_boot(lagging, parked_boot)).contains(DEBUG_INSTALL_PARKED_LINE),
        &c,
    );
    assert!(
        c.running(lagging),
        "node {lagging} exited while its install was parked\n{}",
        tail(&c.log_of_boot(lagging, parked_boot))
    );
    c.kill(lagging);

    // The crashed member boots again, catches up and agrees with its peers.
    c.env.push(("RUST_LOG", INSTALL_LOG_FILTER));
    c.start(lagging, Bin::New);
    wait_ready(&c, lagging);
    wait_caught_up(&c, lagging);
    let log = strip_ansi(&c.log_of_boot(lagging, c.last_boot(lagging)));
    assert!(
        log.contains(SNAPSHOT_INSTALLED),
        "node {lagging}: no snapshot install after the mid-install crash\n{}",
        tail(&log)
    );
    for p in 0..PARTITIONS {
        let installed = raft_last_purged(&c.members[lagging].data, p)
            .expect("the restarted member purged its log through an installed snapshot");
        assert!(
            i128::from(installed) > held[p as usize],
            "partition {p}: node {lagging} purged only through {installed}, not past its \
             log end {}: it did not catch up by snapshot install",
            held[p as usize]
        );
    }
    assert_restarted_matches_prefix(&c, lagging, Some(&mut keys));
    keys.extend(create_instances(&c, lagging, PARTITIONS as usize));
    assert_visible_everywhere(&mut c, &keys);
    assert_same_engine_states(&c, "after the mid-install crash");
    c.assert_no_divergence("after the mid-install crash");
}

/// #4452 (the #4445 cause, on purpose): a member that catches up by snapshot
/// install while the peers purge eagerly holds no committed Raft entry, so
/// one read of the logs taken then shows no shared committed interval (red), and
/// the check that commits fresh entries through it passes (green). Runs only
/// this build, so it needs no previous release.
#[test]
#[ignore = "3-node Raft cluster; run via scripts/upgrade-harness.sh"]
fn restarted_member_behind_purge_point_needs_fresh_entries_to_match_prefix() {
    let mut c = Cluster::new("purge-prefix");
    c.env.extend(PURGE_TUNING);
    // Snapshot after every applied entry (a later entry overrides the
    // tuning's 20), so the snapshot a peer ships covers its whole log, the
    // case the tuning's 20 hits only when the install lands on a boundary.
    c.env.push(("NANOBPMN_RAFT_SNAPSHOT_LOGS", "1"));
    for id in 0..NODES {
        c.start(id, Bin::New);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_on_every_partition(&c, 0, "demo");
    assert_visible_everywhere(&mut c, &keys);

    let lagging = 2;
    let up = [0, 1];
    kill_and_await_reelection(&mut c, lagging);
    let held = drive_until_purged_past(&c, &up, lagging, &mut keys);
    await_tip_snapshots(&c, &up, &mut keys);
    c.start(lagging, Bin::New);
    wait_ready(&c, lagging);
    wait_caught_up(&c, lagging);

    // Precondition, judged on one read per partition: node 2 caught up by
    // snapshot install past the last entry it held when killed (`last_purged`).
    // Whether its log is still empty when read depends on what the peers
    // commit after the install (#4465), so the starvation itself (a passive
    // check never passes) is proven on a fixture:
    // `catch_up_step_drives_a_member_starved_by_snapshot_install`.
    for p in 0..PARTITIONS {
        let installed = raft_last_purged(&c.members[lagging].data, p)
            .expect("node 2 purged its log through an installed snapshot");
        let arrived: Vec<(u64, Vec<String>)> = raft_batches(&c.members[lagging].data, p)
            .iter()
            .map(|(i, normal)| (*i, batch_item_kinds(normal)))
            .collect();
        eprintln!(
            "[upgrade] partition {p}: node {lagging} installed through {installed}; entries \
             that reached it after the install, before any create through it: {arrived:?}"
        );
        assert!(
            i128::from(installed) > held[p as usize],
            "partition {p}: node {lagging} purged only through {installed}, not past its \
             log end {}: it did not catch up by snapshot install",
            held[p as usize]
        );
    }

    // Green: committing fresh entries through the member gives every pair a
    // shared interval, which matches.
    assert_restarted_matches_prefix(&c, lagging, Some(&mut keys));
    assert_visible_everywhere(&mut c, &keys);
    c.assert_no_divergence("after the snapshot install");
}

/// #5091 on a real cluster: a member is killed while it holds an entry that it
/// has not applied. Partition 0's leader gets no answers, so its followers store
/// the entry and nobody can commit it. Once it commits, the peers purge past the
/// member's applied index while they still hold the next entry it needs. The
/// member must catch up by snapshot install all the same, so the purge has to
/// be driven past the last entry it holds. Runs only this build.
#[test]
#[ignore = "3-node Raft cluster; run via scripts/upgrade-harness.sh"]
fn member_killed_with_unapplied_entries_catches_up_by_snapshot_install() {
    let mut c = Cluster::new("unapplied-tail");
    let gate = RaftAnswerGate::default();
    // The followers of partition 0. Partitions 1 and 2 still commit while their
    // answers are held: node 0 answers their leaders directly.
    c.nodes = (0..NODES)
        .map(|id| match id {
            0 => format!("http://127.0.0.1:{}", c.port(id)),
            _ => gate.front(c.port(id)),
        })
        .collect::<Vec<_>>()
        .join(",");
    c.env.extend(PURGE_TUNING);
    c.env.extend([
        // Purge through every applied entry.
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "1"),
        ("NANOBPMN_RAFT_KEEP_LOGS", "0"),
    ]);
    c.env.extend(SLOW_ELECTIONS);
    for id in 0..NODES {
        c.start(id, Bin::New);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    await_owners_lead(&c);
    deploy_demo(&c, 0);
    let mut keys = create_on_every_partition(&c, 0, "demo");
    assert_visible_everywhere(&mut c, &keys);
    // An entry already on its way when the answers are held can still commit, and
    // would pass for the one that must stay unapplied.
    await_idle_partition_0(&c, || true);
    await_caught_up(&c, "before the answers are held");

    let lagging = 2;
    let up = [0, 1];
    let port = c.port(0);
    let create = move || {
        std::thread::spawn(move || {
            let body = r#"{"processDefinitionId":"demo"}"#;
            request_within(
                Duration::from_secs(60),
                port,
                "POST",
                "/v2/process-instances",
                Some(body),
            )
        })
    };
    // On their way when the answers are held, like an entry of a leader's clock
    // tick: they may still commit, so they must not count as held back.
    let mut creates: Vec<_> = (0..PARTITIONS).map(|_| create()).collect();
    let applied = hold_with_nothing_in_flight(&c, &gate, lagging);
    // One create at a time until every partition has a new entry. Those on
    // partition 0 get their answer once the gate opens.
    wait_for(
        &format!("node {lagging} to store a new entry of every partition"),
        Duration::from_secs(10),
        || {
            let held = held_log_ends(&c.members[lagging].data);
            let stored = held
                .iter()
                .zip(&applied)
                .all(|(held, applied)| held > applied);
            if !stored {
                creates.push(create());
                std::thread::sleep(Duration::from_millis(300));
            }
            stored
        },
        &c,
    );
    let at_kill = raft_field(&c, lagging, "applied").expect("node answers /debug/raft");
    c.kill(lagging);
    let held = held_by_stopped(&c, lagging);
    eprintln!("[upgrade] node {lagging} killed with applied {at_kill:?} and log end {held:?}");
    assert_eq!(at_kill[0], applied[0], "partition 0 committed while held");
    assert!(held[0] > at_kill[0], "no unapplied entry on partition 0");
    gate.set_held(false);
    kill_and_await_reelection(&mut c, lagging);
    for create in creates {
        // The kill can cut off the answer of a create on the member's own
        // partition; its outcome is then unknown, so its key is not checked.
        if let Some((200, body)) = create.join().unwrap() {
            let created: serde_json::Value = serde_json::from_str(&body).unwrap();
            keys.push(created["processInstanceKey"].as_str().unwrap().to_owned());
        }
    }
    // The state that ended the old wait too early.
    wait_for(
        "the running members to purge past the applied index",
        Duration::from_secs(60),
        || {
            up.iter()
                .map(|&j| raft_field(&c, j, "purged"))
                .collect::<Option<Vec<_>>>()
                .is_some_and(|purged| all_purged_past(&purged, &applied))
        },
        &c,
    );

    assert_eq!(drive_until_purged_past(&c, &up, lagging, &mut keys), held);
    c.env.push(("RUST_LOG", INSTALL_LOG_FILTER));
    c.start(lagging, Bin::New);
    wait_ready(&c, lagging);
    wait_caught_up(&c, lagging);
    let installed = installed_snapshot_indices(&c.log_of_boot(lagging, c.last_boot(lagging)));
    assert!(
        installed.len() >= PARTITIONS as usize,
        "node {lagging} did not install a snapshot of every partition: {installed:?}"
    );
    for p in 0..PARTITIONS {
        let purged = raft_last_purged(&c.members[lagging].data, p).map(i128::from);
        assert!(
            purged > Some(held[p as usize]),
            "partition {p}: node {lagging} purged only through {purged:?}, not past its log end \
             {}: it did not catch up by snapshot install",
            held[p as usize]
        );
    }
    assert_visible_everywhere(&mut c, &keys);
    assert_same_engine_states(&c, "after the snapshot install");
    c.assert_no_divergence("after the snapshot install");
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
    if NOT_A_LATCH.contains(&feature().as_str()) {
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
        assert_restarted_matches_prefix(&c, id, Some(&mut keys));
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
    let mut last = String::new();
    wait_for(
        &format!("deployment of {filename} through node {via}"),
        Duration::from_secs(90),
        || {
            let answer = deploy_attempt(c, via, filename, content);
            let now = match &answer {
                Some((status, raw)) => {
                    let body = raw.split_once("\r\n\r\n").map_or("", |(_, b)| b);
                    format!("{status} {}", body.chars().take(600).collect::<String>())
                }
                None => "no answer".to_string(),
            };
            if now != last {
                eprintln!("[upgrade] deployment of {filename} answered {now}");
                last = now;
            }
            answer.is_some_and(|(status, _)| status == 200)
        },
        c,
    );
}

/// One multipart deployment attempt through `via`: the HTTP status and the
/// whole raw response, or `None` when the member did not answer.
fn deploy_attempt(c: &Cluster, via: usize, filename: &str, content: &str) -> Option<(u16, String)> {
    deploy_attempt_at(c.port(via), filename, content)
}

/// [`deploy_attempt`] against the node listening on `port`.
fn deploy_attempt_at(port: u16, filename: &str, content: &str) -> Option<(u16, String)> {
    let boundary = "----nanoUpgradeBoundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n{content}\r\n\
         --{boundary}--\r\n"
    );
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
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

/// Runs `create` (one committed create through `via`, returning its key) until
/// the keys cover every partition; each create may land on any of them.
/// Starts only once `via` knows every partition's leader
/// ([`wait_ingress_knows_every_leader`]). A partition can still lose its leader
/// after that, and creates then all land on the others, so the bound is time,
/// not a number of attempts: past the usual number they are paced and go on
/// until an election has had its time. `detail` is added to the failure.
fn cover_every_partition(
    c: &Cluster,
    via: usize,
    what: &str,
    mut create: impl FnMut() -> String,
    detail: impl Fn() -> String,
) -> Vec<String> {
    wait_ingress_knows_every_leader(Duration::from_secs(90), c, via);
    let deadline = Instant::now() + c.through_elections(Duration::from_secs(90));
    let mut keys = Vec::new();
    let mut landed = vec![0usize; PARTITIONS as usize];
    while landed.contains(&0) {
        if keys.len() >= 20 * PARTITIONS as usize {
            std::thread::sleep(Duration::from_millis(200));
        }
        if Instant::now() >= deadline {
            panic!(
                "{what} through node {via} never covered every partition \
                 (creates landed per partition: {landed:?}{})\n{}\n{}",
                detail(),
                placement_diagnostics(c),
                tail(&c.all_logs())
            );
        }
        let key = create();
        landed[nanobpmn_engine_core::partition_of(key.parse::<u64>().unwrap()) as usize] += 1;
        keys.push(key);
    }
    keys
}

/// Creates instances of `process` through `via` until the created keys cover
/// every partition ([`cover_every_partition`]), so a definition missing from
/// ANY partition's engine fails the call instead of hiding behind another
/// partition. Returns the keys.
fn create_on_every_partition(c: &Cluster, via: usize, process: &str) -> Vec<String> {
    let refused = std::cell::RefCell::new(Vec::<String>::new());
    let body = format!(r#"{{"processDefinitionId":"{process}"}}"#);
    let create = || {
        let mut key = None;
        wait_for(
            &format!("a committed create of {process} through node {via}"),
            c.through_elections(Duration::from_secs(90)),
            || match request(c.port(via), "POST", "/v2/process-instances", Some(&body)) {
                Some((200, resp)) => {
                    let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
                    key = v["processInstanceKey"].as_str().map(str::to_string);
                    key.is_some()
                }
                other => {
                    // Keep the first few refusals verbatim: a create that never
                    // reaches a partition is either refused here or rerouted.
                    let mut refused = refused.borrow_mut();
                    if refused.len() < 8 {
                        refused.push(format!("{other:?}"));
                    }
                    false
                }
            },
            c,
        );
        key.unwrap()
    };
    cover_every_partition(c, via, &format!("creates of {process}"), create, || {
        format!("; refused attempts: {:?}", refused.borrow())
    })
}

/// Serves member `via`'s port in this process: `answer` maps each request line
/// to a 200 body. The other members stay down. Serves until the test ends.
fn stub_ingress(c: &Cluster, via: usize, mut answer: impl FnMut(&str) -> String + Send + 'static) {
    // port-owner: the accept thread. The port is leased to the member, which is
    // down.
    let listener = std::net::TcpListener::bind(("127.0.0.1", c.port(via))).unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let mut s = s.unwrap();
            // Read the whole request: closing with unread bytes resets the
            // connection and could lose the answer.
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let text = String::from_utf8_lossy(&raw).into_owned();
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let want = head
                        .lines()
                        .find_map(|l| l.strip_prefix("Content-Length: "))
                        .map_or(0, |v| v.parse::<usize>().unwrap());
                    if body.len() >= want {
                        break;
                    }
                }
                match s.read(&mut buf).unwrap() {
                    0 => break,
                    n => raw.extend_from_slice(&buf[..n]),
                }
            }
            let text = String::from_utf8_lossy(&raw);
            let body = answer(text.lines().next().unwrap_or_default());
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
}

/// #4559: a restarted ingress answers creates before it has hosted every Raft
/// member, and until then its creates for the partitions it does not know a
/// leader of all land on the partition it does. Attempts must be counted only
/// once it reports a leader for every partition; the other members (down
/// here) are not asked.
#[test]
fn creates_wait_for_the_ingress_to_know_every_partition_leader() {
    let c = Cluster::new("late-hosting");
    let mut polls = 0u64;
    let mut creates = 0u64;
    stub_ingress(&c, 0, move |line| {
        if line.starts_with("GET /debug/raft") {
            polls += 1;
            // Partition 0 alone, then all hosted but partition 2 still
            // without a leader, then every leader known.
            let (hosted, last_leader) = match polls {
                1 => (1, -1),
                2 => (PARTITIONS, -1),
                _ => (PARTITIONS, 1),
            };
            return (0..hosted)
                .map(|p| {
                    let leader = if p == 2 { last_leader } else { 1 };
                    format!("partition={p} node=0 leader={leader} applied=1\n")
                })
                .collect();
        }
        creates += 1;
        let p = if polls >= 3 { creates % PARTITIONS } else { 0 };
        let key = nanobpmn_engine_core::compose_key(p, creates);
        format!(r#"{{"processInstanceKey":"{key}"}}"#)
    });
    let keys = create_on_every_partition(&c, 0, "demo");
    assert_eq!(keys.len(), PARTITIONS as usize, "{keys:?}");
}

/// A partition that loses its leader after the ingress knew every leader takes
/// no create until its election ends, however many land on the others.
#[test]
fn creates_outlast_an_election_that_starts_after_the_leader_check() {
    let c = Cluster::new("late-election");
    let usual = 20 * PARTITIONS;
    let mut creates = 0u64;
    stub_ingress(&c, 0, move |line| {
        if line.starts_with("GET /debug/raft") {
            return (0..PARTITIONS)
                .map(|p| format!("partition={p} node=0 leader=1 applied=1\n"))
                .collect();
        }
        creates += 1;
        // Partition 1 is led again only after more than the usual attempts.
        let p = match creates % PARTITIONS {
            1 if creates <= usual + 3 => 0,
            p => p,
        };
        let key = nanobpmn_engine_core::compose_key(p, creates);
        format!(r#"{{"processInstanceKey":"{key}"}}"#)
    });
    let keys = create_on_every_partition(&c, 0, "demo");
    assert!(keys.len() > usual as usize, "{}", keys.len());
}

/// #4575: a timed-out wait reports how far every member got, so the failure
/// itself tells a lost command, a Raft lag, unfinished staged work and a
/// lagging projection apart.
#[test]
fn a_timed_out_wait_reports_member_progress() {
    let c = Cluster::new("progress-report");
    stub_ingress(&c, 0, |line| {
        if line.starts_with("GET /debug/raft") {
            "partition=1 node=0 last_log=9 applied=7\n".into()
        } else {
            "partition=1 owned=true led=true\n  instances={}\n  pending_fanouts=1 \
             pending_fanout_keys=[42]\n    inst=5 elems=[]\n  read_model_position=11\n"
                .into()
        }
    });
    let raft = c.members[2].data.join("raft").join("p1");
    std::fs::create_dir_all(&raft).unwrap();
    std::fs::write(
        raft.join("seg-0.ndjson"),
        r#"{"log_id":{"index":4},"payload":{"Normal":{"items":[{"command":{"BroadcastSignal":{}}}]}}}"#,
    )
    .unwrap();
    std::fs::write(
        c.members[2].data.join("journal"),
        r#"{"SignalBroadcast":{}}{"ScopeTeardownStaged":{}}"#,
    )
    .unwrap();
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        wait_for("never", Duration::from_millis(1), || false, &c);
    }))
    .expect_err("the wait never holds");
    let failure = failure.downcast_ref::<String>().unwrap();
    for expected in [
        "timed out waiting for never",
        "last_log=9 applied=7",
        "pending_fanout_keys=[42]",
        "read_model_position=11",
        "node 1 /debug/raft: no answer",
        "node 2 Raft log p0: \"BroadcastSignal\" x0",
        "node 2 Raft log p1: \"BroadcastSignal\" x1",
        "x[1, 1, 0]",
    ] {
        assert!(failure.contains(expected), "no {expected:?} in: {failure}");
    }
    assert!(!failure.contains("inst=5"), "sample left out: {failure}");
}

/// #4559: a partition that never gets a leader fails the wait, naming the
/// ingress and showing the placement diagnostics.
#[test]
fn ingress_leader_wait_fails_with_placement_diagnostics() {
    let c = Cluster::new("never-led");
    stub_ingress(&c, 0, |_| {
        "partition=0 node=0 leader=1 applied=1\npartition=1 node=0 leader=-1 applied=1\n".into()
    });
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        wait_ingress_knows_every_leader(Duration::from_millis(500), &c, 0);
    }))
    .expect_err("partitions 1 and 2 have no leader");
    let failure = failure.downcast_ref::<String>().unwrap();
    for expected in [
        "node 0 to report a leader for every partition",
        "placement diagnostics",
        "node 0 /debug/raft: 200 partition=0 node=0 leader=1",
        "partition=1 node=0 leader=-1",
        "node 1 /debug/raft: no answer",
    ] {
        assert!(failure.contains(expected), "no {expected:?} in: {failure}");
    }
}

/// Every member's view of create placement, for a coverage failure: who leads
/// each partition (`/debug/raft`) and the gossiped peer create-load that
/// weighted placement reads (`/debug/peers`). A partition that creates never
/// reach is either led somewhere the ingress does not forward to, or its leader
/// is weighted out (gossiped as shedding) or unreachable from the ingress
/// (#3592). Unreachable members are reported as such.
fn placement_diagnostics(c: &Cluster) -> String {
    let mut out = String::from("placement diagnostics (#3592):");
    for id in 0..c.members.len() {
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
        assert_restarted_matches_prefix(&c, id, Some(&mut keys));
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

/// Capability of the #4222 scenario: ad-hoc sub-process output mappings
/// (`CLUSTER_VERSION` 22).
const CONTAINER_OUTPUTS_FEATURE: &str = "adhoc-container-outputs-v1";
/// Process id of the #4222 probe.
const CONTAINER_OUTPUTS_PROCESS: &str = "upg_adhoc_outputs";
/// Job type of the probe's AI Agent container (the agent job).
const CONTAINER_OUTPUTS_AGENT: &str = "upg-adhoc-outputs-agent";
/// Job type of the service task after the container, which reads the mapped
/// answer.
const CONTAINER_OUTPUTS_AFTER: &str = "upg-adhoc-outputs-after";
/// The leader's mark and the cluster version it implies, as serialized in a
/// Raft log item.
const CONTAINER_OUTPUTS_MARK: &str = "\"adhoc_container_outputs\":true";
const VERSION_22_STAMP: &str = "\"cluster_version\":22";

/// `start -> AI Agent ad-hoc container (output agent.responseText ->
/// answerText) -> After (service task) -> end`, with DI. The container's
/// single tool is never activated: an agent turn that activates nothing
/// completes the container, whose output mapping then writes `answerText`
/// (#4222). The previous release drops the mapping.
fn container_outputs_bpmn() -> String {
    let id = CONTAINER_OUTPUTS_PROCESS;
    let agent = CONTAINER_OUTPUTS_AGENT;
    let after = CONTAINER_OUTPUTS_AFTER;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:adHocSubProcess id="AI_Agent">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="{agent}" />
        <zeebe:adHoc />
        <zeebe:ioMapping>
          <zeebe:output source="=agent.responseText" target="answerText" />
        </zeebe:ioMapping>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:serviceTask id="Tool">
        <bpmn:extensionElements><zeebe:taskDefinition type="{agent}-tool" /></bpmn:extensionElements>
      </bpmn:serviceTask>
    </bpmn:adHocSubProcess>
    <bpmn:serviceTask id="After">
      <bpmn:extensionElements><zeebe:taskDefinition type="{after}" /></bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming>
      <bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="AI_Agent" />
    <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="After" />
    <bpmn:sequenceFlow id="f3" sourceRef="After" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="AI_Agent_di" bpmnElement="AI_Agent" isExpanded="true"><dc:Bounds x="200" y="100" width="200" height="200" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Tool_di" bpmnElement="Tool"><dc:Bounds x="250" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="After_di" bpmnElement="After"><dc:Bounds x="460" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="620" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="200" /><di:waypoint x="200" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="400" y="200" /><di:waypoint x="460" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f3_di" bpmnElement="f3"><di:waypoint x="560" y="200" /><di:waypoint x="620" y="200" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Runs one agent turn on every parked probe instance (completing each agent
/// job with an answer and no activation, so the container completes) and
/// waits until `n` distinct `After` jobs are activatable. Returns each
/// `After` job's `answerText` (JSON `null` when the container's output
/// mapping was not applied). Termination keys only on observed `After` jobs,
/// so a completion whose response is lost cannot wedge the wait. `After` jobs
/// are completed once observed, so the instances end.
fn container_output_turns(c: &Cluster, n: usize, phase: &str) -> Vec<serde_json::Value> {
    let complete = r#"{"variables":{"agent":{"responseText":"the answer"}},"result":{"type":"adHocSubProcess","activateElements":[]}}"#;
    let mut seen = std::collections::BTreeMap::new();
    let mut via = 0;
    wait_for(
        &format!("{n} ad-hoc containers to complete {phase}"),
        Duration::from_secs(180),
        || {
            for (key, _) in activate_jobs(c, via, CONTAINER_OUTPUTS_AGENT, "agent") {
                let path = format!("/v2/jobs/{key}/completion");
                let _ = request(c.port(via), "POST", &path, Some(complete));
            }
            for (key, answer) in activate_jobs(c, via, CONTAINER_OUTPUTS_AFTER, "answerText") {
                let path = format!("/v2/jobs/{key}/completion");
                let _ = request(c.port(via), "POST", &path, Some("{}"));
                seen.insert(key, answer);
            }
            via = (via + 1) % NODES;
            seen.len() >= n
        },
        c,
    );
    seen.into_values().collect()
}

/// Asserts no member logged a version-22 (marked) entry on any partition.
fn assert_no_version_22_entry(c: &Cluster, phase: &str) {
    for m in &c.members {
        for p in 0..PARTITIONS {
            for item in raft_items(&m.data, p) {
                assert!(
                    !item.payload.contains(CONTAINER_OUTPUTS_MARK)
                        && !item.payload.contains(VERSION_22_STAMP),
                    "{phase}: node {} partition {p} logged a version-22 entry while an old member \
                     is present: {item:?}",
                    m.id
                );
            }
        }
    }
}

/// #4222 (RELEASE.md section 1e2): ad-hoc sub-process output mappings
/// (`adhoc-container-outputs-v1`, cluster version 22) on a real 3-node, RF=3
/// cluster rolled from the previous release (which predates it) onto HEAD:
///
/// 1. **mixed cluster** — with one old member and two upgraded ones, an
///    ad-hoc container completes on every partition WITHOUT applying its
///    output mapping (as the old member does), no member logs a version-22
///    entry, and nothing diverges;
/// 2. **fully upgraded** — the leaders mark entries `adhoc_container_outputs`
///    (version 22), and a completing container applies its output mapping
///    (the next task sees `answerText`) on every partition, with every member
///    agreeing;
/// 3. **snapshot recovery** — every member in turn is restarted from a forced
///    journal snapshot plus a tail, matches the leader's log prefix and holds
///    fresh agreeing digest claims;
/// 4. **rollback refusal** — the previous release's binary started on
///    upgraded data refuses it, and an old replacement member is refused at
///    the join handshake.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn adhoc_container_outputs_survive_a_real_rolling_upgrade() {
    if feature() != CONTAINER_OUTPUTS_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs an old build \
             lacking {CONTAINER_OUTPUTS_FEATURE})",
            feature()
        );
        return;
    }
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("adhoc-outputs");
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    // The previous release parses the container's output mapping (it only
    // never applies it), so the probe deploys on the all-old cluster.
    deploy_resource(&c, 0, "adhoc-outputs.bpmn", &container_outputs_bpmn());
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // ---- Phase 1: rolling upgrade. With one old member left, a completing
    // container applies no output mapping anywhere.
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
        if old_left == 1 {
            let probes = create_on_every_partition(&c, id, CONTAINER_OUTPUTS_PROCESS);
            let answers = container_output_turns(&c, probes.len(), "in the mixed cluster");
            assert!(
                answers.iter().all(serde_json::Value::is_null),
                "a container applied its output mapping while an old member is present: \
                 {answers:?}\n{}",
                tail(&c.all_logs())
            );
            assert_no_version_22_entry(&c, "mixed cluster");
            assert_eq!(
                c.latch_refusals(),
                0,
                "latch recorded while an old member is present\n{}",
                tail(&c.all_logs())
            );
        }
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }

    // ---- Phase 2: fully upgraded. Once the leaders see every member
    // advertise the capability they mark entries, and a completing container
    // applies its output mapping. Retried: the first rounds may still be
    // proposed before the leaders refresh the peers' capabilities.
    let mut applied = false;
    for round in 0..10 {
        let probes = create_on_every_partition(&c, round % NODES, CONTAINER_OUTPUTS_PROCESS);
        let answers = container_output_turns(&c, probes.len(), "after the upgrade");
        if answers.iter().all(|a| a == "the answer") {
            applied = true;
            break;
        }
    }
    assert!(
        applied,
        "a fully upgraded cluster never applied the container's output mapping on every \
         partition\n{}",
        tail(&c.all_logs())
    );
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
    c.assert_no_divergence("after the container completions");

    // ---- Phase 3: snapshot recovery of every member.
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
        assert_restarted_matches_prefix(&c, id, Some(&mut keys));
        assert_fresh_digest_claims(&c, &before, id, &mut keys);
        assert_visible_everywhere(&mut c, &keys);
        c.assert_no_divergence(&format!("after snapshot recovery of node {id}"));
    }
    // Completion probes stay out of `keys`: `assert_visible_everywhere`
    // requires every listed instance to be ACTIVE.
    let probes = create_on_every_partition(&c, 0, CONTAINER_OUTPUTS_PROCESS);
    let answers = container_output_turns(&c, probes.len(), "after snapshot recovery");
    assert!(
        answers.iter().all(|a| a == "the answer"),
        "a recovered cluster dropped the container's output mapping: {answers:?}"
    );

    // ---- Phase 4: rollback refusal.
    c.kill(2);
    c.start(2, Bin::Old);
    await_rollback_refusal(&mut c, 2, "post-upgrade ad-hoc output data");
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

// ---------------------------------------------------------------------------
// Model shapes gated by a capability: refused at deploy while an old member
// remains. Shared by the scenarios of cluster versions 24 to 28.
// ---------------------------------------------------------------------------

/// A model shape that every member must support before it can be deployed.
struct GatedModel {
    /// The capability the shape needs. Its scenario runs only in the workflow
    /// lane that selects it.
    feature: &'static str,
    /// The probe's process id.
    process: &'static str,
    /// The probe's BPMN.
    bpmn: fn() -> String,
    /// The cluster version of an entry carrying the shape, as serialized in a
    /// Raft log item.
    stamp: &'static str,
    /// The stored container's fence, which the previous release cannot decode.
    fence: &'static str,
}

/// `start -> receive task -> end`, with DI: a shape behind the older
/// `receive-task-v1` gate, which the previous release advertises.
fn receive_task_bpmn(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:message id="msg" name="{id}-message"><bpmn:extensionElements><zeebe:subscription correlationKey="=&quot;k&quot;" /></bpmn:extensionElements></bpmn:message>
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:receiveTask id="receive" messageRef="msg"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:receiveTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="receive" />
    <bpmn:sequenceFlow id="f2" sourceRef="receive" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="122" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="receive_di" bpmnElement="receive"><dc:Bounds x="200" y="100" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="360" y="122" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="140" /><di:waypoint x="200" y="140" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="300" y="140" /><di:waypoint x="360" y="140" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

impl GatedModel {
    /// Whether this lane does not select the scenario of this shape (logged).
    fn skipped(&self) -> bool {
        let skipped = feature() != self.feature;
        if skipped {
            eprintln!(
                "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs an old build \
                 lacking {})",
                feature(),
                self.feature
            );
        }
        skipped
    }

    fn filename(&self) -> String {
        format!("{}.bpmn", self.process)
    }

    /// Upgraded member `via` refuses the probe with a `503` naming the
    /// capability. The same gate reports an unreachable peer the same way, so a
    /// receive task (which needs a capability every member has) is accepted
    /// through it first.
    fn assert_refused(&self, c: &Cluster, via: usize, phase: &str) {
        let control = format!("upgrade-receive-{phase}-{via}");
        deploy_resource(
            c,
            via,
            &format!("{control}.bpmn"),
            &receive_task_bpmn(&control),
        );
        let answer = deploy_attempt(c, via, &self.filename(), &(self.bpmn)());
        assert!(
            answer
                .as_ref()
                .is_some_and(|(status, raw)| *status == 503 && raw.contains(self.feature)),
            "node {via} did not refuse {} with a 503 naming {} while an old member is \
             present: {answer:?}\n{}",
            self.process,
            self.feature,
            tail(&c.all_logs())
        );
    }

    /// Whether member `m`'s Raft log of partition `p` holds the probe's
    /// definition in an entry stamped with the shape's cluster version.
    fn logged(&self, m: &Member, p: u64) -> bool {
        raft_items(&m.data, p)
            .iter()
            .any(|i| i.payload.contains(self.fence) && i.payload.contains(self.stamp))
    }

    /// No member holds any trace of the refused deployment: not in a Raft log, a
    /// journal or a snapshot. [`Self::deploy_everywhere`] finds it with the same
    /// readers once it is accepted, so this is not vacuous.
    fn assert_unwritten(&self, c: &Cluster, phase: &str) {
        for m in &c.members {
            assert!(
                !journal_mentions(&m.data, self.process),
                "{phase}: node {} stored the refused deployment",
                m.id
            );
            for p in 0..PARTITIONS {
                for item in raft_items(&m.data, p) {
                    assert!(
                        !item.payload.contains(self.process) && !item.payload.contains(self.stamp),
                        "{phase}: node {} partition {p} logged the refused deployment: {item:?}",
                        m.id
                    );
                }
            }
        }
    }

    /// Starts a cluster on the previous release and upgrades it member by
    /// member. While an old member is left, every upgraded member refuses the
    /// probe and no member writes any of it. Returns the upgraded cluster and
    /// its `demo` instances.
    ///
    /// Only upgraded members are asked: the gate is theirs. With two old members
    /// left, partition 0 is led by one of them (node 0 just restarted), so the
    /// upgraded member must refuse instead of forwarding to a leader that does
    /// not know the shape.
    fn roll_while_refused(&self, name: &str) -> (Cluster, Vec<String>) {
        assert_old_binary_predates_feature();
        let mut c = Cluster::new(name);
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
        for id in 0..NODES {
            kill_and_await_reelection(&mut c, id);
            c.start(id, Bin::New);
            wait_ready(&c, id);
            wait_all_partitions_led(&c);
            let old_left = NODES - 1 - id;
            if old_left > 0 {
                let phase = format!("{old_left}-old");
                for via in 0..=id {
                    self.assert_refused(&c, via, &phase);
                }
                // Entries committed after the refusals, applied by every member.
                keys.extend(create_on_every_partition(&c, id, "demo"));
                assert_visible_everywhere(&mut c, &keys);
                self.assert_unwritten(&c, &phase);
            }
            c.assert_no_divergence(&format!("after upgrading node {id}"));
        }
        (c, keys)
    }

    /// Deploys the probe on the upgraded cluster and waits until every member
    /// has logged (stamped) and journaled it.
    fn deploy_everywhere(&self, c: &Cluster) {
        deploy_resource(c, 0, &self.filename(), &(self.bpmn)());
        wait_for(
            &format!("every member to log and journal {}", self.process),
            Duration::from_secs(60),
            || {
                c.members.iter().all(|m| {
                    (0..PARTITIONS).all(|p| self.logged(m, p))
                        && journal_mentions(&m.data, self.process)
                })
            },
            c,
        );
    }

    /// The previous release refuses member 2's upgraded storage, naming one of
    /// `records`, the stored names only this shape's release knows.
    fn assert_rollback_refused(&self, c: &mut Cluster, records: &[&str], keys: &mut Vec<String>) {
        c.kill(2);
        c.start(2, Bin::Old);
        await_rollback_refusal(c, 2, self.process);
        let log = strip_ansi(&c.log_of_boot(2, c.last_boot(2)));
        assert!(
            records
                .iter()
                .any(|v| log.contains(&format!("unknown variant `{v}`"))),
            "the previous release did not refuse a record of {}\n{}",
            self.feature,
            tail(&log)
        );
        keys.extend(create_instances(c, 0, 2));
        c.assert_no_divergence("after the rollback attempt");
    }
}

/// Each probe needs exactly the capability of its scenario: with another one, a
/// refusal by the mixed cluster would not test this gate.
#[test]
fn gated_model_probes_need_only_their_own_capability() {
    let stepped = STEPPED_PROBES.iter().map(|p| &p.model);
    for model in stepped.chain([&EVENT_SUBPROCESS, &END_LISTENERS]) {
        let defs = nanobpmn_engine_core::bpmn::parse_bpmn(&(model.bpmn)()).expect("probe parses");
        let [def] = defs.as_slice() else {
            panic!("{}: {} processes", model.process, defs.len());
        };
        assert_eq!(def.id, model.process);
        assert_eq!(def.required_model_capabilities(), [model.feature]);
    }
}

/// Restarts every member in turn from a forced journal snapshot plus a journal
/// tail. After each restart, all members agree and show `keys` (which grows)
/// and `probes` as active.
fn restart_every_member(c: &mut Cluster, keys: &mut Vec<String>, probes: &[String]) {
    for id in 0..NODES {
        let checkpoint = force_journal_snapshot(c, id);
        let applied_at_checkpoint = raft_status(c, id).expect("node answers /debug/raft");
        grow_tail_past_checkpoint(c, id, &checkpoint, &applied_at_checkpoint, keys);
        let before = log_heads(c);
        kill_and_await_reelection(c, id);
        c.start(id, Bin::New);
        wait_ready(c, id);
        assert_recovered_from_checkpoint(c, id, &checkpoint);
        assert_restarted_matches_prefix(c, id, Some(keys));
        assert_fresh_digest_claims(c, &before, id, keys);
        assert_visible_everywhere(c, keys);
        assert_visible_everywhere(c, probes);
        assert_same_engine_states(c, &format!("after restarting node {id}"));
        c.assert_no_divergence(&format!("after restarting node {id}"));
    }
}

/// Waits until `n` distinct `job_type` jobs were activated. None is completed.
fn await_jobs(c: &Cluster, job_type: &str, n: usize, phase: &str) {
    let mut seen = std::collections::BTreeSet::new();
    let mut via = 0;
    wait_for(
        &format!("{n} {job_type} job(s) {phase}"),
        Duration::from_secs(120),
        || {
            seen.extend(
                activate_jobs(c, via, job_type, "none")
                    .into_iter()
                    .map(|j| j.0),
            );
            via = (via + 1) % NODES;
            seen.len() >= n
        },
        c,
    );
}

// ---------------------------------------------------------------------------
// Cluster versions 24 to 26: compensation inside an ad-hoc sub-process (#4730),
// an embedded sub-process tool in a nested one (#4729) and a tool with a job
// priority (#4663).
// ---------------------------------------------------------------------------

/// The capability of cluster version 24 (#4730).
const COMPENSATION_FEATURE: &str =
    nanobpmn_engine_core::model_capability::ADHOC_COMPENSATION_CAPABILITY;
/// The capability of cluster version 25 (#4729).
const NESTED_SUBPROCESS_FEATURE: &str =
    nanobpmn_engine_core::model_capability::NESTED_ADHOC_SUBPROCESS_CAPABILITY;
/// The capability of cluster version 26 (#4663). It is also a latch; its lane
/// covers the deployment gate.
const TOOL_PRIORITY_FEATURE: &str = nanobpmn_engine_core::model_capability::JOB_PRIORITY_CAPABILITY;

/// A gated shape whose instances run `steps`, one job each, one after the other,
/// and then complete.
struct SteppedProbe {
    model: GatedModel,
    steps: &'static [&'static str],
    /// The priority every job of the first step has.
    priority: i64,
}

const STEPPED_PROBES: [SteppedProbe; 3] = [
    SteppedProbe {
        model: GatedModel {
            feature: COMPENSATION_FEATURE,
            process: "upgrade-adhoc-comp",
            bpmn: compensation_bpmn,
            stamp: "\"cluster_version\":24",
            fence: "Compensating",
        },
        steps: &["upgrade-adhoc-comp-tool", "upgrade-adhoc-comp-undo"],
        priority: 0,
    },
    SteppedProbe {
        model: GatedModel {
            feature: NESTED_SUBPROCESS_FEATURE,
            process: "upgrade-nested-sub",
            bpmn: nested_subprocess_bpmn,
            stamp: "\"cluster_version\":25",
            fence: "NestedSubProcessTool",
        },
        steps: &["upgrade-nested-sub-tool"],
        priority: 0,
    },
    SteppedProbe {
        model: GatedModel {
            feature: TOOL_PRIORITY_FEATURE,
            process: "upgrade-tool-priority",
            bpmn: tool_priority_bpmn,
            stamp: "\"cluster_version\":26",
            fence: "PrioritizedTool",
        },
        steps: &["upgrade-tool-priority-tool"],
        priority: 70,
    },
];

/// `start -> ad-hoc container -> end`, with DI. The container starts its tool
/// `first` at once and holds `content`; `end` is the content of the end event.
fn stepped_bpmn(id: &str, first: &str, content: &str, shapes: &str, end: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:adHocSubProcess id="host">
      <bpmn:extensionElements><zeebe:adHoc activeElementsCollection="=[&quot;{first}&quot;]" /></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
      {content}
    </bpmn:adHocSubProcess>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming>{end}</bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="host" />
    <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="242" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="host_di" bpmnElement="host" isExpanded="true"><dc:Bounds x="200" y="80" width="480" height="360" /></bpmndi:BPMNShape>
      {shapes}
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="740" y="242" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="260" /><di:waypoint x="200" y="260" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="680" y="260" /><di:waypoint x="740" y="260" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// The tool has a compensation handler, which the end event of the process
/// triggers once the container is complete.
fn compensation_bpmn() -> String {
    stepped_bpmn(
        "upgrade-adhoc-comp",
        "tool",
        r#"<bpmn:serviceTask id="tool"><bpmn:extensionElements><zeebe:taskDefinition type="upgrade-adhoc-comp-tool" /></bpmn:extensionElements></bpmn:serviceTask>
      <bpmn:boundaryEvent id="comp" attachedToRef="tool"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
      <bpmn:serviceTask id="undo" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="upgrade-adhoc-comp-undo" /></bpmn:extensionElements></bpmn:serviceTask>
      <bpmn:association id="assoc" associationDirection="One" sourceRef="comp" targetRef="undo" />"#,
        r#"<bpmndi:BPMNShape id="tool_di" bpmnElement="tool"><dc:Bounds x="260" y="130" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="comp_di" bpmnElement="comp"><dc:Bounds x="292" y="192" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="undo_di" bpmnElement="undo"><dc:Bounds x="420" y="280" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="assoc_di" bpmnElement="assoc"><di:waypoint x="310" y="228" /><di:waypoint x="310" y="320" /><di:waypoint x="420" y="320" /></bpmndi:BPMNEdge>"#,
        "<bpmn:compensateEventDefinition />",
    )
}

/// The container's tool is a nested ad-hoc sub-process, whose tool is an
/// embedded sub-process with one service task.
fn nested_subprocess_bpmn() -> String {
    stepped_bpmn(
        "upgrade-nested-sub",
        "nested",
        r#"<bpmn:adHocSubProcess id="nested">
        <bpmn:extensionElements><zeebe:adHoc activeElementsCollection="=[&quot;sub&quot;]" /></bpmn:extensionElements>
        <bpmn:subProcess id="sub">
          <bpmn:startEvent id="sub_start"><bpmn:outgoing>s1</bpmn:outgoing></bpmn:startEvent>
          <bpmn:serviceTask id="tool"><bpmn:extensionElements><zeebe:taskDefinition type="upgrade-nested-sub-tool" /></bpmn:extensionElements><bpmn:incoming>s1</bpmn:incoming><bpmn:outgoing>s2</bpmn:outgoing></bpmn:serviceTask>
          <bpmn:endEvent id="sub_end"><bpmn:incoming>s2</bpmn:incoming></bpmn:endEvent>
          <bpmn:sequenceFlow id="s1" sourceRef="sub_start" targetRef="tool" />
          <bpmn:sequenceFlow id="s2" sourceRef="tool" targetRef="sub_end" />
        </bpmn:subProcess>
      </bpmn:adHocSubProcess>"#,
        r#"<bpmndi:BPMNShape id="nested_di" bpmnElement="nested" isExpanded="true"><dc:Bounds x="230" y="120" width="420" height="280" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="sub_di" bpmnElement="sub" isExpanded="true"><dc:Bounds x="260" y="170" width="360" height="180" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="sub_start_di" bpmnElement="sub_start"><dc:Bounds x="290" y="242" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="tool_di" bpmnElement="tool"><dc:Bounds x="380" y="220" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="sub_end_di" bpmnElement="sub_end"><dc:Bounds x="540" y="242" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="s1_di" bpmnElement="s1"><di:waypoint x="326" y="260" /><di:waypoint x="380" y="260" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="s2_di" bpmnElement="s2"><di:waypoint x="480" y="260" /><di:waypoint x="540" y="260" /></bpmndi:BPMNEdge>"#,
        "",
    )
}

/// The container's tool declares a job priority.
fn tool_priority_bpmn() -> String {
    stepped_bpmn(
        "upgrade-tool-priority",
        "tool",
        r#"<bpmn:serviceTask id="tool"><bpmn:extensionElements><zeebe:taskDefinition type="upgrade-tool-priority-tool" /><zeebe:jobPriorityDefinition priority="70" /></bpmn:extensionElements></bpmn:serviceTask>"#,
        r#"<bpmndi:BPMNShape id="tool_di" bpmnElement="tool"><dc:Bounds x="390" y="220" width="100" height="80" /></bpmndi:BPMNShape>"#,
        "",
    )
}

/// Drives `demo` instances until every member applied the entry that switches
/// each partition to the new job priority rules. Until then a job without a
/// declared priority gets 50, as in the previous release
/// (docs/upgrading/job-priority.md). A partition switches with an entry its
/// leader proposes once it sees every member support the rules, which can be
/// later than the last member's start. The engine records the switch at the end
/// of that entry's command, so a job the switching entry itself creates still
/// gets 50.
fn await_job_priority_rules(c: &mut Cluster, keys: &mut Vec<String>) {
    drive_until_covered(
        c,
        keys,
        "the switch to the new job priority rules",
        |data, p, applied| {
            raft_batches(data, p)
                .iter()
                .filter(|(index, _)| *index <= applied)
                .flat_map(|(_, batch)| batch["items"].as_array().into_iter().flatten())
                .flat_map(|item| {
                    item["activate_capabilities"]
                        .as_array()
                        .into_iter()
                        .flatten()
                })
                .any(|name| name == TOOL_PRIORITY_FEATURE)
        },
    );
}

impl SteppedProbe {
    /// Waits until the members show `n` first-step jobs in total, all with the
    /// declared priority. A search covers only the partitions of the member asked
    /// (docs/runbook-cluster.md), so it asks every one.
    fn await_priority(&self, c: &Cluster, n: usize, phase: &str) {
        let body = format!(
            r#"{{"filter":{{"type":"{}"}},"page":{{"limit":100}}}}"#,
            self.steps[0]
        );
        let mut answers = Vec::new();
        let mut priorities = Vec::new();
        let found = holds_within(Duration::from_secs(60), || {
            answers = (0..NODES)
                .map(|id| request(c.port(id), "POST", "/v2/jobs/search", Some(&body)))
                .collect();
            priorities.clear();
            for answer in &answers {
                let Some((200, raw)) = answer else {
                    return false;
                };
                let Ok(found) = serde_json::from_str::<serde_json::Value>(raw) else {
                    return false;
                };
                let items = found["items"].as_array().into_iter().flatten();
                priorities.extend(items.map(|j| j["priority"].as_i64()));
            }
            priorities.len() == n
        });
        assert!(
            found,
            "{phase}: expected {n} {} job(s) in search, last answers: {answers:?}",
            self.steps[0]
        );
        assert!(
            priorities.iter().all(|p| *p == Some(self.priority)),
            "{phase}: expected priority {}: {priorities:?}",
            self.priority
        );
    }

    /// Completes every job until all `probes` are completed, then asserts that
    /// each of them ran every step exactly once. `ran` holds the job keys per
    /// step of all probes so far.
    fn finish(
        &self,
        c: &mut Cluster,
        ran: &mut [std::collections::BTreeSet<String>],
        probes: &[String],
        phase: &str,
    ) {
        let mut via = 0;
        wait_for(
            &format!("every {} instance to complete {phase}", self.model.process),
            Duration::from_secs(180),
            || {
                for (step, seen) in self.steps.iter().zip(ran.iter_mut()) {
                    for (key, _) in activate_jobs(c, via, step, "none") {
                        let path = format!("/v2/jobs/{key}/completion");
                        let _ = request(c.port(via), "POST", &path, Some("{}"));
                        seen.insert(key);
                    }
                }
                via = (via + 1) % NODES;
                probes
                    .iter()
                    .all(|k| instance_state(c, via, k).as_deref() == Some("COMPLETED"))
            },
            c,
        );
        assert_state_on(c, &[0, 1, 2], probes, "COMPLETED");
        for (step, seen) in self.steps.iter().zip(ran.iter()) {
            assert_eq!(
                seen.len(),
                probes.len(),
                "{phase}: {step} did not run once per instance: {seen:?}"
            );
        }
        assert_same_engine_states(c, phase);
        c.assert_no_divergence(phase);
    }
}

/// RELEASE.md section 1e2 for cluster versions 24, 25 and 26, each in its own
/// workflow lane, on a real 3-node, RF=3 cluster rolled from the previous release
/// onto HEAD:
///
/// 1. **mixed cluster**: with two and with one old member left, every upgraded
///    member refuses the deployment with a retryable `503`, and no member
///    writes any of it;
/// 2. **fully upgraded**: the same deployment is accepted (a stamped entry on
///    every member), and an instance on every partition runs each step once;
/// 3. **restart**: every member in turn restarts from a journal snapshot plus a
///    tail while instances wait on their first job, and agrees with its peers.
///    Then those complete too;
/// 4. **rollback refusal**: the previous release refuses a member's storage.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_gated_adhoc_shape_survives_a_real_rolling_upgrade() {
    let Some(probe) = STEPPED_PROBES.iter().find(|p| p.model.feature == feature()) else {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} selects none of cluster versions 24 to 26",
            feature()
        );
        return;
    };
    let model = &probe.model;
    let mut ran = vec![std::collections::BTreeSet::new(); probe.steps.len()];
    // ---- Phase 1: rolling upgrade.
    let (mut c, mut keys) = model.roll_while_refused(model.process);

    // ---- Phase 2: fully upgraded.
    await_job_priority_rules(&mut c, &mut keys);
    model.deploy_everywhere(&c);
    let mut probes = create_on_every_partition(&c, 1, model.process);
    probe.await_priority(&c, probes.len(), "after the upgrade");
    probe.finish(&mut c, &mut ran, &probes, "after the upgrade");
    // These wait on their first job across the restarts.
    let waiting = create_on_every_partition(&c, 2, model.process);
    assert_visible_everywhere(&mut c, &waiting);

    // ---- Phase 3: every member restarts from a snapshot and a journal tail.
    restart_every_member(&mut c, &mut keys, &waiting);
    probes.extend(waiting);
    probe.await_priority(&c, probes.len(), "after the restarts");
    probe.finish(&mut c, &mut ran, &probes, "after the restarts");

    // ---- Phase 4: rollback refusal. A snapshot leaves no job record in the
    // journal tail for replay to meet before the definition's fence.
    force_journal_snapshot(&c, 2);
    model.assert_rollback_refused(&mut c, &[model.fence], &mut keys);
}

// ---------------------------------------------------------------------------
// #4850: event sub-processes directly inside an ad-hoc sub-process (#4717).
// ---------------------------------------------------------------------------

/// The capability of cluster version 27 (#4717).
const EVENT_SUBPROCESS_FEATURE: &str =
    nanobpmn_engine_core::model_capability::ADHOC_EVENT_SUBPROCESS_CAPABILITY;
const EVENT_SUBPROCESS_PROCESS: &str = "upgrade-adhoc-esp";
const EVENT_SUBPROCESS_SIGNAL: &str = "upgrade-adhoc-esp-signal";
/// Job types of the container's tool and of the event sub-process's body.
const EVENT_SUBPROCESS_TOOL: &str = "upgrade-adhoc-esp-tool";
const EVENT_SUBPROCESS_HANDLER: &str = "upgrade-adhoc-esp-handler";
/// The journal record of an interruption, unknown to the previous release too.
const INTERRUPTED_RECORD: &str = "AdHocInterrupted";
const EVENT_SUBPROCESS: GatedModel = GatedModel {
    feature: EVENT_SUBPROCESS_FEATURE,
    process: EVENT_SUBPROCESS_PROCESS,
    bpmn: event_subprocess_bpmn,
    stamp: "\"cluster_version\":27",
    fence: "EventSubProcessHost",
};

/// `start -> ad-hoc container -> end`, with DI. The container starts its tool
/// at once and directly holds an interrupting signal event sub-process with one
/// service task. The container ends when that event sub-process does.
fn event_subprocess_bpmn() -> String {
    let id = EVENT_SUBPROCESS_PROCESS;
    let signal = EVENT_SUBPROCESS_SIGNAL;
    let tool = EVENT_SUBPROCESS_TOOL;
    let handler = EVENT_SUBPROCESS_HANDLER;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:signal id="sig" name="{signal}" />
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:adHocSubProcess id="host">
      <bpmn:extensionElements><zeebe:adHoc activeElementsCollection="=[&quot;tool&quot;]" /></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:serviceTask id="tool">
        <bpmn:extensionElements><zeebe:taskDefinition type="{tool}" /></bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:subProcess id="esp" triggeredByEvent="true">
        <bpmn:startEvent id="esp_start" isInterrupting="true">
          <bpmn:outgoing>e1</bpmn:outgoing>
          <bpmn:signalEventDefinition signalRef="sig" />
        </bpmn:startEvent>
        <bpmn:serviceTask id="handler">
          <bpmn:extensionElements><zeebe:taskDefinition type="{handler}" /></bpmn:extensionElements>
          <bpmn:incoming>e1</bpmn:incoming>
          <bpmn:outgoing>e2</bpmn:outgoing>
        </bpmn:serviceTask>
        <bpmn:endEvent id="esp_end"><bpmn:incoming>e2</bpmn:incoming></bpmn:endEvent>
        <bpmn:sequenceFlow id="e1" sourceRef="esp_start" targetRef="handler" />
        <bpmn:sequenceFlow id="e2" sourceRef="handler" targetRef="esp_end" />
      </bpmn:subProcess>
    </bpmn:adHocSubProcess>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="host" />
    <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="242" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="host_di" bpmnElement="host" isExpanded="true"><dc:Bounds x="200" y="80" width="440" height="360" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="tool_di" bpmnElement="tool"><dc:Bounds x="240" y="110" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="esp_di" bpmnElement="esp" isExpanded="true"><dc:Bounds x="240" y="220" width="360" height="180" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="esp_start_di" bpmnElement="esp_start"><dc:Bounds x="270" y="292" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="handler_di" bpmnElement="handler"><dc:Bounds x="360" y="270" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="esp_end_di" bpmnElement="esp_end"><dc:Bounds x="520" y="292" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="700" y="242" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="260" /><di:waypoint x="200" y="260" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="640" y="260" /><di:waypoint x="700" y="260" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="e1_di" bpmnElement="e1"><di:waypoint x="306" y="310" /><di:waypoint x="360" y="310" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="e2_di" bpmnElement="e2"><di:waypoint x="460" y="310" /><di:waypoint x="520" y="310" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Broadcasts the probe's signal until the owner of each instance in `keys` has
/// journaled its container's interruption. A container is interrupted once,
/// whatever the number of broadcasts.
fn interrupt_containers(c: &Cluster, via: usize, keys: &[String], phase: &str) {
    let body = format!(r#"{{"signalName":"{EVENT_SUBPROCESS_SIGNAL}"}}"#);
    let mut last: Option<Instant> = None;
    wait_for(
        &format!("{} container interruption(s) {phase}", keys.len()),
        Duration::from_secs(120),
        || {
            if last.is_none_or(|t| t.elapsed() > Duration::from_secs(10)) {
                let answer = request(c.port(via), "POST", "/v2/signals/broadcast", Some(&body));
                eprintln!("[upgrade] signal broadcast {phase}: {answer:?}");
                last = Some(Instant::now());
            }
            keys.iter().all(|key| {
                let p = nanobpmn_engine_core::partition_of(key.parse::<u64>().unwrap());
                let owner = &c.members[journal_owner(c, p)];
                let record = format!(r#""{INTERRUPTED_RECORD}":{{"instance_key":{key},"#);
                journal_mentions(&owner.data, &record)
            })
        },
        c,
    );
}

/// #4850 (RELEASE.md section 1e2): an event sub-process directly inside an
/// ad-hoc sub-process (`adhoc-event-subprocess-v1`, cluster version 27) on a
/// real 3-node, RF=3 cluster rolled from the previous release onto HEAD:
///
/// 1. **mixed cluster**: with two and with one old member left, every upgraded
///    member refuses the deployment with a retryable `503`, and no member
///    writes any of it;
/// 2. **fully upgraded**: the same deployment is accepted (a version-27 entry
///    on every member), and a signal interrupts a running container on every
///    partition;
/// 3. **restart**: every member in turn restarts from a journal snapshot plus a
///    tail, with interrupted and still armed containers, and agrees with its
///    peers. Then the armed ones are interrupted too, and all complete;
/// 4. **rollback refusal**: the previous release refuses a member's storage.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn an_event_subprocess_in_an_adhoc_subprocess_survives_a_real_rolling_upgrade() {
    if EVENT_SUBPROCESS.skipped() {
        return;
    }
    // ---- Phase 1: rolling upgrade.
    let (mut c, mut keys) = EVENT_SUBPROCESS.roll_while_refused("adhoc-esp");

    // ---- Phase 2: fully upgraded.
    EVENT_SUBPROCESS.deploy_everywhere(&c);
    let mut probes = create_on_every_partition(&c, 1, EVENT_SUBPROCESS_PROCESS);
    await_jobs(&c, EVENT_SUBPROCESS_TOOL, probes.len(), "after the upgrade");
    interrupt_containers(&c, 2, &probes, "after the upgrade");
    await_jobs(
        &c,
        EVENT_SUBPROCESS_HANDLER,
        probes.len(),
        "after the upgrade",
    );
    // These stay armed across the restarts.
    let armed = create_on_every_partition(&c, 1, EVENT_SUBPROCESS_PROCESS);
    probes.extend(armed.iter().cloned());
    assert_visible_everywhere(&mut c, &probes);
    assert_same_engine_states(&c, "after the first interruptions");
    c.assert_no_divergence("after the first interruptions");

    // ---- Phase 3: every member restarts from a snapshot and a journal tail.
    restart_every_member(&mut c, &mut keys, &probes);
    interrupt_containers(&c, 0, &armed, "after the restarts");
    // The tools never complete, so an instance ends only because its container
    // was interrupted and its event sub-process then ended.
    let mut via = 0;
    wait_for(
        "every interrupted container to complete",
        Duration::from_secs(180),
        || {
            for (key, _) in activate_jobs(&c, via, EVENT_SUBPROCESS_HANDLER, "none") {
                let path = format!("/v2/jobs/{key}/completion");
                let _ = request(c.port(via), "POST", &path, Some("{}"));
            }
            via = (via + 1) % NODES;
            probes
                .iter()
                .all(|k| instance_state(&c, via, k).as_deref() == Some("COMPLETED"))
        },
        &c,
    );
    assert_state_on(&mut c, &[0, 1, 2], &probes, "COMPLETED");
    assert_same_engine_states(&c, "after the last interruptions");
    c.assert_no_divergence("after the last interruptions");

    // ---- Phase 4: rollback refusal.
    // Either record of this capability may be the first one replay meets: the
    // forced snapshot can have compacted the deployment out of the journal that
    // is replayed first, which leaves the later interruption.
    let records = [EVENT_SUBPROCESS.fence, INTERRUPTED_RECORD];
    EVENT_SUBPROCESS.assert_rollback_refused(&mut c, &records, &mut keys);
}

// ---------------------------------------------------------------------------
// #4868: `end` listeners of a nested ad-hoc sub-process (#4862).
// ---------------------------------------------------------------------------

/// The capability of cluster version 28 (#4862).
const END_LISTENERS_FEATURE: &str =
    nanobpmn_engine_core::model_capability::NESTED_ADHOC_END_LISTENERS_CAPABILITY;
const END_LISTENERS_PROCESS: &str = "upgrade-nested-end";
/// Job types of the nested container's tool, of its two `end` listeners and of
/// the task after the parent container, in the order one instance runs them.
const END_LISTENERS_JOBS: [&str; 4] = [
    "upgrade-nested-end-tool",
    "upgrade-nested-end-first",
    "upgrade-nested-end-second",
    "upgrade-nested-end-after",
];
/// What each of [`END_LISTENERS_JOBS`] is completed with.
const END_LISTENERS_ANSWERS: [&str; 4] = [
    "{}",
    r#"{"variables":{"got":"first"}}"#,
    r#"{"variables":{"got":"second"}}"#,
    "{}",
];
const END_LISTENERS: GatedModel = GatedModel {
    feature: END_LISTENERS_FEATURE,
    process: END_LISTENERS_PROCESS,
    bpmn: end_listeners_bpmn,
    stamp: "\"cluster_version\":28",
    fence: "NestedEndListeners",
};

/// `start -> ad-hoc container -> after (service task) -> end`, with DI. The
/// container's only tool is a nested ad-hoc sub-process with one service task
/// and two `end` listeners. The container collects `got`, which only the
/// listeners write, into `results`.
fn end_listeners_bpmn() -> String {
    let id = END_LISTENERS_PROCESS;
    let [tool, first, second, after] = END_LISTENERS_JOBS;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:adHocSubProcess id="host">
      <bpmn:extensionElements><zeebe:adHoc activeElementsCollection="=[&quot;nested&quot;]" outputCollection="results" outputElement="=got" /></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:adHocSubProcess id="nested">
        <bpmn:extensionElements>
          <zeebe:adHoc activeElementsCollection="=[&quot;tool&quot;]" />
          <zeebe:executionListeners>
            <zeebe:executionListener eventType="end" type="{first}" />
            <zeebe:executionListener eventType="end" type="{second}" />
          </zeebe:executionListeners>
        </bpmn:extensionElements>
        <bpmn:serviceTask id="tool">
          <bpmn:extensionElements><zeebe:taskDefinition type="{tool}" /></bpmn:extensionElements>
        </bpmn:serviceTask>
      </bpmn:adHocSubProcess>
    </bpmn:adHocSubProcess>
    <bpmn:serviceTask id="after">
      <bpmn:extensionElements><zeebe:taskDefinition type="{after}" /></bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming>
      <bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="host" />
    <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="after" />
    <bpmn:sequenceFlow id="f3" sourceRef="after" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="202" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="host_di" bpmnElement="host" isExpanded="true"><dc:Bounds x="200" y="80" width="280" height="280" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="nested_di" bpmnElement="nested" isExpanded="true"><dc:Bounds x="240" y="120" width="200" height="200" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="tool_di" bpmnElement="tool"><dc:Bounds x="290" y="180" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="after_di" bpmnElement="after"><dc:Bounds x="540" y="180" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="700" y="202" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="220" /><di:waypoint x="200" y="220" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="480" y="220" /><di:waypoint x="540" y="220" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f3_di" bpmnElement="f3"><di:waypoint x="640" y="220" /><di:waypoint x="700" y="220" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// The jobs of the #4868 probe seen so far: per entry of
/// [`END_LISTENERS_JOBS`], each job key with the `results` it carried.
#[derive(Default)]
struct EndListenerJobs([std::collections::BTreeMap<String, serde_json::Value>; 4]);

impl EndListenerJobs {
    /// Activates jobs of step `step` through `via`, and completes them if
    /// `complete`.
    fn poll(&mut self, c: &Cluster, via: usize, step: usize, complete: bool) {
        for (key, results) in activate_jobs(c, via, END_LISTENERS_JOBS[step], "results") {
            if complete {
                let path = format!("/v2/jobs/{key}/completion");
                let answer = Some(END_LISTENERS_ANSWERS[step]);
                let _ = request(c.port(via), "POST", &path, answer);
            }
            self.0[step].insert(key, results);
        }
    }

    /// Completes every job before step `to`, until `n` more jobs of step `to`
    /// than before were activated. Those stay open.
    fn park(&mut self, c: &Cluster, to: usize, n: usize) {
        let target = self.0[to].len() + n;
        let mut via = 0;
        wait_for(
            &format!("{n} more {} job(s)", END_LISTENERS_JOBS[to]),
            Duration::from_secs(120),
            || {
                for step in 0..to {
                    self.poll(c, via, step, true);
                }
                self.poll(c, via, to, false);
                via = (via + 1) % NODES;
                self.0[to].len() >= target
            },
            c,
        );
    }

    /// Completes every job until all `probes` are completed, then asserts that
    /// each probe ran every step exactly once, and that its parent container
    /// collected what the last listener wrote.
    fn finish(&mut self, c: &mut Cluster, probes: &[String], phase: &str) {
        let mut via = 0;
        wait_for(
            &format!("every nested container's instance to complete {phase}"),
            Duration::from_secs(180),
            || {
                for step in 0..END_LISTENERS_JOBS.len() {
                    self.poll(c, via, step, true);
                }
                via = (via + 1) % NODES;
                probes
                    .iter()
                    .all(|k| instance_state(c, via, k).as_deref() == Some("COMPLETED"))
            },
            c,
        );
        assert_state_on(c, &[0, 1, 2], probes, "COMPLETED");
        for (step, jobs) in self.0.iter().enumerate() {
            assert_eq!(
                jobs.len(),
                probes.len(),
                "{phase}: {} ran once per instance: {jobs:?}",
                END_LISTENERS_JOBS[step]
            );
        }
        let [.., after] = &self.0;
        assert!(
            after.values().all(|r| *r == serde_json::json!(["second"])),
            "{phase}: a parent collected its result before the listeners ran: {after:?}"
        );
    }
}

/// #4868 (RELEASE.md section 1e2): `end` listeners of an ad-hoc sub-process that
/// is a tool of another one (`adhoc-nested-end-listeners-v1`, cluster version
/// 28) on a real 3-node, RF=3 cluster rolled from the previous release onto
/// HEAD:
///
/// 1. **mixed cluster**: with two and with one old member left, every upgraded
///    member refuses the deployment with a retryable `503`, and no member
///    writes any of it;
/// 2. **fully upgraded**: the same deployment is accepted (a version-28 entry
///    on every member), and on every partition the listeners run before the
///    parent container collects the result;
/// 3. **restart**: every member in turn restarts from a journal snapshot plus a
///    tail, with instances waiting on the tool, on the first and on the second
///    listener, and agrees with its peers. Then all complete, and no listener
///    ran twice;
/// 4. **rollback refusal**: the previous release refuses a member's storage.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn nested_adhoc_end_listeners_survive_a_real_rolling_upgrade() {
    if END_LISTENERS.skipped() {
        return;
    }
    // ---- Phase 1: rolling upgrade.
    let (mut c, mut keys) = END_LISTENERS.roll_while_refused("nested-end");

    // ---- Phase 2: fully upgraded.
    END_LISTENERS.deploy_everywhere(&c);
    let mut jobs = EndListenerJobs::default();
    let mut probes = create_on_every_partition(&c, 1, END_LISTENERS_PROCESS);
    jobs.finish(&mut c, &probes, "after the upgrade");
    // These wait across the restarts: on the second listener, on the first and
    // on the tool. Furthest first, because parking completes all earlier jobs.
    let mut waiting = Vec::new();
    for step in [2, 1, 0] {
        let created = create_on_every_partition(&c, step, END_LISTENERS_PROCESS);
        jobs.park(&c, step, created.len());
        waiting.extend(created);
    }
    assert_visible_everywhere(&mut c, &waiting);
    assert_same_engine_states(&c, "before the restarts");
    c.assert_no_divergence("before the restarts");

    // ---- Phase 3: every member restarts from a snapshot and a journal tail.
    restart_every_member(&mut c, &mut keys, &waiting);
    probes.extend(waiting);
    jobs.finish(&mut c, &probes, "after the restarts");
    assert_same_engine_states(&c, "after the last listeners");
    c.assert_no_divergence("after the last listeners");

    // ---- Phase 4: rollback refusal. The previous release also cannot read a
    // listener job without a declared priority (#4663), and replay would meet one
    // in the journal tail first. A snapshot now leaves none there, so the
    // definition's fence is what refuses.
    force_journal_snapshot(&c, 2);
    END_LISTENERS.assert_rollback_refused(&mut c, &[END_LISTENERS.fence], &mut keys);
}

/// The capability of cluster version 23 (#4237): the generic one-way latch
/// that keeps capability gates open while a member is down.
const ACTIVATION_FEATURE: &str = "capability-activation-latch-v1";
/// The activating entry's field and stamp, as serialized in a Raft log item.
const ACTIVATION_MARK: &str = "\"activate_capabilities\"";
const VERSION_23_STAMP: &str = "\"cluster_version\":23";
/// The record a partition journals when it applies an activating entry.
const ACTIVATED_RECORD: &str = "\"CapabilitiesActivated\"";

/// #4237 (RELEASE.md section 1e2): the capability activation latch
/// (`capability-activation-latch-v1`, cluster version 23) on a real 3-node,
/// RF=3 cluster rolled from the previous release onto HEAD. The generic latch
/// scenario above covers the restarts from a snapshot and the join refusal;
/// this one adds what is specific to version 23:
///
/// 1. **mixed cluster**: with one old member left and an upgraded partition-0
///    leader, no member logs an activating (version-23) entry or journals an
///    activation, and nothing diverges;
/// 2. **fully upgraded**: every partition logs an activating entry on every
///    member and its owner journals `CapabilitiesActivated`;
/// 3. **one member down**: a deployment still replicates its sequence-flow
///    ids. The previous release strips them while a member is unreachable;
/// 4. **snapshot install**: that member falls behind the leaders' purge point
///    and catches up from a streamed snapshot, to the same engine state;
/// 5. **rollback refusal**: the previous release refuses that member's data.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn capability_activation_survives_a_real_rolling_upgrade() {
    if feature() != ACTIVATION_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs an old build \
             lacking {ACTIVATION_FEATURE})",
            feature()
        );
        return;
    }
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("activation");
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
    let mut keys = create_instances(&c, 0, 6);
    assert_visible_everywhere(&mut c, &keys);

    // ---- Step 1: two members upgraded, one old member present.
    let last = NODES - 1;
    for id in 0..last {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        keys.extend(create_instances(&c, id, 2));
        assert_visible_everywhere(&mut c, &keys);
    }
    ensure_partition0_led_by(&mut c, Bin::New);
    deploy_resource(&c, 0, "mixed.bpmn", &straight_through_bpmn("mixed"));
    drive_until_covered(
        &mut c,
        &mut keys,
        "the mixed-cluster workload",
        |d, p, applied| raft_items(d, p).iter().any(|i| i.index <= applied),
    );
    for m in &c.members {
        for p in 0..PARTITIONS {
            for item in raft_items(&m.data, p) {
                assert!(
                    !item.payload.contains(ACTIVATION_MARK)
                        && !item.payload.contains(VERSION_23_STAMP),
                    "node {} partition {p} logged a version-23 entry while an old member is \
                     present: {item:?}",
                    m.id
                );
            }
        }
        assert_eq!(
            journal_count(&m.data, ACTIVATED_RECORD),
            0,
            "node {} journaled an activation while an old member is present",
            m.id
        );
    }
    assert_eq!(c.latch_refusals(), 0, "{}", tail(&c.all_logs()));
    assert_same_engine_states(&c, "mixed cluster");
    c.assert_no_divergence("mixed cluster");

    // ---- Step 2: the last member is upgraded; every partition activates.
    kill_and_await_reelection(&mut c, last);
    c.start(last, Bin::New);
    wait_ready(&c, last);
    drive_until_covered(
        &mut c,
        &mut keys,
        "the post-upgrade workload",
        |d, p, applied| {
            raft_items(d, p)
                .iter()
                .any(|i| i.stamped && i.index <= applied && i.payload.contains(VERSION_23_STAMP))
        },
    );
    for p in 0..PARTITIONS {
        let owner = journal_owner(&c, p);
        wait_for(
            &format!("partition {p}'s owner to journal its activation"),
            Duration::from_secs(60),
            || journal_count(&c.members[owner].data, ACTIVATED_RECORD) > 0,
            &c,
        );
    }
    // The sequence-flow-id gate may activate in a later entry than the first.
    deploy_until_flow_ids(&c, 0, 0, "activated");
    wait_for(
        "every member to log partition 0's sequence-flow-id activation",
        Duration::from_secs(60),
        || {
            c.members.iter().all(|m| {
                raft_items(&m.data, 0)
                    .iter()
                    .any(|i| i.stamped && i.payload.contains(SEQUENCE_FLOW_IDS_GATE))
            })
        },
        &c,
    );
    assert_same_engine_states(&c, "after the activation");
    c.assert_no_divergence("after the activation");

    // Keep no log entry below a snapshot, so a stopped member falls behind the
    // purge point. The rolling restart also replays the activation.
    c.env.push(("NANOBPMN_RAFT_KEEP_LOGS", "0"));
    c.env.push(("NANOBPMN_RAFT_LAGGING_RETAIN", "0"));
    c.env.push(("NANOBPMN_RAFT_COMPACT_TICK_MS", "1000"));
    c.env.push(("NANOBPMN_RAFT_SNAPSHOT_LOGS", "50"));
    c.env.push(("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0"));
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        wait_caught_up(&c, id);
    }
    assert_same_engine_states(&c, "after replaying the activation");

    // ---- Step 3: one member down; the gate stays open.
    kill_and_await_reelection(&mut c, last);
    let held = held_by_stopped(&c, last);
    deploy_resource(
        &c,
        0,
        "member_down.bpmn",
        &straight_through_bpmn("member_down"),
    );
    assert_replicated_flow_ids(&c, 0, "member_down", true);

    // ---- Step 4: the member catches up by installing a snapshot.
    wait_for(
        &format!("every partition leader to purge its log past node {last}'s log end"),
        Duration::from_secs(420),
        || {
            let Some(status) = raft_status(&c, 0) else {
                return false;
            };
            let purged = (0..PARTITIONS as usize).all(|p| {
                usize::try_from(status[p].0)
                    .ok()
                    .and_then(|leader| raft_purged(&c, leader))
                    .is_some_and(|purged| purged[p] > held[p])
            });
            if !purged {
                keys.extend(create_instances(&c, 0, 15));
            }
            purged
        },
        &c,
    );
    c.start(last, Bin::New);
    wait_ready(&c, last);
    wait_caught_up(&c, last);
    let log = strip_ansi(&c.log_of_boot(last, c.last_boot(last)));
    let installs = log.matches(SNAPSHOT_INSTALLED).count();
    assert!(
        installs >= PARTITIONS as usize,
        "node {last}: {installs} snapshot install(s) for {PARTITIONS} partitions behind the \
         purge point\n{}",
        tail(&log)
    );
    keys.extend(create_instances(&c, last, PARTITIONS as usize));
    assert_visible_everywhere(&mut c, &keys);
    assert_same_engine_states(&c, "after the snapshot install");
    c.assert_no_divergence("after the snapshot install");

    // ---- Step 5: the previous release refuses the upgraded data directory.
    c.kill(last);
    c.start(last, Bin::Old);
    await_rollback_refusal(&mut c, last, "post-activation data");
    c.assert_no_divergence("after the rollback attempt");
}

/// The capability of cluster version 20 (#3698, #4063): staged scope-teardown
/// announcements. The propose batcher marks every entry of a batch
/// (`scope_teardown_stages`) once every member advertises it, so the generic
/// latch scenario covers its latch; `scope_teardown_stages_survive_a_real_rolling_upgrade`
/// adds the RELEASE.md §1e2 teardown workload.
const SCOPE_TEARDOWN_FEATURE: &str = "scope-teardown-stages-v1";
/// The teardown probe: an outer sub-process holding
/// [`TEARDOWN_SIBLINGS`] sibling sub-processes, each parked on a job, under
/// an interrupting signal boundary.
const TEARDOWN_PROCESS: &str = "upg_scope_teardown";
/// The signal that tears the probe's outer scope down.
const TEARDOWN_SIGNAL: &str = "upg-scope-teardown";
/// Sibling sub-processes (containers) in the probe's outer scope.
const TEARDOWN_SIBLINGS: usize = 6;
/// The replay fence a partition journals before its first staged scope
/// teardown (`Event::ScopeTeardownStaged`): unknown to the previous release.
const SCOPE_STAGE_FENCE: &str = "ScopeTeardownStaged";
/// Raft tuning of the snapshot-install step: snapshot every few entries, keep
/// a short tail below the snapshot (so every log stays non-empty for the
/// prefix comparison) and nothing extra for a lagging member, so the leader
/// purges past a stopped member and must ship it a snapshot
/// (`raft_config`, `nano-server-raft` `raft/tuning.rs`).
const PURGE_TUNING: [(&str, &str); 4] = [
    ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "20"),
    ("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0"),
    ("NANOBPMN_RAFT_KEEP_LOGS", "5"),
    ("NANOBPMN_RAFT_LAGGING_RETAIN", "0"),
];
/// The log line openraft writes once a follower installed a snapshot it was
/// sent (`core/sm/worker.rs`, info level: the server's default filter keeps
/// openraft at `warn`, so the restarted member runs with [`INSTALL_LOG_FILTER`]).
const SNAPSHOT_INSTALLED: &str = "Done install complete snapshot";
const INSTALL_LOG_FILTER: &str = "info,openraft=info";

/// The teardown probe with DI: `start -> outer -> end`, where `outer` forks
/// into [`TEARDOWN_SIBLINGS`] sub-processes `s{i}` (`start -> service task ->
/// end`) joined again, and an interrupting [`TEARDOWN_SIGNAL`] boundary on
/// `outer` leads to `after`. Its instances park until the signal tears the
/// outer scope down: `outer`, every `s{i}` and every `s{i}_task` terminate,
/// and the instance completes through `after`.
fn scope_teardown_bpmn() -> String {
    let rows = TEARDOWN_SIBLINGS as i64;
    let (ox, oy, ow) = (200i64, 80i64, 760i64);
    let oh = rows * 130 + 60;
    let mid = oy + oh / 2;
    let row_y = |i: i64| oy + 30 + i * 130;
    let mut flows = String::new();
    let mut nested = String::new();
    let mut shapes = String::new();
    let mut edges = String::new();
    let mut fork_out = String::new();
    let mut join_in = String::new();
    for i in 0..rows {
        let y = row_y(i);
        let cy = y + 55;
        fork_out.push_str(&format!("<bpmn:outgoing>fs{i}</bpmn:outgoing>"));
        join_in.push_str(&format!("<bpmn:incoming>fj{i}</bpmn:incoming>"));
        nested.push_str(&format!(
            r#"      <bpmn:subProcess id="s{i}"><bpmn:incoming>fs{i}</bpmn:incoming><bpmn:outgoing>fj{i}</bpmn:outgoing>
        <bpmn:startEvent id="s{i}_start"><bpmn:outgoing>fa{i}</bpmn:outgoing></bpmn:startEvent>
        <bpmn:serviceTask id="s{i}_task"><bpmn:extensionElements><zeebe:taskDefinition type="{TEARDOWN_PROCESS}-work" /></bpmn:extensionElements><bpmn:incoming>fa{i}</bpmn:incoming><bpmn:outgoing>fb{i}</bpmn:outgoing></bpmn:serviceTask>
        <bpmn:endEvent id="s{i}_end"><bpmn:incoming>fb{i}</bpmn:incoming></bpmn:endEvent>
        <bpmn:sequenceFlow id="fa{i}" sourceRef="s{i}_start" targetRef="s{i}_task" />
        <bpmn:sequenceFlow id="fb{i}" sourceRef="s{i}_task" targetRef="s{i}_end" />
      </bpmn:subProcess>
"#
        ));
        flows.push_str(&format!(
            r#"      <bpmn:sequenceFlow id="fs{i}" sourceRef="fork" targetRef="s{i}" />
      <bpmn:sequenceFlow id="fj{i}" sourceRef="s{i}" targetRef="join" />
"#
        ));
        shapes.push_str(&format!(
            r#"      <bpmndi:BPMNShape id="s{i}_di" bpmnElement="s{i}" isExpanded="true"><dc:Bounds x="380" y="{y}" width="400" height="110" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="s{i}_start_di" bpmnElement="s{i}_start"><dc:Bounds x="400" y="{}" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="s{i}_task_di" bpmnElement="s{i}_task"><dc:Bounds x="470" y="{}" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="s{i}_end_di" bpmnElement="s{i}_end"><dc:Bounds x="620" y="{}" width="36" height="36" /></bpmndi:BPMNShape>
"#,
            cy - 18,
            cy - 40,
            cy - 18
        ));
        edges.push_str(&format!(
            r#"      <bpmndi:BPMNEdge id="fs{i}_di" bpmnElement="fs{i}"><di:waypoint x="315" y="{}" /><di:waypoint x="315" y="{cy}" /><di:waypoint x="380" y="{cy}" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="fj{i}_di" bpmnElement="fj{i}"><di:waypoint x="780" y="{cy}" /><di:waypoint x="845" y="{cy}" /><di:waypoint x="845" y="{}" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="fa{i}_di" bpmnElement="fa{i}"><di:waypoint x="436" y="{cy}" /><di:waypoint x="470" y="{cy}" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="fb{i}_di" bpmnElement="fb{i}"><di:waypoint x="570" y="{cy}" /><di:waypoint x="620" y="{cy}" /></bpmndi:BPMNEdge>
"#,
            if cy < mid { mid - 25 } else { mid + 25 },
            if cy < mid { mid - 25 } else { mid + 25 },
        ));
    }
    let bottom = oy + oh;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{TEARDOWN_PROCESS}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:signal id="teardown_signal" name="{TEARDOWN_SIGNAL}" />
  <bpmn:process id="{TEARDOWN_PROCESS}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f_in</bpmn:outgoing></bpmn:startEvent>
    <bpmn:subProcess id="outer"><bpmn:incoming>f_in</bpmn:incoming><bpmn:outgoing>f_out</bpmn:outgoing>
      <bpmn:startEvent id="outer_start"><bpmn:outgoing>f_os</bpmn:outgoing></bpmn:startEvent>
      <bpmn:parallelGateway id="fork"><bpmn:incoming>f_os</bpmn:incoming>{fork_out}</bpmn:parallelGateway>
{nested}      <bpmn:parallelGateway id="join">{join_in}<bpmn:outgoing>f_oe</bpmn:outgoing></bpmn:parallelGateway>
      <bpmn:endEvent id="outer_end"><bpmn:incoming>f_oe</bpmn:incoming></bpmn:endEvent>
      <bpmn:sequenceFlow id="f_os" sourceRef="outer_start" targetRef="fork" />
{flows}      <bpmn:sequenceFlow id="f_oe" sourceRef="join" targetRef="outer_end" />
    </bpmn:subProcess>
    <bpmn:boundaryEvent id="sig" attachedToRef="outer"><bpmn:outgoing>f_sig</bpmn:outgoing><bpmn:signalEventDefinition id="sig_def" signalRef="teardown_signal" /></bpmn:boundaryEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>f_out</bpmn:incoming></bpmn:endEvent>
    <bpmn:endEvent id="after"><bpmn:incoming>f_sig</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f_in" sourceRef="start" targetRef="outer" />
    <bpmn:sequenceFlow id="f_out" sourceRef="outer" targetRef="end" />
    <bpmn:sequenceFlow id="f_sig" sourceRef="sig" targetRef="after" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{TEARDOWN_PROCESS}">
    <bpmndi:BPMNPlane id="pl-{TEARDOWN_PROCESS}" bpmnElement="{TEARDOWN_PROCESS}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="120" y="{s18}" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="outer_di" bpmnElement="outer" isExpanded="true"><dc:Bounds x="{ox}" y="{oy}" width="{ow}" height="{oh}" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="outer_start_di" bpmnElement="outer_start"><dc:Bounds x="220" y="{s18}" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="fork_di" bpmnElement="fork"><dc:Bounds x="290" y="{s25}" width="50" height="50" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="join_di" bpmnElement="join"><dc:Bounds x="820" y="{s25}" width="50" height="50" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="outer_end_di" bpmnElement="outer_end"><dc:Bounds x="900" y="{s18}" width="36" height="36" /></bpmndi:BPMNShape>
{shapes}      <bpmndi:BPMNShape id="sig_di" bpmnElement="sig"><dc:Bounds x="560" y="{b18}" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="1020" y="{s18}" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="after_di" bpmnElement="after"><dc:Bounds x="560" y="{a}" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f_in_di" bpmnElement="f_in"><di:waypoint x="156" y="{mid}" /><di:waypoint x="{ox}" y="{mid}" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_out_di" bpmnElement="f_out"><di:waypoint x="{oe}" y="{mid}" /><di:waypoint x="1020" y="{mid}" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_os_di" bpmnElement="f_os"><di:waypoint x="256" y="{mid}" /><di:waypoint x="290" y="{mid}" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_oe_di" bpmnElement="f_oe"><di:waypoint x="870" y="{mid}" /><di:waypoint x="900" y="{mid}" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_sig_di" bpmnElement="f_sig"><di:waypoint x="578" y="{b18b}" /><di:waypoint x="578" y="{a}" /></bpmndi:BPMNEdge>
{edges}    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#,
        s18 = mid - 18,
        s25 = mid - 25,
        b18 = bottom - 18,
        b18b = bottom + 18,
        a = bottom + 60,
        oe = ox + ow,
    )
}

/// The element ids a probe instance's teardown terminates: the outer scope,
/// every sibling sub-process and every parked task.
fn teardown_elements() -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::from(["outer".to_string()]);
    for i in 0..TEARDOWN_SIBLINGS {
        out.insert(format!("s{i}"));
        out.insert(format!("s{i}_task"));
    }
    out
}

/// Every member answers every instance in `keys` in `state` through the
/// running members in `via` (with the same old-non-owner exception as
/// [`assert_visible_everywhere`]). Stopped members are not asked.
fn assert_state_on(c: &mut Cluster, via: &[usize], keys: &[String], state: &str) {
    for &id in via {
        assert!(
            c.running(id),
            "node {id} exited unexpectedly\n{}",
            tail(&c.all_logs())
        );
        let old = c.members[id].child.as_ref().map(|x| x.1) == Some(Bin::Old);
        for key in keys {
            let path = format!("/v2/process-instances/{key}");
            let partition = key.parse::<u64>().map(nanobpmn_engine_core::partition_of);
            wait_for(
                &format!("instance {key} {state} on node {id}"),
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
                    matches!(request(c.port(id), "GET", &path, None), Some((200, body))
                        if serde_json::from_str::<serde_json::Value>(&body)
                            .is_ok_and(|v| v["state"] == state))
                },
                c,
            );
        }
    }
}

/// Per probe instance (by key), the element ids a member's journal records
/// as `(TERMINATING, TERMINATED)`: every file under its data dir outside the
/// Raft log (live and archived journal segments), each event read by its
/// externally tagged name. Sets, so a record held twice (a segment and its
/// archive) counts once.
type Terminations = std::collections::BTreeMap<
    u64,
    (
        std::collections::BTreeSet<String>,
        std::collections::BTreeSet<String>,
    ),
>;

fn journaled_terminations(data: &Path, probes: &std::collections::BTreeSet<u64>) -> Terminations {
    let mut out = Terminations::new();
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
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            let text = String::from_utf8_lossy(&bytes);
            for (tag, terminated) in [
                ("{\"ElementTerminating\":", false),
                ("{\"ElementTerminated\":", true),
            ] {
                for (at, _) in text.match_indices(tag) {
                    let Some(Ok(v)) = serde_json::Deserializer::from_str(&text[at..])
                        .into_iter::<serde_json::Value>()
                        .next()
                    else {
                        continue;
                    };
                    let e = v.as_object().and_then(|o| o.values().next());
                    let (Some(instance), Some(element)) = (
                        e.and_then(|e| e["instance_key"].as_u64()),
                        e.and_then(|e| e["element_id"].as_str()),
                    ) else {
                        continue;
                    };
                    if !probes.contains(&instance) {
                        continue;
                    }
                    let slot = out.entry(instance).or_default();
                    if terminated {
                        slot.1.insert(element.to_string());
                    } else {
                        slot.0.insert(element.to_string());
                    }
                }
            }
        }
    }
    out
}

/// Every probe's teardown is journaled completely and identically: each
/// member that journals a probe records exactly [`teardown_elements`] as
/// TERMINATING and as TERMINATED, every probe is journaled by at least one
/// member, and all members that journal it agree. Returns the per-member
/// view, for a later replay comparison.
fn assert_teardowns_journaled(c: &Cluster, probes: &[String], phase: &str) -> Vec<Terminations> {
    let keys: std::collections::BTreeSet<u64> = probes.iter().map(|k| k.parse().unwrap()).collect();
    let want = teardown_elements();
    let views: Vec<Terminations> = c
        .members
        .iter()
        .map(|m| journaled_terminations(&m.data, &keys))
        .collect();
    for key in &keys {
        let holders: Vec<(usize, &(_, _))> = views
            .iter()
            .enumerate()
            .filter_map(|(id, v)| v.get(key).map(|t| (id, t)))
            .collect();
        assert!(
            !holders.is_empty(),
            "{phase}: no member journaled the teardown of probe {key}"
        );
        for (id, (terminating, terminated)) in &holders {
            assert_eq!(
                terminating, &want,
                "{phase}: node {id} journaled the wrong TERMINATING set for probe {key}"
            );
            assert_eq!(
                terminated, &want,
                "{phase}: node {id} journaled the wrong TERMINATED set for probe {key}"
            );
        }
    }
    views
}

/// One teardown round through the running members `via`: probes on every
/// partition, parked ACTIVE, then torn down by one broadcast of
/// [`TEARDOWN_SIGNAL`] and COMPLETED through every running member, with
/// their teardowns journaled. Returns the probes.
fn teardown_round(c: &mut Cluster, via: &[usize], phase: &str) -> Vec<String> {
    let probes = create_on_every_partition(c, via[0], TEARDOWN_PROCESS);
    // Only a partition's owner journals and serves its instances, so probes of
    // a stopped owner cannot be read until it is back.
    let readable: Vec<String> = probes
        .iter()
        .filter(|k| {
            let partition = nanobpmn_engine_core::partition_of(k.parse::<u64>().unwrap());
            c.running(partition as usize % NODES)
        })
        .cloned()
        .collect();
    assert_state_on(c, via, &readable, "ACTIVE");
    let body = format!(r#"{{"signalName":"{TEARDOWN_SIGNAL}"}}"#);
    let mut last = None;
    wait_for(
        &format!("{phase}: a broadcast of {TEARDOWN_SIGNAL}"),
        Duration::from_secs(90),
        || {
            last = post(c, via[0], "/v2/signals/broadcast", &body);
            matches!(last, Some((200, _)))
        },
        c,
    );
    assert_state_on(c, via, &readable, "COMPLETED");
    assert_teardowns_journaled(c, &readable, phase);
    probes
}

/// Creates `demo` instances through the running members `up` until each has
/// purged, on every partition, past the last entry the stopped member `lagging`
/// holds, so `lagging` can only catch up by snapshot install. Returns those
/// last entries' indices.
fn drive_until_purged_past(
    c: &Cluster,
    up: &[usize],
    lagging: usize,
    keys: &mut Vec<String>,
) -> Vec<i128> {
    let held = held_by_stopped(c, lagging);
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut via = 0;
    loop {
        let purged: Option<Vec<Vec<i128>>> =
            up.iter().map(|&j| raft_field(c, j, "purged")).collect();
        if purged
            .as_ref()
            .is_some_and(|all| all_purged_past(all, &held))
        {
            eprintln!("[upgrade] purge points {purged:?} past node {lagging}'s log end {held:?}");
            return held;
        }
        assert!(
            Instant::now() < deadline,
            "the running members never purged past node {lagging}'s log end {held:?} \
             (purged {purged:?})\n{}",
            tail(&c.all_logs())
        );
        keys.extend(create_on_every_partition(c, up[via], "demo"));
        via = (via + 1) % up.len();
    }
}

/// Quiesce until every member in `up` holds a snapshot covering its applied
/// tip on every partition. Snapshot builds run asynchronously and a trigger
/// that lands during a build is skipped, so `SNAPSHOT_LOGS=1` alone can leave
/// the last entries outside any snapshot; a peer would then ship a snapshot
/// plus trailing entries. With writes paused, an uncovered tip that stays
/// uncovered after the in-flight build settles gets one fresh entry, whose
/// trigger now finds no build running.
fn await_tip_snapshots(c: &Cluster, up: &[usize], keys: &mut Vec<String>) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let settle = Instant::now() + Duration::from_secs(3);
        while Instant::now() < settle {
            let covered = up.iter().all(|&j| {
                let (Some(applied), Some(snap), Some(tip)) = (
                    raft_field(c, j, "applied"),
                    raft_field(c, j, "snapshot"),
                    raft_field(c, j, "last_log"),
                ) else {
                    return false;
                };
                (0..PARTITIONS as usize).all(|p| applied[p] == tip[p] && snap[p] >= applied[p])
            });
            if covered {
                return;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        assert!(
            Instant::now() < deadline,
            "members {up:?} never held a snapshot covering their applied tip\n{}",
            tail(&c.all_logs())
        );
        keys.extend(create_on_every_partition(c, up[0], "demo"));
    }
}

/// One field of every partition's line in member `id`'s `/debug/raft`
/// (`applied`, `snapshot`, `purged`, ...; -1 when none). `None` while the
/// member does not answer.
fn raft_field(c: &Cluster, id: usize, key: &str) -> Option<Vec<i128>> {
    let fields = raft_fields(c, id, [key])?;
    Some(fields.into_iter().map(|[v]| v).collect())
}

/// [`raft_field`] for several fields, all read from the same answer.
fn raft_fields<const N: usize>(c: &Cluster, id: usize, keys: [&str; N]) -> Option<Vec<[i128; N]>> {
    let (code, body) = request(c.port(id), "GET", "/debug/raft", None)?;
    if code != 200 {
        return None;
    }
    let mut out = vec![[-1i128; N]; PARTITIONS as usize];
    for line in body.lines() {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
                .and_then(|v| v.parse::<i128>().ok())
        };
        if let Some(p) = field("partition")
            && let Some(slot) = usize::try_from(p).ok().and_then(|p| out.get_mut(p))
        {
            *slot = keys.map(|k| field(k).unwrap_or(-1));
        }
    }
    Some(out)
}

/// The last-log indices of the snapshots a boot log reports installed
/// ([`SNAPSHOT_INSTALLED`], `meta: {last_log:T1-N0.42, …}`; openraft 0.9 writes
/// `T1-N0-42`).
fn installed_snapshot_indices(log: &str) -> Vec<u64> {
    strip_ansi(log)
        .lines()
        .filter(|l| l.contains(SNAPSHOT_INSTALLED))
        .filter_map(|l| {
            let after = l.split_once("last_log:")?.1;
            let id = after
                .split(|c: char| c == ',' || c.is_whitespace())
                .next()?;
            id.rsplit(['-', '.']).next()?.parse().ok()
        })
        .collect()
}

#[test]
fn installed_snapshot_indices_parse_openraft_install_lines() {
    // openraft 0.9 writes `T3-N1-42`, openraft 0.10 `T10-N0.95` and no snapshot id.
    let log = "2026-12-23T01:00:00Z  INFO openraft::core::sm::worker: Done install complete \
               snapshot, meta: {snapshot_id: 3-17-1, last_log:T3-N1-42, last_membership: x}\n\
               INFO other line last_log:T1-N1-7\n\
               INFO other line last_log:T1-N1.8\n\
               INFO Done install complete snapshot, meta: {last_log:T10-N0.95, \
               last_membership: {log_id:T0-N0.0, {voters:[], learners:[]}}}\n";
    assert_eq!(installed_snapshot_indices(log), vec![42, 95]);
    assert!(installed_snapshot_indices("Done install complete snapshot, meta: {}").is_empty());
}

#[test]
fn scope_teardown_probe_parses_with_di_for_every_element() {
    let xml = scope_teardown_bpmn();
    let defs = nanobpmn_engine_core::bpmn::parse_bpmn(&xml).expect("the teardown probe parses");
    assert_eq!(defs.len(), 1);
    for id in teardown_elements()
        .into_iter()
        .chain(["start", "end", "after", "sig", "fork", "join"].map(String::from))
    {
        assert!(
            xml.contains(&format!("bpmnElement=\"{id}\"")),
            "{id} has no DI shape"
        );
    }
}

/// #4063: the RELEASE.md §1e2 mixed-version check for cluster version 20
/// (`scope-teardown-stages-v1`, #3698) against the REAL previous release.
/// The workload is [`scope_teardown_bpmn`]: an interrupting signal recipient
/// whose same-instance scope holds many sibling containers.
///
/// 1. **mixed cluster** — during the rolling upgrade (one member on the old
///    release, then two), teardown rounds commit and journal the same
///    TERMINATING/TERMINATED records on every member that journals them, no
///    Raft entry carries `scope_teardown_stages` (nor its cluster version),
///    no journal carries the [`SCOPE_STAGE_FENCE`], and no replica diverges;
/// 2. **fully upgraded** — every member holds marked entries (stamped with
///    cluster version 20 or later) on every partition, a teardown round runs
///    under them, and the marks obey the ordering contract
///    ([`assert_latch_ordering`]);
/// 3. **restart and replay** — every member in turn is restarted from a
///    forced journal snapshot plus a journal tail and replays to the same
///    state: its log matches its peers', every probe answers COMPLETED and
///    the teardowns journaled after the checkpoint are unchanged;
/// 4. **snapshot install** — a member is stopped, the others run teardowns
///    and purge their Raft logs past its last log entry, and on restart
///    it catches up by installing snapshots (its boot log reports them, past
///    its last log entry), then serves the same state;
/// 5. **rollback refusal** — the old binary started on that member's
///    upgraded data directory refuses it with an explicit upgraded-data
///    error ([`classify_rollback`]); the member then rejoins on HEAD.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn scope_teardown_stages_survive_a_real_rolling_upgrade() {
    if feature() != SCOPE_TEARDOWN_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={SCOPE_TEARDOWN_FEATURE})",
            feature()
        );
        return;
    }
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("scope-teardown");
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    deploy_resource(&c, 0, "scope-teardown.bpmn", &scope_teardown_bpmn());
    let all: Vec<usize> = (0..NODES).collect();
    let mut probes = teardown_round(&mut c, &all, "all-old cluster");
    let mut keys = create_instances(&c, 0, 3);
    assert_visible_everywhere(&mut c, &keys);

    // ---- Step 1: rolling upgrade. While an old member remains, nothing is
    // marked or fenced, and every round journals the same teardown.
    let unmarked = |c: &Cluster, phase: &str| {
        for m in &c.members {
            assert!(
                !journal_mentions(&m.data, SCOPE_STAGE_FENCE),
                "{phase}: node {} journaled {SCOPE_STAGE_FENCE} while an old member is present",
                m.id
            );
            for p in 0..PARTITIONS {
                if let Some(bad) = raft_items(&m.data, p).iter().find(|i| i.stamped) {
                    panic!(
                        "{phase}: node {}: partition {p} carries a scope_teardown_stages entry \
                         while an old member is present: {bad:?}",
                        m.id
                    );
                }
            }
        }
    };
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
        let old_left =
            (0..NODES).any(|j| c.members[j].child.as_ref().map(|x| x.1) == Some(Bin::Old));
        if old_left {
            let phase = format!("mixed cluster after upgrading node {id}");
            probes.extend(teardown_round(&mut c, &all, &phase));
            unmarked(&c, &phase);
        }
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }

    // ---- Step 2: fully upgraded. Every member holds marked entries on
    // every partition, and teardowns run under them.
    drive_until_covered(&mut c, &mut keys, "the marked workload", |d, p, applied| {
        raft_items(d, p)
            .iter()
            .any(|i| i.stamped && i.index <= applied)
    });
    probes.extend(teardown_round(&mut c, &all, "fully upgraded"));
    for m in &c.members {
        for p in 0..PARTITIONS {
            for item in raft_items(&m.data, p).iter().filter(|i| i.stamped) {
                let v: serde_json::Value = serde_json::from_str(&item.payload).unwrap();
                assert!(
                    v["cluster_version"].as_u64().is_some_and(|cv| cv >= 20),
                    "node {}: partition {p}: a scope_teardown_stages entry without cluster \
                     version 20: {item:?}",
                    m.id
                );
            }
        }
    }
    c.assert_no_divergence("after the upgrade");
    assert_latch_ordering(&c, &barrier);

    // ---- Step 3: compaction + restart of every member; each replays to
    // the same state.
    for id in 0..NODES {
        let checkpoint = force_journal_snapshot(&c, id);
        let applied_at_checkpoint = raft_status(&c, id).expect("node answers /debug/raft");
        grow_tail_past_checkpoint(&c, id, &checkpoint, &applied_at_checkpoint, &mut keys);
        // The forced snapshot compacted earlier rounds out of the journal, and
        // only a partition's owner journals its events, so the replayed
        // teardowns are the ones run after the checkpoint.
        let tail_probes = teardown_round(&mut c, &all, &format!("node {id}'s journal tail"));
        let journaled = assert_teardowns_journaled(&c, &tail_probes, "before the restart");
        probes.extend(tail_probes.iter().cloned());
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        assert_recovered_from_checkpoint(&c, id, &checkpoint);
        keys.extend(create_instances(&c, (id + 1) % NODES, PARTITIONS as usize));
        assert_restarted_matches_prefix(&c, id, Some(&mut keys));
        assert_state_on(&mut c, &[id], &probes, "COMPLETED");
        assert_visible_everywhere(&mut c, &keys);
        assert_eq!(
            assert_teardowns_journaled(&c, &tail_probes, &format!("after restarting node {id}")),
            journaled,
            "node {id}'s restart changed a journaled teardown"
        );
        c.assert_no_divergence(&format!("after restarting node {id}"));
    }

    // ---- Step 4: snapshot install on a member behind the purge point. Every
    // member first restarts with a log that purges eagerly.
    c.env.extend(PURGE_TUNING);
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        keys.extend(create_on_every_partition(&c, (id + 1) % NODES, "demo"));
        assert_restarted_matches_prefix(&c, id, Some(&mut keys));
    }
    let lagging = 2;
    let up = [0, 1];
    kill_and_await_reelection(&mut c, lagging);
    let mut missed = teardown_round(&mut c, &up, "while a member is down");
    let held = drive_until_purged_past(&c, &up, lagging, &mut keys);
    missed.extend(teardown_round(&mut c, &up, "after the purge"));
    c.env.push(("RUST_LOG", INSTALL_LOG_FILTER));
    c.start(lagging, Bin::New);
    c.env.retain(|(k, _)| *k != "RUST_LOG");
    wait_ready(&c, lagging);
    // Caught up before its log is read. Its Raft log is not compared here: an
    // install purges the whole log through the snapshot, so when the snapshot
    // already covers the new traffic the member holds no entry to compare. The
    // engine state below is compared instead, and the logs again in step 5.
    keys.extend(create_on_every_partition(&c, lagging, "demo"));
    wait_caught_up(&c, lagging);
    let installed = installed_snapshot_indices(&c.log_of_boot(lagging, c.last_boot(lagging)));
    let floor = held.iter().copied().min().unwrap_or(-1);
    assert!(
        installed.len() >= PARTITIONS as usize && installed.iter().all(|&i| i128::from(i) > floor),
        "node {lagging} did not catch up by snapshot install past its log end {held:?}: \
         installed {installed:?}\n{}",
        tail(&c.log_of_boot(lagging, c.last_boot(lagging)))
    );
    let snapshot = raft_field(&c, lagging, "snapshot").expect("node answers /debug/raft");
    for p in 0..PARTITIONS as usize {
        assert!(
            snapshot[p] > held[p],
            "partition {p}: node {lagging}'s snapshot {} is not past its log end {} \
             (a log catch-up, not an install)",
            snapshot[p],
            held[p]
        );
    }
    probes.extend(missed);
    assert_state_on(&mut c, &all, &probes, "COMPLETED");
    assert_visible_everywhere(&mut c, &keys);
    c.assert_no_divergence("after the snapshot install");

    // ---- Step 5: the old binary refuses the upgraded data directory. The
    // member first runs on HEAD with the default log retention, so its Raft
    // log holds marked entries on every partition.
    kill_and_await_reelection(&mut c, lagging);
    c.env
        .retain(|(k, _)| !PURGE_TUNING.iter().any(|(t, _)| t == k));
    c.start(lagging, Bin::New);
    wait_ready(&c, lagging);
    keys.extend(create_on_every_partition(&c, lagging, "demo"));
    assert_restarted_matches_prefix(&c, lagging, Some(&mut keys));
    let data = c.members[lagging].data.clone();
    drive_until_covered(
        &mut c,
        &mut keys,
        "marked entries on the member to roll back",
        |d, p, applied| {
            d != data.as_path()
                || raft_items(d, p)
                    .iter()
                    .any(|i| i.stamped && i.index <= applied)
        },
    );
    c.kill(lagging);
    c.start(lagging, Bin::Old);
    await_rollback_refusal(&mut c, lagging, "the upgraded data directory");
    c.start(lagging, Bin::New);
    wait_ready(&c, lagging);
    wait_all_partitions_led(&c);
    keys.extend(create_on_every_partition(&c, lagging, "demo"));
    assert_restarted_matches_prefix(&c, lagging, Some(&mut keys));
    assert_state_on(&mut c, &all, &probes, "COMPLETED");
    assert_visible_everywhere(&mut c, &keys);
    c.assert_no_divergence("after the rollback attempt");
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
/// partition ([`cover_every_partition`]), so every partition's fan-out delivers
/// recipient output.
fn small_waiters_on_every_partition(c: &Cluster, via: usize) -> Vec<String> {
    let create = || create_signal_waiter(c, via, 1);
    cover_every_partition(c, via, "signal waiters", create, String::new)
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

/// `summary` (`{"Active": 5, "Completed": 2} jobs={..}`) without its counts of
/// finished instances. Each member evicts those from hot state on its own,
/// best effort and outside the Raft log, so agreeing members can hold different
/// numbers of them. An instance that finished on one member only still shows
/// up, as a different `Active` count.
fn without_finished_instances(summary: &str) -> String {
    let Some((instances, jobs)) = summary.split_once('}') else {
        return summary.to_string();
    };
    let kept: Vec<&str> = instances
        .trim_start_matches('{')
        .split(", ")
        .filter(|e| !e.starts_with("\"Completed\"") && !e.starts_with("\"Terminated\""))
        .collect();
    format!("{{{}}}{jobs}", kept.join(", "))
}

#[test]
fn engine_state_summary_ignores_only_finished_instances() {
    let evicted = r#"{"Active": 5} jobs={"Created": 5}"#;
    let resident = r#"{"Active": 5, "Completed": 2, "Terminated": 1} jobs={"Created": 5}"#;
    assert_eq!(without_finished_instances(resident), evicted);
    assert_eq!(without_finished_instances(evicted), evicted);
    let stuck = r#"{"Active": 6} jobs={"Created": 5}"#;
    assert_ne!(without_finished_instances(stuck), evicted);
    let jobs = r#"{"Completed": 1} jobs={"Completed": 3}"#;
    assert_eq!(
        without_finished_instances(jobs),
        r#"{} jobs={"Completed": 3}"#
    );
}

/// Per partition, the instance and job state counts member `id` holds in its
/// engine (`/debug/instances`, the `instances={..} jobs={..}` part),
/// cold-spilled instances included.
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
                *slot = format!("instances={}", without_finished_instances(summary));
            }
        }
    }
    Some(out)
}

/// Whether every member answered, for every partition, with the same states.
fn engine_states_agree(members: &[Option<Vec<String>>]) -> bool {
    members.windows(2).all(|w| w[0] == w[1])
        && members
            .first()
            .is_some_and(|m| m.as_ref().is_some_and(|s| s.iter().all(|p| !p.is_empty())))
}

/// #4560: each member sheds dormant instances to disk on its own memory
/// pressure. One that did still compares equal to peers that did not; one that
/// holds fewer instances does not.
#[test]
#[cfg_attr(
    target_env = "msvc",
    ignore = "memory::resident_bytes() is None on MSVC, so memory pressure never triggers a cold spill"
)]
fn a_cold_spilled_member_holds_the_same_engine_states_as_its_peers() {
    let mut c = Cluster::new("cold-spilled-member");
    let spilling = NODES - 1;
    for id in 0..NODES {
        c.env = if id == spilling {
            // Any process is above 1 MiB: this member sheds every dormant
            // instance on its next tick.
            vec![
                ("NANOBPMN_COLD_SPILL", "1"),
                ("NANOBPMN_COLD_SPILL_MB", "1"),
            ]
        } else {
            vec![("NANOBPMN_COLD_SPILL", "0")]
        };
        c.start(id, Bin::New);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    create_on_every_partition(&c, 0, "demo");
    wait_for(
        "the memory-pressed member to shed its dormant instances",
        Duration::from_secs(60),
        || {
            c.log_of_boot(spilling, c.last_boot(spilling))
                .contains("cold spill: shed")
        },
        &c,
    );
    assert_same_engine_states(&c, "one member cold-spilled");

    let mut states: Vec<_> = (0..NODES).map(|id| engine_states(&c, id)).collect();
    assert!(engine_states_agree(&states), "{states:?}");
    let lacking = states[spilling].as_mut().unwrap();
    assert!(lacking[0].contains("\"Active\""), "{lacking:?}");
    lacking[0] = "instances={} jobs={}".into();
    assert!(!engine_states_agree(&states), "{states:?}");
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
        if engine_states_agree(&last) {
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

/// One member's view of one partition: `[leader, term, applied]`.
type LeaderView = [i128; 3];

/// Every member's [`LeaderView`] of every partition, `[member][partition]`.
/// `None` while any member does not answer.
fn leader_views(c: &Cluster) -> Option<Vec<Vec<LeaderView>>> {
    (0..NODES)
        .map(|id| raft_fields(c, id, ["leader", "term", "applied"]))
        .collect()
}

/// The applied index a restarted member has to reach on one partition, bound
/// to the leadership it was read under.
#[derive(Default)]
struct CatchUpTarget(Option<LeaderView>);

impl CatchUpTarget {
    /// The index to reach, or `None` unless every member names the same leader
    /// at the same term. A member that led before it was killed resumes with
    /// its old vote and names itself, so neither its own view nor its answer as
    /// that leader is enough (#4564). The index is read once per leadership and
    /// again when the leader or the term changes.
    fn agreed(&mut self, views: &[LeaderView]) -> Option<i128> {
        let &[leader, term, _] = views.first()?;
        if term < 0 || views.iter().any(|v| v[..2] != [leader, term]) {
            return None;
        }
        let current = *views.get(usize::try_from(leader).ok()?)?;
        let read = self.0.filter(|t| t[..2] == current[..2]);
        Some(self.0.insert(read.unwrap_or(current))[2])
    }
}

/// A target needs one leadership named by all, is kept while that leadership
/// lasts, and is read again under the next one.
#[test]
fn catch_up_target_follows_the_agreed_leadership() {
    let mut target = CatchUpTarget::default();
    // Node 2 still names itself at its old term.
    assert_eq!(target.agreed(&[[0, 8, 100], [0, 8, 90], [2, 7, 10]]), None);
    // The same leader at two terms, and no leader or term known.
    assert_eq!(target.agreed(&[[2, 8, 100], [2, 8, 90], [2, 7, 10]]), None);
    assert_eq!(target.agreed(&[[-1, 8, 100]; 3]), None);
    assert_eq!(target.agreed(&[[0, -1, 100]; 3]), None);
    // Agreed: the leader's index, kept while it moves on.
    assert_eq!(
        target.agreed(&[[0, 8, 100], [0, 8, 90], [0, 8, 10]]),
        Some(100)
    );
    assert_eq!(
        target.agreed(&[[0, 8, 120], [0, 8, 90], [0, 8, 10]]),
        Some(100)
    );
    // A new term, then a new leader.
    assert_eq!(
        target.agreed(&[[0, 9, 130], [0, 9, 90], [0, 9, 10]]),
        Some(130)
    );
    assert_eq!(
        target.agreed(&[[1, 10, 130], [1, 10, 140], [1, 10, 10]]),
        Some(140)
    );
}

/// Waits until member `id` has applied, on every partition, at least what
/// the partition's agreed leader had applied ([`CatchUpTarget`]).
fn wait_caught_up(c: &Cluster, id: usize) {
    wait_all_partitions_led(c);
    let mut targets: Vec<CatchUpTarget> = (0..PARTITIONS).map(|_| <_>::default()).collect();
    wait_for(
        &format!("node {id} to catch up with every partition leader"),
        Duration::from_secs(180),
        || {
            let Some(all) = leader_views(c) else {
                return false;
            };
            targets.iter_mut().enumerate().all(|(p, target)| {
                let views: Vec<LeaderView> = all.iter().map(|m| m[p]).collect();
                target
                    .agreed(&views)
                    .is_some_and(|want| views[id][2] >= want)
            })
        },
        c,
    );
}

/// #4564: a restarted member that led before it was killed first reports itself
/// as leader, at its old term. That view must not count as caught up: the wait
/// lasts until the member applied what the current leader had.
#[test]
fn catching_up_ignores_a_restarted_members_stale_self_leadership() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let c = Cluster::new("stale-leader");
    let view = |node: usize, leader: u64, term: u64, applied: u64| -> String {
        (0..PARTITIONS)
            .map(|p| {
                format!("partition={p} node={node} term={term} leader={leader} applied={applied}\n")
            })
            .collect()
    };
    for peer in [0, 1] {
        stub_ingress(&c, peer, move |_| view(peer, 0, 8, 100));
    }
    let served = Arc::new(AtomicU64::new(0));
    let last_applied = Arc::clone(&served);
    let mut polls = 0;
    stub_ingress(&c, 2, move |_| {
        polls += 1;
        let (leader, term, applied) = match polls {
            1..=4 => (2, 7, 10),
            5..=6 => (0, 8, 10),
            _ => (0, 8, 100),
        };
        last_applied.store(applied, Ordering::SeqCst);
        view(2, leader, term, applied)
    });
    wait_caught_up(&c, 2);
    assert_eq!(
        served.load(Ordering::SeqCst),
        100,
        "node 2 counted as caught up before it applied the leader's index"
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
///    compacted past its last log entry, and on restart it catches up by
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
    // An ordinary election can move the oversized waiter's partition to the
    // old member during the broadcast (#4232); then the attempt did not
    // exercise the upgraded leader's gate. Repeat it with fresh waiters, a
    // bounded number of times, keeping every product assertion per attempt.
    const MAX_ATTEMPTS: usize = 4;
    const MAX_RESTARTS: usize = 5;
    let mut exercised = false;
    for attempt in 1..=MAX_ATTEMPTS {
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
        let mut leader = led_by_upgraded(&c);
        let mut restarts = 0;
        while leader.is_some_and(|l| l >= old_member) && restarts < MAX_RESTARTS {
            restart_old(&mut c);
            restarts += 1;
            leader = led_by_upgraded(&c);
        }
        assert!(
            leader.is_some_and(|l| l < old_member),
            "partition {mixed_partition} (the oversized waiter's) is led by node {leader:?}, not \
             an upgraded member, after {restarts} restart(s) of old node {old_member}: the mixed \
             broadcast would not exercise the upgraded leader's capability gate"
        );
        broadcast_and_await(&c, 0, &waiters, "with an old member present");
        let leader_after = led_by_upgraded(&c);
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
        if leader_after.is_some_and(|l| l < old_member) {
            exercised = true;
            break;
        }
        eprintln!(
            "[upgrade] attempt {attempt}: partition {mixed_partition} moved to node \
             {leader_after:?} during the mixed broadcast; repeating with fresh waiters"
        );
    }
    assert!(
        exercised,
        "after {MAX_ATTEMPTS} attempts, the oversized waiter's partition always moved to the old \
         member during the mixed broadcast: no attempt was handled by an upgraded leader"
    );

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
                .any(|i| i.stamped && i.index <= applied && i.payload.contains(STAGING_MARK))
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
        assert_restarted_matches_prefix(&c, id, Some(&mut keys));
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
    kill_and_await_reelection(&mut c, behind);
    let held = held_by_stopped(&c, behind);
    // Plain traffic grows every partition's log past the stopped member. (A
    // signal broadcast is best-effort while a partition's owner is down, so it
    // is not part of this step.)
    wait_for(
        &format!("every partition leader to purge its log past node {behind}'s log end"),
        Duration::from_secs(420),
        || {
            let Some(status) = raft_status(&c, 0) else {
                return false;
            };
            let purged = (0..PARTITIONS as usize).all(|p| {
                usize::try_from(status[p].0)
                    .ok()
                    .and_then(|leader| raft_purged(&c, leader))
                    .is_some_and(|purged| purged[p] > held[p])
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
    grant_client(c, via, "loopback", resource_type, resource_id, perms);
}

/// Grants the engine `CLIENT` `owner` `permissions` on
/// `resource_type`/`resource_id`, retrying until the grant commits.
fn grant_client(
    c: &Cluster,
    via: usize,
    owner: &str,
    resource_type: &str,
    resource_id: &str,
    perms: &[&str],
) {
    let body = serde_json::json!({
        "ownerId": owner,
        "ownerType": "CLIENT",
        "resourceType": resource_type,
        "resourceId": resource_id,
        "permissionTypes": perms,
    })
    .to_string();
    wait_for(
        &format!("a {resource_type} grant to {owner} through node {via}"),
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
    assert_restarted_matches_prefix(&c, 2, None);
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

/// Old binary of the #3954 case-2 scenario: a release that ships the engine
/// enforcement setting (#4083) but not caller retention
/// (`authz-caller-retention-v1`, #3519), so its gateways still check file
/// grants for every command. Pinned to v0.29.0 in
/// `.github/workflows/upgrade-harness-nightly.yml`.
const DELEGATION_FEATURE: &str = "engine-authorization-delegation";
/// The capability that lets the gateway leave engine-checked commands to the
/// engine (`nano_falcon_protocol::cluster_join::FEATURE_AUTHZ_CALLER_RETENTION`).
const CALLER_RETENTION: &str = "authz-caller-retention-v1";
/// The callers of the delegation scenario, as static-token names. `a` is
/// granted only in the engine, `b` only in the gateway's file grants, `c`
/// in neither and `d` in both.
const CALLERS: [&str; 4] = ["a", "b", "c", "d"];
/// Every resource type and permission the file grants know, so the harness's
/// header-less loopback caller (deploys, grants, reads, `/debug`) keeps
/// working once file grants are on. `CLUSTER_PEER` is peer-only.
const FILE_RESOURCE_TYPES: [&str; 24] = [
    "PROCESS_DEFINITION",
    "PROCESS_INSTANCE",
    "JOB",
    "USER_TASK",
    "DECISION",
    "MESSAGE",
    "SIGNAL",
    "DEPLOYMENT",
    "RESOURCE",
    "INCIDENT",
    "VARIABLE",
    "ELEMENT_INSTANCE",
    "TENANT",
    "USER",
    "GROUP",
    "ROLE",
    "AUTHORIZATION",
    "DOCUMENT",
    "CLUSTER_VARIABLE",
    "AGENT",
    "BATCH_OPERATION",
    "AUDIT_LOG",
    "SYSTEM",
    "CONSOLE",
];
const FILE_PERMISSIONS: &str = r#"["READ", "CREATE", "UPDATE", "DELETE", "CREATE_PROCESS_INSTANCE", "UPDATE_PROCESS_INSTANCE", "DELETE_PROCESS_INSTANCE", "CANCEL_PROCESS_INSTANCE", "WORK", "CORRELATE", "EVALUATE", "ADMIN"]"#;

/// The bearer token of caller `name`.
fn caller_token(name: &str) -> String {
    format!("upgrade-delegation-caller-{name}-0123456789abcdef")
}

/// Writes the members' security configuration under the cluster root and
/// returns its path: static tokens for [`CALLERS`] before loopback (the
/// loopback provider ignores the `Authorization` header, so it must come
/// last), and file grants for loopback (everything) and for `b` and `d`
/// (creating process instances).
fn write_delegation_config(c: &Cluster) -> PathBuf {
    use sha2::{Digest, Sha256};
    let tokens = c.root.join("tokens.toml");
    let mut list = String::new();
    for name in CALLERS {
        let hash = Sha256::digest(caller_token(name).as_bytes());
        let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
        list.push_str(&format!(
            "[[token]]\nname = \"{name}\"\nhash = \"sha256:{hex}\"\n\n"
        ));
    }
    std::fs::write(&tokens, list).unwrap();
    let mut config = format!(
        "[security]\nproviders = [\"static-tokens\", \"loopback\"]\n\n\
         [security.static-tokens]\nfile = \"{}\"\n\n\
         [security.authorizations]\nenabled = true\n",
        tokens.display()
    );
    for resource in FILE_RESOURCE_TYPES {
        config.push_str(&format!(
            "\n[[security.authorizations.grants]]\nowner-type = \"principal\"\n\
             owner-id = \"loopback\"\nresource-type = \"{resource}\"\n\
             resource-ids = [\"*\"]\npermissions = {FILE_PERMISSIONS}\n"
        ));
    }
    for name in ["b", "d"] {
        config.push_str(&format!(
            "\n[[security.authorizations.grants]]\nowner-type = \"principal\"\n\
             owner-id = \"static:{name}\"\nresource-type = \"PROCESS_INSTANCE\"\n\
             resource-ids = [\"*\"]\npermissions = [\"CREATE_PROCESS_INSTANCE\"]\n"
        ));
    }
    let path = c.root.join("security.toml");
    std::fs::write(&path, config).unwrap();
    path
}

/// One attempt to create a `demo` instance as `caller` through `port`.
fn create_as(port: u16, caller: &str) -> Option<(u16, String)> {
    request_as(
        Duration::from_secs(15),
        port,
        Some(&caller_token(caller)),
        "POST",
        "/v2/process-instances",
        Some(r#"{"processDefinitionId":"demo"}"#),
    )
}

/// Whether an answer is retryable (no answer, overload or a 5xx around a
/// member swap or leader change) rather than a verdict.
fn retryable(answer: &Option<(u16, String)>) -> bool {
    answer.as_ref().is_none_or(|(s, _)| *s >= 500 || *s == 429)
}

/// The definite answer to creating a `demo` instance as `caller` via `via`.
fn verdict_as(c: &Cluster, via: usize, caller: &str) -> (u16, String) {
    let mut answer = None;
    wait_for(
        &format!("a definite answer to caller {caller} via node {via}"),
        Duration::from_secs(90),
        || {
            answer = create_as(c.port(via), caller);
            !retryable(&answer)
        },
        c,
    );
    answer.expect("answered")
}

/// The partition of a created instance.
fn created_partition(body: &str) -> usize {
    let v: serde_json::Value = serde_json::from_str(body).unwrap();
    let key: u64 = v["processInstanceKey"].as_str().unwrap().parse().unwrap();
    nanobpmn_engine_core::partition_of(key) as usize
}

/// Creates as `caller` through every member of `vias` in turn until each
/// admitted at least one and the admitted creates reached every
/// partition leader, asserting each verdict is 200. Beside every create each
/// caller of `refused` is tried through the same member and must be refused
/// with 403, so refused callers travel the same routes.
///
/// Coverage is per leading member, not per partition: placement picks a
/// member, and a member that leads several partitions (after a failover; there
/// is no leadership rebalancing) creates on one of them, so the others can
/// receive no create at all. Every leader runs the same binary and engine
/// check for all partitions it leads. The per-partition counts are logged.
fn assert_admitted_via(c: &Cluster, phase: &str, vias: &[usize], caller: &str, refused: &[&str]) {
    let mut leaders = Vec::new();
    wait_for(
        &format!("{phase}: every partition to have one agreed leader"),
        Duration::from_secs(60),
        || {
            leaders = (0..PARTITIONS)
                .filter_map(|p| partition_leader_seen_by(c, vias, p))
                .collect();
            leaders.len() == PARTITIONS as usize
        },
        c,
    );
    let mut landed = vec![0usize; PARTITIONS as usize];
    let mut per_member = vec![0usize; c.members.len()];
    let mut attempts = 0;
    let deadline = Instant::now() + Duration::from_secs(120);
    let covered = |landed: &[usize]| {
        leaders
            .iter()
            .all(|&l| (0..landed.len()).any(|p| leaders[p] == l && landed[p] > 0))
    };
    while !covered(&landed) || vias.iter().any(|&v| per_member[v] == 0) {
        let via = vias[attempts % vias.len()];
        attempts += 1;
        assert!(
            Instant::now() < deadline,
            "{phase}: creates as {caller} never reached every partition leader \
             (leaders {leaders:?}, per partition {landed:?})\n{}",
            placement_diagnostics(c)
        );
        let (status, body) = verdict_as(c, via, caller);
        assert_eq!(
            status, 200,
            "{phase}: caller {caller} was refused via node {via}\n{body}"
        );
        landed[created_partition(&body)] += 1;
        per_member[via] += 1;
        for other in refused {
            let (status, body) = verdict_as(c, via, other);
            if *other == "b" && status == 200 && old_release_stripped(c, vias, &body) {
                continue;
            }
            assert_eq!(
                status,
                403,
                "{phase}: caller {other} was not refused via node {via}\n{body}\n{}",
                placement_diagnostics(c)
            );
        }
    }
    eprintln!(
        "[upgrade] {phase}: {caller} admitted through members {vias:?} and every partition leader \
         (leaders {leaders:?}, per partition {landed:?}), {refused:?} refused"
    );
}

/// Whether an admitted create of caller `b` (file grant only) landed on a
/// partition an OLD member leads. The old release (v0.29.0) strips the caller
/// from a batch while any member of the group is not linked yet (a member
/// that just restarted), whatever the enforcement policy, so its engine skips
/// the check; HEAD keeps the caller under an in-force policy
/// (`nano-server-raft` `caller_gate.rs`). That window is a defect of the
/// released binary HEAD cannot reach into, so it is reported, not failed; an
/// admission on a partition a HEAD member leads still fails the test.
fn old_release_stripped(c: &Cluster, vias: &[usize], body: &str) -> bool {
    let p = created_partition(body);
    let leader = partition_leader_seen_by(c, vias, p as u64);
    let old = leader.is_some_and(|l| c.members[l].child.as_ref().map(|x| x.1) == Some(Bin::Old));
    if old {
        eprintln!(
            "[upgrade] KNOWN OLD-RELEASE DEFECT: caller b admitted on partition {p}, led by \
             old member {leader:?} (v0.29.0 strips callers while a peer is unlinked)"
        );
    }
    old
}

/// [`assert_delegation_matrix_via`] through every running voter.
fn assert_delegation_matrix(c: &mut Cluster, phase: &str, delegated: Option<bool>) {
    let vias: Vec<usize> = (0..NODES).filter(|&id| c.running(id)).collect();
    assert_delegation_matrix_via(c, phase, &vias, delegated);
}

/// The #3954 case-2 matrix through every member of `vias`: `d` is admitted on
/// every partition, `b` and `c` are refused. `a` is refused while
/// `delegated == Some(false)` (a gateway still checks its file grants),
/// admitted on every partition when `Some(true)`, and not asserted when
/// `None` (the moment the last member swaps, before the bypass latches).
fn assert_delegation_matrix_via(c: &Cluster, phase: &str, vias: &[usize], delegated: Option<bool>) {
    let mut refused = vec!["b", "c"];
    if delegated == Some(false) {
        refused.push("a");
    }
    assert_admitted_via(c, phase, vias, "d", &refused);
    if delegated == Some(true) {
        assert_admitted_via(c, phase, vias, "a", &["b", "c"]);
    }
    c.assert_no_divergence(phase);
}

/// Waits until caller `a` (engine grant only) is admitted through every
/// running voter: each voter's gateway has latched the delegation.
fn await_delegation(c: &mut Cluster, phase: &str) {
    for via in 0..NODES {
        if c.running(via) {
            await_delegation_via(c, phase, via);
        }
    }
}

/// Waits until caller `a` (engine grant only) is admitted through `via`.
fn await_delegation_via(c: &Cluster, phase: &str, via: usize) {
    wait_for(
        &format!("{phase}: node {via} to leave commands to the engine (caller a admitted)"),
        Duration::from_secs(180),
        || matches!(create_as(c.port(via), "a"), Some((200, _))),
        c,
    );
}

/// Callers `b` and `c` sending creates through every port from a background
/// thread until stopped. Returns every admitted create and the 403 count.
struct RefusedTraffic {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// 403 verdicts so far.
    refusals: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    handle: std::thread::JoinHandle<Vec<String>>,
}

impl RefusedTraffic {
    fn start(ports: Vec<u16>) -> Self {
        use std::sync::atomic::Ordering;
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let refusals = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let refused = refusals.clone();
        let handle = std::thread::spawn(move || {
            let mut admitted = Vec::new();
            while !flag.load(Ordering::Relaxed) {
                for &port in &ports {
                    for caller in ["b", "c"] {
                        match create_as(port, caller) {
                            Some((s, body)) if (200..300).contains(&s) => {
                                admitted.push(format!("{caller} via port {port}: {s} {body}"));
                            }
                            Some((403, _)) => {
                                refused.fetch_add(1, Ordering::Relaxed);
                            }
                            _ => {}
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            admitted
        });
        Self {
            stop,
            refusals,
            handle,
        }
    }

    fn refusals(&self) -> usize {
        self.refusals.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn finish(self, phase: &str) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let refusals = self.refusals.clone();
        let admitted = self.handle.join().expect("traffic thread");
        let refusals = refusals.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            admitted.is_empty(),
            "{phase}: refused callers were admitted: {admitted:?}"
        );
        assert!(refusals > 0, "{phase}: no refused caller got a verdict");
        eprintln!("[upgrade] {phase}: {refusals} refusals, none admitted");
    }
}

/// Boots every member of `c` (its observer included) on the old release with
/// [`write_delegation_config`], writes the engine grants of [`CALLERS`], then
/// restarts every member with enforcement on and waits until each refuses `b`.
/// Checks first that the old binary ships the setting and not caller retention.
fn start_enforcing_old_cluster(c: &mut Cluster) {
    let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
    assert!(
        binary_carries_feature(&old, ENFORCEMENT_ENV),
        "harness precondition: the old binary must ship the {ENFORCEMENT_ENV} setting"
    );
    assert!(
        !binary_carries_feature(&old, CALLER_RETENTION),
        "harness precondition: the old binary already retains callers ({CALLER_RETENTION})"
    );
    let config = write_delegation_config(c);
    let config: &'static str = Box::leak(config.display().to_string().into_boxed_str());
    c.env.push(("NANOBPM_CONFIG", config));
    for id in 0..c.members.len() {
        c.start(id, Bin::Old);
    }
    for id in 0..c.members.len() {
        wait_ready(c, id);
    }
    wait_all_partitions_led(c);

    // Engine grants, then enforcement on the old release.
    deploy_demo(c, 0);
    grant_loopback(
        c,
        0,
        "AUTHORIZATION",
        "*",
        &["CREATE", "READ", "UPDATE", "DELETE"],
    );
    grant_loopback(
        c,
        0,
        "PROCESS_DEFINITION",
        "*",
        &[
            "CREATE_PROCESS_INSTANCE",
            "READ_PROCESS_DEFINITION",
            "READ_PROCESS_INSTANCE",
        ],
    );
    for owner in ["static:a", "static:d"] {
        grant_client(
            c,
            0,
            owner,
            "PROCESS_DEFINITION",
            "demo",
            &["CREATE_PROCESS_INSTANCE"],
        );
    }
    // Before enforcement: `b` passes the file grants and nothing else checks.
    let (status, body) = verdict_as(c, 0, "b");
    assert_eq!(status, 200, "b refused before enforcement\n{body}");
    c.env.push((ENFORCEMENT_ENV, "true"));
    for id in 0..c.members.len() {
        kill_and_await_reelection(c, id);
        c.start(id, Bin::Old);
        wait_ready(c, id);
    }
    wait_all_partitions_led(c);
    for via in 0..c.members.len() {
        wait_for(
            &format!("the old release to enforce engine grants via node {via} (b refused)"),
            Duration::from_secs(180),
            || matches!(create_as(c.port(via), "b"), Some((403, _))),
            c,
        );
    }
}

/// #3954 case 2 (#3519): a cluster that ALREADY enforces engine grants, rolled
/// member by member from a release that ships the setting but keeps checking
/// file grants (v0.29.0) onto HEAD, which leaves engine-checked commands to the
/// engine once every partition enforces and every peer retains callers.
///
/// Callers tell the two layers apart: `a` is granted only in the engine, `b`
/// only in the gateway's file grants, `c` in neither and `d` in both. The
/// command is process instance creation, sent through every member and
/// landing on every partition.
///
/// 0. **old cluster** — every member runs the old release; the grants are
///    written, then every member restarts with enforcement on;
/// 1. **before the roll** and **after each swap** — `c` and `b` are refused,
///    `d` is admitted, and `a` is refused (some gateway still checks its file
///    grants, and a HEAD gateway does not delegate beside an old peer);
/// 2. **after the roll** — `a` is admitted through every member: delegation
///    really turned on; `b` and `c` stay refused;
/// 3. **leader change** — partition 0's leader is killed and restarted while
///    `b` and `c` keep sending through every member: neither is ever
///    admitted, and `a` is admitted again afterwards;
/// 4. **old member over the data** — one member restarts on the old release
///    over its data: `b` and `c` still cannot get a create admitted through
///    any member; it then rejoins on HEAD.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn engine_delegation_turns_on_across_a_real_rolling_upgrade_of_an_enforcing_cluster() {
    if feature() != DELEGATION_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={DELEGATION_FEATURE})",
            feature()
        );
        return;
    }
    let mut c = Cluster::new("engine-delegation");
    start_enforcing_old_cluster(&mut c);
    assert_delegation_matrix(&mut c, "before the roll", Some(false));

    // ---- Phase 1: the roll. While an old member remains, `a` is refused.
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        wait_all_partitions_led(&c);
        let last = id == NODES - 1;
        assert_delegation_matrix(
            &mut c,
            &format!("after swapping node {id}"),
            if last { None } else { Some(false) },
        );
    }

    // ---- Phase 2: every member on HEAD; delegation turns on.
    await_delegation(&mut c, "after the roll");
    assert_delegation_matrix(&mut c, "after the roll", Some(true));

    // ---- Phase 3: a leader change under refused traffic.
    let leader = partition_leader(&c, 0).expect("partition 0 has an agreed leader");
    let ports: Vec<u16> = (0..NODES).map(|id| c.port(id)).collect();
    let traffic = RefusedTraffic::start(ports.clone());
    kill_and_await_reelection(&mut c, leader);
    c.start(leader, Bin::New);
    wait_ready(&c, leader);
    wait_all_partitions_led(&c);
    await_delegation(&mut c, &format!("after restarting leader node {leader}"));
    traffic.finish(&format!("across the leader change of node {leader}"));
    assert_delegation_matrix(&mut c, "after the leader change", Some(true));

    // ---- Phase 4: one member on the old release over its data.
    let back = NODES - 1;
    let traffic = RefusedTraffic::start(ports);
    c.kill(back);
    c.start(back, Bin::Old);
    // Long enough for the old member to boot and dial its peers (or refuse
    // the data and exit).
    let until = Instant::now() + Duration::from_secs(45);
    while Instant::now() < until {
        std::thread::sleep(Duration::from_millis(500));
    }
    for via in 0..NODES {
        if !c.running(via) {
            continue;
        }
        for caller in ["b", "c"] {
            for _ in 0..PARTITIONS * 2 {
                let answer = create_as(c.port(via), caller);
                assert!(
                    !answer.as_ref().is_some_and(|(s, _)| (200..300).contains(s)),
                    "with node {back} on the old release, {caller} was admitted via node \
                     {via}: {answer:?}"
                );
            }
        }
    }
    traffic.finish(&format!("with node {back} on the old release"));
    eprintln!(
        "[upgrade] node {back} on the old release over its data: {}",
        if c.running(back) { "running" } else { "exited" }
    );
    c.kill(back);
    c.start(back, Bin::New);
    wait_ready(&c, back);
    wait_all_partitions_led(&c);
    await_delegation(&mut c, &format!("after node {back} rejoined on HEAD"));
    assert_delegation_matrix(&mut c, "after the old member left", Some(true));
}

/// How often a HEAD member refused a peer's `/cluster` join because it lacks
/// [`CALLER_RETENTION`].
fn caller_retention_refusals(c: &Cluster) -> usize {
    let needle = format!("refusing /cluster join: {REFUSAL} \"{CALLER_RETENTION}\"");
    let logs = c.members.iter().flat_map(|m| &m.boots);
    logs.filter(|(bin, _)| *bin == Bin::New)
        .map(|(_, log)| {
            let log = std::fs::read_to_string(log).unwrap_or_default();
            strip_ansi(&log).matches(&needle).count()
        })
        .sum()
}

/// Promotes the observer to the sole voter of every partition over the
/// operator route (#3590), retrying while a killed voter still counts as
/// reachable, and checks that it reports every partition promoted.
fn promote_observer(c: &Cluster) {
    let mut report = String::new();
    wait_for(
        "the observer to be promoted",
        Duration::from_secs(120),
        || {
            let path = "/debug/cluster/promote-observer?generation=1";
            let answer = request_within(
                Duration::from_secs(60),
                c.port(OBSERVER),
                "POST",
                path,
                None,
            );
            let (status, body) = answer.unwrap_or_default();
            if status != 200 {
                eprintln!("[upgrade] promotion answered {status} {body}");
            }
            report = body;
            status == 200
        },
        c,
    );
    let v: serde_json::Value = serde_json::from_str(&report).unwrap();
    let parts = v["partitions"].as_array().unwrap();
    assert_eq!(parts.len(), PARTITIONS as usize, "{report}");
    assert!(parts.iter().all(|p| p["promoted"] == true), "{report}");
}

/// #4304: the delegation scenario above for an observer (ADR 0072) that lags
/// the roll and is then promoted. Observers do not hold the delegation latch
/// back, so the voters delegate while the observer still runs the old release.
///
/// 1. **voters rolled** — `a` is refused through every member while an old
///    voter remains; once every voter runs HEAD they delegate, with the
///    observer still on the old release;
/// 2. **the fenced observer** — it keeps running, but no create sent through it
///    is admitted, not even `d`'s (granted in both layers, so only the link can
///    stop it): neither over a link it dialled before the latch nor over a new
///    one, whose join the voters refuse for the missing capability;
/// 3. **observer rolled** — on HEAD it rejoins, catches up and delegates;
/// 4. **failover** — every voter is killed and the observer promoted while `b`
///    and `c` keep sending through every member: neither is ever admitted, and
///    `a` and `d` are admitted on the partitions it now leads.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_promoted_observer_admits_no_ungranted_caller_after_a_real_rolling_upgrade() {
    if feature() != DELEGATION_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={DELEGATION_FEATURE})",
            feature()
        );
        return;
    }
    let mut c = Cluster::with_observer("observer-delegation");
    start_enforcing_old_cluster(&mut c);
    let everyone: Vec<usize> = (0..c.members.len()).collect();
    assert_delegation_matrix_via(&c, "before the roll", &everyone, Some(false));

    // ---- Phase 1: the voters roll; the observer stays on the old release.
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        wait_all_partitions_led(&c);
        // Once the last voter swapped, the latch may fence the observer at any
        // moment: it is judged in phase 2.
        if id + 1 < NODES {
            let phase = format!("after swapping voter {id}");
            assert_delegation_matrix_via(&c, &phase, &everyone, Some(false));
        }
    }
    await_delegation(&mut c, "with the observer on the old release");
    assert_delegation_matrix(&mut c, "with the observer on the old release", Some(true));

    // ---- Phase 2: the old observer's links carry no command.
    let until = Instant::now() + Duration::from_secs(30);
    let mut attempts = 0;
    while Instant::now() < until {
        for caller in CALLERS {
            let answer = create_as(c.port(OBSERVER), caller);
            assert!(
                !answer.as_ref().is_some_and(|(s, _)| (200..300).contains(s)),
                "a create of {caller} crossed the old observer's link after the delegation \
                 latched: {answer:?}"
            );
            attempts += 1;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    wait_for(
        "a voter to refuse the old observer's join for the missing capability",
        Duration::from_secs(60),
        || caller_retention_refusals(&c) > 0,
        &c,
    );
    assert!(c.running(OBSERVER), "the old observer exited");
    eprintln!("[upgrade] the old observer carried none of {attempts} creates");

    // ---- Phase 3: the observer rolls and delegates.
    c.kill(OBSERVER);
    c.start(OBSERVER, Bin::New);
    wait_ready(&c, OBSERVER);
    wait_ingress_knows_every_leader(Duration::from_secs(90), &c, OBSERVER);
    await_delegation_via(&c, "after the observer's roll", OBSERVER);
    assert_delegation_matrix_via(&c, "after the observer's roll", &everyone, Some(true));

    // ---- Phase 4: every voter is lost; the observer takes over.
    let traffic = RefusedTraffic::start(everyone.iter().map(|&id| c.port(id)).collect());
    for id in 0..NODES {
        c.kill(id);
    }
    promote_observer(&c);
    for p in 0..PARTITIONS {
        wait_for(
            &format!("the promoted observer to lead partition {p}"),
            Duration::from_secs(60),
            || partition_leader_seen_by(&c, &[OBSERVER], p) == Some(OBSERVER),
            &c,
        );
    }
    assert_delegation_matrix_via(&c, "after the promotion", &[OBSERVER], Some(true));
    // The sender may still be waiting on a create the lost leaders never
    // answered: its traffic must resume and be judged by the promoted member.
    let before = traffic.refusals();
    wait_for(
        "the refused callers' traffic to outlive the promotion",
        Duration::from_secs(120),
        || traffic.refusals() >= before + 4,
        &c,
    );
    traffic.finish("across the promotion of the observer");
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
        SCOPE_TEARDOWN_FEATURE,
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

/// Process and signal of the oversized teardown probe.
const OVERSIZED_PROCESS: &str = "upg_scope_teardown_oversized";
const OVERSIZED_SIGNAL: &str = "upg-scope-teardown-oversized";
/// Bytes of the oversized probe's multi-instance sub-process id. Every
/// TERMINATING and TERMINATED record carries its element's id.
/// Bounded by the replicated command limit (7,337,984 bytes): the deployment's
/// install record is about 16 times the id.
const OVERSIZED_ID_BYTES: usize = 430 << 10;
/// Parallel instances of that sub-process, each a container to announce.
const OVERSIZED_CONTAINERS: usize = 640;
/// How long the probe's create, broadcast and teardown may each take.
const OVERSIZED_LIMIT: Duration = Duration::from_secs(600);
/// Journal record of one announcement stage (`Event::FanoutContinuationRecorded`).
const STAGE_RECORD: &str = "{\"FanoutContinuationRecorded\":";

/// An id of [`OVERSIZED_ID_BYTES`], nearly all backslashes: a journal record
/// escapes each as two bytes, so half the containers fill the byte budget.
fn oversized_id() -> String {
    format!("m{}", "\\".repeat(OVERSIZED_ID_BYTES - 1))
}

/// `start -> outer (parallel multi-instance sub-process, each parked on a
/// task) -> end` with an interrupting signal boundary on `outer`. The inner
/// sub-process's id is [`oversized_id`].
fn oversized_teardown_bpmn() -> String {
    let id = oversized_id();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{OVERSIZED_PROCESS}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:signal id="oversized_signal" name="{OVERSIZED_SIGNAL}" />
  <bpmn:process id="{OVERSIZED_PROCESS}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f_in</bpmn:outgoing></bpmn:startEvent>
    <bpmn:subProcess id="outer"><bpmn:incoming>f_in</bpmn:incoming><bpmn:outgoing>f_out</bpmn:outgoing>
      <bpmn:startEvent id="outer_start"><bpmn:outgoing>f_os</bpmn:outgoing></bpmn:startEvent>
      <bpmn:subProcess id="{id}"><bpmn:incoming>f_os</bpmn:incoming>
        <bpmn:multiInstanceLoopCharacteristics><bpmn:extensionElements><zeebe:loopCharacteristics inputCollection="=for i in 1..{OVERSIZED_CONTAINERS} return i" /></bpmn:extensionElements></bpmn:multiInstanceLoopCharacteristics>
        <bpmn:startEvent id="in_start"><bpmn:outgoing>f_a</bpmn:outgoing></bpmn:startEvent>
        <bpmn:serviceTask id="in_task"><bpmn:extensionElements><zeebe:taskDefinition type="{OVERSIZED_PROCESS}-work" /></bpmn:extensionElements><bpmn:incoming>f_a</bpmn:incoming></bpmn:serviceTask>
        <bpmn:sequenceFlow id="f_a" sourceRef="in_start" targetRef="in_task" />
      </bpmn:subProcess>
      <bpmn:sequenceFlow id="f_os" sourceRef="outer_start" targetRef="{id}" />
    </bpmn:subProcess>
    <bpmn:boundaryEvent id="sig" attachedToRef="outer"><bpmn:outgoing>f_sig</bpmn:outgoing><bpmn:signalEventDefinition id="sig_def" signalRef="oversized_signal" /></bpmn:boundaryEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>f_out</bpmn:incoming></bpmn:endEvent>
    <bpmn:endEvent id="after"><bpmn:incoming>f_sig</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f_in" sourceRef="start" targetRef="outer" />
    <bpmn:sequenceFlow id="f_out" sourceRef="outer" targetRef="end" />
    <bpmn:sequenceFlow id="f_sig" sourceRef="sig" targetRef="after" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{OVERSIZED_PROCESS}">
    <bpmndi:BPMNPlane id="pl-{OVERSIZED_PROCESS}" bpmnElement="{OVERSIZED_PROCESS}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="120" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="outer_di" bpmnElement="outer" isExpanded="true"><dc:Bounds x="200" y="80" width="480" height="240" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="outer_start_di" bpmnElement="outer_start"><dc:Bounds x="230" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="inner_di" bpmnElement="{id}" isExpanded="true"><dc:Bounds x="320" y="120" width="320" height="160" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="in_start_di" bpmnElement="in_start"><dc:Bounds x="350" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="in_task_di" bpmnElement="in_task"><dc:Bounds x="450" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="sig_di" bpmnElement="sig"><dc:Bounds x="422" y="302" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="740" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="after_di" bpmnElement="after"><dc:Bounds x="422" y="400" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f_in_di" bpmnElement="f_in"><di:waypoint x="156" y="200" /><di:waypoint x="200" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_out_di" bpmnElement="f_out"><di:waypoint x="680" y="200" /><di:waypoint x="740" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_os_di" bpmnElement="f_os"><di:waypoint x="266" y="200" /><di:waypoint x="320" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_a_di" bpmnElement="f_a"><di:waypoint x="386" y="200" /><di:waypoint x="450" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_sig_di" bpmnElement="f_sig"><di:waypoint x="440" y="338" /><di:waypoint x="440" y="400" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

#[test]
fn oversized_teardown_announcements_exceed_the_byte_budget() {
    // Announcing the containers alone does not fit one command, so the
    // announcements themselves are split, not only the terminations.
    let journaled = serde_json::to_string(&oversized_id()).unwrap().len();
    assert!(
        (journaled * OVERSIZED_CONTAINERS) as u64
            > nanobpmn_engine_core::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND
    );
}

/// How often each of `needles` occurs in the files under the member's data
/// dir outside its Raft log. Streams in bounded chunks, since the oversized
/// probe journals gigabytes.
fn journal_occurrences(data: &Path, needles: &[&str]) -> Vec<usize> {
    use std::io::Read;
    let longest = needles.iter().map(|n| n.len()).max().unwrap_or(1);
    let mut counts = vec![0; needles.len()];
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
            let mut carry = String::new();
            let mut buf = vec![0u8; 8 << 20];
            while let Ok(n @ 1..) = f.read(&mut buf) {
                // One char per byte, so chunk boundaries never split a char.
                let old = carry.len();
                carry.extend(
                    buf[..n]
                        .iter()
                        .map(|b| if b.is_ascii() { *b as char } else { '?' }),
                );
                for (count, needle) in counts.iter_mut().zip(needles) {
                    // Only matches ending in the new bytes: earlier ones are counted.
                    let from = old.saturating_sub(needle.len() - 1);
                    *count += carry[from..].matches(needle).count();
                }
                let keep = carry.len().min(longest - 1);
                carry.drain(..carry.len() - keep);
            }
        }
    }
    counts
}

/// RELEASE.md §1e2 step 2 for cluster version 20 with a teardown that is
/// really staged: marked entries alone do not prove the staged path ran,
/// because a teardown within the byte budget still runs inline. After a real
/// rolling upgrade, one interrupting signal tears down a scope whose container
/// announcements alone exceed one command's byte budget. The server has no
/// setting to lower that budget; long element ids reach it. The probe
/// completes on every member, its owner journals the [`SCOPE_STAGE_FENCE`]
/// and more than one announcement stage, and the owner replays the staged
/// teardown from its journal to the same state.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn oversized_scope_teardown_is_staged_after_a_real_rolling_upgrade() {
    if feature() != SCOPE_TEARDOWN_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={SCOPE_TEARDOWN_FEATURE})",
            feature()
        );
        return;
    }
    assert_old_binary_predates_feature();
    let mut c = Cluster::new("scope-teardown-oversized");
    let optimized = std::env::var("NANO_UPGRADE_NEW_OPT_BIN").expect(
        "NANO_UPGRADE_NEW_OPT_BIN must name an optimized build of this server: \
         a debug one takes minutes per command on half a gigabyte of records",
    );
    c.new_bin = Some(optimized.into());
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_instances(&c, 0, 3);
    assert_visible_everywhere(&mut c, &keys);
    for id in 0..NODES {
        kill_and_await_reelection(&mut c, id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
    }
    drive_until_covered(&mut c, &mut keys, "the marked workload", |d, p, applied| {
        raft_items(d, p)
            .iter()
            .any(|i| i.stamped && i.index <= applied)
    });

    deploy_resource(
        &c,
        0,
        "scope-teardown-oversized.bpmn",
        &oversized_teardown_bpmn(),
    );
    // Sent once: a retry of a slow create would start a second probe.
    let created = request_within(
        OVERSIZED_LIMIT,
        c.port(0),
        "POST",
        "/v2/process-instances",
        Some(&format!(
            r#"{{"processDefinitionId":"{OVERSIZED_PROCESS}"}}"#
        )),
    );
    let Some((200, created)) = created else {
        panic!(
            "creating the oversized probe answered {created:?}\n{}",
            tail(&c.all_logs())
        );
    };
    let created: serde_json::Value = serde_json::from_str(&created).unwrap();
    let probe = created["processInstanceKey"].as_str().unwrap().to_string();
    let all: Vec<usize> = (0..NODES).collect();
    let probes = [probe.clone()];
    assert_state_on(&mut c, &all, &probes, "ACTIVE");
    let started = Instant::now();
    let answer = request_within(
        OVERSIZED_LIMIT,
        c.port(0),
        "POST",
        "/v2/signals/broadcast",
        Some(&format!(r#"{{"signalName":"{OVERSIZED_SIGNAL}"}}"#)),
    );
    eprintln!("[upgrade] oversized broadcast: {answer:?}");
    wait_for(
        "the oversized teardown to complete",
        OVERSIZED_LIMIT,
        || {
            matches!(request(c.port(0), "GET", &format!("/v2/process-instances/{probe}"), None),
                Some((200, body)) if serde_json::from_str::<serde_json::Value>(&body)
                    .is_ok_and(|v| v["state"] == "COMPLETED"))
        },
        &c,
    );
    eprintln!("[upgrade] oversized teardown took {:?}", started.elapsed());
    assert_state_on(&mut c, &all, &probes, "COMPLETED");
    c.assert_no_divergence("after the oversized teardown");

    let partition = nanobpmn_engine_core::partition_of(probe.parse::<u64>().unwrap());
    let owner = partition as usize % NODES;
    let needles = [SCOPE_STAGE_FENCE, STAGE_RECORD];
    let staged = journal_occurrences(&c.members[owner].data, &needles);
    eprintln!("[upgrade] owner {owner} journaled {needles:?}: {staged:?}");
    assert!(
        staged[0] >= 1,
        "the oversized teardown journaled no {SCOPE_STAGE_FENCE}: it ran inline"
    );
    assert!(
        staged[1] >= 2,
        "the oversized teardown was announced in {} stage(s), want at least 2",
        staged[1]
    );

    // The owner replays the staged teardown from its journal.
    kill_and_await_reelection(&mut c, owner);
    c.start(owner, Bin::New);
    // No snapshot was taken, so it replays all of it: over 2 GB.
    wait_ready_within(OVERSIZED_LIMIT, &c, owner);
    keys.extend(create_on_every_partition(&c, owner, "demo"));
    assert_restarted_matches_prefix(&c, owner, Some(&mut keys));
    assert_state_on(&mut c, &all, &probes, "COMPLETED");
    assert_visible_everywhere(&mut c, &keys);
    c.assert_no_divergence("after replaying the oversized teardown");
}

// ---------------------------------------------------------------------------
// #4988: the oversized create on three members that share one CPU.

/// How long after the create the members are watched, as in #4789.
#[cfg(target_os = "linux")]
const ONE_CPU_WATCH: Duration = Duration::from_secs(240);
/// How long the watch goes on after the create is projected: longer than the
/// 1 s deadline of an AppendEntries request.
#[cfg(target_os = "linux")]
const ONE_CPU_SETTLE: Duration = Duration::from_secs(5);
/// How long no member may apply an entry before the oversized create starts.
#[cfg(target_os = "linux")]
const ONE_CPU_QUIET: Duration = Duration::from_secs(10);

/// AppendEntries requests, `[all, heartbeats]`, that all members together sent
/// and that were not answered by their deadline. The members count them: their
/// logs may drop a line. A busy member may need a while to answer.
#[cfg(target_os = "linux")]
fn append_timeouts(c: &Cluster) -> [u64; 2] {
    let of_member = |id: usize| {
        let mut counts = None;
        holds_within(Duration::from_secs(120), || {
            counts = request(c.port(id), "GET", "/metrics", None)
                .filter(|(code, _)| *code == 200)
                .map(|(_, body)| append_timeouts_in(&body));
            counts.is_some()
        });
        counts.unwrap_or_else(|| panic!("node {id} answers no /metrics"))
    };
    (0..NODES).map(of_member).fold([0; 2], |sum, member| {
        [sum[0] + member[0], sum[1] + member[1]]
    })
}

/// `[all, heartbeats]` in one member's `/metrics` answer.
fn append_timeouts_in(metrics: &str) -> [u64; 2] {
    let [heartbeats, entries] = ["heartbeat", "entries"].map(|kind| {
        let series = format!("nanobpm_raft_append_timeouts_total{{kind=\"{kind}\"}} ");
        let value = metrics.lines().find_map(|l| l.strip_prefix(&series));
        value
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("the server does not count its {kind} timeouts"))
    });
    [heartbeats + entries, heartbeats]
}

/// The counters are read from the text the server renders.
#[test]
fn append_timeouts_are_read_from_the_metrics() {
    let text = nano_server_raft::raft::append_timeouts_prometheus_text();
    assert_eq!(append_timeouts_in(&text), [0, 0]);
    let text = text.replace("\"} 0\n", "\"} 3\n");
    assert_eq!(append_timeouts_in(&text), [6, 3]);
}

/// The CPUs thread `tid` may use (0: the calling thread), if it exists.
#[cfg(target_os = "linux")]
fn allowed_cpus(tid: libc::pid_t) -> Option<libc::cpu_set_t> {
    // SAFETY: the call fills the zeroed set, of the size given.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        (libc::sched_getaffinity(tid, size_of::<libc::cpu_set_t>(), &mut set) == 0).then_some(set)
    }
}

/// Whether every thread of process `pid` may use only the CPU in `one`. A
/// process whose threads cannot be read is not known to be limited.
#[cfg(target_os = "linux")]
fn limited_to(pid: u32, one: &libc::cpu_set_t) -> bool {
    let threads = std::fs::read_dir(format!("/proc/{pid}/task"));
    let mut sets = threads
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|tid| allowed_cpus(tid.file_name().to_str()?.parse().ok()?))
        .peekable();
    // SAFETY: both sets are initialized.
    sets.peek().is_some() && sets.all(|set| unsafe { libc::CPU_EQUAL(&set, one) })
}

/// Checks every 50 ms whether processes are still limited to one CPU. It only
/// reads: setting the CPUs of a thread could hit an unrelated one, if the
/// thread has just ended and its id was reused.
#[cfg(target_os = "linux")]
struct CpuWatch {
    /// Dropping it ends the watch after one last check.
    stop: std::sync::mpsc::Sender<()>,
    watcher: std::thread::JoinHandle<[usize; 2]>,
}

#[cfg(target_os = "linux")]
impl CpuWatch {
    fn start(pids: Vec<u32>, one: libc::cpu_set_t) -> Self {
        use std::sync::mpsc::RecvTimeoutError::Timeout;
        let (stop, stopped) = std::sync::mpsc::channel();
        let watcher = std::thread::spawn(move || {
            let [mut checks, mut widened] = [0, 0];
            loop {
                let last = stopped.recv_timeout(Duration::from_millis(50)) != Err(Timeout);
                checks += 1;
                widened += usize::from(!pids.iter().all(|&pid| limited_to(pid, &one)));
                if last {
                    return [checks, widened];
                }
            }
        });
        CpuWatch { stop, watcher }
    }

    /// Ends the watch: `[checks, checks that found a process on more CPUs]`.
    fn finish(self) -> [usize; 2] {
        drop(self.stop);
        self.watcher.join().expect("the CPU watch")
    }
}

/// A process that may use more than its one CPU is reported, and left alone.
#[cfg(target_os = "linux")]
#[test]
fn a_widened_process_is_reported_and_left_alone() {
    let wide = allowed_cpus(0).expect("own CPU set");
    // SAFETY: the set is initialized.
    if unsafe { libc::CPU_COUNT(&wide) } < 2 {
        eprintln!("[one-cpu] skipped: only one CPU is allowed here");
        return;
    }
    // SAFETY: the sets are initialized and `cpu` is below `CPU_SETSIZE`.
    let one = unsafe {
        let mut one: libc::cpu_set_t = std::mem::zeroed();
        let cpu = (0..libc::CPU_SETSIZE as usize).find(|&cpu| libc::CPU_ISSET(cpu, &wide));
        libc::CPU_SET(cpu.expect("an allowed CPU"), &mut one);
        one
    };
    let mut sleep = Command::new("sleep");
    common::own_process_group(sleep.arg("60"));
    let child = sleep.spawn().expect("sleep");
    let pid = child.id();
    let _guard = server_guard::ServerGuard::new(child);
    // The child inherits the CPUs of this thread, so it has more than `one`.
    // Nothing sets them here: a host may forbid that, or undo it.
    let [checks, widened] = CpuWatch::start(vec![pid], one).finish();
    assert!(checks > 0 && widened == checks, "{widened} of {checks}");
    assert!(!limited_to(pid, &one), "the watch changed the process");
    let own = allowed_cpus(pid as libc::pid_t).expect("the child's CPU set");
    assert!(limited_to(pid, &own), "its own CPU set does limit it");
    // A process that cannot be read does not count as limited.
    assert!(!limited_to(u32::MAX, &one));
}

/// CPU seconds member `id` has used so far.
#[cfg(target_os = "linux")]
fn cpu_seconds(c: &Cluster, id: usize) -> f64 {
    let pid = c.members[id].child.as_ref().unwrap().0.id();
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    // utime and stime are fields 14 and 15; the name before `)` may hold spaces.
    let ticks: u64 = stat
        .rsplit_once(')')
        .map(|(_, rest)| rest.split_whitespace().skip(11).take(2))
        .into_iter()
        .flatten()
        .filter_map(|f| f.parse::<u64>().ok())
        .sum();
    // SAFETY: `sysconf` only reads a constant.
    ticks as f64 / unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64
}

/// One oversized create makes no member miss a heartbeat and no partition lose
/// its leader, although all three members share one CPU (#4789). A leader that
/// is replaced and comes back counts as lost: its term has moved on.
///
/// The members compete with everything else on that CPU, so the report names
/// the share of it that they got.
///
/// Run it in a cpuset of one CPU (`systemd-run --scope -p AllowedCPUs=<cpu>`),
/// which the members inherit. A plain `taskset` also starts it, but the host may
/// undo that, and the run counts only if no check found a member on more CPUs.
/// `scripts/upgrade-harness.sh` skips it by name: it has no such cpuset.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "needs an optimized server in NANO_ONE_CPU_BIN; runs for over 4 minutes"]
fn every_partition_keeps_its_leader_through_an_oversized_create_on_one_cpu() {
    let bin = std::env::var_os("NANO_ONE_CPU_BIN")
        .expect("NANO_ONE_CPU_BIN must name an optimized build of this server");
    let one = allowed_cpus(0).expect("own CPU set");
    // SAFETY: the set is initialized.
    let cpus = unsafe { libc::CPU_COUNT(&one) };
    assert_eq!(cpus, 1, "run this test in a cpuset of one CPU");
    let mut c = Cluster::new("one-cpu");
    c.new_bin = Some(bin.into());
    // The orphan sweep reads the read model, which projecting the create holds
    // for most of a minute (#4988). At its default of once a minute most runs
    // miss that window; this often, none does.
    // The filter and the worker count are what the server chooses by itself on
    // one CPU. They are set because this test's own environment, which the
    // members inherit, could hide a divergence or add a worker. The server's
    // own knobs, the Raft timings among them, are not inherited.
    c.env = vec![
        ("NANOBPMN_ORPHAN_SWEEP_INTERVAL_MS", "5000"),
        ("RUST_LOG", "info,openraft=warn"),
        ("TOKIO_WORKER_THREADS", "1"),
    ];
    for id in 0..NODES {
        c.start(id, Bin::New);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_resource(&c, 0, "one-cpu.bpmn", &oversized_teardown_bpmn());
    // The deployment is itself large, and the other partitions still install it
    // after it was answered: start once every member has applied the same
    // entries and no more came for a while. Only the create is measured.
    let mut quiet: Option<(Vec<Vec<LeaderView>>, Instant)> = None;
    wait_for(
        "every member to agree on every leader and applied entry",
        Duration::from_secs(120),
        || {
            let views = leader_views(&c).filter(|v| v.iter().all(|member| *member == v[0]));
            quiet = match (quiet.take(), views) {
                (Some((last, since)), Some(now)) if last == now => Some((last, since)),
                (_, now) => now.map(|v| (v, Instant::now())),
            };
            quiet
                .as_ref()
                .is_some_and(|(_, since)| since.elapsed() >= ONE_CPU_QUIET)
        },
        &c,
    );
    let before = quiet.and_then(|(v, _)| leaderships(&v)).unwrap();
    let used = |c: &Cluster| (0..NODES).map(|id| cpu_seconds(c, id)).sum::<f64>();
    let (at_start, used_before) = (append_timeouts(&c), used(&c));
    let pids = c.members.iter().filter_map(|m| m.child.as_ref());
    let watch = CpuWatch::start(pids.map(|child| child.0.id()).collect(), one);

    let started = Instant::now();
    let answer = request_within(
        OVERSIZED_LIMIT,
        c.port(0),
        "POST",
        "/v2/process-instances",
        Some(&format!(
            r#"{{"processDefinitionId":"{OVERSIZED_PROCESS}"}}"#
        )),
    );
    let (created, at_answer) = (started.elapsed(), append_timeouts(&c));
    std::thread::sleep(ONE_CPU_WATCH);
    // The answer does not show that the workload ran: a forwarded create is
    // answered with an error after 30 s, and may still commit. The watch ends
    // only once the create is projected and a request sent before that has
    // passed its deadline.
    let active = holds_within(Duration::from_secs(120), || oversized_is_active(&c));
    std::thread::sleep(ONE_CPU_SETTLE);
    let watched = started.elapsed() - created;
    let at_end = append_timeouts(&c);
    let share = 100.0 * (used(&c) - used_before) / started.elapsed().as_secs_f64();
    let checks = watch.finish();
    let mut after = None;
    holds_within(Duration::from_secs(120), || {
        after = leader_views(&c).and_then(|v| leaderships(&v));
        after.is_some()
    });
    let since = |to: [u64; 2], from: [u64; 2]| [to[0] - from[0], to[1] - from[1]];
    let status = answer.as_ref().map(|(code, _)| *code);
    eprintln!(
        "[one-cpu] create answered {status:?} after {created:.1?}, instance active: {active}; \
         AppendEntries timeouts [all, heartbeats]: {:?} until then, {:?} in the {watched:.0?} after; (leader, \
         term) per partition {before:?} -> {after:?}; the members used {share:.0}% of the CPU; \
         CPU checks [all, found on more CPUs]: {checks:?}",
        since(at_answer, at_start),
        since(at_end, at_answer),
    );
    // Not a finding about the server: without the limit the run says nothing.
    assert!(
        checks[1] == 0 && share < 105.0,
        "the members were not limited to one CPU: run this in a cpuset of one CPU"
    );
    assert!(active, "the oversized instance never became active");
    assert_eq!(
        after.as_ref(),
        Some(&before),
        "a partition lost its leader\n{}",
        tail(&c.all_logs())
    );
    assert_eq!(
        at_end,
        at_start,
        "AppendEntries timed out\n{}",
        tail(&c.all_logs())
    );
    c.assert_no_divergence("after the oversized create");
}

/// Whether exactly one oversized instance exists and is active. A search
/// answers with the rows its own member projects, so every member is asked.
#[cfg(target_os = "linux")]
fn oversized_is_active(c: &Cluster) -> bool {
    let filter =
        format!(r#"{{"filter":{{"processDefinitionId":"{OVERSIZED_PROCESS}","state":"ACTIVE"}}}}"#);
    let search = "/v2/process-instances/search";
    let found = (0..NODES).map(|id| {
        let (_, body) = request(c.port(id), "POST", search, Some(&filter))?;
        let page: serde_json::Value = serde_json::from_str(&body).ok()?;
        page["page"]["totalItems"].as_u64()
    });
    found.sum::<Option<u64>>() == Some(1)
}

/// Per partition its `(leader, term)`, if all members name the same one.
#[cfg(target_os = "linux")]
fn leaderships(views: &[Vec<LeaderView>]) -> Option<Vec<(i128, i128)>> {
    (0..PARTITIONS as usize)
        .map(|p| {
            let [leader, term, _] = views[0][p];
            let agreed = views.iter().all(|v| v[p][..2] == [leader, term]);
            (agreed && leader >= 0).then_some((leader, term))
        })
        .collect()
}

// ---------------------------------------------------------------------------
// #4670: the kill-and-resume sweep of `standby attach` across a real version
// upgrade (the same-build sweep is `standby_attach_e2e.rs`, #4424).
// ---------------------------------------------------------------------------

/// `NANO_UPGRADE_FEATURE` value that selects the standby-attach sweep. It
/// names no capability: the old release is pinned in the workflow matrix.
const STANDBY_ATTACH_FEATURE: &str = "standby-attach-upgrade";
const STANDBY_SECRET: &str = "standby-upgrade-e2e-secret-0123456789abcdef";

/// A single old-release node serving as a standby source.
struct OldSource {
    /// Guarded from the moment of spawn, so a panic while waiting for the
    /// startup markers or readiness still kills and reaps the source.
    _guard: server_guard::ServerGuard,
    port: u16,
    standby_url: String,
}

impl OldSource {
    fn boot(data: &Path, outbox: &Path, archive: &Path, log: &Path) -> Self {
        let mut command = common::server_command_for(&Bin::Old.path());
        command
            .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
            .env("PORT", "0")
            .env("NANOBPMN_STANDBY_SOURCE", "1")
            .env("NANOBPMN_STANDBY_OUTBOX", outbox)
            // The copy carries the archive, so the attach adopts it and
            // reaches the adoption crash points.
            .env("NANOBPMN_HISTORY_ARCHIVE_DIR", archive)
            .env("NANOBPMN_INTERNAL_ADDR", "127.0.0.1:0")
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            // Snapshot soon, so the copy carries an old-format snapshot.
            .env("NANOBPMN_SNAPSHOT_INTERVAL_MS", "500")
            .env("NANOBPMN_CLUSTER_SECRET", STANDBY_SECRET);
        let mut child = command.spawn().expect("spawn the old source");
        let stdout = child.stdout.take().expect("piped stdout");
        let guard = server_guard::ServerGuard::new(child);
        let (tx, rx) = std::sync::mpsc::channel();
        let log = log.to_path_buf();
        std::thread::spawn(move || {
            use std::io::BufRead;
            let mut file = std::fs::File::create(log).expect("source log");
            let mut reader = std::io::BufReader::new(stdout);
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|n| n > 0) {
                let _ = file.write_all(line.as_bytes());
                let l = line.trim();
                if let Some(p) = l.strip_prefix("LISTENING_PORT=") {
                    let _ = tx.send(("port", p.to_string()));
                }
                if let Some(a) = l.strip_prefix("STANDBY_SOURCE_ADDR=") {
                    let _ = tx.send(("standby", a.to_string()));
                }
                line.clear();
            }
        });
        let (mut port, mut standby) = (None, None);
        while port.is_none() || standby.is_none() {
            let (k, v) = rx
                .recv_timeout(Duration::from_secs(90))
                .expect("the old source reported its ports");
            match k {
                "port" => port = Some(v.parse::<u16>().expect("port")),
                _ => standby = Some(v),
            }
        }
        let port = port.expect("port");
        assert!(
            holds_within(Duration::from_secs(90), || request(
                port,
                "GET",
                "/v2/process-instances/0",
                None
            )
            .is_some()),
            "the old source never became ready"
        );
        Self {
            _guard: guard,
            port,
            standby_url: format!("http://{}", standby.expect("standby address")),
        }
    }
}

/// `standby attach` on this build, killed at `crash` (`""`: never).
fn attach_with_this_build(source: &str, dest: &Path, crash: &str) -> (i32, String, String) {
    let out = Command::new(common::server_bin())
        .args(["standby", "attach", "--source", source, "--data-dir"])
        .arg(dest)
        .env("NANOBPMN_CLUSTER_SECRET", STANDBY_SECRET)
        .env(
            "NANOBPMN_HISTORY_ARCHIVE_DIR",
            dest.join("external")
                .join(nano_server_storage::basecopy::HISTORY_ARCHIVE_LABEL),
        )
        .env("NANOBPMN_DEBUG_BASE_COPY", "1")
        .env("NANOBPMN_DEBUG_HANDOVER_CRASH", crash)
        .stdin(Stdio::null())
        .output()
        .expect("run standby attach");
    server_guard::check_exit(Ok(out.status));
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn standby_base_position(stdout: &str) -> u64 {
    stdout
        .lines()
        .find_map(|l| l.strip_prefix("STANDBY_BASE_POSITION="))
        .expect("base position reported")
        .trim()
        .parse()
        .expect("numeric base position")
}

/// `meta.schema_version` of the read model in `dir`.
fn read_model_schema(dir: &Path) -> i64 {
    let conn = rusqlite::Connection::open_with_flags(
        dir.join("read-model.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .expect("open the read model");
    conn.query_row("SELECT v FROM meta WHERE k = 'schema_version'", [], |r| {
        r.get(0)
    })
    .expect("schema_version")
}

/// The highest envelope format version of the snapshots in `dir`, if any.
fn snapshot_format(dir: &Path) -> Option<u32> {
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("snapshot."))
        .filter_map(|e| {
            nano_server_storage::seglog::peek_snapshot_format_version(&e.path()).ok()?
        })
        .max()
}

/// Whether a migration assertion applies: the old release wrote an older
/// `copy` stamp than this build's `current`. A skip is printed, never silent.
fn migration_applies<T: PartialOrd + std::fmt::Debug>(
    what: &str,
    copy: Option<T>,
    current: T,
) -> bool {
    match copy {
        Some(old) if old < current => {
            eprintln!(
                "[upgrade] standby attach: checking the {what} migration ({old:?} -> {current:?})"
            );
            true
        }
        other => {
            eprintln!(
                "[upgrade] standby attach: SKIPPED the {what} migration assertion: the old \
                 release's copy has {other:?}, this build writes {current:?} (no migration runs; \
                 #4670 stays open for a release that qualifies)"
            );
            false
        }
    }
}

#[test]
fn migration_applies_only_to_an_older_stamp() {
    assert!(migration_applies("x", Some(55_i64), 56));
    assert!(!migration_applies("x", Some(56_i64), 56));
    assert!(!migration_applies::<u32>("x", None, 18));
}

/// #4670: `standby attach` on this build, from a source running the previous
/// release, killed at every crash point after its pull and run again, ends as
/// an uninterrupted attach does: no byte moves again (zero-transfer resume),
/// the engine state at `B` equals the uninterrupted attach's, and the
/// recovery record is gone. When the old release wrote an older snapshot
/// format or read-model schema, every resumed standby carries this build's
/// (the migration ran on the standby); otherwise that assertion is skipped
/// with a printed notice.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_standby_attach_from_an_old_release_resumes_after_every_kill() {
    if feature() != STANDBY_ATTACH_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={STANDBY_ATTACH_FEATURE})",
            feature()
        );
        return;
    }
    let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
    assert!(
        binary_carries_feature(&old, "NANOBPMN_STANDBY_SOURCE"),
        "harness precondition: the old binary can serve as a standby source"
    );
    let c = Cluster::new("standby-attach");
    let data = c.root.join("source");
    let outbox = c.root.join("outbox");
    std::fs::create_dir_all(&data).expect("source dir");
    let source = OldSource::boot(
        &data,
        &outbox,
        &c.root.join("source-archive"),
        &c.root.join("source.log"),
    );

    let demo = parked_bpmn("demo");
    assert!(
        holds_within(Duration::from_secs(90), || {
            deploy_attempt_at(source.port, "demo.bpmn", &demo).is_some_and(|(s, _)| s == 200)
        }),
        "deploy on the old source"
    );
    for _ in 0..20 {
        let (status, body) = request(
            source.port,
            "POST",
            "/v2/process-instances",
            Some(r#"{"processDefinitionId":"demo"}"#),
        )
        .expect("create");
        assert_eq!(status, 200, "create: {body}");
    }
    if !holds_within(Duration::from_secs(30), || snapshot_format(&data).is_some()) {
        eprintln!("[upgrade] standby attach: the old source wrote no snapshot in 30s");
    }

    let reference = c.root.join("standby-reference");
    let (code, stdout, stderr) = attach_with_this_build(&source.standby_url, &reference, "");
    assert_eq!(code, 0, "standby attach from the old release: {stderr}");
    let b = standby_base_position(&stdout);
    assert!(
        nano_server_storage::basecopy::verify_base_copy(&outbox)
            .expect("verify the old release's copy")
            .source_history_archive_id
            .is_some(),
        "the copy carries the history archive, so every crash point is reached"
    );
    // This build's schema, from a fresh database it creates: never from the
    // migration result, so a no-op migration fails instead of skipping.
    let fresh = c.root.join("fresh-read-model");
    std::fs::create_dir_all(&fresh).expect("fresh dir");
    drop(
        nanobpmn_read_model::ReadStore::open(Some(&fresh.join("read-model.sqlite")))
            .expect("open a fresh read model"),
    );
    let current_schema = read_model_schema(&fresh);
    let check_schema = migration_applies(
        "read-model schema",
        Some(read_model_schema(&outbox)),
        current_schema,
    );
    if check_schema {
        assert_eq!(
            read_model_schema(&reference),
            current_schema,
            "the read-model schema migration ran on the uninterrupted standby"
        );
    }
    // This build's snapshot format: recovery rewrites any snapshot it cannot
    // load, so an attach that left the migration undone changes it here.
    let attached_snapshot = snapshot_format(&reference);
    let (engine, recovery) = nano_server_storage::seglog::recover(&reference).expect("recover");
    assert_eq!(recovery.total_events, b);
    let state = serde_json::to_value(engine.snapshot()).expect("state");
    let current_snapshot = snapshot_format(&reference);
    assert_eq!(
        attached_snapshot, current_snapshot,
        "the attach left no snapshot format migration for the next recovery"
    );
    let check_snapshot = match current_snapshot {
        Some(current) => migration_applies("snapshot format", snapshot_format(&outbox), current),
        None => {
            eprintln!(
                "[upgrade] standby attach: SKIPPED the snapshot format migration assertion: \
                 the attached standby holds no snapshot"
            );
            false
        }
    };

    for point in standby_attach::RECOVERY_POINTS {
        let dest = c.root.join(format!("standby-{}", point.replace(' ', "-")));
        let (code, _, stderr) = attach_with_this_build(&source.standby_url, &dest, point);
        assert_ne!(code, 0, "{point}: the attach was killed: {stderr}");
        assert!(
            stderr.contains(&format!("NANOBPMN_DEBUG_HANDOVER_CRASH={point}")),
            "{point}: killed at the point: {stderr}"
        );
        if point != standby_attach::LAST_POINT {
            let (code, stdout, stderr) = attach_with_this_build(&source.standby_url, &dest, "");
            assert_eq!(code, 0, "{point}: the attach again: {stderr}");
            assert!(
                stderr.contains(standby_attach::ZERO_TRANSFER),
                "{point}: no byte moves again: {stderr}"
            );
            assert_eq!(standby_base_position(&stdout), b, "{point}");
        }
        nano_server_storage::basecopy_transfer::check_attached(&dest, &source.standby_url)
            .unwrap_or_else(|e| panic!("{point}: attached: {e}"));
        if check_schema {
            assert_eq!(
                read_model_schema(&dest),
                current_schema,
                "{point}: the read-model schema migration ran on the standby"
            );
        }
        if check_snapshot {
            assert_eq!(
                snapshot_format(&dest),
                current_snapshot,
                "{point}: the snapshot replay migration ran on the standby"
            );
        }
        let (engine, recovery) = nano_server_storage::seglog::recover(&dest)
            .unwrap_or_else(|e| panic!("{point}: recover: {e}"));
        assert_eq!(recovery.total_events, b, "{point}");
        assert_eq!(
            serde_json::to_value(engine.snapshot()).expect("state"),
            state,
            "{point}: the engine state at B"
        );
    }
    drop(source);
}

// ---------------------------------------------------------------------------
// #4715: a cluster older than the stored cluster layout adopts one across a
// REAL rolling upgrade (ADR 0076 section 7).
// ---------------------------------------------------------------------------

const LAYOUT_ADOPTION_FEATURE: &str = "cluster-layout-adoption";

/// The partitions member `id` runs, each with whether it is only a learner, as
/// its Raft groups report them.
fn hosted(c: &Cluster, id: usize) -> Option<Vec<(u64, bool)>> {
    let (200, body) = request(c.port(id), "GET", "/debug/raft", None)? else {
        return None;
    };
    let mut out: Vec<(u64, bool)> = body
        .lines()
        .filter_map(|l| {
            let field = |k: &str| l.split_whitespace().find_map(|kv| kv.strip_prefix(k));
            Some((
                field("partition=")?.parse().ok()?,
                field("state=")? == "Learner",
            ))
        })
        .collect();
    out.sort_unstable();
    Some(out)
}

/// Waits until every member runs exactly the partitions it had at first, in the
/// same role, and each has a leader.
fn await_unmoved(c: &Cluster, expected: &[Vec<(u64, bool)>], phase: &str) {
    let views = || {
        (0..c.members.len())
            .map(|id| hosted(c, id))
            .collect::<Vec<_>>()
    };
    let same =
        |v: &[Option<Vec<(u64, bool)>>]| v.iter().zip(expected).all(|(v, e)| v.as_ref() == Some(e));
    let settled = holds_within(Duration::from_secs(90), || {
        same(&views()) && knows_every_leader(c, OBSERVER)
    });
    assert!(
        settled,
        "{phase}: the members run {:?}, expected {expected:?}\n{}",
        views(),
        tail(&c.all_logs())
    );
}

/// The cluster layout file of member `id`.
fn layout_file(c: &Cluster, id: usize) -> Option<serde_json::Value> {
    let bytes = std::fs::read(c.members[id].data.join("layout.json")).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// The order in which the members are upgraded. The observer goes first: it does
/// not hold back a capability latch, so once every voter is new, an old observer
/// can be refused until it is upgraded (`envelope_gate_agrees_with_admission_on_observers`
/// in `peer.rs`).
const ADOPTION_ORDER: [usize; NODES + 1] = [OBSERVER, 0, 1, 2];

/// A cluster on the old release, about to adopt its layout.
struct Adoption {
    c: Cluster,
    /// What each member runs ([`hosted`]), before and after.
    placement: [Vec<(u64, bool)>; NODES + 1],
    /// Instances that must stay active.
    keys: Vec<String>,
}

impl Adoption {
    /// Starts the old cluster, or `None` when this run tests something else.
    ///
    /// RF=2 on three voters and one observer: every member runs another set of
    /// partitions, so a moved one shows.
    fn start(name: &str) -> Option<Self> {
        if feature() != LAYOUT_ADOPTION_FEATURE {
            eprintln!(
                "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
                 NANO_UPGRADE_FEATURE={LAYOUT_ADOPTION_FEATURE})",
                feature()
            );
            return None;
        }
        let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
        assert!(
            !binary_carries_feature(&old, "layout.json"),
            "harness precondition: the old binary already stores a cluster layout"
        );
        let mut c = Cluster::with_observer(name);
        c.env.push(("NANOBPMN_RF", "2"));
        for id in 0..c.members.len() {
            c.start(id, Bin::Old);
        }
        let placement = [
            vec![(0, false), (2, false)],
            vec![(0, false), (1, false)],
            vec![(1, false), (2, false)],
            vec![(0, true), (1, true), (2, true)],
        ];
        await_unmoved(&c, &placement, "on the all-old cluster");
        deploy_resource(&c, OBSERVER, "parked.bpmn", &parked_bpmn("parked"));
        let keys = create_on_every_partition(&c, OBSERVER, "parked");
        Some(Self { c, placement, keys })
    }

    /// Restarts member `id` on `bin`, after a kill. The members work as before and
    /// accept new work.
    fn restart(&mut self, id: usize, bin: Bin, phase: &str) {
        self.c.kill(id);
        self.c.start(id, bin);
        wait_ready(&self.c, id);
        self.check_work(phase);
    }

    fn check_work(&mut self, phase: &str) {
        await_unmoved(&self.c, &self.placement, phase);
        self.keys
            .extend(create_on_every_partition(&self.c, OBSERVER, "parked"));
        self.c.assert_no_divergence(phase);
    }

    /// No member may make a layout while another runs the old release.
    fn assert_no_layout(&self, upgraded: &[usize], phase: &str) {
        for &id in upgraded {
            let file = layout_file(&self.c, id).expect("an upgraded member has a layout file");
            assert!(
                file["record"].is_null() && file["layout"].is_null(),
                "{phase}: node {id} has a layout before every member is upgraded: {file}"
            );
        }
    }

    /// Waits until every member stores the layout, and checks that it is the same
    /// version 1 everywhere and says what the settings gave. Returns it.
    fn await_adopted(&self) -> serde_json::Value {
        let c = &self.c;
        let members = c.members.len();
        wait_for(
            "every member to store the layout",
            Duration::from_secs(90),
            || (0..members).all(|id| layout_file(c, id).is_some_and(|f| !f["layout"].is_null())),
            c,
        );
        let layout = layout_file(c, 0).unwrap()["layout"].clone();
        for id in 1..members {
            assert_eq!(layout_file(c, id).unwrap()["layout"], layout, "node {id}");
        }
        assert_eq!(
            (&layout["generation"], &layout["version"]),
            (&1.into(), &1.into())
        );
        for (p, voters) in [[0, 1], [1, 2], [2, 0]].into_iter().enumerate() {
            let stored = &layout["partitions"][p];
            assert_eq!(stored["voters"], serde_json::json!(voters), "partition {p}");
            assert_eq!(stored["preferredLeader"], voters[0], "partition {p}");
            assert_eq!(
                stored["learners"],
                serde_json::json!([OBSERVER]),
                "partition {p}"
            );
        }
        layout
    }

    /// The end of every scenario: the layout is stored, nothing moved, no instance
    /// is lost, and all copies of each partition hold the same.
    fn finish(mut self, phase: &str) {
        self.await_adopted();
        self.check_work(phase);
        for key in &self.keys {
            wait_for(
                &format!("instance {key} to be active"),
                Duration::from_secs(90),
                || {
                    (0..self.c.members.len())
                        .any(|id| instance_state(&self.c, id, key) == Some("ACTIVE".into()))
                },
                &self.c,
            );
        }
        wait_for(
            "all copies of each partition to hold the same states",
            Duration::from_secs(120),
            || {
                let states: Option<Vec<_>> = (0..self.c.members.len())
                    .map(|id| engine_states(&self.c, id))
                    .collect();
                // The observer has a copy of every partition.
                states.is_some_and(|states| {
                    self.placement.iter().zip(&states).all(|(hosted, own)| {
                        hosted.iter().all(|&(p, _)| {
                            let p = p as usize;
                            !own[p].is_empty() && own[p] == states[OBSERVER][p]
                        })
                    })
                })
            },
            &self.c,
        );
        self.c.assert_no_divergence(phase);
    }
}

#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_cluster_adopts_its_layout_across_a_real_rolling_upgrade() {
    let Some(mut a) = Adoption::start("layout-adoption") else {
        return;
    };
    for (upgraded, id) in ADOPTION_ORDER.into_iter().enumerate() {
        let phase = format!("after upgrading node {id}");
        a.assert_no_layout(
            &ADOPTION_ORDER[..upgraded],
            &format!("before upgrading node {id}"),
        );
        a.restart(id, Bin::New, &phase);
    }
    let layout = a.await_adopted();

    // From now on the settings do not place anything (V4).
    a.c.env.push(("NANOBPMN_RF", "3"));
    a.c.env.push(("NANOBPMN_OBSERVERS", ""));
    for id in 0..a.c.members.len() {
        a.c.kill(id);
        a.c.start(id, Bin::New);
        wait_ready(&a.c, id);
        await_unmoved(
            &a.c,
            &a.placement,
            &format!("after restarting node {id} with other settings"),
        );
        assert_eq!(
            layout_file(&a.c, id).unwrap()["layout"],
            layout,
            "node {id}"
        );
    }
    a.finish("at the end");
}

/// #4848: every upgraded member is killed and restarted while others still run
/// the old release.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_layout_is_adopted_after_upgraded_members_crash_beside_old_ones() {
    interrupted_before_the_layout("layout-crash", Bin::New);
}

/// #4848: every upgraded member goes back to the old release before there is a
/// layout, and is upgraded again.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_layout_is_adopted_after_upgraded_members_ran_the_old_release_again() {
    interrupted_before_the_layout("layout-rollback", Bin::Old);
}

/// Upgrades the members in turn. Each one but the last is killed after its
/// upgrade, started on `then`, and left on the new release.
fn interrupted_before_the_layout(name: &str, then: Bin) {
    let Some(mut a) = Adoption::start(name) else {
        return;
    };
    let (last, others) = ADOPTION_ORDER.split_last().unwrap();
    for (before, &id) in others.iter().enumerate() {
        let upgraded = &others[..=before];
        a.restart(id, Bin::New, &format!("after upgrading node {id}"));
        let file = layout_file(&a.c, id).expect("an upgraded member has a layout file");

        let phase = format!("after restarting node {id} on {then:?}");
        a.restart(id, then, &phase);
        a.assert_no_layout(upgraded, &phase);
        if then == Bin::Old {
            let phase = format!("after upgrading node {id} again");
            a.restart(id, Bin::New, &phase);
            a.assert_no_layout(upgraded, &phase);
        }
        // Still the same data directory, so the record will name it.
        assert_eq!(layout_file(&a.c, id), Some(file), "node {id}");
    }
    a.assert_no_layout(others, "before the last upgrade");
    a.restart(*last, Bin::New, "after the last upgrade");
    a.finish("at the end");
}

/// #4848: while the first layout is agreed and committed, every member is killed
/// after each step it has written to its disk and told no other member about.
/// [`DEBUG_PARK_LAYOUT_ENV`] holds it there, so each kill hits its step.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_layout_is_adopted_although_every_member_crashes_at_every_step() {
    let Some(mut a) = Adoption::start("layout-steps") else {
        return;
    };
    // Nothing parks before the last member is upgraded: there is no record.
    a.c.env.push((DEBUG_PARK_LAYOUT_ENV, "1"));
    let (last, others) = ADOPTION_ORDER.split_last().unwrap();
    for &id in others {
        a.restart(id, Bin::New, &format!("after upgrading node {id}"));
    }
    a.assert_no_layout(others, "before the last upgrade");
    a.c.kill(*last);
    a.c.start(*last, Bin::New);

    let mut crashed = vec![Vec::new(); a.c.members.len()];
    let deadline = Instant::now() + Duration::from_secs(600);
    while crashed
        .iter()
        .any(|at| LAYOUT_MILESTONES.iter().any(|m| !at.contains(m)))
    {
        assert!(
            Instant::now() < deadline,
            "the members crashed only at {crashed:?}\n{}",
            tail(&a.c.all_logs())
        );
        for (id, at) in crashed.iter_mut().enumerate() {
            let log = strip_ansi(&a.c.log_of_boot(id, a.c.last_boot(id)));
            let Some(milestone) = parked_milestone(&log) else {
                assert!(a.c.running(id), "node {id} exited\n{}", tail(&log));
                continue;
            };
            eprintln!("[upgrade] node {id} is killed at {milestone:?}");
            a.c.kill(id);
            // A new leader may replace a "genesis" that was not committed. Then the
            // member gets there again.
            if !at.contains(&milestone) {
                at.push(milestone);
            }
            a.c.start(id, Bin::New);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    // No crash undid a step, or let a member skip one.
    for (id, at) in crashed.iter().enumerate() {
        assert_eq!(at, &LAYOUT_MILESTONES, "node {id}");
    }
    for id in 0..a.c.members.len() {
        wait_ready(&a.c, id);
    }
    a.finish("after the crashes");
}

/// The milestone at which the member that wrote `log` is parked.
fn parked_milestone(log: &str) -> Option<&'static str> {
    let (_, rest) = log.split_once(DEBUG_LAYOUT_PARKED_LINE)?;
    LAYOUT_MILESTONES
        .into_iter()
        .find(|m| rest.starts_with(&format!("{m} ")))
}

// ---------------------------------------------------------------------------
// #4880: a former leader rejoins a leader that runs a release without the
// snapshot refresh of #4854, in `leader-durable` mode.
// ---------------------------------------------------------------------------

/// `NANO_UPGRADE_FEATURE` of the #4880 scenarios. Not a capability: the CI
/// matrix pins the last release without the refresh.
const HAND_OFF_REJOIN_FEATURE: &str = "leader-durable-hand-off-rejoin";
/// A log message only a build with the refresh contains
/// (`RaftPartition::refresh_superseded_snapshot`).
const SNAPSHOT_REFRESH_MARK: &str = "cannot replace a snapshot from before a hand-off";
/// The partition that is handed off, and the node that owns it.
const HANDED_OFF: usize = 1;

/// The `/debug/raft` value `key` of [`HANDED_OFF`] on member `id`.
fn handed_off_row(c: &Cluster, id: usize, key: &str) -> Option<String> {
    let (200, body) = request(c.port(id), "GET", "/debug/raft", None)? else {
        return None;
    };
    let row = format!("partition={HANDED_OFF} ");
    let line = body.lines().find(|l| l.starts_with(&row))?;
    line.split_whitespace()
        .find_map(|kv| kv.strip_prefix(key)?.strip_prefix('='))
        .map(str::to_string)
}

fn leads_handed_off(c: &Cluster, id: usize) -> bool {
    handed_off_row(c, id, "state").as_deref() == Some("Leader")
}

/// Whether member `id` answers that it does not lead [`HANDED_OFF`]. No answer
/// is not enough: it could hide a leader.
fn says_it_does_not_lead_handed_off(c: &Cluster, id: usize) -> bool {
    handed_off_row(c, id, "state").is_some_and(|state| state != "Leader")
}

/// Waits until all members agree on every partition's leader and applied index.
///
/// In `leader-durable` mode a member that lags can take a partition over when
/// its leader stops, and confirmed work is lost (#4878). So every scenario here
/// calls this between its last write and the next kill.
fn await_caught_up(c: &Cluster, phase: &str) {
    await_caught_up_except(c, None, phase);
}

/// [`await_caught_up`], leaving out what member `refusing` holds of
/// [`HANDED_OFF`]: it has no copy while it refuses the leader's snapshot.
fn await_caught_up_except(c: &Cluster, refusing: Option<usize>, phase: &str) {
    wait_for(
        &format!("every member to catch up {phase}"),
        Duration::from_secs(120),
        || {
            let views: Option<Vec<_>> = (0..NODES).map(|id| raft_status(c, id)).collect();
            views.is_some_and(|views| {
                (0..PARTITIONS as usize).all(|p| {
                    let mut rows = (0..NODES)
                        .filter(|&id| p != HANDED_OFF || Some(id) != refusing)
                        .map(|id| views[id][p]);
                    rows.next().is_some_and(|first| {
                        first.0 >= 0 && first.1 >= 0 && rows.all(|row| row == first)
                    })
                })
            })
        },
        c,
    );
}

fn assert_all_active(c: &Cluster, keys: &[String]) {
    for key in keys {
        wait_for(
            &format!("instance {key} to be active"),
            Duration::from_secs(90),
            || (0..NODES).any(|id| instance_state(c, id, key) == Some("ACTIVE".into())),
            c,
        );
    }
}

/// A cluster whose former leader of [`HANDED_OFF`] runs this build and is
/// refusing the snapshot of the leader, which runs the old release.
struct RefusedRejoin {
    c: Cluster,
    /// The survivor that led during the owner's outage and handed back.
    former: usize,
    /// The third member, still on the old release.
    other: usize,
    keys: Vec<String>,
}

/// Builds [`RefusedRejoin`] and checks what holds during the refusal: the
/// former leader stays an empty follower, the old release alone leads, and
/// writes go on. `None` when another scenario is selected.
fn refused_rejoin(name: &str) -> Option<RefusedRejoin> {
    if feature() != HAND_OFF_REJOIN_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={HAND_OFF_REJOIN_FEATURE})",
            feature()
        );
        return None;
    }
    let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
    let new = std::fs::read(Bin::New.path()).expect("read the new binary");
    assert!(
        !binary_carries_feature(&old, SNAPSHOT_REFRESH_MARK)
            && binary_carries_feature(&new, SNAPSHOT_REFRESH_MARK),
        "harness precondition: only the new binary may refresh the snapshot"
    );

    let mut c = Cluster::new(name);
    c.env.extend([
        ("NANOBPMN_REPLICATION", "leader-durable"),
        // The old release hands a partition back only on request.
        ("NANOBPMN_RECLAIM_HANDOFF", "1"),
        // By default an idle leader takes a new snapshot within 10 s, which
        // ends the refusal. Here only the number of entries triggers one, so
        // the test decides when.
        ("NANOBPMN_RAFT_COMPACT_TICK_MS", "0"),
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "50"),
        ("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0"),
    ]);
    for id in 0..NODES {
        c.start(id, Bin::Old);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, 0);
    let mut keys = create_on_every_partition(&c, 0, "demo");
    await_caught_up(&c, "on the old release");

    c.kill(HANDED_OFF);
    let survivors = [0, 2];
    let mut former = None;
    wait_for(
        "a survivor to take the partition over",
        Duration::from_secs(90),
        || {
            former = survivors.into_iter().find(|&id| leads_handed_off(&c, id));
            former.is_some()
        },
        &c,
    );
    let former = former.unwrap();
    let other = if former == 0 { 2 } else { 0 };
    keys.extend(create_on_every_partition(&c, other, "demo"));

    c.start(HANDED_OFF, Bin::Old);
    wait_for(
        "the owner to get the partition back",
        Duration::from_secs(90),
        || leads_handed_off(&c, HANDED_OFF) && says_it_does_not_lead_handed_off(&c, former),
        &c,
    );
    let logged = c.log_of_boot(HANDED_OFF, c.last_boot(HANDED_OFF));
    assert!(
        logged.contains("leadership hand-off received"),
        "the owner must lead through a hand-off, not by promoting itself\n{}",
        tail(&logged)
    );
    await_caught_up(&c, "after the hand-off");
    let snapshot = handed_off_row(&c, HANDED_OFF, "snapshot").expect("the leader's snapshot");

    c.kill(former);
    c.start(former, Bin::New);
    wait_ready(&c, former);
    let rejected = format!("status 500 (partition {HANDED_OFF}, target {former})");
    wait_for(
        "the former leader to refuse the snapshot",
        Duration::from_secs(90),
        || {
            c.log_of_boot(HANDED_OFF, c.last_boot(HANDED_OFF))
                .lines()
                .any(|l| l.contains("failed to send snapshot") && l.contains(&rejected))
        },
        &c,
    );
    let until = Instant::now() + Duration::from_secs(15);
    while Instant::now() < until {
        assert!(
            says_it_does_not_lead_handed_off(&c, former),
            "the former leader does not answer, or leads beside node {HANDED_OFF}\n{}",
            tail(&c.all_logs())
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    keys.extend(create_on_every_partition(&c, other, "demo"));
    await_caught_up_except(&c, Some(former), "during the refusal");
    assert!(leads_handed_off(&c, HANDED_OFF));
    assert_eq!(
        handed_off_row(&c, HANDED_OFF, "snapshot"),
        Some(snapshot),
        "the old release must not have replaced its snapshot yet"
    );
    assert_eq!(
        handed_off_row(&c, former, "applied").as_deref(),
        Some("-1"),
        "the former leader must still be empty"
    );
    Some(RefusedRejoin {
        c,
        former,
        other,
        keys,
    })
}

/// The refusal ends without a restart, once the old leader takes a snapshot.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_former_leader_waits_for_a_new_snapshot_of_a_leader_without_the_refresh() {
    let Some(RefusedRejoin {
        c,
        former,
        other,
        mut keys,
    }) = refused_rejoin("hand-off-new-snapshot")
    else {
        return;
    };
    let deadline = Instant::now() + Duration::from_secs(300);
    while handed_off_row(&c, former, "applied").is_none_or(|a| a == "-1") {
        assert!(
            Instant::now() < deadline,
            "the former leader never rejoined\n{}",
            tail(&c.all_logs())
        );
        keys.extend(create_on_every_partition(&c, other, "demo"));
    }
    await_caught_up(&c, "after the leader's new snapshot");
    assert_same_engine_states(&c, "after the leader's new snapshot");
    assert!(leads_handed_off(&c, HANDED_OFF));
    assert_all_active(&c, &keys);
    c.assert_no_divergence("at the end");
}

/// The refusal ends when the leader is upgraded, and the roll can finish.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_former_leader_rejoins_once_the_leader_without_the_refresh_is_upgraded() {
    let Some(RefusedRejoin {
        mut c,
        other,
        mut keys,
        ..
    }) = refused_rejoin("hand-off-upgrade")
    else {
        return;
    };
    for id in [HANDED_OFF, other] {
        c.kill(id);
        c.start(id, Bin::New);
        wait_ready(&c, id);
        await_caught_up(&c, &format!("after upgrading node {id}"));
        keys.extend(create_on_every_partition(&c, id, "demo"));
        await_caught_up(&c, &format!("after the creates through node {id}"));
        assert_same_engine_states(&c, &format!("after upgrading node {id}"));
        assert_all_active(&c, &keys);
    }
    c.assert_no_divergence("at the end");
}

// ---------------------------------------------------------------------------
// #4995: a follower's first copy after a restart (#4878), beside members of a
// release that does not track it, in `leader-durable` mode.
// ---------------------------------------------------------------------------

/// `NANO_UPGRADE_FEATURE` of the #4995 scenarios. Not a capability: the CI
/// matrix pins the last release that does not track first copies.
const FIRST_COPY_FEATURE: &str = "leader-durable-first-copy";
/// Part of the reason only a build that tracks first copies gives.
const FIRST_COPY_MARK: &str = "first copy of it is not complete";
/// How a build names the lineage reports the gate decides on. Both must.
const LINEAGE_REPORTS: &str = "replica-lineage-v1";
/// The partition whose first copy is stopped, and the node that owns it.
const COPIED: usize = HANDED_OFF;
/// The follower that runs this build, and the one on the old release.
const COPYING: usize = 2;
const OLD_PEER: usize = 0;

/// Log entries member `id` holds of [`COPIED`].
fn copied_entries(c: &Cluster, id: usize) -> Option<u64> {
    let last: i64 = handed_off_row(c, id, "last_log")?.parse().ok()?;
    u64::try_from(last + 1).ok()
}

/// Entries of [`COPIED`] that member `id` has applied: all of them are committed.
fn applied_entries(c: &Cluster, id: usize) -> Option<u64> {
    let applied: i64 = handed_off_row(c, id, "applied")?.parse().ok()?;
    u64::try_from(applied + 1).ok()
}

/// The file with the limits of member `id`'s debug hook.
fn copy_limits(c: &Cluster, id: usize) -> PathBuf {
    c.root.join(format!("node{id}-copy-limits"))
}

/// A `leader-durable` cluster with the owner of [`COPIED`] on `owner` and the
/// others on the old release. `None` when another scenario is selected.
fn first_copy_cluster(name: &str, owner: Bin) -> Option<(Cluster, Vec<String>)> {
    if feature() != FIRST_COPY_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={FIRST_COPY_FEATURE})",
            feature()
        );
        return None;
    }
    let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
    let new = std::fs::read(Bin::New.path()).expect("read the new binary");
    assert!(
        !binary_carries_feature(&old, FIRST_COPY_MARK)
            && binary_carries_feature(&new, FIRST_COPY_MARK)
            && binary_carries_feature(&old, LINEAGE_REPORTS),
        "harness precondition: both report what they hold, only the new one tracks first copies"
    );
    let mut c = Cluster::new(name);
    c.env.extend([
        ("NANOBPMN_REPLICATION", "leader-durable"),
        // Keeps the whole log, so a first copy is made of entries.
        ("NANOBPMN_RAFT_COMPACT_TICK_MS", "0"),
    ]);
    for id in 0..NODES {
        c.start(id, if id == COPIED { owner } else { Bin::Old });
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    deploy_demo(&c, COPIED);
    let keys = create_on_every_partition(&c, COPIED, "demo");
    await_caught_up(&c, "after the first creates");
    assert!(leads_handed_off(&c, COPIED));
    Some((c, keys))
}

/// Restarts [`COPYING`] on this build with its copy of [`COPIED`] stopped after
/// `part` entries.
fn restart_with_part(c: &mut Cluster, part: u64) {
    c.kill(COPYING);
    std::fs::write(copy_limits(c, COPYING), format!("{COPIED}:{part}")).unwrap();
    c.start(COPYING, Bin::New);
    wait_for(
        &format!("node {COPYING} to follow the leader's lineage with {part} entries"),
        Duration::from_secs(90),
        // Until it knows whose lineage it copies, it ranks its copy below every
        // other, and the old release then leads from less. Its log may not
        // say so: the leader announces itself only to a member it finds unmatched.
        || {
            handed_off_row(c, COPYING, "lineage_epoch").is_some_and(|epoch| epoch != "-1")
                && copied_entries(c, COPYING) == Some(part)
        },
        c,
    );
}

/// Kills `also` and the owner. Waits until [`COPYING`] says that it does not lead
/// [`COPIED`] because it holds `part` entries of at least `all` and the owner is
/// silent, and that [`OLD_PEER`] told it `old_peer_said`, and checks that nobody
/// leads it, then and well past the takeover grace.
fn assert_waits_for_the_owner(
    c: &mut Cluster,
    also: Option<usize>,
    part: u64,
    all: u64,
    old_peer_said: &str,
) {
    // What it announced to the restarted node is its commit position, which lies
    // between `all`, applied before the restart, and the end of its log now.
    let at_most = copied_entries(c, COPIED).expect("the leader's log");
    for id in also.into_iter().chain([COPIED]) {
        c.kill(id);
    }
    let c = &*c;
    let no_leader = || {
        for id in (0..NODES).filter(|&id| c.members[id].child.is_some()) {
            assert!(
                says_it_does_not_lead_handed_off(c, id),
                "node {id} does not answer, or leads partition {COPIED}\n{}",
                tail(&c.all_logs())
            );
        }
    };
    let row = format!("partition={COPIED} node={COPYING} ");
    let held = format!("{FIRST_COPY_MARK} ({part} of ");
    let missing = format!(" log entries) and node {COPIED}, ");
    let told = format!("node {OLD_PEER} {old_peer_said}");
    let gives_reason = |l: &str| {
        let others = l.split_once("; the other replicas: ").map(|(_, said)| said);
        l.starts_with("lineage_gate=")
            && l.contains(&row)
            && others.is_some_and(|said| said.contains(&told))
            && l.split_once(&held)
                .and_then(|(_, rest)| rest.split_once(&missing))
                .and_then(|(of, _)| of.parse().ok())
                .is_some_and(|of: u64| (all..=at_most).contains(&of))
    };
    let says_why = || {
        request(c.port(COPYING), "GET", "/debug/raft", None)
            .is_some_and(|(_, body)| body.lines().any(gives_reason))
    };
    wait_for(
        "the reason why the partial copy does not lead",
        Duration::from_secs(90),
        || {
            no_leader();
            says_why()
        },
        c,
    );
    let until = Instant::now() + Duration::from_secs(15);
    while Instant::now() < until {
        no_leader();
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(says_why());
    assert_eq!(copied_entries(c, COPYING), Some(part));
}

/// The leader and the other follower run the old release. The upgraded
/// follower does not lead from part of its first copy; the old leader's
/// messages are enough for it to complete the copy, and then it may lead.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_follower_completes_its_first_copy_from_an_older_leader_before_it_leads() {
    let Some((mut c, mut keys)) = first_copy_cluster("first-copy-old-leader", Bin::Old) else {
        return;
    };
    let part = copied_entries(&c, COPIED).unwrap();
    keys.extend(create_on_every_partition(&c, COPIED, "demo"));
    await_caught_up(&c, "before the restart");
    let all = applied_entries(&c, COPIED).unwrap();
    assert!(part < all);

    restart_with_part(&mut c, part);
    // The old release takes over from any copy, so its follower is stopped too.
    assert_waits_for_the_owner(&mut c, Some(OLD_PEER), part, all, "does not answer");

    std::fs::remove_file(copy_limits(&c, COPYING)).unwrap();
    for id in [COPIED, OLD_PEER] {
        c.start(id, Bin::Old);
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    await_caught_up(&c, "after the older leader returned");
    assert!(leads_handed_off(&c, COPIED));
    assert_same_engine_states(&c, "after the first copy");

    c.kill(OLD_PEER);
    c.kill(COPIED);
    wait_for(
        "the follower with the complete copy to lead",
        Duration::from_secs(90),
        || leads_handed_off(&c, COPYING),
        &c,
    );
    for id in [COPIED, OLD_PEER] {
        c.start(id, Bin::Old);
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    await_caught_up(&c, "at the end");
    assert_same_engine_states(&c, "at the end");
    assert_all_active(&c, &keys);
    c.assert_no_divergence("at the end");
}

/// The old follower holds less than the upgraded one and does not say whether
/// it was ever complete. That is no reason to lead past the silent leader.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn an_older_peer_does_not_vouch_for_its_copy() {
    let Some((mut c, mut keys)) = first_copy_cluster("first-copy-old-peer", Bin::New) else {
        return;
    };
    // The old release has no hook, so the leader holds the entries back.
    let shorter = copied_entries(&c, COPIED).unwrap();
    std::fs::write(
        copy_limits(&c, COPIED),
        format!("{COPIED}/{OLD_PEER}:{shorter}"),
    )
    .unwrap();
    keys.extend(create_on_every_partition(&c, COPIED, "demo"));
    let part = copied_entries(&c, COPIED).unwrap();
    keys.extend(create_on_every_partition(&c, COPIED, "demo"));
    let all = applied_entries(&c, COPIED).unwrap();
    assert!(shorter < part && part < all);

    restart_with_part(&mut c, part);
    assert_eq!(copied_entries(&c, OLD_PEER), Some(shorter));
    // It decoded the old peer's report, so it is not only the silent owner that
    // makes it wait.
    let said = format!("holds {shorter} log entries of the same lineage, maybe only a part");
    assert_waits_for_the_owner(&mut c, None, part, all, &said);
    assert_eq!(copied_entries(&c, OLD_PEER), Some(shorter));

    for id in [COPIED, COPYING] {
        std::fs::remove_file(copy_limits(&c, id)).unwrap();
    }
    c.start(COPIED, Bin::New);
    wait_ready(&c, COPIED);
    wait_all_partitions_led(&c);
    await_caught_up(&c, "after the leader returned");
    assert!(leads_handed_off(&c, COPIED));
    assert_same_engine_states(&c, "at the end");
    assert_all_active(&c, &keys);
    c.assert_no_divergence("at the end");
}

// ---------------------------------------------------------------------------
// #4834: by-key instance reads through a gateway on this build, beside members
// of a release without `fenced-instance-read-v1` (#4706).
// ---------------------------------------------------------------------------

/// The capability a member advertises when it answers instance reads in the
/// owner's place, always from a leader-confirmed position. Not a latch.
const FENCED_READ_FEATURE: &str = "fenced-instance-read-v1";
/// The only voter on this build in these scenarios; all reads go through it.
const GATEWAY: usize = 1;
/// The owner whose partition the stall and the promotion scenario read.
const READ_OWNER: usize = 0;
/// The process whose instance is completed, and the one whose suspended
/// instance is resumed, while a member cannot follow.
const READ_COMPLETED: &str = "read_completed";
const READ_RESUMED: &str = "read_resumed";

/// Whether this lane runs the scenarios of [`FENCED_READ_FEATURE`]; checks the
/// two binaries when it does.
fn fenced_read_lane() -> bool {
    if feature() != FENCED_READ_FEATURE {
        eprintln!(
            "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
             NANO_UPGRADE_FEATURE={FENCED_READ_FEATURE})",
            feature()
        );
        return false;
    }
    assert_old_binary_predates_feature();
    let new = std::fs::read(Bin::New.path()).expect("read the new binary");
    assert!(binary_carries_feature(&new, FENCED_READ_FEATURE));
    true
}

/// Starts [`GATEWAY`] on this build and every other member on the old release.
fn start_beside_old_members(c: &mut Cluster) {
    let all = 0..c.members.len();
    for id in all.clone() {
        c.start(id, if id == GATEWAY { Bin::New } else { Bin::Old });
    }
    for id in all {
        wait_ready(c, id);
    }
    wait_all_partitions_led(c);
    for process in [READ_COMPLETED, READ_RESUMED] {
        let file = format!("{process}.bpmn");
        deploy_resource(c, GATEWAY, &file, &parked_bpmn(process));
    }
}

/// One active and one suspended instance of partition `p`.
struct ReadProbes {
    p: usize,
    completed: String,
    resumed: String,
}

impl ReadProbes {
    fn create(c: &Cluster, p: usize) -> Self {
        let on_p = |process: &str| {
            let keys = create_on_every_partition(c, GATEWAY, process);
            keys.into_iter()
                .find(|k| nanobpmn_engine_core::partition_of(k.parse::<u64>().unwrap()) == p as u64)
                .expect("an instance on every partition")
        };
        let probes = Self {
            p,
            completed: on_p(READ_COMPLETED),
            resumed: on_p(READ_RESUMED),
        };
        command_until_accepted(c, GATEWAY, &probes.path("suspension"));
        wait_for(
            "the owner to project the suspension",
            Duration::from_secs(60),
            || instance_state(c, GATEWAY, &probes.resumed).as_deref() == Some("SUSPENDED"),
            c,
        );
        probes
    }

    fn path(&self, command: &str) -> String {
        format!("/v2/process-instances/{}/{command}", self.resumed)
    }

    /// Resumes the one and completes the other, both acknowledged by `via`.
    fn change(&self, c: &Cluster, via: usize) {
        command_until_accepted(c, via, &self.path("resumption"));
        let body = format!(
            r#"{{"type":"{READ_COMPLETED}-work","worker":"upgrade-harness","timeout":10000,"maxJobsToActivate":32,"requestTimeout":250}}"#
        );
        wait_for(
            &format!("the job of instance {} to complete", self.completed),
            Duration::from_secs(90),
            || {
                let Some((200, answer)) = post(c, via, "/v2/jobs/activation", &body) else {
                    return false;
                };
                let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
                let jobs = answer["jobs"].as_array().unwrap();
                let Some(job) = jobs
                    .iter()
                    .find(|j| j["processInstanceKey"] == self.completed.as_str())
                else {
                    return false;
                };
                let path = format!("/v2/jobs/{}/completion", job["jobKey"].as_str().unwrap());
                matches!(post(c, via, &path, r#"{"variables":{}}"#), Some((204, _)))
            },
            c,
        );
    }

    /// The instances with the state each has after [`change`](Self::change).
    fn expected(&self) -> [(&str, &str); 2] {
        [(&self.completed, "COMPLETED"), (&self.resumed, "ACTIVE")]
    }

    /// Reads both instances once through [`GATEWAY`]: whether each was
    /// answered. Any answer but the acknowledged state or a retryable 503
    /// (a stale state, a 404) fails the test.
    fn read(&self, c: &Cluster, phase: &str) -> [bool; 2] {
        self.expected().map(|(key, want)| {
            let path = format!("/v2/process-instances/{key}");
            match request(c.port(GATEWAY), "GET", &path, None) {
                Some((200, body)) => {
                    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
                    assert_eq!(v["state"], want, "{phase}: stale answer for {key}: {body}");
                    true
                }
                Some((503, _)) => false,
                other => panic!(
                    "{phase}: instance {key} ({want}) answered {other:?}\n{}",
                    tail(&c.all_logs())
                ),
            }
        })
    }

    /// Reads until both instances are answered, then a while longer.
    fn await_current(&self, c: &Cluster, phase: &str) {
        wait_for(
            &format!("current answers {phase}"),
            Duration::from_secs(90),
            || self.read(c, phase) == [true, true],
            c,
        );
        for _ in 0..20 {
            self.read(c, phase);
        }
        // Only the owner can tell that a key does not exist.
        let absent = nanobpmn_engine_core::compose_key(self.p as u64, 1 << 40);
        let path = format!("/v2/process-instances/{absent}");
        let answer = request(c.port(GATEWAY), "GET", &path, None);
        assert!(
            matches!(answer, Some((503, _))),
            "{phase}: absent key {absent} answered {answer:?}"
        );
    }

    /// With every voter back: each is at the same position and answers both
    /// instances with their acknowledged states. (`assert_same_engine_states`
    /// does not fit: each member evicts a finished instance, and its finished
    /// jobs, on its own.)
    fn await_same_on_every_voter(&self, c: &Cluster) {
        await_same_position(c, &[0, 1, 2], self.p);
        for id in 0..NODES {
            for (key, want) in self.expected() {
                wait_for(
                    &format!("node {id} to serve {key} as {want}"),
                    Duration::from_secs(90),
                    || instance_state(c, id, key).as_deref() == Some(want),
                    c,
                );
            }
        }
    }

    /// Reads for several seconds, in which no answer may be given at all.
    fn assert_unavailable(&self, c: &Cluster, phase: &str) {
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until {
            assert_eq!(
                self.read(c, phase),
                [false, false],
                "{phase}: a member that must not be asked, or cannot confirm its state, answered"
            );
        }
    }
}

/// Posts an instance command through `via` until it is acknowledged.
fn command_until_accepted(c: &Cluster, via: usize, path: &str) {
    wait_for(
        &format!("{path} through node {via}"),
        Duration::from_secs(90),
        || matches!(post(c, via, path, "{}"), Some((204, _))),
        c,
    );
}

/// `(leader, applied)` of partition `p` as member `id` reports it.
fn read_partition_row(c: &Cluster, id: usize, p: usize) -> Option<(i128, i128)> {
    raft_status(c, id)?.get(p).copied()
}

/// Waits until `members` report the same leader and applied index for `p`.
fn await_same_position(c: &Cluster, members: &[usize], p: usize) {
    wait_for(
        &format!("nodes {members:?} to agree on partition {p}"),
        Duration::from_secs(120),
        || {
            let mut rows = members.iter().map(|&id| read_partition_row(c, id, p));
            rows.next()
                .flatten()
                .is_some_and(|first| first.0 >= 0 && rows.all(|row| row == Some(first)))
        },
        c,
    );
}

/// The switch of [`DEBUG_STALL_CORE_ENV`] for [`GATEWAY`]'s member of
/// [`READ_OWNER`]'s partition. The old release ignores it.
struct CoreStall(PathBuf);

impl CoreStall {
    /// Arms every later boot; nothing stalls before [`stall`](Self::stall).
    fn arm(c: &mut Cluster) -> Self {
        let file = c.root.join("stalled-cores");
        let value = Box::leak(file.display().to_string().into_boxed_str());
        c.env.push((DEBUG_STALL_CORE_ENV, value));
        Self(file)
    }

    fn await_line(c: &Cluster, line: &str) {
        let line = format!("{line} partition={READ_OWNER}");
        wait_for(
            &format!("node {GATEWAY} to log {line:?}"),
            Duration::from_secs(60),
            || strip_ansi(&c.log_of_boot(GATEWAY, c.last_boot(GATEWAY))).contains(&line),
            c,
        );
    }

    fn stall(&self, c: &Cluster) {
        std::fs::write(&self.0, READ_OWNER.to_string()).unwrap();
        Self::await_line(c, DEBUG_CORE_STALLED_LINE);
    }

    fn release(&self, c: &Cluster) {
        std::fs::remove_file(&self.0).unwrap();
        Self::await_line(c, DEBUG_CORE_RELEASED_LINE);
    }
}

/// The projecting owner, on the old release, stops. The gateway and one old
/// member survive. A completion and a resumption acknowledged after that are
/// read as such or answered 503. Runs once per old owner.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_gateway_beside_an_old_survivor_reads_current_instances_while_the_owner_is_down() {
    if !fenced_read_lane() {
        return;
    }
    let mut c = Cluster::new("fenced-read-owner-down");
    start_beside_old_members(&mut c);
    for owner in [0, 2] {
        let probes = ReadProbes::create(&c, owner);
        await_same_position(&c, &[0, 1, 2], owner);
        kill_and_await_reelection(&mut c, owner);
        probes.change(&c, GATEWAY);
        probes.await_current(&c, &format!("with owner {owner} down"));

        c.start(owner, Bin::Old);
        wait_ready(&c, owner);
        probes.await_same_on_every_voter(&c);
    }
    c.assert_no_divergence("at the end");
}

/// The gateway's Raft core stalls as a follower, so it misses a completion and
/// a resumption the old members commit. With the owner stopped as well, it
/// must not answer from its outdated engine. Once released it catches up from
/// the old member and answers again.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_stalled_follower_beside_old_members_answers_only_after_it_caught_up() {
    if !fenced_read_lane() {
        return;
    }
    let mut c = Cluster::new("fenced-read-stall");
    let core = CoreStall::arm(&mut c);
    start_beside_old_members(&mut c);
    let probes = ReadProbes::create(&c, READ_OWNER);
    if partition_leader(&c, READ_OWNER as u64) == Some(GATEWAY) {
        kill_and_await_reelection(&mut c, GATEWAY);
        c.start(GATEWAY, Bin::New);
        wait_ready(&c, GATEWAY);
    }
    await_same_position(&c, &[0, 1, 2], READ_OWNER);
    assert_ne!(
        partition_leader(&c, READ_OWNER as u64),
        Some(GATEWAY),
        "the gateway must follow"
    );

    core.stall(&c);
    let old_survivor = 2;
    let applied = |c: &Cluster, id| read_partition_row(c, id, READ_OWNER).map(|row| row.1);
    let before = applied(&c, GATEWAY).expect("the gateway reports its position");
    probes.change(&c, old_survivor);
    wait_for(
        "the old survivor to apply the changes",
        Duration::from_secs(60),
        || applied(&c, old_survivor).is_some_and(|now| now > before),
        &c,
    );
    c.kill(READ_OWNER);
    probes.assert_unavailable(&c, "with a stalled core and the owner down");
    assert_eq!(
        applied(&c, GATEWAY),
        Some(before),
        "the stalled core must not have applied anything"
    );

    core.release(&c);
    probes.await_current(&c, "after the core was released");
    await_same_position(&c, &[GATEWAY, old_survivor], READ_OWNER);

    c.start(READ_OWNER, Bin::Old);
    wait_ready(&c, READ_OWNER);
    probes.await_same_on_every_voter(&c);
    c.assert_no_divergence("at the end");
}

/// An observer on the old release is promoted after every voter was lost, and
/// the gateway rejoins it while the owner stays down. The observer would
/// answer an instance read from its projection, which proves nothing about
/// freshness, so the gateway must not ask it: while its own member is stalled
/// it answers 503, although the observer itself serves both instances.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn a_gateway_never_asks_a_promoted_observer_on_the_old_release() {
    if !fenced_read_lane() {
        return;
    }
    let mut c = Cluster::with_observer("fenced-read-observer");
    let core = CoreStall::arm(&mut c);
    start_beside_old_members(&mut c);
    let probes = ReadProbes::create(&c, READ_OWNER);
    await_same_position(&c, &[0, 1, 2, OBSERVER], READ_OWNER);

    for id in 0..NODES {
        c.kill(id);
    }
    promote_observer(&c);
    c.start(GATEWAY, Bin::New);
    wait_ready(&c, GATEWAY);
    await_same_position(&c, &[GATEWAY, OBSERVER], READ_OWNER);
    assert_eq!(
        partition_leader_seen_by(&c, &[GATEWAY], READ_OWNER as u64),
        Some(OBSERVER)
    );
    wait_for(
        "the gateway to answer from its own member",
        Duration::from_secs(60),
        || instance_state(&c, GATEWAY, &probes.completed).as_deref() == Some("ACTIVE"),
        &c,
    );

    core.stall(&c);
    probes.change(&c, OBSERVER);
    for (key, want) in probes.expected() {
        wait_for(
            &format!("the observer itself to serve {key} as {want}"),
            Duration::from_secs(60),
            || instance_state(&c, OBSERVER, key).as_deref() == Some(want),
            &c,
        );
    }
    probes.assert_unavailable(&c, "with only an old promoted observer to ask");

    core.release(&c);
    probes.await_current(&c, "after the core was released");
    c.assert_no_divergence("at the end");
}

// ---------------------------------------------------------------------------
// #4700: a signal broadcast whose first partition commits only after the
// originator gave up on it, between an old and an upgraded member.
// ---------------------------------------------------------------------------

/// `NANO_UPGRADE_FEATURE` of the #4700 scenarios. Not a capability: the CI
/// matrix pins the last release without the background delivery (#4575).
const SLOW_BROADCAST_FEATURE: &str = "signal-broadcast-slow-commit";
/// Logged by a member that finished a broadcast in the background; only a
/// build with that delivery contains it (`continue_signal_broadcast`).
const BACKGROUND_DELIVERY_MARK: &str =
    "signal broadcast completed here after its client was answered";
const SLOW_BROADCAST_PROCESS: &str = "upg_slow_broadcast";
const SLOW_BROADCAST_SIGNAL: &str = "upg-slow-broadcast";
/// The owner, and so the leader, of partition 0: the first one a broadcast
/// reaches when its originator leads none.
const FIRST_LEADER: usize = 0;

/// `start -> hold(service) -> end`, with a non-interrupting signal boundary on
/// `hold` that leads to the service task `noted`. The instance stays
/// subscribed, so every delivery adds one job, a repeated one too.
fn slow_broadcast_bpmn() -> String {
    let id = SLOW_BROADCAST_PROCESS;
    let signal = SLOW_BROADCAST_SIGNAL;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:signal id="sig" name="{signal}" />
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="hold"><bpmn:extensionElements><zeebe:taskDefinition type="{id}-hold" /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:boundaryEvent id="signalled" attachedToRef="hold" cancelActivity="false"><bpmn:outgoing>f3</bpmn:outgoing><bpmn:signalEventDefinition signalRef="sig" /></bpmn:boundaryEvent>
    <bpmn:serviceTask id="noted"><bpmn:extensionElements><zeebe:taskDefinition type="{id}-noted" /></bpmn:extensionElements><bpmn:incoming>f3</bpmn:incoming><bpmn:outgoing>f4</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:endEvent id="noted_end"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="hold" />
    <bpmn:sequenceFlow id="f2" sourceRef="hold" targetRef="end" />
    <bpmn:sequenceFlow id="f3" sourceRef="signalled" targetRef="noted" />
    <bpmn:sequenceFlow id="f4" sourceRef="noted" targetRef="noted_end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="hold_di" bpmnElement="hold"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="340" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="signalled_di" bpmnElement="signalled"><dc:Bounds x="222" y="140" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="noted_di" bpmnElement="noted"><dc:Bounds x="290" y="200" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="noted_end_di" bpmnElement="noted_end"><dc:Bounds x="440" y="222" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="340" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f3_di" bpmnElement="f3"><di:waypoint x="240" y="176" /><di:waypoint x="240" y="240" /><di:waypoint x="290" y="240" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f4_di" bpmnElement="f4"><di:waypoint x="390" y="240" /><di:waypoint x="440" y="240" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Holds back the Raft answers of the members it stands in front of
/// ([`RaftAnswerGate::front`]). A leader that needs them cannot commit, while
/// its followers still get its entries and every other connection works.
#[derive(Clone, Default)]
struct RaftAnswerGate(std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);

impl RaftAnswerGate {
    fn set_held(&self, held: bool) {
        let (flag, changed) = &*self.0;
        *flag.lock().unwrap() = held;
        changed.notify_all();
    }

    fn wait_open(&self) {
        let (flag, changed) = &*self.0;
        drop(changed.wait_while(flag.lock().unwrap(), |held| *held));
    }

    /// Relays `[::1]` to `127.0.0.1` on the internal cluster port of the member
    /// on `port`, and returns the URL that makes peers dial the relay. The
    /// member itself listens on `127.0.0.1` only, so both can use the port that
    /// is derived from its `NANOBPMN_NODES` entry, and all members get the same
    /// list.
    fn front(&self, port: u16) -> String {
        let internal = ports::internal_port(port);
        // port-owner: the accept thread, until the process exits. The port is
        // leased to the cluster.
        let listener = std::net::TcpListener::bind(("::1", internal)).expect("bind the relay");
        let gate = self.clone();
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let gate = gate.clone();
                std::thread::spawn(move || gate.relay(client, internal));
            }
        });
        format!("http://[::1]:{port}")
    }

    fn relay(&self, mut client: TcpStream, internal: u16) -> Option<()> {
        // A member that is down: closing `client` tells the dialler.
        let mut server = TcpStream::connect(("127.0.0.1", internal)).ok()?;
        // The request line says whether this is a Raft connection.
        let mut line = Vec::new();
        while line.last() != Some(&b'\n') {
            let mut byte = [0];
            client.read_exact(&mut byte).ok()?;
            line.push(byte[0]);
        }
        server.write_all(&line).ok()?;
        let raft = String::from_utf8_lossy(&line).contains("raft=1");

        let (mut requests, mut to_server) = (client.try_clone().ok()?, server.try_clone().ok()?);
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut requests, &mut to_server);
            let _ = to_server.shutdown(std::net::Shutdown::Both);
        });
        let mut buf = vec![0; 64 << 10];
        while let Ok(n @ 1..) = server.read(&mut buf) {
            if raft {
                self.wait_open();
            }
            if client.write_all(&buf[..n]).is_err() {
                break;
            }
        }
        client.shutdown(std::net::Shutdown::Both).ok()
    }
}

/// Waits until every member sees each partition led by its owner.
fn await_owners_lead(c: &Cluster) {
    wait_for(
        "every partition to be led by its owner",
        c.through_elections(Duration::from_secs(120)),
        || {
            (0..c.members.len()).all(|id| {
                raft_status(c, id)
                    .is_some_and(|s| s.iter().enumerate().all(|(p, r)| r.0 == p as i128))
            })
        },
        c,
    );
}

/// Whether partition 0's leader, by its log, is done registering the observer,
/// the last entry a boot writes. The boot waits for its peers first, so this can
/// follow the first commits by seconds. It gives up when the node does not lead
/// within 30 s, as after a refused first campaign under [`SLOW_ELECTIONS`]: the
/// observer is a learner since the first boot then, and nothing more is written.
fn observer_registration_ended(log: &str) -> bool {
    [
        format!("raft: node {FIRST_LEADER} added node {OBSERVER} as a learner for partition 0"),
        format!(
            "raft: node {FIRST_LEADER} could not add node {OBSERVER} as a learner for partition 0 \
             at bootstrap"
        ),
    ]
    .iter()
    .any(|end| log.contains(end))
}

/// The failed run: node 0 won its second election 34 s after its start, when the
/// boot had given up, and the scenario waited for "added" until its deadline.
#[test]
fn a_boot_that_gave_up_registering_the_observer_has_ended() {
    let retry = "raft: add_learner node 3 for partition 0 failed (attempt 19): add_learner(3): \
                 has to forward request to: None, None; retrying";
    assert!(!observer_registration_ended(retry));
    assert!(observer_registration_ended(
        "raft: node 0 could not add node 3 as a learner for partition 0 at bootstrap; the \
         recovery tick will reconcile it"
    ));
    assert!(observer_registration_ended(
        "raft: node 0 added node 3 as a learner for partition 0"
    ));
    assert!(!observer_registration_ended(
        "raft: node 0 added node 3 as a learner for partition 1"
    ));
}

/// How long a leader's log must not grow to count as idle: several of its
/// 500 ms clock ticks, each of which proposes what is still due.
const QUIET_LOG: Duration = Duration::from_secs(3);

/// Tells when a leader's log stopped growing with every entry applied.
#[derive(Default)]
struct QuietLog(Option<(i128, Instant)>);

impl QuietLog {
    /// Whether the log has ended at `end`, fully applied, for [`QUIET_LOG`].
    fn observe(&mut self, now: Instant, end: i128, applied: Option<i128>) -> bool {
        if applied != Some(end) {
            self.0 = None;
            return false;
        }
        match self.0 {
            Some((seen, since)) if seen == end => now.duration_since(since) >= QUIET_LOG,
            _ => {
                self.0 = Some((end, now));
                false
            }
        }
    }
}

/// Waits until partition 0's leader has written what it proposes by itself after
/// a start, and `booted` holds. Members that merely agree on what they applied do
/// not show that: the leader may just have proposed the next entry.
fn await_idle_partition_0(c: &Cluster, booted: impl Fn() -> bool) {
    let mut quiet = QuietLog::default();
    wait_for(
        "partition 0's leader to finish its start-up writes",
        Duration::from_secs(90),
        || {
            let end = held_log_ends(&c.members[FIRST_LEADER].data)[0];
            let applied = raft_status(c, FIRST_LEADER).map(|s| s[0].1);
            quiet.observe(Instant::now(), end, applied) && booted()
        },
        c,
    );
}

/// The failed run: entry 7 was still uncommitted when the answers were held,
/// and the boot wrote entry 8 a second later.
#[test]
fn a_leader_is_idle_only_after_its_log_stopped_growing() {
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    let mut quiet = QuietLog::default();
    assert!(!quiet.observe(at(0), 6, Some(6)));
    // An uncommitted entry, however long it stays.
    assert!(!quiet.observe(at(1), 7, Some(6)));
    assert!(!quiet.observe(at(9), 7, Some(6)));
    // Applied: the wait starts anew, and again for the next entry.
    assert!(!quiet.observe(at(10), 7, Some(7)));
    assert!(!quiet.observe(at(12), 8, Some(8)));
    assert!(!quiet.observe(at(14), 8, Some(8)));
    // No answer from the member proves nothing.
    assert!(!quiet.observe(at(15), 8, None));
    assert!(!quiet.observe(at(16), 8, Some(8)));
    assert!(quiet.observe(at(19), 8, Some(8)));
}

/// Three voters and an observer, one of which runs this build. The observer
/// leads no partition, so a broadcast through it knows no signal key before
/// partition 0, led by [`FIRST_LEADER`], answered.
struct SlowBroadcast {
    c: Cluster,
    gate: RaftAnswerGate,
    /// Waiting instances per partition.
    waiters: Vec<usize>,
}

impl SlowBroadcast {
    /// Starts the cluster on the old release and upgrades `upgraded`. `None`
    /// when another scenario is selected.
    fn start(name: &str, upgraded: usize) -> Option<Self> {
        if feature() != SLOW_BROADCAST_FEATURE {
            eprintln!(
                "[upgrade] skipped: NANO_UPGRADE_FEATURE={} (this scenario needs \
                 NANO_UPGRADE_FEATURE={SLOW_BROADCAST_FEATURE})",
                feature()
            );
            return None;
        }
        let old = std::fs::read(Bin::Old.path()).expect("read the old binary");
        let new = std::fs::read(Bin::New.path()).expect("read the new binary");
        assert!(
            !binary_carries_feature(&old, BACKGROUND_DELIVERY_MARK)
                && binary_carries_feature(&new, BACKGROUND_DELIVERY_MARK),
            "harness precondition: only the new binary may finish a broadcast in the background"
        );

        let mut c = Cluster::with_observer(name);
        let gate = RaftAnswerGate::default();
        // The followers of partition 0. Partitions 1 and 2 still commit while
        // their answers are held: node 0 answers their leaders directly.
        c.nodes = (0..c.members.len())
            .map(|id| match id {
                1 | 2 => gate.front(c.port(id)),
                _ => format!("http://127.0.0.1:{}", c.port(id)),
            })
            .collect::<Vec<_>>()
            .join(",");
        // The leader repeats an unanswered append only after its deadline. No
        // follower may start an election meanwhile.
        c.env.extend(SLOW_ELECTIONS);
        for id in 0..c.members.len() {
            c.start(id, Bin::Old);
        }
        for id in 0..c.members.len() {
            wait_ready(&c, id);
        }
        wait_all_partitions_led(&c);
        deploy_resource(&c, OBSERVER, "slow.bpmn", &slow_broadcast_bpmn());
        c.kill(upgraded);
        c.start(upgraded, Bin::New);
        wait_ready(&c, upgraded);
        // A restarted openraft 0.10 leader stands for election, which members on
        // openraft 0.9 refuse until its old lease ends (an election timeout).
        // Until then the observer still names it as the leader, so ask everyone.
        await_owners_lead(&c);
        // Creating through the observer also proves that it reaches every leader
        // again. While its circuit breaker for a restarted one is open, a
        // broadcast skips partition 0 and gets its key from another partition.
        let mut waiters = vec![0; PARTITIONS as usize];
        for key in create_on_every_partition(&c, OBSERVER, SLOW_BROADCAST_PROCESS) {
            let key = key.parse::<u64>().unwrap();
            waiters[nanobpmn_engine_core::partition_of(key) as usize] += 1;
        }
        let s = Self { c, gate, waiters };
        await_owners_lead(&s.c);
        s.await_deliveries("before the broadcast", |d| d == [0, 0, 0]);
        s.await_idle_leader();
        Some(s)
    }

    /// A broadcast that finds a start-up write uncommitted when the answers are
    /// held stays queued behind it and is never logged.
    fn await_idle_leader(&self) {
        let c = &self.c;
        await_idle_partition_0(c, || {
            observer_registration_ended(&c.log_of_boot(FIRST_LEADER, c.last_boot(FIRST_LEADER)))
        });
    }

    fn broadcast(&self) -> (u16, String) {
        let body = format!(r#"{{"signalName":"{SLOW_BROADCAST_SIGNAL}"}}"#);
        let answer = request_within(
            Duration::from_secs(60),
            self.c.port(OBSERVER),
            "POST",
            "/v2/signals/broadcast",
            Some(&body),
        );
        eprintln!("[upgrade] signal broadcast answered {answer:?}");
        answer.expect("the originator answers the broadcast")
    }

    /// Per partition, how many broadcasts member `id` delivered to the waiting
    /// instances: each has its `hold` job and one job per delivery.
    fn deliveries(&self, id: usize) -> Option<Vec<usize>> {
        let states = engine_states(&self.c, id)?;
        states
            .iter()
            .zip(&self.waiters)
            .map(|(state, &waiting)| {
                let jobs = state.split_once(" jobs=")?.1;
                let counts: std::collections::BTreeMap<String, usize> =
                    serde_json::from_str(jobs).ok()?;
                let delivered = counts.values().sum::<usize>().checked_sub(waiting)?;
                assert_eq!(
                    delivered % waiting,
                    0,
                    "node {id}: a partial delivery: {state}"
                );
                Some(delivered / waiting)
            })
            .collect()
    }

    /// Waits until every member counts the same deliveries and `want` holds.
    fn await_deliveries(&self, phase: &str, want: impl Fn(&[usize]) -> bool) -> Vec<usize> {
        let mut views = Vec::new();
        let agreed = holds_within(Duration::from_secs(90), || {
            views = (0..self.c.members.len())
                .map(|id| self.deliveries(id))
                .collect();
            views.windows(2).all(|w| w[0] == w[1]) && views[0].as_deref().is_some_and(&want)
        });
        assert!(
            agreed,
            "{phase}: unexpected deliveries per member and partition: {views:?}\n{}\n{}",
            progress_diagnostics(&self.c),
            tail(&self.c.all_logs())
        );
        views.remove(0).unwrap()
    }

    /// The signal key of every broadcast in partition `p`'s Raft log on its
    /// leader. `None` is the one that mints the key.
    fn logged(&self, p: usize) -> Vec<Option<u64>> {
        raft_batches(&self.c.members[p].data, p as u64)
            .iter()
            .flat_map(|(_, batch)| batch["items"].as_array().cloned().unwrap_or_default())
            .filter(|item| item.to_string().contains(SIGNAL_COMMAND))
            .map(|item| {
                // A release with call-tree commands logs it under its own field.
                let command = ["command", "call_tree_command"]
                    .into_iter()
                    .map(|field| &item[field]["BroadcastSignal"])
                    .find(|command| command.is_object())
                    .unwrap_or_else(|| panic!("unknown shape of a logged item: {item}"));
                command["signal_key"].as_u64()
            })
            .collect()
    }

    /// Broadcasts while partition 0 cannot commit, checks that the originator
    /// answers without its outcome, and only then lets it commit.
    fn broadcast_past_the_bound(&self) {
        self.gate.set_held(true);
        let (status, body) = self.broadcast();
        assert!(
            status >= 500,
            "the outcome of partition 0 cannot be known yet: {status} {body}"
        );
        // Written on the leader, applied nowhere: this entry commits late.
        wait_for(
            "partition 0's leader to log the broadcast",
            Duration::from_secs(10),
            || self.logged(0) == [None],
            &self.c,
        );
        for id in 0..self.c.members.len() {
            assert_eq!(self.deliveries(id), Some(vec![0; 3]), "node {id}, held");
        }
        assert!(self.logged(1).is_empty() && self.logged(2).is_empty());
        self.gate.set_held(false);
    }

    /// A second broadcast, with nothing held back, reaches every partition
    /// once more. It also bounds the wait for a late duplicate of the first.
    fn finish(self, first: &[usize]) {
        let c = &self.c;
        await_owners_lead(c);
        let (status, body) = self.broadcast();
        assert_eq!(status, 200, "{body}");
        let want: Vec<usize> = first.iter().map(|d| d + 1).collect();
        self.await_deliveries("after a second broadcast", |d| d == want);
        await_caught_up(c, "after the second broadcast");
        for (p, &want) in want.iter().enumerate() {
            let keys = self.logged(p);
            assert_eq!(keys.len(), want, "partition {p} logged {keys:?}");
            if p > 0 {
                let distinct: std::collections::BTreeSet<_> = keys.iter().flatten().collect();
                assert_eq!(distinct.len(), want, "partition {p} logged {keys:?}");
            }
        }
        self.await_deliveries("at the end", |d| d == want);
        assert_same_engine_states(c, "at the end");
        c.assert_no_divergence("at the end");
    }
}

/// The old originator stops at the unknown outcome of partition 0. Its upgraded
/// leader delivers the signal to the other partitions once it committed, and
/// every partition gets it exactly once.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn an_upgraded_leader_finishes_the_broadcast_of_an_old_originator() {
    let Some(s) = SlowBroadcast::start("slow-broadcast-old-origin", FIRST_LEADER) else {
        return;
    };
    s.broadcast_past_the_bound();
    let delivered = s.await_deliveries("after the late commit", |d| d == [1, 1, 1]);
    wait_for(
        "the upgraded leader to end the broadcast",
        Duration::from_secs(90),
        || {
            s.c.log_of_boot(FIRST_LEADER, s.c.last_boot(FIRST_LEADER))
                .contains(BACKGROUND_DELIVERY_MARK)
        },
        &s.c,
    );
    // One broadcast has one key, the one partition 0 minted.
    assert_eq!(s.logged(1), s.logged(2));
    assert!(s.logged(1)[0].is_some());
    s.finish(&delivered);
}

/// The upgraded originator gets no key from the old leader of partition 0, and
/// that leader does not finish the broadcast. The other partitions may stay
/// without the signal, as before #4575, but none gets it twice.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN; run via scripts/upgrade-harness.sh"]
fn an_old_leader_with_a_slow_commit_never_doubles_an_upgraded_originators_broadcast() {
    let Some(s) = SlowBroadcast::start("slow-broadcast-new-origin", OBSERVER) else {
        return;
    };
    s.broadcast_past_the_bound();
    let delivered = s.await_deliveries("after the late commit", |d| {
        d[0] == 1 && d.iter().all(|&n| n <= 1)
    });
    s.finish(&delivered);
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
        assert_restarted_matches_prefix(&c, id, Some(&mut keys));
        c.assert_no_divergence(&format!("after upgrading node {id}"));
    }

    // Fully upgraded: crash a member, keep writing, bring it back.
    kill_and_await_reelection(&mut c, 1);
    keys.extend(create_instances(&c, 0, 4));
    c.start(1, Bin::New);
    wait_ready(&c, 1);
    wait_all_partitions_led(&c);
    assert_visible_everywhere(&mut c, &keys);
    assert_restarted_matches_prefix(&c, 1, Some(&mut keys));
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
        assert_restarted_matches_prefix(&c, victim, Some(&mut keys));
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
