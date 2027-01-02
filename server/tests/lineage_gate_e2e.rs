//! Acknowledged, replicated work survives restarts and lost disks in
//! `leader-durable` mode (#4684), on real server processes with the default
//! settings of that mode. The three sequences are the ones the issue lost work
//! in:
//!
//! - **A** a promoted survivor restarts while the owner is still down;
//! - **B** the owner loses its disk and returns before a survivor took over;
//! - **C** two nodes lose their disks and start before the last one does.
//!
//! And the full stop of #4854: only the disk of the node that led a partition
//! holds it, so without that node the partition waits, and says for whom. Those
//! tests shorten one wait of the boot (`SHORT_SETTLE`).
//!
//! And a leader lost during the first copy after a restart (#4878, #4995): a
//! debug hook stops each follower's copy after a given number of log entries.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/leader_durable_cluster.rs"]
mod leader_durable_cluster;
#[path = "support/ports.rs"]
mod ports;
mod server_guard;

use std::time::{Duration, Instant};

use leader_durable_cluster::*;

/// ~3 s without a leader before a survivor takes over.
const GRACE_TICKS: u32 = 6;

fn booted(keys: &mut Vec<u64>) -> Cluster {
    booted_with(&[], keys)
}

fn booted_with(env: &[(&'static str, &'static str)], keys: &mut Vec<u64>) -> Cluster {
    let mut c = Cluster::new(GRACE_TICKS, env);
    for id in 0..NODES {
        c.start(id);
    }
    wait_leads(&c, OWNER, "the owner to lead its partition at boot");
    deploy_demo(&c, 0);
    ack_creates_on_p(&c, OWNER, "boot", keys);
    // Replication is asynchronous in this mode (ADR 0003): only replicated
    // work is promised to survive the loss of a node.
    wait_caught_up(&c, OWNER, "boot");
    c
}

/// The owner leads again, nothing acknowledged is gone, and writes go on.
fn assert_whole(c: &mut Cluster, keys: &mut Vec<u64>) {
    wait_leads(c, OWNER, "the owner to lead its partition again");
    c.assert_running();
    assert_visible_everywhere(c, "recovered", keys);
    ack_creates_on_p(c, OWNER, "recovered", keys);
    assert_visible_everywhere(c, "after new writes", keys);
    assert_single_leader(c, "recovered");
}

#[test]
fn a_promoted_survivor_keeps_the_partition_across_its_own_restart() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    c.kill(OWNER);
    let survivor = wait_failover(&c);
    ack_creates_on_p(&c, survivor, "outage", &mut keys);
    let other = (0..NODES).find(|&n| n != OWNER && n != survivor).unwrap();
    // The survivor's disk is the only copy that counts: the other learner is
    // down too, so nothing but its own restart can bring the writes back.
    c.kill(other);
    c.kill(survivor);
    c.start(survivor);
    wait_leads(&c, survivor, "the restarted survivor to lead again");
    ack_creates_on_p(&c, survivor, "after its restart", &mut keys);
    c.start(OWNER);
    c.start(other);
    assert_whole(&mut c, &mut keys);
}

#[test]
fn the_owner_returning_at_once_after_the_survivor_restarts_does_not_lead_from_older_data() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    c.kill(OWNER);
    let survivor = wait_failover(&c);
    ack_creates_on_p(&c, survivor, "outage", &mut keys);
    wait_caught_up(&c, survivor, "outage");
    c.kill(survivor);
    c.start(survivor);
    c.start(OWNER);
    assert_whole(&mut c, &mut keys);
}

#[test]
fn an_owner_that_lost_its_disk_does_not_lead_from_an_empty_log() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    c.kill(OWNER);
    c.wipe(OWNER);
    c.start(OWNER);
    assert_whole(&mut c, &mut keys);
}

#[test]
fn emptied_nodes_refuse_to_lead_until_the_last_holder_returns() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    c.kill(OWNER);
    c.wipe(OWNER);
    let survivor = wait_failover(&c);
    ack_creates_on_p(&c, survivor, "one node down", &mut keys);
    let other = (0..NODES).find(|&n| n != OWNER && n != survivor).unwrap();
    c.kill(other);
    c.wipe(other);
    ack_creates_on_p(&c, survivor, "two nodes down", &mut keys);
    c.kill(survivor);

    c.start(OWNER);
    c.start(other);
    let refusal = format!("lineage_gate=held partition={P} node={OWNER}");
    wait_for(
        "the emptied owner to say why it does not lead",
        Duration::from_secs(60),
        || {
            debug_raft(&c, OWNER).is_some_and(|body| {
                body.lines().any(|l| {
                    l.starts_with(&refusal) && l.contains(&format!("node {survivor}, which may"))
                })
            })
        },
    );
    // Well past the takeover grace, neither emptied node leads.
    wait_for(
        "the other emptied node to answer",
        Duration::from_secs(60),
        || says_it_leads(&c, other, P as u64).is_some(),
    );
    let past_grace = Duration::from_secs(8);
    assert_none_leads_for(&c, &[OWNER, other], P as u64, past_grace, "it was emptied");

    c.start(survivor);
    assert_whole(&mut c, &mut keys);
}

/// How long a node that starts while another is missing waits for it before it
/// forms its Raft groups. The default (30 s) would only be idle time here, in
/// tests that run with nothing beside them: it made the whole suite outgrow its
/// CI budget. Sequences A and C keep the default.
const SHORT_SETTLE: (&str, &str) = ("NANOBPMN_RAFT_SETTLE_MS", "5000");

/// How long a restarted node must refuse to lead: past [`SHORT_SETTLE`] and
/// the takeover grace that follows it, with the 10 s the default leaves.
const PAST_SETTLE: Duration = Duration::from_secs(15);

fn stop_all(c: &mut Cluster) {
    for id in c.running() {
        c.kill(id);
    }
}

fn start_without(c: &mut Cluster, missing: usize) {
    c.set_env(&[SHORT_SETTLE]);
    for id in (0..NODES).filter(|&id| id != missing) {
        c.start(id);
    }
    c.set_env(&[]);
}

/// Every running node says that partition `p` waits for node `missing`.
fn wait_names_missing(c: &Cluster, p: usize, missing: usize) {
    for id in c.running() {
        let line = format!("partition={p} node={id} ");
        wait_for(
            &format!("node {id} to say that partition {p} waits for node {missing}"),
            Duration::from_secs(60),
            || {
                debug_raft(c, id).is_some_and(|body| {
                    body.lines().any(|l| {
                        l.starts_with("lineage_gate=")
                            && l.contains(&line)
                            && l.contains(&format!("node {missing}, which may"))
                    })
                })
            },
        );
    }
}

/// A full stop, then a start without `missing`: the partitions the other two
/// led come back, the one `missing` led waits for it and says so, and returns
/// by itself with everything it had.
fn full_stop_without(missing: usize) {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    for p in 0..NODES {
        wait_leads_of(&c, p as u64, p, "every owner to lead");
        ack_creates_on(&c, p as u64, p, "before the stop", &mut keys);
    }
    stop_all(&mut c);
    start_without(&mut c, missing);

    let started = Instant::now();
    wait_names_missing(&c, missing, missing);
    for p in (0..NODES).filter(|&p| p != missing) {
        wait_leads_of(
            &c,
            p as u64,
            p,
            "a partition of a running node to come back",
        );
    }
    assert_none_leads_for(
        &c,
        &c.running(),
        missing as u64,
        PAST_SETTLE.saturating_sub(started.elapsed()),
        "only the missing node holds it",
    );
    wait_names_missing(&c, missing, missing);

    c.start(missing);
    for p in 0..NODES {
        wait_leads_of(&c, p as u64, p, "every partition to recover by itself");
    }
    c.assert_running();
    assert_visible_everywhere(&c, "third node back", &keys);
    ack_creates_on(&c, missing as u64, missing, "third node back", &mut keys);
    assert_visible_everywhere(&c, "after new writes", &keys);
    for id in 0..NODES {
        wait_for(
            "no partition to be reported as waiting",
            Duration::from_secs(30),
            || debug_raft(&c, id).is_some_and(|b| !b.contains("lineage_gate=")),
        );
    }
}

#[test]
fn a_full_stop_without_node_0_waits_only_for_its_partition() {
    full_stop_without(0);
}

#[test]
fn a_full_stop_without_node_1_waits_only_for_its_partition() {
    full_stop_without(1);
}

#[test]
fn a_full_stop_without_node_2_waits_only_for_its_partition() {
    full_stop_without(2);
}

/// The missing node owns the partition but did not lead it: the survivor that
/// had taken it over leads again.
#[test]
fn a_full_stop_without_an_owner_that_did_not_lead_does_not_wait() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    c.kill(OWNER);
    let survivor = wait_failover(&c);
    ack_creates_on_p(&c, survivor, "outage", &mut keys);
    stop_all(&mut c);
    start_without(&mut c, OWNER);
    wait_leads(&c, survivor, "the survivor to lead again after a full stop");
    assert_visible_everywhere(&c, "without the owner", &keys);
    c.start(OWNER);
    assert_whole(&mut c, &mut keys);
}

/// The missing node led the partition once and gave it back.
#[test]
fn a_full_stop_without_a_former_leader_does_not_wait() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    c.kill(OWNER);
    let survivor = wait_failover(&c);
    ack_creates_on_p(&c, survivor, "outage", &mut keys);
    c.start(OWNER);
    assert_whole(&mut c, &mut keys);
    stop_all(&mut c);
    start_without(&mut c, survivor);
    wait_leads(&c, OWNER, "the owner to lead again after a full stop");
    assert_visible_everywhere(&c, "without the former leader", &keys);
    c.start(survivor);
    assert_whole(&mut c, &mut keys);
}

/// The missing node never returns: one survivor, restarted with the operator's
/// override, takes its partition over from nothing. If the missing node comes
/// back after all, it follows, and its copy is kept on disk.
#[test]
fn a_survivor_gives_up_the_missing_nodes_data_only_when_told_to() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    stop_all(&mut c);
    start_without(&mut c, OWNER);
    wait_names_missing(&c, P, OWNER);
    // The restart below is a failover of node 0's own partition. Its copy on
    // node 2 is in memory and starts from nothing after the full stop, so an
    // earlier restart would lose what node 2 has not received yet.
    for p in [0, 2] {
        wait_leads_of(
            &c,
            p as u64,
            p,
            "a partition of a running node to come back",
        );
        wait_caught_up_on(&c, p as u64, p, "before the restart");
    }
    c.kill(0);
    c.set_env(&[SHORT_SETTLE, ("NANOBPMN_LEAD_FROM_EMPTY", "1")]);
    c.start(0);
    wait_leads(&c, 0, "the survivor told to lead from nothing");
    let mut fresh = Vec::new();
    ack_creates_on_p(&c, 0, "given up", &mut fresh);
    assert_visible_everywhere(&c, "given up", &fresh);

    c.set_env(&[]);
    c.start(OWNER);
    assert_whole(&mut c, &mut fresh);
    assert!(
        c.kept_copy(OWNER),
        "the returning node's own copy of partition {P} is not kept"
    );
}

/// The missing node never returns: an empty replacement at its address leads
/// its partition from nothing, because every replica answers that it is empty.
#[test]
fn an_empty_replacement_of_the_missing_node_leads_its_partition() {
    let mut keys = Vec::new();
    let mut c = booted(&mut keys);
    stop_all(&mut c);
    start_without(&mut c, OWNER);
    wait_names_missing(&c, P, OWNER);
    c.wipe(OWNER);
    c.start(OWNER);
    let mut fresh = Vec::new();
    assert_whole(&mut c, &mut fresh);
}

/// Keeps the whole log, so a first copy is made of entries, not of a snapshot
/// an idle leader took.
const WHOLE_LOG: (&str, &str) = ("NANOBPMN_RAFT_COMPACT_TICK_MS", "0");
/// Keeps every instance in memory: [`held_work`] does not see the jobs of the others.
const ALL_RESIDENT: (&str, &str) = ("NANOBPMN_COLD_SPILL", "0");

/// The restarted followers of [`P`]: the one with the shorter part of the first
/// copy, and the one with the longer part.
const SHORTER: usize = 0;
const LONGER: usize = 2;

/// Both followers restarted, and their leader is gone before either received
/// the whole partition again.
struct CutOff {
    c: Cluster,
    /// Every acknowledged instance of [`P`], oldest first.
    keys: Vec<u64>,
    /// How many of them are in the part [`LONGER`] holds.
    kept: usize,
}

fn entries(c: &Cluster, id: usize) -> Option<u64> {
    let last = raft_view(c.port(id))?.last_log;
    u64::try_from(last + 1).ok()
}

/// The owner's entries of [`P`]: a part of the log that holds every instance
/// acknowledged so far.
fn acknowledged_entries(c: &Cluster) -> u64 {
    u64::try_from(acknowledged_log_end(c, P as u64, OWNER) + 1).unwrap()
}

/// The entries member `id` has applied: all of them are committed.
fn applied_entries(c: &Cluster, id: usize) -> Option<u64> {
    u64::try_from(raft_view(c.port(id))?.applied + 1).ok()
}

/// Whether member `id` knows that it holds the owner's lineage of [`P`]. Its log
/// may not say: it logs that it rejoined only on an announcement, and the leader
/// sends that only to a member it finds unmatched or out of reach.
fn knows_its_lineage(c: &Cluster, id: usize) -> bool {
    let epoch = |id| raft_view(c.port(id)).map(|v| v.lineage_epoch);
    // The owner has no epoch of its own while it leads the original lineage.
    epoch(id).is_some_and(|e| e >= 0 && epoch(OWNER).is_some_and(|owner| e == owner.max(0)))
}

const PARTIAL: &str = "it holds part of its first copy";

/// Kills the leader while the first copies are stopped, and checks that nobody
/// takes over and that `/debug/raft` says why.
fn leader_lost_during_the_first_copy() -> CutOff {
    let mut keys = Vec::new();
    let mut c = booted_with(&[WHOLE_LOG, ALL_RESIDENT], &mut keys);
    for p in [SHORTER, LONGER] {
        wait_leads_of(&c, p as u64, p, "every owner to lead");
    }
    let shorter = acknowledged_entries(&c);
    ack_creates_on_p(&c, OWNER, "in the longer part", &mut keys);
    let longer = acknowledged_entries(&c);
    let kept = keys.len();
    ack_creates_on_p(&c, OWNER, "in no part", &mut keys);
    wait_caught_up(&c, OWNER, "before the restarts");
    // What it announces to the restarted node is its commit position, which lies
    // between what it has applied now and the end of its log later.
    let before = applied_entries(&c, OWNER).expect("the leader's log");
    assert!(shorter < longer && longer < before);

    for (id, part) in [(SHORTER, shorter), (LONGER, longer)] {
        c.kill(id);
        c.limit_copy(id, Some(part));
        c.start(id);
        wait_for(
            &format!("node {id} to follow the leader's lineage with {part} entries again"),
            Duration::from_secs(60),
            // Until it knows whose lineage it copies, it ranks its copy below
            // every other.
            || knows_its_lineage(&c, id) && entries(&c, id) == Some(part),
        );
        // What it leads itself is not under test: no copy of that is partial
        // when the next node stops.
        wait_leads_of(&c, id as u64, id, "the restarted node to lead its own");
        wait_caught_up_on(&c, id as u64, id, "after the restart");
    }
    wait_leads(&c, OWNER, "the owner to lead while the copies are stopped");
    let after = entries(&c, OWNER).expect("the leader's log");
    c.kill(OWNER);

    let line = format!("partition={P} node={LONGER} ");
    let part = format!("first copy of it is not complete ({longer} of ");
    let missing =
        format!(" log entries) and node {OWNER}, which may hold the rest, does not answer");
    let gives_reason = |l: &str| {
        l.starts_with("lineage_gate=")
            && l.contains(&line)
            && l.split_once(&part)
                .and_then(|(_, rest)| rest.split_once(&missing))
                .and_then(|(of, _)| of.parse().ok())
                .is_some_and(|of: u64| (before..=after).contains(&of))
    };
    let says_why = || debug_raft(&c, LONGER).is_some_and(|body| body.lines().any(gives_reason));
    wait_for(
        "the node with the longer part to say why it does not lead",
        Duration::from_secs(60),
        || {
            assert_none_leads(&c, &[SHORTER, LONGER], P as u64, PARTIAL);
            says_why()
        },
    );
    // Well past the takeover grace.
    let past_grace = Duration::from_secs(10);
    assert_none_leads_for(&c, &[SHORTER, LONGER], P as u64, past_grace, PARTIAL);
    c.assert_running();
    assert!(says_why(), "{:?}", debug_raft(&c, LONGER));
    assert_eq!(entries(&c, SHORTER), Some(shorter));
    assert_eq!(entries(&c, LONGER), Some(longer));
    CutOff { c, keys, kept }
}

/// Whether every instance of `keys` waits at its job in `held`, and each of
/// `lost` is known not to be there.
fn holds(held: &HeldWork, keys: &[u64], lost: &[u64]) -> bool {
    let is = |k: &u64, want: Option<&[&str]>| {
        held.get(k).is_some_and(|got| match (got, want) {
            (Some(got), Some(want)) => got == want,
            (None, None) => true,
            _ => false,
        })
    };
    keys.iter().all(|k| is(k, Some(&["Active", "Created"]))) && lost.iter().all(|k| is(k, None))
}

/// A leader that publishes the end of its log one write late, as openraft may
/// (#5187), does not make a cutoff miss an acknowledged write.
#[test]
fn a_cutoff_covers_a_write_the_leader_has_not_published_yet() {
    use std::cell::Cell;
    let (end, published) = (Cell::new(6), Cell::new(6));
    let write = || {
        published.set(end.get());
        end.set(end.get() + 1);
    };
    let read = || Some(published.get());
    write();
    let acknowledged = end.get();
    assert!(read() < Some(acknowledged), "a single read misses it");
    assert!(log_end_after_a_write(read, write) >= acknowledged);
}

/// Only the named instances count: a create whose answer was lost is made, but
/// nobody knows its key, and there may be more of those than a sample lists.
#[test]
fn an_answer_that_does_not_account_for_an_instance_proves_nothing() {
    let body = "partition=0 node=0\n    absent=1\n\
        partition=1 node=0\n    \
        inst=1 state=Active elems=[\"work\"] incidents=0 \
        jobs=[\"Created(act=0 dl=None due=none worker=None)\"]\n    \
        inst=2 state=Active elems=[] incidents=0 jobs=[]\n    \
        inst=3 state=Terminated elems=[] incidents=0 \
        jobs=[\"Canceled(act=1 dl=None due=none worker=Some(\\\"w\\\"))\"]\n    \
        absent=4\n    cold=5\n";
    let answers = |keys: &[u64], lost: &[u64]| {
        held_in(body, 1, &[keys, lost].concat()).map(|held| holds(&held, keys, lost))
    };
    assert_eq!(answers(&[1], &[4]), Some(true));
    assert_eq!(answers(&[4], &[]), Some(false), "it is gone");
    assert_eq!(answers(&[1, 2], &[]), Some(false), "it has no job");
    assert_eq!(answers(&[3], &[]), Some(false), "it has ended");
    assert_eq!(answers(&[], &[1]), Some(false), "it is still there");
    assert_eq!(answers(&[1], &[5]), None, "it is on disk");
    assert_eq!(answers(&[1], &[6]), None, "the answer does not name it");
}

/// The engine of [`P`]'s leader [`holds`] `keys` and nothing of `lost`. A read of
/// an instance would not tell: every node keeps what it once exported on its own
/// disk.
fn assert_engine_holds(c: &Cluster, leader: usize, keys: &[u64], lost: &[u64]) {
    let named = [keys, lost].concat();
    let mut held = None;
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        // Work in the log that is not applied yet would not show.
        held = raft_view(c.port(leader))
            .filter(|v| v.leading && v.applied == v.last_log)
            .and_then(|_| held_work(c, leader, P as u64, &named));
        if held.as_ref().is_some_and(|held| holds(held, keys, lost)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "the engine of partition {P} on node {leader} must hold {keys:?} at their jobs and \
         none of {lost:?}, but holds {held:?}"
    );
}

#[test]
fn a_leader_lost_during_the_first_copy_is_waited_for() {
    let CutOff {
        mut c, mut keys, ..
    } = leader_lost_during_the_first_copy();
    for id in [SHORTER, LONGER] {
        c.limit_copy(id, None);
    }
    c.start(OWNER);
    wait_leads(&c, OWNER, "the owner to lead its partition again");
    assert_engine_holds(&c, OWNER, &keys, &[]);
    assert_whole(&mut c, &mut keys);
    wait_caught_up(&c, OWNER, "at the end");
    for id in 0..NODES {
        wait_for(
            "no partition to be reported as waiting",
            Duration::from_secs(30),
            || debug_raft(&c, id).is_some_and(|b| !b.contains("lineage_gate=")),
        );
    }
}

/// The leader never returns: one replica is restarted with the operator's
/// override. That drops its own part, and the longest part left leads.
#[test]
fn a_restart_with_the_override_lets_the_longest_part_left_lead() {
    let CutOff { mut c, keys, kept } = leader_lost_during_the_first_copy();
    for id in [SHORTER, LONGER] {
        c.limit_copy(id, None);
    }
    c.kill(SHORTER);
    c.set_env(&[
        WHOLE_LOG,
        ALL_RESIDENT,
        SHORT_SETTLE,
        ("NANOBPMN_LEAD_FROM_EMPTY", "1"),
    ]);
    c.start(SHORTER);
    wait_leads(&c, LONGER, "the node with the longest part left to lead");
    assert_engine_holds(&c, LONGER, &keys[..kept], &keys[kept..]);
    let mut left = keys[..kept].to_vec();
    ack_creates_on_p(&c, LONGER, "given up", &mut left);
    assert_visible_everywhere(&c, "given up", &left);

    c.set_env(&[WHOLE_LOG]);
    c.start(OWNER);
    assert_whole(&mut c, &mut left);
    assert!(
        c.kept_copy(OWNER),
        "the returning owner's own copy of partition {P} is not kept"
    );
}

/// A cluster that does not form names the reason (#4993): a member that exited
/// at boot, with the end of its log, and what the running ones answer. The
/// staging directories that node 1 deletes at boot, more than a report has log
/// lines, do not push the rest of its log out of the report (#5134).
#[test]
fn a_failure_report_tells_an_exited_member_from_a_running_one() {
    // The sweep logs at INFO, whatever filter the test itself runs under, and
    // its fields are matched as plain text.
    let env = [("RUST_LOG", "info,openraft=warn"), ("NO_COLOR", "1")];
    let mut c = Cluster::new(GRACE_TICKS, &env);
    // port-owner: the test, to its end. Node 0 cannot bind its port.
    let _taken = std::net::TcpListener::bind(("127.0.0.1", c.port(0))).unwrap();
    c.leave_orphaned_staging_dirs(1, 200);
    c.start(0);
    c.start(1);
    c.wait_exited(0);
    wait_for("node 1 to answer", Duration::from_secs(60), || {
        debug_raft(&c, 1).is_some_and(|body| body.contains("partition="))
    });
    // Only Linux can tell that the process of a staging directory is dead.
    if cfg!(target_os = "linux") {
        // Its summary, not the empty directory: the log is written later.
        wait_for(
            "node 1 to log its sweep of the staging directories",
            Duration::from_secs(60),
            || c.log(1).contains("removed=200"),
        );
        let log = c.log(1);
        let sweep: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("orphaned raft snapshot staging dir"))
            .collect();
        assert_eq!(sweep.len(), 1, "one line for the whole sweep: {sweep:#?}");
    }
    let report = c.report();
    let nodes: Vec<&str> = report.split("--- node ").skip(1).collect();
    assert_eq!(nodes.len(), NODES, "{report}");
    assert!(nodes[0].starts_with("0: exited ("), "{report}");
    assert!(nodes[0].contains("failed to bind"), "{report}");
    assert!(nodes[1].starts_with("1: running"), "{report}");
    assert!(nodes[1].contains("partition="), "{report}");
    assert!(nodes[1].contains("LISTENING_PORT="), "{report}");
    assert!(nodes[2].starts_with("2: stopped"), "{report}");
}
