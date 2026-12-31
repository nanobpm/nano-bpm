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
    let mut c = Cluster::new(GRACE_TICKS, &[]);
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
    let until = Instant::now() + Duration::from_secs(8);
    while Instant::now() < until {
        for id in [OWNER, other] {
            assert!(
                raft_view(c.port(id)).is_none_or(|v| !v.leading),
                "emptied node {id} leads partition {P}"
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    }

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
    while started.elapsed() < PAST_SETTLE {
        for id in c.running() {
            assert!(
                raft_view_of(c.port(id), missing as u64).is_none_or(|v| !v.leading),
                "node {id} leads partition {missing}, which only node {missing} holds"
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    }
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
