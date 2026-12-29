//! Acknowledged, replicated work survives restarts and lost disks in
//! `leader-durable` mode (#4684), on real server processes with the default
//! settings of that mode. The three sequences are the ones the issue lost
//! work in:
//!
//! - **A** a promoted survivor restarts while the owner is still down;
//! - **B** the owner loses its disk and returns before a survivor took over;
//! - **C** two nodes lose their disks and start before the last one does.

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
