//! `GET /v2/topology` reports the running cluster, not the placement (#4888),
//! on real server processes: a stopped node, a takeover, and a partition that
//! waits for its last leader after a full stop.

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

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use leader_durable_cluster::*;

/// ~3 s without a leader before a survivor takes over.
const GRACE_TICKS: u32 = 6;
const LIMIT: Duration = Duration::from_secs(60);

/// `(role, health, state)` by `(node, partition)`, both 0-based.
type Replicas = BTreeMap<(usize, usize), (String, String, String)>;

fn topology(c: &Cluster, id: usize) -> Option<Replicas> {
    let (200, body) = request(c.port(id), "GET", "/v2/topology", None)? else {
        return None;
    };
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    // What does not depend on who is up.
    assert_eq!(json["clusterSize"], NODES, "{body}");
    assert_eq!(json["partitionsCount"], PARTITIONS, "{body}");
    assert_eq!(json["replicationFactor"], NODES, "{body}");
    let mut replicas = Replicas::new();
    for broker in json["brokers"].as_array().unwrap() {
        let node = broker["nodeId"].as_u64().unwrap() as usize;
        for p in broker["partitions"].as_array().unwrap() {
            let field = |name: &str| p[name].as_str().unwrap().to_string();
            replicas.insert(
                (node, p["partitionId"].as_u64().unwrap() as usize - 1),
                (field("role"), field("health"), field("state")),
            );
        }
    }
    Some(replicas)
}

/// The nodes reported as leading partition `p`.
fn leaders(replicas: &Replicas, p: usize) -> Vec<usize> {
    replicas
        .iter()
        .filter(|((_, partition), (role, ..))| *partition == p && role == "leader")
        .map(|((node, _), _)| *node)
        .collect()
}

/// Every running node lists exactly the running nodes, all healthy, with
/// `leader[p]` leading partition `p` and the others following.
fn wait_reports(c: &Cluster, leader: [Option<usize>; NODES], what: &str) {
    let mut expected = Replicas::new();
    for node in c.running() {
        for (p, leader) in leader.iter().enumerate() {
            let role = if *leader == Some(node) {
                "leader"
            } else {
                "follower"
            };
            expected.insert((node, p), (role.into(), "healthy".into(), "active".into()));
        }
    }
    let mut last = Vec::new();
    let deadline = Instant::now() + LIMIT;
    while Instant::now() < deadline {
        last = c.running().iter().map(|&id| topology(c, id)).collect();
        if last.iter().all(|t| t.as_ref() == Some(&expected)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("{what}: expected {expected:#?}, the running nodes report {last:#?}");
}

/// The placement: node `p` leads partition `p`.
const PLACEMENT: [Option<usize>; NODES] = [Some(0), Some(1), Some(2)];

fn booted(env: &[(&'static str, &'static str)]) -> Cluster {
    let mut c = Cluster::new(GRACE_TICKS, env);
    for id in 0..NODES {
        c.start(id);
    }
    wait_reports(&c, PLACEMENT, "a healthy cluster");
    c
}

#[test]
fn a_takeover_is_reported_and_the_stopped_node_is_not() {
    let mut c = booted(&[]);
    deploy_demo(&c, 0);
    wait_caught_up(&c, OWNER, "boot");
    c.kill(OWNER);
    let survivor = wait_failover(&c);
    let mut leader = PLACEMENT;
    leader[P] = Some(survivor);
    wait_reports(&c, leader, "after the takeover");

    c.start(OWNER);
    wait_leads(&c, OWNER, "the owner to lead its partition again");
    wait_reports(&c, PLACEMENT, "after the owner returned");
}

/// The same with a majority of voters per partition, where Raft elects.
#[test]
fn a_quorum_election_and_a_lost_majority_are_reported() {
    let mut c = booted(&[("NANOBPMN_REPLICATION", "quorum")]);
    c.kill(OWNER);
    let survivor = wait_failover(&c);
    let mut leader = PLACEMENT;
    leader[P] = Some(survivor);
    wait_reports(&c, leader, "after the election");

    // Alone it has no majority. Raft does not make it step down, but it no
    // longer knows that it leads.
    for id in (0..NODES).filter(|&id| id != survivor) {
        c.kill(id);
    }
    wait_for("the last node to report no leader", LIMIT, || {
        topology(&c, survivor).is_some_and(|replicas| {
            replicas.keys().all(|(node, _)| *node == survivor)
                && (0..NODES).all(|p| leaders(&replicas, p).is_empty())
                && replicas[&(survivor, P)].1 == "unhealthy"
        })
    });
}

#[test]
fn a_partition_that_waits_for_its_last_leader_has_none() {
    // How long a starting node waits for a missing one before it forms its
    // groups; the default (30 s) would only be idle time.
    let mut c = booted(&[("NANOBPMN_RAFT_SETTLE_MS", "5000")]);
    deploy_demo(&c, 0);
    let mut keys = Vec::new();
    ack_creates_on_p(&c, OWNER, "before the stop", &mut keys);
    wait_caught_up(&c, OWNER, "before the stop");
    for id in 0..NODES {
        c.kill(id);
    }
    let running = [0, 2];
    for id in running {
        c.start(id);
    }
    let started = Instant::now();
    let mut answers = 0;
    let mut others_led = false;
    // Past the settle time and the takeover grace that follows it.
    while started.elapsed() < Duration::from_secs(20) || !others_led {
        assert!(
            started.elapsed() < LIMIT,
            "the other partitions have no leader"
        );
        let reports: Vec<_> = running.iter().filter_map(|&id| topology(&c, id)).collect();
        for replicas in &reports {
            answers += 1;
            assert_eq!(leaders(replicas, P), Vec::<usize>::new(), "{replicas:#?}");
            assert!(
                replicas.keys().all(|(node, _)| *node != OWNER),
                "the missing node is listed: {replicas:#?}"
            );
        }
        others_led = reports.len() == running.len()
            && reports
                .iter()
                .all(|r| leaders(r, 0) == [0] && leaders(r, 2) == [2]);
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(answers > 0);

    c.start(OWNER);
    wait_reports(&c, PLACEMENT, "after the missing node returned");
    assert_visible_everywhere(&c, "after the missing node returned", &keys);
}
