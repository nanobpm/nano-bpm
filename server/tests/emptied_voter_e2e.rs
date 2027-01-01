//! What a quorum voter with an emptied data directory does today when it
//! returns under its old id (#4713, an open question of ADR 0076).
//!
//! Real binaries, three members, RF=3, `quorum` replication. The answer is
//! recorded in ADR 0076 section 1 and pinned here: **nothing stops it from
//! voting.** With both other members up it only copies the current state, and
//! nothing is lost. Together with a member that missed a write, it forms a
//! majority that never saw the write, so an acknowledged write is lost (M3) and
//! its key is given out again.
//!
//! The data directory identity does not stop this by itself: the emptied
//! directory gets a new id, but nothing compares it yet.
//!
//! The second test therefore asserts a known loss. The change that makes a
//! partition check `may_vote` must turn its assertion round.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/raft_cluster.rs"]
mod raft_cluster;
mod server_guard;

use std::time::Duration;

use raft_cluster::{Cluster, request, service_task_bpmn, wait_for};

const NODES: usize = 3;
const PARTITIONS: u64 = 3;

fn started() -> Cluster {
    let mut c = Cluster::new::<NODES>(
        PARTITIONS,
        &[("NANOBPMN_REPLICATION", "quorum".to_string())],
    );
    for id in 0..NODES {
        c.start(id);
    }
    c.wait_converged("the initial cluster to elect leaders");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    c
}

/// Creates `n` acknowledged instances through `via`.
fn create(c: &Cluster, via: usize, n: usize) -> Vec<u64> {
    let mut keys = Vec::new();
    wait_for(
        &format!("{n} acknowledged creates through node {via}"),
        Duration::from_secs(90),
        || {
            keys.extend(c.try_create(via, "demo").ok());
            keys.len() >= n
        },
    );
    keys
}

fn status(c: &Cluster, id: usize, key: u64) -> Option<u16> {
    let path = format!("/v2/process-instances/{key}");
    request(c.port(id), "GET", &path, None).map(|(status, _)| status)
}

/// Every running member answers `want` for every key.
fn wait_status(c: &Cluster, what: &str, keys: &[u64], want: u16) {
    for id in c.running() {
        for &key in keys {
            let mut last = None;
            let mut seen = || {
                last = status(c, id, key);
                last == Some(want)
            };
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while !seen() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "{what}: node {id} answers {last:?} for {key}, expected {want}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Each member in `ids` holds every instance in its own copy of the partition.
fn wait_held(c: &Cluster, what: &str, ids: &[usize], keys: &[u64]) {
    for &id in ids {
        wait_for(
            &format!("{what}: node {id} to hold {keys:?}"),
            Duration::from_secs(60),
            || {
                c.held_instances(id, keys)
                    .is_some_and(|held| keys.iter().all(|k| held.contains(k)))
            },
        );
    }
}

#[test]
fn an_emptied_voter_copies_the_state_from_a_healthy_majority() {
    let mut c = started();
    let keys = create(&c, 0, 6);
    let identity = c.identity(1);
    c.empty_data_dir(1);
    c.wait_converged("the two healthy members to lead every partition");
    c.start(1);
    c.wait_converged("the emptied member to follow");
    // What `may_vote` will compare: the same member of the same cluster, on
    // another directory.
    let returned = c.identity(1);
    assert_eq!(returned["clusterId"], identity["clusterId"]);
    assert_eq!(returned["memberId"], identity["memberId"]);
    assert_ne!(returned["directoryId"], identity["directoryId"]);
    wait_held(&c, "copied from the healthy majority", &[1, 2], &keys);

    // Without node 0 the emptied member is half of every majority: no leader
    // and no write without its vote.
    c.stop(0);
    let leaders = c.wait_converged("the emptied member and node 2 to elect leaders");
    assert!(leaders.iter().all(|&l| l != 0), "{leaders:?}");
    let more = create(&c, 1, 3);
    c.assert_running();
    wait_held(&c, "copied, after the election", &[1, 2], &keys);
    wait_held(&c, "written with the emptied member", &[1, 2], &more);
}

#[test]
fn an_emptied_voter_elects_a_leader_without_an_acknowledged_write() {
    let mut c = started();
    let before = create(&c, 0, 6);
    wait_status(&c, "before the outage", &before, 200);
    // Node 2 must hold them itself: it is their only copy later on.
    wait_held(&c, "before the outage", &[2], &before);

    // Node 2 misses these writes. Nodes 0 and 1 acknowledge them: a majority.
    c.stop(2);
    c.wait_converged("nodes 0 and 1 to lead every partition");
    let acknowledged = create(&c, 0, 9);
    wait_status(&c, "acknowledged by nodes 0 and 1", &acknowledged, 200);

    // Node 0 goes down with its disk, node 1 loses its disk. The only copy is
    // on node 0, so nodes 1 and 2 must not elect a leader. Today they do.
    c.stop(0);
    c.empty_data_dir(1);
    c.start(1);
    c.start(2);
    let leaders = c.wait_converged("the emptied member and the stale one to elect leaders");
    assert!(leaders.iter().all(|&l| l != 0), "{leaders:?}");
    c.assert_running();
    wait_held(&c, "known to node 2", &[1, 2], &before);
    for id in c.running() {
        for &key in &acknowledged {
            // A miss on partition 0 is asked of its owner, the stopped node 0.
            let missing = if key >> 51 == 0 { 503 } else { 404 };
            assert_eq!(status(&c, id, key), Some(missing), "node {id}, key {key}");
        }
    }

    // The two accept new writes on top of the loss, under keys already given
    // to the lost instances.
    let new = create(&c, 2, 9);
    assert!(
        new.iter().any(|k| acknowledged.contains(k)),
        "no lost key was reused: lost {acknowledged:?}, new {new:?}"
    );
}
