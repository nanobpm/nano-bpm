//! Shared RF=3 Raft-cluster helpers for the in-process multi-node tests
//! (#2183 signal broadcast, #2224 persisted message-delivery records): leader
//! views, symmetric network cuts / rejoins, leader agreement and an
//! applied-index barrier. One implementation, so the scenarios cannot drift.

use super::*;

pub(super) fn node_id(node: &ServerImpl) -> u32 {
    node.engine.topology().node_id
}

pub(super) fn leader_view(node: &ServerImpl, p: u64) -> Option<u64> {
    node.raft_registry()
        .get(p)
        .and_then(|part| part.raft.metrics().borrow().current_leader)
}

/// Symmetric network cut of `x` from every other node (Raft included). Every
/// node may campaign again, so the survivors can replace a leader that
/// `rf3_transfer_leadership` had pinned (#4549).
pub(super) async fn cut(nodes: [&ServerImpl; 3], x: usize) {
    for n in nodes {
        for p in 0..3u64 {
            if let Some(part) = n.raft_registry().get(p) {
                part.raft.runtime_config().elect(true);
            }
        }
    }
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.fail_node(x as u32).await;
            nodes[x].peers.fail_node(i as u32).await;
        }
    }
}

/// Heals [`cut`]: `x` rejoins the cluster.
pub(super) async fn rejoin(nodes: [&ServerImpl; 3], x: usize) {
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.heal_node(x as u32).await;
            nodes[x].peers.heal_node(i as u32).await;
        }
    }
}

/// Waits until every partition has a leader among `alive`, which leads in
/// its own view and on which every node of `alive` agrees.
pub(super) async fn await_agreed_leaders(alive: &[&ServerImpl]) {
    let ids: Vec<u64> = alive.iter().map(|n| node_id(n) as u64).collect();
    let agreed = |p: u64| {
        let Some(l) = leader_view(alive[0], p) else {
            return false;
        };
        ids.contains(&l) && alive.iter().all(|n| leader_view(n, p) == Some(l))
    };
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if (0..3).all(agreed) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let views: Vec<Vec<Option<u64>>> = alive
        .iter()
        .map(|n| (0..3).map(|p| leader_view(n, p)).collect())
        .collect();
    panic!("no agreed leaders among nodes {ids:?}: {views:?}");
}

/// Waits until every node of `alive` applied each partition's log up to its
/// leader's last index.
pub(super) async fn applied_barrier(alive: &[&ServerImpl]) {
    for p in 0..3u64 {
        let leader = leader_view(alive[0], p).expect("partition has a leader");
        let leader_node = alive
            .iter()
            .find(|n| node_id(n) as u64 == leader)
            .expect("leader is alive");
        let idx = leader_node
            .raft_registry()
            .get(p)
            .expect("leader hosts the partition")
            .raft
            .metrics()
            .borrow()
            .last_log_index;
        for n in alive {
            n.raft_registry()
                .get(p)
                .expect("replica hosts the partition")
                .raft
                .wait(Some(std::time::Duration::from_secs(30)))
                .applied_index_at_least(idx, "replica applies the leader's log")
                .await
                .unwrap_or_else(|e| panic!("node {} p{p} up to {idx:?}: {e}", node_id(n)));
        }
    }
}

pub(super) async fn shutdown(nodes: [&ServerImpl; 3], handles: Vec<tokio::task::JoinHandle<()>>) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles {
        h.abort();
    }
}

/// #4549: a test that moves leadership to a chosen node goes on to assert
/// what happens under THAT leader. So it must keep the role through a gap in
/// its heartbeats (a loaded machine), which would otherwise depose it between
/// two assertions. A [`cut`] ends that: failover tests still get their election.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transferred_leader_survives_a_heartbeat_gap_until_it_is_cut() {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    // Twice, so that the second target is a node the first transfer pinned.
    rf3_transfer_leadership(nodes, 0, 1).await;
    rf3_transfer_leadership(nodes, 0, 2).await;
    let leader = n2.raft_registry().get(0).expect("node 2 hosts partition 0");
    let term = || leader.raft.metrics().borrow().current_term;
    let led_term = term();

    // Longer than the leader lease plus the longest election timeout.
    leader.raft.runtime_config().heartbeat(false);
    let stalled = std::time::Instant::now();
    while stalled.elapsed() < std::time::Duration::from_secs(4) {
        assert_eq!(
            (nodes.map(|n| leader_view(n, 0)), term()),
            ([Some(2); 3], led_term),
            "leadership moved {:?} into the heartbeat gap",
            stalled.elapsed()
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    leader.raft.runtime_config().heartbeat(true);

    cut(nodes, 2).await;
    await_agreed_leaders(&[&n0, &n1]).await;
    shutdown(nodes, handles).await;
}
