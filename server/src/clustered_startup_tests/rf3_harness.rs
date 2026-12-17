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
        .and_then(|part| part.raft.metrics().borrow_watched().current_leader)
}

/// Symmetric network cut of `x` from every other node (Raft included).
pub(super) async fn cut(nodes: [&ServerImpl; 3], x: usize) {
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
            .borrow_watched()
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
