//! #4773 review: a survivor is ranked by what it RECEIVED of the dead owner's
//! log, not by what its engine had applied of it when the owner died.

use super::*;

/// Keeps the engine actor of `node`'s partition 0 busy until the returned
/// sender is dropped: its Raft core goes on receiving, nothing is applied.
async fn pause_application(node: &ServerImpl) -> std::sync::mpsc::Sender<()> {
    let engine = node.engine_handle_for(0).expect("a replica engine");
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (entered, paused) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        engine
            .with(move |_| {
                entered.send(()).ok();
                released.recv().ok();
            })
            .await;
    });
    paused.await.expect("the engine is paused");
    release
}

/// The indexes `node`'s member of partition 0 has received and applied up to.
fn progress(node: &ServerImpl) -> (Option<u64>, Option<u64>) {
    let part = node.raft_registry().get(0).expect("a member");
    let m = part.raft.metrics().borrow().clone();
    (m.last_log_index, m.last_applied.map(|l| l.index))
}

async fn eventually(mut cond: impl FnMut() -> bool) -> bool {
    for _ in 0..1_000 {
        if cond() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

/// Creates an instance on partition 0. Creates rotate over the partitions, and
/// one for a partition whose owner is cut off fails.
async fn create(owner: &ServerImpl) -> u64 {
    for _ in 0..20 {
        let created = owner
            .create_for_stream(Some("intake".into()), None, Default::default())
            .await;
        match created {
            Ok((key, _)) if nanobpmn_engine_core::partition_of(key) == 0 => return key,
            _ => {}
        }
    }
    panic!("the owner acknowledged no create on partition 0");
}

async fn holds_all(node: &ServerImpl, keys: &[u64]) -> bool {
    let keys = keys.to_vec();
    node.engine_handle_for(0)
        .expect("an engine")
        .with(move |journal| {
            let instances = &journal.engine().state().instances;
            keys.iter().all(|k| instances.contains_key(k))
        })
        .await
}

/// The owner dies. Nodes 1 and 2 applied the same prefix, and node 1 is first
/// in line, but node 2 received acknowledged writes its engine has not applied
/// yet. Node 1 must not take over: its announcement would replace node 2's
/// member, and with it the only copy of those writes. Node 2 applies them,
/// then leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_survivor_that_received_more_takes_over_with_all_of_it() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let roots = [(); 3].map(|()| tempfile::tempdir().expect("tempdir"));
    for (node, root) in [&node0, &node1, &node2].into_iter().zip(&roots) {
        *node
            .rebuild_depth_probe
            .promotion_data_root
            .lock()
            .expect("probe lock") = Some(root.path().to_path_buf());
        // Everything is hosted already: only marks the disk as read.
        node.read_lineages_at_boot(|_| true).await;
        node.settle_lineage_peers();
    }
    let mut keys = vec![create(&node0).await];
    assert!(
        eventually(|| {
            let owner = progress(&node0);
            owner.0 == owner.1 && progress(&node1) == owner && progress(&node2) == owner
        })
        .await,
        "both survivors applied the same prefix"
    );
    let shared = progress(&node1);

    let paused = pause_application(&node2).await;
    node0.peers.fail_node(1).await;
    for _ in 0..10 {
        keys.push(create(&node0).await);
    }
    assert!(
        eventually(|| progress(&node2).0 == progress(&node0).0).await,
        "node 2 received every acknowledged write"
    );
    assert_eq!(progress(&node1), shared, "node 1 received none of them");
    assert_eq!(progress(&node2).1, shared.1, "node 2 applied none of them");

    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    handles[0].abort();
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;

    let leads = |node: &ServerImpl, me: u64| {
        node.raft_registry()
            .get(0)
            .is_some_and(|part| part.raft.metrics().borrow().current_leader == Some(me))
    };
    let mut state1 = RecoveryState::default();
    let mut state2 = RecoveryState::default();
    for _ in 0..5 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        assert!(
            !leads(&node1, 1),
            "node 1 took over although node 2 received more"
        );
    }
    drop(paused);

    let mut promoted = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        assert!(!leads(&node1, 1), "the shorter copy never leads");
        if leads(&node2, 2) {
            promoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        promoted,
        "node 2 takes over: {}",
        node2.held_lineage_debug()
    );
    assert!(
        holds_all(&node2, &keys).await,
        "the new leader applied everything it had received"
    );
    keys.push(create(&node2).await);
    let mut converged = false;
    for _ in 0..500 {
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        if holds_all(&node1, &keys).await {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(converged, "node 1 follows and gets every write");

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}
