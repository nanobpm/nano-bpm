//! RF=3: a replica that takes no part in a leadership hand-off keeps reaping
//! the ended instances the projecting member reports projected (#4734).

use nano_falcon_protocol::PromotionLineage;
use nanobpmn_engine_core::{Command, Key};

use super::*;

/// What the background loops do on every node, until `done`.
async fn tick_until(nodes: [&ServerImpl; 3], mut done: impl AsyncFnMut() -> bool) -> bool {
    let mut states: [RecoveryState; 3] = Default::default();
    for _ in 0..200 {
        for (node, state) in nodes.iter().zip(&mut states) {
            node.leader_durable_recovery_tick(3, state).await;
            node.run_retirement_digest().await;
        }
        if done().await {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

async fn end_on_partition0(leader: &ServerImpl) -> Key {
    let key = create_on_partition0(leader).await;
    let _ = leader
        .propose_partition_command(key, Command::cancel_instance(key), false)
        .await
        .expect("the leader ends it");
    key
}

async fn holds(node: &ServerImpl, key: Key) -> bool {
    let handle = node.engine_handle_for(0).expect("replicates p0");
    handle.with(move |j| j.instance(key).is_some()).await
}

async fn await_applied(node: &ServerImpl, index: u64) {
    let handle = node.engine_handle_for(0).expect("replicates p0");
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if applied_index(&handle).await >= index {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the replica never applied index {index}");
}

/// Node 1 leads partition 0 at epoch 1 with nodes 0 and 2 following, then
/// hands it to its owner, node 0. Node 2 takes no part.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_third_replica_reaps_projected_instances_after_a_handoff() {
    let (node0, node1, node2, handles, owner_addr) = boot_handoff_incumbent().await;
    let nodes = [&node0, &node1, &node2];
    let old = PromotionLineage {
        epoch: 1,
        promoter: 1,
    };
    let lineage = |n: &ServerImpl| n.mark_origins().read(0).map(|o| (o.leader, o.lineage));
    let mut follows = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        follows = lineage(&node2) == Some((1, old));
        if follows {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(follows, "node 2 follows the incumbent's lineage");
    let member = node2.raft_registry().get(0).expect("node 2 hosts p0");

    node1.handle_handoff_request(0, 0, owner_addr).await;
    assert_owner_adopts_fence(&node0, (2, 0)).await;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node0.i_lead_raft(0) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(node0.i_lead_raft(0), "the owner leads");

    // The test decides what the owner projected: its own exporter would project
    // every end, and announce it, at any moment.
    let owner = node0.engine_handle_for(0).expect("node 0 owns p0");
    let (exporter, _stalled) = std::sync::mpsc::channel();
    owner
        .with(move |j| j.set_exporter(exporter, Default::default()))
        .await;

    let with_digest = end_on_partition0(&node0).await;
    let digest_lost = end_on_partition0(&node0).await;
    let projected_entry = owner
        .with(|j| j.engine().state().ended_elements.applied_entry())
        .await
        .expect("the owner applied the ends");
    let unprojected = end_on_partition0(&node0).await;
    let ended_at = applied_index(&owner).await;
    for replica in [&node1, &node2] {
        await_applied(replica, ended_at).await;
        for key in [with_digest, digest_lost, unprojected] {
            assert!(holds(replica, key).await, "kept until it is projected");
        }
    }

    // What the exporter does once it projected the first two.
    owner
        .with(move |j| {
            j.elements_projected(projected_entry);
            j.evict_instances(&[with_digest, digest_lost]);
        })
        .await;
    node0
        .pending_retirements
        .lock()
        .unwrap()
        .insert(0, vec![with_digest].into_iter().collect());

    // The digest path works, and the incumbent, which took part in the
    // hand-off, accepts the mark.
    let reaped = tick_until(nodes, async || {
        !holds(&node2, with_digest).await && !holds(&node1, digest_lost).await
    })
    .await;
    assert!(reaped, "digest on node 2, mark on node 1");

    let reaped = tick_until(nodes, async || !holds(&node2, digest_lost).await).await;
    assert!(
        reaped,
        "node 2 never reaped the instance whose digest was lost: the owner marks {:?}, node 2 \
         follows {:?}",
        lineage(&node0),
        lineage(&node2)
    );
    for replica in [&node1, &node2] {
        assert!(holds(replica, unprojected).await, "not projected yet");
        let metrics = metrics_body(replica).await;
        assert!(
            metrics.contains("nanobpm_instances_awaiting_projection{partition=\"0\"} 1\n"),
            "the gauge counts the one instance kept: {metrics}"
        );
    }
    assert!(
        Arc::ptr_eq(&member, &node2.raft_registry().get(0).expect("hosted")),
        "node 2 keeps its member: it was on this log all along"
    );
    rf3_harness::shutdown(nodes, handles).await;
}
