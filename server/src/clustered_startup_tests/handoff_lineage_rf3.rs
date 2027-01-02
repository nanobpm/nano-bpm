//! RF=3: a replica that takes no part in a leadership hand-off keeps reaping
//! the ended instances the projecting member reports projected (#4734).

use nano_falcon_protocol::PromotionLineage;
use nanobpmn_engine_core::{Command, Key};

use super::observer_rf3::{block_record_writes, set_promotion_root};
use super::*;
use crate::adopted_lineage::{read_record, record_adoption};

/// What node 2 follows before the hand-off, and after it.
const OLD: PromotionLineage = PromotionLineage {
    epoch: 1,
    promoter: 1,
};
const NEW: PromotionLineage = PromotionLineage {
    epoch: 2,
    promoter: 0,
};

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

/// Whom `node` follows on partition 0, and the lineage it holds.
fn lineage(node: &ServerImpl) -> Option<(u64, PromotionLineage)> {
    node.mark_origins().read(0).map(|o| (o.leader, o.lineage))
}

async fn await_lineage(node: &ServerImpl, want: (u64, PromotionLineage)) {
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if lineage(node) == Some(want) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the node follows {:?}, not {want:?}", lineage(node));
}

/// Waits until `learner` holds the committed membership that makes it a learner
/// of partition 0. The group leads before it has added every replica, and a
/// hand-off that overtakes the addition leaves the replica out of the group.
async fn await_learner(learner: &ServerImpl) {
    let me = u64::from(learner.engine.topology().node_id);
    let joined = || {
        let part = learner.raft_registry().get(0)?;
        let metrics = part.raft.metrics().borrow_watched().clone();
        let membership = metrics.committed_membership_config.membership();
        membership.non_write_voter_ids().find(|id| *id == me)
    };
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if joined().is_some() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("node {me} never joined the group as a learner");
}

/// A partition 0 that was handed over, with three instances that ended since.
struct HandedOver {
    nodes: [ServerImpl; 3],
    handles: Vec<tokio::task::JoinHandle<()>>,
    /// Projected, and node 0 still announces it.
    with_digest: Key,
    /// Projected, but its digest is lost: only a mark reaps it.
    digest_lost: Key,
    /// Not projected: every replica must keep it.
    unprojected: Key,
    /// The last entry that is projected.
    projected: u64,
    /// The entry every replica has applied.
    applied: u64,
}

/// Node 1 leads partition 0 at epoch 1 with nodes 0 and 2 following, then
/// hands it to its owner, node 0. Node 2 takes no part; `prepare` runs on it
/// before the hand-off.
async fn hand_over(prepare: impl FnOnce(&ServerImpl)) -> HandedOver {
    let (node0, node1, node2, handles, owner_addr) = boot_handoff_incumbent().await;
    await_learner(&node2).await;
    await_lineage(&node2, (1, OLD)).await;
    prepare(&node2);

    node1.handle_handoff_request(0, 0, owner_addr).await;
    assert_owner_adopts_fence(&node0, (NEW.epoch, NEW.promoter)).await;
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
    let projected = applied_index(&owner).await;
    let unprojected = end_on_partition0(&node0).await;
    let applied = applied_index(&owner).await;
    for replica in [&node1, &node2] {
        await_applied(replica, applied).await;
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
    HandedOver {
        nodes: [node0, node1, node2],
        handles,
        with_digest,
        digest_lost,
        unprojected,
        projected,
        applied,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_third_replica_reaps_projected_instances_after_a_handoff() {
    let mut member = None;
    let c = hand_over(|node2| member = node2.raft_registry().get(0)).await;
    let [node0, node1, node2] = &c.nodes;
    let nodes = [node0, node1, node2];

    // The digest path works, and the incumbent, which took part in the
    // hand-off, accepts the mark.
    let reaped = tick_until(nodes, async || {
        !holds(node2, c.with_digest).await && !holds(node1, c.digest_lost).await
    })
    .await;
    assert!(reaped, "digest on node 2, mark on node 1");

    let reaped = tick_until(nodes, async || !holds(node2, c.digest_lost).await).await;
    assert!(
        reaped,
        "node 2 never reaped the instance whose digest was lost: the owner marks {:?}, node 2 \
         follows {:?}",
        lineage(node0),
        lineage(node2)
    );
    for replica in [node1, node2] {
        assert!(holds(replica, c.unprojected).await, "not projected yet");
        let metrics = metrics_body(replica).await;
        assert!(
            metrics.contains("nanobpm_instances_awaiting_projection{partition=\"0\"} 1\n"),
            "the gauge counts the one instance kept: {metrics}"
        );
    }
    assert!(
        Arc::ptr_eq(
            &member.expect("node 2 hosts p0"),
            &node2.raft_registry().get(0).expect("hosted")
        ),
        "node 2 keeps its member: it was on this log all along"
    );
    rf3_harness::shutdown(nodes, c.handles).await;
}

/// A replica with a recorded adoption follows the log's new name only once that
/// is on disk: while the record cannot be written, its register and its shells
/// stay. A restart then follows the new lineage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_third_replica_records_the_handed_over_lineage_before_it_follows_it() {
    let root = tempfile::tempdir().expect("tempdir");
    let recorded = || {
        let record = read_record(root.path()).expect("readable");
        let entry = record.and_then(|r| r.of(0)).expect("p0 is recorded");
        (entry.epoch, entry.leader)
    };
    let (old, new) = ((OLD.epoch, OLD.promoter), (NEW.epoch, NEW.promoter));
    let c = hand_over(|node2| {
        set_promotion_root(node2, root.path());
        record_adoption(root.path(), 2, 0, old.0, old.1).expect("recorded");
    })
    .await;
    let [node0, node1, node2] = &c.nodes;
    let nodes = [node0, node1, node2];
    assert_eq!(node2.receiver_adopted_for(0), Some(old), "its adoption");

    // The mark proves the new name, but the record cannot be written.
    let blocked = block_record_writes(root.path());
    let origin = node0.mark_origins().read(0).expect("the owner leads");
    let mark = node0.outbound_mark(0, origin, c.projected);
    await_lineage(node2, (0, OLD)).await;
    let held = node2.mark_origins().read(0).expect("node 2 follows");
    assert_eq!(
        crate::handed_over_log::handed_over_register(held, mark, 2),
        Some(new),
        "the mark is the proof"
    );
    let digest = tick_until(nodes, async || !holds(node2, c.with_digest).await).await;
    assert!(digest, "the frames of the owner reach node 2");
    for _ in 0..5 {
        node2.apply_retirement_watermark(0, 0, Some(mark));
        assert_eq!(node2.promotion_register(0), Some(old), "not recorded yet");
        assert_eq!(node2.receiver_adopted_for(0), Some(old));
        // Runs after the job the mark queued on the same engine.
        for key in [c.digest_lost, c.unprojected] {
            assert!(holds(node2, key).await, "the mark is not accepted yet");
        }
    }
    assert_eq!(recorded(), old, "the record is unchanged");

    // The owner sends the mark again: the retry records the lineage.
    std::fs::remove_dir(&blocked).expect("writable again");
    let reaped = tick_until(nodes, async || !holds(node2, c.digest_lost).await).await;
    assert!(reaped, "the retry moves the register");
    assert_eq!(recorded(), new);
    assert_eq!(node2.promotion_register(0), Some(new));
    assert_eq!(node2.receiver_adopted_for(0), Some(new));
    assert!(holds(node2, c.unprojected).await, "not projected yet");

    // Node 2 restarts on the disk it left: all it knew in memory is gone.
    let member = node2.raft_registry().get(0).expect("node 2 hosts p0");
    member.crash().await.expect("a crash");
    drop(member);
    node2.raft_registry().remove_for_test(0);
    node2.promotion_epoch.lock().unwrap().remove(&0);
    node2.receiver_adopted.lock().unwrap().remove(&0);
    node2.receiver_adopted_member.lock().unwrap().remove(&0);
    node2.restart_lineage_gate();
    let adopted = node2.recover_adopted_lineages_at_boot(node2.engine.topology())[&0];
    assert_eq!(node2.promotion_register(0), Some(new), "from the record");
    let engine = node2.rebuild_engine_for_receiver(0).await.expect("engine");
    let transport = node2.raft_transport_for_start().await;
    node2
        .host_adopted_receiver(0, adopted, engine, transport)
        .await;
    await_lineage(node2, (0, NEW)).await;
    await_applied(node2, c.applied).await;
    let reaped = tick_until(nodes, async || !holds(node2, c.digest_lost).await).await;
    assert!(reaped, "the restarted replica accepts the marks");
    assert!(holds(node2, c.unprojected).await, "not projected yet");
    rf3_harness::shutdown(nodes, c.handles).await;
}
