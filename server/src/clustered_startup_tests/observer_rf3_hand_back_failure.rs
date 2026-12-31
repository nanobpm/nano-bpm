//! #4104 with #4312: an operator hand-back seen by a disk-backed bystander
//! whose adoption record cannot be written.
//!
//! The observer and the new voter are in memory here (the disk-backed pair is
//! `observer_rf3_durable_hand_back`), the third replica is not: it records the
//! lineage it follows. Voter 1 is the bystander, voter 0 takes the vote, voter 2 never
//! leaves the lost lineage.

use super::adoption_failure_matrix::{RECORD_FAULTS, RecordFault};
use super::*;

const LOST: u64 = 2;

type Cluster = (Vec<ServerImpl>, Vec<tokio::task::JoinHandle<()>>);

/// Hands every partition back to voter 0 while voter 1, whose records are
/// under `root`, follows the promoted observer and applied the hand-back.
/// Returns the registers of the promotion.
async fn hand_back_beside_a_durable_bystander(
    mode: ReplicationMode,
    root: &std::path::Path,
) -> (Cluster, Vec<Option<(u64, u64)>>) {
    let (nodes, _peers, handles) = boot_observer_cluster(mode).await;
    let promoted = promote_beside_a_durable_bystander(&nodes, root).await;
    ((nodes, handles), promoted)
}

/// Promotes the observer of `nodes` while voter 1 records what it follows
/// under `root`, then lets voters 0 and 1 catch up with it. Returns the
/// registers of the promotion.
async fn promote_beside_a_durable_bystander(
    nodes: &[ServerImpl],
    root: &std::path::Path,
) -> Vec<Option<(u64, u64)>> {
    set_promotion_root(&nodes[1], root);
    lose_every_voter(nodes).await;
    let observer = &nodes[OBSERVER as usize];
    let report = observer.promote_observer(1).await.expect("promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    let promoted = registers_of(observer);
    for v in [0, 1] {
        set_link(nodes, v, OBSERVER, true).await;
    }
    set_link(nodes, 0, 1, true).await;
    for v in [0usize, 1] {
        assert!(applies_every_log(&nodes[v], observer).await, "voter {v}");
    }
    assert_eq!(recorded(root), promoted, "voter 1 recorded the promotion");
    promoted
}

/// The adopted `(epoch, leader)` on disk under `root`, per partition.
fn recorded(root: &std::path::Path) -> Vec<Option<(u64, u64)>> {
    let record = crate::adopted_lineage::read_record(root).expect("readable");
    (0..3u64)
        .map(|p| {
            let entry = record.as_ref().and_then(|r| r.of(p));
            entry.map(|e| (e.epoch, e.leader))
        })
        .collect()
}

/// `node` answers no Vote and no AppendEntries of `sender`.
async fn refuses(node: &ServerImpl, p: u64, sender: u64, when: &str) {
    for request in [vote_from(sender, 1_000), append_from(sender, 1_000)] {
        let reply = dispatch_to(node, p, request).await;
        assert!(reply.is_err(), "{when}: p{p} answered {sender}: {reply:?}");
    }
}

/// Whether the inbound guard of `node` admits `sender`, without sending it
/// anything that would disturb the group.
async fn admits(node: &ServerImpl, p: u64, sender: u64) -> bool {
    let part = node.raft_registry().get(p).expect("member");
    node.refuse_unadopted_raft_sender(p, &part, &vote_from(sender, 1_000))
        .await
        .is_ok()
}

/// The bystander applied the committed hand-back but cannot record it. It
/// stays on the inherited log, still pinned: the lost lineage is refused and
/// the new voter admitted. An announcement it cannot record either fences it
/// (#4312) against everyone, and no register follow lifts that. Once the
/// record can be written, the re-announcement is acknowledged on a new
/// receiver, and one more is a duplicate that rebuilds nothing.
async fn an_unrecorded_hand_back_keeps_the_bystander_fenced(
    mode: ReplicationMode,
    fault: RecordFault,
) {
    let at = format!("{mode:?} {fault:?}");
    let root = tempfile::tempdir().expect("tempdir");
    let ((nodes, handles), promoted) =
        hand_back_beside_a_durable_bystander(mode, root.path()).await;
    let node = &nodes[1];
    fault.inject(root.path());
    hand_back_to_voter_0(&nodes).await;
    assert!(applies_every_log(node, &nodes[0]).await, "{at}: applies it");
    for p in 0..3u64 {
        let part = node.raft_registry().get(p).expect("member");
        assert!(
            eventually(|| part.applied_membership().membership().voter_ids().eq([0])).await,
            "{at}: p{p} applied the final membership"
        );
    }
    node.follow_moved_votes();
    assert_eq!(registers_of(node), promoted, "{at}: not moved unrecorded");

    let p = 0;
    let (epoch, _) = promoted[0].expect("promoted p0");
    let moved = Some((epoch + 1, 0));
    assert!(!node.promotion_adoption_pending(p), "{at}");
    refuses(node, p, LOST, &at).await;
    assert!(admits(node, p, 0).await, "{at}: voter 0 still replicates");

    assert!(
        !node.handle_promotion(p, epoch + 1, 0).await,
        "{at}: an unrecorded hand-back is not acknowledged"
    );
    for _ in 0..2 {
        assert!(node.promotion_adoption_pending(p), "{at}: fenced");
        for sender in [0, LOST, u64::from(OBSERVER)] {
            refuses(node, p, sender, &at).await;
        }
        assert_old_core_is_inert(node, p).await;
        node.follow_moved_votes();
    }

    fault.heal(root.path());
    assert!(
        node.handle_promotion(p, epoch + 1, 0).await,
        "{at}: the re-announcement is acknowledged"
    );
    assert_eq!(recorded(root.path())[0], moved, "{at}");
    assert_eq!(node.receiver_adopted_for(p), moved, "{at}");
    let receiver = p0_part(node);
    assert!(
        node.handle_promotion(p, epoch + 1, 0).await,
        "{at}: a duplicate is acknowledged"
    );
    assert!(Arc::ptr_eq(&receiver, &p0_part(node)), "{at}: not rebuilt");
    refuses(node, p, LOST, &at).await;
    assert!(admits(node, p, 0).await, "{at}");

    // The partitions no announcement reached follow in place.
    node.follow_moved_votes();
    let all_moved: Vec<_> = promoted
        .iter()
        .map(|r| r.map(|(epoch, _)| (epoch + 1, 0)))
        .collect();
    assert_eq!(registers_of(node), all_moved, "{at}");
    assert_eq!(recorded(root.path()), all_moved, "{at}");
    shutdown_cluster(&nodes, handles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unrecorded_hand_back_keeps_the_bystander_fenced_quorum() {
    for fault in RECORD_FAULTS {
        an_unrecorded_hand_back_keeps_the_bystander_fenced(ReplicationMode::Quorum, fault).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unrecorded_hand_back_keeps_the_bystander_fenced_leader_durable() {
    for fault in RECORD_FAULTS {
        an_unrecorded_hand_back_keeps_the_bystander_fenced(ReplicationMode::LeaderDurable, fault)
            .await;
    }
}

/// Crashes voter 1 and restarts it over its records under `root`, with every
/// link cut and nothing serving its address yet.
async fn restart_the_bystander(
    nodes: &[ServerImpl],
    mode: ReplicationMode,
    root: &std::path::Path,
) -> ServerImpl {
    // First, so the new voter cannot announce to the crashed process, which
    // still serves its connections here and would record the move.
    for n in [0, 2, 3] {
        set_link(nodes, 1, n, false).await;
    }
    crash_members(&nodes[1]).await;
    let mut node = restart_process(&nodes[1]);
    node.replication_mode = mode;
    set_promotion_root(&node, root);
    for n in [0, 2, 3] {
        node.peers.fail_node(n).await;
    }
    tokio::time::timeout(std::time::Duration::from_secs(90), node.raft_bootstrap())
        .await
        .expect("the restarted bystander boots");
    node
}

/// The bystander acknowledged the new voter, then restarted before it recorded
/// the moved lineage, so its empty receiver refuses that voter. The new voter's
/// own fence loop announces the lineage to it again, over the real links, and
/// it catches up. Red before the fix: openraft keeps the acknowledgement of
/// the lost member across the refusals, so the loop never announced again.
async fn a_bystander_that_forgot_the_hand_back_is_announced_to_again(mode: ReplicationMode) {
    let at = format!("{mode:?}");
    let root = tempfile::tempdir().expect("tempdir");
    let ServedCluster {
        nodes,
        listeners,
        mut handles,
        accepted,
    } = start_served_cluster_in_mode(&[OBSERVER], mode).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "{at}: every partition elects a leader"
    );
    let promoted = promote_beside_a_durable_bystander(&nodes, root.path()).await;
    hand_back_to_voter_0(&nodes).await;
    assert!(applies_every_log(&nodes[1], &nodes[0]).await, "{at}");
    let acknowledged = |p| {
        let part = nodes[0].raft_registry().get(p).expect("member");
        let metrics = part.raft.metrics().borrow().clone();
        metrics
            .replication
            .is_some_and(|r| r.get(&1).is_some_and(Option::is_some))
    };
    assert!(
        eventually(|| (0..3).all(acknowledged)).await,
        "{at}: the bystander acknowledged the new voter"
    );
    let node = restart_the_bystander(&nodes, mode, root.path()).await;
    assert_eq!(recorded(root.path()), promoted, "{at}: not recorded");
    for p in 0..3 {
        assert!(!admits(&node, p, 0).await, "{at}: p{p} refuses voter 0");
    }

    // The restarted process takes over the address of the crashed one.
    handles[1].abort();
    assert!(
        eventually(|| handles[1].is_finished() && accepted[1].open() == 0).await,
        "{at}: the crashed process serves nobody"
    );
    (handles[1], _) = serve_peer_facing(&node, same_socket(&listeners[1]));
    nodes[0].peers.heal_node(1).await;
    node.peers.heal_node(0).await;
    let mut loops = spawn_scheduled_reconcile(&nodes[..1], mode);
    loops.extend(spawn_scheduled_reconcile(std::slice::from_ref(&node), mode));

    let moved: Vec<_> = promoted
        .iter()
        .map(|r| r.map(|(epoch, _)| (epoch + 1, 0)))
        .collect();
    assert!(
        eventually(|| recorded(root.path()) == moved).await,
        "{at}: announced to again, recorded {:?}",
        recorded(root.path())
    );
    assert!(
        applies_every_log(&node, &nodes[0]).await,
        "{at}: catches up with the new voter"
    );
    for p in 0..3 {
        refuses(&node, p, LOST, &at).await;
        assert!(
            eventually(|| {
                let part = nodes[0].raft_registry().get(p).expect("member");
                !part.last_rpc_failed(1)
            })
            .await,
            "{at}: p{p} answers the new voter again"
        );
    }
    for h in loops {
        h.abort();
    }
    shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
    shutdown_cluster(&nodes, handles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_that_forgot_the_hand_back_is_announced_to_again_quorum() {
    a_bystander_that_forgot_the_hand_back_is_announced_to_again(ReplicationMode::Quorum).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_that_forgot_the_hand_back_is_announced_to_again_leader_durable() {
    a_bystander_that_forgot_the_hand_back_is_announced_to_again(ReplicationMode::LeaderDurable)
        .await;
}

/// The bystander restarts during a hand-back, before or after it recorded the
/// move. It boots an empty receiver of the recorded lineage, which refuses the
/// lost one. The new voter's announcement is not acknowledged while it cannot
/// be recorded, and is once it can: the receiver then catches up.
async fn a_restarted_bystander_follows_the_re_announcement(
    mode: ReplicationMode,
    moved_first: bool,
) {
    let at = format!("{mode:?}, recorded before the restart: {moved_first}");
    let root = tempfile::tempdir().expect("tempdir");
    let ((nodes, handles), promoted) =
        hand_back_beside_a_durable_bystander(mode, root.path()).await;
    hand_back_to_voter_0(&nodes).await;
    assert!(applies_every_log(&nodes[1], &nodes[0]).await, "{at}");
    let (epoch, _) = promoted[0].expect("promoted p0");
    let moved = Some((epoch + 1, 0));
    let before = if moved_first {
        assert!(
            eventually(|| {
                nodes[1].follow_moved_votes();
                recorded(root.path())[0] == moved
            })
            .await,
            "{at}: records the move"
        );
        moved
    } else {
        promoted[0]
    };
    assert_eq!(recorded(root.path())[0], before, "{at}");
    let node = restart_the_bystander(&nodes, mode, root.path()).await;
    let p = 0;
    assert_eq!(voters_of(&node, p), Vec::<u64>::new(), "{at}: empty");
    assert_eq!(node.receiver_adopted_for(p), before, "{at}");
    refuses(&node, p, LOST, &at).await;
    assert_eq!(admits(&node, p, 0).await, moved_first, "{at}: voter 0");

    if !moved_first {
        RecordFault::FileSync.inject(root.path());
        assert!(!node.handle_promotion(p, epoch + 1, 0).await, "{at}");
        for sender in [0, LOST, u64::from(OBSERVER)] {
            refuses(&node, p, sender, &at).await;
        }
        RecordFault::FileSync.heal(root.path());
    }
    assert!(
        node.handle_promotion(p, epoch + 1, 0).await,
        "{at}: the re-announcement is acknowledged"
    );
    assert_eq!(recorded(root.path())[0], moved, "{at}");
    assert_eq!(node.receiver_adopted_for(p), moved, "{at}");
    refuses(&node, p, LOST, &at).await;
    refuses(&node, p, u64::from(OBSERVER), &at).await;
    assert!(admits(&node, p, 0).await, "{at}: voter 0 is admitted");
    shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
    shutdown_cluster(&nodes, handles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_restarted_before_recording_the_hand_back_follows_it_quorum() {
    a_restarted_bystander_follows_the_re_announcement(ReplicationMode::Quorum, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_restarted_after_recording_the_hand_back_follows_it_quorum() {
    a_restarted_bystander_follows_the_re_announcement(ReplicationMode::Quorum, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_restarted_before_recording_the_hand_back_follows_it_leader_durable() {
    a_restarted_bystander_follows_the_re_announcement(ReplicationMode::LeaderDurable, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_restarted_after_recording_the_hand_back_follows_it_leader_durable() {
    a_restarted_bystander_follows_the_re_announcement(ReplicationMode::LeaderDurable, true).await;
}

/// Both self-promotion paths claim past the epoch a hand-back assigns. Red
/// before the fix: the gated path (#4684) claimed `epoch + 1`, the identity
/// every replica gives the handed-back log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gated_self_promotion_skips_the_hand_back_epoch() {
    let (epoch, p) = (99, 0);
    for root in [None, Some(tempfile::tempdir().expect("tempdir"))] {
        let mut node = unbooted_voter();
        node.replication_mode = ReplicationMode::LeaderDurable;
        if let Some(root) = &root {
            set_promotion_root(&node, root.path());
        }
        let gated = root.is_some();
        assert_eq!(node.lineage_gated(), gated);
        let promoted = (epoch, u64::from(OBSERVER));
        node.promotion_epoch
            .lock()
            .expect("register")
            .insert(p, promoted);
        let claimed = if gated {
            node.reserve_promotion_for_test(p);
            let view = crate::self_promotion_server::LineageView::default();
            node.claim_reserved_epoch(p, 0, &view)
        } else {
            Some(node.next_promotion_epoch(p))
        };
        assert_eq!(claimed, Some(epoch + 2), "gated {gated}");
        shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
    }
}
