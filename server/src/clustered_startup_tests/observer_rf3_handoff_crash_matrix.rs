//! #4404: requester-side crash-point matrix for the leader-durable hand-off
//! (#4303).
//!
//! The main-path tests in `observer_rf3.rs` crash the hand-off target once,
//! after its voting role committed. This matrix crashes the requester at every
//! step of the hand-off (the incumbent's core is stopped too, but it is an
//! in-memory observer and is neither recovered nor checked), with and without
//! a stale formed-epoch marker on disk, and checks the requester side of the
//! single-resumer invariant (ADR 0072) at each point. The voting role is
//! taken with `initialize` on a fresh group, not a snapshot install and
//! `change_voters_to` from a populated incumbent. The incumbent side is
//! covered by `observer_rf3_handoff_incumbent_crash_matrix.rs` (#4475).
//!
//! - before the voting role commits, the requester holds no lineage, so
//!   recovery never resumes it as a voter; a re-driven hand-off still makes
//!   it a durable committed voter (catch-up can finish);
//! - once the voting role committed, recovery resumes exactly that voter
//!   from its durable log with every committed entry.
//!
//! A separate test races two promotions of the same partition and checks
//! that exactly one receiver is hosted and the hand-off still completes.

use super::*;

/// The hand-off steps a crash can follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CrashPoint {
    /// The requester durably reserved the hand-off epoch.
    Reservation,
    /// The ACK rebuilt the receiver on an empty durable log.
    DurableRebuild,
    /// The receiver was checked to start empty (`ensure_fresh_receiver_state`).
    /// No snapshot is installed here: this only checks the receiver holds no
    /// prior state before it takes the voting role.
    EmptyReceiverCheck,
    /// The voting role (`change_voters_to` the requester) committed.
    Confirmation,
    /// The hand-off completed and retired the reservation record.
    Released,
}

const CRASH_POINTS: [CrashPoint; 5] = [
    CrashPoint::Reservation,
    CrashPoint::DurableRebuild,
    CrashPoint::EmptyReceiverCheck,
    CrashPoint::Confirmation,
    CrashPoint::Released,
];

const ME: u64 = 1;

/// The requester's committed sole-voter role on `p`.
fn committed_sole_voter(node: &ServerImpl, p: u64) -> bool {
    node.raft_registry().get(p).is_some_and(|r| {
        let m = r.raft.metrics().borrow().clone();
        m.membership_config
            .membership()
            .voter_ids()
            .any(|v| v == ME)
            && crate::promoted_lineage_server::membership_provably_committed(
                m.membership_config.log_id().as_ref().map(|l| l.index),
                m.last_applied.as_ref().map(|l| l.index),
            )
    })
}

/// Drives the hand-off on the requester from the adopted receiver up to and
/// including `stop`, returning the committed index once the vote moved.
async fn drive_to(node: &ServerImpl, p: u64, offer: u64, stop: CrashPoint) -> Option<u64> {
    let observer = u64::from(OBSERVER);
    if stop == CrashPoint::Reservation {
        // The reservation names the epoch above the adopted lineage.
        node.reserve_handoff_epoch(p, offer + 1, Some(observer))
            .expect("reserved");
        return None;
    }
    node.handle_handoff_ack(p, offer, true, Some(observer))
        .await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(
        receiver.has_durable_log(),
        "{stop:?}: the hand-off target is durable before it confirms"
    );
    if stop == CrashPoint::DurableRebuild {
        return None;
    }
    receiver
        .ensure_fresh_receiver_state()
        .await
        .expect("it starts empty");
    if stop == CrashPoint::EmptyReceiverCheck {
        return None;
    }
    let mut members = std::collections::BTreeMap::new();
    members.insert(ME, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    assert!(
        eventually(|| committed_sole_voter(node, p)).await,
        "{stop:?}: the voting role commits"
    );
    let committed = receiver.raft.metrics().borrow().last_applied?.index;
    if stop == CrashPoint::Released {
        assert!(node.release_adoption_after_handoff(p).await, "retired");
    }
    Some(committed)
}

async fn crash_at(point: CrashPoint, stale_marker: bool) {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let incumbent = &nodes[OBSERVER as usize];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    if stale_marker {
        // A marker left by an older, lower-epoch lineage of this member.
        let marker = node.formed_epoch_marker(p).expect("marker path");
        std::fs::create_dir_all(marker.parent().expect("parent")).expect("dir");
        std::fs::write(&marker, "7").expect("stale marker");
    }
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    let committed = drive_to(node, p, 99, point).await;

    // Crash: the requester's core and the incumbent's core both stop.
    let crashed = node.raft_registry().get(p).expect("requester core");
    crashed.raft.shutdown().await.ok();
    if let Some(inc) = incumbent.raft_registry().get(p) {
        inc.raft.shutdown().await.ok();
    }
    let resumed = node.recover_shutdown_partition(p).await;

    match committed {
        Some(committed) => {
            assert!(resumed, "{point:?}/{stale_marker}: the voter is resumed");
            let core = node.raft_registry().get(p).expect("core");
            assert!(!Arc::ptr_eq(&core, &crashed), "{point:?}: a rebuilt core");
            assert!(core.has_durable_log(), "{point:?}: on the durable log");
            assert!(
                crate::promoted_lineage_server::voting_role_evidence(&core, ME)
                    .await
                    .unwrap_or(false),
                "{point:?}/{stale_marker}: the voter set still names this node"
            );
            assert!(
                eventually(|| core
                    .raft
                    .metrics()
                    .borrow()
                    .last_log_index
                    .is_some_and(|i| i >= committed))
                .await,
                "{point:?}/{stale_marker}: the committed lineage survived"
            );
            if stale_marker {
                let marker = node.formed_epoch_marker(p).expect("marker path");
                let formed: u64 = std::fs::read_to_string(marker)
                    .expect("marker")
                    .trim()
                    .parse()
                    .expect("epoch");
                assert!(formed >= 99, "the stale marker was raised: {formed}");
            }
        }
        None => {
            // No voting role committed: nothing may resume as a voter.
            if let Some(core) = node.raft_registry().get(p) {
                assert!(
                    !crate::promoted_lineage_server::voting_role_evidence(&core, ME)
                        .await
                        .unwrap_or(false),
                    "{point:?}/{stale_marker}: no voter without a committed role"
                );
            }
            // Catch-up can still finish: a re-driven hand-off at a newer
            // offer makes the requester a durable committed voter.
            assert!(
                node.handle_promotion(p, 100, observer).await,
                "{point:?}/{stale_marker}: re-adopted after the crash"
            );
            let committed = drive_to(node, p, 100, CrashPoint::Released)
                .await
                .expect("the vote moved");
            let core = node.raft_registry().get(p).expect("core");
            assert!(core.has_durable_log(), "{point:?}: a durable voter");
            assert!(
                core.raft
                    .metrics()
                    .borrow()
                    .last_applied
                    .is_some_and(|l| l.index >= committed),
                "{point:?}/{stale_marker}: the receiver completed catch-up"
            );
        }
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #4404 (requester side only): crash the requester after every hand-off
/// step, with and without a stale formed-epoch marker; the requester never
/// resumes as a voter before its role commits, resumes exactly as the
/// committed voter afterwards, and a re-driven hand-off still completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_crash_at_any_step_leaves_one_resumable_voter() {
    for stale_marker in [false, true] {
        for point in CRASH_POINTS {
            crash_at(point, stale_marker).await;
        }
    }
}

/// #4404: two promotions of the same partition race; exactly one receiver
/// is hosted and the hand-off it accepts still makes a durable voter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_promotions_host_one_receiver_that_completes_the_handoff() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    use std::future::Future;
    use std::sync::atomic::Ordering::SeqCst;
    use std::task::Poll;
    let probe = node.rebuild_depth_probe.clone();
    let original = node.raft_registry().get(p).expect("the boot core");
    // Hold the rebuild lock so both promotions queue on it, then release:
    // the probe proves the rebuilds never overlapped and none orphaned a
    // live predecessor outside the registry.
    let guard = node.partition_rebuild_lock(p).lock_owned().await;
    let mut first_promo = Box::pin(node.handle_promotion(p, 99, observer));
    let mut second_promo = Box::pin(node.handle_promotion(p, 100, observer));
    let _ = std::future::poll_fn(|cx| {
        Poll::Ready((
            first_promo.as_mut().poll(cx).is_pending(),
            second_promo.as_mut().poll(cx).is_pending(),
        ))
    })
    .await;
    assert_eq!(
        probe.peak.load(SeqCst),
        0,
        "no promotion rebuilt while the rebuild lock is held"
    );
    drop(guard);
    let (a, b) = tokio::join!(first_promo, second_promo);
    assert!(a || b, "at least one promotion is adopted");
    assert!(
        probe.peak.load(SeqCst) <= 1,
        "the rebuilds never overlapped"
    );
    assert_eq!(
        probe.live_predecessors.load(SeqCst),
        0,
        "every rebuild shut down its predecessor"
    );
    assert!(
        original.is_shutdown(),
        "the boot core was retired, not orphaned"
    );
    let pinned = node.receiver_adopted_for(p);
    assert!(pinned.is_some(), "exactly one adoption is pinned");
    let first = node.raft_registry().get(p).expect("one receiver");
    assert!(
        node.is_adopted_receiver(p),
        "the hosted core is the adopted receiver"
    );
    // The newest offer wins the hand-off.
    let committed = drive_to(node, p, 100, CrashPoint::Released)
        .await
        .expect("the vote moved");
    let core = node.raft_registry().get(p).expect("core");
    assert!(!Arc::ptr_eq(&core, &first), "rebuilt on the durable log");
    assert!(
        first.is_shutdown(),
        "the replaced receiver is not left live"
    );
    assert_eq!(
        probe.live_predecessors.load(SeqCst),
        0,
        "no live core orphaned by the durable rebuild"
    );
    assert!(core.has_durable_log(), "a durable voter");
    assert!(
        core.raft
            .metrics()
            .borrow()
            .last_applied
            .is_some_and(|l| l.index >= committed),
        "the receiver completed catch-up"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// An owned partition of node 1, its data directory, and the cluster.
async fn owned_with_root() -> (
    Vec<ServerImpl>,
    Vec<tokio::task::JoinHandle<()>>,
    u64,
    tempfile::TempDir,
) {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    (nodes, handles, p, root)
}

/// Stops node 1's member of `p` and forgets its process state.
async fn restart_member(node: &ServerImpl, p: u64) {
    let core = node.raft_registry().get(p).expect("core");
    core.raft.shutdown().await.ok();
    drop(core);
    node.raft_registry().remove_for_test(p);
    node.handoff_reservation
        .lock()
        .expect("reservations")
        .remove(&p);
    node.restart_lineage_gate();
}

/// #4773 review: a restarted hand-off target that may be the sole voter waits
/// for its peers like every other copy, and reports what it holds, under the
/// epoch the reservation assigned rather than the lower one it was offered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reserved_voter_is_gated_under_its_transferred_epoch_after_a_restart() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    let observer = u64::from(OBSERVER);
    // An older lineage of this member raises the reservation above the offer.
    let marker = node.formed_epoch_marker(p).expect("marker path");
    std::fs::create_dir_all(marker.parent().expect("parent")).expect("dir");
    std::fs::write(&marker, "500").expect("marker");
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    let committed = drive_to(node, p, 99, CrashPoint::Confirmation)
        .await
        .expect("the vote moved");
    let dir = node.raft_member_dir(p).expect("dir");
    // A real transfer starts from the incumbent's snapshot.
    let core = node.raft_registry().get(p).expect("core");
    core.raft.trigger().snapshot().await.expect("snapshot");
    assert!(
        eventually(|| matches!(
            crate::raft::probe_handoff_target_dir(&dir),
            Ok(crate::raft::HandoffTargetDir::Seeded(_))
        ))
        .await,
        "the snapshot is published"
    );
    drop(core);
    let stamped = crate::self_promotion::stamped_epoch(&dir).expect("stamp");
    assert!(
        stamped.is_some_and(|e| e > 500),
        "stamped with the transferred epoch before the vote moves: {stamped:?}"
    );

    restart_member(node, p).await;
    node.read_lineages_at_boot(|_| false).await;
    assert!(node.lineage_held(p), "it waits for its peers");
    let (epoch, entries) = node.known_disk_copy(p).expect("its copy is reported");
    assert_eq!(Some(epoch), stamped);
    assert!(entries > committed, "every committed entry is counted");
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: proposals stay held when the transferred epoch cannot be
/// made durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unstampable_handoff_is_not_released() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    assert!(
        node.handle_promotion(p, 99, u64::from(OBSERVER)).await,
        "adopted"
    );
    drive_to(node, p, 99, CrashPoint::Confirmation)
        .await
        .expect("the vote moved");
    let dir = node.raft_member_dir(p).expect("dir");
    let stamp = dir.join("lineage.json");
    std::fs::remove_file(&stamp).expect("the receiver was stamped");
    std::fs::create_dir(&stamp).expect("block the stamp");
    assert!(!node.release_adoption_after_handoff(p).await, "refused");
    std::fs::remove_dir(&stamp).expect("unblock");
    assert!(node.release_adoption_after_handoff(p).await, "retried");
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: boot inspection waits for a rebuild of the partition, and a
/// promotion that comes first keeps this node's newer copy before any
/// hand-off can discard it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_during_boot_keeps_the_newer_copy_on_disk() {
    let (nodes, handles, p, root) = owned_with_root().await;
    let node = &nodes[1];
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    drive_to(node, p, 99, CrashPoint::Released)
        .await
        .expect("the vote moved");
    let dir = node.raft_member_dir(p).expect("dir");
    crate::self_promotion::stamp(&dir, 900).expect("a newer lineage");
    restart_member(node, p).await;
    // What this process remembers of the hand-off is gone too.
    node.promotion_epoch.lock().expect("register").remove(&p);

    let guard = node.partition_rebuild_lock(p).lock_owned().await;
    {
        let mut boot = Box::pin(node.read_lineages_at_boot(|_| false));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), &mut boot)
                .await
                .is_err(),
            "boot does not touch a directory a rebuild owns"
        );
    }
    drop(guard);

    assert!(node.handle_promotion(p, 200, observer).await, "adopted");
    let kept = || {
        let raft = dir.parent().expect("raft dir");
        std::fs::read_dir(raft)
            .expect("listing")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".diverged-900-"))
            .count()
    };
    assert_eq!(kept(), 1, "the newer copy is kept under {:?}", root.path());
    assert_eq!(
        node.known_disk_copy(p),
        Some((0, 0)),
        "an empty directory is left on record, so hosting can be retried"
    );
    node.read_lineages_at_boot(|_| false).await;
    assert!(
        !node.lineage_held(p),
        "a member already hosted is not inspected again"
    );
    assert!(node.keep_newer_copy(p, 200).await);
    assert_eq!(kept(), 1, "a retry does not archive again");
    shutdown_cluster(&nodes, handles).await;
}
