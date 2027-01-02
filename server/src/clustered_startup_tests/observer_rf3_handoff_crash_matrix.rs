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
use crate::self_promotion_server::LineageView;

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
        let m = r.raft.metrics().borrow_watched().clone();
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
    drive_from(node, p, u64::from(OBSERVER), offer, stop).await
}

/// [`drive_to`] for a hand-off from `incumbent`.
async fn drive_from(
    node: &ServerImpl,
    p: u64,
    incumbent: u64,
    offer: u64,
    stop: CrashPoint,
) -> Option<u64> {
    if stop == CrashPoint::Reservation {
        // The reservation names the epoch above the adopted lineage.
        node.reserve_handoff_epoch(p, offer + 1, Some(incumbent))
            .expect("reserved");
        return None;
    }
    node.handle_handoff_ack(p, offer, true, Some(incumbent))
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
    let committed = receiver.raft.metrics().borrow_watched().last_applied?.index;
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
                    .borrow_watched()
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
                    .borrow_watched()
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
            .borrow_watched()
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
    // Joined: no snapshot work or log flush of the old member may still write
    // into the directory the caller inspects or replaces.
    core.crash().await.expect("joined crash");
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
    crate::self_promotion::stamp(&dir, 900, crate::self_promotion::GaveUp::Nothing)
        .expect("a newer lineage");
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
    assert!(node.keep_newer_copy(p, (200, observer), 200).await);
    assert_eq!(kept(), 1, "a retry does not archive again");
    shutdown_cluster(&nodes, handles).await;
}

/// The epochs in the names of the copies of `dir` kept for the operator.
fn kept_copies(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_dir(dir.parent().expect("raft dir"))
        .expect("listing")
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".diverged-"))
        .collect()
}

/// #5100: a hand-off moved the vote to node 1, whose first recovery tick has
/// not come yet, so what it holds is not on record. Another lineage is
/// announced or handed over: the copy is kept all the same, also when only its
/// stamp cannot be read at first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_over_copy_is_kept_before_the_first_tick() {
    for announced in [true, false] {
        let (nodes, handles, p, _root) = owned_with_root().await;
        let node = &nodes[1];
        let observer = u64::from(OBSERVER);
        assert!(node.handle_promotion(p, 99, observer).await, "adopted");
        drive_to(node, p, 99, CrashPoint::Released)
            .await
            .expect("the vote moved");
        let dir = node.raft_member_dir(p).expect("dir");
        let stamp = dir.join("lineage.json");
        let stamped = std::fs::read(&stamp).expect("the receiver was stamped");
        assert_eq!(node.known_disk_copy(p), None, "no tick recorded it");
        // The observer does not lead at epoch 200, so it cannot vouch for it.
        let replaced = async || {
            if announced {
                node.handle_promotion(p, 200, observer).await
            } else {
                node.keep_copy_before_handoff(p, Some(observer), 200).await
            }
        };

        std::fs::remove_file(&stamp).expect("removed");
        std::fs::create_dir(&stamp).expect("block the stamp");
        assert!(!replaced().await, "announced: {announced}");
        std::fs::remove_dir(&stamp).expect("unblock");
        std::fs::write(&stamp, stamped).expect("the stamp is back");

        assert!(replaced().await, "announced: {announced}");
        if !announced {
            assert!(dir.with_extension("keep.json").exists(), "it is marked");
            crate::self_promotion::discard_or_keep(&dir).expect("discarded");
        }
        let kept = kept_copies(&dir);
        assert!(
            matches!(&kept[..], [one] if one.contains(".diverged-100-")),
            "announced: {announced}, {kept:?}"
        );
        shutdown_cluster(&nodes, handles).await;
    }
}

/// #5100 (R9503): node 1 got `p` by a hand-off, has had no recovery tick,
/// has reserved a takeover and then adopts a newer lineage or reserves a
/// hand-off of one. Its copy has no trusted record, so it is marked to be
/// kept, and the boot after a crash sets it aside instead of deleting it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_over_copy_survives_a_crash_after_a_reserved_takeover() {
    for announced in [true, false] {
        let (nodes, handles, p, _root) = owned_with_root().await;
        let node = &nodes[1];
        let observer = u64::from(OBSERVER);
        assert!(node.handle_promotion(p, 99, observer).await, "adopted");
        drive_to(node, p, 99, CrashPoint::Released)
            .await
            .expect("the vote moved");
        let dir = node.raft_member_dir(p).expect("dir");
        assert_eq!(node.known_disk_copy(p), None, "no tick recorded it");
        node.reserve_promotion_for_test(p);
        let marked = if announced {
            node.mark_newer_copy_kept(p, (200, observer), 200)
        } else {
            node.keep_copy_before_handoff(p, Some(observer), 200).await
        };
        assert!(marked, "announced: {announced}");
        assert!(
            dir.with_extension("keep.json").exists(),
            "announced: {announced}: it is marked before the adoption is recorded"
        );
        // The crash: boot discards the directory.
        restart_member(node, p).await;
        crate::self_promotion::discard_or_keep(&dir).expect("discarded");
        let kept = kept_copies(&dir);
        assert!(matches!(&kept[..], [_]), "announced: {announced}, {kept:?}");
        shutdown_cluster(&nodes, handles).await;
    }
}

/// #5100 (R9503): a nonempty directory with no record of what it holds is
/// kept, whatever epoch is adopted over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nonempty_copy_with_no_record_is_kept() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    drive_to(node, p, 99, CrashPoint::Released)
        .await
        .expect("the vote moved");
    let dir = node.raft_member_dir(p).expect("dir");
    restart_member(node, p).await;
    assert_eq!(node.known_disk_copy(p), None, "no record");
    assert!(
        crate::self_promotion::holds_state(&dir).expect("readable"),
        "nonempty"
    );
    assert!(node.mark_newer_copy_kept(p, (200, observer), 200), "marked");
    assert!(dir.with_extension("keep.json").exists(), "it is marked");
    crate::self_promotion::discard_or_keep(&dir).expect("discarded");
    let kept = kept_copies(&dir);
    assert!(matches!(&kept[..], [_]), "{kept:?}");
    shutdown_cluster(&nodes, handles).await;
}

/// #5109: an installer that finishes a pending adoption records it without
/// asking the leader what its lineage gave up. Nobody said that the lineage
/// carries the copy here, so it is marked to be kept, although its epoch is
/// older.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_nobody_vouched_for_is_kept_when_an_adoption_is_recorded() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    drive_to(node, p, 99, CrashPoint::Released)
        .await
        .expect("the vote moved");
    let dir = node.raft_member_dir(p).expect("dir");
    assert!(node.persist_adopted_lineage(p, 200, observer), "recorded");
    assert!(dir.with_extension("keep.json").exists(), "it is marked");
    restart_member(node, p).await;
    crate::self_promotion::discard_or_keep(&dir).expect("discarded");
    let kept = kept_copies(&dir);
    assert!(matches!(&kept[..], [_]), "{kept:?}");
    shutdown_cluster(&nodes, handles).await;
}

/// #5100: a receiver that runs in memory says nothing about the
/// directory beside it, whose record is gone. The copy there is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unrecorded_copy_beside_a_volatile_receiver_is_kept() {
    for announced in [true, false] {
        let (nodes, handles, p, _root) = owned_with_root().await;
        let node = &nodes[1];
        let observer = u64::from(OBSERVER);
        assert!(node.handle_promotion(p, 99, observer).await, "adopted");
        drive_to(node, p, 99, CrashPoint::Released)
            .await
            .expect("the vote moved");
        let dir = node.raft_member_dir(p).expect("dir");
        restart_member(node, p).await;
        let engine = node.engine_handle_for(p).expect("engine");
        let transport = node.raft_transport_for_start().await;
        let receiver =
            crate::raft::RaftPartition::bootstrap_fresh_receiver(ME, p, engine, transport)
                .await
                .expect("a fresh receiver");
        assert!(!receiver.has_durable_log(), "it is volatile");
        node.install_member(std::sync::Arc::new(receiver));
        assert_eq!(node.known_disk_copy(p), None, "no record");

        let marked = if announced {
            node.mark_newer_copy_kept(p, (200, observer), 200)
        } else {
            node.keep_copy_before_handoff(p, Some(observer), 200).await
        };
        assert!(marked, "announced: {announced}");
        assert!(
            dir.with_extension("keep.json").exists(),
            "announced: {announced}: it is marked before the adoption is recorded"
        );
        // The crash: boot discards the directory.
        restart_member(node, p).await;
        crate::self_promotion::discard_or_keep(&dir).expect("discarded");
        let kept = kept_copies(&dir);
        assert!(matches!(&kept[..], [_]), "announced: {announced}, {kept:?}");
        shutdown_cluster(&nodes, handles).await;
    }
}

/// Leaves node 1 crashed with its hand-off of `p` still reserved and a
/// published snapshot in its directory, which is returned.
async fn crash_with_a_seeded_reservation(node: &ServerImpl, p: u64) -> std::path::PathBuf {
    assert!(
        node.handle_promotion(p, 99, u64::from(OBSERVER)).await,
        "adopted"
    );
    drive_to(node, p, 99, CrashPoint::Confirmation)
        .await
        .expect("the vote moved");
    crash_seeded(node, p).await
}

/// Publishes a snapshot of node 1's hand-off target of `p`, then crashes it.
async fn crash_seeded(node: &ServerImpl, p: u64) -> std::path::PathBuf {
    let dir = node.raft_member_dir(p).expect("dir");
    let core = node.raft_registry().get(p).expect("core");
    core.raft.trigger().snapshot().await.expect("snapshot");
    let t0 = std::time::Instant::now();
    let mut n = 0;
    loop {
        let pr = crate::raft::probe_handoff_target_dir(&dir);
        let el = t0.elapsed().as_secs_f64();
        if matches!(pr, Ok(crate::raft::HandoffTargetDir::Seeded(_))) {
            eprintln!("DIAG snap ok {el:.1}");
            break;
        }
        if el > f64::from(n) * 2.0 {
            n += 1;
            eprintln!("DIAG snap {el:.1} {:?} {:?}", core.raft.metrics().borrow_watched(), std::fs::read_dir(&dir).map(|d| d.flatten().map(|e| e.file_name()).collect::<Vec<_>>()));
        }
        assert!(el < 30.0, "the snapshot is published");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    drop(core);
    restart_member(node, p).await;
    dir
}

/// Rewrites the seeded directory as a crash before the vote moved leaves it:
/// the incumbent's snapshot, whose only voter is the incumbent, and no log.
fn undo_the_vote_transfer(dir: &std::path::Path) {
    let mut rewritten = 0;
    let mut pending = vec![dir.to_path_buf()];
    while let Some(d) = pending.pop() {
        for entry in std::fs::read_dir(&d).expect("listing").flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                pending.push(path);
            } else if name.starts_with("seg-") {
                std::fs::remove_file(&path).expect("log segment");
            } else if name.ends_with(".json") {
                let text = std::fs::read_to_string(&path).expect("json");
                let voters = format!("\"configs\":[[{ME}]]");
                if text.contains(&voters) {
                    let incumbent = format!("\"configs\":[[{OBSERVER}]]");
                    // Every voter needs its node entry: the vote transfer
                    // removed the incumbent's.
                    let nodes = "\"nodes\":{";
                    assert!(text.contains(nodes), "the pointer names the nodes: {text}");
                    let with_incumbent = format!("{nodes}\"{OBSERVER}\":{{\"addr\":\"\"}},");
                    let text = text
                        .replace(&voters, &incumbent)
                        .replace(nodes, &with_incumbent);
                    std::fs::write(&path, text).expect("rewrite");
                    rewritten += 1;
                }
            }
        }
    }
    assert_eq!(rewritten, 1, "the snapshot pointer names the voters");
}

/// #4773 review: a crash right after the adoption record that replaces this
/// node's newer copy. Boot discards the directory the record supersedes, but
/// keeps the newer copy, though the record no longer names the reservation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_after_the_replacement_record_keeps_the_newer_copy() {
    let (nodes, handles, p, root) = owned_with_root().await;
    let node = &nodes[1];
    let dir = crash_with_a_seeded_reservation(node, p).await;
    crate::self_promotion::stamp(&dir, 900, crate::self_promotion::GaveUp::Nothing)
        .expect("a newer lineage");
    node.promotion_epoch.lock().expect("register").remove(&p);

    // The rebuild stops right after the record, before the copy is moved.
    let crash = node.fail_receiver_rebuild_for_test.clone();
    crash.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        !node.handle_promotion(p, 200, u64::from(OBSERVER)).await,
        "crashed before the receiver was rebuilt"
    );
    crash.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(kept_copies(&dir).is_empty(), "nothing was archived yet");

    let topology = node.engine.topology().clone();
    crate::adopted_lineage::recover_at_boot(root.path(), ME, topology.num_partitions)
        .expect("boot")
        .expect("the adoption is on record");
    assert_eq!(kept_copies(&dir).len(), 1, "the newer copy is archived");
    assert!(!dir.exists(), "and never resumed");
    crate::adopted_lineage::recover_at_boot(root.path(), ME, topology.num_partitions)
        .expect("boot");
    assert_eq!(kept_copies(&dir).len(), 1, "once");
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: a seeded target that crashed before the vote moved holds a
/// partial copy of the incumbent's lineage. It ranks as one, so a longer copy
/// of that lineage leads, whatever epoch the hand-off had reserved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_that_never_got_the_vote_yields_to_the_longer_copy() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    let dir = crash_with_a_seeded_reservation(node, p).await;
    assert!(crate::raft::durable_sole_voter(&dir, ME).expect("readable"));
    undo_the_vote_transfer(&dir);
    assert!(!crate::raft::durable_sole_voter(&dir, ME).expect("readable"));

    node.read_lineages_at_boot(|_| false).await;
    let (epoch, entries) = node
        .known_disk_copy(p)
        .unwrap_or_else(|| panic!("not reported: {}", node.held_lineage_debug()));
    assert_eq!(epoch, 99, "the incumbent's epoch, not the reserved one");
    assert!(entries > 0, "it holds a copy");
    node.settle_lineage_peers();
    let longer = serde_json::json!({ "partitions": { p.to_string(): {
        "leads": false,
        "history": { "epoch": 99, "term": 1, "entries": entries + 50 },
    }}});
    let view = LineageView::default().with_report(0, longer);
    let verdict = node.resolve_lineage(p, &view).await;
    assert!(
        matches!(verdict, Some(crate::lineage_gate::LineageVerdict::Yield(_))),
        "{verdict:?}"
    );
    assert!(node.lineage_held(p), "it waits for the longer copy to lead");
    shutdown_cluster(&nodes, handles).await;
}

/// #4673 review: another peer's answer never hides the longer copy. The gate
/// stops at a peer that is still starting, or that leads the lineage the
/// promotion superseded, before it names the longer copy. Red before the fix:
/// the observer's partial copy was resumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_other_peer_hides_the_longer_copy_from_an_observers_target() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    let dir = crash_with_a_seeded_reservation(node, p).await;
    undo_the_vote_transfer(&dir);
    node.read_lineages_at_boot(|_| false).await;
    let (_, entries) = node.known_disk_copy(p).expect("reported");
    node.settle_lineage_peers();
    let report = |leads: bool, epoch: u64, entries: u64| {
        serde_json::json!({ "partitions": { p.to_string(): {
            "leads": leads,
            "history": { "epoch": epoch, "term": 1, "entries": entries },
        }}})
    };
    let starting = serde_json::json!({ "partitions": null });
    let superseded_leader = report(true, 1, 500);
    for other in [starting.clone(), superseded_leader] {
        for (holder, peer) in [(0, 2), (2, 0)] {
            let view = LineageView::default()
                .with_report(holder, report(false, 99, entries + 50))
                .with_report(peer, other.clone());
            node.resolve_lineage(p, &view).await.expect("decided");
            assert!(
                node.lineage_held(p),
                "node {holder} holds more, node {peer} says {other}"
            );
            assert!(node.raft_registry().get(p).is_none(), "nothing is hosted");
            assert!(kept_copies(&dir).is_empty(), "the copy stays in place");
        }
    }
    // Without a longer copy a starting peer is not waited for.
    let view = LineageView::default().with_report(0, starting);
    node.resolve_lineage(p, &view).await.expect("decided");
    assert!(!node.lineage_held(p), "{}", node.held_lineage_debug());
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: a reserved target that yields to a live leader of an older
/// lineage follows that leader: its adoption, on disk and in memory, names
/// it, so the leader's replication is admitted, also after another restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reserved_target_repins_to_the_live_leader_it_yields_to() {
    let (nodes, handles, p, root) = owned_with_root().await;
    let node = &nodes[1];
    let dir = crash_with_a_seeded_reservation(node, p).await;
    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    let leads = serde_json::json!({ "partitions": { p.to_string(): {
        "leads": true,
        "history": { "epoch": 1, "term": 1, "entries": 5 },
    }}});
    let view = LineageView::default().with_report(0, leads);
    node.resolve_lineage(p, &view).await.expect("decided");

    assert!(!node.lineage_held(p), "{}", node.held_lineage_debug());
    let receiver = node.raft_registry().get(p).expect("hosted as a receiver");
    assert_eq!(node.receiver_adopted_for(p), Some((1, 0)), "the pin");
    let register = node
        .promotion_epoch
        .lock()
        .expect("register")
        .get(&p)
        .copied();
    assert_eq!(register, Some((1, 0)), "the register");
    let append = |from: u64| {
        crate::raft_net::RaftRpcRequest::AppendEntries(openraft::raft::AppendEntriesRequest {
            vote: openraft::Vote::new_committed(1, from),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        })
    };
    node.refuse_unadopted_raft_sender(p, &receiver, &append(0))
        .await
        .expect("the live leader replicates");
    node.refuse_unadopted_raft_sender(p, &receiver, &append(u64::from(OBSERVER)))
        .await
        .expect_err("the lost incumbent does not");
    assert_eq!(kept_copies(&dir).len(), 1, "the diverged copy is kept");

    let partitions = node.engine.topology().num_partitions;
    let entry = crate::adopted_lineage::recover_at_boot(root.path(), ME, partitions)
        .expect("boot")
        .and_then(|r| r.of(p))
        .expect("still an adoption");
    assert_eq!((entry.epoch, entry.leader), (1, 0), "after a restart too");
    assert!(!entry.handoff_reserved, "the hand-off is over");
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: the incumbent renewed its offer at a newer epoch, which the
/// reservation keeps beside the epoch it first adopted. A target restarted
/// before the vote moved goes on as the durable receiver of that offer while
/// the incumbent still leads: it may move the vote at any time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewed_offer_resumes_its_durable_receiver_after_a_restart() {
    let (nodes, handles, p, root) = owned_with_root().await;
    let node = &nodes[1];
    let incumbent = 0;
    assert!(node.handle_promotion(p, 99, incumbent).await, "adopted");
    drive_from(node, p, incumbent, 99, CrashPoint::DurableRebuild).await;
    drive_from(node, p, incumbent, 102, CrashPoint::Confirmation)
        .await
        .expect("the vote moved");
    let dir = crash_seeded(node, p).await;
    undo_the_vote_transfer(&dir);
    let entry = || {
        crate::adopted_lineage::read_record(root.path())
            .expect("readable")
            .and_then(|r| r.of(p))
            .expect("on record")
    };
    let before = entry();
    assert_eq!((before.epoch, before.offered_handoff_epoch()), (99, 103));

    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    let leads = serde_json::json!({ "partitions": { p.to_string(): {
        "leads": true,
        "history": { "epoch": 102, "term": 1, "entries": 50 },
    }}});
    let view = LineageView::default().with_report(0, leads);
    node.resolve_lineage(p, &view)
        .await
        .unwrap_or_else(|| panic!("undecided: {}", node.held_lineage_debug()));

    let core = node.raft_registry().get(p).expect("hosted");
    assert!(core.has_durable_log(), "the vote may still move to it");
    assert_eq!(entry(), before, "the reservation stands");
    assert_eq!(
        node.promotion_register(p),
        Some((99, incumbent)),
        "the vote has not moved: the incumbent still leads"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// Makes the hand-off of `p` reserve epoch 501, far above the offer, and
/// moves the vote. Its completion never arrives.
async fn move_the_vote_at_501(node: &ServerImpl, p: u64) {
    let marker = node.formed_epoch_marker(p).expect("marker path");
    std::fs::create_dir_all(marker.parent().expect("parent")).expect("dir");
    std::fs::write(&marker, "500").expect("marker");
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    drive_to(node, p, 99, CrashPoint::Confirmation)
        .await
        .expect("the vote moved");
}

/// An announcement older than the transferred lineage leaves its voter be.
async fn refuses_an_intermediate_epoch(node: &ServerImpl, p: u64) {
    let voter = node.raft_registry().get(p).expect("the voter");
    assert!(!node.handle_promotion(p, 200, 0).await, "refused");
    assert_eq!(node.promotion_register(p), Some((501, ME)));
    let still = node.raft_registry().get(p).expect("core");
    assert!(Arc::ptr_eq(&voter, &still) && !still.is_shutdown());
}

/// #4773 review: a restart after the vote moved, before the adoption was
/// retired. The resumed voter fences at the transferred epoch at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_voter_refuses_an_announcement_older_than_its_lineage() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    move_the_vote_at_501(node, p).await;
    crash_seeded(node, p).await;
    node.promotion_epoch.lock().expect("register").remove(&p);
    let topology = node.engine.topology().clone();
    node.recover_adopted_lineages_at_boot(&topology);
    assert_eq!(
        node.promotion_register(p),
        Some((99, u64::from(OBSERVER))),
        "boot knows the adoption only"
    );
    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    let empty = || {
        serde_json::json!({ "partitions": { p.to_string(): {
            "leads": false,
            "history": { "epoch": 0, "term": 0, "entries": 0 },
        }}})
    };
    let view = LineageView::default()
        .with_report(0, empty())
        .with_report(2, empty());
    let verdict = node.resolve_lineage(p, &view).await;
    assert_eq!(verdict, Some(crate::lineage_gate::LineageVerdict::Lead));
    assert_eq!(node.promotion_register(p), Some((501, ME)), "restored");
    refuses_an_intermediate_epoch(node, p).await;
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: the same fence without a restart, while the completion of
/// the hand-off is still on its way, and after the voter retires the
/// reservation on its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_voter_fences_at_its_epoch_before_the_completion_arrives() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    move_the_vote_at_501(node, p).await;
    refuses_an_intermediate_epoch(node, p).await;
    shutdown_cluster(&nodes, handles).await;

    for elects in [false, true] {
        let (nodes, handles, p, _root) = owned_with_root().await;
        let node = &nodes[1];
        move_the_vote_at_501(node, p).await;
        // Only the stamp on disk names the epoch after a restart.
        node.handoff_reservation
            .lock()
            .expect("reservations")
            .remove(&p);
        let core = node.raft_registry().get(p).expect("core");
        if elects {
            assert_eq!(node.elect_sole_voter_core(p, &core).await, Some(true));
        } else {
            node.release_adoption_pin_once_voter(p, &core).await;
        }
        assert_eq!(node.promotion_register(p), Some((501, ME)), "{elects}");
        assert!(node.receiver_adopted_for(p).is_none(), "retired");
        refuses_an_intermediate_epoch(node, p).await;
        shutdown_cluster(&nodes, handles).await;
    }
}

/// What both peers of `p` report when they hold nothing of it.
fn both_peers_empty(p: u64) -> LineageView {
    let empty = || {
        serde_json::json!({ "partitions": { p.to_string(): {
            "leads": false,
            "history": { "epoch": 0, "term": 0, "entries": 0 },
        }}})
    };
    LineageView::default()
        .with_report(0, empty())
        .with_report(2, empty())
}

/// #5007: the first boot of an owned partition forms its group and leads it,
/// without a promotion over it. The Raft core answers `initialize` before it
/// publishes its metrics; on this one-thread runtime it then waits for the
/// append of its first leader entry, so the gate runs on while the metrics
/// still name no voter. Red before the fix: the gate read them, took the
/// partition over and claimed an epoch.
#[tokio::test(flavor = "current_thread")]
async fn a_first_boot_does_not_take_over_the_group_it_forms() {
    let mut node = unbooted_voter();
    node.replication_mode = ReplicationMode::LeaderDurable;
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(&node, root.path());
    let p = node.engine.topology().local_partitions()[0];
    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    assert!(node.lineage_held(p), "precondition: the gate decides");

    let view = both_peers_empty(p);
    assert_eq!(
        node.resolve_lineage(p, &view).await,
        Some(crate::lineage_gate::LineageVerdict::Lead)
    );
    assert!(!node.lineage_held(p), "{}", node.held_lineage_debug());
    let claimed = node
        .promotion_epoch
        .lock()
        .expect("register")
        .get(&p)
        .copied();
    assert_eq!(claimed, None, "it promoted itself over its own new group");
    assert!(eventually(|| node.i_lead_raft(p)).await, "it leads");
    shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
}

/// #4773 review: the first read of an owned partition's disk fails. The
/// recovery tick reads it again, so the partition leads from its own data once
/// the disk works, without a restart or an announcement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owned_copy_unreadable_at_boot_is_read_again_and_leads() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    assert!(
        node.handle_promotion(p, 99, u64::from(OBSERVER)).await,
        "adopted"
    );
    drive_to(node, p, 99, CrashPoint::Released)
        .await
        .expect("the vote moved");
    let dir = crash_seeded(node, p).await;
    let stamp = dir.join("lineage.json");
    let aside = dir.join("lineage.aside");
    std::fs::rename(&stamp, &aside).expect("stamped");
    std::fs::create_dir(&stamp).expect("block the read");

    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    assert!(node.lineage_held(p) && node.known_disk_copy(p).is_none());
    let view = both_peers_empty(p);
    assert_eq!(node.resolve_lineage(p, &view).await, None, "still broken");
    assert!(node.lineage_held(p), "nothing leads over an unread copy");

    std::fs::remove_dir(&stamp).expect("unblock");
    std::fs::rename(&aside, &stamp).expect("restore");
    assert_eq!(
        node.resolve_lineage(p, &view).await,
        Some(crate::lineage_gate::LineageVerdict::Lead)
    );
    assert!(!node.lineage_held(p), "{}", node.held_lineage_debug());
    let core = node.raft_registry().get(p).expect("hosted");
    assert!(core.has_durable_log(), "from its own data");
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: the same for a partition whose directory turns out to hold
/// nothing of this node's own, because another node owns it or because an
/// adoption superseded it. Boot would have hosted a receiver, so the retry does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followed_copy_unreadable_at_boot_ends_as_a_receiver() {
    for adopted in [false, true] {
        let (nodes, handles, owned, root) = owned_with_root().await;
        let node = &nodes[1];
        let observer = u64::from(OBSERVER);
        let p = if adopted {
            assert!(node.handle_promotion(owned, 99, observer).await, "adopted");
            owned
        } else {
            (owned + 1) % 3
        };
        restart_member(node, p).await;
        let blocked = if adopted {
            crate::adopted_lineage::record_path(root.path())
        } else {
            node.raft_member_dir(p).expect("dir").join("lineage.json")
        };
        let aside = root.path().join("aside");
        if adopted {
            std::fs::rename(&blocked, &aside).expect("on record");
        }
        std::fs::create_dir_all(&blocked).expect("block the read");

        node.read_lineages_at_boot(|_| false).await;
        node.settle_lineage_peers();
        let view = both_peers_empty(p);
        assert_eq!(node.resolve_lineage(p, &view).await, None);
        assert!(node.lineage_held(p), "{adopted}: still broken");
        assert!(node.raft_registry().get(p).is_none(), "{adopted}");

        std::fs::remove_dir(&blocked).expect("unblock");
        if adopted {
            std::fs::rename(&aside, &blocked).expect("restore");
        }
        assert_eq!(node.resolve_lineage(p, &view).await, None);
        assert!(!node.lineage_held(p), "{}", node.held_lineage_debug());
        let core = node.raft_registry().get(p).expect("hosted");
        assert!(!core.has_durable_log(), "{adopted}: a blank receiver");
        assert!(core.raft.metrics().borrow_watched().last_applied.is_none());
        let pin = adopted.then_some((99, observer));
        assert_eq!(node.receiver_adopted_for(p), pin, "the pin stands");
        shutdown_cluster(&nodes, handles).await;
    }
}

/// Runs the recovery tick's decision on `p` while its receiver cannot be set
/// up, then again once it can. The node survives the failure and keeps `p`
/// held, so the next tick hosts it.
async fn a_failed_receiver_setup_is_retried(node: &ServerImpl, p: u64, view: &LineageView) {
    let fault = node.fail_receiver_rebuild_for_test.clone();
    fault.store(true, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..2 {
        node.resolve_lineage(p, view).await;
        assert!(node.lineage_held(p), "held for the next tick");
        assert!(node.raft_registry().get(p).is_none(), "nothing installed");
        let why = node.held_lineage_debug();
        assert!(why.contains("injected receiver setup failure"), "{why}");
    }
    fault.store(false, std::sync::atomic::Ordering::SeqCst);
    node.resolve_lineage(p, view).await;
    assert!(!node.lineage_held(p), "{}", node.held_lineage_debug());
}

/// #4773 review: the adoption record is readable again, but setting up its
/// receiver fails. That ends neither the running node nor the retries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adopted_receiver_that_cannot_be_set_up_is_retried_by_the_next_tick() {
    let (nodes, handles, p, root) = owned_with_root().await;
    let node = &nodes[1];
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    restart_member(node, p).await;
    let record = crate::adopted_lineage::record_path(root.path());
    let aside = root.path().join("aside");
    std::fs::rename(&record, &aside).expect("on record");
    std::fs::create_dir(&record).expect("block the read");
    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    assert!(node.lineage_held(p), "unread");
    std::fs::remove_dir(&record).expect("unblock");
    std::fs::rename(&aside, &record).expect("restore");

    a_failed_receiver_setup_is_retried(node, p, &both_peers_empty(p)).await;
    let core = node.raft_registry().get(p).expect("hosted");
    assert!(!core.has_durable_log(), "a blank receiver");
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));
    shutdown_cluster(&nodes, handles).await;
}

/// #4773 review: the same for the durable receiver of a reserved hand-off,
/// which may hold the partition's vote: its copy leads once it can be set up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reserved_handoff_that_cannot_be_resumed_is_retried_by_the_next_tick() {
    let (nodes, handles, p, _root) = owned_with_root().await;
    let node = &nodes[1];
    move_the_vote_at_501(node, p).await;
    crash_seeded(node, p).await;
    node.promotion_epoch.lock().expect("register").remove(&p);
    let topology = node.engine.topology().clone();
    node.recover_adopted_lineages_at_boot(&topology);
    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    let (_, entries) = node.known_disk_copy(p).expect("its own copy");

    a_failed_receiver_setup_is_retried(node, p, &both_peers_empty(p)).await;
    let core = node.raft_registry().get(p).expect("hosted");
    assert!(core.has_durable_log(), "from its own data");
    let applied = || {
        core.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|l| l.index)
    };
    assert!(
        eventually(|| applied().is_some_and(|index| index + 1 >= entries)).await,
        "all {entries} entries are back: {:?}",
        applied()
    );
    assert_eq!(node.promotion_register(p), Some((501, ME)));
    shutdown_cluster(&nodes, handles).await;
}
