//! #4312: failure injection around the adopted-lineage record.
//!
//! A voter that adopts a promoted observer's lineage stops its old core, then
//! records the adoption, then acknowledges it. These tests fail or crash each
//! of those steps and check that the node never helps the old lineage once it
//! adopted the new one: it grants no vote, acknowledges no append and is not
//! counted towards a quorum. The tests for RPCs in flight and for a core that
//! shuts down meanwhile are in `observer_rf3.rs`.

use super::*;
use crate::promoted_lineage::faults;
use crate::self_promotion_server::LineageView;

const EPOCH: u64 = 99;
const PROMOTED: u64 = OBSERVER as u64;

/// How the write of the adoption record fails.
#[derive(Clone, Copy, Debug)]
pub(super) enum RecordFault {
    /// The staged file cannot be written.
    Write,
    /// The staged file is written, but its fsync fails: nothing is renamed.
    FileSync,
    /// The record is renamed into place, but the directory fsync fails: it is
    /// readable, and a power loss may still take it.
    DirSync,
}

pub(super) const RECORD_FAULTS: [RecordFault; 3] = [
    RecordFault::Write,
    RecordFault::FileSync,
    RecordFault::DirSync,
];

impl RecordFault {
    pub(super) fn inject(self, root: &std::path::Path) {
        let record = crate::adopted_lineage::record_path(root);
        match self {
            Self::Write => drop(block_record_writes(root)),
            Self::FileSync => faults::arm(&record, faults::Op::SyncFile),
            Self::DirSync => faults::arm(&record, faults::Op::SyncAfterRename),
        }
    }

    pub(super) fn heal(self, root: &std::path::Path) {
        let record = crate::adopted_lineage::record_path(root);
        match self {
            Self::Write => {
                std::fs::remove_dir(crate::promoted_lineage::atomic_staging_path(&record))
                    .expect("writable again");
            }
            Self::FileSync | Self::DirSync => faults::clear(&record),
        }
    }
}

/// Proposes on `leader`; whether it committed within `secs`.
async fn commits(leader: &crate::raft::RaftPartition, secs: u64) -> bool {
    let write = leader.propose(deploy_cmd("adoption-failure"), 1_000);
    tokio::time::timeout(std::time::Duration::from_secs(secs), write)
        .await
        .is_ok_and(|written| written.is_ok())
}

/// However the record write fails, the voter stops counting for the old
/// lineage. It is the vote the old leader needs: with the third voter down, a
/// write commits before the adoption and none does after it, while the node
/// refuses the old leader's Vote and AppendEntries end to end. Shutdown
/// recovery does not bring the old core back, and once the record can be
/// written the re-announcement is acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_write_takes_the_voter_out_of_the_old_quorum() {
    for fault in RECORD_FAULTS {
        let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
        let node = &nodes[1];
        let p = followed_partition(node);
        let original = leader_view(&nodes[0], p).expect("original leader");
        assert_ne!(original, 1, "the voter under test follows");
        let third = (0..3u64)
            .find(|n| *n != 1 && *n != original)
            .expect("third voter");
        let leader = nodes[original as usize]
            .raft_registry()
            .get(p)
            .expect("leader");
        let root = tempfile::tempdir().expect("tempdir");
        set_promotion_root(node, root.path());

        let down = nodes[third as usize].raft_registry().get(p).expect("third");
        down.raft.shutdown().await.expect("the third voter stops");
        assert!(commits(&leader, 20).await, "{fault:?}: two of three commit");

        fault.inject(root.path());
        assert!(
            !node.handle_promotion(p, EPOCH, PROMOTED).await,
            "{fault:?}: an unrecorded adoption is not acknowledged"
        );
        assert!(node.promotion_adoption_pending(p), "{fault:?}");
        assert!(
            !commits(&leader, 3).await,
            "{fault:?}: the old leader counted the voter towards its quorum"
        );
        for request in [vote_from(original, 1_000), append_from(original, 1_000)] {
            let reply = dispatch_to(node, p, request).await;
            assert!(reply.is_err(), "{fault:?}: answered {reply:?}");
        }
        assert_old_core_is_inert(node, p).await;
        assert!(
            !node.recover_shutdown_partition(p).await || node.receiver_adopted_for(p).is_some(),
            "{fault:?}: recovery hosted something other than the adopted lineage"
        );
        assert!(
            !commits(&leader, 3).await,
            "{fault:?}: recovery gave the old leader its quorum back"
        );

        fault.heal(root.path());
        assert!(
            node.handle_promotion(p, EPOCH, PROMOTED).await,
            "{fault:?}: the retried write is acknowledged"
        );
        let reply = dispatch_to(node, p, append_from(original, 1_000)).await;
        assert!(reply.is_err(), "{fault:?}: answered {reply:?}");
        assert!(!commits(&leader, 3).await, "{fault:?}: still not counted");
        shutdown_cluster(&nodes, handles).await;
    }
}

/// Restarts the voter on the disk `image` of a power loss during its adoption
/// of `p`. With the record it discards the old log and hosts a receiver, which
/// refuses the old leader. Without it the old log satisfies `whole`, and a node
/// that hears the announcement again before it can write starts no core on that
/// log. Returns whether the image has the record.
#[cfg(unix)]
async fn restart_after_power_loss(
    image: &nano_server_storage::powerloss::Image,
    p: u64,
    whole: impl AsyncFnOnce(&std::path::Path) -> bool,
) -> bool {
    let at = format!("after {:?}, losing {:?}", image.after, image.loss);
    let lost = tempfile::tempdir().expect("tempdir");
    image.restore(lost.path());
    let recorded = crate::adopted_lineage::is_recorded(lost.path(), p);

    let node = unbooted_voter();
    set_promotion_root(&node, lost.path());
    let dir = node.raft_member_dir(p).expect("member dir");
    let adopted = node.recover_adopted_lineages_at_boot(node.engine.topology());
    assert_eq!(adopted.contains_key(&p), recorded, "{at}");
    if let Some(entry) = adopted.get(&p) {
        assert!(!dir.exists(), "{at}: boot keeps the old voting log");
        let engine = node.replica_engine_for(p).await.expect("replica engine");
        let transport = Arc::new(crate::raft_net::LocalCluster::default());
        node.host_adopted_receiver(p, *entry, engine, transport)
            .await;
        assert_eq!(node.receiver_adopted_for(p), Some((EPOCH, PROMOTED)));
        for request in [vote_from(0, 1_000), append_from(0, 1_000)] {
            let reply = dispatch_to(&node, p, request).await;
            assert!(reply.is_err(), "{at}: answered {reply:?}");
        }
    } else {
        assert!(whole(&dir).await, "{at}: the old log changed");
        RecordFault::FileSync.inject(lost.path());
        assert!(!node.handle_promotion(p, EPOCH, PROMOTED).await, "{at}");
        assert!(node.boot_leaves_unhosted(p, None), "{at}: boot may host it");
        assert!(!node.recover_shutdown_partition(p).await, "{at}");
        assert!(node.raft_registry().get(p).is_none(), "{at}");
        RecordFault::FileSync.heal(lost.path());
    }
    shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
    recorded
}

/// A power loss at any point between stopping the old core and acknowledging
/// the adoption leaves one of two disks. Without the record nothing was
/// acknowledged and the old log is whole; a restarted node that hears the
/// announcement again before it can write starts no core on that log. With the
/// record the restarted node discards the old log and hosts a receiver, which
/// refuses the old leader. From the moment the record write returned, every
/// disk has the record.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_power_loss_at_any_step_of_an_adoption_never_revives_the_old_lineage() {
    /// The steps of an adoption, in order, as the recorder names them.
    const STEPS: [&str; 4] = ["stopped", "recorded", "discarded", "acknowledged"];

    use nano_server_storage::powerloss::Recorder;

    let node = unbooted_voter();
    let p = followed_partition(&node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(&node, root.path());
    let dir = node.raft_member_dir(p).expect("member dir");
    write_leader_log(1, p, &dir, false).await;
    let old_log: Vec<Vec<u8>> = dir_contents(&dir).into_values().collect();

    let recorder = Recorder::start(root.path());
    recorder.step(STEPS[0]);
    assert!(node.persist_adopted_lineage(p, EPOCH, PROMOTED));
    recorder.step(STEPS[1]);
    crate::adopted_lineage::discard_voting_log(root.path(), p).expect("discarded");
    recorder.step(STEPS[2]);
    recorder.step(STEPS[3]);
    let images = recorder.take_images();
    drop(recorder);

    let (mut without, mut with) = (0, 0);
    for image in &images {
        let whole = async |dir: &std::path::Path| {
            dir_contents(dir).into_values().collect::<Vec<_>>() == old_log
        };
        if restart_after_power_loss(image, p, whole).await {
            with += 1;
        } else {
            without += 1;
            let at = image.after.as_deref();
            assert_eq!(at, Some(STEPS[0]), "a returned write was lost");
        }
    }
    assert!(without > 0 && with > 0, "{without} without, {with} with");
}

/// The index of the last entry, and the vote, in the durable log in `dir`.
#[cfg(unix)]
async fn log_and_vote(dir: &std::path::Path) -> (Option<u64>, Option<crate::oraft::Vote>) {
    use openraft::storage::RaftLogReader as _;

    let mut log = crate::raft_logstore::RaftLogStore::open(dir).expect("a readable log");
    let vote = log.read_vote().await.expect("a readable vote");
    let last = log.last_log_id().map(|l| l.index);
    log.flusher_handle().stop_and_join();
    (last, vote)
}

/// The same power loss through the real path: a live voter of a running
/// cluster, on a durable log, handles the announcement
/// ([`ServerImpl::handle_promotion`]). Until the record is durable every disk
/// still has all the old lineage acknowledged and its vote; from the
/// acknowledgement on, every disk has the record and none has the old log.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_power_loss_while_a_live_voter_adopts_never_revives_the_old_lineage() {
    use nano_server_storage::powerloss::Recorder;

    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let original = leader_view(&nodes[0], p).expect("original leader");
    let leader = nodes[original as usize]
        .raft_registry()
        .get(p)
        .expect("leader");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let (durable, dir) = rehost_on_a_durable_log(node, p).await;
    assert!(commits(&leader, 20).await, "the old lineage writes");
    let written = leader.raft.metrics().borrow_watched().last_log_index;
    assert!(
        eventually(|| durable
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|l| l.index)
            >= written)
        .await,
        "the voter holds every entry"
    );
    let held = {
        let metrics = durable.raft.metrics().borrow_watched().clone();
        (metrics.last_log_index, Some(metrics.vote))
    };

    let recorder = Recorder::start(root.path());
    recorder.step("announced");
    assert!(node.handle_promotion(p, EPOCH, PROMOTED).await, "adopted");
    recorder.step("acknowledged");
    let images = recorder.take_images();
    drop(recorder);
    assert!(durable.is_shutdown() && !dir.exists());
    let reply = dispatch_to(node, p, append_from(original, 1_000)).await;
    assert!(reply.is_err(), "answered {reply:?}");
    shutdown_cluster(&nodes, handles).await;

    let (mut without, mut with) = (0, 0);
    for image in &images {
        let acknowledged = image.after.as_deref() == Some("acknowledged");
        let whole = async |dir: &std::path::Path| log_and_vote(dir).await == held;
        let recorded = restart_after_power_loss(image, p, whole).await;
        assert!(
            recorded || !acknowledged,
            "an acknowledged adoption is lost"
        );
        if acknowledged {
            let old = format!("raft/p{p}");
            assert!(!image.dirs.contains(&old), "the old log came back");
        }
        if recorded { with += 1 } else { without += 1 }
    }
    assert!(without > 0 && with > 0, "{without} without, {with} with");
}

/// The old core stops, and shutdown recovery runs, WHILE the record is being
/// written. Recovery waits for the write and never starts a core on the old
/// log: if the write fails the partition stays down with its files, and if it
/// succeeds the receiver is the only core. Neither lets the old leader in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_recovery_during_the_record_write_never_resumes_the_old_log() {
    const LIMIT: std::time::Duration = std::time::Duration::from_secs(20);

    for write_fails in [true, false] {
        let case = format!("write fails: {write_fails}");
        let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
        let node = &nodes[1];
        let p = followed_partition(node);
        let original = leader_view(&nodes[0], p).expect("original leader");
        let root = tempfile::tempdir().expect("tempdir");
        set_promotion_root(node, root.path());
        let (durable, dir) = rehost_on_a_durable_log(node, p).await;

        let record = crate::adopted_lineage::record_path(root.path());
        let held = faults::hold(&record, faults::Op::SyncFile);
        // Its own thread: the held write blocks it.
        let adopting = node.clone();
        let adoption = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current()
                .block_on(adopting.handle_promotion(p, EPOCH, PROMOTED))
        });
        let held = tokio::task::spawn_blocking(move || held.reached(LIMIT).then_some(held))
            .await
            .expect("join")
            .expect("the record is being written");

        // The write is in progress: the core stops, again, and recovery runs.
        durable.raft.shutdown().await.ok();
        assert!(durable.is_shutdown(), "{case}");
        let recovering = node.clone();
        let recovery = tokio::spawn(async move { recovering.recover_shutdown_partition(p).await });
        for request in [vote_from(original, 1_000), append_from(original, 1_000)] {
            let reply = dispatch_to(node, p, request).await;
            assert!(reply.is_err(), "{case}: answered {reply:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(!recovery.is_finished(), "{case}: recovery did not wait");
        assert!(!adoption.is_finished(), "{case}: acknowledged unrecorded");
        let hosted = node.raft_registry().get(p).expect("registered");
        assert!(Arc::ptr_eq(&hosted, &durable), "{case}: a new core");
        assert!(dir.exists(), "{case}: discarded before the record");

        if write_fails {
            RecordFault::FileSync.inject(root.path());
        }
        drop(held);
        assert_eq!(adoption.await.expect("join"), !write_fails, "{case}");
        assert!(
            !recovery.await.expect("join"),
            "{case}: recovery hosted a core"
        );
        let hosted = node.raft_registry().get(p).expect("registered");
        assert_eq!(Arc::ptr_eq(&hosted, &durable), write_fails, "{case}");
        assert_eq!(dir.exists(), write_fails, "{case}: the old log");
        if write_fails {
            assert_old_core_is_inert(node, p).await;
            RecordFault::FileSync.heal(root.path());
            assert!(node.handle_promotion(p, EPOCH, PROMOTED).await, "retried");
        }
        assert_eq!(node.receiver_adopted_for(p), Some((EPOCH, PROMOTED)));
        assert!(!dir.exists(), "{case}: the old log is discarded");
        let reply = dispatch_to(node, p, append_from(original, 1_000)).await;
        assert!(reply.is_err(), "{case}: answered {reply:?}");
        shutdown_cluster(&nodes, handles).await;
    }
}

/// A process that dies while it writes the record, at every change it makes to
/// the disk: the restarted node finds either no record and the whole old log,
/// or the record.
#[test]
fn a_crash_at_any_change_of_the_record_write_leaves_the_log_or_the_record() {
    let mut finished = false;
    for changes in 0..20 {
        let root = tempfile::tempdir().expect("tempdir");
        let log = crate::promoted_lineage::member_dir(root.path(), 0);
        std::fs::create_dir_all(&log).expect("log dir");
        std::fs::write(log.join("segment"), b"old lineage").expect("old log");
        let done = faults::stop_after(changes, || {
            crate::adopted_lineage::record_adoption(root.path(), 1, 0, EPOCH, PROMOTED)
        });
        let recorded = crate::adopted_lineage::is_recorded(root.path(), 0);
        let boot = crate::adopted_lineage::recover_at_boot(root.path(), 1, 3).expect("boots");
        assert_eq!(boot.is_some(), recorded, "after {changes} changes");
        assert_eq!(log.exists(), !recorded, "after {changes} changes");
        if let Some(result) = done {
            result.expect("recorded");
            assert!(recorded);
            finished = true;
            break;
        }
        assert!(!recorded, "after {changes} changes");
    }
    assert!(finished, "the write never finished");
}

/// The lineage gate (#4684) defers an owned partition at boot. If a promotion
/// is announced meanwhile and cannot be recorded, the gate must not host the
/// partition from its old log, whether it would lead it or follow the peer
/// that leads the old lineage. Once the adoption is recorded, the gate must not
/// replace its receiver either, which is blank until the promoted leader's
/// first replication. Red before the fixes: it hosted both, and it replaced the
/// blank receiver.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lineage_gate_hosts_nothing_while_an_adoption_is_unrecorded() {
    for old_leader_answers in [false, true] {
        let mut node = unbooted_voter();
        node.replication_mode = ReplicationMode::LeaderDurable;
        let p = node.engine.topology().local_partitions()[0];
        let root = tempfile::tempdir().expect("tempdir");
        set_promotion_root(&node, root.path());
        let dir = node.raft_member_dir(p).expect("member dir");
        write_leader_log(1, p, &dir, false).await;
        node.read_lineages_at_boot(|_| false).await;
        node.settle_lineage_peers();
        assert!(node.lineage_held(p), "the gate decides");
        let before = dir_contents(&dir);

        RecordFault::Write.inject(root.path());
        assert!(!node.handle_promotion(p, EPOCH, PROMOTED).await);
        assert!(node.peer_adoption_pending(p));
        let entries = if old_leader_answers { 50 } else { 0 };
        let report = serde_json::json!({ "partitions": { p.to_string(): {
            "leads": old_leader_answers,
            "history": { "epoch": 0, "term": 1, "entries": entries },
        }}});
        let view = node
            .engine
            .topology()
            .replicas_of(p)
            .into_iter()
            .filter(|n| *n != 1)
            .fold(LineageView::default(), |view, n| {
                view.with_report(n, report.clone())
            });
        node.resolve_lineage(p, &view).await;
        assert!(
            node.raft_registry().get(p).is_none(),
            "old leader answers {old_leader_answers}: hosted on the abandoned lineage"
        );
        assert!(node.lineage_held(p));
        assert_eq!(dir_contents(&dir), before, "the log is untouched");

        RecordFault::Write.heal(root.path());
        assert!(node.handle_promotion(p, EPOCH, PROMOTED).await, "retried");
        let receiver = node.raft_registry().get(p).expect("receiver");
        assert!(!receiver.is_suspended() && !receiver.is_shutdown());
        node.resolve_lineage(p, &view).await;
        let kept = node.raft_registry().get(p).expect("receiver");
        assert!(Arc::ptr_eq(&kept, &receiver), "the gate leaves it alone");
        shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
    }
}
