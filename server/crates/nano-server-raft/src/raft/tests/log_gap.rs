//! #4497 (review): a durable log with a gap no local recovery point covers.
//! openraft reads a range's first and last entry only, so before the boot guard
//! and the range checks a gap inside one range was applied across
//! without an error.

use openraft::raft::AppendEntriesRequest;
use openraft::storage::RaftLogStorage;
use openraft_legacy::network_v1::{ChunkedSnapshotReceiver, InstallSnapshotRequest};

use super::*;
use crate::raft_logstore::RaftLogStore;

pub(super) const LEADER: NodeId = 9;

pub(super) fn lid(index: u64) -> LogId {
    LogId::new(crate::oraft::leader_id(1, LEADER), index)
}

/// Entry 0 forms a two-voter group, so the member under test never elects
/// itself and applies nothing beyond what its boot re-applies.
pub(super) fn entry(index: u64) -> Entry {
    let payload = if index == 0 {
        let voters = BTreeSet::from([0, LEADER]);
        EntryPayload::Membership(crate::oraft::Membership::new_with_defaults(
            vec![voters],
            [],
        ))
    } else {
        EntryPayload::Blank
    };
    Entry {
        log_id: lid(index),
        payload,
    }
}

/// Writes a durable log holding `indices` with the given commit point.
pub(super) async fn write_log(dir: &Path, indices: &[u64], committed: u64) {
    let mut store = RaftLogStore::open(dir).expect("open store");
    let entries: Vec<_> = indices.iter().copied().map(entry).collect();
    store.append_for_test(&entries).expect("append");
    store
        .save_committed(Some(lid(committed)))
        .await
        .expect("save committed");
}

pub(super) fn engine() -> DeepthiHandle {
    DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None)
}

pub(super) async fn boot_member(dir: &Path) -> anyhow::Result<RaftPartition> {
    let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    RaftPartition::bootstrap_member(0, 0, engine(), transport, Some(dir.into())).await
}

/// Boots a member whose leader the test plays by hand. It starts no election:
/// one that raised its term during a delay would reject the next request.
pub(super) async fn boot_follower(dir: &Path) -> anyhow::Result<RaftPartition> {
    let member = boot_member(dir).await?;
    member.raft.runtime_config().elect(false);
    Ok(member)
}

/// Waits until the member's core reports the state it booted with.
pub(super) async fn assert_boot_state(member: &RaftPartition, applied: u64, purged: Option<u64>) {
    let booted = || {
        let metrics = member.raft.metrics().borrow_watched().clone();
        metrics.last_applied == Some(lid(applied)) && metrics.purged == purged.map(lid)
    };
    let metrics = member.raft.metrics();
    assert!(
        wait_until(5_000, booted).await,
        "{:?}",
        metrics.borrow_watched()
    );
}

/// Builds a real snapshot covering `applied` in `snap_dir` and publishes it.
pub(super) async fn build_snapshot(snap_dir: &Path, applied: LogId) -> StoredSnapshot {
    let mut sm = Arc::new(
        PartitionStateMachine::new(engine(), 0, snap_dir.to_path_buf(), None, 0)
            .expect("state machine"),
    );
    sm.meta()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .set_last_applied(Some(applied));
    let mut builder = sm.get_snapshot_builder().await;
    builder.build_snapshot().await.expect("build snapshot");
    read_snapshot_ptr(snap_dir).expect("published snapshot")
}

/// The indices of every entry physically present in `dir`'s segments.
fn on_disk_indices(dir: &Path) -> Vec<u64> {
    let mut out = Vec::new();
    for file in std::fs::read_dir(dir).expect("log dir").flatten() {
        if !file.file_name().to_string_lossy().starts_with("seg-") {
            continue;
        }
        for line in std::fs::read_to_string(file.path())
            .expect("segment")
            .lines()
        {
            let entry: Entry = serde_json::from_str(line).expect("entry");
            out.push(entry.log_id.index);
        }
    }
    out.sort_unstable();
    out
}

fn assert_gap_refused(booted: anyhow::Result<RaftPartition>, what: &str) {
    let err = match booted {
        Ok(_) => panic!("{what}: booted across the gap"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("missing entries 3..=5"), "{what}: {err}");
}

/// The gap sits inside one re-apply range whose first and last entries are
/// both present. Every durable constructor must refuse it and leave the log,
/// whose upper entries may have been acknowledged to a leader, untouched.
#[tokio::test]
async fn a_member_refuses_to_boot_across_a_gap_below_the_commit_point() {
    let dir = unique_log_dir("4497-gap");
    let present = [0, 1, 2, 6, 7];
    write_log(&dir, &present, 7).await;

    assert_gap_refused(boot_member(&dir).await, "bootstrap_member");
    let single =
        RaftPartition::bootstrap_single_durable(0, 0, "n0".to_string(), engine(), &dir).await;
    assert_gap_refused(single, "bootstrap_single_durable");
    assert_eq!(on_disk_indices(&dir), present, "nothing is dropped");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An uncommitted gap is refused too: the leader may commit past it later. So
/// is one a published snapshot only partly covers.
#[tokio::test]
async fn a_member_refuses_an_uncommitted_or_partly_covered_gap() {
    let dir = unique_log_dir("4497-gap-uncommitted");
    write_log(&dir, &[0, 1, 2, 6, 7], 2).await;
    assert_gap_refused(boot_member(&dir).await, "uncommitted");

    build_snapshot(&snapshot_dir_of(&dir), lid(4)).await;
    assert_gap_refused(boot_member(&dir).await, "partly covered");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A gap the restored state covers is never applied across: the member boots
/// from that state and applies only the entries above it.
#[tokio::test]
async fn a_member_boots_over_a_gap_its_snapshot_covers() {
    // At the end of the gap, and at an entry above it.
    for covered in [5, 6] {
        let dir = unique_log_dir("4497-gap-covered");
        write_log(&dir, &[0, 1, 2, 6, 7], 7).await;
        build_snapshot(&snapshot_dir_of(&dir), lid(covered)).await;
        let member = boot_member(&dir).await.expect("the snapshot covers it");
        assert_boot_state(&member, 7, Some(covered)).await;
        member.crash().await.expect("crash");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The store's own range checks (openraft 0.10 has none), without the boot
/// guard: they reject a gap whose range has its first and last entry, for a
/// bounded and an open-ended read alike. An empty range stays valid.
#[tokio::test]
async fn the_store_rejects_a_gap_in_the_middle_of_a_range() {
    let dir = unique_log_dir("4497-gap-ranges");
    write_log(&dir, &[0, 1, 2, 6, 7], 7).await;
    let mut store = RaftLogStore::open(&dir).expect("open store");
    assert!(store.try_get_log_entries(0..8).await.is_err(), "bounded");
    assert!(store.try_get_log_entries(1..).await.is_err(), "open-ended");
    let whole = store.try_get_log_entries(0..3).await.expect("whole");
    assert_eq!(whole.len(), 3);
    let empty = store.try_get_log_entries(3..3).await.expect("empty");
    assert_eq!(empty.len(), 0);

    // The boot-time re-apply.
    let mut sm = Arc::new(
        PartitionStateMachine::new(engine(), 0, snapshot_dir_of(&dir), None, 0)
            .expect("state machine"),
    );
    let booted = openraft::storage::StorageHelper::new(&mut store, &mut sm)
        .with_id(0)
        .get_initial_state()
        .await;
    assert!(booted.is_err(), "the re-apply range has a gap");
    let (applied, _) = sm.applied_state().await.expect("applied state");
    assert_eq!(applied, None, "nothing is applied from the torn range");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Whether openraft can write such a gap itself. While an install is
/// unpublished, a new leader's entries above the snapshot must not reach the
/// disk, nor their commit point: the core queues them behind the install's
/// response (`Command::Respond { when: Some(..) }`), which stays at the head of
/// its FIFO. A crash then leaves the old log, which boots. The guards above keep
/// a gap loud should an openraft upgrade ever change that order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn entries_above_an_unpublished_install_never_reach_the_disk() {
    let donor_dir = unique_log_dir("4497-gap-donor");
    let donor = build_snapshot(&donor_dir, lid(10)).await;
    let body = std::fs::read(donor.path()).expect("snapshot body");

    let dir = unique_log_dir("4497-gap-install");
    write_log(&dir, &[0, 1, 2], 2).await;
    let member = Arc::new(boot_follower(&dir).await.expect("boot"));
    let barrier = InstallBarrier::new();
    member.arm_install_barrier_for_test(barrier.clone());

    let install = tokio::spawn({
        let raft = member.raft.clone();
        let request = InstallSnapshotRequest {
            vote: Vote::new_committed(2, LEADER),
            meta: transfer_meta(donor.meta().clone()),
            offset: 0,
            data: body,
            done: true,
        };
        async move { raft.install_snapshot(request).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), barrier.reached())
        .await
        .expect("the install parks before it publishes");

    let append = |vote, entries| {
        let raft = member.raft.clone();
        tokio::spawn(async move {
            raft.append_entries(AppendEntriesRequest {
                vote,
                prev_log_id: Some(lid(10)),
                entries,
                leader_commit: Some(lid(12)),
            })
            .await
        })
    };
    // The same leader after a timed-out snapshot RPC, then a new leader.
    let same = append(Vote::new_committed(2, LEADER), vec![entry(11)]);
    let new = append(Vote::new_committed(3, LEADER), vec![entry(11), entry(12)]);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !same.is_finished() && !new.is_finished(),
        "not acknowledged"
    );
    assert_eq!(on_disk_indices(&dir), [0, 1, 2]);
    let (committed, _) = crate::raft_logstore::peek_committed_and_purged(&dir);
    assert_eq!(committed, Some(lid(2)));

    member.crash().await.expect("crash");
    assert!(!matches!(install.await, Ok(Ok(_))), "never published");
    assert!(!matches!(same.await, Ok(Ok(_))), "never acknowledged");
    assert!(!matches!(new.await, Ok(Ok(_))), "never acknowledged");
    assert_eq!(on_disk_indices(&dir), [0, 1, 2]);
    drop(member);

    let rebooted = boot_member(&dir).await.expect("the old log still boots");
    assert_boot_state(&rebooted, 2, None).await;
    rebooted.crash().await.expect("crash");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&donor_dir);
}

/// #4603: a slow voter projection holds log cleanup until it catches up, and
/// only up to the limit; going ahead of it is counted for the alert.
#[tokio::test]
async fn log_cleanup_waits_for_a_slow_projection_up_to_the_limit() {
    use nano_server_storage::voter_tap::{Durable, VoterTap};

    use crate::raft::state_machine::await_log_release;

    let limit = std::time::Duration::from_secs(60);
    let tap = Arc::new(VoterTap::new(10));
    let waiting = tokio::spawn({
        let tap = Arc::clone(&tap);
        async move { await_log_release(&tap, 5, limit).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "cleanup did not wait");
    let synced = Durable {
        cursor: Some(5),
        pause: None,
    };
    tap.note_projected(synced, false);
    assert!(waiting.await.expect("waits"));
    assert_eq!(tap.overruns(), 0);

    let limit = std::time::Duration::from_millis(100);
    assert!(!await_log_release(&tap, 6, limit).await);
    assert_eq!(tap.overruns(), 1);
}
