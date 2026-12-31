//! #4531: power loss at each step of a snapshot install. openraft purges the
//! log an install covers before the install publishes its snapshot, so the
//! store defers the durable purge marker until the publication is durable
//! (#4497). A stopped member keeps every write it issued; a power loss may
//! also drop the ones not yet synced. These tests recover a member from each
//! directory such a loss can leave, and pin the openraft ordering the deferral
//! relies on.
//!
//! The directories are composed from two real ones: a member parked just
//! before it publishes, and the same member once its install finished.

use std::ffi::OsString;

use openraft::raft::AppendEntriesRequest;
use openraft::storage::RaftLogStorage;
use openraft_legacy::network_v1::{
    ChunkedSnapshotReceiver, InstallSnapshotRequest, SnapshotReceiverFactory,
};

use super::log_gap::{
    LEADER, assert_boot_state, boot_follower, build_snapshot, engine, entry, lid,
};
use super::*;
use crate::raft_logstore::{RaftLogStore, peek_committed_and_purged};

const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The commit point every member holds before its install.
const COMMITTED: u64 = 2;

/// A member's log before the install, and what the install covers.
struct Shape {
    name: &'static str,
    /// The log holds every entry up to here (one per segment).
    log_end: u64,
    /// A snapshot already published, with the log purged through it.
    previous: Option<u64>,
    /// The last log index the installed snapshot covers.
    covered: u64,
}

const SHAPES: [Shape; 3] = [
    Shape {
        name: "past the end of the log",
        log_end: 4,
        previous: None,
        covered: 10,
    },
    Shape {
        name: "inside the log",
        log_end: 5,
        previous: None,
        covered: 3,
    },
    Shape {
        name: "inside a log an older snapshot starts",
        log_end: 7,
        previous: Some(1),
        covered: 5,
    },
];

/// Writes `shape`'s log, commit marker and older snapshot into `dir`.
async fn write_member(dir: &Path, shape: &Shape) {
    let mut store = RaftLogStore::open(dir).expect("open store");
    store.roll_every_entry_for_test();
    let entries: Vec<_> = (0..=shape.log_end).map(entry).collect();
    store.append_for_test(&entries).expect("append");
    store
        .save_committed(Some(lid(COMMITTED)))
        .await
        .expect("save committed");
    if let Some(previous) = shape.previous {
        let snap_dir = snapshot_dir_of(dir);
        build_snapshot(&snap_dir, lid(previous)).await;
        store.gate_purge_on_snapshot(snap_dir).expect("gate");
        store.purge(lid(previous)).await.expect("purge");
    }
}

/// An install request carrying a real snapshot that covers `covered`.
async fn install_request(covered: u64) -> InstallSnapshotRequest<RaftConfig> {
    let dir = unique_log_dir("4531-donor");
    let donor = build_snapshot(&dir, lid(covered)).await;
    let data = std::fs::read(donor.path()).expect("snapshot body");
    let _ = std::fs::remove_dir_all(&dir);
    InstallSnapshotRequest {
        vote: Vote::new_committed(2, LEADER),
        meta: transfer_meta(donor.meta().clone()),
        offset: 0,
        data,
        done: true,
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create dir");
    for file in std::fs::read_dir(from).expect("read dir") {
        let file = file.expect("dir entry");
        let target = to.join(file.file_name());
        if file.file_type().expect("file type").is_dir() {
            copy_dir(&file.path(), &target);
        } else {
            std::fs::copy(file.path(), target).expect("copy");
        }
    }
}

fn segments(dir: &Path) -> BTreeSet<OsString> {
    std::fs::read_dir(dir)
        .expect("log dir")
        .map(|f| f.expect("dir entry").file_name())
        .filter(|n| n.to_string_lossy().starts_with("seg-"))
        .collect()
}

fn purge_marker(dir: &Path) -> Option<u64> {
    peek_committed_and_purged(dir).1.map(|id| id.index)
}

fn published(dir: &Path) -> Option<u64> {
    published_snapshot_log_id(&snapshot_dir_of(dir)).map(|id| id.index)
}

/// The two real directories of one install.
struct Install {
    /// openraft has purged the log; nothing is published.
    parked: PathBuf,
    /// The snapshot is published, the marker written, the segments unlinked.
    finished: PathBuf,
}

/// Runs a real install on a real member, copying its directory at both points.
async fn run_install(shape: &Shape) -> Install {
    let finished = unique_log_dir("4531-finished");
    write_member(&finished, shape).await;
    let member = boot_follower(&finished).await.expect("boot");
    let barrier = InstallBarrier::new();
    member.arm_install_barrier_for_test(barrier.clone());
    let request = install_request(shape.covered).await;
    let install = tokio::spawn({
        let raft = member.raft.clone();
        async move { raft.install_snapshot(request).await }
    });
    tokio::time::timeout(TIMEOUT, barrier.reached())
        .await
        .expect("the install parks before it publishes");
    // openraft's purge runs beside the install: wait for it, so the copy holds
    // everything it made durable.
    let purged = || member.raft.metrics().borrow_watched().purged == Some(lid(shape.covered));
    assert!(wait_until(10_000, purged).await, "{}: purge", shape.name);
    let parked = unique_log_dir("4531-parked");
    copy_dir(&finished, &parked);

    barrier.release();
    tokio::time::timeout(TIMEOUT, install)
        .await
        .expect("the released install finishes")
        .expect("join")
        .expect("install");
    member.crash().await.expect("crash");

    // What the two points themselves guarantee.
    let name = shape.name;
    assert_eq!(published(&parked), shape.previous, "{name}: parked");
    assert_eq!(purge_marker(&parked), shape.previous, "{name}: parked");
    assert_eq!(published(&finished), Some(shape.covered), "{name}");
    assert_eq!(purge_marker(&finished), Some(shape.covered), "{name}");
    Install { parked, finished }
}

/// What survived a power loss: which snapshot pointer, whether the new purge
/// marker, and which of the segments the purge unlinks.
struct Survivors {
    step: &'static str,
    pointer: bool,
    marker: bool,
    kept: BTreeSet<OsString>,
}

/// Every state a power loss can leave, in install order.
fn survivors(reclaimed: &BTreeSet<OsString>) -> Vec<Survivors> {
    let row = |step, pointer, marker, kept: &BTreeSet<OsString>| Survivors {
        step,
        pointer,
        marker,
        kept: kept.clone(),
    };
    let mut rows = vec![
        // The rename was either not issued yet or not synced: the pointer is
        // still only the staging file.
        row(
            "before the pointer rename is durable",
            false,
            false,
            reclaimed,
        ),
        // The rename reached the disk ahead of the directory sync, or the sync
        // ran and the purge marker was not written yet.
        row("published, before the marker", true, false, reclaimed),
    ];
    // The unlinks are issued before the marker and share its directory sync, so
    // each one may be lost, or survive without the marker, on its own.
    let all: Vec<_> = reclaimed.iter().collect();
    for mask in 0..(1u32 << all.len()) {
        let kept: BTreeSet<OsString> = all
            .iter()
            .enumerate()
            .filter(|(bit, _)| mask & (1 << bit) != 0)
            .map(|(_, name)| (*name).clone())
            .collect();
        if kept.len() < all.len() {
            rows.push(row("unlinks without the marker", true, false, &kept));
        }
        rows.push(row("marker, some unlinks lost", true, true, &kept));
    }
    rows
}

/// Composes the directory `state` leaves.
fn compose(install: &Install, state: &Survivors, reclaimed: &BTreeSet<OsString>) -> PathBuf {
    let dir = unique_log_dir("4531-image");
    copy_dir(&install.parked, &dir);
    let new_snapshots = snapshot_dir_of(&install.finished);
    let snapshots = snapshot_dir_of(&dir);
    if state.pointer {
        std::fs::remove_dir_all(&snapshots).expect("remove snapshots");
        copy_dir(&new_snapshots, &snapshots);
    } else {
        // The promoted body is durable; the pointer is still a staging file.
        let body = read_snapshot_ptr(&new_snapshots).expect("pointer");
        let name = body.path().file_name().expect("body name");
        std::fs::copy(body.path(), snapshots.join(name)).expect("copy body");
        std::fs::copy(
            snapshot_ptr_path(&new_snapshots),
            snapshots.join("current-snapshot.json.tmp-1"),
        )
        .expect("copy staged pointer");
    }
    if state.marker {
        std::fs::copy(install.finished.join("state.json"), dir.join("state.json"))
            .expect("copy marker");
    }
    for name in reclaimed.difference(&state.kept) {
        std::fs::remove_file(dir.join(name)).expect("unlink segment");
    }
    dir
}

/// Recovers a member from `dir` and checks nothing it needs is missing.
async fn assert_recovers(dir: &Path, shape: &Shape, state: &Survivors) {
    let what = format!("{}: {} (kept {:?})", shape.name, state.step, state.kept);
    let snapshot = if state.pointer {
        Some(shape.covered)
    } else {
        shape.previous
    };
    assert_eq!(published(dir), snapshot, "{what}");
    assert!(purge_marker(dir) <= snapshot, "{what}: marker on disk");

    let member = match boot_follower(dir).await {
        Ok(member) => member,
        Err(e) => panic!("{what}: refused to boot: {e}"),
    };
    let recovered = snapshot.unwrap_or(0).max(COMMITTED);
    let purged = purge_marker(dir);
    assert!(purged <= snapshot, "{what}: marker {purged:?} after boot");
    assert_boot_state(&member, recovered, purged).await;

    // The next leader continues this log and commits all of it: openraft
    // reads and applies every entry above the recovery point.
    let log_end = shape.log_end.max(recovered);
    let response = member
        .raft
        .append_entries(AppendEntriesRequest {
            vote: Vote::new_committed(100, LEADER),
            prev_log_id: Some(lid(log_end)),
            entries: vec![entry(log_end + 1)],
            leader_commit: Some(lid(log_end + 1)),
        })
        .await
        .unwrap_or_else(|e| panic!("{what}: append: {e}"));
    assert!(
        matches!(response, Ok(_)),
        "{what}: {response:?}"
    );
    assert_boot_state(&member, log_end + 1, purged).await;
    member.crash().await.expect("crash");

    let mut log = RaftLogStore::open(dir).expect("reopen");
    let present: Vec<u64> = log
        .try_get_log_entries(..)
        .await
        .expect("read log")
        .iter()
        .map(|e| e.log_id.index)
        .collect();
    let first = purged.map_or(0, |p| p + 1);
    let expected: Vec<u64> = (first..=log_end + 1).collect();
    assert_eq!(present, expected, "{what}: the log above the marker");
}

/// Power loss at every step of an install, over every shape of log: the member
/// boots, no committed entry is missing between its recovery point and its log,
/// and the purge marker never passes the published snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_recovers_from_power_loss_at_every_install_step() {
    for shape in &SHAPES {
        let install = run_install(shape).await;
        let reclaimed: BTreeSet<_> = segments(&install.parked)
            .difference(&segments(&install.finished))
            .cloned()
            .collect();
        assert!(reclaimed.len() >= 2, "{}: {reclaimed:?}", shape.name);
        for state in survivors(&reclaimed) {
            let dir = compose(&install, &state, &reclaimed);
            assert_recovers(&dir, shape, &state).await;
            let _ = std::fs::remove_dir_all(&dir);
        }
        let _ = std::fs::remove_dir_all(&install.parked);
        let _ = std::fs::remove_dir_all(&install.finished);
    }
}

/// A storage call openraft made, by the last log index it names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Append(u64),
    Commit(u64),
    Truncate(u64),
    Purge(u64),
    InstallDone,
}

#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Call>>>);

impl Calls {
    fn push(&self, call: Call) {
        self.0.lock().expect("calls").push(call);
    }

    fn all(&self) -> Vec<Call> {
        self.0.lock().expect("calls").clone()
    }
}

/// The production log store, recording every mutation openraft orders.
struct RecordingLog {
    inner: RaftLogStore,
    calls: Calls,
}

impl RaftLogReader<RaftConfig> for RecordingLog {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, std::io::Error> {
        self.inner.try_get_log_entries(range).await
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, std::io::Error> {
        self.inner.read_vote().await
    }
}

impl RaftLogStorage<RaftConfig> for RecordingLog {
    type LogReader = RaftLogStore;

    async fn get_log_state(&mut self) -> Result<LogState<RaftConfig>, std::io::Error> {
        self.inner.get_log_state().await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.inner.get_log_reader().await
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), std::io::Error> {
        self.inner.save_vote(vote).await
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId>,
    ) -> Result<(), std::io::Error> {
        if let Some(id) = committed {
            self.calls.push(Call::Commit(id.index));
        }
        self.inner.save_committed(committed).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, std::io::Error> {
        self.inner.read_committed().await
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<RaftConfig>,
    ) -> Result<(), std::io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        if let Some(last) = entries.last() {
            self.calls.push(Call::Append(last.log_id.index));
        }
        self.inner.append(entries, callback).await
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> Result<(), std::io::Error> {
        let first_removed = last.map_or(0, |id| id.index + 1);
        self.calls.push(Call::Truncate(first_removed));
        self.inner.truncate_after(last).await
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), std::io::Error> {
        self.calls.push(Call::Purge(log_id.index));
        self.inner.purge(log_id).await
    }
}

/// The production state machine, recording when an install returns.
struct RecordingStateMachine {
    inner: Arc<PartitionStateMachine>,
    calls: Calls,
}

impl SnapshotReceiverFactory<RaftConfig> for RecordingStateMachine {
    type SnapshotReceiver = SnapshotFile;

    async fn begin_receiving_snapshot(&mut self) -> Result<SnapshotFile, std::io::Error> {
        SnapshotReceiverFactory::begin_receiving_snapshot(&mut self.inner).await
    }
}

impl RaftStateMachine<RaftConfig> for RecordingStateMachine {
    type SnapshotBuilder = PartitionSnapshotBuilder;
    type SnapshotData = SnapshotFile;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembership), std::io::Error>
    {
        self.inner.applied_state().await
    }

    async fn apply<S>(&mut self, entries: S) -> Result<(), std::io::Error>
    where
        S: futures_util::Stream<Item = Result<EntryResponder<RaftConfig>, std::io::Error>>
            + Unpin
            + OptionalSend,
    {
        self.inner.apply(entries).await
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.inner.get_snapshot_builder().await
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: SnapshotFile,
    ) -> Result<(), std::io::Error> {
        let installed = RaftStateMachine::install_snapshot(&mut self.inner, meta, snapshot).await;
        self.calls.push(Call::InstallDone);
        installed
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot>, std::io::Error> {
        self.inner.get_current_snapshot().await
    }
}

/// Pins the openraft ordering the deferred purge relies on: between the purge
/// of an install and the end of that install, no append, commit or truncate
/// reaches the log store. Otherwise a power loss in that window could leave
/// entries, or a commit point, above a log whose recovery point is still the
/// old one. An openraft upgrade that reorders its commands fails here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn openraft_holds_log_commands_back_until_an_install_ends() {
    let shape = &SHAPES[1];
    let dir = unique_log_dir("4531-order");
    write_member(&dir, shape).await;
    let snap_dir = snapshot_dir_of(&dir);
    let log = RaftLogStore::open(&dir).expect("open store");
    let sm = Arc::new(
        PartitionStateMachine::new(engine(), 0, snap_dir.clone(), None, 0).expect("state machine"),
    );
    log.gate_purge_on_snapshot(snap_dir).expect("gate");
    sm.bind_log_store(&log);
    let barrier = InstallBarrier::new();
    sm.halt_handle().arm_install_barrier(barrier.clone());
    let calls = Calls::default();
    let raft = openraft::Raft::new(
        0,
        Arc::new(raft_config(log_retention(0, 0, None)).validate().expect("config")),
        PartitionNetwork::new(
            Arc::new(NullTransport),
            0,
            Arc::new(SnapshotSendProgress::default()),
        ),
        RecordingLog {
            inner: log,
            calls: calls.clone(),
        },
        RecordingStateMachine {
            inner: sm,
            calls: calls.clone(),
        },
    )
    .await
    .expect("raft");
    // As in `boot_follower`: the leader is played by hand.
    raft.runtime_config().elect(false);

    let request = install_request(shape.covered).await;
    let install = tokio::spawn({
        let raft = raft.clone();
        async move { raft.install_snapshot(request).await }
    });
    tokio::time::timeout(TIMEOUT, barrier.reached())
        .await
        .expect("the install parks");

    // In this order: a commit of entries the log already holds, an append by
    // the same leader, then a new leader that replaces that uncommitted entry
    // (which truncates the log), appends one more and commits both.
    let end = shape.log_end;
    let request = |term, entries, commit| AppendEntriesRequest {
        vote: Vote::new_committed(term, LEADER),
        prev_log_id: Some(lid(end)),
        entries,
        leader_commit: Some(commit),
    };
    let new_lid = |index| LogId::new(crate::oraft::leader_id(100, LEADER), index);
    let new_entry = |index| Entry {
        log_id: new_lid(index),
        payload: EntryPayload::Blank,
    };
    let requests = [
        request(2, vec![], lid(end)),
        request(2, vec![entry(end + 1)], lid(end)),
        request(
            100,
            vec![new_entry(end + 1), new_entry(end + 2)],
            new_lid(end + 2),
        ),
    ];
    let appends = tokio::spawn({
        let raft = raft.clone();
        async move {
            // The first poll sends the requests in order.
            let sent = requests.map(|r| raft.append_entries(r));
            futures_util::future::join_all(sent).await
        }
    });
    // The core has handled all three once its in-memory log holds the last
    // entry, so whatever it would run early has been run by then.
    let handled = || raft.metrics().borrow_watched().last_log_index == Some(end + 2);
    assert!(wait_until(10_000, handled).await, "requests handled");
    assert_eq!(
        calls.all(),
        [Call::Purge(shape.covered)],
        "while installing"
    );

    barrier.release();
    tokio::time::timeout(TIMEOUT, install)
        .await
        .expect("the released install finishes")
        .expect("join")
        .expect("install");
    for response in tokio::time::timeout(TIMEOUT, appends)
        .await
        .expect("the appends finish")
        .expect("join")
    {
        let response = response.expect("append");
        assert!(matches!(response, Ok(_)));
    }
    let applied = || raft.metrics().borrow_watched().last_applied == Some(new_lid(end + 2));
    assert!(wait_until(10_000, applied).await, "applied");
    let calls = calls.all();
    assert_eq!(
        calls[..2],
        [Call::Purge(shape.covered), Call::InstallDone],
        "{calls:?}"
    );
    // Everything held back then ran, with the log changes in request order.
    let log_changes: Vec<_> = calls[2..]
        .iter()
        .filter(|call| !matches!(call, Call::Commit(_)))
        .copied()
        .collect();
    assert_eq!(
        log_changes,
        [
            Call::Append(end + 1),
            Call::Truncate(end + 1),
            Call::Append(end + 2),
        ],
        "{calls:?}"
    );
    for late in [Call::Commit(end), Call::Commit(end + 2)] {
        assert!(calls[2..].contains(&late), "{late:?} in {calls:?}");
    }
    raft.shutdown().await.expect("shutdown");
    let _ = std::fs::remove_dir_all(&dir);
}
