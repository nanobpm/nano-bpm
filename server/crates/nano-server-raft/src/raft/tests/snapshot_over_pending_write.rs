//! #4797: a deposed leader with writes still waiting catches up by snapshot.
//! The snapshot carries no per-entry result, so a write it covers may or may
//! not have been applied. Its waiter must be told exactly that. It used to wait
//! forever, and the partition's serial proposal batcher with it, or was told
//! "not applied" when the snapshot replaced a later entry.
//!
//! #4969: every write the snapshot does not cover keeps its waiter, and is
//! answered by its own commit or truncation.
//!
//! #4989: a write the snapshot covers is answered the same way when the install
//! then fails, which ends the Raft core.

use std::time::Duration;

use openraft::errors::{ClientWriteError, Fatal, RaftError};
use openraft::raft::AppendEntriesRequest;
use openraft_legacy::network_v1::{ChunkedSnapshotReceiver, InstallSnapshotRequest};
use tokio::io::AsyncWriteExt;
use tokio::task::JoinHandle;

use super::log_gap::build_snapshot;
use super::*;
use crate::raft_net::LocalCluster;

const ANSWER_BOUND: Duration = Duration::from_secs(10);

/// What the client of a write is told.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    /// The result of applying the entry at this index.
    Applied(u64),
    Unknown,
    NotApplied,
}

/// The vote of the leader that deposes member 0.
fn new_vote() -> Vote {
    Vote::new_committed(50, 1)
}

/// The log id of an entry of the leader that deposes member 0.
fn new_log_id(index: u64) -> LogId {
    LogId::new(crate::oraft::leader_id(50, 1), index)
}

async fn answer(write: JoinHandle<Answer>) -> Answer {
    tokio::time::timeout(ANSWER_BOUND, write)
        .await
        .expect("the write is answered")
        .expect("join")
}

/// Member 0 leads a two-voter group. Once the other voter is gone, nothing it
/// writes commits any more.
struct DeposedLeader {
    part: Arc<RaftPartition>,
    dir: PathBuf,
    /// Its last log index before any write of the test.
    last: u64,
}

/// The other voter is already gone.
async fn boot(tag: &str) -> DeposedLeader {
    let (leader, voter) = boot_with_voter(tag).await;
    voter.raft.shutdown().await.expect("stop the other voter");
    leader
}

/// The other voter still runs, and is returned. Neither member starts an
/// election: the tests play the new leader by hand, and a member that raised its
/// term during a delay between two requests would reject the second.
async fn boot_with_voter(tag: &str) -> (DeposedLeader, Arc<RaftPartition>) {
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let dir = unique_log_dir(tag);
    let mut parts = Vec::new();
    for (id, log_dir) in [(0, Some(dir.clone())), (1, None)] {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), log_dir)
            .await
            .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        parts.push(Arc::new(part));
    }
    let members = (0..2)
        .map(|id| (id, BasicNode::new(format!("local-{id}"))))
        .collect::<BTreeMap<_, _>>();
    parts[1].raft.runtime_config().elect(false);
    parts[0].initialize(members).await.expect("form group");
    let leads = || parts[0].raft.metrics().borrow_watched().current_leader == Some(0);
    assert!(wait_until(5_000, leads).await, "member 0 leads");
    parts[0].raft.runtime_config().elect(false);
    parts[0]
        .propose(deploy_command(), 1_000)
        .await
        .expect("a write commits while both voters are up");
    let last = last_index(&parts[0]);
    let voter = parts.remove(1);
    let part = parts.remove(0);
    (DeposedLeader { part, dir, last }, voter)
}

fn last_index(part: &RaftPartition) -> u64 {
    part.raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap_or(0)
}

impl DeposedLeader {
    async fn await_last_index(&self, index: u64) {
        let written = || last_index(&self.part) == index;
        assert!(wait_until(5_000, written).await, "entry {index} is written");
    }

    /// Writes the next entry, at `last + nth`, and leaves its client waiting.
    async fn write(&self, nth: u64) -> JoinHandle<Answer> {
        let raft = self.part.raft.clone();
        let pending = tokio::spawn(async move {
            let item = ReplicatedCommand::new(deploy_command(), 2_000);
            match raft.client_write(ReplicatedBatch::new(vec![item])).await {
                Ok(done) => {
                    assert_eq!(done.data.items.len(), 1, "the entry's own result");
                    assert_eq!(done.data.items[0].error, None);
                    Answer::Applied(done.log_id.index)
                }
                Err(error) => match error.into_api_error().expect("the core still runs") {
                    ClientWriteError::LogEntryDiscarded(_) => Answer::Unknown,
                    ClientWriteError::ForwardToLeader(_) => Answer::NotApplied,
                    other => panic!("unexpected answer: {other}"),
                },
            }
        });
        self.await_last_index(self.last + nth).await;
        pending
    }

    async fn committed(&self) -> LogId {
        let committed = self
            .part
            .raft
            .with_raft_state(|s| s.local_committed().copied())
            .await;
        committed
            .expect("the core runs")
            .expect("something is committed")
    }

    async fn await_committed(&self, upto: LogId) {
        let reached = async {
            while self.committed().await != upto {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(ANSWER_BOUND, reached)
            .await
            .expect("the entry is committed");
    }

    /// The log id of member 0's own entry at `index`.
    async fn own_log_id(&self, index: u64) -> LogId {
        // Taken before any other leader's entry or snapshot is committed.
        LogId::new(self.committed().await.leader_id, index)
    }

    /// Receives a snapshot up to `upto`, without installing it.
    async fn receive_snapshot(&self, upto: LogId) -> Snapshot {
        self.receive_edited_snapshot(upto, |_| {}).await
    }

    /// Like [`receive_snapshot`](Self::receive_snapshot), with the body changed
    /// by `edit` on its way.
    async fn receive_edited_snapshot(
        &self,
        upto: LogId,
        edit: impl FnOnce(&mut Vec<u8>),
    ) -> Snapshot {
        let donor_dir = unique_log_dir("4969-donor");
        let donor = build_snapshot(&donor_dir, upto).await;
        let mut body = std::fs::read(donor.path()).expect("snapshot body");
        edit(&mut body);
        let meta = donor.meta().clone();
        let _ = std::fs::remove_dir_all(&donor_dir);
        // Where the member itself would receive it.
        static RECEIVED: AtomicU64 = AtomicU64::new(0);
        let nth = RECEIVED.fetch_add(1, Ordering::Relaxed);
        let path = self
            .part
            .snapshot_dir()
            .join(format!("incoming-test-{nth}.tmp"));
        let mut snapshot = SnapshotFile::receiving(
            std::fs::File::create_new(&path).expect("begin receiving"),
            path.clone(),
            InFlightSnapshot::register(&Arc::default(), &path),
            &self.part.snapshot_gate(),
        );
        snapshot.write_all(&body).await.expect("write the body");
        snapshot.shutdown().await.expect("finish the body");
        Snapshot { meta, snapshot }
    }

    /// The new leader's AppendEntries: `entries` after `prev`, all of it
    /// committed up to `commit`.
    async fn append(&self, prev: LogId, entries: Vec<Entry>, commit: LogId) {
        let request = AppendEntriesRequest {
            vote: new_vote(),
            prev_log_id: Some(prev),
            entries,
            leader_commit: Some(commit),
        };
        let response = self.part.raft.append_entries(request).await;
        assert!(response.expect("append").is_ok());
    }

    /// Installs a newer leader's snapshot up to `index`.
    async fn install_snapshot(&self, index: u64) {
        let donor_dir = unique_log_dir("4797-donor");
        let upto = new_log_id(index);
        let donor = build_snapshot(&donor_dir, upto).await;
        let request = InstallSnapshotRequest {
            vote: new_vote(),
            meta: transfer_meta(donor.meta().clone()),
            offset: 0,
            data: std::fs::read(donor.path()).expect("snapshot body"),
            done: true,
        };
        let installed = self.part.raft.install_snapshot(request).await;
        installed.expect("install");
        let applied = || self.part.raft.metrics().borrow_watched().last_applied == Some(upto);
        assert!(wait_until(5_000, applied).await, "snapshot installed");
        let _ = std::fs::remove_dir_all(&donor_dir);
    }

    async fn stop(self) {
        self.part.raft.shutdown().await.ok();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Through the batcher: the covered proposal is answered "unknown", neither
/// left waiting nor reported as the retryable "not applied" ([`ProposeError::
/// Leader`]), and the next proposal is no longer stuck behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proposal_a_snapshot_covers_is_answered_as_unknown() {
    let leader = boot("4797-batcher").await;
    let part = Arc::clone(&leader.part);
    let pending = tokio::spawn(async move { part.propose(deploy_command(), 2_000).await });
    leader.await_last_index(leader.last + 1).await;

    leader.install_snapshot(leader.last + 10).await;
    let answer = tokio::time::timeout(ANSWER_BOUND, pending)
        .await
        .expect("the covered proposal is answered")
        .expect("join");
    let error = answer.expect_err("no result is known").to_string();
    assert!(error.contains("outcome is unknown"), "{error}");

    let next = leader.part.propose(deploy_command(), 3_000);
    let next = tokio::time::timeout(ANSWER_BOUND, next)
        .await
        .expect("the batcher is free again");
    assert!(next.is_err(), "member 0 leads no more");
    leader.stop().await;
}

/// A new leader's entry replaces the proposal's and is committed at its index, so
/// the proposal was certainly not applied: the retryable [`ProposeError::Leader`].
/// Until that commit another member could still commit the proposal, so it is not
/// answered; the truncation alone proves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proposal_another_committed_entry_replaced_is_answered_as_not_applied() {
    let leader = boot("4156-replaced").await;
    let committed = leader.committed().await;
    let part = Arc::clone(&leader.part);
    let pending = tokio::spawn(async move { part.propose(deploy_command(), 2_000).await });
    leader.await_last_index(leader.last + 1).await;

    let theirs = new_log_id(leader.last + 1);
    let entry = Entry {
        log_id: theirs,
        payload: EntryPayload::Blank,
    };
    leader.append(committed, vec![entry], committed).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!pending.is_finished(), "nothing is settled yet");

    leader.append(theirs, vec![], theirs).await;
    let answer = tokio::time::timeout(ANSWER_BOUND, pending)
        .await
        .expect("the replaced proposal is answered")
        .expect("join");
    let error = answer.expect_err("not applied");
    let leader_gone = error.downcast_ref::<ProposeError>() == Some(&ProposeError::Leader);
    assert!(leader_gone, "{error:?}");
    leader.stop().await;
}

/// The snapshot conflicts with a later local entry, so the local tail is
/// truncated. A write below the conflict may still be part of the snapshot:
/// "not applied" would let its caller send it twice. openraft 0.10 answers the
/// write above the snapshot with the same `LogEntryDiscarded`, so it is
/// "unknown" too: less precise, never wrong.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_truncating_snapshot_does_not_report_covered_writes_as_lost() {
    let leader = boot("4797-conflict").await;
    let mut pending = Vec::new();
    for nth in 1..=3 {
        pending.push(leader.write(nth).await);
    }

    leader.install_snapshot(leader.last + 2).await;
    let mut answers = Vec::new();
    for write in pending {
        answers.push(answer(write).await);
    }
    assert_eq!(answers, [Answer::Unknown; 3]);
    leader.stop().await;
}

/// Two writes are committed, but the engine is busy and neither is applied yet,
/// when a snapshot covers them and a third, uncommitted write. The snapshot
/// conflicts with the third entry, so the uncommitted tail is truncated too. The
/// queued applies still run, so the first two get their real results.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_write_whose_apply_is_queued_gets_its_result() {
    let (leader, voter) = boot_with_voter("4969-queued-apply").await;
    let last = leader.last;
    // Received first: the state machine worker opens the file, and it is about
    // to be stuck behind the engine.
    let snapshot = leader.receive_snapshot(new_log_id(last + 3)).await;
    let (release, stalled) = std::sync::mpsc::channel::<()>();
    leader.part.sm_engine().spawn_job(move |_| {
        let _ = stalled.recv();
    });

    let first = leader.write(1).await;
    let second = leader.write(2).await;
    leader
        .await_committed(leader.own_log_id(last + 2).await)
        .await;
    voter.raft.shutdown().await.expect("stop the other voter");
    let uncommitted = leader.write(3).await;

    let raft = leader.part.raft.clone();
    let install =
        tokio::spawn(async move { raft.install_full_snapshot(new_vote(), snapshot).await });
    // Answered by the acceptance of the snapshot, with the engine still busy.
    assert_eq!(answer(uncommitted).await, Answer::Unknown);
    assert!(!first.is_finished() && !second.is_finished());

    release.send(()).expect("the engine is still busy");
    assert_eq!(answer(first).await, Answer::Applied(last + 1));
    assert_eq!(answer(second).await, Answer::Applied(last + 2));
    install.await.expect("join").expect("install");
    assert_eq!(leader.committed().await, new_log_id(last + 3));
    leader.stop().await;
}

/// A snapshot of a leader with an older vote is rejected, although its log id
/// is newer. The pending write is answered by its commit, not by the snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_with_an_older_vote_leaves_a_write_pending() {
    let leader = boot("4969-older-vote").await;
    let committed = leader.committed().await;
    let own = leader.own_log_id(leader.last + 1).await;
    let pending = leader.write(1).await;

    let snapshot = leader.receive_snapshot(new_log_id(leader.last + 10)).await;
    let older = Vote::new_committed(0, 1);
    let response = leader.part.raft.install_full_snapshot(older, snapshot);
    assert!(response.await.expect("answered").vote > older, "rejected");
    assert_eq!(leader.committed().await, committed);

    // A wrong answer above would be the one received here.
    leader.append(own, vec![], own).await;
    assert_eq!(answer(pending).await, Answer::Applied(own.index));
    leader.stop().await;
}

/// The vote is accepted, but the snapshot ends below or at the committed index:
/// nothing is installed, and the write is answered by its commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_not_newer_than_the_commit_leaves_a_write_pending() {
    let leader = boot("4969-not-newer").await;
    let committed = leader.committed().await;
    assert_eq!(committed.index, leader.last);
    let below = leader.own_log_id(leader.last - 1).await;
    let own = leader.own_log_id(leader.last + 1).await;
    let pending = leader.write(1).await;

    for upto in [below, committed] {
        let snapshot = leader.receive_snapshot(upto).await;
        let response = leader.part.raft.install_full_snapshot(new_vote(), snapshot);
        assert_eq!(response.await.expect("answered").vote, new_vote());
        assert_eq!(leader.committed().await, committed);
    }

    leader.append(own, vec![], own).await;
    assert_eq!(answer(pending).await, Answer::Applied(own.index));
    leader.stop().await;
}

/// The snapshot ends at an entry the local log also has, so the entries above
/// it stay. Their writes wait on: one is then committed, one is truncated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_matching_the_log_leaves_the_writes_above_it_pending() {
    let leader = boot("4969-matching").await;
    let last = leader.last;
    let matching = leader.own_log_id(last + 2).await;
    let kept = leader.own_log_id(last + 3).await;
    let mut pending = Vec::new();
    for nth in 1..=4 {
        pending.push(leader.write(nth).await);
    }
    let truncated = pending.pop().expect("write 4");
    let committed = pending.pop().expect("write 3");

    let snapshot = leader.receive_snapshot(matching).await;
    let response = leader.part.raft.install_full_snapshot(new_vote(), snapshot);
    response.await.expect("install");
    assert_eq!(leader.committed().await, matching);
    for covered in pending {
        assert_eq!(answer(covered).await, Answer::Unknown);
    }

    leader.append(kept, vec![], kept).await;
    assert_eq!(answer(committed).await, Answer::Applied(last + 3));
    let conflicting = Entry {
        log_id: new_log_id(last + 4),
        payload: EntryPayload::Blank,
    };
    leader.append(kept, vec![conflicting], kept).await;
    // openraft 0.10 does not tell a truncated write from a covered one.
    assert_eq!(answer(truncated).await, Answer::Unknown);
    leader.stop().await;
}

/// The snapshot is accepted, but its body is cut short and the state machine
/// cannot install it. The covered writes were answered at the acceptance, and
/// "unknown" stays correct: another member may have applied them. "Not applied"
/// would be wrong although the snapshot also truncates the second one. The core
/// then stops with the storage error, and refuses later proposals.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_install_answers_covered_writes_as_unknown_and_stops_the_core() {
    let leader = boot("4989-failed-install").await;
    let first = leader.write(1).await;
    let second = leader.write(2).await;

    let upto = new_log_id(leader.last + 2);
    let snapshot = leader
        .receive_edited_snapshot(upto, |body| body.truncate(body.len() / 2))
        .await;
    let install = leader.part.raft.install_full_snapshot(new_vote(), snapshot);
    let installed = tokio::time::timeout(ANSWER_BOUND, install)
        .await
        .expect("the install is answered");
    assert!(
        matches!(installed, Err(Fatal::StorageError(_))),
        "{installed:?}"
    );

    // An answer lost with the core would fail in the client task.
    assert_eq!(answer(first).await, Answer::Unknown);
    assert_eq!(answer(second).await, Answer::Unknown);

    let running = leader
        .part
        .raft
        .metrics()
        .borrow_watched()
        .running_state
        .clone();
    assert!(
        matches!(running, Err(Fatal::StorageError(_))),
        "{running:?}"
    );

    let item = ReplicatedCommand::new(deploy_command(), 3_000);
    let write = leader
        .part
        .raft
        .client_write(ReplicatedBatch::new(vec![item]));
    let refused = tokio::time::timeout(ANSWER_BOUND, write)
        .await
        .expect("a later write is answered");
    assert!(
        matches!(refused, Err(RaftError::Fatal(Fatal::StorageError(_)))),
        "{refused:?}"
    );
    let next = leader.part.propose(deploy_command(), 3_000);
    let next = tokio::time::timeout(ANSWER_BOUND, next)
        .await
        .expect("a later proposal is answered");
    assert!(next.is_err(), "the core is stopped");
    leader.stop().await;
}
