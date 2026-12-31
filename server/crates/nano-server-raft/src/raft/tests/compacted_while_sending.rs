//! #4552: the leader's log is compacted while a replication task reads a range
//! of it. openraft 0.9 purged the range under the reader, and the task then
//! panicked on the missing entries. 0.10 has to hold the purge back until the
//! read has ended, because it still panics on a batch without its head.

use openraft::storage::RaftLogStorage;
use openraft::{LogState, OptionalSend, RaftLogReader, SnapshotPolicy};

use super::super::election::ElectionTrigger;
use super::*;

/// Holds the reads of the replication tasks, and counts the purges that reach
/// the store while one of them waits.
#[derive(Default)]
struct ReadHold {
    held: AtomicBool,
    reading: std::sync::atomic::AtomicUsize,
    purged_under_read: AtomicBool,
}

/// One held read, over once it is dropped (also when its task is cancelled).
struct Reading<'a>(&'a ReadHold);

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        self.0.reading.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Default)]
pub(super) struct CompactingLogStore {
    inner: MemLogStore,
    hold: Arc<ReadHold>,
    /// Once set, another election of this node is triggered while each vote
    /// for a new candidate is saved (#5052).
    pub(super) elect_during_vote_save: Arc<std::sync::OnceLock<ElectionTrigger>>,
}

/// The reader openraft hands to its replication tasks and its state machine worker.
pub(super) struct CompactingReader(CompactingLogStore);

impl RaftLogReader<RaftConfig> for CompactingReader {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, std::io::Error> {
        self.0.inner.try_get_log_entries(range).await
    }

    /// Only replication reads this way. The state machine worker, which reads
    /// what it applies, uses `try_get_log_entries`.
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<Entry>, std::io::Error> {
        let hold = Arc::clone(&self.0.hold);
        hold.reading.fetch_add(1, Ordering::SeqCst);
        let _reading = Reading(&hold);
        while hold.held.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        self.0.inner.try_get_log_entries(start..end).await
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, std::io::Error> {
        self.0.inner.read_vote().await
    }
}

impl RaftLogReader<RaftConfig> for CompactingLogStore {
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

impl RaftLogStorage<RaftConfig> for CompactingLogStore {
    type LogReader = CompactingReader;

    async fn get_log_state(&mut self) -> Result<LogState<RaftConfig>, std::io::Error> {
        self.inner.get_log_state().await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        CompactingReader(self.clone())
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), std::io::Error> {
        if let Some(elections) = self.elect_during_vote_save.get()
            && !vote.is_committed()
        {
            elections.trigger();
            // Long enough for the trigger to reach the core's queue.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        self.inner.save_vote(vote).await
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
        self.inner.append(entries, callback).await
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> Result<(), std::io::Error> {
        self.inner.truncate_after(last).await
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), std::io::Error> {
        if self.hold.reading.load(Ordering::SeqCst) > 0 {
            self.hold.purged_under_read.store(true, Ordering::SeqCst);
        }
        self.inner.purge(log_id).await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), std::io::Error> {
        self.inner.save_committed(committed).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, std::io::Error> {
        self.inner.read_committed().await
    }
}

pub(super) type Raft = crate::oraft::Raft;

/// Delivers every RPC to the one follower.
#[derive(Default)]
struct ToFollower(std::sync::OnceLock<Raft>);

impl RaftTransport for ToFollower {
    fn send<'a>(
        &'a self,
        _target: NodeId,
        _partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> crate::raft_net::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        Box::pin(async move {
            let raft = self.0.get().expect("follower is up");
            crate::raft_net::dispatch(raft, req)
                .await
                .map_err(|e| crate::raft_net::TransportError(e.to_string()))
        })
    }
}

/// Boots a node that compacts only when a test says so.
pub(super) async fn boot(
    id: NodeId,
    max_payload_entries: u64,
    log_store: CompactingLogStore,
    transport: Arc<dyn RaftTransport>,
) -> Raft {
    let config = Config {
        snapshot_policy: SnapshotPolicy::Never,
        max_payload_entries,
        ..raft_config(log_retention(0, 0, None))
    };
    let state_machine = PartitionStateMachine::new(
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        0,
        PartitionStateMachine::temp_snapshot_dir(0),
        None,
        id,
    )
    .expect("state machine");
    let network = PartitionNetwork::with_outbound_gate(
        transport,
        0,
        Arc::new(SnapshotSendProgress::default()),
        Arc::new(AtomicBool::new(true)),
    );
    let config = Arc::new(config.validate().expect("config"));
    Raft::new(id, config, network, log_store, Arc::new(state_machine))
        .await
        .expect("raft")
}

async fn write(raft: &Raft) -> LogId {
    let batch = ReplicatedBatch::new(vec![]);
    raft.client_write(batch).await.expect("write").log_id
}

/// Compacts the leader's log while the first read for a new follower is held.
/// With `remove`, the follower leaves the group during that read.
async fn purge_waits_for_the_read(remove: bool) {
    let transport = Arc::new(ToFollower::default());
    let store = CompactingLogStore::default();
    let hold = store.hold.clone();
    let leader = boot(0, 2, store, transport.clone()).await;
    let nodes = BTreeMap::from([(0, BasicNode::new("leader"))]);
    leader.initialize(nodes).await.expect("initialize");
    let elected = || leader.metrics().borrow_watched().current_leader == Some(0);
    assert!(wait_until(10_000, elected).await, "no leader");
    for _ in 0..5 {
        write(&leader).await;
    }

    let nowhere: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let follower = boot(1, 2, Default::default(), nowhere).await;
    assert!(transport.0.set(follower.clone()).is_ok());

    hold.held.store(true, Ordering::SeqCst);
    leader
        .add_learner(1, BasicNode::new("follower"), false)
        .await
        .expect("add learner");
    let reading = || hold.reading.load(Ordering::SeqCst) > 0;
    assert!(wait_until(10_000, reading).await, "nothing is read");

    let compacted = write(&leader).await;
    leader.trigger().snapshot().await.expect("snapshot");
    let built = || leader.metrics().borrow_watched().snapshot >= Some(compacted);
    assert!(wait_until(10_000, built).await, "no snapshot");
    leader
        .trigger()
        .purge_log(compacted.index)
        .await
        .expect("purge");
    if remove {
        let gone = openraft::ChangeMembers::RemoveNodes(BTreeSet::from([1]));
        let raft = leader.clone();
        // It is answered once the purge it may queue behind has run.
        tokio::spawn(async move { raft.change_membership(gone, false).await });
    }

    // Longer than several heartbeats, each of which may retry the purge.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert!(
        !hold.purged_under_read.load(Ordering::SeqCst),
        "purged under a read"
    );
    hold.held.store(false, Ordering::SeqCst);

    let purged = || leader.metrics().borrow_watched().purged >= Some(compacted);
    assert!(wait_until(10_000, purged).await, "the purge never ran");
    let next = write(&leader).await;
    if !remove {
        let caught_up = || follower.metrics().borrow_watched().last_applied >= Some(next);
        assert!(
            wait_until(10_000, caught_up).await,
            "replication does not go on: {:?}",
            follower.metrics().borrow_watched()
        );
    }
    leader.shutdown().await.expect("shutdown leader");
    follower.shutdown().await.expect("shutdown follower");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_purge_waits_for_a_replication_read() {
    purge_waits_for_the_read(false).await;
}

/// The read of a removed follower's task holds the purge back too, for as long
/// as that task runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_purge_waits_for_the_read_of_a_removed_follower() {
    purge_waits_for_the_read(true).await;
}
