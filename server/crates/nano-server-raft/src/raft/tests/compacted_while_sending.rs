//! #4552: the leader's log is compacted between openraft choosing a range to
//! replicate and its replication task reading it. The task must not panic on
//! the empty batch, nor ship a batch whose head is gone: the follower is
//! brought up by snapshot instead, and replication to it goes on.

use openraft::storage::RaftLogStorage;
use openraft::{LogState, OptionalSend, RaftLogReader, SnapshotPolicy};

use super::*;

/// Purges the store up to the armed log id right before the next read by a
/// replication task, i.e. after the range was chosen.
type PurgeBeforeRead = Arc<Mutex<Option<LogId>>>;

#[derive(Clone, Default)]
pub(super) struct CompactingLogStore {
    inner: MemLogStore,
    purge: PurgeBeforeRead,
    /// Once set, another election of this node is triggered while each vote
    /// for a new candidate is saved (#5052).
    pub(super) elect_during_vote_save: Arc<std::sync::OnceLock<Raft>>,
}

/// The reader openraft hands to its replication tasks.
pub(super) struct CompactingReader(CompactingLogStore);

impl RaftLogReader<RaftConfig> for CompactingReader {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, std::io::Error> {
        let armed = self.0.purge.lock().expect("purge hook").take();
        if let Some(upto) = armed {
            self.0.inner.purge(upto).await?;
        }
        self.0.inner.try_get_log_entries(range).await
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
        if let Some(raft) = self.elect_during_vote_save.get()
            && !vote.is_committed()
        {
            raft.trigger().elect(false).await.expect("trigger election");
            tokio::task::yield_now().await;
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
        self.inner.purge(log_id).await
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId>,
    ) -> Result<(), std::io::Error> {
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

/// Adds a follower whose first batch is compacted away before it is read, and
/// checks that it catches up by snapshot and then follows by log.
async fn follower_catches_up(max_payload_entries: u64, snapshot_exists: bool) {
    let transport = Arc::new(ToFollower::default());
    let store = CompactingLogStore::default();
    let purge = store.purge.clone();
    let leader = boot(0, max_payload_entries, store, transport.clone()).await;
    let nodes = BTreeMap::from([(0, BasicNode::new("leader"))]);
    leader.initialize(nodes).await.expect("initialize");
    let elected = || leader.metrics().borrow_watched().current_leader == Some(0);
    assert!(wait_until(10_000, elected).await, "no leader");

    let mut compacted = write(&leader).await;
    for _ in 0..4 {
        compacted = write(&leader).await;
    }
    if snapshot_exists {
        leader.trigger().snapshot().await.expect("snapshot");
        let built = || leader.metrics().borrow_watched().snapshot == Some(compacted);
        assert!(wait_until(10_000, built).await, "no snapshot");
    }

    let nowhere: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let follower = boot(1, max_payload_entries, Default::default(), nowhere).await;
    assert!(transport.0.set(follower.clone()).is_ok());

    *purge.lock().expect("purge hook") = Some(compacted);
    leader
        .add_learner(1, BasicNode::new("follower"), false)
        .await
        .expect("add learner");

    let caught_up = |upto| {
        let follower = follower.clone();
        move || follower.metrics().borrow_watched().last_applied >= Some(upto)
    };
    assert!(
        wait_until(10_000, caught_up(compacted)).await,
        "the follower never got the compacted entries: {:?}",
        follower.metrics().borrow_watched()
    );
    assert!(
        purge.lock().expect("purge hook").is_none(),
        "the range was compacted before it was read"
    );
    assert!(
        follower.metrics().borrow_watched().snapshot >= Some(compacted),
        "caught up by snapshot"
    );

    let next = write(&leader).await;
    assert!(
        wait_until(10_000, caught_up(next)).await,
        "log replication does not go on: {:?}",
        follower.metrics().borrow_watched()
    );
    leader.shutdown().await.expect("shutdown leader");
    follower.shutdown().await.expect("shutdown follower");
}

/// The whole chosen range is gone: the read returns nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_batch_falls_back_to_a_snapshot() {
    follower_catches_up(2, true).await;
}

/// Only the head of the chosen range is gone: the read returns its tail, which
/// must not be shipped as if it followed the range's start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_without_its_head_falls_back_to_a_snapshot() {
    follower_catches_up(300, true).await;
}

/// No snapshot covers the missing entries yet: the leader builds one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_batch_no_snapshot_covers_builds_one() {
    follower_catches_up(2, false).await;
}
