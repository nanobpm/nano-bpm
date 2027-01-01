//! #4925: a leader of three voters is told to campaign again (as
//! `release_outbound` and the leadership hand-off can do) while a write is in
//! flight. With openraft 0.9 it campaigned, and could lose or renumber that
//! write. openraft 0.10 ignores the request on a leader. Either way no
//! acknowledged write may be lost, repeated or moved, whoever leads next.
//!
//! No node has an election timer. The clock is paused while the write is in
//! flight: it moves only while every task waits, so the leader lease does not
//! depend on the speed of the host.

use std::time::Duration;

use openraft::errors::{ClientWriteError, RaftError};
use openraft::storage::RaftLogStorage;
use openraft::{ChangeMembers, EntryPayload, RaftLogReader, ServerState};

use super::compacted_while_sending::{CompactingLogStore, Raft, boot};
use super::*;
use crate::raft_net::{
    BoxFuture, LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError, sender_of,
};

const VOTERS: [NodeId; 3] = [0, 1, 2];
/// A learner that does not run. The membership change removes it.
const LEARNER: NodeId = 3;

/// Only a hang reaches it.
const PATIENCE: Duration = Duration::from_secs(10);

/// Delivers RPCs in-process. Can drop what node 0 replicates, and counts the
/// votes that node 0 asks for.
#[derive(Clone, Default)]
struct CampaignTransport {
    inner: LocalCluster,
    drop_appends: Arc<AtomicBool>,
    votes_asked: Arc<AtomicU64>,
}

impl RaftTransport for CampaignTransport {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        if sender_of(&req) == Some(0) {
            if matches!(req, RaftRpcRequest::Vote(_) | RaftRpcRequest::PreVote(_)) {
                self.votes_asked.fetch_add(1, Ordering::SeqCst);
            } else if self.drop_appends.load(Ordering::SeqCst) {
                return Box::pin(async { Err(TransportError("dropped".into())) });
            }
        }
        self.inner.send(target, partition, req)
    }
}

type Refusal = Box<RaftError<RaftConfig, ClientWriteError<RaftConfig>>>;
type InFlight = tokio::task::JoinHandle<Result<LogId, Refusal>>;

/// A write that `id` identifies in the log.
async fn write(raft: &Raft, id: u64) -> Result<LogId, Refusal> {
    let command = ReplicatedCommand::new(Command::TriggerTimers { now: id }, id);
    let batch = ReplicatedBatch::new(vec![command]);
    let result = raft.client_write(batch).await;
    result.map(|r| r.log_id).map_err(Box::new)
}

async fn remove_learner(raft: &Raft) -> Result<LogId, Refusal> {
    let change = ChangeMembers::RemoveNodes([LEARNER].into());
    let result = raft.change_membership(change, false).await;
    result.map(|r| r.log_id).map_err(Box::new)
}

async fn assert_forwarded(request: impl Future<Output = Result<LogId, Refusal>>, what: &str) {
    let result = tokio::time::timeout(PATIENCE, request)
        .await
        .unwrap_or_else(|_| panic!("{what}: accepted, and never answered"));
    let refused = result.expect_err(what);
    assert!(
        refused.forward_to_leader().is_some(),
        "{what}: the caller can retry: {refused:?}"
    );
}

/// Waits until every message that is already on its way has been handled. The
/// paused clock moves only when no task can run.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

/// The three voters and what they acknowledged.
struct Group {
    transport: CampaignTransport,
    stores: Vec<CompactingLogStore>,
    rafts: Vec<Raft>,
    /// The term in which node 0 leads first.
    term: u64,
    /// The votes that node 0 asked for to get there.
    votes_asked: u64,
    /// The writes that were acknowledged, by id.
    acknowledged: BTreeMap<u64, LogId>,
}

const IN_FLIGHT: u64 = 100;
const DURING: u64 = 200;

impl Group {
    /// Forms the group with node 0 as its leader and three writes on all nodes.
    async fn boot() -> Self {
        let transport = CampaignTransport::default();
        let (mut stores, mut rafts) = (Vec::new(), Vec::new());
        for id in VOTERS {
            let store = CompactingLogStore::default();
            let raft = boot(id, 300, store.clone(), Arc::new(transport.clone())).await;
            raft.runtime_config().elect(false);
            transport.inner.register(0, id, raft.clone());
            stores.push(store);
            rafts.push(raft);
        }
        let nodes = VOTERS.map(|id| (id, BasicNode::new(format!("local-{id}"))));
        rafts[0]
            .initialize(BTreeMap::from(nodes))
            .await
            .expect("form group");
        let mut group = Self {
            transport,
            stores,
            rafts,
            term: 0,
            votes_asked: 0,
            acknowledged: BTreeMap::new(),
        };
        group.leads(0).await;
        group.term = group.rafts[0].metrics().borrow_watched().current_term;
        // A membership change needs a committed entry of the leader's term.
        group.converge(0).await;
        group.votes_asked = group.transport.votes_asked.load(Ordering::SeqCst);
        group.rafts[0]
            .add_learner(LEARNER, BasicNode::new("local-3"), false)
            .await
            .expect("add learner");
        for id in 1..=3 {
            group.write(0, id).await;
        }
        group.converge(0).await;
        group
    }

    async fn write(&mut self, leader: usize, id: u64) {
        let log_id = write(&self.rafts[leader], id).await.expect("write");
        self.acknowledged.insert(id, log_id);
    }

    /// Waits until every voter follows `leader`.
    async fn leads(&self, leader: NodeId) {
        for raft in &self.rafts {
            raft.wait(Some(PATIENCE))
                .current_leader(leader, "follow the leader")
                .await
                .expect("the leader is known");
        }
    }

    /// Waits until every voter has applied the whole log of `leader`.
    async fn converge(&self, leader: usize) {
        let last = self.rafts[leader].metrics().borrow_watched().last_log_index;
        for raft in &self.rafts {
            raft.wait(Some(PATIENCE))
                .applied_index(last, "apply the leader's log")
                .await
                .expect("the voter catches up");
        }
    }

    async fn log(&self, id: usize) -> Vec<Entry> {
        let mut store = self.stores[id].clone();
        let state = store.get_log_state().await.expect("log state");
        assert_eq!(state.last_purged_log_id, None, "nothing is compacted");
        store.try_get_log_entries(0..).await.expect("read log")
    }

    /// Starts a write that only node 0's own log has, because what node 0
    /// replicates is dropped. Returns with the clock paused and node 0's lease
    /// over, and node 0's log before that write. All of it is committed.
    async fn write_in_flight(&self) -> (Vec<Entry>, InFlight) {
        let raft = &self.rafts[0];
        let committed = self.log(0).await;

        tokio::time::pause();
        raft.runtime_config().heartbeat(false);
        self.transport.drop_appends.store(true, Ordering::SeqCst);
        let writer = raft.clone();
        let in_flight = tokio::spawn(async move { write(&writer, IN_FLIGHT).await });
        raft.wait(Some(PATIENCE))
            .log_index(Some(committed.len() as u64), "append the write in flight")
            .await
            .expect("the leader appends");
        // The lease is as long as the longest election timeout. A leader whose
        // lease is over refuses new writes, so it ends after this one.
        let lease = Duration::from_millis(raft.config().election_timeout_max);
        tokio::time::sleep(lease * 2).await;
        assert!(!in_flight.is_finished(), "acknowledged without a quorum");
        (committed, in_flight)
    }

    /// Sends the remaining requests to `leader` and checks the logs of all
    /// voters: `committed`, then exactly `added` entries.
    async fn finish(mut self, leader: usize, committed: Vec<Entry>, added: usize) {
        self.write(leader, DURING).await;
        let removed = remove_learner(&self.rafts[leader])
            .await
            .expect("the removal commits");
        self.converge(leader).await;

        let log = self.log(leader).await;
        let json = |log: &[Entry]| -> Vec<String> {
            let line = |e| serde_json::to_string(e).expect("serialize");
            log.iter().map(line).collect()
        };
        let lines = json(&log);
        for id in 0..VOTERS.len() {
            assert_eq!(json(&self.log(id).await), lines, "the log of voter {id}");
        }
        for (index, entry) in log.iter().enumerate() {
            assert_eq!(entry.log_id.index, index as u64, "no gap");
        }
        assert_eq!(
            lines[..committed.len()],
            json(&committed),
            "no committed entry was replaced"
        );
        assert_eq!(log.len(), committed.len() + added, "{lines:#?}");

        let mut written = Vec::new();
        for entry in &log {
            if let EntryPayload::Normal(batch) = &entry.payload {
                written.extend(batch.items.iter().map(|c| (c.now, entry.log_id)));
            }
        }
        written.sort();
        let acknowledged: Vec<_> = self.acknowledged.into_iter().collect();
        assert_eq!(
            written, acknowledged,
            "every acknowledged write is there once, where its caller was told"
        );
        let removal = &log[removed.index as usize];
        assert_eq!(removal.log_id, removed);
        let EntryPayload::Membership(members) = &removal.payload else {
            panic!("the removal was acknowledged for another entry: {removal:?}");
        };
        assert_eq!(
            members.nodes().map(|(id, _)| *id).collect::<Vec<_>>(),
            VOTERS
        );
        assert_eq!(members.voter_ids().collect::<Vec<_>>(), VOTERS);

        for raft in &self.rafts {
            raft.shutdown().await.expect("the raft core is alive");
        }
    }
}

/// openraft 0.10 ignores the request on a leader, so there is no election in
/// which it could lose or renumber anything: it keeps its term and its log.
#[tokio::test]
async fn a_leader_told_to_campaign_keeps_leading_and_commits_its_write() {
    let mut group = Group::boot().await;
    let (committed, in_flight) = group.write_in_flight().await;

    let raft = &group.rafts[0];
    raft.trigger().elect(false).await.expect("ask for election");
    settle().await;
    let m = raft.metrics().borrow_watched().clone();
    assert_eq!(
        (m.state, m.current_term, m.current_leader),
        (ServerState::Leader, group.term, Some(0)),
        "it does not campaign"
    );
    assert_eq!(
        group.transport.votes_asked.load(Ordering::SeqCst),
        group.votes_asked,
        "it asks for no vote"
    );

    group.transport.drop_appends.store(false, Ordering::SeqCst);
    raft.runtime_config().heartbeat(true);
    tokio::time::resume();
    let log_id = in_flight.await.expect("join").expect("commits");
    group.acknowledged.insert(IN_FLIGHT, log_id);
    // The write in flight, the next one, and the removal.
    group.finish(0, committed, 3).await;
}

/// Node 0 is told to campaign while node 1 is elected without its write.
#[tokio::test]
async fn a_leader_told_to_campaign_while_another_is_elected_follows_the_winner() {
    let mut group = Group::boot().await;
    let (committed, in_flight) = group.write_in_flight().await;

    let ask = group.rafts[0].trigger();
    ask.elect(false).await.expect("ask for election");
    let winner = group.rafts[1].trigger();
    winner.elect(false).await.expect("trigger election");
    group.leads(1).await;
    settle().await;
    for raft in &group.rafts {
        let m = raft.metrics().borrow_watched().clone();
        assert_eq!(
            (m.current_term, m.current_leader),
            (group.term + 1, Some(1)),
            "node {}: only node 1 campaigned",
            m.id
        );
    }
    let old = &group.rafts[0];
    assert_forwarded(write(old, DURING), "a write on the former leader").await;
    assert_forwarded(remove_learner(old), "a removal on the former leader").await;
    group.transport.drop_appends.store(false, Ordering::SeqCst);
    tokio::time::resume();

    // The winner never had the write in flight, so its log replaces it.
    let lost = tokio::time::timeout(PATIENCE, in_flight)
        .await
        .expect("answered")
        .expect("join")
        .expect_err("the write is lost");
    assert!(
        matches!(
            lost.api_error(),
            Some(ClientWriteError::ForwardToLeader(_) | ClientWriteError::LogEntryDiscarded(_))
        ),
        "{lost:?}"
    );
    group.write(1, IN_FLIGHT).await;
    // The new term, the two writes, and the removal.
    group.finish(1, committed, 4).await;
}
