//! #4925: a leader of three voters campaigns again (as `release_outbound` and
//! the leadership hand-off make it do) while a write is in flight, and the
//! voters' replies are held back. It must refuse every request meanwhile, and
//! no acknowledged write may be lost, repeated or moved, whoever leads next.
//!
//! No node has an election timer until a test starts it. The clock is paused from before the campaign
//! until its outcome: it moves only while every task waits, so neither the
//! leader lease nor the timeout of a held reply depends on the speed of the host.

use std::time::Duration;

use openraft::error::{ClientWriteError, RaftError};
use openraft::storage::RaftLogStorage;
use openraft::{ChangeMembers, EntryPayload, RaftLogReader, ServerState};
use tokio::sync::{mpsc, oneshot};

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

/// A voter's reply to node 0 that is on its way until this is dropped.
struct HeldVote {
    granted: bool,
    _release: oneshot::Sender<()>,
}

/// Delivers RPCs in-process. Can drop what node 0 replicates, and can hold back
/// the replies to its vote requests after the voters have decided.
#[derive(Clone, Default)]
struct CampaignTransport {
    inner: LocalCluster,
    drop_appends: Arc<AtomicBool>,
    hold_votes: Arc<Mutex<Option<mpsc::UnboundedSender<HeldVote>>>>,
}

impl RaftTransport for CampaignTransport {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        let from_node_0 = sender_of(&req) == Some(0);
        let is_vote = matches!(req, RaftRpcRequest::Vote(_));
        if from_node_0 && !is_vote && self.drop_appends.load(Ordering::SeqCst) {
            return Box::pin(async { Err(TransportError("dropped".into())) });
        }
        let hold = self.hold_votes.lock().unwrap().clone();
        let hold = hold.filter(|_| from_node_0 && is_vote);
        Box::pin(async move {
            let reply = self.inner.send(target, partition, req).await;
            if let (Some(hold), Ok(RaftRpcResponse::Vote(vote))) = (hold, &reply) {
                let (release, released) = oneshot::channel();
                let granted = vote.vote_granted;
                let held = HeldVote {
                    granted,
                    _release: release,
                };
                assert!(hold.send(held).is_ok(), "the test takes the reply");
                let _ = released.await;
            }
            reply
        })
    }
}

type Refusal = Box<RaftError<NodeId, ClientWriteError<NodeId, BasicNode>>>;

/// A write that `id` identifies in the log.
async fn write(raft: &Raft, id: u64) -> Result<LogId<NodeId>, Refusal> {
    let command = ReplicatedCommand::new(Command::TriggerTimers { now: id }, id);
    let batch = ReplicatedBatch::new(vec![command]);
    let result = raft.client_write(batch).await;
    result.map(|r| r.log_id).map_err(Box::new)
}

async fn remove_learner(raft: &Raft) -> Result<LogId<NodeId>, Refusal> {
    let change = ChangeMembers::RemoveNodes([LEARNER].into());
    let result = raft.change_membership(change, false).await;
    result.map(|r| r.log_id).map_err(Box::new)
}

async fn assert_forwarded(
    request: impl Future<Output = Result<LogId<NodeId>, Refusal>>,
    what: &str,
) {
    let result = tokio::time::timeout(PATIENCE, request)
        .await
        .unwrap_or_else(|_| panic!("{what}: accepted, and never answered"));
    let refused = result.expect_err(what);
    assert!(
        refused.forward_to_leader::<BasicNode>().is_some(),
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
    /// The writes that were acknowledged, by id.
    acknowledged: BTreeMap<u64, LogId<NodeId>>,
}

/// Node 0's campaign, while the replies of both other voters are on their way.
struct Campaign {
    /// Node 0's log before the write in flight. All of it is committed.
    committed: Vec<Entry<RaftConfig>>,
    in_flight: tokio::task::JoinHandle<Result<LogId<NodeId>, Refusal>>,
    replies: Vec<HeldVote>,
    held_at: tokio::time::Instant,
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
            acknowledged: BTreeMap::new(),
        };
        group.leads(0).await;
        group.term = group.rafts[0].metrics().borrow().current_term;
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
        let last = self.rafts[leader].metrics().borrow().last_log_index;
        for raft in &self.rafts {
            raft.wait(Some(PATIENCE))
                .applied_index(last, "apply the leader's log")
                .await
                .expect("the voter catches up");
        }
    }

    async fn log(&self, id: usize) -> Vec<Entry<RaftConfig>> {
        let mut store = self.stores[id].clone();
        let state = store.get_log_state().await.expect("log state");
        assert_eq!(state.last_purged_log_id, None, "nothing is compacted");
        store.try_get_log_entries(0..).await.expect("read log")
    }

    /// Makes node 0 campaign again while a write is only in its own log, and
    /// holds back the replies of the other voters. They grant their votes, or
    /// refuse them because they heard from the leader within its lease.
    /// Requests that arrive now are refused. Returns with the clock paused.
    async fn campaign(&self, granted: bool) -> Campaign {
        let raft = &self.rafts[0];
        let committed = self.log(0).await;

        tokio::time::pause();
        raft.runtime_config().heartbeat(false);
        if granted {
            // The lease is as long as the longest election timeout.
            let lease = Duration::from_millis(raft.config().election_timeout_max);
            tokio::time::sleep(lease * 2).await;
        } else {
            raft.trigger().heartbeat().await.expect("heartbeat");
            settle().await;
        }

        self.transport.drop_appends.store(true, Ordering::SeqCst);
        let writer = raft.clone();
        let in_flight = tokio::spawn(async move { write(&writer, IN_FLIGHT).await });
        let appended = committed.len() as u64;
        raft.wait(Some(PATIENCE))
            .log_index(Some(appended), "append the write in flight")
            .await
            .expect("the leader appends");

        let (hold, mut held) = mpsc::unbounded_channel();
        *self.transport.hold_votes.lock().unwrap() = Some(hold);
        raft.trigger().elect().await.expect("trigger election");
        let mut replies = Vec::new();
        for _ in 1..VOTERS.len() {
            let reply = tokio::time::timeout(PATIENCE, held.recv()).await;
            replies.push(reply.expect("a voter replies").expect("transport is up"));
        }
        *self.transport.hold_votes.lock().unwrap() = None;
        let held_at = tokio::time::Instant::now();
        for reply in &replies {
            assert_eq!(reply.granted, granted, "the voter's decision");
        }

        assert_forwarded(write(raft, DURING), "a write during the election").await;
        assert_forwarded(remove_learner(raft), "a removal during the election").await;
        assert!(!in_flight.is_finished(), "acknowledged without a quorum");
        let state = raft.metrics().borrow().state;
        assert_eq!(state, ServerState::Candidate, "the election is pending");
        assert_eq!(
            self.log(0).await.len() as u64,
            appended + 1,
            "a campaigning node appends nothing"
        );
        self.transport.drop_appends.store(false, Ordering::SeqCst);
        Campaign {
            committed,
            in_flight,
            replies,
            held_at,
        }
    }

    /// Retries the refused requests on `leader` and checks the logs of all
    /// voters: `committed`, then exactly one entry for each request and one for
    /// the new term.
    async fn finish(mut self, leader: usize, committed: Vec<Entry<RaftConfig>>) {
        self.write(leader, DURING).await;
        let removed = remove_learner(&self.rafts[leader])
            .await
            .expect("the retried removal commits");
        self.converge(leader).await;

        let log = self.log(leader).await;
        let json = |log: &[Entry<RaftConfig>]| -> Vec<String> {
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
        // The write in flight, the new term's first entry, the write that was
        // refused, and the removal.
        assert_eq!(log.len(), committed.len() + 4, "{lines:#?}");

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

#[tokio::test]
async fn a_leader_that_is_granted_its_votes_late_leads_again() {
    let mut group = Group::boot().await;
    let campaign = group.campaign(true).await;

    drop(campaign.replies);
    group.leads(0).await;
    assert_eq!(
        group.rafts[0].metrics().borrow().current_term,
        group.term + 1,
        "the held votes elected it"
    );
    tokio::time::resume();
    group.rafts[0].runtime_config().heartbeat(true);

    let log_id = campaign.in_flight.await.expect("join").expect("commits");
    group.acknowledged.insert(IN_FLIGHT, log_id);
    group.finish(0, campaign.committed).await;
}

#[tokio::test]
async fn a_leader_that_is_refused_its_votes_campaigns_until_it_leads_again() {
    let mut group = Group::boot().await;
    let campaign = group.campaign(false).await;

    drop(campaign.replies);
    settle().await;
    let raft = &group.rafts[0];
    let m = raft.metrics().borrow().clone();
    assert_eq!(
        (m.state, m.current_term, m.current_leader),
        (ServerState::Candidate, group.term + 1, None),
        "the refused votes elect nobody"
    );
    assert_forwarded(write(raft, DURING), "a write after the refusal").await;

    // Its election timer alone gets it elected, once the lease is over.
    raft.runtime_config().heartbeat(true);
    raft.runtime_config().elect(true);
    group.leads(0).await;
    tokio::time::resume();
    assert!(
        group.rafts[0].metrics().borrow().current_term > group.term + 1,
        "elected by a later campaign"
    );

    let log_id = campaign.in_flight.await.expect("join").expect("commits");
    group.acknowledged.insert(IN_FLIGHT, log_id);
    group.finish(0, campaign.committed).await;
}

/// The votes for node 0 arrive after node 1 was elected in a later term.
#[tokio::test]
async fn a_leader_that_loses_its_new_campaign_follows_the_winner() {
    let mut group = Group::boot().await;
    let campaign = group.campaign(true).await;

    let winner = &group.rafts[1];
    winner.trigger().elect().await.expect("trigger election");
    group.leads(1).await;
    assert_eq!(
        tokio::time::Instant::now(),
        campaign.held_at,
        "the held votes did not time out"
    );
    drop(campaign.replies);
    settle().await;
    for raft in &group.rafts {
        let m = raft.metrics().borrow().clone();
        assert_eq!(
            (m.current_term, m.current_leader),
            (group.term + 2, Some(1)),
            "node {}: late votes change nothing",
            m.id
        );
    }
    tokio::time::resume();

    // The winner never had the write in flight, so its log replaces it.
    let lost = async { campaign.in_flight.await.expect("join") };
    assert_forwarded(lost, "the lost write").await;
    group.write(1, IN_FLIGHT).await;
    group.finish(1, campaign.committed).await;
}
