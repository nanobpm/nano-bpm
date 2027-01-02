//! #4156: a former leader that restarts must follow the leader the others
//! elected meanwhile. openraft 0.10 has it campaign in a higher term at once,
//! without a pre-vote. The others refuse it, but their leader steps down when it
//! meets the higher vote on its replication stream, and the partition has no
//! leader until the next election.

use super::*;
use crate::raft_net::{
    BoxFuture, LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError, sender_of,
};

const MEMBERS: u64 = 3;
/// The highest id: its vote is above another member's vote of the same term.
const FORMER: NodeId = 2;

/// Delivers RPCs in-process and counts the votes that [`FORMER`] asks for.
#[derive(Clone, Default)]
struct CountVotes {
    inner: LocalCluster,
    votes_asked: Arc<AtomicU64>,
    /// The others run a release without pre-vote.
    old_peers: Arc<AtomicBool>,
}

impl RaftTransport for CountVotes {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        if sender_of(&req) == Some(FORMER) && matches!(req, RaftRpcRequest::Vote(_)) {
            self.votes_asked.fetch_add(1, Ordering::SeqCst);
        }
        if matches!(req, RaftRpcRequest::PreVote(_)) && self.old_peers.load(Ordering::SeqCst) {
            return Box::pin(async { Err(TransportError("cannot decode a pre-vote".into())) });
        }
        self.inner.send(target, partition, req)
    }

    fn peer_lacks<'a>(&'a self, _target: NodeId, _feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async { self.old_peers.load(Ordering::SeqCst) })
    }
}

async fn boot(dir: &Path, id: NodeId, transport: &CountVotes) -> (RaftPartition, DeepthiHandle) {
    let dir = dir.join(id.to_string());
    std::fs::create_dir_all(&dir).expect("a directory");
    let engine = durable_engine(&dir.join("journal"));
    let part = RaftPartition::bootstrap_member(
        id,
        0,
        engine.clone(),
        Arc::new(transport.clone()),
        Some(dir.join("raft")),
    )
    .await
    .expect("boot member");
    transport.inner.register(0, id, part.raft.clone());
    (part, engine)
}

fn leader_of(part: &RaftPartition) -> Option<NodeId> {
    part.raft.metrics().borrow_watched().current_leader
}

type Members = Vec<(RaftPartition, DeepthiHandle)>;

/// Three members led by [`FORMER`], the last of them.
async fn led_by_former(dir: &Path, transport: &CountVotes) -> Members {
    let mut members = Vec::new();
    for id in 0..MEMBERS {
        members.push(boot(dir, id, transport).await);
    }
    let nodes = (0..MEMBERS).map(|id| (id, BasicNode::new(format!("local-{id}"))));
    let former = usize::try_from(FORMER).expect("an index");
    members[former]
        .0
        .initialize(nodes.collect())
        .await
        .expect("form group");
    let leads = || members.iter().all(|(p, _)| leader_of(p) == Some(FORMER));
    assert!(wait_until(20_000, leads).await, "the first leader");

    members
}

/// Kills [`FORMER`], the last member.
async fn kill_former(members: &mut Members, transport: &CountVotes) {
    let (part, engine) = members.pop().expect("the former leader");
    transport.inner.unregister(0, FORMER);
    part.crash().await.expect("crash");
    drop(part);
    shutdown_engine(engine).await;
}

async fn stop(members: Members, dir: &Path) {
    for (part, engine) in members {
        part.crash().await.expect("crash");
        drop(part);
        shutdown_engine(engine).await;
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_former_leader_follows_the_new_leader() {
    let dir = unique_log_dir("4156-restarted-leader");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    kill_former(&mut members, &transport).await;
    let former = members.len();
    let replaced = || {
        let leader = leader_of(&members[0].0);
        leader.is_some_and(|l| l != FORMER) && leader_of(&members[1].0) == leader
    };
    assert!(wait_until(20_000, replaced).await, "a new leader");

    transport.votes_asked.store(0, Ordering::SeqCst);
    members.push(boot(&dir, FORMER, &transport).await);
    let follows = || {
        let leader = leader_of(&members[former].0);
        leader.is_some_and(|l| l != FORMER) && leader_of(&members[0].0) == leader
    };
    assert!(wait_until(20_000, follows).await, "it follows");
    assert_eq!(
        transport.votes_asked.load(Ordering::SeqCst),
        0,
        "the restarted member campaigned against a working leader"
    );

    stop(members, &dir).await;
}

/// Restarts [`FORMER`] while nobody has an election timer, so that only the
/// member's own question to the voters can make it lead. Answers how long it
/// took to ask for its first vote.
async fn restart_without_timers(
    members: &mut Members,
    dir: &Path,
    transport: &CountVotes,
) -> std::time::Duration {
    for (part, _) in members.iter() {
        part.raft.runtime_config().elect(false);
    }
    kill_former(members, transport).await;
    transport.votes_asked.store(0, Ordering::SeqCst);
    let started = std::time::Instant::now();
    members.push(boot(dir, FORMER, transport).await);
    let former = &members.last().expect("the former leader").0;
    former.raft.runtime_config().elect(false);
    let asked = || transport.votes_asked.load(Ordering::SeqCst) > 0;
    assert!(wait_until(20_000, asked).await, "it never campaigned");
    let waited = started.elapsed();
    let leads = || members.iter().all(|(p, _)| leader_of(p) == Some(FORMER));
    assert!(wait_until(20_000, leads).await, "it leads again");
    waited
}

/// #5282: nobody replaced it, so it does not wait for an election timer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_leader_without_a_successor_leads_again_without_a_timer() {
    let dir = unique_log_dir("5282-resumed-leader");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    restart_without_timers(&mut members, &dir, &transport).await;
    stop(members, &dir).await;
}

/// #5282: members on openraft 0.9 cannot be asked and refuse every vote within
/// the old leader's lease. It campaigns when that lease has ended, before any
/// of them may.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_leader_among_old_members_campaigns_when_its_lease_ended() {
    let dir = unique_log_dir("5282-old-peers");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    transport.old_peers.store(true, Ordering::SeqCst);
    let waited = restart_without_timers(&mut members, &dir, &transport).await;
    let lease = members[0].0.raft.config().election_timeout_max;
    assert!(
        waited >= std::time::Duration::from_millis(lease),
        "asked for a vote that they refuse, after {waited:?}"
    );
    stop(members, &dir).await;
}
