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
        self.inner.send(target, partition, req)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_former_leader_follows_the_new_leader() {
    let dir = unique_log_dir("4156-restarted-leader");
    let transport = CountVotes::default();
    let mut members = Vec::new();
    for id in 0..MEMBERS {
        members.push(boot(&dir, id, &transport).await);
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

    let (part, engine) = members.remove(former);
    transport.inner.unregister(0, FORMER);
    part.crash().await.expect("crash");
    drop(part);
    shutdown_engine(engine).await;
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

    for (part, engine) in members {
        part.crash().await.expect("crash");
        drop(part);
        shutdown_engine(engine).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
