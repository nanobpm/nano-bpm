//! #4789: a small command can emit a huge set of events. Copying or freeing
//! them on an async worker holds up every Raft group of the process: with one
//! worker (one CPU), the followers then answer no AppendEntries within its
//! deadline and the leaders of all partitions lose their leadership.
//!
//! The work is counted in bytes allocated and freed by the async thread, not in
//! time, so a slow machine cannot fail the test. MSVC builds have no jemalloc
//! counters to read.

use std::sync::OnceLock;

use tikv_jemalloc_ctl::thread::{allocatedp, deallocatedp};

use super::*;
use crate::raft_net::{LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError};

/// Length of the element id that every event of the element repeats.
const ELEMENT_ID: usize = 1 << 20;

/// Bytes this thread has allocated and freed so far.
fn thread_bytes() -> (u64, u64) {
    let allocated = allocatedp::read().expect("jemalloc thread.allocatedp");
    let freed = deallocatedp::read().expect("jemalloc thread.deallocatedp");
    (allocated.get(), freed.get())
}

/// Loses every answer of `member` to an append that carries the oversized deploy
/// until the member has applied the deploy. A slow host does the same when the
/// append outlasts its deadline (#5037): the member is up to date, but the
/// leader does not know it and sends the deploy again.
struct LosesAnswers {
    cluster: LocalCluster,
    member: Arc<OnceLock<(NodeId, crate::oraft::Raft)>>,
}

impl RaftTransport for LosesAnswers {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        Box::pin(async move {
            let oversized = match &req {
                RaftRpcRequest::AppendEntries(append) => append
                    .entries
                    .iter()
                    .find(|e| batch::serialized_len(e) >= ELEMENT_ID as u64)
                    .map(|e| e.log_id),
                _ => None,
            };
            let lost = oversized.is_some_and(|deploy| {
                self.member.get().is_some_and(|(id, raft)| {
                    *id == target && raft.metrics().borrow_watched().last_applied < Some(deploy)
                })
            });
            let answer = self.cluster.send(target, partition, req).await;
            if lost {
                // Until openraft drops this future at the append's deadline.
                std::future::pending::<()>().await;
            }
            answer
        })
    }
}

/// The test runtime has one thread. It runs the Raft cores, the state machine
/// workers and the RPCs of all three members, as on a one-CPU host.
#[tokio::test(flavor = "current_thread")]
async fn oversized_events_are_neither_copied_nor_freed_on_the_async_worker() {
    let cluster = LocalCluster::default();
    let member = Arc::new(OnceLock::new());
    let transport = Arc::new(LosesAnswers {
        cluster: cluster.clone(),
        member: Arc::clone(&member),
    });
    let mut parts = Vec::new();
    for id in 0..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        // On a slow host the one thread can stall past an election timeout. A
        // new leader would fail the proposals and could send the deploy again.
        part.raft.runtime_config().elect(id == 0);
        parts.push(part);
    }
    let _ = member.set((2, parts[2].raft.clone()));
    let members = (0..3)
        .map(|id| (id, BasicNode::new(format!("local-{id}"))))
        .collect::<BTreeMap<_, _>>();
    parts[0].initialize(members).await.expect("form group");
    let leads = || parts[0].raft.metrics().borrow_watched().current_leader == Some(0);
    assert!(wait_until(20_000, leads).await, "member 0 leads");

    let end = "e".repeat(ELEMENT_ID);
    let process = ProcessBuilder::new("p")
        .start_event("s")
        .end_event(end.clone())
        .connect("s", end)
        .build()
        .expect("valid process");
    parts[0]
        .propose_result(Command::DeployProcess(process), 1_000)
        .await
        .expect("deploy");
    let all_applied = || {
        let last = parts[0].raft.metrics().borrow_watched().last_log_index;
        parts.iter().all(|p| {
            let applied = p.raft.metrics().borrow_watched().last_applied;
            applied.map(|l| l.index) == last
        })
    };
    assert!(wait_until(20_000, all_applied).await, "deploy applied");
    // The deploy repeats the element id too, and sending it again copies it. An
    // applied deploy may still be unacknowledged (#5037), so wait until the
    // leader knows that all have it.
    let all_acknowledged = || {
        let metrics = parts[0].raft.metrics().borrow_watched().clone();
        let sent = metrics.replication.unwrap_or_default();
        (0..3).all(|id| {
            let matched = sent.get(&id).copied().flatten();
            matched.map(|l| l.index) == metrics.last_log_index
        })
    };
    assert!(
        wait_until(20_000, all_acknowledged).await,
        "deploy acknowledged"
    );
    // Either way a proposer can take the events: with the item, or bare.
    for bare in [false, true] {
        let (allocated, freed) = thread_bytes();
        let create = Command::create_instance("p");
        let created = if bare {
            parts[0].propose(create, 2_000).await.expect("create")
        } else {
            let item = parts[0].propose_result(create, 2_000).await;
            item.expect("create").events
        };
        let emitted = batch::serialized_len(&*created);
        assert!(emitted >= 2 * ELEMENT_ID as u64, "the events are oversized");
        let events = Arc::downgrade(&created);
        drop(created);
        assert!(wait_until(20_000, all_applied).await, "create applied");
        let gone = || events.strong_count() == 0;
        assert!(wait_until(20_000, gone).await, "the events are freed");
        let (allocated_after, freed_after) = thread_bytes();
        let (allocated, freed) = (allocated_after - allocated, freed_after - freed);
        // Half of one member's copy. Heartbeats and polling also allocate, about
        // 40 KB per second, so a tighter limit would bound the elapsed time.
        let limit = emitted / 2;
        assert!(
            allocated < limit,
            "bare {bare}: copied {allocated} of {emitted} bytes"
        );
        assert!(
            freed < limit,
            "bare {bare}: freed {freed} bytes of {emitted}-byte events"
        );
    }
}
