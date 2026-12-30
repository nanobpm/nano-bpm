//! #4789: a small command can emit a huge set of events. Copying or freeing
//! them on an async worker holds up every Raft group of the process: with one
//! worker (one CPU), the followers then answer no AppendEntries within its
//! deadline and the leaders of all partitions lose their leadership.
//!
//! The work is counted in bytes allocated and freed by the async thread, not in
//! time, so a slow machine cannot fail the test. MSVC builds have no jemalloc
//! counters to read.

use tikv_jemalloc_ctl::thread::{allocatedp, deallocatedp};

use super::*;
use crate::raft_net::LocalCluster;

/// Length of the element id that every event of the element repeats.
const ELEMENT_ID: usize = 1 << 20;

/// Bytes this thread has allocated and freed so far.
fn thread_bytes() -> (u64, u64) {
    let allocated = allocatedp::read().expect("jemalloc thread.allocatedp");
    let freed = deallocatedp::read().expect("jemalloc thread.deallocatedp");
    (allocated.get(), freed.get())
}

/// The test runtime has one thread. It runs the Raft cores, the state machine
/// workers and the RPCs of all three members, as on a one-CPU host.
#[tokio::test(flavor = "current_thread")]
async fn oversized_events_are_neither_copied_nor_freed_on_the_async_worker() {
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let mut parts = Vec::new();
    for id in 0..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        parts.push(part);
    }
    let members = (0..3)
        .map(|id| (id, BasicNode::new(format!("local-{id}"))))
        .collect::<BTreeMap<_, _>>();
    parts[0].initialize(members).await.expect("form group");
    let leads = || parts[0].raft.metrics().borrow().current_leader == Some(0);
    assert!(wait_until(5_000, leads).await, "member 0 leads");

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
        let last = parts[0].raft.metrics().borrow().last_log_index;
        parts.iter().all(|p| {
            let applied = p.raft.metrics().borrow().last_applied;
            applied.map(|l| l.index) == last
        })
    };
    assert!(wait_until(20_000, all_applied).await, "deploy applied");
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
        let limit = ELEMENT_ID as u64;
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
