//! #2404: durable redelivery of a keyed cross-partition start dispatch on a
//! REAL RF=3 Raft cluster, and its rolling-upgrade boundary.
//!
//! A message start on partition 0 dispatches its instance to another
//! partition with a keyed `StartInstanceDispatched`. Under the replicated
//! `start-dispatch-ack-v1` latch the sender keeps that dispatch pending until
//! the target's `StartInstanceDispatchDelivered` receipt comes back. These
//! tests drive:
//!
//! - **failover between persist and ack**: the target partition's leader
//!   commits the start (instance + receipt) and is then killed before the
//!   receipt reaches the sender. The sender re-delivers from its replicated
//!   state to the NEW leader, which deduplicates it (no second instance) and
//!   re-acknowledges; the killed node rejoins and catches up identically;
//! - **mixed-version cluster**: while one member does not advertise
//!   `start-dispatch-ack-v1`, no replica records the latch and every replica
//!   journals the previous release's events (no receipts, nothing pinned), so
//!   an old binary can apply every entry — a rolling upgrade, no quiesce.
//!
//! Each asserts no start is lost and none is duplicated: every publication
//! starts exactly one instance, on every replica.

use super::rf3_harness::{
    applied_barrier, await_agreed_leaders, cut, leader_view, node_id, rejoin, shutdown,
};
use super::*;

const MSG: &str = "start-dispatch-probe";
const PROCESS: &str = "start-dispatch-starter";
/// Bound on publications searched for a dispatch to the chosen partition.
const MAX_PUBLISHES: usize = 64;
/// Bound on re-drive passes (each waits a little) until a condition holds.
const REDRIVE_ROUNDS: usize = 300;

/// `ms(message start MSG) -> work -> end`: each start parks at its job, so
/// it stays observable (a completed instance may be evicted).
fn starter_process() -> ProcessDefinition {
    ProcessBuilder::new(PROCESS)
        .message_start_event("ms", MSG)
        .service_task("work", "start-dispatch-work")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process")
}

async fn boot(
    legacy_node2: bool,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        // A legacy member answers no capability, so lenient completion must
        // not wait on the gate (as `idle_tick_activates_capability_latches…`).
        legacy_node2.then_some(ActivationPolicy::Always),
        None,
        vec![starter_process()],
        None,
        if legacy_node2 {
            Node2Binary::Featureless
        } else {
            Node2Binary::Current
        },
    )
    .await;
    await_agreed_leaders(&[&n0, &n1, &n2]).await;
    applied_barrier(&[&n0, &n1, &n2]).await;
    for p in 0..3u64 {
        assert_eq!(leader_view(&n0, p), Some(p), "node {p} leads partition {p}");
    }
    (n0, n1, n2, handles)
}

/// Publishes on partition 0 (through its leader, node 0) WITHOUT routing the
/// follow-ups — the dispatches stay in partition 0's replicated state, as a
/// sender crash leaves them — until one dispatches a keyed start to
/// `target`. Returns that dispatch and how many publications ran (each one
/// starts exactly one instance somewhere, eventually).
async fn publish_until_dispatch_to(n0: &ServerImpl, target: u64) -> (Event, usize) {
    for i in 0..MAX_PUBLISHES {
        let RoutedApply::Applied(events) = n0
            .apply_routed_command(
                0,
                Command::CorrelateMessage {
                    synchronous_correlation: false,
                    message_name: MSG.into(),
                    correlation_key: format!("k-2404-{i}"),
                    variables: Default::default(),
                    business_id: None,
                    message_key: None,
                    time_to_live: Some(0),
                    message_id: None,
                    deadline: None,
                },
                None,
            )
            .await
        else {
            panic!("the publication applies on partition 0's leader");
        };
        if let Some(dispatch) = events
            .iter()
            .find(|e| {
                matches!(e, Event::StartInstanceDispatched { delivery_key, target_partition, .. }
                if *delivery_key != 0 && *target_partition == target)
            })
            .cloned()
        {
            return (dispatch, i + 1);
        }
    }
    panic!("no publication dispatched a keyed start to partition {target}");
}

/// Starter instances across every partition replica `node` hosts.
async fn starts_on(node: &ServerImpl) -> usize {
    let mut starts = 0;
    for p in 0..3u64 {
        if let Some(h) = node.engine_handle_for(p) {
            starts += h
                .with(|j| {
                    j.state()
                        .instances
                        .values()
                        .filter(|i| i.process_id == PROCESS)
                        .count()
                })
                .await;
        }
    }
    starts
}

/// Whether `node`'s replica of partition 0 still holds a pending dispatch.
async fn sender_pending(node: &ServerImpl) -> usize {
    node.engine_handle_for(0)
        .expect("replica of partition 0")
        .with(|j| j.engine().pending_start_dispatches().len())
        .await
}

/// Re-drives every alive node until each one shows `published` starts and
/// partition 0 holds no pending dispatch.
async fn redrive_until_delivered(alive: &[&ServerImpl], published: usize) {
    let mut last = Vec::new();
    for _ in 0..REDRIVE_ROUNDS {
        for n in alive {
            n.redrive_stalled_buffered_deliveries().await;
        }
        last.clear();
        for n in alive {
            last.push((node_id(n), starts_on(n).await, sender_pending(n).await));
        }
        if last.iter().all(|&(_, s, pend)| s == published && pend == 0) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("(node, starts, pending) = {last:?}, want {published} starts, none pending");
}

/// The target partition's leader commits a keyed start (instance and
/// receipt) and is killed before the receipt reaches the sender. The
/// sender's replicated pending dispatch is re-delivered to the new leader,
/// which deduplicates it: no lost start, no duplicate instance — on every
/// replica, the killed one included after it rejoins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_target_leader_killed_between_persist_and_ack_starts_exactly_once() {
    let (n0, n1, n2, handles) = boot(false).await;
    let nodes = [&n0, &n1, &n2];
    // Every member advertises the capability, so partition 0's leader stamps
    // its entries and the publication runs the acknowledgement protocol.
    let gate = n0.raft_registry().get(0).expect("partition 0");
    let mut open = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        open = gate
            .capability_gate_open(nano_falcon_protocol::cluster_join::FEATURE_START_DISPATCH_ACK)
            .await;
        if open {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(open, "every member advertises start-dispatch-ack-v1");

    let (dispatch, published) = publish_until_dispatch_to(&n0, 1).await;
    assert!(
        matches!(
            dispatch,
            Event::StartInstanceDispatched {
                ack_protocol: true,
                ..
            }
        ),
        "the latched sender runs the acknowledgement protocol: {dispatch:?}"
    );
    assert!(sender_pending(&n0).await >= 1, "the dispatch is pending");

    // Persist: partition 1's leader (node 1) commits the start and its
    // receipt (with node 2, a quorum). Its link to the sender's leader
    // (node 0) is already down, so the receipt cannot reach the sender…
    n0.peers.fail_node(1).await;
    n1.peers.fail_node(0).await;
    let (target, command) = ServerImpl::route_event(&dispatch, 3).expect("a start dispatch routes");
    assert_eq!(target, 1);
    let RoutedApply::Applied(events) = n1.apply_routed_command(1, command, None).await else {
        panic!("partition 1's leader applies the start");
    };
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
        "the start mints its instance: {events:?}"
    );
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::RoutedDeliveryRecorded {
                awaiting_ack: true,
                ..
            }
        )),
        "the start pins its receipt (the durable acknowledgement owed): {events:?}"
    );
    // …and the leader is killed before the link returns.
    cut(nodes, 1).await;
    await_agreed_leaders(&[&n0, &n2]).await;
    assert_ne!(leader_view(&n2, 1), Some(1), "partition 1 re-elected");
    assert!(
        sender_pending(&n0).await >= 1,
        "the sender still holds the unacknowledged dispatch"
    );

    // Redelivery to the new leader: deduplicated, re-acknowledged.
    redrive_until_delivered(&[&n0, &n2], published).await;

    // The killed node rejoins and catches up: one start per publication on
    // every replica, nothing pending, no divergence.
    rejoin(nodes, 1).await;
    await_agreed_leaders(&nodes).await;
    redrive_until_delivered(&nodes, published).await;
    applied_barrier(&nodes).await;
    assert_no_divergence(&nodes, 3);
    for n in nodes {
        assert_eq!(starts_on(n).await, published, "node {}", node_id(n));
    }

    shutdown(nodes, handles).await;
}

/// Rolling upgrade: while node 2 does not advertise `start-dispatch-ack-v1`,
/// no replica records the latch and the publication and its start journal
/// only the previous release's events — no receipt, no pinned dedup entry,
/// nothing held pending — on every upgraded replica. (The harness's legacy
/// member advertises no capability at all, so it is not asserted on: the
/// leaders withhold every capability-gated entry from it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_mixed_version_cluster_keeps_the_previous_start_dispatch_format() {
    let (n0, n1, n2, handles) = boot(true).await;
    let nodes = [&n0, &n1, &n2];

    let (dispatch, published) = publish_until_dispatch_to(&n0, 1).await;
    assert!(
        matches!(
            dispatch,
            Event::StartInstanceDispatched {
                ack_protocol: false,
                ..
            }
        ),
        "below the boundary the dispatch is the previous release's: {dispatch:?}"
    );
    assert_eq!(sender_pending(&n0).await, 0, "nothing held pending");
    let (_, command) = ServerImpl::route_event(&dispatch, 3).expect("a start dispatch routes");
    let RoutedApply::Applied(events) = n1.apply_routed_command(1, command, None).await else {
        panic!("partition 1's leader applies the start");
    };
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::StartInstanceDispatchDelivered { .. }
                | Event::RoutedDeliveryRecorded {
                    awaiting_ack: true,
                    ..
                }
        )),
        "no acknowledgement-protocol event below the boundary: {events:?}"
    );

    let upgraded = [&n0, &n1];
    // The unrouted rest is still delivered (the previous release's routing
    // path): every publication starts exactly once, and no upgraded replica
    // ever recorded the latch.
    redrive_until_delivered(&upgraded, published).await;
    // Node 2 leads partition 2 and sees only upgraded peers, so only the
    // groups led by nodes 0 and 1 have a closed gate (as in
    // `idle_tick_activates_capability_latches_once_the_gate_opens`).
    for n in upgraded {
        for p in 0..2u64 {
            let latched = n
                .engine_handle_for(p)
                .expect("replica")
                .with(|j| j.engine().state().start_dispatch_ack_latched)
                .await;
            assert!(!latched, "node {} p{p} recorded the latch", node_id(n));
        }
    }
    assert_no_divergence(&upgraded, 3);

    shutdown(nodes, handles).await;
}
