//! #2183: cluster-wide signal broadcast (#2168) on a REAL RF=3 Raft cluster.
//!
//! The detached, observation-bounded `BroadcastSignal` proposal and the
//! routing-completion barrier were first tested only on non-Raft RF1. These
//! tests drive the same `POST /v2/signals/broadcast` path on three in-process
//! nodes that replicate every partition through Raft, under quorum loss (one
//! and two nodes down), a leader change while the fan-out runs, and a node
//! rejoining. Each asserts that:
//!
//! - every subscribed instance is signalled **exactly once** per delivered
//!   broadcast (a non-interrupting signal boundary stays subscribed, so a
//!   duplicate apply would visibly spawn a second token),
//! - nothing stays blocked behind the routing barrier: the signal's routed
//!   follow-up (a message catch subscribed on ANOTHER partition) lands once per
//!   delivery, on every replica, and the broadcast answers in bounded time,
//! - every replica of every partition ends identical.
//!
//! Nodes go "down" by a symmetric network cut (`PeerSet::fail_node` on both
//! sides — Raft RPCs ride the same peer links), so a node can also rejoin and
//! catch up from the replicated log.

use super::*;

const SIGNAL: &str = "go";
/// Job type spawned once per signal delivery (counted on the instance's
/// partition).
const NOTED_JOB: &str = "sig-noted";
/// Message the per-delivery routed follow-up waits on (subscribed on another
/// partition).
const AFTER_MSG: &str = "after-signal";
/// Generous bound for one broadcast's reply: local observation and the
/// routing barrier are each bounded by `ROUTE_ATTEMPT_OBSERVE`; the fan-out
/// retries a bounded number of rounds. Anything near this means a stall.
const REPLY_BOUND: std::time::Duration = std::time::Duration::from_secs(30);

/// `start -> hold(service)` with a NON-interrupting `go` signal boundary on
/// `hold`. Each delivery forks: one branch parks on a `sig-noted` job (local
/// count of deliveries), the other on a message catch whose subscription is
/// routed to another partition (the follow-up the routing barrier awaits).
fn probe_process() -> ProcessDefinition {
    ProcessBuilder::new("sig-probe")
        .start_event("start")
        .service_task("hold", "sig-hold")
        .non_interrupting_signal_boundary_event("b", "hold", SIGNAL)
        .parallel_gateway("fork")
        .service_task("noted", NOTED_JOB)
        .message_intermediate_catch_event("after", AFTER_MSG, "k")
        .end_event("done")
        .end_event("noted-end")
        .end_event("after-end")
        .connect("start", "hold")
        .connect("hold", "done")
        .connect("b", "fork")
        .connect("fork", "noted")
        .connect("fork", "after")
        .connect("noted", "noted-end")
        .connect("after", "after-end")
        .build()
        .expect("valid signal probe process")
}

/// One probe instance: where it lives and where its routed follow-up lands.
#[derive(Clone, Copy, Debug)]
struct Probe {
    instance: Key,
    partition: u64,
    sub_partition: u64,
}

fn node_id(node: &ServerImpl) -> u32 {
    node.engine.topology().node_id
}

fn leader_view(node: &ServerImpl, p: u64) -> Option<u64> {
    node.raft_registry()
        .get(p)
        .and_then(|part| part.raft.metrics().borrow().current_leader)
}

/// Symmetric network cut of `x` from every other node (Raft included).
async fn cut(nodes: [&ServerImpl; 3], x: usize) {
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.fail_node(x as u32).await;
            nodes[x].peers.fail_node(i as u32).await;
        }
    }
}

/// Heals [`cut`]: `x` rejoins the cluster.
async fn rejoin(nodes: [&ServerImpl; 3], x: usize) {
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.heal_node(x as u32).await;
            nodes[x].peers.heal_node(i as u32).await;
        }
    }
}

/// Waits until every partition has a leader among `alive`, which leads in
/// its own view and on which every node of `alive` agrees.
async fn await_agreed_leaders(alive: &[&ServerImpl]) {
    let ids: Vec<u64> = alive.iter().map(|n| node_id(n) as u64).collect();
    let agreed = |p: u64| {
        let Some(l) = leader_view(alive[0], p) else {
            return false;
        };
        ids.contains(&l) && alive.iter().all(|n| leader_view(n, p) == Some(l))
    };
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if (0..3).all(agreed) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let views: Vec<Vec<Option<u64>>> = alive
        .iter()
        .map(|n| (0..3).map(|p| leader_view(n, p)).collect())
        .collect();
    panic!("no agreed leaders among nodes {ids:?}: {views:?}");
}

/// Waits until every node of `alive` applied each partition's log up to its
/// leader's last index.
async fn applied_barrier(alive: &[&ServerImpl]) {
    for p in 0..3u64 {
        let leader = leader_view(alive[0], p).expect("partition has a leader");
        let leader_node = alive
            .iter()
            .find(|n| node_id(n) as u64 == leader)
            .expect("leader is alive");
        let idx = leader_node
            .raft_registry()
            .get(p)
            .expect("leader hosts the partition")
            .raft
            .metrics()
            .borrow()
            .last_log_index;
        for n in alive {
            n.raft_registry()
                .get(p)
                .expect("replica hosts the partition")
                .raft
                .wait(Some(std::time::Duration::from_secs(30)))
                .applied_index_at_least(idx, "replica applies the leader's log")
                .await
                .unwrap_or_else(|e| panic!("node {} p{p} up to {idx:?}: {e}", node_id(n)));
        }
    }
}

/// Creates one probe instance on every partition (through its owner/leader's
/// Raft group), each routing its follow-up to the NEXT partition.
async fn seed_probes(nodes: [&ServerImpl; 3]) -> Vec<Probe> {
    let mut probes = Vec::new();
    for p in 0..3u64 {
        let sub_partition = (p + 1) % 3;
        let k = (0..)
            .map(|i| format!("sig-{p}-{i}"))
            .find(|k| nanobpmn_engine_core::subscription_partition(k, 3) == sub_partition)
            .expect("a key for the wanted partition");
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("k".to_string(), Value::Str(k));
        let item = nodes[p as usize]
            .raft_registry()
            .get(p)
            .expect("owner hosts its partition")
            .propose_result(
                Command::create_instance_full("sig-probe", vars, Vec::new(), None),
                now_millis(),
            )
            .await
            .expect("create commits via quorum");
        assert!(item.error.is_none(), "create rejected: {:?}", item.error);
        let instance = item
            .events
            .iter()
            .find_map(Event::instance_key)
            .expect("create produced an instance key");
        assert_eq!(partition_of(instance), p);
        probes.push(Probe {
            instance,
            partition: p,
            sub_partition,
        });
    }
    probes
}

/// Per-probe `(local deliveries, routed follow-ups)` as `node` sees them:
/// `sig-noted` jobs on the instance's partition, open `after-signal`
/// subscriptions on the routed partition.
async fn deliveries(node: &ServerImpl, probes: &[Probe]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for probe in probes {
        let inst = probe.instance;
        let local = node
            .engine_handle_for(probe.partition)
            .expect("replica of the instance partition")
            .with(move |j| {
                j.state()
                    .jobs
                    .values()
                    .filter(|job| job.instance_key == inst && job.job_type == NOTED_JOB)
                    .count()
            })
            .await;
        let routed = node
            .engine_handle_for(probe.sub_partition)
            .expect("replica of the routed partition")
            .with(move |j| {
                j.state()
                    .message_subscriptions
                    .values()
                    .filter(|s| {
                        s.instance_key == inst
                            && s.message_name == AFTER_MSG
                            && s.state == nanobpmn_engine_core::MessageSubscriptionState::Open
                    })
                    .count()
            })
            .await;
        out.push((local, routed));
    }
    out
}

/// Polls until every node of `alive` reports `want` deliveries per probe
/// (local AND routed), then returns; panics with every view otherwise.
async fn await_deliveries(alive: &[&ServerImpl], probes: &[Probe], want: &[usize]) {
    let expected: Vec<(usize, usize)> = want.iter().map(|w| (*w, *w)).collect();
    let mut views = Vec::new();
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        views.clear();
        for n in alive {
            views.push(deliveries(n, probes).await);
        }
        if views.iter().all(|v| *v == expected) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("deliveries per node {views:?}, want {expected:?} on every node (probes {probes:?})");
}

/// A replica's replicated state for the surfaces a broadcast touches.
#[derive(Debug, PartialEq, Eq)]
struct SignalReplicaView {
    instances: Vec<(Key, String)>,
    jobs: Vec<(Key, Key, String, String)>,
    signal_subs: Vec<(Key, Key, String)>,
    message_subs: Vec<(Key, Key, String, String)>,
}

async fn signal_replica_view(node: &ServerImpl, p: u64) -> SignalReplicaView {
    node.engine_handle_for(p)
        .expect("replica engine exists")
        .with(|j| {
            let state = j.state();
            SignalReplicaView {
                instances: state
                    .instances
                    .values()
                    .map(|i| (i.key, format!("{:?}", i.state)))
                    .collect(),
                jobs: state
                    .jobs
                    .values()
                    .map(|job| {
                        (
                            job.key,
                            job.instance_key,
                            job.job_type.clone(),
                            format!("{:?}", job.state),
                        )
                    })
                    .collect(),
                signal_subs: j
                    .engine()
                    .signal_subscriptions()
                    .iter()
                    .map(|s| (s.key, s.instance_key, format!("{:?}", s.state)))
                    .collect(),
                message_subs: state
                    .message_subscriptions
                    .values()
                    .map(|s| {
                        (
                            s.key,
                            s.instance_key,
                            s.message_name.clone(),
                            format!("{:?}", s.state),
                        )
                    })
                    .collect(),
            }
        })
        .await
}

/// Every replica of every partition ends identical (after an applied-index
/// barrier, never a sleep), and no replica fail-stopped on a divergence.
async fn assert_replicas_identical(nodes: [&ServerImpl; 3]) {
    applied_barrier(&nodes).await;
    assert_no_divergence(&nodes, 3);
    for p in 0..3u64 {
        let first = signal_replica_view(nodes[0], p).await;
        assert!(!first.instances.is_empty(), "p{p} holds the probe instance");
        for n in &nodes[1..] {
            assert_eq!(
                signal_replica_view(n, p).await,
                first,
                "node {} p{p} diverges from node 0",
                node_id(n)
            );
        }
    }
}

/// `POST /v2/signals/broadcast` through `node`, bounded by [`REPLY_BOUND`].
async fn broadcast(node: &ServerImpl) -> apis::signal::BroadcastSignalResponse {
    let started = std::time::Instant::now();
    let resp = tokio::time::timeout(
        REPLY_BOUND,
        node.broadcast_signal_impl(&models::SignalBroadcastRequest {
            signal_name: SIGNAL.into(),
            variables: None,
            tenant_id: None,
        }),
    )
    .await
    .unwrap_or_else(|_| panic!("broadcast stalled past {REPLY_BOUND:?}"))
    .expect("broadcast returns");
    assert!(started.elapsed() < REPLY_BOUND);
    resp
}

/// The routing barrier (#2168): once a broadcast answered 200, every
/// partition's routed follow-up is ALREADY open on the leader of the partition
/// it was routed to. Checked once, without polling, so a 200 returned before
/// routing finished fails here instead of being masked by an eventual poll.
/// Only valid when every routed-to partition had an agreed leader before the
/// broadcast (the barrier is bounded, see the leader-change test).
async fn assert_routed_at_reply(alive: &[&ServerImpl], probes: &[Probe], want: &[usize]) {
    for (i, probe) in probes.iter().enumerate() {
        let leader =
            leader_view(alive[0], probe.sub_partition).expect("routed partition has a leader");
        let node = alive
            .iter()
            .find(|n| node_id(n) as u64 == leader)
            .expect("routed partition's leader is alive");
        let routed = deliveries(node, std::slice::from_ref(probe)).await[0].1;
        assert_eq!(
            routed, want[i],
            "probe {probe:?}: routed follow-up not open on leader {leader} when the broadcast answered"
        );
    }
}

fn assert_broadcast_200(resp: &apis::signal::BroadcastSignalResponse) {
    assert!(
        matches!(
            resp,
            apis::signal::BroadcastSignalResponse::Status200_TheSignalWasBroadcast(_)
        ),
        "expected a delivered broadcast, got {resp:?}"
    );
}

async fn shutdown(nodes: [&ServerImpl; 3], handles: Vec<tokio::task::JoinHandle<()>>) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles {
        h.abort();
    }
}

async fn boot() -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
    Vec<Probe>,
) {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, vec![probe_process()]).await;
    let probes = seed_probes([&n0, &n1, &n2]).await;
    // Every replica applied the creates and agrees on each leader before a
    // scenario starts, so the zero baseline (and any leader assertion) is
    // checked against a settled cluster, not a lagging replica.
    await_agreed_leaders(&[&n0, &n1, &n2]).await;
    applied_barrier(&[&n0, &n1, &n2]).await;
    await_deliveries(&[&n0, &n1, &n2], &probes, &[0, 0, 0]).await;
    (n0, n1, n2, handles, probes)
}

/// One node down (quorum kept on every partition; the downed node led
/// partition 2, so it re-elects): the broadcast reaches every instance exactly
/// once on the survivors, the downed node catches up identically when it
/// rejoins, and a second broadcast after the rejoin delivers exactly once more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_signal_broadcast_with_one_node_down_then_rejoined() {
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];

    cut(nodes, 2).await;
    await_agreed_leaders(&[&n0, &n1]).await;

    assert_broadcast_200(&broadcast(&n0).await);
    assert_routed_at_reply(&[&n0, &n1], &probes, &[1, 1, 1]).await;
    await_deliveries(&[&n0, &n1], &probes, &[1, 1, 1]).await;

    rejoin(nodes, 2).await;
    await_agreed_leaders(&nodes).await;
    await_deliveries(&nodes, &probes, &[1, 1, 1]).await;
    assert_replicas_identical(nodes).await;

    // Nothing left blocked: a broadcast through the rejoined node delivers
    // exactly once more, everywhere.
    assert_broadcast_200(&broadcast(&n2).await);
    assert_routed_at_reply(&nodes, &probes, &[2, 2, 2]).await;
    await_deliveries(&nodes, &probes, &[2, 2, 2]).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// Two nodes down (the gateway node keeps leadership of partition 0 but has
/// no quorum anywhere): the bounded local observation answers in bounded
/// time without a 200, sends nothing it cannot key (partitions 1 and 2 stay
/// untouched), and partition 0's detached proposal is applied at most once —
/// identically on every replica — after both nodes rejoin. A broadcast after
/// recovery then delivers exactly once more to every instance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_signal_broadcast_under_quorum_loss_fails_closed_then_converges() {
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];

    cut(nodes, 1).await;
    cut(nodes, 2).await;

    let resp = broadcast(&n0).await;
    assert!(
        !matches!(
            resp,
            apis::signal::BroadcastSignalResponse::Status200_TheSignalWasBroadcast(_)
        ),
        "no partition can commit without quorum, so the broadcast is not confirmed: {resp:?}"
    );
    // Partitions led by unreachable nodes were never sent the unkeyed
    // broadcast, so nothing applied there.
    for n in [&n1, &n2] {
        let views = deliveries(n, &probes).await;
        assert_eq!(views[1], (0, 0), "node {} p1: {views:?}", node_id(n));
        assert_eq!(views[2], (0, 0), "node {} p2: {views:?}", node_id(n));
    }

    rejoin(nodes, 1).await;
    rejoin(nodes, 2).await;
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    // Partition 0's indeterminate proposal either committed once the quorum
    // returned or was truncated by a newer term: at most once, and its routed
    // follow-up must land too (never stranded behind the barrier).
    let p0 = deliveries(&n0, &probes).await[0].0;
    assert!(
        p0 <= 1,
        "partition 0 applied the broadcast at most once: {p0}"
    );
    await_deliveries(&nodes, &probes, &[p0, 0, 0]).await;
    assert_replicas_identical(nodes).await;

    assert_broadcast_200(&broadcast(&n0).await);
    assert_routed_at_reply(&nodes, &probes, &[p0 + 1, 1, 1]).await;
    await_deliveries(&nodes, &probes, &[p0 + 1, 1, 1]).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// Leader change while the broadcast is in flight: partition 1's leader
/// (node 1) is cut off immediately before the broadcast, with no wait for the
/// re-election, so the broadcast must ride out partition 1's election —
/// whether that wait lands in the fan-out's retry rounds or in partition 0's
/// routed follow-up (which targets partition 1) is scheduling-dependent; this
/// test pins the end-to-end contract (200, exactly once, nothing stranded),
/// not which retry loop absorbed the election. Node 1 rejoins identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_signal_broadcast_across_a_leader_change_during_fanout() {
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];
    assert_eq!(leader_view(&n0, 1), Some(1), "node 1 leads partition 1");

    cut(nodes, 1).await;
    // No wait for the re-election: the fan-out itself must ride it out.
    assert_broadcast_200(&broadcast(&n0).await);
    // No `assert_routed_at_reply` here: the routing barrier is bounded by
    // `ROUTE_ATTEMPT_OBSERVE`, and a follow-up routed into partition 1 can
    // still be waiting out its election when that bound expires (the detached
    // task finishes it after the reply), so only eventual routing holds.
    await_deliveries(&[&n0, &n2], &probes, &[1, 1, 1]).await;

    rejoin(nodes, 1).await;
    await_agreed_leaders(&nodes).await;
    await_deliveries(&nodes, &probes, &[1, 1, 1]).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}
