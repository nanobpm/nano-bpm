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

use super::rf3_harness::{
    applied_barrier, await_agreed_leaders, cut, leader_view, node_id, rejoin, shutdown,
};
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
/// time without a 200 and sends nothing it cannot key (partitions 1 and 2 stay
/// untouched). After both nodes rejoin, partition 0's detached proposal either
/// commits or is truncated by a newer term. Either way the broadcast then
/// finishes (#4575): every instance is signalled exactly once, identically on
/// every replica. A later broadcast delivers exactly once more.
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
    await_deliveries(&nodes, &probes, &[1, 1, 1]).await;
    assert_replicas_identical(nodes).await;

    assert_broadcast_200(&broadcast(&n0).await);
    assert_routed_at_reply(&nodes, &probes, &[2, 2, 2]).await;
    await_deliveries(&nodes, &probes, &[2, 2, 2]).await;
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

/// Holds `node`'s next local broadcast proposal back, as a slow quorum does,
/// until the returned sender fires. The receiver tells when it is held, and
/// whether it runs as a client command (subject to admission control).
fn hold_next_proposal(
    node: &ServerImpl,
) -> (
    tokio::sync::oneshot::Receiver<bool>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *node
        .broadcast_proposal_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some((reached_tx, release_rx));
    (reached_rx, release_tx)
}

/// #4575: partition 0's commit outlasts the observation bound on an otherwise
/// healthy cluster, before any signal key is known. The client is told the
/// outcome is unknown, and once partition 0 commits the broadcast must still
/// reach partitions 1 and 2, exactly once and under the same key. It used to
/// be dropped there, leaving their instances waiting forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_signal_broadcast_finishes_after_a_slow_first_partition() {
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];
    assert_eq!(leader_view(&n0, 0), Some(0), "node 0 leads partition 0");

    let (held, release) = hold_next_proposal(&n0);
    let resp = broadcast(&n0).await;
    held.await.expect("partition 0's proposal was held back");
    assert!(
        matches!(
            resp,
            apis::signal::BroadcastSignalResponse::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
        ),
        "no partition is known to have applied it: {resp:?}"
    );
    await_deliveries(&nodes, &probes, &[0, 0, 0]).await;

    release.send(()).expect("the proposal is still held back");
    await_deliveries(&nodes, &probes, &[1, 1, 1]).await;
    assert_replicas_identical(nodes).await;

    assert_broadcast_200(&broadcast(&n0).await);
    await_deliveries(&nodes, &probes, &[2, 2, 2]).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// #4575, through a peer: an ingress leading no partition sends the unkeyed
/// broadcast to partition 0's leader, whose commit is slow. The ingress stops
/// at the unknown outcome, so that leader must finish the broadcast.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_signal_broadcast_finishes_from_a_peer_with_a_slow_commit() {
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];
    assert_eq!(leader_view(&n0, 0), Some(0), "node 0 leads partition 0");

    let (held, release) = hold_next_proposal(&n0);
    let link = n1.peers.link(0).await.expect("node 1 reaches node 0");
    let reply = link
        .broadcast_signal(SIGNAL.into(), None, vec![0], None, None)
        .await
        .expect("node 0 answers");
    held.await.expect("partition 0's proposal was held back");
    assert_eq!(reply.status, 503, "{:?}", reply.body);

    release.send(()).expect("the proposal is still held back");
    await_deliveries(&nodes, &probes, &[1, 1, 1]).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// #4575: partition 0's leader is deposed with the broadcast's entry on no
/// other member, so the new leader's log replaces it and it never commits
/// anywhere. That is a definite "not applied": the broadcast must be sent
/// again, to the new leader, and reach every partition exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_signal_broadcast_finishes_after_its_first_entry_was_replaced() {
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];
    assert_eq!(leader_view(&n0, 0), Some(0), "node 0 leads partition 0");

    cut(nodes, 0).await;
    let resp = broadcast(&n0).await;
    assert!(
        matches!(
            resp,
            apis::signal::BroadcastSignalResponse::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
        ),
        "the entry has no quorum: {resp:?}"
    );
    // The new leader commits its own entry at the index the broadcast took on
    // node 0, which settles that the broadcast's entry is lost.
    await_agreed_leaders(&[&n1, &n2]).await;
    applied_barrier(&[&n1, &n2]).await;
    await_deliveries(&[&n1, &n2], &probes, &[0, 0, 0]).await;

    rejoin(nodes, 0).await;
    await_agreed_leaders(&nodes).await;
    await_deliveries(&nodes, &probes, &[1, 1, 1]).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// #4575: a peer continues a broadcast whose late proposal was refused by
/// admission control. Once another of its partitions applied the broadcast,
/// the retry is internal work a saturated lane cannot refuse again; until
/// then it is still the client's command, even with a key supplied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_peer_continuation_retries_internally_once_accepted() {
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];
    assert_eq!(leader_view(&n0, 0), Some(0), "node 0 leads partition 0");

    for (delivered, accepted) in [(1, true), (2, false)] {
        let (held, release) = hold_next_proposal(&n0);
        let (tx, rx) = tokio::sync::oneshot::channel();
        assert!(tx.send(Err(crate::raft::ProposeError::Overloaded)).is_ok());
        nano_server_storage::caller_scope::ingress(None, async {
            n0.continue_peer_signal_broadcast(
                SIGNAL.into(),
                None,
                None,
                Some(7),
                KeyedApply {
                    applied: if accepted { vec![1] } else { vec![] },
                    failed: vec![0],
                    late: vec![(0, LateApply(rx))],
                    ..Default::default()
                },
            );
        })
        .await;
        let client = tokio::time::timeout(REPLY_BOUND, held)
            .await
            .expect("partition 0 is retried")
            .expect("the retry reports its scope");
        assert_eq!(client, !accepted, "accepted: {accepted}");
        release.send(()).expect("the retry is held back");
        // Only partition 0 is this node's to finish.
        await_deliveries(&nodes, &probes, &[delivered, 0, 0]).await;
    }

    shutdown(nodes, handles).await;
}

/// #4797: a peer applies the first partition, but its reply is lost. The peer
/// is done and the ingress may not send an unkeyed broadcast on, so nobody
/// finishes it. The client is told the outcome is unknown, and the ingress
/// logs the signal and every partition that may lack it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_signal_broadcast_logs_what_a_lost_peer_reply_leaves_undelivered() {
    use tracing::instrument::WithSubscriber as _;
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];
    // The ingress leads nothing, so it learns no key of its own.
    super::rf3_transfer_leadership(nodes, 1, 2).await;
    assert_eq!(leader_view(&n1, 0), Some(0), "node 0 leads partition 0");

    let (held, release) = hold_next_proposal(&n0);
    let link = n1.peers.link(0).await.expect("node 1 reaches node 0");
    let log = crate::late_apply_tests::ErrorLog::default();
    let ingress = n1
        .broadcast_signal_cluster(SIGNAL.into(), None, None)
        .with_subscriber(log.dispatch());
    let lose_reply = async {
        held.await.expect("partition 0's proposal was held back");
        link.retire_app_lane().await;
        release.send(()).expect("the proposal is still held back");
    };
    let (outcome, ()) =
        tokio::time::timeout(REPLY_BOUND, async { tokio::join!(ingress, lose_reply) })
            .await
            .expect("the broadcast is answered");
    assert!(matches!(outcome.reply(), SignalBroadcastReply::Unknown));

    let logged = log.events();
    assert_eq!(logged.len(), 1, "{logged:?}");
    let signal = format!("signal_name={SIGNAL};");
    for part in [signal.as_str(), "unknown=[0];", "undelivered=[1, 2];"] {
        assert!(logged[0].contains(part), "{part} in {logged:?}");
    }
    await_deliveries(&nodes, &probes, &[1, 0, 0]).await;

    shutdown(nodes, handles).await;
}

/// #4575 (R9335): while strict engine enforcement waits, a peer holds every
/// forwarded broadcast that is not an explicit continuation: unscoped work and
/// a bare spawn that lost the client's scope (both sent with `internalOrigin`
/// alone, R9356), and a client's command. The rest
/// of a broadcast some partition accepted is marked, so it completes, both
/// within the request and in the background after a slow first partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_strict_mode_holds_all_but_a_broadcasts_continuation() {
    use nano_server_storage::caller_scope::ingress;
    let (n0, n1, n2, handles, probes) = boot().await;
    let nodes = [&n0, &n1, &n2];
    assert_eq!(leader_view(&n0, 0), Some(0), "node 0 leads partition 0");
    assert_eq!(leader_view(&n0, 1), Some(1), "node 1 leads partition 1");
    for node in nodes {
        node.engine_enforcement
            .configure(crate::engine_enforcement::Setting {
                desired: Some(true),
                strict: true,
            });
        assert!(!node.refresh_engine_enforcement_effective().await);
    }

    let link = n0.peers.link(1).await.expect("node 0 reaches node 1");
    let send = || {
        let link = link.clone();
        async move {
            link.broadcast_signal(SIGNAL.into(), None, vec![1], None, Some(7))
                .await
                .expect("node 1 answers")
        }
    };
    let bare = ingress(None, async { tokio::spawn(send()).await }).await;
    for (kind, reply) in [
        ("unscoped", send().await),
        ("client command", ingress(None, send()).await),
        ("bare spawn from a client path", bare.expect("no panic")),
    ] {
        assert_eq!(reply.status, 503, "{kind}: {:?}", reply.body);
        let body = reply.body.unwrap_or_default().to_string();
        assert!(
            body.contains(crate::engine_enforcement::STRICT_REFUSAL),
            "{kind}: {body}"
        );
    }
    applied_barrier(&nodes).await;
    await_deliveries(&nodes, &probes, &[0, 0, 0]).await;

    assert_broadcast_200(&ingress(None, broadcast(&n0)).await);
    await_deliveries(&nodes, &probes, &[1, 1, 1]).await;

    let (held, release) = hold_next_proposal(&n0);
    let resp = ingress(None, broadcast(&n0)).await;
    assert_eq!(held.await, Ok(true), "the first apply is the client's");
    assert!(
        matches!(
            resp,
            apis::signal::BroadcastSignalResponse::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
        ),
        "no partition is known to have applied it: {resp:?}"
    );
    release.send(()).expect("the proposal is still held back");
    await_deliveries(&nodes, &probes, &[2, 2, 2]).await;
    assert_replicas_identical(nodes).await;
    for node in nodes {
        assert!(!node.engine_enforcement.effective(), "still waiting");
    }

    shutdown(nodes, handles).await;
}
