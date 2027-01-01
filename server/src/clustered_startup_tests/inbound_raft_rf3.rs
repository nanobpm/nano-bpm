//! #4706 review: inbound Raft RPCs of a stalled follower are capped.

use std::time::Duration;

use nano_server_raft::codec_gate::{CodecGate, MAX_LARGE_INBOUND_RPCS};

use super::*;
use crate::raft::MAX_OUTSTANDING_INBOUND_RPCS;
use crate::raft_net::{DecodeError, RaftRpcRequest};

/// A heartbeat, as a leadership check sends it. Its vote is old, so a core that
/// handles it changes nothing.
fn heartbeat() -> RaftRpcRequest {
    RaftRpcRequest::AppendEntries(openraft::raft::AppendEntriesRequest {
        vote: openraft::Vote::new_committed(0, 1),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    })
}

type Sent = tokio::task::JoinHandle<Result<serde_json::Value, (u16, String)>>;

/// Sends `cap` RPCs to `node`, whose core is stalled, then one more per probe
/// until `full` sees every slot held. A probe takes a slot for a moment and can
/// so refuse a sender, which the next one makes up for. The senders are
/// detached, as the peer socket's reader spawns them.
async fn fill(
    node: &ServerImpl,
    (rpc, zip): (&str, bool),
    cap: usize,
    full: impl AsyncFn() -> bool,
) -> (Vec<Sent>, bool) {
    let send = || {
        let (node, rpc) = (node.clone(), rpc.to_owned());
        tokio::spawn(async move { node.dispatch_raft_rpc(0, &rpc, zip).await })
    };
    let mut sent: Vec<Sent> = (0..cap).map(|_| send()).collect();
    for _ in 0..1500 {
        if full().await {
            return (sent, true);
        }
        sent.push(send());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (sent, false)
}

async fn eventually(cond: impl Fn() -> bool) -> bool {
    for _ in 0..1500 {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

/// Heartbeats keep their slot until the stalled core has answered them, though
/// their senders gave up, so the next one is refused instead of growing the
/// core's queue. Other RPCs have their own lane, and a drained core admits
/// heartbeats again. Red before the fix: the extra heartbeat queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heartbeats_to_a_stalled_follower_are_bounded() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_inner(false, false, None, None, vec![], None, Node2Binary::Current)
            .await;
    let nodes = [&n0, &n1, &n2];
    rf3_transfer_leadership(nodes, 0, 1).await;
    let part = n0.raft_registry().get(0).expect("node 0 hosts partition 0");
    let (rpc, zip) = crate::raft_net::encode_request_offloaded(heartbeat(), &CodecGate::inbound())
        .await
        .expect("encode");

    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (in_tx, in_rx) = tokio::sync::oneshot::channel::<()>();
    part.raft
        .external_request(move |_| {
            let _ = in_tx.send(());
            let _ = gate_rx.recv();
        })
        .await
        .expect("a running core");
    in_rx.await.expect("the core is stalled");
    let (sent, full) = fill(&n0, (&rpc, zip), MAX_OUTSTANDING_INBOUND_RPCS, async || {
        part.admit_inbound(&heartbeat()).is_err()
    })
    .await;
    let refused =
        tokio::time::timeout(Duration::from_secs(5), n0.dispatch_raft_rpc(0, &rpc, zip)).await;
    let vote = part.admit_inbound(&RaftRpcRequest::Vote(openraft::raft::VoteRequest::new(
        openraft::Vote::new(0, 1),
        None,
    )));
    gate_tx.send(()).expect("release the core");
    assert!(full, "the queued heartbeats hold every slot");
    assert!(
        matches!(refused, Ok(Err((503, _)))),
        "refused at once: {refused:?}"
    );
    assert!(vote.is_ok(), "heartbeats never refuse a vote");

    for task in sent {
        let _ = task.await.expect("the drained core answers");
    }
    assert!(
        eventually(|| part.admit_inbound(&heartbeat()).is_ok()).await,
        "a drained core admits heartbeats again"
    );
    parity_shutdown(nodes, serve).await;
}

/// A snapshot chunk from an old leader, large enough to be decoded on the
/// blocking pool. A core that handles it changes nothing.
fn large_rpc() -> RaftRpcRequest {
    RaftRpcRequest::InstallSnapshot(crate::raft_net::InstallSnapshotRequest {
        vote: openraft::Vote::new_committed(0, 1),
        meta: crate::raft_net::TransferMeta {
            last_log_id: None,
            last_membership: Default::default(),
            snapshot_id: String::new(),
        },
        offset: 0,
        data: vec![7; 4096],
        done: false,
    })
}

/// #4706 review: a large RPC keeps its slot from before it is decoded until the
/// core has answered, so a stalled follower holds a bounded number of large
/// payloads, and refusing more never refuses a vote or a heartbeat. Red before
/// the fix: the extra RPC queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_rpcs_to_a_stalled_follower_are_bounded() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_inner(false, false, None, None, vec![], None, Node2Binary::Current)
            .await;
    let nodes = [&n0, &n1, &n2];
    rf3_transfer_leadership(nodes, 0, 1).await;
    let part = n0.raft_registry().get(0).expect("node 0 hosts partition 0");
    let (rpc, zip) = crate::raft_net::encode_request_offloaded(large_rpc(), &CodecGate::inbound())
        .await
        .expect("encode");

    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (in_tx, in_rx) = tokio::sync::oneshot::channel::<()>();
    part.raft
        .external_request(move |_| {
            let _ = in_tx.send(());
            let _ = gate_rx.recv();
        })
        .await
        .expect("a running core");
    in_rx.await.expect("the core is stalled");
    let (sent, full) = fill(&n0, (&rpc, zip), MAX_LARGE_INBOUND_RPCS, async || {
        matches!(
            part.decode_inbound(&rpc, zip).await,
            Err(DecodeError::Refused)
        )
    })
    .await;
    let extra =
        tokio::time::timeout(Duration::from_secs(5), n0.dispatch_raft_rpc(0, &rpc, zip)).await;
    let control = part.admit_inbound(&heartbeat());
    gate_tx.send(()).expect("release the core");
    assert!(full, "the queued large RPCs hold every slot");
    assert!(
        matches!(extra, Ok(Err((503, _)))),
        "refused at once: {extra:?}"
    );
    assert!(control.is_ok(), "large RPCs never refuse a heartbeat");

    for task in sent {
        let _ = task.await.expect("the drained core answers");
    }
    assert!(
        part.decode_inbound(&rpc, zip).await.is_ok(),
        "a drained core admits large RPCs again"
    );
    parity_shutdown(nodes, serve).await;
}

/// #4706 review: every inbound snapshot chunk and `/cluster` join probes the
/// hosted engines. A probe whose caller gave up on a stalled engine counts
/// towards the engine's cap until the engine reaches it, so retries never grow
/// its queue, and a refused probe is unknown like a timed-out one. Red before
/// the fix: every abandoned probe stayed queued.
#[tokio::test]
async fn abandoned_feature_probes_of_a_stalled_engine_are_bounded() {
    use nano_server_runtime::deepthi::MAX_QUEUED_BOUNDED_JOBS;
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
        observers: Vec::new(),
    });
    let server = build_server_in_memory(vec![Journal::in_memory()], topology);
    let handle = server.engine_handle_for(0).expect("partition 0 hosted");
    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (in_tx, in_rx) = tokio::sync::oneshot::channel::<()>();
    handle.spawn_job(move |_journal| {
        let _ = in_tx.send(());
        let _ = gate_rx.recv();
    });
    in_rx.await.expect("the engine is stalled");
    let queued = || {
        handle
            .stats()
            .hi_depth
            .load(std::sync::atomic::Ordering::Relaxed)
    };

    // Each caller gives up as soon as its probe is queued.
    for _ in 0..MAX_QUEUED_BOUNDED_JOBS + 10 {
        let probe = std::pin::pin!(server.required_cluster_features());
        let _ = futures_util::FutureExt::now_or_never(probe);
    }
    let held = queued();
    let refused =
        futures_util::FutureExt::now_or_never(Box::pin(server.required_cluster_features()));
    gate_tx.send(()).expect("release the engine");
    assert_eq!(held, MAX_QUEUED_BOUNDED_JOBS, "abandoned probes are capped");
    assert_eq!(refused, Some(None), "a refused probe is unknown, at once");

    assert!(eventually(|| queued() == 0).await, "the engine drains");
    assert_eq!(
        server.required_cluster_features().await,
        Some(Vec::new()),
        "a drained engine answers probes again"
    );
}

/// #4706 review: a feature probe the engine started but does not finish is
/// unknown at the bound, so a `/cluster` join answers its retryable 503 and a
/// recovering Raft group goes on. Red before the fix: both waited for as long
/// as the engine stalled.
///
/// The clock is paused until the engine has signalled from inside the probe, so
/// the bound cannot elapse while the probe is still queued.
#[tokio::test]
async fn a_feature_probe_that_stalls_while_running_is_unknown() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
        observers: Vec::new(),
    });
    let server = build_server_in_memory(vec![Journal::in_memory()], topology);
    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (in_tx, in_rx) = std::sync::mpsc::channel::<()>();
    *server
        .feature_probe_hook
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(move || {
        let _ = in_tx.send(());
        let _ = gate_rx.recv();
    }));

    tokio::time::pause();
    let mut probe = Box::pin(server.required_cluster_features());
    let queued = futures_util::FutureExt::now_or_never(probe.as_mut());
    assert_eq!(queued, None, "the probe is queued");
    // Blocks the runtime's only thread, so the paused clock stands still.
    in_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the engine started the probe");
    // Resumed, not advanced: the bounded lookup takes its deadline from the
    // std clock, which an advanced clock would leave behind.
    tokio::time::resume();
    let answer = tokio::time::timeout(crate::ENGINE_HEALTH_PROBE_BOUND * 3, probe).await;
    gate_tx.send(()).expect("release the engine");
    assert_eq!(answer, Ok(None), "a stalled probe is unknown at the bound");
    assert_eq!(
        server.required_cluster_features().await,
        Some(Vec::new()),
        "the released engine answers probes again"
    );
}

/// #4819: every request-driven engine read whose caller may give up is capped
/// on a stalled engine, and the abandoned reads leave room for a Raft rebuild:
/// its liveness probe has an allowance of its own, so an engine that is only
/// busy is not taken for a dead one. Red before the fix: every abandoned read
/// stayed queued.
#[tokio::test]
async fn abandoned_engine_reads_are_bounded_and_leave_room_for_a_rebuild() {
    use futures_util::FutureExt;
    use nano_server_runtime::deepthi::MAX_QUEUED_BOUNDED_JOBS;
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: Vec::new(),
        num_partitions: 1,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let server = build_server_in_memory(vec![Journal::in_memory()], topology);
    let handle = server.engine_handle_for(0).expect("partition 0 hosted");
    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (in_tx, in_rx) = tokio::sync::oneshot::channel::<()>();
    handle.spawn_job(move |_journal| {
        let _ = in_tx.send(());
        let _ = gate_rx.recv();
    });
    in_rx.await.expect("the engine is stalled");
    let queued = || {
        handle
            .stats()
            .hi_depth
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let dispatch = Event::StartInstanceDispatched {
        process_id: "p".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        target_partition: 1,
        message_start: None,
        delivery_key: nanobpmn_engine_core::compose_key(0, 1),
        source_definition_key: 0,
        ack_protocol: true,
    };

    // Each caller gives up as soon as it had its first turn.
    let mut held = Vec::new();
    for _ in 0..MAX_QUEUED_BOUNDED_JOBS / 4 {
        let _ = Box::pin(server.definition_catalogue(&[])).now_or_never();
        let _ = Box::pin(server.read_exporting_phase(0, handle.clone())).now_or_never();
        let _ = Box::pin(server.deferred_history_cleanup_pending(1)).now_or_never();
        let _ =
            Box::pin(server.await_read_model_projection(Duration::from_secs(60))).now_or_never();
        let _ = Box::pin(server.start_dispatch_acknowledged(&dispatch)).now_or_never();
        held.push(queued());
        // A fresh task budget, so no read is put off before it reached the engine.
        tokio::task::yield_now().await;
    }
    assert_eq!(held.first(), Some(&5), "each read queues one job");
    assert_eq!(
        held.last(),
        Some(&MAX_QUEUED_BOUNDED_JOBS),
        "abandoned reads are capped"
    );

    let mut probe = Box::pin(server.healthy_engine_for_rebuild(0));
    assert!(probe.as_mut().now_or_never().is_none(), "no answer yet");
    assert_eq!(
        queued(),
        MAX_QUEUED_BOUNDED_JOBS + 1,
        "the rebuild's probe is queued although the reads took every place"
    );
    gate_tx.send(()).expect("release the engine");
    assert!(probe.await.is_some(), "a busy engine is not a dead one");
}
