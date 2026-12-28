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
    part.raft.external_request(move |_| {
        let _ = in_tx.send(());
        let _ = gate_rx.recv();
    });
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
    RaftRpcRequest::InstallSnapshot(openraft::raft::InstallSnapshotRequest {
        vote: openraft::Vote::new_committed(0, 1),
        meta: Default::default(),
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
    part.raft.external_request(move |_| {
        let _ = in_tx.send(());
        let _ = gate_rx.recv();
    });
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
