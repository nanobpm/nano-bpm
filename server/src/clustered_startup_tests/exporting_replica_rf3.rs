//! #3740: `GET /v2/exporting` aggregates the APPLIED exporting phase of every
//! replica of every partition, driven through a REAL in-process Raft cluster
//! (the `exporting_replica_reads` fan-out: local read, `ExportingReplicaPhase`
//! peer frame, `exporting-replica-status-v1` gate, observer learners).
//!
//! - a follower whose applied phase lags the leader's makes the status MIXED;
//! - a member not advertising `exporting-replica-status-v1` makes it 503;
//! - an unreachable member makes it 503;
//! - an observer learner is read too.

use nano_falcon_protocol::cluster_join::FEATURE_EXPORTING_REPLICA_STATUS;
use nanobpmn_engine_core::ExportingPhase;

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, shutdown};
use super::*;
use crate::rest::next_exporting_revision;

async fn boot(
    node2: Node2Binary,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let legacy = !matches!(node2, Node2Binary::Current);
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        legacy.then_some(ActivationPolicy::Always),
        None,
        Vec::new(),
        None,
        node2,
    )
    .await;
    await_agreed_leaders(&[&n0, &n1, &n2]).await;
    applied_barrier(&[&n0, &n1, &n2]).await;
    for p in 0..3u64 {
        assert_eq!(leader_view(&n0, p), Some(p), "node {p} leads partition {p}");
    }
    (n0, n1, n2, handles)
}

type Resp = apis::exporting::GetExportingStatusResponse;

fn code(r: &Resp) -> Option<models::ExportingStatusCode> {
    match r {
        Resp::Status200_TheCurrentExportingStatusOfThePhysicalTenant(s) => Some(s.status),
        _ => None,
    }
}

/// The 503 detail, or a panic naming what came back instead.
fn unavailable(r: Resp) -> String {
    match r {
        Resp::Status503_TheServiceIsCurrentlyUnavailable(p) => format!("{p:?}"),
        other => panic!("expected 503, got {other:?}"),
    }
}

async fn status(node: &ServerImpl) -> Resp {
    node.get_exporting_status_impl()
        .await
        .expect("handler returns a response")
}

/// The phase `node`'s replica of `p` has applied.
async fn applied_phase(node: &ServerImpl, p: u64) -> ExportingPhase {
    node.engine_handle_for(p)
        .expect("replica of p")
        .with(|j| j.engine().exporting_phase())
        .await
}

/// Polls until `node`'s replica of `p` has applied `want`.
async fn await_applied(node: &ServerImpl, p: u64, want: ExportingPhase) -> bool {
    for _ in 0..500 {
        if applied_phase(node, p).await == want {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

/// (a) + (c): partitions 1 and 2 are soft-paused on EVERY replica first, so
/// the leaders alone agree on SOFT_PAUSED. Then partition 0's follower node 2
/// is cut off from the leader only, so the soft pause commits on {0, 1}
/// while node 2 still applies EXPORTING: every leader says SOFT_PAUSED, and
/// only the lagging follower's disagreement makes the gateway (node 1, which
/// still reaches node 2) answer MIXED — a leader-only read would answer
/// SOFT_PAUSED. Cut off from the gateway too, node 2 cannot be checked, so
/// the status is 503, never the reachable replicas' phase.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_follower_is_mixed_and_unreachable_replica_is_unavailable() {
    let (n0, n1, n2, handles) = boot(Node2Binary::Current).await;
    let nodes = [&n0, &n1, &n2];
    assert_eq!(
        code(&status(&n1).await),
        Some(models::ExportingStatusCode::Exporting)
    );

    // Soft-pause partitions 1 and 2 on their leaders, applied everywhere.
    for (p, leader) in [(1u64, &n1), (2u64, &n2)] {
        let revision = next_exporting_revision(now_millis(), 0, 0);
        leader
            .exporting_phase_local(p, Some(ExportingPhase::SoftPaused), revision)
            .await
            .expect("soft pause commits");
        for node in nodes {
            assert!(
                await_applied(node, p, ExportingPhase::SoftPaused).await,
                "every replica of p{p} applies the soft pause"
            );
        }
    }

    // Leader 0 <-/-> follower 2 only: node 1 still reaches both.
    n0.peers.fail_node(2).await;
    n2.peers.fail_node(0).await;
    let revision = next_exporting_revision(now_millis(), 0, 0);
    n0.exporting_phase_local(0, Some(ExportingPhase::SoftPaused), revision)
        .await
        .expect("soft pause commits on the leader's quorum {0, 1}");
    // The leader applied it on commit; follower 1 applies it shortly after.
    assert_eq!(applied_phase(&n0, 0).await, ExportingPhase::SoftPaused);
    assert!(
        await_applied(&n1, 0, ExportingPhase::SoftPaused).await,
        "follower 1 applies the committed soft pause"
    );
    assert_eq!(
        applied_phase(&n2, 0).await,
        ExportingPhase::Exporting,
        "node 2's replica of p0 lags"
    );
    for p in 0..3u64 {
        assert_eq!(
            applied_phase(nodes[p as usize], p).await,
            ExportingPhase::SoftPaused,
            "every leader agrees: only the follower disagrees"
        );
    }
    assert_eq!(
        code(&status(&n1).await),
        Some(models::ExportingStatusCode::Mixed),
        "a lagging follower makes the status MIXED"
    );

    // (c) node 2 now unreachable from the gateway as well.
    n1.peers.fail_node(2).await;
    let detail = unavailable(status(&n1).await);
    assert!(detail.contains("replica 2"), "names the replica: {detail}");

    n1.peers.heal_node(2).await;
    n0.peers.heal_node(2).await;
    n2.peers.heal_node(0).await;
    applied_barrier(&nodes).await;
    shutdown(nodes, handles).await;
}

/// (b) a member that does not advertise `exporting-replica-status-v1` (a
/// previous release mid rolling upgrade) cannot report its replicas' phase,
/// so every gateway fails closed with a 503 rather than skipping it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn member_without_replica_status_feature_is_unavailable() {
    let (n0, n1, n2, handles) = boot(Node2Binary::Withholding(&[
        FEATURE_EXPORTING_REPLICA_STATUS,
    ]))
    .await;
    for gateway in [&n0, &n1] {
        let detail = unavailable(status(gateway).await);
        assert!(
            detail.contains("replica 2") && detail.contains("rolling upgrade"),
            "names the legacy replica: {detail}"
        );
    }
    shutdown([&n0, &n1, &n2], handles).await;
}

const OBSERVER: u32 = 3;

/// (d) an observer learner applies every partition, so it is part of the
/// fan-out: the gateway answers 200 while it is reachable, and 503 naming the
/// observer once the gateway cannot reach it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observer_learner_is_read_by_the_fan_out() {
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..4u32 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let peers: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();
    let build_node = |node_id: u32| {
        let topology = cluster::Topology::genesis(cluster::ClusterSettings {
            node_id,
            peers: peers.clone(),
            num_partitions: 3,
            replication_factor: 3,
            observers: vec![OBSERVER],
        });
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let nodes = [build_node(0), build_node(1), build_node(2), build_node(3)];
    let mut handles = Vec::new();
    for server in &nodes {
        let listener = listeners.remove(0);
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        handles.push(tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        }));
    }
    tokio::join!(
        nodes[0].raft_bootstrap(),
        nodes[1].raft_bootstrap(),
        nodes[2].raft_bootstrap(),
        nodes[3].raft_bootstrap()
    );
    let gateway = &nodes[0];
    for p in 0..3u64 {
        assert!(
            gateway.engine.topology().members_of(p).contains(&OBSERVER),
            "the observer is a member of p{p}"
        );
    }

    // Every member, the observer included, answers once the groups are up.
    let mut last = None;
    for _ in 0..500 {
        let r = status(gateway).await;
        if code(&r) == Some(models::ExportingStatusCode::Exporting) {
            last = None;
            break;
        }
        last = Some(r);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(last.is_none(), "status never became EXPORTING: {last:?}");

    gateway.peers.fail_node(OBSERVER).await;
    let detail = unavailable(status(gateway).await);
    assert!(
        detail.contains(&format!("replica {OBSERVER}")),
        "the unreachable observer is read, never skipped: {detail}"
    );
    gateway.peers.heal_node(OBSERVER).await;

    for node in &nodes {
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
