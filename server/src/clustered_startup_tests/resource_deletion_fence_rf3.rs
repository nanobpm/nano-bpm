//! #2447: the cross-partition deletion fence (#2279) on a REAL RF=3 Raft
//! cluster, under quorum loss and leader failover.
//!
//! A fencing proposal left pending by a quorum loss may commit once the
//! quorum returns, after the owner gave up on the deletion. Such a fence must
//! never keep a partition refusing new instances forever, and every replica
//! must resolve it identically. The fence lapses at a deadline carried in its
//! own log record (the fencing command's log time plus
//! [`nanobpmn_engine_core::RESOURCE_DELETION_FENCE_TTL_MS`]), so these tests
//! drive the lapse with fake log time through the commands' `now`, never a
//! sleep. Nodes go "down" by a symmetric network cut (see `rf3_harness`).

use nanobpmn_engine_core::RESOURCE_DELETION_FENCE_TTL_MS as TTL;

use super::rf3_harness::{
    applied_barrier, await_agreed_leaders, cut, leader_view, node_id, rejoin, shutdown,
};
use super::*;

/// A process whose instances park on a job, so a created instance stays live.
fn held_process() -> ProcessDefinition {
    ProcessBuilder::new("fence-held")
        .start_event("s")
        .service_task("w", "fence-work")
        .end_event("e")
        .connect("s", "w")
        .connect("w", "e")
        .build()
        .expect("valid process")
}

/// A start->end process: its instances complete at once, so a deletion of it
/// is never rejected for live instances.
fn fast_process(id: &str) -> ProcessDefinition {
    ProcessBuilder::new(id)
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process")
}

const REPLY_BOUND: std::time::Duration = std::time::Duration::from_secs(60);

async fn definition_key(node: &ServerImpl, id: &'static str) -> Key {
    node.engine_handle_for(0)
        .expect("RF3 hosts partition 0 everywhere")
        .with(move |j| j.engine().state().processes[id].key)
        .await
}

fn leader_node(nodes: [&ServerImpl; 3], p: u64) -> &ServerImpl {
    let l = leader_view(nodes[0], p).expect("partition has a leader");
    nodes
        .into_iter()
        .find(|n| node_id(n) as u64 == l)
        .expect("leader is one of the nodes")
}

/// Proposes `command` on partition `p` through `node`'s Raft group at fake
/// log time `now`, returning the engine's rejection (if any) once committed.
async fn propose_at(
    node: &ServerImpl,
    p: u64,
    command: Command,
    now: u64,
) -> Option<(u16, String)> {
    tokio::time::timeout(
        REPLY_BOUND,
        node.raft_registry()
            .get(p)
            .expect("node hosts the partition")
            .propose_result(command, now),
    )
    .await
    .expect("proposal resolves in bounded time")
    .expect("proposal commits via quorum")
    .error
}

fn create(definition: Key) -> Command {
    Command::CreateInstance {
        process_id: String::new(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: Some(definition),
        version: None,
    }
}

fn fence(definition: Key) -> Command {
    Command::FenceResourceDeletion {
        resource_key: definition,
        release: false,
    }
}

/// What a replica holds that the fence decides: the fence and its deadline,
/// and every instance with its state.
async fn fence_view(node: &ServerImpl, p: u64) -> String {
    node.engine_handle_for(p)
        .expect("replica engine exists")
        .with(|j| {
            let s = j.engine().state();
            let instances: Vec<(Key, String)> = s
                .instances
                .values()
                .map(|i| (i.key, format!("{:?}", i.state)))
                .collect();
            format!(
                "fenced={:?} expiry={:?} deleted={:?} instances={instances:?}",
                s.deletion_fenced_resources, s.deletion_fence_expiry, s.deleted_resources
            )
        })
        .await
}

/// Every replica of every partition agrees on the fence, its deadline, the
/// tombstones and the instances (after an applied-index barrier), and no
/// replica fail-stopped on a divergence.
async fn assert_replicas_agree(nodes: [&ServerImpl; 3]) {
    applied_barrier(&nodes).await;
    assert_no_divergence(&nodes, 3);
    for p in 0..3u64 {
        let first = fence_view(nodes[0], p).await;
        for n in &nodes[1..] {
            assert_eq!(
                fence_view(n, p).await,
                first,
                "node {} p{p} diverges from node 0",
                node_id(n)
            );
        }
    }
}

async fn boot() -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_with(
        false,
        false,
        None,
        None,
        vec![held_process(), fast_process("fence-fast")],
    )
    .await;
    await_agreed_leaders(&[&n0, &n1, &n2]).await;
    applied_barrier(&[&n0, &n1, &n2]).await;
    (n0, n1, n2, handles)
}

/// Retries a deletion through the owner until it answers (bounded): after a
/// quorum loss the background fence release may still be converging, and the
/// first attempt may meet a retryable 503 while leaders settle.
async fn delete_eventually(
    owner: &ServerImpl,
    definition: Key,
) -> nanobpmn_engine_core::DeletedResourceKind {
    let mut last = None;
    for _ in 0..60 {
        match owner.delete_resource_local(definition, None, false).await {
            Ok(kind) => return kind,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("deletion did not proceed after recovery: {last:?}");
}

/// A fencing proposal is pending on partition 1's leader when it loses its
/// quorum; the owner of the deletion is gone (nobody will release it). Once
/// the quorum returns the pending fence either commits or is truncated. It
/// then never blocks the partition past its logged deadline: a creation
/// before the deadline is refused (when the fence committed), one at the
/// deadline commits, a fresh deployment and a real deletion both proceed,
/// and every replica agrees throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_fence_pending_across_quorum_loss_resolves_after_recovery() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;

    let leader = leader_node(nodes, 1);
    let leader_ix = node_id(leader) as usize;
    let others: Vec<usize> = (0..3).filter(|i| *i != leader_ix).collect();
    for x in &others {
        cut(nodes, *x).await;
    }
    // Fake log time far in the past of the real clock, so the commands
    // below choose exactly which side of the deadline they land on.
    let t0 = 1_000_000_000u64;
    let pending = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        leader
            .raft_registry()
            .get(1)
            .expect("leader hosts p1")
            .propose_result(fence(held), t0),
    )
    .await;
    assert!(
        pending.is_err(),
        "a fence cannot commit without quorum: {pending:?}"
    );
    for x in &others {
        rejoin(nodes, *x).await;
    }
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    assert_replicas_agree(nodes).await;

    // Whichever way the pending entry resolved, the partition decides the
    // same on every replica: refused before the deadline only if it
    // committed, and never refused at the deadline.
    let committed = fence_view(&n0, 1)
        .await
        .starts_with(&format!("fenced={{{held}}}"));
    let leader = leader_node(nodes, 1);
    let early = propose_at(leader, 1, create(held), t0 + 1).await;
    assert_eq!(
        early.is_some(),
        committed,
        "a creation before the deadline is refused exactly when the fence committed: {early:?}"
    );
    let late = propose_at(leader, 1, create(held), t0 + TTL).await;
    assert!(late.is_none(), "the orphaned fence lapsed: {late:?}");
    assert_replicas_agree(nodes).await;

    // Deployments and deletions proceed after the recovery.
    let owner = leader_node(nodes, 0);
    let mut names = std::collections::HashMap::new();
    names.insert("fence-after".to_string(), "fence-after.bpmn".to_string());
    tokio::time::timeout(
        REPLY_BOUND,
        owner.deploy_resources_locally(
            vec![fast_process("fence-after")],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        ),
    )
    .await
    .expect("deploy answers in bounded time")
    .expect("deploy proceeds after the quorum returns");
    let fast = definition_key(&n0, "fence-fast").await;
    assert_eq!(
        delete_eventually(owner, fast).await,
        nanobpmn_engine_core::DeletedResourceKind::Process
    );
    assert_replicas_agree(nodes).await;
    shutdown(nodes, handles).await;
}

/// An owner that loses quorum mid-deletion (both peers cut) gives up in
/// bounded time without a success, and once the quorum returns no partition
/// keeps the definition fenced: the background release converges, and the
/// deletion and a fresh deployment both proceed on every replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_deletion_under_quorum_loss_fails_closed_then_proceeds() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let fast = definition_key(&n0, "fence-fast").await;
    let owner = leader_node(nodes, 0);
    let owner_ix = node_id(owner) as usize;
    let others: Vec<usize> = (0..3).filter(|i| *i != owner_ix).collect();
    for x in &others {
        cut(nodes, *x).await;
    }
    let started = std::time::Instant::now();
    let failed = tokio::time::timeout(REPLY_BOUND, owner.delete_resource_local(fast, None, false))
        .await
        .expect("a deletion without quorum answers in bounded time");
    assert!(
        failed.is_err(),
        "no partition commits without quorum: {failed:?}"
    );
    assert!(started.elapsed() < REPLY_BOUND);
    for x in &others {
        rejoin(nodes, *x).await;
    }
    await_agreed_leaders(&nodes).await;
    let owner = leader_node(nodes, 0);
    assert_eq!(
        delete_eventually(owner, fast).await,
        nanobpmn_engine_core::DeletedResourceKind::Process
    );
    // Every partition holds the tombstone and no fence on every replica.
    for p in 0..3u64 {
        for n in nodes {
            let mut done = false;
            for _ in 0..500 {
                let v = fence_view(n, p).await;
                if v.starts_with("fenced={} expiry={}") && v.contains(&format!("{fast}: Process")) {
                    done = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(done, "node {} p{p}: {}", node_id(n), fence_view(n, p).await);
        }
    }
    assert_replicas_agree(nodes).await;
    shutdown(nodes, handles).await;
}

/// Multi-node failover of the fence: a fence committed on partition 1
/// survives its leader's loss (the new leader still refuses creation before
/// the deadline), lapses on the new leader at the logged deadline, and the
/// old leader rejoins agreeing with both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_fence_survives_leader_failover_and_lapses_identically() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;
    let t0 = 2_000_000_000u64;
    let leader = leader_node(nodes, 1);
    assert!(propose_at(leader, 1, fence(held), t0).await.is_none());
    applied_barrier(&nodes).await;

    let old = node_id(leader) as usize;
    cut(nodes, old).await;
    let alive: Vec<&ServerImpl> = (0..3).filter(|i| *i != old).map(|i| nodes[i]).collect();
    let mut new_leader = None;
    for _ in 0..1500 {
        if let Some(l) = leader_view(alive[0], 1)
            && l as usize != old
            && alive.iter().all(|n| leader_view(n, 1) == Some(l))
        {
            new_leader = Some(nodes[l as usize]);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let new_leader = new_leader.expect("partition 1 re-elects among the survivors");

    let refused = propose_at(new_leader, 1, create(held), t0 + TTL - 1).await;
    assert!(
        matches!(&refused, Some((503, detail)) if detail.contains("delet")),
        "the fence survives the failover: {refused:?}"
    );
    assert!(
        propose_at(new_leader, 1, create(held), t0 + TTL)
            .await
            .is_none(),
        "the fence lapses on the new leader at its logged deadline"
    );

    rejoin(nodes, old).await;
    await_agreed_leaders(&nodes).await;
    assert_replicas_agree(nodes).await;
    shutdown(nodes, handles).await;
}
