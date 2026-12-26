//! #2447: the cross-partition deletion fence (#2279) on a REAL RF=3 Raft
//! cluster, under quorum loss and leader failover.
//!
//! A fence never lapses on a local timer. A deletion runs as an attempt
//! opened on the deployment partition (partition 0); a fence is lifted only
//! after the attempt's abort is logged there (or by the tombstone). Safety
//! over liveness: while the quorum is lost the fences stay held and
//! creations of the definition wait; once it returns the open attempt is
//! aborted (or the deletion completes) and every replica resolves it
//! identically. A fan-out copy delayed past the abort changes nothing. Nodes
//! go "down" by a symmetric network cut (see `rf3_harness`).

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

fn fence(definition: Key, attempt: u64) -> Command {
    Command::FenceResourceDeletion {
        resource_key: definition,
        release: false,
        attempt,
        drain: true,
    }
}

fn begin(definition: Key) -> Command {
    Command::BeginResourceDeletion {
        resource_key: definition,
        drain: true,
    }
}

fn decide(definition: Key) -> Command {
    Command::DeleteResource {
        resource_key: definition,
        distributed: None,
        attempt: 0,
        delete_history: false,
        drain: true,
    }
}

/// Fake log time ten days ahead of anything else in the tests: a fence that
/// lapsed on any timer would be gone by then.
const FAR_FUTURE: u64 = 10 * 24 * 60 * 60 * 1000;

/// What a replica holds that the fence decides: the fence, its attempt, the
/// released high-water mark, the tombstones and every instance with its
/// state.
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
                "fenced={:?} attempts={:?} released={:?} deleted={:?} instances={instances:?}",
                s.deletion_fenced_resources,
                s.deletion_fence_attempt,
                s.deletion_fence_released,
                s.deleted_resources
            )
        })
        .await
}

async fn held_attempt(node: &ServerImpl, p: u64, definition: Key) -> Option<u64> {
    node.engine_handle_for(p)
        .expect("replica engine exists")
        .with(move |j| j.engine().state().deletion_fence_held_attempt(definition))
        .await
}

/// Waits (bounded) until no replica of any partition holds a fence on
/// `definition`.
async fn await_unfenced(nodes: [&ServerImpl; 3], definition: Key) {
    for p in 0..3u64 {
        for n in nodes {
            let mut done = false;
            for _ in 0..1500 {
                if held_attempt(n, p, definition).await.is_none() {
                    done = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(done, "node {} p{p}: {}", node_id(n), fence_view(n, p).await);
        }
    }
}

/// Every replica of every partition agrees on the fence, its attempt, the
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

/// Holds every node's deploy pipeline, as an in-flight deletion does, so the
/// background recovery pass ([`ServerImpl::reconcile_resource_deletion_attempts`])
/// leaves the attempts these tests open by hand alone until they drop it.
async fn hold_pipelines(nodes: [&ServerImpl; 3]) -> Vec<tokio::sync::OwnedMutexGuard<()>> {
    let mut guards = Vec::new();
    for n in nodes {
        guards.push(n.deploy_pipeline.clone().lock_owned().await);
    }
    guards
}

/// Cuts every node from every other: no partition has a quorum.
async fn lose_quorum(nodes: [&ServerImpl; 3]) {
    for x in 0..3 {
        cut(nodes, x).await;
    }
}

async fn restore_quorum(nodes: [&ServerImpl; 3]) {
    for x in 0..3 {
        rejoin(nodes, x).await;
    }
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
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
/// quorum loss the abort and its releases may still be converging, and the
/// first attempt may meet a retryable 503 while leaders settle.
async fn delete_eventually(
    nodes: [&ServerImpl; 3],
    definition: Key,
) -> nanobpmn_engine_core::DeletedResourceKind {
    let mut last = None;
    for _ in 0..60 {
        let owner = leader_node(nodes, 0);
        match owner.delete_resource_local(definition, None, false).await {
            Ok(kind) => return kind,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("deletion did not proceed after recovery: {last:?}");
}

/// Opens attempt 1 on partition 0 and fences partition 2 under it, then
/// loses the quorum with partition 1's fence proposal pending. The fences
/// are HELD, with no lapse, and the abort cannot be logged. Once the quorum
/// returns, the recovery pass aborts the attempt on partition 0 first and
/// then releases every fence; the attempt's deciding entry is refused after
/// the abort; a fan-out fence copy delayed past the abort installs nothing;
/// deployments and a real deletion proceed; every replica agrees.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_fence_held_across_quorum_loss_then_aborted_on_recovery() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;
    // The attempt's owner "crashes" right after fencing: nothing settles it
    // until the recovery pass runs.
    let pipelines = hold_pipelines(nodes).await;

    assert!(
        propose_at(leader_node(nodes, 0), 0, begin(held), 1)
            .await
            .is_none()
    );
    let attempt = held_attempt(&n0, 0, held).await.expect("attempt opened");
    assert!(
        propose_at(leader_node(nodes, 2), 2, fence(held, attempt), 1)
            .await
            .is_none()
    );
    applied_barrier(&nodes).await;

    let p1_leader = leader_node(nodes, 1);
    let owner = leader_node(nodes, 0);
    lose_quorum(nodes).await;
    let pending = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        p1_leader
            .raft_registry()
            .get(1)
            .expect("leader hosts p1")
            .propose_result(fence(held, attempt), 1),
    )
    .await;
    assert!(
        pending.is_err(),
        "a fence cannot commit without quorum: {pending:?}"
    );
    // The abort cannot be logged without partition 0's quorum, so nothing
    // is released: the fences stay held on every replica.
    assert!(
        !owner.try_abort_resource_deletion(held, attempt, None).await,
        "an abort cannot commit without quorum"
    );
    for n in nodes {
        assert_eq!(held_attempt(n, 2, held).await, Some(attempt));
        assert_eq!(held_attempt(n, 0, held).await, Some(attempt));
    }

    restore_quorum(nodes).await;
    assert_replicas_agree(nodes).await;
    // No lapse: whatever time the log has reached, the fence still refuses
    // creation on partition 2 until the attempt is resolved.
    let refused = propose_at(leader_node(nodes, 2), 2, create(held), FAR_FUTURE).await;
    assert!(
        matches!(&refused, Some((503, detail)) if detail.contains("delet")),
        "a held fence never lapses: {refused:?}"
    );

    // Recovery: partition 0's leader aborts the orphaned attempt (logged on
    // partition 0) and then releases every fence of it. The pass runs on the
    // background tick too; either run settles it.
    drop(pipelines);
    let mut settled = false;
    for _ in 0..200 {
        leader_node(nodes, 0)
            .reconcile_resource_deletion_attempts()
            .await;
        if held_attempt(leader_node(nodes, 0), 0, held).await.is_none() {
            settled = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(settled, "the orphaned attempt is aborted on recovery");
    await_unfenced(nodes, held).await;
    let refused = propose_at(leader_node(nodes, 0), 0, decide(held), FAR_FUTURE).await;
    assert!(
        matches!(&refused, Some((503, _))),
        "the aborted attempt's deciding entry never deletes: {refused:?}"
    );
    // A fan-out fence copy delayed past the abort is stale on every
    // partition, so creation proceeds.
    for p in 1..3u64 {
        assert!(
            propose_at(leader_node(nodes, p), p, fence(held, attempt), FAR_FUTURE)
                .await
                .is_none()
        );
        let created = propose_at(leader_node(nodes, p), p, create(held), FAR_FUTURE).await;
        assert!(created.is_none(), "p{p}: {created:?}");
    }
    assert_replicas_agree(nodes).await;
    for n in nodes {
        assert!(held_attempt(n, 1, held).await.is_none());
        assert!(
            !n.engine_handle_for(0)
                .expect("p0")
                .with(move |j| j.engine().state().deleted_resources.contains_key(&held))
                .await
        );
    }

    // Deployments and deletions proceed after the recovery.
    let mut names = std::collections::HashMap::new();
    names.insert("fence-after".to_string(), "fence-after.bpmn".to_string());
    tokio::time::timeout(
        REPLY_BOUND,
        leader_node(nodes, 0).deploy_resources_locally(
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
        delete_eventually(nodes, fast).await,
        nanobpmn_engine_core::DeletedResourceKind::Process
    );
    assert_replicas_agree(nodes).await;
    shutdown(nodes, handles).await;
}

/// The owner loses the quorum mid-deletion: the deletion answers in bounded
/// time without success, and nothing is released while the quorum is gone.
/// Once it returns, the deletion is retried and completes: the tombstone
/// releases every fence on every partition, and every replica agrees.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_deletion_under_quorum_loss_holds_then_completes_on_recovery() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let fast = definition_key(&n0, "fence-fast").await;
    let owner = leader_node(nodes, 0);
    lose_quorum(nodes).await;
    let started = std::time::Instant::now();
    let failed = tokio::time::timeout(REPLY_BOUND, owner.delete_resource_local(fast, None, false))
        .await
        .expect("a deletion without quorum answers in bounded time");
    assert!(
        failed.is_err(),
        "no partition commits without quorum: {failed:?}"
    );
    assert!(started.elapsed() < REPLY_BOUND);
    restore_quorum(nodes).await;
    assert_eq!(
        delete_eventually(nodes, fast).await,
        nanobpmn_engine_core::DeletedResourceKind::Process
    );
    // Every partition holds the tombstone and no fence on every replica.
    for p in 0..3u64 {
        for n in nodes {
            let mut done = false;
            for _ in 0..500 {
                let v = fence_view(n, p).await;
                if v.starts_with("fenced={} attempts={}") && v.contains(&format!("{fast}: Process"))
                {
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

/// Opens an attempt and fences partitions 1 and 2, then holds them across a
/// quorum loss; after recovery the deletion completes: the deciding entry
/// commits on partition 0 and its copies release every fence through the
/// tombstone. A fan-out fence
/// copy delayed past the deletion installs nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_fence_held_across_quorum_loss_then_released_by_the_deletion() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let fast = definition_key(&n0, "fence-fast").await;
    let pipelines = hold_pipelines(nodes).await;
    assert!(
        propose_at(leader_node(nodes, 0), 0, begin(fast), 1)
            .await
            .is_none()
    );
    let attempt = held_attempt(&n0, 0, fast).await.expect("attempt opened");
    for p in 1..3u64 {
        assert!(
            propose_at(leader_node(nodes, p), p, fence(fast, attempt), 1)
                .await
                .is_none()
        );
    }
    // Every replica has applied the fences before the quorum goes.
    applied_barrier(&nodes).await;
    lose_quorum(nodes).await;
    for p in 0..3u64 {
        for n in nodes {
            assert_eq!(
                held_attempt(n, p, fast).await,
                Some(attempt),
                "node {} p{p}: {}",
                node_id(n),
                fence_view(n, p).await
            );
        }
    }
    restore_quorum(nodes).await;
    // The retried deletion (a new attempt) and the recovery pass of the old
    // one may run in either order; both converge on the deletion.
    drop(pipelines);
    assert_eq!(
        delete_eventually(nodes, fast).await,
        nanobpmn_engine_core::DeletedResourceKind::Process
    );
    await_unfenced(nodes, fast).await;
    for p in 1..3u64 {
        assert!(
            propose_at(leader_node(nodes, p), p, fence(fast, attempt), FAR_FUTURE)
                .await
                .is_none()
        );
    }
    assert_replicas_agree(nodes).await;
    for p in 0..3u64 {
        for n in nodes {
            assert!(held_attempt(n, p, fast).await.is_none(), "p{p}");
        }
    }
    shutdown(nodes, handles).await;
}

/// Multi-node failover of the fence: a fence committed on partition 1
/// survives its leader's loss (the new leader still refuses creation, at any
/// log time: no lapse), only the release of its own attempt lifts it there,
/// and the old leader rejoins agreeing with both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_fence_survives_leader_failover_until_its_release() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;
    let leader = leader_node(nodes, 1);
    assert!(propose_at(leader, 1, fence(held, 4), 1).await.is_none());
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

    let refused = propose_at(new_leader, 1, create(held), FAR_FUTURE).await;
    assert!(
        matches!(&refused, Some((503, detail)) if detail.contains("delet")),
        "the fence survives the failover and never lapses: {refused:?}"
    );
    // Another attempt's release does not lift it; its own does.
    let release = |attempt| Command::FenceResourceDeletion {
        resource_key: held,
        release: true,
        attempt,
        drain: true,
    };
    assert!(
        propose_at(new_leader, 1, release(3), FAR_FUTURE)
            .await
            .is_none()
    );
    assert!(
        propose_at(new_leader, 1, create(held), FAR_FUTURE)
            .await
            .is_some()
    );
    assert!(
        propose_at(new_leader, 1, release(4), FAR_FUTURE)
            .await
            .is_none()
    );
    assert!(
        propose_at(new_leader, 1, create(held), FAR_FUTURE)
            .await
            .is_none(),
        "the release of its own attempt lifts the fence on the new leader"
    );

    rejoin(nodes, old).await;
    await_agreed_leaders(&nodes).await;
    assert_replicas_agree(nodes).await;
    shutdown(nodes, handles).await;
}

/// Waits until the deployment-partition leader agreed by `alive` is known and
/// returns it.
async fn survivors_leader<'a>(alive: &[&'a ServerImpl], p: u64) -> &'a ServerImpl {
    await_agreed_leaders(alive).await;
    let l = leader_view(alive[0], p).expect("agreed leader");
    alive
        .iter()
        .copied()
        .find(|n| node_id(n) as u64 == l)
        .expect("leader is a survivor")
}

/// #2509: the owner (partition 0's leader) dies AFTER the attempt and every
/// fence committed, before deciding. The survivors re-elect; every fence
/// survives the failover (creation is refused at any log time: no lapse)
/// until partition 0's new leader logs the attempt's ABORT, after which the
/// attempt's deciding entry is refused and the fences are released. The dead
/// owner rejoins agreeing with the logged history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "nightly: RF=3 cluster, too heavy for the PR runner"]
async fn rf3_owner_killed_after_fence_commit_fence_survives_until_logged_abort() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;
    let pipelines = hold_pipelines(nodes).await;
    let owner = leader_node(nodes, 0);
    assert!(propose_at(owner, 0, begin(held), 1).await.is_none());
    let attempt = held_attempt(owner, 0, held).await.expect("attempt opened");
    for p in 1..3u64 {
        assert!(
            propose_at(leader_node(nodes, p), p, fence(held, attempt), 1)
                .await
                .is_none()
        );
    }
    applied_barrier(&nodes).await;

    // Kill the owner mid-delete: the fences are committed, the decision is not.
    let dead = node_id(owner) as usize;
    cut(nodes, dead).await;
    let alive: Vec<&ServerImpl> = (0..3).filter(|i| *i != dead).map(|i| nodes[i]).collect();
    await_agreed_leaders(&alive).await;
    for p in 0..3u64 {
        for n in &alive {
            assert_eq!(
                held_attempt(n, p, held).await,
                Some(attempt),
                "the fence survives the failover: node {} p{p}: {}",
                node_id(n),
                fence_view(n, p).await
            );
        }
    }
    for p in 1..3u64 {
        let leader = survivors_leader(&alive, p).await;
        let refused = propose_at(leader, p, create(held), FAR_FUTURE).await;
        assert!(
            matches!(&refused, Some((503, d)) if d.contains("delet")),
            "no lapse after failover on p{p}: {refused:?}"
        );
    }

    // Only the logged abort lifts it: the new partition-0 leader's recovery
    // pass (also on the background tick in production) logs it.
    drop(pipelines);
    let mut settled = false;
    for _ in 0..200 {
        let p0 = survivors_leader(&alive, 0).await;
        p0.reconcile_resource_deletion_attempts().await;
        if held_attempt(p0, 0, held).await.is_none() {
            settled = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(settled, "the new leader aborts the orphaned attempt");
    for p in 0..3u64 {
        for n in &alive {
            let mut lifted = false;
            for _ in 0..1500 {
                if held_attempt(n, p, held).await.is_none() {
                    lifted = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(
                lifted,
                "node {} p{p}: {}",
                node_id(n),
                fence_view(n, p).await
            );
        }
    }
    // The lift on partition 0 was the attempt's abort: its deciding entry is
    // refused now, and no tombstone was written.
    let p0 = survivors_leader(&alive, 0).await;
    let decide_attempt = Command::DeleteResource {
        resource_key: held,
        distributed: None,
        attempt,
        delete_history: false,
        drain: true,
    };
    assert!(
        propose_at(p0, 0, decide_attempt, FAR_FUTURE)
            .await
            .is_some(),
        "an aborted attempt never decides: {}",
        fence_view(p0, 0).await
    );
    for p in 0..3u64 {
        assert!(
            !fence_view(p0, p)
                .await
                .contains(&format!("{held}: Process")),
            "nothing was deleted: {}",
            fence_view(p0, p).await
        );
    }

    rejoin(nodes, dead).await;
    await_agreed_leaders(&nodes).await;
    await_unfenced(nodes, held).await;
    assert_replicas_agree(nodes).await;
    shutdown(nodes, handles).await;
}

/// #2509: the owner is killed WHILE a real deletion runs (at whatever step it
/// has reached). Whatever committed, the cluster resolves the attempt through
/// the log only: once the owner rejoins, every replica either holds the
/// tombstone or no fence, every replica agrees, and a retried deletion
/// completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "nightly: RF=3 cluster, too heavy for the PR runner"]
async fn rf3_owner_killed_mid_delete_resolves_through_the_log() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let fast = definition_key(&n0, "fence-fast").await;
    let owner = leader_node(nodes, 0);
    let dead = node_id(owner) as usize;
    let running = {
        let owner = owner.clone();
        tokio::spawn(async move { owner.delete_resource_local(fast, None, false).await })
    };
    // Synchronise the cut with the deletion's COMMITTED attempt (not a
    // sleep): wait until partition 0 has applied the attempt's begin, then
    // kill the owner. The deterministic "fences committed, decision not"
    // pause is pinned by
    // `rf3_owner_killed_after_fence_commit_fence_survives_until_logged_abort`;
    // this test sweeps whatever step the real pipeline reached after begin.
    // Bounded by time, not by a yield count: a slow runner fails loudly here
    // instead of falling through to an unsynchronised cut.
    let original = tokio::time::timeout(REPLY_BOUND, async {
        loop {
            if let Some(a) = held_attempt(owner, 0, fast).await {
                return Some(a);
            }
            if running.is_finished() {
                return None;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("partition 0 shows the attempt's begin, or the deletion finishes, in bounded time");
    cut(nodes, dead).await;
    let answered = tokio::time::timeout(REPLY_BOUND * 2, running)
        .await
        .expect("the cut owner answers in bounded time")
        .expect("deletion task");
    let alive: Vec<&ServerImpl> = (0..3).filter(|i| *i != dead).map(|i| nodes[i]).collect();
    await_agreed_leaders(&alive).await;

    rejoin(nodes, dead).await;
    await_agreed_leaders(&nodes).await;
    // The ORIGINAL attempt is resolved through the log before any fresh
    // deletion is issued: either it decided (tombstone) or partition 0's
    // leader logs its abort (the fence no longer holds that attempt).
    if let Some(original) = original {
        let mut resolved = false;
        for _ in 0..200 {
            let p0 = leader_node(nodes, 0);
            p0.reconcile_resource_deletion_attempts().await;
            if fence_view(p0, 0)
                .await
                .contains(&format!("{fast}: Process"))
                || held_attempt(p0, 0, fast).await != Some(original)
            {
                resolved = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            resolved,
            "the interrupted attempt {original} is resolved after the rejoin: {}",
            fence_view(leader_node(nodes, 0), 0).await
        );
    } else {
        // The deletion finished before partition 0 showed its begin, so it
        // must have decided: the tombstone is logged. Never a silent pass.
        assert!(
            answered.is_ok(),
            "a deletion that finished before its begin was observed must have succeeded: {answered:?}"
        );
        let view = fence_view(leader_node(nodes, 0), 0).await;
        assert!(
            view.contains(&format!("{fast}: Process")),
            "the decided deletion's tombstone is logged: {view}"
        );
    }
    if answered.is_err() {
        // Not known to be decided: retry until the tombstone is logged (the
        // cut may have landed after the decision committed).
        let mut tombstoned = false;
        for _ in 0..60 {
            let p0 = leader_node(nodes, 0);
            if fence_view(p0, 0)
                .await
                .contains(&format!("{fast}: Process"))
                || p0.delete_resource_local(fast, None, false).await.is_ok()
            {
                tombstoned = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        assert!(tombstoned, "the deletion completes after the owner rejoins");
    }
    // Every replica of every partition: the tombstone and no fence.
    for p in 0..3u64 {
        for n in nodes {
            let mut done = false;
            for _ in 0..1500 {
                let v = fence_view(n, p).await;
                if held_attempt(n, p, fast).await.is_none()
                    && v.contains(&format!("{fast}: Process"))
                {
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

async fn released_attempt(node: &ServerImpl, p: u64, definition: Key) -> u64 {
    node.engine_handle_for(p)
        .expect("replica engine exists")
        .with(move |j| {
            j.engine()
                .state()
                .deletion_fence_released_attempt(definition)
        })
        .await
}

/// #2432: the attempt's deciding `DeleteResource` commits on partition 0's
/// NEW leader while the owner is cut off, so the owner never sees it: its
/// replica has no tombstone. A missing local tombstone is not proof the
/// decision failed. When the owner rejoins and settles the attempt as if the
/// decision had failed, the abort is decided where it is ordered, after the
/// decision in partition 0's log: it releases nothing and queues no
/// release, so no partition's fence is ever lifted without the deletion.
/// Creation stays refused throughout, and every partition ends with the
/// tombstone (delivered from the decision's durable outbox), never with a
/// lifted fence and a live definition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "nightly: RF=3 cluster, too heavy for the PR runner"]
async fn rf3_decision_committed_on_new_leader_is_never_released_by_a_late_abort() {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;
    let pipelines = hold_pipelines(nodes).await;
    let owner = leader_node(nodes, 0);
    assert!(propose_at(owner, 0, begin(held), 1).await.is_none());
    let attempt = held_attempt(owner, 0, held).await.expect("attempt opened");
    for p in 1..3u64 {
        assert!(
            propose_at(leader_node(nodes, p), p, fence(held, attempt), 1)
                .await
                .is_none()
        );
    }
    applied_barrier(&nodes).await;

    // The owner is cut off before it decides; the survivors' new partition-0
    // leader commits the attempt's deciding entry.
    let dead = node_id(owner) as usize;
    cut(nodes, dead).await;
    let alive: Vec<&ServerImpl> = (0..3).filter(|i| *i != dead).map(|i| nodes[i]).collect();
    let p0 = survivors_leader(&alive, 0).await;
    let decide_attempt = Command::DeleteResource {
        resource_key: held,
        distributed: None,
        attempt,
        delete_history: false,
        drain: true,
    };
    assert_eq!(
        propose_at(p0, 0, decide_attempt, FAR_FUTURE).await,
        None,
        "the deciding entry commits on the new leader"
    );
    let owner = nodes[dead];
    assert!(
        !fence_view(owner, 0)
            .await
            .contains(&format!("{held}: Process")),
        "the cut owner has no local tombstone: {}",
        fence_view(owner, 0).await
    );

    // The owner rejoins and settles the attempt as if its decision failed:
    // it logs the abort through partition 0's current leader.
    rejoin(nodes, dead).await;
    await_agreed_leaders(&nodes).await;
    let abort = Command::FenceResourceDeletion {
        resource_key: held,
        release: true,
        attempt,
        drain: true,
    };
    assert_eq!(
        propose_at(leader_node(nodes, 0), 0, abort, FAR_FUTURE).await,
        None
    );
    applied_barrier(&nodes).await;
    for n in nodes {
        let view = fence_view(n, 0).await;
        assert!(
            view.contains(&format!("{held}: Process")),
            "node {} p0 holds the tombstone: {view}",
            node_id(n)
        );
        assert!(
            released_attempt(n, 0, held).await < attempt,
            "the late abort released nothing on p0: {view}"
        );
        for p in 1..3u64 {
            // Nothing was delivered yet (the pipelines are held, so the
            // outbox is not drained): the fence is still held there.
            if !fence_view(n, p).await.contains(&format!("{held}: Process")) {
                assert_eq!(
                    held_attempt(n, p, held).await,
                    Some(attempt),
                    "node {} p{p} keeps the fence until the tombstone: {}",
                    node_id(n),
                    fence_view(n, p).await
                );
            }
        }
    }
    for p in 1..3u64 {
        let refused = propose_at(leader_node(nodes, p), p, create(held), FAR_FUTURE).await;
        assert!(refused.is_some(), "no creation on p{p}: {refused:?}");
    }

    // The decision's durable outbox delivers the tombstone everywhere.
    drop(pipelines);
    for p in 1..3u64 {
        for n in nodes {
            let mut done = false;
            for _ in 0..1500 {
                leader_node(nodes, 0)
                    .reconcile_resource_deletion_attempts()
                    .await;
                if fence_view(n, p).await.contains(&format!("{held}: Process"))
                    && held_attempt(n, p, held).await.is_none()
                {
                    done = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(done, "node {} p{p}: {}", node_id(n), fence_view(n, p).await);
        }
    }
    for p in 1..3u64 {
        let refused = propose_at(leader_node(nodes, p), p, create(held), FAR_FUTURE).await;
        assert!(
            refused.is_some(),
            "the deleted definition starts nothing on p{p}: {refused:?}"
        );
    }
    assert_replicas_agree(nodes).await;
    shutdown(nodes, handles).await;
}

/// How partition 0 decided the attempt before its leader was lost.
#[derive(Clone, Copy, Debug)]
enum Outcome {
    /// The attempt's abort is logged: the deletion rolls back.
    RolledBack,
    /// The attempt's deciding `DeleteResource` is logged: it completes.
    Completed,
}

/// Number of owed cross-partition deliveries partition 0's replica on `node`
/// holds for `definition` in its durable release outbox.
async fn owed_deliveries(node: &ServerImpl, definition: Key) -> usize {
    node.engine_handle_for(0)
        .expect("RF3 hosts partition 0 everywhere")
        .with(move |j| {
            j.engine()
                .state()
                .deletion_release_outbox
                .get(&definition)
                .map_or(0, |targets| targets.len())
        })
        .await
}

async fn tombstoned(node: &ServerImpl, p: u64, definition: Key) -> bool {
    node.engine_handle_for(p)
        .expect("replica engine exists")
        .with(move |j| {
            j.engine()
                .state()
                .deleted_resources
                .contains_key(&definition)
        })
        .await
}

/// #2434: partition 0's leader DECIDES the attempt (abort or deletion) and is
/// lost before the decision reaches the other partitions: their fences are
/// set and the release/tombstone is owed only in partition 0's durable
/// outbox. Every surviving replica keeps the fence and their new leaders
/// refuse creation at any log time; the new partition-0 leader re-delivers
/// the owed outcome from the replicated outbox (cross-partition recovery
/// without the old leader); the deletion ends cleanly (rolled back: fences
/// lifted, nothing deleted, creation proceeds; completed: tombstone on every
/// partition, no fence, creation refused); the old leader rejoins agreeing.
///
/// Deterministic: the RF3 harness runs no background drain or reconcile
/// loop, and every node's pipeline and release drain are held until the
/// test hands recovery to the new leader explicitly.
async fn leader_lost_after_decision_before_delivery(outcome: Outcome) {
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;
    let pipelines = hold_pipelines(nodes).await;
    let mut drains = Vec::new();
    for n in nodes {
        drains.push(n.release_drain.clone().lock_owned().await);
    }
    let owner = leader_node(nodes, 0);
    assert!(propose_at(owner, 0, begin(held), 1).await.is_none());
    let attempt = held_attempt(owner, 0, held).await.expect("attempt opened");
    for p in 1..3u64 {
        assert!(
            propose_at(leader_node(nodes, p), p, fence(held, attempt), 1)
                .await
                .is_none()
        );
    }
    let decision = match outcome {
        Outcome::RolledBack => Command::FenceResourceDeletion {
            resource_key: held,
            release: true,
            attempt,
            drain: true,
        },
        Outcome::Completed => Command::DeleteResource {
            resource_key: held,
            distributed: None,
            attempt,
            delete_history: false,
            drain: true,
        },
    };
    assert_eq!(propose_at(owner, 0, decision, 1).await, None, "{outcome:?}");
    applied_barrier(&nodes).await;
    for n in nodes {
        assert!(
            owed_deliveries(n, held).await >= 2,
            "{outcome:?}: node {} p0 owes partitions 1 and 2: {}",
            node_id(n),
            fence_view(n, 0).await
        );
        for p in 1..3u64 {
            assert_eq!(held_attempt(n, p, held).await, Some(attempt));
            assert!(!tombstoned(n, p, held).await);
        }
    }

    // Leader loss mid-deletion: decided on partition 0, not yet delivered.
    let dead = node_id(owner) as usize;
    cut(nodes, dead).await;
    let alive: Vec<&ServerImpl> = (0..3).filter(|i| *i != dead).map(|i| nodes[i]).collect();
    await_agreed_leaders(&alive).await;
    for p in 1..3u64 {
        for n in &alive {
            assert_eq!(
                held_attempt(n, p, held).await,
                Some(attempt),
                "{outcome:?}: the fence survives the failover: node {} p{p}: {}",
                node_id(n),
                fence_view(n, p).await
            );
        }
        let leader = survivors_leader(&alive, p).await;
        let refused = propose_at(leader, p, create(held), FAR_FUTURE).await;
        assert!(
            matches!(&refused, Some((503, d)) if d.contains("delet")),
            "{outcome:?}: the new leader keeps the fence on p{p}: {refused:?}"
        );
    }

    // Cross-partition recovery by the NEW partition-0 leader alone.
    let p0 = survivors_leader(&alive, 0).await;
    assert_ne!(node_id(p0) as usize, dead);
    drop(drains);
    drop(pipelines);
    let mut delivered = false;
    for _ in 0..200 {
        let p0 = survivors_leader(&alive, 0).await;
        p0.reconcile_resource_deletion_attempts().await;
        if owed_deliveries(p0, held).await == 0 {
            delivered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        delivered,
        "{outcome:?}: the new leader delivers the owed outcome: {}",
        fence_view(p0, 0).await
    );
    applied_barrier(&alive).await;
    for p in 1..3u64 {
        for n in &alive {
            assert_eq!(
                held_attempt(n, p, held).await,
                None,
                "{outcome:?}: node {} p{p}: {}",
                node_id(n),
                fence_view(n, p).await
            );
            assert_eq!(
                tombstoned(n, p, held).await,
                matches!(outcome, Outcome::Completed),
                "{outcome:?}: node {} p{p}: {}",
                node_id(n),
                fence_view(n, p).await
            );
        }
        let leader = survivors_leader(&alive, p).await;
        let created = propose_at(leader, p, create(held), FAR_FUTURE).await;
        match outcome {
            Outcome::RolledBack => assert!(created.is_none(), "rolled back: p{p}: {created:?}"),
            Outcome::Completed => assert!(created.is_some(), "deleted: p{p} starts nothing"),
        }
    }

    // The old leader rejoins and converges on the logged history.
    rejoin(nodes, dead).await;
    await_agreed_leaders(&nodes).await;
    await_unfenced(nodes, held).await;
    assert_replicas_agree(nodes).await;
    for n in nodes {
        for p in 0..3u64 {
            assert_eq!(
                tombstoned(n, p, held).await,
                matches!(outcome, Outcome::Completed),
                "{outcome:?}: node {} p{p}: {}",
                node_id(n),
                fence_view(n, p).await
            );
        }
    }
    shutdown(nodes, handles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "nightly: RF=3 cluster, too heavy for the PR runner"]
async fn rf3_leader_lost_after_abort_before_release_new_leader_rolls_back() {
    leader_lost_after_decision_before_delivery(Outcome::RolledBack).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "nightly: RF=3 cluster, too heavy for the PR runner"]
async fn rf3_leader_lost_after_decision_before_tombstone_new_leader_completes() {
    leader_lost_after_decision_before_delivery(Outcome::Completed).await;
}

/// #3209 review: a public repeat of a draining deletion answers success
/// only after a quorum read on partition 0 (a new leader's local draining
/// state may be stale). When the read barrier fails the repeat is a
/// retryable 503, never a 200; once it succeeds the repeat is idempotent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_draining_repeat_requires_a_quorum_read() {
    use std::sync::atomic::Ordering;
    let (n0, n1, n2, handles) = boot().await;
    let nodes = [&n0, &n1, &n2];
    let held = definition_key(&n0, "fence-held").await;
    let owner = leader_node(nodes, 0);
    assert!(propose_at(owner, 0, create(held), 1).await.is_none());
    applied_barrier(&nodes).await;
    owner
        .delete_resource_local(held, None, false)
        .await
        .expect("the deletion drains behind the live instance");
    owner
        .fail_reconcile_barrier_for_test
        .store(true, Ordering::SeqCst);
    let err = owner
        .delete_resource_local(held, None, false)
        .await
        .expect_err("an unconfirmed draining repeat must not succeed");
    assert_eq!(err.0, 503, "retryable: {err:?}");
    owner
        .fail_reconcile_barrier_for_test
        .store(false, Ordering::SeqCst);
    assert_eq!(
        owner
            .delete_resource_local(held, None, false)
            .await
            .expect("the confirmed repeat is idempotent"),
        nanobpmn_engine_core::DeletedResourceKind::Process
    );
    shutdown(nodes, handles).await;
}
