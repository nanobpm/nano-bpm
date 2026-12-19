//! #3522: a deferred `deleteHistory` cleanup (#3407) keeps the deletion
//! request's `operationReference` (#3480) across a partition 0 leader
//! failover on a REAL RF=3 Raft cluster. The reference is replicated state
//! (`HistoryCleanupDeferral` applied on every replica), so the NEW leader
//! drives the history batch and the completion with the original reference,
//! without the client resubmitting the request. Nodes go "down" by a
//! symmetric network cut (see `rf3_harness`).

use super::rf3_harness::{
    applied_barrier, await_agreed_leaders, cut, leader_view, node_id, rejoin, shutdown,
};
use super::*;

const DELETE_REF: i64 = 0x0035_2201;

/// A process whose instances park on a job, so a created instance stays live
/// and the `deleteHistory` deletion drains (and defers its cleanup).
fn held_process() -> ProcessDefinition {
    ProcessBuilder::new("defer-held")
        .start_event("s")
        .service_task("w", "defer-work")
        .end_event("e")
        .connect("s", "w")
        .connect("w", "e")
        .build()
        .expect("valid process")
}

fn leader_of<'a>(alive: &[&'a ServerImpl], p: u64) -> &'a ServerImpl {
    let l = leader_view(alive[0], p).expect("partition has a leader");
    alive
        .iter()
        .copied()
        .find(|n| node_id(n) as u64 == l)
        .expect("leader is alive")
}

/// Partition 0's deferred cleanups on `node`'s replica: (pending, ready,
/// the reference persisted for `definition`).
async fn deferral_view(node: &ServerImpl, definition: Key) -> (Vec<Key>, Vec<Key>, Option<i64>) {
    node.engine_handle_for(0)
        .expect("RF3 hosts partition 0 everywhere")
        .with(move |j| {
            let s = j.engine().state();
            (
                s.deferred_history_cleanups.iter().copied().collect(),
                s.deferred_history_cleanups_ready(),
                s.deferred_history_cleanup_reference(definition),
            )
        })
        .await
}

fn journal_records(root: &std::path::Path, node: u32) -> Vec<nanobpmn_engine_core::Record> {
    std::fs::read_dir(root.join(format!("node{node}")))
        .expect("read journal dir")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
        })
        .flat_map(|p| seglog::read_segment_records(&p).expect("read segment"))
        .collect()
}

/// Defers a `deleteHistory` cleanup carrying `DELETE_REF` on partition 0's
/// leader, lets its drain finish everywhere while holding the batch back,
/// then fails the partition 0 leader over BEFORE the cleanup runs. The new
/// leader alone (no client retry) runs the cleanup; its
/// `ProcessInstanceHistoryDeleted` records and the completing
/// `HistoryCleanupDeferral` carry the original reference. The old leader
/// rejoins as a follower first, because the history listing needs every
/// node's read model (it fails closed on an unreachable peer).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
/// Known failure: excluded from the nightly filter in
/// `.github/workflows/rf3-cluster-nightly.yml` until
/// https://github.com/nanobpm/nano-bpm/issues/3529 is fixed; enable it there
/// in the PR that fixes #3529.
#[ignore = "known failure until #3529; nightly: RF=3 cluster, too heavy for the PR runner"]
async fn rf3_deferred_history_cleanup_keeps_operation_reference_across_failover() {
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-3522-deferred-failover-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        vec![held_process()],
        Some(root.clone()),
        Node2Binary::Current,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    // Every partition led by its router owner: the deletion's history
    // preflight lists every node's history behind
    // `owned_partitions_raft_fence` (#3529).
    for p in 0..3u64 {
        rf3_transfer_leadership(nodes, p, p as usize).await;
    }
    applied_barrier(&nodes).await;

    let owner = leader_of(&nodes, 0);
    let def = owner
        .engine_handle_for(0)
        .expect("partition 0 is local")
        .with(|j| j.engine().state().processes["defer-held"].key)
        .await;
    // The live instance on partition 0, so its history deletion is journaled
    // by partition 0's (new) leader.
    let live = owner
        .raft_registry()
        .get(0)
        .expect("owner hosts partition 0")
        .propose_result(
            Command::CreateInstance {
                process_id: String::new(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: Some(def),
                version: None,
            },
            1,
        )
        .await
        .expect("create commits")
        .events
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { .. } => e.instance_key(),
            _ => None,
        })
        .expect("instance created");
    applied_barrier(&nodes).await;

    owner
        .delete_resource_local(def, Some(DELETE_REF), true)
        .await
        .expect("the deleteHistory deletion drains behind the live instance");
    // Hold the batch back on the old leader: the cleanup must run only
    // after the failover.
    owner
        .deferred_history_cleanups_in_flight
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(def);
    assert!(matches!(
        owner.cancel_instance_core(live, None).await,
        CancelInstanceOutcome::Canceled
    ));
    let mut ready = false;
    for _ in 0..500 {
        owner.drain_resource_deletion_release_outbox().await;
        owner.resource_deletion_reconcile_tick().await;
        if deferral_view(owner, def).await.1 == vec![def] {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        ready,
        "the drain finalizes: {:?}",
        deferral_view(owner, def).await
    );
    applied_barrier(&nodes).await;
    for n in nodes {
        assert_eq!(
            deferral_view(n, def).await,
            (vec![def], vec![def], Some(DELETE_REF)),
            "node {} replicates the pending deferral with its reference",
            node_id(n)
        );
    }

    // Fail the partition 0 leader over before the cleanup completes.
    let dead = node_id(owner) as usize;
    cut(nodes, dead).await;
    let alive: Vec<&ServerImpl> = (0..3).filter(|i| *i != dead).map(|i| nodes[i]).collect();
    await_agreed_leaders(&alive).await;
    assert_ne!(node_id(leader_of(&alive, 0)) as usize, dead);
    // The old leader rejoins as a follower: the history listing fans out to
    // every node's read model and fails closed while one is unreachable, so
    // the cleanup only runs once the cluster is whole again. Partition 0
    // stays on its NEW leader; the cleanup runs there, from the replicated
    // deferral alone.
    let new_leader_id = node_id(leader_of(&alive, 0));
    rejoin(nodes, dead).await;
    await_agreed_leaders(&nodes).await;
    rf3_transfer_leadership(nodes, 0, new_leader_id as usize).await;

    // The new leader alone drives the cleanup; nobody resubmits.
    let mut done = false;
    for _ in 0..1000 {
        let p0 = leader_of(&nodes, 0);
        p0.drain_resource_deletion_release_outbox().await;
        p0.resource_deletion_reconcile_tick().await;
        if deferral_view(p0, def).await.0.is_empty() {
            done = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let p0 = leader_of(&nodes, 0);
    assert_eq!(node_id(p0), new_leader_id, "the new leader ran the cleanup");
    assert!(
        done,
        "the new leader completes the cleanup: {:?}",
        deferral_view(p0, def).await
    );
    // The completion is proposed by a detached task that releases the
    // in-flight marker only after its durable write returned.
    let mut released = false;
    for _ in 0..500 {
        if !p0
            .deferred_history_cleanups_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&def)
        {
            released = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(released, "the completion write returns");
    applied_barrier(&nodes).await;

    // Only each node's statically owned partition is disk-backed: the new
    // leader's partition-0 journal is in memory. Read the ORIGINAL owner's
    // persisted partition-0 copy, which replicated the new leader's records
    // (the applied barrier above covers it, since it rejoined).
    let records = journal_records(&root, dead as u32);
    let completions: Vec<&nanobpmn_engine_core::Record> = records
        .iter()
        .filter(|r| {
            matches!(&r.event, Event::HistoryCleanupDeferral { resource_key, pending: false, .. } if *resource_key == def)
        })
        .collect();
    assert!(
        !completions.is_empty(),
        "the original owner's persisted copy holds the new leader's completion"
    );
    assert!(
        completions
            .iter()
            .all(|r| r.operation_reference == Some(DELETE_REF)),
        "the completion carries the original reference: {completions:?}"
    );
    let history: Vec<Option<i64>> = records
        .iter()
        .filter(|r| {
            matches!(&r.event, Event::ProcessInstanceHistoryDeleted { instance_key } if *instance_key == live)
        })
        .map(|r| r.operation_reference)
        .collect();
    assert!(
        !history.is_empty(),
        "the original owner's persisted copy holds the new leader's history deletion"
    );
    assert!(
        history.iter().all(|r| *r == Some(DELETE_REF)),
        "the deferred history batch carries the original reference: {history:?}"
    );

    shutdown(nodes, handles).await;
    let _ = std::fs::remove_dir_all(&root);
}
