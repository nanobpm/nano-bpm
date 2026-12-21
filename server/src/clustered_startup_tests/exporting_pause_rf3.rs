//! #3684: end-to-end validation of a HARD exporting pause (#3276/#3392) on a
//! REAL in-process RF=3 Raft cluster, across a leader transfer:
//!
//! - only a partition's static owner projects it into a read model (see
//!   `read_route`), and it keeps projecting what it applies while a peer
//!   leads; so leadership moves AWAY from the owner mid-pause, and the
//!   owner's exporter must keep holding what the new leader commits;
//! - nothing committed during the pause projects;
//! - the compaction watermark (`exported_watermarks`, what `compact_multi`
//!   gates segment deletion on) never moves past the hold while paused, so
//!   compaction cannot outrun it;
//! - after resume every held instance projects, the hold is lifted, and
//!   later writes project behind the released suffix.
//!
//! The node-restart half (a durable journal restarted mid-pause) is
//! `exporting_held_suffix_tests::hard_pause_survives_a_restart_and_resume_exports_everything`.

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, node_id, shutdown};
use super::*;

fn leader_of<'a>(nodes: &[&'a ServerImpl], p: u64) -> &'a ServerImpl {
    let l = leader_view(nodes[0], p).expect("partition has a leader");
    nodes
        .iter()
        .copied()
        .find(|n| node_id(n) as u64 == l)
        .expect("leader is a member")
}

/// Creates one `intake` instance (it parks on a service task, so it stays
/// Active) on partition `p` through its current leader.
async fn create_on(nodes: &[&ServerImpl], p: u64) -> Key {
    let leader = leader_of(nodes, p);
    let def = leader
        .engine_handle_for(p)
        .expect("RF3 hosts every partition")
        .with(|j| j.engine().state().processes["intake"].key)
        .await;
    leader
        .raft_registry()
        .get(p)
        .expect("leader hosts the partition")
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
        .expect("instance created")
}

/// `node`'s compaction watermark for partition `p`.
fn watermark(node: &ServerImpl, p: u64) -> u64 {
    node.store.exported_watermarks(3)[p as usize]
}

/// `node`'s partition-`p` shard.
fn shard(node: &ServerImpl, p: u64) -> Arc<nano_server_storage::readstore::ReadStore> {
    node.store
        .shard_for_partition(p)
        .expect("RF3 projects every partition")
}

async fn eventually(what: &str, mut ok: impl AsyncFnMut() -> bool) {
    for _ in 0..1500 {
        if ok().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for: {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hard_pause_holds_across_a_leader_transfer_and_resume_exports_everything_in_order() {
    use nanobpmn_engine_core::ProcessInstanceState as S;
    const P: u64 = 0;
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        Vec::new(),
        None,
        Node2Binary::Current,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    rf3_transfer_leadership(nodes, P, 0).await;
    applied_barrier(&nodes).await;

    // A pre-pause instance projects everywhere.
    let before = create_on(&nodes, P).await;
    applied_barrier(&nodes).await;
    let owner = &n0;
    eventually("the pre-pause instance projects", async || {
        owner.store.process_instance(before).is_some()
    })
    .await;

    assert!(matches!(
        n1.pause_exporting_impl(&models::PauseExportingQueryParams { soft: None })
            .await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    applied_barrier(&nodes).await;
    // The hold each replica took when the pause took effect.
    eventually("the owner's exporter records the hard pause", async || {
        shard(owner, P).exporting_state().0 == nanobpmn_engine_core::ExportingPhase::Paused
    })
    .await;
    let hold = watermark(owner, P);

    let mut held = Vec::new();
    for _ in 0..5 {
        held.push(create_on(&nodes, P).await);
    }
    // Move the leadership off the owner mid-pause, then keep writing on the
    // new leader: the owner now only applies what node 2 replicates.
    rf3_transfer_leadership(nodes, P, 2).await;
    await_agreed_leaders(&nodes).await;
    assert_eq!(leader_view(&n0, P), Some(2), "node 2 now leads p{P}");
    for _ in 0..5 {
        held.push(create_on(&nodes, P).await);
    }
    applied_barrier(&nodes).await;

    assert!(
        held.iter()
            .all(|k| owner.store.process_instance(*k).is_none()),
        "nothing committed during the hard pause projected"
    );
    assert!(
        watermark(owner, P) <= hold,
        "compaction watermark {} outran the hold {hold}",
        watermark(owner, P)
    );

    assert!(matches!(
        n0.resume_exporting_impl().await,
        Ok(apis::exporting::ResumeExportingResponse::Status204_ExportingWasSuccessfullyResumed)
    ));
    applied_barrier(&nodes).await;
    eventually("every held instance projects Active", async || {
        held.iter().all(|k| {
            owner
                .store
                .process_instance(*k)
                .is_some_and(|r| r.state == S::Active)
        })
    })
    .await;
    assert!(
        watermark(owner, P) > hold,
        "the watermark advances past the hold once resumed"
    );
    assert_eq!(
        shard(owner, P).exporting_state(),
        (nanobpmn_engine_core::ExportingPhase::Exporting, None),
        "resume lifted the hold"
    );
    // Exporting is live again past the released suffix.
    let after = create_on(&nodes, P).await;
    applied_barrier(&nodes).await;
    eventually("a post-resume instance projects", async || {
        owner.store.process_instance(after).is_some()
    })
    .await;
    shutdown(nodes, handles).await;
}
