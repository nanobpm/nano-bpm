//! #4663: an RF=3 group with one member of the previous release resolves job
//! priorities as that release does, on every replica, and refuses to change
//! one. Once that member upgrades, the partition switches to Camunda's rules
//! on every replica, for the jobs created from then on.

use nano_falcon_protocol::cluster_join::FEATURE_JOB_PRIORITY as JP;

use super::rf3_harness::{applied_barrier, await_agreed_leaders, shutdown};
use super::*;
use crate::rest::JobChanges;

const PROCESS: &str = "job-priority-rf3";

fn process() -> ProcessDefinition {
    ProcessBuilder::new(PROCESS)
        .start_event("s")
        .service_task("work", "job-priority-rf3-work")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .build()
        .expect("valid process")
}

/// Creates a job that declares no priority on partition 0.
async fn create_job(node: &ServerImpl) -> Key {
    let create = Command::create_instance_with(PROCESS, std::collections::BTreeMap::new());
    let RoutedApply::Applied(events) = node.apply_routed_command(0, create, None).await else {
        panic!("the instance is created on partition 0's leader");
    };
    events
        .iter()
        .find_map(|e| match e {
            Event::JobCreated { job_key, .. } => Some(*job_key),
            _ => None,
        })
        .expect("a job")
}

/// The priority of `job` on every member's replica.
async fn priorities(nodes: [&ServerImpl; 3], job: Key) -> Vec<Option<i32>> {
    applied_barrier(&nodes).await;
    let mut out = Vec::new();
    for n in nodes {
        let replica = n.engine_handle_for(0).expect("replica");
        out.push(
            replica
                .with(move |j| j.state().jobs.get(&job).map(|j| j.priority))
                .await,
        );
    }
    out
}

async fn set_priority(node: &ServerImpl, job: Key, priority: i32) -> Result<(), u16> {
    let changes = JobChanges {
        priority: Some(priority),
        ..JobChanges::default()
    };
    node.update_job_core(job, changes, None, None)
        .await
        .map_err(|(status, _)| status)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_member_keeps_the_previous_rules_until_it_upgrades() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        true,
        // A withholding member keeps the cluster-wide gates closed, so
        // lenient completion must not wait on them.
        Some(ActivationPolicy::Always),
        None,
        vec![process()],
        None,
        Node2Binary::Withholding(&[JP]),
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;

    let old = create_job(&n0).await;
    assert_eq!(priorities(nodes, old).await, [Some(50); 3]);
    for n in nodes {
        assert_eq!(set_priority(n, old, 7).await, Err(503));
    }
    assert_eq!(priorities(nodes, old).await, [Some(50); 3]);

    // Node 2 upgrades and re-handshakes.
    n2.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    for (i, n) in nodes.iter().enumerate() {
        for peer in 0..3u32 {
            if peer as usize != i {
                n.peers.fail_node(peer).await;
                n.peers.heal_node(peer).await;
            }
        }
    }
    await_agreed_leaders(&nodes).await;
    // The first proposal after the leader saw every member's support
    // activates the rules, so keep creating jobs until one follows them. Every
    // replica must agree on each of them.
    let mut activated = false;
    for _ in 0..500 {
        let new = create_job(&n0).await;
        let seen = priorities(nodes, new).await;
        activated = seen == [Some(0); 3];
        if activated {
            break;
        }
        assert_eq!(seen, [Some(50); 3]);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(activated, "partition 0 never activated {JP}");

    // A waiting job keeps what it was created with, and can now be changed
    // through any member.
    assert_eq!(priorities(nodes, old).await, [Some(50); 3]);
    for (n, priority) in nodes.into_iter().zip([-1, 7, 1000]) {
        assert_eq!(set_priority(n, old, priority).await, Ok(()));
        assert_eq!(priorities(nodes, old).await, [Some(priority); 3]);
    }

    shutdown(nodes, handles).await;
}
