//! #4661: the console's one-click "Resolve incident" on a `JobNoRetries`
//! incident, sent to a node that does not own the instance's partition. Only
//! the owner projects the partition, so the parked job must be found through
//! the owner, not the gateway's local read model.

use super::engine_enforcement_rf3::{console_action, instance_with_incident};
use super::rf3_harness::{applied_barrier, await_agreed_leaders, shutdown};
use super::*;

#[cfg(feature = "console")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_console_resolves_job_exhaustion_incident_from_a_non_owner() {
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
    applied_barrier(&nodes).await;

    // The job failed with 0 retries on node 0, which owns and leads it.
    let (instance, _job, incident) = instance_with_incident(&n0).await;
    assert!(
        n1.store.incident(incident).is_none(),
        "node 1 does not project it"
    );

    let path = format!("/instances/{instance}/incidents/{incident}/resolution");
    let answer = console_action(&n1, "POST", &path, None).await;
    assert_eq!(answer, (204, String::new()), "POST {path} through node 1");

    shutdown(nodes, handles).await;
}
