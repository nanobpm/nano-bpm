//! #3385 / #3531: cluster-wide usage metrics (#3278, #3357) on a REAL RF=3
//! Raft cluster, including its rolling-upgrade boundary.
//!
//! - **aggregation across owners**: root instances started on partitions led
//!   by three different nodes are all counted once by `getUsageMetrics`, from
//!   whichever node serves the request (no replica is counted twice);
//! - **distinct assignees cluster-wide**: the same assignee on partitions of
//!   different owners counts once;
//! - **`assigned_at` across group members**: with every member upgraded an
//!   explicit assignment is stamped and every replica's ledger counts it;
//! - **mixed-version group**: a member that does not advertise
//!   `usage-metrics-v1` makes the request fail closed (500), never a partial
//!   count; and assignments are journalled in the legacy, timestamp-free
//!   shape (whichever member leads), which every replica flags as incomplete.

use nanobpmn_engine_core::UserTaskProps;

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, shutdown};
use super::*;

/// A process whose user task is created unassigned (assigned by command).
fn open_process() -> ProcessDefinition {
    ProcessBuilder::new("usage-open")
        .start_event("start")
        .user_task("review")
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .expect("valid user-task process")
}

/// The process whose user task is created assigned to `assignee`, so each
/// started instance records one timed assignee in the usage ledger.
fn assigned_process(assignee: &str) -> ProcessDefinition {
    ProcessBuilder::new(format!("usage-{assignee}"))
        .start_event("start")
        .user_task_with(
            "review",
            UserTaskProps {
                assignee: Some(assignee.to_string()),
                candidate_groups: None,
                candidate_users: None,
                due_date: None,
                follow_up_date: None,
                priority: None,
                form_id: None,
                form_binding_type: nanobpmn_engine_core::BindingType::Latest,
                form_version_tag: None,
                external_form_reference: None,
            },
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .expect("valid user-task process")
}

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
        // A legacy member answers no capability, so lenient completion must
        // not wait on the gate.
        legacy.then_some(ActivationPolicy::Always),
        None,
        vec![
            assigned_process("ann"),
            assigned_process("bob"),
            open_process(),
        ],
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

/// Commits one `process_id` instance on partition `p` through its leader,
/// retrying until the boot deployment has reached `p`'s log.
async fn start_on(leader: &ServerImpl, p: u64, process_id: &str) -> Vec<Event> {
    let part = leader.raft_registry().get(p).expect("leader hosts p");
    for _ in 0..500 {
        let item = part
            .propose_result(Command::create_instance(process_id), now_millis())
            .await
            .expect("create commits");
        if item.error.is_none() {
            return Arc::unwrap_or_clone(item.events);
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("create of {process_id} on p{p} never resolved the deployment");
}

/// Starts a `usage-open` instance on `p` and assigns its task to `assignee`
/// through `p`'s leader, returning the journalled `assigned_at`.
async fn assign_on(leader: &ServerImpl, p: u64, assignee: &str) -> u64 {
    let task = start_on(leader, p, "usage-open")
        .await
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
            _ => None,
        })
        .expect("the instance parks a user task");
    let part = leader.raft_registry().get(p).expect("leader hosts p");
    let item = part
        .propose_result(Command::assign_user_task(task, assignee), now_millis())
        .await
        .expect("assignment commits");
    assert!(item.error.is_none(), "{:?}", item.error);
    item.events
        .iter()
        .find_map(|e| match e {
            Event::UserTaskAssigned { assigned_at, .. } => Some(*assigned_at),
            _ => None,
        })
        .expect("the assignment is journalled")
}

/// `(assignee counted, window incomplete)` of partition `p`'s usage ledger
/// on `node`'s replica.
async fn replica_ledger(node: &ServerImpl, p: u64, assignee: &str) -> (bool, bool) {
    let assignee = assignee.to_string();
    node.engine_handle_for(p)
        .expect("replica engine for p")
        .with(move |j| {
            let totals = j.state().usage.totals(0, u64::MAX - 1);
            (
                totals.overall().assignees.contains(&assignee),
                totals.incomplete,
            )
        })
        .await
}

async fn usage(node: &ServerImpl) -> apis::system::GetUsageMetricsResponse {
    node.get_usage_metrics_impl(&models::GetUsageMetricsQueryParams {
        start_time: "2000-01-01T00:00:00Z".parse().expect("start"),
        end_time: "2999-01-01T00:00:00Z".parse().expect("end"),
        tenant_id: None,
        with_tenants: Some(true),
    })
    .await
    .expect("handler returns a response")
}

/// Instances on partitions owned by three different nodes are each counted
/// exactly once, from every gateway, and an assignee seen on several owners'
/// partitions is counted once cluster-wide.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_metrics_aggregate_across_owners_and_dedupe_assignees() {
    use apis::system::GetUsageMetricsResponse as Resp;
    let (n0, n1, n2, handles) = boot(Node2Binary::Current).await;
    let nodes = [&n0, &n1, &n2];
    // `ann` on every partition (three owners), `bob` on partition 1 only.
    for (p, leader) in nodes.iter().enumerate() {
        start_on(leader, p as u64, "usage-ann").await;
    }
    start_on(&n1, 1, "usage-bob").await;
    // An explicit assignment on node 2's partition is stamped with its
    // instant (every member advertises the capability), and every replica
    // of the group places it in the ledger identically.
    assert_ne!(
        assign_on(&n2, 2, "carol").await,
        0,
        "assigned_at is stamped"
    );
    applied_barrier(&nodes).await;
    for n in nodes {
        assert_eq!(
            replica_ledger(n, 2, "carol").await,
            (true, false),
            "every replica counts the timed assignment"
        );
    }

    for gateway in nodes {
        match usage(gateway).await {
            Resp::Status200_TheUsageMetricsSearchResult(r) => {
                assert_eq!(r.process_instances, 5, "every owner's starts, once: {r:?}");
                assert_eq!(r.assignees, 3, "ann counts once cluster-wide: {r:?}");
                assert_eq!(r.decision_instances, 0);
                assert_eq!(r.tenants["<default>"].process_instances, 5);
                assert_eq!(r.tenants["<default>"].assignees, 3);
                // #4426: a genuinely new cluster's ledgers saw every usage,
                // so the window is exact and unflagged.
                assert_eq!(r.incomplete, None, "a new cluster is complete: {r:?}");
                assert_eq!(r.coverage_start_time, None);
            }
            other => panic!("expected 200, got {other:?}"),
        }
    }

    shutdown(nodes, handles).await;
}

/// A member without `usage-metrics-v1` (a previous release mid rolling
/// upgrade) cannot report its partitions' usage, so the request fails closed
/// with a 500 rather than answering the upgraded members' partial count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_metrics_fail_closed_while_a_member_lacks_the_capability() {
    use apis::system::GetUsageMetricsResponse as Resp;
    let (n0, n1, n2, handles) = boot(Node2Binary::Withholding(&[
        nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS,
    ]))
    .await;
    let nodes = [&n0, &n1, &n2];
    start_on(&n0, 0, "usage-ann").await;
    // Until every member advertises the capability, an assignment — led by
    // an upgraded node or by the legacy one — is journalled in the previous
    // release's timestamp-free shape, so the legacy member can apply it, and
    // every replica flags its ledger incomplete instead of misplacing it.
    for (p, leader) in [(0u64, &n0), (2, &n2)] {
        assert_eq!(assign_on(leader, p, "dave").await, 0, "p{p}: legacy shape");
    }
    applied_barrier(&nodes).await;
    for n in nodes {
        for p in [0u64, 2] {
            assert_eq!(
                replica_ledger(n, p, "dave").await,
                (false, true),
                "p{p}: an untimed assignment is unaccounted usage"
            );
        }
    }

    for gateway in [&n0, &n1] {
        match usage(gateway).await {
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p) => {
                let detail = format!("{p:?}");
                assert!(detail.contains("peer 2"), "names the legacy peer: {detail}");
            }
            other => panic!("expected 500, got {other:?}"),
        }
    }

    shutdown(nodes, handles).await;
}

/// #4426: models a member whose partitions were written by a release
/// without the usage ledger (v0.25): every replica of every partition is
/// re-installed from its own snapshot with the `usage` field (and the
/// activation latch, which a pre-ledger release never recorded) removed from
/// the serialized state, exactly as a pre-ledger release writes it.
async fn reinstall_as_pre_ledger(nodes: &[&ServerImpl]) {
    for node in nodes {
        for p in 0..3u64 {
            node.engine_handle_for(p)
                .expect("replica engine for p")
                .with(|j| {
                    let mut snapshot = j.engine_snapshot();
                    let mut state = serde_json::to_value(&snapshot.state).expect("state encodes");
                    let obj = state.as_object_mut().expect("state is an object");
                    obj.remove("usage")
                        .expect("the current release serializes a ledger");
                    obj.remove("activated_capabilities");
                    snapshot.state = serde_json::from_value(state).expect("state decodes");
                    j.restore_engine_from_snapshot(snapshot)
                        .expect("pre-ledger snapshot installs");
                })
                .await;
        }
    }
}

async fn usage_since(
    node: &ServerImpl,
    start: chrono::DateTime<chrono::Utc>,
) -> apis::system::GetUsageMetricsResponse {
    node.get_usage_metrics_impl(&models::GetUsageMetricsQueryParams {
        start_time: start,
        end_time: "2999-01-01T00:00:00Z".parse().expect("end"),
        tenant_id: None,
        with_tenants: Some(true),
    })
    .await
    .expect("handler returns a response")
}

/// #4426: after a rolling upgrade from a pre-ledger release, usage made
/// before activation is gone from every replica's ledger. The
/// `usage-metrics-v1` activation latch, recorded on every partition (an idle
/// one through the timer tick), bounds each ledger's coverage from
/// replicated data. Every node then answers a window covering the lost
/// history `incomplete` with the same `coverageStartTime`, and a window
/// starting there complete; never a 200 that under-counts while claiming to
/// be complete. Partition 1 receives no usage after activation and must
/// still get a start, or the whole cluster would stay unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_metrics_flag_pre_ledger_history_on_every_node_after_activation() {
    use apis::system::GetUsageMetricsResponse as Resp;
    let (n0, n1, n2, handles) = boot(Node2Binary::Current).await;
    let nodes = [&n0, &n1, &n2];
    // Pre-activation usage on every owner: creations and an assignment.
    for (p, leader) in nodes.iter().enumerate() {
        start_on(leader, p as u64, "usage-ann").await;
    }
    assign_on(&n1, 1, "erin").await;
    applied_barrier(&nodes).await;
    let before_activation = now_millis();
    reinstall_as_pre_ledger(&nodes).await;
    for n in nodes {
        for p in 0..3u64 {
            assert_eq!(
                replica_ledger(n, p, "erin").await,
                (false, true),
                "p{p}: a pre-ledger replica counts nothing and is incomplete"
            );
        }
    }

    // Post-activation usage on partitions 0 and 2 only: a timed assignment
    // and two starts. Partition 1 stays idle.
    start_on(&n0, 0, "usage-bob").await;
    assert_ne!(
        assign_on(&n2, 2, "frank").await,
        0,
        "assigned_at is stamped"
    );

    // Every partition's latch lands (the idle one through the tick) and
    // every node agrees on one bucket-aligned coverage start.
    let history: chrono::DateTime<chrono::Utc> = "2000-01-01T00:00:00Z".parse().expect("start");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let coverage = loop {
        // The production timer tick, which proposes the latch on an idle
        // partition (the harness runs no tick loop of its own).
        for node in nodes {
            for p in 0..3u64 {
                node.tick_partition_via_raft(p, now_millis(), true).await;
            }
        }
        applied_barrier(&nodes).await;
        let mut starts = Vec::new();
        for gateway in nodes {
            match usage_since(gateway, history).await {
                Resp::Status200_TheUsageMetricsSearchResult(r) => {
                    assert_eq!(r.process_instances, 2, "post-activation starts: {r:?}");
                    assert_eq!(r.assignees, 2, "bob and frank: {r:?}");
                    assert_eq!(
                        r.incomplete,
                        Some(true),
                        "never a silent under-count: {r:?}"
                    );
                    starts.push(r.coverage_start_time);
                }
                other => panic!("expected 200, got {other:?}"),
            }
        }
        if let Some(Some(start)) = starts.first().copied()
            && starts.iter().all(|s| *s == Some(start))
        {
            break start;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "every partition, the idle one included, gets a start: {starts:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    let start_ms = coverage.timestamp_millis() as u64;
    assert_eq!(
        start_ms % nanobpmn_engine_core::USAGE_BUCKET_MS,
        0,
        "aligned"
    );
    assert!(
        start_ms > before_activation,
        "after every pre-activation usage: {coverage}"
    );
    for gateway in nodes {
        match usage_since(gateway, coverage).await {
            Resp::Status200_TheUsageMetricsSearchResult(r) => {
                assert_ne!(r.incomplete, Some(true), "complete from the start: {r:?}");
                assert_eq!(r.coverage_start_time, None, "complete: {r:?}");
            }
            other => panic!("expected 200, got {other:?}"),
        }
    }

    shutdown(nodes, handles).await;
}
