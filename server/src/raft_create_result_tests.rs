//! #5073: the definition key and version a Raft create answers with are those
//! of the instance it created, even when that instance has already ended and
//! left the engine's state by the time the create is answered.

use apis::process_instance::CreateProcessInstanceResponse as Resp;
use nanobpmn_engine_core::subscription_partition;

use super::*;
use crate::resource_deletion_tests::eventually;

const PROCESS: &str = "ends-at-once";

/// Ends within its own create, but opens (and closes) a message subscription
/// on `correlation_key`'s partition first, which the create routes before it
/// answers.
fn ends_at_once(correlation_key: &str, end: &str) -> ProcessDefinition {
    ProcessBuilder::new(PROCESS)
        .start_event("s")
        .parallel_gateway("fork")
        .message_intermediate_catch_event("wait", "never-sent", format!("\"{correlation_key}\""))
        .end_event("waited")
        .terminate_end_event(end)
        .connect("s", "fork")
        .connect("fork", "wait")
        .connect("wait", "waited")
        .connect("fork", end)
        .build()
        .expect("valid process")
}

async fn deploy(server: &ServerImpl, process: ProcessDefinition) {
    server
        .deploy_resources_locally(
            vec![process],
            &std::collections::HashMap::from([(PROCESS.into(), "p.bpmn".into())]),
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploys through Raft");
}

/// A node that leads both of its partitions through Raft, with two versions of
/// [`PROCESS`] deployed. Creates land on partition 0; their subscription
/// belongs to partition 1. Also returns the latest version's key.
async fn raft_leader() -> (ServerImpl, u64) {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://127.0.0.1:1".into()],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals = [0, 1].map(Journal::in_memory_partition).into();
    let mut server = build_server_in_memory(journals, topology);
    server.raft_configured = true;
    server.raft_bootstrap().await;
    eventually("the node leads both partitions", || {
        server.led_partitions().len() == 2
    })
    .await;
    let on_partition_1 = (0..)
        .map(|i| format!("k-{i}"))
        .find(|key| subscription_partition(key, 2) == 1)
        .expect("some key hashes to partition 1");
    deploy(&server, ends_at_once(&on_partition_1, "first")).await;
    deploy(&server, ends_at_once(&on_partition_1, "second")).await;
    let latest = server
        .engine
        .by_key(0)
        .with(|j| {
            let latest = j.state().latest_active_process(PROCESS).expect("deployed");
            assert_eq!(latest.version, 2);
            latest.key
        })
        .await;
    // Steers every create to partition 0.
    server
        .handoff_gated
        .lock()
        .unwrap()
        .insert(1, std::time::Instant::now());
    (server, latest)
}

/// Runs `create` with its answer held back, by stalling the partition its
/// subscription is routed to, until the exporter has evicted the ended
/// instance. Returns the create's answer and the instance's key.
async fn answered_after_eviction<T: Send + 'static>(
    server: &ServerImpl,
    create: impl std::future::Future<Output = T> + Send + 'static,
) -> (T, u64) {
    let (release, stalled) = std::sync::mpsc::channel::<()>();
    server
        .engine
        .local_for_partition(1)
        .expect("hosted")
        .spawn_job(move |_| {
            let _ = stalled.recv();
        });
    let create = tokio::spawn(create);
    let mut key = None;
    eventually("the instance's end projects", || {
        key = server
            .store
            .process_instances()
            .into_iter()
            .find(|row| row.state == ProcessInstanceState::Completed)
            .map(|row| row.key);
        key.is_some()
    })
    .await;
    let key = key.expect("found above");
    let engine = server.engine.by_key(key);
    for _ in 0..3000 {
        if engine.with(move |j| j.instance(key).is_none()).await {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(engine.with(move |j| j.instance(key).is_none()).await);
    assert!(!create.is_finished(), "answered before the eviction");
    drop(release);
    (create.await.expect("the create answers"), key)
}

#[tokio::test]
async fn a_rest_create_names_its_definition_after_the_instance_is_evicted() {
    let (server, definition_key) = raft_leader().await;
    let creator = server.clone();
    let (answer, instance_key) = answered_after_eviction(&server, async move {
        let body = serde_json::from_value(serde_json::json!({ "processDefinitionId": PROCESS }))
            .expect("a create by id");
        creator.create_process_instance_impl(&body).await
    })
    .await;
    let Ok(Resp::Status200_TheProcessInstanceWasCreated(result)) = answer else {
        panic!("not created: {answer:?}")
    };
    assert_eq!(result.process_instance_key.0, instance_key.to_string());
    assert!(result.process_completed);
    assert_eq!(result.process_definition_key.0, definition_key.to_string());
    assert_eq!(result.process_definition_version, 2);
}

#[tokio::test]
async fn a_forwarded_create_names_its_definition_after_the_instance_is_evicted() {
    let (server, definition_key) = raft_leader().await;
    let creator = server.clone();
    let (answer, instance_key) = answered_after_eviction(&server, async move {
        creator
            .create_forwarded(
                Some(PROCESS.into()),
                None,
                Default::default(),
                Vec::new(),
                None,
                false,
                None,
                None,
                "rest",
                None,
            )
            .await
    })
    .await;
    let result = answer.expect("created");
    assert_eq!(result["processInstanceKey"], instance_key.to_string());
    assert_eq!(result["processCompleted"], true);
    assert_eq!(result["processDefinitionKey"], definition_key.to_string());
    assert_eq!(result["processDefinitionVersion"], 2);
}
