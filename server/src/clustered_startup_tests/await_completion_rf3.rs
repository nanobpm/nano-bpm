//! #4716: the partition's preferred leader decides what an await answers, not a
//! replica that may have stopped following the partition.

use super::*;

/// Red when a node asks only once its replica no longer runs the instance: this
/// one stopped applying while the instance was still running, so it would wait for
/// an end that never arrives there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_await_on_a_stalled_replica_asks_the_preferred_leader() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_inner(false, false, None, None, vec![], None, Node2Binary::Current)
            .await;
    let nodes = [&n0, &n1, &n2];
    // Node 0 is the preferred leader of partition 0, and leads it here.
    rf3_transfer_leadership(nodes, 0, 0).await;
    let on_partition_0 = nanobpmn_engine_core::compose_key(0, 0);
    let propose = async |command: Command| {
        let (events, persisted) = n0
            .propose_partition_command(on_partition_0, command, false)
            .await
            .expect("the leader applies the command");
        persisted.wait().await;
        events
    };
    let vars = std::collections::BTreeMap::from([("x".to_string(), Value::Int(7))]);
    let created = propose(Command::create_instance_with("intake", vars)).await;
    let (job, key) = created
        .iter()
        .find_map(|e| match e {
            Event::JobCreated {
                job_key,
                instance_key,
                ..
            } => Some((*job_key, *instance_key)),
            _ => None,
        })
        .expect("the instance waits at its job");
    rf3_harness::applied_barrier(&nodes).await;

    let stalled = n2.raft_registry().get(0).expect("node 2 follows it");
    stalled.raft.shutdown().await.expect("stop the member");
    propose(Command::activate_jobs("do-work", "w", 1, 60_000, 0)).await;
    propose(Command::complete_job(job)).await;
    let running = stalled
        .sm_engine()
        .with(move |journal| {
            journal.engine().instance(key).map(|i| i.state) == Some(ProcessInstanceState::Active)
        })
        .await;
    assert!(running, "the stalled replica still shows it running");

    // The second timeout is shorter than the usual pause between two checks.
    for timeout in [20_000, 1_500] {
        let (variables, completed) = n2
            .await_process_completion(key, None, Some(timeout), HeldEnds::default())
            .await;
        assert!(completed, "asked within {timeout} ms");
        assert_eq!(
            variables.get("x").map(|x| &x.0),
            Some(&serde_json::json!(7))
        );
    }

    // An engine that is busy for the whole wait does not use up the time to ask.
    let (started, busy) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let engine = stalled.sm_engine().clone();
    let blocked = tokio::spawn(async move {
        engine
            .with(move |_| {
                let _ = started.send(());
                let _ = released.recv();
            })
            .await;
    });
    busy.await.expect("the engine is busy");
    let (variables, completed) = n2
        .await_process_completion(key, None, Some(1_500), HeldEnds::default())
        .await;
    drop(release);
    blocked.await.expect("the engine is released");
    assert!(completed, "asked while the engine is busy");
    assert_eq!(
        variables.get("x").map(|x| &x.0),
        Some(&serde_json::json!(7))
    );
    parity_shutdown(nodes, serve).await;
}

/// Red when an end that the replica here remembers is answered without asking the
/// preferred leader: this one stopped applying before the history was deleted, so
/// it never forgets the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_await_on_a_stalled_replica_does_not_answer_a_deleted_instance() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_inner(false, false, None, None, vec![], None, Node2Binary::Current)
            .await;
    let nodes = [&n0, &n1, &n2];
    rf3_transfer_leadership(nodes, 0, 0).await;
    let on_partition_0 = nanobpmn_engine_core::compose_key(0, 0);
    let propose = async |command: Command| {
        let (events, persisted) = n0
            .propose_partition_command(on_partition_0, command, false)
            .await
            .expect("the leader applies the command");
        persisted.wait().await;
        events
    };
    let vars = std::collections::BTreeMap::from([("x".to_string(), Value::Int(7))]);
    let created = propose(Command::create_instance_with("intake", vars)).await;
    let (job, key) = created
        .iter()
        .find_map(|e| match e {
            Event::JobCreated {
                job_key,
                instance_key,
                ..
            } => Some((*job_key, *instance_key)),
            _ => None,
        })
        .expect("the instance waits at its job");
    propose(Command::activate_jobs("do-work", "w", 1, 60_000, 0)).await;
    propose(Command::complete_job(job)).await;
    rf3_harness::applied_barrier(&nodes).await;
    let (variables, completed) = n2
        .await_process_completion(key, None, Some(20_000), HeldEnds::default())
        .await;
    assert!(completed && variables.contains_key("x"), "not deleted yet");

    let stalled = n2.raft_registry().get(0).expect("node 2 follows it");
    stalled.raft.shutdown().await.expect("stop the member");
    propose(Command::DeleteProcessInstanceHistory { instance_key: key }).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while n0.store.process_instance(key).is_some() {
        assert!(tokio::time::Instant::now() < deadline, "not projected");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let remembered = stalled
        .sm_engine()
        .with(move |journal| journal.watch_ended(key))
        .await
        .ended()
        .await;
    assert!(
        remembered.is_some_and(|end| end.completed && end.variables.is_some()),
        "the stalled replica still remembers the end"
    );

    for timeout in [3_000, 1_500] {
        let (variables, completed) = n2
            .await_process_completion(key, None, Some(timeout), HeldEnds::default())
            .await;
        assert!(!completed && variables.is_empty(), "within {timeout} ms");
    }

    // The call that created the instance has its end, whatever happened since.
    let (variables, completed) = n2
        .await_process_completion(key, None, Some(3_000), n2.hold_instance_ends(true))
        .await;
    assert!(completed && variables.contains_key("x"), "its creator");
    parity_shutdown(nodes, serve).await;
}
