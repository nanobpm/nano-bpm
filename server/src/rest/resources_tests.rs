use apis::resource::DeleteResourceResponse as Resp;
use nanobpmn_engine_core::identity::authz::AuthorizationRejectionType;

use super::*;

pub(crate) async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..3000 {
        if ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for: {what}");
}

async fn deploy(server: &ServerImpl, proc: ProcessDefinition) {
    let id = proc.id.clone();
    let mut names = std::collections::HashMap::new();
    names.insert(id.clone(), format!("{id}.bpmn"));
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
}

async fn create(server: &ServerImpl, id: &str) -> u64 {
    server
        .create_for_stream(Some(id.into()), None, std::collections::BTreeMap::new())
        .await
        .expect("create the instance")
        .0
}

fn model(id: &str, user_task: bool, end: &str) -> ProcessDefinition {
    let b = ProcessBuilder::new(id).start_event("s");
    let b = if user_task {
        b.user_task("wait")
            .end_event(end)
            .connect("s", "wait")
            .connect("wait", end)
    } else {
        b.end_event(end).connect("s", end)
    };
    b.build().expect("valid process")
}

/// The key of the (only) deployed version `version` of `id`, once the
/// asynchronous read-model projection has caught up with the deploy (a
/// bare read right after the deploy races the exporter).
async fn definition_key(server: &ServerImpl, id: &str, version: i32) -> u64 {
    let find = || {
        server
            .store
            .process_definitions()
            .into_iter()
            .find(|d| d.process_id == id && d.version == version)
            .map(|d| d.key)
    };
    eventually("definition projects", || find().is_some()).await;
    find().expect("definition projected")
}

async fn delete(server: &ServerImpl, key: &str, delete_history: bool) -> Resp {
    let mut body = models::DeleteResourceRequest::new();
    body.delete_history = Some(delete_history);
    server
        .delete_resource_impl(
            &models::DeleteResourcePathParams {
                resource_key: key.to_string(),
            },
            &Some(body),
        )
        .await
        .expect("handler returns a response")
}

#[tokio::test]
async fn bounded_deletion_copy_times_out_a_stalled_local_proposal() {
    let stalled = std::future::pending::<Result<(), (u16, String)>>();
    let err = bounded_deletion_copy(3, std::time::Duration::from_millis(20), stalled)
        .await
        .expect_err("a stalled proposal must not wait forever");
    assert_eq!(err.0, 503);
    assert!(route_tries_next_candidate(err.0));
    assert_eq!(
        bounded_deletion_copy::<_, ()>(3, std::time::Duration::from_secs(5), async {
            Err((409, "live".to_string()))
        })
        .await,
        Err((409, "live".to_string()))
    );
}

/// #3209 (Camunda 8.10): a deletion is accepted (200) while instances of
/// the definition are live on another partition, even one the read model
/// has not seen (the owner path is called directly). Partition 1 drains:
/// it refuses new instances, keeps the running one, and the deployment
/// partition's release outbox keeps the copy owed until partition 1
/// FINALIZES. Once the last instance ends, the reconciler finalizes it
/// there, the outbox confirms and acknowledges it, and no fence or drain
/// is left behind anywhere.
#[tokio::test]
async fn deletion_drains_a_live_instance_on_another_partition_until_it_ends() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let server = build_server_in_memory(journals, topology);
    deploy(&server, model("fenced", true, "e")).await;
    let def = definition_key(&server, "fenced", 1).await;
    let create_on_p1 = || Command::CreateInstance {
        process_id: String::new(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: Some(def),
        version: None,
    };
    let p1 = nanobpmn_engine_core::compose_key(1, 0);
    let events = server
        .apply_partition_command_ref(p1, create_on_p1(), None)
        .await
        .expect("a live instance on partition 1");
    let instance_key = events
        .0
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("created");

    let kind = server
        .delete_resource_local(def, None, false)
        .await
        .expect("a live instance on partition 1 no longer rejects the deletion");
    assert_eq!(kind, nanobpmn_engine_core::DeletedResourceKind::Process);
    let state_of = |p: u64| {
        let handle = server.engine_handle_for(p).expect("single node hosts all");
        async move {
            handle
                .with(move |j| {
                    let s = j.engine().state();
                    (
                        s.deletion_fenced_resources.contains(&def),
                        s.draining_resource_deletions.contains_key(&def),
                        s.deleted_resources.contains_key(&def),
                        s.deletion_release_outbox.contains_key(&def),
                    )
                })
                .await
        }
    };
    assert_eq!(state_of(1).await, (false, true, false, false), "p1 drains");
    for p in [0, 2, 3] {
        let (fenced, draining, deleted, _) = state_of(p).await;
        assert!(!fenced && !draining && deleted, "partition {p}");
    }
    server
        .apply_partition_command_ref(p1, create_on_p1(), None)
        .await
        .map(|_| ())
        .expect_err("a draining definition starts no new instance");
    // Still draining: the owed copy is never acknowledged.
    assert_eq!(server.finalize_drained_resource_deletions().await, 0);
    server.drain_resource_deletion_release_outbox().await;
    assert!(state_of(0).await.3, "owed until partition 1 finalizes");
    // #3209 review: partition 0 is tombstoned while partition 1 still
    // drains; a public repeat of the deletion is the idempotent success,
    // not a 404.
    assert_eq!(
        server
            .delete_resource_local(def, None, false)
            .await
            .expect("a repeat while another partition drains succeeds"),
        nanobpmn_engine_core::DeletedResourceKind::Process
    );
    // #3284: the retried deletion asking for history deletion conflicts
    // (409, as Zeebe and spec/deployments.yaml) while ANY partition still
    // drains, exactly as when partition 0 itself drains, never a 404 for
    // the tombstone partition 0 already holds.
    let retried = server
        .delete_resource_local(def, None, true)
        .await
        .expect_err("a history repeat while another partition drains conflicts");
    assert_eq!(
        retried.0, 409,
        "cross-partition history repeat: {retried:?}"
    );
    assert_eq!(
        state_of(1).await,
        (false, true, false, false),
        "still drains"
    );

    server
        .apply_partition_command_ref(
            p1,
            Command::CancelInstance {
                instance_key,
                terminate_suspended: false,
            },
            None,
        )
        .await
        .map(|_| ())
        .expect("the running instance ends");
    assert_eq!(server.finalize_drained_resource_deletions().await, 1);
    assert_eq!(state_of(1).await, (false, false, true, false), "p1 final");
    server.drain_resource_deletion_release_outbox().await;
    assert!(!state_of(0).await.3, "the finalize is acknowledged");

    // A definition with no live instance deletes and leaves no fence.
    deploy(&server, model("unfenced", false, "e")).await;
    let other = definition_key(&server, "unfenced", 1).await;
    server
        .delete_resource_local(other, None, false)
        .await
        .expect("no live instance: the deletion commits");
    for p in 0..4u64 {
        let handle = server.engine_handle_for(p).expect("single node hosts all");
        let (fenced, deleted) = handle
            .with(move |j| {
                let s = j.engine().state();
                (
                    s.deletion_fenced_resources.contains(&other),
                    s.deleted_resources.contains_key(&other),
                )
            })
            .await;
        assert!(
            !fenced && deleted,
            "partition {p}: fenced={fenced} deleted={deleted}"
        );
    }
}

/// #2447 review: a deletion-protocol write that never became durable
/// (the journal writer is gone) must FAIL, never report success.
/// `Commit::wait` resolves either way, so a funnel that waited with it
/// would let an abort release other partitions' fences, or a target
/// release drop its outbox entry, ahead of a write a restart loses.
/// Covers every deletion funnel: the deployment partition (abort/ack),
/// the target fence/release copy, and the target delete copy.
#[tokio::test]
async fn deletion_funnels_fail_when_the_journal_write_is_not_durable() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-2447-nondurable-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 2, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);
    deploy(&server, model("nondurable", false, "e")).await;
    let def = definition_key(&server, "nondurable", 1).await;
    let ended = create(&server, "nondurable").await;
    eventually("the instance completes", || {
        server
            .store
            .process_instance(ended)
            .is_some_and(|r| r.state == ProcessInstanceState::Completed)
    })
    .await;
    for p in 0..2u64 {
        server
            .engine_handle_for(p)
            .expect("single node hosts all")
            .with(|j| j.kill_writer())
            .await;
    }
    let err = server
        .apply_resource_deletion_fence_local(1, def, false, 1, None, true)
        .await
        .expect_err("a non-durable fence must not succeed");
    assert_eq!(err.0, 503, "{err:?}");
    let err = server
        .apply_resource_deletion_fence_local(1, def, true, 1, None, false)
        .await
        .expect_err("a non-durable release must not be acknowledged");
    assert_eq!(err.0, 503, "{err:?}");
    let err = server
        .apply_resource_deletion_local(
            1,
            def,
            nanobpmn_engine_core::DeletedResourceKind::Process,
            None,
            true,
        )
        .await
        .expect_err("a non-durable delete copy must not succeed");
    assert_eq!(err.0, 503, "{err:?}");
    let err = server
        .apply_on_deploy_partition(
            Command::BeginResourceDeletion {
                resource_key: def,
                drain: true,
            },
            None,
        )
        .await
        .expect_err("a non-durable deployment-partition write must not succeed");
    assert_eq!(err.0, 503, "{err:?}");
    // #3407 review: a history deletion (the deferred cleanup batch's item,
    // local or forwarded) must not report success on a lost write, or the
    // deferral completes and a restart restores the history.
    let err = server
        .delete_process_instance_history_local(ended, None)
        .await
        .expect_err("a non-durable history deletion must not succeed");
    assert_eq!(err.0, 503, "{err:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// #3209 review: the idempotent success of a public repeat while a deletion
/// drains reads engine state the journal may not have persisted (a deletion
/// that timed out on a stalled writer). It is reported only behind a
/// durability barrier: a dead writer answers a retryable 503, not a 200 a
/// restart would lose.
#[tokio::test]
async fn draining_repeat_fails_retryably_when_the_drain_is_not_durable() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-3209-nondurable-drain-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 1,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 1, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);
    deploy(&server, model("drainrepeat", true, "e")).await;
    let def = definition_key(&server, "drainrepeat", 1).await;
    server
        .apply_partition_command_ref(
            nanobpmn_engine_core::compose_key(0, 0),
            Command::CreateInstance {
                process_id: String::new(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: Some(def),
                version: None,
            },
            None,
        )
        .await
        .map(|_| ())
        .expect("a live instance on partition 0");
    server
        .delete_resource_local(def, None, false)
        .await
        .expect("the deletion drains");
    server
        .engine_handle_for(0)
        .expect("single node hosts all")
        .with(|j| j.kill_writer())
        .await;
    let err = server
        .delete_resource_local(def, None, false)
        .await
        .expect_err("a non-durable drain must not report idempotent success");
    assert_eq!(err.0, 503, "{err:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Deadline for local resource-deletion proposals in tests on a real
/// fsync-backed log (#2657): generous enough that suite load cannot trip
/// it, still finite so a genuine hang fails rather than parks.
const TEST_DURABLE_PROPOSAL_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

/// #2657: production keeps the fast-forward deadline for local deletion
/// proposals; only tests widen it through the field.
#[test]
fn resource_deletion_proposal_limit_defaults_to_write_forward_timeout() {
    let server = ServerImpl::default();
    assert_eq!(
        server.resource_deletion_proposal_limit,
        write_forward_timeout()
    );
    assert!(TEST_DURABLE_PROPOSAL_LIMIT > write_forward_timeout());
}

/// #1954 review: the request's `operationReference` is stamped on the
/// journaled `ResourceDeleted` record (spec/keys.yaml: every record a
/// request produces carries it). Disk-backed: asserts the persisted
/// envelope, so a regression back to `None` turns this red.
#[tokio::test]
async fn resource_deletion_stamps_operation_reference() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-1954-delete-resource-ref-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let mut server = build_server_in_memory(journals, topology);
    // #2657: this log fsyncs for real, so the production 2.5s proposal
    // deadline is a race against host fsync latency under suite load.
    // The test asserts the journaled reference, not the deadline.
    server.resource_deletion_proposal_limit = TEST_DURABLE_PROPOSAL_LIMIT;
    deploy(&server, model("refd", false, "e")).await;
    let def = definition_key(&server, "refd", 1).await;

    const DELETE_REF: i64 = 0x0019_5401;
    let mut body = models::DeleteResourceRequest::new();
    body.operation_reference = Some(DELETE_REF);
    let resp = server
        .delete_resource_impl(
            &models::DeleteResourcePathParams {
                resource_key: def.to_string(),
            },
            &Some(body),
        )
        .await
        .expect("handler returns a response");
    assert!(
        matches!(resp, Resp::Status200_TheResourceIsDeleted(_)),
        "delete must succeed: {resp:?}"
    );

    drop(server);
    let records: Vec<nanobpmn_engine_core::Record> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
        })
        .flat_map(|p| seglog::read_segment_records(&p).unwrap())
        .collect();
    let refs: Vec<Option<i64>> = records
            .iter()
            .filter(|r| {
                matches!(&r.event, Event::ResourceDeleted { resource_key, .. } if *resource_key == def)
            })
            .map(|r| r.operation_reference)
            .collect();
    assert!(
        !refs.is_empty(),
        "no ResourceDeleted journaled: {records:?}"
    );
    assert!(
        refs.iter().all(|r| *r == Some(DELETE_REF)),
        "the deletion record carries the request's reference: {refs:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #3209 (Camunda 8.10): a definition with a live instance is accepted
/// (200, no batch) and drains: no new instance can be created from it while
/// the running one continues; once that ends the drain finalizes, the read
/// model drops the definition, and a second deletion is 404. A malformed
/// key is 400.
#[tokio::test]
async fn accepts_live_definition_and_deletes_it_once_drained() {
    let server = ServerImpl::default();
    deploy(&server, model("waiting", true, "e")).await;
    let def = definition_key(&server, "waiting", 1).await;
    let key = create(&server, "waiting").await;
    eventually("instance projects", || {
        server.store.process_instance(key).is_some()
    })
    .await;

    match delete(&server, &def.to_string(), false).await {
        Resp::Status200_TheResourceIsDeleted(r) => {
            assert_eq!(r.resource_key.0, def.to_string());
            assert_eq!(r.batch_operation, types::Nullable::Null);
        }
        other => panic!("a live definition is accepted (200), got {other:?}"),
    }
    assert!(
        server
            .create_for_stream(Some("waiting".into()), None, Default::default())
            .await
            .is_err(),
        "a draining definition cannot start instances"
    );
    assert!(server.store.process_definition_by_key(def).is_some());
    // spec/deployments.yaml: repeating the request while it drains
    // succeeds without effect; only a repeat with history deletion conflicts.
    let again = delete(&server, &def.to_string(), false).await;
    assert!(
        matches!(again, Resp::Status200_TheResourceIsDeleted(_)),
        "a repeated deletion while draining is idempotent (200), got {again:?}"
    );
    let with_history = delete(&server, &def.to_string(), true).await;
    assert!(
        matches!(
            with_history,
            Resp::Status409_TheProcessDefinitionStillHasRunningInstances(_)
        ),
        "a repeated deletion with history while draining conflicts, got {with_history:?}"
    );

    assert!(matches!(
        server.cancel_instance_core(key, None).await,
        CancelInstanceOutcome::Canceled
    ));
    eventually("instance terminates", || {
        server
            .store
            .process_instance(key)
            .is_some_and(|r| r.state == ProcessInstanceState::Terminated)
    })
    .await;

    // The reconciler finalizes the drained deletion.
    assert_eq!(server.finalize_drained_resource_deletions().await, 1);
    eventually("definition leaves the read model", || {
        server.store.process_definition_by_key(def).is_none()
    })
    .await;
    assert!(
        server
            .create_for_stream(Some("waiting".into()), None, Default::default())
            .await
            .is_err(),
        "a deleted definition cannot start instances"
    );
    // History is kept without deleteHistory.
    assert!(server.store.process_instance(key).is_some());

    let again = delete(&server, &def.to_string(), false).await;
    assert!(
        matches!(again, Resp::Status404_TheResourceIsNotFound(_)),
        "a deleted resource is 404, got {again:?}"
    );
    let bad = delete(&server, "not-a-key", false).await;
    assert!(
        matches!(bad, Resp::Status400_TheProvidedDataIsNotValid(_)),
        "got {bad:?}"
    );
}

/// Reads partition 0's deferred history cleanups (#3407).
async fn deferred_cleanups(server: &ServerImpl) -> (Vec<u64>, Vec<u64>) {
    server
        .engine_handle_for(0)
        .expect("partition 0 is local")
        .try_with(|journal| {
            let state = journal.engine().state();
            (
                state.deferred_history_cleanups.iter().copied().collect(),
                state.deferred_history_cleanups_ready(),
            )
        })
        .await
        .expect("engine alive")
}

/// Drives the release outbox and the reconciler (#3407) until partition 0
/// holds no deferred history cleanup (the server loops do this in
/// production; test servers do not run them).
async fn run_deferred_cleanups(server: &ServerImpl) {
    for _ in 0..500 {
        server.drain_resource_deletion_release_outbox().await;
        server.resource_deletion_reconcile_tick().await;
        if deferred_cleanups(server).await.0.is_empty() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the deferred history cleanups never completed");
}

/// #3407 (Camunda 8.10 parity): a `deleteHistory` deletion of a process
/// definition with a running instance is accepted (200) and drains, like a
/// plain deletion; no batch is returned (spec/deployments.yaml), the
/// deployment partition defers the history cleanup, and a repeat with
/// `deleteHistory` while draining is 409. Once the last instance ends the
/// reconciler finalizes the drain, schedules the history batch (which
/// deletes the history of the instances that ended before AND during the
/// drain) and completes the deferral.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_drains_and_cleans_up_once_the_drain_finishes() {
    let server = ServerImpl::default();
    deploy(&server, model("historic", true, "e")).await;
    let def = definition_key(&server, "historic", 1).await;
    let ended = create(&server, "historic").await;
    let live = create(&server, "historic").await;
    for key in [ended, live] {
        eventually("instance projects", || {
            server.store.process_instance(key).is_some()
        })
        .await;
    }
    assert!(matches!(
        server.cancel_instance_core(ended, None).await,
        CancelInstanceOutcome::Canceled
    ));
    eventually("instance terminates", || {
        server
            .store
            .process_instance(ended)
            .is_some_and(|r| r.state == ProcessInstanceState::Terminated)
    })
    .await;

    match delete(&server, &def.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Null),
            "a draining deleteHistory deletion returns no batch"
        ),
        other => panic!("deleteHistory with a live instance drains (200), got {other:?}"),
    }
    assert_eq!(deferred_cleanups(&server).await, (vec![def], vec![]));
    // A repeat asking for history deletion conflicts while draining.
    assert!(matches!(
        delete(&server, &def.to_string(), true).await,
        Resp::Status409_TheProcessDefinitionStillHasRunningInstances(_)
    ));
    // Nothing is cleaned up while the drain runs.
    server.resource_deletion_reconcile_tick().await;
    assert!(server.store.process_instance(ended).is_some());
    assert_eq!(deferred_cleanups(&server).await.0, vec![def]);

    assert!(matches!(
        server.cancel_instance_core(live, None).await,
        CancelInstanceOutcome::Canceled
    ));
    run_deferred_cleanups(&server).await;
    assert_eq!(deferred_cleanups(&server).await, (vec![], vec![]));
    eventually("the history of both instances is gone", || {
        server.store.process_instance(ended).is_none()
            && server.store.process_instance(live).is_none()
    })
    .await;
}

/// #3407 review: the deferral is completed only by the history batch that
/// deleted every item, never merely by scheduling it. While a cleanup's batch
/// is in flight (here: pinned in flight), the reconciler neither re-drives
/// nor completes it, so a failed or interrupted batch leaves it pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_history_cleanup_stays_pending_until_its_batch_succeeds() {
    let server = ServerImpl::default();
    deploy(&server, model("pinned", true, "e")).await;
    let def = definition_key(&server, "pinned", 1).await;
    let live = create(&server, "pinned").await;
    eventually("instance projects", || {
        server.store.process_instance(live).is_some()
    })
    .await;
    assert!(matches!(
        delete(&server, &def.to_string(), true).await,
        Resp::Status200_TheResourceIsDeleted(_)
    ));
    server
        .deferred_history_cleanups_in_flight
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(def);
    assert!(matches!(
        server.cancel_instance_core(live, None).await,
        CancelInstanceOutcome::Canceled
    ));
    for _ in 0..50 {
        server.drain_resource_deletion_release_outbox().await;
        server.resource_deletion_reconcile_tick().await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        deferred_cleanups(&server).await.0,
        vec![def],
        "no batch completed, so the deferral must stay pending"
    );
    // Once the in-flight batch is gone (e.g. it failed), the reconciler
    // re-drives it and completes the deferral only after it succeeds.
    server.release_deferred_history_cleanup(def);
    run_deferred_cleanups(&server).await;
    eventually("the history is gone", || {
        server.store.process_instance(live).is_none()
    })
    .await;
}

/// #3480: a deferred `deleteHistory` cleanup keeps the deletion request's
/// `operationReference`: it is persisted with the deferral, and the deferred
/// history batch and the completion stamp it on their journaled records
/// (spec/keys.yaml), even when the deleting client retried the deletion
/// after a lost reply. Disk-backed: asserts the persisted envelopes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_history_cleanup_stamps_operation_reference() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-3480-deferred-ref-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let mut server = build_server_in_memory(journals, topology);
    server.resource_deletion_proposal_limit = TEST_DURABLE_PROPOSAL_LIMIT;
    deploy(&server, model("deferref", true, "e")).await;
    let def = definition_key(&server, "deferref", 1).await;
    let live = create(&server, "deferref").await;
    eventually("instance projects", || {
        server.store.process_instance(live).is_some()
    })
    .await;

    const DELETE_REF: i64 = 0x0034_8001;
    let delete_with_ref = |reference: Option<i64>| {
        let mut body = models::DeleteResourceRequest::new();
        body.delete_history = Some(true);
        body.operation_reference = reference;
        let server = &server;
        async move {
            server
                .delete_resource_impl(
                    &models::DeleteResourcePathParams {
                        resource_key: def.to_string(),
                    },
                    &Some(body),
                )
                .await
                .expect("handler returns a response")
        }
    };
    assert!(matches!(
        delete_with_ref(Some(DELETE_REF)).await,
        Resp::Status200_TheResourceIsDeleted(_)
    ));
    // Hold the batch back until the drain has finalized everywhere.
    server
        .deferred_history_cleanups_in_flight
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(def);
    assert!(matches!(
        server.cancel_instance_core(live, None).await,
        CancelInstanceOutcome::Canceled
    ));
    for _ in 0..500 {
        server.drain_resource_deletion_release_outbox().await;
        server.resource_deletion_reconcile_tick().await;
        if deferred_cleanups(&server).await.1 == vec![def] {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(deferred_cleanups(&server).await, (vec![def], vec![def]));
    // The client lost the reply and retries: the definition is gone (404 on
    // the deciding command), so it recovers as a deletion; the cleanup is
    // still deferred, so the persisted reference still drives it. The retry
    // carries NO reference, so the envelopes below can only carry DELETE_REF
    // from the original request's persisted deferral.
    match delete_with_ref(None).await {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Null),
            "the cleanup is still deferred: {r:?}"
        ),
        other => panic!("a retried deleteHistory deletion recovers (200), got {other:?}"),
    }
    server.release_deferred_history_cleanup(def);
    run_deferred_cleanups(&server).await;
    eventually("the history is gone", || {
        server.store.process_instance(live).is_none()
    })
    .await;
    // The completion is proposed by a detached task that releases the
    // in-flight marker only after its durable write returned, so wait for
    // that before scanning the journal (#3515 review).
    eventually("the completion write is durable", || {
        !server
            .deferred_history_cleanups_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&def)
    })
    .await;

    drop(server);
    let records: Vec<nanobpmn_engine_core::Record> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
        })
        .flat_map(|p| seglog::read_segment_records(&p).unwrap())
        .collect();
    let deferrals: Vec<&nanobpmn_engine_core::Record> = records
        .iter()
        .filter(|r| matches!(&r.event, Event::HistoryCleanupDeferral { resource_key, .. } if *resource_key == def))
        .collect();
    assert!(
        deferrals.iter().any(|r| matches!(
            r.event,
            Event::HistoryCleanupDeferral {
                pending: true,
                operation_reference: Some(DELETE_REF),
                ..
            }
        )),
        "the deferral persists the reference: {deferrals:?}"
    );
    assert!(
        deferrals.iter().any(|r| matches!(
            r.event,
            Event::HistoryCleanupDeferral { pending: false, .. }
        )),
        "the deferral completed: {deferrals:?}"
    );
    assert!(
        deferrals
            .iter()
            .all(|r| r.operation_reference == Some(DELETE_REF)),
        "deferral and completion carry the reference: {deferrals:?}"
    );
    let history: Vec<Option<i64>> = records
        .iter()
        .filter(|r| {
            matches!(&r.event, Event::ProcessInstanceHistoryDeleted { instance_key } if *instance_key == live)
        })
        .map(|r| r.operation_reference)
        .collect();
    assert!(!history.is_empty(), "no history deletion journaled");
    assert!(
        history.iter().all(|r| *r == Some(DELETE_REF)),
        "the deferred history batch carries the reference: {history:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #3407 review: a deferred cleanup whose history batch keeps failing must
/// not accumulate a batch record per attempt, nor re-drive every tick. Each
/// failed attempt evicts the superseded batch and backs off; completion
/// clears the retry state and keeps only the successful batch.
#[tokio::test]
async fn repeated_deferred_cleanup_failures_keep_one_batch_and_back_off() {
    let server = ServerImpl::default();
    let resource_key = 4242;
    let mut now = std::time::Instant::now();
    assert!(server.deferred_history_cleanup_retry_due(resource_key, now));
    let mut batches = Vec::new();
    for attempt in 0..10 {
        let batch = server.batch_operations.create(
            models::BatchOperationTypeEnum::DeleteProcessInstance,
            vec![BatchItem::process_instance(attempt)],
        );
        batches.push(batch);
        server.record_deferred_history_cleanup_attempt(resource_key, batch, false, now);
        assert_eq!(
            server.batch_operations.all().len(),
            1,
            "attempt {attempt}: only the latest failed batch is retained"
        );
        assert!(server.batch_operations.get(batch).is_some());
        assert!(
            !server.deferred_history_cleanup_retry_due(resource_key, now),
            "a failed attempt backs off instead of re-driving next tick"
        );
        now += std::time::Duration::from_secs(61);
        assert!(server.deferred_history_cleanup_retry_due(resource_key, now));
    }
    let ok = server.batch_operations.create(
        models::BatchOperationTypeEnum::DeleteProcessInstance,
        vec![BatchItem::process_instance(99)],
    );
    server.record_deferred_history_cleanup_attempt(resource_key, ok, true, now);
    let left: Vec<u64> = server
        .batch_operations
        .all()
        .iter()
        .map(|r| r.key)
        .collect();
    assert_eq!(left, vec![ok], "completion keeps only the successful batch");
    assert!(server.deferred_history_cleanup_retry_due(resource_key, now));
    // The backoff grows and is capped.
    assert_eq!(deferred_history_cleanup_backoff(1).as_secs(), 1);
    assert_eq!(deferred_history_cleanup_backoff(2).as_secs(), 2);
    assert_eq!(deferred_history_cleanup_backoff(u32::MAX).as_secs(), 60);
}

/// #3407 review: the read-model projection barrier (reached by the deletion
/// reconciler's history enumeration) fails retryably on a dead partition
/// actor instead of panicking, and the reconcile tick survives it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projection_barrier_fails_retryably_on_a_dead_actor() {
    let server = ServerImpl::default();
    let handle = server.engine_handle_for(0).expect("partition 0 is local");
    handle.spawn_job(|_journal| panic!("boom: actor dies"));
    eventually("actor dies", || !handle.is_alive()).await;
    let barrier = server
        .await_read_model_projection(std::time::Duration::from_secs(5))
        .await;
    assert!(matches!(barrier, Err((503, _))), "got {barrier:?}");
    assert!(server.definition_history_batch_items(1).await.is_err());
    server.resource_deletion_reconcile_tick().await;
}

/// Deleting the latest version re-resolves `latest` to the previous one:
/// a create by id then starts the older version.
#[tokio::test]
async fn deleting_latest_version_re_resolves_latest() {
    let server = ServerImpl::default();
    deploy(&server, model("versioned", false, "e1")).await;
    deploy(&server, model("versioned", false, "e2")).await;
    let v1 = definition_key(&server, "versioned", 1).await;
    let v2 = definition_key(&server, "versioned", 2).await;
    assert!(matches!(
        delete(&server, &v2.to_string(), false).await,
        Resp::Status200_TheResourceIsDeleted(_)
    ));
    let key = create(&server, "versioned").await;
    eventually("instance projects on v1", || {
        server
            .store
            .process_instance(key)
            .is_some_and(|r| r.process_definition_key == v1.to_string())
    })
    .await;
}

/// https://github.com/nanobpm/nano-bpm/issues/2381: the whole
/// `deleteResource` handler (not just the DRD classifier) on a gateway
/// that does not host partition 0 must never touch partition 0's remote
/// handle (`deploy_partition()` → the router's remote-partition
/// `debug_assert!`). With the deploy-partition owner unreachable it fails
/// closed with a typed 503, for both `deleteHistory` values, instead of
/// panicking a debug server; the owner-only entry point refuses too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deletion_via_a_gateway_without_partition_0_fails_closed_without_panicking() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 1,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    assert!(!topology.is_local(0), "node 1 does not host partition 0");
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let server = build_server_in_memory(journals, topology);
    for delete_history in [false, true] {
        let resp = delete(&server, "4242", delete_history).await;
        assert!(
            matches!(resp, Resp::Status503_TheServiceIsCurrentlyUnavailable(_)),
            "deleteHistory={delete_history}: expected 503, got {resp:?}"
        );
    }
    let local = server.delete_resource_local(4242, None, false).await;
    assert!(matches!(local, Err((503, _))), "got {local:?}");
}

/// #2306 (Camunda parity): `deleteHistory: true` on a decision
/// requirements definition deletes the DRD and mints a
/// `DELETE_DECISION_INSTANCE` batch, returned in `batchOperation`, that
/// deletes every decision instance evaluated from it — one item per
/// evaluation, with no `processInstanceKey` — and leaves the history of
/// other DRDs alone. A DRD deleted without the flag keeps its history and
/// returns no batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_on_a_drd_mints_a_decision_instance_batch() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use nanobpm_gateway_rest::apis::decision_definition::EvaluateDecisionResponse as EvalResp;
    let server = ServerImpl::default();
    let dmn = |drg: &str, decision: &str| {
        format!(
            r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="{drg}" name="{drg}">
          <decision id="{decision}" name="{decision}">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##
        )
    };
    for (drg_id, decision) in [("greeting-drg", "greeting"), ("other-drg", "other")] {
        let drg = nanobpmn_engine_core::dmn::parse_dmn(&dmn(drg_id, decision)).expect("valid DMN");
        let mut drg_names = std::collections::HashMap::new();
        drg_names.insert(drg.id.clone(), format!("{drg_id}.dmn"));
        server
            .deploy_resources_locally(
                Vec::new(),
                &std::collections::HashMap::new(),
                vec![drg],
                &drg_names,
                "<default>",
            )
            .await
            .expect("dmn deploy succeeds");
    }
    let drd_key = |drg_id: &'static str| {
        server
            .store
            .decision_requirements()
            .into_iter()
            .find(|d| d.drg_id == drg_id)
            .map(|d| d.drg_key)
    };
    eventually("drds project", || {
        drd_key("greeting-drg").is_some() && drd_key("other-drg").is_some()
    })
    .await;
    let drd = drd_key("greeting-drg").expect("drd projected");
    let other = drd_key("other-drg").expect("drd projected");
    let evaluate = |decision: &'static str| {
        let server = server.clone();
        async move {
            let mut variables = std::collections::HashMap::new();
            variables.insert(
                "lang".to_string(),
                nanobpm_gateway_rest::types::Object(serde_json::json!("en")),
            );
            let mut by_id = models::DecisionEvaluationById::new(decision.to_string());
            by_id.variables = Some(variables);
            let body = models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id);
            match server
                .evaluate_decision_impl(&body)
                .await
                .expect("response")
            {
                EvalResp::Status200_TheDecisionWasEvaluated(_) => {}
                other => panic!("expected 200 evaluation, got {other:?}"),
            }
        }
    };
    evaluate("greeting").await;
    evaluate("greeting").await;
    evaluate("other").await;
    let instances_of = |key: u64| {
        server
            .store
            .decision_instances()
            .into_iter()
            .filter(|r| r.decision_requirements_key == key)
            .count()
    };
    eventually("decision instances project", || {
        instances_of(drd) == 2 && instances_of(other) == 1
    })
    .await;

    let batch = match delete(&server, &drd.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => {
            assert_eq!(r.resource_key.0, drd.to_string());
            match r.batch_operation {
                types::Nullable::Present(b) => b,
                types::Nullable::Null => panic!("deleteHistory on a DRD returns a batch"),
            }
        }
        other => panic!("expected 200, got {other:?}"),
    };
    assert_eq!(
        batch.batch_operation_type,
        models::BatchOperationTypeEnum::DeleteDecisionInstance
    );
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: batch.batch_operation_key,
    };
    let mut settled = None;
    for _ in 0..2_000 {
        let GetResp::Status200_TheBatchOperationWasFound(r) =
            server.get_batch_operation_impl(&path).await.unwrap()
        else {
            panic!("batch must be found");
        };
        if r.state != models::BatchOperationStateEnum::Active {
            settled = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let settled = settled.expect("batch settles");
    assert_eq!(settled.state, models::BatchOperationStateEnum::Completed);
    assert_eq!(settled.operations_total_count, 2, "one item per evaluation");
    assert_eq!(settled.operations_failed_count, 0);
    eventually("the DRD's decision history is gone", || {
        instances_of(drd) == 0
    })
    .await;
    assert_eq!(instances_of(other), 1, "another DRD's history is kept");

    // Without the flag: deleted, no batch, history kept.
    match delete(&server, &other.to_string(), false).await {
        Resp::Status200_TheResourceIsDeleted(r) => {
            assert!(matches!(r.batch_operation, types::Nullable::Null));
        }
        other => panic!("expected 200, got {other:?}"),
    }
    assert_eq!(
        instances_of(other),
        1,
        "history is kept without deleteHistory"
    );
}

/// `deleteHistory` on a process definition still in the runtime state
/// returns no batch (Camunda 8.10, #3407): the deployment partition defers
/// the cleanup, and once the drain has finalized everywhere (immediately,
/// with no live instance) the reconciler schedules the
/// `DELETE_PROCESS_INSTANCE` batch that deletes every ended instance's
/// history (#1948 seam). A later `deleteHistory` re-trigger of the fully
/// deleted definition returns a batch at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_deletes_ended_instances_once_the_deferral_runs() {
    let server = ServerImpl::default();
    deploy(&server, model("straight", false, "e")).await;
    let def = definition_key(&server, "straight", 1).await;
    let a = create(&server, "straight").await;
    let b = create(&server, "straight").await;
    eventually("both instances complete", || {
        [a, b].iter().all(|k| {
            server
                .store
                .process_instance(*k)
                .is_some_and(|r| r.state == ProcessInstanceState::Completed)
        })
    })
    .await;
    match delete(&server, &def.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Null),
            "the history of a definition in the runtime state is deleted later"
        ),
        other => panic!("expected 200, got {other:?}"),
    }
    assert_eq!(deferred_cleanups(&server).await.0, vec![def]);
    run_deferred_cleanups(&server).await;
    assert_eq!(deferred_cleanups(&server).await, (vec![], vec![]));
    eventually("history is gone", || {
        server.store.process_instance(a).is_none() && server.store.process_instance(b).is_none()
    })
    .await;
    match delete(&server, &def.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Present(_)),
            "a re-trigger after full deletion returns a batch"
        ),
        other => panic!("re-trigger after full deletion is 200, got {other:?}"),
    }
}

/// #2280 RED/GREEN: a `deleteHistory` deletion whose handler was cancelled
/// (or whose forwarded reply was lost) after the deletion committed but
/// before it scheduled the cleanup batch must not strand the history: the
/// cleanup intent is durable with the deletion, so a retry re-drives the
/// batch instead of answering 404. Without the intent (a plain deletion,
/// or a retry without `deleteHistory`) the retry stays a 404.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_retry_after_a_lost_cleanup_redrives_the_batch() {
    let server = ServerImpl::default();
    deploy(&server, model("straight", false, "e")).await;
    deploy(&server, model("plain", false, "e")).await;
    let def = definition_key(&server, "straight", 1).await;
    let plain = definition_key(&server, "plain", 1).await;
    let a = create(&server, "straight").await;
    eventually("the instance completes", || {
        server
            .store
            .process_instance(a)
            .is_some_and(|r| r.state == ProcessInstanceState::Completed)
    })
    .await;
    // The deletion commits, but the handler that would schedule the
    // cleanup batch is gone (cancelled / lost reply).
    assert_eq!(
        server.apply_resource_deletion(def, None, true).await,
        Ok((
            nanobpmn_engine_core::DeletedResourceKind::Process,
            Some(true)
        ))
    );
    assert!(
        server.store.process_instance(a).is_some(),
        "no cleanup was scheduled yet"
    );
    // A retry without deleteHistory does not re-drive anything.
    assert!(matches!(
        delete(&server, &def.to_string(), false).await,
        Resp::Status404_TheResourceIsNotFound(_)
    ));
    // The deleteHistory retry finds the durable intent. #3407: the cleanup
    // is still deferred on the deployment partition, so the reconciler (not
    // the retry) schedules the batch, and the retry returns none.
    match delete(&server, &def.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Null),
            "the deferred cleanup is scheduled by the reconciler"
        ),
        other => panic!("retry must succeed, got {other:?}"),
    }
    run_deferred_cleanups(&server).await;
    eventually("history is gone", || {
        server.store.process_instance(a).is_none()
    })
    .await;
    // Once the deferral completed, a retry mints the batch at once.
    match delete(&server, &def.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Present(_)),
            "the retry must return the cleanup batch"
        ),
        other => panic!("retry must re-drive the cleanup, got {other:?}"),
    }
    // A plain deletion records no intent: a deleteHistory retry is 404.
    assert_eq!(
        server.apply_resource_deletion(plain, None, false).await,
        Ok((
            nanobpmn_engine_core::DeletedResourceKind::Process,
            Some(false)
        ))
    );
    assert!(matches!(
        delete(&server, &plain.to_string(), true).await,
        Resp::Status404_TheResourceIsNotFound(_)
    ));
}

/// #2306 + #2280 RED/GREEN: a `deleteHistory` deletion of a DRD whose
/// cleanup batch was never scheduled (cancelled handler / lost reply) is
/// re-driven by a retry, as a DRD deletion minting a decision-instance
/// batch, instead of answering 404 forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_retry_on_a_drd_redrives_the_decision_batch() {
    use nanobpm_gateway_rest::apis::decision_definition::EvaluateDecisionResponse as EvalResp;
    let server = ServerImpl::default();
    let xml = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="retry-drg" name="retry-drg">
          <decision id="retried" name="retried">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(xml).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "retry-drg.dmn".to_string());
    server
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![drg],
            &drg_names,
            "<default>",
        )
        .await
        .expect("dmn deploy succeeds");
    let drd_key = || {
        server
            .store
            .decision_requirements()
            .into_iter()
            .find(|d| d.drg_id == "retry-drg")
            .map(|d| d.drg_key)
    };
    eventually("drd projects", || drd_key().is_some()).await;
    let drd = drd_key().expect("drd projected");
    let mut variables = std::collections::HashMap::new();
    variables.insert(
        "lang".to_string(),
        nanobpm_gateway_rest::types::Object(serde_json::json!("en")),
    );
    let mut by_id = models::DecisionEvaluationById::new("retried".to_string());
    by_id.variables = Some(variables);
    let body = models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id);
    match server
        .evaluate_decision_impl(&body)
        .await
        .expect("response")
    {
        EvalResp::Status200_TheDecisionWasEvaluated(_) => {}
        other => panic!("expected 200 evaluation, got {other:?}"),
    }
    let instances = || {
        server
            .store
            .decision_instances()
            .into_iter()
            .filter(|r| r.decision_requirements_key == drd)
            .count()
    };
    eventually("decision instance projects", || instances() == 1).await;
    // The deletion commits, but its cleanup batch is never scheduled.
    assert_eq!(
        server.apply_resource_deletion(drd, None, true).await,
        Ok((
            nanobpmn_engine_core::DeletedResourceKind::DecisionRequirements,
            Some(false)
        ))
    );
    assert_eq!(instances(), 1, "no cleanup was scheduled yet");
    match delete(&server, &drd.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Present(_)),
            "the retry must return the decision-instance cleanup batch"
        ),
        other => panic!("retry must re-drive the DRD cleanup, got {other:?}"),
    }
    eventually("decision history is gone", || instances() == 0).await;
}

/// The pure retry decision (#2280): only a recorded intent turns the
/// rejection into a deletion, of the tombstone's recorded kind (#2306).
#[test]
fn history_cleanup_retry_outcome_needs_the_recorded_intent() {
    use nanobpmn_engine_core::DeletedResourceKind as K;
    let rejection = (404u16, "gone".to_string());
    for kind in [K::Process, K::DecisionRequirements] {
        assert_eq!(
            super::history_cleanup_retry_outcome(Some(kind), rejection.clone()),
            Ok(kind)
        );
    }
    assert_eq!(
        super::history_cleanup_retry_outcome(None, rejection.clone()),
        Err(rejection)
    );
}

/// Holds partition 0's read-model projection back: re-wires its exporter
/// to a channel the test owns ("paused exporter"). Returns that channel
/// and the original exporter, for [`resume_exporter`].
async fn pause_exporter(
    server: &ServerImpl,
) -> (
    std::sync::mpsc::Receiver<ExportBatch>,
    (mpsc::Sender<ExportBatch>, Arc<AtomicU64>),
) {
    let (held_tx, held_rx) = mpsc::channel::<ExportBatch>();
    let original = server.engine.all()[0]
        .with(move |journal: &mut Journal| {
            let original = journal.exporter_sender().expect("an exporter is wired");
            journal.set_exporter(held_tx, Arc::new(AtomicU64::new(0)));
            original
        })
        .await;
    (held_rx, original)
}

/// Re-wires the original exporter and replays every held batch into it,
/// in order.
async fn resume_exporter(
    server: &ServerImpl,
    held: std::sync::mpsc::Receiver<ExportBatch>,
    (tx, queued): (mpsc::Sender<ExportBatch>, Arc<AtomicU64>),
) {
    let replay = tx.clone();
    server.engine.all()[0]
        .with(move |journal: &mut Journal| {
            while let Ok(batch) = held.try_recv() {
                let _ = replay.send(batch);
            }
            journal.set_exporter(tx, queued);
        })
        .await;
}

/// #2395 RED/GREEN: with the exporter paused, an ended instance whose
/// completion is committed but not projected must still have its history
/// deleted by `deleteHistory`. The deletion waits on the read-model
/// barrier instead of enumerating a stale read model (which used to leave
/// the instance out, after which a retry was 404 and the history
/// unrecoverable).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_waits_for_a_paused_exporter() {
    let server = ServerImpl::default();
    deploy(&server, model("lagging", false, "e")).await;
    let def = definition_key(&server, "lagging", 1).await;
    let (held, original) = pause_exporter(&server).await;
    let ended = create(&server, "lagging").await;
    assert!(
        server.store.process_instance(ended).is_none(),
        "the paused exporter has not projected the ended instance"
    );

    let deleting = {
        let server = server.clone();
        tokio::spawn(async move { delete(&server, &def.to_string(), true).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !deleting.is_finished(),
        "deleteHistory must wait for the read model to project the ended instance"
    );
    resume_exporter(&server, held, original).await;

    match deleting.await.expect("the deletion task") {
        Resp::Status200_TheResourceIsDeleted(r) => assert!(
            matches!(r.batch_operation, types::Nullable::Null),
            "#3407: the deferred cleanup is scheduled by the reconciler"
        ),
        other => panic!("expected 200, got {other:?}"),
    }
    // The deferred batch enumerates through the same barrier, so the
    // ended-but-once-unprojected instance is covered.
    run_deferred_cleanups(&server).await;
    eventually("history is gone", || {
        server.store.process_instance(ended).is_none()
    })
    .await;
}

/// #2395: the read-model barrier is bounded — while the exporter stays
/// paused it gives up with a retryable 503 instead of hanging, and
/// resolves once the projection caught up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_model_barrier_is_bounded_and_resolves_once_projected() {
    let server = ServerImpl::default();
    deploy(&server, model("stalled", false, "e")).await;
    let (held, original) = pause_exporter(&server).await;
    let ended = create(&server, "stalled").await;
    let timeout = std::time::Duration::from_millis(100);
    match server.await_read_model_projection(timeout).await {
        Err((503, _)) => {}
        other => panic!("a paused exporter must time the barrier out with 503, got {other:?}"),
    }
    resume_exporter(&server, held, original).await;
    server
        .await_read_model_projection(DELETE_HISTORY_PROJECTION_TIMEOUT)
        .await
        .expect("the barrier resolves once the exporter resumed");
    assert!(
        server.store.process_instance(ended).is_some(),
        "past the barrier the read model reflects the committed instance"
    );
}

/// #2875: the Process Explorer's "Delete process definition" flow against a
/// real server. Two versions of one process; v1's instance has finished and
/// v2's is still running. Deleting v2 (with history) is refused 409; deleting
/// v1 with `deleteHistory: true` removes v1 and its finished instance, and the
/// console's version list (the Explorer's version selector) keeps only v2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explorer_deletes_one_version_with_history_and_keeps_the_other() {
    let server = ServerImpl::default();
    deploy(&server, model("two", false, "e")).await;
    let v1 = definition_key(&server, "two", 1).await;
    let finished = create(&server, "two").await;
    eventually("the v1 instance completes", || {
        server
            .store
            .process_instance(finished)
            .is_some_and(|r| r.state == ProcessInstanceState::Completed)
    })
    .await;
    deploy(&server, model("two", true, "e2")).await;
    let v2 = definition_key(&server, "two", 2).await;
    let running = create(&server, "two").await;
    eventually("the v2 instance projects", || {
        server.store.process_instance(running).is_some()
    })
    .await;

    match delete(&server, &v1.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => {
            assert_eq!(r.resource_key.0, v1.to_string());
        }
        other => panic!("expected 200, got {other:?}"),
    }
    run_deferred_cleanups(&server).await;
    eventually("v1 and its finished instance are gone", || {
        server.store.process_definition_by_key(v1).is_none()
            && server.store.process_instance(finished).is_none()
    })
    .await;
    assert!(server.store.process_definition_by_key(v2).is_some());
    assert!(server.store.process_instance(running).is_some());

    // The Explorer's version selector reads `GET /console/api/process-definition-versions`.
    #[cfg(feature = "console")]
    {
        use nanobpm_console_api::apis::instances::{
            Instances as _, ListProcessDefinitionVersionsResponse as VersionsResp,
        };
        let host = headers::Host::from(http::uri::Authority::from_static("localhost"));
        let VersionsResp::Status200_OnePageOfVersions(page) = server
            .list_process_definition_versions(
                &http::Method::GET,
                &host,
                &axum_extra::extract::CookieJar::new(),
                &nanobpm_console_api::models::ListProcessDefinitionVersionsQueryParams {
                    process_definition_id: "two".into(),
                    page: None,
                    page_size: None,
                },
            )
            .await
            .expect("versions list");
        let versions: Vec<i32> = page.items.iter().map(|v| v.version).collect();
        assert_eq!(versions, vec![2], "only v2 remains in the version selector");
    }
}

/// The deletion fence held attempt for `key` on partition `p` of `node`.
async fn held_fence(node: &ServerImpl, p: u64, key: Key) -> Option<u64> {
    node.engine_handle_for(p)
        .expect("partition hosted")
        .with(move |journal| journal.engine().state().deletion_fence_held_attempt(key))
        .await
}

/// #2473 regression: in a multi-node RF=1 cluster, partition 0's owner
/// crashed after opening a deletion attempt and fencing a partition it
/// does not host, before any decision. Recovery on partition 0's leader
/// cannot read that partition's fences (`engine_handle_for` is `None`
/// there); it must still release the fence, through the durable outbox
/// delivered to the remote partition's owner, so creation is not blocked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_releases_a_fence_on_a_partition_the_deployment_leader_does_not_host() {
    let (n0, n1) = crate::subscription_placement_tests::two_node_cluster().await;
    n0.deploy_centralized(
        vec![(
            "straight.bpmn".into(),
            crate::subscription_placement_tests::STRAIGHT_THROUGH_BPMN.into(),
        )],
        "<default>".into(),
    )
    .await
    .expect("deploy");
    let remote = (1..4)
        .find(|p| n0.engine_handle_for(*p).is_none())
        .expect("node 0 does not host every partition");
    assert!(n1.engine_handle_for(remote).is_some(), "node 1 owns it");
    let key = n0
        .engine_handle_for(0)
        .expect("node 0 hosts partition 0")
        .with(|j| {
            j.engine()
                .state()
                .latest_active_process("straight-through")
                .map(|p| p.key)
        })
        .await
        .expect("deployed on partition 0");
    // The crashed owner's footprint: attempt 1 opened on partition 0 and
    // fenced on the remote partition, no decision or abort.
    n0.engine_handle_for(0)
        .expect("hosted")
        .with(move |j| {
            j.apply_synced(Command::BeginResourceDeletion {
                resource_key: key,
                drain: true,
            })
        })
        .await
        .expect("begin applies");
    n1.engine_handle_for(remote)
        .expect("hosted")
        .with(move |j| {
            j.apply_synced(Command::FenceResourceDeletion {
                resource_key: key,
                release: false,
                attempt: 1,
                drain: true,
            })
        })
        .await
        .expect("fence applies");
    assert_eq!(held_fence(&n1, remote, key).await, Some(1));

    assert!(n0.leads_deployment_partition());
    assert_eq!(n0.reconcile_resource_deletion_attempts().await, 1);
    for _ in 0..300 {
        if held_fence(&n1, remote, key).await.is_none() {
            break;
        }
        n0.drain_resource_deletion_release_outbox().await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        held_fence(&n1, remote, key).await,
        None,
        "the remote partition's fence is released by recovery"
    );
    assert!(
        n0.engine_handle_for(0)
            .expect("hosted")
            .with(|j| j.engine().state().deletion_release_outbox.is_empty())
            .await,
        "the release was acknowledged"
    );
}

/// #2478 review: the production DRD `deleteHistory` path runs the
/// owned-partition Raft fence before enumerating evaluations. A replica that
/// lags its leader (fence fails) answers 503 without scheduling a partial
/// history batch; once the fence passes, a retry re-drives the cleanup and
/// the batch covers every evaluation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drd_delete_history_fails_closed_on_a_lagging_raft_fence() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use nanobpm_gateway_rest::apis::decision_definition::EvaluateDecisionResponse as EvalResp;
    let server = ServerImpl::default();
    let xml = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="fence-drg" name="fence-drg">
          <decision id="fenced" name="fenced">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(xml).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "fence-drg.dmn".to_string());
    server
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![drg],
            &drg_names,
            "<default>",
        )
        .await
        .expect("dmn deploy succeeds");
    let drd_key = || {
        server
            .store
            .decision_requirements()
            .into_iter()
            .find(|d| d.drg_id == "fence-drg")
            .map(|d| d.drg_key)
    };
    eventually("drd projects", || drd_key().is_some()).await;
    let drd = drd_key().expect("drd projected");
    for _ in 0..2 {
        let mut variables = std::collections::HashMap::new();
        variables.insert(
            "lang".to_string(),
            nanobpm_gateway_rest::types::Object(serde_json::json!("en")),
        );
        let mut by_id = models::DecisionEvaluationById::new("fenced".to_string());
        by_id.variables = Some(variables);
        let body = models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id);
        match server
            .evaluate_decision_impl(&body)
            .await
            .expect("response")
        {
            EvalResp::Status200_TheDecisionWasEvaluated(_) => {}
            other => panic!("expected 200 evaluation, got {other:?}"),
        }
    }
    let instances = || {
        server
            .store
            .decision_instances()
            .into_iter()
            .filter(|r| r.decision_requirements_key == drd)
            .count()
    };
    eventually("decision instances project", || instances() == 2).await;

    server
        .owned_partitions_raft_fence_fault
        .store(true, std::sync::atomic::Ordering::SeqCst);
    match delete(&server, &drd.to_string(), true).await {
        Resp::Status503_TheServiceIsCurrentlyUnavailable(_) => {}
        other => panic!("a lagging fence must fail the deletion 503, got {other:?}"),
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(instances(), 2, "no partial history batch may run");

    server
        .owned_partitions_raft_fence_fault
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let batch = match delete(&server, &drd.to_string(), true).await {
        Resp::Status200_TheResourceIsDeleted(r) => match r.batch_operation {
            types::Nullable::Present(b) => b,
            types::Nullable::Null => panic!("the retry must schedule the history batch"),
        },
        other => panic!("retry must re-drive the DRD cleanup, got {other:?}"),
    };
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: batch.batch_operation_key,
    };
    let mut settled = None;
    for _ in 0..2_000 {
        let GetResp::Status200_TheBatchOperationWasFound(r) =
            server.get_batch_operation_impl(&path).await.unwrap()
        else {
            panic!("batch must be found");
        };
        if r.state != models::BatchOperationStateEnum::Active {
            settled = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let settled = settled.expect("batch settles");
    assert_eq!(
        settled.operations_total_count, 2,
        "every evaluation enumerated"
    );
    assert_eq!(settled.operations_failed_count, 0);
    eventually("the DRD's history is gone", || instances() == 0).await;
}

/// #3284: a stalled deployment-log reconcile pass (parked forever on a lost
/// quorum or a stalled journal) must not delay the finalize of a drained
/// deletion. The production registration runs the deletion reconcile on its
/// own loop, so the drain completes within one bounded pass.
#[tokio::test]
async fn stalled_deployment_reconcile_does_not_delay_drained_deletion_finalize() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let server = build_server_in_memory(journals, topology);
    deploy(&server, model("stalled", true, "e")).await;
    let def = definition_key(&server, "stalled", 1).await;
    let p1 = nanobpmn_engine_core::compose_key(1, 0);
    let events = server
        .apply_partition_command_ref(
            p1,
            Command::CreateInstance {
                process_id: String::new(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: Some(def),
                version: None,
            },
            None,
        )
        .await
        .expect("a live instance on partition 1");
    let instance_key = events
        .0
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("created");
    server
        .delete_resource_local(def, None, false)
        .await
        .expect("accepted while partition 1 drains");
    server
        .apply_partition_command_ref(
            p1,
            Command::CancelInstance {
                instance_key,
                terminate_suspended: false,
            },
            None,
        )
        .await
        .map(|_| ())
        .expect("the running instance ends");
    let handle = server.engine_handle_for(1).expect("single node hosts all");
    let draining = || {
        let handle = handle.clone();
        async move {
            handle
                .with(move |j| {
                    j.engine()
                        .state()
                        .draining_resource_deletions
                        .contains_key(&def)
                })
                .await
        }
    };
    assert!(draining().await, "drained but not yet finalized");

    // A deployment-log pass that never completes.
    let loops = server.spawn_background_reconcilers_with(
        std::time::Duration::from_millis(10),
        Some(|_: ServerImpl| std::future::pending::<()>()),
    );
    let finalized = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while draining().await {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    for l in &loops {
        l.abort();
    }
    assert!(
        finalized.is_ok(),
        "a stalled deployment-log reconcile must not delay the finalize"
    );
}

/// #3284: the stall warning bounds the wait it reports, never the work: a
/// pass past its bound is reported stalled and still runs to completion.
#[tokio::test]
async fn warn_if_stalled_reports_the_bound_and_still_completes() {
    let (out, stalled) = warn_if_stalled(std::time::Duration::from_millis(5), "test", async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        7
    })
    .await;
    assert_eq!((out, stalled), (7, true));
    assert_eq!(
        warn_if_stalled(std::time::Duration::from_secs(5), "test", async { 3 }).await,
        (3, false)
    );
}

/// #3518 RED/GREEN: under enforcement, the resource-deletion grant alone
/// suffices for the `deleteHistory` cleanup it triggers. The batch items
/// (`DeleteDecisionInstance` here, `DeleteProcessInstanceHistory` for a
/// process) are internal work authorized by the deletion, not separate
/// requests of the caller, so a caller without any
/// `DELETE_*_INSTANCE` grant still gets a fully completed batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resource_deletion_grant_suffices_for_history_cleanup() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use nanobpm_gateway_rest::apis::decision_definition::EvaluateDecisionResponse as EvalResp;
    use nanobpmn_engine_core::CallerClaims;
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    use nanobpmn_engine_core::identity::{
        AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
        ResourceMatcher,
    };
    let server = ServerImpl::default();
    let dmn = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greeting-drg" name="greeting-drg">
          <decision id="greeting" name="greeting">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(dmn).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "greeting-drg.dmn".to_string());
    server
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![drg],
            &drg_names,
            "<default>",
        )
        .await
        .expect("dmn deploy succeeds");
    let drd_key = || {
        server
            .store
            .decision_requirements()
            .into_iter()
            .find(|d| d.drg_id == "greeting-drg")
            .map(|d| d.drg_key)
    };
    eventually("drd projects", || drd_key().is_some()).await;
    let drd = drd_key().expect("drd projected");
    for _ in 0..2 {
        let mut variables = std::collections::HashMap::new();
        variables.insert(
            "lang".to_string(),
            nanobpm_gateway_rest::types::Object(serde_json::json!("en")),
        );
        let mut by_id = models::DecisionEvaluationById::new("greeting".to_string());
        by_id.variables = Some(variables);
        let body = models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id);
        match server
            .evaluate_decision_impl(&body)
            .await
            .expect("response")
        {
            EvalResp::Status200_TheDecisionWasEvaluated(_) => {}
            other => panic!("expected 200 evaluation, got {other:?}"),
        }
    }
    let instances = || {
        server
            .store
            .decision_instances()
            .into_iter()
            .filter(|r| r.decision_requirements_key == drd)
            .count()
    };
    eventually("decision instances project", || instances() == 2).await;
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    server
        .apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "alice".into(),
            resource_type: AuthorizationResourceType::Resource,
            resource: ResourceMatcher::Any,
            permissions: [PermissionType::DeleteResource].into_iter().collect(),
        }))
        .await
        .expect("grant applies");
    let batch = match nano_server_storage::caller_scope::scope(
        Some(CallerClaims::user("alice")),
        delete(&server, &drd.to_string(), true),
    )
    .await
    {
        Resp::Status200_TheResourceIsDeleted(r) => match r.batch_operation {
            types::Nullable::Present(b) => b,
            types::Nullable::Null => panic!("deleteHistory on a DRD returns a batch"),
        },
        other => panic!("the resource grant authorizes the deletion, got {other:?}"),
    };
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: batch.batch_operation_key,
    };
    let mut settled = None;
    for _ in 0..2_000 {
        let GetResp::Status200_TheBatchOperationWasFound(r) =
            server.get_batch_operation_impl(&path).await.unwrap()
        else {
            panic!("batch must be found");
        };
        if r.state != models::BatchOperationStateEnum::Active {
            settled = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let settled = settled.expect("batch settles");
    assert_eq!(settled.operations_failed_count, 0, "{settled:?}");
    assert_eq!(settled.state, models::BatchOperationStateEnum::Completed);
    eventually("the DRD's decision history is gone", || instances() == 0).await;
}

/// #3518 RED/GREEN: the process-history half of the cleanup. Under
/// enforcement, a caller holding only `RESOURCE DELETE_RESOURCE` (no
/// `DELETE_PROCESS_INSTANCE`) drives a resource deletion's history
/// cleanup item for a nonempty history, and the history is deleted. The
/// item step is the exact one the immediate and retry `deleteHistory`
/// paths hand to the batch driver, so dropping its internal scope fails
/// this test with a permission denial.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resource_deletion_grant_suffices_for_process_history_cleanup() {
    use nanobpmn_engine_core::CallerClaims;
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    use nanobpmn_engine_core::identity::{
        AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
        ResourceMatcher,
    };
    let server = ServerImpl::default();
    deploy(&server, model("straight", false, "e")).await;
    let a = create(&server, "straight").await;
    let b = create(&server, "straight").await;
    eventually("both instances complete", || {
        [a, b].iter().all(|k| {
            server
                .store
                .process_instance(*k)
                .is_some_and(|r| r.state == ProcessInstanceState::Completed)
        })
    })
    .await;
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    server
        .apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "alice".into(),
            resource_type: AuthorizationResourceType::Resource,
            resource: ResourceMatcher::Any,
            permissions: [PermissionType::DeleteResource].into_iter().collect(),
        }))
        .await
        .expect("grant applies");
    // Control: the bare item, as alice, is denied (she has no
    // DELETE_PROCESS_INSTANCE grant), so the test exercises enforcement.
    let bare = nano_server_storage::caller_scope::scope(
        Some(CallerClaims::user("alice")),
        server.delete_history_batch_item(a, None),
    )
    .await;
    assert!(
        bare.is_err(),
        "enforcement must deny the bare item: {bare:?}"
    );
    for instance in [a, b] {
        let r = nano_server_storage::caller_scope::scope(
            Some(CallerClaims::user("alice")),
            server.resource_history_cleanup_item(instance, None),
        )
        .await;
        assert_eq!(r, Ok(()), "the resource grant authorizes the cleanup");
    }
    eventually("history is gone", || {
        server.store.process_instance(a).is_none() && server.store.process_instance(b).is_none()
    })
    .await;
}

/// #2828 review: an unauthorized caller fails fast with 403, and a
/// preflight that times out or cannot read the partition refuses (503)
/// instead of letting the deletion attempt and its fences — which block
/// instance creation for everyone — be committed.
#[test]
fn refuses_unauthorized_and_fails_closed_on_timeout() {
    let refused = deletion_preflight_outcome(Some(Err(EngineError::AuthorizationRejected {
        kind: AuthorizationRejectionType::Forbidden,
        message: "no DELETE_PROCESS".into(),
    })));
    assert_eq!(refused.map_err(|(s, _)| s), Err(403));
    let timed_out = deletion_preflight_outcome(None);
    assert_eq!(timed_out.map_err(|(s, _)| s), Err(503));
    assert_eq!(deletion_preflight_outcome(Some(Ok(()))), Ok(()));
}
