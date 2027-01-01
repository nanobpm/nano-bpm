use super::*;
use crate::ended_instances::ended_definition_instance_keys;
use crate::rest::{PeerUsageError, collect_peer_usage_pages, usage_metrics_page_from_peer};

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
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

fn waiting() -> ProcessDefinition {
    ProcessBuilder::new("waiting")
        .start_event("s")
        .user_task("wait")
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("valid process")
}

fn straight() -> ProcessDefinition {
    ProcessBuilder::new("straight")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process")
}

async fn delete(
    server: &ServerImpl,
    key: &str,
) -> apis::process_instance::DeleteProcessInstanceResponse {
    server
        .delete_process_instance_impl(
            &models::DeleteProcessInstancePathParams {
                process_instance_key: key.to_string(),
            },
            &None,
        )
        .await
        .expect("handler returns a response")
}

async fn search_total(server: &ServerImpl) -> i64 {
    use apis::process_instance::SearchProcessInstancesResponse as Resp;
    match server.search_process_instances_impl(&None).await.unwrap() {
        Resp::Status200_TheProcessInstanceSearchResult(r) => r.page.total_items,
        other => panic!("expected a search result, got {other:?}"),
    }
}

/// A live instance is rejected (409, history intact); once terminated it
/// is deleted (204) with its element instances and variables; a second
/// delete and a malformed key are 404.
#[tokio::test]
async fn single_deletion_rejects_live_and_deletes_ended() {
    use apis::process_instance::DeleteProcessInstanceResponse as Resp;
    let server = ServerImpl::default();
    deploy(&server, waiting()).await;
    let key = create(&server, "waiting").await;
    eventually("instance projects", || {
        server.store.process_instance(key).is_some()
    })
    .await;

    let live = delete(&server, &key.to_string()).await;
    assert!(
        matches!(
            live,
            Resp::Status409_TheProcessInstanceIsNotInACompletedOrTerminatedStateAndCannotBeDeleted(
                _
            )
        ),
        "live instance must be 409, got {live:?}"
    );
    assert!(server.store.process_instance(key).is_some());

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
    assert!(
        server
            .store
            .element_instances()
            .iter()
            .any(|e| e.instance_key == key)
    );

    let ok = delete(&server, &key.to_string()).await;
    assert!(
        matches!(ok, Resp::Status204_TheProcessInstanceIsMarkedForDeletion),
        "ended instance must be 204, got {ok:?}"
    );
    eventually("history is gone", || {
        server.store.process_instance(key).is_none()
            && !server
                .store
                .element_instances()
                .iter()
                .any(|e| e.instance_key == key)
            && !server
                .store
                .variables()
                .iter()
                .any(|v| v.instance_key == key)
    })
    .await;

    assert!(matches!(
        delete(&server, &key.to_string()).await,
        Resp::Status404_TheProcessInstanceIsNotFound(_)
    ));
    assert!(matches!(
        delete(&server, "not-a-key").await,
        Resp::Status404_TheProcessInstanceIsNotFound(_)
    ));
}

/// #1948 review: both `batchOperationId` and `batchOperationKey` in the
/// filter is a 400, before any batch is minted (the shared
/// `ProcessInstanceFilter` contract).
#[tokio::test]
async fn batch_deletion_rejects_both_batch_operation_id_and_key() {
    use apis::process_instance::DeleteProcessInstancesBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    let mut filter = models::ProcessInstanceFilter::new();
    filter.batch_operation_id = Some(models::StringFilterProperty::String("1".into()));
    filter.batch_operation_key = Some(models::StringFilterProperty::String("1".into()));
    let resp = server
        .delete_process_instances_batch_operation_impl(
            &models::ProcessInstanceDeletionBatchOperationRequest::new(filter),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            resp,
            Resp::Status400_TheProcessInstanceBatchOperationFailed(_)
        ),
        "got {resp:?}"
    );
}

/// #1948 review: a selected instance whose (transitive) ancestor is also
/// selected is dropped — the ancestor's deletion removes it — while a child
/// selected on its own (ancestor not selected) is kept.
#[test]
fn dedupe_drops_only_descendants_of_selected_ancestors() {
    let parents: std::collections::HashMap<u64, u64> =
        [(2, 1), (3, 2), (5, 4)].into_iter().collect();
    let parent_of = |k: u64| parents.get(&k).copied();
    assert_eq!(
        dedupe_selected_descendants(vec![1, 3, 5, 6], parent_of),
        vec![1, 5, 6]
    );
    assert_eq!(
        dedupe_selected_descendants(vec![3, 5], parent_of),
        vec![3, 5]
    );
    // A corrupt parent cycle terminates.
    let cyclic = |k: u64| Some(k + 100);
    assert_eq!(dedupe_selected_descendants(vec![1], cyclic), vec![1]);
}

fn history_row(key: u64, def: &str, state: ProcessInstanceState) -> readstore::ProcessInstanceRow {
    readstore::ProcessInstanceRow {
        key,
        process_id: "p".to_string(),
        process_definition_id: "p".to_string(),
        process_definition_key: def.to_string(),
        version: 1,
        state,
        start_date_ms: 0,
        has_incident: false,
        tags: vec![],
        business_id: None,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
        suspended_date_ms: None,
        end_date_ms: None,
    }
}

/// A read over `rows` that honours the pushdown exactly, and refuses an
/// unconstrained one: the selection must never read the whole table (#4311).
fn pushed_read(
    rows: &[readstore::ProcessInstanceRow],
) -> impl Fn(&readstore::RowPushdown) -> Result<Vec<readstore::ProcessInstanceRow>, String> + '_ {
    |p| {
        if p.keys.is_none() && p.definition_keys.is_none() {
            return Err("unconstrained read".to_string());
        }
        Ok(rows
            .iter()
            .filter(|r| p.keys.as_ref().is_none_or(|k| k.contains(&r.key)))
            .filter(|r| {
                p.definition_keys
                    .as_ref()
                    .is_none_or(|d| d.contains(&r.process_definition_key))
            })
            .filter(|r| p.states.as_ref().is_none_or(|s| s.contains(&r.state)))
            .cloned()
            .collect())
    }
}

/// #4311 review: the ancestor walk reads only the frontier of newly found
/// parents, one level at a time; every ancestor is requested exactly once.
#[test]
fn ended_history_selection_walks_ancestors_by_frontier() {
    let depth = 20u64;
    let mut rows: Vec<_> = (1000..1100)
        .map(|k| history_row(k, "7", ProcessInstanceState::Completed))
        .collect();
    let mut leaf = history_row(1, "7", ProcessInstanceState::Completed);
    leaf.parent_process_instance_key = Some(2);
    rows.push(leaf);
    for k in 2..=depth {
        let mut a = history_row(k, "9", ProcessInstanceState::Completed);
        a.parent_process_instance_key = (k < depth).then_some(k + 1);
        rows.push(a);
    }
    let keyed = std::cell::RefCell::new(Vec::new());
    let read = pushed_read(&rows);
    let got = ended_definition_instance_keys(
        |p| {
            if let Some(k) = &p.keys {
                keyed.borrow_mut().push(k.clone());
            }
            read(p)
        },
        &[7],
    )
    .expect("selection");
    assert!(got.contains(&1) && got.len() == 101, "got {got:?}");
    let expected: Vec<Vec<u64>> = (2..=depth).map(|k| vec![k]).collect();
    assert_eq!(keyed.into_inner(), expected);
}

/// A corrupt parent cycle through another definition ends the ancestor walk.
#[test]
fn ended_history_selection_survives_a_parent_cycle() {
    let mut a = history_row(1, "7", ProcessInstanceState::Completed);
    a.parent_process_instance_key = Some(2);
    let mut b = history_row(2, "9", ProcessInstanceState::Completed);
    b.parent_process_instance_key = Some(3);
    let mut c = history_row(3, "9", ProcessInstanceState::Completed);
    c.parent_process_instance_key = Some(2);
    let rows = vec![a, b, c];
    assert_eq!(
        ended_definition_instance_keys(pushed_read(&rows), &[7]),
        Ok(vec![1])
    );
}

/// #2281: a failed live+archive enumeration FAILS the `deleteHistory`
/// selection — it must never degrade to the live store alone, which left
/// archived history behind while the batch reported completed.
#[test]
fn ended_history_selection_fails_when_the_archive_is_unreadable() {
    let err = ended_definition_instance_keys(|_| Err("archive unreadable"), &[7]).unwrap_err();
    assert!(err.contains("archive unreadable"), "got {err}");
    // A failed ANCESTOR read fails the selection too.
    let mut child = history_row(2, "7", ProcessInstanceState::Completed);
    child.parent_process_instance_key = Some(1);
    let err = ended_definition_instance_keys(
        |p| match p.keys {
            Some(_) => Err("archive unreadable"),
            None => Ok(vec![child.clone()]),
        },
        &[7],
    )
    .unwrap_err();
    assert!(err.contains("archive unreadable"), "got {err}");
}

/// #2281: the selection keeps exactly the ENDED instances of the given
/// definitions, sorted and deduplicated.
#[test]
fn ended_history_selection_keeps_only_ended_instances_of_the_definition() {
    let rows = vec![
        history_row(5, "7", ProcessInstanceState::Terminated),
        history_row(1, "7", ProcessInstanceState::Completed),
        history_row(2, "7", ProcessInstanceState::Active),
        history_row(3, "8", ProcessInstanceState::Completed),
        history_row(4, "7", ProcessInstanceState::Suspended),
    ];
    assert_eq!(
        ended_definition_instance_keys(pushed_read(&rows), &[7]),
        Ok(vec![1, 5])
    );
}

/// #2281 review: each node dedupes its own selection from the parent
/// links in its enumeration, so a peer's listing never returns a child
/// whose ended ancestor it also returns (the coordinator cannot see the
/// peer's parent rows), while a child of an unselected parent is kept.
#[test]
fn ended_history_selection_drops_descendants_of_selected_ancestors() {
    let mut child = history_row(2, "7", ProcessInstanceState::Completed);
    child.parent_process_instance_key = Some(1);
    let mut grandchild = history_row(3, "9", ProcessInstanceState::Completed);
    grandchild.parent_process_instance_key = Some(2);
    let mut great = history_row(4, "7", ProcessInstanceState::Completed);
    great.parent_process_instance_key = Some(3);
    let mut orphan = history_row(6, "7", ProcessInstanceState::Completed);
    orphan.parent_process_instance_key = Some(5);
    let rows = vec![
        history_row(1, "7", ProcessInstanceState::Completed),
        child,
        grandchild,
        great,
        history_row(5, "9", ProcessInstanceState::Active),
        orphan,
    ];
    assert_eq!(
        ended_definition_instance_keys(pushed_read(&rows), &[7]),
        Ok(vec![1, 6])
    );
}

/// #1948 review: an ended instance that retention pruned into the
/// file-backed terminal archive must still be selected — and deleted — by
/// the batch deletion endpoint, exactly as the single-instance endpoint
/// reaches it via `try_process_instance_any`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_deletion_selects_instances_pruned_into_the_archive() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use apis::process_instance::DeleteProcessInstancesBatchOperationResponse as CreateResp;
    let dir = std::env::temp_dir().join(format!(
        "nano-1948-batch-archive-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let journal = Journal::in_memory();
    let pid = journal.partition_id();
    let shard = Arc::new(
        nano_server_storage::readstore::ReadStore::open(Some(&dir.join("read-model.sqlite")))
            .unwrap(),
    );
    let store = Arc::new(ReadModel::from_shards(vec![(pid, Arc::clone(&shard))]));
    let server = build_server(vec![journal], store, cluster::Topology::single(1));
    deploy(&server, straight()).await;
    let pruned = create(&server, "straight").await;
    let kept = create(&server, "straight").await;
    eventually("both instances project as ended", || {
        [pruned, kept].iter().all(|k| {
            server
                .store
                .process_instance(*k)
                .is_some_and(|r| r.state == ProcessInstanceState::Completed)
        })
    })
    .await;
    // Only archived instances are pruned, and the capture worker archives (#4495).
    eventually("both instances are archived", || !shard.captures_pending()).await;
    shard.prune_terminal_instances(1, 0).unwrap();
    assert!(
        server.store.process_instance(pruned).is_none(),
        "not pruned"
    );
    assert!(
        server
            .store
            .try_process_instance_any(pruned)
            .unwrap()
            .is_some()
    );

    let mut filter = models::ProcessInstanceFilter::new();
    filter.process_instance_key = Some(
        models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(models::ProcessInstanceKey(
            pruned.to_string(),
        )),
    );
    let created = match server
        .delete_process_instances_batch_operation_impl(
            &models::ProcessInstanceDeletionBatchOperationRequest::new(filter),
        )
        .await
        .unwrap()
    {
        CreateResp::Status200_TheBatchOperationRequestWasCreated(r) => r,
        other => panic!("expected 200, got {other:?}"),
    };
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: created.batch_operation_key,
    };
    let mut batch = None;
    for _ in 0..2_000 {
        let GetResp::Status200_TheBatchOperationWasFound(r) =
            server.get_batch_operation_impl(&path).await.unwrap()
        else {
            panic!("batch must be found");
        };
        if r.state != models::BatchOperationStateEnum::Active {
            batch = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let batch = batch.expect("batch settles");
    assert_eq!(batch.state, models::BatchOperationStateEnum::Completed);
    assert_eq!(batch.operations_total_count, 1);
    assert_eq!(batch.operations_completed_count, 1);
    eventually("archived deletion projects", || {
        server
            .store
            .try_process_instance_any(pruned)
            .is_ok_and(|r| r.is_none())
    })
    .await;
    assert!(server.store.process_instance(kept).is_some());
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1948 review: an archive-only instance has no live secondary data, so a
/// NEGATED variable filter (`$exists:false`) — at top level or inside an
/// `$or` clause — must not select it (it would match the ABSENT variables
/// and delete history the filter excludes). Fail closed: such filters
/// select live rows only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_deletion_negated_variable_filter_never_selects_archived_instances() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use apis::process_instance::DeleteProcessInstancesBatchOperationResponse as CreateResp;
    let dir = std::env::temp_dir().join(format!(
        "nano-1948-batch-archive-negvar-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let journal = Journal::in_memory();
    let pid = journal.partition_id();
    let shard = Arc::new(
        nano_server_storage::readstore::ReadStore::open(Some(&dir.join("read-model.sqlite")))
            .unwrap(),
    );
    let store = Arc::new(ReadModel::from_shards(vec![(pid, Arc::clone(&shard))]));
    let server = build_server(vec![journal], store, cluster::Topology::single(1));
    deploy(&server, straight()).await;
    let pruned = create(&server, "straight").await;
    let kept = create(&server, "straight").await;
    eventually("both instances project as ended", || {
        [pruned, kept].iter().all(|k| {
            server
                .store
                .process_instance(*k)
                .is_some_and(|r| r.state == ProcessInstanceState::Completed)
        })
    })
    .await;
    // Only archived instances are pruned, and the capture worker archives (#4495).
    eventually("both instances are archived", || !shard.captures_pending()).await;
    shard.prune_terminal_instances(1, 0).unwrap();
    assert!(
        server.store.process_instance(pruned).is_none(),
        "not pruned"
    );

    let absent = || {
        Some(vec![models::VariableValueFilterProperty::new(
            "keep".to_string(),
            models::StringFilterProperty::AdvancedStringFilter(models::AdvancedStringFilter {
                dollar_exists: Some(false),
                ..models::AdvancedStringFilter::new()
            }),
        )])
    };
    let key_filter = || {
        Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(pruned.to_string()),
            ),
        )
    };
    let mut top = models::ProcessInstanceFilter::new();
    top.process_instance_key = key_filter();
    top.variables = absent();
    let mut in_or = models::ProcessInstanceFilter::new();
    in_or.process_instance_key = key_filter();
    let mut clause = models::ProcessInstanceFilterFields::new();
    clause.variables = absent();
    in_or.dollar_or = Some(vec![clause]);
    for filter in [top, in_or] {
        let created = match server
            .delete_process_instances_batch_operation_impl(
                &models::ProcessInstanceDeletionBatchOperationRequest::new(filter),
            )
            .await
            .unwrap()
        {
            CreateResp::Status200_TheBatchOperationRequestWasCreated(r) => r,
            other => panic!("expected 200, got {other:?}"),
        };
        let path = models::GetBatchOperationPathParams {
            batch_operation_key: created.batch_operation_key,
        };
        let GetResp::Status200_TheBatchOperationWasFound(r) =
            server.get_batch_operation_impl(&path).await.unwrap()
        else {
            panic!("batch must be found");
        };
        assert_eq!(r.operations_total_count, 0, "archived instance selected");
    }
    assert!(
        server
            .store
            .try_process_instance_any(pruned)
            .unwrap()
            .is_some(),
        "archived history must survive"
    );
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Load-shaped (#1948): batch-delete ~10k ended instances by filter. The
/// batch runs through the shared seam to COMPLETED with every item
/// completed and none failed; search totals drop by exactly that many and
/// the read model shrinks, while a live instance is neither enqueued nor
/// deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_deletion_of_10k_ended_instances_shrinks_the_read_model() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use apis::process_instance::DeleteProcessInstancesBatchOperationResponse as CreateResp;
    const N: usize = 10_000;
    let server = ServerImpl::default();
    deploy(&server, straight()).await;
    deploy(&server, waiting()).await;
    let live = create(&server, "waiting").await;
    let mut ended = Vec::with_capacity(N);
    for _ in 0..N {
        ended.push(create(&server, "straight").await);
    }
    eventually("all instances project as ended", || {
        server.store.process_instance(live).is_some()
            && ended.iter().all(|k| {
                server
                    .store
                    .process_instance(*k)
                    .is_some_and(|r| r.state == ProcessInstanceState::Completed)
            })
    })
    .await;
    let total_before = search_total(&server).await;
    let elements_before = server.store.element_instances().len();
    assert_eq!(total_before, (N + 1) as i64);

    let created = match server
        .delete_process_instances_batch_operation_impl(
            &models::ProcessInstanceDeletionBatchOperationRequest::new(
                models::ProcessInstanceFilter::new(),
            ),
        )
        .await
        .unwrap()
    {
        CreateResp::Status200_TheBatchOperationRequestWasCreated(r) => r,
        other => panic!("expected 200, got {other:?}"),
    };
    assert_eq!(
        created.batch_operation_type,
        models::BatchOperationTypeEnum::DeleteProcessInstance
    );
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: created.batch_operation_key,
    };
    let mut batch = None;
    for _ in 0..12_000 {
        let GetResp::Status200_TheBatchOperationWasFound(r) =
            server.get_batch_operation_impl(&path).await.unwrap()
        else {
            panic!("batch must be found");
        };
        if r.state != models::BatchOperationStateEnum::Active {
            batch = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let batch = batch.expect("batch settles");
    assert_eq!(batch.state, models::BatchOperationStateEnum::Completed);
    assert_eq!(batch.operations_total_count, N as i32);
    assert_eq!(batch.operations_completed_count, N as i32);
    assert_eq!(batch.operations_failed_count, 0);

    eventually("deletions project", || {
        server.store.process_instances().len() == 1
    })
    .await;
    assert_eq!(search_total(&server).await, 1);
    assert!(server.store.process_instance(live).is_some());
    let elements_after = server.store.element_instances().len();
    assert!(
        elements_after < elements_before / 100,
        "read model must shrink: {elements_before} -> {elements_after}"
    );
    assert!(
        server
            .store
            .element_instances()
            .iter()
            .all(|e| e.instance_key == live)
    );
}

async fn usage(
    server: &ServerImpl,
    start: &str,
    end: &str,
    with_tenants: bool,
) -> apis::system::GetUsageMetricsResponse {
    server
        .get_usage_metrics_impl(&models::GetUsageMetricsQueryParams {
            start_time: start.parse().expect("start"),
            end_time: end.parse().expect("end"),
            tenant_id: None,
            with_tenants: Some(with_tenants),
        })
        .await
        .expect("handler returns a response")
}

/// #3278: `getUsageMetrics` counts started root instances from the durable
/// usage ledger, so an instance whose history was deleted still counts; a
/// window outside the start excludes it, and an inverted window is a 400.
#[tokio::test]
async fn usage_metrics_count_instances_whose_history_was_deleted() {
    use apis::system::GetUsageMetricsResponse as Resp;
    let server = ServerImpl::default();
    deploy(&server, straight()).await;
    let key = create(&server, "straight").await;
    eventually("instance completes", || {
        server
            .store
            .process_instance(key)
            .is_some_and(|r| r.state == ProcessInstanceState::Completed)
    })
    .await;
    assert!(matches!(
        delete(&server, &key.to_string()).await,
        apis::process_instance::DeleteProcessInstanceResponse::Status204_TheProcessInstanceIsMarkedForDeletion
    ));
    eventually("history is gone", || {
        server.store.process_instance(key).is_none()
    })
    .await;

    match usage(
        &server,
        "2000-01-01T00:00:00Z",
        "2999-01-01T00:00:00Z",
        true,
    )
    .await
    {
        Resp::Status200_TheUsageMetricsSearchResult(r) => {
            assert_eq!(r.process_instances, 1, "{r:?}");
            assert_eq!(r.decision_instances, 0);
            assert_eq!(r.assignees, 0);
            assert_eq!(r.active_tenants, 1);
            assert_eq!(r.tenants["<default>"].process_instances, 1);
        }
        other => panic!("expected 200, got {other:?}"),
    }
    match usage(
        &server,
        "2000-01-01T00:00:00Z",
        "2000-01-02T00:00:00Z",
        false,
    )
    .await
    {
        Resp::Status200_TheUsageMetricsSearchResult(r) => {
            assert_eq!(r.process_instances, 0);
            assert!(r.tenants.is_empty());
        }
        other => panic!("expected 200, got {other:?}"),
    }
    assert!(matches!(
        usage(
            &server,
            "2000-01-02T00:00:00Z",
            "2000-01-01T00:00:00Z",
            false
        )
        .await,
        Resp::Status400_TheProvidedDataIsNotValid(_)
    ));
}

/// #3357 review: a node whose owned partitions cannot confirm a
/// leader-applied position (a lagging follower, an isolated former leader)
/// answers usage metrics with an error — as gateway and as peer — never
/// counts that may be stale.
#[tokio::test]
async fn usage_metrics_fail_closed_when_the_raft_fence_fails() {
    use apis::system::GetUsageMetricsResponse as Resp;
    let server = ServerImpl::default();
    server
        .owned_partitions_raft_fence_fault
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        usage(
            &server,
            "2000-01-01T00:00:00Z",
            "2999-01-01T00:00:00Z",
            false
        )
        .await,
        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
    ));
    let peer = server.local_usage_page(0, u64::MAX, None, None).await;
    assert!(matches!(peer, Err((503, _))), "{peer:?}");
}

/// #3357 review: a peer reply is a page; anything but a 200 with a
/// well-formed page fails closed.
#[test]
fn usage_metrics_peer_page_decodes_or_fails_closed() {
    let page = usage_metrics_page_from_peer(
        2,
        200,
        Some(serde_json::json!({"totals": {"tenants": {}}, "next": ["t", "ann"]})),
    )
    .expect("page");
    assert_eq!(page.next, Some(("t".to_string(), "ann".to_string())));
    assert!(usage_metrics_page_from_peer(2, 503, Some(serde_json::json!("x"))).is_err());
    assert!(usage_metrics_page_from_peer(2, 200, None).is_err());
    assert!(
        usage_metrics_page_from_peer(2, 200, Some(serde_json::json!({"tenants": {}}))).is_err(),
        "a bare totals body (pre-paging shape) is malformed"
    );
}

/// #3357 review: a continuation page is served only from the snapshot its
/// first page took; an unknown or missing snapshot id is refused (409),
/// never answered from a different snapshot.
#[tokio::test]
async fn usage_metrics_continuation_is_bound_to_its_snapshot() {
    let server = ServerImpl::default();
    let first = server
        .local_usage_page(0, u64::MAX, None, None)
        .await
        .expect("first page");
    let id = first.snapshot.expect("first page names its snapshot");
    let cursor = Some((String::new(), String::new()));
    let same = server
        .local_usage_page(0, u64::MAX, cursor.clone(), Some(id))
        .await
        .expect("continuation of a held snapshot");
    assert_eq!(same.snapshot, Some(id));
    for (window_end, snap) in [
        (u64::MAX, Some(id.wrapping_add(1))),
        (u64::MAX, None),
        (5, Some(id)),
    ] {
        let gone = server
            .local_usage_page(0, window_end, cursor.clone(), snap)
            .await;
        assert!(
            matches!(gone, Err((409, _))),
            "{snap:?}/{window_end}: {gone:?}"
        );
    }
}

/// #3357 review: the gateway restarts nothing mid-way — a peer that loses
/// its snapshot yields `SnapshotGone`, a page from another snapshot or with
/// no snapshot id fails, and a full pass merges every page.
#[tokio::test]
async fn usage_metrics_peer_paging_never_mixes_snapshots() {
    use nano_server_raft::peer::PeerResult;
    let page = |snapshot: Option<u64>, next: Option<(&str, &str)>, user: &str| PeerResult {
        status: 200,
        body: Some(serde_json::json!({
            "totals": {"tenants": {"t": {"process_instances": 0, "decision_instances": 0, "assignees": [user]}}},
            "next": next,
            "snapshot": snapshot,
        })),
    };
    let run = |replies: Vec<PeerResult>| {
        let replies = std::sync::Mutex::new(replies.into_iter());
        async move {
            collect_peer_usage_pages(2, |_, _| {
                let r = replies.lock().unwrap().next().expect("reply");
                async move { Ok::<_, String>(r) }
            })
            .await
        }
    };
    let ok = run(vec![
        page(Some(7), Some(("t", "a")), "a"),
        page(Some(7), None, "b"),
    ])
    .await
    .expect("one snapshot");
    assert_eq!(ok.tenants["t"].assignees.len(), 2);
    let gone = run(vec![
        page(Some(7), Some(("t", "a")), "a"),
        PeerResult {
            status: 409,
            body: Some(serde_json::json!("gone")),
        },
    ])
    .await;
    assert!(
        matches!(gone, Err(PeerUsageError::SnapshotGone)),
        "{gone:?}"
    );
    let mixed = run(vec![
        page(Some(7), Some(("t", "a")), "a"),
        page(Some(8), None, "b"),
    ])
    .await;
    assert!(matches!(mixed, Err(PeerUsageError::Failed(_))), "{mixed:?}");
    let unnamed = run(vec![page(None, None, "a")]).await;
    assert!(
        matches!(unnamed, Err(PeerUsageError::Failed(_))),
        "{unnamed:?}"
    );
}
