use super::*;

/// Builds an in-memory server holding a single batch operation seeded
/// directly into the store, returning `(server, key)`. Used by the
/// lifecycle/error tests that don't need a live engine.
fn server_with_seeded_batch(
    op_type: models::BatchOperationTypeEnum,
    items: Vec<u64>,
) -> (ServerImpl, u64) {
    let server = ServerImpl::default();
    let key = server.batch_operations.create(
        op_type,
        items.into_iter().map(BatchItem::process_instance).collect(),
    );
    (server, key)
}

#[tokio::test]
async fn a_cancellation_request_mints_a_trackable_batch_operation() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use apis::batch_operation::SearchBatchOperationItemsResponse as ItemsResp;
    use apis::batch_operation::SearchBatchOperationsResponse as SearchResp;
    use apis::process_instance::CancelProcessInstancesBatchOperationResponse as CreateResp;

    let server = ServerImpl::default();

    // A process that parks on a user task so its instance stays ACTIVE (and
    // therefore projected into the read model) while we build the batch.
    let proc = ProcessBuilder::new("to-cancel")
        .start_event("s")
        .user_task("wait")
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("valid user-task process");
    let mut names = std::collections::HashMap::new();
    names.insert("to-cancel".to_string(), "to-cancel.bpmn".to_string());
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

    let (instance_key, _) = server
        .create_for_stream(
            Some("to-cancel".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the instance");

    // Wait until the instance is projected so the batch matches it.
    let mut projected = false;
    for _ in 0..200 {
        if server
            .batch_matched_process_instances(
                &models::ProcessInstanceFilter::new(),
                BatchHierarchyPolicy::HonourFilters,
            )
            .contains(&instance_key)
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(projected, "the instance is projected into the read model");

    // Mint the batch over an all-matching filter.
    let req = models::ProcessInstanceCancellationBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
    );
    let created = match server
        .cancel_process_instances_batch_operation_impl(&req)
        .await
        .expect("creator returns a response")
    {
        CreateResp::Status200_TheBatchOperationRequestWasCreated(r) => r,
        other => panic!("expected a 200 created result, got {other:?}"),
    };
    assert_eq!(
        created.batch_operation_type,
        models::BatchOperationTypeEnum::CancelProcessInstance
    );
    let batch_key = created.batch_operation_key.clone();

    // GET the batch: ACTIVE, of the right type, with the instance counted.
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: batch_key.clone(),
    };
    let got = match server.get_batch_operation_impl(&path).await.unwrap() {
        GetResp::Status200_TheBatchOperationWasFound(r) => r,
        other => panic!("expected a 200 get, got {other:?}"),
    };
    assert_eq!(got.state, models::BatchOperationStateEnum::Active);
    assert_eq!(
        got.batch_operation_type,
        types::Nullable::Present(models::BatchOperationTypeEnum::CancelProcessInstance)
    );
    assert!(got.operations_total_count >= 1);
    assert_eq!(got.operations_completed_count, 0);
    assert_eq!(got.operations_failed_count, 0);

    // SEARCH finds it.
    let found = match server.search_batch_operations_impl(&None).await.unwrap() {
        SearchResp::Status200_TheBatchOperationSearchResult(r) => r,
        other => panic!("expected a 200 search, got {other:?}"),
    };
    assert!(
        found
            .items
            .iter()
            .any(|b| b.batch_operation_key == batch_key)
    );

    // The item-search surfaces the instance as an item of the batch.
    let items = match server
        .search_batch_operation_items_impl(&None)
        .await
        .unwrap()
    {
        ItemsResp::Status200_TheBatchOperationSearchResult(r) => r,
        other => panic!("expected a 200 item search, got {other:?}"),
    };
    assert!(
        items.items.iter().any(|i| {
            i.batch_operation_key == batch_key && i.item_key == instance_key.to_string()
        })
    );
}

#[tokio::test]
async fn suspend_resume_cancel_drive_the_state_machine() {
    use apis::batch_operation::CancelBatchOperationResponse as CancelResp;
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use apis::batch_operation::ResumeBatchOperationResponse as ResumeResp;
    use apis::batch_operation::SuspendBatchOperationResponse as SuspendResp;

    let (server, key) = server_with_seeded_batch(
        models::BatchOperationTypeEnum::CancelProcessInstance,
        Vec::new(),
    );
    let get = |k: u64| {
        let server = server.clone();
        async move {
            let path = models::GetBatchOperationPathParams {
                batch_operation_key: k.to_string(),
            };
            match server.get_batch_operation_impl(&path).await.unwrap() {
                GetResp::Status200_TheBatchOperationWasFound(r) => r,
                other => panic!("expected 200 get, got {other:?}"),
            }
        }
    };

    // ACTIVE → SUSPENDED.
    let suspend = models::SuspendBatchOperationPathParams {
        batch_operation_key: key.to_string(),
    };
    assert!(matches!(
        server.suspend_batch_operation_impl(&suspend).await.unwrap(),
        SuspendResp::Status204_TheBatchOperationPauseRequestWasCreated
    ));
    assert_eq!(
        get(key).await.state,
        models::BatchOperationStateEnum::Suspended
    );

    // SUSPENDED → (resume) ACTIVE.
    let resume = models::ResumeBatchOperationPathParams {
        batch_operation_key: key.to_string(),
    };
    assert!(matches!(
        server.resume_batch_operation_impl(&resume).await.unwrap(),
        ResumeResp::Status204_TheBatchOperationResumeRequestWasCreated
    ));
    assert_eq!(
        get(key).await.state,
        models::BatchOperationStateEnum::Active
    );

    // any → CANCELED (stamps an end date).
    let cancel = models::CancelBatchOperationPathParams {
        batch_operation_key: key.to_string(),
    };
    assert!(matches!(
        server.cancel_batch_operation_impl(&cancel).await.unwrap(),
        CancelResp::Status204_TheBatchOperationCancelRequestWasCreated
    ));
    let after = get(key).await;
    assert_eq!(after.state, models::BatchOperationStateEnum::Canceled);
    assert!(matches!(after.end_date, types::Nullable::Present(_)));
}

#[tokio::test]
async fn canceled_is_terminal_and_rejects_further_transitions() {
    use apis::batch_operation::CancelBatchOperationResponse as CancelResp;
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use apis::batch_operation::ResumeBatchOperationResponse as ResumeResp;
    use apis::batch_operation::SuspendBatchOperationResponse as SuspendResp;

    let (server, key) = server_with_seeded_batch(
        models::BatchOperationTypeEnum::CancelProcessInstance,
        Vec::new(),
    );
    let get = |k: u64| {
        let server = server.clone();
        async move {
            let path = models::GetBatchOperationPathParams {
                batch_operation_key: k.to_string(),
            };
            match server.get_batch_operation_impl(&path).await.unwrap() {
                GetResp::Status200_TheBatchOperationWasFound(r) => r,
                other => panic!("expected 200 get, got {other:?}"),
            }
        }
    };

    // ACTIVE → CANCELED stamps a terminal end date.
    let cancel = models::CancelBatchOperationPathParams {
        batch_operation_key: key.to_string(),
    };
    assert!(matches!(
        server.cancel_batch_operation_impl(&cancel).await.unwrap(),
        CancelResp::Status204_TheBatchOperationCancelRequestWasCreated
    ));
    let stamped = match get(key).await.end_date {
        types::Nullable::Present(dt) => dt,
        types::Nullable::Null => panic!("cancel must stamp an end date"),
    };

    // Leaving CANCELED via suspend or resume is illegal → 400, and the state
    // stays CANCELED (never hops out of a terminal state).
    let suspend = models::SuspendBatchOperationPathParams {
        batch_operation_key: key.to_string(),
    };
    assert!(matches!(
        server.suspend_batch_operation_impl(&suspend).await.unwrap(),
        SuspendResp::Status400_TheProvidedDataIsNotValid(_)
    ));
    let resume = models::ResumeBatchOperationPathParams {
        batch_operation_key: key.to_string(),
    };
    assert!(matches!(
        server.resume_batch_operation_impl(&resume).await.unwrap(),
        ResumeResp::Status400_TheProvidedDataIsNotValid(_)
    ));
    assert_eq!(
        get(key).await.state,
        models::BatchOperationStateEnum::Canceled
    );

    // Re-cancel is an idempotent no-op (204) that never restamps end_date.
    assert!(matches!(
        server.cancel_batch_operation_impl(&cancel).await.unwrap(),
        CancelResp::Status204_TheBatchOperationCancelRequestWasCreated
    ));
    assert_eq!(
        get(key).await.end_date,
        types::Nullable::Present(stamped),
        "a repeated cancel must not restamp the terminal end date"
    );
}

#[tokio::test]
async fn executor_honours_suspend_resume_and_cancel_between_items() {
    // #1551 review (execution-level coverage): the batch executor
    // (`drive_process_instance_batch`) must honour the lifecycle *between*
    // items — suspension blocks the next item, resumption continues
    // processing, and cancellation leaves the remaining items unprocessed
    // without the final `finish` overwriting CANCELED. The store-level state
    // machine is covered above; this drives the real executor loop with a
    // gated per-item closure so the behaviour is pinned deterministically.
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let server = ServerImpl::default();
    // A gate the executor must wait on before applying each item, so the
    // test controls exactly when item N is processed.
    let gate = Arc::new(tokio::sync::Notify::new());
    let started = Arc::new(AtomicUsize::new(0));

    let apply_gate = gate.clone();
    let apply_started = started.clone();
    let key = server.drive_process_instance_batch(
        models::BatchOperationTypeEnum::MigrateProcessInstance,
        [1, 2, 3].map(BatchItem::process_instance).to_vec(),
        move |_server, _item| {
            let gate = apply_gate.clone();
            let started = apply_started.clone();
            async move {
                started.fetch_add(1, Ordering::SeqCst);
                // Park until the test releases this item.
                gate.notified().await;
                Ok(())
            }
        },
    );

    // Poll the store until `want` items have been *started* (bounded).
    let wait_started = |want: usize| {
        let started = started.clone();
        async move {
            for _ in 0..200 {
                if started.load(Ordering::SeqCst) >= want {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("timed out waiting for {want} item(s) to start");
        }
    };
    let state = |k: u64| server.batch_operations.state(k);

    // --- Suspend before the first item: nothing may start. ---
    server
        .batch_operations
        .transition(key, models::BatchOperationStateEnum::Suspended);
    // Give the executor ample opportunity to (incorrectly) start item 1.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        started.load(Ordering::SeqCst),
        0,
        "a suspended batch must not start any item"
    );

    // --- Resume: item 1 starts; release it and let it complete. ---
    server
        .batch_operations
        .transition(key, models::BatchOperationStateEnum::Active);
    wait_started(1).await;
    gate.notify_one();
    // Wait for item 1 to be recorded COMPLETED and item 2 to start.
    wait_started(2).await;

    // --- Suspend again: item 2 is parked on the gate; even after releasing
    // the gate the executor must not start item 3 while suspended. ---
    server
        .batch_operations
        .transition(key, models::BatchOperationStateEnum::Suspended);
    gate.notify_one(); // release item 2
    // Item 2 completes, then the executor parks on the suspended state.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        started.load(Ordering::SeqCst),
        2,
        "a re-suspended batch must not start item 3"
    );

    // --- Cancel while suspended: item 3 never starts, and the terminal
    // CANCELED state is not overwritten by finish(). ---
    server
        .batch_operations
        .transition(key, models::BatchOperationStateEnum::Canceled);
    // The executor is parked in its suspend-poll; the next poll observes the
    // terminal CANCELED state and returns (the `_ => return` arm), so the
    // loop exits without driving item 3 or reaching finish(). Give it time
    // to settle.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        started.load(Ordering::SeqCst),
        2,
        "a canceled batch must not start the remaining item"
    );
    assert_eq!(
        state(key),
        Some(models::BatchOperationStateEnum::Canceled),
        "finish() must not overwrite the terminal CANCELED state"
    );

    // The two processed items are COMPLETED; the unprocessed item stays
    // ACTIVE (never driven to a terminal item state).
    let rec = server.batch_operations.get(key).expect("batch present");
    let item_state = |k: u64| rec.items.iter().find(|i| i.item_key == k).map(|i| i.state);
    use models::BatchOperationItemStateEnum as I;
    assert!(matches!(item_state(1), Some(I::Completed)));
    assert!(matches!(item_state(2), Some(I::Completed)));
    assert!(
        matches!(item_state(3), Some(I::Active)),
        "the unprocessed item stays ACTIVE, never completed/failed"
    );
}

#[tokio::test]
async fn invalid_and_unknown_keys_map_to_400_and_404() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use apis::batch_operation::SuspendBatchOperationResponse as SuspendResp;

    let server = ServerImpl::default();

    // Non-numeric key on GET → 404, as Camunda looks it up as a legacy
    // string id (#2237); the lifecycle endpoints below answer 400.
    let bad = models::GetBatchOperationPathParams {
        batch_operation_key: "not-a-key".to_string(),
    };
    assert!(matches!(
        server.get_batch_operation_impl(&bad).await.unwrap(),
        GetResp::Status404_TheBatchOperationIsNotFound(_)
    ));

    // Well-formed but unknown key → 404.
    let missing = models::GetBatchOperationPathParams {
        batch_operation_key: "999999".to_string(),
    };
    assert!(matches!(
        server.get_batch_operation_impl(&missing).await.unwrap(),
        GetResp::Status404_TheBatchOperationIsNotFound(_)
    ));

    // Lifecycle endpoints map the same way.
    let bad_suspend = models::SuspendBatchOperationPathParams {
        batch_operation_key: "nope".to_string(),
    };
    assert!(matches!(
        server
            .suspend_batch_operation_impl(&bad_suspend)
            .await
            .unwrap(),
        SuspendResp::Status400_TheProvidedDataIsNotValid(_)
    ));
    let missing_suspend = models::SuspendBatchOperationPathParams {
        batch_operation_key: "888888".to_string(),
    };
    assert!(matches!(
        server
            .suspend_batch_operation_impl(&missing_suspend)
            .await
            .unwrap(),
        SuspendResp::Status404_NotFound(_)
    ));
}

#[tokio::test]
async fn incident_resolution_mints_the_right_type() {
    use apis::process_instance::ResolveIncidentsBatchOperationResponse as Resp;

    let server = ServerImpl::default();

    // The body is required by the spec (8.11), so a missing one is rejected
    // by the generated router before this handler runs. A present filter mints a RESOLVE_INCIDENT batch.
    let req = models::ProcessInstanceIncidentResolutionBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
    );
    let created = match server
        .resolve_incidents_batch_operation_impl(&req)
        .await
        .unwrap()
    {
        Resp::Status200_TheBatchOperationRequestWasCreated(r) => r,
        other => panic!("expected a 200 created result, got {other:?}"),
    };
    assert_eq!(
        created.batch_operation_type,
        models::BatchOperationTypeEnum::ResolveIncident
    );
}

/// #3407 review: the tracked executor reports whether EVERY item succeeded,
/// so a caller completing durable bookkeeping after the batch (the deferred
/// `deleteHistory` cleanup) never completes it over a failed item or a
/// cancelled batch.
#[tokio::test]
async fn tracked_executor_reports_full_success_only() {
    let server = ServerImpl::default();
    let items = || [1, 2].map(BatchItem::process_instance).to_vec();
    let op = models::BatchOperationTypeEnum::DeleteProcessInstance;
    let (_, ok) = server.drive_process_instance_batch_tracked(op, items(), |_, _| async { Ok(()) });
    assert!(ok.await.expect("executor"), "every item succeeded");
    let (_, failed) =
        server.drive_process_instance_batch_tracked(op, items(), |_, item| async move {
            if item == 2 {
                Err("boom".to_string())
            } else {
                Ok(())
            }
        });
    assert!(
        !failed.await.expect("executor"),
        "a failed item is not success"
    );
    let gate = std::sync::Arc::new(tokio::sync::Notify::new());
    let g = gate.clone();
    let (key, cancelled) = server.drive_process_instance_batch_tracked(op, items(), move |_, _| {
        let g = g.clone();
        async move {
            g.notified().await;
            Ok(())
        }
    });
    server
        .batch_operations
        .transition(key, models::BatchOperationStateEnum::Canceled);
    gate.notify_one();
    assert!(
        !cancelled.await.expect("executor"),
        "a cancelled batch is not success"
    );
}
