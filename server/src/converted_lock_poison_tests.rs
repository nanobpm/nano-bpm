//! Epic #1357 lock-poison recovery regression guards. The unwrap/expect-deny
//! conversion rewrote every `.lock().expect(...)` in the gateway binary to
//! `.lock().unwrap_or_else(|e| e.into_inner())`, so a panic while one of these
//! mutexes is held can no longer cascade a crash into every path that later
//! touches the same state. The consumers/provisioning guards lock *different*
//! mutexes, so they would still pass if any of these accessors reverted to
//! `.expect(...)`. These tests poison each converted lock on a locally-owned
//! store/server fixture and assert the real accessor recovers, returning the
//! preserved state instead of panicking.
use super::*;

/// Poison a mutex by panicking while holding its guard, on a detached thread
/// so the panic does not unwind the test itself. A recovered guard does NOT
/// clear the poison flag, so every later `.lock()` still returns `Err` and
/// must be recovered — which is exactly what the accessors under test do.
fn poison<T: Send + 'static>(lock: Arc<std::sync::Mutex<T>>) {
    assert!(
        std::thread::spawn(move || {
            let _g = lock.lock().unwrap_or_else(|e| e.into_inner());
            panic!("intentionally poison the lock");
        })
        .join()
        .is_err(),
        "the closure must panic while holding the lock to poison it"
    );
}

/// `record_item` locates the item through the record's `item_index` rather
/// than scanning the item vector: recording N outcomes must be O(N), not
/// O(N²) under the registry-wide mutex (#1551 review). Behavioural guard:
/// outcomes land on the right items, first outcome wins on a duplicate
/// delivery, and unknown batch/item keys are ignored.
#[test]
fn record_item_updates_items_in_constant_time_via_the_index() {
    let store = BatchOperationStore::default();
    let key = store.create(
        models::BatchOperationTypeEnum::MigrateProcessInstance,
        [10, 20, 30].map(BatchItem::process_instance).to_vec(),
    );

    store.record_item(key, 20, Err("no mapping for element".to_string()));
    store.record_item(key, 10, Ok(()));
    // A duplicate outcome for an already-processed item is ignored (first
    // outcome wins).
    store.record_item(key, 20, Ok(()));
    // Unknown item / batch keys are ignored, not panics.
    store.record_item(key, 999, Ok(()));
    store.record_item(123_456_789, 10, Ok(()));

    let rec = store.get(key).expect("record present");
    let by_key = |item_key: u64| {
        rec.items
            .iter()
            .find(|i| i.item_key == item_key)
            .expect("item present")
    };
    assert!(matches!(
        by_key(10).state,
        models::BatchOperationItemStateEnum::Completed
    ));
    let failed = by_key(20);
    assert!(matches!(
        failed.state,
        models::BatchOperationItemStateEnum::Failed
    ));
    assert_eq!(
        failed.error_message.as_deref(),
        Some("no mapping for element"),
        "the first (failed) outcome wins over the duplicate"
    );
    assert!(matches!(
        by_key(30).state,
        models::BatchOperationItemStateEnum::Active
    ));
}

/// Batch-store: a panic while holding `BatchOperationStore::inner` must not
/// cascade into every later batch get/search/transition.
#[test]
fn batch_operation_store_recovers_from_a_poisoned_lock() {
    let store = BatchOperationStore::default();
    let key = store.create(
        models::BatchOperationTypeEnum::CancelProcessInstance,
        [1, 2].map(BatchItem::process_instance).to_vec(),
    );

    poison(store.inner.clone());
    assert!(store.inner.is_poisoned(), "inner lock must be poisoned");

    // Reads recover and preserve the pre-poison record.
    let got = store.get(key).expect("get recovers the poisoned lock");
    assert_eq!(got.key, key);
    assert_eq!(store.all().len(), 1, "all() recovers and sees the record");

    // Writes recover: a fresh create and a lifecycle transition still apply.
    let key2 = store.create(
        models::BatchOperationTypeEnum::CancelProcessInstance,
        vec![BatchItem::process_instance(3)],
    );
    assert_ne!(key2, key, "create recovers and mints a distinct key");
    assert!(
        matches!(
            store.transition(key, models::BatchOperationStateEnum::Suspended),
            BatchLifecycleOutcome::Ok
        ),
        "transition recovers the poisoned lock and applies"
    );
    assert_eq!(
        store
            .get(key)
            .expect("still present after the recovered transition")
            .state,
        models::BatchOperationStateEnum::Suspended,
        "the recovered write preserved and advanced the state"
    );
}

/// The `ServerImpl` cluster-coordination maps converted in this file
/// (promotion/handoff, replica, lease, retirement, definition-index) must all
/// recover their poisoned locks through their real accessors.
#[tokio::test]
async fn server_converted_mutexes_recover_from_poisoned_locks() {
    let server = ServerImpl {
        tier2_enabled: true,
        lease_digest: true,
        ..Default::default()
    };
    let me = server.engine.topology().node_id as u64;

    // --- promotion epoch (promotion/handoff state) ---
    server
        .promotion_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, (5, me));
    poison(server.promotion_epoch.clone());
    assert!(server.promotion_epoch.is_poisoned());
    assert_eq!(
        server.current_app_epoch(0),
        5,
        "current_app_epoch recovers the poisoned promotion_epoch read"
    );
    assert!(
        server.next_promotion_epoch(0) >= 5,
        "next_promotion_epoch recovers the poisoned promotion_epoch write"
    );

    // --- handoff gating (promotion/handoff state) ---
    server
        .handoff_gated
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, std::time::Instant::now());
    poison(server.handoff_gated.clone());
    assert!(server.handoff_gated.is_poisoned());
    assert!(
        server.handoff_write_gated(0),
        "handoff_write_gated recovers the poisoned read and sees the gate"
    );
    server.release_handoff_lease(0);
    assert!(
        !server.handoff_write_gated(0),
        "release_handoff_lease recovers the poisoned write and lifts the gate"
    );

    // --- raft replicas ---
    let replica_handle = server
        .engine
        .local_for_partition(0)
        .expect("single-node fixture owns partition 0")
        .clone();
    server
        .raft_replicas
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, replica_handle);
    poison(server.raft_replicas.clone());
    assert!(server.raft_replicas.is_poisoned());
    // replica_engine_for reads the raft_replicas map first; the recovered read
    // must return the pre-seeded replica handle rather than panicking (and
    // without falling through to build a fresh actor).
    let _ = server.replica_engine_for(0).await;
    assert!(
        server
            .raft_replicas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&0),
        "replica_engine_for recovers the poisoned raft_replicas read"
    );

    // --- lease digests ---
    poison(server.lease_digests.clone());
    assert!(server.lease_digests.is_poisoned());
    server.record_lease_digest(0, vec![(1, 2)], Vec::new(), Vec::new(), 0);
    assert!(
        server
            .lease_digests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&0),
        "record_lease_digest recovers the poisoned write and records the digest"
    );

    // --- pending retirements ---
    server
        .pending_retirements
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, vec![7]);
    poison(server.pending_retirements.clone());
    assert!(server.pending_retirements.is_poisoned());
    // The retirement digest drains the map under the recovered lock; on a
    // single-node (rf=1) fixture it has no followers to send to, so it just
    // recovers and clears without panicking.
    server.run_retirement_digest().await;
    assert!(
        server
            .pending_retirements
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "run_retirement_digest recovers the poisoned lock and drains the buffer"
    );

    // --- definition-index (def_key_to_process_id) ---
    server
        .def_key_to_process_id
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("def-key".to_string(), "proc-id".to_string());
    poison(server.def_key_to_process_id.clone());
    assert!(server.def_key_to_process_id.is_poisoned());
    // tier2_should_shed resolves a create-by-key through the definition index;
    // the recovered read must not panic (shed decision itself may be None).
    let _ = server.tier2_should_shed(None, Some("def-key"));
}
