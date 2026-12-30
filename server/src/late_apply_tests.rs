//! Proposal outcomes and acceptance of a signal broadcast (#4575).

use super::*;

/// A late admission rejection was never proposed, so it is retryable (#4575).
#[tokio::test]
async fn late_overload_is_owed_again() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let _ = tx.send(Err(crate::raft::ProposeError::Overloaded));
    assert!(matches!(
        LateApply(rx).outcome().await,
        RoutedApply::NotHere
    ));
}

/// The same rejection observed in time is just as definite (#4575).
#[test]
fn overload_observed_in_time_is_owed_again() {
    assert!(matches!(
        signal_broadcast::classify_broadcast(Err(crate::raft::ProposeError::Overloaded)),
        RoutedApply::NotHere
    ));
}

/// A partition a peer confirmed accepts the broadcast; a supplied key, or a
/// peer that applied nothing, does not (#4575).
#[test]
fn a_peers_confirmed_apply_accepts_the_broadcast() {
    let mut fanout = SignalFanout {
        signal_name: "go".into(),
        variables: None,
        operation_reference: None,
        signal_key: Some(7),
        accepted: false,
        completed: Default::default(),
        indeterminate: Default::default(),
        rejected: None,
        late: Vec::new(),
    };
    let none = serde_json::json!({"appliedPartitions": [], "failedPartitions": []});
    assert!(!fanout.absorb_reply(200, Some(&none), &[1, 2]));
    assert!(!fanout.accepted);

    let partial = serde_json::json!({
        "signalKey": "7", "appliedPartitions": [1], "failedPartitions": [2]
    });
    assert!(fanout.absorb_reply(503, Some(&partial), &[1, 2]));
    assert!(fanout.accepted);
}

/// Bytes this thread has allocated and freed so far.
#[cfg(not(target_env = "msvc"))]
fn thread_bytes() -> (u64, u64) {
    use tikv_jemalloc_ctl::thread::{allocatedp, deallocatedp};
    let allocated = allocatedp::read().expect("jemalloc thread.allocatedp");
    let freed = deallocatedp::read().expect("jemalloc thread.deallocatedp");
    (allocated.get(), freed.get())
}

/// #4789: the fan-out of an oversized signal broadcast neither copies nor frees
/// its events on the async worker, which every Raft group shares, whether or not
/// routable follow-ups have to be taken out of them.
#[cfg(not(target_env = "msvc"))]
#[tokio::test(flavor = "current_thread")]
async fn an_oversized_broadcast_is_neither_copied_nor_freed_on_the_async_worker() {
    const SIZE: usize = 4 << 20;
    let routable = Event::StartInstanceDispatched {
        process_id: "p".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        target_partition: 1,
        message_start: None,
        delivery_key: 7,
        source_definition_key: 0,
        ack_protocol: true,
    };
    assert!(ServerImpl::is_routable_event(&routable));
    for follow_ups in [vec![], vec![routable]] {
        let routed = follow_ups.len();
        let mut events = vec![Event::SignalBroadcast {
            signal_key: 7,
            signal_name: "s".repeat(SIZE),
        }];
        events.extend(follow_ups);
        let events = Arc::new(events);
        // As the apply does with an oversized entry's events.
        crate::raft::free_off_worker(vec![Arc::clone(&events)]);
        let gone = Arc::downgrade(&events);
        let mut fanout = SignalFanout {
            signal_name: "go".into(),
            variables: None,
            operation_reference: None,
            signal_key: None,
            accepted: false,
            completed: Default::default(),
            indeterminate: [1].into(),
            rejected: None,
            late: Vec::new(),
        };
        let (allocated, freed) = thread_bytes();
        let (observed, follow_ups) = ServerImpl::split_routable(events).await;
        assert_eq!(follow_ups.len(), routed);
        let item = crate::raft::ReplicatedItem {
            events: observed,
            ..Default::default()
        };
        fanout.absorb_late(1, signal_broadcast::classify_broadcast(Ok(item)));
        while gone.strong_count() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let (allocated_after, freed_after) = thread_bytes();
        assert_eq!(fanout.signal_key, Some(7));
        let (allocated, freed) = (allocated_after - allocated, freed_after - freed);
        assert!(
            allocated < SIZE as u64,
            "{routed} routed: copied {allocated}"
        );
        assert!(freed < SIZE as u64, "{routed} routed: freed {freed}");
    }
}
