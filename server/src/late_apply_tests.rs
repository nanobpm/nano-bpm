//! Proposal outcomes and acceptance of a signal broadcast (#4575).

use super::*;

fn fanout(signal_key: Option<u64>) -> SignalFanout {
    SignalFanout {
        signal_name: "go".into(),
        variables: None,
        operation_reference: None,
        signal_key,
        accepted: false,
        completed: Default::default(),
        indeterminate: Default::default(),
        rejected: None,
        late: Vec::new(),
        peer_owned: Default::default(),
    }
}

/// Collects ERROR events, each as its rendered fields.
#[derive(Clone, Default)]
pub(crate) struct ErrorLog(Arc<std::sync::Mutex<Vec<String>>>);

impl ErrorLog {
    pub(crate) fn dispatch(&self) -> tracing::Dispatch {
        use tracing_subscriber::layer::SubscriberExt as _;
        tracing_subscriber::registry().with(self.clone()).into()
    }

    pub(crate) fn events(&self) -> Vec<String> {
        self.0.lock().expect("errors").clone()
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ErrorLog {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{field}={value:?};"));
            }
        }
        if *event.metadata().level() == tracing::Level::ERROR {
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0.lock().expect("errors").push(fields.0);
        }
    }
}

/// The ERROR events `f` logs on this thread.
fn errors_logged(f: impl FnOnce()) -> Vec<String> {
    let log = ErrorLog::default();
    tracing::dispatcher::with_default(&log.dispatch(), f);
    log.events()
}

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
    let mut fanout = fanout(Some(7));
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
            indeterminate: [1].into(),
            ..fanout(None)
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

/// Giving up names the signal, the partitions that may lack it and those that
/// do (#4797); a finished broadcast logs nothing.
#[test]
fn giving_up_logs_the_signal_and_the_partitions_not_reached() {
    let mut partial = fanout(Some(7));
    partial.completed.insert(0);
    partial.indeterminate.insert(1);
    let logged = errors_logged(|| assert!(partial.log_given_up(&[0, 1, 2])));
    assert_eq!(logged.len(), 1, "{logged:?}");
    for part in ["signal_name=go;", "unknown=[1];", "undelivered=[2];"] {
        assert!(logged[0].contains(part), "{part} in {logged:?}");
    }

    let mut done = fanout(Some(7));
    done.completed.extend([0, 1, 2]);
    let logged = errors_logged(|| assert!(!done.log_given_up(&[0, 1, 2])));
    assert!(logged.is_empty(), "{logged:?}");
}

/// A partition is a peer's to finish or to log only if the peer says so. A
/// lost reply says nothing, and neither does an older peer: it names the
/// partition but may neither finish it nor log it (#4797).
#[test]
fn only_a_peer_that_says_it_owns_a_partition_silences_the_ingress() {
    let out = KeyedApply {
        failed: vec![0],
        ..Default::default()
    };
    let mut body = signal_broadcast::peer_reply_body(None, &out);
    let mut owned = fanout(None);
    assert!(owned.absorb_reply(503, Some(&body), &[0]));
    assert!(owned.indeterminate.contains(&0));
    assert_eq!(owned.given_up(&[0, 1, 2]), None);

    let left = Some((vec![0], vec![1, 2]));
    body.as_object_mut()
        .expect("an object")
        .remove(signal_broadcast::PEER_OWNS_FAILED_FIELD);
    let mut older = fanout(None);
    assert!(older.absorb_reply(503, Some(&body), &[0]));
    assert_eq!(older.given_up(&[0, 1, 2]), left);
    let logged = errors_logged(|| assert!(older.log_given_up(&[0, 1, 2])));
    assert_eq!(logged.len(), 1, "{logged:?}");

    let mut lost = fanout(None);
    lost.indeterminate.insert(0);
    assert_eq!(lost.given_up(&[0, 1, 2]), left);
}

/// The client is promised no delivery (#4797).
#[test]
fn the_unknown_outcome_detail_promises_no_delivery() {
    let detail = signal_broadcast::OUTCOME_UNKNOWN_DETAIL;
    for part in [
        "may have been applied on some partitions",
        "attempted but not guaranteed",
        "A retry can deliver the signal twice",
    ] {
        assert!(detail.contains(part), "{part} in {detail}");
    }
}
