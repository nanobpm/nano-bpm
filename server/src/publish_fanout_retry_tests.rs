use super::publish_fanout_should_retry as retry;

/// #2168 review: a peer's partial failure (non-200) still reports the key
/// and partitions it confirmed; they must be kept (else a retry re-triggers
/// delivered partitions, or the gateway answers 503 despite delivery),
/// while the outcome stays ambiguous. Partitions the peer was not asked
/// for never count.
#[test]
fn signal_fanout_partial_failure_keeps_confirmed_key_and_partitions() {
    use super::absorb_signal_fanout_reply as absorb;
    let body = serde_json::json!({"signalKey": "77", "appliedPartitions": [1, 5]});
    let mut key = None;
    let mut done = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    assert!(absorb(
        503,
        Some(&body),
        &[1, 2],
        &mut key,
        &mut done,
        &mut unknown
    ));
    assert_eq!(key, Some(77));
    assert_eq!(done.into_iter().collect::<Vec<_>>(), vec![1]);
    // The unconfirmed partition may have committed: never re-sent.
    assert_eq!(unknown.into_iter().collect::<Vec<_>>(), vec![2]);

    // A 200 is not ambiguous and never overwrites a known key.
    let mut key = Some(9);
    let mut done = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    assert!(!absorb(
        200,
        Some(&body),
        &[5],
        &mut key,
        &mut done,
        &mut unknown
    ));
    assert_eq!(key, Some(9));
    assert_eq!(done.into_iter().collect::<Vec<_>>(), vec![5]);
    assert!(unknown.is_empty());

    // A bodiless failure is ambiguous and confirms nothing.
    let mut key = None;
    let mut done = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    assert!(absorb(503, None, &[1], &mut key, &mut done, &mut unknown));
    assert_eq!(key, None);
    assert!(done.is_empty());
    assert_eq!(unknown.into_iter().collect::<Vec<_>>(), vec![1]);
}

/// #2168 review: a keyed peer skips p0 (`NotHere`), fails p1 and applies
/// p2. Only p1 is indeterminate; the untouched p0 stays owed. A malformed
/// failure list falls back to whole-batch uncertainty.
#[test]
fn signal_fanout_mixed_outcome_marks_only_failed_partitions() {
    use super::{absorb_signal_fanout_reply as absorb, signal_partition_owed as owed};
    let body = serde_json::json!({
        "signalKey": "7", "appliedPartitions": [2], "failedPartitions": [1, 9]
    });
    let mut key = None;
    let mut done = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    assert!(absorb(
        503,
        Some(&body),
        &[0, 1, 2],
        &mut key,
        &mut done,
        &mut unknown
    ));
    assert_eq!(unknown.iter().copied().collect::<Vec<_>>(), vec![1]);
    assert!(owed(0, &done, &unknown), "skipped partition stays owed");
    assert!(!owed(2, &done, &unknown));

    let bad = serde_json::json!({"appliedPartitions": [2], "failedPartitions": ["x"]});
    let mut done = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    assert!(absorb(
        503,
        Some(&bad),
        &[0, 1, 2],
        &mut key,
        &mut done,
        &mut unknown
    ));
    assert_eq!(unknown.into_iter().collect::<Vec<_>>(), vec![0, 1]);
}

/// #2168 review: p0 succeeds, p1's outcome is unknown (timeout). After a
/// leadership move, p1 must NOT be owed again (BroadcastSignal does not
/// deduplicate, so a re-send could fire a boundary twice), while an
/// untouched partition stays owed.
#[test]
fn indeterminate_partition_is_never_owed_again() {
    use super::{mark_indeterminate, signal_partition_owed as owed};
    let done: std::collections::BTreeSet<u64> = [0].into_iter().collect();
    let mut unknown = std::collections::BTreeSet::new();
    mark_indeterminate(&[0, 1], &done, &mut unknown);
    assert_eq!(unknown.iter().copied().collect::<Vec<_>>(), vec![1]);
    assert!(!owed(0, &done, &unknown), "applied");
    assert!(!owed(1, &done, &unknown), "indeterminate: never re-sent");
    assert!(owed(2, &done, &unknown), "untouched: still delivered");
}

/// #2168 review: only a CONFIRMED non-delivery is retryable (503); an
/// unknown outcome without a key must not advise a retry.
#[test]
fn signal_broadcast_reply_reserves_retry_for_confirmed_non_delivery() {
    use super::{SignalBroadcastOutcome as O, SignalBroadcastReply as R};
    let o = |signal_key, indeterminate| {
        O {
            signal_key,
            indeterminate,
        }
        .reply()
    };
    assert_eq!(o(Some(4), false), R::Delivered(4));
    assert_eq!(o(Some(4), true), R::Delivered(4));
    assert_eq!(o(None, false), R::NotDelivered);
    assert_eq!(o(None, true), R::Unknown);
}

#[test]
fn no_unkeyed_send_after_an_ambiguous_outcome() {
    use super::publish_fanout_may_send as may_send;
    assert!(may_send(None, false), "first unkeyed send is fine");
    assert!(may_send(Some(7), true), "a known key keeps one identity");
    assert!(
        !may_send(None, true),
        "an ambiguous peer may have minted a key we never saw"
    );
}

/// #2168: the signal broadcast threads ONE key through every partition it
/// applies — the first applied partition mints it, every later one is
/// handed it — skips partitions it does not lead, and reports exactly the
/// partitions that applied.
#[tokio::test]
async fn keyed_targets_thread_the_first_minted_signal_key() {
    use nanobpmn_engine_core::Event;

    use super::{RoutedApply, apply_keyed_targets, signal_key_of};
    let mut handed: Vec<(u64, Option<u64>)> = Vec::new();
    let (events, applied, failed) =
        apply_keyed_targets(vec![0, 1, 2, 3], None, signal_key_of, |target, key| {
            handed.push((target, key));
            let outcome = if target == 1 {
                RoutedApply::NotHere
            } else {
                RoutedApply::Applied(vec![Event::SignalBroadcast {
                    signal_key: key.unwrap_or(100 + target),
                    signal_name: "go".into(),
                }])
            };
            async move { outcome }
        })
        .await;
    assert_eq!(
        handed,
        vec![(0, None), (1, Some(100)), (2, Some(100)), (3, Some(100))]
    );
    assert_eq!(applied, vec![0, 2, 3]);
    assert!(failed.is_empty());
    assert_eq!(events.len(), 3);
    assert!(
        events
            .iter()
            .all(|e| signal_key_of(std::slice::from_ref(e)) == Some(100))
    );
}

#[tokio::test]
async fn a_failed_unkeyed_local_apply_blocks_every_later_target() {
    // PR #1786 review: drive the real target loop with a first target that
    // FAILS; no later target may be applied (it would be unkeyed).
    use super::{RoutedApply, apply_publish_targets};
    let mut applied = Vec::new();
    let (events, applied_targets, failed) =
        apply_publish_targets(vec![3, 0], None, |target, key| {
            applied.push((target, key));
            std::future::ready(if target == 3 {
                RoutedApply::Failed(503, "not durable".into())
            } else {
                RoutedApply::Applied(Vec::new())
            })
        })
        .await;
    assert!(failed);
    assert!(events.is_empty());
    assert!(
        applied_targets.is_empty(),
        "a failed target never counts as applied"
    );
    assert_eq!(applied, vec![(3, None)], "no unkeyed apply after a failure");
    assert!(
        !retry(1, false, failed, 1, 8),
        "a failed local apply must not trigger a republish"
    );
}

#[tokio::test]
async fn a_keyed_publish_continues_past_a_failed_target() {
    use super::{RoutedApply, apply_publish_targets};
    let mut applied = Vec::new();
    let (_, applied_targets, failed) = apply_publish_targets(vec![3, 0], Some(9), |target, key| {
        applied.push((target, key));
        std::future::ready(if target == 3 {
            RoutedApply::Failed(503, "x".into())
        } else {
            RoutedApply::Applied(Vec::new())
        })
    })
    .await;
    assert!(failed);
    assert_eq!(applied, vec![(3, Some(9)), (0, Some(9))]);
    assert_eq!(
        applied_targets,
        vec![0],
        "only the target that applied counts"
    );
}

#[test]
fn a_peer_with_a_failed_local_apply_never_answers_200() {
    use super::publish_peer_reply_status as status;
    assert_eq!(status(false), 200);
    assert_ne!(
        status(true),
        200,
        "a keyless 200 reads as a known no-op and invites an unkeyed re-send"
    );
}

#[test]
fn retries_only_on_definite_non_delivery() {
    assert!(retry(1, false, false, 1, 8));
    assert!(
        !retry(0, false, false, 1, 8),
        "wholly-local publish must not retry"
    );
    assert!(!retry(1, true, false, 1, 8), "delivered");
    assert!(
        !retry(1, false, true, 1, 8),
        "ambiguous outcome must not republish"
    );
    assert!(!retry(1, false, false, 8, 8), "bounded");
}
