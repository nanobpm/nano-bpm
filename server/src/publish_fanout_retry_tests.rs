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
        &mut unknown,
        &mut None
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
        &mut unknown,
        &mut None
    ));
    assert_eq!(key, Some(9));
    assert_eq!(done.into_iter().collect::<Vec<_>>(), vec![5]);
    assert!(unknown.is_empty());

    // A bodiless failure is ambiguous and confirms nothing.
    let mut key = None;
    let mut done = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    assert!(absorb(
        503,
        None,
        &[1],
        &mut key,
        &mut done,
        &mut unknown,
        &mut None
    ));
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
        &mut unknown,
        &mut None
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
        &mut unknown,
        &mut None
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
            rejected: None,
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
    let super::KeyedApply {
        events,
        applied,
        failed,
        rejected,
    } = apply_keyed_targets(
        vec![0, 1, 2, 3],
        None,
        signal_key_of,
        super::is_definite_rejection,
        |target, key| {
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
        },
    )
    .await;
    assert_eq!(
        handed,
        vec![(0, None), (1, Some(100)), (2, Some(100)), (3, Some(100))]
    );
    assert_eq!(applied, vec![0, 2, 3]);
    assert!(failed.is_empty());
    assert!(rejected.is_none());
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
    let (events, applied_targets, failed, _) =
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
    let (_, applied_targets, failed, _) =
        apply_publish_targets(vec![3, 0], Some(9), |target, key| {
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

/// #2609: a 4xx from a target is a DEFINITE refusal (the engine rejected the
/// command, nothing committed), not an indeterminate failure. The keyed loop
/// reports it as `rejected`, never lists the target as `failed`, and stops —
/// the same command would be refused again.
#[tokio::test]
async fn a_definite_rejection_is_not_an_indeterminate_failure() {
    use super::{RoutedApply, apply_keyed_targets, signal_key_of};
    let mut handed = Vec::new();
    let out = apply_keyed_targets(
        vec![0, 1],
        None,
        signal_key_of,
        super::is_definite_rejection,
        |target, key| {
            handed.push((target, key));
            std::future::ready(RoutedApply::Failed(400, "too deep".into()))
        },
    )
    .await;
    assert!(out.failed.is_empty(), "a 4xx is not indeterminate");
    assert_eq!(out.rejected, Some((400, "too deep".to_string())));
    assert!(out.applied.is_empty());
    assert_eq!(handed, vec![(0, None)], "the loop stops at the rejection");

    // A 5xx stays indeterminate.
    let out = apply_keyed_targets(
        vec![0],
        None,
        signal_key_of,
        super::is_definite_rejection,
        |_, _| std::future::ready(RoutedApply::Failed(500, "timed out".into())),
    )
    .await;
    assert_eq!(out.failed, vec![0]);
    assert!(out.rejected.is_none());
}

/// #2609: the message publish loop surfaces a rejection of a publication that
/// applied nowhere, but a rejection AFTER a target applied is a partial
/// delivery and stays the ambiguous `failed` outcome.
#[tokio::test]
async fn publish_targets_surface_a_rejection_only_when_nothing_applied() {
    use super::{RoutedApply, apply_publish_targets};
    let (_, applied, failed, rejected) = apply_publish_targets(vec![3, 0], None, |_, _| {
        std::future::ready(RoutedApply::Failed(400, "bad".into()))
    })
    .await;
    assert!(!failed);
    assert!(applied.is_empty());
    assert_eq!(rejected, Some((400, "bad".to_string())));

    let (_, applied, failed, rejected) = apply_publish_targets(vec![3, 0], Some(9), |t, _| {
        std::future::ready(if t == 3 {
            RoutedApply::Applied(Vec::new())
        } else {
            RoutedApply::Failed(409, "dup".into())
        })
    })
    .await;
    assert!(failed, "partial delivery stays ambiguous");
    assert_eq!(applied, vec![3]);
    assert!(rejected.is_none());

    // #3001 review: a 503 (may have committed under the supplied key) then a
    // 400 must stay ambiguous, never surface as a rejection.
    for status in [400u16, 409] {
        let (_, applied, failed, rejected) = apply_publish_targets(vec![3, 0], Some(9), |t, _| {
            std::future::ready(if t == 3 {
                RoutedApply::Failed(503, "unavailable".into())
            } else {
                RoutedApply::Failed(status, "bad".into())
            })
        })
        .await;
        assert!(failed, "an ambiguous failure keeps the outcome unknown");
        assert!(applied.is_empty());
        assert!(
            rejected.is_none(),
            "{status} after a 503 is not a rejection"
        );
    }
}

/// #2609: a peer's 4xx `BroadcastSignal` reply is a definite refusal: it is
/// recorded (with the peer's detail), is NOT ambiguous, and marks nothing
/// indeterminate. A 5xx still does.
#[test]
fn signal_fanout_peer_rejection_is_definite() {
    use super::{SIGNAL_REJECTION_FIELD, absorb_signal_fanout_reply as absorb};
    let body = serde_json::json!({
        "signalKey": null, "appliedPartitions": [], "failedPartitions": [],
        SIGNAL_REJECTION_FIELD: "too deep"
    });
    let mut key = None;
    let mut done = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    let mut rejected = None;
    assert!(!absorb(
        400,
        Some(&body),
        &[1, 2],
        &mut key,
        &mut done,
        &mut unknown,
        &mut rejected
    ));
    assert!(
        unknown.is_empty(),
        "nothing committed on a definite refusal"
    );
    assert_eq!(rejected, Some((400, "too deep".to_string())));

    // A plain-string 4xx body (e.g. an invalid key frame) is read as detail.
    let mut rejected = None;
    let plain = serde_json::json!("invalid signalKey");
    assert!(!absorb(
        400,
        Some(&plain),
        &[1],
        &mut None,
        &mut std::collections::BTreeSet::new(),
        &mut std::collections::BTreeSet::new(),
        &mut rejected
    ));
    assert_eq!(rejected, Some((400, "invalid signalKey".to_string())));
}

/// #2609: a rejection with no key and nothing indeterminate answers a
/// rejection (400), never `Unknown` (500) or `NotDelivered` (503); an
/// indeterminate partition still wins, and a known key still delivers.
#[test]
fn signal_broadcast_reply_maps_a_definite_rejection_to_rejected() {
    use super::{SignalBroadcastOutcome as O, SignalBroadcastReply as R};
    let rej = Some((400, "too deep".to_string()));
    let o = |signal_key, indeterminate, rejected| {
        O {
            signal_key,
            indeterminate,
            rejected,
        }
        .reply()
    };
    assert_eq!(o(None, false, rej.clone()), R::Rejected("too deep".into()));
    assert_eq!(o(None, true, rej.clone()), R::Unknown);
    assert_eq!(o(Some(3), false, rej), R::Delivered(3));
}

/// #2609: a peer answers a definite rejection with its own 4xx, an
/// ambiguous failure with a 503 (which wins), else 200.
#[test]
fn signal_peer_reply_status_reports_definite_rejections() {
    use super::signal_peer_reply_status as status;
    assert_eq!(status(false, None), 200);
    assert_eq!(status(false, Some(400)), 400);
    assert_eq!(status(true, Some(400)), 503);
    assert_eq!(status(true, None), 503);
}

/// #3535 review: a signal peer's 403 is not a definite rejection, so it
/// neither ends the broadcast fan-out nor is reported as a rejection.
#[tokio::test]
async fn a_signal_403_does_not_end_the_broadcast() {
    use super::{RoutedApply, apply_keyed_targets, signal_key_of};
    let mut handed = Vec::new();
    let out = apply_keyed_targets(
        vec![0, 1],
        Some(9),
        signal_key_of,
        super::is_definite_rejection,
        |target, key| {
            handed.push((target, key));
            std::future::ready(if target == 0 {
                RoutedApply::Failed(403, "forbidden".into())
            } else {
                RoutedApply::Applied(Vec::new())
            })
        },
    )
    .await;
    assert!(out.rejected.is_none(), "a signal 403 is not a rejection");
    assert_eq!(out.failed, vec![0]);
    assert_eq!(
        handed,
        vec![(0, Some(9)), (1, Some(9))],
        "later partitions still tried"
    );
}
