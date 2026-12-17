use super::*;

/// #3053 review: a 422 after an earlier batch was acknowledged makes the
/// sender recapture and restart from batch zero with the FRESH batches,
/// never resending the stale one or resuming at the old index.
#[tokio::test]
async fn an_incomplete_seed_merge_recaptures_and_restarts_from_batch_zero() {
    let sent = std::sync::Mutex::new(Vec::<&str>::new());
    let refreshes = std::sync::Mutex::new(0usize);
    let mut batches = vec!["stale-0", "stale-1", "stale-2"];
    deliver_seed_batches(
        &mut batches,
        |b| {
            let mut log = sent.lock().unwrap_or_else(|e| e.into_inner());
            log.push(b);
            let reply = match b {
                "stale-1" => SeedBatchReply::Incomplete,
                _ => SeedBatchReply::Acknowledged,
            };
            async move { reply }
        },
        || {
            *refreshes.lock().unwrap_or_else(|e| e.into_inner()) += 1;
            async { vec!["fresh-0", "fresh-1"] }
        },
        || async {},
    )
    .await;
    assert_eq!(*refreshes.lock().unwrap_or_else(|e| e.into_inner()), 1);
    assert_eq!(
        *sent.lock().unwrap_or_else(|e| e.into_inner()),
        vec!["stale-0", "stale-1", "fresh-0", "fresh-1"]
    );
    assert_eq!(batches, vec!["fresh-0", "fresh-1"]);
}

/// A plain refusal resends the same batch without recapturing.
#[tokio::test]
async fn a_refused_seed_batch_is_resent_without_refresh() {
    let sent = std::sync::Mutex::new(Vec::<&str>::new());
    let mut batches = vec!["a", "b"];
    deliver_seed_batches(
        &mut batches,
        |b| {
            let mut log = sent.lock().unwrap_or_else(|e| e.into_inner());
            let first_b = b == "b" && !log.contains(&"b");
            log.push(b);
            let reply = if first_b {
                SeedBatchReply::Retry("503".into())
            } else {
                SeedBatchReply::Acknowledged
            };
            async move { reply }
        },
        || async { panic!("a refusal must not recapture") },
        || async {},
    )
    .await;
    assert_eq!(
        *sent.lock().unwrap_or_else(|e| e.into_inner()),
        vec!["a", "b", "b"]
    );
}

#[test]
fn only_a_200_install_acknowledges() {
    assert!(identity_sync_reply_outcome(200).is_ok());
    for status in [400, 409, 500, 503] {
        assert!(identity_sync_reply_outcome(status).is_err(), "{status}");
    }
}

#[test]
fn a_seed_batch_is_acknowledged_only_by_200() {
    assert_eq!(seed_batch_reply_outcome(200), SeedBatchReply::Acknowledged);
    for status in [400, 409, 413, 500, 503] {
        assert!(
            matches!(seed_batch_reply_outcome(status), SeedBatchReply::Retry(_)),
            "{status}"
        );
    }
    // #3053: an incomplete identity merge is never an acknowledgment.
    assert!(identity_sync_reply_outcome(IDENTITY_SYNC_INCOMPLETE_STATUS).is_err());
    assert_eq!(
        seed_batch_reply_outcome(IDENTITY_SYNC_INCOMPLETE_STATUS),
        SeedBatchReply::Incomplete
    );
}

#[test]
fn only_a_dead_or_stalled_socket_retires_the_link() {
    use nano_server_raft::peer::PeerError;
    assert!(identity_sync_retires_link(&PeerError::Timeout));
    assert!(identity_sync_retires_link(&PeerError::Closed));
    assert!(!identity_sync_retires_link(&PeerError::NotSent));
    assert!(!identity_sync_retires_link(&PeerError::Connect("x".into())));
}
