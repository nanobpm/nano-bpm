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
#[tokio::test]
async fn overload_observed_in_time_is_owed_again() {
    assert!(matches!(
        signal_broadcast::classify_broadcast(Err(crate::raft::ProposeError::Overloaded)).await,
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
