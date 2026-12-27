//! Late outcomes of a signal broadcast's proposal (#4575).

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
