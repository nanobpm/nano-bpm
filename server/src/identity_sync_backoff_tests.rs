use super::*;

#[test]
fn backoff_doubles_from_retry_and_saturates_at_max() {
    assert_eq!(identity_sync_backoff(0), IDENTITY_SYNC_RETRY);
    assert_eq!(identity_sync_backoff(1), IDENTITY_SYNC_RETRY);
    assert_eq!(identity_sync_backoff(2), IDENTITY_SYNC_RETRY * 2);
    assert_eq!(identity_sync_backoff(3), IDENTITY_SYNC_RETRY * 4);
    assert_eq!(identity_sync_backoff(10), IDENTITY_SYNC_RETRY_MAX);
    assert_eq!(identity_sync_backoff(u32::MAX), IDENTITY_SYNC_RETRY_MAX);
    // A permanently-down peer is retried far less often than every
    // attempt limit, so the pump never dominates the node.
    assert!(IDENTITY_SYNC_RETRY_MAX > IDENTITY_SYNC_ATTEMPT_LIMIT * 4);
}
