use super::signal_fanout_should_retry as retry;

/// #2168 adversarial review: p0 applied (key known), p1 timed out
/// (indeterminate), p2 owed after a leadership gap -> keep retrying p2.
#[test]
fn keyed_ambiguous_fanout_still_retries_owed_partitions() {
    assert!(retry(1, true, true, 1, 8));
}

#[test]
fn unkeyed_ambiguous_fanout_stops() {
    assert!(!retry(1, false, true, 1, 8));
}

#[test]
fn stops_when_nothing_owed_or_attempts_exhausted() {
    assert!(!retry(0, true, false, 1, 8));
    assert!(!retry(2, true, false, 8, 8));
    assert!(retry(2, false, false, 7, 8));
}
