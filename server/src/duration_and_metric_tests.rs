use super::{parse_iso8601_duration_ms, status_metric, types};

#[test]
fn parses_canonical_components() {
    assert_eq!(parse_iso8601_duration_ms("PT1H"), Some(3_600_000));
    assert_eq!(parse_iso8601_duration_ms("PT30M"), Some(1_800_000));
    assert_eq!(parse_iso8601_duration_ms("PT15S"), Some(15_000));
    assert_eq!(
        parse_iso8601_duration_ms("PT1H30M15S"),
        Some(3_600_000 + 1_800_000 + 15_000)
    );
}

#[test]
fn rejects_duplicate_units() {
    assert_eq!(parse_iso8601_duration_ms("PT1H2H"), None);
    assert_eq!(parse_iso8601_duration_ms("PT1M1M"), None);
    assert_eq!(parse_iso8601_duration_ms("PT1S1S"), None);
}

#[test]
fn rejects_out_of_order_units() {
    assert_eq!(parse_iso8601_duration_ms("PT1S1H"), None);
    assert_eq!(parse_iso8601_duration_ms("PT1M1H"), None);
    assert_eq!(parse_iso8601_duration_ms("PT1S1M"), None);
}

#[test]
fn rejects_malformed_and_empty() {
    assert_eq!(parse_iso8601_duration_ms("PT"), None);
    assert_eq!(parse_iso8601_duration_ms("PT0S"), None);
    assert_eq!(parse_iso8601_duration_ms("P1D"), None);
    assert_eq!(parse_iso8601_duration_ms("PT1X"), None);
}

#[test]
fn status_metric_clamps_count_instead_of_wrapping() {
    // A `u64 as i64` cast of `u64::MAX` wraps to -1; the clamp must instead
    // saturate to `i64::MAX` so the public API never returns a negative count.
    let metric = status_metric((u64::MAX, None));
    assert_eq!(metric.count, i64::MAX);
    assert!(matches!(metric.last_updated_at, types::Nullable::Null));
}
