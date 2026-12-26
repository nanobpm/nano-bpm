//! `NANOBPMN_ORPHAN_SWEEP_INTERVAL_MS` parsing (#4462).

use std::time::Duration;

use super::{ORPHAN_SWEEP_INTERVAL, orphan_sweep_interval};

#[test]
fn parses_and_defaults() {
    assert_eq!(orphan_sweep_interval(None), ORPHAN_SWEEP_INTERVAL);
    assert_eq!(orphan_sweep_interval(Some("")), ORPHAN_SWEEP_INTERVAL);
    assert_eq!(orphan_sweep_interval(Some("abc")), ORPHAN_SWEEP_INTERVAL);
    assert_eq!(orphan_sweep_interval(Some("0")), ORPHAN_SWEEP_INTERVAL);
    assert_eq!(orphan_sweep_interval(Some("5")), Duration::from_millis(100));
    assert_eq!(
        orphan_sweep_interval(Some(" 500 ")),
        Duration::from_millis(500)
    );
}
