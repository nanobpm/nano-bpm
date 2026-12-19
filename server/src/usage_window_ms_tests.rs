use super::usage_window_ms;

fn at(ms: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp_millis(ms).expect("valid instant")
}

#[test]
fn a_wholly_pre_epoch_window_is_empty() {
    assert_eq!(usage_window_ms(&at(-120_000), &at(-1)), None);
}

#[test]
fn a_window_straddling_the_epoch_clamps_its_start() {
    assert_eq!(usage_window_ms(&at(-5), &at(0)), Some((0, 0)));
    assert_eq!(usage_window_ms(&at(10), &at(20)), Some((10, 20)));
}
