use std::time::Duration;

use nano_server_storage::history_archive::DEFAULT_APPEND_TIMEOUT;

use super::parse_history_archive_timeout;

#[test]
fn parses_seconds_with_a_floor_and_default() {
    assert_eq!(parse_history_archive_timeout(None), DEFAULT_APPEND_TIMEOUT);
    assert_eq!(
        parse_history_archive_timeout(Some("x")),
        DEFAULT_APPEND_TIMEOUT
    );
    assert_eq!(
        parse_history_archive_timeout(Some("5")),
        Duration::from_secs(5)
    );
    assert_eq!(
        parse_history_archive_timeout(Some("0")),
        Duration::from_secs(1)
    );
}
