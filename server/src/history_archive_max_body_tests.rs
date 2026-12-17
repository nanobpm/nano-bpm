use nano_server_storage::history_archive::DEFAULT_EXPORTER_ARCHIVE_MAX_BODY;

use super::parse_history_archive_max_body;

#[test]
fn parses_bytes_with_default_for_absent_invalid_or_zero() {
    let d = DEFAULT_EXPORTER_ARCHIVE_MAX_BODY;
    assert_eq!(parse_history_archive_max_body(None), d);
    assert_eq!(parse_history_archive_max_body(Some("x")), d);
    assert_eq!(parse_history_archive_max_body(Some("0")), d);
    assert_eq!(parse_history_archive_max_body(Some(" 1048576 ")), 1_048_576);
}
