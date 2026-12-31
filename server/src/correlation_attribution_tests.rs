use super::correlation_definition_attribution as attr;

#[test]
fn falls_back_when_snapshot_definition_is_unresolvable() {
    let mut ids = std::collections::HashMap::new();
    ids.insert("1".to_string(), "source");
    let current = ("current".to_string(), "2".to_string());
    assert_eq!(
        attr(None, Some(&"1".to_string()), &ids, "current", "2"),
        ("source".to_string(), "1".to_string())
    );
    assert_eq!(
        attr(None, Some(&"9".to_string()), &ids, "current", "2"),
        current,
        "an unresolvable snapshot falls back instead of dropping the row"
    );
    assert_eq!(attr(None, None, &ids, "current", "2"), current);
    // #4692: the row's recorded process outlives its definition.
    assert_eq!(
        attr(
            Some("recorded"),
            Some(&"9".to_string()),
            &ids,
            "current",
            "2"
        ),
        ("recorded".to_string(), "9".to_string())
    );
    // Nor is it relabelled when the snapshot is gone.
    assert_eq!(
        attr(Some("recorded"), None, &ids, "current", "2"),
        ("recorded".to_string(), "2".to_string())
    );
}
