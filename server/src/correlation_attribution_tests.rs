use super::readstore::{CorrelationDefinition, ProcessDefinitionRow, ProcessInstanceRow};
use crate::search::message_subscriptions::correlation_definition_attribution as attr;

#[test]
fn a_definition_is_attributed_whole() {
    let source = ProcessDefinitionRow {
        process_id: "source".to_string(),
        key: 1,
        version: 4,
        name: None,
        is_latest: true,
        suspended: false,
    };
    let definitions = std::collections::HashMap::from([(1, source)]);
    let instance = ProcessInstanceRow {
        process_definition_id: "current".to_string(),
        process_definition_key: "2".to_string(),
        version: 7,
        key: 1,
        process_id: "current".to_string(),
        state: nanobpmn_engine_core::ProcessInstanceState::Active,
        start_date_ms: 0,
        has_incident: false,
        tags: Vec::new(),
        business_id: None,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
        suspended_date_ms: None,
        end_date_ms: None,
    };
    let attr = |recorded: Option<&CorrelationDefinition>, snapshot: Option<&str>| {
        let snapshot = snapshot.map(str::to_string);
        attr(
            recorded.cloned(),
            snapshot.as_ref(),
            &definitions,
            &instance,
        )
    };
    let current = ("current".to_string(), "2".to_string(), 7);
    assert_eq!(
        attr(None, Some("1")),
        ("source".to_string(), "1".to_string(), 4)
    );
    assert_eq!(
        attr(None, Some("9")),
        current,
        "an unresolvable snapshot falls back instead of dropping the row"
    );
    assert_eq!(attr(None, None), current);
    // #4692: the row's recorded definition outlives the definition itself,
    // the snapshot and a migration, and is never mixed with the current one.
    let recorded = CorrelationDefinition {
        process_id: "recorded".to_string(),
        key: 9,
        version: 3,
    };
    for snapshot in [None, Some("9"), Some("1")] {
        assert_eq!(
            attr(Some(&recorded), snapshot),
            ("recorded".to_string(), "9".to_string(), 3)
        );
    }
}
