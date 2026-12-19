use super::*;

#[test]
fn pushdown_key_chunks_respect_the_in_limit_at_the_boundary() {
    let max = nanobpmn_read_model::PUSHDOWN_MAX_IN;
    for n in [0, 1, max, max + 1, 2 * max + 1] {
        let keys: Vec<u64> = (0..n as u64).collect();
        let chunks: Vec<&[u64]> = pushdown_key_chunks(&keys).collect();
        assert!(chunks.iter().all(|c| !c.is_empty() && c.len() <= max));
        assert_eq!(chunks.concat(), keys);
        assert_eq!(chunks.len(), n.div_ceil(max));
    }
}

fn instance(key: u64, state: ProcessInstanceState) -> readstore::ProcessInstanceRow {
    readstore::ProcessInstanceRow {
        key,
        process_id: "p".to_string(),
        process_definition_id: "p".to_string(),
        process_definition_key: "1".to_string(),
        version: 1,
        state,
        start_date_ms: 0,
        has_incident: true,
        tags: Vec::new(),
        business_id: None,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
        suspended_date_ms: None,
        end_date_ms: None,
    }
}

/// #3286: incidents join to one batched instance read in memory; only
/// incidents of `Active` instances survive, each keeping its message.
#[test]
fn active_incident_join_keeps_only_active_owners() {
    let joined = join_active_incident_errors(
        vec![
            ("a".to_string(), 1),
            ("b".to_string(), 1),
            ("c".to_string(), 2),
            ("d".to_string(), 3),
        ],
        vec![
            instance(1, ProcessInstanceState::Active),
            instance(2, ProcessInstanceState::Completed),
        ],
    );
    let got: Vec<(String, u64)> = joined.into_iter().map(|(m, i)| (m, i.key)).collect();
    assert_eq!(got, vec![("a".to_string(), 1), ("b".to_string(), 1)]);
}

/// #3286: the definition-statistics filter rejects both batch-operation
/// ids (400 per spec/process-instances.yaml) and accepts either alone.
#[test]
fn statistics_filter_rejects_conflicting_batch_operation_ids() {
    let parse = |v: serde_json::Value| -> models::ProcessDefinitionStatisticsFilter {
        serde_json::from_value(v).expect("filter")
    };
    let both = parse(serde_json::json!({"batchOperationId": "1", "batchOperationKey": "2"}));
    let err = statistics_instance_filter(Some(&both), "7").expect_err("conflict is a 400");
    assert!(err.contains("Provide only one of batchOperationId and batchOperationKey"));
    for one in [
        serde_json::json!({"batchOperationId": "1"}),
        serde_json::json!({"batchOperationKey": "2"}),
    ] {
        assert!(statistics_instance_filter(Some(&parse(one)), "7").is_ok());
    }
}

#[test]
fn colliding_messages_group_into_one_row() {
    assert_eq!(java_string_hash("Aa"), java_string_hash("BB"));
    let rows = group_incident_errors_by_hash(vec![
        ("BB".to_string(), 2),
        ("Aa".to_string(), 1),
        ("Aa".to_string(), 1),
        ("other".to_string(), 3),
    ]);
    assert_eq!(rows.len(), 2);
    let collided = rows.iter().find(|r| r.0 == java_string_hash("Aa")).cloned();
    assert_eq!(
        collided,
        Some((java_string_hash("Aa"), "Aa".to_string(), 2))
    );
}
