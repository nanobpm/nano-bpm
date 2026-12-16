//! `evaluationDate` must be honoured by the shared decision-instance filter
//! predicate, which drives both `searchDecisionInstances` and the
//! `deleteDecisionInstancesBatchOperation` item selection (#3206 review): an
//! ignored date filter would make a "delete before cutoff" batch delete every
//! evaluation.

use super::*;

fn row(key: u64, date_ms: u64) -> readstore::DecisionInstanceRow {
    readstore::DecisionInstanceRow {
        eval_instance_key: format!("{key}-1"),
        decision_evaluation_key: key,
        idx: 1,
        decision_id: "d".into(),
        decision_key: 1,
        decision_name: "d".into(),
        decision_type: "DECISION_TABLE".into(),
        version: 1,
        decision_requirements_id: "drg".into(),
        decision_requirements_key: 2,
        root_decision_key: 1,
        instance_key: 0,
        element_instance_key: 0,
        process_definition_key: String::new(),
        state: "EVALUATED".into(),
        evaluation_failure: None,
        evaluation_date_ms: date_ms,
        result_json: "null".into(),
        inputs_json: "[]".into(),
        rules_json: "[]".into(),
        tenant_id: "<default>".into(),
        business_id: None,
    }
}

fn cutoff(ms: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms).expect("valid ms")
}

#[test]
fn deletion_keys_respect_evaluation_date_lt_cutoff() {
    let rows = vec![row(10, 1_000), row(20, 5_000)];
    let filter = models::DecisionInstanceFilter {
        evaluation_date: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
            models::AdvancedDateTimeFilter {
                dollar_lt: Some(cutoff(3_000)),
                ..models::AdvancedDateTimeFilter::new()
            },
        )),
        ..models::DecisionInstanceFilter::new()
    };
    assert_eq!(matching_decision_evaluation_keys(&filter, &rows), vec![10]);
}

#[test]
fn deletion_keys_respect_evaluation_date_exact() {
    let rows = vec![row(10, 1_000), row(20, 5_000)];
    let filter = models::DecisionInstanceFilter {
        evaluation_date: Some(models::DateTimeFilterProperty::DateTimeUtc(cutoff(5_000))),
        ..models::DecisionInstanceFilter::new()
    };
    assert_eq!(matching_decision_evaluation_keys(&filter, &rows), vec![20]);
}
