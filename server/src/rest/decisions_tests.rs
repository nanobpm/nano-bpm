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
        decision_instance_key: key as i64,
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

/// Legacy history can share one evaluation key across process instances, and
/// deleting a key deletes every owner (#3206 review). A key is selected only
/// when every owning instance has a matching row, so a filter that matches
/// instance 5 never deletes unmatched instance 6's history.
#[test]
fn deletion_keys_skip_shared_key_when_an_owner_does_not_match() {
    let mut a = row(30, 1_000);
    a.instance_key = 5;
    let mut b = row(30, 9_000);
    b.instance_key = 6;
    let mut c = row(40, 1_000);
    c.instance_key = 7;
    let mut d = row(40, 2_000);
    d.instance_key = 8;
    let filter = models::DecisionInstanceFilter {
        evaluation_date: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
            models::AdvancedDateTimeFilter {
                dollar_lt: Some(cutoff(3_000)),
                ..models::AdvancedDateTimeFilter::new()
            },
        )),
        ..models::DecisionInstanceFilter::new()
    };
    assert_eq!(
        matching_decision_evaluation_keys(&filter, &[a, b, c, d]),
        vec![40]
    );
}

fn before(ms: i64) -> models::DecisionInstanceFilter {
    models::DecisionInstanceFilter {
        evaluation_date: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
            models::AdvancedDateTimeFilter {
                dollar_lt: Some(cutoff(ms)),
                ..models::AdvancedDateTimeFilter::new()
            },
        )),
        ..models::DecisionInstanceFilter::new()
    }
}

/// Two activations of one instance sharing a legacy key on opposite sides of
/// the cutoff (#3206 review): deleting the key would erase the unmatched one.
#[test]
fn deletion_keys_skip_shared_legacy_key_within_one_instance() {
    let mut a = row(50, 1_000);
    a.instance_key = 5;
    a.element_instance_key = 100;
    let mut b = row(50, 9_000);
    b.instance_key = 5;
    b.element_instance_key = 101;
    assert!(matching_decision_evaluation_keys(&before(3_000), &[a, b]).is_empty());
}

/// A legacy key equal to its root definition key also deletes, via the root
/// alias, newer evaluations with distinct modern keys in that instance
/// (#3206 review): a matching legacy key must not reach an unmatched one.
#[test]
fn deletion_keys_skip_legacy_key_whose_root_alias_reaches_unmatched() {
    let rows = |modern_ms: u64| {
        let mut legacy = row(1, 1_000); // key == root_decision_key (1)
        legacy.instance_key = 5;
        let mut modern = row(60, modern_ms);
        modern.instance_key = 5;
        [legacy, modern]
    };
    assert!(matching_decision_evaluation_keys(&before(3_000), &rows(9_000)).is_empty());
    // Both before the cutoff: the modern key is deletable, but the alias key
    // never is — its wildcard scope can grow before the batch runs.
    assert_eq!(
        matching_decision_evaluation_keys(&before(3_000), &rows(2_000)),
        vec![60]
    );
}

/// An evaluation arriving between selection and the (possibly suspended)
/// batch execution must not fall into a selected key's deletion scope
/// (#3206 review): a lone legacy alias key is never selected, because
/// `retract_decision_evaluation`'s root wildcard would reach it.
#[test]
fn deletion_keys_never_select_root_alias_key() {
    let mut legacy = row(1, 1_000); // key == root_decision_key (1)
    legacy.instance_key = 5;
    assert!(matching_decision_evaluation_keys(&before(3_000), &[legacy]).is_empty());
}

#[test]
fn routed_node_is_retried_unless_its_own_probe_deleted() {
    // Routed probe 404'd (a peer may have succeeded): retry it.
    assert!(!skip_routed_retry(false, true));
    // Routed probe deleted: skip only the routed node.
    assert!(skip_routed_retry(true, true));
    assert!(!skip_routed_retry(true, false));
    assert!(!skip_routed_retry(false, false));
}
