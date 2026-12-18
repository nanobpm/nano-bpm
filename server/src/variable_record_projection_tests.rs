use nanobpmn_search::variable::variable_search_result;

use super::*;

fn row(instance_key: u64, scope_key: u64, name: &str, value: &str) -> readstore::VariableRow {
    readstore::VariableRow {
        key: 9000,
        instance_key,
        scope_key,
        name: name.to_string(),
        value: value.to_string(),
        process_definition_id: "loan".to_string(),
        process_definition_key: "42".to_string(),
    }
}

/// A Zeebe VARIABLE record carries `scopeKey` distinct from
/// `processInstanceKey` for a nested scope (sub-process / MI body / child
/// element instance). Both REST projections must surface that split rather
/// than collapsing the scope onto the instance.
#[test]
fn variable_search_result_reports_the_nested_scope_key() {
    let v = row(1001, 2001, "approved", "true");
    let r = variable_search_result(&v, false);
    assert_eq!(r.scope_key, models::ScopeKey("2001".to_string()));
    assert_eq!(
        r.process_instance_key,
        models::ProcessInstanceKey("1001".to_string())
    );
    assert_ne!(r.scope_key.0, r.process_instance_key.0);
}

#[test]
fn variable_result_reports_the_nested_scope_key() {
    let v = row(1001, 2001, "approved", "true");
    let r = variable_result(&v);
    assert_eq!(r.scope_key, models::ScopeKey("2001".to_string()));
    assert_eq!(
        r.process_instance_key,
        models::ProcessInstanceKey("1001".to_string())
    );
}

/// Root-scope variables report `scopeKey == processInstanceKey`, matching
/// Zeebe's shape for process-level variables.
#[test]
fn root_scope_variable_reports_scope_equal_to_instance() {
    let v = row(1001, 1001, "amount", "500");
    let r = variable_search_result(&v, false);
    assert_eq!(r.scope_key.0, r.process_instance_key.0);
    assert_eq!(r.scope_key, models::ScopeKey("1001".to_string()));
}
