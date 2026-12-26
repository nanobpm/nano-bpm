use super::*;

/// An ordinary completion (no `result`) maps to `None`, so the non-agentic
/// path builds a plain `complete_job_with` command.
#[test]
fn plain_completion_has_no_adhoc_result() {
    assert!(adhoc_result_from_completion(&None).is_none());
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: None,
    };
    assert!(adhoc_result_from_completion(&Some(body)).is_none());
}

/// A `userTask` result is not an ad-hoc result.
#[test]
fn user_task_result_is_not_an_adhoc_result() {
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultUserTask(
            models::JobResultUserTask::new(),
        )),
    };
    assert!(adhoc_result_from_completion(&Some(body)).is_none());
}

/// The Camunda `adHocSubProcess` `JobResult` maps field-for-field onto the
/// engine's `AdHocJobResult`, including per-element activation variables.
#[test]
fn adhoc_result_maps_activate_elements_and_flags() {
    let mut vars = std::collections::HashMap::new();
    vars.insert(
        "query".to_string(),
        types::Object(serde_json::json!("bananas")),
    );
    let element = models::JobResultActivateElement {
        element_id: Some("Search_Recipe".to_string()),
        variables: Some(types::Nullable::Present(vars)),
    };
    let adhoc = models::JobResultAdHocSubProcess {
        activate_elements: Some(vec![element]),
        is_completion_condition_fulfilled: Some(true),
        is_cancel_remaining_instances: Some(false),
        r_type: Some("adHocSubProcess".to_string()),
    };
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultAdHocSubProcess(adhoc)),
    };

    let mapped = adhoc_result_from_completion(&Some(body)).expect("adhoc result");
    assert_eq!(mapped.activate_elements.len(), 1);
    assert_eq!(mapped.activate_elements[0].element_id, "Search_Recipe");
    assert_eq!(
        mapped.activate_elements[0].variables.get("query"),
        Some(&Value::Str("bananas".to_string()))
    );
    assert!(mapped.completion_condition_fulfilled);
    assert!(!mapped.cancel_remaining_instances);
    assert!(!mapped.is_empty());
}
