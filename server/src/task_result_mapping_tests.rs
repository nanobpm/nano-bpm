use super::*;

/// An ordinary completion (no `result`, or an ad-hoc result) maps to `None`,
/// so the fast path builds a plain `complete_job_with` command.
#[test]
fn plain_and_adhoc_completions_have_no_task_result() {
    assert!(task_result_from_completion(&None).unwrap().is_none());
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: None,
    };
    assert!(task_result_from_completion(&Some(body)).unwrap().is_none());

    let adhoc = models::JobResultAdHocSubProcess {
        activate_elements: None,
        is_completion_condition_fulfilled: Some(true),
        is_cancel_remaining_instances: None,
        r_type: Some("adHocSubProcess".to_string()),
    };
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultAdHocSubProcess(adhoc)),
    };
    assert!(task_result_from_completion(&Some(body)).unwrap().is_none());
}

/// A user-task result that neither denies nor corrects is an ordinary
/// completion: it stays on the fast path (`None`), byte-unchanged.
#[test]
fn empty_user_task_result_stays_on_the_fast_path() {
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultUserTask(
            models::JobResultUserTask::new(),
        )),
    };
    assert!(task_result_from_completion(&Some(body)).unwrap().is_none());
}

/// #592 follow-up #3: a user-task-listener denial must be carried to the
/// engine (denied + reason), not silently dropped into a plain completion.
#[test]
fn user_task_denial_maps_to_engine_denial() {
    let user = models::JobResultUserTask {
        denied: Some(types::Nullable::Present(true)),
        denied_reason: Some(types::Nullable::Present("needs manager".to_string())),
        corrections: None,
        r_type: None,
    };
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultUserTask(user)),
    };
    let mapped = task_result_from_completion(&Some(body))
        .unwrap()
        .expect("task result");
    assert!(mapped.denied);
    assert_eq!(mapped.denied_reason.as_deref(), Some("needs manager"));
    assert!(mapped.corrections.is_empty());
}

/// A bare `deniedReason` without `denied = true` carries no meaning to the
/// engine (which only reads the reason when denied), so it must not by itself
/// force the slow task-listener path: an otherwise-empty result stays on the
/// fast completion path (`None`).
#[test]
fn bare_denied_reason_without_denial_stays_on_the_fast_path() {
    let user = models::JobResultUserTask {
        denied: None,
        denied_reason: Some(types::Nullable::Present("stray reason".to_string())),
        corrections: None,
        r_type: None,
    };
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultUserTask(user)),
    };
    assert!(task_result_from_completion(&Some(body)).unwrap().is_none());

    // Explicit denied = false with a reason behaves the same way.
    let user = models::JobResultUserTask {
        denied: Some(types::Nullable::Present(false)),
        denied_reason: Some(types::Nullable::Present("stray reason".to_string())),
        corrections: None,
        r_type: None,
    };
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultUserTask(user)),
    };
    assert!(task_result_from_completion(&Some(body)).unwrap().is_none());
}

/// User-task corrections map field-for-field onto the engine's
/// 8.11 create-by-version-tag must decode as its own variant, never as
/// by-id: the generated untagged enum would otherwise drop the tag and
/// silently start the latest version (the schema's `not` is not generated).
#[test]
fn create_instruction_with_version_tag_decodes_as_by_version_tag() {
    use models::ProcessInstanceCreationInstruction as I;
    let tagged: I =
        serde_json::from_str(r#"{"processDefinitionId":"p","processDefinitionVersionTag":"v1"}"#)
            .unwrap();
    assert!(
        matches!(&tagged, I::ProcessInstanceCreationInstructionByVersionTag(b)
                if b.process_definition_version_tag == "v1"),
        "got {tagged:?}"
    );
    let by_id: I = serde_json::from_str(r#"{"processDefinitionId":"p"}"#).unwrap();
    assert!(matches!(
        by_id,
        I::ProcessInstanceCreationInstructionById(_)
    ));
    let by_key: I = serde_json::from_str(r#"{"processDefinitionKey":"1"}"#).unwrap();
    assert!(matches!(
        by_key,
        I::ProcessInstanceCreationInstructionByKey(_)
    ));
    // A present tag must be a string and never accompanies a key: a null,
    // numeric, boolean or object tag must not fall back to by-id / by-key
    // and start the latest active version.
    for body in [
        r#"{"processDefinitionId":"p","processDefinitionVersionTag":null}"#,
        r#"{"processDefinitionId":"p","processDefinitionVersionTag":7}"#,
        r#"{"processDefinitionId":"p","processDefinitionVersionTag":true}"#,
        r#"{"processDefinitionId":"p","processDefinitionVersionTag":{}}"#,
        r#"{"processDefinitionKey":"1","processDefinitionVersionTag":null}"#,
        r#"{"processDefinitionKey":"1","processDefinitionVersionTag":"v1"}"#,
    ] {
        assert!(
            serde_json::from_str::<I>(body).is_err(),
            "{body} must be rejected"
        );
    }
}

/// `UserTaskCorrections`, honouring the OpenAPI contract
/// (`spec/jobs.yaml` `JobResultCorrections`): a JSON `null` (or omitted)
/// field *preserves* the persisted value (`None`, uncorrected), while an
/// attribute is *cleared* by an empty String (assignee/date) or empty list
/// (candidate collection).
#[test]
fn user_task_corrections_map_including_clear_semantics() {
    use chrono::TimeZone;
    let corrections = models::JobResultCorrections {
        assignee: Some(types::Nullable::Present("alice".to_string())),
        // null preserves (stays None); empty string below clears.
        due_date: Some(types::Nullable::Null),
        // present (epoch) date -> corrected to that value.
        follow_up_date: Some(types::Nullable::Present(
            models::ClearableDateTime::DateTimeUtc(chrono::Utc.timestamp_opt(0, 0).unwrap()),
        )),
        candidate_users: Some(types::Nullable::Present(vec!["u1".to_string()])),
        // empty list clears the candidate groups.
        candidate_groups: Some(types::Nullable::Present(Vec::new())),
        priority: Some(types::Nullable::Present(80)),
    };
    let user = models::JobResultUserTask {
        denied: None,
        denied_reason: None,
        corrections: Some(types::Nullable::Present(corrections)),
        r_type: None,
    };
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultUserTask(user)),
    };
    let mapped = task_result_from_completion(&Some(body))
        .unwrap()
        .expect("task result");
    assert!(!mapped.denied);
    let c = &mapped.corrections;
    assert_eq!(c.assignee.as_deref(), Some("alice"));
    // null due date preserves -> None (NOT cleared).
    assert_eq!(c.due_date, None);
    // a present (epoch) follow-up date is corrected.
    assert!(c.follow_up_date.is_some());
    assert_eq!(c.candidate_users, Some(vec!["u1".to_string()]));
    // empty candidate-group list clears -> Some(empty).
    assert_eq!(c.candidate_groups, Some(Vec::new()));
    assert_eq!(c.priority, Some(80));
    assert!(!mapped.is_empty());
}

/// A corrections object whose fields are all JSON `null` (or omitted)
/// preserves every attribute — nothing is corrected — so the result carries
/// no corrections and stays on the fast completion path.
#[test]
fn user_task_corrections_all_null_preserve_and_correct_nothing() {
    let corrections = models::JobResultCorrections {
        assignee: Some(types::Nullable::Null),
        due_date: Some(types::Nullable::Null),
        follow_up_date: Some(types::Nullable::Null),
        candidate_users: Some(types::Nullable::Null),
        candidate_groups: Some(types::Nullable::Null),
        priority: Some(types::Nullable::Null),
    };
    let user = models::JobResultUserTask {
        denied: None,
        denied_reason: None,
        corrections: Some(types::Nullable::Present(corrections)),
        r_type: None,
    };
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultUserTask(user)),
    };
    // All-null corrections correct nothing -> ordinary completion (fast path).
    assert!(task_result_from_completion(&Some(body)).unwrap().is_none());
}

/// #592 follow-up: a user-task-listener result completed *with* variables is
/// rejected at the boundary with 400 instead of silently discarding them
/// (the "success but intent discarded" defect class). This guards every
/// completion entry point (REST + stream) via the shared helper.
#[test]
fn task_result_with_variables_is_rejected() {
    let task_result = Some(TaskListenerJobResult {
        denied: true,
        denied_reason: Some("needs manager".to_string()),
        corrections: UserTaskCorrections::default(),
    });
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("amount".to_string(), Value::Int(42));

    let rejection = reject_task_result_with_variables(&task_result, &variables)
        .expect("task-listener result with variables must be rejected");
    assert_eq!(rejection.0, 400);
    assert!(rejection.1.contains("cannot be completed with variables"));
}

/// A task-listener result with *no* variables is allowed (the ordinary
/// task-listener completion path), and a plain completion with variables is
/// allowed (no task result) — the guard fires only on the invalid pairing.
#[test]
fn task_result_without_variables_and_plain_with_variables_are_allowed() {
    let task_result = Some(TaskListenerJobResult {
        denied: true,
        denied_reason: Some("needs manager".to_string()),
        corrections: UserTaskCorrections::default(),
    });
    let empty = std::collections::BTreeMap::new();
    assert!(reject_task_result_with_variables(&task_result, &empty).is_none());

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("amount".to_string(), Value::Int(42));
    assert!(reject_task_result_with_variables(&None, &variables).is_none());
}
