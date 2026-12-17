//! #2705: the user-operations audit log over the REST surface. Commands run
//! under an authenticated caller land as SUCCESS entries, rejected ones as
//! FAIL entries, and the three endpoints read them back.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;

use super::*;

const USER_TASK_BPMN: &str = r#"
  <bpmn:definitions
      xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
      xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
    <bpmn:process id="audit-review">
      <bpmn:startEvent id="s" />
      <bpmn:userTask id="review">
        <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
      </bpmn:userTask>
      <bpmn:endEvent id="e" />
      <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="review" />
      <bpmn:sequenceFlow id="f1" sourceRef="review" targetRef="e" />
    </bpmn:process>
  </bpmn:definitions>"#;

fn alice() -> Option<CallerClaims> {
    Some(CallerClaims::user("alice"))
}

async fn search(server: &ServerImpl) -> Vec<models::AuditLogResult> {
    let resp = server.search_audit_logs_impl(&None).await.expect("search");
    let apis::audit_log::SearchAuditLogsResponse::Status200_TheAuditLogsSearchResult(r) = resp
    else {
        panic!("search must succeed: {resp:?}");
    };
    r.items
}

/// Polls the search until `done` holds (the read model projects async).
async fn search_until(
    server: &ServerImpl,
    done: impl Fn(&[models::AuditLogResult]) -> bool,
) -> Vec<models::AuditLogResult> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let items = search(server).await;
        if done(&items) || std::time::Instant::now() > deadline {
            return items;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

fn op(r: &models::AuditLogResult) -> (String, String, String) {
    (
        r.operation_type.to_string(),
        r.entity_type.to_string(),
        r.result.to_string(),
    )
}

#[tokio::test]
async fn caller_operations_are_audited_and_served() {
    let server = ServerImpl::default();
    caller_scope::scope(
        alice(),
        server.deploy_centralized(
            vec![("audit-review.bpmn".into(), USER_TASK_BPMN.into())],
            "<default>".into(),
        ),
    )
    .await
    .expect("deploy");

    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("audit-review".to_string()),
    );
    let resp = caller_scope::scope(alice(), server.create_process_instance_impl(&body))
        .await
        .expect("create");
    let apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(created) = resp
    else {
        panic!("create must succeed: {resp:?}");
    };
    let pik = created.process_instance_key.0.clone();

    // Assigning the instance's user task is a USER_TASK entry, served by the
    // user-task audit search.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let task_key = loop {
        if let Some(t) = server
            .store
            .user_tasks()
            .into_iter()
            .find(|t| t.instance_key.to_string() == pik)
        {
            break t.key;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the user task projects"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    let _ = caller_scope::scope(
        alice(),
        server.assign_user_task_impl(
            &models::AssignUserTaskPathParams {
                user_task_key: task_key.to_string(),
            },
            &models::UserTaskAssignmentRequest::new("bob".to_string()),
        ),
    )
    .await
    .expect("assign");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let task_items = loop {
        let resp = server
            .search_user_task_audit_logs_impl(
                &models::SearchUserTaskAuditLogsPathParams {
                    user_task_key: task_key.to_string(),
                },
                &None,
            )
            .await
            .expect("search");
        let apis::user_task::SearchUserTaskAuditLogsResponse::Status200_TheUserTaskAuditLogSearchResult(r) = resp
        else {
            panic!("{resp:?}");
        };
        if !r.items.is_empty() || std::time::Instant::now() > deadline {
            break r.items;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    assert_eq!(task_items.len(), 1, "{task_items:?}");
    assert_eq!(
        task_items[0].operation_type,
        models::AuditLogOperationTypeEnum::Assign
    );
    assert_eq!(
        task_items[0].category,
        models::AuditLogCategoryEnum::UserTasks
    );
    assert_eq!(task_items[0].entity_key, task_key.to_string());

    // A rejected command (cancel of an unknown instance) is a FAIL entry.
    let _ = caller_scope::scope(
        alice(),
        server.cancel_process_instance_impl(
            &models::CancelProcessInstancePathParams {
                process_instance_key: "2251799813685999".to_string(),
            },
            &None,
        ),
    )
    .await;

    let items = search_until(&server, |items| {
        items
            .iter()
            .any(|r| r.result == models::AuditLogResultEnum::Fail)
            && items.iter().any(|r| {
                r.operation_type == models::AuditLogOperationTypeEnum::Create
                    && r.entity_type == models::AuditLogEntityTypeEnum::ProcessInstance
            })
    })
    .await;
    let ops: Vec<_> = items.iter().map(op).collect();
    let create = items
        .iter()
        .find(|r| {
            r.operation_type == models::AuditLogOperationTypeEnum::Create
                && r.entity_type == models::AuditLogEntityTypeEnum::ProcessInstance
        })
        .unwrap_or_else(|| panic!("a CREATE PROCESS_INSTANCE entry: {ops:?}"));
    assert_eq!(create.entity_key, pik);
    // The deployment (a detached deploy owner, #1855) keeps its caller too.
    assert!(
        items.iter().any(
            |r| r.entity_type == models::AuditLogEntityTypeEnum::Resource
                && r.operation_type == models::AuditLogOperationTypeEnum::Create
                && r.actor_id == types::Nullable::Present("alice".to_string())
        ),
        "a CREATE RESOURCE entry: {ops:?}"
    );
    assert_eq!(create.result, models::AuditLogResultEnum::Success);
    assert_eq!(
        create.actor_id,
        types::Nullable::Present("alice".to_string())
    );
    assert_eq!(
        create.actor_type,
        types::Nullable::Present(models::AuditLogActorTypeEnum::User)
    );
    assert_eq!(
        create.process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(pik.clone()))
    );
    let fail = items
        .iter()
        .find(|r| r.result == models::AuditLogResultEnum::Fail)
        .unwrap_or_else(|| panic!("a FAIL entry: {ops:?}"));
    assert_eq!(
        (fail.operation_type, fail.entity_type),
        (
            models::AuditLogOperationTypeEnum::Cancel,
            models::AuditLogEntityTypeEnum::ProcessInstance
        )
    );

    // GET by key round-trips; an unknown or malformed key is a 404.
    let got = server
        .get_audit_log_impl(&models::GetAuditLogPathParams {
            audit_log_key: create.audit_log_key.0.clone(),
        })
        .await
        .expect("get");
    assert!(
        matches!(&got, apis::audit_log::GetAuditLogResponse::Status200_TheAuditLogEntryIsSuccessfullyReturned(r) if r == create),
        "{got:?}"
    );
    for missing in ["1", "not-a-key"] {
        let got = server
            .get_audit_log_impl(&models::GetAuditLogPathParams {
                audit_log_key: missing.to_string(),
            })
            .await
            .expect("get");
        assert!(
            matches!(
                got,
                apis::audit_log::GetAuditLogResponse::Status404_TheAuditLogWithTheGivenKeyWasNotFound(_)
            ),
            "{got:?}"
        );
    }

    // A filtered search keeps only the matching entries.
    let mut filter = models::AuditLogFilter::new();
    filter.result = Some(models::AuditLogResultFilterProperty::AuditLogResultEnum(
        models::AuditLogResultEnum::Fail,
    ));
    let mut q = models::AuditLogSearchQueryRequest::new();
    q.filter = Some(filter);
    let resp = server
        .search_audit_logs_impl(&Some(q))
        .await
        .expect("search");
    let apis::audit_log::SearchAuditLogsResponse::Status200_TheAuditLogsSearchResult(r) = resp
    else {
        panic!("{resp:?}");
    };
    assert!(!r.items.is_empty());
    assert!(
        r.items
            .iter()
            .all(|i| i.result == models::AuditLogResultEnum::Fail)
    );
}

/// Without a caller (authorizations disabled) nothing is audited, so the
/// write path behaves exactly as before.
#[tokio::test]
async fn commands_without_a_caller_are_not_audited() {
    let server = ServerImpl::default();
    server
        .deploy_centralized(
            vec![("audit-review.bpmn".into(), USER_TASK_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("audit-review".to_string()),
    );
    let _ = server
        .create_process_instance_impl(&body)
        .await
        .expect("create");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(search(&server).await.is_empty());
}

#[tokio::test]
async fn user_task_audit_log_search_rejects_a_malformed_key() {
    let server = ServerImpl::default();
    let resp = server
        .search_user_task_audit_logs_impl(
            &models::SearchUserTaskAuditLogsPathParams {
                user_task_key: "nope".to_string(),
            },
            &None,
        )
        .await
        .expect("search");
    assert!(
        matches!(
            resp,
            apis::user_task::SearchUserTaskAuditLogsResponse::Status400_TheProvidedDataIsNotValid(
                _
            )
        ),
        "{resp:?}"
    );
}

/// A REST resource deletion runs on a detached owner task: the caller is
/// carried onto its deciding `DeleteResource`, so the deletion is a SUCCESS
/// entry and a deletion the engine rejects (already deleted) a FAIL entry.
#[tokio::test]
async fn rest_resource_deletion_keeps_its_caller() {
    let server = ServerImpl::default();
    caller_scope::scope(
        alice(),
        server.deploy_centralized(
            vec![("audit-review.bpmn".into(), USER_TASK_BPMN.into())],
            "<default>".into(),
        ),
    )
    .await
    .expect("deploy");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let def = loop {
        if let Some(d) = server
            .store
            .process_definitions()
            .into_iter()
            .find(|d| d.process_id == "audit-review")
        {
            break d.key;
        }
        assert!(std::time::Instant::now() < deadline, "definition projects");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    for _ in 0..2 {
        let _ = caller_scope::scope(
            alice(),
            server.delete_resource_impl(
                &models::DeleteResourcePathParams {
                    resource_key: def.to_string(),
                },
                &None,
            ),
        )
        .await;
    }
    let is_delete = |r: &models::AuditLogResult| {
        r.operation_type == models::AuditLogOperationTypeEnum::Delete
            && r.actor_id == types::Nullable::Present("alice".to_string())
    };
    let items = search_until(&server, |items| {
        items
            .iter()
            .any(|r| is_delete(r) && r.result == models::AuditLogResultEnum::Success)
            && items
                .iter()
                .any(|r| is_delete(r) && r.result == models::AuditLogResultEnum::Fail)
    })
    .await;
    let ops: Vec<_> = items.iter().map(op).collect();
    for result in [
        models::AuditLogResultEnum::Success,
        models::AuditLogResultEnum::Fail,
    ] {
        assert_eq!(
            items
                .iter()
                .filter(|r| is_delete(r) && r.result == result)
                .count(),
            1,
            "one attributed {result:?} DELETE: {ops:?}"
        );
    }
}

/// #2702 review: an identity write runs in a detached owner task, which
/// does not inherit the request's task-local caller; the authoritative
/// apply must still journal it.
#[tokio::test]
async fn identity_writes_journal_their_caller() {
    let server = ServerImpl::default();
    let events = caller_scope::scope(
        alice(),
        server.apply_identity_command(
            nanobpmn_engine_core::identity::IdentityCommand::CreateGroup {
                group_id: "auditors".to_string(),
                name: "Auditors".to_string(),
                description: String::new(),
            },
        ),
    )
    .await
    .expect("created");
    let callers: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            Event::CallerAttributed { caller, .. } => Some(caller.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(callers, alice().into_iter().collect::<Vec<_>>());
}

/// Deploys `proc` (unattributed) on `server`.
async fn deploy_built(server: &ServerImpl, proc: nanobpmn_engine_core::ProcessDefinition) {
    let mut names = std::collections::HashMap::new();
    names.insert(proc.id.clone(), format!("{}.bpmn", proc.id));
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
}

fn is_alice(r: &models::AuditLogResult) -> bool {
    r.actor_id == types::Nullable::Present("alice".to_string())
}

/// #2801: a batch operation executes its items on a detached task; every
/// item command it issues is still the batch requester's.
#[tokio::test]
async fn batch_execution_keeps_its_caller() {
    use apis::process_instance::CancelProcessInstancesBatchOperationResponse as CreateResp;
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("audit-batch")
        .start_event("s")
        .user_task("wait")
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("valid process");
    deploy_built(&server, proc).await;
    let (instance_key, _) = server
        .create_for_stream(
            Some("audit-batch".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the instance");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !server
        .batch_matched_process_instances(
            &models::ProcessInstanceFilter::new(),
            BatchHierarchyPolicy::HonourFilters,
        )
        .contains(&instance_key)
    {
        assert!(std::time::Instant::now() < deadline, "instance projects");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let req = models::ProcessInstanceCancellationBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
    );
    let resp = caller_scope::scope(
        alice(),
        server.cancel_process_instances_batch_operation_impl(&req),
    )
    .await
    .expect("batch");
    assert!(
        matches!(
            resp,
            CreateResp::Status200_TheBatchOperationRequestWasCreated(_)
        ),
        "{resp:?}"
    );
    let is_cancel = |r: &models::AuditLogResult| {
        r.operation_type == models::AuditLogOperationTypeEnum::Cancel
            && r.entity_type == models::AuditLogEntityTypeEnum::ProcessInstance
    };
    let items = search_until(&server, |items| items.iter().any(is_cancel)).await;
    let ops: Vec<_> = items.iter().map(op).collect();
    let cancel = items
        .iter()
        .find(|r| is_cancel(r))
        .unwrap_or_else(|| panic!("a CANCEL PROCESS_INSTANCE entry: {ops:?}"));
    assert!(is_alice(cancel), "attributed to alice: {cancel:?}");
    assert_eq!(cancel.entity_key, instance_key.to_string());
}

/// #2815 (ADR 0071 required test 3): a deployment the gateway refuses before
/// any engine sees it — its resource does not parse — is still a rejected
/// command with a caller, so it is a `FAIL` `CREATE` / `RESOURCE` entry, once.
/// A successful process deployment names its process definition (Camunda
/// 8.9 `ProcessAuditLogTransformer`), so the definition filters find it.
#[tokio::test]
async fn gateway_refused_deployments_are_fail_entries() {
    let server = ServerImpl::default();
    let refused = caller_scope::scope(
        alice(),
        server.deploy_centralized(
            vec![("broken.bpmn".into(), "<not-bpmn".into())],
            "<default>".into(),
        ),
    )
    .await;
    assert!(matches!(refused, Err((400, _))), "{refused:?}");
    caller_scope::scope(
        alice(),
        server.deploy_centralized(
            vec![("audit-review.bpmn".into(), USER_TASK_BPMN.into())],
            "<default>".into(),
        ),
    )
    .await
    .expect("deploy");
    let items = search_until(&server, |items| items.len() >= 2).await;
    let ops: Vec<_> = items.iter().map(op).collect();
    assert_eq!(items.len(), 2, "{ops:?}");
    let fail = items
        .iter()
        .find(|r| r.result == models::AuditLogResultEnum::Fail)
        .unwrap_or_else(|| panic!("no FAIL entry: {ops:?}"));
    assert_eq!(
        op(fail),
        (
            "CREATE".to_string(),
            "RESOURCE".to_string(),
            "FAIL".to_string()
        )
    );
    assert_eq!(fail.actor_id, types::Nullable::Present("alice".to_string()));
    let ok = items
        .iter()
        .find(|r| r.result == models::AuditLogResultEnum::Success)
        .unwrap_or_else(|| panic!("no SUCCESS entry: {ops:?}"));
    assert_eq!(
        ok.process_definition_id,
        types::Nullable::Present("audit-review".to_string())
    );
    let types::Nullable::Present(pdk) = &ok.process_definition_key else {
        panic!("the deployment names no process definition key: {ok:?}");
    };
    // The filter a Camunda client uses to find a definition's entries.
    let filter: models::AuditLogFilter =
        serde_json::from_value(serde_json::json!({"processDefinitionId": "audit-review"}))
            .expect("filter");
    let found: Vec<_> = items
        .iter()
        .filter(|r| {
            server
                .store
                .audit_log(r.audit_log_key.0.parse().expect("key"))
                .is_some_and(|row| {
                    nanobpmn_search::audit_log::match_audit_log_filter(&row, &filter)
                })
        })
        .collect();
    assert_eq!(found.len(), 1, "{ops:?}");
    assert_eq!(
        found[0].process_definition_key,
        types::Nullable::Present(pdk.clone())
    );
}

/// A deployment refused without a caller is not audited.
#[tokio::test]
async fn gateway_refused_deployments_without_a_caller_are_not_audited() {
    let server = ServerImpl::default();
    let refused = server
        .deploy_centralized(
            vec![("broken.bpmn".into(), "<not-bpmn".into())],
            "<default>".into(),
        )
        .await;
    assert!(refused.is_err());
    assert!(search(&server).await.is_empty());
}

/// #2703 review: a deletion refused by the authorization preflight (the
/// caller lacks `DELETE_PROCESS`) never reaches the deciding apply, yet must
/// still leave an attributed `FAIL` `DELETE` / `RESOURCE` entry.
#[tokio::test]
async fn deletion_denied_by_the_authorization_preflight_is_a_fail_entry() {
    use nanobpmn_engine_core::identity::IdentityCommand;
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    let server = ServerImpl::default();
    server
        .deploy_centralized(
            vec![("audit-review.bpmn".into(), USER_TASK_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let def = loop {
        if let Some(d) = server
            .store
            .process_definitions()
            .into_iter()
            .find(|d| d.process_id == "audit-review")
        {
            break d.key;
        }
        assert!(std::time::Instant::now() < deadline, "definition projects");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    let resp = caller_scope::scope(
        alice(),
        server.delete_resource_impl(
            &models::DeleteResourcePathParams {
                resource_key: def.to_string(),
            },
            &None,
        ),
    )
    .await;
    assert!(
        format!("{resp:?}").contains("DELETE_PROCESS"),
        "denied for DELETE_PROCESS: {resp:?}"
    );
    let is_denied_delete = |r: &models::AuditLogResult| {
        r.operation_type == models::AuditLogOperationTypeEnum::Delete
            && r.entity_type == models::AuditLogEntityTypeEnum::Resource
            && r.result == models::AuditLogResultEnum::Fail
            && r.actor_id == types::Nullable::Present("alice".to_string())
    };
    let items = search_until(&server, |items| items.iter().any(is_denied_delete)).await;
    let ops: Vec<_> = items.iter().map(op).collect();
    assert_eq!(
        items.iter().filter(|r| is_denied_delete(r)).count(),
        1,
        "one attributed FAIL DELETE RESOURCE: {ops:?}"
    );
}

/// #2703 review: the deletion preflight reads grants only AFTER partition
/// 0's read barrier. A newly elected leader that has not yet applied its
/// predecessor's committed revocation catches up inside the barrier (here
/// the revocation applies in it), so a revoked caller is denied; a failed
/// barrier fails closed (503) instead of deciding on stale grants.
#[tokio::test]
async fn deletion_preflight_rechecks_grants_after_the_read_barrier() {
    use nanobpmn_engine_core::Event;
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    use nanobpmn_engine_core::identity::{
        AuthorizationResourceType, AuthorizationSpec, IdentityCommand, IdentityRecord, OwnerType,
        PermissionType, ResourceMatcher,
    };
    let server = ServerImpl::default();
    server
        .deploy_centralized(
            vec![("audit-review.bpmn".into(), USER_TASK_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let def = loop {
        if let Some(d) = server
            .store
            .process_definitions()
            .into_iter()
            .find(|d| d.process_id == "audit-review")
        {
            break d.key;
        }
        assert!(std::time::Instant::now() < deadline, "definition projects");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    let events = server
        .apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "alice".into(),
            resource_type: AuthorizationResourceType::Resource,
            resource: ResourceMatcher::Id("audit-review".into()),
            permissions: [PermissionType::DeleteProcess].into_iter().collect(),
        }))
        .await
        .expect("grant applies");
    let authorization_key = events
        .iter()
        .find_map(|e| match e {
            Event::IdentityChanged {
                record: IdentityRecord::AuthorizationCreated(a),
                ..
            } => Some(a.key),
            _ => None,
        })
        .expect("authorization created");
    let caller = alice();
    // Granted: the preflight allows.
    assert_eq!(
        server
            .preflight_deletion_authorization_with(def, false, false, caller.as_ref(), async {
                true
            })
            .await,
        Ok(())
    );
    // A failed barrier fails closed, even for a granted caller.
    assert_eq!(
        server
            .preflight_deletion_authorization_with(def, false, false, caller.as_ref(), async {
                false
            })
            .await
            .map_err(|(code, _)| code),
        Err(503)
    );
    // Revoked, then a new leader: its barrier applies the predecessor's
    // committed revocation before the grants are read, so the delete is denied.
    let denied = server
        .preflight_deletion_authorization_with(def, false, false, caller.as_ref(), async {
            server
                .apply_identity_command(IdentityCommand::DeleteAuthorization { authorization_key })
                .await
                .expect("revocation applies");
            true
        })
        .await;
    assert!(
        matches!(&denied, Err((403, m)) if m.contains("DELETE_PROCESS")),
        "revoked caller denied: {denied:?}"
    );
}
