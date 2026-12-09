//! `searchAuditLogs` / `searchUserTaskAuditLogs` / `getAuditLog` (#2705,
//! Camunda 8.9): the one audit-log pipeline. Both searches share ONE filter
//! predicate, ONE sort projection and ONE result projection, so they cannot
//! drift. The entries come from the read model's `audit_logs` projection
//! ([`readstore::AuditLogRow`]).

use nanobpmn_read_model as readstore;

use crate::{convert::ms_to_datetime, models, query, types};

/// `POST /v2/audit-logs/search` over `rows`.
pub fn search_audit_logs(
    rows: &[readstore::AuditLogRow],
    body: Option<&models::AuditLogSearchQueryRequest>,
) -> models::AuditLogSearchQueryResult {
    let filter = body.and_then(|q| q.filter.as_ref());
    run(
        rows,
        |row| filter.is_none_or(|f| match_audit_log_filter(row, f)),
        body.and_then(|q| q.sort.as_ref()),
        body.and_then(|q| q.page.as_ref()),
    )
}

/// `POST /v2/user-tasks/{userTaskKey}/audit-logs/search` over `rows`, the
/// entries of one user task.
pub fn search_user_task_audit_logs(
    rows: &[readstore::AuditLogRow],
    body: Option<&models::UserTaskAuditLogSearchQueryRequest>,
) -> models::AuditLogSearchQueryResult {
    let filter = body.and_then(|q| q.filter.as_ref());
    run(
        rows,
        |row| filter.is_none_or(|f| match_user_task_audit_log_filter(row, f)),
        body.and_then(|q| q.sort.as_ref()),
        body.and_then(|q| q.page.as_ref()),
    )
}

fn run(
    rows: &[readstore::AuditLogRow],
    keep: impl Fn(&readstore::AuditLogRow) -> bool,
    sort: Option<&Vec<models::AuditLogSearchQuerySortRequest>>,
    page: Option<&models::SearchQueryPageRequest>,
) -> models::AuditLogSearchQueryResult {
    let mut matched: Vec<&readstore::AuditLogRow> = rows.iter().filter(|r| keep(r)).collect();
    let sort = query::sort_keys(sort, |r: &models::AuditLogSearchQuerySortRequest| {
        (r.field.clone(), r.order)
    });
    query::sort_items(
        &mut matched,
        &sort,
        |r, f| audit_log_sort_val(r, f),
        |r| r.key,
    );
    let sorted: Vec<(u64, &readstore::AuditLogRow)> =
        matched.into_iter().map(|r| (r.key, r)).collect();
    let page = query::paginate(sorted, page);
    let items = page.items.into_iter().map(audit_log_result).collect();
    models::AuditLogSearchQueryResult::new(page.response, items)
}

fn s(key: Option<u64>) -> Option<String> {
    key.map(|k| k.to_string())
}

/// The full `AuditLogFilter` predicate.
pub fn match_audit_log_filter(r: &readstore::AuditLogRow, f: &models::AuditLogFilter) -> bool {
    let x = &r.facts;
    let key = r.key.to_string();
    query::match_audit_log_key(&f.audit_log_key, Some(&key))
        && query::match_process_definition_key_opt(
            &f.process_definition_key,
            s(x.process_definition_key).as_deref(),
        )
        && query::match_process_instance_key_opt(
            &f.process_instance_key,
            s(x.process_instance_key).as_deref(),
        )
        && query::match_element_instance_key_opt(
            &f.element_instance_key,
            s(x.element_instance_key).as_deref(),
        )
        && query::match_audit_operation_type(&f.operation_type, Some(&r.operation_type))
        && query::match_audit_result(&f.result, Some(&r.result))
        && query::match_date_time_ms(&f.timestamp, Some(r.timestamp_ms as i64))
        && query::match_string_opt(&f.actor_id, r.actor_id.as_deref())
        && query::match_audit_actor_type(&f.actor_type, Some(&r.actor_type))
        && query::match_string_opt(&f.agent_element_id, None)
        && query::match_audit_entity_key(&f.entity_key, s(r.entity_key).as_deref())
        && query::match_audit_entity_type(&f.entity_type, Some(&r.entity_type))
        && query::match_string_opt(&f.tenant_id, Some(&r.tenant_id))
        && query::match_audit_category(&f.category, Some(&r.category))
        && query::match_deployment_key_opt(&f.deployment_key, s(x.deployment_key).as_deref())
        && query::match_form_key_opt(&f.form_key, None)
        && query::match_resource_key_opt(&f.resource_key, s(x.resource_key).as_deref())
        && match_absent_batch_operation_type(&f.batch_operation_type)
        && query::match_string_opt(&f.process_definition_id, x.process_definition_id.as_deref())
        && query::match_job_key_opt(&f.job_key, s(x.job_key).as_deref())
        && match_basic_string_opt(&f.user_task_key, s(x.user_task_key).as_deref())
        && query::match_string_opt(
            &f.decision_requirements_id,
            x.decision_requirements_id.as_deref(),
        )
        && query::match_decision_requirements_key_opt(
            &f.decision_requirements_key,
            s(x.decision_requirements_key).as_deref(),
        )
        && query::match_string_opt(&f.decision_definition_id, x.decision_definition_id.as_deref())
        && query::match_decision_definition_key_opt(
            &f.decision_definition_key,
            s(x.decision_definition_key).as_deref(),
        )
        && query::match_decision_evaluation_key_opt(
            &f.decision_evaluation_key,
            s(x.decision_evaluation_key).as_deref(),
        )
        // Nano records no related entity, agent or inbound channel: those
        // filters match only absence.
        && query::match_audit_entity_key(&f.related_entity_key, None)
        && query::match_audit_entity_type(&f.related_entity_type, None)
        && query::match_string_opt(&f.entity_description, x.entity_description.as_deref())
        && query::match_string_opt(&f.inbound_channel_type, None)
        && query::match_string_opt(&f.inbound_channel_tool_name, None)
}

/// A `BasicStringFilterProperty` over a possibly-absent value: absent fails
/// every value operator.
fn match_basic_string_opt(
    filter: &Option<models::BasicStringFilterProperty>,
    value: Option<&str>,
) -> bool {
    match (filter, value) {
        (None, _) => true,
        (Some(_), Some(v)) => query::match_basic_string(filter, v),
        (Some(models::BasicStringFilterProperty::BasicStringFilter(a)), None) => {
            a.dollar_exists == Some(false)
        }
        (Some(_), None) => false,
    }
}

/// A `batchOperationType` filter against an entry that has none (Nano runs
/// no batch operations through the audit log): only `$exists: false` holds.
fn match_absent_batch_operation_type(
    filter: &Option<models::BatchOperationTypeFilterProperty>,
) -> bool {
    match filter {
        None => true,
        Some(models::BatchOperationTypeFilterProperty::AdvancedBatchOperationTypeFilter(a)) => {
            a.dollar_exists == Some(false)
        }
        Some(_) => false,
    }
}

/// The `UserTaskAuditLogFilter` predicate (a subset of the full filter).
pub fn match_user_task_audit_log_filter(
    r: &readstore::AuditLogRow,
    f: &models::UserTaskAuditLogFilter,
) -> bool {
    query::match_audit_operation_type(&f.operation_type, Some(&r.operation_type))
        && query::match_audit_result(&f.result, Some(&r.result))
        && query::match_date_time_ms(&f.timestamp, Some(r.timestamp_ms as i64))
        && query::match_audit_actor_type(&f.actor_type, Some(&r.actor_type))
        && query::match_string_opt(&f.actor_id, r.actor_id.as_deref())
}

/// The audit-log search sort projection.
pub fn audit_log_sort_val(r: &readstore::AuditLogRow, field: &str) -> query::SortVal {
    let num = |k: Option<u64>| query::opt_num_sort_val(k.map(i128::from));
    let text = |v: &Option<String>| query::opt_str_sort_val(v.as_deref());
    let x = &r.facts;
    match field {
        "auditLogKey" => query::SortVal::Num(i128::from(r.key)),
        "actorId" => text(&r.actor_id),
        "actorType" => query::SortVal::Str(r.actor_type.clone()),
        "category" => query::SortVal::Str(r.category.clone()),
        "decisionDefinitionId" => text(&x.decision_definition_id),
        "decisionDefinitionKey" => num(x.decision_definition_key),
        "decisionEvaluationKey" => num(x.decision_evaluation_key),
        "decisionRequirementsId" => text(&x.decision_requirements_id),
        "decisionRequirementsKey" => num(x.decision_requirements_key),
        "deploymentKey" => num(x.deployment_key),
        "elementInstanceKey" => num(x.element_instance_key),
        "entityKey" => num(r.entity_key),
        "entityType" => query::SortVal::Str(r.entity_type.clone()),
        "jobKey" => num(x.job_key),
        "operationType" => query::SortVal::Str(r.operation_type.clone()),
        "processDefinitionId" => text(&x.process_definition_id),
        "processDefinitionKey" => num(x.process_definition_key),
        "processInstanceKey" => num(x.process_instance_key),
        "resourceKey" => num(x.resource_key),
        "result" => query::SortVal::Str(r.result.clone()),
        "tenantId" => query::SortVal::Str(r.tenant_id.clone()),
        "timestamp" => query::SortVal::Num(i128::from(r.timestamp_ms)),
        "userTaskKey" => num(x.user_task_key),
        "entityDescription" => text(&x.entity_description),
        // Fields Nano never records: every entry sorts as absent.
        "batchOperationKey"
        | "batchOperationType"
        | "inboundChannelToolName"
        | "inboundChannelType" => text(&None),
        _ => query::SortVal::Num(i128::from(r.key)),
    }
}

fn null<T>(v: Option<T>) -> types::Nullable<T> {
    match v {
        Some(v) => types::Nullable::Present(v),
        None => types::Nullable::Null,
    }
}

/// One entry as an `AuditLogResult`.
pub fn audit_log_result(r: &readstore::AuditLogRow) -> models::AuditLogResult {
    let x = &r.facts;
    let key = |k: Option<u64>| k.map(|k| k.to_string());
    models::AuditLogResult {
        audit_log_key: models::AuditLogKey(r.key.to_string()),
        entity_key: r.entity_key.map(|k| k.to_string()).unwrap_or_default(),
        entity_type: r
            .entity_type
            .parse()
            .unwrap_or(models::AuditLogEntityTypeEnum::ProcessInstance),
        operation_type: r
            .operation_type
            .parse()
            .unwrap_or(models::AuditLogOperationTypeEnum::Unknown),
        batch_operation_key: types::Nullable::Null,
        batch_operation_type: types::Nullable::Null,
        timestamp: ms_to_datetime(r.timestamp_ms),
        actor_id: null(r.actor_id.clone()),
        actor_type: null(r.actor_type.parse().ok()),
        agent_element_id: types::Nullable::Null,
        tenant_id: types::Nullable::Present(r.tenant_id.clone()),
        result: if r.result == "FAIL" {
            models::AuditLogResultEnum::Fail
        } else {
            models::AuditLogResultEnum::Success
        },
        category: r
            .category
            .parse()
            .unwrap_or(models::AuditLogCategoryEnum::DeployedResources),
        process_definition_id: null(x.process_definition_id.clone()),
        process_definition_key: null(
            key(x.process_definition_key).map(models::ProcessDefinitionKey),
        ),
        process_instance_key: null(key(x.process_instance_key).map(models::ProcessInstanceKey)),
        root_process_instance_key: types::Nullable::Null,
        element_instance_key: null(key(x.element_instance_key).map(models::ElementInstanceKey)),
        job_key: null(key(x.job_key).map(models::JobKey)),
        user_task_key: null(key(x.user_task_key).map(models::UserTaskKey)),
        decision_requirements_id: null(x.decision_requirements_id.clone()),
        decision_requirements_key: null(
            key(x.decision_requirements_key).map(models::DecisionRequirementsKey),
        ),
        decision_definition_id: null(x.decision_definition_id.clone()),
        decision_definition_key: null(
            key(x.decision_definition_key).map(models::DecisionDefinitionKey),
        ),
        decision_evaluation_key: null(
            key(x.decision_evaluation_key).map(models::DecisionEvaluationKey),
        ),
        deployment_key: null(key(x.deployment_key).map(models::DeploymentKey)),
        form_key: types::Nullable::Null,
        resource_key: null(key(x.resource_key).map(models::ResourceKey)),
        related_entity_key: types::Nullable::Null,
        related_entity_type: types::Nullable::Null,
        entity_description: null(x.entity_description.clone()),
        inbound_channel_type: types::Nullable::Null,
        inbound_channel_tool_name: types::Nullable::Null,
    }
}
