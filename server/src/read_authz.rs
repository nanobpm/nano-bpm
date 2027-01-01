//! Search and get results filtered by the caller's READ permissions
//! (https://github.com/nanobpm/nano-bpm/issues/2704), as Camunda's search
//! client applies its authorized-ids filter.
//!
//! The caller is the request's (the same scope every generated handler
//! receives its claims from), and the decision is the engine's
//! ([`nanobpmn_engine_core::identity::read_scope`]) over the replicated
//! identity state and enforcement policy. With the policy off (the default)
//! every scope is `All` and every read is unchanged.
//!
//! - A search restricts its rows inside the query, before sorting and
//!   paging, so totals and pages count only visible rows.
//! - A get of a row the caller cannot read answers `403 FORBIDDEN` with
//!   Camunda's `Unauthorized to perform operation '<PERMISSION>' on resource
//!   '<TYPE>'` detail (Camunda's `ResourceAccessDeniedException`).

use nanobpmn_engine_core::ProblemKind;
use nanobpmn_engine_core::identity::authz::RequiredAuthorization;
use nanobpmn_engine_core::identity::read_scope::{
    ReadScope, UserTaskReadScope, read_scope, user_task_read_scope,
};
use nanobpmn_engine_core::identity::{AuthorizationResourceType, PermissionType};

use crate::{JobErrorEntry, ServerImpl, instance_collection, models};

/// The read families and the permission each one needs (Camunda's
/// `AuthorizationResourceType` table). One definition per family, shared by
/// its search and its get, so the two cannot drift.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadFamily {
    /// Process instances and what lives in them (variables, incidents,
    /// jobs, element instances): `PROCESS_DEFINITION` `READ_PROCESS_INSTANCE`
    /// on the BPMN process id.
    ProcessInstance,
    /// Process definitions: `PROCESS_DEFINITION` `READ_PROCESS_DEFINITION`.
    ProcessDefinition,
    /// Decision definitions: `DECISION_DEFINITION` `READ_DECISION_DEFINITION`
    /// on the decision id.
    DecisionDefinition,
    /// Decision instances: `DECISION_DEFINITION` `READ_DECISION_INSTANCE` on
    /// the decision id.
    DecisionInstance,
    /// The aggregate job metrics (counts by status, type, worker and time):
    /// `SYSTEM` `READ_JOB_METRIC`. They name no process, so only a wildcard
    /// grant shows them ([`ServerImpl::job_metrics_readable`]).
    JobMetrics,
    /// Audit-log entries: `AUDIT_LOG` `READ` on the entry's category.
    AuditLog,
    /// Batch operations and their items: `BATCH` `READ` on the batch
    /// operation key.
    BatchOperation,
    /// Forms read by key: `RESOURCE` `READ` on the form id.
    Form,
}

impl ReadFamily {
    pub(crate) fn requirement(self) -> (AuthorizationResourceType, PermissionType) {
        use AuthorizationResourceType as T;
        use PermissionType as P;
        match self {
            ReadFamily::ProcessInstance => (T::ProcessDefinition, P::ReadProcessInstance),
            ReadFamily::ProcessDefinition => (T::ProcessDefinition, P::ReadProcessDefinition),
            ReadFamily::DecisionDefinition => (T::DecisionDefinition, P::ReadDecisionDefinition),
            ReadFamily::DecisionInstance => (T::DecisionDefinition, P::ReadDecisionInstance),
            ReadFamily::JobMetrics => (T::System, P::ReadJobMetric),
            ReadFamily::AuditLog => (T::AuditLog, P::Read),
            ReadFamily::BatchOperation => (T::Batch, P::Read),
            ReadFamily::Form => (T::Resource, P::Read),
        }
    }

    /// Camunda's `403` problem for a get of a row of this family the caller
    /// cannot read.
    pub(crate) fn forbidden(self) -> models::ProblemDetail {
        let (rt, perm) = self.requirement();
        forbidden(&RequiredAuthorization::any(rt, perm))
    }
}

/// The `403` problem for a refused read of `required`: Camunda's search
/// client wording (`ResourceAccessDeniedException`), not the command
/// path's `Insufficient permissions ...` rejection.
pub(crate) fn forbidden(required: &RequiredAuthorization) -> models::ProblemDetail {
    crate::rejection(ProblemKind::Forbidden, forbidden_detail(required))
}

/// The detail of a refused read of `required`.
pub(crate) fn forbidden_detail(required: &RequiredAuthorization) -> String {
    format!(
        "Unauthorized to perform operation '{}' on resource '{}'",
        required.permission.as_str(),
        required.resource_type.as_str()
    )
}

/// Camunda's `403` for a user task the caller cannot read (its search
/// client checks `USER_TASK` `READ`).
pub(crate) fn user_task_forbidden() -> models::ProblemDetail {
    forbidden(&RequiredAuthorization::any(
        AuthorizationResourceType::UserTask,
        PermissionType::Read,
    ))
}

fn request_caller() -> Option<nanobpmn_engine_core::CallerClaims> {
    nano_server_raft::caller::current()
}

impl ServerImpl {
    /// The ids of `family` the request's caller may read.
    pub(crate) async fn read_scope(&self, family: ReadFamily) -> ReadScope {
        let caller = request_caller();
        let (rt, perm) = family.requirement();
        // The engine-actor turn is shared, not this route's query: the slow
        // search line counts it as a wait (#4392).
        nanobpmn_read_model::hold::waiting_for(
            "the engine actor (read authorization)",
            self.identity_read(move |s| read_scope(s, &s.enforcement, caller.as_ref(), rt, perm)),
        )
        .await
    }

    /// [`Self::read_scope`] that answers `None` instead of panicking when the
    /// engine actor is gone, for a route that must fail with a structured
    /// unavailable response.
    pub(crate) async fn try_read_scope(&self, family: ReadFamily) -> Option<ReadScope> {
        let caller = request_caller();
        let (rt, perm) = family.requirement();
        nanobpmn_read_model::hold::waiting_for("the engine actor (read authorization)", async {
            self.state_read_handle()
                .await
                .try_with(move |j| {
                    let s = &j.engine().state().identity;
                    read_scope(s, &s.enforcement, caller.as_ref(), rt, perm)
                })
                .await
        })
        .await
    }

    /// The processes whose instances the caller may read (#4136), bounded by
    /// [`Self::statistics_read_timeout`]: a stalled engine actor fails the
    /// statistics request closed instead of hanging it.
    pub(crate) async fn statistics_read_scope(&self) -> Result<ReadScope, (u16, String)> {
        let deadline = self.statistics_read_timeout();
        crate::store_read::within(deadline, self.try_read_scope(ReadFamily::ProcessInstance))
            .await
            .map_err(|_| {
                (
                    503,
                    format!(
                        "the engine did not answer within {deadline:?}; cannot read the \
                         caller's authorizations, retry later"
                    ),
                )
            })?
            .ok_or_else(|| {
                (
                    503,
                    "the engine is unavailable; cannot read the caller's authorizations, \
                     retry later"
                        .to_string(),
                )
            })
    }

    /// Every active process instance on EVERY owner, of the processes the
    /// caller may read (#4136): the facts both process-definition instance
    /// statistics endpoints (#3206) aggregate. Fails closed.
    pub(crate) async fn active_instance_facts(
        &self,
    ) -> Result<Vec<instance_collection::InstanceFact>, (u16, String)> {
        let visible = self.statistics_read_scope().await?;
        let mut facts: Vec<instance_collection::InstanceFact> = self
            .statistics_instance_facts(instance_collection::InstanceFactQuery::ActiveInstances)
            .await?;
        facts.retain(|f| visible.admits(&f.process_definition_id));
        Ok(facts)
    }

    /// Whether the request's caller may read the aggregate job metrics.
    pub(crate) async fn job_metrics_readable(&self) -> bool {
        self.read_scope(ReadFamily::JobMetrics).await.is_all()
    }

    /// The user tasks the request's caller may read.
    pub(crate) async fn user_task_read_scope(&self) -> UserTaskReadScope {
        let caller = request_caller();
        // A shared engine-actor turn, like `read_scope`: a wait (#4392).
        nanobpmn_read_model::hold::waiting_for(
            "the engine actor (read authorization)",
            self.identity_read(move |s| user_task_read_scope(s, &s.enforcement, caller.as_ref())),
        )
        .await
    }

    /// The BPMN process id of instance `instance_key`: from the local read
    /// model, else from the peer that holds it. `Ok(None)` = no such
    /// instance; `Err` = the owning peer could not answer (not a denial).
    /// Only the owner is asked, never a survivor (#4706 review): the reads this
    /// authorizes serve projected rows only the owner has, so passing it from
    /// a replica would turn an outage into an empty `200`.
    async fn instance_process_id(&self, instance_key: u64) -> Result<Option<String>, String> {
        if let Some(i) = self.store.process_instance(instance_key) {
            return Ok(Some(i.process_id));
        }
        let Some(node) = self.read_route(instance_key) else {
            return Ok(None);
        };
        let (status, body) = self
            .forward_get(node, crate::falcon::ReadKind::ProcessInstance, instance_key)
            .await;
        peer_process_id(status, body)
    }

    /// Whether `scope` admits the instance `instance_key`. An instance whose
    /// process cannot be resolved is not readable (fail closed); a peer
    /// lookup failure is `Err`, so callers answer it as a server error.
    pub(crate) async fn instance_readable(
        &self,
        scope: &ReadScope,
        instance_key: u64,
    ) -> Result<bool, String> {
        if scope.is_all() {
            return Ok(true);
        }
        Ok(self
            .instance_process_id(instance_key)
            .await?
            .is_some_and(|p| scope.admits(&p)))
    }
}

/// Why an instance-keyed read is refused.
pub(crate) enum InstanceReadRefusal {
    /// `403`: the caller may not read the instance.
    Forbidden(models::ProblemDetail),
    /// `500`: the instance's process could not be resolved (peer failure);
    /// no data is returned, but it is not reported as a permission denial.
    Unavailable(models::ProblemDetail),
}

/// Classify a peer's answer to a process-instance get: `200` with a
/// process id resolves it, `404` is absence, anything else (or a `200`
/// without a readable id) is a lookup failure.
pub(crate) fn peer_process_id(
    status: u16,
    body: Option<serde_json::Value>,
) -> Result<Option<String>, String> {
    match status {
        200 => body
            .as_ref()
            .and_then(|b| b.get("processDefinitionId"))
            .and_then(|v| v.as_str())
            .map(|p| Some(p.to_string()))
            .ok_or_else(|| "peer returned a process instance without a process id".to_string()),
        404 => Ok(None),
        s => Err(format!(
            "peer lookup of the process instance failed with status {s}"
        )),
    }
}

impl ServerImpl {
    /// `Some(refusal)` when the request's caller may not read process
    /// instance `instance_key` (enforcement on, and its process is not in
    /// the caller's `READ_PROCESS_INSTANCE` scope, or the instance is
    /// unknown: fail closed), or when its process could not be resolved
    /// (peer failure: a server error). `None` = readable. One check shared
    /// by every instance-keyed read (sequence flows, statistics, call
    /// hierarchy), so they cannot drift from the instance get.
    pub(crate) async fn instance_read_denied(
        &self,
        instance_key: u64,
    ) -> Option<InstanceReadRefusal> {
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        match self.instance_readable(&visible, instance_key).await {
            Ok(true) => None,
            Ok(false) => Some(InstanceReadRefusal::Forbidden(
                ReadFamily::ProcessInstance.forbidden(),
            )),
            Err(e) => Some(InstanceReadRefusal::Unavailable(crate::problem(
                "Peer error",
                500,
                e,
            ))),
        }
    }
}

impl JobErrorEntry {
    /// Whether `scope` admits the job's process (#4136). An unresolved
    /// process is visible only to a caller who may read every one.
    pub(crate) fn visible_in(&self, scope: &ReadScope) -> bool {
        scope.is_all()
            || self
                .meta
                .process_id
                .as_deref()
                .is_some_and(|p| scope.admits(p))
    }
}

/// The `$in` list that keeps, of `requested` (every id when `None`), the ids
/// `granted` holds. Empty: the filter matches nothing.
fn granted_in<T: PartialEq>(requested: Option<Vec<T>>, granted: Vec<T>) -> Vec<T> {
    match requested {
        Some(ids) => ids.into_iter().filter(|id| granted.contains(id)).collect(),
        None => granted,
    }
}

/// Narrow a request's string filter (a process id) to the ids `scope`
/// admits. The scope becomes part of the filter, so every path that serves
/// the search (query layer, index walk or in memory) counts and pages only
/// visible rows, and a row without the field is hidden.
pub(crate) fn restrict_string_filter(
    filter: &mut Option<models::StringFilterProperty>,
    scope: &ReadScope,
) {
    let ReadScope::Only(ids) = scope else { return };
    let granted: Vec<String> = ids.iter().cloned().collect();
    let mut advanced = match filter.take() {
        None => models::AdvancedStringFilter::new(),
        Some(models::StringFilterProperty::String(s)) => {
            let mut a = models::AdvancedStringFilter::new();
            a.dollar_eq = Some(s);
            a
        }
        Some(models::StringFilterProperty::AdvancedStringFilter(a)) => a,
    };
    // `$eq` folds into the list, so an equality filter stays one operator
    // (the shape the query layer pushes down).
    let mut allowed = granted_in(advanced.dollar_in.take(), granted);
    if let Some(eq) = advanced.dollar_eq.take() {
        allowed.retain(|id| *id == eq);
    }
    advanced.dollar_in = Some(allowed);
    *filter = Some(models::StringFilterProperty::AdvancedStringFilter(advanced));
}

/// Whether a filter [`restrict_string_filter`] scoped admits no id: the
/// search can answer an empty page without reading a row, so hidden rows
/// never count against a scan budget (#4136).
pub(crate) fn string_filter_admits_nothing(filter: &Option<models::StringFilterProperty>) -> bool {
    matches!(
        filter,
        Some(models::StringFilterProperty::AdvancedStringFilter(a))
            if a.dollar_in.as_ref().is_some_and(|ids| ids.is_empty())
    )
}

/// [`string_filter_admits_nothing`] for the audit-log category.
pub(crate) fn category_filter_admits_nothing(
    filter: &Option<models::CategoryFilterProperty>,
) -> bool {
    matches!(
        filter,
        Some(models::CategoryFilterProperty::AdvancedCategoryFilter(a))
            if a.dollar_in.as_ref().is_some_and(|ids| ids.is_empty())
    )
}

/// [`restrict_string_filter`] for the audit-log category, the resource id of
/// an `AUDIT_LOG` grant. A granted id that names no category admits nothing.
pub(crate) fn restrict_category_filter(
    filter: &mut Option<models::CategoryFilterProperty>,
    scope: &ReadScope,
) {
    let ReadScope::Only(ids) = scope else { return };
    let granted: Vec<models::AuditLogCategoryEnum> =
        ids.iter().filter_map(|id| id.parse().ok()).collect();
    let mut advanced = match filter.take() {
        None => models::AdvancedCategoryFilter::new(),
        Some(models::CategoryFilterProperty::AuditLogCategoryEnum(c)) => {
            let mut a = models::AdvancedCategoryFilter::new();
            a.dollar_eq = Some(c);
            a
        }
        Some(models::CategoryFilterProperty::AdvancedCategoryFilter(a)) => a,
    };
    let mut allowed = granted_in(advanced.dollar_in.take(), granted);
    if let Some(eq) = advanced.dollar_eq.take() {
        allowed.retain(|c| *c == eq);
    }
    advanced.dollar_in = Some(allowed);
    *filter = Some(models::CategoryFilterProperty::AdvancedCategoryFilter(
        advanced,
    ));
}

/// Whether `visible` admits a user task a peer returned.
pub(crate) fn user_task_result_visible(
    visible: &UserTaskReadScope,
    task: &models::UserTaskResult,
) -> bool {
    let assignee = match &task.assignee {
        crate::types::Nullable::Present(a) => Some(a.as_str()),
        crate::types::Nullable::Null => None,
    };
    visible.admits(
        task.user_task_key.0.parse().unwrap_or(0),
        &task.process_definition_id,
        assignee,
        &task.candidate_users,
        &task.candidate_groups,
    )
}

#[cfg(test)]
mod peer_process_id_tests {
    use super::peer_process_id;

    #[test]
    fn peer_failure_is_an_error_not_absence() {
        assert!(peer_process_id(503, None).is_err());
        assert!(peer_process_id(500, None).is_err());
        assert!(peer_process_id(200, None).is_err());
    }

    #[test]
    fn peer_absence_and_hit_resolve() {
        assert_eq!(peer_process_id(404, None), Ok(None));
        assert_eq!(
            peer_process_id(200, Some(serde_json::json!({"processDefinitionId": "p"}))),
            Ok(Some("p".to_string()))
        );
    }
}

/// The internal field an owner attaches to a forwarded row so the gateway
/// authorizes the row's own process id: the id of the same snapshot the
/// value was read from, not a second read the instance may have migrated
/// between. Not part of the public schema (the gateway decodes into the
/// generated model, which drops it).
pub(crate) const PEER_ROW_PROCESS_ID: &str = "nanoRowProcessDefinitionId";

/// Serialize `row` and attach its own process id under
/// [`PEER_ROW_PROCESS_ID`].
pub(crate) fn with_row_process_id<T: serde::Serialize>(
    row: T,
    process_id: &str,
) -> Result<serde_json::Value, serde_json::Error> {
    let mut v = serde_json::to_value(row)?;
    if let Some(o) = v.as_object_mut() {
        o.insert(
            PEER_ROW_PROCESS_ID.to_string(),
            serde_json::Value::String(process_id.to_string()),
        );
    }
    Ok(v)
}

/// Whether `scope` admits a forwarded row by the process id its owner
/// attached. A restricted caller fails closed (`Err`, a server error, not a
/// denial) when the owner omitted it (an older peer); an unrestricted
/// caller needs no id.
pub(crate) fn peer_row_readable(
    scope: &ReadScope,
    body: &serde_json::Value,
) -> Result<bool, String> {
    if scope.is_all() {
        return Ok(true);
    }
    body.get(PEER_ROW_PROCESS_ID)
        .and_then(|v| v.as_str())
        .map(|p| scope.admits(p))
        .ok_or_else(|| "peer returned a row without its process id".to_string())
}

#[cfg(test)]
mod peer_row_tests {
    use std::collections::BTreeSet;

    use super::*;

    fn only(p: &str) -> ReadScope {
        ReadScope::Only(BTreeSet::from([p.to_string()]))
    }

    /// The forwarded row is authorized by the process id the owner read it
    /// with (a source-process variable is refused to a target-only reader,
    /// whatever the instance migrated to since).
    #[test]
    fn forwarded_row_is_authorized_by_its_own_process_id() {
        let body = with_row_process_id(serde_json::json!({"name": "x"}), "A").unwrap();
        assert_eq!(peer_row_readable(&only("B"), &body), Ok(false));
        assert_eq!(peer_row_readable(&only("A"), &body), Ok(true));
        assert_eq!(peer_row_readable(&ReadScope::All, &body), Ok(true));
    }

    /// An older owner that omits the id fails closed for a restricted
    /// caller (a server error, never data), and is unchanged for `All`.
    #[test]
    fn forwarded_row_without_its_process_id_fails_closed() {
        let body = serde_json::json!({"name": "x"});
        assert!(peer_row_readable(&only("A"), &body).is_err());
        assert_eq!(peer_row_readable(&ReadScope::All, &body), Ok(true));
    }
}
