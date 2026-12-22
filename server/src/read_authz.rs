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

use crate::ServerImpl;
use crate::models;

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
        self.identity_read(move |s| read_scope(s, &s.enforcement, caller.as_ref(), rt, perm))
            .await
    }

    /// The user tasks the request's caller may read.
    pub(crate) async fn user_task_read_scope(&self) -> UserTaskReadScope {
        let caller = request_caller();
        self.identity_read(move |s| user_task_read_scope(s, &s.enforcement, caller.as_ref()))
            .await
    }

    /// The BPMN process id of instance `instance_key`: from the local read
    /// model, else from the peer that holds it.
    async fn instance_process_id(&self, instance_key: u64) -> Option<String> {
        if let Some(i) = self.store.process_instance(instance_key) {
            return Some(i.process_id);
        }
        let node = self.read_route(instance_key)?;
        let (status, body) = self
            .forward_get(node, crate::falcon::ReadKind::ProcessInstance, instance_key)
            .await;
        if status != 200 {
            return None;
        }
        body?.get("processDefinitionId")?.as_str().map(String::from)
    }

    /// Whether `scope` admits the instance `instance_key`. An instance whose
    /// process cannot be resolved is not readable (fail closed).
    pub(crate) async fn instance_readable(&self, scope: &ReadScope, instance_key: u64) -> bool {
        if scope.is_all() {
            return true;
        }
        self.instance_process_id(instance_key)
            .await
            .is_some_and(|p| scope.admits(&p))
    }
}

impl ServerImpl {
    /// `Some(403 problem)` when the request's caller may not read process
    /// instance `instance_key` (enforcement on, and its process is not in
    /// the caller's `READ_PROCESS_INSTANCE` scope, or cannot be resolved:
    /// fail closed). `None` = readable. One check shared by every
    /// instance-keyed read (sequence flows, statistics, call hierarchy), so
    /// they cannot drift from the instance get.
    pub(crate) async fn instance_read_denied(
        &self,
        instance_key: u64,
    ) -> Option<models::ProblemDetail> {
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        if self.instance_readable(&visible, instance_key).await {
            None
        } else {
            Some(ReadFamily::ProcessInstance.forbidden())
        }
    }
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
