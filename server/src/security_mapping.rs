//! What each REST route and Falcon frame does, in the authorization vocabulary
//! of `nano_server_net::security::authz` (epic #2533): `(Action, Resource)`.
//!
//! The REST mapping classifies a request by its first path segment under
//! `/v2` (the resource collection) and its method plus well-known action
//! suffixes. The Falcon mapping is an exhaustive match over [`ClientFrame`], so
//! a new frame does not compile until it is mapped. The test
//! `every_registered_rest_route_is_mapped` enumerates every route registered by
//! the generated `/v2` router and by `main.rs` and proves each maps.

use axum::http::Method;
use nano_falcon_protocol::{ClientFrame, ReadKind};
use nano_server_net::security::authz::{Action, Resource, ResourceType};

/// Maps a `/v2` collection segment to its resource type.
fn collection(segment: &str) -> Option<ResourceType> {
    use ResourceType as R;
    Some(match segment {
        "process-definitions" | "forms" => R::ProcessDefinition,
        "process-instances" | "conditionals" => R::ProcessInstance,
        "jobs" => R::Job,
        "user-tasks" => R::UserTask,
        "decision-definitions" | "decision-instances" | "decision-requirements" | "expression" => {
            R::Decision
        }
        "messages" | "message-subscriptions" | "correlated-message-subscriptions" => R::Message,
        "signals" => R::Signal,
        "deployments" => R::Deployment,
        "resources" => R::Resource,
        "incidents" => R::Incident,
        "variables" => R::Variable,
        "element-instances" => R::ElementInstance,
        "tenants" => R::Tenant,
        "users" | "authentication" => R::User,
        "groups" => R::Group,
        "roles" | "mapping-rules" => R::Role,
        "authorizations" => R::Authorization,
        "documents" => R::Document,
        "cluster-variables" => R::ClusterVariable,
        "agent-definitions" | "agent-instances" => R::Agent,
        "batch-operations" | "batch-operation-items" => R::BatchOperation,
        "audit-logs" => R::AuditLog,
        "clock"
        | "license"
        | "topology"
        | "status"
        | "system"
        | "setup"
        | "mode"
        | "backups"
        | "restore"
        | "exporting"
        | "cluster"
        | "secrets"
        | "global-task-listeners" => R::System,
        _ => return None,
    })
}

/// Every query route the API registers (POST `search` / `lookup` /
/// `statistics` / `list` endpoints, plus the GET statistics ones), as spec path
/// templates under `/v2` with each `{param}` written as `{}`. A request is a
/// query only when its path matches one of these exactly, never because its
/// last segment merely *equals* `search` / `lookup` / `statistics`: a
/// user-chosen id may be any of those
/// (`POST /v2/cluster-variables/tenants/search` creates a variable).
/// Kept in sync with `spec/` by the `query_routes_match_spec` test.
const QUERY_ROUTES: &[&str] = &[
    "/agent-definitions/search",
    "/agent-instances/search",
    "/agent-instances/{}/history/search",
    "/audit-logs/search",
    "/authentication/me/authorizations/search",
    "/authorizations/search",
    "/batch-operation-items/search",
    "/batch-operations/search",
    "/cluster-variables/search",
    "/correlated-message-subscriptions/search",
    "/decision-definitions/search",
    "/decision-instances/search",
    "/decision-requirements/search",
    "/element-instances/search",
    "/element-instances/wait-states/search",
    "/element-instances/{}/incidents/search",
    "/global-task-listeners/search",
    "/groups/search",
    "/groups/{}/clients/search",
    "/groups/{}/mapping-rules/search",
    "/groups/{}/roles/search",
    "/groups/{}/users/search",
    "/incidents/search",
    "/incidents/statistics/process-instances-by-definition",
    "/incidents/statistics/process-instances-by-error",
    "/jobs/search",
    "/jobs/statistics/by-types",
    "/jobs/statistics/by-workers",
    "/jobs/statistics/errors",
    "/jobs/statistics/global",
    "/jobs/statistics/time-series",
    "/mapping-rules/search",
    "/message-subscriptions/search",
    "/process-definitions/search",
    "/process-definitions/statistics/message-subscriptions",
    "/process-definitions/statistics/process-instances",
    "/process-definitions/statistics/process-instances-by-version",
    "/process-definitions/{}/statistics/element-instances",
    "/process-definitions/{}/variable-names/search",
    "/process-instances/search",
    "/process-instances/{}/incidents/search",
    "/process-instances/{}/statistics/element-instances",
    "/process-instances/{}/statistics/wait-states",
    "/resources/search",
    "/roles/search",
    "/secrets/list",
    "/roles/{}/clients/search",
    "/roles/{}/groups/search",
    "/roles/{}/mapping-rules/search",
    "/roles/{}/users/search",
    "/tenants/search",
    "/tenants/{}/clients/search",
    "/tenants/{}/groups/search",
    "/tenants/{}/mapping-rules/search",
    "/tenants/{}/roles/search",
    "/tenants/{}/users/search",
    "/user-tasks/search",
    "/user-tasks/{}/audit-logs/search",
    "/user-tasks/{}/effective-variables/search",
    "/user-tasks/{}/lookup",
    "/user-tasks/{}/variables/search",
    "/users/search",
    "/variables/search",
];

/// Engine-checked commands deliberately NOT delegated: their adapters lose
/// the engine's forbidden status (see [`ENGINE_CHECKED_REST`]). Pinned by a
/// test so one is not re-added without fixing its adapter.
#[cfg(test)]
const NOT_DELEGATED_REST: &[(&str, &str)] = &[
    ("POST", "/deployments"),
    ("POST", "/resources/{}/deletion"),
    ("POST", "/jobs/{}/completion"),
    ("POST", "/jobs/{}/failure"),
    ("POST", "/jobs/{}/error"),
    ("PATCH", "/jobs/{}"),
    ("POST", "/user-tasks/{}/completion"),
    ("POST", "/user-tasks/{}/assignment"),
    ("DELETE", "/user-tasks/{}/assignee"),
    ("PATCH", "/user-tasks/{}"),
    ("POST", "/decision-instances/{}/deletion"),
];

/// Whether `path` (under `/v2`) is exactly one of the [`QUERY_ROUTES`]; a
/// `{}` template segment matches any non-empty segment.
fn is_query_route(path: &str) -> bool {
    // Allocation-free: this runs on every POST, so zip the segment iterators
    // instead of collecting them.
    let path = path.trim_start_matches("/v2/");
    QUERY_ROUTES.iter().any(|tpl| {
        let mut t = tpl.trim_start_matches('/').split('/');
        let mut s = path.split('/');
        loop {
            match (t.next(), s.next()) {
                (None, None) => return true,
                (Some(t), Some(s)) if (t == "{}" && !s.is_empty()) || t == s => {}
                _ => return false,
            }
        }
    })
}

/// The action of a `/v2` request on resource type `kind`.
fn rest_action(method: &Method, kind: ResourceType, path: &str) -> Action {
    let last = path.rsplit('/').next().unwrap_or_default();
    // The HTTP method decides first: a trailing segment may be a user-chosen
    // identifier (`DELETE /v2/users/statistics` deletes the user `statistics`),
    // so action suffixes are only consulted for POST/PUT/PATCH.
    if *method == Method::GET || *method == Method::HEAD {
        return Action::Read;
    }
    // POST query routes are reads, matched against the exact route shapes
    // in [`QUERY_ROUTES`] (see there for why not by suffix).
    if *method == Method::POST && is_query_route(path) {
        return Action::Read;
    }
    // Every mutation of the node itself (clock pin/reset, backups, license,
    // cluster mode, ...) is one operator action, whatever its HTTP verb, so
    // PUT /v2/clock and POST /v2/clock/reset need the same permission.
    if kind == ResourceType::System {
        return Action::Admin;
    }
    if *method == Method::DELETE {
        return match (kind, last) {
            // Unassigning a user task is the same work action as assigning
            // it (and as the Falcon `ForwardUserTask` frame).
            (ResourceType::UserTask, "assignee") => Action::Work,
            _ => match kind {
                ResourceType::ProcessInstance => Action::DeleteProcessInstance,
                _ => Action::Delete,
            },
        };
    }
    match (kind, last) {
        (ResourceType::ProcessInstance, "process-instances") if *method == Method::POST => {
            Action::CreateProcessInstance
        }
        (ResourceType::ProcessInstance, "cancellation") => Action::CancelProcessInstance,
        (ResourceType::ProcessInstance, "deletion") => Action::DeleteProcessInstance,
        (ResourceType::ProcessInstance, _) => Action::UpdateProcessInstance,
        (ResourceType::Job, "activation" | "completion" | "failure" | "error") => Action::Work,
        (ResourceType::UserTask, "completion" | "assignment" | "claim") => Action::Work,
        (ResourceType::Message, "publication" | "correlation") => Action::Correlate,
        (ResourceType::Signal, _) => Action::Correlate,
        (ResourceType::Decision, "evaluation" | "evaluate") => Action::Evaluate,
        (ResourceType::Incident, "resolution") => Action::Update,
        // `POST /v2/resources/{key}/deletion` deletes, like Falcon `DeleteResource`.
        (ResourceType::Resource, "deletion") => Action::Delete,
        // Deleting one decision instance or a batch of them deletes history,
        // like the Falcon `DeleteDecisionInstance` frame: never DECISION/CREATE
        // (review of https://github.com/nanobpm/nano-bpm/pull/3264).
        (ResourceType::Decision, "deletion") => Action::Delete,
        (ResourceType::Job, "batch-update") => Action::Update,
        // Suspending/resuming modifies existing definitions: same action as
        // the Falcon `SetProcessDefinitionSuspension` frame.
        (ResourceType::ProcessDefinition, "suspension" | "resumption") => Action::Update,
        // Cancelling/suspending/resuming acts on an existing batch operation.
        (ResourceType::BatchOperation, "cancellation" | "suspension" | "resumption") => {
            Action::Update
        }
        _ if *method == Method::POST => Action::Create,
        _ => Action::Update,
    }
}

/// Console GET routes that are not reads: each executes project code or
/// writes files, so it needs `CONSOLE/ADMIN`, never `CONSOLE/READ`.
/// - `pty`: a WebSocket upgrade that spawns a shell as the gateway user.
/// - `derived-models`: runs the project's workflow modules to derive models.
/// - `export`: regenerates artifacts through a project-resolved executable.
/// - `data/sources`, `data/{source}/schema`, `data/{source}/migrations`,
///   `triggers/inbox`: each runs `projects::run_data_op`, which can execute
///   the project-local `urban` binary.
/// - `config/ide`: runs each installed language pack's manifest-selected
///   toolchain binary (`--version`), i.e. pack code as the gateway user.
const ADMIN_CONSOLE_GETS: &[&str] = &[
    "console/api/config/ide",
    "console/api/projects/{}/pty",
    "console/api/projects/{}/derived-models",
    "console/api/projects/{}/export",
    "console/api/projects/{}/data/sources",
    "console/api/projects/{}/data/{}/schema",
    "console/api/projects/{}/data/{}/migrations",
    "console/api/projects/{}/triggers/inbox",
];

/// Console subtrees where every method, GET included, needs `CONSOLE/ADMIN`.
/// The app-view proxy forwards any request (and WebSocket upgrades, a
/// bidirectional bridge) to a user app, so a GET there can have arbitrary
/// side effects and is never a mere console read. The gateway proxy is the
/// same class: a server-side HTTP client that forwards any method to another
/// gateway (whose own app-view or side-effecting GETs it can reach), so a GET
/// through it must not be granted on `CONSOLE/READ` either.
const ADMIN_CONSOLE_PREFIXES: &[&str] = &["console/app-view", "console/api/gateway-proxy"];

fn is_admin_console_get(path: &str) -> bool {
    let trimmed = path.trim_start_matches('/');
    if ADMIN_CONSOLE_PREFIXES
        .iter()
        .any(|p| trimmed == *p || trimmed.starts_with(&format!("{p}/")))
    {
        return true;
    }
    ADMIN_CONSOLE_GETS.iter().any(|tpl| {
        let mut t = tpl.split('/');
        let mut s = path.trim_start_matches('/').split('/');
        loop {
            match (t.next(), s.next()) {
                (None, None) => return true,
                (Some(t), Some(s)) if (t == "{}" && !s.is_empty()) || t == s => {}
                _ => return false,
            }
        }
    })
}

/// The routes the spec declares with `x-required-permissions: []`: any
/// authenticated caller may use them, whatever its grants (Camunda lets
/// every caller read who it is and its own authorizations). Kept in sync
/// with `spec/` by the `grant_free_routes_match_spec` test.
const GRANT_FREE_ROUTES: &[(&str, &str)] = &[
    ("GET", "/authentication/me"),
    ("POST", "/authentication/me/authorizations/search"),
    ("GET", "/license"),
    ("GET", "/system/configuration"),
];

/// Whether `method path` needs no grant beyond authentication (see
/// [`GRANT_FREE_ROUTES`]).
pub fn grant_free(method: &Method, path: &str) -> bool {
    let Some(rest) = path.trim_end_matches('/').strip_prefix("/v2") else {
        return false;
    };
    GRANT_FREE_ROUTES
        .iter()
        .any(|(m, p)| *p == rest && method.as_str() == *m)
}

/// Maps one REST request. `None` = a path this gateway does not register.
pub fn rest(method: &Method, path: &str) -> Option<(Action, Resource)> {
    let path = path.trim_end_matches('/');
    // The default physical tenant's alias (`/physical-tenants/default/v2/...`)
    // is the same resource as its unprefixed `/v2` twin; any other tenant is
    // unmapped (a 404, guarded by the fallback).
    let path = match path.strip_prefix("/physical-tenants/default") {
        Some(aliased) if aliased.starts_with("/v2/") => aliased,
        _ => path,
    };
    if let Some(rest) = path.strip_prefix("/v2/") {
        let segment = rest.split('/').next().unwrap_or_default();
        let kind = collection(segment)?;
        let action = rest_action(method, kind, path);
        // Mutating an element instance (ad-hoc activation, local variables)
        // changes its process instance: the same `(Action, Resource)` as the
        // Falcon `ForwardAdHocActivation` / `SetVariables` frames.
        if kind == ResourceType::ElementInstance && action != Action::Read {
            return Some((
                Action::UpdateProcessInstance,
                Resource::of(ResourceType::ProcessInstance),
            ));
        }
        return Some((action, Resource::of(kind)));
    }
    let first = path
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or_default();
    match first {
        "health" | "metrics" => Some((Action::Read, Resource::of(ResourceType::System))),
        // The client Falcon upgrade: each frame is then mapped by [`falcon`].
        "falcon" => Some((Action::Read, Resource::of(ResourceType::System))),
        "cluster" => Some((Action::ClusterPeer, Resource::of(ResourceType::System))),
        "console" | "" => {
            let action = if is_admin_console_get(path) {
                Action::Admin
            } else if *method == Method::GET || *method == Method::HEAD {
                Action::Read
            } else {
                Action::Admin
            };
            Some((action, Resource::of(ResourceType::Console)))
        }
        "debug" => {
            // `/debug/instances/{keys}` lists any instance and its jobs, so a
            // worker's `SYSTEM:READ` is not enough for it.
            let names_instances = path.trim_start_matches('/').starts_with("debug/instances/");
            let read = *method == Method::GET || *method == Method::HEAD;
            let action = if read && !names_instances {
                Action::Read
            } else {
                Action::Admin
            };
            Some((action, Resource::of(ResourceType::System)))
        }
        "mcp" => Some((Action::Admin, Resource::of(ResourceType::System))),
        _ => None,
    }
}

/// The REST commands the engine authorizes itself once its enforcement policy
/// is in force (#3519, `engine-core/src/engine/command_authz.rs`), as
/// `(method, spec path template under /v2 with each {param} written as {})`.
/// Every one submits a single client command carrying the caller's claims,
/// which the engine checks before planning it. Only these may skip the
/// gateway's file-grant check (see
/// [`crate::engine_enforcement::engine_decides_command`]); every other
/// command keeps it, notably those the engine does not check with the
/// caller: job activation, signal broadcast, batch (filter-based) operations,
/// process-definition suspension by filter, business-id assignment, the
/// per-instance incident resolution, ad-hoc activation, documents, agents,
/// cluster variables and identity administration.
///
/// A command is listed only when its local AND forwarded adapters carry the
/// engine's `AuthorizationRejected` through as the shared `FORBIDDEN`
/// problem, so a caller denied by both grant sets still gets 403 (#3519
/// review). Deployment, resource deletion, job and user-task mutations and
/// decision-instance deletion collapse it into 400/500 today, so they keep
/// the gateway check ([`NOT_DELEGATED_REST`]) until their adapters do.
const ENGINE_CHECKED_REST: &[(&str, &str)] = &[
    ("POST", "/process-instances"),
    ("POST", "/process-instances/{}/cancellation"),
    ("POST", "/process-instances/{}/deletion"),
    ("POST", "/process-instances/{}/migration"),
    ("POST", "/process-instances/{}/modification"),
    ("POST", "/process-instances/{}/suspension"),
    ("POST", "/process-instances/{}/resumption"),
    ("PUT", "/element-instances/{}/variables"),
    ("POST", "/incidents/{}/resolution"),
    ("POST", "/messages/publication"),
    ("POST", "/messages/correlation"),
    ("POST", "/decision-definitions/evaluation"),
    ("POST", "/conditionals/evaluation"),
];

/// Whether `path` (under `/v2`, `{param}`s as `{}`) matches `template`.
fn matches_template(template: &str, path: &str) -> bool {
    let mut t = template.split('/');
    let mut p = path.split('/');
    loop {
        match (t.next(), p.next()) {
            (None, None) => return true,
            (Some("{}"), Some(seg)) if !seg.is_empty() => {}
            (Some(a), Some(b)) if a == b => {}
            _ => return false,
        }
    }
}

/// Whether `method path` is a command the engine authorizes (see
/// [`ENGINE_CHECKED_REST`]).
pub fn rest_engine_checked(method: &Method, path: &str) -> bool {
    let path = path.trim_end_matches('/');
    let path = path
        .strip_prefix("/physical-tenants/default")
        .unwrap_or(path);
    let Some(rest) = path.strip_prefix("/v2") else {
        return false;
    };
    ENGINE_CHECKED_REST
        .iter()
        .any(|(m, t)| method.as_str() == *m && matches_template(t, rest))
}

/// Whether a Falcon frame is a command the engine authorizes (#3519), the
/// frame twin of [`rest_engine_checked`]. Exhaustive: a new frame must be
/// classified, and the default for anything not checked by the engine with
/// the caller is `false` (the gateway keeps its check).
pub fn falcon_engine_checked(frame: &ClientFrame) -> bool {
    use ClientFrame as F;
    match frame {
        F::CreateInstance { .. }
        | F::ForwardCreate { .. }
        | F::PublishMessage { .. }
        | F::CancelInstance { .. }
        | F::DeleteInstanceHistory { .. }
        | F::SuspendInstance { .. }
        | F::ResumeInstance { .. }
        | F::MigrateInstance { .. }
        | F::ModifyInstance { .. }
        | F::SetVariables { .. }
        | F::SetProcessDefinitionSuspension { .. }
        | F::ResolveIncident { .. } => true,
        // Engine-checked, but their result mapping (`map_job_events`, the
        // deployment, deletion and user-task adapters) loses the engine's
        // forbidden status, so the gateway keeps the check (#3519 review,
        // the frame twin of `NOT_DELEGATED_REST`).
        F::CompleteJob { .. }
        | F::FailJob { .. }
        | F::ThrowError { .. }
        | F::UpdateJobRetries { .. }
        | F::UpdateJobTimeout { .. }
        | F::UpdateJob { .. }
        | F::Deploy { .. }
        | F::DeleteDecisionInstance { .. }
        | F::DeleteResource { .. }
        | F::ForwardUserTask { .. } => false,
        // Only the two commands this frame forwards, both engine-checked.
        F::ForwardInstanceLessCreate { command, .. } => matches!(
            command,
            nanobpmn_engine_core::Command::EvaluateDecision { .. }
                | nanobpmn_engine_core::Command::EvaluateConditionalStartEvents { .. }
        ),
        // Not checked by the engine with the caller: job activation and
        // credits, signals, agents, ad-hoc activation.
        F::Subscribe { .. }
        | F::JobCredits { .. }
        | F::ActivateJobs { .. }
        | F::BroadcastSignal { .. }
        | F::ForwardAgentInstance { .. }
        | F::ForwardAdHocActivation { .. } => false,
        // Reads are never skipped.
        F::AwaitInstance { .. }
        | F::ListDefinitionInstances { .. }
        | F::ListDecisionRequirementsEvaluations { .. }
        | F::ListDecisionEvaluations { .. }
        | F::CollectInstanceFacts { .. }
        | F::GetByKey { .. }
        | F::Heartbeat
        | F::QueryUsageMetrics { .. } => false,
        // Intra-cluster control/data plane: never a client command.
        F::ReleaseJobActivation { .. }
        | F::InstallDeployment { .. }
        | F::InstallDeploymentIntoPartition { .. }
        | F::InstallDeploymentSlice { .. }
        | F::RouteSubscription { .. }
        | F::AwaitPendingOpens { .. }
        | F::ConfirmLeaderQuorum { .. }
        | F::RaftReadIndex { .. }
        | F::ReadModelPeer { .. }
        | F::ReplicaLineage { .. }
        | F::ReplicaStatus { .. }
        | F::LayoutGroup { .. }
        | F::Raft { .. }
        | F::LeaseDigest { .. }
        | F::RetirementDigest { .. }
        | F::RetirementWatermark { .. }
        | F::Promote { .. }
        | F::PromoteSync { .. }
        | F::SetSlaMode { .. }
        | F::PressureReport { .. }
        | F::EndCompletionWaits
        | F::SolicitPromotions { .. }
        | F::RequestHandoff { .. }
        | F::HandoffAck { .. }
        | F::HandoffReserved { .. }
        | F::HandoffComplete { .. }
        | F::HandoffFailed { .. }
        | F::ApplyClusterVariable { .. }
        | F::ExportingPhase { .. }
        | F::ExportingReplicaPhase { .. }
        | F::PromotionLineages { .. }
        | F::ApplyIdentityCommand { .. }
        | F::ApplyResourceDeletion { .. }
        | F::HistoryExchange { .. }
        | F::ApplyResourceDeletionFence { .. } => false,
    }
}

/// The resource a by-key read targets. Exhaustive: a new [`ReadKind`] must
/// be mapped here (it selects the entity `read_by_key_local` returns).
fn read_kind_resource(kind: ReadKind) -> ResourceType {
    use ResourceType as R;
    match kind {
        ReadKind::ProcessInstance
        | ReadKind::ProcessInstanceHistory
        | ReadKind::ProcessInstanceElementStatistics => R::ProcessInstance,
        ReadKind::Incident => R::Incident,
        ReadKind::UserTask => R::UserTask,
        ReadKind::Variable => R::Variable,
        ReadKind::ElementInstance => R::ElementInstance,
    }
}

/// Maps one Falcon frame. Exhaustive: a new frame must be mapped here.
pub fn falcon(frame: &ClientFrame) -> (Action, Resource) {
    use ClientFrame as F;
    use ResourceType as R;
    let (action, kind) = match frame {
        F::Subscribe { .. } | F::JobCredits { .. } | F::ActivateJobs { .. } => {
            (Action::Work, R::Job)
        }
        F::CompleteJob { .. } | F::FailJob { .. } | F::ThrowError { .. } => (Action::Work, R::Job),
        F::UpdateJobRetries { .. }
        | F::UpdateJobTimeout { .. }
        | F::UpdateJob { .. }
        | F::ReleaseJobActivation { .. } => (Action::Update, R::Job),
        F::CreateInstance { .. } | F::ForwardCreate { .. } => {
            (Action::CreateProcessInstance, R::ProcessInstance)
        }
        F::AwaitInstance { .. } | F::ListDefinitionInstances { .. } => {
            (Action::Read, R::ProcessInstance)
        }
        F::ListDecisionRequirementsEvaluations { .. } | F::ListDecisionEvaluations { .. } => {
            (Action::Read, R::Decision)
        }
        F::CollectInstanceFacts { .. } => (Action::Read, R::ProcessInstance),
        F::GetByKey { kind, .. } => (Action::Read, read_kind_resource(*kind)),
        F::Heartbeat | F::QueryUsageMetrics { .. } => (Action::Read, R::System),
        F::Deploy { .. } => (Action::Create, R::Deployment),
        F::PublishMessage { .. } => (Action::Correlate, R::Message),
        F::BroadcastSignal { .. } => (Action::Correlate, R::Signal),
        F::CancelInstance { .. } => (Action::CancelProcessInstance, R::ProcessInstance),
        F::DeleteInstanceHistory { .. } => (Action::DeleteProcessInstance, R::ProcessInstance),
        F::DeleteDecisionInstance { .. } => (Action::Delete, R::Decision),
        // #3680: authorized as the REST operation the gateway forwarded —
        // DECISION/EVALUATE for a decision evaluation, PROCESS_INSTANCE/CREATE
        // for a conditional start evaluation (it starts instances).
        F::ForwardInstanceLessCreate {
            command: nanobpmn_engine_core::Command::EvaluateDecision { .. },
            ..
        } => (Action::Evaluate, R::Decision),
        F::ForwardInstanceLessCreate { .. } => (Action::CreateProcessInstance, R::ProcessInstance),
        F::SuspendInstance { .. }
        | F::ResumeInstance { .. }
        | F::MigrateInstance { .. }
        | F::ModifyInstance { .. }
        | F::SetVariables { .. } => (Action::UpdateProcessInstance, R::ProcessInstance),
        F::SetProcessDefinitionSuspension { .. } => (Action::Update, R::ProcessDefinition),
        F::DeleteResource { .. } => (Action::Delete, R::Resource),
        F::ResolveIncident { .. } => (Action::Update, R::Incident),
        F::ForwardUserTask { .. } => (Action::Work, R::UserTask),
        F::ForwardAgentInstance { .. } => (Action::Update, R::Agent),
        F::ForwardAdHocActivation { .. } => (Action::UpdateProcessInstance, R::ProcessInstance),
        // Intra-cluster control/data plane (only on the `/cluster` channel).
        F::InstallDeployment { .. }
        | F::InstallDeploymentIntoPartition { .. }
        | F::InstallDeploymentSlice { .. }
        | F::RouteSubscription { .. }
        | F::AwaitPendingOpens { .. }
        | F::ConfirmLeaderQuorum { .. }
        | F::RaftReadIndex { .. }
        | F::ReadModelPeer { .. }
        | F::ReplicaLineage { .. }
        | F::ReplicaStatus { .. }
        | F::LayoutGroup { .. }
        | F::Raft { .. }
        | F::LeaseDigest { .. }
        | F::RetirementDigest { .. }
        | F::RetirementWatermark { .. }
        | F::Promote { .. }
        | F::PromoteSync { .. }
        | F::SetSlaMode { .. }
        | F::PressureReport { .. }
        | F::EndCompletionWaits
        | F::SolicitPromotions { .. }
        | F::RequestHandoff { .. }
        | F::HandoffAck { .. }
        | F::HandoffReserved { .. }
        | F::HandoffComplete { .. }
        | F::HandoffFailed { .. }
        | F::ApplyClusterVariable { .. }
        | F::ExportingPhase { .. }
        | F::ExportingReplicaPhase { .. }
        | F::PromotionLineages { .. }
        | F::ApplyIdentityCommand { .. }
        | F::ApplyResourceDeletion { .. }
        | F::HistoryExchange { .. }
        | F::ApplyResourceDeletionFence { .. } => (Action::ClusterPeer, R::System),
    };
    (action, Resource::of(kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The quoted route paths registered in `source` (`.route("<path>"`, the
    /// path possibly on the next line).
    fn registered_paths(source: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut rest = source;
        while let Some(i) = rest.find(".route(") {
            rest = &rest[i + ".route(".len()..];
            let trimmed = rest.trim_start();
            if let Some(q) = trimmed.strip_prefix('"')
                && let Some(end) = q.find('"')
            {
                out.push(q[..end].to_string());
            }
        }
        out
    }

    #[test]
    fn every_registered_rest_route_is_mapped() {
        let mut paths = registered_paths(
            // Embedded at compile time: CI runs tests from a nextest archive
            // on a runner without the gitignored `generated/` sources.
            include_str!("../../generated/src/server/mod.rs"),
        );
        let generated = paths.len();
        assert!(
            generated > 100,
            "expected the generated /v2 router, found {generated} routes"
        );
        paths.extend(registered_paths(include_str!("main.rs")));
        paths.extend(registered_paths(include_str!("falcon.rs")));
        let mut unmapped = Vec::new();
        for p in &paths {
            // Path parameters (`{key}` / `:key`) are mapped like any segment.
            for m in [
                Method::GET,
                Method::POST,
                Method::PUT,
                Method::PATCH,
                Method::DELETE,
            ] {
                if rest(&m, p).is_none() {
                    unmapped.push(format!("{m} {p}"));
                }
            }
        }
        assert!(unmapped.is_empty(), "unmapped REST routes: {unmapped:#?}");
    }

    /// #3519: every engine-checked command template is a route the generated
    /// router registers (no stale entry), is a non-read, and matches its own
    /// concrete path but not a sibling (a query under the same collection).
    #[test]
    fn engine_checked_rest_routes_are_registered_commands() {
        let generated: Vec<String> =
            registered_paths(include_str!("../../generated/src/server/mod.rs"))
                .into_iter()
                .map(|p| {
                    let mut out = String::new();
                    let mut depth = 0;
                    for c in p.trim_start_matches("/v2").chars() {
                        match c {
                            '{' => {
                                depth += 1;
                                out.push_str("{}");
                            }
                            '}' => depth -= 1,
                            _ if depth == 0 => out.push(c),
                            _ => {}
                        }
                    }
                    out
                })
                .collect();
        for (m, t) in ENGINE_CHECKED_REST {
            assert!(generated.iter().any(|g| g == t), "{m} {t} is not a route");
            let path = format!("/v2{}", t.replace("{}", "1"));
            let method = Method::from_bytes(m.as_bytes()).unwrap();
            assert!(rest_engine_checked(&method, &path), "{m} {path}");
            let (action, _) = rest(&method, &path).unwrap();
            assert_ne!(action, Action::Read, "{m} {path}");
            assert!(!rest_engine_checked(&Method::GET, &path), "GET {path}");
        }
        // Engine-checked commands whose adapters lose the forbidden status
        // stay with the gateway, and are still registered commands.
        for (m, t) in NOT_DELEGATED_REST {
            assert!(generated.iter().any(|g| g == t), "{m} {t} is not a route");
            let path = format!("/v2{}", t.replace("{}", "1"));
            let method = Method::from_bytes(m.as_bytes()).unwrap();
            assert!(!rest_engine_checked(&method, &path), "{m} {path}");
            assert!(!ENGINE_CHECKED_REST.contains(&(m, t)), "{m} {t}");
        }
        assert!(!rest_engine_checked(
            &Method::POST,
            "/v2/process-instances/search"
        ));
        assert!(!rest_engine_checked(
            &Method::POST,
            "/v2/process-instances/cancellation"
        ));
        assert!(rest_engine_checked(
            &Method::POST,
            "/physical-tenants/default/v2/messages/publication"
        ));
    }

    #[test]
    fn default_tenant_alias_maps_like_its_v2_twin() {
        for p in ["/status", "/license", "/process-instances/search"] {
            for m in [Method::GET, Method::POST] {
                assert_eq!(
                    rest(&m, &format!("/physical-tenants/default/v2{p}")),
                    rest(&m, &format!("/v2{p}")),
                );
            }
        }
    }

    #[test]
    fn app_view_proxy_needs_console_admin_not_read() {
        for m in [Method::GET, Method::HEAD, Method::POST] {
            for p in [
                "/console/app-view",
                "/console/app-view/Workforce/",
                "/console/app-view/Workforce/app/api/x",
                "/console/app-view/Workforce/ws",
                "/console/api/gateway-proxy",
                "/console/api/gateway-proxy/v2/topology",
                "/console/api/gateway-proxy/console/app-view/W/app/api/x/",
            ] {
                assert_eq!(
                    rest(&m, p),
                    Some((Action::Admin, Resource::of(ResourceType::Console))),
                    "{m} {p}"
                );
            }
        }
        // A sibling whose name merely starts with the prefix stays a read.
        for p in ["/console/app-viewer", "/console/api/gateway-proxyx"] {
            assert_eq!(
                rest(&Method::GET, p),
                Some((Action::Read, Resource::of(ResourceType::Console))),
                "{p}"
            );
        }
    }

    #[test]
    fn code_executing_project_gets_need_console_admin_not_read() {
        for path in [
            "/console/api/projects/demo/derived-models",
            "/console/api/projects/demo/derived-models/",
            "/console/api/projects/demo/export",
            "/console/api/projects/demo/export/",
            "/console/api/projects/demo/data/sources",
            "/console/api/projects/demo/data/sources/",
            "/console/api/projects/demo/data/app/schema",
            "/console/api/projects/demo/data/app/migrations/",
            "/console/api/projects/demo/triggers/inbox",
            "/console/api/config/ide",
            "/console/api/config/ide/",
        ] {
            for m in [Method::GET, Method::HEAD] {
                assert_eq!(
                    rest(&m, path),
                    Some((Action::Admin, Resource::of(ResourceType::Console))),
                    "{m} {path}"
                );
            }
        }
        // Read-only siblings stay reads.
        assert_eq!(
            rest(&Method::GET, "/console/api/projects/demo/logs"),
            Some((Action::Read, Resource::of(ResourceType::Console)))
        );
        assert_eq!(
            rest(&Method::GET, "/console/api/config/server"),
            Some((Action::Read, Resource::of(ResourceType::Console)))
        );
    }

    #[test]
    fn pty_upgrade_needs_console_admin_not_read() {
        for m in [Method::GET, Method::HEAD] {
            for p in [
                "/console/api/projects/demo/pty",
                "/console/api/projects/demo/pty/",
            ] {
                assert_eq!(
                    rest(&m, p),
                    Some((Action::Admin, Resource::of(ResourceType::Console))),
                    "{m} {p}"
                );
            }
        }
        // Neighbouring reads stay reads.
        assert_eq!(
            rest(&Method::GET, "/console/api/projects/demo/logs"),
            Some((Action::Read, Resource::of(ResourceType::Console)))
        );
        assert_eq!(
            rest(&Method::GET, "/console/api/config/server"),
            Some((Action::Read, Resource::of(ResourceType::Console)))
        );
        assert_eq!(
            rest(&Method::GET, "/console/api/projects//pty"),
            Some((Action::Read, Resource::of(ResourceType::Console)))
        );
    }

    #[test]
    fn naming_instances_in_the_debug_dump_needs_system_admin() {
        let system = |action| Some((action, Resource::of(ResourceType::System)));
        for m in [Method::GET, Method::HEAD] {
            for p in ["/debug/instances/7", "/debug/instances/7,8/"] {
                assert_eq!(rest(&m, p), system(Action::Admin), "{m} {p}");
            }
            for p in ["/debug/instances", "/debug/raft"] {
                assert_eq!(rest(&m, p), system(Action::Read), "{m} {p}");
            }
        }
    }

    #[test]
    fn representative_rest_mappings() {
        let cases = [
            (
                Method::POST,
                "/v2/process-instances",
                Action::CreateProcessInstance,
                ResourceType::ProcessInstance,
            ),
            (
                Method::POST,
                "/v2/process-instances/search",
                Action::Read,
                ResourceType::ProcessInstance,
            ),
            (
                Method::POST,
                "/v2/process-instances/1/cancellation",
                Action::CancelProcessInstance,
                ResourceType::ProcessInstance,
            ),
            (
                Method::POST,
                "/v2/jobs/activation",
                Action::Work,
                ResourceType::Job,
            ),
            (
                Method::POST,
                "/v2/messages/publication",
                Action::Correlate,
                ResourceType::Message,
            ),
            (
                Method::POST,
                "/v2/deployments",
                Action::Create,
                ResourceType::Deployment,
            ),
            (
                Method::GET,
                "/v2/topology",
                Action::Read,
                ResourceType::System,
            ),
            (
                Method::DELETE,
                "/v2/tenants/t1",
                Action::Delete,
                ResourceType::Tenant,
            ),
            (Method::GET, "/metrics", Action::Read, ResourceType::System),
            (
                Method::GET,
                "/cluster",
                Action::ClusterPeer,
                ResourceType::System,
            ),
        ];
        for (m, p, a, k) in cases {
            assert_eq!(rest(&m, p), Some((a, Resource::of(k))), "{m} {p}");
        }
        assert_eq!(rest(&Method::GET, "/v2/no-such-collection"), None);
    }

    /// Every non-read `/v2` request on a system resource needs `ADMIN`,
    /// whatever its verb: the clock pin (PUT) and reset (POST) must not
    /// diverge into `UPDATE` vs `CREATE`.
    #[test]
    fn system_mutations_all_need_admin() {
        for (m, p) in [
            (Method::PUT, "/v2/clock"),
            (Method::POST, "/v2/clock/reset"),
            (Method::POST, "/v2/backups"),
            (Method::DELETE, "/v2/backups/1"),
            (Method::PATCH, "/v2/cluster"),
            (Method::PUT, "/v2/license"),
        ] {
            assert_eq!(
                rest(&m, p),
                Some((Action::Admin, Resource::of(ResourceType::System))),
                "{m} {p}"
            );
        }
        assert_eq!(
            rest(&Method::GET, "/v2/clock"),
            Some((Action::Read, Resource::of(ResourceType::System)))
        );
    }

    /// POST read-style and update-style routes that are not plain creates
    /// (review of https://github.com/nanobpm/nano-bpm/pull/2558): every
    /// registered POST route whose action is not `Create` is pinned here.
    #[test]
    fn post_routes_map_to_their_real_action() {
        use ResourceType as R;
        let cases = [
            ("/v2/user-tasks/1/lookup", Action::Read, R::UserTask),
            ("/v2/jobs/statistics/time-series", Action::Read, R::Job),
            ("/v2/jobs/statistics/global", Action::Read, R::Job),
            (
                "/v2/incidents/statistics/process-instances-by-error",
                Action::Read,
                R::Incident,
            ),
            (
                "/v2/process-definitions/1/statistics/element-instances",
                Action::Read,
                R::ProcessDefinition,
            ),
            (
                "/v2/process-instances/1/statistics/wait-states",
                Action::Read,
                R::ProcessInstance,
            ),
            // #3242 review: listing secret names is a read, not SYSTEM/ADMIN.
            ("/v2/secrets/list", Action::Read, R::System),
            ("/v2/incidents/1/resolution", Action::Update, R::Incident),
            (
                "/v2/process-definitions/suspension",
                Action::Update,
                R::ProcessDefinition,
            ),
            (
                "/v2/process-definitions/resumption",
                Action::Update,
                R::ProcessDefinition,
            ),
            (
                "/v2/batch-operations/1/cancellation",
                Action::Update,
                R::BatchOperation,
            ),
            (
                "/v2/batch-operations/1/suspension",
                Action::Update,
                R::BatchOperation,
            ),
            (
                "/v2/batch-operations/1/resumption",
                Action::Update,
                R::BatchOperation,
            ),
        ];
        for (p, a, k) in cases {
            assert_eq!(
                rest(&Method::POST, p),
                Some((a, Resource::of(k))),
                "POST {p}"
            );
        }
        // Incident resolution agrees with Falcon.
        let frame = ClientFrame::ResolveIncident {
            corr: 1,
            incident_key: "1".into(),
            operation_reference: None,
        };
        assert_eq!(
            Some(falcon(&frame)),
            rest(&Method::POST, "/v2/incidents/1/resolution")
        );
    }

    /// Every `.../deletion` route deletes: none may fall through to `Create`
    /// (a DECISION/CREATE-only caller must not delete decision history).
    #[test]
    fn deletion_routes_never_map_to_create() {
        for p in [
            "/v2/decision-instances/deletion",
            "/v2/decision-instances/1/deletion",
            "/v2/process-instances/deletion",
            "/v2/process-instances/1/deletion",
            "/v2/resources/1/deletion",
        ] {
            let (a, _) = rest(&Method::POST, p).expect(p);
            assert!(
                matches!(a, Action::Delete | Action::DeleteProcessInstance),
                "POST {p} mapped to {a:?}"
            );
        }
        assert_eq!(
            rest(&Method::POST, "/v2/decision-instances/deletion"),
            Some((Action::Delete, Resource::of(ResourceType::Decision)))
        );
    }

    /// REST routes with a Falcon twin need the same permission on both
    /// surfaces (review of https://github.com/nanobpm/nano-bpm/pull/2558).
    #[test]
    fn rest_mutations_agree_with_their_falcon_twins() {
        use ResourceType as R;
        let cases = [
            (
                Method::POST,
                "/v2/resources/1/deletion",
                Action::Delete,
                R::Resource,
            ),
            (
                Method::POST,
                "/v2/jobs/batch-update",
                Action::Update,
                R::Job,
            ),
            (
                Method::DELETE,
                "/v2/user-tasks/1/assignee",
                Action::Work,
                R::UserTask,
            ),
            (
                Method::POST,
                "/v2/element-instances/ad-hoc-activities/1/activation",
                Action::UpdateProcessInstance,
                R::ProcessInstance,
            ),
            (
                Method::PUT,
                "/v2/element-instances/1/variables",
                Action::UpdateProcessInstance,
                R::ProcessInstance,
            ),
        ];
        for (m, p, a, k) in cases {
            assert_eq!(rest(&m, p), Some((a, Resource::of(k))), "{m} {p}");
        }
        assert_eq!(
            rest(&Method::GET, "/v2/element-instances/1"),
            Some((Action::Read, Resource::of(R::ElementInstance)))
        );
    }

    #[test]
    fn public_falcon_frames_are_not_cluster_peer_actions() {
        let frame: ClientFrame = serde_json::from_value(serde_json::json!({"type": "heartbeat"}))
            .unwrap_or(ClientFrame::Heartbeat);
        assert_eq!(
            falcon(&frame),
            (Action::Read, Resource::of(ResourceType::System))
        );
    }

    /// A trailing identifier that collides with an action suffix never
    /// overrides the HTTP method (users/tenants/groups have free-form ids).
    #[test]
    fn identifiers_matching_action_suffixes_follow_the_method() {
        let cases = [
            (
                Method::DELETE,
                "/v2/users/statistics",
                Action::Delete,
                ResourceType::User,
            ),
            (
                Method::DELETE,
                "/v2/users/search",
                Action::Delete,
                ResourceType::User,
            ),
            (
                Method::PUT,
                "/v2/users/search",
                Action::Update,
                ResourceType::User,
            ),
            (
                Method::PATCH,
                "/v2/tenants/statistics",
                Action::Update,
                ResourceType::Tenant,
            ),
            (
                Method::DELETE,
                "/v2/groups/completion",
                Action::Delete,
                ResourceType::Group,
            ),
            (
                Method::DELETE,
                "/v2/process-instances/cancellation",
                Action::DeleteProcessInstance,
                ResourceType::ProcessInstance,
            ),
            (
                Method::DELETE,
                "/v2/signals/x",
                Action::Delete,
                ResourceType::Signal,
            ),
            (
                Method::POST,
                "/v2/users/search",
                Action::Read,
                ResourceType::User,
            ),
            (
                Method::POST,
                "/v2/users/statistics",
                Action::Create,
                ResourceType::User,
            ),
        ];
        for (m, p, a, k) in cases {
            assert_eq!(rest(&m, p), Some((a, Resource::of(k))), "{m} {p}");
        }
    }

    /// A user-chosen id equal to `statistics` must not turn a write into a
    /// read: only the registered statistics routes are reads.
    #[test]
    fn statistics_id_does_not_downgrade_writes_to_read() {
        for p in [
            "/v2/cluster-variables/tenants/statistics",
            "/v2/documents/statistics/links",
            "/v2/jobs/statistics/unknown",
            "/v2/process-instances/1/statistics/wait-states/x",
        ] {
            let (a, _) = rest(&Method::POST, p).expect(p);
            assert_ne!(a, Action::Read, "POST {p}");
        }
        for tpl in QUERY_ROUTES {
            let p = format!("/v2{}", tpl.replace("{}", "1"));
            let kind = rest(&Method::POST, &p).map(|r| r.0);
            if collection(tpl.split('/').nth(1).unwrap_or_default()).is_some() {
                assert_eq!(kind, Some(Action::Read), "{p}");
            }
        }
    }

    /// [`QUERY_ROUTES`] is exactly the set of query paths in `spec/`.
    #[test]
    fn query_routes_match_spec() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../spec");
        let mut spec = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(dir).expect("spec dir") {
            let text = std::fs::read_to_string(entry.expect("entry").path()).unwrap_or_default();
            for line in text.lines() {
                let Some(p) = line.strip_prefix("  /") else {
                    continue;
                };
                let Some(p) = p.strip_suffix(':') else {
                    continue;
                };
                if p.split('/')
                    .any(|s| matches!(s, "search" | "lookup" | "statistics" | "list"))
                {
                    let norm: Vec<&str> = p
                        .split('/')
                        .map(|s| if s.starts_with('{') { "{}" } else { s })
                        .collect();
                    spec.insert(format!("/{}", norm.join("/")));
                }
            }
        }
        let ours: std::collections::BTreeSet<String> =
            QUERY_ROUTES.iter().map(|s| s.to_string()).collect();
        assert_eq!(ours, spec);
    }

    /// #2702 review: the grant-free routes are exactly the spec's
    /// `x-required-permissions: []` operations.
    #[test]
    fn grant_free_routes_match_spec() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../spec");
        let mut spec = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(dir).expect("spec dir") {
            let text = std::fs::read_to_string(entry.expect("entry").path()).unwrap_or_default();
            let (mut path, mut method) = (String::new(), String::new());
            for line in text.lines() {
                if let Some(p) = line.strip_prefix("  /").and_then(|p| p.strip_suffix(':')) {
                    path = format!("/{p}");
                } else if let Some(m) = line
                    .strip_prefix("    ")
                    .and_then(|m| m.strip_suffix(':'))
                    .filter(|m| matches!(*m, "get" | "post" | "put" | "patch" | "delete"))
                {
                    method = m.to_ascii_uppercase();
                } else if line.trim() == "x-required-permissions: []" {
                    spec.insert((method.clone(), path.clone()));
                }
            }
        }
        let ours: std::collections::BTreeSet<(String, String)> = GRANT_FREE_ROUTES
            .iter()
            .map(|(m, p)| (m.to_string(), p.to_string()))
            .collect();
        assert_eq!(ours, spec);
        assert!(grant_free(&Method::GET, "/v2/authentication/me"));
        assert!(!grant_free(&Method::POST, "/v2/authentication/me"));
        assert!(!grant_free(&Method::GET, "/v2/authentication/me/x"));
        assert!(!grant_free(&Method::GET, "/authentication/me"));
    }

    /// A user-chosen id equal to a query keyword is never a query route.
    #[test]
    fn query_keyword_ids_are_not_reads() {
        for id in ["search", "lookup", "statistics"] {
            for path in [
                format!("/v2/cluster-variables/tenants/{id}"),
                format!("/v2/cluster-variables/global/{id}"),
                format!("/v2/users/u1/{id}"),
            ] {
                let (action, _) = rest(&Method::POST, &path).expect("mapped");
                assert_ne!(action, Action::Read, "{path}");
            }
        }
        let (action, _) = rest(&Method::POST, "/v2/tenants/t1/users/search").expect("mapped");
        assert_eq!(action, Action::Read);
    }

    /// `GetByKey` is authorized against the entity its `ReadKind` selects.
    #[test]
    fn get_by_key_maps_each_read_kind_to_its_resource() {
        let cases = [
            (ReadKind::ProcessInstance, ResourceType::ProcessInstance),
            (
                ReadKind::ProcessInstanceHistory,
                ResourceType::ProcessInstance,
            ),
            (
                ReadKind::ProcessInstanceElementStatistics,
                ResourceType::ProcessInstance,
            ),
            (ReadKind::Incident, ResourceType::Incident),
            (ReadKind::UserTask, ResourceType::UserTask),
            (ReadKind::Variable, ResourceType::Variable),
            (ReadKind::ElementInstance, ResourceType::ElementInstance),
        ];
        for (kind, res) in cases {
            let frame = ClientFrame::GetByKey {
                corr: 1,
                kind,
                key: 7,
            };
            assert_eq!(
                falcon(&frame),
                (Action::Read, Resource::of(res)),
                "{kind:?}"
            );
        }
    }
}
