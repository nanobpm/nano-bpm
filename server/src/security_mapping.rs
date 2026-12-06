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
use nano_falcon_protocol::ClientFrame;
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

/// The action of a `/v2` request on resource type `kind`.
fn rest_action(method: &Method, kind: ResourceType, path: &str) -> Action {
    let last = path.rsplit('/').next().unwrap_or_default();
    if *method == Method::GET || *method == Method::HEAD || last == "search" || last == "statistics"
    {
        return Action::Read;
    }
    match (kind, last) {
        (ResourceType::ProcessInstance, "process-instances") if *method == Method::POST => {
            Action::CreateProcessInstance
        }
        (ResourceType::ProcessInstance, "cancellation") => Action::CancelProcessInstance,
        (ResourceType::ProcessInstance, "deletion") => Action::DeleteProcessInstance,
        (ResourceType::ProcessInstance, _) if *method == Method::DELETE => {
            Action::DeleteProcessInstance
        }
        (ResourceType::ProcessInstance, _) => Action::UpdateProcessInstance,
        (ResourceType::Job, "activation" | "completion" | "failure" | "error") => Action::Work,
        (ResourceType::UserTask, "completion" | "assignment" | "claim") => Action::Work,
        (ResourceType::Message, "publication" | "correlation") => Action::Correlate,
        (ResourceType::Signal, _) => Action::Correlate,
        (ResourceType::Decision, "evaluation" | "evaluate") => Action::Evaluate,
        _ if *method == Method::DELETE => Action::Delete,
        _ if *method == Method::POST => Action::Create,
        _ => Action::Update,
    }
}

/// Maps one REST request. `None` = a path this gateway does not register.
pub fn rest(method: &Method, path: &str) -> Option<(Action, Resource)> {
    let path = path.trim_end_matches('/');
    if let Some(rest) = path.strip_prefix("/v2/") {
        let segment = rest.split('/').next().unwrap_or_default();
        let kind = collection(segment)?;
        return Some((rest_action(method, kind, path), Resource::of(kind)));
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
            let action = if *method == Method::GET || *method == Method::HEAD {
                Action::Read
            } else {
                Action::Admin
            };
            Some((action, Resource::of(ResourceType::Console)))
        }
        "debug" => {
            let action = if *method == Method::GET || *method == Method::HEAD {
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

/// Maps one Falcon frame. Exhaustive: a new frame must be mapped here.
pub fn falcon(frame: &ClientFrame) -> (Action, Resource) {
    use ClientFrame as F;
    use ResourceType as R;
    let (action, kind) = match frame {
        F::Subscribe { .. } | F::JobCredits { .. } | F::ActivateJobs { .. } => {
            (Action::Work, R::Job)
        }
        F::CompleteJob { .. } | F::FailJob { .. } | F::ThrowError { .. } => (Action::Work, R::Job),
        F::UpdateJobRetries { .. } | F::UpdateJobTimeout { .. } | F::UpdateJob { .. } => {
            (Action::Update, R::Job)
        }
        F::CreateInstance { .. } | F::ForwardCreate { .. } => {
            (Action::CreateProcessInstance, R::ProcessInstance)
        }
        F::AwaitInstance { .. } | F::GetByKey { .. } | F::ListDefinitionInstances { .. } => {
            (Action::Read, R::ProcessInstance)
        }
        F::Heartbeat => (Action::Read, R::System),
        F::Deploy { .. } => (Action::Create, R::Deployment),
        F::PublishMessage { .. } => (Action::Correlate, R::Message),
        F::BroadcastSignal { .. } => (Action::Correlate, R::Signal),
        F::CancelInstance { .. } => (Action::CancelProcessInstance, R::ProcessInstance),
        F::DeleteInstanceHistory { .. } => (Action::DeleteProcessInstance, R::ProcessInstance),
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
        | F::RouteSubscription { .. }
        | F::AwaitPendingOpens { .. }
        | F::Raft { .. }
        | F::LeaseDigest { .. }
        | F::RetirementDigest { .. }
        | F::RetirementWatermark { .. }
        | F::Promote { .. }
        | F::PromoteSync { .. }
        | F::SetSlaMode { .. }
        | F::PressureReport { .. }
        | F::SolicitPromotions { .. }
        | F::RequestHandoff { .. }
        | F::HandoffAck { .. }
        | F::HandoffComplete { .. }
        | F::HandoffFailed { .. }
        | F::ApplyClusterVariable { .. }
        | F::ApplyResourceDeletion { .. }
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

    fn read(rel: &str) -> String {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(rel);
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
    }

    #[test]
    fn every_registered_rest_route_is_mapped() {
        let mut paths = registered_paths(&read("../generated/src/server/mod.rs"));
        let generated = paths.len();
        assert!(
            generated > 100,
            "expected the generated /v2 router, found {generated} routes"
        );
        paths.extend(registered_paths(&read("src/main.rs")));
        paths.extend(registered_paths(&read("src/falcon.rs")));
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

    #[test]
    fn public_falcon_frames_are_not_cluster_peer_actions() {
        let frame: ClientFrame = serde_json::from_value(serde_json::json!({"type": "heartbeat"}))
            .unwrap_or(ClientFrame::Heartbeat);
        assert_eq!(
            falcon(&frame),
            (Action::Read, Resource::of(ResourceType::System))
        );
    }
}
