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

/// Every POST `statistics` route the API registers, as
/// `(collection, has_key, suffix)`: `/v2/{collection}[/{key}]/statistics/{suffix}`.
/// Kept in sync with `spec/` by the `statistics_routes_match_spec` test.
const STATISTICS_ROUTES: &[(&str, bool, &str)] = &[
    ("incidents", false, "process-instances-by-definition"),
    ("incidents", false, "process-instances-by-error"),
    ("jobs", false, "by-types"),
    ("jobs", false, "by-workers"),
    ("jobs", false, "errors"),
    ("jobs", false, "global"),
    ("jobs", false, "time-series"),
    ("process-definitions", true, "element-instances"),
    ("process-definitions", false, "message-subscriptions"),
    ("process-definitions", false, "process-instances-by-version"),
    ("process-definitions", false, "process-instances"),
    ("process-instances", true, "element-instances"),
    ("process-instances", true, "wait-states"),
];

/// Whether `path` is exactly one of the registered [`STATISTICS_ROUTES`].
fn is_statistics_route(path: &str) -> bool {
    let segs: Vec<&str> = path.trim_start_matches("/v2/").split('/').collect();
    STATISTICS_ROUTES
        .iter()
        .any(|&(coll, has_key, suffix)| match segs.as_slice() {
            [c, "statistics", s] if !has_key => *c == coll && *s == suffix,
            [c, k, "statistics", s] if has_key => *c == coll && !k.is_empty() && *s == suffix,
            _ => false,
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
    if *method == Method::DELETE {
        return match kind {
            ResourceType::ProcessInstance => Action::DeleteProcessInstance,
            _ => Action::Delete,
        };
    }
    // POST query routes are reads: `search`, `lookup`, and the registered
    // `statistics` routes. `statistics` is matched against the exact route
    // shapes in [`STATISTICS_ROUTES`], never as "any segment equal to
    // `statistics`": a user-chosen id may be `statistics`
    // (`POST /v2/cluster-variables/tenants/statistics` creates a variable).
    if *method == Method::POST
        && (last == "search" || last == "lookup" || is_statistics_route(path))
    {
        return Action::Read;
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

/// The resource a by-key read targets. Exhaustive: a new [`ReadKind`] must
/// be mapped here (it selects the entity `read_by_key_local` returns).
fn read_kind_resource(kind: ReadKind) -> ResourceType {
    use ResourceType as R;
    match kind {
        ReadKind::ProcessInstance | ReadKind::ProcessInstanceHistory => R::ProcessInstance,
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
        F::UpdateJobRetries { .. } | F::UpdateJobTimeout { .. } | F::UpdateJob { .. } => {
            (Action::Update, R::Job)
        }
        F::CreateInstance { .. } | F::ForwardCreate { .. } => {
            (Action::CreateProcessInstance, R::ProcessInstance)
        }
        F::AwaitInstance { .. } | F::ListDefinitionInstances { .. } => {
            (Action::Read, R::ProcessInstance)
        }
        F::GetByKey { kind, .. } => (Action::Read, read_kind_resource(*kind)),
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
            ("/v2/incidents/1/resolution", Action::Update, R::Incident),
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
        for (coll, has_key, suffix) in STATISTICS_ROUTES {
            let p = if *has_key {
                format!("/v2/{coll}/1/statistics/{suffix}")
            } else {
                format!("/v2/{coll}/statistics/{suffix}")
            };
            assert_eq!(
                rest(&Method::POST, &p).map(|r| r.0),
                Some(Action::Read),
                "{p}"
            );
        }
    }

    /// [`STATISTICS_ROUTES`] is exactly the set of statistics paths in `spec/`.
    #[test]
    fn statistics_routes_match_spec() {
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
                if p.split('/').any(|s| s == "statistics") {
                    spec.insert(format!("/{p}"));
                }
            }
        }
        let ours: std::collections::BTreeSet<String> = STATISTICS_ROUTES
            .iter()
            .map(|(c, k, s)| {
                spec.iter()
                    .find(|p| {
                        let segs: Vec<&str> = p.trim_start_matches('/').split('/').collect();
                        segs.first() == Some(c)
                            && segs.last() == Some(s)
                            && segs.len() == if *k { 4 } else { 3 }
                    })
                    .cloned()
                    .unwrap_or_else(|| format!("missing: {c} {k} {s}"))
            })
            .collect();
        assert_eq!(ours, spec);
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
