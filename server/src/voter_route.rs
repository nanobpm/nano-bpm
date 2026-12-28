//! Which node answers a read when every voter keeps a read model (#4603,
//! ADR 0075 §7).
//!
//! A read of a partition's projected data is answered by this node when its
//! own store is complete and caught up, else by a peer whose store is, else
//! `503`. It is never answered from a store that may miss rows.

use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use tower::ServiceExt as _;

use crate::*;

/// How long a read waits for this node's own store to catch up.
const LOCAL_WAIT: Duration = Duration::from_secs(2);
/// Bound on one forwarded read.
const FORWARD: Duration = Duration::from_secs(10);
/// Largest request or response body forwarded between nodes.
const MAX_BODY: usize = 32 * 1024 * 1024;
/// Request headers a forwarded read keeps.
const FORWARDED_HEADERS: [&str; 3] = ["accept", "content-type", "host"];

tokio::task_local! {
    /// Set while a read is answered from this node's voter read models.
    static FROM_VOTER_STORES: ();
}

/// The REST implementation: the ordinary server, or inside a routed read its
/// clone over every partition's voter store.
#[derive(Clone)]
pub(crate) struct ReadRouted {
    base: ServerImpl,
    view: Option<ServerImpl>,
}

impl ReadRouted {
    pub(crate) fn new(base: ServerImpl) -> Self {
        let view = base.voter_reads.as_ref().map(|voter| {
            let mut view = base.clone();
            view.store = Arc::clone(voter.view());
            view.local_reads = true;
            view
        });
        Self { base, view }
    }
}

impl AsRef<ServerImpl> for ReadRouted {
    fn as_ref(&self) -> &ServerImpl {
        match &self.view {
            Some(view) if FROM_VOTER_STORES.try_with(|()| ()).is_ok() => view,
            _ => &self.base,
        }
    }
}

/// The partitions a read needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Needs {
    /// The one partition of a definition's key.
    One(u64),
    /// Every partition: a search, a statistic, or a row of an instance.
    All,
}

/// The resources whose rows a partition's read model holds and Raft
/// replicates. Audit entries are not among them: the node that refuses a
/// command records that in its own store only.
const PROJECTED: [&str; 15] = [
    "agent-instances",
    "correlated-message-subscriptions",
    "decision-definitions",
    "decision-instances",
    "decision-requirements",
    "element-instances",
    "forms",
    "incidents",
    "jobs",
    "message-subscriptions",
    "process-definitions",
    "process-instances",
    "resources",
    "user-tasks",
    "variables",
];

/// The resources whose rows name nothing on another partition. Every other
/// row belongs to an instance, and its parents and its root, which answers
/// include, can be on any partition.
const SELF_CONTAINED: [&str; 5] = [
    "decision-definitions",
    "decision-requirements",
    "forms",
    "process-definitions",
    "resources",
];

/// What the read `method path` needs; `None` when it is not a read of
/// projected data.
fn needs(method: &Method, path: &str) -> Option<Needs> {
    let mut segments = path.strip_prefix("/v2/")?.trim_end_matches('/').split('/');
    let resource = segments.next()?;
    if !PROJECTED.contains(&resource) {
        return None;
    }
    let rest: Vec<&str> = segments.collect();
    if rest.contains(&"audit-logs") {
        return None;
    }
    let search = rest.last() == Some(&"search") || rest.contains(&"statistics");
    let read = *method == Method::GET || (*method == Method::POST && search);
    if !read {
        return None;
    }
    if search {
        return Some(Needs::All);
    }
    // `<key>-<n>` names one decision evaluation; anything else is not a key,
    // and the handler refuses it without a lookup.
    let key = rest.first()?.split('-').next()?.parse::<u64>().ok()?;
    // A definition names its start form by id, which another partition can hold.
    Some(
        if SELF_CONTAINED.contains(&resource) && rest.last() != Some(&"form") {
            Needs::One(partition_of(key))
        } else {
            Needs::All
        },
    )
}

/// Who answers a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// This node's own voter stores.
    Local,
    /// A peer whose stores are complete.
    Peer,
    /// Nobody can answer truthfully.
    Refuse,
}

/// The routing decision, free of I/O. An incomplete store never answers, and
/// a forwarded read is never forwarded again.
const fn route(local_is_current: bool, already_forwarded: bool) -> Answer {
    if local_is_current {
        Answer::Local
    } else if already_forwarded {
        Answer::Refuse
    } else {
        Answer::Peer
    }
}

/// Marks a read a peer forwarded. A request extension, so no client can set it.
#[derive(Clone, Copy)]
struct Forwarded;

/// A client's read, as one node sends it to another.
#[derive(Debug, Deserialize, Serialize)]
struct ReadRequest {
    method: String,
    uri: String,
    headers: Vec<(String, String)>,
    body: String,
    /// The admitted caller: the answering node filters rows by its rights.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    caller: RestCaller,
}

#[derive(Debug, Deserialize, Serialize)]
struct ReadAnswer {
    status: u16,
    content_type: Option<String>,
    body: String,
}

/// A peer's request ([`ClientFrame::ReadModelPeer`](nano_falcon_protocol::ClientFrame)).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
enum PeerRequest {
    Copy(voter_copy::CopyRequest),
    Read(ReadRequest),
}

/// Routes the reads of `app` when this node keeps voter read models.
pub(crate) fn layer(app: axum::Router, server: &ServerImpl) -> axum::Router {
    let Some(voter) = &server.voter_reads else {
        return app;
    };
    let app = app.layer(axum::middleware::from_fn_with_state(server.clone(), answer));
    voter.start(server, app.clone());
    app
}

async fn answer(State(server): State<ServerImpl>, req: Request, next: Next) -> Response {
    let Some(needs) = needs(req.method(), req.uri().path()) else {
        return next.run(req).await;
    };
    let local = server.voter_stores_current(needs).await;
    let forwarded = req.extensions().get::<Forwarded>().is_some();
    match route(local.is_ok(), forwarded) {
        Answer::Local => FROM_VOTER_STORES.scope((), next.run(req)).await,
        Answer::Peer => server.forward_read(req, local.err()).await,
        Answer::Refuse => unavailable(&local.err().unwrap_or_default(), ""),
    }
}

fn unavailable(detail: &str, instance: &str) -> Response {
    crate::error_parity::problem_response(StatusCode::SERVICE_UNAVAILABLE, detail, instance, None)
}

impl ServerImpl {
    /// Proves, for this one read, that the stores it needs hold everything
    /// committed before it. A proof is never reused: a projection can stall
    /// and a store can be replaced right after it.
    pub(crate) async fn voter_stores_current(&self, needs: Needs) -> Result<(), String> {
        match needs {
            Needs::One(p) if p < self.engine.topology().num_partitions => {
                self.voter_read_is_current(p, LOCAL_WAIT).await
            }
            // No such partition: every node answers alike.
            Needs::One(_) => Ok(()),
            Needs::All => {
                let proofs = (0..self.engine.topology().num_partitions)
                    .map(|p| Box::pin(self.voter_read_is_current(p, LOCAL_WAIT)));
                futures_util::future::try_join_all(proofs).await.map(|_| ())
            }
        }
    }

    /// Sends a client's read to the first peer that can answer it.
    async fn forward_read(&self, req: Request, reason: Option<String>) -> Response {
        let (parts, body) = req.into_parts();
        let instance = parts.uri.path().to_string();
        let body = match axum::body::to_bytes(body, MAX_BODY).await {
            Ok(body) => body,
            Err(e) => {
                return crate::error_parity::problem_response(
                    StatusCode::BAD_REQUEST,
                    &format!("the request body could not be read: {e}"),
                    &instance,
                    None,
                );
            }
        };
        let headers = FORWARDED_HEADERS
            .iter()
            .filter_map(|name| {
                let value = parts.headers.get(*name)?.to_str().ok()?;
                Some(((*name).to_string(), value.to_string()))
            })
            .collect();
        let request = serde_json::json!({ "read": ReadRequest {
            method: parts.method.to_string(),
            uri: parts.uri.to_string(),
            headers,
            body: BASE64.encode(&body),
            caller: nano_server_raft::caller::current(),
        }});
        let mut reasons: Vec<String> = reason.into_iter().collect();
        for node in self.voter_peers() {
            match self
                .ask_read_model_peer(node, request.clone(), FORWARD)
                .await
            {
                Ok((200, Some(answer))) => match read_answer(answer) {
                    // A peer that cannot answer truthfully says so with 503.
                    Ok(answer) if answer.status() != StatusCode::SERVICE_UNAVAILABLE => {
                        return answer;
                    }
                    Ok(_) => reasons.push(format!("node {node} has no complete read model")),
                    Err(e) => reasons.push(format!("node {node} sent a malformed answer: {e}")),
                },
                Ok((status, _)) => reasons.push(format!("node {node} refused ({status})")),
                Err(e) => reasons.push(e),
            }
        }
        unavailable(
            &format!(
                "No voter can answer this read completely right now: {}",
                reasons.join("; ")
            ),
            &instance,
        )
    }

    /// Answers a peer's read-model request: `(status, body)`.
    pub(crate) async fn answer_read_model_peer(
        &self,
        request: serde_json::Value,
    ) -> (u16, serde_json::Value) {
        let answer = match serde_json::from_value::<PeerRequest>(request) {
            Err(e) => return (400, serde_json::Value::String(e.to_string())),
            Ok(PeerRequest::Copy(copy)) => self
                .hand_out_read_model(copy)
                .await
                .and_then(|c| serde_json::to_value(c).map_err(|e| e.to_string())),
            Ok(PeerRequest::Read(read)) => self
                .answer_forwarded_read(read)
                .await
                .and_then(|a| serde_json::to_value(a).map_err(|e| e.to_string())),
        };
        match answer {
            Ok(body) => (200, body),
            Err(e) => (503, serde_json::Value::String(e)),
        }
    }

    async fn answer_forwarded_read(&self, read: ReadRequest) -> Result<ReadAnswer, String> {
        let router = self
            .voter_reads
            .as_ref()
            .and_then(|v| v.router())
            .ok_or("this node keeps no voter read models")?;
        let mut req = Request::builder()
            .method(read.method.as_str())
            .uri(read.uri.as_str());
        for (name, value) in &read.headers {
            req = req.header(name, value);
        }
        let body = BASE64.decode(&read.body).map_err(|e| e.to_string())?;
        let mut req = req.body(Body::from(body)).map_err(|e| e.to_string())?;
        // Only reads: a peer never runs a write this way.
        if needs(req.method(), req.uri().path()).is_none() {
            return Err("not a read of projected data".to_string());
        }
        req.extensions_mut().insert(Forwarded);
        let response = nano_server_raft::caller::ingress(read.caller, router.oneshot(req))
            .await
            .into_response();
        let status = response.status().as_u16();
        let content_type = response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = axum::body::to_bytes(response.into_body(), MAX_BODY)
            .await
            .map_err(|e| e.to_string())?;
        Ok(ReadAnswer {
            status,
            content_type,
            body: BASE64.encode(body),
        })
    }
}

fn read_answer(answer: serde_json::Value) -> Result<Response, String> {
    let answer: ReadAnswer = serde_json::from_value(answer).map_err(|e| e.to_string())?;
    let body = BASE64.decode(&answer.body).map_err(|e| e.to_string())?;
    let mut response = Response::new(Body::from(Bytes::from(body)));
    *response.status_mut() = StatusCode::from_u16(answer.status).map_err(|e| e.to_string())?;
    if let Some(value) = answer
        .content_type
        .and_then(|v| HeaderValue::from_str(&v).ok())
    {
        response
            .headers_mut()
            .insert(HeaderName::from_static("content-type"), value);
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without its caller a forwarded read would run unfiltered (#4603).
    #[test]
    fn a_forwarded_read_carries_the_caller() {
        let read = ReadRequest {
            method: "GET".into(),
            uri: "/v2/jobs/1".into(),
            headers: Vec::new(),
            body: String::new(),
            caller: Some(nanobpmn_engine_core::CallerClaims::user("ann")),
        };
        let wire = serde_json::to_value(&read).expect("encodes");
        let back: ReadRequest = serde_json::from_value(wire).expect("decodes");
        assert_eq!(back.caller, read.caller);
    }

    #[test]
    fn only_a_current_store_answers_and_a_forward_stops_at_one_hop() {
        assert_eq!(route(true, false), Answer::Local);
        assert_eq!(route(true, true), Answer::Local);
        assert_eq!(route(false, false), Answer::Peer);
        assert_eq!(route(false, true), Answer::Refuse);
    }

    /// Every read of the spec is routed, or is of a family listed here with
    /// the reason. A new family fails this until it is classified.
    #[test]
    fn every_read_in_the_spec_is_routed_or_known_not_to_be_projected() {
        /// Not in the per-partition read models: identity and configuration
        /// (each node's engine holds all of it), node-local or cluster
        /// operations, documents, and records only one node keeps.
        const NOT_PROJECTED: [&str; 28] = [
            // Not implemented: it answers without a store.
            "agent-definitions",
            // Kept by the node that refused the command only.
            "audit-logs",
            "authentication",
            "authorizations",
            "backups",
            // Kept in memory by the node that runs the batch.
            "batch-operation-items",
            "batch-operations",
            "clock",
            "cluster",
            "cluster-variables",
            "conditionals",
            "documents",
            "expression",
            "exporting",
            "global-task-listeners",
            "groups",
            "license",
            "mapping-rules",
            "messages",
            "optimize",
            "restore",
            "roles",
            "setup",
            "signals",
            "status",
            // Usage metrics ask every owner themselves.
            "system",
            "tenants",
            "topology",
        ];
        let mut unclassified = Vec::new();
        for (method, path, op) in crate::optional_body_guard::spec_operations(false) {
            let read =
                method == Method::GET || op.starts_with("search") || path.contains("/statistics");
            if !read || needs(&method, &path).is_some() || path.contains("audit-logs") {
                continue;
            }
            let family = path.split('/').nth(2).unwrap_or_default();
            if !NOT_PROJECTED.contains(&family) && family != "users" {
                unclassified.push(format!("{method} {path} ({op})"));
            }
        }
        assert!(unclassified.is_empty(), "{unclassified:#?}");
    }

    #[test]
    fn reads_of_projected_data_are_routed_by_key_or_to_every_partition() {
        let key = (2u64 << nanobpmn_engine_core::LOCAL_BITS) | 7;
        let one = Some(Needs::One(2));
        let all = Some(Needs::All);
        let get = |path: String| needs(&Method::GET, &path);
        let post = |path: String| needs(&Method::POST, &path);
        for resource in ["process-definitions", "decision-definitions"] {
            assert_eq!(get(format!("/v2/{resource}/{key}")), one);
            assert_eq!(get(format!("/v2/{resource}/{key}/xml")), one);
        }
        for path in ["forms/K", "resources/K", "resources/K/content/binary"] {
            assert_eq!(
                get(format!("/v2/{}", path.replace('K', &key.to_string()))),
                one
            );
        }
        assert_eq!(get(format!("/v2/process-definitions/{key}/form")), all);
        assert_eq!(post("/v2/resources/search".into()), all);
        assert_eq!(post(format!("/v2/resources/{key}/deletion")), None);
        assert_eq!(get(format!("/v2/agent-instances/{key}")), all);
        assert_eq!(post("/v2/agent-instances/search".into()), all);
        assert_eq!(
            post(format!("/v2/agent-instances/{key}/history/search")),
            all
        );
        // An instance's parents and root can be on other partitions.
        assert_eq!(get(format!("/v2/process-instances/{key}")), all);
        assert_eq!(
            get(format!("/v2/process-instances/{key}/call-hierarchy")),
            all
        );
        assert_eq!(get(format!("/v2/variables/{key}")), all);
        assert_eq!(get(format!("/v2/decision-instances/{key}-1")), all);
        assert_eq!(
            get(format!(
                "/v2/process-instances/{key}/statistics/element-instances"
            )),
            all
        );
        assert_eq!(post(format!("/v2/user-tasks/{key}/variables/search")), all);
        assert_eq!(post("/v2/process-instances/search".into()), all);
        assert_eq!(post("/v2/jobs/statistics/by-types".into()), all);
        assert_eq!(get("/v2/jobs/statistics/global".into()), all);
        assert_eq!(
            post(format!(
                "/v2/process-definitions/{key}/statistics/element-instances"
            )),
            all
        );
        // Writes and data that is not projected per partition stay put.
        assert_eq!(post("/v2/process-instances".into()), None);
        assert_eq!(
            post(format!("/v2/process-instances/{key}/cancellation")),
            None
        );
        // A refused command is audited on the node that refused it only.
        assert_eq!(get(format!("/v2/audit-logs/{key}")), None);
        assert_eq!(post("/v2/audit-logs/search".into()), None);
        assert_eq!(
            post(format!("/v2/user-tasks/{key}/audit-logs/search")),
            None
        );
        assert_eq!(post("/v2/users/search".into()), None);
        assert_eq!(get("/v2/topology".into()), None);
        assert_eq!(get("/v2/process-instances/abc".into()), None);
    }
}
