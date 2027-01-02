//! Which node answers a read when every voter keeps a read model (#4603,
//! ADR 0075 §7).
//!
//! A read of a partition's projected data is answered by this node when its
//! own store is complete and caught up, else by a peer whose store is, else
//! `503`. It is never answered from a store that may miss rows.
//!
//! `/v2`, the console API and the MCP tools are routed here (#4808). A `/v2` or
//! console read is one request ([`wrap`]); an MCP request can batch reads with
//! writes, so each of its frames is routed on its own ([`route_frame`]).

use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use nanobpmn_request_diagnostics::percent_decode;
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

/// The implementation behind `/v2`, the console API and the MCP tools: the ordinary server, or inside a routed read its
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

    /// The ordinary server, for writes and what only this node knows.
    pub(crate) const fn base(&self) -> &ServerImpl {
        &self.base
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

/// Whether `method path` reads projected data. Such a read needs the stores of
/// EVERY partition. A search or statistic covers them all, and the parents and
/// the root of an instance can be on any. A definition, form or resource is on
/// all of them, and a lookup takes it from the first store that has it, so a
/// store that lags could answer with an old version.
fn is_projected_read(method: &Method, path: &str) -> bool {
    let Some(path) = path.strip_prefix("/v2/") else {
        return is_projected_console_read(method, path);
    };
    let mut segments = path.trim_end_matches('/').split('/');
    let resource = segments.next().unwrap_or_default();
    if !PROJECTED.contains(&resource) {
        return false;
    }
    let rest: Vec<&str> = segments.collect();
    // Job statistics count completions, failures and errors in the memory of
    // the node that handled them (`ServerImpl::job_statistics`), so only the
    // node that was asked can answer for itself.
    let job_statistics = resource == "jobs" && rest.first() == Some(&"statistics");
    if job_statistics || rest.contains(&"audit-logs") {
        return false;
    }
    let get = is_get(method);
    if rest.last() == Some(&"search") || rest.contains(&"statistics") {
        return get || *method == Method::POST;
    }
    // `<key>-<n>` names one decision evaluation.
    get && rest.first().is_some_and(|id| names_a_key(id))
}

/// The router answers `HEAD` with the `GET` route.
fn is_get(method: &Method) -> bool {
    *method == Method::GET || *method == Method::HEAD
}

/// Whether a path segment starts with a key; the handler refuses anything else
/// without a lookup. The handler gets the segment percent-decoded, so it is
/// decoded here too, after splitting the path.
fn names_a_key(segment: &str) -> bool {
    let id = percent_decode(segment);
    let key = id.split('-').next().unwrap_or_default();
    key.parse::<u64>().is_ok()
}

/// [`is_projected_read`] for the console API. The rest of that API is about
/// the node that was asked (metrics, topology, traces kept in memory) or about
/// its workspace files. A build without the console has no such routes, so it
/// must refuse a peer's console read instead of answering 404.
fn is_projected_console_read(method: &Method, path: &str) -> bool {
    let Some(path) = path.strip_prefix("/console/api/") else {
        return false;
    };
    cfg!(feature = "console")
        && is_get(method)
        && match path.trim_end_matches('/') {
            "instances"
            | "process-definitions"
            | "process-definition-versions"
            | "mcp/processes" => true,
            path => path
                .strip_prefix("instances/")
                .is_some_and(|key| !key.contains('/') && names_a_key(key)),
        }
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
    /// Required: a read that does not say whose it is gets refused.
    caller: ForwardedCaller,
}

/// Whose read a forwarded read is; the answering node filters rows by the
/// caller's rights. Not an `Option`: serde reads an absent one as `None`, and
/// a read without a caller is not filtered.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum ForwardedCaller {
    Claims(nanobpmn_engine_core::CallerClaims),
    /// The gate admitted the request as a principal that is no engine caller
    /// (`nano_server_raft::caller::claims_of`).
    NoCaller,
}

impl From<RestCaller> for ForwardedCaller {
    fn from(caller: RestCaller) -> Self {
        caller.map_or(Self::NoCaller, Self::Claims)
    }
}

impl From<ForwardedCaller> for RestCaller {
    fn from(caller: ForwardedCaller) -> Self {
        match caller {
            ForwardedCaller::Claims(claims) => Some(claims),
            ForwardedCaller::NoCaller => None,
        }
    }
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
    CorrelationDefinitions(correlation_peers::DefinitionsRequest),
}

/// Routes the reads of `app` when this node keeps voter read models.
pub(crate) fn wrap(app: axum::Router, server: &ServerImpl) -> axum::Router {
    if server.voter_reads.is_none() {
        return app;
    }
    app.layer(axum::middleware::from_fn_with_state(server.clone(), answer))
}

/// Starts the voter read models. `reads` holds every routed read, each behind
/// [`wrap`]: a peer's reads run through it.
pub(crate) fn start(reads: axum::Router, server: &ServerImpl) {
    if let Some(voter) = &server.voter_reads {
        voter.start(server, reads);
    }
}

async fn answer(State(server): State<ServerImpl>, req: Request, next: Next) -> Response {
    // Only projected reads are forwarded (`answer_forwarded_read`). A forwarded
    // MCP frame is known by its body, which is not read again here.
    let forwarded = req.extensions().get::<Forwarded>().is_some();
    if !forwarded && !is_projected_read(req.method(), req.uri().path()) {
        return next.run(req).await;
    }
    let local = server.voter_stores_current().await;
    match route(local.is_ok(), forwarded) {
        Answer::Local => FROM_VOTER_STORES.scope((), next.run(req)).await,
        Answer::Peer => server.forward_read(req, local.err()).await,
        Answer::Refuse => unavailable(&local.err().unwrap_or_default(), ""),
    }
}

/// Routes one MCP frame that reads projected data: runs `local`, which must
/// take its server from a [`ReadRouted`] when polled, or returns a peer's HTTP
/// response to the same frame, or `503`.
pub(crate) async fn route_frame<T>(
    server: &ServerImpl,
    path: &'static str,
    frame: &serde_json::Value,
    local: impl Future<Output = T>,
) -> Result<T, Box<Response>> {
    // Inside a routed read the choice is made.
    if server.voter_reads.is_none() || FROM_VOTER_STORES.try_with(|()| ()).is_ok() {
        return Ok(local.await);
    }
    let current = server.voter_stores_current().await;
    if route(current.is_ok(), false) == Answer::Local {
        return Ok(FROM_VOTER_STORES.scope((), local).await);
    }
    let mut req = Request::new(Body::from(frame.to_string()));
    *req.method_mut() = Method::POST;
    *req.uri_mut() = axum::http::Uri::from_static(path);
    req.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Err(Box::new(server.forward_read(req, current.err()).await))
}

/// This node's server over every partition's voter store, once they are proven
/// current; `None` when it keeps no voter read models.
pub(crate) async fn current_view(server: &ServerImpl) -> Option<Result<ServerImpl, String>> {
    let view = ReadRouted::new(server.clone()).view?;
    Some(server.voter_stores_current().await.map(|()| view))
}

/// Runs `read` as a routed read this node answers from its voter stores.
#[cfg(test)]
pub(crate) async fn from_voter_stores<F: Future>(read: F) -> F::Output {
    FROM_VOTER_STORES.scope((), read).await
}

fn unavailable(detail: &str, instance: &str) -> Response {
    crate::error_parity::problem_response(StatusCode::SERVICE_UNAVAILABLE, detail, instance, None)
}

impl ServerImpl {
    /// Proves, for this one read, that the stores of all partitions hold
    /// everything committed before it. A proof is never reused: a projection
    /// can stall and a store can be replaced right after it.
    pub(crate) async fn voter_stores_current(&self) -> Result<(), String> {
        let proofs = (0..self.engine.topology().num_partitions)
            .map(|p| Box::pin(self.voter_read_is_current(p, LOCAL_WAIT)));
        futures_util::future::try_join_all(proofs).await.map(|_| ())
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
            caller: nano_server_raft::caller::current().into(),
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
            Ok(PeerRequest::CorrelationDefinitions(asked)) => self
                .answer_correlation_definitions(asked)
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
        let mut req = req
            .body(Body::from(body.clone()))
            .map_err(|e| e.to_string())?;
        // Only reads: a peer never runs a write this way.
        let (method, path) = (req.method(), req.uri().path());
        let mcp_read = *method == Method::POST && crate::mcp::is_projected_read(path, &body);
        if !mcp_read && !is_projected_read(method, path) {
            return Err("not a read of projected data".to_string());
        }
        req.extensions_mut().insert(Forwarded);
        // `router` is inside the security gate, which does not run again: the
        // cluster channel admitted the peer, and the peer names the caller.
        let response = nano_server_raft::caller::ingress(read.caller.into(), router.oneshot(req))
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

    /// A node whose routes answer with the caller they ran as.
    fn node_echoing_the_caller() -> ServerImpl {
        let mut server =
            build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
        let voter = voter_read::VoterReads::new(&server.store, None);
        server.voter_reads = Some(Arc::clone(&voter));
        let echo = || async { axum::Json(nano_server_raft::caller::current()) };
        voter.start(&server, axum::Router::new().fallback(echo));
        server
    }

    fn read_without_a_caller() -> serde_json::Value {
        serde_json::json!({ "read": {
            "method": "GET", "uri": "/v2/jobs/1", "headers": [], "body": "",
        }})
    }

    /// Without its caller a forwarded read would run unfiltered (#4603).
    #[tokio::test]
    async fn a_forwarded_read_that_names_no_caller_state_is_refused() {
        let node = node_echoing_the_caller();
        let absent = read_without_a_caller();
        let mut null = absent.clone();
        null["read"]["caller"] = serde_json::Value::Null;
        for request in [absent, null] {
            let (status, body) = node.answer_read_model_peer(request.clone()).await;
            assert_eq!(status, 400, "{request} was answered: {body}");
        }
    }

    #[tokio::test]
    async fn a_forwarded_read_runs_as_the_caller_it_names_or_as_no_caller() {
        let node = node_echoing_the_caller();
        let ann = nanobpmn_engine_core::CallerClaims::user("ann");
        for caller in [Some(ann), None] {
            let mut request = read_without_a_caller();
            request["read"]["caller"] =
                serde_json::to_value(ForwardedCaller::from(caller.clone())).expect("encodes");
            let (status, body) = node.answer_read_model_peer(request).await;
            assert_eq!(status, 200, "{body}");
            let answer = read_answer(body).expect("an answer");
            let ran_as = axum::body::to_bytes(answer.into_body(), MAX_BODY)
                .await
                .expect("a body");
            let ran_as: RestCaller = serde_json::from_slice(&ran_as).expect("decodes");
            assert_eq!(ran_as, caller);
        }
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
            let node_local =
                path.contains("audit-logs") || path.starts_with("/v2/jobs/statistics/");
            assert!(
                !node_local || !is_projected_read(&method, &path),
                "{method} {path} ({op}) is answered by the node that was asked"
            );
            if !read || node_local || is_projected_read(&method, &path) {
                continue;
            }
            let family = path.split('/').nth(2).unwrap_or_default();
            if !NOT_PROJECTED.contains(&family) && family != "users" {
                unclassified.push(format!("{method} {path} ({op})"));
            }
        }
        assert!(unclassified.is_empty(), "{unclassified:#?}");
    }

    /// The console reads of projected data are routed; the rest of the console
    /// API is about the asked node or its files. A new read fails this until it
    /// is classified.
    #[cfg(feature = "console")]
    #[test]
    fn every_console_read_is_routed_or_known_to_be_about_this_node() {
        const ROUTED: [&str; 4] = [
            "/instances",
            "/instances/{key}",
            "/process-definition-versions",
            "/process-definitions",
        ];
        /// Path prefixes: this node's or the cluster's state, traces kept in
        /// memory, and workspace files.
        const HERE: [&str; 12] = [
            "/cluster/",
            "/config/",
            "/extensions",
            "/lib",
            "/metrics",
            "/models",
            "/projects",
            "/server/",
            "/topology",
            "/traces",
            "/worker-sdk",
            "/workers",
        ];
        let spec: serde_yaml::Value =
            serde_yaml::from_str(include_str!("../../spec-console/console-api.yaml"))
                .expect("the spec parses");
        let mut routed = Vec::new();
        let mut unclassified = Vec::new();
        for (path, ops) in spec["paths"].as_mapping().expect("paths") {
            let path = path.as_str().expect("a path");
            let url = format!("/console/api{path}").replace("{key}", "2251799813685249");
            for method in [Method::POST, Method::PUT, Method::DELETE] {
                assert!(!is_projected_read(&method, &url), "{method} {path}");
            }
            if ops.get("get").is_none() {
                continue;
            }
            if is_projected_read(&Method::GET, &url) {
                routed.push(path.to_string());
            } else if !HERE.iter().any(|p| path.starts_with(p)) {
                unclassified.push(path.to_string());
            }
        }
        routed.sort();
        assert_eq!(routed, ROUTED);
        assert!(unclassified.is_empty(), "{unclassified:#?}");
        assert!(is_projected_read(
            &Method::GET,
            "/console/api/mcp/processes"
        ));
        assert!(!is_projected_read(
            &Method::GET,
            "/console/api/instances/abc"
        ));
    }

    /// A peer runs one MCP frame that reads, never one that could write.
    #[tokio::test]
    async fn a_peer_runs_no_mcp_request_that_could_write() {
        let node = node_echoing_the_caller();
        let call = |name: &str| {
            serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": name, "arguments": {} },
            })
        };
        let read = call("getProcessInstance");
        let write = call("createProcessInstance");
        let mut notification = read.clone();
        notification.as_object_mut().expect("a frame").remove("id");
        for (path, frame, status) in [
            ("/mcp/cluster", read.clone(), 200),
            ("/mcp/cluster", write.clone(), 503),
            ("/mcp/cluster", serde_json::json!([read, write]), 503),
            ("/mcp/cluster", notification, 503),
            // Starts an instance.
            ("/mcp/processes", call("start_1"), 503),
        ] {
            let request = serde_json::json!({ "read": {
                "method": "POST", "uri": path, "headers": [],
                "body": BASE64.encode(frame.to_string()), "caller": "noCaller",
            }});
            let (got, body) = node.answer_read_model_peer(request).await;
            assert_eq!(got, status, "{path} {frame}: {body}");
        }
    }

    /// The router decodes a path parameter and answers `HEAD` with the `GET`
    /// route, so each spelling of one read is routed the same way.
    #[test]
    fn every_spelling_of_a_read_is_routed_the_same() {
        for path in [
            "/v2/variables/2251799813685249",
            "/v2/variables/%32251799813685249",
            "/v2/process-instances/22517998136852%34%39/call-hierarchy",
            "/v2/decision-instances/2251799813685249-1",
            "/v2/decision-instances/2251799813685249%2D1",
            "/v2/decision-instances/%32251799813685249%2d1",
        ] {
            assert!(is_projected_read(&Method::GET, path), "GET {path}");
            assert!(is_projected_read(&Method::HEAD, path), "HEAD {path}");
            assert!(!is_projected_read(&Method::PATCH, path), "PATCH {path}");
        }
        let statistics = "/v2/process-definitions/statistics/process-instances";
        assert!(is_projected_read(&Method::HEAD, statistics));
        // Decoded, these are not keys.
        for key in ["%61bc", "1%2F2", "%zz1", "%"] {
            let path = format!("/v2/variables/{key}");
            assert!(!is_projected_read(&Method::GET, &path), "{path}");
        }
    }

    #[test]
    fn only_reads_of_projected_data_are_routed() {
        let key = (2u64 << nanobpmn_engine_core::LOCAL_BITS) | 7;
        let get = |path: String| is_projected_read(&Method::GET, &path);
        let post = |path: String| is_projected_read(&Method::POST, &path);
        for resource in ["process-definitions", "decision-definitions"] {
            assert!(get(format!("/v2/{resource}/{key}")));
            assert!(get(format!("/v2/{resource}/{key}/xml")));
        }
        for path in ["forms/K", "resources/K", "resources/K/content/binary"] {
            assert!(get(format!("/v2/{}", path.replace('K', &key.to_string()))));
        }
        assert!(get(format!("/v2/process-definitions/{key}/form")));
        assert!(post("/v2/resources/search".into()));
        assert!(!post(format!("/v2/resources/{key}/deletion")));
        assert!(get(format!("/v2/agent-instances/{key}")));
        assert!(post("/v2/agent-instances/search".into()));
        assert!(post(format!("/v2/agent-instances/{key}/history/search")));
        // An instance's parents and root can be on other partitions.
        assert!(get(format!("/v2/process-instances/{key}")));
        assert!(get(format!("/v2/process-instances/{key}/call-hierarchy")));
        assert!(get(format!("/v2/variables/{key}")));
        assert!(get(format!("/v2/decision-instances/{key}-1")));
        assert!(get(format!(
            "/v2/process-instances/{key}/statistics/element-instances"
        )));
        assert!(post(format!("/v2/user-tasks/{key}/variables/search")));
        assert!(post("/v2/process-instances/search".into()));
        assert!(post("/v2/jobs/search".into()));
        assert!(post(format!(
            "/v2/process-definitions/{key}/statistics/element-instances"
        )));
        // Writes and data that is not projected per partition stay put.
        assert!(!post("/v2/process-instances".into()));
        assert!(!post(format!("/v2/process-instances/{key}/cancellation")));
        // A refused command is audited on the node that refused it only.
        assert!(!get(format!("/v2/audit-logs/{key}")));
        assert!(!post("/v2/audit-logs/search".into()));
        assert!(!post(format!("/v2/user-tasks/{key}/audit-logs/search")));
        // Completions, failures and errors of jobs are counted in memory by
        // the node that handled them: a peer has other numbers, or none.
        assert!(!get("/v2/jobs/statistics/global".into()));
        for statistic in ["by-types", "by-workers", "time-series", "errors"] {
            assert!(!post(format!("/v2/jobs/statistics/{statistic}")));
        }
        assert!(!post("/v2/users/search".into()));
        assert!(!get("/v2/topology".into()));
        assert!(!get("/v2/process-instances/abc".into()));
    }
}
