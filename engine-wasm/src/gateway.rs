//! The transport-free REST driver ABI (#992):
//! `handle(method, path, headers, body) -> { status, headers, body }`.
//!
//! One entry point lets a consumer (e.g. the Camunda JS SDK's in-process
//! transport) drive the in-browser [`TestEngine`] exactly as it would drive the
//! gateway over HTTP, with no per-method glue:
//!
//! * **reads** are answered by the shared `nanobpmn-search` layer (the gateway
//!   core the server serves its REST reads from);
//! * **writes / clock** apply the engine-core [`Command`]s the `TestEngine`
//!   methods already apply, and shape the spec's response model.
//!
//! The route table [`ROUTES`] is keyed by the spec's `operationId`; the
//! `routes_match_the_spec` drift guard (tests below) checks every entry's method,
//! path template and success status against `spec/*.yaml`, so a route cannot
//! drift from the contract it claims to serve.
//!
//! Every rejection is an RFC 9457 ProblemDetail. An engine rejection takes its
//! status, title and detail from the ONE shared mapping,
//! [`EngineError::problem`](nanobpmn_engine_core::EngineError::problem) — there is
//! no per-endpoint catch-all to 500.

use std::collections::BTreeMap;

use nanobpmn_engine_core::{
    bpmn::parse_bpmn, form_id_of, Command, DeploymentBundle, EngineError, Event, FormResource,
    GenericResource, JobActivationOptions, ProblemKind, UserTaskChangeset, Value,
};
use nanobpmn_request_diagnostics::{
    decode_title, is_untagged_mismatch, json_syntax_detail, one_of_required_detail, public_detail,
    sanitize_detail, BAD_REQUEST_TITLE, METHOD_NOT_ALLOWED_TITLE, ROUTE_NOT_FOUND_TITLE,
};
use nanobpmn_search::{models, types};
use serde::Serialize;

use super::{json_to_value, TestEngine};

mod documents;
use documents::DocumentOp;

/// One served operation. The variant is the dispatch key; the spec identity
/// (method, path, operationId, success status) lives in [`ROUTES`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    CreateDeployment,
    CreateProcessInstance,
    CancelProcessInstance,
    ActivateJobs,
    CompleteJob,
    FailJob,
    ThrowJobError,
    CreateElementInstanceVariables,
    BroadcastSignal,
    EvaluateDecision,
    CompleteUserTask,
    AssignUserTask,
    UnassignUserTask,
    UpdateUserTask,
    PinClock,
    GetFormByKey,
    GetResource,
    GetAgentInstance,
    SearchUserTasks,
    SearchProcessInstances,
    SearchVariables,
    SearchIncidents,
    SearchAgentInstances,
    SearchAgentInstanceHistory,
    /// An identity operation (#2702), served by [`TestEngine::identity_op`].
    Identity(IdentityOp),
    /// A `/documents` operation (#3200), served by `TestEngine::document_op`
    /// (it answers its own status and media type).
    Document(DocumentOp),
}

/// The identity operations the in-browser engine serves (#2702): the
/// management subset the conformance suite drives. The server serves every
/// identity operation through the same `nanobpmn_search::identity` core.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdentityOp {
    CreateUser,
    SearchUsers,
    GetUser,
    UpdateUser,
    DeleteUser,
    CreateGroup,
    SearchGroups,
    GetGroup,
    AssignUserToGroup,
    UnassignUserFromGroup,
    SearchUsersForGroup,
    SearchRolesForGroup,
    CreateRole,
    SearchRoles,
    GetRole,
    DeleteRole,
    AssignRoleToGroup,
    CreateTenant,
    SearchTenants,
    GetTenant,
    AssignUserToTenant,
    CreateMappingRule,
    SearchMappingRule,
    GetMappingRule,
    CreateAuthorization,
    SearchAuthorizations,
    GetAuthorization,
    DeleteAuthorization,
}

/// A route: the spec operation an [`Op`] serves.
#[derive(Debug)]
pub(crate) struct Route {
    /// Upper-case HTTP method.
    pub method: &'static str,
    /// The spec path template (without the `/v2` server prefix).
    pub path: &'static str,
    /// The spec `operationId` (the drift guard's join key into the spec).
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "read by the spec drift guard (tests)")
    )]
    pub operation_id: &'static str,
    /// The spec's success status for the operation.
    pub status: u16,
    /// The spec's request body, which decides the `Content-Type` check.
    pub body: BodyKind,
    pub op: Op,
}

/// The request body an operation takes, as the spec declares it (checked by
/// the `routes_match_the_spec` drift guard). It selects the native gateway's
/// extractor and therefore its `Content-Type` rule (#2020):
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BodyKind {
    /// No request body: the content type is never inspected.
    None,
    /// `requestBody` not `required` (`OptionalJson`): an empty body is "no
    /// body"; a non-empty one needs a JSON content type.
    OptionalJson,
    /// `required: true` JSON (`Json<T>`): a JSON content type is always needed.
    RequiredJson,
    /// `multipart/form-data` (`Multipart`): the boundary is checked by the
    /// multipart parser itself (400 when missing).
    Multipart,
}

const fn route(
    method: &'static str,
    path: &'static str,
    operation_id: &'static str,
    status: u16,
    body: BodyKind,
    op: Op,
) -> Route {
    Route {
        method,
        path,
        operation_id,
        status,
        body,
        op,
    }
}

/// The served operations. Checked against `spec/*.yaml` by the drift guard.
pub(crate) const ROUTES: &[Route] = &[
    route(
        "POST",
        "/users",
        "createUser",
        201,
        BodyKind::RequiredJson,
        Op::Identity(IdentityOp::CreateUser),
    ),
    route(
        "POST",
        "/users/search",
        "searchUsers",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchUsers),
    ),
    route(
        "GET",
        "/users/{username}",
        "getUser",
        200,
        BodyKind::None,
        Op::Identity(IdentityOp::GetUser),
    ),
    route(
        "PUT",
        "/users/{username}",
        "updateUser",
        200,
        BodyKind::RequiredJson,
        Op::Identity(IdentityOp::UpdateUser),
    ),
    route(
        "DELETE",
        "/users/{username}",
        "deleteUser",
        204,
        BodyKind::None,
        Op::Identity(IdentityOp::DeleteUser),
    ),
    route(
        "POST",
        "/groups",
        "createGroup",
        201,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::CreateGroup),
    ),
    route(
        "POST",
        "/groups/search",
        "searchGroups",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchGroups),
    ),
    route(
        "GET",
        "/groups/{groupId}",
        "getGroup",
        200,
        BodyKind::None,
        Op::Identity(IdentityOp::GetGroup),
    ),
    route(
        "PUT",
        "/groups/{groupId}/users/{username}",
        "assignUserToGroup",
        204,
        BodyKind::None,
        Op::Identity(IdentityOp::AssignUserToGroup),
    ),
    route(
        "DELETE",
        "/groups/{groupId}/users/{username}",
        "unassignUserFromGroup",
        204,
        BodyKind::None,
        Op::Identity(IdentityOp::UnassignUserFromGroup),
    ),
    route(
        "POST",
        "/groups/{groupId}/users/search",
        "searchUsersForGroup",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchUsersForGroup),
    ),
    route(
        "POST",
        "/groups/{groupId}/roles/search",
        "searchRolesForGroup",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchRolesForGroup),
    ),
    route(
        "POST",
        "/roles",
        "createRole",
        201,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::CreateRole),
    ),
    route(
        "POST",
        "/roles/search",
        "searchRoles",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchRoles),
    ),
    route(
        "GET",
        "/roles/{roleId}",
        "getRole",
        200,
        BodyKind::None,
        Op::Identity(IdentityOp::GetRole),
    ),
    route(
        "DELETE",
        "/roles/{roleId}",
        "deleteRole",
        204,
        BodyKind::None,
        Op::Identity(IdentityOp::DeleteRole),
    ),
    route(
        "PUT",
        "/roles/{roleId}/groups/{groupId}",
        "assignRoleToGroup",
        204,
        BodyKind::None,
        Op::Identity(IdentityOp::AssignRoleToGroup),
    ),
    route(
        "POST",
        "/tenants",
        "createTenant",
        201,
        BodyKind::RequiredJson,
        Op::Identity(IdentityOp::CreateTenant),
    ),
    route(
        "POST",
        "/tenants/search",
        "searchTenants",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchTenants),
    ),
    route(
        "GET",
        "/tenants/{tenantId}",
        "getTenant",
        200,
        BodyKind::None,
        Op::Identity(IdentityOp::GetTenant),
    ),
    route(
        "PUT",
        "/tenants/{tenantId}/users/{username}",
        "assignUserToTenant",
        204,
        BodyKind::None,
        Op::Identity(IdentityOp::AssignUserToTenant),
    ),
    route(
        "POST",
        "/mapping-rules",
        "createMappingRule",
        201,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::CreateMappingRule),
    ),
    route(
        "POST",
        "/mapping-rules/search",
        "searchMappingRule",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchMappingRule),
    ),
    route(
        "GET",
        "/mapping-rules/{mappingRuleId}",
        "getMappingRule",
        200,
        BodyKind::None,
        Op::Identity(IdentityOp::GetMappingRule),
    ),
    route(
        "POST",
        "/authorizations",
        "createAuthorization",
        201,
        BodyKind::RequiredJson,
        Op::Identity(IdentityOp::CreateAuthorization),
    ),
    route(
        "POST",
        "/authorizations/search",
        "searchAuthorizations",
        200,
        BodyKind::OptionalJson,
        Op::Identity(IdentityOp::SearchAuthorizations),
    ),
    route(
        "GET",
        "/authorizations/{authorizationKey}",
        "getAuthorization",
        200,
        BodyKind::None,
        Op::Identity(IdentityOp::GetAuthorization),
    ),
    route(
        "DELETE",
        "/authorizations/{authorizationKey}",
        "deleteAuthorization",
        204,
        BodyKind::None,
        Op::Identity(IdentityOp::DeleteAuthorization),
    ),
    route(
        "POST",
        "/documents",
        "createDocument",
        201,
        BodyKind::Multipart,
        Op::Document(DocumentOp::Create),
    ),
    route(
        "POST",
        "/documents/batch",
        "createDocuments",
        201,
        BodyKind::Multipart,
        Op::Document(DocumentOp::CreateBatch),
    ),
    route(
        "GET",
        "/documents/{documentId}",
        "getDocument",
        200,
        BodyKind::None,
        Op::Document(DocumentOp::Get),
    ),
    route(
        "DELETE",
        "/documents/{documentId}",
        "deleteDocument",
        204,
        BodyKind::None,
        Op::Document(DocumentOp::Delete),
    ),
    route(
        "POST",
        "/documents/{documentId}/links",
        "createDocumentLink",
        201,
        BodyKind::RequiredJson,
        Op::Document(DocumentOp::CreateLink),
    ),
    route(
        "POST",
        "/deployments",
        "createDeployment",
        200,
        BodyKind::Multipart,
        Op::CreateDeployment,
    ),
    route(
        "POST",
        "/process-instances",
        "createProcessInstance",
        200,
        BodyKind::RequiredJson,
        Op::CreateProcessInstance,
    ),
    route(
        "POST",
        "/process-instances/{processInstanceKey}/cancellation",
        "cancelProcessInstance",
        204,
        BodyKind::OptionalJson,
        Op::CancelProcessInstance,
    ),
    route(
        "POST",
        "/jobs/activation",
        "activateJobs",
        200,
        BodyKind::RequiredJson,
        Op::ActivateJobs,
    ),
    route(
        "POST",
        "/jobs/{jobKey}/completion",
        "completeJob",
        204,
        BodyKind::OptionalJson,
        Op::CompleteJob,
    ),
    route(
        "POST",
        "/jobs/{jobKey}/failure",
        "failJob",
        204,
        BodyKind::OptionalJson,
        Op::FailJob,
    ),
    route(
        "POST",
        "/jobs/{jobKey}/error",
        "throwJobError",
        204,
        BodyKind::RequiredJson,
        Op::ThrowJobError,
    ),
    route(
        "PUT",
        "/element-instances/{elementInstanceKey}/variables",
        "createElementInstanceVariables",
        204,
        BodyKind::RequiredJson,
        Op::CreateElementInstanceVariables,
    ),
    route(
        "POST",
        "/signals/broadcast",
        "broadcastSignal",
        200,
        BodyKind::RequiredJson,
        Op::BroadcastSignal,
    ),
    route(
        "POST",
        "/decision-definitions/evaluation",
        "evaluateDecision",
        200,
        BodyKind::RequiredJson,
        Op::EvaluateDecision,
    ),
    route(
        "POST",
        "/user-tasks/{userTaskKey}/completion",
        "completeUserTask",
        204,
        BodyKind::OptionalJson,
        Op::CompleteUserTask,
    ),
    route(
        "POST",
        "/user-tasks/{userTaskKey}/assignment",
        "assignUserTask",
        204,
        BodyKind::RequiredJson,
        Op::AssignUserTask,
    ),
    route(
        "DELETE",
        "/user-tasks/{userTaskKey}/assignee",
        "unassignUserTask",
        204,
        BodyKind::None,
        Op::UnassignUserTask,
    ),
    route(
        "PATCH",
        "/user-tasks/{userTaskKey}",
        "updateUserTask",
        204,
        BodyKind::OptionalJson,
        Op::UpdateUserTask,
    ),
    route(
        "PUT",
        "/clock",
        "pinClock",
        204,
        BodyKind::RequiredJson,
        Op::PinClock,
    ),
    route(
        "GET",
        "/forms/{formKey}",
        "getFormByKey",
        200,
        BodyKind::None,
        Op::GetFormByKey,
    ),
    route(
        "GET",
        "/resources/{resourceKey}",
        "getResource",
        200,
        BodyKind::None,
        Op::GetResource,
    ),
    route(
        "GET",
        "/agent-instances/{agentInstanceKey}",
        "getAgentInstance",
        200,
        BodyKind::None,
        Op::GetAgentInstance,
    ),
    route(
        "POST",
        "/user-tasks/search",
        "searchUserTasks",
        200,
        BodyKind::OptionalJson,
        Op::SearchUserTasks,
    ),
    route(
        "POST",
        "/process-instances/search",
        "searchProcessInstances",
        200,
        BodyKind::OptionalJson,
        Op::SearchProcessInstances,
    ),
    route(
        "POST",
        "/variables/search",
        "searchVariables",
        200,
        BodyKind::OptionalJson,
        Op::SearchVariables,
    ),
    route(
        "POST",
        "/incidents/search",
        "searchIncidents",
        200,
        BodyKind::OptionalJson,
        Op::SearchIncidents,
    ),
    route(
        "POST",
        "/agent-instances/search",
        "searchAgentInstances",
        200,
        BodyKind::OptionalJson,
        Op::SearchAgentInstances,
    ),
    route(
        "POST",
        "/agent-instances/{agentInstanceKey}/history/search",
        "searchAgentInstanceHistory",
        200,
        BodyKind::OptionalJson,
        Op::SearchAgentInstanceHistory,
    ),
];

/// A transport-free HTTP response.
#[derive(Debug, Serialize)]
pub(crate) struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

/// A successful answer: status, media type (`None`: no body) and body.
pub(crate) struct Reply {
    status: u16,
    /// A download's `Content-Disposition` (the native `content_response`).
    content_disposition: Option<String>,
    content_type: Option<String>,
    body: String,
}

impl Reply {
    fn into_response(self) -> HttpResponse {
        let mut headers = BTreeMap::new();
        if let Some(ct) = self.content_type {
            headers.insert("content-type".to_string(), ct);
        }
        if let Some(cd) = self.content_disposition {
            headers.insert("content-disposition".to_string(), cd);
        }
        HttpResponse {
            status: self.status,
            headers,
            body: self.body,
        }
    }

    fn json(status: u16, body: String) -> Self {
        Reply {
            status,
            content_disposition: None,
            content_type: Some("application/json".to_string()),
            body,
        }
    }
}

/// A rejection, rendered as an RFC 9457 ProblemDetail.
#[derive(Debug)]
pub(crate) struct Problem {
    status: u16,
    title: String,
    detail: String,
    /// The body failed to decode because it matched no variant of a `oneOf`
    /// (untagged enum). Only these get the missing-selector rewrite, as on
    /// the native middleware (#2102).
    untagged_mismatch: bool,
}

impl Problem {
    /// A rejection of the given Zeebe class (status + title derived from it).
    fn of(kind: ProblemKind, detail: impl Into<String>) -> Self {
        Problem {
            status: kind.status(),
            title: kind.title().to_string(),
            detail: detail.into(),
            untagged_mismatch: false,
        }
    }

    /// A defect in the driver itself (500), never an engine rejection.
    fn internal(detail: impl Into<String>) -> Self {
        Problem {
            status: 500,
            title: "INTERNAL".to_string(),
            detail: detail.into(),
            untagged_mismatch: false,
        }
    }

    /// An unreadable request (a query value that does not convert), titled
    /// `Bad Request` as native's query extractor rejection is (#2102).
    fn bad_request(detail: impl Into<String>) -> Self {
        Problem {
            status: 400,
            title: BAD_REQUEST_TITLE.to_string(),
            detail: detail.into(),
            untagged_mismatch: false,
        }
    }

    /// A request body that could not be decoded, titled from the raw
    /// diagnostic as the native error-parity layer titles it (`Bad Request`,
    /// or `INVALID_ARGUMENT` for a missing field, #2102).
    fn decode(raw: &str, detail: impl Into<String>) -> Self {
        Problem {
            status: 400,
            title: decode_title(raw).to_string(),
            detail: detail.into(),
            untagged_mismatch: is_untagged_mismatch(raw),
        }
    }

    /// Malformed request data (400 `INVALID_ARGUMENT`).
    fn invalid(detail: impl Into<String>) -> Self {
        Self::of(ProblemKind::InvalidArgument, detail)
    }
}

impl From<EngineError> for Problem {
    /// The ONE engine-error mapping, shared with the server (#1937).
    fn from(e: EngineError) -> Self {
        let p = e.problem();
        Problem {
            status: p.status,
            title: p.title.to_string(),
            detail: p.detail,
            untagged_mismatch: false,
        }
    }
}

type Handled = Result<Option<String>, Problem>;

// Test-only fault injection: the next engine command the driver applies is
// rejected with this error instead. Lets the problem-mapping test drive a
// rejection class the in-memory engine cannot produce on its own (503
// `UNAVAILABLE` — off-heap state, #1388) through the real `handle()` path.
#[cfg(test)]
thread_local! {
    pub(crate) static INJECTED_FAULT: std::cell::RefCell<Option<EngineError>> =
        const { std::cell::RefCell::new(None) };
}

/// A parsed request target: the path (without `/v2` and query) and the query
/// parameters.
struct Target<'a> {
    path: &'a str,
    /// Form-decoded query parameters, or the 400 for a malformed escape.
    query: Result<BTreeMap<String, String>, Problem>,
}

/// Why a percent-decode failed.
enum DecodeError {
    BadEscape,
    NotUtf8,
}

/// Decodes the `%XX` escapes of `raw`, and `+` as a space when
/// `plus_is_space` (form encoding; a path keeps a literal `+`). The one
/// percent-decoder of both the query and the path captures.
fn percent_decode_with(raw: &str, plus_is_space: bool) -> Result<String, DecodeError> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' if plus_is_space => out.push(b' '),
            b'%' => {
                let byte = bytes
                    .get(i + 1..i + 3)
                    .filter(|h| h.iter().all(u8::is_ascii_hexdigit))
                    .and_then(|h| std::str::from_utf8(h).ok())
                    .and_then(|h| u8::from_str_radix(h, 16).ok())
                    .ok_or(DecodeError::BadEscape)?;
                out.push(byte);
                i += 2;
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8(out).map_err(|_| DecodeError::NotUtf8)
}

/// Decode one `application/x-www-form-urlencoded` component: `+` is a space
/// and `%XX` a byte; a malformed escape or non-UTF-8 result is a 400.
fn form_decode(raw: &str) -> Result<String, Problem> {
    percent_decode_with(raw, true).map_err(|e| match e {
        DecodeError::BadEscape => {
            Problem::bad_request(format!("invalid percent-escape in query: {raw:?}"))
        }
        DecodeError::NotUtf8 => {
            Problem::bad_request(format!("query component is not UTF-8: {raw:?}"))
        }
    })
}

fn split_target(raw: &str) -> Target<'_> {
    let (path, query) = raw.split_once('?').unwrap_or((raw, ""));
    let path = path.strip_prefix("/v2").unwrap_or(path);
    let path = if path.len() > 1 {
        path.trim_end_matches('/')
    } else {
        path
    };
    let query = query
        .split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            Ok((form_decode(k)?, form_decode(v)?))
        })
        .collect::<Result<_, Problem>>();
    Target { path, query }
}

/// Match `path` against a route template, returning the `{param}` captures in
/// order, or `None` when it does not match.
fn match_template(template: &str, path: &str) -> Option<Vec<String>> {
    let t: Vec<&str> = template.trim_start_matches('/').split('/').collect();
    let p: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    if t.len() != p.len() {
        return None;
    }
    let mut params = Vec::new();
    for (ts, ps) in t.iter().zip(p.iter()) {
        if ts.starts_with('{') && ts.ends_with('}') {
            if ps.is_empty() {
                return None;
            }
            params.push(percent_decode(ps));
        } else if ts != ps {
            return None;
        }
    }
    Some(params)
}

/// A path segment with its `%XX` escapes decoded, as the server's router
/// decodes captures (so `/users/alice%40example.com` finds `alice@example.com`
/// on both transports). A literal `+` stays a `+` (paths are not form
/// encoded); a malformed escape, or one decoding to invalid UTF-8, leaves the
/// segment as sent.
fn percent_decode(segment: &str) -> String {
    percent_decode_with(segment, false).unwrap_or_else(|_| segment.to_string())
}

/// Resolve `(method, path)` to a route. A path served under a different method
/// is a 405; an unknown path a 404.
fn resolve(method: &str, path: &str) -> Result<(&'static Route, Vec<String>), Problem> {
    // Prefer literal segments over `{param}` captures (`/user-tasks/search`
    // must not resolve as `/user-tasks/{userTaskKey}`): the most literal
    // segments win.
    let literal = |r: &Route| r.path.split('/').filter(|s| !s.starts_with('{')).count();
    let mut candidates: Vec<(&'static Route, Vec<String>)> = ROUTES
        .iter()
        .filter_map(|r| match_template(r.path, path).map(|p| (r, p)))
        .collect();
    candidates.sort_by_key(|(r, _)| std::cmp::Reverse(literal(r)));
    let best = candidates.first().map(|(r, _)| literal(r));
    let mut path_known = false;
    for (r, params) in candidates {
        if Some(literal(r)) != best {
            break;
        }
        path_known = true;
        if r.method.eq_ignore_ascii_case(method) {
            return Ok((r, params));
        }
    }
    if path_known {
        return Err(Problem {
            status: 405,
            title: METHOD_NOT_ALLOWED_TITLE.to_string(),
            detail: format!("{method} is not supported on {path}"),
            untagged_mismatch: false,
        });
    }
    // An HTTP-layer route miss, titled as native titles it (`Not Found`),
    // unlike a domain `NOT_FOUND` from a handler (#2102).
    Err(Problem {
        status: 404,
        title: ROUTE_NOT_FOUND_TITLE.to_string(),
        detail: format!("no operation is served at {method} {path} by the in-browser engine"),
        untagged_mismatch: false,
    })
}

/// The detail of the native gateway's 415 as production serves it: axum's
/// `Json` rejection normalized by the server's `error_parity` layer, so both
/// transports explain it identically (#2020, #2158).
pub(crate) const UNSUPPORTED_MEDIA_TYPE_DETAIL: &str =
    "Content-Type is not supported; expected 'application/json'.";

/// The native gateway's `Content-Type` rule for a route's body (#2020),
/// applied before dispatch so a rejected request executes nothing. A JSON body
/// needs `application/json` or an `application/*+json` type — axum's `Json`
/// extractor rule, evaluated with the same `mime` parser; an optional body that
/// is empty skips the check, exactly as `OptionalJson` does.
fn media_type(
    kind: BodyKind,
    headers: &BTreeMap<String, String>,
    raw: &str,
) -> Result<(), Problem> {
    let needs_json = match kind {
        BodyKind::None | BodyKind::Multipart => false,
        BodyKind::OptionalJson => !raw.is_empty(),
        BodyKind::RequiredJson => true,
    };
    if !needs_json || is_json_content_type(header(headers, "content-type")) {
        return Ok(());
    }
    Err(Problem {
        status: 415,
        title: "Unsupported Media Type".to_string(),
        detail: UNSUPPORTED_MEDIA_TYPE_DETAIL.to_string(),
        untagged_mismatch: false,
    })
}

/// axum's `json_content_type`: `application/json` or `application/*+json`.
fn is_json_content_type(content_type: Option<&str>) -> bool {
    content_type
        .and_then(|ct| ct.parse::<mime::Mime>().ok())
        .is_some_and(|m| {
            m.type_() == "application"
                && (m.subtype() == "json" || m.suffix().is_some_and(|s| s == "json"))
        })
}

/// Case-insensitive header lookup over the request's header map.
fn header<'a>(headers: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// axum's `InvalidBoundary` multipart rejection text: the native gateway's
/// answer to a deployment without a usable multipart boundary (#2034).
const INVALID_BOUNDARY_REJECTION: &str = "Invalid `boundary` for `multipart/form-data` request";

/// Parse a JSON request body into the generated model with the gateway's
/// strict decoder (an undefined property is rejected, never ignored) and the
/// generated validation. `Ok(None)` for an absent (zero-byte / `null`) body.
fn body<T>(raw: &str) -> Result<Option<T>, Problem>
where
    T: serde::de::DeserializeOwned + Serialize + nanobpmn_search::validator::Validate,
{
    // A body that is not JSON at all is rejected with the serde syntax
    // diagnostic, as the served native gateway answers it: axum's `Json`
    // extractor prefix is stripped by `error_parity` (#2034, #2158). Only
    // a zero-byte body is absent, as in native `OptionalJson`: whitespace is a
    // syntax error, never an absent body that lets the command through.
    let syntax = serde_json::from_str::<serde_json::Value>(raw).err();
    if let Some(detail) = json_syntax_detail(raw, syntax.map(|e| e.to_string()).as_deref()) {
        return Err(Problem::decode(&detail, detail.clone()));
    }
    // The decoder's diagnostic becomes the public detail through the ONE
    // formatter the gateway's error-parity layer uses (#2173).
    let parsed = nanobpmn_search::strict::decode_strict::<T>(raw.as_bytes())
        .map_err(|e| Problem::decode(&e, public_detail(&e)))?;
    // The in-browser engine has no audit-record execution path, so a caller's
    // `operationReference` would be silently lost. Reject it on every route,
    // before any mutation, rather than accept-and-drop.
    if let Ok(serde_json::Value::Object(m)) = serde_json::from_str::<serde_json::Value>(raw) {
        if m.contains_key("operationReference") {
            return Err(Problem::invalid(
                "operationReference is not supported by the in-browser engine",
            ));
        }
    }
    if let Some(v) = &parsed {
        v.validate()
            .map_err(|e| Problem::invalid(format!("invalid request body: {e}")))?;
    }
    Ok(parsed)
}

/// A user-task `action` cannot be carried by the engine command, so a
/// non-null one is rejected before mutation rather than silently dropped.
fn reject_action(action: Option<String>) -> Result<(), Problem> {
    match action {
        Some(_) => Err(Problem::invalid(
            "`action` is not supported by the in-browser engine",
        )),
        None => Ok(()),
    }
}

/// A required request body.
fn required_body<T>(raw: &str) -> Result<T, Problem>
where
    T: serde::de::DeserializeOwned + Serialize + nanobpmn_search::validator::Validate,
{
    body(raw)?
        .ok_or_else(|| Problem::decode("request body is required", "request body is required"))
}

/// A path key (`{jobKey}`, `{userTaskKey}`, …): a positive decimal key.
fn path_key(name: &str, raw: &str) -> Result<u64, Problem> {
    raw.parse::<u64>()
        .ok()
        .filter(|k| *k > 0)
        .ok_or_else(|| Problem::invalid(format!("{name} {raw:?} is not a valid key")))
}

/// Engine variables from a REST `Object` map.
fn variables(
    map: Option<&std::collections::HashMap<String, types::Object>>,
) -> BTreeMap<String, Value> {
    map.map(|m| {
        m.iter()
            .map(|(k, v)| (k.clone(), json_to_value(&v.0)))
            .collect()
    })
    .unwrap_or_default()
}

/// Resolve the canonical `jobLeaseToken` / deprecated `leaseToken` pair the
/// way the gateway's `resolve_lease_token` does: prefer the canonical name,
/// fall back to the legacy one, and reject both-present-but-different with a
/// 400 BEFORE any command runs.
fn lease_token(
    canonical: Option<String>,
    legacy: Option<String>,
) -> Result<Option<String>, Problem> {
    match (canonical, legacy) {
        (Some(c), Some(l)) if c != l => Err(Problem::invalid(
            "jobLeaseToken and leaseToken were both supplied with different values",
        )),
        (Some(c), _) => Ok(Some(c)),
        (None, l) => Ok(l),
    }
}

/// A `Nullable` optional: absent and explicit `null` both read as `None`.
fn present<T: Clone>(v: Option<&types::Nullable<T>>) -> Option<T> {
    match v {
        Some(types::Nullable::Present(t)) => Some(t.clone()),
        _ => None,
    }
}

/// Serialise a success body.
fn ok_json<T: Serialize>(value: &T) -> Handled {
    serde_json::to_string(value)
        .map(Some)
        .map_err(|e| Problem::internal(format!("serialize error: {e}")))
}

/// A `nanobpmn_search` lookup as a response: 200 / 404 / 400 with the shared
/// layer's own problem title and detail.
fn lookup<T: Serialize>(l: nanobpmn_search::get::Lookup<T>) -> Handled {
    use nanobpmn_search::get::Lookup;
    match l {
        Lookup::Found(v) => ok_json(&v),
        Lookup::NotFound { title, detail } => Err(Problem {
            status: 404,
            title: title.to_string(),
            detail,
            untagged_mismatch: false,
        }),
        Lookup::Invalid { title, detail } => Err(Problem {
            status: 400,
            title: title.to_string(),
            detail,
            untagged_mismatch: false,
        }),
    }
}

/// A `oneOf` body that failed to decode while carrying none of its
/// variant-selecting fields gets Camunda's "at least one of" detail, through
/// the table and wording the native error-parity layer uses (#2102).
fn one_of_required(p: Problem, method: &str, path: &str, raw: &str) -> Problem {
    if p.status != 400 || !p.untagged_mismatch {
        return p;
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return p;
    };
    match one_of_required_detail(method, path, |f| {
        value
            .as_object()
            .is_some_and(|o| o.get(f).is_some_and(|v| !v.is_null()))
    }) {
        Some(detail) => Problem {
            status: 400,
            title: BAD_REQUEST_TITLE.to_string(),
            detail,
            untagged_mismatch: false,
        },
        None => p,
    }
}

/// Parse a `*SearchQuery` body for the shared search pipeline.
fn search<T>(raw: &str) -> Result<Option<T>, Problem>
where
    T: serde::de::DeserializeOwned + Serialize + nanobpmn_search::validator::Validate,
{
    use nanobpmn_search::SearchQueryError;
    nanobpmn_search::parse_search_query::<T>(raw).map_err(|e| match e {
        SearchQueryError::Decode(d) => Problem::decode(&d, public_detail(&d)),
        SearchQueryError::Invalid(_) => Problem::invalid(e.to_string()),
    })
}

/// A shared-layer source failure (the in-memory read model failed to answer).
fn source_failure(e: impl std::fmt::Display) -> Problem {
    Problem::of(ProblemKind::Unavailable, e.to_string())
}

/// A two-phase search's failure: an invalid page cursor is the client's 400;
/// anything else is the read source failing.
fn search_failure<E: std::fmt::Display>(e: nanobpmn_search::SearchError<E>) -> Problem {
    match e {
        nanobpmn_search::SearchError::InvalidCursor(c) => Problem::bad_request(c.detail()),
        other => source_failure(other),
    }
}

impl TestEngine {
    /// The JS-free body of `handle()` (host-testable). `headers_json` is a JSON
    /// object of header name → value (empty ⇒ none). Never fails: every
    /// rejection is a ProblemDetail response.
    pub(crate) fn handle_request(
        &mut self,
        method: &str,
        target: &str,
        headers_json: &str,
        body: &str,
    ) -> HttpResponse {
        // A signed document link (#3200) lives outside the `/v2` API, as on
        // the native gateway, and carries its own credential.
        if method.eq_ignore_ascii_case("GET") {
            let path = target.split_once('?').map_or(target, |(p, _)| p);
            if let Some(token) = path.strip_prefix(nanobpmn_document_store::LINK_PREFIX) {
                // Decoded as the native `Path<String>` capture decodes it.
                return self.document_link(&percent_decode(token)).into_response();
            }
        }
        let t = split_target(target);
        let instance = format!("/v2{}", t.path);
        // First of all, as the native gateway's error-parity guard: Camunda's
        // pre-handler checks (media type, `LongKey` path conversion, missing
        // body, required query parameters, a non-object JSON body), before
        // query decoding, routing or dispatch (#2102, #2237). The guard reads
        // the raw path and query, so a malformed query string cannot bypass
        // it.
        let content_type = parse_headers(headers_json)
            .ok()
            .and_then(|h| header(&h, "content-type").map(str::to_string));
        let raw_query = target.split_once('?').map(|(_, q)| q);
        let pre_guard = {
            use nanobpmn_request_diagnostics::camunda_request::{
                body_shape_rejection, pre_handler_rejection,
            };
            pre_handler_rejection(
                method,
                &instance,
                raw_query,
                content_type.as_deref(),
                body.is_empty(),
            )
            .or_else(|| {
                body_shape_rejection(method, &instance, content_type.as_deref(), body.as_bytes())
            })
            .map(|r| Problem {
                status: r.status,
                title: r.title.to_string(),
                detail: r.detail,
                untagged_mismatch: false,
            })
        };
        let outcome = match pre_guard {
            Some(p) => Err(p),
            None => t.query,
        }
        .and_then(|query| {
            let headers = parse_headers(headers_json)?;
            let (route, params) = resolve(method, t.path)?;
            // Before ANY dispatch: a mutation with an unsupported media type
            // must not execute (native answers 415 from its body extractor).
            media_type(route.body, &headers, body)?;
            match route.op {
                Op::Document(op) => self.document_op(op, &params, &query, &headers, body),
                op => self
                    .dispatch(op, &params, &query, &headers, body)
                    .map(|b| match b {
                        Some(b) => Reply::json(route.status, b),
                        None => Reply {
                            status: route.status,
                            content_disposition: None,
                            content_type: None,
                            body: String::new(),
                        },
                    }),
            }
            .map_err(|p| one_of_required(p, method, t.path, body))
        });
        let mut headers = BTreeMap::new();
        match outcome {
            Ok(reply) => reply.into_response(),
            Err(p) => {
                headers.insert(
                    "content-type".to_string(),
                    "application/problem+json".to_string(),
                );
                let detail = models::ProblemDetail::new(p.title, p.status, p.detail, instance);
                HttpResponse {
                    status: p.status,
                    headers,
                    body: serde_json::to_string(&detail).unwrap_or_default(),
                }
            }
        }
    }

    /// Apply a command for the driver: a debug run paused mid-command rejects
    /// it (409, see `guard_paused`), an engine rejection maps through
    /// [`EngineError::problem`].
    fn exec(&mut self, command: Command) -> Result<Vec<Event>, Problem> {
        self.check_not_paused()
            .map_err(|m| Problem::of(ProblemKind::InvalidState, m))?;
        #[cfg(test)]
        if let Some(fault) = INJECTED_FAULT.with(|f| f.borrow_mut().take()) {
            return Err(fault.into());
        }
        Ok(self.apply(command)?)
    }

    /// `POST /decision-definitions/evaluation`: journal a standalone
    /// evaluation (by id, latest version, or by key) and shape the REST
    /// `EvaluateDecisionResult` through the mapping shared with the server
    /// (#2163). A failed evaluation is still a 200 carrying `failureMessage`.
    fn evaluate_decision_op(&mut self, raw: &str) -> Handled {
        use models::DecisionEvaluationInstruction as I;
        let req = required_body::<I>(raw)?;
        let (decision, vars, tenant_id) = match &req {
            I::DecisionEvaluationById(b) => (
                nanobpmn_engine_core::DecisionReference::Id(b.decision_definition_id.clone()),
                b.variables.as_ref(),
                b.tenant_id.clone(),
            ),
            I::DecisionEvaluationByKey(b) => (
                nanobpmn_engine_core::DecisionReference::Key(path_key(
                    "decisionDefinitionKey",
                    &b.decision_definition_key.0,
                )?),
                b.variables.as_ref(),
                b.tenant_id.clone(),
            ),
        };
        reject_foreign_tenant(
            &self.engine.state().identity,
            tenant_id.as_deref(),
            "Evaluate Decision",
        )?;
        let events = self.exec(Command::EvaluateDecision {
            decision,
            variables: variables(vars),
        })?;
        let event = events
            .iter()
            .find(|e| matches!(e, Event::DecisionEvaluated { .. }))
            .ok_or_else(|| Problem::internal("evaluateDecision: no evaluation was recorded"))?;
        let Event::DecisionEvaluated { decision_key, .. } = event else {
            return Err(Problem::internal(
                "evaluateDecision: no evaluation was recorded",
            ));
        };
        let (name, version) = self
            .engine
            .state()
            .decision_by_key(*decision_key)
            .map(|d| (d.decision_name.clone(), d.version))
            .ok_or_else(|| {
                Problem::internal(format!(
                    "evaluateDecision: evaluated decision {decision_key} is not resolvable"
                ))
            })?;
        let tenant_id =
            tenant_id.unwrap_or_else(|| nanobpmn_engine_core::DEFAULT_TENANT.to_string());
        let result =
            nanobpmn_search::decision::evaluate_decision_result(event, name, version, tenant_id)
                .ok_or_else(|| Problem::internal("evaluateDecision: no evaluation was recorded"))?;
        ok_json(&result)
    }

    fn dispatch(
        &mut self,
        op: Op,
        params: &[String],
        query: &BTreeMap<String, String>,
        headers: &BTreeMap<String, String>,
        raw: &str,
    ) -> Handled {
        let param = |i: usize| params.get(i).map(String::as_str).unwrap_or_default();
        match op {
            Op::CreateDeployment => self.create_deployment(headers, raw),
            Op::CreateProcessInstance => self.create_process_instance(raw),
            Op::CancelProcessInstance => {
                let key = path_key("processInstanceKey", param(0))?;
                body::<models::CancelProcessInstanceRequest>(raw)?;
                self.exec(Command::cancel_instance_including_suspended(key))?;
                Ok(None)
            }
            Op::ActivateJobs => self.activate_jobs_rest(raw),
            Op::CompleteJob => {
                let job_key = path_key("jobKey", param(0))?;
                let req = body::<models::JobCompletionRequest>(raw)?;
                let (vars, lease, business_id) = match &req {
                    Some(r) => {
                        if r.result.is_some() {
                            return Err(Problem::invalid(
                                "completeJob: a job `result` is not supported by the in-browser engine",
                            ));
                        }
                        (
                            present(r.variables.as_ref()),
                            lease_token(
                                present(r.job_lease_token.as_ref()),
                                present(r.lease_token.as_ref()),
                            )?,
                            present(r.business_id.as_ref()),
                        )
                    }
                    None => (None, None, None),
                };
                self.exec(Command::CompleteJob {
                    job_key,
                    attribution: None,
                    lease_token: lease,
                    variables: variables(vars.as_ref()),
                    adhoc_result: None,
                    task_listener_result: None,
                    business_id,
                })?;
                Ok(None)
            }
            Op::FailJob => {
                let job_key = path_key("jobKey", param(0))?;
                let req = body::<models::JobFailRequest>(raw)?;
                let req = req.as_ref();
                let lease = match req {
                    Some(r) => lease_token(
                        present(r.job_lease_token.as_ref()),
                        present(r.lease_token.as_ref()),
                    )?,
                    None => None,
                };
                self.exec(Command::FailJob {
                    job_key,
                    attribution: None,
                    lease_token: lease,
                    retries: req.and_then(|r| r.retries).unwrap_or(0),
                    error_message: req
                        .and_then(|r| r.error_message.clone())
                        .unwrap_or_default(),
                    retry_back_off: req
                        .and_then(|r| r.retry_back_off)
                        .and_then(|b| u64::try_from(b).ok())
                        .unwrap_or(0),
                    variables: req
                        .map(|r| variables(r.variables.as_ref()))
                        .unwrap_or_default(),
                })?;
                Ok(None)
            }
            Op::ThrowJobError => {
                let job_key = path_key("jobKey", param(0))?;
                let req = required_body::<models::JobErrorRequest>(raw)?;
                self.exec(Command::ThrowJobError {
                    job_key,
                    attribution: None,
                    error_code: req.error_code.clone(),
                    error_message: present(req.error_message.as_ref()).unwrap_or_default(),
                    variables: variables(present(req.variables.as_ref()).as_ref()),
                    lease_token: lease_token(
                        present(req.job_lease_token.as_ref()),
                        present(req.lease_token.as_ref()),
                    )?,
                })?;
                Ok(None)
            }
            Op::CreateElementInstanceVariables => {
                let scope_key = path_key("elementInstanceKey", param(0))?;
                let req = required_body::<models::SetVariableRequest>(raw)?;
                self.exec(Command::SetVariables {
                    scope_key,
                    variables: variables(Some(&req.variables)),
                    local: req.local.unwrap_or(false),
                })?;
                Ok(None)
            }
            Op::BroadcastSignal => {
                let req = required_body::<models::SignalBroadcastRequest>(raw)?;
                reject_foreign_tenant(
                    &self.engine.state().identity,
                    req.tenant_id.as_deref(),
                    "Broadcast Signal",
                )?;
                let events = self.exec(Command::BroadcastSignal {
                    signal_key: None,
                    signal_name: req.signal_name.clone(),
                    variables: variables(req.variables.as_ref()),
                })?;
                let signal_key = events
                    .iter()
                    .find_map(|e| match e {
                        Event::SignalBroadcast { signal_key, .. } => Some(*signal_key),
                        _ => None,
                    })
                    .ok_or_else(|| Problem::internal("broadcastSignal: no signal was recorded"))?;
                ok_json(&models::SignalBroadcastResult {
                    tenant_id: nanobpmn_engine_core::DEFAULT_TENANT.to_string(),
                    signal_key: models::SignalKey(signal_key.to_string()),
                })
            }
            Op::EvaluateDecision => self.evaluate_decision_op(raw),
            Op::CompleteUserTask => {
                let user_task_key = path_key("userTaskKey", param(0))?;
                let req = body::<models::UserTaskCompletionRequest>(raw)?;
                reject_action(req.as_ref().and_then(|r| present(r.action.as_ref())))?;
                let vars = req.as_ref().and_then(|r| present(r.variables.as_ref()));
                self.exec(Command::CompleteUserTask {
                    user_task_key,
                    variables: variables(vars.as_ref()),
                })?;
                Ok(None)
            }
            Op::AssignUserTask => {
                let user_task_key = path_key("userTaskKey", param(0))?;
                let req = required_body::<models::UserTaskAssignmentRequest>(raw)?;
                reject_action(present(req.action.as_ref()))?;
                let assignee = Some(req.assignee.clone())
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| {
                        Problem::invalid("assignUserTask: `assignee` must be a non-empty string")
                    })?;
                self.exec(Command::AssignUserTask {
                    user_task_key,
                    assignee,
                    allow_override: present(req.allow_override.as_ref()).unwrap_or(true),
                })?;
                Ok(None)
            }
            Op::UnassignUserTask => {
                let user_task_key = path_key("userTaskKey", param(0))?;
                self.exec(Command::UnassignUserTask { user_task_key })?;
                Ok(None)
            }
            Op::UpdateUserTask => {
                let user_task_key = path_key("userTaskKey", param(0))?;
                let req = body::<models::UserTaskUpdateRequest>(raw)?;
                // Camunda rejects an update with nothing to apply before the
                // task lookup, as the native gateway does (#2237).
                let has_data = req
                    .as_ref()
                    .and_then(|r| serde_json::to_value(r).ok())
                    .is_some_and(|v| nanobpmn_request_diagnostics::user_task_update_has_data(&v));
                if !has_data {
                    return Err(Problem::invalid(
                        nanobpmn_request_diagnostics::USER_TASK_UPDATE_NO_DATA,
                    ));
                }
                reject_action(req.as_ref().and_then(|r| present(r.action.as_ref())))?;
                let changeset = req
                    .as_ref()
                    .and_then(|r| present(r.changeset.as_ref()))
                    .map(|c| changeset(&c))
                    .transpose()?
                    .unwrap_or_default();
                self.exec(Command::UpdateUserTask {
                    user_task_key,
                    changeset,
                })?;
                Ok(None)
            }
            Op::PinClock => {
                let req = required_body::<models::ClockPinRequest>(raw)?;
                let pinned = u64::try_from(req.timestamp).map_err(|_| {
                    Problem::invalid("pinClock: `timestamp` must be a non-negative epoch millis")
                })?;
                // `pinClock` sets the EXACT instant (spec/clock.yaml), unlike
                // the monotonic `tickNow`: pinning to an earlier time is allowed.
                self.check_not_paused()
                    .map_err(|m| Problem::of(ProblemKind::InvalidState, m))?;
                self.now = pinned;
                let now = self.now;
                self.exec(Command::TriggerTimers { now })?;
                self.exec(Command::ExpireJobs { now })?;
                Ok(None)
            }
            Op::GetFormByKey => lookup(nanobpmn_search::get::get_form_by_key(
                &self.read_model,
                param(0),
            )),
            Op::GetResource => lookup(nanobpmn_search::get::get_resource(
                &self.read_model,
                param(0),
            )),
            Op::GetAgentInstance => lookup(
                nanobpmn_search::get::get_agent_instance(param(0), |k| {
                    self.read_model.try_agent_instance(k)
                })
                .map_err(source_failure)?,
            ),
            Op::SearchUserTasks => {
                let q = search::<models::UserTaskSearchQuery>(raw)?;
                ok_json(
                    &nanobpmn_search::user_task::search_user_tasks(&self.read_model, q.as_ref())
                        .map_err(|e| Problem::bad_request(e.detail()))?,
                )
            }
            Op::SearchProcessInstances => {
                let q = search::<models::ProcessInstanceSearchQuery>(raw)?;
                ok_json(
                    &nanobpmn_search::process_instance::search_process_instances(
                        &self.read_model,
                        q.as_ref(),
                    )
                    .map_err(|e| Problem::bad_request(e.detail()))?,
                )
            }
            Op::SearchVariables => {
                let truncate = match query.get("truncateValues").map(String::as_str) {
                    None | Some("true") => true,
                    Some("false") => false,
                    Some(other) => {
                        return Err(Problem::bad_request(format!(
                            "truncateValues must be true or false, got {other:?}"
                        )))
                    }
                };
                let q = search::<models::VariableSearchQuery>(raw)?;
                ok_json(
                    &nanobpmn_search::variable::search_variables(
                        &self.read_model,
                        truncate,
                        q.as_ref(),
                    )
                    .map_err(|e| Problem::bad_request(e.detail()))?,
                )
            }
            Op::SearchIncidents => {
                let q = search::<models::IncidentSearchQuery>(raw)?;
                ok_json(
                    &nanobpmn_search::incident::search_incidents(&self.read_model, q.as_ref())
                        .map_err(|e| Problem::bad_request(e.detail()))?,
                )
            }
            Op::SearchAgentInstances => {
                let q = search::<models::AgentInstanceSearchQuery>(raw)?;
                let result = self
                    .read_model
                    .with_agent_search_snapshot(|snapshot| {
                        Ok(nanobpmn_search::agent::search_agent_instance_page(
                            q.as_ref(),
                            |pushdown| snapshot.summaries(pushdown),
                            |keys| snapshot.by_keys(keys),
                        ))
                    })
                    .map_err(source_failure)?
                    .map_err(search_failure)?;
                // Project after the snapshot is released (#3657).
                ok_json(&result.into_result().map_err(source_failure)?)
            }
            Op::SearchAgentInstanceHistory => {
                let key = path_key("agentInstanceKey", param(0))?;
                let q = search::<models::AgentInstanceHistorySearchQuery>(raw)?;
                let result = nanobpmn_search::agent::search_agent_instance_history(
                    key,
                    q.as_ref(),
                    |agent, statuses| self.read_model.try_agent_history_of(agent, statuses),
                )
                .map_err(search_failure)?;
                ok_json(&result)
            }
            Op::Identity(op) => self.identity_op(op, params, raw),
            // Answered by `document_op` in `handle_request`, which owns the
            // status and media type; never routed here.
            Op::Document(_) => Err(Problem::internal(
                "documents operations are answered by document_op",
            )),
        }
    }

    /// An identity operation (#2702): the request → command and state →
    /// response mapping is `nanobpmn_search::identity`, shared with the
    /// server; writes are engine `Identity` commands.
    fn identity_op(&mut self, op: IdentityOp, params: &[String], raw: &str) -> Handled {
        use nanobpmn_engine_core::identity::{EntityType as E, MembershipTarget as T};
        use nanobpmn_search::identity::{commands, results, search as find};
        use IdentityOp as I;
        let param = |i: usize| params.get(i).map(String::as_str).unwrap_or_default();
        let shared = |p: nanobpmn_search::identity::IdentityProblem| Problem::of(p.kind, p.detail);
        let state = || &self.engine.state().identity;
        match op {
            I::CreateUser => {
                let req = required_body::<models::UserRequest>(raw)?;
                commands::create_password(&req).map_err(shared)?;
                let cmd = commands::create_user(&req, no_password_store());
                let events = self.identity_exec(cmd)?;
                ok_json(
                    &results::committed_user(&events)
                        .map(results::user_create_result)
                        .map_err(shared)?,
                )
            }
            I::UpdateUser => {
                let req = required_body::<models::UserUpdateRequest>(raw)?;
                let password_hash = commands::new_password(&req).map(|_| no_password_store());
                let cmd = commands::update_user(param(0), &req, password_hash);
                let events = self.identity_exec(cmd)?;
                ok_json(
                    &results::committed_user(&events)
                        .map(results::user_update_result)
                        .map_err(shared)?,
                )
            }
            I::GetUser => ok_json(&results::get_user(state(), param(0)).map_err(shared)?),
            I::DeleteUser => self.identity_unit(commands::delete_user(param(0))),
            I::SearchUsers => {
                let q = search::<models::UserSearchQueryRequest>(raw)?;
                ok_json(&find::search_users(state(), q.as_ref()).map_err(shared)?)
            }
            I::CreateGroup => {
                let req = required_body::<models::GroupCreateRequest>(raw)?;
                let events = self.identity_exec(commands::create_group(&req))?;
                ok_json(
                    &results::committed_named(&events)
                        .map(results::group_create_result)
                        .map_err(shared)?,
                )
            }
            I::GetGroup => ok_json(&results::get_group(state(), param(0)).map_err(shared)?),
            I::SearchGroups => {
                let q = search::<models::GroupSearchQueryRequest>(raw)?;
                ok_json(&find::search_groups(state(), q.as_ref()).map_err(shared)?)
            }
            I::AssignUserToGroup | I::UnassignUserFromGroup => {
                self.identity_unit(commands::membership(
                    op == I::AssignUserToGroup,
                    T::Group,
                    param(0),
                    E::User,
                    param(1),
                ))
            }
            I::SearchUsersForGroup => {
                let q = search::<models::GroupUserSearchQueryRequest>(raw)?;
                ok_json(
                    &find::search_users_for_group(state(), param(0), q.as_ref()).map_err(shared)?,
                )
            }
            I::SearchRolesForGroup => {
                let q = search::<models::RoleSearchQueryRequest>(raw)?;
                ok_json(
                    &find::search_roles_for_group(state(), param(0), q.as_ref()).map_err(shared)?,
                )
            }
            I::CreateRole => {
                let req = required_body::<models::RoleCreateRequest>(raw)?;
                let events = self.identity_exec(commands::create_role(&req))?;
                ok_json(
                    &results::committed_named(&events)
                        .map(results::role_create_result)
                        .map_err(shared)?,
                )
            }
            I::GetRole => ok_json(&results::get_role(state(), param(0)).map_err(shared)?),
            I::DeleteRole => self.identity_unit(commands::delete_role(param(0))),
            I::SearchRoles => {
                let q = search::<models::RoleSearchQueryRequest>(raw)?;
                ok_json(&find::search_roles(state(), q.as_ref()).map_err(shared)?)
            }
            I::AssignRoleToGroup => self.identity_unit(commands::membership(
                true,
                T::Role,
                param(0),
                E::Group,
                param(1),
            )),
            I::CreateTenant => {
                let req = required_body::<models::TenantCreateRequest>(raw)?;
                let events = self.identity_exec(commands::create_tenant(&req))?;
                ok_json(
                    &results::committed_named(&events)
                        .map(results::tenant_create_result)
                        .map_err(shared)?,
                )
            }
            I::GetTenant => ok_json(&results::get_tenant(state(), param(0)).map_err(shared)?),
            I::SearchTenants => {
                let q = search::<models::TenantSearchQueryRequest>(raw)?;
                ok_json(&find::search_tenants(state(), q.as_ref()).map_err(shared)?)
            }
            I::AssignUserToTenant => self.identity_unit(commands::membership(
                true,
                T::Tenant,
                param(0),
                E::User,
                param(1),
            )),
            I::CreateMappingRule => {
                let req = required_body::<models::MappingRuleCreateRequest>(raw)?;
                let events = self.identity_exec(commands::create_mapping_rule(&req))?;
                ok_json(
                    &results::committed_mapping_rule(&events)
                        .map(results::mapping_rule_create_result)
                        .map_err(shared)?,
                )
            }
            I::GetMappingRule => {
                ok_json(&results::get_mapping_rule(state(), param(0)).map_err(shared)?)
            }
            I::SearchMappingRule => {
                let q = search::<models::MappingRuleSearchQueryRequest>(raw)?;
                ok_json(&find::search_mapping_rules(state(), q.as_ref()).map_err(shared)?)
            }
            I::CreateAuthorization => {
                let req = required_body::<models::AuthorizationRequest>(raw)?;
                let cmd = commands::create_authorization(&req).map_err(shared)?;
                let events = self.identity_exec(cmd)?;
                ok_json(&results::committed_authorization_key(&events).map_err(shared)?)
            }
            I::GetAuthorization => {
                ok_json(&results::get_authorization(state(), param(0)).map_err(shared)?)
            }
            I::DeleteAuthorization => {
                let cmd = commands::delete_authorization(param(0)).map_err(shared)?;
                self.identity_unit(cmd)
            }
            I::SearchAuthorizations => {
                let q = search::<models::AuthorizationSearchQuery>(raw)?;
                ok_json(&find::search_authorizations(state(), q.as_ref()).map_err(shared)?)
            }
        }
    }

    /// Applies an identity command. No engine user authenticates in the
    /// browser (`local_users_enabled: false`, as on the server).
    fn identity_exec(
        &mut self,
        command: nanobpmn_engine_core::identity::IdentityCommand,
    ) -> Result<Vec<Event>, Problem> {
        self.exec(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: true,
        })
    }

    /// An identity write answering `204 No Content`.
    fn identity_unit(
        &mut self,
        command: nanobpmn_engine_core::identity::IdentityCommand,
    ) -> Handled {
        self.identity_exec(command)?;
        Ok(None)
    }
}

/// The in-browser engine's stored password: nothing authenticates against
/// an engine user in the browser and the engine has no argon2, so the password
/// is discarded rather than kept (the stored hash is empty).
fn no_password_store() -> String {
    String::new()
}

/// The request headers (a JSON object of name → string value; empty ⇒ none).
fn parse_headers(raw: &str) -> Result<BTreeMap<String, String>, Problem> {
    if raw.trim().is_empty() {
        return Ok(BTreeMap::new());
    }
    serde_json::from_str(raw)
        .map_err(|e| Problem::invalid(format!("headers must be a JSON object of strings: {e}")))
}

/// The engine changeset for a REST user-task `Changeset`. A REST `null` (or an
/// absent field) preserves the attribute; dates are RFC 3339 strings.
fn changeset(c: &models::Changeset) -> Result<UserTaskChangeset, Problem> {
    use nanobpmn_search::convert::clearable_date;
    Ok(UserTaskChangeset {
        candidate_groups: present(c.candidate_groups.as_ref()),
        candidate_users: present(c.candidate_users.as_ref()),
        due_date: clearable_date("dueDate", &c.due_date).map_err(Problem::invalid)?,
        follow_up_date: clearable_date("followUpDate", &c.follow_up_date)
            .map_err(Problem::invalid)?,
        priority: present(c.priority.as_ref()).map(i32::from),
    })
}

impl TestEngine {
    /// `POST /process-instances` → `CreateProcessInstanceResult`.
    fn create_process_instance(&mut self, raw: &str) -> Handled {
        use models::ProcessInstanceCreationInstruction as I;
        let req = required_body::<I>(raw)?;
        let (process_id, key, version, vars, tags, business_id, unsupported) = match &req {
            I::ProcessInstanceCreationInstructionById(r) => (
                r.process_definition_id.clone(),
                None,
                r.process_definition_version.filter(|v| *v > 0),
                r.variables.as_ref(),
                r.tags.clone(),
                r.business_id.clone(),
                r.start_instructions.is_some()
                    || r.runtime_instructions.is_some()
                    || r.await_completion == Some(true),
            ),
            I::ProcessInstanceCreationInstructionByKey(r) => {
                let key = path_key("processDefinitionKey", &r.process_definition_key.0)?;
                let process_id = self
                    .engine
                    .state()
                    .process_by_key(key)
                    .map(|p| p.definition.id.clone())
                    .ok_or_else(|| {
                        Problem::from(EngineError::ProcessNotFound {
                            process_id: key.to_string(),
                        })
                    })?;
                (
                    process_id,
                    Some(key),
                    r.process_definition_version.filter(|v| *v > 0),
                    r.variables.as_ref(),
                    r.tags.clone(),
                    r.business_id.clone(),
                    r.start_instructions.is_some()
                        || r.runtime_instructions.is_some()
                        || r.await_completion == Some(true),
                )
            }
            I::ProcessInstanceCreationInstructionByVersionTag(r) => {
                return Err(Problem::invalid(
                    nanobpmn_search::convert::version_tag_create_rejection(
                        &r.process_definition_id,
                        &r.process_definition_version_tag,
                    ),
                ));
            }
        };
        // A request feature the in-browser engine does not implement is
        // rejected, never silently dropped.
        if unsupported {
            return Err(Problem::invalid(
                "createProcessInstance: startInstructions, runtimeInstructions and \
                 awaitCompletion are not supported by the in-browser engine",
            ));
        }
        let tags: Vec<String> = tags.unwrap_or_default().into_iter().map(|t| t.0).collect();
        let events = self.exec(Command::create_instance_versioned(
            process_id,
            variables(vars),
            tags,
            business_id,
            key,
            version,
        ))?;
        let created = events
            .iter()
            .find_map(|e| match e {
                Event::ProcessInstanceCreated {
                    instance_key,
                    process_id,
                    tags,
                    business_id,
                    process_definition_key,
                    version,
                    ..
                } => Some(models::CreateProcessInstanceResult {
                    process_definition_id: process_id.clone(),
                    process_definition_version: *version,
                    tenant_id: nanobpmn_engine_core::DEFAULT_TENANT.to_string(),
                    // Like the native gateway when `awaitCompletion` is not set
                    // (the only mode supported here): no variables echoed.
                    variables: Default::default(),
                    process_definition_key: models::ProcessDefinitionKey(
                        process_definition_key.to_string(),
                    ),
                    process_instance_key: models::ProcessInstanceKey(instance_key.to_string()),
                    tags: tags.iter().cloned().map(models::Tag).collect(),
                    business_id: business_id
                        .clone()
                        .map_or(types::Nullable::Null, types::Nullable::Present),
                    process_completed: false,
                }),
                _ => None,
            })
            .ok_or_else(|| Problem::internal("createProcessInstance: no instance was created"))?;
        let completed = events.iter().any(|e| {
            matches!(e, Event::ProcessInstanceCompleted { instance_key, .. }
                if instance_key.to_string() == created.process_instance_key.0)
        });
        ok_json(&models::CreateProcessInstanceResult {
            process_completed: completed,
            ..created
        })
    }

    /// `POST /jobs/activation` → `JobActivationResult`, each job shaped by the
    /// mapper the gateway uses (`nanobpmn_search::job`).
    ///
    /// Long-poll semantics (#996): the engine is synchronous, so there is
    /// nothing to wait *for* in-process. The `requestTimeout` long-poll
    /// parameter is accepted (and validated by the generated model) but never
    /// blocks: the call returns **immediately** with the jobs activatable at
    /// the current virtual instant — an empty list (200) when there are none.
    /// Consumers re-poll after advancing the virtual clock (`PUT /clock`), so
    /// a re-poll costs no real time. There is no streaming/SSE.
    fn activate_jobs_rest(&mut self, raw: &str) -> Handled {
        let req = required_body::<models::JobActivationRequest>(raw)?;
        // Native gateway parity (`activate_jobs_impl`): a non-positive
        // `maxJobsToActivate` drains nothing (200, empty list, no command) and
        // `timeout` is clamped to `>= 0` rather than rejected.
        let max_jobs = usize::try_from(req.max_jobs_to_activate.max(0)).unwrap_or(0);
        if max_jobs == 0 {
            return ok_json(&models::JobActivationResult { jobs: Vec::new() });
        }
        let timeout = u64::try_from(req.timeout.max(0)).unwrap_or(0);
        // An empty `fetchVariable` list means "all visible variables"
        // (`spec/jobs.yaml`), as the native gateway normalises it.
        let fetch = req.fetch_variable.clone().filter(|f| !f.is_empty());
        let now = self.now;
        let events = self.exec(Command::activate_jobs_with_options(
            req.r_type.clone(),
            // Native parity (`activate_jobs_impl`): no worker ⇒ `"default"`.
            req.worker.clone().unwrap_or_else(|| "default".to_string()),
            max_jobs,
            timeout,
            now,
            JobActivationOptions {
                fetch_variables: fetch.clone().unwrap_or_default(),
                with_lease: present(req.with_lease.as_ref()).unwrap_or(false),
            },
        ))?;
        let jobs = events
            .iter()
            .filter_map(|ev| match ev {
                Event::JobActivated { job_key, .. } => self.engine.activated_job(*job_key),
                _ => None,
            })
            .map(|j| {
                let (id, version, pdk) = (
                    j.bpmn_process_id.clone(),
                    j.process_definition_version,
                    j.process_definition_key.to_string(),
                );
                nanobpmn_search::job::activated_job_result(j, id, version, pdk, fetch.as_deref())
            })
            .collect();
        ok_json(&models::JobActivationResult { jobs })
    }
}

/// A parsed `multipart/form-data` deployment: its resources and tenant.
struct Upload {
    parts: Vec<Part>,
    /// The `tenantId` part (trimmed; blank ⇒ the default tenant), echoed in
    /// the response exactly as the native gateway does (#2020).
    tenant_id: String,
}

/// One resource part of a `multipart/form-data` deployment.
struct Part {
    filename: String,
    content: String,
}

/// Parse a `multipart/form-data` deployment body exactly as the native
/// gateway's `create_deployment_impl` does: the boundary via
/// `multer::parse_boundary` (axum's `Multipart` extractor), the parts via
/// `multer` itself, `tenantId` taken as the tenant, every other part a resource named by
/// its filename or `resource-<n>.bpmn` when it has none. Sharing the parser
/// (rather than re-implementing it) is what keeps the two transports from
/// drifting; `server/conformance/multipart-deploy.json` pins the parity.
fn multipart(headers: &BTreeMap<String, String>, raw: &str) -> Result<Upload, Problem> {
    let boundary = header(headers, "content-type")
        .and_then(|ct| multer::parse_boundary(ct).ok())
        .ok_or_else(|| {
            Problem::decode(
                INVALID_BOUNDARY_REJECTION,
                sanitize_detail(INVALID_BOUNDARY_REJECTION),
            )
        })?;
    let body = bytes::Bytes::from(raw.to_owned());
    let stream =
        futures_util::stream::once(std::future::ready(Ok::<_, std::convert::Infallible>(body)));
    let mut form = multer::Multipart::new(stream, boundary);
    let malformed =
        |e: multer::Error| Problem::invalid(format!("Malformed multipart request: {e}."));
    let mut parts = Vec::new();
    let mut tenant_id = nanobpmn_engine_core::DEFAULT_TENANT.to_string();
    while let Some(field) = poll_ready(form.next_field())?.map_err(malformed)? {
        let name = field.name().unwrap_or_default().to_string();
        let file_name = field.file_name().map(str::to_string);
        let data = poll_ready(field.bytes())?.map_err(malformed)?;
        if name == "tenantId" {
            if let Ok(text) = std::str::from_utf8(&data) {
                let text = text.trim();
                if !text.is_empty() {
                    tenant_id = text.to_string();
                }
            }
            continue;
        }
        let content = String::from_utf8(data.to_vec())
            .map_err(|_| Problem::invalid("A deployment resource was not valid UTF-8 BPMN XML."))?;
        let filename = file_name.unwrap_or_else(|| format!("resource-{}.bpmn", parts.len()));
        parts.push(Part { filename, content });
    }
    if parts.is_empty() {
        return Err(Problem::invalid(
            "At least one deployment resource is required.",
        ));
    }
    Ok(Upload { parts, tenant_id })
}

/// Drive a `multer` future to completion. The whole body is one ready
/// in-memory chunk, so the parser never waits on I/O; a `Pending` would be a
/// parser that needs more input than exists, i.e. a malformed body.
fn poll_ready<F: std::future::Future>(fut: F) -> Result<F::Output, Problem> {
    let mut fut = std::pin::pin!(fut);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match fut.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(out) => Ok(out),
        std::task::Poll::Pending => Err(Problem::invalid(
            "Malformed multipart request: incomplete body.",
        )),
    }
}

/// A `DeploymentMetadataResult` with exactly one member set.
fn deployment_meta(kind: &str, value: serde_json::Value) -> serde_json::Value {
    let mut m = serde_json::json!({
        "processDefinition": null,
        "decisionDefinition": null,
        "decisionRequirements": null,
        "form": null,
        "resource": null,
    });
    m[kind] = value;
    m
}

/// How `create_deployment` registers one multipart part — the single
/// dispatch (mirroring the gateway's `parse_deploy_resources`): `.bpmn` is
/// always BPMN; any `.xml` is BPMN iff it parses as BPMN; then `.dmn`,
/// `.form`, else a generic resource. The route and the `deployResource`
/// pre-check both derive from this, so they cannot drift.
pub(crate) enum PartKind {
    /// A process part; `Some` carries the already-parsed `.xml` definitions.
    Process(Option<Vec<nanobpmn_engine_core::ProcessDefinition>>),
    Decision,
    Form,
    Generic,
}

pub(crate) fn classify_part(filename: &str, content: &str) -> PartKind {
    let lower = filename.to_ascii_lowercase();
    if lower.ends_with(".bpmn") {
        return PartKind::Process(None);
    }
    if lower.ends_with(".xml") {
        if let Ok(defs) = parse_bpmn(content) {
            return PartKind::Process(Some(defs));
        }
    }
    if lower.ends_with(".dmn") {
        PartKind::Decision
    } else if lower.ends_with(".form") {
        PartKind::Form
    } else {
        PartKind::Generic
    }
}

/// Whether `create_deployment` registers the part as a generic resource.
pub(crate) fn is_generic_resource(filename: &str, content: &str) -> bool {
    matches!(classify_part(filename, content), PartKind::Generic)
}

/// The shared multi-tenancy gate (#3207): a `400` when `tenant_id` names a
/// non-default tenant while multi-tenancy is disabled — engine-core's rule and
/// wording, shared with the native gateway.
fn reject_foreign_tenant(
    identity: &nanobpmn_engine_core::identity::IdentityState,
    tenant_id: Option<&str>,
    operation: &str,
) -> Result<(), Problem> {
    match nanobpmn_engine_core::identity::multi_tenancy_disabled_rejection(
        identity, tenant_id, operation,
    ) {
        Some(detail) => Err(Problem::invalid(detail)),
        None => Ok(()),
    }
}

impl TestEngine {
    /// `POST /deployments` (multipart) → `DeploymentResult`. Every resource is
    /// registered by ONE `DeployBundle` command, so co-deployed resources share
    /// one deployment key (#1193), as on the gateway.
    fn create_deployment(&mut self, headers: &BTreeMap<String, String>, raw: &str) -> Handled {
        let Upload { parts, tenant_id } = multipart(headers, raw)?;
        reject_foreign_tenant(
            &self.engine.state().identity,
            Some(&tenant_id),
            "Deploy Resources",
        )?;
        let mut bundle = DeploymentBundle::default();
        // (resource name, deployed id) for the response.
        let mut processes: Vec<(String, String)> = Vec::new();
        let mut drgs: Vec<(String, String)> = Vec::new();
        for Part { filename, content } in parts {
            match classify_part(&filename, &content) {
                PartKind::Process(parsed) => {
                    let defs = match parsed {
                        Some(defs) => defs,
                        None => parse_bpmn(&content)
                            .map_err(|e| Problem::invalid(format!("{filename}: {e}")))?,
                    };
                    processes.extend(defs.iter().map(|d| (filename.clone(), d.id.clone())));
                    bundle.processes.extend(defs);
                }
                PartKind::Decision => {
                    let drg = nanobpmn_engine_core::dmn::parse_dmn(&content)
                        .map_err(|e| Problem::invalid(format!("{filename}: {e}")))?;
                    drgs.push((filename.clone(), drg.id.clone()));
                    bundle.decisions.push(drg);
                }
                PartKind::Form => {
                    let id = form_id_of(&content).ok_or_else(|| {
                        Problem::invalid(format!(
                            "{filename}: not a valid form-js document (expected a JSON object \
                         with a non-empty string \"id\")"
                        ))
                    })?;
                    bundle.forms.push(FormResource {
                        id,
                        resource_name: filename.clone(),
                        version_tag: nanobpmn_engine_core::form_version_tag_of(&content),
                        schema: content,
                    });
                }
                PartKind::Generic => {
                    bundle.resources.push(GenericResource {
                        resource_id: filename.clone(),
                        resource_name: filename,
                        content,
                        version_tag: None,
                    });
                }
            }
        }
        let forms: Vec<String> = bundle.forms.iter().map(|f| f.id.clone()).collect();
        let resources: Vec<String> = bundle
            .resources
            .iter()
            .map(|r| r.resource_id.clone())
            .collect();
        let events = self.exec(Command::DeployBundle(bundle))?;
        let deployment_key = events
            .iter()
            .find_map(|e| match e {
                Event::DeploymentCreated { deployment_key, .. } => Some(*deployment_key),
                _ => None,
            })
            .ok_or_else(|| Problem::internal("createDeployment: no deployment was recorded"))?;
        // Resolve identities from post-apply state, not events: an idempotent
        // redeploy emits no definition event but still reports the existing
        // identity (native parity).
        let state = self.engine.state();
        let tenant = tenant_id.as_str();
        let missing = |what: &str| {
            Problem::internal(format!("createDeployment: {what} not found after deploy"))
        };
        let mut deployments = Vec::new();
        for (resource_name, id) in &processes {
            let p = state.processes.get(id).ok_or_else(|| missing(id))?;
            deployments.push(deployment_meta(
                "processDefinition",
                serde_json::json!({
                    "processDefinitionId": id,
                    "processDefinitionVersion": p.version,
                    "resourceName": resource_name,
                    "tenantId": tenant,
                    "processDefinitionKey": p.key.to_string(),
                }),
            ));
        }
        for (resource_name, id) in &drgs {
            let d = state
                .decision_requirements
                .get(id)
                .ok_or_else(|| missing(id))?;
            deployments.push(deployment_meta(
                "decisionRequirements",
                serde_json::json!({
                    "decisionRequirementsId": id,
                    "decisionRequirementsName": d.drg.name,
                    "version": d.version,
                    "resourceName": resource_name,
                    "tenantId": tenant,
                    "decisionRequirementsKey": d.key.to_string(),
                }),
            ));
            for decision in &d.drg.decisions {
                let dd = state
                    .decisions
                    .get(&decision.id)
                    .ok_or_else(|| missing(&decision.id))?;
                deployments.push(deployment_meta(
                    "decisionDefinition",
                    serde_json::json!({
                        "decisionDefinitionId": decision.id,
                        "version": dd.version,
                        "name": dd.decision_name,
                        "tenantId": tenant,
                        "decisionRequirementsId": id,
                        "decisionDefinitionKey": dd.key.to_string(),
                        "decisionRequirementsKey": d.key.to_string(),
                    }),
                ));
            }
        }
        for id in &forms {
            let f = state.forms.get(id).ok_or_else(|| missing(id))?;
            deployments.push(deployment_meta(
                "form",
                serde_json::json!({
                    "formId": id,
                    "version": f.version,
                    "resourceName": f.resource_name,
                    "tenantId": tenant,
                    "formKey": f.key.to_string(),
                }),
            ));
        }
        for id in &resources {
            let r = state.resources.get(id).ok_or_else(|| missing(id))?;
            deployments.push(deployment_meta(
                "resource",
                serde_json::json!({
                    "resourceId": id,
                    "resourceName": r.resource_name,
                    "version": r.version,
                    "tenantId": tenant,
                    "resourceKey": r.key.to_string(),
                }),
            ));
        }
        ok_json(&serde_json::json!({
            "deploymentKey": deployment_key.to_string(),
            "tenantId": tenant,
            "deployments": deployments,
        }))
    }
}
