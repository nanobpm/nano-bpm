//! REST error-response parity with Zeebe / Camunda 8 (#1799).
//!
//! axum's extractors (`Json`, `OptionalJson`, `Path`, `Query`, the body-limit
//! layer) and its router (unknown route → 404, wrong method → 405) answer
//! **before** any handler runs, with their own status (400/413/415/422) and a
//! plain-text body that leaks serde wording and Rust type names, e.g.
//! `data did not match any variant of untagged enum
//! ProcessInstanceCreationInstruction`. Camunda 8 answers every such error as
//! `application/problem+json` with `type`, `title`, `status`, `detail` and
//! `instance`.
//!
//! Rather than patch each extractor (a drift surface: every new generated
//! operation would need the same patch), this layer secures the whole class on
//! the `/v2` surface: any error response that is not already a problem detail
//! is rewritten into one, with
//!
//! * the status Camunda uses (`422` decoding failures become `400`),
//! * the Camunda `title`: Spring's reason phrase (`Bad Request`, `Not Found`,
//!   ...) for these HTTP-layer rejections, except that a missing required
//!   field is `INVALID_ARGUMENT` ([`decode_title`]),
//! * a `detail` stripped of extractor prefixes and Rust type names
//!   ([`sanitize_detail`]), and with Camunda's validation wording for the
//!   cases it is known ([`camunda_detail`]),
//! * `instance` set to the request path.
//!
//! Handler-produced problem details (domain rejections) pass through untouched.
//!
//! ## Parity table (documented deviations)
//!
//! Observed on Camunda 8.10.6 by the live differential
//! (`live_camunda_error_corpus_differential`, #2102). Status/title mismatches
//! still open are listed in `error_parity_live_baseline.txt` (#2237).
//!
//! | Case | Camunda 8 | nano-bpm |
//! |---|---|---|
//! | `oneOf` body with no selecting field (`POST /v2/process-instances` `{}`, decision evaluation, authorizations) | 400 `Bad Request`, `At least one of [processDefinitionId, processDefinitionKey] is required` | identical |
//! | missing required field `f` | 400 `INVALID_ARGUMENT`, `No f provided.` | identical |
//! | malformed JSON | 400 `Bad Request`, `Failed to read request` | 400 `Bad Request`, serde syntax message without type names (different JSON parser) |
//! | wrong field / body type | 400 `Bad Request`, `Request property [f] cannot be parsed` | 400 `Bad Request`, serde message without type names |
//! | non-numeric `LongKey` path parameter | 400 `Bad Request`, `Failed to convert 'k' with value: 'v'` | identical (derived from the spec's `LongKey` path parameters) |
//! | missing/wrong `Content-Type` | 415 `Unsupported Media Type`, `Content-Type 'text/plain' is not supported.` | identical status/title; detail wording differs |
//! | unknown route | 404 `Not Found`, `No endpoint GET /v2/x.` | identical |
//! | wrong method | 405 `Method Not Allowed`, `Method 'DELETE' is not supported.` | identical |
//! | oversized body | 413 `Payload Too Large` | identical status/title |

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderValue, Method, StatusCode, header::CONTENT_TYPE};
use axum::middleware::Next;
use axum::response::Response;
pub(crate) use nanobpmn_request_diagnostics::{
    BAD_REQUEST_TITLE, decode_title, is_untagged_mismatch, leaks, public_detail, sanitize_detail,
};

/// Upper bound on a response body this layer buffers to rewrite. Extractor
/// rejections are short strings; anything larger is passed through untouched.
const MAX_REWRITE_BYTES: usize = 64 * 1024;

/// Upper bound on a request body buffered to tailor a `oneOf` detail.
const MAX_INSPECT_REQUEST_BYTES: usize = 64 * 1024;

pub(crate) const PROBLEM_JSON: &str = "application/problem+json";

/// Wraps `router` with [`guard`]. The single wiring point used by `main` and
/// by the tests, so the tests exercise the production composition.
///
/// The router gets an explicit 404 fallback *before* the layer, so the layered
/// fallback is a custom one. Axum's `merge` keeps a custom fallback over the
/// other router's default, but replaces a layered *default* fallback with the
/// other's unlayered default — so without this, any router merged afterwards
/// (console, cluster, MCP) silently drops the problem-detail fallback.
pub(crate) fn layer<S: Clone + Send + Sync + 'static>(router: axum::Router<S>) -> axum::Router<S> {
    router
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(axum::middleware::from_fn(guard))
}

/// The `title` for an error this layer builds itself: those are HTTP-layer
/// (Spring MVC) rejections in Camunda, titled with the reason phrase
/// (`Bad Request`, `Not Found`, ...), not the gRPC status name a handler's
/// domain rejection carries (#2102). Server errors keep the gRPC name.
fn http_layer_title(status: StatusCode) -> &'static str {
    if status.is_client_error() {
        status
            .canonical_reason()
            .unwrap_or_else(|| title_for_status(status.as_u16()))
    } else {
        title_for_status(status.as_u16())
    }
}

/// The Camunda `title` for an error status (the gRPC status name Zeebe maps
/// to, or Spring's reason phrase for the HTTP-layer errors).
pub(crate) fn title_for_status(status: u16) -> &'static str {
    match status {
        400 | 422 => "INVALID_ARGUMENT",
        401 => "UNAUTHORIZED",
        403 => "FORBIDDEN",
        404 => "NOT_FOUND",
        405 => nanobpmn_request_diagnostics::METHOD_NOT_ALLOWED_TITLE,
        406 => "Not Acceptable",
        409 => "INVALID_STATE",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        429 => "RESOURCE_EXHAUSTED",
        500 => "INTERNAL",
        502 | 503 => "UNAVAILABLE",
        504 => "DEADLINE_EXCEEDED",
        _ => "INTERNAL",
    }
}

/// Every title Camunda / Zeebe puts on a problem detail.
const CAMUNDA_TITLES: &[&str] = &[
    "INVALID_ARGUMENT",
    "UNAUTHORIZED",
    "UNAUTHENTICATED",
    "FORBIDDEN",
    "PERMISSION_DENIED",
    "NOT_FOUND",
    "INVALID_STATE",
    "ALREADY_EXISTS",
    "FAILED_PRECONDITION",
    "RESOURCE_EXHAUSTED",
    "UNAVAILABLE",
    "DEADLINE_EXCEEDED",
    "INTERNAL",
    "ABORTED",
    nanobpmn_request_diagnostics::BAD_REQUEST_TITLE,
    nanobpmn_request_diagnostics::ROUTE_NOT_FOUND_TITLE,
    nanobpmn_request_diagnostics::METHOD_NOT_ALLOWED_TITLE,
    "Not Acceptable",
    "Payload Too Large",
    "Unsupported Media Type",
];

/// Camunda maps every request-decoding failure to `400`; axum uses `422` for
/// a syntactically valid body of the wrong shape.
fn parity_status(status: StatusCode) -> StatusCode {
    if status == StatusCode::UNPROCESSABLE_ENTITY {
        StatusCode::BAD_REQUEST
    } else {
        status
    }
}

/// Camunda's validation wording for a `oneOf` body that matched no variant,
/// when the request carried none of the variant-selecting fields.
pub(crate) fn camunda_detail(method: &Method, path: &str, request_body: &[u8]) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(request_body).ok()?;
    // A JSON value that is not an object (`[1]`) carries none of the fields.
    nanobpmn_request_diagnostics::one_of_required_detail(method.as_str(), path, |f| {
        value
            .as_object()
            .is_some_and(|o| o.get(f).is_some_and(|v| !v.is_null()))
    })
}

fn is_problem_json(res: &Response) -> bool {
    res.headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with(PROBLEM_JSON))
}

/// Builds a Camunda-shaped problem-detail response.
pub(crate) fn problem_response(
    status: StatusCode,
    detail: &str,
    instance: &str,
    template: Option<&Response>,
) -> Response {
    titled_problem_response(
        status,
        title_for_status(status.as_u16()),
        detail,
        instance,
        template,
    )
}

/// [`problem_response`] with an explicit `title`.
fn titled_problem_response(
    status: StatusCode,
    title: &str,
    detail: &str,
    instance: &str,
    template: Option<&Response>,
) -> Response {
    let body = serde_json::json!({
        "type": "about:blank",
        "title": title,
        "status": status.as_u16(),
        "detail": detail,
        "instance": instance,
    });
    let mut res = Response::new(Body::from(body.to_string()));
    *res.status_mut() = status;
    if let Some(template) = template {
        // Keep protocol headers (`Allow`, `Retry-After`, ...) but not the
        // body framing / type of the replaced body.
        for (name, value) in template.headers() {
            if name != CONTENT_TYPE && name != axum::http::header::CONTENT_LENGTH {
                res.headers_mut().append(name.clone(), value.clone());
            }
        }
    }
    res.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(PROBLEM_JSON));
    res
}

/// `400` for a request body stream that failed while being peeked.
///
/// Titled `Bad Request` like every other HTTP-layer body failure (the same
/// stream error reaching the extractor is titled by [`decode_title`]), never
/// the `INVALID_ARGUMENT` that [`problem_response`] derives for a 400.
pub(crate) fn body_read_failure(path: &str) -> Response {
    titled_problem_response(
        StatusCode::BAD_REQUEST,
        BAD_REQUEST_TITLE,
        "Failed to read the request body.",
        path,
        None,
    )
}

/// Axum middleware rewriting every non-problem-detail `/v2` error response
/// into a Camunda-shaped problem detail.
pub(crate) async fn guard(mut req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    if !path.starts_with("/v2/") && path != "/v2" {
        return next.run(req).await;
    }
    let method = req.method().clone();

    // Camunda's checks that run before the handler, in Camunda's order: media
    // type, `LongKey` path conversion, missing body, pattern-validated path
    // parameters, required query parameters (#2102, #2237).
    let content_type = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    // Body-independent checks never wait on the body (#2237): the pre-handler
    // checks are decided from the headers alone unless their answer depends on
    // whether the body is empty, and the body is only peeked for its first
    // non-whitespace byte when a shape rejection is possible at all. So a
    // bodyless route (`GET /v2/topology`) or a header-rejectable request is
    // answered without reading a single body byte.
    let query = req.uri().query().map(str::to_string);
    let pre = |body_empty: bool| {
        nanobpmn_request_diagnostics::camunda_request::pre_handler_rejection(
            method.as_str(),
            &path,
            query.as_deref(),
            content_type.as_deref(),
            body_empty,
        )
    };
    let (if_empty, if_non_empty) = (pre(true), pre(false));
    let shape_possible = nanobpmn_request_diagnostics::camunda_request::body_shape_rejection(
        method.as_str(),
        &path,
        content_type.as_deref(),
        b"[",
    )
    .is_some();
    let rejection = if if_empty == if_non_empty {
        if_non_empty
    } else {
        // Only now does emptiness decide the answer. An exact size hint
        // decides it; a body without one (chunked, no Content-Length) is
        // peeked so an empty chunked body counts as missing.
        let empty = match axum::body::HttpBody::size_hint(req.body()).exact() {
            Some(n) => n == 0,
            None => {
                let (parts, body) = req.into_parts();
                let Ok((body, empty)) = peek_is_empty(body).await else {
                    return body_read_failure(&path);
                };
                req = Request::from_parts(parts, body);
                empty
            }
        };
        if empty { if_empty } else { if_non_empty }
    };
    if let Some(r) = rejection {
        return rejection_response(r, &path);
    }

    let mut deferred_shape: Option<ShapeSlot> = None;
    // A JSON body whose top-level value is not an object is rejected before
    // the handler too; only its first non-whitespace byte decides (#2237).
    if shape_possible && axum::body::HttpBody::size_hint(req.body()).exact() != Some(0) {
        let (parts, body) = req.into_parts();
        let Ok((body, first)) = peek_first_non_ws(body, PEEK_NON_WS_CAP).await else {
            return body_read_failure(&path);
        };
        let shape = |first: &[u8]| {
            nanobpmn_request_diagnostics::camunda_request::body_shape_rejection(
                method.as_str(),
                &path,
                content_type.as_deref(),
                first,
            )
        };
        if first.is_empty() {
            // The bounded look-ahead was inconclusive (a long whitespace
            // prefix, or an all-whitespace body): enforce the shape lazily as
            // the handler's extractor streams the body, so its body limit
            // still applies and a split-chunk `[1]` is rejected exactly like
            // a single-chunk one (#2237).
            let (body, slot) =
                shape_enforcing(body, method.clone(), path.clone(), content_type.clone());
            deferred_shape = Some(slot);
            req = Request::from_parts(parts, body);
        } else {
            if let Some(r) = shape(first.as_slice()) {
                return rejection_response(r, &path);
            }
            req = Request::from_parts(parts, body);
        }
    }

    // Only `oneOf` creation bodies need the request to tailor the detail.
    let inspect =
        nanobpmn_request_diagnostics::one_of_required_fields(method.as_str(), &path).is_some();
    // Read at most a bounded prefix of the body. A body that ends within the
    // cap (whatever its framing: Content-Length, chunked, streamed) is
    // inspected; a longer one is re-assembled from the prefix plus the rest of
    // the stream and forwarded untouched, so the route's own body limit
    // applies (no new 413).
    let (req, request_bytes) = if inspect {
        let (parts, body) = req.into_parts();
        match read_prefix(body, MAX_INSPECT_REQUEST_BYTES).await {
            Ok(Prefix::Complete(bytes)) => {
                (Request::from_parts(parts, Body::from(bytes.clone())), bytes)
            }
            Ok(Prefix::Partial(body)) => (Request::from_parts(parts, body), Bytes::new()),
            Err(_) => {
                // A deferred shape rejection makes the wrapped stream fail on
                // purpose; answer with it, not the generic read failure (#2237).
                if let Some(r) = deferred_shape
                    .as_ref()
                    .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).take())
                {
                    return rejection_response(r, &path);
                }
                return body_read_failure(&path);
            }
        }
    } else {
        (req, Bytes::new())
    };

    let res = next.run(req).await;
    if let Some(slot) = deferred_shape {
        let rejected = slot.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(r) = rejected {
            return rejection_response(r, &path);
        }
    }
    let status = res.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return res;
    }
    if is_problem_json(&res) {
        return scrub_problem(res, &path).await;
    }
    // A plain JSON error (not a problem detail) becomes a problem detail that
    // keeps its fields as extensions, with every leaky string sanitized.
    let is_plain_json = res
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/json"));
    if is_plain_json {
        return json_error_to_problem(res, &method, &path).await;
    }

    let (parts, body) = res.into_parts();
    let status = parity_status(status);
    let title = http_layer_title(status);
    let Ok(bytes) = axum::body::to_bytes(body, MAX_REWRITE_BYTES).await else {
        return titled_problem_response(
            status,
            title,
            "The request could not be processed.",
            &path,
            None,
        );
    };
    let template = Response::from_parts(parts, Body::empty());
    let raw = String::from_utf8_lossy(&bytes);
    let title = if status == StatusCode::BAD_REQUEST {
        decode_title(&raw)
    } else {
        title
    };
    let detail = if is_untagged_mismatch(&raw) {
        camunda_detail(&method, &path, &request_bytes).unwrap_or_else(|| sanitize_detail(&raw))
    } else if raw.trim().is_empty() {
        default_detail(status, &method, &path)
    } else {
        sanitize_detail(&raw)
    };
    titled_problem_response(status, title, &detail, &path, Some(&template))
}

/// The problem-detail response for a pre-handler [`Rejection`].
///
/// [`Rejection`]: nanobpmn_request_diagnostics::camunda_request::Rejection
fn rejection_response(
    r: nanobpmn_request_diagnostics::camunda_request::Rejection,
    path: &str,
) -> Response {
    let status = StatusCode::from_u16(r.status).unwrap_or(StatusCode::BAD_REQUEST);
    titled_problem_response(status, r.title, &r.detail, path, None)
}

/// Whether `body` carries no bytes, reading only up to its first non-empty
/// chunk; the returned body is byte-identical to the original.
async fn peek_is_empty(body: Body) -> Result<(Body, bool), axum::Error> {
    use futures_util::StreamExt as _;
    let mut stream = body.into_data_stream();
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut empty = true;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let non_empty = !chunk.is_empty();
        chunks.push(chunk);
        if non_empty {
            empty = false;
            break;
        }
    }
    let prefix = futures_util::stream::iter(chunks.into_iter().map(Ok::<_, axum::Error>));
    Ok((Body::from_stream(prefix.chain(stream)), empty))
}

/// Bound on the bytes [`peek_first_non_ws`] buffers before it gives up and
/// forwards the body: a whitespace-only prefix must not be buffered without
/// limit ahead of the route's own body limit (#2237).
pub(crate) const PEEK_NON_WS_CAP: usize = 4096;

/// Reads `body` until its first non-whitespace byte, buffering at most `cap`
/// bytes, and returns a body byte-identical to the original (the read chunks
/// chained with the unread rest) plus that byte. The byte is absent when the
/// body is all whitespace or the cap is reached first; the body is then left
/// to the handler's extractor (and its body limit).
pub(crate) async fn peek_first_non_ws(
    body: Body,
    cap: usize,
) -> Result<(Body, Vec<u8>), axum::Error> {
    use futures_util::StreamExt as _;
    let mut stream = body.into_data_stream();
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut first = Vec::new();
    let mut total: usize = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        total = total.saturating_add(chunk.len());
        let found = chunk.iter().find(|b| !b.is_ascii_whitespace()).copied();
        chunks.push(chunk);
        if let Some(b) = found {
            first.push(b);
            break;
        }
        if total >= cap {
            break;
        }
    }
    let prefix = futures_util::stream::iter(chunks.into_iter().map(Ok::<_, axum::Error>));
    Ok((Body::from_stream(prefix.chain(stream)), first))
}

/// Where [`shape_enforcing`] records a deferred shape rejection.
pub(crate) type ShapeSlot = std::sync::Arc<
    std::sync::Mutex<Option<nanobpmn_request_diagnostics::camunda_request::Rejection>>,
>;

/// Wraps `body` so its first non-whitespace byte is checked against
/// [`body_shape_rejection`] as it streams past, without buffering. A rejected
/// shape is recorded in the returned slot and the stream fails at that byte,
/// so the extractor never deserializes it; the guard then answers with the
/// recorded rejection.
///
/// [`body_shape_rejection`]: nanobpmn_request_diagnostics::camunda_request::body_shape_rejection
pub(crate) fn shape_enforcing(
    body: Body,
    method: Method,
    path: String,
    content_type: Option<String>,
) -> (Body, ShapeSlot) {
    use futures_util::StreamExt as _;
    let slot: ShapeSlot = std::sync::Arc::default();
    let record = slot.clone();
    let mut decided = false;
    let stream = body.into_data_stream().map(move |chunk| {
        let chunk = chunk?;
        if !decided && let Some(b) = chunk.iter().find(|b| !b.is_ascii_whitespace()).copied() {
            decided = true;
            if let Some(r) = nanobpmn_request_diagnostics::camunda_request::body_shape_rejection(
                method.as_str(),
                &path,
                content_type.as_deref(),
                &[b],
            ) {
                *record.lock().unwrap_or_else(|e| e.into_inner()) = Some(r);
                return Err(axum::Error::new(std::io::Error::other(
                    "request body is not a JSON object",
                )));
            }
        }
        Ok(chunk)
    });
    (Body::from_stream(stream), slot)
}

/// Result of [`read_prefix`].
enum Prefix {
    /// The whole body fit within the cap.
    Complete(Bytes),
    /// The body is longer than the cap: the read prefix chained with the
    /// unread remainder, byte-identical to the original body.
    Partial(Body),
}

/// Reads `body` up to `cap` bytes without ever losing data: either the whole
/// body, or a replacement body carrying the prefix plus the rest of the stream.
async fn read_prefix(body: Body, cap: usize) -> Result<Prefix, axum::Error> {
    use futures_util::StreamExt as _;
    let mut stream = body.into_data_stream();
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut total: usize = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        total = total.saturating_add(chunk.len());
        chunks.push(chunk);
        if total > cap {
            let prefix = futures_util::stream::iter(chunks.into_iter().map(Ok::<_, axum::Error>));
            return Ok(Prefix::Partial(Body::from_stream(prefix.chain(stream))));
        }
    }
    Ok(Prefix::Complete(Bytes::from(chunks.concat())))
}

/// A plain `application/json` error object (e.g. the response-contract
/// guard's 500) becomes a problem detail: the Camunda fields are added and
/// every original field is kept as a problem-detail extension. A body that is
/// not a JSON object is replaced by a generic problem detail.
async fn json_error_to_problem(res: Response, method: &Method, path: &str) -> Response {
    let status = res.status();
    let (parts, body) = res.into_parts();
    let template = Response::from_parts(parts, Body::empty());
    let Ok(bytes) = axum::body::to_bytes(body, MAX_REWRITE_BYTES).await else {
        return problem_response(
            parity_status(status),
            "The request could not be processed.",
            path,
            Some(&template),
        );
    };
    let Ok(serde_json::Value::Object(mut object)) = serde_json::from_slice(&bytes) else {
        return problem_response(
            parity_status(status),
            &default_detail(status, method, path),
            path,
            Some(&template),
        );
    };
    let status = parity_status(status);
    let detail = ["detail", "message", "error"]
        .iter()
        .find_map(|k| object.get(*k).and_then(|v| v.as_str()))
        .map(sanitize_detail)
        .unwrap_or_else(|| {
            status
                .canonical_reason()
                .unwrap_or("The request could not be processed.")
                .to_string()
        });
    for value in object.values_mut() {
        scrub_leaks(value);
    }
    object.insert("type".into(), "about:blank".into());
    object.insert("title".into(), title_for_status(status.as_u16()).into());
    object.insert("status".into(), status.as_u16().into());
    object.insert("detail".into(), detail.into());
    object.insert("instance".into(), path.into());
    let mut res = problem_response(status, "", path, Some(&template));
    *res.body_mut() = Body::from(serde_json::Value::Object(object).to_string());
    res
}

/// Sanitizes, recursively, every string in `value` that carries a
/// [`LEAK_MARKERS`] entry; a string still leaky after sanitizing is replaced
/// by a generic message, so no marker can survive.
fn scrub_leaks(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(s) if leaks(s) => {
            let clean = sanitize_detail(s);
            *s = if leaks(&clean) {
                "The request could not be processed.".to_string()
            } else {
                clean
            };
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(scrub_leaks),
        serde_json::Value::Object(map) => map.values_mut().for_each(scrub_leaks),
        _ => {}
    }
}

/// A handler- or extractor-built problem detail passes through, except that a
/// `detail` carrying extractor / Rust text is sanitized and an empty
/// `instance` is set to the request path (as Camunda does). A problem detail
/// larger than [`MAX_REWRITE_BYTES`] is forwarded unchanged, headers included.
async fn scrub_problem(res: Response, path: &str) -> Response {
    let (parts, body) = res.into_parts();
    let bytes = match read_prefix(body, MAX_REWRITE_BYTES).await {
        Ok(Prefix::Complete(bytes)) => bytes,
        Ok(Prefix::Partial(body)) => return Response::from_parts(parts, body),
        Err(_) => {
            return problem_response(
                parts.status,
                "The request could not be processed.",
                path,
                None,
            );
        }
    };
    let Ok(serde_json::Value::Object(mut problem)) = serde_json::from_slice(&bytes) else {
        return Response::from_parts(parts, Body::from(bytes));
    };
    let mut changed = false;
    // A decode rejection (the strict extractors title it `Bad Request`) is a
    // validation failure when it names a missing field, as in Camunda.
    if problem.get("title").and_then(|t| t.as_str()) == Some(BAD_REQUEST_TITLE) {
        let raw = problem.get("detail").and_then(|d| d.as_str()).unwrap_or("");
        let title = decode_title(raw);
        if title != BAD_REQUEST_TITLE {
            problem.insert("title".into(), title.into());
            changed = true;
        }
    }
    if let Some(detail) = problem.get("detail").and_then(|d| d.as_str())
        && leaks(detail)
    {
        let clean = public_detail(detail);
        problem.insert("detail".into(), clean.into());
        changed = true;
    }
    // Camunda titles are the gRPC status names; a free-text title ("Invalid
    // data", "Not Found", ...) becomes the status's Camunda title, keeping the
    // old title as the detail when the detail is empty.
    let title = problem.get("title").and_then(|t| t.as_str()).unwrap_or("");
    if !CAMUNDA_TITLES.contains(&title) {
        let old = title.to_string();
        let empty_detail = problem
            .get("detail")
            .and_then(|d| d.as_str())
            .is_none_or(str::is_empty);
        if empty_detail && !old.is_empty() {
            problem.insert("detail".into(), old.into());
        }
        problem.insert(
            "title".into(),
            title_for_status(parts.status.as_u16()).into(),
        );
        changed = true;
    }
    if problem
        .get("instance")
        .and_then(|i| i.as_str())
        .is_none_or(str::is_empty)
    {
        problem.insert("instance".into(), path.into());
        changed = true;
    }
    if !changed {
        return Response::from_parts(parts, Body::from(bytes));
    }
    let mut parts = parts;
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    Response::from_parts(
        parts,
        Body::from(serde_json::Value::Object(problem).to_string()),
    )
}

fn default_detail(status: StatusCode, method: &Method, path: &str) -> String {
    match status {
        StatusCode::NOT_FOUND => format!("No endpoint {method} {path}."),
        StatusCode::METHOD_NOT_ALLOWED => {
            format!("Method '{method}' is not supported.")
        }
        StatusCode::PAYLOAD_TOO_LARGE => {
            "The request body exceeds the maximum allowed size.".to_string()
        }
        other => other
            .canonical_reason()
            .unwrap_or("The request could not be processed.")
            .to_string(),
    }
}

#[cfg(test)]
#[path = "error_parity_tests.rs"]
mod tests;
