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
//! * the Camunda `title` for that status ([`title_for_status`]),
//! * a `detail` stripped of extractor prefixes and Rust type names
//!   ([`sanitize_detail`]), and with Camunda's validation wording for the
//!   cases it is known ([`camunda_detail`]),
//! * `instance` set to the request path.
//!
//! Handler-produced problem details (domain rejections) pass through untouched.
//!
//! ## Parity table (documented deviations)
//!
//! | Case | Camunda 8 | nano-bpm |
//! |---|---|---|
//! | `POST /v2/process-instances` `{}` | 400 `INVALID_ARGUMENT`, `At least one of [processDefinitionId, processDefinitionKey] is required.` | identical |
//! | missing required field `f` | 400 `INVALID_ARGUMENT`, `No f provided.` | identical |
//! | malformed JSON / wrong field type | 400 `INVALID_ARGUMENT`, Jackson parse message | 400 `INVALID_ARGUMENT`, serde message without type names (wording differs: different JSON parser) |
//! | missing/wrong `Content-Type` | 415 `Unsupported Media Type` | identical status/title; detail wording differs |
//! | unknown route | 404 `NOT_FOUND` | identical status/title |
//! | wrong method | 405 `Method Not Allowed` | identical status/title |
//! | oversized body | 413 `Payload Too Large` | identical status/title |

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderValue, Method, StatusCode, header::CONTENT_TYPE};
use axum::middleware::Next;
use axum::response::Response;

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

/// `oneOf` request bodies whose "no variant matched" rejection Camunda answers
/// with an "at least one of" validation message: `(method, path, fields)`.
const ONE_OF_REQUIRED: &[(&str, &str, &[&str])] = &[(
    "POST",
    "/v2/process-instances",
    &["processDefinitionId", "processDefinitionKey"],
)];

/// The Camunda `title` for an error status (the gRPC status name Zeebe maps
/// to, or Spring's reason phrase for the HTTP-layer errors).
pub(crate) fn title_for_status(status: u16) -> &'static str {
    match status {
        400 | 422 => "INVALID_ARGUMENT",
        401 => "UNAUTHORIZED",
        403 => "FORBIDDEN",
        404 => "NOT_FOUND",
        405 => "Method Not Allowed",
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
    "Method Not Allowed",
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

/// Axum extractor rejection prefixes, stripped before classifying a diagnostic.
const EXTRACTOR_PREFIXES: [&str; 6] = [
    "Failed to deserialize the JSON body into the target type: ",
    "Failed to parse the request body as JSON: ",
    "Failed to deserialize query string: ",
    "Failed to deserialize form: ",
    "Failed to buffer the request body: ",
    "Invalid URL: ",
];

/// Strips axum extractor prefixes and Rust type names from a rejection text.
pub(crate) fn sanitize_detail(raw: &str) -> String {
    let mut text = raw.trim().to_string();
    for prefix in EXTRACTOR_PREFIXES {
        if let Some(rest) = text.strip_prefix(prefix) {
            text = rest.to_string();
        }
    }
    // Classify on the diagnostic's leading phrase only, never a substring:
    // a quoted rejected value may itself contain these phrases.
    let diag = diagnostic(&text);
    // `missing field `x`` → Camunda's `No x provided.`
    if let Some(field) = diag
        .strip_prefix("missing field `")
        .and_then(|rest| rest.split('`').next())
    {
        return format!("No {field} provided.");
    }
    if is_untagged_mismatch(diag) {
        return "The request body does not match any of the accepted shapes for this operation."
            .to_string();
    }
    if text == "Expected request with `Content-Type: application/json`" {
        return "Content-Type is not supported; expected 'application/json'.".to_string();
    }
    if text.starts_with("length limit exceeded") {
        return "The request body exceeds the maximum allowed size.".to_string();
    }
    strip_type_names(&text)
}

/// Removes `struct Foo` / `enum Foo` mentions and Rust primitive type names.
fn strip_type_names(text: &str) -> String {
    let mut out = Vec::new();
    let mut words = text.split(' ').peekable();
    while let Some(word) = words.next() {
        if matches!(word, "struct" | "enum" | "untagged") {
            // Drop the keyword and, for `untagged enum X`, the following words
            // up to and including the type name.
            while let Some(next) = words.peek() {
                let is_kw = matches!(*next, "enum" | "struct");
                words.next();
                if !is_kw {
                    break;
                }
            }
            out.push("value");
            continue;
        }
        out.push(rust_type_to_json(word));
    }
    out.join(" ")
}

/// Whether `text` leaks extractor / Rust text: a [`LEAK_MARKERS`] entry, or a
/// bare Rust primitive name in a serde expectation (`expected i32`), detected
/// with the same mapping [`rust_type_to_json`] uses to rewrite it.
pub(crate) fn leaks(text: &str) -> bool {
    if LEAK_MARKERS.iter().any(|m| text.contains(m)) {
        return true;
    }
    let mut words = text.split_whitespace();
    while let Some(word) = words.next() {
        if word == "expected"
            && let Some(next) = words.clone().next()
            && rust_type_to_json(next) != next
        {
            return true;
        }
    }
    false
}

fn rust_type_to_json(word: &str) -> &str {
    let bare = word.trim_matches(|c: char| c == '`' || c == ',' || c == '.');
    match bare {
        "u8" | "u16" | "u32" | "u64" | "u128" | "usize" | "i8" | "i16" | "i32" | "i64" | "i128"
        | "isize" => "`number`",
        "f32" | "f64" => "`number`",
        "bool" => "`boolean`",
        "String" | "str" => "`string`",
        _ => word,
    }
}

/// The serde diagnostic with any leading `a.b[0]: ` field path removed. A path
/// carries no spaces or quotes, so a rejected value is never mistaken for it.
fn diagnostic(text: &str) -> &str {
    if let Some((path, rest)) = text.split_once(": ")
        && !path.is_empty()
        && !path.contains([' ', '"', '`', '\''])
    {
        return rest;
    }
    text
}

/// Whether `text` (extractor prefixes allowed) is serde's untagged-enum
/// mismatch diagnostic, matched by its leading phrase.
fn is_untagged_mismatch(text: &str) -> bool {
    let mut text = text.trim();
    for prefix in EXTRACTOR_PREFIXES {
        if let Some(rest) = text.strip_prefix(prefix) {
            text = rest;
        }
    }
    diagnostic(text).starts_with("data did not match any variant of untagged enum")
}

/// Camunda's validation wording for a `oneOf` body that matched no variant,
/// when the request carried none of the variant-selecting fields.
pub(crate) fn camunda_detail(method: &Method, path: &str, request_body: &[u8]) -> Option<String> {
    let (_, _, fields) = ONE_OF_REQUIRED
        .iter()
        .find(|(m, p, _)| *m == method.as_str() && *p == path)?;
    let value: serde_json::Value = serde_json::from_slice(request_body).ok()?;
    let object = value.as_object()?;
    if fields
        .iter()
        .any(|f| object.get(*f).is_some_and(|v| !v.is_null()))
    {
        return None;
    }
    Some(format!(
        "At least one of [{}] is required.",
        fields.join(", ")
    ))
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
    let body = serde_json::json!({
        "type": "about:blank",
        "title": title_for_status(status.as_u16()),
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

/// Axum middleware rewriting every non-problem-detail `/v2` error response
/// into a Camunda-shaped problem detail.
pub(crate) async fn guard(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    if !path.starts_with("/v2/") && path != "/v2" {
        return next.run(req).await;
    }
    let method = req.method().clone();

    // Only `oneOf` creation bodies need the request to tailor the detail.
    let inspect = ONE_OF_REQUIRED
        .iter()
        .any(|(m, p, _)| *m == method.as_str() && *p == path);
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
                return problem_response(
                    StatusCode::BAD_REQUEST,
                    "Failed to read the request body.",
                    &path,
                    None,
                );
            }
        }
    } else {
        (req, Bytes::new())
    };

    let res = next.run(req).await;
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
    let Ok(bytes) = axum::body::to_bytes(body, MAX_REWRITE_BYTES).await else {
        return problem_response(
            parity_status(status),
            "The request could not be processed.",
            &path,
            None,
        );
    };
    let template = Response::from_parts(parts, Body::empty());
    let raw = String::from_utf8_lossy(&bytes);
    let detail = if is_untagged_mismatch(&raw) {
        camunda_detail(&method, &path, &request_bytes).unwrap_or_else(|| sanitize_detail(&raw))
    } else if raw.trim().is_empty() {
        default_detail(status, &method, &path)
    } else {
        sanitize_detail(&raw)
    };
    problem_response(parity_status(status), &detail, &path, Some(&template))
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

/// Extractor / Rust text that must never reach a client in an error body.
pub(crate) const LEAK_MARKERS: &[&str] = &[
    "Failed to deserialize",
    "Failed to parse the request body",
    "untagged enum",
    "struct ",
    "enum ",
    "`u64`",
    "`i64`",
    "`i32`",
    "Invalid URL",
    "missing field `",
];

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
    if let Some(detail) = problem.get("detail").and_then(|d| d.as_str())
        && leaks(detail)
    {
        let clean = sanitize_detail(detail);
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
            format!("Request method '{method}' is not supported.")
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
