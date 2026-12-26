//! Formatting and sanitising of request-decoding diagnostics (#1799, #2173).
//!
//! A serde / extractor rejection text leaks Rust wording (`missing field`,
//! `struct Foo`, `expected u64`, axum's extractor prefixes). The REST gateway's
//! error-parity layer and the in-browser `engine-wasm` engine both turn such a
//! text into the public ProblemDetail `detail` through [`public_detail`], the
//! single implementation, so a missing property, an unknown property or a
//! wrong type gives the same public error on both surfaces.

/// The public ProblemDetail `detail` for a raw request-decoding diagnostic: a
/// text that [`leaks`] Rust/extractor wording is rewritten by
/// [`sanitize_detail`]; a clean text (e.g. the strict decoder's
/// ``unknown property `x` (not in the spec)``) passes through unchanged.
pub fn public_detail(raw: &str) -> String {
    if leaks(raw) {
        sanitize_detail(raw)
    } else {
        raw.to_string()
    }
}

/// axum's `JsonSyntaxError` rejection prefix: the native gateway's text for a
/// body that does not parse as JSON (#2034).
pub const JSON_SYNTAX_REJECTION_PREFIX: &str = "Failed to parse the request body as JSON: ";

/// The public `detail` for a NON-EMPTY JSON request body that is not valid
/// JSON (whitespace-only included), exactly as the native gateway's `Json`
/// extractor answers it; `None` for a zero-byte body (an absent body, as in
/// native `OptionalJson`) or a body that parses. Every JSON-body decoder off
/// the native gateway (WASM REST driver, WASM agent commands) checks syntax
/// through this, so a whitespace body is never mistaken for an absent one on
/// one surface and a syntax error on the other (#2173).
pub fn json_syntax_detail(raw: &str, parse_error: Option<&str>) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    parse_error.map(|e| public_detail(&format!("{JSON_SYNTAX_REJECTION_PREFIX}{e}")))
}

mod long_key_routes;

/// Camunda's `400 INVALID_ARGUMENT` detail for a user-task update carrying
/// neither an `action` nor a non-null `changeset` attribute, answered before
/// the task lookup (#2237, observed on 8.10.6). Both surfaces reject with it.
pub const USER_TASK_UPDATE_NO_DATA: &str = "No update data provided. Provide at least an \"action\" or a non-null value for a supported attribute in the \"changeset\".";
/// Whether a user-task update body (its serialized JSON) carries data: a
/// non-null `action`, or a `changeset` object with at least one non-null
/// attribute. The ONE implementation of the [`USER_TASK_UPDATE_NO_DATA`] rule,
/// shared by the native gateway and engine-wasm so they cannot drift.
pub fn user_task_update_has_data(body: &serde_json::Value) -> bool {
    let action = body.get("action").is_some_and(|a| !a.is_null());
    let changeset = body
        .get("changeset")
        .and_then(|c| c.as_object())
        .is_some_and(|o| o.values().any(|v| !v.is_null()));
    action || changeset
}
pub mod camunda_request;
mod request_routes;

/// One operation: `(method, normalized path, [(segment index, LongKey name)])`.
pub type LongKeyRoute = (&'static str, &'static str, &'static [(usize, &'static str)]);

/// Every operation as `(method, normalized path, LongKey path params)`, from
/// the spec-derived checked-in table (#2102).
pub fn long_key_routes() -> impl Iterator<Item = LongKeyRoute> {
    long_key_routes::LONG_KEY_ROUTES.iter().copied()
}

/// The route template (from [`long_key_routes`]) `method path` resolves to,
/// mirroring the router: the template with the most literal segments wins,
/// then the method must match (`HEAD` is served by `GET`).
fn resolve_template(method: &str, path: &str) -> Option<(&'static str, &'static str)> {
    let method = if method.eq_ignore_ascii_case("HEAD") {
        "GET"
    } else {
        method
    };
    let matches = |template: &str| template_matches(template, path);
    let specificity = |template: &str| template.split('/').filter(|t| *t != "{}").count();
    let best = long_key_routes()
        .filter(|(_, p, _)| matches(p))
        .map(|(_, p, _)| specificity(p))
        .max()?;
    long_key_routes()
        .find(|(m, p, _)| matches(p) && specificity(p) == best && *m == method)
        .map(|(m, p, _)| (m, p))
}

/// The first `LongKey` path parameter of the operation `method path` resolves
/// to whose value is not a Java `long`, as `(name, value)`. Camunda converts
/// these before the handler (and any body / media-type check) runs and
/// answers `400 Bad Request` (#2102). The ONE implementation: the native
/// gateway's error-parity layer and the engine-wasm REST driver both call it
/// (through [`camunda_request::pre_handler_rejection`]), so a malformed key
/// gives the same 400 on both surfaces.
///
/// The spec's `LongKey` typing is corrected by the observed Camunda
/// conversions in [`camunda_request::LONG_KEY_ADDED`] /
/// [`camunda_request::LONG_KEY_REMOVED`] (#2237).
pub fn invalid_long_key_param(method: &str, path: &str) -> Option<(String, String)> {
    let (m, template) = resolve_template(method, path)?;
    let (_, _, spec_keys) = long_key_routes().find(|(rm, rp, _)| *rm == m && *rp == template)?;
    let removed = |name: &str| {
        camunda_request::LONG_KEY_REMOVED
            .iter()
            .any(|(rm, rp, n)| *rm == m && *rp == template && *n == name)
    };
    let added = camunda_request::LONG_KEY_ADDED
        .iter()
        .filter(|(rm, rp, _, _)| *rm == m && *rp == template)
        .map(|(_, _, i, n)| (*i, *n));
    let mut keys: Vec<(usize, &str)> = spec_keys
        .iter()
        .copied()
        .filter(|(_, n)| !removed(n))
        .chain(added)
        .collect();
    keys.sort_unstable();
    keys.iter().find_map(|(index, name)| {
        let value = percent_decode(path.split('/').nth(*index)?);
        value
            .parse::<i64>()
            .is_err()
            .then(|| ((*name).to_string(), value))
    })
}

/// Percent-decode one path segment as the router does for path parameters.
/// Invalid escapes are kept verbatim; non-UTF-8 output is decoded lossily
/// (it can never parse as a key either way).
pub(crate) fn percent_decode(segment: &str) -> String {
    fn hex(b: u8) -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    }
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let decoded = (bytes[i] == b'%')
            .then(|| Some(hex(*bytes.get(i + 1)?)? * 16 + hex(*bytes.get(i + 2)?)?))
            .flatten();
        match decoded {
            Some(b) => {
                out.push(b);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `oneOf` request bodies whose "no variant matched" rejection Camunda answers
/// with an "at least one of" validation message: `(method, path, fields)`,
/// paths relative to `/v2`. A `{}` path segment matches any non-empty value.
/// Observed on Camunda 8.10 (#2102). The single table for the gateway and the
/// WASM surface.
pub const ONE_OF_REQUIRED: &[(&str, &str, &[&str])] = &[
    (
        "POST",
        "/process-instances",
        &["processDefinitionId", "processDefinitionKey"],
    ),
    (
        "POST",
        "/decision-definitions/evaluation",
        &["decisionDefinitionId", "decisionDefinitionKey"],
    ),
    (
        "POST",
        "/authorizations",
        &["resourceId", "resourcePropertyName"],
    ),
    (
        "PUT",
        "/authorizations/{}",
        &["resourceId", "resourcePropertyName"],
    ),
];

/// The variant-selecting fields of the [`ONE_OF_REQUIRED`] operation
/// `method path` (with or without the `/v2` prefix), if it is one.
pub fn one_of_required_fields(method: &str, path: &str) -> Option<&'static [&'static str]> {
    let path = path.strip_prefix("/v2").unwrap_or(path);
    ONE_OF_REQUIRED
        .iter()
        .find(|(m, t, _)| *m == method && template_matches(t, path))
        .map(|(_, _, fields)| *fields)
}

fn template_matches(template: &str, path: &str) -> bool {
    let mut t = template.split('/');
    let mut p = path.split('/');
    loop {
        match (t.next(), p.next()) {
            (None, None) => return true,
            (Some("{}"), Some(ps)) if !ps.is_empty() => {}
            (Some(ts), Some(ps)) if ts != "{}" && ts == ps => {}
            _ => return false,
        }
    }
}

/// Camunda's detail for a [`ONE_OF_REQUIRED`] operation whose body carries
/// none of its variant-selecting fields (`present(field)` says whether the
/// body has a non-null `field`); `None` for any other operation or body.
pub fn one_of_required_detail(
    method: &str,
    path: &str,
    present: impl Fn(&str) -> bool,
) -> Option<String> {
    let fields = one_of_required_fields(method, path)?;
    if fields.iter().any(|f| present(f)) {
        return None;
    }
    Some(format!(
        "At least one of [{}] is required",
        fields.join(", ")
    ))
}

/// Axum extractor rejection prefixes, stripped before classifying a diagnostic.
pub const EXTRACTOR_PREFIXES: [&str; 6] = [
    "Failed to deserialize the JSON body into the target type: ",
    JSON_SYNTAX_REJECTION_PREFIX,
    "Failed to deserialize query string: ",
    "Failed to deserialize form: ",
    "Failed to buffer the request body: ",
    "Invalid URL: ",
];

/// Camunda's `title` for a request body that could not be read (Spring's
/// `HttpMessageNotReadableException`: syntax error, wrong type, unknown
/// property, absent body), observed on Camunda 8.10 (#2102).
pub const BAD_REQUEST_TITLE: &str = "Bad Request";

/// Camunda's `title` for a request that matches no route (Spring's
/// reason phrase for an HTTP-layer 404, distinct from a domain `NOT_FOUND`).
pub const ROUTE_NOT_FOUND_TITLE: &str = "Not Found";

/// Camunda's `title` for a known path requested with an unsupported method.
pub const METHOD_NOT_ALLOWED_TITLE: &str = "Method Not Allowed";

/// Camunda's `title` for a body that was read but failed validation (a
/// missing required property: `No x provided.`).
pub const INVALID_ARGUMENT_TITLE: &str = "INVALID_ARGUMENT";

/// The RFC 9457 media type every gateway problem response carries — the
/// single source shared by the server's error layer and the auth gate (#2907).
pub const PROBLEM_JSON: &str = "application/problem+json";

/// The Camunda `title` for an error status (the gRPC status name Zeebe maps
/// to, or Spring's reason phrase for the HTTP-layer errors). Shared by the
/// server's error layer and the auth gate so the two cannot drift (#2907).
pub fn title_for_status(status: u16) -> &'static str {
    match status {
        400 | 422 => INVALID_ARGUMENT_TITLE,
        401 => "UNAUTHORIZED",
        403 => "FORBIDDEN",
        404 => "NOT_FOUND",
        405 => METHOD_NOT_ALLOWED_TITLE,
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

/// The Camunda `title` for a raw request-decoding diagnostic: a missing
/// required property is a validation failure ([`INVALID_ARGUMENT_TITLE`]);
/// every other decode failure is unreadable input ([`BAD_REQUEST_TITLE`]).
/// The single classifier for the gateway and the WASM surface (#2102).
pub fn decode_title(raw: &str) -> &'static str {
    let mut text = raw.trim();
    for prefix in EXTRACTOR_PREFIXES {
        if let Some(rest) = text.strip_prefix(prefix) {
            text = rest;
        }
    }
    let diag = diagnostic(text);
    if diag.starts_with("missing field `") || is_missing_field_detail(diag) {
        INVALID_ARGUMENT_TITLE
    } else {
        BAD_REQUEST_TITLE
    }
}

/// Whether `text` is already the public missing-field wording
/// (`No x provided.`, possibly several sentences).
fn is_missing_field_detail(text: &str) -> bool {
    text.starts_with("No ") && text.ends_with(" provided.") && !text.contains('`')
}

/// Strips axum extractor prefixes and Rust type names from a rejection text.
pub fn sanitize_detail(raw: &str) -> String {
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
pub fn leaks(text: &str) -> bool {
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
pub fn is_untagged_mismatch(text: &str) -> bool {
    let mut text = text.trim();
    for prefix in EXTRACTOR_PREFIXES {
        if let Some(rest) = text.strip_prefix(prefix) {
            text = rest;
        }
    }
    diagnostic(text).starts_with("data did not match any variant of untagged enum")
}

/// Extractor / Rust text that must never reach a client in an error body.
pub const LEAK_MARKERS: &[&str] = &[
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

#[cfg(test)]
mod tests {
    use super::invalid_long_key_param;

    #[test]
    fn long_key_guard_routes_like_the_router() {
        let bad = |m: &str, p: &str| invalid_long_key_param(m, p).map(|(n, _)| n);
        assert_eq!(
            bad("POST", "/v2/jobs/not-a-key/completion").as_deref(),
            Some("jobKey")
        );
        assert_eq!(
            bad("HEAD", "/v2/process-instances/x").as_deref(),
            Some("processInstanceKey")
        );
        // A literal segment beats a key template; a valid key passes.
        assert_eq!(bad("POST", "/v2/process-instances/search"), None);
        assert_eq!(bad("GET", "/v2/process-instances/123"), None);
        // An unrouted method or path is left to the router.
        assert_eq!(bad("PATCH", "/v2/process-instances/x"), None);
        assert_eq!(bad("GET", "/v2/no-such/x"), None);
        // Percent-decoded before reporting; out-of-range is not a long.
        assert_eq!(
            invalid_long_key_param("GET", "/v2/process-instances/a%20b"),
            Some(("processInstanceKey".to_string(), "a b".to_string()))
        );
        assert!(
            invalid_long_key_param("GET", "/v2/process-instances/9223372036854775808").is_some()
        );
    }

    use super::*;

    #[test]
    fn missing_field_becomes_camunda_wording() {
        assert_eq!(
            public_detail("missing field `jobKey`"),
            "No jobKey provided."
        );
    }

    #[test]
    fn clean_text_passes_through() {
        let raw = "unknown property `bogus` (not in the spec)";
        assert_eq!(public_detail(raw), raw);
    }

    #[test]
    fn decode_title_separates_validation_from_unreadable_input() {
        for raw in [
            "missing field `jobKey`",
            "Failed to deserialize the JSON body into the target type: history[0]: missing field `role`",
            "No jobKey provided.",
        ] {
            assert_eq!(decode_title(raw), INVALID_ARGUMENT_TITLE, "{raw}");
        }
        for raw in [
            "Failed to parse the request body as JSON: EOF while parsing an object at line 1 column 1",
            "invalid type: boolean `true`, expected a string",
            "unknown property `bogus` (not in the spec)",
            "request body is required",
            "invalid value: string \"missing field `x`\", expected y",
        ] {
            assert_eq!(decode_title(raw), BAD_REQUEST_TITLE, "{raw}");
        }
    }

    #[test]
    fn public_detail_never_leaks_for_serde_type_errors() {
        for raw in [
            "invalid type: string \"x\", expected u64",
            "invalid type: integer `9`, expected struct Foo",
            "history[0]: missing field `role`",
        ] {
            assert!(!leaks(&public_detail(raw)), "{raw}");
        }
    }
}

#[cfg(test)]
mod user_task_update_tests {
    use serde_json::json;

    use super::user_task_update_has_data as has;

    #[test]
    fn has_data_rule() {
        assert!(!has(&json!(null)));
        assert!(!has(&json!({})));
        assert!(!has(&json!({"changeset": {}})));
        assert!(!has(&json!({"changeset": null})));
        assert!(!has(&json!({"changeset": {"a": null}})));
        assert!(!has(&json!({"action": null})));
        assert!(has(&json!({"action": "x"})));
        assert!(has(&json!({"changeset": {"a": 1}})));
    }
}
