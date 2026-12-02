//! Camunda's request checks that run before the handler (#2237): media type,
//! path-key conversion, missing body, required query parameters and the
//! top-level body shape, in the order Camunda 8.10 applies them.
//!
//! The facts come from the spec through the generated [`REQUEST_ROUTES`]
//! table (`make generate`). The constants below record where the live Camunda
//! deviates from what its own spec says; each one was observed on
//! `camunda/camunda:8.10.6` with the live differential
//! (`live_camunda_error_corpus_differential`). The native gateway's
//! error-parity layer and the engine-wasm REST driver both call
//! [`pre_handler_rejection`] and [`body_shape_rejection`], so both surfaces
//! answer a malformed request the same way.
//!
//! [`REQUEST_ROUTES`]: crate::request_routes

use crate::{BAD_REQUEST_TITLE, INVALID_ARGUMENT_TITLE};

/// Whether an operation takes a request body, per the spec.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestBody {
    /// No `requestBody`.
    None,
    /// `requestBody` without `required: true`.
    Optional,
    /// `requestBody` with `required: true`.
    Required,
}

/// One operation's request facts: `(method, normalized path, body, accepted
/// media types, required query parameters)`.
pub type RequestRoute = (
    &'static str,
    &'static str,
    RequestBody,
    &'static [&'static str],
    &'static [&'static str],
);

/// Every operation's request facts, from the spec-derived checked-in table.
pub fn request_routes() -> impl Iterator<Item = RequestRoute> {
    crate::request_routes::REQUEST_ROUTES.iter().copied()
}

/// Path parameters Camunda converts to a Java `long` although the spec does
/// not type them `LongKey`: `(method, path, segment index, name)`.
pub const LONG_KEY_ADDED: &[(&str, &str, usize, &str)] = &[
    ("GET", "/v2/resources/{}", 3, "resourceKey"),
    ("GET", "/v2/resources/{}/content", 3, "resourceKey"),
    ("GET", "/v2/resources/{}/content/binary", 3, "resourceKey"),
];

/// `LongKey` path parameters Camunda does NOT convert (a non-numeric value is
/// looked up and answered `404`): `(method, path, name)`.
pub const LONG_KEY_REMOVED: &[(&str, &str, &str)] = &[("GET", "/v2/audit-logs/{}", "auditLogKey")];

/// Operations whose spec body is required but which Camunda serves without
/// one (no `415` for a missing `Content-Type`): `(method, path)`.
pub const BODY_OPTIONAL_ON_CAMUNDA: &[(&str, &str)] =
    &[("POST", "/v2/element-instances/{}/incidents/search")];

/// Operations whose spec body is optional but which Camunda requires (`415`
/// for a missing `Content-Type`): `(method, path)`.
pub const BODY_REQUIRED_ON_CAMUNDA: &[(&str, &str)] = &[
    ("POST", "/v2/cluster-variables/search"),
    ("POST", "/v2/groups"),
    ("POST", "/v2/mapping-rules"),
    ("POST", "/v2/roles"),
];

/// `PUT` operations Camunda checks like `POST`: the media type first (a
/// missing `Content-Type` is `415`, not "Required request body is missing"):
/// `(method, path)`.
pub const MEDIA_TYPE_FIRST_ON_PUT: &[(&str, &str)] = &[
    ("PUT", "/v2/clock"),
    ("PUT", "/v2/element-instances/{}/variables"),
];

/// Path parameters Camunda validates against their spec pattern before the
/// handler, answering `400 INVALID_ARGUMENT`: `(method, path, segment index,
/// name, Camunda's pattern wording, example)`.
pub const PATTERN_CHECKED_PARAMS: &[(&str, &str, usize, &str, &str, &str)] = &[(
    "GET",
    "/v2/decision-instances/{}",
    3,
    "decisionEvaluationInstanceKey",
    r"^\d+-\d+$",
    "2251799813684367-1",
)];

/// A rejection Camunda answers before the handler runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rejection {
    /// HTTP status.
    pub status: u16,
    /// ProblemDetail `title`.
    pub title: &'static str,
    /// ProblemDetail `detail`.
    pub detail: String,
}

impl Rejection {
    fn bad_request(detail: String) -> Self {
        Self {
            status: 400,
            title: BAD_REQUEST_TITLE,
            detail,
        }
    }

    fn unsupported_media_type(content_type: Option<&str>) -> Self {
        Self {
            status: 415,
            title: "Unsupported Media Type",
            detail: format!(
                "Content-Type '{}' is not supported.",
                content_type.unwrap_or("null")
            ),
        }
    }
}

/// The request facts of the operation `method path` resolves to, with the
/// observed Camunda body requirement applied.
fn route(method: &str, path: &str) -> Option<RequestRoute> {
    let (m, template) = crate::resolve_template(method, path)?;
    let (rm, rp, body, types, query) =
        request_routes().find(|(rm, rp, ..)| *rm == m && *rp == template)?;
    let listed = |list: &[(&str, &str)]| list.iter().any(|(lm, lp)| *lm == m && *lp == template);
    let body = if listed(BODY_OPTIONAL_ON_CAMUNDA) {
        RequestBody::Optional
    } else if listed(BODY_REQUIRED_ON_CAMUNDA) {
        RequestBody::Required
    } else {
        body
    };
    Some((rm, rp, body, types, query))
}

/// The media type of a `Content-Type` header value, without parameters,
/// lower-cased.
fn essence(content_type: &str) -> String {
    content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

/// The media-type rejection for a body-carrying operation, if any: a missing
/// `Content-Type` on a required body (`null`), or one the operation does not
/// accept.
fn media_type_rejection(
    body: RequestBody,
    types: &[&str],
    content_type: Option<&str>,
) -> Option<Rejection> {
    if types.is_empty() {
        return None;
    }
    match content_type {
        None => (body == RequestBody::Required).then(|| Rejection::unsupported_media_type(None)),
        Some(ct) => {
            let essence = essence(ct);
            (!types.contains(&essence.as_str()))
                .then(|| Rejection::unsupported_media_type(Some(ct)))
        }
    }
}

/// Whether the query string carries parameter `name` (with any value). Names
/// are form-urlencoded-decoded first (`%XX`, `+` as space), as the handler's
/// query extractor decodes them.
fn has_query_param(query: &str, name: &str) -> bool {
    query
        .split('&')
        .any(|pair| decode_query_component(pair.split('=').next().unwrap_or_default()) == name)
}

/// Decodes one `application/x-www-form-urlencoded` component: `+` is a space
/// and a valid `%XX` escape is its byte; anything else is kept verbatim.
/// Invalid UTF-8 is replaced lossily, like the extractor.
fn decode_query_component(raw: &str) -> String {
    fn hex(b: u8) -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    }
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'+' {
            out.push(b' ');
            i += 1;
        } else if b == b'%'
            && let (Some(h), Some(l)) = (
                bytes.get(i + 1).copied().and_then(hex),
                bytes.get(i + 2).copied().and_then(hex),
            )
        {
            out.push(h * 16 + l);
            i += 3;
        } else {
            out.push(b);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Camunda's answer to `method path?query` that is decided before the handler
/// runs (and before the body is read), or `None` to let the handler answer.
/// `content_type` is the request's `Content-Type` header, `body_empty` whether
/// the request carries no body bytes.
///
/// The order is Camunda's: on `POST`/`PATCH` the media type is checked first,
/// then path keys are converted; on `PUT` path keys are converted first, then
/// a missing body (`400 Required request body is missing`) or the media type
/// is checked. Then pattern-validated path parameters and required query
/// parameters.
pub fn pre_handler_rejection(
    method: &str,
    path: &str,
    query: Option<&str>,
    content_type: Option<&str>,
    body_empty: bool,
) -> Option<Rejection> {
    let route = route(method, path);
    let is_put = method.eq_ignore_ascii_case("PUT")
        && !route.is_some_and(|(m, p, ..)| MEDIA_TYPE_FIRST_ON_PUT.contains(&(m, p)));
    if let Some((_, _, body, types, _)) = route
        && !is_put
        && let Some(rejection) = media_type_rejection(body, types, content_type)
    {
        return Some(rejection);
    }
    if let Some((name, value)) = crate::invalid_long_key_param(method, path) {
        return Some(Rejection::bad_request(format!(
            "Failed to convert '{name}' with value: '{value}'"
        )));
    }
    let (m, template, body, types, required_query) = route?;
    if is_put {
        if body == RequestBody::Required && body_empty {
            return Some(Rejection::bad_request(
                "Required request body is missing".to_string(),
            ));
        }
        if let Some(rejection) = media_type_rejection(body, types, content_type) {
            return Some(rejection);
        }
    }
    for (pm, pp, index, name, pattern, example) in PATTERN_CHECKED_PARAMS {
        if *pm != m || *pp != template {
            continue;
        }
        let value = crate::percent_decode(path.split('/').nth(*index).unwrap_or_default());
        if !matches_digits_dash_digits(&value) {
            return Some(Rejection {
                status: 400,
                title: INVALID_ARGUMENT_TITLE,
                detail: format!(
                    "The provided {name} '{value}' is not a valid {}. Expected a value \
                     matching the pattern '{pattern}' (e.g. '{example}').",
                    words(name)
                ),
            });
        }
    }
    let query = query.unwrap_or_default();
    required_query
        .iter()
        .find(|name| !has_query_param(query, name))
        .map(|name| Rejection::bad_request(format!("Required parameter '{name}' is not present.")))
}

/// `^\d+-\d+$`, the one pattern in [`PATTERN_CHECKED_PARAMS`].
fn matches_digits_dash_digits(value: &str) -> bool {
    let Some((left, right)) = value.split_once('-') else {
        return false;
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    digits(left) && digits(right)
}

/// `decisionEvaluationInstanceKey` -> `decision evaluation instance key`.
fn words(name: &str) -> String {
    let mut out = String::new();
    for c in name.chars() {
        if c.is_ascii_uppercase() {
            out.push(' ');
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// Camunda's answer to a JSON body whose top-level value is not an object
/// (`[1]`, `"x"`, `1`, `true`): `400 Bad Request "Request property [] cannot
/// be parsed"`, decided after the [`pre_handler_rejection`] checks and before
/// the handler. `body` is (a prefix of) the request body; only its first
/// non-whitespace byte is read, so a scalar followed by garbage (`[1]x`) is
/// rejected the same way, as on Camunda. `None` for an object, `null`, an
/// empty body, a non-JSON `Content-Type`, an operation without a JSON body,
/// or a `oneOf` body ([`crate::ONE_OF_REQUIRED`]), which Camunda answers with
/// its "at least one of" message instead.
pub fn body_shape_rejection(
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: &[u8],
) -> Option<Rejection> {
    if content_type.map(essence).as_deref() != Some("application/json") {
        return None;
    }
    let (_, _, _, types, _) = route(method, path)?;
    if !types.contains(&"application/json") || crate::one_of_required_fields(method, path).is_some()
    {
        return None;
    }
    let first = body.iter().find(|b| !b.is_ascii_whitespace())?;
    matches!(first, b'[' | b'"' | b'-' | b'0'..=b'9' | b't' | b'f')
        .then(|| Rejection::bad_request("Request property [] cannot be parsed".to_string()))
}

#[cfg(test)]
mod tests {
    #[test]
    fn query_param_names_are_url_decoded() {
        assert!(super::has_query_param("%66rom=x&to=y", "from"));
        assert!(super::has_query_param("a+b=1", "a b"));
        assert!(super::has_query_param("from", "from"));
        assert!(!super::has_query_param("%6", "from"));
        assert!(!super::has_query_param("fro%6=x", "from"));
        assert_eq!(super::decode_query_component("%zz%4"), "%zz%4");
    }

    use super::*;

    fn known(method: &str, path: &str) -> bool {
        crate::resolve_template(method, path).is_some_and(|(m, p)| m == method && p == path)
    }

    /// Every observed-deviation entry names a real spec route, so a renamed
    /// or removed operation cannot leave a dead override behind.
    #[test]
    fn overrides_name_spec_routes() {
        for (m, p, ..) in LONG_KEY_ADDED {
            assert!(known(m, p), "{m} {p}");
        }
        for (m, p, _) in LONG_KEY_REMOVED {
            assert!(known(m, p), "{m} {p}");
        }
        for (m, p) in BODY_OPTIONAL_ON_CAMUNDA
            .iter()
            .chain(BODY_REQUIRED_ON_CAMUNDA)
            .chain(MEDIA_TYPE_FIRST_ON_PUT)
        {
            assert!(known(m, p), "{m} {p}");
        }
        for (m, p, ..) in PATTERN_CHECKED_PARAMS {
            assert!(known(m, p), "{m} {p}");
        }
        // Each LongKey override flips the spec: an added key is not already
        // LongKey, a removed one is.
        for (m, p, i, n) in LONG_KEY_ADDED {
            let (_, _, keys) = crate::long_key_routes()
                .find(|(rm, rp, _)| rm == m && rp == p)
                .unwrap_or_default();
            assert!(!keys.contains(&(*i, *n)), "{m} {p} {n} already LongKey");
            assert_eq!(p.split('/').nth(*i), Some("{}"), "{m} {p} segment {i}");
        }
        for (m, p, n) in LONG_KEY_REMOVED {
            let (_, _, keys) = crate::long_key_routes()
                .find(|(rm, rp, _)| rm == m && rp == p)
                .unwrap_or_default();
            assert!(keys.iter().any(|(_, k)| k == n), "{m} {p} {n} not LongKey");
        }
    }

    #[test]
    fn missing_content_type_on_required_body_is_415_before_key_conversion() {
        let r = pre_handler_rejection("POST", "/v2/jobs/not-a-key/error", None, None, true);
        assert_eq!(
            r.map(|r| (r.status, r.detail)),
            Some((415, "Content-Type 'null' is not supported.".into()))
        );
        // An optional body may be omitted.
        let r = pre_handler_rejection(
            "POST",
            "/v2/process-instances/1/cancellation",
            None,
            None,
            true,
        );
        assert_eq!(r, None);
        // Observed deviations from the spec's requirement.
        assert!(
            pre_handler_rejection(
                "POST",
                "/v2/element-instances/1/incidents/search",
                None,
                None,
                true
            )
            .is_none()
        );
        assert_eq!(
            pre_handler_rejection("POST", "/v2/groups", None, None, true).map(|r| r.status),
            Some(415)
        );
    }

    #[test]
    fn unaccepted_media_type_is_415() {
        let r = pre_handler_rejection(
            "POST",
            "/v2/deployments",
            None,
            Some("application/json"),
            false,
        );
        assert_eq!(
            r.map(|r| (r.status, r.detail)),
            Some((
                415,
                "Content-Type 'application/json' is not supported.".into()
            ))
        );
        let ok = pre_handler_rejection(
            "POST",
            "/v2/deployments",
            None,
            Some("multipart/form-data; boundary=x"),
            false,
        );
        assert_eq!(ok, None);
        let ok = pre_handler_rejection(
            "POST",
            "/v2/process-instances/search",
            None,
            Some("Application/JSON; charset=utf-8"),
            false,
        );
        assert_eq!(ok, None);
    }

    #[test]
    fn put_converts_keys_then_requires_the_body() {
        let r = pre_handler_rejection("PUT", "/v2/authorizations/not-a-key", None, None, true);
        assert_eq!(
            r.map(|r| r.detail),
            Some("Failed to convert 'authorizationKey' with value: 'not-a-key'".into())
        );
        let r = pre_handler_rejection("PUT", "/v2/groups/g1", None, None, true);
        assert_eq!(
            r.map(|r| (r.status, r.title, r.detail)),
            Some((
                400,
                BAD_REQUEST_TITLE,
                "Required request body is missing".into()
            ))
        );
        let r = pre_handler_rejection("PUT", "/v2/groups/g1", None, Some("text/plain"), false);
        assert_eq!(r.map(|r| r.status), Some(415));
        assert_eq!(
            pre_handler_rejection(
                "PUT",
                "/v2/groups/g1",
                None,
                Some("application/json"),
                false
            ),
            None
        );
        // Observed: these PUTs check the media type before the body.
        let r = pre_handler_rejection("PUT", "/v2/clock", None, None, true);
        assert_eq!(r.map(|r| r.status), Some(415));
    }

    #[test]
    fn long_key_overrides_apply() {
        assert_eq!(
            crate::invalid_long_key_param("GET", "/v2/resources/x/content"),
            Some(("resourceKey".into(), "x".into()))
        );
        assert_eq!(
            crate::invalid_long_key_param("GET", "/v2/audit-logs/x"),
            None
        );
        assert_eq!(
            crate::invalid_long_key_param("GET", "/v2/resources/1"),
            None
        );
    }

    #[test]
    fn required_query_parameters_in_spec_order() {
        let r = pre_handler_rejection(
            "GET",
            "/v2/system/usage-metrics",
            Some("startTime=x"),
            None,
            true,
        );
        assert_eq!(
            r.map(|r| (r.title, r.detail)),
            Some((
                BAD_REQUEST_TITLE,
                "Required parameter 'endTime' is not present.".into()
            ))
        );
        let r = pre_handler_rejection("GET", "/v2/system/usage-metrics", None, None, true);
        assert_eq!(
            r.map(|r| r.detail),
            Some("Required parameter 'startTime' is not present.".into())
        );
        assert_eq!(
            pre_handler_rejection(
                "GET",
                "/v2/system/usage-metrics",
                Some("startTime=a&endTime=b"),
                None,
                true
            ),
            None
        );
    }

    #[test]
    fn decision_instance_key_pattern() {
        let r = pre_handler_rejection("GET", "/v2/decision-instances/123", None, None, true);
        assert_eq!(
            r.map(|r| (r.title, r.detail)),
            Some((INVALID_ARGUMENT_TITLE, "The provided decisionEvaluationInstanceKey '123' is not a valid decision evaluation instance key. Expected a value matching the pattern '^\\d+-\\d+$' (e.g. '2251799813684367-1').".into()))
        );
        assert_eq!(
            pre_handler_rejection("GET", "/v2/decision-instances/1-2", None, None, true),
            None
        );
    }

    #[test]
    fn non_object_json_body_cannot_be_parsed() {
        let json = Some("application/json");
        for body in ["[1]", " \"x\"", "1", "-1", "true", "false", "[1]x"] {
            let r = body_shape_rejection(
                "POST",
                "/v2/process-instances/1/cancellation",
                json,
                body.as_bytes(),
            );
            assert_eq!(
                r.map(|r| r.detail),
                Some("Request property [] cannot be parsed".into()),
                "{body}"
            );
        }
        for body in ["{}", "null", "", "{"] {
            assert_eq!(
                body_shape_rejection(
                    "POST",
                    "/v2/process-instances/1/cancellation",
                    json,
                    body.as_bytes()
                ),
                None,
                "{body}"
            );
        }
        // `oneOf` bodies keep Camunda's "at least one of" answer.
        assert_eq!(
            body_shape_rejection("POST", "/v2/process-instances", json, b"[1]"),
            None
        );
        // Non-JSON media types are the media-type check's concern.
        assert_eq!(
            body_shape_rejection(
                "POST",
                "/v2/process-instances/1/cancellation",
                Some("text/plain"),
                b"[1]"
            ),
            None
        );
    }
}
