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

/// Camunda's `title` for a body that was read but failed validation (a
/// missing required property: `No x provided.`).
pub const INVALID_ARGUMENT_TITLE: &str = "INVALID_ARGUMENT";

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
