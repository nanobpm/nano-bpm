//! The maximum result window of offset paging (#3984).
//!
//! An offset page (`page.from`) is served by reading `from + limit` keys and
//! dropping the first `from`, so a deep offset costs O(offset) row reads per
//! shard. Like Camunda 8 search, every `/v2` search route refuses a page
//! whose `from + limit` exceeds the maximum result window with a `400` that
//! points the caller to cursor paging. The limit is the single
//! [`MAX_RESULT_WINDOW`] the read model's cost-scaling guard also measures.
//!
//! One layer enforces it for every route (`POST /v2/**/search`), so a new
//! search route is covered without code; `search_window_tests` drives every
//! spec search operation through the real router.

use axum::body::Body;
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
pub(crate) use nanobpmn_read_model::query::MAX_RESULT_WINDOW;

/// The `limit` a page request without one gets (the search spec default).
const DEFAULT_PAGE_LIMIT: u64 = 100;

/// Search request bodies are small; a larger body is left to the handler's
/// extractor, which applies its own limit.
const BODY_CAP: usize = 2 * 1024 * 1024;

/// Whether `method path` is a search route this guard covers.
pub(crate) fn is_search_route(method: &Method, path: &str) -> bool {
    method == Method::POST
        && path.starts_with("/v2/")
        && path.trim_end_matches('/').ends_with("/search")
}

/// The paging fields of a search request; every other property is ignored.
#[derive(serde::Deserialize)]
struct SearchEnvelope {
    #[serde(default)]
    page: Option<PageEnvelope>,
}

#[derive(serde::Deserialize)]
struct PageEnvelope {
    #[serde(default)]
    from: Option<serde_json::Value>,
    #[serde(default)]
    limit: Option<serde_json::Value>,
}

/// The `detail` of the rejection when `body`'s offset page reaches past the
/// maximum result window, `None` when the request is within it (or is not an
/// offset page, or is not JSON the handler will decode: the handler answers
/// that as usual).
pub(crate) fn window_violation(body: &[u8]) -> Option<String> {
    // A typed envelope, not a `Value`: unrelated properties are skipped
    // through `IgnoredAny` exactly as the handler's non-strict extractor
    // skips them, so a body the extractor accepts (e.g. one with a deeply
    // nested unknown property past `Value`'s recursion limit) is always
    // inspected here too.
    //
    // A body the typed envelope rejects (duplicate `page` / `from` / `limit`
    // keys) is normalised the way the strict extractor normalises it: through
    // a `Value`, where the last duplicate wins. So duplicates cannot hide the
    // offset the handler will finally see.
    let page = match serde_json::from_slice::<SearchEnvelope>(body) {
        Ok(envelope) => envelope.page?,
        Err(_) => {
            let mut value: serde_json::Value = serde_json::from_slice(body).ok()?;
            let page = value.get_mut("page")?.take();
            serde_json::from_value::<PageEnvelope>(page).ok()?
        }
    };
    let from = page.from.as_ref()?.as_u64()?;
    let limit = page
        .limit
        .as_ref()
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        // The handlers clamp `limit` to the window, so a lone large limit
        // is a full first page, never a rejection.
        .min(MAX_RESULT_WINDOW as u64);
    let end = from.saturating_add(limit);
    let max = MAX_RESULT_WINDOW as u64;
    (end > max).then(|| {
        format!(
            "page.from + page.limit = {end} exceeds the maximum result window of {max}; \
             page beyond it with a cursor (page.after / page.before) instead of an offset"
        )
    })
}

/// Axum middleware rejecting an offset page past [`MAX_RESULT_WINDOW`] on
/// every search route.
pub(crate) async fn layer(req: Request, next: Next) -> Response {
    if !is_search_route(req.method(), req.uri().path()) {
        return next.run(req).await;
    }
    let path = req.uri().path().to_string();
    let (parts, body) = req.into_parts();
    // An oversized body is forwarded losslessly so the handler's extractor
    // answers it (413) as before; only a stream-read failure is ours.
    let bytes = match crate::error_parity::read_prefix(body, BODY_CAP).await {
        Ok(crate::error_parity::Prefix::Complete(b)) => b,
        Ok(crate::error_parity::Prefix::Partial(rest)) => {
            return next.run(Request::from_parts(parts, rest)).await;
        }
        Err(_) => return crate::error_parity::body_read_failure(&path),
    };
    if let Some(detail) = window_violation(&bytes) {
        return crate::error_parity::problem_response(
            StatusCode::BAD_REQUEST,
            &detail,
            &path,
            None,
        );
    }
    next.run(Request::from_parts(parts, Body::from(bytes)))
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_bounds_from_plus_limit() {
        let ok = |b: &str| window_violation(b.as_bytes()).is_none();
        assert!(ok(r#"{"page":{"from":9900}}"#));
        assert!(!ok(r#"{"page":{"from":9901}}"#));
        assert!(ok(r#"{"page":{"from":9990,"limit":10}}"#));
        assert!(!ok(r#"{"page":{"from":9991,"limit":10}}"#));
        assert!(ok(r#"{"page":{"from":0,"limit":10000}}"#));
        assert!(!ok(r#"{"page":{"from":1,"limit":10000}}"#));
        assert!(ok(r#"{"page":{"from":0,"limit":50000}}"#));
        // Not an offset page, or not decodable: the handler decides.
        assert!(ok(r#"{"page":{"after":"x","limit":10000}}"#));
        assert!(ok(r#"{"page":{"limit":10000}}"#));
        assert!(ok("{}"));
        assert!(ok("not json"));
        assert!(!ok(&format!(r#"{{"page":{{"from":{}}}}}"#, u64::MAX)));
        // A deeply nested unknown property the extractor skips cannot hide
        // the offset from the guard.
        let deep = format!(
            r#"{{"x":{}{},"page":{{"from":20000}}}}"#,
            "[".repeat(130),
            "]".repeat(130)
        );
        assert!(!ok(&deep));
        // Duplicate paging keys: the last one wins, as in the extractor.
        assert!(!ok(r#"{"page":{"from":0,"from":20000}}"#));
        assert!(!ok(r#"{"page":{"from":0},"page":{"from":20000}}"#));
        assert!(!ok(
            r#"{"page":{"from":9900,"limit":10,"limit":100,"limit":200}}"#
        ));
        assert!(ok(r#"{"page":{"from":20000,"from":0}}"#));
    }

    #[test]
    fn only_v2_search_posts_are_guarded() {
        assert!(is_search_route(&Method::POST, "/v2/jobs/search"));
        assert!(is_search_route(&Method::POST, "/v2/groups/g/users/search/"));
        assert!(!is_search_route(&Method::GET, "/v2/jobs/search"));
        assert!(!is_search_route(&Method::POST, "/v2/jobs/activation"));
        assert!(!is_search_route(&Method::POST, "/console/jobs/search"));
    }
}
