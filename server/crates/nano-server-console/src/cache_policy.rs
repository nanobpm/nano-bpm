//! Console HTTP caching policy (issue #3423).
//!
//! The **single** place the console decides `Cache-Control`, applied as one
//! router-level layer by every console-serving entry point (the gateway in
//! `main.rs` and the standalone console) through [`apply_cache_policy`]. Without
//! it, responses carried no caching headers at all, and Safari (memory cache,
//! back-forward cache) replayed stale JSON — e.g. the Extensions page missed an
//! available update. Setting the policy per class, not per route, means a new
//! route cannot slip through without a header.
//!
//! The policy ([`cache_control_for`]):
//! - `/console/api/**` — `no-store` (live state reads; never reuse).
//! - SPA HTML (the shell at `/console`, client-side deep links, and any HTML
//!   fallback) — `no-cache`, so a redeploy's new asset hashes are picked up.
//! - Content-hashed `/console/assets/*` — `public, max-age=31536000, immutable`,
//!   only for a successful (2xx) non-HTML response; an asset error (401/403/
//!   404/503, …) is `no-store` so a transient failure is never pinned.
//! - Other `/console/*` static files (favicon, …) — `no-cache` (not hashed).
//!
//! A handler that set its own `Cache-Control` keeps it (explicit opt-out).

use axum::{
    extract::Request,
    http::{HeaderValue, header},
    middleware::Next,
    response::Response,
};

/// `Cache-Control` for live console API responses.
pub const NO_STORE: &str = "no-store";
/// `Cache-Control` for the SPA HTML shell and other non-hashed console files.
pub const NO_CACHE: &str = "no-cache";
/// `Cache-Control` for content-hashed SPA assets.
pub const IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// The `Cache-Control` the console applies to a response for `path` with the
/// given `Content-Type`, or `None` when the path is outside the console's SPA
/// and API surface (the layer then leaves the response untouched).
pub fn cache_control_for(
    path: &str,
    status: axum::http::StatusCode,
    content_type: Option<&str>,
) -> Option<&'static str> {
    if path == "/console/api" || path.starts_with("/console/api/") {
        return Some(NO_STORE);
    }
    // The app-view proxy relays a third-party app's own responses (and its own
    // caching decisions); the icon route sets its own header.
    if path.starts_with("/console/app-view/") || path.starts_with("/console/app-view-icon/") {
        return None;
    }
    if path != "/console" && !path.starts_with("/console/") {
        return None;
    }
    let is_html = content_type
        .map(|ct| {
            ct.trim_start()
                .to_ascii_lowercase()
                .starts_with("text/html")
        })
        .unwrap_or(false);
    // A missing hashed asset falls back to `index.html`; that HTML must never be
    // pinned as immutable under the asset URL.
    if path.starts_with("/console/assets/") && !is_html {
        // Only a real asset may be pinned; an error under an asset URL (a
        // rejected or temporarily unavailable request) must not outlive recovery.
        return Some(if status.is_success() {
            IMMUTABLE
        } else {
            NO_STORE
        });
    }
    Some(NO_CACHE)
}

/// Middleware applying [`cache_control_for`] unless the handler already set a
/// `Cache-Control`.
pub async fn cache_control_layer(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_owned();
    let mut resp = next.run(req).await;
    if resp.headers().contains_key(header::CACHE_CONTROL) {
        return resp;
    }
    let status = resp.status();
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok());
    if let Some(cc) = cache_control_for(&path, status, ct) {
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static(cc));
    }
    resp
}

/// Installs the console caching policy over `router`. Call it once the router
/// holds every console route (layers only wrap routes already added).
pub fn apply_cache_policy<S>(router: axum::Router<S>) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn(cache_control_layer))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
        routing::any,
    };
    use tower::ServiceExt;

    use super::*;

    const SPEC: &str = include_str!("../../../../spec-console/console-api.yaml");

    /// Every `/console/api` path: the OpenAPI spec's `paths:` (served by the
    /// generated router, relative to the `/console/api` server URL) plus every
    /// hand-wired `"/console/api/..."` route literal in the entry points.
    fn all_api_routes() -> Vec<String> {
        let mut out = Vec::new();
        let mut in_paths = false;
        for line in SPEC.lines() {
            if line.starts_with("paths:") {
                in_paths = true;
                continue;
            }
            if in_paths && !line.is_empty() && !line.starts_with(' ') {
                break;
            }
            if in_paths && line.starts_with("  /") && line.trim_end().ends_with(':') {
                let p = line.trim().trim_end_matches(':');
                out.push(format!("/console/api{p}"));
            }
        }
        assert!(out.len() > 20, "spec paths not found: {}", out.len());
        for src in [
            include_str!("lib.rs"),
            include_str!("standalone.rs"),
            include_str!("../../../src/main.rs"),
        ] {
            for chunk in src.split('"').skip(1).step_by(2) {
                // Skip `format!` templates (`{}`) and other non-route literals.
                if chunk.starts_with("/console/api/")
                    && !chunk.contains(' ')
                    && !chunk.contains("{}")
                    && !chunk.ends_with('/')
                {
                    out.push(chunk.to_string());
                }
            }
        }
        out.sort();
        out.dedup();
        out
    }

    fn concrete(route: &str) -> String {
        route
            .split('/')
            .map(|seg| if seg.starts_with('{') { "x" } else { seg })
            .collect::<Vec<_>>()
            .join("/")
    }

    async fn cache_control(app: Router, path: &str) -> (StatusCode, Option<String>) {
        let resp = app
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let cc = resp
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        (resp.status(), cc)
    }

    /// Acceptance: every console API route (spec + hand-wired) answers
    /// `no-store` behind the policy layer, so a new route can't slip through.
    #[tokio::test]
    async fn every_console_api_route_is_no_store() {
        let routes = all_api_routes();
        let mut app = Router::new();
        for r in &routes {
            app = app.route(
                r,
                any(|| async { axum::Json(serde_json::json!({"ok": true})) }),
            );
        }
        let app = apply_cache_policy(app);
        for r in &routes {
            let path = concrete(r);
            let (status, cc) = cache_control(app.clone(), &path).await;
            assert_eq!(status, StatusCode::OK, "{path} not routed");
            assert_eq!(cc.as_deref(), Some(NO_STORE), "{path} lacks no-store");
        }
    }

    /// The real standalone console router behind the policy: API reads,
    /// the SPA shell, deep links and hashed assets each get their class.
    #[tokio::test]
    async fn standalone_router_applies_each_class() {
        let app = apply_cache_policy(crate::standalone::router(Arc::new(
            crate::standalone::RemoteCluster::new(Vec::new()),
        )));
        for p in [
            "/console/api/extensions",
            "/console/api/projects",
            "/console/api/topology",
        ] {
            assert_eq!(
                cache_control(app.clone(), p).await.1.as_deref(),
                Some(NO_STORE),
                "{p}"
            );
        }
        for p in ["/console", "/console/", "/console/extensions"] {
            assert_eq!(
                cache_control(app.clone(), p).await.1.as_deref(),
                Some(NO_CACHE),
                "{p}"
            );
        }
    }

    #[test]
    fn policy_classes() {
        assert_eq!(
            cache_control_for("/console/api/extensions/marketplace", StatusCode::OK, None),
            Some(NO_STORE)
        );
        assert_eq!(
            cache_control_for(
                "/console/extensions",
                StatusCode::OK,
                Some("text/html; charset=utf-8")
            ),
            Some(NO_CACHE)
        );
        assert_eq!(
            cache_control_for("/console", StatusCode::OK, Some("text/html")),
            Some(NO_CACHE)
        );
        assert_eq!(
            cache_control_for(
                "/console/assets/index-abc123.js",
                StatusCode::OK,
                Some("text/javascript")
            ),
            Some(IMMUTABLE)
        );
        // SPA fallback HTML served for a missing asset is never pinned.
        assert_eq!(
            cache_control_for(
                "/console/assets/gone-123.js",
                StatusCode::OK,
                Some("text/html")
            ),
            Some(NO_CACHE)
        );
        for code in [401u16, 403, 404, 503] {
            let st = StatusCode::from_u16(code).unwrap();
            assert_eq!(
                cache_control_for(
                    "/console/assets/index-abc123.js",
                    st,
                    Some("application/json")
                ),
                Some(NO_STORE),
                "{code}"
            );
        }
        assert_eq!(
            cache_control_for("/console/app-view/app/x", StatusCode::OK, None),
            None
        );
        assert_eq!(
            cache_control_for("/v2/topology", StatusCode::OK, None),
            None
        );
        assert_eq!(cache_control_for("/consoleX", StatusCode::OK, None), None);
    }

    #[tokio::test]
    async fn handler_set_header_is_kept() {
        let app = apply_cache_policy(Router::new().route(
            "/console/api/x",
            any(|| async { ([(header::CACHE_CONTROL, "private, max-age=5")], "y") }),
        ));
        assert_eq!(
            cache_control(app, "/console/api/x").await.1.as_deref(),
            Some("private, max-age=5")
        );
    }

    /// A `/console/api/**` request the local-operator guard rejects (no
    /// loopback peer: it fails closed) still carries `no-store`, because the
    /// policy wraps the access guard rather than sitting inside it.
    #[tokio::test]
    async fn rejected_console_api_request_is_no_store() {
        let inner = crate::local_operator::with_console_access_policy(
            crate::standalone::router(Arc::new(crate::standalone::RemoteCluster::new(Vec::new()))),
            false,
        );
        let app = apply_cache_policy(inner);
        let (status, cc) = cache_control(app, "/console/api/extensions").await;
        assert!(
            status.is_client_error(),
            "guard should reject a peerless request, got {status}"
        );
        assert_eq!(cc.as_deref(), Some(NO_STORE));
    }

    /// A rejected `/console/assets/*` request (non-HTML 403 from the guard
    /// layer) is `no-store`, never the immutable asset policy.
    #[tokio::test]
    async fn rejected_asset_request_is_not_immutable() {
        let app = apply_cache_policy(Router::new().route(
            "/console/assets/{f}",
            any(|| async {
                (
                    StatusCode::FORBIDDEN,
                    [(header::CONTENT_TYPE, "application/json")],
                    "{}",
                )
            }),
        ));
        let (status, cc) = cache_control(app, "/console/assets/index-abc.js").await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(cc.as_deref(), Some(NO_STORE));
    }

    /// Ordering guard: in each entry point the policy is installed after
    /// (i.e. outside) every layer that can answer early — the console access
    /// policy, the security gate and the login redirect — so rejected and
    /// redirected console responses carry the policy too.
    #[test]
    fn cache_policy_wraps_every_early_return_layer() {
        for (name, src) in [
            ("main.rs", include_str!("../../../src/main.rs")),
            ("standalone.rs", include_str!("standalone.rs")),
        ] {
            let code: String = src
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            let Some(policy) = code.rfind("cache_policy::apply_cache_policy(") else {
                panic!("{name} serves the console without apply_cache_policy");
            };
            for guard in [
                "apply_console_access_policy(",
                "gate::apply_gate(",
                // `apply_login_redirect(` or `apply_login_redirect_only(`.
                "console_login::apply_login_redirect",
            ] {
                let Some(at) = code.rfind(guard) else {
                    panic!("{name}: expected {guard} in the entry point");
                };
                assert!(
                    at < policy,
                    "{name}: apply_cache_policy must be installed outside {guard}"
                );
            }
        }
    }

    /// Wiring guard: every console entry point installs the policy.
    #[test]
    fn every_console_entry_point_installs_the_cache_policy() {
        for (name, src) in [
            ("main.rs", include_str!("../../../src/main.rs")),
            ("standalone.rs", include_str!("standalone.rs")),
        ] {
            let code: String = src
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                code.contains("cache_policy::apply_cache_policy("),
                "{name} serves the console without apply_cache_policy"
            );
        }
    }
}
