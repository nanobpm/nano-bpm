//! The console's local-operator boundary (issue #2299).
//!
//! The console authoring API can run code, read and write the operator's
//! files and open a shell, so by default it serves the **local operator only**.
//! The rule is enforced **once, as a router layer** ([`local_operator_guard`])
//! over every `/console/api/**` route instead of per handler, so a new route is
//! covered without anybody remembering to list it. The one exception is the
//! webhook ingress (`/console/api/projects/{name}/hooks/{triggerId}`), which
//! exists for external producers and carries its own shared-secret check, and
//! an app's own webhook ingress through the app-view proxy
//! (`/console/app-view/{name}/…/api/hooks/{id}`), which the app authenticates,
//! and an app's agentic WebSocket upgrade (`GET /console/app-view/{name}/agentic`
//! with `Upgrade: websocket`, issue #2917), which the app authenticates with its
//! own agentic token.
//!
//! The app-view reverse proxy (`/console/app-view/**`) sits behind the same
//! layer: a proxied route is authorized exactly like the API it fronts.
//!
//! "Local" is [`crate::request_is_loopback`]: a loopback peer, a loopback
//! `Host`, a loopback `Origin` when one is sent, and no [`PROXIED_HEADER`]
//! marker (a request our own proxies forwarded is never local). Forwarding
//! headers (`X-Forwarded-*`, `Forwarded`, `X-Real-IP`) are never trusted by
//! default: a request carrying one is a proxied remote caller unless its peer
//! is listed in [`crate::TRUSTED_PROXIES_ENV`].
//!
//! This module also owns the self-target check the proxies share: neither
//! `gateway_proxy` nor the app-view proxy may forward to this server itself.

use std::net::IpAddr;
use std::sync::{Mutex, OnceLock};

use axum::extract::ConnectInfo;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

/// Header our proxies stamp on every forwarded request. A request carrying it
/// is never treated as local, so a proxy can't be used to launder a remote
/// caller into a loopback-only handler.
pub const PROXIED_HEADER: &str = "x-nanobpm-proxied";

/// Path prefixes served to the local operator only: the console API and the
/// app-view reverse proxy (and its icon route), which forward into the
/// operator's running apps (issue #2299 review: proxied routes are authorized
/// exactly like the API).
pub const LOCAL_OPERATOR_PREFIXES: [&str; 3] = [
    "/console/api",
    "/console/app-view",
    "/console/app-view-icon",
];

/// True when `path` must come from the local operator: everything under a
/// [`LOCAL_OPERATOR_PREFIXES`] entry except the external webhook ingresses
/// (the console's own and an app's, see [`is_app_view_webhook_ingress`]).
pub fn requires_local_operator(path: &str) -> bool {
    let under = LOCAL_OPERATOR_PREFIXES.iter().any(|prefix| {
        path.strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    });
    under && !is_webhook_ingress(path) && !is_app_view_webhook_ingress(path)
}

/// True for the external webhook ingresses (the console's and an app's): they
/// authenticate producers with their own per-trigger secret, so the gateway's
/// remote-peer bearer layer (`nano_server_net::remote_auth`) exempts them.
pub fn is_webhook_ingress_path(path: &str) -> bool {
    is_webhook_ingress(path) || is_app_view_webhook_ingress(path)
}

/// The requests the gateway's remote-peer bearer layer exempts because the
/// target authenticates them itself: the webhook ingresses
/// ([`is_webhook_ingress_path`]) and an app's agentic WebSocket upgrade
/// ([`is_app_view_agentic_upgrade`]). The single predicate the gateway and the
/// tests share (issue #2917).
pub fn is_self_authenticating_request(req: &nano_server_net::security::RequestParts<'_>) -> bool {
    is_webhook_ingress_path(req.path)
        || (is_app_view_agentic_upgrade(req.method, req.headers, req.path)
            // A request that presents gateway credentials is not exempted: the
            // chain verifies them (a bad one is a 401), so the proxy can trust
            // a credentialed principal ([`has_gateway_credentials`]). A
            // verified client certificate (#2630) is such a credential too.
            && !req.headers.contains_key(axum::http::header::AUTHORIZATION)
            && req.client_cert.is_none())
}

/// An app's agentic visibility WebSocket reached through the app-view proxy
/// (issue #2917): exactly `GET /console/app-view/{name}/agentic` with
/// `Upgrade: websocket`, and no [`is_ambiguous_segment`]. The app checks its
/// own agentic token (SECURE mode closes a mismatch with 4401), exactly like
/// an app's webhook ingress, and the forwarded upgrade carries
/// [`PROXIED_HEADER`] so the app never sees it as local. A plain GET, another
/// method, or any other app-view path still needs gateway auth. `method`
/// `None` (unknown) fails closed.
///
/// Passing these gateway layers is necessary but not sufficient: the app-view
/// proxy then refuses a remote peer unless the app declares SECURE agentic
/// mode ([`agentic_mode_of`], [`remote_agentic_allowed`]).
pub fn is_app_view_agentic_upgrade(
    method: Option<&axum::http::Method>,
    headers: &axum::http::HeaderMap,
    path: &str,
) -> bool {
    if method != Some(&axum::http::Method::GET) {
        return false;
    }
    let upgrade_ws = headers
        .get_all(axum::http::header::UPGRADE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|t| t.trim().eq_ignore_ascii_case("websocket"));
    if !upgrade_ws {
        return false;
    }
    let Some(rest) = path.strip_prefix("/console/app-view/") else {
        return false;
    };
    let segs: Vec<&str> = rest.split('/').collect();
    segs.len() == 2
        && !segs[0].is_empty()
        && segs[1] == "agentic"
        && !segs.iter().any(|s| is_ambiguous_segment(s))
}

/// An app's declared agentic-channel security mode (issue #2917 review), read
/// from `nano.app.json` as `"agentic": { "mode": "secure" | "local" }`. It is
/// the per-app signal the gateway uses to decide whether a **remote** peer may
/// reach the app's `/agentic` WebSocket: only [`AgenticMode::Secure`] may. A
/// LOCAL-mode app accepts the well-known `nano-local` token, so exposing it
/// remotely would let that public token authorise a remote connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgenticMode {
    /// The app checks its own `NANO_AGENTIC_SECRET`.
    Secure,
    /// The app accepts the well-known `nano-local` token.
    Local,
    /// No (or an unrecognised) declaration.
    Undeclared,
}

/// Read [`AgenticMode`] from a parsed manifest. Exact, case-sensitive values
/// only; anything else is [`AgenticMode::Undeclared`] (fail closed).
pub fn agentic_mode_of(manifest: &serde_json::Value) -> AgenticMode {
    match manifest
        .get("agentic")
        .and_then(|a| a.get("mode"))
        .and_then(|m| m.as_str())
    {
        Some("secure") => AgenticMode::Secure,
        Some("local") => AgenticMode::Local,
        _ => AgenticMode::Undeclared,
    }
}

/// Read the app's own runtime report of its agentic mode, the body of its
/// loopback-only `GET /agentic/mode` (issue #2917): `{"mode": "secure" |
/// "local"}`. Exact, case-sensitive values only; anything else (including a
/// missing endpoint, mapped by the caller to `None`) is
/// [`AgenticMode::Undeclared`] (fail closed).
pub fn reported_agentic_mode_of(report: &serde_json::Value) -> AgenticMode {
    match report.get("mode").and_then(|m| m.as_str()) {
        Some("secure") => AgenticMode::Secure,
        Some("local") => AgenticMode::Local,
        _ => AgenticMode::Undeclared,
    }
}

/// Whether a remote (non-loopback) peer may reach an app's `/agentic`
/// WebSocket (issue #2917): when the request presented valid gateway
/// credentials (`gateway_credentialed`, see [`has_gateway_credentials`]), or
/// when the manifest declares SECURE mode **and** the running app reports
/// exactly SECURE through `GET /agentic/mode` (`reported`), so a runtime
/// override to LOCAL cannot open the channel. A console session alone is not
/// enough; every other combination is refused (fail closed).
pub fn remote_agentic_allowed(
    declared: AgenticMode,
    reported: AgenticMode,
    gateway_credentialed: bool,
) -> bool {
    gateway_credentialed || (declared == AgenticMode::Secure && reported == AgenticMode::Secure)
}

/// Whether the gateway admitted this request on a credential it verified: the
/// principal is a client or user minted by a credential-verifying provider
/// (never a cookie-session provider: the console session or an app session,
/// which do not check `Authorization`), it came from a verified client
/// certificate (the `client-cert` provider, #2630, which only a TLS-verified
/// leaf can produce) or the request carries an `Authorization` header (so
/// [`is_self_authenticating_request`] did not exempt it and the chain checked
/// it), and no session cookie of either kind (so the principal cannot have
/// come from a session provider that claimed first).
pub fn has_gateway_credentials(
    principal: Option<&nano_server_net::security::Principal>,
    headers: &axum::http::HeaderMap,
) -> bool {
    use nano_server_net::security::{PrincipalKind, app_origin, client_cert, session};
    /// Providers that authenticate from a cookie, never from `Authorization`.
    const SESSION_PROVIDERS: [&str; 2] = [session::NAME, app_origin::NAME];
    /// Cookies whose presence means a session provider may have claimed.
    const SESSION_COOKIES: [&str; 2] = [session::SESSION_COOKIE, app_origin::APP_COOKIE];
    let credentialed = principal.is_some_and(|p| {
        matches!(p.kind, PrincipalKind::Client | PrincipalKind::User)
            && !SESSION_PROVIDERS.contains(&p.provider.as_str())
    });
    let has_session_cookie = SESSION_COOKIES
        .iter()
        .any(|c| session::cookie_values(headers, c).next().is_some());
    let cert_principal = principal.is_some_and(|p| p.provider == client_cert::NAME);
    credentialed
        && (cert_principal || headers.contains_key(axum::http::header::AUTHORIZATION))
        && !has_session_cookie
}

/// An app's own webhook ingress reached through the app-view proxy:
/// `/console/app-view/{name}/…/api/hooks/{hookId}…` — any path under an app
/// whose segments contain `api`, `hooks`, then a non-empty hook id. External
/// producers (e.g. remote workers calling an app's token-authenticated
/// `app/api/hooks/abandon`) must reach these, so they stay open exactly like
/// the console's webhook ingress; the app authenticates them itself, and the
/// forwarded request carries [`PROXIED_HEADER`] so the app never sees it as
/// local.
fn is_app_view_webhook_ingress(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/console/app-view/") else {
        return false;
    };
    let segs: Vec<&str> = rest.split('/').collect();
    if segs.first().is_none_or(|name| name.is_empty()) {
        return false;
    }
    if segs.iter().any(|s| is_ambiguous_segment(s)) {
        return false;
    }
    segs.windows(3)
        .skip(1)
        .any(|w| w[0] == "api" && w[1] == "hooks" && !w[2].is_empty())
}

/// A path segment an exemption must never match: a dot segment, or one with a
/// percent-escape or backslash. A reverse proxy (or the app) may normalize or
/// decode such a segment differently from this raw-path check, so a
/// hook-shaped path could resolve to a non-hook route upstream (issue #2386).
/// The single rule both webhook exemptions share.
fn is_ambiguous_segment(seg: &str) -> bool {
    seg == ".." || seg == "." || seg.contains('%') || seg.contains('\\')
}

/// `/console/api/projects/{name}/hooks/{triggerId}` — exactly that shape, with
/// no [`is_ambiguous_segment`].
fn is_webhook_ingress(path: &str) -> bool {
    let segs: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    !segs.iter().any(|s| is_ambiguous_segment(s))
        && segs.len() == 6
        && segs[0] == "console"
        && segs[1] == "api"
        && segs[2] == "projects"
        && !segs[3].is_empty()
        && segs[4] == "hooks"
        && !segs[5].is_empty()
}

/// The `403` detail: names every escape hatch, including
/// [`crate::TRUSTED_PROXIES_ENV`] for a same-host reverse proxy.
pub const FORBIDDEN_DETAIL: &str = "Open the console on this machine \
     (http://localhost:<port>/console), or set NANOBPM_CONSOLE_REMOTE=on to allow remote \
     peers. Behind a same-host reverse proxy (nginx, Caddy) that adds \
     X-Forwarded-*/Forwarded headers, list the proxy's address in NANOBPM_TRUSTED_PROXIES \
     (e.g. 127.0.0.1,::1).";

/// Router layer: refuses a [`requires_local_operator`] request that is not
/// [`crate::request_is_loopback`] with `403`. Fails closed when the peer
/// address is unknown (no `ConnectInfo`).
pub async fn local_operator_guard(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if requires_local_operator(req.uri().path())
        && !is_app_view_agentic_upgrade(Some(req.method()), req.headers(), req.uri().path())
    {
        let local = req
            .extensions()
            .get::<ConnectInfo<nano_server_net::PeerAddr>>()
            .is_some_and(|ConnectInfo(peer)| crate::request_is_loopback(peer, req.headers()));
        if !local {
            return (
                StatusCode::FORBIDDEN,
                axum::Json(serde_json::json!({
                    "error": "the console API is available to the local operator only",
                    "detail": FORBIDDEN_DETAIL,
                })),
            )
                .into_response();
        }
    }
    next.run(req).await
}

/// Applies the console access policy to a router serving `/console/api/**`:
/// the [`local_operator_guard`] layer unless `NANOBPM_CONSOLE_REMOTE` opts in
/// to remote peers. The **single** place every console-serving entry point
/// (the gateway in `main.rs`, the standalone console) installs the boundary,
/// so the two cannot drift (issue #2299). The router must be served with
/// `ConnectInfo<PeerAddr>`, else the guard fails closed.
pub fn apply_console_access_policy<S>(router: axum::Router<S>) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let remote = nano_server_runtime::net_exposure::resolve_console_remote(
        std::env::var(nano_server_runtime::net_exposure::CONSOLE_REMOTE_ENV)
            .ok()
            .as_deref(),
    );
    with_console_access_policy(router, remote)
}

/// [`apply_console_access_policy`] with the opt-in passed explicitly (the
/// testable core).
pub fn with_console_access_policy<S>(router: axum::Router<S>, remote: bool) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    if remote {
        tracing::warn!("NANOBPM_CONSOLE_REMOTE=on: the console API accepts remote peers");
        router
    } else {
        router.layer(axum::middleware::from_fn(local_operator_guard))
    }
}

// ---------------------------------------------------------------------------
// Self-target detection for the proxies
// ---------------------------------------------------------------------------

fn self_ports() -> &'static Mutex<Vec<u16>> {
    static PORTS: OnceLock<Mutex<Vec<u16>>> = OnceLock::new();
    PORTS.get_or_init(|| Mutex::new(Vec::new()))
}

/// Records a port this process serves on (the gateway port, a dedicated
/// cluster listener). Called once per listener after it binds.
pub fn register_self_port(port: u16) {
    let mut ports = self_ports().lock().unwrap_or_else(|e| e.into_inner());
    if !ports.contains(&port) {
        ports.push(port);
    }
}

/// Ports this process serves on.
pub fn registered_self_ports() -> Vec<u16> {
    self_ports()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// True when `ip` is an address of this host: loopback, unspecified, or one we
/// can bind (binding a UDP socket succeeds only for local interface addresses).
pub fn is_local_ip(ip: IpAddr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() {
        return true;
    }
    if let IpAddr::V6(v6) = ip
        && let Some(v4) = v6.to_ipv4_mapped()
    {
        return is_local_ip(IpAddr::V4(v4));
    }
    std::net::UdpSocket::bind((ip, 0)).is_ok()
}

/// Pure kernel of the self-target check: `port` is one of ours and the target
/// host resolved to at least one local address.
pub fn targets_self(resolved: &[IpAddr], port: u16, own_ports: &[u16]) -> bool {
    own_ports.contains(&port) && resolved.iter().any(|ip| is_local_ip(*ip))
}

/// Resolves `host` and reports whether `host:port` is this server. A host that
/// does not resolve is not a self-target (the upstream call fails anyway).
pub async fn host_port_is_self(host: &str, port: u16) -> bool {
    let own = registered_self_ports();
    if !own.contains(&port) {
        return false;
    }
    match resolve_host(host, port).await {
        Some(resolved) => targets_self(&resolved, port, &own),
        None => false,
    }
}

/// Resolves `host` (an IP literal, bracketed or not, or a DNS name) once.
/// `None` when it does not resolve. The gateway proxy validates exactly these
/// addresses and pins them into its HTTP client, so a second, independent DNS
/// answer (DNS rebinding) can never redirect the connection (issue #2299).
pub async fn resolve_host(host: &str, port: u16) -> Option<Vec<IpAddr>> {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse::<IpAddr>() {
        Ok(ip) => Some(vec![ip]),
        Err(_) => match tokio::net::lookup_host((bare, port)).await {
            Ok(addrs) => {
                let v: Vec<IpAddr> = addrs.map(|a| a.ip()).collect();
                (!v.is_empty()).then_some(v)
            }
            Err(_) => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::net::SocketAddr;

    use axum::Router;
    use axum::body::Body;
    use axum::http::{Method, Request, header};
    use tower::ServiceExt;

    use super::*;

    /// Every `/console/api` route literal in a Rust source (the hand-wired
    /// routes in this crate's `router()` and the ones `main.rs` adds).
    fn route_literals(src: &str) -> Vec<String> {
        let mut out = Vec::new();
        for piece in src.split('"').skip(1).step_by(2) {
            if LOCAL_OPERATOR_PREFIXES.iter().any(|p| piece.starts_with(p))
                && !piece.contains(char::is_whitespace)
                && !piece.contains('\\')
            {
                out.push(piece.to_string());
            }
        }
        out
    }

    /// Every path in the console OpenAPI spec, mounted under `/console/api`.
    fn spec_paths() -> Vec<String> {
        let spec = include_str!("../../../../spec-console/console-api.yaml");
        let mut in_paths = false;
        let mut out = Vec::new();
        for line in spec.lines() {
            if line == "paths:" {
                in_paths = true;
                continue;
            }
            if in_paths {
                if !line.starts_with(' ') && !line.is_empty() {
                    break;
                }
                if let Some(p) = line.strip_prefix("  /")
                    && let Some(p) = p.strip_suffix(':')
                {
                    out.push(format!("/console/api/{p}"));
                }
            }
        }
        out
    }

    /// Fill `{param}` / `{*rest}` placeholders with concrete segments.
    fn concrete(path: &str) -> String {
        path.split('/')
            .map(|s| {
                if s.starts_with("{*") {
                    "a/b".to_string()
                } else if s.starts_with('{') {
                    "x1".to_string()
                } else {
                    s.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("/")
    }

    fn all_console_routes() -> BTreeSet<String> {
        let mut set = BTreeSet::new();
        set.extend(route_literals(include_str!("lib.rs")));
        set.extend(route_literals(include_str!("../../../src/main.rs")));
        set.extend(spec_paths());
        set
    }

    async fn status(path: &str, method: Method, peer: &str, origin: Option<&str>) -> StatusCode {
        // Through the same policy function the production entry points call.
        let app =
            with_console_access_policy(Router::new().fallback(|| async { StatusCode::OK }), false);
        let mut req = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "localhost:8080");
        if let Some(o) = origin {
            req = req.header(header::ORIGIN, o);
        }
        let mut req = req.body(Body::empty()).unwrap();
        let addr: SocketAddr = format!("{peer}:40000").parse().unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(nano_server_net::PeerAddr(addr)));
        app.oneshot(req).await.unwrap().status()
    }

    /// The guard of the defect class: every console route — whether spec-driven,
    /// hand-wired here or added in `main.rs` — refuses a non-loopback peer and a
    /// foreign `Origin`, and serves the local operator. Routes are derived from
    /// the sources, so a new one cannot be forgotten.
    #[tokio::test]
    async fn every_console_route_is_local_operator_only() {
        let routes = all_console_routes();
        assert!(
            routes.len() > 50,
            "route enumeration found only {} routes — the scanner is broken",
            routes.len()
        );
        for must in [
            "/console/api/fs/browse",
            "/console/api/projects/{name}/pty",
            "/console/api/gateway-proxy/{*path}",
            "/console/api/consumers",
            "/console/app-view/{name}",
            "/console/app-view/{name}/",
            "/console/app-view/{name}/{*rest}",
            "/console/app-view-icon/{name}",
        ] {
            assert!(routes.contains(must), "enumeration missed {must}");
        }
        for route in &routes {
            let path = concrete(route);
            if is_webhook_ingress(&path) {
                continue;
            }
            for method in [Method::GET, Method::POST, Method::PUT, Method::DELETE] {
                assert_eq!(
                    status(&path, method.clone(), "127.0.0.1", None).await,
                    StatusCode::OK,
                    "{method} {path}: local operator must pass"
                );
                assert_eq!(
                    status(&path, method.clone(), "10.1.2.3", None).await,
                    StatusCode::FORBIDDEN,
                    "{method} {path}: remote peer must be refused"
                );
                assert_eq!(
                    status(
                        &path,
                        method.clone(),
                        "127.0.0.1",
                        Some("https://evil.example")
                    )
                    .await,
                    StatusCode::FORBIDDEN,
                    "{method} {path}: foreign Origin must be refused"
                );
            }
        }
    }

    /// Wiring guard: every entry point that serves the console API installs
    /// the boundary through [`apply_console_access_policy`], and serves with
    /// `ConnectInfo<PeerAddr>` so the guard can see the peer. A refactor that
    /// drops either turns this red instead of silently exposing the API.
    #[test]
    fn every_console_entry_point_installs_the_policy() {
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
                code.contains("local_operator::apply_console_access_policy("),
                "{name} serves the console without apply_console_access_policy"
            );
            assert!(
                code.contains("into_make_service_with_connect_info::<"),
                "{name} serves without ConnectInfo, so the guard fails closed"
            );
            assert!(
                !code.contains("from_fn(local_operator_guard")
                    && !code.contains("local_operator::local_operator_guard"),
                "{name} wires the guard by hand instead of through the policy fn"
            );
        }
    }

    /// The standalone console's real router, behind the real policy, refuses
    /// a remote peer on its cluster APIs and serves the local operator.
    #[tokio::test]
    async fn standalone_console_api_is_local_operator_only() {
        for (peer, want) in [
            ("10.1.2.3", StatusCode::FORBIDDEN),
            ("127.0.0.1", StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let app = with_console_access_policy(
                crate::standalone::router(std::sync::Arc::new(
                    crate::standalone::RemoteCluster::new(Vec::new()),
                )),
                false,
            );
            let mut req = Request::builder()
                .uri("/console/api/projects")
                .header(header::HOST, "localhost:8080")
                .body(Body::empty())
                .unwrap();
            let addr: SocketAddr = format!("{peer}:40000").parse().unwrap();
            req.extensions_mut()
                .insert(ConnectInfo(nano_server_net::PeerAddr(addr)));
            assert_eq!(app.oneshot(req).await.unwrap().status(), want, "{peer}");
        }
    }

    #[tokio::test]
    async fn proxied_marker_is_never_local() {
        let app = Router::new()
            .fallback(|| async { StatusCode::OK })
            .layer(axum::middleware::from_fn(local_operator_guard));
        let mut req = Request::builder()
            .uri("/console/api/projects")
            .header(header::HOST, "localhost:8080")
            .header(PROXIED_HEADER, "1")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(nano_server_net::PeerAddr(
                "127.0.0.1:40000".parse().unwrap(),
            )));
        assert_eq!(
            app.oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn missing_peer_fails_closed() {
        let app = Router::new()
            .fallback(|| async { StatusCode::OK })
            .layer(axum::middleware::from_fn(local_operator_guard));
        let req = Request::builder()
            .uri("/console/api/topology")
            .header(header::HOST, "localhost:8080")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn webhook_ingress_and_non_api_paths_are_open() {
        assert!(!requires_local_operator(
            "/console/api/projects/acme/hooks/t1"
        ));
        assert!(requires_local_operator("/console/api/projects/acme/hooks"));
        assert!(requires_local_operator(
            "/console/api/projects/acme/hooks/t1/extra"
        ));
        assert!(!requires_local_operator("/console"));
        assert!(!requires_local_operator("/console/assets/app.js"));
        assert!(!requires_local_operator("/console/apix"));
        assert!(requires_local_operator("/console/api"));
        assert!(!requires_local_operator("/v2/topology"));
    }

    /// Issue #2386: the console webhook exemption must not be reachable via a
    /// dot-segment, percent-encoded or backslash `{name}`, which a reverse
    /// proxy (or the client) may normalize differently from this check — the
    /// same rule the app-view ingress already applies.
    #[test]
    fn console_webhook_ingress_rejects_ambiguous_segments() {
        for path in [
            "/console/api/projects/../hooks/t1",
            "/console/api/projects/./hooks/t1",
            "/console/api/projects/%2e%2e/hooks/t1",
            "/console/api/projects/acme/hooks/%2e%2e",
            "/console/api/projects/a%2Fb/hooks/t1",
            "/console/api/projects/a\\b/hooks/t1",
            "/console/api/projects/acme/hooks/..",
        ] {
            assert!(requires_local_operator(path), "{path} must not be exempt");
            assert!(!is_webhook_ingress_path(path), "{path} must not be exempt");
        }
    }

    /// Issue #2386 (reverse proxies): the exemption is a function of the path
    /// alone. No forwarding header, and not our own proxied marker, can widen
    /// it to a non-ingress path or make a remote peer local, whether or not
    /// the peer is a (default-untrusted) same-host proxy.
    #[tokio::test]
    async fn forwarding_headers_cannot_widen_the_webhook_exemption() {
        let spoofs: Vec<(&str, &str)> = vec![
            ("x-forwarded-for", "127.0.0.1"),
            ("x-forwarded-host", "localhost"),
            ("x-forwarded-proto", "http"),
            ("x-forwarded-prefix", "/console/api/projects/acme/hooks/t1"),
            ("x-original-url", "/console/api/projects/acme/hooks/t1"),
            ("x-rewrite-url", "/console/api/projects/acme/hooks/t1"),
            ("forwarded", "for=127.0.0.1;host=localhost"),
            ("x-real-ip", "127.0.0.1"),
            (PROXIED_HEADER, "1"),
        ];
        for peer in ["127.0.0.1", "10.1.2.3"] {
            for (h, v) in &spoofs {
                for (path, exempt) in [
                    ("/console/api/projects/acme/hooks/t1", true),
                    ("/console/app-view/acme/app/api/hooks/abandon", true),
                    ("/console/api/projects/acme/file", false),
                    ("/console/app-view/acme/app/api/state", false),
                ] {
                    let app = with_console_access_policy(
                        Router::new().fallback(|| async { StatusCode::OK }),
                        false,
                    );
                    let mut req = Request::builder()
                        .method(Method::POST)
                        .uri(path)
                        .header(header::HOST, "localhost:8080")
                        .header(*h, *v)
                        .body(Body::empty())
                        .unwrap();
                    let addr: SocketAddr = format!("{peer}:40000").parse().unwrap();
                    req.extensions_mut()
                        .insert(ConnectInfo(nano_server_net::PeerAddr(addr)));
                    // A loopback peer sending only a path-rewrite header
                    // (not a forwarding header) is still the local operator.
                    let marks_remote = nano_server_net::remote_auth::FORWARDING_HEADERS.contains(h)
                        || *h == PROXIED_HEADER;
                    // The non-exempt verdict honours the process's
                    // `NANOBPM_TRUSTED_PROXIES` (cached in a `OnceLock`, so
                    // the test cannot clear it): under a trusted `127.0.0.1`
                    // a forwarded loopback client is legitimately local. With
                    // no trusted proxy (the default) the verdict is pinned.
                    let trust_configured = !crate::parse_trusted_proxies(
                        &std::env::var(crate::TRUSTED_PROXIES_ENV).unwrap_or_default(),
                    )
                    .is_empty();
                    let local = if trust_configured {
                        crate::request_is_loopback(&nano_server_net::PeerAddr(addr), req.headers())
                    } else {
                        peer == "127.0.0.1" && !marks_remote
                    };
                    let want = if exempt || local {
                        StatusCode::OK
                    } else {
                        StatusCode::FORBIDDEN
                    };
                    let got = app.oneshot(req).await.unwrap().status();
                    assert_eq!(got, want, "{peer} {h}: {v} -> {path}");
                }
            }
        }
    }

    /// Issue #2386 (reverse proxies, gateway layer): the remote-peer bearer
    /// layer, configured with the production exemption, exempts exactly the
    /// webhook ingresses — from any peer, under any forwarding header — and
    /// nothing else; forwarded headers never widen it.
    #[test]
    fn bearer_layer_exemption_is_path_only_under_forwarding_headers() {
        use nano_server_net::remote_auth::{Decision, FORWARDING_HEADERS, RemoteAuth, decide};
        let auth = RemoteAuth {
            token: Some(std::sync::Arc::from("0123456789abcdef0123456789abcdef")),
            cluster_secret: None,
            exempt: |r| is_webhook_ingress_path(r.path),
            allowed_origins: Vec::new(),
            allowed_hosts: Vec::new(),
        };
        for peer in ["127.0.0.1", "10.1.2.3"] {
            let peer: IpAddr = peer.parse().unwrap();
            for h in FORWARDING_HEADERS.iter().chain([&PROXIED_HEADER]) {
                let mut headers = axum::http::HeaderMap::new();
                headers.insert(*h, "127.0.0.1".parse().unwrap());
                for (path, exempt) in [
                    ("/console/api/projects/acme/hooks/t1", true),
                    ("/console/app-view/acme/app/api/hooks/abandon", true),
                    ("/console/api/projects/acme/hooks", false),
                    ("/console/api/projects/../hooks/t1", false),
                    ("/console/app-view/acme/api/hooks/x/%2e%2e/admin", false),
                    ("/v2/process-instances", false),
                ] {
                    let got = decide(&auth, Some(peer), path, &headers);
                    // Our own proxied marker is not a forwarding header, so a
                    // loopback peer carrying only it is still loopback here;
                    // the console guard (tested above) refuses it instead.
                    let loopback_local = peer.is_loopback() && *h == PROXIED_HEADER;
                    let want = if exempt || loopback_local {
                        Decision::Allow
                    } else {
                        Decision::Unauthorized
                    };
                    assert_eq!(got, want, "{peer} {h} {path}");
                }
            }
        }
    }

    #[test]
    fn app_view_webhook_ingress_is_open_but_other_app_view_routes_are_local() {
        assert!(!requires_local_operator(
            "/console/app-view/Workforce/app/api/hooks/abandon"
        ));
        assert!(!requires_local_operator(
            "/console/app-view/acme/api/hooks/h1"
        ));
        assert!(requires_local_operator("/console/app-view/acme/api/hooks"));
        assert!(requires_local_operator("/console/app-view/acme/api/hooks/"));
        assert!(requires_local_operator(
            "/console/app-view/acme/app/api/state"
        ));
        assert!(requires_local_operator("/console/app-view/acme/"));
        assert!(requires_local_operator("/console/app-view/acme"));
        assert!(requires_local_operator(
            "/console/app-view/acme/api/hooks/x/../../admin"
        ));
        assert!(requires_local_operator("/console/app-view//api/hooks/h1"));
        assert!(requires_local_operator(
            "/console/app-view/acme/api/hooks/x/%2e%2e/%2e%2e/admin"
        ));
        assert!(requires_local_operator(
            "/console/app-view/acme/api/hooks/x\\..\\..\\admin"
        ));
        assert!(requires_local_operator("/console/app-view-icon/acme"));
    }

    /// Issue #2917 review: only an exact `"secure"` declaration allows remote
    /// `/agentic`; LOCAL, missing and unrecognised values fail closed.
    #[test]
    fn agentic_mode_signal_fails_closed() {
        use serde_json::json;
        let cases = [
            (json!({"agentic": {"mode": "secure"}}), AgenticMode::Secure),
            (json!({"agentic": {"mode": "local"}}), AgenticMode::Local),
            (
                json!({"agentic": {"mode": "Secure"}}),
                AgenticMode::Undeclared,
            ),
            (json!({"agentic": {"mode": true}}), AgenticMode::Undeclared),
            (json!({"agentic": "secure"}), AgenticMode::Undeclared),
            (json!({}), AgenticMode::Undeclared),
        ];
        for (m, want) in cases {
            assert_eq!(agentic_mode_of(&m), want, "{m}");
        }
        // The app's runtime report is parsed just as strictly.
        let reports = [
            (json!({"mode": "secure"}), AgenticMode::Secure),
            (json!({"mode": "local"}), AgenticMode::Local),
            (json!({"mode": "SECURE"}), AgenticMode::Undeclared),
            (json!({"mode": 1}), AgenticMode::Undeclared),
            (json!("secure"), AgenticMode::Undeclared),
            (json!({}), AgenticMode::Undeclared),
        ];
        for (r, want) in reports {
            assert_eq!(reported_agentic_mode_of(&r), want, "{r}");
        }
        // Exhaustive: only declared SECURE + reported SECURE, or verified
        // gateway credentials, allow a remote peer.
        let all = [
            AgenticMode::Secure,
            AgenticMode::Local,
            AgenticMode::Undeclared,
        ];
        for d in all {
            for r in all {
                assert_eq!(
                    remote_agentic_allowed(d, r, false),
                    d == AgenticMode::Secure && r == AgenticMode::Secure,
                    "{d:?} {r:?}"
                );
                assert!(remote_agentic_allowed(d, r, true), "{d:?} {r:?}");
            }
        }
    }

    /// Issue #2917 review: only a verified `Authorization` credential counts
    /// as gateway credentials. A console session cookie (even alongside an
    /// `Authorization` header), an anonymous/loopback principal, or no
    /// principal does not.
    #[test]
    fn gateway_credentials_exclude_sessions_and_anonymous() {
        use nano_server_net::security::session::SESSION_COOKIE;
        use nano_server_net::security::{Principal, PrincipalKind};
        let auth = |cookie: bool| {
            let mut h = axum::http::HeaderMap::new();
            h.insert(header::AUTHORIZATION, "Bearer x".parse().unwrap());
            if cookie {
                h.insert(
                    header::COOKIE,
                    format!("{SESSION_COOKIE}=s").parse().unwrap(),
                );
            }
            h
        };
        let client = Principal::new("t", PrincipalKind::Client, "static-tokens");
        let user = Principal::new("u", PrincipalKind::User, "basic");
        let anon = Principal::new("a", PrincipalKind::Anonymous, "exempt");
        let lo = Principal::new("l", PrincipalKind::Loopback, "loopback");
        assert!(has_gateway_credentials(Some(&client), &auth(false)));
        assert!(has_gateway_credentials(Some(&user), &auth(false)));
        assert!(!has_gateway_credentials(Some(&user), &auth(true)));
        assert!(!has_gateway_credentials(Some(&anon), &auth(false)));
        assert!(!has_gateway_credentials(Some(&lo), &auth(false)));
        assert!(!has_gateway_credentials(None, &auth(false)));
        let mut cookie_only = axum::http::HeaderMap::new();
        cookie_only.insert(
            header::COOKIE,
            format!("{SESSION_COOKIE}=s").parse().unwrap(),
        );
        assert!(!has_gateway_credentials(Some(&user), &cookie_only));
        // A certificate principal (#2630) is credentialed with no
        // `Authorization` header, but never alongside a session cookie.
        let cert = Principal::new(
            "spiffe://corp/w",
            PrincipalKind::Client,
            nano_server_net::security::client_cert::NAME,
        );
        assert!(has_gateway_credentials(
            Some(&cert),
            &axum::http::HeaderMap::new()
        ));
        assert!(!has_gateway_credentials(Some(&cert), &cookie_only));
        // Another provider's principal without the header is not.
        assert!(!has_gateway_credentials(
            Some(&client),
            &axum::http::HeaderMap::new()
        ));
    }

    /// A certificate-only agentic upgrade (#2630) is not exempted: the chain's
    /// `client-cert` provider must verify it.
    #[test]
    fn certificate_only_agentic_upgrade_is_not_exempt() {
        let h = ws_headers();
        let p = "/console/app-view/acme/agentic";
        let get = axum::http::Method::GET;
        let der = [0u8; 4];
        let parts = nano_server_net::security::RequestParts::new(&h, None, p, None)
            .with_method(&get)
            .with_client_cert(&der);
        assert!(!is_self_authenticating_request(&parts));
    }

    /// Issue #2854 review: an app session (cookie `nano_app`, provider
    /// `app-session`) never verifies `Authorization`, so it must not qualify
    /// for the remote `/agentic` header-credential exception, whether it is
    /// recognised by its cookie or by its provider. The console-session
    /// provider is excluded the same way.
    #[test]
    fn gateway_credentials_exclude_app_sessions() {
        use nano_server_net::security::app_origin::{APP_COOKIE, NAME as APP_NAME};
        use nano_server_net::security::session::NAME as SESSION_NAME;
        use nano_server_net::security::{Principal, PrincipalKind};
        let mut bearer = axum::http::HeaderMap::new();
        bearer.insert(header::AUTHORIZATION, "Bearer x".parse().unwrap());
        let mut with_app_cookie = bearer.clone();
        with_app_cookie.insert(header::COOKIE, format!("{APP_COOKIE}=a").parse().unwrap());
        let user = Principal::new("u", PrincipalKind::User, "basic");
        assert!(has_gateway_credentials(Some(&user), &bearer));
        assert!(!has_gateway_credentials(Some(&user), &with_app_cookie));
        // Review #3371: an empty duplicate first must not hide a live session
        // cookie behind it (parent-domain shadowing), for either cookie kind.
        for name in [
            APP_COOKIE,
            nano_server_net::security::session::SESSION_COOKIE,
        ] {
            let mut dup = bearer.clone();
            dup.insert(
                header::COOKIE,
                format!("{name}=; {name}=live").parse().unwrap(),
            );
            assert!(!has_gateway_credentials(Some(&user), &dup), "{name}");
        }
        for provider in [APP_NAME, SESSION_NAME] {
            let p = Principal::new("u", PrincipalKind::User, provider);
            assert!(!has_gateway_credentials(Some(&p), &bearer), "{provider}");
        }
    }

    /// A credentialed agentic upgrade is not exempted from gateway auth: the
    /// chain must verify the credential.
    #[test]
    fn credentialed_agentic_upgrade_is_not_exempt() {
        let mut h = ws_headers();
        let p = "/console/app-view/acme/agentic";
        let get = axum::http::Method::GET;
        let exempt = |h: &axum::http::HeaderMap| {
            is_self_authenticating_request(
                &nano_server_net::security::RequestParts::new(h, None, p, None).with_method(&get),
            )
        };
        assert!(exempt(&h));
        h.insert(header::AUTHORIZATION, "Bearer x".parse().unwrap());
        assert!(!exempt(&h));
        // The path shape (used by the local-operator guard) still matches.
        assert!(is_app_view_agentic_upgrade(Some(&get), &h, p));
    }

    fn ws_headers() -> axum::http::HeaderMap {
        let mut h = axum::http::HeaderMap::new();
        h.insert(header::UPGRADE, "websocket".parse().unwrap());
        h.insert(header::CONNECTION, "Upgrade".parse().unwrap());
        h
    }

    /// Issue #2917: only the exact-path `GET …/{name}/agentic` WebSocket
    /// upgrade is exempt; everything shaped like it but not it is not.
    #[test]
    fn app_view_agentic_upgrade_is_exact() {
        let ws = ws_headers();
        let get = Some(&Method::GET);
        assert!(is_app_view_agentic_upgrade(
            get,
            &ws,
            "/console/app-view/Workforce/agentic"
        ));
        let mut mixed = axum::http::HeaderMap::new();
        mixed.insert(header::UPGRADE, "WebSocket".parse().unwrap());
        assert!(is_app_view_agentic_upgrade(
            get,
            &mixed,
            "/console/app-view/acme/agentic"
        ));
        // Not an upgrade, not GET, unknown method.
        let plain = axum::http::HeaderMap::new();
        assert!(!is_app_view_agentic_upgrade(
            get,
            &plain,
            "/console/app-view/acme/agentic"
        ));
        let mut h2c = axum::http::HeaderMap::new();
        h2c.insert(header::UPGRADE, "h2c".parse().unwrap());
        assert!(!is_app_view_agentic_upgrade(
            get,
            &h2c,
            "/console/app-view/acme/agentic"
        ));
        assert!(!is_app_view_agentic_upgrade(
            Some(&Method::POST),
            &ws,
            "/console/app-view/acme/agentic"
        ));
        assert!(!is_app_view_agentic_upgrade(
            None,
            &ws,
            "/console/app-view/acme/agentic"
        ));
        for path in [
            "/console/app-view/acme/agentic/",
            "/console/app-view/acme/agentic/x",
            "/console/app-view/acme/agentic/../app/api/x",
            "/console/app-view/acme/app/agentic",
            "/console/app-view//agentic",
            "/console/app-view/agentic",
            "/console/app-view/%61cme/agentic",
            "/console/app-view/acme/%61gentic",
            "/console/app-view/../agentic",
            "/console/app-view/./agentic",
            "/console/app-view/a\\b/agentic",
            "/console/app-view/acme/app/api/state",
            "/console/app-view-icon/acme/agentic",
            "/console/api/projects/acme/agentic",
            "/agentic",
        ] {
            assert!(
                !is_app_view_agentic_upgrade(get, &ws, path),
                "{path} must not be exempt"
            );
        }
    }

    /// The bearer layer with the production exemption: a remote peer's exact
    /// agentic upgrade passes, every near miss and other app-view path still
    /// needs the gateway token.
    #[test]
    fn bearer_layer_exempts_only_the_agentic_upgrade() {
        use nano_server_net::remote_auth::RemoteAuth;
        use nano_server_net::security::{ChainOutcome, RequestParts};
        let auth = RemoteAuth {
            token: Some(std::sync::Arc::from("0123456789abcdef0123456789abcdef")),
            cluster_secret: None,
            exempt: is_self_authenticating_request,
            allowed_origins: Vec::new(),
            allowed_hosts: Vec::new(),
        };
        let chain = auth.chain();
        let peer: Option<IpAddr> = Some("10.1.2.3".parse().unwrap());
        let ws = ws_headers();
        let plain = axum::http::HeaderMap::new();
        for (method, headers, path, exempt) in [
            (Method::GET, &ws, "/console/app-view/acme/agentic", true),
            (Method::GET, &plain, "/console/app-view/acme/agentic", false),
            (Method::POST, &ws, "/console/app-view/acme/agentic", false),
            (
                Method::GET,
                &ws,
                "/console/app-view/acme/agentic/../app/api/x",
                false,
            ),
            (
                Method::GET,
                &ws,
                "/console/app-view/acme/%2e%2e/agentic",
                false,
            ),
            (
                Method::GET,
                &ws,
                "/console/app-view/acme/app/api/state",
                false,
            ),
            (Method::GET, &ws, "/console/app-view/acme/", false),
            (
                Method::POST,
                &plain,
                "/console/app-view/acme/app/api/hooks/abandon",
                true,
            ),
        ] {
            let parts = RequestParts::new(headers, peer, path, None).with_method(&method);
            let got = matches!(chain.authenticate(&parts), ChainOutcome::Authenticated(_));
            assert_eq!(got, exempt, "{method} {path}");
        }
    }

    /// The console guard lets a remote peer's agentic upgrade through (the
    /// app authenticates it) but still refuses its other app-view requests.
    #[tokio::test]
    async fn guard_lets_only_the_agentic_upgrade_through() {
        for (upgrade, path, want) in [
            (true, "/console/app-view/acme/agentic", StatusCode::OK),
            (
                false,
                "/console/app-view/acme/agentic",
                StatusCode::FORBIDDEN,
            ),
            (
                true,
                "/console/app-view/acme/app/api/state",
                StatusCode::FORBIDDEN,
            ),
            (
                true,
                "/console/app-view/acme/agentic/../x",
                StatusCode::FORBIDDEN,
            ),
        ] {
            let app = Router::new()
                .fallback(|| async { StatusCode::OK })
                .layer(axum::middleware::from_fn(local_operator_guard));
            let mut b = Request::builder()
                .uri(path)
                .header(header::HOST, "nano.example");
            if upgrade {
                b = b
                    .header(header::UPGRADE, "websocket")
                    .header(header::CONNECTION, "Upgrade");
            }
            let mut req = b.body(Body::empty()).unwrap();
            req.extensions_mut()
                .insert(ConnectInfo(nano_server_net::PeerAddr(
                    "10.1.2.3:40000".parse().unwrap(),
                )));
            assert_eq!(
                app.oneshot(req).await.unwrap().status(),
                want,
                "{upgrade} {path}"
            );
        }
    }

    #[test]
    fn forbidden_detail_names_both_escape_hatches() {
        assert!(FORBIDDEN_DETAIL.contains(crate::TRUSTED_PROXIES_ENV));
        assert!(FORBIDDEN_DETAIL.contains(nano_server_runtime::net_exposure::CONSOLE_REMOTE_ENV));
    }

    #[test]
    fn self_target_kernel() {
        let lo: IpAddr = "127.0.0.1".parse().unwrap();
        let remote: IpAddr = "203.0.113.9".parse().unwrap();
        assert!(targets_self(&[lo], 8080, &[8080]));
        assert!(targets_self(&["::1".parse().unwrap()], 8080, &[8080]));
        assert!(targets_self(&["0.0.0.0".parse().unwrap()], 8080, &[8080]));
        assert!(!targets_self(&[lo], 8081, &[8080]));
        assert!(!targets_self(&[remote], 8080, &[8080]));
    }
}
