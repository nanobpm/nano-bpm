//! **Network access policy** for the ProcessOS HTTP server (#2300).
//!
//! ProcessOS is a local operator tool: it can register custom tools that run Python or
//! subprocesses, point at interpreter/sidecar binaries, and drive LLM investigations. So it
//! is **local-only by default**:
//!
//! - It listens on `127.0.0.1` unless `PROCESSOS_BIND` explicitly opts into another
//!   address (e.g. `0.0.0.0` for all interfaces).
//! - Listening on a non-loopback address **requires** `PROCESSOS_AUTH_TOKEN`; the server
//!   refuses to start without one. Requests from a non-loopback peer must then present the
//!   token (`Authorization: Bearer <t>`, `X-ProcessOS-Token: <t>`, or a
//!   `processos_token=<t>` cookie).
//! - Every request's `Host` must name a loopback host (DNS-rebinding defence) when bound
//!   to loopback, or be in `PROCESSOS_ALLOWED_HOSTS` (comma-separated; when set it is
//!   enforced for remote peers too — only with it unset does a token-authenticated remote
//!   peer of a non-loopback bind get any `Host`). A request carrying
//!   an `Origin` must be strictly same-origin with its `Host` (scheme aside): a foreign web
//!   page can never drive the API from the operator's browser.
//! - Some surfaces are **local-operator-only** even with a valid token: custom tool
//!   registration (`/api/tools*` mutations — Python/Subprocess backends execute code) and
//!   the binary-path settings (`pythonBin`, `llamaBin`), enforced in their handlers via the
//!   [`Peer`] extension this guard inserts.
//!
//! The decision is a pure function ([`decide`]) over plain inputs so it is unit-testable;
//! [`guard`] is the thin axum middleware that gathers those inputs.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use axum::extract::{ConnectInfo, Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

/// The resolved access policy (from the environment at boot).
#[derive(Clone, Debug)]
pub struct AccessPolicy {
    /// The address the server listens on.
    pub bind: IpAddr,
    /// The shared secret non-loopback peers must present. Mandatory for a non-loopback bind.
    pub token: Option<String>,
    /// Extra host names (beyond loopback names) accepted in `Host`/`Origin`.
    pub allowed_hosts: Vec<String>,
}

impl Default for AccessPolicy {
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            token: None,
            allowed_hosts: Vec::new(),
        }
    }
}

/// The request's peer classification, inserted as a request extension by [`guard`] so
/// handlers can enforce local-operator-only fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Peer {
    pub loopback: bool,
}

impl AccessPolicy {
    /// Resolve from `PROCESSOS_BIND`, `PROCESSOS_AUTH_TOKEN`, `PROCESSOS_ALLOWED_HOSTS`.
    pub fn from_env() -> Result<Self, String> {
        let env = |k: &str| std::env::var(k).ok().filter(|s| !s.trim().is_empty());
        Self::resolve(
            env("PROCESSOS_BIND").as_deref(),
            env("PROCESSOS_AUTH_TOKEN"),
            env("PROCESSOS_ALLOWED_HOSTS").as_deref(),
        )
    }

    /// Pure resolution (unit-testable). A non-loopback bind without a token is an error.
    pub fn resolve(
        bind: Option<&str>,
        token: Option<String>,
        allowed_hosts: Option<&str>,
    ) -> Result<Self, String> {
        let bind = match bind {
            None => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Some(s) => s
                .trim()
                .parse::<IpAddr>()
                .map_err(|e| format!("PROCESSOS_BIND '{s}' is not an IP address: {e}"))?,
        };
        let token = token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        if !bind.is_loopback() && token.is_none() {
            return Err(format!(
                "refusing to listen on non-loopback address {bind} without PROCESSOS_AUTH_TOKEN"
            ));
        }
        let allowed_hosts = allowed_hosts
            .unwrap_or("")
            .split(',')
            .map(|h| h.trim().to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
        Ok(Self {
            bind,
            token,
            allowed_hosts,
        })
    }

    /// The socket address to listen on.
    pub fn socket_addr(&self, port: u16) -> SocketAddr {
        SocketAddr::new(self.bind, port)
    }

    fn host_allowed(&self, host: &str) -> bool {
        is_loopback_host(host) || self.allowed_hosts.iter().any(|h| h == host)
    }
}

/// Is `path` (with `method`) a local-operator-only route regardless of token?
pub fn local_operator_only(method: &Method, path: &str) -> bool {
    is_mutating(method) && (path == "/api/tools" || path.starts_with("/api/tools/"))
}

/// Whether a method can change server state.
pub fn is_mutating(method: &Method) -> bool {
    !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

/// The inputs [`decide`] needs, gathered from the request.
pub struct RequestFacts<'a> {
    pub method: &'a Method,
    pub path: &'a str,
    pub host: Option<&'a str>,
    pub origin: Option<&'a str>,
    pub presented_token: Option<&'a str>,
    pub peer_loopback: bool,
}

/// Decide whether a request may proceed. `Err` carries the status + reason to return.
pub fn decide(policy: &AccessPolicy, req: &RequestFacts<'_>) -> Result<(), (StatusCode, String)> {
    let forbidden = |m: &str| Err((StatusCode::FORBIDDEN, m.to_string()));

    // 1. Host validation (DNS rebinding). When bound to a non-loopback address with no
    //    `PROCESSOS_ALLOWED_HOSTS` configured, any Host is acceptable from a
    //    token-authenticated remote peer (the operator has not named the box). Once an
    //    allow-list is configured it is enforced for every peer, remote ones included.
    let host_raw = req.host.unwrap_or("");
    let host = host_name(host_raw);
    let host_ok = !host.is_empty() && policy.host_allowed(&host);
    let any_host =
        !policy.bind.is_loopback() && !req.peer_loopback && policy.allowed_hosts.is_empty();
    if !host_ok && !any_host {
        return forbidden("Host header is not an allowed (loopback) host");
    }

    // 2. Origin validation: a browser request must come from the server's own origin.
    if let Some(origin) = req.origin {
        // Strictly same-origin: the allow-list governs only which Host may be served,
        // never which Origin is trusted (an allow-listed host on another port is a
        // different origin and must not bypass this check).
        let same =
            origin_authority(origin).is_some_and(|auth| auth.eq_ignore_ascii_case(host_raw.trim()));
        if !same {
            return forbidden("cross-origin request refused");
        }
    }

    // 3. Peer authentication: non-loopback peers must present the token.
    if !req.peer_loopback {
        let ok = match (&policy.token, req.presented_token) {
            (Some(expected), Some(got)) => constant_time_eq(expected.as_bytes(), got.as_bytes()),
            _ => false,
        };
        if !ok {
            return Err((
                StatusCode::UNAUTHORIZED,
                "a non-loopback client must present PROCESSOS_AUTH_TOKEN".to_string(),
            ));
        }
        // 4. Local-operator-only surfaces.
        if local_operator_only(req.method, req.path) {
            return forbidden("this route is local-operator-only (loopback clients only)");
        }
    }
    Ok(())
}

/// The axum middleware: gather facts, [`decide`], and insert the [`Peer`] extension.
pub async fn guard(
    State(policy): State<std::sync::Arc<AccessPolicy>>,
    mut req: Request,
    next: Next,
) -> Response {
    // A missing ConnectInfo (should not happen in the real server) fails closed.
    let peer_loopback = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|ci| ci.0.ip().is_loopback() || is_mapped_loopback(ci.0.ip()));
    let headers = req.headers();
    let token = presented_token(headers);
    let facts = RequestFacts {
        method: req.method(),
        path: req.uri().path(),
        host: headers.get(header::HOST).and_then(|v| v.to_str().ok()),
        origin: headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()),
        presented_token: token.as_deref(),
        peer_loopback,
    };
    if let Err((status, msg)) = decide(&policy, &facts) {
        tracing::warn!(path = %req.uri().path(), %status, reason = %msg, "request refused by access policy");
        return (status, axum::Json(serde_json::json!({ "error": msg }))).into_response();
    }
    req.extensions_mut().insert(Peer {
        loopback: peer_loopback,
    });
    next.run(req).await
}

fn is_mapped_loopback(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback()),
        IpAddr::V4(_) => false,
    }
}

fn presented_token(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(t) = v.strip_prefix("Bearer ") {
            return Some(t.trim().to_string());
        }
    }
    if let Some(v) = headers
        .get("x-processos-token")
        .and_then(|v| v.to_str().ok())
    {
        return Some(v.trim().to_string());
    }
    let cookies = headers.get(header::COOKIE).and_then(|v| v.to_str().ok())?;
    cookies.split(';').find_map(|c| {
        c.trim()
            .strip_prefix("processos_token=")
            .map(|t| t.to_string())
    })
}

/// The host name of a `Host`-style authority (`name[:port]`, `[v6]:port`), lowercased.
fn host_name(authority: &str) -> String {
    let a = authority.trim();
    let name = if let Some(rest) = a.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else {
        a.rsplit_once(':').map_or(a, |(h, _)| h)
    };
    name.to_ascii_lowercase()
}

/// The `host[:port]` authority of an `http(s)://…` origin; `None` for `null`/opaque.
fn origin_authority(origin: &str) -> Option<&str> {
    let o = origin.trim();
    let rest = o
        .strip_prefix("http://")
        .or_else(|| o.strip_prefix("https://"))?;
    let auth = rest.split('/').next().unwrap_or("");
    (!auth.is_empty()).then_some(auth)
}

fn is_loopback_host(host: &str) -> bool {
    if host == "localhost" || host.ends_with(".localhost") {
        return true;
    }
    host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts<'a>(
        method: &'a Method,
        path: &'a str,
        host: Option<&'a str>,
        origin: Option<&'a str>,
        token: Option<&'a str>,
        loopback: bool,
    ) -> RequestFacts<'a> {
        RequestFacts {
            method,
            path,
            host,
            origin,
            presented_token: token,
            peer_loopback: loopback,
        }
    }

    #[test]
    fn default_policy_is_loopback_without_token() {
        let p = AccessPolicy::resolve(None, None, None).unwrap();
        assert!(p.bind.is_loopback());
        assert_eq!(p.socket_addr(8090).to_string(), "127.0.0.1:8090");
    }

    #[test]
    fn non_loopback_bind_requires_token() {
        assert!(AccessPolicy::resolve(Some("0.0.0.0"), None, None).is_err());
        assert!(AccessPolicy::resolve(Some("0.0.0.0"), Some("  ".into()), None).is_err());
        let p = AccessPolicy::resolve(Some("0.0.0.0"), Some("s3cret".into()), None).unwrap();
        assert_eq!(p.token.as_deref(), Some("s3cret"));
        assert!(AccessPolicy::resolve(Some("not-an-ip"), None, None).is_err());
    }

    #[test]
    fn host_must_be_loopback_when_bound_to_loopback() {
        let p = AccessPolicy::default();
        let get = Method::GET;
        for ok in [
            "localhost:8090",
            "127.0.0.1:8090",
            "[::1]:8090",
            "localhost",
        ] {
            assert!(
                decide(&p, &facts(&get, "/", Some(ok), None, None, true)).is_ok(),
                "{ok}"
            );
        }
        for bad in ["evil.example:8090", "evil.example", ""] {
            assert!(
                decide(&p, &facts(&get, "/", Some(bad), None, None, true)).is_err(),
                "{bad}"
            );
        }
        assert!(decide(&p, &facts(&get, "/", None, None, None, true)).is_err());
        let p2 = AccessPolicy::resolve(None, None, Some("box.lan")).unwrap();
        assert!(decide(
            &p2,
            &facts(&get, "/", Some("box.lan:8090"), None, None, true)
        )
        .is_ok());
    }

    #[test]
    fn allow_listed_origin_on_other_port_is_cross_origin() {
        let p = AccessPolicy::resolve(None, None, Some("box.lan")).unwrap();
        let post = Method::POST;
        let h = Some("box.lan:8090");
        assert!(decide(
            &p,
            &facts(
                &post,
                "/api/pilot/reset",
                h,
                Some("http://box.lan:9000"),
                None,
                true
            )
        )
        .is_err());
        assert!(decide(
            &p,
            &facts(
                &post,
                "/api/pilot/reset",
                h,
                Some("http://box.lan:8090"),
                None,
                true
            )
        )
        .is_ok());
    }

    #[test]
    fn origin_must_match_host() {
        let p = AccessPolicy::default();
        let post = Method::POST;
        let h = Some("127.0.0.1:8090");
        assert!(decide(
            &p,
            &facts(
                &post,
                "/api/x",
                h,
                Some("http://127.0.0.1:8090"),
                None,
                true
            )
        )
        .is_ok());
        for bad in [
            "https://evil.example",
            "null",
            "http://127.0.0.1:9999.evil",
            "file://",
        ] {
            assert!(
                decide(&p, &facts(&post, "/api/x", h, Some(bad), None, true)).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn configured_allow_list_is_enforced_for_remote_peers() {
        let p =
            AccessPolicy::resolve(Some("0.0.0.0"), Some("tok".into()), Some("box.lan")).unwrap();
        let get = Method::GET;
        let ok = |h| {
            decide(
                &p,
                &facts(&get, "/api/x", Some(h), None, Some("tok"), false),
            )
        };
        assert!(ok("box.lan:8090").is_ok());
        assert!(
            ok("other.example:8090").is_err(),
            "remote Host outside the allow-list"
        );
        // Unset allow-list: an authenticated remote peer may use any Host.
        let open = AccessPolicy::resolve(Some("0.0.0.0"), Some("tok".into()), None).unwrap();
        assert!(decide(
            &open,
            &facts(
                &get,
                "/api/x",
                Some("other.example:8090"),
                None,
                Some("tok"),
                false
            )
        )
        .is_ok());
    }

    #[test]
    fn non_loopback_peer_needs_token_and_never_reaches_local_only_routes() {
        let p = AccessPolicy::resolve(Some("0.0.0.0"), Some("tok".into()), None).unwrap();
        let post = Method::POST;
        let h = Some("box.lan:8090");
        let st = |r: Result<(), (StatusCode, String)>| r.err().map(|e| e.0);
        assert_eq!(
            st(decide(&p, &facts(&post, "/api/x", h, None, None, false))),
            Some(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            st(decide(
                &p,
                &facts(&post, "/api/x", h, None, Some("nope"), false)
            )),
            Some(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            st(decide(
                &p,
                &facts(&post, "/api/x", h, None, Some("tok"), false)
            )),
            None
        );
        assert_eq!(
            st(decide(
                &p,
                &facts(&post, "/api/tools", h, None, Some("tok"), false)
            )),
            Some(StatusCode::FORBIDDEN)
        );
        assert_eq!(
            st(decide(
                &p,
                &facts(&Method::DELETE, "/api/tools/a", h, None, Some("tok"), false)
            )),
            Some(StatusCode::FORBIDDEN)
        );
        assert_eq!(
            st(decide(
                &p,
                &facts(&Method::GET, "/api/tools", h, None, Some("tok"), false)
            )),
            None
        );
        // Loopback peers on the same server still need a loopback Host.
        assert!(decide(
            &p,
            &facts(
                &post,
                "/api/tools",
                Some("127.0.0.1:8090"),
                None,
                None,
                true
            )
        )
        .is_ok());
    }

    #[test]
    fn token_extraction_forms() {
        let mut h = HeaderMap::new();
        h.insert(header::AUTHORIZATION, "Bearer abc".parse().unwrap());
        assert_eq!(presented_token(&h).as_deref(), Some("abc"));
        let mut h = HeaderMap::new();
        h.insert("x-processos-token", "def".parse().unwrap());
        assert_eq!(presented_token(&h).as_deref(), Some("def"));
        let mut h = HeaderMap::new();
        h.insert(header::COOKIE, "a=1; processos_token=ghi".parse().unwrap());
        assert_eq!(presented_token(&h).as_deref(), Some("ghi"));
    }
}
