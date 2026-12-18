//! Remote-peer authentication for the gateway's public listener (issue #2299).
//!
//! Secure by default: with no configuration the gateway listens on loopback
//! only. Exposing it beyond this host (`--listen-all`, `--listen <ip>`,
//! `NANOBPM_LISTEN`) is refused at startup unless an API token is configured
//! ([`API_TOKEN_ENV`]); every request that does not come straight from a
//! loopback peer must then present `Authorization: Bearer <token>`.
//!
//! The decision is pure ([`decide`]) so it is unit-tested without a socket.
//! Every serving entry point (the gateway and, since #2706, the standalone
//! console) installs the pluggable security gate (`security::gate`), whose
//! default chain is [`RemoteAuth::chain`]'s; there is no separate legacy
//! layer to drift from it.

use std::net::IpAddr;
use std::sync::Arc;

use axum::http::{HeaderMap, header};

use crate::security::loopback::{ExemptPaths, LoopbackProvider};
use crate::security::static_tokens::StaticTokensProvider;
use crate::security::{AuthProvider, ChainOutcome, ProviderChain, RequestParts};

/// The intra-cluster route: the only path the cluster secret authenticates.
pub const CLUSTER_PATH: &str = "/cluster";

/// Env var holding the bearer token remote peers must present.
pub const API_TOKEN_ENV: &str = "NANOBPM_API_TOKEN";

/// Shortest accepted token: 32 characters (e.g. `openssl rand -hex 16` or
/// longer). A short token is a guessable token, so it is refused, not warned.
pub const MIN_API_TOKEN_LEN: usize = 32;

/// Headers a reverse proxy uses to speak for the original client. A request
/// carrying one came through a proxy, so its loopback TCP peer says nothing
/// about the real client: it must authenticate like any remote peer. The one
/// definition shared by this layer and the console's local-operator gate, so
/// the two cannot drift.
pub const FORWARDING_HEADERS: [&str; 7] = [
    "forwarded",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
    "x-forwarded-port",
    "x-forwarded-server",
    "x-real-ip",
];

/// Env var: comma-separated IP addresses of reverse proxies whose forwarding
/// headers are trusted (issue #2299 review). Unset (the default) means **no**
/// proxy is trusted. Unparseable entries are ignored (they trust nothing).
pub const TRUSTED_PROXIES_ENV: &str = "NANOBPM_TRUSTED_PROXIES";

/// Parses [`TRUSTED_PROXIES_ENV`] (canonicalized, so an IPv4-mapped entry
/// matches the IPv4 peer).
pub fn parse_trusted_proxies(raw: &str) -> Vec<std::net::IpAddr> {
    raw.split(',')
        .filter_map(|s| s.trim().parse::<std::net::IpAddr>().ok())
        .map(|ip| ip.to_canonical())
        .collect()
}

/// The process-wide trusted-proxy list, read once from [`TRUSTED_PROXIES_ENV`].
pub fn trusted_proxies() -> &'static [std::net::IpAddr] {
    static TRUSTED: std::sync::OnceLock<Vec<std::net::IpAddr>> = std::sync::OnceLock::new();
    TRUSTED.get_or_init(|| {
        parse_trusted_proxies(&std::env::var(TRUSTED_PROXIES_ENV).unwrap_or_default())
    })
}

/// The one loopback predicate for IP addresses: any `127.0.0.0/8` address,
/// `::1` in any spelling, and IPv4-mapped loopback (`::ffff:127.x.y.z`).
/// Shared by the startup token decision, the peer check and the `Host` /
/// `Origin` checks so they cannot disagree about what "loopback" means.
pub fn ip_is_loopback(ip: IpAddr) -> bool {
    ip.to_canonical().is_loopback()
}

/// Whether an `authority` (`host[:port]`, bracketed IPv6 allowed) names this
/// host's loopback: `localhost`, or an IP literal [`ip_is_loopback`] accepts.
pub fn authority_is_loopback(authority: &str) -> bool {
    let host = authority_host(authority);
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(ip_is_loopback)
}

/// The startup decision: which token (if any) guards remote peers.
///
/// - a configured token shorter than [`MIN_API_TOKEN_LEN`] → error;
/// - a non-loopback bind without a token → error (the gateway would be
///   reachable from the network with no authentication);
/// - otherwise the (possibly absent) token. With no token, remote peers (e.g.
///   a same-host reverse proxy) are refused, never let through.
///
/// The error text names the env var but never echoes the token.
pub fn resolve_api_token(listen_ip: IpAddr, env: Option<&str>) -> Result<Option<String>, String> {
    let token = validate_api_token(env)?;
    if token.is_none() && !ip_is_loopback(listen_ip) {
        return Err(format!(
            "listening on {listen_ip} exposes the gateway beyond this host; set \
             {API_TOKEN_ENV} (at least {MIN_API_TOKEN_LEN} characters) so remote peers must \
             authenticate with `Authorization: Bearer <token>`, or listen on 127.0.0.1"
        ));
    }
    Ok(token)
}

/// THE single validator of a `NANOBPM_API_TOKEN` value (shared by
/// [`resolve_api_token`] and the `static-tokens` provider): trimmed, blank =
/// unset, shorter than [`MIN_API_TOKEN_LEN`] characters = error. The error
/// names the env var but never echoes the token.
pub fn validate_api_token(env: Option<&str>) -> Result<Option<String>, String> {
    let token = env.map(str::trim).filter(|t| !t.is_empty());
    if let Some(t) = token
        && t.chars().count() < MIN_API_TOKEN_LEN
    {
        return Err(format!(
            "{API_TOKEN_ENV} is too short: use at least {MIN_API_TOKEN_LEN} characters"
        ));
    }
    Ok(token.map(str::to_string))
}

/// The `Authorization` value this node's own outbound calls to peer nodes
/// (the cluster dial) send, so a cluster whose members are
/// exposed beyond loopback keeps working: members share the token.
pub fn outbound_authorization() -> Option<String> {
    std::env::var(API_TOKEN_ENV)
        .ok()
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .map(|t| format!("Bearer {t}"))
}

/// The default (env-only) provider configuration; see [`RemoteAuth::chain`].
#[derive(Clone)]
pub struct RemoteAuth {
    /// The bearer token; `None` refuses every remote peer.
    pub token: Option<Arc<str>>,
    /// `(header name, value)` of the intra-cluster secret: a peer node that
    /// presents it is authenticated on [`CLUSTER_PATH`] only (it dials
    /// `/cluster` without a bearer). It never stands in for the API token on
    /// any other path.
    pub cluster_secret: Option<(&'static str, Arc<crate::secret::SharedClusterSecrets>)>,
    /// Requests that authenticate themselves and stay reachable without the
    /// bearer (the webhook ingresses, which carry their own secret, an app's
    /// agentic WebSocket upgrade, which the app authenticates, and the
    /// liveness probe).
    pub exempt: fn(&RequestParts<'_>) -> bool,
    /// Browser origins the operator allowed cross-origin
    /// (`NANOBPM_CORS_ORIGINS`; `*` = any). A loopback request whose `Origin`
    /// is neither loopback nor listed is a foreign page in a local browser
    /// (cross-site WebSocket hijacking, which CORS does not stop): it gets no
    /// loopback exemption.
    pub allowed_origins: Vec<String>,
    /// Extra `Host` names (beyond loopback) the operator serves this listener
    /// under ([`ALLOWED_HOSTS_ENV`], lower-case, no port). A loopback request
    /// whose `Host` is neither loopback nor listed gets no loopback exemption:
    /// that is a DNS-rebinding page (`evil.example` re-pointed at 127.0.0.1)
    /// reaching the gateway through the victim's browser.
    pub allowed_hosts: Vec<String>,
}

/// Env var listing extra host names (comma-separated, e.g. `nano.internal`)
/// that a loopback request's `Host` header may carry and still be exempt.
pub const ALLOWED_HOSTS_ENV: &str = "NANOBPM_ALLOWED_HOSTS";

/// Parses [`ALLOWED_HOSTS_ENV`]: comma-separated host names, trimmed,
/// lower-cased, empties dropped. Unset → none (loopback names only).
pub fn parse_allowed_hosts(env: Option<&str>) -> Vec<String> {
    env.unwrap_or("")
        .split(',')
        .map(|h| h.trim().trim_end_matches('.').to_ascii_lowercase())
        .filter(|h| !h.is_empty())
        .collect()
}

/// The host name of an `authority` (`host[:port]`, bracketed IPv6 allowed),
/// lower-cased, without a trailing dot.
fn authority_host(authority: &str) -> String {
    let host_name = if let Some(rest) = authority.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else if authority.matches(':').count() > 1 {
        authority
    } else {
        authority.split(':').next().unwrap_or("")
    };
    host_name.trim_end_matches('.').to_ascii_lowercase()
}

/// Whether the request's `Host` (if any) may use the loopback exemption:
/// absent (HTTP/1.0 or a native client), a loopback name, or explicitly
/// allowed. Anything else is a DNS-rebinding page and must authenticate.
///
/// HTTP/2 carries the authority in the `:authority` pseudo-header (exposed as
/// the request URI's authority), not `Host`: `uri_authority` is checked too,
/// so a rebinding page cannot dodge the check by speaking HTTP/2.
pub(crate) fn host_permits_loopback(
    allowed_hosts: &[String],
    headers: &HeaderMap,
    uri_authority: Option<&str>,
) -> bool {
    let permitted = |host: &str| {
        let host = host.trim();
        authority_is_loopback(host) || {
            let name = authority_host(host);
            allowed_hosts.contains(&name)
        }
    };
    if uri_authority.is_some_and(|a| !permitted(a)) {
        return false;
    }
    let Some(host) = headers.get(header::HOST) else {
        return true;
    };
    let Ok(host) = host.to_str() else {
        return false;
    };
    permitted(host)
}

/// Whether the request's `Origin` (if any) may use the loopback exemption:
/// absent (native clients), loopback, or explicitly allowed.
pub(crate) fn origin_permits_loopback(allowed_origins: &[String], headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    let origin = origin.trim().trim_end_matches('/');
    let authority = origin.split_once("://").map(|(_, a)| a).unwrap_or(origin);
    authority_is_loopback(authority) || origin_is_allow_listed(allowed_origins, origin)
}

/// Whether a normalised `origin` (trimmed, no trailing `/`) is in the
/// operator's CORS allow-list (`NANOBPM_CORS_ORIGINS`) as an EXPLICIT entry.
/// Entries are compared trimmed and without a trailing `/`. A wildcard `*`
/// (permissive CORS) names no app, so it is never a trust grant here: CORS
/// does not protect WebSockets or simple POSTs, and honouring `*` would let
/// any web page reach a credential-free path. The one matcher every provider
/// uses, so the allow-list means the same thing everywhere.
pub(crate) fn origin_is_allow_listed(allowed_origins: &[String], origin: &str) -> bool {
    allowed_origins.iter().any(|o| {
        let o = o.trim();
        o != "*" && o.trim_end_matches('/') == origin
    })
}

/// What [`decide`] concluded about one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Serve it.
    Allow,
    /// Refuse with `401`.
    Unauthorized,
}

/// The pure per-request decision. `peer` is the TCP peer (`None` when unknown:
/// fail closed).
pub fn decide(
    auth: &RemoteAuth,
    peer: Option<IpAddr>,
    path: &str,
    headers: &HeaderMap,
) -> Decision {
    decide_with_authority(auth, peer, path, headers, None)
}

/// [`decide`] with the request URI's authority (HTTP/2 `:authority`, or an
/// absolute-form HTTP/1 target), which must also name an allowed host for
/// the loopback exemption.
pub fn decide_with_authority(
    auth: &RemoteAuth,
    peer: Option<IpAddr>,
    path: &str,
    headers: &HeaderMap,
    uri_authority: Option<&str>,
) -> Decision {
    match auth
        .chain()
        .authenticate(&RequestParts::new(headers, peer, path, uri_authority))
    {
        ChainOutcome::Authenticated(_) => Decision::Allow,
        ChainOutcome::Rejected(_) | ChainOutcome::Unauthenticated => Decision::Unauthorized,
    }
}

/// The `401` body. Fixed text: it never echoes what was presented.
pub const UNAUTHORIZED_DETAIL: &str = "requests from beyond this host must send \
     `Authorization: Bearer <token>` with the token configured in NANOBPM_API_TOKEN";

impl RemoteAuth {
    /// The provider chain equivalent to this configuration (epic #2533), in
    /// today's order: the loopback exemption, exempt paths, the cluster secret
    /// on [`CLUSTER_PATH`], then the bearer token.
    pub fn chain(&self) -> ProviderChain {
        let mut providers: Vec<Arc<dyn AuthProvider>> = vec![
            Arc::new(LoopbackProvider {
                allowed_origins: self.allowed_origins.clone(),
                allowed_hosts: self.allowed_hosts.clone(),
            }),
            Arc::new(ExemptPaths {
                exempt: Box::new(self.exempt),
            }),
        ];
        if let Some((header, secrets)) = &self.cluster_secret {
            providers.push(Arc::new(crate::secret::ClusterSecretProvider {
                header,
                path: CLUSTER_PATH,
                secrets: secrets.clone(),
            }));
        }
        if let Some(token) = &self.token {
            providers.push(Arc::new(StaticTokensProvider::single(token)));
        }
        ProviderChain::new(providers)
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use axum::body::Body;
    use axum::extract::ConnectInfo;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use super::*;
    use crate::PeerAddr;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    fn no_exempt(_: &RequestParts<'_>) -> bool {
        false
    }

    fn hooks_exempt(r: &RequestParts<'_>) -> bool {
        r.path.starts_with("/hooks/")
    }

    fn gated(router: axum::Router, auth: RemoteAuth) -> axum::Router {
        crate::security::gate::apply_gate(
            router,
            Arc::new(crate::security::gate::ChainGate {
                chain: auth.chain(),
            }),
        )
    }

    fn auth(token: Option<&str>) -> RemoteAuth {
        RemoteAuth {
            token: token.map(Arc::from),
            cluster_secret: Some((
                "x-nano-cluster-secret",
                Arc::new(crate::secret::SharedClusterSecrets::new(
                    crate::secret::ClusterSecretSet::single("cluster-s3cret"),
                )),
            )),
            exempt: hooks_exempt,
            allowed_origins: vec!["http://ide.example:5173".to_string()],
            allowed_hosts: vec!["nano.internal".to_string()],
        }
    }

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, v.parse().unwrap());
        }
        h
    }

    #[test]
    fn default_loopback_needs_no_token_and_non_loopback_requires_one() {
        assert_eq!(
            resolve_api_token("127.0.0.1".parse().unwrap(), None),
            Ok(None)
        );
        assert_eq!(
            resolve_api_token("::1".parse().unwrap(), Some(" ")),
            Ok(None)
        );
        for ip in ["0.0.0.0", "::", "10.0.0.5", "192.168.1.2"] {
            let err = resolve_api_token(ip.parse().unwrap(), None).unwrap_err();
            assert!(err.contains(API_TOKEN_ENV), "{ip}: {err}");
            assert_eq!(
                resolve_api_token(ip.parse().unwrap(), Some(TOKEN)),
                Ok(Some(TOKEN.to_string()))
            );
        }
    }

    #[test]
    fn short_token_is_refused_without_echoing_it() {
        let short = "hunter2-short-token";
        let err = resolve_api_token("0.0.0.0".parse().unwrap(), Some(short)).unwrap_err();
        assert!(!err.contains(short), "{err}");
        assert!(resolve_api_token("127.0.0.1".parse().unwrap(), Some(short)).is_err());
    }

    #[test]
    fn loopback_peer_is_allowed_without_token() {
        let a = auth(None);
        for ip in ["127.0.0.1", "::1"] {
            assert_eq!(
                decide(
                    &a,
                    Some(ip.parse().unwrap()),
                    "/v2/topology",
                    &HeaderMap::new()
                ),
                Decision::Allow
            );
        }
    }

    #[test]
    fn remote_peer_needs_the_bearer() {
        let peer = Some("10.0.0.9".parse().unwrap());
        let a = auth(Some(TOKEN));
        let ok = format!("Bearer {TOKEN}");
        let lower = format!("bearer {TOKEN}");
        assert_eq!(
            decide(
                &a,
                peer,
                "/v2/topology",
                &headers(&[("authorization", &ok)])
            ),
            Decision::Allow
        );
        assert_eq!(
            decide(
                &a,
                peer,
                "/v2/topology",
                &headers(&[("authorization", &lower)])
            ),
            Decision::Allow
        );
        for bad in [
            HeaderMap::new(),
            headers(&[("authorization", "Bearer wrong")]),
            headers(&[("authorization", &format!("Basic {TOKEN}"))]),
            headers(&[("authorization", &format!("Bearer {TOKEN}x"))]),
        ] {
            assert_eq!(
                decide(&a, peer, "/v2/topology", &bad),
                Decision::Unauthorized
            );
        }
        // No token configured: remote peers are refused, never let through.
        assert_eq!(
            decide(
                &auth(None),
                peer,
                "/v2/topology",
                &headers(&[("authorization", &ok)])
            ),
            Decision::Unauthorized
        );
        // Unknown peer fails closed.
        assert_eq!(
            decide(&a, None, "/v2/topology", &HeaderMap::new()),
            Decision::Unauthorized
        );
    }

    #[test]
    fn proxied_loopback_request_must_authenticate() {
        let lo = Some("127.0.0.1".parse().unwrap());
        let a = auth(Some(TOKEN));
        for h in ["forwarded", "x-forwarded-for", "x-real-ip"] {
            assert_eq!(
                decide(&a, lo, "/v2/topology", &headers(&[(h, "203.0.113.7")])),
                Decision::Unauthorized,
                "{h}"
            );
        }
    }

    #[test]
    fn exempt_paths_and_cluster_secret() {
        let peer = Some("10.0.0.9".parse().unwrap());
        let a = auth(Some(TOKEN));
        assert_eq!(
            decide(&a, peer, "/hooks/x", &HeaderMap::new()),
            Decision::Allow
        );
        assert_eq!(
            decide(
                &a,
                peer,
                "/cluster",
                &headers(&[("x-nano-cluster-secret", "cluster-s3cret")])
            ),
            Decision::Allow
        );
        assert_eq!(
            decide(
                &a,
                peer,
                "/cluster",
                &headers(&[("x-nano-cluster-secret", "nope")])
            ),
            Decision::Unauthorized
        );
        // The cluster secret also authenticates the read-only peer probes
        // (the gates refuse a non-`GET` there, see `cluster_peer_verdict`) ...
        for path in crate::secret::PEER_PROBE_PATHS {
            assert_eq!(
                decide(
                    &a,
                    peer,
                    path,
                    &headers(&[("x-nano-cluster-secret", "cluster-s3cret")])
                ),
                Decision::Allow,
                "{path}"
            );
        }
        // ... but is not an alternative public API credential.
        for path in [
            "/v2/process-instances",
            "/falcon",
            "/mcp",
            "/cluster/x",
            "/clusterx",
            "/metricsx",
        ] {
            assert_eq!(
                decide(
                    &a,
                    peer,
                    path,
                    &headers(&[("x-nano-cluster-secret", "cluster-s3cret")])
                ),
                Decision::Unauthorized,
                "{path}"
            );
        }
        let none = RemoteAuth {
            exempt: no_exempt,
            ..auth(Some(TOKEN))
        };
        assert_eq!(
            decide(&none, peer, "/hooks/x", &HeaderMap::new()),
            Decision::Unauthorized
        );
    }

    /// End to end through the layer: a remote peer gets a fixed 401 body that
    /// never echoes the presented or configured token.
    #[tokio::test]
    async fn layer_refuses_remote_peer_without_leaking_tokens() {
        let app = gated(
            axum::Router::new().route("/v2/x", axum::routing::get(|| async { "ok" })),
            auth(Some(TOKEN)),
        );
        let call = |peer: &str, authz: Option<String>| {
            let mut req = Request::builder().uri("/v2/x");
            if let Some(v) = authz {
                req = req.header("authorization", v);
            }
            let mut req = req.body(Body::empty()).unwrap();
            let addr: SocketAddr = peer.parse().unwrap();
            req.extensions_mut().insert(ConnectInfo(PeerAddr(addr)));
            app.clone().oneshot(req)
        };
        let r = call("10.0.0.9:1234", Some("Bearer guess-guess-guess".into()))
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        let body = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(
            !body.contains(TOKEN) && !body.contains("guess-guess"),
            "{body}"
        );
        let r = call("10.0.0.9:1234", Some(format!("Bearer {TOKEN}")))
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let r = call("127.0.0.1:1234", None).await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }

    #[test]
    fn every_forwarding_header_strips_the_loopback_exemption() {
        let a = auth(None);
        for h in FORWARDING_HEADERS {
            assert_eq!(
                decide(
                    &a,
                    Some("127.0.0.1".parse().unwrap()),
                    "/v2/topology",
                    &headers(&[(h, "x")])
                ),
                Decision::Unauthorized,
                "{h}"
            );
        }
    }

    /// Every listen address that needs no token at startup must also pass
    /// the `Host` check when a client addresses it, or a tokenless gateway
    /// would 401 its own configured loopback address.
    #[test]
    fn tokenless_loopback_listen_addresses_pass_the_host_check() {
        let a = auth(None);
        for (ip, host) in [
            ("127.0.0.1", "127.0.0.1:8080"),
            ("127.0.0.2", "127.0.0.2:8080"),
            ("127.255.255.254", "127.255.255.254"),
            ("::1", "[::1]:8080"),
            ("0:0:0:0:0:0:0:1", "[0:0:0:0:0:0:0:1]:8080"),
            ("::ffff:127.0.0.3", "[::ffff:127.0.0.3]:8080"),
        ] {
            let ip: IpAddr = ip.parse().unwrap();
            assert_eq!(resolve_api_token(ip, None), Ok(None), "{ip}");
            assert!(authority_is_loopback(host), "{host}");
            assert_eq!(
                decide(&a, Some(ip), "/v2/topology", &headers(&[("host", host)])),
                Decision::Allow,
                "{host}"
            );
        }
        for host in [
            "128.0.0.1",
            "[::2]:80",
            "127.0.0.1.evil.example",
            "evil.example",
        ] {
            assert!(!authority_is_loopback(host), "{host}");
        }
    }

    #[test]
    fn ipv4_mapped_loopback_peer_is_loopback() {
        assert_eq!(
            decide(
                &auth(None),
                Some("::ffff:127.0.0.1".parse().unwrap()),
                "/v2/topology",
                &HeaderMap::new()
            ),
            Decision::Allow
        );
    }

    #[test]
    fn foreign_browser_origin_gets_no_loopback_exemption() {
        let a = auth(Some(TOKEN));
        let lo = Some("127.0.0.1".parse().unwrap());
        for o in ["https://evil.example", "null"] {
            let h = headers(&[("origin", o), ("upgrade", "websocket")]);
            assert_eq!(decide(&a, lo, "/falcon", &h), Decision::Unauthorized, "{o}");
        }
        for o in [
            "http://localhost:3000",
            "http://[::1]:8080",
            "http://ide.example:5173",
        ] {
            assert_eq!(
                decide(&a, lo, "/falcon", &headers(&[("origin", o)])),
                Decision::Allow,
                "{o}"
            );
        }
        let bearer = format!("Bearer {TOKEN}");
        let h = headers(&[
            ("origin", "https://evil.example"),
            ("authorization", &bearer),
        ]);
        assert_eq!(decide(&a, lo, "/falcon", &h), Decision::Allow);
    }

    #[test]
    fn wildcard_cors_grants_no_loopback_exemption() {
        let mut a = auth(Some(TOKEN));
        a.allowed_origins = vec!["*".to_string()];
        let lo = Some("127.0.0.1".parse().unwrap());
        for h in [
            headers(&[("origin", "https://evil.example")]),
            headers(&[("origin", "https://evil.example"), ("upgrade", "websocket")]),
        ] {
            assert_eq!(decide(&a, lo, "/falcon", &h), Decision::Unauthorized);
        }
        assert!(!origin_is_allow_listed(
            &[" * ".to_string()],
            "https://evil.example"
        ));
        assert!(origin_is_allow_listed(
            &[" https://app.example/ ".to_string()],
            "https://app.example"
        ));
    }

    #[test]
    fn dns_rebinding_host_gets_no_loopback_exemption() {
        let a = auth(Some(TOKEN));
        let lo: Option<IpAddr> = Some("127.0.0.1".parse().unwrap());
        for host in [
            "evil.example",
            "evil.example:8080",
            "127.0.0.1.evil.example",
        ] {
            assert_eq!(
                decide(&a, lo, "/v2/topology", &headers(&[("host", host)])),
                Decision::Unauthorized,
                "{host}"
            );
        }
        // ... but the bearer still works through any Host.
        let bearer = format!("Bearer {TOKEN}");
        assert_eq!(
            decide(
                &a,
                lo,
                "/v2/topology",
                &headers(&[("host", "evil.example"), ("authorization", &bearer)])
            ),
            Decision::Allow
        );
        for host in [
            "localhost:8080",
            "LOCALHOST",
            "127.0.0.1",
            "[::1]:8080",
            "nano.internal",
            "Nano.Internal:8080",
        ] {
            assert_eq!(
                decide(&a, lo, "/v2/topology", &headers(&[("host", host)])),
                Decision::Allow,
                "{host}"
            );
        }
        assert_eq!(
            decide(&a, lo, "/v2/topology", &HeaderMap::new()),
            Decision::Allow
        );
        // HTTP/2: the authority arrives as `:authority` (the URI), not `Host`.
        assert_eq!(
            decide_with_authority(
                &a,
                lo,
                "/v2/topology",
                &HeaderMap::new(),
                Some("evil.example:8080")
            ),
            Decision::Unauthorized
        );
        assert_eq!(
            decide_with_authority(
                &a,
                lo,
                "/v2/topology",
                &HeaderMap::new(),
                Some("localhost:8080")
            ),
            Decision::Allow
        );
    }

    #[tokio::test]
    async fn layer_refuses_rebound_host_without_origin() {
        let app = gated(
            axum::Router::new().route("/v2/topology", axum::routing::get(|| async { "ok" })),
            auth(Some(TOKEN)),
        );
        let lo: SocketAddr = "127.0.0.1:5555".parse().unwrap();
        for (host, want) in [
            ("evil.example:8080", StatusCode::UNAUTHORIZED),
            ("localhost:8080", StatusCode::OK),
        ] {
            let mut req = Request::get("/v2/topology")
                .header("host", host)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut()
                .insert(ConnectInfo(crate::PeerAddr(lo)));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), want, "{host}");
        }
    }

    #[test]
    fn allowed_hosts_parse() {
        assert!(parse_allowed_hosts(None).is_empty());
        assert!(parse_allowed_hosts(Some(" , ")).is_empty());
        assert_eq!(
            parse_allowed_hosts(Some(" Nano.Internal. ,box")),
            vec!["nano.internal".to_string(), "box".to_string()]
        );
    }
}
