//! Console login (#2706): the sign-in pages and the session cookie.
//!
//! Routes, all under [`AUTH_PREFIX`] (exempt from the security gate, so a
//! signed-out browser can reach them):
//!
//! | route | what it does |
//! |---|---|
//! | `GET  /console/auth/login` | the login page: a username/password form (when `basic` is active) and a link to the OIDC login (when an issuer has `console-login`) |
//! | `POST /console/auth/login` | checks the form against the `basic` users and starts a session |
//! | `GET  /console/auth/oidc/start` | starts the authorization-code flow with PKCE (S256), `state` and `nonce` |
//! | `GET  /console/auth/oidc/callback` | exchanges the code, verifies the ID token and starts a session |
//! | `POST /console/auth/logout` | ends the session and clears the cookie |
//! | `GET  /console/auth/config` | what the console needs to know: which sign-in methods exist, and the app origin |
//! | `GET  /console/auth/app-handoff/{name}` | with `app-origin` set, on the console origin: records a pending app UI handoff, then (with the `begin` handle) mints the token ([`super::app_origin`], #2854) |
//! | `GET  /console/auth/app-handoff/{name}/begin` | on the app origin: binds the browser's app-origin credential to the handoff and returns to the console |
//! | `POST /console/auth/app-handoff/{name}/redeem` | on the app origin: redeems the token and sets the app cookie (`GET` answers `405`) |
//!
//! Sessions are server-side ([`super::session`]); an OIDC session ends at the
//! ID token's `exp`. [`login_redirect`] turns a signed-out browser's `401` on
//! a console page into a redirect to the login page, and drops the `Basic`
//! challenge from browser `401`s, so the browser's own Basic prompt never
//! shows.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Form, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::basic::BasicProvider;
use super::config::{ConsoleLoginSection, SecurityConfig};
use super::oidc::{OidcProvider, redact_url, url_is_secure};
use super::session::{
    DEFAULT_SESSION_TTL, SESSION_COOKIE, SessionStore, clear_session_cookie, cookie_value,
    now_secs, random_token, session_cookie,
};
use super::{ConfigError, RequestParts};

/// Every console-login route lives under this prefix.
pub const AUTH_PREFIX: &str = "/console/auth/";
/// The login page.
pub const LOGIN_PATH: &str = "/console/auth/login";
/// The OIDC redirect URI path.
pub const CALLBACK_PATH: &str = "/console/auth/oidc/callback";
/// Binds an OIDC login to the browser that started it (login CSRF).
pub const LOGIN_BINDING_COOKIE: &str = "__Host-nano_login";
/// How long an OIDC login may take, start to callback.
pub const PENDING_TTL_SECS: u64 = 600;
/// At most this many OIDC logins in flight; the oldest is dropped.
pub const MAX_PENDING: usize = 1024;
/// Bound on each request to the IdP.
pub const IDP_TIMEOUT: Duration = Duration::from_secs(10);
/// Where a login lands by default.
pub const DEFAULT_RETURN: &str = "/console/";
/// The signed-in user of the browser's console session. Served wherever the
/// login routes are, so the standalone console (which has no `/v2`) can show
/// the user and a "Sign out" button too.
pub const SESSION_PATH: &str = "/console/auth/session";

/// The cookies the gateway owns: never forwarded to a proxied app (#2706).
pub const GATEWAY_COOKIES: [&str; 5] = [
    super::session::SESSION_COOKIE,
    LOGIN_BINDING_COOKIE,
    super::app_origin::APP_COOKIE,
    super::app_origin::LEGACY_APP_COOKIE,
    super::app_origin::BOOT_COOKIE,
];

/// How a request-logging layer (e.g. `DEBUG_REST`) may show a request: the
/// URI to print, and whether bodies may be printed. Auth routes
/// ([`is_auth_path`]) carry credentials in the query (one-time handoff
/// handles, OIDC codes) and in bodies (passwords, handoff tokens, the
/// redemption page), so for them only the path is shown and bodies are not.
pub fn loggable_request(uri: &axum::http::Uri) -> (String, bool) {
    if is_auth_path(uri.path()) {
        let q = if uri.query().is_some() {
            "?<redacted>"
        } else {
            ""
        };
        (format!("{}{q}", uri.path()), false)
    } else {
        (uri.to_string(), true)
    }
}

/// The request's `Cookie` headers merged into one value with the gateway's own
/// cookies ([`GATEWAY_COOKIES`]) removed, for a proxy to forward to an app: the
/// session id is a replayable credential and must not reach an app backend.
/// App-owned cookies pass through unchanged. `None` when nothing is left.
pub fn app_cookie_header(headers: &axum::http::HeaderMap) -> Option<String> {
    cookie_header_without(headers, &GATEWAY_COOKIES)
}

/// `true` when a `Set-Cookie` value from a proxied app would set, overwrite or
/// clear one of the gateway's own cookies ([`GATEWAY_COOKIES`]). A proxy must
/// drop such a header: on the console origin an app response could otherwise
/// log the user out or fix their session. The name is compared
/// case-insensitively (browsers match the `__Host-` prefix that way), and an
/// unreadable value counts as gateway-owned (fail closed).
pub fn sets_gateway_cookie(set_cookie: &[u8]) -> bool {
    let Ok(v) = std::str::from_utf8(set_cookie) else {
        return true;
    };
    let pair = v.split(';').next().unwrap_or("");
    let name = pair.split_once('=').map_or(pair, |(k, _)| k).trim();
    GATEWAY_COOKIES.iter().any(|g| g.eq_ignore_ascii_case(name))
}

/// The request's `Cookie` headers merged into one value without the cookies
/// named in `drop`; `None` when nothing is left.
pub fn cookie_header_without(headers: &axum::http::HeaderMap, drop: &[&str]) -> Option<String> {
    let kept: Vec<&str> = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .map(str::trim)
        .filter(|pair| !pair.is_empty())
        .filter(|pair| {
            let name = pair.split_once('=').map_or(*pair, |(k, _)| k).trim();
            !drop.contains(&name)
        })
        .collect();
    (!kept.is_empty()).then(|| kept.join("; "))
}

/// Drops the app-origin credential cookie ([`super::app_origin::APP_COOKIE`])
/// from `headers`, keeping every other cookie. [`login_redirect`] calls it
/// when it captured no session handle, so session capture and admission on
/// the app cookie are one decision (#3371).
pub fn strip_app_cookie(headers: &mut axum::http::HeaderMap) {
    if super::session::cookie_values(headers, super::app_origin::APP_COOKIE)
        .next()
        .is_none()
    {
        return;
    }
    let kept = cookie_header_without(headers, &[super::app_origin::APP_COOKIE]);
    headers.remove(header::COOKIE);
    if let Some(v) = kept.and_then(|k| axum::http::HeaderValue::from_str(&k).ok()) {
        headers.insert(header::COOKIE, v);
    }
}

/// `true` for a path the gate must let through unauthenticated.
pub fn is_auth_path(path: &str) -> bool {
    path.starts_with(AUTH_PREFIX)
}

#[derive(Debug, Clone)]
struct Endpoints {
    authorization: String,
    token: String,
    /// How a confidential client authenticates at `token`.
    token_auth: TokenAuth,
}

/// How a confidential client presents its secret at the token endpoint
/// (OpenID Connect Core 9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenAuth {
    /// HTTP Basic (`client_secret_basic`), the specified default.
    Basic,
    /// Form body (`client_secret_post`).
    Post,
}

/// The method for the provider's advertised
/// `token_endpoint_auth_methods_supported`: `client_secret_basic` when it is
/// absent (the specified default) or listed, else `client_secret_post` when
/// listed, else `client_secret_basic`.
fn token_auth_for(supported: Option<&[&str]>) -> TokenAuth {
    match supported {
        Some(m) if !m.contains(&"client_secret_basic") && m.contains(&"client_secret_post") => {
            TokenAuth::Post
        }
        _ => TokenAuth::Basic,
    }
}

/// `application/x-www-form-urlencoded` encoding of a client id or secret for
/// `client_secret_basic` (RFC 6749 2.3.1).
fn form_encode(s: &str) -> String {
    query_encode(s).replace('/', "%2F")
}

#[derive(Debug)]
struct OidcLogin {
    provider: Arc<OidcProvider>,
    name: String,
    issuer: String,
    section: ConsoleLoginSection,
    endpoints: Mutex<Option<Endpoints>>,
    /// Single-flights discovery and records the last failure, so concurrent
    /// unauthenticated logins against a slow or down IdP make at most one
    /// outbound request per [`DISCOVERY_BACKOFF`] (#2706).
    discovery: tokio::sync::Mutex<Option<std::time::Instant>>,
}

/// How long a failed discovery is answered from memory before retrying.
const DISCOVERY_BACKOFF: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Debug, Clone)]
struct Pending {
    verifier: String,
    nonce: String,
    binding: [u8; 32],
    redirect_uri: String,
    return_to: String,
    created: u64,
}

/// The console login: the session store plus the configured sign-in methods.
#[derive(Debug)]
pub struct ConsoleLogin {
    sessions: Arc<SessionStore>,
    basic: Option<Arc<BasicProvider>>,
    oidc: Option<OidcLogin>,
    allowed_origins: Vec<String>,
    pending: Mutex<HashMap<String, Pending>>,
    permits: Arc<tokio::sync::Semaphore>,
    /// App UI isolation (#2854), when `app-origin` is configured.
    apps: Option<Arc<super::app_origin::AppSessions>>,
}

impl ConsoleLogin {
    /// The console login for the active `basic` / `oidc` providers, or `None`
    /// when neither can sign a browser in (loopback stays as it is).
    pub fn from_config(
        cfg: &SecurityConfig,
        basic: Option<Arc<BasicProvider>>,
        oidc: Option<Arc<OidcProvider>>,
        allowed_origins: &[String],
    ) -> Result<Option<Arc<Self>>, ConfigError> {
        let login_issuer = cfg
            .oidc
            .iter()
            .find_map(|o| o.console_login.as_ref().map(|l| (o, l)));
        let oidc = match (oidc, login_issuer) {
            (Some(provider), Some((o, l))) => {
                let urls = l
                    .redirect_uri
                    .iter()
                    .chain(l.authorization_endpoint.iter())
                    .chain(l.token_endpoint.iter());
                for u in urls {
                    if !url_is_secure(u) {
                        return Err(ConfigError::Invalid(format!(
                            "security.oidc `{}`: console-login URL `{}` must be https \
                             (http only for loopback)",
                            o.name,
                            redact_url(u)
                        )));
                    }
                }
                Some(OidcLogin {
                    provider,
                    name: o.name.clone(),
                    issuer: o.issuer.clone(),
                    section: l.clone(),
                    endpoints: Mutex::new(None),
                    discovery: tokio::sync::Mutex::new(None),
                })
            }
            (None, Some((o, _))) => {
                tracing::warn!(
                    issuer = %o.name,
                    "security.oidc console-login is configured but the `oidc` provider is not \
                     active; the console has no OIDC login"
                );
                None
            }
            _ => None,
        };
        if basic.is_none() && oidc.is_none() {
            if cfg.console.app_origin.is_some() {
                // Without a console login the origin guard is never
                // installed, so the app host would serve app JavaScript and
                // the authenticated gateway APIs (client certificates, …)
                // side by side: refuse rather than run unisolated.
                return Err(ConfigError::Invalid(
                    "security.console.app-origin requires a console login (basic, or an oidc \
                     issuer with console-login); without one the app-origin boundary cannot \
                     be enforced"
                        .into(),
                ));
            }
            return Ok(None);
        }
        let ttl = cfg
            .console
            .session_ttl_secs
            .map_or(DEFAULT_SESSION_TTL, Duration::from_secs);
        let n = std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get);
        let sessions = Arc::new(SessionStore::new(ttl));
        let apps = match &cfg.console.app_origin {
            Some(raw) => {
                let origin = super::app_origin::AppOrigin::parse(raw)?;
                // An allow-listed app origin may call /v2 cross-origin with the
                // console cookie, which is what the isolation exists to stop.
                // `null` names no caller (sandboxed iframes, file://, opaque
                // redirects): trusting it would admit an app UI too.
                if crate::remote_auth::origin_is_allow_listed(allowed_origins, "null") {
                    return Err(ConfigError::Invalid(
                        "`security.console.app-origin` is set but `null` is a CORS allowed \
                         origin: the console session would trust requests from opaque origins, \
                         including sandboxed app UIs"
                            .to_owned(),
                    ));
                }
                if crate::remote_auth::origin_is_allow_listed(allowed_origins, origin.origin()) {
                    return Err(ConfigError::Invalid(format!(
                        "`security.console.app-origin` `{}` must not also be a CORS allowed \
                         origin: the console session would trust requests from app UIs",
                        origin.origin()
                    )));
                }
                tracing::info!(
                    app_origin = origin.origin(),
                    "app UI isolation on: embedded app UIs are served from a separate origin"
                );
                let canonical = cfg
                    .console
                    .console_origin
                    .as_deref()
                    .map(|c| super::app_origin::validate_console_origin(Some(raw), c))
                    .transpose()?;
                Some(Arc::new(
                    super::app_origin::AppSessions::new(origin, Arc::clone(&sessions))
                        .with_console_origin(canonical),
                ))
            }
            None => {
                tracing::warn!(
                    "app UI isolation is off: embedded app UIs run on the console origin, where \
                     app JavaScript can call /v2 with the signed-in user's session; set \
                     `security.console.app-origin` to serve them from a separate origin \
                     (docs/security/app-ui-isolation.md)"
                );
                None
            }
        };
        Ok(Some(Arc::new(Self {
            sessions,
            basic,
            oidc,
            allowed_origins: allowed_origins.to_vec(),
            pending: Mutex::new(HashMap::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(n.max(1))),
            apps,
        })))
    }

    /// The session table (shared with the [`super::session::SessionProvider`]).
    pub fn sessions(&self) -> Arc<SessionStore> {
        Arc::clone(&self.sessions)
    }

    /// The chain provider admitting this login's sessions.
    pub fn provider(&self) -> super::session::SessionProvider {
        super::session::SessionProvider {
            store: self.sessions(),
            allowed_origins: self.allowed_origins.clone(),
            require_provenance: self.apps.is_some(),
        }
    }

    /// The chain provider admitting app sessions on the app origin (#2854),
    /// when app UI isolation is configured.
    pub fn app_provider(&self) -> Option<super::app_origin::AppSessionProvider> {
        self.apps
            .as_ref()
            .map(|a| super::app_origin::AppSessionProvider {
                sessions: Arc::clone(a),
            })
    }

    /// The app UI isolation state (#2854), when configured.
    pub fn app_sessions(&self) -> Option<Arc<super::app_origin::AppSessions>> {
        self.apps.clone()
    }

    /// The name of the OIDC login issuer, if any.
    pub fn oidc_name(&self) -> Option<&str> {
        self.oidc.as_ref().map(|o| o.name.as_str())
    }

    /// Whether the username/password form is offered.
    pub fn has_basic(&self) -> bool {
        self.basic.is_some()
    }
}

/// The console-login routes.
pub fn router(login: Arc<ConsoleLogin>) -> axum::Router {
    use axum::routing::{get, post};
    let apps = login.apps.clone();
    let router = axum::Router::new()
        .route(LOGIN_PATH, get(login_page).post(login_form))
        .route("/console/auth/oidc/start", get(oidc_start))
        .route(CALLBACK_PATH, get(oidc_callback))
        .route("/console/auth/logout", post(logout))
        .route("/console/auth/config", get(config))
        .route(SESSION_PATH, get(current_session))
        .with_state(login);
    match apps {
        Some(a) => router.merge(super::app_origin::router(a)),
        None => router,
    }
}

/// The router mounted when console login is OFF: only
/// `GET /console/auth/config`, answering an explicit `{"loginEnabled":false}`
/// (#2854). The console treats any other answer — a `404` or an HTML page from
/// a proxy in front of the gateway — as a failed read and retries, so a
/// transient proxy error can never be cached as "no login, no app origin".
pub fn disabled_router() -> axum::Router {
    axum::Router::new().route(
        "/console/auth/config",
        axum::routing::get(|| async {
            (
                [(header::CACHE_CONTROL, "no-store")],
                axum::Json(serde_json::json!({ "loginEnabled": false })),
            )
        }),
    )
}

/// The longest post-login return path [`sanitize_return`] keeps. Callers
/// that build a return path (the signed-out app handoff) budget against it.
pub const MAX_RETURN_LEN: usize = 2048;

/// A safe post-login target: a console SPA page under `/console`. Never the
/// login routes, the JSON API (`/console/api/…`) or app-view proxy
/// (`/console/app-view…`) — a cross-site login link must not become a
/// same-origin request to an endpoint (#2706) — never a dot-segment or
/// percent-encoded alias of those, never another origin (`//host`, `\`),
/// never control characters. Anything else is [`DEFAULT_RETURN`].
pub fn sanitize_return(raw: Option<&str>) -> String {
    let Some(r) = raw else {
        return DEFAULT_RETURN.to_string();
    };
    let path = r.split(['?', '#']).next().unwrap_or("");
    let under_console = path == "/console" || path.starts_with("/console/");
    let lower = path.to_ascii_lowercase();
    let aliased = lower.contains('%') || path.split('/').any(|seg| seg == "." || seg == "..");
    let endpoint = lower == "/console/api"
        || lower.starts_with("/console/api/")
        || lower.starts_with("/console/app-view");
    let ok = under_console
        && !aliased
        && !endpoint
        && !is_auth_path(&lower)
        && !r.contains("//")
        && !r.contains('\\')
        && !r.chars().any(char::is_control)
        && r.len() <= MAX_RETURN_LEN;
    if ok {
        r.to_string()
    } else {
        DEFAULT_RETURN.to_string()
    }
}

/// Percent-encodes `s` for a URL query value (RFC 3986 unreserved kept).
pub fn query_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Escapes `s` for HTML text and attribute values.
fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// The PKCE S256 challenge of `verifier` (RFC 7636 §4.2).
pub fn pkce_challenge(verifier: &str) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

fn binding_digest(v: &str) -> [u8; 32] {
    Sha256::digest(v.as_bytes()).into()
}

/// The redirect URI of a login reached through `Host`. The scheme is the
/// first `X-Forwarded-Proto` value when the socket peer is a trusted proxy
/// (`NANOBPM_TRUSTED_PROXIES`) and it names `http`/`https` (#3325: a
/// TLS-terminating proxy serving `https://localhost:<port>`); otherwise `http`
/// for a loopback host, else `https` (the session cookie is `Secure`). From
/// any other peer the header is ignored.
fn default_redirect_uri(
    headers: &HeaderMap,
    peer: Option<std::net::IpAddr>,
    trusted: &[std::net::IpAddr],
) -> Option<String> {
    let host = headers.get(header::HOST)?.to_str().ok()?;
    let origin = origin_with_scheme(host, forwarded_proto(headers, peer, trusted))?;
    Some(format!("{origin}{CALLBACK_PATH}"))
}

/// The console origin a request reached through `Host` (`host[:port]`):
/// `http` for a loopback host, else `https` (the session cookie is `Secure`).
/// `None` for a malformed authority or one carrying userinfo.
pub(crate) fn origin_of_host(host: &str) -> Option<String> {
    origin_with_scheme(host, None)
}

/// [`origin_of_host`] with an optional scheme override (a trusted proxy's
/// `X-Forwarded-Proto`).
fn origin_with_scheme(host: &str, forced: Option<&'static str>) -> Option<String> {
    let authority: axum::http::uri::Authority = host.trim().parse().ok()?;
    if authority.as_str().contains('@') {
        return None;
    }
    let bare = authority
        .host()
        .trim_start_matches('[')
        .trim_end_matches(']');
    let loopback = bare.eq_ignore_ascii_case("localhost")
        || bare
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    let scheme = forced.unwrap_or(if loopback { "http" } else { "https" });
    Some(format!("{scheme}://{authority}"))
}

/// The scheme a trusted proxy reports in `X-Forwarded-Proto` (first value),
/// `None` when the peer is not trusted or the value is not `http`/`https`.
fn forwarded_proto(
    headers: &HeaderMap,
    peer: Option<std::net::IpAddr>,
    trusted: &[std::net::IpAddr],
) -> Option<&'static str> {
    let peer = peer?.to_canonical();
    if !trusted.contains(&peer) {
        return None;
    }
    let raw = headers.get("x-forwarded-proto")?.to_str().ok()?;
    let first = raw.split(',').next()?.trim();
    if first.eq_ignore_ascii_case("https") {
        Some("https")
    } else if first.eq_ignore_ascii_case("http") {
        Some("http")
    } else {
        None
    }
}

const PAGE_CSP: &str = "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; \
                        frame-ancestors 'none'; base-uri 'none'";

fn html(status: StatusCode, body: String) -> Response {
    let mut resp = (status, body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(PAGE_CSP),
    );
    h.insert("x-frame-options", HeaderValue::from_static("DENY"));
    resp
}

fn page(title: &str, inner: &str) -> String {
    format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
         <title>{title}</title><style>\
         body{{font-family:system-ui,sans-serif;background:#0f1115;color:#e6e6e6;display:flex;\
         min-height:100vh;align-items:center;justify-content:center;margin:0}}\
         main{{background:#181b22;padding:2rem;border-radius:12px;width:min(22rem,90vw)}}\
         h1{{font-size:1.25rem;margin:0 0 1rem}}label{{display:block;margin:.75rem 0 .25rem}}\
         input{{width:100%;box-sizing:border-box;padding:.5rem;border-radius:6px;border:1px solid #333;\
         background:#0f1115;color:inherit}}button,a.btn{{display:block;width:100%;box-sizing:border-box;\
         margin-top:1rem;padding:.6rem;border:0;border-radius:6px;background:#5b6cff;color:#fff;\
         font-size:1rem;text-align:center;text-decoration:none;cursor:pointer}}\
         .err{{color:#ff7b7b}}hr{{border:0;border-top:1px solid #333;margin:1.25rem 0}}\
         </style></head><body><main>{inner}</main></body></html>"
    )
}

/// A page that sends the browser on to `to` as a same-origin navigation (so
/// the session cookie's provenance check sees `same-origin`).
fn continue_page(to: &str) -> Response {
    let to = html_escape(to);
    html(
        StatusCode::OK,
        page(
            "Signed in",
            &format!(
                "<meta http-equiv=\"refresh\" content=\"0;url={to}\">\
                 <h1>Signed in</h1><a class=\"btn\" href=\"{to}\">Continue to the console</a>"
            ),
        ),
    )
}

fn login_page_html(login: &ConsoleLogin, return_to: &str, error: Option<&str>) -> String {
    let rt = html_escape(return_to);
    let mut inner = String::from("<h1>Sign in to Nano BPM</h1>");
    if let Some(e) = error {
        inner.push_str(&format!(
            "<p class=\"err\" role=\"alert\">{}</p>",
            html_escape(e)
        ));
    }
    if login.has_basic() {
        inner.push_str(&format!(
            "<form method=\"post\" action=\"{LOGIN_PATH}\">\
             <input type=\"hidden\" name=\"return\" value=\"{rt}\">\
             <label for=\"username\">Username</label>\
             <input id=\"username\" name=\"username\" autocomplete=\"username\" required autofocus>\
             <label for=\"password\">Password</label>\
             <input id=\"password\" name=\"password\" type=\"password\" \
             autocomplete=\"current-password\" required>\
             <button type=\"submit\">Sign in</button></form>"
        ));
    }
    if let Some(name) = login.oidc_name() {
        if login.has_basic() {
            inner.push_str("<hr>");
        }
        inner.push_str(&format!(
            "<a class=\"btn\" href=\"/console/auth/oidc/start?return={}\">Sign in with {}</a>",
            html_escape(&query_encode(return_to)),
            html_escape(name)
        ));
    }
    page("Sign in · Nano BPM", &inner)
}

#[derive(Debug, Default, Deserialize)]
struct ReturnQuery {
    #[serde(default, rename = "return")]
    return_to: Option<String>,
}

fn live_session(login: &ConsoleLogin, headers: &HeaderMap) -> bool {
    cookie_value(headers, SESSION_COOKIE).is_some_and(|id| login.sessions.lookup(id).is_some())
}

/// The request as the gate sees it: path and the URI authority (an HTTP/2
/// request may carry `:authority` and no `Host`).
fn request_parts<'a>(headers: &'a HeaderMap, uri: &'a Uri) -> RequestParts<'a> {
    RequestParts::new(
        headers,
        None,
        uri.path(),
        uri.authority().map(|a| a.as_str()),
    )
}

/// Provenance for the gate-exempt handlers that act on the session cookie
/// (sign-in, `/console/auth/session`, `/console/auth/logout`): the same rule as
/// [`super::session::SessionProvider`], so app UI isolation applies (#2854).
fn session_provenance_ok(login: &ConsoleLogin, headers: &HeaderMap, uri: &Uri) -> bool {
    let parts = request_parts(headers, uri);
    super::session::session_provenance_permitted(
        &parts,
        &login.allowed_origins,
        login.apps.is_some(),
    )
}

async fn login_page(
    State(login): State<Arc<ConsoleLogin>>,
    headers: HeaderMap,
    Query(q): Query<ReturnQuery>,
) -> Response {
    let return_to = sanitize_return(q.return_to.as_deref());
    if live_session(&login, &headers) {
        return continue_page(&return_to);
    }
    html(StatusCode::OK, login_page_html(&login, &return_to, None))
}

#[derive(Deserialize)]
struct LoginForm {
    username: String,
    password: String,
    #[serde(default, rename = "return")]
    return_to: Option<String>,
}

fn with_cookie(mut resp: Response, cookie: &str) -> Response {
    if let Ok(v) = HeaderValue::from_str(cookie) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    resp
}

fn see_other(to: &str) -> Response {
    let mut resp = StatusCode::SEE_OTHER.into_response();
    if let Ok(v) = HeaderValue::from_str(to) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

fn unavailable_page(login: &ConsoleLogin, return_to: &str) -> Response {
    let mut resp = html(
        StatusCode::SERVICE_UNAVAILABLE,
        login_page_html(
            login,
            return_to,
            Some("Sign-in is busy. Try again shortly."),
        ),
    );
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    resp
}

async fn login_form(
    State(login): State<Arc<ConsoleLogin>>,
    headers: HeaderMap,
    uri: Uri,
    Form(form): Form<LoginForm>,
) -> Response {
    let return_to = sanitize_return(form.return_to.as_deref());
    let Some(basic) = login.basic.clone() else {
        return html(
            StatusCode::NOT_FOUND,
            login_page_html(&login, &return_to, Some("Password sign-in is not enabled.")),
        );
    };
    if !session_provenance_ok(&login, &headers, &uri) {
        return html(
            StatusCode::FORBIDDEN,
            login_page_html(
                &login,
                &return_to,
                Some("Sign in from the console's own page."),
            ),
        );
    }
    let Ok(permit) = Arc::clone(&login.permits).try_acquire_owned() else {
        return unavailable_page(&login, &return_to);
    };
    let (user, password) = (form.username, form.password.into_bytes());
    let verified = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        basic.verify_credentials(&user, &password)
    })
    .await;
    let principal = match verified {
        Ok(Ok(p)) => p,
        Ok(Err(e)) => {
            super::metrics::record_failure(super::session::NAME, e.reason);
            tracing::info!(reason = e.reason.as_str(), "console login rejected (basic)");
            return html(
                StatusCode::UNAUTHORIZED,
                login_page_html(&login, &return_to, Some("Invalid username or password.")),
            );
        }
        Err(_) => return unavailable_page(&login, &return_to),
    };
    start_session(&login, &headers, principal, None, |cookie| {
        with_cookie(see_other(&return_to), cookie)
    })
}

/// Creates the session and answers with `respond(Set-Cookie value)`. With
/// app isolation on, the session the browser held before (its incoming
/// cookie) is revoked: the new cookie replaces it, and left live it would
/// keep authenticating the app sessions minted from it (#2854) as the
/// previous account. Without isolation the previous session is left to
/// expire, so its open streams are not disconnected.
fn start_session(
    login: &ConsoleLogin,
    headers: &HeaderMap,
    principal: super::Principal,
    token_exp: Option<u64>,
    respond: impl FnOnce(&str) -> Response,
) -> Response {
    let who = principal.qualified_id();
    let now = now_secs();
    match login.sessions.create_at(principal, token_exp, now) {
        Some(s) => {
            // Only with app isolation: there, the previous session would keep
            // authenticating the app sessions minted from it. Without it,
            // revoking would only disconnect its open streams.
            if login.apps.is_some()
                && let Some(prev) = cookie_value(headers, SESSION_COOKIE)
                && login.sessions.remove(prev)
            {
                tracing::info!("console session ended (replaced by a new sign-in)");
            }
            tracing::info!(principal = %who, expires_at = s.expires_at, "console session started");
            respond(&session_cookie(&s.id, s.expires_at, now))
        }
        None => html(
            StatusCode::UNAUTHORIZED,
            login_page_html(
                login,
                DEFAULT_RETURN,
                Some("The sign-in has already expired."),
            ),
        ),
    }
}

async fn logout(State(login): State<Arc<ConsoleLogin>>, headers: HeaderMap, uri: Uri) -> Response {
    if !session_provenance_ok(&login, &headers, &uri) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(id) = cookie_value(&headers, SESSION_COOKIE)
        && login.sessions.remove(id)
    {
        tracing::info!("console session ended (logout)");
    }
    let wants_json = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("application/json"));
    let resp = if wants_json {
        StatusCode::NO_CONTENT.into_response()
    } else {
        see_other(LOGIN_PATH)
    };
    with_cookie(resp, &clear_session_cookie())
}

/// The current console session's user, in the shape of Camunda's
/// `/v2/authentication/me` subset the console reads; `401` without a live
/// session.
async fn current_session(
    State(login): State<Arc<ConsoleLogin>>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    // Gate-exempt, so it applies the session provider's provenance rule
    // itself: a cross-site request never learns who is signed in.
    if !session_provenance_ok(&login, &headers, &uri) {
        let mut resp = StatusCode::FORBIDDEN.into_response();
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        return resp;
    }
    let principal =
        cookie_value(&headers, SESSION_COOKIE).and_then(|id| login.sessions().lookup(id));
    let mut resp = match principal {
        Some(p) => {
            let claim = |k: &str| p.claims.get(k).and_then(|v| v.as_str()).map(str::to_owned);
            axum::Json(serde_json::json!({
                "username": p.id,
                "displayName": claim("name"),
                "email": claim("email"),
                "canLogout": true,
                "isAnonymous": false,
            }))
            .into_response()
        }
        None => StatusCode::UNAUTHORIZED.into_response(),
    };
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn config(State(login): State<Arc<ConsoleLogin>>) -> Response {
    let mut resp = axum::Json(serde_json::json!({
        "loginEnabled": true,
        "basic": login.has_basic(),
        "oidc": login.oidc_name(),
        "loginPath": LOGIN_PATH,
        "logoutPath": "/console/auth/logout",
        "appOrigin": login.apps.as_ref().map(|a| a.origin().origin().to_string()),
    }))
    .into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

fn idp_client() -> Result<reqwest::Client, String> {
    nano_tls::reqwest_client_builder()
        .timeout(IDP_TIMEOUT)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| format!("http client: {e}"))
}

impl OidcLogin {
    /// The authorization and token endpoints: configured, else discovered
    /// (and cached once both are known).
    async fn endpoints(&self) -> Result<Endpoints, String> {
        if let Some(e) = self.cached_endpoints() {
            return Ok(e);
        }
        let mut last_failure = self.discovery.lock().await;
        if let Some(e) = self.cached_endpoints() {
            return Ok(e);
        }
        if last_failure.is_some_and(|at| at.elapsed() < DISCOVERY_BACKOFF) {
            return Err("discovery failed recently; backing off".into());
        }
        let r = self.resolve_endpoints().await;
        *last_failure = r.is_err().then(std::time::Instant::now);
        r
    }

    fn cached_endpoints(&self) -> Option<Endpoints> {
        self.endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    async fn resolve_endpoints(&self) -> Result<Endpoints, String> {
        let (auth, token) = (
            self.section.authorization_endpoint.clone(),
            self.section.token_endpoint.clone(),
        );
        let e = match (auth, token) {
            (Some(authorization), Some(token)) => Endpoints {
                authorization,
                token,
                // Explicit endpoints skip discovery, so there is no
                // `token_endpoint_auth_methods_supported` to read. RFC 6749
                // §2.3.1 requires every server to accept HTTP Basic, and it is
                // also discovery's default, so both paths agree.
                token_auth: TokenAuth::Basic,
            },
            (auth, token) => {
                let url = format!(
                    "{}/.well-known/openid-configuration",
                    self.issuer.trim_end_matches('/')
                );
                let doc: serde_json::Value = idp_client()?
                    .get(&url)
                    .send()
                    .await
                    .and_then(|r| r.error_for_status())
                    .map_err(|e| format!("discovery {}: {}", redact_url(&url), e.without_url()))?
                    .json()
                    .await
                    .map_err(|e| format!("discovery {}: {}", redact_url(&url), e.without_url()))?;
                if doc.get("issuer").and_then(|v| v.as_str()) != Some(self.issuer.as_str()) {
                    return Err(format!("discovery {}: issuer mismatch", redact_url(&url)));
                }
                let field = |k: &str| {
                    doc.get(k)
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .ok_or_else(|| format!("discovery {}: no {k}", redact_url(&url)))
                };
                Endpoints {
                    authorization: match auth {
                        Some(a) => a,
                        None => field("authorization_endpoint")?,
                    },
                    token: match token {
                        Some(t) => t,
                        None => field("token_endpoint")?,
                    },
                    token_auth: token_auth_for(
                        doc.get("token_endpoint_auth_methods_supported")
                            .and_then(|v| v.as_array())
                            .map(|a| a.iter().filter_map(|m| m.as_str()).collect::<Vec<_>>())
                            .as_deref(),
                    ),
                }
            }
        };
        for u in [&e.authorization, &e.token] {
            if !url_is_secure(u) {
                return Err(format!("endpoint {} is not https", redact_url(u)));
            }
        }
        *self.endpoints.lock().unwrap_or_else(|e| e.into_inner()) = Some(e.clone());
        Ok(e)
    }

    fn scopes(&self) -> String {
        let mut scopes: Vec<&str> = if self.section.scopes.is_empty() {
            vec!["openid", "profile", "email"]
        } else {
            self.section.scopes.iter().map(String::as_str).collect()
        };
        if !scopes.contains(&"openid") {
            scopes.insert(0, "openid");
        }
        scopes.join(" ")
    }
}

impl ConsoleLogin {
    fn put_pending(&self, state: String, p: Pending) {
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let now = p.created;
        map.retain(|_, v| now.saturating_sub(v.created) < PENDING_TTL_SECS);
        while map.len() >= MAX_PENDING {
            let Some(oldest) = map
                .iter()
                .min_by_key(|(_, v)| v.created)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            map.remove(&oldest);
        }
        map.insert(state, p);
    }

    /// Consumes the pending login `state` (one use only), if still fresh.
    fn take_pending(&self, state: &str, now: u64) -> Option<Pending> {
        let p = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(state)?;
        (now.saturating_sub(p.created) < PENDING_TTL_SECS).then_some(p)
    }
}

fn login_error(login: &ConsoleLogin, status: StatusCode, msg: &str) -> Response {
    html(status, login_page_html(login, DEFAULT_RETURN, Some(msg)))
}

async fn oidc_start(
    State(login): State<Arc<ConsoleLogin>>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    Query(q): Query<ReturnQuery>,
) -> Response {
    let Some(oidc) = login.oidc.as_ref() else {
        return login_error(
            &login,
            StatusCode::NOT_FOUND,
            "OIDC sign-in is not enabled.",
        );
    };
    let return_to = sanitize_return(q.return_to.as_deref());
    let endpoints = match oidc.endpoints().await {
        Ok(e) => e,
        Err(e) => {
            tracing::warn!(issuer = %oidc.name, error = %e, "console login: IdP unavailable");
            return login_error(
                &login,
                StatusCode::BAD_GATEWAY,
                "The identity provider is unavailable. Try again shortly.",
            );
        }
    };
    let redirect_uri = match oidc.section.redirect_uri.clone() {
        Some(u) => Some(u),
        None => default_redirect_uri(
            &headers,
            extensions
                .get::<axum::extract::ConnectInfo<crate::PeerAddr>>()
                .map(|axum::extract::ConnectInfo(p)| p.0.ip()),
            crate::remote_auth::trusted_proxies(),
        ),
    };
    let (Some(redirect_uri), Some(state), Some(verifier), Some(nonce), Some(binding)) = (
        redirect_uri,
        random_token(32),
        random_token(48),
        random_token(32),
        random_token(32),
    ) else {
        return login_error(&login, StatusCode::BAD_REQUEST, "Cannot start the sign-in.");
    };
    let challenge = pkce_challenge(&verifier);
    let mut url = match reqwest::Url::parse(&endpoints.authorization) {
        Ok(u) => u,
        Err(_) => {
            return login_error(
                &login,
                StatusCode::BAD_GATEWAY,
                "Bad authorization endpoint.",
            );
        }
    };
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &oidc.section.client_id)
        .append_pair("redirect_uri", &redirect_uri)
        .append_pair("scope", &oidc.scopes())
        .append_pair("state", &state)
        .append_pair("nonce", &nonce)
        .append_pair("code_challenge", &challenge)
        .append_pair("code_challenge_method", "S256");
    login.put_pending(
        state,
        Pending {
            verifier,
            nonce,
            binding: binding_digest(&binding),
            redirect_uri,
            return_to,
            created: now_secs(),
        },
    );
    let mut resp = StatusCode::FOUND.into_response();
    if let Ok(v) = HeaderValue::from_str(url.as_str()) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    with_cookie(
        resp,
        &format!(
            "{LOGIN_BINDING_COOKIE}={binding}; Path=/; Max-Age={PENDING_TTL_SECS}; HttpOnly; \
             Secure; SameSite=Lax"
        ),
    )
}

#[derive(Debug, Default, Deserialize)]
struct CallbackQuery {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

fn clear_binding_cookie() -> String {
    format!("{LOGIN_BINDING_COOKIE}=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Lax")
}

async fn oidc_callback(
    State(login): State<Arc<ConsoleLogin>>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    let fail =
        |status, msg: &str| with_cookie(login_error(&login, status, msg), &clear_binding_cookie());
    let Some(oidc) = login.oidc.as_ref() else {
        return fail(StatusCode::NOT_FOUND, "OIDC sign-in is not enabled.");
    };
    if let Some(e) = q.error.as_deref() {
        tracing::info!(issuer = %oidc.name, error = %e.chars().take(64).collect::<String>(), "console login: the IdP returned an error");
        return fail(
            StatusCode::UNAUTHORIZED,
            "The identity provider refused the sign-in.",
        );
    }
    let (Some(code), Some(state)) = (q.code, q.state) else {
        return fail(
            StatusCode::BAD_REQUEST,
            "The sign-in response is incomplete.",
        );
    };
    let Some(pending) = login.take_pending(&state, now_secs()) else {
        return fail(
            StatusCode::BAD_REQUEST,
            "The sign-in expired or was already used. Sign in again.",
        );
    };
    let bound = cookie_value(&headers, LOGIN_BINDING_COOKIE)
        .is_some_and(|b| crate::secret_eq(&binding_digest(b), &pending.binding));
    if !bound {
        tracing::info!(issuer = %oidc.name, "console login rejected: not the browser that started it");
        return fail(
            StatusCode::BAD_REQUEST,
            "The sign-in was started in another browser. Sign in again.",
        );
    }
    // Acquire the permit before the outbound exchange and hold it through
    // verification, so unauthenticated callbacks cannot open unbounded
    // connections to a slow IdP (#2706).
    let Ok(permit) = Arc::clone(&login.permits).try_acquire_owned() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Sign-in is busy. Try again shortly.",
        );
    };
    let id_token = match exchange_code(oidc, &code, &pending).await {
        Ok(t) => t,
        Err(e) => {
            tracing::warn!(issuer = %oidc.name, error = %e, "console login: code exchange failed");
            return fail(
                StatusCode::BAD_GATEWAY,
                "The identity provider did not complete the sign-in.",
            );
        }
    };
    let (provider, name, client_id, nonce) = (
        Arc::clone(&oidc.provider),
        oidc.name.clone(),
        oidc.section.client_id.clone(),
        pending.nonce.clone(),
    );
    let verified = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        provider.verify_login_id_token(&name, &id_token, &client_id, &nonce)
    })
    .await;
    let identity = match verified {
        Ok(Ok(i)) => i,
        Ok(Err(e)) => {
            super::metrics::record_failure(super::session::NAME, e.reason);
            tracing::info!(issuer = %oidc.name, reason = e.reason.as_str(), "console login rejected: ID token");
            return fail(
                StatusCode::UNAUTHORIZED,
                "The identity provider's answer could not be verified.",
            );
        }
        Err(_) => {
            return fail(
                StatusCode::SERVICE_UNAVAILABLE,
                "Sign-in is busy. Try again shortly.",
            );
        }
    };
    let return_to = pending.return_to;
    start_session(
        &login,
        &headers,
        identity.principal,
        Some(identity.expires_at),
        |cookie| {
            with_cookie(
                with_cookie(continue_page(&return_to), cookie),
                &clear_binding_cookie(),
            )
        },
    )
}

/// The authorization-code grant with the PKCE verifier: the `id_token`.
async fn exchange_code(oidc: &OidcLogin, code: &str, pending: &Pending) -> Result<String, String> {
    let endpoints = oidc.endpoints().await?;
    let mut form = vec![
        ("grant_type", "authorization_code"),
        ("code", code),
        ("redirect_uri", pending.redirect_uri.as_str()),
        ("client_id", oidc.section.client_id.as_str()),
        ("code_verifier", pending.verifier.as_str()),
    ];
    let secret = oidc.section.client_secret.as_deref();
    if let (Some(secret), TokenAuth::Post) = (secret, endpoints.token_auth) {
        form.push(("client_secret", secret));
    }
    let url = &endpoints.token;
    let mut req = idp_client()?
        .post(url)
        .header(header::ACCEPT, "application/json");
    if let (Some(secret), TokenAuth::Basic) = (secret, endpoints.token_auth) {
        req = req.basic_auth(
            form_encode(&oidc.section.client_id),
            Some(form_encode(secret)),
        );
    }
    let resp = req
        .form(&form)
        .send()
        .await
        .map_err(|e| format!("token {}: {}", redact_url(url), e.without_url()))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("token {}: HTTP {status}", redact_url(url)));
    }
    let doc: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| format!("token {}: {}", redact_url(url), e.without_url()))?;
    doc.get("id_token")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .ok_or_else(|| format!("token {}: no id_token", redact_url(url)))
}

/// A console page (the SPA shell and its routes), not the API, the app-view
/// proxy or the login routes.
fn is_console_page(path: &str) -> bool {
    (path == "/console" || path.starts_with("/console/"))
        && !path.starts_with("/console/api")
        && !path.starts_with("/console/app-view")
        && !is_auth_path(path)
}

/// Layer, outside the security gate, used when console login is configured:
///
/// - a signed-out browser navigating to a console page gets a `303` to the
///   login page (with the page as `return`) instead of a bare `401`;
/// - every other `401` to a browser (`Sec-Fetch-Mode` present) loses its
///   `Basic` challenge, so the browser never shows its own Basic prompt. A
///   native client (no `Sec-Fetch-*`) keeps the challenge.
///
/// It also runs the request inside [`super::session::scope_console_session`]
/// when it carries a live session, so `/v2/authentication/me` can answer
/// `canLogout: true`.
pub async fn login_redirect(
    State(login): State<Arc<ConsoleLogin>>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    // Capture the session once, before the gate authenticates: a long-lived
    // connection reads this handle instead of re-discovering its session
    // after admission (see `SessionHandle`).
    // On the app origin (#2854) the session is the one behind the app cookie.
    let session_key = cookie_value(req.headers(), SESSION_COOKIE)
        .map(super::session::SessionKey::of)
        .or_else(|| {
            login.apps.as_ref().and_then(|a| {
                a.console_session_of(
                    req.headers(),
                    req.uri().path(),
                    req.uri().authority().map(|x| x.as_str()),
                )
            })
        });
    let handle = session_key
        .and_then(|k| super::session::SessionHandle::capture_key(login.sessions.clone(), k));
    let in_session = handle.is_some();
    if !in_session && super::app_origin::app_of_path(req.uri().path()).is_some() {
        // No session was captured, so the gate must not admit on the app
        // cookie either: a grant redeemed between the capture above and the
        // gate's own lookup would otherwise admit a long-lived connection
        // with no revocation handle, which then outlives console logout.
        strip_app_cookie(req.headers_mut());
    }
    if let Some(h) = handle {
        req.extensions_mut().insert(h);
    }
    let fetch_mode = req
        .headers()
        .get("sec-fetch-mode")
        .and_then(|v| v.to_str().ok())
        .map(str::to_ascii_lowercase);
    let accepts_html = req
        .headers()
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/html"));
    let is_get = req.method() == axum::http::Method::GET;
    let path_and_query = req
        .uri()
        .path_and_query()
        .map_or_else(|| req.uri().path().to_string(), |p| p.as_str().to_string());
    let page = is_console_page(req.uri().path());
    let mut resp = super::session::scope_console_session(in_session, next.run(req)).await;
    if resp.status() != StatusCode::UNAUTHORIZED {
        return resp;
    }
    let navigation = match fetch_mode.as_deref() {
        Some(m) => m == "navigate",
        None => accepts_html,
    };
    if is_get && page && navigation {
        let to = format!(
            "{LOGIN_PATH}?return={}",
            query_encode(&sanitize_return(Some(&path_and_query)))
        );
        return see_other(&to);
    }
    if fetch_mode.is_some() {
        let kept: Vec<HeaderValue> = resp
            .headers()
            .get_all(header::WWW_AUTHENTICATE)
            .iter()
            .filter(|v| {
                !v.to_str()
                    .is_ok_and(|s| s.trim_start().to_ascii_lowercase().starts_with("basic"))
            })
            .cloned()
            .collect();
        let h = resp.headers_mut();
        h.remove(header::WWW_AUTHENTICATE);
        for v in kept {
            h.append(header::WWW_AUTHENTICATE, v);
        }
    }
    resp
}

/// Applies [`login_redirect`] over `router`.
///
/// `serves_app_view`: whether `router` mounts the app-view proxy (the
/// gateway does, the standalone console does not); without it the app origin
/// serves nothing (#2854).
pub fn apply_login_redirect<S>(
    router: axum::Router<S>,
    login: Arc<ConsoleLogin>,
    serves_app_view: bool,
) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let outer = Arc::clone(&login);
    apply_app_origin_guard(
        apply_login_redirect_only(router, login),
        &outer,
        serves_app_view,
    )
}

/// The signed-out-browser redirect alone. A caller that adds outer layers
/// (CORS) between it and the app-origin guard uses this plus
/// [`apply_app_origin_guard`], applied outside those layers.
pub fn apply_login_redirect_only<S>(
    router: axum::Router<S>,
    login: Arc<ConsoleLogin>,
) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn_with_state(login, login_redirect))
}

/// The app-origin guard (#2854): the app origin serves only the app-view
/// proxy. Must be the outermost layer, outside CORS too, so not even a CORS
/// preflight to a non-app route succeeds on the app origin.
pub fn apply_app_origin_guard<S>(
    router: axum::Router<S>,
    login: &ConsoleLogin,
    serves_app_view: bool,
) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    match login.apps.clone() {
        Some(apps) => router.layer(axum::middleware::from_fn_with_state(
            super::app_origin::OriginGuard {
                apps,
                serves_app_view,
            },
            super::app_origin::origin_guard,
        )),
        None => router,
    }
}

#[cfg(test)]
mod tests;
