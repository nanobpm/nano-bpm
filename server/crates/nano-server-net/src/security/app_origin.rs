//! App UI isolation (#2854): serve embedded app UIs from a separate origin.
//!
//! Embedded app UIs run in an iframe through the app-view proxy
//! (`/console/app-view/{name}/…`). On the console origin, app JavaScript can
//! call `/v2` with the signed-in user's HttpOnly session cookie. When the
//! operator sets `[security.console] app-origin` (for example
//! `https://apps.example.com`), the gateway instead:
//!
//! - serves the app-view proxy **only** on the app origin. The console session
//!   cookie (`__Host-nano_session`) is host-only, so the browser never sends
//!   it there, and the app origin serves nothing but the app-view proxy and
//!   the handoff below (no `/v2`, no console API, no login pages, so a session
//!   can never be created on it);
//! - hands the user over with a short-lived, single-use token minted on the
//!   console origin ([`HANDOFF_PREFIX`]`{name}`) and redeemed on the app
//!   origin (`…/{name}/redeem`), which sets [`APP_COOKIE`]: an HttpOnly cookie
//!   path-scoped to `/console/app-view/{name}/`, valid only for that app's
//!   proxy path on the app origin, and only while the console session it was
//!   minted from is live (logout revokes it). [`AppSessionProvider`] abstains
//!   everywhere else, so `/v2` rejects it;
//! - redirects a console-origin browser request to `/console/app-view/…` into
//!   the handoff, so the SPA iframe and existing links keep working, while
//!   non-browser API clients of an app keep using the console origin.
//!
//! Unset, behaviour is unchanged (same origin), and the gateway logs a startup
//! warning that isolation is off.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::session::{SESSION_COOKIE, SessionStore, cookie_value, now_secs, random_token};
use super::{AuthError, AuthFailureReason, AuthProvider, ConfigError, Principal, RequestParts};

/// The chain provider name of an app session.
pub const NAME: &str = "app-session";
/// The app-scoped session cookie, set on the app origin only. Not `__Host-`:
/// that prefix requires `Path=/`, and this cookie is path-scoped to one app.
pub const APP_COOKIE: &str = "nano_app";
/// Handoff routes: `GET {HANDOFF_PREFIX}{name}` (console origin) and
/// `GET {HANDOFF_PREFIX}{name}/redeem` (app origin). Under the auth prefix, so
/// the gate lets them through; each checks its own credential.
pub const HANDOFF_PREFIX: &str = "/console/auth/app-handoff/";
/// The app-view proxy prefix.
pub const APP_VIEW_PREFIX: &str = "/console/app-view/";
/// How long a handoff token may wait to be redeemed.
pub const HANDOFF_TTL_SECS: u64 = 60;
/// At most this many handoffs in flight per console session (across all app
/// names): a session minting more drops its own oldest, so it can never take
/// another user's share of the store.
pub const MAX_HANDOFFS_PER_SESSION: usize = 8;
/// At most this many handoffs in flight. Every console session's budget fits,
/// so the store cannot fill while console sessions are bounded.
pub const MAX_HANDOFFS: usize = super::session::MAX_SESSIONS * MAX_HANDOFFS_PER_SESSION;
/// At most this many live app credentials per console session and app: a
/// refresh or reopen mints a new one, and the oldest beyond this is dropped,
/// so repeated handoffs cannot fill [`MAX_APP_SESSIONS`] (several tabs of one
/// app stay valid up to this bound).
pub const MAX_APP_SESSIONS_PER_APP: usize = 8;
/// At most this many live app credentials per console session across all app
/// names (including names that do not exist): beyond it the session's own
/// oldest is dropped, so one session cannot fill [`MAX_APP_SESSIONS`].
pub const MAX_APP_SESSIONS_PER_SESSION: usize = 32;
/// At most this many app sessions: every console session's budget fits.
pub const MAX_APP_SESSIONS: usize = super::session::MAX_SESSIONS * MAX_APP_SESSIONS_PER_SESSION;

/// The configured app origin: `scheme://host[:port]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppOrigin {
    /// `scheme://authority`, no trailing slash.
    origin: String,
    /// The lowercased authority (`host[:port]`) a request's `Host` matches.
    authority: String,
    /// The same authority with the scheme's default port spelled out
    /// (`host:443` for https, `host:80` for http): the only alias accepted.
    explicit_default: Option<String>,
}

impl AppOrigin {
    /// Parses `[security.console] app-origin`: an `https` origin (`http`
    /// only for loopback), with no path, query, fragment or credentials.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        let invalid = |why: &str| {
            // Never echo the value: a rejected one may carry credentials.
            ConfigError::Invalid(format!("`security.console.app-origin`: {why}"))
        };
        let u = reqwest::Url::parse(raw.trim()).map_err(|_| invalid("not a URL"))?;
        if !super::oidc::url_is_secure(u.as_str()) {
            return Err(invalid("must be https (http only for loopback)"));
        }
        if !u.username().is_empty() || u.password().is_some() {
            return Err(invalid("must not carry credentials"));
        }
        if u.path() != "/" || u.query().is_some() || u.fragment().is_some() {
            return Err(invalid(
                "must be an origin only (no path, query or fragment)",
            ));
        }
        let host = u.host_str().ok_or_else(|| invalid("has no host"))?;
        // `Url::port` is `None` for the scheme's default port.
        let (authority, explicit_default) = match (u.port(), u.port_or_known_default()) {
            (Some(p), _) => (format!("{host}:{p}"), None),
            (None, Some(d)) => (host.to_string(), Some(format!("{host}:{d}"))),
            (None, None) => (host.to_string(), None),
        };
        let authority = authority.to_ascii_lowercase();
        Ok(Self {
            origin: format!("{}://{authority}", u.scheme()),
            authority,
            explicit_default: explicit_default.map(|a| a.to_ascii_lowercase()),
        })
    }

    /// `scheme://host[:port]`.
    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// Whether a request with this `Host` header / URI authority targets the
    /// app origin.
    pub fn matches(&self, headers: &HeaderMap, uri_authority: Option<&str>) -> bool {
        let host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .or(uri_authority);
        host.is_some_and(|h| {
            let h = h.trim().to_ascii_lowercase();
            h == self.authority || self.explicit_default.as_deref() == Some(h.as_str())
        })
    }

    /// Whether `authority` (a request's `Host`) names the app origin's host on
    /// any port. Browsers share cookies across ports, so a console on the same
    /// host as the app origin is not isolated from it.
    pub fn same_host(&self, authority: &str) -> bool {
        host_part(&authority.trim().to_ascii_lowercase()) == host_part(&self.authority)
    }
}

/// The host of `host[:port]` (IPv6 literals keep their brackets).
fn host_part(authority: &str) -> &str {
    match authority.rfind(':') {
        Some(i) if !authority[i..].contains(']') => &authority[..i],
        _ => authority,
    }
}

/// An app name the isolation path accepts: it is placed verbatim in a cookie
/// `Path` and in URLs, so only `[A-Za-z0-9._-]`, never `.`/`..`.
pub fn valid_app_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// The app an `/console/app-view/{name}/…` path addresses (`None` for the
/// bare `/console/app-view/{name}` and every other path).
pub fn app_of_path(path: &str) -> Option<&str> {
    let rest = path.strip_prefix(APP_VIEW_PREFIX)?;
    let (name, _) = rest.split_once('/')?;
    Some(name)
}

/// The `Set-Cookie` value for app session `id`, scoped to app `name`.
pub fn app_cookie(id: &str, name: &str) -> String {
    format!("{APP_COOKIE}={id}; Path={APP_VIEW_PREFIX}{name}/; HttpOnly; Secure; SameSite=Lax")
}

fn digest(id: &str) -> [u8; 32] {
    Sha256::digest(id.as_bytes()).into()
}

#[derive(Debug)]
struct Handoff {
    session_id: String,
    app: String,
    expires_at: u64,
}

#[derive(Debug)]
struct AppSession {
    /// The console session it was minted from: it lives only as long.
    session_id: String,
    app: String,
    /// Mint order, to drop the oldest of one session's credentials for an app.
    seq: u64,
}

/// Handoff tokens and app sessions, keyed by digest (like [`SessionStore`]).
#[derive(Debug)]
pub struct AppSessions {
    origin: AppOrigin,
    console: Arc<SessionStore>,
    handoffs: Mutex<HashMap<[u8; 32], Handoff>>,
    sessions: Mutex<HashMap<[u8; 32], AppSession>>,
    seq: std::sync::atomic::AtomicU64,
}

impl AppSessions {
    /// An empty table for `origin`, bound to the console `sessions`.
    pub fn new(origin: AppOrigin, console: Arc<SessionStore>) -> Self {
        Self {
            origin,
            console,
            handoffs: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            seq: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// The configured app origin.
    pub fn origin(&self) -> &AppOrigin {
        &self.origin
    }

    /// Mints a single-use handoff token for console session `session_id` and
    /// app `app`, or `None` when the session is not live or too many are in
    /// flight.
    pub fn mint_at(&self, session_id: &str, app: &str, now: u64) -> Option<String> {
        self.console.lookup_at(session_id, now)?;
        let token = random_token(32)?;
        let mut h = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
        h.retain(|_, v| v.expires_at > now);
        evict_oldest_beyond(&mut h, MAX_HANDOFFS_PER_SESSION - 1, |v| {
            (v.session_id == session_id).then_some(v.expires_at)
        });
        if h.len() >= MAX_HANDOFFS {
            return None;
        }
        h.insert(
            digest(&token),
            Handoff {
                session_id: session_id.to_string(),
                app: app.to_string(),
                expires_at: now.saturating_add(HANDOFF_TTL_SECS),
            },
        );
        Some(token)
    }

    /// Redeems `token` for app `app`: consumes it (even on mismatch) and
    /// returns a new app session id, or `None` when the token is unknown,
    /// expired, for another app, or its console session has ended.
    pub fn redeem_at(&self, token: &str, app: &str, now: u64) -> Option<String> {
        let handoff = self
            .handoffs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&digest(token))?;
        if handoff.expires_at <= now || handoff.app != app {
            return None;
        }
        self.console.lookup_at(&handoff.session_id, now)?;
        let id = random_token(32)?;
        let mut s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let sid = handoff.session_id.as_str();
        evict_oldest_beyond(&mut s, MAX_APP_SESSIONS_PER_APP - 1, |v| {
            (v.session_id == sid && v.app == app).then_some(v.seq)
        });
        evict_oldest_beyond(&mut s, MAX_APP_SESSIONS_PER_SESSION - 1, |v| {
            (v.session_id == sid).then_some(v.seq)
        });
        if s.len() >= MAX_APP_SESSIONS {
            let console = &self.console;
            s.retain(|_, v| console.lookup_at(&v.session_id, now).is_some());
            if s.len() >= MAX_APP_SESSIONS {
                return None;
            }
        }
        s.insert(
            digest(&id),
            AppSession {
                session_id: handoff.session_id,
                app: app.to_string(),
                seq: self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            },
        );
        Some(id)
    }

    /// The principal and console session id of app session `id` for app
    /// `app`, or `None` when unknown, for another app, or its console session
    /// has ended (the entry is then dropped).
    pub fn lookup_at(&self, id: &str, app: &str, now: u64) -> Option<(Principal, String)> {
        let key = digest(id);
        let mut s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let entry = s.get(&key)?;
        if entry.app != app {
            return None;
        }
        match self.console.lookup_at(&entry.session_id, now) {
            Some(p) => Some((p, entry.session_id.clone())),
            None => {
                s.remove(&key);
                None
            }
        }
    }

    /// [`Self::lookup_at`] now.
    pub fn lookup(&self, id: &str, app: &str) -> Option<(Principal, String)> {
        self.lookup_at(id, app, now_secs())
    }

    /// The console session behind the request's app cookie, when the request
    /// targets its app's proxy path on the app origin.
    pub fn console_session_of(
        &self,
        headers: &HeaderMap,
        path: &str,
        uri_authority: Option<&str>,
    ) -> Option<String> {
        if !self.origin.matches(headers, uri_authority) {
            return None;
        }
        let app = app_of_path(path)?;
        let id = cookie_value(headers, APP_COOKIE)?;
        self.lookup(id, app).map(|(_, sid)| sid)
    }
}

/// Drops the oldest entries `rank` selects (`Some(age)`; smaller is older)
/// until at most `keep` remain.
fn evict_oldest_beyond<V>(
    map: &mut HashMap<[u8; 32], V>,
    keep: usize,
    rank: impl Fn(&V) -> Option<u64>,
) {
    let mut mine: Vec<(u64, [u8; 32])> = map
        .iter()
        .filter_map(|(k, v)| rank(v).map(|r| (r, *k)))
        .collect();
    if mine.len() <= keep {
        return;
    }
    mine.sort_unstable();
    let excess = mine.len() - keep;
    for (_, k) in mine.into_iter().take(excess) {
        map.remove(&k);
    }
}

/// Admits a request carrying a live app session cookie — only on the app
/// origin and only under that app's own proxy path; it abstains everywhere
/// else (so `/v2` and other apps never accept it).
#[derive(Debug)]
pub struct AppSessionProvider {
    pub sessions: Arc<AppSessions>,
}

impl AuthProvider for AppSessionProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        if !self.sessions.origin.matches(req.headers, req.uri_authority) {
            return None;
        }
        let app = app_of_path(req.path)?;
        let id = cookie_value(req.headers, APP_COOKIE)?;
        let (principal, _) = self.sessions.lookup(id, app)?;
        // The same canonical origin routing matched: `Origin` must be the
        // configured app origin exactly (a `Host` spelled `:443` by a proxy
        // still matches), else the usual same-origin provenance rules apply.
        if !super::basic::browser_origin_permitted(
            req,
            std::slice::from_ref(&self.sessions.origin.origin),
        ) {
            return Some(Err(AuthError::new(
                NAME,
                AuthFailureReason::InvalidCredential,
            )));
        }
        Some(Ok(principal))
    }

    /// Never claims in the cost preflight, like the console session.
    fn claims(&self, _req: &RequestParts<'_>) -> bool {
        false
    }
}

#[derive(Debug, Default, Deserialize)]
struct HandoffQuery {
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    next: Option<String>,
}

/// A safe landing path within app `name`'s proxy namespace (`next` is the
/// path and query below `/console/app-view/{name}/`), else the app root.
pub fn sanitize_next(name: &str, next: Option<&str>) -> String {
    let base = format!("{APP_VIEW_PREFIX}{name}/");
    let Some(n) = next else {
        return base;
    };
    // Separator checks apply to the path only: a query or fragment may carry a
    // URL (`?source=https://…`) without leaving the app.
    let path = n.split(['?', '#']).next().unwrap_or("");
    let lower = path.to_ascii_lowercase();
    let aliased = lower.contains("%2e")
        || lower.contains("%2f")
        || lower.contains("%5c")
        || path.split('/').any(|seg| seg == "." || seg == "..");
    let ok = path.starts_with(&base)
        && !aliased
        && !path.contains("//")
        && !path.contains('\\')
        && !n.chars().any(char::is_control)
        && n.len() <= 2048;
    if ok { n.to_string() } else { base }
}

fn no_store(mut resp: Response) -> Response {
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

fn see_other(to: &str) -> Response {
    let mut resp = StatusCode::SEE_OTHER.into_response();
    if let Ok(v) = HeaderValue::from_str(to) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    no_store(resp)
}

fn refused(status: StatusCode, msg: &'static str) -> Response {
    no_store((status, msg).into_response())
}

/// `GET {HANDOFF_PREFIX}{name}` on the console origin: mints a token for the
/// signed-in user and sends the browser to the app origin to redeem it.
async fn handoff_start(
    State(apps): State<Arc<AppSessions>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    Query(q): Query<HandoffQuery>,
) -> Response {
    if apps
        .origin
        .matches(&headers, uri.authority().map(|a| a.as_str()))
    {
        return refused(StatusCode::NOT_FOUND, "not found");
    }
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or(uri.authority().map(|a| a.as_str()));
    if host.is_some_and(|h| apps.origin.same_host(h)) {
        // Same host, other port: cookies are shared, so nothing is isolated.
        return refused(
            StatusCode::MISDIRECTED_REQUEST,
            "app-origin must be a different host from the console",
        );
    }
    if !valid_app_name(&name) {
        return refused(StatusCode::BAD_REQUEST, "invalid app name");
    }
    let next = sanitize_next(&name, q.next.as_deref());
    let Some(sid) = cookie_value(&headers, SESSION_COOKIE) else {
        return see_other(&format!(
            "{}?return={}",
            super::console_login::LOGIN_PATH,
            super::console_login::query_encode(super::console_login::DEFAULT_RETURN)
        ));
    };
    let Some(token) = apps.mint_at(sid, &name, now_secs()) else {
        return see_other(&format!(
            "{}?return={}",
            super::console_login::LOGIN_PATH,
            super::console_login::query_encode(super::console_login::DEFAULT_RETURN)
        ));
    };
    see_other(&format!(
        "{}{HANDOFF_PREFIX}{name}/redeem?token={}&next={}",
        apps.origin.origin,
        super::console_login::query_encode(&token),
        super::console_login::query_encode(&next)
    ))
}

/// `GET {HANDOFF_PREFIX}{name}/redeem` on the app origin: redeems the token,
/// sets the app-scoped cookie and lands on the app.
async fn handoff_redeem(
    State(apps): State<Arc<AppSessions>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    Query(q): Query<HandoffQuery>,
) -> Response {
    if !apps
        .origin
        .matches(&headers, uri.authority().map(|a| a.as_str()))
    {
        return refused(StatusCode::NOT_FOUND, "not found");
    }
    if !valid_app_name(&name) {
        return refused(StatusCode::BAD_REQUEST, "invalid app name");
    }
    let Some(token) = q.token.as_deref() else {
        return refused(StatusCode::UNAUTHORIZED, "missing handoff token");
    };
    let Some(id) = apps.redeem_at(token, &name, now_secs()) else {
        return refused(StatusCode::UNAUTHORIZED, "invalid or expired handoff token");
    };
    let mut resp = landing_page(&sanitize_next(&name, q.next.as_deref()));
    if let Ok(v) = HeaderValue::from_str(&app_cookie(&id, &name)) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    resp
}

/// A frameable app-origin page that navigates to `to` (an app-origin path).
/// Not a redirect: the redirect chain began on the console origin, so its
/// final request would be `Sec-Fetch-Site: same-site` and refused by
/// [`AppSessionProvider`]; a navigation started by this page is same-origin.
fn landing_page(to: &str) -> Response {
    let esc = html_escape(to);
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\">\
         <meta http-equiv=\"refresh\" content=\"0;url={esc}\">\
         <a href=\"{esc}\">Continue</a>"
    );
    let mut resp = (StatusCode::OK, body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'none'; base-uri 'none'; form-action 'none'"),
    );
    no_store(resp)
}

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

/// Whether `path` is one of the handoff routes (`{HANDOFF_PREFIX}{name}` or
/// `…/{name}/redeem`): any other path under the prefix is not served.
pub fn is_handoff_route(path: &str) -> bool {
    let Some(rest) = path.strip_prefix(HANDOFF_PREFIX) else {
        return false;
    };
    let name = rest.strip_suffix("/redeem").unwrap_or(rest);
    !name.is_empty() && !name.contains('/')
}

/// Whether the app origin serves `path`: a handoff route, or an app-view
/// proxy route for a valid app name (`/console/app-view/{name}` or below).
/// Anything else, including the bare `/console/app-view/` that only the
/// console's SPA catch-all would answer, is not served there.
pub fn is_app_origin_route(path: &str) -> bool {
    if is_handoff_route(path) {
        return true;
    }
    let Some(rest) = path.strip_prefix(APP_VIEW_PREFIX) else {
        return false;
    };
    let name = rest.split('/').next().unwrap_or("");
    valid_app_name(name)
}

/// [`origin_guard`]'s state.
#[derive(Debug, Clone)]
pub struct OriginGuard {
    pub apps: Arc<AppSessions>,
    /// Whether this server mounts the app-view proxy. The standalone console
    /// does not: there the app origin serves nothing (its SPA catch-all
    /// would otherwise answer app-view paths with the console shell).
    pub serves_app_view: bool,
}

/// The handoff routes.
pub fn router(apps: Arc<AppSessions>) -> axum::Router {
    use axum::routing::get;
    axum::Router::new()
        .route(&format!("{HANDOFF_PREFIX}{{name}}"), get(handoff_start))
        .route(
            &format!("{HANDOFF_PREFIX}{{name}}/redeem"),
            get(handoff_redeem),
        )
        .with_state(apps)
}

/// Layer (outermost) splitting the two origins:
///
/// - on the app origin only the app-view proxy and the handoff are served
///   (everything else is `404`), and the gateway's own cookies are dropped
///   from the request, so no console credential is honoured there;
/// - on the console origin the app-view proxy is not served to browsers: a
///   `GET` is redirected into the handoff, anything else is `421`. Non-browser
///   clients (no `Sec-Fetch-*` header and no console session cookie) pass.
pub async fn origin_guard(
    State(guard): State<OriginGuard>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let apps = &guard.apps;
    let authority = req.uri().authority().map(|a| a.as_str().to_string());
    let path = req.uri().path().to_string();
    // No SPA fallback for an unknown handoff URL on either origin, and no
    // handoff at all where the app-view proxy is not served.
    if path.starts_with(HANDOFF_PREFIX) && !(guard.serves_app_view && is_handoff_route(&path)) {
        return refused(StatusCode::NOT_FOUND, "not found");
    }
    if apps.origin.matches(req.headers(), authority.as_deref()) {
        if !(guard.serves_app_view && is_app_origin_route(&path)) {
            return refused(StatusCode::NOT_FOUND, "not found");
        }
        // Canonical `Host` (the configured authority), so authentication's
        // same-origin check sees exactly what routing matched.
        if let Ok(v) = HeaderValue::from_str(&apps.origin.authority) {
            req.headers_mut().insert(header::HOST, v);
        }
        let headers = req.headers_mut();
        let kept = super::console_login::cookie_header_without(
            headers,
            &[SESSION_COOKIE, super::console_login::LOGIN_BINDING_COOKIE],
        );
        headers.remove(header::COOKIE);
        if let Some(v) = kept.and_then(|k| HeaderValue::from_str(&k).ok()) {
            headers.insert(header::COOKIE, v);
        }
        return next.run(req).await;
    }
    // Only browsers are moved: app JavaScript runs in a browser, and only a
    // browser holds the console session. A non-browser API client (no
    // `Sec-Fetch-*`, no session cookie, e.g. a CLI with a bearer token) keeps
    // calling the app's API through the console origin unchanged.
    let browser = req.headers().contains_key("sec-fetch-mode")
        || req.headers().contains_key("sec-fetch-site")
        || cookie_value(req.headers(), SESSION_COOKIE).is_some();
    if let Some(rest) = path.strip_prefix(APP_VIEW_PREFIX)
        && browser
        && guard.serves_app_view
    {
        if req.method() != axum::http::Method::GET {
            return refused(
                StatusCode::MISDIRECTED_REQUEST,
                "app UIs are served from the app origin",
            );
        }
        let name = rest.split('/').next().unwrap_or("");
        let target = req
            .uri()
            .path_and_query()
            .map_or_else(|| path.clone(), |p| p.as_str().to_string());
        return see_other(&format!(
            "{HANDOFF_PREFIX}{name}?next={}",
            super::console_login::query_encode(&target)
        ));
    }
    next.run(req).await
}

#[cfg(test)]
mod tests;
