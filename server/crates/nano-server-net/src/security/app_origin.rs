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
/// At most this many handoffs in flight.
pub const MAX_HANDOFFS: usize = 1024;
/// At most this many app sessions.
pub const MAX_APP_SESSIONS: usize = super::session::MAX_SESSIONS;

/// The configured app origin: `scheme://host[:port]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppOrigin {
    /// `scheme://authority`, no trailing slash.
    origin: String,
    /// The lowercased authority (`host[:port]`) a request's `Host` matches.
    authority: String,
}

impl AppOrigin {
    /// Parses `[security.console] app-origin`: an `https` origin (`http`
    /// only for loopback), with no path, query, fragment or credentials.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        let invalid = |why: &str| {
            ConfigError::Invalid(format!("`security.console.app-origin` `{raw}`: {why}"))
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
        let authority = match u.port() {
            Some(p) => format!("{host}:{p}"),
            None => host.to_string(),
        }
        .to_ascii_lowercase();
        Ok(Self {
            origin: format!("{}://{authority}", u.scheme()),
            authority,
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
            h == self.authority || strip_default_port(&h) == self.authority
        })
    }
}

fn strip_default_port(h: &str) -> &str {
    h.strip_suffix(":443")
        .or_else(|| h.strip_suffix(":80"))
        .unwrap_or(h)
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
}

/// Handoff tokens and app sessions, keyed by digest (like [`SessionStore`]).
#[derive(Debug)]
pub struct AppSessions {
    origin: AppOrigin,
    console: Arc<SessionStore>,
    handoffs: Mutex<HashMap<[u8; 32], Handoff>>,
    sessions: Mutex<HashMap<[u8; 32], AppSession>>,
}

impl AppSessions {
    /// An empty table for `origin`, bound to the console `sessions`.
    pub fn new(origin: AppOrigin, console: Arc<SessionStore>) -> Self {
        Self {
            origin,
            console,
            handoffs: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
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
        if !super::basic::browser_origin_permitted(req, &[]) {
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
    let path = n.split(['?', '#']).next().unwrap_or("");
    let lower = path.to_ascii_lowercase();
    let aliased = lower.contains("%2e")
        || lower.contains("%2f")
        || lower.contains("%5c")
        || path.split('/').any(|seg| seg == "." || seg == "..");
    let ok = path.starts_with(&base)
        && !aliased
        && !n.contains("//")
        && !n.contains('\\')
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
    let mut resp = see_other(&sanitize_next(&name, q.next.as_deref()));
    if let Ok(v) = HeaderValue::from_str(&app_cookie(&id, &name)) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    resp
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
    State(apps): State<Arc<AppSessions>>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let authority = req.uri().authority().map(|a| a.as_str().to_string());
    let path = req.uri().path().to_string();
    if apps.origin.matches(req.headers(), authority.as_deref()) {
        let allowed = path.starts_with(APP_VIEW_PREFIX) || path.starts_with(HANDOFF_PREFIX);
        if !allowed {
            return refused(StatusCode::NOT_FOUND, "not found");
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
        if !headers.contains_key(header::HOST)
            && let Some(v) = authority.and_then(|a| HeaderValue::from_str(&a).ok())
        {
            headers.insert(header::HOST, v);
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
