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

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::session::{
    SESSION_COOKIE, SessionKey, SessionStore, cookie_value, cookie_values, now_secs, random_token,
};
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

/// The request's one distinct [`APP_COOKIE`] value, or `None` when it has
/// none or several distinct ones (ambiguous: see
/// [`AppSessions::lookup_request`]).
pub fn single_app_cookie(headers: &HeaderMap) -> Option<&str> {
    let mut values = cookie_values(headers, APP_COOKIE);
    let first = values.next()?;
    values.all(|v| v == first).then_some(first)
}

fn digest(id: &str) -> [u8; 32] {
    Sha256::digest(id.as_bytes()).into()
}

#[derive(Debug)]
struct Handoff {
    /// The console session it was minted from (its key, never its cookie).
    session: SessionKey,
    app: String,
    expires_at: u64,
}

/// Pending handoffs, indexed so minting and redeeming touch only the minting
/// session's entries and the expired front of the queue, never the whole
/// table.
#[derive(Debug, Default)]
struct Handoffs {
    by_token: HashMap<[u8; 32], Handoff>,
    /// Each session's pending tokens, oldest first (at most
    /// [`MAX_HANDOFFS_PER_SESSION`]).
    by_session: HashMap<SessionKey, VecDeque<[u8; 32]>>,
    /// Every minted token in expiry order (the TTL is constant). Entries
    /// already redeemed or evicted are skipped when they reach the front.
    expiry: VecDeque<(u64, [u8; 32])>,
}

impl Handoffs {
    fn remove(&mut self, token: &[u8; 32]) -> Option<Handoff> {
        let h = self.by_token.remove(token)?;
        if let Some(q) = self.by_session.get_mut(&h.session) {
            q.retain(|t| t != token);
            if q.is_empty() {
                self.by_session.remove(&h.session);
            }
        }
        Some(h)
    }

    /// Drops expired tokens: amortised O(1) per minted token.
    fn sweep(&mut self, now: u64) {
        while let Some(&(at, t)) = self.expiry.front() {
            if at > now {
                break;
            }
            self.expiry.pop_front();
            self.remove(&t);
        }
        // Redeemed tokens linger in `expiry` until they would have expired;
        // compact when they dominate so the queue stays bounded.
        if self.expiry.len() > 2 * MAX_HANDOFFS.max(self.by_token.len()) {
            let live = &self.by_token;
            self.expiry.retain(|(_, t)| live.contains_key(t));
        }
    }
}

#[derive(Debug)]
struct AppSession {
    /// The console session it was minted from (its key, never its cookie):
    /// it lives only as long.
    session: SessionKey,
    app: String,
}

/// App sessions, indexed by console session so the per-session and per-app
/// budgets are enforced over that session's own (bounded) entries.
#[derive(Debug, Default)]
struct Apps {
    by_id: HashMap<[u8; 32], AppSession>,
    /// Each console session's app credentials, oldest first (at most
    /// [`MAX_APP_SESSIONS_PER_SESSION`]).
    by_session: HashMap<SessionKey, VecDeque<([u8; 32], String)>>,
}

impl Apps {
    fn remove(&mut self, id: &[u8; 32]) {
        let Some(e) = self.by_id.remove(id) else {
            return;
        };
        if let Some(q) = self.by_session.get_mut(&e.session) {
            q.retain(|(i, _)| i != id);
            if q.is_empty() {
                self.by_session.remove(&e.session);
            }
        }
    }

    /// Drops every credential of console session `key`.
    fn remove_session(&mut self, key: &SessionKey) {
        for (id, _) in self.by_session.remove(key).unwrap_or_default() {
            self.by_id.remove(&id);
        }
    }

    /// Makes room for one more credential of `key` for `app`: drops the
    /// session's oldest for `app` beyond the per-app budget, then its oldest
    /// overall beyond the per-session budget.
    fn make_room(&mut self, key: &SessionKey, app: &str) {
        let Some(q) = self.by_session.get_mut(key) else {
            return;
        };
        let mut dropped = Vec::new();
        while q.iter().filter(|(_, a)| a == app).count() >= MAX_APP_SESSIONS_PER_APP {
            let Some(i) = q.iter().position(|(_, a)| a == app) else {
                break;
            };
            if let Some((id, _)) = q.remove(i) {
                dropped.push(id);
            }
        }
        while q.len() >= MAX_APP_SESSIONS_PER_SESSION {
            let Some((id, _)) = q.pop_front() else {
                break;
            };
            dropped.push(id);
        }
        if q.is_empty() {
            self.by_session.remove(key);
        }
        for id in dropped {
            self.by_id.remove(&id);
        }
    }
}

/// Handoff tokens and app sessions, keyed by digest (like [`SessionStore`]).
#[derive(Debug)]
pub struct AppSessions {
    origin: AppOrigin,
    console: Arc<SessionStore>,
    handoffs: Mutex<Handoffs>,
    sessions: Mutex<Apps>,
}

impl AppSessions {
    /// An empty table for `origin`, bound to the console `sessions`.
    pub fn new(origin: AppOrigin, console: Arc<SessionStore>) -> Self {
        Self {
            origin,
            console,
            handoffs: Mutex::new(Handoffs::default()),
            sessions: Mutex::new(Apps::default()),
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
        let key = SessionKey::of(session_id);
        self.console.lookup_key_at(&key, now)?;
        let token = random_token(32)?;
        let mut h = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
        h.sweep(now);
        // Drop this session's oldest beyond its budget.
        while h
            .by_session
            .get(&key)
            .is_some_and(|q| q.len() >= MAX_HANDOFFS_PER_SESSION)
        {
            let Some(oldest) = h.by_session.get(&key).and_then(|q| q.front().copied()) else {
                break;
            };
            h.remove(&oldest);
        }
        if h.by_token.len() >= MAX_HANDOFFS {
            // Only reachable under heavy session churn: reclaim the pending
            // handoffs of ended console sessions (one liveness check per
            // session, as `redeem_at` does for app sessions).
            let console = &self.console;
            let dead: Vec<SessionKey> = h
                .by_session
                .keys()
                .filter(|k| console.lookup_key_at(k, now).is_none())
                .copied()
                .collect();
            for k in &dead {
                for t in h.by_session.get(k).cloned().unwrap_or_default() {
                    h.remove(&t);
                }
            }
            if h.by_token.len() >= MAX_HANDOFFS {
                return None;
            }
        }
        let t = digest(&token);
        let expires_at = now.saturating_add(HANDOFF_TTL_SECS);
        h.by_token.insert(
            t,
            Handoff {
                session: key,
                app: app.to_string(),
                expires_at,
            },
        );
        h.by_session.entry(key).or_default().push_back(t);
        h.expiry.push_back((expires_at, t));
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
        let key = handoff.session;
        self.console.lookup_key_at(&key, now)?;
        let id = random_token(32)?;
        let mut s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        s.make_room(&key, app);
        if s.by_id.len() >= MAX_APP_SESSIONS {
            // Only reachable when more console sessions hold credentials
            // than can be live: drop those of ended sessions (one liveness
            // check per console session, not per credential).
            let console = &self.console;
            let dead: Vec<SessionKey> = s
                .by_session
                .keys()
                .filter(|k| console.lookup_key_at(k, now).is_none())
                .copied()
                .collect();
            for k in &dead {
                s.remove_session(k);
            }
            if s.by_id.len() >= MAX_APP_SESSIONS {
                return None;
            }
        }
        let d = digest(&id);
        s.by_id.insert(
            d,
            AppSession {
                session: key,
                app: app.to_string(),
            },
        );
        s.by_session
            .entry(key)
            .or_default()
            .push_back((d, app.to_string()));
        Some(id)
    }

    /// The principal and console session key of app session `id` for app
    /// `app`, or `None` when unknown, for another app, or its console session
    /// has ended (the entry is then dropped).
    pub fn lookup_at(&self, id: &str, app: &str, now: u64) -> Option<(Principal, SessionKey)> {
        let d = digest(id);
        let mut s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let entry = s.by_id.get(&d)?;
        if entry.app != app {
            return None;
        }
        let key = entry.session;
        match self.console.lookup_key_at(&key, now) {
            Some(p) => Some((p, key)),
            None => {
                s.remove(&d);
                None
            }
        }
    }

    /// The app session behind the request's [`APP_COOKIE`] for `app`.
    /// `nano_app` is not `__Host-` (it is path-scoped), so a sibling host can
    /// plant a parent-domain cookie of the same name. A request carrying more
    /// than one distinct value is therefore ambiguous and none is used — live
    /// or not: if only liveness decided, revoking the browser's own session
    /// would let a planted one take over and switch its identity. Fail closed;
    /// the single credential chosen here is also the one every other reader
    /// (the gate and the revocation handle) resolves, so they cannot disagree.
    pub fn lookup_request(
        &self,
        headers: &HeaderMap,
        app: &str,
    ) -> Option<(Principal, SessionKey)> {
        self.lookup(single_app_cookie(headers)?, app)
    }

    /// [`Self::lookup_at`] now.
    pub fn lookup(&self, id: &str, app: &str) -> Option<(Principal, SessionKey)> {
        self.lookup_at(id, app, now_secs())
    }

    /// The console session behind the request's app cookie, when the request
    /// targets its app's proxy path on the app origin.
    pub fn console_session_of(
        &self,
        headers: &HeaderMap,
        path: &str,
        uri_authority: Option<&str>,
    ) -> Option<SessionKey> {
        if !self.origin.matches(headers, uri_authority) {
            return None;
        }
        let app = app_of_path(path)?;
        self.lookup_request(headers, app).map(|(_, key)| key)
    }

    /// Pending handoffs and app sessions (tests).
    #[cfg(test)]
    fn sizes(&self) -> (usize, usize) {
        let h = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
        let s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        (h.by_token.len(), s.by_id.len())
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
        let (principal, _) = self.sessions.lookup_request(req.headers, app)?;
        // The same canonical origin routing matched: `Origin` must be the
        // configured app origin exactly (a `Host` spelled `:443` by a proxy
        // still matches), else the usual same-origin provenance rules apply.
        if !app_provenance(req.headers, &self.sessions.origin.origin) {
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

/// Cache-policy headers a shared cache (CDN, reverse proxy) may honour in
/// preference to `Cache-Control`. The gateway owns the cache policy of every
/// session-gated or console-origin app response, so these are always
/// stripped wherever it sets `Cache-Control` (see [`set_cache_policy`]).
const TARGETED_CACHE_HEADERS: [&str; 5] = [
    "cdn-cache-control",
    "surrogate-control",
    "edge-control",
    "cloudflare-cdn-cache-control",
    "vercel-cdn-cache-control",
];

/// The single place the gateway imposes its cache policy on a response:
/// drops every targeted cache-policy header an upstream set, then replaces
/// `Cache-Control` with `policy`.
fn set_cache_policy(headers: &mut HeaderMap, policy: HeaderValue) {
    for name in TARGETED_CACHE_HEADERS {
        headers.remove(name);
    }
    headers.insert(header::CACHE_CONTROL, policy);
}

fn no_store(mut resp: Response) -> Response {
    set_cache_policy(resp.headers_mut(), HeaderValue::from_static("no-store"));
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
    if !console_provenance(&headers) {
        // Started from another site (a sibling same-site host included): mint
        // nothing, ask the user to continue from a console-origin page.
        return confirm_page(&format!(
            "{HANDOFF_PREFIX}{name}?next={}",
            super::console_login::query_encode(&next)
        ));
    }
    let Some(token) =
        cookie_value(&headers, SESSION_COOKIE).and_then(|sid| apps.mint_at(sid, &name, now_secs()))
    else {
        return sign_in_page(&name);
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

/// Whether an app-session request comes from the app origin itself. An
/// `Origin` must be the configured app origin exactly (scheme included);
/// `Sec-Fetch-Site` must be `same-origin` or `none`. With neither (a browser
/// without Fetch Metadata), a `Referer` whose origin is the app origin is
/// required: the cookie alone is no provenance. Fails closed on any
/// unreadable header.
fn app_provenance(headers: &HeaderMap, app_origin: &str) -> bool {
    if let Some(o) = headers.get(header::ORIGIN) {
        return o.to_str().is_ok_and(|o| {
            o.trim()
                .trim_end_matches('/')
                .eq_ignore_ascii_case(app_origin)
        });
    }
    if let Some(site) = headers.get("sec-fetch-site") {
        return matches!(site.to_str().map(str::trim), Ok("same-origin" | "none"));
    }
    let Some(referer) = headers.get(header::REFERER).and_then(|r| r.to_str().ok()) else {
        return false;
    };
    let Some(prefix) = referer.get(..app_origin.len()) else {
        return false;
    };
    prefix.eq_ignore_ascii_case(app_origin)
        && matches!(
            referer.as_bytes().get(app_origin.len()),
            None | Some(b'/' | b'?' | b'#')
        )
}

/// The response's `Cache-Control` replaced by the gateway's own policy for
/// session-gated app responses: `no-store` when any upstream field carries a
/// `no-store` directive, else `private, no-cache`. Directives are parsed by
/// name, so an extension or quoted value that merely mentions `no-store`
/// cannot keep an upstream `public` policy.
fn app_cache_control(headers: &HeaderMap) -> HeaderValue {
    let no_store = headers.get_all(header::CACHE_CONTROL).iter().any(|v| {
        v.to_str().is_ok_and(|v| {
            v.split(',').any(|d| {
                d.split('=')
                    .next()
                    .is_some_and(|n| n.trim().eq_ignore_ascii_case("no-store"))
            })
        })
    });
    HeaderValue::from_static(if no_store {
        "no-store"
    } else {
        "private, no-cache"
    })
}

/// Whether a handoff request was started by the console origin itself or by
/// the user (typed URL, bookmark). Fails closed: any other `Sec-Fetch-Site`
/// value (`same-site`, `cross-site`, unknown) is refused. A request without
/// the header (a non-browser client, or a browser too old to send it) is
/// allowed, as no page of another origin can strip it from a modern browser.
fn console_provenance(headers: &HeaderMap) -> bool {
    match headers.get("sec-fetch-site") {
        None => true,
        Some(v) => matches!(v.to_str(), Ok("same-origin" | "none")),
    }
}

/// A non-frameable console-origin page with a link that restarts the handoff
/// at `to`: clicking it is a same-origin navigation, so an app on a sibling
/// host can only get a session when the user chooses to continue.
fn confirm_page(to: &str) -> Response {
    let esc = html_escape(to);
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\">\
         <p>Open this app with your console session?</p>\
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
        HeaderValue::from_static(
            "default-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        ),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    no_store(resp)
}

/// The handoff's answer without a live console session. It runs inside the
/// console's app frame, and the login page refuses framing, so instead of a
/// redirect there it is a console-origin page (frameable by the console only)
/// whose link opens sign-in in a new tab (the console's app-frame sandbox
/// allows popups but not top-level navigation) and returns to the console's
/// app view of `name` (`/console/apps/{name}`).
fn sign_in_page(name: &str) -> Response {
    let login = format!(
        "{}?return={}",
        super::console_login::LOGIN_PATH,
        super::console_login::query_encode(&super::console_login::sanitize_return(Some(&format!(
            "/console/apps/{name}"
        ))))
    );
    let esc = html_escape(&login);
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\">\
         <p>Sign in to the console to open this app.</p>\
         <a href=\"{esc}\" target=\"_blank\" rel=\"noopener noreferrer\">Sign in</a>"
    );
    let mut resp = (StatusCode::UNAUTHORIZED, body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'",
        ),
    );
    h.insert(
        header::X_FRAME_OPTIONS,
        HeaderValue::from_static("SAMEORIGIN"),
    );
    no_store(resp)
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
    // Send only the app origin onward (never the token URL), so the first
    // same-origin navigation has a `Referer` provenance signal.
    let mut resp = no_store(resp);
    resp.headers_mut()
        .insert(header::REFERRER_POLICY, HeaderValue::from_static("origin"));
    resp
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
    // The handoff routes are `GET` only: axum would answer `HEAD` with the
    // `GET` handler, so a link checker's `HEAD` would consume the single-use
    // token before the browser follows it.
    if path.starts_with(HANDOFF_PREFIX) && req.method() != axum::http::Method::GET {
        let mut resp = refused(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        resp.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET"));
        return resp;
    }
    if apps.origin.matches(req.headers(), authority.as_deref()) {
        if !(guard.serves_app_view && is_app_origin_route(&path)) {
            return refused(StatusCode::NOT_FOUND, "not found");
        }
        // The bare `/console/app-view/{name}`: the app cookie's `Path` ends in
        // `/`, so the browser never sends it here and the session gate would
        // refuse it. Canonicalise before the gate.
        if let Some(rest) = path.strip_prefix(APP_VIEW_PREFIX)
            && !rest.contains('/')
        {
            let query = req
                .uri()
                .query()
                .map(|q| format!("?{q}"))
                .unwrap_or_default();
            let mut resp = no_store(StatusCode::PERMANENT_REDIRECT.into_response());
            if let Ok(v) = HeaderValue::from_str(&format!("{path}/{query}")) {
                resp.headers_mut().insert(header::LOCATION, v);
            }
            return resp;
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
        // Responses here are gated on the per-user `nano_app` session, so a
        // shared cache must never store them (an app's own `public` policy
        // would let a cache serve them past logout or to another user).
        // `private` keeps the browser's own cache for the app's assets.
        // A stricter `no-store` (the handoff pages) is kept.
        let mut resp = next.run(req).await;
        let cc = app_cache_control(resp.headers());
        set_cache_policy(resp.headers_mut(), cc);
        return resp;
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
    // A pass-through app-view response on the console origin must never be
    // stored by a shared cache: a cached copy could later be served to a
    // browser on the console origin without this redirect running.
    // It is also never active content on the console origin: the browser
    // heuristic above cannot prove the caller is not a browser (one without
    // Fetch Metadata, admitted by e.g. the loopback provider without a
    // cookie), so a CSP sandbox (opaque origin, no scripts) and `nosniff`
    // keep app HTML/JS from ever running as the console. A CLI reading the
    // bytes is unaffected.
    if path.starts_with(APP_VIEW_PREFIX) && guard.serves_app_view {
        let mut resp = no_store(next.run(req).await);
        let h = resp.headers_mut();
        h.remove(header::CONTENT_SECURITY_POLICY_REPORT_ONLY);
        h.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static("sandbox; default-src 'none'; frame-ancestors 'none'"),
        );
        h.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        return resp;
    }
    next.run(req).await
}

#[cfg(test)]
mod tests;
