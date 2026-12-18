//! Console login sessions (#2706).
//!
//! A successful console login (the Basic login form, or the OIDC
//! authorization-code flow) creates a **server-side** session holding the
//! signed-in [`Principal`]. The browser only holds an opaque, random session
//! id in the [`SESSION_COOKIE`] cookie (`HttpOnly`, `Secure`,
//! `SameSite=Lax`, `Path=/`, the `__Host-` prefix). The store keeps a SHA-256
//! of the id, never the id itself.
//!
//! A session ends at logout, at its expiry (the ID token's `exp` for an OIDC
//! login, capped by `[security.console] session-ttl-secs`), or when the store
//! is full and it is the session closest to expiry.
//!
//! [`SessionProvider`] is the chain provider that admits a request carrying a
//! live session cookie as that session's principal, so every API call the
//! console makes runs as the signed-in user (engine authorization, the audit
//! log, `/v2/authentication/me`). A request without the cookie, or with an
//! unknown or expired one, is not its credential: the next provider is asked.
//! A cookie-authenticated request with cross-site browser provenance is
//! rejected, the same rule as Basic (see `basic::browser_origin_permitted`).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use super::{AuthError, AuthFailureReason, AuthProvider, Principal, RequestParts};

/// The provider name (logs and metrics).
pub const NAME: &str = "console-session";
/// The session cookie. The `__Host-` prefix makes the browser refuse it
/// unless it is `Secure`, has `Path=/` and no `Domain`.
pub const SESSION_COOKIE: &str = "__Host-nano_session";
/// Default longest session lifetime: 8 hours.
pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(8 * 3600);
/// At most this many live sessions; the one closest to expiry is evicted.
pub const MAX_SESSIONS: usize = 10_000;

/// Seconds since the epoch.
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// `n` random bytes from the system CSPRNG, base64url (no padding).
pub fn random_token(n: usize) -> Option<String> {
    use aws_lc_rs::rand::SecureRandom as _;
    use base64::Engine as _;
    let mut buf = vec![0u8; n];
    aws_lc_rs::rand::SystemRandom::new().fill(&mut buf).ok()?;
    Some(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf))
}

fn digest(id: &str) -> [u8; 32] {
    Sha256::digest(id.as_bytes()).into()
}

/// A console session's internal key: the digest of its cookie value, as the
/// store keys it. Tables that refer to a console session (app sessions,
/// handoffs, connection handles) hold this, never the cookie value, so a dump
/// of them exposes no live credential. `Debug` prints nothing of it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SessionKey([u8; 32]);

impl SessionKey {
    /// The key of the session whose cookie value is `id`.
    pub fn of(id: &str) -> Self {
        Self(digest(id))
    }
}

impl std::fmt::Debug for SessionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionKey(..)")
    }
}

#[derive(Debug, Clone)]
struct Session {
    principal: Principal,
    expires_at: u64,
}

/// The server-side session table.
#[derive(Debug)]
pub struct SessionStore {
    ttl: Duration,
    capacity: usize,
    sessions: Mutex<HashMap<[u8; 32], Session>>,
}

/// A created session: the cookie value and when it expires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSession {
    pub id: String,
    pub expires_at: u64,
}

impl SessionStore {
    /// A store whose sessions last at most `ttl`.
    pub fn new(ttl: Duration) -> Self {
        Self::with_capacity(ttl, MAX_SESSIONS)
    }

    /// A store holding at most `capacity` live sessions (tests).
    pub fn with_capacity(ttl: Duration, capacity: usize) -> Self {
        Self {
            ttl,
            capacity: capacity.max(1),
            sessions: Mutex::new(HashMap::new()),
        }
    }

    /// The longest session lifetime.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Creates a session for `principal` that ends at `token_exp` (the token's
    /// lifetime) or after the TTL, whichever is first, as of `now`. `None`
    /// when the CSPRNG fails or the session would already be expired.
    pub fn create_at(
        &self,
        principal: Principal,
        token_exp: Option<u64>,
        now: u64,
    ) -> Option<NewSession> {
        let cap = now.saturating_add(self.ttl.as_secs());
        let expires_at = token_exp.map_or(cap, |e| e.min(cap));
        if expires_at <= now {
            return None;
        }
        let id = random_token(32)?;
        let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, s| s.expires_at > now);
        while map.len() >= self.capacity {
            let Some(victim) = map
                .iter()
                .min_by_key(|(_, s)| s.expires_at)
                .map(|(k, _)| *k)
            else {
                break;
            };
            map.remove(&victim);
        }
        map.insert(
            digest(&id),
            Session {
                principal,
                expires_at,
            },
        );
        Some(NewSession { id, expires_at })
    }

    /// [`Self::create_at`] now.
    pub fn create(&self, principal: Principal, token_exp: Option<u64>) -> Option<NewSession> {
        self.create_at(principal, token_exp, now_secs())
    }

    /// The principal of the live session `id` as of `now`; an expired session
    /// is removed.
    pub fn lookup_at(&self, id: &str, now: u64) -> Option<Principal> {
        self.lookup_key_at(&SessionKey::of(id), now)
    }

    /// [`Self::lookup_at`] by the session's internal key.
    pub fn lookup_key_at(&self, key: &SessionKey, now: u64) -> Option<Principal> {
        let key = key.0;
        let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        match map.get(&key) {
            Some(s) if s.expires_at > now => Some(s.principal.clone()),
            Some(_) => {
                map.remove(&key);
                None
            }
            None => None,
        }
    }

    /// [`Self::lookup_at`] now.
    pub fn lookup(&self, id: &str) -> Option<Principal> {
        self.lookup_at(id, now_secs())
    }

    /// Ends the session `id` (logout). `true` when it existed.
    pub fn remove(&self, id: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&digest(id))
            .is_some()
    }

    /// Live and expired-but-unswept sessions (tests, metrics).
    pub fn len(&self) -> usize {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// No sessions at all.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A revocable reference to one session, for a connection that outlives the
/// request that opened it (a Falcon WebSocket, the local terminal or an
/// app-view WebSocket upgraded with the session cookie). The connection
/// re-checks [`Self::is_live`] (see [`ended`]) and ends when the session is
/// logged out or expires.
///
/// It is captured once, by [`super::console_login::login_redirect`], before
/// the security gate authenticates the request, and travels in the request
/// extensions. A connection never re-discovers its session after admission,
/// so a logout racing the upgrade cannot leave the connection without a
/// handle (and so unrevocable): the captured handle is simply already dead.
#[derive(Debug, Clone)]
pub struct SessionHandle {
    store: std::sync::Arc<SessionStore>,
    key: SessionKey,
    principal: Principal,
}

impl SessionHandle {
    /// A handle on session `id` in `store` as of `now`: `None` unless it is
    /// live then.
    pub fn capture_at(store: std::sync::Arc<SessionStore>, id: &str, now: u64) -> Option<Self> {
        Self::capture_key_at(store, SessionKey::of(id), now)
    }

    /// [`Self::capture_at`] by the session's internal key.
    pub fn capture_key_at(
        store: std::sync::Arc<SessionStore>,
        key: SessionKey,
        now: u64,
    ) -> Option<Self> {
        let principal = store.lookup_key_at(&key, now)?;
        Some(Self {
            store,
            key,
            principal,
        })
    }

    /// [`Self::capture_at`] now.
    pub fn capture(store: std::sync::Arc<SessionStore>, id: &str) -> Option<Self> {
        Self::capture_at(store, id, now_secs())
    }

    /// [`Self::capture_key_at`] now.
    pub fn capture_key(store: std::sync::Arc<SessionStore>, key: SessionKey) -> Option<Self> {
        Self::capture_key_at(store, key, now_secs())
    }

    /// The key of the captured session.
    pub fn key(&self) -> SessionKey {
        self.key
    }

    /// The session's principal when it was captured.
    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    /// Whether the session is still live as of `now`.
    pub fn is_live_at(&self, now: u64) -> bool {
        self.store.lookup_key_at(&self.key, now).is_some()
    }

    /// [`Self::is_live_at`] now.
    pub fn is_live(&self) -> bool {
        self.is_live_at(now_secs())
    }
}

/// How often a session-bound connection re-checks that its session is live.
pub const SESSION_RECHECK: Duration = Duration::from_secs(5);

/// Resolves when `session` has ended (logout or expiry), re-checking every
/// [`SESSION_RECHECK`]; never resolves for `None` (a connection admitted by
/// another credential). The one revocation check every session-bound
/// long-lived connection selects on.
pub async fn ended(session: Option<SessionHandle>) {
    let Some(session) = session else {
        return std::future::pending().await;
    };
    let mut tick = tokio::time::interval(SESSION_RECHECK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        if !session.is_live() {
            return;
        }
    }
}

/// The value of cookie `name` in the request's `Cookie` headers.
pub fn cookie_value<'a>(headers: &'a axum::http::HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(axum::http::header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(k, _)| k.trim() == name)
        .map(|(_, v)| v.trim())
        .filter(|v| !v.is_empty())
}

/// Every non-empty value of cookie `name`, in header order. A parent-domain
/// cookie of the same name can sit beside the host's own, so a reader that must
/// not be shadowed checks them all instead of taking the first.
pub fn cookie_values<'a>(
    headers: &'a axum::http::HeaderMap,
    name: &'a str,
) -> impl Iterator<Item = &'a str> + 'a {
    headers
        .get_all(axum::http::header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .filter(move |(k, _)| k.trim() == name)
        .map(|(_, v)| v.trim())
        .filter(|v| !v.is_empty())
}

/// The `Set-Cookie` value that stores session `id` until `expires_at`.
pub fn session_cookie(id: &str, expires_at: u64, now: u64) -> String {
    format!(
        "{SESSION_COOKIE}={id}; Path=/; Max-Age={}; HttpOnly; Secure; SameSite=Lax",
        expires_at.saturating_sub(now)
    )
}

/// The `Set-Cookie` value that clears the session cookie.
pub fn clear_session_cookie() -> String {
    format!("{SESSION_COOKIE}=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Lax")
}

tokio::task_local! {
    static IN_CONSOLE_SESSION: bool;
}

/// Runs `fut` marked as (not) carrying a live console session.
pub async fn scope_console_session<F: std::future::Future>(in_session: bool, fut: F) -> F::Output {
    IN_CONSOLE_SESSION.scope(in_session, fut).await
}

/// Whether the current request carries a live console session (Camunda's
/// `canLogout`).
pub fn in_console_session() -> bool {
    IN_CONSOLE_SESSION.try_with(|b| *b).unwrap_or(false)
}

/// Admits a request carrying a live console session cookie.
#[derive(Debug)]
pub struct SessionProvider {
    pub store: std::sync::Arc<SessionStore>,
    /// Operator-allowed cross-origin browser origins (as for Basic).
    pub allowed_origins: Vec<String>,
    /// App UI isolation is on (#2854): a session-cookie request must carry a
    /// provenance signal (`Origin`, `Sec-Fetch-Site` or `Referer`). A sibling
    /// app host receives the `SameSite=Lax` console cookie on same-site
    /// requests, so a request with none of the three cannot be told apart
    /// from one an app made, and is refused. Off: unchanged behaviour.
    pub require_provenance: bool,
}

/// Whether the request carries any browser provenance header.
fn has_provenance(req: &RequestParts<'_>) -> bool {
    use axum::http::header;
    req.headers.contains_key(header::ORIGIN)
        || req.headers.contains_key("sec-fetch-site")
        || req.headers.contains_key(header::REFERER)
}

/// The `Referer` fallback for a session-cookie request that carries neither
/// `Origin` nor `Sec-Fetch-Site` (an older browser, or a request type that
/// omits both): a `Referer` from another origin, e.g. an embedded app UI on
/// the app origin (#2854), must not ride the console session. A request with
/// `Origin` or `Sec-Fetch-Site` was already judged by
/// [`super::basic::browser_origin_permitted`]; one with no `Referer` is
/// unaffected. An unreadable `Referer` fails closed.
fn referer_permitted(req: &RequestParts<'_>) -> bool {
    use axum::http::header;
    if req.headers.contains_key(header::ORIGIN) || req.headers.contains_key("sec-fetch-site") {
        return true;
    }
    let Some(referer) = req.headers.get(header::REFERER) else {
        return true;
    };
    let Ok(referer) = referer.to_str() else {
        return false;
    };
    let Some((scheme, rest)) = referer.trim().split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    // The full origin, scheme included: without a proxy-supplied
    // `X-Forwarded-Proto`, the console cookie is `Secure`, so it only
    // arrives over HTTPS (or on a loopback host, which browsers treat as
    // secure): an `http://` Referer elsewhere is another origin.
    if !req.headers.contains_key("x-forwarded-proto")
        && !scheme.eq_ignore_ascii_case("https")
        && !is_loopback_authority(authority)
    {
        return false;
    }
    super::basic::same_origin_as_request(req, &format!("{scheme}://{authority}"))
}

/// Whether `authority` names a loopback host (`localhost`, `127.0.0.1`,
/// `[::1]`, with or without a port).
fn is_loopback_authority(authority: &str) -> bool {
    let host = if let Some(rest) = authority.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else {
        authority.split(':').next().unwrap_or("")
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// The one provenance rule for a request riding the console session cookie,
/// shared by [`SessionProvider`] and the gate-exempt session/logout handlers
/// (#2854): the Basic origin check always; with app UI isolation on, also a
/// same-origin `Referer` (when it is the only signal) and some provenance
/// header at all. Isolation off keeps the pre-#2854 behaviour.
pub fn session_provenance_permitted(
    req: &RequestParts<'_>,
    allowed_origins: &[String],
    require_provenance: bool,
) -> bool {
    super::basic::browser_origin_permitted(req, allowed_origins)
        && (!require_provenance || (referer_permitted(req) && has_provenance(req)))
}

impl AuthProvider for SessionProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        let id = cookie_value(req.headers, SESSION_COOKIE)?;
        let principal = self.store.lookup(id)?;
        if !session_provenance_permitted(req, &self.allowed_origins, self.require_provenance) {
            return Some(Err(AuthError::new(
                NAME,
                AuthFailureReason::InvalidCredential,
            )));
        }
        Some(Ok(principal))
    }

    /// Never claims in the cost preflight (#2706): a live session can be
    /// revoked or expire between the preflight and `authenticate`, and if this
    /// provider then abstains a later expensive provider (Basic, OIDC) would
    /// verify a supplied header on the async worker, bypassing the blocking
    /// pool. Not claiming keeps the preflight conservative: it reports
    /// expensive whenever any later provider could be.
    fn claims(&self, _req: &RequestParts<'_>) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::PrincipalKind;

    fn alice() -> Principal {
        Principal::new("alice", PrincipalKind::User, "basic").with_namespace("basic")
    }

    #[test]
    fn session_provider_never_claims_in_the_cost_preflight() {
        let store = std::sync::Arc::new(SessionStore::new(Duration::from_secs(100)));
        let n = store.create(alice(), None).unwrap();
        let p = SessionProvider {
            store,
            allowed_origins: vec![],
            require_provenance: false,
        };
        let mut h = axum::http::HeaderMap::new();
        h.insert(
            axum::http::header::COOKIE,
            format!("{SESSION_COOKIE}={}", n.id).parse().unwrap(),
        );
        let parts = RequestParts::new(&h, None, "/v2/topology", None);
        assert!(p.authenticate(&parts).is_some(), "the session is live");
        assert!(
            !p.claims(&parts),
            "a live session must not hide a later expensive provider"
        );
    }

    #[test]
    fn session_lifecycle() {
        let s = SessionStore::new(Duration::from_secs(100));
        let n = s.create_at(alice(), None, 1_000).unwrap();
        assert_eq!(n.expires_at, 1_100, "basic sessions last the TTL");
        assert_eq!(s.lookup_at(&n.id, 1_099), Some(alice()));
        assert_eq!(s.lookup_at(&n.id, 1_100), None, "expired at the deadline");
        assert!(s.is_empty(), "an expired session is removed on lookup");

        let n = s.create_at(alice(), Some(1_050), 1_000).unwrap();
        assert_eq!(n.expires_at, 1_050, "ends with the token");
        let n2 = s.create_at(alice(), Some(5_000), 1_000).unwrap();
        assert_eq!(n2.expires_at, 1_100, "capped by the TTL");
        assert_ne!(n.id, n2.id);
        assert!(s.remove(&n.id), "logout");
        assert_eq!(s.lookup_at(&n.id, 1_001), None);
        assert!(!s.remove(&n.id));
        assert_eq!(s.lookup_at("forged", 1_001), None);
        assert!(
            s.create_at(alice(), Some(999), 1_000).is_none(),
            "already expired"
        );
    }

    #[test]
    fn full_store_evicts_the_session_closest_to_expiry() {
        let s = SessionStore::with_capacity(Duration::from_secs(1_000), 2);
        let a = s.create_at(alice(), Some(1_010), 1_000).unwrap();
        let b = s.create_at(alice(), Some(1_500), 1_000).unwrap();
        let c = s.create_at(alice(), Some(1_200), 1_000).unwrap();
        assert_eq!(s.len(), 2);
        assert!(s.lookup_at(&a.id, 1_001).is_none());
        assert!(s.lookup_at(&b.id, 1_001).is_some());
        assert!(s.lookup_at(&c.id, 1_001).is_some());
    }

    #[test]
    fn handle_ends_with_logout_and_expiry() {
        let store = std::sync::Arc::new(SessionStore::new(Duration::from_secs(100)));
        let n = store.create_at(alice(), None, 1_000).unwrap();
        let h = SessionHandle::capture_at(store.clone(), &n.id, 1_000).unwrap();
        assert_eq!(h.principal(), &alice());
        assert!(h.is_live_at(1_050));
        assert!(!h.is_live_at(1_100), "expired");
        let n = store.create_at(alice(), None, 1_000).unwrap();
        let h = SessionHandle::capture_at(store.clone(), &n.id, 1_000).unwrap();
        assert!(h.is_live_at(1_001));
        store.remove(&n.id);
        assert!(!h.is_live_at(1_001), "logged out");
        assert!(
            SessionHandle::capture_at(store.clone(), &n.id, 1_001).is_none(),
            "a dead session yields no handle"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ended_resolves_after_logout_and_never_without_a_session() {
        let store = std::sync::Arc::new(SessionStore::new(Duration::from_secs(3_600)));
        let n = store.create(alice(), None).unwrap();
        let h = SessionHandle::capture(store.clone(), &n.id).unwrap();
        let fut = ended(Some(h));
        tokio::pin!(fut);
        assert!(
            tokio::time::timeout(SESSION_RECHECK * 3, &mut fut)
                .await
                .is_err(),
            "a live session does not end"
        );
        store.remove(&n.id);
        assert!(
            tokio::time::timeout(SESSION_RECHECK * 2, &mut fut)
                .await
                .is_ok(),
            "logout ends it within one re-check"
        );
        assert!(
            tokio::time::timeout(SESSION_RECHECK * 3, ended(None))
                .await
                .is_err(),
            "no session: never ends"
        );
    }

    #[test]
    fn cookies() {
        let mut h = axum::http::HeaderMap::new();
        h.append(
            "cookie",
            "a=1; __Host-nano_session=abc ; b=2".parse().unwrap(),
        );
        assert_eq!(cookie_value(&h, SESSION_COOKIE), Some("abc"));
        assert_eq!(cookie_value(&h, "b"), Some("2"));
        assert_eq!(cookie_value(&h, "c"), None);
        let c = session_cookie("abc", 1_100, 1_000);
        for attr in [
            "Path=/",
            "Max-Age=100",
            "HttpOnly",
            "Secure",
            "SameSite=Lax",
        ] {
            assert!(c.contains(attr), "{c} lacks {attr}");
        }
        assert!(clear_session_cookie().contains("Max-Age=0"));
    }

    #[test]
    fn provider_admits_live_sessions_only() {
        let store = std::sync::Arc::new(SessionStore::new(DEFAULT_SESSION_TTL));
        let p = SessionProvider {
            store: store.clone(),
            allowed_origins: vec![],
            require_provenance: false,
        };
        let n = store.create(alice(), None).unwrap();
        let mut h = axum::http::HeaderMap::new();
        let auth = |h: &axum::http::HeaderMap| {
            p.authenticate(&RequestParts::new(h, None, "/v2/topology", None))
        };
        assert!(auth(&h).is_none(), "no cookie: not ours");
        h.insert("cookie", format!("{SESSION_COOKIE}=nope").parse().unwrap());
        assert!(auth(&h).is_none(), "unknown session: not ours");
        h.insert(
            "cookie",
            format!("{SESSION_COOKIE}={}", n.id).parse().unwrap(),
        );
        assert_eq!(auth(&h).unwrap().unwrap(), alice());
        h.insert("sec-fetch-site", "cross-site".parse().unwrap());
        assert_eq!(
            auth(&h).unwrap().unwrap_err().reason,
            AuthFailureReason::InvalidCredential,
            "cross-site use of the cookie is refused"
        );
        h.remove("sec-fetch-site");
        // #2854: an app served from a separate, same-site app origin cannot
        // use the console session: browsers attach the `SameSite=Lax` cookie
        // to same-site requests, so the provider itself refuses them.
        h.insert("sec-fetch-site", "same-site".parse().unwrap());
        assert!(auth(&h).unwrap().is_err(), "same-site use is refused");
        h.remove("sec-fetch-site");
        h.insert("host", "nano.example.com".parse().unwrap());
        h.insert("origin", "https://apps.nano.example.com".parse().unwrap());
        assert!(
            auth(&h).unwrap().is_err(),
            "a request from the app origin (no Sec-Fetch-Site) is refused"
        );
        h.remove("origin");
        // With neither `Origin` nor `Sec-Fetch-Site`, a `Referer` from the
        // app origin (or any other origin, or an unreadable one) is refused
        // with isolation on; a console-origin `Referer` is not. Isolation
        // off keeps the pre-#2854 behaviour: the Referer is not consulted.
        let iso = SessionProvider {
            store: store.clone(),
            allowed_origins: vec![],
            require_provenance: true,
        };
        let iso_auth = |h: &axum::http::HeaderMap| {
            iso.authenticate(&RequestParts::new(h, None, "/v2/topology", None))
        };

        for bad in [
            "https://apps.nano.example.com/console/app-view/acme/",
            "https://nano.example.com.evil.test/",
            "https://nano.example.com:8443/",
            "null",
            "ftp://nano.example.com/",
            // Right host, wrong scheme: the HTTPS console's origin differs.
            "http://nano.example.com/console/",
        ] {
            h.insert("referer", bad.parse().unwrap());
            assert!(iso_auth(&h).unwrap().is_err(), "referer {bad} is refused");
            assert_eq!(
                auth(&h).unwrap().unwrap(),
                alice(),
                "referer {bad}, isolation off"
            );
        }
        for good in [
            "https://nano.example.com/console/",
            "https://NANO.example.com?x",
        ] {
            h.insert("referer", good.parse().unwrap());
            assert_eq!(iso_auth(&h).unwrap().unwrap(), alice(), "referer {good}");
        }
        // A proxy-supplied scheme is authoritative: an `https` Referer to a
        // console the proxy reports as `http` is refused, a matching one is not.
        h.insert("x-forwarded-proto", "http".parse().unwrap());
        h.insert(
            "referer",
            "https://nano.example.com/console/".parse().unwrap(),
        );
        assert!(
            iso_auth(&h).unwrap().is_err(),
            "scheme disagrees with proxy"
        );
        h.insert(
            "referer",
            "http://nano.example.com/console/".parse().unwrap(),
        );
        assert_eq!(
            iso_auth(&h).unwrap().unwrap(),
            alice(),
            "scheme matches proxy"
        );
        h.remove("x-forwarded-proto");
        // A loopback console over plain HTTP keeps working.
        h.insert("host", "localhost:8080".parse().unwrap());
        h.insert("referer", "http://localhost:8080/console/".parse().unwrap());
        assert_eq!(iso_auth(&h).unwrap().unwrap(), alice(), "loopback http");
        h.insert("host", "nano.example.com".parse().unwrap());
        h.remove("referer");
        h.remove("host");
        // Isolation off: no provenance header at all is still admitted.
        assert_eq!(
            auth(&h).unwrap().unwrap(),
            alice(),
            "no provenance, isolation off"
        );
        // Isolation on: a live console cookie with Origin, Referer and
        // Sec-Fetch-Site all absent is refused (#2854); any one signal
        // that passes its own check is admitted.
        assert!(
            iso_auth(&h).unwrap().is_err(),
            "no provenance, isolation on"
        );
        h.insert("sec-fetch-site", "same-origin".parse().unwrap());
        assert_eq!(
            iso_auth(&h).unwrap().unwrap(),
            alice(),
            "same-origin, isolation on"
        );
        h.remove("sec-fetch-site");
        store.remove(&n.id);
        assert!(auth(&h).is_none(), "after logout");
    }
}
