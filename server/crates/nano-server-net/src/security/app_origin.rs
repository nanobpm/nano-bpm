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
//! - hands the user over in three browser steps, bound to the browser that
//!   started them and with no bearer token in any URL:
//!   1. `GET {HANDOFF_PREFIX}{name}` (console origin, signed in) records a
//!      pending handoff and sends the browser to the app origin's
//!      `…/{name}/begin`;
//!   2. `begin` binds the handoff to the browser's app-origin credential
//!      ([`APP_COOKIE`]) when it holds a grant of that console session, else
//!      to a bootstrap credential ([`BOOT_COOKIE`], set here), which
//!      authorizes nothing, and sends the browser back to the console with a
//!      new one-time handle;
//!   3. the console (only for the same console session) mints the single-use
//!      token and returns a page that `POST`s it to `…/{name}/redeem` on the
//!      app origin, which redeems it only when the browser presents the bound
//!      credential, and records the app grant server-side. A handoff bound to
//!      a bootstrap credential gets its [`APP_COOKIE`] minted and set here, so
//!      no credential carrying a grant is issued before the console step
//!      proves this browser holds the console session.
//!
//!   [`APP_COOKIE`] is a `__Host-` HttpOnly cookie (host-only, `Path=/`), so a
//!   sibling host can never plant one; a plain `nano_app` cookie is never read.
//!   It is written only at a first-time redemption and never per app, so
//!   overlapping handoffs and redemptions for different apps cannot
//!   overwrite each other's state: each grant is a separate server-side entry
//!   keyed by (credential, app). Overlapping first-time handoffs of one
//!   console session share one bootstrap credential, and every redemption
//!   bound to it sets the same app credential (see `Handoffs::fresh`), so the
//!   cookie never changes
//!   mid-flight. A grant is valid only for its app's proxy
//!   path on the app origin, and only while the console session it was minted
//!   from is live (logout revokes it). [`AppSessionProvider`] abstains everywhere else, so
//!   `/v2` rejects it;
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
/// The app session cookie, set on the app origin only. `__Host-`: the browser
/// accepts it only host-only, `Secure` and `Path=/`, so a sibling host cannot
/// plant one. Its value is one random browser credential; the apps it may
/// reach are grants held server-side (see [`AppSessions`]).
pub const APP_COOKIE: &str = "__Host-nano_app";
/// The pre-`__Host-` app cookie name. Never read (a parent-domain cookie of
/// this name may have been planted by a sibling host); still a gateway cookie,
/// so it is never forwarded to an app.
pub const LEGACY_APP_COOKIE: &str = "nano_app";
/// The bootstrap cookie a first-time `begin` sets on the app origin (a
/// browser holding no [`APP_COOKIE`] of the console session). It binds the
/// handoff to the browser but authorizes nothing: no grant is ever recorded
/// under it. The app credential is minted and set only by `redeem`, after
/// the console step proved the same browser holds the console session.
pub const BOOT_COOKIE: &str = "__Host-nano_app_boot";
/// Handoff routes: `GET {HANDOFF_PREFIX}{name}` (console origin),
/// `GET {HANDOFF_PREFIX}{name}/begin` and `POST {HANDOFF_PREFIX}{name}/redeem`
/// (app origin). Under the auth prefix, so the gate lets them through; each
/// checks its own credential.
/// The stable per-browser binding on the app origin (#3747). Set at the
/// browser's first `begin` and kept across handoffs, it ties every pending
/// handoff and every app credential to one browser cookie jar: `begin`
/// refuses a handoff whose binding is claimed by a pending handoff of another
/// live console session at another console origin, `redeem` requires the
/// binding the handoff was bound with, and a credential authenticates only
/// alongside the binding it was granted under. So overlapping first-time
/// handoffs from two console hostnames can never leave one console's app
/// frame holding the other console's account: at worst it holds none.
pub const BIND_COOKIE: &str = "__Host-nano_app_browser";
/// How long the binding cookie lives (it carries no authority on its own).
pub const BIND_MAX_AGE_SECS: u64 = 400 * 24 * 3600;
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

/// The two clocks a handoff step reads (#3747). `wall` (seconds since the
/// epoch) checks the console session, whose expiry is wall-clock; `mono`
/// (seconds on a monotonic clock) times the handoff and first-time
/// credential deadlines, so a wall clock stepped backward can never keep an
/// unused handoff valid past its TTL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Now {
    /// Seconds since the epoch.
    pub wall: u64,
    /// Seconds on the process's monotonic clock.
    pub mono: u64,
}

impl Now {
    /// Both clocks, read now.
    pub fn current() -> Self {
        Self {
            wall: now_secs(),
            mono: mono_secs(),
        }
    }

    /// Both clocks at `t` (tests: wall and elapsed time move together).
    #[cfg(test)]
    pub(crate) fn same(t: u64) -> Self {
        Self { wall: t, mono: t }
    }
}

/// Seconds elapsed on a monotonic clock since its first read in this process.
fn mono_secs() -> u64 {
    static BASE: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    BASE.get_or_init(std::time::Instant::now)
        .elapsed()
        .as_secs()
}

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
        // Check the raw text too: normalisation collapses `/ui/..` to `/`,
        // reads `\\` as `/` and accepts `https:host`. Require the explicit
        // delimiter and no backslash, so the raw path check always runs.
        let trimmed = raw.trim();
        if trimmed.contains('\\') {
            return Err(invalid("must not contain a backslash"));
        }
        let (_, rest) = trimmed
            .split_once("://")
            .ok_or_else(|| invalid("must be `scheme://host[:port]`"))?;
        let raw_rest = rest.find(['/', '?', '#']).map_or("", |i| &rest[i..]);
        if !matches!(raw_rest, "" | "/")
            || u.path() != "/"
            || u.query().is_some()
            || u.fragment().is_some()
        {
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

/// The `Set-Cookie` value for browser credential `id`.
pub fn app_cookie(id: &str) -> String {
    format!("{APP_COOKIE}={id}; Path=/; HttpOnly; Secure; SameSite=Lax")
}

/// The `Set-Cookie` value for browser binding `id` ([`BIND_COOKIE`]).
pub fn bind_cookie(id: &str) -> String {
    format!(
        "{BIND_COOKIE}={id}; Path=/; Max-Age={BIND_MAX_AGE_SECS}; HttpOnly; Secure; SameSite=Lax"
    )
}

/// The request's one distinct [`BIND_COOKIE`] value.
pub fn single_bind_cookie(headers: &HeaderMap) -> Option<&str> {
    single_cookie(headers, BIND_COOKIE)
}

/// The `Set-Cookie` value for bootstrap credential `id` ([`BOOT_COOKIE`]).
pub fn boot_cookie(id: &str) -> String {
    format!("{BOOT_COOKIE}={id}; Path=/; HttpOnly; Secure; SameSite=Lax")
}

/// The request's one distinct value of cookie `name`, or `None` when it has
/// none or several distinct ones.
fn single_cookie<'a>(headers: &'a HeaderMap, name: &'a str) -> Option<&'a str> {
    let mut values = cookie_values(headers, name);
    let first = values.next()?;
    (!first.is_empty() && values.all(|v| v == first)).then_some(first)
}

/// The request's one distinct [`APP_COOKIE`] value, or `None` when it has
/// none or several distinct ones (ambiguous: see
/// [`AppSessions::lookup_request`]).
pub fn single_app_cookie(headers: &HeaderMap) -> Option<&str> {
    single_cookie(headers, APP_COOKIE)
}

fn digest(id: &str) -> [u8; 32] {
    Sha256::digest(id.as_bytes()).into()
}

/// The server-side key of browser credential `browser`'s grant for `app`.
fn grant_key(browser: &str, app: &str) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(browser.as_bytes());
    h.update([0u8]);
    h.update(app.as_bytes());
    h.finalize().into()
}

/// Where a handoff is in its three steps (see the module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// Recorded by the console; keyed by the `begin` handle.
    Begun,
    /// Bound to a browser credential; keyed by the console return handle.
    Bound,
    /// Token minted; keyed by the redemption token.
    Issued,
}

#[derive(Debug)]
struct Handoff {
    /// The console session it was minted from (its key, never its cookie).
    session: SessionKey,
    app: String,
    /// Monotonic deadline (see [`Now`]).
    expires_at: u64,
    /// `scheme://host` of the console that started it (`begin` returns there).
    console_origin: String,
    stage: Stage,
    /// The digest of the browser credential it is bound to (set by `begin`).
    browser: Option<[u8; 32]>,
    /// Whether `browser` is a bootstrap credential ([`BOOT_COOKIE`]) rather
    /// than an app credential: `redeem` then mints the app credential.
    boot: bool,
    /// The digest of the browser binding ([`BIND_COOKIE`]) `begin` saw.
    binding: Option<[u8; 32]>,
    /// The digest of its current handle (the `begin` handle, the console
    /// return handle, then the redemption token).
    handle: [u8; 32],
}

/// Pending handoffs, indexed so minting and redeeming touch only the minting
/// session's entries and the expired front of the queue, never the whole
/// table. Each handoff lives in a fixed slot (its `begin` handle's digest)
/// for its whole life; advancing it only moves its handle alias, so it keeps
/// its quota slot and its expiry entry.
/// `Debug` reports counts only: [`Handoffs::fresh`] holds raw app cookies.
#[derive(Default)]
struct Handoffs {
    by_token: HashMap<[u8; 32], Handoff>,
    /// Current handle digest -> slot.
    handles: HashMap<[u8; 32], [u8; 32]>,
    /// Each session's pending slots, oldest first (at most
    /// [`MAX_HANDOFFS_PER_SESSION`]).
    by_session: HashMap<SessionKey, VecDeque<[u8; 32]>>,
    /// Every slot in expiry order (the TTL is constant). Entries already
    /// redeemed or evicted are skipped when they reach the front.
    expiry: VecDeque<(u64, [u8; 32])>,
    /// The first-time credentials of each console session (see [`Fresh`]).
    /// Another first-time `begin` of the same console session within
    /// [`HANDOFF_TTL_SECS`] reuses the bootstrap instead of minting, so
    /// overlapping first-time handoffs in one browser all set the same
    /// bootstrap cookie, and their redemptions all set the same app cookie.
    /// Each reuse extends it by the TTL, so it outlives every handoff bound
    /// to it.
    fresh: HashMap<SessionKey, Fresh>,
    /// Browser binding digest -> the console session whose pending handoff
    /// last claimed it (see [`BIND_COOKIE`]). Bounded like `fresh`.
    claims: HashMap<[u8; 32], Claim>,
    /// The latest monotonic reading seen under the lock (see
    /// [`Handoffs::tick`]).
    mono: u64,
}

/// A pending handoff's claim on a browser binding.
#[derive(Debug)]
struct Claim {
    session: SessionKey,
    console_origin: String,
    /// When it lapses (monotonic): the last claiming handoff's deadline.
    until: u64,
}

/// One console session's first-time credentials.
struct Fresh {
    /// The browser binding ([`BIND_COOKIE`]) they were handed out under: a
    /// first-time `begin` of the same console session from a browser without
    /// one gets this same binding, so overlapping first-time handoffs of one
    /// console all set one binding cookie.
    bind: String,
    /// The bootstrap credential `begin` hands out ([`BOOT_COOKIE`]). Only a
    /// `begin` carrying a live handle of the console session can obtain it,
    /// and it authorizes nothing.
    boot: String,
    /// The app credential the first redemption bound to `boot` minted (the
    /// console step having proved the browser holds the console session);
    /// later redemptions bound to `boot` reuse it. Never handed out by
    /// `begin`.
    cred: Option<String>,
    /// When it lapses (monotonic, see [`Now`]).
    until: u64,
}

impl std::fmt::Debug for Handoffs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Handoffs")
            .field("by_token", &self.by_token.len())
            .field("handles", &self.handles.len())
            .field("by_session", &self.by_session.len())
            .field("expiry", &self.expiry.len())
            .field("fresh", &self.fresh.len())
            .field("claims", &self.claims.len())
            .field("mono", &self.mono)
            .finish()
    }
}

impl Handoffs {
    /// The monotonic time of a step that reads `mono`, taken under the lock:
    /// never earlier than any step before it, so deadlines enter the expiry
    /// queue in order even when two callers read the clock out of order.
    fn tick(&mut self, mono: u64) -> u64 {
        self.mono = self.mono.max(mono);
        self.mono
    }

    fn insert(&mut self, slot: [u8; 32], mut h: Handoff) {
        h.handle = slot;
        self.handles.insert(slot, slot);
        self.by_session
            .entry(h.session)
            .or_default()
            .push_back(slot);
        self.expiry.push_back((h.expires_at, slot));
        self.by_token.insert(slot, h);
    }

    /// Removes the handoff in `slot`.
    fn remove(&mut self, slot: &[u8; 32]) -> Option<Handoff> {
        let h = self.by_token.remove(slot)?;
        self.handles.remove(&h.handle);
        if let Some(q) = self.by_session.get_mut(&h.session) {
            q.retain(|t| t != slot);
            if q.is_empty() {
                self.by_session.remove(&h.session);
            }
        }
        Some(h)
    }

    /// The handoff whose current handle has digest `handle`.
    fn get_handle(&self, handle: &[u8; 32]) -> Option<&Handoff> {
        self.by_token.get(self.handles.get(handle)?)
    }

    /// Removes the handoff whose current handle has digest `handle`.
    fn remove_handle(&mut self, handle: &[u8; 32]) -> Option<Handoff> {
        let slot = *self.handles.get(handle)?;
        self.remove(&slot)
    }

    /// Moves the handoff's handle from `old` to `new` in O(1): its slot, and
    /// so its quota slot and expiry entry, are unchanged, so a stage change
    /// can neither let a concurrent mint exceed a cap nor reorder the expiry
    /// queue.
    fn rekey(&mut self, old: &[u8; 32], new: [u8; 32]) -> Option<&mut Handoff> {
        let slot = self.handles.remove(old)?;
        self.handles.insert(new, slot);
        let h = self.by_token.get_mut(&slot)?;
        h.handle = new;
        Some(h)
    }

    /// The credential for a first-time `begin` of console session `key`:
    /// the live one already minted for it (extended by the TTL), else
    /// `candidate`, recorded for reuse. Bounded like the handoffs: at
    /// capacity the expired entries are dropped, and when none expired
    /// `candidate` is returned unrecorded (only a later overlapping
    /// first-time handoff then loses its race, as before this cache).
    fn fresh_boot(&mut self, key: SessionKey, bind: &str, candidate: String, now: u64) -> String {
        let until = now.saturating_add(HANDOFF_TTL_SECS);
        if let Some(f) = self.fresh.get_mut(&key)
            && f.until > now
            && f.bind == bind
        {
            f.until = until;
            return f.boot.clone();
        }
        self.fresh.remove(&key);
        if self.fresh.len() >= MAX_HANDOFFS {
            self.fresh.retain(|_, f| f.until > now);
        }
        if self.fresh.len() < MAX_HANDOFFS {
            self.fresh.insert(
                key,
                Fresh {
                    bind: bind.to_string(),
                    boot: candidate.clone(),
                    cred: None,
                    until,
                },
            );
        }
        candidate
    }

    /// The app credential for a redemption of console session `key` bound
    /// to bootstrap digest `boot`: the one an earlier redemption bound to the
    /// same bootstrap minted, else `candidate`, recorded for reuse.
    fn fresh_app_credential(
        &mut self,
        key: &SessionKey,
        boot: &[u8; 32],
        candidate: String,
        now: u64,
    ) -> String {
        match self.fresh.get_mut(key) {
            Some(f) if f.until > now && digest(&f.boot) == *boot => {
                f.cred.get_or_insert(candidate).clone()
            }
            _ => candidate,
        }
    }

    /// The binding of console session `key`'s live first-time credentials.
    fn fresh_binding(&self, key: &SessionKey, now: u64) -> Option<String> {
        self.fresh
            .get(key)
            .filter(|f| f.until > now)
            .map(|f| f.bind.clone())
    }

    /// The live claim on binding `binding` by a console session other than
    /// `key` at a console origin other than `console_origin`.
    fn foreign_claim(
        &self,
        binding: &[u8; 32],
        key: &SessionKey,
        console_origin: &str,
        now: u64,
    ) -> Option<(SessionKey, String)> {
        let c = self.claims.get(binding)?;
        (c.until > now && c.session != *key && c.console_origin != console_origin)
            .then(|| (c.session, c.console_origin.clone()))
    }

    /// Records console session `key`'s claim on `binding` until `until`.
    /// At capacity the lapsed claims are dropped first; when none lapsed
    /// the claim is not recorded (`redeem`'s binding check still holds).
    fn claim(
        &mut self,
        binding: [u8; 32],
        key: SessionKey,
        console_origin: &str,
        now: u64,
        until: u64,
    ) {
        if !self.claims.contains_key(&binding) && self.claims.len() >= MAX_HANDOFFS {
            self.claims.retain(|_, c| c.until > now);
        }
        if self.claims.contains_key(&binding) || self.claims.len() < MAX_HANDOFFS {
            self.claims.insert(
                binding,
                Claim {
                    session: key,
                    console_origin: console_origin.to_string(),
                    until,
                },
            );
        }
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
    /// The digest of the browser credential holding it.
    cred: [u8; 32],
}

/// Who holds a browser credential's grants: one console session, at one
/// console origin (a credential only ever gains grants of the session it was
/// minted for, see [`AppSessions::bind_begin`]).
#[derive(Debug)]
struct Owner {
    session: SessionKey,
    console_origin: String,
    /// The browser binding digest its grants were redeemed under: it
    /// authenticates only alongside that binding (see [`BIND_COOKIE`]).
    binding: [u8; 32],
    /// How many grants it holds.
    grants: usize,
}

/// App sessions, indexed by console session so the per-session and per-app
/// budgets are enforced over that session's own (bounded) entries.
#[derive(Debug, Default)]
struct Apps {
    by_id: HashMap<[u8; 32], AppSession>,
    /// Each console session's app credentials, oldest first (at most
    /// [`MAX_APP_SESSIONS_PER_SESSION`]).
    by_session: HashMap<SessionKey, VecDeque<([u8; 32], String)>>,
    /// Credential digest -> the console session holding its grants
    /// (#3747: one browser signed in to two console hostnames).
    owners: HashMap<[u8; 32], Owner>,
}

impl Apps {
    /// Drops grant `id` from `by_id` and its credential's owner count.
    fn drop_id(&mut self, id: &[u8; 32]) -> Option<AppSession> {
        let e = self.by_id.remove(id)?;
        if let Some(o) = self.owners.get_mut(&e.cred) {
            o.grants = o.grants.saturating_sub(1);
            if o.grants == 0 {
                self.owners.remove(&e.cred);
            }
        }
        Some(e)
    }

    /// Records grant `id` of credential digest `cred` for `app`, minted from
    /// console session `session` at `console_origin`.
    fn add(
        &mut self,
        id: [u8; 32],
        cred: [u8; 32],
        session: SessionKey,
        console_origin: &str,
        binding: [u8; 32],
        app: &str,
    ) {
        // A credential only ever gains grants of one console session: `begin`
        // reuses it only for the session holding its grants, and a bootstrap
        // redemption always mints a new one.
        let o = self.owners.entry(cred).or_insert_with(|| Owner {
            session,
            console_origin: console_origin.to_string(),
            binding,
            grants: 0,
        });
        o.session = session;
        o.console_origin = console_origin.to_string();
        o.binding = binding;
        o.grants = o.grants.saturating_add(1);
        self.by_id.insert(
            id,
            AppSession {
                session,
                app: app.to_string(),
                cred,
            },
        );
        self.by_session
            .entry(session)
            .or_default()
            .push_back((id, app.to_string()));
    }

    fn remove(&mut self, id: &[u8; 32]) {
        let Some(e) = self.drop_id(id) else {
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
            self.drop_id(&id);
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
            self.drop_id(&id);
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

    /// Step 1: records a handoff for console session `session_id`, app `app`
    /// and the console at `console_origin`, and returns its `begin` handle,
    /// or `None` when the session is not live or too many are in flight.
    pub fn mint(
        &self,
        session_id: &str,
        app: &str,
        console_origin: &str,
        now: Now,
    ) -> Option<String> {
        let key = SessionKey::of(session_id);
        self.console.lookup_key_at(&key, now.wall)?;
        let token = random_token(32)?;
        let mut h = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
        // The deadline is assigned under the lock, from a reading no earlier
        // than any before it, so the expiry queue stays in deadline order.
        let mono = h.tick(now.mono);
        h.sweep(mono);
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
                .filter(|k| console.lookup_key_at(k, now.wall).is_none())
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
        h.insert(
            digest(&token),
            Handoff {
                session: key,
                app: app.to_string(),
                expires_at: mono.saturating_add(HANDOFF_TTL_SECS),
                console_origin: console_origin.to_string(),
                stage: Stage::Begun,
                browser: None,
                boot: false,
                binding: None,
                handle: [0; 32],
            },
        );
        Some(token)
    }

    /// Consumes the handoff keyed by `handle` (even on mismatch) and returns
    /// it when it is at `stage`, for `app`, unexpired and its console session
    /// is live.
    fn take(&self, handle: &str, stage: Stage, app: &str, now: Now) -> Option<Handoff> {
        let (h, mono) = {
            let mut t = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
            let mono = t.tick(now.mono);
            (t.remove_handle(&digest(handle))?, mono)
        };
        if h.stage != stage || h.expires_at <= mono || h.app != app {
            return None;
        }
        self.console.lookup_key_at(&h.session, now.wall)?;
        Some(h)
    }

    /// Advances the handoff keyed by `handle` from `from` to `to` under a
    /// fresh handle, which it returns, after `check` accepts it (and sets its
    /// fields). One lock covers the check and the re-key, and the handoff
    /// keeps its quota slot and expiry entry (see [`Handoffs::rekey`]). A
    /// handoff that fails any check is consumed.
    fn advance(
        &self,
        handle: &str,
        from: Stage,
        to: Stage,
        app: &str,
        now: Now,
        check: impl FnOnce(&mut Handoff) -> bool,
    ) -> Option<(String, String)> {
        let next = random_token(32)?;
        let old = digest(handle);
        let mut t = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
        let mono = t.tick(now.mono);
        let ok = t.get_handle(&old).is_some_and(|h| {
            h.stage == from
                && h.expires_at > mono
                && h.app == app
                && self.console.lookup_key_at(&h.session, now.wall).is_some()
        });
        let mut advanced = None;
        if ok
            && let Some(h) = t.rekey(&old, digest(&next))
            && check(h)
        {
            h.stage = to;
            advanced = Some(h.console_origin.clone());
        }
        match advanced {
            Some(origin) => Some((next, origin)),
            None => {
                t.remove_handle(&old);
                t.remove_handle(&digest(&next));
                None
            }
        }
    }

    /// Step 2 with a caller-chosen credential (tests only: production binds
    /// through [`Self::bind_begin_at`], which never trusts an unissued one).
    #[cfg(test)]
    pub(crate) fn bind_at(
        &self,
        handle: &str,
        app: &str,
        browser: &str,
        now: u64,
    ) -> Option<(String, String)> {
        let bound = digest(browser);
        self.advance(
            handle,
            Stage::Begun,
            Stage::Bound,
            app,
            Now::same(now),
            |h| {
                h.browser = Some(bound);
                h.binding = Some(digest(TEST_BINDING));
                true
            },
        )
    }

    /// [`Self::bind_begin_at`] for a browser holding no credential (tests).
    #[cfg(test)]
    pub(crate) fn bind_new_at(
        &self,
        handle: &str,
        app: &str,
        now: u64,
    ) -> Option<(String, String, String)> {
        self.bind_begin(handle, app, None, Some(TEST_BINDING), Now::same(now))
            .ok()
            .map(|b| (b.back, b.console_origin, b.cred))
    }

    /// Step 2 (app origin): binds the handoff of `begin` handle `handle` to a
    /// browser credential, and returns the console return handle, the console
    /// origin, the credential and whether it is a bootstrap credential the
    /// browser must be sent ([`BOOT_COOKIE`]).
    ///
    /// The browser's `existing` app credential is reused only when it holds a
    /// grant of the console session that started this handoff. Otherwise —
    /// none, one the gateway never issued (planted by app code on the app
    /// origin), or one issued to an earlier, revoked console session — the
    /// handoff is bound to the console session's bootstrap credential (see
    /// [`Fresh`]), which authorizes nothing: `begin` never hands out a
    /// credential carrying grants, since it has not yet verified that this
    /// browser holds the console session. One lock covers the lookup, the
    /// choice and the bind, so overlapping first-time `begin`s of one console
    /// session always get the same bootstrap.
    ///
    /// The app origin holds one credential cookie per browser, shared by
    /// every console hostname the gateway serves. When `existing` holds the
    /// grants of another live console session started at a different console
    /// origin, the handoff is refused ([`BindRefusal::OtherConsole`]):
    /// replacing the cookie would make an app frame still open in that
    /// console act as this session's account (#3747). The same refusal
    /// applies when the browser's `binding` ([`BIND_COOKIE`]) is claimed by a
    /// pending handoff of such a session, so two overlapping first-time
    /// handoffs from two console hostnames cannot both proceed in one jar.
    pub fn bind_begin(
        &self,
        handle: &str,
        app: &str,
        existing: Option<&str>,
        binding: Option<&str>,
        now: Now,
    ) -> Result<Bound, BindRefusal> {
        let fresh_bind = random_token(32).ok_or(BindRefusal::Invalid)?;
        let next = random_token(32).ok_or(BindRefusal::Invalid)?;
        let candidate = random_token(32).ok_or(BindRefusal::Invalid)?;
        let old = digest(handle);
        let mut t = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
        let mono = t.tick(now.mono);
        let found = t
            .get_handle(&old)
            .filter(|h| {
                h.stage == Stage::Begun
                    && h.expires_at > mono
                    && h.app == app
                    && self.console.lookup_key_at(&h.session, now.wall).is_some()
            })
            .map(|h| (h.session, h.console_origin.clone(), h.expires_at));
        let Some((key, console_origin, expires_at)) = found else {
            t.remove_handle(&old);
            return Err(BindRefusal::Invalid);
        };
        // A browser without a binding gets its console session's live
        // first-time one (see [`Fresh::bind`]), else a new one.
        let (binding, set_binding) = match binding {
            Some(b) => (b.to_string(), false),
            None => (t.fresh_binding(&key, mono).unwrap_or(fresh_bind), true),
        };
        let bound_to = digest(&binding);
        if let Some((other_key, other)) = t.foreign_claim(&bound_to, &key, &console_origin, mono)
            && self.console.lookup_key_at(&other_key, now.wall).is_some()
        {
            t.remove_handle(&old);
            return Err(BindRefusal::OtherConsole(other));
        }
        let owned = existing.filter(|b| self.holds_grant_of(b, &key, &bound_to));
        if owned.is_none()
            && let Some(other) =
                existing.and_then(|b| self.foreign_owner(b, &key, &console_origin, now.wall))
        {
            t.remove_handle(&old);
            return Err(BindRefusal::OtherConsole(other));
        }
        let (cred, boot) = match owned {
            Some(b) => (b.to_string(), false),
            None => (t.fresh_boot(key, &binding, candidate, mono), true),
        };
        let until = t
            .claims
            .get(&bound_to)
            .filter(|c| c.session == key && c.until > mono)
            .map_or(expires_at, |c| c.until.max(expires_at));
        t.claim(bound_to, key, &console_origin, mono, until);
        let h = t.rekey(&old, digest(&next)).ok_or(BindRefusal::Invalid)?;
        h.browser = Some(digest(&cred));
        h.boot = boot;
        h.binding = Some(bound_to);
        h.stage = Stage::Bound;
        let origin = h.console_origin.clone();
        Ok(Bound {
            back: next,
            console_origin: origin,
            cred,
            boot,
            set_binding: set_binding.then_some(binding),
        })
    }

    /// The console origin of the live console session other than `key`, at a
    /// console origin other than `console_origin`, that holds browser
    /// credential `browser`'s grants. Lock order: handoffs, then sessions.
    fn foreign_owner(
        &self,
        browser: &str,
        key: &SessionKey,
        console_origin: &str,
        wall: u64,
    ) -> Option<String> {
        let s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let o = s.owners.get(&digest(browser))?;
        (o.session != *key
            && o.console_origin != console_origin
            && self.console.lookup_key_at(&o.session, wall).is_some())
        .then(|| o.console_origin.clone())
    }

    /// Whether browser credential `browser` holds a grant of console session
    /// `key` (bounded by [`MAX_APP_SESSIONS_PER_SESSION`]). Lock order:
    /// handoffs, then sessions.
    /// Only a credential granted under browser binding `binding` counts.
    fn holds_grant_of(&self, browser: &str, key: &SessionKey, binding: &[u8; 32]) -> bool {
        let s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if s.owners
            .get(&digest(browser))
            .is_none_or(|o| o.binding != *binding)
        {
            return false;
        }
        s.by_session
            .get(key)
            .is_some_and(|q| q.iter().any(|(d, a)| *d == grant_key(browser, a)))
    }

    /// Step 3 (console origin): mints the redemption token for return handle
    /// `handle`, only for the console session that started the handoff.
    pub fn issue(&self, handle: &str, session_id: &str, app: &str, now: Now) -> Option<String> {
        let key = SessionKey::of(session_id);
        self.advance(handle, Stage::Bound, Stage::Issued, app, now, |h| {
            h.session == key
        })
        .map(|(token, _)| token)
    }

    /// [`Self::redeem_with_at`] for a browser presenting `browser` as both
    /// its app and its bootstrap credential (tests).
    #[cfg(test)]
    pub(crate) fn redeem_at(&self, token: &str, app: &str, browser: &str, now: u64) -> Option<()> {
        self.redeem_with(
            token,
            app,
            Some(browser),
            Some(browser),
            Some(TEST_BINDING),
            Now::same(now),
        )
        .map(|_| ())
    }

    /// Redeems `token` for app `app` from the browser presenting app
    /// credential `existing` and bootstrap credential `boot`: consumes it
    /// (even on mismatch) and records the grant for `app`. A handoff bound
    /// to `existing` grants it; one bound to `boot` grants an app credential
    /// minted now (shared by every redemption bound to the same bootstrap),
    /// which the browser must be sent. Returns the credential granted and
    /// whether it is new, or `None` when the token is unknown, expired, for
    /// another app, bound to another browser or another browser binding
    /// ([`BIND_COOKIE`]), or its console session has ended. A bootstrap
    /// redemption is also refused while the browser's `existing` credential
    /// holds the grants of another live console session at another console
    /// origin: setting a new credential would switch that console's open app
    /// frame to this account (#3747).
    pub fn redeem_with(
        &self,
        token: &str,
        app: &str,
        existing: Option<&str>,
        boot: Option<&str>,
        binding: Option<&str>,
        now: Now,
    ) -> Option<(String, bool)> {
        let candidate = random_token(32)?;
        let handoff = self.take(token, Stage::Issued, app, now)?;
        let bound = handoff.browser?;
        let presented = if handoff.boot { boot } else { existing }?;
        if bound != digest(presented) {
            return None;
        }
        let bound_to = digest(binding?);
        if handoff.binding != Some(bound_to) {
            return None;
        }
        let key = handoff.session;
        self.console.lookup_key_at(&key, now.wall)?;
        if handoff.boot
            && existing.is_some_and(|e| {
                self.foreign_owner(e, &key, &handoff.console_origin, now.wall)
                    .is_some()
            })
        {
            return None;
        }
        let (cred, set) = if handoff.boot {
            let mut t = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
            let mono = t.tick(now.mono);
            (t.fresh_app_credential(&key, &bound, candidate, mono), true)
        } else {
            (presented.to_string(), false)
        };
        let d = grant_key(&cred, app);
        let mut s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        // A re-redemption replaces this browser's grant for `app`.
        s.remove(&d);
        s.make_room(&key, app);
        if s.by_id.len() >= MAX_APP_SESSIONS {
            // Only reachable when more console sessions hold credentials
            // than can be live: drop those of ended sessions (one liveness
            // check per console session, not per credential).
            let console = &self.console;
            let dead: Vec<SessionKey> = s
                .by_session
                .keys()
                .filter(|k| console.lookup_key_at(k, now.wall).is_none())
                .copied()
                .collect();
            for k in &dead {
                s.remove_session(k);
            }
            if s.by_id.len() >= MAX_APP_SESSIONS {
                return None;
            }
        }
        s.add(
            d,
            digest(&cred),
            key,
            &handoff.console_origin,
            bound_to,
            app,
        );
        drop(s);
        Some((cred, set))
    }

    /// The principal and console session key of app session `id` for app
    /// `app`, or `None` when unknown, for another app, or its console session
    /// has ended (the entry is then dropped).
    pub fn lookup_at(&self, id: &str, app: &str, now: u64) -> Option<(Principal, SessionKey)> {
        let d = grant_key(id, app);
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

    /// The app session behind the request's [`APP_COOKIE`] for `app`: the
    /// grant of its browser credential for `app`. Only the `__Host-` cookie is
    /// read (a sibling host cannot plant it; [`LEGACY_APP_COOKIE`] never
    /// authenticates). A request carrying more than one distinct value is
    /// still ambiguous and none is used, so the credential chosen here is the
    /// one every other reader (the gate and the revocation handle) resolves.
    ///
    /// The credential authenticates only alongside the request's one
    /// [`BIND_COOKIE`] it was granted under (#3747).
    pub fn lookup_request(
        &self,
        headers: &HeaderMap,
        app: &str,
    ) -> Option<(Principal, SessionKey)> {
        let id = single_app_cookie(headers)?;
        let binding = digest(single_bind_cookie(headers)?);
        {
            let s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if s.owners.get(&digest(id))?.binding != binding {
                return None;
            }
        }
        self.lookup(id, app)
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

    /// [`Self::mint`] with wall and elapsed time both at `now` (tests).
    #[cfg(test)]
    pub(crate) fn mint_at(
        &self,
        session_id: &str,
        app: &str,
        console_origin: &str,
        now: u64,
    ) -> Option<String> {
        self.mint(session_id, app, console_origin, Now::same(now))
    }

    /// [`Self::bind_begin`] with both clocks at `now` (tests).
    #[cfg(test)]
    pub(crate) fn bind_begin_at(
        &self,
        handle: &str,
        app: &str,
        existing: Option<&str>,
        now: u64,
    ) -> Option<(String, String, String, bool)> {
        self.bind_begin(handle, app, existing, Some(TEST_BINDING), Now::same(now))
            .ok()
            .map(|b| (b.back, b.console_origin, b.cred, b.boot))
    }

    /// [`Self::issue`] with both clocks at `now` (tests).
    #[cfg(test)]
    pub(crate) fn issue_at(
        &self,
        handle: &str,
        session_id: &str,
        app: &str,
        now: u64,
    ) -> Option<String> {
        self.issue(handle, session_id, app, Now::same(now))
    }

    /// Pending handoffs and app sessions (tests).
    #[cfg(test)]
    fn sizes(&self) -> (usize, usize) {
        let h = self.handoffs.lock().unwrap_or_else(|e| e.into_inner());
        let s = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        (h.by_token.len(), s.by_id.len())
    }
}

/// The browser binding the test-only helpers bind and redeem under.
#[cfg(test)]
pub(crate) const TEST_BINDING: &str = "test-browser-binding";

/// What `begin` bound a handoff to (see [`AppSessions::bind_begin`]).
#[derive(Debug, PartialEq, Eq)]
pub struct Bound {
    /// The console return handle.
    pub back: String,
    /// The console origin to return to.
    pub console_origin: String,
    /// The credential bound.
    pub cred: String,
    /// Whether `cred` is a bootstrap credential to send ([`BOOT_COOKIE`]).
    pub boot: bool,
    /// The browser binding to send ([`BIND_COOKIE`]), when it had none.
    pub set_binding: Option<String>,
}

/// Why `begin` refused to bind a handoff (see [`AppSessions::bind_begin`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindRefusal {
    /// Unknown, expired, for another app, or its console session ended.
    Invalid,
    /// The browser's app credential belongs to a live console session at
    /// this other console origin.
    OtherConsole(String),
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
        let (principal, key) = self.sessions.lookup_request(req.headers, app)?;
        // Admit only under the session the login layer captured as this
        // request's revocation handle. The grant is mutable (a concurrent
        // handoff may rebind it), so a lookup here that resolves to any other
        // session — or a request with no captured handle — abstains: the
        // connection's principal and its revocation handle always name the
        // same session, and console logout always closes it.
        if req.pinned_session != Some(key) {
            return None;
        }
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
    /// The step's one-time handle (`begin`, or the console return).
    #[serde(default)]
    h: Option<String>,
    #[serde(default)]
    next: Option<String>,
}

/// The redemption form body: the token travels only here, never in a URL.
#[derive(Debug, Default, Deserialize)]
struct RedeemForm {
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
const TARGETED_CACHE_HEADERS: [&str; 6] = [
    "cdn-cache-control",
    // NGINX's proxy cache honours it in preference to `Cache-Control`.
    "x-accel-expires",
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

/// `GET {HANDOFF_PREFIX}{name}` on the console origin. Without `h` (step 1):
/// records a handoff for the signed-in user and sends the browser to the app
/// origin's `begin`. With `h` (step 3, back from `begin`): mints the token
/// for the same console session and answers with a page that `POST`s it to
/// the app origin's `redeem`.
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
    let sid = cookie_value(&headers, SESSION_COOKIE);
    if let Some(back) = q.h.as_deref() {
        // Step 3. No provenance check: the redirect chain through the app
        // origin makes this `same-site`, and the handle (known only to the
        // browser that ran `begin`) plus the starting console session are
        // what is checked.
        let Some(token) = sid.and_then(|sid| apps.issue(back, sid, &name, Now::current())) else {
            return refused(StatusCode::UNAUTHORIZED, "invalid or expired handoff");
        };
        return redeem_form(&apps.origin.origin, &name, &token, &next);
    }
    let Some(console_origin) = host.and_then(super::console_login::origin_of_host) else {
        return refused(StatusCode::BAD_REQUEST, "invalid host");
    };
    if !console_provenance(&headers, &console_origin) {
        // Started from another site (a sibling same-site host included): mint
        // nothing, ask the user to continue from a console-origin page.
        return confirm_page(&format!(
            "{HANDOFF_PREFIX}{name}?next={}",
            super::console_login::query_encode(&next)
        ));
    }
    let Some(handle) = sid.and_then(|sid| apps.mint(sid, &name, &console_origin, Now::current()))
    else {
        return sign_in_page(&name, &next);
    };
    see_other(&format!(
        "{}{HANDOFF_PREFIX}{name}/begin?h={}&next={}",
        apps.origin.origin,
        super::console_login::query_encode(&handle),
        super::console_login::query_encode(&next)
    ))
}

/// `GET {HANDOFF_PREFIX}{name}/begin` on the app origin (step 2): binds the
/// handoff to this browser's credential ([`APP_COOKIE`] when it holds a grant
/// of the console session, else the bootstrap [`BOOT_COOKIE`], set here) and sends the browser back to the console with a new one-time handle.
async fn handoff_begin(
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
    // Reuse the browser's credential, so its grants for other apps (and
    // its other handoffs in flight) stay valid. A browser without one of
    // this console session gets the session's bootstrap credential (see
    // `Handoffs::fresh`), which authorizes nothing until `redeem`, so
    // overlapping first-time handoffs never change its cookie mid-flight.
    let existing = single_app_cookie(&headers);
    // The browser's stable binding (see [`BIND_COOKIE`]); a browser without
    // one (or with several distinct ones) is given one here.
    let binding = single_bind_cookie(&headers);
    let bound = match q.h.as_deref() {
        Some(h) => apps.bind_begin(h, &name, existing, binding, Now::current()),
        None => Err(BindRefusal::Invalid),
    };
    let Bound {
        back,
        console_origin: console,
        cred: browser,
        boot,
        set_binding,
    } = match bound {
        Ok(b) => b,
        Err(BindRefusal::Invalid) => {
            return refused(StatusCode::UNAUTHORIZED, "invalid or expired handoff");
        }
        Err(BindRefusal::OtherConsole(other)) => return other_console_page(&other),
    };
    let next = sanitize_next(&name, q.next.as_deref());
    let mut resp = see_other(&format!(
        "{console}{HANDOFF_PREFIX}{name}?h={}&next={}",
        super::console_login::query_encode(&back),
        super::console_login::query_encode(&next)
    ));
    if let Some(binding) = set_binding
        && let Ok(v) = HeaderValue::from_str(&bind_cookie(&binding))
    {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    if boot && let Ok(v) = HeaderValue::from_str(&boot_cookie(&browser)) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    resp
}

/// `POST {HANDOFF_PREFIX}{name}/redeem` on the app origin: redeems the token
/// (form body) when this browser presents the credential it was bound to,
/// records the grant server-side and lands on the app.
async fn handoff_redeem(
    State(apps): State<Arc<AppSessions>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    axum::Form(f): axum::Form<RedeemForm>,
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
    let Some(token) = f.token.as_deref() else {
        return refused(StatusCode::UNAUTHORIZED, "missing handoff token");
    };
    // The grant is server-side, so concurrent redemptions for different
    // apps cannot overwrite each other. A handoff bound to a bootstrap
    // credential gets its app credential only here, after the console step:
    // every redemption bound to the same bootstrap gets the same one, so
    // overlapping first-time handoffs write the same cookie. Without a
    // credential the token is still consumed.
    let Some((cred, set)) = apps.redeem_with(
        token,
        &name,
        single_app_cookie(&headers),
        single_cookie(&headers, BOOT_COOKIE),
        single_bind_cookie(&headers),
        Now::current(),
    ) else {
        return refused(StatusCode::UNAUTHORIZED, "invalid or expired handoff token");
    };
    let mut resp = landing_page(&sanitize_next(&name, f.next.as_deref()));
    if set && let Ok(v) = HeaderValue::from_str(&app_cookie(&cred)) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    resp
}

/// The script of [`redeem_form`], allowed by its CSP hash.
///
/// The browser keeps a bookmarked deep link's fragment (`#/route`) across the
/// handoff redirects, but a form `POST` drops it, so it is appended to `next`
/// when `next` carries none (the landing page keeps it).
const REDEEM_SCRIPT: &str = "var f=document.forms[0];\
if(location.hash&&f.next.value.indexOf('#')<0)f.next.value+=location.hash;f.submit()";

/// The console-origin page (step 3) that `POST`s the token to the app
/// origin's `redeem`, so it never appears in a URL. Submits itself (the
/// button is the no-script fallback); its CSP allows only its own script and
/// a form action on the app origin.
fn redeem_form(app_origin: &str, name: &str, token: &str, next: &str) -> Response {
    use base64::Engine as _;
    let action = html_escape(&format!("{app_origin}{HANDOFF_PREFIX}{name}/redeem"));
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\">\
         <form method=\"post\" action=\"{action}\">\
         <input type=\"hidden\" name=\"token\" value=\"{}\">\
         <input type=\"hidden\" name=\"next\" value=\"{}\">\
         <button type=\"submit\">Continue</button></form>\
         <script>{REDEEM_SCRIPT}</script>",
        html_escape(token),
        html_escape(next)
    );
    let hash =
        base64::engine::general_purpose::STANDARD.encode(Sha256::digest(REDEEM_SCRIPT.as_bytes()));
    let csp = format!(
        "default-src 'none'; script-src 'sha256-{hash}'; form-action {app_origin}; \
         base-uri 'none'; frame-ancestors 'self'"
    );
    let mut resp = (StatusCode::OK, body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    if let Ok(v) = HeaderValue::from_str(&csp) {
        h.insert(header::CONTENT_SECURITY_POLICY, v);
    }
    h.insert(
        header::X_FRAME_OPTIONS,
        HeaderValue::from_static("SAMEORIGIN"),
    );
    no_store(resp)
}

/// Whether an app-session request comes from the app origin itself. An
/// `Origin` must be the configured app origin exactly (scheme included);
/// `Sec-Fetch-Site` must be `same-origin` or `none`. With neither (a browser
/// without Fetch Metadata), a `Referer` whose origin is the app origin is
/// required: the cookie alone is no provenance. Fails closed on any
/// unreadable header.
fn app_provenance(headers: &HeaderMap, app_origin: &str) -> bool {
    let site = headers
        .get("sec-fetch-site")
        .map(|v| v.to_str().map(str::trim));
    if let Some(o) = headers.get(header::ORIGIN) {
        // A same-origin form POST under `Referrer-Policy: no-referrer` sends
        // `Origin: null`; only Fetch Metadata saying `same-origin` admits it.
        if o.to_str().is_ok_and(|o| o.trim() == "null") {
            return matches!(site, Some(Ok("same-origin")));
        }
        return o.to_str().is_ok_and(|o| {
            let o = canonical_origin(o.trim().trim_end_matches('/'));
            o.is_some() && o == canonical_origin(app_origin)
        });
    }
    if let Some(site) = site {
        return matches!(site, Ok("same-origin" | "none"));
    }
    headers
        .get(header::REFERER)
        .and_then(|r| r.to_str().ok())
        .is_some_and(|r| same_origin_url(r, app_origin))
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
/// value (`same-site`, `cross-site`, unknown) is refused. Without the header
/// (a browser too old to send it), only a `Referer` on the console origin
/// proves provenance: a sibling page can suppress its own referrer, so a
/// missing one gets the confirmation page. The console's app frame and the
/// confirmation link send a same-origin referrer for exactly this case.
fn console_provenance(headers: &HeaderMap, console_origin: &str) -> bool {
    match headers.get("sec-fetch-site") {
        None => headers
            .get(header::REFERER)
            .is_some_and(|r| r.to_str().is_ok_and(|r| same_origin_url(r, console_origin))),
        Some(v) => matches!(v.to_str(), Ok("same-origin" | "none")),
    }
}

/// Whether URL `url` is on origin `origin` (`scheme://host[:port]`).
/// Both are compared as parsed HTTP(S) origins, so a default port written on
/// one side only (`https://h:443` vs `https://h`) still matches.
fn same_origin_url(url: &str, origin: &str) -> bool {
    let end = url
        .find("://")
        .map(|i| i + 3)
        .and_then(|i| url[i..].find(['/', '?', '#']).map(|j| i + j))
        .unwrap_or(url.len());
    match (canonical_origin(&url[..end]), canonical_origin(origin)) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

/// `scheme://host[:port]` lowercased, with the scheme's default port removed;
/// `None` unless it is a bare HTTP(S) origin (no userinfo, path or query).
fn canonical_origin(origin: &str) -> Option<String> {
    let (scheme, authority) = origin.trim().split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    let default = match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        _ => return None,
    };
    if authority.contains(['@', '/', '?', '#']) {
        return None;
    }
    let a: axum::http::uri::Authority = authority.parse().ok()?;
    let host = a.host().to_ascii_lowercase();
    Some(match a.port_u16() {
        Some(p) if p != default => format!("{scheme}://{host}:{p}"),
        _ => format!("{scheme}://{host}"),
    })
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
    // The Continue link is same-origin: send its referrer (to the console
    // origin only), so a browser without Fetch Metadata still proves
    // provenance on the click instead of looping back to this page.
    let mut resp = no_store(resp);
    resp.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    resp
}

/// The handoff's answer without a live console session. It runs inside the
/// console's app frame, and the login page refuses framing, so instead of a
/// redirect there it is a console-origin page (frameable by the console only)
/// whose link opens sign-in in a new tab (the console's app-frame sandbox
/// allows popups but not top-level navigation) and returns to the console's
/// app view of `name`, carrying the validated landing path `next` (see
/// [`signed_out_return`]).
fn sign_in_page(name: &str, next: &str) -> Response {
    use base64::Engine as _;
    let login_path = super::console_login::LOGIN_PATH;
    let login = format!(
        "{login_path}?return={}",
        super::console_login::query_encode(&signed_out_return(name, next))
    );
    let script = sign_in_script();
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\">\
         <p>Sign in to the console to open this app.</p>\
         <a href=\"{}\" data-login=\"{}\" data-base=\"{}\" data-next=\"{}\" \
         target=\"_blank\" rel=\"noopener noreferrer\">Sign in</a>\
         <script>{script}</script>",
        html_escape(&login),
        html_escape(login_path),
        html_escape(&format!("/console/apps/{name}")),
        html_escape(&sanitize_next(name, Some(next))),
    );
    let hash = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(script.as_bytes()));
    let csp = format!(
        "default-src 'none'; script-src 'sha256-{hash}'; base-uri 'none'; \
         form-action 'none'; frame-ancestors 'self'"
    );
    let mut resp = (StatusCode::UNAUTHORIZED, body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    if let Ok(v) = HeaderValue::from_str(&csp) {
        h.insert(header::CONTENT_SECURITY_POLICY, v);
    }
    h.insert(
        header::X_FRAME_OPTIONS,
        HeaderValue::from_static("SAMEORIGIN"),
    );
    no_store(resp)
}

/// The script of [`sign_in_page`], allowed by its CSP hash. A bookmarked
/// deep link's fragment (`#/route`) never reaches the server, so the page
/// appends the frame's `location.hash` to the validated landing path
/// (`data-next`) and rebuilds the sign-in link, within the same return-size
/// budget as [`signed_out_return`] (#3747). The console re-confines the
/// result (`appLandingSrc`) and the login route re-checks the return path.
fn sign_in_script() -> String {
    format!(
        "var a=document.links[0],h=location.hash,n=a.getAttribute('data-next');\
         if(h&&n&&n.indexOf('#')<0){{var r=a.getAttribute('data-base')+'?next='+\
         encodeURIComponent(n+h);if(r.length<={})a.href=a.getAttribute('data-login')+\
         '?return='+encodeURIComponent(r)}}",
        super::console_login::MAX_RETURN_LEN
    )
}

/// `begin`'s answer when this browser's app-origin credential belongs to a
/// live console session at console origin `other` (see
/// [`AppSessions::bind_begin`]): apps open from one console hostname per
/// browser at a time, so the user is asked to sign out there first.
fn other_console_page(other: &str) -> Response {
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\">\
         <p>This browser already has apps open from the console at {}. \
         Sign out of that console, or open the app from it.</p>",
        html_escape(other)
    );
    let mut resp = (StatusCode::CONFLICT, body).into_response();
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

/// The console return path after a signed-out handoff of app `name` to
/// landing path `next`: the SPA's app view (`/console/apps/{name}`), with
/// `next` (re-confined by [`sanitize_next`]) in its `next` query parameter
/// when it is not the app root, so a bookmarked deep link lands where it
/// pointed (#3747). The result still passes the generic login-return check
/// ([`super::console_login::sanitize_return`]), which keeps auth and proxy
/// paths out of the return path itself.
pub fn signed_out_return(name: &str, next: &str) -> String {
    let base = format!("/console/apps/{name}");
    let next = sanitize_next(name, Some(next));
    let ret = if next == format!("{APP_VIEW_PREFIX}{name}/") {
        base
    } else {
        // Every byte outside the unreserved set is escaped (`/` too), so
        // `next` can carry neither `//` nor a query or fragment delimiter
        // into the return path.
        let mut enc = String::with_capacity(next.len());
        for b in next.bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
                enc.push(char::from(b));
            } else {
                enc.push_str(&format!("%{b:02X}"));
            }
        }
        let deep = format!("{base}?next={enc}");
        // Percent-encoding can triple `next`'s length past the login return
        // budget; then keep the app selected rather than let
        // `sanitize_return` fall back to the default console route.
        if deep.len() <= super::console_login::MAX_RETURN_LEN {
            deep
        } else {
            base
        }
    };
    super::console_login::sanitize_return(Some(&ret))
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

/// The method handoff route `path` is served for (`{HANDOFF_PREFIX}{name}`
/// and `…/{name}/begin`: `GET`; `…/{name}/redeem`: `POST`), or `None` when
/// `path` is not a handoff route (any other path under the prefix is not
/// served).
pub fn handoff_route_method(path: &str) -> Option<axum::http::Method> {
    let rest = path.strip_prefix(HANDOFF_PREFIX)?;
    let (name, method) = if let Some(n) = rest.strip_suffix("/redeem") {
        (n, axum::http::Method::POST)
    } else {
        (
            rest.strip_suffix("/begin").unwrap_or(rest),
            axum::http::Method::GET,
        )
    };
    (!name.is_empty() && !name.contains('/')).then_some(method)
}

/// Whether `path` is one of the handoff routes (see [`handoff_route_method`]).
pub fn is_handoff_route(path: &str) -> bool {
    handoff_route_method(path).is_some()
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
    use axum::routing::{get, post};
    axum::Router::new()
        .route(&format!("{HANDOFF_PREFIX}{{name}}"), get(handoff_start))
        .route(
            &format!("{HANDOFF_PREFIX}{{name}}/begin"),
            get(handoff_begin),
        )
        .route(
            &format!("{HANDOFF_PREFIX}{{name}}/redeem"),
            post(handoff_redeem),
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
///   clients (no `Sec-Fetch-Site`/`-Dest` header and no session cookie) pass.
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
    // Each handoff route has exactly one method: axum would answer `HEAD`
    // with the `GET` handler, so a link checker's `HEAD` would consume a
    // single-use handle before the browser follows it.
    if let Some(m) = handoff_route_method(&path)
        && req.method() != m
    {
        let mut resp = refused(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        if let Ok(v) = HeaderValue::from_str(m.as_str()) {
            resp.headers_mut().insert(header::ALLOW, v);
        }
        return resp;
    }
    // The app hostname is reserved on every port (review #3371): browsers
    // share cookies across ports, so the app host on another port must never
    // fall through to the console.
    if !apps.origin.matches(req.headers(), authority.as_deref())
        && req
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .or(authority.as_deref())
            .is_some_and(|h| apps.origin.same_host(h))
    {
        return refused(
            StatusCode::MISDIRECTED_REQUEST,
            "the app origin is only served on its configured authority",
        );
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
    // `Sec-Fetch-Site`/`-Dest`, no session cookie, e.g. a CLI with a bearer token) keeps
    // calling the app's API through the console origin unchanged.
    // `Sec-Fetch-Mode` alone is not a browser signal: server-side runtimes
    // (Node.js `fetch`) send it too, and only browsers send `Sec-Fetch-Site`
    // and `Sec-Fetch-Dest` together with it.
    let browser = req.headers().contains_key("sec-fetch-site")
        || req.headers().contains_key("sec-fetch-dest")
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
        // This hop stays on the console origin, so it keeps a same-origin
        // referrer: the handoff reads it as provenance when the browser sends
        // no Fetch Metadata. Cross-host redirects keep `no-referrer`.
        let mut resp = see_other(&format!(
            "{HANDOFF_PREFIX}{name}?next={}",
            super::console_login::query_encode(&target)
        ));
        resp.headers_mut().insert(
            header::REFERRER_POLICY,
            HeaderValue::from_static("same-origin"),
        );
        return resp;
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
