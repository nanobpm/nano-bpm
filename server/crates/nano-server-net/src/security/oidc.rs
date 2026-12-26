//! The `oidc` provider: JWT bearer tokens from one or more OpenID Connect
//! issuers (`[[security.oidc]]`, epic #2533 phase 3).
//!
//! - **Issuer selection.** The token's (unverified) `iss` picks the configured
//!   issuer. A bearer that is not a JWT, or a JWT from an issuer that is not
//!   configured, is not this provider's credential: `None`, so the next
//!   provider in the chain is asked. A JWT from a configured issuer that fails
//!   validation is rejected (`Some(Err)`), with no fall-through.
//! - **Keys.** The issuer's JWKS is found through
//!   `<issuer>/.well-known/openid-configuration` (or `jwks-uri`), merged with
//!   `additional-jwks-uris`, and cached. A token whose `kid` is not in the
//!   cache triggers exactly one refetch, rate limited per issuer to one every
//!   [`REFETCH_MIN_INTERVAL`]; each fetch is bounded by [`FETCH_TIMEOUT`].
//! - **Validation.** Signature, `exp`/`nbf` (with [`LEEWAY_SECS`] leeway;
//!   a present `nbf` that is not a non-negative number is malformed),
//!   `iss`, and `aud` (when `audiences` is set). Only asymmetric algorithms
//!   (RS*, PS*, ES*, EdDSA) are accepted; `none` and HS* are rejected.
//! - **Mapping.** `client-id-claim` (default `azp`) present -> a
//!   [`PrincipalKind::Client`] with that id, unless `prefer-username-claim` is
//!   true and `username-claim` (default `sub`) is present, which yields a
//!   [`PrincipalKind::User`]. Without a client id the username claim yields a
//!   user. `groups-claim` (string or array) fills the groups; every claim is
//!   carried in [`Principal::claims`].
//!
//! Tokens are never logged; fetch failures log the issuer name and error only.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::jwk::{Jwk, JwkSet, KeyAlgorithm};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};

use super::config::OidcIssuerSection;
use super::{
    AuthError, AuthFailureReason, AuthProvider, ConfigError, Principal, PrincipalKind,
    RequestParts, WatchedFileFactory,
};

pub const NAME: &str = "oidc";

/// Clock-skew leeway for `exp` / `nbf`.
pub const LEEWAY_SECS: u64 = 30;
/// Minimum spacing of unknown-`kid` refetches per issuer.
pub const REFETCH_MIN_INTERVAL: Duration = Duration::from_secs(10);
/// A cached JWKS older than this is refreshed on next use.
pub const CACHE_TTL: Duration = Duration::from_secs(3600);
/// How long past [`CACHE_TTL`] cached keys are still trusted while refreshes
/// fail. Beyond it the issuer is `Unavailable`: a revoked key must not stay
/// trusted for the whole length of an IdP outage.
pub const STALE_KEY_GRACE: Duration = Duration::from_secs(3600);
/// Bound on each HTTP request of a discovery + JWKS fetch.
pub const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

const DEFAULT_CLIENT_ID_CLAIM: &str = "azp";
const DEFAULT_USERNAME_CLAIM: &str = "sub";

/// Where an issuer's keys come from (HTTP in production, fixed in tests).
pub trait JwksSource: Send + Sync {
    /// Fetches the issuer's current key set.
    fn fetch(&self) -> Result<JwkSet, String>;
}

/// The HTTP source: discovery document (unless `jwks-uri` is set), then
/// every JWKS URI, merged.
#[derive(Debug)]
struct HttpJwksSource {
    issuer: String,
    jwks_uri: Option<String>,
    additional: Vec<String>,
}

impl HttpJwksSource {
    async fn fetch_async(&self) -> Result<JwkSet, String> {
        let client = nano_tls::reqwest_client_builder()
            .timeout(FETCH_TIMEOUT)
            .no_proxy()
            // A redirect may not downgrade to a non-HTTPS (non-loopback) URL.
            .redirect(reqwest::redirect::Policy::custom(|a| {
                if a.previous().len() >= 5 {
                    a.error("too many redirects")
                } else if url_is_secure(a.url().as_str()) {
                    a.follow()
                } else {
                    a.error("redirect to a non-HTTPS URL")
                }
            }))
            .build()
            .map_err(|e| format!("http client: {e}"))?;
        let primary = match &self.jwks_uri {
            Some(u) => u.clone(),
            None => {
                let url = format!(
                    "{}/.well-known/openid-configuration",
                    self.issuer.trim_end_matches('/')
                );
                let doc: serde_json::Value = client
                    .get(&url)
                    .send()
                    .await
                    .and_then(|r| r.error_for_status())
                    .map_err(|e| fetch_err("discovery", &url, e))?
                    .json()
                    .await
                    .map_err(|e| fetch_err("discovery", &url, e))?;
                jwks_uri_from_discovery(&doc, &self.issuer)
                    .map_err(|e| format!("discovery {}: {e}", redact_url(&url)))?
            }
        };
        let mut keys = Vec::new();
        for uri in std::iter::once(&primary).chain(self.additional.iter()) {
            if !url_is_secure(uri) {
                return Err(format!("jwks {}: not an HTTPS URL", redact_url(uri)));
            }
            let doc: serde_json::Value = client
                .get(uri)
                .send()
                .await
                .and_then(|r| r.error_for_status())
                .map_err(|e| fetch_err("jwks", uri, e))?
                .json()
                .await
                .map_err(|e| fetch_err("jwks", uri, e))?;
            keys.extend(parse_jwks(&doc).map_err(|e| format!("jwks {}: {e}", redact_url(uri)))?);
        }
        Ok(JwkSet { keys })
    }
}

impl JwksSource for HttpJwksSource {
    fn fetch(&self) -> Result<JwkSet, String> {
        // `authenticate` is synchronous and may run on any runtime flavour, so
        // the fetch runs on its own thread with a private current-thread
        // runtime, bounded by the client timeout. The caller
        // ([`Issuer::key_for`]) already marks the whole lock + fetch section
        // as blocking for the tokio scheduler.
        std::thread::scope(|s| {
            s.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| format!("runtime: {e}"))?;
                rt.block_on(self.fetch_async())
            })
            .join()
            .unwrap_or_else(|_| Err("jwks fetch thread panicked".to_string()))
        })
    }
}

/// The `jwks_uri` of a discovery document, trusted only when the document's
/// `issuer` is exactly the configured issuer (OIDC Discovery 1.0 §4.3): a
/// redirected or misrouted discovery must not plant another tenant's keys.
fn jwks_uri_from_discovery(doc: &serde_json::Value, issuer: &str) -> Result<String, String> {
    match doc.get("issuer").and_then(|v| v.as_str()) {
        Some(i) if i == issuer => {}
        Some(i) => {
            return Err(format!(
                "issuer `{}` does not match `{}`",
                redact_url(i),
                redact_url(issuer)
            ));
        }
        None => return Err("no issuer".to_string()),
    }
    doc.get("jwks_uri")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .ok_or_else(|| "no jwks_uri".to_string())
}

/// `false` when the key's own `use` / `key_ops` metadata rules out
/// signature verification (RFC 7517 §4.2, §4.3). Absent metadata allows it.
fn jwk_allows_verify(jwk: &Jwk) -> bool {
    use jsonwebtoken::jwk::{KeyOperations, PublicKeyUse};
    let use_ok = match &jwk.common.public_key_use {
        None | Some(PublicKeyUse::Signature) => true,
        Some(_) => false,
    };
    let ops_ok = match &jwk.common.key_operations {
        None => true,
        Some(ops) => ops.iter().any(|o| matches!(o, KeyOperations::Verify)),
    };
    use_ok && ops_ok
}

/// `nbf` check that does not skip values the library cannot parse as `u64`:
/// absent passes; a finite non-negative number (fractions allowed) must not
/// be later than `now + leeway`; any other shape is malformed.
fn check_nbf(claims: &Claims, now: u64) -> Result<(), AuthFailureReason> {
    let Some(v) = claims.get("nbf") else {
        return Ok(());
    };
    let Some(n) = v
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0 && *n <= u64::MAX as f64)
    else {
        return Err(AuthFailureReason::Malformed);
    };
    if n > now.saturating_add(LEEWAY_SECS) as f64 {
        return Err(AuthFailureReason::Expired);
    }
    Ok(())
}

/// `url` for diagnostics: scheme, host, port and path only. Userinfo, query
/// and fragment may carry credentials and are dropped, so fetch errors (which
/// are logged) never leak them. Every URL in an error goes through here.
pub(crate) fn redact_url(url: &str) -> String {
    let Ok(mut u) = reqwest::Url::parse(url) else {
        return "<invalid url>".to_string();
    };
    // Setting userinfo fails only for cannot-be-a-base URLs, which carry none.
    let _ = u.set_username("");
    let _ = u.set_password(None);
    u.set_query(None);
    u.set_fragment(None);
    u.to_string()
}

/// A fetch error for `url`: the reqwest error is stripped of its own (unredacted)
/// URL, and the context URL is redacted.
fn fetch_err(what: &str, url: &str, e: reqwest::Error) -> String {
    format!("{what} {}: {}", redact_url(url), e.without_url())
}

/// `true` for an `https` URL, or an `http` URL on a loopback host (local test
/// IdPs only). Anything else could let a network attacker swap the keys.
pub(crate) fn url_is_secure(url: &str) -> bool {
    let Ok(u) = reqwest::Url::parse(url) else {
        return false;
    };
    match u.scheme() {
        "https" => true,
        "http" => u.host_str().is_some_and(|h| {
            let h = h.trim_start_matches('[').trim_end_matches(']');
            h.eq_ignore_ascii_case("localhost")
                || h.parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        }),
        _ => false,
    }
}

/// Runs `f`, which may block (a mutex wait or an HTTP fetch). On a
/// multi-thread tokio runtime (the server's gate) the worker is first handed
/// off, so other tasks keep running while this one waits.
fn blocking_section<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

#[derive(Default)]
struct KeyCache {
    keys: Option<JwkSet>,
    fetched_at: Option<Instant>,
    last_refetch: Option<Instant>,
    /// When the last fetch failed; while within [`REFETCH_MIN_INTERVAL`] no
    /// TTL/cold fetch is retried, so a down IdP costs one bounded fetch per
    /// interval instead of one per request (stale keys keep being served,
    /// up to [`STALE_KEY_GRACE`]).
    last_failure: Option<Instant>,
}

struct Issuer {
    name: String,
    issuer: String,
    audiences: Vec<String>,
    client_id_claim: String,
    username_claim: String,
    prefer_username: bool,
    groups_claim: Option<String>,
    source: Box<dyn JwksSource>,
    cache: Mutex<KeyCache>,
}

impl std::fmt::Debug for Issuer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Issuer")
            .field("name", &self.name)
            .field("issuer", &self.issuer)
            .finish_non_exhaustive()
    }
}

/// The outcome of looking a `kid` up, with at most one refetch.
enum KeyLookup {
    Found(Vec<Jwk>),
    Unknown,
    Unavailable,
}

impl Issuer {
    fn from_section(s: &OidcIssuerSection, source: Box<dyn JwksSource>) -> Self {
        Self {
            name: s.name.clone(),
            issuer: s.issuer.clone(),
            audiences: s.audiences.clone(),
            client_id_claim: s
                .client_id_claim
                .clone()
                .unwrap_or_else(|| DEFAULT_CLIENT_ID_CLAIM.to_string()),
            username_claim: s
                .username_claim
                .clone()
                .unwrap_or_else(|| DEFAULT_USERNAME_CLAIM.to_string()),
            prefer_username: s.prefer_username_claim.unwrap_or(false),
            groups_claim: s.groups_claim.clone(),
            source,
            cache: Mutex::new(KeyCache::default()),
        }
    }

    fn fetch_into(&self, cache: &mut KeyCache) -> bool {
        match self.source.fetch() {
            Ok(set) => {
                cache.keys = Some(set);
                cache.fetched_at = Some(Instant::now());
                cache.last_failure = None;
                true
            }
            Err(e) => {
                tracing::warn!(issuer = %self.name, error = %e, "oidc: JWKS fetch failed");
                cache.last_failure = Some(Instant::now());
                false
            }
        }
    }

    /// Every key a token with this `kid` may have been signed with. Merged
    /// JWKS sources can share a `kid`, so all matches are candidates, never
    /// just the first. Empty = unknown.
    fn find(set: Option<&JwkSet>, kid: Option<&str>) -> Vec<Jwk> {
        let Some(set) = set else {
            return Vec::new();
        };
        match kid {
            Some(k) => set
                .keys
                .iter()
                .filter(|j| j.common.key_id.as_deref() == Some(k))
                .cloned()
                .collect(),
            // No `kid`: only unambiguous with a single key.
            None if set.keys.len() == 1 => set.keys.clone(),
            None => Vec::new(),
        }
    }

    fn key_for(&self, kid: Option<&str>) -> KeyLookup {
        blocking_section(|| self.key_for_blocking(kid))
    }

    fn key_for_blocking(&self, kid: Option<&str>) -> KeyLookup {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let stale = cache.fetched_at.is_none_or(|t| t.elapsed() >= CACHE_TTL);
        let backing_off = cache
            .last_failure
            .is_some_and(|t| t.elapsed() < REFETCH_MIN_INTERVAL);
        let fetched_now = stale && !backing_off;
        if fetched_now {
            self.fetch_into(&mut cache);
        }
        let expired = cache
            .fetched_at
            .is_none_or(|t| t.elapsed() >= CACHE_TTL.saturating_add(STALE_KEY_GRACE));
        if cache.keys.is_none() || expired {
            return KeyLookup::Unavailable;
        }
        let found = Self::find(cache.keys.as_ref(), kid);
        if !found.is_empty() {
            return KeyLookup::Found(found);
        }
        // Unknown kid: exactly one refetch, rate limited per issuer. A fetch
        // that just happened because the cache was cold/stale counts as it.
        let may_refetch = cache
            .last_refetch
            .is_none_or(|t| t.elapsed() >= REFETCH_MIN_INTERVAL);
        if fetched_now {
            // The cold/stale fetch was this miss's refetch: rate limit the next.
            cache.last_refetch = Some(Instant::now());
        } else if !stale && may_refetch {
            cache.last_refetch = Some(Instant::now());
            self.fetch_into(&mut cache);
            let found = Self::find(cache.keys.as_ref(), kid);
            if !found.is_empty() {
                return KeyLookup::Found(found);
            }
        }
        KeyLookup::Unknown
    }

    /// The library-level validation every token of this issuer goes through.
    /// The registered-claim checks here are the first line; `check_nbf` and
    /// `audience_ok` re-check the raw claims after decoding.
    fn validation(&self, alg: Algorithm, audiences: &[String]) -> Validation {
        let mut v = Validation::new(alg);
        v.leeway = LEEWAY_SECS;
        v.validate_nbf = true;
        v.set_issuer(&[&self.issuer]);
        if audiences.is_empty() {
            v.validate_aud = false;
        } else {
            v.set_audience(audiences);
            // jsonwebtoken does not require `aud` by itself: a missing or null
            // audience must not pass when audiences are configured.
            v.required_spec_claims.insert("aud".to_string());
        }
        v
    }

    fn validate(&self, token: &str, header: &jsonwebtoken::Header) -> Result<Principal, AuthError> {
        let claims = self.verify(token, header, &self.audiences)?;
        self.map_principal(claims)
    }

    /// Signature, time, issuer and audience (`audiences`) checks: the verified
    /// claims, or why the token is rejected.
    fn verify(
        &self,
        token: &str,
        header: &jsonwebtoken::Header,
        audiences: &[String],
    ) -> Result<Claims, AuthError> {
        let reject = |reason| Err(AuthError::new(NAME, reason));
        if !is_asymmetric(header.alg) {
            return reject(AuthFailureReason::InvalidCredential);
        }
        let candidates = match self.key_for(header.kid.as_deref()) {
            KeyLookup::Found(k) => k,
            KeyLookup::Unknown => return reject(AuthFailureReason::UnknownKey),
            KeyLookup::Unavailable => return reject(AuthFailureReason::Unavailable),
        };
        // A key pinned to an algorithm only verifies that algorithm, and a key
        // whose usage forbids verification is never used.
        let alg_ok = |jwk: &Jwk| {
            jwk.common
                .key_algorithm
                .is_none_or(|a| format!("{a:?}") == format!("{:?}", header.alg))
        };
        if !candidates.iter().any(alg_ok) {
            return reject(AuthFailureReason::InvalidCredential);
        }
        let keys: Vec<DecodingKey> = candidates
            .iter()
            .filter(|j| alg_ok(j) && jwk_allows_verify(j))
            .filter_map(|j| DecodingKey::from_jwk(j).ok())
            .collect();
        if keys.is_empty() {
            return reject(AuthFailureReason::UnknownKey);
        }
        let v = self.validation(header.alg, audiences);
        // Try every usable candidate: the first whose signature verifies
        // decides. Signature failures and key-family mismatches (an EC key
        // sharing the kid with an RSA key from another source) move on.
        let mut last = None;
        let mut decoded = None;
        for key in &keys {
            match jsonwebtoken::decode::<Claims>(token, key, &v) {
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::InvalidSignature
                            | ErrorKind::InvalidAlgorithm
                            | ErrorKind::InvalidEcdsaKey
                            | ErrorKind::InvalidEddsaKey
                            | ErrorKind::InvalidRsaKey(_)
                            | ErrorKind::InvalidKeyFormat
                    ) =>
                {
                    last = Some(e);
                }
                r => {
                    decoded = Some(r);
                    break;
                }
            }
        }
        let Some(result) = decoded.or_else(|| last.map(Err)) else {
            return reject(AuthFailureReason::UnknownKey);
        };
        match result {
            Ok(d) if !audience_ok(audiences, &d.claims) => reject(AuthFailureReason::WrongAudience),
            Ok(d) => match check_nbf(&d.claims, jsonwebtoken::get_current_timestamp()) {
                Err(r) => reject(r),
                Ok(()) => Ok(d.claims),
            },
            Err(e) => reject(reason_for(e.kind())),
        }
    }

    /// The principal of a console login's ID token (#2706): always a user
    /// (an interactive sign-in), named by `username-claim` (default `sub`),
    /// in the same `oidc:<name>` namespace as this issuer's bearer users.
    /// A token without that claim is refused, never mapped by `sub` instead:
    /// that would name a different identity than the bearer path does.
    fn map_login_user(&self, claims: Claims) -> Result<Principal, AuthError> {
        let id = claims
            .get(&self.username_claim)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| AuthError::new(NAME, AuthFailureReason::InvalidCredential))?;
        let mut p = Principal::new(id, PrincipalKind::User, NAME)
            .with_namespace(format!("oidc:{}", self.name));
        (p.groups, p.groups_claim_present) = self.groups_of(&claims);
        p.claims = claims;
        Ok(p)
    }

    /// The groups claim's values, and whether the claim was present (#2829):
    /// an explicit empty list is present, an absent claim is not.
    fn groups_of(&self, claims: &Claims) -> (Vec<String>, bool) {
        let Some(g) = &self.groups_claim else {
            return (Vec::new(), false);
        };
        match claims.get(g) {
            Some(serde_json::Value::String(s)) => (vec![s.clone()], true),
            Some(serde_json::Value::Array(a)) => (
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect(),
                true,
            ),
            _ => (Vec::new(), false),
        }
    }

    fn map_principal(&self, claims: Claims) -> Result<Principal, AuthError> {
        let text = |name: &str| {
            claims
                .get(name)
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        };
        let client = text(&self.client_id_claim);
        let user = text(&self.username_claim);
        let (id, kind) = match (client, user) {
            (_, Some(u)) if self.prefer_username => (u, PrincipalKind::User),
            (Some(c), _) => (c, PrincipalKind::Client),
            (None, Some(u)) => (u, PrincipalKind::User),
            (None, None) => {
                return Err(AuthError::new(NAME, AuthFailureReason::InvalidCredential));
            }
        };
        let mut p = Principal::new(id, kind, NAME).with_namespace(format!("oidc:{}", self.name));
        (p.groups, p.groups_claim_present) = self.groups_of(&claims);
        p.claims = claims;
        Ok(p)
    }
}

/// Belt and braces over the library check: with audiences configured, `aud`
/// must be a string or array naming one of them.
fn audience_ok(audiences: &[String], claims: &Claims) -> bool {
    if audiences.is_empty() {
        return true;
    }
    let ok = |v: &serde_json::Value| v.as_str().is_some_and(|a| audiences.iter().any(|x| x == a));
    match claims.get("aud") {
        Some(v @ serde_json::Value::String(_)) => ok(v),
        Some(serde_json::Value::Array(a)) => a.iter().any(ok),
        _ => false,
    }
}

/// Parse a JWKS document key by key. A key this build cannot represent (an
/// encryption key such as `alg: RSA-OAEP`, an unknown `kty`) is skipped, not
/// allowed to discard the signing keys next to it. A document without a
/// `keys` array is an error.
fn parse_jwks(doc: &serde_json::Value) -> Result<Vec<Jwk>, String> {
    let Some(raw) = doc.get("keys").and_then(|k| k.as_array()) else {
        return Err("no `keys` array".to_string());
    };
    Ok(raw
        .iter()
        .filter_map(|k| match serde_json::from_value::<Jwk>(k.clone()) {
            // jsonwebtoken 10 parses an unrecognised `alg` as UNKNOWN_ALGORITHM
            // instead of failing; such a key can never verify, so skip it.
            Ok(j) if j.common.key_algorithm == Some(KeyAlgorithm::UNKNOWN_ALGORITHM) => {
                tracing::debug!(kid = ?j.common.key_id, "oidc: skipping JWK with unknown alg");
                None
            }
            Ok(j) => Some(j),
            Err(e) => {
                tracing::debug!(error = %e, "oidc: skipping unsupported JWK");
                None
            }
        })
        .collect())
}

type Claims = serde_json::Map<String, serde_json::Value>;

fn is_asymmetric(alg: Algorithm) -> bool {
    matches!(
        alg,
        Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512
            | Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::EdDSA
    )
}

fn reason_for(kind: &ErrorKind) -> AuthFailureReason {
    match kind {
        ErrorKind::ExpiredSignature | ErrorKind::ImmatureSignature => AuthFailureReason::Expired,
        ErrorKind::InvalidAudience => AuthFailureReason::WrongAudience,
        ErrorKind::InvalidIssuer => AuthFailureReason::UnknownIssuer,
        ErrorKind::InvalidToken
        | ErrorKind::Base64(_)
        | ErrorKind::Json(_)
        | ErrorKind::Utf8(_) => AuthFailureReason::Malformed,
        _ => AuthFailureReason::InvalidCredential,
    }
}

/// Reads `iss` without verifying anything; `None` when the payload does not
/// decode as JWT claims. Only used to pick the issuer that then verifies.
fn unverified_issuer(token: &str) -> Option<String> {
    // Read the raw payload JSON directly, independent of the header and of
    // the library's typed claim parsing: a token whose header is invalid
    // (`alg=none`) or whose other claims are malformed (e.g. an array `nbf`)
    // still names its issuer, and is then rejected by that issuer instead of
    // falling through to a later provider.
    use base64::Engine as _;
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    let claims: Claims = serde_json::from_slice(&bytes).ok()?;
    claims
        .get("iss")
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

/// Validates JWTs from the configured issuers.
#[derive(Debug)]
pub struct OidcProvider {
    issuers: Vec<Issuer>,
}

impl OidcProvider {
    /// Builds the provider with an explicit key source per issuer (tests,
    /// embedders). Production uses [`from_config`].
    pub fn with_sources(issuers: Vec<(OidcIssuerSection, Box<dyn JwksSource>)>) -> Self {
        Self {
            issuers: issuers
                .into_iter()
                .map(|(s, src)| Issuer::from_section(&s, src))
                .collect(),
        }
    }

    /// Authenticates one bearer token: `None` = not a JWT from a configured
    /// issuer.
    pub fn authenticate_token(&self, token: &str) -> Option<Result<Principal, AuthError>> {
        let issuer = self.issuer_for(token)?;
        // A configured issuer's token with an undecodable or disallowed
        // header (e.g. `alg=none`) is rejected, never passed on.
        let Ok(header) = jsonwebtoken::decode_header(token) else {
            return Some(Err(AuthError::new(
                NAME,
                AuthFailureReason::InvalidCredential,
            )));
        };
        Some(issuer.validate(token, &header))
    }
}

/// A verified console-login ID token (#2706).
#[derive(Debug, Clone)]
pub struct LoginIdentity {
    /// The signed-in user.
    pub principal: Principal,
    /// The token's `exp` (seconds since the epoch): the session ends then.
    pub expires_at: u64,
}

impl OidcProvider {
    /// Verifies the ID token of a console login against the issuer named
    /// `issuer_name`: signature, `iss`, `exp`/`nbf`, `aud` containing
    /// `client_id`, and `nonce` equal to the one the login sent. May block on
    /// a JWKS fetch.
    pub fn verify_login_id_token(
        &self,
        issuer_name: &str,
        token: &str,
        client_id: &str,
        nonce: &str,
    ) -> Result<LoginIdentity, AuthError> {
        let reject = |reason| Err(AuthError::new(NAME, reason));
        let Some(issuer) = self.issuers.iter().find(|i| i.name == issuer_name) else {
            return reject(AuthFailureReason::UnknownIssuer);
        };
        if self.issuer_for(token).map(|i| i.name.as_str()) != Some(issuer_name) {
            return reject(AuthFailureReason::UnknownIssuer);
        }
        let Ok(header) = jsonwebtoken::decode_header(token) else {
            return reject(AuthFailureReason::InvalidCredential);
        };
        let claims = issuer.verify(token, &header, &[client_id.to_string()])?;
        let nonce_ok = claims
            .get("nonce")
            .and_then(|v| v.as_str())
            .is_some_and(|n| crate::secret_eq(n.as_bytes(), nonce.as_bytes()));
        if !nonce_ok {
            return reject(AuthFailureReason::InvalidCredential);
        }
        let Some(expires_at) = claims.get("exp").and_then(serde_json::Value::as_u64) else {
            return reject(AuthFailureReason::Malformed);
        };
        let principal = issuer.map_login_user(claims)?;
        Ok(LoginIdentity {
            principal,
            expires_at,
        })
    }

    /// The configured issuer that owns `token`, decided from its unverified
    /// `iss` alone: the single routing rule shared by [`Self::authenticate_token`]
    /// and [`AuthProvider::claims`], so the cost preflight never verifies.
    fn issuer_for(&self, token: &str) -> Option<&Issuer> {
        if token.split('.').count() != 3 {
            return None;
        }
        let iss = unverified_issuer(token)?;
        self.issuers.iter().find(|i| i.issuer == iss)
    }
}

impl AuthProvider for OidcProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn claims(&self, req: &RequestParts<'_>) -> bool {
        req.bearer().is_some_and(|t| self.issuer_for(t).is_some())
    }

    /// A claimed token may wait on the issuer's key-cache lock or a JWKS
    /// fetch, so it goes through the gate's bounded admission (semaphore and
    /// 503 load shedding) instead of tying up async workers.
    fn is_expensive(&self, req: &RequestParts<'_>) -> bool {
        self.claims(req)
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        self.authenticate_token(req.bearer()?)
    }
}

/// THE PLUG-IN SEAM for `oidc`: every `[[security.oidc]]` issuer.
/// Empty = `Ok(None)`. Keys are fetched lazily on first use, so an IdP that is
/// down at startup does not stop the gateway (its tokens get `unavailable`).
pub fn from_config(
    issuers: &[OidcIssuerSection],
    _files: &WatchedFileFactory,
) -> Result<Option<Arc<OidcProvider>>, ConfigError> {
    if issuers.is_empty() {
        return Ok(None);
    }
    let mut seen: Vec<&str> = Vec::new();
    for s in issuers {
        if s.issuer.trim().is_empty() {
            return Err(ConfigError::Invalid(format!(
                "security.oidc `{}`: issuer must not be empty",
                s.name
            )));
        }
        if seen.contains(&s.issuer.as_str()) {
            return Err(ConfigError::Invalid(format!(
                "security.oidc: issuer `{}` is configured twice",
                redact_url(&s.issuer)
            )));
        }
        seen.push(&s.issuer);
        let urls = std::iter::once(&s.issuer)
            .chain(s.jwks_uri.iter())
            .chain(s.additional_jwks_uris.iter());
        for u in urls {
            if !url_is_secure(u) {
                return Err(ConfigError::Invalid(format!(
                    "security.oidc `{}`: `{}` must be an https URL (http only for loopback)",
                    s.name,
                    redact_url(u)
                )));
            }
        }
    }
    Ok(Some(Arc::new(OidcProvider::with_sources(
        issuers
            .iter()
            .map(|s| {
                let src: Box<dyn JwksSource> = Box::new(HttpJwksSource {
                    issuer: s.issuer.clone(),
                    jwks_uri: s.jwks_uri.clone(),
                    additional: s.additional_jwks_uris.clone(),
                });
                (s.clone(), src)
            })
            .collect(),
    ))))
}

/// OIDC tokens are minted by the IdP, never hashed locally.
pub fn hash_secret(_secret: &str) -> Result<String, ConfigError> {
    Err(ConfigError::NotYetSupported("security hash (oidc)"))
}

#[cfg(test)]
mod tests;
