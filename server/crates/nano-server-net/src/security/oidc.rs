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
//! - **Validation.** Signature, `exp`/`nbf` (with [`LEEWAY_SECS`] leeway),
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
use jsonwebtoken::jwk::{Jwk, JwkSet};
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
        let client = reqwest::Client::builder()
            .timeout(FETCH_TIMEOUT)
            .no_proxy()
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
                    .map_err(|e| format!("discovery {url}: {e}"))?
                    .json()
                    .await
                    .map_err(|e| format!("discovery {url}: {e}"))?;
                doc.get("jwks_uri")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| format!("discovery {url}: no jwks_uri"))?
                    .to_string()
            }
        };
        let mut keys = Vec::new();
        for uri in std::iter::once(&primary).chain(self.additional.iter()) {
            let set: JwkSet = client
                .get(uri)
                .send()
                .await
                .and_then(|r| r.error_for_status())
                .map_err(|e| format!("jwks {uri}: {e}"))?
                .json()
                .await
                .map_err(|e| format!("jwks {uri}: {e}"))?;
            keys.extend(set.keys);
        }
        Ok(JwkSet { keys })
    }
}

impl JwksSource for HttpJwksSource {
    fn fetch(&self) -> Result<JwkSet, String> {
        // `authenticate` is synchronous and may run on any runtime flavour, so
        // the fetch runs on its own thread with a private current-thread
        // runtime, bounded by the client timeout.
        // On a multi-thread tokio runtime (the server's gate), tell the
        // scheduler this worker is about to block so other tasks move off it.
        let blocking = || {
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
        };
        match tokio::runtime::Handle::try_current() {
            Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(blocking)
            }
            _ => blocking(),
        }
    }
}

#[derive(Default)]
struct KeyCache {
    keys: Option<JwkSet>,
    fetched_at: Option<Instant>,
    last_refetch: Option<Instant>,
    /// When the last fetch failed; while within [`REFETCH_MIN_INTERVAL`] no
    /// TTL/cold fetch is retried, so a down IdP costs one bounded fetch per
    /// interval instead of one per request (stale keys keep being served).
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
    Found(Box<Jwk>),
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

    fn find(set: Option<&JwkSet>, kid: Option<&str>) -> Option<Jwk> {
        let set = set?;
        match kid {
            Some(k) => set.find(k).cloned(),
            // No `kid`: only unambiguous with a single key.
            None if set.keys.len() == 1 => set.keys.first().cloned(),
            None => None,
        }
    }

    fn key_for(&self, kid: Option<&str>) -> KeyLookup {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let stale = cache.fetched_at.is_none_or(|t| t.elapsed() >= CACHE_TTL);
        let backing_off = cache
            .last_failure
            .is_some_and(|t| t.elapsed() < REFETCH_MIN_INTERVAL);
        if stale && !backing_off {
            self.fetch_into(&mut cache);
        }
        if cache.keys.is_none() {
            return KeyLookup::Unavailable;
        }
        if let Some(k) = Self::find(cache.keys.as_ref(), kid) {
            return KeyLookup::Found(Box::new(k));
        }
        // Unknown kid: exactly one refetch, rate limited per issuer. A fetch
        // that just happened because the cache was cold/stale counts as it.
        let may_refetch = cache
            .last_refetch
            .is_none_or(|t| t.elapsed() >= REFETCH_MIN_INTERVAL);
        if !stale && may_refetch {
            cache.last_refetch = Some(Instant::now());
            self.fetch_into(&mut cache);
            if let Some(k) = Self::find(cache.keys.as_ref(), kid) {
                return KeyLookup::Found(Box::new(k));
            }
        }
        KeyLookup::Unknown
    }

    fn validate(&self, token: &str, header: &jsonwebtoken::Header) -> Result<Principal, AuthError> {
        let reject = |reason| Err(AuthError::new(NAME, reason));
        if !is_asymmetric(header.alg) {
            return reject(AuthFailureReason::InvalidCredential);
        }
        let jwk = match self.key_for(header.kid.as_deref()) {
            KeyLookup::Found(k) => k,
            KeyLookup::Unknown => return reject(AuthFailureReason::UnknownKey),
            KeyLookup::Unavailable => return reject(AuthFailureReason::Unavailable),
        };
        // A key pinned to an algorithm only verifies that algorithm.
        if let Some(key_alg) = jwk.common.key_algorithm
            && format!("{key_alg:?}") != format!("{:?}", header.alg)
        {
            return reject(AuthFailureReason::InvalidCredential);
        }
        let Ok(key) = DecodingKey::from_jwk(&jwk) else {
            return reject(AuthFailureReason::UnknownKey);
        };
        let mut v = Validation::new(header.alg);
        v.leeway = LEEWAY_SECS;
        v.validate_nbf = true;
        v.set_issuer(&[&self.issuer]);
        if self.audiences.is_empty() {
            v.validate_aud = false;
        } else {
            v.set_audience(&self.audiences);
        }
        match jsonwebtoken::decode::<Claims>(token, &key, &v) {
            Ok(d) => self.map_principal(d.claims),
            Err(e) => reject(reason_for(e.kind())),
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
        let mut p = Principal::new(id, kind, NAME);
        if let Some(g) = &self.groups_claim {
            p.groups = match claims.get(g) {
                Some(serde_json::Value::String(s)) => vec![s.clone()],
                Some(serde_json::Value::Array(a)) => a
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect(),
                _ => Vec::new(),
            };
        }
        p.claims = claims;
        Ok(p)
    }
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
    let mut v = Validation::default();
    v.insecure_disable_signature_validation();
    v.validate_exp = false;
    v.validate_nbf = false;
    v.validate_aud = false;
    v.required_spec_claims.clear();
    let data = jsonwebtoken::decode::<Claims>(token, &DecodingKey::from_secret(&[]), &v).ok()?;
    data.claims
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
        if token.split('.').count() != 3 {
            return None;
        }
        let header = jsonwebtoken::decode_header(token).ok()?;
        let iss = unverified_issuer(token)?;
        let issuer = self.issuers.iter().find(|i| i.issuer == iss)?;
        Some(issuer.validate(token, &header))
    }
}

impl AuthProvider for OidcProvider {
    fn name(&self) -> &str {
        NAME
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
                s.issuer
            )));
        }
        seen.push(&s.issuer);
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
