//! The `static-tokens` provider: named bearer tokens, stored only as hashes
//! and compared in constant time.
//!
//! Two sources:
//! - `[security.static-tokens] file`: a TOML file of `[[token]]` entries
//!   (`name`, `hash`, `groups`, `tenants`), hot-reloaded through a
//!   [`WatchedFile`] (no restart; a malformed reload keeps the last good set).
//! - `NANOBPM_API_TOKEN` (at least [`MIN_API_TOKEN_LEN`] characters): the
//!   shorthand for one token named `default`, used when no file is set.
//!
//! `hash` is either `sha256:<64 hex>` (what [`hash_secret`] emits) or an
//! argon2 PHC string (`$argon2id$...`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use argon2::{Argon2, PasswordHash, PasswordVerifier};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::config::StaticTokensSection;
use super::{
    AuthError, AuthFailureReason, AuthProvider, ConfigError, Principal, PrincipalKind,
    RequestParts, WatchedFile, WatchedFileFactory,
};
pub use crate::remote_auth::{API_TOKEN_ENV, MIN_API_TOKEN_LEN};

pub const NAME: &str = "static-tokens";
/// The identity namespace of static-token principals (`static:<name>`).
pub const NAMESPACE: &str = "static";

/// The name of the token `NANOBPM_API_TOKEN` provides.
pub const DEFAULT_TOKEN_NAME: &str = "default";

/// The prefix of a SHA-256 token hash.
pub const SHA256_PREFIX: &str = "sha256:";
/// A stored token hash.
#[derive(Clone, PartialEq, Eq)]
enum TokenHash {
    Sha256([u8; 32]),
    /// A validated, cost-bounded argon2 PHC string.
    Argon2(String),
}

/// One named token (hash only; never the token itself).
#[derive(Clone, PartialEq, Eq)]
pub struct NamedToken {
    pub name: String,
    pub groups: Vec<String>,
    pub tenants: Vec<String>,
    hash: TokenHash,
}

impl std::fmt::Debug for NamedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamedToken")
            .field("name", &self.name)
            .field("groups", &self.groups)
            .field("tenants", &self.tenants)
            .finish_non_exhaustive()
    }
}

/// At most this many entries may use an argon2 hash. An unknown bearer is
/// checked against every entry, so each argon2 entry adds one full argon2
/// evaluation to the cost of every rejected request; the cap bounds what an
/// anonymous client can make the server spend. Prefer `sha256:` hashes
/// (what `hash_secret` emits) for high-entropy API tokens.
pub const MAX_ARGON2_TOKENS: usize = 4;
/// Upper bound on an argon2 entry's memory cost, in KiB (64 MiB).
pub const MAX_ARGON2_M_COST_KIB: u32 = 64 * 1024;
/// Upper bound on an argon2 entry's time cost (iterations).
pub const MAX_ARGON2_T_COST: u32 = 4;
/// Upper bound on an argon2 entry's parallelism.
pub const MAX_ARGON2_P_COST: u32 = 4;

/// At most this many requests may run uncached argon2 verification at once.
/// Requests beyond it skip the argon2 entries (they fail unless a `sha256:`
/// entry or the verified-digest cache matches), so a flood of unknown
/// bearers cannot occupy every request worker with argon2 work while
/// already-verified clients keep authenticating from the cache.
pub const MAX_CONCURRENT_ARGON2_VERIFIES: usize = 2;

/// An admission slot for uncached argon2 work on one set; released on drop.
struct Argon2Slot<'a>(&'a AtomicUsize);

impl<'a> Argon2Slot<'a> {
    fn try_acquire(in_flight: &'a AtomicUsize) -> Option<Self> {
        let mut n = in_flight.load(Ordering::Acquire);
        while n < MAX_CONCURRENT_ARGON2_VERIFIES {
            match in_flight.compare_exchange_weak(
                n,
                n.saturating_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Argon2Slot(in_flight)),
                Err(now) => n = now,
            }
        }
        None
    }
}

impl Drop for Argon2Slot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The parsed tokens file.
#[derive(Default)]
pub struct TokenSet {
    tokens: Vec<NamedToken>,
    /// SHA-256 digests of presented tokens already verified against an
    /// argon2 entry, with that entry's index. A valid client pays argon2
    /// once per loaded set; a reload builds a fresh set, so revocation
    /// drops the cache with it. Bounded: at most one digest per argon2
    /// entry is ever stored (only successful verifies are cached).
    argon2_verified: Mutex<Vec<([u8; 32], usize)>>,
    /// Requests currently running uncached argon2 verification on this set.
    argon2_in_flight: AtomicUsize,
}

/// The verification cache holds fast digests of live credentials, so it is
/// never formatted.
impl std::fmt::Debug for TokenSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenSet")
            .field("tokens", &self.tokens)
            .finish_non_exhaustive()
    }
}

impl TokenSet {
    fn new(tokens: Vec<NamedToken>) -> Self {
        Self {
            tokens,
            argon2_verified: Mutex::new(Vec::new()),
            argon2_in_flight: AtomicUsize::new(0),
        }
    }
}

impl Clone for TokenSet {
    fn clone(&self) -> Self {
        Self::new(self.tokens.clone())
    }
}

impl PartialEq for TokenSet {
    fn eq(&self, other: &Self) -> bool {
        self.tokens == other.tokens
    }
}
impl Eq for TokenSet {}

impl TokenSet {
    /// Every entry (names, groups and tenants; hashes stay private), for
    /// the identity initialization (#2701).
    pub fn entries(&self) -> &[NamedToken] {
        &self.tokens
    }

    /// The token names, in file order.
    pub fn names(&self) -> Vec<&str> {
        self.tokens.iter().map(|t| t.name.as_str()).collect()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokensFile {
    #[serde(default)]
    token: Vec<TokenEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenEntry {
    name: String,
    hash: String,
    #[serde(default)]
    groups: Vec<String>,
    #[serde(default)]
    tenants: Vec<String>,
}

fn decode_hex32(s: &str) -> Option<[u8; 32]> {
    let b = s.as_bytes();
    if b.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        let hi = (*b.get(2 * i)? as char).to_digit(16)?;
        let lo = (*b.get(2 * i + 1)? as char).to_digit(16)?;
        *o = u8::try_from(hi * 16 + lo).ok()?;
    }
    Some(out)
}

fn parse_hash(s: &str) -> Option<TokenHash> {
    if let Some(hex) = s.strip_prefix(SHA256_PREFIX) {
        return decode_hex32(hex).map(TokenHash::Sha256);
    }
    let phc = PasswordHash::new(s).ok()?;
    // Accept only what the verifier can actually check: a known argon2
    // variant and version, a salt, and an output hash of a valid length.
    argon2::Algorithm::try_from(phc.algorithm).ok()?;
    if let Some(v) = phc.version {
        argon2::Version::try_from(v).ok()?;
    }
    // Mirror argon2's own salt handling (decode into a 64-byte buffer, then
    // require >= MIN_SALT_LEN bytes): a salt PHC parsing accepts but argon2
    // cannot use would load as a token that never verifies, silently
    // replacing a valid credential on reload.
    let mut salt_buf = [0u8; 64];
    let salt_len = phc.salt?.decode_b64(&mut salt_buf).ok()?.len();
    if salt_len < argon2::MIN_SALT_LEN {
        return None;
    }
    let out_len = phc.hash?.len();
    if !(argon2::Params::MIN_OUTPUT_LEN..=argon2::Params::MAX_OUTPUT_LEN).contains(&out_len) {
        return None;
    }
    let params = argon2::Params::try_from(&phc).ok()?;
    if params.m_cost() > MAX_ARGON2_M_COST_KIB
        || params.t_cost() > MAX_ARGON2_T_COST
        || params.p_cost() > MAX_ARGON2_P_COST
    {
        return None;
    }
    Some(TokenHash::Argon2(s.to_string()))
}

/// Parses a tokens file. Errors name the entry, never a hash or token.
pub fn parse_tokens_file(bytes: &[u8]) -> Result<TokenSet, String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "not UTF-8".to_string())?;
    let file: TokensFile = toml::from_str(text).map_err(|_| "invalid TOML".to_string())?;
    let mut tokens: Vec<NamedToken> = Vec::with_capacity(file.token.len());
    for (i, e) in file.token.into_iter().enumerate() {
        if e.name.trim().is_empty() {
            return Err(format!("token #{i}: empty name"));
        }
        if tokens.iter().any(|t| t.name == e.name) {
            return Err(format!("token #{i}: duplicate name"));
        }
        let hash = parse_hash(&e.hash)
            .ok_or_else(|| format!("token #{i}: unrecognised or over-cost hash"))?;
        if matches!(hash, TokenHash::Argon2(_))
            && tokens
                .iter()
                .filter(|t| matches!(t.hash, TokenHash::Argon2(_)))
                .count()
                >= MAX_ARGON2_TOKENS
        {
            return Err(format!(
                "token #{i}: more than {MAX_ARGON2_TOKENS} argon2 entries"
            ));
        }
        tokens.push(NamedToken {
            name: e.name,
            groups: e.groups,
            tenants: e.tenants,
            hash,
        });
    }
    Ok(TokenSet::new(tokens))
}

#[derive(Debug, Clone)]
enum Source {
    Fixed(Arc<TokenSet>),
    File(WatchedFile<TokenSet>),
}

/// Bearer-token authentication against a set of named tokens.
#[derive(Debug, Clone)]
pub struct StaticTokensProvider {
    source: Source,
}

impl StaticTokensProvider {
    /// A provider holding the single token `default`.
    pub fn single(secret: &str) -> Self {
        Self {
            source: Source::Fixed(Arc::new(TokenSet::new(vec![NamedToken {
                name: DEFAULT_TOKEN_NAME.into(),
                groups: Vec::new(),
                tenants: Vec::new(),
                hash: TokenHash::Sha256(Sha256::digest(secret.as_bytes()).into()),
            }]))),
        }
    }

    /// A provider backed by a hot-reloaded tokens file.
    pub fn from_file(file: WatchedFile<TokenSet>) -> Self {
        Self {
            source: Source::File(file),
        }
    }

    /// The current token set.
    pub fn snapshot(&self) -> Arc<TokenSet> {
        match &self.source {
            Source::Fixed(s) => Arc::clone(s),
            Source::File(f) => f.snapshot(),
        }
    }
}

/// Finds the token matching `presented`. Every entry is checked (no early
/// exit), so timing does not reveal which, if any, matched. The stored
/// digest is compared through the canonical [`crate::secret_eq`]. Argon2
/// entries consult the set's verified-digest cache first, so a valid
/// client pays argon2 once; argon2 work per rejected request is bounded by
/// [`MAX_ARGON2_TOKENS`] and the per-entry cost caps.
/// The result of [`find_match`].
#[derive(Debug)]
enum MatchOutcome<'a> {
    /// The bearer matched this entry.
    Matched(&'a NamedToken),
    /// Every entry was checked and none matched.
    NoMatch,
    /// Nothing matched, but argon2 entries were skipped because every
    /// admission slot was busy: the bearer may still be valid (retryable).
    Saturated,
}

/// The lowest cached argon2 entry index verified for `token_digest`, if any.
fn cached_index(set: &TokenSet, token_digest: &[u8; 32]) -> Option<usize> {
    let cache = set
        .argon2_verified
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut hit: Option<usize> = None;
    for (d, i) in cache.iter() {
        if crate::secret_eq(token_digest, d) && hit.is_none_or(|h| *i < h) {
            hit = Some(*i);
        }
    }
    hit
}

/// Whether authenticating `token` against `set` would run argon2: the set
/// has an argon2 entry and the bearer's digest is not cached. Cheap (one
/// SHA-256 and a cache read), so the gate's cost preflight can call it.
fn needs_argon2(set: &TokenSet, token: &[u8]) -> bool {
    set.tokens
        .iter()
        .any(|t| matches!(t.hash, TokenHash::Argon2(_)))
        && cached_index(set, &Sha256::digest(token).into()).is_none()
}

fn find_match<'a>(set: &'a TokenSet, token: &[u8]) -> MatchOutcome<'a> {
    let token_digest: [u8; 32] = Sha256::digest(token).into();
    let cached = cached_index(set, &token_digest);
    let has_argon2 = set
        .tokens
        .iter()
        .any(|t| matches!(t.hash, TokenHash::Argon2(_)));
    let needs_argon2 = cached.is_none() && has_argon2;
    let slot = if needs_argon2 {
        Argon2Slot::try_acquire(&set.argon2_in_flight)
    } else {
        None
    };
    let skipped_argon2 = needs_argon2 && slot.is_none();
    let mut matched: Option<(usize, &NamedToken)> = None;
    for (i, t) in set.tokens.iter().enumerate() {
        let ok = match &t.hash {
            TokenHash::Sha256(h) => crate::secret_eq(&token_digest, h),
            TokenHash::Argon2(_) if cached.is_some() => cached == Some(i),
            TokenHash::Argon2(_) if slot.is_none() => false,
            TokenHash::Argon2(phc) => PasswordHash::new(phc)
                .map(|p| Argon2::default().verify_password(token, &p).is_ok())
                .unwrap_or(false),
        };
        if ok && matched.is_none() {
            matched = Some((i, t));
        }
    }
    drop(slot);
    // Cache only the result of a full scan: the first matching entry, so a
    // cache hit always resolves to the same identity as an uncached scan.
    if cached.is_none()
        && let Some((i, t)) = matched
        && matches!(t.hash, TokenHash::Argon2(_))
    {
        let mut cache = set
            .argon2_verified
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.retain(|(_, j)| *j != i);
        cache.push((token_digest, i));
    }
    // A skipped argon2 entry before the match could have won the scan, so
    // the identity would depend on load: report saturation instead.
    let first_argon2 = set
        .tokens
        .iter()
        .position(|t| matches!(t.hash, TokenHash::Argon2(_)));
    match matched {
        Some((i, _)) if skipped_argon2 && first_argon2.is_some_and(|a| a < i) => {
            MatchOutcome::Saturated
        }
        Some((_, t)) => MatchOutcome::Matched(t),
        None if skipped_argon2 => MatchOutcome::Saturated,
        None => MatchOutcome::NoMatch,
    }
}

impl AuthProvider for StaticTokensProvider {
    fn name(&self) -> &str {
        NAME
    }

    /// Routing only: `authenticate` decides every Bearer request, so the
    /// gate's cost preflight must not run the (argon2) scan a second time.
    fn claims(&self, req: &RequestParts<'_>) -> bool {
        req.bearer().is_some()
    }

    /// An uncached argon2 verification is expensive, so the gate runs it on
    /// the bounded blocking pool rather than an async worker. A fixed set is
    /// classified against its (immutable) snapshot. A hot-reloaded file is
    /// classified conservatively: `authenticate` takes its own snapshot, so a
    /// reload landing between the two calls could add an argon2 entry (or
    /// drop the cache) after a cheap verdict and run argon2 on an async
    /// worker outside the gate's permit. Every non-empty bearer is therefore
    /// expensive for a file-backed provider.
    fn is_expensive(&self, req: &RequestParts<'_>) -> bool {
        req.bearer().is_some_and(|b| {
            !b.is_empty()
                && match &self.source {
                    Source::Fixed(s) => needs_argon2(s, b.as_bytes()),
                    Source::File(_) => true,
                }
        })
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        let presented = req.bearer()?;
        // The Bearer scheme with no token is a malformed credential, not an
        // absent one: abstaining would let a later provider (e.g. `none`)
        // admit it.
        if presented.is_empty() {
            return Some(Err(AuthError::new(NAME, AuthFailureReason::Malformed)));
        }
        let set = self.snapshot();
        Some(match find_match(&set, presented.as_bytes()) {
            MatchOutcome::Matched(t) => {
                let mut p = Principal::new(t.name.clone(), PrincipalKind::Client, NAME)
                    .with_namespace(NAMESPACE);
                p.groups = t.groups.clone();
                p.tenants = t.tenants.clone();
                Ok(p)
            }
            MatchOutcome::NoMatch => {
                Err(AuthError::new(NAME, AuthFailureReason::InvalidCredential))
            }
            // Not a verdict on the credential: report a retryable
            // unavailability instead of an invalid credential.
            MatchOutcome::Saturated => {
                tracing::warn!(
                    provider = NAME,
                    "argon2 verification slots saturated; uncached bearer not verified"
                );
                Err(AuthError::new(NAME, AuthFailureReason::Unavailable))
            }
        })
    }
}

/// Validates the `NANOBPM_API_TOKEN` value: blank = unset; shorter than
/// [`MIN_API_TOKEN_LEN`] = error (never echoing the token). For backward
/// compatibility a legacy env token only has to be header-carriable
/// ([`check_header_token`]), not token68: values that authenticated before
/// this check existed keep working. Newly hashed secrets use token68.
pub fn token_from_env_value(env: Option<&str>) -> Result<Option<String>, ConfigError> {
    let token = crate::remote_auth::validate_api_token(env).map_err(ConfigError::Invalid)?;
    if let Some(t) = &token {
        check_header_token(t).map_err(|rule| {
            ConfigError::Invalid(format!(
                "{API_TOKEN_ENV} is not a valid bearer token: {rule}"
            ))
        })?;
    }
    Ok(token)
}

/// The rule a legacy `NANOBPM_API_TOKEN` must satisfy.
pub const HEADER_TOKEN_RULE: &str = "a token must use only visible ASCII characters \
     (no whitespace, control or non-ASCII characters) so it can be sent in an \
     Authorization header";

/// Checks `secret` survives `Authorization: Bearer <secret>` parsing intact:
/// visible ASCII only (0x21..=0x7E). `Err` never echoes the secret.
pub fn check_header_token(secret: &str) -> Result<(), &'static str> {
    if !secret.is_empty() && secret.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        Ok(())
    } else {
        Err(HEADER_TOKEN_RULE)
    }
}

/// The rule a bearer secret must satisfy (RFC 6750 `b64token` / token68).
pub const TOKEN68_RULE: &str = "a token must be non-empty and use only the RFC 6750 token68 \
     characters A-Z a-z 0-9 - . _ ~ + / (optionally followed by trailing '='), with no \
     whitespace or control characters";

/// Checks `secret` can be sent as `Authorization: Bearer <secret>`: the RFC
/// 6750 token68 grammar `1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" /
/// "/" ) *"="`. `Err` carries [`TOKEN68_RULE`]; it never echoes the secret.
pub fn check_token68(secret: &str) -> Result<(), &'static str> {
    let body = secret.trim_end_matches('=');
    let ok = !body.is_empty()
        && body.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'+' | b'/')
        });
    if ok { Ok(()) } else { Err(TOKEN68_RULE) }
}

/// THE PLUG-IN SEAM for `static-tokens`. Reads `NANOBPM_API_TOKEN` from the
/// process environment; see [`from_config_with_env`].
pub fn from_config(
    section: &StaticTokensSection,
    files: &WatchedFileFactory,
) -> Result<Option<Arc<StaticTokensProvider>>, ConfigError> {
    from_config_with_env(section, files, std::env::var(API_TOKEN_ENV).ok().as_deref())
}

/// [`from_config`] with the `NANOBPM_API_TOKEN` value passed in (tests).
///
/// - `file` present: the hot-reloaded tokens file (the env token is ignored;
///   the config loader already warned about it).
/// - otherwise: the env token as token `default`, or `Ok(None)` when unset.
pub fn from_config_with_env(
    section: &StaticTokensSection,
    files: &WatchedFileFactory,
    env_token: Option<&str>,
) -> Result<Option<Arc<StaticTokensProvider>>, ConfigError> {
    if let Some(path) = &section.file {
        let watched = files.watch(path.clone(), parse_tokens_file)?;
        return Ok(Some(Arc::new(StaticTokensProvider::from_file(watched))));
    }
    Ok(token_from_env_value(env_token)?.map(|t| Arc::new(StaticTokensProvider::single(&t))))
}

/// Hashes a token for the tokens file (`security hash --kind token`):
/// `sha256:<hex>`. Tokens must be at least [`MIN_API_TOKEN_LEN`] characters
/// (high-entropy secrets, so a fast hash suffices); the error never echoes it.
pub fn hash_secret(secret: &str) -> Result<String, ConfigError> {
    // Same normalisation as the bearer parser and the env-token validator.
    let secret = secret.trim();
    check_token68(secret)
        .map_err(|rule| ConfigError::Invalid(format!("security hash --kind token: {rule}")))?;
    if secret.chars().count() < MIN_API_TOKEN_LEN {
        return Err(ConfigError::Invalid(format!(
            "security hash --kind token: a token must be at least {MIN_API_TOKEN_LEN} characters"
        )));
    }
    let digest = Sha256::digest(secret.as_bytes());
    let mut out = String::with_capacity(SHA256_PREFIX.len() + 64);
    out.push_str(SHA256_PREFIX);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderMap;

    use super::*;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn token68_accepts_bearer_safe_secrets() {
        for ok in [
            TOKEN,
            "AZaz09-._~+/AZaz09-._~+/AZaz09-._~+/",
            "abcdefghijklmnopqrstuvwxyz012345==",
            "a=",
        ] {
            assert_eq!(check_token68(ok), Ok(()), "{ok}");
        }
        let h = hash_secret("AZaz09-._~+/AZaz09-._~+/AZaz09-._~+/=\n").unwrap();
        assert!(h.starts_with(SHA256_PREFIX));
    }

    #[test]
    fn token68_rejects_secrets_unusable_as_bearer() {
        let long = "0123456789abcdef0123456789abcdef";
        for bad in [
            String::new(),
            "=".to_string(),
            "====".to_string(),
            format!("{long} {long}"),
            format!("{long}\t{long}"),
            format!("{long}\u{7}"),
            format!("{long}\u{7f}"),
            format!("{long}=x"),
            format!("{long}!"),
            format!("{long}:"),
            format!("{long}\""),
            format!("{long}é"),
        ] {
            assert_eq!(check_token68(&bad), Err(TOKEN68_RULE), "{bad:?}");
            let err = hash_secret(&bad).unwrap_err().to_string();
            assert!(err.contains("token68"), "{err}");
            assert!(!err.contains(long), "never echoes the secret: {err}");
        }
        for bad in [
            format!("{long} {long}"),
            format!("{long}\t{long}"),
            format!("{long}\u{7f}"),
            format!("{long}é"),
        ] {
            let err = token_from_env_value(Some(&bad)).unwrap_err().to_string();
            assert!(err.contains("visible ASCII"), "{err}");
            assert!(!err.contains(long), "never echoes the secret: {err}");
        }
    }

    /// Legacy env tokens that passed the old length-only check and the
    /// bearer parser still start the server and authenticate.
    #[test]
    fn legacy_env_tokens_stay_valid() {
        for legacy in [
            "0123456789abcdef0123456789abcdef!",
            "0123456789abcdef0123456789abcdef:\"@#",
            "0123456789abcdef=0123456789abcdef",
        ] {
            let t = token_from_env_value(Some(legacy)).unwrap().unwrap();
            let p = StaticTokensProvider::single(&t);
            let ok = auth(&p, Some(&format!("Bearer {legacy}"))).unwrap();
            assert!(ok.is_ok(), "{legacy}");
        }
    }

    /// The cost preflight routes without verifying: `claims` is true for any
    /// Bearer and must not consume an argon2 verification.
    #[test]
    fn claims_routes_without_verifying() {
        let p = StaticTokensProvider::single(TOKEN);
        let parts = |h: Option<&str>| {
            let mut headers = HeaderMap::new();
            if let Some(h) = h {
                headers.insert("authorization", h.parse().unwrap());
            }
            headers
        };
        for (h, want) in [
            (Some("Bearer unknown-token"), true),
            (Some("Bearer"), true),
            (Some("Basic dXNlcjpwYXNz"), false),
            (None, false),
        ] {
            let headers = parts(h);
            let req = RequestParts::new(&headers, None, "/", None);
            assert_eq!(p.claims(&req), want, "{h:?}");
            assert_eq!(p.claims(&req), p.authenticate(&req).is_some(), "{h:?}");
        }
    }

    fn auth(p: &StaticTokensProvider, h: Option<&str>) -> Option<Result<Principal, AuthError>> {
        let mut headers = HeaderMap::new();
        if let Some(h) = h {
            headers.insert("authorization", h.parse().unwrap());
        }
        p.authenticate(&RequestParts::new(&headers, None, "/", None))
    }

    #[test]
    fn bearer_rules() {
        let p = StaticTokensProvider::single(TOKEN);
        let ok = auth(&p, Some(&format!("Bearer {TOKEN}"))).unwrap().unwrap();
        assert_eq!(ok.id, DEFAULT_TOKEN_NAME);
        assert_eq!(ok.kind, PrincipalKind::Client);
        assert!(auth(&p, Some(&format!("bearer {TOKEN}"))).unwrap().is_ok());
        assert!(auth(&p, Some("Bearer wrong")).unwrap().is_err());
        assert!(auth(&p, Some("Basic dXNlcjpwYXNz")).is_none());
        assert!(auth(&p, None).is_none());
        // Bearer scheme without a token: malformed, never an abstention.
        assert!(auth(&p, Some(&format!("Bearer\t{TOKEN}"))).unwrap().is_ok());
        assert!(auth(&p, Some("Bearer\twrong")).unwrap().is_err());
        for h in ["Bearer", "bearer", "Bearer    ", "Bearer\t", "Bearer \t "] {
            let e = auth(&p, Some(h)).unwrap().unwrap_err();
            assert_eq!(e.reason, AuthFailureReason::Malformed, "{h:?}");
        }
        // A present but unreadable (non-UTF-8) Authorization header is
        // malformed, never treated as absent.
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            axum::http::HeaderValue::from_bytes(b"Bearer \xffwrong").unwrap(),
        );
        let e = p
            .authenticate(&RequestParts::new(&headers, None, "/", None))
            .unwrap()
            .unwrap_err();
        assert_eq!(e.reason, AuthFailureReason::Malformed);
        assert!(!format!("{p:?}").contains(TOKEN));
    }

    #[test]
    fn from_config_seam() {
        let f = WatchedFileFactory::default();
        let none = StaticTokensSection::default();
        assert!(from_config_with_env(&none, &f, None).unwrap().is_none());
        assert!(
            from_config_with_env(&none, &f, Some("  "))
                .unwrap()
                .is_none()
        );
        assert!(
            from_config_with_env(&none, &f, Some(TOKEN))
                .unwrap()
                .is_some()
        );
        let short = from_config_with_env(&none, &f, Some("hunter2x")).unwrap_err();
        assert!(!short.to_string().contains("hunter2x"), "{short}");
        let missing = StaticTokensSection {
            file: Some("/nonexistent/nano-tokens.toml".into()),
        };
        assert!(matches!(
            from_config_with_env(&missing, &f, Some(TOKEN)).unwrap_err(),
            ConfigError::File { .. }
        ));
    }

    const ALPHA: &str = "alpha-token-alpha-token-alpha-token-0001";
    const BETA: &str = "beta-token-beta-token-beta-token-beta-0002";

    fn entry(name: &str, token: &str, extra: &str) -> String {
        format!(
            "[[token]]\nname = \"{name}\"\nhash = \"{}\"\n{extra}\n",
            hash_secret(token).unwrap()
        )
    }

    fn bearer(p: &StaticTokensProvider, t: &str) -> Result<Principal, AuthError> {
        auth(p, Some(&format!("Bearer {t}"))).unwrap()
    }

    #[test]
    fn hash_secret_is_sha256_hex_and_rejects_short() {
        let h = hash_secret(ALPHA).unwrap();
        assert!(h.starts_with(SHA256_PREFIX) && h.len() == SHA256_PREFIX.len() + 64);
        assert_eq!(h, hash_secret(&format!("{ALPHA}\n")).unwrap());
        // Same normalisation as the bearer parser: surrounding whitespace.
        assert_eq!(h, hash_secret(&format!("  {ALPHA} \t")).unwrap());
        assert!(!h.contains(ALPHA));
        let e = hash_secret("hunter2").unwrap_err();
        assert!(!e.to_string().contains("hunter2"));
        assert!(parse_hash(&h).is_some());
    }

    #[test]
    fn several_named_tokens_with_groups_and_tenants() {
        let toml = format!(
            "{}{}",
            entry("alpha", ALPHA, "groups = [\"ops\"]\ntenants = [\"t1\"]"),
            entry("beta", BETA, "")
        );
        let set = Arc::new(parse_tokens_file(toml.as_bytes()).unwrap());
        let p = StaticTokensProvider {
            source: Source::Fixed(set),
        };
        let a = bearer(&p, ALPHA).unwrap();
        assert_eq!(
            (a.id.as_str(), a.groups.clone(), a.tenants.clone()),
            ("alpha", vec!["ops".to_string()], vec!["t1".to_string()])
        );
        assert_eq!(bearer(&p, BETA).unwrap().id, "beta");
        assert_eq!(
            bearer(&p, "nope-nope-nope-nope-nope-nope-nope-nope")
                .unwrap_err()
                .reason,
            AuthFailureReason::InvalidCredential
        );
        let dbg = format!("{p:?}");
        assert!(!dbg.contains(ALPHA) && !dbg.contains(&hash_secret(ALPHA).unwrap()[7..]));
    }

    #[test]
    fn argon2_hashes_are_accepted() {
        use argon2::password_hash::{PasswordHasher, SaltString};
        let salt = SaltString::encode_b64(b"0123456789abcdef").unwrap();
        let phc = Argon2::default()
            .hash_password(ALPHA.as_bytes(), &salt)
            .unwrap()
            .to_string();
        let toml = format!("[[token]]\nname = \"argon\"\nhash = \"{phc}\"\n");
        let p = StaticTokensProvider {
            source: Source::Fixed(Arc::new(parse_tokens_file(toml.as_bytes()).unwrap())),
        };
        let parts_for = |tok: &str| {
            let mut h = HeaderMap::new();
            h.insert(
                axum::http::header::AUTHORIZATION,
                format!("Bearer {tok}").parse().unwrap(),
            );
            h
        };
        let expensive = |tok: &str| {
            let h = parts_for(tok);
            p.is_expensive(&RequestParts::new(&h, None, "/v2/topology", None))
        };
        // Uncached argon2 work is routed off the async workers.
        assert!(expensive(ALPHA));
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "argon");
        // Cached: verification is a digest compare, inline is fine.
        assert!(!expensive(ALPHA));
        assert!(expensive(BETA));
        // Second call is served from the verified-digest cache.
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "argon");
        assert_eq!(p.snapshot().argon2_verified.lock().unwrap().len(), 1);
        assert!(bearer(&p, BETA).is_err());
        // Failures are never cached (the cache stays bounded).
        assert_eq!(p.snapshot().argon2_verified.lock().unwrap().len(), 1);
    }

    #[test]
    fn argon2_hashes_with_unusable_salts_are_rejected_at_parse() {
        use argon2::password_hash::{PasswordHasher, SaltString};
        let salt = SaltString::encode_b64(b"0123456789abcdef").unwrap();
        let phc = Argon2::default()
            .hash_password(ALPHA.as_bytes(), &salt)
            .unwrap()
            .to_string();
        let good_salt = salt.as_str().to_string();
        // Too short once decoded (4 chars = 3 bytes), not valid B64, and
        // longer than argon2's 64-byte decode buffer: PHC parsing accepts
        // the shape, argon2 can never verify against it.
        for bad in ["AAAA", "AAAAAAA*AAAA", &"A".repeat(90)] {
            let h = phc.replace(&good_salt, bad);
            let toml = format!("[[token]]\nname = \"argon\"\nhash = \"{h}\"\n");
            assert!(parse_tokens_file(toml.as_bytes()).is_err(), "salt {bad:?}");
        }
    }

    #[test]
    fn token_set_debug_omits_verification_cache() {
        let phc = argon2_phc(ALPHA, argon2::Params::new(8, 1, 1, None).unwrap());
        let toml = format!("[[token]]\nname = \"argon\"\nhash = \"{phc}\"\n");
        let p = StaticTokensProvider {
            source: Source::Fixed(Arc::new(parse_tokens_file(toml.as_bytes()).unwrap())),
        };
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "argon");
        let dbg = format!("{:?} {:?}", p.snapshot(), p);
        assert!(!dbg.contains("argon2_verified"), "{dbg}");
        assert!(!dbg.contains(&phc), "{dbg}");
    }

    #[test]
    fn duplicate_argon2_secret_resolves_to_first_entry_regardless_of_cache_order() {
        let cheap = || argon2::Params::new(8, 1, 1, None).unwrap();
        let toml = format!(
            "[[token]]\nname = \"first\"\nhash = \"{}\"\n[[token]]\nname = \"second\"\nhash = \"{}\"\n",
            argon2_phc(ALPHA, cheap()),
            argon2_phc(ALPHA, cheap())
        );
        let set = parse_tokens_file(toml.as_bytes()).unwrap();
        let digest: [u8; 32] = Sha256::digest(ALPHA.as_bytes()).into();
        // A concurrent interleaving left the cache ordered [1, 0].
        *set.argon2_verified.lock().unwrap() = vec![(digest, 1), (digest, 0)];
        assert_eq!(matched_name(find_match(&set, ALPHA.as_bytes())), "first");
        // An uncached scan caches only the first match.
        let fresh = parse_tokens_file(toml.as_bytes()).unwrap();
        assert_eq!(matched_name(find_match(&fresh, ALPHA.as_bytes())), "first");
        assert_eq!(*fresh.argon2_verified.lock().unwrap(), vec![(digest, 0)]);
    }

    fn matched_name(o: MatchOutcome<'_>) -> &str {
        match o {
            MatchOutcome::Matched(t) => &t.name,
            other => panic!("expected a match, got {other:?}"),
        }
    }

    #[test]
    fn sha256_miss_is_no_match_even_when_argon2_slots_are_full() {
        let toml = format!(
            "[[token]]\nname = \"sha\"\nhash = \"{}\"\n",
            hash_secret(ALPHA).unwrap()
        );
        let set = parse_tokens_file(toml.as_bytes()).unwrap();
        let _held: Vec<_> = (0..MAX_CONCURRENT_ARGON2_VERIFIES)
            .map_while(|_| Argon2Slot::try_acquire(&set.argon2_in_flight))
            .collect();
        assert!(matches!(find_match(&set, b"wrong"), MatchOutcome::NoMatch));
        assert_eq!(matched_name(find_match(&set, ALPHA.as_bytes())), "sha");
    }

    #[test]
    fn saturated_scan_never_selects_a_later_identity() {
        let phc = argon2_phc(ALPHA, argon2::Params::new(8, 1, 1, None).unwrap());
        let toml = format!(
            "[[token]]\nname = \"argon\"\nhash = \"{phc}\"\n[[token]]\nname = \"sha\"\nhash = \"{}\"\n",
            hash_secret(ALPHA).unwrap()
        );
        let set = parse_tokens_file(toml.as_bytes()).unwrap();
        let held: Vec<_> = (0..MAX_CONCURRENT_ARGON2_VERIFIES)
            .map_while(|_| Argon2Slot::try_acquire(&set.argon2_in_flight))
            .collect();
        assert!(matches!(
            find_match(&set, ALPHA.as_bytes()),
            MatchOutcome::Saturated
        ));
        drop(held);
        assert_eq!(matched_name(find_match(&set, ALPHA.as_bytes())), "argon");
    }

    #[test]
    fn sha256_before_argon2_still_matches_when_saturated() {
        let phc = argon2_phc(ALPHA, argon2::Params::new(8, 1, 1, None).unwrap());
        let toml = format!(
            "[[token]]\nname = \"sha\"\nhash = \"{}\"\n[[token]]\nname = \"argon\"\nhash = \"{phc}\"\n",
            hash_secret(ALPHA).unwrap()
        );
        let set = parse_tokens_file(toml.as_bytes()).unwrap();
        let _held: Vec<_> = (0..MAX_CONCURRENT_ARGON2_VERIFIES)
            .map_while(|_| Argon2Slot::try_acquire(&set.argon2_in_flight))
            .collect();
        assert_eq!(matched_name(find_match(&set, ALPHA.as_bytes())), "sha");
    }

    #[test]
    fn argon2_work_is_admission_controlled() {
        let phc = argon2_phc(ALPHA, argon2::Params::new(8, 1, 1, None).unwrap());
        let toml = format!("[[token]]\nname = \"argon\"\nhash = \"{phc}\"\n");
        let set = parse_tokens_file(toml.as_bytes()).unwrap();
        let held: Vec<_> = (0..MAX_CONCURRENT_ARGON2_VERIFIES)
            .map_while(|_| Argon2Slot::try_acquire(&set.argon2_in_flight))
            .collect();
        assert_eq!(held.len(), MAX_CONCURRENT_ARGON2_VERIFIES);
        assert!(matches!(
            find_match(&set, ALPHA.as_bytes()),
            MatchOutcome::Saturated
        ));
        drop(held);
        // Slots are released, so the same bearer now verifies.
        assert_eq!(matched_name(find_match(&set, ALPHA.as_bytes())), "argon");
    }

    #[test]
    fn incomplete_or_unsupported_argon2_hashes_are_rejected() {
        for phc in [
            "$argon2id$v=19$m=19456,t=2,p=1",
            "$argon2id$v=19$m=19456,t=2,p=1$MDEyMzQ1Njc4OWFiY2RlZg",
            "$argon2id$v=18$m=19456,t=2,p=1$MDEyMzQ1Njc4OWFiY2RlZg$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "$argon2x$v=19$m=19456,t=2,p=1$MDEyMzQ1Njc4OWFiY2RlZg$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "$argon2id$v=19$m=19456,t=2,p=1$MDEyMzQ1Njc4OWFiY2RlZg$AAA",
        ] {
            let toml = format!("[[token]]\nname = \"x\"\nhash = \"{phc}\"\n");
            assert!(
                parse_tokens_file(toml.as_bytes()).is_err(),
                "{phc} accepted"
            );
        }
    }

    /// Publishes a complete fixture by atomic replacement (write a sibling temp
    /// file, then rename), so the file watcher never observes a truncated,
    /// half-written file.
    fn publish(path: &std::path::Path, contents: impl AsRef<[u8]>) -> std::io::Result<()> {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, contents)?;
        std::fs::rename(&tmp, path)
    }

    fn argon2_phc(secret: &str, params: argon2::Params) -> String {
        use argon2::password_hash::{PasswordHasher, SaltString};
        let salt = SaltString::encode_b64(b"0123456789abcdef").unwrap();
        Argon2::new(argon2::Algorithm::Argon2id, argon2::Version::V0x13, params)
            .hash_password(secret.as_bytes(), &salt)
            .unwrap()
            .to_string()
    }

    #[test]
    fn argon2_entries_are_bounded_in_count_and_cost() {
        let cheap = || argon2::Params::new(8, 1, 1, None).unwrap();
        let mut toml = String::new();
        for n in 0..MAX_ARGON2_TOKENS {
            let phc = argon2_phc(&format!("{ALPHA}{n}"), cheap());
            toml.push_str(&format!("[[token]]\nname = \"a{n}\"\nhash = \"{phc}\"\n"));
        }
        assert!(parse_tokens_file(toml.as_bytes()).is_ok());
        let phc = argon2_phc(BETA, cheap());
        toml.push_str(&format!("[[token]]\nname = \"extra\"\nhash = \"{phc}\"\n"));
        assert!(
            parse_tokens_file(toml.as_bytes())
                .unwrap_err()
                .contains("argon2 entries")
        );

        // Over-cost parameters are rejected (checked by parsing, not hashing,
        // so the test does not itself pay the cost).
        for (m, t, p) in [
            (MAX_ARGON2_M_COST_KIB + 1, 1, 1),
            (8 * (MAX_ARGON2_P_COST + 1), MAX_ARGON2_T_COST + 1, 1),
            (8 * (MAX_ARGON2_P_COST + 1), 1, MAX_ARGON2_P_COST + 1),
        ] {
            let phc = format!(
                "$argon2id$v=19$m={m},t={t},p={p}$MDEyMzQ1Njc4OWFiY2RlZg$\
                 AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            );
            let toml = format!("[[token]]\nname = \"x\"\nhash = \"{phc}\"\n");
            assert!(
                parse_tokens_file(toml.as_bytes()).is_err(),
                "m={m} t={t} p={p} accepted"
            );
        }
    }

    #[test]
    fn malformed_files_are_rejected_without_contents() {
        let h = hash_secret(ALPHA).unwrap();
        for bad in [
            "not toml [[".to_string(),
            format!("[[token]]\nname = \"\"\nhash = \"{h}\"\n"),
            format!(
                "[[token]]\nname = \"a\"\nhash = \"{h}\"\n[[token]]\nname = \"a\"\nhash = \"{h}\"\n"
            ),
            "[[token]]\nname = \"a\"\nhash = \"plaintext-secret-value\"\n".to_string(),
            "[[token]]\nname = \"a\"\nhash = \"sha256:zz\"\n".to_string(),
            format!("[[token]]\nname = \"a\"\nhash = \"{h}\"\ntoken = \"x\"\n"),
        ] {
            let e = parse_tokens_file(bad.as_bytes()).unwrap_err();
            assert!(
                !e.contains("plaintext-secret-value") && !e.contains(&h),
                "{e}"
            );
        }
        assert!(parse_tokens_file(b"").unwrap().names().is_empty());
    }

    #[test]
    fn file_backed_bearer_is_always_expensive_across_reloads() {
        // A reload between `is_expensive` and `authenticate` must not let an
        // argon2 verification escape the gate: classification is conservative
        // for file-backed sets, even when the current file has no argon2 entry.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.toml");
        publish(&path, entry("beta", BETA, "")).unwrap();
        let files = WatchedFileFactory::new(std::time::Duration::from_millis(20));
        let section = StaticTokensSection {
            file: Some(path.clone()),
        };
        let p = from_config_with_env(&section, &files, None)
            .unwrap()
            .unwrap();
        for t in [BETA, ALPHA] {
            let mut h = HeaderMap::new();
            h.insert(
                axum::http::header::AUTHORIZATION,
                format!("Bearer {t}").parse().unwrap(),
            );
            assert!(p.is_expensive(&RequestParts::new(&h, None, "/x", None)));
        }
        let mut h = HeaderMap::new();
        h.insert(
            axum::http::header::AUTHORIZATION,
            "Bearer ".parse().unwrap(),
        );
        assert!(!p.is_expensive(&RequestParts::new(&h, None, "/x", None)));
    }

    /// A reload replaces the whole set, and with it the verified-digest
    /// cache: an argon2 bearer already served from the cache must be revoked
    /// once its entry is removed from the file.
    #[test]
    fn file_reload_revokes_cached_argon2_token() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.toml");
        let params = argon2::Params::new(8, 1, 1, None).unwrap();
        let argon = format!(
            "[[token]]\nname = \"argon\"\nhash = \"{}\"\n",
            argon2_phc(ALPHA, params)
        );
        publish(&path, format!("{argon}{}", entry("beta", BETA, ""))).unwrap();
        let files = WatchedFileFactory::new(std::time::Duration::from_millis(20));
        let section = StaticTokensSection {
            file: Some(path.clone()),
        };
        let p = from_config_with_env(&section, &files, None)
            .unwrap()
            .unwrap();
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "argon");
        // Served from the cache now.
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "argon");
        assert_eq!(p.snapshot().argon2_verified.lock().unwrap().len(), 1);

        // A reload that keeps the argon2 entry drops the cache, so the next
        // verification is classified expensive again.
        publish(&path, format!("{argon}{}", entry("gamma", BETA, ""))).unwrap();
        let Source::File(w) = &p.source else {
            panic!("file-backed")
        };
        assert_ne!(
            w.reload_now(),
            super::super::reload::ReloadOutcome::KeptLastGood
        );
        let mut h = HeaderMap::new();
        h.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {ALPHA}").parse().unwrap(),
        );
        assert!(p.is_expensive(&RequestParts::new(&h, None, "/x", None)));
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "argon");

        publish(&path, entry("beta", BETA, "")).unwrap();
        let Source::File(w) = &p.source else {
            panic!("file-backed")
        };
        // Either this call or the poller applies the new file; both swap the set.
        assert_ne!(
            w.reload_now(),
            super::super::reload::ReloadOutcome::KeptLastGood
        );
        assert!(bearer(&p, ALPHA).is_err());
        assert!(p.snapshot().argon2_verified.lock().unwrap().is_empty());
        assert_eq!(bearer(&p, BETA).unwrap().id, "beta");
    }

    #[tracing_test::traced_test]
    #[test]
    fn file_hot_reload_revokes_and_keeps_last_good() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.toml");
        publish(
            &path,
            format!("{}{}", entry("alpha", ALPHA, ""), entry("beta", BETA, "")),
        )
        .unwrap();
        let files = WatchedFileFactory::new(std::time::Duration::from_millis(20));
        let section = StaticTokensSection {
            file: Some(path.clone()),
        };
        // The file wins over the env shorthand.
        let p = from_config_with_env(&section, &files, Some(TOKEN))
            .unwrap()
            .unwrap();
        assert!(bearer(&p, TOKEN).is_err());
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "alpha");
        assert_eq!(bearer(&p, BETA).unwrap().id, "beta");

        // Remove beta: revoked within the poll period, alpha unaffected.
        publish(&path, entry("alpha", ALPHA, "")).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while bearer(&p, BETA).is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "revocation not applied"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "alpha");

        // A malformed file keeps the last good set.
        let Source::File(w) = &p.source else {
            panic!("file-backed")
        };
        publish(
            &path,
            format!("[[token]]\nname = \"x\"\nhash = \"{BETA}\"\n"),
        )
        .unwrap();
        let _ = w.reload_now();
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "alpha");
        assert!(bearer(&p, BETA).is_err());

        // So does a truncated argon2 hash that could never authenticate.
        publish(
            &path,
            "[[token]]\nname = \"x\"\nhash = \"$argon2id$v=19$m=19456,t=2,p=1\"\n",
        )
        .unwrap();
        let _ = w.reload_now();
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "alpha");

        assert!(!logs_contain(ALPHA));
        assert!(!logs_contain(BETA));
        assert!(!logs_contain(&hash_secret(ALPHA).unwrap()));
        assert!(!logs_contain(&hash_secret(BETA).unwrap()));
    }
}
