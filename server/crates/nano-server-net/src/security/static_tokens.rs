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

use std::sync::Arc;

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

/// The name of the token `NANOBPM_API_TOKEN` provides.
pub const DEFAULT_TOKEN_NAME: &str = "default";

/// The prefix of a SHA-256 token hash.
pub const SHA256_PREFIX: &str = "sha256:";
/// A stored token hash.
#[derive(Clone, PartialEq, Eq)]
enum TokenHash {
    Sha256([u8; 32]),
    /// A validated argon2 PHC string.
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

/// The parsed tokens file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TokenSet {
    tokens: Vec<NamedToken>,
}

impl TokenSet {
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
    if !phc.algorithm.as_str().starts_with("argon2") {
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
        let hash = parse_hash(&e.hash).ok_or_else(|| format!("token #{i}: unrecognised hash"))?;
        tokens.push(NamedToken {
            name: e.name,
            groups: e.groups,
            tenants: e.tenants,
            hash,
        });
    }
    Ok(TokenSet { tokens })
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
            source: Source::Fixed(Arc::new(TokenSet {
                tokens: vec![NamedToken {
                    name: DEFAULT_TOKEN_NAME.into(),
                    groups: Vec::new(),
                    tenants: Vec::new(),
                    hash: TokenHash::Sha256(Sha256::digest(secret.as_bytes()).into()),
                }],
            })),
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
/// digest is compared through the canonical [`crate::secret_eq`].
fn find_match<'a>(set: &'a TokenSet, token: &[u8]) -> Option<&'a NamedToken> {
    let token_digest: [u8; 32] = Sha256::digest(token).into();
    let mut matched: Option<&NamedToken> = None;
    for t in &set.tokens {
        let ok = match &t.hash {
            TokenHash::Sha256(h) => crate::secret_eq(&token_digest, h),
            TokenHash::Argon2(phc) => PasswordHash::new(phc)
                .map(|p| Argon2::default().verify_password(token, &p).is_ok())
                .unwrap_or(false),
        };
        if ok && matched.is_none() {
            matched = Some(t);
        }
    }
    matched
}

impl AuthProvider for StaticTokensProvider {
    fn name(&self) -> &str {
        NAME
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
            Some(t) => {
                let mut p = Principal::new(t.name.clone(), PrincipalKind::Client, NAME);
                p.groups = t.groups.clone();
                p.tenants = t.tenants.clone();
                Ok(p)
            }
            None => Err(AuthError::new(NAME, AuthFailureReason::InvalidCredential)),
        })
    }
}

/// Validates the `NANOBPM_API_TOKEN` value: blank = unset; shorter than
/// [`MIN_API_TOKEN_LEN`] = error (never echoing the token).
pub fn token_from_env_value(env: Option<&str>) -> Result<Option<String>, ConfigError> {
    crate::remote_auth::validate_api_token(env).map_err(ConfigError::Invalid)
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
    let secret = secret.trim_end_matches(['\r', '\n']);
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
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "argon");
        assert!(bearer(&p, BETA).is_err());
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

    #[tracing_test::traced_test]
    #[test]
    fn file_hot_reload_revokes_and_keeps_last_good() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.toml");
        std::fs::write(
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
        std::fs::write(&path, entry("alpha", ALPHA, "")).unwrap();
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
        std::fs::write(
            &path,
            format!("[[token]]\nname = \"x\"\nhash = \"{BETA}\"\n"),
        )
        .unwrap();
        let _ = w.reload_now();
        assert_eq!(bearer(&p, ALPHA).unwrap().id, "alpha");
        assert!(bearer(&p, BETA).is_err());

        assert!(!logs_contain(ALPHA));
        assert!(!logs_contain(BETA));
        assert!(!logs_contain(&hash_secret(ALPHA).unwrap()));
        assert!(!logs_contain(&hash_secret(BETA).unwrap()));
    }
}
