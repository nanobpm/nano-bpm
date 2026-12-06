//! The `static-tokens` provider: bearer tokens compared in constant time.
//!
//! Today it holds one token, `default`, from `NANOBPM_API_TOKEN` (at least
//! [`MIN_API_TOKEN_LEN`] characters). `[security.static-tokens] file` (a
//! hot-reloaded, hashed multi-token file) is phase 2 of epic #2533 and is
//! refused as not yet supported by [`from_config`].

use std::sync::Arc;

use super::config::StaticTokensSection;
use super::{
    AuthError, AuthFailureReason, AuthProvider, ConfigError, Principal, PrincipalKind,
    RequestParts, WatchedFileFactory,
};
pub use crate::remote_auth::{API_TOKEN_ENV, MIN_API_TOKEN_LEN};

pub const NAME: &str = "static-tokens";

/// The name of the token `NANOBPM_API_TOKEN` provides.
pub const DEFAULT_TOKEN_NAME: &str = "default";

/// One named token.
#[derive(Clone)]
pub struct NamedToken {
    pub name: String,
    secret: Arc<str>,
}

impl std::fmt::Debug for NamedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamedToken")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Bearer-token authentication against a set of named tokens.
#[derive(Debug, Clone)]
pub struct StaticTokensProvider {
    tokens: Vec<NamedToken>,
}

impl StaticTokensProvider {
    /// A provider holding the single token `default`.
    pub fn single(secret: &str) -> Self {
        Self {
            tokens: vec![NamedToken {
                name: DEFAULT_TOKEN_NAME.into(),
                secret: Arc::from(secret),
            }],
        }
    }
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
        // Compare against every token (no early exit) so timing does not
        // reveal which, if any, matched.
        let mut matched: Option<&NamedToken> = None;
        for t in &self.tokens {
            if crate::secret_eq(presented.as_bytes(), t.secret.as_bytes()) && matched.is_none() {
                matched = Some(t);
            }
        }
        Some(match matched {
            Some(t) => Ok(Principal::new(t.name.clone(), PrincipalKind::Client, NAME)),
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
/// - `file` present: not yet supported (phase 2).
/// - otherwise: the env token as token `default`, or `Ok(None)` when unset.
pub fn from_config_with_env(
    section: &StaticTokensSection,
    _files: &WatchedFileFactory,
    env_token: Option<&str>,
) -> Result<Option<Arc<StaticTokensProvider>>, ConfigError> {
    if section.file.is_some() {
        return Err(ConfigError::NotYetSupported("security.static-tokens.file"));
    }
    Ok(token_from_env_value(env_token)?.map(|t| Arc::new(StaticTokensProvider::single(&t))))
}

/// Hashes a token for the tokens file (`security hash --kind token`).
/// Not yet supported: the hashed tokens file is phase 2.
pub fn hash_secret(_secret: &str) -> Result<String, ConfigError> {
    Err(ConfigError::NotYetSupported("security hash --kind token"))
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
        let file = StaticTokensSection {
            file: Some("/x".into()),
        };
        assert_eq!(
            from_config_with_env(&file, &f, Some(TOKEN)).unwrap_err(),
            ConfigError::NotYetSupported("security.static-tokens.file")
        );
        assert!(matches!(
            hash_secret("x"),
            Err(ConfigError::NotYetSupported(_))
        ));
    }
}
