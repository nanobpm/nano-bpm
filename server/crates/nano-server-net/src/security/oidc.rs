//! The `oidc` provider: JWT bearer tokens from one or more OpenID Connect
//! issuers (`[[security.oidc]]`). Phase 3 of epic #2533; this build refuses a
//! configured issuer as not yet supported.

use std::sync::Arc;

use super::config::OidcIssuerSection;
use super::{AuthError, AuthProvider, ConfigError, Principal, RequestParts, WatchedFileFactory};

pub const NAME: &str = "oidc";

/// Validates JWTs from the configured issuers. Not yet implemented: never
/// constructed by [`from_config`] in this build.
#[derive(Debug)]
pub struct OidcProvider {
    _private: (),
}

impl AuthProvider for OidcProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn authenticate(&self, _: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        None
    }
}

/// THE PLUG-IN SEAM for `oidc`: every `[[security.oidc]]` issuer.
/// Empty = `Ok(None)`; any issuer = not yet supported.
pub fn from_config(
    issuers: &[OidcIssuerSection],
    _files: &WatchedFileFactory,
) -> Result<Option<Arc<OidcProvider>>, ConfigError> {
    if issuers.is_empty() {
        Ok(None)
    } else {
        Err(ConfigError::NotYetSupported("security.oidc"))
    }
}

/// OIDC tokens are minted by the IdP, never hashed locally.
pub fn hash_secret(_secret: &str) -> Result<String, ConfigError> {
    Err(ConfigError::NotYetSupported("security hash (oidc)"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stub_seam() {
        let f = WatchedFileFactory::default();
        assert!(from_config(&[], &f).unwrap().is_none());
        let issuer = OidcIssuerSection {
            name: "a".into(),
            issuer: "https://idp".into(),
            audiences: vec![],
            client_id_claim: None,
            groups_claim: None,
            username_claim: None,
            prefer_username_claim: None,
            jwks_uri: None,
            additional_jwks_uris: vec![],
        };
        assert_eq!(
            from_config(&[issuer], &f).unwrap_err(),
            ConfigError::NotYetSupported("security.oidc")
        );
    }
}
