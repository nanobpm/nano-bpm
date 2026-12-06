//! The grants-based authorizer (`[security.authorizations]`). Phase 5a of epic
//! #2533; this build refuses `enabled = true` as not yet supported. With
//! authorizations disabled the gate uses [`super::authz::AllowAuthenticated`].

use std::sync::Arc;

use super::authz::{Action, Authorizer, Decision, Resource};
use super::config::AuthorizationsSection;
use super::{ConfigError, Principal, WatchedFileFactory};

/// The grants authorizer. Not yet implemented: never constructed by
/// [`from_config`] in this build.
#[derive(Debug)]
pub struct GrantsAuthorizer {
    _private: (),
}

impl Authorizer for GrantsAuthorizer {
    fn authorize(&self, _: &Principal, _: &Action, _: &Resource) -> Decision {
        Decision::Deny
    }
}

/// THE PLUG-IN SEAM for authorizations. `enabled = false` = `Ok(None)` (the
/// gate then uses `AllowAuthenticated`); `enabled = true` = not yet supported.
pub fn from_config(
    section: &AuthorizationsSection,
    _files: &WatchedFileFactory,
) -> Result<Option<Arc<GrantsAuthorizer>>, ConfigError> {
    if section.enabled {
        Err(ConfigError::NotYetSupported("security.authorizations"))
    } else {
        Ok(None)
    }
}

/// Grants hold no secrets.
pub fn hash_secret(_secret: &str) -> Result<String, ConfigError> {
    Err(ConfigError::NotYetSupported(
        "security hash (authorizations)",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stub_seam() {
        let f = WatchedFileFactory::default();
        assert!(
            from_config(&AuthorizationsSection::default(), &f)
                .unwrap()
                .is_none()
        );
        let s = AuthorizationsSection {
            enabled: true,
            ..Default::default()
        };
        assert_eq!(
            from_config(&s, &f).unwrap_err(),
            ConfigError::NotYetSupported("security.authorizations")
        );
    }
}
