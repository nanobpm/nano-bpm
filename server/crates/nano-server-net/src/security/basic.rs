//! The `basic` provider: `Authorization: Basic` users from a hot-reloaded file
//! (`[security.basic] file`). Phase 4 of epic #2533; this build refuses a
//! configured file as not yet supported.

use std::sync::Arc;

use super::config::BasicSection;
use super::{AuthError, AuthProvider, ConfigError, Principal, RequestParts, WatchedFileFactory};

pub const NAME: &str = "basic";

/// Authenticates Basic credentials. Not yet implemented: never constructed by
/// [`from_config`] in this build.
#[derive(Debug)]
pub struct BasicProvider {
    _private: (),
}

impl AuthProvider for BasicProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn authenticate(&self, _: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        None
    }
}

/// THE PLUG-IN SEAM for `basic`. No `file` = `Ok(None)`; a file = not yet
/// supported.
pub fn from_config(
    section: &BasicSection,
    _files: &WatchedFileFactory,
) -> Result<Option<Arc<BasicProvider>>, ConfigError> {
    if section.file.is_some() {
        Err(ConfigError::NotYetSupported("security.basic.file"))
    } else {
        Ok(None)
    }
}

/// Hashes a password for the users file (`security hash --kind password`).
/// Not yet supported (phase 4).
pub fn hash_secret(_secret: &str) -> Result<String, ConfigError> {
    Err(ConfigError::NotYetSupported(
        "security hash --kind password",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stub_seam() {
        let f = WatchedFileFactory::default();
        assert!(from_config(&BasicSection::default(), &f).unwrap().is_none());
        let s = BasicSection {
            file: Some("/u".into()),
        };
        assert_eq!(
            from_config(&s, &f).unwrap_err(),
            ConfigError::NotYetSupported("security.basic.file")
        );
        assert!(hash_secret("pw").is_err());
    }
}
