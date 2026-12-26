//! The explicit `none` provider: admits every request as an anonymous
//! principal. It exists for deliberately open deployments (a sealed network,
//! a demo) and is only ever built when `"none"` is listed in
//! `[security] providers`; missing configuration never produces it. It logs a
//! loud warning when built.

use super::{AuthError, AuthProvider, Principal, PrincipalKind, RequestParts};

pub const NAME: &str = "none";

/// Admits everyone. See the module docs.
#[derive(Debug)]
pub struct NoneProvider {
    _private: (),
}

impl NoneProvider {
    /// Builds the provider, logging a warning that authentication is off.
    pub fn new_logged() -> Self {
        tracing::warn!(
            "security provider `none` is configured: EVERY request is admitted \
             without a credential. Only use this on a sealed network."
        );
        eprintln!(
            "WARNING: security provider `none` is configured: every request is \
             admitted without a credential"
        );
        Self { _private: () }
    }
}

impl AuthProvider for NoneProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn authenticate(&self, _: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        Some(Ok(Principal::builtin(
            "anonymous",
            PrincipalKind::Anonymous,
            NAME,
        )))
    }
}
