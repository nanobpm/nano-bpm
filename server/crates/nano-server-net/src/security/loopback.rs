//! The `loopback` provider: today's same-host exemption (issue #2299).
//!
//! A request from a loopback peer is admitted without a credential unless it
//! carries a forwarding header (a local reverse proxy fronting remote clients),
//! a non-loopback `Origin` (DNS rebinding from a browser), or a non-loopback
//! `Host` / `:authority` that is not in the allow list. Otherwise it abstains,
//! so the next provider decides. Drop `loopback` from `[security] providers`
//! to switch the exemption off.

use super::{AuthError, AuthProvider, Principal, PrincipalKind, RequestParts};
use crate::remote_auth::{FORWARDING_HEADERS, host_permits_loopback, origin_permits_loopback};

pub const NAME: &str = "loopback";

/// The loopback exemption.
#[derive(Debug, Clone, Default)]
pub struct LoopbackProvider {
    /// Extra browser origins trusted for loopback requests (explicit entries
    /// only; a wildcard `"*"` grants no trust).
    pub allowed_origins: Vec<String>,
    /// Extra `Host` names (lower-case, no port) trusted for loopback requests.
    pub allowed_hosts: Vec<String>,
}

impl AuthProvider for LoopbackProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        let proxied = FORWARDING_HEADERS
            .iter()
            .any(|h| req.headers.contains_key(*h));
        (req.peer_is_loopback
            && !proxied
            && origin_permits_loopback(&self.allowed_origins, req.headers)
            && host_permits_loopback(&self.allowed_hosts, req.headers, req.uri_authority))
        .then(|| {
            Ok(Principal::builtin(
                "loopback",
                PrincipalKind::Loopback,
                NAME,
            ))
        })
    }

    fn serves_remote(&self) -> bool {
        false
    }
}

/// Requests admitted without a credential (webhook ingress, an app's
/// agentic WebSocket upgrade, optionally `/metrics`). Abstains on every other
/// request. The predicate sees the whole [`RequestParts`] so an exemption can
/// be scoped to a method and headers, not just a path.
pub struct ExemptPaths {
    pub exempt: Box<dyn Fn(&RequestParts<'_>) -> bool + Send + Sync>,
}

/// The provider name recorded for an exempt request.
pub const EXEMPT_NAME: &str = "exempt";

impl AuthProvider for ExemptPaths {
    fn name(&self) -> &str {
        EXEMPT_NAME
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        (self.exempt)(req).then(|| {
            Ok(Principal::builtin(
                "anonymous",
                PrincipalKind::Anonymous,
                EXEMPT_NAME,
            ))
        })
    }

    fn serves_remote(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderMap;

    use super::*;

    fn run(p: &LoopbackProvider, peer: &str, h: &[(&'static str, &str)]) -> bool {
        let mut headers = HeaderMap::new();
        for (k, v) in h {
            headers.insert(*k, v.parse().unwrap());
        }
        p.authenticate(&RequestParts::new(
            &headers,
            Some(peer.parse().unwrap()),
            "/",
            None,
        ))
        .is_some()
    }

    #[test]
    fn loopback_rules() {
        let p = LoopbackProvider::default();
        assert!(run(&p, "127.0.0.1", &[]));
        assert!(run(&p, "::ffff:127.0.0.1", &[("host", "localhost:8080")]));
        assert!(!run(&p, "10.0.0.1", &[]));
        assert!(!run(&p, "127.0.0.1", &[("x-forwarded-for", "1.2.3.4")]));
        assert!(!run(&p, "127.0.0.1", &[("origin", "http://evil.example")]));
        assert!(!run(&p, "127.0.0.1", &[("host", "evil.example")]));
        assert!(!p.serves_remote());
    }
}
