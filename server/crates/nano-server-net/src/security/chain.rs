//! The ordered provider chain.
//!
//! [`ProviderChain::authenticate`] is the impure collector: it asks providers
//! in order and records each answer as a dense [`Verdict`]. [`decide`] is the
//! pure, total kernel that turns the verdict slice into the chain decision. The
//! collector stops at the first non-abstaining provider, which is equivalent to
//! running the kernel over every verdict (pinned by the equivalence proptest
//! below), but never pays for providers it does not need.

use std::sync::Arc;

use super::{AuthError, AuthFailureReason, AuthProvider, Principal, RequestParts};

/// One provider's answer, without payload: the kernel's dense input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// `None`: not my credential type.
    Abstain,
    /// `Some(Ok(_))`.
    Accept,
    /// `Some(Err(_))`.
    Reject,
}

/// The kernel's decision: which provider decided, and how.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainDecision {
    /// Provider `i` authenticated the request.
    Accept(usize),
    /// Provider `i` rejected the request (no fall-through).
    Reject(usize),
    /// Every provider abstained: unauthenticated.
    NoMatch,
}

/// The pure chain kernel: the first non-abstaining verdict decides. Total: no
/// panics, no unchecked indexing, an explicit bounded loop.
pub fn decide(verdicts: &[Verdict]) -> ChainDecision {
    let mut i = 0;
    while i < verdicts.len() {
        match verdicts.get(i) {
            Some(Verdict::Accept) => return ChainDecision::Accept(i),
            Some(Verdict::Reject) => return ChainDecision::Reject(i),
            Some(Verdict::Abstain) | None => {}
        }
        i += 1;
    }
    ChainDecision::NoMatch
}

/// The chain's outcome for one request.
#[derive(Debug, Clone, PartialEq)]
pub enum ChainOutcome {
    Authenticated(Principal),
    Rejected(AuthError),
    /// No provider recognised a credential.
    Unauthenticated,
}

/// An ordered list of providers, evaluated first to last.
#[derive(Clone, Default)]
pub struct ProviderChain {
    providers: Vec<Arc<dyn AuthProvider>>,
}

impl std::fmt::Debug for ProviderChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.names()).finish()
    }
}

impl ProviderChain {
    pub fn new(providers: Vec<Arc<dyn AuthProvider>>) -> Self {
        Self { providers }
    }

    /// The provider names, in evaluation order.
    pub fn names(&self) -> Vec<&str> {
        self.providers.iter().map(|p| p.name()).collect()
    }

    /// Whether any provider can authenticate callers from beyond this host
    /// (the fail-closed startup check).
    pub fn serves_remote(&self) -> bool {
        self.providers.iter().any(|p| p.serves_remote())
    }

    /// The `WWW-Authenticate` challenges of the chain's providers, in order,
    /// always ending with `Bearer` (deduplicated).
    pub fn challenges(&self) -> Vec<&'static str> {
        let mut out: Vec<&'static str> = Vec::new();
        for p in &self.providers {
            if let Some(c) = p.challenge()
                && !out.contains(&c)
            {
                out.push(c);
            }
        }
        if !out.contains(&"Bearer") {
            out.push("Bearer");
        }
        out
    }

    /// Whether evaluating the chain on `req` may run a CPU-expensive check.
    /// Mirrors the short-circuit of [`Self::authenticate`]: a cheap provider
    /// that decides (an exempt path, a loopback peer) before any expensive
    /// one means the request never reaches the expensive check.
    pub fn is_expensive(&self, req: &RequestParts<'_>) -> bool {
        for p in &self.providers {
            if p.is_expensive(req) {
                return true;
            }
            if p.claims(req) {
                return false;
            }
        }
        false
    }

    /// Runs the chain: collect verdicts in order (stopping at the first
    /// non-abstain), then let the kernel decide.
    pub fn authenticate(&self, req: &RequestParts<'_>) -> ChainOutcome {
        let mut verdicts = Vec::with_capacity(self.providers.len());
        let mut decided: Option<Result<Principal, AuthError>> = None;
        for p in &self.providers {
            // An external identity claiming a reserved built-in id (e.g. an
            // OIDC `sub` of `loopback`) is rejected, never admitted.
            let answer = match p.authenticate(req) {
                Some(Ok(pr)) if pr.claims_reserved_id() => Some(Err(AuthError::new(
                    pr.provider,
                    AuthFailureReason::InvalidCredential,
                ))),
                a => a,
            };
            match answer {
                None => verdicts.push(Verdict::Abstain),
                Some(r) => {
                    verdicts.push(if r.is_ok() {
                        Verdict::Accept
                    } else {
                        Verdict::Reject
                    });
                    decided = Some(r);
                    break;
                }
            }
        }
        match (decide(&verdicts), decided) {
            (ChainDecision::Accept(_), Some(Ok(p))) => ChainOutcome::Authenticated(p),
            (ChainDecision::Reject(_), Some(Err(e))) => ChainOutcome::Rejected(e),
            // NoMatch, or (unreachable) a kernel/collector disagreement: fail
            // closed.
            _ => ChainOutcome::Unauthenticated,
        }
    }
}

/// The error recorded when no provider recognised a credential.
pub fn no_match_error() -> AuthError {
    AuthError::new("chain", AuthFailureReason::MissingCredential)
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderMap;
    use proptest::prelude::*;

    use super::*;
    use crate::security::PrincipalKind;

    struct Fixed(&'static str, Verdict);

    impl AuthProvider for Fixed {
        fn name(&self) -> &str {
            self.0
        }
        fn authenticate(&self, _: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
            match self.1 {
                Verdict::Abstain => None,
                Verdict::Accept => Some(Ok(Principal::new(self.0, PrincipalKind::Client, self.0))),
                Verdict::Reject => Some(Err(AuthError::new(
                    self.0,
                    AuthFailureReason::InvalidCredential,
                ))),
            }
        }
    }

    /// The reference semantics: a straightforward "first non-abstain wins".
    fn reference(v: &[Verdict]) -> ChainDecision {
        v.iter()
            .enumerate()
            .find(|(_, v)| **v != Verdict::Abstain)
            .map_or(ChainDecision::NoMatch, |(i, v)| match v {
                Verdict::Accept => ChainDecision::Accept(i),
                _ => ChainDecision::Reject(i),
            })
    }

    fn verdict() -> impl Strategy<Value = Verdict> {
        prop_oneof![
            Just(Verdict::Abstain),
            Just(Verdict::Accept),
            Just(Verdict::Reject)
        ]
    }

    /// Expensive only if `basic` is reached: a cheap provider that decides
    /// first (exempt path, loopback) keeps the fast path.
    #[test]
    fn is_expensive_respects_short_circuit() {
        use crate::security::basic::{BasicProvider, UsersFile};
        use crate::security::loopback::ExemptPaths;
        let basic: Arc<dyn AuthProvider> =
            Arc::new(BasicProvider::new(Arc::new(UsersFile::default())).unwrap());
        let exempt: Arc<dyn AuthProvider> = Arc::new(ExemptPaths {
            exempt: Box::new(|r: &RequestParts<'_>| r.path == "/health"),
        });
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Basic YTpi".parse().unwrap());
        let at = |path| RequestParts::new(&headers, None, path, None);
        let chain = ProviderChain::new(vec![exempt.clone(), basic.clone()]);
        assert!(!chain.is_expensive(&at("/health")));
        assert!(chain.is_expensive(&at("/v2/topology")));
        let accept = Arc::new(Fixed("cheap", Verdict::Accept));
        assert!(!ProviderChain::new(vec![accept, basic.clone()]).is_expensive(&at("/x")));
        let abstain = Arc::new(Fixed("cheap", Verdict::Abstain));
        assert!(ProviderChain::new(vec![abstain, basic]).is_expensive(&at("/x")));
    }

    /// A provider whose verification is costly (OIDC signature checks) and
    /// that counts how often it verifies.
    struct Verifying(std::sync::atomic::AtomicUsize);

    impl AuthProvider for Verifying {
        fn name(&self) -> &str {
            "verifying"
        }
        fn authenticate(&self, _: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Some(Ok(Principal::new("v", PrincipalKind::Client, "v")))
        }
        fn claims(&self, _: &RequestParts<'_>) -> bool {
            true
        }
    }

    /// The cost preflight routes via `claims`, never `authenticate`, so a
    /// credential is verified exactly once per request.
    #[test]
    fn is_expensive_never_verifies() {
        let v = Arc::new(Verifying(std::sync::atomic::AtomicUsize::new(0)));
        let chain = ProviderChain::new(vec![v.clone() as Arc<dyn AuthProvider>]);
        let headers = HeaderMap::new();
        let req = RequestParts::new(&headers, None, "/x", None);
        assert!(!chain.is_expensive(&req));
        assert_eq!(v.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        let _ = chain.authenticate(&req);
        assert_eq!(v.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn empty_chain_is_no_match() {
        assert_eq!(decide(&[]), ChainDecision::NoMatch);
    }

    #[test]
    fn reject_does_not_fall_through() {
        use Verdict::*;
        assert_eq!(decide(&[Abstain, Reject, Accept]), ChainDecision::Reject(1));
        assert_eq!(decide(&[Abstain, Accept, Reject]), ChainDecision::Accept(1));
        assert_eq!(decide(&[Abstain, Abstain]), ChainDecision::NoMatch);
    }

    proptest! {
        #[test]
        fn kernel_matches_reference(v in proptest::collection::vec(verdict(), 0..8)) {
            prop_assert_eq!(decide(&v), reference(&v));
        }

        /// The short-circuiting collector agrees with the kernel over every
        /// provider's verdict.
        #[test]
        fn collector_matches_kernel(v in proptest::collection::vec(verdict(), 0..8)) {
            const NAMES: [&str; 8] = ["p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7"];
            let providers: Vec<Arc<dyn AuthProvider>> = v
                .iter()
                .enumerate()
                .map(|(i, v)| Arc::new(Fixed(NAMES[i], *v)) as Arc<dyn AuthProvider>)
                .collect();
            let chain = ProviderChain::new(providers);
            let headers = HeaderMap::new();
            let out = chain.authenticate(&RequestParts::new(&headers, None, "/", None));
            let expected = match decide(&v) {
                ChainDecision::Accept(i) => ChainOutcome::Authenticated(
                    Principal::new(NAMES[i], PrincipalKind::Client, NAMES[i]),
                ),
                ChainDecision::Reject(i) => ChainOutcome::Rejected(
                    AuthError::new(NAMES[i], AuthFailureReason::InvalidCredential),
                ),
                ChainDecision::NoMatch => ChainOutcome::Unauthenticated,
            };
            prop_assert_eq!(out, expected);
        }
    }
}

#[cfg(kani)]
mod kani_harness {
    use super::*;
    use crate::security::PrincipalKind;

    fn any_verdict() -> Verdict {
        match kani::any::<u8>() % 3 {
            0 => Verdict::Abstain,
            1 => Verdict::Accept,
            _ => Verdict::Reject,
        }
    }

    /// The chain kernel is total and decides by the first non-abstain verdict.
    #[kani::proof]
    #[kani::unwind(6)]
    fn chain_decide_first_non_abstain() {
        let v = [any_verdict(), any_verdict(), any_verdict(), any_verdict()];
        let n: usize = kani::any();
        kani::assume(n <= v.len());
        let slice = &v[..n];
        let (i, expected) = match decide(slice) {
            ChainDecision::Accept(i) => (i, Verdict::Accept),
            ChainDecision::Reject(i) => (i, Verdict::Reject),
            ChainDecision::NoMatch => (usize::MAX, Verdict::Abstain),
        };
        match decide(slice) {
            ChainDecision::Accept(_) | ChainDecision::Reject(_) => {
                assert!(i < n);
                // The decision carries the selected verdict's polarity: a
                // Reject is never reported as an Accept, nor the reverse.
                assert!(slice[i] == expected);
                let mut j = 0;
                while j < i {
                    assert!(slice[j] == Verdict::Abstain);
                    j += 1;
                }
                kani::cover!(i > 0);
                kani::cover!(expected == Verdict::Reject);
            }
            ChainDecision::NoMatch => {
                let mut j = 0;
                while j < n {
                    assert!(slice[j] == Verdict::Abstain);
                    j += 1;
                }
                kani::cover!(n > 0);
            }
        }
    }

    struct Named(&'static str);

    impl AuthProvider for Named {
        fn name(&self) -> &str {
            "oidc"
        }
        fn authenticate(&self, _: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
            Some(Ok(
                Principal::new(self.0, PrincipalKind::User, "oidc").with_namespace("oidc:corp")
            ))
        }
    }

    /// An external identity carrying a reserved built-in id is rejected at
    /// authentication, for every reserved id.
    #[test]
    fn external_identity_with_reserved_id_is_rejected() {
        let h = HeaderMap::new();
        let req = RequestParts::new(&h, None, "/v2/topology", None);
        for id in crate::security::RESERVED_PRINCIPAL_IDS {
            let c = ProviderChain::new(vec![Arc::new(Named(id))]);
            assert_eq!(
                c.authenticate(&req),
                ChainOutcome::Rejected(AuthError::new(
                    "oidc",
                    AuthFailureReason::InvalidCredential
                )),
                "{id}"
            );
        }
        let c = ProviderChain::new(vec![Arc::new(Named("alice"))]);
        assert!(matches!(
            c.authenticate(&req),
            ChainOutcome::Authenticated(_)
        ));
    }
}
