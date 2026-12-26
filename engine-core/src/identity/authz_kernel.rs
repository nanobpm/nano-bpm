//! The pure decision kernel of the engine authorization check (ADR 0071
//! section 4, https://github.com/nanobpm/nano-bpm/issues/2703).
//!
//! It mirrors Camunda's `CslAuthorizationCheck` skip logic followed by the
//! CSL permission check and `CslTenantCheck`, in that order:
//!
//! 1. an internal command passes (no permission or tenant check);
//! 2. an anonymous caller passes;
//! 3. a command with no principal is rejected only when authorizations are
//!    enabled, otherwise it passes;
//! 4. a principal must hold a matching authorization when authorizations are
//!    enabled (`FORBIDDEN` otherwise);
//! 5. then, when the request names a tenant and tenant checks are enabled,
//!    the principal must be assigned to it.
//!
//! The collector ([`super::authz`]) resolves the caller's owners, the identity
//! state's authorizations and the request into the dense inputs below. The
//! kernel takes no maps, strings, `Engine` or `State`, does no I/O and cannot
//! panic, so it can be model-checked (AGENTS.md "Write Provable Code"; Kani
//! harness `engine_authz_decide_sound_and_complete`).

/// What the collector knows about the command's caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    /// A command the engine or cluster generated itself.
    Internal,
    /// Camunda's `authorized_anonymous_user`.
    Anonymous,
    /// Neither a username nor a client id is present.
    NoPrincipal,
    /// A user or client principal.
    Principal,
}

/// What one authorization's resource side matches, resolved against the
/// request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Matcher {
    /// `*`: every resource id of the type.
    Any,
    /// A specific id; `true` when it equals the requested id.
    Id(bool),
    /// A property grant (8.9 user tasks); the index of the property.
    Property(usize),
}

/// One authorization, pre-resolved by the collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KernelAuth {
    /// The owner is one of the caller's effective owners.
    pub owner_matches: bool,
    /// Index of the resource type (`AuthorizationResourceType as usize`).
    pub resource_type: usize,
    /// The resource side.
    pub matcher: Matcher,
    /// Bit `i` set = the authorization includes `PermissionType::ALL[i]`.
    pub permissions: u64,
}

/// The required authorization of one check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    /// Index of the resource type.
    pub resource_type: usize,
    /// Index of the permission (`PermissionType as usize`).
    pub permission: usize,
    /// Bit `i` set = property `i` is declared by the check AND holds for the
    /// caller on the target (e.g. the caller is the task's assignee).
    pub properties: u32,
}

/// The tenant check input, computed by the collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantCheck {
    /// Tenant checks disabled, or the target carries no tenant.
    NotRequired,
    /// The caller is assigned to the target's tenant.
    Member,
    /// The caller is not assigned to the target's tenant.
    NotMember,
}

/// The kernel's decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Allowed without a permission check (internal, anonymous, or no
    /// principal with authorizations disabled, or a principal with
    /// authorizations disabled whose tenant check passed).
    Skip,
    /// Allowed by the authorization at this index.
    Allow(usize),
    /// No principal while authorizations are enabled.
    NoPrincipal,
    /// No matching authorization.
    Forbidden,
    /// The permission check passed but the tenant check failed.
    TenantDenied,
}

/// Whether `a` grants `req` (owner, type, permission bit and resource).
/// Total: an out-of-range permission or property index matches nothing.
pub fn grants(a: &KernelAuth, req: &Request) -> bool {
    let bit = match u32::try_from(req.permission)
        .ok()
        .and_then(|p| 1u64.checked_shl(p))
    {
        Some(b) => b,
        None => return false,
    };
    if !a.owner_matches || a.resource_type != req.resource_type || a.permissions & bit == 0 {
        return false;
    }
    match a.matcher {
        Matcher::Any => true,
        Matcher::Id(eq) => eq,
        Matcher::Property(p) => match u32::try_from(p).ok().and_then(|p| 1u32.checked_shl(p)) {
            Some(b) => req.properties & b != 0,
            None => false,
        },
    }
}

/// Decides one check. `enabled` is Camunda's
/// `camunda.security.authorizations.enabled`.
pub fn decide(
    enabled: bool,
    gate: Gate,
    auths: &[KernelAuth],
    req: &Request,
    tenant: TenantCheck,
) -> Verdict {
    match gate {
        Gate::Internal | Gate::Anonymous => return Verdict::Skip,
        Gate::NoPrincipal => {
            return if enabled {
                Verdict::NoPrincipal
            } else {
                Verdict::Skip
            };
        }
        Gate::Principal => {}
    }
    let mut allowed_by: Option<usize> = None;
    if enabled {
        let mut i = 0;
        while i < auths.len() {
            if matches!(auths.get(i), Some(a) if grants(a, req)) {
                allowed_by = Some(i);
                break;
            }
            i += 1;
        }
        if allowed_by.is_none() {
            return Verdict::Forbidden;
        }
    }
    if tenant == TenantCheck::NotMember {
        return Verdict::TenantDenied;
    }
    match allowed_by {
        Some(i) => Verdict::Allow(i),
        None => Verdict::Skip,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(owner: bool, rt: usize, m: Matcher, perms: u64) -> KernelAuth {
        KernelAuth {
            owner_matches: owner,
            resource_type: rt,
            matcher: m,
            permissions: perms,
        }
    }

    fn req(rt: usize, p: usize, props: u32) -> Request {
        Request {
            resource_type: rt,
            permission: p,
            properties: props,
        }
    }

    #[test]
    fn skip_logic_runs_before_any_check() {
        let r = req(0, 0, 0);
        for enabled in [false, true] {
            assert_eq!(
                decide(enabled, Gate::Internal, &[], &r, TenantCheck::NotMember),
                Verdict::Skip
            );
            assert_eq!(
                decide(enabled, Gate::Anonymous, &[], &r, TenantCheck::NotMember),
                Verdict::Skip
            );
        }
        assert_eq!(
            decide(true, Gate::NoPrincipal, &[], &r, TenantCheck::NotRequired),
            Verdict::NoPrincipal
        );
        assert_eq!(
            decide(false, Gate::NoPrincipal, &[], &r, TenantCheck::NotMember),
            Verdict::Skip
        );
    }

    #[test]
    fn permission_before_tenant() {
        let r = req(3, 5, 0);
        assert_eq!(
            decide(true, Gate::Principal, &[], &r, TenantCheck::NotMember),
            Verdict::Forbidden
        );
        let ok = [a(true, 3, Matcher::Any, 1 << 5)];
        assert_eq!(
            decide(true, Gate::Principal, &ok, &r, TenantCheck::NotMember),
            Verdict::TenantDenied
        );
        assert_eq!(
            decide(true, Gate::Principal, &ok, &r, TenantCheck::Member),
            Verdict::Allow(0)
        );
        // Authorizations disabled: only the tenant check applies.
        assert_eq!(
            decide(false, Gate::Principal, &[], &r, TenantCheck::NotMember),
            Verdict::TenantDenied
        );
        assert_eq!(
            decide(false, Gate::Principal, &[], &r, TenantCheck::NotRequired),
            Verdict::Skip
        );
    }

    #[test]
    fn matchers() {
        let r = req(1, 2, 0b010);
        let bit = 1 << 2;
        assert!(grants(&a(true, 1, Matcher::Id(true), bit), &r));
        assert!(!grants(&a(true, 1, Matcher::Id(false), bit), &r));
        assert!(grants(&a(true, 1, Matcher::Property(1), bit), &r));
        assert!(!grants(&a(true, 1, Matcher::Property(0), bit), &r));
        assert!(!grants(&a(false, 1, Matcher::Any, bit), &r));
        assert!(!grants(&a(true, 0, Matcher::Any, bit), &r));
        assert!(!grants(&a(true, 1, Matcher::Any, 1 << 3), &r));
    }

    #[test]
    fn out_of_range_indices_are_total() {
        let all = [a(true, 0, Matcher::Property(usize::MAX), u64::MAX)];
        for p in [64, usize::MAX] {
            assert_eq!(
                decide(
                    true,
                    Gate::Principal,
                    &all,
                    &req(0, p, u32::MAX),
                    TenantCheck::NotRequired
                ),
                Verdict::Forbidden
            );
        }
        assert_eq!(
            decide(
                true,
                Gate::Principal,
                &all,
                &req(0, 1, u32::MAX),
                TenantCheck::NotRequired
            ),
            Verdict::Forbidden
        );
    }
}

#[cfg(kani)]
mod kani_harness {
    use super::*;

    fn any_matcher() -> Matcher {
        match kani::any::<u8>() % 3 {
            0 => Matcher::Any,
            1 => Matcher::Id(kani::any()),
            _ => Matcher::Property(kani::any::<u8>() as usize),
        }
    }

    fn any_auth() -> KernelAuth {
        KernelAuth {
            owner_matches: kani::any(),
            resource_type: kani::any::<u8>() as usize,
            matcher: any_matcher(),
            permissions: kani::any(),
        }
    }

    fn any_gate() -> Gate {
        match kani::any::<u8>() % 4 {
            0 => Gate::Internal,
            1 => Gate::Anonymous,
            2 => Gate::NoPrincipal,
            _ => Gate::Principal,
        }
    }

    fn any_tenant() -> TenantCheck {
        match kani::any::<u8>() % 3 {
            0 => TenantCheck::NotRequired,
            1 => TenantCheck::Member,
            _ => TenantCheck::NotMember,
        }
    }

    /// `decide` is total and exact: skip logic first (internal, anonymous,
    /// no principal by the enabled flag), then `Allow(i)` only through the
    /// first granting authorization, `Forbidden` only when none grants, and
    /// `TenantDenied` only after the permission check passed (permission
    /// before tenant).
    #[kani::proof]
    #[kani::unwind(5)]
    fn engine_authz_decide_sound_and_complete() {
        let all = [any_auth(), any_auth(), any_auth()];
        let n: usize = kani::any();
        kani::assume(n <= all.len());
        let auths = &all[..n];
        let r = Request {
            resource_type: kani::any::<u8>() as usize,
            permission: kani::any(),
            properties: kani::any(),
        };
        let enabled: bool = kani::any();
        let gate = any_gate();
        let tenant = any_tenant();
        let v = decide(enabled, gate, auths, &r, tenant);
        if enabled && gate == Gate::Principal {
            let mut held = false;
            for j in 0..n {
                held |= grants(&auths[j], &r);
            }
            // No grant is `Forbidden`, never `TenantDenied`, whatever the
            // tenant (#2831).
            assert!(held || v == Verdict::Forbidden);
        }
        match gate {
            Gate::Internal | Gate::Anonymous => assert!(v == Verdict::Skip),
            Gate::NoPrincipal => {
                assert!(
                    v == if enabled {
                        Verdict::NoPrincipal
                    } else {
                        Verdict::Skip
                    }
                )
            }
            Gate::Principal => match v {
                Verdict::Allow(i) => {
                    assert!(enabled && i < n && tenant != TenantCheck::NotMember);
                    assert!(grants(&auths[i], &r));
                    for j in 0..i {
                        assert!(!grants(&auths[j], &r));
                    }
                    kani::cover!(i > 0);
                }
                Verdict::Forbidden => {
                    assert!(enabled);
                    kani::cover!(tenant == TenantCheck::NotMember);
                    for j in 0..n {
                        assert!(!grants(&auths[j], &r));
                    }
                    kani::cover!(n > 0);
                }
                Verdict::TenantDenied => {
                    assert!(tenant == TenantCheck::NotMember);
                    // Permission before tenant (#2831): with authorizations
                    // enabled, a tenant denial implies a matching grant.
                    if enabled {
                        let mut held = false;
                        for j in 0..n {
                            held |= grants(&auths[j], &r);
                        }
                        assert!(held);
                    }
                    kani::cover!(enabled);
                }
                Verdict::Skip => assert!(!enabled && tenant != TenantCheck::NotMember),
                Verdict::NoPrincipal => panic!("principal never yields NoPrincipal"),
            },
        }
    }
}
