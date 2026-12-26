//! The pure decision kernel of the grants authorizer (epic #2533, phase 5a).
//!
//! The collector ([`super::authorizer::GrantsAuthorizer`]) resolves strings
//! (principal id, groups, tenants, resource ids) into the dense inputs below;
//! [`decide`] then takes the decision without maps, strings, I/O or panics,
//! so it can be model-checked (AGENTS.md "Write Provable Code").

/// One grant, pre-resolved against the request by the collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KernelGrant {
    /// The grant's owner (principal id, one of its groups or tenants) matches
    /// the requesting principal.
    pub owner_matches: bool,
    /// Index of the grant's resource type in `ResourceType::ALL`.
    pub resource_type: usize,
    /// The grant covers the requested resource id (wildcard, or the id is
    /// listed).
    pub covers_id: bool,
    /// Bit `i` set = the grant includes `Action::ALL[i]`.
    pub permissions: u32,
}

/// The multi-tenancy check outcome, computed by the collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantCheck {
    /// Checks disabled, or the resource carries no tenant.
    NotRequired,
    /// The principal is a member of the resource's tenant.
    Member,
    /// The principal is not a member of the resource's tenant.
    NotMember,
}

/// The kernel verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Allowed by the grant at this index.
    Allow(usize),
    /// No applicable grant (deny by default).
    NoGrant,
    /// The tenant check failed.
    WrongTenant,
}

/// Decides one request: the tenant check first, then the first grant whose
/// owner matches, whose resource type equals `resource_type`, which covers
/// the id and includes the action bit `action`. Total: an out-of-range
/// `action` matches no grant.
pub fn decide(
    grants: &[KernelGrant],
    resource_type: usize,
    action: usize,
    tenant: TenantCheck,
) -> Verdict {
    if tenant == TenantCheck::NotMember {
        return Verdict::WrongTenant;
    }
    let bit = match u32::try_from(action).ok().and_then(|a| 1u32.checked_shl(a)) {
        Some(b) => b,
        None => return Verdict::NoGrant,
    };
    let mut i = 0;
    while i < grants.len() {
        if let Some(g) = grants.get(i)
            && g.owner_matches
            && g.covers_id
            && g.resource_type == resource_type
            && g.permissions & bit != 0
        {
            return Verdict::Allow(i);
        }
        i += 1;
    }
    Verdict::NoGrant
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(owner: bool, rt: usize, id: bool, perms: u32) -> KernelGrant {
        KernelGrant {
            owner_matches: owner,
            resource_type: rt,
            covers_id: id,
            permissions: perms,
        }
    }

    #[test]
    fn empty_denies() {
        assert_eq!(
            decide(&[], 0, 0, TenantCheck::NotRequired),
            Verdict::NoGrant
        );
    }

    #[test]
    fn matching_grant_allows() {
        let grants = [g(false, 1, true, 1), g(true, 1, true, 0b10)];
        assert_eq!(
            decide(&grants, 1, 1, TenantCheck::Member),
            Verdict::Allow(1)
        );
        assert_eq!(decide(&grants, 1, 0, TenantCheck::Member), Verdict::NoGrant);
        assert_eq!(decide(&grants, 2, 1, TenantCheck::Member), Verdict::NoGrant);
    }

    #[test]
    fn id_not_covered_denies() {
        assert_eq!(
            decide(&[g(true, 0, false, 1)], 0, 0, TenantCheck::NotRequired),
            Verdict::NoGrant
        );
    }

    #[test]
    fn wrong_tenant_denies_even_with_grant() {
        assert_eq!(
            decide(&[g(true, 0, true, 1)], 0, 0, TenantCheck::NotMember),
            Verdict::WrongTenant
        );
    }

    #[test]
    fn out_of_range_action_is_total() {
        assert_eq!(
            decide(
                &[g(true, 0, true, u32::MAX)],
                0,
                32,
                TenantCheck::NotRequired
            ),
            Verdict::NoGrant
        );
        assert_eq!(
            decide(
                &[g(true, 0, true, u32::MAX)],
                0,
                usize::MAX,
                TenantCheck::NotRequired
            ),
            Verdict::NoGrant
        );
    }
}

#[cfg(kani)]
mod kani_harness {
    use super::*;

    fn any_grant() -> KernelGrant {
        KernelGrant {
            owner_matches: kani::any(),
            resource_type: kani::any::<u8>() as usize,
            covers_id: kani::any(),
            permissions: kani::any(),
        }
    }

    fn any_tenant() -> TenantCheck {
        match kani::any::<u8>() % 3 {
            0 => TenantCheck::NotRequired,
            1 => TenantCheck::Member,
            _ => TenantCheck::NotMember,
        }
    }

    /// `decide` is total and sound: it allows only through an in-range grant
    /// that matches owner, type, id and action, with no earlier matching
    /// grant, never when the tenant check fails, and denies only when no
    /// grant matches.
    #[kani::proof]
    #[kani::unwind(5)]
    fn authorizer_decide_sound_and_complete() {
        let all = [any_grant(), any_grant(), any_grant()];
        let n: usize = kani::any();
        kani::assume(n <= all.len());
        let grants = &all[..n];
        let rt = kani::any::<u8>() as usize;
        let action: usize = kani::any();
        let tenant = any_tenant();
        let matches = |x: &KernelGrant| {
            action < 32
                && x.owner_matches
                && x.covers_id
                && x.resource_type == rt
                && x.permissions & (1u32 << action) != 0
        };
        match decide(grants, rt, action, tenant) {
            Verdict::Allow(i) => {
                assert!(i < n);
                assert!(tenant != TenantCheck::NotMember);
                assert!(matches(&grants[i]));
                for j in 0..i {
                    assert!(!matches(&grants[j]));
                }
                kani::cover!(i > 0);
            }
            Verdict::WrongTenant => {
                assert!(tenant == TenantCheck::NotMember);
                kani::cover!(n > 0);
            }
            Verdict::NoGrant => {
                assert!(tenant != TenantCheck::NotMember);
                for j in 0..n {
                    assert!(!matches(&grants[j]));
                }
                kani::cover!(n > 0);
            }
        }
    }
}
