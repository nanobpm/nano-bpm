//! Who could administer authorizations once engine enforcement is on
//! (#4083). Enabling enforcement while no principal can grant permissions
//! would lock every caller out for good (the policy only rolls forward), so
//! the gateway refuses to enable it unless [`administrators`] is non-empty.
//!
//! A principal administers authorizations when it reaches, directly or
//! through a group, role or mapping rule, a grant of every permission on
//! every `AUTHORIZATION` resource (`resourceId = "*"`), as the built-in
//! `admin` role holds. `TENANT`-owned grants give nothing (as in the check
//! itself, [`super::authz`]).

use std::collections::BTreeSet;

use super::{
    AuthorizationResourceType, EntityType, IdentityState, MembershipTarget, OwnerType,
    ResourceMatcher,
};

/// The principals (`USER`/`CLIENT`/`MAPPING_RULE`, as `(kind, id)`) that can
/// administer authorizations, and the groups through which some may
/// (`GROUP`, id): a group that holds the grant counts even without a
/// recorded member, since a token's groups claim can place a caller in it.
pub fn administrators(state: &IdentityState) -> BTreeSet<(EntityType, String)> {
    let needed = AuthorizationResourceType::Authorization.supported();
    let mut out = BTreeSet::new();
    for auth in state.authorizations.values() {
        let covers = auth.resource_type == AuthorizationResourceType::Authorization
            && auth.resource == ResourceMatcher::Any
            && needed.iter().all(|p| auth.permissions.contains(p));
        if !covers {
            continue;
        }
        match auth.owner_type {
            OwnerType::User => {
                out.insert((EntityType::User, auth.owner_id.clone()));
            }
            OwnerType::Client => {
                out.insert((EntityType::Client, auth.owner_id.clone()));
            }
            OwnerType::MappingRule => {
                out.insert((EntityType::MappingRule, auth.owner_id.clone()));
            }
            OwnerType::Group => {
                out.insert((EntityType::Group, auth.owner_id.clone()));
            }
            OwnerType::Role => {
                for m in state.memberships.iter() {
                    if m.target == MembershipTarget::Role && m.target_id == auth.owner_id {
                        out.insert((m.entity_type, m.entity_id.clone()));
                    }
                }
            }
            OwnerType::Tenant => {}
        }
    }
    out
}

/// Whether some principal could administer authorizations under engine
/// enforcement ([`administrators`] is non-empty).
pub fn has_administrator(state: &IdentityState) -> bool {
    !administrators(state).is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::{Authorization, Membership, PermissionType};

    fn grant(key: u64, owner_type: OwnerType, owner: &str, all: bool) -> Authorization {
        let perms = AuthorizationResourceType::Authorization.supported();
        let permissions = if all {
            perms.iter().copied().collect()
        } else {
            [PermissionType::Read].into_iter().collect()
        };
        Authorization {
            key,
            owner_type,
            owner_id: owner.into(),
            resource_type: AuthorizationResourceType::Authorization,
            resource: ResourceMatcher::Any,
            permissions,
        }
    }

    fn member(role: &str, kind: EntityType, id: &str) -> Membership {
        Membership {
            target: MembershipTarget::Role,
            target_id: role.into(),
            entity_type: kind,
            entity_id: id.into(),
        }
    }

    #[test]
    fn empty_state_has_no_administrator() {
        assert!(!has_administrator(&IdentityState::default()));
    }

    #[test]
    fn a_role_grant_counts_only_through_its_members() {
        let mut s = IdentityState::default();
        s.authorizations
            .insert(1, grant(1, OwnerType::Role, "admin", true));
        assert!(
            !has_administrator(&s),
            "a role with no member admits no one"
        );
        s.memberships
            .insert(member("admin", EntityType::User, "alice"));
        assert_eq!(
            administrators(&s).into_iter().collect::<Vec<_>>(),
            vec![(EntityType::User, "alice".to_string())]
        );
        s.memberships
            .insert(member("other", EntityType::User, "bob"));
        assert_eq!(administrators(&s).len(), 1, "other roles grant nothing");
    }

    #[test]
    fn partial_scoped_or_tenant_grants_do_not_count() {
        let mut s = IdentityState::default();
        s.authorizations
            .insert(1, grant(1, OwnerType::User, "alice", false));
        let mut scoped = grant(2, OwnerType::User, "bob", true);
        scoped.resource = ResourceMatcher::Id("x".into());
        s.authorizations.insert(2, scoped);
        let mut other = grant(3, OwnerType::User, "carol", true);
        other.resource_type = AuthorizationResourceType::User;
        s.authorizations.insert(3, other);
        s.authorizations
            .insert(4, grant(4, OwnerType::Tenant, "t", true));
        assert!(!has_administrator(&s));
    }

    #[test]
    fn direct_principal_and_group_grants_count() {
        for owner in [
            OwnerType::User,
            OwnerType::Client,
            OwnerType::Group,
            OwnerType::MappingRule,
        ] {
            let mut s = IdentityState::default();
            s.authorizations.insert(1, grant(1, owner, "x", true));
            assert!(has_administrator(&s), "{owner:?}");
        }
    }
}
