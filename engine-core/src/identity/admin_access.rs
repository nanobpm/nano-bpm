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

use std::collections::{BTreeMap, BTreeSet};

use super::{
    AuthorizationResourceType, EntityType, IdentityState, MembershipTarget, OwnerType,
    PermissionType, ResourceMatcher,
};

/// The principals (`USER`/`CLIENT`/`MAPPING_RULE`, as `(kind, id)`) that can
/// administer authorizations, and the groups through which some may
/// (`GROUP`, id): a group that holds the grant counts even without a
/// recorded member, since a token's groups claim can place a caller in it.
///
/// Permissions are aggregated per principal across every applicable grant
/// (direct, through its roles, and through its groups and their roles), as
/// the check itself unions matching records: `{CREATE, READ}` and
/// `{UPDATE, DELETE}` in two grants administer as well as one grant of all.
pub fn administrators(state: &IdentityState) -> BTreeSet<(EntityType, String)> {
    type Perms = BTreeSet<PermissionType>;
    let needed = AuthorizationResourceType::Authorization.supported();
    // Direct wildcard AUTHORIZATION grants, per owner.
    let mut direct: BTreeMap<(OwnerType, String), Perms> = BTreeMap::new();
    for auth in state.authorizations.values() {
        if auth.resource_type == AuthorizationResourceType::Authorization
            && auth.resource == ResourceMatcher::Any
            && auth.owner_type != OwnerType::Tenant
        {
            direct
                .entry((auth.owner_type, auth.owner_id.clone()))
                .or_default()
                .extend(auth.permissions.iter().copied());
        }
    }
    let entity_owner = |kind: EntityType| match kind {
        EntityType::User => Some(OwnerType::User),
        EntityType::Client => Some(OwnerType::Client),
        EntityType::MappingRule => Some(OwnerType::MappingRule),
        EntityType::Group => Some(OwnerType::Group),
        _ => None,
    };
    // Each principal's own grants plus those of its roles.
    let mut eff: BTreeMap<(EntityType, String), Perms> = BTreeMap::new();
    for ((owner, id), perms) in &direct {
        let kind = match owner {
            OwnerType::User => EntityType::User,
            OwnerType::Client => EntityType::Client,
            OwnerType::MappingRule => EntityType::MappingRule,
            OwnerType::Group => EntityType::Group,
            _ => continue,
        };
        eff.entry((kind, id.clone()))
            .or_default()
            .extend(perms.iter().copied());
    }
    for m in state.memberships.iter() {
        if m.target != MembershipTarget::Role || entity_owner(m.entity_type).is_none() {
            continue;
        }
        if let Some(perms) = direct.get(&(OwnerType::Role, m.target_id.clone())) {
            eff.entry((m.entity_type, m.entity_id.clone()))
                .or_default()
                .extend(perms.iter().copied());
        }
    }
    // Then the (role-inclusive) grants of each principal's groups.
    let groups: BTreeMap<(EntityType, String), Perms> = eff
        .iter()
        .filter(|((k, _), _)| *k == EntityType::Group)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for m in state.memberships.iter() {
        if m.target != MembershipTarget::Group || entity_owner(m.entity_type).is_none() {
            continue;
        }
        if let Some(perms) = groups.get(&(EntityType::Group, m.target_id.clone())) {
            eff.entry((m.entity_type, m.entity_id.clone()))
                .or_default()
                .extend(perms.iter().copied());
        }
    }
    eff.into_iter()
        .filter(|(_, perms)| needed.iter().all(|p| perms.contains(p)))
        .map(|(k, _)| k)
        .collect()
}

/// Whether some principal could administer authorizations under engine
/// enforcement ([`administrators`] is non-empty).
pub fn has_administrator(state: &IdentityState) -> bool {
    !administrators(state).is_empty()
}

/// [`has_administrator`], counting a `MAPPING_RULE` administrator only when
/// its rule's claim reaches the engine (`forwarded(claim_name)`): a claim the
/// gateway does not forward can never match the rule, so that administrator
/// is unreachable and enabling enforcement would lock everyone out. A grant
/// to a mapping rule that does not exist matches no caller either.
pub fn has_reachable_administrator(
    state: &IdentityState,
    forwarded: impl Fn(&str) -> bool,
) -> bool {
    administrators(state).into_iter().any(|(kind, id)| {
        kind != EntityType::MappingRule
            || state
                .mapping_rules
                .values()
                .any(|r| r.mapping_rule_id == id && forwarded(&r.claim_name))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::{Authorization, Membership};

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
    fn mapping_rule_administrator_needs_its_claim_forwarded() {
        let mut s = IdentityState::default();
        s.authorizations
            .insert(1, grant(1, OwnerType::MappingRule, "eng", true));
        s.mapping_rules.insert(
            "eng".into(),
            crate::identity::MappingRule {
                key: 2,
                mapping_rule_id: "eng".into(),
                name: String::new(),
                claim_name: "dept".into(),
                claim_value: "eng".into(),
            },
        );
        assert!(has_reachable_administrator(&s, |c| c == "dept"));
        assert!(!has_reachable_administrator(&s, |_| false));
        assert!(has_reachable_administrator(&s, |c| c == "dept"));
        // A non-mapping-rule administrator is reachable regardless.
        s.authorizations
            .insert(3, grant(3, OwnerType::User, "alice", true));
        assert!(has_reachable_administrator(&s, |_| false));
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

    fn split(key: u64, owner_type: OwnerType, owner: &str, half: bool) -> Authorization {
        let perms = AuthorizationResourceType::Authorization.supported();
        let mid = perms.len() / 2;
        let permissions = if half { &perms[..mid] } else { &perms[mid..] };
        let mut a = grant(key, owner_type, owner, true);
        a.permissions = permissions.iter().copied().collect();
        a
    }

    #[test]
    fn permissions_split_across_direct_grants_aggregate() {
        let mut s = IdentityState::default();
        s.authorizations
            .insert(1, split(1, OwnerType::User, "alice", true));
        assert!(!has_administrator(&s), "half the permissions is not enough");
        s.authorizations
            .insert(2, split(2, OwnerType::User, "alice", false));
        assert!(administrators(&s).contains(&(EntityType::User, "alice".into())));
    }

    #[test]
    fn permissions_split_across_role_and_group_aggregate() {
        let mut s = IdentityState::default();
        s.authorizations
            .insert(1, split(1, OwnerType::Role, "r", true));
        s.authorizations
            .insert(2, split(2, OwnerType::Group, "g", false));
        s.memberships.insert(member("r", EntityType::User, "alice"));
        assert!(!has_administrator(&s));
        s.memberships.insert(Membership {
            target: MembershipTarget::Group,
            target_id: "g".into(),
            entity_type: EntityType::User,
            entity_id: "alice".into(),
        });
        assert_eq!(
            administrators(&s).into_iter().collect::<Vec<_>>(),
            vec![(EntityType::User, "alice".to_string())]
        );
    }

    #[test]
    fn a_group_inherits_its_role_grants_for_its_members() {
        let mut s = IdentityState::default();
        s.authorizations
            .insert(1, grant(1, OwnerType::Role, "admin", true));
        s.memberships
            .insert(member("admin", EntityType::Group, "ops"));
        s.memberships.insert(Membership {
            target: MembershipTarget::Group,
            target_id: "ops".into(),
            entity_type: EntityType::User,
            entity_id: "bob".into(),
        });
        let admins = administrators(&s);
        assert!(admins.contains(&(EntityType::Group, "ops".into())));
        assert!(admins.contains(&(EntityType::User, "bob".into())));
    }
}
