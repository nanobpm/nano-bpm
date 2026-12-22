//! `GET /authentication/me` and `POST /authentication/me/authorizations/search`
//! for the request's caller.
//!
//! Camunda's `BasicCamundaUserService`/`OidcCamundaUserService` answer from
//! the authenticated principal: its username, display name and email, the
//! tenants, groups and roles it belongs to, and the components it may access.
//! Nano resolves the same from the caller's claims and the folded identity
//! state. Authorization enforcement is not active (ADR 0071), so — exactly as
//! Camunda with authorizations disabled — every component is authorized
//! (`["*"]`) and the own-authorizations search reports
//! `authorizationsEnabled: false`.

use std::collections::{BTreeSet, HashMap};

use nanobpmn_engine_core::{
    CallerClaims,
    identity::{EntityType, IdentityState, MembershipTarget, OwnerType},
};

use super::IdentityProblem;
use super::{results::tenant_result, search::authorizations_where};
use crate::{models, types::Nullable};

/// The client id the anonymous principal carries (ADR 0071).
const ANONYMOUS: &str = "anonymous";

/// Whether the caller is anonymous: no authenticated principal at all (no
/// security configured), or the `anonymous` principal.
fn is_anonymous(caller: Option<&CallerClaims>) -> bool {
    match caller {
        None => true,
        Some(c) => {
            c.authorized_username.is_none()
                && c.authorized_client_id
                    .as_deref()
                    .is_none_or(|id| id == ANONYMOUS)
        }
    }
}

/// The caller's principal: `(entity type, id)`.
fn principal(caller: &CallerClaims) -> Option<(EntityType, &str)> {
    if let Some(u) = caller.authorized_username.as_deref() {
        return Some((EntityType::User, u));
    }
    caller
        .authorized_client_id
        .as_deref()
        .map(|c| (EntityType::Client, c))
}

/// The ids the caller is (transitively) a member of, Camunda's
/// `authenticatedGroupIds` / `authenticatedRoleIds` / `authenticatedTenantIds`:
/// direct memberships of the principal and of its mapping rules, groups via
/// the token's groups claim too, roles and tenants via groups and roles.
struct Memberships {
    groups: BTreeSet<String>,
    roles: BTreeSet<String>,
    tenants: BTreeSet<String>,
    mapping_rules: BTreeSet<String>,
}

fn targets(
    s: &IdentityState,
    target: MembershipTarget,
    ty: EntityType,
    ids: &BTreeSet<String>,
) -> BTreeSet<String> {
    s.memberships
        .iter()
        .filter(|m| m.target == target && m.entity_type == ty && ids.contains(&m.entity_id))
        .map(|m| m.target_id.clone())
        .collect()
}

fn memberships(s: &IdentityState, caller: &CallerClaims) -> Memberships {
    let mut out = Memberships {
        groups: BTreeSet::new(),
        roles: BTreeSet::new(),
        tenants: caller.authorized_tenants.iter().cloned().collect(),
        mapping_rules: BTreeSet::new(),
    };
    // Mapping rules whose claim the token carries (values are claim JSON).
    for r in s.mapping_rules.values() {
        let hit = caller
            .user_token_claims
            .get(&r.claim_name)
            .is_some_and(|v| claim_holds(v, &r.claim_value));
        if hit {
            out.mapping_rules.insert(r.mapping_rule_id.clone());
        }
    }
    let Some((ty, id)) = principal(caller) else {
        return out;
    };
    let me: BTreeSet<String> = std::iter::once(id.to_string()).collect();
    for target in [
        MembershipTarget::Group,
        MembershipTarget::Role,
        MembershipTarget::Tenant,
    ] {
        let set = match target {
            MembershipTarget::Group => &mut out.groups,
            MembershipTarget::Role => &mut out.roles,
            MembershipTarget::Tenant => &mut out.tenants,
        };
        set.extend(targets(s, target, ty, &me));
        set.extend(targets(
            s,
            target,
            EntityType::MappingRule,
            &out.mapping_rules,
        ));
    }
    out.groups.extend(caller.user_groups_claims.iter().cloned());
    let roles_via_groups = targets(s, MembershipTarget::Role, EntityType::Group, &out.groups);
    out.roles.extend(roles_via_groups);
    let via_groups = targets(s, MembershipTarget::Tenant, EntityType::Group, &out.groups);
    let via_roles = targets(s, MembershipTarget::Tenant, EntityType::Role, &out.roles);
    out.tenants.extend(via_groups);
    out.tenants.extend(via_roles);
    out
}

/// Whether a claim (its JSON text) holds `value`: equal as a string, or an
/// array containing it.
fn claim_holds(json: &str, value: &str) -> bool {
    match serde_json::from_str::<serde_json::Value>(json) {
        Ok(serde_json::Value::String(s)) => s == value,
        Ok(serde_json::Value::Array(a)) => a.iter().any(|v| v.as_str() == Some(value)),
        Ok(other) => serde_json::to_string(&other).is_ok_and(|t| t == value),
        Err(_) => json == value,
    }
}

/// `GET /authentication/me`. `canLogout` is false here: a per-request
/// credential has no session to end. The gateway sets it for a request that
/// carries a console login session (#2706).
pub fn current_user(s: &IdentityState, caller: Option<&CallerClaims>) -> models::CamundaUserResult {
    let all = vec![nanobpmn_engine_core::identity::WILDCARD.to_string()];
    let (Some(c), false) = (caller, is_anonymous(caller)) else {
        return models::CamundaUserResult {
            is_anonymous: true,
            username: Nullable::Null,
            display_name: Nullable::Null,
            email: Nullable::Null,
            authorized_components: all,
            tenants: Vec::new(),
            groups: Vec::new(),
            roles: Vec::new(),
            sales_plan_type: Nullable::Null,
            c8_links: HashMap::new(),
            can_logout: false,
        };
    };
    let id = principal(c)
        .map(|(_, id)| id.to_string())
        .unwrap_or_default();
    let user = c
        .authorized_username
        .as_deref()
        .and_then(|u| s.users.get(u));
    let display = user
        .map(|u| u.name.as_str())
        .filter(|n| !n.is_empty())
        .unwrap_or(&id)
        .to_string();
    let email = user
        .map(|u| u.email.as_str())
        .filter(|e| !e.is_empty())
        .map_or(Nullable::Null, |e| Nullable::Present(e.to_string()));
    let m = memberships(s, c);
    let tenants = m
        .tenants
        .iter()
        .map(|t| match s.tenants.get(t) {
            Some(e) => tenant_result(e),
            None => models::TenantResult {
                name: t.clone(),
                tenant_id: t.clone(),
                description: Nullable::Null,
            },
        })
        .collect();
    models::CamundaUserResult {
        is_anonymous: false,
        username: Nullable::Present(id),
        display_name: Nullable::Present(display),
        email,
        authorized_components: all,
        tenants,
        groups: m.groups.into_iter().collect(),
        roles: m.roles.into_iter().collect(),
        sales_plan_type: Nullable::Null,
        c8_links: HashMap::new(),
        can_logout: false,
    }
}

/// `POST /authentication/me/authorizations/search`: the authorizations owned
/// by the caller, its groups, roles and mapping rules.
pub fn search_own_authorizations(
    s: &IdentityState,
    caller: Option<&CallerClaims>,
    q: Option<&models::AuthorizationSearchQuery>,
) -> Result<models::OwnAuthorizationSearchResult, IdentityProblem> {
    let owners: BTreeSet<(OwnerType, String)> = match caller.filter(|_| !is_anonymous(caller)) {
        None => BTreeSet::new(),
        Some(c) => {
            let m = memberships(s, c);
            let mut o = BTreeSet::new();
            if let Some((ty, id)) = principal(c) {
                let ot = match ty {
                    EntityType::User => OwnerType::User,
                    _ => OwnerType::Client,
                };
                o.insert((ot, id.to_string()));
            }
            o.extend(m.groups.into_iter().map(|g| (OwnerType::Group, g)));
            o.extend(m.roles.into_iter().map(|r| (OwnerType::Role, r)));
            o.extend(
                m.mapping_rules
                    .into_iter()
                    .map(|r| (OwnerType::MappingRule, r)),
            );
            o
        }
    };
    let rows = s
        .authorizations
        .values()
        .filter(|a| owners.contains(&(a.owner_type, a.owner_id.clone())));
    let (items, page) = authorizations_where(rows, q)?;
    Ok(models::OwnAuthorizationSearchResult {
        page,
        items,
        authorizations_enabled: false,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, reason = "tests")]

    use nanobpmn_engine_core::identity::{
        AuthorizationResourceType, AuthorizationSpec, IdentityCommand as C, Membership,
        PermissionType, ResourceMatcher,
    };

    use super::*;

    fn state(commands: Vec<C>) -> IdentityState {
        let mut s = IdentityState::default();
        let mut key = 0;
        for c in commands {
            let records = s
                .decide(&c, false, &mut || {
                    key += 1;
                    key
                })
                .expect("command accepted");
            for r in &records {
                s.apply(r, 0);
            }
        }
        s
    }

    fn member(target: MembershipTarget, target_id: &str, ty: EntityType, id: &str) -> C {
        C::AddMember(Membership {
            target,
            target_id: target_id.into(),
            entity_type: ty,
            entity_id: id.into(),
        })
    }

    fn named(f: fn(String, String, String) -> C, id: &str) -> C {
        f(id.into(), id.to_uppercase(), String::new())
    }

    fn fixture() -> IdentityState {
        state(vec![
            C::CreateUser {
                username: "alice".into(),
                name: "Alice".into(),
                email: "alice@example.com".into(),
                password_hash: String::new(),
            },
            named(
                |group_id, name, description| C::CreateGroup {
                    group_id,
                    name,
                    description,
                },
                "ops",
            ),
            named(
                |role_id, name, description| C::CreateRole {
                    role_id,
                    name,
                    description,
                },
                "auditor",
            ),
            named(
                |tenant_id, name, description| C::CreateTenant {
                    tenant_id,
                    name,
                    description,
                },
                "acme",
            ),
            member(MembershipTarget::Group, "ops", EntityType::User, "alice"),
            member(MembershipTarget::Role, "auditor", EntityType::Group, "ops"),
            member(
                MembershipTarget::Tenant,
                "acme",
                EntityType::Role,
                "auditor",
            ),
            C::CreateAuthorization(AuthorizationSpec {
                owner_type: OwnerType::Role,
                owner_id: "auditor".into(),
                resource_type: AuthorizationResourceType::ProcessDefinition,
                resource: ResourceMatcher::from_resource_id("*"),
                permissions: [PermissionType::ReadProcessDefinition].into(),
            }),
            C::CreateAuthorization(AuthorizationSpec {
                owner_type: OwnerType::User,
                owner_id: "bob".into(),
                resource_type: AuthorizationResourceType::ProcessDefinition,
                resource: ResourceMatcher::from_resource_id("*"),
                permissions: [PermissionType::ReadProcessDefinition].into(),
            }),
        ])
    }

    fn alice() -> CallerClaims {
        CallerClaims {
            authorized_username: Some("alice".into()),
            ..CallerClaims::default()
        }
    }

    #[test]
    fn anonymous_caller_is_anonymous_with_every_component() {
        let s = fixture();
        for caller in [
            None,
            Some(CallerClaims {
                authorized_client_id: Some(ANONYMOUS.into()),
                ..CallerClaims::default()
            }),
        ] {
            let me = current_user(&s, caller.as_ref());
            assert!(me.is_anonymous);
            assert_eq!(me.username, Nullable::Null);
            assert_eq!(me.authorized_components, vec!["*".to_string()]);
            assert!(!me.can_logout);
            let own = search_own_authorizations(&s, caller.as_ref(), None).unwrap();
            assert!(own.items.is_empty());
            assert!(!own.authorizations_enabled);
        }
    }

    #[test]
    fn user_resolves_transitive_groups_roles_and_tenants() {
        let s = fixture();
        let me = current_user(&s, Some(&alice()));
        assert!(!me.is_anonymous);
        assert_eq!(me.username, Nullable::Present("alice".into()));
        assert_eq!(me.display_name, Nullable::Present("Alice".into()));
        assert_eq!(me.email, Nullable::Present("alice@example.com".into()));
        assert_eq!(me.groups, vec!["ops".to_string()]);
        assert_eq!(me.roles, vec!["auditor".to_string()]);
        let tenants: Vec<_> = me.tenants.iter().map(|t| t.tenant_id.as_str()).collect();
        assert_eq!(tenants, vec!["acme"]);
        assert!(!me.can_logout);
    }

    #[test]
    fn own_authorizations_are_those_of_the_principal_and_its_memberships() {
        let s = fixture();
        let own = search_own_authorizations(&s, Some(&alice()), None).unwrap();
        let owners: Vec<_> = own.items.iter().map(|a| a.owner_id.as_str()).collect();
        assert_eq!(owners, vec!["auditor"], "bob's grant is not alice's");
        assert!(!own.authorizations_enabled);
    }
}
