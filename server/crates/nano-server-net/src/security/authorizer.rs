//! The grants-based authorizer (`[security.authorizations]`, epic #2533 phase
//! 5a), modelled on Camunda 8 `camunda.security.authorizations`.
//!
//! A grant gives a set of permissions ([`Action`]s) on one [`ResourceType`]
//! (optionally restricted to resource ids) to an owner: a principal id, a
//! group, or a tenant (every principal that is a member of it). Anything not
//! granted is denied (`403`). With `multi-tenancy-checks-enabled`, a resource
//! that carries a tenant is only reachable by principals whose
//! [`Principal::tenants`] include it, whatever the grants say.
//!
//! This module is the *collector*: it resolves strings into the dense inputs
//! of the pure kernel [`super::authorizer_kernel::decide`].
//! With authorizations disabled the gate uses [`super::authz::AllowAuthenticated`].

use std::sync::Arc;

use super::authorizer_kernel::{self, KernelGrant, TenantCheck, Verdict};
use super::authz::{Action, Authorizer, Decision, Resource, ResourceType};
use super::config::{AuthorizationsSection, GrantSection, OwnerType};
use super::{ConfigError, Principal, WatchedFileFactory};

/// The wildcard resource id.
pub const WILDCARD: &str = "*";

/// A grant, normalised at load time.
#[derive(Debug, Clone)]
struct Grant {
    owner_type: OwnerType,
    owner_id: String,
    resource_type: usize,
    /// `None` = all ids.
    ids: Option<Vec<String>>,
    permissions: u32,
}

/// The grants authorizer built by [`from_config`].
#[derive(Debug)]
pub struct GrantsAuthorizer {
    grants: Vec<Grant>,
    tenant_checks: bool,
}

/// Index of `a` in [`Action::ALL`].
pub fn action_index(a: Action) -> usize {
    let mut i = 0;
    while i < Action::ALL.len() {
        if Action::ALL.get(i) == Some(&a) {
            return i;
        }
        i += 1;
    }
    usize::MAX
}

/// Index of `t` in [`ResourceType::ALL`].
pub fn resource_type_index(t: ResourceType) -> usize {
    let mut i = 0;
    while i < ResourceType::ALL.len() {
        if ResourceType::ALL.get(i) == Some(&t) {
            return i;
        }
        i += 1;
    }
    usize::MAX
}

fn normalise(g: &GrantSection) -> Grant {
    let mut permissions = 0u32;
    for p in &g.permissions {
        if let Some(bit) = u32::try_from(action_index(*p))
            .ok()
            .and_then(|i| 1u32.checked_shl(i))
        {
            permissions |= bit;
        }
    }
    let ids = if g.resource_ids.is_empty() || g.resource_ids.iter().any(|i| i == WILDCARD) {
        None
    } else {
        Some(g.resource_ids.clone())
    };
    Grant {
        owner_type: g.owner_type,
        owner_id: g.owner_id.clone(),
        resource_type: resource_type_index(g.resource_type),
        ids,
        permissions,
    }
}

impl GrantsAuthorizer {
    /// Builds the authorizer from a parsed section (whether or not enabled).
    pub fn new(section: &AuthorizationsSection) -> Self {
        Self {
            grants: section.grants.iter().map(normalise).collect(),
            tenant_checks: section.multi_tenancy_checks_enabled,
        }
    }

    /// The collector: resolves the request into kernel inputs.
    fn collect(
        &self,
        principal: &Principal,
        resource: &Resource,
    ) -> (Vec<KernelGrant>, TenantCheck) {
        let grants = self
            .grants
            .iter()
            .map(|g| KernelGrant {
                owner_matches: match g.owner_type {
                    OwnerType::Principal => principal.qualified_id() == g.owner_id,
                    OwnerType::Group => principal.groups.contains(&g.owner_id),
                    OwnerType::Tenant => principal.tenants.contains(&g.owner_id),
                },
                resource_type: g.resource_type,
                covers_id: match (&g.ids, &resource.id) {
                    (None, _) => true,
                    (Some(ids), Some(id)) => ids.contains(id),
                    (Some(_), None) => false,
                },
                permissions: g.permissions,
            })
            .collect();
        let tenant = match (&resource.tenant, self.tenant_checks) {
            (Some(t), true) if principal.tenants.contains(t) => TenantCheck::Member,
            (Some(_), true) => TenantCheck::NotMember,
            _ => TenantCheck::NotRequired,
        };
        (grants, tenant)
    }
}

impl Authorizer for GrantsAuthorizer {
    fn authorize(&self, principal: &Principal, action: &Action, resource: &Resource) -> Decision {
        let (grants, tenant) = self.collect(principal, resource);
        match authorizer_kernel::decide(
            &grants,
            resource_type_index(resource.kind),
            action_index(*action),
            tenant,
        ) {
            Verdict::Allow(_) => Decision::Allow,
            Verdict::NoGrant | Verdict::WrongTenant => Decision::Deny,
        }
    }
}

/// THE PLUG-IN SEAM for authorizations. `enabled = false` = `Ok(None)` (the
/// gate then uses `AllowAuthenticated`); `enabled = true` = the grants
/// authorizer. Grants live in the config file itself, so `_files` is unused.
///
/// `multi-tenancy-checks-enabled = true` is refused at startup: the gateway's
/// route/frame mapping does not yet resolve the target tenant, so every
/// resource would reach the kernel tenant-less and the check would silently
/// pass (fail open). Refusing the option keeps it fail-closed until the
/// mapping carries tenants.
pub fn from_config(
    section: &AuthorizationsSection,
    _files: &WatchedFileFactory,
) -> Result<Option<Arc<GrantsAuthorizer>>, ConfigError> {
    if section.enabled && section.multi_tenancy_checks_enabled {
        return Err(ConfigError::NotYetSupported(
            "security.authorizations.multi-tenancy-checks-enabled",
        ));
    }
    if section.enabled {
        for g in &section.grants {
            if g.owner_type == OwnerType::Principal {
                super::config::validate_principal_owner(&g.owner_id)?;
            }
        }
        Ok(Some(Arc::new(GrantsAuthorizer::new(section))))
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
    use proptest::prelude::*;

    use super::*;
    use crate::security::PrincipalKind;

    fn grant(
        ot: OwnerType,
        owner: &str,
        rt: ResourceType,
        ids: &[&str],
        p: &[Action],
    ) -> GrantSection {
        GrantSection {
            owner_type: ot,
            owner_id: owner.into(),
            resource_type: rt,
            resource_ids: ids.iter().map(|s| s.to_string()).collect(),
            permissions: p.to_vec(),
        }
    }

    fn section(tenants: bool, grants: Vec<GrantSection>) -> AuthorizationsSection {
        AuthorizationsSection {
            enabled: true,
            multi_tenancy_checks_enabled: tenants,
            grants,
        }
    }

    fn principal(id: &str, groups: &[&str], tenants: &[&str]) -> Principal {
        let mut p = Principal::new(id, PrincipalKind::Client, "test");
        p.groups = groups.iter().map(|s| s.to_string()).collect();
        p.tenants = tenants.iter().map(|s| s.to_string()).collect();
        p
    }

    fn res(kind: ResourceType, id: Option<&str>, tenant: Option<&str>) -> Resource {
        Resource {
            kind,
            id: id.map(str::to_string),
            tenant: tenant.map(str::to_string),
        }
    }

    #[test]
    fn seam() {
        let f = WatchedFileFactory::default();
        assert!(
            from_config(&AuthorizationsSection::default(), &f)
                .unwrap()
                .is_none()
        );
        assert!(from_config(&section(false, vec![]), &f).unwrap().is_some());
    }

    #[test]
    fn indices_are_dense_and_total() {
        for (i, a) in Action::ALL.iter().enumerate() {
            assert_eq!(action_index(*a), i);
        }
        for (i, t) in ResourceType::ALL.iter().enumerate() {
            assert_eq!(resource_type_index(*t), i);
        }
        assert!(Action::ALL.len() <= 32, "permission bitmask is a u32");
    }

    #[test]
    fn owner_kinds() {
        let a = GrantsAuthorizer::new(&section(
            false,
            vec![
                grant(
                    OwnerType::Principal,
                    "test:alice",
                    ResourceType::Job,
                    &[],
                    &[Action::Work],
                ),
                grant(
                    OwnerType::Group,
                    "ops",
                    ResourceType::System,
                    &["*"],
                    &[Action::Admin],
                ),
                grant(
                    OwnerType::Tenant,
                    "acme",
                    ResourceType::ProcessInstance,
                    &[],
                    &[Action::Read],
                ),
            ],
        ));
        let job = res(ResourceType::Job, None, None);
        assert_eq!(
            a.authorize(&principal("alice", &[], &[]), &Action::Work, &job),
            Decision::Allow
        );
        assert_eq!(
            a.authorize(&principal("bob", &[], &[]), &Action::Work, &job),
            Decision::Deny
        );
        assert_eq!(
            a.authorize(&principal("alice", &[], &[]), &Action::Read, &job),
            Decision::Deny
        );
        let sys = res(ResourceType::System, None, None);
        assert_eq!(
            a.authorize(&principal("bob", &["ops"], &[]), &Action::Admin, &sys),
            Decision::Allow
        );
        let pi = res(ResourceType::ProcessInstance, Some("1"), None);
        assert_eq!(
            a.authorize(&principal("bob", &[], &["acme"]), &Action::Read, &pi),
            Decision::Allow
        );
        assert_eq!(
            a.authorize(&principal("bob", &[], &["other"]), &Action::Read, &pi),
            Decision::Deny
        );
    }

    #[test]
    fn specific_ids() {
        let a = GrantsAuthorizer::new(&section(
            false,
            vec![grant(
                OwnerType::Principal,
                "test:p",
                ResourceType::ProcessDefinition,
                &["order"],
                &[Action::Read],
            )],
        ));
        let p = principal("p", &[], &[]);
        let r = |id| res(ResourceType::ProcessDefinition, id, None);
        assert_eq!(
            a.authorize(&p, &Action::Read, &r(Some("order"))),
            Decision::Allow
        );
        assert_eq!(
            a.authorize(&p, &Action::Read, &r(Some("other"))),
            Decision::Deny
        );
        assert_eq!(a.authorize(&p, &Action::Read, &r(None)), Decision::Deny);
    }

    #[test]
    fn tenant_checks() {
        let grants = vec![grant(
            OwnerType::Principal,
            "test:p",
            ResourceType::Job,
            &[],
            &[Action::Work],
        )];
        let on = GrantsAuthorizer::new(&section(true, grants.clone()));
        let off = GrantsAuthorizer::new(&section(false, grants));
        let p = principal("p", &[], &["t1"]);
        let t2 = res(ResourceType::Job, None, Some("t2"));
        assert_eq!(on.authorize(&p, &Action::Work, &t2), Decision::Deny);
        assert_eq!(off.authorize(&p, &Action::Work, &t2), Decision::Allow);
        assert_eq!(
            on.authorize(&p, &Action::Work, &res(ResourceType::Job, None, Some("t1"))),
            Decision::Allow
        );
        assert_eq!(
            on.authorize(&p, &Action::Work, &res(ResourceType::Job, None, None)),
            Decision::Allow
        );
    }

    /// The same name from two OIDC issuers (or another provider) is a
    /// different principal: a grant to `oidc:corp:alice` does not leak to
    /// `alice` from issuer `partner`, nor to basic/static `alice`.
    #[test]
    fn principal_grants_are_namespaced_by_provider() {
        let a = GrantsAuthorizer::new(&section(
            false,
            vec![grant(
                OwnerType::Principal,
                "oidc:corp:alice",
                ResourceType::Job,
                &[],
                &[Action::Work],
            )],
        ));
        let job = res(ResourceType::Job, None, None);
        let oidc = |issuer: &str| {
            Principal::new("alice", PrincipalKind::User, "oidc")
                .with_namespace(format!("oidc:{issuer}"))
        };
        assert_eq!(
            a.authorize(&oidc("corp"), &Action::Work, &job),
            Decision::Allow
        );
        assert_eq!(
            a.authorize(&oidc("partner"), &Action::Work, &job),
            Decision::Deny
        );
        let basic = Principal::new("alice", PrincipalKind::User, crate::security::basic::NAME);
        assert_eq!(a.authorize(&basic, &Action::Work, &job), Decision::Deny);
        let st = Principal::new(
            "alice",
            PrincipalKind::Client,
            crate::security::static_tokens::NAME,
        )
        .with_namespace(crate::security::static_tokens::NAMESPACE);
        assert_eq!(st.qualified_id(), "static:alice");
        assert_eq!(a.authorize(&st, &Action::Work, &job), Decision::Deny);
    }

    /// Group and tenant owners are deliberately shared across providers
    /// (docs/security/authorizations.md): a group name is an organisation-wide
    /// label, so the same `admins` group asserted by two issuers is one group.
    /// Operators who do not trust an issuer's group claim must not configure
    /// `groups-claim` for it. This pins that choice so a change is deliberate.
    #[test]
    fn group_and_tenant_grants_are_shared_across_providers() {
        let a = GrantsAuthorizer::new(&section(
            false,
            vec![
                grant(
                    OwnerType::Group,
                    "admins",
                    ResourceType::Job,
                    &[],
                    &[Action::Work],
                ),
                grant(
                    OwnerType::Tenant,
                    "acme",
                    ResourceType::Job,
                    &[],
                    &[Action::Read],
                ),
            ],
        ));
        let job = res(ResourceType::Job, None, None);
        for issuer in ["corp", "partner"] {
            let mut p = Principal::new("bob", PrincipalKind::User, "oidc")
                .with_namespace(format!("oidc:{issuer}"));
            p.groups = vec!["admins".into()];
            p.tenants = vec!["acme".into()];
            assert_eq!(a.authorize(&p, &Action::Work, &job), Decision::Allow);
            assert_eq!(a.authorize(&p, &Action::Read, &job), Decision::Allow);
        }
    }

    /// A `loopback` grant reaches only the built-in loopback principal, never
    /// an external identity whose raw id is `loopback`.
    #[test]
    fn loopback_grant_does_not_leak_to_external_identity_named_loopback() {
        let a = GrantsAuthorizer::new(&section(
            false,
            vec![grant(
                OwnerType::Principal,
                "loopback",
                ResourceType::System,
                &[],
                &[Action::Admin],
            )],
        ));
        let sys = res(ResourceType::System, None, None);
        let builtin = Principal::builtin("loopback", PrincipalKind::Loopback, "loopback");
        assert_eq!(a.authorize(&builtin, &Action::Admin, &sys), Decision::Allow);
        let ext =
            Principal::new("loopback", PrincipalKind::User, "oidc").with_namespace("oidc:corp");
        assert_eq!(a.authorize(&ext, &Action::Admin, &sys), Decision::Deny);
    }

    /// An unqualified principal owner is a startup error naming the form.
    #[test]
    fn unqualified_principal_owner_refuses_startup() {
        let files = WatchedFileFactory::default();
        for bad in [
            "alice",
            "oidc:alice",
            "oidc::alice",
            "basic:",
            "static:",
            "test:alice",
        ] {
            let s = section(
                false,
                vec![grant(
                    OwnerType::Principal,
                    bad,
                    ResourceType::Job,
                    &[],
                    &[Action::Work],
                )],
            );
            match from_config(&s, &files) {
                Err(ConfigError::Invalid(m)) => {
                    assert!(m.contains("oidc:<issuer-name>:<id>"), "{m}")
                }
                other => panic!("{bad}: expected Invalid, got {other:?}"),
            }
        }
        for good in ["oidc:corp:alice", "basic:alice", "static:ci", "loopback"] {
            let s = section(
                false,
                vec![grant(
                    OwnerType::Principal,
                    good,
                    ResourceType::Job,
                    &[],
                    &[Action::Work],
                )],
            );
            assert!(from_config(&s, &files).is_ok(), "{good}");
        }
    }

    /// Tenant checks cannot be honoured while the gateway mapping supplies no
    /// tenant, so the option must refuse startup rather than fail open.
    #[test]
    fn tenant_checks_refuse_startup_until_mapping_carries_tenants() {
        let files = WatchedFileFactory::default();
        let Err(err) = from_config(&section(true, vec![]), &files) else {
            panic!("tenant checks must be refused");
        };
        assert_eq!(
            err,
            ConfigError::NotYetSupported("security.authorizations.multi-tenancy-checks-enabled")
        );
        assert!(
            from_config(&section(false, vec![]), &files)
                .unwrap()
                .is_some()
        );
    }

    /// The string-level specification the kernel path must agree with.
    fn reference(s: &AuthorizationsSection, p: &Principal, a: Action, r: &Resource) -> Decision {
        if s.multi_tenancy_checks_enabled
            && let Some(t) = &r.tenant
            && !p.tenants.contains(t)
        {
            return Decision::Deny;
        }
        let ok = s.grants.iter().any(|g| {
            let owner = match g.owner_type {
                OwnerType::Principal => p.qualified_id() == g.owner_id,
                OwnerType::Group => p.groups.contains(&g.owner_id),
                OwnerType::Tenant => p.tenants.contains(&g.owner_id),
            };
            let id = g.resource_ids.is_empty()
                || g.resource_ids
                    .iter()
                    .any(|i| i == "*" || Some(i) == r.id.as_ref());
            owner && id && g.resource_type == r.kind && g.permissions.contains(&a)
        });
        if ok { Decision::Allow } else { Decision::Deny }
    }

    const NAMES: [&str; 3] = ["a", "b", "*"];

    fn name() -> impl Strategy<Value = String> {
        prop::sample::select(&NAMES[..]).prop_map(str::to_string)
    }
    /// Owner ids: bare names plus the qualified ids the test principals carry.
    fn owner() -> impl Strategy<Value = String> {
        prop::sample::select(vec!["a", "b", "*", "test:a", "test:b"]).prop_map(str::to_string)
    }
    fn owner_type() -> impl Strategy<Value = OwnerType> {
        prop::sample::select(vec![
            OwnerType::Principal,
            OwnerType::Group,
            OwnerType::Tenant,
        ])
    }
    fn action() -> impl Strategy<Value = Action> {
        prop::sample::select(&Action::ALL[..4])
    }
    fn rtype() -> impl Strategy<Value = ResourceType> {
        prop::sample::select(&ResourceType::ALL[..3])
    }
    fn grant_s() -> impl Strategy<Value = GrantSection> {
        (
            owner_type(),
            owner(),
            rtype(),
            prop::collection::vec(name(), 0..3),
            prop::collection::vec(action(), 0..3),
        )
            .prop_map(
                |(owner_type, owner_id, resource_type, resource_ids, permissions)| GrantSection {
                    owner_type,
                    owner_id,
                    resource_type,
                    resource_ids,
                    permissions,
                },
            )
    }

    proptest! {
        #[test]
        fn kernel_path_matches_reference(
            tenants_on in any::<bool>(),
            grants in prop::collection::vec(grant_s(), 0..5),
            id in name(),
            groups in prop::collection::vec(name(), 0..3),
            ptenants in prop::collection::vec(name(), 0..3),
            a in action(),
            kind in rtype(),
            rid in prop::option::of(name()),
            rtenant in prop::option::of(name()),
        ) {
            let s = section(tenants_on, grants);
            let mut p = Principal::new(id, PrincipalKind::User, "test");
            p.groups = groups;
            p.tenants = ptenants;
            let r = Resource { kind, id: rid, tenant: rtenant };
            prop_assert_eq!(
                GrantsAuthorizer::new(&s).authorize(&p, &a, &r),
                reference(&s, &p, a, &r)
            );
        }
    }
}
