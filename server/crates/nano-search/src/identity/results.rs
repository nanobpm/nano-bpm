//! Engine identity entities → the spec's response models, and the committed
//! [`IdentityRecord`] a write produced.

use nanobpmn_engine_core::{
    Event,
    identity::{
        Authorization, AuthorizationResourceType, IdentityRecord, IdentityState, MappingRule,
        MembershipTarget, NamedEntity, OwnerType, PermissionType, ResourceMatcher, User,
    },
};

use super::IdentityProblem;
use crate::{models, types::Nullable};

/// An optional text the engine stores as `""` when unset.
pub(crate) fn nullable(s: &str) -> Nullable<String> {
    if s.is_empty() {
        Nullable::Null
    } else {
        Nullable::Present(s.to_string())
    }
}

/// The identity record a write committed (the first one: a command emits
/// exactly one record for the entity it changes).
pub fn committed(events: &[Event]) -> Option<&IdentityRecord> {
    events.iter().find_map(|e| match e {
        Event::IdentityChanged { record, .. } => Some(record),
        _ => None,
    })
}

/// The committed record, or a 500-class problem when the write recorded
/// nothing (an engine contract violation, never a client error).
pub fn require_committed(events: &[Event]) -> Result<&IdentityRecord, IdentityProblem> {
    committed(events).ok_or_else(|| IdentityProblem {
        kind: nanobpmn_engine_core::ProblemKind::Unavailable,
        detail: "the identity write committed no record".to_string(),
    })
}

fn unexpected(record: &IdentityRecord) -> IdentityProblem {
    IdentityProblem {
        kind: nanobpmn_engine_core::ProblemKind::Unavailable,
        detail: format!("unexpected identity record {record:?}"),
    }
}

pub fn user_result(u: &User) -> models::UserResult {
    models::UserResult {
        username: u.username.clone(),
        name: nullable(&u.name),
        email: nullable(&u.email),
    }
}

/// The user a create/update committed.
pub fn committed_user(events: &[Event]) -> Result<&User, IdentityProblem> {
    match require_committed(events)? {
        IdentityRecord::UserCreated(u) | IdentityRecord::UserUpdated(u) => Ok(u),
        other => Err(unexpected(other)),
    }
}

/// The group, role or tenant a create/update committed.
pub fn committed_named(events: &[Event]) -> Result<&NamedEntity, IdentityProblem> {
    match require_committed(events)? {
        IdentityRecord::GroupCreated(e)
        | IdentityRecord::GroupUpdated(e)
        | IdentityRecord::RoleCreated(e)
        | IdentityRecord::RoleUpdated(e)
        | IdentityRecord::TenantCreated(e)
        | IdentityRecord::TenantUpdated(e) => Ok(e),
        other => Err(unexpected(other)),
    }
}

/// The mapping rule a create/update committed.
pub fn committed_mapping_rule(events: &[Event]) -> Result<&MappingRule, IdentityProblem> {
    match require_committed(events)? {
        IdentityRecord::MappingRuleCreated(r) | IdentityRecord::MappingRuleUpdated(r) => Ok(r),
        other => Err(unexpected(other)),
    }
}

/// The key of the authorization a create committed.
pub fn committed_authorization_key(
    events: &[Event],
) -> Result<models::AuthorizationCreateResult, IdentityProblem> {
    match require_committed(events)? {
        IdentityRecord::AuthorizationCreated(a) => Ok(models::AuthorizationCreateResult {
            authorization_key: models::AuthorizationKey(a.key.to_string()),
        }),
        other => Err(unexpected(other)),
    }
}

pub fn group_result(e: &NamedEntity) -> models::GroupResult {
    models::GroupResult {
        name: e.name.clone(),
        group_id: e.id.clone(),
        description: nullable(&e.description),
    }
}

pub fn role_result(e: &NamedEntity) -> models::RoleResult {
    models::RoleResult {
        name: e.name.clone(),
        role_id: e.id.clone(),
        description: nullable(&e.description),
    }
}

pub fn tenant_result(e: &NamedEntity) -> models::TenantResult {
    models::TenantResult {
        name: e.name.clone(),
        tenant_id: e.id.clone(),
        description: nullable(&e.description),
    }
}

pub fn mapping_rule_result(r: &MappingRule) -> models::MappingRuleResult {
    models::MappingRuleResult {
        claim_name: r.claim_name.clone(),
        claim_value: r.claim_value.clone(),
        name: r.name.clone(),
        mapping_rule_id: r.mapping_rule_id.clone(),
    }
}

/// The create/update result shapes of a user (identical to `UserResult`).
pub fn user_create_result(u: &User) -> models::UserCreateResult {
    let r = user_result(u);
    models::UserCreateResult {
        username: r.username,
        name: r.name,
        email: r.email,
    }
}

pub fn user_update_result(u: &User) -> models::UserUpdateResult {
    let r = user_result(u);
    models::UserUpdateResult {
        username: r.username,
        name: r.name,
        email: r.email,
    }
}

/// Generates the create/update result of a group, role or tenant.
macro_rules! named_results {
    ($($fn:ident -> $model:ident { $id:ident }),* $(,)?) => {$(
        pub fn $fn(e: &NamedEntity) -> models::$model {
            models::$model {
                $id: e.id.clone(),
                name: e.name.clone(),
                description: nullable(&e.description),
            }
        }
    )*};
}

named_results!(
    group_create_result -> GroupCreateResult { group_id },
    group_update_result -> GroupUpdateResult { group_id },
    role_create_result -> RoleCreateResult { role_id },
    role_update_result -> RoleUpdateResult { role_id },
    tenant_create_result -> TenantCreateResult { tenant_id },
    tenant_update_result -> TenantUpdateResult { tenant_id },
);

pub fn mapping_rule_create_result(r: &MappingRule) -> models::MappingRuleCreateResult {
    models::MappingRuleCreateResult {
        claim_name: r.claim_name.clone(),
        claim_value: r.claim_value.clone(),
        name: r.name.clone(),
        mapping_rule_id: r.mapping_rule_id.clone(),
    }
}

pub fn mapping_rule_update_result(r: &MappingRule) -> models::MappingRuleUpdateResult {
    models::MappingRuleUpdateResult {
        claim_name: r.claim_name.clone(),
        claim_value: r.claim_value.clone(),
        name: r.name.clone(),
        mapping_rule_id: r.mapping_rule_id.clone(),
    }
}

/// The REST owner type of an engine owner type. Nano's engine also knows
/// `TENANT` owners (Camunda's internal default-tenant grants), which the REST
/// enum cannot name: they read as `UNSPECIFIED`.
pub fn owner_type_enum(t: OwnerType) -> models::OwnerTypeEnum {
    use models::OwnerTypeEnum as T;
    match t {
        OwnerType::User => T::User,
        OwnerType::Client => T::Client,
        OwnerType::Group => T::Group,
        OwnerType::Role => T::Role,
        OwnerType::MappingRule => T::MappingRule,
        OwnerType::Tenant => T::Unspecified,
    }
}

/// The REST `resourceId` / `resourcePropertyName` of a resource matcher.
pub fn resource_fields(r: &ResourceMatcher) -> (Option<&str>, Option<&str>) {
    match r {
        ResourceMatcher::Any => (Some(nanobpmn_engine_core::identity::WILDCARD), None),
        ResourceMatcher::Id(id) => (Some(id.as_str()), None),
        ResourceMatcher::Property(p) => (None, Some(p.as_str())),
    }
}

/// The REST resource type of an engine resource type: both carry Camunda's
/// wire names, so the mapping is by name. Total over the engine's types (the
/// `engine_enums_map_onto_the_rest_enums` test); `RESOURCE` is unreachable.
pub fn resource_type_enum(t: AuthorizationResourceType) -> models::ResourceTypeEnum {
    t.as_str()
        .parse()
        .unwrap_or(models::ResourceTypeEnum::Resource)
}

/// The REST permission type of an engine permission, by wire name. Total
/// over the engine's permissions (tested); `None` is unreachable.
pub fn permission_type_enum(p: PermissionType) -> Option<models::PermissionTypeEnum> {
    p.as_str().parse().ok()
}

pub fn authorization_result(a: &Authorization) -> models::AuthorizationResult {
    let (resource_id, property) = resource_fields(&a.resource);
    let to_nullable =
        |s: Option<&str>| s.map_or(Nullable::Null, |s| Nullable::Present(s.to_string()));
    models::AuthorizationResult {
        owner_id: a.owner_id.clone(),
        owner_type: owner_type_enum(a.owner_type),
        // The engine and the REST enums share Camunda's wire names.
        resource_type: resource_type_enum(a.resource_type),
        resource_id: to_nullable(resource_id),
        resource_property_name: to_nullable(property),
        permission_types: a
            .permissions
            .iter()
            .filter_map(|p| permission_type_enum(*p))
            .collect(),
        authorization_key: models::AuthorizationKey(a.key.to_string()),
    }
}

fn not_found(noun: &str, field: &str, id: &str) -> IdentityProblem {
    IdentityProblem::not_found(format!("{noun} with {field} '{id}' not found"))
}

/// The parent of a member search must exist (`404` otherwise, like a get).
pub fn require_target(
    s: &IdentityState,
    target: MembershipTarget,
    id: &str,
) -> Result<(), IdentityProblem> {
    let noun = match target {
        MembershipTarget::Group => "Group",
        MembershipTarget::Role => "Role",
        MembershipTarget::Tenant => "Tenant",
    };
    if s.target_exists(target, id) {
        Ok(())
    } else {
        Err(not_found(noun, "ID", id))
    }
}

/// `GET /users/{username}`.
pub fn get_user(s: &IdentityState, username: &str) -> Result<models::UserResult, IdentityProblem> {
    s.users
        .get(username)
        .map(user_result)
        .ok_or_else(|| not_found("User", "username", username))
}

/// `GET /groups/{groupId}`.
pub fn get_group(s: &IdentityState, id: &str) -> Result<models::GroupResult, IdentityProblem> {
    s.groups
        .get(id)
        .map(group_result)
        .ok_or_else(|| not_found("Group", "ID", id))
}

/// `GET /roles/{roleId}`.
pub fn get_role(s: &IdentityState, id: &str) -> Result<models::RoleResult, IdentityProblem> {
    s.roles
        .get(id)
        .map(role_result)
        .ok_or_else(|| not_found("Role", "ID", id))
}

/// `GET /tenants/{tenantId}`.
pub fn get_tenant(s: &IdentityState, id: &str) -> Result<models::TenantResult, IdentityProblem> {
    s.tenants
        .get(id)
        .map(tenant_result)
        .ok_or_else(|| not_found("Tenant", "ID", id))
}

/// `GET /mapping-rules/{mappingRuleId}`.
pub fn get_mapping_rule(
    s: &IdentityState,
    id: &str,
) -> Result<models::MappingRuleResult, IdentityProblem> {
    s.mapping_rules
        .get(id)
        .map(mapping_rule_result)
        .ok_or_else(|| not_found("Mapping rule", "ID", id))
}

/// `GET /authorizations/{authorizationKey}`.
pub fn get_authorization(
    s: &IdentityState,
    key: &str,
) -> Result<models::AuthorizationResult, IdentityProblem> {
    let k = super::commands::authorization_key(key)?;
    s.authorizations
        .get(&k)
        .map(authorization_result)
        .ok_or_else(|| not_found("Authorization", "key", key))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The engine's and the REST spec's enums share Camunda's wire names:
    /// every engine value must name a REST value, or a result would misreport
    /// it (the drift guard for the by-name mapping above).
    #[test]
    fn engine_enums_map_onto_the_rest_enums() {
        for t in AuthorizationResourceType::ALL {
            assert!(
                t.as_str().parse::<models::ResourceTypeEnum>().is_ok(),
                "resource type {} has no REST value",
                t.as_str()
            );
        }
        for p in PermissionType::ALL {
            assert!(
                permission_type_enum(p).is_some(),
                "permission {} has no REST value",
                p.as_str()
            );
        }
    }
}
