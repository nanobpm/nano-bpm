//! Request → engine [`IdentityCommand`]: the single translation both
//! transports apply. Validation of the entity rules (ids, existence,
//! duplicates, permission/resource compatibility) is the engine's
//! (`IdentityState::decide`); this only maps the wire shapes.

use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, EntityType, IdentityCommand, Key, Membership,
    MembershipTarget, OwnerType, PermissionType, ResourceMatcher,
};

use super::IdentityProblem;
use crate::models;

/// Hashes a plaintext password for storage (argon2id on the server). The
/// in-browser engine has no authentication and passes a hasher of its own.
pub type PasswordHasher<'a> = &'a dyn Fn(&str) -> Result<String, String>;

fn hash(hasher: PasswordHasher<'_>, password: &str) -> Result<String, IdentityProblem> {
    hasher(password).map_err(IdentityProblem::invalid)
}

/// `POST /users`.
pub fn create_user(
    req: &models::UserRequest,
    hasher: PasswordHasher<'_>,
) -> Result<IdentityCommand, IdentityProblem> {
    Ok(IdentityCommand::CreateUser {
        username: req.username.clone(),
        name: req.name.clone().unwrap_or_default(),
        email: req.email.clone().unwrap_or_default(),
        password_hash: hash(hasher, &req.password)?,
    })
}

/// `PUT /users/{username}`: an absent field keeps the stored value.
pub fn update_user(
    username: &str,
    req: &models::UserUpdateRequest,
    hasher: PasswordHasher<'_>,
) -> Result<IdentityCommand, IdentityProblem> {
    let password_hash = match &req.password {
        Some(p) => Some(hash(hasher, p)?),
        None => None,
    };
    Ok(IdentityCommand::UpdateUser {
        username: username.to_string(),
        name: req.name.clone(),
        email: req.email.clone(),
        password_hash,
    })
}

pub fn delete_user(username: &str) -> IdentityCommand {
    IdentityCommand::DeleteUser {
        username: username.to_string(),
    }
}

pub fn create_group(req: &models::GroupCreateRequest) -> IdentityCommand {
    IdentityCommand::CreateGroup {
        group_id: req.group_id.clone(),
        name: req.name.clone(),
        description: req.description.clone().unwrap_or_default(),
    }
}

pub fn update_group(group_id: &str, req: &models::GroupUpdateRequest) -> IdentityCommand {
    IdentityCommand::UpdateGroup {
        group_id: group_id.to_string(),
        name: req.name.clone(),
        description: req.description.clone().unwrap_or_default(),
    }
}

pub fn delete_group(group_id: &str) -> IdentityCommand {
    IdentityCommand::DeleteGroup {
        group_id: group_id.to_string(),
    }
}

pub fn create_role(req: &models::RoleCreateRequest) -> IdentityCommand {
    IdentityCommand::CreateRole {
        role_id: req.role_id.clone(),
        name: req.name.clone(),
        description: req.description.clone().unwrap_or_default(),
    }
}

pub fn update_role(role_id: &str, req: &models::RoleUpdateRequest) -> IdentityCommand {
    IdentityCommand::UpdateRole {
        role_id: role_id.to_string(),
        name: req.name.clone(),
        description: req.description.clone().unwrap_or_default(),
    }
}

pub fn delete_role(role_id: &str) -> IdentityCommand {
    IdentityCommand::DeleteRole {
        role_id: role_id.to_string(),
    }
}

pub fn create_tenant(req: &models::TenantCreateRequest) -> IdentityCommand {
    IdentityCommand::CreateTenant {
        tenant_id: req.tenant_id.clone(),
        name: req.name.clone(),
        description: req.description.clone().unwrap_or_default(),
    }
}

pub fn update_tenant(tenant_id: &str, req: &models::TenantUpdateRequest) -> IdentityCommand {
    IdentityCommand::UpdateTenant {
        tenant_id: tenant_id.to_string(),
        name: req.name.clone(),
        description: req.description.clone().unwrap_or_default(),
    }
}

pub fn delete_tenant(tenant_id: &str) -> IdentityCommand {
    IdentityCommand::DeleteTenant {
        tenant_id: tenant_id.to_string(),
    }
}

pub fn create_mapping_rule(req: &models::MappingRuleCreateRequest) -> IdentityCommand {
    IdentityCommand::CreateMappingRule {
        mapping_rule_id: req.mapping_rule_id.clone(),
        name: req.name.clone(),
        claim_name: req.claim_name.clone(),
        claim_value: req.claim_value.clone(),
    }
}

pub fn update_mapping_rule(id: &str, req: &models::MappingRuleUpdateRequest) -> IdentityCommand {
    IdentityCommand::UpdateMappingRule {
        mapping_rule_id: id.to_string(),
        name: req.name.clone(),
        claim_name: req.claim_name.clone(),
        claim_value: req.claim_value.clone(),
    }
}

pub fn delete_mapping_rule(id: &str) -> IdentityCommand {
    IdentityCommand::DeleteMappingRule {
        mapping_rule_id: id.to_string(),
    }
}

/// The engine owner type of a REST `ownerType`.
pub fn owner_type(t: models::OwnerTypeEnum) -> Result<OwnerType, IdentityProblem> {
    use models::OwnerTypeEnum as T;
    Ok(match t {
        T::User => OwnerType::User,
        T::Client => OwnerType::Client,
        T::Role => OwnerType::Role,
        T::Group => OwnerType::Group,
        T::MappingRule => OwnerType::MappingRule,
        T::Unspecified => {
            return Err(IdentityProblem::invalid(
                "ownerType must not be UNSPECIFIED".to_string(),
            ));
        }
    })
}

/// The engine resource type of a REST `resourceType` (same wire names).
pub fn resource_type(
    t: models::ResourceTypeEnum,
) -> Result<AuthorizationResourceType, IdentityProblem> {
    let name = t.to_string();
    AuthorizationResourceType::parse(&name)
        .ok_or_else(|| IdentityProblem::invalid(format!("unsupported resourceType '{name}'")))
}

/// The engine permission of a REST `permissionType` (same wire names).
pub fn permission_type(t: models::PermissionTypeEnum) -> Result<PermissionType, IdentityProblem> {
    let name = t.to_string();
    PermissionType::parse(&name)
        .ok_or_else(|| IdentityProblem::invalid(format!("unsupported permissionType '{name}'")))
}

/// The authorization fields of a create/update body (id- or property-based).
pub fn authorization_spec(
    req: &models::AuthorizationRequest,
) -> Result<AuthorizationSpec, IdentityProblem> {
    use models::AuthorizationRequest as R;
    let (owner, owner_id, rtype, perms, resource) = match req {
        R::AuthorizationIdBasedRequest(r) => (
            r.owner_type,
            &r.owner_id,
            r.resource_type,
            &r.permission_types,
            ResourceMatcher::from_resource_id(&r.resource_id),
        ),
        R::AuthorizationPropertyBasedRequest(r) => (
            r.owner_type,
            &r.owner_id,
            r.resource_type,
            &r.permission_types,
            ResourceMatcher::Property(r.resource_property_name.clone()),
        ),
    };
    let mut permissions = std::collections::BTreeSet::new();
    for p in perms {
        permissions.insert(permission_type(*p)?);
    }
    Ok(AuthorizationSpec {
        owner_type: owner_type(owner)?,
        owner_id: owner_id.clone(),
        resource_type: resource_type(rtype)?,
        resource,
        permissions,
    })
}

pub fn create_authorization(
    req: &models::AuthorizationRequest,
) -> Result<IdentityCommand, IdentityProblem> {
    Ok(IdentityCommand::CreateAuthorization(authorization_spec(
        req,
    )?))
}

/// A path `authorizationKey`: a positive decimal key.
pub fn authorization_key(raw: &str) -> Result<Key, IdentityProblem> {
    raw.parse::<Key>().ok().filter(|k| *k > 0).ok_or_else(|| {
        IdentityProblem::invalid(format!("authorizationKey {raw:?} is not a valid key"))
    })
}

pub fn update_authorization(
    key: &str,
    req: &models::AuthorizationRequest,
) -> Result<IdentityCommand, IdentityProblem> {
    Ok(IdentityCommand::UpdateAuthorization {
        authorization_key: authorization_key(key)?,
        spec: authorization_spec(req)?,
    })
}

pub fn delete_authorization(key: &str) -> Result<IdentityCommand, IdentityProblem> {
    Ok(IdentityCommand::DeleteAuthorization {
        authorization_key: authorization_key(key)?,
    })
}

/// A membership assign (`add = true`) or unassign: `entity_id` of
/// `entity_type` in `target_id` of `target`.
pub fn membership(
    add: bool,
    target: MembershipTarget,
    target_id: &str,
    entity_type: EntityType,
    entity_id: &str,
) -> IdentityCommand {
    let m = Membership {
        target,
        target_id: target_id.to_string(),
        entity_type,
        entity_id: entity_id.to_string(),
    };
    if add {
        IdentityCommand::AddMember(m)
    } else {
        IdentityCommand::RemoveMember(m)
    }
}

/// The problem class of an identity write the engine rejected with a 409:
/// a create or an assign collides with an existing entity
/// (`ALREADY_EXISTS`); an update or delete hits a protected one
/// (`INVALID_STATE`, e.g. a default role).
pub fn conflict_kind(command: &IdentityCommand) -> nanobpmn_engine_core::ProblemKind {
    use nanobpmn_engine_core::ProblemKind;
    match command {
        IdentityCommand::CreateUser { .. }
        | IdentityCommand::CreateGroup { .. }
        | IdentityCommand::CreateRole { .. }
        | IdentityCommand::CreateTenant { .. }
        | IdentityCommand::CreateMappingRule { .. }
        | IdentityCommand::CreateAuthorization(_)
        | IdentityCommand::AddMember(_) => ProblemKind::AlreadyExists,
        _ => ProblemKind::InvalidState,
    }
}
