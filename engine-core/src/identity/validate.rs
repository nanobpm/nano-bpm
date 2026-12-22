//! Identity command validation and the records each command produces —
//! Camunda's identity processors' rejections, as one pure function of the
//! identity state and the command.

use std::collections::{BTreeMap, BTreeSet};

use super::authz::AuthorizationPolicy;
use super::permissions::AuthorizationResourceType;
use super::policy_transition::{self, PolicyTransition};
use super::Key;
use super::{
    Authorization, AuthorizationSpec, EntityType, IdentityCommand, IdentityInitialization,
    IdentityRecord, IdentityState, MappingRule, Membership, MembershipTarget, NamedEntity,
    OwnerType, ResourceMatcher, User, DEFAULT_TENANT_ID, DEFAULT_TENANT_NAME,
};

/// The class of an identity rejection, as Camunda's identity processors
/// classify it (`INVALID_ARGUMENT`, `NOT_FOUND`, `ALREADY_EXISTS`,
/// `INVALID_STATE`, `NULL_VAL`). Mapped to the HTTP problem kind in
/// `crate::problem`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectionKind {
    InvalidArgument,
    NotFound,
    AlreadyExists,
    /// A default role, or an authorization it owns, cannot be changed
    /// (`RoleUpdateProcessor`, `RoleDeleteProcessor`,
    /// `AuthorizationDeleteProcessor`).
    InvalidState,
    /// A required mapping-rule field is blank (`MappingRuleCreateProcessor`,
    /// `MappingRuleUpdateProcessor`).
    NullVal,
}

/// Why an identity command was rejected: Camunda's rejection type and
/// message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentityRejection {
    /// Camunda's rejection type.
    pub kind: RejectionKind,
    /// Camunda's rejection reason.
    pub message: String,
}

impl IdentityRejection {
    fn invalid(message: String) -> Self {
        IdentityRejection {
            kind: RejectionKind::InvalidArgument,
            message,
        }
    }
    fn not_found(message: String) -> Self {
        IdentityRejection {
            kind: RejectionKind::NotFound,
            message,
        }
    }
    fn exists(message: String) -> Self {
        IdentityRejection {
            kind: RejectionKind::AlreadyExists,
            message,
        }
    }
    fn invalid_state(message: String) -> Self {
        IdentityRejection {
            kind: RejectionKind::InvalidState,
            message,
        }
    }
    fn null_val(message: String) -> Self {
        IdentityRejection {
            kind: RejectionKind::NullVal,
            message,
        }
    }
}

fn require_id(what: &str, field: &str, value: &str) -> Result<(), IdentityRejection> {
    if value.trim().is_empty() {
        return Err(IdentityRejection::invalid(format!(
            "Expected to {what}, but no {field} was provided"
        )));
    }
    Ok(())
}

/// The kind of named container.
#[derive(Clone, Copy)]
enum Named {
    Group,
    Role,
    Tenant,
}

impl Named {
    fn noun(self) -> &'static str {
        match self {
            Named::Group => "group",
            Named::Role => "role",
            Named::Tenant => "tenant",
        }
    }
    fn target(self) -> MembershipTarget {
        match self {
            Named::Group => MembershipTarget::Group,
            Named::Role => MembershipTarget::Role,
            Named::Tenant => MembershipTarget::Tenant,
        }
    }
    fn owner(self) -> OwnerType {
        match self {
            Named::Group => OwnerType::Group,
            Named::Role => OwnerType::Role,
            Named::Tenant => OwnerType::Tenant,
        }
    }
    fn entity(self) -> Option<EntityType> {
        match self {
            Named::Group => Some(EntityType::Group),
            Named::Role => Some(EntityType::Role),
            Named::Tenant => None,
        }
    }
    fn map(self, state: &IdentityState) -> &crate::shared_map::SharedMap<String, NamedEntity> {
        match self {
            Named::Group => &state.groups,
            Named::Role => &state.roles,
            Named::Tenant => &state.tenants,
        }
    }
    fn created(self, e: NamedEntity) -> IdentityRecord {
        match self {
            Named::Group => IdentityRecord::GroupCreated(e),
            Named::Role => IdentityRecord::RoleCreated(e),
            Named::Tenant => IdentityRecord::TenantCreated(e),
        }
    }
    fn updated(self, e: NamedEntity) -> IdentityRecord {
        match self {
            Named::Group => IdentityRecord::GroupUpdated(e),
            Named::Role => IdentityRecord::RoleUpdated(e),
            Named::Tenant => IdentityRecord::TenantUpdated(e),
        }
    }
    fn deleted(self, e: NamedEntity) -> IdentityRecord {
        match self {
            Named::Group => IdentityRecord::GroupDeleted(e),
            Named::Role => IdentityRecord::RoleDeleted(e),
            Named::Tenant => IdentityRecord::TenantDeleted(e),
        }
    }
}

/// The removal records for everything that references an entity: its
/// memberships (as member, and as target) and the authorizations it owns.
/// Camunda's delete processors remove these with the entity.
fn cascade(
    state: &IdentityState,
    as_entity: Option<(EntityType, &str)>,
    as_target: Option<(MembershipTarget, &str)>,
    as_owner: Option<(OwnerType, &str)>,
) -> Vec<IdentityRecord> {
    let mut out = Vec::new();
    for m in &state.memberships {
        let member = as_entity.is_some_and(|(t, id)| m.entity_type == t && m.entity_id == id);
        let target = as_target.is_some_and(|(t, id)| m.target == t && m.target_id == id);
        if member || target {
            out.push(IdentityRecord::MemberRemoved(m.clone()));
        }
    }
    if let Some((owner_type, owner_id)) = as_owner {
        for a in state.authorizations.values() {
            if a.owner_type == owner_type && a.owner_id == owner_id {
                out.push(IdentityRecord::AuthorizationDeleted(a.clone()));
            }
        }
    }
    out
}

/// Whether an authorization's create or update is checked for an
/// overlapping existing grant: Camunda's `AuthorizationCreateProcessor`
/// runs `permissionsAlreadyExist`, `AuthorizationUpdateProcessor` does not.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AuthorizationOp {
    Create,
    Update,
}

impl AuthorizationOp {
    fn verb(self) -> &'static str {
        match self {
            AuthorizationOp::Create => "create",
            AuthorizationOp::Update => "update",
        }
    }
}

/// The checks of Camunda's `AuthorizationCreateProcessor` /
/// `AuthorizationUpdateProcessor`, in their order: the gateway's required
/// fields and non-empty `permissionTypes` (400 `No permissionTypes
/// provided.`), the supported permissions, the resource matcher, the
/// duplicate (create only), then owner and resource existence
/// (`AuthorizationEntityValidator.ownerAndResourceExists`).
fn validate_authorization(
    state: &IdentityState,
    spec: &AuthorizationSpec,
    op: AuthorizationOp,
    local_users: bool,
    index: Option<&AuthorizationIndex>,
) -> Result<(), IdentityRejection> {
    let verb = op.verb();
    require_id(
        "create or update an authorization",
        "ownerId",
        &spec.owner_id,
    )?;
    if spec.permissions.is_empty() {
        return Err(IdentityRejection::invalid(
            "No permissionTypes provided.".to_string(),
        ));
    }
    let unsupported: Vec<&str> = spec
        .permissions
        .iter()
        .filter(|p| !spec.resource_type.supports(**p))
        .map(|p| p.as_str())
        .collect();
    if !unsupported.is_empty() {
        let supported: Vec<&str> = spec
            .resource_type
            .supported()
            .iter()
            .map(|p| p.as_str())
            .collect();
        return Err(IdentityRejection::invalid(format!(
            "Expected to {verb} authorization with permission types '[{}]' and resource type '{}', but these permissions are not supported. Supported permission types are: '[{}]'",
            unsupported.join(", "),
            spec.resource_type.as_str(),
            supported.join(", ")
        )));
    }
    match &spec.resource {
        ResourceMatcher::Any => {}
        ResourceMatcher::Id(id) => {
            require_id("create or update an authorization", "resourceId", id)?
        }
        ResourceMatcher::Property(p) => require_id(
            "create or update an authorization",
            "resourcePropertyName",
            p,
        )?,
    }
    if op == AuthorizationOp::Create {
        match index {
            Some(index) => reject_duplicate_authorization(spec, index.candidates(state, spec))?,
            None => reject_duplicate_authorization(spec, state.authorizations.values())?,
        }
    }
    if let Some(noun) =
        missing_authorization_entity(state, spec.owner_type, &spec.owner_id, local_users)
    {
        return Err(authorization_entity_not_found(&spec.owner_id, noun));
    }
    // Camunda checks the resource unless its id is `*`; a property matcher
    // carries an empty resource id, which never exists.
    let resource_id = match &spec.resource {
        ResourceMatcher::Any => None,
        ResourceMatcher::Id(id) => Some(id.as_str()),
        ResourceMatcher::Property(_) => Some(""),
    };
    if let Some(id) = resource_id {
        if let Some(noun) = missing_resource_entity(state, spec.resource_type, id, local_users) {
            return Err(authorization_entity_not_found(id, noun));
        }
    }
    Ok(())
}

fn authorization_entity_not_found(id: &str, noun: &str) -> IdentityRejection {
    IdentityRejection::not_found(format!(
        "Expected to create or update authorization with ownerId or resourceId '{id}', but a {noun} with this ID does not exist."
    ))
}

/// The entity noun when an authorization owner of `owner_type` named `id`
/// must exist and does not (`ownerAndResourceExists`: groups, mapping rules
/// and roles always; users only with local users enabled; clients and
/// tenants never).
fn missing_authorization_entity(
    state: &IdentityState,
    owner_type: OwnerType,
    id: &str,
    local_users: bool,
) -> Option<&'static str> {
    let (exists, noun) = match owner_type {
        OwnerType::Group => (state.groups.contains_key(id), "group"),
        OwnerType::MappingRule => (state.mapping_rules.contains_key(id), "mapping rule"),
        OwnerType::Role => (state.roles.contains_key(id), "role"),
        OwnerType::User => (!local_users || state.users.contains_key(id), "user"),
        OwnerType::Client | OwnerType::Tenant => (true, ""),
    };
    (!exists).then_some(noun)
}

/// The entity noun when a non-`*` resource of an identity resource type
/// must exist and does not (the resource half of `ownerAndResourceExists`).
fn missing_resource_entity(
    state: &IdentityState,
    resource_type: super::AuthorizationResourceType,
    id: &str,
    local_users: bool,
) -> Option<&'static str> {
    use super::AuthorizationResourceType as R;
    let owner = match resource_type {
        R::Group => OwnerType::Group,
        R::MappingRule => OwnerType::MappingRule,
        R::Role => OwnerType::Role,
        R::User => OwnerType::User,
        _ => return None,
    };
    missing_authorization_entity(state, owner, id, local_users)
}

/// The fields two duplicate authorizations share.
type DuplicateKey = (
    OwnerType,
    String,
    AuthorizationResourceType,
    ResourceMatcher,
);

/// The authorizations of `state` grouped by owner type, owner id, resource
/// type and resource matcher, the fields a duplicate must share (#2823). Initialization
/// creates every configured grant in one command, so scanning the whole
/// authorization set per grant would be quadratic; it keeps this index up to
/// date instead. Keys are held in a [`BTreeSet`] so candidates come in key
/// order, the order a full scan visits them (the same first duplicate wins).
#[derive(Default)]
struct AuthorizationIndex {
    by_owner: BTreeMap<DuplicateKey, BTreeSet<Key>>,
}

impl AuthorizationIndex {
    fn build(state: &IdentityState) -> Self {
        let mut index = Self::default();
        for a in state.authorizations.values() {
            index.insert(a);
        }
        index
    }

    fn insert(&mut self, a: &Authorization) {
        self.by_owner
            .entry((
                a.owner_type,
                a.owner_id.clone(),
                a.resource_type,
                a.resource.clone(),
            ))
            .or_default()
            .insert(a.key);
    }

    /// Folds one record. An update that moves an authorization to another
    /// owner leaves a stale key under the old one; [`Self::candidates`]
    /// resolves keys through the state, so a stale key is never a match.
    fn apply(&mut self, record: &IdentityRecord) {
        match record {
            IdentityRecord::AuthorizationCreated(a) | IdentityRecord::AuthorizationUpdated(a) => {
                self.insert(a)
            }
            IdentityRecord::AuthorizationDeleted(a) => {
                if let Some(keys) = self.by_owner.get_mut(&(
                    a.owner_type,
                    a.owner_id.clone(),
                    a.resource_type,
                    a.resource.clone(),
                )) {
                    keys.remove(&a.key);
                }
            }
            IdentityRecord::Synced(state) => *self = Self::build(state),
            _ => {}
        }
    }

    /// The authorizations of `state` that may duplicate `spec`, in key order.
    fn candidates<'a>(
        &'a self,
        state: &'a IdentityState,
        spec: &AuthorizationSpec,
    ) -> impl Iterator<Item = &'a Authorization> + 'a {
        self.by_owner
            .get(&(
                spec.owner_type,
                spec.owner_id.clone(),
                spec.resource_type,
                spec.resource.clone(),
            ))
            .into_iter()
            .flatten()
            .filter_map(|k| state.authorizations.get(k))
    }
}

fn reject_duplicate_authorization<'a>(
    spec: &AuthorizationSpec,
    candidates: impl Iterator<Item = &'a Authorization>,
) -> Result<(), IdentityRejection> {
    let resource_id = match &spec.resource {
        ResourceMatcher::Any => "*",
        ResourceMatcher::Id(id) | ResourceMatcher::Property(id) => id.as_str(),
    };
    for a in candidates {
        if a.owner_type == spec.owner_type
            && a.owner_id == spec.owner_id
            && a.resource_type == spec.resource_type
            && a.resource == spec.resource
            && !a.permissions.is_disjoint(&spec.permissions)
        {
            let dup: Vec<&str> = a
                .permissions
                .intersection(&spec.permissions)
                .map(|p| p.as_str())
                .collect();
            return Err(IdentityRejection::exists(format!(
                "Expected to create authorization for owner '{}' for resource identifier '{}', but an authorization for this resource identifier already exists with permissions '[{}]'.",
                spec.owner_id,
                resource_id,
                dup.join(", ")
            )));
        }
    }
    Ok(())
}

fn named_create(
    state: &IdentityState,
    kind: Named,
    id: &str,
    name: &str,
    description: &str,
    mint: &mut dyn FnMut() -> Key,
) -> Result<Vec<IdentityRecord>, IdentityRejection> {
    let noun = kind.noun();
    require_id(&format!("create {noun}"), &format!("{noun}Id"), id)?;
    if kind.map(state).contains_key(id) {
        return Err(IdentityRejection::exists(format!(
            "Expected to create {noun} with ID '{id}', but a {noun} with this ID already exists."
        )));
    }
    Ok(vec![kind.created(NamedEntity {
        key: mint(),
        id: id.to_string(),
        name: name.to_string(),
        description: description.to_string(),
    })])
}

fn named_update(
    state: &IdentityState,
    kind: Named,
    id: &str,
    name: &str,
    description: &str,
) -> Result<Vec<IdentityRecord>, IdentityRejection> {
    let noun = kind.noun();
    // `RoleUpdateProcessor` rejects a default role before looking it up.
    if matches!(kind, Named::Role) && super::is_default_role(id) {
        return Err(IdentityRejection::invalid_state(format!(
            "Expected to update role with ID '{id}', which is a default role and cannot be modified."
        )));
    }
    let Some(existing) = kind.map(state).get(id) else {
        return Err(IdentityRejection::not_found(format!(
            "Expected to update {noun} with ID '{id}', but a {noun} with this ID does not exist."
        )));
    };
    Ok(vec![kind.updated(NamedEntity {
        name: name.to_string(),
        description: description.to_string(),
        ..existing.clone()
    })])
}

fn named_delete(
    state: &IdentityState,
    kind: Named,
    id: &str,
) -> Result<Vec<IdentityRecord>, IdentityRejection> {
    let noun = kind.noun();
    // `RoleDeleteProcessor` rejects a default role before looking it up.
    if matches!(kind, Named::Role) && super::is_default_role(id) {
        return Err(IdentityRejection::invalid_state(format!(
            "Expected to delete role with ID '{id}', which is a default role and cannot be deleted."
        )));
    }
    let Some(existing) = kind.map(state).get(id) else {
        return Err(IdentityRejection::not_found(format!(
            "Expected to delete {noun} with ID '{id}', but a {noun} with this ID does not exist."
        )));
    };
    // A Nano deviation (Camunda's `TenantDeleteProcessor` has no such guard):
    // every single-tenant resource belongs to the default tenant, so
    // deleting it would orphan them (docs/camunda-compatibility.md).
    if matches!(kind, Named::Tenant) && id == DEFAULT_TENANT_ID {
        return Err(IdentityRejection::invalid(format!(
            "Expected to delete tenant with ID '{id}', but the default tenant cannot be deleted."
        )));
    }
    let mut out = cascade(
        state,
        kind.entity().map(|e| (e, id)),
        Some((kind.target(), id)),
        Some((kind.owner(), id)),
    );
    out.push(kind.deleted(existing.clone()));
    Ok(out)
}

/// Validates `command` against `state` and returns its records.
/// `local_users` is Camunda's `isCamundaUsersEnabled`: when set, a user
/// named as an authorization owner or resource, or added as a member, must
/// exist in the engine.
pub(super) fn decide(
    state: &IdentityState,
    command: &IdentityCommand,
    local_users: bool,
    mint: &mut dyn FnMut() -> Key,
) -> Result<Vec<IdentityRecord>, IdentityRejection> {
    decide_indexed(state, command, local_users, mint, None)
}

/// [`decide`], finding duplicate authorizations through `index` (which must
/// reflect `state`) when given, instead of scanning every authorization.
fn decide_indexed(
    state: &IdentityState,
    command: &IdentityCommand,
    local_users: bool,
    mint: &mut dyn FnMut() -> Key,
    index: Option<&AuthorizationIndex>,
) -> Result<Vec<IdentityRecord>, IdentityRejection> {
    match command {
        IdentityCommand::CreateUser {
            username,
            name,
            email,
            password_hash,
        } => {
            require_id("create user", "username", username)?;
            if state.users.contains_key(username) {
                return Err(IdentityRejection::exists(format!(
                    "Expected to create user with username '{username}', but a user with this username already exists"
                )));
            }
            Ok(vec![IdentityRecord::UserCreated(User {
                key: mint(),
                username: username.clone(),
                name: name.clone(),
                email: email.clone(),
                password_hash: password_hash.clone(),
            })])
        }
        IdentityCommand::UpdateUser {
            username,
            name,
            email,
            password_hash,
        } => {
            let Some(existing) = state.users.get(username) else {
                return Err(IdentityRejection::not_found(format!(
                    "Expected to update user with username '{username}', but a user with this username does not exist"
                )));
            };
            let mut user = existing.clone();
            if let Some(n) = name {
                user.name = n.clone();
            }
            if let Some(e) = email {
                user.email = e.clone();
            }
            if let Some(h) = password_hash {
                user.password_hash = h.clone();
            }
            Ok(vec![IdentityRecord::UserUpdated(user)])
        }
        IdentityCommand::DeleteUser { username } => {
            let Some(existing) = state.users.get(username) else {
                return Err(IdentityRejection::not_found(format!(
                    "Expected to delete user with username '{username}', but a user with this username does not exist"
                )));
            };
            let mut out = cascade(
                state,
                Some((EntityType::User, username)),
                None,
                Some((OwnerType::User, username)),
            );
            out.push(IdentityRecord::UserDeleted(existing.clone()));
            Ok(out)
        }
        IdentityCommand::CreateGroup {
            group_id,
            name,
            description,
        } => named_create(state, Named::Group, group_id, name, description, mint),
        IdentityCommand::UpdateGroup {
            group_id,
            name,
            description,
        } => named_update(state, Named::Group, group_id, name, description),
        IdentityCommand::DeleteGroup { group_id } => named_delete(state, Named::Group, group_id),
        IdentityCommand::CreateRole {
            role_id,
            name,
            description,
        } => named_create(state, Named::Role, role_id, name, description, mint),
        IdentityCommand::UpdateRole {
            role_id,
            name,
            description,
        } => named_update(state, Named::Role, role_id, name, description),
        IdentityCommand::DeleteRole { role_id } => named_delete(state, Named::Role, role_id),
        IdentityCommand::CreateTenant {
            tenant_id,
            name,
            description,
        } => named_create(state, Named::Tenant, tenant_id, name, description, mint),
        IdentityCommand::UpdateTenant {
            tenant_id,
            name,
            description,
        } => named_update(state, Named::Tenant, tenant_id, name, description),
        IdentityCommand::DeleteTenant { tenant_id } => {
            named_delete(state, Named::Tenant, tenant_id)
        }
        IdentityCommand::CreateMappingRule {
            mapping_rule_id,
            name,
            claim_name,
            claim_value,
        } => {
            require_mapping_rule_fields("create", mapping_rule_id, name, claim_name, claim_value)?;
            // `MappingRuleCreateProcessor`: the claim before the id.
            reject_duplicate_claim(state, "create", None, claim_name, claim_value)?;
            if state.mapping_rules.contains_key(mapping_rule_id) {
                return Err(IdentityRejection::exists(format!(
                    "Expected to create mapping rule with id '{mapping_rule_id}', but a mapping rule with this id already exists."
                )));
            }
            Ok(vec![IdentityRecord::MappingRuleCreated(MappingRule {
                key: mint(),
                mapping_rule_id: mapping_rule_id.clone(),
                name: name.clone(),
                claim_name: claim_name.clone(),
                claim_value: claim_value.clone(),
            })])
        }
        IdentityCommand::UpdateMappingRule {
            mapping_rule_id,
            name,
            claim_name,
            claim_value,
        } => {
            require_mapping_rule_fields("update", mapping_rule_id, name, claim_name, claim_value)?;
            let Some(existing) = state.mapping_rules.get(mapping_rule_id) else {
                return Err(IdentityRejection::not_found(format!(
                    "Expected to update mapping rule with id '{mapping_rule_id}', but a mapping rule with this id does not exist."
                )));
            };
            reject_duplicate_claim(
                state,
                "update",
                Some(mapping_rule_id),
                claim_name,
                claim_value,
            )?;
            Ok(vec![IdentityRecord::MappingRuleUpdated(MappingRule {
                name: name.clone(),
                claim_name: claim_name.clone(),
                claim_value: claim_value.clone(),
                ..existing.clone()
            })])
        }
        IdentityCommand::DeleteMappingRule { mapping_rule_id } => {
            let Some(existing) = state.mapping_rules.get(mapping_rule_id) else {
                return Err(IdentityRejection::not_found(format!(
                    "Expected to delete mapping rule with ID '{mapping_rule_id}', but a mapping rule with this ID does not exist."
                )));
            };
            let mut out = cascade(
                state,
                Some((EntityType::MappingRule, mapping_rule_id)),
                None,
                Some((OwnerType::MappingRule, mapping_rule_id)),
            );
            out.push(IdentityRecord::MappingRuleDeleted(existing.clone()));
            Ok(out)
        }
        IdentityCommand::CreateAuthorization(spec) => {
            validate_authorization(state, spec, AuthorizationOp::Create, local_users, index)?;
            Ok(vec![IdentityRecord::AuthorizationCreated(Authorization {
                key: mint(),
                owner_type: spec.owner_type,
                owner_id: spec.owner_id.clone(),
                resource_type: spec.resource_type,
                resource: spec.resource.clone(),
                permissions: spec.permissions.clone(),
            })])
        }
        IdentityCommand::UpdateAuthorization {
            authorization_key,
            spec,
        } => {
            if !state.authorizations.contains_key(authorization_key) {
                return Err(IdentityRejection::not_found(format!(
                    "Expected to update authorization with key {authorization_key}, but an authorization with this key does not exist"
                )));
            }
            validate_authorization(state, spec, AuthorizationOp::Update, local_users, index)?;
            Ok(vec![IdentityRecord::AuthorizationUpdated(Authorization {
                key: *authorization_key,
                owner_type: spec.owner_type,
                owner_id: spec.owner_id.clone(),
                resource_type: spec.resource_type,
                resource: spec.resource.clone(),
                permissions: spec.permissions.clone(),
            })])
        }
        IdentityCommand::DeleteAuthorization { authorization_key } => {
            let Some(existing) = state.authorizations.get(authorization_key) else {
                return Err(IdentityRejection::not_found(format!(
                    "Expected to delete authorization with key {authorization_key}, but an authorization with this key does not exist"
                )));
            };
            // `AuthorizationDeleteProcessor.rejectIfProtectedRoleOwner`.
            if existing.owner_type == OwnerType::Role && super::is_default_role(&existing.owner_id)
            {
                return Err(IdentityRejection::invalid_state(format!(
                    "Expected to delete authorization with key {authorization_key}, but it belongs to default role '{}' whose authorizations cannot be deleted.",
                    existing.owner_id
                )));
            }
            Ok(vec![IdentityRecord::AuthorizationDeleted(existing.clone())])
        }
        IdentityCommand::AddMember(m) => {
            let noun = m.target.noun();
            check_membership_shape(state, m, "add", local_users)?;
            if state.memberships.contains(m) {
                return Err(IdentityRejection::exists(format!(
                    "Expected to add entity with ID '{}' to {noun} with ID '{}', but the entity is already assigned to this {noun}.",
                    m.entity_id, m.target_id
                )));
            }
            Ok(vec![IdentityRecord::MemberAdded(m.clone())])
        }
        IdentityCommand::RemoveMember(m) => {
            let noun = m.target.noun();
            check_membership_shape(state, m, "remove", false)?;
            if !state.memberships.contains(m) {
                return Err(IdentityRejection::not_found(format!(
                    "Expected to remove entity with ID '{}' from {noun} with ID '{}', but the entity is not assigned to this {noun}.",
                    m.entity_id, m.target_id
                )));
            }
            Ok(vec![IdentityRecord::MemberRemoved(m.clone())])
        }
        IdentityCommand::Initialize(init) => initialize(state, init, local_users, mint),
        IdentityCommand::SetEnforcementPolicy(requested) => {
            set_enforcement_policy(state, *requested)
        }
        IdentityCommand::SetEnforcementPolicyGuarded {
            policy,
            forwarded_claims,
        } => {
            let enables_authorizations =
                !state.enforcement.authorizations_enabled && policy.authorizations_enabled;
            let has_administrator = enables_authorizations
                && super::admin_access::has_reachable_administrator(state, |claim| {
                    forwarded_claims.iter().any(|c| c == claim)
                });
            if policy_transition::guard_refuses(enables_authorizations, has_administrator) {
                return Err(IdentityRejection::invalid_state(format!(
                    "Expected to set the authorization enforcement policy to {}, but no \
                     principal could administer authorizations once it is enforced; grant one \
                     first.",
                    describe_policy(*policy)
                )));
            }
            set_enforcement_policy(state, *policy)
        }
    }
}

/// The unguarded roll-forward-only policy change.
fn set_enforcement_policy(
    state: &IdentityState,
    requested: AuthorizationPolicy,
) -> Result<Vec<IdentityRecord>, IdentityRejection> {
    match enforcement_transition(state.enforcement, requested) {
        PolicyTransition::Unchanged => Ok(Vec::new()),
        PolicyTransition::Forward => Ok(vec![IdentityRecord::EnforcementPolicySet(requested)]),
        PolicyTransition::Downgrade => Err(IdentityRejection::invalid_state(format!(
            "Expected to set the authorization enforcement policy to {}, but it would \
             disable a check that is enabled ({}); the policy only rolls forward.",
            describe_policy(requested),
            describe_policy(state.enforcement)
        ))),
    }
}

/// The roll-forward-only decision: the collector for the pure kernel
/// [`policy_transition::decide`].
pub(crate) fn enforcement_transition(
    current: AuthorizationPolicy,
    requested: AuthorizationPolicy,
) -> PolicyTransition {
    policy_transition::decide(
        (
            current.authorizations_enabled,
            current.multi_tenancy_checks_enabled,
        ),
        (
            requested.authorizations_enabled,
            requested.multi_tenancy_checks_enabled,
        ),
    )
}

fn describe_policy(p: AuthorizationPolicy) -> String {
    format!(
        "authorizations {}, tenant checks {}",
        if p.authorizations_enabled {
            "enabled"
        } else {
            "disabled"
        },
        if p.multi_tenancy_checks_enabled {
            "enabled"
        } else {
            "disabled"
        }
    )
}

/// `MappingRuleCreateProcessor` / `MappingRuleUpdateProcessor`: every field
/// (id, name, claim name, claim value) is required, else `NULL_VAL`.
fn require_mapping_rule_fields(
    verb: &str,
    mapping_rule_id: &str,
    name: &str,
    claim_name: &str,
    claim_value: &str,
) -> Result<(), IdentityRejection> {
    let blank = [mapping_rule_id, name, claim_name, claim_value]
        .iter()
        .any(|v| v.trim().is_empty());
    if blank {
        return Err(IdentityRejection::null_val(format!(
            "Expected to {verb} mapping rule with claimName '{claim_name}' and claimValue '{claim_value}' and name '{name}' and mappingRuleId '{mapping_rule_id}', but at least one of them is null."
        )));
    }
    Ok(())
}

fn reject_duplicate_claim(
    state: &IdentityState,
    verb: &str,
    except: Option<&str>,
    claim_name: &str,
    claim_value: &str,
) -> Result<(), IdentityRejection> {
    let dup = state.mapping_rules.values().any(|r| {
        Some(r.mapping_rule_id.as_str()) != except
            && r.claim_name == claim_name
            && r.claim_value == claim_value
    });
    if dup {
        return Err(IdentityRejection::exists(format!(
            "Expected to {verb} mapping rule with claimName '{claim_name}' and claimValue '{claim_value}', but a mapping rule with this claim already exists."
        )));
    }
    Ok(())
}

/// The checks of Camunda's `*AddEntityProcessor` / `*RemoveEntityProcessor`
/// before the assignment check: the gateway's required `entityId`, the
/// target (NOT_FOUND), then the entity (NOT_FOUND). An entity of a type the
/// target does not accept is reported as not existing, as Camunda's
/// `isEntityPresent` does.
fn check_membership_shape(
    state: &IdentityState,
    m: &Membership,
    verb: &str,
    local_users: bool,
) -> Result<(), IdentityRejection> {
    let noun = m.target.noun();
    require_id(&format!("{verb} an entity"), "entityId", &m.entity_id)?;
    if !state.target_exists(m.target, &m.target_id) {
        return Err(IdentityRejection::not_found(format!(
            "Expected to {verb} an entity to {noun} with ID '{}', but a {noun} with this ID does not exist.",
            m.target_id
        )));
    }
    if !state.member_present(m.target, m.entity_type, &m.entity_id, local_users) {
        return Err(IdentityRejection::not_found(format!(
            "Expected to {verb} an entity with ID '{}' and type '{}' to {noun} with ID '{}', but the entity doesn't exist.",
            m.entity_id,
            m.entity_type.as_str(),
            m.target_id
        )));
    }
    Ok(())
}

/// The bootstrap: the default tenant, the default roles and the configured
/// entities, decided one after another against a scratch copy of the state
/// through the same [`decide`] every API command uses. Fails closed: any
/// rejection rejects the whole initialization.
fn initialize(
    state: &IdentityState,
    init: &IdentityInitialization,
    local_users: bool,
    mint: &mut dyn FnMut() -> Key,
) -> Result<Vec<IdentityRecord>, IdentityRejection> {
    if state.initialized {
        return Ok(Vec::new());
    }
    let mut commands = Vec::new();
    if !state.tenants.contains_key(DEFAULT_TENANT_ID) {
        commands.push(IdentityCommand::CreateTenant {
            tenant_id: DEFAULT_TENANT_ID.to_string(),
            name: DEFAULT_TENANT_NAME.to_string(),
            description: String::new(),
        });
    }
    for c in super::default_role_commands() {
        let exists = matches!(&c, IdentityCommand::CreateRole { role_id, .. } if state.roles.contains_key(role_id));
        if !exists {
            commands.push(c);
        }
    }
    // `PlatformDefaultEntities`: every default role but `readonly-admin` is
    // a member of the default tenant.
    for role_id in super::DEFAULT_ROLE_IDS {
        let m = Membership {
            target: MembershipTarget::Tenant,
            target_id: DEFAULT_TENANT_ID.to_string(),
            entity_type: EntityType::Role,
            entity_id: role_id.to_string(),
        };
        if !state.memberships.contains(&m) {
            commands.push(IdentityCommand::AddMember(m));
        }
    }
    for u in &init.users {
        commands.push(IdentityCommand::CreateUser {
            username: u.username.clone(),
            name: u.name.clone(),
            email: u.email.clone(),
            password_hash: u.password_hash.clone(),
        });
    }
    for g in &init.groups {
        commands.push(IdentityCommand::CreateGroup {
            group_id: g.clone(),
            name: g.clone(),
            description: String::new(),
        });
    }
    for t in &init.tenants {
        if t != DEFAULT_TENANT_ID {
            commands.push(IdentityCommand::CreateTenant {
                tenant_id: t.clone(),
                name: t.clone(),
                description: String::new(),
            });
        }
    }
    for r in &init.mapping_rules {
        commands.push(IdentityCommand::CreateMappingRule {
            mapping_rule_id: r.mapping_rule_id.clone(),
            name: r.name.clone(),
            claim_name: r.claim_name.clone(),
            claim_value: r.claim_value.clone(),
        });
    }
    for m in &init.memberships {
        commands.push(IdentityCommand::AddMember(m.clone()));
    }
    for a in &init.authorizations {
        commands.push(IdentityCommand::CreateAuthorization(a.clone()));
    }
    let mut scratch = state.clone();
    let mut index = AuthorizationIndex::build(&scratch);
    let mut out = Vec::new();
    for c in &commands {
        let records =
            decide_indexed(&scratch, c, local_users, mint, Some(&index)).map_err(|r| {
                IdentityRejection {
                    kind: r.kind,
                    message: format!(
                        "Expected to initialize identity, but {}: {}",
                        c.name(),
                        r.message
                    ),
                }
            })?;
        // Planning, not delivery: these records were just decided against
        // `scratch`, so fold them directly. Delivery admission (`apply`)
        // would reject a revision-0 create once stamped history exists
        // (#2803) and fail the default-role memberships with NOT_FOUND.
        for r in &records {
            scratch.fold(r);
            index.apply(r);
        }
        out.extend(records);
    }
    out.push(IdentityRecord::Initialized);
    Ok(out)
}

#[cfg(test)]
mod enforcement_transition_tests {
    use super::*;

    /// The roll-forward decision over every pair of policies: a downgrade
    /// exactly when the join with the current policy is not the request.
    #[test]
    fn exhaustive_over_every_pair() {
        let mut all = Vec::new();
        for a in [false, true] {
            for t in [false, true] {
                all.push(AuthorizationPolicy {
                    authorizations_enabled: a,
                    multi_tenancy_checks_enabled: t,
                });
            }
        }
        for &current in &all {
            for &requested in &all {
                let expected = if current.join(requested) != requested {
                    PolicyTransition::Downgrade
                } else if current == requested {
                    PolicyTransition::Unchanged
                } else {
                    PolicyTransition::Forward
                };
                assert_eq!(
                    enforcement_transition(current, requested),
                    expected,
                    "{current:?} -> {requested:?}"
                );
            }
        }
    }
}

/// The authorization index of initialization (#2823).
#[cfg(test)]
mod authorization_index_tests {
    use proptest::prelude::*;

    use super::super::PermissionType;
    use super::*;

    fn spec(owner: usize, rt: usize, resource: usize, perms: usize) -> AuthorizationSpec {
        let resource_type = [
            AuthorizationResourceType::ProcessDefinition,
            AuthorizationResourceType::Resource,
        ][rt % 2];
        let supported = resource_type.supported();
        let mut permissions = BTreeSet::new();
        for (i, p) in supported.iter().take(3).enumerate() {
            if perms & (1 << i) != 0 {
                permissions.insert(*p);
            }
        }
        if permissions.is_empty() {
            permissions.insert(supported[0]);
        }
        AuthorizationSpec {
            owner_type: [OwnerType::Client, OwnerType::Tenant][owner % 2],
            owner_id: format!("o{}", owner % 3),
            resource_type,
            resource: if resource.is_multiple_of(2) {
                ResourceMatcher::Any
            } else {
                ResourceMatcher::Id(format!("r{resource}"))
            },
            permissions,
        }
    }

    /// Runs `commands` in order through either path, folding the accepted
    /// records; returns every decision.
    fn run(
        commands: &[IdentityCommand],
        indexed: bool,
    ) -> Vec<Result<Vec<IdentityRecord>, IdentityRejection>> {
        let mut state = IdentityState::default();
        let mut index = AuthorizationIndex::build(&state);
        let mut next = 0;
        let mut out = Vec::new();
        for c in commands {
            let mut mint = || {
                next += 1;
                next
            };
            let r = if indexed {
                decide_indexed(&state, c, false, &mut mint, Some(&index))
            } else {
                decide(&state, c, false, &mut mint)
            };
            if let Ok(records) = &r {
                for rec in records {
                    state.fold(rec);
                    index.apply(rec);
                }
            }
            out.push(r);
        }
        out
    }

    proptest! {
        /// The index finds exactly the duplicates (and the same first one,
        /// so the same rejection message) a full scan does, across creates,
        /// owner-moving updates and deletes.
        #[test]
        fn indexed_duplicate_check_matches_full_scan(
            ops in proptest::collection::vec((0usize..3, 0usize..6, 0usize..2, 0usize..4, 0usize..8, 1u64..6), 0..40)
        ) {
            let commands: Vec<IdentityCommand> = ops
                .iter()
                .map(|&(op, owner, rt, resource, perms, key)| {
                    let s = spec(owner, rt, resource, perms);
                    match op {
                        0 => IdentityCommand::CreateAuthorization(s),
                        1 => IdentityCommand::UpdateAuthorization { authorization_key: key, spec: s },
                        _ => IdentityCommand::DeleteAuthorization { authorization_key: key },
                    }
                })
                .collect();
            prop_assert_eq!(run(&commands, true), run(&commands, false));
        }
    }

    /// Initialization of 10k grants creates them all, plus a duplicate at
    /// the end is still rejected (the index sees every earlier grant).
    #[test]
    fn initialize_ten_thousand_grants() {
        let grant = |i: usize| AuthorizationSpec {
            owner_type: OwnerType::Client,
            owner_id: format!("client-{}", i % 100),
            resource_type: AuthorizationResourceType::ProcessDefinition,
            resource: ResourceMatcher::Id(format!("process-{i}")),
            permissions: BTreeSet::from([PermissionType::ReadProcessDefinition]),
        };
        let mut init = IdentityInitialization {
            authorizations: (0..10_000).map(grant).collect(),
            ..Default::default()
        };
        let mut next = 0;
        let mut mint = || {
            next += 1;
            next
        };
        let records = initialize(&IdentityState::default(), &init, false, &mut mint)
            .expect("distinct grants initialize");
        let mut state = IdentityState::default();
        for r in &records {
            state.fold(r);
        }
        let configured = state
            .authorizations
            .values()
            .filter(|a| a.owner_id.starts_with("client-"))
            .count();
        assert_eq!(configured, 10_000);

        init.authorizations.push(grant(4_242));
        let err = initialize(&IdentityState::default(), &init, false, &mut mint)
            .expect_err("a duplicate grant fails initialization");
        assert_eq!(err.kind, RejectionKind::AlreadyExists);
    }
}
