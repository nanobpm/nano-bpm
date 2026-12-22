//! **Identity** — users, groups, roles, tenants, mapping rules, authorizations
//! and memberships as replicated engine state (ADR 0071 §2,
//! https://github.com/nanobpm/nano-bpm/issues/2701).
//!
//! Identity is engine state (`State::identity`), changed only by the
//! replicated [`crate::Command::Identity`] command and recorded as
//! [`crate::Event::IdentityChanged`] records. Like deployments, identity is
//! written on partition 0 (one writer, one total order, one key space) and
//! every resulting record is installed in every other partition's own log by
//! the existing deployment install path ([`crate::Command::InstallDeployment`]
//! takes every [`crate::Event::is_deployment`] record, and identity records
//! are among them). Each partition therefore folds identity from its own log
//! and every replica of every partition holds the same identity state at the
//! same log position.
//!
//! The validation mirrors Camunda's processors (`UserCreateProcessor`,
//! `RoleCreateProcessor`, `AuthorizationCreateProcessor`, …), in their check
//! order: duplicate ids are `ALREADY_EXISTS`, unknown entities `NOT_FOUND`,
//! permissions the resource type does not support `INVALID_ARGUMENT`, blank
//! mapping-rule fields `NULL_VAL`, and changes to a protected default role
//! `INVALID_STATE`, using the [`AuthorizationResourceType`] table.
//!
//! **Passwords** arrive already hashed (argon2id, hashed at the gateway like
//! the basic provider's users file). The hash is part of the replicated user
//! record so every gateway can authenticate basic users against engine
//! state, but it is never exported: [`IdentityRecord::redacted`] blanks it
//! and the read model does not project identity records.
//!
//! [`authz`] is the engine authorization check over this state (Camunda's
//! `CslAuthorizationCheck`, `CslTenantCheck` and `UserTaskAuthorizationCheck`,
//! #2703), with its pure kernel in [`authz_kernel`]. With authorizations disabled behaviour is unchanged.

pub mod admin_access;
pub mod authz;
pub mod authz_kernel;
mod permissions;
mod policy_transition;
pub mod revision;
mod validate;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

pub use permissions::{AuthorizationResourceType, PermissionType};
pub use validate::{IdentityRejection, RejectionKind};

/// How one identity record folded into an [`IdentityState`] (#3053).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityApply {
    /// Applied in full (a sync: every entity it carries was taken or is
    /// covered by a newer local change).
    Applied,
    /// Skipped as older than this state: idempotent replay, nothing owed.
    Stale,
    /// A whole-state sync merged, but refused an entity this state cannot
    /// prove it saw deleted (a missed legacy create): the sync is owed again
    /// from a fresher capture, or a stamped full sync.
    Incomplete,
}

/// An engine key (the same `u64` as `crate::Key`; restated here so this
/// leaf module stays below `state` in the module layering).
pub type Key = u64;

/// The id of the tenant every single-tenant resource belongs to (Camunda's
/// `<default>`), created at initialization.
pub const DEFAULT_TENANT_ID: &str = crate::cluster_vars::DEFAULT_TENANT;
/// The default tenant's display name.
pub const DEFAULT_TENANT_NAME: &str = "Default";
/// The `*` resource id wildcard.
pub const WILDCARD: &str = "*";

/// The id of Camunda's built-in `admin` role.
pub const ADMIN_ROLE_ID: &str = "admin";
/// The id of Camunda's built-in `readonly-admin` role.
pub const READONLY_ADMIN_ROLE_ID: &str = "readonly-admin";
/// The id of Camunda's built-in `connectors` role.
pub const CONNECTORS_ROLE_ID: &str = "connectors";
/// The id of Camunda's built-in `app-integrations` role.
pub const APP_INTEGRATIONS_ROLE_ID: &str = "app-integrations";
/// The id of Camunda's built-in `rpa` role.
pub const RPA_ROLE_ID: &str = "rpa";
/// The id of Camunda's built-in `task-worker` role.
pub const TASK_WORKER_ROLE_ID: &str = "task-worker";

/// Camunda's protected default roles (`DefaultRole`): they cannot be updated
/// or deleted, nor their authorizations deleted (`INVALID_STATE`), and each
/// is a member of the default tenant. `readonly-admin` is not among them.
pub const DEFAULT_ROLE_IDS: [&str; 5] = [
    ADMIN_ROLE_ID,
    RPA_ROLE_ID,
    CONNECTORS_ROLE_ID,
    APP_INTEGRATIONS_ROLE_ID,
    TASK_WORKER_ROLE_ID,
];

/// Whether `id` names a protected default role ([`DEFAULT_ROLE_IDS`]).
pub fn is_default_role(id: &str) -> bool {
    DEFAULT_ROLE_IDS.contains(&id)
}

/// Who an authorization is granted to (Camunda `AuthorizationOwnerType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum OwnerType {
    User,
    Client,
    Group,
    Role,
    MappingRule,
    Tenant,
}

impl OwnerType {
    /// Camunda's wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            OwnerType::User => "USER",
            OwnerType::Client => "CLIENT",
            OwnerType::Group => "GROUP",
            OwnerType::Role => "ROLE",
            OwnerType::MappingRule => "MAPPING_RULE",
            OwnerType::Tenant => "TENANT",
        }
    }
}

/// The kind of entity a membership names (Camunda `EntityType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum EntityType {
    User,
    Client,
    Group,
    Role,
    MappingRule,
}

impl EntityType {
    /// Camunda's wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            EntityType::User => "USER",
            EntityType::Client => "CLIENT",
            EntityType::Group => "GROUP",
            EntityType::Role => "ROLE",
            EntityType::MappingRule => "MAPPING_RULE",
        }
    }
}

/// What an entity is a member of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum MembershipTarget {
    Group,
    Role,
    Tenant,
}

impl MembershipTarget {
    /// Lower-case noun for rejection messages.
    pub fn noun(self) -> &'static str {
        match self {
            MembershipTarget::Group => "group",
            MembershipTarget::Role => "role",
            MembershipTarget::Tenant => "tenant",
        }
    }

    /// The entity types Camunda accepts as members of this target
    /// (`GroupAddEntityProcessor`, `RoleAddEntityProcessor`,
    /// `TenantAddEntityProcessor`).
    pub fn accepts(self, entity: EntityType) -> bool {
        match self {
            MembershipTarget::Group => matches!(
                entity,
                EntityType::User | EntityType::Client | EntityType::MappingRule
            ),
            MembershipTarget::Role => matches!(
                entity,
                EntityType::User | EntityType::Client | EntityType::Group | EntityType::MappingRule
            ),
            MembershipTarget::Tenant => true,
        }
    }
}

/// What an authorization's resource side matches.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum ResourceMatcher {
    /// Every resource of the type (`resourceId = "*"`).
    Any,
    /// One resource, by id.
    Id(String),
    /// Resources whose named property holds the caller (Camunda 8.9 grants by
    /// property, e.g. a user task's `assignee`, `candidateUsers`,
    /// `candidateGroups`).
    Property(String),
}

impl ResourceMatcher {
    /// The matcher for a Camunda `resourceId` (`*` is the wildcard).
    pub fn from_resource_id(id: &str) -> ResourceMatcher {
        if id == WILDCARD {
            ResourceMatcher::Any
        } else {
            ResourceMatcher::Id(id.to_string())
        }
    }
}

/// A user (Camunda `UserRecord`). `password_hash` is an argon2id PHC string,
/// never a plaintext password.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct User {
    pub key: Key,
    pub username: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub name: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub email: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub password_hash: String,
}

/// A group, role or tenant: the three named containers of members.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NamedEntity {
    pub key: Key,
    pub id: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub name: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub description: String,
}

/// A mapping rule (Camunda `MappingRuleRecord`): a token claim that, when
/// present with this value, makes the caller the rule's entity.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MappingRule {
    pub key: Key,
    pub mapping_rule_id: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub name: String,
    pub claim_name: String,
    pub claim_value: String,
}

/// An authorization (Camunda `AuthorizationRecord`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Authorization {
    pub key: Key,
    pub owner_type: OwnerType,
    pub owner_id: String,
    pub resource_type: AuthorizationResourceType,
    pub resource: ResourceMatcher,
    pub permissions: BTreeSet<PermissionType>,
}

/// One membership: `entity` is a member of `target`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Membership {
    pub target: MembershipTarget,
    pub target_id: String,
    pub entity_type: EntityType,
    pub entity_id: String,
}

/// The authorization fields a create or update carries.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AuthorizationSpec {
    pub owner_type: OwnerType,
    pub owner_id: String,
    pub resource_type: AuthorizationResourceType,
    pub resource: ResourceMatcher,
    pub permissions: BTreeSet<PermissionType>,
}

/// An identity mutation (the payload of [`crate::Command::Identity`]).
/// Every command is validated on partition 0 as Camunda's processor for it
/// does; a rejection emits nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IdentityCommand {
    CreateUser {
        username: String,
        name: String,
        email: String,
        password_hash: String,
    },
    /// `None` fields are left unchanged.
    UpdateUser {
        username: String,
        name: Option<String>,
        email: Option<String>,
        password_hash: Option<String>,
    },
    DeleteUser {
        username: String,
    },
    CreateGroup {
        group_id: String,
        name: String,
        description: String,
    },
    UpdateGroup {
        group_id: String,
        name: String,
        description: String,
    },
    DeleteGroup {
        group_id: String,
    },
    CreateRole {
        role_id: String,
        name: String,
        description: String,
    },
    UpdateRole {
        role_id: String,
        name: String,
        description: String,
    },
    DeleteRole {
        role_id: String,
    },
    CreateTenant {
        tenant_id: String,
        name: String,
        description: String,
    },
    UpdateTenant {
        tenant_id: String,
        name: String,
        description: String,
    },
    DeleteTenant {
        tenant_id: String,
    },
    CreateMappingRule {
        mapping_rule_id: String,
        name: String,
        claim_name: String,
        claim_value: String,
    },
    UpdateMappingRule {
        mapping_rule_id: String,
        name: String,
        claim_name: String,
        claim_value: String,
    },
    DeleteMappingRule {
        mapping_rule_id: String,
    },
    CreateAuthorization(AuthorizationSpec),
    UpdateAuthorization {
        authorization_key: Key,
        spec: AuthorizationSpec,
    },
    DeleteAuthorization {
        authorization_key: Key,
    },
    AddMember(Membership),
    RemoveMember(Membership),
    /// First-start bootstrap (Camunda `IdentitySetupInitializeProcessor`):
    /// creates the default tenant, the default roles with their grants, and
    /// the configured initial entities. Runs once per cluster: once identity
    /// is initialized, a later `Initialize` emits nothing. Fails closed: if
    /// any configured entity is rejected, nothing is written.
    Initialize(IdentityInitialization),
    /// Sets the replicated engine authorization enforcement policy (ADR 0071
    /// rule 4, #2827): whether the engine checks authorizations and tenants.
    /// Off by default. Roll forward only: a flag that is on cannot be
    /// switched off (`INVALID_STATE`); requesting the policy already in force
    /// emits nothing. Entries carrying it are stamped with the
    /// `CLUSTER_VERSION` that introduced it, so an older binary refuses the
    /// log instead of deciding without the policy.
    SetEnforcementPolicy(authz::AuthorizationPolicy),
    /// [`Self::SetEnforcementPolicy`] with the lock-out guard (#4091): when
    /// it would turn authorization checks on, the engine first checks, on
    /// the state it applies the change to, that some principal could still
    /// administer authorizations
    /// ([`admin_access::has_reachable_administrator`], counting a mapping
    /// rule only when its claim is in `forwarded_claims`). Without one it is
    /// rejected (`INVALID_STATE`) and the policy is left as it was, so a
    /// concurrent revocation of the last administrator can never enable an
    /// enforcement nobody can administer. The forwarded claims travel in the
    /// command so every replica decides the same.
    SetEnforcementPolicyGuarded {
        policy: authz::AuthorizationPolicy,
        /// The token claims the gateway forwards to the engine.
        forwarded_claims: Vec<String>,
    },
}

impl IdentityCommand {
    /// The stable command name (metrics, logs).
    pub fn name(&self) -> &'static str {
        match self {
            IdentityCommand::CreateUser { .. } => "create_user",
            IdentityCommand::UpdateUser { .. } => "update_user",
            IdentityCommand::DeleteUser { .. } => "delete_user",
            IdentityCommand::CreateGroup { .. } => "create_group",
            IdentityCommand::UpdateGroup { .. } => "update_group",
            IdentityCommand::DeleteGroup { .. } => "delete_group",
            IdentityCommand::CreateRole { .. } => "create_role",
            IdentityCommand::UpdateRole { .. } => "update_role",
            IdentityCommand::DeleteRole { .. } => "delete_role",
            IdentityCommand::CreateTenant { .. } => "create_tenant",
            IdentityCommand::UpdateTenant { .. } => "update_tenant",
            IdentityCommand::DeleteTenant { .. } => "delete_tenant",
            IdentityCommand::CreateMappingRule { .. } => "create_mapping_rule",
            IdentityCommand::UpdateMappingRule { .. } => "update_mapping_rule",
            IdentityCommand::DeleteMappingRule { .. } => "delete_mapping_rule",
            IdentityCommand::CreateAuthorization(_) => "create_authorization",
            IdentityCommand::UpdateAuthorization { .. } => "update_authorization",
            IdentityCommand::DeleteAuthorization { .. } => "delete_authorization",
            IdentityCommand::AddMember(_) => "add_member",
            IdentityCommand::RemoveMember(_) => "remove_member",
            IdentityCommand::Initialize(_) => "initialize_identity",
            IdentityCommand::SetEnforcementPolicy(_) => "set_enforcement_policy",
            IdentityCommand::SetEnforcementPolicyGuarded { .. } => {
                "set_enforcement_policy_guarded"
            }
        }
    }

    /// The identifying strings hashed into the command's identity.
    pub(crate) fn identity_parts(&self) -> Vec<&str> {
        match self {
            IdentityCommand::CreateUser { username, .. }
            | IdentityCommand::UpdateUser { username, .. }
            | IdentityCommand::DeleteUser { username } => vec![username],
            IdentityCommand::CreateGroup { group_id, .. }
            | IdentityCommand::UpdateGroup { group_id, .. }
            | IdentityCommand::DeleteGroup { group_id } => vec![group_id],
            IdentityCommand::CreateRole { role_id, .. }
            | IdentityCommand::UpdateRole { role_id, .. }
            | IdentityCommand::DeleteRole { role_id } => vec![role_id],
            IdentityCommand::CreateTenant { tenant_id, .. }
            | IdentityCommand::UpdateTenant { tenant_id, .. }
            | IdentityCommand::DeleteTenant { tenant_id } => vec![tenant_id],
            IdentityCommand::CreateMappingRule {
                mapping_rule_id, ..
            }
            | IdentityCommand::UpdateMappingRule {
                mapping_rule_id, ..
            }
            | IdentityCommand::DeleteMappingRule { mapping_rule_id } => vec![mapping_rule_id],
            IdentityCommand::CreateAuthorization(spec)
            | IdentityCommand::UpdateAuthorization { spec, .. } => {
                vec![spec.owner_type.as_str(), &spec.owner_id]
            }
            IdentityCommand::DeleteAuthorization { .. }
            | IdentityCommand::Initialize(_)
            | IdentityCommand::SetEnforcementPolicy(_)
            | IdentityCommand::SetEnforcementPolicyGuarded { .. } => Vec::new(),
            IdentityCommand::AddMember(m) | IdentityCommand::RemoveMember(m) => {
                vec![m.target.noun(), &m.target_id, &m.entity_id]
            }
        }
    }

    /// The authorization key a command names, if any.
    pub(crate) fn authorization_key(&self) -> Option<Key> {
        match self {
            IdentityCommand::UpdateAuthorization {
                authorization_key, ..
            }
            | IdentityCommand::DeleteAuthorization { authorization_key } => {
                Some(*authorization_key)
            }
            _ => None,
        }
    }
}

/// Initialization config (Camunda `camunda.security.initialization`): the
/// initial users, groups, mapping rules, memberships and authorizations
/// created with the defaults on first start. The host builds it from its
/// config, including the migration of the TOML grants and the basic users
/// file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct IdentityInitialization {
    #[cfg_attr(feature = "serde", serde(default))]
    pub users: Vec<InitialUser>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub groups: Vec<String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub tenants: Vec<String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub mapping_rules: Vec<InitialMappingRule>,
    /// Memberships, including role memberships of the default roles
    /// (`target = Role`, `target_id = "admin"`, …).
    #[cfg_attr(feature = "serde", serde(default))]
    pub memberships: Vec<Membership>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub authorizations: Vec<AuthorizationSpec>,
}

impl IdentityInitialization {
    /// Approximate serialized size, for proposal batching.
    pub fn approx_bytes(&self) -> u64 {
        let s = |v: &str| v.len() as u64 + 16;
        let users: u64 = self
            .users
            .iter()
            .map(|u| s(&u.username) + s(&u.name) + s(&u.email) + s(&u.password_hash))
            .sum();
        let names: u64 = self.groups.iter().chain(&self.tenants).map(|g| s(g)).sum();
        let rules: u64 = self
            .mapping_rules
            .iter()
            .map(|r| s(&r.mapping_rule_id) + s(&r.name) + s(&r.claim_name) + s(&r.claim_value))
            .sum();
        let members: u64 = self
            .memberships
            .iter()
            .map(|m| s(&m.target_id) + s(&m.entity_id))
            .sum();
        let auths: u64 = self
            .authorizations
            .iter()
            .map(|a| s(&a.owner_id) + 16 * a.permissions.len() as u64)
            .sum();
        users + names + rules + members + auths
    }
}

/// An initial user. `password_hash` is already hashed by the host.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InitialUser {
    pub username: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub name: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub email: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub password_hash: String,
}

/// An initial mapping rule.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InitialMappingRule {
    pub mapping_rule_id: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub name: String,
    pub claim_name: String,
    pub claim_value: String,
}

/// One identity state change (the payload of
/// [`crate::Event::IdentityChanged`]). Every record carries the full
/// post-change entity, so applying it is an idempotent upsert or removal and
/// re-installing a record on another partition converges.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IdentityRecord {
    UserCreated(User),
    UserUpdated(User),
    UserDeleted(User),
    GroupCreated(NamedEntity),
    GroupUpdated(NamedEntity),
    GroupDeleted(NamedEntity),
    RoleCreated(NamedEntity),
    RoleUpdated(NamedEntity),
    RoleDeleted(NamedEntity),
    TenantCreated(NamedEntity),
    TenantUpdated(NamedEntity),
    TenantDeleted(NamedEntity),
    MappingRuleCreated(MappingRule),
    MappingRuleUpdated(MappingRule),
    MappingRuleDeleted(MappingRule),
    AuthorizationCreated(Authorization),
    AuthorizationUpdated(Authorization),
    AuthorizationDeleted(Authorization),
    MemberAdded(Membership),
    MemberRemoved(Membership),
    /// Identity was initialized (the defaults and initial config are
    /// written); a later `Initialize` is a no-op.
    Initialized,
    /// The whole identity state as partition 0 holds it, replacing the
    /// receiver's. Only the deployment reconcile and replica seed emit it
    /// (never a command), so a partition that missed a live copy converges;
    /// live copies are idempotent and installed in partition 0's commit order
    /// under the deployment pipeline. Ordering across leader changes is not
    /// guaranteed, so both carry partition 0's revision (#2803): a sync older
    /// than the receiver's state, or a delta not newer, is skipped.
    Synced(Box<IdentityState>),
    /// The enforcement policy now in force (#2827): the full post-change
    /// policy, so re-applying it is idempotent. Additive new variant.
    EnforcementPolicySet(authz::AuthorizationPolicy),
}

impl IdentityRecord {
    /// Whether this record carries a non-default enforcement policy
    /// (#2827), directly or inside a whole-state sync: the content an older
    /// binary would drop or misread, so the transport stamps its entry with
    /// the enforcement-policy cluster version.
    pub fn carries_enforcement_policy(&self) -> bool {
        match self {
            IdentityRecord::EnforcementPolicySet(_) => true,
            IdentityRecord::Synced(state) => !state.enforcement.is_off(),
            _ => false,
        }
    }

    /// The record undoing this create/update (its delete, or a
    /// membership's removal), for the sync merge (#2803). `None` for
    /// records that are not entity upserts.
    fn removal(&self) -> Option<IdentityRecord> {
        Some(match self.clone() {
            IdentityRecord::UserCreated(u) | IdentityRecord::UserUpdated(u) => {
                IdentityRecord::UserDeleted(u)
            }
            IdentityRecord::GroupCreated(e) | IdentityRecord::GroupUpdated(e) => {
                IdentityRecord::GroupDeleted(e)
            }
            IdentityRecord::RoleCreated(e) | IdentityRecord::RoleUpdated(e) => {
                IdentityRecord::RoleDeleted(e)
            }
            IdentityRecord::TenantCreated(e) | IdentityRecord::TenantUpdated(e) => {
                IdentityRecord::TenantDeleted(e)
            }
            IdentityRecord::MappingRuleCreated(m) | IdentityRecord::MappingRuleUpdated(m) => {
                IdentityRecord::MappingRuleDeleted(m)
            }
            IdentityRecord::AuthorizationCreated(a) | IdentityRecord::AuthorizationUpdated(a) => {
                IdentityRecord::AuthorizationDeleted(a)
            }
            IdentityRecord::MemberAdded(m) => IdentityRecord::MemberRemoved(m),
            _ => return None,
        })
    }

    /// Whether this record is a whole-state sync carrying partition 0's
    /// revisions (#2803), fields a pre-revision binary would drop.
    pub fn carries_identity_revision(&self) -> bool {
        match self {
            IdentityRecord::Synced(state) => {
                state.revision != 0 || !state.entity_revisions.is_empty()
            }
            _ => false,
        }
    }

    /// The identity of the entity a delta changes (#2803), shared by its
    /// create, update and delete (and a membership's add and remove), so
    /// their revisions are compared per entity. `None` for whole-state and
    /// monotonic records.
    pub fn entity_key(&self) -> Option<String> {
        Some(match self {
            IdentityRecord::UserCreated(u)
            | IdentityRecord::UserUpdated(u)
            | IdentityRecord::UserDeleted(u) => format!("user\u{0}{}", u.username),
            IdentityRecord::GroupCreated(e)
            | IdentityRecord::GroupUpdated(e)
            | IdentityRecord::GroupDeleted(e) => format!("group\u{0}{}", e.id),
            IdentityRecord::RoleCreated(e)
            | IdentityRecord::RoleUpdated(e)
            | IdentityRecord::RoleDeleted(e) => format!("role\u{0}{}", e.id),
            IdentityRecord::TenantCreated(e)
            | IdentityRecord::TenantUpdated(e)
            | IdentityRecord::TenantDeleted(e) => format!("tenant\u{0}{}", e.id),
            IdentityRecord::MappingRuleCreated(m)
            | IdentityRecord::MappingRuleUpdated(m)
            | IdentityRecord::MappingRuleDeleted(m) => {
                format!("mapping-rule\u{0}{}", m.mapping_rule_id)
            }
            IdentityRecord::AuthorizationCreated(a)
            | IdentityRecord::AuthorizationUpdated(a)
            | IdentityRecord::AuthorizationDeleted(a) => format!("authorization\u{0}{}", a.key),
            // Several free-form ids: each is length-prefixed, so an id
            // containing the separator cannot make two memberships share a
            // key (the single-id keys above are unambiguous: the kind
            // prefix holds no NUL, so the first NUL ends it).
            IdentityRecord::MemberAdded(m) | IdentityRecord::MemberRemoved(m) => format!(
                "member\u{0}{:?}\u{0}{}:{}\u{0}{:?}\u{0}{}:{}",
                m.target,
                m.target_id.len(),
                m.target_id,
                m.entity_type,
                m.entity_id.len(),
                m.entity_id
            ),
            IdentityRecord::Initialized
            | IdentityRecord::Synced(_)
            | IdentityRecord::EnforcementPolicySet(_) => return None,
        })
    }

    /// The entity key this record carries (0 for keyless records).
    pub fn key(&self) -> Key {
        match self {
            IdentityRecord::UserCreated(u)
            | IdentityRecord::UserUpdated(u)
            | IdentityRecord::UserDeleted(u) => u.key,
            IdentityRecord::GroupCreated(e)
            | IdentityRecord::GroupUpdated(e)
            | IdentityRecord::GroupDeleted(e)
            | IdentityRecord::RoleCreated(e)
            | IdentityRecord::RoleUpdated(e)
            | IdentityRecord::RoleDeleted(e)
            | IdentityRecord::TenantCreated(e)
            | IdentityRecord::TenantUpdated(e)
            | IdentityRecord::TenantDeleted(e) => e.key,
            IdentityRecord::MappingRuleCreated(m)
            | IdentityRecord::MappingRuleUpdated(m)
            | IdentityRecord::MappingRuleDeleted(m) => m.key,
            IdentityRecord::AuthorizationCreated(a)
            | IdentityRecord::AuthorizationUpdated(a)
            | IdentityRecord::AuthorizationDeleted(a) => a.key,
            IdentityRecord::MemberAdded(_)
            | IdentityRecord::MemberRemoved(_)
            | IdentityRecord::Initialized
            | IdentityRecord::EnforcementPolicySet(_) => 0,
            // The highest key the state carries, so a replica's allocator
            // never reissues one.
            IdentityRecord::Synced(state) => state.max_key(),
        }
    }

    /// The record with every secret removed (the password hash), for any
    /// surface outside the replicated log: exporters, the read model,
    /// debug output. The log itself keeps the hash, so every partition can
    /// authenticate against it.
    pub fn redacted(&self) -> IdentityRecord {
        let mut r = self.clone();
        if let IdentityRecord::UserCreated(u)
        | IdentityRecord::UserUpdated(u)
        | IdentityRecord::UserDeleted(u) = &mut r
        {
            u.password_hash.clear();
        }
        if let IdentityRecord::Synced(state) = &mut r {
            for u in state.users.values_mut() {
                u.password_hash.clear();
            }
        }
        r
    }

    /// Approximate serialized size, for install batching.
    pub fn approx_bytes(&self) -> u64 {
        let s = |v: &str| v.len() as u64;
        64 + match self {
            IdentityRecord::UserCreated(u)
            | IdentityRecord::UserUpdated(u)
            | IdentityRecord::UserDeleted(u) => {
                s(&u.username) + s(&u.name) + s(&u.email) + s(&u.password_hash)
            }
            IdentityRecord::GroupCreated(e)
            | IdentityRecord::GroupUpdated(e)
            | IdentityRecord::GroupDeleted(e)
            | IdentityRecord::RoleCreated(e)
            | IdentityRecord::RoleUpdated(e)
            | IdentityRecord::RoleDeleted(e)
            | IdentityRecord::TenantCreated(e)
            | IdentityRecord::TenantUpdated(e)
            | IdentityRecord::TenantDeleted(e) => s(&e.id) + s(&e.name) + s(&e.description),
            IdentityRecord::MappingRuleCreated(m)
            | IdentityRecord::MappingRuleUpdated(m)
            | IdentityRecord::MappingRuleDeleted(m) => {
                s(&m.mapping_rule_id) + s(&m.name) + s(&m.claim_name) + s(&m.claim_value)
            }
            IdentityRecord::AuthorizationCreated(a)
            | IdentityRecord::AuthorizationUpdated(a)
            | IdentityRecord::AuthorizationDeleted(a) => {
                s(&a.owner_id) + 16 * a.permissions.len() as u64
            }
            IdentityRecord::MemberAdded(m) | IdentityRecord::MemberRemoved(m) => {
                s(&m.target_id) + s(&m.entity_id)
            }
            IdentityRecord::Initialized | IdentityRecord::EnforcementPolicySet(_) => 0,
            IdentityRecord::Synced(state) => state.approx_bytes(),
        }
    }
}

/// The `400` detail Camunda 8.10 answers when a request names a non-default
/// tenant while multi-tenancy is disabled (#3207): `None` when `tenant_id` is
/// absent or the default tenant, or when the enforcement policy has
/// multi-tenancy checks enabled. The ONE rule and wording every tenant-scoped
/// endpoint (native gateway and engine-wasm) shares, so neither can drift.
pub fn multi_tenancy_disabled_rejection(
    state: &IdentityState,
    tenant_id: Option<&str>,
    operation: &str,
) -> Option<String> {
    let other = tenant_id.filter(|t| *t != crate::DEFAULT_TENANT)?;
    if state.enforcement.multi_tenancy_checks_enabled {
        return None;
    }
    Some(format!(
        "Expected to handle request {operation} with tenant identifier '{other}', \
         but multi-tenancy is disabled"
    ))
}

/// The identity state of a partition, folded only from
/// [`crate::Event::IdentityChanged`] records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct IdentityState {
    #[cfg_attr(feature = "serde", serde(default))]
    pub initialized: bool,
    /// Users by username.
    #[cfg_attr(feature = "serde", serde(default))]
    pub users: crate::shared_map::SharedMap<String, User>,
    /// Groups by id.
    #[cfg_attr(feature = "serde", serde(default))]
    pub groups: crate::shared_map::SharedMap<String, NamedEntity>,
    /// Roles by id.
    #[cfg_attr(feature = "serde", serde(default))]
    pub roles: crate::shared_map::SharedMap<String, NamedEntity>,
    /// Tenants by id.
    #[cfg_attr(feature = "serde", serde(default))]
    pub tenants: crate::shared_map::SharedMap<String, NamedEntity>,
    /// Mapping rules by id.
    #[cfg_attr(feature = "serde", serde(default))]
    pub mapping_rules: crate::shared_map::SharedMap<String, MappingRule>,
    /// Authorizations by key. Decoded with [`authorizations_by_key`] so the
    /// state also decodes when a tagged envelope buffers it (#2805).
    #[cfg_attr(
        feature = "serde",
        serde(default, deserialize_with = "authorizations_by_key")
    )]
    pub authorizations: crate::shared_map::SharedMap<Key, Authorization>,
    /// Every membership.
    #[cfg_attr(feature = "serde", serde(default))]
    pub memberships: crate::shared_map::SharedSet<Membership>,
    /// The replicated enforcement policy (#2827). Off by default, and
    /// omitted when off so states written before it keep their encoding.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "authz::AuthorizationPolicy::is_off")
    )]
    pub enforcement: authz::AuthorizationPolicy,
    /// Partition 0's identity revision this state reflects (#2803): the
    /// revision of the last stamped change folded in, carried by a
    /// [`IdentityRecord::Synced`] so a stale sync or delta is rejected
    /// ([`revision::admit`]). 0 (unstamped) is omitted, so states written
    /// before it keep their encoding.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "revision_is_unstamped")
    )]
    pub revision: u64,
    /// Partition 0's revision of the last stamped change to each entity
    /// (#2803), keyed by [`IdentityRecord::entity_key`]. A delta is admitted
    /// only when newer than ITS entity's revision, so deltas for unrelated
    /// entities may arrive in any order; a delete keeps its entry (a
    /// tombstone), so a delayed create cannot resurrect the entity. Omitted
    /// when empty, so states written before it keep their encoding.
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "crate::shared_map::SharedMap::is_empty"
        )
    )]
    pub entity_revisions: crate::shared_map::SharedMap<String, u64>,
    /// The highest revision of a whole-state sync this state installed as
    /// newer than itself (#2803): the full-sync baseline watermark. Unstamped
    /// entities carry no entity revision, so a sync older than this baseline
    /// never rewinds them (a deletion before stamping began has no
    /// tombstone). 0 (none) is omitted, so states written before it keep
    /// their encoding.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "revision_is_unstamped")
    )]
    pub sync_baseline: u64,
}

/// Decodes [`IdentityState::authorizations`], accepting each map key as a
/// number or as its decimal string (#2805). The encoding is unchanged (JSON
/// object keys are always strings), but serde's buffered decoding inside an
/// internally tagged enum (e.g. the falcon `installDeployment` frame) hands
/// the keys over as strings, which a plain `u64` key refuses.
#[cfg(feature = "serde")]
fn authorizations_by_key<'de, D>(
    d: D,
) -> Result<crate::shared_map::SharedMap<Key, Authorization>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    /// A map key given as a number or as its decimal string.
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct LenientKey(Key);
    impl<'de> serde::Deserialize<'de> for LenientKey {
        fn deserialize<D2: serde::Deserializer<'de>>(d: D2) -> Result<Self, D2::Error> {
            struct V;
            impl serde::de::Visitor<'_> for V {
                type Value = LenientKey;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("an authorization key (u64 or decimal string)")
                }
                fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<LenientKey, E> {
                    Ok(LenientKey(v))
                }
                fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<LenientKey, E> {
                    Key::try_from(v).map(LenientKey).map_err(E::custom)
                }
                fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<LenientKey, E> {
                    v.parse::<Key>().map(LenientKey).map_err(E::custom)
                }
            }
            d.deserialize_any(V)
        }
    }
    let raw: BTreeMap<LenientKey, Authorization> = serde::Deserialize::deserialize(d)?;
    Ok(raw.into_iter().map(|(k, v)| (k.0, v)).collect())
}

#[cfg(feature = "serde")]
fn revision_is_unstamped(r: &u64) -> bool {
    *r == 0
}

impl IdentityState {
    /// Whether nothing was ever folded (snapshot elision).
    pub fn is_unused(&self) -> bool {
        self == &IdentityState::default()
    }

    /// This state's replicated content: without the node-local
    /// [`Self::sync_baseline`] (#2803), which records which syncs THIS
    /// partition installed and so legitimately differs between replicas of
    /// the same identity state. Compare replicas through it.
    pub fn replicated(&self) -> IdentityState {
        IdentityState {
            sync_baseline: 0,
            ..self.clone()
        }
    }

    /// The highest entity key held.
    pub fn max_key(&self) -> Key {
        let users = self.users.values().map(|u| u.key);
        let named = self
            .groups
            .values()
            .chain(self.roles.values())
            .chain(self.tenants.values())
            .map(|e| e.key);
        let rules = self.mapping_rules.values().map(|r| r.key);
        let auths = self.authorizations.keys().copied();
        users
            .chain(named)
            .chain(rules)
            .chain(auths)
            .max()
            .unwrap_or(0)
    }

    /// Approximate serialized size, for install batching.
    pub fn approx_bytes(&self) -> u64 {
        let mut n: u64 = 64;
        n = n.saturating_add(
            self.users
                .values()
                .map(|u| IdentityRecord::UserCreated(u.clone()).approx_bytes())
                .sum(),
        );
        for e in self
            .groups
            .values()
            .chain(self.roles.values())
            .chain(self.tenants.values())
        {
            n = n.saturating_add(64 + (e.id.len() + e.name.len() + e.description.len()) as u64);
        }
        for r in self.mapping_rules.values() {
            n = n.saturating_add(IdentityRecord::MappingRuleCreated(r.clone()).approx_bytes());
        }
        for a in self.authorizations.values() {
            n = n.saturating_add(64 + a.owner_id.len() as u64 + 16 * a.permissions.len() as u64);
        }
        for m in &self.memberships {
            n = n.saturating_add(64 + (m.target_id.len() + m.entity_id.len()) as u64);
        }
        n
    }

    /// The revision partition 0 stamps on the next change it commits.
    pub fn next_revision(&self) -> u64 {
        self.revision.saturating_add(1)
    }

    /// Folds one record stamped with partition 0's `revision` (0 =
    /// unstamped). A record older than this state's revision is skipped
    /// (#2803), so a delayed sync or delta never rewinds an entity.
    /// Returns whether the record was applied (completely, for a sync).
    pub fn apply(&mut self, record: &IdentityRecord, revision: u64) -> bool {
        self.apply_outcome(record, revision) == IdentityApply::Applied
    }

    /// [`apply`](Self::apply), telling a skipped stale record apart from a
    /// whole-state sync merged incompletely (#3053): the latter refused a
    /// missing legacy entity, so its deliverer must retry with a fresher
    /// seed, while a stale record is simply idempotent replay.
    pub fn apply_outcome(&mut self, record: &IdentityRecord, revision: u64) -> IdentityApply {
        use revision::{admit, Admission, RecordShape};
        // An unstamped seed (captured before the first stamped change, or
        // from an older binary) reaching a state that holds stamped changes
        // merges like an older sync, so it never restores an entity deleted
        // at a stamped revision nor erases its tombstone (#2803). A receiver
        // with no stamped history replaces as before.
        if let IdentityRecord::Synced(state) = record {
            if state.revision == 0 && self.revision != 0 {
                return Self::sync_outcome(self.merge_older_sync(state));
            }
        }
        let entity = record.entity_key();
        // Fail closed (#2803, decisions A and C): once this state holds
        // stamped history, a revision-0 create/update cannot be told apart
        // from a stale record, whether the entity is absent (it would be
        // resurrected) or present (a delayed legacy update would restore an
        // older value, e.g. a superseded password hash). The same holds for
        // a delayed unstamped delete/member-remove, which would undo a later
        // legacy re-create/re-add. Every unstamped entity delta is rejected;
        // a legacy change this replica genuinely missed is repaired only by
        // an authoritative full sync.
        if revision == 0 && self.revision != 0 && entity.is_some() {
            return IdentityApply::Stale;
        }
        let (current, incoming, shape) = match (record, &entity) {
            (IdentityRecord::Synced(state), _) => {
                (self.revision, state.revision, RecordShape::Sync)
            }
            // A full sync this state installed covers every entity, so a
            // delta is compared against it too: a delayed unstamped delta
            // cannot rewind an entity the sync left absent (#2803).
            (_, Some(key)) => (
                self.entity_revisions
                    .get(key)
                    .copied()
                    .unwrap_or(0)
                    .max(self.sync_baseline),
                revision,
                RecordShape::Delta,
            ),
            (_, None) => (self.revision, revision, RecordShape::Monotonic),
        };
        let next = match admit(current, incoming, shape) {
            Admission::Apply(next) => next,
            Admission::Stale => {
                // An older whole-state sync still repairs every entity this
                // state holds no newer change to (#2803).
                if let IdentityRecord::Synced(state) = record {
                    return Self::sync_outcome(self.merge_older_sync(state));
                }
                return IdentityApply::Stale;
            }
        };
        self.fold(record);
        match entity {
            // A delta moves its entity's revision; the partition revision is
            // the high-water mark over every admitted change.
            Some(key) => {
                if next != 0 {
                    self.entity_revisions.insert(key, next);
                }
                self.revision = self.revision.max(next);
            }
            None => self.revision = next,
        }
        IdentityApply::Applied
    }

    fn sync_outcome(complete: bool) -> IdentityApply {
        if complete {
            IdentityApply::Applied
        } else {
            IdentityApply::Incomplete
        }
    }

    /// Every entity this state holds, as the record creating it, keyed by
    /// [`IdentityRecord::entity_key`] (#2803).
    fn entity_records(&self) -> BTreeMap<String, IdentityRecord> {
        let mut out = Vec::new();
        out.extend(
            self.users
                .values()
                .cloned()
                .map(IdentityRecord::UserCreated),
        );
        out.extend(
            self.groups
                .values()
                .cloned()
                .map(IdentityRecord::GroupCreated),
        );
        out.extend(
            self.roles
                .values()
                .cloned()
                .map(IdentityRecord::RoleCreated),
        );
        out.extend(
            self.tenants
                .values()
                .cloned()
                .map(IdentityRecord::TenantCreated),
        );
        out.extend(
            self.mapping_rules
                .values()
                .cloned()
                .map(IdentityRecord::MappingRuleCreated),
        );
        out.extend(
            self.authorizations
                .values()
                .cloned()
                .map(IdentityRecord::AuthorizationCreated),
        );
        out.extend(
            self.memberships
                .iter()
                .cloned()
                .map(IdentityRecord::MemberAdded),
        );
        out.into_iter()
            .filter_map(|r| r.entity_key().map(|k| (k, r)))
            .collect()
    }

    /// Merges a whole-state sync OLDER than this state (#2803): a partition
    /// that missed change 9 but already holds an unrelated change 10 must
    /// still be repaired by the revision-9 seed. Each entity takes the
    /// sync's version (present or absent) unless this state holds a newer
    /// change to it ([`revision::local_entity_wins`]), so the repair lands
    /// and no newer local change is rewound.
    ///
    /// Returns whether the sync was applied completely: `false` when it
    /// held an unstamped entity absent locally that the merge refused to
    /// add (fail closed, #2803 decision A). Such a seed is not acknowledged
    /// as complete; only an explicit full sync repairs a missed legacy create.
    fn merge_older_sync(&mut self, sync: &IdentityState) -> bool {
        let mut complete = true;
        let mut merged = sync.clone();
        let local = self.entity_records();
        let incoming = sync.entity_records();
        for (key, &local_rev) in &self.entity_revisions {
            let sync_rev = sync.entity_revisions.get(key).copied().unwrap_or(0);
            if !revision::local_entity_wins(local_rev, sync_rev) {
                continue;
            }
            if let Some(r) = incoming.get(key) {
                if let Some(removal) = r.removal() {
                    merged.fold(&removal);
                }
            }
            if let Some(r) = local.get(key) {
                merged.fold(r);
            }
            merged.entity_revisions.insert(key.clone(), local_rev);
        }
        // Unstamped entities (no revision on either side) keep the local
        // version when this state installed a full sync newer than this one:
        // that sync was authoritative for them, so an older seed must not
        // resurrect an unstamped deletion nor revert an unstamped change.
        // A revision-0 seed reaching a state with stamped history predates
        // revision activation, so the local legacy state (which has seen at
        // least everything up to activation) is the baseline for unstamped
        // entities, even with no full sync installed.
        let baseline = if sync.revision == 0 {
            self.sync_baseline.max(self.revision.min(1))
        } else {
            self.sync_baseline
        };
        if revision::unstamped_local_wins(baseline, sync.revision) {
            let unstamped = |k: &String| {
                !self.entity_revisions.contains_key(k) && !sync.entity_revisions.contains_key(k)
            };
            for (key, r) in &incoming {
                if unstamped(key) && !local.contains_key(key) {
                    if let Some(removal) = r.removal() {
                        merged.fold(&removal);
                        complete = false;
                    }
                }
            }
            for (key, r) in &local {
                if unstamped(key) {
                    merged.fold(r);
                }
            }
        }
        // The merge just made every unstamped entity at least as new as this
        // sync, so the watermark advances to it: a later, even older seed must
        // not rewind them either.
        merged.sync_baseline = self
            .sync_baseline
            .max(sync.sync_baseline)
            .max(sync.revision);
        merged.initialized |= self.initialized;
        merged.enforcement = self.enforcement.join(sync.enforcement);
        merged.revision = self.revision;
        *self = merged;
        complete
    }

    /// Folds one admitted record. Idempotent: every create/update is an
    /// upsert of the full entity and every delete a removal.
    fn fold(&mut self, record: &IdentityRecord) {
        match record {
            IdentityRecord::UserCreated(u) | IdentityRecord::UserUpdated(u) => {
                self.users.insert(u.username.clone(), u.clone());
            }
            IdentityRecord::UserDeleted(u) => {
                self.users.remove(&u.username);
            }
            IdentityRecord::GroupCreated(e) | IdentityRecord::GroupUpdated(e) => {
                self.groups.insert(e.id.clone(), e.clone());
            }
            IdentityRecord::GroupDeleted(e) => {
                self.groups.remove(&e.id);
            }
            IdentityRecord::RoleCreated(e) | IdentityRecord::RoleUpdated(e) => {
                self.roles.insert(e.id.clone(), e.clone());
            }
            IdentityRecord::RoleDeleted(e) => {
                self.roles.remove(&e.id);
            }
            IdentityRecord::TenantCreated(e) | IdentityRecord::TenantUpdated(e) => {
                self.tenants.insert(e.id.clone(), e.clone());
            }
            IdentityRecord::TenantDeleted(e) => {
                self.tenants.remove(&e.id);
            }
            IdentityRecord::MappingRuleCreated(m) | IdentityRecord::MappingRuleUpdated(m) => {
                self.mapping_rules
                    .insert(m.mapping_rule_id.clone(), m.clone());
            }
            IdentityRecord::MappingRuleDeleted(m) => {
                self.mapping_rules.remove(&m.mapping_rule_id);
            }
            IdentityRecord::AuthorizationCreated(a) | IdentityRecord::AuthorizationUpdated(a) => {
                self.authorizations.insert(a.key, a.clone());
            }
            IdentityRecord::AuthorizationDeleted(a) => {
                self.authorizations.remove(&a.key);
            }
            IdentityRecord::MemberAdded(m) => {
                self.memberships.insert(m.clone());
            }
            IdentityRecord::MemberRemoved(m) => {
                self.memberships.remove(m);
            }
            IdentityRecord::Initialized => self.initialized = true,
            // The policy never rolls back, so a sync joins it rather than
            // replacing it (#2827).
            IdentityRecord::Synced(state) => {
                let enforcement = self.enforcement.join(state.enforcement);
                let baseline = self.sync_baseline.max(state.revision);
                *self = (**state).clone();
                self.enforcement = enforcement;
                self.sync_baseline = self.sync_baseline.max(baseline);
            }
            IdentityRecord::EnforcementPolicySet(p) => {
                self.enforcement = self.enforcement.join(*p);
            }
        }
    }

    /// The records that bring another partition to this state: a whole-state
    /// [`IdentityRecord::Synced`] WITHOUT the enforcement policy, then the
    /// policy as its own [`IdentityRecord::EnforcementPolicySet`] when it is
    /// on (#2827). The policy rides a dedicated variant so a binary that
    /// predates it fails closed on the unknown variant rather than silently
    /// dropping an unknown field of the synced state.
    pub fn sync_records(&self) -> Vec<IdentityRecord> {
        let mut synced = self.clone();
        synced.enforcement = authz::AuthorizationPolicy::default();
        let mut out = vec![IdentityRecord::Synced(Box::new(synced))];
        if !self.enforcement.is_off() {
            out.push(IdentityRecord::EnforcementPolicySet(self.enforcement));
        }
        out
    }

    /// Whether `id` can be a member of `target` as an `entity` (Camunda's
    /// `isEntityPresent` in the add/remove-entity processors): the target
    /// must accept the type, and the entity must exist. Users must exist only
    /// with `local_users` (Camunda's `isCamundaUsersEnabled`); clients live in
    /// the identity provider and always do.
    pub fn member_present(
        &self,
        target: MembershipTarget,
        entity: EntityType,
        id: &str,
        local_users: bool,
    ) -> bool {
        if !target.accepts(entity) {
            return false;
        }
        match entity {
            EntityType::User => !local_users || self.users.contains_key(id),
            EntityType::Client => true,
            EntityType::Group => self.groups.contains_key(id),
            EntityType::Role => self.roles.contains_key(id),
            EntityType::MappingRule => self.mapping_rules.contains_key(id),
        }
    }

    /// Whether the target of a membership exists.
    pub fn target_exists(&self, target: MembershipTarget, id: &str) -> bool {
        match target {
            MembershipTarget::Group => self.groups.contains_key(id),
            MembershipTarget::Role => self.roles.contains_key(id),
            MembershipTarget::Tenant => self.tenants.contains_key(id),
        }
    }

    /// Validates `command` against this state and returns the records it
    /// produces, minting keys with `mint`. Pure in the state: a rejection
    /// leaves nothing behind. `local_users` is Camunda's
    /// `isCamundaUsersEnabled` (users must exist in the engine).
    pub fn decide(
        &self,
        command: &IdentityCommand,
        local_users: bool,
        mint: &mut dyn FnMut() -> Key,
    ) -> Result<Vec<IdentityRecord>, IdentityRejection> {
        validate::decide(self, command, local_users, mint)
    }

    /// The state `command` would leave behind, without committing anything
    /// (#3169): the records [`Self::decide`] produces folded into a copy of
    /// this state. Keys are minted downward from `Key::MAX`, the widest form
    /// they can take, so the projection's serialized size bounds the real
    /// one. Admission sizes the next whole-state [`IdentityRecord::Synced`]
    /// with it, because a sync is one event and cannot be split across
    /// frames.
    pub fn project(
        &self,
        command: &IdentityCommand,
        local_users: bool,
    ) -> Result<IdentityState, IdentityRejection> {
        let mut next_key = Key::MAX;
        let records = self.decide(command, local_users, &mut || {
            let key = next_key;
            next_key = next_key.saturating_sub(1);
            key
        })?;
        let mut projected = self.clone();
        for record in &records {
            let revision = projected.next_revision();
            projected.apply(record, revision);
        }
        Ok(projected)
    }
}

/// The commands creating Camunda's built-in default roles and their grants
/// (`PlatformDefaultEntities`), in a fixed order.
pub fn default_role_commands() -> Vec<IdentityCommand> {
    let mut out = Vec::new();
    for (role_id, name, grants) in permissions::default_roles() {
        out.push(IdentityCommand::CreateRole {
            role_id: role_id.to_string(),
            name: name.to_string(),
            description: String::new(),
        });
        for (resource_type, resource, perms) in grants {
            out.push(IdentityCommand::CreateAuthorization(AuthorizationSpec {
                owner_type: OwnerType::Role,
                owner_id: role_id.to_string(),
                resource_type,
                resource,
                permissions: perms.into_iter().collect(),
            }));
        }
    }
    out
}
