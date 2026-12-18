//! Identity initialization config (ADR 0071 slice F, #2701): builds the
//! engine's [`IdentityInitialization`] from `[security.initialization]` and
//! migrates today's management surfaces into it — the
//! `[[security.authorizations.grants]]`, the basic users file and the static
//! token file's groups and tenants.
//!
//! Pure over its inputs (the parsed files are passed in), so every mapping is
//! unit-tested here; the server only reads the files and submits the result
//! as `Command::Identity` on partition 0 (see `ServerImpl::spawn_identity_bootstrap`).
//!
//! The legacy-action table ([`translate`]) is the published mapping of the
//! 13 gateway actions to Camunda permissions (`docs/security/authorizations.md`).
//! An action with no Camunda equivalent is not migrated and stays a gateway
//! check; an id-restricted grant (inert today) is not migrated either (it
//! stays a gateway check), never becoming an effective authorization. Both are named in [`Migration::warnings`].

use std::collections::{BTreeMap, BTreeSet};

use nano_server_net::security::authz::{Action, ResourceType};
use nano_server_net::security::basic::{UsersFile, is_complete_argon2id};
use nano_server_net::security::config::{
    InitializationSection, OwnerType as LegacyOwner, SecurityConfig,
};
use nano_server_net::security::engine_identity_id;
use nano_server_net::security::static_tokens::NamedToken;
use nanobpmn_engine_core::identity::{
    ADMIN_ROLE_ID, AuthorizationResourceType as R, AuthorizationSpec, DEFAULT_TENANT_ID,
    EntityType, IdentityInitialization, InitialMappingRule, InitialUser, Membership,
    MembershipTarget, OwnerType, PermissionType as P, ResourceMatcher,
};

/// The built initialization plus what the operator must be told.
#[derive(Debug)]
pub struct Migration {
    pub init: IdentityInitialization,
    /// Grants not migrated (no Camunda equivalent: they stay gateway checks)
    /// or id-restricted (inert today; also not migrated). Logged at startup.
    pub warnings: Vec<String>,
}

/// One Camunda authorization target of a legacy grant: a resource type and
/// the permissions on it.
pub type Target = (R, &'static [P]);

/// The Camunda authorization(s) a legacy `(resource type, action)` grant maps
/// to, or `None` when Camunda has no equivalent (the grant stays a gateway
/// check). The one published table (ADR 0071 §3).
///
/// A legacy pair can cover several Camunda targets (the gateway routes
/// `mapping-rules` under `ROLE`, and `decision-instances`,
/// `decision-requirements` and `expression` under `DECISION`), so every
/// target the legacy grant authorizes today is returned: migrating only one
/// would lose access at engine-enforcement cutover.
pub fn translate(rt: ResourceType, action: Action) -> Option<&'static [Target]> {
    use Action as A;
    use ResourceType as T;
    Some(match (rt, action) {
        // Not `(T::ProcessDefinition, A::Read)`: the gateway also routes form
        // reads and definition statistics/variable-name queries under that
        // pair, which Camunda gates on `RESOURCE/READ` or
        // `READ_PROCESS_INSTANCE`. Migrating only `READ_PROCESS_DEFINITION`
        // would lose access; adding those unrestricted would widen it. Until
        // operation restrictions exist it stays a gateway check (fail closed).
        // Only the exact pairs the gateway checks (`security_mapping.rs`
        // `rest_action` / `falcon`) are migrated: its authorizer matches
        // `(type, action)` exactly, so an alias such as
        // `PROCESS_DEFINITION/CREATE_PROCESS_INSTANCE` or
        // `PROCESS_INSTANCE/CREATE` authorizes nothing today and must not
        // become an effective permission at enforcement cutover. Likewise
        // `PROCESS_DEFINITION/DELETE`, `DECISION/DELETE` (no such route:
        // deletion is `RESOURCE/DELETE`), `MESSAGE/CREATE` (publication
        // and correlation check `CORRELATE`), `DEPLOYMENT/READ`/`DELETE`
        // and `RESOURCE/CREATE` (deploying checks `DEPLOYMENT/CREATE`,
        // reads and deletion check `RESOURCE/READ`/`DELETE`) are inert.
        (T::ProcessInstance, A::CreateProcessInstance) => {
            &[(R::ProcessDefinition, &[P::CreateProcessInstance])]
        }
        // Not `(T::ProcessInstance, A::UpdateProcessInstance)` nor
        // `(T::ProcessInstance, A::Read)`: Camunda's
        // `PROCESS_DEFINITION/UPDATE_PROCESS_INSTANCE` also permits job
        // operations and incident resolution, and `READ_PROCESS_INSTANCE`
        // permits job, incident and variable reads, which today need
        // separate `JOB`/`INCIDENT`/`VARIABLE` grants (`security_mapping.rs`).
        // Without operation restrictions (ADR 0071 §1) either would widen,
        // so both stay gateway checks (fail closed).
        (T::ProcessInstance, A::DeleteProcessInstance) => {
            &[(R::ProcessDefinition, &[P::DeleteProcessInstance])]
        }
        (T::ProcessInstance, A::CancelProcessInstance) => {
            &[(R::ProcessDefinition, &[P::CancelProcessInstance])]
        }
        (T::UserTask, A::Read) => &[(R::UserTask, &[P::Read])],
        // Not `(T::UserTask, A::Update)`: Camunda's USER_TASK/UPDATE also
        // allows assignment, unassignment and completion, which today need
        // `WORK` (`security_mapping.rs`). Without an engine-enforced
        // operation restriction (ADR 0071 §1) the grant would widen, so it is
        // not migrated and stays a gateway check (fail closed).
        (T::Decision, A::Read) => &[
            (
                R::DecisionDefinition,
                &[P::ReadDecisionDefinition, P::ReadDecisionInstance],
            ),
            (R::DecisionRequirementsDefinition, &[P::Read]),
        ],
        (T::Decision, A::Evaluate) => &[
            (R::DecisionDefinition, &[P::CreateDecisionInstance]),
            (R::Expression, &[P::Evaluate]),
        ],
        (T::Message, A::Correlate) => &[(R::Message, &[P::Create])],
        (T::Message, A::Read) => &[(R::Message, &[P::Read])],
        (T::Deployment, A::Create) => &[(R::Resource, &[P::Create])],
        (T::Resource, A::Read) => &[(R::Resource, &[P::Read])],
        // Legacy RESOURCE/DELETE deletes every deployed resource kind;
        // Camunda splits it per kind (`spec/deployments.yaml`).
        (T::Resource, A::Delete) => &[(
            R::Resource,
            &[
                P::DeleteResource,
                P::DeleteProcess,
                P::DeleteDrd,
                P::DeleteForm,
            ],
        )],
        (T::Document, A::Create) => &[(R::Document, &[P::Create])],
        (T::Document, A::Read) => &[(R::Document, &[P::Read])],
        (T::Document, A::Delete) => &[(R::Document, &[P::Delete])],
        (T::AuditLog, A::Read) => &[(R::AuditLog, &[P::Read])],
        // Legacy SYSTEM/READ gates every read the gateway routes under
        // `SYSTEM` (`security_mapping.rs`): node status, topology, license,
        // health, metrics, Falcon, plus reads Camunda gates elsewhere —
        // usage metrics (`SYSTEM/READ_USAGE_METRIC`), backups
        // (`BACKUP/READ`) and global task listeners
        // (`GLOBAL_LISTENER/READ_TASK_LISTENER`). Exactly that union, so no
        // read is lost and no mutation is granted. The legacy SYSTEM
        // mutations (`ADMIN`, `CLUSTER_PEER`) are not migrated (gateway
        // checks). Pinned by `system_read_covers_every_system_get`.
        (T::System, A::Read) => &[
            (R::System, &[P::Read, P::ReadUsageMetric]),
            (R::Backup, &[P::Read]),
            (R::GlobalListener, &[P::ReadTaskListener]),
        ],
        (T::Tenant, a) => crud(a, R::Tenant)?,
        (T::User, a) => crud(a, R::User)?,
        (T::Group, a) => crud(a, R::Group)?,
        // The gateway routes `mapping-rules` under `ROLE`.
        (T::Role, a) => match a {
            A::Create => &[(R::Role, &[P::Create]), (R::MappingRule, &[P::Create])],
            A::Read => &[(R::Role, &[P::Read]), (R::MappingRule, &[P::Read])],
            A::Update => &[(R::Role, &[P::Update]), (R::MappingRule, &[P::Update])],
            A::Delete => &[(R::Role, &[P::Delete]), (R::MappingRule, &[P::Delete])],
            _ => return None,
        },
        (T::Authorization, a) => crud(a, R::Authorization)?,
        (T::ClusterVariable, a) => crud(a, R::ClusterVariable)?,
        _ => return None,
    })
}

/// A single-target CRUD translation onto `r`.
fn crud(a: Action, r: R) -> Option<&'static [Target]> {
    macro_rules! one {
        ($($r:ident),*) => {
            match (a, r) {
                $(
                    (Action::Create, R::$r) => &[(R::$r, &[P::Create])],
                    (Action::Read, R::$r) => &[(R::$r, &[P::Read])],
                    (Action::Update, R::$r) => &[(R::$r, &[P::Update])],
                    (Action::Delete, R::$r) => &[(R::$r, &[P::Delete])],
                )*
                _ => return None,
            }
        };
    }
    Some(one!(Tenant, User, Group, Authorization, ClusterVariable))
}

/// The engine owner types a provider-qualified principal id maps to: a
/// basic user is a `USER`, a static token a `CLIENT`, and an OIDC principal
/// both (today a grant on `oidc:<issuer>:<id>` authorizes a user token and a
/// client token alike, so neither kind may lose access).
///
/// `None` (fail closed) for anything that is not `basic:`, `static:` or
/// `oidc:` followed by a non-empty id: an unknown provider prefix must never
/// silently become a `USER`.
///
/// The shape check is the gateway's own [`validate_principal_owner`] (one
/// canonical definition), so an `oidc:` id needs a non-empty issuer *and*
/// subject: `oidc:corp` or `oidc::alice` can never match an authenticated
/// caller and must not become a (sole) admin binding.
///
/// [`validate_principal_owner`]: nano_server_net::security::config::validate_principal_owner
fn principal_kinds(id: &str) -> Option<&'static [EntityType]> {
    if nano_server_net::security::config::validate_principal_owner(id).is_err() {
        return None;
    }
    let qualified = |prefix: &str| {
        id.strip_prefix(prefix)
            .is_some_and(|r| !r.trim().is_empty())
    };
    // `cert:` (the client-certificate identity source, #2630) is a non-human
    // caller, like a static token: a CLIENT.
    let cert_prefix = format!("{}:", nano_server_net::security::client_cert::NAMESPACE);
    if qualified("static:") || qualified(&cert_prefix) {
        Some(&[EntityType::Client])
    } else if qualified("oidc:") {
        Some(&[EntityType::User, EntityType::Client])
    } else if qualified("basic:") {
        Some(&[EntityType::User])
    } else {
        None
    }
}

/// The engine owner types a legacy *grant* owner maps to: a
/// [`principal_kinds`] id, or one of the gateway's built-in principals
/// `loopback` / `anonymous`, which are non-human callers and so migrate to a
/// `CLIENT` authorization with the same id (ADR 0071). `metrics` is internal
/// (a scrape endpoint, no engine resource) and is never migrated: `None`.
fn grant_owner_kinds(id: &str) -> Option<&'static [EntityType]> {
    use nano_server_net::security::PrincipalKind;
    if id == PrincipalKind::Loopback.as_str() || id == PrincipalKind::Anonymous.as_str() {
        Some(&[EntityType::Client])
    } else {
        principal_kinds(id)
    }
}

/// A non-empty, non-blank id after a `group:` / `mapping-rule:` prefix.
fn prefixed_id<'a>(member: &'a str, prefix: &str) -> Option<Result<&'a str, ()>> {
    member
        .strip_prefix(prefix)
        .map(|r| if r.trim().is_empty() { Err(()) } else { Ok(r) })
}

fn owner_of(kind: EntityType) -> OwnerType {
    match kind {
        EntityType::Client => OwnerType::Client,
        EntityType::Group => OwnerType::Group,
        EntityType::Role => OwnerType::Role,
        EntityType::MappingRule => OwnerType::MappingRule,
        EntityType::User => OwnerType::User,
    }
}

/// Why initialization cannot run (it then fails closed: nothing is
/// committed and the gateway check of today stays in force).
#[derive(Debug, PartialEq, Eq)]
pub enum InitError {
    /// `[security.initialization] admins` is absent or empty.
    MissingAdmins,
    /// An initial user names no password, or both forms.
    Password(String),
    /// An initial user's password hash is not a complete, verifiable
    /// argon2id PHC string (empty, plaintext, truncated, another algorithm).
    Hash(String),
    /// A role membership's member is not a principal, `group:` or
    /// `mapping-rule:` id.
    Member(String),
}

impl std::fmt::Display for InitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InitError::MissingAdmins => write!(
                f,
                "identity initialization refused: `[security.initialization] admins` is empty; \
                 name at least one provider-qualified principal for the built-in `admin` role"
            ),
            InitError::Password(user) => write!(
                f,
                "identity initialization refused: initial user `{user}` needs exactly one of \
                 `password` or `password-hash`"
            ),
            InitError::Hash(user) => write!(
                f,
                "identity initialization refused: the password hash of initial user `{user}` is \
                 not a complete argon2id PHC string (`nanobpm security hash --kind password`)"
            ),
            InitError::Member(m) => write!(
                f,
                "identity initialization refused: role member `{m}` must be a provider-qualified \
                 principal, `group:<id>` or `mapping-rule:<id>`"
            ),
        }
    }
}

/// Whether a failed partition-0 `Initialize` submission is worth retrying.
/// Only transient failures are (5xx, which covers not-leader / unavailable,
/// plus 408 and 429); any other 4xx is a deterministic engine rejection of
/// the configuration that no retry can fix, so the bootstrap must fail closed
/// and report it instead of looping silently.
pub fn bootstrap_retryable(status: u16) -> bool {
    status >= 500 || status == 408 || status == 429
}

/// What the identity bootstrap does after one `Initialize` submission
/// (#2804). The pure decision behind `spawn_identity_bootstrap`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BootstrapStep {
    /// The submission committed and was distributed: done.
    Done,
    /// The submission was a no-op (initialization already committed, maybe
    /// by an earlier attempt whose distribution was skipped after a
    /// submission timeout): repair the committed state onto every other
    /// partition, then done; a failed repair retries the whole step.
    RepairThenDone,
    /// A transient failure: submit again.
    Retry,
    /// A deterministic engine rejection: stop and report (fail closed).
    FailClosed,
}

/// Classifies one submission outcome: `Ok(records)` committed `records`
/// events, `Err(status)` was refused with `status`.
pub fn bootstrap_step(outcome: Result<usize, u16>) -> BootstrapStep {
    match outcome {
        Ok(0) => BootstrapStep::RepairThenDone,
        Ok(_) => BootstrapStep::Done,
        Err(status) if bootstrap_retryable(status) => BootstrapStep::Retry,
        Err(_) => BootstrapStep::FailClosed,
    }
}

/// Whether an identity submission's outcome is unknown (#2804): refused
/// with `ambiguous_status` and no engine rejection class, so it may still
/// commit on partition 0 while its distribution was skipped. Such an
/// outcome must schedule the other partitions' repair.
pub fn submission_uncertain(
    status: u16,
    kind: Option<nanobpmn_engine_core::ProblemKind>,
    ambiguous_status: u16,
) -> bool {
    status == ambiguous_status && kind.is_none()
}

/// Builds the initialization. `hash` turns a plaintext initial password
/// into an argon2id PHC string (the gateway hashes; the engine never sees a
/// plaintext password).
pub fn build(
    security: &SecurityConfig,
    users_file: Option<&UsersFile>,
    tokens: &[NamedToken],
    hash: impl Fn(&str) -> Result<String, String>,
) -> Result<Migration, InitError> {
    let users = initial_users(&security.initialization, users_file, hash)?;
    build_with_users(security, users_file, tokens, users)
}

/// Every initial user (configured ones, then the basic users file's), each
/// with a password hash checked by the basic provider's own rule
/// ([`is_complete_argon2id`]): whichever path produced it (a supplied
/// `password-hash`, the hasher's output, the users file), an unverifiable
/// hash would commit unusable credentials (or a plaintext secret) to every
/// partition and mark initialization done for good, so it fails closed.
fn initial_users(
    section: &InitializationSection,
    users_file: Option<&UsersFile>,
    hash: impl Fn(&str) -> Result<String, String>,
) -> Result<Vec<InitialUser>, InitError> {
    let mut users = Vec::new();
    for u in &section.users {
        let password_hash = match (&u.password, &u.password_hash) {
            (Some(p), None) => hash(p).map_err(|_| InitError::Password(u.username.clone()))?,
            (None, Some(h)) => h.clone(),
            _ => return Err(InitError::Password(u.username.clone())),
        };
        users.push(InitialUser {
            username: u.username.clone(),
            name: u.name.clone(),
            email: u.email.clone(),
            password_hash,
        });
    }
    // The basic users file: keyed by the bare username, the engine id of the
    // `basic:<name>` principal the gateway authenticates, and the stored hash.
    for u in users_file.map(|f| f.user.as_slice()).unwrap_or_default() {
        users.push(InitialUser {
            username: u.username.clone(),
            name: u.username.clone(),
            email: String::new(),
            password_hash: u.hash.clone(),
        });
    }
    for u in &users {
        if !is_complete_argon2id(&u.password_hash) {
            return Err(InitError::Hash(u.username.clone()));
        }
    }
    Ok(users)
}

fn build_with_users(
    security: &SecurityConfig,
    users_file: Option<&UsersFile>,
    tokens: &[NamedToken],
    users: Vec<InitialUser>,
) -> Result<Migration, InitError> {
    let section: &InitializationSection = &security.initialization;
    if section.admins.iter().all(|a| a.trim().is_empty()) {
        return Err(InitError::MissingAdmins);
    }
    let mut warnings = Vec::new();
    let mut groups = BTreeSet::new();
    let mut tenants = BTreeSet::new();
    let mut memberships = BTreeSet::new();
    // Only user principals carry the `basic:` provider prefix; group,
    // mapping-rule and client ids are kept verbatim (`group:basic:ops` is the
    // group `basic:ops`).
    let mut member = |target, target_id: &str, entity_type: EntityType, entity_id: &str| {
        let entity_id = if matches!(entity_type, EntityType::User) {
            engine_identity_id(entity_id)
        } else {
            entity_id
        };
        memberships.insert(Membership {
            target,
            target_id: target_id.to_string(),
            entity_type,
            entity_id: entity_id.to_string(),
        });
    };

    // The basic users file's groups and tenants (its users are in `users`).
    for u in users_file.map(|f| f.user.as_slice()).unwrap_or_default() {
        let id = &u.username;
        for g in &u.groups {
            groups.insert(g.clone());
            member(MembershipTarget::Group, g, EntityType::User, id);
        }
        for t in &u.tenants {
            tenants.insert(t.clone());
            member(MembershipTarget::Tenant, t, EntityType::User, id);
        }
    }
    // Static tokens: their file groups and tenants as CLIENT memberships, so
    // a token that gets access through a group keeps it.
    for t in tokens {
        let id = format!("static:{}", t.name);
        for g in &t.groups {
            groups.insert(g.clone());
            member(MembershipTarget::Group, g, EntityType::Client, &id);
        }
        for tn in &t.tenants {
            tenants.insert(tn.clone());
            member(MembershipTarget::Tenant, tn, EntityType::Client, &id);
        }
    }
    // Identity administrators, never by elevating a migrated grant.
    for a in section.admins.iter().filter(|a| !a.trim().is_empty()) {
        let kinds = principal_kinds(a).ok_or_else(|| InitError::Member(a.clone()))?;
        for kind in kinds {
            member(MembershipTarget::Role, ADMIN_ROLE_ID, *kind, a);
        }
    }
    for m in &section.role_memberships {
        let bad = || InitError::Member(m.member.clone());
        if let Some(g) = prefixed_id(&m.member, "group:") {
            let g = g.map_err(|()| bad())?;
            groups.insert(g.to_string());
            member(MembershipTarget::Role, &m.role_id, EntityType::Group, g);
        } else if let Some(r) = prefixed_id(&m.member, "mapping-rule:") {
            let r = r.map_err(|()| bad())?;
            member(
                MembershipTarget::Role,
                &m.role_id,
                EntityType::MappingRule,
                r,
            );
        } else {
            for kind in principal_kinds(&m.member).ok_or_else(bad)? {
                member(MembershipTarget::Role, &m.role_id, *kind, &m.member);
            }
        }
    }

    // Grants: merged per (owner, resource type), so two grants on the same
    // owner never collide as Camunda's overlapping-permission rejection.
    type GrantKey = (String, &'static str, String);
    let mut grants: BTreeMap<GrantKey, (OwnerType, R, BTreeSet<P>)> = BTreeMap::new();
    for (i, g) in security.authorizations.grants.iter().enumerate() {
        let any = g.resource_ids.is_empty() || g.resource_ids.iter().any(|r| r == "*");
        if !any {
            warnings.push(format!(
                "grant #{i} (owner `{}`) is id-restricted ({:?}); it is inert today and is \
                 not migrated (it stays a gateway check)",
                g.owner_id, g.resource_ids
            ));
            continue;
        }
        let owners: Vec<OwnerType> = match g.owner_type {
            LegacyOwner::Principal => {
                let Some(kinds) = grant_owner_kinds(&g.owner_id) else {
                    warnings.push(format!(
                        "grant #{i} (owner `{}`): the principal is not provider-qualified \
                         (basic:/static:/oidc:<id>, `loopback` or `anonymous`); not migrated \
                         (it stays a gateway check)",
                        g.owner_id
                    ));
                    continue;
                };
                kinds.iter().map(|k| owner_of(*k)).collect()
            }
            LegacyOwner::Group => {
                groups.insert(g.owner_id.clone());
                vec![OwnerType::Group]
            }
            LegacyOwner::Tenant => {
                tenants.insert(g.owner_id.clone());
                vec![OwnerType::Tenant]
            }
        };
        for action in &g.permissions {
            let Some(targets) = translate(g.resource_type, *action) else {
                warnings.push(format!(
                    "grant #{i} (owner `{}`): {:?} on {:?} is not migrated (no Camunda \
                     equivalent, or inert: no gateway route checks it); it stays a \
                     gateway check",
                    g.owner_id, action, g.resource_type
                ));
                continue;
            };
            for (rt, perms) in targets {
                for owner in &owners {
                    let owner_id = match g.owner_type {
                        LegacyOwner::Principal => engine_identity_id(&g.owner_id).to_string(),
                        LegacyOwner::Group | LegacyOwner::Tenant => g.owner_id.clone(),
                    };
                    grants
                        .entry((owner_id, owner.as_str(), rt.as_str().to_string()))
                        .or_insert_with(|| (*owner, *rt, BTreeSet::new()))
                        .2
                        .extend(perms.iter().copied());
                }
            }
        }
    }
    let authorizations = grants
        .into_iter()
        .map(
            |((owner_id, ..), (owner_type, resource_type, permissions))| AuthorizationSpec {
                owner_type,
                owner_id,
                resource_type,
                resource: ResourceMatcher::Any,
                permissions,
            },
        )
        .collect();

    tenants.remove(DEFAULT_TENANT_ID);
    let mut init = IdentityInitialization {
        users,
        groups: groups.into_iter().collect(),
        tenants: tenants.into_iter().collect(),
        mapping_rules: section
            .mapping_rules
            .iter()
            .map(|r| InitialMappingRule {
                mapping_rule_id: r.mapping_rule_id.clone(),
                name: if r.name.is_empty() {
                    r.mapping_rule_id.clone()
                } else {
                    r.name.clone()
                },
                claim_name: r.claim_name.clone(),
                claim_value: r.claim_value.clone(),
            })
            .collect(),
        memberships: memberships.into_iter().collect(),
        authorizations,
    };
    // The default tenant exists already; a duplicate would be rejected.
    init.tenants.retain(|t| t != DEFAULT_TENANT_ID);
    Ok(Migration { init, warnings })
}

/// [`build`] over the loaded config file: reads the basic users file and
/// the static token file it names (the same bytes the gateway serves) and
/// hashes plaintext initial passwords with argon2id.
pub fn from_loaded(loaded: &crate::config_file::Loaded) -> Result<Migration, String> {
    let security = &loaded.file.security;
    let users = match &security.basic.file {
        Some(path) => {
            let bytes = std::fs::read(path)
                .map_err(|e| format!("identity initialization: reading the users file: {e}"))?;
            Some(UsersFile::parse(&bytes)?)
        }
        None => None,
    };
    let tokens = match &security.static_tokens.file {
        Some(path) => {
            let bytes = std::fs::read(path)
                .map_err(|e| format!("identity initialization: reading the tokens file: {e}"))?;
            nano_server_net::security::static_tokens::parse_tokens_file(&bytes)?
        }
        None => Default::default(),
    };
    build(security, users.as_ref(), tokens.entries(), |p| {
        nano_server_net::security::basic::hash_secret(p).map_err(|e| e.to_string())
    })
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use nano_server_net::security::config::FileConfig;

    use super::*;

    fn parse(toml: &str) -> SecurityConfig {
        toml::from_str::<FileConfig>(toml).unwrap().security
    }

    /// A complete argon2id PHC string (not the hash of anything in particular).
    const VALID_HASH: &str = "$argon2id$v=19$m=19456,t=2,p=1$c2FsdHNhbHRzYWx0$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNoaGFzaGhhc2g";

    fn fake_hash(_: &str) -> Result<String, String> {
        Ok(VALID_HASH.to_string())
    }

    const BAD_HASHES: [&str; 6] = [
        "",
        "hunter2",
        "$argon2id",
        "$argon2i$v=19$m=19456,t=2,p=1$c2FsdHNhbHRzYWx0$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNoaGFzaGhhc2g",
        "$argon2id$v=19$m=19456,t=2,p=1$c2FsdHNhbHRzYWx0",
        "$2b$12$abcdefghijklmnopqrstuuJ1yJ0Z6R1a9cQm6m6m6m6m6m6m6m6m6",
    ];

    /// Every path that yields an initial user's hash is checked by the
    /// basic provider's rule: a supplied `password-hash`, the hasher's output
    /// and a users-file record.
    #[test]
    fn unverifiable_password_hashes_fail_closed() {
        let base = "[security.initialization]\nenabled = true\nadmins = [\"basic:a\"]\n";
        for bad in BAD_HASHES {
            let supplied = format!(
                "{base}[[security.initialization.users]]\nusername = \"demo\"\npassword-hash = '{bad}'\n"
            );
            assert_eq!(
                build(&parse(&supplied), None, &[], fake_hash).unwrap_err(),
                InitError::Hash("demo".into()),
                "supplied {bad:?}"
            );
            let hashed = format!(
                "{base}[[security.initialization.users]]\nusername = \"demo\"\npassword = \"pw\"\n"
            );
            assert_eq!(
                build(&parse(&hashed), None, &[], |_| Ok(bad.to_string())).unwrap_err(),
                InitError::Hash("demo".into()),
                "hasher output {bad:?}"
            );
            let file = UsersFile {
                user: vec![nano_server_net::security::basic::UserRecord {
                    username: "alice".into(),
                    hash: bad.into(),
                    groups: vec![],
                    tenants: vec![],
                }],
            };
            assert_eq!(
                build(&parse(base), Some(&file), &[], fake_hash).unwrap_err(),
                InitError::Hash("alice".into()),
                "users file {bad:?}"
            );
        }
    }

    /// The built-in `loopback` / `anonymous` grants migrate as CLIENT
    /// authorizations with the same id; `metrics` stays internal.
    #[test]
    fn builtin_principal_grants_migrate_as_clients() {
        let mut toml =
            String::from("[security.initialization]\nenabled = true\nadmins = [\"basic:a\"]\n");
        for owner in ["loopback", "anonymous", "metrics"] {
            toml.push_str(&format!(
                "[[security.authorizations.grants]]\nowner-type = \"principal\"\n\
                 owner-id = \"{owner}\"\nresource-type = \"PROCESS_INSTANCE\"\n\
                 permissions = [\"CANCEL_PROCESS_INSTANCE\"]\n"
            ));
        }
        let m = build(&parse(&toml), None, &[], fake_hash).unwrap();
        let owners: Vec<_> = m
            .init
            .authorizations
            .iter()
            .map(|a| (a.owner_type, a.owner_id.as_str(), a.resource_type))
            .collect();
        assert_eq!(
            owners,
            vec![
                (OwnerType::Client, "anonymous", R::ProcessDefinition),
                (OwnerType::Client, "loopback", R::ProcessDefinition),
            ]
        );
        assert!(
            m.warnings.iter().any(|w| w.contains("`metrics`")),
            "{:?}",
            m.warnings
        );
    }

    #[test]
    fn bootstrap_retries_only_transient_failures() {
        for s in [500, 502, 503, 504, 408, 429] {
            assert!(bootstrap_retryable(s), "{s} is transient");
        }
        for s in [400, 401, 403, 404, 409, 422] {
            assert!(!bootstrap_retryable(s), "{s} is a permanent rejection");
        }
    }

    #[test]
    fn a_no_op_initialize_repairs_before_exiting() {
        // #2804: a retry after a timed-out-but-committed Initialize returns
        // no events; the bootstrap must repair, not just exit.
        assert_eq!(bootstrap_step(Ok(0)), BootstrapStep::RepairThenDone);
        assert_eq!(bootstrap_step(Ok(3)), BootstrapStep::Done);
        assert_eq!(bootstrap_step(Err(503)), BootstrapStep::Retry);
        assert_eq!(bootstrap_step(Err(500)), BootstrapStep::Retry);
        assert_eq!(bootstrap_step(Err(409)), BootstrapStep::FailClosed);
    }

    #[test]
    fn only_an_unclassified_ambiguous_refusal_is_uncertain() {
        use nanobpmn_engine_core::ProblemKind;
        assert!(submission_uncertain(500, None, 500));
        assert!(!submission_uncertain(503, None, 500));
        assert!(!submission_uncertain(
            500,
            Some(ProblemKind::InvalidArgument),
            500
        ));
    }

    #[test]
    fn id_restricted_grants_are_not_migrated() {
        let cfg = parse(
            r#"
[security.initialization]
enabled = true
admins = ["basic:a"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "basic:alice"
resource-type = "PROCESS_DEFINITION"
resource-ids = ["order"]
permissions = ["READ"]
"#,
        );
        let m = build(&cfg, None, &[], fake_hash).unwrap();
        assert!(m.init.authorizations.is_empty());
        assert!(m.warnings.iter().any(|w| w.contains("not migrated")));
    }

    /// Legacy PROCESS_DEFINITION/READ also gates form reads and definition
    /// statistics, which Camunda gates elsewhere: never migrated (no
    /// narrowing or widening). Legacy RESOURCE/DELETE covers every resource
    /// kind, so every per-kind Camunda delete permission is seeded.
    #[test]
    fn process_definition_read_and_resource_delete_preserve_scope() {
        assert_eq!(
            translate(ResourceType::ProcessDefinition, Action::Read),
            None
        );
        assert_eq!(
            translate(ResourceType::Resource, Action::Delete),
            Some(
                &[(
                    R::Resource,
                    &[
                        P::DeleteResource,
                        P::DeleteProcess,
                        P::DeleteDrd,
                        P::DeleteForm,
                    ][..]
                )][..]
            )
        );
    }

    /// The Camunda permission Camunda requires for a read the gateway routes
    /// under legacy `SYSTEM/READ` (see `~/work/camunda`
    /// `service/.../authorization/Authorizations.java`).
    fn camunda_system_read(path: &str) -> (R, P) {
        if path.split('/').any(|s| s == "backups") {
            (R::Backup, P::Read)
        } else if path.starts_with("/v2/system/usage-metrics") {
            (R::System, P::ReadUsageMetric)
        } else if path.starts_with("/v2/global-task-listeners") {
            (R::GlobalListener, P::ReadTaskListener)
        } else {
            (R::System, P::Read)
        }
    }

    /// Every spec read (GET, and POST query routes) the gateway gates on
    /// legacy SYSTEM/READ, plus the non-`/v2` health/metrics/Falcon reads,
    /// is allowed by the migrated SYSTEM/READ grant; nothing else is granted
    /// and the SYSTEM mutations stay unmigrated (still denied).
    #[test]
    fn system_read_covers_every_system_get() {
        use http::Method;
        use nano_server_net::security::authz::Resource;

        use crate::security_mapping::rest;
        let sys = Resource::of(ResourceType::System);
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../spec");
        let mut paths: Vec<(Method, String)> = vec![
            (Method::GET, "/health".into()),
            (Method::GET, "/metrics".into()),
            (Method::GET, "/falcon".into()),
        ];
        for entry in std::fs::read_dir(dir).expect("spec dir") {
            let text = std::fs::read_to_string(entry.expect("entry").path()).unwrap_or_default();
            let mut cur: Option<String> = None;
            for line in text.lines() {
                if let Some(p) = line.strip_prefix("  /").and_then(|p| p.strip_suffix(':')) {
                    let p: Vec<&str> = p
                        .split('/')
                        .map(|s| if s.starts_with('{') { "x1" } else { s })
                        .collect();
                    cur = Some(format!("/v2/{}", p.join("/")));
                } else if let (Some(c), Some(m)) = (&cur, line.strip_prefix("    ")) {
                    let m = match m {
                        "get:" => Method::GET,
                        "post:" => Method::POST,
                        _ => continue,
                    };
                    paths.push((m, c.clone()));
                }
            }
        }
        let granted = translate(ResourceType::System, Action::Read).expect("migrated");
        let allows = |(r, p): (R, P)| granted.iter().any(|(gr, ps)| *gr == r && ps.contains(&p));
        let mut needed = BTreeSet::new();
        let mut seen = 0;
        for (m, path) in &paths {
            if rest(m, path) != Some((Action::Read, sys.clone())) {
                continue;
            }
            seen += 1;
            let need = camunda_system_read(path);
            assert!(allows(need), "{m} {path} needs {need:?}");
            needed.insert(format!("{need:?}"));
        }
        assert!(seen > 10, "too few SYSTEM reads found: {seen}");
        // Exactly the union: nothing beyond what those reads need.
        let all: BTreeSet<String> = granted
            .iter()
            .flat_map(|(r, ps)| ps.iter().map(move |p| format!("{:?}", (*r, *p))))
            .collect();
        assert_eq!(all, needed);
        // A SYSTEM mutation is still gated on ADMIN, which is not migrated.
        assert_eq!(
            rest(&Method::PUT, "/v2/clock"),
            Some((Action::Admin, sys.clone()))
        );
        assert_eq!(translate(ResourceType::System, Action::Admin), None);
        assert_eq!(translate(ResourceType::System, Action::ClusterPeer), None);
    }

    /// Camunda USER_TASK/UPDATE would also allow assignment/completion,
    /// which legacy rules gate on WORK: never migrate it unrestricted.
    #[test]
    fn user_task_update_is_not_widened() {
        assert_eq!(translate(ResourceType::UserTask, Action::Update), None);
        assert!(translate(ResourceType::UserTask, Action::Work).is_none());
        assert_eq!(
            translate(ResourceType::UserTask, Action::Read),
            Some(&[(R::UserTask, &[P::Read][..])][..])
        );
    }

    /// The gateway authorizer matches `(type, action)` exactly, so a legacy
    /// pair no route or frame checks is inert today. Migrating it would
    /// grant at cutover what the gateway denies: every such alias stays
    /// unmigrated (and so is warned about), across create, update, delete,
    /// cancel and the definition/decision deletion and message aliases.
    #[test]
    fn inert_legacy_aliases_are_not_widened() {
        use Action as A;
        use ResourceType as T;
        for (rt, a) in [
            (T::ProcessDefinition, A::CreateProcessInstance),
            (T::ProcessDefinition, A::UpdateProcessInstance),
            (T::ProcessDefinition, A::DeleteProcessInstance),
            (T::ProcessDefinition, A::CancelProcessInstance),
            (T::ProcessInstance, A::Create),
            (T::ProcessInstance, A::Update),
            (T::ProcessInstance, A::Delete),
            // Wider in Camunda (job/incident/variable access): gateway-only.
            (T::ProcessInstance, A::UpdateProcessInstance),
            (T::ProcessInstance, A::Read),
            (T::ProcessDefinition, A::Delete),
            (T::Decision, A::Delete),
            (T::Message, A::Create),
            (T::Deployment, A::Read),
            (T::Deployment, A::Delete),
            (T::Resource, A::Create),
        ] {
            assert_eq!(translate(rt, a), None, "{rt:?}/{a:?} is inert today");
        }
        // The pairs the gateway does check still migrate.
        for (rt, a, p) in [
            (
                T::ProcessInstance,
                A::CreateProcessInstance,
                P::CreateProcessInstance,
            ),
            (
                T::ProcessInstance,
                A::DeleteProcessInstance,
                P::DeleteProcessInstance,
            ),
            (
                T::ProcessInstance,
                A::CancelProcessInstance,
                P::CancelProcessInstance,
            ),
        ] {
            assert_eq!(
                translate(rt, a),
                Some(&[(R::ProcessDefinition, &[p][..])][..])
            );
        }
        assert_eq!(
            translate(T::Message, A::Correlate),
            Some(&[(R::Message, &[P::Create][..])][..])
        );
        assert_eq!(
            translate(T::Deployment, A::Create),
            Some(&[(R::Resource, &[P::Create][..])][..])
        );
        let cfg = parse(
            r#"
[security.initialization]
enabled = true
admins = ["basic:a"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "basic:alice"
resource-type = "PROCESS_DEFINITION"
permissions = ["CREATE_PROCESS_INSTANCE"]
"#,
        );
        let m = build(&cfg, None, &[], fake_hash).unwrap();
        assert!(m.init.authorizations.is_empty());
        assert!(
            m.warnings.iter().any(|w| w.contains("not migrated")),
            "{:?}",
            m.warnings
        );
    }

    #[test]
    fn malformed_members_fail_closed() {
        for bad in [
            "foo:bar",
            "group:",
            "mapping-rule:",
            "group: ",
            "basic:",
            "oidc:",
            "oidc:corp",
            "oidc::alice",
            "oidc:corp:",
            "static:",
            "bob",
        ] {
            let role = format!(
                "[security.initialization]\nenabled = true\nadmins = [\"basic:a\"]\n\
                 [[security.initialization.role-memberships]]\nrole-id = \"admin\"\nmember = \"{bad}\"\n"
            );
            assert_eq!(
                build(&parse(&role), None, &[], fake_hash).unwrap_err(),
                InitError::Member(bad.to_string()),
                "role member {bad}"
            );
            let admin =
                format!("[security.initialization]\nenabled = true\nadmins = [\"{bad}\"]\n");
            if bad.trim().is_empty() {
                continue;
            }
            assert_eq!(
                build(&parse(&admin), None, &[], fake_hash).unwrap_err(),
                InitError::Member(bad.to_string()),
                "admin {bad}"
            );
        }
    }

    #[test]
    fn missing_admins_fails_closed() {
        let cfg = parse("[security.initialization]\nenabled = true\n");
        assert_eq!(
            build(&cfg, None, &[], fake_hash).unwrap_err(),
            InitError::MissingAdmins
        );
    }

    /// Only user principals lose the `basic:` prefix: a `group:basic:ops`
    /// or `mapping-rule:basic:eng` member keeps its id verbatim.
    #[test]
    fn basic_prefix_mapping_applies_only_to_users() {
        let cfg = parse(
            r#"
[security.initialization]
enabled = true
admins = ["basic:root"]

[[security.initialization.mapping-rules]]
mapping-rule-id = "basic:eng"
claim-name = "groups"
claim-value = "eng"

[[security.initialization.role-memberships]]
role-id = "task-worker"
member = "group:basic:ops"

[[security.initialization.role-memberships]]
role-id = "task-worker"
member = "mapping-rule:basic:eng"
"#,
        );
        let m = build(&cfg, None, &[], fake_hash).unwrap();
        let ms = &m.init.memberships;
        let has = |t: EntityType, id: &str| {
            ms.iter()
                .any(|x| matches!((&x.entity_type, &t), (a, b) if std::mem::discriminant(a) == std::mem::discriminant(b)) && x.entity_id == id)
        };
        assert!(has(EntityType::Group, "basic:ops"), "{ms:?}");
        assert!(has(EntityType::MappingRule, "basic:eng"), "{ms:?}");
        assert!(has(EntityType::User, "root"), "{ms:?}");
        assert!(!has(EntityType::Group, "ops"), "{ms:?}");
    }

    /// `cert:` principals (the client-certificate identity source) are
    /// CLIENT owners in admins, role memberships and migrated grants (#2630).
    #[test]
    fn certificate_principals_are_clients() {
        let cfg = parse(
            r#"
[security.initialization]
enabled = true
admins = ["cert:root-ca/admin"]

[[security.initialization.role-memberships]]
role-id = "task-worker"
member = "cert:root-ca/worker"

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "cert:root-ca/worker"
resource-type = "PROCESS_INSTANCE"
permissions = ["CANCEL_PROCESS_INSTANCE"]
"#,
        );
        let m = build(&cfg, None, &[], fake_hash).unwrap();
        let ms = &m.init.memberships;
        let client = |id: &str| {
            ms.iter()
                .any(|x| matches!(x.entity_type, EntityType::Client) && x.entity_id == id)
        };
        assert!(client("cert:root-ca/admin"), "{ms:?}");
        assert!(client("cert:root-ca/worker"), "{ms:?}");
        assert!(
            m.init
                .authorizations
                .iter()
                .any(|a| a.owner_type == OwnerType::Client && a.owner_id == "cert:root-ca/worker"),
            "{:?}",
            m.init.authorizations
        );
    }

    #[test]
    fn grants_users_and_tokens_migrate() {
        let cfg = parse(
            r#"
[security.initialization]
enabled = true
admins = ["oidc:corp:root"]

[[security.initialization.users]]
username = "demo"
password = "pw"

[[security.initialization.mapping-rules]]
mapping-rule-id = "eng"
claim-name = "groups"
claim-value = "eng"

[[security.initialization.role-memberships]]
role-id = "task-worker"
member = "mapping-rule:eng"

[[security.authorizations.grants]]
owner-type = "group"
owner-id = "workers"
resource-type = "JOB"
permissions = ["WORK"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "basic:alice"
resource-type = "PROCESS_INSTANCE"
permissions = ["CANCEL_PROCESS_INSTANCE"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "basic:alice"
resource-type = "PROCESS_INSTANCE"
permissions = ["CREATE_PROCESS_INSTANCE"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "oidc:corp:bob"
resource-type = "PROCESS_INSTANCE"
resource-ids = ["order"]
permissions = ["READ"]
"#,
        );
        let users = UsersFile::parse(
            br#"
[[user]]
username = "alice"
hash = "$argon2id$v=19$m=19456,t=2,p=1$c2FsdHNhbHRzYWx0$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNoaGFzaGhhc2g"
groups = ["workers"]
tenants = ["acme"]
"#,
        )
        .unwrap();
        let m = build(&cfg, Some(&users), &[], fake_hash).unwrap();
        let init = &m.init;
        assert_eq!(init.users[0].password_hash, VALID_HASH);
        assert_eq!(init.users[1].username, "alice");
        assert!(init.users[1].password_hash.starts_with("$argon2id$v=19"));
        assert_eq!(init.groups, vec!["workers".to_string()]);
        assert_eq!(init.tenants, vec!["acme".to_string()]);
        // OIDC admin joins `admin` as both USER and CLIENT.
        let admin: Vec<_> = init
            .memberships
            .iter()
            .filter(|m| m.target_id == ADMIN_ROLE_ID)
            .map(|m| m.entity_type)
            .collect();
        assert_eq!(admin, vec![EntityType::User, EntityType::Client]);
        assert!(
            init.memberships
                .iter()
                .any(|m| m.target_id == "task-worker" && m.entity_type == EntityType::MappingRule)
        );
        // alice's two actions merge into one authorization.
        assert_eq!(init.authorizations.len(), 1);
        let a = &init.authorizations[0];
        assert_eq!(
            (a.owner_type, a.owner_id.as_str(), a.resource_type),
            (OwnerType::User, "alice", R::ProcessDefinition)
        );
        assert_eq!(
            a.permissions,
            [P::CancelProcessInstance, P::CreateProcessInstance]
                .into_iter()
                .collect()
        );
        // `work` stays a gateway check; the id-restricted grant is disabled.
        assert_eq!(m.warnings.len(), 2, "{:?}", m.warnings);
    }

    /// Every Camunda target a legacy grant authorizes today is migrated, so
    /// no access is lost at enforcement cutover: `ROLE` covers mapping
    /// rules, `DECISION` covers decision instances, requirements and
    /// expression evaluation.
    #[test]
    fn multi_target_legacy_grants_preserve_access() {
        use Action as A;
        use ResourceType as T;
        assert_eq!(
            translate(T::Decision, A::Read),
            Some(
                &[
                    (
                        R::DecisionDefinition,
                        &[P::ReadDecisionDefinition, P::ReadDecisionInstance][..]
                    ),
                    (R::DecisionRequirementsDefinition, &[P::Read][..]),
                ][..]
            )
        );
        assert_eq!(
            translate(T::Decision, A::Evaluate),
            Some(
                &[
                    (R::DecisionDefinition, &[P::CreateDecisionInstance][..]),
                    (R::Expression, &[P::Evaluate][..]),
                ][..]
            )
        );
        for (a, p) in [
            (A::Create, P::Create),
            (A::Read, P::Read),
            (A::Update, P::Update),
            (A::Delete, P::Delete),
        ] {
            assert_eq!(
                translate(T::Role, a),
                Some(&[(R::Role, &[p][..]), (R::MappingRule, &[p][..])][..])
            );
        }
        // The builder merges every target into the built authorizations.
        let cfg = parse(
            r#"
[security.initialization]
enabled = true
admins = ["basic:a"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "basic:alice"
resource-type = "DECISION"
permissions = ["READ", "EVALUATE"]
"#,
        );
        let m = build(&cfg, None, &[], fake_hash).unwrap();
        let got: BTreeSet<_> = m
            .init
            .authorizations
            .iter()
            .filter(|a| a.owner_id == "alice")
            .map(|a| (a.resource_type, a.permissions.clone()))
            .collect();
        let want: BTreeSet<_> = [
            (
                R::DecisionDefinition,
                [
                    P::ReadDecisionDefinition,
                    P::ReadDecisionInstance,
                    P::CreateDecisionInstance,
                ]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            ),
            (
                R::DecisionRequirementsDefinition,
                [P::Read].into_iter().collect(),
            ),
            (R::Expression, [P::Evaluate].into_iter().collect()),
        ]
        .into_iter()
        .collect();
        assert_eq!(got, want);
    }

    /// The published table only ever produces permissions the resource type
    /// supports (else initialization would be rejected).
    #[test]
    fn every_translation_is_supported_by_its_resource_type() {
        for rt in ResourceType::ALL {
            for a in Action::ALL {
                for (crt, perms) in translate(rt, a).unwrap_or(&[]) {
                    for p in *perms {
                        assert!(crt.supports(*p), "{rt:?}/{a:?} -> {crt:?}/{p:?}");
                    }
                }
            }
        }
    }

    /// The built initialization is accepted by the engine as-is.
    #[test]
    fn the_engine_accepts_the_migration() {
        let cfg = parse(
            r#"
[security.initialization]
enabled = true
admins = ["basic:alice", "static:ci"]

[[security.authorizations.grants]]
owner-type = "tenant"
owner-id = "acme"
resource-type = "USER_TASK"
permissions = ["READ", "UPDATE"]
"#,
        );
        let m = build(&cfg, None, &[], fake_hash).unwrap();
        let mut engine = nanobpmn_engine_core::Engine::new();
        engine
            .apply_command(nanobpmn_engine_core::Command::Identity {
                command: nanobpmn_engine_core::identity::IdentityCommand::Initialize(m.init),
                local_users_enabled: false,
                stamp_revisions: true,
            })
            .unwrap();
        assert!(engine.state().identity.initialized);
        assert!(engine.state().identity.tenants.contains_key("acme"));
    }

    /// The reconcile/replica seed carries identity as one whole-state record
    /// once initialized, and nothing before (old-binary decodable).
    #[test]
    fn the_deployment_seed_carries_identity_once_used() {
        let mut engine = nanobpmn_engine_core::Engine::new();
        assert!(
            !crate::deployment_replication_events_from_state(engine.state())
                .iter()
                .any(|e| matches!(e, nanobpmn_engine_core::Event::IdentityChanged { .. }))
        );
        let cfg = parse("[security.initialization]\nenabled = true\nadmins = [\"basic:a\"]\n");
        let m = build(&cfg, None, &[], fake_hash).unwrap();
        engine
            .apply_command(nanobpmn_engine_core::Command::Identity {
                command: nanobpmn_engine_core::identity::IdentityCommand::Initialize(m.init),
                local_users_enabled: false,
                stamp_revisions: true,
            })
            .unwrap();
        let seed = crate::deployment_replication_events_from_state(engine.state());
        let mut replica = nanobpmn_engine_core::Engine::with_partition(1);
        replica
            .apply_command(nanobpmn_engine_core::Command::InstallDeployment {
                events: seed,
                stage: Default::default(),
                fragment: None,
            })
            .unwrap();
        assert_eq!(
            replica.state().identity.replicated(),
            engine.state().identity.replicated()
        );
    }
}
