//! Identity as replicated engine state (ADR 0071, #2701): every identity
//! command and its Camunda rejections, bootstrap, replay determinism and
//! multi-partition consistency through `InstallDeployment`.
use super::*;
use crate::identity::RejectionKind as ProblemKind;
use crate::identity::{
    AuthorizationResourceType as R, AuthorizationSpec, EntityType, IdentityCommand,
    IdentityInitialization, IdentityRecord, InitialMappingRule, InitialUser, Membership,
    MembershipTarget, OwnerType, PermissionType as P, ResourceMatcher, ADMIN_ROLE_ID,
    DEFAULT_TENANT_ID,
};

fn id(engine: &mut Engine, command: IdentityCommand) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::Identity {
        command,
        local_users_enabled: false,
        stamp_revisions: true,
    })
}

/// An identity command with Camunda's `isCamundaUsersEnabled` set.
fn id_local(engine: &mut Engine, command: IdentityCommand) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::Identity {
        command,
        local_users_enabled: true,
        stamp_revisions: true,
    })
}

fn ok(engine: &mut Engine, command: IdentityCommand) -> Vec<Event> {
    id(engine, command).expect("identity command accepted")
}

fn rejected_with(
    engine: &mut Engine,
    local_users: bool,
    command: IdentityCommand,
) -> (ProblemKind, String) {
    let result = if local_users {
        id_local(engine, command)
    } else {
        id(engine, command)
    };
    match result {
        Err(EngineError::IdentityRejected { kind, message }) => {
            assert_eq!(
                engine.state().identity,
                engine.state().identity,
                "state readable"
            );
            (kind, message)
        }
        other => panic!("expected an identity rejection, got {other:?}"),
    }
}

/// A rejection leaves the state and the key space untouched.
fn assert_rejected(engine: &mut Engine, command: IdentityCommand, kind: ProblemKind, needle: &str) {
    assert_rejected_with(engine, false, command, kind, needle);
}

/// [`assert_rejected`] with Camunda's `isCamundaUsersEnabled` set or not.
fn assert_rejected_with(
    engine: &mut Engine,
    local_users: bool,
    command: IdentityCommand,
    kind: ProblemKind,
    needle: &str,
) {
    let before = engine.state().identity.clone();
    let next = engine.peek_next_key();
    let (k, msg) = rejected_with(engine, local_users, command);
    assert_eq!(k, kind, "{msg}");
    assert!(msg.contains(needle), "{msg:?} lacks {needle:?}");
    assert_eq!(engine.state().identity, before);
    assert_eq!(engine.peek_next_key(), next, "a rejection mints no key");
}

fn user(name: &str) -> IdentityCommand {
    IdentityCommand::CreateUser {
        username: name.into(),
        name: format!("{name} name"),
        email: format!("{name}@example.com"),
        password_hash: "$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA".into(),
    }
}

fn group(g: &str) -> IdentityCommand {
    IdentityCommand::CreateGroup {
        group_id: g.into(),
        name: g.into(),
        description: String::new(),
    }
}

fn role(r: &str) -> IdentityCommand {
    IdentityCommand::CreateRole {
        role_id: r.into(),
        name: r.into(),
        description: String::new(),
    }
}

fn tenant(t: &str) -> IdentityCommand {
    IdentityCommand::CreateTenant {
        tenant_id: t.into(),
        name: t.into(),
        description: String::new(),
    }
}

fn rule(r: &str, claim: &str, value: &str) -> IdentityCommand {
    IdentityCommand::CreateMappingRule {
        mapping_rule_id: r.into(),
        name: r.into(),
        claim_name: claim.into(),
        claim_value: value.into(),
    }
}

fn spec(
    owner_type: OwnerType,
    owner_id: &str,
    resource_type: R,
    resource: ResourceMatcher,
    permissions: &[P],
) -> AuthorizationSpec {
    AuthorizationSpec {
        owner_type,
        owner_id: owner_id.into(),
        resource_type,
        resource,
        permissions: permissions.iter().copied().collect(),
    }
}

fn member(target: MembershipTarget, target_id: &str, entity: EntityType, eid: &str) -> Membership {
    Membership {
        target,
        target_id: target_id.into(),
        entity_type: entity,
        entity_id: eid.into(),
    }
}

fn records(events: &[Event]) -> Vec<IdentityRecord> {
    events
        .iter()
        .map(|e| match e {
            Event::IdentityChanged { record, .. } => record.clone(),
            other => panic!("non-identity event {other:?}"),
        })
        .collect()
}

fn auth_key(events: &[Event]) -> Key {
    match records(events).as_slice() {
        [IdentityRecord::AuthorizationCreated(a)] => a.key,
        other => panic!("{other:?}"),
    }
}

#[test]
fn users_create_update_delete_and_reject_as_camunda() {
    let mut e = Engine::new();
    let created = records(&ok(&mut e, user("alice")));
    let IdentityRecord::UserCreated(u) = &created[0] else {
        panic!("{created:?}")
    };
    assert_eq!(crate::partition_of(u.key), 0);
    assert_eq!(e.state().identity.users["alice"].email, "alice@example.com");
    assert_rejected(
        &mut e,
        user("alice"),
        ProblemKind::AlreadyExists,
        "a user with this username already exists",
    );
    assert_rejected(
        &mut e,
        user(" "),
        ProblemKind::InvalidArgument,
        "no username",
    );
    ok(
        &mut e,
        IdentityCommand::UpdateUser {
            username: "alice".into(),
            name: Some("Alice".into()),
            email: None,
            password_hash: None,
        },
    );
    let a = &e.state().identity.users["alice"];
    assert_eq!(
        (a.name.as_str(), a.email.as_str()),
        ("Alice", "alice@example.com")
    );
    assert_eq!(a.key, u.key, "an update keeps the key");
    assert_rejected(
        &mut e,
        IdentityCommand::UpdateUser {
            username: "bob".into(),
            name: None,
            email: None,
            password_hash: None,
        },
        ProblemKind::NotFound,
        "does not exist",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::DeleteUser {
            username: "bob".into(),
        },
        ProblemKind::NotFound,
        "does not exist",
    );
    ok(
        &mut e,
        IdentityCommand::DeleteUser {
            username: "alice".into(),
        },
    );
    assert!(e.state().identity.users.is_empty());
}

#[test]
fn groups_roles_and_tenants_create_update_delete_and_reject() {
    type Mk = fn(&str) -> IdentityCommand;
    let cases: [(Mk, MembershipTarget); 3] = [
        (group, MembershipTarget::Group),
        (role, MembershipTarget::Role),
        (tenant, MembershipTarget::Tenant),
    ];
    for (mk, target) in cases {
        let mut e = Engine::new();
        ok(&mut e, mk("x"));
        assert!(e.state().identity.target_exists(target, "x"));
        assert_rejected(
            &mut e,
            mk("x"),
            ProblemKind::AlreadyExists,
            "already exists",
        );
        assert_rejected(
            &mut e,
            mk(""),
            ProblemKind::InvalidArgument,
            "Id was provided",
        );
        let (update, delete, missing_update, missing_delete) = match target {
            MembershipTarget::Group => (
                IdentityCommand::UpdateGroup {
                    group_id: "x".into(),
                    name: "X".into(),
                    description: "d".into(),
                },
                IdentityCommand::DeleteGroup {
                    group_id: "x".into(),
                },
                IdentityCommand::UpdateGroup {
                    group_id: "nope".into(),
                    name: "X".into(),
                    description: "d".into(),
                },
                IdentityCommand::DeleteGroup {
                    group_id: "nope".into(),
                },
            ),
            MembershipTarget::Role => (
                IdentityCommand::UpdateRole {
                    role_id: "x".into(),
                    name: "X".into(),
                    description: "d".into(),
                },
                IdentityCommand::DeleteRole {
                    role_id: "x".into(),
                },
                IdentityCommand::UpdateRole {
                    role_id: "nope".into(),
                    name: "X".into(),
                    description: "d".into(),
                },
                IdentityCommand::DeleteRole {
                    role_id: "nope".into(),
                },
            ),
            MembershipTarget::Tenant => (
                IdentityCommand::UpdateTenant {
                    tenant_id: "x".into(),
                    name: "X".into(),
                    description: "d".into(),
                },
                IdentityCommand::DeleteTenant {
                    tenant_id: "x".into(),
                },
                IdentityCommand::UpdateTenant {
                    tenant_id: "nope".into(),
                    name: "X".into(),
                    description: "d".into(),
                },
                IdentityCommand::DeleteTenant {
                    tenant_id: "nope".into(),
                },
            ),
        };
        ok(&mut e, update);
        assert_rejected(
            &mut e,
            missing_update,
            ProblemKind::NotFound,
            "does not exist",
        );
        assert_rejected(
            &mut e,
            missing_delete,
            ProblemKind::NotFound,
            "does not exist",
        );
        ok(&mut e, delete);
        assert!(!e.state().identity.target_exists(target, "x"));
    }
}

#[test]
fn the_default_tenant_cannot_be_deleted() {
    let mut e = Engine::new();
    ok(
        &mut e,
        IdentityCommand::Initialize(IdentityInitialization::default()),
    );
    assert_rejected(
        &mut e,
        IdentityCommand::DeleteTenant {
            tenant_id: DEFAULT_TENANT_ID.into(),
        },
        ProblemKind::InvalidArgument,
        "default tenant cannot be deleted",
    );
}

#[test]
fn mapping_rules_create_update_delete_and_reject_duplicates() {
    let mut e = Engine::new();
    ok(&mut e, rule("r1", "groups", "eng"));
    assert_rejected(
        &mut e,
        rule("r1", "groups", "ops"),
        ProblemKind::AlreadyExists,
        "a mapping rule with this id already exists",
    );
    assert_rejected(
        &mut e,
        rule("r2", "groups", "eng"),
        ProblemKind::AlreadyExists,
        "a mapping rule with this claim already exists",
    );
    assert_rejected(
        &mut e,
        rule("r2", "", "eng"),
        ProblemKind::NullVal,
        "at least one of them is null",
    );
    ok(&mut e, rule("r2", "groups", "ops"));
    // An update to its own claim is not a duplicate; to another's is.
    ok(
        &mut e,
        IdentityCommand::UpdateMappingRule {
            mapping_rule_id: "r2".into(),
            name: "renamed".into(),
            claim_name: "groups".into(),
            claim_value: "ops".into(),
        },
    );
    assert_rejected(
        &mut e,
        IdentityCommand::UpdateMappingRule {
            mapping_rule_id: "r2".into(),
            name: "x".into(),
            claim_name: "groups".into(),
            claim_value: "eng".into(),
        },
        ProblemKind::AlreadyExists,
        "claim already exists",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::UpdateMappingRule {
            mapping_rule_id: "nope".into(),
            name: "x".into(),
            claim_name: "a".into(),
            claim_value: "b".into(),
        },
        ProblemKind::NotFound,
        "does not exist",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::DeleteMappingRule {
            mapping_rule_id: "nope".into(),
        },
        ProblemKind::NotFound,
        "does not exist",
    );
    ok(
        &mut e,
        IdentityCommand::DeleteMappingRule {
            mapping_rule_id: "r1".into(),
        },
    );
    assert_eq!(
        e.state()
            .identity
            .mapping_rules
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec!["r2".to_string()]
    );
    assert_eq!(e.state().identity.mapping_rules["r2"].name, "renamed");
}

#[test]
fn authorizations_validate_permissions_owners_and_duplicates() {
    let mut e = Engine::new();
    // Permission not supported by the resource type.
    assert_rejected(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::User,
            "alice",
            R::ProcessDefinition,
            ResourceMatcher::Any,
            &[P::Create],
        )),
        ProblemKind::InvalidArgument,
        "but these permissions are not supported",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::User,
            "alice",
            R::ProcessDefinition,
            ResourceMatcher::Any,
            &[],
        )),
        ProblemKind::InvalidArgument,
        "No permissionTypes provided.",
    );
    // Unknown engine-held owners (a tenant owner is not checked, as in
    // Camunda's `AuthorizationEntityValidator.ownerAndResourceExists`).
    for owner in [OwnerType::Group, OwnerType::Role, OwnerType::MappingRule] {
        assert_rejected(
            &mut e,
            IdentityCommand::CreateAuthorization(spec(
                owner,
                "ghost",
                R::User,
                ResourceMatcher::Any,
                &[P::Read],
            )),
            ProblemKind::NotFound,
            "with this ID does not exist",
        );
    }
    // Users and clients may live in the identity provider.
    let k = auth_key(&ok(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::User,
            "alice",
            R::ProcessDefinition,
            ResourceMatcher::Id("order".into()),
            &[P::ReadProcessDefinition, P::CreateProcessInstance],
        )),
    ));
    ok(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::Client,
            "ci",
            R::UserTask,
            ResourceMatcher::Property("assignee".into()),
            &[P::Read, P::Update],
        )),
    );
    // Overlapping permissions on the same owner and resource.
    assert_rejected(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::User,
            "alice",
            R::ProcessDefinition,
            ResourceMatcher::Id("order".into()),
            &[P::ReadProcessDefinition],
        )),
        ProblemKind::AlreadyExists,
        "already exists with permissions '[READ_PROCESS_DEFINITION]'",
    );
    // Disjoint permissions are a separate authorization.
    ok(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::User,
            "alice",
            R::ProcessDefinition,
            ResourceMatcher::Id("order".into()),
            &[P::ReadProcessInstance],
        )),
    );
    // Update is not checked for overlap (`AuthorizationUpdateProcessor`).
    ok(
        &mut e,
        IdentityCommand::UpdateAuthorization {
            authorization_key: k,
            spec: spec(
                OwnerType::User,
                "alice",
                R::ProcessDefinition,
                ResourceMatcher::Id("order".into()),
                &[P::ReadProcessDefinition],
            ),
        },
    );
    assert_eq!(e.state().identity.authorizations[&k].permissions.len(), 1);
    assert_rejected(
        &mut e,
        IdentityCommand::UpdateAuthorization {
            authorization_key: 999_999,
            spec: spec(
                OwnerType::User,
                "alice",
                R::User,
                ResourceMatcher::Any,
                &[P::Read],
            ),
        },
        ProblemKind::NotFound,
        "does not exist",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::DeleteAuthorization {
            authorization_key: 999_999,
        },
        ProblemKind::NotFound,
        "does not exist",
    );
    ok(
        &mut e,
        IdentityCommand::DeleteAuthorization {
            authorization_key: k,
        },
    );
    assert!(!e.state().identity.authorizations.contains_key(&k));
}

#[test]
fn memberships_add_remove_and_reject() {
    let mut e = Engine::new();
    ok(&mut e, group("eng"));
    ok(&mut e, role("dev"));
    ok(&mut e, tenant("t1"));
    ok(&mut e, rule("r", "groups", "eng"));
    let alice_in_eng = member(MembershipTarget::Group, "eng", EntityType::User, "alice");
    ok(&mut e, IdentityCommand::AddMember(alice_in_eng.clone()));
    assert_rejected(
        &mut e,
        IdentityCommand::AddMember(alice_in_eng.clone()),
        ProblemKind::AlreadyExists,
        "already assigned",
    );
    // Unknown target and unknown engine-held entity.
    assert_rejected(
        &mut e,
        IdentityCommand::AddMember(member(
            MembershipTarget::Group,
            "ops",
            EntityType::User,
            "alice",
        )),
        ProblemKind::NotFound,
        "a group with this ID does not exist",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::AddMember(member(
            MembershipTarget::Role,
            "dev",
            EntityType::Group,
            "ops",
        )),
        ProblemKind::NotFound,
        "the entity doesn't exist",
    );
    // Entity types the target does not accept.
    assert_rejected(
        &mut e,
        IdentityCommand::AddMember(member(
            MembershipTarget::Group,
            "eng",
            EntityType::Role,
            "dev",
        )),
        ProblemKind::NotFound,
        "but the entity doesn't exist",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::AddMember(member(
            MembershipTarget::Role,
            "dev",
            EntityType::Role,
            "dev",
        )),
        ProblemKind::NotFound,
        "but the entity doesn't exist",
    );
    for m in [
        member(MembershipTarget::Group, "eng", EntityType::Client, "ci"),
        member(MembershipTarget::Group, "eng", EntityType::MappingRule, "r"),
        member(MembershipTarget::Role, "dev", EntityType::Group, "eng"),
        member(MembershipTarget::Tenant, "t1", EntityType::Role, "dev"),
        member(MembershipTarget::Tenant, "t1", EntityType::User, "alice"),
    ] {
        ok(&mut e, IdentityCommand::AddMember(m));
    }
    ok(&mut e, IdentityCommand::RemoveMember(alice_in_eng.clone()));
    assert_rejected(
        &mut e,
        IdentityCommand::RemoveMember(alice_in_eng),
        ProblemKind::NotFound,
        "not assigned",
    );
    assert_eq!(e.state().identity.memberships.len(), 5);
}

#[test]
fn deleting_an_entity_removes_its_memberships_and_authorizations() {
    let mut e = Engine::new();
    ok(&mut e, group("eng"));
    ok(&mut e, role("dev"));
    ok(&mut e, tenant("t1"));
    ok(&mut e, user("alice"));
    for m in [
        member(MembershipTarget::Group, "eng", EntityType::User, "alice"),
        member(MembershipTarget::Role, "dev", EntityType::Group, "eng"),
        member(MembershipTarget::Tenant, "t1", EntityType::Group, "eng"),
        member(MembershipTarget::Role, "dev", EntityType::User, "alice"),
    ] {
        ok(&mut e, IdentityCommand::AddMember(m));
    }
    ok(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::Group,
            "eng",
            R::User,
            ResourceMatcher::Any,
            &[P::Read],
        )),
    );
    ok(
        &mut e,
        IdentityCommand::CreateAuthorization(spec(
            OwnerType::User,
            "alice",
            R::User,
            ResourceMatcher::Any,
            &[P::Read],
        )),
    );
    let deleted = records(&ok(
        &mut e,
        IdentityCommand::DeleteGroup {
            group_id: "eng".into(),
        },
    ));
    // Three memberships, one authorization, then the group itself.
    assert_eq!(deleted.len(), 5, "{deleted:?}");
    assert!(matches!(
        deleted.last(),
        Some(IdentityRecord::GroupDeleted(_))
    ));
    let s = &e.state().identity;
    assert_eq!(s.memberships.len(), 1);
    assert_eq!(s.authorizations.len(), 1);
    ok(
        &mut e,
        IdentityCommand::DeleteUser {
            username: "alice".into(),
        },
    );
    let s = &e.state().identity;
    assert!(s.memberships.is_empty());
    assert!(s.authorizations.is_empty());
}

fn init_config() -> IdentityInitialization {
    IdentityInitialization {
        users: vec![InitialUser {
            username: "demo".into(),
            name: "Demo".into(),
            email: "demo@example.com".into(),
            password_hash: "$argon2id$hash".into(),
        }],
        groups: vec!["workers".into()],
        tenants: vec![DEFAULT_TENANT_ID.into(), "acme".into()],
        mapping_rules: vec![InitialMappingRule {
            mapping_rule_id: "admins-claim".into(),
            name: "admins".into(),
            claim_name: "groups".into(),
            claim_value: "admins".into(),
        }],
        memberships: vec![
            member(
                MembershipTarget::Role,
                ADMIN_ROLE_ID,
                EntityType::User,
                "demo",
            ),
            member(
                MembershipTarget::Role,
                ADMIN_ROLE_ID,
                EntityType::MappingRule,
                "admins-claim",
            ),
            member(
                MembershipTarget::Group,
                "workers",
                EntityType::Client,
                "static:ci",
            ),
        ],
        authorizations: vec![spec(
            OwnerType::Group,
            "workers",
            R::ProcessDefinition,
            ResourceMatcher::Any,
            &[P::UpdateProcessInstance],
        )],
    }
}

#[test]
fn initialize_creates_defaults_and_config_exactly_once() {
    let mut e = Engine::new();
    let first = ok(&mut e, IdentityCommand::Initialize(init_config()));
    let s = e.state().identity.clone();
    assert!(s.initialized);
    assert!(s.tenants.contains_key(DEFAULT_TENANT_ID));
    assert!(s.tenants.contains_key("acme"));
    for r in [
        "admin",
        "readonly-admin",
        "connectors",
        "app-integrations",
        "rpa",
        "task-worker",
    ] {
        assert!(s.roles.contains_key(r), "default role {r}");
        assert!(
            s.authorizations
                .values()
                .any(|a| a.owner_type == OwnerType::Role && a.owner_id == r),
            "default role {r} has grants"
        );
    }
    // admin holds every supported permission on every resource type.
    for rt in R::ALL {
        let held: std::collections::BTreeSet<P> = s
            .authorizations
            .values()
            .filter(|a| a.owner_id == ADMIN_ROLE_ID && a.resource_type == rt)
            .flat_map(|a| a.permissions.iter().copied())
            .collect();
        assert_eq!(
            held,
            rt.supported().iter().copied().collect(),
            "admin on {rt:?}"
        );
        assert!(s
            .authorizations
            .values()
            .filter(|a| a.owner_id == "readonly-admin")
            .all(|a| a.permissions.iter().all(|p| p.is_read())));
    }
    assert_eq!(s.users["demo"].password_hash, "$argon2id$hash");
    // 3 configured + the 5 default roles in the default tenant.
    assert_eq!(
        s.memberships.len(),
        3 + crate::identity::DEFAULT_ROLE_IDS.len()
    );
    assert!(matches!(
        records(&first).last(),
        Some(IdentityRecord::Initialized)
    ));
    // Second start: nothing.
    assert!(ok(&mut e, IdentityCommand::Initialize(init_config())).is_empty());
    assert_eq!(e.state().identity, s);
}

#[test]
fn initialize_fails_closed_on_a_rejected_entry() {
    let mut e = Engine::new();
    let mut bad = init_config();
    bad.authorizations.push(spec(
        OwnerType::Role,
        "no-such-role",
        R::User,
        ResourceMatcher::Any,
        &[P::Read],
    ));
    assert_rejected(
        &mut e,
        IdentityCommand::Initialize(bad),
        ProblemKind::NotFound,
        "Expected to initialize identity, but create_authorization",
    );
    assert!(!e.state().identity.initialized);
}

/// Every command, then the journal replayed and the snapshot restored: the
/// same state, and the next minted key agrees.
#[test]
fn identity_state_replays_and_restores_deterministically() {
    let mut e = Engine::new();
    let mut journal = Vec::new();
    journal.extend(ok(&mut e, IdentityCommand::Initialize(init_config())));
    journal.extend(ok(&mut e, user("bob")));
    // A rejection in between must not shift the key space.
    let _ = id(&mut e, user("bob"));
    journal.extend(ok(
        &mut e,
        IdentityCommand::AddMember(member(
            MembershipTarget::Group,
            "workers",
            EntityType::User,
            "bob",
        )),
    ));
    journal.extend(ok(
        &mut e,
        IdentityCommand::DeleteGroup {
            group_id: "workers".into(),
        },
    ));
    let replayed = Engine::replay(journal.clone());
    assert_eq!(replayed.state().identity, e.state().identity);
    assert_eq!(replayed.peek_next_key(), e.peek_next_key());
    #[cfg(feature = "serde")]
    {
        let restored = Engine::from_snapshot(e.snapshot());
        assert_eq!(restored.state().identity, e.state().identity);
    }
    // A record re-installed twice converges (idempotent fold).
    let mut twice = Engine::new();
    for ev in journal.iter().chain(journal.iter()) {
        crate::state::apply(&mut twice.state, ev);
    }
    assert_eq!(twice.state().identity, e.state().identity);
}

/// Partition 0 writes; every other partition takes the records through its
/// own log via `InstallDeployment`, and ends with the same identity state.
#[test]
fn identity_reaches_every_partition_through_install_deployment() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let mut p2 = Engine::with_partition(2);
    let mut steps = vec![
        IdentityCommand::Initialize(init_config()),
        user("bob"),
        IdentityCommand::AddMember(member(
            MembershipTarget::Group,
            "workers",
            EntityType::User,
            "bob",
        )),
        IdentityCommand::DeleteUser {
            username: "demo".into(),
        },
    ];
    for command in steps.drain(..) {
        let events = ok(&mut p0, command);
        assert!(events.iter().all(Event::is_deployment));
        for p in [&mut p1, &mut p2] {
            let installed = p
                .apply_command(Command::InstallDeployment {
                    events: events.clone(),
                    stage: Default::default(),
                    fragment: None,
                })
                .expect("an install is never rejected");
            assert_eq!(installed, events, "installed verbatim");
            assert_eq!(p.state().identity, p0.state().identity);
        }
    }
    // A replica of partition 1 replaying its own log agrees.
    assert!(p1.state().identity.initialized);
}

#[test]
fn password_hashes_never_leave_the_log() {
    let mut e = Engine::new();
    let events = ok(&mut e, user("alice"));
    for ev in &events {
        let exported = ev.redacted_for_export();
        match exported.as_ref() {
            Event::IdentityChanged {
                record: IdentityRecord::UserCreated(u),
                ..
            } => assert!(u.password_hash.is_empty()),
            other => panic!("{other:?}"),
        }
    }
    // The log keeps it, so every partition can authenticate.
    assert!(!e.state().identity.users["alice"].password_hash.is_empty());
}

/// Hashes nested in a staged install batch or a staged fragment are
/// redacted too, one event out for one event in (export positions hold).
#[test]
fn nested_password_hashes_never_leave_the_log() {
    let mut e = Engine::new();
    let created = ok(&mut e, user("alice"));
    let hash = e.state().identity.users["alice"].password_hash.clone();
    assert!(!hash.is_empty());
    let staged = Event::DeploymentInstallStaged {
        records: created.clone(),
        unit: 3,
        seq: 1,
        marked: true,
    };
    let fragment = Event::DeploymentInstallFragmentStaged {
        unit: 3,
        seq: 2,
        bytes: format!("{{\"IdentityChanged\":{{\"password_hash\":\"{hash}"),
        identity: true,
        model_capabilities: Vec::new(),
        revision: true,
    };
    for ev in [&staged, &fragment] {
        let exported = ev.redacted_for_export();
        assert!(
            !format!("{:?}", exported.as_ref()).contains(&hash),
            "{ev:?}"
        );
        assert!(format!("{ev:?}").contains(&hash), "the log keeps it");
    }
    match staged.redacted_for_export().as_ref() {
        Event::DeploymentInstallStaged {
            records,
            unit: 3,
            seq: 1,
            marked: true,
        } => assert_eq!(records.len(), created.len()),
        other => panic!("{other:?}"),
    }
    match fragment.redacted_for_export().as_ref() {
        Event::DeploymentInstallFragmentStaged {
            unit: 3,
            seq: 2,
            bytes,
            identity: true,
            revision: true,
            ..
        } => assert!(bytes.is_empty()),
        other => panic!("{other:?}"),
    }
}

/// A partition that missed a live copy converges from the reconcile's
/// whole-state sync; a late live copy re-applied after it ends at
/// partition 0's state (idempotent deltas in commit order).
#[test]
fn a_whole_state_sync_repairs_a_partition_that_missed_a_copy() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let install = |p: &mut Engine, events: Vec<Event>| {
        p.apply_command(Command::InstallDeployment {
            events,
            stage: Default::default(),
            fragment: None,
        })
        .expect("an install is never rejected")
    };
    let init = ok(&mut p0, IdentityCommand::Initialize(init_config()));
    install(&mut p1, init);
    let created = ok(&mut p0, user("bob"));
    // p1 misses `created`; p0 moves on.
    let deleted = ok(
        &mut p0,
        IdentityCommand::DeleteUser {
            username: "demo".into(),
        },
    );
    install(&mut p1, deleted.clone());
    assert_ne!(p1.state().identity, p0.state().identity);
    let sync = Event::IdentityChanged {
        record: IdentityRecord::Synced(Box::new(p0.state().identity.clone())),
        revision: 0,
    };
    install(&mut p1, vec![sync.clone()]);
    assert_eq!(replicated(&p1), replicated(&p0));
    // Late live copies after the sync change nothing.
    install(&mut p1, created);
    install(&mut p1, deleted);
    assert_eq!(replicated(&p1), replicated(&p0));
    // The sync carries hashes in the log, never in an export.
    match sync.redacted_for_export().as_ref() {
        Event::IdentityChanged {
            record: IdentityRecord::Synced(s),
            ..
        } => assert!(s.users.values().all(|u| u.password_hash.is_empty())),
        other => panic!("{other:?}"),
    }
    // Its key covers every entity key, so a replica's allocator stays ahead.
    assert_eq!(sync.max_key(), p0.state().identity.max_key());
}

/// #2803: installs a batch on a non-zero partition, as the deploy pipeline does.
fn install_on(p: &mut Engine, events: Vec<Event>) {
    p.apply_command(Command::InstallDeployment {
        events,
        stage: Default::default(),
        fragment: None,
    })
    .expect("an install is never rejected");
}

/// The whole-state sync partition 0 would seed right now.
fn sync_of(p0: &Engine) -> Vec<Event> {
    p0.state()
        .identity
        .sync_records()
        .into_iter()
        .map(|record| Event::IdentityChanged {
            record,
            revision: 0,
        })
        .collect()
}

/// #2803: partition 0 stamps every change with a strictly increasing
/// revision, and its state's revision follows the last one.
#[test]
fn identity_changes_carry_monotonic_partition_zero_revisions() {
    let mut p0 = Engine::new();
    let mut events = ok(&mut p0, IdentityCommand::Initialize(init_config()));
    events.extend(ok(&mut p0, user("bob")));
    events.extend(ok(
        &mut p0,
        IdentityCommand::DeleteUser {
            username: "bob".into(),
        },
    ));
    let revisions: Vec<u64> = events
        .iter()
        .map(|e| match e {
            Event::IdentityChanged { revision, .. } => *revision,
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(revisions.windows(2).all(|w| w[0] < w[1]), "{revisions:?}");
    assert_eq!(revisions.first(), Some(&1));
    assert_eq!(Some(&p0.state().identity.revision), revisions.last());
    // Replay rebuilds the same revision.
    let mut replayed = Engine::new();
    replayed.apply_replayed_events(events);
    assert_eq!(replayed.state().identity, p0.state().identity);
}

/// #2803: a sync captured before a delete, delivered after it (the startup
/// seed retried outside the deploy pipeline), must not restore the user.
#[test]
fn a_stale_sync_cannot_restore_a_deleted_user() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    install_on(
        &mut p1,
        ok(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    install_on(&mut p1, ok(&mut p0, user("bob")));
    let stale = sync_of(&p0);
    install_on(
        &mut p1,
        ok(
            &mut p0,
            IdentityCommand::DeleteUser {
                username: "bob".into(),
            },
        ),
    );
    install_on(&mut p1, stale);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
    // A current sync still installs.
    install_on(&mut p1, sync_of(&p0));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803: a delayed delta for the same entity (an old password, a revoked
/// membership) never overwrites the newer change already installed.
#[test]
fn a_delayed_delta_cannot_overwrite_a_newer_change_to_the_same_entity() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    install_on(
        &mut p1,
        ok(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    install_on(&mut p1, ok(&mut p0, group("team")));
    let old_password = ok(&mut p0, user("bob"));
    let added = ok(
        &mut p0,
        IdentityCommand::AddMember(member(
            MembershipTarget::Group,
            "team",
            EntityType::User,
            "bob",
        )),
    );
    let removed = ok(
        &mut p0,
        IdentityCommand::RemoveMember(member(
            MembershipTarget::Group,
            "team",
            EntityType::User,
            "bob",
        )),
    );
    let new_password = ok(
        &mut p0,
        IdentityCommand::UpdateUser {
            username: "bob".into(),
            name: None,
            email: None,
            password_hash: Some("new-hash".into()),
        },
    );
    // Newer changes arrive first (a delivery from a deposed leader lags).
    install_on(&mut p1, old_password.clone());
    install_on(&mut p1, removed);
    install_on(&mut p1, new_password);
    install_on(&mut p1, added);
    install_on(&mut p1, old_password);
    assert_eq!(replicated(&p1), replicated(&p0));
    assert_eq!(p1.state().identity.users["bob"].password_hash, "new-hash");
    assert!(
        !p1.state()
            .identity
            .memberships
            .iter()
            .any(|m| m.target_id == "team"),
        "the revoked membership stays revoked"
    );
}

/// #2803: the revision is per entity, not one global high-water mark: a
/// delayed delta for an UNRELATED entity still installs, so two independent
/// creates delivered out of order are both present.
#[test]
fn out_of_order_deltas_for_independent_entities_both_install() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    install_on(
        &mut p1,
        ok(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    let alice = ok(&mut p0, user("alice"));
    let bob = ok(&mut p0, user("bob"));
    let team = ok(&mut p0, group("team"));
    install_on(&mut p1, team);
    install_on(&mut p1, bob);
    install_on(&mut p1, alice);
    assert!(p1.state().identity.users.contains_key("alice"));
    assert!(p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803: a delete leaves a tombstone revision, so a delayed create of the
/// deleted entity cannot resurrect it.
#[test]
fn a_delayed_create_cannot_resurrect_a_deleted_entity() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    install_on(
        &mut p1,
        ok(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    let created = ok(&mut p0, user("bob"));
    let deleted = ok(
        &mut p0,
        IdentityCommand::DeleteUser {
            username: "bob".into(),
        },
    );
    install_on(&mut p1, deleted);
    install_on(&mut p1, created);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803: unstamped (pre-revision) records still install, so old journals
/// and old-binary seeds replay unchanged.
#[test]
fn unstamped_identity_records_still_apply() {
    let mut p0 = Engine::new();
    let created = ok(&mut p0, user("bob"));
    let unstamped: Vec<Event> = created
        .into_iter()
        .map(|e| match e {
            Event::IdentityChanged { record, .. } => Event::IdentityChanged {
                record,
                revision: 0,
            },
            other => other,
        })
        .collect();
    let mut p1 = Engine::with_partition(1);
    install_on(&mut p1, unstamped);
    assert!(p1.state().identity.users.contains_key("bob"));
    assert_eq!(p1.state().identity.revision, 0);
}

/// Behavioural parity with Camunda's identity processors (ADR 0071,
/// https://github.com/nanobpm/nano-bpm/issues/2810), each test citing the
/// camunda/camunda (main 586970bc8e) source it matches.
mod camunda_parity {
    use super::*;

    fn initialized() -> Engine {
        let mut engine = Engine::new();
        ok(
            &mut engine,
            IdentityCommand::Initialize(IdentityInitialization::default()),
        );
        engine
    }

    fn grants_of(engine: &Engine, role: &str) -> Vec<(R, Vec<P>)> {
        engine
            .state()
            .identity
            .authorizations
            .values()
            .filter(|a| a.owner_type == OwnerType::Role && a.owner_id == role)
            .map(|a| (a.resource_type, a.permissions.iter().copied().collect()))
            .collect()
    }

    /// PermissionType.java:11 `ACCESS(true)`; PlatformDefaultEntities.java:85-88
    /// builds readonly-admin from `isReadPermission`.
    #[test]
    fn readonly_admin_gets_component_access() {
        let engine = initialized();
        let grants = grants_of(&engine, crate::identity::READONLY_ADMIN_ROLE_ID);
        assert!(
            grants.contains(&(R::Component, vec![P::Access])),
            "{grants:?}"
        );
        assert!(P::Access.is_read());
        assert!(P::ReadTaskListener.is_read());
        assert!(!P::Reveal.is_read());
    }

    /// The read flags, exactly as PermissionType.java:11,48-56 sets them.
    #[test]
    fn read_flags_match_camunda() {
        let camunda_read = [
            "ACCESS",
            "READ",
            "READ_DECISION_DEFINITION",
            "READ_DECISION_INSTANCE",
            "READ_JOB_METRIC",
            "READ_PROCESS_DEFINITION",
            "READ_PROCESS_INSTANCE",
            "READ_USAGE_METRIC",
            "READ_USER_TASK",
            "READ_TASK_LISTENER",
        ];
        for p in P::ALL {
            assert_eq!(p.is_read(), camunda_read.contains(&p.as_str()), "{p:?}");
        }
    }

    /// PlatformDefaultEntities.java:120-124, 201-205, 235-239, 262-266,
    /// 287-291: admin, connectors, app-integrations, rpa and task-worker
    /// (not readonly-admin) are ROLE members of `<default>`.
    #[test]
    fn default_roles_are_members_of_the_default_tenant() {
        let engine = initialized();
        let mut in_default: Vec<String> = engine
            .state()
            .identity
            .memberships
            .iter()
            .filter(|m| {
                m.target == MembershipTarget::Tenant
                    && m.target_id == DEFAULT_TENANT_ID
                    && m.entity_type == EntityType::Role
            })
            .map(|m| m.entity_id.clone())
            .collect();
        in_default.sort();
        let mut want: Vec<String> = crate::identity::DEFAULT_ROLE_IDS
            .iter()
            .map(|r| r.to_string())
            .collect();
        want.sort();
        assert_eq!(in_default, want);
        assert!(!in_default.contains(&crate::identity::READONLY_ADMIN_ROLE_ID.to_string()));
    }

    /// RoleUpdateProcessor.java:70-73 and RoleDeleteProcessor.java:96-99:
    /// a default role cannot be updated or deleted (INVALID_STATE), checked
    /// before the role is looked up; readonly-admin is not protected
    /// (DefaultRole.java).
    #[test]
    fn default_roles_cannot_be_updated_or_deleted() {
        let mut engine = initialized();
        for r in crate::identity::DEFAULT_ROLE_IDS {
            assert_rejected(
                &mut engine,
                IdentityCommand::UpdateRole {
                    role_id: r.into(),
                    name: "x".into(),
                    description: String::new(),
                },
                ProblemKind::InvalidState,
                "is a default role and cannot be modified",
            );
            assert_rejected(
                &mut engine,
                IdentityCommand::DeleteRole { role_id: r.into() },
                ProblemKind::InvalidState,
                "is a default role and cannot be deleted",
            );
        }
        // Before the lookup: an uninitialized engine still answers INVALID_STATE.
        let mut fresh = Engine::new();
        assert_rejected(
            &mut fresh,
            IdentityCommand::DeleteRole {
                role_id: ADMIN_ROLE_ID.into(),
            },
            ProblemKind::InvalidState,
            "default role",
        );
        ok(
            &mut engine,
            IdentityCommand::DeleteRole {
                role_id: crate::identity::READONLY_ADMIN_ROLE_ID.into(),
            },
        );
    }

    /// AuthorizationDeleteProcessor.java:98,133-145: an authorization owned
    /// by a default role cannot be deleted (INVALID_STATE), after the
    /// existence check.
    #[test]
    fn default_role_authorizations_cannot_be_deleted() {
        let mut engine = initialized();
        let key = engine
            .state()
            .identity
            .authorizations
            .values()
            .find(|a| a.owner_type == OwnerType::Role && a.owner_id == ADMIN_ROLE_ID)
            .map(|a| a.key)
            .expect("admin grant");
        assert_rejected(
            &mut engine,
            IdentityCommand::DeleteAuthorization {
                authorization_key: key,
            },
            ProblemKind::InvalidState,
            "belongs to default role 'admin'",
        );
        assert_rejected(
            &mut engine,
            IdentityCommand::DeleteAuthorization {
                authorization_key: 1,
            },
            ProblemKind::NotFound,
            "does not exist",
        );
    }

    /// MappingRuleCreateProcessor.java:75-90 / MappingRuleUpdateProcessor.java:78:
    /// any blank field, `name` included, is NULL_VAL; :93-108: a duplicate
    /// claim is reported before a duplicate id.
    #[test]
    fn mapping_rules_require_every_field_and_check_the_claim_first() {
        let mut engine = Engine::new();
        for (id, name, claim, value) in [
            ("", "n", "c", "v"),
            ("r", "", "c", "v"),
            ("r", " ", "c", "v"),
            ("r", "n", "", "v"),
            ("r", "n", "c", ""),
        ] {
            let create = IdentityCommand::CreateMappingRule {
                mapping_rule_id: id.into(),
                name: name.into(),
                claim_name: claim.into(),
                claim_value: value.into(),
            };
            assert_rejected(
                &mut engine,
                create,
                ProblemKind::NullVal,
                "but at least one of them is null",
            );
        }
        ok(&mut engine, rule("r1", "groups", "a"));
        ok(&mut engine, rule("r2", "groups", "b"));
        assert_rejected(
            &mut engine,
            IdentityCommand::UpdateMappingRule {
                mapping_rule_id: "r1".into(),
                name: String::new(),
                claim_name: "groups".into(),
                claim_value: "a".into(),
            },
            ProblemKind::NullVal,
            "Expected to update mapping rule",
        );
        // Same id and same claim: the claim wins.
        assert_rejected(
            &mut engine,
            rule("r1", "groups", "b"),
            ProblemKind::AlreadyExists,
            "a mapping rule with this claim already exists",
        );
        assert_rejected(
            &mut engine,
            rule("r1", "groups", "c"),
            ProblemKind::AlreadyExists,
            "a mapping rule with this id already exists",
        );
        // Update: blank before missing.
        assert_rejected(
            &mut engine,
            IdentityCommand::UpdateMappingRule {
                mapping_rule_id: "nope".into(),
                name: "".into(),
                claim_name: "c".into(),
                claim_value: "v".into(),
            },
            ProblemKind::NullVal,
            "at least one of them is null",
        );
    }

    /// AuthorizationCreateProcessor.java:82-83: the duplicate check runs
    /// before owner/resource existence.
    #[test]
    fn authorization_create_checks_the_duplicate_before_the_owner() {
        let mut engine = Engine::new();
        ok(&mut engine, group("g"));
        // A duplicate on a GROUP resource whose group is gone: the
        // duplicate is reported, not the missing resource.
        ok(&mut engine, group("target"));
        let on_group = spec(
            OwnerType::Group,
            "g",
            R::Group,
            ResourceMatcher::Id("target".into()),
            &[P::Read],
        );
        ok(
            &mut engine,
            IdentityCommand::CreateAuthorization(on_group.clone()),
        );
        ok(
            &mut engine,
            IdentityCommand::DeleteGroup {
                group_id: "target".into(),
            },
        );
        assert_rejected(
            &mut engine,
            IdentityCommand::CreateAuthorization(on_group),
            ProblemKind::AlreadyExists,
            "already exists",
        );
    }

    /// AuthorizationEntityValidator.java:104-150: a USER owner must exist
    /// with local users enabled, and a non-`*` GROUP, MAPPING_RULE, ROLE or
    /// USER resource must exist (NOT_FOUND).
    #[test]
    fn authorization_owner_and_resource_must_exist() {
        let mut engine = Engine::new();
        let user_owner = spec(
            OwnerType::User,
            "ghost",
            R::Message,
            ResourceMatcher::Any,
            &[P::Create],
        );
        assert_rejected_with(
            &mut engine,
            true,
            IdentityCommand::CreateAuthorization(user_owner.clone()),
            ProblemKind::NotFound,
            "ownerId or resourceId 'ghost', but a user with this ID does not exist.",
        );
        // Without local users, the user may live in the identity provider.
        ok(
            &mut engine,
            IdentityCommand::CreateAuthorization(user_owner),
        );
        ok(&mut engine, user("alice"));
        id_local(
            &mut engine,
            IdentityCommand::CreateAuthorization(spec(
                OwnerType::User,
                "alice",
                R::Document,
                ResourceMatcher::Any,
                &[P::Read],
            )),
        )
        .expect("an existing user owner");
        for (rt, noun, perm) in [
            (R::Group, "group", P::Read),
            (R::MappingRule, "mapping rule", P::Read),
            (R::Role, "role", P::Read),
            (R::User, "user", P::Read),
        ] {
            let s = spec(
                OwnerType::Client,
                "c",
                rt,
                ResourceMatcher::Id("missing".into()),
                &[perm],
            );
            assert_rejected_with(
                &mut engine,
                true,
                IdentityCommand::CreateAuthorization(s),
                ProblemKind::NotFound,
                &format!("'missing', but a {noun} with this ID does not exist."),
            );
        }
        // A wildcard resource and a resource type outside identity are not checked.
        ok(
            &mut engine,
            IdentityCommand::CreateAuthorization(spec(
                OwnerType::Client,
                "c",
                R::Group,
                ResourceMatcher::Any,
                &[P::Read],
            )),
        );
        ok(
            &mut engine,
            IdentityCommand::CreateAuthorization(spec(
                OwnerType::Client,
                "c",
                R::ProcessDefinition,
                ResourceMatcher::Id("missing".into()),
                &[P::ReadProcessDefinition],
            )),
        );
        // A user resource without local users is not checked.
        ok(
            &mut engine,
            IdentityCommand::CreateAuthorization(spec(
                OwnerType::Client,
                "c",
                R::User,
                ResourceMatcher::Id("missing".into()),
                &[P::Read],
            )),
        );
    }

    /// The REST gateway rejects an empty `permissionTypes` with 400
    /// `No permissionTypes provided.`
    /// (qa/c8-orchestration-cluster-e2e-test-suite/tests/api/v2/authorization/update-authorization-api.spec.ts:931-982).
    #[test]
    fn empty_permissions_are_rejected_as_camunda_gateway_does() {
        let mut engine = Engine::new();
        assert_rejected(
            &mut engine,
            IdentityCommand::CreateAuthorization(spec(
                OwnerType::Client,
                "c",
                R::Message,
                ResourceMatcher::Any,
                &[],
            )),
            ProblemKind::InvalidArgument,
            "No permissionTypes provided.",
        );
        assert_eq!(
            EngineError::IdentityRejected {
                kind: ProblemKind::NullVal,
                message: String::new(),
            }
            .problem_kind()
            .status(),
            400
        );
        assert_eq!(
            EngineError::IdentityRejected {
                kind: ProblemKind::InvalidState,
                message: String::new(),
            }
            .problem_kind()
            .title(),
            "INVALID_STATE"
        );
    }

    /// GroupAddEntityProcessor.java:163-166, RoleAddEntityProcessor.java:168-172,
    /// TenantAddEntityProcessor.java:171: an entity type the target does not
    /// accept is NOT_FOUND (not INVALID_ARGUMENT), after the target exists;
    /// users must exist with local users enabled.
    #[test]
    fn add_entity_rejects_as_camunda() {
        let mut engine = Engine::new();
        ok(&mut engine, group("g"));
        ok(&mut engine, role("r"));
        ok(&mut engine, tenant("t"));
        // Missing target first, even with an unaccepted type.
        assert_rejected(
            &mut engine,
            IdentityCommand::AddMember(member(
                MembershipTarget::Group,
                "nope",
                EntityType::Role,
                "r",
            )),
            ProblemKind::NotFound,
            "a group with this ID does not exist",
        );
        for (target, tid, et, eid) in [
            (MembershipTarget::Group, "g", EntityType::Group, "g"),
            (MembershipTarget::Group, "g", EntityType::Role, "r"),
            (MembershipTarget::Role, "r", EntityType::Role, "r"),
        ] {
            assert_rejected(
                &mut engine,
                IdentityCommand::AddMember(member(target, tid, et, eid)),
                ProblemKind::NotFound,
                "but the entity doesn't exist",
            );
        }
        for target in [
            (MembershipTarget::Group, "g"),
            (MembershipTarget::Role, "r"),
            (MembershipTarget::Tenant, "t"),
        ] {
            let m = member(target.0, target.1, EntityType::User, "ghost");
            assert_rejected_with(
                &mut engine,
                true,
                IdentityCommand::AddMember(m.clone()),
                ProblemKind::NotFound,
                "but the entity doesn't exist",
            );
            ok(&mut engine, IdentityCommand::AddMember(m));
        }
        ok(&mut engine, user("alice"));
        id_local(
            &mut engine,
            IdentityCommand::AddMember(member(
                MembershipTarget::Group,
                "g",
                EntityType::User,
                "alice",
            )),
        )
        .expect("an existing local user");
    }

    /// AuthorizationUpdateProcessor.java:74-88 runs no duplicate check, and
    /// `ownerAndResourceExists` does not check a TENANT owner.
    #[test]
    fn authorization_update_has_no_duplicate_check_and_tenant_owners_are_unchecked() {
        let mut engine = Engine::new();
        let s = spec(
            OwnerType::Tenant,
            "ghost",
            R::Message,
            ResourceMatcher::Any,
            &[P::Create],
        );
        ok(&mut engine, IdentityCommand::CreateAuthorization(s.clone()));
        let other = auth_key(&ok(
            &mut engine,
            IdentityCommand::CreateAuthorization(spec(
                OwnerType::Tenant,
                "ghost",
                R::Message,
                ResourceMatcher::Any,
                &[P::Read],
            )),
        ));
        ok(
            &mut engine,
            IdentityCommand::UpdateAuthorization {
                authorization_key: other,
                spec: s,
            },
        );
    }
}

/// The replicated authorization enforcement policy (#2827, ADR 0071 rule 4).
mod enforcement_policy {
    use super::*;
    use crate::identity::authz::AuthorizationPolicy;

    const AUTHZ: AuthorizationPolicy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: false,
    };
    const BOTH: AuthorizationPolicy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: true,
    };
    const TENANT: AuthorizationPolicy = AuthorizationPolicy {
        authorizations_enabled: false,
        multi_tenancy_checks_enabled: true,
    };

    fn set(policy: AuthorizationPolicy) -> IdentityCommand {
        IdentityCommand::SetEnforcementPolicy(policy)
    }

    fn install(p: &mut Engine, events: Vec<Event>) {
        p.apply_command(Command::InstallDeployment {
            events,
            stage: Default::default(),
            fragment: None,
        })
        .expect("an install is never rejected");
    }

    fn guarded(policy: AuthorizationPolicy, claims: &[&str]) -> IdentityCommand {
        IdentityCommand::SetEnforcementPolicyGuarded {
            policy,
            forwarded_claims: claims.iter().map(|c| c.to_string()).collect(),
        }
    }

    /// Grants `owner` every permission on authorizations: an administrator.
    fn grant_admin(engine: &mut Engine, owner_type: OwnerType, owner: &str) -> Key {
        let perms: Vec<P> = R::Authorization.supported().iter().copied().collect();
        auth_key(&ok(
            engine,
            IdentityCommand::CreateAuthorization(spec(
                owner_type,
                owner,
                R::Authorization,
                ResourceMatcher::Any,
                &perms,
            )),
        ))
    }

    /// #4091: the start-up reconciler checks for an administrator, then
    /// submits the policy. The last administrator's grant is revoked in
    /// between: the guarded command, deciding on the state it applies to,
    /// is rejected and enforcement stays off.
    #[test]
    fn guarded_enable_rejected_when_the_last_administrator_is_revoked_in_between() {
        let mut engine = Engine::new();
        let key = grant_admin(&mut engine, OwnerType::User, "admin");
        // The check the reconciler makes before submitting.
        assert!(crate::identity::admin_access::has_reachable_administrator(
            &engine.state().identity,
            |_| false
        ));
        // A concurrent revocation lands first.
        ok(
            &mut engine,
            IdentityCommand::DeleteAuthorization {
                authorization_key: key,
            },
        );
        assert_rejected(
            &mut engine,
            guarded(AUTHZ, &[]),
            ProblemKind::InvalidState,
            "no principal could administer authorizations",
        );
        assert!(engine.state().identity.enforcement.is_off());
        // The unguarded form keeps its existing behaviour.
        ok(&mut engine, set(AUTHZ));
        assert_eq!(engine.state().identity.enforcement, AUTHZ);
    }

    #[test]
    fn guarded_enable_applies_with_an_administrator() {
        let mut engine = Engine::new();
        grant_admin(&mut engine, OwnerType::User, "admin");
        let events = ok(&mut engine, guarded(AUTHZ, &[]));
        assert_eq!(
            records(&events),
            vec![IdentityRecord::EnforcementPolicySet(AUTHZ)]
        );
        assert_eq!(engine.state().identity.enforcement, AUTHZ);
        // Already enforcing: a repeat is a no-op even with no administrator
        // left (the guard only refuses turning checks on).
        assert!(ok(&mut engine, guarded(AUTHZ, &[])).is_empty());
    }

    /// A mapping-rule administrator counts only when the command names its
    /// claim as forwarded; the tenant-only flag is not guarded.
    #[test]
    fn guarded_enable_counts_a_mapping_rule_only_with_its_claim_forwarded() {
        let mut engine = Engine::new();
        ok(&mut engine, rule("eng", "dept", "eng"));
        grant_admin(&mut engine, OwnerType::MappingRule, "eng");
        assert_rejected(
            &mut engine,
            guarded(AUTHZ, &["other"]),
            ProblemKind::InvalidState,
            "no principal could administer authorizations",
        );
        ok(&mut engine, guarded(TENANT, &[]));
        ok(&mut engine, guarded(BOTH, &["dept"]));
        assert_eq!(engine.state().identity.enforcement, BOTH);
    }

    #[test]
    fn off_by_default() {
        let engine = Engine::new();
        assert!(engine.state().identity.enforcement.is_off());
        assert_eq!(
            engine.state().identity.enforcement,
            AuthorizationPolicy::default()
        );
    }

    #[test]
    fn enabling_records_the_policy_and_replays() {
        let mut engine = Engine::new();
        let mut journal = ok(&mut engine, set(AUTHZ));
        let events = journal.clone();
        assert_eq!(
            events,
            vec![Event::IdentityChanged {
                record: IdentityRecord::EnforcementPolicySet(AUTHZ),
                revision: 1,
            }]
        );
        assert_eq!(engine.state().identity.enforcement, AUTHZ);
        journal.extend(ok(&mut engine, set(BOTH)));
        assert_eq!(engine.state().identity.enforcement, BOTH);
        let replayed = Engine::replay(journal);
        assert_eq!(replayed.state().identity.enforcement, BOTH);
        #[cfg(feature = "serde")]
        {
            let restored = Engine::from_snapshot(engine.snapshot());
            assert_eq!(restored.state().identity.enforcement, BOTH);
        }
    }

    /// #2827 review / #3455 / #3597: the policy is a one-way snapshot fence
    /// in two steps. A state that ever applied OR merely staged (uncommitted
    /// install unit) the policy writes the pre-#3455 policy format (v8, still
    /// read by a v0.24.1 voter during a rolling upgrade); once the downgrade
    /// fence is recorded it writes v12, which every pre-#3455 reader (v0.21
    /// through v0.24.1 read at most v10) refuses. A policy-free state keeps
    /// an earlier format, and both latches survive snapshot restore.
    #[test]
    fn the_policy_fences_the_snapshot_format() {
        use crate::{
            PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION as FENCED,
            PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION as UNFENCED,
        };
        let fresh = Engine::new();
        assert!(!fresh.enforcement_policy_required());
        assert!(fresh.state().snapshot_format_version() < UNFENCED);
        // The newest format a release before #3455 reads.
        const { assert!(crate::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION < FENCED) };

        let mut applied = Engine::new();
        ok(&mut applied, set(AUTHZ));
        assert!(applied.enforcement_policy_required());
        // The policy command also stamps an identity revision (v9): still a
        // format v0.24.1 reads.
        let rolling = applied.state().snapshot_format_version();
        assert!(
            (UNFENCED..=crate::PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION).contains(&rolling),
            "{rolling}"
        );
        applied
            .apply_command(Command::FenceEnforcementPolicy)
            .expect("the fence is never rejected");
        assert_eq!(applied.state().snapshot_format_version(), FENCED);

        let mut staged = Engine::new();
        staged
            .apply_command(Command::InstallDeployment {
                events: vec![Event::IdentityChanged {
                    record: IdentityRecord::EnforcementPolicySet(AUTHZ),
                    revision: 0,
                }],
                stage: crate::InstallStage::Begin { unit: 7 },
                fragment: None,
            })
            .expect("staging is never rejected");
        assert!(
            staged.state().identity.enforcement.is_off(),
            "not yet published"
        );
        assert!(staged.enforcement_policy_required());
        assert_eq!(staged.state().snapshot_format_version(), UNFENCED);
        #[cfg(feature = "serde")]
        {
            let restored = Engine::from_snapshot(staged.snapshot());
            assert!(restored.enforcement_policy_required());
            assert_eq!(restored.state().snapshot_format_version(), UNFENCED);
        }
        let fence = staged
            .apply_command(Command::FenceEnforcementPolicy)
            .expect("the fence is never rejected");
        assert_eq!(fence, vec![Event::EnforcementPolicyFenced { partition: 0 }]);
        assert_eq!(staged.state().snapshot_format_version(), FENCED);
        #[cfg(feature = "serde")]
        {
            let restored = Engine::from_snapshot(staged.snapshot());
            assert!(restored.state().enforcement_policy_fenced);
            assert_eq!(restored.state().snapshot_format_version(), FENCED);
        }
    }

    /// #3597: the fence command is one-way and conditional. It records
    /// nothing on a partition that does not depend on the policy (so a
    /// cluster that never enforced stays downgradable), records the fence
    /// exactly once on one that does, and journal replay restores it.
    #[test]
    fn the_fence_command_records_once_and_only_under_the_policy() {
        let mut engine = Engine::new();
        let none = engine
            .apply_command(Command::FenceEnforcementPolicy)
            .expect("the fence is never rejected");
        assert!(none.is_empty(), "{none:?}");
        assert!(!engine.state().enforcement_policy_fenced);

        let mut journal = ok(&mut engine, set(AUTHZ));
        assert!(
            !engine.state().enforcement_policy_fenced,
            "rolling: unfenced"
        );
        let fence = engine
            .apply_command(Command::FenceEnforcementPolicy)
            .expect("the fence is never rejected");
        assert_eq!(fence, vec![Event::EnforcementPolicyFenced { partition: 0 }]);
        assert!(engine.state().enforcement_policy_fenced);
        journal.extend(fence);
        let again = engine
            .apply_command(Command::FenceEnforcementPolicy)
            .expect("the fence is never rejected");
        assert!(again.is_empty(), "one-way: {again:?}");
        assert!(ok(&mut engine, set(BOTH))
            .iter()
            .all(|e| !matches!(e, Event::EnforcementPolicyFenced { .. })));

        let mut replayed = crate::state::State::default();
        for event in &journal {
            crate::state::apply(&mut replayed, event);
        }
        assert!(replayed.enforcement_policy_fenced);
    }

    /// #3597: a single node (inline fence) journals the fence in the same
    /// batch as the first policy record, so its journal never holds an
    /// unfenced policy; a Raft replica (inline off) never fences on its own.
    #[test]
    fn the_inline_fence_rides_the_first_policy_batch() {
        let mut raft = Engine::new();
        let events = ok(&mut raft, set(AUTHZ));
        assert!(!events
            .iter()
            .any(|e| matches!(e, Event::EnforcementPolicyFenced { .. })));

        let mut single = Engine::new();
        single.set_enforcement_policy_fence_inline(true);
        let unrelated = single
            .apply_command(Command::FenceEnforcementPolicy)
            .expect("the fence is never rejected");
        assert!(unrelated.is_empty(), "no policy, no fence: {unrelated:?}");
        let events = ok(&mut single, set(AUTHZ));
        let policy = events
            .iter()
            .position(Event::carries_enforcement_policy)
            .expect("the policy record");
        let fence = events
            .iter()
            .position(|e| matches!(e, Event::EnforcementPolicyFenced { .. }))
            .expect("the fence rides the policy batch");
        assert!(policy < fence, "{events:?}");
        assert!(single.state().enforcement_policy_fenced);
        assert!(ok(&mut single, set(BOTH))
            .iter()
            .all(|e| !matches!(e, Event::EnforcementPolicyFenced { .. })));

        // An already-enforcing partition (upgraded from a build without the
        // fence) is fenced by the next command once inline is on.
        raft.set_enforcement_policy_fence_inline(true);
        let next = raft
            .apply_command(Command::FenceEnforcementPolicy)
            .expect("the fence is never rejected");
        assert_eq!(next, vec![Event::EnforcementPolicyFenced { partition: 0 }]);
    }

    #[test]
    fn the_policy_in_force_is_a_no_op() {
        let mut engine = Engine::new();
        assert!(ok(&mut engine, set(AuthorizationPolicy::default())).is_empty());
        ok(&mut engine, set(AUTHZ));
        assert!(ok(&mut engine, set(AUTHZ)).is_empty());
        assert_eq!(engine.state().identity.enforcement, AUTHZ);
    }

    /// Roll forward only: no flag that is on can be switched off.
    #[test]
    fn disabling_after_enabling_is_refused() {
        let mut engine = Engine::new();
        ok(&mut engine, set(BOTH));
        for downgrade in [AuthorizationPolicy::default(), AUTHZ, TENANT] {
            assert_rejected(
                &mut engine,
                set(downgrade),
                ProblemKind::InvalidState,
                "only rolls forward",
            );
        }
        let mut engine = Engine::new();
        ok(&mut engine, set(AUTHZ));
        // Swapping one flag for the other also disables one.
        assert_rejected(
            &mut engine,
            set(TENANT),
            ProblemKind::InvalidState,
            "only rolls forward",
        );
    }

    /// Every partition folds the policy from its own log; a whole-state
    /// sync carries it as its own record and never rolls it back, in
    /// whichever order the sync and the live copy arrive.
    #[test]
    fn distributed_copies_and_syncs_converge_and_never_roll_back() {
        let mut p0 = Engine::new();
        let copy = ok(&mut p0, set(BOTH));
        let sync: Vec<Event> = p0
            .state()
            .identity
            .sync_records()
            .into_iter()
            .map(|record| Event::IdentityChanged {
                record,
                revision: 0,
            })
            .collect();
        assert_eq!(sync.len(), 2, "sync then the policy record");
        match &sync[0] {
            Event::IdentityChanged {
                record: IdentityRecord::Synced(s),
                ..
            } => assert!(s.enforcement.is_off(), "the sync omits the policy"),
            other => panic!("{other:?}"),
        }
        // Copy then sync.
        let mut p1 = Engine::with_partition(1);
        install(&mut p1, copy.clone());
        install(&mut p1, sync[..1].to_vec());
        assert_eq!(
            p1.state().identity.enforcement,
            BOTH,
            "sync never rolls back"
        );
        // Sync then copy.
        let mut p2 = Engine::with_partition(2);
        install(&mut p2, sync.clone());
        install(&mut p2, copy);
        assert_eq!(replicated(&p2), replicated(&p0));
        assert_eq!(replicated(&p1), replicated(&p0));
    }

    #[test]
    fn commands_and_installs_carrying_the_policy_are_classified() {
        let set_cmd = Command::Identity {
            command: set(AUTHZ),
            local_users_enabled: false,
            stamp_revisions: true,
        };
        assert!(set_cmd.carries_enforcement_policy());
        let guarded_cmd = Command::Identity {
            command: guarded(AUTHZ, &["dept"]),
            local_users_enabled: false,
            stamp_revisions: true,
        };
        assert!(guarded_cmd.carries_enforcement_policy());
        let other = Command::Identity {
            command: user("x"),
            local_users_enabled: false,
            stamp_revisions: true,
        };
        assert!(!other.carries_enforcement_policy());
        let record = |record| Event::IdentityChanged {
            record,
            revision: 0,
        };
        let installs = |events: Vec<Event>| Command::InstallDeployment {
            events,
            stage: Default::default(),
            fragment: None,
        };
        assert!(
            installs(vec![record(IdentityRecord::EnforcementPolicySet(AUTHZ))])
                .carries_enforcement_policy()
        );
        assert!(installs(vec![Event::DeploymentInstallStaged {
            unit: 1,
            seq: 0,
            marked: false,
            records: vec![record(IdentityRecord::EnforcementPolicySet(AUTHZ))],
        }])
        .carries_enforcement_policy());
        let on = crate::identity::IdentityState {
            enforcement: AUTHZ,
            ..Default::default()
        };
        assert!(installs(vec![record(IdentityRecord::Synced(Box::new(on)))])
            .carries_enforcement_policy());
        assert!(
            !installs(vec![record(IdentityRecord::Synced(Box::default()))])
                .carries_enforcement_policy()
        );
        assert!(!installs(vec![record(IdentityRecord::Initialized)]).carries_enforcement_policy());
    }
}

/// #2803 review: a partition that missed a membership removal (revision 9)
/// but already installed an unrelated later change (revision 10) is still
/// repaired by the older (revision-9) seed, and the newer change survives.
#[test]
fn an_older_sync_still_repairs_a_missed_change_and_keeps_newer_ones() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    install_on(
        &mut p1,
        ok(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    install_on(&mut p1, ok(&mut p0, group("eng")));
    let m = member(MembershipTarget::Group, "eng", EntityType::User, "alice");
    install_on(&mut p1, ok(&mut p0, IdentityCommand::AddMember(m.clone())));
    // p1 misses the removal...
    let _missed = ok(&mut p0, IdentityCommand::RemoveMember(m.clone()));
    let seed = sync_of(&p0);
    // ...then receives a later, unrelated change before the seed.
    install_on(&mut p1, ok(&mut p0, group("ops")));
    install_on(&mut p1, seed);
    assert!(!p1.state().identity.memberships.contains(&m));
    assert!(p1.state().identity.groups.contains_key("ops"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review: membership revision keys are unambiguous for ids holding
/// the key separator, so one membership's newer change never suppresses
/// another's delayed delta.
#[test]
fn membership_revision_keys_do_not_collide_on_separator_ids() {
    let a = member(
        MembershipTarget::Group,
        "x\u{0}User\u{0}y",
        EntityType::User,
        "z",
    );
    let b = member(
        MembershipTarget::Group,
        "x",
        EntityType::User,
        "y\u{0}User\u{0}z",
    );
    assert_ne!(
        IdentityRecord::MemberAdded(a).entity_key(),
        IdentityRecord::MemberAdded(b).entity_key()
    );
}

/// #2803 review: a command the proposer did not mark for stamping (a peer
/// predates revisions) emits unstamped records, exactly as before, so every
/// replica of a mixed-version group emits the same events.
#[test]
fn an_unstamped_identity_command_emits_revision_zero() {
    let mut p0 = Engine::new();
    let events = p0
        .apply_command(Command::Identity {
            command: user("bob"),
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted");
    assert!(!events.is_empty());
    for e in &events {
        assert!(
            matches!(e, Event::IdentityChanged { revision: 0, .. }),
            "{e:?}"
        );
        assert!(!e.carries_identity_revision());
    }
    assert_eq!(p0.state().identity.revision, 0);
    assert!(!Command::Identity {
        command: user("x"),
        local_users_enabled: false,
        stamp_revisions: false,
    }
    .carries_identity_revision());
    let stamped = ok(&mut p0, user("carol"));
    assert!(stamped.iter().all(Event::carries_identity_revision));
}

/// #2803 review: a revision-0 seed captured before the first stamped change,
/// retried after a stamped deletion, neither restores the deleted user nor
/// erases its revision tombstone.
#[test]
fn a_zero_revision_seed_does_not_resurrect_a_stamped_deletion() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    install_on(&mut p1, unstamped(&mut p0, user("bob")));
    let seed = sync_of(&p0);
    assert_eq!(p0.state().identity.revision, 0);
    install_on(
        &mut p1,
        ok(
            &mut p0,
            IdentityCommand::DeleteUser {
                username: "bob".into(),
            },
        ),
    );
    let tombstones = p1.state().identity.entity_revisions.clone();
    assert!(!tombstones.is_empty());
    install_on(&mut p1, seed);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert_eq!(p1.state().identity.entity_revisions, tombstones);
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review: a revision-0 seed captured before an unstamped deletion,
/// delivered after a newer full sync installed the authoritative state,
/// does not resurrect the deleted (never-stamped) user: the full sync sets
/// a baseline watermark that an older sync cannot rewind for unstamped
/// entities.
#[test]
fn an_older_seed_does_not_rewind_unstamped_entities_behind_a_newer_full_sync() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    unstamped(&mut p0, IdentityCommand::Initialize(init_config()));
    unstamped(&mut p0, user("bob"));
    let old_seed = sync_of(&p0);
    unstamped(
        &mut p0,
        IdentityCommand::DeleteUser {
            username: "bob".into(),
        },
    );
    ok(&mut p0, group("eng"));
    assert_eq!(p0.state().identity.revision, 1);
    install_on(&mut p1, sync_of(&p0));
    install_on(&mut p1, old_seed);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert!(p1.state().identity.groups.contains_key("eng"));
    assert_eq!(p1.state().identity.users, p0.state().identity.users);
}

/// The replicated identity content of `engine` (#2803).
fn replicated(engine: &Engine) -> crate::identity::IdentityState {
    engine.state().identity.replicated()
}

/// #2803 review: merging an older full sync repairs unstamped entities, so it
/// must advance the baseline watermark too. Otherwise, after a revision-2
/// delta, then a revision-1 sync without an unstamped-deleted user, a retried
/// revision-0 seed holding that user would resurrect them.
#[test]
fn a_merged_older_sync_advances_the_unstamped_baseline() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    install_on(&mut p1, unstamped(&mut p0, user("bob")));
    let seed0 = sync_of(&p0);
    unstamped(
        &mut p0,
        IdentityCommand::DeleteUser {
            username: "bob".into(),
        },
    );
    ok(&mut p0, group("eng"));
    let sync1 = sync_of(&p0);
    let delta2 = ok(&mut p0, group("ops"));
    assert_eq!(p0.state().identity.revision, 2);
    install_on(&mut p1, delta2);
    install_on(&mut p1, sync1);
    assert!(!p1.state().identity.users.contains_key("bob"));
    install_on(&mut p1, seed0);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review: a delayed revision-0 delta is checked against the full-sync
/// baseline too. After Bob is created and deleted unstamped, a revision-1
/// full sync leaves him absent with no entity revision; a late unstamped
/// `UserCreated(bob)` must not restore him (nor his old password).
#[test]
fn a_delayed_unstamped_delta_does_not_rewind_behind_a_full_sync() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    unstamped(&mut p0, IdentityCommand::Initialize(init_config()));
    let create_bob = unstamped(&mut p0, user("bob"));
    unstamped(
        &mut p0,
        IdentityCommand::DeleteUser {
            username: "bob".into(),
        },
    );
    ok(&mut p0, group("eng"));
    install_on(&mut p1, sync_of(&p0));
    install_on(&mut p1, create_bob);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review: without any full sync, a receiver that applied Bob's
/// unstamped create and delete and then a stamped revision-1 delta treats
/// its legacy state as the baseline, so a captured revision-0 seed cannot
/// resurrect Bob.
#[test]
fn a_zero_revision_seed_does_not_resurrect_an_unstamped_deletion_after_activation() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    install_on(&mut p1, unstamped(&mut p0, user("bob")));
    let seed = sync_of(&p0);
    install_on(
        &mut p1,
        unstamped(
            &mut p0,
            IdentityCommand::DeleteUser {
                username: "bob".into(),
            },
        ),
    );
    install_on(&mut p1, ok(&mut p0, group("eng")));
    install_on(&mut p1, seed);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review (fail closed, decision A): with no full sync, a replica that
/// applied Bob's unstamped create and delete and then a stamped change must
/// reject a delayed revision-0 `UserCreated(bob)`: once it has stamped
/// history, a revision-0 create for an entity absent locally is refused
/// rather than restoring Bob's old password.
#[test]
fn a_delayed_unstamped_create_is_rejected_after_activation_without_a_full_sync() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    let create_bob = unstamped(&mut p0, user("bob"));
    install_on(&mut p1, create_bob.clone());
    install_on(
        &mut p1,
        unstamped(
            &mut p0,
            IdentityCommand::DeleteUser {
                username: "bob".into(),
            },
        ),
    );
    install_on(&mut p1, ok(&mut p0, group("eng")));
    install_on(&mut p1, create_bob);
    assert!(!p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review (fail closed, decision C): Bob exists on the replica. His
/// unstamped create (hash A) and unstamped update (hash B) apply, then an
/// unrelated stamped change lands with no full sync. A delayed revision-0
/// create or update carrying hash A must not restore the old password: every
/// revision-0 upsert is rejected after activation, present entity or not.
#[test]
fn a_delayed_unstamped_upsert_of_an_existing_entity_is_rejected_after_activation() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    let set_hash = |hash: &str| IdentityCommand::UpdateUser {
        username: "bob".into(),
        name: None,
        email: None,
        password_hash: Some(hash.into()),
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    let create_bob = unstamped(&mut p0, user("bob"));
    install_on(&mut p1, create_bob.clone());
    let update_a = unstamped(&mut p0, set_hash("hash-a"));
    install_on(&mut p1, update_a.clone());
    install_on(&mut p1, unstamped(&mut p0, set_hash("hash-b")));
    install_on(&mut p1, ok(&mut p0, group("eng")));
    install_on(&mut p1, create_bob);
    install_on(&mut p1, update_a);
    assert_eq!(
        p1.state()
            .identity
            .users
            .get("bob")
            .map(|u| u.password_hash.as_str()),
        Some("hash-b")
    );
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review: Bob is created, deleted and re-created unstamped; then an
/// unrelated stamped change lands. A delayed revision-0 `UserDeleted(bob)`
/// must not delete the re-created account (and a delayed re-applied create
/// must not change anything either): every unstamped entity delta, removals
/// included, is rejected after activation.
#[test]
fn a_delayed_unstamped_delete_is_rejected_after_activation() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    install_on(&mut p1, unstamped(&mut p0, user("bob")));
    let delete_bob = unstamped(
        &mut p0,
        IdentityCommand::DeleteUser {
            username: "bob".into(),
        },
    );
    install_on(&mut p1, delete_bob.clone());
    install_on(&mut p1, unstamped(&mut p0, user("bob")));
    install_on(&mut p1, ok(&mut p0, group("eng")));
    install_on(&mut p1, delete_bob);
    assert!(p1.state().identity.users.contains_key("bob"));
    assert_eq!(replicated(&p1), replicated(&p0));
}

/// #2803 review (fail closed, decision A): a replica that MISSED Bob's
/// unstamped create, then saw a stamped change, cannot tell a missed legacy
/// create from a deleted one. A revision-0 seed holding Bob is therefore not
/// allowed to add him (no resurrection), and the seed is reported as NOT
/// applied completely: only an explicit full sync repairs the missed create.
#[test]
fn a_zero_revision_seed_is_not_complete_for_an_entity_absent_after_activation() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    let _missed = unstamped(&mut p0, user("bob"));
    let seed_state = p0.state().identity.clone();
    install_on(&mut p1, ok(&mut p0, group("eng")));
    let mut probe = p1.state().identity.clone();
    let applied = probe.apply(
        &crate::identity::IdentityRecord::Synced(Box::new(seed_state)),
        0,
    );
    assert!(
        !applied,
        "a seed that skipped an absent entity is not complete"
    );
    assert!(!probe.users.contains_key("bob"));
    // The explicit full sync (stamped, current) repairs the missed create.
    install_on(&mut p1, sync_of(&p0));
    assert!(p1.state().identity.users.contains_key("bob"));
}

/// #2803 review: identity revisions are a one-way snapshot fence. Once a
/// stamped change lands, the snapshot is written at the current format, which
/// a pre-#2803 reader refuses as `FormatMismatch` instead of silently
/// dropping `revision` / `entity_revisions` (the only copy once the stamped
/// log entries are compacted). An unstamped state keeps the earlier format,
/// and the fence survives a snapshot-only restore.
#[test]
fn identity_revisions_fence_the_snapshot_format() {
    let mut unstamped = Engine::new();
    unstamped
        .apply_command(Command::Identity {
            command: IdentityCommand::Initialize(init_config()),
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted");
    assert!(!unstamped.state().identity_revision_required());
    assert!(unstamped.state().snapshot_format_version() < crate::SNAPSHOT_FORMAT_VERSION);

    let mut stamped = Engine::new();
    ok(&mut stamped, IdentityCommand::Initialize(init_config()));
    ok(&mut stamped, group("eng"));
    assert!(stamped.state().identity_revision_required());
    assert_eq!(
        stamped.state().snapshot_format_version(),
        crate::PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION
    );
    const {
        assert!(
            crate::PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION
                > crate::PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION
        )
    };
    #[cfg(feature = "serde")]
    {
        let restored = Engine::from_snapshot(stamped.snapshot());
        assert_eq!(
            restored.state().snapshot_format_version(),
            crate::PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION
        );
    }
}

/// #3053: an install carrying a revision-0 seed that merged incompletely
/// (it refused a legacy entity the replica missed) reports it in its
/// receipt, so a peer never acknowledges it as delivered. Re-installing
/// the same events (stale-record replay) never fails, and a fresher
/// capture of partition 0 completes the delivery.
#[test]
fn an_incomplete_seed_merge_is_reported_in_the_install_receipt() {
    let mut p0 = Engine::new();
    let mut p1 = Engine::with_partition(1);
    let unstamped = |p0: &mut Engine, command| {
        p0.apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: false,
        })
        .expect("accepted")
    };
    install_on(
        &mut p1,
        unstamped(&mut p0, IdentityCommand::Initialize(init_config())),
    );
    let _missed = unstamped(&mut p0, user("bob"));
    // The startup seed is captured here, before the first stamped change.
    let captured = sync_of(&p0);
    install_on(&mut p1, ok(&mut p0, group("eng")));

    let receipt = p1.install_deployment_receipt(&captured);
    assert!(
        receipt.identity_sync_incomplete,
        "a seed that refused Bob must not read as delivered"
    );
    assert!(!p1.state().identity.users.contains_key("bob"));

    // A stale stamped delta replayed again is skipped, not incomplete.
    let stamped = ok(&mut p0, group("ops"));
    assert!(
        !p1.install_deployment_receipt(&stamped)
            .identity_sync_incomplete
    );
    assert!(
        !p1.install_deployment_receipt(&stamped)
            .identity_sync_incomplete
    );

    // A refreshed capture (stamped with p0's current revision) completes it.
    let refreshed = sync_of(&p0);
    let receipt = p1.install_deployment_receipt(&refreshed);
    assert!(!receipt.identity_sync_incomplete);
    assert!(p1.state().identity.users.contains_key("bob"));
}
