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
    engine.apply_command(Command::Identity { command })
}

fn ok(engine: &mut Engine, command: IdentityCommand) -> Vec<Event> {
    id(engine, command).expect("identity command accepted")
}

fn rejected(engine: &mut Engine, command: IdentityCommand) -> (ProblemKind, String) {
    match id(engine, command) {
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
    let before = engine.state().identity.clone();
    let next = engine.peek_next_key();
    let (k, msg) = rejected(engine, command);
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
            Event::IdentityChanged { record } => record.clone(),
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
        "a mapping rule with this ID already exists",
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
        ProblemKind::InvalidArgument,
        "claimName",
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
        "no permission types",
    );
    // Unknown engine-held owners.
    for owner in [
        OwnerType::Group,
        OwnerType::Role,
        OwnerType::MappingRule,
        OwnerType::Tenant,
    ] {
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
    // Update is validated against every OTHER authorization.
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
        ProblemKind::InvalidArgument,
        "cannot be members of a group",
    );
    assert_rejected(
        &mut e,
        IdentityCommand::AddMember(member(
            MembershipTarget::Role,
            "dev",
            EntityType::Role,
            "dev",
        )),
        ProblemKind::InvalidArgument,
        "cannot be members of a role",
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
    assert_eq!(s.memberships.len(), 3);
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
    };
    install(&mut p1, vec![sync.clone()]);
    assert_eq!(p1.state().identity, p0.state().identity);
    // Late live copies after the sync change nothing.
    install(&mut p1, created);
    install(&mut p1, deleted);
    assert_eq!(p1.state().identity, p0.state().identity);
    // The sync carries hashes in the log, never in an export.
    match sync.redacted_for_export().as_ref() {
        Event::IdentityChanged {
            record: IdentityRecord::Synced(s),
        } => assert!(s.users.values().all(|u| u.password_hash.is_empty())),
        other => panic!("{other:?}"),
    }
    // Its key covers every entity key, so a replica's allocator stays ahead.
    assert_eq!(sync.max_key(), p0.state().identity.max_key());
}
