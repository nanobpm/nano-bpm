//! The engine authorization check (#2703): Camunda semantics, rejection
//! messages, the default task-worker role end to end, and the kernel path's
//! equivalence with a string-level reference.
use proptest::prelude::*;

use super::*;
use crate::identity::{Authorization, IdentityCommand, IdentityRecord, MappingRule, Membership};

const ENABLED: AuthorizationPolicy = AuthorizationPolicy {
    authorizations_enabled: true,
    multi_tenancy_checks_enabled: false,
};
const DISABLED: AuthorizationPolicy = AuthorizationPolicy {
    authorizations_enabled: false,
    multi_tenancy_checks_enabled: false,
};
const TENANTS: AuthorizationPolicy = AuthorizationPolicy {
    authorizations_enabled: true,
    multi_tenancy_checks_enabled: true,
};

fn run(state: &mut IdentityState, cmd: IdentityCommand) {
    let mut next = state.max_key() + 1;
    let records = state
        .decide(&cmd, false, &mut || {
            next += 1;
            next
        })
        .expect("identity command accepted");
    for r in &records {
        state.apply(r, 0);
    }
}

fn member(target: MembershipTarget, target_id: &str, entity: EntityType, id: &str) -> Membership {
    Membership {
        target,
        target_id: target_id.into(),
        entity_type: entity,
        entity_id: id.into(),
    }
}

fn grant(
    state: &mut IdentityState,
    owner_type: OwnerType,
    owner: &str,
    rt: AuthorizationResourceType,
    resource: ResourceMatcher,
    perms: &[PermissionType],
) {
    run(
        state,
        IdentityCommand::CreateAuthorization(crate::identity::AuthorizationSpec {
            owner_type,
            owner_id: owner.into(),
            resource_type: rt,
            resource,
            permissions: perms.iter().copied().collect(),
        }),
    );
}

fn initialized() -> IdentityState {
    let mut s = IdentityState::default();
    run(
        &mut s,
        IdentityCommand::Initialize(crate::identity::IdentityInitialization::default()),
    );
    s
}

fn create_pi(id: &str) -> RequiredAuthorization {
    RequiredAuthorization::new(
        AuthorizationResourceType::ProcessDefinition,
        PermissionType::CreateProcessInstance,
        id,
    )
}

#[test]
fn disabled_authorizations_keep_todays_behaviour() {
    let s = IdentityState::default();
    let alice = CallerClaims::user("basic:alice");
    for caller in [
        CommandCaller::Internal,
        CommandCaller::Client(None),
        CommandCaller::Client(Some(&alice)),
    ] {
        assert_eq!(check(&s, &DISABLED, caller, &create_pi("p"), None), Ok(()));
    }
}

#[test]
fn skip_logic_and_no_principal() {
    let s = IdentityState::default();
    assert_eq!(
        check(&s, &ENABLED, CommandCaller::Internal, &create_pi("p"), None),
        Ok(())
    );
    let anon = CallerClaims {
        authorized_anonymous_user: true,
        ..CallerClaims::default()
    };
    assert_eq!(
        check(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&anon)),
            &create_pi("p"),
            None
        ),
        Ok(())
    );
    let err = check(
        &s,
        &ENABLED,
        CommandCaller::Client(None),
        &create_pi("p"),
        None,
    )
    .unwrap_err();
    assert_eq!(err, AuthorizationRejection::no_principal());
    assert_eq!(
        err.message,
        "No authenticated user or client could be determined for the request."
    );
    let nobody = CallerClaims::default();
    assert_eq!(
        check(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&nobody)),
            &create_pi("p"),
            None
        ),
        Err(AuthorizationRejection::no_principal())
    );
}

#[test]
fn permission_messages_are_camundas() {
    let s = IdentityState::default();
    let alice = CallerClaims::user("basic:alice");
    let err = check(
        &s,
        &ENABLED,
        CommandCaller::Client(Some(&alice)),
        &create_pi("order"),
        None,
    )
    .unwrap_err();
    assert_eq!(err.kind, AuthorizationRejectionType::Forbidden);
    assert_eq!(
        err.message,
        "Insufficient permissions to perform operation 'CREATE_PROCESS_INSTANCE' on resource \
         'PROCESS_DEFINITION', required resource identifiers are one of '[*, order]'"
    );
    let any =
        RequiredAuthorization::any(AuthorizationResourceType::Message, PermissionType::Create);
    assert_eq!(
        check(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&alice)),
            &any,
            None
        )
        .unwrap_err()
        .message,
        "Insufficient permissions to perform operation 'CREATE' on resource 'MESSAGE'"
    );
}

#[test]
fn wildcard_and_specific_id() {
    let mut s = initialized();
    grant(
        &mut s,
        OwnerType::User,
        "basic:alice",
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("order".into()),
        &[PermissionType::CreateProcessInstance],
    );
    grant(
        &mut s,
        OwnerType::Client,
        "static:ci",
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Any,
        &[PermissionType::CreateProcessInstance],
    );
    let alice = CallerClaims::user("basic:alice");
    let ci = CallerClaims::client("static:ci");
    let c = |cl| CommandCaller::Client(Some(cl));
    assert_eq!(
        check(&s, &ENABLED, c(&alice), &create_pi("order"), None),
        Ok(())
    );
    assert!(check(&s, &ENABLED, c(&alice), &create_pi("invoice"), None).is_err());
    assert_eq!(
        check(&s, &ENABLED, c(&ci), &create_pi("invoice"), None),
        Ok(())
    );
    // A USER grant does not match a CLIENT with the same id, and vice versa.
    let alice_client = CallerClaims::client("basic:alice");
    assert!(check(&s, &ENABLED, c(&alice_client), &create_pi("order"), None).is_err());
    let ci_user = CallerClaims::user("static:ci");
    assert!(check(&s, &ENABLED, c(&ci_user), &create_pi("x"), None).is_err());
}

#[test]
fn groups_roles_and_mapping_rules_resolve_like_membership_state_adapter() {
    let mut s = initialized();
    for (cmd, id) in [("group", "eng"), ("role", "deployer")] {
        let c = if cmd == "group" {
            IdentityCommand::CreateGroup {
                group_id: id.into(),
                name: id.into(),
                description: String::new(),
            }
        } else {
            IdentityCommand::CreateRole {
                role_id: id.into(),
                name: id.into(),
                description: String::new(),
            }
        };
        run(&mut s, c);
    }
    run(
        &mut s,
        IdentityCommand::CreateMappingRule {
            mapping_rule_id: "corp".into(),
            name: "corp".into(),
            claim_name: "department".into(),
            claim_value: "ops".into(),
        },
    );
    run(
        &mut s,
        IdentityCommand::AddMember(member(
            MembershipTarget::Role,
            "deployer",
            EntityType::Group,
            "eng",
        )),
    );
    run(
        &mut s,
        IdentityCommand::AddMember(member(
            MembershipTarget::Group,
            "eng",
            EntityType::MappingRule,
            "corp",
        )),
    );
    grant(
        &mut s,
        OwnerType::Role,
        "deployer",
        AuthorizationResourceType::Resource,
        ResourceMatcher::Any,
        &[PermissionType::Create],
    );
    let deploy =
        RequiredAuthorization::any(AuthorizationResourceType::Resource, PermissionType::Create);

    // Through a mapping rule -> group -> role.
    let mut bob = CallerClaims::user("oidc:corp:bob");
    bob.user_token_claims
        .insert("department".into(), "[\"sales\",\"ops\"]".into());
    let r = resolve_caller(&s, &bob).expect("principal");
    assert!(r.mapping_rules.contains("corp"));
    assert!(r.groups.contains("eng"));
    assert!(r.roles.contains("deployer"));
    assert_eq!(
        check(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&bob)),
            &deploy,
            None
        ),
        Ok(())
    );

    // A groups claim replaces membership-derived groups (OIDC mode).
    bob.user_groups_claims = vec!["other".into()];
    assert!(check(
        &s,
        &ENABLED,
        CommandCaller::Client(Some(&bob)),
        &deploy,
        None
    )
    .is_err());
    bob.user_groups_claims = vec!["eng".into()];
    assert_eq!(
        check(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&bob)),
            &deploy,
            None
        ),
        Ok(())
    );

    // #2829: an explicit empty groups claim is present, so it does not fall
    // back to the mapping-rule group (Camunda's `instanceof List`).
    bob.user_groups_claims = Vec::new();
    bob.user_groups_claim_present = true;
    let r = resolve_caller(&s, &bob).expect("principal");
    assert!(r.groups.is_empty(), "explicit [] keeps no group: {r:?}");
    assert!(check(
        &s,
        &ENABLED,
        CommandCaller::Client(Some(&bob)),
        &deploy,
        None
    )
    .is_err());
    // An absent claim falls back to stored memberships.
    bob.user_groups_claim_present = false;
    let r = resolve_caller(&s, &bob).expect("principal");
    assert!(r.groups.contains("eng"));

    // Direct group membership of a client.
    run(
        &mut s,
        IdentityCommand::AddMember(member(
            MembershipTarget::Group,
            "eng",
            EntityType::Client,
            "static:ci",
        )),
    );
    let ci = CallerClaims::client("static:ci");
    assert_eq!(
        check(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&ci)),
            &deploy,
            None
        ),
        Ok(())
    );
}

#[test]
fn claim_matching() {
    assert!(claim_matches("\"ops\"", "ops"));
    assert!(claim_matches(" [\"a\", \"ops\"] ", "ops"));
    assert!(claim_matches("[\"a,b\", \"o\\\"ps\"]", "o\"ps"));
    assert!(!claim_matches("[\"a,b\"]", "a"));
    assert!(claim_matches("42", "42"));
    assert!(claim_matches("true", "true"));
    assert!(!claim_matches("\"opsx\"", "ops"));
    assert!(!claim_matches("[]", "ops"));
    // Surrogate pairs decode like the literal UTF-8 (both encodings match).
    assert!(claim_matches("\"\\uD83D\\uDE00\"", "\u{1F600}"));
    assert!(claim_matches("\"\u{1F600}\"", "\u{1F600}"));
    assert!(claim_matches("[\"x\", \"\\ud83d\\ude00\"]", "\u{1F600}"));
    // Lone or mismatched surrogates and short escapes are malformed.
    assert!(!claim_matches("\"\\uD83D\"", "\u{FFFD}"));
    assert!(!claim_matches("\"\\uD83Dx\"", "x"));
    assert!(!claim_matches("\"\\uD83D\\u0041\"", "A"));
    assert!(!claim_matches("\"\\uDE00\"", "\u{FFFD}"));
    assert!(!claim_matches("\"\\u41\"", "A"));
}

#[test]
fn tenant_check_after_permission_with_per_command_rejection() {
    let mut s = initialized();
    run(
        &mut s,
        IdentityCommand::CreateTenant {
            tenant_id: "acme".into(),
            name: "Acme".into(),
            description: String::new(),
        },
    );
    let alice = CallerClaims::user("basic:alice");
    let c = CommandCaller::Client(Some(&alice));
    let hide = TenantRequirement {
        tenant_id: "acme".into(),
        rejection: AuthorizationRejection::not_found("no such task"),
    };
    // Permission first: no grant -> FORBIDDEN, never the tenant rejection.
    assert_eq!(
        check(&s, &TENANTS, c, &create_pi("p"), Some(&hide))
            .unwrap_err()
            .kind,
        AuthorizationRejectionType::Forbidden
    );
    grant(
        &mut s,
        OwnerType::User,
        "basic:alice",
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Any,
        &[PermissionType::CreateProcessInstance],
    );
    assert_eq!(
        check(&s, &TENANTS, c, &create_pi("p"), Some(&hide)),
        Err(AuthorizationRejection::not_found("no such task"))
    );
    // Tenant checks off: passes.
    assert_eq!(check(&s, &ENABLED, c, &create_pi("p"), Some(&hide)), Ok(()));
    let forbid = TenantRequirement {
        tenant_id: "acme".into(),
        rejection: AuthorizationRejection::tenant_forbidden("acme"),
    };
    assert_eq!(
        check(&s, &TENANTS, c, &create_pi("p"), Some(&forbid))
            .unwrap_err()
            .message,
        "Expected to access tenant 'acme', but the principal is not authorized."
    );
    // Assigned through a role.
    run(
        &mut s,
        IdentityCommand::AddMember(member(
            MembershipTarget::Role,
            "rpa",
            EntityType::User,
            "basic:alice",
        )),
    );
    run(
        &mut s,
        IdentityCommand::AddMember(member(
            MembershipTarget::Tenant,
            "acme",
            EntityType::Role,
            "rpa",
        )),
    );
    assert_eq!(check(&s, &TENANTS, c, &create_pi("p"), Some(&hide)), Ok(()));
    assert_eq!(check_tenant(&s, &TENANTS, c, &hide), Ok(()));
    assert_eq!(
        check_tenant(&s, &TENANTS, CommandCaller::Client(None), &hide),
        Ok(())
    );
}

fn task<'a>(
    assignee: Option<&'a str>,
    users: &'a [String],
    groups: &'a [String],
) -> UserTaskTarget<'a> {
    UserTaskTarget {
        user_task_key: 2251799813685249,
        bpmn_process_id: "order",
        assignee,
        candidate_users: users,
        candidate_groups: groups,
    }
}

const COMPLETE: [UserTaskAlt; 2] = [
    UserTaskAlt::ProcessDefinition(PermissionType::CompleteUserTask),
    UserTaskAlt::UserTask(PermissionType::Complete, TaskProperties::All),
];

#[test]
fn default_task_worker_role_works_end_to_end() {
    let mut s = initialized();
    run(
        &mut s,
        IdentityCommand::AddMember(member(
            MembershipTarget::Role,
            crate::identity::TASK_WORKER_ROLE_ID,
            EntityType::User,
            "basic:alice",
        )),
    );
    let alice = CallerClaims::user("basic:alice");
    let c = CommandCaller::Client(Some(&alice));
    let none: [String; 0] = [];
    let users = ["basic:alice".to_string()];
    let groups = ["eng".to_string()];
    // Assignee.
    assert_eq!(
        check_user_task(
            &s,
            &ENABLED,
            c,
            &task(Some("basic:alice"), &none, &none),
            &COMPLETE
        ),
        Ok(())
    );
    // Candidate user, claim.
    let claim = [
        UserTaskAlt::ProcessDefinition(PermissionType::ClaimUserTask),
        UserTaskAlt::UserTask(PermissionType::Claim, TaskProperties::All),
    ];
    assert_eq!(
        check_user_task(&s, &ENABLED, c, &task(None, &users, &none), &claim),
        Ok(())
    );
    // Candidate group, through the groups claim.
    let mut alice_eng = alice.clone();
    alice_eng.user_groups_claims = groups.to_vec();
    assert_eq!(
        check_user_task(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&alice_eng)),
            &task(None, &none, &groups),
            &claim
        ),
        Ok(())
    );
    // Someone else's task: both alternatives fail, reasons joined.
    let err = check_user_task(
        &s,
        &ENABLED,
        c,
        &task(Some("basic:bob"), &none, &groups),
        &COMPLETE,
    )
    .unwrap_err();
    assert_eq!(err.kind, AuthorizationRejectionType::Forbidden);
    assert_eq!(
        err.message,
        "Insufficient permissions to perform operation 'COMPLETE_USER_TASK' on resource \
         'PROCESS_DEFINITION', required resource identifiers are one of '[*, order]'; and \
         Insufficient permissions to perform operation 'COMPLETE' on resource 'USER_TASK', \
         required resource identifiers are one of '[*, 2251799813685249]' or resource must \
         match property constraints '[assignee, candidateGroups]'"
    );
    // ASSIGNEE_ONLY ignores candidate grants.
    let unassign = [UserTaskAlt::UserTask(
        PermissionType::Claim,
        TaskProperties::AssigneeOnly,
    )];
    assert!(check_user_task(&s, &ENABLED, c, &task(None, &users, &none), &unassign).is_err());
    assert_eq!(
        check_user_task(
            &s,
            &ENABLED,
            c,
            &task(Some("basic:alice"), &none, &none),
            &unassign
        ),
        Ok(())
    );
    // A process-definition grant alone suffices.
    grant(
        &mut s,
        OwnerType::User,
        "basic:bob",
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("order".into()),
        &[PermissionType::CompleteUserTask],
    );
    let bob = CallerClaims::user("basic:bob");
    assert_eq!(
        check_user_task(
            &s,
            &ENABLED,
            CommandCaller::Client(Some(&bob)),
            &task(None, &none, &none),
            &COMPLETE
        ),
        Ok(())
    );
    // Disabled: everything passes, no caller needed.
    assert_eq!(
        check_user_task(
            &s,
            &DISABLED,
            CommandCaller::Client(None),
            &task(None, &none, &none),
            &COMPLETE
        ),
        Ok(())
    );
    assert_eq!(
        check_user_task(
            &s,
            &ENABLED,
            CommandCaller::Client(None),
            &task(None, &none, &none),
            &COMPLETE
        ),
        Err(AuthorizationRejection::no_principal())
    );
}

// ---- equivalence of the kernel path with a string-level reference ----

/// The check written directly over strings and sets, without the kernel.
fn reference(
    s: &IdentityState,
    policy: &AuthorizationPolicy,
    claims: Option<&CallerClaims>,
    required: &RequiredAuthorization,
    tenant: Option<&str>,
) -> Result<(), AuthorizationRejection> {
    let Some(claims) = claims else {
        return if policy.authorizations_enabled {
            Err(AuthorizationRejection::no_principal())
        } else {
            Ok(())
        };
    };
    if claims.authorized_anonymous_user {
        return Ok(());
    }
    let Some(r) = resolve_caller(s, claims) else {
        return if policy.authorizations_enabled {
            Err(AuthorizationRejection::no_principal())
        } else {
            Ok(())
        };
    };
    if policy.authorizations_enabled {
        let ok = s.authorizations.values().any(|a: &Authorization| {
            r.owns(a.owner_type, &a.owner_id)
                && a.resource_type == required.resource_type
                && a.permissions.contains(&required.permission)
                && match &a.resource {
                    ResourceMatcher::Any => true,
                    ResourceMatcher::Id(id) => required.resource_id.as_deref() == Some(id),
                    ResourceMatcher::Property(_) => false,
                }
        });
        if !ok {
            // Permission before tenant (Camunda's `CslAuthorizationCheck`
            // before `CslTenantCheck`, #2831): a principal without a grant is
            // `FORBIDDEN` even when it is also outside the tenant.
            return Err(AuthorizationRejection::permission(required));
        }
    }
    match tenant {
        Some(t) if policy.multi_tenancy_checks_enabled && !r.tenants.contains(t) => {
            Err(AuthorizationRejection::tenant_forbidden(t))
        }
        _ => Ok(()),
    }
}

const IDS: [&str; 3] = ["a", "b", "c"];
const RTS: [AuthorizationResourceType; 2] = [
    AuthorizationResourceType::ProcessDefinition,
    AuthorizationResourceType::Resource,
];
const PERMS: [PermissionType; 2] = [PermissionType::CreateProcessInstance, PermissionType::Read];

fn arb_state() -> impl Strategy<Value = IdentityState> {
    let auth = (0usize..6, 0usize..3, 0usize..2, 0usize..4, 1u8..4);
    let mem = (0usize..3, 0usize..3, 0usize..4, 0usize..3);
    (
        prop::collection::vec(auth, 0..6),
        prop::collection::vec(mem, 0..8),
    )
        .prop_map(|(auths, mems)| {
            let mut s = IdentityState::default();
            s.mapping_rules.insert(
                "a".into(),
                MappingRule {
                    key: 1,
                    mapping_rule_id: "a".into(),
                    name: String::new(),
                    claim_name: "dept".into(),
                    claim_value: "ops".into(),
                },
            );
            for (k, (ot, id, rt, res, perms)) in auths.into_iter().enumerate() {
                let owner_type = [
                    OwnerType::User,
                    OwnerType::Client,
                    OwnerType::Group,
                    OwnerType::Role,
                    OwnerType::MappingRule,
                    OwnerType::Tenant,
                ][ot];
                let resource = match res {
                    0 => ResourceMatcher::Any,
                    3 => ResourceMatcher::Property(PROP_ASSIGNEE.into()),
                    i => ResourceMatcher::Id(IDS[i].into()),
                };
                let permissions = PERMS
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| perms & (1 << i) != 0)
                    .map(|(_, p)| *p)
                    .collect();
                let key = k as u64 + 10;
                s.authorizations.insert(
                    key,
                    Authorization {
                        key,
                        owner_type,
                        owner_id: IDS[id].into(),
                        resource_type: RTS[rt],
                        resource,
                        permissions,
                    },
                );
            }
            for (t, tid, e, eid) in mems {
                let target = [
                    MembershipTarget::Group,
                    MembershipTarget::Role,
                    MembershipTarget::Tenant,
                ][t];
                let entity = [
                    EntityType::User,
                    EntityType::Client,
                    EntityType::Group,
                    EntityType::MappingRule,
                ][e];
                s.apply(
                    &IdentityRecord::MemberAdded(member(target, IDS[tid], entity, IDS[eid])),
                    0,
                );
            }
            s
        })
}

fn arb_claims() -> impl Strategy<Value = Option<CallerClaims>> {
    prop::option::of((
        0usize..4,
        0usize..3,
        any::<bool>(),
        prop::option::of(0usize..3),
    ))
    .prop_map(|o| {
        o.map(|(kind, id, dept, groups)| {
            let mut c = match kind {
                0 => CallerClaims::user(IDS[id]),
                1 => CallerClaims::client(IDS[id]),
                2 => CallerClaims {
                    authorized_anonymous_user: true,
                    ..CallerClaims::default()
                },
                _ => CallerClaims::default(),
            };
            if dept {
                c.user_token_claims.insert("dept".into(), "\"ops\"".into());
            }
            if let Some(g) = groups {
                c.user_groups_claims = vec![IDS[g].into()];
            }
            c
        })
    })
}

proptest! {
    /// The collector + kernel path decides exactly as the string-level
    /// reference, over every policy, caller shape and small identity state.
    #[test]
    fn kernel_path_matches_reference(
        s in arb_state(),
        claims in arb_claims(),
        rt in 0usize..2,
        perm in 0usize..2,
        id in prop::option::of(0usize..3),
        tenant in prop::option::of(0usize..3),
        enabled in any::<bool>(),
        mt in any::<bool>(),
    ) {
        let policy = AuthorizationPolicy {
            authorizations_enabled: enabled,
            multi_tenancy_checks_enabled: mt,
        };
        let required = RequiredAuthorization {
            resource_type: RTS[rt],
            permission: PERMS[perm],
            resource_id: id.map(|i| IDS[i].to_string()),
        };
        let treq = tenant.map(|t| TenantRequirement {
            tenant_id: IDS[t].into(),
            rejection: AuthorizationRejection::tenant_forbidden(IDS[t]),
        });
        let got = check(&s, &policy, CommandCaller::Client(claims.as_ref()), &required, treq.as_ref());
        let want = reference(&s, &policy, claims.as_ref(), &required, tenant.map(|t| IDS[t]));
        // The exact rejection, not just allow/deny: a tenant denial only
        // after the permission check passed (#2831).
        prop_assert_eq!(got, want);
    }
}

/// #2803: a stamped identity change committed before `Initialize` must not
/// make the bootstrap's own planning fold reject the tenant and roles it just
/// planned (revision-0 admission is for delivered records, not planning).
#[test]
fn initialize_after_a_stamped_command_is_accepted() {
    let mut s = IdentityState::default();
    let mut next = 100;
    let records = s
        .decide(
            &IdentityCommand::CreateGroup {
                group_id: "g".into(),
                name: "g".into(),
                description: String::new(),
            },
            false,
            &mut || {
                next += 1;
                next
            },
        )
        .expect("group accepted");
    for r in &records {
        assert!(s.apply(r, s.next_revision()));
    }
    let records = s
        .decide(
            &IdentityCommand::Initialize(crate::identity::IdentityInitialization::default()),
            false,
            &mut || {
                next += 1;
                next
            },
        )
        .expect("initialization after a stamped command is accepted");
    assert!(!records.is_empty());
}
