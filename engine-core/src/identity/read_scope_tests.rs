//! Read scopes (#2704): per family, a caller with a wildcard grant sees
//! everything, a specific grant sees its ids, no grant sees nothing; the
//! skip logic matches the command check.
use super::*;
use crate::identity::authz::AuthorizationPolicy;
use crate::identity::{
    AuthorizationSpec, EntityType, IdentityCommand, IdentityInitialization, Membership,
    MembershipTarget,
};

const ENABLED: AuthorizationPolicy = AuthorizationPolicy {
    authorizations_enabled: true,
    multi_tenancy_checks_enabled: false,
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

fn grant(
    state: &mut IdentityState,
    owner_type: OwnerType,
    owner: &str,
    rt: AuthorizationResourceType,
    resource: ResourceMatcher,
    perm: PermissionType,
) {
    run(
        state,
        IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type,
            owner_id: owner.into(),
            resource_type: rt,
            resource,
            permissions: [perm].into_iter().collect(),
        }),
    );
}

fn initialized() -> IdentityState {
    let mut s = IdentityState::default();
    run(
        &mut s,
        IdentityCommand::Initialize(IdentityInitialization::default()),
    );
    s
}

const PD: AuthorizationResourceType = AuthorizationResourceType::ProcessDefinition;
const RPI: PermissionType = PermissionType::ReadProcessInstance;

fn ids(v: &[&str]) -> ReadScope {
    ReadScope::Only(v.iter().map(|s| s.to_string()).collect())
}

#[test]
fn skip_logic_sees_everything() {
    let s = initialized();
    let alice = CallerClaims::user("alice");
    let off = AuthorizationPolicy::default();
    assert_eq!(read_scope(&s, &off, Some(&alice), PD, RPI), ReadScope::All);
    assert_eq!(read_scope(&s, &ENABLED, None, PD, RPI), ReadScope::All);
    let anon = CallerClaims {
        authorized_anonymous_user: true,
        ..CallerClaims::default()
    };
    assert_eq!(
        read_scope(&s, &ENABLED, Some(&anon), PD, RPI),
        ReadScope::All
    );
    assert_eq!(
        read_scope(&s, &ENABLED, Some(&CallerClaims::default()), PD, RPI),
        ReadScope::none()
    );
}

#[test]
fn wildcard_specific_and_no_grant() {
    let mut s = initialized();
    grant(
        &mut s,
        OwnerType::User,
        "wild",
        PD,
        ResourceMatcher::Any,
        RPI,
    );
    grant(
        &mut s,
        OwnerType::User,
        "some",
        PD,
        ResourceMatcher::Id("a".into()),
        RPI,
    );
    grant(
        &mut s,
        OwnerType::User,
        "some",
        PD,
        ResourceMatcher::Id("b".into()),
        RPI,
    );
    // Another permission on another id is not a read grant.
    grant(
        &mut s,
        OwnerType::User,
        "some",
        PD,
        ResourceMatcher::Id("c".into()),
        PermissionType::CreateProcessInstance,
    );
    let scope = |who: &str| read_scope(&s, &ENABLED, Some(&CallerClaims::user(who)), PD, RPI);
    assert_eq!(scope("wild"), ReadScope::All);
    assert_eq!(scope("some"), ids(&["a", "b"]));
    assert_eq!(scope("none"), ReadScope::none());
    assert!(scope("some").admits("a") && !scope("some").admits("c"));
}

#[test]
fn grants_through_groups_and_roles_count() {
    let mut s = initialized();
    run(
        &mut s,
        IdentityCommand::CreateGroup {
            group_id: "g".into(),
            name: "g".into(),
            description: String::new(),
        },
    );
    run(
        &mut s,
        IdentityCommand::AddMember(Membership {
            target: MembershipTarget::Group,
            target_id: "g".into(),
            entity_type: EntityType::User,
            entity_id: "bob".into(),
        }),
    );
    grant(
        &mut s,
        OwnerType::Group,
        "g",
        PD,
        ResourceMatcher::Id("p".into()),
        RPI,
    );
    assert_eq!(
        read_scope(&s, &ENABLED, Some(&CallerClaims::user("bob")), PD, RPI),
        ids(&["p"])
    );
}

#[test]
fn user_tasks_by_process_key_and_property() {
    let mut s = initialized();
    let ut = AuthorizationResourceType::UserTask;
    let read = PermissionType::Read;
    grant(
        &mut s,
        OwnerType::User,
        "pd",
        PD,
        ResourceMatcher::Id("p".into()),
        PermissionType::ReadUserTask,
    );
    grant(
        &mut s,
        OwnerType::User,
        "key",
        ut,
        ResourceMatcher::Id("7".into()),
        read,
    );
    grant(
        &mut s,
        OwnerType::User,
        "me",
        ut,
        ResourceMatcher::Property(PROP_ASSIGNEE.into()),
        read,
    );
    grant(
        &mut s,
        OwnerType::User,
        "wild",
        ut,
        ResourceMatcher::Any,
        read,
    );
    let scope = |who: &str| user_task_read_scope(&s, &ENABLED, Some(&CallerClaims::user(who)));
    let admits = |who: &str, key: u64, p: &str, assignee: Option<&str>| {
        scope(who).admits(key, p, assignee, &[], &[])
    };
    assert!(scope("wild").is_all());
    assert!(admits("pd", 1, "p", None) && !admits("pd", 1, "q", None));
    assert!(admits("key", 7, "q", None) && !admits("key", 8, "q", None));
    assert!(admits("me", 1, "q", Some("me")) && !admits("me", 1, "q", Some("other")));
    assert!(!admits("nobody", 7, "p", Some("nobody")));
    assert!(user_task_read_scope(
        &s,
        &AuthorizationPolicy::default(),
        Some(&CallerClaims::user("x"))
    )
    .is_all());
}
