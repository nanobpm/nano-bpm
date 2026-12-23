//! Per-command engine authorization (#2828): one test per command family,
//! the policy-off and internal-command no-ops, and that a refused command
//! changes nothing.
use std::collections::BTreeMap;

use super::*;
use crate::identity::authz::{AuthorizationPolicy, AuthorizationRejectionType};
use crate::identity::{
    AuthorizationResourceType as R, AuthorizationSpec, EntityType, IdentityCommand,
    IdentityInitialization, Membership, MembershipTarget, OwnerType, PermissionType as P,
    ResourceMatcher, TASK_WORKER_ROLE_ID,
};
use crate::model::ProcessBuilder;
use crate::CallerClaims;

const ENABLED: AuthorizationPolicy = AuthorizationPolicy {
    authorizations_enabled: true,
    multi_tenancy_checks_enabled: false,
};

fn identity(engine: &mut Engine, command: IdentityCommand) {
    engine
        .apply_command(Command::Identity {
            command,
            local_users_enabled: false,
            stamp_revisions: true,
        })
        .expect("identity command accepted");
}

fn grant(engine: &mut Engine, user: &str, rt: R, resource: ResourceMatcher, perms: &[P]) {
    identity(
        engine,
        IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: user.into(),
            resource_type: rt,
            resource,
            permissions: perms.iter().copied().collect(),
        }),
    );
}

fn order() -> crate::model::ProcessDefinition {
    ProcessBuilder::new("order")
        .start_event("start")
        .service_task("charge", "payment")
        .user_task("approve")
        .end_event("end")
        .connect("start", "charge")
        .connect("charge", "approve")
        .connect("approve", "end")
        .build()
        .expect("valid model")
}

fn create(process_id: &str) -> Command {
    Command::CreateInstance {
        process_id: process_id.into(),
        variables: BTreeMap::new(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: None,
        version: None,
    }
}

/// An engine with `order` deployed, one instance started, identity
/// initialized (default roles) and the policy `policy` in force.
fn engine_with(policy: AuthorizationPolicy) -> (Engine, Key) {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(order()))
        .expect("deploy");
    engine.apply_command(create("order")).expect("create");
    let instance = *engine.state().instances.keys().next().expect("instance");
    identity(
        &mut engine,
        IdentityCommand::Initialize(IdentityInitialization::default()),
    );
    if !policy.is_off() {
        identity(&mut engine, IdentityCommand::SetEnforcementPolicy(policy));
    }
    (engine, instance)
}

fn as_user(engine: &mut Engine, user: &str, command: Command) -> Result<Vec<Event>, EngineError> {
    engine.apply_command_attributed(command, Some(&CallerClaims::user(user)))
}

fn forbidden(result: Result<Vec<Event>, EngineError>) -> String {
    match result {
        Err(e @ EngineError::AuthorizationRejected { .. }) => {
            assert_eq!(e.problem().title, "FORBIDDEN");
            assert_eq!(e.problem().status, 403);
            match e {
                EngineError::AuthorizationRejected { kind, message } => {
                    assert_eq!(kind, AuthorizationRejectionType::Forbidden);
                    message
                }
                _ => unreachable!(),
            }
        }
        other => panic!("expected an authorization rejection, got {other:?}"),
    }
}

fn activate_payment(engine: &mut Engine) -> Key {
    engine
        .apply_command(Command::ActivateJobs {
            job_type: "payment".into(),
            worker: "w".into(),
            max_jobs: 1,
            timeout: 60_000,
            now: 0,
            fetch_variables: Vec::new(),
            with_lease: false,
        })
        .expect("activate");
    *engine.state().jobs.keys().next().expect("job")
}

#[test]
fn policy_off_checks_nothing() {
    let (mut engine, instance) = engine_with(AuthorizationPolicy::default());
    as_user(&mut engine, "alice", create("order")).expect("no check with the policy off");
    as_user(
        &mut engine,
        "alice",
        Command::CancelInstance {
            instance_key: instance,
            terminate_suspended: false,
        },
    )
    .expect("no check with the policy off");
}

#[test]
fn commands_without_claims_are_internal() {
    let (mut engine, _) = engine_with(ENABLED);
    engine
        .apply_command(create("order"))
        .expect("an engine-generated command is never checked");
}

#[test]
fn create_instance_needs_create_process_instance_on_the_process_id() {
    let (mut engine, _) = engine_with(ENABLED);
    let before = engine.state().instances.len();
    let msg = forbidden(as_user(&mut engine, "alice", create("order")));
    assert_eq!(
        msg,
        "Insufficient permissions to perform operation 'CREATE_PROCESS_INSTANCE' on resource \
         'PROCESS_DEFINITION', required resource identifiers are one of '[*, order]'"
    );
    assert_eq!(
        engine.state().instances.len(),
        before,
        "a refusal changes nothing"
    );
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("other".into()),
        &[P::CreateProcessInstance],
    );
    forbidden(as_user(&mut engine, "alice", create("order")));
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("order".into()),
        &[P::CreateProcessInstance],
    );
    as_user(&mut engine, "alice", create("order")).expect("granted");
}

#[test]
fn deploy_needs_resource_create() {
    let (mut engine, _) = engine_with(ENABLED);
    let msg = forbidden(as_user(
        &mut engine,
        "alice",
        Command::DeployProcess(order()),
    ));
    assert_eq!(
        msg,
        "Insufficient permissions to perform operation 'CREATE' on resource 'RESOURCE'"
    );
    grant(
        &mut engine,
        "alice",
        R::Resource,
        ResourceMatcher::Any,
        &[P::Create],
    );
    as_user(&mut engine, "alice", Command::DeployProcess(order())).expect("granted");
}

#[test]
fn instance_commands_check_the_instance_process_id() {
    let (mut engine, instance) = engine_with(ENABLED);
    let cancel = Command::CancelInstance {
        instance_key: instance,
        terminate_suspended: false,
    };
    let msg = forbidden(as_user(&mut engine, "alice", cancel.clone()));
    assert!(msg.contains("'CANCEL_PROCESS_INSTANCE'"), "{msg}");
    let vars = Command::SetVariables {
        scope_key: instance,
        variables: BTreeMap::from([("a".to_string(), Value::Int(1))]),
        local: false,
    };
    let msg = forbidden(as_user(&mut engine, "alice", vars.clone()));
    assert!(
        msg.contains("'UPDATE_PROCESS_INSTANCE'") && msg.contains("order"),
        "{msg}"
    );
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("order".into()),
        &[P::UpdateProcessInstance, P::CancelProcessInstance],
    );
    as_user(&mut engine, "alice", vars).expect("granted");
    as_user(&mut engine, "alice", cancel).expect("granted");
}

#[test]
fn an_unknown_target_is_rejected_by_the_command_not_the_check() {
    let (mut engine, _) = engine_with(ENABLED);
    let err = as_user(
        &mut engine,
        "alice",
        Command::CancelInstance {
            instance_key: 999_999,
            terminate_suspended: false,
        },
    )
    .unwrap_err();
    assert_eq!(err.problem().status, 404, "{err:?}");
}

#[test]
fn job_commands_need_update_process_instance() {
    let (mut engine, _) = engine_with(ENABLED);
    let job = activate_payment(&mut engine);
    let complete = Command::CompleteJob {
        job_key: job,
        lease_token: None,
        variables: BTreeMap::new(),
        adhoc_result: None,
        task_listener_result: None,
        business_id: None,
        attribution: None,
    };
    let msg = forbidden(as_user(&mut engine, "worker", complete.clone()));
    assert!(msg.contains("'UPDATE_PROCESS_INSTANCE'"), "{msg}");
    grant(
        &mut engine,
        "worker",
        R::ProcessDefinition,
        ResourceMatcher::Any,
        &[P::UpdateProcessInstance],
    );
    as_user(&mut engine, "worker", complete).expect("granted");
}

fn user_task_key(engine: &mut Engine) -> Key {
    let job = activate_payment(engine);
    engine
        .apply_command(Command::CompleteJob {
            job_key: job,
            lease_token: None,
            variables: BTreeMap::new(),
            adhoc_result: None,
            task_listener_result: None,
            business_id: None,
            attribution: None,
        })
        .expect("complete job");
    *engine.state().user_tasks.keys().next().expect("user task")
}

#[test]
fn the_default_task_worker_role_claims_and_completes_end_to_end() {
    let (mut engine, _) = engine_with(ENABLED);
    let task = user_task_key(&mut engine);
    identity(
        &mut engine,
        IdentityCommand::AddMember(Membership {
            target: MembershipTarget::Role,
            target_id: TASK_WORKER_ROLE_ID.into(),
            entity_type: EntityType::User,
            entity_id: "alice".into(),
        }),
    );
    // Alice is a candidate user (set by an unchecked internal update).
    engine
        .apply_command(Command::UpdateUserTask {
            user_task_key: task,
            changeset: crate::command::UserTaskChangeset {
                candidate_users: Some(vec!["alice".into()]),
                ..Default::default()
            },
        })
        .expect("internal update");
    // Updating as alice is not granted by the role.
    let msg = forbidden(as_user(
        &mut engine,
        "alice",
        Command::UpdateUserTask {
            user_task_key: task,
            changeset: crate::command::UserTaskChangeset {
                priority: Some(10),
                ..Default::default()
            },
        },
    ));
    assert!(msg.contains("'UPDATE'"), "{msg}");
    // Assigning to someone else is an update, which the role does not grant.
    let msg = forbidden(as_user(
        &mut engine,
        "alice",
        Command::AssignUserTask {
            user_task_key: task,
            assignee: "bob".into(),
            allow_override: false,
        },
    ));
    assert!(msg.contains("'UPDATE_USER_TASK'"), "{msg}");
    // Bob (no role) cannot complete.
    let complete = Command::CompleteUserTask {
        user_task_key: task,
        variables: BTreeMap::new(),
    };
    forbidden(as_user(&mut engine, "bob", complete.clone()));
    // Alice claims (self-assign) ...
    as_user(
        &mut engine,
        "alice",
        Command::AssignUserTask {
            user_task_key: task,
            assignee: "alice".into(),
            allow_override: false,
        },
    )
    .expect("the task-worker role claims");
    // ... self-unassigns and claims again ...
    as_user(
        &mut engine,
        "alice",
        Command::UnassignUserTask {
            user_task_key: task,
        },
    )
    .expect("self-unassign");
    as_user(
        &mut engine,
        "alice",
        Command::AssignUserTask {
            user_task_key: task,
            assignee: "alice".into(),
            allow_override: false,
        },
    )
    .expect("re-claim");
    // ... and completes as the assignee.
    as_user(&mut engine, "alice", complete).expect("the assignee completes");
    assert!(engine
        .state()
        .instances
        .values()
        .any(|i| i.state == crate::state::ProcessInstanceState::Completed));
}

#[test]
fn identity_commands_use_camunda_bare_rejections() {
    let (mut engine, _) = engine_with(ENABLED);
    let create_group = Command::Identity {
        command: IdentityCommand::CreateGroup {
            group_id: "eng".into(),
            name: "Eng".into(),
            description: String::new(),
        },
        local_users_enabled: false,
        stamp_revisions: true,
    };
    let msg = forbidden(as_user(&mut engine, "alice", create_group.clone()));
    assert_eq!(
        msg,
        "Insufficient permissions to perform operation 'CREATE' on resource 'GROUP'"
    );
    grant(
        &mut engine,
        "alice",
        R::Group,
        ResourceMatcher::Any,
        &[P::Create],
    );
    as_user(&mut engine, "alice", create_group).expect("granted");
}

#[test]
fn cluster_variables_and_messages_are_checked() {
    let (mut engine, _) = engine_with(ENABLED);
    let msg = forbidden(as_user(
        &mut engine,
        "alice",
        Command::DeleteClusterVariable {
            tenant_id: None,
            name: "x".into(),
            distributed: false,
            revision: 0,
        },
    ));
    assert!(msg.contains("'CLUSTER_VARIABLE'"), "{msg}");
}

#[test]
fn the_admin_role_passes_every_family() {
    let (mut engine, instance) = engine_with(ENABLED);
    identity(
        &mut engine,
        IdentityCommand::AddMember(Membership {
            target: MembershipTarget::Role,
            target_id: crate::identity::ADMIN_ROLE_ID.into(),
            entity_type: EntityType::User,
            entity_id: "root".into(),
        }),
    );
    as_user(&mut engine, "root", Command::DeployProcess(order())).expect("deploy");
    as_user(&mut engine, "root", create("order")).expect("create");
    as_user(
        &mut engine,
        "root",
        Command::CancelInstance {
            instance_key: instance,
            terminate_suspended: false,
        },
    )
    .expect("cancel");
}

/// Creation by key authorizes the process the KEY selects (it takes
/// precedence over `process_id`), never the supplied id.
#[test]
fn create_by_key_checks_the_keyed_process() {
    let (mut engine, instance) = engine_with(ENABLED);
    let key = {
        let state = engine.state();
        let i = state.instances.get(&instance).expect("instance");
        state.definition_for(i).map(|p| p.key).expect("deployed")
    };
    let by_key = |id: &str| Command::CreateInstance {
        process_id: id.into(),
        variables: BTreeMap::new(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: Some(key),
        version: None,
    };
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("other".into()),
        &[P::CreateProcessInstance],
    );
    // Naming an authorized id does not authorize another process's key.
    let msg = forbidden(as_user(&mut engine, "alice", by_key("other")));
    assert!(msg.contains("order"), "{msg}");
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("order".into()),
        &[P::CreateProcessInstance],
    );
    // A legitimate keyed command with an empty id is authorized by the key.
    as_user(&mut engine, "alice", by_key("")).expect("granted on the keyed process");
}

/// History deletion needs `DELETE_PROCESS_INSTANCE` / `DELETE_DECISION_INSTANCE`.
#[test]
fn history_deletion_commands_are_checked() {
    let (mut engine, instance) = engine_with(ENABLED);
    engine
        .apply_command(Command::CancelInstance {
            instance_key: instance,
            terminate_suspended: false,
        })
        .expect("cancel");
    let del = Command::DeleteProcessInstanceHistory {
        instance_key: instance,
    };
    let msg = forbidden(as_user(&mut engine, "alice", del.clone()));
    assert!(msg.contains("'DELETE_PROCESS_INSTANCE'"), "{msg}");
    // An unresolvable (evicted/unknown) instance fails closed.
    let msg = forbidden(as_user(
        &mut engine,
        "alice",
        Command::DeleteProcessInstanceHistory {
            instance_key: 999_999,
        },
    ));
    assert!(msg.contains("'DELETE_PROCESS_INSTANCE'"), "{msg}");
    let ddel = Command::DeleteDecisionInstance {
        instance_key: 0,
        decision_evaluation_key: 1,
    };
    let msg = forbidden(as_user(&mut engine, "alice", ddel.clone()));
    assert!(msg.contains("'DELETE_DECISION_INSTANCE'"), "{msg}");
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("order".into()),
        &[P::DeleteProcessInstance],
    );
    // An id-scoped grant must NOT authorize: the decision would depend on
    // replica-local residency (the instance may be evicted on a follower).
    let msg = forbidden(as_user(&mut engine, "alice", del.clone()));
    assert!(msg.contains("'DELETE_PROCESS_INSTANCE'"), "{msg}");
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Any,
        &[P::DeleteProcessInstance],
    );
    as_user(&mut engine, "alice", del).expect("granted");
    // Resident and evicted instances get the same verdict.
    as_user(
        &mut engine,
        "alice",
        Command::DeleteProcessInstanceHistory {
            instance_key: 999_999,
        },
    )
    .expect("same verdict for a non-resident instance");
    grant(
        &mut engine,
        "alice",
        R::DecisionDefinition,
        ResourceMatcher::Any,
        &[P::DeleteDecisionInstance],
    );
    as_user(&mut engine, "alice", ddel).expect("granted");
}

/// Conditional evaluation creates instances, so it needs
/// `CREATE_PROCESS_INSTANCE` on every definition it would start — keyed or
/// unkeyed — and refuses before minting anything (#3409 review).
#[test]
fn conditional_evaluation_needs_create_process_instance_on_every_match() {
    let (mut engine, _) = engine_with(ENABLED);
    let conditional = |id: &str, condition: &str| {
        ProcessBuilder::new(id)
            .conditional_start_event("cs", condition)
            .end_event("end")
            .connect("cs", "end")
            .build()
            .expect("valid model")
    };
    for (id, condition) in [
        ("cond_a", "=go"),
        ("cond_b", "=go"),
        ("cond_never", "=false"),
    ] {
        engine
            .apply_command(Command::DeployProcess(conditional(id, condition)))
            .expect("deploy");
    }
    let key_a = engine
        .state()
        .processes
        .values()
        .find(|p| p.definition.id == "cond_a")
        .map(|p| p.key)
        .expect("deployed");
    let eval = |key: Option<Key>| Command::EvaluateConditionalStartEvents {
        variables: BTreeMap::from([("go".to_string(), Value::Bool(true))]),
        process_definition_key: key,
    };
    // No grant: both the keyed and the unkeyed form are refused.
    let msg = forbidden(as_user(&mut engine, "alice", eval(Some(key_a))));
    assert!(msg.contains("cond_a"), "{msg}");
    forbidden(as_user(&mut engine, "alice", eval(None)));
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("cond_a".into()),
        &[P::CreateProcessInstance],
    );
    as_user(&mut engine, "alice", eval(Some(key_a))).expect("granted on the keyed process");
    // Unkeyed: `cond_b` also matches and is not granted, so nothing starts.
    let msg = forbidden(as_user(&mut engine, "alice", eval(None)));
    assert!(msg.contains("cond_b"), "{msg}");
    // A definition whose condition does not hold needs no grant.
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("cond_b".into()),
        &[P::CreateProcessInstance],
    );
    as_user(&mut engine, "alice", eval(None)).expect("every matched process granted");
}

/// A condition reading a nondeterministic builtin (`now()`) is resolved for
/// authorization under the same replicated FEEL environment planning
/// installs, so it cannot error in the check (and be left out of it) yet
/// hold when planned and start an instance without a grant (#3409 review).
#[test]
fn conditional_evaluation_authorizes_temporal_conditions() {
    let (mut engine, _) = engine_with(ENABLED);
    let definition = ProcessBuilder::new("cond_clock")
        .conditional_start_event("cs", "=now() = now()")
        .end_event("end")
        .connect("cs", "end")
        .build()
        .expect("valid model");
    engine
        .apply_command(Command::DeployProcess(definition))
        .expect("deploy");
    let eval = Command::EvaluateConditionalStartEvents {
        variables: BTreeMap::new(),
        process_definition_key: None,
    };
    let before = engine.state().instances.len();
    let msg = forbidden(as_user(&mut engine, "alice", eval.clone()));
    assert!(msg.contains("cond_clock"), "{msg}");
    assert_eq!(engine.state().instances.len(), before, "nothing started");
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("cond_clock".into()),
        &[P::CreateProcessInstance],
    );
    as_user(&mut engine, "alice", eval).expect("granted");
    assert!(
        engine.state().instances.len() > before,
        "the condition held"
    );
}

/// Authorization and planning resolve the SAME starts even when conditions
/// consume replicated `random number()` draws: a definition with several
/// random-consuming starts must not shift a later definition's draw between
/// the check and the plan, or that definition could start without a grant
/// (#3409 review). Swept over many seeds; both outcomes must occur.
#[test]
fn conditional_evaluation_authorizes_random_draws_across_multiple_starts() {
    let (mut engine, _) = engine_with(ENABLED);
    let multi = ProcessBuilder::new("a_multi")
        .conditional_start_event("s1", "=random number() >= 0")
        .conditional_start_event("s2", "=random number() >= 0")
        .end_event("end")
        .connect("s1", "end")
        .connect("s2", "end")
        .build()
        .expect("valid model");
    let rand = ProcessBuilder::new("b_rand")
        .conditional_start_event("cs", "=random number() < 0.5")
        .end_event("end")
        .connect("cs", "end")
        .build()
        .expect("valid model");
    for d in [multi, rand] {
        engine
            .apply_command(Command::DeployProcess(d))
            .expect("deploy");
    }
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("a_multi".into()),
        &[P::CreateProcessInstance],
    );
    let (mut allowed, mut denied) = (0, 0);
    for i in 0..64i64 {
        // Advance the key counter, so each evaluation draws from a new seed.
        let filler = ProcessBuilder::new(format!("filler_{i}"))
            .start_event("s")
            .end_event("end")
            .connect("s", "end")
            .build()
            .expect("valid model");
        engine
            .apply_command(Command::DeployProcess(filler))
            .expect("deploy");
        let started_b = |e: &Engine| {
            e.state()
                .instances
                .values()
                .filter(|inst| inst.process_id == "b_rand")
                .count()
        };
        let before = (engine.state().instances.len(), started_b(&engine));
        let eval = Command::EvaluateConditionalStartEvents {
            variables: BTreeMap::from([("i".to_string(), crate::model::Value::Int(i))]),
            process_definition_key: None,
        };
        match as_user(&mut engine, "alice", eval) {
            Ok(_) => {
                allowed += 1;
                assert_eq!(
                    started_b(&engine),
                    before.1,
                    "b_rand started without a grant"
                );
            }
            Err(e) => {
                let msg = forbidden(Err(e));
                assert!(msg.contains("b_rand"), "{msg}");
                denied += 1;
                assert_eq!(engine.state().instances.len(), before.0, "nothing started");
            }
        }
    }
    assert!(
        allowed > 0 && denied > 0,
        "allowed={allowed} denied={denied}"
    );
}

/// The read-only authorization preflight a host runs BEFORE committing a
/// resource deletion's attempt and fences (#3409 review): it refuses a
/// caller lacking `DELETE_PROCESS` without changing state, agrees with the
/// deciding command's verdict, and is a no-op for internal commands.
#[test]
fn deletion_preflight_refuses_before_any_fence_and_changes_nothing() {
    let (engine, _) = engine_with(ENABLED);
    let process_key = engine
        .state()
        .processes
        .values()
        .next()
        .expect("process")
        .key;
    let del = Command::DeleteResource {
        resource_key: process_key,
        distributed: None,
        attempt: 0,
        delete_history: false,
        drain: false,
    };
    let before = engine.state().clone();
    let alice = CallerClaims::user("alice");
    let msg = forbidden(
        engine
            .preflight_authorization(&del, Some(&alice))
            .map(|()| Vec::new()),
    );
    assert!(msg.contains("'DELETE_PROCESS'"), "{msg}");
    assert_eq!(engine.state(), &before, "preflight must not change state");
    engine
        .preflight_authorization(&del, None)
        .expect("internal commands are not checked");
    let mut engine = engine;
    grant(
        &mut engine,
        "alice",
        R::Resource,
        ResourceMatcher::Id("order".into()),
        &[P::DeleteProcess],
    );
    engine
        .preflight_authorization(&del, Some(&alice))
        .expect("granted");
}

/// A deletion retry after the definition moved to the deleted-resource
/// archive still requires `DELETE_PROCESS` on the same process id, not the
/// broader `DELETE_RESOURCE` (#3409 review): a caller holding only its
/// original grant can re-drive a lost cleanup batch.
#[test]
fn deletion_retry_of_an_archived_process_keeps_the_delete_process_grant() {
    let (mut engine, instance_key) = engine_with(ENABLED);
    engine
        .apply_command_attributed(
            Command::CancelInstance {
                instance_key,
                terminate_suspended: false,
            },
            None,
        )
        .expect("cancel the live instance");
    let process_key = engine
        .state()
        .processes
        .values()
        .next()
        .expect("process")
        .key;
    let del = Command::DeleteResource {
        resource_key: process_key,
        distributed: None,
        attempt: 0,
        delete_history: true,
        drain: false,
    };
    engine
        .apply_command_attributed(del.clone(), None)
        .expect("internal delete");
    assert!(
        engine
            .state()
            .deleted_resource_archive
            .processes
            .contains_key(&process_key),
        "definition archived"
    );
    let alice = CallerClaims::user("alice");
    let msg = forbidden(
        engine
            .preflight_authorization(&del, Some(&alice))
            .map(|()| Vec::new()),
    );
    assert!(msg.contains("'DELETE_PROCESS'"), "{msg}");
    grant(
        &mut engine,
        "alice",
        R::Resource,
        ResourceMatcher::Id("order".into()),
        &[P::DeleteProcess],
    );
    engine
        .preflight_authorization(&del, Some(&alice))
        .expect("the original grant authorizes the retry");
}

/// `spec/user-tasks.yaml` documents `PROCESS_DEFINITION` `UPDATE_USER_TASK`
/// and `USER_TASK` `UPDATE` as completion grants: each alone completes.
#[test]
fn documented_update_grants_complete_a_user_task() {
    for (rt, perm) in [
        (R::ProcessDefinition, P::UpdateUserTask),
        (R::UserTask, P::Update),
    ] {
        let (mut engine, _) = engine_with(ENABLED);
        let task = user_task_key(&mut engine);
        let complete = Command::CompleteUserTask {
            user_task_key: task,
            variables: BTreeMap::new(),
        };
        forbidden(as_user(&mut engine, "carol", complete.clone()));
        grant(&mut engine, "carol", rt, ResourceMatcher::Any, &[perm]);
        as_user(&mut engine, "carol", complete).expect("an UPDATE grant completes");
    }
}

/// `waiter` parks on a message catch keyed by `key`; `starter` is started by
/// a message start event of the same name.
fn message_models() -> (
    crate::model::ProcessDefinition,
    crate::model::ProcessDefinition,
) {
    let waiter = ProcessBuilder::new("waiter")
        .start_event("start")
        .message_intermediate_catch_event("catch", "ping", "=key")
        .end_event("end")
        .connect("start", "catch")
        .connect("catch", "end")
        .build()
        .expect("valid model");
    let starter = ProcessBuilder::new("starter")
        .message_start_event("start", "go")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid model");
    (waiter, starter)
}

fn correlate(name: &str, key: &str, synchronous_correlation: bool) -> Command {
    Command::CorrelateMessage {
        message_name: name.into(),
        correlation_key: key.into(),
        variables: BTreeMap::new(),
        business_id: None,
        message_key: None,
        time_to_live: None,
        message_id: None,
        deadline: None,
        synchronous_correlation,
    }
}

/// An enforcing engine with `waiter` parked on `ping`/`k1` and `starter`
/// deployed.
fn correlation_engine() -> Engine {
    let (mut engine, _) = engine_with(ENABLED);
    let (waiter, starter) = message_models();
    engine
        .apply_command(Command::DeployProcess(waiter))
        .expect("deploy waiter");
    engine
        .apply_command(Command::DeployProcess(starter))
        .expect("deploy starter");
    let mut vars = BTreeMap::new();
    vars.insert("key".to_string(), crate::Value::Str("k1".into()));
    engine
        .apply_command(Command::CreateInstance {
            process_id: "waiter".into(),
            variables: vars,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: None,
            version: None,
        })
        .expect("create waiter");
    engine
}

fn waiting(engine: &Engine) -> usize {
    engine
        .state()
        .message_subscriptions
        .values()
        .filter(|s| s.state == state::MessageSubscriptionState::Open)
        .count()
}

/// #3454: a synchronous correlation needs `UPDATE_PROCESS_INSTANCE` on the
/// matched subscription's process, not `MESSAGE:CREATE`.
#[test]
fn synchronous_correlation_checks_the_matched_process_not_message_create() {
    let mut engine = correlation_engine();
    grant(
        &mut engine,
        "alice",
        R::Message,
        ResourceMatcher::Any,
        &[P::Create],
    );
    let msg = forbidden(as_user(&mut engine, "alice", correlate("ping", "k1", true)));
    assert!(msg.contains("'UPDATE_PROCESS_INSTANCE'"), "{msg}");
    assert!(msg.contains("waiter]"), "{msg}");
    assert_eq!(waiting(&engine), 1, "a refused correlation changes nothing");

    // A grant on another process does not authorize it either.
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("starter".into()),
        &[P::UpdateProcessInstance],
    );
    forbidden(as_user(&mut engine, "alice", correlate("ping", "k1", true)));

    // The publication path keeps requiring MESSAGE:CREATE (alice has it).
    // Bob holds only the process grant: he correlates, but cannot publish.
    grant(
        &mut engine,
        "bob",
        R::ProcessDefinition,
        ResourceMatcher::Id("waiter".into()),
        &[P::UpdateProcessInstance],
    );
    let msg = forbidden(as_user(&mut engine, "bob", correlate("ping", "k1", false)));
    assert!(msg.contains("'MESSAGE'"), "{msg}");
    as_user(&mut engine, "bob", correlate("ping", "k1", true)).expect("process-authorized");
    assert_eq!(waiting(&engine), 0, "the correlation resumed the instance");
}

/// #3454: a synchronous correlation that would start an instance through a
/// message start event needs `CREATE_PROCESS_INSTANCE` on that definition.
#[test]
fn synchronous_correlation_to_a_message_start_needs_create_process_instance() {
    let mut engine = correlation_engine();
    grant(
        &mut engine,
        "alice",
        R::Message,
        ResourceMatcher::Any,
        &[P::Create],
    );
    let before = engine.state().instances.len();
    let msg = forbidden(as_user(&mut engine, "alice", correlate("go", "", true)));
    assert!(msg.contains("'CREATE_PROCESS_INSTANCE'"), "{msg}");
    assert!(msg.contains("starter]"), "{msg}");
    assert_eq!(engine.state().instances.len(), before);

    grant(
        &mut engine,
        "bob",
        R::ProcessDefinition,
        ResourceMatcher::Id("starter".into()),
        &[P::CreateProcessInstance],
    );
    as_user(&mut engine, "bob", correlate("go", "", true)).expect("process-authorized");
}

/// #3454: nothing matches → no grant is needed (the endpoint answers 404).
#[test]
fn synchronous_correlation_matching_nothing_needs_no_grant() {
    let mut engine = correlation_engine();
    as_user(&mut engine, "nobody", correlate("ping", "unknown", true))
        .expect("an unmatched correlation is not an authorization failure");
}

/// #3454: a subscription whose instance lives on another partition has no
/// resolvable process here, so it fails closed to a wildcard grant.
#[test]
fn synchronous_correlation_to_a_remote_instance_needs_a_wildcard_grant() {
    let (mut engine, _) = engine_with(ENABLED);
    let remote_instance = crate::compose_key(engine.partition_id + 1, 11);
    engine
        .apply_command(Command::OpenMessageSubscription {
            subscription_key: crate::compose_key(engine.partition_id + 1, 10),
            instance_key: remote_instance,
            element_instance_key: crate::compose_key(engine.partition_id + 1, 12),
            element_id: "catch".into(),
            message_name: "ping".into(),
            correlation_key: "k1".into(),
            kind: crate::MessageSubscriptionKind::IntermediateCatch,
            delivery_key: 0,
            start_message_key: None,
            process_id: None,
        })
        .expect("routed open");
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("waiter".into()),
        &[P::UpdateProcessInstance],
    );
    forbidden(as_user(&mut engine, "alice", correlate("ping", "k1", true)));
    grant(
        &mut engine,
        "bob",
        R::ProcessDefinition,
        ResourceMatcher::Any,
        &[P::UpdateProcessInstance],
    );
    as_user(&mut engine, "bob", correlate("ping", "k1", true)).expect("wildcard grant");
}

/// #3595: a canonical copy carrying the subscribing process id is authorized
/// against that id, so a process-scoped grant suffices whatever partition the
/// instance lives on, and a grant on another process is refused.
#[test]
fn synchronous_correlation_to_a_remote_instance_authorizes_its_carried_process() {
    let (mut engine, _) = engine_with(ENABLED);
    let remote_instance = crate::compose_key(engine.partition_id + 1, 11);
    engine
        .apply_command(Command::OpenMessageSubscription {
            subscription_key: crate::compose_key(engine.partition_id + 1, 10),
            instance_key: remote_instance,
            element_instance_key: crate::compose_key(engine.partition_id + 1, 12),
            element_id: "catch".into(),
            message_name: "ping".into(),
            correlation_key: "k1".into(),
            kind: crate::MessageSubscriptionKind::IntermediateCatch,
            delivery_key: 0,
            start_message_key: None,
            process_id: Some("waiter".into()),
        })
        .expect("routed open");
    grant(
        &mut engine,
        "bob",
        R::ProcessDefinition,
        ResourceMatcher::Id("other".into()),
        &[P::UpdateProcessInstance],
    );
    let msg = forbidden(as_user(&mut engine, "bob", correlate("ping", "k1", true)));
    assert!(msg.contains("waiter]"), "{msg}");
    grant(
        &mut engine,
        "alice",
        R::ProcessDefinition,
        ResourceMatcher::Id("waiter".into()),
        &[P::UpdateProcessInstance],
    );
    as_user(&mut engine, "alice", correlate("ping", "k1", true))
        .expect("a process-scoped grant authorizes the carried process");
}

/// Global task-listener writes (#3277) need `GLOBAL_LISTENER` grants on the
/// listener id; a refused write leaves the registry unchanged, and the
/// distributed fan-out copies are never checked.
#[test]
fn global_task_listener_writes_are_checked() {
    use crate::global_listeners::{
        GlobalListenerSource, GlobalTaskListener, GlobalTaskListenerEventType,
    };
    let listener = |job_type: &str| GlobalTaskListener {
        id: "audit".into(),
        job_type: job_type.into(),
        event_types: vec![GlobalTaskListenerEventType::All],
        retries: 3,
        after_non_global: false,
        priority: 0,
        source: GlobalListenerSource::Api,
    };
    let create = Command::CreateGlobalTaskListener {
        listener: listener("a"),
        distributed: false,
        revision: 0,
    };
    let update = Command::UpdateGlobalTaskListener {
        listener: listener("b"),
    };
    let delete = Command::DeleteGlobalTaskListener {
        id: "audit".into(),
        distributed: false,
        revision: 0,
    };
    let (mut engine, _) = engine_with(ENABLED);

    let msg = forbidden(as_user(&mut engine, "alice", create.clone()));
    assert!(msg.contains("'CREATE_TASK_LISTENER'"), "{msg}");
    assert!(msg.contains("'GLOBAL_LISTENER'"), "{msg}");
    assert!(engine.state().global_task_listeners.get("audit").is_none());
    grant(
        &mut engine,
        "alice",
        R::GlobalListener,
        ResourceMatcher::Id("audit".into()),
        &[P::CreateTaskListener],
    );
    as_user(&mut engine, "alice", create).expect("create granted");

    let msg = forbidden(as_user(&mut engine, "alice", update.clone()));
    assert!(msg.contains("'UPDATE_TASK_LISTENER'"), "{msg}");
    assert_eq!(
        engine
            .state()
            .global_task_listeners
            .get("audit")
            .map(|l| l.job_type.as_str()),
        Some("a")
    );
    let msg = forbidden(as_user(&mut engine, "alice", delete.clone()));
    assert!(msg.contains("'DELETE_TASK_LISTENER'"), "{msg}");
    assert!(engine.state().global_task_listeners.get("audit").is_some());

    grant(
        &mut engine,
        "alice",
        R::GlobalListener,
        ResourceMatcher::Id("audit".into()),
        &[P::UpdateTaskListener, P::DeleteTaskListener],
    );
    as_user(&mut engine, "alice", update).expect("update granted");
    as_user(&mut engine, "alice", delete).expect("delete granted");
    assert!(engine.state().global_task_listeners.get("audit").is_none());

    // Distributed copies are cluster-generated: never checked.
    as_user(
        &mut engine,
        "bob",
        Command::CreateGlobalTaskListener {
            listener: listener("c"),
            distributed: true,
            revision: 0,
        },
    )
    .expect("distributed create is unchecked");
    as_user(
        &mut engine,
        "bob",
        Command::DeleteGlobalTaskListener {
            id: "audit".into(),
            distributed: true,
            revision: 0,
        },
    )
    .expect("distributed delete is unchecked");
}

/// #3518: Camunda resolves the target definition before it checks the
/// grant, so under enforcement an unknown process or decision id is
/// rejected by the command exactly as with the policy off (an unknown
/// decision is 404 `NOT_FOUND`; an unknown process id in a create body is
/// the documented 400, #1145 parity), never 403 from the check.
#[test]
fn unresolved_process_and_decision_ids_are_not_found_under_enforcement() {
    let (mut enforced, _) = engine_with(ENABLED);
    let (mut off, _) = engine_with(AuthorizationPolicy::default());
    let create_with = |key: Option<Key>, version: Option<i32>, id: &str| Command::CreateInstance {
        process_id: id.into(),
        variables: BTreeMap::new(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: key,
        version,
    };
    let commands = [
        (create("no-such-process"), 400),
        (create_with(None, Some(99), "order"), 400),
        (create_with(Some(999_999), None, ""), 400),
        (
            Command::EvaluateDecision {
                decision: crate::command::DecisionReference::Id("no-such-decision".into()),
                variables: BTreeMap::new(),
            },
            404,
        ),
        (
            Command::EvaluateDecision {
                decision: crate::command::DecisionReference::Key(999_999),
                variables: BTreeMap::new(),
            },
            404,
        ),
    ];
    for (command, status) in commands {
        let unchecked = as_user(&mut off, "alice", command.clone()).unwrap_err();
        let err = as_user(&mut enforced, "alice", command.clone()).unwrap_err();
        assert_eq!(err, unchecked, "{command:?}: same rejection as policy off");
        assert_eq!(err.problem().status, status, "{command:?}: {err:?}");
    }
    // A known id is still checked.
    let msg = forbidden(as_user(&mut enforced, "alice", create("order")));
    assert!(msg.contains("'CREATE_PROCESS_INSTANCE'"), "{msg}");
}

/// #3518: a resource-deletion grant alone suffices for a `deleteHistory`
/// deletion. The deciding `DeleteResource` needs only `DELETE_PROCESS`, and
/// the history cleanup it triggers (`CompleteDeferredHistoryCleanup`, the
/// per-instance `DeleteProcessInstanceHistory` / `DeleteDecisionInstance`
/// items) is internal work the host submits without the caller's claims,
/// so it is never checked against `DELETE_*_INSTANCE`.
#[test]
fn resource_deletion_grant_suffices_for_history_cleanup() {
    let (mut engine, instance_key) = engine_with(ENABLED);
    engine
        .apply_command(Command::CancelInstance {
            instance_key,
            terminate_suspended: false,
        })
        .expect("cancel the live instance");
    let process_key = engine
        .state()
        .processes
        .values()
        .next()
        .expect("process")
        .key;
    grant(
        &mut engine,
        "alice",
        R::Resource,
        ResourceMatcher::Id("order".into()),
        &[P::DeleteProcess],
    );
    as_user(
        &mut engine,
        "alice",
        Command::DeleteResource {
            resource_key: process_key,
            distributed: None,
            attempt: 0,
            delete_history: true,
            drain: false,
        },
    )
    .expect("DELETE_PROCESS authorizes a deleteHistory deletion");
    // Alice holds no DELETE_*_INSTANCE grant: her own history commands are
    // refused, while the internal cleanup items run.
    let del = Command::DeleteProcessInstanceHistory { instance_key };
    forbidden(as_user(&mut engine, "alice", del.clone()));
    engine
        .apply_command_attributed(del, None)
        .expect("internal history cleanup is not checked");
    engine
        .apply_command_attributed(
            Command::DeleteDecisionInstance {
                instance_key: 0,
                decision_evaluation_key: 1,
            },
            None,
        )
        .expect("internal decision history cleanup is not checked");
}

/// #3276 review: pause / soft pause / resume need `EXPORTER:PAUSE`
/// (`spec/exporting.yaml`); a caller without it changes nothing.
#[test]
fn exporting_phase_changes_need_exporter_pause() {
    use crate::ExportingPhase;
    let (mut engine, _) = engine_with(ENABLED);
    for phase in [
        ExportingPhase::Paused,
        ExportingPhase::SoftPaused,
        ExportingPhase::Exporting,
    ] {
        let msg = forbidden(as_user(
            &mut engine,
            "alice",
            Command::SetExportingPhase { phase, revision: 0 },
        ));
        assert!(msg.contains("'EXPORTER'"), "{msg}");
    }
    assert_eq!(engine.exporting_phase(), ExportingPhase::Exporting);
    grant(
        &mut engine,
        "alice",
        R::Exporter,
        ResourceMatcher::Any,
        &[P::Pause],
    );
    let paused = as_user(
        &mut engine,
        "alice",
        Command::SetExportingPhase {
            phase: ExportingPhase::Paused,
            revision: 0,
        },
    )
    .expect("authorized pause");
    assert!(
        paused
            .iter()
            .any(|e| matches!(e, Event::ExportingPhaseSet { .. })),
        "{paused:?}"
    );
    assert_eq!(engine.exporting_phase(), ExportingPhase::Paused);
}

/// #3276 review: reading the exporting phase needs `EXPORTER:PAUSE` too; a
/// caller without it is refused and sees no phase.
#[test]
fn exporting_phase_reads_need_exporter_pause() {
    use crate::ExportingPhase;
    let (mut engine, _) = engine_with(ENABLED);
    let alice = CallerClaims::user("alice");
    let msg = forbidden(
        engine
            .authorized_exporting_phase(Some(&alice))
            .map(|_| Vec::new()),
    );
    assert!(msg.contains("'EXPORTER'"), "{msg}");
    grant(
        &mut engine,
        "alice",
        R::Exporter,
        ResourceMatcher::Any,
        &[P::Pause],
    );
    assert_eq!(
        engine.authorized_exporting_phase(Some(&alice)).ok(),
        Some(ExportingPhase::Exporting)
    );
}
