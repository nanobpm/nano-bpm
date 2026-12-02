//! Resource deletion (#1954, Camunda 8.8 `POST /resources/{resourceKey}/deletion`).
use super::*;
use crate::engine::resource_deletion::DeletedResourceKind;

fn orders(job_type: &str) -> ProcessDefinition {
    ProcessBuilder::new("orders")
        .start_event("start")
        .service_task("work", job_type)
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap()
}

fn deploy(engine: &mut Engine, def: ProcessDefinition) -> Key {
    engine
        .apply_command(Command::DeployProcess(def))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .unwrap()
}

fn delete(engine: &mut Engine, key: Key) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::DeleteResource {
        resource_key: key,
        distributed: None,
    })
}

fn create(engine: &mut Engine, key: Option<Key>) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::CreateInstance {
        process_id: if key.is_some() {
            String::new()
        } else {
            "orders".to_string()
        },
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: key,
        version: None,
    })
}

fn instance_key(events: &[Event]) -> Key {
    events
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap()
}

#[test]
fn unknown_key_is_rejected_as_not_found() {
    let mut engine = Engine::new();
    deploy(&mut engine, orders("a"));
    let err = delete(&mut engine, 999_999).unwrap_err();
    assert_eq!(
        err,
        EngineError::ResourceNotFound {
            resource_key: 999_999
        }
    );
    assert_eq!(err.problem_kind(), crate::problem::ProblemKind::NotFound);
}

#[test]
fn deleting_the_latest_version_re_points_latest_at_the_previous_one() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let v2 = deploy(&mut engine, orders("b"));
    let events = delete(&mut engine, v2).unwrap();
    assert_eq!(
        events,
        vec![Event::ResourceDeleted {
            resource_key: v2,
            kind: DeletedResourceKind::Process
        }]
    );
    assert!(engine.state().process_by_key(v2).is_none());
    assert_eq!(engine.state().processes["orders"].key, v1);
    // A by-id create resolves the remaining version; a by-key create of the
    // deleted one is rejected.
    let created = create(&mut engine, None).unwrap();
    assert!(created.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == v1
    )));
    assert!(create(&mut engine, Some(v2)).is_err());
    // A second deletion of the same key is a clean not-found.
    assert_eq!(
        delete(&mut engine, v2).unwrap_err(),
        EngineError::ResourceNotFound { resource_key: v2 }
    );
}

#[test]
fn live_instances_block_deletion_until_they_end() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pi = instance_key(&create(&mut engine, Some(v1)).unwrap());
    let err = delete(&mut engine, v1).unwrap_err();
    assert_eq!(
        err,
        EngineError::ResourceHasLiveInstances {
            resource_key: v1,
            live_instances: 1
        }
    );
    assert_eq!(
        err.problem_kind(),
        crate::problem::ProblemKind::InvalidState
    );
    // A suspended instance is live too.
    engine
        .apply_command(Command::SuspendInstance { instance_key: pi })
        .unwrap();
    assert!(delete(&mut engine, v1).is_err());
    engine
        .apply_command(Command::ResumeInstance { instance_key: pi })
        .unwrap();
    engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    delete(&mut engine, v1).unwrap();
    assert!(!engine.state().processes.contains_key("orders"));
    assert!(create(&mut engine, None).is_err());
}

#[test]
fn start_subscriptions_and_timers_of_the_deleted_version_are_retracted() {
    let def = ProcessBuilder::new("triggered")
        .message_start_event("m", "kick")
        .timer_start_event_cycle("t", 5_000)
        .end_event("me")
        .end_event("te")
        .connect("m", "me")
        .connect("t", "te")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command_at(Command::DeployProcess(def), 1_000)
        .unwrap();
    let key = engine.state().processes["triggered"].key;
    assert!(!engine.state().message_start_subscriptions.is_empty());
    assert!(!engine.state().start_timers.is_empty());
    delete(&mut engine, key).unwrap();
    assert!(engine.state().message_start_subscriptions.is_empty());
    assert!(engine.state().start_timers.is_empty());
    // Neither start path creates an instance any more.
    engine.correlate_message("kick", "", BTreeMap::new(), 2_000);
    engine.trigger_timers(100_000);
    assert_eq!(engine.state().instances.len(), 0);
}

#[test]
fn tombstone_keeps_an_out_of_order_deploy_copy_from_resurrecting_the_version() {
    let mut engine = Engine::new();
    let deploy_events = engine
        .apply_command(Command::DeployProcess(orders("a")))
        .unwrap();
    let key = engine.state().processes["orders"].key;
    let deleted = delete(&mut engine, key).unwrap();
    // A replica that installs the durable deploy copy after the deletion
    // (or a re-seed) must not bring the version back.
    engine.install_deployment_if_newer(&deploy_events);
    assert!(engine.state().process_by_key(key).is_none());
    // A seeded replica that already holds the version drops it.
    let mut replica = Engine::new();
    replica.install_deployment(&deploy_events);
    assert!(replica.state().process_by_key(key).is_some());
    replica.install_deployment(&engine.state().resource_deletion_seed());
    assert!(replica.state().process_by_key(key).is_none());
    assert_eq!(engine.state().resource_deletion_seed(), deleted);
    // Replay of the log converges on the same state.
    let replayed = Engine::replay(deploy_events.iter().chain(deleted.iter()).cloned());
    assert_eq!(replayed.state().processes, engine.state().processes);
    assert_eq!(
        replayed.state().deleted_resources,
        engine.state().deleted_resources
    );
}

#[test]
fn deletion_never_advances_the_key_allocator() {
    let mut engine = Engine::new();
    let key = deploy(&mut engine, orders("a"));
    let deleted = Event::ResourceDeleted {
        resource_key: key + 1_000,
        kind: DeletedResourceKind::Form,
    };
    assert!(deleted.is_non_minting_deletion());
    assert!(deleted.is_deployment());
    let mut next = 0;
    deleted.advance_allocator(0, &mut next);
    assert_eq!(next, 0);
}

#[test]
fn deleting_forms_resources_and_drgs_re_points_latest() {
    let mut engine = Engine::new();
    let form = |schema: &str| crate::command::FormResource {
        id: "f".to_string(),
        resource_name: "f.form".to_string(),
        schema: schema.to_string(),
        version_tag: None,
    };
    engine
        .apply_command(Command::DeployForms(vec![form(r#"{"id":"f","a":1}"#)]))
        .unwrap();
    let f1 = engine.state().forms["f"].key;
    engine
        .apply_command(Command::DeployForms(vec![form(r#"{"id":"f","a":2}"#)]))
        .unwrap();
    let f2 = engine.state().forms["f"].key;
    assert_eq!(
        delete(&mut engine, f2).unwrap(),
        vec![Event::ResourceDeleted {
            resource_key: f2,
            kind: DeletedResourceKind::Form
        }]
    );
    assert_eq!(engine.state().forms["f"].key, f1);
    delete(&mut engine, f1).unwrap();
    assert!(engine.state().forms.is_empty() && engine.state().form_versions.is_empty());

    let resource = |content: &str| crate::command::GenericResource {
        resource_id: "p.md".to_string(),
        resource_name: "p.md".to_string(),
        content: content.to_string(),
        version_tag: None,
    };
    engine
        .apply_command(Command::DeployGenericResources(vec![resource("# v1")]))
        .unwrap();
    let r1 = engine.state().resources["p.md"].key;
    delete(&mut engine, r1).unwrap();
    assert!(engine.state().resources.is_empty());

    engine
        .apply_command(Command::DeployDecisionRequirements(vec![greeting_dmn()]))
        .unwrap();
    let drg = engine.state().decision_requirements["drg"].key;
    let decision = engine.state().decisions["greeting"].key;
    // A decision key is not a deletable resource (the DRG is).
    assert_eq!(
        delete(&mut engine, decision).unwrap_err(),
        EngineError::ResourceNotFound {
            resource_key: decision
        }
    );
    assert_eq!(
        delete(&mut engine, drg).unwrap(),
        vec![Event::ResourceDeleted {
            resource_key: drg,
            kind: DeletedResourceKind::DecisionRequirements
        }]
    );
    assert!(engine.state().decision_requirements.is_empty());
    assert!(engine.state().decisions.is_empty());
    assert!(engine.state().decision_versions.is_empty());
}

/// #1954: the per-partition copy a deciding node proposes through every
/// other partition's Raft log. It applies the tombstone at its own log
/// position (a `CreateInstance` ordered before it still finds the definition),
/// then is an idempotent no-op on retry, and a create ordered after it is
/// deterministically rejected on every replica.
#[test]
fn distributed_copy_applies_in_log_order_and_is_idempotent() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    // Committed before the copy: still applies.
    create(&mut engine, Some(v1)).unwrap();
    let copy = || Command::DeleteResource {
        resource_key: v1,
        distributed: Some(DeletedResourceKind::Process),
    };
    assert_eq!(
        engine.apply_command(copy()).unwrap(),
        vec![Event::ResourceDeleted {
            resource_key: v1,
            kind: DeletedResourceKind::Process
        }]
    );
    assert!(engine.state().process_by_key(v1).is_none());
    // A retry finds the tombstone and emits nothing.
    assert_eq!(engine.apply_command(copy()).unwrap(), Vec::<Event>::new());
    // Ordered after the copy: rejected, identically on every replica.
    assert!(create(&mut engine, Some(v1)).is_err());
    // A copy of a resource this partition never held still records the
    // tombstone, so an out-of-order deploy copy cannot resurrect it.
    let copy_form = Command::DeleteResource {
        resource_key: 777,
        distributed: Some(DeletedResourceKind::Form),
    };
    assert_eq!(engine.apply_command(copy_form).unwrap().len(), 1);
    assert!(engine.state().deleted_resources.contains_key(&777));
}
