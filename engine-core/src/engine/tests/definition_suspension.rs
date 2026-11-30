//! Process-definition suspension (#2177, Camunda 8.11).
use super::*;

fn deploy_two_versions(engine: &mut Engine) -> (Key, Key) {
    // Distinct task types, so the second deploy is a new version (an
    // identical redeploy is deduplicated).
    let def = |job_type: &str| {
        ProcessBuilder::new("orders")
            .start_event("start")
            .service_task("work", job_type)
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .unwrap()
    };
    let key_of = |events: Vec<Event>| {
        events
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap()
    };
    let v1 = key_of(
        engine
            .apply_command(Command::DeployProcess(def("a")))
            .unwrap(),
    );
    let v2 = key_of(
        engine
            .apply_command(Command::DeployProcess(def("b")))
            .unwrap(),
    );
    (v1, v2)
}

fn set(engine: &mut Engine, key: Key, suspended: bool) -> Vec<Event> {
    engine
        .apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: key,
            suspended,
        })
        .unwrap()
}

fn create_by_key(engine: &mut Engine, key: Key) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::CreateInstance {
        process_id: String::new(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: Some(key),
        version: None,
    })
}

#[test]
fn suspend_by_key_blocks_creation_repeat_is_noop_and_resume_unblocks() {
    let mut engine = Engine::new();
    let (v1, v2) = deploy_two_versions(&mut engine);
    // A running instance of v2, created before the suspension.
    let running = create_by_key(&mut engine, v2).unwrap();
    let running_key = running.iter().find_map(|e| e.instance_key()).unwrap();

    // Suspend v2: one change event.
    assert_eq!(
        set(&mut engine, v2, true),
        vec![Event::ProcessDefinitionSuspensionChanged {
            process_definition_key: v2,
            suspended: true,
        }]
    );
    // Creation pinned to v2 is rejected ...
    assert!(matches!(
        create_by_key(&mut engine, v2),
        Err(EngineError::ProcessDefinitionSuspended { process_definition_key, .. })
            if process_definition_key == v2
    ));
    // ... while an unpinned by-id create resolves to the highest ACTIVE
    // version (v1), per spec/process-instances.yaml.
    let by_id = engine
        .apply_command(Command::create_instance("orders"))
        .unwrap();
    assert!(by_id.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == v1
    )));
    // ... while the other version still creates, and the running instance is
    // untouched (instance suspension is a separate, explicit step).
    assert!(create_by_key(&mut engine, v1).is_ok());
    assert_eq!(
        engine.instance(running_key).unwrap().state,
        crate::state::ProcessInstanceState::Active
    );

    // Repeat suspend: idempotent, no event.
    assert!(set(&mut engine, v2, true).is_empty());

    // Resume by key: one change event, and creation works again.
    assert_eq!(
        set(&mut engine, v2, false),
        vec![Event::ProcessDefinitionSuspensionChanged {
            process_definition_key: v2,
            suspended: false,
        }]
    );
    assert!(create_by_key(&mut engine, v2).is_ok());
    // Repeat resume: idempotent, no event.
    assert!(set(&mut engine, v2, false).is_empty());
}

#[test]
fn suspending_an_unknown_definition_is_not_found() {
    let mut engine = Engine::new();
    assert!(matches!(
        engine.apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: 42,
            suspended: true,
        }),
        Err(EngineError::ProcessNotFound { .. })
    ));
}

/// The suspension is a deployment-class record: installing it on another
/// partition (the in-memory / peer deployment fan-out) and replaying a journal
/// both reproduce the suspended set, so every partition rejects creation.
#[test]
fn suspension_rides_deployment_install_and_replay() {
    let mut owner = Engine::new();
    let mut journal: Vec<Event> = Vec::new();
    let def = ProcessBuilder::new("orders")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .unwrap();
    journal.extend(owner.apply_command(Command::DeployProcess(def)).unwrap());
    let key = owner.state().processes["orders"].key;
    let suspend = set(&mut owner, key, true);
    assert!(suspend.iter().all(Event::is_deployment));
    journal.extend(suspend);

    let mut sibling = Engine::new();
    sibling.install_deployment(&journal);
    assert!(sibling.state().suspended_process_definitions.contains(&key));
    assert!(matches!(
        create_by_key(&mut sibling, key),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));

    let replayed = Engine::replay(journal);
    assert!(replayed
        .state()
        .suspended_process_definitions
        .contains(&key));
}

/// Every version suspended: an unpinned by-id create reports the suspension.
#[test]
fn by_id_create_with_every_version_suspended_is_rejected() {
    let mut engine = Engine::new();
    let (v1, v2) = deploy_two_versions(&mut engine);
    set(&mut engine, v1, true);
    set(&mut engine, v2, true);
    assert!(matches!(
        engine.apply_command(Command::create_instance("orders")),
        Err(EngineError::ProcessDefinitionSuspended { process_definition_key, .. })
            if process_definition_key == v2
    ));
}

/// A pre-retention snapshot has an empty `process_versions`; its definitions
/// (still in `processes`) must remain suspendable and resumable.
#[test]
fn legacy_snapshot_definitions_can_be_suspended_and_resumed() {
    let mut engine = Engine::new();
    let (_, v2) = deploy_two_versions(&mut engine);
    engine.state_mut().process_versions.clear();
    assert_eq!(set(&mut engine, v2, true).len(), 1);
    assert_eq!(set(&mut engine, v2, false).len(), 1);
}

fn instances_of(engine: &Engine, key: Key) -> usize {
    engine
        .state()
        .instances
        .values()
        .filter(|i| i.process_definition_key == key)
        .count()
}

/// Message and timer starts create no instance of a suspended definition.
#[test]
fn triggered_starts_skip_a_suspended_definition() {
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
    set(&mut engine, key, true);
    engine.correlate_message("kick", "", BTreeMap::new(), 2_000);
    engine.trigger_timers(6_000);
    assert_eq!(engine.state().instances.len(), 0);
    // Resumed: both start paths create again (the cycle re-armed meanwhile).
    set(&mut engine, key, false);
    engine.correlate_message("kick", "", BTreeMap::new(), 7_000);
    engine.trigger_timers(11_000);
    assert_eq!(instances_of(&engine, key), 2);
}

/// Conditional starts skip a suspended definition; pinning one is rejected.
#[test]
fn conditional_start_skips_a_suspended_definition() {
    let def = ProcessBuilder::new("cond")
        .conditional_start_event("c", "=x > 1")
        .end_event("e")
        .connect("c", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let key = engine.state().processes["cond"].key;
    set(&mut engine, key, true);
    let vars: BTreeMap<String, Value> = [("x".to_string(), Value::Int(5))].into();
    engine
        .apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars.clone(),
            process_definition_key: None,
        })
        .unwrap();
    assert_eq!(engine.state().instances.len(), 0);
    assert!(matches!(
        engine.apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars,
            process_definition_key: Some(key),
        }),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));
}

/// A call activity runs the highest active callee version, and raises a
/// called-element incident when every version is suspended.
#[test]
fn call_activity_skips_suspended_callee_versions() {
    let mut engine = Engine::new();
    let (v1, v2) = deploy_two_versions(&mut engine);
    let parent = ProcessBuilder::new("parent")
        .start_event("s")
        .call_activity("call", "orders")
        .end_event("e")
        .connect("s", "call")
        .connect("call", "e")
        .build()
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(parent))
        .unwrap();
    set(&mut engine, v2, true);
    engine
        .apply_command(Command::create_instance("parent"))
        .unwrap();
    assert_eq!(instances_of(&engine, v1), 1);
    assert_eq!(instances_of(&engine, v2), 0);

    set(&mut engine, v1, true);
    let events = engine
        .apply_command(Command::create_instance("parent"))
        .unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::IncidentRaised { kind: crate::state::IncidentKind::CalledElementError, reason, .. }
            if reason.contains("suspended")
    )));
    assert_eq!(instances_of(&engine, v1), 1);
}

/// A dispatched start delivered AFTER the receiving partition applied the
/// suspension mints no instance (the sender's check is not enough), and the
/// delivery is still recorded so a re-delivery stays deduplicated.
#[test]
fn delayed_dispatch_to_a_suspended_definition_starts_no_instance() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("orders")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let key = engine.state().processes["orders"].key;
    set(&mut engine, key, true);
    let dispatch = || Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: None,
        delivery_key: 77,
    };
    let events = engine.apply_command(dispatch()).unwrap();
    assert!(!events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RoutedDeliveryRecorded {
            delivery_key: 77,
            ..
        }
    )));
    assert_eq!(instances_of(&engine, key), 0);
    // Re-delivery after resume is still deduplicated.
    set(&mut engine, key, false);
    assert!(engine.apply_command(dispatch()).unwrap().is_empty());
    assert_eq!(instances_of(&engine, key), 0);
}
