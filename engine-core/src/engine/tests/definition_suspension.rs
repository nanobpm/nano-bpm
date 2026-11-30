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
    // Creation from v2 is rejected, by key and by id (latest = v2) ...
    assert!(matches!(
        create_by_key(&mut engine, v2),
        Err(EngineError::ProcessDefinitionSuspended { process_definition_key, .. })
            if process_definition_key == v2
    ));
    assert!(matches!(
        engine.apply_command(Command::create_instance("orders")),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));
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
