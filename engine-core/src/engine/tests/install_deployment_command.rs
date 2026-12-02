//! `Command::InstallDeployment` (#2284): deployments reach partitions other
//! than 0 through each partition's own replicated log. The command's outcome
//! must depend on the command alone (never on replica-local state), apply late
//! older records in log order without regressing newer ones, and never reject.
use super::*;

fn deployed_key(events: &[Event]) -> Key {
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
}

/// A second version of `linear_with_task`'s `order` process.
fn order_v2() -> ProcessDefinition {
    ProcessBuilder::new("order")
        .start_event("start")
        .service_task("charge", "payment-v2")
        .end_event("end")
        .connect("start", "charge")
        .connect("charge", "end")
        .build()
        .unwrap()
}

fn install(engine: &mut Engine, events: &[Event]) -> Vec<Event> {
    engine
        .apply_command(Command::InstallDeployment {
            events: events.to_vec(),
        })
        .expect("an install is never rejected")
}

#[test]
fn install_emits_every_deployment_record_and_drops_the_rest() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    // A non-deployment record riding along is not installed.
    let mut carried = deployed.clone();
    carried.push(Event::ProcessInstanceCompleted {
        instance_key: crate::compose_key(0, 99),
    });
    let mut p1 = Engine::with_partition(1);
    let emitted = install(&mut p1, &carried);
    let expected: Vec<Event> = deployed
        .iter()
        .filter(|e| e.is_deployment())
        .cloned()
        .collect();
    assert_eq!(emitted, expected);
    // The definition is now creatable on partition 1, minting a partition-1 key.
    let created = p1.apply_command(Command::create_instance("order")).unwrap();
    let instance = created.iter().find_map(|e| e.instance_key()).unwrap();
    assert_eq!(crate::partition_of(instance), 1);
}

#[test]
fn install_outcome_does_not_depend_on_what_the_replica_already_holds() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    // One replica already holds the definition (e.g. an out-of-log copy from
    // before the upgrade boundary); the other does not. Both journal the same
    // records, so their chain digests agree.
    let mut holding = Engine::with_partition(1);
    holding.install_deployment(&deployed);
    let mut empty = Engine::with_partition(1);
    assert_eq!(
        install(&mut holding, &deployed),
        install(&mut empty, &deployed)
    );
    // Re-installing is idempotent for state and still emits the same records.
    let again = install(&mut empty, &deployed);
    assert_eq!(again, install(&mut holding, &deployed));
    assert_eq!(
        empty.state().process_versions.len(),
        holding.state().process_versions.len()
    );
}

#[test]
fn a_late_older_deployment_installs_without_regressing_the_latest() {
    let mut p0 = Engine::new();
    let v1 = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let v2 = p0
        .apply_command(Command::DeployProcess(order_v2()))
        .unwrap();
    let (k1, k2) = (deployed_key(&v1), deployed_key(&v2));

    // The partition's log delivers v2 first, then the late v1.
    let mut p1 = Engine::with_partition(1);
    install(&mut p1, &v2);
    install(&mut p1, &v1);

    // The latest stays v2 …
    let latest = p1.apply_command(Command::create_instance("order")).unwrap();
    assert!(latest.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == k2
    )));
    // … and the late v1 is still creatable by its key.
    let mut by_key = Command::create_instance("order");
    if let Command::CreateInstance {
        process_definition_key,
        ..
    } = &mut by_key
    {
        *process_definition_key = Some(k1);
    }
    let older = p1.apply_command(by_key).unwrap();
    assert!(older.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == k1
    )));
}

#[test]
fn a_late_older_suspension_change_never_overrides_a_newer_one() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let key = deployed_key(&deployed);
    let suspend = p0
        .apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: key,
            suspended: true,
        })
        .unwrap();
    let resume = p0
        .apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: key,
            suspended: false,
        })
        .unwrap();

    // In order: suspended, then resumed.
    let mut ordered = Engine::with_partition(1);
    install(&mut ordered, &deployed);
    install(&mut ordered, &suspend);
    assert!(matches!(
        ordered.apply_command(Command::create_instance("order")),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));
    install(&mut ordered, &resume);
    assert!(ordered
        .apply_command(Command::create_instance("order"))
        .is_ok());

    // Out of order: the late, older suspension does not re-suspend.
    let mut late = Engine::with_partition(1);
    install(&mut late, &deployed);
    install(&mut late, &resume);
    install(&mut late, &suspend);
    assert!(late
        .apply_command(Command::create_instance("order"))
        .is_ok());
}

#[test]
fn an_installed_decision_evaluates_on_the_receiving_partition() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployDecisionRequirements(vec![greeting_dmn()]))
        .unwrap();
    let mut p1 = Engine::with_partition(1);
    install(&mut p1, &deployed);
    let mut vars = BTreeMap::new();
    vars.insert("lang".to_string(), Value::Str("de".into()));
    let evaluated = p1
        .apply_command(Command::EvaluateDecision {
            decision: crate::command::DecisionReference::Id("greeting".to_string()),
            variables: vars,
        })
        .unwrap();
    assert!(evaluated
        .iter()
        .any(|e| matches!(e, Event::DecisionEvaluated { failure: None, .. })));
}

#[test]
fn an_empty_or_foreign_install_is_accepted_and_emits_nothing() {
    let mut p1 = Engine::with_partition(1);
    assert!(install(&mut p1, &[]).is_empty());
    let foreign = [Event::ProcessInstanceCompleted {
        instance_key: crate::compose_key(0, 7),
    }];
    assert!(install(&mut p1, &foreign).is_empty());
}
