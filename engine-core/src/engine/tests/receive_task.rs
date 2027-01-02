//! #2751: a `receiveTask` with a `messageRef` waits for the message (Zeebe
//! parity) instead of running as a pass-through — including attached boundary
//! events and multi-instance.
use super::*;

const NS: &str = r#"xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0""#;

fn deploy(xml: &str) -> Engine {
    let process = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process))
        .unwrap();
    engine
}

fn start(engine: &mut Engine, variables: &[(&str, Value)]) -> Key {
    engine
        .apply_command_at(Command::create_instance_with("p", vars(variables)), 1_000)
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap()
}

fn open_subs(engine: &Engine, name: &str) -> Vec<String> {
    engine
        .message_subscriptions()
        .into_iter()
        .filter(|s| s.message_name == name && s.state == state::MessageSubscriptionState::Open)
        .map(|s| s.correlation_key.clone())
        .collect()
}

fn completed(events: &[Event], id: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(e, Event::ElementCompleted { element_id, .. } if element_id == id))
}

fn message(id: &str, name: &str, key: &str) -> String {
    format!(
        r#"<bpmn:message id="{id}" name="{name}"><bpmn:extensionElements><zeebe:subscription correlationKey="{key}" /></bpmn:extensionElements></bpmn:message>"#
    )
}

// zeebe-cells: element:ReceiveTask
#[test]
fn receive_task_waits_for_its_message_then_completes() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=orderId")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(&mut engine, &[("orderId", Value::Str("A".into()))]);

    // RED before #2751: the receive task was a pass-through and the instance
    // completed immediately without any subscription.
    assert!(!engine.is_completed(instance_key));
    assert_eq!(open_subs(&engine, "go"), vec!["A".to_string()]);

    let fired = engine.correlate_message("go", "B", BTreeMap::new(), 0);
    assert!(!completed(&fired, "wait"));
    assert!(!engine.is_completed(instance_key));

    let fired = engine.correlate_message(
        "go",
        "A",
        BTreeMap::from([("paid".to_string(), Value::Bool(true))]),
        0,
    );
    assert!(completed(&fired, "wait"));
    assert!(fired.iter().any(|e| matches!(
        e,
        Event::VariablesUpdated { variables, .. } if variables.get("paid") == Some(&Value::Bool(true))
    )));
    assert!(engine.is_completed(instance_key));
    assert_eq!(
        crate::model::ElementKind::ReceiveTask {
            message_name: "go".into(),
            correlation_key: "orderId".into(),
        }
        .type_name(),
        "RECEIVE_TASK"
    );
}

#[test]
fn interrupting_message_boundary_on_receive_task_withdraws_its_subscription() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:boundaryEvent id="b" attachedToRef="wait"><bpmn:messageEventDefinition messageRef="C" /></bpmn:boundaryEvent>
          <bpmn:endEvent id="e" />
          <bpmn:endEvent id="cancelled" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
          <bpmn:sequenceFlow id="f2" sourceRef="b" targetRef="cancelled" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=k"),
        message("C", "cancel", "=k")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(&mut engine, &[("k", Value::Str("A".into()))]);
    assert_eq!(open_subs(&engine, "go"), vec!["A".to_string()]);
    assert_eq!(open_subs(&engine, "cancel"), vec!["A".to_string()]);

    let fired = engine.correlate_message("cancel", "A", BTreeMap::new(), 0);
    assert!(completed(&fired, "cancelled"));
    assert!(!completed(&fired, "wait"));
    assert!(engine.is_completed(instance_key));
    let withdrawn = fired
        .iter()
        .filter(|e| matches!(e, Event::MessageSubscriptionCanceled { .. }))
        .count();
    assert_eq!(withdrawn, 1, "only the task's own subscription was open");
    // The task's own subscription was withdrawn with the task.
    assert!(open_subs(&engine, "go").is_empty());
    let fired = engine.correlate_message("go", "A", BTreeMap::new(), 0);
    assert!(!fired
        .iter()
        .any(|e| matches!(e, Event::MessageCorrelated { .. })));
}

/// Interrupting the task withdraws its own subscription and the one of its
/// other boundary event, each exactly once.
#[test]
fn interrupted_receive_task_withdraws_each_subscription_once() {
    let process = ProcessBuilder::new("p")
        .start_event("s")
        .receive_task("wait", "go", "k")
        .message_boundary_event("b", "wait", "cancel", "k")
        .timer_boundary_event("t", "wait", 5_000)
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .connect("b", "e")
        .connect("t", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process))
        .unwrap();
    start(&mut engine, &[("k", Value::Str("A".into()))]);
    let open: BTreeSet<Key> = engine
        .message_subscriptions()
        .iter()
        .map(|s| s.key)
        .collect();
    assert_eq!(open.len(), 2);
    let fired = engine.trigger_timers(6_000);
    let withdrawn: Vec<Key> = fired
        .iter()
        .filter_map(|e| match e {
            Event::MessageSubscriptionCanceled {
                subscription_key, ..
            } => Some(*subscription_key),
            _ => None,
        })
        .collect();
    assert_eq!(withdrawn.len(), 2, "{fired:?}");
    assert_eq!(withdrawn.into_iter().collect::<BTreeSet<_>>(), open);
}

/// A receive task that got its message but failed its output mapping rests on an
/// incident. Interrupting it then leaves its settled subscription `Correlated`.
#[test]
fn interrupting_a_correlated_receive_task_keeps_its_subscription_correlated() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M">
            <bpmn:extensionElements><zeebe:ioMapping>
              <zeebe:output source="=assert(missing, missing != null)" target="out" />
            </zeebe:ioMapping></bpmn:extensionElements>
          </bpmn:receiveTask>
          <bpmn:boundaryEvent id="t" attachedToRef="wait">
            <bpmn:timerEventDefinition><bpmn:timeDuration>PT5S</bpmn:timeDuration></bpmn:timerEventDefinition>
          </bpmn:boundaryEvent>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
          <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=k")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(&mut engine, &[("k", Value::Str("A".into()))]);
    let fired = engine.correlate_message("go", "A", BTreeMap::new(), 2_000);
    assert!(
        fired
            .iter()
            .any(|e| matches!(e, Event::IncidentRaised { .. })),
        "{fired:?}"
    );
    let fired = engine.trigger_timers(7_000);
    assert!(engine.is_completed(instance_key), "{fired:?}");
    assert!(!fired
        .iter()
        .any(|e| matches!(e, Event::MessageSubscriptionCanceled { .. })));
    assert_eq!(
        engine.message_subscriptions()[0].state,
        state::MessageSubscriptionState::Correlated
    );
}

#[test]
fn timer_boundary_on_receive_task_fires_and_correlation_disarms_it() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:boundaryEvent id="t" attachedToRef="wait"><bpmn:timerEventDefinition><bpmn:timeDuration>PT5S</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:boundaryEvent>
          <bpmn:endEvent id="e" />
          <bpmn:endEvent id="late" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
          <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="late" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=k")
    );
    // Timer wins: the task is interrupted and its subscription withdrawn.
    let mut engine = deploy(&xml);
    let a = start(&mut engine, &[("k", Value::Str("A".into()))]);
    let fired = engine.trigger_timers(6_000);
    assert!(completed(&fired, "late"));
    assert!(engine.is_completed(a));
    assert!(open_subs(&engine, "go").is_empty());

    // Message wins: the timer is disarmed with the task's completion.
    let mut engine = deploy(&xml);
    let b = start(&mut engine, &[("k", Value::Str("B".into()))]);
    let fired = engine.correlate_message("go", "B", BTreeMap::new(), 0);
    assert!(completed(&fired, "e"));
    assert!(engine.is_completed(b));
    assert!(engine.trigger_timers(60_000).is_empty());
}

#[test]
fn multi_instance_receive_task_waits_for_one_message_per_element() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M">
            <bpmn:multiInstanceLoopCharacteristics>
              <bpmn:extensionElements>
                <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
              </bpmn:extensionElements>
            </bpmn:multiInstanceLoopCharacteristics>
          </bpmn:receiveTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=item")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(
        &mut engine,
        &[(
            "items",
            Value::List(vec![Value::Str("x".into()), Value::Str("y".into())]),
        )],
    );
    let mut keys = open_subs(&engine, "go");
    keys.sort();
    assert_eq!(keys, vec!["x".to_string(), "y".to_string()]);

    engine.correlate_message("go", "x", BTreeMap::new(), 0);
    assert!(!engine.is_completed(instance_key));
    engine.correlate_message("go", "y", BTreeMap::new(), 0);
    assert!(engine.is_completed(instance_key));
}

fn mi_xml(output: &str, key: &str) -> String {
    format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M">
            <bpmn:multiInstanceLoopCharacteristics>
              <bpmn:extensionElements>
                <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" outputCollection="results" outputElement="{output}" />
              </bpmn:extensionElements>
            </bpmn:multiInstanceLoopCharacteristics>
          </bpmn:receiveTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", key)
    )
}

fn results_of(events: &[Event]) -> Option<Value> {
    events.iter().rev().find_map(|e| match e {
        Event::VariablesUpdated { variables, .. } => variables.get("results").cloned(),
        Event::ScopedVariablesUpdated { variables, .. } => variables.get("results").cloned(),
        _ => None,
    })
}

/// #2751 review: a multi-instance receive task's payload is the child's
/// completion variables, so `outputElement` collects the correlated result.
#[test]
fn multi_instance_receive_task_collects_payload_into_output_collection() {
    let mut engine = deploy(&mi_xml("=result", "=item"));
    let instance_key = start(
        &mut engine,
        &[(
            "items",
            Value::List(vec![Value::Str("x".into()), Value::Str("y".into())]),
        )],
    );
    engine.correlate_message(
        "go",
        "x",
        BTreeMap::from([("result".to_string(), Value::Int(1))]),
        0,
    );
    let fired = engine.correlate_message(
        "go",
        "y",
        BTreeMap::from([("result".to_string(), Value::Int(2))]),
        0,
    );
    assert!(engine.is_completed(instance_key));
    assert_eq!(
        results_of(&fired),
        Some(Value::List(vec![Value::Int(1), Value::Int(2)])),
        "{fired:?}"
    );
}

/// #2751 review: with output mappings the payload is task-local; only the
/// mapped target reaches the process scope.
#[test]
fn receive_task_payload_is_local_when_output_mappings_exist() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M">
            <bpmn:extensionElements><zeebe:ioMapping><zeebe:output source="=raw + 1" target="mapped" /></zeebe:ioMapping></bpmn:extensionElements>
          </bpmn:receiveTask>
          <bpmn:userTask id="hold" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="hold" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=k")
    );
    let mut engine = deploy(&xml);
    start(&mut engine, &[("k", Value::Str("A".into()))]);
    let fired = engine.correlate_message(
        "go",
        "A",
        BTreeMap::from([("raw".to_string(), Value::Int(41))]),
        0,
    );
    assert!(completed(&fired, "wait"), "{fired:?}");
    let root_writes: Vec<&BTreeMap<String, Value>> = fired
        .iter()
        .filter_map(|e| match e {
            Event::VariablesUpdated { variables, .. } => Some(variables),
            _ => None,
        })
        .collect();
    assert!(
        root_writes
            .iter()
            .any(|v| v.get("mapped") == Some(&Value::Int(42))),
        "{fired:?}"
    );
    assert!(
        root_writes.iter().all(|v| !v.contains_key("raw")),
        "{fired:?}"
    );
}

/// #2751 review: resolving a failed `outputElement` retries the completion; it
/// must not reopen the subscription and demand a second message.
#[test]
fn resolving_receive_task_output_element_incident_retries_completion() {
    let mut engine = deploy(&mi_xml("=item + substring(suffix, 1)", "=item"));
    let instance_key = start(
        &mut engine,
        &[("items", Value::List(vec![Value::Str("x".into())]))],
    );
    engine.correlate_message("go", "x", BTreeMap::new(), 0);
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "outputElement fails");
    let incident_key = incidents[0].key;
    engine
        .apply_command(Command::SetVariables {
            scope_key: instance_key,
            variables: vars(&[("suffix", Value::Str("!".into()))]),
            local: false,
        })
        .unwrap();
    engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert!(
        open_subs(&engine, "go").is_empty(),
        "no reopened subscription"
    );
    assert!(engine.is_completed(instance_key));
}

/// #2751 review: a correlation-key failure parks the task; resolving it
/// re-runs the activation body (opening the subscription), never `Complete`.
#[test]
fn resolving_receive_task_correlation_key_incident_reopens_the_wait() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=substring(k, 1)")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(&mut engine, &[]);
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "correlation key fails");
    let incident_key = incidents[0].key;
    engine
        .apply_command(Command::SetVariables {
            scope_key: instance_key,
            variables: vars(&[("k", Value::Str("A".into()))]),
            local: false,
        })
        .unwrap();
    engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert!(!engine.is_completed(instance_key));
    assert_eq!(open_subs(&engine, "go"), vec!["A".to_string()]);
    engine.correlate_message("go", "A", BTreeMap::new(), 0);
    assert!(engine.is_completed(instance_key));
}

/// #2751 review: a receive task directly in an ad-hoc sub-process would be
/// catalogued as a pass-through tool and skip its wait, so deploy rejects it.
#[test]
fn receive_task_inside_adhoc_subprocess_is_rejected_at_deploy() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>
            <bpmn:serviceTask id="tool"><bpmn:extensionElements><zeebe:taskDefinition type="tool" /></bpmn:extensionElements></bpmn:serviceTask>
            <bpmn:receiveTask id="wait" messageRef="M" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f1" sourceRef="agent" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=k")
    );
    let err = crate::bpmn::parse_bpmn(&xml).expect_err("rejected");
    assert!(
        format!("{err:?}").contains("receive task (wait)"),
        "{err:?}"
    );
}

/// #2751 review: migrating a waiting multi-instance receive task to a target
/// with a different message name reconciles each CHILD's own subscription
/// (keyed by its `inputElement`), so the target's message completes it.
#[test]
fn migrating_multi_instance_receive_task_reconciles_child_subscriptions() {
    let source = |id: &str, msg: &str| {
        let xml = format!(
            r#"<bpmn:definitions {NS}>{}
            <bpmn:process id="{id}">
              <bpmn:startEvent id="s" />
              <bpmn:receiveTask id="wait" messageRef="M">
                <bpmn:multiInstanceLoopCharacteristics>
                  <bpmn:extensionElements>
                    <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
                  </bpmn:extensionElements>
                </bpmn:multiInstanceLoopCharacteristics>
              </bpmn:receiveTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
              <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
            </bpmn:process></bpmn:definitions>"#,
            message("M", msg, "=item")
        );
        crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
    };
    let mut engine = Engine::new();
    deploy_for_migration(&mut engine, source("p", "old"));
    let target_key = deploy_for_migration(&mut engine, source("q", "new"));
    let inst = start(
        &mut engine,
        &[(
            "items",
            Value::List(vec![Value::Str("x".into()), Value::Str("y".into())]),
        )],
    );
    engine
        .apply_command(Command::migrate_instance(
            inst,
            target_key,
            vec![("wait".to_string(), "wait".to_string())],
        ))
        .unwrap();
    assert!(
        open_subs(&engine, "old").is_empty(),
        "stale subscriptions remain"
    );
    let mut keys = open_subs(&engine, "new");
    keys.sort();
    assert_eq!(keys, vec!["x".to_string(), "y".to_string()]);
    engine.correlate_message("new", "x", BTreeMap::new(), 0);
    engine.correlate_message("new", "y", BTreeMap::new(), 0);
    assert!(engine.is_completed(inst));
}

/// #2751 rolling-upgrade gate: a receive-task definition is an element kind a
/// pre-#2751 binary cannot decode, so every command, record and state that
/// holds one is classified (the host derives the `receive-task-v1` peer
/// requirement and cluster-version stamp from it), and the partition latch is
/// one-way and survives a snapshot round-trip. A messageRef-less pass-through
/// `receiveTask` decodes everywhere and is never classified.
#[test]
fn receive_task_definitions_are_classified_for_the_rolling_upgrade_gate() {
    let waiting = crate::bpmn::parse_bpmn(&format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=orderId")
    ))
    .unwrap()
    .remove(0);
    let inert = crate::bpmn::parse_bpmn(&format!(
        r#"<bpmn:definitions {NS}>
        <bpmn:process id="q">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
        </bpmn:process></bpmn:definitions>"#
    ))
    .unwrap()
    .remove(0);
    assert!(waiting.carries_receive_task());
    assert!(!inert.carries_receive_task());

    // Every deploy command shape.
    assert!(Command::DeployProcess(waiting.clone()).carries_receive_task());
    assert!(!Command::DeployProcess(inert.clone()).carries_receive_task());
    assert!(Command::DeployResources(vec![inert.clone(), waiting.clone()]).carries_receive_task());
    assert!(!Command::DeployResources(vec![inert.clone()]).carries_receive_task());
    let bundle = |processes| {
        Command::DeployBundle(crate::command::DeploymentBundle {
            processes,
            ..Default::default()
        })
    };
    assert!(bundle(vec![waiting.clone()]).carries_receive_task());
    assert!(!bundle(vec![inert.clone()]).carries_receive_task());
    assert!(!Command::TriggerTimers { now: 1 }.carries_receive_task());

    // Install records, published and staged (nested).
    let mut source = Engine::new();
    let deployed = source
        .apply_command(Command::DeployProcess(waiting.clone()))
        .unwrap();
    let record = deployed
        .iter()
        .find(|e| matches!(e, Event::ProcessDeployed { .. }))
        .unwrap()
        .clone();
    assert!(record.carries_receive_task());
    let install = |events| Command::InstallDeployment {
        events,
        stage: crate::InstallStage::Publish,
        fragment: None,
    };
    assert!(install(vec![record.clone()]).carries_receive_task());
    let staged = Event::DeploymentInstallStaged {
        records: vec![Event::DeploymentInstallStaged {
            records: vec![record.clone()],
            unit: 1,
            seq: 0,
            marked: false,
        }],
        unit: 1,
        seq: 0,
        marked: false,
    };
    assert!(staged.carries_receive_task());
    assert!(install(vec![staged.clone()]).carries_receive_task());
    assert!(!install(Vec::new()).carries_receive_task());

    // The partition latch: off until a receive-task definition is applied or
    // staged, then one-way through a snapshot round-trip.
    assert!(!Engine::new().receive_task_required());
    let mut inert_engine = Engine::new();
    inert_engine
        .apply_command(Command::DeployProcess(inert))
        .unwrap();
    assert!(!inert_engine.receive_task_required());
    assert!(source.receive_task_required());
    assert!(Engine::from_snapshot(source.snapshot()).receive_task_required());
    let mut staging = Engine::new();
    staging.state.receive_task_latched = false;
    crate::state::apply(&mut staging.state, &staged);
    assert!(staging.state.receive_task_latched);
    assert!(staging.receive_task_required());
    // A state restored from a snapshot written before the latch existed
    // re-derives the requirement from its deployed definitions.
    let mut legacy = source.snapshot();
    legacy.state.receive_task_latched = false;
    assert!(Engine::from_snapshot(legacy).receive_task_required());
}
