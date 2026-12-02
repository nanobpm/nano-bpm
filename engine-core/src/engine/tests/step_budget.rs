//! #2301 item 6: a wait-free cycle cannot stall a command. The per-command
//! activation budget parks the offending instance under a
//! `STEP_BUDGET_EXCEEDED` incident; resolution continues with a fresh budget.
use super::*;

const NS: &str = r#"xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL""#;

/// `s -> g1`; `g1 -> end` when `stop`, else (default) `g1 -> g2 -> g1`.
fn cycle() -> ProcessDefinition {
    let xml = format!(
        r#"<bpmn:definitions {NS}><bpmn:process id="loop" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:exclusiveGateway id="g1" default="back" />
          <bpmn:exclusiveGateway id="g2" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="g1" />
          <bpmn:sequenceFlow id="out" sourceRef="g1" targetRef="e">
            <bpmn:conditionExpression>=stop</bpmn:conditionExpression>
          </bpmn:sequenceFlow>
          <bpmn:sequenceFlow id="back" sourceRef="g1" targetRef="g2" />
          <bpmn:sequenceFlow id="f2" sourceRef="g2" targetRef="g1" />
        </bpmn:process></bpmn:definitions>"#
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

fn start(engine: &mut Engine, stop: bool) -> (Key, Vec<Event>) {
    engine
        .apply_command(Command::DeployProcess(cycle()))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with(
            "loop",
            vars(&[("stop", Value::Bool(stop))]),
        ))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
    (inst, events)
}

fn budget_incident(engine: &Engine) -> state::Incident {
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "exactly one incident: {incidents:?}");
    let incident = incidents[0].clone();
    assert_eq!(incident.kind, state::IncidentKind::StepBudgetExceeded);
    assert!(
        incident.reason.contains("element activations"),
        "{}",
        incident.reason
    );
    incident
}

#[test]
fn wait_free_cycle_parks_on_a_budget_incident_and_resolution_continues() {
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(50);
    let (inst, events) = start(&mut engine, false);
    assert!(!engine.is_completed(inst));
    let first = budget_incident(&engine);
    // The parked activation rests in ACTIVATING: no `ElementActivated` for it.
    let activated = events.iter().any(|e| {
        matches!(e, Event::ElementActivated { element_instance_key, .. }
            if *element_instance_key == first.element_instance_key)
    });
    assert!(!activated, "the parked activation must stay ACTIVATING");

    // Still cycling: resolving runs one more budget and parks again.
    engine
        .apply_command(Command::resolve_incident(first.key))
        .unwrap();
    let second = budget_incident(&engine);
    assert_ne!(first.key, second.key);

    // Break the cycle, resolve: the parked gateway re-runs and exits.
    engine
        .apply_command(Command::set_variables(
            inst,
            vars(&[("stop", Value::Bool(true))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(second.key))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    assert!(engine.is_completed(inst));
}

#[test]
fn the_budget_is_per_instance_and_terminating_models_are_untouched() {
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(50);
    let (looping, _) = start(&mut engine, false);
    // A second, terminating instance in a later command is unaffected.
    let done = engine
        .apply_command(Command::create_instance_with(
            "loop",
            vars(&[("stop", Value::Bool(true))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    assert!(engine.is_completed(done));
    assert_eq!(budget_incident(&engine).instance_key, looping);
}

/// A cycle made only of joins never reaches an activation body: the join
/// firing itself is charged. `s -> j`; the inclusive join `j` loops back to
/// itself by default and exits when `stop`. Found by the bounds fuzz guard.
#[test]
fn a_cycle_of_joins_parks_on_a_budget_incident_and_resolution_continues() {
    let xml = format!(
        r#"<bpmn:definitions {NS}><bpmn:process id="joins" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:inclusiveGateway id="j" default="back" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="j" />
          <bpmn:sequenceFlow id="back" sourceRef="j" targetRef="j" />
          <bpmn:sequenceFlow id="out" sourceRef="j" targetRef="e">
            <bpmn:conditionExpression>=stop</bpmn:conditionExpression>
          </bpmn:sequenceFlow>
        </bpmn:process></bpmn:definitions>"#
    );
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(50);
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
        ))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with(
            "joins",
            vars(&[("stop", Value::Bool(false))]),
        ))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
    assert!(!engine.is_completed(inst));
    let incident = budget_incident(&engine);

    engine
        .apply_command(Command::set_variables(
            inst,
            vars(&[("stop", Value::Bool(true))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident.key))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    assert!(engine.is_completed(inst), "the re-evaluated join exits");
}

/// A join parked under an active budget incident must stay parked when a
/// later command (with a fresh budget) delivers another arrival: it may only
/// fire once the incident resolves.
#[test]
fn a_budget_parked_join_does_not_fire_on_a_later_arrival() {
    let xml = format!(
        r#"<bpmn:definitions {NS}><bpmn:process id="joins" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:inclusiveGateway id="j" default="back" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="j" />
          <bpmn:sequenceFlow id="back" sourceRef="j" targetRef="j" />
          <bpmn:sequenceFlow id="out" sourceRef="j" targetRef="e">
            <bpmn:conditionExpression>=stop</bpmn:conditionExpression>
          </bpmn:sequenceFlow>
        </bpmn:process></bpmn:definitions>"#
    );
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(50);
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
        ))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with(
            "joins",
            vars(&[("stop", Value::Bool(false))]),
        ))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
    let incident = budget_incident(&engine);
    engine
        .apply_command(Command::set_variables(
            inst,
            vars(&[("stop", Value::Bool(true))]),
        ))
        .unwrap();

    // A later command delivers another arrival at the parked join.
    let later = engine
        .apply_command(Command::ModifyInstance {
            instance_key: inst,
            activate_instructions: vec![crate::command::ActivateElementInstruction {
                element_id: "j".into(),
                ..Default::default()
            }],
            terminate_instructions: vec![],
            terminate_element_ids: vec![],
            move_instructions: vec![],
        })
        .unwrap();
    let fired = later.iter().any(|e| {
        matches!(e, Event::ElementActivated { element_instance_key, .. }
            if *element_instance_key == incident.element_instance_key)
            || matches!(e, Event::ElementCompleted { element_id, .. } if element_id == "j")
    });
    assert!(
        !fired,
        "the parked join fired past its active incident: {later:?}"
    );
    assert!(!engine.is_completed(inst));
    assert_eq!(budget_incident(&engine).key, incident.key);

    engine
        .apply_command(Command::resolve_incident(incident.key))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    assert!(engine.is_completed(inst), "resolution fires the join");
}

/// An empty multi-instance body never reaches `activate_body_with_vars`, so a
/// cycle through it must be charged at the body activation itself: `s -> t`
/// (MI over `[]`) `-> g`, `g` loops back to `t` by default, exits when `stop`.
#[test]
fn an_empty_multi_instance_cycle_parks_on_a_budget_incident_and_resolution_continues() {
    let xml = format!(
        r#"<bpmn:definitions {NS} xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="mi" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:serviceTask id="t">
            <bpmn:extensionElements><zeebe:taskDefinition type="w" /></bpmn:extensionElements>
            <bpmn:multiInstanceLoopCharacteristics>
              <bpmn:extensionElements>
                <zeebe:loopCharacteristics inputCollection="=[]" inputElement="item" />
              </bpmn:extensionElements>
            </bpmn:multiInstanceLoopCharacteristics>
          </bpmn:serviceTask>
          <bpmn:exclusiveGateway id="g" default="back" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
          <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="g" />
          <bpmn:sequenceFlow id="back" sourceRef="g" targetRef="t" />
          <bpmn:sequenceFlow id="out" sourceRef="g" targetRef="e">
            <bpmn:conditionExpression>=stop</bpmn:conditionExpression>
          </bpmn:sequenceFlow>
        </bpmn:process></bpmn:definitions>"#
    );
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(50);
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
        ))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with(
            "mi",
            vars(&[("stop", Value::Bool(false))]),
        ))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
    assert!(!engine.is_completed(inst));
    let incident = budget_incident(&engine);
    engine
        .apply_command(Command::set_variables(
            inst,
            vars(&[("stop", Value::Bool(true))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident.key))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    assert!(engine.is_completed(inst), "the re-driven body exits");
}

/// Multi-instance children are activations too (#2301 review): a parallel
/// fan-out of wait-free children must be charged per child, or a nested
/// multi-instance multiplies past the budget uncharged.
#[test]
fn multi_instance_children_are_charged_to_the_budget() {
    let xml = format!(
        r#"<bpmn:definitions {NS} xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"><bpmn:process id="mi" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:task id="t">
            <bpmn:multiInstanceLoopCharacteristics>
              <bpmn:extensionElements>
                <zeebe:loopCharacteristics inputCollection="=for i in 1..200 return i" inputElement="x" />
              </bpmn:extensionElements>
            </bpmn:multiInstanceLoopCharacteristics>
          </bpmn:task>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
          <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#
    );
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(50);
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with("mi", vars(&[])))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    assert!(
        !engine.is_completed(inst),
        "200 children must not run on a budget of 50"
    );
    let mut rounds = 0;
    while !engine.is_completed(inst) {
        let incidents = engine.active_incidents();
        assert!(!incidents.is_empty(), "parked without an incident");
        assert!(incidents
            .iter()
            .all(|i| i.kind == state::IncidentKind::StepBudgetExceeded));
        let keys: Vec<_> = incidents.iter().map(|i| i.key).collect();
        for k in keys {
            engine.apply_command(Command::resolve_incident(k)).unwrap();
        }
        rounds += 1;
        assert!(rounds < 1000, "resolution must make progress");
    }
    assert!(engine.active_incidents().is_empty());
}
