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

/// A budget-parked multi-instance CALL-ACTIVITY child must, on resolution,
/// apply its input mappings exactly once (#2301 review): they are owned by the
/// child spawn, so the activation redrive must not apply them as well.
#[test]
fn budget_resolution_applies_mi_call_activity_inputs_once() {
    let callee = crate::model::ProcessBuilder::new("callee")
        .start_event("cs")
        .service_task("cw", "callee-work")
        .end_event("ce")
        .connect("cs", "cw")
        .connect("cw", "ce")
        .build()
        .unwrap();
    let def = crate::model::ProcessBuilder::new("mi-call")
        .start_event("start")
        .call_activity("each", "callee")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .with_io(
            "each",
            crate::model::IoMapping {
                inputs: vec![crate::model::Mapping {
                    source: "=n + 1".to_string(),
                    target: "n".to_string(),
                }],
                outputs: vec![],
            },
        )
        .end_event("done")
        .connect("start", "each")
        .connect("each", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(10);
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let items = Value::List((0..20).map(Value::Int).collect());
    engine
        .apply_command(Command::create_instance_with(
            "mi-call",
            vars(&[("items", items), ("n", Value::Int(1))]),
        ))
        .unwrap();
    let mut rounds = 0;
    let mut saw_budget = false;
    loop {
        let incidents = engine.active_incidents();
        if incidents.is_empty() {
            break;
        }
        assert!(incidents
            .iter()
            .all(|i| i.kind == state::IncidentKind::StepBudgetExceeded));
        saw_budget = true;
        let keys: Vec<_> = incidents.iter().map(|i| i.key).collect();
        for k in keys {
            engine.apply_command(Command::resolve_incident(k)).unwrap();
        }
        rounds += 1;
        assert!(rounds < 1000, "resolution must make progress");
    }
    assert!(saw_budget, "the fan-out must exhaust the budget");
    let jobs = engine.activate_jobs("callee-work", "W", 100, 60_000, 0);
    assert_eq!(jobs.len(), 20, "every child spawned its callee");
    for job in &jobs {
        assert_eq!(
            job.variables.get("n"),
            Some(&Value::Int(2)),
            "input mappings applied exactly once"
        );
    }
}

/// A resumed (re-driven) multi-instance child activation is an activation
/// too (#2301 review): it must be charged to the budget, never bypass it.
/// With the budget spent, resolution re-parks the child instead of running it.
#[test]
fn a_resumed_multi_instance_child_is_charged_to_the_budget() {
    let xml = format!(
        r#"<bpmn:definitions {NS} xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"><bpmn:process id="mi" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:task id="t">
            <bpmn:multiInstanceLoopCharacteristics>
              <bpmn:extensionElements>
                <zeebe:loopCharacteristics inputCollection="=for i in 1..20 return i" inputElement="x" />
              </bpmn:extensionElements>
            </bpmn:multiInstanceLoopCharacteristics>
          </bpmn:task>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
          <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#
    );
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(5);
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
        ))
        .unwrap();
    engine
        .apply_command(Command::create_instance_with("mi", vars(&[])))
        .unwrap();
    let parked = engine.active_incidents();
    assert!(!parked.is_empty(), "the fan-out must exhaust the budget");
    let incident = parked[0].clone();
    engine.set_activation_budget_for_test(0);
    let events = engine
        .apply_command(Command::resolve_incident(incident.key))
        .unwrap();
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_instance_key, .. }
                if *element_instance_key == incident.element_instance_key
        )),
        "a resumed child ran past a spent budget: {events:?}"
    );
    assert!(
        engine
            .active_incidents()
            .iter()
            .any(|i| i.kind == state::IncidentKind::StepBudgetExceeded
                && i.element_instance_key == incident.element_instance_key),
        "the resumed child must re-park on a budget incident"
    );
}

/// Only the join's OWN active budget incident parks it: an active budget
/// incident elsewhere in the same instance (a parked sibling branch) must not
/// hold back an unrelated join. `s -> fork`; branch `loop` spins `g1 <-> g2`
/// until the budget parks it; branches `a` and `b` are service tasks into the
/// parallel join `j`. Completing both jobs must fire `j` while the sibling
/// branch's incident stays active.
#[test]
fn a_join_fires_despite_a_budget_incident_on_a_sibling_branch() {
    let xml = format!(
        r#"<bpmn:definitions {NS} xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"><bpmn:process id="sib" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:parallelGateway id="fork" />
          <bpmn:exclusiveGateway id="g1" default="back" />
          <bpmn:exclusiveGateway id="g2" />
          <bpmn:endEvent id="le" />
          <bpmn:serviceTask id="a"><bpmn:extensionElements><zeebe:taskDefinition type="a" /></bpmn:extensionElements></bpmn:serviceTask>
          <bpmn:serviceTask id="b"><bpmn:extensionElements><zeebe:taskDefinition type="b" /></bpmn:extensionElements></bpmn:serviceTask>
          <bpmn:parallelGateway id="j" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="fork" />
          <bpmn:sequenceFlow id="f1" sourceRef="fork" targetRef="g1" />
          <bpmn:sequenceFlow id="f2" sourceRef="fork" targetRef="a" />
          <bpmn:sequenceFlow id="f3" sourceRef="fork" targetRef="b" />
          <bpmn:sequenceFlow id="out" sourceRef="g1" targetRef="le">
            <bpmn:conditionExpression>=stop</bpmn:conditionExpression>
          </bpmn:sequenceFlow>
          <bpmn:sequenceFlow id="back" sourceRef="g1" targetRef="g2" />
          <bpmn:sequenceFlow id="f4" sourceRef="g2" targetRef="g1" />
          <bpmn:sequenceFlow id="fa" sourceRef="a" targetRef="j" />
          <bpmn:sequenceFlow id="fb" sourceRef="b" targetRef="j" />
          <bpmn:sequenceFlow id="fe" sourceRef="j" targetRef="e" />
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
            "sib",
            vars(&[("stop", Value::Bool(false))]),
        ))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
    let incident = budget_incident(&engine);
    for job_type in ["a", "b"] {
        engine
            .apply_command(Command::activate_jobs(job_type, "w", 1, 60_000, 0))
            .unwrap();
    }
    let jobs: Vec<Key> = engine
        .state
        .jobs
        .values()
        .filter(|j| j.instance_key == inst)
        .map(|j| j.key)
        .collect();
    assert_eq!(jobs.len(), 2, "both service-task branches wait on a job");
    let mut fired = false;
    for job in jobs {
        let out = engine.apply_command(Command::complete_job(job)).unwrap();
        fired |= out
            .iter()
            .any(|e| matches!(e, Event::ElementCompleted { element_id, .. } if element_id == "j"));
    }
    assert!(fired, "the join fired despite only a sibling's incident");
    assert_eq!(budget_incident(&engine).key, incident.key);
}

/// #2370: a process forking into two calls to itself gives every child its own
/// instance key. Charged per instance, each child stays well within budget, so
/// one command grows the call tree exponentially (the depth cap of 1000 does
/// not bound fan-out). The budget is shared by the whole call tree: the drain
/// parks once the tree has run `budget` activations in total.
#[test]
fn branching_recursive_call_graph_shares_one_budget() {
    let xml = format!(
        r#"<bpmn:definitions {NS} xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"><bpmn:process id="fork" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:parallelGateway id="split" />
          <bpmn:callActivity id="a"><bpmn:extensionElements><zeebe:calledElement processId="fork" /></bpmn:extensionElements></bpmn:callActivity>
          <bpmn:callActivity id="b"><bpmn:extensionElements><zeebe:calledElement processId="fork" /></bpmn:extensionElements></bpmn:callActivity>
          <bpmn:parallelGateway id="join" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="split" />
          <bpmn:sequenceFlow id="f2" sourceRef="split" targetRef="a" />
          <bpmn:sequenceFlow id="f3" sourceRef="split" targetRef="b" />
          <bpmn:sequenceFlow id="f4" sourceRef="a" targetRef="join" />
          <bpmn:sequenceFlow id="f5" sourceRef="b" targetRef="join" />
          <bpmn:sequenceFlow id="f6" sourceRef="join" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#
    );
    const BUDGET: u32 = 200;
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(BUDGET);
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
        ))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with("fork", vars(&[])))
        .unwrap();
    let activations = events
        .iter()
        .filter(|e| matches!(e, Event::ElementActivated { .. }))
        .count();
    assert!(
        activations <= BUDGET as usize + 1,
        "the call tree ran {activations} activations past a budget of {BUDGET}"
    );
    let incidents = engine.active_incidents();
    assert!(!incidents.is_empty(), "the fan-out must exhaust the budget");
    assert!(incidents
        .iter()
        .all(|i| i.kind == state::IncidentKind::StepBudgetExceeded));
    // Each resolution re-runs one parked activation under a fresh budget,
    // which again bounds the whole subtree it grows.
    let key = incidents[0].key;
    let events = engine
        .apply_command(Command::resolve_incident(key))
        .unwrap();
    let activations = events
        .iter()
        .filter(|e| matches!(e, Event::ElementActivated { .. }))
        .count();
    assert!(activations <= BUDGET as usize + 1, "{activations}");
}

/// `parent` calls `child` once; `child` runs a chain of `len` pass-through
/// tasks. Each instance stays within a budget the call tree as a whole spends.
fn call_chain(len: usize) -> (ProcessDefinition, ProcessDefinition) {
    let mut child = ProcessBuilder::new("chain-child").start_event("cs");
    let mut prev = "cs".to_string();
    for i in 0..len {
        let id = format!("t{i}");
        child = child.exclusive_gateway(&id).connect(&prev, &id);
        prev = id;
    }
    let child = child.end_event("ce").connect(&prev, "ce").build().unwrap();
    let parent = ProcessBuilder::new("chain-parent")
        .start_event("ps")
        .call_activity("call", "chain-child")
        .end_event("pe")
        .connect("ps", "call")
        .connect("call", "pe")
        .build()
        .unwrap();
    (parent, child)
}

/// #2370: the budget semantics a command runs under are the scope set for
/// it (the stamp of its replicated entry), never a stale engine default: the
/// starting default is overwritten before every command, and the two scopes
/// really produce different events for the same command. This is an
/// engine-level property only, NOT a cross-release test: all engines here are
/// HEAD code. The cross-release (previous release <-> HEAD) RF3 test is
/// `budget_semantics_stamp_yields_identical_events_on_every_replica` in
/// `nano-server-raft`, with the previous release's real decoder.
#[test]
fn the_scope_set_per_command_overrides_the_engine_default() {
    const BUDGET: u32 = 12;
    let (parent, child) = call_chain(8);
    let log: Vec<(BudgetScope, Command)> = vec![
        (BudgetScope::Instance, Command::DeployProcess(child)),
        (BudgetScope::Instance, Command::DeployProcess(parent)),
        (
            BudgetScope::Instance,
            Command::create_instance_with("chain-parent", vars(&[])),
        ),
        (
            BudgetScope::CallTree,
            Command::create_instance_with("chain-parent", vars(&[])),
        ),
    ];
    let replica = |default: BudgetScope| {
        let mut engine = Engine::new();
        engine.set_activation_budget_for_test(BUDGET);
        engine.set_budget_scope(default);
        let mut out = Vec::new();
        for (scope, command) in &log {
            engine.set_budget_scope(*scope);
            out.push(engine.apply_command(command.clone()).unwrap());
        }
        out
    };
    let instance_default = replica(BudgetScope::Instance);
    let head_a = replica(BudgetScope::CallTree);
    assert_eq!(instance_default, head_a);

    let incident = |events: &Vec<Event>| {
        events
            .iter()
            .any(|e| matches!(e, Event::IncidentRaised { .. }))
    };
    // Per-instance: each of the two instances stays within its own budget.
    assert!(!incident(&head_a[2]), "{:?}", head_a[2]);
    // Shared: the call tree as a whole exceeds it and parks.
    assert!(incident(&head_a[3]), "{:?}", head_a[3]);
}

/// Counts the element activations a command ran.
fn activations(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::ElementActivated { .. }))
        .count()
}

/// #2391: a process whose parallel multi-instance call activity calls the
/// process itself fans out `items` children per level. Multi-instance body
/// and child creation are charged to the call tree's shared budget, so one
/// command stays bounded by the budget however wide the fan-out.
#[test]
fn multi_instance_recursive_fan_out_shares_one_budget() {
    let def = crate::model::ProcessBuilder::new("mi-fork")
        .start_event("start")
        .call_activity("each", "mi-fork")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=[1, 2, 3, 4]".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("done")
        .connect("start", "each")
        .connect("each", "done")
        .build()
        .unwrap();
    const BUDGET: u32 = 200;
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(BUDGET);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let events = engine
        .apply_command(Command::create_instance_with("mi-fork", vars(&[])))
        .unwrap();
    let ran = activations(&events);
    assert!(
        ran <= BUDGET as usize + 1,
        "the MI fan-out ran {ran} activations past a budget of {BUDGET}"
    );
    let incidents = engine.active_incidents();
    assert!(!incidents.is_empty(), "the fan-out must exhaust the budget");
    assert!(incidents
        .iter()
        .all(|i| i.kind == state::IncidentKind::StepBudgetExceeded));
    let events = engine
        .apply_command(Command::resolve_incident(incidents[0].key))
        .unwrap();
    let ran = activations(&events);
    assert!(ran <= BUDGET as usize + 1, "{ran}");
}

/// A message-start process `id` on message `go`: when `hold` it waits on a
/// job (holding its message-start lock), otherwise it runs `len` wait-free
/// gateways and ends.
fn message_started_chain(id: &str, len: usize) -> ProcessDefinition {
    let mut b = ProcessBuilder::new(id)
        .message_start_event("ms", "go")
        .exclusive_gateway("g")
        .service_task("work", "w")
        .end_event("held-end")
        .connect_when("ms", "g", "=true")
        .connect_when("g", "work", "=hold")
        .connect("work", "held-end");
    let mut prev = "g".to_string();
    for i in 0..len {
        let id = format!("t{i}");
        b = b.exclusive_gateway(&id);
        b = if i == 0 {
            b.connect_default(&prev, &id)
        } else {
            b.connect(&prev, &id)
        };
        prev = id;
    }
    b.end_event("end").connect(&prev, "end").build().unwrap()
}

fn publish_go(key: &str, hold: bool) -> Command {
    Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "go".into(),
        correlation_key: key.into(),
        variables: vars(&[("hold", Value::Bool(hold))]),
        business_id: None,
        message_key: None,
        time_to_live: Some(600_000),
        message_id: None,
        deadline: None,
    }
}

/// #2391: an ending instance releases its message-start lock, which starts
/// the next deferred message start in the SAME drain; that instance ends too
/// and starts the next. The chain of deferred starts shares one budget rather
/// than each instance getting a fresh one.
#[test]
fn deferred_message_start_chain_shares_one_budget() {
    const BUDGET: u32 = 100;
    const DEFERRED: usize = 6;
    let mut engine = Engine::new();
    engine.set_activation_budget_for_test(BUDGET);
    engine
        .apply_command(Command::DeployProcess(message_started_chain("p", 60)))
        .unwrap();
    engine
        .apply_command_at(publish_go("k", true), 1_000)
        .unwrap();
    for _ in 0..DEFERRED {
        let events = engine
            .apply_command_at(publish_go("k", false), 1_000)
            .unwrap();
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::MessageStartDeferred { .. })));
    }
    let jobs = engine.activate_jobs("w", "worker", 1, 60_000, 2_000);
    assert_eq!(jobs.len(), 1);
    let events = engine
        .apply_command_at(Command::complete_job(jobs[0].key), 2_000)
        .unwrap();
    let ran = activations(&events);
    // The holder's own tail (task completion, end event) is charged to its
    // own budget; everything the release chain started shares one.
    assert!(
        ran <= BUDGET as usize + 4,
        "the deferred-start chain ran {ran} activations past a budget of {BUDGET}"
    );
    assert!(engine
        .active_incidents()
        .iter()
        .any(|i| i.kind == state::IncidentKind::StepBudgetExceeded));
}
