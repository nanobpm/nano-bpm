//! #4717: an event sub-process directly inside an ad-hoc sub-process. As in
//! Zeebe (`AdHocSubProcessProcessor` subscribes to the container's events on
//! activation) it is no tool: it is armed while the container is active, a
//! running one keeps the container open, and an interrupting one ends the
//! container's other work.
use super::*;

const NON_INTERRUPTING_SIGNAL: &str = r#"<bpmn:signalEventDefinition signalRef="Sig" />"#;

fn job_task(id: &str) -> String {
    format!(
        r#"<bpmn:serviceTask id="{id}"><bpmn:extensionElements><zeebe:taskDefinition type="{id}" /></bpmn:extensionElements></bpmn:serviceTask>"#
    )
}

fn compensable(id: &str) -> String {
    format!(
        r#"{}<bpmn:boundaryEvent id="{id}-comp" attachedToRef="{id}"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
           <bpmn:serviceTask id="undo-{id}" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="undo-{id}" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:association id="{id}-assoc" sourceRef="{id}-comp" targetRef="undo-{id}" />"#,
        job_task(id)
    )
}

/// `esp` with trigger `event`: `es -> {body_id} -> ee`.
fn esp(id: &str, interrupting: bool, event: &str, body_id: &str, body: &str) -> String {
    format!(
        r#"<bpmn:subProcess id="{id}" triggeredByEvent="true">
             <bpmn:startEvent id="{id}-s" isInterrupting="{interrupting}">{event}</bpmn:startEvent>
             {body}
             <bpmn:endEvent id="{id}-e" />
             <bpmn:sequenceFlow id="{id}-f1" sourceRef="{id}-s" targetRef="{body_id}" />
             <bpmn:sequenceFlow id="{id}-f2" sourceRef="{body_id}" targetRef="{id}-e" />
           </bpmn:subProcess>"#
    )
}

fn handler_esp(interrupting: bool, event: &str) -> String {
    esp("esp", interrupting, event, "H", &job_task("H"))
}

fn declarative(tools: &str) -> String {
    format!(
        r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='={tools}' /></bpmn:extensionElements>"#
    )
}

const AGENT: &str =
    r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>"#;

/// `s -> <host> -> next -> e`; `host` is the whole element with id `host`.
fn xml(host: &str) -> String {
    format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:signal id="Sig" name="sig" />
        <bpmn:error id="Err" errorCode="E1" />
        <bpmn:escalation id="Esc" escalationCode="X1" />
        <bpmn:message id="Msg" name="msg"><bpmn:extensionElements><zeebe:subscription correlationKey="=&quot;k&quot;" /></bpmn:extensionElements></bpmn:message>
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          {host}
          {next}
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="host" />
          <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="next" />
          <bpmn:sequenceFlow id="f3" sourceRef="next" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#,
        next = job_task("next"),
    )
}

fn adhoc(ext: &str, inner: &str) -> String {
    format!(r#"<bpmn:adHocSubProcess id="host">{ext}{inner}</bpmn:adHocSubProcess>"#)
}

fn parse(host: &str) -> ProcessDefinition {
    crate::bpmn::parse_bpmn(&xml(host)).unwrap().remove(0)
}

/// An engine that journals everything, to check replay against.
struct Run {
    engine: Engine,
    log: Vec<Event>,
    inst: Key,
}

impl Run {
    fn start(def: ProcessDefinition) -> Self {
        let mut run = Run {
            engine: Engine::new(),
            log: Vec::new(),
            inst: 0,
        };
        run.apply(Command::DeployProcess(def));
        run.inst = run
            .apply(Command::create_instance("p"))
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        run
    }

    fn apply(&mut self, command: Command) -> Vec<Event> {
        let events = self.engine.apply_command(command).unwrap();
        self.log.extend(events.clone());
        assert_eq!(
            Engine::replay(self.log.clone()).instance(self.inst),
            self.engine.instance(self.inst),
            "live and replayed state agree"
        );
        events
    }

    fn open(&self, job_type: &str) -> Vec<Key> {
        self.engine
            .state()
            .jobs
            .values()
            .filter(|j| j.job_type.as_str() == job_type && j.state.is_live())
            .map(|j| j.key)
            .collect()
    }

    fn claim(&mut self, job_type: &str) -> Key {
        let jobs = self.open(job_type);
        assert_eq!(jobs.len(), 1, "exactly one open {job_type} job");
        self.engine.activate_jobs(job_type, "w", 1, 60_000, 0);
        jobs[0]
    }

    fn complete(&mut self, job_type: &str) -> Vec<Event> {
        let job = self.claim(job_type);
        self.apply(Command::complete_job(job))
    }

    /// One agent turn activating `tools`.
    fn turn(&mut self, tools: &[&str]) {
        let job = self.claim("agent");
        self.apply(Command::complete_job_with_result(
            job,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: tools
                    .iter()
                    .map(|t| crate::model::AdHocActivateElement {
                        element_id: (*t).to_string(),
                        variables: BTreeMap::new(),
                    })
                    .collect(),
                ..Default::default()
            },
        ));
    }

    fn signal(&mut self) {
        self.apply(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "sig".into(),
            variables: BTreeMap::new(),
        });
    }

    fn armed_signals(&self) -> usize {
        self.engine
            .state()
            .signal_subscriptions
            .values()
            .filter(|s| s.state == crate::state::MessageSubscriptionState::Open)
            .count()
    }

    fn container(&self) -> Key {
        *self
            .engine
            .instance(self.inst)
            .unwrap()
            .adhoc_instances
            .keys()
            .next()
            .unwrap()
    }

    /// The container completed: the outer flow goes on, nothing is left behind.
    fn finish(&mut self) {
        assert_eq!(
            self.armed_signals(),
            0,
            "the container disarmed its triggers"
        );
        assert!(self
            .engine
            .instance(self.inst)
            .unwrap()
            .adhoc_instances
            .is_empty());
        self.complete("next");
        assert!(self.engine.is_completed(self.inst));
        let live = self.engine.state().jobs.values().any(|j| j.state.is_live());
        assert!(!live, "no job outlives the instance");
    }
}

/// The event sub-process is armed, never offered as a tool.
#[test]
fn it_is_armed_with_the_container_and_no_tool() {
    let inner = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    let def = parse(&adhoc(&declarative(r#"["A"]"#), &inner));
    let tools: Vec<_> = def.adhoc[0]
        .tools
        .iter()
        .map(|t| t.element_id.as_str())
        .collect();
    assert_eq!(tools, ["A"]);
    let mut run = Run::start(def);
    assert_eq!(run.armed_signals(), 1);
    run.complete("A");
    run.finish();
}

#[test]
fn a_running_one_keeps_the_container_open_until_it_ends() {
    let inner = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A"]"#), &inner)));
    run.signal();
    run.signal();
    let handlers = run.open("H");
    assert_eq!(handlers.len(), 2, "one run per signal, next to the tool");
    run.complete("A");
    assert!(run.open("next").is_empty());
    run.engine.activate_jobs("H", "w", 2, 60_000, 0);
    run.apply(Command::complete_job(handlers[0]));
    assert!(run.open("next").is_empty());
    run.apply(Command::complete_job(handlers[1]));
    run.finish();
}

/// It ends first: the tools still decide when the container completes.
#[test]
fn the_container_outlives_an_event_sub_process_that_ends_first() {
    let inner = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A"]"#), &inner)));
    run.signal();
    run.complete("H");
    assert!(run.open("next").is_empty());
    assert_eq!(run.armed_signals(), 1, "still armed");
    run.complete("A");
    run.finish();
}

#[test]
fn an_interrupting_one_ends_the_tools_and_then_the_container() {
    let inner = compensable("A") + &job_task("B") + &handler_esp(true, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A","B"]"#), &inner)));
    run.complete("A");
    run.signal();
    assert!(run.open("B").is_empty());
    assert_eq!(run.armed_signals(), 0);
    let container = run.container();
    let state = &run.engine.instance(run.inst).unwrap().adhoc_instances[&container];
    assert!(state.active.is_empty() && state.path_roots.is_empty());
    // An interrupted scope activates no more children.
    let refused = run.engine.apply_command(Command::ActivateAdHocActivities {
        ad_hoc_instance_key: container,
        activate_elements: vec![crate::model::AdHocActivateElement {
            element_id: "B".into(),
            variables: BTreeMap::new(),
        }],
        cancel_remaining: false,
    });
    assert!(matches!(
        refused,
        Err(EngineError::AdHocSubProcessNotFound { .. })
    ));
    run.complete("H");
    run.finish();
}

#[test]
fn an_agent_container_is_interrupted_between_and_during_turns() {
    for tools in [&[][..], &["A"][..]] {
        let inner = job_task("A") + &handler_esp(true, NON_INTERRUPTING_SIGNAL);
        let mut run = Run::start(parse(&adhoc(AGENT, &inner)));
        if !tools.is_empty() {
            run.turn(tools);
        }
        run.signal();
        assert!(run.open("agent").is_empty() && run.open("A").is_empty());
        run.complete("H");
        run.finish();
    }
}

/// A non-interrupting run leaves the agent loop alone; an agent that ends while
/// it runs completes the container once it has ended.
#[test]
fn an_agent_loop_runs_next_to_it() {
    let inner = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(AGENT, &inner)));
    run.turn(&["A"]);
    run.signal();
    run.complete("A");
    run.turn(&[]);
    assert!(run.open("next").is_empty());
    run.complete("H");
    run.finish();
}

#[test]
fn a_tool_error_is_caught_by_the_containers_event_sub_process() {
    let inner = job_task("A")
        + &job_task("B")
        + &handler_esp(true, r#"<bpmn:errorEventDefinition errorRef="Err" />"#);
    for thrower in ["A", "agent"] {
        let mut run = Run::start(parse(&adhoc(AGENT, &inner)));
        if thrower == "A" {
            run.turn(&["A", "B"]);
        }
        let job = run.claim(thrower);
        run.apply(Command::ThrowJobError {
            job_key: job,
            lease_token: None,
            attribution: Default::default(),
            error_code: "E1".into(),
            error_message: String::new(),
            variables: BTreeMap::new(),
        });
        assert!(run.engine.instance(run.inst).unwrap().incidents.is_empty());
        assert!(run.open("B").is_empty());
        run.complete("H");
        run.finish();
    }
}

/// The incident of a failed agent goes with the work that is interrupted.
#[test]
fn interrupting_resolves_the_containers_incident() {
    let inner = job_task("A") + &handler_esp(true, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(AGENT, &inner)));
    let job = run.claim("agent");
    run.apply(Command::fail_job(job, 0, "boom"));
    assert_eq!(run.engine.instance(run.inst).unwrap().incidents.len(), 1);
    run.signal();
    assert!(run.engine.instance(run.inst).unwrap().incidents.is_empty());
    assert!(run.open("agent").is_empty());
    run.complete("H");
    run.finish();
}

/// An escalation raised in an embedded sub-process tool reaches it.
#[test]
fn a_tools_escalation_is_caught() {
    for interrupting in [false, true] {
        let tool = r#"<bpmn:subProcess id="T"><bpmn:startEvent id="t-s" />
            <bpmn:intermediateThrowEvent id="t-x"><bpmn:escalationEventDefinition escalationRef="Esc" /></bpmn:intermediateThrowEvent>"#
            .to_string()
            + &job_task("W")
            + r#"<bpmn:endEvent id="t-e" />
            <bpmn:sequenceFlow id="t1" sourceRef="t-s" targetRef="t-x" />
            <bpmn:sequenceFlow id="t2" sourceRef="t-x" targetRef="W" />
            <bpmn:sequenceFlow id="t3" sourceRef="W" targetRef="t-e" /></bpmn:subProcess>"#;
        let inner = tool
            + &handler_esp(
                interrupting,
                r#"<bpmn:escalationEventDefinition escalationRef="Esc" />"#,
            );
        let mut run = Run::start(parse(&adhoc(&declarative(r#"["T"]"#), &inner)));
        assert_eq!(run.open("W").len(), usize::from(!interrupting));
        if !interrupting {
            run.complete("W");
            assert!(run.open("next").is_empty());
        }
        run.complete("H");
        run.finish();
    }
}

#[test]
fn timer_and_message_triggers_fire_and_are_disarmed() {
    let timer = r#"<bpmn:timerEventDefinition><bpmn:timeDuration>PT1S</bpmn:timeDuration></bpmn:timerEventDefinition>"#;
    let message = r#"<bpmn:messageEventDefinition messageRef="Msg" />"#;
    for event in [timer, message] {
        for fire in [true, false] {
            let inner = job_task("A") + &handler_esp(false, event);
            let mut run = Run::start(parse(&adhoc(&declarative(r#"["A"]"#), &inner)));
            if fire {
                if event == timer {
                    run.apply(Command::TriggerTimers { now: 5_000 });
                } else {
                    run.apply(Command::correlate_message("msg", "k"));
                }
                run.complete("H");
            }
            run.complete("A");
            let state = run.engine.state();
            assert!(state
                .timers
                .values()
                .all(|t| t.state != crate::state::TimerState::Created));
            assert!(state
                .message_subscriptions
                .values()
                .all(|s| s.state != crate::state::MessageSubscriptionState::Open));
            run.finish();
        }
    }
}

/// `cancelRemainingInstances` (here the default) also cancels a running one.
#[test]
fn cancelling_the_container_cancels_a_running_one() {
    let inner = job_task("A")
        + &handler_esp(false, NON_INTERRUPTING_SIGNAL)
        + "<bpmn:completionCondition>=true</bpmn:completionCondition>";
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A"]"#), &inner)));
    run.signal();
    run.complete("A");
    assert!(run.open("H").is_empty());
    run.finish();
}

/// With `cancelRemainingInstances=false` a met condition waits for it.
#[test]
fn a_met_completion_condition_waits_for_a_running_one() {
    let inner = job_task("A")
        + &handler_esp(false, NON_INTERRUPTING_SIGNAL)
        + "<bpmn:completionCondition>=true</bpmn:completionCondition>";
    let host = adhoc(AGENT, &inner).replace(
        r#"id="host""#,
        r#"id="host" cancelRemainingInstances="false""#,
    );
    let mut run = Run::start(parse(&host));
    run.turn(&["A"]);
    run.signal();
    run.complete("A");
    assert!(run.open("agent").is_empty(), "no new turn");
    assert!(run.open("next").is_empty());
    run.complete("H");
    run.finish();
}

/// `end` listeners run once it has ended; it cannot trigger while they do.
#[test]
fn end_listeners_wait_for_it_and_find_it_disarmed() {
    let ext = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' /><zeebe:executionListeners><zeebe:executionListener eventType="end" type="bye" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    let inner = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(ext, &inner)));
    run.signal();
    run.complete("A");
    assert!(run.open("bye").is_empty());
    run.complete("H");
    assert_eq!(run.armed_signals(), 0);
    run.complete("bye");
    run.finish();
}

/// Each multi-instance child is a scope of its own.
#[test]
fn every_multi_instance_child_arms_its_own() {
    for ext in [declarative(r#"["A"]"#), AGENT.to_string()] {
        for interrupting in [false, true] {
            let inner = job_task("A")
                + &handler_esp(interrupting, NON_INTERRUPTING_SIGNAL)
                + r#"<bpmn:multiInstanceLoopCharacteristics><bpmn:extensionElements><zeebe:loopCharacteristics inputCollection="=[1,2]" inputElement="i" /></bpmn:extensionElements></bpmn:multiInstanceLoopCharacteristics>"#;
            let mut run = Run::start(parse(&adhoc(&ext, &inner)));
            assert_eq!(run.armed_signals(), 2);
            run.signal();
            let work = if ext == AGENT { "agent" } else { "A" };
            assert_eq!(run.open(work).len(), if interrupting { 0 } else { 2 });
            for job_type in [work, "H"] {
                let jobs = run.open(job_type);
                run.engine.activate_jobs(job_type, "w", 2, 60_000, 0);
                for job in jobs {
                    assert!(run.open("next").is_empty());
                    run.apply(Command::complete_job(job));
                }
            }
            run.finish();
        }
    }
}

/// A container nested as a tool arms its own, and an enclosing one that is
/// interrupted (or cancelled) takes the nested one and its runs down.
#[test]
fn a_nested_container_arms_its_own() {
    let nested = |outer_event: &str| {
        let inner = format!(
            r#"<bpmn:adHocSubProcess id="N">{}{}{}</bpmn:adHocSubProcess>{outer_event}"#,
            declarative(r#"["A"]"#),
            job_task("A"),
            handler_esp(false, NON_INTERRUPTING_SIGNAL),
        );
        parse(&adhoc(&declarative(r#"["N"]"#), &inner))
    };
    let mut run = Run::start(nested(""));
    run.signal();
    run.complete("A");
    assert!(run.open("next").is_empty());
    run.complete("H");
    run.finish();

    let outer = esp(
        "outer",
        true,
        r#"<bpmn:messageEventDefinition messageRef="Msg" />"#,
        "O",
        &job_task("O"),
    );
    let mut run = Run::start(nested(&outer));
    run.signal();
    run.apply(Command::correlate_message("msg", "k"));
    assert!(run.open("A").is_empty() && run.open("H").is_empty());
    assert_eq!(run.armed_signals(), 0);
    run.complete("O");
    run.finish();

    let mut run = Run::start(nested(
        "<bpmn:completionCondition>=true</bpmn:completionCondition>",
    ));
    let container = run.container();
    run.signal();
    run.apply(Command::ActivateAdHocActivities {
        ad_hoc_instance_key: container,
        activate_elements: vec![],
        cancel_remaining: true,
    });
    assert!(run.open("A").is_empty() && run.open("H").is_empty());
    run.finish();
}

/// The placement #633 rejected: the event sub-process now runs, so a
/// compensation throw in it deploys and compensates what completed in the event
/// sub-process.
///
/// KNOWN GAP, not Zeebe parity: without an `activityRef` Zeebe also compensates
/// the enclosing scope, here the finished path of `A`. Nano does so for no event
/// sub-process yet (https://github.com/nanobpm/nano-bpm/issues/4798).
#[test]
fn a_compensation_throw_in_it_runs() {
    let throw = r#"<bpmn:intermediateThrowEvent id="undo"><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>"#;
    let body = compensable("C")
        + throw
        + r#"<bpmn:sequenceFlow id="c1" sourceRef="C" targetRef="undo" />"#;
    let handler = esp("esp", false, NON_INTERRUPTING_SIGNAL, "C", &body).replace(
        r#"sourceRef="C" targetRef="esp-e""#,
        r#"sourceRef="undo" targetRef="esp-e""#,
    );
    let inner = compensable("A") + &job_task("B") + &handler;
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A","B"]"#), &inner)));
    run.complete("A");
    run.signal();
    run.complete("C");
    assert!(run.open("undo-A").is_empty());
    run.complete("undo-C");
    assert!(run.open("next").is_empty());
    run.complete("B");
    run.finish();
}

#[test]
fn it_takes_no_sequence_flow() {
    for (from, to) in [("A", "esp"), ("esp", "A")] {
        let inner = job_task("A")
            + &handler_esp(false, NON_INTERRUPTING_SIGNAL)
            + &format!(r#"<bpmn:sequenceFlow id="bad" sourceRef="{from}" targetRef="{to}" />"#);
        let err = crate::bpmn::parse_bpmn(&xml(&adhoc(&declarative(r#"["A"]"#), &inner)))
            .unwrap_err()
            .to_string();
        assert!(err.contains("event sub-process esp"), "{err}");
    }
}

/// An older peer would complete the container around a running one.
#[test]
fn only_a_container_with_one_requires_the_capability() {
    let cap = crate::model_capability::ADHOC_EVENT_SUBPROCESS_CAPABILITY;
    let with = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    for (inner, required) in [(with, true), (job_task("A"), false)] {
        let def = parse(&adhoc(&declarative(r#"["A"]"#), &inner));
        assert_eq!(def.required_model_capabilities().contains(&cap), required);
    }
}

/// Migration keeps the trigger of a container that stays, moves a changed one
/// and drops one the target no longer has.
#[test]
fn migration_carries_the_trigger_along() {
    let host = |inner: &str| adhoc(&declarative(r#"["A"]"#), &(job_task("A") + inner));
    let with = handler_esp(false, NON_INTERRUPTING_SIGNAL);
    for (from, to, armed) in [
        (with.as_str(), with.as_str(), 1),
        (with.as_str(), "", 0),
        ("", with.as_str(), 1),
    ] {
        let mut run = Run::start(parse(&host(from)));
        let mut target = parse(&host(to));
        target.id = "q".into();
        let target = run
            .apply(Command::DeployProcess(target))
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        run.apply(Command::migrate_instance(
            run.inst,
            target,
            vec![
                ("host".to_string(), "host".to_string()),
                ("A".to_string(), "A".to_string()),
            ],
        ));
        assert_eq!(run.armed_signals(), armed);
        run.signal();
        assert_eq!(run.open("H").len(), armed);
        run.complete("A");
        if armed == 1 {
            run.complete("H");
        }
        run.finish();
    }
}

/// Terminating the last tool by modification leaves the running event
/// sub-process, whose end completes the container.
#[test]
fn a_modification_that_ends_the_last_tool_leaves_it_running() {
    let inner = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A"]"#), &inner)));
    run.signal();
    run.apply(Command::ModifyInstance {
        instance_key: run.inst,
        activate_instructions: vec![],
        terminate_instructions: vec![],
        terminate_element_ids: vec!["A".to_string()],
        move_instructions: vec![],
    });
    assert!(run.open("A").is_empty());
    run.complete("H");
    run.finish();
}
