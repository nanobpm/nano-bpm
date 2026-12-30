//! #4717: an event sub-process directly inside an ad-hoc sub-process. As in
//! Zeebe (`AdHocSubProcessProcessor` subscribes to the container's events on
//! activation) it is no tool: it is armed while the container is active, a
//! running one keeps the container open, and an interrupting one ends the
//! container's other work.
use super::*;

pub(super) const NON_INTERRUPTING_SIGNAL: &str =
    r#"<bpmn:signalEventDefinition signalRef="Sig" />"#;

pub(super) fn job_task(id: &str) -> String {
    format!(
        r#"<bpmn:serviceTask id="{id}"><bpmn:extensionElements><zeebe:taskDefinition type="{id}" /></bpmn:extensionElements></bpmn:serviceTask>"#
    )
}

pub(super) fn compensable(id: &str) -> String {
    format!(
        r#"{}<bpmn:boundaryEvent id="{id}-comp" attachedToRef="{id}"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
           <bpmn:serviceTask id="undo-{id}" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="undo-{id}" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:association id="{id}-assoc" sourceRef="{id}-comp" targetRef="undo-{id}" />"#,
        job_task(id)
    )
}

/// `esp` with trigger `event`: `es -> {body_id} -> ee`.
pub(super) fn esp(id: &str, interrupting: bool, event: &str, body_id: &str, body: &str) -> String {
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

pub(super) fn handler_esp(interrupting: bool, event: &str) -> String {
    esp("esp", interrupting, event, "H", &job_task("H"))
}

pub(super) fn declarative(tools: &str) -> String {
    format!(
        r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='={tools}' /></bpmn:extensionElements>"#
    )
}

pub(super) const AGENT: &str =
    r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>"#;

/// An `end` listener with job type `bye`.
pub(super) const END_LISTENER: &str = r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="bye" /></zeebe:executionListeners>"#;

/// An output mapping that raises an incident.
pub(super) const FAILING_OUTPUT: &str = r#"<zeebe:ioMapping><zeebe:output source="=assert(missing, missing != null)" target="out" /></zeebe:ioMapping>"#;

/// `s -> <host> -> next -> e`; `host` is the whole element with id `host`.
pub(super) fn xml(host: &str) -> String {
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

pub(super) fn adhoc(ext: &str, inner: &str) -> String {
    format!(r#"<bpmn:adHocSubProcess id="host">{ext}{inner}</bpmn:adHocSubProcess>"#)
}

pub(super) fn parse(host: &str) -> ProcessDefinition {
    crate::bpmn::parse_bpmn(&xml(host)).unwrap().remove(0)
}

/// An engine that journals everything, to check replay against.
pub(super) struct Run {
    pub(super) engine: Engine,
    pub(super) log: Vec<Event>,
    pub(super) inst: Key,
}

impl Run {
    pub(super) fn start(def: ProcessDefinition) -> Self {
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

    pub(super) fn apply(&mut self, command: Command) -> Vec<Event> {
        let events = self.engine.apply_command(command).unwrap();
        self.log.extend(events.clone());
        assert_eq!(
            Engine::replay(self.log.clone()).instance(self.inst),
            self.engine.instance(self.inst),
            "live and replayed state agree"
        );
        events
    }

    pub(super) fn open(&self, job_type: &str) -> Vec<Key> {
        self.engine
            .state()
            .jobs
            .values()
            .filter(|j| j.job_type.as_str() == job_type && j.state.is_live())
            .map(|j| j.key)
            .collect()
    }

    pub(super) fn claim(&mut self, job_type: &str) -> Key {
        let jobs = self.open(job_type);
        assert_eq!(jobs.len(), 1, "exactly one open {job_type} job");
        self.engine.activate_jobs(job_type, "w", 1, 60_000, 0);
        jobs[0]
    }

    pub(super) fn complete(&mut self, job_type: &str) -> Vec<Event> {
        let job = self.claim(job_type);
        self.apply(Command::complete_job(job))
    }

    /// One agent turn activating `tools`.
    pub(super) fn turn(&mut self, tools: &[&str]) {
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

    pub(super) fn signal(&mut self) {
        self.apply(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "sig".into(),
            variables: BTreeMap::new(),
        });
    }

    /// Migrates to the process around `host`, each of `ids` onto itself.
    pub(super) fn migrate(&mut self, host: &str, ids: &[&str]) {
        let mut target = parse(host);
        target.id = "q".into();
        let target = self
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
        let ids = ids.iter().map(|id| (id.to_string(), id.to_string()));
        self.apply(Command::migrate_instance(self.inst, target, ids.collect()));
    }

    pub(super) fn armed_signals(&self) -> usize {
        self.engine
            .state()
            .signal_subscriptions
            .values()
            .filter(|s| s.state == crate::state::MessageSubscriptionState::Open)
            .count()
    }

    pub(super) fn container(&self) -> Key {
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
    pub(super) fn finish(&mut self) {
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

/// The agent ended its loop, but a running event sub-process and then a tool
/// activated from outside keep the container open (#4779). Whichever ends last
/// completes it, without another agent turn. This holds without the
/// completion-wait latch: no release that runs the definition lacks the wait.
#[test]
fn a_late_tool_beside_it_waits_and_does_not_restart_the_agent_loop() {
    let inner = job_task("A") + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    for latched in [true, false] {
        for order in [["H", "A"], ["A", "H"]] {
            let mut run = Run::start(parse(&adhoc(AGENT, &inner)));
            run.engine.set_adhoc_completion_waits(latched);
            run.signal();
            run.turn(&[]);
            assert!(run.open("next").is_empty(), "H still runs");
            run.apply(Command::ActivateAdHocActivities {
                ad_hoc_instance_key: run.container(),
                activate_elements: vec![crate::model::AdHocActivateElement {
                    element_id: "A".into(),
                    variables: BTreeMap::new(),
                }],
                cancel_remaining: false,
            });
            run.complete(order[0]);
            assert!(run.open("next").is_empty(), "{} still runs", order[1]);
            assert!(run.open("agent").is_empty(), "{latched} {order:?}");
            run.complete(order[1]);
            assert!(run.open("agent").is_empty(), "{latched} {order:?}");
            run.finish();
        }
    }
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

/// A met condition ends the agent's turn: a tool activated from outside drains
/// the container while the agent job is still open, and that job goes with it.
#[test]
fn a_met_completion_condition_does_not_wait_for_the_agent_job() {
    let end_listener = r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="bye" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    for tool in [job_task("A"), compensable("A")] {
        for cancel_remaining in [false, true] {
            for (claimed, handler_runs, listener) in [
                (false, false, false),
                (true, false, false),
                (false, true, false),
                (false, false, true),
            ] {
                let inner = tool.clone()
                    + &handler_esp(false, NON_INTERRUPTING_SIGNAL)
                    + "<bpmn:completionCondition>=true</bpmn:completionCondition>";
                let ext = if listener {
                    AGENT.replace("</bpmn:extensionElements>", end_listener)
                } else {
                    AGENT.to_string()
                };
                let host = adhoc(&ext, &inner).replace(
                    r#"id="host""#,
                    &format!(r#"id="host" cancelRemainingInstances="{cancel_remaining}""#),
                );
                let mut run = Run::start(parse(&host));
                if claimed {
                    run.claim("agent");
                }
                run.apply(Command::ActivateAdHocActivities {
                    ad_hoc_instance_key: run.container(),
                    activate_elements: vec![crate::model::AdHocActivateElement {
                        element_id: "A".into(),
                        variables: BTreeMap::new(),
                    }],
                    cancel_remaining: false,
                });
                if handler_runs {
                    run.signal();
                }
                assert_eq!(run.open("agent").len(), 1);
                run.complete("A");
                if handler_runs && !cancel_remaining {
                    assert!(run.open("next").is_empty(), "the handler still runs");
                    run.complete("H");
                }
                assert!(run.open("agent").is_empty(), "the agent job is obsolete");
                if listener {
                    assert_eq!(run.armed_signals(), 0, "no trigger fires any more");
                    assert!(run.open("next").is_empty(), "the listener still runs");
                    run.complete("bye");
                }
                run.finish();
            }
        }
    }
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
/// sub-process and in the container, here the finished path of `A` (#4798, more
/// in `event_subprocess_compensation`).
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
    run.complete("undo-A");
    run.complete("undo-C");
    assert!(run.open("next").is_empty());
    run.complete("B");
    run.finish();
}

/// Zeebe parity: a throw in it naming a completed tool reaches no handler. Such
/// a throw looks in the event sub-process and in the container, but a tool's own
/// subscription is in its inner instance, and the container's is recorded for
/// that instance, not for the tool.
#[test]
fn a_targeted_compensation_throw_in_it_passes_a_completed_tool() {
    let sub_process_tool = format!(
        r#"<bpmn:subProcess id="A"><bpmn:startEvent id="a-s" />{}<bpmn:endEvent id="a-e" />
             <bpmn:sequenceFlow id="a1" sourceRef="a-s" targetRef="A1" />
             <bpmn:sequenceFlow id="a2" sourceRef="A1" targetRef="a-e" /></bpmn:subProcess>"#,
        compensable("A1")
    );
    for (tool, job) in [(compensable("A"), "A"), (sub_process_tool, "A1")] {
        let throw = r#"<bpmn:intermediateThrowEvent id="undo"><bpmn:compensateEventDefinition activityRef="A" /></bpmn:intermediateThrowEvent>"#;
        let handler = esp("esp", false, NON_INTERRUPTING_SIGNAL, "undo", throw);
        let inner = tool + &job_task("B") + &handler;
        let mut run = Run::start(parse(&adhoc(&declarative(r#"["A","B"]"#), &inner)));
        run.complete(job);
        run.signal();
        assert!(run.open(&format!("undo-{job}")).is_empty(), "{job}");
        assert!(
            run.engine
                .instance(run.inst)
                .unwrap()
                .compensation_waits
                .is_empty(),
            "{job}: the throw waits for nothing"
        );
        run.complete("B");
        run.finish();
    }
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

/// `host` with the tool `A`, an event sub-process and `rest`.
#[cfg(feature = "serde")]
pub(super) fn hosting(rest: &str) -> ProcessDefinition {
    let inner = job_task("A") + &handler_esp(true, NON_INTERRUPTING_SIGNAL) + rest;
    parse(&adhoc(&declarative(r#"["A"]"#), &inner))
}

/// The stored form carries an `impl_type` variant no release before this shape
/// knows, on exactly the container that directly holds the event sub-process,
/// inside the other fences. A container without one keeps the plain form, also
/// next to an event sub-process at the process level or in a tool's body, which
/// every release runs.
#[cfg(feature = "serde")]
#[test]
fn only_a_container_with_one_is_stored_fenced() {
    use serde_json::json;

    use super::{adhoc_compensation::record_of, adhoc_nested_subprocess::stored_impl_types};
    let stored = |def| stored_impl_types(&record_of(def));
    let plain = json!("BpmnTask");
    let fenced = json!({"EventSubProcessHost": "BpmnTask"});
    let nested = |inner: &str| {
        format!(
            r#"<bpmn:adHocSubProcess id="N">{}{}{inner}</bpmn:adHocSubProcess>"#,
            declarative(r#"["B"]"#),
            job_task("B")
        )
    };
    let own = declarative("[]");
    let signal_esp = handler_esp(true, NON_INTERRUPTING_SIGNAL);
    let body = |content: &str| {
        format!(
            r#"<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />{}<bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="T" />{content}</bpmn:subProcess>"#,
            job_task("T")
        )
    };

    assert_eq!(
        stored(hosting(&nested(""))),
        BTreeMap::from([("host".into(), fenced.clone()), ("N".into(), plain.clone())])
    );
    let only_nested = adhoc(&own, &nested(&signal_esp));
    assert_eq!(
        stored(parse(&only_nested)),
        BTreeMap::from([("host".into(), plain.clone()), ("N".into(), fenced.clone())])
    );
    // Every fence at once: the outermost names the error.
    let prioritized = job_task("P").replace(
        "</bpmn:extensionElements>",
        r#"<zeebe:jobPriorityDefinition priority="70" /></bpmn:extensionElements>"#,
    );
    let all = nested(&(signal_esp.clone() + &body("") + &compensable("C") + &prioritized));
    assert_eq!(
        stored(parse(&adhoc(&own, &all)))["N"],
        json!({"Compensating": {"NestedSubProcessTool": {"PrioritizedTool": fenced}}})
    );
    // An agent container keeps its own implementation type inside.
    let agent = parse(&adhoc(AGENT, &(job_task("A") + &signal_esp)));
    assert_eq!(
        stored(agent)["host"],
        json!({"EventSubProcessHost": "JobWorker"})
    );

    let outside = parse(&(adhoc(&own, &job_task("A")) + &signal_esp));
    let in_body = parse(&adhoc(&own, &(job_task("A") + &body(&signal_esp))));
    for released in [outside, in_body] {
        assert!(released.required_model_capabilities().is_empty());
        assert_eq!(
            stored(released),
            BTreeMap::from([("host".into(), plain.clone())])
        );
    }
}

/// The fenced form reads back as the same definition from the journal and from
/// engine state (the snapshot payload), also once an interruption is recorded.
#[cfg(feature = "serde")]
#[test]
fn the_fence_round_trips() {
    let mut run = Run::start(hosting(""));
    run.signal();
    assert!(run
        .log
        .iter()
        .any(|e| matches!(e, Event::AdHocInterrupted { .. })));
    for event in &run.log {
        let line = serde_json::to_string(event).unwrap();
        assert_eq!(crate::decode_event_json(&line).as_ref(), Ok(event));
    }
    let json = serde_json::to_string(run.engine.state()).unwrap();
    assert!(json.contains(r#"{"EventSubProcessHost":"BpmnTask"}"#));
    let restored: crate::state::State = serde_json::from_str(&json).unwrap();
    assert_eq!(serde_json::to_string(&restored).unwrap(), json);
    assert_eq!(restored.processes, run.engine.state().processes);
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
        run.migrate(&host(to), &["host", "A"]);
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

/// Migrates a container without open work to a definition with one more signal
/// event sub-process: it is not armed, and the signal starts nothing.
fn assert_migration_arms_nothing(run: &mut Run, host: &str) {
    let more = esp("more", false, NON_INTERRUPTING_SIGNAL, "M", &job_task("M"));
    let (open, close) = host.split_at(host.find("</bpmn:adHocSubProcess>").unwrap());
    run.migrate(&format!("{open}{more}{close}"), &["host"]);
    assert_eq!(run.armed_signals(), 0, "nothing is armed");
    run.signal();
    assert!(run.open("M").is_empty(), "no handler starts");
}

/// An interrupted container stays interrupted across a migration, also when its
/// handler has ended and the uncaught error of an `end` listener or a failed
/// output mapping keeps it open.
#[test]
fn migration_arms_nothing_in_an_interrupted_container() {
    let inner = job_task("A") + &handler_esp(true, NON_INTERRUPTING_SIGNAL);
    for (keeps_open, throws) in [
        (END_LISTENER, true),
        (END_LISTENER, false),
        (FAILING_OUTPUT, false),
    ] {
        let host = adhoc(
            &declarative(r#"["A"]"#).replace(
                "</bpmn:extensionElements>",
                &format!("{keeps_open}</bpmn:extensionElements>"),
            ),
            &inner,
        );
        let mut run = Run::start(parse(&host));
        run.signal();
        run.complete("H");
        if throws {
            throw_e1(&mut run, "bye");
        }
        assert_migration_arms_nothing(&mut run, &host);
    }
}

/// A container whose listener threw an uncaught error is not in its steady
/// phase: before its `start` listeners are done it has no state for a handler
/// to interrupt, and from its `end` listeners on its triggers are gone.
#[test]
fn migration_arms_nothing_in_a_container_whose_listener_threw() {
    let start = END_LISTENER.replace("\"end\"", "\"start\"");
    for (listener, work) in [(start.as_str(), None), (END_LISTENER, Some("A"))] {
        let host = adhoc(
            &declarative(r#"["A"]"#).replace(
                "</bpmn:extensionElements>",
                &format!("{listener}</bpmn:extensionElements>"),
            ),
            &job_task("A"),
        );
        let mut run = Run::start(parse(&host));
        if let Some(work) = work {
            run.complete(work);
        }
        throw_e1(&mut run, "bye");
        assert_migration_arms_nothing(&mut run, &host);
    }
}

/// The triggers stay gone when the `end` listeners are done and only a tool
/// activated meanwhile keeps the container open.
#[test]
fn migration_arms_nothing_in_a_container_whose_end_listeners_are_done() {
    let host = |inner: &str| {
        adhoc(
            &declarative(r#"["A"]"#).replace(
                "</bpmn:extensionElements>",
                &format!("{END_LISTENER}</bpmn:extensionElements>"),
            ),
            &(job_task("A") + &job_task("B") + inner),
        )
    };
    let handler = handler_esp(true, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&host("")));
    run.complete("A");
    let ad_hoc_instance_key = run.container();
    run.apply(Command::ActivateAdHocActivities {
        ad_hoc_instance_key,
        activate_elements: vec![crate::model::AdHocActivateElement {
            element_id: "B".into(),
            variables: BTreeMap::new(),
        }],
        cancel_remaining: false,
    });
    run.complete("bye");
    assert_eq!(run.open("B").len(), 1);
    run.migrate(&host(&handler), &["host", "B"]);
    assert_eq!(run.armed_signals(), 0);
    run.complete("B");
    run.complete("bye");
    run.finish();
}

/// Without an event sub-process in the container a migration keeps the released
/// behaviour: no model capability holds such a command back in a rolling
/// upgrade, so every replica must journal the same events for it.
#[test]
fn migration_of_other_hosts_whose_listener_threw_arms_as_released() {
    let listener = END_LISTENER.replace("\"end\"", "\"start\"");
    let task = job_task("host").replace(
        "</bpmn:extensionElements>",
        &format!("{listener}</bpmn:extensionElements>"),
    );
    let container = adhoc(
        &declarative(r#"["A"]"#).replace(
            "</bpmn:extensionElements>",
            &format!("{listener}</bpmn:extensionElements>"),
        ),
        &job_task("A"),
    );
    let sub_process = format!(
        r#"<bpmn:subProcess id="host"><bpmn:extensionElements>{listener}</bpmn:extensionElements>
             <bpmn:startEvent id="i" /><bpmn:sequenceFlow id="i1" sourceRef="i" targetRef="A" />{}
           </bpmn:subProcess>"#,
        job_task("A")
    );
    let boundary = format!(
        r#"<bpmn:boundaryEvent id="b" attachedToRef="host">{NON_INTERRUPTING_SIGNAL}</bpmn:boundaryEvent>
           <bpmn:sequenceFlow id="b1" sourceRef="b" targetRef="next" />"#
    );
    let handler = handler_esp(true, NON_INTERRUPTING_SIGNAL);
    let with_handler = sub_process.replace(
        "</bpmn:subProcess>",
        &format!("{handler}</bpmn:subProcess>"),
    );
    for (from, to) in [
        (&task, format!("{task}{boundary}")),
        (&container, format!("{container}{boundary}")),
        (&sub_process, format!("{sub_process}{boundary}")),
        (&sub_process, with_handler),
    ] {
        let mut run = Run::start(parse(from));
        throw_e1(&mut run, "bye");
        run.migrate(&to, &["host"]);
        assert_eq!(run.armed_signals(), 1, "{to}");
    }
}

/// The uncaught error of the agent's own job leaves the container active, also
/// after its `start` listener ran: the migration arms the new trigger.
#[test]
fn migration_arms_a_container_whose_agent_job_threw() {
    let start = END_LISTENER.replace("\"end\"", "\"start\"");
    let ext = AGENT.replace(
        "</bpmn:extensionElements>",
        &format!("{start}</bpmn:extensionElements>"),
    );
    let host = |inner: &str| adhoc(&ext, &(job_task("A") + inner));
    let mut run = Run::start(parse(&host("")));
    run.complete("bye");
    throw_e1(&mut run, "agent");
    run.migrate(
        &host(&handler_esp(true, NON_INTERRUPTING_SIGNAL)),
        &["host"],
    );
    assert_eq!(run.armed_signals(), 1);
    run.signal();
    run.complete("H");
    run.finish();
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

/// A modification cannot start a tool directly in such a container: it would
/// run without the container's bookkeeping (#4729).
#[test]
fn a_modification_cannot_activate_a_tool_directly_in_its_container() {
    let sub = format!(
        r#"<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />{}<bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="S" /></bpmn:subProcess>"#,
        job_task("S")
    );
    let inner = job_task("A") + &sub + &handler_esp(false, NON_INTERRUPTING_SIGNAL);
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A"]"#), &inner)));
    let result = run.engine.apply_command(Command::ModifyInstance {
        instance_key: run.inst,
        activate_instructions: vec![crate::command::ActivateElementInstruction {
            element_id: "sub".to_string(),
            ..Default::default()
        }],
        terminate_instructions: vec![],
        terminate_element_ids: vec![],
        move_instructions: vec![],
    });
    let reason = format!("{:?}", result.unwrap_err());
    assert!(reason.contains("directly inside the ad-hoc"), "{reason}");
    run.complete("A");
    run.finish();
}

fn conditional(expr: &str) -> String {
    format!(
        "<bpmn:conditionalEventDefinition><bpmn:condition>={expr}</bpmn:condition></bpmn:conditionalEventDefinition>"
    )
}

/// Review of #4802: the container completes only after its armed triggers had
/// their chance to fire, however early its own work is done.
#[test]
fn an_eligible_trigger_fires_before_a_container_with_nothing_to_do_completes() {
    let message = r#"<bpmn:messageEventDefinition messageRef="Msg" />"#.to_string();
    let sync_tool = r#"<bpmn:manualTask id="A" />"#;
    let latched = "<bpmn:completionCondition>=true</bpmn:completionCondition>";
    for event in [conditional("true"), message] {
        for interrupting in [false, true] {
            for (tools, extra) in [("[]", ""), (r#"["A"]"#, ""), (r#"["A"]"#, latched)] {
                let inner = sync_tool.to_string() + &handler_esp(interrupting, &event) + extra;
                let host = adhoc(&declarative(tools), &inner).replace(
                    r#"id="host""#,
                    r#"id="host" cancelRemainingInstances="false""#,
                );
                let mut run = Run {
                    engine: Engine::new(),
                    log: Vec::new(),
                    inst: 0,
                };
                run.apply(Command::DeployProcess(parse(&host)));
                run.apply(Command::CorrelateMessage {
                    synchronous_correlation: false,
                    message_name: "msg".into(),
                    correlation_key: "k".into(),
                    variables: BTreeMap::new(),
                    business_id: None,
                    message_key: None,
                    time_to_live: Some(60_000),
                    deadline: None,
                    message_id: None,
                });
                run.inst = run
                    .apply(Command::create_instance("p"))
                    .iter()
                    .find_map(|e| match e {
                        Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                        _ => None,
                    })
                    .unwrap();
                assert!(run.open("next").is_empty(), "{event} {tools} {extra}");
                run.complete("H");
                run.finish();
            }
        }
    }
}

/// Outputs of the last running event sub-process, or of the last tool, may
/// satisfy a sibling's condition: it fires before the container completes.
#[test]
fn outputs_satisfying_a_sibling_condition_fire_it_before_the_container_completes() {
    let first = handler_esp(false, NON_INTERRUPTING_SIGNAL).replacen(
        r#"triggeredByEvent="true">"#,
        r#"triggeredByEvent="true"><bpmn:extensionElements><zeebe:ioMapping><zeebe:output source="=true" target="flag" /></zeebe:ioMapping></bpmn:extensionElements>"#,
        1,
    );
    for last_is_tool in [false, true] {
        for interrupting in [false, true] {
            let inner = job_task("A")
                + &first
                + &esp(
                    "sibling",
                    interrupting,
                    &conditional("flag = true"),
                    "S",
                    &job_task("S"),
                );
            let mut run = Run::start(parse(&adhoc(&declarative(r#"["A"]"#), &inner)));
            if last_is_tool {
                let job = run.claim("A");
                run.apply(Command::complete_job_with(
                    job,
                    BTreeMap::from([("flag".to_string(), Value::Bool(true))]),
                ));
            } else {
                run.signal();
                run.complete("A");
                run.complete("H");
            }
            assert!(run.open("next").is_empty());
            run.complete("S");
            run.finish();
        }
    }
}

/// Every way a running one is cancelled takes down what runs inside it too.
#[test]
fn cancelling_a_running_one_tears_down_everything_inside_it() {
    let sub = |inner: &str| {
        format!(
            r#"<bpmn:subProcess id="H"><bpmn:startEvent id="h-s" />{inner}<bpmn:endEvent id="h-e" />
               <bpmn:sequenceFlow id="h1" sourceRef="h-s" targetRef="C" />
               <bpmn:sequenceFlow id="h2" sourceRef="C" targetRef="h-e" /></bpmn:subProcess>"#
        )
    };
    let catch = |event: &str| {
        format!(r#"<bpmn:intermediateCatchEvent id="C">{event}</bpmn:intermediateCatchEvent>"#)
    };
    let mi = job_task("C").replace(
        "</bpmn:serviceTask>",
        r#"<bpmn:multiInstanceLoopCharacteristics><bpmn:extensionElements><zeebe:loopCharacteristics inputCollection="=[1,2]" inputElement="x" /></bpmn:extensionElements></bpmn:multiInstanceLoopCharacteristics></bpmn:serviceTask>"#,
    );
    let nested_adhoc = format!(
        r#"<bpmn:adHocSubProcess id="C">{}{}</bpmn:adHocSubProcess>"#,
        declarative(r#"["D"]"#),
        job_task("D")
    );
    let condition = "<bpmn:completionCondition>=true</bpmn:completionCondition>";
    for body in [
        catch(NON_INTERRUPTING_SIGNAL),
        catch(&conditional("never = true")),
        mi,
        nested_adhoc,
    ] {
        let body = sub(&body);
        let handler = esp("esp", false, NON_INTERRUPTING_SIGNAL, "H", &body);
        let inner = job_task("A") + &handler;
        let check = |run: &mut Run| {
            let state = run.engine.state();
            assert!(
                !state
                    .conditional_subscriptions
                    .values()
                    .any(|s| s.state == crate::state::MessageSubscriptionState::Open),
                "{body}"
            );
            let instance = run.engine.instance(run.inst).unwrap();
            assert!(instance.multi_instances.is_empty(), "{body}");
            run.finish();
        };

        // The container's own early completion.
        let mut run = Run::start(parse(&adhoc(
            &declarative(r#"["A"]"#),
            &(inner.clone() + condition),
        )));
        run.signal();
        run.complete("A");
        check(&mut run);

        // The early completion of the container it is nested in.
        let nested = format!(
            r#"<bpmn:adHocSubProcess id="N">{}{inner}</bpmn:adHocSubProcess>{}{condition}"#,
            declarative(r#"["A"]"#),
            job_task("B"),
        );
        let mut run = Run::start(parse(&adhoc(&declarative(r#"["N","B"]"#), &nested)));
        run.signal();
        run.complete("B");
        check(&mut run);

        // The early completion of a multi-instance body around the container:
        // the first child runs its handler, the second has nothing to do and
        // ends the body.
        let handler = esp("esp", false, &conditional("i = 1"), "H", &body);
        let mi_host = job_task("A")
            + &handler
            + r#"<bpmn:multiInstanceLoopCharacteristics><bpmn:extensionElements><zeebe:loopCharacteristics inputCollection="=[1,2]" inputElement="i" /></bpmn:extensionElements><bpmn:completionCondition>=true</bpmn:completionCondition></bpmn:multiInstanceLoopCharacteristics>"#;
        let mut run = Run::start(parse(&adhoc(
            &declarative(r#"if i = 1 then ["A"] else []"#),
            &mi_host,
        )));
        assert!(run.log.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "C"
        )));
        check(&mut run);
    }
}

/// An interrupted container takes no tools until it closes, also when its
/// handler has ended and only a listener or an incident keeps it open.
#[test]
fn an_interrupted_container_admits_no_tool_until_it_closes() {
    for keeps_open in [END_LISTENER, FAILING_OUTPUT] {
        let ext = format!(
            r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' />{keeps_open}</bpmn:extensionElements>"#
        );
        let inner = job_task("A") + &handler_esp(true, NON_INTERRUPTING_SIGNAL);
        let mut run = Run::start(parse(&adhoc(&ext, &inner)));
        run.signal();
        run.complete("H");
        let container = run.container();
        let refused = run.engine.apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: vec![crate::model::AdHocActivateElement {
                element_id: "A".into(),
                variables: BTreeMap::new(),
            }],
            cancel_remaining: false,
        });
        assert!(
            matches!(refused, Err(EngineError::AdHocSubProcessNotFound { .. })),
            "{keeps_open}: {refused:?}"
        );
        assert!(run.open("A").is_empty());
        if keeps_open == END_LISTENER {
            run.complete("bye");
            run.finish();
        } else {
            assert_eq!(run.engine.instance(run.inst).unwrap().incidents.len(), 1);
        }
    }
}

const ERROR: &str = r#"<bpmn:errorEventDefinition errorRef="Err" />"#;

/// A listener job can throw only while the partition has not activated the
/// rejection of #4839, so these tests run the previous release's rules.
fn throw_e1(run: &mut Run, job_type: &str) -> Vec<Event> {
    run.engine.set_listener_job_error_rejection(false);
    let job_key = run.claim(job_type);
    run.apply(Command::ThrowJobError {
        job_key,
        lease_token: None,
        attribution: Default::default(),
        error_code: "E1".into(),
        error_message: String::new(),
        variables: BTreeMap::new(),
    })
}

/// A container with an `end` listener `bye`, tool `A`, an interrupting signal
/// handler `H` and an error handler `X`; `outside` is appended next to it.
fn listener_throws(outside: &str) -> Run {
    let ext = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' /><zeebe:executionListeners><zeebe:executionListener eventType="end" type="bye" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    let inner = job_task("A")
        + &handler_esp(true, NON_INTERRUPTING_SIGNAL)
        + &esp("err", true, ERROR, "X", &job_task("X"));
    Run::start(parse(&(adhoc(ext, &inner) + outside)))
}

fn assert_unhandled(run: &Run) {
    assert!(run.open("X").is_empty(), "no handler of the container runs");
    let incidents = &run.engine.instance(run.inst).unwrap().incidents;
    assert_eq!(incidents.len(), 1);
    assert_eq!(
        run.engine.incident(incidents[0]).unwrap().kind,
        crate::state::IncidentKind::UnhandledError
    );
}

/// A container stays interrupted after its handler has ended: an error from its
/// `end` listener starts none of its event sub-processes.
#[test]
fn an_end_listener_error_starts_no_handler_in_an_interrupted_container() {
    let mut run = listener_throws("");
    run.signal();
    run.complete("H");
    throw_e1(&mut run, "bye");
    assert_unhandled(&run);
}

/// The handler that interrupted the container is not started a second time.
#[test]
fn an_end_listener_error_does_not_restart_the_error_handler() {
    let mut run = listener_throws("");
    throw_e1(&mut run, "A");
    run.complete("X");
    throw_e1(&mut run, "bye");
    assert_unhandled(&run);
}

/// The interrupted container's own boundary events still catch.
#[test]
fn an_end_listener_error_reaches_the_interrupted_containers_boundary() {
    let outside = format!(
        r#"<bpmn:boundaryEvent id="b" attachedToRef="host">{ERROR}</bpmn:boundaryEvent>
           {}<bpmn:endEvent id="b-e" />
           <bpmn:sequenceFlow id="b1" sourceRef="b" targetRef="caught" />
           <bpmn:sequenceFlow id="b2" sourceRef="caught" targetRef="b-e" />"#,
        job_task("caught")
    );
    let mut run = listener_throws(&outside);
    run.signal();
    run.complete("H");
    throw_e1(&mut run, "bye");
    assert!(run.open("X").is_empty());
    assert!(run.engine.instance(run.inst).unwrap().incidents.is_empty());
    run.complete("caught");
    assert!(run.engine.is_completed(run.inst));
}

/// A container with a `start` listener `hi`, tool `A` and an error handler `X`,
/// as the whole content of a process; `ext` is the container's implementation.
fn start_listener_host(ext: &str) -> String {
    let listener = r#"<zeebe:executionListeners><zeebe:executionListener eventType="start" type="hi" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    adhoc(
        &ext.replace("</bpmn:extensionElements>", listener),
        &(job_task("A") + &esp("err", true, ERROR, "X", &job_task("X"))),
    )
}

/// An error from a container's `start` listener comes before the container is
/// active, so none of its event sub-processes catch it. It raises an incident,
/// as in a container without a handler.
#[test]
fn a_start_listener_error_starts_no_handler_of_the_container() {
    let multi_instance = AGENT.to_string()
        + r#"<bpmn:multiInstanceLoopCharacteristics><bpmn:extensionElements><zeebe:loopCharacteristics inputCollection="=[1]" /></bpmn:extensionElements></bpmn:multiInstanceLoopCharacteristics>"#;
    for ext in [declarative(r#"["A"]"#), AGENT.to_string(), multi_instance] {
        let mut run = Run::start(parse(&start_listener_host(&ext)));
        throw_e1(&mut run, "hi");
        assert_unhandled(&run);
    }
}

/// Once the container is active, its handler catches.
#[test]
fn a_finished_start_listener_leaves_the_handler_armed() {
    for (ext, work) in [(declarative(r#"["A"]"#), "A"), (AGENT.to_string(), "agent")] {
        let mut run = Run::start(parse(&start_listener_host(&ext)));
        run.complete("hi");
        throw_e1(&mut run, work);
        run.complete("X");
        run.finish();
    }
}

/// The catches outside the container still get that error.
#[test]
fn a_start_listener_error_reaches_the_catches_around_the_container() {
    let host = start_listener_host(&declarative(r#"["A"]"#));
    let boundary = format!(
        r#"{host}<bpmn:boundaryEvent id="b" attachedToRef="host">{ERROR}</bpmn:boundaryEvent>
           {}<bpmn:endEvent id="b-e" />
           <bpmn:sequenceFlow id="b1" sourceRef="b" targetRef="caught" />
           <bpmn:sequenceFlow id="b2" sourceRef="caught" targetRef="b-e" />"#,
        job_task("caught")
    );
    let outer = host + &esp("outer", true, ERROR, "caught", &job_task("caught"));
    for around in [boundary, outer] {
        let mut run = Run::start(parse(&around));
        throw_e1(&mut run, "hi");
        assert!(run.open("X").is_empty());
        assert!(run.engine.instance(run.inst).unwrap().incidents.is_empty());
        run.complete("caught");
        assert!(run.engine.is_completed(run.inst));
    }
}

/// From its `end` listeners on a container has cancelled its triggers, so its
/// error handler does not catch either: it would run in a completing container,
/// whose `end` listeners would then start again.
#[test]
fn an_end_listener_error_starts_no_handler_of_a_completing_container() {
    let mut run = listener_throws("");
    run.complete("A");
    throw_e1(&mut run, "bye");
    assert_unhandled(&run);
}

/// The same for the second listener of the chain.
#[test]
fn a_later_end_listeners_error_starts_no_handler_either() {
    let ext = declarative(r#"["A"]"#).replace(
        "</bpmn:extensionElements>",
        r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="bye" /><zeebe:executionListener eventType="end" type="bye2" /></zeebe:executionListeners></bpmn:extensionElements>"#,
    );
    let inner = job_task("A") + &esp("err", true, ERROR, "X", &job_task("X"));
    let mut run = Run::start(parse(&adhoc(&ext, &inner)));
    run.complete("A");
    run.complete("bye");
    throw_e1(&mut run, "bye2");
    assert_unhandled(&run);
}

/// The catches outside the completing container still get that error.
#[test]
fn an_end_listener_error_reaches_the_catches_around_a_completing_container() {
    let boundary = format!(
        r#"<bpmn:boundaryEvent id="b" attachedToRef="host">{ERROR}</bpmn:boundaryEvent>
           {}<bpmn:endEvent id="b-e" />
           <bpmn:sequenceFlow id="b1" sourceRef="b" targetRef="caught" />
           <bpmn:sequenceFlow id="b2" sourceRef="caught" targetRef="b-e" />"#,
        job_task("caught")
    );
    let outer = esp("outer", true, ERROR, "caught", &job_task("caught"));
    for around in [boundary, outer] {
        let mut run = listener_throws(&around);
        run.complete("A");
        throw_e1(&mut run, "bye");
        assert!(run.open("X").is_empty());
        assert!(run.engine.instance(run.inst).unwrap().incidents.is_empty());
        run.complete("caught");
        assert!(run.engine.is_completed(run.inst));
    }
}

/// A tool activated from outside while the `end` listeners run finds the
/// handlers disarmed too, for an error and for an escalation.
#[test]
fn a_late_tool_beside_the_end_listeners_starts_no_handler() {
    let throw = r#"<bpmn:subProcess id="T"><bpmn:startEvent id="t-s" />
        <bpmn:intermediateThrowEvent id="t-x"><bpmn:escalationEventDefinition escalationRef="Esc" /></bpmn:intermediateThrowEvent>
        <bpmn:endEvent id="t-e" />
        <bpmn:sequenceFlow id="t1" sourceRef="t-s" targetRef="t-x" />
        <bpmn:sequenceFlow id="t2" sourceRef="t-x" targetRef="t-e" /></bpmn:subProcess>"#;
    let ext = declarative(r#"["A"]"#).replace(
        "</bpmn:extensionElements>",
        &format!("{END_LISTENER}</bpmn:extensionElements>"),
    );
    let escalation = r#"<bpmn:escalationEventDefinition escalationRef="Esc" />"#;
    let inner = job_task("A")
        + &job_task("B")
        + throw
        + &esp("err", true, ERROR, "X", &job_task("X"))
        + &esp("esc", false, escalation, "Y", &job_task("Y"));
    for tool in ["B", "T"] {
        let mut run = Run::start(parse(&adhoc(&ext, &inner)));
        run.complete("A");
        let ad_hoc_instance_key = run.container();
        run.apply(Command::ActivateAdHocActivities {
            ad_hoc_instance_key,
            activate_elements: vec![crate::model::AdHocActivateElement {
                element_id: tool.into(),
                variables: BTreeMap::new(),
            }],
            cancel_remaining: false,
        });
        if tool == "B" {
            throw_e1(&mut run, "B");
            assert_unhandled(&run);
        } else {
            assert!(run.open("Y").is_empty(), "the escalation is not caught");
            run.complete("bye");
            run.finish();
        }
    }
}

/// The same when no `end` listener got a job yet, because the first one's `type`
/// failed to evaluate: the late tool leaves that incident alone, and resolving
/// it completes the container. A migration arms nothing meanwhile.
#[test]
fn a_late_tool_beside_a_failed_first_end_listener_starts_no_handler() {
    let throw = r#"<bpmn:subProcess id="T"><bpmn:startEvent id="t-s" />
        <bpmn:endEvent id="t-e"><bpmn:escalationEventDefinition escalationRef="Esc" /></bpmn:endEvent>
        <bpmn:sequenceFlow id="t1" sourceRef="t-s" targetRef="t-e" /></bpmn:subProcess>"#;
    let escalation = r#"<bpmn:escalationEventDefinition escalationRef="Esc" />"#;
    let inner = job_task("A")
        + &job_task("B")
        + throw
        + &esp("err", true, ERROR, "X", &job_task("X"))
        + &esp("esc", true, escalation, "Y", &job_task("Y"));
    let listener = END_LISTENER.replace(r#"type="bye""#, r#"type="=missing""#);
    let agent_ext = AGENT.replace(
        "</bpmn:extensionElements>",
        &format!("{listener}</bpmn:extensionElements>"),
    );
    let declarative_ext = declarative(r#"["A"]"#).replace(
        "</bpmn:extensionElements>",
        &format!("{listener}</bpmn:extensionElements>"),
    );
    for (ext, agent) in [(&declarative_ext, false), (&agent_ext, true)] {
        for tool in ["B", "T"] {
            let host = adhoc(ext, &inner);
            let mut run = Run::start(parse(&host));
            if agent {
                run.turn(&[]);
            } else {
                run.complete("A");
            }
            let incidents = |run: &Run| -> Vec<Key> {
                let i = run.engine.instance(run.inst).unwrap();
                i.incidents
                    .iter()
                    .copied()
                    .filter(|k| {
                        run.engine.incident(*k).unwrap().state
                            == crate::state::IncidentState::Active
                    })
                    .collect()
            };
            let parked = incidents(&run);
            assert_eq!(parked.len(), 1);
            let ad_hoc_instance_key = run.container();
            run.apply(Command::ActivateAdHocActivities {
                ad_hoc_instance_key,
                activate_elements: vec![crate::model::AdHocActivateElement {
                    element_id: tool.into(),
                    variables: BTreeMap::new(),
                }],
                cancel_remaining: false,
            });
            if tool == "B" {
                throw_e1(&mut run, "B");
            }
            assert!(run.open("X").is_empty() && run.open("Y").is_empty());
            assert!(incidents(&run).contains(&parked[0]), "still parked");
            if tool == "B" {
                assert_eq!(incidents(&run).len(), 2, "the tool's error is unhandled");
                continue;
            }
            assert_migration_arms_nothing(&mut run, &host);
            run.apply(Command::SetVariables {
                scope_key: run.inst,
                variables: BTreeMap::from([("missing".into(), Value::Str("bye".into()))]),
                local: false,
            });
            run.apply(Command::ResolveIncident {
                incident_key: parked[0],
            });
            run.complete("bye");
            run.finish();
        }
    }
}

/// It is no tool, so its own execution listeners run like those of any event
/// sub-process, and the container waits for them.
#[test]
fn its_own_execution_listeners_run() {
    let listeners = r#"triggeredByEvent="true"><bpmn:extensionElements><zeebe:executionListeners><zeebe:executionListener eventType="start" type="hi" /><zeebe:executionListener eventType="end" type="bye" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    for interrupting in [false, true] {
        let handler = handler_esp(interrupting, NON_INTERRUPTING_SIGNAL)
            .replace(r#"triggeredByEvent="true">"#, listeners);
        let host = adhoc(&declarative(r#"["A"]"#), &(job_task("A") + &handler));
        let mut run = Run::start(parse(&host));
        run.signal();
        if !interrupting {
            run.complete("A");
        }
        for job in ["hi", "H", "bye"] {
            assert!(run.open("next").is_empty(), "{job} keeps it open");
            run.complete(job);
        }
        run.finish();
    }
}
