//! #633: compensation inside an ad-hoc sub-process. Zeebe wires its
//! compensation subscriptions into both the ad-hoc container and each
//! activated tool's `#innerInstance`: a completed tool's handler can be
//! compensated by a throw on its own execution path, or, once the container
//! completed, by a throw in the enclosing scope.
use super::adhoc_completion_wait::migrate_host;
use super::*;

/// `s -> host (ad-hoc) -> next -> undo (compensation throw) -> e`. `adhoc` is
/// the container's extension elements, `inner` its content, `outer` is added at
/// process level.
pub(super) fn model(process: &str, adhoc: &str, inner: &str, outer: &str) -> ProcessDefinition {
    crate::bpmn::parse_bpmn(&model_xml(process, adhoc, inner, outer))
        .unwrap()
        .remove(0)
}

pub(super) fn model_xml(process: &str, adhoc: &str, inner: &str, outer: &str) -> String {
    format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="{process}">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="host">
            {adhoc}
            {inner}
          </bpmn:adHocSubProcess>
          {next}
          <bpmn:intermediateThrowEvent id="undo"><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>
          <bpmn:endEvent id="e" />
          {outer}
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="host" />
          <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="next" />
          <bpmn:sequenceFlow id="f3" sourceRef="next" targetRef="undo" />
          <bpmn:sequenceFlow id="f4" sourceRef="undo" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#,
        next = task("next", ""),
    )
}

/// A service task whose job type is its id.
pub(super) fn task(id: &str, attrs: &str) -> String {
    format!(
        r#"<bpmn:serviceTask id="{id}" {attrs}><bpmn:extensionElements><zeebe:taskDefinition type="{id}" /></bpmn:extensionElements></bpmn:serviceTask>"#
    )
}

/// Task `id` with compensation handler `undo-{id}`.
pub(super) fn compensable_task(id: &str) -> String {
    format!(
        r#"{}<bpmn:boundaryEvent id="{id}-comp" attachedToRef="{id}"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
           {}<bpmn:association id="{id}-assoc" sourceRef="{id}-comp" targetRef="undo-{id}" />"#,
        task(id, ""),
        task(&format!("undo-{id}"), r#"isForCompensation="true""#),
    )
}

pub(super) fn activating(tools: &str) -> String {
    format!(
        r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='={tools}' /></bpmn:extensionElements>"#
    )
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
        let process = def.id.clone();
        run.apply(Command::DeployProcess(def));
        run.inst = run
            .apply(Command::create_instance(process))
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
        #[cfg(feature = "serde")]
        self.restart_from_snapshot();
        events
    }

    /// Continues on an engine restored from a serialised snapshot (#4871), so
    /// every test also covers a restart after each command.
    #[cfg(feature = "serde")]
    fn restart_from_snapshot(&mut self) {
        let json = serde_json::to_string(&self.engine.snapshot()).unwrap();
        let mut restored = Engine::from_snapshot(serde_json::from_str(&json).unwrap());
        assert_eq!(
            restored.state(),
            self.engine.state(),
            "live and restored state agree"
        );
        carry_host_settings(&self.engine, &mut restored);
        self.engine = restored;
    }

    /// Completes the one open job of `job_type`.
    pub(super) fn complete(&mut self, job_type: &str) -> Vec<Event> {
        let jobs = self.open(job_type);
        assert_eq!(jobs.len(), 1, "exactly one open {job_type} job");
        let activated = self.engine.activate_jobs(job_type, "w", 1, 60_000, 0);
        assert_eq!(activated.len(), 1);
        self.apply(Command::complete_job(jobs[0]))
    }

    pub(super) fn open(&self, job_type: &str) -> Vec<Key> {
        self.engine
            .state()
            .jobs
            .values()
            .filter(|j| {
                j.job_type.as_str() == job_type && j.state == crate::state::JobState::Created
            })
            .map(|j| j.key)
            .collect()
    }

    fn compensable(&self) -> usize {
        self.engine.instance(self.inst).unwrap().compensable.len()
    }

    pub(super) fn done(&self) -> bool {
        self.engine.is_completed(self.inst)
    }
}

/// Copies what the host chooses and a snapshot leaves out: a restarted host
/// sets it again. A setting a [`Run`] test changes belongs here, otherwise the
/// first command silently resets it to its default.
#[cfg(feature = "serde")]
fn carry_host_settings(from: &Engine, to: &mut Engine) {
    to.adhoc_completion_waits = from.adhoc_completion_waits;
    to.adhoc_terminated_tool_release = from.adhoc_terminated_tool_release;
    to.adhoc_cancelled_end_listeners = from.adhoc_cancelled_end_listeners;
    to.element_lifecycle_instants = from.element_lifecycle_instants;
    to.event_subprocess_enclosing_compensation = from.event_subprocess_enclosing_compensation;
    to.listener_job_error_rejection = from.listener_job_error_rejection;
    to.activation_budget = from.activation_budget;
}

/// The restart after each command keeps the host's settings (#4871).
#[cfg(feature = "serde")]
#[test]
fn a_restart_keeps_the_host_settings() {
    let mut run = Run::start(model("p", &activating(r#"["A"]"#), &task("A", ""), ""));
    let engine = &mut run.engine;
    engine.set_adhoc_completion_waits(false);
    engine.set_adhoc_terminated_tool_release(false);
    engine.set_adhoc_cancelled_end_listeners(false);
    engine.set_element_lifecycle_instants(false);
    engine.set_event_subprocess_enclosing_compensation(false);
    engine.set_listener_job_error_rejection(false);
    engine.set_activation_budget_for_test(7);
    run.complete("A");
    let engine = &run.engine;
    assert!(!engine.adhoc_completion_waits);
    assert!(!engine.adhoc_terminated_tool_release);
    assert!(!engine.adhoc_cancelled_end_listeners);
    assert!(!engine.element_lifecycle_instants);
    assert!(!engine.event_subprocess_enclosing_compensation);
    assert!(!engine.listener_job_error_rejection);
    assert_eq!(engine.activation_budget, 7);
}

/// The issue's case: tools completed inside the container are compensated by a
/// throw reached after it.
#[test]
fn a_throw_after_the_container_compensates_its_completed_tools() {
    let mut run = Run::start(model(
        "p",
        &activating(r#"["A","B"]"#),
        &(compensable_task("A") + &compensable_task("B")),
        "",
    ));
    run.complete("B");
    run.complete("A");
    assert!(run.open("undo-A").is_empty(), "nothing compensates yet");
    // Two tools, one scope subscription per inner instance, one for the host.
    assert_eq!(run.compensable(), 5);

    let events = run.complete("next");
    let handlers = events.iter().find_map(|e| match e {
        Event::CompensationTriggered { handlers, .. } => Some(handlers.clone()),
        _ => None,
    });
    assert_eq!(
        handlers,
        Some(vec!["undo-B".to_string(), "undo-A".to_string()]),
        "in completion order"
    );
    run.complete("undo-A");
    assert!(!run.done(), "the throw waits for every handler");
    run.complete("undo-B");
    assert!(run.done());
}

/// A job-worker (agent) container completes through its agent job, and its tools
/// are compensated like an expression-activated container's.
#[test]
fn a_job_worker_container_compensates_its_completed_tools() {
    let agent =
        r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>"#;
    let mut run = Run::start(model("p", agent, &compensable_task("A"), ""));
    let turn = |run: &mut Run, tools: &[&str]| {
        let jobs = run.engine.activate_jobs("agent", "w", 1, 60_000, 0);
        assert_eq!(jobs.len(), 1);
        run.apply(Command::complete_job_with_result(
            jobs[0].key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: tools.iter().map(|t| activate_element(t)).collect(),
                completion_condition_fulfilled: tools.is_empty(),
                ..Default::default()
            },
        ));
    };
    turn(&mut run, &["A"]);
    run.complete("A");
    turn(&mut run, &[]);
    run.complete("next");
    run.complete("undo-A");
    assert!(run.done());
}

const END_LISTENER: &str = r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners>"#;

/// Every live job on the ad-hoc container `key`.
fn container_jobs(run: &Run, key: Key) -> Vec<String> {
    run.engine
        .state()
        .jobs_on(key)
        .filter(|j| j.state.is_live())
        .map(|j| j.job_type.to_string())
        .collect()
}

fn cancel_remaining(run: &mut Run, ad_hoc_instance_key: Key) {
    run.apply(Command::ActivateAdHocActivities {
        ad_hoc_instance_key,
        activate_elements: vec![],
        cancel_remaining: true,
    });
}

/// Cancelling a container that waits on an `end` listener leaves exactly one
/// listener job, whichever way the cancellation is triggered (#4853): the open
/// one if nothing else is left to cancel, a new one after another tool ran.
#[test]
fn cancelling_a_completing_container_keeps_one_end_listener() {
    for by_condition in [false, true] {
        let host = format!(
            r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' />{END_LISTENER}</bpmn:extensionElements><bpmn:completionCondition>=stop = true</bpmn:completionCondition>"#
        );
        let inner = compensable_task("A") + &compensable_task("B");
        let mut run = Run::start(model("p", &host, &inner, ""));
        run.apply(Command::SetVariables {
            scope_key: run.inst,
            variables: vars(&[("stop", Value::Bool(false))]),
            local: false,
        });
        run.complete("A");
        let key = adhoc_key(&run, "host");
        assert_eq!(container_jobs(&run, key), ["audit"]);
        let before = run.open("audit");
        if by_condition {
            activate_tool(&mut run, "host", "B");
            run.apply(Command::SetVariables {
                scope_key: run.inst,
                variables: vars(&[("stop", Value::Bool(true))]),
                local: false,
            });
            run.complete("B");
        } else {
            cancel_remaining(&mut run, key);
        }
        assert_eq!(container_jobs(&run, key), ["audit"], "{by_condition}");
        assert_eq!(run.open("audit") != before, by_condition);
        run.complete("audit");
        run.complete("next");
        if by_condition {
            run.complete("undo-B");
        }
        run.complete("undo-A");
        assert!(run.done(), "{by_condition}");
    }
}

/// An agent container whose agent ended the loop, with its `end` listener open.
fn completing_agent_container() -> (Run, Key) {
    let agent = format!(
        r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" />{END_LISTENER}</bpmn:extensionElements>"#
    );
    let inner = compensable_task("A") + &compensable_task("B");
    let mut run = Run::start(model("p", &agent, &inner, ""));
    let key = adhoc_key(&run, "host");
    run.complete("agent");
    assert_eq!(container_jobs(&run, key), ["audit"]);
    (run, key)
}

/// A tool activated after the agent ended the loop completes the container
/// again when it finishes; the agent gets no further turn.
#[test]
fn a_late_tool_keeps_an_agent_container_completing() {
    for listener_first in [false, true] {
        let (mut run, key) = completing_agent_container();
        activate_tool(&mut run, "host", "B");
        if listener_first {
            run.complete("audit");
            assert!(run.open("next").is_empty(), "B still runs");
        }
        run.complete("B");
        assert_eq!(container_jobs(&run, key), ["audit"], "{listener_first}");
        run.complete("audit");
        assert!(container_jobs(&run, key).is_empty());
        run.complete("next");
        run.complete("undo-B");
        assert!(run.done(), "{listener_first}");
    }
}

/// A container never has two jobs of its own: a tool activated from outside
/// that drains while the agent's job is open replaces that job.
#[test]
fn an_agent_container_has_one_job_and_leaves_none_behind() {
    for cancel in [false, true] {
        let agent = r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>"#;
        let mut run = Run::start(model("p", agent, &compensable_task("A"), ""));
        let key = adhoc_key(&run, "host");
        activate_tool(&mut run, "host", "A");
        run.complete("A");
        assert_eq!(container_jobs(&run, key), ["agent"]);
        if cancel {
            cancel_remaining(&mut run, key);
        } else {
            run.complete("agent");
        }
        assert!(container_jobs(&run, key).is_empty(), "{cancel}");
        run.complete("next");
        run.complete("undo-A");
        assert!(run.done(), "{cancel}");
    }
}

/// Only a tool that completed has something to compensate.
#[test]
fn a_tool_that_was_never_activated_is_not_compensated() {
    let mut run = Run::start(model(
        "p",
        &activating(r#"["A"]"#),
        &(compensable_task("A") + &compensable_task("B")),
        "",
    ));
    run.complete("A");
    run.complete("next");
    assert!(run.open("undo-B").is_empty());
    run.complete("undo-A");
    assert!(run.done());
}

/// A throw run as a tool compensates its own execution path only, and the
/// container waits for the handlers.
#[test]
fn a_throw_inside_the_container_compensates_only_its_own_path() {
    let inner = compensable_task("A")
        + &compensable_task("B")
        + r#"<bpmn:intermediateThrowEvent id="T"><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>
             <bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="T" />"#;
    let mut run = Run::start(model("p", &activating(r#"["A","B"]"#), &inner, ""));
    run.complete("B");
    run.complete("A");
    assert!(run.open("undo-B").is_empty(), "B is on another path");
    assert!(
        run.open("next").is_empty(),
        "the host waits for the handler"
    );
    run.complete("undo-A");
    run.complete("next");
    assert!(run.open("undo-A").is_empty(), "A is compensated only once");
    run.complete("undo-B");
    assert!(run.done());
}

/// `activityRef` resolves to a sibling tool, and to the container itself.
#[test]
fn a_targeted_throw_compensates_the_referenced_tool_or_container() {
    let inner = compensable_task("A")
        + &compensable_task("B")
        + r#"<bpmn:intermediateThrowEvent id="T"><bpmn:compensateEventDefinition activityRef="A" /></bpmn:intermediateThrowEvent>
             <bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="B" />
             <bpmn:sequenceFlow id="i2" sourceRef="B" targetRef="T" />"#;
    let mut def = model("p", &activating(r#"["A"]"#), &inner, "");
    def.elements.get_mut("undo").unwrap().kind = ElementKind::CompensationActivityThrowEvent {
        activity_ref: "host".into(),
    };
    let mut run = Run::start(def);
    run.complete("A");
    run.complete("B");
    assert!(run.open("undo-B").is_empty(), "only A is referenced");
    run.complete("undo-A");
    run.complete("next");
    run.complete("undo-B");
    assert!(run.done());
}

/// A throw with nothing to compensate passes through.
#[test]
fn a_throw_tool_with_nothing_to_compensate_completes() {
    let inner = compensable_task("A")
        + r#"<bpmn:intermediateThrowEvent id="T"><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>"#;
    let mut run = Run::start(model("p", &activating(r#"["T"]"#), &inner, ""));
    run.complete("next");
    assert!(run.done());
}

/// A container with a compensable tool that never ran has nothing to
/// compensate, so its completion records no scope subscription.
#[test]
fn a_container_whose_completed_tools_are_not_compensable_records_no_subscription() {
    let mut run = Run::start(model(
        "p",
        &activating(r#"["plain"]"#),
        &(compensable_task("A") + &task("plain", "")),
        "",
    ));
    run.complete("plain");
    assert_eq!(run.compensable(), 0);
    run.complete("next");
    assert!(run.done());
    assert!(!run
        .log
        .iter()
        .any(|e| matches!(e, Event::CompensationTriggered { .. })));
}

/// Activities inside an embedded sub-process tool are reached through it.
#[test]
fn a_throw_after_the_container_reaches_into_a_subprocess_tool() {
    let inner = format!(
        r#"<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />{}<bpmn:endEvent id="se" />
             <bpmn:sequenceFlow id="i1" sourceRef="ss" targetRef="A" />
             <bpmn:sequenceFlow id="i2" sourceRef="A" targetRef="se" /></bpmn:subProcess>"#,
        compensable_task("A")
    );
    let mut run = Run::start(model("p", &activating(r#"["sub"]"#), &inner, ""));
    run.complete("A");
    run.complete("next");
    run.complete("undo-A");
    assert!(run.done());
}

/// A nested ad-hoc container (#631) is a scope inside its own inner instance: a
/// throw on the outer path after it, and one after the outer container, both
/// reach the nested container's tools, each once.
#[test]
fn a_nested_adhoc_container_is_compensated_through_its_scope() {
    let nested = |id: &str, tool: &str| {
        format!(
            r#"<bpmn:adHocSubProcess id="{id}">{}{}</bpmn:adHocSubProcess>"#,
            activating(&format!(r#"["{tool}"]"#)),
            compensable_task(tool)
        )
    };
    let inner = nested("in1", "A")
        + &nested("in2", "B")
        + r#"<bpmn:intermediateThrowEvent id="T"><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>
             <bpmn:sequenceFlow id="i1" sourceRef="in1" targetRef="T" />"#;
    let mut run = Run::start(model("p", &activating(r#"["in1","in2"]"#), &inner, ""));
    run.complete("B");
    run.complete("A");
    assert!(run.open("undo-B").is_empty(), "B is on another path");
    run.complete("undo-A");
    run.complete("next");
    assert!(run.open("undo-A").is_empty(), "A is compensated only once");
    run.complete("undo-B");
    assert!(run.done());
}

/// A path cut short by `cancelRemainingInstances` drops its subscriptions
/// (Zeebe `deleteSubscriptionsOfSubprocess`); a finished path keeps them.
#[test]
fn cancelling_the_remaining_tools_drops_only_their_subscriptions() {
    let inner = format!(
        r#"{}{}{}<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />
           <bpmn:completionCondition>=stop = true</bpmn:completionCondition>"#,
        compensable_task("A"),
        compensable_task("B"),
        task("C", ""),
    );
    let mut run = Run::start(model("p", &activating(r#"["A","B"]"#), &inner, ""));
    // A -> C keeps A's path running until B's completion fulfils the condition.
    run.complete("A");
    run.apply(Command::SetVariables {
        scope_key: run.inst,
        variables: vars(&[("stop", Value::Bool(true))]),
        local: false,
    });
    run.complete("B");
    assert!(run.open("C").is_empty(), "C was cancelled");
    run.complete("next");
    assert!(run.open("undo-A").is_empty(), "A's path was cancelled");
    run.complete("undo-B");
    assert!(run.done());
}

/// Interrupting the container drops the subscriptions of every path,
/// including those that already finished.
#[test]
fn interrupting_the_container_drops_every_path() {
    let outer = r#"<bpmn:boundaryEvent id="stop" attachedToRef="host"><bpmn:timerEventDefinition><bpmn:timeDuration>PT1M</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:boundaryEvent>
                   <bpmn:sequenceFlow id="o1" sourceRef="stop" targetRef="next" />"#;
    let mut run = Run::start(model(
        "p",
        &activating(r#"["A","B"]"#),
        &(compensable_task("A") + &compensable_task("B")),
        outer,
    ));
    run.complete("A");
    assert_eq!(run.compensable(), 1);
    run.apply(Command::TriggerTimers { now: 10_000_000 });
    assert_eq!(run.compensable(), 0);
    run.complete("next");
    assert!(run.done(), "nothing is left to compensate");
}

/// A compensation boundary on the container itself runs its own handler
/// instead of the tools' (as for any sub-process).
#[test]
fn an_explicit_handler_on_the_container_wins_over_its_tools() {
    let outer = format!(
        r#"<bpmn:boundaryEvent id="hc" attachedToRef="host"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
           {}<bpmn:association id="ha" sourceRef="hc" targetRef="undo-host" />"#,
        task("undo-host", r#"isForCompensation="true""#)
    );
    let mut run = Run::start(model(
        "p",
        &activating(r#"["A"]"#),
        &compensable_task("A"),
        &outer,
    ));
    run.complete("A");
    run.complete("next");
    assert!(run.open("undo-A").is_empty());
    run.complete("undo-host");
    assert!(run.done());
}

/// Subscriptions of a completed container follow its migration.
#[test]
fn completed_tools_stay_compensable_across_a_migration() {
    let def = |process: &str| model(process, &activating(r#"["A"]"#), &compensable_task("A"), "");
    let mut run = Run::start(def("p"));
    run.complete("A");
    let before = run.compensable();
    let target = run
        .apply(Command::DeployProcess(def("p2")))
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
            ("next".to_string(), "next".to_string()),
            ("A-comp".to_string(), "A-comp".to_string()),
        ],
    ));
    assert_eq!(run.compensable(), before);
    run.complete("next");
    run.complete("undo-A");
    assert!(run.done());
}

/// An older peer cannot replay the new shapes, so only a definition using them
/// demands the capability; a plain container's journal stays unchanged.
#[test]
fn only_a_compensating_container_requires_the_capability() {
    let cap = crate::model_capability::ADHOC_COMPENSATION_CAPABILITY;
    let requires = |def: &ProcessDefinition| def.required_model_capabilities().contains(&cap);
    let with = model("p", &activating(r#"["A"]"#), &compensable_task("A"), "");
    assert!(requires(&with));
    let without = model("p", &activating(r#"["A"]"#), &task("A", ""), "");
    assert!(!requires(&without));
    let run = Run::start(without);
    assert!(run.log.iter().all(|e| !matches!(
        e,
        Event::AdHocToolActivated {
            path_root: Some(_),
            ..
        }
    )));
}

/// A path whose next tool failed to activate waits on a container incident with
/// no inner instance of its own. It is unfinished, so cancelling the container
/// drops its subscriptions too.
#[test]
fn cancelling_drops_a_path_waiting_on_a_failed_tool_activation() {
    let failing_input = r#"<bpmn:serviceTask id="C"><bpmn:extensionElements><zeebe:taskDefinition type="C" /><zeebe:ioMapping><zeebe:input source="=assert(missing, missing != null)" target="x" /></zeebe:ioMapping></bpmn:extensionElements></bpmn:serviceTask>"#;
    let failing_type = r#"<bpmn:serviceTask id="C"><bpmn:extensionElements><zeebe:taskDefinition type="=missing" /></bpmn:extensionElements></bpmn:serviceTask>"#;
    for failing in [failing_input, failing_type] {
        let inner = format!(
            r#"{}{}{failing}<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />
               <bpmn:completionCondition>=stop = true</bpmn:completionCondition>"#,
            compensable_task("A"),
            compensable_task("B"),
        );
        let mut run = Run::start(model("p", &activating(r#"["A","B"]"#), &inner, ""));
        run.complete("A");
        assert_eq!(
            run.engine.instance(run.inst).unwrap().incidents.len(),
            1,
            "C's activation failed"
        );
        run.apply(Command::SetVariables {
            scope_key: run.inst,
            variables: vars(&[("stop", Value::Bool(true))]),
            local: false,
        });
        run.complete("B");
        run.complete("next");
        assert!(run.open("undo-A").is_empty(), "A's path never finished");
        run.complete("undo-B");
        assert!(run.done());
    }
}

/// A path completes with its LAST tool, compensable or not: paths are
/// compensated in that order, not in the order of their last compensable tool.
#[test]
fn paths_are_compensated_in_the_order_they_finished() {
    let inner = format!(
        r#"{}{}{}<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />"#,
        compensable_task("A"),
        compensable_task("B"),
        task("C", ""),
    );
    let mut run = Run::start(model("p", &activating(r#"["A","B"]"#), &inner, ""));
    run.complete("A");
    run.complete("B");
    run.complete("C");
    let events = run.complete("next");
    let handlers = events.iter().find_map(|e| match e {
        Event::CompensationTriggered { handlers, .. } => Some(handlers.clone()),
        _ => None,
    });
    assert_eq!(
        handlers,
        Some(vec!["undo-B".to_string(), "undo-A".to_string()]),
        "B's path finished before A -> C did"
    );
}

/// Interrupting an enclosing sub-process drops the subscriptions of every scope
/// that already completed inside it, whether an ad-hoc container (whose runtime
/// record is gone by then) or an embedded sub-process.
#[test]
fn interrupting_an_enclosing_scope_drops_completed_nested_scopes() {
    let adhoc = format!(
        r#"<bpmn:adHocSubProcess id="nested">{}{}</bpmn:adHocSubProcess>"#,
        activating(r#"["A"]"#),
        compensable_task("A"),
    );
    let embedded = format!(
        r#"<bpmn:subProcess id="nested"><bpmn:startEvent id="ns" />{}<bpmn:endEvent id="ne" />
             <bpmn:sequenceFlow id="n1" sourceRef="ns" targetRef="A" />
             <bpmn:sequenceFlow id="n2" sourceRef="A" targetRef="ne" /></bpmn:subProcess>"#,
        compensable_task("A"),
    );
    for nested in [adhoc, embedded] {
        let xml = format!(
            r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="p">
              <bpmn:startEvent id="s" />
              <bpmn:subProcess id="outer">
                <bpmn:startEvent id="os" />
                {nested}
                {wait}
                <bpmn:endEvent id="oe" />
                <bpmn:sequenceFlow id="o1" sourceRef="os" targetRef="nested" />
                <bpmn:sequenceFlow id="o2" sourceRef="nested" targetRef="wait" />
                <bpmn:sequenceFlow id="o3" sourceRef="wait" targetRef="oe" />
              </bpmn:subProcess>
              <bpmn:boundaryEvent id="stop" attachedToRef="outer"><bpmn:timerEventDefinition><bpmn:timeDuration>PT1M</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:boundaryEvent>
              {after}
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="outer" />
              <bpmn:sequenceFlow id="f2" sourceRef="outer" targetRef="e" />
              <bpmn:sequenceFlow id="f3" sourceRef="stop" targetRef="after" />
              <bpmn:sequenceFlow id="f4" sourceRef="after" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#,
            wait = task("wait", ""),
            after = task("after", ""),
        );
        let mut run = Run::start(crate::bpmn::parse_bpmn(&xml).unwrap().remove(0));
        run.complete("A");
        assert!(run.compensable() > 0 && run.open("wait").len() == 1);
        run.apply(Command::TriggerTimers { now: 60_000 });
        assert_eq!(run.open("after").len(), 1, "outer was interrupted");
        assert_eq!(run.compensable(), 0, "nothing is left to compensate");
    }
}

/// A modification terminating the last running tool of a path terminates the
/// path: its completed tools are not compensated later. A path that still has a
/// parallel tool running carries on and stays compensable.
#[test]
fn a_path_terminated_by_a_modification_is_not_compensated() {
    for forked in [false, true] {
        let fork = if forked {
            task("D", "") + r#"<bpmn:sequenceFlow id="i2" sourceRef="A" targetRef="D" />"#
        } else {
            String::new()
        };
        let inner = format!(
            r#"{}{}{}{fork}<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />
               <bpmn:completionCondition>=stop = true</bpmn:completionCondition>"#,
            compensable_task("A"),
            compensable_task("B"),
            task("C", ""),
        );
        let mut run = Run::start(model("p", &activating(r#"["A","B"]"#), &inner, ""));
        run.complete("A");
        run.apply(Command::ModifyInstance {
            instance_key: run.inst,
            activate_instructions: vec![],
            terminate_instructions: vec![],
            terminate_element_ids: vec!["C".into()],
            move_instructions: vec![],
        });
        assert_eq!(run.compensable(), usize::from(forked));
        if forked {
            run.complete("D");
        }
        run.apply(Command::SetVariables {
            scope_key: run.inst,
            variables: vars(&[("stop", Value::Bool(true))]),
            local: false,
        });
        run.complete("B");
        run.complete("next");
        assert_eq!(run.open("undo-A").len(), usize::from(forked));
        if forked {
            run.complete("undo-A");
        }
        run.complete("undo-B");
        assert!(run.done());
    }
}

/// Terminating many paths costs one pass, not one per path: ended inner
/// instances leave the live path map, and one modification clears all the paths
/// it ended with one event.
#[test]
fn terminating_many_paths_does_not_rescan_the_container_history() {
    const PATHS: usize = 8;
    let inner = format!(
        r#"{}{}{}<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />
           <bpmn:completionCondition>=stop = true</bpmn:completionCondition>"#,
        compensable_task("A"),
        compensable_task("B"),
        task("C", ""),
    );
    let mut tools = vec![r#""A""#; PATHS];
    tools.push(r#""B""#);
    let tools = format!("[{}]", tools.join(","));
    let mut run = Run::start(model("p", &activating(&tools), &inner, ""));
    let live_paths = |run: &Run| {
        let host = run.engine.instance(run.inst).unwrap();
        host.adhoc_instances
            .values()
            .next()
            .unwrap()
            .path_roots
            .len()
    };
    for job in run.engine.activate_jobs("A", "w", PATHS, 60_000, 0) {
        run.apply(Command::complete_job(job.key));
    }
    assert_eq!(run.open("C").len(), PATHS);
    assert_eq!(run.compensable(), PATHS);
    assert_eq!(
        live_paths(&run),
        PATHS + 1,
        "the ended A instances are gone"
    );

    let events = run.apply(Command::ModifyInstance {
        instance_key: run.inst,
        activate_instructions: vec![],
        terminate_instructions: vec![],
        terminate_element_ids: vec!["C".into()],
        move_instructions: vec![],
    });
    let clears = events
        .iter()
        .filter(|e| matches!(e, Event::ScopedCompensationCleared { .. }))
        .count();
    assert_eq!(clears, 1, "one clear for the whole modification");
    assert_eq!(run.compensable(), 0);
    assert_eq!(live_paths(&run), 1, "only B is left");
    run.apply(Command::SetVariables {
        scope_key: run.inst,
        variables: vars(&[("stop", Value::Bool(true))]),
        local: false,
    });
    run.complete("B");
    run.complete("next");
    run.complete("undo-B");
    assert!(run.done());
}

/// An ad-hoc container keeps its own tools, whether it is a compensation handler
/// itself or sits in the body of a handler or of a sub-process tool.
#[test]
fn an_adhoc_container_inside_retained_content_runs_its_own_tools() {
    let container = |attrs: &str| {
        format!(
            r#"<bpmn:adHocSubProcess id="H" {attrs}>{}{}</bpmn:adHocSubProcess>"#,
            activating(r#"["UndoStep"]"#),
            task("UndoStep", ""),
        )
    };
    let sub = |id: &str, attrs: &str| {
        format!(
            r#"<bpmn:subProcess id="{id}" {attrs}><bpmn:startEvent id="hs" />{}<bpmn:endEvent id="he" />
                 <bpmn:sequenceFlow id="h1" sourceRef="hs" targetRef="H" />
                 <bpmn:sequenceFlow id="h2" sourceRef="H" targetRef="he" /></bpmn:subProcess>"#,
            container("")
        )
    };
    let for_compensation = r#"isForCompensation="true""#;
    let handled_by = |handler: &str, id: &str| {
        format!(
            r#"{}<bpmn:boundaryEvent id="ac" attachedToRef="A"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
               {handler}<bpmn:association id="aa" sourceRef="ac" targetRef="{id}" />"#,
            task("A", "")
        )
    };
    for inner in [
        handled_by(&container(for_compensation), "H"),
        handled_by(&sub("S", for_compensation), "S"),
    ] {
        let mut run = Run::start(model("p", &activating(r#"["A"]"#), &inner, ""));
        run.complete("A");
        run.complete("next");
        run.complete("UndoStep");
        assert!(run.done());
    }
    let mut run = Run::start(model("p", &activating(r#"["S"]"#), &sub("S", ""), ""));
    run.complete("UndoStep");
    run.complete("next");
    assert!(run.done());
}

/// What a handler writes to a seeded path variable is what the throw's flow
/// guards and output mappings read; an input mapping of the throw stays local
/// to it and shadows the path's value.
#[test]
fn a_throw_tool_reads_what_its_handlers_wrote_to_the_seeded_path() {
    let agent =
        r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>"#;
    let output = r#"<zeebe:output source="=result" target="seen" />"#;
    let input = r#"<zeebe:input source="=7" target="result" />"#;
    for (io, guard, seen) in [
        ("", "=result = 1", None),
        (output, "=result = 1", Some(1)),
        (&format!("{input}{output}"), "=result = 7", Some(7)),
    ] {
        let inner = format!(
            r#"{}{}<bpmn:intermediateThrowEvent id="T"><bpmn:extensionElements><zeebe:ioMapping>{io}</zeebe:ioMapping></bpmn:extensionElements><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>
               <bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="T" />
               <bpmn:sequenceFlow id="i2" sourceRef="T" targetRef="C"><bpmn:conditionExpression>{guard}</bpmn:conditionExpression></bpmn:sequenceFlow>"#,
            compensable_task("A"),
            task("C", ""),
        );
        let mut run = Run::start(model("p", agent, &inner, ""));
        let jobs = run.engine.activate_jobs("agent", "w", 1, 60_000, 0);
        run.apply(Command::complete_job_with_result(
            jobs[0].key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with("A", &[("result", Value::Int(0))])],
                ..Default::default()
            },
        ));
        run.complete("A");
        let undo = run.engine.activate_jobs("undo-A", "w", 1, 60_000, 0);
        assert_eq!(undo.len(), 1);
        run.apply(Command::complete_job_with(
            undo[0].key,
            vars(&[("result", Value::Int(1))]),
        ));
        assert_eq!(run.open("C").len(), 1, "guard {guard} with io [{io}]");
        let host = run.engine.instance(run.inst).unwrap();
        let written = host
            .scope_variables
            .values()
            .chain([&*host.variables])
            .find_map(|m| m.get("seen"));
        assert_eq!(written, seen.map(Value::Int).as_ref());
    }
}

pub(super) fn adhoc_key(run: &Run, container: &str) -> Key {
    run.engine
        .instance(run.inst)
        .unwrap()
        .adhoc_instances
        .iter()
        .find(|(_, a)| a.element_id == container)
        .map(|(key, _)| *key)
        .unwrap()
}

pub(super) fn activate_tool(run: &mut Run, container: &str, tool: &str) {
    let ad_hoc_instance_key = adhoc_key(run, container);
    run.apply(Command::ActivateAdHocActivities {
        ad_hoc_instance_key,
        activate_elements: vec![activate_element(tool)],
        cancel_remaining: false,
    });
}

/// A nested container whose completion is deferred (its parent's output
/// collection is mis-typed) keeps running and can take another tool. Every path
/// that finishes before it really completes is compensable, not only those
/// finished by the first attempt.
#[test]
fn a_tool_activated_after_a_deferred_completion_is_compensated() {
    let inner = format!(
        r#"<bpmn:adHocSubProcess id="in">{}{}{}</bpmn:adHocSubProcess>"#,
        activating(r#"["A"]"#),
        compensable_task("A"),
        compensable_task("B"),
    );
    let host = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["in"]' outputCollection="results" outputElement="=1" /></bpmn:extensionElements>"#;
    // B finishes before the incident is resolved, is still running then, or was
    // never activated.
    for late in [Some(true), Some(false), None] {
        let mut run = Run::start(model("p", host, &inner, ""));
        let set_results = |run: &mut Run, value: Value| {
            let scope_key = adhoc_key(run, "host");
            run.apply(Command::SetVariables {
                scope_key,
                variables: vars(&[("results", value)]),
                local: true,
            });
        };
        set_results(&mut run, Value::Str("broken".into()));
        run.complete("A");
        if late.is_some() {
            activate_tool(&mut run, "in", "B");
        }
        set_results(&mut run, Value::List(Vec::new()));
        if late == Some(true) {
            run.complete("B");
        }
        let incident_key = *run
            .engine
            .instance(run.inst)
            .unwrap()
            .incidents
            .first()
            .unwrap();
        run.apply(Command::ResolveIncident { incident_key });
        if late == Some(false) {
            assert!(run.open("next").is_empty(), "B keeps the container running");
            run.complete("B");
        }
        let host = run.engine.instance(run.inst).unwrap();
        assert!(host.adhoc_instances.is_empty(), "both containers are gone");
        run.complete("next");
        if late.is_some() {
            run.complete("undo-B");
        }
        run.complete("undo-A");
        assert!(run.done(), "{late:?}");
    }
}

/// The same window opens while a container waits on its `end` listeners.
#[test]
fn a_tool_activated_while_end_listeners_run_is_compensated() {
    let host = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' /><zeebe:executionListeners><zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    let inner = compensable_task("A") + &compensable_task("B");
    let mut run = Run::start(model("p", host, &inner, ""));
    run.complete("A");
    activate_tool(&mut run, "host", "B");
    run.complete("B");
    // The listeners run again for the late tool: one open job, none orphaned.
    run.complete("audit");
    assert!(run.open("audit").is_empty());
    run.complete("next");
    run.complete("undo-B");
    run.complete("undo-A");
    assert!(run.done());
}

/// A tool still running when a parked completion is retried: the container
/// waits for it instead of completing around it.
#[test]
fn a_container_never_completes_around_a_running_path() {
    // The container's own completion is parked on a failing output mapping.
    let mapping = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' /><zeebe:ioMapping><zeebe:output source="=assert(ok, ok != null)" target="x" /></zeebe:ioMapping></bpmn:extensionElements>"#;
    let inner = compensable_task("A") + &compensable_task("B");
    let mut run = Run::start(model("p", mapping, &inner, ""));
    run.complete("A");
    activate_tool(&mut run, "host", "B");
    run.apply(Command::SetVariables {
        scope_key: run.inst,
        variables: vars(&[("ok", Value::Int(1))]),
        local: false,
    });
    let incident_key = *run
        .engine
        .instance(run.inst)
        .unwrap()
        .incidents
        .first()
        .unwrap();
    run.apply(Command::ResolveIncident { incident_key });
    finish_late_b(run, "parked output mapping");
}

/// The agent ended its loop, but its container's completion is parked on an
/// incident that is resolved while a late tool runs (#4785). The completion
/// stays due, also across a replay or restart: the late tool's end completes
/// the container, and the agent gets no further turn.
#[test]
fn a_late_tool_does_not_restart_an_agent_whose_parked_completion_was_retried() {
    let agent = |extra: &str| {
        format!(
            r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" />{extra}</bpmn:extensionElements>"#
        )
    };
    let collecting = |name: &str| {
        agent(&format!(
            r#"<zeebe:adHoc outputCollection="{name}" outputElement="=1" />"#
        ))
    };
    let failing_output = agent(
        r#"<zeebe:ioMapping><zeebe:output source="=assert(ok, ok != null)" target="x" /></zeebe:ioMapping>"#,
    );
    let inner = compensable_task("A") + &compensable_task("B");
    for missing_collection in [false, true] {
        // As in a local journal, or in a replicated partition after activation.
        for replicated in [false, true] {
            let case = format!("missing_collection={missing_collection}, replicated={replicated}");
            let host = if missing_collection {
                collecting("results")
            } else {
                failing_output.clone()
            };
            let mut run = Run::start(model("p", &host, &inner, ""));
            if replicated {
                run.engine.set_adhoc_completion_waits(false);
                run.engine.set_capability_activation_envelope(vec![
                    crate::ADHOC_COMPLETION_WAIT_CAPABILITY.into(),
                ]);
            }
            let key = adhoc_key(&run, "host");
            activate_tool(&mut run, "host", "A");
            run.complete("A");
            if missing_collection {
                // The collected list stays under its old name.
                migrate_host(&mut run, &collecting("renamed"), &inner, &["A-comp"]);
            }
            run.complete("agent");
            let incidents = run.engine.instance(run.inst).unwrap().incidents.clone();
            assert_eq!(incidents.len(), 1, "{case}: the completion is parked");
            activate_tool(&mut run, "host", "B");
            let (scope_key, name, value) = if missing_collection {
                (key, "renamed", Value::List(Vec::new()))
            } else {
                (run.inst, "ok", Value::Int(1))
            };
            run.apply(Command::SetVariables {
                scope_key,
                variables: vars(&[(name, value)]),
                local: true,
            });
            run.apply(Command::ResolveIncident {
                incident_key: incidents[0],
            });
            assert!(run.open("next").is_empty(), "{case}: B still runs");
            run.complete("B");
            assert!(container_jobs(&run, key).is_empty(), "{case}: no agent job");
            run.complete("next");
            run.complete("undo-B");
            run.complete("undo-A");
            assert!(run.done(), "{case}");
        }
    }
}

#[test]
fn a_container_waits_for_a_tool_running_when_its_end_listeners_finish() {
    let host = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' /><zeebe:executionListeners><zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    let inner = compensable_task("A") + &compensable_task("B");
    let mut run = Run::start(model("p", host, &inner, ""));
    run.complete("A");
    activate_tool(&mut run, "host", "B");
    run.complete("audit");
    assert!(run.open("next").is_empty(), "B still runs");
    run.complete("B");
    run.complete("audit");
    run.complete("next");
    run.complete("undo-B");
    run.complete("undo-A");
    assert!(run.done());
}

fn finish_late_b(mut run: Run, case: &str) {
    assert!(run.open("next").is_empty(), "{case}: B still runs");
    run.complete("B");
    run.complete("next");
    run.complete("undo-B");
    run.complete("undo-A");
    assert!(run.done(), "{case}");
}

/// A pass-through tool draining in the same command as another path's hand-off.
#[test]
fn a_handoff_queued_behind_a_draining_tool_keeps_the_container_running() {
    let inner = compensable_task("A").replace(&task("A", ""), r#"<bpmn:task id="A" />"#)
        + &task("C", "")
        + r#"<bpmn:task id="P" /><bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />"#;
    let mut run = Run::start(model("p", &activating(r#"["A","P"]"#), &inner, ""));
    assert!(run.open("next").is_empty(), "C still runs");
    run.complete("C");
    run.complete("next");
    run.complete("undo-A");
    assert!(run.done());
}

/// Tools running when a migration adds compensation to their container.
#[test]
fn a_tool_running_across_a_migration_that_adds_compensation_is_compensated() {
    let plain = task("A", "")
        + &task("C", "")
        + r#"<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />"#;
    let comp = compensable_task("A")
        + &task("C", "")
        + r#"<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="C" />"#;
    let mut run = Run::start(model("p", &activating(r#"["A"]"#), &plain, ""));
    let target = run
        .apply(Command::DeployProcess(model(
            "p2",
            &activating(r#"["A"]"#),
            &comp,
            "",
        )))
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
        vec![("host".into(), "host".into()), ("A".into(), "A".into())],
    ));
    run.complete("A");
    run.complete("C");
    run.complete("next");
    run.complete("undo-A");
    assert!(run.done());
}

/// The late tool can also be parked on its own failed activation, with only an
/// incident on the container to show for it.
#[test]
fn a_container_waits_for_a_failed_activation_when_its_end_listeners_finish() {
    let host = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' /><zeebe:executionListeners><zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners></bpmn:extensionElements>"#;
    let inner = compensable_task("A")
        + &compensable_task("B").replace(r#"Definition type="B""#, r#"Definition type="=bType""#);
    let mut run = Run::start(model("p", host, &inner, ""));
    run.complete("A");
    activate_tool(&mut run, "host", "B");
    let incident_key = *run
        .engine
        .instance(run.inst)
        .unwrap()
        .incidents
        .first()
        .unwrap();
    run.complete("audit");
    assert!(run.open("next").is_empty(), "B is still outstanding");
    run.apply(Command::SetVariables {
        scope_key: run.inst,
        variables: vars(&[("bType", Value::Str("B".into()))]),
        local: false,
    });
    run.apply(Command::ResolveIncident { incident_key });
    run.complete("B");
    run.complete("audit");
    run.complete("next");
    run.complete("undo-B");
    run.complete("undo-A");
    assert!(run.done());
}

/// The `ProcessDeployed` record of a container with a compensable tool and no
/// compensation throw, or of the same container without compensation.
#[cfg(feature = "serde")]
fn deployed_record(compensating: bool) -> serde_json::Value {
    let inner = if compensating {
        compensable_task("a")
    } else {
        task("a", "")
    };
    let def = model("p", &activating(r#"["a"]"#), &inner, "");
    assert_eq!(def.adhoc[0].compensation, compensating);
    record_of(def)
}

/// The `ProcessDeployed` record of `def`.
#[cfg(feature = "serde")]
pub(super) fn record_of(def: ProcessDefinition) -> serde_json::Value {
    let events = Engine::new()
        .apply_command(Command::DeployProcess(def))
        .unwrap();
    let record = events
        .iter()
        .find(|e| matches!(e, Event::ProcessDeployed { .. }))
        .unwrap();
    serde_json::to_value(record).unwrap()
}

#[cfg(feature = "serde")]
fn adhoc_of(record: &mut serde_json::Value) -> &mut serde_json::Value {
    &mut record["ProcessDeployed"]["process"]["adhoc"][0]
}

/// #4730: a release before #633 ignores unknown fields, so a definition with
/// ad-hoc compensation is persisted with an `impl_type` variant it does not
/// know and refuses. Without compensation, the form is unchanged.
#[cfg(feature = "serde")]
#[test]
fn a_previous_release_cannot_decode_a_compensating_container() {
    /// `AdHocImplementationType` as every release up to v0.30.1 decodes it.
    #[derive(Debug, serde::Deserialize)]
    enum ReleasedImplType {
        JobWorker,
        BpmnTask,
    }
    let decode = |mut record: serde_json::Value| {
        serde_json::from_value::<ReleasedImplType>(adhoc_of(&mut record)["impl_type"].take())
    };
    let err = decode(deployed_record(true)).unwrap_err().to_string();
    assert!(err.contains("unknown variant `Compensating`"), "{err}");
    let mut plain = deployed_record(false);
    assert!(adhoc_of(&mut plain).get("compensation").is_none());
    assert!(matches!(
        decode(plain),
        Ok(ReleasedImplType::BpmnTask | ReleasedImplType::JobWorker)
    ));
}

/// #4730: the fenced form round-trips through the journal decoder, and the
/// plain flag `main` builds wrote before it is still read.
#[cfg(feature = "serde")]
#[test]
fn the_compensation_fence_round_trips_and_reads_the_unreleased_form() {
    for compensating in [true, false] {
        let record = deployed_record(compensating);
        let event = crate::decode_event_json(&record.to_string()).unwrap();
        let Event::ProcessDeployed { process, .. } = &event else {
            panic!("{event:?}");
        };
        assert_eq!(process.adhoc[0].compensation, compensating);
        assert_eq!(serde_json::to_value(&event).unwrap(), record);
    }
    let mut unreleased = deployed_record(true);
    let adhoc = adhoc_of(&mut unreleased);
    adhoc["impl_type"] = adhoc["impl_type"]["Compensating"].take();
    adhoc["compensation"] = true.into();
    assert_eq!(
        crate::decode_event_json(&unreleased.to_string()).unwrap(),
        crate::decode_event_json(&deployed_record(true).to_string()).unwrap()
    );
}

/// #4730: engine state (the snapshot payload) carries the fence too, and
/// restores with compensation still on.
#[cfg(feature = "serde")]
#[test]
fn a_snapshot_of_a_compensating_container_carries_the_fence() {
    for compensating in [true, false] {
        let event = crate::decode_event_json(&deployed_record(compensating).to_string()).unwrap();
        let mut state = crate::state::State::default();
        crate::state::apply(&mut state, &event);
        let json = serde_json::to_string(&state).unwrap();
        assert_eq!(json.contains(r#"{"Compensating":"#), compensating);
        let restored: crate::state::State = serde_json::from_str(&json).unwrap();
        assert_eq!(serde_json::to_string(&restored).unwrap(), json);
    }
}
