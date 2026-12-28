//! #4663: Camunda job priority — `zeebe:jobPriorityDefinition` on a job task
//! and on the process, the default of 0 behind the activation latch, and
//! priority updates of existing jobs.
use super::*;
use crate::bpmn::{parse_bpmn, parse_bpmn_with_warnings, ParseError};
use crate::model_capability::JOB_PRIORITY_CAPABILITY;

/// Every element Camunda gives a job of its own through a `zeebe:taskDefinition`
/// and lets declare that job's priority.
const JOB_ELEMENTS: [&str; 6] = [
    "serviceTask",
    "sendTask",
    "scriptTask",
    "businessRuleTask",
    "intermediateThrowEvent",
    "endEvent",
];

fn definition(priority: &str) -> String {
    format!(r#"<zeebe:jobPriorityDefinition priority="{priority}" />"#)
}

/// `start -> <tag id="t"> -> end`, with extension elements on both the process
/// and the element. An event is a message event, and an end event ends the
/// process itself.
fn model(tag: &str, process_ext: &str, task_ext: &str) -> String {
    let event_definition = match tag {
        "intermediateThrowEvent" | "endEvent" => "<bpmn:messageEventDefinition />",
        _ => "",
    };
    let rest = match tag {
        "endEvent" => "",
        _ => {
            r#"<bpmn:sequenceFlow id="f1" sourceRef="t" targetRef="e" />
               <bpmn:endEvent id="e" />"#
        }
    };
    format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
              xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
             <bpmn:process id="p" isExecutable="true">
               <bpmn:extensionElements>{process_ext}</bpmn:extensionElements>
               <bpmn:startEvent id="s" />
               <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="t" />
               <bpmn:{tag} id="t"><bpmn:extensionElements>
                 <zeebe:taskDefinition type="work" />{task_ext}
               </bpmn:extensionElements>{event_definition}</bpmn:{tag}>
               {rest}
             </bpmn:process>
           </bpmn:definitions>"#
    )
}

fn engine_with(xml: &str) -> Engine {
    let mut engine = Engine::new();
    for def in parse_bpmn(xml).unwrap() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    engine
}

fn start(engine: &mut Engine, vars: &[(&str, Value)]) -> Vec<Event> {
    let vars = vars
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    engine
        .apply_command(Command::create_instance_with("p", vars))
        .unwrap()
}

fn job_priority(events: &[Event]) -> i32 {
    events
        .iter()
        .find_map(|e| match e {
            Event::JobCreated { priority, .. } => Some(*priority),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no job in {events:?}"))
}

fn incident(events: &[Event]) -> String {
    events
        .iter()
        .find_map(|e| match e {
            Event::IncidentRaised { reason, .. } => Some(format!("{reason:?}")),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no incident in {events:?}"))
}

#[test]
fn own_priority_beats_the_process_default_which_beats_zero() {
    for tag in JOB_ELEMENTS {
        for (process, own, expected) in [
            ("", "", 0),
            ("", "70", 70),
            ("40", "", 40),
            ("40", "70", 70),
            ("40", "0", 0),
            ("40", "=base + 1", 8),
            ("=base", "", 7),
            ("-2147483648", "", i32::MIN),
            ("", "2147483647", i32::MAX),
        ] {
            let ext = |p: &str| match p {
                "" => String::new(),
                p => definition(p),
            };
            let mut engine = engine_with(&model(tag, &ext(process), &ext(own)));
            let events = start(&mut engine, &[("base", Value::Int(7))]);
            assert_eq!(
                job_priority(&events),
                expected,
                "{tag} process={process:?} own={own:?}"
            );
        }
    }
}

#[test]
fn an_empty_or_absent_value_is_an_own_zero() {
    for own in [
        definition(""),
        "<zeebe:jobPriorityDefinition />".to_string(),
    ] {
        let mut engine = engine_with(&model("serviceTask", &definition("40"), &own));
        assert_eq!(job_priority(&start(&mut engine, &[])), 0);
    }
}

#[test]
fn an_invalid_priority_is_rejected_at_deployment() {
    let rejected = |tag: &str, process: &str, own: &str| {
        assert!(
            matches!(
                parse_bpmn(&model(tag, process, own)),
                Err(ParseError::InvalidJobPriorityDefinition { .. })
            ),
            "{tag} process={process:?} own={own:?}"
        );
    };
    let twice = definition("1") + &definition("2");
    for tag in JOB_ELEMENTS {
        for bad in ["high", "1.5", "2147483648", "-2147483649", " 5"] {
            rejected(tag, &definition(bad), "");
            rejected(tag, "", &definition(bad));
        }
        rejected(tag, &twice, "");
        rejected(tag, "", &twice);
    }
}

/// Only a message event with a task definition has a job. Any other throw or
/// end event ignores the tag, wherever in the event it is declared.
#[test]
fn a_priority_on_an_event_without_a_job_is_ignored() {
    let own = definition("70");
    let on_plain_end = model("serviceTask", "", "").replace(
        r#"<bpmn:endEvent id="e" />"#,
        &format!(
            r#"<bpmn:endEvent id="e"><bpmn:extensionElements>{own}{own}
               </bpmn:extensionElements></bpmn:endEvent>"#
        ),
    );
    let on_event_definition = model("endEvent", &definition("40"), "").replace(
        "<bpmn:messageEventDefinition />",
        &format!(
            "<bpmn:messageEventDefinition><bpmn:extensionElements>{own}\
             </bpmn:extensionElements></bpmn:messageEventDefinition>"
        ),
    );
    for (xml, expected) in [(on_plain_end, 0), (on_event_definition, 40)] {
        assert_eq!(
            job_priority(&start(&mut engine_with(&xml), &[])),
            expected,
            "{xml}"
        );
    }
}

#[test]
fn the_legacy_tag_still_applies_with_a_warning_but_the_camunda_tag_wins() {
    let legacy = r#"<zeebe:priorityDefinition priority="60" />"#;
    for (own, expected) in [
        (legacy.to_string(), 60),
        (definition("5") + legacy, 5),
        (legacy.to_string() + &definition("5"), 5),
    ] {
        let xml = model("serviceTask", &definition("40"), &own);
        let mut warnings = Vec::new();
        parse_bpmn_with_warnings(&xml, &mut warnings).unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("zeebe:jobPriorityDefinition"));
        assert_eq!(job_priority(&start(&mut engine_with(&xml), &[])), expected);
    }
    // On a user task the tag is Camunda's own: no warning.
    let mut warnings = Vec::new();
    parse_bpmn_with_warnings(
        &model(
            "userTask",
            "",
            r#"<zeebe:priorityDefinition priority="60" />"#,
        ),
        &mut warnings,
    )
    .unwrap();
    assert!(warnings.is_empty(), "{warnings:?}");
}

#[test]
fn a_priority_that_is_no_32_bit_integer_raises_an_incident() {
    for value in [
        Value::Str("x".into()),
        Value::Null,
        Value::Double(1.5),
        Value::Int(2_147_483_648),
        Value::Int(-2_147_483_649),
    ] {
        let mut engine = engine_with(&model("serviceTask", "", &definition("=p")));
        let events = start(&mut engine, &[("p", value.clone())]);
        assert!(
            incident(&events).contains("priority"),
            "{value:?}: {events:?}"
        );
        assert!(engine.pending_jobs().is_empty());
    }
}

/// Camunda gives listener jobs priority 0, whatever the process default.
#[test]
fn listener_jobs_take_no_declared_priority() {
    let listeners = r#"<zeebe:executionListeners>
        <zeebe:executionListener eventType="start" type="audit" /></zeebe:executionListeners>"#;
    let mut engine = engine_with(&model("serviceTask", &definition("40"), listeners));
    start(&mut engine, &[]);
    let job = &engine.activate_jobs("audit", "w", 1, 60_000, 0)[0];
    assert_eq!(engine.job(job.key).unwrap().priority, 0);
    engine
        .apply_command(Command::complete_job(job.key))
        .unwrap();
    assert_eq!(engine.pending_jobs()[0].priority, 40);
}

#[test]
fn ad_hoc_tools_take_a_priority_but_the_container_does_not() {
    let xml = format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
              xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
             <bpmn:process id="p" isExecutable="true">
               <bpmn:extensionElements>{}</bpmn:extensionElements>
               <bpmn:startEvent id="s" />
               <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="a" />
               <bpmn:adHocSubProcess id="a">
                 <bpmn:extensionElements><zeebe:taskDefinition type="agent" />
                 </bpmn:extensionElements>
                 <bpmn:serviceTask id="own"><bpmn:extensionElements>
                   <zeebe:taskDefinition type="work" />{}</bpmn:extensionElements></bpmn:serviceTask>
                 <bpmn:serviceTask id="plain"><bpmn:extensionElements>
                   <zeebe:taskDefinition type="work" /></bpmn:extensionElements></bpmn:serviceTask>
               </bpmn:adHocSubProcess>
               <bpmn:sequenceFlow id="f1" sourceRef="a" targetRef="e" />
               <bpmn:endEvent id="e" />
             </bpmn:process>
           </bpmn:definitions>"#,
        definition("40"),
        definition("70"),
    );
    let defs = parse_bpmn(&xml).unwrap();
    assert!(defs[0]
        .required_model_capabilities()
        .contains(&JOB_PRIORITY_CAPABILITY));
    let mut engine = engine_with(&xml);
    start(&mut engine, &[]);
    let agent = &engine.activate_jobs("agent", "w", 1, 60_000, 0)[0];
    assert_eq!(agent.priority, 0, "the agent job");
    let result = crate::model::AdHocJobResult {
        activate_elements: vec![activate_element("plain"), activate_element("own")],
        ..Default::default()
    };
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            result,
        ))
        .unwrap();
    let mut priorities = Vec::new();
    for job in engine.activate_jobs("work", "w", 5, 60_000, 0) {
        priorities.push(job.priority);
    }
    assert_eq!(priorities, [70, 40], "own first, then the process default");
}

/// Before every member supports it, a replica must mint what the previous
/// release mints: 50 undeclared, an out-of-range value clamped. The latch then
/// switches this partition for good.
#[test]
fn the_activation_latch_switches_the_default() {
    let mut engine = engine_with(&model("serviceTask", "", ""));
    engine.set_camunda_job_priority(false);
    assert_eq!(job_priority(&start(&mut engine, &[])), 50);
    let mut clamped = engine_with(&model("serviceTask", "", &definition("=p")));
    clamped.set_camunda_job_priority(false);
    let events = start(&mut clamped, &[("p", Value::Int(1 << 40))]);
    assert_eq!(job_priority(&events), i32::MAX);

    engine.set_capability_activation_envelope(vec![JOB_PRIORITY_CAPABILITY.to_string()]);
    start(&mut engine, &[]);
    engine.set_capability_activation_envelope(Vec::new());
    assert_eq!(job_priority(&start(&mut engine, &[])), 0);
    // The waiting legacy job (50) drains before the new ones (0).
    let order: Vec<i32> = engine
        .activate_jobs("work", "w", 3, 60_000, 0)
        .iter()
        .map(|j| engine.job(j.key).unwrap().priority)
        .collect();
    assert_eq!(order[0], 50);
    assert_eq!(order[2], 0);
}

fn update(job_key: Key, priority: i32) -> Command {
    Command::UpdateJob {
        job_key,
        retries: None,
        timeout: None,
        priority: Some(priority),
        lease_token: None,
    }
}

#[test]
fn updating_a_waiting_job_reorders_it() {
    let mut engine = engine_with(&model("serviceTask", "", ""));
    for _ in 0..3 {
        start(&mut engine, &[]);
    }
    let keys: Vec<Key> = engine.pending_jobs().iter().map(|j| j.key).collect();
    for (key, priority) in [(keys[2], i32::MAX), (keys[0], i32::MIN), (keys[2], 7)] {
        let events = engine.apply_command(update(key, priority)).unwrap();
        assert!(
            matches!(events[..], [Event::JobPriorityUpdated { job_key, priority: p, .. }]
                if job_key == key && p == priority),
            "{events:?}"
        );
    }
    let restored = Engine::from_snapshot(engine.snapshot());
    for mut e in [engine, restored] {
        let order: Vec<Key> = e
            .activate_jobs("work", "w", 5, 60_000, 0)
            .iter()
            .map(|j| j.key)
            .collect();
        assert_eq!(order, [keys[2], keys[1], keys[0]], "each once, by priority");
    }
}

#[test]
fn an_active_job_keeps_its_updated_priority_and_a_settled_one_is_not_found() {
    let mut engine = engine_with(&model("serviceTask", "", ""));
    start(&mut engine, &[]);
    let key = engine.activate_jobs("work", "w", 1, 1_000, 0)[0].key;
    engine.apply_command(update(key, 9)).unwrap();
    assert_eq!(engine.job(key).unwrap().priority, 9);
    assert!(engine.activate_jobs("work", "w", 1, 1_000, 0).is_empty());
    engine.apply_command(Command::complete_job(key)).unwrap();
    assert!(matches!(
        engine.apply_command(update(key, 1)),
        Err(EngineError::JobNotFound { .. })
    ));
}

/// A definition whose ad-hoc tool declares a job priority.
#[cfg(feature = "serde")]
pub(super) fn prioritized_tool() -> crate::model::ProcessDefinition {
    let xml = model("adHocSubProcess", "", "").replace(
        "</bpmn:adHocSubProcess>",
        &format!(
            r#"<bpmn:serviceTask id="tool"><bpmn:extensionElements>
               <zeebe:taskDefinition type="w" />{}
               </bpmn:extensionElements></bpmn:serviceTask></bpmn:adHocSubProcess>"#,
            definition("70")
        ),
    );
    parse_bpmn(&xml).unwrap().remove(0)
}

/// The fence on a prioritized tool round-trips, and the form this branch wrote
/// without it is still read as the same definition.
#[cfg(feature = "serde")]
#[test]
fn the_prioritized_tool_fence_round_trips() {
    let def = prioritized_tool();
    let stored = serde_json::to_string(&def).unwrap();
    let unfenced = stored.replace(r#"{"PrioritizedTool":"JobWorker"}"#, r#""JobWorker""#);
    assert_ne!(unfenced, stored);
    for form in [stored, unfenced] {
        assert_eq!(
            serde_json::from_str::<crate::model::ProcessDefinition>(&form).unwrap(),
            def
        );
    }
}
