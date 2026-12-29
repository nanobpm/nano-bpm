//! #3562: draining `n` concurrent ad-hoc tool completions in one AI-agent
//! turn must cost `O(n)` overall, not `O(n²)`. Each completion used to
//! (a) sweep every active element of the instance for drained sub-processes,
//! (b) deep-copy the container's growing `outputCollection` into full
//! variable views, and (c) walk every job of the instance for secret
//! provenance. The probes below count the work each defect class scales with,
//! so a regression fails here deterministically rather than as a slow bench.
#![cfg(feature = "serde")]

use super::*;
use crate::bpmn::parse_bpmn;
use crate::engine::drain_watch::{drain_sweep_visits, reset_drain_sweep_visits};
use crate::engine::resolve::{reset_view_list_clones, view_list_clones};
use crate::{AdHocActivateElement, AdHocJobResult};

const XML: &str = r#"
  <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                    xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
    <bpmn:process id="p">
      <bpmn:startEvent id="s" />
      <bpmn:adHocSubProcess id="AI_Agent">
        <bpmn:extensionElements>
          <zeebe:taskDefinition type="agent" />
          <zeebe:adHoc outputCollection="toolCallResults"
                       outputElement="={id: toolCall.id, content: toolCallResult}" />
        </bpmn:extensionElements>
        <bpmn:serviceTask id="Tool">
          <bpmn:extensionElements>
            <zeebe:taskDefinition type="tool" />
          </bpmn:extensionElements>
        </bpmn:serviceTask>
      </bpmn:adHocSubProcess>
      <bpmn:endEvent id="e" />
      <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
      <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
    </bpmn:process>
  </bpmn:definitions>"#;

/// Activates `n` tools in one agent turn and returns the engine with every
/// tool job activated, plus the jobs.
fn turn_with_tools(n: usize) -> (Engine, Vec<crate::ActivatedJob>) {
    turn_with_tools_of(XML, n)
}

fn turn_with_tools_of(xml: &str, n: usize) -> (Engine, Vec<crate::ActivatedJob>) {
    let mut engine = Engine::new();
    engine.set_adhoc_script_tools(true);
    let def = parse_bpmn(xml).unwrap().remove(0);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine.apply_command(Command::create_instance("p")).unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 1, 1_000, 0)
        .pop()
        .unwrap();
    let activate_elements = (0..n)
        .map(|i| AdHocActivateElement {
            element_id: "Tool".to_string(),
            variables: BTreeMap::from([
                (
                    "toolCall".to_string(),
                    Value::Map(BTreeMap::from([(
                        "id".to_string(),
                        Value::Str(format!("call-{i}")),
                    )])),
                ),
                ("toolCallResult".to_string(), Value::Str(String::new())),
            ]),
        })
        .collect();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            AdHocJobResult {
                activate_elements,
                ..Default::default()
            },
        ))
        .unwrap();
    let jobs = engine.activate_jobs("tool", "W", n, 1_000, 0);
    assert_eq!(jobs.len(), n, "every tool is a live job");
    (engine, jobs)
}

/// Completes every tool job, returning the `(drain-sweep visits,
/// view list clones)` the drain cost.
fn drain(engine: &mut Engine, jobs: &[crate::ActivatedJob]) -> (u64, u64) {
    reset_drain_sweep_visits();
    reset_view_list_clones();
    for (i, job) in jobs.iter().enumerate() {
        engine
            .apply_command(Command::complete_job_with(
                job.key,
                BTreeMap::from([("toolCallResult".to_string(), Value::Int(i as i64))]),
            ))
            .unwrap();
    }
    (drain_sweep_visits(), view_list_clones())
}

#[test]
fn draining_concurrent_adhoc_tools_is_linear() {
    const N: usize = 200;
    let (mut engine, jobs) = turn_with_tools(N);
    let (visits, list_clones) = drain(&mut engine, &jobs);
    // The container's output collection holds every tool's result.
    let collected = engine.state().instances.values().find_map(|i| {
        i.scope_variables
            .values()
            .find_map(|scope| scope.get("toolCallResults").cloned())
    });
    let Some(Value::List(results)) = collected else {
        panic!("the container published its output collection: {collected:?}");
    };
    assert_eq!(results.len(), N, "every tool's output is collected");
    assert!(
        visits <= 16 * N as u64,
        "drain sweep visits must be linear in the tools drained: {visits}"
    );
    assert!(
        list_clones <= 16 * N as u64,
        "the output collection must not be copied per completion: {list_clones}"
    );
}

/// An idle event sub-process trigger on the container (#4717) keeps it linear:
/// no completion scans the container's remaining children.
#[test]
fn an_idle_event_sub_process_keeps_the_drain_linear() {
    let xml = XML
        .replace(
            r#"<bpmn:process id="p">"#,
            r#"<bpmn:signal id="Sig" name="sig" /><bpmn:process id="p">"#,
        )
        .replace(
            "</bpmn:adHocSubProcess>",
            r#"<bpmn:subProcess id="esp" triggeredByEvent="true">
                 <bpmn:startEvent id="es" isInterrupting="false"><bpmn:signalEventDefinition signalRef="Sig" /></bpmn:startEvent>
                 <bpmn:endEvent id="ee" />
                 <bpmn:sequenceFlow id="ef" sourceRef="es" targetRef="ee" />
               </bpmn:subProcess></bpmn:adHocSubProcess>"#,
        );
    let mut per_completion = Vec::new();
    for n in [50, 400] {
        let (mut engine, jobs) = turn_with_tools_of(&xml, n);
        engine.entries_examined.set(0);
        let (visits, _) = drain(&mut engine, &jobs[..1]);
        per_completion.push((visits, engine.entries_examined.get()));
    }
    assert_eq!(
        per_completion[0], per_completion[1],
        "one completion's work must not grow with the active sibling count"
    );
    const N: usize = 200;
    let (mut engine, jobs) = turn_with_tools_of(&xml, N);
    let (visits, _) = drain(&mut engine, &jobs);
    assert!(visits <= 16 * N as u64, "{visits}");
}

/// Containers hosting an event sub-process complete one at a time, so that the
/// triggers are evaluated in between (#4717). Completing many of them in one
/// command stays linear: no pass revisits the waiting ones or rereads the log.
#[test]
fn completing_many_containers_with_an_idle_event_sub_process_is_linear() {
    let xml = |tools: &str| {
        XML.replace(
            r#"<bpmn:process id="p">"#,
            r#"<bpmn:signal id="Sig" name="sig" /><bpmn:process id="p">"#,
        )
        .replace(r#"<zeebe:taskDefinition type="agent" />"#, "")
        .replace(
            r#"<zeebe:adHoc "#,
            &format!(r#"<zeebe:adHoc activeElementsCollection='={tools}' "#),
        )
        .replace(
            "</bpmn:adHocSubProcess>",
            r#"<bpmn:subProcess id="esp" triggeredByEvent="true">
                 <bpmn:startEvent id="es" isInterrupting="false"><bpmn:signalEventDefinition signalRef="Sig" /></bpmn:startEvent>
                 <bpmn:endEvent id="ee" />
                 <bpmn:sequenceFlow id="ef" sourceRef="es" targetRef="ee" />
               </bpmn:subProcess>
               <bpmn:multiInstanceLoopCharacteristics><bpmn:extensionElements><zeebe:loopCharacteristics inputCollection="=items" inputElement="i" /></bpmn:extensionElements></bpmn:multiInstanceLoopCharacteristics></bpmn:adHocSubProcess>"#,
        )
    };
    let cost = |n: i64| {
        let mut engine = Engine::new();
        let def = parse_bpmn(&xml("[]")).unwrap().remove(0);
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        engine.entries_examined.set(0);
        reset_drain_sweep_visits();
        let items = Value::List((0..n).map(Value::Int).collect());
        let events = engine
            .apply_command(Command::create_instance_with(
                "p",
                BTreeMap::from([("items".to_string(), items)]),
            ))
            .unwrap();
        let completed = events
            .iter()
            .filter(|e| matches!(e, Event::AdHocCompleted { .. }))
            .count();
        assert_eq!(completed as i64, n, "every container completes");
        drain_sweep_visits() + engine.entries_examined.get() as u64
    };
    let (small, large) = (cost(50), cost(400));
    assert!(
        large <= 10 * small,
        "8 times the containers must cost about 8 times the work: {small} -> {large}"
    );
}

/// A tool completion's sweep visits a bounded number of candidates however
/// many sibling tools are still active (the per-command cost stays flat).
#[test]
fn one_tool_completion_sweep_is_independent_of_active_siblings() {
    let mut per_completion = Vec::new();
    for n in [50, 400] {
        let (mut engine, jobs) = turn_with_tools(n);
        let (visits, list_clones) = drain(&mut engine, &jobs[..1]);
        per_completion.push((visits, list_clones));
    }
    assert_eq!(
        per_completion[0], per_completion[1],
        "one completion's work must not grow with the active sibling count"
    );
}

/// The named view is exactly the full view restricted to the names asked for
/// — scope shadowing, root fallback, cluster variables beneath and absent
/// names included — so an expression reads the same values either way.
#[test]
fn named_view_is_the_full_view_restricted() {
    let (mut engine, jobs) = turn_with_tools(3);
    for name in ["clusterOnly", "toolCall"] {
        engine
            .apply_command(Command::CreateClusterVariable {
                tenant_id: None,
                name: name.to_string(),
                value: Value::Str("cluster".to_string()),
                kind: crate::cluster_vars::ClusterVariableKind::Json,
                metadata: Default::default(),
                distributed: false,
                revision: 0,
            })
            .unwrap();
    }
    drain(&mut engine, &jobs[..1]);
    let instance_key = jobs[1].instance_key;
    let instance = engine.state().instances.get(&instance_key).unwrap().clone();
    let probes: Vec<Key> = std::iter::once(0)
        .chain(std::iter::once(instance_key))
        .chain(instance.active.keys().copied())
        .collect();
    for eik in probes {
        let full = engine.variables_for_element(instance_key, eik);
        let mut names: std::collections::BTreeSet<String> = full.keys().cloned().collect();
        names.insert("absent".to_string());
        let named = engine.variables_for_element_named(instance_key, eik, &names);
        assert_eq!(named, *full, "element instance {eik}");
        let one = std::collections::BTreeSet::from(["toolCall".to_string()]);
        let named = engine.variables_for_element_named(instance_key, eik, &one);
        let expected: BTreeMap<String, Value> = full
            .iter()
            .filter(|(k, _)| one.contains(*k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(named, expected, "element instance {eik}");
    }
}

/// A sub-process drained while its instance was suspended (the sweep skips
/// suspended instances) must complete once the instance resumes: resume makes
/// every active element of the instance a drain candidate again.
#[test]
fn a_subprocess_drained_while_suspended_completes_on_resume() {
    const SUB: &str = r#"
  <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                    xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
    <bpmn:process id="sp">
      <bpmn:startEvent id="s" />
      <bpmn:subProcess id="Sub">
        <bpmn:startEvent id="ss" />
        <bpmn:serviceTask id="T">
          <bpmn:extensionElements><zeebe:taskDefinition type="t" /></bpmn:extensionElements>
        </bpmn:serviceTask>
        <bpmn:sequenceFlow id="sf1" sourceRef="ss" targetRef="T" />
      </bpmn:subProcess>
      <bpmn:endEvent id="e" />
      <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="Sub" />
      <bpmn:sequenceFlow id="f2" sourceRef="Sub" targetRef="e" />
    </bpmn:process>
  </bpmn:definitions>"#;
    let mut engine = Engine::new();
    let def = parse_bpmn(SUB).unwrap().remove(0);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance("sp"))
        .unwrap();
    let job = engine.activate_jobs("t", "W", 1, 1_000, 0).pop().unwrap();
    let instance_key = job.instance_key;
    engine
        .apply_command(Command::SuspendInstance { instance_key })
        .unwrap();
    // Completing the job while suspended is either accepted or rejected; in
    // both cases resuming (and completing if it was rejected) must finish.
    let completed_while_suspended = engine
        .apply_command(Command::complete_job_with(job.key, BTreeMap::new()))
        .is_ok();
    engine
        .apply_command(Command::ResumeInstance { instance_key })
        .unwrap();
    if !completed_while_suspended {
        engine
            .apply_command(Command::complete_job_with(job.key, BTreeMap::new()))
            .unwrap();
    }
    let state = engine.state().instances.get(&instance_key).map(|i| i.state);
    assert!(
        matches!(
            state,
            None | Some(crate::state::ProcessInstanceState::Completed)
        ),
        "the drained sub-process completes after resume: {state:?}"
    );
}
