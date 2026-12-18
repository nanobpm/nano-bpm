//! #2992: many concurrent seeded ad-hoc tool completions. One AI-agent turn
//! activates `N` tools at once, each with a per-call path seed (`toolCall`,
//! `toolCallResult`); the bench then completes every tool job and times the
//! drain. Path-seed cleanup is keyed by the tool's `#innerInstance` (#3082), so
//! the drain must grow ~linearly (O(n log n)); a regression to scanning every
//! seed per completion shows up as the `seeded` rows growing super-linearly.
//!
//! The `legacy` rows run the legacy (pre-#2906) ad-hoc semantics, which
//! differ in more than seed bookkeeping: they record no path seed, collect the
//! activation-time `toolCallResult` instead of the completed one, and skip the
//! seed-capture scan. The gap between the rows is therefore legacy-versus-current
//! semantics, not the cost of path seeds alone; read the `seeded` rows' growth
//! curve, not the row difference.
//!
//! The legacy rows themselves still grow super-linearly from per-completion scans
//! outside path-seed handling (tracked in #3562).
//!
//! `cargo run --release --example adhoc_path_seed_bench -- [N...]`
//! (default sizes: 250 500 1000).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_methods,
    reason = "non-production target: a wall-clock benchmark, off the apply path"
)]

use std::collections::BTreeMap;
use std::time::Instant;

use nanobpmn_engine_core::{
    bpmn::parse_bpmn, AdHocActivateElement, AdHocJobResult, Command, Engine, Value,
};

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

fn run(n: usize, seeded: bool) {
    let mut engine = Engine::new();
    // `seeded == false` selects the legacy (pre-#2906) semantics: a reference
    // curve, not a seed-only control (see the module docs).
    engine.set_adhoc_script_tools(seeded);
    let def = parse_bpmn(XML).unwrap().remove(0);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine.apply_command(Command::create_instance("p")).unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 1, 1_000, 0)
        .pop()
        .expect("agent job");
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
    let t = Instant::now();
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
    let activate = t.elapsed();
    let jobs = engine.activate_jobs("tool", "W", n, 1_000, 0);
    assert_eq!(jobs.len(), n, "every tool is a live job");
    let t = Instant::now();
    for (i, job) in jobs.iter().enumerate() {
        engine
            .apply_command(Command::complete_job_with(
                job.key,
                BTreeMap::from([("toolCallResult".to_string(), Value::Int(i as i64))]),
            ))
            .unwrap();
    }
    let drain = t.elapsed();
    let leftover: usize = engine
        .state()
        .instances
        .values()
        .flat_map(|i| i.adhoc_instances.values())
        .map(|a| a.path_seeds.len())
        .sum();
    assert_eq!(leftover, 0, "every completed tool dropped its path seed");
    let mode = if seeded { "seeded" } else { "legacy" };
    println!(
        "{mode:>8} n={n:>6}  activate {activate:>10.2?}  complete-all {drain:>10.2?}  per-completion {:>8.2?}",
        drain / n.max(1) as u32
    );
}

fn main() {
    let sizes: Vec<usize> = std::env::args()
        .skip(1)
        .map(|a| a.parse().unwrap())
        .collect();
    let sizes = if sizes.is_empty() {
        vec![250, 500, 1_000]
    } else {
        sizes
    };
    for n in sizes {
        run(n, false);
        run(n, true);
    }
}
