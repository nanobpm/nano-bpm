//! #2608 rolling-upgrade boundary of the shared DMN evaluation budget.
//!
//! Release v0.18.0 already applies entries marked [`InputBounds::Bounded`]
//! (`stored-value-bounds-v1`). The #2608 limits change the outcome of a
//! decision evaluation (a FAILED evaluation and an incident instead of a
//! result), so they must not apply to a `Bounded` entry, which an old
//! replica applies too: they apply only under the new
//! [`InputBounds::SharedEvalBudget`] mark, which the Raft leader stamps once
//! every member advertises `stored-value-bounds-v2`.
//!
//! The "old replica" is an engine pinned to `Bounded` for every command
//! (v0.18.0's semantics: the pre-#2608 code paths are kept verbatim under
//! that mark). The "new replica" applies each entry under its own mark.
#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;

use nanobpmn_engine_core::{
    Command, DecisionReference, Engine, EngineError, Event, InputBounds, ProcessBuilder, Value,
};

const WORKER_STACK: usize = 8 * 1024 * 1024;

fn on_worker_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

/// A COLLECT table of 20 rules, each well inside the per-expression step
/// budget alone but together past the shared one (#2608).
fn costly_drg() -> String {
    let rules: String = (0..20)
        .map(|i| {
            format!(
                "<rule id=\"r{i}\"><inputEntry id=\"ie{i}\"><text>&gt; 1</text></inputEntry>\
                 <outputEntry id=\"oe{i}\"><text>count(for i in 1..300000 return i)</text>\
                 </outputEntry></rule>"
            )
        })
        .collect();
    format!(
        r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="d" name="d">
  <decision id="dec" name="dec">
    <decisionTable hitPolicy="COLLECT">
      <input id="i1"><inputExpression id="e1" typeRef="number"><text>score</text></inputExpression></input>
      <output id="o1" name="n" typeRef="number"/>
      {rules}
    </decisionTable>
  </decision>
</definitions>"#
    )
}

fn deploys() -> Vec<Command> {
    let drg = nanobpmn_engine_core::dmn::parse_dmn(&costly_drg()).unwrap();
    let decide = ProcessBuilder::new("decide")
        .start_event("s")
        .business_rule_task("brt", "dec", Some("out".to_string()))
        .end_event("e")
        .connect("s", "brt")
        .connect("brt", "e")
        .build()
        .unwrap();
    vec![
        Command::DeployDecisionRequirements(vec![drg]),
        Command::DeployProcess(decide),
    ]
}

fn evaluations() -> Vec<Command> {
    let vars = BTreeMap::from([("score".to_string(), Value::Int(10))]);
    vec![
        Command::EvaluateDecision {
            decision: DecisionReference::Id("dec".to_string()),
            variables: vars.clone(),
        },
        Command::create_instance_with("decide", vars),
    ]
}

type Outcomes = Vec<Result<Vec<Event>, EngineError>>;

fn replay(log: &[(Command, InputBounds)], pin: Option<InputBounds>) -> Outcomes {
    let mut engine = Engine::new();
    log.iter()
        .map(|(command, mark)| {
            engine.set_input_bounds(pin.unwrap_or(*mark));
            engine.apply_command(command.clone())
        })
        .collect()
}

fn failed(events: &[Event]) -> bool {
    events.iter().any(|e| {
        matches!(
            e,
            Event::DecisionEvaluated {
                failure: Some(_),
                ..
            } | Event::IncidentRaised { .. }
        )
    })
}

/// Before the switch every entry is `Bounded`: an old replica and a new one
/// apply the same marked decision evaluations identically, and neither
/// applies the #2608 limits.
#[test]
fn bounded_entries_evaluate_identically_on_old_and_new_replicas() {
    let (old, new) = on_worker_stack(|| {
        let log: Vec<_> = deploys()
            .into_iter()
            .chain(evaluations())
            .map(|c| (c, InputBounds::Bounded))
            .collect();
        (replay(&log, Some(InputBounds::Bounded)), replay(&log, None))
    });
    assert_eq!(old, new, "old and new replicas diverged on a Bounded entry");
    for outcome in &new[2..] {
        let events = outcome.as_ref().expect("evaluation applies");
        assert!(
            !failed(events),
            "a Bounded entry applied #2608 limits: {events:?}"
        );
    }
}

/// Across the switch, every replica applies each entry under its own mark:
/// the `Bounded` prefix still evaluates as v0.18.0 did (and as the old
/// replica did before it left the cluster), and only the
/// `SharedEvalBudget` entries apply the #2608 limits — identically on a
/// replica that applied the log live and one that replays it.
#[test]
fn the_switch_applies_the_new_limits_only_to_v2_entries() {
    let (old_prefix, live, replayed) = on_worker_stack(|| {
        let prefix: Vec<_> = deploys()
            .into_iter()
            .chain(evaluations())
            .map(|c| (c, InputBounds::Bounded))
            .collect();
        let mut log = prefix.clone();
        log.extend(
            evaluations()
                .into_iter()
                .map(|c| (c, InputBounds::SharedEvalBudget)),
        );
        (
            replay(&prefix, Some(InputBounds::Bounded)),
            replay(&log, None),
            replay(&log, None),
        )
    });
    assert_eq!(live, replayed, "replicas diverged across the switch");
    assert_eq!(
        old_prefix[..],
        live[..old_prefix.len()],
        "the Bounded prefix diverged from the old replica"
    );
    for outcome in &live[2..4] {
        assert!(!failed(outcome.as_ref().unwrap()));
    }
    for outcome in &live[4..] {
        let events = outcome.as_ref().expect("evaluation applies");
        assert!(failed(events), "a v2 entry must apply the #2608 limits");
    }
}
