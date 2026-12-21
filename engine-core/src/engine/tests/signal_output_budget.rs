//! #3611: one signal recipient's completion (payload merge plus output
//! mappings) is atomic, so a byte-bounded broadcast cannot split it. A
//! broadcast whose single recipient could exceed the per-command byte budget
//! is refused at the proposer by `Engine::check_signal_broadcast_output`
//! with the typed `EngineError::SignalOutputTooLarge`.
#![cfg(feature = "serde")]

use super::*;
use crate::model::Mapping;

const MAPPINGS: usize = 3;

fn with_outputs(mut def: ProcessDefinition, element: &str) -> ProcessDefinition {
    let el = def.elements.get_mut(element).unwrap();
    el.io.outputs = (0..MAPPINGS)
        .map(|i| Mapping {
            source: "=v".into(),
            target: format!("copy{i}"),
        })
        .collect();
    def
}

fn catchers() -> Vec<ProcessDefinition> {
    let catch = with_outputs(process_with_signal_catch(), "await");
    let boundary = with_outputs(
        ProcessBuilder::new("await-signal")
            .start_event("start")
            .user_task("work")
            .end_event("end")
            .end_event("after")
            .connect("start", "work")
            .connect("work", "end")
            .connect("sig", "after")
            .signal_boundary_event("sig", "work", "all-clear")
            .build()
            .unwrap(),
        "sig",
    );
    let esp = with_outputs(
        ProcessBuilder::new("await-signal")
            .start_event("s")
            .user_task("work")
            .end_event("e")
            .connect("s", "work")
            .connect("work", "e")
            .event_sub_process(
                "esp",
                "esp_start",
                crate::model::EventSubProcessTrigger::Signal {
                    signal_name: "all-clear".into(),
                },
                true,
            )
            .start_event("esp_start")
            .end_event("esp_end")
            .connect("esp_start", "esp_end")
            .contained_in("esp_start", "esp")
            .contained_in("esp_end", "esp")
            .build()
            .unwrap(),
        "esp_start",
    );
    vec![catch, boundary, esp]
}

/// A one-variable payload serializing to `chars` plus a fixed envelope.
fn payload(chars: usize) -> BTreeMap<String, Value> {
    BTreeMap::from([("v".to_string(), Value::Str("x".repeat(chars)))])
}

/// The serialized envelope around the string's characters.
fn envelope() -> usize {
    serde_json::to_vec(&payload(0)).unwrap().len()
}

/// The largest payload length whose bound `(MAPPINGS + 1) * bytes` is within
/// the budget: one more character takes it over.
fn at_budget_chars() -> usize {
    let per = MAX_FANOUT_EMITTED_BYTES_PER_COMMAND / (MAPPINGS as u64 + 1);
    assert!((per + 1) * (MAPPINGS as u64 + 1) > MAX_FANOUT_EMITTED_BYTES_PER_COMMAND);
    usize::try_from(per).unwrap() - envelope()
}

fn deployed(def: &ProcessDefinition) -> Engine {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(def.clone()))
        .unwrap();
    engine
}

#[test]
fn at_budget_payload_passes_for_every_catcher_kind() {
    for def in catchers() {
        let engine = deployed(&def);
        engine
            .check_signal_broadcast_output("all-clear", &payload(at_budget_chars()))
            .unwrap();
    }
}

#[test]
fn over_budget_payload_is_rejected_for_every_catcher_kind() {
    for def in catchers() {
        let engine = deployed(&def);
        let err = engine
            .check_signal_broadcast_output("all-clear", &payload(at_budget_chars() + 1))
            .unwrap_err();
        match err {
            EngineError::SignalOutputTooLarge {
                signal_name,
                estimated_bytes,
                max_bytes,
            } => {
                assert_eq!(signal_name, "all-clear");
                assert_eq!(max_bytes, MAX_FANOUT_EMITTED_BYTES_PER_COMMAND);
                assert!(estimated_bytes > max_bytes);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    let probe = EngineError::SignalOutputTooLarge {
        signal_name: String::new(),
        estimated_bytes: 1,
        max_bytes: 0,
    };
    assert_eq!(probe.problem_kind().status(), 400);
}

/// The check is keyed by signal name: another signal's payload is bounded
/// by the payload alone, so the same payload passes.
#[test]
fn unrelated_signal_is_bounded_by_the_payload_alone() {
    let engine = deployed(&catchers()[0]);
    engine
        .check_signal_broadcast_output("other", &payload(at_budget_chars() + 1))
        .unwrap();
}
