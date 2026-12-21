//! #3611: a signal recipient whose output-mapping writes ALONE exceed the
//! per-command byte budget stages them across commands
//! (`SignalOutputStaged`, each within the budget), halts its instance
//! meanwhile, and applies them atomically with one small
//! `SignalOutputCommitted`, after which the recipient is delivered normally.
#![cfg(feature = "serde")]

use super::*;
use crate::engine::install_stage::STAGED_INSTALL_RECORD_OVERHEAD_BYTES;

const MAPPINGS: usize = 12;
const BUDGET: u64 = 100_000;

fn measured_bytes(events: &[Event]) -> u64 {
    events
        .iter()
        .filter(|e| !matches!(e, Event::FanoutContinuationRecorded { .. }))
        .map(|e| serde_json::to_vec(e).unwrap().len() as u64 + STAGED_INSTALL_RECORD_OVERHEAD_BYTES)
        .sum()
}

fn blob() -> BTreeMap<String, Value> {
    vars(&[("blob", Value::Str("\u{1}".repeat(8 * 1024)))])
}

/// A signal catch copying `blob` into `MAPPINGS` targets, in parallel with
/// a timer catch; each branch ends in a user task, so the instance (and its
/// variables) stays active.
fn staged_catch() -> ProcessDefinition {
    let outputs = (0..MAPPINGS)
        .map(|i| crate::model::Mapping {
            source: "=blob".into(),
            target: format!("copy{i}"),
        })
        .collect();
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .signal_intermediate_catch_event("await", "all-clear")
        .timer_intermediate_catch_event("tc", 1_000)
        .user_task("after_signal")
        .user_task("after_timer")
        .connect("start", "fork")
        .connect("fork", "await")
        .connect("fork", "tc")
        .connect("await", "after_signal")
        .connect("tc", "after_timer")
        .with_io(
            "await",
            crate::model::IoMapping {
                inputs: Vec::new(),
                outputs,
            },
        )
        .build()
        .unwrap()
}

fn engine_with(budget: u64) -> (Engine, Key) {
    let (engine, ik, _) = engine_with_log(budget);
    (engine, ik)
}

/// [`engine_with`], plus the journal written so far.
fn engine_with_log(budget: u64) -> (Engine, Key, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_fanout_byte_budget(budget);
    let mut log = engine
        .apply_command(Command::DeployProcess(staged_catch()))
        .unwrap();
    let out = engine
        .apply_command(Command::create_instance_with("await-signal", blob()))
        .unwrap();
    let instance_key = out
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    log.extend(out);
    (engine, instance_key, log)
}

fn broadcast() -> Command {
    Command::BroadcastSignal {
        signal_name: "all-clear".into(),
        variables: vars(&[("k", Value::Int(1))]),
        signal_key: None,
    }
}

/// Continues every pending fan-out until none is left.
fn continue_all(engine: &mut Engine, commands: &mut Vec<Vec<Event>>) {
    let start = commands.len();
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        commands.push(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
        assert!(commands.len() - start < 100, "the chain terminates");
    }
}

fn count(commands: &[Vec<Event>], pred: fn(&Event) -> bool) -> usize {
    commands.iter().flatten().filter(|e| pred(e)).count()
}

/// The variables the instance ends with when the broadcast is unbounded.
fn unbounded_variables() -> BTreeMap<String, Value> {
    let (mut engine, ik) = engine_with(u64::MAX);
    let out = engine.apply_command(broadcast()).unwrap();
    assert!(engine.pending_fanout_keys().is_empty());
    assert_eq!(
        count(&[out], |e| matches!(e, Event::SignalOutputStaged { .. })),
        0
    );
    (*engine.state().instances.get(&ik).unwrap().variables).clone()
}

/// Red/green for #3611: one recipient's mapping output alone exceeds the
/// budget; it is split into staged chunks, each command within the budget,
/// committed once, and the recipient ends exactly as without a budget.
#[test]
fn an_oversized_recipient_output_is_staged_within_the_budget() {
    let (mut engine, ik) = engine_with(BUDGET);
    let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
    continue_all(&mut engine, &mut commands);
    let staged = count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. }));
    assert!(staged > 1, "the output is split into {staged} chunks");
    assert_eq!(
        count(&commands, |e| matches!(
            e,
            Event::SignalOutputCommitted { .. }
        )),
        1
    );
    assert_eq!(
        count(&commands, |e| matches!(e, Event::SignalCorrelated { .. })),
        1
    );
    for out in &commands {
        let bytes = measured_bytes(out);
        assert!(
            bytes <= BUDGET,
            "a command emitted {bytes} > budget {BUDGET}"
        );
    }
    let instance = engine.state().instances.get(&ik).unwrap();
    assert_eq!(*instance.variables, unbounded_variables());
    assert!(instance.variables.contains_key("copy11"));
    assert!(engine.state().staged_signal_outputs.is_empty());
    assert!(
        instance
            .active
            .values()
            .any(|id| id.as_str() == "after_signal"),
        "the recipient was delivered after the commit"
    );
}

/// Replaying the journal of a staged delivery rebuilds the same state.
#[test]
fn a_staged_delivery_replays_to_the_same_state() {
    let (mut engine, _, mut log) = engine_with_log(BUDGET);
    let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
    continue_all(&mut engine, &mut commands);
    log.extend(commands.into_iter().flatten());
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state(), engine.state());
}

/// While staged, the instance is halted: commands against it are rejected
/// and its due timer is held, until the commit lifts the halt.
#[test]
fn a_staged_instance_is_halted_until_the_commit() {
    let (mut engine, ik) = engine_with(BUDGET);
    let first = engine.apply_command(broadcast()).unwrap();
    assert_eq!(
        count(&[first], |e| matches!(e, Event::SignalOutputStaged { .. })),
        1
    );
    assert!(!engine.state().staged_signal_outputs.is_empty());
    // Staged writes are invisible until the commit.
    assert!(!engine
        .state()
        .instances
        .get(&ik)
        .unwrap()
        .variables
        .contains_key("copy0"));
    let rejected = engine.apply_command(Command::SetVariables {
        scope_key: ik,
        variables: vars(&[("blob", Value::Int(0))]),
        local: false,
    });
    assert!(
        rejected.is_err(),
        "a command against the halted instance is rejected"
    );
    let now = engine.now + 60_000;
    let held = engine
        .apply_command(Command::TriggerTimers { now })
        .unwrap();
    assert!(
        !held
            .iter()
            .any(|e| matches!(e, Event::TimerTriggered { .. })),
        "the halted instance's due timer is held"
    );
    let mut commands = Vec::new();
    continue_all(&mut engine, &mut commands);
    assert!(engine.state().staged_signal_outputs.is_empty());
    let fired = engine
        .apply_command(Command::TriggerTimers { now })
        .unwrap();
    assert!(
        fired
            .iter()
            .any(|e| matches!(e, Event::TimerTriggered { .. })),
        "the timer fires once the halt is lifted"
    );
    engine
        .apply_command(Command::SetVariables {
            scope_key: ik,
            variables: vars(&[("other", Value::Int(0))]),
            local: false,
        })
        .unwrap();
}

/// A crash between stage and commit: a fresh engine replayed from the
/// journal written so far resumes the staging and ends as the engine that
/// never stopped.
#[test]
fn a_crash_between_stage_and_commit_resumes_from_the_journal() {
    let (mut engine, _, mut log) = engine_with_log(BUDGET);
    let (mut reference, _) = engine_with(BUDGET);
    let mut all = vec![reference.apply_command(broadcast()).unwrap()];
    continue_all(&mut reference, &mut all);
    let staged_total = count(&all, |e| matches!(e, Event::SignalOutputStaged { .. }));
    // Crash after two staged chunks, before the rest and the commit.
    log.extend(engine.apply_command(broadcast()).unwrap());
    let key = engine.pending_fanout_keys()[0];
    log.extend(
        engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap(),
    );
    assert!(staged_total > 2);
    assert_eq!(
        engine
            .state()
            .staged_signal_outputs
            .values()
            .next()
            .unwrap()
            .chunks,
        2
    );
    let mut recovered = Engine::replay(log.iter().cloned());
    recovered.set_fanout_byte_budget(BUDGET);
    assert_eq!(recovered.state(), engine.state());
    let mut rest = Vec::new();
    continue_all(&mut recovered, &mut rest);
    assert_eq!(
        count(&rest, |e| matches!(e, Event::SignalOutputStaged { .. })),
        staged_total - 2
    );
    assert_eq!(recovered.state(), reference.state());
}

/// Cancelling the halted instance discards its staged output and lifts
/// the halt; the broadcast finishes.
#[test]
fn cancelling_a_staged_instance_discards_its_output() {
    let (mut engine, ik) = engine_with(BUDGET);
    engine.apply_command(broadcast()).unwrap();
    engine
        .apply_command(Command::CancelInstance {
            instance_key: ik,
            terminate_suspended: false,
        })
        .unwrap();
    let mut commands = Vec::new();
    continue_all(&mut engine, &mut commands);
    assert_eq!(
        count(&commands, |e| matches!(
            e,
            Event::SignalOutputStagingCleared { .. }
        )),
        1
    );
    assert!(engine.state().staged_signal_outputs.is_empty());
}

fn copy_outputs() -> crate::model::IoMapping {
    crate::model::IoMapping {
        inputs: Vec::new(),
        outputs: (0..MAPPINGS)
            .map(|i| crate::model::Mapping {
                source: "=blob".into(),
                target: format!("copy{i}"),
            })
            .collect(),
    }
}

fn boundary_shape(interrupting: bool) -> ProcessDefinition {
    let b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .user_task("work")
        .end_event("end")
        .user_task("after")
        .connect("start", "work")
        .connect("work", "end")
        .connect("sig", "after");
    let b = if interrupting {
        b.signal_boundary_event("sig", "work", "all-clear")
    } else {
        b.non_interrupting_signal_boundary_event("sig", "work", "all-clear")
    };
    b.with_io("sig", copy_outputs()).build().unwrap()
}

fn esp_shape(interrupting: bool) -> ProcessDefinition {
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
            interrupting,
        )
        .start_event("esp_start")
        .user_task("esp_work")
        .connect("esp_start", "esp_work")
        .contained_in("esp_start", "esp")
        .contained_in("esp_work", "esp")
        .with_io("esp_start", copy_outputs())
        .build()
        .unwrap()
}

/// Runs `def` with one instance holding `blob` under `budget`; returns the
/// commands and the instance's final variables.
fn run_shape(
    def: &ProcessDefinition,
    budget: u64,
) -> (Vec<Vec<Event>>, BTreeMap<String, Value>, Engine, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_fanout_byte_budget(budget);
    let mut log = engine
        .apply_command(Command::DeployProcess(def.clone()))
        .unwrap();
    let out = engine
        .apply_command(Command::create_instance_with("await-signal", blob()))
        .unwrap();
    let ik = out
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    log.extend(out);
    let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
    continue_all(&mut engine, &mut commands);
    log.extend(commands.iter().flatten().cloned());
    let vars = (*engine.state().instances.get(&ik).unwrap().variables).clone();
    (commands, vars, engine, log)
}

/// Every recipient shape with output mappings (boundary, event
/// sub-process, interrupting or not) stages within the budget and ends as
/// the unbounded run, and its journal replays to the same state.
#[test]
fn every_mapped_recipient_shape_stages_like_the_unbounded_run() {
    for (shape, def) in [
        ("interrupting boundary", boundary_shape(true)),
        ("non-interrupting boundary", boundary_shape(false)),
        ("interrupting event sub-process", esp_shape(true)),
        ("non-interrupting event sub-process", esp_shape(false)),
    ] {
        let (_, expected, _, _) = run_shape(&def, u64::MAX);
        let (commands, actual, engine, log) = run_shape(&def, BUDGET);
        let staged = count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. }));
        assert!(staged > 1, "{shape}: staged in {staged} chunks");
        for out in &commands {
            assert!(measured_bytes(out) <= BUDGET, "{shape}: within the budget");
        }
        assert_eq!(actual, expected, "{shape}: the same variables");
        assert!(actual.contains_key("copy0"), "{shape}");
        let replayed = Engine::replay(log.iter().cloned());
        assert_eq!(replayed.state(), engine.state(), "{shape}: replay parity");
    }
}
