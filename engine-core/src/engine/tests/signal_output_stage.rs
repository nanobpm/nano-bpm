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
    catch_with(copy_outputs())
}

/// [`staged_catch`] with the catch's mappings `io`.
fn catch_with(io: crate::model::IoMapping) -> ProcessDefinition {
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
        .with_io("await", io)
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

/// #4064: a staging builds the recipient's output once and slices every
/// continuation (and the commit) from it, instead of rebuilding the whole
/// output per chunk (O(K x N)); a cold engine rebuilds it once, identically.
#[test]
fn a_staging_builds_the_output_once() {
    let (mut engine, _, mut log) = engine_with_log(BUDGET);
    let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
    // Stage two chunks, then restart from the journal mid-staging.
    let key = engine.pending_fanout_keys()[0];
    commands.push(
        engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap(),
    );
    assert_eq!(engine.signal_output_plan_builds.get(), 1, "one build");
    log.extend(commands.iter().flatten().cloned());
    let mut cold = Engine::replay(log.iter().cloned());
    cold.set_fanout_byte_budget(BUDGET);
    let mut cold_commands = Vec::new();
    continue_all(&mut cold, &mut cold_commands);
    continue_all(&mut engine, &mut commands);
    let staged = count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. }));
    assert!(staged > 2, "the output is split into {staged} chunks");
    assert_eq!(engine.signal_output_plan_builds.get(), 1, "built once");
    assert_eq!(cold.signal_output_plan_builds.get(), 1, "rebuilt once");
    assert_eq!(commands[2..], cold_commands[..], "identical chunks");
    assert_eq!(cold.state(), engine.state());
}

/// #4064: a retained plan is keyed by the input bounds it was evaluated
/// under; a bounds change between chunks rebuilds it, as a cold engine would.
#[test]
fn a_bounds_change_rebuilds_the_retained_plan() {
    let (mut engine, _) = engine_with(BUDGET);
    engine.apply_command(broadcast()).unwrap();
    let key = engine.pending_fanout_keys()[0];
    engine
        .apply_command(Command::ContinueFanout { key })
        .unwrap();
    assert_eq!(engine.signal_output_plan_builds.get(), 1);
    engine.set_input_bounds(crate::model::InputBounds::Bounded);
    engine
        .apply_command(Command::ContinueFanout { key })
        .unwrap();
    assert_eq!(engine.signal_output_plan_builds.get(), 2, "rebuilt");
}

/// #4064: output mappings can read cluster variables, which staging does not
/// halt, so any cluster-variable write drops every retained plan.
#[test]
fn a_cluster_variable_write_drops_retained_plans() {
    let (mut engine, _) = engine_with(BUDGET);
    engine.apply_command(broadcast()).unwrap();
    assert!(!engine.signal_output_plan_cache.is_empty(), "plan retained");
    engine
        .apply_command(Command::CreateClusterVariable {
            tenant_id: None,
            name: "cv".into(),
            value: Value::Null,
            kind: crate::cluster_vars::ClusterVariableKind::Json,
            metadata: BTreeMap::new(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    assert!(engine.signal_output_plan_cache.is_empty(), "plan dropped");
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
    boundary_shape_io(interrupting, copy_outputs())
}

fn boundary_shape_io(interrupting: bool, io: crate::model::IoMapping) -> ProcessDefinition {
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
    b.with_io("sig", io).build().unwrap()
}

fn esp_shape(interrupting: bool) -> ProcessDefinition {
    esp_shape_io(interrupting, copy_outputs())
}

fn esp_shape_io(interrupting: bool, io: crate::model::IoMapping) -> ProcessDefinition {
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
        .with_io("esp_start", io)
        .build()
        .unwrap()
}

/// Runs `def` with one instance holding `blob` under `budget`; returns the
/// commands and the instance's final variables.
fn run_shape(
    def: &ProcessDefinition,
    budget: u64,
) -> (Vec<Vec<Event>>, BTreeMap<String, Value>, Engine, Vec<Event>) {
    run_shape_with(def, budget, blob(), |_| {})
}

/// [`run_shape`] with the instance's initial `variables`; `tick` runs
/// before every continuation command (e.g. to advance the clock).
fn run_shape_with(
    def: &ProcessDefinition,
    budget: u64,
    variables: BTreeMap<String, Value>,
    tick: impl Fn(&mut Engine),
) -> (Vec<Vec<Event>>, BTreeMap<String, Value>, Engine, Vec<Event>) {
    run_shape_full(def, budget, variables, broadcast(), tick)
}

/// [`run_shape_with`] delivering `signal` instead of the default broadcast.
fn run_shape_full(
    def: &ProcessDefinition,
    budget: u64,
    variables: BTreeMap<String, Value>,
    signal: Command,
    tick: impl Fn(&mut Engine),
) -> (Vec<Vec<Event>>, BTreeMap<String, Value>, Engine, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_fanout_byte_budget(budget);
    engine.now = 1_000_000;
    let mut log = engine
        .apply_command(Command::DeployProcess(def.clone()))
        .unwrap();
    let out = engine
        .apply_command(Command::create_instance_with("await-signal", variables))
        .unwrap();
    let ik = out
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    log.extend(out);
    let mut commands = vec![engine.apply_command(signal).unwrap()];
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        tick(&mut engine);
        commands.push(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
        assert!(commands.len() < 200, "the chain terminates");
    }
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

fn mapping(target: &str, source: &str) -> crate::model::Mapping {
    crate::model::Mapping {
        source: source.into(),
        target: target.into(),
    }
}

fn outputs(outputs: Vec<crate::model::Mapping>) -> crate::model::IoMapping {
    crate::model::IoMapping {
        inputs: Vec::new(),
        outputs,
    }
}

/// Asserts the staged run of `def` (with `variables`) stays within the
/// budget, ends as the unbounded run and replays to the same state.
fn assert_staged_like_unbounded(
    name: &str,
    def: &ProcessDefinition,
    variables: BTreeMap<String, Value>,
) {
    let (_, expected, _, _) = run_shape_with(def, u64::MAX, variables.clone(), |_| {});
    let (commands, actual, engine, log) = run_shape_with(def, BUDGET, variables, |_| {});
    let staged = count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. }));
    assert!(staged > 1, "{name}: staged in {staged} chunks");
    for out in &commands {
        let bytes = measured_bytes(out);
        assert!(
            bytes <= BUDGET,
            "{name}: a command emitted {bytes} > {BUDGET}"
        );
    }
    assert_eq!(actual, expected, "{name}: the same variables");
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state(), engine.state(), "{name}: replay parity");
}

/// Review finding (fragmented records): ONE variable record larger than
/// the budget — a context built by dotted targets, or a single huge string —
/// is fragmented across chunks and rebuilt at the commit.
#[test]
fn a_single_oversized_variable_is_fragmented_within_the_budget() {
    let dotted = (0..16)
        .map(|i| mapping(&format!("result.copy{i}"), "=blob"))
        .collect();
    assert_staged_like_unbounded("dotted context", &catch_with(outputs(dotted)), blob());
    let mut huge = blob();
    huge.insert("huge".into(), Value::Str("x".repeat(150_000)));
    assert_staged_like_unbounded(
        "single string",
        &catch_with(outputs(vec![mapping("result", "=huge")])),
        huge,
    );
}

/// Review finding (evaluation context): `now()`, `uuid()` and `random
/// number()` evaluate under the environment pinned by the first chunk, so a
/// clock that advances between continuations neither restarts the staging
/// nor changes the committed result.
#[test]
fn a_staged_output_evaluates_under_the_pinned_environment() {
    let mut mappings = copy_outputs().outputs;
    mappings.push(mapping("stamp", "=string(now())"));
    mappings.push(mapping("id", "=uuid()"));
    mappings.push(mapping("roll", "=random number()"));
    let def = catch_with(outputs(mappings));
    let (_, expected, _, _) = run_shape_with(&def, u64::MAX, blob(), |_| {});
    let (commands, actual, engine, log) = run_shape_with(&def, BUDGET, blob(), |e| {
        e.now = e.now.saturating_add(1_000)
    });
    assert!(count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })) > 1);
    assert_eq!(
        count(&commands, |e| matches!(
            e,
            Event::SignalOutputStagingCleared { .. }
        )),
        0,
        "the staging never restarts"
    );
    assert_eq!(
        count(&commands, |e| matches!(
            e,
            Event::SignalOutputCommitted { .. }
        )),
        1
    );
    for key in ["stamp", "id", "roll"] {
        assert_eq!(actual.get(key), expected.get(key), "{key}");
    }
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state(), engine.state());
}

/// Review finding (evaluation context): sizing a recipient that turns out
/// to fit does not consume the command's random stream, so it ends exactly
/// as in an unbounded run.
#[test]
fn sizing_a_recipient_consumes_no_random_draw() {
    let def = catch_with(outputs(vec![
        mapping("id", "=uuid()"),
        mapping("roll", "=random number()"),
    ]));
    let (_, expected, _, _) = run_shape_with(&def, u64::MAX, blob(), |_| {});
    let (commands, actual, _, _) = run_shape_with(&def, BUDGET, blob(), |_| {});
    assert_eq!(
        count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })),
        0
    );
    assert_eq!(actual.get("id"), expected.get("id"));
    assert_eq!(actual.get("roll"), expected.get("roll"));
}

/// Review finding (generation-keyed staging): a commit or clear of another
/// broadcast never touches a staging, and a chunk of a new broadcast
/// replaces a stale buffer instead of mixing into it.
#[test]
fn a_staging_is_keyed_by_its_broadcast() {
    let (mut engine, ik) = engine_with(BUDGET);
    engine.apply_command(broadcast()).unwrap();
    let mut state = engine.state().clone();
    let (&sub, staged) = state.staged_signal_outputs.iter().next().unwrap();
    let own = staged.signal_key;
    let other = own + 1_000;
    let x = |state: &State| {
        state
            .instances
            .get(&ik)
            .and_then(|i| i.variables.get("x").cloned())
    };
    for foreign in [
        Event::SignalOutputStagingCleared {
            instance_key: ik,
            subscription_key: sub,
            signal_key: other,
        },
        Event::SignalOutputCommitted {
            instance_key: ik,
            subscription_key: sub,
            signal_key: other,
        },
    ] {
        state::apply(&mut state, &foreign);
        assert_eq!(
            state.staged_signal_outputs.get(&sub).map(|s| s.signal_key),
            Some(own),
            "{foreign:?} leaves another broadcast's staging alone"
        );
    }
    assert!(!state
        .instances
        .get(&ik)
        .unwrap()
        .variables
        .contains_key("copy0"));
    // A new generation replaces the stale buffer: the old one never commits.
    let tokens = crate::state::staged_output::encode(
        &[Event::VariablesUpdated {
            instance_key: ik,
            variables: vars(&[("x", Value::Int(3))]),
        }],
        64,
    )
    .unwrap();
    state::apply(
        &mut state,
        &Event::SignalOutputStaged {
            instance_key: ik,
            subscription_key: sub,
            signal_key: other,
            seq: 0,
            now_ms: 0,
            rng_state: 0,
            tokens,
        },
    );
    state::apply(
        &mut state,
        &Event::SignalOutputCommitted {
            instance_key: ik,
            subscription_key: sub,
            signal_key: own,
        },
    );
    assert_eq!(x(&state), None, "the replaced generation never commits");
    state::apply(
        &mut state,
        &Event::SignalOutputCommitted {
            instance_key: ik,
            subscription_key: sub,
            signal_key: other,
        },
    );
    assert_eq!(x(&state), Some(Value::Int(3)));
    assert!(!state
        .instances
        .get(&ik)
        .unwrap()
        .variables
        .contains_key("copy0"));
    assert!(state.staged_signal_outputs.is_empty());
}

const WIDE: usize = 200;

/// A staged catch beside `WIDE` user tasks: under a record cap, cancelling
/// the instance is itself chunked.
fn wide_shape() -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .signal_intermediate_catch_event("await", "all-clear")
        .user_task("after")
        .connect("start", "fork")
        .connect("fork", "await")
        .connect("await", "after");
    for i in 0..WIDE {
        b = b
            .user_task(format!("t{i}"))
            .connect("fork", format!("t{i}"));
    }
    b.with_io("await", copy_outputs()).build().unwrap()
}

/// Continues every pending fan-out, round robin, until none is left.
fn continue_round_robin(engine: &mut Engine, commands: &mut Vec<Vec<Event>>) {
    let start = commands.len();
    loop {
        let keys = engine.pending_fanout_keys();
        if keys.is_empty() {
            return;
        }
        for key in keys {
            if engine.pending_fanout_keys().contains(&key) {
                commands.push(
                    engine
                        .apply_command(Command::ContinueFanout { key })
                        .unwrap(),
                );
            }
        }
        assert!(commands.len() - start < 400, "the chains terminate");
    }
}

/// Review finding (cancel interleaving): a chunked cancel that starts while
/// an output is staged owns the instance: the broadcast discards the
/// staging instead of stranding it, and the instance terminates.
#[test]
fn a_chunked_cancel_discards_a_staged_output() {
    let mut engine = Engine::new();
    engine.set_fanout_byte_budget(BUDGET);
    engine.set_fanout_cap(50);
    let mut log = engine
        .apply_command(Command::DeployProcess(wide_shape()))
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
    assert_eq!(engine.state().staged_signal_outputs.len(), 1);
    commands.push(
        engine
            .apply_command(Command::CancelInstance {
                instance_key: ik,
                terminate_suspended: false,
            })
            .unwrap(),
    );
    assert!(engine.cancel_is_pending(ik), "the cancel is chunked");
    continue_round_robin(&mut engine, &mut commands);
    assert_eq!(
        count(&commands, |e| matches!(
            e,
            Event::SignalOutputStagingCleared { .. }
        )),
        1
    );
    assert_eq!(
        count(&commands, |e| matches!(
            e,
            Event::SignalOutputCommitted { .. }
        )),
        0
    );
    assert!(engine.state().staged_signal_outputs.is_empty());
    assert!(engine
        .state()
        .instances
        .get(&ik)
        .is_none_or(|i| i.state != crate::state::ProcessInstanceState::Active));
    log.extend(commands.into_iter().flatten());
    assert_eq!(Engine::replay(log.iter().cloned()).state(), engine.state());
}

fn signal(name: &str) -> Command {
    Command::BroadcastSignal {
        signal_name: name.into(),
        variables: vars(&[("k", Value::Int(1))]),
        signal_key: None,
    }
}

/// Review finding (ancestor interleaving): a called instance's staging
/// whose caller stages too waits, cursor and buffer kept, until the
/// caller's commits; both end as their unbounded runs.
#[test]
fn a_called_staging_waits_for_its_callers_staging() {
    let parent = ProcessBuilder::new("parent")
        .start_event("start")
        .parallel_gateway("fork")
        .call_activity("call", "child")
        .signal_intermediate_catch_event("await_p", "p-signal")
        .user_task("after_p")
        .user_task("after_call")
        .connect("start", "fork")
        .connect("fork", "call")
        .connect("fork", "await_p")
        .connect("await_p", "after_p")
        .connect("call", "after_call")
        .with_io("await_p", copy_outputs())
        .build()
        .unwrap();
    let child = ProcessBuilder::new("child")
        .start_event("start")
        .signal_intermediate_catch_event("await_c", "c-signal")
        .user_task("after_c")
        .connect("start", "await_c")
        .connect("await_c", "after_c")
        .with_io("await_c", copy_outputs())
        .build()
        .unwrap();
    let run = |budget: u64| {
        let mut engine = Engine::new();
        engine.set_fanout_byte_budget(budget);
        let mut log = engine
            .apply_command(Command::DeployProcess(child.clone()))
            .unwrap();
        log.extend(
            engine
                .apply_command(Command::DeployProcess(parent.clone()))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::create_instance_with("parent", blob()))
                .unwrap(),
        );
        let mut commands = vec![engine.apply_command(signal("c-signal")).unwrap()];
        commands.push(engine.apply_command(signal("p-signal")).unwrap());
        continue_round_robin(&mut engine, &mut commands);
        log.extend(commands.iter().flatten().cloned());
        (commands, engine, log)
    };
    let (_, expected, _) = run(u64::MAX);
    let (commands, engine, log) = run(BUDGET);
    let flat: Vec<&Event> = commands.iter().flatten().collect();
    let commits: Vec<Key> = flat
        .iter()
        .filter_map(|e| match e {
            Event::SignalOutputCommitted { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .collect();
    assert_eq!(commits.len(), 2, "both stagings commit");
    let parent_key = engine
        .state()
        .instances
        .values()
        .find(|i| i.parent_process_instance_key.is_none())
        .unwrap()
        .key;
    assert_eq!(commits[0], parent_key, "the caller commits first");
    for out in &commands {
        assert!(measured_bytes(out) <= BUDGET);
    }
    let vars_of = |e: &Engine| -> Vec<BTreeMap<String, Value>> {
        e.state()
            .instances
            .values()
            .map(|i| (*i.variables).clone())
            .collect()
    };
    assert_eq!(vars_of(&engine), vars_of(&expected));
    assert_eq!(Engine::replay(log.iter().cloned()).state(), engine.state());
}

/// Review finding (requeue interleaving): a message published while the
/// instance is halted is buffered, and lifting the halt re-offers it, so
/// it correlates without waiting for an unrelated trigger.
#[test]
fn a_message_buffered_during_staging_correlates_after_the_commit() {
    let def = ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .signal_intermediate_catch_event("await", "all-clear")
        .message_intermediate_catch_event("msg", "m", "order")
        .user_task("after_signal")
        .user_task("after_msg")
        .connect("start", "fork")
        .connect("fork", "await")
        .connect("fork", "msg")
        .connect("await", "after_signal")
        .connect("msg", "after_msg")
        .with_io("await", copy_outputs())
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_byte_budget(BUDGET);
    let mut log = engine.apply_command(Command::DeployProcess(def)).unwrap();
    let mut variables = blob();
    variables.insert("order".into(), Value::Str("o-1".into()));
    log.extend(
        engine
            .apply_command(Command::create_instance_with("await-signal", variables))
            .unwrap(),
    );
    let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
    assert_eq!(engine.state().staged_signal_outputs.len(), 1);
    let published = engine
        .apply_command(Command::CorrelateMessage {
            synchronous_correlation: false,
            message_name: "m".into(),
            correlation_key: "o-1".into(),
            variables: BTreeMap::new(),
            business_id: None,
            message_key: None,
            time_to_live: Some(3_600_000),
            message_id: None,
            deadline: None,
        })
        .unwrap();
    assert_eq!(
        count(std::slice::from_ref(&published), |e| matches!(
            e,
            Event::MessageCorrelated { .. }
        )),
        0,
        "the halted instance takes no message"
    );
    commands.push(published);
    continue_all(&mut engine, &mut commands);
    assert_eq!(
        count(&commands, |e| matches!(e, Event::MessageCorrelated { .. })),
        1,
        "the buffered message correlates once the halt is lifted"
    );
    log.extend(commands.into_iter().flatten());
    assert_eq!(Engine::replay(log.iter().cloned()).state(), engine.state());
}

/// Review finding (post-input view): a recipient whose activated element
/// has input mappings, or whose catch has a local shadowing the payload, is
/// not staged (fail closed) and ends exactly as the unbounded run.
#[test]
fn a_recipient_with_input_mappings_is_not_staged() {
    let with_inputs = |mut io: crate::model::IoMapping| {
        io.inputs = vec![mapping("k", "=0")];
        io.outputs.push(mapping("seen", "=k"));
        io
    };
    let boundary = boundary_shape_io(true, with_inputs(copy_outputs()));
    let catch = catch_with(with_inputs(copy_outputs()));
    let esp = esp_shape_io(false, with_inputs(copy_outputs()));
    for (name, def) in [("boundary", boundary), ("catch", catch), ("esp", esp)] {
        let (_, expected, _, _) = run_shape(&def, u64::MAX);
        let (_, actual, engine, log) = run_shape(&def, BUDGET);
        assert_eq!(actual, expected, "{name}");
        assert_eq!(
            Engine::replay(log.iter().cloned()).state(),
            engine.state(),
            "{name}"
        );
    }
}

/// Review finding (equal-valued shadowing): a catch-local `k` equal to the
/// outer `k` still shadows the payload's `k`, so the recipient is not
/// staged against a view the completion would never see, and it ends
/// exactly as the unbounded run.
#[test]
fn an_equal_valued_local_still_shadows_the_payload() {
    let mut io = copy_outputs();
    io.inputs = vec![mapping("k", "=k")];
    io.outputs.push(mapping("seen", "=k"));
    let def = catch_with(io);
    let mut variables = blob();
    variables.insert("k".into(), Value::Int(0));
    let (_, expected, _, _) = run_shape_with(&def, u64::MAX, variables.clone(), |_| {});
    let (_, actual, engine, log) = run_shape_with(&def, BUDGET, variables, |_| {});
    assert_eq!(expected.get("seen"), Some(&Value::Int(0)));
    assert_eq!(actual, expected);
    assert_eq!(Engine::replay(log.iter().cloned()).state(), engine.state());
}

/// Review finding (small budgets): with an 8 KiB budget, a string of
/// escape-heavy characters (U+0001, six JSON bytes each) is cut into pieces
/// sized to the budget, so every command stays within it.
#[test]
fn escaped_pieces_fit_a_small_budget() {
    const SMALL: u64 = 8 * 1024;
    let def = catch_with(outputs(vec![mapping("result", "=blob")]));
    let (_, expected, _, _) = run_shape_with(&def, u64::MAX, blob(), |_| {});
    let (commands, actual, engine, log) = run_shape_with(&def, SMALL, blob(), |_| {});
    assert!(count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })) > 1);
    for out in &commands {
        let bytes = measured_bytes(out);
        assert!(bytes <= SMALL, "a command emitted {bytes} > {SMALL}");
    }
    assert_eq!(actual, expected);
    assert_eq!(Engine::replay(log.iter().cloned()).state(), engine.state());
}

/// Asserts `def` (holding `blob`) is NOT staged and ends exactly as the
/// unbounded run, with replay parity.
fn assert_not_staged_like_unbounded(name: &str, def: &ProcessDefinition) {
    let (_, expected, _, _) = run_shape(def, u64::MAX);
    let (commands, actual, engine, log) = run_shape(def, BUDGET);
    assert_eq!(
        count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })),
        0,
        "{name}: not staged"
    );
    assert_eq!(actual, expected, "{name}: the same variables");
    assert_eq!(
        Engine::replay(log.iter().cloned()).state(),
        engine.state(),
        "{name}: replay parity"
    );
}

/// Review finding (canonical target segmentation): `.k` writes `k`, which
/// the payload also carries, so the overlap check must see it and fail
/// closed instead of staging a write the payload then overwrites.
#[test]
fn a_leading_dot_target_overlapping_the_payload_is_not_staged() {
    let mut io = copy_outputs();
    io.outputs.push(mapping(".k", "=blob"));
    assert_not_staged_like_unbounded(".k target", &catch_with(io));
}

/// Review finding (exact target roots): `assign_io_target` keeps whitespace
/// in a segment, so a target ` k ` overlaps a payload key ` k ` and must not
/// be staged; the overlap check compares the exact root, untrimmed.
#[test]
fn a_whitespace_target_overlapping_the_payload_is_not_staged() {
    let mut io = copy_outputs();
    io.outputs.push(mapping(" k ", "=blob"));
    let def = catch_with(io);
    let payload = || Command::BroadcastSignal {
        signal_name: "all-clear".into(),
        variables: vars(&[(" k ", Value::Int(1))]),
        signal_key: None,
    };
    let (_, expected, _, _) = run_shape_full(&def, u64::MAX, blob(), payload(), |_| {});
    let (commands, actual, engine, log) = run_shape_full(&def, BUDGET, blob(), payload(), |_| {});
    assert_eq!(
        count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })),
        0,
        "not staged"
    );
    assert_eq!(actual, expected, "the same variables");
    assert_eq!(Engine::replay(log.iter().cloned()).state(), engine.state());
}

/// An event-based gateway owning the catch, with output mappings of its own.
fn gated_catch(gateway_io: Option<crate::model::IoMapping>) -> ProcessDefinition {
    let b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .event_based_gateway("gw")
        .signal_intermediate_catch_event("await", "all-clear")
        .timer_intermediate_catch_event("tc", 1_000_000_000)
        .user_task("after_signal")
        .user_task("after_timer")
        .connect("start", "gw")
        .connect("gw", "await")
        .connect("gw", "tc")
        .connect("await", "after_signal")
        .connect("tc", "after_timer")
        .with_io("await", copy_outputs());
    match gateway_io {
        Some(io) => b.with_io("gw", io),
        None => b,
    }
    .build()
    .unwrap()
}

/// Review finding (gateway completion between payload and catch): a gateway
/// with output mappings is not staged.
#[test]
fn a_gateway_with_outputs_is_not_staged() {
    let def = gated_catch(Some(outputs(vec![mapping("gwOut", "=1")])));
    assert_not_staged_like_unbounded("gateway outputs", &def);
}

/// Review finding (secret provenance): payload delivery revokes a parallel
/// job's secret provenance before the catch completes, which changes how
/// its outputs propagate; a pre-payload staging plan cannot see that, so an
/// instance holding provenance is never staged.
#[test]
fn an_instance_holding_secret_provenance_is_not_staged() {
    let def = ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .signal_intermediate_catch_event("await", "all-clear")
        .service_task("call", "call-api")
        .user_task("after_signal")
        .connect("start", "fork")
        .connect("fork", "await")
        .connect("fork", "call")
        .connect("await", "after_signal")
        .with_io("await", copy_outputs())
        .with_io(
            "call",
            crate::model::IoMapping {
                inputs: vec![mapping("token", "=apiCfg")],
                outputs: Vec::new(),
            },
        )
        .build()
        .unwrap();
    let run = |budget: u64| {
        let mut engine = Engine::new();
        engine.set_fanout_byte_budget(budget);
        engine
            .apply_command(Command::CreateClusterVariable {
                tenant_id: None,
                name: "apiCfg".into(),
                value: Value::Str("camunda.secrets.TOKEN".into()),
                kind: crate::cluster_vars::ClusterVariableKind::SecretReference,
                metadata: Default::default(),
                distributed: false,
                revision: 0,
            })
            .unwrap();
        engine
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
        assert!(
            engine.state().provenance_jobs_of(ik).next().is_some(),
            "the parallel job holds provenance"
        );
        let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
        continue_all(&mut engine, &mut commands);
        let vars = (*engine.state().instances.get(&ik).unwrap().variables).clone();
        (commands, vars)
    };
    let (_, expected) = run(u64::MAX);
    let (commands, actual) = run(BUDGET);
    assert_eq!(
        count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })),
        0,
        "not staged"
    );
    assert_eq!(actual, expected);
}

/// A child holding a sub-process of `width` parallel user tasks, torn down
/// by an interrupting `c-signal` boundary on the sub-process.
fn wide_child(width: usize) -> ProcessDefinition {
    let mut b = ProcessBuilder::new("child")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("sub_end")
        .end_event("end")
        .user_task("after_c")
        .connect("start", "sub")
        .connect("sub", "end")
        .connect("sub_start", "fork")
        .connect("join", "sub_end")
        .contained_in("sub_start", "sub")
        .contained_in("fork", "sub")
        .contained_in("join", "sub")
        .contained_in("sub_end", "sub");
    for i in 0..width {
        let t = format!("t{i}");
        b = b
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t.clone(), "join")
            .contained_in(t, "sub");
    }
    b.signal_boundary_event("sig", "sub", "c-signal")
        .connect("sig", "after_c")
        .build()
        .unwrap()
}

/// Review finding (teardown interleaving): a child's broadcast whose scope
/// teardown is under way when its caller's broadcast stages an output must
/// keep its recipient and cursor while the staging halts the child, and
/// deliver it after the commit — never drop it and strand the halted scope.
#[test]
fn a_scope_teardown_survives_its_callers_staging() {
    const BUDGET: u64 = 24 * 1024;
    let parent = ProcessBuilder::new("parent")
        .start_event("start")
        .parallel_gateway("fork")
        .call_activity("call", "child")
        .signal_intermediate_catch_event("await_p", "p-signal")
        .user_task("after_p")
        .user_task("after_call")
        .connect("start", "fork")
        .connect("fork", "call")
        .connect("fork", "await_p")
        .connect("await_p", "after_p")
        .connect("call", "after_call")
        .with_io("await_p", copy_outputs())
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(10_000);
    engine.set_fanout_byte_budget(BUDGET);
    engine.set_fanout_teardown_continuations(true);
    let mut log = engine
        .apply_command(Command::DeployProcess(wide_child(200)))
        .unwrap();
    log.extend(
        engine
            .apply_command(Command::DeployProcess(parent))
            .unwrap(),
    );
    log.extend(
        engine
            .apply_command(Command::create_instance_with("parent", blob()))
            .unwrap(),
    );
    let mut commands = vec![engine.apply_command(signal("c-signal")).unwrap()];
    assert!(
        engine
            .state()
            .pending_fanouts
            .values()
            .any(|c| matches!(c, crate::state::FanoutContinuation::ScopeTeardown { .. })),
        "the child's scope teardown is under way"
    );
    commands.push(engine.apply_command(signal("p-signal")).unwrap());
    assert!(
        !engine.state().staged_signal_outputs.is_empty(),
        "the caller's output is staged"
    );
    continue_round_robin(&mut engine, &mut commands);
    log.extend(commands.iter().flatten().cloned());
    let correlated = log
        .iter()
        .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
        .count();
    assert_eq!(correlated, 2, "both recipients are delivered");
    assert!(engine.state().pending_fanouts.is_empty());
    assert!(engine.state().staged_signal_outputs.is_empty());
    let tasks: BTreeSet<String> = engine
        .state()
        .instances
        .values()
        .flat_map(|i| i.active.values().cloned())
        .collect();
    assert!(
        tasks.contains("after_c"),
        "the child left through its boundary: {tasks:?}"
    );
    assert_eq!(Engine::replay(log.iter().cloned()).state(), engine.state());
}

/// Review of #3611: a SuspendInstance accepted between two staged chunks
/// keeps the cursor and buffer pending: nothing more is staged, committed
/// or correlated until the instance resumes, which then ends exactly as the
/// unbounded delivery.
#[test]
fn a_suspension_between_chunks_holds_the_staging_until_resume() {
    let (mut engine, ik) = engine_with(BUDGET);
    let first = engine.apply_command(broadcast()).unwrap();
    assert_eq!(
        count(&[first], |e| matches!(e, Event::SignalOutputStaged { .. })),
        1
    );
    engine
        .apply_command(Command::SuspendInstance { instance_key: ik })
        .unwrap();
    let mut held = Vec::new();
    for _ in 0..5 {
        let Some(key) = engine.pending_fanout_keys().first().copied() else {
            panic!("the staging stays pending while suspended");
        };
        held.push(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
    }
    assert_eq!(
        count(&held, |e| matches!(
            e,
            Event::SignalOutputStaged { .. }
                | Event::SignalOutputCommitted { .. }
                | Event::SignalOutputStagingCleared { .. }
                | Event::VariablesUpdated { .. }
                | Event::ElementCompleted { .. }
        )),
        0,
        "nothing progresses while suspended: {held:?}"
    );
    assert!(!engine.state().staged_signal_outputs.is_empty());
    engine
        .apply_command(Command::ResumeInstance { instance_key: ik })
        .unwrap();
    let mut commands = Vec::new();
    continue_all(&mut engine, &mut commands);
    assert!(engine.state().staged_signal_outputs.is_empty());
    assert_eq!(
        *engine.state().instances.get(&ik).unwrap().variables,
        unbounded_variables()
    );
}

/// An ad-hoc tool with a signal boundary mapping an oversized output.
fn adhoc_tool_signal_boundary_xml(interrupting: bool) -> String {
    let outputs: String = (0..MAPPINGS)
        .map(|i| format!(r#"<zeebe:output source="=blob" target="copy{i}" />"#))
        .collect();
    format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:userTask id="review"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements></bpmn:userTask>
            <bpmn:boundaryEvent id="sig" attachedToRef="review" cancelActivity="{interrupting}">
              <bpmn:extensionElements><zeebe:ioMapping>{outputs}</zeebe:ioMapping></bpmn:extensionElements>
              <bpmn:signalEventDefinition signalRef="S" />
            </bpmn:boundaryEvent>
            <bpmn:userTask id="fallback"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements></bpmn:userTask>
            <bpmn:sequenceFlow id="bf" sourceRef="sig" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="S" name="all-clear" />
      </bpmn:definitions>"#
    )
}

/// Runs the ad-hoc tool boundary shape under `budget`; returns every
/// command's events and the instance's final variables.
fn run_adhoc_tool_signal_boundary(
    interrupting: bool,
    budget: u64,
) -> (Vec<Vec<Event>>, BTreeMap<String, Value>) {
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(true);
    engine.set_fanout_byte_budget(budget);
    for def in crate::bpmn::parse_bpmn(&adhoc_tool_signal_boundary_xml(interrupting)).unwrap() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let ik = engine
        .apply_command(Command::create_instance_with("p", blob()))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
    continue_all(&mut engine, &mut commands);
    let vars = (*engine.state().instances.get(&ik).unwrap().variables).clone();
    (commands, vars)
}

/// Review of #3611: a signal boundary on an ad-hoc tool completes through
/// the ad-hoc tool paths (a non-interrupting one applies no output
/// mappings), so it is never staged and the byte budget changes nothing.
#[test]
fn an_adhoc_tool_boundary_is_not_staged() {
    for interrupting in [true, false] {
        let (_, unbounded) = run_adhoc_tool_signal_boundary(interrupting, u64::MAX);
        let (commands, bounded) = run_adhoc_tool_signal_boundary(interrupting, BUDGET);
        assert_eq!(
            count(&commands, |e| matches!(
                e,
                Event::ElementActivated { element_id, .. } if element_id == "sig"
            )),
            1,
            "interrupting={interrupting}: the boundary fires"
        );
        assert_eq!(
            count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })),
            0,
            "interrupting={interrupting}"
        );
        assert_eq!(bounded, unbounded, "interrupting={interrupting}");
    }
}

/// Review finding (random stream reuse): when the first chunk is deferred
/// to a `ContinueFanout`, staging and commit can share a timestamp and
/// allocator position, so the pinned environment equals the commit
/// command's. The committed output's draws must still be consumed from the
/// commit's stream, so a downstream `uuid()` never repeats the output's.
#[test]
fn a_deferred_staging_does_not_reuse_the_outputs_random_draws() {
    // Unconditional, and conditional on a value the output itself commits:
    // the draws counted must be the pre-commit view's (`flag` is unset
    // there, so `uuid()` runs), not the committed view's (`flag` true).
    for conditional in [false, true] {
        deferred_staging_draws_case(conditional);
    }
}

fn deferred_staging_draws_case(conditional: bool) {
    let mut mappings = copy_outputs().outputs;
    if conditional {
        mappings.push(mapping("flag", "=true"));
        mappings.push(mapping("id", "=if flag = true then null else uuid()"));
    } else {
        mappings.push(mapping("id", "=uuid()"));
    }
    let def = ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .signal_intermediate_catch_event("plain", "all-clear")
        .user_task("after_plain")
        .signal_intermediate_catch_event("await", "all-clear")
        .task("next")
        .user_task("after_signal")
        .connect("start", "fork")
        .connect("fork", "await")
        .connect("fork", "plain")
        .connect("plain", "after_plain")
        .connect("await", "next")
        .connect("next", "after_signal")
        .with_io("await", outputs(mappings))
        .with_io("next", outputs(vec![mapping("id2", "=uuid()")]))
        .build()
        .unwrap();
    // An unstaged recipient ("plain") merges a broadcast payload large
    // enough that the broadcast command cannot hold the first chunk:
    // staging starts in a continuation.
    let signal = Command::BroadcastSignal {
        signal_name: "all-clear".into(),
        variables: vars(&[("pad", Value::Str("p".repeat(98_000)))]),
        signal_key: None,
    };
    let (commands, actual, engine, log) = run_shape_full(&def, BUDGET, blob(), signal, |_| {});
    assert_eq!(
        count(&commands[..1], |e| matches!(
            e,
            Event::SignalOutputStaged { .. }
        )),
        0,
        "the first chunk is deferred"
    );
    assert!(count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })) > 1);
    let (id, id2) = (actual.get("id").unwrap(), actual.get("id2").unwrap());
    assert!(
        matches!(id, Value::Str(_)),
        "conditional={conditional}: {id:?}"
    );
    assert_ne!(
        id, id2,
        "conditional={conditional}: the downstream uuid() reuses the output's draw"
    );
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state(), engine.state());
}

/// #4052 red/green: while the leader leaves the `signal-output-staging-v1`
/// envelope bit off (a mixed-version cluster), an oversized recipient is
/// delivered whole, as the previous release: no `SignalOutputStaged` (nor
/// any other #3611 record) reaches the journal, nothing latches, and the
/// instance ends exactly as without a budget.
#[test]
fn staging_disabled_by_the_envelope_never_journals_a_staged_record() {
    let (mut engine, ik) = engine_with(BUDGET);
    engine.set_signal_output_staging(false);
    let mut commands = vec![engine.apply_command(broadcast()).unwrap()];
    continue_all(&mut engine, &mut commands);
    assert_eq!(
        count(&commands, |e| matches!(
            e,
            Event::SignalOutputStaged { .. }
                | Event::SignalOutputCommitted { .. }
                | Event::SignalOutputStagingCleared { .. }
        )),
        0,
        "a mixed-version cluster never receives a staged record"
    );
    assert_eq!(
        count(&commands, |e| matches!(e, Event::SignalCorrelated { .. })),
        1
    );
    assert!(!engine.signal_output_staging_required());
    assert!(engine.state().snapshot_format_version() < crate::SNAPSHOT_FORMAT_VERSION);
    let instance = engine.state().instances.get(&ik).unwrap();
    assert_eq!(*instance.variables, unbounded_variables());
}

/// #4052: the first staged record latches the capability requirement; the
/// latch is one-way (it outlives the commit), survives a snapshot round trip
/// and journal replay, selects the current snapshot format, and keeps
/// staging enabled once the envelope bit is off again.
#[test]
fn the_staging_latch_survives_snapshot_and_replay() {
    let (mut engine, _ik, mut log) = engine_with_log(BUDGET);
    assert!(!engine.signal_output_staging_required());
    let first = engine.apply_command(broadcast()).unwrap();
    assert!(
        count(std::slice::from_ref(&first), |e| matches!(
            e,
            Event::SignalOutputStaged { .. }
        )) > 0
    );
    assert!(engine.signal_output_staging_required());
    log.extend(first);
    let mut commands = Vec::new();
    continue_all(&mut engine, &mut commands);
    log.extend(commands.into_iter().flatten());
    assert!(engine.state().staged_signal_outputs.is_empty());
    assert!(
        engine.signal_output_staging_required(),
        "the latch outlives the commit"
    );
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION
    );
    let replayed = Engine::replay(log.iter().cloned());
    assert!(
        replayed.signal_output_staging_required(),
        "replay restores it"
    );
    let restored = Engine::from_snapshot(engine.snapshot());
    assert!(
        restored.signal_output_staging_required(),
        "snapshot keeps it"
    );
    let json = serde_json::to_string(&engine.snapshot()).unwrap();
    let decoded: crate::EngineSnapshot = serde_json::from_str(&json).unwrap();
    assert!(Engine::from_snapshot(decoded).signal_output_staging_required());

    // Latched: a later broadcast stages even with the envelope bit off.
    let mut restored = restored;
    restored.set_fanout_byte_budget(BUDGET);
    restored.set_signal_output_staging(false);
    restored
        .apply_command(Command::create_instance_with("await-signal", blob()))
        .unwrap();
    let out = restored.apply_command(broadcast()).unwrap();
    let mut commands = vec![out];
    continue_all(&mut restored, &mut commands);
    assert!(count(&commands, |e| matches!(e, Event::SignalOutputStaged { .. })) > 0);
}

/// #4052 review red/green: a snapshot written by #3611 before the sticky
/// latch existed holds staged outputs with the latch absent (false). It
/// must still require the capability, select the current snapshot format,
/// and stay latched after the staging commits and erases the evidence.
#[test]
fn a_pre_latch_snapshot_with_staged_outputs_backfills_the_latch() {
    let (mut engine, _ik) = engine_with(BUDGET);
    engine.apply_command(broadcast()).unwrap();
    assert!(!engine.state().staged_signal_outputs.is_empty());
    let mut snapshot = engine.snapshot();
    snapshot.state.signal_output_staging_latched = false;
    // Before restoration the evidence alone already selects the format.
    assert!(snapshot.state.signal_output_staging_required());
    assert_eq!(
        snapshot.state.snapshot_format_version(),
        crate::PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION
    );
    let mut restored = Engine::from_snapshot(snapshot);
    assert!(restored.state().signal_output_staging_latched, "backfilled");
    let mut commands = Vec::new();
    continue_all(&mut restored, &mut commands);
    assert!(restored.state().staged_signal_outputs.is_empty());
    assert!(
        restored.signal_output_staging_required(),
        "outlives the commit"
    );
    assert_eq!(
        restored.state().snapshot_format_version(),
        crate::PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION
    );
}
