//! #2584: a signal broadcast's journal output is bounded in BYTES, measured on
//! the records each recipient ACTUALLY emits (its trigger and everything
//! downstream of it), never estimated. A chunk admits recipients while the
//! command's measured output is below the budget, so it emits at most the
//! budget plus its last recipient's output plus the continuation record.
#![cfg(feature = "serde")]

use super::*;
use crate::engine::fanout::journal_bytes;
use crate::engine::install_stage::STAGED_INSTALL_RECORD_OVERHEAD_BYTES;
use crate::engine::scope_plan::{ScopePlan, ScopeTarget};

/// The test's own measure of the journal bytes `events` occupy (independent
/// of the engine's `journal_bytes`, which it pins).
fn measured_bytes(events: &[Event]) -> u64 {
    events
        .iter()
        .map(|e| serde_json::to_vec(e).unwrap().len() as u64 + STAGED_INSTALL_RECORD_OVERHEAD_BYTES)
        .sum()
}

fn catch() -> ProcessDefinition {
    process_with_signal_catch()
}

fn boundary(interrupting: bool) -> ProcessDefinition {
    let b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .user_task("work")
        .end_event("end")
        .end_event("after")
        .connect("start", "work")
        .connect("work", "end")
        .connect("sig", "after");
    let b = if interrupting {
        b.signal_boundary_event("sig", "work", "all-clear")
    } else {
        b.non_interrupting_signal_boundary_event("sig", "work", "all-clear")
    };
    b.build().unwrap()
}

fn event_subprocess(interrupting: bool) -> ProcessDefinition {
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
        .end_event("esp_end")
        .connect("esp_start", "esp_end")
        .contained_in("esp_start", "esp")
        .contained_in("esp_end", "esp")
        .build()
        .unwrap()
}

fn event_gateway() -> ProcessDefinition {
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .event_based_gateway("gw")
        .signal_intermediate_catch_event("sig", "all-clear")
        .signal_intermediate_catch_event("sig2", "all-clear")
        .end_event("end")
        .end_event("end2")
        .connect("start", "gw")
        .connect("gw", "sig")
        .connect("gw", "sig2")
        .connect("sig", "end")
        .connect("sig2", "end2")
        .build()
        .unwrap()
}

fn shapes() -> Vec<(&'static str, ProcessDefinition)> {
    vec![
        ("intermediate catch", catch()),
        ("interrupting boundary", boundary(true)),
        ("non-interrupting boundary", boundary(false)),
        ("interrupting event sub-process", event_subprocess(true)),
        (
            "non-interrupting event sub-process",
            event_subprocess(false),
        ),
        ("event-based gateway", event_gateway()),
    ]
}

/// Payloads that stress JSON size: plain text, and control characters that
/// serialize as 6-byte `\u00XX` escapes.
fn payloads() -> Vec<BTreeMap<String, Value>> {
    let plain = "x".repeat(8 * 1024);
    let escaped = "\u{1}".repeat(8 * 1024);
    vec![
        BTreeMap::new(),
        vars(&[("blob", Value::Str(plain.clone()))]),
        vars(&[("blob", Value::Str(escaped.clone()))]),
        vars(&[
            ("a", Value::Str(plain)),
            (
                "b",
                Value::List(vec![
                    Value::Str(escaped),
                    Value::Double(-1.234_567_890_123e300),
                ]),
            ),
        ]),
    ]
}

fn broadcast(variables: &BTreeMap<String, Value>) -> Command {
    Command::BroadcastSignal {
        signal_name: "all-clear".into(),
        variables: variables.clone(),
        signal_key: None,
    }
}

fn engine_with(def: &ProcessDefinition, n: usize, budget: u64) -> Engine {
    engine_with_vars(def, n, budget, &BTreeMap::new())
}

/// Like [`engine_with`], each instance created with `instance_vars`.
fn engine_with_vars(
    def: &ProcessDefinition,
    n: usize,
    budget: u64,
    instance_vars: &BTreeMap<String, Value>,
) -> Engine {
    let mut engine = Engine::new();
    engine.set_fanout_byte_budget(budget);
    engine
        .apply_command(Command::DeployProcess(child()))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(def.clone()))
        .unwrap();
    for _ in 0..n {
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                instance_vars.clone(),
            ))
            .unwrap();
    }
    engine
}

/// Drives a broadcast and its continuation chain (the lowest pending key
/// that makes progress first: a scope teardown waiting on a callee's
/// chunked cancel emits nothing, so the next key runs); returns each
/// command's output (no-op waits omitted).
fn drive(engine: &mut Engine, variables: &BTreeMap<String, Value>) -> Vec<Vec<Event>> {
    let mut commands = vec![engine.apply_command(broadcast(variables)).unwrap()];
    while !engine.pending_fanout_keys().is_empty() {
        let mut progressed = false;
        for key in engine.pending_fanout_keys() {
            let out = engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
            if !out.is_empty() {
                commands.push(out);
                progressed = true;
                break;
            }
        }
        assert!(progressed, "some pending continuation progresses");
        assert!(commands.len() < 1_000, "the chain terminates");
    }
    commands
}

/// Drives a broadcast and its continuation chain like the leader's tick
/// (#3559): each round proposes a `ContinueFanout` for every pending key,
/// in key order, so a continuation that waits on another one (a scope
/// teardown waiting for its trigger) cannot starve it.
fn drive_rounds(engine: &mut Engine, variables: &BTreeMap<String, Value>) -> Vec<Vec<Event>> {
    let mut commands = vec![engine.apply_command(broadcast(variables)).unwrap()];
    continue_all(engine, &mut commands);
    commands
}

/// Runs tick rounds until no continuation is pending, appending each
/// command's output to `commands`.
fn continue_all(engine: &mut Engine, commands: &mut Vec<Vec<Event>>) {
    let start = commands.len();
    loop {
        let keys = engine.pending_fanout_keys();
        if keys.is_empty() {
            return;
        }
        for key in keys {
            commands.push(
                engine
                    .apply_command(Command::ContinueFanout { key })
                    .unwrap(),
            );
        }
        assert!(commands.len() - start < 1_000, "the chain terminates");
    }
}

fn correlated(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
        .count()
}

/// The bytes of `out` excluding the chunk's continuation record (which
/// carries the payload once to the next chunk).
fn bytes_without_continuation(out: &[Event]) -> u64 {
    let kept: Vec<Event> = out
        .iter()
        .filter(|e| {
            !matches!(
                e,
                Event::FanoutContinuationRecorded { .. } | Event::FanoutTeardownForced { .. }
            )
        })
        .cloned()
        .collect();
    measured_bytes(&kept)
}

/// The engine measures exactly what the journal stores.
#[test]
fn engine_measure_matches_the_journal_encoding() {
    for (_, def) in shapes() {
        for variables in payloads() {
            let mut engine = engine_with(&def, 3, u64::MAX);
            let out = &drive(&mut engine, &variables)[0];
            assert_eq!(journal_bytes(out), measured_bytes(out));
        }
    }
}

/// A child process a call activity starts: it waits on a user task, so the
/// copied variables stay in the journal of the triggering command.
fn child() -> ProcessDefinition {
    ProcessBuilder::new("child")
        .start_event("cs")
        .user_task("ct")
        .end_event("ce")
        .connect("cs", "ct")
        .connect("ct", "ce")
        .build()
        .unwrap()
}

/// #2584 review: an unmapped catch followed by a call activity copies every
/// existing parent variable into the child, downstream of the recipient's
/// own records.
fn catch_then_call_activity() -> ProcessDefinition {
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .signal_intermediate_catch_event("await", "all-clear")
        .call_activity("call", "child")
        .end_event("end")
        .connect("start", "await")
        .connect("await", "call")
        .connect("call", "end")
        .build()
        .unwrap()
}

/// #2584 review: the waiting event-based gateway's OWN output mappings, run
/// when its catch triggers, copying an existing variable `MAPPINGS` times.
fn gateway_with_outputs() -> ProcessDefinition {
    let outputs = (0..MAPPINGS)
        .map(|i| crate::model::Mapping {
            source: "=blob".into(),
            target: format!("copy{i}"),
        })
        .collect();
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .event_based_gateway("gw")
        .signal_intermediate_catch_event("sig", "all-clear")
        .timer_intermediate_catch_event("tc", 3_600_000)
        .end_event("end")
        .connect("start", "gw")
        .connect("gw", "sig")
        .connect("gw", "tc")
        .connect("sig", "end")
        .connect("tc", "end")
        .with_io(
            "gw",
            crate::model::IoMapping {
                inputs: Vec::new(),
                outputs,
            },
        )
        .build()
        .unwrap()
}

/// #2584 review: a catch whose output mappings write large LITERALS — output
/// independent of both the payload and the existing variables.
fn literal_mappings() -> ProcessDefinition {
    let literal = "y".repeat(8 * 1024);
    let outputs = (0..MAPPINGS)
        .map(|i| crate::model::Mapping {
            source: literal.clone(),
            target: format!("lit{i}"),
        })
        .collect();
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .signal_intermediate_catch_event("await", "all-clear")
        .end_event("end")
        .connect("start", "await")
        .connect("await", "end")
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

/// Slack for keys rendering with more digits than in the single-recipient
/// probe.
const KEY_WIDTH_SLACK: u64 = 512;

const WIDE: usize = 40;
const MAPPINGS: usize = 12;

/// An interrupting signal boundary on a sub-process holding `WIDE` parallel
/// user tasks: one trigger tears down every one of them.
fn large_active_scope() -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("sub_end")
        .end_event("end")
        .end_event("after")
        .connect("start", "sub")
        .connect("sub", "end")
        .connect("sub_start", "fork")
        .connect("join", "sub_end")
        .connect("sig", "after")
        .signal_boundary_event("sig", "sub", "all-clear");
    for id in ["sub_start", "fork", "join", "sub_end"] {
        b = b.contained_in(id, "sub");
    }
    for i in 0..WIDE {
        let t = format!("t{i}");
        b = b
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t.clone(), "join")
            .contained_in(t, "sub");
    }
    b.build().unwrap()
}

/// A signal catch whose output mappings copy `blob` into `MAPPINGS`
/// distinct targets.
fn amplifying_mappings() -> ProcessDefinition {
    let outputs = (0..MAPPINGS)
        .map(|i| crate::model::Mapping {
            source: "=blob".into(),
            target: format!("copy{i}"),
        })
        .collect();
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .signal_intermediate_catch_event("await", "all-clear")
        .end_event("end")
        .connect("start", "await")
        .connect("await", "end")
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

/// An event-based gateway with one signal catch and `WIDE` timer catches:
/// the signal cancels every sibling timer.
fn wide_gateway() -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .event_based_gateway("gw")
        .signal_intermediate_catch_event("sig", "all-clear")
        .end_event("end")
        .connect("start", "gw")
        .connect("gw", "sig")
        .connect("sig", "end");
    for i in 0..WIDE {
        let t = format!("tc{i}");
        b = b
            .timer_intermediate_catch_event(t.clone(), 3_600_000)
            .connect("gw", t.clone())
            .connect(t, "end");
    }
    b.build().unwrap()
}

/// `(shape, definition, broadcast payload, instance variables)`.
type Shape = (
    &'static str,
    ProcessDefinition,
    BTreeMap<String, Value>,
    BTreeMap<String, Value>,
);

/// Every receiving shape, plus the shapes whose output no static estimate
/// covered (downstream work, gateway outputs, literal mappings, teardown).
fn all_shapes() -> Vec<Shape> {
    let blob = vars(&[("blob", Value::Str("\u{1}".repeat(8 * 1024)))]);
    let none = BTreeMap::new;
    let mut out: Vec<Shape> = Vec::new();
    for (shape, def) in shapes() {
        out.push((shape, def, blob.clone(), none()));
    }
    out.extend([
        (
            "catch then call activity, empty payload",
            catch_then_call_activity(),
            none(),
            blob.clone(),
        ),
        (
            "event-based gateway outputs, empty payload",
            gateway_with_outputs(),
            none(),
            blob.clone(),
        ),
        (
            "literal mappings, empty payload",
            literal_mappings(),
            none(),
            none(),
        ),
        ("large active scope", large_active_scope(), none(), none()),
        (
            "amplifying mappings",
            amplifying_mappings(),
            blob.clone(),
            none(),
        ),
        (
            "mappings of existing variables, empty payload",
            amplifying_mappings(),
            none(),
            blob,
        ),
        ("wide event-based gateway", wide_gateway(), none(), none()),
    ]);
    out
}

/// The measured journal bytes of one recipient's whole delivery (its own
/// command, unbounded), downstream work included.
fn single_recipient_bytes(
    def: &ProcessDefinition,
    variables: &BTreeMap<String, Value>,
    instance_vars: &BTreeMap<String, Value>,
) -> u64 {
    let mut engine = engine_with_vars(def, 1, u64::MAX, instance_vars);
    let commands = drive(&mut engine, variables);
    assert_eq!(commands.len(), 1);
    measured_bytes(&commands[0])
}

/// Red/green for #2584 and its review findings: for every shape — including
/// recipients whose output an estimate missed (a call activity downstream of
/// an unmapped catch, the waiting gateway's own outputs, literal mappings) —
/// a broadcast the unbounded engine emits in one oversized command is split
/// into chunks whose MEASURED output, before the continuation record, never
/// exceeds the budget plus one recipient's output, and every recipient gets
/// the signal exactly once.
#[test]
fn every_shape_is_split_within_the_measured_budget() {
    const N: usize = 12;
    for (shape, def, variables, instance_vars) in all_shapes() {
        let single = single_recipient_bytes(&def, &variables, &instance_vars);
        let mut legacy = engine_with_vars(&def, N, u64::MAX, &instance_vars);
        let whole = drive(&mut legacy, &variables);
        assert_eq!(whole.len(), 1);
        for budget in [1, single, 3 * single] {
            assert!(
                measured_bytes(&whole[0]) > budget + single,
                "{shape}: the unchunked broadcast must exceed the bound to exercise it"
            );
            let mut engine = engine_with_vars(&def, N, budget, &instance_vars);
            let commands = drive(&mut engine, &variables);
            assert!(commands.len() > 1, "{shape}: split across commands");
            let mut total = 0;
            let mut log = Vec::new();
            for out in &commands {
                let bytes = bytes_without_continuation(out);
                // `single` was measured on another engine, whose keys may
                // render a few digits shorter.
                assert!(
                    bytes <= budget + single + KEY_WIDTH_SLACK,
                    "{shape}: chunk emitted {bytes} > budget {budget} + one recipient {single}"
                );
                total += correlated(out);
                log.extend(out.iter().cloned());
            }
            assert_eq!(
                total,
                correlated(&whole[0]),
                "{shape}: every recipient got the signal exactly once"
            );
            let replayed = Engine::replay(log.iter().cloned());
            assert!(replayed.state().pending_fanouts.is_empty());
        }
    }
}

/// A recipient whose output alone exceeds the budget still goes, one per
/// command, so the chain always progresses.
#[test]
fn an_oversized_recipient_goes_alone() {
    const N: usize = 3;
    let variables = vars(&[("blob", Value::Str("x".repeat(4 * 1024)))]);
    let mut engine = engine_with(&catch(), N, 1);
    let commands = drive(&mut engine, &variables);
    assert_eq!(commands.len(), N);
    assert!(commands.iter().all(|c| correlated(c) == 1));
}

/// Below the byte budget the broadcast is still one command reaching every
/// recipient with as many records as the unbounded (legacy-order) run; only
/// their order differs (one recipient drained at a time).
#[test]
fn below_the_byte_budget_the_broadcast_is_one_command() {
    let variables = vars(&[("k", Value::Int(1))]);
    for (shape, def) in shapes() {
        let mut bounded = engine_with(&def, 20, crate::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND);
        let mut unbounded = engine_with(&def, 20, u64::MAX);
        let b = drive(&mut bounded, &variables);
        let u = drive(&mut unbounded, &variables);
        assert_eq!(b.len(), 1, "{shape}");
        assert_eq!(correlated(&b[0]), correlated(&u[0]), "{shape}");
        assert_eq!(b[0].len(), u[0].len(), "{shape}: the same records");
    }
}

/// #2584 adversarial review: signal recipients are drained one at a time, so a
/// recipient whose drain ends an instance (here a terminate end) must
/// cascade-cancel that instance's call-activity children BEFORE the next
/// recipient is admitted — the sibling of the timer batch's guard
/// (r4642239002). Otherwise the next recipient, waiting in the dead child,
/// would still correlate.
#[test]
fn a_signal_recipient_that_ends_a_parent_cancels_its_child_before_the_next_recipient() {
    let mut engine = Engine::new();
    engine.set_fanout_byte_budget(u64::MAX / 4);
    assert_parent_end_cancels_child_before_next_recipient(engine);
}

/// #2584 review r4907687236: tickless drivers (wasm `TestEngine`,
/// simulators) must deliver signals with the SAME semantics as an upgraded
/// server, not the legacy trigger-all-first order reserved for entries a
/// pre-#2584 leader wrote.
#[test]
fn unbounded_fanout_delivers_signals_like_an_upgraded_server() {
    assert_ne!(
        crate::UNBOUNDED_FANOUT_BYTE_BUDGET,
        crate::LEGACY_FANOUT_BYTE_BUDGET
    );
    assert_parent_end_cancels_child_before_next_recipient(Engine::new_unbounded_fanout());
}

fn assert_parent_end_cancels_child_before_next_recipient(mut engine: Engine) {
    // parent: start -> fork -+-> stop_wait (signal) -> stop (terminate end)
    //                        +-> call (child)
    // child:  start -> cw (signal) -> work
    let parent = ProcessBuilder::new("sig-parent")
        .start_event("start")
        .parallel_gateway("fork")
        .signal_intermediate_catch_event("stop_wait", "all-clear")
        .terminate_end_event("stop")
        .call_activity("call", "sig-child")
        .end_event("end")
        .connect("start", "fork")
        .connect("fork", "stop_wait")
        .connect("fork", "call")
        .connect("stop_wait", "stop")
        .connect("call", "end")
        .build()
        .unwrap();
    let child = ProcessBuilder::new("sig-child")
        .start_event("cs")
        .signal_intermediate_catch_event("cw", "all-clear")
        .service_task("work", "work")
        .end_event("ce")
        .connect("cs", "cw")
        .connect("cw", "work")
        .connect("work", "ce")
        .build()
        .unwrap();
    for def in [parent, child] {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    engine
        .apply_command(Command::create_instance("sig-parent"))
        .unwrap();
    let out = drive(&mut engine, &BTreeMap::new());
    assert_eq!(out.len(), 1, "both recipients fit one chunk");
    let fired = &out[0];
    assert_eq!(
        correlated(fired),
        1,
        "the child's catch is cancelled by the cascade, not correlated: {fired:#?}"
    );
    assert!(
        !fired.iter().any(
            |e| matches!(e, Event::ElementActivated { element_id, .. } if element_id == "work")
        ),
        "no work may start in a torn-down child: {fired:#?}"
    );
    assert_eq!(
        fired
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceTerminated { .. }))
            .count(),
        1,
        "the child is terminated by the cascade (the parent's terminate end completes it)"
    );
}

/// #2584 review r4907143162: byte-bounded candidates are found lazily, one
/// past the last taken. Both stop reasons — the byte budget and the count
/// cap — must still record a continuation that resumes exactly after the
/// last subscription taken, so every recipient correlates exactly once.
#[test]
fn lazy_candidates_resume_after_budget_and_count_cap_stops() {
    const N: usize = 7;
    let variables = vars(&[("k", Value::Int(1))]);
    // Byte budget stops: one recipient per command.
    let mut by_bytes = engine_with(&catch(), N, 1);
    let commands = drive(&mut by_bytes, &variables);
    assert_eq!(commands.len(), N);
    assert!(commands.iter().all(|c| correlated(c) == 1));
    // Count cap stops under a roomy byte budget: chunks of 3, 3, 1.
    let mut by_count = engine_with(&catch(), N, crate::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND);
    by_count.set_fanout_cap(3);
    let commands = drive(&mut by_count, &variables);
    let per: Vec<usize> = commands.iter().map(|c| correlated(c)).collect();
    assert_eq!(per, vec![3, 3, 1]);
    // An exact multiple of the cap records no empty trailing chunk.
    let mut exact = engine_with(&catch(), 6, crate::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND);
    exact.set_fanout_cap(3);
    let per: Vec<usize> = drive(&mut exact, &variables)
        .iter()
        .map(|c| correlated(c))
        .collect();
    assert_eq!(per, vec![3, 3]);
}

/// A signal catch in parallel with a conditional catch that never fires.
fn signal_and_waiting_conditional() -> ProcessDefinition {
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .signal_intermediate_catch_event("await", "all-clear")
        .conditional_intermediate_catch_event("gate", "=approved = true")
        .end_event("end")
        .end_event("gated")
        .connect("start", "fork")
        .connect("fork", "await")
        .connect("fork", "gate")
        .connect("await", "end")
        .connect("gate", "gated")
        .build()
        .unwrap()
}

/// r4908279999: draining a byte-bounded broadcast one recipient at a time
/// re-evaluates conditionals per recipient. The collector must consider only
/// the recipient's own (and newly opened) subscriptions, never every open
/// conditional subscription, or N recipients cost N^2 visits.
#[test]
fn per_recipient_conditional_reevaluation_is_not_quadratic() {
    const N: usize = 300;
    let mut engine = engine_with(&signal_and_waiting_conditional(), N, u64::MAX / 4);
    let payload: BTreeMap<String, Value> = [("ping".to_string(), Value::Int(1))].into();
    crate::engine::resolve::reset_conditional_candidate_visits();
    let commands = drive(&mut engine, &payload);
    let visits = crate::engine::resolve::conditional_candidate_visits();
    let fired: usize = commands.iter().map(|c| correlated(c)).sum();
    assert_eq!(fired, N, "every recipient is delivered");
    assert!(
        visits <= 4 * N as u64,
        "conditional candidate visits must be linear in recipients: {visits}"
    );
}

/// A signal catch that leads into a conditional catch which never fires: each
/// recipient opens a new conditional subscription during the drain.
fn signal_then_conditional() -> ProcessDefinition {
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .signal_intermediate_catch_event("await", "all-clear")
        .conditional_intermediate_catch_event("gate", "=approved = true")
        .end_event("end")
        .connect("start", "await")
        .connect("await", "gate")
        .connect("gate", "end")
        .build()
        .unwrap()
}

/// Subscriptions opened during the drain must enter the index once: a fixed
/// watermark would re-visit all of them for every later recipient (N^2).
#[test]
fn drain_opened_conditional_subscriptions_are_not_revisited() {
    const N: usize = 300;
    let mut engine = engine_with(&signal_then_conditional(), N, u64::MAX / 4);
    let payload: BTreeMap<String, Value> = [("ping".to_string(), Value::Int(1))].into();
    crate::engine::resolve::reset_conditional_candidate_visits();
    let commands = drive(&mut engine, &payload);
    let visits = crate::engine::resolve::conditional_candidate_visits();
    let fired: usize = commands.iter().map(|c| correlated(c)).sum();
    assert_eq!(fired, N, "every recipient is delivered");
    assert!(
        visits <= 4 * N as u64,
        "conditional candidate visits must be linear in recipients: {visits}"
    );
}

/// #3102: a small byte budget splits a broadcast into one command per
/// recipient. The conditional index must not be rebuilt from every open
/// subscription on each continuation, or N continuations over N waiting
/// conditional subscriptions cost N^2 index-build visits.
#[test]
fn small_budget_continuations_do_not_rebuild_conditional_index() {
    const N: usize = 300;
    let mut engine = engine_with(&signal_and_waiting_conditional(), N, 1);
    let payload: BTreeMap<String, Value> = [("ping".to_string(), Value::Int(1))].into();
    crate::engine::resolve::reset_conditional_index_build_visits();
    crate::engine::resolve::reset_conditional_candidate_visits();
    let commands = drive(&mut engine, &payload);
    let builds = crate::engine::resolve::conditional_index_build_visits();
    let visits = crate::engine::resolve::conditional_candidate_visits();
    assert_eq!(commands.len(), N, "one recipient per command");
    let fired: usize = commands.iter().map(|c| correlated(c)).sum();
    assert_eq!(fired, N, "every recipient is delivered");
    assert!(
        builds <= 4 * N as u64,
        "conditional index build visits must be linear in recipients: {builds}"
    );
    assert!(
        visits <= 4 * N as u64,
        "conditional candidate visits must be linear in recipients: {visits}"
    );
}

/// #3340 review r4955217494: the conditional index is retained across a
/// broadcast's continuation chain, but a cold-spilled instance rehydrated
/// mid-chain brings back conditional subscriptions with keys BELOW the
/// index watermark. The retained index would never see them, so
/// rehydration must drop it.
#[test]
fn rehydration_drops_the_retained_conditional_index() {
    let mut engine = engine_with(&signal_and_waiting_conditional(), 2, 1);
    let owner = engine
        .state
        .conditional_subscriptions
        .values()
        .next()
        .map(|s| s.instance_key)
        .unwrap();
    let snapshot = engine.snapshot_instance(owner).unwrap();
    engine.conditional_index = Some(Box::new(
        crate::engine::timers_catch::ConditionalIndex::build(
            &engine.state.conditional_subscriptions,
        ),
    ));
    engine.rehydrate_instance(snapshot);
    assert!(
        engine.conditional_index.is_none(),
        "rehydrated subscriptions sit below the watermark; the index must be rebuilt"
    );
}

/// `N` signal subscribers in ONE instance: a parallel multi-instance
/// sub-process whose children each wait on the signal.
fn same_instance_subscribers() -> ProcessDefinition {
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .sub_process("each", "s_start")
        .start_event("s_start")
        .signal_intermediate_catch_event("await", "all-clear")
        .end_event("s_end")
        .contained_in("s_start", "each")
        .contained_in("await", "each")
        .contained_in("s_end", "each")
        .connect("s_start", "await")
        .connect("await", "s_end")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("end")
        .connect("start", "each")
        .connect("each", "end")
        .build()
        .unwrap()
}

/// #3075: a byte-bounded broadcast drains its recipients one at a time and
/// sweeps for drained sub-processes after each. When every recipient lives
/// in one instance, the sweep must visit what the recipient changed, never
/// the instance's whole active map (and every scope per sub-process in it):
/// that made one broadcast O(N^3) on the partition apply thread.
/// Like [`same_instance_subscribers`], each child then starts a call
/// activity whose child process waits on a user task: every recipient's
/// sweep also visits a freshly created child instance.
fn same_instance_subscribers_with_calls() -> ProcessDefinition {
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .sub_process("each", "s_start")
        .start_event("s_start")
        .signal_intermediate_catch_event("await", "all-clear")
        .call_activity("call", "child")
        .end_event("s_end")
        .contained_in("s_start", "each")
        .contained_in("await", "each")
        .contained_in("call", "each")
        .contained_in("s_end", "each")
        .connect("s_start", "await")
        .connect("await", "call")
        .connect("call", "s_end")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("end")
        .connect("start", "each")
        .connect("each", "end")
        .build()
        .unwrap()
}

/// Drives one broadcast over `N` same-instance subscribers of `def` with
/// `budget`; returns the drain-sweep visits and the commands' output.
fn sweep_visits(def: &ProcessDefinition, n: usize, budget: u64) -> (u64, Vec<Vec<Event>>) {
    let items = Value::List((0..n as i64).map(Value::Int).collect());
    let mut engine = engine_with_vars(def, 1, budget, &[("items".to_string(), items)].into());
    crate::engine::drain_watch::reset_drain_sweep_visits();
    let commands = drive(&mut engine, &BTreeMap::new());
    let visits = crate::engine::drain_watch::drain_sweep_visits();
    let fired: usize = commands.iter().map(|c| correlated(c)).sum();
    assert_eq!(fired, n, "every recipient is delivered");
    (visits, commands)
}

/// #3075 review: a one-recipient byte budget makes every recipient its own
/// `ContinueFanout` command; the sweep must not rebuild the instance's
/// child counts (or scan its active map) once per command.
#[test]
fn one_recipient_continuations_drain_sweep_is_not_quadratic() {
    const N: usize = 300;
    let (visits, commands) = sweep_visits(&same_instance_subscribers(), N, 1);
    assert!(
        commands.len() > N / 2,
        "the broadcast is split per recipient"
    );
    assert!(
        visits <= 16 * N as u64,
        "drain sweep visits must be linear in recipients: {visits}"
    );
}

/// #3075 review: recipients that start a waiting child process make every
/// sweep visit that child too; its counts must not evict the parent's.
#[test]
fn call_activity_recipients_drain_sweep_is_not_quadratic() {
    const N: usize = 300;
    for budget in [u64::MAX / 4, 1] {
        let (visits, _) = sweep_visits(&same_instance_subscribers_with_calls(), N, budget);
        assert!(
            visits <= 32 * N as u64,
            "drain sweep visits must be linear in recipients (budget {budget}): {visits}"
        );
    }
}

#[test]
fn same_instance_broadcast_drain_sweep_is_not_quadratic() {
    const N: usize = 300;
    let items = Value::List((0..N as i64).map(Value::Int).collect());
    let mut engine = engine_with_vars(
        &same_instance_subscribers(),
        1,
        u64::MAX / 4,
        &[("items".to_string(), items)].into(),
    );
    crate::engine::drain_watch::reset_drain_sweep_visits();
    let commands = drive(&mut engine, &BTreeMap::new());
    let visits = crate::engine::drain_watch::drain_sweep_visits();
    let fired: usize = commands.iter().map(|c| correlated(c)).sum();
    assert_eq!(fired, N, "every recipient is delivered");
    let completed = commands
        .iter()
        .flatten()
        .any(|e| matches!(e, Event::ProcessInstanceCompleted { .. }));
    assert!(completed, "the instance completes once every child drained");
    assert!(
        visits <= 16 * N as u64,
        "drain sweep visits must be linear in recipients: {visits}"
    );
}

/// #3049: a called process holding `WIDE` parallel user tasks, so tearing
/// one instance of it down alone emits more than a small byte budget.
fn wide_child() -> ProcessDefinition {
    let mut b = ProcessBuilder::new("wide-child")
        .start_event("cs")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("ce")
        .connect("cs", "fork")
        .connect("join", "ce");
    for i in 0..WIDE {
        let t = format!("ct{i}");
        b = b
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t, "join");
    }
    b.build().unwrap()
}

/// #3049: an interrupting signal event sub-process on a process waiting in
/// a call activity whose called instance is [`wide_child`].
fn esp_interrupted_call() -> ProcessDefinition {
    ProcessBuilder::new("await-signal")
        .start_event("start")
        .call_activity("call", "wide-child")
        .end_event("end")
        .connect("start", "call")
        .connect("call", "end")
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
        .unwrap()
}

/// #3049: an interrupting signal boundary on a call activity whose called
/// instance is [`wide_child`] (`sub_process` wraps it in a sub-process, so
/// the boundary interrupts a scope with the call activity inside).
fn interrupted_call(sub_process: bool) -> ProcessDefinition {
    let b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .call_activity("call", "wide-child")
        .end_event("end")
        .end_event("after");
    let b = if sub_process {
        b.sub_process("sub", "sub_start")
            .start_event("sub_start")
            .end_event("sub_end")
            .connect("start", "sub")
            .connect("sub", "end")
            .connect("sub_start", "call")
            .connect("call", "sub_end")
            .contained_in("sub_start", "sub")
            .contained_in("call", "sub")
            .contained_in("sub_end", "sub")
            .signal_boundary_event("sig", "sub", "all-clear")
    } else {
        b.connect("start", "call")
            .connect("call", "end")
            .signal_boundary_event("sig", "call", "all-clear")
    };
    b.connect("sig", "after").build().unwrap()
}

/// Runs `n` instances of `def` to their signal wait and drives one
/// broadcast's chain (every pending continuation, oldest key first) under
/// `budget` bytes and a fan-out cap of `cap`. Returns the engine, each
/// chain command's output, and the whole journal.
fn drive_teardown(
    def: &ProcessDefinition,
    n: usize,
    budget: u64,
    cap: usize,
    split: bool,
) -> (Engine, Vec<Vec<Event>>, Vec<Event>) {
    drive_teardown_with(def, n, budget, cap, split, drive)
}

/// [`drive_teardown`] with the chain driven by `driver`.
fn drive_teardown_with(
    def: &ProcessDefinition,
    n: usize,
    budget: u64,
    cap: usize,
    split: bool,
    driver: fn(&mut Engine, &BTreeMap<String, Value>) -> Vec<Vec<Event>>,
) -> (Engine, Vec<Vec<Event>>, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_fanout_cap(cap);
    engine.set_fanout_byte_budget(budget);
    engine.set_fanout_teardown_continuations(split);
    let mut log = Vec::new();
    log.extend(
        engine
            .apply_command(Command::DeployProcess(wide_child()))
            .unwrap(),
    );
    log.extend(
        engine
            .apply_command(Command::DeployProcess(def.clone()))
            .unwrap(),
    );
    for _ in 0..n {
        log.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "await-signal",
                    BTreeMap::new(),
                ))
                .unwrap(),
        );
    }
    let commands = driver(&mut engine, &BTreeMap::new());
    for out in &commands {
        log.extend(out.iter().cloned());
    }
    (engine, commands, log)
}

/// Red/green for #3049: one interrupting recipient whose call-activity
/// teardown alone exceeds the byte budget. Without the split the recipient
/// goes alone in one command that still exceeds the budget; with it, the
/// called instance is torn down through chunked-cancel continuations and
/// every command stays within the budget, every recipient gets the signal
/// exactly once, the parents leave through the boundary, and replaying the
/// journal rebuilds the same state.
#[test]
fn an_oversized_recipient_teardown_is_split_across_commands() {
    const N: usize = 2;
    const CAP: usize = 4;
    const BUDGET: u64 = 8 * 1024;
    for (shape, def) in [
        ("boundary on the call activity", interrupted_call(false)),
        ("boundary on a sub-process", interrupted_call(true)),
        ("interrupting event sub-process", esp_interrupted_call()),
    ] {
        let (_, legacy, _) = drive_teardown(&def, N, BUDGET, CAP, false);
        assert!(
            legacy
                .iter()
                .any(|out| bytes_without_continuation(out) > BUDGET),
            "{shape}: one recipient's teardown alone must exceed the budget"
        );

        let (engine, commands, log) = drive_teardown(&def, N, BUDGET, CAP, true);
        assert!(commands.len() > N, "{shape}: split");
        for out in &commands {
            let bytes = bytes_without_continuation(out);
            assert!(
                bytes <= BUDGET,
                "{shape}: a command emitted {bytes} > budget {BUDGET}"
            );
        }
        let total: usize = commands.iter().map(|c| correlated(c)).sum();
        assert_eq!(total, N, "{shape}: exactly once each");
        // Every parent left through the boundary; every called instance was
        // terminated exactly once.
        let completed = log
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceCompleted { .. }))
            .count();
        assert_eq!(completed, N, "{shape}");
        let mut terminated: Vec<Key> = log
            .iter()
            .filter_map(|e| match e {
                Event::ProcessInstanceTerminated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .collect();
        let all = terminated.len();
        terminated.sort_unstable();
        terminated.dedup();
        assert_eq!(terminated.len(), all, "{shape}: once each");
        assert_eq!(all, N, "{shape}");
        assert!(engine.state().pending_fanouts.is_empty());
        assert!(engine
            .state()
            .user_tasks
            .values()
            .all(|t| t.state != crate::state::UserTaskState::Created));
        // Replay parity.
        let replayed = Engine::replay(log.iter().cloned());
        assert_eq!(replayed.state().instances, engine.state().instances);
        assert_eq!(replayed.state().user_tasks, engine.state().user_tasks);
        assert_eq!(
            replayed.state().pending_fanouts,
            engine.state().pending_fanouts
        );
    }
}

/// #3049: with the split enabled, a recipient whose teardown fits is
/// delivered exactly as before (one command, same records).
#[test]
fn a_fitting_recipient_teardown_is_unchanged_by_the_split() {
    let def = interrupted_call(false);
    let budget = crate::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND;
    let (_, off, _) = drive_teardown(&def, 3, budget, 10_000, false);
    let (_, on, _) = drive_teardown(&def, 3, budget, 10_000, true);
    assert_eq!(on, off);
}

/// The bytes of `out` excluding its trailing continuation record — the one a
/// chunk records last, for the next chunk (#3589). Continuations registered
/// mid-chunk (a call-activity teardown) are charged and stay counted.
fn bytes_without_trailing_continuation(out: &[Event]) -> u64 {
    match out.split_last() {
        Some((Event::FanoutContinuationRecorded { .. }, rest)) => measured_bytes(rest),
        _ => measured_bytes(out),
    }
}

/// Red/green for #3589 (gap 1): the teardown sizing measures what `emit`
/// actually journals — a durably activated job's terminal deadline and its
/// pending agent history settled with it, and the ended instance's active
/// agent cleanup — not the raw collector records.
#[test]
fn teardown_sizing_covers_emission_side_effects() {
    use crate::agent::{AgentHistoryCommitStatus, AgentHistoryRole};
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="agent-proc" isExecutable="true">
          <bpmn:startEvent id="start" />
          <bpmn:serviceTask id="agent">
            <bpmn:extensionElements>
              <zeebe:agentDefinition agentType="aiAgentTask" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="end" />
          <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="end" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let instance_key = engine
        .apply_command(Command::create_instance("agent-proc"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = register_job_backed_agent(&mut engine, "agent");
    engine.append_agent_history(
        agent.agent_instance_key,
        vec![
            history_turn(1, 1, AgentHistoryRole::User),
            history_turn(1, 2, AgentHistoryRole::Assistant),
        ],
    );
    // Attribute the turns to the agent's job, as a worker's job-backed
    // append does: they settle with the job.
    for records in engine
        .state
        .instances
        .get_mut(&instance_key)
        .unwrap()
        .agent_history
        .values_mut()
    {
        for record in records {
            record.job_key = agent.job_key;
        }
    }
    let job_key = agent.job_key;
    assert!(
        engine.job_terminal_deadline(job_key).is_some(),
        "a durable activation carries a terminal deadline"
    );
    let pending = stored_history(&engine, instance_key, agent.agent_instance_key)
        .iter()
        .filter(|r| r.job_key == job_key && r.commit_status == AgentHistoryCommitStatus::Pending)
        .count();
    assert!(pending > 0, "the job carries pending agent history");

    let raw: Vec<Event> = engine.descendant_teardown_iter(instance_key).collect();
    let sized = engine.call_teardown_bytes_capped(&[instance_key], u64::MAX);
    let mut log = Vec::new();
    for event in raw.clone() {
        engine.emit(&mut log, event);
    }
    let actual = journal_bytes(&log);
    assert!(
        journal_bytes(&raw) < actual,
        "the raw collector records undercount the emission"
    );
    assert!(
        sized >= actual,
        "sizing {sized} must cover the emitted {actual} bytes"
    );
}

/// #3589 (gap 2): a sub-process holding `CALLS` live call activities.
fn many_calls() -> ProcessDefinition {
    const CALLS: usize = 40;
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .end_event("end")
        .end_event("after")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("sub_end")
        .connect("start", "sub")
        .connect("sub", "end")
        .connect("sub_start", "fork")
        .connect("join", "sub_end")
        .contained_in("sub_start", "sub")
        .contained_in("fork", "sub")
        .contained_in("join", "sub")
        .contained_in("sub_end", "sub");
    for i in 0..CALLS {
        let c = format!("call{i}");
        b = b
            .call_activity(c.clone(), "child")
            .connect("fork", c.clone())
            .connect(c.clone(), "join")
            .contained_in(c, "sub");
    }
    b.signal_boundary_event("sig", "sub", "all-clear")
        .connect("sig", "after")
        .build()
        .unwrap()
}

/// Red/green for #3589 (gap 2): registering the teardown continuations of a
/// recipient with many live calls is itself bounded by the byte budget and
/// spread across commands, with durable progress.
#[test]
fn teardown_registration_is_bounded() {
    const BUDGET: u64 = 8 * 1024;
    let def = many_calls();
    let mut engine = Engine::new();
    engine.set_fanout_cap(10_000);
    engine.set_fanout_byte_budget(BUDGET);
    engine.set_fanout_teardown_continuations(true);
    let mut log = Vec::new();
    log.extend(
        engine
            .apply_command(Command::DeployProcess(child()))
            .unwrap(),
    );
    log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    let commands = drive_rounds(&mut engine, &BTreeMap::new());
    for out in &commands {
        log.extend(out.iter().cloned());
        let bytes = bytes_without_trailing_continuation(out);
        // A registering command is bounded; the recipient's own trigger
        // (tearing down its scope's elements) goes alone, as any recipient.
        let registers = out
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceTerminating { .. }));
        assert!(
            !registers || bytes <= BUDGET,
            "a registering command emitted {bytes} > budget {BUDGET}"
        );
    }
    let registering = commands
        .iter()
        .filter(|out| {
            out.iter()
                .any(|e| matches!(e, Event::ProcessInstanceTerminating { .. }))
        })
        .count();
    assert!(registering > 1, "registration spans commands");
    let total: usize = commands.iter().map(|c| correlated(c)).sum();
    assert_eq!(total, 1);
    assert!(log
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCompleted { .. })));
    assert!(engine.state().pending_fanouts.is_empty());
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state().instances, engine.state().instances);
}

/// Red/green for #3589 (gap 3): a called instance whose user tasks carry
/// `canceling` listeners is discarded outright by its forced teardown, as
/// when the teardown fits one command — no listener job starts, so the
/// broadcast never waits on a worker.
#[test]
fn forced_teardown_starts_no_canceling_listeners() {
    const BUDGET: u64 = 8 * 1024;
    let mut b = ProcessBuilder::new("wide-child")
        .start_event("cs")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("ce")
        .connect("cs", "fork")
        .connect("join", "ce");
    for i in 0..WIDE {
        let t = format!("ct{i}");
        b = b
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t.clone(), "join")
            .with_task_listeners(t, vec![tl(TaskListenerEventType::Canceling, "onCancel")]);
    }
    let listening_child = b.build().unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(10_000);
    engine.set_fanout_byte_budget(BUDGET);
    engine.set_fanout_teardown_continuations(true);
    engine
        .apply_command(Command::DeployProcess(listening_child))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(interrupted_call(false)))
        .unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "await-signal",
            BTreeMap::new(),
        ))
        .unwrap();
    let commands = drive(&mut engine, &BTreeMap::new());
    assert!(commands.len() > 1, "split");
    assert!(engine.state().pending_fanouts.is_empty());
    assert!(
        engine
            .state()
            .jobs
            .values()
            .all(|j| j.job_type != "onCancel"),
        "no canceling listener job was created"
    );
    assert!(commands
        .iter()
        .flatten()
        .any(|e| matches!(e, Event::ProcessInstanceCompleted { .. })));
    assert!(engine
        .state()
        .user_tasks
        .values()
        .all(|t| t.state != crate::state::UserTaskState::Created));
    // #3558: the first forced continuation record is immediately preceded
    // by its replay fence (the variant a pre-#3049 replay rejects), written
    // once: the state latches, so later records need none.
    let events: Vec<&Event> = commands.iter().flatten().collect();
    let first_forced = events.iter().position(|e| {
        matches!(e, Event::FanoutContinuationRecorded { continuation, .. }
            if continuation.is_forced_teardown())
    });
    let forced_records = events
        .iter()
        .filter(|e| {
            matches!(e, Event::FanoutContinuationRecorded { continuation, .. }
                if continuation.is_forced_teardown())
        })
        .count();
    let fences: Vec<usize> = events
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e, Event::FanoutTeardownForced { .. }))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        Some(fences.clone()),
        first_forced.map(|i| vec![i.saturating_sub(1)]),
        "exactly one fence, right before the first forced record"
    );
    assert!(forced_records > 0, "the teardown was forced and chunked");
    assert!(engine.state().fanout_teardown_latched);
}

/// Red/green for #3589 (gap 4): teardown chunks are bounded in bytes even
/// when the record cap exceeds the called instance's resource count.
#[test]
fn teardown_chunks_are_byte_bounded_past_the_record_cap() {
    const BUDGET: u64 = 8 * 1024;
    let def = interrupted_call(false);
    let (engine, commands, _) = drive_teardown(&def, 2, BUDGET, 10_000, true);
    for out in &commands {
        let bytes = bytes_without_continuation(out);
        assert!(
            bytes <= BUDGET,
            "a command emitted {bytes} > budget {BUDGET}"
        );
    }
    let total: usize = commands.iter().map(|c| correlated(c)).sum();
    assert_eq!(total, 2);
    assert!(engine.state().pending_fanouts.is_empty());
}

/// #3589: a one-task instance with an active agent and no pending history.
fn active_agent_instance(engine: &mut Engine) -> (Key, crate::agent::AgentInstance) {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="agent-proc" isExecutable="true">
          <bpmn:startEvent id="start" />
          <bpmn:serviceTask id="agent">
            <bpmn:extensionElements>
              <zeebe:agentDefinition agentType="aiAgentTask" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="end" />
          <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="end" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let instance_key = engine
        .apply_command(Command::create_instance("agent-proc"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = register_job_backed_agent(engine, "agent");
    (instance_key, agent)
}

/// Red/green for #3589: an ended instance's agent cleanup is sized in the
/// form it is emitted — completed, both timestamps stamped with a later
/// clock — not as the stored active agent.
#[test]
fn agent_cleanup_sizing_covers_the_completed_form() {
    let mut engine = Engine::new();
    let (instance_key, agent) = active_agent_instance(&mut engine);
    assert_eq!(agent.completed_at, 0);
    engine.now = u64::MAX / 2;
    let terminated = Event::ProcessInstanceTerminated {
        instance_key,
        terminated_at: 0,
    };
    let sized = engine.emission_bytes(&terminated);
    let mut log = Vec::new();
    engine.emit(&mut log, terminated);
    assert!(log
        .iter()
        .any(|e| matches!(e, Event::AgentInstanceCompleted { .. })));
    let actual = journal_bytes(&log);
    assert!(
        sized >= actual,
        "sizing {sized} must cover the emitted {actual} bytes"
    );
}

/// Red/green for #3589: a forced chunked cancel admits its finalization
/// (continuation cleared, instance terminated with its agent cleanup) only
/// when it fits the chunk's byte budget; otherwise the next chunk finishes.
#[test]
fn forced_cancel_finalization_is_byte_bounded() {
    let mut engine = Engine::new();
    let (instance_key, _) = active_agent_instance(&mut engine);
    engine.now = u64::MAX / 2;
    let records: Vec<Event> = engine
        .descendant_teardown_iter(instance_key)
        .filter(|e| !matches!(e, Event::ProcessInstanceTerminated { .. }))
        .collect();
    let discard: u64 = records.iter().map(|e| engine.emission_bytes(e)).sum();
    let finalization = engine.emission_bytes(&Event::FanoutContinuationCleared {
        partition: engine.partition_id,
        key: instance_key,
    }) + engine.emission_bytes(&Event::ProcessInstanceTerminated {
        instance_key,
        terminated_at: 0,
    });
    // Each part fits a chunk alone; both together do not.
    let budget = discard.max(finalization);
    engine.set_fanout_byte_budget(budget);
    engine.set_fanout_teardown_continuations(true);
    let mut log = Vec::new();
    engine.emit(&mut log, Event::ProcessInstanceTerminating { instance_key });
    engine.emit(
        &mut log,
        Event::FanoutContinuationRecorded {
            partition: engine.partition_id,
            key: instance_key,
            continuation: crate::state::FanoutContinuation::CancelInstance {
                instance_key,
                operation_reference: None,
                forced: true,
            },
        },
    );
    let mut commands = Vec::new();
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        commands.push(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
        assert!(commands.len() < 10, "the chain terminates");
    }
    assert!(
        commands.len() >= 2,
        "finalization deferred to a fresh chunk"
    );
    for out in &commands {
        let bytes = bytes_without_trailing_continuation(out);
        assert!(
            bytes <= budget,
            "a command emitted {bytes} > budget {budget}"
        );
    }
    assert!(commands
        .last()
        .unwrap()
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceTerminated { .. })));
}

/// Red/green for #3589 (review r4974804104): the INITIAL chunk of a
/// byte-bounded chunked cancel counts the `ProcessInstanceTerminating` it
/// already logged, so no command exceeds a budget that fits that record plus a
/// teardown record — swept over budgets around the record sizes.
#[test]
fn initial_cancel_chunk_counts_the_terminating_record() {
    // Every budget here exceeds the terminating record plus any one
    // teardown record's output, so the first-record progress exception
    // never applies and every command must fit.
    for budget in (1024u64..4 * 1024).step_by(37) {
        let mut engine = Engine::new();
        // Below the tree's record count, so the cancel is chunked.
        engine.set_fanout_cap(20);
        engine.set_fanout_byte_budget(budget);
        engine.set_fanout_teardown_continuations(true);
        engine
            .apply_command(Command::DeployProcess(wide_child()))
            .unwrap();
        let inst = create_instance_key(&mut engine, "wide-child");
        let mut commands = vec![engine
            .apply_command(Command::CancelInstance {
                instance_key: inst,
                terminate_suspended: false,
            })
            .unwrap()];
        while let Some(key) = engine.pending_fanout_keys().first().copied() {
            commands.push(
                engine
                    .apply_command(Command::ContinueFanout { key })
                    .unwrap(),
            );
            assert!(commands.len() < 10_000, "the chain terminates");
        }
        for out in &commands {
            let kept: Vec<Event> = out
                .iter()
                .filter(|e| !matches!(e, Event::FanoutContinuationRecorded { .. }))
                .cloned()
                .collect();
            let bytes = measured_bytes(&kept);
            assert!(
                bytes <= budget,
                "budget {budget}: a command emitted {bytes} bytes"
            );
        }
        assert!(engine.state().pending_fanouts.is_empty());
    }
}

/// #3559: `WIDE` parallel user tasks forked inside a sub-process `sub`
/// (`in_sub`) or at the process root (`!in_sub`), so tearing the scope down
/// emits more than a small byte budget within ONE instance. With
/// `outside`, a sibling user task `outside` runs in parallel to the
/// sub-process, outside the interrupted scope.
fn wide_scope(in_sub: bool, outside: bool) -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("end")
        .end_event("after");
    for i in 0..WIDE {
        let t = format!("t{i}");
        b = b
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t.clone(), "join");
        if in_sub {
            b = b.contained_in(t, "sub");
        }
    }
    if in_sub {
        b = b
            .sub_process("sub", "sub_start")
            .start_event("sub_start")
            .end_event("sub_end")
            .connect("sub_start", "fork")
            .connect("join", "sub_end")
            .contained_in("sub_start", "sub")
            .contained_in("fork", "sub")
            .contained_in("join", "sub")
            .contained_in("sub_end", "sub")
            .signal_boundary_event("sig", "sub", "all-clear")
            .connect("sig", "after");
        if outside {
            b = b
                .parallel_gateway("top")
                .user_task("outside")
                .end_event("outside_end")
                .connect("start", "top")
                .connect("top", "sub")
                .connect("top", "outside")
                .connect("outside", "outside_end")
                .connect("sub", "end");
        } else {
            b = b.connect("start", "sub").connect("sub", "end");
        }
        b.build().unwrap()
    } else {
        b.connect("start", "fork")
            .connect("join", "end")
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
            .unwrap()
    }
}

/// Red/green for #3559: one interrupting recipient whose SAME-INSTANCE
/// subtree teardown alone exceeds the byte budget (a sub-process, or the
/// process root under an interrupting event sub-process, holding many
/// parallel user tasks). Without the split the recipient goes alone in one
/// command over budget; with it, a `ScopeTeardown` continuation tears the
/// subtree down in bounded chunks and then the trigger is delivered: every
/// command stays within the budget, each recipient is correlated exactly
/// once, each instance leaves through its handler, and replay rebuilds the
/// same state.
#[test]
fn an_oversized_same_instance_teardown_is_split_across_commands() {
    const N: usize = 2;
    const CAP: usize = 4;
    const BUDGET: u64 = 8 * 1024;
    for (shape, def) in [
        ("boundary on a wide sub-process", wide_scope(true, false)),
        (
            "interrupting event sub-process on a wide root",
            wide_scope(false, false),
        ),
    ] {
        let (_, legacy, _) = drive_teardown_with(&def, N, BUDGET, CAP, false, drive_rounds);
        assert!(
            legacy
                .iter()
                .any(|out| bytes_without_continuation(out) > BUDGET),
            "{shape}: one recipient's teardown alone must exceed the budget"
        );

        let (engine, commands, log) = drive_teardown_with(&def, N, BUDGET, CAP, true, drive_rounds);
        assert!(commands.len() > N, "{shape}: split");
        assert!(
            log.iter().any(|e| matches!(
                e,
                Event::FanoutContinuationRecorded {
                    continuation: crate::state::FanoutContinuation::ScopeTeardown { .. },
                    ..
                }
            )),
            "{shape}: a scope teardown continuation ran"
        );
        for out in &commands {
            let bytes = bytes_without_continuation(out);
            assert!(
                bytes <= BUDGET,
                "{shape}: a command emitted {bytes} > budget {BUDGET}"
            );
        }
        let total: usize = commands.iter().map(|c| correlated(c)).sum();
        assert_eq!(total, N, "{shape}: exactly once each");
        let completed = log
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceCompleted { .. }))
            .count();
        assert_eq!(completed, N, "{shape}");
        // Each user task was cancelled exactly once.
        let mut canceled: Vec<Key> = log
            .iter()
            .filter_map(|e| match e {
                Event::UserTaskCanceled { user_task_key, .. } => Some(*user_task_key),
                _ => None,
            })
            .collect();
        let all = canceled.len();
        canceled.sort_unstable();
        canceled.dedup();
        assert_eq!(canceled.len(), all, "{shape}: once each");
        assert_eq!(all, N * WIDE, "{shape}");
        assert!(engine.state().pending_fanouts.is_empty());
        assert!(engine
            .state()
            .instances
            .values()
            .all(|i| i.active.is_empty()));
        let replayed = Engine::replay(log.iter().cloned());
        assert_eq!(replayed.state().instances, engine.state().instances);
        assert_eq!(replayed.state().user_tasks, engine.state().user_tasks);
        assert_eq!(
            replayed.state().pending_fanouts,
            engine.state().pending_fanouts
        );
    }
}

/// A wide scope nested two containers deep (#3559 review): `outer` holds
/// `inner`, which holds [`WIDE`] parallel user tasks. With `boundary`, an
/// interrupting signal boundary on `outer`; otherwise an interrupting
/// signal event sub-process on the process root.
fn nested_scope(boundary: bool) -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .end_event("end")
        .sub_process("outer", "outer_start")
        .start_event("outer_start")
        .end_event("outer_end")
        .sub_process("inner", "inner_start")
        .start_event("inner_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("inner_end")
        .connect("start", "outer")
        .connect("outer", "end")
        .connect("outer_start", "inner")
        .connect("inner", "outer_end")
        .connect("inner_start", "fork")
        .connect("join", "inner_end")
        .contained_in("outer_start", "outer")
        .contained_in("outer_end", "outer")
        .contained_in("inner", "outer")
        .contained_in("inner_start", "inner")
        .contained_in("fork", "inner")
        .contained_in("join", "inner")
        .contained_in("inner_end", "inner");
    for i in 0..WIDE {
        let t = format!("t{i}");
        b = b
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t.clone(), "join")
            .contained_in(t, "inner");
    }
    if boundary {
        b = b
            .end_event("after")
            .signal_boundary_event("sig", "outer", "all-clear")
            .connect("sig", "after");
    } else {
        b = b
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
            .contained_in("esp_end", "esp");
    }
    b.build().unwrap()
}

/// #3559 review: a scope teardown split across commands keeps Zeebe's
/// parent-before-child lifecycle order over the COMBINED journal. Every
/// terminated element instance journals exactly one TERMINATING and one
/// TERMINATED; a container's TERMINATING precedes its first descendant's
/// (although the chunks terminate the innermost members first), and its
/// TERMINATED follows its last descendant's.
#[test]
fn a_chunked_scope_teardown_terminates_parents_before_children() {
    const BUDGET: u64 = 8 * 1024;
    for (shape, def) in [
        ("boundary on nested sub-processes", nested_scope(true)),
        (
            "event sub-process over nested sub-processes",
            nested_scope(false),
        ),
        ("boundary on a wide sub-process", wide_scope(true, false)),
    ] {
        let (_, commands, log) = drive_teardown_with(&def, 1, BUDGET, 4, true, drive_rounds);
        let chunked = commands
            .iter()
            .filter(|c| {
                c.iter()
                    .any(|e| matches!(e, Event::ElementTerminated { .. }))
            })
            .count();
        assert!(chunked > 1, "{shape}: the teardown spans several commands");
        let mut scope_of: BTreeMap<Key, Key> = BTreeMap::new();
        let mut terminating: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
        let mut terminated: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
        for (i, e) in log.iter().enumerate() {
            match e {
                Event::ElementActivating {
                    element_instance_key,
                    scope,
                    ..
                } => {
                    scope_of.insert(*element_instance_key, *scope);
                }
                Event::ElementTerminating {
                    element_instance_key,
                    ..
                } => terminating
                    .entry(*element_instance_key)
                    .or_default()
                    .push(i),
                Event::ElementTerminated {
                    element_instance_key,
                    ..
                } => terminated.entry(*element_instance_key).or_default().push(i),
                _ => {}
            }
        }
        assert!(!terminated.is_empty(), "{shape}");
        assert_eq!(
            terminating.keys().collect::<Vec<_>>(),
            terminated.keys().collect::<Vec<_>>(),
            "{shape}: each TERMINATING has its TERMINATED"
        );
        for (eik, at) in &terminating {
            assert_eq!(at.len(), 1, "{shape}: {eik} TERMINATING once");
            assert_eq!(terminated[eik].len(), 1, "{shape}: {eik} TERMINATED once");
            assert!(at[0] < terminated[eik][0], "{shape}: {eik}");
        }
        let mut nested = 0usize;
        for (child, at) in &terminating {
            let parent = scope_of.get(child).copied().unwrap_or(0);
            let Some(parent_at) = terminating.get(&parent) else {
                continue;
            };
            nested += 1;
            assert!(
                parent_at[0] < at[0],
                "{shape}: parent {parent} TERMINATING before child {child}"
            );
            assert!(
                terminated[child][0] < terminated[&parent][0],
                "{shape}: child {child} TERMINATED before parent {parent}"
            );
        }
        assert!(nested >= WIDE, "{shape}: the nesting was exercised");
    }
}

/// A wall-clock-sized command instant (#4906): thirteen digits on each record.
const CLOCK: u64 = 1_790_000_000_000;

/// [`drive_rounds`] with every command stamped at [`CLOCK`].
fn drive_rounds_at_clock(
    engine: &mut Engine,
    variables: &BTreeMap<String, Value>,
) -> Vec<Vec<Event>> {
    let mut commands = vec![engine
        .apply_command_at(broadcast(variables), CLOCK)
        .unwrap()];
    loop {
        let keys = engine.pending_fanout_keys();
        if keys.is_empty() {
            return commands;
        }
        for key in keys {
            commands.push(
                engine
                    .apply_command_at(Command::ContinueFanout { key }, CLOCK)
                    .unwrap(),
            );
        }
        assert!(commands.len() < 1_000, "the chain terminates");
    }
}

/// Red/green for #4906 (PR #4958 review): the instants `emit` stamps on the
/// lifecycle records count against a scope teardown's byte budget. Sweeps the
/// budget across more than one member's teardown, so some value sits right at
/// the edge where the unstamped records fit and the stamped ones do not.
#[test]
fn lifecycle_instants_count_against_the_scope_teardown_budget() {
    for (shape, def) in [
        ("boundary", wide_scope(true, false)),
        ("event sub-process", wide_scope(false, false)),
    ] {
        for budget in (8 * 1024..9 * 1024).step_by(8) {
            let (engine, commands, _) =
                drive_teardown_with(&def, 1, budget, 4, true, drive_rounds_at_clock);
            for out in &commands {
                let bytes = bytes_without_continuation(out);
                assert!(
                    bytes <= budget,
                    "{shape}: a command emitted {bytes} > budget {budget}"
                );
            }
            assert!(engine.state().pending_fanouts.is_empty(), "{shape}");
        }
    }
}

/// #4906 (PR #4958 review): both scope-teardown planners size what `emit`
/// journals once the lifecycle instants are recorded. Until a replicated
/// partition activates them they keep the previous release's sizing of the
/// raw records: it decides where a chunk ends, so replicas on both releases
/// must agree on it.
#[test]
fn scope_teardown_sizing_switches_with_the_lifecycle_instants_latch() {
    let def = ProcessBuilder::new("p")
        .start_event("start")
        .parallel_gateway("fork")
        // The oldest member is left to the trigger, so the chunk takes `work`.
        .service_task("reserved", "reserved")
        .service_task("work", "work")
        .end_event("end")
        .connect("start", "fork")
        .connect("fork", "work")
        .connect("fork", "reserved")
        .connect("reserved", "end")
        .connect("work", "end")
        .build()
        .unwrap();
    for (host, latched) in [(false, false), (false, true), (true, false)] {
        let mut engine = Engine::new();
        engine.set_element_lifecycle_instants(host);
        if latched {
            engine
                .state
                .activated_capabilities
                .insert(crate::ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY.into());
        }
        engine
            .apply_command_at(Command::DeployProcess(def.clone()), CLOCK)
            .unwrap();
        engine
            .apply_command_at(Command::create_instance("p"), CLOCK)
            .unwrap();
        // A durably activated job carries a terminal deadline, which `emit` adds too.
        let job = engine
            .activate_jobs_with_options("work", "w", 1, 1_000, CLOCK, lease_options())
            .remove(0);
        let members = [job.element_instance_key];
        let raw = engine.element_teardown_events(job.instance_key, &members, None);
        let whole = engine.scope_members_teardown_bytes(job.instance_key, &members);
        let target = ScopeTarget {
            instance_key: job.instance_key,
            scope_eik: 0,
            includes_scope: false,
        };
        let plan = ScopePlan::derive(&engine, target, &engine.scope_target_members(target));
        let prefix = engine.scope_teardown_prefix(&plan);
        assert_eq!(prefix.len(), 1);
        assert_eq!(prefix[0].1, raw, "the chunk takes the job's element");
        assert_eq!(prefix[0].0, whole, "both planners size alike");
        let mut log = Vec::new();
        for event in raw.clone() {
            engine.emit(&mut log, event);
        }
        assert!(journal_bytes(&raw) < journal_bytes(&log));
        let expected = if host || latched { &log } else { &raw };
        assert_eq!(
            whole,
            journal_bytes(expected),
            "host={host} latched={latched}"
        );
    }
}

/// #3559: with the split enabled, a same-instance teardown that fits is
/// delivered exactly as before (one command, same records).
#[test]
fn a_fitting_same_instance_teardown_is_unchanged_by_the_split() {
    for def in [wide_scope(true, false), wide_scope(false, false)] {
        let budget = crate::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND;
        let (_, off, _) = drive_teardown(&def, 3, budget, 10_000, false);
        let (_, on, _) = drive_teardown(&def, 3, budget, 10_000, true);
        assert_eq!(on, off);
    }
}

/// #3559: while a scope teardown is pending, the halted scope makes no
/// progress (commands against its elements are rejected, so it cannot
/// complete between chunks), while the rest of the instance does.
#[test]
fn a_halted_scope_rejects_its_elements_but_not_the_rest_of_the_instance() {
    const BUDGET: u64 = 8 * 1024;
    let def = wide_scope(true, true);
    let mut engine = Engine::new();
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(BUDGET);
    engine.set_fanout_teardown_continuations(true);
    let mut log = Vec::new();
    log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    log.extend(engine.apply_command(broadcast(&BTreeMap::new())).unwrap());
    assert!(engine
        .state()
        .pending_fanouts
        .values()
        .any(|c| matches!(c, crate::state::FanoutContinuation::ScopeTeardown { .. })));
    let task_of = |engine: &Engine, element: &str| {
        engine
            .state()
            .user_tasks
            .values()
            .find(|t| t.element_id == element && t.state == crate::state::UserTaskState::Created)
            .map(|t| t.key)
    };
    // Inside the halted scope: rejected as gone.
    let inside = task_of(&engine, "t0").unwrap();
    assert_eq!(
        engine.apply_command(Command::CompleteUserTask {
            user_task_key: inside,
            variables: BTreeMap::new(),
        }),
        Err(EngineError::UserTaskNotFound {
            user_task_key: inside
        })
    );
    // Outside it: completes as usual.
    let outside = task_of(&engine, "outside").unwrap();
    log.extend(
        engine
            .apply_command(Command::CompleteUserTask {
                user_task_key: outside,
                variables: BTreeMap::new(),
            })
            .unwrap(),
    );
    // Drive the chain to the end: the scope leaves through the boundary.
    let mut commands = Vec::new();
    continue_all(&mut engine, &mut commands);
    log.extend(commands.into_iter().flatten());
    assert_eq!(correlated(&log), 1);
    assert!(log
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCompleted { .. })));
    assert!(log.iter().all(|e| !matches!(
        e,
        Event::ElementCompleted { element_id, .. } if element_id == "sub"
    )));
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state().instances, engine.state().instances);
}

/// #3559 review: an interrupting boundary on a sub-process holding ONE
/// member whose own teardown exceeds the budget. The trigger must tear
/// that member down itself (emptying the scope first would let it
/// complete), so no continuation can take it: the recipient goes alone in
/// its chunk instead of the broadcast re-planning a chunked teardown that
/// never progresses.
#[test]
fn a_lone_oversized_scope_member_is_delivered_not_stalled() {
    let def = ProcessBuilder::new("await-signal")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .user_task("only")
        .end_event("sub_end")
        .connect("sub_start", "only")
        .connect("only", "sub_end")
        .contained_in("sub_start", "sub")
        .contained_in("only", "sub")
        .contained_in("sub_end", "sub")
        .signal_boundary_event("sig", "sub", "all-clear")
        .end_event("end")
        .end_event("after")
        .connect("start", "sub")
        .connect("sub", "end")
        .connect("sig", "after")
        .build()
        .unwrap();
    for split in [false, true] {
        let (engine, commands, log) = drive_teardown_with(&def, 2, 64, 4, split, drive_rounds);
        let total: usize = commands.iter().map(|c| correlated(c)).sum();
        assert_eq!(total, 2, "split={split}: each recipient correlated");
        assert!(engine.state().pending_fanouts.is_empty(), "split={split}");
        let completed = log
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceCompleted { .. }))
            .count();
        assert_eq!(completed, 2, "split={split}");
    }
}

/// #3559 review: a chunked boundary teardown that removes a NESTED
/// sub-process (`inner`, holding a completed compensable activity) before
/// the trigger must still drop the compensation state scoped to it: the
/// trigger's scope-wide cleanup only sees the scopes still in the tree.
#[test]
fn chunking_a_nested_scope_clears_its_compensation_state() {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("sub_end")
        .connect("sub_start", "fork")
        .connect("join", "sub_end")
        .sub_process("inner", "inner_start")
        .start_event("inner_start")
        .user_task("book")
        .compensation_boundary_event("comp", "book", "undo")
        .user_task("undo")
        .user_task("hold")
        .end_event("inner_end")
        .connect("inner_start", "book")
        .connect("book", "hold")
        .connect("hold", "inner_end")
        .connect("fork", "inner")
        .connect("inner", "join");
    for id in ["sub_start", "fork", "join", "sub_end", "inner"] {
        b = b.contained_in(id, "sub");
    }
    for id in ["inner_start", "book", "comp", "undo", "hold", "inner_end"] {
        b = b.contained_in(id, "inner");
    }
    for i in 0..WIDE {
        let t = format!("t{i}");
        b = b
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t.clone(), "join")
            .contained_in(t, "sub");
    }
    let def = b
        .signal_boundary_event("sig", "sub", "all-clear")
        .end_event("end")
        // The instance lives on past the boundary, so only the scoped
        // cleanup (not instance completion) can drop the state.
        .user_task("after")
        .connect("start", "sub")
        .connect("sub", "end")
        .connect("sig", "after")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(2 * 1024);
    engine.set_fanout_teardown_continuations(true);
    let mut log = engine.apply_command(Command::DeployProcess(def)).unwrap();
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    let book = engine
        .state()
        .user_tasks
        .iter()
        .find(|(_, t)| t.element_id == "book")
        .map(|(k, _)| *k)
        .unwrap();
    log.extend(
        engine
            .apply_command(Command::complete_user_task_with(book, BTreeMap::new()))
            .unwrap(),
    );
    assert!(engine
        .state()
        .instances
        .values()
        .any(|i| !i.compensable.is_empty()));
    let commands = drive_rounds(&mut engine, &BTreeMap::new());
    assert!(commands.len() > 1, "the teardown was chunked");
    for out in &commands {
        log.extend(out.iter().cloned());
    }
    assert_eq!(commands.iter().map(|c| correlated(c)).sum::<usize>(), 1);
    assert_eq!(engine.state().instances.len(), 1);
    for instance in engine.state().instances.values() {
        assert!(!instance.active.is_empty(), "still running at `after`");
        assert!(instance.compensable.is_empty(), "stale compensation");
        assert!(instance.compensation_waits.is_empty());
    }
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state().instances, engine.state().instances);
}

/// The pending scope-teardown continuations of `engine`, keyed.
/// The pending scope teardowns, without their announcement stages
/// (#3698: recorded at a minted key, not at the subscription's).
fn scope_teardown_keys(engine: &Engine) -> Vec<Key> {
    engine
        .state()
        .pending_fanouts
        .iter()
        .filter(|(k, c)| {
            matches!(c, crate::state::FanoutContinuation::ScopeTeardown { subscription_key, .. }
                if subscription_key == *k)
        })
        .map(|(k, _)| *k)
        .collect()
}

/// #3559 review: a scope teardown is reserved for the broadcast that
/// started it. Once its chunks have left only the reserved member, a NEW
/// same-name broadcast running before the original's continuation must not
/// take the trigger: the recipient is correlated exactly once, by the
/// original broadcast.
#[test]
fn a_scope_teardown_is_reserved_for_its_initiating_broadcast() {
    let def = wide_scope(false, false);
    let mut engine = Engine::new();
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(8 * 1024);
    engine.set_fanout_teardown_continuations(true);
    let mut log = engine.apply_command(Command::DeployProcess(def)).unwrap();
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    let signal = |key: Key| Command::BroadcastSignal {
        signal_name: "all-clear".into(),
        variables: BTreeMap::new(),
        signal_key: Some(key),
    };
    const FIRST: Key = 9_000_001;
    const SECOND: Key = 9_000_002;
    log.extend(engine.apply_command(signal(FIRST)).unwrap());
    let [teardown] = scope_teardown_keys(&engine)[..] else {
        panic!("one scope teardown pending");
    };
    // Run only the scope chunks until they cannot take anything more.
    loop {
        let out = engine
            .apply_command(Command::ContinueFanout { key: teardown })
            .unwrap();
        let progressed = !out.is_empty();
        log.extend(out);
        if !progressed {
            break;
        }
    }
    assert_eq!(correlated(&log), 0);
    // A second broadcast of the same name, before the first continues.
    log.extend(engine.apply_command(signal(SECOND)).unwrap());
    let mut commands = Vec::new();
    continue_all(&mut engine, &mut commands);
    log.extend(commands.into_iter().flatten());
    let correlations: Vec<Key> = log
        .iter()
        .filter_map(|e| match e {
            Event::SignalCorrelated { signal_key, .. } => Some(*signal_key),
            _ => None,
        })
        .collect();
    assert_eq!(correlations, vec![FIRST], "only the initiating broadcast");
    assert!(engine.state().pending_fanouts.is_empty());
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state().instances, engine.state().instances);
}

/// #3559 review: an interrupting event sub-process on a root whose every
/// member parks a live called instance. No member is chunkable, yet the
/// scope must still be halted while the called instances are torn down.
#[test]
fn a_scope_of_only_call_activities_is_halted_while_its_callees_tear_down() {
    let def = ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("fork")
        .call_activity("call1", "wide-child")
        .call_activity("call2", "wide-child")
        .end_event("e1")
        .end_event("e2")
        .connect("start", "fork")
        .connect("fork", "call1")
        .connect("fork", "call2")
        .connect("call1", "e1")
        .connect("call2", "e2")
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
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(8 * 1024);
    engine.set_fanout_teardown_continuations(true);
    let mut log = engine
        .apply_command(Command::DeployProcess(wide_child()))
        .unwrap();
    log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    log.extend(engine.apply_command(broadcast(&BTreeMap::new())).unwrap());
    assert_eq!(
        scope_teardown_keys(&engine).len(),
        1,
        "the root scope is halted while its callees tear down"
    );
    let mut commands = Vec::new();
    continue_all(&mut engine, &mut commands);
    log.extend(commands.into_iter().flatten());
    assert_eq!(correlated(&log), 1);
    assert!(engine.state().pending_fanouts.is_empty());
    let completed = log
        .iter()
        .filter(|e| matches!(e, Event::ProcessInstanceCompleted { .. }))
        .count();
    assert_eq!(completed, 1, "the parent leaves through its handler");
    // Parent before child (#3612 review): each call activity's
    // TERMINATING precedes its callee's, exactly once.
    let callees: Vec<(Key, Key, Key)> = log
        .iter()
        .filter_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => {
                engine.state().instances.get(instance_key).and_then(|i| {
                    Some((
                        i.parent_process_instance_key?,
                        i.parent_element_instance_key?,
                        *instance_key,
                    ))
                })
            }
            _ => None,
        })
        .collect();
    assert_eq!(callees.len(), 2, "both callees seen");
    for (parent, call, callee) in callees {
        let call_terminating: Vec<usize> = log
            .iter()
            .enumerate()
            .filter(|(_, e)| {
                matches!(e, Event::ElementTerminating { instance_key, element_instance_key, .. }
                    if *instance_key == parent && *element_instance_key == call)
            })
            .map(|(i, _)| i)
            .collect();
        let callee_terminating = log
            .iter()
            .position(|e| {
                matches!(e, Event::ProcessInstanceTerminating { instance_key } if *instance_key == callee)
            })
            .expect("callee terminated");
        assert_eq!(call_terminating.len(), 1, "one TERMINATING for {call}");
        assert!(
            call_terminating[0] < callee_terminating,
            "call activity {call} TERMINATING precedes its callee {callee}'s"
        );
    }
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(replayed.state().instances, engine.state().instances);
}

/// #3559 review: after migration merges two parked joins onto one target,
/// resetting one key drops the other. A chunked root teardown must reserve
/// the whole reset group, so the instance does not complete (disarming the
/// interrupting event sub-process) before the signal correlates.
#[test]
fn a_merged_parked_join_group_is_reserved_whole() {
    fn with_esp(b: ProcessBuilder) -> ProcessDefinition {
        b.event_sub_process(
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
        .unwrap()
    }
    let source = with_esp(
        ProcessBuilder::new("source")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("a", "ja")
            .service_task("b", "jb")
            .service_task("c", "jc")
            .service_task("d", "jd")
            .parallel_gateway("j1")
            .parallel_gateway("j2")
            .end_event("e1")
            .end_event("e2")
            .connect("start", "fork")
            .connect("fork", "a")
            .connect("fork", "b")
            .connect("fork", "c")
            .connect("fork", "d")
            .connect("a", "j1")
            .connect("b", "j1")
            .connect("c", "j2")
            .connect("d", "j2")
            .connect("j1", "e1")
            .connect("j2", "e2"),
    );
    let target = with_esp(
        ProcessBuilder::new("merged")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("a", "ja")
            .service_task("b", "jb")
            .service_task("c", "jc")
            .service_task("d", "jd")
            .parallel_gateway("j")
            .end_event("e1")
            .end_event("eb")
            .end_event("ed")
            .connect("start", "fork")
            .connect("fork", "a")
            .connect("fork", "b")
            .connect("fork", "c")
            .connect("fork", "d")
            .connect("a", "j")
            .connect("c", "j")
            .connect("b", "eb")
            .connect("d", "ed")
            .connect("j", "e1"),
    );
    let mut engine = Engine::new();
    deploy_for_migration(&mut engine, source);
    let target_key = deploy_for_migration(&mut engine, target);
    let inst = create_instance_key(&mut engine, "source");
    complete_one(&mut engine, "ja");
    complete_one(&mut engine, "jc");
    let mapping = ["a", "b", "c", "d"]
        .iter()
        .map(|s| (s.to_string(), s.to_string()))
        .chain([("j1".into(), "j".into()), ("j2".into(), "j".into())])
        .collect();
    engine
        .apply_command(Command::migrate_instance(inst, target_key, mapping))
        .unwrap();
    // `b` and `d` leave through their own ends: only the two parked keys
    // of the merged join are left in the root.
    complete_one(&mut engine, "jb");
    complete_one(&mut engine, "jd");
    assert_eq!(engine.instance(inst).unwrap().parked_joins.len(), 2);
    assert_eq!(engine.instance(inst).unwrap().active.len(), 2);
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(64);
    engine.set_fanout_teardown_continuations(true);
    let mut commands = drive_rounds(&mut engine, &BTreeMap::new());
    continue_all(&mut engine, &mut commands);
    let out: Vec<Event> = commands.into_iter().flatten().collect();
    assert_eq!(correlated(&out), 1, "the signal is not lost to completion");
    assert!(out.iter().any(|e| matches!(
        e,
        Event::ElementCompleted { element_id, .. } if element_id == "esp_end"
    )));
}

/// #3612 review (PRRT_kwDOS5PLLs7Gdi3S): a scope containing a call activity
/// whose whole teardown fits the budget is delivered in one command. The
/// same-instance scope bytes must not charge the callee's teardown a second
/// time on top of the call-activity teardown already counted.
#[test]
fn a_fitting_scope_with_a_call_activity_is_not_double_charged() {
    for (shape, def) in [
        ("boundary on the call activity", interrupted_call(false)),
        ("boundary on a sub-process", interrupted_call(true)),
        ("interrupting event sub-process", esp_interrupted_call()),
    ] {
        // Measure the one-command delivery under an unbounded budget.
        let (_, unbounded, _) = drive_teardown(&def, 1, u64::MAX / 4, 4, true);
        assert_eq!(unbounded.len(), 1, "{shape}: one command when unbounded");
        let bytes = bytes_without_continuation(&unbounded[0]);
        // Exactly that budget still fits it: no teardown continuation.
        let (engine, commands, log) = drive_teardown(&def, 1, bytes, 4, true);
        assert_eq!(
            commands.len(),
            1,
            "{shape}: a fitting teardown ({bytes} bytes) must not be chunked"
        );
        assert_eq!(correlated(&log), 1, "{shape}");
        assert!(engine.state().pending_fanouts.is_empty(), "{shape}");
    }
}

/// #3612 review (PRRT_kwDOS5PLLs7Gonkl): when the byte cap stops a scope
/// teardown before it registers every callee, the callees it has not
/// reached yet are still halted between chunks: their elements accept no
/// command and fire no trigger, and whole-instance commands are refused,
/// because the halt is inherited through the calling call activity.
#[test]
fn an_unregistered_callee_of_a_halted_scope_is_halted_between_chunks() {
    let def = ProcessBuilder::new("await-signal")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .parallel_gateway("fork")
        .call_activity("call1", "wide-child")
        .call_activity("call2", "wide-child")
        .end_event("e1")
        .end_event("e2")
        .end_event("end")
        .end_event("after")
        .connect("start", "sub")
        .connect("sub", "end")
        .connect("sub_start", "fork")
        .connect("fork", "call1")
        .connect("fork", "call2")
        .connect("call1", "e1")
        .connect("call2", "e2")
        .contained_in("sub_start", "sub")
        .contained_in("fork", "sub")
        .contained_in("call1", "sub")
        .contained_in("call2", "sub")
        .contained_in("e1", "sub")
        .contained_in("e2", "sub")
        .signal_boundary_event("sig", "sub", "all-clear")
        .connect("sig", "after")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(1);
    engine.set_fanout_byte_budget(2 * 1024);
    engine.set_fanout_teardown_continuations(true);
    engine
        .apply_command(Command::DeployProcess(wide_child()))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "await-signal",
            BTreeMap::new(),
        ))
        .unwrap();
    engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
    assert_eq!(scope_teardown_keys(&engine).len(), 1, "chunked");
    let callees: Vec<Key> = engine
        .state()
        .instances
        .iter()
        .filter(|(_, i)| i.parent_process_instance_key.is_some())
        .map(|(k, _)| *k)
        .collect();
    assert_eq!(callees.len(), 2);
    let unregistered: Vec<Key> = callees
        .iter()
        .copied()
        .filter(|k| !engine.cancel_is_pending(*k))
        .collect();
    assert!(
        !unregistered.is_empty(),
        "the cap leaves a callee unregistered (the interleaving under test)"
    );
    for callee in unregistered {
        assert!(engine.scope_teardown_pending_in(callee), "{callee}");
        let tasks: Vec<Key> = engine
            .state()
            .user_tasks
            .values()
            .filter(|t| t.instance_key == callee)
            .map(|t| t.element_instance_key)
            .collect();
        assert!(!tasks.is_empty());
        for eik in tasks {
            assert!(engine.element_is_halted(callee, eik), "{callee}/{eik}");
        }
    }
}

/// Many sibling containers (#3698): `outer` holds [`SIBLINGS`] parallel
/// sub-processes, each holding one user task. With `boundary`, an
/// interrupting signal boundary on `outer`; otherwise an interrupting
/// signal event sub-process on the process root.
const SIBLINGS: usize = 120;

fn sibling_containers(boundary: bool) -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .end_event("end")
        .sub_process("outer", "outer_start")
        .start_event("outer_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("outer_end")
        .connect("start", "outer")
        .connect("outer", "end")
        .connect("outer_start", "fork")
        .connect("join", "outer_end")
        .contained_in("outer_start", "outer")
        .contained_in("fork", "outer")
        .contained_in("join", "outer")
        .contained_in("outer_end", "outer");
    for i in 0..SIBLINGS {
        let (s, ss, se, t) = (
            format!("s{i}"),
            format!("s{i}_start"),
            format!("s{i}_end"),
            format!("s{i}_task"),
        );
        b = b
            .sub_process(s.clone(), ss.clone())
            .start_event(ss.clone())
            .user_task(t.clone())
            .end_event(se.clone())
            .connect(ss.clone(), t.clone())
            .connect(t.clone(), se.clone())
            .connect("fork", s.clone())
            .connect(s.clone(), "join")
            .contained_in(s, "outer")
            .contained_in(ss, format!("s{i}"))
            .contained_in(t, format!("s{i}"))
            .contained_in(se, format!("s{i}"));
    }
    if boundary {
        b = b
            .end_event("after")
            .signal_boundary_event("sig", "outer", "all-clear")
            .connect("sig", "after");
    } else {
        b = b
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
            .contained_in("esp_end", "esp");
    }
    b.build().unwrap()
}

/// Red/green for #3698: a scope with many sibling CONTAINERS (not only many
/// leaves). Their `ElementTerminating` announcements alone exceed the byte
/// budget, so they are staged across commands: every command, its
/// continuation records included, stays within the budget; each container
/// is announced exactly once and before its first descendant's
/// TERMINATING; every user task is cancelled once; replay rebuilds the
/// same state.
#[test]
fn many_sibling_containers_stage_their_announcements_within_the_budget() {
    const BUDGET: u64 = 8 * 1024;
    for (shape, def) in [
        (
            "boundary on many sibling sub-processes",
            sibling_containers(true),
        ),
        (
            "event sub-process over many sibling sub-processes",
            sibling_containers(false),
        ),
    ] {
        let (engine, commands, log) = drive_teardown_with(&def, 1, BUDGET, 4, true, drive_rounds);
        for out in &commands {
            // Only the signal chunk's own continuation (which carries the
            // broadcast payload to the next chunk) is outside the budget;
            // the scope teardown's records are charged.
            let kept: Vec<Event> = out
                .iter()
                .filter(|e| {
                    !matches!(
                        e,
                        Event::FanoutContinuationRecorded {
                            continuation: crate::state::FanoutContinuation::SignalBroadcast { .. },
                            ..
                        }
                    )
                })
                .cloned()
                .collect();
            let bytes = measured_bytes(&kept);
            assert!(
                bytes <= BUDGET,
                "{shape}: a command emitted {bytes} > budget {BUDGET} (metadata included)"
            );
        }
        let announcing = commands
            .iter()
            .filter(|c| {
                c.iter()
                    .any(|e| matches!(e, Event::ElementTerminating { .. }))
            })
            .count();
        assert!(announcing > 2, "{shape}: the announcements were staged");
        let mut scope_of: BTreeMap<Key, Key> = BTreeMap::new();
        let mut terminating: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
        let mut terminated: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
        for (i, e) in log.iter().enumerate() {
            match e {
                Event::ElementActivating {
                    element_instance_key,
                    scope,
                    ..
                } => {
                    scope_of.insert(*element_instance_key, *scope);
                }
                Event::ElementTerminating {
                    element_instance_key,
                    ..
                } => terminating
                    .entry(*element_instance_key)
                    .or_default()
                    .push(i),
                Event::ElementTerminated {
                    element_instance_key,
                    ..
                } => terminated.entry(*element_instance_key).or_default().push(i),
                _ => {}
            }
        }
        assert_eq!(
            terminating.keys().collect::<Vec<_>>(),
            terminated.keys().collect::<Vec<_>>(),
            "{shape}: each TERMINATING has its TERMINATED"
        );
        let mut nested = 0usize;
        for (child, at) in &terminating {
            assert_eq!(at.len(), 1, "{shape}: {child} TERMINATING once");
            assert_eq!(
                terminated[child].len(),
                1,
                "{shape}: {child} TERMINATED once"
            );
            let parent = scope_of.get(child).copied().unwrap_or(0);
            let Some(parent_at) = terminating.get(&parent) else {
                continue;
            };
            nested += 1;
            assert!(
                parent_at[0] < at[0],
                "{shape}: parent {parent} before {child}"
            );
            assert!(terminated[child][0] < terminated[&parent][0], "{shape}");
        }
        assert!(nested >= 2 * SIBLINGS, "{shape}: the nesting was exercised");
        let canceled = log
            .iter()
            .filter(|e| matches!(e, Event::UserTaskCanceled { .. }))
            .count();
        assert_eq!(canceled, SIBLINGS, "{shape}");
        assert_eq!(correlated(&log), 1, "{shape}");
        assert!(engine.state().pending_fanouts.is_empty(), "{shape}");
        let replayed = Engine::replay(log.iter().cloned());
        assert_eq!(replayed.state().instances, engine.state().instances);
        assert_eq!(
            replayed.state().pending_fanouts,
            engine.state().pending_fanouts
        );
    }
}

/// #4034 review: a live announcement stage does no work of its own, so the
/// host's tick must not propose a no-op `ContinueFanout` for it every
/// round; an orphaned stage (its teardown gone) is still listed so its
/// chunk clears it.
#[test]
fn live_announcement_stages_are_not_runnable_keys() {
    let mut engine = engine_with(&catch(), 0, 8 * 1024);
    let teardown =
        |key: Key, subscription_key: Key| crate::state::FanoutContinuation::ScopeTeardown {
            instance_key: 1,
            scope_element_instance_key: 2,
            subscription_key,
            signal_key: 0,
            operation_reference: None,
            announced: vec![key],
        };
    engine.state.pending_fanouts.insert(10, teardown(10, 10));
    engine.state.pending_fanouts.insert(11, teardown(11, 10));
    engine.state.pending_fanouts.insert(12, teardown(12, 99));
    assert_eq!(engine.pending_fanout_keys(), vec![10, 12]);
}

/// Drives the sibling-container teardown of [`sibling_containers`] with the
/// #3698 staged announcements on or off (as a replicated host sets them per
/// entry from the leader's mark).
fn drive_sibling_teardown(
    def: &ProcessDefinition,
    budget: u64,
    stages: bool,
) -> (Engine, Vec<Vec<Event>>, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(budget);
    engine.set_fanout_teardown_continuations(true);
    engine.set_scope_teardown_stages(stages);
    let mut log = Vec::new();
    log.extend(
        engine
            .apply_command(Command::DeployProcess(def.clone()))
            .unwrap(),
    );
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    let commands = drive_rounds(&mut engine, &BTreeMap::new());
    for out in &commands {
        log.extend(out.iter().cloned());
    }
    (engine, commands, log)
}

/// The `ElementTerminating` count of the first command that journals one.
fn first_announcing_command(commands: &[Vec<Event>]) -> usize {
    commands
        .iter()
        .map(|c| {
            c.iter()
                .filter(|e| matches!(e, Event::ElementTerminating { .. }))
                .count()
        })
        .find(|n| *n > 0)
        .unwrap_or(0)
}

/// #3698 (operator ruling on #4034): an entry without the leader's
/// `scope-teardown-stages-v1` mark keeps the previous release's emission —
/// the starting command announces every container at once, no announcement
/// stage is recorded and no replay fence is written — so a mixed-version
/// cluster applies it identically on old and new replicas. The partition
/// stays readable by a pre-#3698 build (no latch, pre-v15 snapshot).
#[test]
fn an_unmarked_entry_announces_every_container_at_once() {
    const BUDGET: u64 = 8 * 1024;
    for def in [sibling_containers(true), sibling_containers(false)] {
        let (engine, commands, log) = drive_sibling_teardown(&def, BUDGET, false);
        assert!(
            first_announcing_command(&commands) > SIBLINGS,
            "every sibling container is announced by the starting command"
        );
        assert!(
            !log.iter()
                .any(|e| matches!(e, Event::ScopeTeardownStaged { .. })),
            "no replay fence on the legacy path"
        );
        let staged_record = log.iter().any(|e| {
            matches!(
                e,
                Event::FanoutContinuationRecorded {
                    key,
                    continuation: crate::state::FanoutContinuation::ScopeTeardown {
                        subscription_key,
                        ..
                    },
                    ..
                } if key != subscription_key
            )
        });
        assert!(!staged_record, "no announcement stage on the legacy path");
        assert!(!engine.scope_teardown_stages_required());
        assert!(
            engine.state().snapshot_format_version()
                < crate::PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION
        );
        let canceled = log
            .iter()
            .filter(|e| matches!(e, Event::UserTaskCanceled { .. }))
            .count();
        assert_eq!(canceled, SIBLINGS);
        assert!(engine.state().pending_fanouts.is_empty());
    }
}

/// #3698: a marked entry stages the announcements and journals the
/// `ScopeTeardownStaged` replay fence exactly once, before the first staged
/// record; it latches the partition (peer requirement, v15 snapshot), and
/// replay rebuilds the latch.
#[test]
fn a_staged_teardown_journals_its_replay_fence_once() {
    const BUDGET: u64 = 8 * 1024;
    let (engine, commands, log) = drive_sibling_teardown(&sibling_containers(true), BUDGET, true);
    assert!(first_announcing_command(&commands) <= SIBLINGS);
    let fences: Vec<usize> = log
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e, Event::ScopeTeardownStaged { .. }))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(fences.len(), 1, "one fence per partition");
    let first_record = log
        .iter()
        .position(|e| {
            matches!(
                e,
                Event::FanoutContinuationRecorded {
                    continuation: crate::state::FanoutContinuation::ScopeTeardown { .. },
                    ..
                }
            )
        })
        .unwrap();
    assert!(
        fences[0] < first_record,
        "the fence precedes the first record"
    );
    assert!(engine.scope_teardown_stages_required());
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION
    );
    let replayed = Engine::replay(log.iter().cloned());
    assert!(replayed.scope_teardown_stages_required());
}

/// #4034 review: a staged teardown started under a marked entry keeps its
/// staged semantics when a later `ContinueFanout` arrives unmarked (an
/// unreachable peer closed the capability gate): every outstanding
/// container is still announced before any member is terminated.
#[test]
fn an_unmarked_resume_keeps_a_staged_teardown_staged() {
    const BUDGET: u64 = 8 * 1024;
    for def in [sibling_containers(true), sibling_containers(false)] {
        let mut engine = Engine::new();
        engine.set_fanout_cap(4);
        engine.set_fanout_byte_budget(BUDGET);
        engine.set_fanout_teardown_continuations(true);
        engine.set_scope_teardown_stages(true);
        let mut log = Vec::new();
        log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
        log.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "await-signal",
                    BTreeMap::new(),
                ))
                .unwrap(),
        );
        let first = engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
        assert!(first_announcing_command(std::slice::from_ref(&first)) <= SIBLINGS);
        log.extend(first);
        engine.set_scope_teardown_stages(false);
        let mut commands = Vec::new();
        continue_all(&mut engine, &mut commands);
        for out in &commands {
            log.extend(out.iter().cloned());
        }
        let first_cancel = log
            .iter()
            .position(|e| matches!(e, Event::UserTaskCanceled { .. }))
            .unwrap();
        let announced_before = log[..first_cancel]
            .iter()
            .filter(|e| matches!(e, Event::ElementTerminating { .. }))
            .count();
        assert!(
            announced_before >= SIBLINGS,
            "every container is announced before a member is terminated ({announced_before})"
        );
        assert!(engine.state().pending_fanouts.is_empty());
        for out in &commands {
            assert!(bytes_without_continuation(out) <= 2 * BUDGET);
        }
    }
}

/// #4034 review: a chunk whose earlier recipients nearly exhaust its byte
/// budget does not start a staged scope teardown whose fixed metadata (the
/// continuation record and the replay fence) no longer fits: the oversized
/// recipient is deferred, first in a fresh chunk, so the chunk stays within
/// its budget and the teardown still completes.
#[test]
fn teardown_metadata_is_admitted_against_what_the_chunk_has_left() {
    let small = ProcessBuilder::new("small")
        .start_event("start")
        .user_task("work")
        .end_event("end")
        .end_event("after")
        .connect("start", "work")
        .connect("work", "end")
        .connect("sig", "after")
        .signal_boundary_event("sig", "work", "all-clear")
        .build()
        .unwrap();
    let mut overshoots = Vec::new();
    for smalls in 1..=3usize {
        for budget in (2048u64..6144).step_by(128) {
            let mut engine = Engine::new();
            engine.set_fanout_cap(64);
            engine.set_fanout_byte_budget(budget);
            engine.set_fanout_teardown_continuations(true);
            engine.set_scope_teardown_stages(true);
            engine
                .apply_command(Command::DeployProcess(small.clone()))
                .unwrap();
            engine
                .apply_command(Command::DeployProcess(sibling_containers(true)))
                .unwrap();
            for _ in 0..smalls {
                engine
                    .apply_command(Command::create_instance_with("small", BTreeMap::new()))
                    .unwrap();
            }
            engine
                .apply_command(Command::create_instance_with(
                    "await-signal",
                    BTreeMap::new(),
                ))
                .unwrap();
            let commands = drive_rounds(&mut engine, &BTreeMap::new());
            for out in &commands {
                let delivered = correlated(out) > 0;
                let starts = out.iter().any(|e| {
                    matches!(e, Event::ScopeTeardownStaged { .. })
                        || matches!(
                            e,
                            Event::FanoutContinuationRecorded {
                                continuation: crate::state::FanoutContinuation::ScopeTeardown { .. },
                                ..
                            }
                        )
                });
                // The broadcast's own continuation record carries it to the
                // next chunk and is exempt, as everywhere else.
                let charged: Vec<Event> =
                    out.iter()
                        .filter(|e| {
                            !matches!(
                                e,
                                Event::FanoutContinuationRecorded {
                                    continuation:
                                        crate::state::FanoutContinuation::SignalBroadcast { .. },
                                    ..
                                }
                            )
                        })
                        .cloned()
                        .collect();
                if delivered && starts && journal_bytes(&charged) > budget {
                    overshoots.push((smalls, budget, journal_bytes(&charged)));
                }
            }
            assert!(engine.state().pending_fanouts.is_empty());
            assert_eq!(correlated(&commands.concat()), smalls + 1);
        }
    }
    assert!(overshoots.is_empty(), "{overshoots:?}");
}

/// Applies the host-side fan-out knobs (which a restored engine must be
/// re-given, as a host does after loading a snapshot).
fn configure_sibling_engine(engine: &mut Engine, budget: u64, stages: bool) {
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(budget);
    engine.set_fanout_teardown_continuations(true);
    engine.set_scope_teardown_stages(stages);
}

/// Drives the same command sequence as [`drive_sibling_teardown`] (the
/// broadcast, then tick rounds over every pending key), but after `cut`
/// commands round-trips the engine through a serialized snapshot into a
/// fresh engine configured with `resume_stages`, and finishes there.
/// Returns the final engine, the snapshot's format version, whether the
/// cut fell inside a staged teardown, and the combined journal.
fn drive_sibling_teardown_with_restore(
    def: &ProcessDefinition,
    budget: u64,
    cut: usize,
    resume_stages: bool,
) -> (Engine, Option<(u32, bool)>, Vec<Event>) {
    let mut engine = Engine::new();
    configure_sibling_engine(&mut engine, budget, true);
    let mut log = Vec::new();
    log.extend(
        engine
            .apply_command(Command::DeployProcess(def.clone()))
            .unwrap(),
    );
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    let mut applied = 0usize;
    let mut restored = None;
    let mut step = |engine: &mut Engine, cmd: Command, log: &mut Vec<Event>| {
        log.extend(engine.apply_command(cmd).unwrap());
        applied += 1;
        if applied == cut {
            let mid_stage = engine.state().pending_fanouts.iter().any(|(k, c)| {
                matches!(
                    c,
                    crate::state::FanoutContinuation::ScopeTeardown { subscription_key, .. }
                        if k != subscription_key
                )
            });
            let version = engine.state().snapshot_format_version();
            let bytes = serde_json::to_vec(&engine.snapshot()).unwrap();
            let snapshot: crate::EngineSnapshot = serde_json::from_slice(&bytes).unwrap();
            let mut fresh = Engine::from_snapshot(snapshot);
            configure_sibling_engine(&mut fresh, budget, resume_stages);
            *engine = fresh;
            restored = Some((version, mid_stage));
        }
    };
    step(&mut engine, broadcast(&BTreeMap::new()), &mut log);
    let mut rounds = 0usize;
    loop {
        let keys = engine.pending_fanout_keys();
        if keys.is_empty() {
            break;
        }
        for key in keys {
            step(&mut engine, Command::ContinueFanout { key }, &mut log);
        }
        rounds += 1;
        assert!(rounds < 1_000, "the chain terminates");
    }
    (engine, restored, log)
}

/// Asserts the #3698 teardown invariants over a whole journal: every
/// container announced once and before its descendants, every TERMINATING
/// matched by one TERMINATED, every user task cancelled once.
fn assert_sibling_teardown_journal(shape: &str, log: &[Event]) {
    let mut scope_of: BTreeMap<Key, Key> = BTreeMap::new();
    let mut terminating: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
    let mut terminated: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
    for (i, e) in log.iter().enumerate() {
        match e {
            Event::ElementActivating {
                element_instance_key,
                scope,
                ..
            } => {
                scope_of.insert(*element_instance_key, *scope);
            }
            Event::ElementTerminating {
                element_instance_key,
                ..
            } => terminating
                .entry(*element_instance_key)
                .or_default()
                .push(i),
            Event::ElementTerminated {
                element_instance_key,
                ..
            } => terminated.entry(*element_instance_key).or_default().push(i),
            _ => {}
        }
    }
    assert_eq!(
        terminating.keys().collect::<Vec<_>>(),
        terminated.keys().collect::<Vec<_>>(),
        "{shape}"
    );
    for (child, at) in &terminating {
        assert_eq!(at.len(), 1, "{shape}: {child} TERMINATING once");
        assert_eq!(
            terminated[child].len(),
            1,
            "{shape}: {child} TERMINATED once"
        );
        let parent = scope_of.get(child).copied().unwrap_or(0);
        if let Some(parent_at) = terminating.get(&parent) {
            assert!(
                parent_at[0] < at[0],
                "{shape}: parent {parent} before {child}"
            );
        }
    }
    let canceled = log
        .iter()
        .filter(|e| matches!(e, Event::UserTaskCanceled { .. }))
        .count();
    assert_eq!(canceled, SIBLINGS, "{shape}");
    assert_eq!(correlated(log), 1, "{shape}");
}

/// #4034 closer look (durability): an engine snapshotted in the middle of a
/// staged scope teardown — some containers announced, announcement stages
/// outstanding — and restored into a fresh engine finishes the teardown
/// exactly like an uninterrupted run: the same journal, the same state, and
/// `Engine::replay` of the combined journal agrees. Every cut point of the
/// command sequence is exercised; the snapshot is written at the current
/// format (a pre-#3698 build refuses it).
///
/// Rolling upgrade: the resumed node is restored with the
/// `scope-teardown-stages-v1` capability both on and OFF (a mixed-version
/// cluster closes the gate, so later entries are unmarked). An old-version
/// node cannot take the staged entry over: the snapshot's format exceeds
/// [`crate::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION`] (it refuses
/// it as `FormatMismatch`) and the journal carries the
/// [`Event::ScopeTeardownStaged`] fence it cannot decode; a new node finishes
/// it staged, identically, whatever the capability gate says.
#[test]
fn a_staged_teardown_resumes_identically_after_snapshot_restore() {
    const BUDGET: u64 = 8 * 1024;
    for (shape, def) in [
        ("boundary", sibling_containers(true)),
        ("event sub-process", sibling_containers(false)),
    ] {
        let (base, commands, base_log) = drive_sibling_teardown(&def, BUDGET, true);
        let mut mid_stage_cuts = 0usize;
        for cut in 1..commands.len() {
            for resume_stages in [true, false] {
                let ctx = format!("{shape}, cut {cut}, resume stages {resume_stages}");
                let (engine, restored, log) =
                    drive_sibling_teardown_with_restore(&def, BUDGET, cut, resume_stages);
                let (version, mid_stage) = restored.expect("the cut is reached");
                if mid_stage {
                    mid_stage_cuts += 1;
                    assert_eq!(
                        version,
                        crate::PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION,
                        "{ctx}"
                    );
                    assert!(
                        version > crate::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION,
                        "{ctx}: an old-version node refuses the snapshot"
                    );
                    assert!(
                        log.iter()
                            .any(|e| matches!(e, Event::ScopeTeardownStaged { .. })),
                        "{ctx}: the journal carries the replay fence"
                    );
                }
                assert_eq!(log, base_log, "{ctx}: the same event stream");
                assert_sibling_teardown_journal(&ctx, &log);
                assert!(engine.state().pending_fanouts.is_empty(), "{ctx}");
                assert_eq!(engine.state().instances, base.state().instances, "{ctx}");
                assert!(engine.scope_teardown_stages_required(), "{ctx}");
                let replayed = Engine::replay(log.iter().cloned());
                assert_eq!(
                    replayed.state().instances,
                    engine.state().instances,
                    "{ctx}"
                );
                assert_eq!(
                    replayed.state().pending_fanouts,
                    engine.state().pending_fanouts
                );
            }
        }
        assert!(
            mid_stage_cuts >= 2,
            "{shape}: cuts fell inside the staged announcements ({mid_stage_cuts})"
        );
    }
}

/// Drives [`drive_sibling_teardown`]'s staged teardown with the #4055
/// incremental stage cleanup activated (or not) through the generic latch
/// before the instance is created.
fn drive_sibling_teardown_cleanup(
    def: &ProcessDefinition,
    budget: u64,
    incremental: bool,
) -> (Engine, Vec<Vec<Event>>, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_fanout_cap(4);
    engine.set_fanout_byte_budget(budget);
    engine.set_fanout_teardown_continuations(true);
    engine.set_scope_teardown_stages(true);
    // As a replicated host: only the latch switches the cleanup on.
    engine.set_scope_teardown_stage_cleanup(false);
    let mut log = Vec::new();
    if incremental {
        engine.set_capability_activation_envelope(vec![
            crate::SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY.into(),
        ]);
    }
    log.extend(
        engine
            .apply_command(Command::DeployProcess(def.clone()))
            .unwrap(),
    );
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap(),
    );
    let commands = drive_rounds(&mut engine, &BTreeMap::new());
    for out in &commands {
        log.extend(out.iter().cloned());
    }
    (engine, commands, log)
}

fn stage_clears(out: &[Event]) -> usize {
    out.iter()
        .filter(|e| matches!(e, Event::FanoutContinuationCleared { .. }))
        .count()
}

/// The announcement-stage keys (#3698) recorded anywhere in `log`.
fn stage_keys(log: &[Event]) -> BTreeSet<Key> {
    log.iter()
        .filter_map(|e| match e {
            Event::FanoutContinuationRecorded {
                key,
                continuation:
                    crate::state::FanoutContinuation::ScopeTeardown {
                        subscription_key, ..
                    },
                ..
            } if key != subscription_key => Some(*key),
            _ => None,
        })
        .collect()
}

/// The `FanoutContinuationCleared` records of `out` that clear a stage.
fn stage_clear_events(out: &[Event], stages: &BTreeSet<Key>) -> Vec<Event> {
    out.iter()
        .filter(
            |e| matches!(e, Event::FanoutContinuationCleared { key, .. } if stages.contains(key)),
        )
        .cloned()
        .collect()
}

/// Red/green for #4055: a teardown that accumulated many announcement
/// stages finalizes with every command within the byte budget. Without the
/// capability the finalizing command clears every stage at once and
/// overshoots; with it the teardown's own chunks clear the spent stages in
/// byte-admitted batches before the trigger is delivered. The journal keeps the #3698 invariants
/// and replays to the same state.
#[test]
fn many_teardown_stages_are_cleared_within_the_budget() {
    const BUDGET: u64 = 1024;
    for def in [sibling_containers(true), sibling_containers(false)] {
        let (legacy_engine, legacy, log) = drive_sibling_teardown_cleanup(&def, BUDGET, false);
        assert!(legacy_engine.state().pending_fanouts.is_empty());
        let stages = stage_keys(&log);
        assert!(
            stages.len() > 20,
            "many stages accumulated ({})",
            stages.len()
        );
        assert!(
            legacy.iter().any(|c| {
                let clears = stage_clear_events(c, &stages);
                measured_bytes(&clears) > BUDGET && clears.len() == stages.len()
            }),
            "the legacy finalization clears every stage at once, past the budget"
        );

        let (engine, commands, log) = drive_sibling_teardown_cleanup(&def, BUDGET, true);
        assert!(engine.capability_activated(crate::SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY));
        let stages = stage_keys(&log);
        assert!(
            stages.len() > 20,
            "many stages accumulated ({})",
            stages.len()
        );
        let mut clearing = 0usize;
        let mut delivered = false;
        for out in &commands {
            assert!(!delivered || stage_clear_events(out, &stages).is_empty());
            if correlated(out) > 0 {
                // The delivering command clears only the stages announcing
                // what the trigger itself terminates: the scope and the
                // reserved member.
                delivered = true;
                assert!(stage_clear_events(out, &stages).len() <= 2);
                continue;
            }
            let clears = stage_clear_events(out, &stages);
            if clears.is_empty() {
                continue;
            }
            clearing += 1;
            assert_eq!(clears.len(), out.len(), "a stage chunk only clears stages");
            let bytes = measured_bytes(out);
            assert!(
                bytes <= BUDGET || clears.len() == 1,
                "a stage chunk emitted {bytes} > {BUDGET}"
            );
        }
        assert!(clearing > 2, "the stages were cleared across commands");
        assert_sibling_teardown_journal("incremental", &log);
        assert!(engine.state().pending_fanouts.is_empty());
        // The interrupted instance finishes like the legacy run's: an event
        // sub-process whose body drains in the delivering command must not
        // be left active and empty by a stage that outlives the delivery.
        let finished = |e: &Engine| {
            e.state()
                .instances
                .values()
                .all(|i| i.state == ProcessInstanceState::Completed)
        };
        assert!(finished(&legacy_engine), "the legacy instance completes");
        assert!(finished(&engine), "the instance completes");
        let replayed = Engine::replay(log.iter().cloned());
        assert_eq!(replayed.state().instances, engine.state().instances);
        assert_eq!(
            replayed.state().pending_fanouts,
            engine.state().pending_fanouts
        );
    }
}

/// #4055: a teardown whose recipient is gone clears its stages a
/// byte-admitted batch per chunk, then its own record: only the teardown is
/// ever listed, the scope stays halted until the record goes, and a chunk
/// sizes just the batch plus one lookahead, not the whole backlog.
#[test]
fn a_finished_teardown_clears_its_stages_in_batches_then_itself() {
    use crate::engine::fanout::STAGE_CLEARS_SIZED;
    const STAGES: u64 = 9;
    let mut engine = engine_with(&catch(), 0, 8 * 1024);
    engine.set_scope_teardown_stage_cleanup(false);
    engine.set_capability_activation_envelope(vec![
        crate::SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY.into()
    ]);
    engine
        .apply_command(Command::create_instance_with(
            "await-signal",
            BTreeMap::new(),
        ))
        .unwrap();
    let instance_key = *engine.state().instances.keys().next().unwrap();
    let scope = 2;
    // Teardown 10 with its stages, and an unrelated teardown's stage 40.
    let records = std::iter::once((10, 10))
        .chain((11..11 + STAGES).map(|key| (key, 10)))
        .chain([(30, 30), (40, 30)]);
    for (key, subscription_key) in records {
        crate::state::apply(
            &mut engine.state,
            &Event::FanoutContinuationRecorded {
                partition: 0,
                key,
                continuation: crate::state::FanoutContinuation::ScopeTeardown {
                    instance_key,
                    scope_element_instance_key: if subscription_key == 10 { scope } else { 3 },
                    subscription_key,
                    signal_key: 0,
                    operation_reference: None,
                    announced: vec![key + 100],
                },
            },
        );
    }
    let one = engine.emission_bytes(&Event::FanoutContinuationCleared {
        partition: engine.partition_id,
        key: 11,
    });
    engine.set_fanout_byte_budget(2 * one);
    let mut left = usize::try_from(STAGES).unwrap();
    while left > 0 {
        assert_eq!(engine.pending_fanout_keys(), vec![10, 30]);
        assert!(engine.scope_teardown_halts(instance_key, scope));
        STAGE_CLEARS_SIZED.with(|c| c.set(0));
        let out = engine
            .apply_command(Command::ContinueFanout { key: 10 })
            .unwrap();
        assert_eq!(stage_clears(&out), left.min(2));
        assert!(STAGE_CLEARS_SIZED.with(std::cell::Cell::get) <= 3);
        left -= left.min(2);
    }
    assert!(engine.scope_teardown_halts(instance_key, scope));
    let out = engine
        .apply_command(Command::ContinueFanout { key: 10 })
        .unwrap();
    assert_eq!(stage_clears(&out), 1);
    assert!(!engine.scope_teardown_halts(instance_key, scope));
    assert_eq!(engine.pending_fanout_keys(), vec![30]);
}

/// #4055 review: a voter that becomes unavailable mid-teardown closes the
/// per-entry fan-out gates after the cleanup was activated, so the rest of
/// the broadcast runs on the legacy (unbounded, inline-teardown) path. Its
/// delivery must still clear the recipient's pending teardown (with its
/// stages) first, or the uncleared teardown halts the interrupting event
/// sub-process that finishes in the delivering command, and the later
/// bookkeeping-only clear never revisits it.
#[test]
fn a_gate_closed_mid_teardown_still_clears_the_teardown_before_delivery() {
    const BUDGET: u64 = 1024;
    for def in [sibling_containers(true), sibling_containers(false)] {
        let mut engine = Engine::new();
        engine.set_fanout_cap(4);
        engine.set_fanout_byte_budget(BUDGET);
        engine.set_fanout_teardown_continuations(true);
        engine.set_scope_teardown_stages(true);
        engine.set_scope_teardown_stage_cleanup(false);
        engine.set_capability_activation_envelope(vec![
            crate::SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY.into(),
        ]);
        let mut log = Vec::new();
        log.extend(
            engine
                .apply_command(Command::DeployProcess(def.clone()))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "await-signal",
                    BTreeMap::new(),
                ))
                .unwrap(),
        );
        log.extend(engine.apply_command(broadcast(&BTreeMap::new())).unwrap());
        let spent = |e: &Engine| {
            e.state().pending_fanouts.iter().any(|(k, c)| {
                matches!(c, crate::state::FanoutContinuation::ScopeTeardown {
                    subscription_key, ..
                } if k == subscription_key && e.has_spent_stages(*k))
            })
        };
        let mut rounds = 0usize;
        while !spent(&engine) {
            let keys = engine.pending_fanout_keys();
            assert!(!keys.is_empty(), "the teardown accumulates spent stages");
            for key in keys {
                log.extend(
                    engine
                        .apply_command(Command::ContinueFanout { key })
                        .unwrap(),
                );
            }
            rounds += 1;
            assert!(rounds < 1_000);
        }
        // The gates close: the legacy delivery path takes over.
        engine.set_fanout_byte_budget(crate::LEGACY_FANOUT_BYTE_BUDGET);
        engine.set_fanout_teardown_continuations(false);
        let mut commands = Vec::new();
        continue_all(&mut engine, &mut commands);
        for out in commands {
            log.extend(out);
        }
        assert!(engine.state().pending_fanouts.is_empty());
        assert!(
            engine
                .state()
                .instances
                .values()
                .all(|i| i.state == ProcessInstanceState::Completed),
            "the interrupted instance completes"
        );
        let replayed = Engine::replay(log.iter().cloned());
        assert_eq!(replayed.state().instances, engine.state().instances);
    }
}

/// #4058: `n` parallel multi-instance sub-processes in `outer`, each parking
/// a user task, torn down by an interrupting signal.
fn wide_multi_instance_scope(boundary: bool) -> ProcessDefinition {
    let b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .sub_process("outer", "outer_start")
        .start_event("outer_start")
        .sub_process("each", "s_start")
        .start_event("s_start")
        .user_task("work")
        .end_event("s_end")
        .end_event("outer_end")
        .end_event("end")
        .contained_in("outer_start", "outer")
        .contained_in("each", "outer")
        .contained_in("outer_end", "outer")
        .contained_in("s_start", "each")
        .contained_in("work", "each")
        .contained_in("s_end", "each")
        .connect("start", "outer")
        .connect("outer", "end")
        .connect("outer_start", "each")
        .connect("each", "outer_end")
        .connect("s_start", "work")
        .connect("work", "s_end")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: None,
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        );
    if boundary {
        b.end_event("after")
            .signal_boundary_event("sig", "outer", "all-clear")
            .connect("sig", "after")
    } else {
        b.event_sub_process(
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
    }
    .build()
    .unwrap()
}

/// Red/green for #4058: every command of a wide scope's teardown reads the
/// scope tree a constant number of times, whether the teardown is staged
/// over many chunks or fits one command. Before, each container rescanned
/// every member, and each leaf of a boundary's chunk re-enumerated the
/// whole scope, on the partition's apply thread.
#[test]
fn a_wide_teardown_reads_the_scope_a_constant_number_of_times_per_command() {
    use crate::engine::flow_scope::SCOPE_ENTRIES_READ;
    const N: usize = 300;
    /// Reads per scope entry one command may make.
    const PASSES: usize = 16;
    for boundary in [true, false] {
        for (budget, staged) in [
            (8 * 1024, true),
            (48 * 1024, true),
            (64 * 1024 * 1024, false),
        ] {
            let mut engine = Engine::new();
            engine.set_fanout_byte_budget(budget);
            engine.set_fanout_teardown_continuations(true);
            engine
                .apply_command(Command::DeployProcess(wide_multi_instance_scope(boundary)))
                .unwrap();
            let items = (0..N as i64).map(Value::Int).collect();
            engine
                .apply_command(Command::create_instance_with(
                    "await-signal",
                    BTreeMap::from([("items".to_string(), Value::List(items))]),
                ))
                .unwrap();
            // The outer scope, the loop body, and a container and a task each.
            let entries = 2 * N + 2;
            let mut pending = vec![broadcast(&BTreeMap::new())];
            let (mut commands, mut canceled, mut worst) = (0usize, 0usize, 0usize);
            while !pending.is_empty() {
                for command in std::mem::take(&mut pending) {
                    SCOPE_ENTRIES_READ.with(|c| c.set(0));
                    let out = engine.apply_command(command).unwrap();
                    worst = worst.max(SCOPE_ENTRIES_READ.with(std::cell::Cell::get));
                    commands += 1;
                    canceled += out
                        .iter()
                        .filter(|e| matches!(e, Event::UserTaskCanceled { .. }))
                        .count();
                }
                assert!(commands < 2_000, "the chain terminates");
                pending.extend(
                    engine
                        .pending_fanout_keys()
                        .into_iter()
                        .map(|key| Command::ContinueFanout { key }),
                );
            }
            assert_eq!(canceled, N);
            assert_eq!(commands > 1, staged, "{commands} commands");
            assert!(
                worst <= PASSES * entries,
                "boundary {boundary}, budget {budget}: one command read {worst} scope \
                 entries of a {entries}-entry scope"
            );
        }
    }
}

/// #4058 review: a chunk does not list the scope's innermost members when
/// that list cannot matter. A retry on a suspended instance with no spent
/// stage reads nothing of the scope (#4799), and with incremental stage
/// cleanup off an announcement-only chunk skips the pass the cleanup check needs.
#[test]
fn a_chunk_that_terminates_nothing_does_not_list_the_leaves() {
    use crate::engine::flow_scope::SCOPE_ENTRIES_READ;
    const N: usize = 300;
    let reads = |engine: &mut Engine, command: Command| {
        SCOPE_ENTRIES_READ.with(|c| c.set(0));
        let out = engine.apply_command(command).unwrap();
        (out, SCOPE_ENTRIES_READ.with(std::cell::Cell::get))
    };
    // A teardown with containers left to announce, and its record's key.
    let pending_teardown = |boundary: bool, cleanup: bool| {
        let mut engine = Engine::new();
        engine.set_fanout_byte_budget(8 * 1024);
        engine.set_fanout_teardown_continuations(true);
        engine.set_scope_teardown_stages(true);
        engine.set_scope_teardown_stage_cleanup(cleanup);
        engine
            .apply_command(Command::DeployProcess(wide_multi_instance_scope(boundary)))
            .unwrap();
        let items = (0..N as i64).map(Value::Int).collect();
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::from([("items".to_string(), Value::List(items))]),
            ))
            .unwrap();
        engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
        let key = engine
            .state()
            .pending_fanouts
            .iter()
            .find_map(|(k, c)| {
                matches!(c, crate::state::FanoutContinuation::ScopeTeardown {
                    subscription_key, ..
                } if k == subscription_key)
                .then_some(*k)
            })
            .expect("the teardown is pending");
        (engine, key)
    };
    for boundary in [true, false] {
        for cleanup in [true, false] {
            let (mut engine, key) = pending_teardown(boundary, cleanup);
            assert!(!engine.has_spent_stages(key));
            let instance_key = *engine.state().instances.keys().next().unwrap();
            engine
                .apply_command(Command::SuspendInstance { instance_key })
                .unwrap();
            let (out, read) = reads(&mut engine, Command::ContinueFanout { key });
            assert!(out.is_empty(), "a suspended teardown waits");
            assert_eq!(
                read, 0,
                "boundary {boundary}, cleanup {cleanup}: the retry reads the cached plan"
            );

            // The broadcast waiting on that teardown reads one leaf to see
            // that chunks are left, and does not enumerate the scope (#4799).
            let waiting: Vec<Key> = engine
                .pending_fanout_keys()
                .into_iter()
                .filter(|k| *k != key)
                .collect();
            let [broadcast_key] = waiting[..] else {
                panic!("one waiting broadcast, got {waiting:?}");
            };
            let (out, read) = reads(&mut engine, Command::ContinueFanout { key: broadcast_key });
            assert!(out.is_empty(), "the broadcast waits for the teardown");
            assert_eq!(
                read, 1,
                "boundary {boundary}, cleanup {cleanup}: the waiting broadcast reads one leaf"
            );
        }

        let (mut with, key) = pending_teardown(boundary, true);
        let (mut without, twin) = pending_teardown(boundary, false);
        assert_eq!(key, twin);
        let (out, eager) = reads(&mut with, Command::ContinueFanout { key });
        let (same, lazy) = reads(&mut without, Command::ContinueFanout { key });
        assert_eq!(out, same);
        assert!(
            out.iter()
                .any(|e| matches!(e, Event::ElementTerminating { .. }))
                && !out
                    .iter()
                    .any(|e| matches!(e, Event::ElementTerminated { .. })),
            "the chunk only announces"
        );
        assert!(
            lazy < eager && eager <= 2,
            "boundary {boundary}: {lazy} reads without cleanup, {eager} with it"
        );
    }
}

/// #4058 review: suspension holds back a teardown's members, not its stage
/// bookkeeping (#4055). Suspended when only the trigger's reserved member is
/// left and spent stages are pending, the teardown's chunks still clear
/// those stages without terminating that member, and the broadcast waits
/// while any is left. The signal is delivered once, after the resume here.
#[test]
fn a_suspended_teardown_still_clears_its_spent_stages() {
    const BUDGET: u64 = 1024;
    for boundary in [true, false] {
        let mut engine = Engine::new();
        configure_sibling_engine(&mut engine, BUDGET, true);
        engine.set_scope_teardown_stage_cleanup(true);
        let mut log = engine
            .apply_command(Command::DeployProcess(sibling_containers(boundary)))
            .unwrap();
        log.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "await-signal",
                    BTreeMap::new(),
                ))
                .unwrap(),
        );
        log.extend(engine.apply_command(broadcast(&BTreeMap::new())).unwrap());
        let key = scope_teardown_keys(&engine)[0];
        let members = |e: &Engine| e.signal_recipient_scope(key).map(|scope| scope.2);
        let mut chunks = 0usize;
        while members(&engine).is_some_and(|m| m.len() > 1) {
            log.extend(
                engine
                    .apply_command(Command::ContinueFanout { key })
                    .unwrap(),
            );
            chunks += 1;
            assert!(chunks < 1_000, "the members are torn down");
        }
        let reserved = members(&engine).expect("the reserved member is left");
        assert_eq!(reserved.len(), 1);
        assert!(engine.has_spent_stages(key), "spent stages are pending");
        let stages = stage_keys(&log);

        let instance_key = *engine.state().instances.keys().next().unwrap();
        engine
            .apply_command(Command::SuspendInstance { instance_key })
            .unwrap();
        let mut clearing = 0usize;
        while engine.has_spent_stages(key) {
            // Every other key is the broadcast's own retry.
            for waiting in engine.pending_fanout_keys() {
                if waiting != key {
                    let out = engine
                        .apply_command(Command::ContinueFanout { key: waiting })
                        .unwrap();
                    assert!(out.is_empty(), "boundary {boundary}: {out:?}");
                }
            }
            let out = engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
            assert!(!out.is_empty(), "boundary {boundary}: no stage was cleared");
            assert_eq!(
                stage_clear_events(&out, &stages).len(),
                out.len(),
                "boundary {boundary}: a suspended chunk only clears stages"
            );
            clearing += 1;
            assert!(
                clearing <= stages.len(),
                "boundary {boundary}: stage cleanup stalled, {clearing} chunks for {} stages",
                stages.len()
            );
            assert_eq!(members(&engine).as_ref(), Some(&reserved));
        }
        assert!(clearing > 1, "the stages were cleared across chunks");
        // Nothing is left to clear, so the teardown's own chunk waits.
        let out = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        assert!(out.is_empty(), "boundary {boundary}: {out:?}");
        assert_eq!(members(&engine).as_ref(), Some(&reserved));

        engine
            .apply_command(Command::ResumeInstance { instance_key })
            .unwrap();
        let mut commands = Vec::new();
        continue_all(&mut engine, &mut commands);
        assert_eq!(commands.iter().map(|c| correlated(c)).sum::<usize>(), 1);
        assert!(engine.state().pending_fanouts.is_empty());
        assert_eq!(
            engine.state().instances[&instance_key].state,
            ProcessInstanceState::Completed
        );
    }
}

/// #4058 review: spent stages pile up while a running teardown still has
/// members to terminate, so a chunk that starts with one must not read the
/// stages at all. Reading them first would rescan every stage on each chunk.
#[test]
fn a_running_teardown_with_members_left_does_not_read_its_stages() {
    use crate::engine::fanout::STAGES_EXAMINED;
    const BUDGET: u64 = 1024;
    for boundary in [true, false] {
        let mut engine = Engine::new();
        configure_sibling_engine(&mut engine, BUDGET, true);
        engine.set_scope_teardown_stage_cleanup(true);
        engine
            .apply_command(Command::DeployProcess(sibling_containers(boundary)))
            .unwrap();
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::new(),
            ))
            .unwrap();
        engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
        let key = scope_teardown_keys(&engine)[0];
        let (mut chunks, mut with_spent_stages) = (0usize, 0usize);
        while let Some(scope) = engine.signal_recipient_scope(key) {
            if engine.chunkable_scope_members(&scope).is_empty() {
                break;
            }
            // Checked before the final reset: it reads the stages itself.
            STAGES_EXAMINED.with(|c| c.set(0));
            if engine.has_spent_stages(key) {
                assert!(
                    STAGES_EXAMINED.with(std::cell::Cell::get) > 0,
                    "boundary {boundary}: a stage read is counted"
                );
                with_spent_stages += 1;
            }
            STAGES_EXAMINED.with(|c| c.set(0));
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
            assert_eq!(
                STAGES_EXAMINED.with(std::cell::Cell::get),
                0,
                "boundary {boundary}, chunk {chunks}: members are left, so no stage is read"
            );
            chunks += 1;
            assert!(chunks < 1_000, "the members are torn down");
        }
        assert!(
            with_spent_stages > 0,
            "boundary {boundary}: no chunk ran while spent stages were pending"
        );
    }
}

/// An engine about to tear down a scope of `defs` in many chunks, and its
/// journal. `fresh` derives the plan of every chunk from state instead of
/// caching it (#4799).
fn planned_engine(
    defs: &[ProcessDefinition],
    items: usize,
    cleanup: bool,
    fresh: bool,
) -> (Engine, Vec<Event>) {
    let mut engine = Engine::new();
    let mut log = Vec::new();
    engine.scope_plans_disabled = fresh;
    configure_sibling_engine(&mut engine, 4 * 1024, true);
    engine.set_scope_teardown_stage_cleanup(cleanup);
    for def in defs {
        log.extend(
            engine
                .apply_command(Command::DeployProcess(def.clone()))
                .unwrap(),
        );
    }
    let items = (0..items as i64).map(Value::Int).collect();
    log.extend(
        engine
            .apply_command(Command::create_instance_with(
                "await-signal",
                BTreeMap::from([("items".to_string(), Value::List(items))]),
            ))
            .unwrap(),
    );
    (engine, log)
}

/// The most scope entries one chunk after the first round reads (by the
/// teardown and by the drained sub-process sweep after it), over a whole
/// staged teardown of `n` siblings, and the number of commands.
fn worst_chunk_reads(boundary: bool, n: usize, fresh: bool) -> (usize, usize) {
    use crate::engine::drain_watch::{drain_sweep_visits, reset_drain_sweep_visits};
    use crate::engine::flow_scope::SCOPE_ENTRIES_READ;
    let defs = [wide_multi_instance_scope(boundary)];
    let (mut engine, _) = planned_engine(&defs, n, true, fresh);
    engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
    // The first round derives the plan.
    let (mut worst, mut commands, mut most_stages) = (0usize, 0usize, 0usize);
    loop {
        let keys = engine.pending_fanout_keys();
        if keys.is_empty() {
            break;
        }
        for key in keys {
            SCOPE_ENTRIES_READ.with(|c| c.set(0));
            reset_drain_sweep_visits();
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
            commands += 1;
            if commands > 2 {
                let swept = usize::try_from(drain_sweep_visits()).unwrap();
                worst = worst.max(SCOPE_ENTRIES_READ.with(std::cell::Cell::get) + swept);
            }
            assert!(engine.state().scope_teardown_targets.len() <= 1);
            most_stages = most_stages.max(engine.state().pending_fanouts.len());
        }
        assert!(commands < 5_000, "the chain terminates");
    }
    assert!(most_stages > 5, "the containers were announced in stages");
    (worst, commands)
}

/// #4799: a chunk of a staged teardown reads its own stage, however many
/// members the scope still holds. Deriving the plan per chunk (what every
/// chunk did before) reads more the wider the scope is.
#[test]
fn a_teardown_chunk_reads_its_stage_not_the_remaining_scope() {
    for boundary in [true, false] {
        let (small, few) = worst_chunk_reads(boundary, 100, false);
        let (large, many) = worst_chunk_reads(boundary, 400, false);
        assert!(many > 2 * few, "{many} against {few} commands");
        assert!(
            large <= small.saturating_add(8),
            "boundary {boundary}: {large} reads in a scope of 400, {small} in one of 100"
        );
        let (derived, _) = worst_chunk_reads(boundary, 400, true);
        assert!(
            derived >= 800 && large * 4 < derived,
            "boundary {boundary}: {large} reads cached, {derived} derived"
        );
    }
}

/// The most cached plans and kept child counts one command visits while `n`
/// independent teardowns are pending: over one chunk of each, and by a
/// command on an instance none of them is in.
fn worst_cache_visits(boundary: bool, n: usize) -> (usize, usize) {
    use crate::engine::scope_plan::CACHE_VISITS;
    let visits = |engine: &mut Engine, command: Command| {
        CACHE_VISITS.with(|c| c.set(0));
        engine.apply_command(command).unwrap();
        CACHE_VISITS.with(std::cell::Cell::get)
    };
    let (mut engine, _) = planned_engine(&[wide_multi_instance_scope(boundary)], 40, true, false);
    let forty = BTreeMap::from([(
        "items".to_string(),
        Value::List((0..40).map(Value::Int).collect()),
    )]);
    let idle = ProcessBuilder::new("idle")
        .start_event("start")
        .user_task("wait")
        .connect("start", "wait")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(idle)).unwrap();
    for _ in 1..n {
        engine
            .apply_command(Command::create_instance_with("await-signal", forty.clone()))
            .unwrap();
    }
    // A recipient under teardown is reserved for its own broadcast, so each
    // broadcast starts the teardown of the next instance.
    for _ in 0..n {
        engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
    }
    let teardowns = scope_teardown_keys(&engine);
    assert_eq!(teardowns.len(), n, "every teardown is pending");
    for _ in 0..2 {
        for key in teardowns.clone() {
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
        }
    }
    let chunk = teardowns
        .into_iter()
        .map(|key| visits(&mut engine, Command::ContinueFanout { key }))
        .max()
        .unwrap();
    assert_eq!(engine.scope_plans.len(), n, "every plan is cached");
    let unrelated = visits(
        &mut engine,
        Command::create_instance_with("idle", BTreeMap::new()),
    );
    (chunk, unrelated)
}

/// #4799 review: keeping the caches of `n` independent teardowns in step
/// costs a command only what its own instance has cached, so `n` chunks do
/// not visit `n` plans each and unrelated work does not pay for them.
#[test]
fn a_command_visits_only_the_teardown_caches_of_its_instance() {
    for boundary in [true, false] {
        let few = worst_cache_visits(boundary, 2);
        let many = worst_cache_visits(boundary, 16);
        assert!(few.0 > 0, "boundary {boundary}: a chunk maintains its plan");
        assert!(
            many.0 <= few.0.saturating_add(4) && many.1 <= few.1.max(1),
            "boundary {boundary}: (chunk, unrelated) visits {many:?} with 16 \
             teardowns pending, {few:?} with 2"
        );
    }
}

/// What a host does to an engine between two chunks of a teardown.
type HostWork = fn(&mut Engine, idle: Key, ended: &[Key]);

/// #4799 review: work on other instances between two chunks (an exporter
/// eviction, a retirement, a cold spill and its rehydration, a rejected
/// command) leaves the cached plan alone, so the next chunk still reads only
/// its stage. Dropping it would read the remaining scope on every chunk.
#[test]
fn unrelated_work_between_chunks_keeps_the_teardown_plan() {
    use crate::engine::flow_scope::SCOPE_ENTRIES_READ;
    let work: [(&str, HostWork); 7] = [
        ("no-op eviction", |e, _, _| {
            assert_eq!(e.evict_instances(&[]), 0);
        }),
        ("eviction of a live instance", |e, idle, _| {
            assert_eq!(e.evict_instances(&[idle]), 0);
        }),
        ("eviction", |e, _, ended| {
            assert_eq!(e.evict_instances(&ended[..1]), 1);
        }),
        ("retirement", |e, _, ended| {
            assert_eq!(e.retire_instances(&ended[..1]).len(), 1);
        }),
        ("completed sweep", |e, _, ended| {
            assert_eq!(e.evict_completed(), ended.len());
        }),
        ("spill and rehydration", |e, idle, _| {
            let cold = e.snapshot_instance(idle).unwrap();
            e.rehydrate_instance(cold);
        }),
        ("rejected command", |e, _, _| {
            e.apply_command(Command::CancelInstance {
                instance_key: Key::MAX,
                terminate_suspended: false,
            })
            .unwrap_err();
        }),
    ];
    for boundary in [true, false] {
        for (what, work) in &work {
            let (mut engine, _) =
                planned_engine(&[wide_multi_instance_scope(boundary)], 200, true, false);
            let idle = ProcessBuilder::new("idle")
                .start_event("start")
                .user_task("wait")
                .connect("start", "wait")
                .build()
                .unwrap();
            engine.apply_command(Command::DeployProcess(idle)).unwrap();
            let before: BTreeSet<Key> = engine.state().instances.keys().copied().collect();
            for _ in 0..3 {
                engine
                    .apply_command(Command::create_instance_with("idle", BTreeMap::new()))
                    .unwrap();
            }
            let created: Vec<Key> = engine
                .state()
                .instances
                .keys()
                .copied()
                .filter(|k| !before.contains(k))
                .collect();
            let (idle, ended) = created.split_first().unwrap();
            for instance_key in ended {
                engine
                    .apply_command(Command::CancelInstance {
                        instance_key: *instance_key,
                        terminate_suspended: false,
                    })
                    .unwrap();
            }
            engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
            let key = scope_teardown_keys(&engine)[0];
            for _ in 0..2 {
                engine
                    .apply_command(Command::ContinueFanout { key })
                    .unwrap();
            }
            assert_eq!(engine.scope_plans.len(), 1, "a plan is cached");

            work(&mut engine, *idle, ended);

            assert_eq!(
                engine.scope_plans.len(),
                1,
                "boundary {boundary}: {what} dropped the plan"
            );
            engine.assert_scope_plans_consistent();
            SCOPE_ENTRIES_READ.with(|c| c.set(0));
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
            let reads = SCOPE_ENTRIES_READ.with(std::cell::Cell::get);
            assert!(
                reads < 100,
                "boundary {boundary}: the chunk after {what} read {reads} entries"
            );
        }
    }
}

/// #4799 review: lifting an instance out of hot state, or restoring it,
/// drops the plans that depend on it: its own, and that of the instance
/// calling it while it lives.
#[test]
fn lifting_an_instance_drops_only_the_plans_that_depend_on_it() {
    for boundary in [true, false] {
        for lift_callee in [true, false] {
            let what = format!("boundary {boundary}, callee {lift_callee}");
            let defs = [child(), scope_with_calls(boundary)];
            let (mut engine, _) = planned_engine(&defs, 0, true, false);
            engine.apply_command(broadcast(&BTreeMap::new())).unwrap();
            let key = scope_teardown_keys(&engine)[0];
            assert!(engine.ensure_scope_plan(key), "{what}: something is left");
            let lifted = engine
                .state()
                .instances
                .values()
                .find(|i| i.parent_process_instance_key.is_some() == lift_callee)
                .unwrap()
                .key;

            let cold = engine.snapshot_instance_unpinned(lifted).unwrap();
            assert!(engine.scope_plans.is_empty(), "{what}: the lift");
            if lift_callee {
                // A plan derived without the callee must not outlive its return.
                assert!(engine.ensure_scope_plan(key), "{what}: without the callee");
            }
            engine.rehydrate_instance(cold);
            assert!(engine.scope_plans.is_empty(), "{what}: the rehydration");

            continue_all(&mut engine, &mut Vec::new());
            assert!(engine.state().pending_fanouts.is_empty(), "{what}");
        }
    }
}

/// Members at several depths, a called instance and a leaf each.
fn scope_with_calls(boundary: bool) -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .end_event("end")
        .sub_process("outer", "outer_start")
        .start_event("outer_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("outer_end")
        .connect("start", "outer")
        .connect("outer", "end")
        .connect("outer_start", "fork")
        .connect("join", "outer_end");
    for id in ["outer_start", "fork", "join", "outer_end"] {
        b = b.contained_in(id, "outer");
    }
    for i in 0..12 {
        let id = |part: &str| format!("{part}{i}");
        b = b
            .sub_process(id("s"), id("ss"))
            .start_event(id("ss"))
            .sub_process(id("n"), id("ns"))
            .start_event(id("ns"))
            .user_task(id("u"))
            .end_event(id("ne"))
            .end_event(id("se"))
            .connect("fork", id("s"))
            .connect(id("s"), "join")
            .connect(id("ss"), id("n"))
            .connect(id("n"), id("se"))
            .connect(id("ns"), id("u"))
            .connect(id("u"), id("ne"))
            .contained_in(id("s"), "outer")
            .contained_in(id("ss"), id("s"))
            .contained_in(id("n"), id("s"))
            .contained_in(id("se"), id("s"))
            .contained_in(id("ns"), id("n"))
            .contained_in(id("u"), id("n"))
            .contained_in(id("ne"), id("n"));
    }
    // One branch arrives at the join at once and parks there.
    b = b.connect("fork", "join");
    for i in 0..3 {
        let call = format!("call{i}");
        b = b
            .call_activity(call.clone(), "child")
            .connect("fork", call.clone())
            .connect(call.clone(), "join")
            .contained_in(call, "outer");
    }
    if boundary {
        b.end_event("after")
            .signal_boundary_event("sig", "outer", "all-clear")
            .connect("sig", "after")
    } else {
        b.event_sub_process(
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
    }
    .build()
    .unwrap()
}

/// #4799: the cached plan is only an accelerator. Whatever runs between two
/// chunks (a suspension, a command on a member, a cancel of a called
/// instance or of the whole one, a new instance, a snapshot restore), an
/// engine that caches its plans emits exactly what one deriving every chunk
/// afresh does, and replaying the journal rebuilds the state. Every command
/// also compares each cached plan with a derivation.
#[test]
fn a_cached_teardown_plan_emits_what_a_fresh_derivation_does() {
    let (mut planned, mut with_calls) = (0usize, 0usize);
    for boundary in [true, false] {
        for cleanup in [true, false] {
            for (defs, items) in [
                (vec![wide_multi_instance_scope(boundary)], 40),
                (vec![child(), scope_with_calls(boundary)], 0),
            ] {
                for action in 0..8usize {
                    for at in [1usize, 3, 6, 10] {
                        let what = format!(
                            "boundary {boundary}, cleanup {cleanup}, {} definitions, \
                             action {action} at {at}",
                            defs.len()
                        );
                        let (mut cached, mut log) = planned_engine(&defs, items, cleanup, false);
                        let (mut fresh, _) = planned_engine(&defs, items, cleanup, true);
                        let root = *cached.state().instances.keys().next().unwrap();
                        let mut step = |cached: &mut Engine, fresh: &mut Engine, c: Command| {
                            let out = cached.apply_command(c.clone());
                            assert_eq!(out, fresh.apply_command(c), "{what}");
                            log.extend(out.into_iter().flatten());
                        };
                        step(&mut cached, &mut fresh, broadcast(&BTreeMap::new()));
                        let mut round = 0usize;
                        loop {
                            let keys = cached.pending_fanout_keys();
                            assert_eq!(keys, fresh.pending_fanout_keys(), "{what}");
                            if keys.is_empty() {
                                break;
                            }
                            round += 1;
                            assert!(round < 1_000, "{what}: the chain terminates");
                            if round == at {
                                planned += usize::from(!cached.scope_plans.is_empty());
                                let state = cached.state();
                                let task = state.user_tasks.keys().next_back().copied();
                                let called = state
                                    .instances
                                    .values()
                                    .find(|i| i.parent_process_instance_key.is_some())
                                    .map(|i| i.key);
                                with_calls += usize::from(called.is_some());
                                let cancel = |instance_key| Command::CancelInstance {
                                    instance_key,
                                    terminate_suspended: false,
                                };
                                let commands = match action {
                                    0 => vec![],
                                    1 => vec![Command::SuspendInstance { instance_key: root }],
                                    2 => task
                                        .map(|user_task_key| Command::CompleteUserTask {
                                            user_task_key,
                                            variables: BTreeMap::new(),
                                        })
                                        .into_iter()
                                        .collect(),
                                    3 => called.map(cancel).into_iter().collect(),
                                    4 => vec![cancel(root)],
                                    5 => vec![
                                        Command::create_instance_with(
                                            "await-signal",
                                            BTreeMap::from([(
                                                "items".to_string(),
                                                Value::List(vec![Value::Int(1)]),
                                            )]),
                                        ),
                                        broadcast(&BTreeMap::new()),
                                    ],
                                    6 => {
                                        cached.forget_scope_plans();
                                        vec![]
                                    }
                                    _ => {
                                        let snapshot = cached.snapshot();
                                        let mut restored = Engine::from_snapshot(snapshot);
                                        configure_sibling_engine(&mut restored, 4 * 1024, true);
                                        restored.set_scope_teardown_stage_cleanup(cleanup);
                                        cached = restored;
                                        vec![]
                                    }
                                };
                                for command in commands {
                                    step(&mut cached, &mut fresh, command);
                                }
                            }
                            for key in keys {
                                step(&mut cached, &mut fresh, Command::ContinueFanout { key });
                            }
                            if round == at && action == 1 {
                                step(
                                    &mut cached,
                                    &mut fresh,
                                    Command::ResumeInstance { instance_key: root },
                                );
                            }
                        }
                        assert_eq!(cached.state(), fresh.state(), "{what}");
                        assert!(cached.scope_plans.is_empty(), "{what}: a plan leaked");
                        let replayed = Engine::replay(log.iter().cloned());
                        assert_eq!(
                            replayed.state().instances,
                            cached.state().instances,
                            "{what}"
                        );
                        assert!(replayed.state().pending_fanouts.is_empty(), "{what}");
                    }
                }
            }
        }
    }
    assert!(planned > 100, "{planned} interleavings met a cached plan");
    assert!(with_calls > 20, "{with_calls} met a called instance");
}

/// Two sibling sub-processes, each torn down by its own signal (`sig-a`,
/// `sig-b`) and holding a failing job, a called instance and `WIDE` user
/// tasks, next to a job that fails and one that leads to a user task and a
/// called instance outside both.
fn sibling_scopes_with_own_signals() -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .parallel_gateway("split")
        .service_task("fails", "fails")
        .service_task("opens", "opens")
        .parallel_gateway("opened")
        .user_task("late")
        .call_activity("late_call", "child")
        .connect("start", "split")
        .connect("split", "fails")
        .connect("split", "opens")
        .connect("opens", "opened")
        .connect("opened", "late")
        .connect("opened", "late_call");
    for scope in ["a", "b"] {
        let id = |part: &str| format!("{scope}_{part}");
        b = b
            .sub_process(scope, id("start"))
            .start_event(id("start"))
            .parallel_gateway(id("fork"))
            .service_task(id("fails"), id("fails"))
            .call_activity(id("call"), "child")
            .end_event(id("after"))
            .signal_boundary_event(id("sig"), scope, format!("sig-{scope}"))
            .connect("split", scope)
            .connect(id("sig"), id("after"))
            .connect(id("start"), id("fork"));
        for part in ["start", "fork", "fails", "call"] {
            b = b.contained_in(id(part), scope);
        }
        for i in 0..WIDE {
            let task = id(&format!("t{i}"));
            b = b
                .user_task(task.clone())
                .connect(id("fork"), task.clone())
                .contained_in(task, scope);
        }
        // The last flows are taken first, and a teardown runs newest first:
        // these two outlive its first chunks.
        b = b
            .connect(id("fork"), id("fails"))
            .connect(id("fork"), id("call"));
    }
    b.build().unwrap()
}

/// #4799 review: one plan is kept per pending teardown, so a plan holding
/// the user tasks, incidents or called instances of the whole instance would
/// cost `K` sibling teardowns `K` copies of them. Each plan holds only its
/// own members', also after others appear outside its scope between chunks.
#[test]
fn a_teardown_plan_holds_only_the_resources_of_its_own_members() {
    let defs = [child(), sibling_scopes_with_own_signals()];
    let (mut engine, _) = planned_engine(&defs, 0, true, false);
    let job = |engine: &mut Engine, job_type: &str| {
        let out = engine
            .apply_command(Command::ActivateJobs {
                job_type: job_type.into(),
                worker: "w".into(),
                max_jobs: 1,
                timeout: 60_000,
                now: 0,
                fetch_variables: Vec::new(),
                with_lease: false,
            })
            .unwrap();
        out.iter()
            .find_map(|e| match e {
                Event::JobActivated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .unwrap()
    };
    for scope in ["a", "b"] {
        let failing = job(&mut engine, &format!("{scope}_fails"));
        engine
            .apply_command(Command::fail_job(failing, 0, "boom"))
            .unwrap();
    }
    for scope in ["a", "b"] {
        engine
            .apply_command(Command::BroadcastSignal {
                signal_name: format!("sig-{scope}"),
                variables: BTreeMap::new(),
                signal_key: None,
            })
            .unwrap();
    }
    let teardowns = scope_teardown_keys(&engine);
    assert_eq!(teardowns.len(), 2, "both teardowns are pending");
    let chunk_of_each = |engine: &mut Engine| {
        for key in teardowns.clone() {
            let out = engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
            assert!(!out.is_empty(), "a chunk of {key} progresses");
        }
    };
    let assert_own = |engine: &Engine, when: &str| {
        for key in &teardowns {
            let plan = engine.scope_plans.get(key).expect("the plan is cached");
            let members: BTreeSet<Key> = engine
                .scope_target_members(plan.target)
                .into_iter()
                .collect();
            for (what, holders) in plan.resource_holders() {
                assert!(!holders.is_empty(), "{when}: {key} has no {what} left");
                assert!(
                    holders.is_subset(&members),
                    "{when}: the plan of {key} holds {what} of {:?}, outside its scope",
                    holders.difference(&members).collect::<Vec<_>>()
                );
            }
        }
    };
    chunk_of_each(&mut engine);
    assert_own(&engine, "derived");

    let (tasks, incidents, instances) = {
        let state = engine.state();
        (
            state.user_tasks.len(),
            state.incidents.len(),
            state.instances.len(),
        )
    };
    let (fails, opens) = (job(&mut engine, "fails"), job(&mut engine, "opens"));
    engine
        .apply_command(Command::fail_job(fails, 0, "boom"))
        .unwrap();
    assert_eq!(engine.state().incidents.len(), incidents + 1);
    assert_own(&engine, "an incident outside");
    engine.apply_command(Command::complete_job(opens)).unwrap();
    // The late user task, and that of the late called instance.
    assert_eq!(engine.state().user_tasks.len(), tasks + 2);
    assert_eq!(engine.state().instances.len(), instances + 1);
    assert_own(&engine, "a user task and a call outside");
    chunk_of_each(&mut engine);
    assert_own(&engine, "the next chunk");

    continue_all(&mut engine, &mut Vec::new());
    assert!(engine.scope_plans.is_empty(), "both teardowns end");
}
