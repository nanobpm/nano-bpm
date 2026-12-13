//! #2584: a signal broadcast's journal output is bounded in BYTES, measured on
//! the records it actually emits (not entry size x an assumed factor). A
//! large payload broadcast to many catches is split across `ContinueFanout`
//! chunks, each within the emitted-bytes budget.
#![cfg(feature = "serde")]

use super::*;
use crate::engine::fanout::{SIGNAL_PAYLOAD_COPIES_PER_RECIPIENT, SIGNAL_RECIPIENT_OVERHEAD_BYTES};
use crate::engine::install_stage::STAGED_INSTALL_RECORD_OVERHEAD_BYTES;

/// The journal bytes `events` occupy: each record's JSON body plus its
/// per-record framing.
fn journal_bytes(events: &[Event]) -> u64 {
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

/// Drives a broadcast and its continuation chain; returns each command's
/// output.
fn drive(engine: &mut Engine, variables: &BTreeMap<String, Value>) -> Vec<Vec<Event>> {
    let mut commands = vec![engine.apply_command(broadcast(variables)).unwrap()];
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        commands.push(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
        assert!(commands.len() < 1_000, "the chain terminates");
    }
    commands
}

fn correlated(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
        .count()
}

/// The per-recipient bound the chunk sizing relies on holds for every
/// receiving shape and payload, measured on the emitted records: one
/// broadcast to `N` recipients emits at most `N` recipient bounds.
#[test]
fn every_recipient_shape_emits_within_the_recipient_bound() {
    const N: usize = 5;
    for (shape, def) in shapes() {
        for variables in payloads() {
            let mut engine = engine_with(&def, N, u64::MAX);
            let commands = drive(&mut engine, &variables);
            assert_eq!(
                commands.len(),
                1,
                "{shape}: unbounded budget is one command"
            );
            let out = &commands[0];
            assert!(correlated(out) >= 1, "{shape}: the signal was delivered");
            let per_recipient = fanout_budget::recipient_bytes(
                Value::json_map_upper_bound(&variables),
                SIGNAL_PAYLOAD_COPIES_PER_RECIPIENT,
                SIGNAL_RECIPIENT_OVERHEAD_BYTES,
            );
            let measured = journal_bytes(out);
            assert!(
                measured <= per_recipient * N as u64,
                "{shape}: {measured} journal bytes for {N} recipients exceed the bound \
                 {per_recipient} per recipient"
            );
        }
    }
}

/// Red/green for #2584: with a budget of two recipients, a large-payload
/// broadcast that one command would have emitted whole is split into chunks,
/// each within the budget, and still reaches every recipient exactly once.
#[test]
fn large_payload_broadcast_is_split_into_byte_bounded_chunks() {
    const N: usize = 40;
    let variables = vars(&[("blob", Value::Str("\u{1}".repeat(16 * 1024)))]);
    let per_recipient = fanout_budget::recipient_bytes(
        Value::json_map_upper_bound(&variables),
        SIGNAL_PAYLOAD_COPIES_PER_RECIPIENT,
        SIGNAL_RECIPIENT_OVERHEAD_BYTES,
    );
    // One and two recipients per chunk: a one-recipient chunk also carries
    // the continuation's payload copy.
    for budget in [per_recipient, 2 * per_recipient] {
        split_within(&variables, N, budget);
    }
}

fn split_within(variables: &BTreeMap<String, Value>, n: usize, budget: u64) {
    let variables = variables.clone();
    for (shape, def) in shapes() {
        // Unbounded (a pre-#2584 entry): one command over the budget.
        let mut legacy = engine_with(&def, n, u64::MAX);
        let whole = drive(&mut legacy, &variables);
        assert_eq!(whole.len(), 1);
        let whole_bytes = journal_bytes(&whole[0]);
        assert!(
            whole_bytes > budget,
            "{shape}: the unchunked broadcast ({whole_bytes} bytes) must exceed the budget"
        );

        let mut engine = engine_with(&def, n, budget);
        let mut log = Vec::new();
        let commands = drive(&mut engine, &variables);
        assert!(commands.len() > 1, "{shape}: split across commands");
        let mut total = 0;
        for out in &commands {
            let bytes = journal_bytes(out);
            assert!(
                bytes <= budget,
                "{shape}: chunk emitted {bytes} > budget {budget}"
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

/// Small payloads are unaffected: below the byte budget the broadcast is one
/// command, byte-identical to the unbounded run.
#[test]
fn below_the_byte_budget_the_event_stream_is_unchanged() {
    let variables = vars(&[("k", Value::Int(1))]);
    let mut bounded = engine_with(&catch(), 20, crate::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND);
    let mut unbounded = engine_with(&catch(), 20, u64::MAX);
    assert_eq!(
        drive(&mut bounded, &variables),
        drive(&mut unbounded, &variables)
    );
}

/// The payload size the chunk sizing charges is a true upper bound on the
/// payload's JSON, for worst-case escapes and extreme scalars.
#[test]
fn json_upper_bound_covers_the_serialized_payload() {
    let mut cases = payloads();
    cases.push(vars(&[
        (
            "\u{1}\u{1f}\"\\",
            Value::Str("\"\\\u{0}\u{7f}é😀".repeat(50)),
        ),
        ("n", Value::Null),
        ("i", Value::Int(i64::MIN)),
        ("d", Value::Double(-f64::MAX)),
        ("t", Value::Double(f64::MIN_POSITIVE)),
        (
            "m",
            Value::Map(vars(&[(
                "\u{2}",
                Value::List(vec![
                    Value::Bool(false),
                    Value::List(vec![]),
                    Value::Map(BTreeMap::new()),
                ]),
            )])),
        ),
    ]));
    for variables in cases {
        let actual = serde_json::to_vec(&variables).unwrap().len() as u64;
        assert!(
            actual <= Value::json_map_upper_bound(&variables),
            "{variables:?}"
        );
        for v in variables.values() {
            let actual = serde_json::to_vec(v).unwrap().len() as u64;
            assert!(actual <= v.json_bytes_upper_bound(), "{v:?}");
        }
    }
}

// ---- #2584 review: state-dependent recipient cost ------------------------

const WIDE: usize = 120;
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

/// A signal catch whose output mappings copy the payload into `MAPPINGS`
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

/// An interrupting signal boundary on a user task that also carries `WIDE`
/// timer boundaries: one trigger cancels every one of their timers.
fn many_boundaries() -> ProcessDefinition {
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .user_task("work")
        .end_event("end")
        .end_event("after")
        .connect("start", "work")
        .connect("work", "end")
        .connect("sig", "after")
        .signal_boundary_event("sig", "work", "all-clear");
    for i in 0..WIDE {
        let t = format!("tb{i}");
        b = b
            .timer_boundary_event(t.clone(), "work", 3_600_000)
            .connect(t, "after");
    }
    b.build().unwrap()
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

/// Each amplifying shape with the broadcast payload and the instance
/// variables that make its amplification dominate: teardown records are
/// payload-free, mapping copies are not — and a mapping can copy existing
/// variables even when the payload is empty.
type Shape = (
    &'static str,
    ProcessDefinition,
    BTreeMap<String, Value>,
    BTreeMap<String, Value>,
);

fn amplifying_shapes() -> Vec<Shape> {
    let blob = vars(&[("blob", Value::Str("\u{1}".repeat(8 * 1024)))]);
    let none = BTreeMap::new;
    vec![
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
        (
            "task with many boundaries",
            many_boundaries(),
            none(),
            none(),
        ),
        ("wide event-based gateway", wide_gateway(), none(), none()),
    ]
}

/// The summed state-dependent bound of every open subscription.
fn state_bound(engine: &Engine, variables: &BTreeMap<String, Value>) -> (u64, u64) {
    let payload = Value::json_map_upper_bound(variables);
    let costs: Vec<u64> = engine
        .state()
        .signal_subscriptions
        .values()
        .filter(|s| s.state == crate::state::MessageSubscriptionState::Open)
        .map(|s| engine.signal_recipient_cost(s, payload))
        .collect();
    (costs.iter().sum(), costs.into_iter().max().unwrap_or(0))
}

/// Red/green for the review finding: a recipient tearing down a large scope,
/// or copying the payload through many mappings, emits more than the static
/// per-recipient bound — and stays within its own state-dependent bound.
#[test]
fn amplifying_recipients_are_charged_their_state() {
    const N: usize = 3;
    for (shape, def, variables, instance_vars) in amplifying_shapes() {
        let static_bound = fanout_budget::recipient_bytes(
            Value::json_map_upper_bound(&variables),
            SIGNAL_PAYLOAD_COPIES_PER_RECIPIENT,
            SIGNAL_RECIPIENT_OVERHEAD_BYTES,
        );
        let mut engine = engine_with_vars(&def, N, u64::MAX, &instance_vars);
        let (bound, _) = state_bound(&engine, &variables);
        let commands = drive(&mut engine, &variables);
        assert_eq!(commands.len(), 1);
        assert_eq!(correlated(&commands[0]), N, "{shape}");
        let measured = journal_bytes(&commands[0]);
        assert!(
            measured > static_bound * N as u64,
            "{shape}: {measured} must exceed the static bound to exercise the finding"
        );
        assert!(
            measured <= bound,
            "{shape}: {measured} journal bytes exceed the state-dependent bound {bound}"
        );
    }
}

/// Chunks of amplifying recipients stay within the byte budget: the static
/// cost would have packed several into one chunk and overrun it.
#[test]
fn amplifying_recipients_split_within_the_budget() {
    const N: usize = 12;
    for (shape, def, variables, instance_vars) in amplifying_shapes() {
        let probe = engine_with_vars(&def, N, u64::MAX, &instance_vars);
        let (_, max) = state_bound(&probe, &variables);
        for budget in [max, 2 * max, 3 * max + 1] {
            let mut engine = engine_with_vars(&def, N, budget, &instance_vars);
            let commands = drive(&mut engine, &variables);
            assert!(commands.len() > 1, "{shape}: split");
            let mut total = 0;
            for out in &commands {
                let bytes = journal_bytes(out);
                assert!(bytes <= budget, "{shape}: chunk {bytes} > budget {budget}");
                total += correlated(out);
            }
            assert_eq!(total, N, "{shape}: every recipient exactly once");
        }
    }
}
