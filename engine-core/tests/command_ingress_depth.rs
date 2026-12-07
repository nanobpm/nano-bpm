//! #2390 budget audit: the depth budget for engine command payloads.
//!
//! Engine commands (and the variables they carry) enter the engine as JSON —
//! over HTTP, through the wasm `TestEngine` and from the journal. The engine
//! `Value` is recursive, so a payload nested far beyond the evaluation depth
//! would overflow the stack in any recursive walk (clone, drop, serialize).
//! The bound is serde_json's recursion limit on decode; this pins it, so a
//! decoder change that lifts it (`disable_recursion_limit`) fails here.
#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;

use nanobpmn_engine_core::{
    decode_event_json, feel, value_from_json, Command, Engine, EngineError, EngineSnapshot, Event,
    ProcessBuilder, Value, MAX_STORED_VALUE_DEPTH,
};

const WORKER_STACK: usize = 2 * 1024 * 1024;

fn on_worker_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

/// A `Value` list nested `depth` deep, in the engine's externally tagged
/// encoding (`{"List":[...]}`).
fn nested(depth: usize) -> String {
    format!(
        "{}{{\"Int\":1}}{}",
        "{\"List\":[".repeat(depth),
        "]}".repeat(depth)
    )
}

#[test]
fn deeply_nested_command_variables_are_refused_on_decode() {
    let json = format!(
        r#"{{"SetVariables":{{"scope_key":1,"variables":{{"v":{}}},"local":false}}}}"#,
        nested(100_000)
    );
    let r = on_worker_stack(move || serde_json::from_str::<Command>(&json).map(|_| ()));
    let err = r.unwrap_err().to_string();
    assert!(err.contains("recursion limit"), "{err}");
}

#[test]
fn moderately_nested_command_variables_still_decode() {
    let json = format!(
        r#"{{"SetVariables":{{"scope_key":1,"variables":{{"v":{}}},"local":false}}}}"#,
        nested(32)
    );
    serde_json::from_str::<Command>(&json).unwrap();
}

#[test]
fn deeply_nested_journal_event_variables_are_refused_on_decode() {
    let json = format!(
        r#"{{"VariablesUpdated":{{"instance_key":1,"variables":{{"v":{}}}}}}}"#,
        nested(100_000)
    );
    let r = on_worker_stack(move || decode_event_json(&json).map(|_| ()));
    assert!(r.is_err());
}

fn value_of_depth(depth: usize) -> Value {
    let mut v = Value::Int(1);
    for _ in 1..depth {
        v = Value::List(vec![v]);
    }
    v
}

fn engine_with_waiting_instance() -> Engine {
    let def = ProcessBuilder::new("p")
        .start_event("start")
        .user_task("task")
        .end_event("end")
        .connect("start", "task")
        .connect("task", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
}

fn vars(v: Value) -> BTreeMap<String, Value> {
    BTreeMap::from([("v".to_string(), v)])
}

/// Every value FEEL may produce must survive the journal round trip: a value
/// the evaluator accepts but the decoder refuses would be written to the
/// journal and then fail replay (the #1065 class). Deeper results are refused
/// at the FEEL boundary instead.
#[test]
fn every_feel_result_the_engine_accepts_round_trips_through_the_journal() {
    for depth in [
        MAX_STORED_VALUE_DEPTH - 1,
        MAX_STORED_VALUE_DEPTH + 1,
        feel::MAX_NESTING_DEPTH - 2,
    ] {
        let expr = format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
        let r = on_worker_stack(move || feel::eval(&expr, &BTreeMap::new()));
        if depth + 1 > MAX_STORED_VALUE_DEPTH {
            let err = r.unwrap_err().0;
            assert!(err.contains("maximum stored depth"), "{depth}: {err}");
            continue;
        }
        let event = Event::VariablesUpdated {
            instance_key: 1,
            variables: vars(r.unwrap()),
        };
        let line = serde_json::to_string(&event).unwrap();
        let back = on_worker_stack(move || decode_event_json(&line).map_err(|e| e.to_string()));
        assert_eq!(back.unwrap(), event);
    }
}

/// The HTTP surface decodes plain JSON up to serde's own limit, and plain
/// JSON nests half as deep as the journal's tagged encoding: a command value
/// past the stored bound is refused before it can reach the journal.
#[test]
fn a_command_value_past_the_stored_depth_is_refused() {
    let mut engine = engine_with_waiting_instance();
    let err = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(value_of_depth(MAX_STORED_VALUE_DEPTH + 1)),
        ))
        .unwrap_err();
    assert_eq!(
        err,
        EngineError::ValueTooDeep {
            max: MAX_STORED_VALUE_DEPTH
        }
    );
    // Plain JSON at the HTTP decoder's limit converts to such a value.
    let plain = format!("{}1{}", "[".repeat(100), "]".repeat(100));
    let json: serde_json::Value = serde_json::from_str(&plain).unwrap();
    assert!(value_from_json(&json).depth_exceeds(MAX_STORED_VALUE_DEPTH));
}

/// A value at the stored bound is accepted and survives both persistence
/// paths: the journal record and the engine snapshot.
#[test]
fn a_command_value_at_the_stored_depth_survives_journal_and_snapshot() {
    let mut engine = engine_with_waiting_instance();
    let events = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(value_of_depth(MAX_STORED_VALUE_DEPTH)),
        ))
        .unwrap();
    on_worker_stack(move || {
        for event in &events {
            let line = serde_json::to_string(event).unwrap();
            assert_eq!(&decode_event_json(&line).unwrap(), event);
        }
    });
    let snapshot = serde_json::to_string(&engine.snapshot()).unwrap();
    on_worker_stack(move || {
        serde_json::from_str::<EngineSnapshot>(&snapshot).unwrap();
    });
}

/// Every command carrying values is visited by the bounds check: a deep value
/// in any of them is refused.
#[test]
fn every_value_carrying_command_is_depth_checked() {
    let deep = || vars(value_of_depth(MAX_STORED_VALUE_DEPTH + 1));
    let commands = [
        Command::create_instance_with("p", deep()),
        Command::complete_job_with(1, deep()),
        Command::complete_user_task_with(1, deep()),
        Command::set_variables(1, deep()),
    ];
    for c in commands {
        assert!(c.payload_value_too_deep(), "{c:?}");
    }
}

/// Reference depth (a scalar is 1, each enclosing list/context adds one).
fn reference_depth(v: &Value) -> usize {
    match v {
        Value::List(items) => 1 + items.iter().map(reference_depth).max().unwrap_or(0),
        Value::Map(entries) => 1 + entries.values().map(reference_depth).max().unwrap_or(0),
        _ => 1,
    }
}

/// Every value tree of up to `depth` levels with up to two children per
/// collection, mixing lists, contexts and scalars.
fn shapes(depth: usize) -> Vec<Value> {
    let mut out = vec![Value::Null, Value::Int(1)];
    if depth <= 1 {
        return out;
    }
    let inner = shapes(depth - 1);
    out.push(Value::List(vec![]));
    out.push(Value::Map(BTreeMap::new()));
    for a in &inner {
        out.push(Value::List(vec![a.clone()]));
        let mut m = BTreeMap::new();
        m.insert("a".to_string(), a.clone());
        out.push(Value::Map(m.clone()));
        for b in inner.iter().take(6) {
            out.push(Value::List(vec![b.clone(), a.clone()]));
            m.insert("b".to_string(), b.clone());
            out.push(Value::Map(m.clone()));
        }
    }
    out
}

#[test]
fn depth_exceeds_matches_reference_depth_exhaustively() {
    // #2390: depth_exceeds walks with one iterator frame per nesting level
    // (scratch bounded by depth, not width). Pin it against the recursive
    // definition over every small shape and every threshold.
    for v in shapes(4) {
        let d = reference_depth(&v);
        for max in 0..=6 {
            assert_eq!(v.depth_exceeds(max), d > max, "{v:?} max={max}");
        }
    }
    // Wide and shallow: a sibling's depth must not leak into the next.
    let wide = Value::List(vec![
        Value::List(vec![Value::List(vec![Value::Int(1)])]),
        Value::Int(2),
        Value::List(vec![]),
    ]);
    assert!(!wide.depth_exceeds(4));
    assert!(wide.depth_exceeds(3));
    let flat = Value::List((0..100_000).map(Value::Int).collect());
    assert!(!flat.depth_exceeds(2));
    assert!(flat.depth_exceeds(1));
}
