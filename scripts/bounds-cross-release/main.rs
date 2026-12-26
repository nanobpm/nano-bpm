//! Fixture generator for the #2390 cross-release replica test
//! (`input_bounds_cross_release_events_and_keys_match_previous_release` in
//! `server/crates/nano-server-raft/src/raft/tests.rs`).
//!
//! Compiled by `gen.sh` against the PREVIOUS release's `engine-core` (the
//! pre-#2390 source, extracted from git), it applies a command log with one
//! command just above each limit the budget audit added, exactly as a
//! previous-release replica's Raft apply does (`Engine::with_partition(0)` +
//! `apply_command_records_stamped_at`), and prints the commands and the events
//! each produced as JSON. The raft test reads the commands back from the
//! fixture, so the log has a single source.
use std::collections::BTreeMap;

use nanobpmn_engine_core::{Command, Engine, IoMapping, Mapping, ProcessBuilder, Value};

/// The stored-depth bound #2390 introduced (`MAX_STORED_VALUE_DEPTH`).
const DEPTH: usize = 48;

fn mapping_process(id: &str, source: String, target: String) -> Command {
    let def = ProcessBuilder::new(id)
        .start_event("s")
        .service_task("t", "work")
        .with_io(
            "t",
            IoMapping {
                inputs: vec![Mapping { source, target }],
                outputs: Vec::new(),
            },
        )
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    Command::DeployProcess(def)
}

fn main() {
    let mut deep = Value::Int(1);
    for _ in 0..DEPTH {
        deep = Value::List(vec![deep]);
    }
    let wait = ProcessBuilder::new("wait")
        .start_event("s")
        .user_task("u")
        .end_event("e")
        .connect("s", "u")
        .connect("u", "e")
        .build()
        .unwrap();
    let log: Vec<Command> = vec![
        Command::DeployProcess(wait),
        // A FEEL result one level past the stored depth.
        mapping_process(
            "feel-deep",
            format!("={}1{}", "[".repeat(DEPTH), "]".repeat(DEPTH)),
            "r".to_string(),
        ),
        // A dotted IO target composing one level past the stored depth.
        mapping_process("io-deep", "=1".to_string(), vec!["a"; DEPTH + 1].join(".")),
        // A default `sort` whose comparisons exceed the step budget once charged.
        mapping_process(
            "sort-steps",
            "=count(sort(for i in 1..1000 return s + string(i)))".to_string(),
            "r".to_string(),
        ),
        // Clock text just above the clock-length bound.
        mapping_process("clock-long", "=string(time(t))".to_string(), "r".to_string()),
        Command::create_instance_with("feel-deep", BTreeMap::new()),
        Command::create_instance_with("io-deep", BTreeMap::new()),
        Command::create_instance_with(
            "sort-steps",
            BTreeMap::from([("s".to_string(), Value::Str("a".repeat(4_000)))]),
        ),
        Command::create_instance_with(
            "clock-long",
            BTreeMap::from([(
                "t".to_string(),
                Value::Str(format!("00:00:00{}", "-".repeat(60))),
            )]),
        ),
        // A command value one level past the stored depth.
        Command::create_instance_with("wait", BTreeMap::from([("v".to_string(), deep)])),
    ];
    let mut engine = Engine::with_partition(0);
    let mut entries = Vec::new();
    for (i, command) in log.into_iter().enumerate() {
        let now = 1 + i as u64;
        let command_json = serde_json::to_value(&command).unwrap();
        let events: Vec<_> = engine
            .apply_command_records_stamped_at(command, now, None, &BTreeMap::new())
            .unwrap()
            .into_iter()
            .map(|r| serde_json::to_value(&r.event).unwrap())
            .collect();
        entries.push(serde_json::json!({ "now": now, "command": command_json, "events": events }));
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({ "entries": entries })).unwrap()
    );
}
