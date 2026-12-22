//! Fixture generator for the #2370 cross-release replica test
//! (`budget_semantics_cross_release_events_and_keys_match_previous_release`
//! in `server/crates/nano-server-raft/src/raft/tests.rs`).
//!
//! Compiled by `gen.sh` against the PREVIOUS release's `engine-core` (the
//! pre-#2370 source, extracted from git), it applies the cross-release command
//! log exactly as a previous-release replica's Raft apply does
//! (`Engine::with_partition(0)` + `apply_command_records_stamped_at`) and
//! prints the commands and the events each produced as JSON.
use std::collections::BTreeMap;

use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

/// Must match `budget_call_chain` / `BUDGET` in the raft test.
const CHAIN: usize = 8;
const BUDGET: u32 = 12;

fn main() {
    let mut child = ProcessBuilder::new("chain-child").start_event("cs");
    let mut prev = "cs".to_string();
    for i in 0..CHAIN {
        let id = format!("t{i}");
        child = child.exclusive_gateway(&id).connect(&prev, &id);
        prev = id;
    }
    let child = child.end_event("ce").connect(&prev, "ce").build().unwrap();
    let parent = ProcessBuilder::new("chain-parent")
        .start_event("ps")
        .call_activity("call", "chain-child")
        .end_event("pe")
        .connect("ps", "call")
        .connect("call", "pe")
        .build()
        .unwrap();
    let log: Vec<(Command, u64)> = vec![
        (Command::DeployProcess(child), 1),
        (Command::DeployProcess(parent), 1),
        (Command::create_instance("chain-parent"), 3),
    ];
    let mut engine = Engine::with_partition(0);
    engine.set_activation_budget_for_test(BUDGET);
    let mut entries = Vec::new();
    for (command, now) in log {
        let command_json = serde_json::to_value(&command).unwrap();
        let events: Vec<_> = engine
            .apply_command_records_stamped_at(command, now, None, &BTreeMap::new())
            .unwrap()
            .into_iter()
            .map(|r| serde_json::to_value(&r.event).unwrap())
            .collect();
        entries.push(serde_json::json!({ "now": now, "command": command_json, "events": events }));
    }
    println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "entries": entries })).unwrap());
}
