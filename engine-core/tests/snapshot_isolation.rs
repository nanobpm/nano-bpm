//! Workload-level snapshot isolation for the persistent engine state (#3578).
//!
//! `Engine::snapshot()` is O(1): it shares every `SharedMap` node with the
//! live engine (#3220). Each snapshot taken here is then held while the engine
//! keeps running a workload that splits, merges and rewrites the shared trees
//! (instance creation, job activation and completion, variable writes,
//! instance teardown). Every held snapshot must still serialize to the exact
//! bytes it had at capture, and restore to an engine equal to the state at
//! capture: no later write may leak into a snapshot through a shared node.

#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;

use nanobpmn_engine_core::{Command, Engine, EngineSnapshot, Event, ProcessBuilder, Value};

const T0: u64 = 1_700_000_000_000;

fn bytes(snap: &EngineSnapshot) -> Vec<u8> {
    serde_json::to_vec(snap).expect("snapshot serializes")
}

fn vars(i: u64) -> BTreeMap<String, Value> {
    [("i", i as i64), ("z", 1)]
        .into_iter()
        .map(|(k, v)| (k.to_string(), Value::Int(v)))
        .collect()
}

fn deploy(engine: &mut Engine) {
    let def = ProcessBuilder::new("fan")
        .start_event("s")
        .parallel_gateway("split")
        .service_task("a", "type-a")
        .service_task("b", "type-b")
        .parallel_gateway("join")
        .end_event("e")
        .connect("s", "split")
        .connect("split", "a")
        .connect("split", "b")
        .connect("a", "join")
        .connect("b", "join")
        .connect("join", "e")
        .build()
        .expect("build");
    engine
        .apply_command_at(Command::DeployProcess(def), T0)
        .expect("deploy");
}

/// One workload round: start `n` instances, write variables on some live
/// ones, then activate and complete a batch of each job type (finishing
/// instances, so their entries are removed from every index).
fn round(engine: &mut Engine, now: &mut u64, next_i: &mut u64, live: &mut Vec<u64>, n: u64) {
    for _ in 0..n {
        *now += 1;
        let events = engine
            .apply_command_at(Command::create_instance_with("fan", vars(*next_i)), *now)
            .expect("create");
        *next_i += 1;
        for e in events {
            if let Event::ProcessInstanceCreated { instance_key, .. } = e {
                live.push(instance_key);
            }
        }
    }
    for (j, &key) in live.iter().enumerate().step_by(3) {
        *now += 1;
        let mut v = BTreeMap::new();
        v.insert(format!("w{j}"), Value::Int(j as i64));
        // The instance may already have completed; a rejection is fine.
        let _ = engine.apply_command_at(Command::set_variables(key, v), *now);
    }
    for job_type in ["type-a", "type-b"] {
        *now += 1;
        let activated = engine
            .apply_command_at(
                Command::activate_jobs(job_type, "w", 40, 60_000, *now),
                *now,
            )
            .expect("activate");
        let jobs: Vec<u64> = activated
            .iter()
            .filter_map(|e| match e {
                Event::JobActivated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .collect();
        for job in jobs {
            *now += 1;
            engine
                .apply_command_at(Command::complete_job(job), *now)
                .expect("complete");
        }
    }
}

#[test]
fn held_snapshots_stay_frozen_under_a_mutating_workload() {
    let mut engine = Engine::new();
    deploy(&mut engine);
    let (mut now, mut next_i, mut live) = (T0, 0u64, Vec::new());
    // (held snapshot, its bytes at capture, the state at capture)
    let mut held = Vec::new();
    for r in 0..12u64 {
        // Vary the batch so trees grow past and shrink back across node
        // capacity boundaries between captures.
        let n = [5, 70, 33, 1, 120, 2, 64, 31, 90, 0, 40, 8][r as usize];
        round(&mut engine, &mut now, &mut next_i, &mut live, n);
        let snap = engine.snapshot();
        let at_capture = bytes(&snap);
        held.push((snap, at_capture, engine.state().clone()));
        // Every earlier snapshot is still exactly as it was captured.
        for (k, (snap, at_capture, _)) in held.iter().enumerate() {
            assert!(
                bytes(snap) == *at_capture,
                "snapshot {k} changed after round {r}"
            );
        }
    }
    assert!(
        engine.state().instances.len() > 64,
        "workload must build multi-level trees"
    );
    // Restoring a held snapshot yields the state at capture, not the live one.
    for (k, (snap, at_capture, state)) in held.into_iter().enumerate() {
        let restored = Engine::from_snapshot(snap);
        assert!(
            restored.state() == &state,
            "snapshot {k} restores to its capture state"
        );
        // The capture-time bytes restore to the same engine as the held one.
        let decoded: EngineSnapshot = serde_json::from_slice(&at_capture).expect("decodes");
        assert!(
            Engine::from_snapshot(decoded).state() == restored.state(),
            "snapshot {k}: capture bytes and held snapshot restore identically"
        );
    }
}
