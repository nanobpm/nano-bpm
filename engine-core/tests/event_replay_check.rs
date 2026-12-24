//! Self-tests for the cross-release event replay check (ADR 0074 section 1,
//! #4334). CI runs the check against the previous release
//! (`scripts/determinism-ci.sh prev-release`); these run the same comparison
//! in process on records this build generates, so the gate itself is guarded:
//!
//! * green: this build's own records rebuild its live state, through
//!   snapshot + tail and through a full replay;
//! * red: a changed event meaning (a recorded event whose effect differs from
//!   the one the live engine applied) is detected, and so is a corpus that
//!   stops exercising a required area.

#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

#[path = "../examples/event_replay_check/check.rs"]
mod check;
#[path = "../examples/determinism/corpus.rs"]
#[allow(dead_code)]
mod corpus;
#[path = "../examples/determinism/runner.rs"]
#[allow(dead_code)]
mod runner;

use nanobpmn_engine_core::Engine;

const RANDOM: usize = 16;

/// Runs the corpus on this build like the previous release does in CI.
fn generate() -> check::Input {
    let (entries, labels) = corpus::build_labeled(RANDOM);
    let jsonl = corpus::to_jsonl(&entries, &labels);
    let total = runner::read_corpus(jsonl.as_bytes()).unwrap().len() as u64;
    let base_at = total / 2;
    let run = |stop_after: Option<u64>| {
        let mut engine = Engine::new();
        let mut records = Vec::new();
        let opts = runner::RunOptions {
            stop_after,
            ..Default::default()
        };
        let entries = runner::read_corpus(jsonl.as_bytes()).unwrap();
        runner::run(&mut engine, entries, &opts, &mut records).unwrap();
        (records, runner::save_snapshot(&engine).unwrap())
    };
    let (records, live) = run(None);
    let (_, base) = run(Some(base_at));
    check::Input {
        records,
        base,
        base_at,
        live,
    }
}

#[test]
fn own_records_rebuild_live_state() {
    let report = check::run(&generate()).unwrap();
    assert!(report.contains("both equal"), "{report}");
}

/// Changes one recorded event's effect while keeping its serde shape: the
/// replayed state then differs from the state the live engine reached, which
/// is exactly what a changed `state::apply` meaning produces.
fn tamper(input: &mut check::Input, kind: &str, field: &str) {
    let text = String::from_utf8(std::mem::take(&mut input.records)).unwrap();
    let mut lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // The LAST such event, so no later event overwrites its effect.
    let mut done = false;
    'outer: for v in lines.iter_mut().rev() {
        if let Some(events) = v.get_mut("events").and_then(|e| e.as_array_mut()) {
            for e in events.iter_mut().rev() {
                if let Some(n) = e.get_mut(kind).and_then(|b| b.get_mut(field)) {
                    *n = serde_json::json!(n.as_u64().unwrap() + 1);
                    done = true;
                    break 'outer;
                }
            }
        }
    }
    assert!(done, "no {kind}.{field} in the records");
    input.records = lines
        .iter()
        .map(|v| format!("{v}\n"))
        .collect::<String>()
        .into_bytes();
}

#[test]
fn changed_event_meaning_is_detected() {
    let mut input = generate();
    tamper(&mut input, "JobRetriesUpdated", "retries");
    let err = check::run(&input).unwrap_err();
    assert!(err.contains("retries"), "{err}");
}

#[test]
fn missing_area_is_detected() {
    let mut input = generate();
    let text = String::from_utf8(std::mem::take(&mut input.records)).unwrap();
    input.records = text
        .lines()
        .filter(|l| !l.contains("\"IdentityChanged\""))
        .flat_map(|l| [l, "\n"])
        .collect::<String>()
        .into_bytes();
    let err = check::run(&input).unwrap_err();
    assert!(err.contains("no longer exercises: identity"), "{err}");
}

#[test]
fn reused_key_is_detected() {
    let mut input = generate();
    let mut live: serde_json::Value = serde_json::from_slice(&input.live).unwrap();
    let next = live["next_local"].as_u64().unwrap();
    live["next_local"] = serde_json::json!(next + 1_000_000_000);
    input.live = serde_json::to_vec(&live).unwrap();
    let err = check::run(&input).unwrap_err();
    assert!(err.contains("would re-mint a live key"), "{err}");
}
