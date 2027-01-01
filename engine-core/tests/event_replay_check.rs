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
    let run = |stop_after: Option<u64>, state_every: u64| {
        let mut engine = Engine::new();
        let mut records = Vec::new();
        let opts = runner::RunOptions {
            stop_after,
            state_every,
            ..Default::default()
        };
        let entries = runner::read_corpus(jsonl.as_bytes()).unwrap();
        runner::run(&mut engine, entries, &opts, &mut records).unwrap();
        (records, runner::save_snapshot(&engine).unwrap())
    };
    // A checkpoint after every entry, as `scripts/determinism-ci.sh` runs it.
    let (records, live) = run(None, 1);
    let (_, base) = run(Some(base_at), 0);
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

/// Rewrites the first (`first`) or last recorded event of `kind` that
/// `pick` accepts with `edit`, keeping its serde shape: the replayed state then
/// differs from the state the live engine reached, which is exactly what a
/// changed `state::apply` meaning produces.
fn tamper(
    input: &mut check::Input,
    kind: &str,
    first: bool,
    pick: impl Fn(&serde_json::Value) -> bool,
    edit: impl Fn(&mut serde_json::Value),
) {
    let text = String::from_utf8(std::mem::take(&mut input.records)).unwrap();
    let mut lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let mut targets: Vec<&mut serde_json::Value> = lines
        .iter_mut()
        .filter_map(|v| v.get_mut("events").and_then(|e| e.as_array_mut()))
        .flat_map(|events| events.iter_mut())
        .filter_map(|e| e.get_mut(kind))
        .filter(|b| pick(b))
        .collect();
    let target = if first {
        targets.first_mut()
    } else {
        targets.last_mut()
    };
    edit(target.unwrap_or_else(|| panic!("no matching {kind} in the records")));
    input.records = lines
        .iter()
        .map(|v| format!("{v}\n"))
        .collect::<String>()
        .into_bytes();
}

fn bump(field: &'static str) -> impl Fn(&mut serde_json::Value) {
    move |b| {
        let n = b[field].as_u64().unwrap();
        b[field] = serde_json::json!(n + 1);
    }
}

#[test]
fn changed_event_meaning_is_detected() {
    let mut input = generate();
    // The LAST such event, so no later event overwrites its effect.
    tamper(
        &mut input,
        "JobRetriesUpdated",
        false,
        |_| true,
        bump("retries"),
    );
    let err = check::run(&input).unwrap_err();
    assert!(err.contains("retries"), "{err}");
}

/// A wrong effect a later event erases (the corpus creates, updates, then
/// deletes cluster variable `region`) is still detected: the check compares
/// after every entry, not only the final state.
#[test]
fn erased_wrong_value_is_detected() {
    let mut input = generate();
    tamper(
        &mut input,
        "ClusterVariableUpdated",
        true,
        |b| b["name"] == "region",
        |b| b["value"] = serde_json::json!({"Str": "tampered"}),
    );
    let err = check::run(&input).unwrap_err();
    assert!(err.contains("tampered"), "{err}");
}

/// A wrong lease deadline on a durable lock that later expires is detected
/// before the expiry removes it.
#[test]
fn expired_wrong_deadline_is_detected() {
    let mut input = generate();
    tamper(
        &mut input,
        "JobActivated",
        true,
        |b| b["durable"] == true,
        bump("deadline"),
    );
    let err = check::run(&input).unwrap_err();
    assert!(err.contains("deadline"), "{err}");
}

#[test]
fn missing_checkpoint_is_refused() {
    let mut input = generate();
    let text = String::from_utf8(std::mem::take(&mut input.records)).unwrap();
    let mut dropped = false;
    input.records = text
        .lines()
        .filter(|l| {
            let drop = !dropped && l.contains("\"state\"");
            dropped |= drop;
            !drop
        })
        .flat_map(|l| [l, "\n"])
        .collect::<String>()
        .into_bytes();
    let err = check::run(&input).unwrap_err();
    assert!(err.contains("lack a state checkpoint"), "{err}");
}

#[test]
fn missing_area_is_detected() {
    let mut input = generate();
    let text = String::from_utf8(std::mem::take(&mut input.records)).unwrap();
    input.records = text
        .lines()
        .map(|l| {
            if l.contains("\"IdentityChanged\"") && !l.contains("\"state\"") {
                // The entry stays (its checkpoint follows it), its events go.
                let v: serde_json::Value = serde_json::from_str(l).unwrap();
                format!("{}\n", serde_json::json!({"i": v["i"], "err": "dropped"}))
            } else {
                format!("{l}\n")
            }
        })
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

/// The snapshot projection omits `serde(skip)` indexes, so a replay that
/// leaves an index wrong while the persisted state is right must still fail
/// (review of https://github.com/nanobpm/nano-bpm/pull/4350).
#[test]
fn wrong_index_alone_is_detected() {
    let input = generate();
    let live = Engine::from_snapshot(serde_json::from_slice(&input.live).unwrap());
    let rebuilt = live.state().clone();
    check::check_indexes("same", live.state(), &rebuilt).unwrap();
    // A due-timer entry whose timer the persisted state does not hold.
    let mut broken = rebuilt.clone();
    broken.armed_timers_by_due.insert((1, u64::MAX));
    let err = check::check_indexes("broken", &broken, &rebuilt).unwrap_err();
    assert!(err.contains("armed_timers_by_due"), "{err}");
    // A parent -> child entry the persisted state does not hold.
    let mut broken = rebuilt.clone();
    broken
        .children_by_parent
        .insert(u64::MAX, Default::default());
    let err = check::check_indexes("broken", &broken, &rebuilt).unwrap_err();
    assert!(err.contains("children_by_parent"), "{err}");
}
