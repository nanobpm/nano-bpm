//! Rollout and recovery safety of the stranded-completion repair (#2145,
//! follow-up of #2087 / https://github.com/nanobpm/nano-bpm/pull/2104;
//! consolidated into table-driven scenarios by #2178).
//!
//! `Command::RecoverStrandedCompletions` changes durable state that Raft
//! replicates and that the hot/cold tiers hold. The multi-replica properties
//! are ONE table (`SCENARIOS`): eviction before repair. Each row replays one
//! log on replicas with every cache layout an earlier binary can leave
//! (resident, completed child evicted, child or parent cold) and every
//! restart position (a snapshot restart after each entry), with the cold tier
//! retained on disk across the recovery restart, and asserts byte-identical
//! events and settled snapshots. The remaining tests pin single properties:
//! output vocabulary, the fail-closed net, the legacy wire shape, and
//! eviction pins.
//!
//! # Upgrade boundary, no capability gate
//!
//! The repair and its events (`CallReleaseOutputsRetained`,
//! `CallReleaseStarted`) ship inside the single v0.16.0 upgrade boundary: an
//! all-nodes-same-version (quiesced) upgrade, with no rolling upgrade across
//! it and no capability gate or latch (RELEASE.md). An older binary therefore
//! never applies an entry this build writes. The leader decides every release
//! (`call_releases`) and every replica applies that decision as written,
//! without consulting local evidence, so any layout, restart history or later
//! eviction converges byte for byte. An output-consuming lost release with no
//! retained output fails closed on every replica alike.

#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

#[path = "../examples/determinism/runner.rs"]
#[allow(dead_code)]
mod runner;

use std::collections::{BTreeMap, BTreeSet};

use nanobpmn_engine_core::{
    Command, Engine, Event, InstanceSnapshot, Key, ProcessBuilder, ProcessDefinition,
    ProcessInstanceState, Value, STRANDED_AUDIT_BUDGET,
};

fn child_model() -> ProcessDefinition {
    ProcessBuilder::new("ic")
        .start_event("s")
        .service_task("work", "work")
        .end_event("ic_end")
        .connect("s", "work")
        .connect("work", "ic_end")
        .build()
        .unwrap()
}

fn parent_model(propagate_child_output: bool) -> ProcessDefinition {
    ProcessBuilder::new("feature")
        .start_event("start")
        .call_activity_with_propagation("implement", "ic", true, propagate_child_output)
        .service_task("after", "after-job")
        .end_event("end")
        .connect("start", "implement")
        .connect("implement", "after")
        .connect("after", "end")
        .build()
        .unwrap()
}

/// Where the child's completion cascade was cut (#2087's two stranded shapes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    /// The child's token rests on its plain end event.
    ChildOnEndEvent,
    /// The child completed but never released its parent's call activity.
    ChildCompletedParentParked,
    /// The child's output was retained but the child had not yet completed.
    ChildOutputRetained,
    /// Nothing lost: the healthy reference run.
    None,
}

/// Every repairable stranded shape, with whether the call activity consumes
/// the child's output. A completed child has already dropped its variables,
/// so the lost release is only repairable when the parent consumes none of
/// them (#2145, see `a_lost_release_that_would_drop_child_output_fails_closed`).
const CUTS: [(Cut, bool); 2] = [
    (Cut::ChildOnEndEvent, true),
    (Cut::ChildCompletedParentParked, false),
];

struct History {
    events: Vec<Event>,
    child: Key,
    parent: Key,
}

/// Runs the parent/child pair until the child's job completes, keeping the
/// completion's events only up to `cut`. The parent already holds a
/// `result` the child's output overwrites, so the release REPLACES output.
fn history(cut: Cut, propagate_child_output: bool) -> History {
    history_with_backlog(cut, propagate_child_output, 0)
}

/// A healthy, untouched instance parked on a service task (backlog filler).
fn backlog_model() -> ProcessDefinition {
    ProcessBuilder::new("bk")
        .start_event("s")
        .service_task("t", "bk-work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap()
}

/// [`history`], preceded by `backlog` healthy instances whose keys all sort
/// BEFORE the parent/child pair, so a rotating audit window starting after
/// the backlog's first [`STRANDED_AUDIT_BUDGET`] keys cannot see the pair.
fn history_with_backlog(cut: Cut, propagate_child_output: bool, backlog: usize) -> History {
    let mut engine = Engine::new();
    let mut events = Vec::new();
    if backlog > 0 {
        events.extend(
            engine
                .apply_command(Command::DeployProcess(backlog_model()))
                .unwrap(),
        );
        for _ in 0..backlog {
            events.extend(
                engine
                    .apply_command(Command::create_instance("bk"))
                    .unwrap(),
            );
        }
    }
    events.extend(
        engine
            .apply_command(Command::DeployProcess(child_model()))
            .unwrap(),
    );
    events.extend(
        engine
            .apply_command(Command::DeployProcess(parent_model(propagate_child_output)))
            .unwrap(),
    );
    let created = engine
        .apply_command(Command::create_instance_with(
            "feature",
            BTreeMap::from([("result".to_string(), Value::Str("legacy".into()))]),
        ))
        .unwrap();
    let key_of = |pid: &str| {
        created
            .iter()
            .find_map(|e| match e {
                Event::ProcessInstanceCreated {
                    instance_key,
                    process_id,
                    ..
                } if process_id == pid => Some(*instance_key),
                _ => None,
            })
            .unwrap()
    };
    let (child, parent) = (key_of("ic"), key_of("feature"));
    events.extend(created);
    events.extend(
        engine
            .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
            .unwrap(),
    );
    let job = events
        .iter()
        .find_map(|e| match e {
            Event::JobCreated {
                job_key, job_type, ..
            } if job_type == "work" => Some(*job_key),
            _ => None,
        })
        .unwrap();
    let tail = engine
        .apply_command(Command::complete_job_with(
            job,
            BTreeMap::from([("result".to_string(), Value::Int(42))]),
        ))
        .unwrap();
    let keep = match cut {
        Cut::None => tail.len(),
        Cut::ChildOutputRetained => {
            1 + tail
                .iter()
                .position(|e| matches!(e, Event::CallReleaseOutputsRetained { .. }))
                .unwrap()
        }
        Cut::ChildOnEndEvent => {
            1 + tail
                .iter()
                .position(|e| {
                    matches!(e, Event::ElementActivated { instance_key, element_id, .. }
                        if *instance_key == child && element_id == "ic_end")
                })
                .unwrap()
        }
        Cut::ChildCompletedParentParked => {
            1 + tail
                .iter()
                .position(|e| {
                    matches!(e, Event::ProcessInstanceCompleted { instance_key }
                        if *instance_key == child)
                })
                .unwrap()
        }
    };
    events.extend(tail.into_iter().take(keep));
    History {
        events,
        child,
        parent,
    }
}

/// `h` as a previous-release binary journaled it: before #2118 no
/// completion retained the child's output for its parent's release.
fn legacy(mut h: History) -> History {
    h.events
        .retain(|e| !matches!(e, Event::CallReleaseOutputsRetained { .. }));
    h
}

fn replica(h: &History) -> Engine {
    let mut engine = Engine::new();
    engine.apply_replayed_events(h.events.clone());
    engine
}

fn parent_released(engine: &Engine, parent: Key) -> bool {
    engine
        .pending_jobs()
        .iter()
        .any(|j| j.job_type == "after-job" && j.instance_key == parent)
}

/// The leader's repair decision.
fn repair_command(engine: &mut Engine) -> Command {
    engine.stranded_completion_command().unwrap()
}

fn recover(engine: &mut Engine) -> Vec<Event> {
    let command = repair_command(engine);
    engine.apply_command(command).unwrap()
}

/// The call-activity element instance `child` was spawned from.
fn call_eik(engine: &Engine, child: Key) -> Key {
    engine
        .instance(child)
        .and_then(|i| i.parent_element_instance_key)
        .unwrap()
}

fn state_json(engine: &Engine) -> serde_json::Value {
    serde_json::to_value(engine.snapshot()).unwrap()
}

// ---- 3. eviction independence ---------------------------------------------

/// Forces every eviction the host can run between commands: completed
/// instances are evicted and every spillable instance is lifted to cold.
/// Returns the cold snapshots so the host can page them back in.
fn force_eviction(engine: &mut Engine) -> Vec<InstanceSnapshot> {
    engine.evict_completed();
    let spillable = engine.cold_spillable_instances(usize::MAX);
    spillable
        .into_iter()
        .filter_map(|k| engine.snapshot_instance(k))
        .collect()
}

#[test]
fn repair_is_independent_of_eviction_after_it() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let mut engine = replica(&h);
        let command = repair_command(&mut engine);
        engine.apply_command(command.clone()).unwrap();
        // Evicting right after the repair cannot undo it, and nothing is
        // re-detected (no double release on a later scan).
        let cold = force_eviction(&mut engine);
        assert!(
            engine.stranded_completion_candidates().is_empty(),
            "{cut:?}"
        );
        for snapshot in cold {
            engine.rehydrate_instance(snapshot);
        }
        assert!(
            engine.stranded_completion_candidates().is_empty(),
            "{cut:?}"
        );
        assert!(parent_released(&engine, h.parent), "{cut:?}");
        // A replayed repair after eviction is a no-op.
        let again = engine.apply_command(command).unwrap();
        assert!(again.is_empty(), "{cut:?}: {again:?}");
    }
}

/// In a pre-#2118 journal (no retained release record) the completed child
/// of a still-parked parent is the only record of the lost release: no eviction path may drop it (or spill its parent) until
/// the parent's call activity is released.
#[test]
fn a_completed_child_awaiting_release_survives_every_eviction_path() {
    let h = legacy(history(Cut::ChildCompletedParentParked, false));
    let mut engine = replica(&h);
    assert!(!engine.evict_instance(h.child));
    assert_eq!(engine.evict_instances(&[h.child]), 0);
    assert!(engine.retire_instances(&[h.child]).is_empty());
    assert!(engine.retire_below(Key::MAX, usize::MAX).is_empty());
    assert_eq!(engine.evict_completed(), 0);
    assert!(engine.snapshot_instance(h.parent).is_none());
    assert_eq!(
        engine.instance(h.child).map(|i| i.state),
        Some(ProcessInstanceState::Completed)
    );
    // Once released, the child is ordinary history again.
    recover(&mut engine);
    assert!(engine.evict_instance(h.child));
}

/// Suspending a parked parent keeps its call token: the release is still
/// owed on resume, so the completed child must survive eviction meanwhile
/// (#2145 review).
#[test]
fn a_completed_child_survives_eviction_while_its_parent_is_suspended() {
    let h = legacy(history(Cut::ChildCompletedParentParked, false));
    let mut engine = replica(&h);
    engine
        .apply_command(Command::suspend_instance(h.parent))
        .unwrap();
    assert_eq!(engine.evict_completed(), 0);
    assert!(!engine.evict_instance(h.child));
    assert!(engine.retire_below(Key::MAX, usize::MAX).is_empty());
    engine
        .apply_command(Command::resume_instance(h.parent))
        .unwrap();
    assert_eq!(engine.stranded_completion_candidates(), vec![h.child]);
    recover(&mut engine);
    assert!(parent_released(&engine, h.parent));
}

/// A legacy (pre-pin) binary may have spilled the parked parent to cold. The
/// host's post-adoption sweep runs before the recovery scan rehydrates it, so
/// every cold-aware eviction path must keep the completed child (#2145 review).
#[test]
fn a_completed_child_of_a_cold_parent_survives_every_cold_aware_eviction() {
    let h = legacy(history(Cut::ChildCompletedParentParked, false));
    let mut engine = replica(&h);
    let parent = engine
        .snapshot_instance_unpinned(h.parent)
        .expect("legacy spill of the parent");
    let cold = |k: Key| k == h.parent;
    assert_eq!(engine.evict_completed_with(&cold), 0);
    assert_eq!(engine.evict_instances_with(&[h.child], &cold), 0);
    assert!(engine.retire_instances_with(&[h.child], &cold).is_empty());
    assert!(engine
        .retire_below_with(Key::MAX, usize::MAX, &cold)
        .is_empty());
    // The parent comes back; the lost release is still repairable.
    engine.rehydrate_instance(parent);
    assert_eq!(engine.stranded_completion_candidates(), vec![h.child]);
    recover(&mut engine);
    assert!(parent_released(&engine, h.parent));
}

// ---- 2. legacy output preservation -----------------------------------------

/// Event variant names in a golden fixture (`{"Variant": …}` objects).
fn golden_event_variants(file: &str) -> BTreeSet<String> {
    let path = format!(
        "{}/tests/fixtures/golden/{file}",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap();
    let mut out = BTreeSet::new();
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    fn walk(v: &serde_json::Value, out: &mut BTreeSet<String>) {
        match v {
            serde_json::Value::Object(m) => {
                for (k, v) in m {
                    if k.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
                        out.insert(k.clone());
                    }
                    walk(v, out);
                }
            }
            serde_json::Value::Array(a) => a.iter().for_each(|v| walk(v, out)),
            _ => {}
        }
    }
    walk(&value, &mut out);
    out
}

fn variant_of(event: &Event) -> String {
    match serde_json::to_value(event).unwrap() {
        serde_json::Value::Object(m) => m.keys().next().unwrap().clone(),
        serde_json::Value::String(s) => s,
        other => panic!("unexpected event shape {other}"),
    }
}

/// The one post-v4 variant a repair may emit: the retained child output
/// (#2118) that every output-consuming child completion journals, healthy or
/// repaired. It ships inside the v0.16.0 upgrade boundary (quiesced
/// all-nodes upgrade, no rolling upgrade across it, RELEASE.md §1d), so no
/// previous-release reader ever sees it.
const RETAINED_RELEASE: &str = "CallReleaseOutputsRetained";

#[test]
fn repair_output_matches_the_healthy_run_in_legacy_vocabulary() {
    // Event variants that predate the repair (#2087 added no event variant).
    let legacy = golden_event_variants("event_corpus.v4.json");
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let healthy = replica(&history(Cut::None, propagate));
        let mut repaired = replica(&h);
        let events = recover(&mut repaired);
        assert!(!events.is_empty(), "{cut:?}");
        for event in &events {
            let variant = variant_of(event);
            assert!(
                legacy.contains(&variant) || variant == RETAINED_RELEASE,
                "{cut:?}: repair emitted {variant}, unknown to legacy readers"
            );
            // A legacy reader decodes it through the replay decoder.
            let json = serde_json::to_string(event).unwrap();
            nanobpmn_engine_core::decode_event_json(&json).unwrap();
        }
        // The output the release overwrites (`result`) and everything else
        // ends up exactly as the never-stranded run left it.
        assert_eq!(state_json(&repaired), state_json(&healthy), "{cut:?}");
    }
}

/// The legacy lost-release shape under a call activity that consumes the
/// child's output: the child's variables were dropped when it completed, so a
/// replayed release would let the parent continue with the stale value the
/// child's output should have replaced. The net fails closed — it never
/// silently rewrites legacy output — and eviction still keeps the evidence.
#[test]
fn a_lost_release_that_would_drop_child_output_fails_closed() {
    let h = legacy(history(Cut::ChildCompletedParentParked, true));
    let mut engine = replica(&h);
    assert!(engine.stranded_completion_candidates().is_empty());
    let events = engine
        .apply_command(Command::RecoverStrandedCompletions {
            instance_keys: vec![h.child],
            call_releases: vec![(h.parent, call_eik(&engine, h.child))],
        })
        .unwrap();
    assert!(events.is_empty(), "{events:?}");
    assert!(!parent_released(&engine, h.parent));
    force_eviction(&mut engine);
    assert_eq!(
        engine.instance(h.child).map(|i| i.state),
        Some(ProcessInstanceState::Completed),
        "the parked parent's only release record was evicted"
    );
    assert!(engine.instance(h.parent).is_some(), "parent spilled away");
}

/// #2118: a lost release of an output-consuming call is repaired WITH the
/// child's output once that output was retained durably
/// (`CallReleaseOutputsRetained`): the parent ends exactly as the healthy run
/// left it — nonempty output included — on a replica that kept the completed
/// child and on one whose cache evicted it before the repair.
#[test]
fn a_lost_release_with_retained_output_is_repaired_with_the_child_output() {
    let h = history(Cut::ChildCompletedParentParked, true);
    assert!(
        h.events
            .iter()
            .any(|e| matches!(e, Event::CallReleaseOutputsRetained { child_instance_key, variables, .. }
                if *child_instance_key == h.child && variables.get("result") == Some(&Value::Int(42)))),
        "the child's output is journaled before its completion"
    );
    let mut healthy = replica(&history(Cut::None, true));
    let mut kept = replica(&h);
    let mut evicted = replica(&h);
    force_eviction(&mut evicted);
    assert!(
        evicted.instance(h.child).is_none(),
        "the retained record frees the completed child's shell"
    );
    assert!(evicted.instance(h.parent).is_some(), "parent kept resident");
    // The outstanding release survives a snapshot restart after its child
    // shell is gone: the retained record is the only copy of the output.
    let mut evicted = runner::load_snapshot(&runner::save_snapshot(&evicted).unwrap()).unwrap();
    assert!(evicted.instance(h.child).is_none());
    assert!(
        state_json(&evicted)["state"]
            .get("pending_call_releases")
            .is_some(),
        "snapshot restart dropped the retained release"
    );
    // The leader decides from either cache layout, naming the parent's call.
    let command = repair_command(&mut kept);
    assert_eq!(repair_command(&mut evicted), command);
    let mut outputs = Vec::new();
    for engine in [&mut kept, &mut evicted] {
        let events = engine.apply_command(command.clone()).unwrap();
        assert!(parent_released(engine, h.parent));
        let result = engine
            .instance(h.parent)
            .and_then(|p| p.variables.get("result").cloned());
        assert_eq!(result, Some(Value::Int(42)), "child output replaced");
        assert!(engine.stranded_completion_command().is_none());
        outputs.push(events);
    }
    assert_eq!(outputs[0], outputs[1], "replicas emit identical repairs");
    // The record is consumed by the release.
    let mut kept_state = state_json(&kept);
    assert!(kept_state["state"].get("pending_call_releases").is_none());
    // Same end state as the never-stranded run, once each has dropped its
    // completed child shell.
    for engine in [&mut kept, &mut evicted, &mut healthy] {
        engine.evict_completed();
    }
    kept_state = state_json(&kept);
    assert_eq!(kept_state, state_json(&healthy));
    assert_eq!(state_json(&evicted), state_json(&healthy));
}

/// Replay compatibility of the already-shipped command shape (#2145
/// adversarial review): a `RecoverStrandedCompletions` entry written by the
/// previous release carries no `call_releases` field and names the completed
/// CHILD in `instance_keys` to mean "release its parent". The current binary
/// must decode that exact wire shape and apply it as the previous release
/// did, so a pre-upgrade journal replays to the same state and an entry from
/// a not-yet-upgraded leader applies identically on upgraded followers.
#[test]
fn a_legacy_shaped_entry_releases_the_parent_as_the_previous_release_did() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        // Both shapes are named by the child's key in the legacy entry.
        let legacy_key = h.child;
        // The previous release's wire shape: no `call_releases` field.
        let json = serde_json::json!({
            "RecoverStrandedCompletions": { "instance_keys": [legacy_key] }
        })
        .to_string();
        let command: Command = serde_json::from_str(&json).unwrap();
        let mut legacy_applied = replica(&h);
        legacy_applied.apply_command_at(command, 3_000).unwrap();
        assert!(
            parent_released(&legacy_applied, h.parent),
            "{cut:?}: legacy entry no longer releases the parent"
        );
        // Same end state as the current leader's own entry.
        let mut current = replica(&h);
        let c = repair_command(&mut current);
        current.apply_command_at(c, 3_000).unwrap();
        assert_eq!(state_json(&legacy_applied), state_json(&current), "{cut:?}");
    }
}

/// A mixed entry naming the same lost release both ways (legacy child key and
/// explicit `call_releases`) releases the call exactly once.
#[test]
fn a_release_named_both_ways_is_applied_once() {
    let h = history(Cut::ChildCompletedParentParked, false);
    let mut engine = replica(&h);
    let eik = call_eik(&engine, h.child);
    engine
        .apply_command_at(
            Command::RecoverStrandedCompletions {
                instance_keys: vec![h.child],
                call_releases: vec![(h.parent, eik)],
            },
            3_000,
        )
        .unwrap();
    let mut current = replica(&h);
    let c = repair_command(&mut current);
    current.apply_command_at(c, 3_000).unwrap();
    assert_eq!(state_json(&engine), state_json(&current));
}

/// #2118 review: a mixed entry with consumed output releases identically
/// whether the completed child shell is resident or already evicted.
#[test]
fn a_release_named_both_ways_uses_the_retained_output_in_every_layout() {
    let h = history(Cut::ChildCompletedParentParked, true);
    let mut results = Vec::new();
    for evict in [false, true] {
        let mut engine = replica(&h);
        let eik = call_eik(&engine, h.child);
        if evict {
            force_eviction(&mut engine);
            assert!(engine.instance(h.child).is_none());
        }
        let events = engine
            .apply_command_at(
                Command::RecoverStrandedCompletions {
                    instance_keys: vec![h.child],
                    call_releases: vec![(h.parent, eik)],
                },
                3_000,
            )
            .unwrap();
        let result = engine
            .instance(h.parent)
            .and_then(|p| p.variables.get("result").cloned());
        assert_eq!(result, Some(Value::Int(42)), "evict={evict}");
        results.push(events);
    }
    assert_eq!(results[0], results[1]);
}

/// #2118 review: after the child shell is evicted, the retained release
/// still pins its parent in spill candidate selection, so candidates and
/// `snapshot_instance` agree.
#[test]
fn a_retained_release_parent_is_never_a_spill_candidate() {
    let h = history(Cut::ChildCompletedParentParked, true);
    let mut engine = replica(&h);
    engine.evict_completed();
    assert!(engine.instance(h.child).is_none());
    assert!(!engine
        .cold_spillable_instances(usize::MAX)
        .contains(&h.parent));
    assert!(engine.snapshot_instance(h.parent).is_none());
}

// ---- 1. table-driven rollout scenarios (#2178) ----------------------------
//
// Every rollout property reduces to one shape: several replicas start from
// the same retained history, each with its own cache layout and restart
// history, replay ONE log through the determinism harness, and must end
// byte-identical. A scenario is a row: the log the leader(s) wrote, the
// layouts a replica may be in, and what the released parent must hold.

/// One replica's cache layout before it replays the log (#2145).
#[derive(Clone, Copy, Debug)]
enum Layout {
    /// Everything resident: the leader that decides the repair.
    Resident,
    /// A previous-release binary evicted the completed child (no #2145 pin)
    /// and restarted from its own snapshot: the release evidence is gone.
    ChildEvicted,
    /// The child was lifted to cold storage by a pre-pin binary.
    ChildCold,
    /// The parent was lifted to cold storage by a pre-pin binary.
    ParentCold,
    /// Both of the above eviction shapes at once.
    ChildEvictedParentCold,
}

/// Builds a replica of `h` in `layout`, as a pre-pin binary left it. Returns
/// the engine and the cold tier it wrote, serialized as it sits on disk.
fn replica_in(h: &History, layout: Layout) -> (Engine, Vec<String>) {
    let mut engine = replica(h);
    let evict_child = matches!(
        layout,
        Layout::ChildEvicted | Layout::ChildEvictedParentCold
    );
    if evict_child && engine.evict_instance_unpinned(h.child) {
        engine = runner::load_snapshot(&runner::save_snapshot(&engine).unwrap()).unwrap();
        assert!(engine.instance(h.child).is_none(), "{layout:?}");
        // #2118: the shell is gone, but a retained release record (journaled
        // at completion) still carries the release; without one the
        // evidence is really gone from this replica.
        let retained = h
            .events
            .iter()
            .any(|e| matches!(e, Event::CallReleaseOutputsRetained { .. }));
        assert_eq!(
            engine.stranded_completion_command().is_some(),
            retained && h.events.iter().any(|e| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == h.child)),
            "{layout:?}"
        );
    }
    let spill: &[Key] = match layout {
        Layout::ChildCold => &[h.child],
        Layout::ParentCold | Layout::ChildEvictedParentCold => &[h.parent],
        Layout::Resident | Layout::ChildEvicted => &[],
    };
    let mut cold = Vec::new();
    for &k in spill {
        // A completed child is not a live tree and never cold-spills.
        if let Some(snapshot) = engine.snapshot_instance_unpinned(k) {
            assert!(engine.instance(k).is_none(), "{layout:?}: {k} resident");
            cold.push(serde_json::to_string(&snapshot).unwrap());
        }
    }
    (engine, cold)
}

fn log_of(lines: &[(u64, Command)]) -> String {
    let mut out = String::new();
    for (now, command) in lines {
        out.push_str(&serde_json::json!({ "now": now, "command": command }).to_string());
        out.push('\n');
    }
    out
}

/// The value of the parent's `result` once released: the child's output
/// when the call consumes it, else the parent's own untouched value.
fn consumed_output(propagate: bool) -> Value {
    if propagate {
        Value::Int(42)
    } else {
        Value::Str("legacy".into())
    }
}

/// Ordinary traffic, then the leader's repair, decided from its own fully
/// resident state.
fn eviction_before_repair_log(h: &History) -> Vec<(u64, Command)> {
    let mut leader = replica(h);
    let mut lines = vec![
        (
            1_000,
            Command::create_instance_with(
                "feature",
                BTreeMap::from([("result".to_string(), Value::Str("other".into()))]),
            ),
        ),
        (2_000, Command::activate_jobs("work", "w", 1, 60_000, 2_000)),
    ];
    for (now, c) in &lines {
        leader.apply_command_at(c.clone(), *now).unwrap();
    }
    assert_eq!(leader.stranded_completion_candidates(), vec![h.child]);
    lines.push((3_000, leader.stranded_completion_command().unwrap()));
    lines
}

struct Scenario {
    name: &'static str,
    log: fn(&History) -> Vec<(u64, Command)>,
    /// The cache layouts a replica may hold when the log reaches it.
    layouts: &'static [Layout],
    /// What the released parent's `result` holds, by (cut, propagate).
    expected: fn(Cut, bool) -> Value,
}

/// Every layout, including the legacy eviction of the completed child.
const EVERY_LAYOUT: &[Layout] = &[
    Layout::Resident,
    Layout::ChildEvicted,
    Layout::ChildCold,
    Layout::ParentCold,
    Layout::ChildEvictedParentCold,
];

const SCENARIOS: &[Scenario] = &[Scenario {
    name: "eviction before repair",
    log: eviction_before_repair_log,
    layouts: EVERY_LAYOUT,
    expected: |_, propagate| consumed_output(propagate),
}];

/// One replica's run: built in `layout`, then RECOVERED (a snapshot restart
/// of the binary that wrote the layout, its cold tier retained on disk across
/// it), the cold trees paged back in, and the log replayed through the
/// determinism harness, with a further snapshot restart (this replica's
/// binary upgrade) after `upgrade_at` entries when given. Returns the
/// per-entry event records and the final, settled snapshot bytes.
fn run_replica(
    h: &History,
    log: &str,
    layout: Layout,
    upgrade_at: Option<u64>,
) -> (String, Engine, Vec<u8>) {
    let (old, cold) = replica_in(h, layout);
    let mut engine = runner::load_snapshot(&runner::save_snapshot(&old).unwrap()).unwrap();
    for json in cold {
        engine.rehydrate_instance(serde_json::from_str(&json).unwrap());
    }
    let mut out = Vec::new();
    let all = runner::RunOptions::default();
    match upgrade_at {
        None => runner::run(&mut engine, read(log), &all, &mut out).unwrap(),
        Some(at) => {
            let first = runner::RunOptions {
                stop_after: Some(at),
                ..Default::default()
            };
            runner::run(&mut engine, read(log), &first, &mut out).unwrap();
            engine = runner::load_snapshot(&runner::save_snapshot(&engine).unwrap()).unwrap();
            let rest = runner::RunOptions {
                start_at: at,
                ..Default::default()
            };
            runner::run(&mut engine, read(log), &rest, &mut out).unwrap()
        }
    };
    // Settle the cache identically: a released child is ordinary completed
    // history on every replica, whatever its residency got there.
    let mut settled = runner::load_snapshot(&runner::save_snapshot(&engine).unwrap()).unwrap();
    settled.evict_completed();
    let bytes = runner::save_snapshot(&settled).unwrap();
    (String::from_utf8(out).unwrap(), engine, bytes)
}

fn read(log: &str) -> Vec<runner::Entry> {
    runner::read_corpus(log.as_bytes()).unwrap()
}

/// #2178: the rollout harness as one table. For every scenario, stranded
/// shape, replica layout and upgrade position, the replica emits the same
/// events entry by entry and ends byte-identical to the fully resident,
/// never-restarted reference, with the parent released and its output as the
/// scenario requires.
#[test]
fn every_rollout_scenario_converges_byte_identically_on_every_replica() {
    for scenario in SCENARIOS {
        for (cut, propagate) in CUTS {
            let h = history(cut, propagate);
            let lines = (scenario.log)(&h);
            let log = log_of(&lines);
            let ctx = format!("{} {cut:?} propagate={propagate}", scenario.name);
            let (reference, end, settled) = run_replica(&h, &log, Layout::Resident, None);
            assert!(!reference.contains("\"err\""), "{ctx}: {reference}");
            assert!(parent_released(&end, h.parent), "{ctx}: not released");
            assert_eq!(
                end.instance(h.parent)
                    .and_then(|i| i.variables.get("result").cloned()),
                Some((scenario.expected)(cut, propagate)),
                "{ctx}: the parent's output"
            );
            let positions = std::iter::once(None).chain((0..=lines.len() as u64).map(Some));
            for layout in scenario.layouts {
                for upgrade_at in positions.clone() {
                    let (out, _, bytes) = run_replica(&h, &log, *layout, upgrade_at);
                    let rctx = format!("{ctx} {layout:?} upgrade_at={upgrade_at:?}");
                    assert_eq!(out, reference, "{rctx}: events diverged");
                    assert!(
                        bytes == settled,
                        "{rctx}: snapshot diverged:\n{}\n---\n{}",
                        String::from_utf8_lossy(&bytes),
                        String::from_utf8_lossy(&settled)
                    );
                }
            }
        }
    }
}

/// A repaired history replays through the EVENT journal to the same state
/// the command log produced (journal-replay recovery, #2145).
#[test]
fn a_repaired_history_replays_through_the_journal_identically() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let mut live = replica(&h);
        let mut events = h.events.clone();
        for (now, command) in eviction_before_repair_log(&h) {
            events.extend(live.apply_command_at(command, now).unwrap());
        }
        let mut replayed = Engine::new();
        replayed.apply_replayed_events(events);
        assert_eq!(
            state_json(&replayed)["state"],
            state_json(&live)["state"],
            "{cut:?}"
        );
    }
}

/// #2118 operator review: a legacy-shaped entry (only the completed child's
/// key, no `call_releases`) must release identically on a replica that kept
/// the completed child and on one whose cache evicted it, with and without
/// consumed child output. The
/// emitted events derive from replicated journal state only, never from
/// cache residency.
#[test]
fn a_legacy_shaped_entry_releases_identically_resident_or_evicted() {
    for propagate in [false, true] {
        {
            let h = history(Cut::ChildCompletedParentParked, propagate);
            let mut outputs = Vec::new();
            for evict in [false, true] {
                let mut engine = replica(&h);
                if evict {
                    force_eviction(&mut engine);
                    // The retained release record frees the child's shell
                    // whether or not the call consumes its output.
                    assert!(
                        engine.instance(h.child).is_none(),
                        "propagate={propagate}: child shell still pinned"
                    );
                }
                let json = serde_json::json!({
                    "RecoverStrandedCompletions": { "instance_keys": [h.child] }
                })
                .to_string();
                let command: Command = serde_json::from_str(&json).unwrap();
                let events = engine.apply_command_at(command, 3_000).unwrap();
                assert!(
                    parent_released(&engine, h.parent),
                    "propagate={propagate} evict={evict}: not released"
                );
                outputs.push(serde_json::to_vec(&events).unwrap());
            }
            assert_eq!(
                outputs[0], outputs[1],
                "propagate={propagate}: replicas diverge"
            );
        }
    }
}

/// The child's fate before a legacy-shaped repair names it.
#[derive(Clone, Copy, Debug)]
enum ChildFate {
    /// Cancelled while the parent was parked on its call activity.
    Cancelled,
    /// Completed, release lost, with output the call consumes.
    CompletedConsumed,
    /// Completed, release lost, with output the call ignores.
    CompletedIgnored,
}

fn fate_history(fate: ChildFate) -> History {
    match fate {
        ChildFate::CompletedConsumed => history(Cut::ChildCompletedParentParked, true),
        ChildFate::CompletedIgnored => history(Cut::ChildCompletedParentParked, false),
        ChildFate::Cancelled => {
            let mut h = history(Cut::ChildOnEndEvent, true);
            // Rewind to before the child's job completed, then cancel it.
            let mut engine = Engine::new();
            let job_done = h
                .events
                .iter()
                .position(|e| matches!(e, Event::JobCompleted { .. }))
                .unwrap();
            h.events.truncate(job_done);
            engine.apply_replayed_events(h.events.clone());
            let cancel = engine
                .apply_command_at(Command::cancel_instance(h.child), 2_000)
                .unwrap();
            h.events.extend(cancel);
            h
        }
    }
}

/// #2118 (operator review): repair events are a pure function of replicated
/// journal state. A legacy-shaped repair naming the child — after it was
/// cancelled, or completed with its release lost — emits byte-identical
/// events on every replica whatever its cache layout:
/// child {resident, evicted} x parent {resident, evicted (cold, paged back
/// in by the host before the command, as the journal does)}.
#[test]
fn legacy_repair_events_are_identical_across_child_and_parent_residency() {
    for fate in [
        ChildFate::Cancelled,
        ChildFate::CompletedConsumed,
        ChildFate::CompletedIgnored,
    ] {
        let h = fate_history(fate);
        let mut reference: Option<(Vec<Event>, serde_json::Value)> = None;
        for evict_child in [false, true] {
            for evict_parent in [false, true] {
                let mut engine = replica(&h);
                if evict_child {
                    assert!(
                        engine.evict_instance_unpinned(h.child),
                        "{fate:?}: child evictable"
                    );
                }
                if evict_parent {
                    if let Some(cold) = engine.snapshot_instance_unpinned(h.parent) {
                        assert!(engine.instance(h.parent).is_none());
                        engine.rehydrate_instance(cold);
                    }
                }
                let events = engine
                    .apply_command_at(
                        Command::RecoverStrandedCompletions {
                            instance_keys: vec![h.child],
                            call_releases: Vec::new(),
                        },
                        3_000,
                    )
                    .unwrap();
                // Settle the cache identically before comparing state.
                engine.evict_completed();
                let observed = (events, state_json(&engine));
                let layout =
                    format!("{fate:?} child_evicted={evict_child} parent_evicted={evict_parent}");
                match &reference {
                    None => reference = Some(observed),
                    Some(r) => {
                        assert_eq!(observed.0, r.0, "{layout}: repair events diverged");
                        assert_eq!(observed.1, r.1, "{layout}: state diverged");
                    }
                }
            }
        }
        let (events, _) = reference.unwrap();
        let released = events.iter().any(|e| {
            matches!(e, Event::ElementCompleted { instance_key, element_id, .. }
                if *instance_key == h.parent && element_id == "implement")
        });
        match fate {
            ChildFate::Cancelled => assert!(!released, "a cancelled child releases nothing"),
            _ => assert!(released, "{fate:?}: lost release repaired"),
        }
    }
}

/// #2118 review: a journal cut right after `CallReleaseOutputsRetained`
/// leaves the child active. Cancelling that child must invalidate its
/// retained output, so the net never releases the parent with a cancelled
/// child's output, whether or not the child shell is still resident.
#[test]
fn a_cancelled_child_never_releases_its_parent_with_retained_output() {
    let h = history(Cut::ChildOutputRetained, true);
    for evict in [false, true] {
        let mut engine = replica(&h);
        assert!(state_json(&engine)["state"]
            .get("pending_call_releases")
            .is_some());
        engine
            .apply_command(Command::cancel_instance(h.child))
            .unwrap();
        if evict {
            force_eviction(&mut engine);
        }
        assert!(
            state_json(&engine)["state"]
                .get("pending_call_releases")
                .is_none(),
            "evict={evict}: a cancelled child's retained output survived"
        );
        if let Some(command) = engine.stranded_completion_command() {
            engine.apply_command(command).unwrap();
        }
        assert!(!parent_released(&engine, h.parent), "evict={evict}");
        let result = engine
            .instance(h.parent)
            .and_then(|p| p.variables.get("result").cloned());
        assert_ne!(result, Some(Value::Int(42)), "evict={evict}");
    }
}

/// #2118 review: a lost release from a call that consumes no child output,
/// then a migration of the parked parent to a call that does. The retained
/// record must carry the complete output, so the repair projects the
/// child's real value instead of continuing with the parent's stale one.
#[test]
fn a_migration_to_an_output_consuming_call_repairs_with_the_child_output() {
    let h = history(Cut::ChildCompletedParentParked, false);
    for evict in [false, true] {
        let mut engine = replica(&h);
        let target = engine
            .apply_command(Command::DeployProcess(parent_model(true)))
            .unwrap()
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        engine
            .apply_command(Command::migrate_instance(
                h.parent,
                target,
                vec![("implement".into(), "implement".into())],
            ))
            .unwrap();
        if evict {
            force_eviction(&mut engine);
        }
        let command = repair_command(&mut engine);
        engine.apply_command(command).unwrap();
        assert!(parent_released(&engine, h.parent), "evict={evict}");
        let result = engine
            .instance(h.parent)
            .and_then(|p| p.variables.get("result").cloned());
        assert_eq!(result, Some(Value::Int(42)), "evict={evict}");
    }
}

// ---- #3216: the indexed sweep ----------------------------------------------

/// The indexed sweep (#3216) decides exactly what the full scan decides, at
/// every journal prefix — including when the engine was primed BEFORE the
/// stranded shape appeared, so only its dirty marks can surface it.
#[test]
fn indexed_sweep_agrees_with_full_scan_at_every_prefix() {
    for (cut, propagate) in CUTS.into_iter().chain([(Cut::None, true)]) {
        let h = history(cut, propagate);
        let mut engine = Engine::new();
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        for event in h.events.clone() {
            engine.apply_replayed_events([event]);
            assert_eq!(
                engine.stranded_completion_command_indexed(),
                engine.stranded_completion_command(),
                "{cut:?}"
            );
        }
        if cut != Cut::None {
            let command = engine.stranded_completion_command_indexed().unwrap();
            engine.apply_command(command).unwrap();
            assert!(parent_released(&engine, h.parent), "{cut:?}");
        }
        assert_eq!(
            engine.stranded_completion_command_indexed(),
            None,
            "{cut:?}"
        );
        assert_eq!(engine.stranded_completion_command(), None, "{cut:?}");
    }
}

/// A stranded instance paged back in from the cold tier after the index was
/// primed is still found: rehydration marks it dirty.
#[test]
fn indexed_sweep_sees_rehydrated_instances() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let mut engine = replica(&h);
        let expected = engine.stranded_completion_command();
        let spillable = engine.cold_spillable_instances(usize::MAX);
        let cold: Vec<InstanceSnapshot> = spillable
            .into_iter()
            .filter_map(|k| engine.snapshot_instance(k))
            .collect();
        engine.stranded_completion_command_indexed();
        for snapshot in cold {
            engine.rehydrate_instance(snapshot);
        }
        assert_eq!(
            engine.stranded_completion_command_indexed(),
            expected,
            "{cut:?}"
        );
    }
}

/// Classified instances of one steady-state sweep over a stranded history
/// plus `backlog` healthy instances parked on a service task.
fn steady_sweep_cost(backlog: usize) -> usize {
    let h = history(Cut::ChildOnEndEvent, true);
    let mut engine = replica(&h);
    for _ in 0..backlog {
        engine
            .apply_command(Command::create_instance("ic"))
            .unwrap();
    }
    // Startup sweep: classifies everything once.
    let first = engine.stranded_completion_command_indexed();
    assert_eq!(first, engine.stranded_completion_command());
    assert!(first.is_some());
    // Steady state: a handful of commands touch a few instances.
    engine
        .apply_command(Command::create_instance("ic"))
        .unwrap();
    let steady = engine.stranded_completion_command_indexed();
    assert_eq!(steady, engine.stranded_completion_command());
    assert!(steady.is_some(), "the stranded child is still found");
    assert!(
        engine.stranded_last_decided() < 16,
        "decided {}",
        engine.stranded_last_decided()
    );
    engine.stranded_last_classified()
}

/// #3216: after the startup sweep, a sweep's cost is bounded by the touched
/// instances plus a fixed audit window — it does not grow with the backlog.
#[test]
fn steady_state_sweep_cost_is_independent_of_backlog() {
    let small = steady_sweep_cost(1_000);
    let large = steady_sweep_cost(4_000);
    assert_eq!(small, large, "sweep cost must not scale with the backlog");
    assert!(small < 1_000, "sweep classified {small} instances");
}

/// #3216: instance removal (eviction, cold spill) bypasses the dirty marks,
/// so a suspect that leaves residency must still leave the suspect set —
/// otherwise every completed call-activity child ever seen leaks into it and
/// each sweep costs O(history).
#[test]
fn removed_instances_leave_the_suspect_set() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let mut engine = replica(&h);
        engine.stranded_completion_command_indexed();
        let suspects = engine.stranded_suspects();
        assert!(
            suspects.contains(&h.child) || suspects.contains(&h.parent),
            "{cut:?}: the stranded pair is suspected"
        );
        recover(&mut engine);
        // Evict, then spill (remove) everything the host may lift to cold.
        let cold = force_eviction(&mut engine);
        let cold_keys: Vec<Key> = cold.iter().map(|s| s.instance.key).collect();
        engine.evict_instances(&cold_keys);
        assert!(engine.instance(h.child).is_none(), "{cut:?}: child evicted");
        let suspects = engine.stranded_suspects();
        assert!(
            suspects.iter().all(|k| engine.instance(*k).is_some()),
            "{cut:?}: non-resident suspects leaked: {suspects:?}"
        );
        assert_eq!(engine.stranded_suspect_count(), suspects.len(), "{cut:?}");
        assert!(!suspects.contains(&h.child), "{cut:?}");
    }
}

/// Backlog size for the isolation tests: enough that, after the startup
/// sweep, the next audit window (backlog keys `BUDGET..2*BUDGET`) cannot
/// reach the parent/child pair, whose keys sort after the whole backlog.
const ISOLATING_BACKLOG: usize = 2 * STRANDED_AUDIT_BUDGET + 8;

/// Where the job completion (the stranding tail) starts in `h.events`.
fn tail_start(h: &History) -> usize {
    h.events
        .iter()
        .position(
            |e| matches!(e, Event::JobCompleted { instance_key, .. } if *instance_key == h.child),
        )
        .unwrap()
}

/// #3216 review: replayed transitions alone must surface a stranded
/// instance — the pair sits outside the audit window of the sweep that runs
/// after the stranding tail, so only the replay dirty marks can find it.
#[test]
fn replayed_transitions_surface_strands_outside_the_audit_window() {
    for (cut, propagate) in CUTS {
        let h = history_with_backlog(cut, propagate, ISOLATING_BACKLOG);
        let split = tail_start(&h);
        let mut engine = Engine::new();
        engine.apply_replayed_events(h.events[..split].to_vec());
        // Startup sweep (full) + one sweep: the cursor now points past the
        // backlog's first page.
        engine.stranded_suspects();
        engine.stranded_suspects();
        engine.apply_replayed_events(h.events[split..].to_vec());
        let suspects = engine.stranded_suspects();
        assert!(
            engine.stranded_last_classified() < ISOLATING_BACKLOG,
            "{cut:?}: the sweep must be incremental, not a full pass"
        );
        assert!(suspects.contains(&h.child), "{cut:?}: {suspects:?}");
        let indexed = engine.stranded_completion_command_indexed();
        assert!(indexed.is_some(), "{cut:?}");
        assert_eq!(indexed, engine.stranded_completion_command(), "{cut:?}");
    }
}

/// #3216 review: runtime-emitted transitions mark dirty too. The healthy
/// run completes the child at runtime after priming, outside the audit
/// window; the runtime mark classifies it, and because the parent already
/// left the calling token the completed child is NOT kept as a suspect.
#[test]
fn runtime_transitions_mark_instances_outside_the_audit_window() {
    let h = history_with_backlog(Cut::None, true, ISOLATING_BACKLOG);
    let split = tail_start(&h);
    let mut engine = Engine::new();
    engine.apply_replayed_events(h.events[..split].to_vec());
    engine.stranded_suspects();
    engine.stranded_suspects();
    let job = h.events[split..]
        .iter()
        .find_map(|e| match e {
            Event::JobCompleted { job_key, .. } => Some(*job_key),
            _ => None,
        })
        .unwrap();
    engine
        .apply_command(Command::complete_job_with(
            job,
            BTreeMap::from([("result".to_string(), Value::Int(42))]),
        ))
        .unwrap();
    let suspects = engine.stranded_suspects();
    assert!(engine.stranded_last_classified() < ISOLATING_BACKLOG);
    assert!(!suspects.contains(&h.child), "{suspects:?}");
    // Healthy: the parent was released, so nothing is repaired.
    assert_eq!(engine.stranded_completion_command_indexed(), None);
    assert_eq!(engine.stranded_completion_command(), None);
}

/// #3216 review: a stranded child lifted out of residency BEFORE priming
/// and paged back in outside the next audit window is found only through the
/// rehydration dirty mark.
#[test]
fn rehydrated_strands_outside_the_audit_window_are_found() {
    let h = history_with_backlog(Cut::ChildOnEndEvent, true, ISOLATING_BACKLOG);
    let mut engine = replica(&h);
    let expected = engine.stranded_completion_command();
    assert!(expected.is_some());
    let snapshot = engine.snapshot_instance_unpinned(h.child).unwrap();
    assert!(engine.instance(h.child).is_none(), "child left residency");
    engine.stranded_suspects();
    engine.stranded_suspects();
    engine.rehydrate_instance(snapshot);
    let suspects = engine.stranded_suspects();
    assert!(engine.stranded_last_classified() < ISOLATING_BACKLOG);
    assert!(suspects.contains(&h.child), "{suspects:?}");
    assert_eq!(engine.stranded_completion_command_indexed(), expected);
}

/// #3216 review: a replica that applies events but never sweeps (a
/// follower, or a demoted leader) must not accumulate dirty marks for
/// instances that have left residency.
#[test]
fn dirty_marks_stay_bounded_without_sweeps() {
    let h = history(Cut::None, true);
    let mut engine = replica(&h);
    engine.stranded_suspects(); // primed, as a leader would be
    engine
        .apply_command(Command::DeployProcess(backlog_model()))
        .unwrap();
    for _ in 0..(4 * STRANDED_AUDIT_BUDGET) {
        let created = engine
            .apply_command(Command::create_instance("bk"))
            .unwrap();
        let key = created
            .iter()
            .find_map(|e| match e {
                Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .unwrap();
        assert!(engine.snapshot_instance_unpinned(key).is_some());
    }
    assert!(
        engine.stranded_dirty_count() <= STRANDED_AUDIT_BUDGET,
        "dirty marks leaked: {}",
        engine.stranded_dirty_count()
    );
}

/// Runs `n` healthy parent/child call-activity pairs to completion in one
/// engine (every child completes and its parent is released).
fn healthy_completed_children(n: usize) -> Engine {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(child_model()))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(parent_model(true)))
        .unwrap();
    for _ in 0..n {
        engine
            .apply_command(Command::create_instance("feature"))
            .unwrap();
    }
    engine.stranded_completion_command_indexed(); // prime
    let jobs = engine
        .apply_command(Command::activate_jobs("work", "w", n, 60_000, 0))
        .unwrap();
    for job in jobs.iter().filter_map(|e| match e {
        Event::JobActivated { job_key, .. } => Some(*job_key),
        _ => None,
    }) {
        engine
            .apply_command(Command::complete_job_with(
                job,
                BTreeMap::from([("result".to_string(), Value::Int(1))]),
            ))
            .unwrap();
    }
    engine
}

/// #3216 review: a completed child whose parent already left the calling
/// token is healthy, so it must leave the suspect set; otherwise a backlog
/// of resident completed children makes every sweep O(backlog) decisions.
#[test]
fn released_completed_children_are_not_suspects() {
    let mut costs = Vec::new();
    for n in [50, 200] {
        let mut engine = healthy_completed_children(n);
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_completion_command(), None);
        // Steady sweep: nothing touched.
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_suspect_count(), 0, "n={n}");
        costs.push(engine.stranded_last_decided());
    }
    assert_eq!(costs[0], costs[1], "decisions must not scale: {costs:?}");
}

/// #3216 review: suspending a parked parent keeps its call token, so its
/// legacy completed child must stay a suspect across a sweep; resuming only
/// dirties the parent, and a child pruned meanwhile would wait for the
/// rotating audit (backlog-dependent delay).
#[test]
fn a_suspended_parents_completed_child_stays_a_suspect_across_sweeps() {
    let h = legacy(history_with_backlog(
        Cut::ChildCompletedParentParked,
        false,
        ISOLATING_BACKLOG,
    ));
    let mut engine = replica(&h);
    assert!(engine.stranded_completion_command_indexed().is_some());
    engine
        .apply_command(Command::suspend_instance(h.parent))
        .unwrap();
    assert_eq!(engine.stranded_completion_command_indexed(), None);
    assert!(engine.stranded_suspect_count() >= 1);
    engine
        .apply_command(Command::resume_instance(h.parent))
        .unwrap();
    let cmd = engine
        .stranded_completion_command_indexed()
        .expect("resumed parent's completed child must be repaired at once");
    assert_eq!(Some(cmd), engine.stranded_completion_command());
}

/// #3216 review: a sweep runs after `CallReleaseOutputsRetained`, then the
/// child's completion is replayed and the child is evicted before the next
/// sweep. The eviction must not drop the only mark that re-queues the
/// retained-release parent, which sits outside the audit window.
#[test]
fn evicting_a_completed_child_keeps_its_retained_release_parent_queued() {
    let h = history_with_backlog(Cut::ChildCompletedParentParked, true, ISOLATING_BACKLOG);
    let split = 1 + h
        .events
        .iter()
        .position(|e| matches!(e, Event::CallReleaseOutputsRetained { .. }))
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_replayed_events(h.events[..split].to_vec());
    engine.stranded_suspects();
    engine.stranded_suspects();
    engine.apply_replayed_events(h.events[split..].to_vec());
    engine.evict_completed();
    assert!(engine.instance(h.child).is_none(), "child must be evicted");
    let full = engine.stranded_completion_command();
    assert!(full.is_some(), "full scan finds the retained release");
    assert_eq!(engine.stranded_completion_command_indexed(), full);
}

/// `n` listener-free instances resting on an end event whose output mapping
/// failed: each holds an open incident, so none is repairable.
fn incident_held_end_events(n: usize) -> Engine {
    let def = ProcessBuilder::new("end-inc")
        .start_event("s")
        .end_event("e")
        .with_io(
            "e",
            nanobpmn_engine_core::IoMapping {
                inputs: Vec::new(),
                outputs: vec![nanobpmn_engine_core::Mapping {
                    source: "=assert(bad, bad instance of number) + 1".to_string(),
                    target: "out".to_string(),
                }],
            },
        )
        .connect("s", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    for _ in 0..n {
        engine
            .apply_command(Command::create_instance_with(
                "end-inc",
                BTreeMap::from([("bad".to_string(), Value::Str("x".into()))]),
            ))
            .unwrap();
    }
    engine
}

/// #3216 review: an end event held by an open incident is not repairable,
/// so it must not stay a suspect — otherwise every sweep re-decides the
/// whole incident backlog.
#[test]
fn incident_held_end_events_are_not_suspects() {
    let mut costs = Vec::new();
    for n in [50, 200] {
        let mut engine = incident_held_end_events(n);
        assert_eq!(
            engine.active_incidents().len(),
            n,
            "setup: one incident each"
        );
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_completion_command(), None);
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_suspect_count(), 0, "n={n}");
        costs.push(engine.stranded_last_decided());
    }
    assert_eq!(costs[0], costs[1], "decisions must not scale: {costs:?}");
}

/// A parent whose call activity's output mapping always fails, so each
/// completed child leaves its parent's call token held by an incident.
fn held_parent_model() -> ProcessDefinition {
    ProcessBuilder::new("held")
        .start_event("hs")
        .call_activity_with_propagation("hc", "hchild", false, false)
        .with_io(
            "hc",
            nanobpmn_engine_core::IoMapping {
                inputs: Vec::new(),
                outputs: vec![nanobpmn_engine_core::Mapping {
                    source: "=assert(bad, bad instance of number) + 1".to_string(),
                    target: "y".to_string(),
                }],
            },
        )
        .end_event("he")
        .connect("hs", "hc")
        .connect("hc", "he")
        .build()
        .unwrap()
}

fn held_child_model() -> ProcessDefinition {
    ProcessBuilder::new("hchild")
        .start_event("cs")
        .end_event("ce")
        .connect("cs", "ce")
        .build()
        .unwrap()
}

/// #3244: incident-held instances (a completed child whose parent's call
/// token is held by an output-mapping incident) can not be repaired, so a
/// steady-state sweep must not revisit them: its work stays bounded no matter
/// how many are held, and a held one is revisited after its incident resolves.
#[test]
fn incident_held_end_events_do_not_cost_steady_state_sweeps() {
    let cost = |held: usize| {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(held_child_model()))
            .unwrap();
        engine
            .apply_command(Command::DeployProcess(held_parent_model()))
            .unwrap();
        let mut parents = Vec::new();
        for _ in 0..held {
            let events = engine
                .apply_command(Command::create_instance_with(
                    "held",
                    BTreeMap::from([("bad".to_string(), Value::Str("x".into()))]),
                ))
                .unwrap();
            parents.extend(events.iter().find_map(|e| match e {
                Event::ProcessInstanceCreated {
                    instance_key,
                    process_id,
                    ..
                } if process_id == "held" => Some(*instance_key),
                _ => None,
            }));
        }
        assert_eq!(parents.len(), held);
        let incidents = engine.active_incidents();
        assert_eq!(incidents.len(), held, "every call token is incident-held");
        // Startup sweep, then steady state with nothing touched.
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_completion_command(), None);
        let suspects = engine.stranded_suspect_count();
        let classified = engine.stranded_last_classified();
        let decided = engine.stranded_last_decided();
        assert_eq!(engine.stranded_held_count(), held, "held children indexed");
        // Resolving the incidents changes the parents: the held children are
        // revisited and, the call tokens released, leave the index.
        for parent in &parents {
            engine
                .apply_command(Command::set_variables(
                    *parent,
                    BTreeMap::from([("bad".to_string(), Value::Int(1))]),
                ))
                .unwrap();
        }
        for incident in engine
            .active_incidents()
            .iter()
            .map(|i| i.key)
            .collect::<Vec<_>>()
        {
            engine
                .apply_command(Command::resolve_incident(incident))
                .unwrap();
        }
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_completion_command(), None);
        assert!(engine.active_incidents().is_empty(), "incidents resolved");
        assert_eq!(engine.stranded_held_count(), 0, "revisited on resolution");
        (suspects, classified, decided)
    };
    let small = cost(64);
    let large = cost(1_024);
    assert_eq!(small.0, 0, "held instances are not suspects");
    assert_eq!(large.0, 0, "held instances are not suspects");
    // The steady sweep only touches the bounded rotating audit window: no
    // dirty marks, no suspects, so its work is capped by the audit budget
    // however many end events are held.
    assert!(large.1 <= STRANDED_AUDIT_BUDGET, "classified {}", large.1);
    assert!(large.2 <= STRANDED_AUDIT_BUDGET, "decided {}", large.2);
    assert!(small.2 <= large.2, "{small:?} vs {large:?}");
}

/// #3244 review: many incident-held children sharing one parent cost one scan
/// of that parent's pending work per refresh, not one per child.
#[test]
fn shared_parent_held_children_scan_the_parent_once_per_refresh() {
    const K: usize = 32;
    let mut b = ProcessBuilder::new("fan")
        .start_event("fs")
        .parallel_gateway("fork")
        .connect("fs", "fork");
    for i in 0..K {
        let id = format!("c{i}");
        b = b
            .call_activity_with_propagation(id.clone(), "hchild", false, false)
            .with_io(
                &id,
                nanobpmn_engine_core::IoMapping {
                    inputs: Vec::new(),
                    outputs: vec![nanobpmn_engine_core::Mapping {
                        source: "=assert(bad, bad instance of number) + 1".to_string(),
                        target: "y".to_string(),
                    }],
                },
            )
            .end_event(format!("e{i}"))
            .connect("fork", id.clone())
            .connect(id, format!("e{i}"));
    }
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(held_child_model()))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(b.build().unwrap()))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with(
            "fan",
            BTreeMap::from([("bad".to_string(), Value::Str("x".into()))]),
        ))
        .unwrap();
    let parent = events
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                ..
            } if process_id == "fan" => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    assert_eq!(engine.active_incidents().len(), K);
    assert_eq!(engine.stranded_completion_command_indexed(), None);
    assert_eq!(engine.stranded_held_count(), K);
    assert_eq!(engine.stranded_last_work_scans(), 1, "startup: one scan");
    // A parent-only change re-classifies all K held children.
    engine
        .apply_command(Command::set_variables(
            parent,
            BTreeMap::from([("other".to_string(), Value::Int(1))]),
        ))
        .unwrap();
    assert_eq!(engine.stranded_completion_command_indexed(), None);
    assert_eq!(engine.stranded_held_count(), K, "still held");
    assert_eq!(
        engine.stranded_last_work_scans(),
        1,
        "one scan for K children"
    );
}

/// #3244 review: deleting a completed held child's history while its parent
/// is unchanged drops the child from the held index, identically on the live
/// apply path and on replay (replay determinism).
#[test]
fn deleting_a_held_childs_history_unholds_it_live_and_on_replay() {
    let mut engine = Engine::new();
    let mut setup = Vec::new();
    for cmd in [
        Command::DeployProcess(held_child_model()),
        Command::DeployProcess(held_parent_model()),
        Command::create_instance_with(
            "held",
            BTreeMap::from([("bad".to_string(), Value::Str("x".into()))]),
        ),
    ] {
        setup.extend(engine.apply_command(cmd).unwrap());
    }
    let child = setup
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                ..
            } if process_id == "hchild" => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    assert_eq!(engine.stranded_completion_command_indexed(), None);
    assert_eq!(engine.stranded_held_count(), 1, "child held");

    // Live: the delete names only the child; the parent is unchanged.
    let deleted = engine
        .apply_command(Command::DeleteProcessInstanceHistory {
            instance_key: child,
        })
        .unwrap();
    assert_eq!(engine.stranded_held_count(), 0, "live apply unholds");
    assert_eq!(engine.stranded_completion_command_indexed(), None);
    assert_eq!(engine.stranded_held_count(), 0, "after the sweep too");

    // Replay: a primed replica replays the same deletion.
    let mut replica = Engine::new();
    replica.apply_replayed_events(setup);
    assert_eq!(replica.stranded_completion_command_indexed(), None);
    assert_eq!(replica.stranded_held_count(), 1, "replica holds the child");
    replica.apply_replayed_events(deleted);
    assert_eq!(replica.stranded_held_count(), 0, "replay unholds");
    assert_eq!(replica.stranded_completion_command_indexed(), None);
    assert_eq!(replica.stranded_held_count(), 0, "after the sweep too");
}
