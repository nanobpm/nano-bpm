//! Rollout and recovery safety of the stranded-completion repair (#2145,
//! follow-up of #2087 / https://github.com/nanobpm/nano-bpm/pull/2104;
//! consolidated into table-driven scenarios by #2178).
//!
//! `Command::RecoverStrandedCompletions` changes durable state that Raft
//! replicates and that the hot/cold tiers hold. The multi-replica properties
//! are ONE table (`SCENARIOS`): pre-boundary log replay, a mixed
//! leader/follower upgrade, and eviction before repair. Each row replays one
//! log on replicas with every cache layout a previous-release binary can
//! leave (resident, completed child evicted, child or parent cold) and every
//! upgrade position (a snapshot restart after each entry), with the cold tier
//! retained on disk across the recovery restart, and asserts byte-identical
//! events and settled snapshots. The remaining tests pin single properties:
//! legacy output vocabulary, the fail-closed net, the legacy wire shape,
//! eviction pins, and the boundary switch.
//!
//! These tests run every replica on THIS binary. Real old-binary evidence
//! (a previous-release replica handing its snapshot to a current one across
//! the boundary) is the `determinism` CI gate's `prev-release` step
//! (`scripts/determinism-ci.sh`, its mixed-binary upgrade split).
//!
//! # Guarantees under mixed-version leadership
//!
//! - **Before the `MarkStrandedRepairBoundary` entry** (any leader, any
//!   binary): a repair entry is applied with the previous release's
//!   semantics, which re-derive the release from each replica's LOCAL
//!   evidence. Replicas agree only if they hold the same evidence. A current
//!   binary pins the evidence resident (#2145), and a cold-spilled tree is
//!   paged back in before apply, so they agree. A replica on which a pre-pin
//!   binary EVICTED the completed child can no-op where the leader released:
//!   that divergence is the previous release's, and no pre-boundary entry
//!   can repair it. A current leader never proposes the repair while a
//!   previous-release member is present (`all_peers_support` in the server).
//! - **After the boundary** (proposed only once every member is current):
//!   the leader decides every release (`call_releases`) and every replica
//!   applies that decision as written, without consulting local evidence, so
//!   any layout, restart history or later eviction converges byte for byte.
//!   A legacy-shaped entry replayed past the boundary takes the new
//!   semantics. An output-consuming lost release fails closed on every
//!   replica alike.
//! - The switch is the boundary's position in the log, never the binary that
//!   applies it, so a follower that upgrades at any entry agrees with the
//!   leader.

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
    ProcessInstanceState, Value,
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
    let mut engine = Engine::new();
    let mut events = Vec::new();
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

/// Crosses the stranded-repair upgrade boundary (#2145): the one log entry
/// that switches every replica to the leader-decided repair semantics.
fn cross_boundary(engine: &mut Engine) {
    engine
        .apply_command(Command::MarkStrandedRepairBoundary)
        .unwrap();
}

/// The leader's repair decision past the boundary (crossing it first).
fn repair_command(engine: &mut Engine) -> Command {
    if engine.stranded_completion_command() == Some(Command::MarkStrandedRepairBoundary) {
        cross_boundary(engine);
    }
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

/// `state_json` minus the upgrade-boundary flag, for comparing a run that
/// crossed the boundary with one that never needed to.
fn without_boundary(mut v: serde_json::Value) -> serde_json::Value {
    let state = v.get_mut("state").expect("snapshot carries its state");
    let removed = state
        .as_object_mut()
        .and_then(|m| m.remove("stranded_repair_boundary"));
    assert!(removed.is_some(), "the boundary flag is engine state");
    v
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

/// The completed child of a still-parked parent is the only record of the
/// lost release: no eviction path may drop it (or spill its parent) until
/// the parent's call activity is released.
#[test]
fn a_completed_child_awaiting_release_survives_every_eviction_path() {
    let h = history(Cut::ChildCompletedParentParked, false);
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
    let h = history(Cut::ChildCompletedParentParked, false);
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
    let h = history(Cut::ChildCompletedParentParked, false);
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
/// repaired. It ships inside the v0.16.0 upgrade boundary (no rolling upgrade
/// across it, RELEASE.md §1c), so no previous-release reader ever sees it.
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
        assert_eq!(
            without_boundary(state_json(&repaired)),
            without_boundary(state_json(&healthy)),
            "{cut:?}"
        );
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
    cross_boundary(&mut engine);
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
    cross_boundary(&mut healthy);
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
        // Same end state as the current leader's own entry, but for the
        // boundary flag the current leader's log crossed first.
        let mut current = replica(&h);
        let c = repair_command(&mut current);
        current.apply_command_at(c, 3_000).unwrap();
        assert_eq!(
            without_boundary(state_json(&legacy_applied)),
            without_boundary(state_json(&current)),
            "{cut:?}"
        );
    }
}

/// A mixed entry naming the same lost release both ways (legacy child key and
/// explicit `call_releases`) releases the call exactly once.
#[test]
fn a_release_named_both_ways_is_applied_once() {
    let h = history(Cut::ChildCompletedParentParked, false);
    let mut engine = replica(&h);
    let eik = call_eik(&engine, h.child);
    cross_boundary(&mut engine);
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
        cross_boundary(&mut engine);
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
        // The release evidence is really gone from this replica.
        assert!(engine.instance(h.child).is_none(), "{layout:?}");
        assert!(engine.stranded_completion_command().is_none(), "{layout:?}");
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

/// The previous release's wire shape of its one repair entry: the completed
/// child named in `instance_keys`, no `call_releases` field.
fn legacy_entry(child: Key) -> Command {
    serde_json::from_value(serde_json::json!({
        "RecoverStrandedCompletions": { "instance_keys": [child] }
    }))
    .unwrap()
}

fn boundary_crossed(engine: &Engine) -> bool {
    state_json(engine)["state"]["stranded_repair_boundary"] == serde_json::json!(true)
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

/// Logs written entirely by previous-release leaders: a retained
/// pre-boundary log (no boundary entry, the legacy repair entry replayed).
fn pre_boundary_log(h: &History) -> Vec<(u64, Command)> {
    vec![
        (1_000, Command::activate_jobs("work", "w", 1, 60_000, 1_000)),
        (2_000, legacy_entry(h.child)),
        (2_500, legacy_entry(h.child)),
    ]
}

/// A rolling upgrade: an old leader's repair entry, traffic, then (once
/// every member is current) the new leader's boundary, its decision, and a
/// replayed legacy entry the new semantics must absorb.
fn mixed_leader_follower_log(h: &History) -> Vec<(u64, Command)> {
    let mut leader = replica(h);
    let mut lines = vec![
        (2_000, legacy_entry(h.child)),
        (
            2_200,
            Command::create_instance_with(
                "feature",
                BTreeMap::from([("result".to_string(), Value::Str("second".into()))]),
            ),
        ),
    ];
    for (now, c) in &lines {
        leader.apply_command_at(c.clone(), *now).unwrap();
    }
    // The new leader's first decision is always the boundary.
    if let Some(c) = leader.stranded_completion_command() {
        assert_eq!(c, Command::MarkStrandedRepairBoundary);
    }
    leader
        .apply_command_at(Command::MarkStrandedRepairBoundary, 2_500)
        .unwrap();
    lines.push((2_500, Command::MarkStrandedRepairBoundary));
    if let Some(c) = leader.stranded_completion_command() {
        leader.apply_command_at(c.clone(), 3_000).unwrap();
        lines.push((3_000, c));
    }
    lines.push((3_500, legacy_entry(h.child)));
    lines
}

/// Ordinary traffic, then the current leader's boundary and repair, decided
/// from its own fully resident state.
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
    let boundary = leader.stranded_completion_command().unwrap();
    assert_eq!(boundary, Command::MarkStrandedRepairBoundary);
    leader.apply_command_at(boundary.clone(), 2_500).unwrap();
    lines.push((2_500, boundary));
    lines.push((3_000, leader.stranded_completion_command().unwrap()));
    lines
}

struct Scenario {
    name: &'static str,
    log: fn(&History) -> Vec<(u64, Command)>,
    /// The cache layouts a replica may hold when the log reaches it.
    layouts: &'static [Layout],
    /// Whether the log crosses the upgrade boundary.
    crosses_boundary: bool,
    /// What the released parent's `result` holds, by (cut, propagate).
    expected: fn(Cut, bool) -> Value,
}

/// Layouts a previous-release binary leaves WITH the evidence retained (the
/// cold trees come back on page-in). Pre-boundary entries are applied with
/// the previous release's semantics, which read local evidence, so only these
/// layouts are in scope before the boundary: that dependence is exactly what
/// the boundary removes (see the module doc, "Guarantees").
const EVIDENCE_RETAINED: &[Layout] = &[Layout::Resident, Layout::ChildCold, Layout::ParentCold];

/// Every layout, including the legacy eviction of the completed child.
const EVERY_LAYOUT: &[Layout] = &[
    Layout::Resident,
    Layout::ChildEvicted,
    Layout::ChildCold,
    Layout::ParentCold,
    Layout::ChildEvictedParentCold,
];

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "pre-boundary log replay",
        log: pre_boundary_log,
        layouts: EVIDENCE_RETAINED,
        crosses_boundary: false,
        // The previous release released the parent; on the parked shape the
        // child's variables were already gone, so the parent keeps its own.
        expected: |cut, propagate| {
            if propagate && cut == Cut::ChildOnEndEvent {
                Value::Int(42)
            } else {
                Value::Str("legacy".into())
            }
        },
    },
    Scenario {
        name: "mixed leader/follower upgrade",
        log: mixed_leader_follower_log,
        layouts: EVIDENCE_RETAINED,
        crosses_boundary: true,
        expected: |cut, propagate| {
            if propagate && cut == Cut::ChildOnEndEvent {
                Value::Int(42)
            } else {
                Value::Str("legacy".into())
            }
        },
    },
    Scenario {
        name: "eviction before repair",
        log: eviction_before_repair_log,
        layouts: EVERY_LAYOUT,
        crosses_boundary: true,
        expected: |_, propagate| consumed_output(propagate),
    },
];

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
            assert_eq!(boundary_crossed(&end), scenario.crosses_boundary, "{ctx}");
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

/// The SAME legacy-shaped entry applies differently before and after the
/// boundary entry: the switch is a position in the log, not the binary that
/// applies it (#2145).
#[test]
fn the_boundary_entry_alone_switches_the_repair_semantics() {
    let h = legacy(history(Cut::ChildCompletedParentParked, true));
    let before = log_of(&[(2_000, legacy_entry(h.child))]);
    let after = log_of(&[
        (2_000, Command::MarkStrandedRepairBoundary),
        (2_500, legacy_entry(h.child)),
    ]);
    let (_, pre, _) = run_replica(&h, &before, Layout::Resident, None);
    let (_, post, _) = run_replica(&h, &after, Layout::Resident, None);
    assert!(
        parent_released(&pre, h.parent),
        "pre-boundary: previous release semantics"
    );
    assert!(
        !parent_released(&post, h.parent),
        "post-boundary: output-consuming call fails closed"
    );
    assert!(!boundary_crossed(&pre) && boundary_crossed(&post));
}

/// A retained pre-boundary history replays through the EVENT journal to the
/// same state the command log produced (journal-replay recovery, #2145).
#[test]
fn a_pre_boundary_history_replays_through_the_journal_identically() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let mut live = replica(&h);
        let mut events = h.events.clone();
        for (now, command) in pre_boundary_log(&h) {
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
/// the completed child and on one whose cache evicted it — before and past
/// the upgrade boundary, with and without consumed child output. The
/// emitted events derive from replicated journal state only, never from
/// cache residency.
#[test]
fn a_legacy_shaped_entry_releases_identically_resident_or_evicted() {
    for propagate in [false, true] {
        for boundary in [false, true] {
            let h = history(Cut::ChildCompletedParentParked, propagate);
            let mut outputs = Vec::new();
            for evict in [false, true] {
                let mut engine = replica(&h);
                if boundary {
                    cross_boundary(&mut engine);
                }
                if evict {
                    force_eviction(&mut engine);
                    // Only a retained release frees the child's shell; with
                    // nothing retained the shell is the release's sole
                    // record and stays pinned.
                    assert_eq!(
                        engine.instance(h.child).is_none(),
                        propagate,
                        "propagate={propagate} boundary={boundary}: unexpected residency"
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
                    "propagate={propagate} boundary={boundary} evict={evict}: not released"
                );
                outputs.push(serde_json::to_vec(&events).unwrap());
            }
            assert_eq!(
                outputs[0], outputs[1],
                "propagate={propagate} boundary={boundary}: replicas diverge"
            );
        }
    }
}
