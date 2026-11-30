//! Rollout and recovery safety of the stranded-completion repair (#2145,
//! follow-up of #2087 / https://github.com/nanobpm/nano-bpm/pull/2104).
//!
//! `Command::RecoverStrandedCompletions` changes durable state that Raft
//! replicates and that the hot/cold tiers hold. These tests pin three
//! properties the per-instance unit tests in `engine/tests/call_activity.rs`
//! do not:
//!
//! 1. **Mixed-version, multi-replica convergence (same-binary model)** —
//!    replicas replay the same command log through the determinism harness
//!    (`examples/determinism` runner). While a previous-release member is
//!    present the server never proposes the repair (the
//!    `FEATURE_STRANDED_COMPLETION_RECOVERY` gate, `all_peers_support` in the
//!    server; modelled here by a log without the repair), so every replica
//!    applies an identical log of pre-existing command variants and must agree
//!    byte for byte across restart and eviction. A real previous-release
//!    BINARY replay is the `determinism` CI gate's prev-release step, not this
//!    test; once every member is current the repair is
//!    proposed and every replica — whatever its restart history or cache
//!    residency — converges to the same state.
//! 2. **Legacy output preservation** — the repair emits only event variants
//!    the previous release already decodes, and the state (variables included)
//!    it leaves is exactly what the healthy, never-stranded run produces. A
//!    legacy reader therefore sees the same output it would have seen had the
//!    completion never been lost.
//! 3. **Eviction independence** — completed-instance eviction and cold spill,
//!    forced before and after the repair, never change its outcome.
//! 4. **One upgrade boundary in the log** — the repair's apply semantics
//!    switch only at the `MarkStrandedRepairBoundary` entry. A retained
//!    pre-boundary log replays with the previous release's semantics, and
//!    replicas that upgrade at any log position apply identical events.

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
fn repair_is_independent_of_eviction_before_it() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let mut reference = replica(&h);
        recover(&mut reference);
        assert!(parent_released(&reference, h.parent), "{cut:?}");

        let mut evicted = replica(&h);
        let cold = force_eviction(&mut evicted);
        // Whatever eviction did, the stranded instance is still detected...
        assert_eq!(
            evicted.stranded_completion_candidates(),
            vec![h.child],
            "{cut:?}: eviction hid the stranded child from the safety net"
        );
        // ...and the host pages any cold tree back in before apply.
        for snapshot in cold {
            evicted.rehydrate_instance(snapshot);
        }
        recover(&mut evicted);
        assert!(parent_released(&evicted, h.parent), "{cut:?}");
        assert!(evicted.is_completed(h.child), "{cut:?}");
        assert_eq!(state_json(&evicted), state_json(&reference), "{cut:?}");
    }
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

// ---- 1. mixed-version, multi-replica convergence ---------------------------

/// The command log a leader writes for the scenario: ordinary traffic, then
/// (only when every member supports it) the repair the leader's scan found.
fn leader_log(h: &History, all_members_current: bool) -> String {
    let mut leader = replica(h);
    let mut lines = vec![
        (
            1_000u64,
            Command::create_instance_with(
                "feature",
                BTreeMap::from([("result".to_string(), Value::Str("other".into()))]),
            ),
        ),
        (2_000, Command::activate_jobs("work", "w", 1, 60_000, 2_000)),
    ];
    if all_members_current {
        for (now, c) in &lines {
            leader.apply_command_at(c.clone(), *now).unwrap();
        }
        assert_eq!(leader.stranded_completion_candidates(), vec![h.child]);
        // #2145: the leader's first decision is the upgrade boundary; the
        // repair follows it in the log.
        let boundary = leader.stranded_completion_command().unwrap();
        assert_eq!(boundary, Command::MarkStrandedRepairBoundary);
        leader.apply_command_at(boundary.clone(), 2_500).unwrap();
        lines.push((2_500, boundary));
        lines.push((3_000, leader.stranded_completion_command().unwrap()));
    }
    let mut out = String::new();
    for (now, command) in lines {
        out.push_str(&serde_json::json!({ "now": now, "command": command }).to_string());
        out.push('\n');
    }
    out
}

/// One replica's run of `log` through the determinism harness. `restart`
/// splits the run with a snapshot restart; `evict` forces cache eviction
/// before the log (the host pages cold trees back before the repair).
fn replica_run(h: &History, log: &str, restart: bool, evict: bool) -> String {
    let mut engine = replica(h);
    if evict {
        for snapshot in force_eviction(&mut engine) {
            engine.rehydrate_instance(snapshot);
        }
    }
    let entries = runner::read_corpus(log.as_bytes()).unwrap();
    let opts = runner::RunOptions {
        state_every: 1,
        ..Default::default()
    };
    let mut out = Vec::new();
    if restart {
        let first = runner::RunOptions {
            stop_after: Some(1),
            state_every: opts.state_every,
            ..Default::default()
        };
        runner::run(
            &mut engine,
            runner::read_corpus(log.as_bytes()).unwrap(),
            &first,
            &mut out,
        )
        .unwrap();
        let mut resumed = runner::load_snapshot(&runner::save_snapshot(&engine).unwrap()).unwrap();
        let rest = runner::RunOptions {
            start_at: 1,
            ..opts
        };
        runner::run(&mut resumed, entries, &rest, &mut out).unwrap();
    } else {
        runner::run(&mut engine, entries, &opts, &mut out).unwrap();
    }
    String::from_utf8(out).unwrap()
}

#[test]
fn mixed_version_replicas_converge_before_and_after_the_rollout() {
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);

        // Mixed version: a previous-release member blocks the proposal, so
        // the log holds no repair. The previous release decodes every entry
        // (it carries no new variant) and every replica agrees.
        let mixed = leader_log(&h, false);
        assert!(!mixed.contains("RecoverStrandedCompletions"));
        // Same-version baseline: the previous-release BINARY replay is the
        // `determinism` CI gate (scripts/determinism-ci.sh prev-release), and
        // the proposal gate itself is server-side (`all_peers_support`).
        let mixed_baseline = replica_run(&h, &mixed, false, false);
        assert!(!mixed_baseline.contains("undecodable"), "{mixed_baseline}");
        for (restart, evict) in [(false, false), (true, false), (false, true), (true, true)] {
            assert_eq!(
                replica_run(&h, &mixed, restart, evict),
                mixed_baseline,
                "{cut:?}: mixed-version replica (restart={restart}, evict={evict}) diverged"
            );
        }

        // Every member current: the repair is proposed and every replica —
        // whatever its restart history or residency — converges.
        let upgraded = leader_log(&h, true);
        let reference = replica_run(&h, &upgraded, false, false);
        assert!(
            reference.contains("ProcessInstanceCompleted")
                || reference.contains("ElementCompleted")
        );
        for (restart, evict) in [(true, false), (false, true), (true, true)] {
            assert_eq!(
                replica_run(&h, &upgraded, restart, evict),
                reference,
                "{cut:?}: upgraded replica (restart={restart}, evict={evict}) diverged"
            );
        }
    }
}

/// Mixed-version upgrade with a legacy eviction in between (#2145 review):
/// the stranded-completion evidence is retained, a previous-release member
/// (which has no residency pin) evicts it from the hot cache by spilling the
/// stranded tree to cold, and the cluster is then upgraded before the durable
/// repair entry is applied. The old binary's eviction is simulated
/// deterministically with `snapshot_instance_unpinned` (the pre-pin spill
/// path); the previous-release BINARY cannot run the repair, so the harness
/// replay does not apply here. The upgrade is a snapshot restart through the
/// determinism runner, with the cold snapshots round-tripped through JSON as
/// they would be on disk and paged back in before the repair entry. That
/// paging is done by hand here; the production sweep finding the cold child
/// itself is pinned by the storage test
/// `stranded_repair_after_legacy_cold_eviction_preserves_output_on_every_replica`.
///
/// Every repairable stranded shape is covered, with the legacy spill both
/// before and across an old-binary snapshot restart. Every replica, whatever
/// the legacy binary spilled, must release the parent with the child's output
/// preserved (`result = 42` replacing `legacy` when the call activity consumes
/// it) and agree byte for byte with the never-evicted reference.
#[test]
fn repair_after_legacy_eviction_and_upgrade_preserves_child_output_on_every_replica() {
    for (cut, propagate) in CUTS {
        legacy_eviction_then_upgrade(cut, propagate);
    }
}

fn legacy_eviction_then_upgrade(cut: Cut, propagate: bool) {
    let h = history(cut, propagate);
    let upgraded = leader_log(&h, true);
    let reference = replica_run(&h, &upgraded, false, false);
    // The value the parent must hold once released: the child's output when
    // the call activity consumes it, else the parent's own untouched value.
    let expected = if propagate {
        Value::Int(42)
    } else {
        Value::Str("legacy".into())
    };

    // Which instances the previous-release binary spilled before the upgrade,
    // and whether the old binary restarted from its own snapshot after the
    // spill (so the evidence crosses a legacy restart while cold).
    // A completed child is not a live tree, so it never cold-spills: for the
    // parked shape the legacy eviction is the parent's spill.
    let legacy_spills: &[&[Key]] = match cut {
        Cut::ChildCompletedParentParked => &[&[], &[h.parent]],
        _ => &[&[], &[h.child], &[h.parent], &[h.child, h.parent]],
    };
    for &spilled in legacy_spills {
        for legacy_restart in [false, true] {
            let ctx = format!("{cut:?} spilled={spilled:?} legacy_restart={legacy_restart}");
            // Old binary: evidence retained, then evicted from the hot cache
            // by the unpinned legacy spill.
            let mut old = replica(&h);
            let mut cold = Vec::new();
            for &k in spilled {
                let snapshot = old
                    .snapshot_instance_unpinned(k)
                    .unwrap_or_else(|| panic!("{ctx}: legacy spill of {k}"));
                cold.push(serde_json::to_string(&snapshot).unwrap());
            }
            for &k in spilled {
                assert!(old.instance(k).is_none(), "{ctx}: {k} still resident");
            }
            if legacy_restart {
                old = runner::load_snapshot(&runner::save_snapshot(&old).unwrap()).unwrap();
            }

            // Upgrade: the new binary boots from the old binary's snapshot
            // and pages the cold trees back in before the durable repair.
            let mut new = runner::load_snapshot(&runner::save_snapshot(&old).unwrap()).unwrap();
            for json in cold {
                new.rehydrate_instance(serde_json::from_str(&json).unwrap());
            }
            assert_eq!(
                new.stranded_completion_candidates(),
                vec![h.child],
                "{ctx}: the legacy spill hid the evidence from the upgraded scan"
            );

            let entries = runner::read_corpus(upgraded.as_bytes()).unwrap();
            let opts = runner::RunOptions {
                state_every: 1,
                ..Default::default()
            };
            let mut out = Vec::new();
            runner::run(&mut new, entries, &opts, &mut out).unwrap();
            assert_eq!(
                String::from_utf8(out).unwrap(),
                reference,
                "{ctx}: replica diverged after legacy eviction + upgrade"
            );
            assert!(parent_released(&new, h.parent), "{ctx}");
            assert!(new.is_completed(h.child), "{ctx}");
            assert_eq!(
                new.instance(h.parent)
                    .and_then(|i| i.variables.get("result").cloned()),
                Some(expected.clone()),
                "{ctx}: the repair dropped or rewrote the child's output"
            );
        }
    }
}

/// One replica's cache layout before the repair entry applies (#2145).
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

/// Builds a replica of `h` in `layout`. Returns the engine and the cold
/// snapshots its host would page back in before applying the repair entry.
fn replica_in(h: &History, layout: Layout) -> (Engine, Vec<InstanceSnapshot>) {
    let mut engine = replica(h);
    let mut cold = Vec::new();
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
    for &k in spill {
        if let Some(snapshot) = engine.snapshot_instance_unpinned(k) {
            cold.push(snapshot);
        }
    }
    (engine, cold)
}

/// #2145: replicas with different resident/cold layouts apply the leader's
/// ONE repair entry and end byte-identical. The repair is decided on the
/// leader and carried in the log; a follower never re-derives it from
/// evidence its own cache history may have dropped (a legacy-evicted
/// completed child), so it cannot no-op where the leader released.
#[test]
fn replicas_with_different_layouts_apply_the_leaders_repair_identically() {
    let layouts = [
        Layout::Resident,
        Layout::ChildEvicted,
        Layout::ChildCold,
        Layout::ParentCold,
        Layout::ChildEvictedParentCold,
    ];
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        // The leader decides once, from its own (fully resident) state.
        let mut leader = replica(&h);
        let command = repair_command(&mut leader);
        let mut finals = Vec::new();
        for layout in layouts {
            let ctx = format!("{cut:?} {layout:?}");
            let (mut engine, cold) = replica_in(&h, layout);
            // The follower host pages the named trees in before apply.
            for snapshot in cold {
                engine.rehydrate_instance(snapshot);
            }
            cross_boundary(&mut engine);
            engine
                .apply_command_at(command.clone(), 3_000)
                .unwrap_or_else(|e| panic!("{ctx}: {e:?}"));
            assert!(parent_released(&engine, h.parent), "{ctx}: not released");
            assert_eq!(
                engine
                    .instance(h.parent)
                    .and_then(|i| i.variables.get("result").cloned()),
                Some(if propagate {
                    Value::Int(42)
                } else {
                    Value::Str("legacy".into())
                }),
                "{ctx}: child output not preserved"
            );
            // Settle the cache identically: a released child is ordinary
            // completed history on every replica.
            engine.evict_completed();
            finals.push((ctx, runner::save_snapshot(&engine).unwrap()));
        }
        let (ref_ctx, reference) = &finals[0];
        for (ctx, bytes) in &finals[1..] {
            assert!(
                bytes == reference,
                "{ctx} diverged from {ref_ctx}:\n{}\n---\n{}",
                String::from_utf8_lossy(bytes),
                String::from_utf8_lossy(reference)
            );
        }
    }
}

/// Operator scenario for #2145 (mixed-version validation): the stranded
/// evidence is retained, a previous-release binary then evicts it from the
/// HOT cache (the unpinned legacy eviction of the completed child, and/or the
/// pre-pin cold spill), restarts from its own snapshot, and the cluster is
/// upgraded before the leader's durable repair entry is applied. The
/// previous-release BINARY cannot run the repair, so the old binary's
/// eviction is simulated deterministically (`evict_instance_unpinned` /
/// `snapshot_instance_unpinned`). Each replica runs the leader's log through
/// the determinism harness, then the parent's remaining work, and must
/// complete the parent with the child's output preserved — identically on
/// every replica, byte for byte.
#[test]
fn legacy_hot_eviction_then_upgrade_completes_the_parent_identically_on_every_replica() {
    let layouts = [
        Layout::Resident,
        Layout::ChildEvicted,
        Layout::ChildCold,
        Layout::ParentCold,
        Layout::ChildEvictedParentCold,
    ];
    for (cut, propagate) in CUTS {
        let h = history(cut, propagate);
        let expected = if propagate {
            Value::Int(42)
        } else {
            Value::Str("legacy".into())
        };
        // The leader is current and fully resident: it decides the repair.
        let log = leader_log(&h, true);
        let mut finals = Vec::new();
        for layout in layouts {
            let ctx = format!("{cut:?} {layout:?}");
            // Old binary: evidence retained, then evicted (hot and/or cold).
            let (old, cold) = replica_in(&h, layout);
            let cold: Vec<String> = cold
                .iter()
                .map(|s| serde_json::to_string(s).unwrap())
                .collect();
            // Upgrade before the repair: the new binary boots from the old
            // binary's snapshot and pages the cold trees back in.
            let mut new = runner::load_snapshot(&runner::save_snapshot(&old).unwrap()).unwrap();
            for json in cold {
                new.rehydrate_instance(serde_json::from_str(&json).unwrap());
            }
            let entries = runner::read_corpus(log.as_bytes()).unwrap();
            let mut out = Vec::new();
            runner::run(&mut new, entries, &runner::RunOptions::default(), &mut out)
                .unwrap_or_else(|e| panic!("{ctx}: {e:?}"));
            assert!(parent_released(&new, h.parent), "{ctx}: not released");
            assert_eq!(
                new.instance(h.parent)
                    .and_then(|i| i.variables.get("result").cloned()),
                Some(expected.clone()),
                "{ctx}: the repair dropped or rewrote the child's output"
            );
            // Finish the parent: its released work completes it.
            let job = new
                .pending_jobs()
                .iter()
                .find(|j| j.job_type == "after-job" && j.instance_key == h.parent)
                .map(|j| j.key)
                .unwrap();
            new.apply_command_at(
                Command::activate_jobs("after-job", "w", 1, 60_000, 4_000),
                4_000,
            )
            .unwrap();
            new.apply_command_at(Command::complete_job_with(job, BTreeMap::new()), 5_000)
                .unwrap_or_else(|e| panic!("{ctx}: {e:?}"));
            assert!(new.is_completed(h.parent), "{ctx}: parent not completed");
            new.evict_completed();
            finals.push((ctx, runner::save_snapshot(&new).unwrap()));
        }
        let (ref_ctx, reference) = &finals[0];
        for (ctx, bytes) in &finals[1..] {
            assert!(
                bytes == reference,
                "{ctx} diverged from {ref_ctx}:\n{}\n---\n{}",
                String::from_utf8_lossy(bytes),
                String::from_utf8_lossy(reference)
            );
        }
    }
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
                legacy.contains(&variant),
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
    let h = history(Cut::ChildCompletedParentParked, true);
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

// ---- 4. one upgrade boundary in the log ------------------------------------

/// Runs `log` on `engine` through the determinism harness, restarting from a
/// snapshot after `upgrade_at` entries when given — the point where this
/// replica's binary is replaced. State is checkpointed after every entry.
fn run_log(mut engine: Engine, log: &str, upgrade_at: Option<u64>) -> (String, Engine) {
    let opts = runner::RunOptions {
        state_every: 1,
        ..Default::default()
    };
    let mut out = Vec::new();
    match upgrade_at {
        None => {
            runner::run(
                &mut engine,
                runner::read_corpus(log.as_bytes()).unwrap(),
                &opts,
                &mut out,
            )
            .unwrap();
        }
        Some(at) => {
            let first = runner::RunOptions {
                stop_after: Some(at),
                state_every: 1,
                ..Default::default()
            };
            runner::run(
                &mut engine,
                runner::read_corpus(log.as_bytes()).unwrap(),
                &first,
                &mut out,
            )
            .unwrap();
            engine = runner::load_snapshot(&runner::save_snapshot(&engine).unwrap()).unwrap();
            let rest = runner::RunOptions {
                start_at: at,
                ..opts
            };
            runner::run(
                &mut engine,
                runner::read_corpus(log.as_bytes()).unwrap(),
                &rest,
                &mut out,
            )
            .unwrap();
        }
    }
    (String::from_utf8(out).unwrap(), engine)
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

/// #2145 review: a retained pre-boundary log (written by previous-release
/// leaders, no boundary entry) replays on the new binary to exactly the state
/// the previous release produced — whatever the new binary would decide past
/// the boundary. The sharpest shape is a lost release under an
/// output-consuming call activity: the previous release released the parent
/// (keeping its stale `result`), while past the boundary the net fails
/// closed. The replay must reproduce the release, identically across a
/// snapshot restart at every entry and through the event journal.
#[test]
fn a_retained_pre_boundary_log_replays_with_the_previous_release_semantics() {
    for (cut, propagate) in CUTS {
        let ctx = format!("{cut:?} propagate={propagate}");
        let h = history(cut, propagate);
        let child = h.child;
        let lines = [
            (1_000, Command::activate_jobs("work", "w", 1, 60_000, 1_000)),
            (2_000, legacy_entry(child)),
            (2_500, legacy_entry(child)),
        ];
        let log = log_of(&lines);
        let (reference, engine) = run_log(replica(&h), &log, None);
        assert!(!boundary_crossed(&engine), "{ctx}");
        assert!(
            parent_released(&engine, h.parent),
            "{ctx}: previous release released it"
        );
        // The previous release's output: on the parked shape the child's
        // variables were already gone, so the parent keeps its own value.
        let expected = if propagate && cut == Cut::ChildOnEndEvent {
            Value::Int(42)
        } else {
            Value::Str("legacy".into())
        };
        assert_eq!(
            engine
                .instance(h.parent)
                .and_then(|i| i.variables.get("result").cloned()),
            Some(expected),
            "{ctx}"
        );
        for at in 0..=3 {
            let (out, _) = run_log(replica(&h), &log, Some(at));
            assert_eq!(out, reference, "{ctx}: restart after {at} entries diverged");
        }
        // The journal replay of the same history lands on the same state.
        let mut live = replica(&h);
        let mut events = h.events.clone();
        for (now, command) in &lines {
            events.extend(live.apply_command_at(command.clone(), *now).unwrap());
        }
        let mut replayed = Engine::new();
        replayed.apply_replayed_events(events);
        assert_eq!(
            state_json(&replayed)["state"],
            state_json(&live)["state"],
            "{ctx}"
        );
        assert_eq!(state_json(&live), state_json(&engine), "{ctx}");
    }
}

/// #2145 review: the SAME legacy-shaped entry applies differently before and
/// after the boundary entry — the switch is a position in the log, not the
/// binary that applies it.
#[test]
fn the_boundary_entry_alone_switches_the_repair_semantics() {
    let h = history(Cut::ChildCompletedParentParked, true);
    let before = log_of(&[(2_000, legacy_entry(h.child))]);
    let after = log_of(&[
        (2_000, Command::MarkStrandedRepairBoundary),
        (2_500, legacy_entry(h.child)),
    ]);
    let (_, pre) = run_log(replica(&h), &before, None);
    let (_, post) = run_log(replica(&h), &after, None);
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

/// #2145 review: a rolling upgrade where the leader and followers switch
/// binaries at different log positions. The log holds a previous-release
/// leader's repair entry, then (once every member is current) the new
/// leader's boundary entry and its repair. Every replica — the leader and a
/// follower upgrading after each possible entry — applies the same events
/// and ends byte-identical, with the state checkpointed after every entry.
#[test]
fn mixed_leader_follower_upgrade_applies_identical_events_around_the_boundary() {
    for (cut, propagate) in CUTS {
        let ctx = format!("{cut:?} propagate={propagate}");
        // The old leader repairs the lost step with its own entry; traffic
        // continues; then the new leader crosses the boundary and sweeps.
        let first = history(cut, propagate);
        let mut leader = replica(&first);
        let mut lines = vec![(2_000, legacy_entry(first.child))];
        leader.apply_command_at(lines[0].1.clone(), 2_000).unwrap();
        lines.push((
            2_200,
            Command::create_instance_with(
                "feature",
                BTreeMap::from([("result".to_string(), Value::Str("second".into()))]),
            ),
        ));
        leader.apply_command_at(lines[1].1.clone(), 2_200).unwrap();
        // The new leader's sweep: the boundary first, then its decision.
        if let Some(c) = leader.stranded_completion_command() {
            assert_eq!(c, Command::MarkStrandedRepairBoundary, "{ctx}");
        }
        lines.push((2_500, Command::MarkStrandedRepairBoundary));
        leader
            .apply_command_at(Command::MarkStrandedRepairBoundary, 2_500)
            .unwrap();
        if let Some(c) = leader.stranded_completion_command() {
            leader.apply_command_at(c.clone(), 3_000).unwrap();
            lines.push((3_000, c));
        }
        // A replayed legacy entry past the boundary takes the new semantics.
        lines.push((3_500, legacy_entry(first.child)));
        let log = log_of(&lines);
        let (reference, end) = run_log(replica(&first), &log, None);
        assert!(boundary_crossed(&end), "{ctx}");
        assert!(parent_released(&end, first.parent), "{ctx}");
        for at in 0..=lines.len() as u64 {
            let (out, follower) = run_log(replica(&first), &log, Some(at));
            assert_eq!(
                out, reference,
                "{ctx}: follower upgrading after {at} entries diverged"
            );
            assert_eq!(
                runner::save_snapshot(&follower).unwrap(),
                runner::save_snapshot(&end).unwrap(),
                "{ctx}: snapshot of follower upgrading after {at} entries"
            );
        }
    }
}
