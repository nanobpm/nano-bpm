//! Armed-timer due index (#3215): the tick precheck
//! ([`State::has_due_timer`](crate::state::State::has_due_timer)) reads an
//! ordered `(due_at, key)` index of `Created` timers, so its cost does not
//! grow with the fired/cancelled timers `state.timers` retains. Every write
//! path (appliers, cold lift/rehydrate, streaming decompose, purge, restore)
//! keeps the index equal to its derivation from the timers.
use super::*;

fn waiting(due: u64) -> ProcessDefinition {
    ProcessBuilder::new("waiting")
        .start_event("start")
        .timer_intermediate_catch_event("wait", due)
        .end_event("end")
        .connect("start", "wait")
        .connect("wait", "end")
        .build()
        .unwrap()
}

/// The precheck agrees with the linear scan it replaced.
fn scan_due(state: &crate::state::State, now: u64) -> bool {
    state
        .timers
        .values()
        .any(|t| t.state == crate::state::TimerState::Created && t.due_at <= now)
}

/// Op-count scaling (#3215): after `fired` timers fired, the index holds only
/// the armed ones, and the precheck answers without reading `state.timers`
/// at all — its cost is the `O(log armed)` index probe whatever the history.
#[test]
fn due_precheck_cost_is_independent_of_retained_fired_timers() {
    for fired in [100u64, 2_000] {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(waiting(5_000)))
            .unwrap();
        for _ in 0..fired {
            engine
                .apply_command_at(Command::create_instance("waiting"), 0)
                .unwrap();
        }
        assert!(engine.state().has_due_timer(5_000));
        assert!(!engine.state().has_due_timer(4_999));
        engine.trigger_timers(5_000);
        assert_eq!(engine.state().timers.len() as u64, fired, "fired retained");
        assert!(engine.state().armed_timers_by_due.is_empty());
        assert!(!engine.state().has_due_timer(u64::MAX));
        // One fresh armed timer: the index stays size 1 however many fired.
        engine
            .apply_command_at(Command::create_instance("waiting"), 10_000)
            .unwrap();
        assert_eq!(engine.state().armed_timers_by_due.len(), 1);
        // The precheck never touches `timers`: emptying the map leaves the
        // answer unchanged, so its cost cannot scale with it.
        let mut probe = engine.state().clone();
        let expected = (scan_due(&probe, 14_999), scan_due(&probe, 15_000));
        assert_eq!(expected, (false, true));
        probe.timers.clear();
        assert_eq!(
            (probe.has_due_timer(14_999), probe.has_due_timer(15_000)),
            expected
        );
        engine.state().assert_armed_timer_index_consistent();
    }
}

/// Drift (#3215): the index tracks every write path — cancel, cold lift and
/// rehydrate, snapshot restore, and the streaming decompose round trip.
#[cfg(feature = "serde")]
#[test]
fn armed_timer_index_survives_every_write_path() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(waiting(5_000)))
        .unwrap();
    let mut keys = Vec::new();
    for _ in 0..6 {
        let events = engine
            .apply_command_at(Command::create_instance("waiting"), 0)
            .unwrap();
        keys.push(
            events
                .iter()
                .find_map(|e| match e {
                    Event::TimerCreated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                })
                .unwrap(),
        );
    }
    engine.state().assert_armed_timer_index_consistent();
    // Cancel: the instance's timer leaves the index.
    engine
        .apply_command(Command::CancelInstance {
            instance_key: keys[0],
            terminate_suspended: false,
        })
        .unwrap();
    engine.state().assert_armed_timer_index_consistent();
    assert_eq!(engine.state().armed_timers_by_due.len(), 5);
    // Cold lift and rehydrate.
    let snap = engine.snapshot_instance(keys[1]).expect("lifted");
    engine.state().assert_armed_timer_index_consistent();
    assert_eq!(engine.state().armed_timers_by_due.len(), 4);
    engine.rehydrate_instance(snap);
    engine.state().assert_armed_timer_index_consistent();
    assert_eq!(engine.state().armed_timers_by_due.len(), 5);
    // Full snapshot restore re-derives the serde-skipped index.
    // Round-trip through serde so the restored snapshot carries an EMPTY
    // index (the field is serde-skipped): a clone would keep it populated
    // and hide a missing rebuild in `from_snapshot`.
    let json = serde_json::to_string(&engine.snapshot()).unwrap();
    let decoded: crate::EngineSnapshot = serde_json::from_str(&json).unwrap();
    assert!(decoded.state.armed_timers_by_due.is_empty());
    let restored = Engine::from_snapshot(decoded);
    restored.state().assert_armed_timer_index_consistent();
    assert_eq!(restored.state(), engine.state());
    // Streaming decompose + per-instance restore.
    let (mut control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
    control.assert_armed_timer_index_consistent();
    assert!(control.armed_timers_by_due.is_empty());
    for snap in instances {
        crate::state::restore_instance_snapshot(&mut control, snap);
    }
    control.assert_armed_timer_index_consistent();
    assert_eq!(
        control.armed_timers_by_due,
        engine.state().armed_timers_by_due
    );
}
