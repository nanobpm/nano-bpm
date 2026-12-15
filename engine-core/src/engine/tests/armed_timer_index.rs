//! The armed-timer due index (#3215): the host's per-tick "is any timer
//! due?" precheck reads the earliest armed deadline instead of scanning
//! every timer ever created. Fired and cancelled timers are retained in
//! `State::timers`, so the scan grew with the whole history.
use super::*;
use crate::state::{State, Timer, TimerKind, TimerState};

const INSTANCES: u64 = 200;

/// Each instance arms one boundary timer; half of them are disarmed by
/// completing the job, the rest fire. The index tracks exactly the armed
/// set throughout, so the precheck answers right at every instant, and a
/// snapshot restore rebuilds it.
#[test]
fn due_precheck_tracks_only_armed_timers() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process_with_timer_boundary()))
        .unwrap();
    for i in 0..INSTANCES {
        engine
            .apply_command_at(Command::create_instance("ship"), 1_000 + i)
            .unwrap();
    }
    let state = engine.state();
    assert_eq!(state.armed_timers_by_due.len() as u64, INSTANCES);
    assert!(!state.has_due_armed_timer(5_999));
    assert!(state.has_due_armed_timer(6_000));

    // Disarm the first half by completing their jobs before the deadline.
    let jobs = engine.activate_jobs("payment", "w", INSTANCES as usize / 2, 60_000, 2_000);
    for job in jobs {
        engine
            .apply_command_at(Command::complete_job(job.key), 2_000)
            .unwrap();
    }
    assert_eq!(
        engine.state().armed_timers_by_due.len() as u64,
        INSTANCES / 2
    );
    // The earliest remaining deadline is the first still-armed instance's.
    let earliest = engine.state().armed_timers_by_due.first().unwrap().0;
    assert!(earliest > 6_000);
    assert!(!engine.state().has_due_armed_timer(earliest - 1));
    assert!(engine.state().has_due_armed_timer(earliest));

    #[cfg(feature = "serde")]
    {
        let restored = Engine::from_snapshot(engine.snapshot());
        assert_eq!(
            restored.state().armed_timers_by_due,
            engine.state().armed_timers_by_due
        );
    }

    engine.trigger_timers(10_000);
    assert!(engine.state().armed_timers_by_due.is_empty());
    assert!(!engine.state().has_due_armed_timer(u64::MAX));
    // Every timer is still retained (fired or cancelled): the history the
    // old precheck scanned on every tick.
    assert_eq!(engine.state().timers.len() as u64, INSTANCES);
}

fn armed(key: Key, due_at: u64, state: TimerState) -> Timer {
    Timer {
        key,
        instance_key: 1,
        element_instance_key: 1,
        element_id: "wait".to_string(),
        due_at,
        state,
        kind: TimerKind::IntermediateCatch,
        repetitions: None,
    }
}

/// Overwriting an armed timer with a disarmed one (triggered or cancelled)
/// must drop its index entry.
#[test]
fn insert_timer_over_armed_with_disarmed_deindexes() {
    for disarmed in [TimerState::Triggered, TimerState::Canceled] {
        let mut state = State::default();
        state.insert_timer(armed(7, 1_000, TimerState::Created));
        state.insert_timer(armed(7, 1_000, disarmed));
        assert!(state.armed_timers_by_due.is_empty());
        assert!(!state.has_due_armed_timer(u64::MAX));
        state.assert_armed_timer_index_consistent();
    }
}

/// Overwriting an armed timer with a different deadline must move the entry.
#[test]
fn insert_timer_over_armed_with_new_deadline_moves_entry() {
    let mut state = State::default();
    state.insert_timer(armed(7, 1_000, TimerState::Created));
    state.insert_timer(armed(7, 9_000, TimerState::Created));
    assert!(!state.has_due_armed_timer(1_000));
    assert!(state.has_due_armed_timer(9_000));
    state.insert_timer(armed(7, 9_000, TimerState::Created));
    assert_eq!(state.armed_timers_by_due.len(), 1);
    state.assert_armed_timer_index_consistent();
}

/// Scaling guard (#3215): the precheck must read only the armed index, never
/// the retained fired/cancelled history. History grows while the armed set
/// stays fixed, so the index (the precheck's whole input) stays fixed; and a
/// due timer planted directly in `timers` (bypassing the index) is invisible
/// to the precheck — the old full-history scan would report it, so this
/// rejects a revert without relying on wall-clock timing.
#[test]
fn due_precheck_is_independent_of_timer_history() {
    let mut state = State::default();
    state.insert_timer(armed(1, 50_000, TimerState::Created));
    for history in [10u64, 1_000, 10_000] {
        for k in 0..history {
            let key = 1_000_000 + k;
            let disarmed = if k % 2 == 0 {
                TimerState::Triggered
            } else {
                TimerState::Canceled
            };
            state.insert_timer(armed(key, 10, disarmed));
        }
        assert_eq!(state.armed_timers_by_due.len(), 1);
        assert!(!state.has_due_armed_timer(49_999));
        assert!(state.has_due_armed_timer(50_000));
        state.assert_armed_timer_index_consistent();
    }
    // Bypass the index: only a history scan could see this timer.
    state.timers.insert(2, armed(2, 10, TimerState::Created));
    assert!(!state.has_due_armed_timer(49_999));
}
