//! The armed-timer due index (#3215): the host's per-tick "is any timer
//! due?" precheck reads the earliest armed deadline instead of scanning
//! every timer ever created. Fired and cancelled timers are retained in
//! `State::timers`, so the scan grew with the whole history.
use super::*;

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

    let restored = Engine::from_snapshot(engine.snapshot());
    assert_eq!(
        restored.state().armed_timers_by_due,
        engine.state().armed_timers_by_due
    );

    engine.trigger_timers(10_000);
    assert!(engine.state().armed_timers_by_due.is_empty());
    assert!(!engine.state().has_due_armed_timer(u64::MAX));
    // Every timer is still retained (fired or cancelled): the history the
    // old precheck scanned on every tick.
    assert_eq!(engine.state().timers.len() as u64, INSTANCES);
}
