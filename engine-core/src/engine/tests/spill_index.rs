//! The maintained variable-spill candidate index (#3214): it must agree with
//! the reference scan after every host-side mutation path, and its per-command
//! cost must not grow with the resident backlog.
use super::*;

fn create(engine: &mut Engine, k: i64) -> Key {
    let mut vars = BTreeMap::new();
    vars.insert("k".to_string(), Value::Int(k));
    engine
        .apply_command(Command::create_instance_with("order", vars))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap()
}

/// The index and the reference `&self` scan agree on count and order.
fn assert_index_matches(engine: &mut Engine, step: &str) {
    let expected = engine.spillable_instances(usize::MAX);
    assert_eq!(
        engine.spill_candidate_count(),
        engine.resident_spillable_count(),
        "count after {step}"
    );
    assert_eq!(
        engine.spill_candidates_from(Key::MIN, usize::MAX),
        expected,
        "candidates after {step}"
    );
    if let Some(&second) = expected.get(1) {
        assert_eq!(
            engine.spill_candidates_from(second, 1),
            engine.spillable_instances_from(second, 1),
            "resumed walk after {step}"
        );
    }
}

#[test]
fn spill_index_tracks_every_host_mutation_path() {
    let mut engine = Engine::new();
    assert_index_matches(&mut engine, "an empty engine");
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let a = create(&mut engine, 1);
    let b = create(&mut engine, 2);
    let c = create(&mut engine, 3);
    assert_index_matches(&mut engine, "three creates");
    assert_eq!(engine.spill_candidate_count(), 3);

    let payload = engine.spill_variables(a).expect("spillable");
    assert_index_matches(&mut engine, "spill_variables");
    assert_eq!(engine.spill_candidates_from(Key::MIN, 10), vec![b, c]);
    engine.rehydrate_variables(a, payload);
    assert_index_matches(&mut engine, "rehydrate_variables");

    let mut restored = BTreeMap::new();
    restored.insert("k".to_string(), Value::Int(9));
    let _ = engine.spill_variables(b);
    assert_index_matches(&mut engine, "second spill");
    engine.install_variables(b, restored);
    assert_index_matches(&mut engine, "install_variables");

    let lifted = engine.snapshot_instance(c).expect("cold-spillable");
    assert_index_matches(&mut engine, "snapshot_instance (cold lift)");
    assert_eq!(engine.spill_candidate_count(), 2);
    engine.rehydrate_instance(lifted);
    assert_index_matches(&mut engine, "rehydrate_instance");

    // Completing `a`'s job ends the instance: it leaves the candidate set
    // through the event path, then eviction removes the terminal shell.
    let activated = engine.activate_jobs("payment", "w", 10, 1_000, 0);
    assert_index_matches(&mut engine, "job activation");
    let job = activated
        .into_iter()
        .find(|j| j.instance_key == a)
        .expect("a's job");
    engine
        .apply_command(Command::complete_job(job.key))
        .unwrap();
    assert_index_matches(&mut engine, "job completion");
    assert!(!engine.spill_candidates_from(Key::MIN, 10).contains(&a));
    engine.evict_instances(&[a]);
    assert_index_matches(&mut engine, "evict_instances");

    // Replayed events go through the same attribution as runtime events.
    let mut replica = Engine::new();
    replica
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    assert_index_matches(&mut replica, "a fresh replica");
    let mut source = Engine::new();
    let mut events = source
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    events.clear();
    for k in 0..3 {
        let mut vars = BTreeMap::new();
        vars.insert("k".to_string(), Value::Int(k));
        events.extend(
            source
                .apply_command(Command::create_instance_with("order", vars))
                .unwrap(),
        );
    }
    replica.apply_replayed_events(events);
    assert_index_matches(&mut replica, "apply_replayed_events");
    assert_eq!(replica.spill_candidate_count(), 3);
}

/// Spill-index work for one create + one job completion + one count, on an
/// engine already holding a `backlog` of job-parked instances.
/// `timer_backlog` more instances park on a job guarded by an armed timer
/// boundary, so they retain timers the refresh must not scan.
fn steady_state_visits(backlog: usize, timer_backlog: usize) -> u64 {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(process_with_timer_boundary()))
        .unwrap();
    for k in 0..backlog {
        create(&mut engine, i64::try_from(k).unwrap());
    }
    for k in 0..timer_backlog {
        let mut v = BTreeMap::new();
        v.insert("k".to_string(), Value::Int(i64::try_from(k).unwrap()));
        engine
            .apply_command(Command::create_instance_with("ship", v))
            .unwrap();
    }
    let first = create(&mut engine, -1);
    let activated = engine.activate_jobs("payment", "w", backlog + timer_backlog + 1, 1_000, 0);
    let job = activated
        .iter()
        .find(|j| j.instance_key == first)
        .expect("first's job activated")
        .key;
    let initial = engine.spill_candidate_count();
    assert_eq!(
        initial,
        engine.resident_spillable_count(),
        "initial rebuild"
    );
    let before = engine.spill_index_visits();
    create(&mut engine, -2);
    engine.apply_command(Command::complete_job(job)).unwrap();
    assert_eq!(
        engine.spill_candidate_count(),
        engine.resident_spillable_count()
    );
    engine.spill_index_visits() - before
}

#[test]
fn spill_candidate_count_cost_does_not_grow_with_the_backlog() {
    // Before #3214 every count re-scanned the whole resident set, so this
    // work was `backlog + 1`. The maintained index re-checks only the two
    // instances the commands touched, whatever the backlog.
    let small = steady_state_visits(64, 0);
    let large = steady_state_visits(1_024, 0);
    assert_eq!(
        small, large,
        "per-command spill-index work is backlog-independent"
    );
    assert!(small <= 2, "re-checks only touched instances, got {small}");
}

#[test]
fn spill_refresh_cost_does_not_grow_with_a_timer_backlog() {
    // A dirty refresh must decide the async-token guard from the touched
    // instance's own tokens, not by scanning every retained timer (#3214).
    let small = steady_state_visits(40, 64);
    let large = steady_state_visits(40, 1_024);
    assert_eq!(small, large, "refresh work is timer-backlog-independent");
}

#[test]
fn spill_index_stays_bounded_under_churn_without_refresh() {
    // Once initialised, a host below its spill cap never refreshes the
    // index; create/complete/evict churn must not grow it with throughput.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process_with_timer_boundary()))
        .unwrap();
    // Stay above the test-only per-command verifier bound (32 instances),
    // which would otherwise refresh the index after every event.
    for k in 0..40 {
        let mut v = BTreeMap::new();
        v.insert("k".to_string(), Value::Int(-1 - k));
        engine
            .apply_command(Command::create_instance_with("ship", v))
            .unwrap();
    }
    let _ = engine.spill_candidate_count();
    for k in 0..2_000 {
        let mut v = BTreeMap::new();
        v.insert("k".to_string(), Value::Int(k));
        let key = engine
            .apply_command(Command::create_instance_with("ship", v))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let job = engine
            .activate_jobs("payment", "w", 100, 1_000, 0)
            .into_iter()
            .find(|j| j.instance_key == key)
            .expect("job");
        engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
        engine.evict_instances(&[key]);
        assert!(
            engine.spill_index_pending() <= 4 * engine.resident_instance_count() + 64,
            "pending {} after {k} churns, resident {}",
            engine.spill_index_pending(),
            engine.resident_instance_count()
        );
    }
    assert_eq!(
        engine.spill_candidate_count(),
        engine.resident_spillable_count()
    );
}

#[cfg(feature = "serde")]
#[test]
fn new_tokens_stay_bounded_across_snapshot_restore_and_cold_lift() {
    // #3237: snapshot restore and cold lift/rehydrate mutate state without
    // events, so they must bound the spill index's pending token set too.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process_with_timer_boundary()))
        .unwrap();
    let mut keys = Vec::new();
    for k in 0..600 {
        let mut v = BTreeMap::new();
        v.insert("k".to_string(), Value::Int(k));
        keys.push(
            engine
                .apply_command(Command::create_instance_with("ship", v))
                .unwrap()
                .iter()
                .find_map(|e| e.instance_key())
                .unwrap(),
        );
    }
    // Restore a large snapshot, then index it once.
    let mut engine = Engine::from_snapshot(engine.snapshot());
    let _ = engine.spill_candidate_count();
    // Cold-lift most of the backlog, keeping a small resident set.
    let mut cold: Vec<_> = keys[40..]
        .iter()
        .map(|&k| engine.snapshot_instance(k).expect("lift"))
        .collect();
    let bound = |e: &Engine| 4 * e.resident_instance_count() + 64;
    assert!(engine.spill_index_pending() <= bound(&engine));
    // Rehydrate and re-lift every cold instance with no refresh in between:
    // each rehydration records the instance's timer token.
    for snapshot in cold.drain(..) {
        let key = snapshot.instance.key;
        engine.rehydrate_instance(snapshot);
        assert!(engine.snapshot_instance(key).is_some(), "re-lift");
        assert!(
            engine.spill_index_pending() <= bound(&engine),
            "pending {} resident {}",
            engine.spill_index_pending(),
            engine.resident_instance_count()
        );
    }
    assert_eq!(
        engine.spill_candidate_count(),
        engine.resident_spillable_count()
    );
}
