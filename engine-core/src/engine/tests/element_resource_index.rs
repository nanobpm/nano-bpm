//! Element-instance resource index (#3349): the per-completion boundary and
//! event sub-process disarm, and the parked-job lookup, read the records
//! resting on ONE element instance through
//! [`State::element_resources`](crate::state::State::element_resources)
//! instead of scanning every job, timer and subscription ever created — the
//! scans that made an N-recipient broadcast cost `O(N²)`. Every write path
//! keeps the index equal to its derivation from the resource maps.
use super::*;

/// start -> work (service task, signal + timer boundaries) -> done.
fn guarded() -> ProcessDefinition {
    ProcessBuilder::new("guarded")
        .start_event("start")
        .service_task("work", "do-work")
        .signal_boundary_event("abort", "work", "kill-switch")
        .timer_boundary_event("deadline", "work", 60_000)
        .message_boundary_event("recall", "work", "recall", "=\"k\"")
        .conditional_boundary_event("halt", "work", "=halt = true")
        .end_event("done")
        .end_event("recalled")
        .end_event("halted")
        .end_event("aborted")
        .end_event("expired")
        .connect("start", "work")
        .connect("work", "done")
        .connect("abort", "aborted")
        .connect("deadline", "expired")
        .connect("recall", "recalled")
        .connect("halt", "halted")
        .build()
        .unwrap()
}

fn start(engine: &mut Engine, n: usize) -> Vec<Key> {
    (0..n)
        .map(|_| {
            engine
                .apply_command_at(Command::create_instance("guarded"), 0)
                .unwrap()
                .iter()
                .find_map(|e| e.instance_key())
                .unwrap()
        })
        .collect()
}

/// The disarm and job lookups answer from the element index, never from the
/// global maps: a record planted in a global map WITHOUT going through the
/// index writers (an "unindexed decoy" on the very same element instance) is
/// invisible to them. A regression back to a global scan would find — and
/// cancel — the decoys, so this fails red on the pre-#3349 code.
#[test]
fn boundary_and_esp_disarm_read_the_element_index_not_the_global_maps() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(guarded()))
        .unwrap();
    start(&mut engine, 3);
    let job = engine.pending_jobs()[0].clone();
    let eik = job.element_instance_key;
    let real_sub = engine
        .state()
        .signal_subscriptions
        .values()
        .find(|s| s.element_instance_key == eik)
        .unwrap()
        .key;
    let real_timer = engine
        .state()
        .timers
        .values()
        .find(|t| t.element_instance_key == eik)
        .unwrap()
        .key;

    // The index answers exactly what the old global scan answered.
    assert_eq!(engine.active_job_on(eik), Some(job.key));
    let disarm = engine.disarm_boundaries_on(eik);
    let keys: Vec<Key> = disarm
        .iter()
        .filter_map(|e| match e {
            Event::TimerCanceled { timer_key, .. } => Some(*timer_key),
            Event::SignalSubscriptionCanceled {
                subscription_key, ..
            } => Some(*subscription_key),
            _ => None,
        })
        .collect();
    assert_eq!(keys, vec![real_timer, real_sub]);

    // Plant unindexed decoys on the same element instance, keyed below the
    // real records so a key-ordered scan would meet them first.
    let st = &mut engine.state;
    let mut decoy_job = job.clone();
    decoy_job.key = 1;
    st.jobs.insert(1, decoy_job);
    let mut decoy_sub = st.signal_subscriptions[&real_sub].clone();
    decoy_sub.key = 2;
    st.signal_subscriptions.insert(2, decoy_sub);
    let mut decoy_timer = st.timers[&real_timer].clone();
    decoy_timer.key = 3;
    st.timers.insert(3, decoy_timer);
    // Message and conditional boundaries too: the disarm reads all four
    // trigger families from the index, so a decoy in each must stay invisible.
    let real_msg = st
        .message_subscriptions
        .values()
        .find(|s| s.element_instance_key == eik)
        .unwrap()
        .clone();
    let mut decoy_msg = real_msg;
    decoy_msg.key = 4;
    st.message_subscriptions.insert(4, decoy_msg);
    let real_cond = st
        .conditional_subscriptions
        .values()
        .find(|s| s.element_instance_key == eik)
        .unwrap()
        .clone();
    let mut decoy_cond = real_cond;
    decoy_cond.key = 5;
    st.conditional_subscriptions.insert(5, decoy_cond);

    assert_eq!(engine.active_job_on(eik), Some(job.key));
    assert_eq!(engine.disarm_boundaries_on(eik), disarm);
    let all_signals = engine.cancel_all_signal_subscriptions_on(eik);
    assert_eq!(all_signals.len(), 1, "{all_signals:?}");
    assert_eq!(engine.cancel_all_timers_on(eik).len(), 1);
    // The per-completion disarm performs no counted global resource scan.
    let scans = engine.resource_scan_count.get();
    engine.disarm_boundaries_on(eik);
    engine.active_job_on(eik);
    engine.disarm_event_subprocess_events(job.instance_key, eik);
    assert_eq!(engine.resource_scan_count.get(), scans);
}

/// A root-scope event sub-process trigger (a signal start) plus a work task.
fn with_root_esp() -> ProcessDefinition {
    ProcessBuilder::new("esp-root")
        .start_event("start")
        .service_task("work", "do-work")
        .end_event("done")
        .connect("start", "work")
        .connect("work", "done")
        .event_sub_process(
            "esp",
            "esp_start",
            crate::model::EventSubProcessTrigger::Signal {
                signal_name: "esp-signal".into(),
            },
            true,
        )
        .start_event("esp_start")
        .end_event("esp_end")
        .connect("esp_start", "esp_end")
        .contained_in("esp_start", "esp")
        .contained_in("esp_end", "esp")
        .build()
        .unwrap()
}

/// The event sub-process disarm reads the element index too: with a real,
/// indexed root-scope ESP trigger and an unindexed decoy on the same scope,
/// disarm cancels exactly the indexed trigger.
#[test]
fn event_subprocess_disarm_reads_the_element_index_not_the_global_maps() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(with_root_esp()))
        .unwrap();
    for _ in 0..3 {
        engine
            .apply_command_at(Command::create_instance("esp-root"), 0)
            .unwrap();
    }
    let instance_key = engine.pending_jobs()[0].instance_key;
    let real = engine
        .state()
        .signal_subscriptions
        .values()
        .find(|s| s.instance_key == instance_key)
        .unwrap()
        .clone();
    let scope_eik = real.element_instance_key;
    let cancelled = |events: &[Event]| -> Vec<Key> {
        events
            .iter()
            .filter_map(|e| match e {
                Event::SignalSubscriptionCanceled {
                    subscription_key, ..
                } => Some(*subscription_key),
                _ => None,
            })
            .collect()
    };
    let before = engine.disarm_event_subprocess_events(instance_key, scope_eik);
    assert_eq!(cancelled(&before), vec![real.key]);

    let mut decoy = real.clone();
    decoy.key = 1;
    engine.state.signal_subscriptions.insert(1, decoy);

    let scans = engine.resource_scan_count.get();
    let after = engine.disarm_event_subprocess_events(instance_key, scope_eik);
    assert_eq!(engine.resource_scan_count.get(), scans);
    assert_eq!(cancelled(&after), vec![real.key]);
    assert_eq!(after, before);
}

/// Drift (#3349): the index tracks every write path — create, complete,
/// interrupt, cancel, cold lift and rehydrate, eviction, snapshot restore and
/// the streaming decompose round trip. (Every command additionally re-checks
/// it in test builds, in `Engine::apply_command`'s post-command assertions.)
#[cfg(feature = "serde")]
#[test]
fn element_resource_index_survives_every_write_path() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(guarded()))
        .unwrap();
    let keys = start(&mut engine, 6);
    engine.state().assert_element_resource_index_consistent();
    assert_eq!(engine.state().element_resources.jobs.len(), 6);

    // Complete one job (boundaries disarmed), interrupt via the signal,
    // cancel another.
    let (job, completed) = engine
        .apply_command(Command::activate_jobs("do-work", "w", 1, 30_000, 0))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::JobActivated {
                job_key,
                instance_key,
                ..
            } => Some((*job_key, *instance_key)),
            _ => None,
        })
        .unwrap();
    engine.apply_command(Command::complete_job(job)).unwrap();
    assert!(engine.is_completed(completed));
    let canceled = *keys.iter().find(|k| **k != completed).unwrap();
    let lifted = *keys
        .iter()
        .find(|k| **k != completed && **k != canceled)
        .unwrap();
    engine
        .apply_command(Command::CancelInstance {
            instance_key: canceled,
            terminate_suspended: false,
        })
        .unwrap();
    engine.state().assert_element_resource_index_consistent();

    // Cold lift and rehydrate.
    let snap = engine.snapshot_instance(lifted).expect("lifted");
    engine.state().assert_element_resource_index_consistent();
    engine.rehydrate_instance(snap);
    engine.state().assert_element_resource_index_consistent();

    // Eviction of terminal instances drops their records from the index.
    let before = engine.state().element_resources.jobs.len();
    assert_eq!(engine.evict_instances(&[completed, canceled]), 2);
    engine.state().assert_element_resource_index_consistent();
    assert_eq!(engine.state().element_resources.jobs.len(), before - 2);

    // Full snapshot restore re-derives the serde-skipped index (round-trip
    // through serde so the decoded snapshot carries an EMPTY index).
    let json = serde_json::to_string(&engine.snapshot()).unwrap();
    let decoded: crate::EngineSnapshot = serde_json::from_str(&json).unwrap();
    assert!(decoded.state.element_resources.jobs.is_empty());
    let restored = Engine::from_snapshot(decoded);
    restored.state().assert_element_resource_index_consistent();
    assert_eq!(restored.state(), engine.state());

    // Streaming decompose + per-instance restore.
    let live = &engine.state().element_resources;
    assert!(!live.message_subscriptions.is_empty());
    assert!(!live.conditional_subscriptions.is_empty());
    let (mut control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
    control.assert_element_resource_index_consistent();
    assert!(control.element_resources.timers.is_empty());
    assert!(control.element_resources.message_subscriptions.is_empty());
    assert!(control
        .element_resources
        .conditional_subscriptions
        .is_empty());
    assert!(control.element_resources.signal_subscriptions.is_empty());
    assert!(control.element_resources.jobs.is_empty());
    for snap in instances {
        crate::state::restore_instance_snapshot(&mut control, snap);
    }
    control.assert_element_resource_index_consistent();
    assert_eq!(control.element_resources, engine.state().element_resources);

    // A broadcast interrupting every remaining recipient keeps it in lockstep.
    engine.broadcast_signal("kill-switch", BTreeMap::new(), 0);
    engine.state().assert_element_resource_index_consistent();
}

/// Every process root shares scope key `0`, so a root-scope lookup must be
/// narrowed to ONE process instance: otherwise disarming N roots each reads
/// the partition-wide bucket (`O(N²)`), canceled records included.
#[test]
fn root_scope_lookup_is_narrowed_to_one_instance() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(guarded()))
        .unwrap();
    let instances = start(&mut engine, 4);
    let template = engine.state().timers.values().next().unwrap().clone();
    let mut next = 1_000_000;
    for &ik in &instances {
        for _ in 0..3 {
            let mut t = template.clone();
            t.key = next;
            next += 1;
            t.instance_key = ik;
            t.element_instance_key = 0;
            engine.state.put_timer(t);
        }
    }
    engine.state().assert_element_resource_index_consistent();
    let st = engine.state();
    assert_eq!(st.timers_on(0).count(), 12);
    for &ik in &instances {
        let mine: Vec<Key> = st.timers_on_in(ik, 0).map(|t| t.key).collect();
        assert_eq!(mine.len(), 3);
        assert!(mine.windows(2).all(|w| w[0] < w[1]));
        assert!(st.timers_on_in(ik, 0).all(|t| t.instance_key == ik));
    }
}

// #3010: the per-instance view of the same index returns exactly one
// instance's records, so instance teardown never reads another instance's.
#[test]
fn per_instance_index_returns_only_the_instances_own_records() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(guarded()))
        .unwrap();
    let keys = start(&mut engine, 3);
    let st = engine.state();
    for &ik in &keys {
        assert_eq!(st.jobs_of(ik).count(), 1);
        assert_eq!(st.timers_of(ik).count(), 1);
        assert_eq!(st.message_subscriptions_of(ik).count(), 1);
        assert_eq!(st.signal_subscriptions_of(ik).count(), 1);
        assert_eq!(st.conditional_subscriptions_of(ik).count(), 1);
        assert!(st.jobs_of(ik).all(|j| j.instance_key == ik));
        assert!(st.timers_of(ik).all(|t| t.instance_key == ik));
    }

    let tasks = ProcessBuilder::new("tasks")
        .start_event("s")
        .user_task("review")
        .end_event("e")
        .connect("s", "review")
        .connect("review", "e")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(tasks)).unwrap();
    let owner = engine
        .apply_command(Command::create_instance("tasks"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let st = engine.state();
    assert_eq!(st.user_tasks_of(owner).count(), 1);
    assert_eq!(st.user_tasks_of(keys[0]).count(), 0);
    st.assert_element_resource_index_consistent();
}

/// start -> work (service task + non-interrupting cycle timer boundary).
fn ticking() -> ProcessDefinition {
    ProcessBuilder::new("ticking")
        .start_event("start")
        .service_task("work", "tick-work")
        .non_interrupting_timer_cycle_boundary_event("tick", "work", 1_000)
        .end_event("done")
        .end_event("ticked")
        .connect("start", "work")
        .connect("work", "done")
        .connect("tick", "ticked")
        .build()
        .unwrap()
}

/// #3441: a repeating timer leaves one retained `Triggered` record per fire on
/// the element it guards. The element index holds only ARMED timers, so the
/// per-completion disarm reads the one live timer, not the whole fire history
/// — otherwise a long-running activity with a short cycle makes each disarm
/// `O(fires)`, slower than the global scan the index replaced.
#[test]
fn repeating_timer_fire_history_does_not_grow_the_element_index() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(ticking()))
        .unwrap();
    engine
        .apply_command_at(Command::create_instance("ticking"), 0)
        .unwrap();
    let job = engine.pending_jobs()[0].clone();
    let eik = job.element_instance_key;
    const FIRES: u64 = 40;
    for i in 1..=FIRES {
        engine.trigger_timers(i * 1_000);
    }
    let on_work: Vec<&crate::state::Timer> = engine
        .state()
        .timers
        .values()
        .filter(|t| t.element_instance_key == eik)
        .collect();
    assert_eq!(on_work.len() as u64, FIRES + 1, "fire history is retained");
    // The index reads only the armed timer.
    let indexed: Vec<Key> = engine.state().timers_on(eik).map(|t| t.key).collect();
    assert_eq!(indexed.len(), 1, "{indexed:?}");
    assert_eq!(
        engine.state().timers[&indexed[0]].state,
        crate::state::TimerState::Created
    );
    let disarm = engine.disarm_boundaries_on(eik);
    assert_eq!(disarm.len(), 1, "{disarm:?}");
    // Completing the job disarms the live timer; the index then holds nothing
    // on the element.
    engine.activate_jobs("tick-work", "w", 1, 60_000, FIRES * 1_000);
    engine
        .apply_command(Command::complete_job(job.key))
        .unwrap();
    assert_eq!(engine.state().timers_on(eik).count(), 0);
}
