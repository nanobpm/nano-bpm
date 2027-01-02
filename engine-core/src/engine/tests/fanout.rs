//! #2578: per-command fan-out is bounded by the engine's fan-out cap.
//! Truncating fan-outs drain over successive ticks; a signal broadcast and an
//! instance cancel continue through journaled `ContinueFanout` chunks.
use super::*;

const CAP: usize = 3;

fn count(events: &[Event], pred: impl Fn(&Event) -> bool) -> usize {
    events.iter().filter(|e| pred(e)).count()
}

fn recorded(events: &[Event]) -> usize {
    count(events, |e| {
        matches!(e, Event::FanoutContinuationRecorded { .. })
    })
}

fn cleared(events: &[Event]) -> usize {
    count(events, |e| {
        matches!(e, Event::FanoutContinuationCleared { .. })
    })
}

/// Replaying the journal reaches the writer's continuation and instance state.
fn assert_replays(engine: &Engine, log: &[Event]) {
    let replayed = Engine::replay(log.iter().cloned());
    assert_eq!(
        replayed.state().pending_fanouts,
        engine.state().pending_fanouts
    );
    assert_eq!(replayed.state().instances, engine.state().instances);
    assert_eq!(replayed.pending_fanout_keys(), engine.pending_fanout_keys());
}

#[test]
fn timer_backlog_drains_cap_per_tick_oldest_first() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine
        .apply_command(Command::DeployProcess(process_with_timer_boundary()))
        .unwrap();
    for _ in 0..10 {
        engine
            .apply_command(Command::create_instance("ship"))
            .unwrap();
    }
    let now = engine.now + 60_000;
    let mut fired = BTreeSet::new();
    let mut ticks = 0;
    loop {
        let events = engine
            .apply_command(Command::TriggerTimers { now })
            .unwrap();
        let keys: Vec<Key> = events
            .iter()
            .filter_map(|e| match e {
                Event::TimerTriggered { timer_key, .. } => Some(*timer_key),
                _ => None,
            })
            .collect();
        if keys.is_empty() {
            break;
        }
        assert!(
            keys.len() <= fanout_budget::tick_budget(CAP),
            "a tick fires at most the (clamped) tick budget"
        );
        for key in keys {
            assert!(fired.insert(key), "a timer fires exactly once");
        }
        ticks += 1;
    }
    assert_eq!(fired.len(), 10, "every due timer eventually fires");
    assert_eq!(ticks, 10usize.div_ceil(fanout_budget::tick_budget(CAP)));
}

#[test]
fn job_activation_and_expiry_are_bounded_and_drain() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    for _ in 0..8 {
        engine
            .apply_command(Command::create_instance("order"))
            .unwrap();
    }
    let now = engine.now;
    let mut activated = 0;
    loop {
        let events = engine
            .apply_command(Command::activate_jobs("payment", "w", 100, 1_000, now))
            .unwrap();
        let n = count(&events, |e| matches!(e, Event::JobActivated { .. }));
        assert!(n <= CAP);
        if n == 0 {
            break;
        }
        activated += n;
    }
    assert_eq!(activated, 8);
    let mut expired = 0;
    loop {
        let events = engine
            .apply_command(Command::ExpireJobs { now: now + 10_000 })
            .unwrap();
        let n = count(&events, |e| matches!(e, Event::JobLockExpired { .. }));
        assert!(n <= CAP);
        if n == 0 {
            break;
        }
        expired += n;
    }
    assert_eq!(expired, 8, "every expired lock is eventually released");
}

#[test]
fn below_the_cap_the_event_stream_is_unchanged() {
    let run = |cap: usize| {
        let mut engine = Engine::new();
        engine.set_fanout_cap(cap);
        engine
            .apply_command(Command::DeployProcess(process_with_signal_catch()))
            .unwrap();
        let mut log = Vec::new();
        for _ in 0..4 {
            log.extend(
                engine
                    .apply_command(Command::create_instance("await-signal"))
                    .unwrap(),
            );
        }
        log.extend(
            engine
                .apply_command(Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                })
                .unwrap(),
        );
        log
    };
    assert_eq!(run(4), run(usize::MAX));
    assert_eq!(recorded(&run(4)), 0);
}

#[test]
fn signal_broadcast_chunks_to_a_key_watermark_snapshot() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine
        .apply_command(Command::DeployProcess(process_with_signal_catch()))
        .unwrap();
    let mut log = Vec::new();
    for _ in 0..7 {
        log.extend(
            engine
                .apply_command(Command::create_instance("await-signal"))
                .unwrap(),
        );
    }
    let first = engine
        .apply_command(Command::BroadcastSignal {
            signal_name: "all-clear".into(),
            variables: BTreeMap::new(),
            signal_key: None,
        })
        .unwrap();
    log.extend(first.iter().cloned());
    let correlated =
        |events: &[Event]| count(events, |e| matches!(e, Event::SignalCorrelated { .. }));
    assert_eq!(correlated(&first), CAP);
    assert_eq!(recorded(&first), 1);
    let keys = engine.pending_fanout_keys();
    assert_eq!(keys.len(), 1);
    assert_replays(&engine, &log);

    // A subscription opened after the broadcast is above the watermark.
    let late = engine
        .apply_command(Command::create_instance("await-signal"))
        .unwrap();
    let late_instance = late.iter().find_map(|e| e.instance_key()).unwrap();
    log.extend(late);

    let mut total = correlated(&first);
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let events = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        assert!(correlated(&events) <= CAP);
        total += correlated(&events);
        log.extend(events);
    }
    assert_eq!(total, 7, "every subscription at broadcast time got it once");
    assert!(!engine.is_completed(late_instance), "snapshot semantics");
    assert_eq!(cleared(&log), 1);
    // A duplicate proposal of a finished chain is a no-op.
    let dup = engine
        .apply_command(Command::ContinueFanout { key: keys[0] })
        .unwrap();
    assert!(dup.is_empty());
    assert_replays(&engine, &log);
}

fn mi_instance(engine: &mut Engine, n: usize) -> (Key, Vec<Event>) {
    engine
        .apply_command(Command::DeployProcess(multi_instance_service_process(
            false,
        )))
        .unwrap();
    let items = Value::List((0..n as i64).map(Value::Int).collect());
    let events = engine
        .apply_command(Command::create_instance_with(
            "mi",
            vars(&[("items", items)]),
        ))
        .unwrap();
    (
        events.iter().find_map(|e| e.instance_key()).unwrap(),
        events,
    )
}

#[test]
fn cancel_chunks_terminating_from_chunk_one_with_rejections_and_idempotent_recancel() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let (inst, mut log) = mi_instance(&mut engine, 8);
    let job_keys: Vec<Key> = engine
        .state()
        .jobs
        .values()
        .filter(|j| j.instance_key == inst)
        .map(|j| j.key)
        .collect();
    assert_eq!(job_keys.len(), 8);

    let first = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert!(matches!(first[0], Event::ProcessInstanceTerminating { .. }));
    assert_eq!(
        count(&first, |e| matches!(e, Event::JobCanceled { .. })),
        CAP
    );
    assert_eq!(recorded(&first), 1);
    log.extend(first);
    assert_eq!(
        engine.state().instances[&inst].state,
        ProcessInstanceState::Terminating
    );
    assert_replays(&engine, &log);

    // Zeebe-style rejections against the terminating instance.
    let live = *job_keys.last().unwrap();
    assert!(matches!(
        engine.apply_command(Command::complete_job(live)),
        Err(EngineError::JobNotFound { .. })
    ));
    assert!(matches!(
        engine.apply_command(Command::set_variables(inst, BTreeMap::new())),
        Err(EngineError::ScopeNotFound { .. })
    ));
    let now = engine.now;
    let activated = engine
        .apply_command(Command::activate_jobs("handle", "w", 100, 1_000, now))
        .unwrap();
    assert!(
        activated.is_empty(),
        "a terminating instance's jobs never activate"
    );
    // Re-cancel is idempotent: accepted, no events, no second chain.
    assert!(engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap()
        .is_empty());
    assert_eq!(engine.pending_fanout_keys(), vec![inst]);

    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let events = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        assert!(count(&events, |e| matches!(e, Event::JobCanceled { .. })) <= CAP);
        log.extend(events);
    }
    assert_eq!(count(&log, |e| matches!(e, Event::JobCanceled { .. })), 8);
    assert_eq!(
        count(&log, |e| matches!(
            e,
            Event::ProcessInstanceTerminated { .. }
        )),
        1
    );
    assert!(matches!(
        engine.apply_command(Command::cancel_instance(inst)),
        Err(EngineError::InstanceNotFound { .. })
    ));
    assert_replays(&engine, &log);
}

#[test]
fn cancel_below_the_cap_is_one_command() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let (inst, _) = mi_instance(&mut engine, 2);
    let events = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert!(!events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceTerminating { .. })));
    assert_eq!(recorded(&events), 0);
    assert!(matches!(
        events.last(),
        Some(Event::ProcessInstanceTerminated { .. })
    ));
}

#[test]
fn cancel_continuation_is_cleared_not_rerun_once_the_instance_left_terminating() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let (inst, _) = mi_instance(&mut engine, 8);
    engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert_eq!(engine.pending_fanout_keys(), vec![inst]);
    // Simulate a teardown finished outside the chain (a parent cascade).
    engine.state.instances.get_mut(&inst).unwrap().state = ProcessInstanceState::Terminated;
    let events = engine
        .apply_command(Command::ContinueFanout { key: inst })
        .unwrap();
    assert_eq!(cleared(&events), 1);
    assert!(!events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceTerminated { .. })));
    assert!(engine.pending_fanout_keys().is_empty());
}

#[test]
fn repeated_cancel_restates_the_earlier_write() {
    assert!(Command::cancel_instance(1).eventless_success_restates_earlier_write());
}

/// Marks `inst` as under a chunked cancel, as the first chunk leaves it.
fn mark_cancel_pending(engine: &mut Engine, inst: Key) {
    engine.state.instances.get_mut(&inst).unwrap().state = ProcessInstanceState::Terminating;
    engine.state.pending_fanouts.insert(
        inst,
        crate::state::FanoutContinuation::CancelInstance {
            instance_key: inst,
            operation_reference: None,
            forced: false,
        },
    );
}

/// Between cancel chunks, an external ad-hoc activation against a container
/// of the terminating instance is NOT_FOUND and mints no new work.
#[test]
fn adhoc_activation_is_rejected_while_cancel_is_pending() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let container = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap()
        .element_instance_key;
    mark_cancel_pending(&mut engine, inst);
    let jobs_before = engine.state().jobs.len();
    for cancel_remaining in [false, true] {
        let err = engine
            .apply_command(Command::ActivateAdHocActivities {
                ad_hoc_instance_key: container,
                activate_elements: vec![activate_element("toolA")],
                cancel_remaining,
            })
            .unwrap_err();
        assert!(
            matches!(err, EngineError::AdHocSubProcessNotFound { .. }),
            "got {err:?}"
        );
    }
    assert_eq!(engine.state().jobs.len(), jobs_before);
    assert!(engine.state().instances[&inst]
        .adhoc_instances
        .contains_key(&container));
}

/// Between cancel chunks, a call-activity child that completes does not
/// release the terminating parent's call token: the parent takes no outgoing
/// flow and creates no new work.
#[test]
fn child_completion_does_not_release_a_pending_cancel_parent() {
    let leaf = ProcessBuilder::new("leaf")
        .start_event("ls")
        .service_task("leaf_work", "leaf-job")
        .end_event("le")
        .connect("ls", "leaf_work")
        .connect("leaf_work", "le")
        .build()
        .unwrap();
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "leaf")
        .service_task("after", "after-job")
        .end_event("done")
        .connect("start", "c1")
        .connect("c1", "after")
        .connect("after", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(leaf)).unwrap();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
    let parent = create_instance_key(&mut engine, "orch");
    let leaf_job = engine
        .activate_jobs("leaf-job", "w", 1, 1_000, 0)
        .first()
        .map(|j| j.key)
        .unwrap();
    mark_cancel_pending(&mut engine, parent);
    // #2661: the child halts with its parent, so its job is gone to the
    // caller and its completion cannot release the parent.
    assert!(matches!(
        engine.apply_command(Command::complete_job(leaf_job)),
        Err(EngineError::JobNotFound { .. })
    ));
    // Even a completion that got through (the release guard itself): the
    // terminating parent's call token is not released.
    let child = engine
        .state()
        .instances
        .values()
        .find(|i| i.parent_process_instance_key == Some(parent))
        .map(|i| i.key)
        .unwrap();
    assert!(engine.call_activity_completion_step(child).is_none());
    assert!(engine.call_release_retained_event(child).is_none());
    assert!(engine
        .pending_jobs()
        .iter()
        .all(|j| j.job_type != "after-job"));
    assert!(engine.state().instances[&parent]
        .active
        .values()
        .any(|id| id == "c1"));
}

/// #2578 review: a zero cap is normalised to one, so a multi-recipient
/// broadcast chunks one recipient at a time and loses no delivery.
#[test]
fn zero_cap_is_normalised_and_a_broadcast_delivers_to_every_recipient() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(0);
    engine
        .apply_command(Command::DeployProcess(process_with_signal_catch()))
        .unwrap();
    for _ in 0..3 {
        engine
            .apply_command(Command::create_instance("await-signal"))
            .unwrap();
    }
    let correlated =
        |events: &[Event]| count(events, |e| matches!(e, Event::SignalCorrelated { .. }));
    let first = engine
        .apply_command(Command::BroadcastSignal {
            signal_name: "all-clear".into(),
            variables: BTreeMap::new(),
            signal_key: None,
        })
        .unwrap();
    assert_eq!(correlated(&first), 1);
    assert_eq!(recorded(&first), 1, "the rest is continued, not dropped");
    let mut total = correlated(&first);
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let events = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        assert_eq!(correlated(&events), 1);
        total += correlated(&events);
    }
    assert_eq!(total, 3);
}

/// #2578 review: a zero test ceiling is normalised too.
#[test]
fn zero_cap_ceiling_is_normalised_to_one() {
    let mut engine = Engine::new();
    engine.set_fanout_cap_ceiling_for_test(0);
    engine.set_fanout_cap(5);
    assert_eq!(engine.fanout_cap, 1);
}

/// #2578 mixed-version: the test ceiling never bounds an unmarked entry's
/// unbounded cap, so legacy (pre-capability) semantics stay observable.
#[test]
fn cap_ceiling_leaves_an_unbounded_cap_unbounded() {
    let mut engine = Engine::new();
    engine.set_fanout_cap_ceiling_for_test(3);
    engine.set_fanout_cap(usize::MAX);
    assert_eq!(engine.fanout_cap, usize::MAX);
    engine.set_fanout_cap(10);
    assert_eq!(engine.fanout_cap, 3);
}

/// #2578 review: a continuation reports the saved recipient window.
#[test]
fn signal_continuation_exposes_its_recipient_window() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(1);
    engine
        .apply_command(Command::DeployProcess(process_with_signal_catch()))
        .unwrap();
    for _ in 0..3 {
        engine
            .apply_command(Command::create_instance("await-signal"))
            .unwrap();
    }
    engine
        .apply_command(Command::BroadcastSignal {
            signal_name: "all-clear".into(),
            variables: BTreeMap::new(),
            signal_key: None,
        })
        .unwrap();
    let key = engine.pending_fanout_keys()[0];
    let subs: Vec<Key> = engine
        .state()
        .signal_subscriptions
        .keys()
        .copied()
        .collect();
    let (cursor, watermark) = engine.fanout_signal_window(key).unwrap();
    assert_eq!(watermark, *subs.last().unwrap());
    assert!(subs.iter().filter(|k| **k > cursor).count() == 2);
}

/// Between cancel chunks, agent registration (CREATE) and UPDATE against an
/// element of the terminating instance are rejected — including jobless,
/// history-free requests that the job guard cannot see.
#[test]
fn agent_create_and_update_are_rejected_while_cancel_is_pending() {
    // UPDATE: register first, then mark the cancel pending.
    let (mut engine, pi, eik) = external_agent_instance();
    let created = engine
        .apply_command(Command::CreateAgentInstance {
            element_instance_key: eik,
            job_key: 0,
            job_lease: String::new(),
            definition: crate::agent::AgentDefinition::default(),
            limits: None,
            history: vec![],
        })
        .unwrap();
    let aik = created
        .iter()
        .find_map(|e| match e {
            Event::AgentInstanceCreated { agent_instance, .. } => {
                Some(agent_instance.agent_instance_key)
            }
            _ => None,
        })
        .unwrap();
    mark_cancel_pending(&mut engine, pi);
    let err = engine
        .apply_command(update_agent(
            &engine,
            aik,
            eik,
            pi,
            crate::agent::AgentInstanceStatus::Thinking,
            crate::agent::AgentInstanceMetricsDelta::default(),
            vec![],
        ))
        .unwrap_err();
    assert!(
        matches!(
            err,
            EngineError::AgentInstanceElementInstanceInactive { .. }
        ),
        "got {err:?}"
    );

    // CREATE: a fresh instance whose agent is not yet registered.
    let (mut engine, pi, eik) = external_agent_instance();
    mark_cancel_pending(&mut engine, pi);
    let err = engine
        .apply_command(Command::CreateAgentInstance {
            element_instance_key: eik,
            job_key: 0,
            job_lease: String::new(),
            definition: crate::agent::AgentDefinition::default(),
            limits: None,
            history: vec![],
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            EngineError::AgentInstanceElementInstanceInactive { .. }
        ),
        "got {err:?}"
    );
    assert!(engine.state().instances[&pi].agent_instances.is_empty());
}

/// #2578 review: every chunk of a chunked cancel or signal broadcast carries
/// the originating command's `operationReference`, not only the first.
#[test]
fn continuation_chunks_inherit_the_operation_reference() {
    const OP: i64 = 4242;
    // Cancel chain.
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let (inst, _) = mi_instance(&mut engine, 8);
    let first = engine
        .apply_command_records_at(Command::cancel_instance(inst), 0, Some(OP))
        .unwrap();
    assert!(first.iter().all(|r| r.operation_reference == Some(OP)));
    let mut chunks = 0;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let records = engine
            .apply_command_records_at(Command::ContinueFanout { key }, 0, None)
            .unwrap();
        assert!(!records.is_empty());
        assert!(records.iter().all(|r| r.operation_reference == Some(OP)));
        chunks += 1;
    }
    assert!(chunks > 0, "the cancel must actually chunk");

    // Signal chain.
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine
        .apply_command(Command::DeployProcess(process_with_signal_catch()))
        .unwrap();
    for _ in 0..7 {
        engine
            .apply_command(Command::create_instance("await-signal"))
            .unwrap();
    }
    engine
        .apply_command_records_at(
            Command::BroadcastSignal {
                signal_name: "all-clear".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            },
            0,
            Some(OP),
        )
        .unwrap();
    let mut chunks = 0;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let records = engine
            .apply_command_records_at(Command::ContinueFanout { key }, 0, None)
            .unwrap();
        assert!(records.iter().all(|r| r.operation_reference == Some(OP)));
        chunks += 1;
    }
    assert!(chunks > 0, "the broadcast must actually chunk");
}

/// #2578 review: a snapshot taken MID-chain round-trips the pending
/// continuation (cursor, watermark, operation reference) through serde, and
/// the restored engine finishes the chain exactly as the original does.
#[cfg(feature = "serde")]
#[test]
fn mid_chain_snapshot_round_trips_and_resumes() {
    const OP: i64 = 99;
    let signal = |engine: &mut Engine| {
        engine
            .apply_command(Command::DeployProcess(process_with_signal_catch()))
            .unwrap();
        for _ in 0..7 {
            engine
                .apply_command(Command::create_instance("await-signal"))
                .unwrap();
        }
        engine
            .apply_command_records_at(
                Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                },
                0,
                Some(OP),
            )
            .unwrap();
    };
    let cancel = |engine: &mut Engine| {
        let (inst, _) = mi_instance(engine, 8);
        engine
            .apply_command_records_at(Command::cancel_instance(inst), 0, Some(OP))
            .unwrap();
    };
    for start in [signal as fn(&mut Engine), cancel] {
        let mut original = Engine::new();
        original.set_fanout_cap(CAP);
        start(&mut original);
        // Advance one continuation chunk so the cursor has moved.
        let key = original.pending_fanout_keys()[0];
        original
            .apply_command_records_at(Command::ContinueFanout { key }, 0, None)
            .unwrap();
        assert!(!original.state().pending_fanouts.is_empty(), "mid-chain");
        let json = serde_json::to_string(&original.snapshot()).unwrap();
        let mut restored = Engine::from_snapshot(serde_json::from_str(&json).unwrap());
        restored.set_fanout_cap(CAP);
        assert_eq!(
            restored.state().pending_fanouts,
            original.state().pending_fanouts
        );
        while let Some(key) = original.pending_fanout_keys().first().copied() {
            assert_eq!(restored.pending_fanout_keys().first().copied(), Some(key));
            let a = original
                .apply_command_records_at(Command::ContinueFanout { key }, 0, None)
                .unwrap();
            let b = restored
                .apply_command_records_at(Command::ContinueFanout { key }, 0, None)
                .unwrap();
            assert_eq!(a, b);
            assert!(b.iter().all(|r| r.operation_reference == Some(OP)));
        }
        assert!(restored.pending_fanout_keys().is_empty());
        assert_eq!(restored.state().instances, original.state().instances);
    }
}

/// Replica parity (#2578): the first-chunk watermark of an above-cap
/// broadcast derives from the MATCHING open subscriptions only. A cold
/// replica hydrates matching signal names only, so a newer non-matching
/// subscription resident on a hot replica must not change the recorded
/// `FanoutContinuationRecorded` watermark.
#[test]
fn signal_broadcast_watermark_ignores_non_matching_subscriptions() {
    let other = ProcessBuilder::new("await-other")
        .start_event("start")
        .signal_intermediate_catch_event("await", "other")
        .end_event("end")
        .connect("start", "await")
        .connect("await", "end")
        .build()
        .unwrap();
    let run = |with_other: bool| {
        let mut engine = Engine::new();
        engine.set_fanout_cap(CAP);
        engine
            .apply_command(Command::DeployProcess(process_with_signal_catch()))
            .unwrap();
        engine
            .apply_command(Command::DeployProcess(other.clone()))
            .unwrap();
        for _ in 0..5 {
            engine
                .apply_command(Command::create_instance("await-signal"))
                .unwrap();
        }
        if with_other {
            engine
                .apply_command(Command::create_instance("await-other"))
                .unwrap();
        }
        let events = engine
            .apply_command(Command::BroadcastSignal {
                signal_name: "all-clear".into(),
                variables: BTreeMap::new(),
                signal_key: Some(9_999_999),
            })
            .unwrap();
        events
            .into_iter()
            .filter(|e| matches!(e, Event::FanoutContinuationRecorded { .. }))
            .collect::<Vec<_>>()
    };
    let hot = run(true);
    assert_eq!(hot.len(), 1);
    assert_eq!(hot, run(false), "watermark must not depend on residency");
}

/// In-process drivers with no tick loop (wasm `TestEngine`,
/// simulators/replay) must never chunk a fan-out (#2578 review).
#[test]
fn unbounded_fanout_engine_never_chunks() {
    let engine = Engine::new_unbounded_fanout();
    assert_eq!(engine.fanout_cap, usize::MAX);
    assert_ne!(Engine::new().fanout_cap, usize::MAX);
}

/// #2578 review: resuming a tagged fan-out through the debugger keeps the
/// originating `operationReference` — both for a chunk the debugger drives
/// (`ContinueFanout` paused and resumed) and for a tagged command debugged
/// from the start — so every chunk after the resume stays attributed.
#[test]
fn debugger_resume_keeps_the_fanout_operation_reference() {
    use crate::engine::BreakCondition;
    const OP: i64 = 7_777;

    // A tick-style chunk driven through the debugger, paused mid-drain.
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let (inst, _) = mi_instance(&mut engine, 8);
    engine
        .apply_command_records_at(Command::cancel_instance(inst), 0, Some(OP))
        .unwrap();
    let key = engine.pending_fanout_keys()[0];
    let mut session = engine
        .debug_command_at(
            Command::ContinueFanout { key },
            0,
            vec![BreakCondition::EveryStep],
        )
        .unwrap();
    assert_eq!(session.operation_reference(), Some(OP));
    engine.debug_step(&mut session);
    session.set_breakpoints(Vec::new());
    engine.debug_resume(&mut session);
    assert!(!session.is_paused());
    assert!(session
        .records()
        .iter()
        .all(|r| r.operation_reference == Some(OP)));
    let mut chunks = 0;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        assert_eq!(engine.fanout_operation_reference(key), Some(OP));
        let records = engine
            .apply_command_records_at(Command::ContinueFanout { key }, 0, None)
            .unwrap();
        assert!(records.iter().all(|r| r.operation_reference == Some(OP)));
        chunks += 1;
    }
    assert!(chunks > 0, "chunks must remain after the debugged one");

    // A tagged command debugged from its first step, paused and resumed.
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let (inst, _) = mi_instance(&mut engine, 8);
    let mut session = engine
        .debug_command_records_at(
            Command::cancel_instance(inst),
            0,
            Some(OP),
            vec![BreakCondition::EveryStep],
        )
        .unwrap();
    engine.debug_step(&mut session);
    session.set_breakpoints(Vec::new());
    engine.debug_resume(&mut session);
    assert!(!session.is_paused());
    assert!(session
        .records()
        .iter()
        .all(|r| r.operation_reference == Some(OP)));
    let mut chunks = 0;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let records = engine
            .apply_command_records_at(Command::ContinueFanout { key }, 0, None)
            .unwrap();
        assert!(records.iter().all(|r| r.operation_reference == Some(OP)));
        chunks += 1;
    }
    assert!(chunks > 0, "the debugged cancel must chunk");
}

/// #2661 regression: a parent fanned out over call-activity children is
/// budgeted as a tree. The root's own records fit the cap, but its children's
/// do not, so the cancel chunks; the children halt from chunk one and every
/// chunk stays within the cap.
#[test]
fn cancel_budgets_call_activity_descendants_and_halts_them_from_chunk_one() {
    let leaf = ProcessBuilder::new("leaf")
        .start_event("ls")
        .service_task("leaf_work", "leaf-job")
        .end_event("le")
        .connect("ls", "leaf_work")
        .connect("leaf_work", "le")
        .build()
        .unwrap();
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c", "leaf")
        .with_multi_instance(
            "c",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("done")
        .connect("start", "c")
        .connect("c", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let mut log = engine.apply_command(Command::DeployProcess(leaf)).unwrap();
    log.extend(engine.apply_command(Command::DeployProcess(orch)).unwrap());
    let items = Value::List((0..6).map(Value::Int).collect());
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("items", items)]),
        ))
        .unwrap();
    let root = created.iter().find_map(|e| e.instance_key()).unwrap();
    log.extend(created);
    let children: Vec<Key> = engine
        .state()
        .instances
        .values()
        .filter(|i| i.parent_process_instance_key == Some(root))
        .map(|i| i.key)
        .collect();
    assert_eq!(children.len(), 6);

    let first = engine
        .apply_command(Command::cancel_instance(root))
        .unwrap();
    assert_eq!(recorded(&first), 1, "the tree exceeds the cap: chunked");
    let terminal = |e: &Event| {
        matches!(
            e,
            Event::JobCanceled { .. } | Event::ProcessInstanceTerminated { .. }
        )
    };
    assert!(count(&first, terminal) <= CAP);
    log.extend(first);
    // Halted from chunk one: no child job activates or completes.
    let now = engine.now;
    assert!(engine
        .apply_command(Command::activate_jobs("leaf-job", "w", 100, 1_000, now))
        .unwrap()
        .is_empty());
    let live_child_job = engine
        .state()
        .jobs
        .values()
        .find(|j| children.contains(&j.instance_key) && j.state == state::JobState::Created)
        .map(|j| j.key)
        .unwrap();
    assert!(matches!(
        engine.apply_command(Command::complete_job(live_child_job)),
        Err(EngineError::JobNotFound { .. })
    ));
    assert_replays(&engine, &log);

    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let events = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        assert!(count(&events, terminal) <= CAP + 1, "{events:?}");
        log.extend(events);
    }
    for k in children.iter().chain([&root]) {
        assert_eq!(
            engine.state().instances[k].state,
            ProcessInstanceState::Terminated
        );
        assert_eq!(
            count(&log, |e| matches!(
                e,
                Event::ProcessInstanceTerminated { instance_key, .. } if instance_key == k
            )),
            1
        );
    }
    assert_replays(&engine, &log);
}

fn canceling_listener_tasks(engine: &mut Engine, n: usize) -> Key {
    let def = ProcessBuilder::new("approvals")
        .start_event("start")
        .user_task("review")
        .with_multi_instance(
            "review",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .with_task_listeners(
            "review",
            vec![tl(TaskListenerEventType::Canceling, "onCancel")],
        )
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let items = Value::List((0..n as i64).map(Value::Int).collect());
    let created = engine
        .apply_command(Command::create_instance_with(
            "approvals",
            vars(&[("items", items)]),
        ))
        .unwrap();
    created.iter().find_map(|e| e.instance_key()).unwrap()
}

fn listener_jobs_started(events: &[Event]) -> usize {
    count(events, |e| {
        matches!(e, Event::UserTaskTransitionDeferred { .. })
    })
}

/// #2661 regression: `canceling` listener starts are budgeted. More tasks
/// than the cap chunk the cancel, every chunk starts at most the cap of
/// chains, chains started earlier keep their jobs across chunks, and the
/// instance terminates only once every chain (started or not) drained.
#[test]
fn cancel_budgets_canceling_listener_starts_and_waits_for_every_chain() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let n = 7;
    let inst = canceling_listener_tasks(&mut engine, n);
    let first = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert_eq!(recorded(&first), 1, "listener starts count toward the cap");
    assert!(listener_jobs_started(&first) <= CAP);
    let mut started = listener_jobs_started(&first);
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let events = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        assert!(listener_jobs_started(&events) <= CAP);
        assert!(
            !events.iter().any(|e| matches!(
                e,
                Event::JobCanceled { .. } | Event::UserTaskCanceled { .. }
            )),
            "started chains keep their jobs: {events:?}"
        );
        assert!(!events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceTerminated { .. })));
        started += listener_jobs_started(&events);
    }
    assert_eq!(started, n);
    let alive = engine
        .state()
        .jobs
        .values()
        .filter(|j| j.job_type == "onCancel" && j.state == state::JobState::Created)
        .count();
    assert_eq!(alive, n, "every chain's job is alive");
    // Activation is itself capped per command: drain it over several.
    let mut jobs = Vec::new();
    while jobs.len() < n {
        let batch = engine.activate_jobs("onCancel", "W", 100, 1_000, 0);
        assert!(!batch.is_empty());
        jobs.extend(batch);
    }
    for (i, job) in jobs.iter().enumerate() {
        assert_eq!(
            engine.state().instances[&inst].state,
            ProcessInstanceState::Terminating
        );
        let events = engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
        let terminated = events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceTerminated { .. }));
        assert_eq!(terminated, i + 1 == n, "only the last chain terminates");
    }
}

/// #2661 review: an incident raised by a `canceling` chain started in an
/// earlier chunk (here a failing `retries` expression) is the chain's
/// recovery path. A later chunk must not resolve it: the task would stay
/// pending with nothing left to redrive, blocking termination forever.
#[test]
fn later_cancel_chunks_keep_incidents_of_retained_canceling_chains() {
    retained_canceling_chain_incidents_survive(7);
}

/// #2821 review r4971939650: with many retained `canceling` chains each
/// holding an incident, a chunk must not rescan the instance's live tasks
/// once per incident (quadratic per chunk). The incident filter answers
/// from the per-instance `canceling_user_tasks` index, so a chunk's work
/// stays linear in the backlog.
#[test]
fn retained_chain_incident_filter_is_not_quadratic_per_chunk() {
    retained_canceling_chain_incidents_survive(80);
}

fn retained_canceling_chain_incidents_survive(n: i64) {
    use crate::state::element_index::{live_visits, reset_live_visits};
    let backlog = usize::try_from(n).unwrap();
    // Linear in the backlog: the phase collectors may each walk the
    // instance's remaining live records, never backlog² of them.
    let per_command = 2 * 9 * (CAP + 1) + 8 * backlog;
    let def = ProcessBuilder::new("approvals")
        .start_event("start")
        .user_task("review")
        .with_multi_instance(
            "review",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .with_task_listeners(
            "review",
            vec![TaskListener {
                event_type: TaskListenerEventType::Canceling,
                job_type: "onCancel".to_string(),
                retries: Some("=count(missing)".to_string()),
            }],
        )
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let items = Value::List((0..n).map(Value::Int).collect());
    let inst = engine
        .apply_command(Command::create_instance_with(
            "approvals",
            vars(&[("items", items)]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    reset_live_visits();
    let mut log = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert_eq!(recorded(&log), 1, "chunked");
    assert!(
        live_visits() <= per_command,
        "first chunk: {}",
        live_visits()
    );
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        reset_live_visits();
        log.extend(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
        assert!(
            live_visits() <= per_command,
            "a chunk visited {} live records for a backlog of {backlog}",
            live_visits()
        );
    }
    let raised = count(&log, |e| matches!(e, Event::IncidentRaised { .. }));
    assert!(raised > 0, "the listener expression must fail: {log:?}");
    assert_eq!(
        count(&log, |e| matches!(e, Event::IncidentResolved { .. })),
        0,
        "no chain incident may be resolved by a later chunk: {log:?}"
    );
    let open = engine
        .state()
        .incidents
        .values()
        .filter(|i| i.instance_key == inst && i.state == state::IncidentState::Active)
        .count();
    assert_eq!(open, raised);
    assert_eq!(
        engine.state().instances[&inst].state,
        ProcessInstanceState::Terminating
    );
}

/// #2661 review: a call-activity descendant halted by a chunked cancel stays
/// resident. Cold-spilling it would break the ancestor walk of
/// `cancel_is_pending`, so a host would hydrate a recipient it must skip.
#[test]
fn pending_cancel_descendants_are_pinned_against_cold_spill() {
    let leaf = ProcessBuilder::new("leaf")
        .start_event("ls")
        .service_task("leaf_work", "leaf-job")
        .end_event("le")
        .connect("ls", "leaf_work")
        .connect("leaf_work", "le")
        .build()
        .unwrap();
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c", "leaf")
        .with_multi_instance(
            "c",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("done")
        .connect("start", "c")
        .connect("c", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine.apply_command(Command::DeployProcess(leaf)).unwrap();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
    let items = Value::List((0..6).map(Value::Int).collect());
    let root = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("items", items)]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let first = engine
        .apply_command(Command::cancel_instance(root))
        .unwrap();
    assert_eq!(recorded(&first), 1, "chunked");
    let live: Vec<Key> = engine
        .state()
        .instances
        .values()
        .filter(|i| {
            i.parent_process_instance_key == Some(root) && i.state == ProcessInstanceState::Active
        })
        .map(|i| i.key)
        .collect();
    assert!(!live.is_empty(), "some descendants outlive chunk one");
    assert_eq!(engine.cold_spillable_count(), 0);
    for child in live {
        assert!(engine.cancel_is_pending(child));
        assert!(engine.snapshot_instance(child).is_none());
    }
}

/// #2661 review: a chunked cancel leaves embedded sub-processes parked on
/// end listeners `Active` between chunks. The drained-sub-process sweep
/// must not re-drive their completion (recreating the end-listener jobs a
/// chunk just canceled), or the cancel never finishes.
#[test]
fn chunked_cancel_does_not_recreate_subprocess_end_listener_jobs() {
    let n = 4;
    let mut b = ProcessBuilder::new("subs")
        .start_event("start")
        .parallel_gateway("fork")
        .connect("start", "fork");
    for i in 0..n {
        let sub = format!("sub{i}");
        let s = format!("sub{i}_start");
        let e = format!("sub{i}_end");
        b = b
            .sub_process(sub.clone(), s.clone())
            .with_listeners(
                sub.clone(),
                Vec::new(),
                vec![el(ListenerEventType::End, "onEnd")],
            )
            .start_event(s.clone())
            .contained_in(s.clone(), sub.clone())
            .end_event(e.clone())
            .contained_in(e.clone(), sub.clone())
            .connect(s, e)
            .connect("fork", sub);
    }
    let def = b.build().unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = match engine
        .apply_command(Command::create_instance("subs"))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        }) {
        Some(k) => k,
        None => panic!("instance created"),
    };
    let live = |engine: &Engine| {
        engine
            .state()
            .jobs
            .values()
            .filter(|j| j.job_type == "onEnd" && j.state == state::JobState::Created)
            .count()
    };
    assert_eq!(
        live(&engine),
        n,
        "each sub-process parks on its end listener"
    );
    let mut events = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    let mut chunks = 0;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        assert!(
            !events.iter().any(|e| matches!(
                e,
                Event::JobCreated { .. } | Event::ExecutionListenerJobCreated { .. }
            )),
            "a cancel chunk recreated a listener job: {events:?}"
        );
        chunks += 1;
        assert!(chunks <= n, "cancel never finishes");
        events = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
    }
    assert!(!events.iter().any(|e| matches!(
        e,
        Event::JobCreated { .. } | Event::ExecutionListenerJobCreated { .. }
    )));
    assert!(chunks >= 1, "the cancel must chunk");
    assert_eq!(live(&engine), 0);
    assert_eq!(
        engine.state().instances[&inst].state,
        ProcessInstanceState::Terminated
    );
}

/// #2661 review: as above, but the sub-processes live in a call-activity
/// child, which stays `Active` while its parent's cancel chunks. The drained-sub-process sweep
/// must not re-drive their completion (recreating the end-listener jobs a
/// chunk just canceled), or the cancel never finishes.
#[test]
fn chunked_cancel_does_not_recreate_end_listener_jobs_in_a_called_child() {
    let n = 4;
    let mut b = ProcessBuilder::new("subs")
        .start_event("start")
        .parallel_gateway("fork")
        .connect("start", "fork");
    for i in 0..n {
        let sub = format!("sub{i}");
        let s = format!("sub{i}_start");
        let e = format!("sub{i}_end");
        b = b
            .sub_process(sub.clone(), s.clone())
            .with_listeners(
                sub.clone(),
                Vec::new(),
                vec![el(ListenerEventType::End, "onEnd")],
            )
            .start_event(s.clone())
            .contained_in(s.clone(), sub.clone())
            .end_event(e.clone())
            .contained_in(e.clone(), sub.clone())
            .connect(s, e)
            .connect("fork", sub);
    }
    let def = b.build().unwrap();
    let parent = ProcessBuilder::new("caller")
        .start_event("start")
        .call_activity("call", "subs")
        .end_event("end")
        .connect("start", "call")
        .connect("call", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::DeployProcess(parent))
        .unwrap();
    let inst = match engine
        .apply_command(Command::create_instance("caller"))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        }) {
        Some(k) => k,
        None => panic!("instance created"),
    };
    let live = |engine: &Engine| {
        engine
            .state()
            .jobs
            .values()
            .filter(|j| j.job_type == "onEnd" && j.state == state::JobState::Created)
            .count()
    };
    assert_eq!(
        live(&engine),
        n,
        "each sub-process parks on its end listener"
    );
    let mut events = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    let mut chunks = 0;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        assert!(
            !events.iter().any(|e| matches!(
                e,
                Event::JobCreated { .. } | Event::ExecutionListenerJobCreated { .. }
            )),
            "a cancel chunk recreated a listener job: {events:?}"
        );
        chunks += 1;
        assert!(chunks <= n, "cancel never finishes");
        events = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
    }
    assert!(!events.iter().any(|e| matches!(
        e,
        Event::JobCreated { .. } | Event::ExecutionListenerJobCreated { .. }
    )));
    assert!(chunks >= 1, "the cancel must chunk");
    assert_eq!(live(&engine), 0);
    assert_eq!(
        engine.state().instances[&inst].state,
        ProcessInstanceState::Terminated
    );
}

/// #2661 review: a chain started by an early chunk cannot drain while later
/// chunks remain. Its job is NOT_FOUND to every command until the cancel's
/// last chunk (`pending_cancel_rejection`), so the instance can't terminate
/// before every chain has started. After the last chunk, it terminates once,
/// when the last chain drains.
#[test]
fn started_chains_cannot_drain_before_later_cancel_chunks() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let n = 7;
    let inst = canceling_listener_tasks(&mut engine, n);
    engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    let live = |engine: &Engine| -> Vec<Key> {
        engine
            .state()
            .jobs
            .values()
            .filter(|j| j.job_type == "onCancel" && j.state == state::JobState::Created)
            .map(|j| j.key)
            .collect()
    };
    let mut chunks = 0;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        let started = live(&engine);
        assert!(!started.is_empty());
        for job_key in &started {
            let err = engine
                .apply_command(Command::complete_job(*job_key))
                .unwrap_err();
            assert_eq!(err, EngineError::JobNotFound { job_key: *job_key });
        }
        assert!(engine
            .activate_jobs("onCancel", "W", 100, 1_000, 0)
            .is_empty());
        engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        chunks += 1;
    }
    assert!(chunks >= 2, "the cancel spans several chunks");
    let mut jobs = Vec::new();
    while jobs.len() < n {
        let batch = engine.activate_jobs("onCancel", "W", 100, 1_000, 0);
        assert!(!batch.is_empty());
        jobs.extend(batch);
    }
    let mut terminations = 0;
    for (i, job) in jobs.iter().enumerate() {
        let events = engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
        let t = count(&events, |e| {
            matches!(e, Event::ProcessInstanceTerminated { .. })
        });
        assert_eq!(t, usize::from(i + 1 == n), "only the last chain terminates");
        terminations += t;
    }
    assert_eq!(terminations, 1);
    assert_eq!(
        engine.state().instances[&inst].state,
        ProcessInstanceState::Terminated
    );
}

/// #2660: the fan-out latch is recorded by the first continuation, survives
/// the continuation clearing (sticky), a snapshot round-trip and journal
/// replay, and selects the snapshot format a pre-#2578 reader refuses. A
/// broadcast that never chunks leaves the latch, and the written format,
/// untouched.
#[cfg(feature = "serde")]
#[test]
fn fanout_latch_is_sticky_and_fences_the_snapshot_format() {
    let broadcast = |engine: &mut Engine, instances: usize| -> Vec<Event> {
        let mut log = engine
            .apply_command(Command::DeployProcess(process_with_signal_catch()))
            .unwrap();
        for _ in 0..instances {
            log.extend(
                engine
                    .apply_command(Command::create_instance("await-signal"))
                    .unwrap(),
            );
        }
        log.extend(
            engine
                .apply_command(Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                })
                .unwrap(),
        );
        log
    };

    // Within the cap: no continuation, no latch, pre-#2660 format.
    let mut small = Engine::new();
    small.set_fanout_cap(CAP);
    broadcast(&mut small, CAP);
    assert!(!small.fanout_continuations_required());
    assert_eq!(
        small.state().snapshot_format_version(),
        crate::PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION
    );
    let json = serde_json::to_string(&small.snapshot()).unwrap();
    assert!(!json.contains("fanout_continuations_latched"), "additive");

    // Above the cap: the first chunk records a continuation and the latch.
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    let mut log = broadcast(&mut engine, 7);
    assert!(engine.fanout_continuations_required());
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION
    );
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        log.extend(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
    }
    assert!(engine.state().pending_fanouts.is_empty());
    assert_eq!(cleared(&log), 1);
    // Sticky: an older retained snapshot may still hold the continuation.
    assert!(engine.fanout_continuations_required(), "one-way");
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION
    );
    // Snapshot-only restart and journal replay both restore it.
    let json = serde_json::to_string(&engine.snapshot()).unwrap();
    let restored = Engine::from_snapshot(serde_json::from_str(&json).unwrap());
    assert!(restored.fanout_continuations_required());
    assert!(Engine::replay(log.iter().cloned()).fanout_continuations_required());
}

/// #2660 review: a #2647 snapshot carries `pending_fanouts` but no latch
/// field; snapshot-only recovery must latch the fence from the pending
/// fan-outs so it survives the continuation clearing.
#[cfg(feature = "serde")]
#[test]
fn snapshot_without_latch_field_relatches_from_pending_fanouts() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine
        .apply_command(Command::DeployProcess(process_with_signal_catch()))
        .unwrap();
    for _ in 0..7 {
        engine
            .apply_command(Command::create_instance("await-signal"))
            .unwrap();
    }
    engine
        .apply_command(Command::BroadcastSignal {
            signal_name: "all-clear".into(),
            variables: BTreeMap::new(),
            signal_key: None,
        })
        .unwrap();
    assert!(!engine.state().pending_fanouts.is_empty());
    let mut value = serde_json::to_value(engine.snapshot()).unwrap();
    let removed = value["state"]
        .as_object_mut()
        .unwrap()
        .remove("fanout_continuations_latched");
    assert!(removed.is_some(), "field present before stripping");
    let mut restored = Engine::from_snapshot(serde_json::from_value(value).unwrap());
    restored.set_fanout_cap(CAP);
    assert!(restored.fanout_continuations_required());
    while let Some(key) = restored.pending_fanout_keys().first().copied() {
        restored
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
    }
    assert!(restored.state().pending_fanouts.is_empty());
    assert!(restored.fanout_continuations_required(), "sticky");
    assert_eq!(
        restored.state().snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION
    );
}

/// #2660: the format selection is total over the latches and monotonic in
/// them; the configuration-distribution latch (#3606) alone reaches the
/// current format whatever else is set, the boundary `canceling`-listener
/// latch (#3464) alone the one before it, the enforcement-policy latch (#3455)
/// alone the one before that, the forced-teardown latch (#3558) alone the one
/// before that, the script-tool latch (#2906) alone the one before that, the
/// fan-out latch alone the one before the identity revisions. #3597: the
/// policy alone (unfenced, as during a rolling upgrade from v0.24.1) keeps
/// the pre-#3455 v8 slot; only the downgrade fence selects v12.
#[test]
fn snapshot_format_version_orders_the_latches() {
    use crate::PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION as V17;
    use crate::{
        snapshot_format_version as v, PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION as V16,
        PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION as V9,
        PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION as V12,
        PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION as V13,
        PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION as V7,
        PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION as V11,
        PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION as V6,
        PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION as V10,
        PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION as V8,
        PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION as V14,
        PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION as V15,
        PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION as V5, SNAPSHOT_FORMAT_VERSION as V18,
    };
    for mask in 0u16..8192 {
        let activated = mask & 4096 != 0;
        let staged = mask & 512 != 0;
        let output = mask & 1024 != 0;
        let adhoc = mask & 2048 != 0;
        let (sda, fanout, policy, revision, script, teardown, boundary, fenced, config) = (
            mask & 1 != 0,
            mask & 2 != 0,
            mask & 4 != 0,
            mask & 8 != 0,
            mask & 16 != 0,
            mask & 32 != 0,
            mask & 64 != 0,
            mask & 128 != 0,
            mask & 256 != 0,
        );
        let expected = if activated {
            V18
        } else if adhoc {
            V17
        } else if output {
            V16
        } else if staged {
            V15
        } else if config {
            V14
        } else if boundary {
            V13
        } else if fenced {
            V12
        } else if teardown {
            V11
        } else if script {
            V10
        } else if revision {
            V9
        } else if policy {
            V8
        } else if fanout {
            V7
        } else if sda {
            V6
        } else {
            V5
        };
        let got = v(
            sda, fanout, policy, revision, script, teardown, boundary, fenced, config, staged,
            output, adhoc, activated,
        );
        assert_eq!(got, expected, "{mask:013b}");
    }
    const {
        assert!(
            V5 < V6
                && V6 < V7
                && V7 < V8
                && V8 < V9
                && V9 < V10
                && V10 < V11
                && V11 < V12
                && V12 < V13
                && V13 < V14
                && V14 < V15
                && V15 < V16
                && V16 < V17
                && V17 < V18
        )
    };
}

/// #3558 red/green: recording a forced `CancelInstance` continuation latches
/// the one-way teardown fence (current snapshot format, peer requirement),
/// which survives the continuation being cleared; an unforced cancel
/// continuation and any other continuation leave it unset.
#[test]
fn forced_teardown_continuation_latches_the_snapshot_fence() {
    use crate::state::{apply, FanoutContinuation, State};
    let record = |forced: bool| Event::FanoutContinuationRecorded {
        partition: 0,
        key: 77,
        continuation: FanoutContinuation::CancelInstance {
            instance_key: 5,
            operation_reference: None,
            forced,
        },
    };
    let mut unforced = State::default();
    apply(&mut unforced, &record(false));
    assert!(!unforced.fanout_teardown_latched);
    assert!(
        unforced.snapshot_format_version()
            < crate::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
    );

    let mut forced = State::default();
    apply(&mut forced, &record(true));
    assert!(forced.fanout_teardown_latched);
    apply(
        &mut forced,
        &Event::FanoutContinuationCleared {
            partition: 0,
            key: 77,
        },
    );
    assert!(forced.pending_fanouts.is_empty());
    assert!(forced.fanout_teardown_latched, "the fence is one-way");
    assert_eq!(
        forced.snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
    );
}

/// #2663: the capped cancel collectors read each phase in key order and stop
/// at the limit. Each capped read is the key-ordered prefix of the full phase
/// (the pre-#2663 sort-then-truncate), and the capped count agrees with the
/// full count up to the limit, so chunks emit the same records as before.
#[test]
fn capped_cancel_collectors_are_the_key_ordered_prefix() {
    let mut engine = Engine::new();
    let (inst, _) = mi_instance(&mut engine, 8);
    for phase in 0..7 {
        let full = engine.cancel_phase_events(inst, phase, usize::MAX);
        for limit in 0..=full.len() + 1 {
            let capped = engine.cancel_phase_events(inst, phase, limit);
            assert_eq!(capped.as_slice(), &full[..limit.min(full.len())]);
            assert_eq!(
                engine.cancel_phase_count_capped(inst, phase, limit),
                limit.min(full.len())
            );
        }
    }
    let jobs = engine.cancel_phase_events(inst, 0, usize::MAX);
    let job_keys: Vec<Key> = jobs
        .into_iter()
        .filter_map(|e| match e {
            Event::JobCanceled { job_key, .. } => Some(job_key),
            _ => None,
        })
        .collect();
    assert_eq!(job_keys.len(), 8);
    assert!(
        job_keys.windows(2).all(|w| w[0] < w[1]),
        "ascending key order"
    );
}

/// #2663: a called child's teardown is counted and collected lazily, capped,
/// and is exactly the eager `discard_instance_token_events` plus the child's
/// `ProcessInstanceTerminated`, in the same order, at every limit.
#[test]
fn descendant_teardown_iter_matches_discard_events() {
    let leaf = ProcessBuilder::new("leaf")
        .start_event("ls")
        .service_task("leaf_work", "leaf-job")
        .with_multi_instance(
            "leaf_work",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .timer_boundary_event("leaf_timer", "leaf_work", 60_000)
        .message_boundary_event("leaf_msg", "leaf_work", "leaf-msg", "=\"k\"")
        .signal_boundary_event("leaf_sig", "leaf_work", "leaf-sig")
        .conditional_boundary_event("leaf_cond", "leaf_work", "=never = true")
        .user_task("leaf_ut")
        .parallel_gateway("fork")
        .end_event("le")
        .end_event("le_ut")
        .end_event("le_b")
        .connect("ls", "fork")
        .connect("fork", "leaf_work")
        .connect("fork", "leaf_ut")
        .connect("leaf_work", "le")
        .connect("leaf_ut", "le_ut")
        .connect("leaf_timer", "le_b")
        .connect("leaf_msg", "le_b")
        .connect("leaf_sig", "le_b")
        .connect("leaf_cond", "le_b")
        .build()
        .unwrap();
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c", "leaf")
        .end_event("done")
        .connect("start", "c")
        .connect("c", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(leaf)).unwrap();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
    let items = Value::List((0..7).map(Value::Int).collect());
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("items", items)]),
        ))
        .unwrap();
    let root = created.iter().find_map(|e| e.instance_key()).unwrap();
    let child = engine
        .state()
        .instances
        .values()
        .find(|i| i.parent_process_instance_key == Some(root))
        .map(|i| i.key)
        .unwrap();
    let mut full = engine.discard_instance_token_events(child);
    full.push(Event::ProcessInstanceTerminated {
        instance_key: child,
        terminated_at: 0,
    });
    // Every phase is non-empty, so a predicate or ordering drift in any of
    // them fails the equivalence below.
    let kinds: Vec<u8> = full
        .iter()
        .map(|e| match e {
            Event::JobCanceled { .. } => 0,
            Event::TimerCanceled { .. } => 1,
            Event::MessageSubscriptionClosing { .. }
            | Event::MessageSubscriptionCanceled { .. } => 2,
            Event::SignalSubscriptionCanceled { .. } => 3,
            Event::ConditionalSubscriptionCanceled { .. } => 4,
            Event::UserTaskCanceled { .. } => 5,
            Event::ProcessInstanceTerminated { .. } => 6,
            other => panic!("unexpected teardown record {other:?}"),
        })
        .collect();
    for k in 0..=6u8 {
        assert!(kinds.contains(&k), "phase {k} is empty: {kinds:?}");
    }
    assert!(kinds.windows(2).all(|w| w[0] <= w[1]), "phase order");
    for limit in 0..=full.len() + 1 {
        assert_eq!(
            engine.descendant_teardown_events(child, limit).as_slice(),
            &full[..limit.min(full.len())]
        );
        assert_eq!(
            engine.descendant_teardown_count_capped(child, limit),
            limit.min(full.len())
        );
    }
}

/// #2662: one `TriggerTimers` shares ONE fan-out budget across in-instance
/// timers, start timers, message expiry and deferred-start expiry. Before,
/// each source got a full cap, so a mixed backlog fanned out up to several
/// times the cap in one tick. Every source with due work still progresses in
/// every tick, and the partially granted deferred-start source removes its
/// OLDEST deadlines first (deadlines here run opposite to publish order).
#[test]
fn mixed_timer_backlog_shares_one_budget_per_tick() {
    drain_four_source_backlog(6);
}

/// #2817: under a backlog on all four sources larger than the shared budget,
/// the deferred-start source never fires more than its kernel grant, takes
/// its oldest deadlines first, and every source progresses each tick, for
/// every cap, including caps 1-3 (clamped up to the four sources).
#[test]
fn deferred_start_truncation_respects_its_grant_for_every_cap() {
    for cap in 1..=8 {
        drain_four_source_backlog(cap);
    }
}

/// Drains a backlog on all four `TriggerTimers` sources (8 in-instance
/// timers, 4 start timers, 16 buffered-message expiries, 8 deferred-start
/// expiries) under fan-out `cap`, asserting the shared-budget properties
/// tick by tick.
fn drain_four_source_backlog(cap: usize) {
    let budget = fanout_budget::tick_budget(cap);
    assert!(
        budget >= fanout_budget::TICK_SOURCES,
        "caps below 4 clamp up"
    );
    let mut engine = Engine::new();
    engine.set_fanout_cap(cap);
    engine
        .apply_command(Command::DeployProcess(process_with_timer_boundary()))
        .unwrap();
    for i in 0..4 {
        engine
            .apply_command(Command::DeployProcess(
                ProcessBuilder::new(format!("delayed-{i}"))
                    .timer_start_event_once("start", 10_000)
                    .end_event("end")
                    .connect("start", "end")
                    .build()
                    .unwrap(),
            ))
            .unwrap();
    }
    engine
        .apply_command(Command::DeployProcess(
            ProcessBuilder::new("gated")
                .message_start_event("ms", "go")
                .service_task("work", "w")
                .end_event("end")
                .connect("ms", "work")
                .connect("work", "end")
                .build()
                .unwrap(),
        ))
        .unwrap();
    let publish_go = |ttl: u64| Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "go".into(),
        correlation_key: "g".into(),
        variables: BTreeMap::new(),
        business_id: None,
        message_key: None,
        time_to_live: Some(ttl),
        message_id: None,
        deadline: None,
    };
    // The first publish starts the lock holder; the rest defer behind it,
    // later publishes with EARLIER deadlines.
    engine.apply_command(publish_go(0)).unwrap();
    for i in 0..8u64 {
        engine.apply_command(publish_go(5_000 - 500 * i)).unwrap();
    }
    for _ in 0..8 {
        engine
            .apply_command(Command::create_instance("ship"))
            .unwrap();
    }
    for i in 0..8 {
        engine
            .apply_command(Command::CorrelateMessage {
                synchronous_correlation: false,
                message_name: "nobody-listens".into(),
                correlation_key: format!("k{i}"),
                variables: BTreeMap::new(),
                business_id: None,
                message_key: None,
                time_to_live: Some(1_000),
                message_id: None,
                deadline: None,
            })
            .unwrap();
    }
    let now = engine.now + 120_000;
    let (mut timers, mut starts, mut expired) = (0, 0, 0);
    let mut removed_ticks: Vec<Vec<Key>> = Vec::new();
    // Backlog left per source: timers, start timers, message expiry,
    // deferred-start expiry.
    let mut left = [8usize, 4, 16, 8];
    loop {
        // The rotation the engine will use this tick: the source holding the
        // oldest due item, read from state before the command applies.
        let rotate = fanout_budget::oldest_source([
            engine
                .state
                .timers
                .values()
                .filter(|t| t.state == state::TimerState::Created && t.due_at <= now)
                .map(|t| t.due_at)
                .min(),
            engine
                .state
                .start_timers
                .values()
                .filter_map(|t| t.due_at.filter(|d| *d <= now))
                .min(),
            engine
                .state
                .expired_buffered_messages_by_deadline(now, budget)
                .first()
                .map(|&(at, _)| at),
            engine.state.oldest_expired_deferred_start_deadline(now),
        ]);
        let events = engine
            .apply_command(Command::TriggerTimers { now })
            .unwrap();
        let t = count(&events, |e| matches!(e, Event::TimerTriggered { .. }));
        let s = count(&events, |e| {
            matches!(e, Event::ProcessStartTimerFired { .. })
        });
        let m = count(&events, |e| matches!(e, Event::MessageExpired { .. }));
        let removed: Vec<Key> = events
            .iter()
            .filter_map(|e| match e {
                Event::MessageStartDeferredRemoved { message_key, .. } => Some(*message_key),
                _ => None,
            })
            .collect();
        let d = removed.len();
        if t + s + m + d == 0 {
            break;
        }
        assert!(
            t + s + m + d <= budget,
            "cap {cap}: one budget per tick: {t}+{s}+{m}+{d}"
        );
        // The collectors read the expiry sources at most `budget` deep; the
        // timer sources are read whole. The deferred-start source fires no
        // more than its kernel grant for THIS tick's rotation.
        let demand = [left[0], left[1], left[2].min(budget), left[3].min(budget)];
        let grant = fanout_budget::share_tick_budget(demand, cap, rotate)[3];
        assert!(
            d <= grant,
            "cap {cap}: deferred starts {d} exceed grant {grant} (rotation {rotate})"
        );
        // Every source with backlog left progresses in every tick.
        for (i, got) in [t, s, m, d].into_iter().enumerate() {
            assert!(
                left[i] == 0 || got > 0,
                "cap {cap}: source {i} starved: {t}+{s}+{m}+{d} with {left:?} left"
            );
        }
        if left[3] > budget.div_ceil(fanout_budget::TICK_SOURCES) && left.iter().all(|&l| l > 0) {
            assert!(
                d < left[3],
                "cap {cap}: deferred starts are only partially granted"
            );
        }
        for (l, got) in left.iter_mut().zip([t, s, m, d]) {
            *l = l.saturating_sub(got);
        }
        timers += t;
        starts += s;
        expired += m;
        removed_ticks.push(removed);
    }
    // The 8 deferred start messages are also buffered with their TTL, so
    // they expire as messages too (8 + 8).
    assert_eq!(
        (timers, starts, expired),
        (8, 4, 16),
        "cap {cap}: everything drains"
    );
    // Oldest deadline first: later publishes (higher keys) carry earlier
    // deadlines, so every tick removes keys above all later ticks' keys.
    let flat: Vec<Key> = removed_ticks.concat();
    assert_eq!(flat.len(), 8, "every deferred start drains");
    for (i, tick) in removed_ticks.iter().enumerate() {
        for later in &removed_ticks[i + 1..] {
            for k in later {
                assert!(tick.iter().all(|x| x > k), "oldest deadlines first");
            }
        }
    }
}

/// #2662 review: a cap below the source count is clamped up to it, so a
/// backlogged source can never be starved by another that stays supplied
/// (e.g. newly armed past-date timers, or a repeated `now`): every tick at
/// the SAME `now` serves BOTH the timer and the message source.
#[test]
fn cap_one_ticks_serve_every_backlogged_source_each_tick() {
    let mut engine = Engine::new();
    engine.set_fanout_cap(1);
    engine
        .apply_command(Command::DeployProcess(process_with_timer_boundary()))
        .unwrap();
    let base = engine.now;
    for i in 0..3u64 {
        engine.now = base + 10 * i;
        engine
            .apply_command(Command::CorrelateMessage {
                synchronous_correlation: false,
                message_name: "nobody-listens".into(),
                correlation_key: format!("k{i}"),
                variables: BTreeMap::new(),
                business_id: None,
                message_key: None,
                time_to_live: Some(5_000),
                message_id: None,
                deadline: None,
            })
            .unwrap();
        engine.now = base + 10 * i + 5;
        engine
            .apply_command(Command::create_instance("ship"))
            .unwrap();
    }
    let now = base + 100_000;
    let (mut timers_left, mut messages_left) = (3usize, 3usize);
    for _ in 0..4 {
        let events = engine
            .apply_command(Command::TriggerTimers { now })
            .unwrap();
        let t = count(&events, |e| matches!(e, Event::TimerTriggered { .. }));
        let m = count(&events, |e| matches!(e, Event::MessageExpired { .. }));
        if t + m == 0 {
            break;
        }
        assert!(
            t + m <= fanout_budget::tick_budget(1),
            "bounded by the tick budget"
        );
        assert!(
            t >= 1 || timers_left == 0,
            "the timer source progresses every tick it has demand"
        );
        assert!(
            m >= 1 || messages_left == 0,
            "the message source progresses every tick it has demand"
        );
        timers_left -= t;
        messages_left -= m;
    }
    assert_eq!((timers_left, messages_left), (0, 0), "everything drains");
}

/// #2821: a chunked cancel's TRAVERSAL is bounded, not just what it emits.
/// The collectors read the instance's slice of the per-instance live index,
/// so a chunk visits at most its budget (plus the one-past-the-cap probe)
/// per phase: never another instance's records (a large bystander backlog
/// on the partition), and never the prefix an earlier chunk already
/// cancelled (cancelled jobs stay in `jobs` / `jobs_by_instance`). Before
/// the index every chunk re-walked the instance's cancelled jobs and every
/// timer / subscription / user task / incident on the partition.
#[test]
fn chunked_cancel_traversal_is_bounded_per_chunk() {
    use crate::state::element_index::{live_visits, reset_live_visits};
    // Per command: the up-front budget check and the chunk each read at
    // most `CAP + 1` live records per phase source.
    let per_command = 2 * 9 * (CAP + 1);
    for bystanders in [0usize, 64] {
        let mut engine = Engine::new();
        engine.set_fanout_cap(CAP);
        engine
            .apply_command(Command::DeployProcess(process_with_timer_boundary()))
            .unwrap();
        for _ in 0..bystanders {
            engine
                .apply_command(Command::create_instance("ship"))
                .unwrap();
        }
        let n = 40;
        let (inst, _) = mi_instance(&mut engine, n);
        reset_live_visits();
        let first = engine
            .apply_command(Command::cancel_instance(inst))
            .unwrap();
        assert_eq!(recorded(&first), 1, "chunked");
        assert!(live_visits() > 0, "the collectors walk the live index");
        assert!(
            live_visits() <= per_command,
            "first chunk visited {} records with {bystanders} bystanders",
            live_visits()
        );
        let mut chunks = 1;
        while let Some(key) = engine.pending_fanout_keys().first().copied() {
            reset_live_visits();
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap();
            assert!(
                live_visits() <= per_command,
                "chunk {chunks} visited {} records with {bystanders} bystanders: \
                 the traversal re-walks cancelled or foreign records",
                live_visits()
            );
            chunks += 1;
        }
        assert!(chunks >= n / CAP, "the cancel ran chunked");
        assert_eq!(
            engine.state().instances[&inst].state,
            ProcessInstanceState::Terminated
        );
        assert_eq!(engine.state().live_jobs_of(inst).count(), 0);
        // The bystanders keep their live records, untouched.
        let live_timers = engine.state().element_resources.live.timers.len();
        assert_eq!(live_timers, bystanders);
    }
    // #3583: a large `canceling` listener backlog (chains still to start,
    // then retained with their listener jobs running) must not be re-walked
    // by every chunk: the per-chunk bound is independent of the backlog.
    for backlog in [8, 80] {
        canceling_backlog_traversal_is_bounded(backlog, per_command);
    }
}

fn canceling_backlog_traversal_is_bounded(n: i64, per_command: usize) {
    use crate::state::element_index::{live_visits, reset_live_visits};
    let def = ProcessBuilder::new("approvals")
        .start_event("start")
        .user_task("review")
        .with_multi_instance(
            "review",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .with_task_listeners(
            "review",
            vec![TaskListener {
                event_type: TaskListenerEventType::Canceling,
                job_type: "onCancel".to_string(),
                retries: None,
            }],
        )
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let items = Value::List((0..n).map(Value::Int).collect());
    let inst = engine
        .apply_command(Command::create_instance_with(
            "approvals",
            vars(&[("items", items)]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    reset_live_visits();
    engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert!(
        live_visits() <= per_command,
        "the initial cancel visited {} live records for a canceling backlog of {n}: \
         its sizing pass walks the listening tasks it does not cancel",
        live_visits()
    );
    let mut chunks = 1;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        reset_live_visits();
        engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        assert!(
            live_visits() <= per_command,
            "chunk {chunks} visited {} live records for a canceling backlog of {n}: \
             the walk re-visits retained or still-to-start chains",
            live_visits()
        );
        chunks += 1;
    }
    let backlog = usize::try_from(n).unwrap();
    assert!(chunks >= backlog / CAP, "the cancel ran chunked");
    // Every chain started and is retained, its listener job still running.
    assert_eq!(
        engine.state().live_jobs_of(inst).count(),
        backlog,
        "one running listener job per chain"
    );
    assert_eq!(
        engine.state().live_user_tasks_of(inst).count(),
        backlog,
        "every task is retained by its chain"
    );
    assert_eq!(
        engine.state().instances[&inst].state,
        ProcessInstanceState::Terminating
    );
}

/// #3583 review: a chunked cancel's schedule is replicated-command output,
/// so the bounded walks must not change it. Pins the pre-#3583 order:
/// phase 5 cancels the listener-free tasks BEFORE phase 6 resolves the
/// incidents, and the `canceling` chains start last. With cap `C`, a failed
/// job (phase 0) and `C + 1` listener-free tasks, the first chunk is the job
/// and `C - 1` tasks, never the incident.
#[test]
fn chunked_cancel_keeps_phase_order_tasks_incidents_then_chains() {
    let mi = |items: &str| crate::model::MultiInstance {
        input_collection: format!("={items}"),
        input_element: Some("item".to_string()),
        output_collection: None,
        output_element: None,
        completion_condition: None,
        cancel_remaining_instances: true,
        sequential: false,
    };
    let def = ProcessBuilder::new("mixed")
        .start_event("start")
        .parallel_gateway("fork")
        .user_task("plain")
        .with_multi_instance("plain", mi("plain_items"))
        .user_task("gated")
        .with_multi_instance("gated", mi("gated_items"))
        .with_task_listeners(
            "gated",
            vec![TaskListener {
                event_type: TaskListenerEventType::Canceling,
                job_type: "onCancel".to_string(),
                retries: None,
            }],
        )
        .service_task("svc", "svc-job")
        .connect("start", "fork")
        .connect("fork", "plain")
        .connect("fork", "gated")
        .connect("fork", "svc")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_fanout_cap(CAP);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let list = |n: i64| Value::List((0..n).map(Value::Int).collect());
    let plain_n = CAP + 1;
    let inst = engine
        .apply_command(Command::create_instance_with(
            "mixed",
            vars(&[
                ("plain_items", list(i64::try_from(plain_n).unwrap())),
                ("gated_items", list(2)),
            ]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let job_key = engine.activate_jobs("svc-job", "w", 1, 60_000, 1_000)[0].key;
    engine
        .apply_command(Command::fail_job(job_key, 0, "boom"))
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1);
    let plain: BTreeSet<Key> = engine
        .state()
        .user_tasks
        .values()
        .filter(|t| t.element_id == "plain")
        .map(|t| t.key)
        .collect();
    assert_eq!(plain.len(), plain_n);

    let first = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert_eq!(recorded(&first), 1, "chunked");
    let plain_canceled = |events: &[Event]| {
        count(events, |e| {
            matches!(e, Event::UserTaskCanceled { user_task_key, .. }
                if plain.contains(user_task_key))
        })
    };
    assert_eq!(
        count(
            &first,
            |e| matches!(e, Event::JobCanceled { job_key: k, .. } if *k == job_key)
        ),
        1,
        "phase 0 first"
    );
    assert_eq!(plain_canceled(&first), CAP - 1, "phase 5 fills the chunk");
    assert_eq!(
        count(&first, |e| matches!(e, Event::IncidentResolved { .. })),
        0,
        "the incident waits for phase 5 to drain"
    );
    let mut all = first;
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        all.extend(
            engine
                .apply_command(Command::ContinueFanout { key })
                .unwrap(),
        );
    }
    let pos = |pred: &dyn Fn(&Event) -> bool| -> Vec<usize> {
        all.iter()
            .enumerate()
            .filter(|(_, e)| pred(e))
            .map(|(i, _)| i)
            .collect()
    };
    let tasks = pos(
        &|e| matches!(e, Event::UserTaskCanceled { user_task_key, .. } if plain.contains(user_task_key)),
    );
    let incidents = pos(&|e| matches!(e, Event::IncidentResolved { .. }));
    let chains = pos(&|e| matches!(e, Event::UserTaskTransitionDeferred { .. }));
    assert_eq!(tasks.len(), plain_n);
    assert_eq!(incidents.len(), 1);
    assert_eq!(chains.len(), 2, "both gated tasks start their chain");
    assert!(
        tasks.iter().all(|t| *t < incidents[0]),
        "listener-free tasks are cancelled before the incident: {all:?}"
    );
    assert!(
        chains.iter().all(|c| *c > incidents[0]),
        "chains start after the incident: {all:?}"
    );
}

/// #3583 review: a user task entering its `canceling` chain re-reads only
/// its LIVE listener jobs, never the element's completed job history.
#[test]
fn canceling_listener_job_lookup_skips_completed_history() {
    let def = ProcessBuilder::new("hist")
        .start_event("start")
        .user_task("review")
        .with_task_listeners(
            "review",
            vec![TaskListener {
                event_type: TaskListenerEventType::Canceling,
                job_type: "onCancel".to_string(),
                retries: None,
            }],
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance("hist"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    let task = engine
        .state()
        .user_tasks
        .values()
        .find(|t| t.instance_key == inst)
        .unwrap()
        .key;
    let ix = &engine.state().element_resources.live;
    assert_eq!(
        ix.canceling_listener_jobs
            .range((task, Key::MIN)..=(task, Key::MAX))
            .count(),
        1,
        "the running chain's live listener job is indexed by its task"
    );
    let job = engine.activate_jobs("onCancel", "w", 1, 60_000, 1_000)[0].key;
    engine.apply_command(Command::complete_job(job)).unwrap();
    let ix = &engine.state().element_resources.live;
    assert_eq!(
        ix.canceling_listener_jobs
            .range((task, Key::MIN)..=(task, Key::MAX))
            .count(),
        0,
        "a completed listener job leaves the lookup"
    );
    assert_eq!(
        engine.state().instances[&inst].state,
        ProcessInstanceState::Terminated
    );
}

/// #3583 review: a legacy unpinned instance resolves its definition through
/// the latest-by-id index, so redeploying the process with a model
/// `canceling` listener must re-read its tasks' cached cancel slots: the
/// cancel then runs the new listener (as an index rebuilt from a snapshot
/// would), never cancels the task outright from a stale slot.
/// #3583 review: installing a HISTORICAL version (older than the latest)
/// that an instance is pinned to, after the instance fell back to the
/// latest-by-id definition, re-reads its cancel slots: the restored version's
/// `canceling` listener must run, not the stale fallback `Plain` slot.
#[test]
fn historical_install_resyncs_cancel_slots_of_pinned_instances() {
    let build = |listening: bool| {
        let b = ProcessBuilder::new("hist")
            .start_event("start")
            .user_task("review");
        let b = if listening {
            b.with_task_listeners(
                "review",
                vec![crate::model::TaskListener {
                    event_type: crate::model::TaskListenerEventType::Canceling,
                    job_type: "on-cancel".to_string(),
                    retries: None,
                }],
            )
        } else {
            b
        };
        b.end_event("end")
            .connect("start", "review")
            .connect("review", "end")
            .build()
            .unwrap()
    };
    let mut engine = Engine::new();
    let v1 = engine
        .apply_command(Command::DeployProcess(build(true)))
        .unwrap();
    let (v1_event, v1_key) = v1
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some((e.clone(), *process_definition_key)),
            _ => None,
        })
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance("hist"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(build(false)))
        .unwrap();
    // The pinned version is missing (an out-of-order durable copy): the
    // instance resolves the listener-free latest.
    engine.state_mut().process_versions.remove(&v1_key);
    engine.state_mut().rebuild_element_resource_index();
    // The older version arrives after the newer one.
    crate::state::apply(engine.state_mut(), &v1_event);
    engine.state().assert_element_resource_index_consistent();
    let events = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::UserTaskCanceled { .. })),
        "the restored version's canceling listener runs first"
    );
    assert!(engine
        .state()
        .jobs
        .values()
        .any(|j| j.job_type == "on-cancel"));
}

#[test]
fn redeploy_resyncs_cancel_slots_of_legacy_unpinned_instances() {
    let build = |listening: bool| {
        let b = ProcessBuilder::new("legacy")
            .start_event("start")
            .user_task("review");
        let b = if listening {
            b.with_task_listeners(
                "review",
                vec![crate::model::TaskListener {
                    event_type: crate::model::TaskListenerEventType::Canceling,
                    job_type: "on-cancel".to_string(),
                    retries: None,
                }],
            )
        } else {
            b
        };
        b.end_event("end")
            .connect("start", "review")
            .connect("review", "end")
            .build()
            .unwrap()
    };
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(build(false)))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("legacy"))
        .unwrap();
    let inst = created.iter().find_map(|e| e.instance_key()).unwrap();
    // The pre-pinning snapshot shape, restored with a rebuilt index.
    engine
        .state_mut()
        .instances
        .get_mut(&inst)
        .unwrap()
        .process_definition_key = 0;
    engine.state_mut().rebuild_element_resource_index();
    engine
        .apply_command(Command::DeployProcess(build(true)))
        .unwrap();
    engine.state().assert_element_resource_index_consistent();
    let events = engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::UserTaskCanceled { .. })),
        "the task runs its canceling listener first"
    );
    assert!(engine
        .state()
        .jobs
        .values()
        .any(|j| j.job_type == "on-cancel"));
}

/// #3583 review r4981461122: an at-once cancel's capped phase-5 read streams
/// the running `canceling` chains lazily in key order, so sizing a chunk
/// over a backlog of incident-backed chains visits a bounded prefix, never
/// collects and sorts the whole backlog.
#[test]
fn at_once_cancel_tasks_stream_running_chains_lazily() {
    use crate::state::element_index::{live_visits, reset_live_visits};
    let n = 40;
    let def = ProcessBuilder::new("approvals")
        .start_event("start")
        .user_task("review")
        .with_multi_instance(
            "review",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .with_task_listeners(
            "review",
            vec![TaskListener {
                event_type: TaskListenerEventType::Canceling,
                job_type: "onCancel".to_string(),
                retries: Some("=count(missing)".to_string()),
            }],
        )
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let items = Value::List((0..n).map(Value::Int).collect());
    let inst = engine
        .apply_command(Command::create_instance_with(
            "approvals",
            vars(&[("items", items)]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    engine
        .apply_command(Command::cancel_instance(inst))
        .unwrap();
    let st = engine.state();
    let mut running: Vec<Key> = st
        .user_tasks
        .values()
        .filter(|t| t.instance_key == inst && state::element_index::defers_canceling(t))
        .map(|t| t.key)
        .collect();
    running.sort_unstable();
    assert!(running.len() > 2, "chains must be running: {running:?}");
    let all: Vec<Key> = st
        .at_once_cancel_tasks_of(inst, true)
        .map(|t| t.key)
        .collect();
    assert!(all.windows(2).all(|w| w[0] < w[1]), "key order: {all:?}");
    assert!(running.iter().all(|k| all.contains(k)));
    reset_live_visits();
    assert_eq!(st.at_once_cancel_tasks_of(inst, true).take(1).count(), 1);
    let visits = live_visits();
    assert!(
        (1..=3).contains(&visits),
        "a capped read visited {visits} records for {} running chains",
        running.len()
    );
}

/// r4988784874: a pending [`crate::state::FanoutContinuation::DeferredStartDrain`]
/// also depends on `fanout-teardown-continuations-v1`, so recording it latches
/// the same one-way fence; after the drain clears, a compact/restart (snapshot
/// round trip) still reports the requirement and the current format.
#[test]
fn deferred_start_drain_latches_the_teardown_fence() {
    use crate::state::{apply, FanoutContinuation, State};
    let mut state = State::default();
    apply(
        &mut state,
        &Event::FanoutContinuationRecorded {
            partition: 0,
            key: 78,
            continuation: FanoutContinuation::DeferredStartDrain {
                process_id: "p".into(),
                correlation_key: "k".into(),
                operation_reference: None,
            },
        },
    );
    assert!(state.fanout_teardown_latched);
    assert_eq!(
        state.snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
    );
    apply(
        &mut state,
        &Event::FanoutContinuationCleared {
            partition: 0,
            key: 78,
        },
    );
    assert!(state.fanout_teardown_latched, "the fence is one-way");
    assert_eq!(
        state.snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
    );
}

/// r4989037312: a v10 snapshot can carry a pending teardown-capable
/// continuation (forced `CancelInstance` or `DeferredStartDrain`) without the
/// `fanout_teardown_latched` field (#3558). Restore must backfill the latch
/// from the pending continuations, before any clear erases the evidence, so
/// the restored state still writes the teardown format.
#[cfg(feature = "serde")]
#[test]
fn restore_backfills_teardown_latch_from_pending_continuations() {
    use crate::state::{apply, FanoutContinuation};
    let mut engine = Engine::new();
    apply(
        &mut engine.state,
        &Event::FanoutContinuationRecorded {
            partition: 0,
            key: 79,
            continuation: FanoutContinuation::DeferredStartDrain {
                process_id: "p".into(),
                correlation_key: "k".into(),
                operation_reference: None,
            },
        },
    );
    let mut value = serde_json::to_value(engine.snapshot()).unwrap();
    let removed = value["state"]
        .as_object_mut()
        .unwrap()
        .remove("fanout_teardown_latched");
    assert!(removed.is_some(), "field present before stripping");
    let restored = Engine::from_snapshot(serde_json::from_value(value).unwrap());
    assert!(restored.state().fanout_teardown_latched);
    assert_eq!(
        restored.state().snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
    );
}

/// #3612 review (PRRT_kwDOS5PLLs7GnDEX): a pending
/// [`crate::state::FanoutContinuation::ScopeTeardown`] is a variant an older
/// reader cannot decode, so recording it latches the one-way teardown fence,
/// clearing it keeps the latch, and a restore without the field backfills it.
#[test]
fn scope_teardown_latches_the_teardown_fence() {
    use crate::state::{apply, FanoutContinuation, State};
    let scope_teardown = || FanoutContinuation::ScopeTeardown {
        instance_key: 1,
        scope_element_instance_key: 0,
        subscription_key: 80,
        signal_key: 0,
        operation_reference: None,
        announced: Vec::new(),
    };
    assert!(scope_teardown().requires_teardown_capability());
    let mut state = State::default();
    apply(
        &mut state,
        &Event::FanoutContinuationRecorded {
            partition: 0,
            key: 80,
            continuation: scope_teardown(),
        },
    );
    assert!(state.fanout_teardown_latched);
    apply(
        &mut state,
        &Event::FanoutContinuationCleared {
            partition: 0,
            key: 80,
        },
    );
    assert!(state.fanout_teardown_latched, "the fence is one-way");
    assert_eq!(
        state.snapshot_format_version(),
        crate::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
    );
}

/// As [`scope_teardown_latches_the_teardown_fence`], across a snapshot
/// restore that lacks the `fanout_teardown_latched` field.
#[cfg(feature = "serde")]
#[test]
fn restore_backfills_teardown_latch_from_pending_scope_teardown() {
    use crate::state::{apply, FanoutContinuation};
    let mut engine = Engine::new();
    apply(
        &mut engine.state,
        &Event::FanoutContinuationRecorded {
            partition: 0,
            key: 81,
            continuation: FanoutContinuation::ScopeTeardown {
                instance_key: 1,
                scope_element_instance_key: 0,
                subscription_key: 81,
                signal_key: 0,
                operation_reference: None,
                announced: Vec::new(),
            },
        },
    );
    let mut value = serde_json::to_value(engine.snapshot()).unwrap();
    value["state"]
        .as_object_mut()
        .unwrap()
        .remove("fanout_teardown_latched");
    let restored = Engine::from_snapshot(serde_json::from_value(value).unwrap());
    assert!(restored.state().fanout_teardown_latched);
}

/// #3699: the keyed announcement index follows the pending scope teardowns
/// through record, re-record (overwrite) and clear, including two pending
/// teardowns of one instance announcing the same container.
#[test]
fn scope_teardown_announcement_index_tracks_pending_continuations() {
    use crate::state::{apply, FanoutContinuation, State};
    let teardown = |sub: Key, announced: Vec<Key>| FanoutContinuation::ScopeTeardown {
        instance_key: 1,
        scope_element_instance_key: 0,
        subscription_key: sub,
        signal_key: 0,
        operation_reference: None,
        announced,
    };
    let record = |state: &mut State, key: Key, c: FanoutContinuation| {
        apply(
            state,
            &Event::FanoutContinuationRecorded {
                partition: 0,
                key,
                continuation: c,
            },
        );
        assert_eq!(
            state.scope_teardown_announced,
            state.derive_scope_teardown_indexes().0
        );
    };
    let mut state = State::default();
    record(&mut state, 80, teardown(80, vec![10, 11]));
    record(&mut state, 81, teardown(81, vec![11, 12]));
    assert!(state.scope_teardown_has_announced(1, 11));
    assert!(!state.scope_teardown_has_announced(2, 11));
    // A re-record replaces the old vector's members.
    record(&mut state, 80, teardown(80, vec![10, 13]));
    assert!(state.scope_teardown_has_announced(1, 13));
    assert!(state.scope_teardown_has_announced(1, 11));
    apply(
        &mut state,
        &Event::FanoutContinuationCleared {
            partition: 0,
            key: 81,
        },
    );
    assert_eq!(
        state.scope_teardown_announced,
        state.derive_scope_teardown_indexes().0
    );
    assert!(!state.scope_teardown_has_announced(1, 11));
    assert!(!state.scope_teardown_has_announced(1, 12));
    assert!(state.scope_teardown_has_announced(1, 10));
}

/// The teardown capability accessors report the current setting and the
/// recorded latch: the server decides from them whether a peer may join and
/// what the envelope of the next command carries (#5296).
#[test]
fn teardown_capability_accessors_report_the_setting_and_the_latch() {
    let mut engine = Engine::new();
    for on in [true, false] {
        engine.set_scope_teardown_stages(on);
        assert_eq!(engine.scope_teardown_stages(), on);
        engine.set_fanout_teardown_continuations(on);
        assert_eq!(engine.fanout_teardown_continuations(), on);
    }

    assert!(!engine.fanout_teardown_continuations_required());
    crate::state::apply(
        &mut engine.state,
        &Event::FanoutContinuationRecorded {
            partition: 0,
            key: 77,
            continuation: crate::state::FanoutContinuation::CancelInstance {
                instance_key: 5,
                operation_reference: None,
                forced: true,
            },
        },
    );
    assert!(engine.fanout_teardown_continuations_required());
}
