//! One active instance per message-start correlation key (#2137, Zeebe
//! `MessageCorrelationKeyCheck`): a message published while an instance a
//! message start on the same key created is still active starts no second
//! instance; with a time-to-live it waits and starts the next instance once
//! the active one ends (in publish order, unless expired). An empty
//! correlation key is exempt.
use super::*;

fn deployed() -> Engine {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("p")
        .message_start_event("ms", "go")
        .service_task("work", "w")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
}

fn publish(key: &str, n: i64, ttl: u64) -> Command {
    Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "go".into(),
        correlation_key: key.into(),
        variables: vars(&[("n", Value::Int(n))]),
        business_id: None,
        message_key: None,
        time_to_live: Some(ttl),
        message_id: None,
        deadline: None,
    }
}

fn started(events: &[Event]) -> Vec<Key> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::MessageStartEventCorrelated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .collect()
}

fn complete_one(engine: &mut Engine, now: u64) -> Vec<Event> {
    let jobs = engine.activate_jobs("w", "worker", 1, 60_000, now);
    assert_eq!(jobs.len(), 1, "exactly one job activatable");
    engine
        .apply_command_at(
            Command::complete_job_with(jobs[0].key, BTreeMap::new()),
            now,
        )
        .unwrap()
}

fn n_of(engine: &Engine, inst: Key) -> Option<Value> {
    engine
        .instance(inst)
        .and_then(|i| i.variables.get("n").cloned())
}

#[test]
fn second_publish_waits_for_the_active_instance_then_starts() {
    let mut engine = deployed();
    let first = started(
        &engine
            .apply_command_at(publish("k", 1, 600_000), 1_000)
            .unwrap(),
    );
    assert_eq!(first.len(), 1);
    let second = engine
        .apply_command_at(publish("k", 2, 600_000), 2_000)
        .unwrap();
    assert!(started(&second).is_empty(), "the lock is held: {second:?}");
    assert!(second
        .iter()
        .any(|e| matches!(e, Event::MessageStartDeferred { .. })));

    let completed = complete_one(&mut engine, 3_000);
    let next = started(&completed);
    assert_eq!(
        next.len(),
        1,
        "the deferred message starts the next instance"
    );
    assert_eq!(n_of(&engine, next[0]), Some(Value::Int(2)));
    complete_one(&mut engine, 4_000);
    assert!(engine.state().message_start_locks.is_empty());
    assert!(engine.state().message_start_deferred.is_empty());
    assert!(engine.state().message_start_lock_holders.is_empty());
}

#[test]
fn ttl_zero_publish_while_locked_is_dropped() {
    let mut engine = deployed();
    engine.apply_command_at(publish("k", 1, 0), 1_000).unwrap();
    let second = engine.apply_command_at(publish("k", 2, 0), 2_000).unwrap();
    assert!(started(&second).is_empty());
    let completed = complete_one(&mut engine, 3_000);
    assert!(started(&completed).is_empty());
    assert!(engine.state().message_start_locks.is_empty());
}

#[test]
fn expired_deferred_start_is_dropped_on_release() {
    let mut engine = deployed();
    engine.apply_command_at(publish("k", 1, 0), 1_000).unwrap();
    engine
        .apply_command_at(publish("k", 2, 1_000), 2_000)
        .unwrap();
    engine
        .apply_command_at(publish("k", 3, 600_000), 2_500)
        .unwrap();
    let completed = complete_one(&mut engine, 10_000);
    let next = started(&completed);
    assert_eq!(next.len(), 1);
    assert_eq!(n_of(&engine, next[0]), Some(Value::Int(3)), "n=2 expired");
    assert!(engine.state().message_start_deferred.is_empty());
}

#[test]
fn other_keys_and_empty_key_are_not_locked() {
    let mut engine = deployed();
    assert_eq!(
        started(&engine.apply_command_at(publish("a", 1, 0), 1).unwrap()).len(),
        1
    );
    assert_eq!(
        started(&engine.apply_command_at(publish("b", 1, 0), 2).unwrap()).len(),
        1
    );
    assert_eq!(
        started(&engine.apply_command_at(publish("", 1, 0), 3).unwrap()).len(),
        1
    );
    assert_eq!(
        started(&engine.apply_command_at(publish("", 2, 0), 4).unwrap()).len(),
        1
    );
}

#[test]
fn cancelled_holder_releases_the_lock() {
    let mut engine = deployed();
    let first = started(&engine.apply_command_at(publish("k", 1, 0), 1_000).unwrap());
    engine
        .apply_command_at(publish("k", 2, 600_000), 2_000)
        .unwrap();
    let cancelled = engine
        .apply_command_at(
            Command::CancelInstance {
                instance_key: first[0],
                terminate_suspended: false,
            },
            3_000,
        )
        .unwrap();
    let next = started(&cancelled);
    assert_eq!(next.len(), 1, "{cancelled:?}");
    assert_eq!(n_of(&engine, next[0]), Some(Value::Int(2)));
}

/// The lock survives a replay of the journal (state is event-derived).
#[test]
fn lock_state_replays() {
    let mut engine = Engine::new();
    let mut log = Vec::new();
    let def = ProcessBuilder::new("p")
        .message_start_event("ms", "go")
        .service_task("work", "w")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    log.extend(engine.apply_command_at(publish("k", 1, 0), 1_000).unwrap());
    log.extend(
        engine
            .apply_command_at(publish("k", 2, 600_000), 2_000)
            .unwrap(),
    );
    let replayed = Engine::replay(log.clone());
    assert_eq!(
        replayed.state().message_start_locks,
        engine.state().message_start_locks
    );
    assert_eq!(
        replayed.state().message_start_deferred,
        engine.state().message_start_deferred
    );
    assert_eq!(
        replayed.state().message_start_lock_holders,
        engine.state().message_start_lock_holders
    );
}

/// Multi-partition: the lock lives on the publishing partition while the
/// instance is dispatched elsewhere; the instance partition routes the
/// release back, which starts the deferred message.
#[test]
fn remote_instance_routes_the_release_to_the_lock_partition() {
    let def = || {
        ProcessBuilder::new("p")
            .message_start_event("ms", "go")
            .service_task("work", "w")
            .end_event("end")
            .connect("ms", "work")
            .connect("work", "end")
            .build()
            .unwrap()
    };
    let mut lock_p = Engine::with_partition(0);
    lock_p.set_num_partitions(2);
    let deployed = lock_p.apply_command(Command::DeployProcess(def())).unwrap();
    let mut inst_p = Engine::with_partition(1);
    inst_p.set_num_partitions(2);
    // Replicate the deployment as production does (same definition key), so
    // the pinned message start resolves on the instance partition.
    inst_p
        .apply_command(Command::InstallDeployment {
            events: deployed,
            stage: Default::default(),
            fragment: None,
        })
        .unwrap();

    // Round-robin: find a publish that dispatches to partition 1.
    let mut dispatched = None;
    for i in 0..2 {
        let events = lock_p
            .apply_command_at(publish(&format!("k{i}"), 1, 0), 1_000)
            .unwrap();
        if let Some(e) = events
            .iter()
            .find(|e| matches!(e, Event::StartInstanceDispatched { .. }))
        {
            dispatched = Some((format!("k{i}"), e.clone()));
            break;
        }
    }
    let (
        key,
        Event::StartInstanceDispatched {
            process_id,
            start_element_id,
            variables,
            message_start,
            delivery_key,
            ..
        },
    ) = dispatched.unwrap()
    else {
        unreachable!()
    };
    assert_eq!(message_start.as_ref().unwrap().lock_partition, Some(0));
    let deferred = lock_p
        .apply_command_at(publish(&key, 2, 600_000), 2_000)
        .unwrap();
    assert!(deferred
        .iter()
        .any(|e| matches!(e, Event::MessageStartDeferred { .. })));
    inst_p
        .apply_command(Command::DispatchStartInstance {
            process_id,
            start_element_id,
            variables,
            tags: Vec::new(),
            business_id: None,
            message_start,
            delivery_key,
            source_definition_key: 0,
            ack_protocol: false,
        })
        .unwrap();
    let completed = complete_one(&mut inst_p, 3_000);
    let release = completed
        .iter()
        .find_map(|e| match e {
            Event::MessageStartLockReleaseDispatched {
                lock_partition,
                process_id,
                correlation_key,
                message_key,
                instance_key,
                ..
            } => {
                assert_eq!(*lock_partition, 0);
                Some(Command::ReleaseMessageStartLock {
                    process_id: process_id.clone(),
                    correlation_key: correlation_key.clone(),
                    message_key: *message_key,
                    instance_key: *instance_key,
                })
            }
            _ => None,
        })
        .expect("the instance partition routes the release");
    assert!(completed
        .iter()
        .any(|e| e.is_routable() && matches!(e, Event::MessageStartLockReleaseDispatched { .. })));
    let released = lock_p.apply_command_at(release.clone(), 4_000).unwrap();
    assert!(released
        .iter()
        .any(|e| matches!(e, Event::MessageStartLockReleased { .. })));
    assert!(
        released.iter().any(|e| matches!(
            e,
            Event::StartInstanceDispatched { .. } | Event::MessageStartEventCorrelated { .. }
        )),
        "the deferred message starts the next instance: {released:?}"
    );
    // A re-delivered release is a no-op.
    let again = lock_p.apply_command_at(release, 5_000).unwrap();
    assert!(again.is_empty(), "{again:?}");
}

/// r4748945067: an instance a DEFERRED message start created has consumed
/// its starting (still buffered) message — its own catch on the same name and
/// key must wait for another message, as for an inline start.
#[test]
fn deferred_start_instance_does_not_reconsume_its_starting_message() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("p")
        .message_start_event("ms", "go")
        .service_task("work", "w")
        .message_intermediate_catch_event("await", "go", "key")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "await")
        .connect("await", "end")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let keyed = |n: i64, ttl: u64| Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "go".into(),
        correlation_key: "k".into(),
        variables: vars(&[("n", Value::Int(n)), ("key", Value::Str("k".into()))]),
        business_id: None,
        message_key: None,
        time_to_live: Some(ttl),
        message_id: None,
        deadline: None,
    };
    // TTL 0: the first message is not buffered, so only the deferred one is.
    let first = started(&engine.apply_command_at(keyed(1, 0), 1_000).unwrap());
    engine.apply_command_at(keyed(2, 600_000), 2_000).unwrap();
    let cancelled = engine
        .apply_command_at(
            Command::CancelInstance {
                instance_key: first[0],
                terminate_suspended: false,
            },
            3_000,
        )
        .unwrap();
    let next = started(&cancelled);
    assert_eq!(next.len(), 1, "{cancelled:?}");
    let buffered = engine.state().buffered_messages.values().next().unwrap();
    assert!(buffered.correlated_instances.contains(&next[0]));
    // The deferred instance reaches its catch: it must not take message 2.
    let advanced = complete_one(&mut engine, 4_000);
    assert!(
        !advanced
            .iter()
            .any(|e| matches!(e, Event::BufferedMessageCorrelated { .. })),
        "the starting message must not also resume the catch: {advanced:?}"
    );
    assert_eq!(
        engine.instance(next[0]).unwrap().state,
        ProcessInstanceState::Active
    );
}

/// r4748945110: the TTL checker expires a deferred start while the lock's
/// holder is still running, so repeated TTL publishes cannot accumulate.
#[test]
fn ttl_maintenance_expires_deferred_starts_while_the_holder_runs() {
    let mut engine = deployed();
    engine.apply_command_at(publish("k", 1, 0), 1_000).unwrap();
    engine
        .apply_command_at(publish("k", 2, 1_000), 2_000)
        .unwrap();
    engine
        .apply_command_at(publish("k", 3, 600_000), 2_500)
        .unwrap();
    let swept = engine
        .apply_command_at(Command::TriggerTimers { now: 3_000 }, 3_000)
        .unwrap();
    assert_eq!(
        swept
            .iter()
            .filter(|e| matches!(e, Event::MessageStartDeferredRemoved { .. }))
            .count(),
        1,
        "{swept:?}"
    );
    let queue = &engine.state().message_start_deferred["p"]["k"];
    assert_eq!(queue.len(), 1, "only the live n=3 start remains");
    assert!(
        !engine.state().message_start_locks.is_empty(),
        "holder runs"
    );
}

/// Raft tick pre-check (#2137): hosts gate `TriggerTimers` on
/// due work, so expired deferred starts must count as due work even with no
/// BPMN timer armed — same `deadline <= now` boundary as the sweep.
#[test]
fn expired_deferred_start_counts_as_due_work_for_tick_gating() {
    let mut engine = deployed();
    engine.apply_command_at(publish("k", 1, 0), 1_000).unwrap();
    engine
        .apply_command_at(publish("k", 2, 1_000), 2_000)
        .unwrap();
    assert!(engine.state().timers.is_empty(), "no BPMN timers armed");
    assert!(!engine.state().has_expired_deferred_start(2_999));
    assert!(engine.state().has_expired_deferred_start(3_000));
}

fn def_key(engine: &Engine) -> Key {
    engine.state().processes.get("p").unwrap().key
}

fn suspend(engine: &mut Engine, suspended: bool, now: u64) {
    let key = def_key(engine);
    engine
        .apply_command_at(
            Command::SetProcessDefinitionSuspension {
                process_definition_key: key,
                suspended,
            },
            now,
        )
        .unwrap();
}

/// r4749974818: a start deferred before its definition was suspended must
/// not start an instance of the suspended definition on release; it is
/// dropped (as a publish to a suspended definition starts none) and the lock
/// stays free for later publishes once the definition is resumed.
#[test]
fn deferred_start_of_a_suspended_definition_does_not_start_on_release() {
    let mut engine = deployed();
    engine
        .apply_command_at(publish("k", 1, 600_000), 1_000)
        .unwrap();
    engine
        .apply_command_at(publish("k", 2, 600_000), 2_000)
        .unwrap();
    suspend(&mut engine, true, 2_500);
    let completed = complete_one(&mut engine, 3_000);
    assert!(started(&completed).is_empty(), "{completed:?}");
    assert!(engine.state().message_start_deferred.is_empty());
    assert!(engine.state().message_start_locks.is_empty());
    suspend(&mut engine, false, 3_500);
    let later = engine
        .apply_command_at(publish("k", 3, 600_000), 4_000)
        .unwrap();
    assert_eq!(started(&later).len(), 1, "the lock is free: {later:?}");
}

/// r4749974872: a lock-bearing dispatch suppressed because the destination
/// suspended the definition must release the lock (inline when the lock is
/// local, routed otherwise), so later same-key publishes are not stuck.
#[test]
fn suppressed_dispatch_releases_its_message_start_lock() {
    let def = || {
        ProcessBuilder::new("p")
            .message_start_event("ms", "go")
            .service_task("work", "w")
            .end_event("end")
            .connect("ms", "work")
            .connect("work", "end")
            .build()
            .unwrap()
    };
    let mut lock_p = Engine::with_partition(0);
    lock_p.set_num_partitions(2);
    let deployed = lock_p.apply_command(Command::DeployProcess(def())).unwrap();
    let mut inst_p = Engine::with_partition(1);
    inst_p.set_num_partitions(2);
    // Replicate the deployment as production does (same definition key), so
    // the pinned message start resolves on the instance partition.
    inst_p
        .apply_command(Command::InstallDeployment {
            events: deployed,
            stage: Default::default(),
            fragment: None,
        })
        .unwrap();

    let mut dispatched = None;
    for i in 0..2 {
        let events = lock_p
            .apply_command_at(publish(&format!("k{i}"), 1, 0), 1_000)
            .unwrap();
        if let Some(e) = events
            .iter()
            .find(|e| matches!(e, Event::StartInstanceDispatched { .. }))
        {
            dispatched = Some((format!("k{i}"), e.clone()));
            break;
        }
    }
    let (
        key,
        Event::StartInstanceDispatched {
            process_id,
            start_element_id,
            variables,
            message_start,
            delivery_key,
            ..
        },
    ) = dispatched.unwrap()
    else {
        unreachable!()
    };
    suspend(&mut inst_p, true, 1_500);
    let delivered = inst_p
        .apply_command_at(
            Command::DispatchStartInstance {
                process_id,
                start_element_id,
                variables,
                tags: Vec::new(),
                business_id: None,
                message_start,
                delivery_key,
                source_definition_key: 0,
                ack_protocol: false,
            },
            2_000,
        )
        .unwrap();
    assert!(started(&delivered).is_empty());
    let release = delivered
        .iter()
        .find_map(|e| match e {
            Event::MessageStartLockReleaseDispatched {
                lock_partition,
                process_id,
                correlation_key,
                message_key,
                instance_key,
                ..
            } => {
                assert_eq!(*lock_partition, 0);
                Some(Command::ReleaseMessageStartLock {
                    process_id: process_id.clone(),
                    correlation_key: correlation_key.clone(),
                    message_key: *message_key,
                    instance_key: *instance_key,
                })
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("the suppressed start routes the lock release: {delivered:?}"));
    let released = lock_p.apply_command_at(release, 3_000).unwrap();
    assert!(released
        .iter()
        .any(|e| matches!(e, Event::MessageStartLockReleased { .. })));
    assert!(!lock_p
        .state()
        .message_start_locks
        .get("p")
        .is_some_and(|m| m.contains_key(&key)));
    suspend(&mut inst_p, false, 3_500);
    // A later same-key publish takes the free lock rather than deferring.
    let later = lock_p
        .apply_command_at(publish(&key, 2, 600_000), 4_000)
        .unwrap();
    assert!(!later
        .iter()
        .any(|e| matches!(e, Event::MessageStartDeferred { .. })));
    assert!(later
        .iter()
        .any(|e| matches!(e, Event::MessageStartLockAcquired { .. })));
}

/// A release dispatched for a suppressed start (no instance minted, so
/// `instance_key == 0`) must still belong to the emitting partition: its
/// source-minted `delivery_key` carries that ownership, so a shared-journal
/// split keeps it with its source and restores its key watermark (#2137).
#[test]
fn suppressed_dispatch_release_is_owned_by_its_delivery_key_partition() {
    let source_partition = 3u64;
    let delivery_key = (source_partition << crate::state::LOCAL_BITS) | 42;
    let event = Event::MessageStartLockReleaseDispatched {
        lock_partition: 0,
        process_id: "p".into(),
        correlation_key: "c".into(),
        message_key: 7,
        instance_key: 0,
        delivery_key,
    };
    assert_eq!(event.owning_partition(), source_partition);
    let mut next_local = 0;
    event.advance_allocator(source_partition, &mut next_local);
    assert_eq!(next_local, 42);
}
