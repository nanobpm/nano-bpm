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

/// #3645: the byte budget each releasing command runs under in the
/// deferred-drain regressions below.
#[cfg(feature = "serde")]
const DRAIN_BUDGET: u64 = 8 * 1024;
/// Expired deferred starts queued behind the holder: far more than one
/// command's byte budget can carry as `MessageStartDeferredRemoved`.
#[cfg(feature = "serde")]
const DRAIN_BACKLOG: i64 = 400;

/// A holder on `k`, then a large backlog of deferred starts that expire at
/// 5_000, then one live deferred start (`n = -1`).
#[cfg(feature = "serde")]
fn expired_backlog(cap: usize) -> (Engine, Key) {
    let mut engine = deployed();
    engine.set_fanout_cap(cap);
    engine.set_fanout_byte_budget(DRAIN_BUDGET);
    engine.set_fanout_teardown_continuations(true);
    let holder = started(
        &engine
            .apply_command_at(publish("k", 0, 600_000), 1_000)
            .unwrap(),
    );
    assert_eq!(holder.len(), 1);
    for n in 1..=DRAIN_BACKLOG {
        engine
            .apply_command_at(publish("k", n, 3_000), 2_000)
            .unwrap();
    }
    engine
        .apply_command_at(publish("k", -1, 600_000), 2_000)
        .unwrap();
    (engine, holder[0])
}

/// Drives every pending continuation at `now`, asserting each command stays
/// within the byte budget; returns every command's output.
#[cfg(feature = "serde")]
fn drive_continuations(engine: &mut Engine, now: u64) -> Vec<Vec<Event>> {
    let mut outs = Vec::new();
    for _ in 0..10_000 {
        let keys = engine.pending_fanout_keys();
        let Some(key) = keys.first() else {
            return outs;
        };
        outs.push(
            engine
                .apply_command_at(Command::ContinueFanout { key: *key }, now)
                .unwrap(),
        );
    }
    panic!("continuations never drained");
}

#[cfg(feature = "serde")]
fn removed_count(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::MessageStartDeferredRemoved { .. }))
        .count()
}

#[cfg(feature = "serde")]
fn assert_drain_bounded_then_starts_live(engine: &mut Engine, release: Vec<Event>, now: u64) {
    use crate::engine::fanout::journal_bytes;
    let drained_in_release = removed_count(&release);
    assert!(
        (drained_in_release as i64) < DRAIN_BACKLOG,
        "the releasing command must not drain the whole backlog ({drained_in_release})"
    );
    let outs = drive_continuations(engine, now);
    assert!(outs.len() > 1, "the drain spans commands");
    for out in &outs {
        let bytes = journal_bytes(out);
        // Every chunk fits the budget, the one starting the live successor
        // too (r4979434019): that start runs in a chunk that dropped nothing.
        assert!(bytes <= DRAIN_BUDGET, "a drain chunk emitted {bytes} bytes");
        if !started(out).is_empty() {
            assert_eq!(removed_count(out), 1, "the start chunk drops nothing else");
        }
    }
    let total: usize = drained_in_release + outs.iter().map(|o| removed_count(o)).sum::<usize>();
    // Every expired entry plus the started live one is removed exactly once.
    assert_eq!(total as i64, DRAIN_BACKLOG + 1);
    let next: Vec<Key> = outs.iter().flat_map(|o| started(o)).collect();
    assert_eq!(next.len(), 1, "exactly the live deferred start runs");
    assert_eq!(n_of(engine, next[0]), Some(Value::Int(-1)));
    assert!(engine.state().pending_fanouts.is_empty());
    assert!(engine.state().message_start_deferred.is_empty());
}

/// Red/green for #3645: a holder completing normally releases its lock in a
/// command whose output stays bounded, however large the expired deferred
/// backlog; the drain resumes through durable continuations.
#[cfg(feature = "serde")]
#[test]
fn deferred_drain_on_completion_is_bounded_per_command() {
    use crate::engine::fanout::journal_bytes;
    let (mut engine, _) = expired_backlog(10_000);
    let release = complete_one(&mut engine, 6_000);
    assert!(
        journal_bytes(&release) <= 2 * DRAIN_BUDGET,
        "releasing command emitted {} bytes",
        journal_bytes(&release)
    );
    assert_drain_bounded_then_starts_live(&mut engine, release, 6_000);
}

/// Red/green for #3645: the final chunk of a chunked cancellation releases
/// the lock without draining the backlog inside the chunk.
#[cfg(feature = "serde")]
#[test]
fn deferred_drain_on_final_cancel_chunk_is_bounded_per_command() {
    let (mut engine, holder) = expired_backlog(10_000);
    // A small record cap chunks the cancel itself.
    engine.set_fanout_cap(1);
    let mut release = engine
        .apply_command_at(
            Command::CancelInstance {
                instance_key: holder,
                terminate_suspended: true,
            },
            6_000,
        )
        .unwrap();
    // Drive the cancel chunks until the holder is terminated.
    for _ in 0..100 {
        if release
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceTerminated { .. }))
        {
            break;
        }
        let key = holder;
        assert!(engine.state().pending_fanouts.contains_key(&key));
        release = engine
            .apply_command_at(Command::ContinueFanout { key }, 6_000)
            .unwrap();
    }
    assert!(release
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceTerminated { .. })));
    assert!(removed_count(&release) <= 1, "{release:?}");
    // r4979434084: the releasing chunk never forces a drop past its budget.
    assert!(
        crate::engine::fanout::journal_bytes(&release) <= DRAIN_BUDGET,
        "final cancel chunk emitted {} bytes",
        crate::engine::fanout::journal_bytes(&release)
    );
    assert_drain_bounded_then_starts_live(&mut engine, release, 6_000);
}

/// #3645: the continuation is durable — replaying the journal mid-drain
/// rebuilds it, so a restart resumes the drain.
#[cfg(feature = "serde")]
#[test]
fn deferred_drain_continuation_survives_replay() {
    let mut engine = deployed();
    engine.set_fanout_cap(5);
    engine.set_fanout_teardown_continuations(true);
    let mut journal = Vec::new();
    journal.extend(
        engine
            .apply_command_at(publish("k", 0, 600_000), 1_000)
            .unwrap(),
    );
    for n in 1..=20 {
        journal.extend(
            engine
                .apply_command_at(publish("k", n, 3_000), 2_000)
                .unwrap(),
        );
    }
    journal.extend(complete_one(&mut engine, 6_000));
    assert_eq!(engine.pending_fanout_keys().len(), 1);
    let replayed = Engine::replay(journal.iter().cloned());
    assert_eq!(
        replayed.state().pending_fanouts,
        engine.state().pending_fanouts
    );
    // The derived drain index is rebuilt by replay and matches its source.
    assert_eq!(replayed.state().deferred_start_drains.len(), 1);
    assert_eq!(
        replayed.state().deferred_start_drains,
        replayed.state().derive_deferred_start_drains()
    );
    assert_eq!(
        engine.state().deferred_start_drains,
        engine.state().derive_deferred_start_drains()
    );
}

/// r4979433946: while a drain is pending the lock is free, but a publication
/// on the same key must not overtake the older live deferred start still
/// queued behind the dead prefix — it defers behind it.
#[cfg(feature = "serde")]
#[test]
fn publication_during_pending_drain_keeps_publish_order() {
    let (mut engine, _) = expired_backlog(10_000);
    let _ = complete_one(&mut engine, 6_000);
    assert_eq!(engine.state().deferred_start_drains.len(), 1);
    let interleaved = engine
        .apply_command_at(publish("k", -2, 600_000), 6_000)
        .unwrap();
    assert!(started(&interleaved).is_empty(), "{interleaved:?}");
    assert!(interleaved
        .iter()
        .any(|e| matches!(e, Event::MessageStartDeferred { .. })));
    let outs = drive_continuations(&mut engine, 6_000);
    let next: Vec<Key> = outs.iter().flat_map(|o| started(o)).collect();
    assert_eq!(next.len(), 1);
    assert_eq!(n_of(&engine, next[0]), Some(Value::Int(-1)));
}

/// r4979433881: a chunk scans only its admitted slice plus one lookahead,
/// never the whole dead prefix, and still drains it all across chunks.
#[cfg(feature = "serde")]
#[test]
fn deferred_drain_with_small_record_cap_drains_everything() {
    let (mut engine, _) = expired_backlog(3);
    engine.set_fanout_byte_budget(crate::engine::fanout::LEGACY_FANOUT_BYTE_BUDGET);
    let release = complete_one(&mut engine, 6_000);
    assert!(removed_count(&release) <= 3);
    let outs = drive_continuations(&mut engine, 6_000);
    assert!(outs.iter().all(|o| removed_count(o) <= 4));
    let next: Vec<Key> = outs.iter().flat_map(|o| started(o)).collect();
    assert_eq!(next.len(), 1);
    assert_eq!(n_of(&engine, next[0]), Some(Value::Int(-1)));
    assert!(engine.state().message_start_deferred.is_empty());
    assert!(engine.state().deferred_start_drains.is_empty());
}

#[test]
fn admit_deferred_drop_is_exhaustively_correct() {
    use crate::engine::message_start_lock::admit_deferred_drop;
    for records in [0usize, 1, 3] {
        for emitted in [0usize, 1, 2, 3] {
            for (spent, cost) in [(0u64, 5u64), (5, 5), (8, 5), (u64::MAX, 1)] {
                for bytes in [None, Some(10u64)] {
                    for fresh in [false, true] {
                        let expected = emitted < records
                            && bytes.is_none_or(|b| {
                                (fresh && emitted == 0) || spent.saturating_add(cost) <= b
                            });
                        assert_eq!(
                            admit_deferred_drop(records, emitted, spent, cost, bytes, fresh),
                            expected
                        );
                    }
                }
            }
        }
    }
}

/// r4980592719: when `TriggerTimers` expires every remaining deferred entry
/// between drain chunks, the stale drain no longer reserves the (now empty)
/// queue, so a TTL-zero publication starts an instance instead of being
/// dropped.
#[cfg(feature = "serde")]
#[test]
fn stale_drain_on_emptied_queue_does_not_drop_ttl_zero_publication() {
    let (mut engine, _) = expired_backlog(10_000);
    let _ = complete_one(&mut engine, 6_000);
    assert_eq!(engine.state().deferred_start_drains.len(), 1);
    engine
        .apply_command_at(Command::TriggerTimers { now: 700_000 }, 700_000)
        .unwrap();
    assert!(engine
        .state()
        .message_start_deferred
        .get("p")
        .and_then(|m| m.get("k"))
        .is_none_or(|q| q.is_empty()));
    let out = engine
        .apply_command_at(publish("k", 7, 0), 700_000)
        .unwrap();
    assert_eq!(started(&out).len(), 1, "{out:?}");
}

/// r4980592789: a continuation key minted by this partition (a
/// `DeferredStartDrain`) advances the allocator on recovery, so replay never
/// re-issues a pending drain's key.
#[test]
fn deferred_drain_continuation_key_advances_allocator() {
    let partition = 1u64;
    let key = (partition << crate::state::LOCAL_BITS) | 41;
    let event = Event::FanoutContinuationRecorded {
        partition,
        key,
        continuation: crate::state::FanoutContinuation::DeferredStartDrain {
            process_id: "p".into(),
            correlation_key: "k".into(),
            operation_reference: None,
        },
    };
    assert_eq!(event.max_key(), key);
    let mut next_local = 0u64;
    event.advance_allocator(partition, &mut next_local);
    assert_eq!(next_local, 41);
}

/// r4982436228: a tickless driver's unbounded fan-out never forces a
/// continuation it cannot drive, even with teardown continuations on — the
/// live successor behind an expired entry starts in the releasing command.
#[test]
fn unbounded_fanout_drain_starts_live_successor_without_continuation() {
    let mut engine = deployed();
    engine.unbound_fanout();
    engine.set_fanout_teardown_continuations(true);
    engine
        .apply_command_at(publish("k", 0, 600_000), 1_000)
        .unwrap();
    engine
        .apply_command_at(publish("k", 1, 3_000), 2_000)
        .unwrap();
    engine
        .apply_command_at(publish("k", -1, 600_000), 2_000)
        .unwrap();
    let release = complete_one(&mut engine, 6_000);
    let next = started(&release);
    assert_eq!(next.len(), 1, "{release:?}");
    assert_eq!(n_of(&engine, next[0]), Some(Value::Int(-1)));
    assert!(engine.state().pending_fanouts.is_empty());
}

/// r4982436183: every lock released in one command shares one record cap,
/// so releasing two queues with dead backlogs drops at most `cap` in total.
#[test]
fn releases_in_one_command_share_the_drop_cap() {
    let mut engine = deployed();
    engine.set_fanout_cap(3);
    engine.set_fanout_byte_budget(crate::engine::fanout::LEGACY_FANOUT_BYTE_BUDGET);
    engine.set_fanout_teardown_continuations(true);
    for key in ["k", "j"] {
        engine
            .apply_command_at(publish(key, 0, 600_000), 1_000)
            .unwrap();
        for n in 1..=5 {
            engine
                .apply_command_at(publish(key, n, 3_000), 2_000)
                .unwrap();
        }
    }
    // Release both locks within one command's drain.
    engine.now = 6_000;
    for key in ["k", "j"] {
        engine
            .state
            .message_start_locks
            .get_mut("p")
            .unwrap()
            .remove(key);
        engine.pending_lock_releases.push(("p".into(), key.into()));
    }
    engine.deferred_drain_memo = (0, 0);
    engine.deferred_drain_drops = 0;
    let mut log = Vec::new();
    let mut queue = VecDeque::new();
    engine.start_next_deferred_message_starts(&mut log, &mut queue);
    let removed = log
        .iter()
        .filter(|e| matches!(e, Event::MessageStartDeferredRemoved { .. }))
        .count();
    assert!(removed <= 3, "one command dropped {removed} entries");
}

/// r4985072274: a drain scheduled by a tagged command inherits its
/// `operationReference`, so every later chunk stays auditable to it.
#[cfg(feature = "serde")]
#[test]
fn deferred_drain_inherits_operation_reference() {
    let (mut engine, _) = expired_backlog(10_000);
    let jobs = engine.activate_jobs("w", "worker", 1, 60_000, 6_000);
    engine
        .apply_command_records_at(
            Command::complete_job_with(jobs[0].key, BTreeMap::new()),
            6_000,
            Some(42),
        )
        .unwrap();
    let keys = engine.pending_fanout_keys();
    assert_eq!(keys.len(), 1);
    assert_eq!(engine.fanout_operation_reference(keys[0]), Some(42));
    // The next chunk re-records the continuation under the same reference.
    engine
        .apply_command_at(Command::ContinueFanout { key: keys[0] }, 6_000)
        .unwrap();
    for key in engine.pending_fanout_keys() {
        assert_eq!(engine.fanout_operation_reference(key), Some(42));
    }
}

/// r4985072302 / #3737: under a byte budget the releasing command never
/// starts a live queue head inline; a fresh chunk starts it.
#[cfg(feature = "serde")]
#[test]
fn live_head_start_that_does_not_fit_goes_to_a_fresh_chunk() {
    let mut engine = deployed();
    engine.set_fanout_teardown_continuations(true);
    engine
        .apply_command_at(publish("k", 0, 600_000), 1_000)
        .unwrap();
    let big = Command::CorrelateMessage {
        message_name: "go".into(),
        correlation_key: "k".into(),
        variables: vars(&[
            ("n", Value::Int(-1)),
            ("pad", Value::Str("x".repeat(4_096))),
        ]),
        business_id: None,
        message_key: None,
        time_to_live: Some(600_000),
        message_id: None,
        deadline: None,
        synchronous_correlation: false,
    };
    engine.apply_command_at(big, 2_000).unwrap();
    // A budget the releasing command alone nearly exhausts.
    engine.set_fanout_byte_budget(2 * 1024);
    let release = complete_one(&mut engine, 6_000);
    assert!(started(&release).is_empty(), "{release:?}");
    let outs = drive_continuations(&mut engine, 6_000);
    let next: Vec<Key> = outs.iter().flat_map(|o| started(o)).collect();
    assert_eq!(next.len(), 1);
    assert_eq!(n_of(&engine, next[0]), Some(Value::Int(-1)));
}

/// #3737: under a byte budget a releasing command never starts its live
/// successor inline (the start's output is model-dependent and cannot be
/// estimated), so the releasing command stays within budget across the
/// near-full range and a fresh chunk starts the successor.
#[cfg(feature = "serde")]
#[test]
fn releasing_command_with_live_successor_stays_within_byte_budget() {
    // From just above the release alone (~3.8 KiB) up.
    let mut budget = 4 * 1024u64;
    while budget <= 8 * 1024 {
        let mut engine = deployed();
        engine.set_fanout_teardown_continuations(true);
        engine
            .apply_command_at(publish("k", 0, 600_000), 1_000)
            .unwrap();
        engine
            .apply_command_at(publish("k", -1, 600_000), 2_000)
            .unwrap();
        engine.set_fanout_byte_budget(budget);
        let release = complete_one(&mut engine, 6_000);
        assert!(started(&release).is_empty(), "inline start at {budget}");
        let bytes = crate::engine::fanout::journal_bytes(&release);
        assert!(bytes <= budget, "release overshot: {bytes} > {budget}");
        let outs = drive_continuations(&mut engine, 6_000);
        let next: Vec<Key> = outs.iter().flat_map(|o| started(o)).collect();
        assert_eq!(next.len(), 1, "successor not started at {budget}");
        assert_eq!(n_of(&engine, next[0]), Some(Value::Int(-1)));
        budget += 64;
    }
}

/// The server's continuation driver (#3686), mirrored: each round snapshots
/// every pending fan-out key and applies one `ContinueFanout` per key, at a
/// FIXED `now` — no `TriggerTimers`, no clock advance (a tickless engine).
/// Returns every chunk's output; panics if the chain never quiesces.
#[cfg(feature = "serde")]
fn drive_like_server(engine: &mut Engine, now: u64) -> Vec<Vec<Event>> {
    let mut outs = Vec::new();
    for _ in 0..10_000 {
        let keys = engine.pending_fanout_keys();
        if keys.is_empty() {
            return outs;
        }
        for key in keys {
            outs.push(
                engine
                    .apply_command_at(Command::ContinueFanout { key }, now)
                    .unwrap(),
            );
        }
    }
    panic!("the continuation driver never quiesced");
}

/// #3686: a large expired backlog released with no clock tick at all is
/// drained solely by the server-style continuation driver, and the live
/// successor starts — under a byte budget and under the tickless driver's
/// unbounded sentinel alike. No `DeferredStartDrain` is left queued.
#[cfg(feature = "serde")]
#[test]
fn tickless_driver_dispatches_every_drain_continuation_until_live_start() {
    use crate::engine::fanout::{journal_bytes, UNBOUNDED_FANOUT_BYTE_BUDGET};
    for (cap, budget) in [
        (10_000, DRAIN_BUDGET),
        (7, DRAIN_BUDGET),
        (7, UNBOUNDED_FANOUT_BYTE_BUDGET),
        (10_000, UNBOUNDED_FANOUT_BYTE_BUDGET),
    ] {
        let (mut engine, _) = expired_backlog(cap);
        engine.set_fanout_byte_budget(budget);
        let release = complete_one(&mut engine, 6_000);
        let outs = drive_like_server(&mut engine, 6_000);
        let mut removed = removed_count(&release);
        let mut live: Vec<Key> = started(&release);
        for out in &outs {
            if budget == DRAIN_BUDGET {
                assert!(journal_bytes(out) <= DRAIN_BUDGET, "cap={cap}");
            }
            // The drop cap plus the live successor's own removal.
            assert!(removed_count(out) <= cap.saturating_add(1), "cap={cap}");
            removed += removed_count(out);
            live.extend(started(out));
        }
        assert_eq!(
            removed as i64,
            DRAIN_BACKLOG + 1,
            "cap={cap} budget={budget}"
        );
        assert_eq!(live.len(), 1, "cap={cap} budget={budget}");
        assert_eq!(n_of(&engine, live[0]), Some(Value::Int(-1)));
        assert!(engine.state().pending_fanouts.is_empty());
        assert!(engine.state().message_start_deferred.is_empty());
    }
}

#[cfg(feature = "serde")]
proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(24))]

    /// #3686: over random backlogs, record caps and byte budgets, every
    /// command of the drain (the release and each continuation) stays within
    /// the record cap and the byte budget (the live start runs alone in its
    /// own forced-progress chunk), and the tickless driver always reaches the live start.
    #[test]
    fn deferred_drain_respects_budgets_and_reaches_live_start(
        backlog in 0i64..40,
        cap in 1usize..12,
        budget in 4_096u64..12_288,
    ) {
        use crate::engine::fanout::journal_bytes;
        let mut engine = deployed();
        engine.set_fanout_cap(cap);
        engine.set_fanout_byte_budget(budget);
        engine.set_fanout_teardown_continuations(true);
        engine.apply_command_at(publish("k", 0, 600_000), 1_000).unwrap();
        for n in 1..=backlog {
            engine.apply_command_at(publish("k", n, 3_000), 2_000).unwrap();
        }
        engine.apply_command_at(publish("k", -1, 600_000), 2_000).unwrap();
        let release = complete_one(&mut engine, 6_000);
        let outs = drive_like_server(&mut engine, 6_000);
        let mut removed = removed_count(&release);
        let mut live = started(&release);
        // The releasing command is bounded too: its pre-emitted bytes count
        // against the budget, and the live successor goes to a fresh chunk.
        proptest::prop_assert!(journal_bytes(&release) <= budget, "release {} > {budget}", journal_bytes(&release));
        proptest::prop_assert!(removed_count(&release) <= cap);
        for out in &outs {
            if started(out).is_empty() {
                proptest::prop_assert!(journal_bytes(out) <= budget, "{} > {budget}", journal_bytes(out));
                proptest::prop_assert!(removed_count(out) <= cap);
            } else {
                // The live start is forced progress (#3737): it runs in a
                // fresh chunk that drops nothing else.
                proptest::prop_assert_eq!(removed_count(out), 1);
            }
            removed += removed_count(out);
            live.extend(started(out));
        }
        proptest::prop_assert_eq!(removed as i64, backlog + 1);
        proptest::prop_assert_eq!(live.len(), 1);
        proptest::prop_assert_eq!(n_of(&engine, live[0]), Some(Value::Int(-1)));
        proptest::prop_assert!(engine.state().pending_fanouts.is_empty());
    }
}

proptest::proptest! {
    /// #3686: `admit_deferred_drop` composed with a command's pre-emitted
    /// output, as the drain loop composes it. A chunk never exceeds the
    /// record cap; its bytes exceed the budget only through the single forced
    /// first drop of a fresh chunk (which must then progress); a releasing
    /// command (not fresh) never exceeds it.
    #[test]
    fn admit_deferred_drop_composes_with_pre_emitted_output(
        records in 0usize..8,
        pre in 0u64..2_000,
        costs in proptest::collection::vec(1u64..600, 0..16),
        budget in proptest::option::of(0u64..3_000),
        fresh in proptest::bool::ANY,
    ) {
        use crate::engine::message_start_lock::admit_deferred_drop;
        let mut spent = pre;
        let mut emitted = 0usize;
        let mut forced = false;
        for &cost in &costs {
            if !admit_deferred_drop(records, emitted, spent, cost, budget, fresh) {
                break;
            }
            if budget.is_some_and(|b| spent.saturating_add(cost) > b) {
                proptest::prop_assert!(fresh && emitted == 0, "an unforced drop overshot");
                forced = true;
            }
            spent = spent.saturating_add(cost);
            emitted += 1;
        }
        proptest::prop_assert!(emitted <= records);
        match budget {
            Some(b) if !forced => proptest::prop_assert!(spent <= b.max(pre)),
            Some(_) => proptest::prop_assert_eq!(emitted, 1),
            None => proptest::prop_assert_eq!(emitted, records.min(costs.len())),
        }
        if fresh && records > 0 && !costs.is_empty() {
            proptest::prop_assert!(emitted >= 1, "a fresh chunk must progress");
        }
    }
}
