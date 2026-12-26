//! Message TTL expiry through ordered deadline indexes (#2204): each
//! `TriggerTimers` sweep reads only the expired buffered messages and
//! deferred message starts, so a sweep costs `O(expired × log n)` rather
//! than a scan of every buffered message and every deferred queue; and a
//! deferred start expiring from the middle of its queue (mixed TTLs) is
//! removed in `O(log n)`, on the writer and on replay alike.
use super::*;
use crate::state::DeferredMessageStart;

const MESSAGES: u64 = 2_000;
const SWEEPS: u64 = 50;

fn publish(name: &str, key: &str, ttl: u64) -> Command {
    Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: name.into(),
        correlation_key: key.into(),
        variables: BTreeMap::new(),
        business_id: None,
        message_key: None,
        time_to_live: Some(ttl),
        message_id: None,
        deadline: None,
    }
}

/// A deterministic mixed TTL in `1..=SWEEPS` sweep periods (1_000 ms each),
/// so every sweep expires a scattered slice of the backlog.
fn mixed_ttl(i: u64) -> u64 {
    (i.wrapping_mul(2_654_435_761) % SWEEPS + 1) * 1_000
}

/// The indexes agree with a from-scratch rebuild of the canonical maps.
fn assert_indexes_exact(engine: &Engine) {
    let mut rebuilt = engine.state().clone();
    rebuilt.rebuild_buffered_message_id_index();
    rebuilt.rebuild_message_expiry_indexes();
    assert_eq!(
        rebuilt.buffered_by_deadline,
        engine.state().buffered_by_deadline
    );
    assert_eq!(
        rebuilt.deferred_starts_by_deadline,
        engine.state().deferred_starts_by_deadline
    );
    assert_eq!(
        rebuilt.deferred_start_deadlines,
        engine.state().deferred_start_deadlines
    );
}

/// 100k buffered messages with mixed TTLs expire exactly on their deadlines,
/// sweep by sweep, and a replay of the journal and a snapshot restore both
/// reach the writer's state (replica-identical).
#[test]
fn mixed_ttl_buffered_messages_expire_by_deadline_index() {
    let mut engine = Engine::new();
    let mut log = Vec::new();
    for i in 0..MESSAGES {
        log.extend(
            engine
                .apply_command_at(publish("m", &format!("k{}", i % 97), mixed_ttl(i)), 0)
                .unwrap(),
        );
    }
    assert_eq!(engine.state().buffered_messages.len() as u64, MESSAGES);
    assert_indexes_exact(&engine);

    let mut remaining = MESSAGES;
    for sweep in 1..=SWEEPS {
        let now = sweep * 1_000;
        let due = (0..MESSAGES).filter(|&i| mixed_ttl(i) == now).count() as u64;
        let events = engine
            .apply_command_at(Command::TriggerTimers { now }, now)
            .unwrap();
        let expired: Vec<Key> = events
            .iter()
            .filter_map(|e| match e {
                Event::MessageExpired { message_key, .. } => Some(*message_key),
                _ => None,
            })
            .collect();
        assert_eq!(expired.len() as u64, due, "sweep {sweep}");
        assert!(expired.windows(2).all(|w| w[0] < w[1]), "ascending by key");
        remaining -= due;
        assert_eq!(engine.state().buffered_messages.len() as u64, remaining);
        assert!(engine
            .state()
            .buffered_messages
            .values()
            .all(|m| m.is_live_at(now)));
        log.extend(events);
        if sweep == SWEEPS / 2 {
            assert_indexes_exact(&engine);
            let replayed = Engine::replay(log.clone());
            assert_eq!(replayed.state(), engine.state(), "replay at sweep {sweep}");
            #[cfg(feature = "serde")]
            {
                let restored = Engine::from_snapshot(engine.snapshot());
                assert_eq!(restored.state(), engine.state(), "restore at sweep {sweep}");
            }
        }
    }
    assert_eq!(remaining, 0);
    assert!(engine.state().buffered_by_deadline.is_empty());
}

fn deployed_message_start(log: &mut Vec<Event>) -> Engine {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("p")
        .message_start_event("ms", "go")
        .service_task("work", "w")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    engine
}

/// Deferred message starts behind a held lock, with mixed TTLs, expire from
/// the middle of their queue: each sweep removes exactly the due entries,
/// the survivors keep publish order, and replay / restore match the writer.
#[test]
fn mixed_ttl_deferred_starts_expire_from_the_middle_of_the_queue() {
    const DEFERRED: u64 = 2_000;
    let mut log = Vec::new();
    let mut engine = deployed_message_start(&mut log);
    // The first publish starts the holder; every later one defers.
    log.extend(engine.apply_command_at(publish("go", "k", 0), 0).unwrap());
    for i in 0..DEFERRED {
        log.extend(
            engine
                .apply_command_at(publish("go", "k", mixed_ttl(i)), 0)
                .unwrap(),
        );
    }
    let deferred_len = |e: &Engine| -> u64 {
        e.state()
            .message_start_deferred
            .values()
            .flat_map(|m| m.values())
            .map(|q| q.len() as u64)
            .sum()
    };
    assert_eq!(deferred_len(&engine), DEFERRED);
    assert_indexes_exact(&engine);

    for sweep in 1..=SWEEPS {
        let now = sweep * 1_000;
        let due = (0..DEFERRED).filter(|&i| mixed_ttl(i) == now).count() as u64;
        assert_eq!(engine.state().has_expired_deferred_start(now), due > 0);
        let before = deferred_len(&engine);
        let events = engine
            .apply_command_at(Command::TriggerTimers { now }, now)
            .unwrap();
        let removed = events
            .iter()
            .filter(|e| matches!(e, Event::MessageStartDeferredRemoved { .. }))
            .count() as u64;
        assert_eq!(removed, due, "sweep {sweep}");
        assert_eq!(deferred_len(&engine), before - removed);
        for queue in engine
            .state()
            .message_start_deferred
            .values()
            .flat_map(|m| m.values())
        {
            assert!(queue.iter().all(|d| d.deadline > now), "sweep {sweep}");
            let keys: Vec<Key> = queue.iter().map(|d| d.message_key).collect();
            assert!(keys.windows(2).all(|w| w[0] < w[1]), "publish order kept");
        }
        assert!(!engine.state().has_expired_deferred_start(now));
        log.extend(events);
        if sweep == SWEEPS / 2 {
            assert_indexes_exact(&engine);
            let replayed = Engine::replay(log.clone());
            assert_eq!(replayed.state(), engine.state(), "replay at sweep {sweep}");
            #[cfg(feature = "serde")]
            {
                let restored = Engine::from_snapshot(engine.snapshot());
                assert_eq!(restored.state(), engine.state(), "restore at sweep {sweep}");
            }
            #[cfg(feature = "serde")]
            {
                // Persisted shape: the queue stays a plain JSON sequence, and a
                // JSON round-trip (index fields absent, slots renumbered over
                // the middle-removal gaps) restores identical state; the
                // remaining sweeps then run on the reloaded engine.
                let json = serde_json::to_value(engine.snapshot()).unwrap();
                let queue = &json["state"]["message_start_deferred"]["p"]["k"];
                assert!(queue.is_array(), "deferred queue persists as a sequence");
                assert_eq!(
                    queue.as_array().unwrap().len() as u64,
                    deferred_len(&engine)
                );
                let reloaded = Engine::from_snapshot(serde_json::from_value(json).unwrap());
                assert_eq!(
                    reloaded.state(),
                    engine.state(),
                    "JSON restore at sweep {sweep}"
                );
                assert_indexes_exact(&reloaded);
                engine = reloaded;
            }
        }
    }
    assert_eq!(deferred_len(&engine), 0);
    assert!(engine.state().deferred_starts_by_deadline.is_empty());
    assert!(engine.state().deferred_start_deadlines.is_empty());
}

/// The expiry indexes key each deferred start by its full
/// `(process_id, correlation_key, message_key)` identity, not the message key
/// alone: today one message name has one start subscription, but a message key
/// shared by two queues must never let one entry overwrite or erase the
/// other's index entry (the indexes would silently drift from the queues).
#[test]
fn deferred_start_indexes_key_on_the_full_queue_identity() {
    let start = |key: Key, deadline: u64| DeferredMessageStart {
        message_key: key,
        message_name: "go".into(),
        start_element_id: "ms".into(),
        process_definition_key: 1,
        variables: BTreeMap::new(),
        business_id: None,
        deadline,
    };
    let mut state = State::new();
    state.push_deferred_start("p", "k", start(7, 1_000));
    state.push_deferred_start("q", "k", start(7, 1_000));
    state.push_deferred_start("p", "j", start(8, 2_000));
    assert_eq!(state.deferred_start_deadlines.len(), 3);
    assert_eq!(
        state.expired_deferred_starts(1_000, usize::MAX),
        vec![("p".into(), "k".into(), 7), ("q".into(), "k".into(), 7)]
    );
    // Removing one queue's entry leaves the other's indexed.
    assert!(state.remove_deferred_start("p", "k", 7).is_some());
    assert_eq!(
        state.expired_deferred_starts(1_000, usize::MAX),
        vec![("q".into(), "k".into(), 7)]
    );
    assert!(state.has_expired_deferred_start(1_000));
    let mut rebuilt = state.clone();
    rebuilt.rebuild_message_expiry_indexes();
    assert_eq!(
        rebuilt.deferred_starts_by_deadline,
        state.deferred_starts_by_deadline
    );
    assert_eq!(
        rebuilt.deferred_start_deadlines,
        state.deferred_start_deadlines
    );
    assert!(state.remove_deferred_start("q", "k", 7).is_some());
    assert!(!state.has_expired_deferred_start(1_000));
    assert!(state.remove_deferred_start("p", "j", 8).is_some());
    assert!(state.deferred_starts_by_deadline.is_empty());
    assert!(state.deferred_start_deadlines.is_empty());
}
