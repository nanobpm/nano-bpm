//! Failure cases of https://github.com/nanobpm/nano-bpm/issues/4593 that need
//! a loss, a race or an exchange of their own.

use std::collections::VecDeque;
use std::sync::mpsc;
use std::time::Duration;

use super::*;

/// What [`Rig::rebuild`] does, for a hook that has only the store.
fn wipe_and_replay(store: &ReadStore, log: &[Event]) {
    store.set_split_log_range(LogRange {
        floor: 0,
        end: log.len() as u64,
    });
    store.reset().unwrap();
    store.begin_split_rebuild().unwrap();
    let all: Vec<&Event> = log.iter().collect();
    store.export_at_time(None, &all, 1_000).unwrap();
    store.finish_split_rebuild().unwrap();
}

fn drain(store: &ReadStore) {
    while store.move_completed().unwrap().moved > 0 {}
}

fn batches(store: &ReadStore) -> BTreeMap<UnitId, u64> {
    let view = store.split_view(Scope::All).unwrap();
    let units = view.history_units().unwrap();
    units.into_iter().map(|h| (h.id, h.seq)).collect()
}

fn keys(rig: &Rig) -> Vec<Key> {
    rig.places().keys().copied().collect()
}

/// The numbers of removed batches are never given out again, also not by a
/// wiped hot store. A query that took its snapshot before all that would take
/// the new batch for the removed one and count its instance twice.
#[test]
fn a_wipe_does_not_reuse_the_numbers_of_removed_batches() {
    for expire in [false, true] {
        let mut rig = Rig::with(SplitConfig {
            segment_instances: 1,
            batch_units: 1,
            max_instances: u64::from(expire),
            ..SplitConfig::default()
        });
        run(&mut rig, 1..=2);
        rig.drain();
        // Only the snapshot of the query has this one in the hot store.
        run(&mut rig, 3..=3);
        let newest = *batches(rig.store()).values().max().unwrap();
        let mut log = rig.log.clone();
        if !expire {
            log.push(deleted(2));
        }
        let new = log[rig.log.len()..].to_vec();
        rig.log.clone_from(&log);
        let seen = read_around(&rig, move |s| {
            if expire {
                // The cap keeps one, so 3 has to move before 2 can go.
                drain(s);
                assert_eq!(s.enforce_retention(None).unwrap().instances, 2);
            } else {
                let new: Vec<&Event> = new.iter().collect();
                s.export_at_time(None, &new, 1_000).unwrap();
                s.move_completed().unwrap();
            }
            wipe_and_replay(s, &log);
            drain(s);
        });
        assert_eq!(seen, if expire { vec![3] } else { vec![1, 3] });
        let now = batches(rig.store());
        assert!(
            now[&UnitId::Instance(3)] > newest,
            "expire {expire}: {now:?} reuses a number up to {newest}"
        );
        // Once more, with every file gone and nothing left to count from.
        let newest = *now.values().max().unwrap();
        rig.store()
            .set_split_limits(super::super::split::RetentionLimits {
                mode: RetentionMode::Drop,
                max_bytes: 0,
                max_instances: 0,
                max_age_ms: 0,
            });
        rig.store().enforce_retention(None).unwrap();
        assert!(batches(rig.store()).is_empty());
        assert_eq!(rig.query("SELECT COUNT(*) FROM split_segments"), 0);
        rig.rebuild().unwrap();
        run(&mut rig, 4..=4);
        rig.drain();
        assert!(batches(rig.store())[&UnitId::Instance(4)] > newest);
    }
}

#[test]
fn a_query_across_a_wipe_and_a_retraction_starts_over() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.push([updated(1, 7)]);
    rig.drain();
    rig.log.truncate(4);
    let log = rig.log.clone();
    let seen = read_around(&rig, move |s| {
        wipe_and_replay(s, &log);
        // The withdrawn copy is gone from the files as well.
        drain(s);
    });
    assert_eq!(seen, [1, 2]);
    rig.check("after the retraction");
}

/// A query that holds its snapshot of the hot store until it is released.
struct HeldQuery {
    from: usize,
    release: mpsc::Sender<()>,
    query: std::thread::JoinHandle<Vec<Key>>,
}

impl HeldQuery {
    /// Call it from a step hook, or without one: it uses the hook itself.
    fn start(store: &Arc<ReadStore>, from: usize) -> Self {
        let (opened, is_open) = mpsc::channel::<()>();
        let (release, released) = mpsc::channel::<()>();
        let mut held = false;
        *store.split.as_ref().unwrap().on_step.lock().unwrap() = Some(Box::new(move |name| {
            if name == "view: hot snapshot open" && !std::mem::replace(&mut held, true) {
                opened.send(()).unwrap();
                released.recv().unwrap();
            }
            Ok(())
        }));
        let store = store.clone();
        let query = std::thread::spawn(move || {
            let view = store.split_view(Scope::All).unwrap();
            view.instances().unwrap().iter().map(|i| i.0).collect()
        });
        is_open.recv_timeout(Duration::from_secs(60)).unwrap();
        Self {
            from,
            release,
            query,
        }
    }

    fn finish(self) -> Vec<Key> {
        self.release.send(()).unwrap();
        self.query.join().unwrap()
    }
}

/// The mover runs on between the two snapshots of a query, from any of its
/// steps to any later one.
#[test]
fn a_query_whose_snapshots_are_any_two_steps_of_a_move_apart_sees_each_instance_once() {
    let mut start = Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 1,
        ..SplitConfig::default()
    });
    run(&mut start, 1..=1);
    start.drain();
    // A recalled instance and a new one are to move.
    start.push([updated(1, 7)]);
    run(&mut start, 2..=2);
    start.store = None;
    // Each run starts a query at every step and ends it `apart` steps later.
    for apart in 1.. {
        let rig = start.fork();
        let store = rig.store().clone();
        let waiting = Arc::new(Mutex::new(VecDeque::new()));
        let queries = waiting.clone();
        let steps = Arc::new(AtomicUsize::new(0));
        let count = steps.clone();
        rig.on_step(move |name| {
            let n = count.fetch_add(1, Ordering::Relaxed);
            let mut queries = queries.lock().unwrap();
            if queries.len() == apart {
                let query: HeldQuery = queries.pop_front().unwrap();
                let from = query.from;
                assert_eq!(query.finish(), [1, 2], "from step {from} to {n}, {name}");
            }
            queries.push_back(HeldQuery::start(&store, n));
        });
        rig.drain();
        rig.no_hook();
        let rest = std::mem::take(&mut *waiting.lock().unwrap());
        for query in rest {
            let from = query.from;
            assert_eq!(query.finish(), [1, 2], "from step {from} to the end");
        }
        let steps = steps.load(Ordering::Relaxed);
        assert!(steps > 10, "only {steps} steps");
        if apart >= steps {
            break;
        }
    }
}

/// A listed file is missing. Changes to what it may hold wait through restarts
/// until the operator gives up both ownership records and accepts the loss.
#[test]
fn a_change_waits_until_its_missing_file_is_declared_lost() {
    // Whether the log can still bring the instance back.
    for replayable in [true, false] {
        let mut rig = Rig::with(SplitConfig {
            segment_instances: 1,
            batch_units: 1,
            ..SplitConfig::default()
        });
        run(&mut rig, 1..=2);
        rig.drain();
        rig.store = None;
        std::fs::remove_file(&rig.files("segment")[0]).unwrap();
        rig.open().unwrap();
        rig.push([updated(1, 7)]);
        rig.config.accept_loss = true;
        for _ in 0..2 {
            assert_eq!(rig.query("SELECT COUNT(*) FROM split_changes"), 1);
            assert!(rig.store().split_view(Scope::Instance(1)).is_err());
            assert_eq!(rig.store().move_completed().unwrap().moved, 0);
            // Accepting a loss does not declare a listed file lost.
            rig.crash();
        }
        rig.lose_hot();
        for f in rig.files("ledger") {
            std::fs::remove_file(f).unwrap();
        }
        rig.config.accept_loss = false;
        assert!(matches!(
            rig.open().unwrap_err(),
            HistoryError::OwnershipUnproven(_)
        ));
        rig.config.accept_loss = true;
        if !replayable {
            rig.floor = 4;
        }
        rig.open().unwrap();
        assert_eq!(rig.query("SELECT COUNT(*) FROM split_changes"), 0);
        rig.drain();
        if replayable {
            rig.check("the log brought it back");
        } else {
            assert_eq!(keys(&rig), [2], "no part of the lost instance");
        }
    }
}

fn evaluation_deleted(instance: Key, evaluation: Key) -> Event {
    Event::DecisionInstanceDeleted {
        decision_evaluation_key: evaluation,
        instance_key: instance,
    }
}

/// One evaluation of a moved instance is deleted. From the commit on nothing
/// shows it, whatever step a crash or the loss of the hot store interrupts.
#[test]
fn a_deleted_evaluation_stays_deleted_after_a_crash_or_a_loss_at_every_step() {
    let mut start = Rig::new();
    start.push([
        created(1, None),
        evaluated(1, 101),
        evaluated(1, 102),
        completed(1),
    ]);
    start.drain();
    start.push([evaluation_deleted(1, 101)]);
    start.store = None;
    let hidden = |rig: &Rig, context: &str| {
        let found = |key| {
            let store = rig.store();
            store.try_decision_instances_by_evaluation_key(key).unwrap()
        };
        assert!(found(101).is_empty(), "{context}");
        assert_eq!(found(102).len(), 1, "{context}");
        rig.check(context);
    };
    for lose_hot in [false, true] {
        for n in 0.. {
            let context = format!("step {n}, hot store lost: {lose_hot}");
            let mut rig = start.fork();
            hidden(&rig, "at once");
            let seen = rig.crash_at(n);
            while matches!(rig.store().move_completed(), Ok(m) if m.moved > 0) {}
            let finished = seen.load(Ordering::Relaxed) <= n;
            rig.no_hook();
            hidden(&rig, &context);
            if lose_hot {
                rig.lose_hot();
            }
            rig.open().unwrap();
            hidden(&rig, &context);
            rig.drain();
            hidden(&rig, &context);
            // The files no longer have it either.
            for f in rig.files("segment") {
                let conn = rusqlite::Connection::open(f).unwrap();
                let left: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM decision_instances \
                         WHERE decision_evaluation_key = 101",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(left, 0, "{context}");
            }
            if finished {
                assert!(n > 5, "only {n} steps");
                break;
            }
        }
    }
}

/// A change of an old instance puts it in the newest file, whose key range then
/// covers instances in files between. Lookups by key find all of them.
#[test]
fn a_late_change_that_widens_a_file_hides_no_instance_between() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 2,
        batch_units: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=5);
    rig.drain();
    rig.push([updated(1, 7)]);
    rig.drain();
    let (low, high) = {
        let conn = rig.store().conn.lock().unwrap();
        let newest = hot::segments(&conn).unwrap().pop().unwrap();
        (newest.min_key, newest.max_key)
    };
    assert_eq!((low, high), (1, 5), "the newest file covers all keys");
    for k in 1..=5 {
        let view = rig.store().split_view(Scope::Instance(k)).unwrap();
        let (place, _) = view.read(UnitId::Instance(k)).unwrap().unwrap();
        assert_eq!(place, Place::History, "{k}");
    }
    assert_eq!(keys(&rig), [1, 2, 3, 4, 5]);
    rig.check("widened");
}

/// The log lost events. A crash, or the loss of the hot store, at any step of
/// the rebuild and of the removal of the withdrawn copies leaves exactly what
/// the log has now.
#[test]
fn a_retraction_interrupted_at_every_step_removes_nothing_the_replay_rebuilt() {
    let mut start = Rig::with(SplitConfig {
        segment_instances: 2,
        batch_units: 2,
        ..SplitConfig::default()
    });
    run(&mut start, 1..=3);
    start.push([updated(1, 7), created(4, None), completed(4)]);
    start.drain();
    start.store = None;
    for lose_hot in [false, true] {
        for n in 0.. {
            let context = format!("step {n}, hot store lost: {lose_hot}");
            let mut rig = start.fork();
            // The update of 1 and all of 4.
            rig.log.truncate(6);
            let seen = rig.crash_at(n);
            if rig.rebuild().is_ok() {
                while matches!(rig.store().move_completed(), Ok(m) if m.moved > 0) {}
            }
            let finished = seen.load(Ordering::Relaxed) <= n;
            if lose_hot {
                rig.lose_hot();
            }
            rig.open().unwrap();
            rig.check(&context);
            rig.drain();
            rig.check(&context);
            // The positions and the key are used again.
            rig.push([updated(1, 8), created(4, None), completed(4)]);
            rig.drain();
            rig.crash();
            rig.check(&context);
            if finished {
                assert!(n > 10, "only {n} steps");
                break;
            }
        }
    }
}

fn subscribed(instance: Key) -> Event {
    Event::MessageSubscriptionCreated {
        subscription_key: compose_key(0, 700),
        instance_key: instance,
        element_instance_key: instance + 1,
        element_id: "e".into(),
        message_name: "m".to_string(),
        correlation_key: "c".to_string(),
        kind: MessageSubscriptionKind::IntermediateCatch,
        start_message_key: None,
        process_id: None,
    }
}

/// What the message partition projects for one delivery: at once, or as a
/// reservation that the instance's partition acknowledges.
fn delivery(instance: Key, message: Key, acknowledged: bool) -> Vec<Event> {
    let mut sent = remote(instance, message).0;
    if !acknowledged {
        return vec![sent];
    }
    if let Event::RemoteMessageCorrelation { ack_partition, .. } = &mut sent {
        *ack_partition = Some(0);
    }
    vec![
        sent,
        Event::MessageCorrelationAcknowledged {
            subscription_key: compose_key(0, 700),
            message_key: message,
            accepted: false,
            consumed: true,
            deferred: false,
            partition: 0,
            element_id: None,
        },
    ]
}

fn instance_partition() -> Rig {
    Rig::with(SplitConfig {
        partition: 1,
        ..SplitConfig::default()
    })
}

fn definitions(rig: &Rig) -> Vec<(Place, String)> {
    let view = rig.store().split_view(Scope::All).unwrap();
    let list = view.correlations().unwrap();
    list.into_iter().map(|(_, place, d)| (place, d)).collect()
}

#[test]
fn a_correlation_keeps_the_definition_it_was_consumed_under() {
    let key = compose_key(1, 10);
    let message = compose_key(0, 500);
    let consumed = || remote(key, message).1;
    for (events, want) in [
        ([migrated(key, 43), consumed()], "43"),
        ([consumed(), migrated(key, 43)], "42"),
    ] {
        for acknowledged in [false, true] {
            let mut instances = instance_partition();
            instances.push([deployed(42, 1), deployed(43, 2), created(key, None)]);
            instances.push(events.clone());
            instances.push([completed(key)]);
            let mut messages = Rig::new();
            messages.push([subscribed(key)]);
            messages.push(delivery(key, message, acknowledged));
            exchange(&instances, &messages, 1);
            let want = |place| [(place, want.to_string())];
            assert_eq!(definitions(&messages), want(Place::Hot));
            messages.drain();
            assert_eq!(definitions(&messages), want(Place::History));
        }
    }
}

/// The answer never arrives, or its receipt does not, and each side restarts
/// or loses its hot store in between.
#[test]
fn a_lost_or_repeated_answer_leaves_one_searchable_correlation() {
    let key = compose_key(1, 10);
    let message = compose_key(0, 500);
    for acknowledged in [false, true] {
        for received in [false, true] {
            for lose_hot in [false, true] {
                let context = format!(
                    "acknowledged {acknowledged}, received {received}, hot stores lost {lose_hot}"
                );
                let restart = |rig: &mut Rig| {
                    if lose_hot {
                        rig.lose_hot();
                    }
                    rig.open().unwrap();
                };
                let mut instances = instance_partition();
                instances.push([created(key, None), remote(key, message).1, completed(key)]);
                let mut messages = Rig::new();
                messages.push([subscribed(key)]);
                messages.push(delivery(key, message, acknowledged));
                let update = || {
                    let store = instances.store();
                    store.split_update_for(0, 10, 1 << 20).unwrap().unwrap()
                };
                let first = update();
                if received {
                    messages.store().split_receive(&first).unwrap();
                    messages.drain();
                } else {
                    messages.drain();
                    assert!(definitions(&messages).is_empty(), "{context}");
                }
                // No receipt: it is sent again, also after a restart.
                restart(&mut instances);
                restart(&mut messages);
                exchange(&instances, &messages, 2);
                messages.drain();
                let want = [(Place::History, "42".to_string())];
                assert_eq!(definitions(&messages), want, "{context}");
                assert_eq!(messages.query(CORRELATIONS), 0, "{context}");
                assert_eq!(instances.store().move_completed().unwrap().moved, 1);
                restart(&mut messages);
                assert_eq!(definitions(&messages), want, "{context}");
            }
        }
    }
}

/// Nothing names the definition of a correlation from before the split whose
/// instance is gone, so searches do not find it. It is kept.
#[test]
fn a_taken_over_correlation_of_an_unknown_instance_is_not_searchable() {
    let (mut messages, _, _) = correlation_from_before_the_split(false);
    let mut others = instance_partition();
    run(&mut others, compose_key(1, 20)..=compose_key(1, 20));
    messages.open().unwrap();
    for _ in 0..2 {
        exchange(&others, &messages, 1);
        messages.drain();
        assert!(definitions(&messages).is_empty());
        assert_eq!(messages.query(CORRELATIONS), 1);
        messages.crash();
    }
}

/// The correlations of one instance count once for the fixed cap.
#[test]
fn a_fixed_cap_counts_an_instance_with_several_correlations_once() {
    let mut messages = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        max_instances: 2,
        ..SplitConfig::default()
    });
    let mut instances = instance_partition();
    let (a, b, c) = (compose_key(1, 10), compose_key(1, 20), compose_key(1, 30));
    let mut correlate = |key, message| {
        let message = compose_key(0, message);
        let mut events = vec![remote(key, message).1];
        if !instances.log.iter().any(|e| e.instance_key() == Some(key)) {
            events.insert(0, created(key, None));
        }
        instances.push(events);
        messages.push([subscribed(key)]);
        messages.push(delivery(key, message, false));
        exchange(&instances, &messages, 1);
        messages.drain();
        let done = messages.store().enforce_retention(None).unwrap();
        (done.segments, correlations(&messages))
    };
    assert_eq!(correlate(b, 500), (0, 1));
    assert_eq!(correlate(a, 501), (0, 2));
    // Three correlations of two instances.
    assert_eq!(correlate(a, 502), (0, 3));
    // Without the two oldest there are still two instances.
    assert_eq!(correlate(c, 503), (2, 2));
}

/// The archive keeps what was sent to it, and its reads hide what this table
/// names. A deletion has to name the descendants there too, wherever they are.
#[test]
fn deleting_a_tree_hides_the_archived_copy_of_every_descendant() {
    let tree = [
        created(1, None),
        created(2, Some(1)),
        created(3, Some(2)),
        completed(3),
        completed(2),
        completed(1),
        created(4, None),
        completed(4),
    ];
    let hidden = |store: &ReadStore| -> Vec<Key> {
        let deleted = |k: &Key| store.try_is_instance_history_deleted(*k).unwrap();
        (1..=4).filter(deleted).collect()
    };
    let plain = ReadStore::open(None).unwrap();
    let events: Vec<Event> = tree.iter().cloned().chain([deleted(1)]).collect();
    plain
        .export_at_time(None, &events.iter().collect::<Vec<_>>(), 1_000)
        .unwrap();
    let want = hidden(&plain);
    assert_eq!(want, [1, 2, 3], "without the split");
    for moved in [false, true] {
        let mut rig = Rig::new();
        rig.push(tree.clone());
        if moved {
            rig.drain();
        }
        rig.push([deleted(1)]);
        assert_eq!(hidden(rig.store()), want, "moved {moved}");
        rig.drain();
        rig.crash();
        assert_eq!(hidden(rig.store()), want, "moved {moved}, restarted");
        rig.lose_hot();
        rig.open().unwrap();
        assert_eq!(hidden(rig.store()), want, "moved {moved}, hot store lost");
    }
}

/// Every deletion `store` names, with its time.
fn deletions(store: &ReadStore) -> Vec<(Key, i64)> {
    let conn = store.conn.lock().unwrap();
    conn.prepare("SELECT key, deleted_at_ms FROM deleted_process_instances ORDER BY key")
        .unwrap()
        .query_map([], |r| Ok((r.get::<_, i64>(0)? as Key, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn push_at(rig: &mut Rig, event: Event, now_ms: u64) {
    rig.store().export_at_time(None, &[&event], now_ms).unwrap();
    rig.log.push(event);
}

/// Closes the pair and moves the files that hold `keys` aside.
fn hide_files_of(rig: &mut Rig, keys: &[Key]) -> Vec<(PathBuf, PathBuf)> {
    rig.store = None;
    let mut hidden = Vec::new();
    for file in rig.files("segment") {
        let holds = |k: &Key| {
            let conn = rusqlite::Connection::open(&file).unwrap();
            conn.prepare("SELECT 1 FROM process_instances WHERE key = ?1")
                .unwrap()
                .exists([*k as i64])
                .unwrap()
        };
        if keys.iter().any(holds) {
            let aside = file.with_extension("aside");
            std::fs::rename(&file, &aside).unwrap();
            hidden.push((file, aside));
        }
    }
    assert_eq!(hidden.len(), keys.len());
    hidden
}

fn restore_files(rig: &mut Rig, hidden: Vec<(PathBuf, PathBuf)>) {
    rig.store = None;
    for (file, aside) in hidden {
        std::fs::rename(aside, file).unwrap();
    }
    rig.open().unwrap();
}

/// A moved tree of 1, 2 and 3, each in a file of its own.
fn moved_tree() -> Rig {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        ..SplitConfig::default()
    });
    rig.push([created(1, None), created(2, Some(1)), created(3, Some(2))]);
    rig.push([completed(3), completed(2), completed(1)]);
    rig.drain();
    rig.store = None;
    rig
}

/// A descendant whose file was missing gets the time of the deletion that
/// reached it, not of the pass or the event that found out. So a replica that
/// had all its files has the same digest.
#[test]
fn a_deletion_that_waited_for_a_file_has_the_time_and_digest_of_one_that_did_not() {
    let start = moved_tree();
    for missing in [&[2][..], &[3], &[2, 3], &[1, 2, 3]] {
        // What follows the deletion of 1 before the files are back.
        for late in [None, Some(updated(3, 9)), Some(deleted(2))] {
            let context = format!("without the files of {missing:?}, then {late:?}");
            let mut intact = start.fork();
            let mut delayed = start.fork_closed();
            let hidden = hide_files_of(&mut delayed, missing);
            delayed.open().unwrap();
            for rig in [&mut intact, &mut delayed] {
                push_at(rig, deleted(1), 2_000);
                if let Some(event) = late.clone() {
                    push_at(rig, event, 3_000);
                }
            }
            intact.drain();
            // A pass that cannot read them does not settle on a time either.
            let _ = delayed.store().move_completed();
            restore_files(&mut delayed, hidden);
            delayed.drain();
            let want = [(1, 2_000), (2, 2_000), (3, 2_000)];
            assert_eq!(deletions(intact.store()), want, "{context}");
            assert_eq!(deletions(delayed.store()), want, "{context}");
            assert_eq!(digest_of(&delayed), digest_of(&intact), "{context}");
        }
    }
}

/// The same when a rebuild brings the creation of the descendant before any
/// pass has seen its file again.
#[test]
fn a_replayed_descendant_has_the_time_of_the_deletion_that_reached_it() {
    let mut rig = moved_tree();
    let hidden = hide_files_of(&mut rig, &[2, 3]);
    rig.open().unwrap();
    push_at(&mut rig, deleted(1), 2_000);
    restore_files(&mut rig, hidden);
    assert_eq!(deletions(rig.store()), [(1, 2_000)]);
    rig.rebuild().unwrap();
    let want = [(1, 2_000), (2, 2_000), (3, 2_000)];
    assert_eq!(deletions(rig.store()), want);
}

/// Without an archive nothing is reclaimed.
fn bind_archive(rig: &Rig) {
    let store = rig.store();
    assert!(
        store
            .bind_instance_history_deletion_coverage_archive(1)
            .unwrap()
    );
}

/// The descendants still to be named take their time from the entry of the
/// deletion, so that entry is not reclaimed before them.
#[test]
fn a_deletion_that_waits_for_a_file_is_not_reclaimed() {
    let mut rig = moved_tree();
    let hidden = hide_files_of(&mut rig, &[3]);
    rig.open().unwrap();
    bind_archive(&rig);
    push_at(&mut rig, deleted(1), 2_000);
    let reclaim = |rig: &Rig| {
        rig.store()
            .prune_instance_history_tombstones(0, |_| false)
            .unwrap()
    };
    let _ = rig.store().move_completed();
    assert_eq!(reclaim(&rig), 0);
    restore_files(&mut rig, hidden);
    bind_archive(&rig);
    rig.drain();
    let want = [(1, 2_000), (2, 2_000), (3, 2_000)];
    assert_eq!(deletions(rig.store()), want);
    assert_eq!(reclaim(&rig), 3);
}

/// The clock may go back between two deletions. The first one that reached an
/// instance still gives it its time, wherever the mover was by then.
#[test]
fn the_first_deletion_gives_the_time_also_when_the_clock_went_back() {
    let start = moved_tree();
    for (first, second, want) in [
        (2, 1, [(1, 2_000), (2, 3_000), (3, 3_000)]),
        (3, 1, [(1, 2_000), (2, 2_000), (3, 3_000)]),
        (1, 2, [(1, 3_000), (2, 3_000), (3, 3_000)]),
    ] {
        for missing in [&[][..], &[2], &[3], &[2, 3], &[1, 2, 3]] {
            for moved_between in [false, true] {
                let context = format!(
                    "{first} before {second}, without the files of {missing:?}, \
                     mover between: {moved_between}"
                );
                let mut rig = start.fork_closed();
                let hidden = hide_files_of(&mut rig, missing);
                rig.open().unwrap();
                push_at(&mut rig, deleted(first), 3_000);
                if moved_between {
                    // Fails when a file is missing.
                    let _ = rig.store().move_completed();
                }
                push_at(&mut rig, deleted(second), 2_000);
                restore_files(&mut rig, hidden);
                rig.drain();
                assert_eq!(deletions(rig.store()), want, "{context}");
            }
        }
    }
}

/// A deletion that comes in while the entries are being reclaimed, already as
/// old as those, and that waits for a file.
#[test]
fn a_deletion_during_the_reclaim_that_waits_for_a_file_is_not_reclaimed() {
    let mut rig = moved_tree();
    let hidden = hide_files_of(&mut rig, &[3]);
    rig.open().unwrap();
    bind_archive(&rig);
    let store = Arc::downgrade(rig.store());
    let mut done = false;
    rig.on_step(move |name| {
        if name == "tombstones may be reclaimed, not read" && !std::mem::replace(&mut done, true) {
            let store = store.upgrade().unwrap();
            store.export_at_time(None, &[&deleted(1)], 2_000).unwrap();
        }
    });
    let reclaimed = rig
        .store()
        .prune_instance_history_tombstones(0, |_| false)
        .unwrap();
    rig.no_hook();
    rig.log.push(deleted(1));
    assert_eq!(deletions(rig.store()), [(1, 2_000), (2, 2_000)]);
    assert_eq!(reclaimed, 0);
    restore_files(&mut rig, hidden);
    rig.drain();
    let want = [(1, 2_000), (2, 2_000), (3, 2_000)];
    assert_eq!(deletions(rig.store()), want);
}
