//! What the history stream holds after a log was projected.

use std::collections::BTreeMap;

use nanobpmn_engine_core::{Event, Key, MessageSubscriptionKind, Value, compose_key};

use super::{Body, Cursor, Record, parse_lines};
use crate::store::ReadStore;

const ALL: usize = usize::MAX;

pub(super) fn key(local: u64) -> Key {
    compose_key(1, local)
}

pub(super) fn created(k: Key, parent: Option<Key>) -> Event {
    Event::ProcessInstanceCreated {
        instance_key: k,
        process_id: "p".to_string(),
        variables: BTreeMap::from([("a".to_string(), Value::Int(1))]),
        created_at: 5,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 42,
        version: 1,
        parent_process_instance_key: parent,
        parent_element_instance_key: None,
    }
}

pub(super) fn completed(k: Key) -> Event {
    Event::ProcessInstanceCompleted { instance_key: k }
}

pub(super) fn deleted(k: Key) -> Event {
    Event::ProcessInstanceHistoryDeleted { instance_key: k }
}

pub(super) fn updated(k: Key, to: i64) -> Event {
    Event::VariablesUpdated {
        instance_key: k,
        variables: BTreeMap::from([("a".to_string(), Value::Int(to))]),
    }
}

pub(super) fn entry(index: u64) -> Event {
    Event::RaftEntryApplied {
        index,
        raft_state: String::new(),
        start_dispatch_rr: 0,
        at_ms: 1_000 + index,
    }
}

pub(super) fn stream() -> ReadStore {
    let store = ReadStore::open(None).unwrap();
    store.open_history_stream(1, true).unwrap();
    store
}

pub(super) fn export(store: &ReadStore, events: &[Event]) {
    store.export(&events.iter().collect::<Vec<_>>()).unwrap();
}

fn records(store: &ReadStore) -> Vec<Record> {
    store
        .history_outbox(Cursor::START, ALL)
        .unwrap()
        .map_or_else(Vec::new, |b| parse_lines(&b).unwrap())
}

fn kinds(store: &ReadStore) -> Vec<(String, &'static str)> {
    records(store)
        .iter()
        .map(|r| {
            let kind = match &r.body {
                Body::Instance { .. } => "instance",
                Body::Patch { .. } => "patch",
                Body::Correlation { .. } => "correlation",
                Body::Delete { .. } => "delete",
                Body::DeleteDecision { .. } => "delete_decision",
                Body::Epoch { .. } => "epoch",
                Body::Gap { .. } => "gap",
            };
            (r.cursor.to_string(), kind)
        })
        .collect()
}

fn at(cursor: &str, kind: &'static str) -> (String, &'static str) {
    (cursor.to_string(), kind)
}

#[test]
fn a_store_without_a_stream_keeps_no_records() {
    let store = ReadStore::open(None).unwrap();
    export(&store, &[created(key(1), None), completed(key(1))]);
    let conn = store.conn.lock().unwrap();
    assert!(!crate::store::table_exists(&conn, "sink_outbox").unwrap());
}

#[test]
fn an_instance_is_one_record_when_it_ends() {
    let store = stream();
    export(&store, &[created(key(1), None), created(key(2), None)]);
    assert_eq!(kinds(&store), []);
    export(&store, &[updated(key(1), 7), completed(key(1))]);
    assert_eq!(kinds(&store), [at("1.4.1", "instance")]);
    let Body::Instance { key: k, tables } = &records(&store)[0].body else {
        panic!("not an instance");
    };
    assert_eq!(*k, key(1));
    let names: Vec<&str> = tables.iter().map(|t| t.table.as_str()).collect();
    assert!(names.contains(&"process_instances") && names.contains(&"variables"));
    for t in tables {
        for (table, column) in super::outbox::NODE_LOCAL {
            assert!(t.table != *table || !t.columns.iter().any(|c| c == column));
        }
    }
}

#[test]
fn a_change_after_the_end_is_a_patch_of_the_changed_rows() {
    let store = stream();
    export(&store, &[created(key(1), None), completed(key(1))]);
    export(&store, &[updated(key(1), 9)]);
    assert_eq!(
        kinds(&store),
        [at("1.2.1", "instance"), at("1.3.1", "patch")]
    );
    let Body::Patch {
        tables, removed, ..
    } = &records(&store)[1].body
    else {
        panic!("not a patch");
    };
    let names: Vec<&str> = tables.iter().map(|t| t.table.as_str()).collect();
    assert_eq!(names, ["variables"]);
    assert_eq!(tables[0].rows.len(), 1);
    assert!(removed.is_empty());
}

#[test]
fn a_deletion_names_the_descendants_and_sends_nothing_else() {
    let store = stream();
    export(
        &store,
        &[
            created(key(1), None),
            created(key(2), Some(key(1))),
            completed(key(2)),
            completed(key(1)),
            deleted(key(1)),
        ],
    );
    let last = records(&store).pop().unwrap();
    assert_eq!(last.cursor, Cursor::new(1, 5, 1));
    assert_eq!(
        last.body,
        Body::Delete {
            key: key(1),
            descendants: vec![key(2)]
        }
    );
    assert_eq!(records(&store).len(), 3);
}

/// An entry that ends an instance and deletes it has nothing but the deletion.
#[test]
fn an_instance_deleted_in_the_entry_that_ended_it_is_only_deleted() {
    let store = stream();
    export(
        &store,
        &[
            created(key(1), None),
            completed(key(1)),
            deleted(key(1)),
            entry(4),
        ],
    );
    assert_eq!(kinds(&store), [at("1.4.1", "delete")]);
}

/// A message of this partition that correlates to an instance of another one.
pub(super) fn correlated() -> Vec<Event> {
    correlated_to(compose_key(2, 8))
}

fn correlated_to(other: Key) -> Vec<Event> {
    vec![
        Event::MessageSubscriptionCreated {
            subscription_key: key(20),
            instance_key: other,
            element_instance_key: other + 1,
            element_id: "e".into(),
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            start_message_key: None,
            process_id: None,
        },
        Event::RemoteMessageCorrelation {
            subscription_key: key(20),
            message_key: key(3),
            instance_key: other,
            element_instance_key: other + 1,
            element_id: "e".into(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            variables: BTreeMap::new(),
            delivery_key: 0,
            ack_partition: None,
        },
    ]
}

#[test]
fn a_correlation_to_an_instance_of_another_partition_is_its_own_record() {
    let store = stream();
    export(&store, &correlated());
    let all = records(&store);
    let Body::Correlation { tables } = &all.last().unwrap().body else {
        panic!("not a correlation: {all:?}");
    };
    assert!(
        tables
            .iter()
            .any(|t| t.table == "correlated_message_subscriptions")
    );
}

/// S1: what an entry renders depends on the log alone.
#[test]
fn every_voter_has_the_same_records_however_it_batches_the_log() {
    let log = [
        created(key(1), None),
        created(key(2), Some(key(1))),
        entry(3),
        updated(key(1), 2),
        completed(key(2)),
        completed(key(1)),
        entry(5),
        updated(key(2), 3),
        entry(6),
        deleted(key(1)),
        entry(9),
    ];
    let whole = stream();
    export(&whole, &log);
    let lines = |s: &ReadStore| s.history_outbox(Cursor::START, ALL).unwrap().unwrap().lines;
    assert_eq!(
        kinds(&whole),
        [
            at("1.5.1", "instance"),
            at("1.5.2", "instance"),
            at("1.6.1", "patch"),
            at("1.9.1", "delete")
        ]
    );
    // An entry is one frame of the journal, so no batch ends inside one.
    for cut in (1..log.len()).filter(|i| matches!(log[i - 1], Event::RaftEntryApplied { .. })) {
        let voter = stream();
        // A voter knows that its log is a Raft log from its first entry.
        export(&voter, &[entry(1)]);
        export(&voter, &log[..cut]);
        export(&voter, &log[cut..]);
        assert_eq!(lines(&voter), lines(&whole), "cut at {cut}");
    }
}

/// S1: each voter learns the process of a correlation at its own pace (#4692),
/// so a record says nothing of it.
#[test]
fn a_voter_that_attributed_a_correlation_has_the_same_records() {
    let (slow, fast) = (stream(), stream());
    for store in [&slow, &fast] {
        export(store, &[created(key(1), None), entry(1)]);
        let mut log = correlated_to(key(1));
        log.push(entry(2));
        export(store, &log);
    }
    let unattributed = fast.unattributed_correlations(None, 10).unwrap();
    let definition = crate::store::CorrelationDefinition {
        process_id: "p".to_string(),
        key: key(9),
        version: 1,
    };
    let filled = fast
        .attribute_correlations(&[(unattributed[0], definition)])
        .unwrap();
    assert_eq!(filled, 1);
    for store in [&slow, &fast] {
        export(store, &[completed(key(1)), entry(3)]);
    }
    let lines = |s: &ReadStore| s.history_outbox(Cursor::START, ALL).unwrap().unwrap().lines;
    assert!(!lines(&slow).is_empty());
    assert_eq!(lines(&fast), lines(&slow));
}

/// What two live nodes leave out of their comparison differs between voters, so
/// no record may hold it either.
#[cfg(feature = "native")]
#[test]
fn every_column_live_nodes_do_not_compare_stays_out_of_the_stream() {
    use crate::history_tracker::{NODE_LOCAL_COLUMNS, UNSENT_COLUMNS};
    let local = NODE_LOCAL_COLUMNS.iter().map(|(_, t, c)| (*t, *c));
    let missing: Vec<_> = local
        .chain(UNSENT_COLUMNS.iter().copied())
        .filter(|column| !super::outbox::NODE_LOCAL.contains(column))
        .collect();
    assert_eq!(missing, []);
}

/// S2: a rebuild of the read model neither loses nor repeats a record.
#[test]
fn a_replay_renders_nothing_again_and_keeps_what_is_unsent() {
    let store = stream();
    let log = [
        created(key(1), None),
        completed(key(1)),
        created(key(2), None),
    ];
    export(&store, &log);
    let before = records(&store);
    store.reset().unwrap();
    assert_eq!(records(&store), before);
    export(&store, &log);
    assert_eq!(records(&store), before);
    export(&store, &[completed(key(2))]);
    assert_eq!(
        kinds(&store),
        [at("1.2.1", "instance"), at("1.4.1", "instance")]
    );
}

#[test]
fn retention_is_no_change_of_the_history() {
    let store = stream();
    for n in 1..=2 {
        export(&store, &[created(key(n), None), completed(key(n))]);
    }
    store.acknowledge_backfill(0, true).unwrap();
    assert!(store.acknowledge_history(Cursor::new(1, 2, 1)).unwrap());
    let before = kinds(&store);
    assert_eq!(before, [at("1.4.1", "instance")]);
    assert_eq!(store.prune_terminal_instances(1, 0).unwrap().count, 1);
    export(&store, &[created(key(3), None)]);
    assert_eq!(kinds(&store), before);
}

#[test]
fn a_batch_holds_whole_entries_and_goes_on_after_its_cursor() {
    let store = stream();
    export(
        &store,
        &[
            created(key(1), None),
            created(key(2), None),
            completed(key(1)),
            completed(key(2)),
            entry(1),
            created(key(3), None),
            completed(key(3)),
            entry(2),
        ],
    );
    let first = store.history_outbox(Cursor::START, 1).unwrap().unwrap();
    assert_eq!(
        (first.from, first.through),
        (Cursor::START, Cursor::new(1, 1, 2))
    );
    assert_eq!(first.lines.len(), 2);
    let second = store.history_outbox(first.through, 1).unwrap().unwrap();
    assert_eq!(second.through, Cursor::new(1, 2, 1));
    assert_eq!(store.history_outbox(second.through, 1).unwrap(), None);
}

/// S3: only what the sink confirmed is deleted here.
#[test]
fn an_acknowledgement_is_cumulative_and_never_past_the_end() {
    let store = stream();
    for n in 1..=3 {
        export(&store, &[created(key(n), None), completed(key(n))]);
    }
    assert!(store.acknowledge_history(Cursor::new(1, 4, 1)).unwrap());
    assert_eq!(kinds(&store), [at("1.6.1", "instance")]);
    // A late answer to an earlier batch.
    assert!(store.acknowledge_history(Cursor::new(1, 2, 1)).unwrap());
    assert_eq!(store.history_stream_acked().unwrap(), Cursor::new(1, 4, 1));
    assert!(!store.acknowledge_history(Cursor::new(1, 7, 1)).unwrap());
    assert!(!store.acknowledge_history(Cursor::new(2, 1, 1)).unwrap());
    assert_eq!(kinds(&store), [at("1.6.1", "instance")]);
}

/// S6: a Raft log starts at index 1, so without a higher epoch its records
/// would be before those the single node sent.
#[test]
fn a_single_node_that_grows_goes_on_in_a_higher_epoch() {
    let store = stream();
    for n in 1..=3 {
        export(&store, &[created(key(n), None), completed(key(n))]);
    }
    let single = store.history_stream_end().unwrap();
    export(
        &store,
        &[created(key(4), None), completed(key(4)), entry(2)],
    );
    let all = records(&store);
    assert_eq!(all[3].cursor, Cursor::new(2, 0, 1));
    assert_eq!(all[3].body, Body::Epoch { continues: single });
    assert_eq!(all[4].cursor, Cursor::new(2, 2, 1));
    assert!(all.windows(2).all(|w| w[0].cursor < w[1].cursor));
}

#[test]
fn an_epoch_only_rises() {
    let store = stream();
    export(&store, &[created(key(1), None), completed(key(1))]);
    assert!(!store.begin_history_epoch(1).unwrap());
    assert!(store.begin_history_epoch(5).unwrap());
    assert!(!store.begin_history_epoch(5).unwrap());
    export(&store, &[created(key(2), None), completed(key(2))]);
    assert_eq!(
        kinds(&store),
        [
            at("1.2.1", "instance"),
            at("5.0.1", "epoch"),
            at("5.4.1", "instance")
        ]
    );
}

/// S3: retention waits for the sink, however long it is away.
#[test]
fn retention_keeps_what_the_sink_does_not_have() {
    let store = stream();
    store.acknowledge_backfill(0, true).unwrap();
    for n in 1..=3 {
        export(&store, &[created(key(n), None), completed(key(n))]);
    }
    let prune = || store.prune_terminal_instances(1, 0).unwrap().count;
    assert_eq!(prune(), 0);
    store.acknowledge_history(Cursor::new(1, 2, 1)).unwrap();
    assert_eq!(prune(), 1);
    assert!(store.process_instance(key(1)).is_none());
    // A change after the end is unsent too.
    store.acknowledge_history(Cursor::new(1, 6, 1)).unwrap();
    export(&store, &[updated(key(2), 4)]);
    assert_eq!(prune(), 0);
    store.acknowledge_history(Cursor::new(1, 7, 1)).unwrap();
    assert_eq!(prune(), 1);
}

#[test]
fn history_from_before_the_stream_is_sent_page_by_page_and_kept_until_then() {
    let store = ReadStore::open(None).unwrap();
    for n in 1..=3 {
        export(&store, &[created(key(n), None), completed(key(n))]);
    }
    export(&store, &[created(key(4), None)]);
    store.open_history_stream(1, true).unwrap();
    let prune = || store.prune_terminal_instances(1, 0).unwrap().count;
    assert_eq!(prune(), 0);

    let (mut after, mut sent) = (super::BACKFILL_START, Vec::new());
    loop {
        let page = store.history_backfill(after, 1).unwrap();
        after = page.next;
        sent.extend(page.lines);
        if page.complete {
            break;
        }
        store.acknowledge_backfill(after, false).unwrap();
        if sent.len() == 1 {
            assert_eq!(prune(), 1, "only the first instance is sent");
        }
    }
    let keys: Vec<Key> = sent
        .iter()
        .map(|l| match Record::parse(l).unwrap().body {
            Body::Instance { key, .. } => key,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(keys, [key(1), key(2), key(3)]);
    store.acknowledge_backfill(after, true).unwrap();
    assert!(store.history_backfill_complete().unwrap());
    assert_eq!(prune(), 1);
}

#[test]
fn a_log_that_lost_events_goes_on_in_a_higher_epoch() {
    let store = stream();
    export(&store, &[created(key(1), None), completed(key(1))]);
    assert!(!store.history_log_ends_at(2).unwrap());
    assert!(store.history_log_ends_at(1).unwrap());
    assert_eq!(store.history_stream_end().unwrap(), Cursor::new(2, 0, 1));
    assert!(!store.history_log_ends_at(1).unwrap());
}

/// What was there before the stream has no records, so no record may seem to
/// continue a stream that ended before it.
#[test]
fn a_stream_begins_where_the_store_is() {
    let store = ReadStore::open(None).unwrap();
    export(&store, &[created(key(1), None), completed(key(1))]);
    store.open_history_stream(1, true).unwrap();
    let floor = Cursor::new(1, 2, u32::MAX);
    assert_eq!(store.history_stream_end().unwrap(), floor);
    assert_eq!(store.history_stream_acked().unwrap(), floor);
    assert!(!store.history_was_confirmed().unwrap());
    export(&store, &[created(key(2), None), completed(key(2))]);
    assert_eq!(kinds(&store), [at("1.4.1", "instance")]);
}

#[test]
fn a_store_that_rejoins_a_target_keeps_every_unsent_record() {
    let store = stream();
    for n in 1..=2 {
        export(
            &store,
            &[created(key(n), None), completed(key(n)), entry(n + 4)],
        );
    }
    let accepted = Cursor::new(7, 90, 1);
    store
        .rejoin_history_stream(accepted, 0, "other log")
        .unwrap();
    assert_eq!(
        kinds(&store),
        [
            at("8.0.1", "epoch"),
            at("8.0.2", "gap"),
            at("8.5.1", "instance"),
            at("8.6.1", "instance"),
        ]
    );
    assert_eq!(
        records(&store)[0].body,
        Body::Epoch {
            continues: accepted
        }
    );
    assert!(!store.history_backfill_complete().unwrap());
    // A later entry goes on in the epoch.
    export(
        &store,
        &[created(key(3), None), completed(key(3)), entry(7)],
    );
    assert_eq!(store.history_stream_end().unwrap(), Cursor::new(8, 7, 1));
}

#[test]
fn a_rejoin_starts_no_epoch_below_the_lowest() {
    let store = stream();
    let end = store
        .rejoin_history_stream(Cursor::new(3, 1, 1), 1 << 32, "promoted")
        .unwrap();
    assert_eq!(end, Cursor::new(1 << 32, 0, 2));
}

#[test]
fn a_follower_takes_over_the_epoch_and_drops_only_what_the_target_has() {
    let store = stream();
    for n in 1..=3 {
        export(
            &store,
            &[created(key(n), None), completed(key(n)), entry(n + 4)],
        );
    }
    assert!(store.follow_history_epoch(Cursor::new(2, 5, 1)).unwrap());
    assert_eq!(
        kinds(&store),
        [at("2.6.1", "instance"), at("2.7.1", "instance")]
    );
    assert_eq!(store.history_stream_end().unwrap(), Cursor::new(2, 7, 1));
    assert!(!store.follow_history_epoch(Cursor::new(2, 6, 1)).unwrap());
}

/// S4 as a rule for every event there is and will be: a row of an ended
/// instance cannot go while an event is projected without the stream saying so,
/// whichever table it is in.
#[test]
fn no_event_can_remove_a_row_of_the_history_unseen() {
    use crate::store::PROCESS_INSTANCE_HISTORY_TABLES as TABLES;
    use crate::store::history::codec;
    let store = stream();
    export(&store, &[created(key(1), None), completed(key(1))]);
    let conn = store.conn.lock().unwrap();
    let armed = |op: &str, table: &str| {
        conn.prepare(
            "SELECT 1 FROM temp.sqlite_master WHERE type = 'trigger' AND tbl_name = ?1 \
             AND sql LIKE '%AFTER ' || ?2 || ' ON main.' || ?1 || '%'",
        )
        .unwrap()
        .exists([table, op])
        .unwrap()
    };
    for (table, _) in TABLES.iter().filter(|(t, _)| *t != codec::NOT_MOVED) {
        for op in ["INSERT", "UPDATE", "DELETE"] {
            assert!(armed(op, table), "{op} on {table} is not watched");
        }
    }
    // Every table with an instance column is history, or named here.
    let others: Vec<String> = conn
        .prepare(
            "SELECT m.name FROM main.sqlite_master m JOIN pragma_table_info(m.name) c \
             WHERE m.type = 'table' \
             AND c.name IN ('instance_key', 'process_instance_key') ORDER BY m.name",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let unknown: Vec<_> = others
        .iter()
        .filter(|t| !TABLES.iter().any(|(k, _)| k == *t))
        .collect();
    assert_eq!(unknown, KNOWN_OTHERS, "history, or only tracking?");
}

/// Tables that name an instance and are no history of it.
const KNOWN_OTHERS: &[&str] = &["join_last_take"];

/// S1: no event ended these, so nothing in the log has their position.
#[test]
fn what_the_orphan_sweep_ended_comes_after_what_was_sent() {
    let store = stream();
    store.acknowledge_backfill(i64::MAX, true).unwrap();
    export(&store, &[created(key(1), None), created(key(2), None)]);
    export(&store, &[completed(key(2))]);
    let sent = store.history_stream_end().unwrap();
    store.acknowledge_history(sent).unwrap();
    {
        let conn = store.conn.lock().unwrap();
        for mark in [1, -1] {
            conn.execute(
                "UPDATE process_instances SET state = 1, sweep_retired = ?1 \
                 WHERE key = ?2",
                [mark, key(1) as i64],
            )
            .unwrap();
        }
    }
    assert_eq!(kinds(&store), []);
    export(&store, &[created(key(3), None)]);
    assert_eq!(kinds(&store), [at("1.4.1", "instance")]);
    assert!(records(&store)[0].cursor > sent);
}
