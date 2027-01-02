//! What a target holds after it was sent a store's stream.

use rusqlite::types::Value as Sql;

use super::tests::{completed, correlated, created, deleted, entry, export, key, stream, updated};
use super::{
    BackfillSubmission, Body, Cursor, PartitionState, Record, Refusal, SqliteTarget, Submission,
    Writer, backfill, reserve, submit,
};
use crate::store::ReadStore;

const W: Writer = Writer { epoch: 1, term: 1 };

fn target() -> SqliteTarget {
    let t = SqliteTarget::open(None).unwrap();
    reserve(&t, 1, W).unwrap();
    t
}

fn batch(store: &ReadStore, from: Cursor, max: usize) -> Option<Submission> {
    store
        .history_outbox(from, max)
        .unwrap()
        .map(|b| Submission {
            partition: 1,
            writer: W,
            from: b.from,
            through: b.through,
            lines: b.lines,
        })
}

/// Sends everything, as small batches, each twice: a resend changes nothing.
fn send(store: &ReadStore, t: &SqliteTarget) -> PartitionState {
    let mut state = reserve(t, 1, W).unwrap();
    while let Some(b) = batch(store, state.accepted, 1) {
        state = submit(t, &b).unwrap();
        assert_eq!(submit(t, &b).unwrap(), state);
    }
    store.acknowledge_history(state.acked).unwrap();
    state
}

fn page(store: &ReadStore, state: &PartitionState, max: usize) -> BackfillSubmission {
    let p = store.history_backfill(state.backfilled, max).unwrap();
    BackfillSubmission {
        partition: 1,
        writer: W,
        after: state.backfilled,
        as_of: p.as_of,
        next: p.next,
        complete: p.complete,
        lines: p.lines,
    }
}

fn rows(t: &SqliteTarget, sql: &str) -> Vec<Vec<Sql>> {
    t.read(|c| {
        let mut s = c.prepare(sql)?;
        let n = s.column_count();
        s.query_map([], |r| (0..n).map(|i| r.get(i)).collect())?
            .collect()
    })
    .unwrap()
}

fn instances(t: &SqliteTarget) -> Vec<i64> {
    rows(t, "SELECT key FROM process_instances ORDER BY key")
        .into_iter()
        .map(|r| match r[0] {
            Sql::Integer(v) => v,
            _ => panic!("not a key"),
        })
        .collect()
}

fn value_of_a(t: &SqliteTarget) -> String {
    format!(
        "{:?}",
        rows(t, "SELECT value FROM variables WHERE name = 'a'")
    )
}

#[test]
fn the_target_has_what_the_stream_says_and_a_resend_changes_nothing() {
    let (store, t) = (stream(), target());
    export(&store, &[created(key(1), None), completed(key(1))]);
    export(&store, &[updated(key(1), 9), created(key(2), None)]);
    let state = send(&store, &t);
    assert_eq!(state.accepted.to_string(), "1.3.1");
    assert_eq!(state.acked, state.accepted);
    assert_eq!(instances(&t), [key(1) as i64]);
    assert!(value_of_a(&t).contains('9'), "{}", value_of_a(&t));
    assert_eq!((state.gaps, state.orphan_patches), (0, 0));
}

#[test]
fn a_deletion_reaches_the_whole_tree_before_and_after_local_expiry() {
    for expired in [false, true] {
        let (store, t) = (stream(), target());
        export(
            &store,
            &[
                created(key(1), None),
                created(key(2), Some(key(1))),
                completed(key(2)),
                completed(key(1)),
                created(key(3), None),
                completed(key(3)),
            ],
        );
        let state = send(&store, &t);
        assert_eq!(instances(&t).len(), 3);
        if expired {
            store.acknowledge_backfill(i64::MAX, true).unwrap();
            let gone = store.prune_terminal_instances(1, 0).unwrap();
            assert_eq!(gone.count, 2);
        }
        export(&store, &[deleted(key(1))]);
        assert!(send(&store, &t).accepted > state.accepted);
        assert_eq!(instances(&t), [key(3) as i64], "expired: {expired}");
        assert_eq!(rows(&t, "SELECT * FROM variables").len(), 1);
    }
}

#[test]
fn a_late_correlation_restores_nothing_of_a_deleted_instance() {
    let (store, t) = (stream(), target());
    export(&store, &correlated());
    send(&store, &t);
    let all = "SELECT * FROM correlated_message_subscriptions";
    assert_eq!(rows(&t, all).len(), 1);

    // The same, but the instance's partition deletes it first.
    let other = target();
    let foreign = rows(&t, "SELECT instance FROM target_loose");
    let Sql::Integer(instance) = foreign[0][0] else {
        panic!("not a key");
    };
    reserve(&other, 2, W).unwrap();
    let delete = Record {
        v: super::RECORD_VERSION,
        partition: 2,
        cursor: Cursor::new(1, 1, 1),
        body: Body::Delete {
            key: instance as u64,
            descendants: Vec::new(),
        },
    };
    let gone = Submission {
        partition: 2,
        writer: W,
        from: Cursor::START,
        through: delete.cursor,
        lines: vec![delete.to_line().unwrap()],
    };
    submit(&other, &gone).unwrap();
    send(&store, &other);
    assert!(rows(&other, all).is_empty());
    // And afterwards: the deletion takes the row another partition sent.
    reserve(&t, 2, W).unwrap();
    submit(&t, &gone).unwrap();
    assert!(rows(&t, all).is_empty());
}

#[test]
fn a_deposed_leader_can_write_nothing() {
    let (store, t) = (stream(), target());
    export(&store, &[created(key(1), None), completed(key(1))]);
    let old = batch(&store, Cursor::START, 1).unwrap();
    let new = Writer { epoch: 1, term: 2 };
    reserve(&t, 1, new).unwrap();
    assert_eq!(submit(&t, &old), Err(Refusal::Fenced { writer: new }));
    assert_eq!(reserve(&t, 1, W), Err(Refusal::Fenced { writer: new }));
    let p = page(&store, &PartitionState::default(), usize::MAX);
    assert_eq!(backfill(&t, &p), Err(Refusal::Fenced { writer: new }));
    assert!(instances(&t).is_empty());
    // A higher lineage wins over any term.
    reserve(&t, 1, Writer { epoch: 2, term: 1 }).unwrap();
    assert!(matches!(reserve(&t, 1, new), Err(Refusal::Fenced { .. })));
}

#[test]
fn a_hole_is_refused_and_a_record_it_cannot_store_stops_the_stream() {
    let (store, t) = (stream(), target());
    export(&store, &[created(key(1), None), completed(key(1))]);
    export(&store, &[updated(key(1), 9)]);
    let second = batch(&store, Cursor::new(1, 2, 1), 1).unwrap();
    assert!(matches!(
        submit(&t, &second),
        Err(Refusal::OutOfOrder { state }) if state.accepted == Cursor::START
    ));
    let mut bad = batch(&store, Cursor::START, usize::MAX).unwrap();
    bad.lines[1] = bad.lines[1].replace("\"variables\"", "\"from_a_newer_release\"");
    let refusal = submit(&t, &bad).unwrap_err();
    assert!(
        matches!(&refusal, Refusal::Rejected { reason, .. } if reason.contains("from_a_newer")),
        "{refusal}"
    );
    // Nothing of the batch is there, and the good one still goes in.
    assert!(instances(&t).is_empty());
    send(&store, &t);
    assert_eq!(instances(&t).len(), 1);
}

#[test]
fn a_backfill_goes_on_where_it_stopped_and_brings_nothing_deleted_back() {
    let store = ReadStore::open(None).unwrap();
    for n in 1..=3 {
        export(&store, &[created(key(n), None), completed(key(n))]);
    }
    store.open_history_stream(1, true).unwrap();
    let t = target();
    let mut state = send(&store, &t);
    let stale = page(&store, &state, usize::MAX);
    state = backfill(&t, &page(&store, &state, 1)).unwrap();
    assert_eq!(instances(&t), [key(1) as i64]);
    assert!(!state.backfill_complete);

    export(&store, &[deleted(key(2))]);
    send(&store, &t);
    assert!(matches!(
        backfill(&t, &stale),
        Err(Refusal::OutOfOrder { .. })
    ));
    let mut state = reserve(&t, 1, W).unwrap();
    while !state.backfill_complete {
        state = backfill(&t, &page(&store, &state, 1)).unwrap();
    }
    assert_eq!(instances(&t), [key(1) as i64, key(3) as i64]);
}

#[test]
fn what_a_lost_part_of_the_log_sent_is_taken_back() {
    let (store, t) = (stream(), target());
    export(&store, &[created(key(1), None), completed(key(1))]);
    export(&store, &[created(key(2), None), completed(key(2))]);
    send(&store, &t);
    assert_eq!(instances(&t).len(), 2);
    assert!(store.history_log_ends_at(2).unwrap());
    let state = send(&store, &t);
    assert_eq!(instances(&t), [key(1) as i64]);
    assert!(
        !state.backfill_complete,
        "what was taken back is sent again"
    );
}

#[test]
fn a_store_that_grew_goes_on_in_the_same_target() {
    let (store, t) = (stream(), target());
    export(&store, &[created(key(1), None), completed(key(1))]);
    send(&store, &t);
    export(
        &store,
        &[created(key(2), None), completed(key(2)), entry(1)],
    );
    let state = send(&store, &t);
    assert_eq!(state.accepted.epoch, 2);
    assert_eq!(state.gaps, 0);
    assert_eq!(instances(&t), [key(1) as i64, key(2) as i64]);
}

/// The stream of a store that had history begins behind it, and a cluster's
/// first entry then starts an epoch. To a new target that is no gap: the
/// backfill brings it all.
#[test]
fn an_epoch_after_history_from_before_the_stream_is_no_gap_to_a_new_target() {
    let t = target();
    let writer = Writer { epoch: 2, term: 1 };
    reserve(&t, 0, writer).unwrap();
    let through = Cursor::new(2, 0, 1);
    let continues = Cursor::new(1, 9, u32::MAX);
    let epoch = |continues| Submission {
        partition: 0,
        writer,
        from: Cursor::START,
        through,
        lines: vec![
            Record::new(0, through, Body::Epoch { continues })
                .to_line()
                .unwrap(),
        ],
    };
    let state = submit(&t, &epoch(continues)).unwrap();
    assert_eq!((state.gaps, state.backfill_complete), (0, false));
}

#[test]
fn a_gap_is_counted_and_starts_the_backfill_again() {
    let t = target();
    let gap = Record {
        v: super::RECORD_VERSION,
        partition: 1,
        cursor: Cursor::new(1, 9, 1),
        body: Body::Gap {
            from: Cursor::START,
            reason: "the disk is full".to_string(),
        },
    };
    let state = submit(
        &t,
        &Submission {
            partition: 1,
            writer: W,
            from: Cursor::START,
            through: gap.cursor,
            lines: vec![gap.to_line().unwrap()],
        },
    )
    .unwrap();
    assert_eq!((state.gaps, state.backfill_complete), (1, false));
}

#[test]
fn the_state_survives_a_restart() {
    let dir = std::env::temp_dir().join(format!("nano-target-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("history.sqlite");
    let store = stream();
    export(&store, &[created(key(1), None), completed(key(1))]);
    let before = {
        let t = SqliteTarget::open(Some(&path)).unwrap();
        send(&store, &t)
    };
    let t = SqliteTarget::open(Some(&path)).unwrap();
    assert_eq!(reserve(&t, 1, W).unwrap(), before);
    assert_eq!(instances(&t).len(), 1);
    drop(t);
    std::fs::remove_dir_all(&dir).unwrap();
}
