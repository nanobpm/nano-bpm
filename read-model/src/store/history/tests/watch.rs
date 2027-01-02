//! The release finds every change made while a batch was copied, without
//! reading the batch again (#4975).

use rusqlite::Connection;

use super::*;
use crate::store::PROCESS_INSTANCE_HISTORY_TABLES;
use crate::store::history::Unit;
use crate::store::history::split::{WORK, read_hot};
use crate::store::history::watch::Watch;

const UNIT: UnitId = UnitId::Instance(1);

fn copy(conn: &Connection) -> (Unit, codec::RowIds) {
    read_hot(conn, UNIT).unwrap().unwrap()
}

/// The columns of `table`, and whether each holds numbers.
fn columns(conn: &Connection, table: &str) -> Vec<(String, bool)> {
    conn.prepare(&format!("PRAGMA main.table_info({table})"))
        .unwrap()
        .query_map([], |r| {
            Ok((r.get(1)?, r.get::<_, String>(2)?.contains("INT")))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A statement that gives `instance` a row in `table`, with values from `seed`.
fn insert(conn: &Connection, table: &str, key: &str, instance: i64, seed: i64) -> String {
    let columns = columns(conn, table);
    let names: Vec<&str> = columns.iter().map(|(c, _)| c.as_str()).collect();
    let values: Vec<String> = columns
        .iter()
        .map(|(c, number)| match (c == key, number) {
            (true, _) => instance.to_string(),
            (_, true) => seed.to_string(),
            _ => format!("'v{seed}'"),
        })
        .collect();
    format!(
        "INSERT OR REPLACE INTO main.{table} ({}) VALUES ({})",
        names.join(", "),
        values.join(", ")
    )
}

/// What the release decides about the unit after `sql`, and what a comparison of
/// all its rows says. Leaves the store as it was.
fn decide(conn: &mut Connection, limit: usize, sql: &str) -> (bool, bool) {
    let watch = Watch::start_limited(conn, limit).unwrap();
    let (unit, ids) = copy(conn);
    conn.execute_batch("BEGIN").unwrap();
    conn.execute_batch(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let same = read_hot(conn, UNIT)
        .unwrap()
        .is_some_and(|(now, _)| now == unit);
    let seen = watch.finish(conn).unwrap();
    let released =
        seen.unchanged(conn, &unit, &ids).unwrap() && seen.delete(conn, UNIT, &ids).unwrap();
    if released {
        assert!(read_hot(conn, UNIT).unwrap().is_none(), "{sql}");
    }
    conn.execute_batch("ROLLBACK").unwrap();
    (released, same)
}

/// Every table, every column and every kind of write. A new table or column is
/// covered without a change here.
#[test]
fn a_release_finds_every_write_a_full_comparison_finds() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    let mut conn = rig.store().conn.lock().unwrap();
    let tables: Vec<(&str, &str)> = PROCESS_INSTANCE_HISTORY_TABLES
        .iter()
        .copied()
        .filter(|(t, _)| *t != codec::NOT_MOVED)
        .collect();
    let mut writes = Vec::new();
    // First with the rows of two small instances, then with one in every table.
    for full in [false, true] {
        for (i, (table, key)) in tables.iter().enumerate() {
            let seed = 1_000 * (i as i64 + 1);
            let instances = *table == "process_instances";
            if full && !instances {
                for instance in [1, 2] {
                    let row = insert(&conn, table, key, instance, seed + instance);
                    conn.execute_batch(&row).unwrap();
                }
            }
            for (column, number) in columns(&conn, table) {
                let to = if number {
                    format!("COALESCE({column}, 0) + 500")
                } else {
                    format!("COALESCE({column}, '') || 'x'")
                };
                writes.push(format!(
                    "UPDATE main.{table} SET {column} = {to} WHERE {key} = 1"
                ));
            }
            writes.push(format!("DELETE FROM main.{table} WHERE {key} = 1"));
            // SQLite says nothing to the hook about these rows.
            writes.push(format!("DELETE FROM main.{table}"));
            // Written, and still what was copied.
            writes.push(format!("UPDATE main.{table} SET {key} = {key}"));
            if !instances {
                writes.push(insert(&conn, table, key, 1, seed + 7));
                // Takes the place of a row that was copied.
                writes.push(insert(&conn, table, key, 2, seed + 1));
                writes.push(format!("UPDATE main.{table} SET {key} = 1 WHERE {key} = 2"));
            }
        }
        writes.extend(
            [
                "SELECT 1",
                "UPDATE split_instances SET revision = revision + 1 WHERE key = 1",
                "UPDATE split_instances SET created = created + 1 WHERE key = 1",
                "DELETE FROM split_instances",
                "INSERT INTO split_ancestors VALUES (1, 2)",
                "UPDATE split_control SET v = v + 1 WHERE k = 'epoch'",
            ]
            .map(str::to_string),
        );
        let (mut same, mut changed) = (0, 0);
        for sql in writes.drain(..) {
            for limit in [1_000, 0] {
                let (released, unchanged) = decide(&mut conn, limit, &sql);
                assert_eq!(released, unchanged, "full={full} limit={limit}: {sql}");
                *(if unchanged { &mut same } else { &mut changed }) += 1;
            }
        }
        assert!(same > 10 && changed > 50, "same={same} changed={changed}");
    }
}

/// Runs `sql` while instance 1 is copied, on the store's connection or another.
fn write_during_copy(rig: &Rig, other: bool, sql: &'static str) {
    let store = Arc::downgrade(rig.store());
    let path = rig.path();
    let mut done = false;
    rig.on_step(move |name| {
        if name == "copy synced, hot still owns" && !std::mem::replace(&mut done, true) {
            if other {
                Connection::open(&path).unwrap().execute_batch(sql).unwrap();
            } else {
                let store = store.upgrade().unwrap();
                store.conn.lock().unwrap().execute_batch(sql).unwrap();
            }
        }
    });
}

/// A refused batch leaves the hot store whole, also when the release had begun
/// to delete, and the next one takes the change along.
#[test]
fn a_batch_that_changed_is_refused_whole() {
    let statements = [
        "UPDATE variables SET value = '7' WHERE instance_key = 2",
        "INSERT INTO variables SELECT * FROM variables WHERE 0; \
         UPDATE OR REPLACE variables SET instance_key = 2 WHERE instance_key = 9",
        "DELETE FROM variables",
    ];
    for other in [false, true] {
        for sql in statements {
            let mut rig = Rig::new();
            run(&mut rig, 1..=2);
            rig.push([created(9, None)]);
            write_during_copy(&rig, other, sql);
            let done = rig.store().move_completed().unwrap();
            assert!(done.refused, "other={other}: {sql}");
            assert_eq!(rig.query("SELECT COUNT(*) FROM process_instances"), 3);
            let changed = (rig.var(1), rig.var(2));
            rig.drain();
            let places = rig.places();
            assert_eq!((places[&1], places[&2]), (Place::History, Place::History));
            assert_eq!((rig.var(1), rig.var(2)), changed, "other={other}: {sql}");
        }
    }
}

/// A write to other instances refuses nothing and makes no unit be read again.
/// One of another connection does not say what it wrote, so each is compared.
#[test]
fn a_batch_is_read_once() {
    for (other, reads) in [(false, 1), (true, 2)] {
        const UNITS: u64 = 20;
        let mut rig = Rig::new();
        run(&mut rig, 1..=UNITS);
        rig.push([created(99, None)]);
        let sql = "UPDATE variables SET value = '7' WHERE instance_key = 99";
        write_during_copy(&rig, other, sql);
        WORK.take();
        assert_eq!(rig.store().move_completed().unwrap().moved as u64, UNITS);
        let read = WORK.take()["unit read from hot"] as u64;
        assert_eq!(read, reads * UNITS, "other={other}");
    }
}

/// A connection has one update hook, and the capture worker sets one too.
#[test]
fn a_split_store_has_no_capture_worker() {
    let rig = Rig::new();
    let worker = rig.store().start_capture_worker(Box::new(|_| {})).unwrap();
    assert!(worker.is_none());
}

/// Counts the steps SQLite takes on `conn` from now on. Each visited row is at
/// least one. Without those of a check that only debug builds make.
fn count_steps(conn: &mut Connection) -> Arc<AtomicU64> {
    let steps = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&steps);
    conn.progress_handler(
        1,
        Some(move || {
            if !hot::IN_DEBUG_CHECK.get() {
                seen.fetch_add(1, Ordering::Relaxed);
            }
            false
        }),
    )
    .unwrap();
    steps
}

/// The work for a batch does not depend on how much waits behind it, on either
/// connection, so the rate does not fall as the hot store grows.
#[test]
fn the_work_per_moved_instance_does_not_grow_with_the_backlog() {
    const BATCH: u64 = 20;
    let work = |backlog: u64| {
        let mut rig = Rig::with(SplitConfig {
            batch_units: BATCH as usize,
            ..SplitConfig::default()
        });
        rig.log = (1..=backlog)
            .flat_map(|k| [created(k, None), completed(k)])
            .collect();
        rig.catch_up();
        // The first batch makes the file and the mover's connection.
        assert_eq!(rig.store().move_completed().unwrap().moved as u64, BATCH);
        let split = rig.store().split.as_ref().unwrap();
        let locked = count_steps(&mut rig.store().conn.lock().unwrap());
        let beside = count_steps(split.reader.lock().unwrap().as_mut().unwrap());
        assert_eq!(rig.store().move_completed().unwrap().moved as u64, BATCH);
        assert_eq!(
            rig.store().split_backlog().unwrap(),
            Some(backlog - 2 * BATCH)
        );
        [locked, beside].map(|s| s.load(Ordering::Relaxed) / BATCH)
    };
    let (small, large) = (work(3 * BATCH), work(60 * BATCH));
    for (small, large) in small.into_iter().zip(large) {
        assert!(small > 0);
        assert!(large <= small + small / 10, "{small} -> {large}");
    }
}
