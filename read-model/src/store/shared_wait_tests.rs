//! #4392: a search must not wait for work it does not depend on. Before this,
//! every read outside the query layer locked the writer connection, so one
//! whole-table scan (or a prune) stalled every other search until it ended.

use std::sync::{Arc, mpsc};
use std::time::Duration;

use super::{PushdownTable, ReadStore, RowPushdown, VariablePushdown};

/// Only bounds how long a FAILING run blocks; a passing one never waits.
const HANG: Duration = Duration::from_secs(10);

struct TempStore {
    store: Arc<ReadStore>,
    dir: std::path::PathBuf,
}

impl Drop for TempStore {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn file_store(tag: &str) -> TempStore {
    let dir = std::env::temp_dir().join(format!("nanobpmn-4392-{}-{tag}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap());
    store
        .conn
        .lock()
        .unwrap()
        .execute_batch(
            "INSERT INTO element_instances (element_instance_key, instance_key, element_id, \
             element_type, state, process_definition_id, \
             process_definition_key, start_date_ms) \
             VALUES (7, 1, 'task', 'SERVICE_TASK', 0, 'p', '1', 1); \
             INSERT INTO variables (key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key) \
             VALUES (8, 1, 1, 'x', '1', 'p', '1');",
        )
        .unwrap();
    TempStore { store, dir }
}

/// The indexed reads behind the routes that stalled in production.
fn indexed_searches(store: &ReadStore) {
    assert!(store.element_instance(7).is_some());
    let one = RowPushdown {
        instance_keys: Some(vec![1]),
        ..RowPushdown::default()
    };
    assert_eq!(store.element_instances_matching(&one).len(), 1);
    assert_eq!(store.jobs_matching(&one).len(), 0);
    let vars = VariablePushdown {
        instance_keys: Some(vec![1]),
        ..VariablePushdown::default()
    };
    assert_eq!(store.variables_matching(&vars).len(), 1);
    assert_eq!(store.process_definitions().len(), 0);
    assert_eq!(store.open_jobs(Some(1)).len(), 0);
    assert_eq!(store.event_waits_counted(Some(1)).1, 0);
    assert!(store.try_agent_instance(1).unwrap().is_none());
    assert!(store.try_process_instance(1).unwrap().is_none());
    assert_eq!(store.instance_count_nonblocking(), 0);
}

/// Runs the indexed searches on another thread while the caller's holder is
/// busy; `false` if they did not finish.
fn finish_meanwhile(store: &Arc<ReadStore>) -> bool {
    let (tx, rx) = mpsc::channel();
    let store = Arc::clone(store);
    std::thread::spawn(move || {
        indexed_searches(&store);
        let _ = tx.send(());
    });
    rx.recv_timeout(HANG).is_ok()
}

#[test]
fn indexed_searches_complete_while_the_shared_connection_is_held() {
    let t = file_store("conn");
    let held = t.store.conn.lock().unwrap();
    let finished = finish_meanwhile(&t.store);
    drop(held);
    assert!(finished, "an indexed search queued behind `conn`");
}

/// Unfiltered scans hold every scan connection, and more are queued.
#[test]
fn indexed_searches_complete_while_whole_table_scans_are_busy() {
    let t = file_store("scan");
    let held: Vec<_> = (0..crate::query::conn::SCAN_POOL_SIZE)
        .map(|_| t.store.scan_conn())
        .collect();
    let (tx, rx) = mpsc::channel();
    let queued = Arc::clone(&t.store);
    std::thread::spawn(move || {
        let rows = queued.element_instances_matching(&RowPushdown::default());
        let _ = tx.send(rows.len());
    });
    let finished = finish_meanwhile(&t.store);
    // The scan is the reader that waits, and it runs once a peer ends.
    assert!(rx.try_recv().is_err(), "an unfiltered read left its pool");
    drop(held);
    assert!(finished, "an indexed search queued behind a scan");
    assert_eq!(rx.recv_timeout(HANG).unwrap(), 1);
}

#[test]
fn only_a_pushed_down_key_set_makes_a_read_selective() {
    let keys = |n: u64| RowPushdown {
        keys: Some((0..n).collect()),
        ..RowPushdown::default()
    };
    assert!(keys(1).is_selective());
    // Too large to push down: the statement has no predicate.
    let n = super::PUSHDOWN_MAX_IN as u64 + 1;
    assert!(!keys(n).is_selective());
    let (sql, _) = keys(n).select_sql(PushdownTable::ElementInstances);
    assert!(!sql.contains("WHERE"), "{sql}");
    assert!(!RowPushdown::default().is_selective());
}

/// The production shape, measured: a real unfiltered element-instance read over
/// a million rows, and how long a point read takes meanwhile. Run with
/// `cargo test --release --all-features --lib real_scan -- --ignored --nocapture`.
#[test]
#[ignore = "seeds a million rows; a measurement, not a guard"]
fn a_real_scan_does_not_delay_an_indexed_read() {
    let t = file_store("real");
    t.store
        .conn
        .lock()
        .unwrap()
        .execute_batch(
            "WITH RECURSIVE n(k) AS (SELECT 100 UNION ALL SELECT k + 1 FROM n WHERE k < 1000100) \
             INSERT INTO element_instances (element_instance_key, instance_key, element_id, \
             element_type, state, process_definition_id, process_definition_key, start_date_ms) \
             SELECT k, k / 10, 'task', 'SERVICE_TASK', 1, 'p', '1', k FROM n;",
        )
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let store = Arc::clone(&t.store);
    let scan = std::thread::spawn(move || {
        tx.send(()).unwrap();
        let started = std::time::Instant::now();
        let rows = store.element_instances_matching(&RowPushdown::default());
        (rows.len(), started.elapsed())
    });
    rx.recv().unwrap();
    let mut worst = Duration::ZERO;
    let mut reads = 0;
    while !scan.is_finished() {
        let started = std::time::Instant::now();
        assert!(t.store.element_instance(7).is_some());
        worst = worst.max(started.elapsed());
        reads += 1;
    }
    let (rows, took) = scan.join().unwrap();
    println!("scan: {rows} rows in {took:?}; {reads} point reads meanwhile, slowest {worst:?}");
    assert!(worst < took / 2, "a point read waited for the scan");
}
