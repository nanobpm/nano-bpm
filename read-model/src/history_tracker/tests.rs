#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code; the production deny-unwrap gate applies to the library"
)]

use std::time::{Duration, Instant};

use super::*;
use crate::digest::{HistoryComparison, digest_file, schema_info};

const WAL_BUDGET: u64 = 1 << 30;

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nano-history-tracker-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    /// A store of `n` ended instances with one job each.
    fn store(&self, name: &str, n: i64) -> Arc<ReadStore> {
        let store = Arc::new(ReadStore::open(Some(&self.0.join(name))).unwrap());
        sql(&store, "BEGIN");
        for i in 1..=n {
            sql(&store, &instance(i, 1));
            sql(&store, &job(1_000_000 + i, i, 3));
        }
        sql(&store, "COMMIT");
        store
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `text` on the connection the projection writes through.
fn sql(store: &ReadStore, text: &str) {
    store.conn.lock().unwrap().execute_batch(text).unwrap();
}

fn instance(key: i64, state: i64) -> String {
    format!(
        "INSERT OR REPLACE INTO process_instances (key, process_id, process_definition_id, \
         process_definition_key, version, state, start_date_ms, has_incident, tags, end_date_ms) \
         VALUES ({key}, 'p', 'p', '9000', 1, {state}, {key}, 0, '[]', 2000);"
    )
}

fn job(key: i64, instance: i64, retries: i64) -> String {
    format!(
        "INSERT OR REPLACE INTO jobs (key, instance_key, element_instance_key, element_id, \
         job_type, state, retries, process_definition_id, process_definition_key, created_at_ms) \
         VALUES ({key}, {instance}, 7, 't', 'work', 2, {retries}, 'p', '9000', 1000);"
    )
}

fn plan(store: &ReadStore) -> DigestPlan {
    let schema = live_schema(schema_info(&store.conn.lock().unwrap()).unwrap());
    live_plan(&schema, &schema).unwrap()
}

fn track(store: &Arc<ReadStore>, excluded: &[i64]) -> HistoryTracker {
    let hold = HistoryHold::take(Arc::clone(store));
    let excluded = excluded.iter().copied().collect();
    HistoryTracker::start(hold, plan(store), excluded, WAL_BUDGET).unwrap()
}

fn wait(tracker: &HistoryTracker) {
    let started = Instant::now();
    while !tracker.ready().unwrap() {
        assert!(started.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn full(store: &ReadStore) -> HistoryDigest {
    digest_file(store.path().unwrap(), &plan(store)).unwrap()
}

/// The totals stay equal to a full digest through every kind of write,
/// a replaced row, a moved cold job and a rolled-back batch included.
#[test]
fn the_totals_follow_every_write() {
    let dir = Dir::new("follow");
    let store = dir.store("a.sqlite", 50);
    let tracker = track(&store, &[]);
    // Also changes made while the scan reads.
    let steps = [
        instance(51, 0),
        job(1_000_051, 51, 3),
        // The same key again: the old row is replaced.
        job(1_000_051, 51, 2),
        instance(3, 2),
        "UPDATE jobs SET retries = retries + 1 WHERE key < 1000010;".into(),
        "UPDATE process_instances SET key = 900 WHERE key = 9;".into(),
        "DELETE FROM jobs WHERE key = 1000020;".into(),
        format!("BEGIN; {} DELETE FROM jobs; ROLLBACK;", instance(77, 1)),
        format!("SAVEPOINT s; {} ROLLBACK TO s; RELEASE s;", instance(78, 1)),
        "INSERT INTO jobs_cold SELECT * FROM jobs WHERE key < 1000030; \
         DELETE FROM jobs WHERE key < 1000030;"
            .into(),
        "UPDATE meta SET v = 99 WHERE k = 'exported_position';".into(),
        "DELETE FROM jobs;".into(),
        job(1_000_090, 3, 1),
    ];
    for step in &steps {
        sql(&store, step);
    }
    wait(&tracker);
    assert_eq!(tracker.totals().unwrap(), full(&store));
    for step in &steps {
        sql(&store, step);
        assert_eq!(tracker.totals().unwrap(), full(&store), "{step}");
    }
}

/// #4554 review: two nodes that upgraded the same history at different cursors
/// stamped it with different positions, which is no difference in history. A
/// base copy, which has the very same rows, is still compared in full.
#[test]
fn nodes_upgraded_at_different_cursors_have_the_same_history() {
    let dir = Dir::new("staggered");
    let upgraded_at = |name: &str, cursor: i64| {
        let store = dir.store(name, 1);
        sql(
            &store,
            &format!(
                "INSERT INTO sequence_flows_taken (instance_key, source_element_id, \
                 target_element_id, process_definition_id) VALUES (1, 'a', 'b', 'p'); \
                 INSERT INTO sequence_flow_ids_taken (instance_key, flow_id, \
                 process_definition_id) VALUES (1, 'f', 'p'); \
                 INSERT INTO decision_instances (eval_instance_key, decision_evaluation_key, idx, \
                 decision_id, decision_key, decision_name, decision_type, version, \
                 decision_requirements_id, decision_requirements_key, root_decision_key, \
                 instance_key, element_instance_key, state, evaluation_date_ms, result_json, \
                 inputs_json, rules_json, tenant_id, decision_instance_key) \
                 VALUES ('5-1', 5, 1, 'd', 6, 'D', 'DECISION_TABLE', 1, 'r', 7, 6, 1, 8, \
                 'EVALUATED', 1000, '1', '[]', '[]', '<default>', {cursor}); \
                 INSERT OR REPLACE INTO meta (k, v) VALUES ('exported_position', {cursor}); \
                 UPDATE meta SET v = 39 WHERE k = 'schema_version';"
            ),
        );
        drop(store);
        // The upgrade runs when the older store opens.
        let store = Arc::new(ReadStore::open(Some(&dir.0.join(name))).unwrap());
        sql(
            &store,
            "UPDATE meta SET v = 20 WHERE k = 'exported_position';",
        );
        store
    };
    let (a, b) = (upgraded_at("a.sqlite", 10), upgraded_at("b.sqlite", 20));
    let stamped = |store: &ReadStore| {
        let schema = schema_info(&store.conn.lock().unwrap()).unwrap();
        digest_file(store.path().unwrap(), &DigestPlan::full(&schema)).unwrap()
    };
    let differing = |a: HistoryDigest, b: HistoryDigest| -> Vec<String> {
        assert_eq!(a.tables.len(), b.tables.len());
        a.tables
            .into_iter()
            .zip(b.tables)
            .filter(|(a, b)| a != b)
            .map(|(a, _)| a.table)
            .collect()
    };
    assert_eq!(
        differing(stamped(&a), stamped(&b)),
        [
            "decision_instances",
            "sequence_flow_ids_taken",
            "sequence_flows_taken"
        ]
    );
    assert_eq!(differing(full(&a), full(&b)), Vec::<String>::new());
    // The rest of the rows is still compared.
    sql(
        &b,
        "UPDATE sequence_flows_taken SET process_definition_id = 'q';",
    );
    assert_eq!(differing(full(&a), full(&b)), ["sequence_flows_taken"]);
}

/// #4692: each node fills in a correlation's process at its own pace, so two
/// nodes at one position compare equal whatever they have filled in.
#[test]
fn the_process_of_a_correlation_is_not_compared() {
    let dir = Dir::new("attributed");
    let (a, b) = (dir.store("a.sqlite", 3), dir.store("b.sqlite", 3));
    for store in [&a, &b] {
        sql(
            store,
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
               instance_key, element_instance_key, element_id, message_name, correlation_key, \
               correlation_time_ms, partition_id) VALUES (1, 2, 3, 4, 'e', 'm', 'k', 0, 1)",
        );
    }
    let before = full(&a);
    assert_eq!(before, full(&b));
    sql(
        &b,
        "UPDATE correlated_message_subscriptions SET process_definition_id = 'p', \
         process_definition_key = 7, process_definition_version = 2",
    );
    assert_eq!(before, full(&b));
    // The rest of the row is still compared.
    sql(
        &b,
        "UPDATE correlated_message_subscriptions SET element_id = 'other'",
    );
    assert_ne!(before, full(&b));
}

/// #4692 review: a v61 release rolled back onto a v62 store has the columns
/// of a correlation's process, but fills in none and does not know they are
/// node-local. A fill on this node alone leaves both histories equal, by the
/// plan each release derives from the schemas they exchange.
#[test]
fn a_rolled_back_v61_peer_does_not_compare_the_process_of_a_correlation() {
    let dir = Dir::new("rolled-back-v61");
    let (old, new) = (dir.store("a.sqlite", 3), dir.store("b.sqlite", 3));
    let correlation = "INSERT INTO correlated_message_subscriptions (message_key, \
         subscription_key, instance_key, element_instance_key, element_id, message_name, \
         correlation_key, correlation_time_ms, partition_id) \
         VALUES (1, 2, 3, 4, 'e', 'm', 'k', 0, 1)";
    sql(&old, correlation);
    sql(&new, correlation);
    sql(
        &new,
        "UPDATE correlated_message_subscriptions SET process_definition_id = 'p', \
         process_definition_key = 7, process_definition_version = 2",
    );
    let schema = |store: &ReadStore| schema_info(&store.conn.lock().unwrap()).unwrap();
    let ours = live_schema(schema(&new));
    let digest = |store: &ReadStore, plan: &DigestPlan| {
        digest_file(store.path().unwrap(), plan).unwrap().tables
    };
    // It sends its file's schema as it is: rolled back, or never upgraded.
    let rolled_back = SchemaInfo {
        release_version: 61,
        ..schema(&old)
    };
    assert_eq!(rolled_back.version, 62);
    let mut never_upgraded = rolled_back.clone();
    never_upgraded.version = 61;
    let correlations = "correlated_message_subscriptions";
    for column in ["id", "key", "version"].map(|c| format!("process_definition_{c}")) {
        let columns = never_upgraded.tables.get_mut(correlations).unwrap();
        assert!(columns.remove(&column));
    }
    let definitions = never_upgraded
        .tables
        .get_mut("message_correlation_definitions")
        .unwrap();
    assert!(definitions.remove("event_position"));
    for peer in [&rolled_back, &never_upgraded] {
        for plan in [live_plan(peer, &ours), live_plan(&ours, peer)] {
            let plan = plan.expect("comparable");
            assert!(plan.tables[correlations].contains("element_id"));
            assert_eq!(digest(&new, &plan), digest(&old, &plan));
        }
    }
}

/// #4554 review: each node derives the plan with its own release, and a
/// table's digest covers its column names. So a v61 node must leave out only
/// what a v60 peer leaves out, or no go-live between the two succeeds.
#[test]
fn a_peer_from_before_the_flow_positions_compares_the_same_columns() {
    let dir = Dir::new("mixed");
    let (old, new) = (dir.store("a.sqlite", 3), dir.store("b.sqlite", 3));
    sql(
        &old,
        "ALTER TABLE sequence_flows_taken DROP COLUMN event_position; \
         ALTER TABLE sequence_flows_taken DROP COLUMN origin_position; \
         ALTER TABLE sequence_flow_ids_taken DROP COLUMN event_position; \
         ALTER TABLE sequence_flow_ids_taken DROP COLUMN origin_position; \
         UPDATE meta SET v = 60 WHERE k = 'schema_version';",
    );
    let schema = |store: &ReadStore| schema_info(&store.conn.lock().unwrap()).unwrap();
    // The v60 release reports what it knows itself.
    let v60 = SchemaInfo {
        release_version: 60,
        ..schema(&old)
    };
    let v61 = schema(&new);
    // What the v60 release does: only the sweep's count is left out.
    let mut theirs = DigestPlan::between(&v60, &v61).unwrap();
    let instances = theirs.tables.get_mut("process_instances").unwrap();
    assert!(instances.remove("sweep_retired"));
    let digest = |store: &ReadStore, plan: &DigestPlan| {
        digest_file(store.path().unwrap(), plan).unwrap().tables
    };
    for ours in [live_plan(&v60, &v61), live_plan(&v61, &v60)] {
        let ours = ours.unwrap();
        assert_eq!(ours.tables, theirs.tables);
        assert_eq!(digest(&new, &ours), digest(&old, &theirs));
    }
}

/// #5137: a node upgraded to v61 and then rolled back to a v60 release keeps
/// the stored version 61 and its v61 columns, but its release still compares
/// them. The v61 peer must too, or equal, empty histories differ.
#[test]
fn a_rolled_back_peer_on_a_v61_store_compares_the_same_columns() {
    let dir = Dir::new("rolled-back");
    let (old, new) = (dir.store("a.sqlite", 3), dir.store("b.sqlite", 3));
    let schema = |store: &ReadStore| schema_info(&store.conn.lock().unwrap()).unwrap();
    // The rolled-back reader opened a store of this release: its stored
    // version, its columns.
    let rolled_back = SchemaInfo {
        release_version: 60,
        ..schema(&old)
    };
    assert_eq!(rolled_back.version, crate::store::SCHEMA_VERSION);
    let v61 = schema(&new);
    // What the v60 release does: only the sweep's count is left out.
    let mut theirs = DigestPlan::between(&rolled_back, &v61).unwrap();
    let instances = theirs.tables.get_mut("process_instances").unwrap();
    assert!(instances.remove("sweep_retired"));
    assert!(theirs.tables["sequence_flows_taken"].contains("event_position"));
    let digest = |store: &ReadStore, plan: &DigestPlan| {
        digest_file(store.path().unwrap(), plan).unwrap().tables
    };
    for ours in [live_plan(&rolled_back, &v61), live_plan(&v61, &rolled_back)] {
        let ours = ours.unwrap();
        assert_eq!(ours.tables, theirs.tables);
        assert_eq!(digest(&new, &ours), digest(&old, &theirs));
    }
    // Two v61 releases still leave the v61 columns out.
    let both = live_plan(&v61, &schema(&old)).unwrap();
    assert!(!both.tables["sequence_flows_taken"].contains("event_position"));
}

/// Every history table is followed, not only the ones the test above writes.
#[test]
fn every_history_table_has_its_triggers() {
    let dir = Dir::new("tables");
    let store = dir.store("a.sqlite", 0);
    let tracker = track(&store, &[]);
    wait(&tracker);
    let conn = store.conn.lock().unwrap();
    for table in schema_info(&conn).unwrap().tables.keys() {
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM temp.sqlite_master WHERE type = 'trigger' \
                 AND tbl_name = ?1 AND name LIKE 'nano_history_%'",
                [table],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 3, "{table}");
    }
}

/// The tracked totals of two stores differ in the table of a changed row and
/// of a missing row, whether it was so before the scan or came after it.
#[test]
fn a_changed_or_missing_row_shows_in_its_table() {
    let changed = "UPDATE process_instances SET end_date_ms = 1 WHERE key = 4";
    let missing = "DELETE FROM jobs WHERE key = 1000004";
    for (drift, table) in [(changed, "process_instances"), (missing, "jobs")] {
        for before in [true, false] {
            let dir = Dir::new(table);
            let (a, b) = (dir.store("a.sqlite", 9), dir.store("b.sqlite", 9));
            if before {
                sql(&b, drift);
            }
            let (ta, tb) = (track(&a, &[]), track(&b, &[]));
            wait(&ta);
            wait(&tb);
            if !before {
                let same = ta.totals().unwrap().compare(&tb.totals().unwrap());
                assert_eq!(same, HistoryComparison::FullMatch);
                sql(&b, drift);
            }
            let HistoryComparison::Mismatch { tables, .. } =
                ta.totals().unwrap().compare(&tb.totals().unwrap())
            else {
                panic!("{drift} was not found (before the scan: {before})");
            };
            assert_eq!(tables, [table]);
        }
    }
}

/// The history a retention run took from the source is left out on both
/// sides; an instance the source still has is not.
#[test]
fn evicted_history_is_left_out_on_both_sides() {
    let dir = Dir::new("evicted");
    let (source, standby) = (dir.store("a.sqlite", 40), dir.store("b.sqlite", 40));
    let hold = HistoryHold::take(Arc::clone(&source));
    assert_eq!(source.prune_terminal_instances(30, 0).unwrap().count, 0);
    drop(hold);
    assert_eq!(source.prune_terminal_instances(30, 0).unwrap().count, 10);

    let hold = HistoryHold::take(Arc::clone(&source));
    let (mut gone, mut after) = (Vec::new(), None);
    loop {
        let page = evictable(&standby, Evictable::Instances, after, 7).unwrap();
        let Some(last) = page.last() else { break };
        after = Some(*last);
        gone.extend(absent(&source, Evictable::Instances, &page).unwrap());
    }
    assert_eq!(gone, (1..=10).collect::<Vec<_>>());
    let excluded: HashSet<i64> = gone.iter().copied().collect();
    let ta = HistoryTracker::start(hold, plan(&source), excluded, WAL_BUDGET).unwrap();
    let tb = track(&standby, &gone);
    wait(&ta);
    wait(&tb);
    // A late change to an evicted instance does not count either.
    sql(
        &standby,
        "UPDATE jobs SET retries = 9 WHERE instance_key = 2",
    );
    let same = ta.totals().unwrap().compare(&tb.totals().unwrap());
    assert_eq!(same, HistoryComparison::FullMatch);
    sql(
        &standby,
        "UPDATE jobs SET retries = 9 WHERE instance_key = 11",
    );
    let other = ta.totals().unwrap().compare(&tb.totals().unwrap());
    assert!(matches!(other, HistoryComparison::Mismatch { .. }));
}

/// The audit entry of a rejected command is on the source only and is no
/// difference; a missing entry of an accepted one is.
#[test]
fn rejected_commands_are_no_difference() {
    let dir = Dir::new("rejected");
    let (a, b) = (dir.store("a.sqlite", 1), dir.store("b.sqlite", 1));
    let reject = || {
        let (facts, caller) = (Default::default(), Default::default());
        assert!(a.record_audit_failure("create_instance", facts, &caller, None, 1));
    };
    reject();
    let (ta, tb) = (track(&a, &[]), track(&b, &[]));
    wait(&ta);
    wait(&tb);
    reject();
    let compare = || ta.totals().unwrap().compare(&tb.totals().unwrap());
    assert_eq!(compare(), HistoryComparison::FullMatch);
    sql(&a, "UPDATE audit_logs SET actor_id = 'x'");
    assert_eq!(compare(), HistoryComparison::FullMatch);
    assert_ne!(full(&a), full(&b), "a base copy compares them");
    sql(
        &a,
        "UPDATE audit_logs SET key = 5 WHERE key = (SELECT MAX(key) FROM audit_logs)",
    );
    let HistoryComparison::Mismatch { tables, .. } = compare() else {
        panic!("a missing entry of an accepted command was not found");
    };
    assert_eq!(tables, ["audit_logs"]);
}

/// A full audit log stays equal on both sides, whatever only the source did:
/// it rejected commands, and its retention took entries of an old instance.
#[test]
fn a_full_audit_log_is_no_difference() {
    let cap = crate::audit_log::AUDIT_LOG_MAX_ROWS;
    for evicted in [false, true] {
        let dir = Dir::new(&format!("audit-cap-{evicted}"));
        let (a, b) = (dir.store("a.sqlite", 0), dir.store("b.sqlite", 0));
        let audited = [
            nanobpmn_engine_core::Event::CallerAttributed {
                command: "create_instance".into(),
                caller: Default::default(),
                records: 1,
            },
            nanobpmn_engine_core::Event::ProcessInstanceCompleted { instance_key: 5 },
        ];
        let command = |store: &ReadStore| {
            store
                .export_at_time(None, &audited.iter().collect::<Vec<_>>(), 9)
                .unwrap();
        };
        for store in [&a, &b] {
            // As a store from an older release has them.
            sql(
                store,
                &format!(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {cap}) \
                     INSERT INTO audit_logs (key, operation_type, entity_type, category, result, \
                       actor_type, tenant_id, timestamp_ms, process_instance_key, remaining) \
                     SELECT i, 'CREATE', 'RESOURCE', 'DEPLOYED_RESOURCES', 'SUCCESS', 'USER', \
                       '<default>', i, CASE WHEN i > {cap} / 2 THEN 77 END, 0 FROM n; \
                     INSERT OR REPLACE INTO meta (k, v) VALUES ('audit_inserts', {cap}), \
                       ('exported_position', {cap});"
                ),
            );
            command(store);
        }
        let gone: &[i64] = if evicted { &[77] } else { &[] };
        if evicted {
            sql(&a, "DELETE FROM audit_logs WHERE process_instance_key = 77");
        }
        let (ta, tb) = (track(&a, gone), track(&b, gone));
        wait(&ta);
        wait(&tb);
        if evicted {
            for _ in 0..2_000 {
                command(&a);
                command(&b);
            }
        } else {
            for _ in 0..256 {
                let (facts, caller) = (Default::default(), Default::default());
                let now = 1 << 40;
                assert!(a.record_audit_failure("create_instance", facts, &caller, None, now));
            }
        }
        let same = ta.totals().unwrap().compare(&tb.totals().unwrap());
        assert_eq!(same, HistoryComparison::FullMatch, "evicted: {evicted}");
        for store in [&a, &b] {
            // The cap was enforced for the audited commands, not for rejections.
            assert_eq!(store.audit_log(1).is_none(), evicted);
            assert!(store.audit_log(2_001).is_some());
        }
    }
}

/// What a go-live reads during the write pause does not grow with the
/// history.
#[test]
fn the_totals_cost_the_same_whatever_the_history() {
    let steps = |n: i64| {
        let dir = Dir::new(&format!("cost-{n}"));
        let store = dir.store("a.sqlite", n);
        let tracker = track(&store, &[]);
        wait(&tracker);
        sql(&store, &job(1_000_001, 1, 8));
        let count = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&count);
        let tick = move || {
            seen.fetch_add(1, Ordering::Relaxed);
            false
        };
        let mut conn = store.conn.lock().unwrap();
        conn.progress_handler(1, Some(tick)).unwrap();
        drop(conn);
        tracker.totals().unwrap();
        let mut conn = store.conn.lock().unwrap();
        conn.progress_handler(0, None::<fn() -> bool>).unwrap();
        count.load(Ordering::Relaxed)
    };
    let small = steps(5);
    assert!(small > 0, "nothing was measured");
    assert_eq!(small, steps(3000));
}

/// A page of evictable instances costs the same wherever it starts and however
/// much history lies before and after it, so naming them all is not quadratic.
#[test]
fn a_page_of_evictable_instances_costs_the_same_whatever_the_history() {
    let steps = |kind: Evictable, n: i64| {
        let dir = Dir::new(&format!("page-{kind:?}-{n}"));
        let store = dir.store("a.sqlite", n);
        let mut conn = store.conn.lock().unwrap();
        let rows = match kind {
            Evictable::Instances => String::new(),
            Evictable::Tombstones => {
                "INSERT INTO deleted_process_instances (key) SELECT key FROM process_instances;"
                    .into()
            }
            // Two each, of instances that are gone.
            Evictable::Correlations => "INSERT INTO correlated_message_subscriptions \
                   (message_key, subscription_key, instance_key, element_instance_key, \
                    element_id, message_name, correlation_key, correlation_time_ms, partition_id) \
                 SELECT p.key * 2 + s.value, 1, p.key, 1, 'e', 'm', 'c', 1, 1 \
                 FROM process_instances p, json_each('[0,1]') s; \
                 DELETE FROM process_instances;"
                .into(),
        };
        conn.execute_batch(&rows).unwrap();
        let count = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&count);
        let tick = move || {
            seen.fetch_add(1, Ordering::Relaxed);
            false
        };
        conn.progress_handler(1, Some(tick)).unwrap();
        let mut costs = Vec::new();
        for after in [None, Some(n / 2)] {
            count.store(0, Ordering::Relaxed);
            let page = evictable_page(&conn, kind, after, 5).unwrap();
            let first = after.unwrap_or(0) + 1;
            assert_eq!(page, (first..first + 5).collect::<Vec<_>>(), "{kind:?}");
            costs.push(count.load(Ordering::Relaxed));
        }
        conn.progress_handler(0, None::<fn() -> bool>).unwrap();
        assert!(costs.iter().all(|c| *c > 0), "nothing was measured");
        costs
    };
    let grown: Vec<_> = Evictable::ALL
        .into_iter()
        .map(|kind| (kind, steps(kind, 40), steps(kind, 3000)))
        .filter(|(_, small, large)| small != large)
        .collect();
    assert!(grown.is_empty(), "a page grew with the history: {grown:?}");
}

/// The keys of the first page start at the lowest one, and nothing follows
/// the highest one.
#[test]
fn a_page_of_evictable_instances_covers_every_key() {
    let dir = Dir::new("page-ends");
    let store = dir.store("a.sqlite", 0);
    let ends = [i64::MIN, -1, i64::MAX];
    for key in ends {
        let row = format!("INSERT INTO deleted_process_instances (key) VALUES ({key});");
        sql(&store, &row);
    }
    let page = |after| evictable(&store, Evictable::Tombstones, after, 9).unwrap();
    assert_eq!(page(None), ends);
    assert_eq!(page(Some(i64::MIN)), ends[1..]);
    assert_eq!(page(Some(i64::MAX)), [0i64; 0]);
}

/// The end of a comparison frees the instances it left out: nothing on the
/// store's connection keeps them.
#[test]
fn the_end_of_a_comparison_frees_the_excluded_instances() {
    let dir = Dir::new("free");
    let store = dir.store("a.sqlite", 5);
    let hold = HistoryHold::take(Arc::clone(&store));
    let excluded = Arc::new(HashSet::from([1, 2, 3]));
    let plan = plan(&store);
    install(&store.conn.lock().unwrap(), &plan, &excluded).unwrap();
    sql(&store, &instance(6, 1));
    assert_eq!(Arc::strong_count(&excluded), 2);
    drop(hold);
    assert_eq!(Arc::strong_count(&excluded), 1);
    sql(&store, &instance(7, 1));
}

/// The connection has its own `recursive_triggers` again after a comparison,
/// also when a newer one replaced the first.
#[test]
fn the_end_of_a_comparison_restores_the_trigger_setting() {
    let dir = Dir::new("setting");
    for before in [false, true] {
        let store = dir.store(&format!("{before}.sqlite"), 5);
        let setting = || -> bool {
            let conn = store.conn.lock().unwrap();
            conn.pragma_query_value(None, "recursive_triggers", |r| r.get(0))
                .unwrap()
        };
        sql(&store, &format!("PRAGMA recursive_triggers = {before};"));
        let older = track(&store, &[]);
        assert!(setting());
        let newer = track(&store, &[]);
        assert!(setting());
        drop(older);
        assert!(setting(), "the newer comparison still needs it");
        drop(newer);
        assert_eq!(setting(), before);
    }
}

/// A newer comparison ends an older one, whose end then leaves the newer
/// one's triggers alone; the last one to end removes them.
#[test]
fn a_newer_comparison_replaces_an_older_one() {
    let dir = Dir::new("replace");
    let store = dir.store("a.sqlite", 5);
    let old = track(&store, &[]);
    wait(&old);
    let new = track(&store, &[]);
    assert!(old.ready().is_err());
    assert!(old.totals().is_err());
    drop(old);
    wait(&new);
    sql(&store, &instance(6, 1));
    assert_eq!(new.totals().unwrap(), full(&store));
    drop(new);
    let conn = store.conn.lock().unwrap();
    let left: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM temp.sqlite_master WHERE name LIKE 'nano_history_%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(left, 0);
    drop(conn);
    assert_eq!(store.prune_terminal_instances(3, 0).unwrap().count, 3);
}

/// A scan that keeps the WAL past its budget gives up; the store goes on.
#[test]
fn a_scan_past_the_wal_budget_gives_up() {
    let dir = Dir::new("wal");
    let store = dir.store("a.sqlite", 3000);
    let hold = HistoryHold::take(Arc::clone(&store));
    sql(&store, &instance(3001, 1));
    let tracker = HistoryTracker::start(hold, plan(&store), HashSet::new(), 0).unwrap();
    let started = Instant::now();
    let why = loop {
        match tracker.ready() {
            Err(why) => break why,
            Ok(done) => assert!(!done, "the budget was not enforced"),
        }
        assert!(started.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(2));
    };
    assert!(why.contains("budget"), "{why}");
    sql(&store, &instance(3002, 1));
}

/// Moved instances would pass for evicted ones, and so not be compared.
#[test]
fn a_split_read_model_is_refused() {
    use crate::history::split::{LogRange, SplitConfig};
    let dir = Dir::new("split");
    let path = dir.0.join("a.sqlite");
    let log = LogRange { floor: 0, end: 0 };
    let store =
        ReadStore::open_split(&path, SplitConfig::default(), log, 0, Box::new(|| None)).unwrap();
    let store = Arc::new(store);
    let hold = HistoryHold::take(Arc::clone(&store));
    let started = HistoryTracker::start(hold, plan(&store), HashSet::new(), WAL_BUDGET);
    assert!(started.err().unwrap().contains("split"));
}
