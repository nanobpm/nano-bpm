//! Cold-job archival (#3979): completed / canceled jobs that ended more than
//! the retention window ago move from the hot `jobs` table to `jobs_cold`,
//! and every job read still returns them.

use nanobpmn_engine_core::{Event, JobState};
use rusqlite::params;

use super::{JobRow, ReadStore, RowPushdown, job_state_code};
use crate::query::resources::jobs::{job_on, jobs_on};

/// Inserts a raw job row (`end_ms` NULL for an open job).
fn insert(store: &ReadStore, key: i64, instance: i64, state: JobState, end_ms: Option<i64>) {
    let conn = store.conn.lock().unwrap();
    conn.execute(
        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, job_type, \
         state, retries, process_definition_id, process_definition_key, end_ms) \
         VALUES (?1, ?2, ?2 + 1, 'e', 't', ?3, 3, 'p', '1', ?4)",
        params![key, instance, job_state_code(state), end_ms],
    )
    .unwrap();
}

fn count(store: &ReadStore, table: &str) -> i64 {
    let conn = store.conn.lock().unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

fn cold_keys(store: &ReadStore) -> Vec<i64> {
    let conn = store.conn.lock().unwrap();
    let mut stmt = conn
        .prepare("SELECT key FROM jobs_cold ORDER BY key")
        .unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// A comparable projection of a job row.
fn summary(rows: Vec<JobRow>) -> Vec<(u64, u64, JobState, Option<u64>)> {
    let mut out: Vec<_> = rows
        .into_iter()
        .map(|r| (r.key, r.instance_key, r.state, r.end_ms))
        .collect();
    out.sort_unstable_by_key(|r| r.0);
    out
}

#[test]
fn archival_moves_only_completed_and_canceled_jobs_past_the_cutoff() {
    let store = ReadStore::open(None).unwrap();
    insert(&store, 1, 100, JobState::Completed, Some(500));
    insert(&store, 2, 100, JobState::Canceled, Some(1_000));
    insert(&store, 3, 100, JobState::Completed, Some(1_001)); // too recent
    insert(&store, 4, 100, JobState::Created, None);
    insert(&store, 5, 100, JobState::Activated, None);
    insert(&store, 6, 100, JobState::Failed, None); // can return to Created
    insert(&store, 7, 100, JobState::Errored, None);
    insert(&store, 8, 200, JobState::Completed, Some(10));
    let before = summary(store.jobs());

    assert_eq!(store.archive_cold_jobs(1_000, 100).unwrap(), 3);
    assert_eq!(cold_keys(&store), vec![1, 2, 8]);
    assert_eq!(count(&store, "jobs"), 5);

    // Every read surface returns the same rows as before the move.
    assert_eq!(summary(store.jobs()), before);
    assert_eq!(
        summary(store.jobs_of_instance(100)),
        before
            .iter()
            .filter(|r| r.1 == 100)
            .cloned()
            .collect::<Vec<_>>()
    );
    let all = store.jobs_matching(&RowPushdown::default());
    assert_eq!(
        all.iter().map(|r| r.key).collect::<Vec<_>>(),
        vec![3, 4, 5, 6, 7, 1, 2, 8],
        "hot then cold, each in key order"
    );
    assert_eq!(summary(all), before);
    let by_key = store.jobs_matching(&RowPushdown {
        keys: Some(vec![1, 4]),
        ..Default::default()
    });
    assert_eq!(
        summary(by_key).iter().map(|r| r.0).collect::<Vec<_>>(),
        [1, 4]
    );
    let by_instance = store.jobs_matching(&RowPushdown {
        instance_keys: Some(vec![200]),
        ..Default::default()
    });
    assert_eq!(
        summary(by_instance).iter().map(|r| r.0).collect::<Vec<_>>(),
        [8]
    );
    store
        .with_read_conn(|c| {
            assert_eq!(job_on(c, 1)?.map(|r| r.key), Some(1));
            assert_eq!(job_on(c, 4)?.map(|r| r.key), Some(4));
            assert_eq!(job_on(c, 99)?.map(|r| r.key), None);
            let keys: Vec<u64> = jobs_on(c, &[8, 4, 99, 1])?.iter().map(|r| r.key).collect();
            assert_eq!(keys, [8, 4, 1], "in request order, absent skipped");
            Ok(())
        })
        .unwrap();
    // Open-job readers are unaffected.
    assert_eq!(store.open_jobs(None).len(), 2);

    // Nothing more is due at the same cutoff.
    assert_eq!(store.archive_cold_jobs(1_000, 100).unwrap(), 0);
}

#[test]
fn archival_batches_are_bounded() {
    let store = ReadStore::open(None).unwrap();
    for k in 1..=25 {
        insert(&store, k, 100, JobState::Completed, Some(1));
    }
    assert_eq!(store.archive_cold_jobs(1, 0).unwrap(), 0);
    assert_eq!(store.archive_cold_jobs(1, 10).unwrap(), 10);
    assert_eq!(count(&store, "jobs_cold"), 10);
    assert_eq!(store.archive_cold_jobs(1, 10).unwrap(), 10);
    assert_eq!(store.archive_cold_jobs(1, 10).unwrap(), 5);
    assert_eq!(store.archive_cold_jobs(1, 10).unwrap(), 0);
    assert_eq!(count(&store, "jobs"), 0);
    assert_eq!(count(&store, "jobs_cold"), 25);
}

/// A replayed event of a job already moved to `jobs_cold` must not
/// resurrect it in the hot table (it would then be read twice).
#[test]
fn a_replayed_event_of_a_cold_job_is_stale() {
    let store = ReadStore::open(None).unwrap();
    let created = Event::JobCreated {
        job_key: 8_700,
        instance_key: 7_700,
        element_instance_key: 7_701,
        element_id: "t".to_string(),
        job_type: "worker".to_string(),
        created_at: 900,
        priority: 0,
        retries: 3,
        secret_provenance: Vec::new(),
    };
    let completed = Event::JobCompleted {
        job_key: 8_700,
        instance_key: 7_700,
        created_at: 900,
        job_type: "worker".to_string(),
        worker: None,
        completed_at: 1_000,
        deadline: None,
    };
    store.export(&[&created, &completed]).unwrap();
    assert_eq!(store.archive_cold_jobs(u64::MAX, 10).unwrap(), 1);
    let cold = summary(store.jobs());

    // The same events again, at new positions (a re-delivery).
    store.export(&[&created, &completed]).unwrap();
    assert_eq!(count(&store, "jobs"), 0);
    assert_eq!(summary(store.jobs()), cold);
}

/// `jobs_cold` has exactly `jobs`'s columns, so a row moves without loss.
#[test]
fn jobs_cold_has_the_columns_of_jobs() {
    let store = ReadStore::open(None).unwrap();
    let conn = store.conn.lock().unwrap();
    let cols = |t: &str| -> Vec<(String, String, bool, Option<String>, bool)> {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info('{t}') \
                 ORDER BY name"
            ))
            .unwrap();
        stmt.query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
    };
    assert_eq!(cols("jobs"), cols("jobs_cold"));
}

/// Upgrade (v49 → current): a store from before `jobs_cold` gains the table
/// and its indexes on open, keeps its jobs, and archives them.
#[test]
fn a_pre_cold_store_upgrades_and_archives() {
    let path = super::writability_tests::scratch_db();
    {
        let store = ReadStore::open(Some(&path)).unwrap();
        insert(&store, 1, 100, JobState::Completed, Some(5));
        insert(&store, 2, 100, JobState::Created, None);
        let conn = store.conn.lock().unwrap();
        let cold_indexes: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT name FROM sqlite_master WHERE type = 'index' \
                     AND tbl_name = 'jobs_cold' AND sql IS NOT NULL",
                )
                .unwrap();
            stmt.query_map([], |r| r.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        assert!(
            cold_indexes
                .iter()
                .any(|n| n == "qx_jobs_cold_open_key_order")
        );
        assert!(cold_indexes.iter().any(|n| n == "idx_jobs_cold_instance"));
        conn.execute_batch(
            "DROP TABLE jobs_cold; DROP INDEX idx_jobs_archivable; \
             UPDATE meta SET v = 49 WHERE k = 'schema_version';",
        )
        .unwrap();
    }
    let store = ReadStore::open(Some(&path)).unwrap();
    {
        let conn = store.conn.lock().unwrap();
        let version: i64 = conn
            .query_row("SELECT v FROM meta WHERE k = 'schema_version'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(version, super::SCHEMA_VERSION);
        let indexes: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' \
                 AND tbl_name = 'jobs_cold' AND name LIKE 'qx_jobs_cold_%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            indexes as usize,
            crate::query::resources::jobs::INDEXES.len()
        );
        let archivable: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'index' \
                 AND name = 'idx_jobs_archivable')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(archivable, "the upgrade installs the archival index");
    }
    assert_eq!(count(&store, "jobs"), 2);
    assert_eq!(store.archive_cold_jobs(10, 10).unwrap(), 1);
    assert_eq!(cold_keys(&store), vec![1]);
    assert_eq!(store.jobs().len(), 2);
    drop(store);
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

/// History deletion and retention clear cold jobs with the instance (the
/// table is in `PROCESS_INSTANCE_HISTORY_TABLES`).
#[test]
fn cold_jobs_are_instance_history() {
    assert!(
        super::PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .any(|(t, c)| *t == "jobs_cold" && *c == "instance_key")
    );
}

/// An archived instance record (#1781) lists cold jobs under `jobs`, so
/// its shape is unchanged by the move.
#[cfg(feature = "native")]
#[test]
fn the_archive_record_lists_cold_jobs_as_jobs() {
    let store = ReadStore::open(None).unwrap();
    insert(&store, 1, 100, JobState::Completed, Some(5));
    insert(&store, 2, 100, JobState::Created, None);
    store.archive_cold_jobs(10, 10).unwrap();
    let conn = store.conn.lock().unwrap();
    let line = super::archive_line_for_instance(&conn, 100).unwrap();
    let v: serde_json::Value = serde_json::from_str(&line).unwrap();
    let tables = v["tables"].as_object().unwrap();
    assert!(!tables.contains_key("jobs_cold"));
    let mut keys: Vec<i64> = tables["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["key"].as_i64().unwrap())
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, [1, 2]);
}

/// #3979 review: archival seeks the `idx_jobs_archivable` partial expression
/// index, so the batch bounds the rows examined, not only the rows moved.
#[test]
fn archival_candidates_seek_the_archivable_index() {
    let store = ReadStore::open(None).unwrap();
    let conn = store.conn.lock().unwrap();
    let mut stmt = conn
        .prepare(&format!(
            "EXPLAIN QUERY PLAN {}",
            super::COLD_JOB_CANDIDATES_SQL
        ))
        .unwrap();
    let plan: Vec<String> = stmt
        .query_map(params![0_i64, 10_i64], |r| r.get::<_, String>(3))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(
        plan.iter()
            .any(|d| d.contains("SEARCH") && d.contains("idx_jobs_archivable")),
        "{plan:?}"
    );
}

/// #3979 review: a rejected job command recorded after its job moved to
/// `jobs_cold` still inherits the job's element instance, as it did while
/// the job was hot.
#[test]
fn audit_owner_enrichment_reads_archived_jobs() {
    let store = ReadStore::open(None).unwrap();
    insert(&store, 1, 100, JobState::Completed, Some(10));
    assert_eq!(store.archive_cold_jobs(1_000, 100).unwrap(), 1);
    let conn = store.conn.lock().unwrap();
    conn.execute(
        "INSERT INTO audit_logs (key, operation_type, entity_type, category, result, \
         actor_type, tenant_id, timestamp_ms, job_key) \
         VALUES (9, 'UPDATE', 'JOB', 'OPERATOR', 'FAIL', 'USER', '<default>', 0, 1)",
        [],
    )
    .unwrap();
    super::audit::backfill_all_fail_entries(&conn).unwrap();
    let (pi, ei): (Option<i64>, Option<i64>) = conn
        .query_row(
            "SELECT process_instance_key, element_instance_key FROM audit_logs WHERE key = 9",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((pi, ei), (Some(100), Some(101)));
}
