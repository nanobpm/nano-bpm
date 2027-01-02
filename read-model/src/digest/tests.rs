#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code; the production deny-unwrap gate applies to the library"
)]

use std::path::{Path, PathBuf};

use rusqlite::{Connection, params};

use super::*;
use crate::ReadStore;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nano-rm-digest-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A current-schema store at `path` holding `n` terminal instances, each with
/// one completed job, written as the projection would.
fn seeded_store(path: &Path, n: i64) {
    drop(ReadStore::open(Some(path)).unwrap());
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA synchronous = OFF; PRAGMA cache_size = -1000000")
        .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 0..n {
        tx.prepare_cached(
            "INSERT INTO process_instances (key, process_id, process_definition_id, \
             process_definition_key, version, state, start_date_ms, has_incident, tags, \
             end_date_ms) VALUES (?1, 'p', 'p', '9000', 1, 1, ?2, 0, '[]', ?3)",
        )
        .unwrap()
        .execute(params![i + 1, 1_000 + i, 2_000 + i])
        .unwrap();
        tx.prepare_cached(
            "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, job_type, \
             state, retries, process_definition_id, process_definition_key, created_at_ms, \
             end_ms) VALUES (?1, ?2, ?3, 't', 'work', 2, 3, 'p', '9000', ?4, ?5)",
        )
        .unwrap()
        .execute(params![
            1_000_000 + i,
            i + 1,
            2_000_000 + i,
            1_000 + i,
            1_500 + i
        ])
        .unwrap();
    }
    tx.execute(
        "INSERT INTO meta (k, v) VALUES ('exported_position', 42) \
         ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        [],
    )
    .unwrap();
    tx.commit().unwrap();
}

/// An identical copy through SQLite itself (a consistent file image).
fn copy_store(from: &Path, to: &Path) {
    let conn = open_for_digest(from).unwrap();
    conn.execute("VACUUM INTO ?1", [to.to_str().unwrap()])
        .unwrap();
}

fn digest_pair(a: &Path, b: &Path) -> (HistoryDigest, HistoryDigest) {
    let (ca, cb) = (open_for_digest(a).unwrap(), open_for_digest(b).unwrap());
    let plan = DigestPlan::between(&schema_info(&ca).unwrap(), &schema_info(&cb).unwrap()).unwrap();
    (digest(&ca, &plan).unwrap(), digest(&cb, &plan).unwrap())
}

fn exec(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap();
}

#[test]
fn an_identical_copy_digests_equal() {
    let dir = TempDir::new("copy");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 50);
    copy_store(&src, &dst);
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a, b);
    assert_eq!(a.compare(&b), HistoryComparison::FullMatch);
    assert_eq!(a.exported_position, 42);
    let pi = a
        .tables
        .iter()
        .find(|t| t.table == "process_instances")
        .unwrap();
    assert_eq!(pi.rows, 50);
    assert!(
        a.tables.iter().all(|t| t.table != "meta"),
        "bookkeeping is excluded"
    );
}

#[test]
fn storage_bookkeeping_does_not_change_the_digest() {
    let dir = TempDir::new("meta");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 5);
    copy_store(&src, &dst);
    exec(
        &dst,
        "INSERT OR REPLACE INTO meta (k, v) VALUES ('event_waits_backfill_pending', 1); \
         UPDATE meta SET v = v + 1 WHERE k = 'schema_fingerprint';",
    );
    let (a, b) = digest_pair(&src, &dst);
    assert!(a.mismatches(&b).is_empty());
}

/// #4422: a store written before the derived lookup tables existed and its
/// upgraded copy are at one schema version, so they compare in full.
#[test]
fn derived_lookup_tables_do_not_change_the_digest() {
    let dir = TempDir::new("derived");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 5);
    let derived: Vec<String> = {
        let conn = Connection::open(&src).unwrap();
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'qx_*'")
            .unwrap();
        let rows = stmt.query_map([], |r| r.get(0)).unwrap();
        rows.collect::<rusqlite::Result<_>>().unwrap()
    };
    assert!(!derived.is_empty());
    for t in &derived {
        exec(&src, &format!("DROP TABLE \"{t}\""));
    }
    copy_store(&src, &dst);
    drop(ReadStore::open(Some(&dst)).unwrap());
    let upgraded = open_for_digest(&dst).unwrap();
    for t in &derived {
        let n: i64 = upgraded
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = ?1",
                [t],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "{t} is recreated on open");
    }
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.compare(&b), HistoryComparison::FullMatch);
}

#[test]
fn a_missing_row_fails_the_check() {
    let dir = TempDir::new("missing");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 20);
    copy_store(&src, &dst);
    exec(&dst, "DELETE FROM jobs WHERE key = 1000007");
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.mismatches(&b), vec!["jobs".to_string()]);
}

#[test]
fn a_changed_value_fails_the_check() {
    let dir = TempDir::new("value");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 20);
    copy_store(&src, &dst);
    exec(&dst, "UPDATE jobs SET retries = 2 WHERE key = 1000003");
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.mismatches(&b), vec!["jobs".to_string()]);
}

#[test]
fn a_shifted_end_date_fails_the_check() {
    let dir = TempDir::new("enddate");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 20);
    copy_store(&src, &dst);
    exec(
        &dst,
        "UPDATE process_instances SET end_date_ms = end_date_ms + 1 WHERE key = 4",
    );
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.mismatches(&b), vec!["process_instances".to_string()]);
}

#[test]
fn swapped_values_across_rows_fail_the_check() {
    // The order-independent sum must still bind each value to its row.
    let dir = TempDir::new("swap");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 3);
    copy_store(&src, &dst);
    exec(
        &dst,
        "UPDATE process_instances SET end_date_ms = 2001 WHERE key = 1; \
         UPDATE process_instances SET end_date_ms = 2000 WHERE key = 2;",
    );
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.mismatches(&b), vec!["process_instances".to_string()]);
}

/// The newest migration that changes data, by [`MIGRATION_CHANGES`]. Later
/// versions are purely additive (indexes, defaulted columns) and need no
/// undoing to rebuild an older store's data shape.
fn latest_data_migration() -> MigrationChange {
    *MIGRATION_CHANGES
        .iter()
        .max_by_key(|c| c.version)
        .expect("MIGRATION_CHANGES is not empty")
}

/// The journal positions the newest data-changing migrations added, from
/// [`POSITIONS_SINCE`] on (#4554, #4692).
const POSITIONS: [(&str, &str); 5] = [
    ("sequence_flows_taken", "event_position"),
    ("sequence_flow_ids_taken", "event_position"),
    ("sequence_flows_taken", "origin_position"),
    ("sequence_flow_ids_taken", "origin_position"),
    ("message_correlation_definitions", "event_position"),
];
const POSITIONS_SINCE: i64 = 61;

/// Turns a current store into the shape of the version before the journal
/// positions: their columns are dropped and the version rewound to just below
/// them. Independent of how many additive
/// versions follow it; returns the rewound version.
fn downgrade_to_previous_version(path: &Path) -> i64 {
    // The drift guard ties this helper to the migration it undoes: a newer
    // data-changing migration needs this helper (and the test) extended.
    let latest = latest_data_migration();
    let changed: Vec<ChangeScope> = MIGRATION_CHANGES
        .iter()
        .filter(|c| c.version >= POSITIONS_SINCE)
        .map(|c| c.scope)
        .collect();
    assert_eq!(
        changed,
        POSITIONS.map(|(t, c)| ChangeScope::Column(t, c)),
        "the newest data-changing migration (v{}) is no longer the \
         journal positions: extend downgrade_to_previous_version \
         (read-model/src/digest/tests.rs) to undo it",
        latest.version,
    );
    let conn = Connection::open(path).unwrap();
    let rewound = POSITIONS_SINCE - 1;
    for (table, column) in POSITIONS {
        conn.execute_batch(&format!("ALTER TABLE {table} DROP COLUMN {column};"))
            .unwrap();
    }
    conn.execute_batch(&format!(
        "UPDATE meta SET v = {rewound} WHERE k = 'schema_version';"
    ))
    .unwrap();
    rewound
}

fn seed_definitions(path: &Path) {
    exec(
        path,
        "INSERT INTO process_definitions (key, process_id, version, name, xml) \
         VALUES (9000, 'p', 1, 'P', '<xml/>'), (9001, 'p', 2, 'P', '<xml/>');",
    );
}

#[test]
fn digests_match_across_a_read_model_migration() {
    let dir = TempDir::new("migrate");
    let (old, copy) = (dir.file("old.sqlite"), dir.file("copy.sqlite"));
    seeded_store(&old, 30);
    seed_definitions(&old);
    exec(
        &old,
        "INSERT INTO sequence_flows_taken (instance_key, source_element_id, target_element_id, \
         process_definition_id) VALUES (1, 'a', 'b', 'p'); \
         INSERT INTO sequence_flow_ids_taken (instance_key, flow_id, process_definition_id) \
         VALUES (1, 'f', 'p'); \
         INSERT INTO message_correlation_definitions (message_key, subscription_key, \
         instance_key, process_definition_key) VALUES (1, 1, 1, '9000'); \
         INSERT OR REPLACE INTO meta (k, v) VALUES ('exported_position', 7);",
    );
    let rewound = downgrade_to_previous_version(&old);
    // The standby runs the newer release: its copy of the older store is
    // migrated (and the positions added) when it opens.
    copy_store(&old, &copy);
    drop(ReadStore::open(Some(&copy)).unwrap());
    // #4554: the cursor is at or past the event of every flow it migrated.
    let migrated = Connection::open(&copy).unwrap();
    for (table, column) in POSITIONS {
        let sql = format!("SELECT {column} FROM {table} WHERE instance_key = 1");
        let position: i64 = migrated.query_row(&sql, [], |r| r.get(0)).unwrap();
        assert_eq!(position, 7, "{table}.{column}");
    }
    drop(migrated);
    let (co, cc) = (
        open_for_digest(&old).unwrap(),
        open_for_digest(&copy).unwrap(),
    );
    let (so, sc) = (schema_info(&co).unwrap(), schema_info(&cc).unwrap());
    assert_eq!(so.version, rewound, "the original keeps the older schema");
    assert!(sc.version > so.version, "the copy was migrated");
    let plan = DigestPlan::between(&so, &sc).unwrap();
    assert_eq!(
        plan,
        DigestPlan::between(&sc, &so).unwrap(),
        "the plan is symmetric"
    );
    for (table, column) in POSITIONS {
        assert!(!plan.tables[table].contains(column));
        assert!(plan.tables[table].contains("instance_key"));
    }
    let (a, b) = (digest(&co, &plan).unwrap(), digest(&cc, &plan).unwrap());
    assert!(
        a.mismatches(&b).is_empty(),
        "mismatches: {:?}",
        a.mismatches(&b)
    );
    // Agreement is not a full pass: the result names the added columns.
    let mut not_compared: BTreeSet<_> = POSITIONS
        .iter()
        .map(|(table, column)| NotCompared::Column(table.to_string(), column.to_string()))
        .collect();
    let by_id = NotCompared::Column("sequence_flow_ids_taken".into(), "event_position".into());
    assert_eq!(by_id.to_string(), "sequence_flow_ids_taken.event_position");
    assert!(not_compared.contains(&by_id));
    not_compared.extend(
        PROJECTION_CHANGES
            .iter()
            .filter(|c| c.version > rewound)
            .map(|c| match c.scope {
                ChangeScope::Column(t, c) => NotCompared::Column(t.to_string(), c.to_string()),
                other => panic!("not a column: {other:?}"),
            }),
    );
    not_compared.extend(
        UNGATED_REPAIRS
            .iter()
            .map(|r| NotCompared::Column(r.table.to_string(), r.column.to_string())),
    );
    assert_eq!(
        a.compare(&b),
        HistoryComparison::PartialMatch {
            not_compared: not_compared.clone()
        }
    );

    // ...and the normalized check still catches a divergence.
    drop(cc);
    exec(
        &copy,
        "UPDATE process_instances SET end_date_ms = end_date_ms + 1 WHERE key = 7",
    );
    let b = digest_file(&copy, &plan).unwrap();
    assert_eq!(
        a.compare(&b),
        HistoryComparison::Mismatch {
            tables: vec!["process_instances".to_string()],
            not_compared,
        }
    );
}

fn schema(version: i64, tables: &[(&str, &[&str])]) -> SchemaInfo {
    SchemaInfo {
        version,
        digest_rules: HISTORY_DIGEST_RULES,
        release_version: version,
        tables: tables
            .iter()
            .map(|(t, cols)| (t.to_string(), cols.iter().map(|c| c.to_string()).collect()))
            .collect(),
    }
}

#[test]
fn a_cross_version_plan_names_everything_it_leaves_out() {
    // v41 changes the taken-flow tables, v45 rewrites `end_date_ms`.
    let old = schema(
        40,
        &[
            ("process_instances", &["key", "end_date_ms", "dropped"]),
            ("sequence_flows_taken", &["key"]),
            ("jobs", &["key"]),
            ("old_only", &["key"]),
        ],
    );
    let new = schema(
        45,
        &[
            ("process_instances", &["key", "end_date_ms", "added"]),
            ("sequence_flows_taken", &["key"]),
            ("jobs", &["key"]),
            // Folded into `jobs`, so its rows are compared.
            ("jobs_cold", &["key"]),
            ("new_only", &["key"]),
        ],
    );
    let plan = DigestPlan::between(&old, &new).unwrap();
    assert_eq!(plan, DigestPlan::between(&new, &old).unwrap());
    let named: BTreeSet<String> = plan.not_compared.iter().map(|n| n.to_string()).collect();
    let expected = [
        "new_only",
        "old_only",
        "process_instances.added",
        "process_instances.dropped",
        "process_instances.end_date_ms",
        "sequence_flows_taken",
    ];
    assert_eq!(named, expected.iter().map(|s| s.to_string()).collect());
}

#[test]
fn the_full_digest_covers_a_backfilled_column_within_one_version() {
    let dir = TempDir::new("full");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 2);
    seed_definitions(&src);
    copy_store(&src, &dst);
    exec(
        &dst,
        "UPDATE process_definitions SET is_latest = 1 - is_latest WHERE key = 9000",
    );
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.mismatches(&b), vec!["process_definitions".to_string()]);
}

#[test]
fn a_digest_does_not_block_the_writer() {
    let dir = TempDir::new("nostall");
    let src = dir.file("src.sqlite");
    seeded_store(&src, 10);
    let reader = open_for_digest(&src).unwrap();
    let plan = DigestPlan::full(&schema_info(&reader).unwrap());
    // Hold the digest's read snapshot open while a writer commits.
    reader.execute_batch("BEGIN DEFERRED").unwrap();
    let before = digest_in_snapshot(&reader, &plan).unwrap();
    let writer = Connection::open(&src).unwrap();
    writer
        .execute("UPDATE jobs SET retries = 0 WHERE key = 1000001", [])
        .unwrap();
    let during = digest_in_snapshot(&reader, &plan).unwrap();
    reader.execute_batch("COMMIT").unwrap();
    assert_eq!(before, during, "the digest reads one consistent snapshot");
    let after = digest(&reader, &plan).unwrap();
    assert_eq!(after.mismatches(&before), vec!["jobs".to_string()]);
}

// ---- the migration-declaration drift guard ----

/// `(constant name, value)` of every `const X_SCHEMA_VERSION: i64 = N;`.
fn version_constants(src: &str) -> BTreeMap<String, i64> {
    src.lines()
        .filter_map(|l| {
            let rest = l.trim().strip_prefix("const ")?;
            let (name, value) = rest.split_once(": i64 = ")?;
            let value = value.strip_suffix(';')?.trim().parse().ok()?;
            name.ends_with("SCHEMA_VERSION")
                .then(|| (name.to_string(), value))
        })
        .collect()
}

/// The constants named by version gates `stored_version.is_none_or(|v| v < X)`.
fn gated_constants(src: &str) -> BTreeSet<String> {
    const GATE: &str = "stored_version.is_none_or(|v| v < ";
    src.match_indices(GATE)
        .filter_map(|(i, _)| {
            let tail = &src[i + GATE.len()..];
            let end = tail.find(')')?;
            Some(tail[..end].trim().to_string())
        })
        .collect()
}

#[test]
fn every_gated_migration_declares_its_changes() {
    let src = include_str!("../store.rs");
    let consts = version_constants(src);
    let gates = gated_constants(src);
    assert!(
        gates.len() >= 15,
        "the gate scan found too few gates: {gates:?}"
    );
    for gate in &gates {
        let version = consts
            .get(gate)
            .unwrap_or_else(|| panic!("gate constant {gate} has no `const {gate}: i64 = N;`"));
        assert!(
            MIGRATION_CHANGES.iter().any(|c| c.version == *version),
            "the migration gated on {gate} (v{version}) declares no change in \
             MIGRATION_CHANGES (read-model/src/digest.rs): list the columns it rewrites or \
             backfills, or the table whose rows it adds or removes"
        );
    }
    // No stale declaration: every declared version is a real gate.
    let gated_versions: BTreeSet<i64> = gates
        .iter()
        .filter_map(|g| consts.get(g))
        .copied()
        .collect();
    for change in MIGRATION_CHANGES {
        assert!(
            gated_versions.contains(&change.version),
            "{change:?} names a version no migration gates on"
        );
    }
}

#[test]
fn every_declared_table_and_column_exists_in_the_schema() {
    let dir = TempDir::new("declared");
    let path = dir.file("s.sqlite");
    drop(ReadStore::open(Some(&path)).unwrap());
    let info = schema_info(&open_for_digest(&path).unwrap()).unwrap();
    for change in MIGRATION_CHANGES.iter().chain(PROJECTION_CHANGES) {
        match change.scope {
            ChangeScope::Column(t, c) => assert!(
                info.tables.get(t).is_some_and(|cols| cols.contains(c)),
                "{change:?}: {t}.{c} is not in the schema"
            ),
            ChangeScope::Table(t) => {
                assert!(info.tables.contains_key(t), "{change:?}: no table {t}")
            }
            ChangeScope::AllTables => {}
        }
    }
}

#[test]
fn no_plan_spans_the_deletion_reconcile() {
    let a = SchemaInfo {
        version: 29,
        digest_rules: HISTORY_DIGEST_RULES,
        release_version: 29,
        tables: BTreeMap::from([("jobs".to_string(), BTreeSet::from(["key".to_string()]))]),
    };
    let b = SchemaInfo {
        version: 31,
        ..a.clone()
    };
    assert_eq!(DigestPlan::between(&a, &b), None);
}

// ---- measurement (run by hand: `cargo test --release --lib digest_cost -- --ignored --nocapture`) ----

#[cfg(target_os = "linux")]
fn proc_status_kb(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|l| {
            l.strip_prefix(field)?
                .trim()
                .strip_suffix("kB")?
                .trim()
                .parse()
                .ok()
        })
        .unwrap()
}

/// Time and peak memory of a full digest over a store with one million jobs
/// (and one million instances), reported in the PR for #4332.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "measurement: seeds a million-job store"]
fn digest_cost_on_a_million_jobs() {
    let dir = TempDir::new("million");
    let path = dir.file("big.sqlite");
    let seed = std::time::Instant::now();
    seeded_store(&path, 1_000_000);
    let bytes = std::fs::metadata(&path).unwrap().len();
    eprintln!(
        "seeded 1,000,000 instances + jobs in {:?} ({} MiB)",
        seed.elapsed(),
        bytes >> 20
    );
    // Sample RSS while the digest runs: its peak above the starting RSS is
    // what the digest itself holds (the seed's watermark would hide it).
    let rss_before = proc_status_kb("VmRSS:");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut peak = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                peak = peak.max(proc_status_kb("VmRSS:"));
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            peak
        })
    };
    let start = std::time::Instant::now();
    let conn = open_for_digest(&path).unwrap();
    let plan = DigestPlan::full(&schema_info(&conn).unwrap());
    let d = digest(&conn, &plan).unwrap();
    let elapsed = start.elapsed();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let peak = sampler.join().unwrap();
    let jobs = d.tables.iter().find(|t| t.table == "jobs").unwrap();
    assert_eq!(jobs.rows, 1_000_000);
    eprintln!(
        "read-model digest: {elapsed:?}, RSS before {rss_before} kB, peak {peak} kB \
         (+{} kB)",
        peak.saturating_sub(rss_before)
    );
}

#[test]
fn a_same_version_copy_missing_a_table_has_no_plan() {
    let dir = TempDir::new("shape");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 3);
    copy_store(&src, &dst);
    exec(&dst, "DROP TABLE sequence_flows_taken");
    let (ca, cb) = (
        open_for_digest(&src).unwrap(),
        open_for_digest(&dst).unwrap(),
    );
    let (a, b) = (schema_info(&ca).unwrap(), schema_info(&cb).unwrap());
    assert_eq!(a.version, b.version);
    assert_eq!(DigestPlan::between(&a, &b), None);
    assert_eq!(DigestPlan::between(&b, &a), None);
}

#[test]
fn archiving_jobs_to_cold_storage_does_not_change_the_digest() {
    let dir = TempDir::new("cold");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 10);
    exec(&src, "UPDATE jobs SET state = 4");
    copy_store(&src, &dst);
    // The production archival pass, without advancing the position.
    let moved = ReadStore::open(Some(&dst))
        .unwrap()
        .archive_cold_jobs(1_505, 100)
        .unwrap();
    assert!(moved > 0 && moved < 10, "moved {moved}");
    let (a, b) = digest_pair(&src, &dst);
    assert!(a.mismatches(&b).is_empty(), "{:?}", a.mismatches(&b));
    assert!(a.tables.iter().all(|t| t.table != "jobs_cold"));
    // ...while a job lost in the move still fails the check.
    exec(&dst, "DELETE FROM jobs_cold WHERE key = 1000000");
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.mismatches(&b), vec!["jobs".to_string()]);
}

#[test]
fn a_cross_version_plan_compares_lease_columns_by_text() {
    let mut tables = BTreeMap::new();
    tables.insert(
        "jobs".to_string(),
        ["key", "lease_token"]
            .iter()
            .map(|s| s.to_string())
            .collect::<BTreeSet<_>>(),
    );
    let old = SchemaInfo {
        digest_rules: HISTORY_DIGEST_RULES,
        version: 53,
        release_version: 53,
        tables: tables.clone(),
    };
    let new = SchemaInfo {
        digest_rules: HISTORY_DIGEST_RULES,
        version: 54,
        release_version: 54,
        tables,
    };
    let cross = DigestPlan::between(&old, &new).unwrap();
    assert!(
        cross
            .as_text
            .contains(&("jobs".to_string(), "lease_token".to_string()))
    );
    assert!(DigestPlan::between(&new, &new).unwrap().as_text.is_empty());
}

#[test]
fn archived_jobs_count_against_a_source_without_cold_storage() {
    let dir = TempDir::new("cold-xver");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 10);
    exec(&src, "UPDATE jobs SET state = 4");
    copy_store(&src, &dst);
    let moved = ReadStore::open(Some(&dst))
        .unwrap()
        .archive_cold_jobs(1_505, 100)
        .unwrap();
    assert!(moved > 0, "moved {moved}");
    // The source predates cold storage: no `jobs_cold`, an older version
    // (one whose span declares no all-tables change).
    exec(&src, "DROP TABLE jobs_cold");
    let (ca, cb) = (
        open_for_digest(&src).unwrap(),
        open_for_digest(&dst).unwrap(),
    );
    let mut sa = schema_info(&ca).unwrap();
    let sb = schema_info(&cb).unwrap();
    sa.version = sb.version - 1;
    let plan = DigestPlan::between(&sa, &sb).unwrap();
    assert!(!plan.tables.contains_key("jobs_cold"));
    let (a, b) = (digest(&ca, &plan).unwrap(), digest(&cb, &plan).unwrap());
    assert!(a.mismatches(&b).is_empty(), "{:?}", a.mismatches(&b));
    drop(cb);
    exec(&dst, "DELETE FROM jobs_cold WHERE key = 1000000");
    let b = digest_file(&dst, &plan).unwrap();
    assert_eq!(a.mismatches(&b), vec!["jobs".to_string()]);
}

#[test]
fn an_existing_cold_table_missing_planned_columns_is_rejected() {
    let dir = TempDir::new("cold-shape");
    let src = dir.file("src.sqlite");
    seeded_store(&src, 10);
    let conn = open_for_digest(&src).unwrap();
    let info = schema_info(&conn).unwrap();
    let mut plan = DigestPlan::between(&info, &info).unwrap();
    // A planned `jobs` column the cold part lacks: the archived rows would
    // otherwise be silently skipped on this peer.
    plan.tables
        .get_mut("jobs")
        .unwrap()
        .insert("no_such_cold_column".to_string());
    drop(conn);
    exec(&src, "ALTER TABLE jobs ADD COLUMN no_such_cold_column TEXT");
    let err = digest_file(&src, &plan).unwrap_err();
    assert!(err.to_string().contains("jobs_cold"), "{err}");
}

#[test]
fn a_cold_only_column_is_not_silently_skipped() {
    // Both peers: `jobs_cold` carries a column `jobs` lacks (the additive
    // reconcile keeps extra columns). Its values must not go unchecked
    // under a merged scan that hashes only the hot projection.
    let dir = TempDir::new("cold-extra");
    let src = dir.file("src.sqlite");
    seeded_store(&src, 10);
    exec(
        &src,
        "ALTER TABLE jobs_cold ADD COLUMN legacy_value INTEGER",
    );
    let conn = open_for_digest(&src).unwrap();
    let info = schema_info(&conn).unwrap();
    let plan = DigestPlan::between(&info, &info).unwrap();
    drop(conn);
    let err = digest_file(&src, &plan).unwrap_err();
    assert!(err.to_string().contains("legacy_value"), "{err}");
}

/// `normalize_legacy_created_timestamps` repairs these columns on every
/// open, whatever the stored version, so an older source can still hold the
/// legacy value its migrated copy no longer does (#4396 review).
#[test]
fn a_cross_version_plan_leaves_out_every_ungated_repair() {
    let tables: &[(&str, &[&str])] = &[
        ("incidents", &["key", "created_at_ms"]),
        (
            "user_tasks",
            &["key", "created_at_ms", "completion_date_ms"],
        ),
    ];
    let plan = DigestPlan::between(&schema(55, tables), &schema(56, tables)).unwrap();
    for UngatedRepair {
        table: t,
        column: c,
        ..
    } in UNGATED_REPAIRS
    {
        assert!(
            plan.not_compared
                .contains(&NotCompared::Column(t.to_string(), c.to_string())),
            "{t}.{c} is repaired on every open but still compared across versions"
        );
    }
    assert!(plan.tables["incidents"].contains("key"));
}

/// #4207: from schema 57 a migration re-stamps the taken flows parked at a
/// join, which an older source projecting the same events does not. That is no
/// divergence, and the stamp is named as not compared; the flow itself is
/// still compared.
#[test]
fn a_migration_restamping_waiting_flows_matches_an_older_source() {
    use nanobpmn_engine_core::{Event, IncomingFlow, ProcessBuilder};
    let deployed = |id: &str, key: u64| Event::ProcessDeployed {
        deployment_key: key + 1,
        process_definition_key: key,
        version: 1,
        process: ProcessBuilder::new(id)
            .start_event("a")
            .parallel_gateway("join")
            .end_event("e")
            .connect("a", "join")
            .connect("join", "e")
            .build()
            .unwrap(),
    };
    let events = [
        deployed("A", 500),
        deployed("B", 600),
        Event::ProcessInstanceCreated {
            instance_key: 1,
            process_id: "A".to_string(),
            process_definition_key: 500,
            version: 1,
            variables: Default::default(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        },
        Event::SequenceFlowTaken {
            instance_key: 1,
            from: "a".to_string(),
            to: "join".to_string(),
            flow_id: Some("f_a".to_string()),
        },
        Event::ParallelJoinTokenArrived {
            instance_key: 1,
            element_id: "join".to_string(),
            scope: Some(0),
            flow: Some(IncomingFlow {
                from: "a".to_string(),
                ordinal: 0,
            }),
        },
        Event::ProcessInstanceMigrated {
            instance_key: 1,
            target_process_id: "B".to_string(),
            target_process_definition_key: 600,
            element_mappings: vec![],
            migrated_flow_scopes: vec![],
            subscriptions: vec![],
            child_instances: vec![],
            join_scoped: true,
            compensation_subscriptions: vec![],
            compensation_migrated: true,
        },
    ];
    let dir = TempDir::new("restamp");
    let (old, new) = (dir.file("old.sqlite"), dir.file("new.sqlite"));
    let store = ReadStore::open(Some(&new)).unwrap();
    store.export(&events.iter().collect::<Vec<_>>()).unwrap();
    assert_eq!(
        store.sequence_flow_ids_taken(1)[0].process_definition_id,
        "B"
    );
    drop(store);
    // What a schema-56 release stores for the same events.
    copy_store(&new, &old);
    exec(
        &old,
        "UPDATE sequence_flow_ids_taken SET process_definition_id = 'A'; \
         DROP TABLE join_waiting_flows; DROP TABLE join_last_take; \
         UPDATE meta SET v = 56 WHERE k = 'schema_version';",
    );
    let (a, b) = digest_pair(&old, &new);
    assert_eq!(a.mismatches(&b), Vec::<String>::new());
    assert!(a.not_compared.contains(&NotCompared::Column(
        "sequence_flow_ids_taken".to_string(),
        "process_definition_id".to_string()
    )));
    exec(&new, "UPDATE sequence_flow_ids_taken SET flow_id = 'other'");
    let (a, b) = digest_pair(&old, &new);
    assert_eq!(a.mismatches(&b), vec!["sequence_flow_ids_taken"]);
}

/// #4207 review: which take came last and which tokens are parked at a join
/// is per-store tracking: a store that reseeded forgets the take and re-keys
/// (or drops) the tokens. At one schema version its history still equals that
/// of a peer that never reseeded.
#[test]
fn reseeding_one_store_does_not_change_its_flow_history() {
    use nanobpmn_engine_core::{Engine, Event, IncomingFlow, ProcessBuilder};
    let arrival = |from: &str| Event::ParallelJoinTokenArrived {
        instance_key: 1,
        element_id: "join".to_string(),
        scope: Some(0),
        flow: Some(IncomingFlow {
            from: from.to_string(),
            ordinal: 0,
        }),
    };
    let take = |from: &str, id: &str| Event::SequenceFlowTaken {
        instance_key: 1,
        from: from.to_string(),
        to: "join".to_string(),
        flow_id: Some(id.to_string()),
    };
    let events = [
        Event::ProcessDeployed {
            deployment_key: 501,
            process_definition_key: 500,
            version: 1,
            process: ProcessBuilder::new("A")
                .start_event("a")
                .parallel_gateway("join")
                .end_event("e")
                .connect("a", "join")
                .connect("join", "e")
                .build()
                .unwrap(),
        },
        Event::ProcessInstanceCreated {
            instance_key: 1,
            process_id: "A".to_string(),
            process_definition_key: 500,
            version: 1,
            variables: Default::default(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        },
        take("a", "f_a"),
        arrival("a"),
        Event::ParallelJoinOpened {
            instance_key: 1,
            element_instance_key: 9001,
            element_id: "join".to_string(),
            scope: Some(0),
        },
    ];
    let dir = TempDir::new("reseeded-peer");
    let (live, reseeded) = (dir.file("live.sqlite"), dir.file("reseeded.sqlite"));
    for path in [&live, &reseeded] {
        let store = ReadStore::open(Some(path)).unwrap();
        store.export(&events.iter().collect::<Vec<_>>()).unwrap();
        if path == &reseeded {
            let engine = Engine::replay(events.iter().cloned());
            store.reset_for_reseed().unwrap();
            store.seed_from_engine_state(engine.state()).unwrap();
            store.advance_exported(events.len()).unwrap();
        }
    }
    let (a, b) = digest_pair(&live, &reseeded);
    assert_eq!(a.exported_position, b.exported_position);
    let flow_tables = |d: &HistoryDigest| -> Vec<TableDigest> {
        d.tables
            .iter()
            .filter(|t| t.table.contains("flow"))
            .cloned()
            .collect()
    };
    assert_eq!(flow_tables(&a), flow_tables(&b));
    // Not about flows: a reseed also retains the XML of live definitions
    // (#3206), which a peer holds only once the definition is deleted.
    exec(&reseeded, "DELETE FROM retained_definition_xml");
    let (a, b) = digest_pair(&live, &reseeded);
    assert_eq!(a.mismatches(&b), Vec::<String>::new());
    // The flow history itself is still compared.
    exec(
        &reseeded,
        "UPDATE sequence_flow_ids_taken SET flow_id = 'x'",
    );
    let (a, b) = digest_pair(&live, &reseeded);
    assert_eq!(a.mismatches(&b), vec!["sequence_flow_ids_taken"]);
}

#[test]
fn ungated_repairs_name_real_columns() {
    let dir = TempDir::new("ungated");
    let path = dir.file("s.sqlite");
    drop(ReadStore::open(Some(&path)).unwrap());
    let info = schema_info(&open_for_digest(&path).unwrap()).unwrap();
    for UngatedRepair {
        table: t,
        column: c,
        ..
    } in UNGATED_REPAIRS
    {
        assert!(
            info.tables.get(*t).is_some_and(|cols| cols.contains(*c)),
            "{t}.{c} is not in the schema"
        );
    }
}

/// Rows an older release wrote with every legacy shape the on-open repair
/// rewrites, beside rows it leaves alone.
fn seed_legacy_timestamps(path: &Path) {
    exec(
        path,
        "INSERT INTO incidents (key, instance_key, element_instance_key, element_id, \
         kind, state, reason, created_at_ms, process_definition_id, \
         process_definition_key) VALUES (1, 10, 11, 'a', 0, 0, 'r', 7, 'p', 1), \
         (2, 10, 12, 'b', 0, 0, 'r', -1, 'p', 1); \
         INSERT INTO user_tasks (key, instance_key, element_instance_key, element_id, \
         state, created_at_ms, process_definition_id, process_definition_key, \
         process_definition_version, completion_date_ms) VALUES \
         (1, 10, 11, 'a', 0, 5, 'p', '1', 1, NULL), \
         (2, 10, 12, 'b', 0, -1, 'p', '1', 1, NULL), \
         (3, 10, 13, 'c', 1, -1, 'p', '1', 1, -1), \
         (4, 10, 14, 'd', 1, 5, 'p', '1', 1, 7), \
         (5, 10, 15, 'e', 1, -1, 'p', '1', 1, 5000), \
         (6, 10, 16, 'f', 1, 9, 'p', '1', 1, 3), \
         (7, 10, 17, 'g', 1, 9, 'p', '1', 1, -4);",
    );
}

/// #4402: the repairs run on every open, so two faithful copies at one
/// schema version differ in raw values when only one was opened by this
/// release. The digest must see through that, and still hash the columns.
#[test]
fn an_unrepaired_copy_fully_matches_its_repaired_copy() {
    let dir = TempDir::new("unrepaired");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 3);
    seed_legacy_timestamps(&src);
    copy_store(&src, &dst);
    drop(ReadStore::open(Some(&dst)).unwrap());
    let raw = |p: &Path| -> i64 {
        Connection::open(p)
            .unwrap()
            .query_row(
                "SELECT (SELECT COUNT(*) FROM incidents WHERE created_at_ms < 0) + \
                 (SELECT COUNT(*) FROM user_tasks WHERE created_at_ms < 0 \
                  OR completion_date_ms < created_at_ms)",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!((raw(&src), raw(&dst)), (6, 0), "only the copy was repaired");
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.compare(&b), HistoryComparison::FullMatch);
    assert_eq!(raw(&src), 6, "digesting never writes the repair");

    // A shifted value in each repaired column still fails the check.
    for UngatedRepair { table, column, .. } in UNGATED_REPAIRS {
        let bad = dir.file(&format!("{table}-{column}.sqlite"));
        copy_store(&dst, &bad);
        let key = if *table == "incidents" { 1 } else { 4 };
        exec(
            &bad,
            &format!("UPDATE {table} SET {column} = {column} + 1 WHERE key = {key}"),
        );
        let (a, b) = digest_pair(&src, &bad);
        assert_eq!(a.mismatches(&b), vec![table.to_string()], "{column}");
    }
}

/// #4411 review: the floor applies even when the plan hashes the repaired
/// column without its floor, so opening a copy never changes its digest.
#[test]
fn a_completion_only_projection_still_applies_the_floor() {
    let dir = TempDir::new("projection");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 1);
    seed_legacy_timestamps(&src);
    copy_store(&src, &dst);
    drop(ReadStore::open(Some(&dst)).unwrap());
    let (ca, cb) = (
        open_for_digest(&src).unwrap(),
        open_for_digest(&dst).unwrap(),
    );
    let mut plan = DigestPlan::full(&schema_info(&ca).unwrap());
    plan.tables.retain(|t, _| t == "user_tasks");
    plan.tables.insert(
        "user_tasks".to_string(),
        ["key", "completion_date_ms"]
            .iter()
            .map(|c| c.to_string())
            .collect(),
    );
    let (a, b) = (digest(&ca, &plan).unwrap(), digest(&cb, &plan).unwrap());
    assert_eq!(a.compare(&b), HistoryComparison::FullMatch);
}

/// #4411 review: a creation stored as a `REAL` past `i64::MAX` with a wrapped
/// completion is repaired in one pass, so a second open changes nothing and
/// the unrepaired copy digests as the opened one.
#[test]
fn the_repair_is_a_fixed_point_after_one_open() {
    let dir = TempDir::new("fixed-point");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 1);
    exec(
        &src,
        "INSERT INTO user_tasks (key, instance_key, element_instance_key, element_id, \
         state, created_at_ms, process_definition_id, process_definition_key, \
         process_definition_version, completion_date_ms) VALUES \
         (8, 10, 18, 'h', 1, 9223372036854775808.0, 'p', '1', 1, -1);",
    );
    copy_store(&src, &dst);
    drop(ReadStore::open(Some(&dst)).unwrap());
    let completion = |p: &Path| -> rusqlite::types::Value {
        Connection::open(p)
            .unwrap()
            .query_row(
                "SELECT completion_date_ms FROM user_tasks WHERE key = 8",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let once = completion(&dst);
    assert_eq!(
        once,
        rusqlite::types::Value::Real(9_223_372_036_854_775_808.0),
        "first open did not lift the completion to the REAL floor"
    );
    drop(ReadStore::open(Some(&dst)).unwrap());
    assert_eq!(completion(&dst), once, "second open changed the row");
    let (a, b) = digest_pair(&src, &dst);
    assert_eq!(a.compare(&b), HistoryComparison::FullMatch);
}

/// #4418: two releases at one schema version may hash by different rules. The
/// full plan is not comparable then; the check falls back to the projection
/// without the repaired columns, and agreement is only partial.
#[test]
fn different_hashing_rules_at_one_schema_version_use_the_normalized_plan() {
    let dir = TempDir::new("rules");
    let (src, dst) = (dir.file("src.sqlite"), dir.file("dst.sqlite"));
    seeded_store(&src, 3);
    seed_legacy_timestamps(&src);
    copy_store(&src, &dst);
    let (ca, cb) = (
        open_for_digest(&src).unwrap(),
        open_for_digest(&dst).unwrap(),
    );
    let ours = schema_info(&ca).unwrap();
    let theirs = SchemaInfo {
        digest_rules: HISTORY_DIGEST_RULES + 1,
        ..schema_info(&cb).unwrap()
    };
    let plan = DigestPlan::between(&ours, &theirs).unwrap();
    assert_eq!(
        plan,
        DigestPlan::between(&theirs, &ours).unwrap(),
        "the plan is symmetric"
    );
    let repaired: BTreeSet<NotCompared> = UNGATED_REPAIRS
        .iter()
        .map(|r| NotCompared::Column(r.table.to_string(), r.column.to_string()))
        .collect();
    let (a, b) = (digest(&ca, &plan).unwrap(), digest(&cb, &plan).unwrap());
    assert_eq!(
        a.compare(&b),
        HistoryComparison::PartialMatch {
            not_compared: repaired
        }
    );
    // An incomplete copy is still incomparable, whatever the rules.
    let mut incomplete = theirs;
    incomplete.tables.remove("sequence_flows_taken");
    assert_eq!(DigestPlan::between(&ours, &incomplete), None);
}

/// #4418: pins what [`HISTORY_DIGEST_RULES`] stands for. The fixture is raw
/// SQL, not the store's schema, so only a rules change can move the digests.
#[test]
fn the_hashing_rules_are_pinned() {
    const HINT: &str = "the full digest's hashing rules changed: bump HISTORY_DIGEST_RULES \
                        (read-model/src/digest.rs) and pin the new values here";
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE meta (k TEXT PRIMARY KEY, v INTEGER); \
         INSERT INTO meta VALUES ('schema_version', 1), ('exported_position', 1); \
         CREATE TABLE plain (i, r, t, b, n); \
         INSERT INTO plain VALUES (-7, 1.5, 'text', x'00ff', NULL), (1, 0.0, '', x'', NULL); \
         CREATE TABLE jobs (key INTEGER, lease_token TEXT); \
         CREATE TABLE jobs_cold (key INTEGER, lease_token TEXT); \
         INSERT INTO jobs VALUES (1, '5'); \
         INSERT INTO jobs_cold VALUES (2, NULL); \
         CREATE TABLE incidents (key INTEGER, created_at_ms INTEGER); \
         INSERT INTO incidents VALUES (1, 7), (2, -1); \
         CREATE TABLE user_tasks (key INTEGER, created_at_ms INTEGER, \
         completion_date_ms INTEGER); \
         INSERT INTO user_tasks VALUES (1, 5, NULL), (2, -1, 5000), (3, 9, 3), (4, 9, -4);",
    )
    .unwrap();
    let d = digest(&conn, &DigestPlan::full(&schema_info(&conn).unwrap())).unwrap();
    let got: Vec<(String, String)> = d
        .tables
        .iter()
        .map(|t| (t.table.clone(), format!("{:032x}", t.digest)))
        .collect();
    let pinned = [
        ("incidents", "67dec09e890daf932e41f2d0c5851986"),
        ("jobs", "ecf7f15f953d1bf10cbbb824f8b3ab2a"),
        ("plain", "38d0e7befc930c44d76796712d5a1564"),
        ("user_tasks", "9158cc8ba064be16be75b8a75749c36d"),
    ]
    .map(|(t, h)| (t.to_string(), h.to_string()));
    assert_eq!(got, pinned, "{HINT}");

    // The declared lists are rules too, for tables the fixture lacks.
    let repairs: Vec<_> = UNGATED_REPAIRS
        .iter()
        .map(|r| (r.table, r.column, r.floor))
        .collect();
    assert_eq!(
        repairs,
        [
            ("incidents", "created_at_ms", None),
            ("user_tasks", "created_at_ms", None),
            ("user_tasks", "completion_date_ms", Some("created_at_ms")),
        ],
        "{HINT}"
    );
    assert_eq!(MERGED_TABLES, [("jobs", "jobs_cold")], "{HINT}");
    assert_eq!(HISTORY_DIGEST_RULES, 1, "pin the new rules' values above");
}
