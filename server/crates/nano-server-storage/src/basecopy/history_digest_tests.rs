use std::path::Path;

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::digest::{open_for_digest, schema_info};
use rusqlite::{Connection, params};

use super::*;

/// A source read model with `n` finished instances, at position 42, that
/// claims schema version `version` (an older release than this build).
fn source_store(path: &Path, n: i64, version: i64) {
    drop(ReadStore::open(Some(path)).unwrap());
    let conn = Connection::open(path).unwrap();
    for i in 0..n {
        conn.execute(
            "INSERT INTO process_instances (key, process_id, process_definition_id, \
             process_definition_key, version, state, start_date_ms, has_incident, tags, \
             end_date_ms) VALUES (?1, 'p', 'p', '9000', 1, 1, ?2, 0, '[]', ?3)",
            params![i + 1, 1_000 + i, 2_000 + i],
        )
        .unwrap();
    }
    conn.execute_batch(&format!(
        "INSERT INTO meta (k, v) VALUES ('exported_position', 42) \
           ON CONFLICT(k) DO UPDATE SET v = excluded.v; \
         UPDATE meta SET v = {version} WHERE k = 'schema_version';"
    ))
    .unwrap();
}

/// The source's digest, taken as the base copy takes it: on a pinned snapshot.
fn pinned_digest(path: &Path) -> CopyDigest {
    let mut conn = open_for_digest(path).unwrap();
    conn.execute_batch("BEGIN DEFERRED").unwrap();
    let d = digest_pinned(&mut conn, &mut BTreeMap::new(), || None).unwrap();
    conn.execute_batch("COMMIT").unwrap();
    d
}

fn copy_of(from: &Path, to: &Path) {
    let conn = open_for_digest(from).unwrap();
    conn.execute("VACUUM INTO ?1", [to.to_str().unwrap()])
        .unwrap();
}

fn exec(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap();
}

struct Setup {
    source: std::path::PathBuf,
    copy: std::path::PathBuf,
    recorded: CopyDigest,
}

/// A source one schema older than the cut that rewrites
/// `process_instances.end_date_ms` (v45), and a faithful copy of it.
fn setup(tag: &str) -> Setup {
    let dir = crate::basecopy::tests::temp_dir(tag);
    std::fs::create_dir_all(&dir).unwrap();
    let (source, copy) = (dir.join("src.sqlite"), dir.join("copy.sqlite"));
    source_store(&source, 20, 44);
    let recorded = pinned_digest(&source);
    copy_of(&source, &copy);
    Setup {
        source,
        copy,
        recorded,
    }
}

/// The schema of a read model this build creates (the standby's release).
fn current_schema(tag: &str) -> SchemaInfo {
    let dir = crate::basecopy::tests::temp_dir(tag);
    std::fs::create_dir_all(&dir).unwrap();
    let p = dir.join("current.sqlite");
    drop(ReadStore::open(Some(&p)).unwrap());
    schema_info(&open_for_digest(&p).unwrap()).unwrap()
}

/// The standby's newer release leaves `end_date_ms` out of the comparison
/// after the copy, so only the base-copy check can catch it there.
fn assert_end_date_left_out_across_versions(s: &Setup) {
    let current = current_schema("hd-current");
    assert!(current.version > s.recorded.schema_version);
    let left_out = cross_version_not_compared(&s.recorded.schema_info(), &current).unwrap();
    assert!(
        left_out.contains(&NotCompared::Column(
            "process_instances".into(),
            "end_date_ms".into()
        )),
        "{left_out:?}"
    );
}

#[test]
fn a_faithful_copy_passes_the_full_digest() {
    let s = setup("hd-faithful");
    check_copy(&s.copy, &s.recorded).unwrap();
    // The source itself digests the same outside the pin.
    check_copy(&s.source, &s.recorded).unwrap();
}

/// #4422: a source rolled back to a release that predates a derived lookup
/// table records it as history; the check and the coverage ignore it.
#[test]
fn a_derived_table_recorded_by_an_older_source_is_ignored() {
    let mut s = setup("hd-derived");
    let t = "qx_agent_instance_element_keys".to_string();
    s.recorded.schema.insert(
        t.clone(),
        BTreeSet::from(["agent_instance_key".to_string()]),
    );
    s.recorded.tables.push(CopyTableDigest {
        table: t.clone(),
        rows: 1,
        digest: format!("{:032x}", 1),
    });
    check_copy(&s.copy, &s.recorded).unwrap();
    let cov = history_coverage(&s.recorded, &current_schema("hd-derived-cur"));
    assert!(!cov.not_compared.contains(&t), "{:?}", cov.not_compared);
}

#[test]
fn a_shifted_end_date_fails_the_base_copy_check_across_versions() {
    let s = setup("hd-end-date");
    assert_end_date_left_out_across_versions(&s);
    exec(
        &s.copy,
        "UPDATE process_instances SET end_date_ms = end_date_ms + 1 WHERE key = 7",
    );
    let err = check_copy(&s.copy, &s.recorded).unwrap_err();
    assert!(err.contains("process_instances"), "{err}");
}

#[test]
fn a_missing_row_fails_the_base_copy_check_across_versions() {
    let s = setup("hd-missing-row");
    assert_end_date_left_out_across_versions(&s);
    exec(&s.copy, "DELETE FROM process_instances WHERE key = 3");
    let err = check_copy(&s.copy, &s.recorded).unwrap_err();
    assert!(err.contains("process_instances"), "{err}");
}

#[test]
fn a_migrated_copy_fails_the_base_copy_check() {
    // The check runs before the standby migrates: once migrated, the copy no
    // longer has the schema the source digested.
    let s = setup("hd-migrated");
    drop(ReadStore::open(Some(&s.copy)).unwrap());
    let err = check_copy(&s.copy, &s.recorded).unwrap_err();
    assert!(err.contains("schema"), "{err}");
}

#[test]
fn a_recorded_digest_round_trips_through_the_manifest() {
    let s = setup("hd-serde");
    let raw = serde_json::to_vec(&s.recorded).unwrap();
    let back: CopyDigest = serde_json::from_slice(&raw).unwrap();
    assert_eq!(back, s.recorded);
    check_copy(&s.copy, &back).unwrap();
}

#[test]
fn readiness_names_what_the_cross_version_check_leaves_out() {
    let s = setup("hd-coverage");
    let cov = history_coverage(&s.recorded, &current_schema("hd-coverage-cur"));
    assert!(cov.comparable);
    assert_eq!(cov.base_copy_verified_at, 42);
    assert_eq!(cov.source_schema_version, 44);
    assert!(
        cov.not_compared
            .contains(&"process_instances.end_date_ms".to_string()),
        "{:?}",
        cov.not_compared
    );
    // At one schema version nothing is left out.
    let same = history_coverage(&s.recorded, &s.recorded.schema_info());
    assert!(same.comparable && same.not_compared.is_empty());
}

#[test]
fn readiness_across_the_deletion_reconcile_is_incomparable() {
    let s = setup("hd-incomparable");
    let mut old = s.recorded.clone();
    old.schema_version = 29;
    let cov = history_coverage(&old, &current_schema("hd-incomparable-cur"));
    assert!(!cov.comparable);
    assert!(cov.not_compared.contains(&"process_instances".to_string()));
}

/// ADR 0074 (a): the digest scan holds every store pinned, so the WAL budget
/// is enforced during the scan, not only once the backup starts (#4448).
#[test]
fn a_wal_past_the_budget_interrupts_the_digest_scan() {
    let dir = crate::basecopy::tests::temp_dir("digest-wal-budget");
    std::fs::create_dir_all(&dir).unwrap();
    let source = dir.join("source.sqlite");
    source_store(&source, 5_000, 44);
    let checks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = std::sync::Arc::clone(&checks);
    let mut conn = open_for_digest(&source).unwrap();
    conn.execute_batch("BEGIN DEFERRED").unwrap();
    let err = digest_pinned(&mut conn, &mut BTreeMap::new(), move || {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some("base copy aborted: WAL past the budget".to_string())
    })
    .unwrap_err();
    assert!(err.contains("budget"), "{err}");
    assert_eq!(checks.load(std::sync::atomic::Ordering::SeqCst), 1);
    // The handler is removed: a later scan on the same connection runs clean.
    assert!(digest_pinned(&mut conn, &mut BTreeMap::new(), || None).is_ok());
}

/// #4418: a copy digested under other hashing rules is refused by name, not
/// reported as history that differs.
#[test]
fn a_copy_digested_under_other_hashing_rules_is_refused_by_name() {
    let mut s = setup("hd-rules");
    s.recorded.digest_rules = HISTORY_DIGEST_RULES + 1;
    // Other rules hash the same history to other values.
    for t in &mut s.recorded.tables {
        t.digest = format!("{:032x}", 1);
    }
    let err = check_copy(&s.copy, &s.recorded).unwrap_err();
    assert!(err.contains("hashing rules"), "{err}");
    assert!(!err.contains("differs"), "{err}");
    // At one schema version, coverage names the columns only full rules cover.
    let ours = SchemaInfo {
        digest_rules: HISTORY_DIGEST_RULES,
        ..s.recorded.schema_info()
    };
    let cov = history_coverage(&s.recorded, &ours);
    assert!(cov.comparable);
    assert!(
        cov.not_compared
            .contains(&"incidents.created_at_ms".to_string()),
        "{:?}",
        cov.not_compared
    );
}

/// #4418: manifests written before the rules were recorded used rules 1.
#[test]
fn a_manifest_without_hashing_rules_reads_as_rules_1() {
    let s = setup("hd-no-rules");
    let mut raw = serde_json::to_value(&s.recorded).unwrap();
    assert!(
        raw.as_object_mut()
            .unwrap()
            .remove("digest_rules")
            .is_some()
    );
    let back: CopyDigest = serde_json::from_value(raw).unwrap();
    assert_eq!(back.digest_rules, 1);
}

/// A long read of a history file stops too, not only one of the hot store.
#[test]
fn a_scan_of_another_file_is_interrupted() {
    let mut hot = Connection::open_in_memory().unwrap();
    let mut file = Connection::open_in_memory().unwrap();
    let count = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) \
                 SELECT COUNT(*) FROM n";
    let read = |_: &Connection, files: &[&Connection]| {
        files[0].query_row(count, [], |r| r.get::<_, i64>(0))
    };
    let stop = || Some("over budget".to_string());
    let stopped = rm_digest::interruptible_all(&mut hot, &mut [&mut file], stop, read);
    assert_eq!(stopped.unwrap_err(), "over budget");
    // The connection is not left with the handler.
    assert_eq!(read(&hot, &[&file]).unwrap(), 100_000);
}
