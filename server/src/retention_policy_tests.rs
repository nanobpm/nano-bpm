use std::path::PathBuf;

use super::{
    ArchiveTarget, RetentionCfg, cold_source, history_archive_identity, parse_cold_reads,
    resolve_archive_target, resolve_retention,
};

#[test]
fn archive_reads_stay_on_when_retention_is_off() {
    use nano_server_storage::history_cold::ColdSource;
    // Retention off with an archive dir: nothing is pruned…
    assert_eq!(
        resolve_retention(Some("off"), 0, Some("/arch"), None, None, BUDGET),
        RetentionCfg::Off
    );
    // …but what was archived before stays readable.
    let target = resolve_archive_target(Some("/arch"), None);
    assert_eq!(
        cold_source(target.as_ref(), true, no_secret),
        ColdSource::Dir(PathBuf::from("/arch"))
    );
    assert_eq!(cold_source(None, true, no_secret), ColdSource::Off);
    // An exporter-held archive is read through nano-exporter (#2678), with
    // the secret resolved for that endpoint.
    assert_eq!(
        cold_source(
            resolve_archive_target(None, Some("http://x/archive")).as_ref(),
            true,
            |ep| Some(format!("secret-for-{ep}"))
        ),
        ColdSource::Exporter(nano_server_storage::history_cold::ExporterSource {
            endpoint: "http://x/archive".to_string(),
            secret: Some("secret-for-http://x/archive".to_string()),
        })
    );
}

fn no_secret(_: &str) -> Option<String> {
    None
}

#[test]
fn cold_reads_are_off_by_default() {
    use nano_server_storage::history_cold::ColdSource;
    let target = resolve_archive_target(Some("/arch"), None);
    for v in [
        None,
        Some(""),
        Some("0"),
        Some("false"),
        Some("off"),
        Some("bogus"),
    ] {
        assert!(!parse_cold_reads(v), "{v:?} must not enable cold reads");
        assert_eq!(
            cold_source(target.as_ref(), parse_cold_reads(v), no_secret),
            ColdSource::Disabled
        );
    }
    // An exporter-held archive is hot-only too (404, not 503) while off.
    assert_eq!(
        cold_source(
            resolve_archive_target(None, Some("http://x")).as_ref(),
            false,
            no_secret
        ),
        ColdSource::Disabled
    );
    for v in ["1", "true", "ON", " yes "] {
        assert!(parse_cold_reads(Some(v)), "{v:?} enables cold reads");
    }
}

const BUDGET: u64 = 4096;

fn archive(dir: &str) -> RetentionCfg {
    RetentionCfg::Archive {
        total_high_bytes: BUDGET,
        target: ArchiveTarget::Dir(PathBuf::from(dir)),
    }
}

#[test]
fn unset_without_archive_target_never_deletes() {
    // #1781: the old default (adaptive) silently deleted history.
    assert_eq!(
        resolve_retention(None, 0, None, None, None, BUDGET),
        RetentionCfg::Off
    );
    assert_eq!(
        resolve_retention(None, 0, Some("  "), None, None, BUDGET),
        RetentionCfg::Off
    );
}

#[test]
fn unset_with_archive_target_defaults_to_archive() {
    assert_eq!(
        resolve_retention(None, 0, Some("/nas/history"), None, None, BUDGET),
        archive("/nas/history")
    );
    // The archive target wins over a legacy drop cap when the mode is unset.
    assert_eq!(
        resolve_retention(None, 500, Some("/nas/history"), None, None, BUDGET),
        archive("/nas/history")
    );
}

#[test]
fn archive_without_target_resolves_to_off_not_drop() {
    assert_eq!(
        resolve_retention(Some("archive"), 0, None, None, None, BUDGET),
        RetentionCfg::Off
    );
    assert_eq!(
        resolve_retention(Some("ARCHIVE"), 0, Some("/a"), None, None, BUDGET),
        archive("/a")
    );
}

fn exporter(ep: &str) -> RetentionCfg {
    RetentionCfg::Archive {
        total_high_bytes: BUDGET,
        target: ArchiveTarget::Exporter(ep.to_string()),
    }
}

#[test]
fn exporter_endpoint_is_an_archive_target() {
    // #2271: nano-exporter as the archive target.
    let ep = "https://exporter:9700/archive";
    assert_eq!(
        resolve_retention(None, 0, None, Some(ep), None, BUDGET),
        exporter(ep)
    );
    assert_eq!(
        resolve_retention(Some("archive"), 0, None, Some(ep), None, BUDGET),
        exporter(ep)
    );
    // Blank endpoint is no target: never a silent drop.
    assert_eq!(
        resolve_retention(Some("archive"), 0, None, Some("  "), None, BUDGET),
        RetentionCfg::Off
    );
    // Both set: the directory wins.
    assert_eq!(
        resolve_retention(None, 0, Some("/a"), Some(ep), None, BUDGET),
        archive("/a")
    );
}

#[test]
fn s3_bucket_is_an_archive_target_between_dir_and_exporter() {
    // #2270: S3-compatible object storage as the archive target.
    let cfg = nano_server_storage::history_archive_s3::S3Config::from_lookup(|k| match k {
        "NANOBPMN_HISTORY_ARCHIVE_S3_BUCKET" => Some("b".into()),
        "NANOBPMN_HISTORY_ARCHIVE_S3_ACCESS_KEY_ID" => Some("k".into()),
        "NANOBPMN_HISTORY_ARCHIVE_S3_SECRET_ACCESS_KEY" => Some("s".into()),
        _ => None,
    })
    .unwrap()
    .unwrap();
    let s3 = RetentionCfg::Archive {
        total_high_bytes: BUDGET,
        target: ArchiveTarget::S3(cfg.clone()),
    };
    let ep = "https://exporter:9700/archive";
    assert_eq!(
        resolve_retention(None, 0, None, None, Some(cfg.clone()), BUDGET),
        s3
    );
    assert_eq!(
        resolve_retention(
            Some("archive"),
            0,
            None,
            Some(ep),
            Some(cfg.clone()),
            BUDGET
        ),
        s3
    );
    assert_eq!(
        resolve_retention(None, 0, Some("/a"), None, Some(cfg.clone()), BUDGET),
        archive("/a")
    );
    assert_eq!(
        resolve_retention(Some("off"), 0, None, None, Some(cfg), BUDGET),
        RetentionCfg::Off
    );
}

#[test]
fn explicit_off_disables_pruning() {
    for v in ["off", "none", "disabled", "0"] {
        assert_eq!(
            resolve_retention(Some(v), 500, Some("/a"), None, None, BUDGET),
            RetentionCfg::Off
        );
    }
}

#[test]
fn drop_is_explicit_opt_in_and_legacy_adaptive_aliases_it() {
    for v in ["drop", "adaptive", "auto", "dynamic"] {
        assert_eq!(
            resolve_retention(Some(v), 0, Some("/a"), None, None, BUDGET),
            RetentionCfg::Drop {
                total_high_bytes: BUDGET
            }
        );
    }
}

#[test]
fn positive_max_instances_takes_the_fixed_cap() {
    assert_eq!(
        resolve_retention(None, 500, None, None, None, BUDGET),
        RetentionCfg::Fixed(500)
    );
}

#[test]
fn unrecognised_value_falls_through_to_the_default() {
    assert_eq!(
        resolve_retention(Some("bogus"), 0, None, None, None, BUDGET),
        RetentionCfg::Off
    );
}

/// #3051: a relative archive directory is fingerprinted as the absolute path
/// it names at startup, so a restart from another working directory (another
/// archive) cannot reuse a coverage boundary measured in the first one.
#[test]
fn relative_archive_dir_resolves_against_the_startup_working_directory() {
    let cwd = std::env::current_dir().expect("cwd");
    assert_eq!(
        resolve_archive_target(Some(" archive "), Some("http://x/archive")),
        Some(ArchiveTarget::Dir(cwd.join("archive")))
    );
    assert_eq!(
        resolve_archive_target(Some("/arch"), None),
        Some(ArchiveTarget::Dir(PathBuf::from("/arch")))
    );
}

/// #3051 review: a symlinked archive directory is pinned to its target, so
/// retargeting the symlink to another archive between restarts changes the
/// archive identity instead of reusing a boundary counted in the first one.
#[cfg(unix)]
#[test]
fn symlinked_archive_dir_identity_follows_the_symlink_target() {
    let root = tempfile::tempdir().expect("tempdir");
    let a = root.path().join("a");
    let b = root.path().join("b");
    std::fs::create_dir(&a).expect("a");
    std::fs::create_dir(&b).expect("b");
    let link = root.path().join("archive");
    let link_str = link.to_str().expect("utf-8");
    std::os::unix::fs::symlink(&a, &link).expect("symlink a");
    let first = resolve_archive_target(Some(link_str), None).expect("target");
    assert_eq!(
        first,
        ArchiveTarget::Dir(std::fs::canonicalize(&a).expect("canon a"))
    );
    std::fs::remove_file(&link).expect("unlink");
    std::os::unix::fs::symlink(&b, &link).expect("symlink b");
    let second = resolve_archive_target(Some(link_str), None).expect("target");
    assert_eq!(
        second,
        ArchiveTarget::Dir(std::fs::canonicalize(&b).expect("canon b"))
    );
    assert_ne!(
        history_archive_identity(Some(&first)),
        history_archive_identity(Some(&second))
    );
    // A not-yet-created directory under the symlink resolves through it.
    let nested = resolve_archive_target(Some(&format!("{link_str}/x/y")), None);
    assert_eq!(
        nested,
        Some(ArchiveTarget::Dir(
            std::fs::canonicalize(&b).expect("canon b").join("x/y")
        ))
    );
}

/// #3051: the archive identity stored with the coverage boundary tells
/// archives apart by kind and location, and is stable for one archive.
#[test]
fn archive_identity_distinguishes_archives() {
    let a = ArchiveTarget::Dir(PathBuf::from("/arch/a"));
    let b = ArchiveTarget::Dir(PathBuf::from("/arch/b"));
    let e = ArchiveTarget::Exporter("/arch/a".to_string());
    assert_eq!(
        history_archive_identity(Some(&a)),
        history_archive_identity(Some(&a.clone()))
    );
    assert_ne!(
        history_archive_identity(Some(&a)),
        history_archive_identity(Some(&b))
    );
    assert_ne!(
        history_archive_identity(Some(&a)),
        history_archive_identity(Some(&e))
    );
    assert_ne!(
        history_archive_identity(Some(&a)),
        history_archive_identity(None)
    );
}

/// #3051 review: `Path::display()` is lossy, so two directories differing
/// only in invalid UTF-8 bytes must still get distinct archive identities;
/// a UTF-8 path keeps the identity it had (stored boundaries stay valid).
#[cfg(unix)]
#[test]
fn archive_identity_is_lossless_for_non_utf8_paths() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let a = ArchiveTarget::Dir(PathBuf::from(OsStr::from_bytes(b"/arch/\xff")));
    let b = ArchiveTarget::Dir(PathBuf::from(OsStr::from_bytes(b"/arch/\xfe")));
    assert_ne!(
        history_archive_identity(Some(&a)),
        history_archive_identity(Some(&b))
    );
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in "dir:/arch/a".bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    assert_eq!(
        history_archive_identity(Some(&ArchiveTarget::Dir(PathBuf::from("/arch/a")))),
        h
    );
}

/// A file-backed store whose deletion-coverage boundary is pending, as after
/// a v31 upgrade (the shape `pre_upgrade_archive_records_are_unavailable_after_a_v31_upgrade`
/// builds), bound to archive `id`.
fn pending_store(tmp: &tempfile::TempDir, id: u64) -> std::sync::Arc<super::ReadStore> {
    let db = tmp.path().join("read-model.sqlite");
    drop(super::ReadStore::open(Some(&db)).unwrap());
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE deleted_process_instances; \
             UPDATE meta SET v = 31 WHERE k = 'schema_version'; \
             UPDATE meta SET v = 5 WHERE k = 'exported_position'; \
             DELETE FROM meta WHERE k = 'instance_history_deletion_coverage_from_ms';",
        )
        .unwrap();
    }
    let store = std::sync::Arc::new(super::ReadStore::open(Some(&db)).unwrap());
    assert!(
        store
            .bind_instance_history_deletion_coverage_archive(id)
            .unwrap()
    );
    assert!(
        store.instance_history_deletion_boundary_pending().unwrap(),
        "an upgraded store awaits its boundary"
    );
    store
}

/// #3051 review: with a pending boundary the measure reads the manifest and
/// records the boundary.
#[test]
fn coverage_measure_records_a_pending_boundary() {
    let tmp = tempfile::tempdir().unwrap();
    let store = pending_store(&tmp, 7);
    let weak = std::sync::Arc::downgrade(&store);
    super::record_deletion_coverage_boundary(&weak, tmp.path(), 0);
    assert!(!store.instance_history_deletion_boundary_pending().unwrap());
}

/// #3051 review: the measure holds only a `Weak` store across the manifest
/// read, so the store can be dropped while a read is blocked (a hung
/// archive), and the measure then records nothing and does not panic.
#[test]
fn a_blocked_coverage_measure_never_keeps_the_store_alive() {
    use std::sync::{Arc, mpsc};

    let tmp = tempfile::tempdir().unwrap();
    let store = pending_store(&tmp, 7);
    let weak = Arc::downgrade(&store);
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let measure = std::thread::spawn(move || {
        super::record_deletion_coverage_boundary_with(&weak, 0, move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(0)
        });
    });
    entered_rx.recv().unwrap();
    // The read is in flight: only this test owns the store.
    assert_eq!(Arc::strong_count(&store), 1);
    let gone = Arc::downgrade(&store);
    drop(store);
    assert!(gone.upgrade().is_none(), "the store is released mid-read");
    release_tx.send(()).unwrap();
    measure.join().unwrap();
}

/// #3051 review: starting without an archive must not bind the shard (or
/// claim its tombstones for "no archive"), so enabling a real archive on a
/// later restart can still reclaim tombstones written under it.
#[test]
fn no_archive_then_first_archive_keeps_tombstones_reclaimable() {
    use nanobpmn_engine_core::Event;
    let store = super::ReadStore::open(None).unwrap();
    super::bind_deletion_coverage_archive(&store, 1, None);
    assert!(!store.instance_history_tombstones_reclaimable().unwrap());
    let a = ArchiveTarget::Dir(PathBuf::from("/arch/a"));
    super::bind_deletion_coverage_archive(&store, 1, Some(&a));
    store
        .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 5 }])
        .unwrap();
    assert!(store.instance_history_tombstones_reclaimable().unwrap());
}

/// #3051 review: a configured archive directory that cannot be resolved
/// must never fall through to a deleting policy (legacy fixed cap) nor to a
/// different archive target. Fail closed: no pruning.
#[cfg(unix)]
#[test]
fn unresolvable_archive_dir_never_selects_deletion() {
    let tmp = tempfile::tempdir().unwrap();
    // A regular file used as a directory component: canonicalize fails with
    // NotADirectory, not NotFound, so the dir cannot be resolved.
    let file = tmp.path().join("not-a-dir");
    std::fs::write(&file, b"x").unwrap();
    let bad = file.join("archive");
    let bad = bad.to_str().unwrap();
    assert_eq!(resolve_archive_target(Some(bad), None), None);
    assert_eq!(
        resolve_retention(None, 500, Some(bad), None, None, BUDGET),
        RetentionCfg::Off
    );
    assert_eq!(
        resolve_retention(
            Some("archive"),
            500,
            Some(bad),
            Some("http://x/a"),
            None,
            BUDGET
        ),
        RetentionCfg::Off
    );
    assert_eq!(
        resolve_retention(None, 0, Some(bad), Some("http://x/a"), None, BUDGET),
        RetentionCfg::Off
    );
}
