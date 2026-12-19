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

/// #3051 review: the coverage measure holds only a `Weak` store, so a hung
/// archive read cannot keep the store (and the pruner) alive after shutdown;
/// once the store is gone the measure is a no-op, and while it lives the
/// boundary is recorded.
#[test]
fn coverage_measure_holds_only_a_weak_store() {
    use std::sync::Arc;

    use super::{ReadStore, record_deletion_coverage_boundary};

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(ReadStore::open(None).unwrap());
    let weak = Arc::downgrade(&store);
    assert!(
        store
            .bind_instance_history_deletion_coverage_archive(7)
            .unwrap()
    );
    let pending = store.instance_history_deletion_boundary_pending().unwrap();
    record_deletion_coverage_boundary(&weak, dir.path(), 0);
    if pending {
        assert!(!store.instance_history_deletion_boundary_pending().unwrap());
    }
    assert_eq!(Arc::strong_count(&store), 1);
    drop(store);
    // The store is gone: nothing to record, and nothing panics.
    record_deletion_coverage_boundary(&weak, dir.path(), 0);
}
