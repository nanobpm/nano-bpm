use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use super::ensure_data_dir;

static COUNTER: AtomicU32 = AtomicU32::new(0);

/// A unique, non-existent path under the system temp dir. Caller owns cleanup.
fn scratch(suffix: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "nanobpm-ddir-{}-{}-{}",
        std::process::id(),
        n,
        suffix
    ))
}

#[test]
fn existing_directory_is_accepted() {
    let dir = scratch("existing");
    std::fs::create_dir(&dir).unwrap();
    assert!(ensure_data_dir(&dir).is_ok());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn single_missing_level_is_created() {
    let dir = scratch("leaf");
    assert!(!dir.exists());
    assert!(ensure_data_dir(&dir).is_ok());
    assert!(dir.is_dir());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn multi_level_missing_path_is_rejected() {
    let base = scratch("missing-parent");
    let deep = base.join("a").join("b");
    let err = ensure_data_dir(&deep).expect_err("should reject a missing parent");
    assert!(err.contains("neither does its parent"), "got: {err}");
    // Nothing should have been created.
    assert!(!base.exists());
}

#[test]
fn path_pointing_at_a_file_is_rejected() {
    let file = scratch("not-a-dir");
    std::fs::write(&file, b"x").unwrap();
    let err = ensure_data_dir(&file).expect_err("a file is not a usable data dir");
    assert!(err.contains("not a directory"), "got: {err}");
    std::fs::remove_file(&file).ok();
}
