//! Cross-process shard lock (#2677).
//!
//! Spawning a child copies every open fd of this process into it until the
//! child execs, including any `.lock-p*` flock another test holds. So the
//! spawning test lives in this dedicated binary, which runs no other archive
//! test, instead of in the crate's unit-test binary, where it would race
//! every drop-then-reopen test.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::{Path, PathBuf};

use nano_server_storage::history_archive::{DEFAULT_SEGMENT_BYTES, DirArchive};

fn tmp(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "nano-hist-archive-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Child half of the cross-process test: opens the shard and reports.
#[test]
fn lock_child_probe() {
    let Ok(dir) = std::env::var("NANO_ARCHIVE_LOCK_PROBE_DIR") else {
        return;
    };
    let res = DirArchive::open(Path::new(&dir), 0, DEFAULT_SEGMENT_BYTES);
    assert!(res.is_err(), "second process must be refused");
}

#[test]
fn a_second_process_on_the_same_shard_fails_fast() {
    let dir = tmp("lock-proc");
    let _held = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "lock_child_probe", "--nocapture"])
        .env("NANO_ARCHIVE_LOCK_PROBE_DIR", &dir)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}");
    assert!(stdout.contains("1 passed"), "{stdout}");
    std::fs::remove_dir_all(&dir).ok();
}
