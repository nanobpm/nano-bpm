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
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "lock_child_probe", "--nocapture"])
        .env("NANO_ARCHIVE_LOCK_PROBE_DIR", &dir)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .spawn()
        .unwrap();
    // Bounded teardown: a child that hangs (e.g. blocking on the lock instead
    // of failing fast) is killed and the test fails loudly, never hangs.
    let mut pipe = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut s = String::new();
        std::io::Read::read_to_string(&mut pipe, &mut s).ok();
        s
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let status = loop {
        if let Some(st) = child.try_wait().unwrap() {
            break st;
        }
        if std::time::Instant::now() >= deadline {
            child.kill().ok();
            child.wait().ok();
            panic!("lock probe child did not exit within 30s");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let stdout = reader.join().unwrap();
    assert!(status.success(), "{stdout}");
    assert!(stdout.contains("1 passed"), "{stdout}");
    std::fs::remove_dir_all(&dir).ok();
}
