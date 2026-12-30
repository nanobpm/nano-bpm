//! Guard (#4891): a server that crashes fails the test that started it.
//!
//! The server under test aborts when a Raft core task panics
//! (`openraft/abort-on-core-panic`). Its cluster can keep working without it,
//! so only the exit status tells, and every harness must check it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

#[allow(dead_code, reason = "only the exit check is exercised here")]
mod server_guard;

use std::path::PathBuf;

/// The panic message of a test that stops a "server" running `script`, once
/// the script has ended (`ends`) or while it still runs.
#[cfg(unix)]
fn stop_after(script: &str, ends: bool) -> Option<String> {
    use std::os::unix::process::CommandExt;
    use std::time::{Duration, Instant};
    let child = std::process::Command::new("sh")
        .args(["-c", script])
        .process_group(0)
        .spawn()
        .unwrap();
    let mut guard = server_guard::ServerGuard::new(child);
    let started = Instant::now();
    while ends && guard.exited().is_none() {
        assert!(started.elapsed() < Duration::from_secs(30), "never ended");
        std::thread::sleep(Duration::from_millis(10));
    }
    let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(guard)));
    stopped
        .err()
        .map(|p| p.downcast_ref::<String>().cloned().unwrap_or_default())
}

#[cfg(unix)]
#[test]
fn a_crashed_server_fails_its_test() {
    for signal in ["ABRT", "SEGV", "BUS", "ILL", "FPE", "TRAP"] {
        let failure = stop_after(&format!("ulimit -c 0; kill -{signal} $$"), true)
            .unwrap_or_else(|| panic!("SIG{signal} went unnoticed"));
        assert!(failure.contains("a server crashed"), "{signal}: {failure}");
    }
}

#[cfg(unix)]
#[test]
fn an_ordinary_end_does_not_fail_the_test() {
    // Stopped by the harness, killed (crash-point hooks), told to stop, done,
    // and refused to start.
    assert_eq!(stop_after("sleep 30", false), None);
    for script in ["kill -KILL $$", "kill -TERM $$", "exit 0", "exit 2"] {
        assert_eq!(stop_after(script, true), None, "{script}");
    }
}

/// A test that already fails keeps its own message: a second panic while
/// unwinding would abort the whole test binary.
#[cfg(unix)]
#[test]
fn a_crash_does_not_hide_the_failure_of_its_test() {
    use std::os::unix::process::ExitStatusExt;
    struct Reaped;
    impl Drop for Reaped {
        fn drop(&mut self) {
            server_guard::check_exit(Ok(std::process::ExitStatus::from_raw(libc::SIGABRT)));
        }
    }
    let failed = std::panic::catch_unwind(|| {
        let _reaped = Reaped;
        panic!("the test's own failure");
    });
    let message = failed.unwrap_err();
    assert_eq!(
        message.downcast_ref::<&str>(),
        Some(&"the test's own failure")
    );
}

/// Every Rust source under `tests/` but this one, with its path.
fn harness_sources() -> Vec<(PathBuf, String)> {
    let mut stack = vec![PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests")];
    let mut sources = Vec::new();
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|x| x == "rs")
                && !path.ends_with("server_exit_guard.rs")
            {
                let source = std::fs::read_to_string(&path).unwrap();
                sources.push((path, source));
            }
        }
    }
    assert!(sources.len() > 20, "the scan found the test sources");
    sources
}

/// Servers lead their own process group, so a harness that stops one itself
/// kills that group. Doing so outside `ServerGuard` is how the exit status of
/// a crashed server got lost.
#[test]
fn every_harness_stops_its_servers_through_the_guard() {
    let own: Vec<_> = harness_sources()
        .into_iter()
        .filter(|(path, source)| {
            !path.ends_with("server_guard/mod.rs")
                && source.contains("libc::kill(-")
                && source.contains("libc::SIGKILL")
                && !source.contains("server_guard::check_exit(")
        })
        .map(|(path, _)| path)
        .collect();
    assert!(
        own.is_empty(),
        "these stop servers without checking how they ended; use server_guard::ServerGuard: \
         {own:?}"
    );
}

/// Struct fields drop in declaration order. A directory field before the
/// servers is deleted while they run, and they abort on the missing storage.
#[test]
fn a_harness_deletes_its_directory_after_its_servers() {
    let mut early = Vec::new();
    for (path, source) in harness_sources() {
        let mut lines = source.lines().map(str::trim).peekable();
        while let Some(line) = lines.next() {
            let field = line.ends_with(": tempfile::TempDir,") || line.ends_with(": ScratchDir,");
            if field && lines.peek().is_some_and(|next| *next != "}") {
                early.push(format!("{}: {line}", path.display()));
            }
        }
    }
    assert!(
        early.is_empty(),
        "make the directory the last field, so the servers stop first: {early:?}"
    );
}
