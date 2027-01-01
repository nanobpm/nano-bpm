//! A deliberate crash point ends the process as a kill does, which the server
//! harnesses accept; a real abort still fails their tests (#4891).
//!
//! Runs on Windows too (`.github/workflows/raft-windows.yml`), where the two
//! differ only by exit code.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

/// Its own tests run here too: how it reports the crash of a child it has reaped.
#[path = "../../../tests/support/reaping_guard.rs"]
mod reaping_guard;
#[allow(dead_code, reason = "only the crash classification is used here")]
#[path = "../../../tests/server_guard/mod.rs"]
mod server_guard;

use std::process::{Command, ExitStatus};

use nano_server_storage::handover::{CRASH_ENV, DEBUG_ENV, crash_point};

const POINT: &str = "crash-point-test";
/// Set in the child process: how it ends.
const END_ENV: &str = "NANOBPMN_TEST_CRASH_POINT_END";

/// How this test binary ends when it runs only `test`, with `end` set.
fn run_child(test: &str, end: &str) -> ExitStatus {
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(END_ENV, end)
        .env(DEBUG_ENV, "1")
        .env(CRASH_ENV, POINT)
        .output()
        .unwrap();
    assert!(!out.status.success(), "the child must not survive: {out:?}");
    out.status
}

#[test]
fn a_crash_point_is_a_kill_and_an_abort_is_a_crash() {
    match std::env::var(END_ENV).as_deref() {
        Ok("crash point") => crash_point(POINT),
        Ok("abort") => std::process::abort(),
        _ => {
            let this = "a_crash_point_is_a_kill_and_an_abort_is_a_crash";
            let killed = run_child(this, "crash point");
            assert!(!server_guard::crashed(killed), "{killed}");
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(killed.signal(), Some(libc::SIGKILL));
            }
            #[cfg(windows)]
            assert_eq!(killed.code(), Some(1));

            let aborted = run_child(this, "abort");
            assert!(server_guard::crashed(aborted), "{aborted}");
        }
    }
}
