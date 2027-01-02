//! Shared helpers for the `tests/*.rs` end-to-end harnesses.
//!
//! Each harness is its own integration-test crate, so this `common/` directory is
//! a Rust module each one includes with `mod common;` — there is one canonical
//! implementation of the server-spawn stdio/process-group defaults, not three
//! copies that can drift apart (#1474).

// This module is compiled into every e2e harness that includes it, so it is a
// non-#[test] helper in a tests/ target: clippy.toml's `allow-unwrap-in-tests`
// does not reach it (same gap the harnesses document), so allow it here too.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helper module: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] code under tests/, including shared tests/common modules"
)]

use std::process::{Command, Stdio};

/// Path to the compiled server binary.
///
/// Resolved at runtime: under `cargo nextest run --archive-file` (CI's
/// `server (test)` job, #2422) the archive is extracted into a fresh target
/// dir, so the compile-time `CARGO_BIN_EXE_*` path (the build runner's
/// `server/target/...`) does not exist. nextest exports the remapped path as
/// `NEXTEST_BIN_EXE_<name>`; we prefer it and fall back to Cargo's baked path
/// for plain `cargo test` / non-archived runs.
pub fn server_bin() -> std::path::PathBuf {
    resolve_server_bin(std::env::var_os(
        "NEXTEST_BIN_EXE_nanobpm-gateway-rest-server",
    ))
}

/// [`server_bin`] for nano-exporter.
#[allow(dead_code, reason = "not every harness starts one")]
pub fn exporter_bin() -> std::path::PathBuf {
    resolve_bin(
        std::env::var_os("NEXTEST_BIN_EXE_nano-exporter"),
        env!("CARGO_BIN_EXE_nano-exporter"),
    )
}

/// Pure resolution kernel for [`server_bin`] (testable without env mutation).
pub fn resolve_server_bin(nextest: Option<std::ffi::OsString>) -> std::path::PathBuf {
    resolve_bin(nextest, env!("CARGO_BIN_EXE_nanobpm-gateway-rest-server"))
}

fn resolve_bin(nextest: Option<std::ffi::OsString>, baked: &str) -> std::path::PathBuf {
    nextest
        .filter(|p| !p.is_empty())
        .map_or_else(|| baked.into(), Into::into)
}

/// Builds a `Command` for the server binary with the shared spawn defaults every
/// e2e harness uses:
///
/// * **stdin → null.** Input isolation: the server must not read the test
///   runner's stdin, so a stray read can never consume or block on the runner's
///   input. (This is about isolating the child from the runner's input stream,
///   not about stdout/stderr — the concern nextest's `leak-timeout` guards.)
/// * **stdout → piped**, so the harness can read the `LISTENING_PORT=<n>` line
///   the server prints once it has bound.
/// * **stderr → null**, so server diagnostics never interleave with test output.
/// * **its own process group** (Unix), so the harness can `kill(-pid, …)` the
///   whole tree — the server and anything it spawns — on drop.
///
/// Callers layer their env vars on top, then `.spawn()`.
pub fn server_command() -> Command {
    server_command_for(&server_bin())
}

/// [`server_command`] for another server binary `bin` (for example a previous
/// release, in the mixed-binary harnesses), with the same spawn defaults.
pub fn server_command_for(bin: &std::path::Path) -> Command {
    let mut command = Command::new(bin);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    own_process_group(&mut command);
    command
}

/// Makes `command` lead its own process group, as `ServerGuard` needs, and end
/// with the test on Linux.
pub fn own_process_group(command: &mut Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    #[cfg(not(unix))]
    let _ = command;
    // The server lives in its own process group, so nextest's timeout kill of
    // the test process does not reach it and `Drop` never runs: the server
    // would outlive the test and pile up on the runner (#2422). Ask the kernel
    // to SIGKILL it when the spawning thread dies.
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        // Captured before the fork: if the parent dies between fork and
        // `prctl`, the child is already reparented and the death signal never
        // fires, so re-check `getppid()` after arming it and refuse to exec.
        // SAFETY: `getpid` cannot fail and touches no shared state.
        let parent = unsafe { libc::getpid() };
        // SAFETY: `prctl` and `getppid` are async-signal-safe and touch no
        // shared state.
        unsafe {
            command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != parent {
                    // No allocation after fork: use a raw errno.
                    return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                }
                Ok(())
            });
        }
    }
}

/// The pre-`main` inherited-pipe sanitiser (#1779, #2618). One canonical
/// implementation, shared with the server's own unit-test binary.
mod inherited_pipes;
