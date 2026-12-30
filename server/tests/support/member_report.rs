//! What a failing cluster test says about one member: how its process stands,
//! what it answers and how its log ends (#4633, #4993). One implementation for
//! the cluster harnesses, which load it as a child module.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    dead_code,
    reason = "integration-test helper module: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] code under tests/; each harness uses a subset of the helpers"
)]

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::server_guard::ServerGuard;

/// The file the output of the member with data directory `data` is appended
/// to, across restarts. Beside the directory, so that it outlives a lost disk.
pub fn log_path(data: &Path) -> PathBuf {
    data.with_file_name("stderr.log")
}

/// Sends what `cmd` prints to the log of the member with data directory `data`.
pub fn keep_output(cmd: &mut Command, data: &Path) {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path(data))
        .expect("open the member's log");
    let out = log.try_clone().expect("clone the member's log handle");
    cmd.stdout(out).stderr(log);
}

/// The last `lines` lines of the log of the member with data directory `data`.
pub fn log_tail(data: &Path, lines: usize) -> String {
    let bytes = std::fs::read(log_path(data)).unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes);
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// Member `id`'s process state, its `/debug/raft` answer (`debug_raft` asks a
/// running one) and the end of its log.
pub fn member_report(
    id: usize,
    guard: Option<&mut ServerGuard>,
    data: &Path,
    debug_raft: impl FnOnce() -> Option<String>,
) -> String {
    let (state, answer) = match guard.map(ServerGuard::exited) {
        None => ("stopped".to_string(), None),
        Some(Some(status)) => (format!("exited ({status})"), None),
        Some(None) => ("running".to_string(), debug_raft()),
    };
    format!(
        "--- node {id} ({state})\n/debug/raft: {}\nend of its log:\n{}",
        answer.as_deref().unwrap_or("no answer"),
        log_tail(data, 60)
    )
}
