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

/// The whole log of the member with data directory `data`.
pub fn log_text(data: &Path) -> String {
    let bytes = std::fs::read(log_path(data)).unwrap_or_default();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Why the member with data directory `data` stopped, if it exited: its status,
/// and the last panic in its log without the backtrace, which can fill the
/// whole log tail.
pub fn exit_reason(guard: &ServerGuard, data: &Path) -> Option<String> {
    let status = guard.exited()?;
    let panic = last_panic(&log_text(data)).map_or(String::new(), |p| format!(": {p}"));
    Some(format!("exited ({status}){panic}"))
}

/// The last panic message in `log`: its `panicked at` line up to the backtrace.
pub fn last_panic(log: &str) -> Option<String> {
    let lines: Vec<&str> = log.lines().collect();
    let start = lines.iter().rposition(|l| l.contains("panicked at"))?;
    let message = lines[start..].iter().take_while(|l| {
        !l.is_empty() && !l.starts_with("stack backtrace:") && !l.starts_with("note: ")
    });
    Some(message.copied().collect::<Vec<_>>().join("\n"))
}

/// The last `lines` lines of the log of the member with data directory `data`.
pub fn log_tail(data: &Path, lines: usize) -> String {
    let text = log_text(data);
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// Member `id`'s process state, its `/debug/raft` answer (`debug_raft` asks a
/// running one) and the end of its log.
pub fn member_report(
    id: usize,
    guard: Option<&ServerGuard>,
    data: &Path,
    debug_raft: impl FnOnce() -> Option<String>,
) -> String {
    let (state, answer) = match guard.map(|guard| exit_reason(guard, data)) {
        None => ("stopped".to_string(), None),
        Some(Some(reason)) => (reason, None),
        Some(None) => ("running".to_string(), debug_raft()),
    };
    format!(
        "--- node {id}: {state}\n/debug/raft: {}\nend of its log:\n{}",
        answer.as_deref().unwrap_or("no answer"),
        log_tail(data, 60)
    )
}
