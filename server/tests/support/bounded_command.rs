//! Runs a command to its end within a time budget (#4895).
//!
//! `Command::output` waits without a limit, both for the exit and for the
//! output pipes to close, and drops what was printed when the test runner
//! kills the test. Here the wait ends with the command and its output so far,
//! and with everything the command started.
//!
//! Include with `#[path = "support/bounded_command.rs"] mod bounded_command;`,
//! next to `mod common;` and `mod server_guard;`.

use std::io::Read;
use std::process::{Command, Output, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::common::own_process_group;
use crate::server_guard::ServerGuard;

/// How long a `standby` command may take against a test's small source. Short
/// enough that a test that prepared a node first reports before the runner
/// kills it at 180 s.
pub const COMMAND_BUDGET: Duration = Duration::from_secs(120);

/// What one pipe delivered so far.
struct Captured {
    bytes: Arc<Mutex<Vec<u8>>>,
    /// Disconnected once the pipe is closed and all of it is in `bytes`.
    end: Receiver<()>,
}

impl Captured {
    fn start(mut pipe: impl Read + Send + 'static) -> Self {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&bytes);
        let (reading, end) = channel();
        // Not joined: a process that left the command's group can keep it open.
        std::thread::spawn(move || {
            let _reading = reading;
            let mut buf = [0; 8192];
            loop {
                match pipe.read(&mut buf) {
                    Ok(0) => return,
                    Ok(n) => sink.lock().unwrap().extend_from_slice(&buf[..n]),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => return,
                }
            }
        });
        Self { bytes, end }
    }

    /// Whether the pipe was closed within `wait`.
    fn closed_within(&self, wait: Duration) -> bool {
        use std::sync::mpsc::RecvTimeoutError::Disconnected;
        self.end.recv_timeout(wait) == Err(Disconnected)
    }

    fn so_far(&self) -> Vec<u8> {
        self.bytes.lock().unwrap().clone()
    }
}

/// `command`'s output once it exited and closed its pipes. After `budget` the
/// error names it, what it still did and what it printed. In every case its
/// whole process group is killed before this returns.
pub fn output_within(command: &mut Command, budget: Duration) -> Result<Output, String> {
    let started = Instant::now();
    own_process_group(command);
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot run {command:?}: {e}"))?;
    let mut child = ServerGuard::new(child);
    let stdout = Captured::start(child.child_mut().stdout.take().unwrap());
    let stderr = Captured::start(child.child_mut().stderr.take().unwrap());
    let left = || budget.saturating_sub(started.elapsed());
    // Not reaped, so the group is still the command's when it is killed.
    let status = loop {
        match child.exited() {
            Some(status) => break Some(status),
            None if left().is_zero() => break None,
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    };
    let state = match status {
        Some(status) if stdout.closed_within(left()) && stderr.closed_within(left()) => {
            return Ok(Output {
                status,
                stdout: stdout.so_far(),
                stderr: stderr.so_far(),
            });
        }
        Some(status) => format!("ended with {status}, but another process holds its output open"),
        None => "still ran and was killed".to_string(),
    };
    drop(child);
    // What was written last may still be in the pipes.
    let rest = Duration::from_millis(200);
    let _ = (stdout.closed_within(rest), stderr.closed_within(rest));
    Err(format!(
        "not done within {budget:?}: {command:?}\nit {state}\nits stdout so far:\n{}\n\
         its stderr so far:\n{}",
        String::from_utf8_lossy(&stdout.so_far()),
        String::from_utf8_lossy(&stderr.so_far())
    ))
}

/// The exit code (-1 for a signal), stdout and stderr of `command`. Fails the
/// test when it takes longer than `budget`.
pub fn run_within(mut command: Command, budget: Duration) -> (i32, String, String) {
    let out = output_within(&mut command, budget).unwrap_or_else(|why| panic!("{why}"));
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[cfg(unix)]
mod tests {
    use super::*;

    fn sh(script: &str) -> Command {
        let mut command = Command::new("sh");
        command.args(["-c", script]);
        command
    }

    #[test]
    fn a_command_that_ends_returns_all_its_output() {
        // More than a pipe holds, so it ends only if it is read meanwhile.
        let script = "head -c 300000 /dev/zero; echo oops >&2; exit 3";
        let (code, out, err) = run_within(sh(script), Duration::from_secs(60));
        assert_eq!((code, out.len(), err.as_str()), (3, 300_000, "oops\n"));
    }

    #[test]
    fn a_command_that_hangs_is_reported_with_its_output() {
        let script = "echo step-one; echo warned >&2; exec sleep 600";
        let why = output_within(&mut sh(script), Duration::from_secs(2)).unwrap_err();
        for part in ["exec sleep 600", "still ran", "step-one\n", "warned\n"] {
            assert!(why.contains(part), "no {part:?} in: {why}");
        }
    }

    /// `Command::output` waits here for as long as the child of the command
    /// lives. That child is killed too.
    #[test]
    fn output_held_open_after_the_exit_is_reported() {
        let mut command = sh("sleep 600 & echo pid=$!; echo gone");
        let started = Instant::now();
        let why = output_within(&mut command, Duration::from_secs(2)).unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(15));
        assert!(why.contains("holds its output open"), "{why}");
        assert!(why.contains("gone\n"), "{why}");
        let pid = why.split_once("\npid=").unwrap().1.lines().next().unwrap();
        let pid: i32 = pid.parse().unwrap();
        // SAFETY: signal 0 only checks that the process exists.
        while unsafe { libc::kill(pid, 0) } == 0 {
            assert!(started.elapsed() < Duration::from_secs(15), "it still runs");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
