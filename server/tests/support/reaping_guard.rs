//! A guard for a server child that a test may reap itself, by waiting for it.
//!
//! Included by `downgrade_refusal_e2e.rs`, and by `nano-server-storage`'s
//! `crash_point` test, which needs no generated code: that is how the tests
//! below run on native Windows (`.github/workflows/raft-windows.yml`, #4973).
//! The including target also declares `mod server_guard`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helper module: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] code under tests/"
)]

use std::{
    process::{Child, Command, ExitStatus},
    time::{Duration, Instant},
};

use super::server_guard;

/// Owns a server child and kills it on drop, so a failed assertion never
/// strands a server.
///
/// The reap state is part of the guard: once `try_wait` or `wait` has
/// returned a status, the child's ID may belong to another process (group),
/// so the guard never signals it again. `kill` and `Drop` are idempotent.
/// Both check that status, whichever call reaped the child: a server that
/// crashed fails its test ([`server_guard::check_exit`]).
pub struct Guard {
    child: Child,
    /// The status of the child, once it is reaped.
    reaped: Option<ExitStatus>,
    signals_sent: u32,
}

impl Guard {
    pub fn new(child: Child) -> Self {
        Self {
            child,
            reaped: None,
            signals_sent: 0,
        }
    }

    /// The child's ID, which is also its process-group ID.
    #[allow(dead_code, reason = "used by only some of the targets")]
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// The exit status if the child has exited, WITHOUT reaping it on Unix
    /// (`waitid(WNOWAIT)`): the zombie keeps holding its ID, so `kill` can
    /// still signal the whole process group (any subprocess the server left
    /// behind) before it reaps the child. Off Unix, `Child::try_wait`, which
    /// reaps and records it.
    pub fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if self.reaped.is_some() {
            return Ok(self.reaped);
        }
        #[cfg(unix)]
        {
            server_guard::peek_exit(self.child.id())
        }
        #[cfg(not(unix))]
        {
            self.reaped = self.child.try_wait()?;
            Ok(self.reaped)
        }
    }

    /// `Child::wait`, recording the reaped child.
    pub fn wait(&mut self) -> std::io::Result<ExitStatus> {
        let status = self.child.wait()?;
        self.reaped = Some(status);
        Ok(status)
    }

    /// Kills the child's process group while the child is unreaped, then
    /// reaps it. Once the child is reaped, only checks how it ended.
    pub fn kill(&mut self) {
        if let Some(status) = self.reaped {
            server_guard::check_exit(Ok(status));
            return;
        }
        self.signals_sent = self.signals_sent.saturating_add(1);
        #[cfg(unix)]
        // SAFETY: server children are process-group leaders
        // (`server_command_for`), and the child is not yet reaped, so its ID
        // still names its own group.
        unsafe {
            libc::kill(-(self.child.id() as i32), libc::SIGKILL);
        }
        #[cfg(not(unix))]
        let _ = self.child.kill();
        let status = self.wait();
        server_guard::check_exit(status);
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Asks `try_wait` until the child has exited.
fn poll_exit(guard: &mut Guard) -> ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = guard.try_wait().unwrap() {
            return status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "child never exited"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A guard whose child is already reaped never signals its ID again: the ID
/// may since name an unrelated process group.
#[test]
fn reaped_guard_sends_no_signal() {
    let mut cmd = Command::new(if cfg!(windows) { "cmd" } else { "true" });
    if cfg!(windows) {
        cmd.args(["/C", "exit 0"]);
    }
    let mut guard = Guard::new(cmd.spawn().unwrap());
    guard.wait().unwrap();
    guard.kill();
    guard.kill();
    assert_eq!(guard.signals_sent, 0, "signalled a reaped child's ID");
}

/// A crash fails the test also when the guard had already seen it: through
/// `wait`, or through `try_wait`, which reaps the child off Unix (#4891).
#[test]
fn a_crash_of_a_reaped_child_fails_its_test() {
    for poll in [false, true] {
        let mut cmd = Command::new(if cfg!(windows) { "cmd" } else { "sh" });
        if cfg!(windows) {
            // 0xC0000409, the fail-fast status of `abort`.
            cmd.args(["/C", "exit -1073740791"]);
        } else {
            cmd.args(["-c", "ulimit -c 0; kill -ABRT $$"]);
        }
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
        let mut guard = Guard::new(cmd.spawn().unwrap());
        let status = if poll {
            poll_exit(&mut guard)
        } else {
            guard.wait().unwrap()
        };
        assert!(server_guard::crashed(status), "not a crash: {status}");
        assert_eq!(guard.reaped.is_some(), !poll || cfg!(not(unix)));
        assert_eq!(guard.try_wait().unwrap(), Some(status));
        let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(guard)));
        let message = dropped.expect_err("the crash went unnoticed");
        let message = message.downcast_ref::<String>().unwrap();
        assert!(message.contains("a server crashed"), "{message}");
    }
}

/// An unreaped guard signals once; later kills (and drop) are no-ops.
#[test]
fn guard_kill_is_idempotent() {
    let mut cmd = Command::new(if cfg!(windows) { "cmd" } else { "sleep" });
    if cfg!(windows) {
        cmd.args(["/C", "timeout 30"]);
    } else {
        cmd.arg("30");
    }
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut guard = Guard::new(cmd.spawn().unwrap());
    guard.kill();
    guard.kill();
    assert_eq!(guard.signals_sent, 1);
    assert!(guard.reaped.is_some());
}

/// An exited but unreaped child (seen by `try_wait`) still has its group
/// killed: `try_wait` only peeks, so subprocesses cannot outlive the test.
#[cfg(unix)]
#[test]
fn exited_guard_still_kills_its_group() {
    let mut cmd = Command::new("sh");
    // `sleep` inherits the stdout pipe: EOF on it proves the subprocess
    // stopped, independent of when its zombie is reaped by its adopter.
    cmd.args(["-c", "sleep 30 & exit 0"])
        .stdout(std::process::Stdio::piped());
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut guard = Guard::new(cmd.spawn().unwrap());
    let mut liveness = guard.child.stdout.take().unwrap();
    poll_exit(&mut guard);
    assert!(guard.reaped.is_none(), "try_wait reaped the child");
    guard.kill();
    assert_eq!(guard.signals_sent, 1);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut sink = Vec::new();
        let _ = tx.send(std::io::Read::read_to_end(&mut liveness, &mut sink).map(|_| ()));
    });
    rx.recv_timeout(Duration::from_secs(10))
        .expect("group survived: subprocess still holds the pipe")
        .unwrap();
}
