//! A spawned server process that can never outlive its test (#2567).
//!
//! Included with `mod server_guard;` by the real-binary harnesses that use it,
//! so harnesses that do not are not compiled with an unused module.
//!
//! [`ServerGuard`] closes these classes at once:
//!
//! * **No server outlives its test.** `Drop` SIGKILLs the server's whole process
//!   group (the server and anything it spawned), reaps it, and then *checks*
//!   that the group is gone. A survivor fails the test by name instead of piling
//!   up on the runner, which is the failure the hosted runner was being lost to.
//! * **Never signal a recycled pid.** The usual pattern (`try_wait()` reaps the
//!   exited server, then `Drop` runs `kill -KILL -<pid>`) signals a process
//!   group by a pid the kernel has already released and may hand to an
//!   unrelated process group. [`ServerGuard::exited`] only *peeks* at the exit
//!   (`waitid(WNOWAIT)`), so the zombie keeps holding the pid until `Drop` has
//!   sent the group kill, and only then reaps it.
//! * **No server crashes unnoticed (#4891).** A server that aborted, for example
//!   because a Raft core task panicked, fails the test when it is stopped or
//!   dropped ([`check_exit`]). A cluster keeps working without one member, so
//!   the test itself may never notice.
//! * **A lost SIGKILL does not hang the test (#4895).** macOS can lose one that
//!   arrives while the server replaces itself with `exec`, as a fenced standby
//!   source does. `Drop` sends it until the server has ended.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helper module: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] code under tests/"
)]

use std::process::{Child, ExitStatus};
use std::sync::Mutex;
#[cfg(unix)]
use std::time::{Duration, Instant};

/// How long `Drop` waits for the killed server to end, and then for its process
/// group to disappear.
#[cfg(unix)]
const GROUP_GONE_DEADLINE: Duration = Duration::from_secs(10);

/// A server child spawned by `common::server_command()` (its own process-group
/// leader). Killed with its group, reaped, and checked gone on drop.
pub struct ServerGuard {
    /// Locked only where asking for the exit status needs `&mut` (not on Unix),
    /// so that [`exited`](Self::exited) takes `&self`.
    child: Mutex<Child>,
}

impl ServerGuard {
    pub fn new(child: Child) -> Self {
        Self {
            child: Mutex::new(child),
        }
    }

    /// The exit status if the server has exited, WITHOUT reaping it, so its pid
    /// (and process-group id) cannot be recycled before `Drop` signals it.
    #[allow(
        dead_code,
        reason = "used by only some of the harnesses including this module"
    )]
    pub fn exited(&self) -> Option<ExitStatus> {
        #[cfg(unix)]
        {
            peek_exit(self.id()).unwrap_or_else(|e| panic!("waitid: {e}"))
        }
        #[cfg(not(unix))]
        {
            self.lock().try_wait().unwrap()
        }
    }

    /// The server's pid, which is also its process-group id.
    #[allow(
        dead_code,
        reason = "used by only some of the harnesses including this module"
    )]
    pub fn id(&self) -> u32 {
        self.lock().id()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Child> {
        self.child.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The child, e.g. to take its piped stdout/stderr.
    #[allow(
        dead_code,
        reason = "used by only some of the harnesses including this module"
    )]
    pub fn child_mut(&mut self) -> &mut Child {
        self.child.get_mut().unwrap_or_else(|e| e.into_inner())
    }
}

/// Whether `status` is a crash: an abort or a fault, which no test asks for.
/// A SIGKILL (exit code 1 on Windows) is how the harnesses stop a server and how
/// the crash-point hooks end one, and an exit code is how a server refuses to
/// start. `nano-server-storage`'s `crash_point` test checks the hooks against this.
pub fn crashed(status: ExitStatus) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        matches!(
            status.signal(),
            Some(
                libc::SIGABRT
                    | libc::SIGSEGV
                    | libc::SIGBUS
                    | libc::SIGILL
                    | libc::SIGFPE
                    | libc::SIGTRAP
            )
        )
    }
    #[cfg(not(unix))]
    {
        // An NTSTATUS error (0xC.......), e.g. the fail-fast code of `abort`.
        status
            .code()
            .is_some_and(|code| code.cast_unsigned() >> 28 == 0xC)
    }
}

/// Fails the test when a reaped server had [`crashed`] before it was stopped,
/// or when its status is unknown. Call it with what `wait` returned; never
/// discard that.
pub fn check_exit(status: std::io::Result<ExitStatus>) {
    let problem = match status {
        Ok(status) if crashed(status) => format!("a server crashed during the test ({status})"),
        Ok(_) => return,
        Err(e) => format!("cannot tell how a server ended: {e}"),
    };
    if std::thread::panicking() {
        eprintln!("{problem}");
    } else {
        panic!("{problem}");
    }
}

/// The exit status of child `pid` if it has TERMINATED, without reaping it
/// (`waitid(WNOWAIT)`), so its pid (and process-group id) cannot be recycled
/// before it is signalled and reaped.
///
/// Only an exit, a kill or a core dump counts. macOS `waitid` also reports a
/// child STOPPED by SIGSTOP under `WEXITED` alone; read as an exit, it made
/// every harness that freezes a member (`Cluster::pause`) fail with "node N
/// exited unexpectedly" (#4633).
#[cfg(unix)]
pub fn peek_exit(pid: u32) -> std::io::Result<Option<ExitStatus>> {
    use std::os::unix::process::ExitStatusExt;
    // SAFETY: `info` is a plain-old-data out-parameter; WNOWAIT leaves the
    // child waitable, so `Child::wait` still reaps it later.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `si_pid`/`si_status` are valid to read after a successful
    // waitid; pid 0 means "no state change".
    let (child, status) = unsafe { (info.si_pid(), info.si_status()) };
    if child == 0 {
        return Ok(None);
    }
    let raw = match info.si_code {
        libc::CLD_EXITED => (status & 0xff) << 8,
        libc::CLD_KILLED => status & 0x7f,
        libc::CLD_DUMPED => (status & 0x7f) | 0x80,
        // CLD_STOPPED / CLD_CONTINUED / CLD_TRAPPED: alive.
        _ => return Ok(None),
    };
    Ok(Some(ExitStatus::from_raw(raw)))
}

/// Whether any process is still in process group `pgid`.
#[cfg(unix)]
pub fn group_alive(pgid: u32) -> bool {
    // SAFETY: signal 0 only checks for existence/permission; it sends nothing.
    let rc = unsafe { libc::kill(-(pgid as libc::pid_t), 0) };
    rc == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// Calls `kill` until child `pid` has ended, for at most `limit`, and returns
/// whether it has. The child is not reaped, so `kill` cannot hit a recycled pid.
#[cfg(unix)]
fn kill_until_ended(pid: u32, limit: Duration, mut kill: impl FnMut()) -> bool {
    let started = Instant::now();
    loop {
        kill();
        // An exit takes a moment: look often, and kill again only after it.
        for _ in 0..10 {
            // An error means that there is no such child to wait for.
            if !matches!(peek_exit(pid), Ok(None)) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        if started.elapsed() >= limit {
            return false;
        }
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        let pid = self.id();
        #[cfg(unix)]
        {
            // SAFETY: the server is a process-group leader (`process_group(0)`)
            // and is not reaped yet, so `pid` still names it and its group, not
            // recycled ones. The second kill is for a child that leads no group.
            let kill = || unsafe {
                libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
                libc::kill(pid as libc::pid_t, libc::SIGKILL);
            };
            if !kill_until_ended(pid, GROUP_GONE_DEADLINE, kill) {
                // Not reaped: that wait would have no end.
                let why = format!("server process {pid} survived SIGKILL for 10 s");
                if std::thread::panicking() {
                    eprintln!("{why}");
                    return;
                }
                panic!("{why}");
            }
        }
        #[cfg(not(unix))]
        let _ = self.child_mut().kill();
        // The status of a server that had already ended is its own, not the
        // kill's.
        let status = self.child_mut().wait();
        #[cfg(unix)]
        {
            let deadline = Instant::now() + GROUP_GONE_DEADLINE;
            while group_alive(pid) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            if group_alive(pid) && !std::thread::panicking() {
                panic!("server process group {pid} still has live processes after the test");
            }
        }
        check_exit(status);
    }
}

/// Reads an HTTP response's status line from `stream` and returns its code.
///
/// Keeps reading until the line's terminating `\r\n` arrives (bounded to
/// 256 bytes), so a status line split across several TCP/TLS reads still
/// parses. `None` on EOF, I/O error or a malformed line.
pub fn read_status(stream: &mut impl std::io::Read) -> Option<u16> {
    let mut buf = Vec::with_capacity(64);
    let mut chunk = [0u8; 64];
    while !buf.windows(2).any(|w| w == b"\r\n") {
        if buf.len() >= 256 {
            return None;
        }
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let end = buf.windows(2).position(|w| w == b"\r\n")?;
    let line = std::str::from_utf8(&buf[..end]).ok()?;
    let mut parts = line.split(' ');
    if !parts.next()?.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse().ok()
}

/// A child that shares the test's process group is killed too.
#[cfg(unix)]
#[test]
fn a_child_without_its_own_group_is_killed() {
    let child = std::process::Command::new("sleep")
        .arg("600")
        .spawn()
        .unwrap();
    // It panics if the child survives.
    drop(ServerGuard::new(child));
}

/// #4895: the first kill is lost, as macOS can lose one during an `exec`.
#[cfg(unix)]
#[test]
fn a_child_that_outlives_the_first_kill_is_killed_again() {
    let mut child = std::process::Command::new("sleep")
        .arg("600")
        .spawn()
        .unwrap();
    let pid = child.id();
    let mut kills = 0;
    let ended = kill_until_ended(pid, GROUP_GONE_DEADLINE, || {
        kills += 1;
        if kills > 1 {
            // SAFETY: signals the child this test owns, which is not reaped.
            unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        }
    });
    let _ = child.kill();
    let _ = child.wait();
    assert!(ended, "one lost kill leaves the child running");
}

#[test]
fn read_status_reassembles_a_split_status_line() {
    struct Chunks(Vec<&'static [u8]>);
    impl std::io::Read for Chunks {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if self.0.is_empty() {
                return Ok(0);
            }
            let c = self.0.remove(0);
            out[..c.len()].copy_from_slice(c);
            Ok(c.len())
        }
    }
    assert_eq!(
        read_status(&mut Chunks(vec![b"HTTP/1.1 1", b"01 Switching\r\n"])),
        Some(101)
    );
    assert_eq!(
        read_status(&mut Chunks(vec![b"H", b"TTP/1.1 401", b" X\r\n"])),
        Some(401)
    );
    assert_eq!(read_status(&mut Chunks(vec![b"HTTP/1.1 4"])), None);
    assert_eq!(read_status(&mut Chunks(vec![b"garbage 200\r\n"])), None);
}
