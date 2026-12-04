//! Regression guard for #2422: a server spawned through `server_command()` must
//! die with the test that spawned it, even when that test is killed outright and
//! its `Drop` never runs (nextest's timeout kill). The server lives in its own
//! process group, so without `PR_SET_PDEATHSIG` it would be orphaned and pile up
//! on the runner.
//!
//! The test re-executes its own binary as a "harness" child, which spawns the
//! server and reports its pid; the outer test then SIGKILLs the harness and
//! asserts the server exits within a bounded deadline.
#![cfg(target_os = "linux")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

mod common;

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::server_command;

const HARNESS_ENV: &str = "NANOBPM_PDEATHSIG_HARNESS_DIR";
const TEST_NAME: &str = "server_dies_when_its_spawning_harness_is_killed";

/// True while `pid` names a live, non-zombie process.
fn alive(pid: i32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        // The state field follows the parenthesised comm, which may contain spaces.
        Ok(stat) => stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .is_some_and(|state| state != "Z" && state != "X"),
        Err(_) => false,
    }
}

/// Harness mode: spawn the server with stdout to a file (not a pipe, so the
/// harness's death cannot kill the server via SIGPIPE and make the outer test
/// pass vacuously), wait until it has bound, print its pid, then hang until
/// killed.
#[allow(
    clippy::zombie_processes,
    reason = "the harness never returns; it is SIGKILLed with the server still running by design"
)]
fn run_harness(dir: &Path) -> ! {
    let log = dir.join("server.out");
    let mut command = server_command();
    command
        .stdout(std::fs::File::create(&log).expect("create server log"))
        .env("NANOBPMN_JOURNAL", dir.join("journal"))
        .env("PORT", "0");
    let child = command.spawn().expect("spawn server binary");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !std::fs::read_to_string(&log)
        .unwrap_or_default()
        .contains("LISTENING_PORT=")
    {
        assert!(Instant::now() < deadline, "server never reported its port");
        std::thread::sleep(Duration::from_millis(50));
    }
    // libtest prefixes this line with the test name, so the reader searches it.
    println!("SERVER_PID={}", child.id());
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

#[test]
fn server_dies_when_its_spawning_harness_is_killed() {
    if let Some(dir) = std::env::var_os(HARNESS_ENV) {
        run_harness(Path::new(&dir));
    }

    let dir: PathBuf =
        std::env::temp_dir().join(format!("nanobpm-pdeathsig-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create scratch dir");

    let mut harness = Command::new(std::env::current_exe().expect("current test binary"))
        .args(["--exact", TEST_NAME, "--nocapture", "--test-threads=1"])
        .env(HARNESS_ENV, &dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn harness");

    let mut server_pid = None;
    for line in BufReader::new(harness.stdout.take().expect("piped")).lines() {
        let line = line.expect("read harness stdout");
        if let Some(pid) = line.split_once("SERVER_PID=").map(|(_, pid)| pid.trim()) {
            server_pid = Some(pid.parse::<i32>().expect("numeric pid"));
            break;
        }
    }
    let Some(server_pid) = server_pid else {
        let _ = harness.kill();
        let _ = harness.wait();
        let _ = std::fs::remove_dir_all(&dir);
        panic!("harness exited without reporting a server pid");
    };
    // Non-vacuity: the server is up before its harness dies.
    assert!(
        alive(server_pid),
        "server died before the harness was killed"
    );

    // SIGKILL: no unwinding, no `Drop`, exactly like nextest's timeout kill.
    harness.kill().expect("kill harness");
    harness.wait().expect("reap harness");

    let deadline = Instant::now() + Duration::from_secs(10);
    while alive(server_pid) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let survived = alive(server_pid);
    if survived {
        // SAFETY: plain kill syscall on the pid we spawned; cleans up the orphan.
        unsafe {
            libc::kill(server_pid, libc::SIGKILL);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        !survived,
        "server {server_pid} outlived its killed harness: PR_SET_PDEATHSIG not armed"
    );
}
