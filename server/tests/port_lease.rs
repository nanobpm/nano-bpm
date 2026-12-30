//! What a port lease (`support/ports.rs`) promises a server that binds the port
//! later, and how a cluster harness reports a member that could not (#4929).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/raft_cluster.rs"]
mod raft_cluster;
mod server_guard;

use std::net::TcpListener;
use std::process::Command;
use std::time::Duration;

/// Runs `check` while four threads keep spawning processes. They also stop if it
/// panics: the scope waits for them before it passes the panic on.
#[cfg(unix)]
fn while_threads_spawn_processes<T>(check: impl FnOnce() -> T) -> T {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct SetOnDrop<'a>(&'a AtomicBool);
    impl Drop for SetOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    fn end(mut child: std::process::Child) {
        child.kill().unwrap();
        child.wait().unwrap();
    }

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _done = SetOnDrop(&done);
        for _ in 0..4 {
            scope.spawn(|| {
                let mut children = std::collections::VecDeque::new();
                while !done.load(Ordering::Relaxed) {
                    let child = Command::new("sleep").arg("600").spawn().unwrap();
                    children.push_back(child);
                    if children.len() > 16 {
                        end(children.pop_front().unwrap());
                    }
                }
                children.into_iter().for_each(end);
            });
        }
        check()
    })
}

/// A process spawned by another thread during the check must not keep the
/// check's own listener open: on macOS it can inherit it, and then holds the
/// leased port for as long as it runs.
#[cfg(unix)]
#[test]
fn a_leased_port_is_free_while_other_threads_spawn_processes() {
    use std::net::TcpStream;

    let taken: Vec<u16> = while_threads_spawn_processes(|| {
        (0..200)
            .flat_map(|_| ports::reserve_ports::<1>())
            .filter(|&port| TcpStream::connect(("127.0.0.1", port)).is_ok())
            .collect()
    });
    assert!(taken.is_empty(), "leased, but still listened on: {taken:?}");
}

/// A failed reservation is reported, not waited on forever.
#[cfg(unix)]
#[test]
fn a_panic_while_other_threads_spawn_processes_is_reported() {
    let panic = std::panic::catch_unwind(|| {
        while_threads_spawn_processes(|| panic!("expected: no port to lease"));
    })
    .expect_err("the check panicked");
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"expected: no port to lease")
    );
}

/// Agent jobs on one host each have their own temp directory, but share its
/// ports.
#[test]
fn a_lease_excludes_a_process_with_another_temp_directory() {
    const CHILD_ENV: &str = "NANOBPMN_TEST_LEASED_PORT";
    if let Ok(port) = std::env::var(CHILD_ENV) {
        assert!(
            ports::lease(port.parse().unwrap()).is_none(),
            "leased twice"
        );
        return;
    }
    let [port] = ports::reserve_ports::<1>();
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "a_lease_excludes_a_process_with_another_temp_directory",
            "--exact",
        ])
        .env(CHILD_ENV, port.to_string())
        .envs(["TMPDIR", "TMP", "TEMP"].map(|name| (name, dir.path())))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("1 passed"), "{port}: {stdout}");
}

/// A member that exits at boot fails the wait at once and with its reason, not
/// after the election timeout.
#[test]
fn a_member_that_cannot_bind_fails_the_wait_with_its_reason() {
    // Most of this test's time is the server's: its panic hook always resolves
    // a backtrace, which is slow in a debug build.
    let env = [("RUST_BACKTRACE", "1".to_string())];
    let mut cluster = raft_cluster::Cluster::new::<1>(1, &env);
    // port-owner: the test, until the member has failed to bind the port.
    let taken = TcpListener::bind(("127.0.0.1", cluster.port(0))).unwrap();
    cluster.start(0);
    raft_cluster::wait_for("the member to exit", Duration::from_secs(60), || {
        cluster.members[0]
            .guard
            .as_ref()
            .unwrap()
            .exited()
            .is_some()
    });
    // It would accept the harness's requests and never answer them.
    drop(taken);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        cluster.wait_converged("a leader");
    }))
    .expect_err("the member cannot serve");
    let message = panic.downcast_ref::<String>().unwrap();
    let summary = message.split("stderr tail:").next().unwrap();
    assert!(
        summary.contains("node 0 exited") && summary.contains("failed to bind"),
        "{message}"
    );
}

/// A backtrace can fill the whole log tail, so the reason is taken from above it.
#[test]
fn the_exit_reason_is_the_last_panic_without_its_backtrace() {
    let log = "INFO boot\n\nthread 'main' (1) panicked at src/a.rs:1:2:\nan earlier boot\n\
               note: run with `RUST_BACKTRACE=1`\nINFO boot\n\n\
               thread 'main' (2) panicked at src/main.rs:3:4:\n\
               failed to bind 127.0.0.1:1: Address already in use\n\
               stack backtrace:\n   0: std::panicking\n";
    assert_eq!(
        raft_cluster::member_report::last_panic(log).unwrap(),
        "thread 'main' (2) panicked at src/main.rs:3:4:\n\
         failed to bind 127.0.0.1:1: Address already in use"
    );
    assert_eq!(raft_cluster::member_report::last_panic("INFO boot\n"), None);
}
