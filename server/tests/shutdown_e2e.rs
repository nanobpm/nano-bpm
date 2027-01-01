//! SIGTERM ends the real server cleanly, within the grace that `c8ctl nano
//! stop` gives it before SIGKILL, whatever its clients hold open (#5138).

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

mod common;
mod server_guard;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use server_guard::ServerGuard;

/// c8ctl's `STOP_GRACE_MS`.
const STOP_GRACE: Duration = Duration::from_secs(8);

/// Well below the shutdown limit: a request that ends at the signal does not
/// use the limit up.
const PROMPT: Duration = Duration::from_secs(4);

struct Server {
    guard: ServerGuard,
    port: u16,
    /// Stdout, which carries the log.
    log: Arc<Mutex<String>>,
}

impl Server {
    /// An in-memory single node.
    fn boot() -> Self {
        let child = common::server_command()
            .env("PORT", "0")
            .env_remove("NANOBPMN_DATA_DIR")
            .env_remove("NANOBPMN_JOURNAL")
            .env("RUST_LOG", "info")
            .spawn()
            .expect("spawn server binary");
        let mut guard = ServerGuard::new(child);
        let stdout = guard.child_mut().stdout.take().unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        let (tx, rx) = std::sync::mpsc::channel();
        let sink = Arc::clone(&log);
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(port) = line.strip_prefix("LISTENING_PORT=") {
                    let _ = tx.send(port.parse::<u16>().unwrap());
                }
                let mut log = sink.lock().unwrap();
                log.push_str(&line);
                log.push('\n');
            }
        });
        let port = rx
            .recv_timeout(Duration::from_secs(60))
            .expect("the server reports its port");
        let server = Self { guard, port, log };
        // Answered only once the server runs, with its signal handler.
        let mut ready = server.send("GET /v2/topology HTTP/1.1", "");
        assert!(next_line(&mut ready).contains("200"));
        server
    }

    fn send(&self, request_line: &str, body: &str) -> BufReader<TcpStream> {
        let mut conn = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        conn.set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        write!(
            conn,
            "{request_line}\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Accept: */*\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        BufReader::new(conn)
    }

    fn activate(&self, job_type: &str) -> BufReader<TcpStream> {
        let body = format!(
            r#"{{"type":"{job_type}","worker":"w","maxJobsToActivate":1,"timeout":60000,"requestTimeout":60000}}"#
        );
        self.send("POST /v2/jobs/activation HTTP/1.1", &body)
    }

    /// Sends SIGTERM and returns how the server ended and after how long.
    fn terminate(&self) -> (ExitStatus, Duration) {
        let started = Instant::now();
        // SAFETY: the guard has not reaped the child, so the pid is its own.
        assert_eq!(
            unsafe { libc::kill(self.guard.id() as libc::pid_t, libc::SIGTERM) },
            0
        );
        loop {
            if let Some(status) = self.guard.exited() {
                return (status, started.elapsed());
            }
            assert!(
                started.elapsed() < STOP_GRACE,
                "still running {STOP_GRACE:?} after SIGTERM; log:\n{}",
                self.log.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn assert_prompt_clean_exit(&self) {
        let (status, took) = self.terminate();
        assert!(status.success(), "{status}");
        assert!(took < PROMPT, "took {took:?}");
    }
}

/// The next line of a response, which must not have ended.
fn next_line(conn: &mut impl BufRead) -> String {
    let mut line = String::new();
    let read = conn.read_line(&mut line).unwrap();
    assert_ne!(read, 0, "the response ended early");
    line
}

/// A loop that waits for a line must fail when the server closes first.
#[test]
#[should_panic(expected = "the response ended early")]
fn a_response_that_ended_has_no_next_line() {
    next_line(&mut std::io::empty());
}

fn rest(mut conn: BufReader<TcpStream>) -> String {
    let mut text = String::new();
    conn.read_to_string(&mut text).unwrap();
    text
}

/// Gives a request that is not answered yet time to reach its wait.
fn let_it_wait() {
    std::thread::sleep(Duration::from_millis(500));
}

#[test]
fn sigterm_answers_a_waiting_job_activation() {
    let server = Server::boot();
    let waiting = server.activate("no-such-job");
    let_it_wait();
    server.assert_prompt_clean_exit();
    let answer = rest(waiting);
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.ends_with(r#"{"jobs":[]}"#), "{answer}");
}

#[test]
fn sigterm_answers_a_create_that_awaits_completion() {
    let server = Server::boot();
    let waiting = server.send(
        "POST /v2/process-instances HTTP/1.1",
        r#"{"processDefinitionId":"demo","awaitCompletion":true,"requestTimeout":60000}"#,
    );
    let_it_wait();
    server.assert_prompt_clean_exit();
    let answer = rest(waiting);
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.contains("processInstanceKey"), "{answer}");
}

#[cfg(feature = "console")]
#[test]
fn sigterm_ends_an_open_console_event_stream() {
    let server = Server::boot();
    let mut stream = server.send("GET /console/api/stream HTTP/1.1", "");
    assert!(next_line(&mut stream).contains("200"));
    // The stream is running once its first event is here.
    while !next_line(&mut stream).starts_with("data:") {}
    server.assert_prompt_clean_exit();
    let end = rest(stream);
    assert!(end.ends_with("0\r\n\r\n"), "a complete response: {end:?}");
}

/// A request that cannot end (its body never arrives) is given up at the limit
/// and named in the log.
#[test]
fn the_shutdown_limit_ends_a_request_that_never_finishes() {
    let server = Server::boot();
    let mut conn = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    write!(
        conn,
        "POST /v2/jobs/activation HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: application/json\r\nContent-Length: 100\r\n\r\n{{"
    )
    .unwrap();
    let_it_wait();
    let (status, took) = server.terminate();
    assert!(status.success(), "{status} after {took:?}");
    let deadline = Instant::now() + Duration::from_secs(5);
    let named = "open requests: POST /v2/jobs/activation";
    while !server.log.lock().unwrap().contains(named) {
        assert!(
            Instant::now() < deadline,
            "not logged:\n{}",
            server.log.lock().unwrap()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}
