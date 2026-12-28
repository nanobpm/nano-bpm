//! Gateway-side guards for loopback socket churn (#3170).
//!
//! A worker fleet exhausted the host's ephemeral port range against the
//! gateway: every request re-dialled a fresh TCP connection, and each client
//! close parked a port in TIME_WAIT. The client-side loop is fixed in the
//! plugin; these tests pin the gateway's half of the contract, against the
//! real server binary:
//!
//! 1. **The long poll is held.** `POST /v2/jobs/activation` with a
//!    `requestTimeout` and no jobs holds for the whole window, never answering
//!    early or empty — an early answer turns every poller into a hot loop.
//! 2. **Keep-alive is honoured.** Activation and job-command responses never
//!    carry `Connection: close`, and the gateway never closes the socket, so a
//!    client can reuse it.
//! 3. **Connections stay bounded.** N concurrent long polls over a keep-alive
//!    pool of N sockets, across several poll cycles, cost the gateway at most
//!    N accepted connections. A counting loopback proxy in front of the
//!    gateway measures the accepts.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Child;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::server_command;
use serde_json::Value;

// ----------------------------------------------------------------------------
// Server harness
// ----------------------------------------------------------------------------

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "nanobpmn-ka-e2e-{}-{nanos}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn kill_child_tree(child: &mut Child) {
    #[cfg(unix)]
    {
        let pid = child.id();
        // SAFETY: server children are spawned as process-group leaders.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = child.kill();
}

/// The real server binary on an ephemeral port, killed and reaped on drop.
struct Server {
    child: Child,
    port: u16,
    stdout_thread: Option<std::thread::JoinHandle<()>>,
    _scratch: ScratchDir,
}

impl Server {
    fn boot() -> Self {
        let scratch = ScratchDir::new();
        let mut child = server_command()
            .env("NANOBPMN_JOURNAL", scratch.0.join("test.journal"))
            .env("PORT", "0")
            .spawn()
            .expect("spawn server binary");
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let stdout_thread = std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            // Drain to EOF: dropping the pipe would SIGPIPE later output.
            while matches!(reader.read_line(&mut line), Ok(n) if n > 0) {
                if let Some(rest) = line.trim().strip_prefix("LISTENING_PORT=")
                    && let Ok(port) = rest.parse::<u16>()
                {
                    let _ = tx.send(port);
                }
                line.clear();
            }
        });
        let port = match rx.recv_timeout(Duration::from_secs(30)) {
            Ok(port) => port,
            Err(e) => {
                kill_child_tree(&mut child);
                let _ = child.wait();
                panic!("server never reported its listening port: {e}");
            }
        };
        let server = Self {
            child,
            port,
            stdout_thread: Some(stdout_thread),
            _scratch: scratch,
        };
        server.wait_until_ready();
        server
    }

    fn wait_until_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if let Ok(mut s) = TcpStream::connect(("127.0.0.1", self.port)) {
                let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                let req = "GET /v2/process-instances/0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
                if s.write_all(req.as_bytes()).is_ok() {
                    let mut buf = Vec::new();
                    let _ = s.read_to_end(&mut buf);
                    if !buf.is_empty() {
                        return;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("server on port {} never became ready", self.port);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        kill_child_tree(&mut self.child);
        let _ = self.child.wait();
        if let Some(t) = self.stdout_thread.take() {
            let _ = t.join();
        }
    }
}

// ----------------------------------------------------------------------------
// Counting loopback proxy: measures how many TCP connections reach the gateway
// ----------------------------------------------------------------------------

/// Counts the TCP connections that reach the gateway **from this test's own
/// clients**. The listener is an ephemeral loopback port, so a client in an
/// unrelated test process that still dials a port its own (now closed) server
/// used can land here (#4251). Every client the test opens goes through
/// [`CountingProxy::connect`], which records its local address; only accepted
/// peers whose address is one of those count. A client that opens a second
/// connection still goes through `connect`, so it is still counted.
struct CountingProxy {
    port: u16,
    /// Peer address of every accepted connection, in accept order.
    peers: Arc<Mutex<Vec<SocketAddr>>>,
    /// Local addresses of the connections this test's clients opened.
    own: Mutex<Vec<SocketAddr>>,
}

impl CountingProxy {
    fn start(upstream: u16) -> Self {
        // port-owner: the accept thread, until the process exits.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let peers = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&peers);
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { break };
                if let Ok(peer) = client.peer_addr() {
                    seen.lock().unwrap_or_else(|e| e.into_inner()).push(peer);
                }
                let Ok(server) = TcpStream::connect(("127.0.0.1", upstream)) else {
                    continue;
                };
                pipe(client.try_clone().unwrap(), server.try_clone().unwrap());
                pipe(server, client);
            }
        });
        Self {
            port,
            peers,
            own: Mutex::new(Vec::new()),
        }
    }

    /// Opens a client connection through the proxy and records it as ours.
    fn connect(&self) -> KeepAliveConn {
        let conn = KeepAliveConn::connect(self.port);
        let local = conn.reader.get_ref().local_addr().unwrap();
        self.own
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(local);
        conn
    }

    /// Connections accepted from this test's own clients.
    fn accepted(&self) -> usize {
        let own = self.own.lock().unwrap_or_else(|e| e.into_inner());
        let peers = self.peers.lock().unwrap_or_else(|e| e.into_inner());
        peers.iter().filter(|p| own.contains(p)).count()
    }

    /// Blocks until the proxy has accepted the peer at `addr`. Waiting on a
    /// specific address (not a total count) keeps stray loopback dials from
    /// satisfying the wait before the connection under test is accepted.
    fn wait_for_peer(&self, addr: SocketAddr) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !self
            .peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&addr)
        {
            assert!(
                Instant::now() < deadline,
                "proxy never accepted peer {addr}"
            );
            std::thread::yield_now();
        }
    }

    /// Asserts the test's own clients opened at most `max` connections; on
    /// failure prints every accepted peer and which ones were ours.
    fn assert_accepted_at_most(&self, max: usize, what: &str) {
        let accepted = self.accepted();
        if accepted > max {
            let own = self.own.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let peers = self.peers.lock().unwrap_or_else(|e| e.into_inner()).clone();
            panic!(
                "{what}: own clients opened {accepted} gateway connections (max {max}); \
                 own client addresses {own:?}; all accepted peers {peers:?}"
            );
        }
    }
}

/// Copies `from` → `to` until EOF, then half-closes `to`.
fn pipe(mut from: TcpStream, mut to: TcpStream) {
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut from, &mut to);
        let _ = to.shutdown(Shutdown::Write);
    });
}

// ----------------------------------------------------------------------------
// A persistent HTTP/1.1 client connection (one socket, many requests)
// ----------------------------------------------------------------------------

struct Response {
    status: u16,
    /// Lowercased header lines.
    headers: Vec<(String, String)>,
    body: String,
}

impl Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body)
            .unwrap_or_else(|e| panic!("non-JSON body ({e}): {}", self.body))
    }

    /// The keep-alive contract: no `Connection: close` on the response.
    fn assert_keeps_alive(&self, what: &str) {
        if let Some(conn) = self.header("connection") {
            assert!(
                !conn.split(',').any(|t| t.trim() == "close"),
                "{what}: gateway sent `Connection: close`"
            );
        }
    }
}

struct KeepAliveConn {
    reader: BufReader<TcpStream>,
}

impl KeepAliveConn {
    fn connect(port: u16) -> Self {
        let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        Self {
            reader: BufReader::new(s),
        }
    }

    fn request(&mut self, method: &str, path: &str, body: Option<&str>) -> Response {
        let body = body.unwrap_or("");
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Accept: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        self.reader.get_mut().write_all(req.as_bytes()).unwrap();

        let mut line = String::new();
        let n = self.reader.read_line(&mut line).unwrap();
        assert!(
            n > 0,
            "{method} {path}: gateway closed the kept-alive socket"
        );
        let status: u16 = line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| panic!("bad status line: {line:?}"));
        let mut headers = Vec::new();
        loop {
            line.clear();
            self.reader.read_line(&mut line).unwrap();
            let l = line.trim_end();
            if l.is_empty() {
                break;
            }
            let (k, v) = l.split_once(':').unwrap();
            headers.push((k.trim().to_ascii_lowercase(), v.trim().to_ascii_lowercase()));
        }
        let mut resp = Response {
            status,
            headers,
            body: String::new(),
        };
        let mut bytes = Vec::new();
        if resp
            .header("transfer-encoding")
            .is_some_and(|v| v.contains("chunked"))
        {
            loop {
                line.clear();
                self.reader.read_line(&mut line).unwrap();
                let size = usize::from_str_radix(line.trim().split(';').next().unwrap(), 16)
                    .unwrap_or_else(|_| panic!("bad chunk size {line:?}"));
                let mut chunk = vec![0u8; size + 2];
                self.reader.read_exact(&mut chunk).unwrap();
                if size == 0 {
                    break;
                }
                bytes.extend_from_slice(&chunk[..size]);
            }
        } else {
            let len = resp
                .header("content-length")
                .map(|v| v.parse::<usize>().unwrap())
                .unwrap_or(0);
            bytes.resize(len, 0);
            self.reader.read_exact(&mut bytes).unwrap();
        }
        resp.body = String::from_utf8(bytes).unwrap();
        resp
    }

    /// One long-poll activation for `job_type`; returns the response and how
    /// long the gateway held it.
    fn activate(&mut self, job_type: &str, request_timeout_ms: u64) -> (Response, Duration) {
        // `nano work`'s request shape.
        let body = format!(
            r#"{{"type":"{job_type}","worker":"ka-guard","maxJobsToActivate":1,"timeout":300000,"requestTimeout":{request_timeout_ms}}}"#
        );
        let started = Instant::now();
        let resp = self.request("POST", "/v2/jobs/activation", Some(&body));
        (resp, started.elapsed())
    }
}

/// Runs `cycles` rounds of concurrent empty long polls, one per connection,
/// each on its own job type, asserting every poll is held for the full window
/// and keeps the socket alive.
fn run_long_poll_cycles(conns: Vec<KeepAliveConn>, cycles: usize, request_timeout_ms: u64) {
    // The client clock spans the whole request, so it can only overstate the
    // server's hold: require the full window.
    let min_hold = Duration::from_millis(request_timeout_ms);
    let handles: Vec<_> = conns
        .into_iter()
        .enumerate()
        .map(|(i, mut conn)| {
            std::thread::spawn(move || {
                let job_type = format!("ka-guard-idle-{i}");
                for cycle in 0..cycles {
                    let (resp, held) = conn.activate(&job_type, request_timeout_ms);
                    let what = format!("poll {i} cycle {cycle}");
                    assert_eq!(resp.status, 200, "{what}: {}", resp.body);
                    resp.assert_keeps_alive(&what);
                    let jobs = resp.json()["jobs"].as_array().unwrap().len();
                    assert_eq!(jobs, 0, "{what}: no job of this type exists");
                    assert!(
                        held >= min_hold,
                        "{what}: an empty long poll answered after {held:?}, \
                         before its {request_timeout_ms} ms requestTimeout (hot-loop risk)"
                    );
                }
                // A gateway that answers without `Connection: close` but then
                // drops the socket would pass the loop above; prove the socket
                // still serves a request after the last poll.
                let resp = conn.request("GET", "/v2/topology", None);
                assert_eq!(resp.status, 200, "poll {i} follow-up: {}", resp.body);
                resp.assert_keeps_alive(&format!("poll {i} follow-up"));
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------

/// Guard: N concurrent long polls on one keep-alive pool of N sockets, over
/// several poll cycles, cost the gateway exactly N connections, and each poll
/// is held for its whole `requestTimeout`.
#[test]
fn concurrent_long_polls_reuse_a_bounded_keep_alive_pool() {
    const N: usize = 4;
    const CYCLES: usize = 3;
    let server = Server::boot();
    let proxy = CountingProxy::start(server.port);
    let conns: Vec<_> = (0..N).map(|_| proxy.connect()).collect();

    run_long_poll_cycles(conns, CYCLES, 1500);

    proxy.assert_accepted_at_most(N, &format!("{N} keep-alive clients over {CYCLES} cycles"));
}

/// `nano work`'s default request shape: `requestTimeout` 10000, many job types
/// polled concurrently. Every poll is held for the full 10 s window.
#[test]
fn nano_work_default_shape_holds_the_full_window() {
    const TYPES: usize = 6;
    let server = Server::boot();
    let proxy = CountingProxy::start(server.port);
    let conns: Vec<_> = (0..TYPES).map(|_| proxy.connect()).collect();

    run_long_poll_cycles(conns, 1, 10_000);

    proxy.assert_accepted_at_most(TYPES, &format!("{TYPES} concurrent long polls"));
}

/// Activation and job-command responses (complete, fail, and an error answer)
/// all reuse one socket: the gateway never closes it after a job command.
#[test]
fn job_commands_keep_the_connection_alive() {
    let server = Server::boot();
    let proxy = CountingProxy::start(server.port);
    let mut conn = proxy.connect();

    let mut job_keys = Vec::new();
    for _ in 0..2 {
        let resp = conn.request(
            "POST",
            "/v2/process-instances",
            Some(r#"{"processDefinitionId":"demo"}"#),
        );
        assert_eq!(resp.status, 200, "create instance: {}", resp.body);
        resp.assert_keeps_alive("create instance");

        let (resp, _) = conn.activate("demo-work", 5000);
        assert_eq!(resp.status, 200, "activation: {}", resp.body);
        resp.assert_keeps_alive("activation with a job");
        let json = resp.json();
        let jobs = json["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 1, "one demo job activates: {}", resp.body);
        job_keys.push(jobs[0]["jobKey"].as_str().unwrap().to_string());
    }

    let resp = conn.request(
        "POST",
        &format!("/v2/jobs/{}/completion", job_keys[0]),
        Some("{}"),
    );
    assert!(resp.status < 300, "complete: {} {}", resp.status, resp.body);
    resp.assert_keeps_alive("job completion");

    let resp = conn.request(
        "POST",
        &format!("/v2/jobs/{}/failure", job_keys[1]),
        Some(r#"{"retries":0,"errorMessage":"guard"}"#),
    );
    assert!(resp.status < 300, "fail: {} {}", resp.status, resp.body);
    resp.assert_keeps_alive("job failure");

    let resp = conn.request("POST", "/v2/jobs/1/completion", Some("{}"));
    assert!(
        resp.status >= 400,
        "unknown job must be rejected: {}",
        resp.body
    );
    resp.assert_keeps_alive("job command error");

    // The socket is still usable after the error answer.
    let (resp, _) = conn.activate("demo-work", 0);
    assert_eq!(resp.status, 200, "{}", resp.body);

    assert_eq!(proxy.accepted(), 1, "every request reused one connection");
}

/// Regression for #4251: a connection the test did not open through
/// [`CountingProxy::connect`] (another process on the loopback) is excluded,
/// while an extra registered connection still breaks the bound.
#[test]
fn counting_proxy_counts_only_registered_clients() {
    // Upstream need only accept TCP; the kernel backlog does that.
    // port-owner: the test, to its end.
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy = CountingProxy::start(upstream.local_addr().unwrap().port());

    let stranger = TcpStream::connect(("127.0.0.1", proxy.port)).unwrap();
    proxy.wait_for_peer(stranger.local_addr().unwrap());
    assert_eq!(proxy.accepted(), 0, "unregistered peer must not count");

    let first = proxy.connect();
    proxy.wait_for_peer(first.reader.get_ref().local_addr().unwrap());
    assert_eq!(proxy.accepted(), 1);
    proxy.assert_accepted_at_most(1, "one registered client");

    let second = proxy.connect();
    proxy.wait_for_peer(second.reader.get_ref().local_addr().unwrap());
    assert_eq!(proxy.accepted(), 2);
    let over = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        proxy.assert_accepted_at_most(1, "two registered clients")
    }));
    assert!(
        over.is_err(),
        "an extra registered connection must fail the bound"
    );
}
