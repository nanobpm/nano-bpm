//! End-to-end journal-replay tests.
//!
//! Each test boots the *real* server binary over a throwaway journal file on an
//! ephemeral port, drives it over HTTP, then kills the process and boots a fresh
//! one over the **same** journal file to prove durable state was recovered by
//! replaying the log.
//!
//! These are deliberately full-stack: HTTP request → engine command → journal
//! append+flush → process restart → `Engine::replay`. They are also hermetic and
//! reproducible — every test gets its own auto-removed temp directory and a
//! freshly allocated port, so runs never collide with each other or leak state
//! between them.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: unwrap/expect are acceptable in test setup/assertions; \
clippy.toml allow-unwrap-in-tests does not cover non-#[test] helper fns in tests/*.rs"
)]

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Child;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::server_command;

/// The generated REST layer mounts every route under this base path.
const BASE_PATH: &str = "/v2";

/// The harness's time budgets — the **single documented source** for every
/// deadline/timeout this file applies to a server child (#1821).
///
/// Each failure names the budget it hit (see [`Budget`]) so an intermittent
/// failure is diagnosable from its message alone. These are not retry knobs:
/// widening one blindly hides a real defect (AGENTS.md: no flaky tests).
///
/// Why they are sized as they are: on macOS a debug server binary (~450 MB,
/// ad-hoc/unsigned) spawned from under cargo/nextest can sit in
/// `_dyld_start` for several seconds before `main` runs (exec-side
/// code-signing validation; investigated in #1821), so the *port* budget
/// absorbs that exec floor. Once bound, the server reaches readiness in
/// ~100 ms, and a single request (including a durable fsync commit) is far
/// below the I/O budget on an idle machine.
mod budget {
    use std::time::Duration;

    /// From `spawn()` until the child prints `LISTENING_PORT=<n>`.
    pub const PORT: Duration = Duration::from_secs(30);
    /// From the port being reported until the router answers HTTP.
    pub const READY: Duration = Duration::from_secs(30);
    /// Socket read/write timeout for one request/response exchange.
    pub const REQUEST_IO: Duration = Duration::from_secs(10);
    /// Polling window for the eventually-consistent read model.
    pub const READ_MODEL_CONVERGE: Duration = Duration::from_secs(5);
    /// Polling window for a cold single-voter Raft group to elect a leader.
    pub const LEADER_ELECTION: Duration = Duration::from_secs(30);
}

/// Which harness budget a failure exhausted — rendered into every timeout
/// panic so the message, not a re-run, identifies the slow phase.
#[derive(Debug, Clone, Copy)]
enum Budget {
    Port,
    Ready,
    RequestIo,
    ReadModelConverge,
    LeaderElection,
}

impl Budget {
    fn limit(self) -> Duration {
        match self {
            Budget::Port => budget::PORT,
            Budget::Ready => budget::READY,
            Budget::RequestIo => budget::REQUEST_IO,
            Budget::ReadModelConverge => budget::READ_MODEL_CONVERGE,
            Budget::LeaderElection => budget::LEADER_ELECTION,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Budget::Port => "port budget (budget::PORT)",
            Budget::Ready => "readiness budget (budget::READY)",
            Budget::RequestIo => "request I/O budget (budget::REQUEST_IO)",
            Budget::ReadModelConverge => {
                "read-model convergence budget (budget::READ_MODEL_CONVERGE)"
            }
            Budget::LeaderElection => "leader-election budget (budget::LEADER_ELECTION)",
        }
    }

    /// The diagnostic every budget failure panics with.
    fn exceeded(self, what: &str, elapsed: Duration, detail: &dyn std::fmt::Display) -> String {
        self.exceeded_limit(self.limit(), what, elapsed, detail)
    }

    /// As [`Budget::exceeded`], for a caller that applied an overridden limit
    /// (tests shrink a budget to exercise the failure path). The one format.
    fn exceeded_limit(
        self,
        limit: Duration,
        what: &str,
        elapsed: Duration,
        detail: &dyn std::fmt::Display,
    ) -> String {
        format!(
            "{what}: {} of {limit:?} exceeded after {elapsed:?}: {detail}",
            self.name()
        )
    }
}

/// A unique temp directory that removes itself (and everything under it) on drop,
/// so a passing or panicking test never leaves files behind.
struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("nanobpmn-e2e-{}-{nanos}-{seq}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create scratch dir");
        Self { path }
    }

    fn journal_path(&self) -> PathBuf {
        self.path.join("test.journal")
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Reads the `LISTENING_PORT=<n>` line the server prints on stdout once it has
/// bound its OS-assigned port. A background reader thread keeps the pipe drained
/// and bridges a `recv_timeout`, so a server that dies before binding surfaces as
/// a timeout rather than a hang.
fn read_listening_port(child: &mut Child) -> (u16, std::thread::JoinHandle<()>) {
    let stdout = child.stdout.take().expect("server stdout is piped");
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout_thread = std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break, // EOF (process exited) or read error.
                Ok(_) => {
                    if let Some(rest) = line.trim().strip_prefix("LISTENING_PORT=")
                        && let Ok(port) = rest.parse::<u16>()
                    {
                        let _ = tx.send(port);
                        // Keep draining stdout to EOF rather than returning:
                        // dropping the read end here SIGPIPEs the child's later
                        // startup banner (the `console` build prints one),
                        // panicking and killing the server before it serves.
                    }
                }
            }
        }
    });
    let started = Instant::now();
    let port = match rx.recv_timeout(budget::PORT) {
        Ok(port) => port,
        Err(e) => {
            kill_child_tree(child);
            let _ = child.wait();
            let _ = stdout_thread.join();
            panic!("{}", port_failure(e, started.elapsed()));
        }
    };
    (port, stdout_thread)
}

/// Diagnoses a failed wait for the listening port. Only a genuine
/// `Timeout` is a port-budget exhaustion; `Disconnected` means the stdout
/// reader exited without a port (the child died or stdout closed during
/// startup), which can be immediate and must not be reported as slowness.
fn port_failure(e: std::sync::mpsc::RecvTimeoutError, elapsed: Duration) -> String {
    const WHAT: &str = "server never reported its listening port";
    match e {
        std::sync::mpsc::RecvTimeoutError::Timeout => Budget::Port.exceeded(WHAT, elapsed, &e),
        std::sync::mpsc::RecvTimeoutError::Disconnected => format!(
            "{WHAT}: stdout reader exited without a port after {elapsed:?} \
             (child exited or stdout closed during startup; not a budget timeout)"
        ),
    }
}

fn kill_child_tree(child: &mut Child) {
    #[cfg(unix)]
    {
        let pid = child.id();
        // SAFETY: server children are spawned as process-group leaders below.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = child.kill();
}

/// A running server child process. Killed and reaped on drop, so a panicking
/// assertion can never strand the process.
struct ServerProcess {
    child: Child,
    port: u16,
    stdout_thread: Option<std::thread::JoinHandle<()>>,
}

impl ServerProcess {
    /// Boots the server over `journal`, waits until it answers HTTP, and returns
    /// the handle. The server binds an **OS-assigned** port (`PORT=0`) and
    /// reports it back on stdout, so each test gets a unique port with no
    /// reserve-then-rebind race. Output is otherwise suppressed to keep test
    /// logs clean.
    fn boot(journal: &Path) -> Self {
        Self::boot_with_env(journal, &[])
    }

    /// Like [`boot`](Self::boot) but sets additional environment variables on the
    /// server process, so tests can exercise env-gated behaviour (e.g. the
    /// backpressure watermark) against the real binary.
    fn boot_with_env(journal: &Path, env: &[(&str, &str)]) -> Self {
        let mut command = server_command();
        command.env("NANOBPMN_JOURNAL", journal).env("PORT", "0");
        for (key, value) in env {
            command.env(key, value);
        }
        let mut child = command.spawn().expect("spawn server binary");

        let (port, stdout_thread) = read_listening_port(&mut child);
        let server = Self {
            child,
            port,
            stdout_thread: Some(stdout_thread),
        };
        server.wait_until_ready();
        server
    }

    /// Polls a wired route until the server returns an HTTP response, so callers
    /// never race the bind/serve startup window.
    fn wait_until_ready(&self) {
        let started = Instant::now();
        while started.elapsed() < budget::READY {
            if let Some((status, _)) =
                try_request(self.port, "GET", &path("/process-instances/0"), None)
            {
                // Any HTTP status (here: 404 for the bogus key) proves the
                // router is up and handling requests.
                assert_eq!(status, 404, "unexpected readiness probe status");
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!(
            "{}",
            Budget::Ready.exceeded(
                &format!("server on port {} never became ready", self.port),
                started.elapsed(),
                &"no HTTP response to the readiness probe"
            )
        );
    }

    fn request(&self, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        try_request(self.port, method, path, body)
            .unwrap_or_else(|| panic!("{method} {path} failed: connection error"))
    }

    /// Polls `method path` until `accept(status, body)` holds or a short deadline
    /// elapses, returning the last response. All `search*`/`get*` queries are
    /// served from the asynchronously-updated read model, so a read issued
    /// immediately after a write may briefly not observe it; this bridges that
    /// eventual-consistency window deterministically.
    fn request_until(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
        accept: impl Fn(u16, &str) -> bool,
    ) -> (u16, String) {
        let started = Instant::now();
        let deadline = started + budget::READ_MODEL_CONVERGE;
        loop {
            let (status, resp) = self.request(method, path, body);
            if accept(status, &resp) {
                return (status, resp);
            }
            if Instant::now() >= deadline {
                // Callers assert on the returned response; name the exhausted
                // budget here so that assert's failure output identifies it.
                eprintln!(
                    "{}",
                    Budget::ReadModelConverge.exceeded(
                        &format!("{method} {path}"),
                        started.elapsed(),
                        &format_args!("last response {status} {resp}")
                    )
                );
                return (status, resp);
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    /// Stops the server and waits for it to exit, surfacing failures explicitly
    /// rather than relying on the drop guard.
    fn shutdown(mut self) {
        kill_child_tree(&mut self.child);
        let _ = self.child.wait();
        if let Some(stdout_thread) = self.stdout_thread.take() {
            let _ = stdout_thread.join();
        }
        // Mark as already reaped so Drop is a no-op.
        self.port = 0;
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        if self.port != 0 {
            kill_child_tree(&mut self.child);
            let _ = self.child.wait();
        }
        if let Some(stdout_thread) = self.stdout_thread.take() {
            let _ = stdout_thread.join();
        }
    }
}

/// Builds a full route under the generated REST base path.
fn path(suffix: &str) -> String {
    format!("{BASE_PATH}{suffix}")
}

/// Whether a process-definition search response body contains the `demo`
/// definition. Used to poll the eventually-consistent read model until the
/// seeded demo deployment has been projected.
fn body_has_demo_definition(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|j| {
            j["items"].as_array().map(|items| {
                items
                    .iter()
                    .any(|i| i["processDefinitionId"].as_str() == Some("demo"))
            })
        })
        .unwrap_or(false)
}

/// Minimal HTTP/1.1 client: sends one request with `Connection: close` and reads
/// the whole response to EOF. Returns `(status_code, body)` or `None` if the TCP
/// connection could not be established (used by the readiness poll).
fn try_request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    );
    Some(exchange(
        stream,
        &format!("{method} {path}"),
        request.as_bytes(),
        budget::REQUEST_IO,
    ))
}

/// Sends one `Connection: close` request over `stream` and reads the response
/// to EOF, bounding each socket read/write by `io_budget`. Any I/O failure
/// panics with a [`Budget::RequestIo`] diagnostic naming the request, the
/// budget and the elapsed time, instead of a bare `expect("read response")`.
fn exchange(
    mut stream: TcpStream,
    what: &str,
    request: &[u8],
    io_budget: Duration,
) -> (u16, String) {
    let started = Instant::now();
    let fail = |e: std::io::Error| -> ! {
        panic!("{}", io_failure(io_budget, what, started.elapsed(), &e))
    };
    stream
        .set_read_timeout(Some(io_budget))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(io_budget))
        .expect("set write timeout");
    stream.write_all(request).unwrap_or_else(|e| fail(e));
    stream.flush().unwrap_or_else(|e| fail(e));

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap_or_else(|e| fail(e));
    let raw = String::from_utf8_lossy(&raw);

    let status = raw
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("{what}: unparseable status line in {raw:?}"));
    let body = raw
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

/// Diagnoses a request I/O error. Only `TimedOut`/`WouldBlock` (how a socket
/// read/write timeout surfaces) is a request-I/O budget exhaustion; any other
/// error (`ConnectionReset`, `BrokenPipe`, ...) is reported as an I/O failure,
/// still naming the request and elapsed time.
fn io_failure(limit: Duration, what: &str, elapsed: Duration, e: &std::io::Error) -> String {
    match e.kind() {
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
            Budget::RequestIo.exceeded_limit(limit, what, elapsed, e)
        }
        kind => {
            format!("{what}: I/O error ({kind:?}) after {elapsed:?}, not a budget timeout: {e}")
        }
    }
}

/// Creates an instance of the pre-seeded `demo` process and returns its key.
fn create_demo_instance(server: &ServerProcess) -> String {
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"demo"}"#),
    );
    assert_eq!(status, 200, "create instance failed: {body}");

    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    json["processInstanceKey"]
        .as_str()
        .expect("processInstanceKey present")
        .to_string()
}

/// Deploys a single BPMN resource via the multipart `/deployments` endpoint,
/// returning `(status, body)`. A minimal hand-rolled `multipart/form-data`
/// request keeps the test client dependency-free.
fn deploy_bpmn(port: u16, xml: &str) -> (u16, String) {
    let boundary = "----nanobpmnE2EBoundary";
    let body = format!(
        "--{boundary}\r\n\
         Content-Disposition: form-data; name=\"resource\"; filename=\"process.bpmn\"\r\n\
         Content-Type: text/xml\r\n\
         \r\n\
         {xml}\r\n\
         --{boundary}--\r\n"
    );

    let stream = TcpStream::connect(("127.0.0.1", port)).expect("connect for deploy");
    let request = format!(
        "POST {} HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Type: multipart/form-data; boundary={boundary}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        path("/deployments"),
        body.len()
    );
    exchange(
        stream,
        "POST /deployments",
        request.as_bytes(),
        budget::REQUEST_IO,
    )
}

#[test]
fn process_instance_survives_a_restart() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Given: a fresh server creates and parks a process instance.
    let server = ServerProcess::boot(&journal);
    let instance_key = create_demo_instance(&server);

    let (status, _) = server.request_until(
        "GET",
        &path(&format!("/process-instances/{instance_key}")),
        None,
        |status, _| status == 200,
    );
    assert_eq!(status, 200, "instance should be visible before restart");

    // When: the process is killed and a new one is booted over the same journal.
    server.shutdown();
    let restarted = ServerProcess::boot(&journal);

    // Then: the instance is recovered by replaying the journal.
    let (status, body) = restarted.request_until(
        "GET",
        &path(&format!("/process-instances/{instance_key}")),
        None,
        |status, _| status == 200,
    );
    assert_eq!(status, 200, "instance must survive the restart: {body}");

    restarted.shutdown();
}

#[test]
fn the_demo_process_is_not_re_seeded_on_restart() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Given: an instance created against the freshly seeded demo process.
    let server = ServerProcess::boot(&journal);
    let first_key = create_demo_instance(&server);
    server.shutdown();

    // When: the server restarts (recovering, so it must NOT re-deploy demo) and
    // a second instance is created.
    let restarted = ServerProcess::boot(&journal);
    let second_key = create_demo_instance(&restarted);

    // Then: both instances exist with distinct keys — recovery rebuilt the key
    // generator past every replayed key and reused the single demo deployment.
    assert_ne!(
        first_key, second_key,
        "post-restart instance must get a fresh key"
    );
    for key in [&first_key, &second_key] {
        let (status, _) = restarted.request_until(
            "GET",
            &path(&format!("/process-instances/{key}")),
            None,
            |status, _| status == 200,
        );
        assert_eq!(
            status, 200,
            "instance {key} should be present after restart"
        );
    }

    restarted.shutdown();
}

#[test]
fn a_fresh_journal_starts_empty() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // A brand-new journal has no instances: an arbitrary key is unknown.
    let server = ServerProcess::boot(&journal);
    let (status, _) = server.request("GET", &path("/process-instances/123456789"), None);
    assert_eq!(status, 404, "fresh journal must not know any instance");

    server.shutdown();
}

#[test]
fn publishing_a_message_with_no_subscription_returns_a_key() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // nanobpmn does not buffer messages: publishing one nobody is waiting for
    // still mints a message key and succeeds (the message is simply dropped).
    let server = ServerProcess::boot(&journal);
    let (status, body) = server.request(
        "POST",
        &path("/messages/publication"),
        Some(r#"{"name":"nobody-home","correlationKey":"X"}"#),
    );
    assert_eq!(status, 200, "publish should succeed: {body}");

    let json: serde_json::Value = serde_json::from_str(&body).expect("publish response is JSON");
    assert!(
        json["messageKey"].as_str().is_some_and(|k| !k.is_empty()),
        "publish must return a message key: {body}"
    );

    server.shutdown();
}

#[test]
fn correlating_a_message_with_no_subscription_returns_404() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Unlike publish, correlate reports 404 when nothing matches, so callers can
    // distinguish "delivered" from "no open subscription".
    let server = ServerProcess::boot(&journal);
    let (status, body) = server.request(
        "POST",
        &path("/messages/correlation"),
        Some(r#"{"name":"nobody-home","correlationKey":"X"}"#),
    );
    assert_eq!(status, 404, "correlate with no match must be 404: {body}");

    server.shutdown();
}

#[test]
fn a_message_start_event_creates_and_replays_a_process_instance() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // A deployed message start event opens a process-level subscription; a
    // matching correlateMessage creates a brand-new instance (no prior
    // createProcessInstance call) and reports its key.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="on-order" isExecutable="true">
    <bpmn:startEvent id="start">
      <bpmn:messageEventDefinition messageRef="Message_1" />
    </bpmn:startEvent>
    <bpmn:endEvent id="end" />
    <bpmn:sequenceFlow id="f0" sourceRef="start" targetRef="end" />
  </bpmn:process>
  <bpmn:message id="Message_1" name="order-placed" />
</bpmn:definitions>"#;

    let server = ServerProcess::boot(&journal);
    let (status, body) = deploy_bpmn(server.port, xml);
    assert_eq!(status, 200, "deploy should succeed: {body}");

    // Correlating the start message creates an instance and returns its key.
    let (status, body) = server.request(
        "POST",
        &path("/messages/correlation"),
        Some(r#"{"name":"order-placed","correlationKey":""}"#),
    );
    assert_eq!(status, 200, "message start should correlate: {body}");
    let json: serde_json::Value =
        serde_json::from_str(&body).expect("correlation response is JSON");
    let instance_key = json["processInstanceKey"]
        .as_str()
        .expect("processInstanceKey present")
        .to_string();
    assert!(!instance_key.is_empty());
    server.shutdown();

    // After a restart the subscription is recovered from the journal, so a
    // second message creates another, distinct instance.
    let server = ServerProcess::boot(&journal);
    let (status, body) = server.request(
        "POST",
        &path("/messages/correlation"),
        Some(r#"{"name":"order-placed","correlationKey":""}"#),
    );
    assert_eq!(
        status, 200,
        "recovered subscription should still fire: {body}"
    );
    let json: serde_json::Value =
        serde_json::from_str(&body).expect("correlation response is JSON");
    let second_key = json["processInstanceKey"]
        .as_str()
        .expect("processInstanceKey present")
        .to_string();
    assert_ne!(
        instance_key, second_key,
        "each message starts a new instance"
    );

    server.shutdown();
}

#[test]
fn an_embedded_subprocess_error_boundary_deploys_and_routes() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // Regression: a model with an embedded sub-process and an interrupting error
    // boundary attached to it failed to parse (the sub-process element kind did
    // not exist), so the deployment was rejected. It must now deploy, and the
    // BUSINESS_ERROR thrown inside the sub-process must be caught by the boundary
    // and routed onto the sad-flow path.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
  <bpmn:process id="throw-bpmn-error" isExecutable="true">
    <bpmn:startEvent id="start" />
    <bpmn:subProcess id="sub">
      <bpmn:startEvent id="sub_start" />
      <bpmn:serviceTask id="inner">
        <bpmn:extensionElements>
          <zeebe:taskDefinition type="inner-work" />
        </bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:endEvent id="sub_end" />
      <bpmn:sequenceFlow id="i0" sourceRef="sub_start" targetRef="inner" />
      <bpmn:sequenceFlow id="i1" sourceRef="inner" targetRef="sub_end" />
    </bpmn:subProcess>
    <bpmn:boundaryEvent id="boundary" attachedToRef="sub">
      <bpmn:errorEventDefinition errorRef="Error_1" />
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="sad">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="sad-flow" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="done" />
    <bpmn:endEvent id="sad_end" />
    <bpmn:sequenceFlow id="f0" sourceRef="start" targetRef="sub" />
    <bpmn:sequenceFlow id="f1" sourceRef="sub" targetRef="done" />
    <bpmn:sequenceFlow id="f2" sourceRef="boundary" targetRef="sad" />
    <bpmn:sequenceFlow id="f3" sourceRef="sad" targetRef="sad_end" />
  </bpmn:process>
  <bpmn:error id="Error_1" name="Business" errorCode="BUSINESS_ERROR" />
</bpmn:definitions>"#;

    let (status, body) = deploy_bpmn(server.port, xml);
    assert_eq!(status, 200, "sub-process model should deploy: {body}");

    // Start an instance; the token parks on the inner service task.
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"throw-bpmn-error"}"#),
    );
    assert_eq!(status, 200, "create instance failed: {body}");

    // Activate the inner job and throw the business error the boundary catches.
    let job_key = activate_one_job(&server, "inner-work");
    let (status, body) = server.request(
        "POST",
        &path(&format!("/jobs/{job_key}/error")),
        Some(r#"{"errorCode":"BUSINESS_ERROR"}"#),
    );
    assert_eq!(status, 204, "throwing the caught error failed: {body}");

    // The interruption routed to the sad-flow task: its job is now activatable.
    let sad_key = activate_one_job(&server, "sad-flow");
    assert_ne!(sad_key, job_key, "a distinct sad-flow job was created");

    server.shutdown();
}

/// Activates exactly one job of `job_type` (no long-poll) and returns its key.
fn activate_one_job(server: &ServerProcess, job_type: &str) -> String {
    let body = format!(
        r#"{{"type":"{job_type}","maxJobsToActivate":1,"timeout":60000,"requestTimeout":-1}}"#
    );
    let (status, resp) = server.request("POST", &path("/jobs/activation"), Some(&body));
    assert_eq!(status, 200, "activation failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).expect("activation response is JSON");
    let jobs = json["jobs"].as_array().expect("jobs array");
    assert_eq!(
        jobs.len(),
        1,
        "exactly one {job_type} job should activate: {resp}"
    );
    jobs[0]["jobKey"]
        .as_str()
        .expect("jobKey present")
        .to_string()
}

#[test]
fn a_non_interrupting_message_boundary_deploys_and_spawns_a_parallel_token() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // A non-interrupting message boundary (cancelActivity="false") must deploy
    // and, on a matching message, spawn a parallel token down its side path
    // WITHOUT cancelling the main service task — both jobs stay activatable.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
  <bpmn:process id="notifiable" isExecutable="true">
    <bpmn:startEvent id="start" />
    <bpmn:serviceTask id="charge">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="main-work" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="notify" attachedToRef="charge" cancelActivity="false">
      <bpmn:messageEventDefinition messageRef="Message_1" />
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="remind">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="notify-work" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="done" />
    <bpmn:endEvent id="notified" />
    <bpmn:sequenceFlow id="f0" sourceRef="start" targetRef="charge" />
    <bpmn:sequenceFlow id="f1" sourceRef="charge" targetRef="done" />
    <bpmn:sequenceFlow id="f2" sourceRef="notify" targetRef="remind" />
    <bpmn:sequenceFlow id="f3" sourceRef="remind" targetRef="notified" />
  </bpmn:process>
  <bpmn:message id="Message_1" name="reminder">
    <bpmn:extensionElements>
      <zeebe:subscription correlationKey="=orderId" />
    </bpmn:extensionElements>
  </bpmn:message>
</bpmn:definitions>"#;

    let (status, body) = deploy_bpmn(server.port, xml);
    assert_eq!(
        status, 200,
        "non-interrupting boundary model should deploy: {body}"
    );

    // Start an instance with `orderId` set so the boundary subscription's
    // correlation key (`=orderId`) resolves to a real value at open time. An
    // unset correlation-key variable now raises an EXTRACT_VALUE_ERROR incident
    // and opens no subscription (Zeebe parity, #1398) — the pre-parity behaviour
    // of opening an empty, never-matchable key is gone.
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"notifiable","variables":{"orderId":"order-1"}}"#),
    );
    assert_eq!(status, 200, "create instance failed: {body}");

    // Correlate the boundary message: it spawns a parallel token down the side
    // path without interrupting the main task.
    let (status, body) = server.request(
        "POST",
        &path("/messages/correlation"),
        Some(r#"{"name":"reminder","correlationKey":"order-1"}"#),
    );
    assert_eq!(
        status, 200,
        "correlating the boundary message failed: {body}"
    );

    // Both paths now have an activatable job: the spawned notify-work job AND the
    // still-running main-work job (the task was not cancelled).
    let notify_key = activate_one_job(&server, "notify-work");
    let main_key = activate_one_job(&server, "main-work");
    assert_ne!(notify_key, main_key, "distinct jobs for the parallel paths");

    server.shutdown();
}

#[test]
fn an_interrupting_message_boundary_on_a_subprocess_tears_down_the_inner_scope() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // An interrupting message boundary attached to an embedded sub-process must
    // deploy and, on a matching message, cancel the inner job, tear down the
    // whole inner scope, and route the token out the boundary onto the abort
    // path (the normal "done" flow is NOT taken).
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
  <bpmn:process id="cancellable-sub" isExecutable="true">
    <bpmn:startEvent id="start" />
    <bpmn:subProcess id="sub">
      <bpmn:startEvent id="sub_start" />
      <bpmn:serviceTask id="inner">
        <bpmn:extensionElements>
          <zeebe:taskDefinition type="inner-work" />
        </bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:endEvent id="sub_end" />
      <bpmn:sequenceFlow id="i0" sourceRef="sub_start" targetRef="inner" />
      <bpmn:sequenceFlow id="i1" sourceRef="inner" targetRef="sub_end" />
    </bpmn:subProcess>
    <bpmn:boundaryEvent id="cancel" attachedToRef="sub">
      <bpmn:messageEventDefinition messageRef="Message_1" />
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="abort">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="abort-flow" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="done" />
    <bpmn:endEvent id="aborted" />
    <bpmn:sequenceFlow id="f0" sourceRef="start" targetRef="sub" />
    <bpmn:sequenceFlow id="f1" sourceRef="sub" targetRef="done" />
    <bpmn:sequenceFlow id="f2" sourceRef="cancel" targetRef="abort" />
    <bpmn:sequenceFlow id="f3" sourceRef="abort" targetRef="aborted" />
  </bpmn:process>
  <bpmn:message id="Message_1" name="order-cancelled">
    <bpmn:extensionElements>
      <zeebe:subscription correlationKey="=orderId" />
    </bpmn:extensionElements>
  </bpmn:message>
</bpmn:definitions>"#;

    let (status, body) = deploy_bpmn(server.port, xml);
    assert_eq!(
        status, 200,
        "sub-process message-boundary model should deploy: {body}"
    );

    // Start an instance with `orderId` set so the boundary subscription's
    // correlation key (`=orderId`) resolves to a real value at open time (an
    // unset key now raises an EXTRACT_VALUE_ERROR incident and opens no
    // subscription — Zeebe parity, #1398). The token parks on the inner service
    // task and the boundary subscription opens on the sub-process.
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"cancellable-sub","variables":{"orderId":"order-7"}}"#),
    );
    assert_eq!(status, 200, "create instance failed: {body}");
    let inner_key = activate_one_job(&server, "inner-work");

    // Correlate the boundary message: it interrupts the whole sub-process and
    // routes onto the abort path.
    let (status, body) = server.request(
        "POST",
        &path("/messages/correlation"),
        Some(r#"{"name":"order-cancelled","correlationKey":"order-7"}"#),
    );
    assert_eq!(
        status, 200,
        "correlating the boundary message failed: {body}"
    );

    // The abort-flow job is now activatable; the cancelled inner job cannot be
    // re-activated (the inner scope was torn down), so no inner-work job remains.
    let abort_key = activate_one_job(&server, "abort-flow");
    assert_ne!(
        abort_key, inner_key,
        "a distinct abort-flow job was created"
    );
    let (status, resp) = server.request(
        "POST",
        &path("/jobs/activation"),
        Some(r#"{"type":"inner-work","maxJobsToActivate":1,"timeout":60000,"requestTimeout":-1}"#),
    );
    assert_eq!(status, 200, "activation request failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).expect("activation response is JSON");
    assert_eq!(
        json["jobs"].as_array().expect("jobs array").len(),
        0,
        "the inner job was cancelled by the interrupting boundary: {resp}"
    );

    server.shutdown();
}

#[test]
fn create_instance_accepts_the_default_tenant_id() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Regression: the generated tenantId validation regex had HTML-escaped
    // delimiters (`&lt;default&gt;`), so the literal default-tenant alias
    // `<default>` failed validation with a 400. A request carrying it must now
    // be accepted (the demo process is pre-seeded).
    let server = ServerProcess::boot(&journal);
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"demo","tenantId":"<default>"}"#),
    );
    assert_eq!(status, 200, "<default> tenant must be accepted: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    assert!(json["processInstanceKey"].as_str().is_some());

    server.shutdown();
}

#[test]
fn variables_set_on_an_instance_are_searchable_and_fetchable() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // Seed an instance with three instance-scope variables {a:1, b:2, c:3}.
    let instance_key = create_demo_instance_with_vars(&server);

    // The read model is eventually consistent, so wait until all three variables
    // have been projected for the instance.
    let search_body = format!(r#"{{"filter":{{"processInstanceKey":"{instance_key}"}}}}"#);
    let (status, resp) = server.request_until(
        "POST",
        &path("/variables/search"),
        Some(&search_body),
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| j["items"].as_array().map(|items| items.len() >= 3))
                    .unwrap_or(false)
        },
    );
    assert_eq!(status, 200, "variable search failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).expect("search response is JSON");
    let items = json["items"].as_array().expect("items array");
    assert_eq!(items.len(), 3, "three variables for the instance: {resp}");

    // Each variable's scopeKey equals its processInstanceKey (nano keeps a single
    // instance-level scope), the tenant is the default, and short values are not
    // truncated. Integer values render bare in the serialized-JSON value string.
    let mut names: Vec<&str> = Vec::new();
    for it in items {
        assert_eq!(
            it["processInstanceKey"].as_str(),
            Some(instance_key.as_str())
        );
        assert_eq!(it["scopeKey"], it["processInstanceKey"]);
        assert_eq!(it["tenantId"].as_str(), Some("<default>"));
        assert_eq!(it["isTruncated"].as_bool(), Some(false));
        names.push(it["name"].as_str().expect("name"));
    }
    names.sort_unstable();
    assert_eq!(names, vec!["a", "b", "c"]);

    // Filtering by name returns just that variable with its serialized value.
    let (status, resp) = server.request(
        "POST",
        &path("/variables/search"),
        Some(&format!(
            r#"{{"filter":{{"processInstanceKey":"{instance_key}","name":"b"}}}}"#
        )),
    );
    assert_eq!(status, 200, "filtered search failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).unwrap();
    let items = json["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "one variable named b: {resp}");
    assert_eq!(items[0]["value"].as_str(), Some("2"));

    // Fetch that variable by its (read-model) key; getVariable returns the full
    // value and the same identity.
    let var_key = items[0]["variableKey"].as_str().expect("variableKey");
    let (status, body) = server.request("GET", &path(&format!("/variables/{var_key}")), None);
    assert_eq!(status, 200, "get variable failed: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).expect("get response is JSON");
    assert_eq!(v["name"].as_str(), Some("b"));
    assert_eq!(v["value"].as_str(), Some("2"));
    assert_eq!(
        v["processInstanceKey"].as_str(),
        Some(instance_key.as_str())
    );
    assert_eq!(v["scopeKey"].as_str(), Some(instance_key.as_str()));

    // An unknown variable key 404s.
    let (status, _) = server.request("GET", &path("/variables/99999999999"), None);
    assert_eq!(status, 404, "unknown variable key should 404");

    server.shutdown();
}

#[test]
fn searched_variables_survive_a_restart() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Seed variables, then confirm they were projected before stopping.
    let instance_key = {
        let server = ServerProcess::boot(&journal);
        let key = create_demo_instance_with_vars(&server);
        let body = format!(r#"{{"filter":{{"processInstanceKey":"{key}"}}}}"#);
        server.request_until(
            "POST",
            &path("/variables/search"),
            Some(&body),
            |status, body| {
                status == 200
                    && serde_json::from_str::<serde_json::Value>(body)
                        .ok()
                        .and_then(|j| j["items"].as_array().map(|items| items.len() >= 3))
                        .unwrap_or(false)
            },
        );
        server.shutdown();
        key
    };

    // Restart: the read model is rebuilt by replaying the journal, so the
    // variables remain searchable.
    let restarted = ServerProcess::boot(&journal);
    let body = format!(r#"{{"filter":{{"processInstanceKey":"{instance_key}"}}}}"#);
    let (status, resp) = restarted.request_until(
        "POST",
        &path("/variables/search"),
        Some(&body),
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| j["items"].as_array().map(|items| items.len() >= 3))
                    .unwrap_or(false)
        },
    );
    assert_eq!(status, 200, "post-restart variable search failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(
        json["items"].as_array().unwrap().len(),
        3,
        "all three variables survive a restart: {resp}"
    );

    restarted.shutdown();
}

#[test]
fn a_created_instance_reports_a_real_start_date() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Regression: the clock-free engine did not record a start time, so every
    // process instance was projected with the Unix epoch
    // (`1970-01-01T00:00:00Z`) as its start date. The server now stamps the
    // creating command's wall-clock instant onto the instance, so the search
    // projection must report a present-day timestamp.
    let server = ServerProcess::boot(&journal);
    let key = create_demo_instance(&server);

    let (status, body) = server.request_until(
        "POST",
        &path("/process-instances/search"),
        Some(r#"{}"#),
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| {
                        j["items"].as_array().map(|items| {
                            items
                                .iter()
                                .any(|i| i["processInstanceKey"].as_str() == Some(key.as_str()))
                        })
                    })
                    .unwrap_or(false)
        },
    );
    assert_eq!(status, 200, "search failed: {body}");

    let json: serde_json::Value = serde_json::from_str(&body).expect("search response is JSON");
    let item = json["items"]
        .as_array()
        .and_then(|items| {
            items
                .iter()
                .find(|i| i["processInstanceKey"].as_str() == Some(key.as_str()))
        })
        .expect("created instance present in search results");

    let start_date = item["startDate"].as_str().expect("startDate is a string");
    assert!(
        !start_date.starts_with("1970"),
        "start date must be the real creation time, not the epoch: {start_date}"
    );

    server.shutdown();
}

#[test]
fn process_instance_search_honors_version_date_and_business_id_filters() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Regression (Magikcraft/nano-bpm#791): the process-instance search endpoint
    // ignored the `processDefinitionVersion`, `startDate`/`endDate` (CLI
    // `--between`) and `businessId` filters, returning matches regardless. It now
    // applies them server-side for Zeebe/C8 parity.
    let server = ServerProcess::boot(&journal);
    let business_id = "order-791";
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(&format!(
            r#"{{"processDefinitionId":"demo","businessId":"{business_id}"}}"#
        )),
    );
    assert_eq!(status, 200, "create instance failed: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    let key = json["processInstanceKey"]
        .as_str()
        .expect("processInstanceKey present")
        .to_string();

    let contains_key = |body: &str, key: &str| -> bool {
        serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|j| {
                j["items"].as_array().map(|items| {
                    items
                        .iter()
                        .any(|i| i["processInstanceKey"].as_str() == Some(key))
                })
            })
            .unwrap_or(false)
    };

    // Wait until the created instance is projected and findable by its own key.
    let (status, body) = server.request_until(
        "POST",
        &path("/process-instances/search"),
        Some(&format!(r#"{{"filter":{{"processInstanceKey":"{key}"}}}}"#)),
        |status, body| status == 200 && contains_key(body, &key),
    );
    assert_eq!(status, 200, "search failed: {body}");

    // The demo definition is version 1: a version-2 filter must exclude it, a
    // version-1 filter must include it.
    let (status, body) = server.request(
        "POST",
        &path("/process-instances/search"),
        Some(r#"{"filter":{"processDefinitionVersion":2}}"#),
    );
    assert_eq!(status, 200, "version-2 search failed: {body}");
    assert!(
        !contains_key(&body, &key),
        "version-2 filter must exclude the version-1 instance: {body}"
    );

    let (status, body) = server.request(
        "POST",
        &path("/process-instances/search"),
        Some(r#"{"filter":{"processDefinitionVersion":1}}"#),
    );
    assert_eq!(status, 200, "version-1 search failed: {body}");
    assert!(
        contains_key(&body, &key),
        "version-1 filter must include the version-1 instance: {body}"
    );

    // A far-past `startDate` window (CLI `--between 2000-...`) must return nothing.
    let (status, body) = server.request(
        "POST",
        &path("/process-instances/search"),
        Some(
            r#"{"filter":{"startDate":{"$gte":"2000-01-01T00:00:00Z","$lte":"2000-01-02T00:00:00Z"}}}"#,
        ),
    );
    assert_eq!(status, 200, "far-past startDate search failed: {body}");
    assert!(
        !contains_key(&body, &key),
        "far-past startDate window must exclude a present-day instance: {body}"
    );

    // Nano does not yet project a process-instance completion timestamp, so an
    // `endDate` range/equality filter matches against an absent value and must
    // exclude the still-running instance (honest, not silently ignored)...
    let (status, body) = server.request(
        "POST",
        &path("/process-instances/search"),
        Some(
            r#"{"filter":{"endDate":{"$gte":"2000-01-01T00:00:00Z","$lte":"2100-01-01T00:00:00Z"}}}"#,
        ),
    );
    assert_eq!(status, 200, "endDate range search failed: {body}");
    assert!(
        !contains_key(&body, &key),
        "an endDate range filter must exclude an instance with no completion timestamp: {body}"
    );

    // ...while `$exists: false` still matches the instance (its end date is absent).
    let (status, body) = server.request(
        "POST",
        &path("/process-instances/search"),
        Some(r#"{"filter":{"endDate":{"$exists":false}}}"#),
    );
    assert_eq!(status, 200, "endDate $exists:false search failed: {body}");
    assert!(
        contains_key(&body, &key),
        "endDate $exists:false must match an instance with no completion timestamp: {body}"
    );

    // The instance is findable by its business id, and not by a different one.
    let (status, body) = server.request(
        "POST",
        &path("/process-instances/search"),
        Some(&format!(r#"{{"filter":{{"businessId":"{business_id}"}}}}"#)),
    );
    assert_eq!(status, 200, "businessId search failed: {body}");
    assert!(
        contains_key(&body, &key),
        "instance must be findable by its business id: {body}"
    );

    let (status, body) = server.request(
        "POST",
        &path("/process-instances/search"),
        Some(r#"{"filter":{"businessId":"no-such-business-id"}}"#),
    );
    assert_eq!(status, 200, "wrong-businessId search failed: {body}");
    assert!(
        !contains_key(&body, &key),
        "a non-matching business id must exclude the instance: {body}"
    );

    server.shutdown();
}

#[test]
fn searching_process_definitions_returns_the_deployed_demo() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Regression: SearchProcessDefinitions was an unimplemented stub that
    // returned 501. It now projects the engine's deployed definitions (the
    // demo process is pre-seeded).
    let server = ServerProcess::boot(&journal);
    let (status, body) = server.request_until(
        "POST",
        &path("/process-definitions/search"),
        Some(r#"{}"#),
        |status, body| status == 200 && body_has_demo_definition(body),
    );
    assert_eq!(status, 200, "definition search must succeed: {body}");

    let json: serde_json::Value = serde_json::from_str(&body).expect("search response is JSON");
    let demo = json["items"]
        .as_array()
        .and_then(|items| {
            items
                .iter()
                .find(|i| i["processDefinitionId"].as_str() == Some("demo"))
        })
        .expect("demo definition present in search results");

    assert_eq!(demo["version"].as_i64(), Some(1));
    assert_eq!(demo["tenantId"].as_str(), Some("<default>"));
    assert!(demo["processDefinitionKey"].as_str().is_some());

    server.shutdown();
}

#[test]
fn create_instance_accepts_a_process_definition_key() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Starting by processDefinitionKey was previously rejected with a 400. The
    // server now resolves the key to its deployed definition and starts it. We
    // first discover the demo definition's key via the search endpoint, then
    // start an instance by that key.
    let server = ServerProcess::boot(&journal);

    let (status, body) = server.request_until(
        "POST",
        &path("/process-definitions/search"),
        Some(r#"{}"#),
        |status, body| status == 200 && body_has_demo_definition(body),
    );
    assert_eq!(status, 200, "definition search must succeed: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("search response is JSON");
    let demo_key = json["items"]
        .as_array()
        .and_then(|items| {
            items
                .iter()
                .find(|i| i["processDefinitionId"].as_str() == Some("demo"))
        })
        .and_then(|i| i["processDefinitionKey"].as_str())
        .expect("demo definition key present")
        .to_string();

    let create_body = format!(r#"{{"processDefinitionKey":"{demo_key}"}}"#);
    let (status, body) = server.request("POST", &path("/process-instances"), Some(&create_body));
    assert_eq!(status, 200, "create by key must succeed: {body}");

    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    assert_eq!(json["processDefinitionId"].as_str(), Some("demo"));
    assert_eq!(
        json["processDefinitionKey"].as_str(),
        Some(demo_key.as_str())
    );
    assert!(json["processInstanceKey"].as_str().is_some());

    server.shutdown();
}

#[test]
fn create_instance_rejects_an_unknown_process_definition_key() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    let server = ServerProcess::boot(&journal);
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionKey":"999999999"}"#),
    );
    assert_eq!(status, 400, "unknown key must be rejected: {body}");

    server.shutdown();
}

#[test]
fn concurrent_reads_and_writes_stay_consistent() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // The engine sits behind a read/write lock: writes serialize, reads run in
    // parallel. Hammer the server from many threads with a mix of reads
    // (process-definition search) and writes (create instance) to prove the
    // locking neither deadlocks nor corrupts state, and that every request is
    // served. Each created instance must be retrievable afterwards.
    let server = ServerProcess::boot(&journal);

    const READERS: usize = 8;
    const WRITERS: usize = 4;
    const WRITES_PER_THREAD: usize = 10;

    let created = std::sync::Mutex::new(Vec::<String>::new());

    std::thread::scope(|scope| {
        for _ in 0..READERS {
            scope.spawn(|| {
                for _ in 0..25 {
                    let (status, body) =
                        server.request("POST", &path("/process-definitions/search"), Some(r#"{}"#));
                    assert_eq!(status, 200, "concurrent read must succeed: {body}");
                }
            });
        }
        for _ in 0..WRITERS {
            scope.spawn(|| {
                for _ in 0..WRITES_PER_THREAD {
                    let (status, body) = server.request(
                        "POST",
                        &path("/process-instances"),
                        Some(r#"{"processDefinitionId":"demo"}"#),
                    );
                    assert_eq!(status, 200, "concurrent write must succeed: {body}");
                    let json: serde_json::Value =
                        serde_json::from_str(&body).expect("create response is JSON");
                    let key = json["processInstanceKey"]
                        .as_str()
                        .expect("instance key present")
                        .to_string();
                    created.lock().unwrap().push(key);
                }
            });
        }
    });

    let keys = created.into_inner().unwrap();
    assert_eq!(
        keys.len(),
        WRITERS * WRITES_PER_THREAD,
        "every write produced an instance"
    );

    // Keys are minted by a single writer, so they must all be unique.
    let mut unique = keys.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), keys.len(), "instance keys must be unique");

    // Every created instance is individually retrievable (state is consistent).
    // Reads are served from the asynchronously-updated read model, so poll each
    // until the exporter has projected it.
    for key in &keys {
        let (status, body) = server.request_until(
            "GET",
            &path(&format!("/process-instances/{key}")),
            None,
            |status, _| status == 200,
        );
        assert_eq!(status, 200, "instance {key} must be retrievable: {body}");
    }

    server.shutdown();
}

#[test]
fn topology_reports_a_single_broker_cluster() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // nanobpmn is a single-writer, single-partition embedded engine, so the
    // topology endpoint advertises a one-broker, one-partition cluster with this
    // gateway as the healthy leader of partition 1.
    let server = ServerProcess::boot(&journal);
    let (status, body) = server.request("GET", &path("/topology"), None);
    assert_eq!(status, 200, "topology must succeed: {body}");

    let json: serde_json::Value = serde_json::from_str(&body).expect("topology response is JSON");
    assert_eq!(json["clusterSize"].as_i64(), Some(1));
    assert_eq!(json["partitionsCount"].as_i64(), Some(1));
    assert_eq!(json["replicationFactor"].as_i64(), Some(1));
    assert!(
        json["gatewayVersion"]
            .as_str()
            .is_some_and(|v| !v.is_empty()),
        "gatewayVersion must be reported"
    );

    let brokers = json["brokers"].as_array().expect("brokers is an array");
    assert_eq!(brokers.len(), 1, "exactly one broker");
    let broker = &brokers[0];
    assert_eq!(broker["nodeId"].as_i64(), Some(0));

    let partitions = broker["partitions"]
        .as_array()
        .expect("partitions is an array");
    assert_eq!(partitions.len(), 1, "exactly one partition");
    assert_eq!(partitions[0]["partitionId"].as_i64(), Some(1));
    assert_eq!(partitions[0]["role"].as_str(), Some("leader"));
    assert_eq!(partitions[0]["health"].as_str(), Some("healthy"));

    server.shutdown();
}

#[test]
fn canceling_a_process_instance_terminates_it() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Given: a parked demo instance (waiting on its service-task job), visible in
    // the eventually-consistent read model as ACTIVE.
    let server = ServerProcess::boot(&journal);
    let instance_key = create_demo_instance(&server);

    let (status, _) = server.request_until(
        "GET",
        &path(&format!("/process-instances/{instance_key}")),
        None,
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| j["state"].as_str().map(|s| s == "ACTIVE"))
                    .unwrap_or(false)
        },
    );
    assert_eq!(status, 200, "instance should be ACTIVE before cancellation");

    // When: the instance is cancelled.
    let (status, body) = server.request(
        "POST",
        &path(&format!("/process-instances/{instance_key}/cancellation")),
        Some("{}"),
    );
    assert_eq!(status, 204, "cancellation must return 204: {body}");

    // Then: the read model eventually reports it TERMINATED.
    let (status, body) = server.request_until(
        "GET",
        &path(&format!("/process-instances/{instance_key}")),
        None,
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| j["state"].as_str().map(|s| s == "TERMINATED"))
                    .unwrap_or(false)
        },
    );
    assert_eq!(status, 200, "instance must be TERMINATED: {body}");

    // And: cancelling it again is a 404 (no longer an active instance).
    let (status, _) = server.request(
        "POST",
        &path(&format!("/process-instances/{instance_key}/cancellation")),
        Some("{}"),
    );
    assert_eq!(status, 404, "cancelling a terminated instance must 404");

    // And: cancelling an unknown key is a 404.
    let (status, _) = server.request(
        "POST",
        &path("/process-instances/999999/cancellation"),
        Some("{}"),
    );
    assert_eq!(status, 404, "cancelling an unknown instance must 404");

    server.shutdown();
}

#[test]
fn a_canceled_process_instance_stays_terminated_after_restart() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Given: a created-then-cancelled instance.
    let server = ServerProcess::boot(&journal);
    let instance_key = create_demo_instance(&server);
    let (status, _) = server.request(
        "POST",
        &path(&format!("/process-instances/{instance_key}/cancellation")),
        Some("{}"),
    );
    assert_eq!(status, 204, "cancellation must return 204");

    // When: the server is restarted over the same journal (replaying the
    // CancelInstance command).
    server.shutdown();
    let restarted = ServerProcess::boot(&journal);

    // Then: the recovered instance is still TERMINATED.
    let (status, body) = restarted.request_until(
        "GET",
        &path(&format!("/process-instances/{instance_key}")),
        None,
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| j["state"].as_str().map(|s| s == "TERMINATED"))
                    .unwrap_or(false)
        },
    );
    assert_eq!(status, 200, "cancellation must survive the restart: {body}");

    restarted.shutdown();
}

/// Activates one `demo-work` job, returning its `variables` object as JSON.
/// `fetch` is the optional `fetchVariable` projection list.
fn activate_demo_job_variables(
    server: &ServerProcess,
    fetch: Option<&[&str]>,
) -> serde_json::Value {
    let fetch_field = match fetch {
        Some(names) => {
            let list = names
                .iter()
                .map(|n| format!("\"{n}\""))
                .collect::<Vec<_>>()
                .join(",");
            format!(r#","fetchVariable":[{list}]"#)
        }
        None => String::new(),
    };
    let body = format!(
        r#"{{"type":"demo-work","maxJobsToActivate":1,"timeout":60000,"requestTimeout":-1{fetch_field}}}"#
    );
    let (status, resp) = server.request("POST", &path("/jobs/activation"), Some(&body));
    assert_eq!(status, 200, "activation failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).expect("activation response is JSON");
    let jobs = json["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1, "exactly one job should activate: {resp}");
    jobs[0]["variables"].clone()
}

/// Creates a demo instance and seeds three instance-scope variables on it, so an
/// activated `demo-work` job carries `{a, b, c}`.
fn create_demo_instance_with_vars(server: &ServerProcess) -> String {
    let instance_key = create_demo_instance(server);
    let (status, body) = server.request(
        "PUT",
        &path(&format!("/element-instances/{instance_key}/variables")),
        Some(r#"{"variables":{"a":1,"b":2,"c":3}}"#),
    );
    assert_eq!(status, 204, "setting variables failed: {body}");
    instance_key
}

#[test]
fn activation_fetch_variable_returns_only_named_variables() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());
    create_demo_instance_with_vars(&server);

    // fetchVariable = [a, c] projects only those two; b is omitted.
    let vars = activate_demo_job_variables(&server, Some(&["a", "c"]));
    let obj = vars.as_object().expect("variables is an object");
    let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, vec!["a", "c"], "only fetched variables returned");
    assert_eq!(obj["a"].as_i64(), Some(1));
    assert_eq!(obj["c"].as_i64(), Some(3));

    server.shutdown();
}

#[test]
fn activation_without_fetch_variable_returns_all_variables() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());
    create_demo_instance_with_vars(&server);

    // No fetchVariable: every visible variable is returned.
    let vars = activate_demo_job_variables(&server, None);
    let obj = vars.as_object().expect("variables is an object");
    let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, vec!["a", "b", "c"], "all variables returned");

    server.shutdown();
}

#[test]
fn activation_empty_fetch_variable_returns_all_variables() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());
    create_demo_instance_with_vars(&server);

    // An empty fetchVariable list behaves like "fetch all" per the API spec.
    let vars = activate_demo_job_variables(&server, Some(&[]));
    let obj = vars.as_object().expect("variables is an object");
    assert_eq!(obj.len(), 3, "empty list returns all variables: {vars}");

    server.shutdown();
}

/// Boots a single-node server with **replicated activation** (`NANOBPMN_RAFT=1` +
/// `NANOBPMN_REPLICATE_ACTIVATION=quorum`), the only mode under which
/// `JobActivated` is journaled and exported to the read model. Leader-local
/// activation (the default) locks jobs ephemerally on the leader's engine actor
/// and never journals the event, so the durable read-set (#986) is only
/// observable here. A single voter elects itself deterministically.
fn boot_replicated_activation(journal: &Path) -> ServerProcess {
    ServerProcess::boot_with_env(
        journal,
        &[
            ("NANOBPMN_RAFT", "1"),
            ("NANOBPMN_REPLICATE_ACTIVATION", "quorum"),
        ],
    )
}

/// The `demo` process (start → `demo-work` service task → end) the
/// non-replicated server seeds at boot, as deployable BPMN for Raft harnesses.
const DEMO_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="demo-defs" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="demo" isExecutable="true">
    <bpmn:startEvent id="start" />
    <bpmn:serviceTask id="work">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="demo-work" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="end" />
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="work" />
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="demo-diagram">
    <bpmndi:BPMNPlane id="demo-plane" bpmnElement="demo">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="work_di" bpmnElement="work"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="350" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="350" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// Creates a demo instance seeded with `{a, b, c}`, retrying the create until the
/// freshly booted Raft group has elected a leader (writes 503 with
/// `RESOURCE_EXHAUSTED` until one is reachable). The companion of
/// [`create_demo_instance_with_vars`] for the replicated-activation harness.
fn create_demo_instance_with_vars_replicated(server: &ServerProcess) -> String {
    // Raft leader election on a cold single-voter group can take several seconds
    // in a debug build; poll well past that before giving up.
    let started = Instant::now();
    let deadline = started + budget::LEADER_ELECTION;
    // Under Raft a deployment is a command in partition 0's log (#2229), so the
    // server no longer seeds `demo` out-of-log at boot: deploy it through the
    // log, retrying the boot window (503 until partition 0's group registers
    // and elects a leader, #2224).
    loop {
        let (status, body) = deploy_bpmn(server.port, DEMO_BPMN);
        if status == 200 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{}",
            Budget::LeaderElection.exceeded(
                "demo deploy never reached a leader",
                started.elapsed(),
                &format_args!("{status} {body}")
            )
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let instance_key = loop {
        let (status, body) = server.request(
            "POST",
            &path("/process-instances"),
            Some(r#"{"processDefinitionId":"demo"}"#),
        );
        if status == 200 {
            let json: serde_json::Value =
                serde_json::from_str(&body).expect("create response is JSON");
            break json["processInstanceKey"]
                .as_str()
                .expect("processInstanceKey present")
                .to_string();
        }
        assert!(
            Instant::now() < deadline,
            "{}",
            Budget::LeaderElection.exceeded(
                "create never reached a leader",
                started.elapsed(),
                &format_args!("{status} {body}")
            )
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let (status, body) = server.request(
        "PUT",
        &path(&format!("/element-instances/{instance_key}/variables")),
        Some(r#"{"variables":{"a":1,"b":2,"c":3}}"#),
    );
    assert_eq!(status, 204, "setting variables failed: {body}");
    instance_key
}

/// Activates one `demo-work` job, retrying until the (freshly elected) Raft
/// leader accepts the activation and returns a job. `fetch` is the optional
/// `fetchVariable` projection list. Returns the activated job's key.
fn activate_demo_job_key(server: &ServerProcess, fetch: Option<&[&str]>) -> String {
    let fetch_field = match fetch {
        Some(names) => {
            let list = names
                .iter()
                .map(|n| format!("\"{n}\""))
                .collect::<Vec<_>>()
                .join(",");
            format!(r#","fetchVariable":[{list}]"#)
        }
        None => String::new(),
    };
    let body = format!(
        r#"{{"type":"demo-work","maxJobsToActivate":1,"timeout":60000,"requestTimeout":-1{fetch_field}}}"#
    );
    // Under Raft the leader may still be settling; poll until a job is leased.
    let (status, resp) = server.request_until(
        "POST",
        &path("/jobs/activation"),
        Some(&body),
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| j["jobs"].as_array().map(|a| !a.is_empty()))
                    .unwrap_or(false)
        },
    );
    assert_eq!(status, 200, "activation failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).expect("activation response is JSON");
    let jobs = json["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1, "exactly one job should activate: {resp}");
    jobs[0]["jobKey"]
        .as_str()
        .expect("jobKey present")
        .to_string()
}

/// Reads the `fetchedVariables` field the read model surfaces for `job_key` via
/// `/jobs/search`, polling until the activation has been projected (the read
/// model is eventually consistent). `None` means the field was absent or null.
fn searched_job_fetched_variables(server: &ServerProcess, job_key: &str) -> Option<Vec<String>> {
    let (_status, body) =
        server.request_until("POST", &path("/jobs/search"), Some("{}"), |_, b| {
            serde_json::from_str::<serde_json::Value>(b)
                .ok()
                .and_then(|j| j["items"].as_array().cloned())
                .map(|items| items.iter().any(|i| i["jobKey"].as_str() == Some(job_key)))
                .unwrap_or(false)
        });
    let json: serde_json::Value = serde_json::from_str(&body).expect("search response is JSON");
    let item = json["items"]
        .as_array()
        .expect("items array")
        .iter()
        .find(|i| i["jobKey"].as_str() == Some(job_key))
        .unwrap_or_else(|| panic!("job {job_key} not found in search: {body}"));
    match &item["fetchedVariables"] {
        serde_json::Value::Null => None,
        serde_json::Value::Array(a) => Some(
            a.iter()
                .map(|v| {
                    v.as_str()
                        .expect("fetchedVariables entry is a string")
                        .to_string()
                })
                .collect(),
        ),
        other => panic!("fetchedVariables is neither null nor array: {other}"),
    }
}

/// #986: the declared read-set (`fetchVariables`) is recorded on the durable
/// `JobActivated` event and projected onto the read model — the acceptance
/// criterion that the *log / read model* (not just the served HTTP response)
/// reflects the fetched set. Asserted end-to-end over the real REST surface under
/// replicated activation, the mode that journals the activation event.
#[test]
fn activation_read_set_is_durable_in_the_read_model() {
    let scratch = ScratchDir::new();
    let server = boot_replicated_activation(&scratch.journal_path());
    create_demo_instance_with_vars_replicated(&server);

    // Declared fetchVariable = [a, c] → the read model records exactly that set.
    let job_key = activate_demo_job_key(&server, Some(&["a", "c"]));
    let fetched = searched_job_fetched_variables(&server, &job_key);
    assert_eq!(
        fetched,
        Some(vec!["a".to_string(), "c".to_string()]),
        "the declared read-set must be durable on the searched job"
    );

    server.shutdown();
}

/// #986 no-regression complement: a declaration-free activation (no
/// `fetchVariable`) records **no** read-set — the read model surfaces
/// `fetchedVariables: null`, so a fetch-all activation reads as
/// undeclared/unknown rather than "reads everything", keeping the reification DAG
/// honest.
#[test]
fn declaration_free_activation_records_no_read_set_in_the_read_model() {
    let scratch = ScratchDir::new();
    let server = boot_replicated_activation(&scratch.journal_path());
    create_demo_instance_with_vars_replicated(&server);

    let job_key = activate_demo_job_key(&server, None);
    let fetched = searched_job_fetched_variables(&server, &job_key);
    assert_eq!(
        fetched, None,
        "a fetch-all activation must not record a declared read-set"
    );

    server.shutdown();
}

#[test]
fn create_instance_variables_flow_through_to_activated_jobs() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // Variables supplied on the create request seed the root scope, so an
    // activated demo-work job carries them.
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"demo","variables":{"a":1,"b":2,"c":3}}"#),
    );
    assert_eq!(status, 200, "create with variables failed: {body}");

    let vars = activate_demo_job_variables(&server, None);
    let obj = vars.as_object().expect("variables is an object");
    let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec!["a", "b", "c"],
        "created variables present on job"
    );
    assert_eq!(obj["a"].as_i64(), Some(1));
    assert_eq!(obj["b"].as_i64(), Some(2));
    assert_eq!(obj["c"].as_i64(), Some(3));

    server.shutdown();
}

/// Reads the full `/jobs/search` item the read model surfaces for `job_key`,
/// polling until the job has been projected (the read model is eventually
/// consistent).
fn searched_job_item(server: &ServerProcess, job_key: &str) -> serde_json::Value {
    let (_status, body) =
        server.request_until("POST", &path("/jobs/search"), Some("{}"), |_, b| {
            serde_json::from_str::<serde_json::Value>(b)
                .ok()
                .and_then(|j| j["items"].as_array().cloned())
                .map(|items| items.iter().any(|i| i["jobKey"].as_str() == Some(job_key)))
                .unwrap_or(false)
        });
    let json: serde_json::Value = serde_json::from_str(&body).expect("search response is JSON");
    json["items"]
        .as_array()
        .expect("items array")
        .iter()
        .find(|i| i["jobKey"].as_str() == Some(job_key))
        .cloned()
        .unwrap_or_else(|| panic!("job {job_key} not found in search: {body}"))
}

/// #1344: `/jobs/search` must project `creationTime`, `lastUpdateTime` and
/// `endTime` instead of always returning them `null`. On activation a job has a
/// `creationTime`/`lastUpdateTime` but no `endTime`; once completed, all three are
/// present and `endTime` is set — end-to-end over the real REST surface.
#[test]
fn job_search_surfaces_creation_last_update_and_end_times() {
    let scratch = ScratchDir::new();
    let server = boot_replicated_activation(&scratch.journal_path());
    create_demo_instance_with_vars_replicated(&server);

    let job_key = activate_demo_job_key(&server, None);

    // Before completion: creationTime + lastUpdateTime present, endTime null.
    let active = searched_job_item(&server, &job_key);
    assert!(
        active["creationTime"].as_str().is_some(),
        "an active job must surface a creationTime: {active}"
    );
    assert!(
        active["lastUpdateTime"].as_str().is_some(),
        "an active job must surface a lastUpdateTime: {active}"
    );
    assert!(
        active["endTime"].is_null(),
        "an active (not-yet-ended) job must have a null endTime: {active}"
    );

    complete_job(&server, &job_key);

    // After completion: all three timestamps are present and endTime is set.
    let (_status, completed) =
        server.request_until("POST", &path("/jobs/search"), Some("{}"), |_, b| {
            serde_json::from_str::<serde_json::Value>(b)
                .ok()
                .and_then(|j| j["items"].as_array().cloned())
                .map(|items| {
                    items
                        .iter()
                        .any(|i| i["jobKey"].as_str() == Some(&job_key) && !i["endTime"].is_null())
                })
                .unwrap_or(false)
        });
    let item: serde_json::Value = serde_json::from_str::<serde_json::Value>(&completed)
        .ok()
        .and_then(|j| j["items"].as_array().cloned())
        .and_then(|items| {
            items
                .into_iter()
                .find(|i| i["jobKey"].as_str() == Some(&job_key))
        })
        .expect("completed job present in search");
    assert!(
        item["creationTime"].as_str().is_some(),
        "a completed job must surface a creationTime: {item}"
    );
    assert!(
        item["lastUpdateTime"].as_str().is_some(),
        "a completed job must surface a lastUpdateTime: {item}"
    );
    assert!(
        item["endTime"].as_str().is_some(),
        "a completed job must surface an endTime: {item}"
    );

    // Durability (#1344): the read model is a file-backed projection beside the
    // journal, so the projected timestamps must survive a restart over the SAME
    // journal/read-model — a regression in the persistence/recovery wiring must
    // not pass CI. Capture the values, reboot, and re-assert them unchanged.
    let creation = item["creationTime"].as_str().unwrap().to_string();
    let last_update = item["lastUpdateTime"].as_str().unwrap().to_string();
    let end = item["endTime"].as_str().unwrap().to_string();
    server.shutdown();

    let restarted = boot_replicated_activation(&scratch.journal_path());
    let recovered = searched_job_item(&restarted, &job_key);
    assert_eq!(
        recovered["creationTime"].as_str(),
        Some(creation.as_str()),
        "creationTime must survive a restart unchanged: {recovered}"
    );
    assert_eq!(
        recovered["lastUpdateTime"].as_str(),
        Some(last_update.as_str()),
        "lastUpdateTime must survive a restart unchanged: {recovered}"
    );
    assert_eq!(
        recovered["endTime"].as_str(),
        Some(end.as_str()),
        "endTime must survive a restart unchanged: {recovered}"
    );

    restarted.shutdown();
}

#[test]
fn await_completion_returns_variables_when_the_process_completes() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // A process with no wait states completes synchronously when created.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="autodone" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:endEvent id="e" />
    <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="e" />
  </bpmn:process>
</bpmn:definitions>"#;
    let (status, body) = deploy_bpmn(server.port, xml);
    assert_eq!(status, 200, "auto-completing model should deploy: {body}");

    // awaitCompletion blocks until the instance finishes; it does so immediately.
    // fetchVariables restricts the returned root-scope variables to just "x".
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(
            r#"{"processDefinitionId":"autodone","awaitCompletion":true,"requestTimeout":8000,"variables":{"x":7,"y":9},"fetchVariables":["x"]}"#,
        ),
    );
    assert_eq!(status, 200, "await-completion create failed: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    assert_eq!(
        json["processCompleted"].as_bool(),
        Some(true),
        "process should report completed: {body}"
    );
    assert!(
        json["processInstanceKey"].as_str().is_some(),
        "instance key present: {body}"
    );
    let vars = json["variables"].as_object().expect("variables object");
    let keys: Vec<&str> = vars.keys().map(String::as_str).collect();
    assert_eq!(keys, vec!["x"], "only fetched variable returned: {body}");
    assert_eq!(
        vars["x"].as_i64(),
        Some(7),
        "fetched value is authoritative"
    );

    server.shutdown();
}

#[test]
fn await_completion_times_out_without_completing_a_wait_state() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // The demo process parks on a service task, so it never completes on its own.
    // A short requestTimeout makes awaitCompletion give up and return 200 with
    // processCompleted=false and the instance key (so the caller can poll) — a
    // deliberate deviation from Camunda's 504 timeout response.
    let started = Instant::now();
    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"demo","awaitCompletion":true,"requestTimeout":300}"#),
    );
    assert_eq!(status, 200, "timed-out await must still be 200: {body}");
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "request should have blocked for about the timeout window"
    );
    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    assert_eq!(
        json["processCompleted"].as_bool(),
        Some(false),
        "wait-state process must report not completed: {body}"
    );
    assert!(
        json["processInstanceKey"].as_str().is_some(),
        "instance key present for polling: {body}"
    );
    assert!(
        json["variables"].as_object().is_some_and(|v| v.is_empty()),
        "no variables when not completed: {body}"
    );

    server.shutdown();
}

#[test]
fn feel_variable_reference_job_type_resolves_at_job_creation() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // The service task type is a FEEL variable reference (type="=jobType"), as
    // emitted by Camunda Modeler. The job must be created with the *resolved*
    // value of the jobType variable, so a worker subscribing to that value can
    // activate it.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
  <bpmn:process id="dynamic-type" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:serviceTask id="work">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="=jobType" />
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="e" />
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="work" />
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="e" />
  </bpmn:process>
</bpmn:definitions>"#;
    let (status, body) = deploy_bpmn(server.port, xml);
    assert_eq!(status, 200, "dynamic-type model should deploy: {body}");

    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"dynamic-type","variables":{"jobType":"payment-x"}}"#),
    );
    assert_eq!(status, 200, "create with jobType variable failed: {body}");

    // The literal expression must NOT be a job type.
    let (status, resp) = server.request(
        "POST",
        &path("/jobs/activation"),
        Some(r#"{"type":"=jobType","maxJobsToActivate":5,"timeout":60000,"requestTimeout":-1}"#),
    );
    assert_eq!(status, 200, "activation by literal failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).expect("activation JSON");
    assert!(
        json["jobs"].as_array().expect("jobs array").is_empty(),
        "literal expression must not activate any job: {resp}"
    );

    // The resolved value activates the job.
    let (status, resp) = server.request(
        "POST",
        &path("/jobs/activation"),
        Some(r#"{"type":"payment-x","maxJobsToActivate":5,"timeout":60000,"requestTimeout":-1}"#),
    );
    assert_eq!(status, 200, "activation by resolved type failed: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).expect("activation JSON");
    let jobs = json["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1, "resolved type activates the job: {resp}");
    assert_eq!(
        jobs[0]["type"].as_str(),
        Some("payment-x"),
        "activated job reports the resolved type: {resp}"
    );

    server.shutdown();
}

#[test]
fn feel_gateway_condition_routes_end_to_end() {
    let scratch = ScratchDir::new();
    let server = ServerProcess::boot(&scratch.journal_path());

    // An exclusive gateway with a non-equality FEEL condition (amount > 100).
    // The "big" branch ends the process; the default branch parks on a service
    // task. With amount = 250 the process should complete synchronously under
    // awaitCompletion, proving the FEEL expression evaluated on the server.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"
                  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
  <bpmn:process id="feel-route" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:exclusiveGateway id="g" default="f2" />
    <bpmn:endEvent id="big" />
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="manual" /></bpmn:extensionElements></bpmn:serviceTask>
    <bpmn:endEvent id="small" />
    <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="g" />
    <bpmn:sequenceFlow id="f1" sourceRef="g" targetRef="big">
      <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">= amount &gt; 100</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="f2" sourceRef="g" targetRef="work" />
    <bpmn:sequenceFlow id="f3" sourceRef="work" targetRef="small" />
  </bpmn:process>
</bpmn:definitions>"#;
    let (status, body) = deploy_bpmn(server.port, xml);
    assert_eq!(status, 200, "feel-route model should deploy: {body}");

    let (status, body) = server.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"feel-route","awaitCompletion":true,"requestTimeout":8000,"variables":{"amount":250}}"#),
    );
    assert_eq!(status, 200, "await-completion create failed: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    assert_eq!(
        json["processCompleted"].as_bool(),
        Some(true),
        "amount > 100 should route to the completing branch: {body}"
    );

    server.shutdown();
}

#[test]
fn backpressure_absorbs_an_undrained_create_burst() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Boot with a watermark of one. The backpressure signal is request-processing
    // concurrency (creates being applied right now), NOT the active backlog, so a
    // serial no-drain burst — each instance parks on its service task and never
    // drains — is fully absorbed: at any instant at most one create is in the
    // engine apply, which is below the limit. (Under the old backlog gauge this
    // same watermark would have shed every create after the first.)
    let server =
        ServerProcess::boot_with_env(&journal, &[("NANOBPMN_BACKPRESSURE_MAX_INFLIGHT", "1")]);

    for i in 0..25 {
        let (status, body) = server.request(
            "POST",
            &path("/process-instances"),
            Some(r#"{"processDefinitionId":"demo"}"#),
        );
        assert_eq!(
            status, 200,
            "create {i} of an undrained burst must be absorbed, not shed: {body}"
        );
    }

    server.shutdown();
}

#[test]
fn backpressure_can_be_turned_off() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // The off switch (`off`/`none`/`false`/`disabled`/`0`) disables load
    // shedding entirely, so creates always succeed however many instances are
    // already parked in-flight. (Backpressure is otherwise on by default; the
    // default watermark is far above the handful of creates exercised here.)
    let server =
        ServerProcess::boot_with_env(&journal, &[("NANOBPMN_BACKPRESSURE_MAX_INFLIGHT", "off")]);
    for _ in 0..5 {
        let key = create_demo_instance(&server);
        assert!(
            !key.is_empty(),
            "create should always succeed with backpressure off"
        );
    }

    server.shutdown();
}

#[test]
fn spilled_variables_rehydrate_correctly_on_job_activation() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Variable spill on with a zero hot budget: every instance parked on a job
    // has its variables shed to the (here in-memory, since only a journal path
    // is set) spill store immediately after creation. Activation must then
    // rehydrate each payload from the store and deliver it to the worker
    // unchanged — proving the create -> spill -> activate round-trip is lossless.
    let server = ServerProcess::boot_with_env(
        &journal,
        &[
            ("NANOBPMN_VAR_SPILL", "1"),
            ("NANOBPMN_VAR_SPILL_BUDGET", "0"),
            ("NANOBPMN_BACKPRESSURE_MAX_INFLIGHT", "off"),
        ],
    );

    // Create several instances, each carrying distinct variables, so a stale or
    // cross-wired rehydration would be caught.
    for i in 0..5 {
        let body =
            format!(r#"{{"processDefinitionId":"demo","variables":{{"n":{i},"tag":"v{i}"}}}}"#);
        let (status, resp) = server.request("POST", &path("/process-instances"), Some(&body));
        assert_eq!(status, 200, "create {i} failed: {resp}");
    }

    // Activate the jobs one at a time and confirm each carries a correct,
    // self-consistent variable payload restored from the spill store.
    let mut seen: Vec<i64> = Vec::new();
    for _ in 0..5 {
        let vars = activate_demo_job_variables(&server, None);
        let obj = vars.as_object().expect("variables is an object");
        let n = obj["n"].as_i64().expect("n present after rehydration");
        assert_eq!(
            obj["tag"].as_str(),
            Some(format!("v{n}").as_str()),
            "tag must match its own n (no cross-wired rehydration): {vars}"
        );
        seen.push(n);
    }
    seen.sort_unstable();
    assert_eq!(
        seen,
        vec![0, 1, 2, 3, 4],
        "every instance's variables rehydrated exactly once"
    );

    server.shutdown();
}

/// Decodes the partition id from a process-instance/job key string (`key >> 51`,
/// mirroring `nanobpmn_engine_core::partition_of`). Used by the multi-partition
/// tests to prove a round-robin create actually spread instances across
/// partitions and that each key routes back to its owning partition.
fn partition_of_key(key: &str) -> u64 {
    key.parse::<u64>().expect("numeric key") >> 51
}

/// Completes a job by key, asserting a 2xx response.
fn complete_job(server: &ServerProcess, job_key: &str) {
    let (status, body) = server.request(
        "POST",
        &path(&format!("/jobs/{job_key}/completion")),
        Some("{}"),
    );
    assert!(
        (200..300).contains(&status),
        "complete job {job_key} failed: {status} {body}"
    );
}

#[test]
fn multi_partition_spreads_instances_and_completes_jobs_across_partitions() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();

    // Four partitions: createProcessInstance is balanced round-robin, so a batch
    // of creates must land on more than one partition (keys carry their owning
    // partition in their high bits).
    let server = ServerProcess::boot_with_env(&journal, &[("NANOBPMN_PARTITIONS", "4")]);

    let mut keys = Vec::new();
    for _ in 0..8 {
        keys.push(create_demo_instance(&server));
    }

    let partitions: std::collections::BTreeSet<u64> =
        keys.iter().map(|k| partition_of_key(k)).collect();
    assert!(
        partitions.len() > 1,
        "round-robin create must spread 8 instances across partitions, got {partitions:?}"
    );

    // Every instance is visible in the single shared read model regardless of
    // which partition owns it.
    for key in &keys {
        let (status, body) = server.request_until(
            "GET",
            &path(&format!("/process-instances/{key}")),
            None,
            |status, _| status == 200,
        );
        assert_eq!(status, 200, "instance {key} should be visible: {body}");
    }

    // Job activation fans out across all partitions: all 8 demo-work jobs are
    // activatable even though they live on different partitions. Drain and
    // complete every one.
    let mut completed = 0;
    for _ in 0..8 {
        let body =
            r#"{"type":"demo-work","maxJobsToActivate":10,"timeout":60000,"requestTimeout":-1}"#;
        let (status, resp) = server.request("POST", &path("/jobs/activation"), Some(body));
        assert_eq!(status, 200, "activation failed: {resp}");
        let json: serde_json::Value =
            serde_json::from_str(&resp).expect("activation response is JSON");
        let jobs = json["jobs"].as_array().expect("jobs array");
        for job in jobs {
            let job_key = job["jobKey"].as_str().expect("jobKey present");
            // A job routes back to the partition that owns its instance.
            let instance_key = job["processInstanceKey"]
                .as_str()
                .expect("processInstanceKey present");
            assert_eq!(
                partition_of_key(job_key),
                partition_of_key(instance_key),
                "job key must share its instance's partition"
            );
            complete_job(&server, job_key);
            completed += 1;
        }
        if completed >= 8 {
            break;
        }
    }
    assert_eq!(completed, 8, "all 8 jobs across partitions must activate");

    // Each instance now completes (the single shared read model reflects every
    // partition's terminal state).
    for key in &keys {
        let (status, body) = server.request_until(
            "GET",
            &path(&format!("/process-instances/{key}")),
            None,
            |status, body| {
                status == 200
                    && serde_json::from_str::<serde_json::Value>(body)
                        .ok()
                        .and_then(|j| j["state"].as_str().map(|s| s.to_string()))
                        .as_deref()
                        == Some("COMPLETED")
            },
        );
        assert_eq!(status, 200, "instance {key} should be queryable: {body}");
    }

    server.shutdown();
}

#[test]
fn multi_partition_state_survives_a_restart() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();
    let env = [("NANOBPMN_PARTITIONS", "4")];

    // Create and park instances spread across partitions.
    let server = ServerProcess::boot_with_env(&journal, &env);
    let mut keys = Vec::new();
    for _ in 0..8 {
        keys.push(create_demo_instance(&server));
    }
    for key in &keys {
        let (status, _) = server.request_until(
            "GET",
            &path(&format!("/process-instances/{key}")),
            None,
            |status, _| status == 200,
        );
        assert_eq!(status, 200, "instance {key} visible before restart");
    }
    server.shutdown();

    // Reboot over the same shared journal: the read model is rebuilt from the
    // single group-commit log and each instance is recovered on its owning
    // partition (the log is demultiplexed by the partition encoded in each key).
    let restarted = ServerProcess::boot_with_env(&journal, &env);
    for key in &keys {
        let (status, body) = restarted.request_until(
            "GET",
            &path(&format!("/process-instances/{key}")),
            None,
            |status, _| status == 200,
        );
        assert_eq!(status, 200, "instance {key} must survive restart: {body}");
    }

    // The recovered instances are still drivable: their demo-work jobs activate
    // (proving the engine state, not just the read model, was recovered per
    // partition).
    let mut completed = 0;
    for _ in 0..8 {
        let body =
            r#"{"type":"demo-work","maxJobsToActivate":10,"timeout":60000,"requestTimeout":-1}"#;
        let (status, resp) = restarted.request("POST", &path("/jobs/activation"), Some(body));
        assert_eq!(status, 200, "post-restart activation failed: {resp}");
        let json: serde_json::Value =
            serde_json::from_str(&resp).expect("activation response is JSON");
        for job in json["jobs"].as_array().expect("jobs array") {
            complete_job(&restarted, job["jobKey"].as_str().expect("jobKey"));
            completed += 1;
        }
        if completed >= 8 {
            break;
        }
    }
    assert_eq!(
        completed, 8,
        "all recovered jobs must activate after restart"
    );

    restarted.shutdown();
}

/// Extracts the `items` array of a process-definition search response.
fn search_pd_items(server: &ServerProcess, filter_json: &str) -> Vec<serde_json::Value> {
    let (status, body) = server.request(
        "POST",
        &path("/process-definitions/search"),
        Some(filter_json),
    );
    assert_eq!(status, 200, "pd search failed: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("search response is JSON");
    json["items"].as_array().cloned().unwrap_or_default()
}

/// Regression for Magikcraft/nano-bpm#792: process-definition search must honor
/// the BPMN display `name` (exact + `$like` wildcard), the `version` filter
/// across *every* deployed version (not just the latest), and `isLatestVersion`;
/// and get-by-key must return full details for any version.
#[test]
fn process_definition_search_honours_name_wildcard_and_version() {
    let scratch = ScratchDir::new();
    let journal = scratch.journal_path();
    let server = ServerProcess::boot(&journal);

    // A process whose executable id ("main-process") differs from its modeller
    // display name ("Main Process") — the case the name filter must key on.
    let v1 = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="main-process" name="Main Process" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:serviceTask id="t"><bpmn:extensionElements /></bpmn:serviceTask>
    <bpmn:endEvent id="e" />
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
  </bpmn:process>
</bpmn:definitions>"#;
    let (status, body) = deploy_bpmn(server.port, v1);
    assert_eq!(status, 200, "deploy v1 failed: {body}");

    // A second, differing deployment of the same id → version 2.
    let v2 = v1
        .replace("<bpmn:endEvent id=\"e\" />", "<bpmn:endEvent id=\"e2\" />")
        .replace("targetRef=\"e\"", "targetRef=\"e2\"");
    let (status, body) = deploy_bpmn(server.port, &v2);
    assert_eq!(status, 200, "deploy v2 failed: {body}");

    // Wait until both versions are projected.
    server.request_until(
        "POST",
        &path("/process-definitions/search"),
        Some(r#"{"filter":{"processDefinitionId":"main-process"}}"#),
        |status, body| {
            status == 200
                && serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|j| j["items"].as_array().map(|i| i.len() >= 2))
                    .unwrap_or(false)
        },
    );

    // Exact display-name match resolves the id whose name is "Main Process".
    let by_name = search_pd_items(&server, r#"{"filter":{"name":"Main Process"}}"#);
    assert!(
        by_name
            .iter()
            .any(|i| i["processDefinitionId"].as_str() == Some("main-process")),
        "exact name filter must match the display name: {by_name:?}"
    );
    // The id-shaped value must NOT match the display-name filter.
    let by_id_shaped_name = search_pd_items(&server, r#"{"filter":{"name":"main-process"}}"#);
    assert!(
        by_id_shaped_name.is_empty(),
        "name filter matches the display name, not the id: {by_id_shaped_name:?}"
    );

    // `$like` wildcard on the display name.
    let by_wildcard = search_pd_items(&server, r#"{"filter":{"name":{"$like":"*Process"}}}"#);
    assert!(
        by_wildcard
            .iter()
            .any(|i| i["processDefinitionId"].as_str() == Some("main-process")),
        "wildcard name filter must match: {by_wildcard:?}"
    );

    // Version filter must find the *superseded* version 1, not just the latest.
    let v1_items = search_pd_items(
        &server,
        r#"{"filter":{"processDefinitionId":"main-process","version":1}}"#,
    );
    assert_eq!(
        v1_items.len(),
        1,
        "version=1 must be searchable: {v1_items:?}"
    );
    assert_eq!(v1_items[0]["version"].as_i64(), Some(1));
    assert_eq!(v1_items[0]["name"].as_str(), Some("Main Process"));
    let v1_key = v1_items[0]["processDefinitionKey"]
        .as_str()
        .expect("v1 key present")
        .to_string();

    let v2_items = search_pd_items(
        &server,
        r#"{"filter":{"processDefinitionId":"main-process","version":2}}"#,
    );
    assert_eq!(
        v2_items.len(),
        1,
        "version=2 must be searchable: {v2_items:?}"
    );
    assert_eq!(v2_items[0]["version"].as_i64(), Some(2));

    // isLatestVersion filters to the highest version per id.
    let latest = search_pd_items(
        &server,
        r#"{"filter":{"processDefinitionId":"main-process","isLatestVersion":true}}"#,
    );
    assert_eq!(latest.len(), 1, "exactly one latest version: {latest:?}");
    assert_eq!(latest[0]["version"].as_i64(), Some(2));

    // Get-by-key resolves the superseded version 1 with full details.
    let (status, body) = server.request(
        "GET",
        &path(&format!("/process-definitions/{v1_key}")),
        None,
    );
    assert_eq!(status, 200, "get-by-key must succeed: {body}");
    let def: serde_json::Value = serde_json::from_str(&body).expect("get response is JSON");
    assert_eq!(def["processDefinitionKey"].as_str(), Some(v1_key.as_str()));
    assert_eq!(def["processDefinitionId"].as_str(), Some("main-process"));
    assert_eq!(def["version"].as_i64(), Some(1));
    assert_eq!(def["name"].as_str(), Some("Main Process"));

    // A get for an unknown key is a clean 404.
    let (status, _) = server.request("GET", &path("/process-definitions/99999999"), None);
    assert_eq!(status, 404, "unknown key must 404");

    server.shutdown();
}

/// #1821 guard: a request that outlives the I/O budget must panic with a
/// message naming the budget it hit (not a bare "read response"), so the next
/// intermittent failure is diagnosable from its message.
#[test]
fn a_stalled_response_names_the_request_io_budget() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
    let port = listener.local_addr().expect("addr").port();
    // Accept and hold the connection open without ever responding, until the
    // client has finished (a fixed hold could close first under scheduler
    // delay, turning the timeout into a reset/EOF).
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let (conn, _) = listener.accept().expect("accept");
        let _ = released.recv();
        drop(conn);
    });
    let stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    let result = std::panic::catch_unwind(|| {
        exchange(
            stream,
            "GET /stalled",
            b"GET /stalled HTTP/1.1\r\nHost: x\r\n\r\n",
            Duration::from_millis(200),
        )
    });
    release.send(()).expect("release holder");
    holder.join().expect("holder thread");
    let payload = result.expect_err("a stalled response must panic");
    let msg = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(msg.contains("GET /stalled"), "names the request: {msg}");
    assert!(
        msg.contains("request I/O budget (budget::REQUEST_IO)"),
        "names the budget: {msg}"
    );
}

/// #1821 guard: non-timeout I/O errors must not be diagnosed as budget
/// exhaustion, and only a real timeout may name the budget.
#[test]
fn non_timeout_io_errors_are_not_reported_as_budget_exhaustion() {
    use std::io::{Error, ErrorKind};
    let limit = Duration::from_millis(200);
    let elapsed = Duration::from_millis(5);
    for kind in [
        ErrorKind::ConnectionReset,
        ErrorKind::BrokenPipe,
        ErrorKind::ConnectionAborted,
        ErrorKind::UnexpectedEof,
    ] {
        let msg = io_failure(limit, "GET /x", elapsed, &Error::from(kind));
        assert!(!msg.contains("budget::REQUEST_IO"), "{kind:?}: {msg}");
        assert!(
            msg.contains("GET /x") && msg.contains(&format!("{kind:?}")),
            "{msg}"
        );
    }
    for kind in [ErrorKind::TimedOut, ErrorKind::WouldBlock] {
        let msg = io_failure(limit, "GET /x", elapsed, &Error::from(kind));
        assert!(msg.contains("budget::REQUEST_IO"), "{kind:?}: {msg}");
    }
}

/// #1821 guard: a stdout reader that exits without a port is a startup
/// failure, not a port-budget timeout.
#[test]
fn port_reader_disconnect_is_not_reported_as_budget_exhaustion() {
    let elapsed = Duration::from_millis(5);
    let msg = port_failure(std::sync::mpsc::RecvTimeoutError::Disconnected, elapsed);
    assert!(!msg.contains("budget::PORT"), "{msg}");
    assert!(msg.contains("not a budget timeout"), "{msg}");
    let msg = port_failure(std::sync::mpsc::RecvTimeoutError::Timeout, elapsed);
    assert!(msg.contains("budget::PORT"), "{msg}");
}

/// #1779 guard: an e2e test process must not keep a pipe it merely INHERITED.
///
/// On macOS the runner (nextest) creates each test's stdout/stderr pipe with
/// `pipe()` + a separate `FD_CLOEXEC`, so a sibling test spawned in that window
/// inherits the write end. A long-lived harness (and the server it spawns)
/// then holds a *different* test's stdout open after that test exits, and
/// nextest reports it `LEAK-FAIL`. The harness must drop every inherited pipe
/// before any test code runs (see `common::close_inherited_pipes`).
///
/// Reproduces the condition deterministically: re-exec this test binary with
/// a non-`CLOEXEC` pipe fd, and require the child to find it closed.
#[cfg(unix)]
#[test]
fn inherited_pipe_fds_are_closed_before_tests_run() {
    const CHILD_ENV: &str = "NANOBPMN_E2E_INHERITED_PIPE_FD";
    if let Ok(fd) = std::env::var(CHILD_ENV) {
        let fd: i32 = fd.parse().expect("fd number");
        // SAFETY: F_GETFD only queries the descriptor table.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert_eq!(
            flags, -1,
            "inherited pipe fd {fd} is still open in the test process"
        );
        return;
    }

    let mut fds = [0i32; 2];
    // SAFETY: `fds` is a valid two-element buffer; plain `pipe()` leaves both
    // ends without FD_CLOEXEC, exactly like the racy runner window.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0, "pipe()");
    let status = std::process::Command::new(std::env::current_exe().expect("test binary path"))
        .args([
            "inherited_pipe_fds_are_closed_before_tests_run",
            "--exact",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, fds[1].to_string())
        .stdin(std::process::Stdio::null())
        .status()
        .expect("spawn child test process");
    // SAFETY: closing the two descriptors this test created.
    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
    assert!(status.success(), "child kept the inherited pipe open");
}
