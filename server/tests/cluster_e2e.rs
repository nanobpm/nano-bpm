//! End-to-end tests for the **stage-1 distributed cluster gateway**.
//!
//! Each test boots TWO real server binaries that form a 2-node, 4-partition
//! cluster (node 0 owns partitions 0 & 2, node 1 owns 1 & 3) and then drives the
//! whole cluster *through a single node*, exactly as the benchmark does (it points
//! all load at one gateway). This proves the three forwarding seams end to end
//! over the real falcon WebSocket transport between the two processes:
//!
//! * **create placement** — creates submitted to one gateway are round-robined
//!   across every partition, so instances are minted on both nodes;
//! * **job aggregation** — a worker (here a REST `activateJobs` long poll) hitting
//!   one gateway is fed jobs from the whole cluster;
//! * **completion routing** — completing those jobs at the same gateway routes
//!   each completion to the partition's owner.
//!
//! Ports are pre-reserved (bind `:0`, capture, drop) because cluster peers must
//! know each other's URLs *before* binding — they cannot use the `PORT=0`
//! print-back trick the single-node harnesses rely on.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: unwrap/expect are acceptable in test setup/assertions; \
clippy.toml allow-unwrap-in-tests does not cover non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Child;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::server_command;

const BASE_PATH: &str = "/v2";
const NUM_PARTITIONS: u64 = 4;

/// Builds a full route under the generated REST base path.
fn path(suffix: &str) -> String {
    format!("{BASE_PATH}{suffix}")
}

/// The partition that owns a key (the key's high bits encode it).
fn partition_of(key: u64) -> u64 {
    key >> 51
}

// ----------------------------------------------------------------------------
// Scratch dir
// ----------------------------------------------------------------------------

/// A unique temp directory that removes itself (and everything under it) on drop.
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
        let path = std::env::temp_dir().join(format!(
            "nanobpmn-cluster-e2e-{}-{nanos}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create scratch dir");
        Self { path }
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

// ----------------------------------------------------------------------------
// Server harness
// ----------------------------------------------------------------------------

/// Drains the server's piped stdout (which would otherwise fill its pipe buffer
/// and block the child) and confirms it reported the expected listening port.
fn drain_stdout(child: &mut Child, expected_port: u16) -> std::thread::JoinHandle<()> {
    let stdout = child.stdout.take().expect("server stdout is piped");
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if let Some(rest) = line.trim().strip_prefix("LISTENING_PORT=")
                        && let Ok(port) = rest.parse::<u16>()
                    {
                        debug_assert_eq!(port, expected_port, "node bound an unexpected port");
                    }
                }
            }
        }
    })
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

/// One node of the cluster: a running server child, killed and reaped on drop.
struct Node {
    child: Child,
    port: u16,
    stdout_thread: Option<std::thread::JoinHandle<()>>,
}

impl Node {
    /// Boots node `node_id` of a cluster whose member base URLs are `nodes`,
    /// listening on the matching pre-reserved port, with its own data directory.
    fn boot(data_dir: &PathBuf, node_id: u32, nodes: &str, port: u16) -> Self {
        Self::boot_with(data_dir, node_id, nodes, port, &[])
    }

    /// Like [`boot`](Self::boot) but sets additional environment variables (e.g.
    /// `NANOBPMN_JOURNAL_SEGMENTED=1` for the bounded-disk path).
    fn boot_with(
        data_dir: &PathBuf,
        node_id: u32,
        nodes: &str,
        port: u16,
        extra_env: &[(&str, &str)],
    ) -> Self {
        std::fs::create_dir_all(data_dir).expect("create node data dir");
        let mut cmd = server_command();
        cmd.env("NANOBPMN_DATA_DIR", data_dir)
            .env("NANOBPMN_NODES", nodes)
            // #2302: a multi-node topology refuses to start without a secret.
            .env("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret")
            .env("NANOBPMN_NODE_ID", node_id.to_string())
            .env("NANOBPMN_PARTITIONS", NUM_PARTITIONS.to_string())
            .env("PORT", port.to_string());
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn server binary");
        let stdout_thread = drain_stdout(&mut child, port);
        let node = Self {
            child,
            port,
            stdout_thread: Some(stdout_thread),
        };
        node.wait_until_ready();
        node
    }

    /// Polls a wired route until the node answers HTTP, so callers never race the
    /// bind/serve startup window. Probes `/topology`, which is served locally and
    /// never forwards to a peer, so a node reboots readily even when its peer is
    /// down.
    fn wait_until_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if let Some((status, _)) = try_request(self.port, "GET", &path("/topology"), None) {
                assert_eq!(status, 200, "unexpected readiness probe status");
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("node on port {} never became ready", self.port);
    }

    fn request(&self, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        try_request(self.port, method, path, body)
            .unwrap_or_else(|| panic!("{method} {path} failed: connection error"))
    }

    fn request_until(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
        accept: impl Fn(u16, &str) -> bool,
    ) -> (u16, String) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let (status, resp) = self.request(method, path, body);
            if accept(status, &resp) || Instant::now() >= deadline {
                return (status, resp);
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        kill_child_tree(&mut self.child);
        let _ = self.child.wait();
        if let Some(stdout_thread) = self.stdout_thread.take() {
            let _ = stdout_thread.join();
        }
    }
}

/// Minimal HTTP/1.1 client: sends one request with `Connection: close` and reads
/// the whole response to EOF. Returns `(status, body)` or `None` on a connection
/// error (used by the readiness poll).
fn try_request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    try_request_typed(port, method, path, "application/json", body)
}

/// [`try_request`] with an explicit `Content-Type` (e.g. a multipart deploy).
fn try_request_typed(
    port: u16,
    method: &str,
    path: &str,
    content_type: &str,
    body: Option<&str>,
) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .expect("set write timeout");

    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).expect("write request");
    stream.flush().expect("flush request");

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    let raw = String::from_utf8_lossy(&raw);

    let status = raw
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("parse status line");
    let body = raw
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    Some((status, body))
}

/// Whether a process-definition search response contains the `demo` definition.
fn body_has_demo(body: &str) -> bool {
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

/// Boots a 2-node, 4-partition cluster and waits until BOTH nodes have projected
/// the seeded `demo` definition (proving node 0's startup broadcast reached node
/// 1), so creates can be placed on either node's partitions.
fn boot_cluster(scratch: &ScratchDir) -> (Node, Node) {
    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("http://127.0.0.1:{p0},http://127.0.0.1:{p1}");

    let node0 = Node::boot(&scratch.path.join("node0"), 0, &nodes, p0);
    let node1 = Node::boot(&scratch.path.join("node1"), 1, &nodes, p1);

    for node in [&node0, &node1] {
        let (status, body) = node.request_until(
            "POST",
            &path("/process-definitions/search"),
            Some("{}"),
            |status, body| status == 200 && body_has_demo(body),
        );
        assert_eq!(status, 200, "definition search failed: {body}");
        assert!(
            body_has_demo(&body),
            "demo definition never replicated: {body}"
        );
    }

    // Peer-link barrier. Node 0 boots first, so its early dials to node 1 fail
    // and open node 0's per-peer circuit-breaker (500 ms cooldown). The
    // definition barrier above does not cross the command-forwarding link, so
    // without this a test's first forwarded command can land inside the
    // cooldown and get `503 circuit-open`. Cancelling a nonexistent instance on
    // a partition the OTHER node owns is forwarded over that link and answers
    // 404 only once the link is up (503 while the breaker is open); it mutates
    // no state, so tests that count instances or jobs are unaffected.
    for (node, peer_partition) in [(&node0, 1u64), (&node1, 0u64)] {
        let missing_key = (peer_partition << 51) | 1;
        let (status, body) = node.request_until(
            "POST",
            &path(&format!("/process-instances/{missing_key}/cancellation")),
            Some("{}"),
            |status, _| status == 404,
        );
        assert_eq!(status, 404, "peer link never came up: {body}");
    }
    (node0, node1)
}

/// Creates a `demo` instance through `node`, returning its instance key.
fn create_via(node: &Node) -> u64 {
    let (status, body) = node.request(
        "POST",
        &path("/process-instances"),
        Some(r#"{"processDefinitionId":"demo"}"#),
    );
    assert_eq!(status, 200, "create failed: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("create response is JSON");
    json["processInstanceKey"]
        .as_str()
        .expect("processInstanceKey present")
        .parse()
        .expect("numeric instance key")
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------

#[test]
fn creates_at_one_gateway_are_placed_across_the_whole_cluster() {
    let scratch = ScratchDir::new();
    let (node0, node1) = boot_cluster(&scratch);

    // Drive every create through node 0 only. Placement round-robins over all
    // four partitions, so instances must be minted on partitions node 0 owns
    // (0 & 2, in-process) AND partitions node 1 owns (1 & 3, forwarded over the
    // Falcon protocol) — proving cross-node create forwarding.
    let mut seen = [0usize; NUM_PARTITIONS as usize];
    for _ in 0..(NUM_PARTITIONS * 4) {
        let key = create_via(&node0);
        seen[partition_of(key) as usize] += 1;
    }
    for (p, count) in seen.iter().enumerate() {
        assert!(
            *count > 0,
            "no instance landed on partition {p}; create placement did not span the cluster: {seen:?}"
        );
    }

    // node 1 never received a single create directly, yet the cluster minted
    // instances on its partitions — confirming node 0 forwarded them.
    drop(node1);
}

#[test]
fn a_worker_at_one_gateway_drains_jobs_from_the_whole_cluster() {
    let scratch = ScratchDir::new();
    let (node0, _node1) = boot_cluster(&scratch);

    // Create a batch through node 0 so jobs are parked on every partition.
    const N: usize = 16;
    let mut created_partitions = std::collections::HashSet::new();
    for _ in 0..N {
        let key = create_via(&node0);
        created_partitions.insert(partition_of(key));
    }
    assert!(
        created_partitions.len() > 1,
        "test needs jobs on multiple partitions, got {created_partitions:?}"
    );

    // A REST worker that ONLY ever talks to node 0: activate + complete in a loop.
    // Job aggregation must feed it jobs from node 1's partitions too, and each
    // completion must route back to the owning node. Success = every job
    // completes and the set spans partitions owned by BOTH nodes.
    let mut completed_partitions = std::collections::HashSet::new();
    let mut completed = 0usize;
    let deadline = Instant::now() + Duration::from_secs(20);
    while completed < N && Instant::now() < deadline {
        let (status, resp) = node0.request(
            "POST",
            &path("/jobs/activation"),
            Some(r#"{"type":"demo-work","worker":"int-test","maxJobsToActivate":8,"timeout":60000,"requestTimeout":250}"#),
        );
        assert_eq!(status, 200, "activation failed: {resp}");
        let json: serde_json::Value = serde_json::from_str(&resp).expect("activation JSON");
        let jobs = json["jobs"].as_array().expect("jobs array");
        for job in jobs {
            let job_key: u64 = job["jobKey"]
                .as_str()
                .expect("jobKey")
                .parse()
                .expect("numeric");
            completed_partitions.insert(partition_of(job_key));
            let (cstatus, cbody) = node0.request(
                "POST",
                &path(&format!("/jobs/{job_key}/completion")),
                Some(r#"{"variables":{}}"#),
            );
            assert_eq!(cstatus, 204, "completion failed for job {job_key}: {cbody}");
            completed += 1;
        }
    }

    assert_eq!(
        completed, N,
        "every parked job must complete via the single gateway"
    );
    // node 0 owns partitions 0 & 2; node 1 owns 1 & 3. The drained set must
    // include at least one partition from EACH node, proving aggregation +
    // completion routing crossed the node boundary.
    let from_node0 = completed_partitions.iter().any(|p| p % 2 == 0);
    let from_node1 = completed_partitions.iter().any(|p| p % 2 == 1);
    assert!(
        from_node0 && from_node1,
        "drained jobs must span both nodes' partitions, got {completed_partitions:?}"
    );
}

/// Bounded-disk clustered recovery: with the segmented journal enabled, a node
/// that does NOT own the deployment partition (node 1 owns 1 & 3) must recover a
/// replicated `ProcessDeployed` — and the instances that reference it — purely
/// from its own on-disk journal after an independent restart, with its peer
/// down. This exercises the segmented clustered boot path (`recover_multi` +
/// write-tag demux + the version-guarded deployment broadcast).
#[test]
fn segmented_node_recovers_replicated_deployment_after_restart() {
    let scratch = ScratchDir::new();
    let seg: &[(&str, &str)] = &[("NANOBPMN_JOURNAL_SEGMENTED", "1")];

    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("http://127.0.0.1:{p0},http://127.0.0.1:{p1}");
    let dir0 = scratch.path.join("node0");
    let dir1 = scratch.path.join("node1");

    let node0 = Node::boot_with(&dir0, 0, &nodes, p0, seg);
    let node1 = Node::boot_with(&dir1, 1, &nodes, p1, seg);

    // Both nodes must see the replicated demo definition before we proceed.
    for node in [&node0, &node1] {
        let (status, body) = node.request_until(
            "POST",
            &path("/process-definitions/search"),
            Some("{}"),
            |status, body| status == 200 && body_has_demo(body),
        );
        assert_eq!(status, 200, "definition search failed: {body}");
        assert!(body_has_demo(&body), "demo never replicated: {body}");
    }

    // Create instances until at least one lands on a partition node 1 owns
    // (1 or 3), so we have durable node-1 state that depends on the replicated
    // definition.
    let mut node1_instance: Option<u64> = None;
    for _ in 0..(NUM_PARTITIONS * 4) {
        let key = create_via(&node0);
        if partition_of(key) % 2 == 1 {
            node1_instance = Some(key);
            break;
        }
    }
    let node1_instance = node1_instance.expect("an instance must land on a node-1 partition");

    // Bring the WHOLE cluster down, then reboot ONLY node 1 (its peer stays
    // down), so nothing can re-replicate the definition to it: it must recover
    // the definition and the instance from its own segmented journal alone.
    drop(node0);
    drop(node1);
    let node1 = Node::boot_with(&dir1, 1, &nodes, p1, seg);

    let (status, body) = node1.request("POST", &path("/process-definitions/search"), Some("{}"));
    assert_eq!(status, 200, "post-restart definition search failed: {body}");
    assert!(
        body_has_demo(&body),
        "node 1 lost the replicated demo definition across a segmented restart: {body}"
    );

    let (istatus, ibody) = node1.request(
        "GET",
        &path(&format!("/process-instances/{node1_instance}")),
        None,
    );
    assert_eq!(
        istatus, 200,
        "node 1 lost instance {node1_instance} across a segmented restart: {ibody}"
    );
}

// ----------------------------------------------------------------------------
// Falcon create placement
// ----------------------------------------------------------------------------

/// A tiny blocking WebSocket text client — HTTP upgrade, masked client text
/// frames (a zero mask is the identity transform, valid per RFC 6455), and a
/// frame reader that skips non-text/control frames. Enough to drive
/// `createInstance` over `/falcon` and read each `commandResult`.
struct WsClient {
    stream: TcpStream,
}

impl WsClient {
    fn connect(port: u16) -> Self {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect ws");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("set read timeout");
        let request = "GET /falcon HTTP/1.1\r\n\
             Host: localhost\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             \r\n";
        stream
            .write_all(request.as_bytes())
            .expect("write ws handshake");
        // Read response headers byte-by-byte up to the blank line so following
        // WebSocket frame bytes stay unread on the socket.
        let mut headers = Vec::new();
        let mut byte = [0u8; 1];
        while stream.read_exact(&mut byte).is_ok() {
            headers.push(byte[0]);
            if headers.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let status_line = String::from_utf8_lossy(&headers).to_string();
        assert!(
            status_line.contains("101"),
            "expected 101 Switching Protocols, got: {status_line}"
        );
        Self { stream }
    }

    /// Sends a JSON value as one masked text frame (zero mask = identity).
    fn send(&mut self, value: &serde_json::Value) {
        let payload = serde_json::to_vec(value).expect("serialize client frame");
        let mut frame = vec![0x81u8]; // FIN + text opcode.
        let len = payload.len();
        if len < 126 {
            frame.push(0x80 | len as u8);
        } else if len <= u16::MAX as usize {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            frame.push(0x80 | 127);
            frame.extend_from_slice(&(len as u64).to_be_bytes());
        }
        frame.extend_from_slice(&[0, 0, 0, 0]); // zero mask key.
        frame.extend_from_slice(&payload);
        self.stream.write_all(&frame).expect("write ws frame");
        self.stream.flush().expect("flush ws frame");
    }

    /// Reads one frame as `(opcode, payload)`, unmasking if needed.
    fn recv_frame(&mut self) -> (u8, Vec<u8>) {
        let mut header = [0u8; 2];
        self.stream.read_exact(&mut header).expect("read ws header");
        let opcode = header[0] & 0x0F;
        let masked = header[1] & 0x80 != 0;
        let mut len = (header[1] & 0x7F) as usize;
        if len == 126 {
            let mut ext = [0u8; 2];
            self.stream.read_exact(&mut ext).expect("read ext len");
            len = u16::from_be_bytes(ext) as usize;
        } else if len == 127 {
            let mut ext = [0u8; 8];
            self.stream.read_exact(&mut ext).expect("read ext len");
            len = u64::from_be_bytes(ext) as usize;
        }
        let mut mask = [0u8; 4];
        if masked {
            self.stream.read_exact(&mut mask).expect("read mask");
        }
        let mut payload = vec![0u8; len];
        self.stream
            .read_exact(&mut payload)
            .expect("read ws payload");
        if masked {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i % 4];
            }
        }
        (opcode, payload)
    }

    /// Reads text frames until one whose `"type"` is `wanted`, skipping the
    /// rest (welcome/submissionCredits/heartbeat/...). Panics on close/timeout.
    fn recv_until(&mut self, wanted: &str) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            let (opcode, payload) = self.recv_frame();
            match opcode {
                0x1 => {
                    let value: serde_json::Value =
                        serde_json::from_slice(&payload).expect("server frame is JSON");
                    if value["type"].as_str() == Some(wanted) {
                        return value;
                    }
                }
                0x8 => panic!("server closed the connection while awaiting {wanted}"),
                _ => {}
            }
        }
        panic!("timed out awaiting {wanted}");
    }
}

#[test]
fn stream_creates_at_one_gateway_are_placed_across_the_whole_cluster() {
    let scratch = ScratchDir::new();
    let (node0, node1) = boot_cluster(&scratch);

    // Drive every create through node 0's FALCON (fire-and-forget), the
    // path benchmark producers and the SDK use. Before stream-create placement
    // existed, all of these landed on node 0's own partitions only; the per-node
    // metrics then (correctly) showed every instance on one node. Placement must
    // now round-robin over all four partitions, minting instances on node 0's
    // (0 & 2, in-process) AND node 1's (1 & 3, forwarded over the command
    // stream) — matching the REST create-placement guarantee.
    let mut ws = WsClient::connect(node0.port);
    let mut seen = [0usize; NUM_PARTITIONS as usize];
    for corr in 0..(NUM_PARTITIONS * 4) {
        ws.send(&serde_json::json!({
            "type": "createInstance",
            "corr": corr,
            "processDefinitionId": "demo",
        }));
        let result = ws.recv_until("commandResult");
        assert_eq!(
            result["status"].as_u64(),
            Some(200),
            "stream create failed: {result}"
        );
        let key: u64 = result["body"]["processInstanceKey"]
            .as_str()
            .expect("processInstanceKey present")
            .parse()
            .expect("numeric instance key");
        seen[partition_of(key) as usize] += 1;
    }
    for (p, count) in seen.iter().enumerate() {
        assert!(
            *count > 0,
            "no stream-created instance landed on partition {p}; stream create \
             placement did not span the cluster: {seen:?}"
        );
    }

    // node 1 never received a create directly over its own socket, yet the
    // cluster minted instances on its partitions — proving node 0 forwarded
    // fire-and-forget stream creates to it.
    drop(node1);
}

/// A one-user-task process (with DI) for the usage-ledger fan-out test.
const USAGE_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="usage_fanout" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="review" />
    <bpmn:userTask id="review"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:userTask>
    <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d"><bpmndi:BPMNPlane id="p" bpmnElement="usage_fanout">
    <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="review_di" bpmnElement="review"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="350" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="350" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>
"#;

/// The cluster-wide usage metrics answered by `node` (#3278 / #3385).
fn usage_metrics(node: &Node) -> serde_json::Value {
    let (status, body) = node.request(
        "GET",
        &path("/system/usage-metrics?startTime=1970-01-01T00:00:00Z&endTime=2100-01-01T00:00:00Z"),
        None,
    );
    assert_eq!(status, 200, "usage metrics failed: {body}");
    serde_json::from_str(&body).expect("usage metrics JSON")
}

/// #3385 (deferred from #3357): the usage ledger fans out across the whole
/// cluster. Root instances and user-task assignments recorded on partitions
/// owned by BOTH nodes are counted by `getUsageMetrics` at EITHER gateway,
/// identically, and an assignee seen on both nodes counts once cluster-wide
/// (a per-node sum would double-count it). Assignments made through one
/// gateway on the peer's partitions must emit their `assigned_at` usage on
/// the owning member, so the peer's ledger reports them.
#[test]
fn usage_metrics_fan_out_across_every_cluster_member() {
    let scratch = ScratchDir::new();
    let (node0, node1) = boot_cluster(&scratch);

    let baseline = usage_metrics(&node0)["processInstances"]
        .as_i64()
        .expect("processInstances");

    let boundary = "----nanoUsageFanoutBoundary";
    let deploy = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"usage.bpmn\"\r\nContent-Type: application/octet-stream\r\n\r\n{USAGE_BPMN}\r\n\
         --{boundary}--\r\n"
    );
    let (status, body) = try_request_typed(
        node0.port,
        "POST",
        &path("/deployments"),
        &format!("multipart/form-data; boundary={boundary}"),
        Some(&deploy),
    )
    .expect("deploy request");
    assert_eq!(status, 200, "deploy failed: {body}");

    // Create through node 0 until both nodes' partitions hold instances.
    const N: usize = 8;
    let mut instances = Vec::new();
    for _ in 0..N {
        let (status, body) = node0.request_until(
            "POST",
            &path("/process-instances"),
            Some(r#"{"processDefinitionId":"usage_fanout"}"#),
            |status, _| status == 200,
        );
        assert_eq!(status, 200, "create failed: {body}");
        let json: serde_json::Value = serde_json::from_str(&body).expect("create JSON");
        let key: u64 = json["processInstanceKey"]
            .as_str()
            .expect("processInstanceKey")
            .parse()
            .expect("numeric key");
        instances.push(key);
    }
    assert!(
        instances.iter().any(|k| partition_of(*k).is_multiple_of(2))
            && instances.iter().any(|k| partition_of(*k) % 2 == 1),
        "instances must span both nodes' partitions: {instances:?}"
    );

    // Every user task. The user-task search answers from the gateway's own
    // partitions, so union both members' results until all N are projected.
    let task_keys = |node: &Node| -> Vec<u64> {
        let (status, body) = node.request(
            "POST",
            &path("/user-tasks/search"),
            Some(r#"{"filter":{"processDefinitionId":"usage_fanout"},"page":{"limit":100}}"#),
        );
        assert_eq!(status, 200, "user-task search failed: {body}");
        let json: serde_json::Value = serde_json::from_str(&body).expect("search JSON");
        json["items"]
            .as_array()
            .expect("items")
            .iter()
            .map(|t| {
                t["userTaskKey"]
                    .as_str()
                    .expect("userTaskKey")
                    .parse()
                    .expect("numeric")
            })
            .collect()
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut tasks: Vec<u64> = loop {
        let mut all = task_keys(&node0);
        all.extend(task_keys(&node1));
        all.sort_unstable();
        all.dedup();
        if all.len() >= N || Instant::now() >= deadline {
            break all;
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    tasks.sort_unstable();
    assert_eq!(
        tasks.len(),
        N,
        "every instance parks a user task: {tasks:?}"
    );

    // "alice" on every task (both nodes); "bob" only on one task of node 1's
    // partitions. Distinct cluster-wide assignees: exactly 2.
    let bob_task = *tasks
        .iter()
        .find(|k| partition_of(**k) % 2 == 1)
        .expect("a task on node 1");
    for task in &tasks {
        let assignee = if *task == bob_task { "bob" } else { "alice" };
        let (status, body) = node0.request(
            "POST",
            &path(&format!("/user-tasks/{task}/assignment")),
            Some(&format!(r#"{{"assignee":"{assignee}"}}"#)),
        );
        assert_eq!(status, 204, "assign {task} failed: {body}");
    }
    assert!(
        tasks
            .iter()
            .any(|k| *k != bob_task && partition_of(*k) % 2 == 1),
        "alice needs a task on node 1 too for the distinct-count check: {tasks:?}"
    );
    assert!(
        tasks.iter().any(|k| partition_of(*k).is_multiple_of(2)),
        "alice needs a task on node 0: {tasks:?}"
    );

    let expected_instances = baseline + N as i64;
    for node in [&node0, &node1] {
        let usage = usage_metrics(node);
        assert_eq!(
            usage["processInstances"].as_i64(),
            Some(expected_instances),
            "gateway {} must count every member's root instances: {usage}",
            node.port
        );
        assert_eq!(
            usage["assignees"].as_i64(),
            Some(2),
            "gateway {} must count assignees distinctly across members: {usage}",
            node.port
        );
        assert_eq!(usage["decisionInstances"].as_i64(), Some(0), "{usage}");
    }
}
