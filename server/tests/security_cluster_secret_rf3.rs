//! Cluster-secret rotation across a real RF=3 cluster, node by node
//! (https://github.com/nanobpm/nano-bpm/issues/3042, split out of #2613).
//!
//! `security_cluster_secret.rs` proves one node hot-reloads its
//! `[cluster.secret] file`; `secret::tests::nodes_rotated_one_at_a_time_keep_talking`
//! proves the runbook on the pure secret sets. This harness runs the runbook on
//! three real Raft members (RF=3) and checks peer traffic at every step:
//!
//! 1. **stage** — each node in turn accepts `next` (`current = old`, `next = new`);
//! 2. **flip** — each node in turn presents `new` (`current = new`, `next = old`);
//! 3. **retire** — each node in turn drops `old` (`current = new`).
//!
//! After every single-node file rewrite the harness waits until that node's
//! live secret set reflects it (no restart: the file is hot-reloaded), and
//! until a fresh outbound dial from it — captured while its peers are down —
//! presents its new `current` (the inbound set cannot tell `flip` from
//! `stage`). At every checkpoint each DIRECTED peer link is checked on the
//! acceptor's live `/cluster` handshake, then the harness drives replicated
//! creates through EVERY member. None may be dropped — a
//! refused peer would surface as a failed forward or a lost quorum (only the
//! product's explicit Tier-1 write backpressure `503` is retried
//! after a backoff, as it instructs). Established links never re-authenticate, so the rewritten node is
//! then restarted: it re-dials both peers presenting its current secret and
//! they re-dial it presenting theirs, which exercises the handshakes of the
//! mixed state for real. Once its links are back, every member must again
//! commit creates without a drop and serve every instance created so
//! far. Finally `old` is refused everywhere.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
mod server_guard;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use common::server_command;
use ports::{internal_port, reserve_node_ports};
use server_guard::ServerGuard;

const NODES: usize = 3;
const PARTITIONS: u64 = 3;
const OLD: &str = "rf3-rotation-old-cluster-secret";
const NEW: &str = "rf3-rotation-new-cluster-secret";
/// Creates driven through each member per check: one per partition is not
/// guaranteed by round-robin placement, so use a few more.
const CREATES_PER_NODE: usize = 2;

/// The rotation runbook's file contents, in order.
fn phases() -> [(&'static str, String); 3] {
    [
        ("stage", format!("current = \"{OLD}\"\nnext = \"{NEW}\"\n")),
        ("flip", format!("current = \"{NEW}\"\nnext = \"{OLD}\"\n")),
        ("retire", format!("current = \"{NEW}\"\n")),
    ]
}

struct Member {
    port: u16,
    data: PathBuf,
    config: PathBuf,
    secret_file: PathBuf,
    guard: Option<ServerGuard>,
}

struct Cluster {
    nodes: String,
    members: Vec<Member>,
    /// Last: fields drop in order, and a server whose data directory is deleted
    /// while it runs aborts.
    _dir: tempfile::TempDir,
}

impl Cluster {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ports = reserve_node_ports::<NODES>();
        let nodes = ports
            .iter()
            .map(|p| format!("http://127.0.0.1:{p}"))
            .collect::<Vec<_>>()
            .join(",");
        let members = ports
            .iter()
            .enumerate()
            .map(|(id, &port)| {
                let root = dir.path().join(format!("node{id}"));
                let data = root.join("data");
                std::fs::create_dir_all(&data).unwrap();
                let secret_file = root.join("cluster-secret.toml");
                std::fs::write(&secret_file, format!("current = \"{OLD}\"\n")).unwrap();
                let config = root.join("nanobpm.toml");
                std::fs::write(
                    &config,
                    format!(
                        // The plaintext secret gate; auto mTLS (#2575) derives
                        // its CA from the secret and is covered by
                        // cluster_tls::tests::secret_rotation_does_not_split_the_cluster.
                        "[cluster.secret]\nfile = {:?}\n\n[cluster.mtls]\nmode = \"off\"\n",
                        secret_file.display().to_string()
                    ),
                )
                .unwrap();
                Member {
                    port,
                    data,
                    config,
                    secret_file,
                    guard: None,
                }
            })
            .collect();
        Self {
            _dir: dir,
            nodes,
            members,
        }
    }

    fn start(&mut self, id: usize) {
        let m = &mut self.members[id];
        assert!(m.guard.is_none(), "node {id} already running");
        let mut cmd = server_command();
        cmd.stdout(Stdio::null())
            .env("NANOBPMN_DATA_DIR", &m.data)
            .env("NANOBPMN_NODES", &self.nodes)
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPMN_RF", NODES.to_string())
            .env("NANOBPMN_PARTITIONS", PARTITIONS.to_string())
            .env("NANOBPMN_RAFT", "1")
            .env("PORT", m.port.to_string())
            .env("NANOBPM_CONFIG", &m.config)
            // The file wins; a stale env secret must not matter.
            .env("NANOBPMN_CLUSTER_SECRET", "env-cluster-secret-ignored")
            .env_remove("NANOBPM_API_TOKEN")
            .env_remove("NANOBPMN_INTERNAL_ADDR")
            .env_remove("NANOBPMN_CLUSTER_TLS")
            .env_remove("NANOBPMN_CLUSTER_TLS_CERT")
            .env_remove("NANOBPMN_CLUSTER_TLS_KEY")
            .env_remove("NANOBPMN_CLUSTER_TLS_CA");
        m.guard = Some(ServerGuard::new(cmd.spawn().expect("spawn server")));
    }

    fn stop(&mut self, id: usize) {
        // ServerGuard kills the process group and reaps it on drop.
        self.members[id].guard = None;
    }

    fn port(&self, id: usize) -> u16 {
        self.members[id].port
    }

    fn assert_running(&self) {
        for (id, m) in self.members.iter().enumerate() {
            let guard = m.guard.as_ref().expect("member started");
            assert!(guard.exited().is_none(), "node {id} exited unexpectedly");
        }
    }
}

fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let bound = Duration::from_secs(15);
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let mut s = TcpStream::connect_timeout(&addr, bound).ok()?;
    s.set_read_timeout(Some(bound)).ok()?;
    s.set_write_timeout(Some(bound)).ok()?;
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).ok()?;
    let raw = String::from_utf8_lossy(&raw);
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b.to_string())?;
    Some((status, body))
}

/// A wait that takes longer than this is named in the test output. A healthy
/// cluster needs 1-2 s for its slowest step.
const SLOW: Duration = Duration::from_secs(5);

/// A step that took at least this long is listed when it ends.
const NOTABLE: Duration = Duration::from_millis(500);

/// Names a slow step while it is still waiting: nextest kills a test that runs
/// too long, and then only what was already printed tells which step it was in
/// (#5282).
struct StepWatch<'a> {
    what: &'a str,
    started: Instant,
    /// How long the step has run when it is named next.
    report_at: Duration,
}

impl<'a> StepWatch<'a> {
    fn new(what: &'a str) -> Self {
        Self {
            what,
            started: Instant::now(),
            report_at: SLOW,
        }
    }

    /// The line to print after `elapsed`, if one is due.
    fn report(&mut self, elapsed: Duration) -> Option<String> {
        (elapsed >= self.report_at).then(|| {
            self.report_at = elapsed + SLOW;
            format!("SLOW STEP: {elapsed:.1?} so far waiting for {}", self.what)
        })
    }

    fn still_waiting(&mut self) {
        if let Some(line) = self.report(self.started.elapsed()) {
            eprintln!("{line}");
        }
    }
}

impl Drop for StepWatch<'_> {
    fn drop(&mut self) {
        let took = self.started.elapsed();
        if took >= NOTABLE {
            eprintln!("{took:.1?} {}", self.what);
        }
    }
}

fn wait_for(what: &str, limit: Duration, mut f: impl FnMut() -> bool) {
    let mut watch = StepWatch::new(what);
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if f() {
            return;
        }
        watch.still_waiting();
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

#[test]
fn a_slow_step_is_named_while_it_still_waits() {
    let mut watch = StepWatch::new("node 1 to lead");
    assert_eq!(watch.report(SLOW / 2), None);
    let line = watch.report(SLOW).expect("named once it is slow");
    assert!(line.contains("node 1 to lead"), "{line}");
    assert_eq!(watch.report(SLOW + SLOW / 2), None, "not on every poll");
    assert!(watch.report(SLOW * 2).is_some(), "named again");
}

/// Whether `/cluster` on node `port` admits a peer presenting `secret`: a full
/// join must upgrade (101), a refused secret is 401; anything else fails.
fn admitted(port: u16, secret: &str) -> bool {
    use nano_falcon_protocol::cluster_join as cj;
    let raw = format!(
        "GET /cluster HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
         Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         {}: {}\r\n{}: {}\r\n\
         x-nano-cluster-secret: {secret}\r\n\r\n",
        cj::CLUSTER_VERSION_HEADER,
        cj::local_version_header(),
        cj::CLUSTER_FEATURES_HEADER,
        cj::local_features_header(),
    );
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], internal_port(port)));
    let bound = Duration::from_secs(10);
    let mut s = TcpStream::connect_timeout(&addr, bound).expect("connect /cluster");
    s.set_read_timeout(Some(bound)).unwrap();
    s.write_all(raw.as_bytes()).unwrap();
    match server_guard::read_status(&mut s) {
        Some(101) => true,
        Some(401) => false,
        other => panic!("unexpected /cluster status {other:?} for a peer join"),
    }
}

/// One member's `/debug/raft` leader per partition (-1 when unknown).
fn leaders(port: u16) -> Option<Vec<i64>> {
    let (200, body) = request(port, "GET", "/debug/raft", None)? else {
        return None;
    };
    let mut out = vec![-1i64; PARTITIONS as usize];
    for line in body.lines() {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
                .and_then(|v| v.parse::<i64>().ok())
        };
        if let (Some(p), Some(leader)) = (field("partition"), field("leader"))
            && let Some(slot) = usize::try_from(p).ok().and_then(|p| out.get_mut(p))
        {
            *slot = leader;
        }
    }
    Some(out)
}

/// Every member answers and agrees on a leader for every partition.
fn wait_converged(c: &Cluster, what: &str) {
    wait_for(what, Duration::from_secs(90), || {
        c.assert_running();
        let views: Option<Vec<_>> = (0..NODES).map(|id| leaders(c.port(id))).collect();
        views.is_some_and(|v| v[0].iter().all(|&l| l >= 0) && v.iter().all(|view| view == &v[0]))
    });
}

/// `none start -> service task -> end`, with DI: its instances stay ACTIVE,
/// so every member can serve every created instance at the end.
fn parked_bpmn(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="{id}-work" /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="work" />
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="work_di" bpmnElement="work"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="340" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="340" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// Deploys `demo` through `via` (multipart), retrying until a leader accepts it.
fn deploy_demo(c: &Cluster, via: usize) {
    let boundary = "----nanoRotationBoundary";
    let content = parked_bpmn("demo");
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"demo.bpmn\"\r\nContent-Type: application/octet-stream\r\n\r\n{content}\r\n\
         --{boundary}--\r\n"
    );
    let raw = format!(
        "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: multipart/form-data; boundary={boundary}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    wait_for("the demo deployment", Duration::from_secs(90), || {
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], c.port(via)));
        let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_secs(10)) else {
            return false;
        };
        let _ = s.set_read_timeout(Some(Duration::from_secs(30)));
        if s.write_all(raw.as_bytes()).is_err() {
            return false;
        }
        server_guard::read_status(&mut s) == Some(200)
    });
}

/// Creates one `demo` instance through `via`: its key, or what came back.
fn try_create(c: &Cluster, via: usize) -> Result<String, String> {
    let (status, body) = request(
        c.port(via),
        "POST",
        "/v2/process-instances",
        Some(r#"{"processDefinitionId":"demo"}"#),
    )
    .ok_or("no response")?;
    let key = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v["processInstanceKey"].as_str().map(str::to_string));
    match key {
        Some(key) if status == 200 => Ok(key),
        _ => Err(format!("{status} {body}")),
    }
}

/// Creates one instance through `via`. The only failure tolerated is the
/// product's own write-path backpressure (ADR-0020 Tier-1 admission control:
/// a `503` whose detail starts with [`TIER1_SHED`], "retry after a backoff"), which a 2-core runner
/// fsyncing three Raft logs hits under load and which says nothing about peer
/// links; the client backs off and retries as instructed. Any other failure
/// (a refused or broken peer link, a lost quorum, a forwarding error) is
/// dropped peer traffic and fails the test at once.
/// The detail of the Tier-1 shed. Matched on the detail, not the title: a shed
/// answered by a forwarding peer is re-titled `UNAVAILABLE` on the way back.
const TIER1_SHED: &str = "Admission control (ADR-0020 Tier-1)";

fn create_without_drop(c: &Cluster, via: usize, what: &str) -> String {
    let what = format!("{what} through node {via}");
    let mut watch = StepWatch::new(&what);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        watch.still_waiting();
        match try_create(c, via) {
            Ok(key) => return key,
            Err(got) if got.starts_with("503 ") && got.contains(TIER1_SHED) => {
                assert!(
                    Instant::now() < deadline,
                    "{what}: backpressure never cleared: {got}"
                );
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(got) => panic!("{what} was dropped: {got}"),
        }
    }
}

/// Every member commits [`CREATES_PER_NODE`] replicated creates, none dropped
/// (see [`create_without_drop`]).
fn drive_strict(c: &Cluster, step: &str, keys: &mut Vec<String>) {
    for via in 0..NODES {
        for n in 0..CREATES_PER_NODE {
            keys.push(create_without_drop(c, via, &format!("{step}: create #{n}")));
        }
    }
}

/// Waits until every member serves `demo` and commits a create (link barrier
/// after a restart; retries are allowed here, not in [`drive_strict`]).
fn wait_links(c: &Cluster, step: &str) {
    for via in 0..NODES {
        wait_for(
            &format!("{step}: node {via} to commit a create"),
            Duration::from_secs(60),
            || try_create(c, via).is_ok(),
        );
    }
}

/// Every member serves every instance created so far.
fn assert_visible_everywhere(c: &Cluster, step: &str, keys: &[String]) {
    for id in 0..NODES {
        for key in keys {
            let path = format!("/v2/process-instances/{key}");
            wait_for(
                &format!("{step}: instance {key} on node {id}"),
                Duration::from_secs(30),
                || matches!(request(c.port(id), "GET", &path, None), Some((200, _))),
            );
        }
    }
}

/// The secret node `id` presents on its outbound peer dials once `phase` is
/// written to its file.
fn presented(phase: &str) -> &'static str {
    match phase {
        "stage" => OLD,
        "flip" | "retire" => NEW,
        other => panic!("unknown phase {other}"),
    }
}

/// Every DIRECTED peer link `x -> y` admits what `x` presents: `y`'s live
/// accepted set (probed on its real `/cluster` handshake) must take `x`'s
/// current secret. A successful create only proves a majority is reachable,
/// so it could hide one refused direction; this checks each one.
fn assert_every_directed_link(c: &Cluster, presents: &[&str; NODES], step: &str) {
    for (x, secret) in presents.iter().enumerate() {
        for y in (0..NODES).filter(|&y| y != x) {
            assert!(
                admitted(c.port(y), secret),
                "{step}: node {y} refuses the secret node {x} presents (link {x} -> {y})"
            );
        }
    }
}

/// Proves the still-running node `id` hot-reloaded its OUTBOUND credential:
/// both peers are stopped, a capture listener takes the place of one peer's
/// internal port, and the fresh dials `id` makes to it (the only live node,
/// so the only dialer) must present `expected`. The peers are then restarted
/// on their data and the cluster re-converges; `id` is never restarted here.
fn assert_outbound_presents(c: &mut Cluster, id: usize, expected: &str, step: &str) {
    let others: Vec<usize> = (0..NODES).filter(|&o| o != id).collect();
    for &o in &others {
        c.stop(o);
    }
    let target = internal_port(c.port(others[0]));
    // port-owner: this function, until the capture ends. The port is leased to
    // the stopped peer, which binds it again.
    let listener = std::net::TcpListener::bind(("127.0.0.1", target)).expect("bind capture port");
    listener.set_nonblocking(true).unwrap();
    let header = nano_server_net::secret::CLUSTER_SECRET_HEADER.to_ascii_lowercase();
    // The file is polled (not watched), so the first dials after a rewrite
    // may still carry the previous `current`; a broken outbound hot-reload
    // never gets to `expected` and times out here instead.
    let mut last: Option<String> = None;
    let what = format!("{step}: node {id} to dial with its new secret");
    let mut watch = StepWatch::new(&what);
    let deadline = Instant::now() + Duration::from_secs(60);
    while last.as_deref() != Some(expected) {
        assert!(
            Instant::now() < deadline,
            "{step}: node {id} never presented the new outbound secret without a restart \
             (last fresh dial presented {:?})",
            last.as_deref().map(|l| if l == OLD {
                "old"
            } else if l == NEW {
                "new"
            } else {
                "other"
            })
        );
        watch.still_waiting();
        let Ok((mut s, _)) = listener.accept() else {
            std::thread::sleep(Duration::from_millis(50));
            continue;
        };
        let _ = s.set_nonblocking(false);
        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
            match s.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => raw.extend_from_slice(&buf[..n]),
            }
        }
        let _ = s.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n");
        if let Some(v) = String::from_utf8_lossy(&raw).lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            (k.trim().to_ascii_lowercase() == header).then(|| v.trim().to_string())
        }) {
            last = Some(v);
        }
    }
    drop(watch);
    drop(listener);
    for &o in &others {
        c.start(o);
    }
    wait_converged(c, &format!("{step}: leaders after the capture"));
    wait_links(c, &format!("{step} (peers back)"));
}

/// Waits until node `id`'s live secret set (hot-reloaded from its file) is
/// exactly what `phase` lists.
fn wait_reloaded(c: &Cluster, id: usize, phase: &str) {
    let port = c.port(id);
    let (old, new) = match phase {
        "stage" | "flip" => (true, true),
        "retire" => (false, true),
        other => panic!("unknown phase {other}"),
    };
    wait_for(
        &format!("{phase}: node {id} to reload its secret file"),
        Duration::from_secs(20),
        || admitted(port, OLD) == old && admitted(port, NEW) == new,
    );
}

#[test]
fn rf3_cluster_rotates_its_secret_node_by_node_without_dropping_peer_traffic() {
    let mut c = Cluster::new();
    for id in 0..NODES {
        c.start(id);
    }
    wait_converged(&c, "the initial cluster to elect leaders");
    deploy_demo(&c, 0);
    wait_links(&c, "boot");

    let mut keys = Vec::new();
    let mut presents = [OLD; NODES];
    assert_every_directed_link(&c, &presents, "before rotation");
    drive_strict(&c, "before rotation", &mut keys);

    for (phase, contents) in phases() {
        for id in 0..NODES {
            let step = format!("{phase} node {id}");
            std::fs::write(&c.members[id].secret_file, &contents).unwrap();
            // Hot reload, no restart: links stay up and traffic flows.
            wait_reloaded(&c, id, phase);
            c.assert_running();
            // Strict traffic across the reload while every member stays up:
            // a reload that breaks live peer links must fail here, before the
            // capture below restarts the peers and would mask it.
            drive_strict(&c, &format!("{step} (reloaded, all up)"), &mut keys);
            // The live node must present its new `current` on fresh dials
            // before it is restarted: `flip` accepts the same set as `stage`,
            // so `wait_reloaded` cannot see it, and the restart below would
            // reload the file from disk anyway, masking a broken outbound
            // hot-reload. This is the barrier for the reloaded checkpoint.
            assert_outbound_presents(&mut c, id, presented(phase), &step);
            presents[id] = presented(phase);
            assert_every_directed_link(&c, &presents, &format!("{step} (reloaded)"));
            drive_strict(&c, &format!("{step} (reloaded)"), &mut keys);

            // Fresh handshakes in this mixed state: the node re-dials its
            // peers with its new `current`, and they re-dial it with theirs.
            c.stop(id);
            c.start(id);
            wait_converged(&c, &format!("{step}: leaders after the restart"));
            wait_links(&c, &format!("{step} (restarted)"));
            c.assert_running();
            assert_every_directed_link(&c, &presents, &format!("{step} (restarted)"));
            drive_strict(&c, &format!("{step} (restarted)"), &mut keys);
        }
    }

    assert_visible_everywhere(&c, "after rotation", &keys);
    for id in 0..NODES {
        assert!(!admitted(c.port(id), OLD), "node {id} still accepts `old`");
        assert!(admitted(c.port(id), NEW), "node {id} refuses `new`");
    }
}
