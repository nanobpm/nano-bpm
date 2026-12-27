//! Real-process crash test for the leader-durable hand-off receiver (#4405,
//! follow-up of #4371, part of #4303).
//!
//! #4371 pins the durable hand-off receiver in-process: the Raft core is shut
//! down and rebuilt from the on-disk log. This harness drives the same property
//! on real server processes with durable data directories and an OS kill:
//!
//! 1. **boot** — three members (RF=3, leader-durable replication,
//!    `NANOBPMN_RECLAIM_HANDOFF=1`); the static
//!    owner of partition [`P`] leads it and acknowledges creates on it.
//! 2. **failover** — the owner is SIGKILLed; a survivor becomes the
//!    incumbent of [`P`] and acknowledges more creates on it.
//! 3. **hand-off** — the owner restarts, asks the incumbent for a hand-off and
//!    receives the vote (it leads [`P`] on every member's view). It
//!    acknowledges more creates as the sole voter.
//! 4. **crash** — the receiver is SIGKILLed right after and restarted on the
//!    same data directory. It must resume the SAME lineage (its term never goes
//!    back, its log keeps every entry it had) with every acknowledged instance,
//!    and exactly one member may lead [`P`].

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
use ports::reserve_node_ports;
use server_guard::ServerGuard;

const NODES: usize = 3;
const PARTITIONS: u64 = 3;
/// The partition under test, statically owned by node 1 (`p % NODES`).
const P: usize = 1;
const OWNER: usize = 1;
/// Acknowledged creates on [`P`] per phase.
const CREATES_PER_PHASE: usize = 3;
/// Leaderless supervisor passes (~500 ms each) before leader-durable
/// auto-recovery may promote a survivor: ~60 s. The crash/restart phase must
/// finish inside it ([`RESUME_BUDGET`]), so a promotion there is a defect,
/// not a legitimate failover; the initial failover waits it out.
const GRACE_TICKS: u32 = 120;
const RESUME_BUDGET: Duration = Duration::from_secs(40);

struct Member {
    port: u16,
    data: PathBuf,
    guard: Option<ServerGuard>,
}

struct Cluster {
    _dir: tempfile::TempDir,
    nodes: String,
    members: Vec<Member>,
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
                let data = dir.path().join(format!("node{id}")).join("data");
                std::fs::create_dir_all(&data).unwrap();
                Member {
                    port,
                    data,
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
            // The leader-durable hand-off (#4303): the leader is the sole
            // voter, the other replicas are learners.
            .env("NANOBPMN_REPLICATION", "leader-durable")
            .env("NANOBPMN_RECLAIM_HANDOFF", "1")
            .env(
                "NANOBPMN_LEADER_DURABLE_GRACE_TICKS",
                GRACE_TICKS.to_string(),
            )
            // #2302: a multi-node topology refuses to start without a secret.
            .env("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret")
            .env("NANOBPMN_CLUSTER_TLS", "off")
            // Members share one disk on a runner; admission control is not
            // under test (see rf3_create_failover_e2e).
            .env("NANOBPMN_TIER1", "0")
            .env("NANOBPMN_CREATE_PLACEMENT", "protect")
            .env("PORT", m.port.to_string())
            .env_remove("NANOBPM_CONFIG")
            .env_remove("NANOBPM_API_TOKEN")
            .env_remove("NANOBPMN_INTERNAL_ADDR")
            .env_remove("NANOBPMN_CLUSTER_TLS_CERT")
            .env_remove("NANOBPMN_CLUSTER_TLS_KEY")
            .env_remove("NANOBPMN_CLUSTER_TLS_CA");
        m.guard = Some(ServerGuard::new(cmd.spawn().expect("spawn server")));
    }

    /// SIGKILLs the member's process group (`ServerGuard`'s drop) and reaps it:
    /// no shutdown hook runs, so only what is already on disk survives.
    fn kill(&mut self, id: usize) {
        self.members[id].guard = None;
    }

    fn port(&self, id: usize) -> u16 {
        self.members[id].port
    }

    fn running(&self) -> Vec<usize> {
        (0..NODES)
            .filter(|&id| self.members[id].guard.is_some())
            .collect()
    }

    fn assert_running(&mut self) {
        for (id, m) in self.members.iter_mut().enumerate() {
            if let Some(guard) = m.guard.as_mut() {
                assert!(guard.exited().is_none(), "node {id} exited unexpectedly");
            }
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

fn wait_for(what: &str, limit: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

/// One member's own `/debug/raft` line for partition [`P`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RaftView {
    leading: bool,
    term: i64,
    leader: i64,
    last_log: i64,
    applied: i64,
}

fn raft_view(port: u16) -> Option<RaftView> {
    let (200, body) = request(port, "GET", "/debug/raft", None)? else {
        return None;
    };
    body.lines().find_map(|line| {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
        };
        let num = |k: &str| field(k).and_then(|v| v.parse::<i64>().ok());
        (num("partition")? == P as i64).then_some(())?;
        Some(RaftView {
            leading: field("state")? == "Leader",
            term: num("term")?,
            leader: num("leader")?,
            last_log: num("last_log")?,
            applied: num("applied")?,
        })
    })
}

/// Waits until every running member names `leader` as the leader of [`P`] and
/// `leader` itself reports the `Leader` state; returns the leader's view.
fn wait_leads(c: &Cluster, leader: usize, what: &str) -> RaftView {
    let mut out = None;
    wait_for(what, Duration::from_secs(90), || {
        let views: Option<Vec<_>> = c
            .running()
            .iter()
            .map(|&id| raft_view(c.port(id)))
            .collect();
        let Some(views) = views else { return false };
        let ok = views.iter().all(|v| v.leader == leader as i64)
            && raft_view(c.port(leader)).is_some_and(|v| v.leading);
        if ok {
            out = raft_view(c.port(leader));
        }
        ok && out.is_some()
    });
    out.unwrap()
}

/// Waits until every running member has APPLIED [`P`] through `leader`'s
/// current log index (promotion seeds from the applied replica engine, so an
/// equal `last_log` alone could still hide an unapplied acknowledged create).
fn wait_caught_up(c: &Cluster, leader: usize, step: &str) {
    let target = raft_view(c.port(leader))
        .expect("leader view before the catch-up")
        .last_log;
    wait_for(
        &format!("{step}: the learners to apply through index {target}"),
        Duration::from_secs(60),
        || {
            let views: Option<Vec<_>> = c
                .running()
                .iter()
                .map(|&id| raft_view(c.port(id)))
                .collect();
            views.is_some_and(|v| v.iter().all(|x| x.applied >= target))
        },
    );
}

/// Each `(node, view)` seen leading, and the nodes whose view could not be read.
type LeaderObservations = (Vec<(usize, RaftView)>, Vec<usize>);

/// Records every member other than [`OWNER`] seen in the `Leader` state of
/// [`P`] while it runs, so no transient leader slips between two checks.
/// The watched survivors stay up throughout, so an unreadable view is a
/// monitoring gap (a leader could hide in it) and is recorded too.
struct LeaderWatch {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: std::thread::JoinHandle<LeaderObservations>,
}

impl LeaderWatch {
    fn start(ports: Vec<(usize, u16)>) -> Self {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let handle = std::thread::spawn(move || {
            let mut seen = Vec::new();
            let mut unreadable = Vec::new();
            while !flag.load(std::sync::atomic::Ordering::SeqCst) {
                for &(id, port) in &ports {
                    match raft_view(port) {
                        Some(v) if v.leading => seen.push((id, v)),
                        Some(_) => {}
                        None => unreadable.push(id),
                    }
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            (seen, unreadable)
        });
        Self { stop, handle }
    }

    fn finish(self) -> LeaderObservations {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        self.handle.join().unwrap()
    }
}

/// Waits until a surviving member leads [`P`] on every running member's view.
fn wait_failover(c: &Cluster) -> usize {
    let mut out = None;
    wait_for(
        "a survivor to take over the partition",
        Duration::from_secs(u64::from(GRACE_TICKS) / 2 + 90),
        || {
            let views: Option<Vec<_>> = c
                .running()
                .iter()
                .map(|&id| raft_view(c.port(id)))
                .collect();
            let Some(views) = views else { return false };
            let leader = views[0].leader;
            out = usize::try_from(leader)
                .ok()
                .filter(|&l| l != OWNER && views.iter().all(|v| v.leader == leader));
            out.is_some_and(|l| raft_view(c.port(l)).is_some_and(|v| v.leading))
        },
    );
    out.unwrap()
}

/// `none start -> service task -> end`, with DI: instances stay ACTIVE.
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
    let boundary = "----nanoHandoffBoundary";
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

/// Creates one `demo` instance through `via`: its key once acknowledged.
fn try_create(c: &Cluster, via: usize) -> Option<u64> {
    let (status, body) = request(
        c.port(via),
        "POST",
        "/v2/process-instances",
        Some(r#"{"processDefinitionId":"demo"}"#),
    )?;
    let key = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v["processInstanceKey"].as_str()?.parse::<u64>().ok());
    key.filter(|_| status == 200)
}

/// Acknowledges [`CREATES_PER_PHASE`] creates on partition [`P`] through `via`.
fn ack_creates_on_p(c: &Cluster, via: usize, step: &str, keys: &mut Vec<u64>) {
    let mut landed = 0;
    wait_for(
        &format!("{step}: {CREATES_PER_PHASE} acknowledged creates on partition {P}"),
        Duration::from_secs(90),
        || {
            if let Some(key) = try_create(c, via)
                && nanobpmn_engine_core::partition_of(key) == P as u64
            {
                keys.push(key);
                landed += 1;
            }
            landed >= CREATES_PER_PHASE
        },
    );
}

/// Every running member serves every acknowledged instance.
fn assert_visible_everywhere(c: &Cluster, step: &str, keys: &[u64]) {
    for id in c.running() {
        for key in keys {
            let path = format!("/v2/process-instances/{key}");
            let mut last = None;
            let deadline = Instant::now() + Duration::from_secs(30);
            while Instant::now() < deadline {
                last = request(c.port(id), "GET", &path, None);
                if matches!(last, Some((200, _))) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            assert!(
                matches!(last, Some((200, _))),
                "{step}: acknowledged instance {key} is lost on node {id} (last answer {last:?})"
            );
        }
    }
}

/// Exactly one member reports the `Leader` state for [`P`]; every running
/// member must answer (an unreadable view could hide a second leader).
fn assert_single_leader(c: &Cluster, step: &str) {
    let mut views = Vec::new();
    wait_for(
        &format!("{step}: a readable Raft view from every member"),
        Duration::from_secs(30),
        || {
            let got: Option<Vec<_>> = c
                .running()
                .into_iter()
                .map(|id| raft_view(c.port(id)).map(|v| (id, v)))
                .collect();
            got.map(|g| views = g).is_some()
        },
    );
    let leading: Vec<usize> = views
        .iter()
        .filter(|(_, v)| v.leading)
        .map(|&(id, _)| id)
        .collect();
    assert_eq!(
        leading,
        vec![OWNER],
        "{step}: exactly the owner may lead partition {P}"
    );
}

#[test]
fn a_killed_handoff_receiver_resumes_the_same_lineage_with_every_acknowledged_entry() {
    let mut c = Cluster::new();
    for id in 0..NODES {
        c.start(id);
    }
    let mut keys = Vec::new();

    // 1. boot: the static owner leads P.
    wait_leads(&c, OWNER, "the owner to lead its partition at boot");
    deploy_demo(&c, 0);
    ack_creates_on_p(&c, OWNER, "boot", &mut keys);

    // Leader-durable ships to learners asynchronously (ADR 0003): let them
    // catch up so the failover keeps the boot writes.
    wait_caught_up(&c, OWNER, "boot");

    // 2. failover: the owner dies; the other member becomes the incumbent.
    c.kill(OWNER);
    let incumbent = wait_failover(&c);
    ack_creates_on_p(&c, incumbent, "failover", &mut keys);

    // 3. hand-off: the owner returns and receives the vote.
    c.start(OWNER);
    let handed = wait_leads(&c, OWNER, "the hand-off to move the vote to the owner");
    c.assert_running();
    ack_creates_on_p(&c, OWNER, "hand-off", &mut keys);
    let before_crash = raft_view(c.port(OWNER)).expect("receiver view before the crash");
    assert!(
        before_crash.leading,
        "the receiver holds the vote: {before_crash:?}"
    );
    assert!(before_crash.term >= handed.term);

    // 4. crash: SIGKILL the receiver as soon as it holds the vote and has
    // acknowledged writes, then restart it on the same data directory.
    // The old incumbent gave its vote away: it must not resume the lineage
    // (or form its own) while the receiver is down, rebooting or converging.
    // Watch from before the kill until cluster-wide convergence.
    let watch = LeaderWatch::start(
        (0..NODES)
            .filter(|&id| id != OWNER)
            .map(|id| (id, c.port(id)))
            .collect(),
    );
    let crashed_at = Instant::now();
    c.kill(OWNER);
    c.start(OWNER);
    let resumed = wait_leads(&c, OWNER, "every member to see the resumed receiver");
    let (other_led, unreadable) = watch.finish();
    assert_eq!(
        unreadable,
        Vec::<usize>::new(),
        "a survivor's raft view was unreadable while watching for a competing leader"
    );
    assert!(
        crashed_at.elapsed() < RESUME_BUDGET,
        "the receiver took {:?} to resume, past the {RESUME_BUDGET:?} budget kept below \
         the auto-recovery grace",
        crashed_at.elapsed()
    );
    assert_eq!(
        other_led,
        Vec::new(),
        "a member other than the receiver led partition {P} after the hand-off"
    );
    c.assert_running();
    assert!(
        resumed.term >= before_crash.term,
        "the receiver went back a term (a different lineage): {before_crash:?} -> {resumed:?}"
    );
    assert!(
        resumed.last_log >= before_crash.last_log,
        "the receiver lost log entries it acknowledged: {before_crash:?} -> {resumed:?}"
    );
    assert_single_leader(&c, "after the receiver restart");
    assert_visible_everywhere(&c, "after the receiver restart", &keys);

    // The resumed lineage still commits, and still has one leader.
    ack_creates_on_p(&c, OWNER, "after restart", &mut keys);
    assert_single_leader(&c, "after post-restart writes");
    assert_visible_everywhere(&c, "after post-restart writes", &keys);
}
