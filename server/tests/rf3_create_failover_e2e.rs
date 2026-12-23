//! End-to-end REST create coverage on a real RF=3 Raft cluster across a
//! failover and a restart (#2757, follow-up of #2735 / #2690).
//!
//! #2690: after a member restarted, a failover incumbent kept leading the
//! partitions the restarted member statically owns, and REST create placement
//! forwarded to the static owner instead of the current leader, so a
//! partition got no creates until leadership returned. #2735 fixed the
//! routing kernel (`placement::create_target`) and pinned it with unit tests
//! on routing targets; this harness drives the real binaries over HTTP:
//!
//! 1. **boot** — three members converge; creates through every member land on
//!    every partition.
//! 2. **failover** — one member is stopped; once the survivors agree on new
//!    leaders, creates through each survivor still land on every partition.
//! 3. **restart** — the member comes back; a survivor keeps leading the
//!    partition it statically owns (asserted), and creates through EVERY member (including the
//!    restarted one) must still land on every partition.
//!
//! Every create must succeed on its first attempt except for the product's
//! explicit Tier-1 backpressure (disabled here, see `start`), and every
//! instance must be readable from every member at the end. Reads by key while
//! a member is down are tracked separately in #4165.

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
/// Upper bound of creates through one member before every partition must have
/// received one. Round-robin placement covers them in `PARTITIONS` creates;
/// the slack only absorbs a weighted placement's skew.
const MAX_CREATES_PER_NODE: usize = 24;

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
            // #2302: a multi-node topology refuses to start without a secret.
            .env("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret")
            .env("NANOBPMN_CLUSTER_TLS", "off")
            // All members share one disk on a runner, so the ADR-0020 Tier-1
            // fsync guard would shed creates on the one healthy member during
            // recovery (#3592). Admission control is not under test here.
            .env("NANOBPMN_TIER1", "0")
            // Non-weighted, leader-aware placement: the default `balanced`
            // mode weights by gossiped load, so skewed or stale gossip could
            // starve a partition within the bounded coverage window.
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

    fn stop(&mut self, id: usize) {
        // ServerGuard kills the process group and reaps it on drop.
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

/// Every running member answers and agrees on a RUNNING leader for every
/// partition. Returns the agreed leader view.
fn wait_converged(c: &Cluster, what: &str) -> Vec<i64> {
    let running = c.running();
    let mut agreed = Vec::new();
    wait_for(what, Duration::from_secs(90), || {
        let views: Option<Vec<_>> = running.iter().map(|&id| leaders(c.port(id))).collect();
        let Some(v) = views else { return false };
        let ok = v[0]
            .iter()
            .all(|&l| usize::try_from(l).is_ok_and(|l| running.contains(&l)))
            && v.iter().all(|view| view == &v[0]);
        if ok {
            agreed = v[0].clone();
        }
        ok
    });
    agreed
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
    let boundary = "----nanoFailoverBoundary";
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
fn try_create(c: &Cluster, via: usize) -> Result<u64, String> {
    let (status, body) = request(
        c.port(via),
        "POST",
        "/v2/process-instances",
        Some(r#"{"processDefinitionId":"demo"}"#),
    )
    .ok_or("no response")?;
    let key = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v["processInstanceKey"].as_str()?.parse::<u64>().ok());
    match key {
        Some(key) if status == 200 => Ok(key),
        _ => Err(format!("{status} {body}")),
    }
}

/// The partition that owns a key, derived from the engine's key layout.
fn partition_of(key: u64) -> usize {
    usize::try_from(nanobpmn_engine_core::partition_of(key)).unwrap()
}

/// Waits until every running member serves `demo` and commits a create: the
/// barrier after a topology change (a forward may race a fresh election).
fn wait_creates_accepted(c: &Cluster, step: &str, keys: &mut Vec<u64>) {
    for via in c.running() {
        let mut got = None;
        wait_for(
            &format!("{step}: node {via} to commit a create"),
            Duration::from_secs(60),
            || {
                got = try_create(c, via).ok();
                got.is_some()
            },
        );
        keys.extend(got);
    }
}

/// Through every running member, strict creates (any failure fails the test)
/// must land on EVERY partition within [`MAX_CREATES_PER_NODE`].
fn assert_creates_cover_every_partition(c: &Cluster, step: &str, keys: &mut Vec<u64>) {
    for via in c.running() {
        let mut landed = [0usize; PARTITIONS as usize];
        let mut n = 0;
        while landed.contains(&0) {
            assert!(
                n < MAX_CREATES_PER_NODE,
                "{step}: creates through node {via} never covered every partition \
                 (landed per partition {landed:?}, leaders {:?})",
                leaders(c.port(via))
            );
            let key = try_create(c, via)
                .unwrap_or_else(|e| panic!("{step}: create #{n} through node {via} failed: {e}"));
            let p = partition_of(key);
            assert!(p < landed.len(), "{step}: key {key} names partition {p}");
            landed[p] += 1;
            keys.push(key);
            n += 1;
        }
    }
}

/// Every running member serves every instance created so far.
fn assert_visible_everywhere(c: &Cluster, step: &str, keys: &[u64]) {
    for id in c.running() {
        for key in keys {
            let path = format!("/v2/process-instances/{key}");
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let last = request(c.port(id), "GET", &path, None);
                if matches!(last, Some((200, _))) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{step}: instance {key} is not readable on node {id} (last answer {last:?})"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

#[test]
fn rf3_rest_creates_cover_every_partition_after_failover_and_restart() {
    let mut c = Cluster::new();
    for id in 0..NODES {
        c.start(id);
    }
    let mut keys = Vec::new();

    // 1. boot
    let boot = wait_converged(&c, "the initial cluster to elect leaders");
    deploy_demo(&c, 0);
    wait_creates_accepted(&c, "boot", &mut keys);
    assert_creates_cover_every_partition(&c, "boot", &mut keys);

    // 2. failover: stop a member that leads a partition, so at least one
    // partition must elect a new leader on a survivor.
    let victim = usize::try_from(boot[0]).unwrap();
    c.stop(victim);
    let after_failover = wait_converged(&c, &format!("failover after stopping node {victim}"));
    assert!(
        after_failover
            .iter()
            .all(|&l| usize::try_from(l).is_ok_and(|l| l != victim)),
        "a stopped node still leads: {after_failover:?}"
    );
    wait_creates_accepted(&c, "failover", &mut keys);
    c.assert_running();
    assert_creates_cover_every_partition(&c, "failover", &mut keys);
    // Reads by key during the failover are not asserted here: they still
    // route to the stopped static owner (#4165). Every instance is read back
    // from every member once the cluster is whole again, below.

    // 3. restart: the failover incumbents keep leadership, which is the
    // #2690 case (the restarted node statically owns a partition it does not
    // lead). Creates through every member must still cover every partition.
    // The victim statically owns partition `victim` (`p % NODES`, ADR 0072).
    // The failover incumbent of that partition is a healthy survivor, so the
    // returning member cannot depose it; assert that precondition before and
    // after the coverage check so the phase cannot pass with ownership and
    // leadership coinciding again.
    let owned = victim;
    let survivor_leads_owned = |view: &[i64], when: &str| {
        let leader = view[owned];
        assert!(
            usize::try_from(leader).is_ok_and(|l| l != victim),
            "#2690 precondition lost {when}: restarted node {victim} leads its statically \
             owned partition {owned} ({view:?})"
        );
    };
    survivor_leads_owned(&after_failover, "after failover");
    c.start(victim);
    let after_restart = wait_converged(&c, &format!("leaders after restarting node {victim}"));
    survivor_leads_owned(&after_restart, "after restart");
    wait_creates_accepted(&c, "restart", &mut keys);
    c.assert_running();
    assert_creates_cover_every_partition(&c, "restart", &mut keys);
    let after_coverage = wait_converged(&c, "leaders after restart coverage");
    survivor_leads_owned(&after_coverage, "during restart coverage");

    assert_visible_everywhere(&c, "restart", &keys);
}
