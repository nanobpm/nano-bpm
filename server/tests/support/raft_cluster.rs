//! A real multi-process Raft cluster for e2e harnesses: spawned server
//! binaries, one data directory each, plus the HTTP helpers that drive them.
//!
//! Shared by the cluster harnesses (e.g. `rf3_create_failover_e2e.rs`)
//! with `#[path = "support/raft_cluster.rs"] mod raft_cluster;` (alongside
//! `mod common;`, `mod server_guard;` and the `ports` module), so the spawn
//! environment and the convergence probe have one implementation.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    dead_code,
    reason = "integration-test helper module: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] code under tests/; each harness uses a subset of the helpers"
)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[path = "member_report.rs"]
pub mod member_report;

use crate::common::server_command;
use crate::ports::reserve_node_ports;
use crate::server_guard::{self, ServerGuard};

/// How many instances one `/debug/instances/{keys}` request may name.
const NAMED_AT_ONCE: usize = 20;

pub struct Member {
    pub port: u16,
    pub data: PathBuf,
    pub guard: Option<ServerGuard>,
    /// Frozen by [`Cluster::pause`]: alive, but answers nobody.
    pub paused: bool,
}

/// `size` members, each owning `partitions / size` partitions, replicated to
/// every member (RF = `size`).
impl Member {
    /// The file the member's output is appended to, across restarts.
    pub fn log_path(&self) -> PathBuf {
        member_report::log_path(&self.data)
    }

    /// The last `lines` lines of the member's log.
    pub fn log_tail(&self, lines: usize) -> String {
        member_report::log_tail(&self.data, lines)
    }

    /// Why the member stopped, if it exited: its status and its last panic.
    fn exit_reason(&self) -> Option<String> {
        member_report::exit_reason(self.guard.as_ref()?, &self.data)
    }
}

pub struct Cluster {
    nodes: String,
    partitions: u64,
    env: Vec<(String, String)>,
    pub members: Vec<Member>,
    /// Last: fields drop in order, and a server whose data directory is deleted
    /// while it runs aborts.
    _dir: tempfile::TempDir,
}

/// On a failing test, or when a member crashed, report every member (#4633), so
/// a timeout or an unexpected exit says why.
impl Drop for Cluster {
    fn drop(&mut self) {
        // A crashed member fails the test when its guard is dropped, after this.
        let mut guards = self.members.iter_mut().filter_map(|m| m.guard.as_mut());
        let crashed = guards.any(|g| g.exited().is_some_and(server_guard::crashed));
        if !std::thread::panicking() && !crashed {
            return;
        }
        for (id, m) in self.members.iter().enumerate() {
            // A frozen member would only use up the request's time limit.
            let ask = || {
                let (_, body) =
                    (!m.paused).then(|| request(m.port, "GET", "/debug/raft", None))??;
                Some(body)
            };
            let report = member_report::member_report(id, m.guard.as_ref(), &m.data, ask);
            eprintln!("{report}");
        }
    }
}

impl Cluster {
    /// A cluster of `N` members over `partitions` partitions. `env` is layered
    /// on top of the shared spawn environment of every member.
    pub fn new<const N: usize>(partitions: u64, env: &[(&str, String)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ports = reserve_node_ports::<N>();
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
                    paused: false,
                }
            })
            .collect();
        Self {
            _dir: dir,
            nodes,
            partitions,
            env: env
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect(),
            members,
        }
    }

    /// Sets `key` for every member started from now on.
    pub fn set_env(&mut self, key: &str, value: &str) {
        self.env.retain(|(k, _)| k != key);
        self.env.push((key.to_string(), value.to_string()));
    }

    pub fn size(&self) -> usize {
        self.members.len()
    }

    pub fn partitions(&self) -> u64 {
        self.partitions
    }

    pub fn start(&mut self, id: usize) {
        assert!(
            self.members[id].guard.is_none(),
            "node {id} already running"
        );
        let mut cmd = self.command(id);
        self.members[id].guard = Some(ServerGuard::new(cmd.spawn().expect("spawn server")));
    }

    /// The command [`start`](Self::start) runs for member `id`, for harnesses
    /// that start one with a changed setting.
    pub fn command(&self, id: usize) -> std::process::Command {
        let size = self.size();
        let m = &self.members[id];
        let mut cmd = server_command();
        // Keep the member's output (#4633): an unexpected exit is reported
        // with its status and the log tail, not a bare "exited".
        member_report::keep_output(&mut cmd, &m.data);
        cmd.env("NANOBPMN_DATA_DIR", &m.data)
            .env("NANOBPMN_NODES", &self.nodes)
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPMN_RF", size.to_string())
            .env("NANOBPMN_PARTITIONS", self.partitions.to_string())
            .env("NANOBPMN_RAFT", "1")
            // #2302: a multi-node topology refuses to start without a secret.
            .env("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret")
            .env("NANOBPMN_CLUSTER_TLS", "off")
            // All members share one disk on a runner, so the ADR-0020 Tier-1
            // fsync guard would shed creates on the one healthy member during
            // recovery (#3592). Admission control is not under test here.
            .env("NANOBPMN_TIER1", "0")
            // Likewise the #1781 history reserve: on a host whose shared disk
            // is below it, every create is refused for disk pressure and the
            // harness times out on its first create (#4633).
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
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
        for (k, v) in &self.env {
            cmd.env(k, v);
        }
        cmd
    }

    /// The identity file in member `id`'s data directory.
    pub fn identity(&self, id: usize) -> serde_json::Value {
        let path = self.members[id].data.join("node-identity.json");
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    /// Stops member `id` and deletes everything in its data directory.
    pub fn empty_data_dir(&mut self, id: usize) {
        self.stop(id);
        let data = &self.members[id].data;
        std::fs::remove_dir_all(data).unwrap();
        std::fs::create_dir_all(data).unwrap();
    }

    pub fn stop(&mut self, id: usize) {
        let m = &mut self.members[id];
        m.paused = false;
        let ended = m.guard.as_ref().and_then(ServerGuard::exited);
        if ended.is_some_and(server_guard::crashed) {
            eprintln!("--- node {id}, stderr tail:\n{}", m.log_tail(80));
        }
        // ServerGuard kills the process group and reaps it on drop, and fails
        // the test when the member had crashed.
        m.guard = None;
    }

    /// Freezes a running member (SIGSTOP on its process group): its sockets
    /// stay open but it neither replicates nor answers until
    /// [`resume`](Self::resume). A frozen member is not [`running`](Self::running).
    #[cfg(unix)]
    pub fn pause(&mut self, id: usize) {
        self.signal(id, libc::SIGSTOP);
        self.members[id].paused = true;
    }

    /// Thaws a member frozen by [`pause`](Self::pause).
    #[cfg(unix)]
    pub fn resume(&mut self, id: usize) {
        self.signal(id, libc::SIGCONT);
        self.members[id].paused = false;
    }

    #[cfg(unix)]
    fn signal(&self, id: usize, signal: libc::c_int) {
        let guard = self.members[id].guard.as_ref().expect("a started member");
        let pgid = libc::pid_t::try_from(guard.id()).unwrap();
        // SAFETY: the guard has not reaped its child, so `pgid` still names
        // the server's own process group, not a recycled one.
        let rc = unsafe { libc::kill(-pgid, signal) };
        assert_eq!(
            rc,
            0,
            "signal {signal} to node {id}: {}",
            std::io::Error::last_os_error()
        );
    }

    pub fn port(&self, id: usize) -> u16 {
        self.members[id].port
    }

    pub fn running(&self) -> Vec<usize> {
        (0..self.size())
            .filter(|&id| self.members[id].guard.is_some() && !self.members[id].paused)
            .collect()
    }

    /// Fails if a started member has exited by itself.
    pub fn assert_running(&self) {
        for (id, m) in self.members.iter().enumerate() {
            if let Some(reason) = m.exit_reason() {
                panic!("node {id} {reason}\nstderr tail:\n{}", m.log_tail(80));
            }
        }
    }

    /// One member's `/debug/raft` leader per partition (-1 when unknown).
    pub fn leaders(&self, id: usize) -> Option<Vec<i64>> {
        self.raft_field(id, "leader")
    }

    /// One numeric `/debug/raft` field of member `id` per partition, in
    /// partition order (-1 when absent or `none`).
    pub fn raft_field(&self, id: usize, name: &str) -> Option<Vec<i64>> {
        let (200, body) = request(self.port(id), "GET", "/debug/raft", None)? else {
            return None;
        };
        let mut out = vec![-1i64; usize::try_from(self.partitions).unwrap()];
        for line in body.lines() {
            let field = |k: &str| {
                line.split_whitespace()
                    .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
                    .and_then(|v| v.parse::<i64>().ok())
            };
            if let (Some(p), Some(value)) = (field("partition"), field(name))
                && let Some(slot) = usize::try_from(p).ok().and_then(|p| out.get_mut(p))
            {
                *slot = value;
            }
        }
        Some(out)
    }

    /// Every running member answers and agrees on a RUNNING leader for every
    /// partition. Returns the agreed leader view. Fails at once if a started
    /// member has exited: it cannot answer any more.
    pub fn wait_converged(&self, what: &str) -> Vec<i64> {
        let running = self.running();
        let mut agreed = Vec::new();
        wait_for(what, Duration::from_secs(90), || {
            self.assert_running();
            let views: Option<Vec<_>> = running.iter().map(|&id| self.leaders(id)).collect();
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

    /// Every member runs, and all hold and applied the same Raft entries of
    /// every partition: what an operator checks before taking the next node
    /// down (`docs/runbook-cluster.md`). [`wait_converged`](Self::wait_converged)
    /// is not enough for that: a node that agrees on the leader can still be
    /// behind, and a new leader may have cleaned up the entries it lacks. Use
    /// it without load.
    pub fn wait_caught_up(&self, what: &str) {
        assert_eq!(self.running().len(), self.members.len(), "{what}: all run");
        self.wait_converged(what);
        wait_for(what, Duration::from_secs(90), || {
            let logs: Option<Vec<_>> = (0..self.members.len())
                .map(|id| {
                    Some((
                        self.raft_field(id, "last_log")?,
                        self.raft_field(id, "applied")?,
                    ))
                })
                .collect();
            logs.is_some_and(|logs| {
                let (held, applied) = &logs[0];
                held == applied && !held.contains(&-1) && logs.iter().all(|log| log == &logs[0])
            })
        });
    }

    /// Which of the instances `keys` are active in member `id`'s own engines,
    /// whichever member owns or leads the partition. A read over the API does not
    /// show this: a member forwards it to the owner.
    pub fn held_instances(&self, id: usize, keys: &[u64]) -> Option<Vec<u64>> {
        let mut held = Vec::new();
        for some in keys.chunks(NAMED_AT_ONCE) {
            let named: Vec<String> = some.iter().map(u64::to_string).collect();
            let path = format!("/debug/instances/{}", named.join(","));
            let (200, body) = request(self.port(id), "GET", &path, None)? else {
                return None;
            };
            held.extend(body.lines().filter_map(|l| {
                let (key, rest) = l.trim().strip_prefix("inst=")?.split_once(' ')?;
                rest.starts_with("state=Active ").then_some(())?;
                key.parse::<u64>().ok()
            }));
        }
        Some(held)
    }

    /// Deploys `bpmn` (named `name`) through `via` (multipart), retrying until
    /// a leader accepts it.
    pub fn deploy(&self, via: usize, name: &str, bpmn: &str) {
        let boundary = "----nanoClusterBoundary";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
             filename=\"{name}.bpmn\"\r\nContent-Type: application/octet-stream\r\n\r\n{bpmn}\r\n\
             --{boundary}--\r\n"
        );
        let raw = format!(
            "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
             Content-Type: multipart/form-data; boundary={boundary}\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        wait_for(
            &format!("the {name} deployment"),
            Duration::from_secs(90),
            || {
                let addr = std::net::SocketAddr::from(([127, 0, 0, 1], self.port(via)));
                let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_secs(10)) else {
                    return false;
                };
                let _ = s.set_read_timeout(Some(Duration::from_secs(30)));
                if s.write_all(raw.as_bytes()).is_err() {
                    return false;
                }
                server_guard::read_status(&mut s) == Some(200)
            },
        );
    }

    /// Creates one `process_id` instance through `via`: its key, or what came
    /// back.
    pub fn try_create(&self, via: usize, process_id: &str) -> Result<u64, String> {
        let body = format!(r#"{{"processDefinitionId":"{process_id}"}}"#);
        let (status, body) = request(self.port(via), "POST", "/v2/process-instances", Some(&body))
            .ok_or("no response")?;
        let key = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v["processInstanceKey"].as_str()?.parse::<u64>().ok());
        match key {
            Some(key) if status == 200 => Ok(key),
            _ => Err(format!("{status} {body}")),
        }
    }
}

pub fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    exchange(Duration::from_secs(15), port, method, path, "", body)
}

/// [`request`] with more header lines, each ended by `\r\n`.
pub fn request_with(
    port: u16,
    method: &str,
    path: &str,
    headers: &str,
    body: Option<&str>,
) -> Option<(u16, String)> {
    exchange(Duration::from_secs(15), port, method, path, headers, body)
}

/// [`request`] that waits up to `bound` for the answer.
pub fn request_within(
    bound: Duration,
    port: u16,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Option<(u16, String)> {
    exchange(bound, port, method, path, "", body)
}

fn exchange(
    bound: Duration,
    port: u16,
    method: &str,
    path: &str,
    headers: &str,
    body: Option<&str>,
) -> Option<(u16, String)> {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let mut s = TcpStream::connect_timeout(&addr, bound).ok()?;
    s.set_read_timeout(Some(bound)).ok()?;
    s.set_write_timeout(Some(bound)).ok()?;
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         {headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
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

pub fn wait_for(what: &str, limit: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

/// The partition that owns a key, derived from the engine's key layout.
pub fn partition_of(key: u64) -> usize {
    usize::try_from(nanobpmn_engine_core::partition_of(key)).unwrap()
}

/// `none start -> service task (job type `{id}-work`) -> end`, with DI.
pub fn service_task_bpmn(id: &str) -> String {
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
