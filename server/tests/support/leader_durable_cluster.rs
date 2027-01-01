//! A real three-process leader-durable cluster (RF=3) with durable data
//! directories, OS kills and disk loss, shared by the crash e2e suites.
#![allow(dead_code, reason = "each suite uses its own subset")]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[path = "member_report.rs"]
mod member_report;

use nano_server_raft::raft::DEBUG_CUT_COPY_ENV;

use crate::common::server_command;
use crate::ports::reserve_node_ports;
use crate::server_guard::{self, ServerGuard};

pub const NODES: usize = 3;
pub const PARTITIONS: u64 = 3;
/// The partition under test, statically owned by node 1 (`p % NODES`).
pub const P: usize = 1;
pub const OWNER: usize = 1;
/// Acknowledged creates on [`P`] per phase.
pub const CREATES_PER_PHASE: usize = 3;
/// `RAFT_SNAPSHOT_DIR_PREFIX` of `nano-server-raft`, which a test of the server
/// binary cannot import.
const STAGING_DIR_PREFIX: &str = "nanobpmn-raftsnap-";
/// The first pid of a dead process in a staging directory's name. Above Linux's
/// largest pid (2^22), so no live process has it.
const FIRST_DEAD_PID: u32 = 4_000_000_000;

pub struct Member {
    port: u16,
    data: PathBuf,
    /// Its own temp directory (#5134): what other processes left in the shared
    /// one must not reach its log, nor what a killed member leaves reach them.
    tmp: PathBuf,
    guard: Option<ServerGuard>,
}

pub struct Cluster {
    nodes: String,
    /// Leaderless supervisor passes (~500 ms each) before a survivor may be
    /// promoted.
    grace_ticks: u32,
    /// Extra environment for every member.
    env: Vec<(&'static str, &'static str)>,
    members: Vec<Member>,
    /// Last: fields drop in order, and a server whose data directory is deleted
    /// while it runs aborts.
    _dir: tempfile::TempDir,
}

/// On a failing test, report every member (#4993), so a timeout says whether a
/// node had exited, did not answer or named another leader.
impl Drop for Cluster {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.report());
        }
    }
}

impl Cluster {
    /// Every member's process state, `/debug/raft` answer and end of log.
    pub fn report(&self) -> String {
        let reports = self.members.iter().enumerate().map(|(id, m)| {
            let port = m.port;
            member_report::member_report(id, m.guard.as_ref(), &m.data, || {
                request(port, "GET", "/debug/raft", None).map(|(_, body)| body)
            })
        });
        reports.collect::<Vec<_>>().join("\n")
    }

    pub fn new(grace_ticks: u32, env: &[(&'static str, &'static str)]) -> Self {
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
                let tmp = data.with_file_name("tmp");
                std::fs::create_dir_all(&tmp).unwrap();
                Member {
                    port,
                    data,
                    tmp,
                    guard: None,
                }
            })
            .collect();
        Self {
            _dir: dir,
            nodes,
            grace_ticks,
            env: env.to_vec(),
            members,
        }
    }

    pub fn start(&mut self, id: usize) {
        let m = &mut self.members[id];
        assert!(m.guard.is_none(), "node {id} already running");
        let mut cmd = server_command();
        member_report::keep_output(&mut cmd, &m.data);
        // Windows reads `TMP` and `TEMP`, not `TMPDIR`.
        cmd.envs(["TMPDIR", "TMP", "TEMP"].map(|name| (name, &m.tmp)))
            .env("NANOBPMN_DATA_DIR", &m.data)
            .env(DEBUG_CUT_COPY_ENV, copy_limits(&m.data))
            .env("NANOBPMN_NODES", &self.nodes)
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPMN_RF", NODES.to_string())
            .env("NANOBPMN_PARTITIONS", PARTITIONS.to_string())
            .env("NANOBPMN_RAFT", "1")
            // The leader-durable hand-off (#4303): the leader is the sole
            // voter, the other replicas are learners.
            .env("NANOBPMN_REPLICATION", "leader-durable")
            .env_remove("NANOBPMN_RECLAIM_HANDOFF")
            .env(
                "NANOBPMN_LEADER_DURABLE_GRACE_TICKS",
                self.grace_ticks.to_string(),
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
            .env_remove("NANOBPMN_CLUSTER_TLS_CA")
            .envs(self.env.iter().copied());
        m.guard = Some(ServerGuard::new(cmd.spawn().expect("spawn server")));
    }

    /// Lets member `id` receive only the first `entries` log entries of [`P`],
    /// or all again. Set a limit before the member starts.
    pub fn limit_copy(&self, id: usize, entries: Option<u64>) {
        let file = copy_limits(&self.members[id].data);
        match entries {
            Some(entries) => std::fs::write(file, format!("{P}:{entries}")).unwrap(),
            None => std::fs::remove_file(file).unwrap(),
        }
    }

    /// Replaces the extra environment of the members started from now on.
    pub fn set_env(&mut self, env: &[(&'static str, &'static str)]) {
        self.env = env.to_vec();
    }

    /// SIGKILLs the member's process group (`ServerGuard`'s drop) and reaps it:
    /// no shutdown hook runs, so only what is already on disk survives.
    pub fn kill(&mut self, id: usize) {
        self.members[id].guard = None;
    }

    /// Deletes a stopped member's data: its disk is lost.
    pub fn wipe(&mut self, id: usize) {
        let m = &self.members[id];
        assert!(m.guard.is_none(), "node {id} still running");
        std::fs::remove_dir_all(&m.data).unwrap();
        std::fs::create_dir_all(&m.data).unwrap();
    }

    /// Leaves `count` Raft snapshot staging directories of dead processes in
    /// member `id`'s temp directory, as killed servers do.
    pub fn leave_orphaned_staging_dirs(&self, id: usize, count: u32) {
        for n in 0..count {
            let pid = FIRST_DEAD_PID + n;
            let name = format!("{STAGING_DIR_PREFIX}{pid}-p0-0-0");
            std::fs::create_dir(self.members[id].tmp.join(name)).unwrap();
        }
    }

    /// Everything member `id` has logged so far.
    pub fn log(&self, id: usize) -> String {
        member_report::log_text(&self.members[id].data)
    }

    /// Whether member `id` kept a diverged copy of [`P`] in its data directory.
    pub fn kept_copy(&self, id: usize) -> bool {
        let prefix = format!("p{P}.diverged-");
        std::fs::read_dir(self.members[id].data.join("raft"))
            .unwrap()
            .any(|e| {
                let name = e.unwrap().file_name();
                name.to_string_lossy().starts_with(&prefix)
            })
    }

    /// Waits until member `id` has ended by itself.
    pub fn wait_exited(&self, id: usize) {
        let guard = self.members[id].guard.as_ref().expect("a started member");
        wait_for("the member to exit", Duration::from_secs(60), || {
            guard.exited().is_some()
        });
    }

    pub fn port(&self, id: usize) -> u16 {
        self.members[id].port
    }

    pub fn running(&self) -> Vec<usize> {
        (0..NODES)
            .filter(|&id| self.members[id].guard.is_some())
            .collect()
    }

    pub fn assert_running(&self) {
        for (id, m) in self.members.iter().enumerate() {
            if let Some(guard) = &m.guard {
                assert!(guard.exited().is_none(), "node {id} exited unexpectedly");
            }
        }
    }
}

/// The file [`DEBUG_CUT_COPY_ENV`] names for the member with this data directory.
fn copy_limits(data: &std::path::Path) -> PathBuf {
    data.with_file_name("copy-limits")
}

pub fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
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

/// One member's own `/debug/raft` line for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftView {
    pub leading: bool,
    pub term: i64,
    pub leader: i64,
    pub last_log: i64,
    pub applied: i64,
    /// -1: it does not know yet whose lineage it holds.
    pub lineage_epoch: i64,
}

/// The member's whole `/debug/raft` answer.
pub fn debug_raft(c: &Cluster, id: usize) -> Option<String> {
    request(c.port(id), "GET", "/debug/raft", None)
        .filter(|(status, _)| *status == 200)
        .map(|(_, body)| body)
}

pub fn raft_view(port: u16) -> Option<RaftView> {
    raft_view_of(port, P as u64)
}

/// One member's own `/debug/raft` line for partition `p`.
pub fn raft_view_of(port: u16, p: u64) -> Option<RaftView> {
    let (200, body) = request(port, "GET", "/debug/raft", None)? else {
        return None;
    };
    body.lines().find_map(|line| {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
        };
        let num = |k: &str| field(k).and_then(|v| v.parse::<i64>().ok());
        (num("partition")? == p as i64).then_some(())?;
        Some(RaftView {
            leading: field("state")? == "Leader",
            term: num("term")?,
            leader: num("leader")?,
            last_log: num("last_log")?,
            applied: num("applied")?,
            lineage_epoch: num("lineage_epoch")?,
        })
    })
}

/// Whether member `id` leads partition `p`, as it says itself. A member that
/// may not host `p` yet has no row for it, but says that it holds it back.
/// `None`: it does not answer, or says nothing about `p`.
pub fn says_it_leads(c: &Cluster, id: usize, p: u64) -> Option<bool> {
    let body = debug_raft(c, id)?;
    let row = format!("partition={p} ");
    let held = format!("lineage_gate=held {row}");
    match body.lines().find(|l| l.starts_with(&row)) {
        Some(l) => Some(l.split_whitespace().any(|kv| kv == "state=Leader")),
        None => body.lines().any(|l| l.starts_with(&held)).then_some(false),
    }
}

/// Every member of `ids` says that it does not lead partition `p`. No answer is
/// a failure too: it could hide a leader.
pub fn assert_none_leads(c: &Cluster, ids: &[usize], p: u64, why: &str) {
    for &id in ids {
        assert_eq!(
            says_it_leads(c, id, p),
            Some(false),
            "node {id} must say that it does not lead partition {p}: {why}"
        );
    }
}

/// [`assert_none_leads`], again and again for `limit`, and at least once.
pub fn assert_none_leads_for(c: &Cluster, ids: &[usize], p: u64, limit: Duration, why: &str) {
    let until = Instant::now() + limit;
    loop {
        assert_none_leads(c, ids, p, why);
        if Instant::now() >= until {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// What member `id`'s own engine of partition `p` holds of the instances `keys`:
/// the state of the instance, then those of its jobs, or `None` when it is not
/// there (`/debug/instances/{keys}`, which changes nothing). No answer, or one that
/// does not account for every key (one is spilled to disk), is `None` as a whole.
pub fn held_work(c: &Cluster, id: usize, p: u64, keys: &[u64]) -> Option<HeldWork> {
    let mut held = HeldWork::new();
    // The route takes at most 20 keys.
    for some in keys.chunks(20) {
        let named: Vec<String> = some.iter().map(u64::to_string).collect();
        let path = format!("/debug/instances/{}", named.join(","));
        let (200, body) = request(c.port(id), "GET", &path, None)? else {
            return None;
        };
        held.extend(held_in(&body, p, some)?);
    }
    Some(held)
}

pub type HeldWork = BTreeMap<u64, Option<Vec<String>>>;

/// [`held_work`] in the answer `body`.
pub fn held_in(body: &str, p: u64, keys: &[u64]) -> Option<HeldWork> {
    let row = format!("partition={p} ");
    let part: Vec<&str> = body
        .lines()
        .skip_while(|l| !l.starts_with(&row))
        .skip(1)
        .take_while(|l| !l.starts_with("partition="))
        .map(str::trim)
        .collect();
    let of = |key: &u64| {
        if part.contains(&format!("absent={key}").as_str()) {
            return Some((*key, None));
        }
        let line = format!("inst={key} state=");
        let (state, rest) = part
            .iter()
            .find_map(|l| l.strip_prefix(&line))?
            .split_once(' ')?;
        let (_, jobs) = rest.split_once(" jobs=[")?;
        // Each job is printed as `"State(act=.. ..)"`.
        let mut jobs: Vec<&str> = jobs
            .split("(act=")
            .filter_map(|j| j.rsplit('"').next())
            .collect();
        jobs.pop();
        let states = std::iter::once(state).chain(jobs);
        Some((*key, Some(states.map(str::to_string).collect())))
    };
    keys.iter().map(of).collect()
}

/// Waits until every running member names `leader` as the leader of [`P`] and
/// `leader` itself reports the `Leader` state; returns the leader's view.
pub fn wait_leads(c: &Cluster, leader: usize, what: &str) -> RaftView {
    wait_leads_of(c, P as u64, leader, what)
}

/// [`wait_leads`] for partition `p`.
pub fn wait_leads_of(c: &Cluster, p: u64, leader: usize, what: &str) -> RaftView {
    let mut out = None;
    wait_for(what, Duration::from_secs(90), || {
        c.assert_running();
        let views: Option<Vec<_>> = c
            .running()
            .iter()
            .map(|&id| raft_view_of(c.port(id), p))
            .collect();
        let Some(views) = views else { return false };
        let ok = views.iter().all(|v| v.leader == leader as i64)
            && raft_view_of(c.port(leader), p).is_some_and(|v| v.leading);
        if ok {
            out = raft_view_of(c.port(leader), p);
        }
        ok && out.is_some()
    });
    out.unwrap()
}

/// The index at which `leader`'s log of partition `p` ends, past every write
/// acknowledged before the call. Makes uncounted creates on `p`, so `demo` must be
/// deployed; the index may or may not cover those.
pub fn acknowledged_log_end(c: &Cluster, p: u64, leader: usize) -> i64 {
    log_end_after_a_write(
        || raft_view_of(c.port(leader), p).map(|v| v.last_log),
        || {
            try_create(c, leader);
        },
    )
}

/// A `last_log` that `read` shows and that was published after this call.
///
/// A single read may miss the last acknowledged write (#5187): openraft answers a
/// write from its state machine task, while its core task publishes `last_log` only
/// at the top of its next loop pass. What it publishes is the log's end at that
/// moment. So a value that differs from one read after the answer was published
/// after the answer too, and covers the write. `write` makes the log grow until
/// there is such a value.
pub fn log_end_after_a_write(
    mut read: impl FnMut() -> Option<i64>,
    mut write: impl FnMut(),
) -> i64 {
    let seen = read().expect("the leader's log");
    let mut end = seen;
    wait_for(
        &format!("the leader to report a log that goes on after index {seen}"),
        Duration::from_secs(60),
        || {
            write();
            end = read().unwrap_or(seen);
            end > seen
        },
    );
    end
}

/// Waits until every running member has APPLIED [`P`] through every write that
/// `leader` has acknowledged (promotion seeds from the applied replica engine, so
/// an equal `last_log` alone could still hide an unapplied acknowledged create).
pub fn wait_caught_up(c: &Cluster, leader: usize, step: &str) {
    wait_caught_up_on(c, P as u64, leader, step);
}

/// [`wait_caught_up`] for partition `p`.
pub fn wait_caught_up_on(c: &Cluster, p: u64, leader: usize, step: &str) {
    let target = acknowledged_log_end(c, p, leader);
    wait_for(
        &format!("{step}: the learners to apply through index {target}"),
        Duration::from_secs(60),
        || {
            let views: Option<Vec<_>> = c
                .running()
                .iter()
                .map(|&id| raft_view_of(c.port(id), p))
                .collect();
            views.is_some_and(|v| v.iter().all(|x| x.applied >= target))
        },
    );
}

/// Waits until a surviving member leads [`P`] on every running member's view.
pub fn wait_failover(c: &Cluster) -> usize {
    let mut out = None;
    wait_for(
        "a survivor to take over the partition",
        Duration::from_secs(u64::from(c.grace_ticks) / 2 + 90),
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
pub fn parked_bpmn(id: &str) -> String {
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
pub fn deploy_demo(c: &Cluster, via: usize) {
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
pub fn try_create(c: &Cluster, via: usize) -> Option<u64> {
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
pub fn ack_creates_on_p(c: &Cluster, via: usize, step: &str, keys: &mut Vec<u64>) {
    ack_creates_on(c, P as u64, via, step, keys);
}

/// [`ack_creates_on_p`] for partition `p`.
pub fn ack_creates_on(c: &Cluster, p: u64, via: usize, step: &str, keys: &mut Vec<u64>) {
    let mut landed = 0;
    wait_for(
        &format!("{step}: {CREATES_PER_PHASE} acknowledged creates on partition {p}"),
        Duration::from_secs(90),
        || {
            if let Some(key) = try_create(c, via)
                && nanobpmn_engine_core::partition_of(key) == p
            {
                keys.push(key);
                landed += 1;
            }
            landed >= CREATES_PER_PHASE
        },
    );
}

/// Every running member serves every acknowledged instance.
pub fn assert_visible_everywhere(c: &Cluster, step: &str, keys: &[u64]) {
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
pub fn assert_single_leader(c: &Cluster, step: &str) {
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
