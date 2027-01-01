//! Real-process crash tests for a manually promoted observer's durable lineage
//! (#4231, follow-up of #3703 / ADR 0072).
//!
//! #3703 pins the durable lineage in-process: the promoted cores are shut down
//! and a fresh `ServerImpl` boots over the same data root. These tests drive
//! the same property on real server processes, killed with SIGKILL so no
//! shutdown hook runs and only what is already on disk survives:
//!
//! - [`a_promoted_observer_killed_after_its_marker_commit_and_its_snapshots_keeps_every_write`]:
//!   the observer is killed right after the promotion is acknowledged (the
//!   marker commit), then again in the middle of a write stream whose low
//!   snapshot threshold keeps its Raft logs snapshotting and purging. Every
//!   acknowledged write is served after each restart, and the node resumes as
//!   the sole leader of every partition.
//! - [`a_superseded_promoted_observer_killed_around_its_adoption_never_resumes_its_lineage`]:
//!   a second observer supersedes the first at a higher generation; the first
//!   returns and is killed while it adopts the newer lineage, once just before
//!   it retires a partition from its marker and once just after, before it
//!   adopts (the server's own crash hook kills it there), then restarted. Once it has adopted, a further kill and restart never
//!   brings its superseded lineage back: it never leads again, and every write
//!   the newer lineage acknowledged is served on both observers.
//! - [`an_observer_killed_before_its_marker_commit_promotes_at_a_lower_generation_and_resumes`]:
//!   the observer is killed after a promotion raised its formed-epoch
//!   watermarks and before the marker commit (#4622). The restart restores
//!   them, so a lower generation promotes, and the next restart resumes it.
//! - [`assert_adoption_survives_a_kill`], one test per crash point: a returning
//!   voter is killed at each step of its step-down to the promoted lineage
//!   (#4943). Restarted, it adopts, and its old quorum never re-forms.
//! - [`a_voter_restarted_before_its_adoption_is_durable_is_fenced_by_the_reannouncement`]:
//!   the restart window of ADR 0072 (#4943): with no record and the promoted
//!   observer away, the voters lead their old lineage again, until the
//!   observer's next announcement fences them.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/log_end.rs"]
mod log_end;
#[path = "support/ports.rs"]
mod ports;
mod server_guard;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::server_command;
use log_end::log_end_after_a_write;
use ports::reserve_node_ports;
use server_guard::ServerGuard;

const PARTITIONS: u64 = 3;
/// The configured voters (`0..VOTERS`); every other node is an observer.
const VOTERS: usize = 3;
/// A Raft snapshot every few entries on the observers (no jitter), so a short
/// write stream snapshots and purges every promoted log several times.
const OBSERVER_SNAPSHOT_LOGS: u64 = 4;

struct Member {
    port: u16,
    data: PathBuf,
    guard: Option<ServerGuard>,
}

struct Cluster {
    nodes: String,
    observers: String,
    members: Vec<Member>,
    /// Last: fields drop in order, and a server whose data directory is deleted
    /// while it runs aborts.
    _dir: tempfile::TempDir,
}

impl Cluster {
    fn new<const N: usize>() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ports = reserve_node_ports::<N>();
        let nodes = ports
            .iter()
            .map(|p| format!("http://127.0.0.1:{p}"))
            .collect::<Vec<_>>()
            .join(",");
        let observers = (VOTERS..N)
            .map(|id| id.to_string())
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
            observers,
            members,
        }
    }

    fn len(&self) -> usize {
        self.members.len()
    }

    fn start(&mut self, id: usize) {
        self.start_with(id, &[]);
    }

    /// Starts `id` so that it SIGKILLs itself at the crash point `at`, waits
    /// until it did, and reaps it.
    fn crash_at(&mut self, id: usize, at: &str) {
        self.start_armed(id, at);
        self.reap_crash(id, at);
    }

    /// Starts `id` so that it SIGKILLs itself once it reaches the crash point
    /// `at`.
    fn start_armed(&mut self, id: usize, at: &str) {
        self.start_with(
            id,
            &[
                ("NANOBPMN_DEBUG_BASE_COPY", "1"),
                ("NANOBPMN_DEBUG_HANDOVER_CRASH", at),
            ],
        );
    }

    /// Waits until `id`, started by [`Self::start_armed`], died at `at`, and
    /// reaps it.
    fn reap_crash(&mut self, id: usize, at: &str) {
        let guard = self.members[id].guard.as_mut().unwrap();
        let mut status = None;
        wait_for(
            &format!("node {id} to crash at {at}"),
            Duration::from_secs(60),
            || {
                status = guard.exited();
                status.is_some()
            },
        );
        #[cfg(unix)]
        assert_eq!(
            std::os::unix::process::ExitStatusExt::signal(&status.unwrap()),
            Some(libc::SIGKILL),
            "node {id} must die at {at}, not exit by itself: {status:?}"
        );
        self.kill(id);
    }

    fn start_with(&mut self, id: usize, env: &[(&str, &str)]) {
        let observer = id >= VOTERS;
        let m = &mut self.members[id];
        assert!(m.guard.is_none(), "node {id} already running");
        let mut cmd = server_command();
        // Many boots of five members: keep their banners out of the test output.
        cmd.stdout(Stdio::null())
            .env("NANOBPMN_DATA_DIR", &m.data)
            .env("NANOBPMN_NODES", &self.nodes)
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPMN_OBSERVERS", &self.observers)
            .env("NANOBPMN_RF", VOTERS.to_string())
            .env("NANOBPMN_PARTITIONS", PARTITIONS.to_string())
            .env("NANOBPMN_RAFT", "1")
            // #2302: a multi-node topology refuses to start without a secret.
            .env("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret")
            .env("NANOBPMN_CLUSTER_TLS", "off")
            // Members share one disk on a runner; admission control is not
            // under test (see rf3_create_failover_e2e).
            .env("NANOBPMN_TIER1", "0")
            // The host disk's free space is not under test either.
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            .env("PORT", m.port.to_string())
            .env_remove("NANOBPM_CONFIG")
            .env_remove("NANOBPM_API_TOKEN")
            .env_remove("NANOBPMN_INTERNAL_ADDR")
            .env_remove("NANOBPMN_CLUSTER_TLS_CERT")
            .env_remove("NANOBPMN_CLUSTER_TLS_KEY")
            .env_remove("NANOBPMN_CLUSTER_TLS_CA")
            .env_remove("NANOBPMN_REPLICATION")
            .envs(env.iter().copied());
        if observer {
            cmd.env(
                "NANOBPMN_RAFT_SNAPSHOT_LOGS",
                OBSERVER_SNAPSHOT_LOGS.to_string(),
            )
            .env("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0")
            // Retain nothing below a snapshot, so each one purges the log
            // and a restart recovers from the snapshot plus a short tail.
            .env("NANOBPMN_RAFT_KEEP_LOGS", "0")
            .env("NANOBPMN_RAFT_LAGGING_RETAIN", "0");
        }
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
        (0..self.len())
            .filter(|&id| self.members[id].guard.is_some())
            .collect()
    }

    fn assert_running(&self) {
        for (id, m) in self.members.iter().enumerate() {
            if let Some(guard) = &m.guard {
                assert!(guard.exited().is_none(), "node {id} exited unexpectedly");
            }
        }
    }

    /// The committed promotion marker of `id` (`<data>/raft/observer-promotion.json`).
    fn marker(&self, id: usize) -> PathBuf {
        self.members[id]
            .data
            .join("raft")
            .join("observer-promotion.json")
    }

    /// The persisted formed-epoch watermark of every partition of `id`
    /// (`<data>/raft/p<N>.promotion-formed-epoch`), indexed by partition.
    fn watermarks(&self, id: usize) -> Vec<Option<u64>> {
        (0..PARTITIONS)
            .map(|p| {
                let path = self.members[id]
                    .data
                    .join("raft")
                    .join(format!("p{p}.promotion-formed-epoch"));
                match std::fs::read_to_string(&path) {
                    Ok(text) => Some(text.trim().parse().expect("a whole watermark")),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => panic!("{}: {e}", path.display()),
                }
            })
            .collect()
    }

    /// The partitions the marker of `id` still covers, sorted.
    fn marked_partitions(&self, id: usize) -> Vec<u64> {
        let bytes = std::fs::read(self.marker(id)).expect("the marker is on disk");
        let marker: serde_json::Value = serde_json::from_slice(&bytes).expect("a whole marker");
        let mut marked: Vec<u64> = marker["partitions"]
            .as_array()
            .expect("partitions")
            .iter()
            .map(|e| e["partition"].as_u64().expect("partition"))
            .collect();
        marked.sort_unstable();
        marked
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

/// One member's own `/debug/raft` line for a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RaftView {
    leading: bool,
    leader: i64,
    last_log: i64,
    applied: i64,
    snapshot: i64,
    purged: i64,
}

/// Every partition's view on `port`, indexed by partition; `None` while the
/// node is down or does not host every partition yet.
fn raft_views(port: u16) -> Option<Vec<RaftView>> {
    hosted_raft_views(port)?.into_iter().collect()
}

/// The view of each partition `port` hosts so far, indexed by partition;
/// `None` while the node does not answer.
fn hosted_raft_views(port: u16) -> Option<Vec<Option<RaftView>>> {
    let (200, body) = request(port, "GET", "/debug/raft", None)? else {
        return None;
    };
    let mut out = vec![None; PARTITIONS as usize];
    for line in body.lines() {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
        };
        let num = |k: &str| field(k).and_then(|v| v.parse::<i64>().ok());
        let Some(p) = num("partition").and_then(|p| usize::try_from(p).ok()) else {
            continue;
        };
        if p < out.len() {
            out[p] = Some(RaftView {
                leading: field("state")? == "Leader",
                leader: num("leader")?,
                last_log: num("last_log")?,
                applied: num("applied")?,
                snapshot: num("snapshot")?,
                purged: num("purged")?,
            });
        }
    }
    Some(out)
}

/// Waits until every running member names one leader for each partition, that
/// leader reports the `Leader` state, and (when `leader` is given) it is that
/// node for every partition. Returns each partition's leader.
fn wait_leaders(c: &Cluster, leader: Option<usize>, what: &str, limit: Duration) -> Vec<usize> {
    let deadline = Instant::now() + limit;
    loop {
        c.assert_running();
        let views: Vec<_> = c
            .running()
            .iter()
            .map(|&id| (id, raft_views(c.port(id))))
            .collect();
        if let Some(leaders) = agreed_leaders(c, leader, &views) {
            return leaders;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {views:?}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The leader of each partition that every one of `views` names, if each
/// reports the `Leader` state and is `leader` (when given).
fn agreed_leaders(
    c: &Cluster,
    leader: Option<usize>,
    views: &[(usize, Option<Vec<RaftView>>)],
) -> Option<Vec<usize>> {
    let views: Vec<&Vec<RaftView>> = views
        .iter()
        .map(|(_, v)| v.as_ref())
        .collect::<Option<_>>()?;
    (0..PARTITIONS as usize)
        .map(|p| {
            let l = views.first()?[p].leader;
            let id = usize::try_from(l).ok()?;
            let agreed = leader.is_none_or(|want| want == id)
                && views.iter().all(|v| v[p].leader == l)
                && raft_views(c.port(id)).is_some_and(|v| v[p].leading);
            agreed.then_some(id)
        })
        .collect()
}

/// Waits until every running member other than each partition's leader has
/// APPLIED it through every write the leader has acknowledged (a promotion seeds
/// from the applied replica engine). Makes uncounted creates, so `demo` must be
/// deployed.
fn wait_caught_up(c: &Cluster, leaders: &[usize], step: &str) {
    let targets: Vec<i64> = leaders
        .iter()
        .enumerate()
        .map(|(p, &l)| {
            log_end_after_a_write(
                || raft_views(c.port(l)).map(|v| v[p].last_log),
                || {
                    try_create(c.port(l));
                },
            )
        })
        .collect();
    wait_for(
        &format!("{step}: every member to apply through {targets:?}"),
        Duration::from_secs(60),
        || {
            c.running().iter().all(|&id| {
                raft_views(c.port(id))
                    .is_some_and(|v| v.iter().zip(&targets).all(|(x, &t)| x.applied >= t))
            })
        },
    );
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
    let boundary = "----nanoPromotedObserverBoundary";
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
    let port = c.port(via);
    wait_for("the demo deployment", Duration::from_secs(60), || {
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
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

/// Creates one `demo` instance through `port`: its key once acknowledged.
fn try_create(port: u16) -> Option<u64> {
    create_answer(port).0
}

/// Creates one `demo` instance through `port`: its key once acknowledged,
/// and the raw answer (for a timeout's diagnostics).
fn create_answer(port: u16) -> (Option<u64>, Option<(u16, String)>) {
    let answer = request(
        port,
        "POST",
        "/v2/process-instances",
        Some(r#"{"processDefinitionId":"demo"}"#),
    );
    let key = answer.as_ref().and_then(|(status, body)| {
        let key = serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v["processInstanceKey"].as_str()?.parse::<u64>().ok());
        key.filter(|_| *status == 200)
    });
    (key, answer)
}

/// Acknowledges creates through `via` until every partition holds at least
/// `per_partition` of them; appends their keys to `keys`.
fn ack_creates(c: &Cluster, via: usize, per_partition: usize, step: &str, keys: &mut Vec<u64>) {
    let mut landed = vec![0usize; PARTITIONS as usize];
    let mut last = None;
    let deadline = Instant::now() + Duration::from_secs(60);
    while landed.iter().any(|&n| n < per_partition) {
        assert!(
            Instant::now() < deadline,
            "{step}: timed out waiting for {per_partition} acknowledged creates on every \
             partition through node {via} (landed {landed:?}, last answer {last:?})"
        );
        let (key, answer) = create_answer(c.port(via));
        last = answer;
        match key {
            Some(key) => {
                let p = nanobpmn_engine_core::partition_of(key) as usize;
                if p < landed.len() {
                    landed[p] += 1;
                }
                keys.push(key);
            }
            None => std::thread::sleep(Duration::from_millis(100)),
        }
    }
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

/// Kills every configured voter (SIGKILL), the disaster an observer recovers.
fn kill_every_voter(c: &mut Cluster) {
    for id in 0..VOTERS {
        c.kill(id);
    }
}

/// Promotes observer `id` at `generation` through the operator endpoint,
/// retrying while the node still sees a voter answering (409): returns the
/// promoted partitions' epochs, indexed by partition.
fn promote(c: &Cluster, id: usize, generation: u64) -> Vec<u64> {
    let path = format!("/debug/cluster/promote-observer?generation={generation}");
    let mut last = None;
    let mut epochs = Vec::new();
    wait_for(
        &format!("node {id} to promote itself at generation {generation}"),
        Duration::from_secs(60),
        || {
            last = request(c.port(id), "POST", &path, None);
            let Some((200, body)) = &last else {
                return false;
            };
            let v: serde_json::Value = serde_json::from_str(body).expect("promotion report");
            let parts = v["partitions"].as_array().expect("partitions");
            epochs = vec![0; PARTITIONS as usize];
            for r in parts {
                assert_eq!(r["promoted"], true, "{body}");
                let p = r["partition"].as_u64().expect("partition") as usize;
                epochs[p] = r["epoch"].as_u64().expect("epoch");
            }
            true
        },
    );
    assert!(epochs.iter().all(|&e| e > 0), "{last:?}");
    epochs
}

/// Records every partition node `port` is seen leading while it runs, a
/// booting node that hosts only some partitions included, and counts the
/// reads that showed every partition, so "never led" cannot pass without an observation.
struct LeaderWatch {
    stop: Arc<AtomicBool>,
    answered: Arc<AtomicUsize>,
    handle: std::thread::JoinHandle<Vec<usize>>,
}

impl LeaderWatch {
    fn start(port: u16) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let answered = Arc::new(AtomicUsize::new(0));
        let (flag, count) = (stop.clone(), answered.clone());
        let handle = std::thread::spawn(move || {
            let mut led = Vec::new();
            while !flag.load(Ordering::SeqCst) {
                if let Some(views) = hosted_raft_views(port) {
                    for (p, view) in views.iter().enumerate() {
                        if view.is_some_and(|v| v.leading) {
                            led.push(p);
                        }
                    }
                    if views.iter().all(Option::is_some) {
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            led
        });
        Self {
            stop,
            answered,
            handle,
        }
    }

    /// The reads so far that showed every partition.
    fn answered(&self) -> usize {
        self.answered.load(Ordering::SeqCst)
    }

    /// Stops the watch: the partitions seen led.
    fn finish(self) -> Vec<usize> {
        self.stop.store(true, Ordering::SeqCst);
        self.handle.join().unwrap()
    }
}

/// Boots the whole cluster, then [`seed`]s it.
fn boot_and_seed(c: &mut Cluster, keys: &mut Vec<u64>) {
    for id in 0..c.len() {
        c.start(id);
    }
    seed(c, keys);
}

/// Deploys `demo` on the running cluster, acknowledges creates on every
/// partition through the voters and waits until every observer applied them.
fn seed(c: &mut Cluster, keys: &mut Vec<u64>) {
    let leaders = wait_leaders(
        c,
        None,
        "every partition to elect a voter",
        Duration::from_secs(60),
    );
    assert!(leaders.iter().all(|&l| l < VOTERS), "{leaders:?}");
    deploy_demo(c, 0);
    ack_creates(c, 0, 1, "boot", keys);
    wait_caught_up(c, &leaders, "boot");
}

#[test]
fn a_promoted_observer_killed_after_its_marker_commit_and_its_snapshots_keeps_every_write() {
    const OBS: usize = VOTERS;
    let mut c = Cluster::new::<4>();
    let mut keys = Vec::new();
    boot_and_seed(&mut c, &mut keys);

    // The disaster: every voter is lost; the operator promotes the observer.
    kill_every_voter(&mut c);
    promote(&c, OBS, 1);
    assert!(
        c.marker(OBS).is_file(),
        "the promotion committed its marker"
    );

    // Crash 1, the marker commit: SIGKILL as soon as the promotion is
    // acknowledged, before anything else runs, and restart on the same disk.
    c.kill(OBS);
    c.start(OBS);
    wait_leaders(
        &c,
        Some(OBS),
        "the restarted observer to resume every promoted partition",
        Duration::from_secs(60),
    );
    c.assert_running();
    assert_visible_everywhere(&c, "after the marker-commit crash", &keys);

    // Crash 2, the Raft snapshots: acknowledge writes until every promoted
    // log has snapshotted past its seed AND purged the entries it covers, so
    // recovery needs the snapshot plus the truncated tail; then SIGKILL in the
    // middle of a write stream (snapshots keep being built and logs purged).
    let before = raft_views(c.port(OBS)).expect("observer view");
    ack_creates(&c, OBS, 2, "before the snapshots", &mut keys);
    wait_for(
        "every promoted log to take a new Raft snapshot and purge up to it",
        Duration::from_secs(60),
        || {
            if let Some(k) = try_create(c.port(OBS)) {
                keys.push(k);
            }
            raft_views(c.port(OBS)).is_some_and(|v| {
                v.iter()
                    .zip(&before)
                    .all(|(x, b)| x.snapshot > b.snapshot && x.purged > b.purged)
            })
        },
    );
    let acked = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (acked, stop, port) = (acked.clone(), stop.clone(), c.port(OBS));
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                if let Some(k) = try_create(port) {
                    acked.lock().unwrap().push(k);
                }
            }
        })
    };
    wait_for(
        "the write stream to acknowledge a few creates",
        Duration::from_secs(30),
        || acked.lock().unwrap().len() >= 6,
    );
    c.kill(OBS);
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    keys.extend(acked.lock().unwrap().iter().copied());
    c.start(OBS);
    wait_leaders(
        &c,
        Some(OBS),
        "the observer to resume after the mid-snapshot crash",
        Duration::from_secs(60),
    );
    c.assert_running();
    assert_visible_everywhere(&c, "after the mid-snapshot crash", &keys);
    // And it still takes writes on every partition.
    ack_creates(&c, OBS, 1, "after the restarts", &mut keys);
}

#[test]
fn a_superseded_promoted_observer_killed_around_its_adoption_never_resumes_its_lineage() {
    const FIRST: usize = VOTERS;
    const SECOND: usize = VOTERS + 1;
    let mut c = Cluster::new::<5>();
    let mut keys = Vec::new();
    boot_and_seed(&mut c, &mut keys);

    kill_every_voter(&mut c);
    promote(&c, FIRST, 1);
    let leaders = wait_leaders(
        &c,
        Some(FIRST),
        "both observers to follow the first promotion",
        Duration::from_secs(60),
    );
    ack_creates(&c, FIRST, 1, "first lineage", &mut keys);
    wait_caught_up(&c, &leaders, "first lineage");

    // The first promoted observer is lost too; the operator promotes the
    // second at a higher generation.
    c.kill(FIRST);
    let second = promote(&c, SECOND, 2);
    ack_creates(&c, SECOND, 1, "second lineage", &mut keys);

    // The first returns with its committed marker and adopts the newer
    // lineage, which retires its marker one partition at a time. It dies on
    // both sides of the first retirement's durable write: before it, the whole
    // marker is still there; after it, one partition is retired but not yet
    // adopted, and the marker still covers the others.
    let every: Vec<u64> = (0..PARTITIONS).collect();
    assert_eq!(c.marked_partitions(FIRST), every);
    c.crash_at(FIRST, "promotion-marker-retiring");
    assert_eq!(
        c.marked_partitions(FIRST),
        every,
        "a crash before the retirement leaves the marker whole"
    );
    c.crash_at(FIRST, "promotion-marker-retired");
    assert_eq!(
        c.marked_partitions(FIRST).len(),
        every.len() - 1,
        "a crash after the retirement leaves exactly one partition retired"
    );
    c.start(FIRST);
    wait_leaders(
        &c,
        Some(SECOND),
        "the returning observer to adopt the second lineage",
        Duration::from_secs(60),
    );
    wait_for(
        "the returning observer to retire its superseded marker",
        Duration::from_secs(60),
        || !c.marker(FIRST).exists(),
    );
    c.assert_running();

    // Once adopted, a crash never brings the superseded lineage back: the
    // first observer never leads again across a kill and a restart.
    let watch = LeaderWatch::start(c.port(FIRST));
    c.kill(FIRST);
    // At most one read that the killed process answered is still uncounted,
    // so of two more at least one comes from the restarted process.
    let before_restart = watch.answered();
    c.start(FIRST);
    wait_leaders(
        &c,
        Some(SECOND),
        "the restarted observer to follow the second lineage",
        Duration::from_secs(60),
    );
    wait_for(
        "the watch to observe the restarted observer",
        Duration::from_secs(30),
        || watch.answered() >= before_restart + 2,
    );
    let first_led = watch.finish();
    assert_eq!(
        first_led,
        Vec::<usize>::new(),
        "the superseded observer led a partition after adopting the newer lineage"
    );
    assert!(
        !c.marker(FIRST).exists(),
        "the retired marker never comes back"
    );
    c.assert_running();
    let views = raft_views(c.port(SECOND)).expect("second view");
    assert!(views.iter().all(|v| v.leading), "{views:?}");
    assert!(second.iter().all(|&e| e > 0));
    assert_visible_everywhere(&c, "after the adoption crashes", &keys);
}

/// #4622. Red before the fix: the raised watermarks survived the restart, so
/// generation 3 would be refused.
#[test]
fn an_observer_killed_before_its_marker_commit_promotes_at_a_lower_generation_and_resumes() {
    const OBS: usize = VOTERS;
    const COMMITTING: &str = "promotion-marker-committing";
    let mut c = Cluster::new::<4>();
    let mut keys = Vec::new();
    for id in 0..VOTERS {
        c.start(id);
    }
    c.start_armed(OBS, COMMITTING);
    seed(&mut c, &mut keys);

    // The operator promotes at generation 5; the observer dies once every
    // watermark is raised, before the marker is written.
    kill_every_voter(&mut c);
    wait_for(
        "the promotion at generation 5 to kill the observer",
        Duration::from_secs(60),
        || {
            let path = "/debug/cluster/promote-observer?generation=5";
            let answer = request(c.port(OBS), "POST", path, None);
            assert!(
                !matches!(answer, Some((200, _))),
                "nothing may be acknowledged before the marker: {answer:?}"
            );
            c.members[OBS].guard.as_mut().unwrap().exited().is_some()
        },
    );
    c.reap_crash(OBS, COMMITTING);
    assert!(!c.marker(OBS).exists(), "the promotion never committed");
    let raised = c.watermarks(OBS);
    assert!(raised.iter().all(Option::is_some), "{raised:?}");

    // The restarted observer discards the promotion and its watermarks. Its
    // volatile replicas are empty, so the voters return and seed them again.
    for id in 0..c.len() {
        c.start(id);
    }
    let leaders = wait_leaders(
        &c,
        None,
        "the returned voters to lead every partition",
        Duration::from_secs(60),
    );
    assert!(leaders.iter().all(|&l| l < VOTERS), "{leaders:?}");
    assert_eq!(c.watermarks(OBS), vec![None; PARTITIONS as usize]);
    ack_creates(&c, 0, 1, "after the crash", &mut keys);
    wait_caught_up(&c, &leaders, "after the crash");

    // A LOWER generation now commits, at the epoch its watermarks name.
    kill_every_voter(&mut c);
    let epochs = promote(&c, OBS, 3);
    let formed: Vec<_> = epochs.iter().copied().map(Some).collect();
    assert_eq!(c.watermarks(OBS), formed);
    assert!(formed < raised, "{formed:?} is below {raised:?}");
    ack_creates(&c, OBS, 1, "lower generation", &mut keys);

    // And the next boot resumes it with every acknowledged write.
    c.kill(OBS);
    c.start(OBS);
    wait_leaders(
        &c,
        Some(OBS),
        "the restarted observer to resume the lower generation",
        Duration::from_secs(60),
    );
    c.assert_running();
    assert_visible_everywhere(&c, "after the restart", &keys);
}

/// Copies the directory `from` to `to`, replacing what is there.
fn copy_dir(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

impl Cluster {
    /// The partitions whose adoption `id` recorded
    /// (`<data>/raft/adopted-lineage.json`), sorted.
    fn adopted_partitions(&self, id: usize) -> Vec<u64> {
        let path = self.members[id].data.join("raft/adopted-lineage.json");
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(e) => panic!("{}: {e}", path.display()),
        };
        let record: serde_json::Value = serde_json::from_slice(&bytes).expect("a whole record");
        let mut adopted: Vec<u64> = record["partitions"]
            .as_array()
            .expect("partitions")
            .iter()
            .map(|e| {
                assert_eq!(e["leader"], VOTERS as u64, "{record}");
                e["partition"].as_u64().expect("partition")
            })
            .collect();
        adopted.sort_unstable();
        adopted
    }

    /// The partitions whose voting log `id` still has, sorted.
    fn voting_logs(&self, id: usize) -> Vec<u64> {
        let raft = self.members[id].data.join("raft");
        (0..PARTITIONS)
            .filter(|p| raft.join(format!("p{p}")).is_dir())
            .collect()
    }

    /// Kills every member and saves its disk.
    fn stop_and_save(&mut self) {
        for id in 0..self.len() {
            self.kill(id);
            copy_dir(&self.members[id].data, &self.saved(id));
        }
    }

    /// Kills every member and puts its saved disk back.
    fn restore(&mut self) {
        for id in 0..self.len() {
            self.kill(id);
            copy_dir(&self.saved(id), &self.members[id].data);
        }
    }

    fn saved(&self, id: usize) -> PathBuf {
        self._dir.path().join(format!("saved{id}"))
    }
}

/// The voter under test, another voter, and the observer that gets promoted.
const VOTER: usize = 1;
const OTHER: usize = 0;
const PROMOTED: usize = VOTERS;

/// A cluster whose observer was promoted after every voter was lost, and wrote
/// on the new lineage. Every member is stopped and its disk saved; the voters
/// have not heard of the promotion. Also returns the keys the observer serves.
fn promoted_while_the_voters_were_away() -> (Cluster, Vec<u64>) {
    let mut c = Cluster::new::<4>();
    let mut keys = Vec::new();
    boot_and_seed(&mut c, &mut keys);
    kill_every_voter(&mut c);
    promote(&c, PROMOTED, 1);
    ack_creates(&c, PROMOTED, 1, "promoted lineage", &mut keys);
    c.stop_and_save();
    (c, keys)
}

/// Runs `VOTER` until its old cores are hosted, then starts the promoted
/// observer, whose announcement kills the voter at the crash point `at`.
fn crash_the_adopting_voter(c: &mut Cluster, at: &str) {
    c.start_armed(VOTER, at);
    wait_for(
        "the voter to host its old lineage",
        Duration::from_secs(60),
        || raft_views(c.port(VOTER)).is_some(),
    );
    c.start(PROMOTED);
    c.reap_crash(VOTER, at);
}

/// The partitions `id` reports leading when it runs alone on its saved disk. It
/// cannot win an election, so these are the ones it led when it was killed:
/// openraft restores a leader's own committed vote as `Leader` at startup,
/// before any quorum answers. The label alone is no sign of a re-formed quorum.
fn restored_leaderships(c: &mut Cluster, id: usize) -> Vec<usize> {
    c.restore();
    let watch = LeaderWatch::start(c.port(id));
    c.start(id);
    wait_for("the lone voter to answer", Duration::from_secs(60), || {
        watch.answered() >= 20
    });
    c.kill(id);
    watch.finish()
}

/// No create through any of `ids` is acknowledged. Two per partition and node,
/// at once: an unanswered one waits out its bound.
fn assert_no_write_is_acknowledged(c: &Cluster, ids: &[usize], step: &str) {
    let creates: Vec<_> = ids
        .iter()
        .flat_map(|&id| (0..2 * PARTITIONS).map(move |_| id))
        .map(|id| {
            let port = c.port(id);
            (id, std::thread::spawn(move || try_create(port)))
        })
        .collect();
    for (id, create) in creates {
        let key = create.join().unwrap();
        assert_eq!(key, None, "{step}: the old lineage acknowledged via {id}");
    }
}

/// Waits until `id` follows the promoted observer on every partition, with the
/// adoption recorded and its old logs gone.
fn wait_adopted(c: &Cluster, id: usize, step: &str) {
    wait_leaders(
        c,
        Some(PROMOTED),
        &format!("{step}: every member to follow the promoted observer"),
        Duration::from_secs(60),
    );
    let every: Vec<u64> = (0..PARTITIONS).collect();
    assert_eq!(c.adopted_partitions(id), every, "{step}");
    assert_eq!(c.voting_logs(id), Vec::<u64>::new(), "{step}: old logs");
}

/// #4943: a voter that returns to a promoted observer is SIGKILLed at the step
/// `at` of its first adoption. Its disk then has a partition recorded or not
/// (`recorded`), and an old log discarded or not (`discarded`). Restarted, it
/// adopts every partition on the re-announcement. Afterwards the observer goes
/// away and a second voter returns with its old log: the two are a majority of
/// the old group, and they never lead it or acknowledge a write.
fn assert_adoption_survives_a_kill(at: &str, recorded: bool, discarded: bool) {
    let (mut c, keys) = promoted_while_the_voters_were_away();
    let restored = [VOTER, OTHER].map(|id| restored_leaderships(&mut c, id));
    c.restore();
    assert_eq!(c.voting_logs(VOTER).len(), PARTITIONS as usize);
    crash_the_adopting_voter(&mut c, at);
    assert_eq!(!c.adopted_partitions(VOTER).is_empty(), recorded, "{at}");
    let logs = c.voting_logs(VOTER).len();
    assert_eq!(logs < PARTITIONS as usize, discarded, "{at}: {logs} logs");

    // Until it adopts, it may report what it led when it died, and no more.
    let watch = LeaderWatch::start(c.port(VOTER));
    c.start(VOTER);
    wait_adopted(&c, VOTER, at);
    let led = watch.finish();
    assert!(
        led.iter().all(|p| restored[0].contains(p)),
        "{at}: led {led:?}, restored {restored:?}"
    );
    assert_visible_everywhere(&c, at, &keys);
    c.assert_running();

    // The old quorum is back, without the observer to fence it.
    c.kill(PROMOTED);
    c.kill(VOTER);
    let watches = [VOTER, OTHER].map(|id| LeaderWatch::start(c.port(id)));
    c.start(VOTER);
    c.start(OTHER);
    let observed = |reads: usize| {
        wait_for(
            "the watch to observe both voters",
            Duration::from_secs(60),
            || watches.iter().all(|w| w.answered() >= reads),
        );
    };
    // Both host every partition; then the creates run while they are watched.
    observed(1);
    assert_no_write_is_acknowledged(&c, &[VOTER, OTHER], at);
    // 50 ms apart: several election timeouts.
    observed(100);
    c.assert_running();
    let [voter, other] = watches.map(LeaderWatch::finish);
    assert!(voter.is_empty(), "{at}: the adopted voter led {voter:?}");
    assert!(
        other.iter().all(|p| restored[1].contains(p)),
        "{at}: voter {OTHER} led {other:?}, restored {restored:?}"
    );
}

// One test per crash point: each boots its own cluster, and all of them in one
// test would not fit the per-test time limit on a slow runner.

#[test]
fn a_voter_killed_once_its_old_core_stopped_hosts_only_the_adopted_lineage() {
    assert_adoption_survives_a_kill("adoption-core-stopped", false, false);
}

#[test]
fn a_voter_killed_with_its_adoption_record_staged_hosts_only_the_adopted_lineage() {
    assert_adoption_survives_a_kill("adoption-record-staged", false, false);
}

#[test]
fn a_voter_killed_with_its_adoption_record_renamed_hosts_only_the_adopted_lineage() {
    assert_adoption_survives_a_kill("adoption-record-renamed", true, false);
}

#[test]
fn a_voter_killed_after_discarding_its_old_log_hosts_only_the_adopted_lineage() {
    assert_adoption_survives_a_kill("adoption-log-discarded", true, true);
}

/// #4943, the restart window ADR 0072 documents: a pending adoption is marked
/// in memory only. A voter that dies before the record is durable, and restarts
/// while the promoted observer is away, is an ordinary member of its old group:
/// with a second voter it leads and acknowledges writes there. The observer's
/// next announcement fences both: they record the adoption and drop the old logs.
#[test]
fn a_voter_restarted_before_its_adoption_is_durable_is_fenced_by_the_reannouncement() {
    let (mut c, keys) = promoted_while_the_voters_were_away();
    crash_the_adopting_voter(&mut c, "adoption-record-staged");
    assert_eq!(c.adopted_partitions(VOTER), Vec::<u64>::new());
    c.kill(PROMOTED);

    c.start(VOTER);
    c.start(OTHER);
    let old = wait_leaders(
        &c,
        None,
        "the two voters to lead their old lineage again",
        Duration::from_secs(60),
    );
    assert!(old.iter().all(|&l| l < VOTERS), "{old:?}");
    let mut abandoned = Vec::new();
    ack_creates(&c, VOTER, 1, "the window", &mut abandoned);

    c.start(PROMOTED);
    for id in [VOTER, OTHER] {
        wait_adopted(&c, id, "re-announced");
    }
    assert_visible_everywhere(&c, "re-announced", &keys);
    // The promoted lineage still accepts writes, and both voters follow them.
    let mut after = Vec::new();
    ack_creates(&c, PROMOTED, 1, "after the window", &mut after);
    assert_visible_everywhere(&c, "after the window", &after);
    c.assert_running();
}
