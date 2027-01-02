//! The history stream to an external target (#4595, ADR 0075 section 4), with
//! real server processes and a real nano-exporter:
//!
//! 1. a single node with history grows to three voters: the target gets what
//!    was there before, and goes on in the cluster's epoch, also after the
//!    first node is lost (S6, #4337);
//! 2. leaders are killed under load and the target goes away meanwhile: it ends
//!    with exactly what the nodes find, without a gap (S1, S3);
//! 3. a deletion reaches it, and a resend restores nothing (S2);
//! 4. settings that cannot give a whole history stop the start.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/raft_cluster.rs"]
mod raft_cluster;
mod server_guard;

use std::collections::BTreeSet;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use raft_cluster::{Cluster, request, service_task_bpmn, wait_for};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use server_guard::ServerGuard;

const LIMIT: Duration = Duration::from_secs(120);
const SECRET: &str = "history-sink-e2e";
const ENDPOINT: &str = "NANOBPMN_HISTORY_SINK_ENDPOINT";

/// A nano-exporter that keeps the history, on a port that stays the same.
struct Target {
    dir: tempfile::TempDir,
    port: u16,
    guard: Option<ServerGuard>,
}

fn exporter_bin() -> PathBuf {
    std::env::var_os("NEXTEST_BIN_EXE_nano-exporter")
        .filter(|p| !p.is_empty())
        .map_or_else(
            || PathBuf::from(env!("CARGO_BIN_EXE_nano-exporter")),
            PathBuf::from,
        )
}

impl Target {
    fn new() -> Self {
        let [port] = ports::reserve_node_ports::<1>();
        let mut t = Self {
            dir: tempfile::tempdir().unwrap(),
            port,
            guard: None,
        };
        t.start();
        t
    }

    fn start(&mut self) {
        let child = Command::new(exporter_bin())
            .env("NANO_EXPORTER_BIND", format!("127.0.0.1:{}", self.port))
            .env("NANO_EXPORTER_SECRET", SECRET)
            .env("NANO_EXPORTER_HISTORY_DIR", self.dir.path())
            .env_remove("NANO_EXPORTER_ES_URL")
            .env_remove("NANO_EXPORTER_ARCHIVE_DIR")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        self.guard = Some(ServerGuard::new(child));
    }

    fn stop(&mut self) {
        self.guard = None;
    }

    fn env(&self) -> [(&'static str, String); 2] {
        [
            (ENDPOINT, format!("http://127.0.0.1:{}", self.port)),
            ("NANOBPMN_EXPORTER_SECRET", SECRET.to_string()),
        ]
    }

    fn open(&self) -> Option<Connection> {
        let file = self.dir.path().join("history.sqlite");
        Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_ONLY).ok()
    }

    fn instances(&self) -> Option<BTreeSet<u64>> {
        let conn = self.open()?;
        let mut rows = conn.prepare("SELECT key FROM process_instances").ok()?;
        rows.query_map([], |r| r.get::<_, i64>(0).map(|k| k as u64))
            .ok()?
            .collect::<Result<_, _>>()
            .ok()
    }

    fn count(&self, table: &str) -> Option<usize> {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        let n: i64 = self.open()?.query_row(&sql, [], |r| r.get(0)).ok()?;
        usize::try_from(n).ok()
    }

    /// What it says of `partition`'s stream.
    fn state(&self, partition: u64) -> Value {
        let conn = self.open().unwrap();
        let text: String = conn
            .query_row(
                "SELECT state FROM target_partitions WHERE partition = ?1",
                [partition as i64],
                |r| r.get(0),
            )
            .unwrap();
        serde_json::from_str(&text).unwrap()
    }
}

fn post(port: u16, path: &str, body: &Value) -> Option<(u16, Value)> {
    let (status, body) = request(port, "POST", path, Some(&body.to_string()))?;
    Some((status, serde_json::from_str(&body).unwrap_or(Value::Null)))
}

fn key_of(v: &Value) -> u64 {
    v.as_str().unwrap().parse().unwrap()
}

/// Creates an instance through `port`, and finishes one if `finish`. The key of
/// the new one, if the node took it.
fn work_once(port: u16, finish: bool) -> Option<u64> {
    let create = json!({"processDefinitionId": "demo"});
    let (200, made) = post(port, "/v2/process-instances", &create)? else {
        return None;
    };
    let key = key_of(&made["processInstanceKey"]);
    if finish {
        let ask = json!({
            "type": "demo-work", "worker": "e2e", "timeout": 5000,
            "maxJobsToActivate": 1, "requestTimeout": -1,
        });
        if let Some((200, answer)) = post(port, "/v2/jobs/activation", &ask) {
            for job in answer["jobs"].as_array().into_iter().flatten() {
                let path = format!("/v2/jobs/{}/completion", job["jobKey"].as_str().unwrap());
                post(port, &path, &json!({"variables": {"answer": 42}}));
            }
        }
    }
    Some(key)
}

/// `n` acknowledged creates through the running nodes in turn.
fn work(c: &Cluster, n: usize, made: &mut BTreeSet<u64>) {
    let ports: Vec<u16> = c.running().into_iter().map(|id| c.port(id)).collect();
    for i in 0..n {
        wait_for("a node to take work", LIMIT, || {
            work_once(ports[i % ports.len()], i % 3 != 0).is_some_and(|k| made.insert(k))
        });
    }
}

/// Every row node `id` finds.
fn found(c: &Cluster, id: usize, kind: &str) -> Option<Vec<Value>> {
    let body = json!({"page": {"limit": 10_000}});
    match post(c.port(id), &format!("/v2/{kind}/search"), &body)? {
        (200, answer) => answer["items"].as_array().cloned(),
        _ => None,
    }
}

/// What the target has other than node `id` finds.
fn difference(t: &Target, c: &Cluster, id: usize, made: &BTreeSet<u64>) -> Option<String> {
    let Some(theirs) = t.instances() else {
        return Some("the target cannot be read".to_string());
    };
    let Some(rows) = found(c, id, "process-instances") else {
        return Some(format!("node {id} does not answer"));
    };
    // A running instance has no history yet: its rows are in the hot store only.
    let ours: BTreeSet<u64> = rows
        .iter()
        .filter(|r| r["state"] != "ACTIVE")
        .map(|r| key_of(&r["processInstanceKey"]))
        .collect();
    if ours != theirs {
        let differ: Vec<_> = ours.symmetric_difference(&theirs).collect();
        return Some(format!("instances differ: {differ:?}"));
    }
    let known: BTreeSet<u64> = rows
        .iter()
        .map(|r| key_of(&r["processInstanceKey"]))
        .collect();
    if let Some(lost) = made.difference(&known).next() {
        return Some(format!("instance {lost} is nowhere"));
    }
    [
        ("element-instances", "element_instances"),
        ("variables", "variables"),
        ("jobs", "jobs"),
    ]
    .iter()
    .find_map(|(kind, table)| {
        let rows = found(c, id, kind).map(|rows| {
            rows.iter()
                .filter(|r| ours.contains(&key_of(&r["processInstanceKey"])))
                .count()
        });
        let theirs = t.count(table);
        (rows.is_none() || rows != theirs)
            .then(|| format!("{kind}: {rows:?} here, {theirs:?} in the target"))
    })
}

/// Node `id` finds every instance in `made`, and the target has the same rows of
/// those that ended.
fn wait_same(t: &Target, c: &Cluster, id: usize, made: &BTreeSet<u64>, what: &str) {
    let until = Instant::now() + LIMIT;
    while let Some(why) = difference(t, c, id, made) {
        c.assert_running();
        if Instant::now() > until {
            let streams: Vec<_> = (0..c.partitions()).map(|p| t.state(p)).collect();
            panic!("{what}: {why}; the target says {streams:?}");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    for p in 0..c.partitions() {
        let state = t.state(p);
        assert_eq!(state["gaps"], 0, "{what}: {state}");
        assert_eq!(state["orphan_patches"], 0, "{what}: {state}");
    }
}

fn start_single(c: &mut Cluster) {
    let mut single = c.command(0);
    for key in [
        "NANOBPMN_NODES",
        "NANOBPMN_NODE_ID",
        "NANOBPMN_RF",
        "NANOBPMN_RAFT",
        "NANOBPMN_GROW",
    ] {
        single.env_remove(key);
    }
    c.members[0].guard = Some(ServerGuard::new(single.spawn().unwrap()));
}

fn wait_grown(c: &Cluster) {
    for id in 0..3 {
        wait_for(&format!("node {id} is in the grown cluster"), LIMIT, || {
            c.assert_running();
            let Some((200, body)) = request(c.port(id), "GET", "/debug/layout", None) else {
                return false;
            };
            let s: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            s["layout"]["version"].as_u64() > Some(1)
                && s["layout"]["change"].is_null()
                && s["layout"]["partitions"][0]["voters"] == json!([0, 1, 2])
        });
    }
}

/// `sink_first`: the single node sends already. Otherwise the target first
/// appears with the cluster, and the history from before comes by backfill.
fn grow(sink_first: bool) {
    let t = Target::new();
    let mut c = Cluster::new::<3>(1, &[]);
    let set_sink = |c: &mut Cluster| {
        for (k, v) in t.env() {
            c.set_env(k, &v);
        }
    };
    if sink_first {
        set_sink(&mut c);
    }
    start_single(&mut c);
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    let mut made = BTreeSet::new();
    work(&c, 40, &mut made);
    if sink_first {
        wait_same(&t, &c, 0, &made, "single node");
        assert_eq!(t.state(0)["accepted"]["epoch"], 1);
    }
    c.stop(0);
    set_sink(&mut c);
    c.set_env("NANOBPMN_GROW", "1");
    c.set_env("NANOBPMN_READ_MODEL_REPLICAS", "voters");
    for id in 0..3 {
        c.start(id);
    }
    wait_grown(&c);
    work(&c, 12, &mut made);
    wait_same(&t, &c, 1, &made, "after the grow");
    let epoch = t.state(0)["accepted"]["epoch"].as_u64();
    if sink_first {
        assert_eq!(epoch, Some(2), "the cluster's log is a new epoch");
    }
    // The voters that were added go on with the same stream.
    c.stop(0);
    work(&c, 12, &mut made);
    wait_same(&t, &c, 2, &made, "without the first node");
    assert_eq!(t.state(0)["accepted"]["epoch"].as_u64(), epoch);
}

#[test]
fn a_single_node_that_sends_its_history_grows_and_goes_on() {
    grow(true);
}

#[test]
fn a_grown_cluster_gives_a_new_target_the_history_of_the_single_node() {
    grow(false);
}

#[test]
fn killed_leaders_and_an_absent_target_leave_no_gap() {
    let mut t = Target::new();
    let mut c = Cluster::new::<3>(2, &t.env());
    c.set_env("NANOBPMN_READ_MODEL_REPLICAS", "voters");
    for id in 0..3 {
        c.start(id);
    }
    c.wait_converged("start");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    let mut made = BTreeSet::new();
    work(&c, 12, &mut made);
    wait_same(&t, &c, 0, &made, "start");
    let epochs = [0, 1].map(|p| t.state(p)["accepted"]["epoch"].clone());
    for round in 0..3 {
        let leader = usize::try_from(c.wait_converged("a leader")[0]).unwrap();
        work(&c, 10, &mut made);
        if round == 1 {
            // The engine does not wait for the target.
            t.stop();
            work(&c, 10, &mut made);
        }
        c.stop(leader);
        work(&c, 10, &mut made);
        if round == 1 {
            t.start();
        }
        let other = c.running()[0];
        wait_same(&t, &c, other, &made, &format!("round {round}"));
        c.start(leader);
        c.wait_caught_up("the killed leader to return");
    }

    // A deletion, and then a stream that a new leader sends again.
    let done = *t.instances().unwrap().first().unwrap();
    wait_for("the deletion", LIMIT, || {
        let path = format!("/v2/process-instances/{done}/deletion");
        matches!(post(c.port(0), &path, &json!({})), Some((200..=204, _)))
    });
    made.remove(&done);
    wait_for("the target to delete it", LIMIT, || {
        t.instances().is_some_and(|i| !i.contains(&done))
    });
    let leader = usize::try_from(c.wait_converged("a leader")[0]).unwrap();
    c.stop(leader);
    work(&c, 6, &mut made);
    wait_same(&t, &c, c.running()[0], &made, "after the deletion");
    let now = [0, 1].map(|p| t.state(p)["accepted"]["epoch"].clone());
    assert_eq!(now, epochs, "an election starts no epoch");
}

/// S6: the log no longer has what the node missed, so it gets a snapshot. It may
/// send only once it copied another voter's store.
#[test]
fn a_voter_that_came_back_through_a_snapshot_sends_without_a_gap() {
    let t = Target::new();
    let mut c = Cluster::new::<3>(1, &t.env());
    for (k, v) in [
        ("NANOBPMN_READ_MODEL_REPLICAS", "voters"),
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "20"),
        ("NANOBPMN_RAFT_KEEP_LOGS", "50"),
        ("NANOBPMN_RAFT_LAGGING_RETAIN", "0"),
    ] {
        c.set_env(k, v);
    }
    for id in 0..3 {
        c.start(id);
    }
    c.wait_converged("start");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    let mut made = BTreeSet::new();
    work(&c, 12, &mut made);
    c.wait_caught_up("all nodes before one stops");
    let at = |c: &Cluster, id: usize, field: &str| c.raft_field(id, field).map(|v| v[0]);
    let away = 2;
    let stopped_at = at(&c, away, "applied").expect("the node answers");
    c.stop(away);
    c.wait_converged("the others to go on");
    let until = Instant::now() + LIMIT;
    while !(0..away).all(|id| at(&c, id, "purged").is_some_and(|gone| gone > stopped_at)) {
        assert!(Instant::now() < until, "the log still has {stopped_at}");
        work(&c, 20, &mut made);
    }
    c.start(away);
    c.wait_caught_up("the node to return");

    // Node 0 misses the entries of this work, so it cannot lead without node 1.
    c.stop(0);
    c.wait_converged("the others to go on without node 0");
    work(&c, 12, &mut made);
    c.stop(1);
    c.start(0);
    let leader = c.wait_converged("the node that was away to lead")[0];
    assert_eq!(usize::try_from(leader), Ok(away));
    work(&c, 12, &mut made);
    wait_same(&t, &c, away, &made, "led by the node that was away");
    let log = std::fs::read_to_string(c.members[away].log_path()).unwrap();
    assert!(
        log.contains("voter read model filled from node"),
        "node {away} copied nothing"
    );
}

#[test]
fn settings_without_a_whole_history_stop_the_start() {
    let refusal = |env: &[(&str, &str)], data: &Path| {
        let mut cmd = common::server_command();
        cmd.env("NANOBPMN_DATA_DIR", data)
            .env("NANOBPMN_EXPORTER_SECRET", SECRET)
            .env("PORT", ports::reserve_node_ports::<1>()[0].to_string())
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let out = cmd.output().unwrap();
        assert!(!out.status.success(), "{env:?} starts");
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let out = refusal(&[("NANOBPMN_HISTORY_STORE", "postgres")], dir.path());
    assert!(out.contains("NANOBPMN_HISTORY_STORE"), "{out}");
    let owner = [
        (ENDPOINT, "http://127.0.0.1:9"),
        (
            "NANOBPMN_NODES",
            "http://127.0.0.1:1,http://127.0.0.1:2,http://127.0.0.1:3",
        ),
        ("NANOBPMN_NODE_ID", "0"),
        ("NANOBPMN_RF", "3"),
        ("NANOBPMN_RAFT", "1"),
        ("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret"),
        ("NANOBPMN_CLUSTER_TLS", "off"),
        ("NANOBPMN_READ_MODEL_REPLICAS", "owner"),
    ];
    let out = refusal(&owner, dir.path());
    assert!(out.contains("NANOBPMN_READ_MODEL_REPLICAS=voters"), "{out}");
}
