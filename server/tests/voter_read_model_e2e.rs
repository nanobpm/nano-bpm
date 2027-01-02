//! Every voter keeps the searchable data of its partitions (#4603), on a real
//! RF=3 cluster of three server processes with
//! `NANOBPMN_READ_MODEL_REPLICAS=voters`:
//!
//! 1. each node in turn is killed under load, and the survivors still find
//!    every running and finished instance by key, by search and by filter;
//! 2. all three nodes then answer from their own stores, identically;
//! 3. a node away longer than the Raft log is kept never answers with missing
//!    rows and comes back complete;
//! 4. an owner-only cluster restarted with the setting fills every voter;
//! 5. a hard exporting pause stops the store of every voter until the resume;
//! 6. a read that another node answers obeys the caller's authorizations;
//!    1 and 6 hold for `/v2`, the console and the MCP tools (#4808);
//! 7. with no complete store of a partition left, reads are refused until the
//!    operator accepts the loss on its owner.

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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use raft_cluster::{Cluster, partition_of, request, request_with, service_task_bpmn, wait_for};
use serde_json::{Value, json};

const NODES: usize = 3;
const PARTITIONS: u64 = 3;
const SETTING: &str = "NANOBPMN_READ_MODEL_REPLICAS";
/// How long the survivors may refuse reads around an election.
const RECOVERY: Duration = Duration::from_secs(60);

/// The instances the cluster acknowledged.
#[derive(Default)]
struct Expected {
    created: BTreeSet<u64>,
    finished: BTreeSet<u64>,
    /// Completions that got no `204`: the instance may or may not be done.
    unsure: BTreeSet<u64>,
}

fn post(port: u16, path: &str, body: &Value) -> Option<(u16, Value)> {
    let (status, body) = request(port, "POST", path, Some(&body.to_string()))?;
    Some((status, serde_json::from_str(&body).unwrap_or(Value::Null)))
}

fn ports(c: &Cluster) -> Vec<u16> {
    c.running().into_iter().map(|id| c.port(id)).collect()
}

/// [`load_ports`] on the running nodes.
fn load(c: &Cluster, n: usize, e: &mut Expected) {
    load_ports(&ports(c), n, e, &AtomicUsize::new(0));
}

/// Creates `n` instances through `nodes` in turn and finishes about half of
/// them, counting creates in `progress`. Only acknowledged work is expected
/// later.
fn load_ports(nodes: &[u16], n: usize, e: &mut Expected, progress: &AtomicUsize) {
    let from = e.created.len();
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut turn = 0;
    while e.created.len() < from + n {
        assert!(Instant::now() < deadline, "creates did not go through");
        let create = json!({"processDefinitionId": "demo"});
        if let Some((200, made)) = post(nodes[turn % nodes.len()], "/v2/process-instances", &create)
        {
            e.created.insert(key_of(&made["processInstanceKey"]));
            progress.fetch_add(1, Ordering::Relaxed);
        }
        turn += 1;
    }
    let goal = e.finished.len() + n / 2;
    while e.finished.len() < goal {
        assert!(Instant::now() < deadline, "jobs did not complete");
        let via = nodes[turn % nodes.len()];
        turn += 1;
        let ask = json!({
            "type": "demo-work", "worker": "e2e", "timeout": 5000,
            "maxJobsToActivate": goal - e.finished.len(), "requestTimeout": -1,
        });
        let Some((200, answer)) = post(via, "/v2/jobs/activation", &ask) else {
            continue;
        };
        for job in answer["jobs"].as_array().into_iter().flatten() {
            let path = format!("/v2/jobs/{}/completion", job["jobKey"].as_str().unwrap());
            let done = post(via, &path, &json!({"variables": {"answer": 42}}));
            let key = key_of(&job["processInstanceKey"]);
            // A create whose answer was lost in a kill has jobs too.
            if matches!(done, Some((204, _))) {
                e.unsure.remove(&key);
                e.finished.insert(key);
            } else {
                e.unsure.insert(key);
            }
        }
    }
}

fn key_of(v: &Value) -> u64 {
    v.as_str().unwrap().parse().unwrap()
}

/// Every row of a search on one node, or why it did not answer.
fn search(c: &Cluster, id: usize, what: &str, filter: &Value) -> Result<Vec<Value>, String> {
    let body = json!({"filter": filter, "page": {"limit": 10_000}});
    match post(c.port(id), &format!("/v2/{what}/search"), &body) {
        Some((200, answer)) => Ok(answer["items"].as_array().unwrap().clone()),
        other => Err(format!("{other:?}")),
    }
}

fn keys(rows: &[Value]) -> BTreeSet<u64> {
    rows.iter()
        .map(|r| key_of(&r["processInstanceKey"]))
        .collect()
}

/// An MCP `tools/call` frame.
fn tool_call(tool: &str, arguments: &Value) -> Value {
    json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": tool, "arguments": arguments},
    })
}

/// The status and the result (or problem) in the answer to a `tools/call`.
fn tool_result(answer: &Value) -> (u64, Value) {
    let text = answer["result"]["content"][0]["text"].as_str();
    let text = text.unwrap_or_else(|| panic!("not a tool result: {answer}"));
    let value: Value = serde_json::from_str(text).unwrap_or(Value::Null);
    if answer["result"]["isError"] == true {
        (value["status"].as_u64().unwrap_or(0), value)
    } else {
        (200, value)
    }
}

/// The answer of `ask` once it is no `503`, an honest refusal until `deadline`.
fn answered(what: &str, deadline: Instant, ask: impl Fn() -> Option<(u64, Value)>) -> Value {
    loop {
        match ask() {
            Some((200, answer)) => return answer,
            Some((503, _)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(200));
            }
            other => panic!("{what}: {other:?}"),
        }
    }
}

/// Node `id`'s console and MCP tools find every instance (#4808).
fn assert_console_and_mcp_find(c: &Cluster, step: &str, id: usize, e: &Expected) {
    let deadline = Instant::now() + RECOVERY;
    let port = c.port(id);
    #[cfg(feature = "console")]
    {
        let get = |path: &str| {
            answered(&format!("{step}: node {id}, {path}"), deadline, || {
                let (status, body) = request(port, "GET", path, None)?;
                let body = serde_json::from_str(&body).unwrap_or(Value::Null);
                Some((u64::from(status), body))
            })
        };
        let mut listed = BTreeSet::new();
        for page in 0.. {
            let found = get(&format!("/console/api/instances?pageSize=500&page={page}"));
            let rows = found["items"].as_array().unwrap();
            if rows.is_empty() {
                break;
            }
            listed.extend(rows.iter().map(|r| key_of(&r["key"])));
        }
        let lost: Vec<_> = e.created.difference(&listed).collect();
        assert!(lost.is_empty(), "{step}: node {id}'s console lost {lost:?}");
        for key in &e.created {
            let found = get(&format!("/console/api/instances/{key}"));
            let row = &found["instance"];
            assert_eq!(row["key"], key.to_string(), "{step}: node {id}: {found}");
        }
        let found = get("/console/api/process-definitions");
        assert_eq!(found["total"], 1, "{step}: node {id}: {found}");
    }
    for key in &e.created {
        let call = tool_call(
            "getProcessInstance",
            &json!({"processInstanceKey": key.to_string()}),
        );
        let what = format!("{step}: node {id}, MCP lookup of {key}");
        let found = answered(&what, deadline, || {
            let (status, answer) = post(port, "/mcp/cluster", &call)?;
            assert_eq!(status, 200, "{what}: {answer}");
            Some(tool_result(&answer))
        });
        assert_eq!(found["processInstanceKey"], key.to_string(), "{what}");
    }
}

/// A `200` search must hold every expected instance; `503` is an honest
/// refusal, tolerated until `deadline`.
fn assert_finds(c: &Cluster, id: usize, filter: &Value, want: &BTreeSet<u64>, deadline: Instant) {
    loop {
        match search(c, id, "process-instances", filter) {
            Ok(rows) => {
                let lost: Vec<_> = want.difference(&keys(&rows)).copied().collect();
                assert!(
                    lost.is_empty(),
                    "node {id} answered {filter} without {} of {} instances: {lost:?}",
                    lost.len(),
                    want.len()
                );
                return;
            }
            Err(e) => {
                assert!(e.contains("503"), "node {id} failed {filter}: {e}");
                assert!(Instant::now() < deadline, "node {id} never answered: {e}");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

/// Every running node finds everything by search, by filter and by key.
fn assert_all_found(c: &Cluster, step: &str, e: &Expected) {
    let deadline = Instant::now() + RECOVERY;
    let running = e
        .created
        .iter()
        .filter(|k| !e.finished.contains(k) && !e.unsure.contains(k))
        .copied()
        .collect();
    for id in c.running() {
        eprintln!("{step}: reading everything through node {id}");
        assert_finds(c, id, &json!({}), &e.created, deadline);
        assert_finds(
            c,
            id,
            &json!({"processDefinitionId": "demo"}),
            &e.created,
            deadline,
        );
        assert_finds(c, id, &json!({"state": "COMPLETED"}), &e.finished, deadline);
        assert_finds(c, id, &json!({"state": "ACTIVE"}), &running, deadline);
        for key in &e.created {
            let path = format!("/v2/process-instances/{key}");
            let body = loop {
                match request(c.port(id), "GET", &path, None) {
                    Some((200, body)) => break body,
                    Some((503, body)) if Instant::now() < deadline => {
                        let _ = body;
                        std::thread::sleep(Duration::from_millis(200));
                    }
                    other => panic!("{step}: node {id} does not find {key}: {other:?}"),
                }
            };
            let row: Value = serde_json::from_str(&body).unwrap();
            if e.unsure.contains(key) {
                continue;
            }
            let state = if e.finished.contains(key) {
                "COMPLETED"
            } else {
                "ACTIVE"
            };
            assert_eq!(row["state"], state, "{step}: node {id}, {key}");
        }
        assert_console_and_mcp_find(c, step, id, e);
    }
}

/// One of node `id`'s voter read-model metrics, per partition.
fn metric(c: &Cluster, id: usize, name: &str) -> Vec<u64> {
    let Some((200, body)) = request(c.port(id), "GET", "/metrics", None) else {
        return Vec::new();
    };
    let prefix = format!("nanobpm_read_model_voter_{name}{{");
    body.lines()
        .filter(|l| l.starts_with(&prefix))
        .map(|l| l.rsplit(' ').next().unwrap().parse().unwrap())
        .collect()
}

/// Waits until node `id` answers every read from its own stores.
fn wait_complete(c: &Cluster, id: usize, what: &str) {
    wait_for(what, Duration::from_secs(120), || {
        let current = metric(c, id, "current");
        current.len() == PARTITIONS as usize && current.iter().all(|&v| v == 1)
    });
}

/// Workers take up to `n` jobs through each node and keep them. By default the
/// lease is in the leader's memory only, so it must not show in one voter's
/// store and be missing in another's.
fn hold_jobs(c: &Cluster, n: usize) {
    let mut held = 0;
    for (turn, port) in ports(c).into_iter().enumerate() {
        let ask = json!({
            "type": "demo-work", "worker": format!("holder-{turn}"),
            "timeout": 600_000, "maxJobsToActivate": n, "requestTimeout": -1,
        });
        let (status, got) = post(port, "/v2/jobs/activation", &ask).unwrap();
        assert_eq!(status, 200);
        held += got["jobs"].as_array().map_or(0, Vec::len);
    }
    assert!(held > 0, "no job was left to hold");
}

/// With no load, all nodes answer from their own stores, identically.
fn assert_identical(c: &Cluster, step: &str) {
    for id in c.running() {
        wait_complete(c, id, &format!("{step}: node {id} to be complete"));
    }
    for what in [
        "process-instances",
        "element-instances",
        "variables",
        "jobs",
        "process-definitions",
    ] {
        let answers: Vec<BTreeSet<String>> = c
            .running()
            .into_iter()
            .map(|id| {
                let mut rows = None;
                wait_for(&format!("{step}: {what} on node {id}"), RECOVERY, || {
                    rows = search(c, id, what, &json!({})).ok();
                    rows.is_some()
                });
                rows.unwrap().iter().map(Value::to_string).collect()
            })
            .collect();
        assert!(!answers[0].is_empty(), "{step}: {what} finds nothing");
        for other in &answers[1..] {
            let diff: Vec<_> = answers[0].symmetric_difference(other).take(4).collect();
            assert!(
                diff.is_empty(),
                "{step}: {what} differ between voters: {diff:#?}"
            );
        }
    }
}

fn boot(env: &[(&str, String)]) -> Cluster {
    let mut c = Cluster::new::<NODES>(PARTITIONS, env);
    for id in 0..NODES {
        c.start(id);
    }
    c.wait_converged("the initial cluster to elect leaders");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    if env
        .iter()
        .any(|(name, value)| *name == SETTING && value == "voters")
    {
        wait_all_complete(&c);
    }
    c
}

/// Until then a partition's owner has the only complete store: if it goes away
/// for longer than the log is kept, no node can fill the others.
fn wait_all_complete(c: &Cluster) {
    for id in 0..NODES {
        wait_complete(c, id, &format!("node {id} to get its first stores"));
    }
}

#[test]
fn any_node_can_be_killed_and_every_instance_is_still_found() {
    let mut c = boot(&[(SETTING, "voters".to_string())]);
    let mut e = Expected::default();
    load(&c, 40, &mut e);
    assert_all_found(&c, "boot", &e);
    for victim in 0..NODES {
        // Under load: the kill lands while the survivors take creates.
        let nodes = ports(&c);
        let progress = AtomicUsize::new(0);
        std::thread::scope(|s| {
            let busy = s.spawn(|| load_ports(&nodes, 60, &mut e, &progress));
            wait_for("load before the kill", Duration::from_secs(60), || {
                progress.load(Ordering::Relaxed) >= 15
            });
            c.stop(victim);
            busy.join().unwrap();
        });
        c.wait_converged(&format!("failover after killing node {victim}"));
        load(&c, 20, &mut e);
        assert_all_found(&c, &format!("without node {victim}"), &e);
        c.start(victim);
        c.wait_converged(&format!("node {victim} to return"));
        assert_all_found(&c, &format!("node {victim} is back"), &e);
        c.assert_running();
    }
    let hit: BTreeSet<_> = e.created.iter().map(|&k| partition_of(k)).collect();
    assert_eq!(hit.len(), PARTITIONS as usize, "every partition took work");
    hold_jobs(&c, 3);
    assert_identical(&c, "after every node was killed");
}

#[test]
fn a_voter_away_longer_than_the_log_comes_back_complete() {
    let mut c = boot(&[
        (SETTING, "voters".to_string()),
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "20".to_string()),
        ("NANOBPMN_RAFT_KEEP_LOGS", "0".to_string()),
        ("NANOBPMN_RAFT_LAGGING_RETAIN", "0".to_string()),
        // The smallest supported message limit between nodes: the copy and
        // the forwarded searches are larger than one message.
        ("NANOBPMN_RAFT_MAX_RPC_BYTES", "65536".to_string()),
    ]);
    let mut e = Expected::default();
    load(&c, 20, &mut e);
    let away = 1;
    c.stop(away);
    c.wait_converged("failover");
    load(&c, 200, &mut e);
    c.start(away);
    c.wait_converged("the node to return");
    // From its first answer on it is either complete or refuses.
    assert_all_found(&c, "after a long absence", &e);
    assert_identical(&c, "after a long absence");
    let log = std::fs::read_to_string(c.members[away].log_path()).unwrap();
    assert!(
        log.contains("voter read model filled from node"),
        "the absence was not longer than the log: nothing was copied"
    );
    // The copy survives a restart of the node that received it.
    c.stop(away);
    c.start(away);
    c.wait_converged("the filled node to restart");
    load(&c, 10, &mut e);
    assert_all_found(&c, "after the filled node restarted", &e);
    assert_identical(&c, "after the filled node restarted");
}

#[test]
fn an_owner_only_cluster_fills_its_other_voters_in_the_background() {
    let mut c = boot(&[
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "20".to_string()),
        // Shorter than the load, so the other voters need a copy; longer than
        // an owner's restart, so that it gets the entries it missed and never a
        // snapshot. Only the leader that saw it go keeps more for it, and that
        // one may lose the next election.
        ("NANOBPMN_RAFT_KEEP_LOGS", "50".to_string()),
    ]);
    let mut e = Expected::default();
    load(&c, 300, &mut e);
    assert!(metric(&c, 0, "current").is_empty(), "owner-only by default");
    c.set_env(SETTING, "voters");
    for id in 0..NODES {
        // As the runbook asks. The owner has the only complete store: a
        // snapshot in place of entries it lacks would leave none, and reads
        // would correctly stay at 503.
        c.wait_caught_up(&format!("all nodes before stopping node {id}"));
        c.stop(id);
        c.wait_converged("the others to go on");
        c.start(id);
        c.wait_converged(&format!("upgraded node {id}"));
        load(&c, 5, &mut e);
    }
    assert_all_found(&c, "after the upgrade", &e);
    assert_identical(&c, "after the upgrade");
    for (id, m) in c.members.iter().enumerate() {
        let log = std::fs::read_to_string(m.log_path()).unwrap();
        assert!(
            log.contains("voter read model filled from node"),
            "node {id} copied nothing: the load was not longer than the log"
        );
    }
}

#[test]
fn a_partition_without_a_complete_store_refuses_reads_until_the_loss_is_accepted() {
    let mut c = boot(&[
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "20".to_string()),
        ("NANOBPMN_RAFT_KEEP_LOGS", "50".to_string()),
        ("NANOBPMN_RAFT_LAGGING_RETAIN", "0".to_string()),
    ]);
    let mut e = Expected::default();
    load(&c, 30, &mut e);
    c.wait_caught_up("all nodes before the owner stops");
    let owner = 0;
    let before: BTreeSet<_> = e
        .created
        .iter()
        .filter(|k| partition_of(**k) == owner)
        .copied()
        .collect();
    assert!(!before.is_empty(), "partition {owner} took no work");
    assert_finds(&c, owner, &json!({}), &before, Instant::now() + RECOVERY);
    // Away for longer than the log is kept, while only owners have a store:
    // nobody projects what partition 0 does meanwhile.
    let at = |c: &Cluster, id: usize, field: &str| c.raft_field(id, field).map(|v| v[owner]);
    let stopped_at = at(&c, owner, "applied").expect("the owner answers");
    c.stop(owner);
    c.wait_converged("failover");
    // How many log entries a load takes depends on batching, so load until the
    // log really dropped what the owner needs next.
    let until = Instant::now() + RECOVERY;
    while !(1..NODES).all(|id| at(&c, id, "purged").is_some_and(|gone| gone > stopped_at)) {
        assert!(
            Instant::now() < until,
            "the log still reaches back to entry {stopped_at}"
        );
        load(&c, 30, &mut e);
    }
    c.set_env(SETTING, "voters");
    c.start(owner);
    c.wait_converged("the owner to return");
    for id in 1..NODES {
        c.wait_caught_up(&format!("all nodes before stopping node {id}"));
        c.stop(id);
        c.wait_converged("the others to go on");
        c.start(id);
        c.wait_converged(&format!("upgraded node {id}"));
    }
    // The other partitions get their copies; no node has one of partition 0.
    for id in 0..NODES {
        wait_for("the other partitions to fill", RECOVERY, || {
            metric(&c, id, "current") == [0, 1, 1]
        });
        assert_eq!(metric(&c, id, "complete"), [0, 1, 1], "node {id}");
    }
    let until = Instant::now() + Duration::from_secs(10);
    while Instant::now() < until {
        for id in 0..NODES {
            let refused = search(&c, id, "process-instances", &json!({})).unwrap_err();
            assert!(refused.contains("503"), "node {id}: {refused}");
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    // Which partition it is, without a search that fails (#4595).
    let incomplete = |c: &Cluster, id: usize| {
        let (_, body) = request(c.port(id), "GET", "/health", None).unwrap();
        let body: Value = serde_json::from_str(&body).unwrap();
        body["incompleteHistoryPartitions"].clone()
    };
    for id in 0..NODES {
        assert_eq!(incomplete(&c, id), json!([owner]), "node {id}");
    }
    let log = std::fs::read_to_string(c.members[owner].log_path()).unwrap();
    for said in [
        "only a partition's owner has the history",
        "Each node needs disk space for all of it",
    ] {
        assert!(log.contains(said), "node {owner} does not say: {said}");
    }
    // The way out in the runbook: the owner's own rows were kept.
    c.set_env("NANOBPMN_READ_MODEL_LOSSY_REBUILD", "1");
    c.stop(owner);
    c.wait_converged("the others to go on");
    c.start(owner);
    c.wait_converged("the owner to accept the loss");
    wait_all_complete(&c);
    let kept: BTreeSet<_> = e
        .created
        .iter()
        .filter(|k| before.contains(k) || partition_of(**k) != owner)
        .copied()
        .collect();
    for id in 0..NODES {
        assert_finds(&c, id, &json!({}), &kept, Instant::now() + RECOVERY);
    }
    assert_identical(&c, "after the loss was accepted");
    // Accepted: no longer reported on any node.
    for id in 0..NODES {
        assert_eq!(incomplete(&c, id), Value::Null, "node {id}");
    }
}

#[test]
fn a_hard_exporting_pause_stops_every_voters_store_until_resume() {
    let mut c = boot(&[(SETTING, "voters".to_string())]);
    let mut e = Expected::default();
    load(&c, 20, &mut e);
    for id in 0..NODES {
        wait_complete(&c, id, "every store to be current");
    }
    let paused = post(c.port(0), "/v2/exporting/pause", &json!({}));
    assert!(matches!(paused, Some((204, _))), "{paused:?}");
    // The status is `PAUSED` only once every replica's store stopped.
    wait_for("every node to confirm the pause", RECOVERY, || {
        request(c.port(0), "GET", "/v2/exporting", None)
            .is_some_and(|(status, body)| status == 200 && body.contains("\"PAUSED\""))
    });
    let stores = |c: &Cluster| -> Vec<Vec<u64>> {
        (0..NODES).map(|id| metric(c, id, "raft_index")).collect()
    };
    let at_pause = stores(&c);
    let before = e.created.clone();
    load(&c, 20, &mut e);
    // A restarted store stays at the pause too.
    c.stop(1);
    c.wait_converged("the others to go on");
    c.start(1);
    c.wait_converged("node 1 to restart during the pause");
    load(&c, 10, &mut e);
    assert_eq!(stores(&c), at_pause, "the stores stopped at the pause");
    for id in 0..NODES {
        let found = keys(&search(&c, id, "process-instances", &json!({})).expect("answers"));
        assert_eq!(found, before, "node {id} answers as of the pause");
    }
    let resumed = post(c.port(0), "/v2/exporting/resume", &json!({}));
    assert!(matches!(resumed, Some((204, _))), "{resumed:?}");
    assert_all_found(&c, "after the resume", &e);
    assert_identical(&c, "after the resume");
}

/// The basic credential of `user`, whose password is its name.
fn credential(user: &str) -> String {
    let pair = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{user}"));
    format!("Authorization: Basic {pair}\r\n")
}

/// The answer of node `id` to `user`, once it is not a temporary refusal.
fn ask_as(c: &Cluster, id: usize, user: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let method = if body.is_some() { "POST" } else { "GET" };
    let body = body.map(Value::to_string);
    let mut answer = None;
    wait_for(&format!("node {id} to answer {path}"), RECOVERY, || {
        answer = request_with(c.port(id), method, path, &credential(user), body.as_deref())
            .filter(|(status, _)| *status < 500);
        answer.is_some()
    });
    let (status, body) = answer.unwrap();
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

fn grant(c: &Cluster, owner: (&str, &str), resource: (&str, &str), permissions: &[&str]) {
    let body = json!({
        "ownerType": owner.0, "ownerId": owner.1,
        "resourceType": resource.0, "resourceId": resource.1,
        "permissionTypes": permissions,
    });
    let (status, answer) = ask_as(c, 0, "root", "/v2/authorizations", Some(&body));
    assert_eq!(status, 201, "granting {owner:?} {resource:?}: {answer}");
}

/// Whether node `id` lacks a store it needs, so it can answer no read itself.
fn needs_a_peer(c: &Cluster, id: usize) -> bool {
    let complete = metric(c, id, "complete");
    complete.len() == PARTITIONS as usize && complete.contains(&0)
}

/// The users, each with its own name as the password. The hashes have the
/// lowest cost argon2id allows: a debug build needs a second to check one of
/// normal cost, and every request checks one.
const USERS: [(&str, &str); 2] = [
    (
        "root",
        "$argon2id$v=19$m=8,t=1,p=1$dGVzdC1zYWx0LXJvb3Q$kn6P2kULwZrZuudjl/sIy9qEeyc3H4BJhKdgiB33r34",
    ),
    (
        "ann",
        "$argon2id$v=19$m=8,t=1,p=1$dGVzdC1zYWx0LWFubg$ytF7rpG6eEt6FaNpYA1moaNPHxuhu24Ef+Tod5i7/9c",
    ),
];

#[test]
fn a_forwarded_read_obeys_the_callers_authorizations_as_on_the_owner() {
    const OPEN: &str = "demo";
    const CLOSED: &str = "secret";
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    let entries =
        USERS.map(|(u, hash)| format!("[[user]]\nusername = \"{u}\"\nhash = \"{hash}\"\n"));
    std::fs::write(&users, entries.concat()).unwrap();
    let config = dir.path().join("nanobpm.toml");
    std::fs::write(
        &config,
        format!(
            "[security]\nproviders = [\"basic\", \"loopback\"]\n\
             [security.basic]\nfile = {:?}\n\
             [security.initialization]\nenabled = true\nadmins = [\"basic:root\"]\n\
             [security.engine-enforcement]\nenabled = true\n",
            users.display().to_string()
        ),
    )
    .unwrap();
    let mut c = Cluster::new::<NODES>(
        PARTITIONS,
        &[
            (SETTING, "voters".to_string()),
            ("NANOBPM_CONFIG", config.display().to_string()),
            ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "20".to_string()),
            ("NANOBPMN_RAFT_KEEP_LOGS", "0".to_string()),
            ("NANOBPMN_RAFT_LAGGING_RETAIN", "0".to_string()),
        ],
    );
    for id in 0..NODES {
        c.start(id);
    }
    c.wait_converged("the initial cluster to elect leaders");
    // Until then every caller may do and read everything.
    for id in 0..NODES {
        wait_for("authorizations to be enforced", RECOVERY, || {
            let harmless = json!({
                "ownerType": "USER", "ownerId": "nobody",
                "resourceType": "MESSAGE", "resourceId": "none",
                "permissionTypes": ["READ"],
            });
            ask_as(&c, id, "ann", "/v2/authorizations", Some(&harmless)).0 == 403
        });
    }
    // The harness itself deploys and creates, as the client `loopback`.
    let harness = ("CLIENT", "loopback");
    grant(&c, harness, ("RESOURCE", "*"), &["CREATE"]);
    let create = ["CREATE_PROCESS_INSTANCE"];
    grant(&c, harness, ("PROCESS_DEFINITION", "*"), &create);
    let read = ["READ_PROCESS_INSTANCE", "READ_PROCESS_DEFINITION"];
    grant(&c, ("USER", "ann"), ("PROCESS_DEFINITION", OPEN), &read);
    for process in [OPEN, CLOSED] {
        c.deploy(0, process, &service_task_bpmn(process));
    }
    wait_all_complete(&c);

    // Node 1 misses more than the log keeps, and cannot store a copy: the
    // file it would write to is a directory. So it never answers a read itself.
    let asked = 1;
    let data = c.members[asked].data.clone();
    c.stop(asked);
    c.wait_converged("failover");
    for p in (0..PARTITIONS as usize).filter(|p| *p != asked) {
        std::fs::create_dir(data.join(format!("read-model.voter.p{p}.incoming"))).unwrap();
    }
    let mut created = [Vec::new(), Vec::new()];
    for (process, keys) in [OPEN, CLOSED].into_iter().zip(&mut created) {
        wait_for("the creates", Duration::from_secs(90), || {
            keys.extend(c.try_create(if keys.len() % 2 == 0 { 0 } else { 2 }, process));
            keys.len() == 60
        });
    }
    c.start(asked);
    c.wait_converged("the node to return");
    let owners = [0, 2];
    for id in owners {
        wait_complete(&c, id, "the other nodes to be complete");
    }
    wait_for("the node to notice what it missed", RECOVERY, || {
        needs_a_peer(&c, asked)
    });

    // The answers of the owners, which the asked node must repeat.
    let same = |user: &str, path: &str, body: Option<&Value>| {
        let forwarded = ask_as(&c, asked, user, path, body);
        for id in owners {
            let direct = ask_as(&c, id, user, path, body);
            assert_eq!(
                forwarded, direct,
                "{user} {path}: node {asked} and node {id}"
            );
        }
        forwarded
    };
    let [open, closed] = &created;
    let by_partition = |keys: &[u64]| -> Vec<u64> {
        let first = |p| keys.iter().copied().find(|k| partition_of(*k) == p);
        (0..PARTITIONS as usize).filter_map(first).collect()
    };
    let (open_keys, closed_keys) = (by_partition(open), by_partition(closed));
    assert_eq!(open_keys.len(), PARTITIONS as usize);
    assert_eq!(closed_keys.len(), PARTITIONS as usize);
    for what in [
        "process-instances",
        "element-instances",
        "jobs",
        "process-definitions",
    ] {
        let sort = match what {
            "process-instances" => "processInstanceKey",
            "element-instances" => "elementInstanceKey",
            "jobs" => "jobKey",
            _ => "processDefinitionKey",
        };
        let body = json!({"sort": [{"field": sort}], "page": {"limit": 10_000}});
        let path = format!("/v2/{what}/search");
        let seen = |user: &str| -> (BTreeSet<String>, u64) {
            let (status, found) = same(user, &path, Some(&body));
            assert_eq!(status, 200, "{user} {path}: {found}");
            let rows = found["items"].as_array().unwrap();
            assert_eq!(found["page"]["totalItems"], rows.len(), "{user} {path}");
            let of = |r: &Value| r["processDefinitionId"].as_str().unwrap().to_string();
            (rows.iter().map(of).collect(), rows.len() as u64)
        };
        let (ann, few) = seen("ann");
        assert_eq!(ann, BTreeSet::from([OPEN.to_string()]), "{what}");
        let (root, all) = seen("root");
        let both = BTreeSet::from([OPEN.to_string(), CLOSED.to_string()]);
        assert_eq!(root, both, "{what}");
        assert_eq!(all, 2 * few, "{what}");
    }
    for (keys, for_ann) in [(&open_keys, 200), (&closed_keys, 403)] {
        for key in keys {
            let path = format!("/v2/process-instances/{key}");
            let (status, answer) = same("ann", &path, None);
            assert_eq!(status, for_ann, "{path}: {answer}");
            let (status, answer) = same("root", &path, None);
            assert_eq!(status, 200, "{path}: {answer}");
            assert_eq!(answer["processInstanceKey"], key.to_string());
            // The same through MCP (#4808).
            let call = tool_call(
                "getProcessInstance",
                &json!({"processInstanceKey": key.to_string()}),
            );
            for (user, want) in [("ann", for_ann), ("root", 200)] {
                let (status, answer) = same(user, "/mcp/cluster", Some(&call));
                assert_eq!(status, 200, "{user} {key}: {answer}");
                let (status, found) = tool_result(&answer);
                assert_eq!(status, u64::from(want), "{user} {key}: {found}");
            }
            // The console is for administrators; the refusal must not depend
            // on which node answers.
            #[cfg(feature = "console")]
            {
                let path = format!("/console/api/instances/{key}");
                let (status, answer) = same("root", &path, None);
                assert_eq!(status, 200, "{path}: {answer}");
                same("ann", &path, None);
            }
        }
    }
    let list = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
    let (status, answer) = same("root", "/mcp/processes", Some(&list));
    assert_eq!(status, 200, "{answer}");
    let tools = answer["result"]["tools"].as_array();
    assert!(tools.is_some_and(|t| !t.is_empty()), "{answer}");
    #[cfg(feature = "console")]
    {
        let (status, found) = same("root", "/console/api/instances?pageSize=500", None);
        assert_eq!(status, 200, "{found}");
        assert_eq!(found["total"], open.len() + closed.len(), "{found}");
        same("root", "/console/api/mcp/processes", None);
    }
    assert!(needs_a_peer(&c, asked), "node {asked} answered by itself");

    // Whether MCP is served is about the asked node, whoever reads the tools.
    #[cfg(feature = "console")]
    {
        c.stop(asked);
        c.wait_converged("the node to leave");
        c.set_env("NANOBPM_MCP_ENABLED", "false");
        c.start(asked);
        c.wait_converged("the node to return without MCP");
        wait_for("the node to notice what it misses", RECOVERY, || {
            needs_a_peer(&c, asked)
        });
        for (id, enabled) in [(asked, false), (0, true)] {
            let (status, found) = ask_as(&c, id, "root", "/console/api/mcp/processes", None);
            assert_eq!(status, 200, "node {id}: {found}");
            assert_eq!(found["enabled"], enabled, "node {id}: {found}");
        }
        assert!(needs_a_peer(&c, asked), "node {asked} answered by itself");
    }
    c.assert_running();
}
