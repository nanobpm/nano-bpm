//! A loaded single node with history grows to three voters (#4337, ADR 0076),
//! with real server processes:
//!
//! 1. it grows under load, every node then finds the whole history, and the
//!    cluster keeps working when the first node is lost;
//! 2. each node in turn is killed before and after every step of the change, and
//!    no acknowledged work is lost;
//! 3. a cancelled grow leaves the first node working, and can be started again;
//! 4. the three nodes can share the history archive directory of the first one;
//! 5. settings that a cluster refuses leave the single node as it was.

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
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nano_server_raft::layout_group::{DEBUG_PARK_STEP_ENV, DEBUG_STEP_PARKED_LINE};
use nano_server_runtime::layout_change::GrowStep;
use nano_server_storage::handover::lock_archive;
use raft_cluster::{Cluster, request, service_task_bpmn, wait_for};
use serde_json::{Value, json};
use server_guard::ServerGuard;

const LIMIT: Duration = Duration::from_secs(120);
/// Finished before the grow: more than a new member could take from the log.
const HISTORY: usize = 60;

/// The work the server acknowledged.
#[derive(Default)]
struct Expected {
    created: BTreeSet<u64>,
    finished: BTreeSet<u64>,
    /// A completion without an answer: done or not.
    unsure: BTreeSet<u64>,
}

struct Grow {
    c: Cluster,
    /// See [`DEBUG_PARK_STEP_ENV`].
    park: PathBuf,
    e: Expected,
}

fn key_of(v: &Value) -> u64 {
    v.as_str().unwrap().parse().unwrap()
}

fn post(port: u16, path: &str, body: &Value) -> Option<(u16, Value)> {
    let (status, body) = request(port, "POST", path, Some(&body.to_string()))?;
    Some((status, serde_json::from_str(&body).unwrap_or(Value::Null)))
}

/// One create and one completion through `port`, if it takes them now.
fn work_once(port: u16, e: &mut Expected, finish: bool) -> bool {
    let create = json!({"processDefinitionId": "demo"});
    let Some((200, made)) = post(port, "/v2/process-instances", &create) else {
        return false;
    };
    e.created.insert(key_of(&made["processInstanceKey"]));
    if !finish {
        return true;
    }
    let ask = json!({
        "type": "demo-work", "worker": "e2e", "timeout": 5000,
        "maxJobsToActivate": 1, "requestTimeout": -1,
    });
    let Some((200, answer)) = post(port, "/v2/jobs/activation", &ask) else {
        return true;
    };
    for job in answer["jobs"].as_array().into_iter().flatten() {
        let path = format!("/v2/jobs/{}/completion", job["jobKey"].as_str().unwrap());
        let key = key_of(&job["processInstanceKey"]);
        if matches!(
            post(port, &path, &json!({"variables": {"answer": 42}})),
            Some((204, _))
        ) {
            e.unsure.remove(&key);
            e.finished.insert(key);
        } else {
            e.unsure.insert(key);
        }
    }
    true
}

fn status(c: &Cluster, id: usize) -> Option<Value> {
    let (200, body) = request(c.port(id), "GET", "/debug/layout", None)? else {
        return None;
    };
    serde_json::from_str(&body).ok()
}

/// Whether member `id` knows that no change is in progress, and partition 0 has
/// these voters.
fn is_settled(c: &Cluster, id: usize, voters: &Value) -> bool {
    status(c, id).is_some_and(|s| {
        s["layout"]["version"].as_u64() > Some(1)
            && s["layout"]["change"].is_null()
            && s["layout"]["partitions"][0]["voters"] == *voters
    })
}

/// Starts the first node as the single node it was before the grow.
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

impl Grow {
    /// A stopped single node with history and running instances, and the settings
    /// that let it grow.
    fn single_node_with_history() -> Self {
        Self::with_partitions(1)
    }

    fn with_partitions(partitions: u64) -> Self {
        Self::with_env(partitions, &[])
    }

    /// `env` is for the single node and for all members after it.
    fn with_env(partitions: u64, env: &[(&str, String)]) -> Self {
        let mut c = Cluster::new::<3>(partitions, env);
        start_single(&mut c);
        c.deploy(0, "demo", &service_task_bpmn("demo"));
        let mut e = Expected::default();
        for i in 0..HISTORY {
            assert!(
                work_once(c.port(0), &mut e, i % 3 != 0),
                "the single node works"
            );
        }
        assert!(!e.finished.is_empty() && e.finished.len() < e.created.len());
        c.stop(0);
        let park = c.members[0].data.parent().unwrap().join("park");
        c.set_env("NANOBPMN_GROW", "1");
        c.set_env("NANOBPMN_READ_MODEL_REPLICAS", "voters");
        c.set_env(DEBUG_PARK_STEP_ENV, park.to_str().unwrap());
        Self { c, park, e }
    }

    fn start_all(&mut self) {
        for id in 0..3 {
            self.c.start(id);
        }
    }

    fn wait_grown(&self, what: &str) {
        for id in 0..3 {
            wait_for(
                &format!("{what}: node {id} is in the grown cluster"),
                LIMIT,
                || {
                    self.c.assert_running();
                    is_settled(&self.c, id, &json!([0, 1, 2]))
                },
            );
        }
    }

    /// Writes until `n` creates through node `id` went through.
    fn work(&mut self, id: usize, n: usize, what: &str) {
        let port = self.c.port(id);
        for _ in 0..n {
            wait_for(&format!("{what}: work through node {id}"), LIMIT, || {
                work_once(port, &mut self.e, true)
            });
        }
    }

    /// Node `id` finds all acknowledged work by search and by key, with the state
    /// it had, and answers a finished instance's variables.
    fn assert_found(&self, id: usize, what: &str) {
        let port = self.c.port(id);
        let until = Instant::now() + LIMIT;
        let ask = |path: &str, body: &Value| loop {
            match post(port, path, body) {
                Some((200, answer)) => return answer["items"].as_array().unwrap().clone(),
                other => assert!(
                    Instant::now() < until,
                    "{what}: node {id} refuses {path}: {other:?}"
                ),
            }
            std::thread::sleep(Duration::from_millis(200));
        };
        let search = |state: &str| -> BTreeSet<u64> {
            let body = json!({"filter": {"state": state}, "page": {"limit": 10_000}});
            ask("/v2/process-instances/search", &body)
                .iter()
                .map(|r| key_of(&r["processInstanceKey"]))
                .collect()
        };
        let e = &self.e;
        let (active, completed) = (search("ACTIVE"), search("COMPLETED"));
        let lost: Vec<_> = e.finished.difference(&completed).collect();
        assert!(lost.is_empty(), "{what}: node {id} lost finished {lost:?}");
        let lost: Vec<_> = e
            .created
            .iter()
            .filter(|k| !active.contains(k) && !completed.contains(k))
            .collect();
        assert!(lost.is_empty(), "{what}: node {id} lost {lost:?}");
        let undone: Vec<_> = completed
            .iter()
            .filter(|k| e.created.contains(k) && !e.finished.contains(k) && !e.unsure.contains(k))
            .collect();
        assert!(undone.is_empty(), "{what}: node {id} finished {undone:?}");
        let oldest = e.finished.first().unwrap();
        let body = json!({"filter": {"processInstanceKey": oldest.to_string(), "name": "answer"}});
        assert_eq!(
            ask("/v2/variables/search", &body).len(),
            1,
            "{what}: node {id}"
        );
    }

    /// [`assert_found`](Self::assert_found) for a node that may run with `owner`:
    /// its searches do not wait for the newest work, so this does.
    fn wait_found(&self, id: usize, what: &str) {
        let body = json!({"filter": {"state": "COMPLETED"}, "page": {"limit": 10_000}});
        wait_for(
            &format!("{what}: node {id} to find the newest work"),
            LIMIT,
            || {
                let answer = post(self.c.port(id), "/v2/process-instances/search", &body);
                let Some((200, answer)) = answer else {
                    return false;
                };
                let rows = answer["items"].as_array().unwrap().iter();
                let found: BTreeSet<_> = rows.map(|r| key_of(&r["processInstanceKey"])).collect();
                self.e.finished.is_subset(&found)
            },
        );
        self.assert_found(id, what);
    }

    /// All nodes answer every search from their own store, with the same rows.
    fn assert_identical(&self, what: &str) {
        for id in 0..3 {
            wait_for(&format!("{what}: the store of node {id}"), LIMIT, || {
                request(self.c.port(id), "GET", "/metrics", None).is_some_and(|(_, body)| {
                    body.lines().any(|l| {
                        l.starts_with("nanobpm_read_model_voter_current{") && l.ends_with(" 1")
                    })
                })
            });
        }
        for kind in [
            "process-instances",
            "element-instances",
            "variables",
            "jobs",
            "process-definitions",
        ] {
            let rows = |id: usize| -> BTreeSet<String> {
                let body = json!({"page": {"limit": 10_000}});
                let (code, answer) =
                    post(self.c.port(id), &format!("/v2/{kind}/search"), &body).unwrap();
                assert_eq!(code, 200, "{what}: {kind} on node {id}");
                let items = answer["items"].as_array().unwrap();
                items.iter().map(Value::to_string).collect()
            };
            let first = rows(0);
            assert!(!first.is_empty(), "{what}: no {kind}");
            for id in 1..3 {
                let other = rows(id);
                let diff: Vec<_> = first.symmetric_difference(&other).take(4).collect();
                assert!(
                    diff.is_empty(),
                    "{what}: {kind} of node {id} differ: {diff:#?}"
                );
            }
        }
    }

    fn times_parked(&self, at: &str) -> usize {
        let line = format!("{DEBUG_STEP_PARKED_LINE}{at}");
        self.c
            .members
            .iter()
            .filter_map(|m| std::fs::read_to_string(m.log_path()).ok())
            .map(|log| log.matches(&line).count())
            .sum()
    }

    fn wait_parked(&self, at: &str, before: usize) {
        wait_for(&format!("the change to reach {at}"), LIMIT, || {
            self.c.assert_running();
            self.times_parked(at) > before
        });
    }
}

#[test]
fn a_loaded_single_node_grows_and_then_survives_the_loss_of_its_first_node() {
    let mut g = Grow::single_node_with_history();
    g.start_all();
    // Under load all the time, through the node that has the data.
    let port = g.c.port(0);
    let done = AtomicBool::new(false);
    let mut e = std::mem::take(&mut g.e);
    let before = e.created.len();
    std::thread::scope(|s| {
        let busy = s.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                if !work_once(port, &mut e, true) {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        });
        // Also ends the load when the wait fails.
        let grown = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            g.wait_grown("under load");
        }));
        done.store(true, Ordering::Relaxed);
        busy.join().unwrap();
        grown.unwrap_or_else(|e| std::panic::resume_unwind(e));
    });
    g.e = e;
    assert!(
        g.e.created.len() > before,
        "the node took work while it grew"
    );
    for id in 0..3 {
        g.assert_found(id, "after the grow");
    }
    g.assert_identical("after the grow");

    g.c.stop(0);
    for id in [1, 2] {
        g.work(id, 5, "without the first node");
        g.assert_found(id, "without the first node");
    }
    // The first node comes back as one voter of three.
    g.c.start(0);
    g.c.wait_converged("the first node to return");
    g.work(0, 5, "with the first node back");
    for id in 0..3 {
        g.assert_found(id, "with the first node back");
    }
    g.assert_identical("with the first node back");
}

/// Kills `victim` before every step and between its effect and its record.
fn kill_at_every_step(victim: usize) {
    let mut steps: Vec<GrowStep> = Vec::new();
    steps.extend([0, 1].map(|member| GrowStep::FollowLayout { member }));
    steps.push(GrowStep::VoteLayout);
    steps.extend([0, 1].map(|member| GrowStep::Follow {
        partition: 0,
        member,
    }));
    steps.push(GrowStep::Vote { partition: 0 });
    steps.extend([0, 1].map(|member| GrowStep::Project {
        partition: 0,
        member,
    }));
    steps.push(GrowStep::Close);
    let points: Vec<(GrowStep, String)> = steps
        .iter()
        .flat_map(|step| {
            ["start", "finish"].map(|point| {
                (
                    *step,
                    format!("{point} {}", serde_json::to_string(step).unwrap()),
                )
            })
        })
        .collect();

    let mut g = Grow::single_node_with_history();
    std::fs::write(&g.park, &points[0].1).unwrap();
    g.start_all();
    let mut votes = false;
    for (i, (step, at)) in points.iter().enumerate() {
        g.wait_parked(at, 0);
        let what = format!("node {victim} killed at {at}");
        eprintln!("{what}");
        votes |= matches!(step, GrowStep::Vote { .. }) && at.starts_with("finish");
        let writer = usize::from(votes && victim == 0);
        if victim != 0 || votes {
            // Before the vote only the first node has the partition. After it, any
            // two of the three go on.
            g.work(0, 1, &what);
            g.c.stop(victim);
            g.work(writer, 2, &what);
        } else {
            g.work(0, 2, &what);
            g.c.stop(0);
        }
        let next = points.get(i + 1).map_or("", |(_, at)| at);
        std::fs::write(&g.park, next).unwrap();
        g.c.start(victim);
        g.work(writer, 1, &format!("{what}, and back"));
        g.assert_found(writer, &what);
    }
    g.wait_grown(&format!("after every kill of node {victim}"));
    g.c.wait_caught_up("after every kill");
    for id in 0..3 {
        g.assert_found(id, "after every kill");
    }
    g.assert_identical("after every kill");
    g.c.stop(0);
    for id in [1, 2] {
        g.work(id, 2, "without the first node");
        g.assert_found(id, "without the first node");
    }
}

#[test]
fn no_acknowledged_work_is_lost_when_the_first_node_is_killed_at_any_step() {
    kill_at_every_step(0);
}

#[test]
fn no_acknowledged_work_is_lost_when_the_second_node_is_killed_at_any_step() {
    kill_at_every_step(1);
}

#[test]
fn no_acknowledged_work_is_lost_when_the_third_node_is_killed_at_any_step() {
    kill_at_every_step(2);
}

/// Growing moves no partition: all stay with the first node, whatever the list of
/// nodes alone would give, and all three nodes vote in each.
#[test]
fn every_partition_of_a_grown_node_gets_three_voters_and_keeps_its_leader() {
    let mut g = Grow::with_partitions(3);
    g.start_all();
    g.wait_grown("with three partitions");
    for id in 0..3 {
        for p in status(&g.c, id).unwrap()["layout"]["partitions"]
            .as_array()
            .unwrap()
        {
            assert_eq!(p["voters"], json!([0, 1, 2]), "{p}");
            assert_eq!(p["projectors"], json!([0, 1, 2]), "{p}");
            assert_eq!(p["preferredLeader"], 0, "{p}");
        }
    }
    assert_eq!(g.c.wait_converged("three partitions"), [0, 0, 0]);
    g.work(1, 9, "with three partitions");
    for id in 0..3 {
        g.assert_found(id, "with three partitions");
    }
    g.assert_identical("with three partitions");
    g.c.stop(0);
    for id in [1, 2] {
        g.work(id, 9, "without the first node");
        g.assert_found(id, "without the first node");
    }
    g.c.start(0);
    g.c.wait_converged("the first node to return");
    for id in 0..3 {
        g.assert_found(id, "with the first node back");
    }
}

/// Documents are not copied, so a node with a directory of its own is not added,
/// not even when that is a copy of the directory of the first node.
#[test]
fn a_node_grows_only_with_a_shared_document_directory() {
    let mut g = Grow::single_node_with_history();
    let root = g.park.parent().unwrap().to_path_buf();
    let dirs = ["shared", "other"].map(|d| root.join(d));
    for d in &dirs {
        std::fs::create_dir_all(d).unwrap();
    }
    g.c.set_env("NANOBPM_DOCUMENT_STORE", "local");
    g.c.set_env("NANOBPM_DOCUMENT_STORE_PATH", dirs[0].to_str().unwrap());
    g.c.start(0);
    g.c.start(1);
    let files = || std::fs::read_dir(&dirs[0]).unwrap().map(|e| e.unwrap());
    wait_for("a mark in the document directory", LIMIT, || {
        files().any(|e| e.file_name().to_string_lossy().starts_with(".nano-mark-"))
    });
    for file in files() {
        std::fs::copy(file.path(), dirs[1].join(file.file_name())).unwrap();
    }
    g.c.set_env("NANOBPM_DOCUMENT_STORE_PATH", dirs[1].to_str().unwrap());
    g.c.start(2);
    wait_for("the reason to be reported", LIMIT, || {
        status(&g.c, 0).is_some_and(|s| s.to_string().contains("document directory"))
    });
    g.work(0, 2, "while it waits");
    g.c.stop(2);
    g.c.set_env("NANOBPM_DOCUMENT_STORE_PATH", dirs[0].to_str().unwrap());
    g.c.start(2);
    g.wait_grown("with the shared directory");
}

/// A single node holds its history archive directory alone, a member shares it.
/// So the first node of a growing cluster must share it from its first start, or
/// the new members refuse to start.
fn grow_with_one_history_archive_directory(replicas: &str) {
    let root = tempfile::tempdir().unwrap();
    let archive = root.path().join("archive");
    let dir = archive.to_str().unwrap().to_string();
    let mut g = Grow::with_env(1, &[("NANOBPMN_HISTORY_ARCHIVE_DIR", dir)]);
    let is_held = |alone: bool, what: &str| match lock_archive(&archive, alone) {
        Ok(_) => false,
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => true,
        Err(e) => panic!("{what}: {e}"),
    };

    start_single(&mut g.c);
    g.work(0, 1, "as a single node");
    assert!(is_held(false, "single"), "the single node holds it alone");
    g.c.stop(0);

    g.c.set_env("NANOBPMN_READ_MODEL_REPLICAS", replicas);
    // An instance search reads the store of the asked node, and with `owner` only
    // the first node has one for the partition.
    let mut complete = 0..1;
    if replicas == "voters" {
        // Voters that delete history refuse to start.
        g.c.set_env("NANOBPMN_HISTORY_RETENTION", "off");
        complete = 0..3;
    }
    g.start_all();
    g.wait_grown("with one archive directory");
    assert!(is_held(true, "grown"), "the members hold the archive");
    assert!(!is_held(false, "grown"), "the members share the archive");
    for id in 0..3 {
        g.work(id, 2, "with one archive directory");
    }
    for id in complete.clone() {
        g.wait_found(id, "with one archive directory");
    }

    // Each member can also start again while the others hold the archive.
    for id in 0..3 {
        g.c.stop(id);
        g.c.start(id);
        g.c.wait_caught_up("a member to return to the shared archive");
    }
    for id in 0..3 {
        g.work(id, 2, "after every member started again");
    }
    for id in complete {
        g.wait_found(id, "after every member started again");
    }
}

#[test]
fn a_node_grows_to_voters_with_one_history_archive_directory() {
    grow_with_one_history_archive_directory("voters");
}

#[test]
fn a_node_that_archives_grows_with_one_history_archive_directory() {
    grow_with_one_history_archive_directory("owner");
}

/// Member `id`, started with `changes`, refuses to start and says `reason`.
fn assert_refuses(g: &mut Grow, id: usize, changes: &[(&str, &str)], reason: &str) {
    let mut cmd = g.c.command(id);
    cmd.envs(changes.iter().copied());
    let log = g.c.members[id].log_path();
    let before = std::fs::read_to_string(&log).unwrap_or_default().len();
    let guard = ServerGuard::new(cmd.spawn().unwrap());
    let what = format!("node {id} with {changes:?} to refuse");
    wait_for(&what, LIMIT, || guard.exited().is_some());
    assert_eq!(guard.exited().unwrap().code(), Some(2), "{what}");
    let log = std::fs::read_to_string(&log).unwrap();
    let said = &log[before..];
    assert!(said.contains(reason), "{what}: {said}");
}

/// The first two members, each started with its `changes`, refuse to start and say
/// `reason`. The first is still a single node after it, and the second has not joined.
fn assert_refused_start_changes_nothing(g: &mut Grow, changes: [&[(&str, &str)]; 2], reason: &str) {
    for (id, changes) in changes.into_iter().enumerate() {
        assert_refuses(g, id, changes, reason);
    }
    let joined = g.c.members[1].data.join("node-identity.json");
    assert!(!joined.exists(), "{changes:?}");
    start_single(&mut g.c);
    g.work(0, 1, &format!("alone, after {changes:?}"));
    g.c.stop(0);
}

/// A start that is refused for its settings has changed nothing: the node still
/// starts as the single node it was. Without Raft a partition that is to grow
/// would have no leader, and one that has grown would take writes alone.
#[test]
fn settings_that_a_cluster_refuses_leave_the_single_node_as_it_was() {
    let mut g = Grow::single_node_with_history();
    let owner = ("NANOBPMN_READ_MODEL_REPLICAS", "owner");
    let no_raft = "NANOBPMN_GROW needs NANOBPMN_RAFT=1";
    let cases: [(&[(&str, &str)], &str); 13] = [
        (&[owner, ("NANOBPMN_RAFT", "")], no_raft),
        (&[owner, ("NANOBPMN_RAFT", "off")], no_raft),
        (
            &[("NANOBPMN_JOURNAL_SEGMENTED", "0")],
            "the journal is unsegmented",
        ),
        (
            &[("NANOBPMN_HISTORY_RETENTION", "drop")],
            "history retention to be off",
        ),
        (
            &[("NANOBPMN_CLUSTER_SECRET", "")],
            "NANOBPMN_CLUSTER_SECRET",
        ),
        (
            &[("NANOBPMN_INTERNAL_ADDR", "127.0.0.1:1")],
            "NANOBPMN_INTERNAL_ADDR",
        ),
        (&[("NANOBPMN_STANDBY_SOURCE", "1")], "is for a single node"),
        (&[("NANOBPM_LISTEN", "everywhere")], "everywhere"),
        (&[("NANOBPM_API_TOKEN", "short")], "NANOBPM_API_TOKEN"),
        (
            &[("NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT", "perhaps")],
            "NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT",
        ),
        (
            &[("NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT_STRICT", "1")],
            "NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT_STRICT",
        ),
        (
            &[("NANOBPMN_HISTORY_MAX_AGE", "30d")],
            "NANOBPMN_HISTORY_MAX_AGE needs separate history files",
        ),
        (
            &[
                owner,
                ("NANOBPMN_HISTORY_SPLIT", "1"),
                ("NANOBPMN_READ_EXPORTER", "remote"),
            ],
            "NANOBPMN_HISTORY_SPLIT needs the local read model",
        ),
    ];
    for (changes, reason) in cases {
        assert_refused_start_changes_nothing(&mut g, [changes, changes], reason);
    }
    // The port on which the other members dial this one.
    let internal = [0, 1].map(|id| (g.c.port(id) + 1000).to_string());
    let taken = internal.each_ref().map(|port| [("PORT", port.as_str())]);
    let reason = "is also the address of the internal cluster listener";
    assert_refused_start_changes_nothing(&mut g, [&taken[0], &taken[1]], reason);
    g.start_all();
    g.wait_grown("after the refused starts");
    for id in 0..3 {
        g.assert_found(id, "after the refused starts");
    }

    for id in 0..3 {
        g.c.stop(id);
    }
    // Also without the setting, which the docs say can go.
    for grow in ["1", "0"] {
        let changes = [owner, ("NANOBPMN_RAFT", "off"), ("NANOBPMN_GROW", grow)];
        for id in 0..3 {
            assert_refuses(&mut g, id, &changes, "needs NANOBPMN_RAFT=1");
        }
    }
}

#[test]
fn a_cancelled_grow_leaves_one_voter_and_can_start_again() {
    let mut g = Grow::single_node_with_history();
    let vote = serde_json::to_string(&GrowStep::Vote { partition: 0 }).unwrap();
    let at = format!("start {vote}");
    std::fs::write(&g.park, &at).unwrap();
    g.start_all();
    g.wait_parked(&at, 0);
    let ask = |g: &Grow, what: &str| {
        wait_for(&format!("the {what} request"), LIMIT, || {
            (0..3).any(|id| {
                let path = format!("/debug/layout/{what}");
                request(g.c.port(id), "POST", &path, None).is_some_and(|(code, _)| code == 202)
            })
        });
    };
    ask(&g, "cancel");
    std::fs::write(&g.park, "").unwrap();
    wait_for("the cancelled change to close", LIMIT, || {
        is_settled(&g.c, 0, &json!([0]))
    });
    g.c.stop(1);
    g.c.stop(2);
    g.work(0, 3, "after the cancel, alone");
    g.assert_found(0, "after the cancel");
    g.c.start(1);
    g.c.start(2);
    ask(&g, "grow");
    g.wait_grown("after the second try");
    for id in 0..3 {
        g.assert_found(id, "after the second try");
    }
    g.assert_identical("after the second try");
}

/// Starts member `id` without a data directory, so it runs in memory.
fn start_in_memory(c: &mut Cluster, id: usize) {
    let mut cmd = c.command(id);
    cmd.env_remove("NANOBPMN_DATA_DIR")
        .env_remove("NANOBPMN_JOURNAL")
        .env("NANOBPMN_READ_MODEL_REPLICAS", "owner");
    c.members[id].guard = Some(ServerGuard::new(cmd.spawn().unwrap()));
}

/// M3: a member of a grown cluster that comes back in memory, without
/// `NANOBPMN_GROW`, does not help a member that missed writes to a majority.
#[test]
fn a_member_that_comes_back_in_memory_has_no_vote() {
    let mut g = Grow::single_node_with_history();
    g.start_all();
    g.wait_grown("before the outage");
    g.c.set_env("NANOBPMN_GROW", "0");
    g.c.stop(2);
    g.work(0, 5, "without node 2");
    g.c.stop(0);
    g.c.stop(1);

    start_in_memory(&mut g.c, 1);
    g.c.start(2);
    let told = "this member has no data directory";
    let mut quiet_since = None;
    let until = Instant::now() + LIMIT;
    // Several election timeouts after it knows.
    while quiet_since.is_none_or(|t: Instant| t.elapsed() < Duration::from_secs(10)) {
        g.c.assert_running();
        for id in [1, 2] {
            let leader = g.c.leaders(id).map(|l| l[0]);
            assert!(!matches!(leader, Some(1 | 2)), "node {id} has {leader:?}");
        }
        let log = std::fs::read_to_string(g.c.members[1].log_path()).unwrap();
        if quiet_since.is_none() && log.contains(told) {
            quiet_since = Some(Instant::now());
        }
        assert!(Instant::now() < until, "node 1 did not learn of the growth");
        std::thread::sleep(Duration::from_millis(100));
    }

    g.c.start(0);
    for id in [0, 2] {
        g.work(id, 2, "with the first node back");
        g.assert_found(id, "with the first node back");
    }
}

/// A cluster that runs in memory from the start did not grow, and works.
#[test]
fn a_cluster_in_memory_still_elects_leaders() {
    let mut c = Cluster::new::<3>(3, &[]);
    for id in 0..3 {
        start_in_memory(&mut c, id);
    }
    c.wait_converged("the cluster in memory");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    let mut e = Expected::default();
    wait_for("work in memory", LIMIT, || {
        work_once(c.port(1), &mut e, true)
    });
}
