//! One partition with three voters (#4716, ADR 0076 slice 1).
//!
//! Real binaries, three members, one partition, RF=3, `quorum` replication.
//! Only node 0 is the preferred leader of a partition. Nodes 1 and 2 are the
//! preferred leader of none: they start anyway, follow the partition, vote and
//! can lead it. The cluster survives the loss of its leader, whichever node
//! that is, and restarts in any order.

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

use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use raft_cluster::{Cluster, request, request_within, service_task_bpmn, wait_for};

const NODES: usize = 3;

fn started() -> Cluster {
    started_with(&[])
}

fn started_with(extra: &[(&str, String)]) -> Cluster {
    let mut env = vec![("NANOBPMN_REPLICATION", "quorum".to_string())];
    env.extend(extra.iter().cloned());
    let mut c = Cluster::new::<NODES>(1, &env);
    for id in 0..NODES {
        c.start(id);
    }
    c.wait_converged("the fresh cluster to elect a leader");
    c.assert_running();
    c
}

/// Creates one acknowledged instance through every running member.
fn create_via_each(c: &Cluster, process: &str) -> Vec<u64> {
    c.running()
        .into_iter()
        .map(|via| {
            let deadline = Instant::now() + Duration::from_secs(90);
            loop {
                match c.try_create(via, process) {
                    Ok(key) => break key,
                    Err(e) => assert!(
                        Instant::now() < deadline,
                        "no create through node {via}: {e}"
                    ),
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        })
        .collect()
}

/// Sends `body` to every running member until each answers 200 with something
/// `want` accepts.
fn wait_answer(
    c: &Cluster,
    method: &str,
    path: &str,
    body: Option<&str>,
    want: impl Fn(&str) -> bool,
) {
    for id in c.running() {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let last = request(c.port(id), method, path, body);
            if matches!(&last, Some((200, b)) if want(b)) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {id} answers {method} {path} with {last:?}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// Every running member holds every instance itself, reads it by key and finds
/// every process in `processes` by search. (An instance search answers from the
/// member's own read model, which by default only the preferred leader has.)
fn wait_seen(c: &Cluster, what: &str, keys: &[u64], processes: &[&str]) {
    for id in c.running() {
        wait_for(
            &format!("{what}: node {id} to hold {keys:?}"),
            Duration::from_secs(60),
            || {
                c.held_instances(id, keys)
                    .is_some_and(|held| keys.iter().all(|k| held.contains(k)))
            },
        );
    }
    for key in keys {
        wait_answer(
            c,
            "GET",
            &format!("/v2/process-instances/{key}"),
            None,
            |b| b.contains("ACTIVE"),
        );
    }
    for process in processes {
        let filter = format!(r#"{{"filter":{{"processDefinitionId":"{process}"}}}}"#);
        wait_answer(
            c,
            "POST",
            "/v2/process-definitions/search",
            Some(&filter),
            |b| {
                serde_json::from_str::<serde_json::Value>(b)
                    .is_ok_and(|v| v["items"].as_array().is_some_and(|i| i.len() == 1))
            },
        );
    }
}

/// Activates and completes one job of `process` through node `via`.
fn work_one(c: &Cluster, via: usize, process: &str) -> u64 {
    let activate = format!(
        r#"{{"type":"{process}-work","worker":"e2e","timeout":60000,"maxJobsToActivate":1}}"#
    );
    let mut job = None;
    wait_for(
        &format!("a {process} job through node {via}"),
        Duration::from_secs(60),
        || {
            job = request(c.port(via), "POST", "/v2/jobs/activation", Some(&activate))
                .filter(|(status, _)| *status == 200)
                .and_then(|(_, b)| serde_json::from_str::<serde_json::Value>(&b).ok())
                .and_then(|v| {
                    let job = v["jobs"].get(0)?;
                    let key = |k: &str| job[k].as_str()?.parse::<u64>().ok();
                    Some((key("jobKey")?, key("processInstanceKey")?))
                });
            job.is_some()
        },
    );
    let (job, instance) = job.unwrap();
    wait_for(
        &format!("job {job} to complete through node {via}"),
        Duration::from_secs(60),
        || {
            let path = format!("/v2/jobs/{job}/completion");
            matches!(
                request(c.port(via), "POST", &path, Some("{}")),
                Some((204, _))
            )
        },
    );
    instance
}

fn leader(c: &Cluster, what: &str) -> usize {
    usize::try_from(c.wait_converged(what)[0]).unwrap()
}

#[test]
fn one_partition_survives_the_loss_of_each_leader() {
    let mut c = started();
    // Through a member that is no preferred leader.
    c.deploy(1, "demo", &service_task_bpmn("demo"));
    let mut keys = create_via_each(&c, "demo");
    wait_seen(&c, "fresh", &keys, &["demo"]);

    // The first leader goes: a member that prefers no partition takes over.
    let first = leader(&c, "the leader before the loss");
    c.stop(first);
    let second = leader(&c, "the other two to elect a leader");
    assert_ne!(second, first);
    keys.extend(create_via_each(&c, "demo"));
    let other = (0..NODES).find(|n| ![first, second].contains(n)).unwrap();
    c.deploy(other, "later", &service_task_bpmn("later"));
    keys.extend(create_via_each(&c, "later"));
    wait_seen(&c, "without the first leader", &keys, &["demo", "later"]);
    for via in [second, other] {
        let done = work_one(&c, via, "demo");
        keys.retain(|&k| k != done);
    }

    // The lost member returns and copies what it missed.
    c.start(first);
    c.wait_converged("the lost member to follow");
    wait_seen(&c, "after the return", &keys, &["demo", "later"]);

    // Then the next leader goes, whichever member it is by now.
    let next = leader(&c, "the leader before the second loss");
    c.stop(next);
    assert_ne!(leader(&c, "a third election"), next);
    keys.extend(create_via_each(&c, "demo"));
    wait_seen(&c, "without the second leader", &keys, &["demo", "later"]);
    c.assert_running();
}

/// With `NANOBPMN_READ_MODEL_REPLICAS=voters` (#4603) a voter that is the
/// preferred leader of nothing has no owned store at all. It still answers
/// searches completely, also once the only preferred leader is gone.
#[test]
fn a_voter_that_owns_nothing_keeps_a_complete_read_model() {
    let mut c = started_with(&[("NANOBPMN_READ_MODEL_REPLICAS", "voters".to_string())]);
    c.deploy(0, "kept", &service_task_bpmn("kept"));
    for id in c.running() {
        wait_for(
            &format!("node {id} to complete its store"),
            Duration::from_secs(120),
            || {
                request(c.port(id), "GET", "/metrics", None).is_some_and(|(_, body)| {
                    body.lines().any(|l| {
                        l.starts_with("nanobpm_read_model_voter_current{") && l.ends_with(" 1")
                    })
                })
            },
        );
    }
    let mut created = create_via_each(&c, "kept");
    let ended = work_one(&c, 1, "kept");
    let assert_found = |c: &Cluster, created: &[u64]| {
        let holds = |body: &str, keys: &[u64]| {
            // The first successful answer must be complete.
            for key in keys {
                assert!(body.contains(&format!("\"{key}\"")), "no {key} in {body}");
            }
            true
        };
        let search = "/v2/process-instances/search";
        wait_answer(c, "POST", search, Some("{}"), |b| holds(b, created));
        let filter = r#"{"filter":{"state":"COMPLETED"}}"#;
        wait_answer(c, "POST", search, Some(filter), |b| holds(b, &[ended]));
        let key = created[0];
        let definition = {
            let path = format!("/v2/process-instances/{key}");
            let (_, body) = request(c.port(1), "GET", &path, None).expect("an answer");
            let row: serde_json::Value = serde_json::from_str(&body).unwrap();
            row["processDefinitionKey"].as_str().unwrap().to_string()
        };
        // The statistics count in the voter stores, not through the owner.
        let path = format!("/v2/process-definitions/{definition}/statistics/element-instances");
        let active = created.len() - 1;
        wait_answer(c, "POST", &path, Some("{}"), |b| {
            let stats: serde_json::Value = serde_json::from_str(b).unwrap();
            let work = stats["items"]
                .as_array()
                .and_then(|i| i.iter().find(|e| e["elementId"] == "work").cloned());
            assert_eq!(work.expect("the task")["active"], active, "{b}");
            true
        });
    };
    assert_found(&c, &created);
    c.stop(0);
    c.wait_converged("a voter that owns nothing to lead");
    assert_found(&c, &created);
    created.extend(create_via_each(&c, "kept"));
    assert_found(&c, &created);
    c.assert_running();
}

#[test]
fn one_partition_restarts_in_any_order() {
    let mut c = started();
    c.deploy(2, "demo", &service_task_bpmn("demo"));
    let mut keys = create_via_each(&c, "demo");
    wait_seen(&c, "fresh", &keys, &["demo"]);

    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        for id in 0..NODES {
            c.stop(id);
        }
        // Two members are a majority: they elect a leader and take writes
        // before the third is back.
        c.start(order[0]);
        c.start(order[1]);
        c.wait_converged(&format!("the first two of {order:?} to elect a leader"));
        keys.extend(create_via_each(&c, "demo"));
        c.start(order[2]);
        c.wait_converged(&format!("all of {order:?} to agree on a leader"));
        c.assert_running();
        wait_seen(&c, &format!("after {order:?}"), &keys, &["demo"]);
    }
}

/// `none start -> end`, with DI: an instance completes in the create itself.
fn auto_bpmn(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="190" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// An awaited create of `process` with two variables, one of them fetched,
/// repeated while no leader takes it.
fn create_awaited(port: u16, process: &str) -> serde_json::Value {
    let body = format!(
        r#"{{"processDefinitionId":"{process}","awaitCompletion":true,"requestTimeout":30000,"variables":{{"x":7,"y":"no"}},"fetchVariables":["x"]}}"#
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (status, body) = request_within(
            Duration::from_secs(60),
            port,
            "POST",
            "/v2/process-instances",
            Some(&body),
        )
        .expect("an answer to the awaited create");
        if status == 200 {
            return serde_json::from_str(&body).unwrap();
        }
        // An awaited create is forwarded once, so it is refused while the
        // leadership moves. Nothing was created: the caller repeats it.
        assert_eq!(status, 503, "{body}");
        assert!(Instant::now() < deadline, "still refused: {body}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn an_awaited_create_completes_without_the_preferred_leader() {
    let mut c = started();
    c.deploy(0, "auto", &auto_bpmn("auto"));
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    c.stop(0);
    leader(&c, "the survivors to elect a leader");
    // The new leader serves creates once it is ready for them.
    create_via_each(&c, "auto");

    for via in [1, 2] {
        // Ends inside the create, before anyone can wait for it.
        let done = create_awaited(c.port(via), "auto");
        assert_eq!(done["processCompleted"], true, "through node {via}: {done}");
        assert_eq!(done["variables"], serde_json::json!({"x": 7}));

        // Ends later, when its job is completed.
        let port = c.port(via);
        let waiting = std::thread::spawn(move || create_awaited(port, "demo"));
        work_one(&c, via, "demo");
        let done = waiting.join().unwrap();
        assert_eq!(done["processCompleted"], true, "through node {via}: {done}");
        assert_eq!(done["variables"], serde_json::json!({"x": 7}));
    }
}

/// More ends than a member without a shard keeps once they are projected.
const FORGETTING: usize = 600;

/// Asks for the end of `key` with `AwaitInstance` over a fresh stream, as a
/// client does after a reconnect.
fn await_instance(port: u16, key: &str) -> serde_json::Value {
    await_instance_within(port, key, 30_000)
}

fn await_instance_within(port: u16, key: &str, timeout_ms: u64) -> serde_json::Value {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let answer = async {
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/falcon"))
            .await
            .expect("connect");
        let ask = serde_json::json!({
            "type": "awaitInstance",
            "corr": 7,
            "processInstanceKey": key,
            "fetchVariables": ["x"],
            "requestTimeout": timeout_ms,
        });
        ws.send(tokio_tungstenite::tungstenite::Message::text(
            ask.to_string(),
        ))
        .await
        .unwrap();
        loop {
            let frame = ws.next().await.expect("open stream").expect("ws frame");
            let Ok(text) = frame.to_text() else { continue };
            let Ok(frame) = serde_json::from_str::<serde_json::Value>(text) else {
                continue;
            };
            if frame["corr"] == 7 {
                return frame;
            }
        }
    };
    runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(60), answer).await })
        .expect("an answer to awaitInstance")
}

/// Completes one awaited instance through node 1, then enough others to push
/// its end out of memory.
fn complete_and_forget(c: &Cluster) -> String {
    let done = create_awaited(c.port(1), "auto");
    assert_eq!(done["processCompleted"], true, "{done}");
    complete_many(c);
    done["processInstanceKey"].as_str().unwrap().to_string()
}

/// Completes enough instances through node 1 to push earlier ends out of memory.
fn complete_many(c: &Cluster) {
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                for _ in 0..FORGETTING / 8 {
                    c.try_create(1, "auto").unwrap();
                }
            });
        }
    });
}

/// Lets the preferred leaders project what ended, and the snapshots pass that on.
fn let_ends_be_projected(c: &Cluster) {
    for _ in 0..5 {
        std::thread::sleep(Duration::from_millis(1_100));
        create_via_each(c, "auto");
    }
}

fn assert_recovered(c: &Cluster, key: &str) {
    for via in [1, 2] {
        let end = await_instance(c.port(via), key);
        assert_eq!(end["type"], "instanceCompleted", "node {via}: {end}");
        assert_eq!(end["processCompleted"], true, "node {via}: {end}");
        assert_eq!(end["variables"], serde_json::json!({"x": 7}), "node {via}");
    }
}

#[test]
fn a_forgotten_end_is_recovered_without_the_preferred_leader() {
    let mut c = started();
    c.deploy(0, "auto", &auto_bpmn("auto"));
    c.stop(0);
    leader(&c, "the survivors to elect a leader");
    create_via_each(&c, "auto");
    let key = complete_and_forget(&c);
    assert_recovered(&c, &key);
}

/// Once projected, only the preferred leader's read model still holds the end.
#[test]
fn a_forgotten_end_is_recovered_from_the_preferred_leader() {
    let c = started_with(&[("NANOBPMN_SNAPSHOT_INTERVAL_MS", "1000".to_string())]);
    c.deploy(0, "auto", &auto_bpmn("auto"));
    create_via_each(&c, "auto");
    let key = complete_and_forget(&c);
    let_ends_be_projected(&c);
    assert_recovered(&c, &key);
}

/// A deleted instance is not answered from the ends a voter remembers.
#[test]
fn a_deleted_instance_is_not_recovered() {
    let c = started();
    c.deploy(0, "auto", &auto_bpmn("auto"));
    create_via_each(&c, "auto");
    let done = create_awaited(c.port(1), "auto");
    let key = done["processInstanceKey"].as_str().unwrap().to_string();
    assert_recovered(&c, &key);
    let path = format!("/v2/process-instances/{key}");
    let deletion = format!("{path}/deletion");
    wait_for("the deletion", Duration::from_secs(30), || {
        request(c.port(0), "POST", &deletion, Some("{}")).is_some_and(|(s, _)| s == 204)
    });
    for via in [0, 1, 2] {
        wait_for("the instance to be gone", Duration::from_secs(30), || {
            request(c.port(via), "GET", &path, None).is_some_and(|(s, _)| s == 404)
        });
    }
    for via in [1, 2] {
        wait_for("the voter to forget it", Duration::from_secs(30), || {
            let end = await_instance_within(c.port(via), &key, 3_000);
            end["processCompleted"] == false && end["variables"] == serde_json::json!({})
        });
    }
}

#[cfg(unix)]
#[test]
fn a_long_poll_follows_the_leadership_to_another_member() {
    let mut c = started();
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    let old = leader(&c, "the first leader");

    // The poll starts on the member that leads the only partition.
    let port = c.port(old);
    let poll = std::thread::spawn(move || {
        request_within(
            Duration::from_secs(200),
            port,
            "POST",
            "/v2/jobs/activation",
            Some(
                r#"{"type":"demo-work","worker":"e2e","timeout":60000,"maxJobsToActivate":1,"requestTimeout":180000}"#,
            ),
        )
    });
    // Let the poll find no job and go to sleep, then depose that member while
    // it keeps running.
    std::thread::sleep(Duration::from_secs(3));
    c.pause(old);
    let new = leader(&c, "the other two to elect a leader");
    assert_ne!(new, old);
    c.resume(old);
    wait_for(
        "the former leader to follow",
        Duration::from_secs(60),
        || {
            c.leaders(old)
                .is_some_and(|l| usize::try_from(l[0]).is_ok_and(|l| l != old))
        },
    );
    assert!(!poll.is_finished(), "there is no job yet");
    create_via_each(&c, "demo");
    wait_for(
        "the poll on the former leader to return a job",
        Duration::from_secs(30),
        || poll.is_finished(),
    );
    let (status, body) = poll.join().unwrap().expect("an answer to the poll");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("jobKey"), "{body}");
}

/// Four voters, two partitions, RF=3: node 3 owns none and hosts only
/// partition 1.
fn started_without_partition_0(extra: &[(&str, String)]) -> Cluster {
    let mut env = vec![
        ("NANOBPMN_REPLICATION", "quorum".to_string()),
        ("NANOBPMN_RF", "3".to_string()),
    ];
    env.extend(extra.iter().cloned());
    let mut c = Cluster::new::<4>(2, &env);
    for id in 0..4 {
        c.start(id);
    }
    c
}

#[test]
fn a_voter_without_partition_0_finds_definitions() {
    let c = started_without_partition_0(&[]);
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    let filter = r#"{"filter":{"processDefinitionId":"demo"}}"#;
    wait_answer(
        &c,
        "POST",
        "/v2/process-definitions/search",
        Some(filter),
        |b| b.contains(r#""processDefinitionId":"demo""#),
    );
}

/// Four voters, one partition, RF=3: node 3 would hold no partition. Nothing would
/// ever reach it, so its definition searches would stay empty.
#[test]
fn a_voter_that_would_hold_no_partition_refuses_to_start() {
    let env = [
        ("NANOBPMN_REPLICATION", "quorum".to_string()),
        ("NANOBPMN_RF", "3".to_string()),
    ];
    let mut c = Cluster::new::<4>(1, &env);
    c.start(3);
    wait_for("node 3 to exit", Duration::from_secs(60), || {
        let guard = c.members[3].guard.as_mut().unwrap();
        guard.exited().is_some_and(|status| !status.success())
    });
    let log = c.members[3].log_tail(40);
    assert!(log.contains("node 3 would hold no partition"), "{log}");
}

/// Node 3 holds no replica of partition 0, so it asks that partition's members,
/// with and without the preferred leader.
#[test]
fn a_voter_without_partition_0_recovers_its_ends() {
    let mut c = started_without_partition_0(&[]);
    c.deploy(0, "auto", &auto_bpmn("auto"));
    let on_partition_0 = || {
        for _ in 0..50 {
            let done = create_awaited(c.port(0), "auto");
            let key = done["processInstanceKey"].as_str().unwrap().to_string();
            if raft_cluster::partition_of(key.parse().unwrap()) == 0 {
                return key;
            }
        }
        panic!("no instance on partition 0");
    };
    let key = on_partition_0();
    let recovered = |c: &Cluster| {
        let end = await_instance(c.port(3), &key);
        assert_eq!(end["processCompleted"], true, "{end}");
        assert_eq!(end["variables"], serde_json::json!({"x": 7}));
    };
    recovered(&c);
    c.stop(0);
    recovered(&c);
}

/// The one rule for awaited ends: the read model of the partition's preferred
/// leader decides, and what a node remembers is only a shortcut to it.
///
/// Node 1 owns a partition, node 2 only follows both, and node 3 has no copy of
/// partition 0. Each step gives them another reason not to know an end, and then
/// both entry points must answer through every node as the preferred leader does.
#[test]
fn every_node_answers_an_await_as_the_preferred_leader_does() {
    /// What the caller learns, from either entry point.
    fn outcome(answer: &serde_json::Value) -> (serde_json::Value, serde_json::Value) {
        (
            answer["processCompleted"].clone(),
            answer["variables"].clone(),
        )
    }
    // Partition `p` prefers node `p`.
    fn owner_of(key: &str) -> usize {
        raft_cluster::partition_of(key.parse().unwrap())
    }
    type Step = (&'static str, fn(&mut Cluster));
    let steps: [Step; 3] = [
        ("remembered", |_| {}),
        ("dropped once projected", |c| {
            complete_many(c);
            let_ends_be_projected(c);
        }),
        ("rebuilt replicas", |c| {
            c.stop(2);
            c.start(2);
            wait_for("node 2 to listen", Duration::from_secs(60), || {
                c.raft_field(2, "applied").is_some()
            });
        }),
    ];

    let mut c =
        started_without_partition_0(&[("NANOBPMN_SNAPSHOT_INTERVAL_MS", "1000".to_string())]);
    c.deploy(0, "auto", &auto_bpmn("auto"));
    let completed = (serde_json::json!(true), serde_json::json!({"x": 7}));
    let mut keys: Vec<String> = Vec::new();
    // The deployment reaches the log of each partition on its own.
    let mut ran = [false; 2];
    wait_for("both partitions to run it", Duration::from_secs(60), || {
        for key in create_via_each(&c, "auto") {
            ran[raft_cluster::partition_of(key)] = true;
        }
        ran == [true; 2]
    });
    for (what, disturb) in steps {
        disturb(&mut c);
        for key in &keys {
            let owner = outcome(&await_instance(c.port(owner_of(key)), key));
            assert_eq!(owner, completed, "{what}: {key} on its preferred leader");
            for via in 0..4 {
                let got = outcome(&await_instance(c.port(via), key));
                assert_eq!(got, owner, "{what}: {key} through node {via}");
            }
        }
        // Serves creates through every node again before one is awaited.
        create_via_each(&c, "auto");
        for via in 0..4 {
            // Until this node has created one on each partition.
            let mut seen = [false; 2];
            for _ in 0..50 {
                let done = create_awaited(c.port(via), "auto");
                assert_eq!(outcome(&done), completed, "{what}: create through {via}");
                let key = done["processInstanceKey"].as_str().unwrap().to_string();
                let owner = owner_of(&key);
                assert_eq!(
                    outcome(&await_instance(c.port(owner), &key)),
                    completed,
                    "{what}: {key} on its preferred leader"
                );
                if !std::mem::replace(&mut seen[owner], true) {
                    keys.push(key);
                }
                if seen == [true; 2] {
                    break;
                }
            }
        }
        for p in 0..2 {
            assert!(
                keys.iter().any(|key| owner_of(key) == p),
                "{what}: no instance on partition {p}"
            );
        }
    }

    // A deletion wins over everything a node remembers.
    let gone = (serde_json::json!(false), serde_json::json!({}));
    for p in 0..2 {
        let key = keys.iter().rfind(|key| owner_of(key) == p).unwrap();
        let deletion = format!("/v2/process-instances/{key}/deletion");
        wait_for("the deletion", Duration::from_secs(30), || {
            request(c.port(p), "POST", &deletion, Some("{}")).is_some_and(|(s, _)| s == 204)
        });
        for via in 0..4 {
            wait_for(
                &format!("node {via} to answer for {key} as deleted"),
                Duration::from_secs(60),
                || outcome(&await_instance_within(c.port(via), key, 3_000)) == gone,
            );
        }
    }
}
