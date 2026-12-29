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

use raft_cluster::{Cluster, request, service_task_bpmn, wait_for};

const NODES: usize = 3;

fn started() -> Cluster {
    let mut c = Cluster::new::<NODES>(1, &[("NANOBPMN_REPLICATION", "quorum".to_string())]);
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
/// member's own read model, which only the preferred leader has until #4603.)
fn wait_seen(c: &Cluster, what: &str, keys: &[u64], processes: &[&str]) {
    for id in c.running() {
        wait_for(
            &format!("{what}: node {id} to hold {keys:?}"),
            Duration::from_secs(60),
            || {
                c.held_instances(id)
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
