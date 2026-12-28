//! Job priority on the real server binary (#4663), over every delivery path a
//! worker has: an immediate poll, a parked long poll and the Falcon push
//! stream, plus the REST update, batch update and search surface.
//!
//! The scenario (`formal/parity/runtime/live/job-priority.json`) is the one
//! `formal/parity/runtime/job-priority.live.test.mjs` runs on live Camunda, so
//! both products are held to the same expectations. The order of jobs moved out
//! of memory is covered by the storage crate
//! (`cold_jobs_are_activated_in_priority_order`).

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

use std::io::{Read as _, Write as _};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use raft_cluster::{Cluster, partition_of, request, wait_for};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

const SCENARIO: &str = include_str!("../../formal/parity/runtime/live/job-priority.json");
const JOB_TYPE: &str = "priority-work";

fn scenario() -> Value {
    serde_json::from_str(SCENARIO).unwrap()
}

/// The model a scenario process is built from: a service task unless it names
/// another template.
fn template(name: Option<&str>) -> &'static str {
    match name {
        None => include_str!("../../formal/parity/runtime/live/job-priority.bpmn"),
        Some("job-priority-message-throw.bpmn") => {
            include_str!("../../formal/parity/runtime/live/job-priority-message-throw.bpmn")
        }
        Some("job-priority-message-end.bpmn") => {
            include_str!("../../formal/parity/runtime/live/job-priority-message-end.bpmn")
        }
        Some(other) => panic!("unknown template {other}"),
    }
}

fn model(template: &str, id: &str, process: Option<&str>, task: Option<&str>) -> String {
    let definition = |p: Option<&str>| {
        p.map(|p| format!(r#"<zeebe:jobPriorityDefinition priority="{p}" />"#))
            .unwrap_or_default()
    };
    template
        .replace("PROCESS_ID", id)
        .replace("JOB_TYPE", JOB_TYPE)
        .replace("<!--PROCESS_PRIORITY-->", &definition(process))
        .replace("<!--TASK_PRIORITY-->", &definition(task))
}

/// One started node of a (possibly one-node) cluster, driven over REST.
struct Api {
    port: u16,
}

impl Api {
    fn call(&self, method: &str, path: &str, body: &Value) -> (u16, Value) {
        let (status, text) = request(self.port, method, path, Some(&body.to_string()))
            .unwrap_or_else(|| panic!("{method} {path}: no response"));
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }

    fn ok(&self, method: &str, path: &str, body: &Value) -> Value {
        let (status, answer) = self.call(method, path, body);
        assert!(status < 300, "{method} {path}: {status} {answer}");
        answer
    }

    fn deploy_status(&self, name: &str, xml: &str) -> u16 {
        let boundary = "----jobPriorityBoundary";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
             filename=\"{name}.bpmn\"\r\nContent-Type: application/octet-stream\r\n\r\n{xml}\r\n\
             --{boundary}--\r\n"
        );
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        write!(
            stream,
            "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\nContent-Type: \
             multipart/form-data; boundary={boundary}\r\nContent-Length: {}\r\nConnection: \
             close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer.split_whitespace().nth(1).unwrap().parse().unwrap()
    }

    fn deploy_scenario(&self, scenario: &Value) {
        for p in scenario["processes"].as_array().unwrap() {
            let id = p["id"].as_str().unwrap();
            let xml = model(
                template(p["template"].as_str()),
                id,
                p["process"].as_str(),
                p["task"].as_str(),
            );
            assert_eq!(self.deploy_status(id, &xml), 200, "{id}");
        }
    }

    fn create(&self, scenario: &Value, id: &str) -> String {
        let created = self.ok(
            "POST",
            "/v2/process-instances",
            &json!({ "processDefinitionId": id, "variables": scenario["variables"] }),
        );
        created["processInstanceKey"].as_str().unwrap().to_string()
    }

    fn create_all(&self, scenario: &Value) -> Vec<String> {
        scenario["createOrder"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| self.create(scenario, id.as_str().unwrap()))
            .collect()
    }

    /// Activates ONE job (a long poll of up to 10 s): its instance, its
    /// priority and its key.
    fn next(&self) -> (String, i64, String) {
        let answer = self.ok(
            "POST",
            "/v2/jobs/activation",
            &json!({
                "type": JOB_TYPE, "worker": "w", "maxJobsToActivate": 1,
                "timeout": 600_000, "requestTimeout": 10_000,
            }),
        );
        let jobs = answer["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 1, "one waiting job: {answer}");
        let job = &jobs[0];
        (
            job["processInstanceKey"].as_str().unwrap().to_string(),
            job["priority"].as_i64().unwrap(),
            job["jobKey"].as_str().unwrap().to_string(),
        )
    }

    fn search(&self, filter: &Value, sort: &Value) -> Vec<(String, i64)> {
        self.ok(
            "POST",
            "/v2/jobs/search",
            &json!({ "filter": filter, "sort": sort }),
        )["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|j| {
                (
                    j["processInstanceKey"].as_str().unwrap().to_string(),
                    j["priority"].as_i64().unwrap(),
                )
            })
            .collect()
    }

    fn update(&self, job_key: &str, changeset: &Value) -> u16 {
        self.call(
            "PATCH",
            &format!("/v2/jobs/{job_key}"),
            &json!({ "changeset": changeset }),
        )
        .0
    }
}

/// `(instance, priority)` in the order the scenario expects them served.
fn expected_order(scenario: &Value, created: &[String]) -> Vec<(String, i64)> {
    let priority = |id: &Value| {
        scenario["processes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["id"] == *id)
            .and_then(|p| p["priority"].as_i64())
            .unwrap()
    };
    scenario["activationOrder"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| {
            let i = usize::try_from(i.as_u64().unwrap()).unwrap();
            (created[i].clone(), priority(&scenario["createOrder"][i]))
        })
        .collect()
}

fn one_node() -> (Cluster, Api) {
    let mut c = Cluster::new::<1>(1, &[]);
    c.start(0);
    c.wait_converged("the node to lead its partition");
    let api = Api { port: c.port(0) };
    (c, api)
}

#[test]
fn polls_updates_and_search_follow_camunda_job_priority() {
    let scenario = scenario();
    let (_cluster, api) = one_node();
    api.deploy_scenario(&scenario);
    for bad in scenario["rejected"].as_array().unwrap() {
        let bad = bad.as_str();
        assert_eq!(
            api.deploy_status("bad", &model(template(None), "bad", bad, None)),
            400
        );
        assert_eq!(
            api.deploy_status("bad", &model(template(None), "bad", None, bad)),
            400
        );
    }

    let created = api.create_all(&scenario);
    let expected = expected_order(&scenario, &created);

    // Search: the real priority, sorted and filtered.
    let by_type = json!({ "type": JOB_TYPE });
    wait_for("the jobs to be searchable", Duration::from_secs(30), || {
        api.search(&by_type, &json!([])).len() == created.len()
    });
    let sort = json!([{ "field": "priority", "order": "DESC" }, { "field": "jobKey" }]);
    assert_eq!(api.search(&by_type, &sort), expected);
    let above = api.search(
        &json!({ "type": JOB_TYPE, "priority": { "$gte": 40 } }),
        &sort,
    );
    assert_eq!(above, expected[..4]);

    // Order: highest priority first, then oldest first.
    let served: Vec<_> = created
        .iter()
        .map(|_| {
            let (instance, priority, _) = api.next();
            (instance, priority)
        })
        .collect();
    assert_eq!(served, expected);

    // A single update re-orders a waiting job.
    let job_key_of = |instance: &str| {
        let mut key = String::new();
        wait_for("the job to be searchable", Duration::from_secs(30), || {
            let found = api.ok(
                "POST",
                "/v2/jobs/search",
                &json!({ "filter": { "processInstanceKey": instance } }),
            );
            match found["items"][0]["jobKey"].as_str() {
                Some(k) => {
                    key = k.to_string();
                    true
                }
                None => false,
            }
        });
        key
    };
    let unset = api.create(&scenario, "unset");
    let own = api.create(&scenario, "own");
    let job_key = job_key_of(&unset);
    assert_eq!(api.update(&job_key, &json!({ "priority": 500 })), 204);
    assert_eq!(api.next(), (unset.clone(), 500, job_key.clone()));

    // An update of an activated job is kept for its next activation.
    assert_eq!(api.update(&job_key, &json!({ "priority": -7 })), 204);
    api.ok(
        "POST",
        &format!("/v2/jobs/{job_key}/failure"),
        &json!({ "retries": 1 }),
    );
    let (instance, priority, _) = api.next();
    assert_eq!((instance, priority), (own, 70));
    assert_eq!(api.next(), (unset, -7, job_key));

    // A batch update applies to every selected job, and search sees it.
    let batched = api.create(&scenario, "negative");
    api.create(&scenario, "own");
    let batched_job = job_key_of(&batched);
    api.ok(
        "POST",
        "/v2/jobs/batch-update",
        &json!({
            "filter": { "processInstanceKey": batched },
            "changeset": { "priority": 90 },
        }),
    );
    wait_for("the batch to be applied", Duration::from_secs(30), || {
        api.search(&json!({ "type": JOB_TYPE, "priority": 90 }), &json!([]))
            == [(batched.clone(), 90)]
    });
    assert_eq!(api.next(), (batched, 90, batched_job));
}

/// A worker parked in a long poll gets the best job there is when it wakes, and
/// a poll that asks for several gets them in priority order.
#[test]
fn a_parked_long_poll_serves_the_highest_priority_first() {
    let scenario = scenario();
    let (_cluster, api) = one_node();
    api.deploy_scenario(&scenario);

    let port = api.port;
    let parked = std::thread::spawn(move || Api { port }.next());
    // Whatever wakes the parked poll, it takes one job; every other one is
    // then served strictly in order.
    let created = api.create_all(&scenario);
    let first = parked.join().unwrap();
    let mut expected = expected_order(&scenario, &created);
    let taken = expected
        .iter()
        .position(|(instance, _)| *instance == first.0)
        .expect("the parked poll got a scenario job");
    assert_eq!(expected.remove(taken).1, first.1);

    let answer = api.ok(
        "POST",
        "/v2/jobs/activation",
        &json!({
            "type": JOB_TYPE, "worker": "w", "maxJobsToActivate": 50, "timeout": 600_000,
        }),
    );
    let served: Vec<_> = answer["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| {
            (
                j["processInstanceKey"].as_str().unwrap().to_string(),
                j["priority"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(served, expected);
}

/// The push stream hands jobs out in the same order, one credit at a time.
#[test]
fn the_push_stream_serves_the_highest_priority_first() {
    let scenario = scenario();
    let (_cluster, api) = one_node();
    api.deploy_scenario(&scenario);
    let created = api.create_all(&scenario);
    let expected = expected_order(&scenario, &created);

    let served = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let (mut ws, _) =
            tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/falcon", api.port))
                .await
                .expect("connect the worker");
        let subscribe = json!({
            "type": "subscribe", "jobType": JOB_TYPE, "jobCredits": 1,
            "timeout": 600_000, "worker": "w",
        });
        ws.send(Message::text(subscribe.to_string())).await.unwrap();
        let mut served = Vec::new();
        tokio::time::timeout(Duration::from_secs(30), async {
            while served.len() < created.len() {
                let frame = ws.next().await.expect("open stream").expect("ws frame");
                let Message::Text(text) = frame else { continue };
                let frame: Value = serde_json::from_str(&text).unwrap();
                if frame["type"] != "job" {
                    continue;
                }
                served.push((
                    frame["job"]["processInstanceKey"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                    frame["job"]["priority"].as_i64().unwrap(),
                ));
                let credit = json!({ "type": "jobCredits", "jobType": JOB_TYPE, "n": 1 });
                ws.send(Message::text(credit.to_string())).await.unwrap();
            }
        })
        .await
        .expect("every job is pushed");
        served
    });
    assert_eq!(served, expected);
}

/// RF 3: an update sent to any member reaches the job's partition and survives
/// the loss of its leader. Each partition serves its own jobs in order.
#[test]
fn rf3_members_agree_on_updated_priorities_after_a_member_loss() {
    const NODES: usize = 3;
    const PARTITIONS: usize = 3;
    let scenario = scenario();
    let mut c = Cluster::new::<NODES>(PARTITIONS as u64, &[]);
    for id in 0..NODES {
        c.start(id);
    }
    let leaders = c.wait_converged("the cluster to elect leaders");
    let victim = usize::try_from(leaders[0]).unwrap();
    let survivor = (victim + 1) % NODES;
    let api = Api {
        port: c.port(survivor),
    };
    api.deploy_scenario(&scenario);
    // Until every member is known to support the rules, a job that declares no
    // priority gets the previous release's 50; from then on it gets 0.
    let mut activated = [false; PARTITIONS];
    wait_for("the rules to activate", Duration::from_secs(60), || {
        let probe = api.create(&scenario, "unset");
        let (instance, priority, job) = api.next();
        assert_eq!(instance, probe);
        // A lease is soft state its leader only shares on a best-effort basis,
        // so a probe left activated could be served again after the failover.
        api.ok("POST", &format!("/v2/jobs/{job}/completion"), &json!({}));
        assert!(priority == 0 || priority == 50, "priority {priority}");
        activated[partition_of(probe.parse().unwrap())] |= priority == 0;
        activated == [true; PARTITIONS]
    });

    // The scenario's jobs, spread over every partition.
    let priority_of = |id: &Value| {
        let processes = scenario["processes"].as_array().unwrap();
        let process = processes.iter().find(|p| p["id"] == *id).unwrap();
        process["priority"].as_i64().unwrap()
    };
    let mut expected: [Vec<(i64, u64)>; PARTITIONS] = Default::default();
    for _ in 0..PARTITIONS {
        for id in scenario["createOrder"].as_array().unwrap() {
            let key: u64 = api.create(&scenario, id.as_str().unwrap()).parse().unwrap();
            expected[partition_of(key)].push((priority_of(id), key));
        }
    }

    // A lowest-priority job of the partition the victim leads moves up.
    let moved = expected[0].iter_mut().min_by_key(|j| j.0).expect("jobs");
    moved.0 = 1000;
    let filter = json!({ "filter": { "processInstanceKey": format!("{}", moved.1) } });
    let mut job_key = String::new();
    // A member's search covers the partitions it exports.
    wait_for("the job to be searchable", Duration::from_secs(30), || {
        (0..NODES).any(|id| {
            let member = Api { port: c.port(id) };
            let found = member.ok("POST", "/v2/jobs/search", &filter);
            let key = found["items"][0]["jobKey"].as_str().unwrap_or_default();
            job_key = String::from(key);
            !job_key.is_empty()
        })
    });
    assert_eq!(api.update(&job_key, &json!({ "priority": 1000 })), 204);

    c.stop(victim);
    c.wait_converged("new leaders");
    let total = expected.iter().map(Vec::len).sum();
    let mut served: [Vec<(i64, u64)>; PARTITIONS] = Default::default();
    for _ in 0..total {
        let (instance, priority, _) = api.next();
        let key: u64 = instance.parse().unwrap();
        served[partition_of(key)].push((priority, key));
    }
    for jobs in &mut expected {
        jobs.sort_by_key(|&(priority, key)| (std::cmp::Reverse(priority), key));
    }
    assert_eq!(served, expected);
}
