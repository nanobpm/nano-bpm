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
use raft_cluster::{Cluster, request, wait_for};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

const SCENARIO: &str = include_str!("../../formal/parity/runtime/live/job-priority.json");
const TEMPLATE: &str = include_str!("../../formal/parity/runtime/live/job-priority.bpmn");
const JOB_TYPE: &str = "priority-work";

fn scenario() -> Value {
    serde_json::from_str(SCENARIO).unwrap()
}

fn model(id: &str, process: Option<&str>, task: Option<&str>) -> String {
    let definition = |p: Option<&str>| {
        p.map(|p| format!(r#"<zeebe:jobPriorityDefinition priority="{p}" />"#))
            .unwrap_or_default()
    };
    TEMPLATE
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
            let xml = model(id, p["process"].as_str(), p["task"].as_str());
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
        assert_eq!(api.deploy_status("bad", &model("bad", bad, None)), 400);
        assert_eq!(api.deploy_status("bad", &model("bad", None, bad)), 400);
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

/// RF 3: an update sent to any member reaches the job's partition, survives a
/// member loss, and is served in order by the members that remain.
#[test]
fn rf3_members_agree_on_updated_priorities_after_a_member_loss() {
    let scenario = scenario();
    let mut c = Cluster::new::<3>(1, &[]);
    for id in 0..3 {
        c.start(id);
    }
    let leader = usize::try_from(c.wait_converged("the cluster to elect a leader")[0]).unwrap();
    let follower = (leader + 1) % 3;
    let api = Api {
        port: c.port(follower),
    };
    api.deploy_scenario(&scenario);
    // Until every member is known to support the rules, a job that declares no
    // priority gets the previous release's 50; from then on it gets 0.
    wait_for(
        "the job priority rules to activate",
        Duration::from_secs(60),
        || {
            let probe = api.create(&scenario, "unset");
            let (instance, priority, _) = api.next();
            assert_eq!(instance, probe);
            assert!(priority == 0 || priority == 50, "priority {priority}");
            priority == 0
        },
    );
    let created = api.create_all(&scenario);
    let mut expected = expected_order(&scenario, &created);

    // The lowest job becomes the highest, through a follower.
    let (last, _) = expected.pop().unwrap();
    let mut job_key = String::new();
    wait_for("the job to be searchable", Duration::from_secs(30), || {
        let found = api.ok(
            "POST",
            "/v2/jobs/search",
            &json!({ "filter": { "processInstanceKey": last } }),
        );
        job_key = found["items"][0]["jobKey"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        !job_key.is_empty()
    });
    assert_eq!(api.update(&job_key, &json!({ "priority": 1000 })), 204);
    // Only the 2147483647 job is still ahead of it.
    expected.insert(1, (last, 1000));

    c.stop(leader);
    c.wait_converged("a new leader");
    let served: Vec<_> = created
        .iter()
        .map(|_| {
            let (instance, priority, _) = api.next();
            (instance, priority)
        })
        .collect();
    assert_eq!(served, expected);
}
