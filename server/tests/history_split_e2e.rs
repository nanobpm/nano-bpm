//! Real-process tests of separate history files (ADR 0075,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>): the server is started
//! with `NANOBPMN_HISTORY_SPLIT`, killed, and started again, and the files are
//! checked from outside. `.github/workflows/raft-windows.yml` runs them on NTFS.
//! `cross_release` runs the previous release on the same files.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "history_split/cross_release.rs"]
mod cross_release;
#[path = "support/ports.rs"]
mod ports;
#[path = "../benches/search_routes/mod.rs"]
mod search_routes;
mod server_guard;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use server_guard::ServerGuard;

const BUDGET: Duration = Duration::from_secs(60);
const SPLIT: (&str, &str) = ("NANOBPMN_HISTORY_SPLIT", "1");

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-history-split-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Server {
    guard: ServerGuard,
    port: u16,
}

impl Server {
    fn spawn(data: &Path, port: u16, env: &[(&str, &str)]) -> Self {
        let mut command = common::server_command();
        command.stdout(std::process::Stdio::null());
        Self::start(command, data, port, env)
    }

    fn start(mut command: Command, data: &Path, port: u16, env: &[(&str, &str)]) -> Self {
        std::fs::create_dir_all(data).unwrap();
        command
            .env("NANOBPMN_DATA_DIR", data)
            .env("PORT", port.to_string())
            // The host's free disk space is not under test.
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0");
        for (k, v) in env {
            command.env(k, v);
        }
        Self {
            guard: ServerGuard::new(command.spawn().expect("spawn server")),
            port,
        }
    }

    fn boot(data: &Path, port: u16, env: &[(&str, &str)]) -> Self {
        let server = Self::spawn(data, port, env);
        wait("the server is ready", || {
            request(port, "GET", "/v2/topology", "application/json", "").is_some()
        });
        server
    }

    fn post(&self, path: &str, body: &str) -> Value {
        let (status, body) = request(self.port, "POST", path, "application/json", body)
            .unwrap_or_else(|| panic!("no answer to {path}"));
        assert!((200..300).contains(&status), "{path}: {status} {body}");
        serde_json::from_str(&body).unwrap_or(Value::Null)
    }

    fn create(&self, process: &str, variables: &str) -> u64 {
        self.post(
            "/v2/process-instances",
            &format!(r#"{{"processDefinitionId":"{process}","variables":{variables}}}"#),
        )["processInstanceKey"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap()
    }

    /// Creates `n` instances of the demo process and completes them.
    fn complete_demo(&self, n: usize) -> BTreeSet<u64> {
        let keys = (0..n).map(|_| self.create("demo", "{}")).collect();
        let mut done = 0;
        wait("all jobs are completed", || {
            let jobs = self.post(
                "/v2/jobs/activation",
                r#"{"type":"demo-work","maxJobsToActivate":100,"timeout":60000,"requestTimeout":-1}"#,
            );
            for job in jobs["jobs"].as_array().unwrap() {
                let key = job["jobKey"].as_str().unwrap();
                self.post(&format!("/v2/jobs/{key}/completion"), "{}");
                done += 1;
            }
            done >= n
        });
        keys
    }
}

fn wait(what: &str, mut f: impl FnMut() -> bool) {
    let started = Instant::now();
    while !f() {
        assert!(started.elapsed() < BUDGET, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn request(
    port: u16,
    method: &str,
    path: &str,
    content_type: &str,
    body: &str,
) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BUDGET)).ok()?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: {content_type}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).ok()?;
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    Some((status, raw.split_once("\r\n\r\n")?.1.to_string()))
}

/// The files in `dir` whose names satisfy `f`.
fn files(dir: &Path, f: impl Fn(&str) -> bool) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| f(p.file_name().unwrap().to_str().unwrap()))
        .collect()
}

fn hot_files(dir: &Path) -> Vec<PathBuf> {
    files(dir, |n| {
        n.starts_with("read-model") && n.ends_with(".sqlite") && !n.contains(".history")
    })
}

/// The history files, without the ownership record.
fn history_files(dir: &Path) -> Vec<PathBuf> {
    files(dir, |n| {
        n.contains(".history.") && n.ends_with(".sqlite") && !n.contains(".ledger.")
    })
}

/// The first column of `sql` in every given database that has the table.
fn column(paths: &[PathBuf], sql: &str) -> Vec<u64> {
    let mut out = Vec::new();
    for path in paths {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        if let Ok(mut stmt) = conn.prepare(sql) {
            out.extend(
                stmt.query_map([], |r| r.get::<_, i64>(0))
                    .unwrap()
                    .map(|v| v.unwrap() as u64),
            );
        }
    }
    out.sort_unstable();
    out
}

fn moved(dir: &Path) -> Vec<u64> {
    column(
        &history_files(dir),
        "SELECT key FROM split_units WHERE kind = 0 AND body IS NULL",
    )
}

fn in_hot(dir: &Path) -> Vec<u64> {
    column(&hot_files(dir), "SELECT key FROM process_instances")
}

#[test]
fn completed_instances_move_once_and_survive_a_kill_and_the_loss_of_the_read_model() {
    let scratch = Scratch::new();
    let [port] = ports::reserve_node_ports::<1>();
    let env = [SPLIT, ("NANOBPMN_HISTORY_SPLIT_FILE_INSTANCES", "10")];

    let server = Server::boot(&scratch.0, port, &env);
    // They fill a file of their own: one batch may take a whole backlog.
    let mut done = server.complete_demo(12);
    wait("the first instances have moved", || {
        moved(&scratch.0).len() == done.len()
    });
    let running = server.create("demo", "{}");
    // The job of the running instance is completed with the others, so one
    // more instance is started afterwards and left alone.
    done.extend(server.complete_demo(13));
    done.insert(running);
    let open = server.create("demo", "{}");
    let settled = |done: &BTreeSet<u64>| {
        wait("every completed instance has moved", || {
            moved(&scratch.0).len() >= done.len() && in_hot(&scratch.0) == [open]
        });
        assert_eq!(moved(&scratch.0), done.iter().copied().collect::<Vec<_>>());
    };
    wait("the first job is done as well", || {
        server.complete_pending(open);
        in_hot(&scratch.0) == [open]
    });
    settled(&done);
    let sealed = history_files(&scratch.0);
    assert!(sealed.len() >= 2, "one file for all: {sealed:?}");

    drop(server);
    let server = Server::boot(&scratch.0, port, &env);
    settled(&done);

    // The read model is lost: it is built again from the journal and history.
    drop(server);
    for f in files(&scratch.0, |n| {
        n.starts_with("read-model") && !n.contains(".history")
    }) {
        std::fs::remove_file(f).unwrap();
    }
    let server = Server::boot(&scratch.0, port, &env);
    settled(&done);
    drop(server);

    // Without the switch the server does not start on these files.
    let off = Server::spawn(&scratch.0, port, &[]);
    let mut status = None;
    wait("the server refuses", || {
        status = off.guard.exited();
        status.is_some()
    });
    assert!(!status.unwrap().success());
}

impl Server {
    /// Completes every activatable job except that of `open`.
    fn complete_pending(&self, open: u64) {
        let jobs = self.post(
            "/v2/jobs/activation",
            r#"{"type":"demo-work","maxJobsToActivate":100,"timeout":1000,"requestTimeout":-1}"#,
        );
        for job in jobs["jobs"].as_array().unwrap() {
            if job["processInstanceKey"].as_str() != Some(&open.to_string()) {
                let key = job["jobKey"].as_str().unwrap();
                self.post(&format!("/v2/jobs/{key}/completion"), "{}");
            }
        }
    }
}

#[test]
fn without_the_switch_there_are_no_history_files() {
    let scratch = Scratch::new();
    let [port] = ports::reserve_node_ports::<1>();
    let server = Server::boot(&scratch.0, port, &[]);
    let done = server.complete_demo(3);
    wait("the instances are exported", || {
        in_hot(&scratch.0).len() == done.len()
    });
    assert_eq!(
        files(&scratch.0, |n| n.contains(".history")),
        Vec::<PathBuf>::new()
    );
}

/// A user can still delete what search does not find any more.
#[test]
fn a_moved_instance_can_be_deleted_by_key_and_by_filter() {
    let scratch = Scratch::new();
    let [port] = ports::reserve_node_ports::<1>();
    let server = Server::boot(&scratch.0, port, &[SPLIT]);
    let mut left = server.complete_demo(4);
    let settled = |left: &BTreeSet<u64>| {
        wait("the history holds the instances that are left", || {
            in_hot(&scratch.0).is_empty()
                && moved(&scratch.0) == left.iter().copied().collect::<Vec<_>>()
        });
    };
    settled(&left);
    let key = left.pop_first().unwrap();
    let path = format!("/v2/process-instances/{key}/deletion");
    server.post(&path, "{}");
    settled(&left);
    let again = request(port, "POST", &path, "application/json", "{}").unwrap();
    assert_eq!(again.0, 404, "{}", again.1);
    // By what only the history knows of it.
    let key = left.pop_first().unwrap();
    server.post(
        "/v2/process-instances/deletion",
        &format!(r#"{{"filter":{{"processInstanceKey":"{key}","elementId":"work"}}}}"#),
    );
    settled(&left);
    server.post(
        "/v2/process-instances/deletion",
        r#"{"filter":{"processDefinitionId":"demo"}}"#,
    );
    settled(&BTreeSet::new());
}

const CATCH: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" targetNamespace="t">
  <message id="m" name="paid"><extensionElements><zeebe:subscription correlationKey="=order"/></extensionElements></message>
  <process id="wait" isExecutable="true">
    <startEvent id="s"/><sequenceFlow id="f1" sourceRef="s" targetRef="c"/>
    <intermediateCatchEvent id="c"><messageEventDefinition messageRef="m"/></intermediateCatchEvent>
    <sequenceFlow id="f2" sourceRef="c" targetRef="e"/><endEvent id="e"/>
  </process>
  <bpmndi:BPMNDiagram><bpmndi:BPMNPlane bpmnElement="wait">
    <bpmndi:BPMNShape bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="c"><dc:Bounds x="200" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="e"><dc:Bounds x="300" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge bpmnElement="f1"><di:waypoint x="136" y="118"/><di:waypoint x="200" y="118"/></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge bpmnElement="f2"><di:waypoint x="236" y="118"/><di:waypoint x="300" y="118"/></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</definitions>"#;

/// A correlation is stored on the partition of its message, which can be on
/// another node than its instance. It moves only once that node has told it
/// the definition.
#[test]
fn correlations_of_instances_on_another_node_move_with_their_definition() {
    let scratch = Scratch::new();
    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("http://127.0.0.1:{p0},http://127.0.0.1:{p1}");
    let dirs = [scratch.0.join("node0"), scratch.0.join("node1")];
    let boot = |id: usize, port: u16| {
        let id_text = id.to_string();
        Server::boot(
            &dirs[id],
            port,
            &[
                SPLIT,
                ("NANOBPMN_NODES", &nodes),
                ("NANOBPMN_NODE_ID", &id_text),
                ("NANOBPMN_PARTITIONS", "4"),
                ("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret"),
            ],
        )
    };
    let node0 = boot(0, p0);
    let _node1 = boot(1, p1);

    let form = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"wait.bpmn\"\r\n\
         Content-Type: application/xml\r\n\r\n{CATCH}\r\n--b--\r\n"
    );
    wait("the process is deployed", || {
        matches!(
            request(
                p0,
                "POST",
                "/v2/deployments",
                "multipart/form-data; boundary=b",
                &form
            ),
            Some((200, _))
        )
    });
    let count = 16;
    let mut keys = BTreeSet::new();
    for i in 0..count {
        let body = format!(r#"{{"processDefinitionId":"wait","variables":{{"order":"o{i}"}}}}"#);
        wait("an instance is created", || {
            let Some((200, answer)) = request(
                p0,
                "POST",
                "/v2/process-instances",
                "application/json",
                &body,
            ) else {
                return false;
            };
            let answer: Value = serde_json::from_str(&answer).unwrap();
            keys.insert(
                answer["processInstanceKey"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
            )
        });
    }
    for i in 0..count {
        node0.post(
            "/v2/messages/publication",
            &format!(r#"{{"name":"paid","correlationKey":"o{i}","timeToLive":60000}}"#),
        );
    }

    // `(partition of the correlation, its instance)` of every moved one.
    let correlations = || {
        let mut out = Vec::new();
        for dir in &dirs {
            for file in history_files(dir) {
                let conn =
                    Connection::open_with_flags(&file, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
                let Ok(mut stmt) = conn.prepare(
                    "SELECT key, instance_key, definition FROM split_units \
                     WHERE kind = 1 AND body IS NULL",
                ) else {
                    continue;
                };
                let rows = stmt
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, i64>(0)? as u64,
                            r.get::<_, i64>(1)? as u64,
                            r.get::<_, Option<String>>(2)?,
                        ))
                    })
                    .unwrap();
                out.extend(rows.map(Result::unwrap));
            }
        }
        out
    };
    wait("every remote correlation has moved", || {
        dirs.iter().all(|d| {
            in_hot(d).is_empty()
                && column(
                    &hot_files(d),
                    "SELECT message_key FROM correlated_message_subscriptions",
                )
                .is_empty()
        })
    });
    let instances: BTreeSet<u64> = dirs.iter().flat_map(|d| moved(d)).collect();
    assert_eq!(instances, keys);
    let remote = correlations();
    let node_of = |key: u64| (key >> 51) % 2;
    assert!(
        remote.iter().any(|(m, i, _)| node_of(*m) != node_of(*i)),
        "no correlation crossed nodes: {remote:?}"
    );
    for (_, instance, definition) in &remote {
        assert!(keys.contains(instance));
        assert!(
            definition.is_some(),
            "moved without a definition: {remote:?}"
        );
    }
}

impl Server {
    fn deploy(&self, file: &str, content: &str) {
        let form = format!(
            "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"{file}\"\r\n\
             Content-Type: application/octet-stream\r\n\r\n{content}\r\n--b--\r\n"
        );
        let (status, body) = request(
            self.port,
            "POST",
            "/v2/deployments",
            "multipart/form-data; boundary=b",
            &form,
        )
        .unwrap();
        assert_eq!(status, 200, "{file}: {body}");
    }

    /// Every item of a search.
    fn all(&self, path: &str, filter: &Value) -> Vec<Value> {
        let body = json!({ "filter": filter, "page": { "limit": 1000 } });
        self.post(path, &body.to_string())["items"]
            .as_array()
            .unwrap()
            .clone()
    }

    /// Activates the one job of `kind` with a lease.
    fn job(&self, kind: &str) -> Value {
        let jobs = self.post(
            "/v2/jobs/activation",
            &json!({
                "type": kind, "maxJobsToActivate": 1, "timeout": 600_000,
                "requestTimeout": 10_000, "withLease": true,
            })
            .to_string(),
        );
        jobs["jobs"][0].clone()
    }

    fn finish(&self, job: &Value) {
        self.post(
            &format!("/v2/jobs/{}/completion", text(job, "jobKey")),
            &json!({ "jobLeaseToken": job["jobLeaseToken"], "variables": { "result": 1 } })
                .to_string(),
        );
    }
}

fn text<'a>(value: &'a Value, field: &str) -> &'a str {
    value[field]
        .as_str()
        .unwrap_or_else(|| panic!("no {field} in {value}"))
}

/// Everything an instance can leave behind: a job, a user task, a decision, a
/// correlated message and, on the way, an incident and an agent.
const EVERYTHING: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" targetNamespace="t">
  <message id="m" name="paid"><extensionElements><zeebe:subscription correlationKey="=order"/></extensionElements></message>
  <process id="everything" isExecutable="true">
    <startEvent id="s"/><sequenceFlow id="f1" sourceRef="s" targetRef="work"/>
    <serviceTask id="work"><extensionElements><zeebe:agentDefinition agentType="external"/><zeebe:taskDefinition type="everything-work"/></extensionElements></serviceTask>
    <sequenceFlow id="f2" sourceRef="work" targetRef="decide"/>
    <businessRuleTask id="decide"><extensionElements><zeebe:calledDecision decisionId="greeting" resultVariable="hello"/></extensionElements></businessRuleTask>
    <sequenceFlow id="f3" sourceRef="decide" targetRef="approve"/>
    <userTask id="approve"><extensionElements><zeebe:userTask/></extensionElements></userTask>
    <sequenceFlow id="f4" sourceRef="approve" targetRef="c"/>
    <intermediateCatchEvent id="c"><messageEventDefinition messageRef="m"/></intermediateCatchEvent>
    <sequenceFlow id="f5" sourceRef="c" targetRef="e"/><endEvent id="e"/>
  </process>
  <bpmndi:BPMNDiagram><bpmndi:BPMNPlane bpmnElement="everything">
    <bpmndi:BPMNShape bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="work"><dc:Bounds x="180" y="78" width="100" height="80"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="decide"><dc:Bounds x="320" y="78" width="100" height="80"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="approve"><dc:Bounds x="460" y="78" width="100" height="80"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="c"><dc:Bounds x="600" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="e"><dc:Bounds x="680" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge bpmnElement="f1"><di:waypoint x="136" y="118"/><di:waypoint x="180" y="118"/></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge bpmnElement="f2"><di:waypoint x="280" y="118"/><di:waypoint x="320" y="118"/></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge bpmnElement="f3"><di:waypoint x="420" y="118"/><di:waypoint x="460" y="118"/></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge bpmnElement="f4"><di:waypoint x="560" y="118"/><di:waypoint x="600" y="118"/></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge bpmnElement="f5"><di:waypoint x="636" y="118"/><di:waypoint x="680" y="118"/></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</definitions>"#;

const GREETING: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="drg" name="Greetings" namespace="http://camunda.org/schema/1.0/dmn">
  <decision id="greeting" name="Greeting">
    <decisionTable id="table" hitPolicy="FIRST">
      <input id="i1"><inputExpression id="e1" typeRef="string"><text>order</text></inputExpression></input>
      <output id="o1" name="result" typeRef="string"/>
      <rule id="r1"><inputEntry id="ie1"><text>-</text></inputEntry><outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
    </decisionTable>
  </decision>
</definitions>"#;

/// Drives one instance to `stage` stages of [`EVERYTHING`]; 4 completes it.
fn drive(server: &Server, order: &str, stage: usize) -> u64 {
    let key = server.create("everything", &format!(r#"{{"order":"{order}"}}"#));
    if stage == 0 {
        return key;
    }
    let mut job = server.job("everything-work");
    assert_eq!(text(&job, "processInstanceKey"), key.to_string());
    server.post(
        "/v2/agent-instances",
        &json!({
            "elementInstanceKey": job["elementInstanceKey"],
            "jobKey": job["jobKey"],
            "jobLeaseToken": job["jobLeaseToken"],
            "history": [
                {
                    "historyItemId": "configuration", "loopIteration": 1,
                    "role": "CONFIGURATION", "producedAt": "2026-01-01T00:00:00.000Z",
                    "content": [], "model": "m", "provider": "p", "systemPrompt": [{ "contentType": "TEXT", "text": "s" }],
                },
                {
                    "historyItemId": "question", "loopIteration": 1, "role": "USER",
                    "producedAt": "2026-01-01T00:00:01.000Z",
                    "content": [{ "contentType": "TEXT", "text": order }],
                },
            ],
        })
        .to_string(),
    );
    if order.ends_with('i') {
        // An incident that is resolved again.
        server.post(
            &format!("/v2/jobs/{}/failure", text(&job, "jobKey")),
            &json!({
                "retries": 0, "errorMessage": "no luck", "jobLeaseToken": job["jobLeaseToken"],
            })
            .to_string(),
        );
        let filter = json!({ "processInstanceKey": key.to_string() });
        wait("the incident is exported", || {
            server.all("/v2/incidents/search", &filter).len() == 1
        });
        let incident = server.all("/v2/incidents/search", &filter).remove(0);
        let (status, body) = request(
            server.port,
            "PATCH",
            &format!("/v2/jobs/{}", text(&job, "jobKey")),
            "application/json",
            r#"{"changeset":{"retries":1}}"#,
        )
        .unwrap();
        assert!(status < 300, "{status} {body}");
        server.post(
            &format!(
                "/v2/incidents/{}/resolution",
                text(&incident, "incidentKey")
            ),
            "{}",
        );
        job = server.job("everything-work");
    }
    server.finish(&job);
    let filter = json!({ "processInstanceKey": key.to_string(), "state": "CREATED" });
    wait("the user task is exported", || {
        server.all("/v2/user-tasks/search", &filter).len() == 1
    });
    if stage == 1 {
        return key;
    }
    let task = server.all("/v2/user-tasks/search", &filter).remove(0);
    let task = text(&task, "userTaskKey");
    server.post(
        &format!("/v2/user-tasks/{task}/assignment"),
        r#"{"assignee":"kim"}"#,
    );
    server.post(
        &format!("/v2/user-tasks/{task}/completion"),
        r#"{"variables":{"approved":true}}"#,
    );
    if stage > 2 {
        server.post(
            "/v2/messages/publication",
            &format!(r#"{{"name":"paid","correlationKey":"{order}","timeToLive":60000}}"#),
        );
    }
    key
}

/// The answers of every registered search route over the read model: whole,
/// sorted both ways and page by page, with every key its path can take. The
/// sorts are asked under the first key that has rows: under each one they would
/// only take longer.
fn answers(server: &Server) -> BTreeMap<String, String> {
    // The values a path parameter can take, and the field of each that is a
    // stable order.
    let keys = |path: &str, field: &str| -> Vec<String> {
        server
            .all(path, &json!({}))
            .iter()
            .map(|item| text(item, field).to_owned())
            .collect()
    };
    let mut out = BTreeMap::new();
    let mut ask = |method: &str, path: &str, body: &Value| -> Option<Value> {
        let sent = if method == "GET" {
            String::new()
        } else {
            body.to_string()
        };
        let (status, answer) = request(
            server.port,
            method,
            &format!("/v2{path}"),
            "application/json",
            &sent,
        )
        .unwrap();
        assert_ne!(status, 503, "{method} {path} {body}: {answer}");
        assert!(status < 500, "{method} {path} {body}: {status} {answer}");
        let parsed = serde_json::from_str(&answer).ok();
        out.insert(
            format!("{method} {path} {sent}"),
            format!("{status} {answer}"),
        );
        parsed
    };
    for route in search_routes::FAMILIES.iter().flat_map(|f| f.routes) {
        // A server keeps its batch operations in memory only: every restart
        // forgets them, with or without the split.
        if route.path.starts_with("/batch-operation") {
            continue;
        }
        let paths = match route.path.split_once('{') {
            None => vec![route.path.to_owned()],
            Some((before, rest)) => {
                let (parameter, after) = rest.split_once('}').unwrap();
                let search = match parameter {
                    "processDefinitionKey" => "/v2/process-definitions/search",
                    "processInstanceKey" => "/v2/process-instances/search",
                    "elementInstanceKey" => "/v2/element-instances/search",
                    "agentInstanceKey" => "/v2/agent-instances/search",
                    "userTaskKey" => "/v2/user-tasks/search",
                    other => panic!("no keys for {{{other}}} of {}", route.path),
                };
                let mut found = keys(search, parameter);
                assert!(!found.is_empty(), "nothing to ask {} about", route.path);
                // An unknown key answers the same too.
                found.push("2251799813685200".into());
                found
                    .iter()
                    .map(|key| format!("{before}{key}{after}"))
                    .collect()
            }
        };
        let mut rows = 0;
        let mut sorted = false;
        for path in &paths {
            let whole = ask(route.method, path, &json!({}));
            let items = whole.as_ref().and_then(|w| w["items"].as_array());
            rows += items.map_or(0, Vec::len);
            if route.method == "GET" || !path.ends_with("/search") {
                continue;
            }
            // Every field of an item that can be sorted by, both ways.
            let fields: Vec<String> = items
                .and_then(|i| i.first())
                .and_then(Value::as_object)
                .filter(|_| !sorted)
                .map(|o| o.keys().cloned().collect())
                .unwrap_or_default();
            sorted |= !fields.is_empty();
            for field in &fields {
                for order in ["ASC", "DESC"] {
                    let sort = json!([{ "field": field, "order": order }]);
                    ask(route.method, path, &json!({ "sort": sort }));
                }
            }
            let mut after = Value::Null;
            loop {
                let page = if after.is_null() {
                    json!({ "limit": 3 })
                } else {
                    json!({ "limit": 3, "after": after })
                };
                let Some(answer) = ask(route.method, path, &json!({ "page": page })) else {
                    break;
                };
                after = answer["page"]["endCursor"].clone();
                if answer["items"].as_array().is_none_or(|i| i.len() < 3) || after.is_null() {
                    break;
                }
            }
        }
        // Resources and cluster variables have no history; the others must
        // have something to get wrong.
        if !["searchResources", "searchClusterVariables"].contains(&route.operation_id) {
            assert!(rows > 0, "{} answers nothing", route.operation_id);
        }
    }
    // The lookups by key, and the statistics.
    for (search, field, path) in [
        ("process-instances", "processInstanceKey", ""),
        ("process-instances", "processInstanceKey", "/sequence-flows"),
        ("process-instances", "processInstanceKey", "/call-hierarchy"),
        ("element-instances", "elementInstanceKey", ""),
        ("variables", "variableKey", ""),
        ("incidents", "incidentKey", ""),
        ("user-tasks", "userTaskKey", ""),
        ("user-tasks", "userTaskKey", "/form"),
        ("agent-instances", "agentInstanceKey", ""),
        ("audit-logs", "auditLogKey", ""),
        ("decision-instances", "decisionEvaluationInstanceKey", ""),
    ] {
        for key in keys(&format!("/v2/{search}/search"), field) {
            ask("GET", &format!("/{search}/{key}{path}"), &json!({}));
        }
    }
    for instance in keys("/v2/process-instances/search", "processInstanceKey") {
        for (path, body) in [
            ("process-instances", json!({ "state": "COMPLETED" })),
            ("element-instances", json!({ "elementId": "work" })),
            ("variables", json!({ "name": "order" })),
            ("jobs", json!({ "type": "everything-work" })),
            ("incidents", json!({ "elementId": "work" })),
        ] {
            let mut filter = body;
            filter["processInstanceKey"] = json!(instance);
            ask(
                "POST",
                &format!("/{path}/search"),
                &json!({ "filter": filter }),
            );
        }
    }
    for path in [
        "/process-definitions/statistics/process-instances",
        "/incidents/statistics/process-instances-by-error",
    ] {
        ask("POST", path, &json!({}));
    }
    out
}

fn assert_same(expected: &BTreeMap<String, String>, seen: &BTreeMap<String, String>, when: &str) {
    for (question, answer) in expected {
        assert_eq!(
            seen.get(question),
            Some(answer),
            "{when}: another answer to {question}"
        );
    }
    assert_eq!(expected.len(), seen.len(), "{when}: other questions");
}

/// [`answers`], once they do not change any more.
fn settled_answers(server: &Server) -> BTreeMap<String, String> {
    let mut last = answers(server);
    wait("the answers have settled", || {
        let again = answers(server);
        let same = again == last;
        last = again;
        same
    });
    last
}

fn await_ended(server: &Server, count: usize) {
    let filter = json!({ "state": { "$in": ["COMPLETED", "TERMINATED"] } });
    wait("every instance has ended", || {
        server.all("/v2/process-instances/search", &filter).len() == count
    });
}

/// Fills the store with something for every search route to find. Returns the
/// instances that have ended and those that have not.
fn fill(server: &Server) -> (BTreeSet<u64>, BTreeSet<u64>) {
    server.deploy("everything.bpmn", EVERYTHING);
    server.deploy("greeting.dmn", GREETING);
    // One to cancel by a batch operation, and one waiting at every stage.
    let mut done = BTreeSet::new();
    for n in 0..6 {
        done.insert(drive(server, &format!("done{n}"), 4));
        done.insert(drive(server, &format!("done{n}i"), 4));
    }
    let cancelled = drive(server, "cancelled", 1);
    done.insert(cancelled);
    let open: BTreeSet<u64> = [1, 2, 0]
        .into_iter()
        .map(|stage| drive(server, &format!("open{stage}"), stage))
        .collect();
    server.post(
        "/v2/process-instances/cancellation",
        &json!({ "filter": { "processInstanceKey": cancelled.to_string() } }).to_string(),
    );
    await_ended(server, done.len());
    wait("the batch operation has ended", || {
        server
            .all("/v2/batch-operations/search", &json!({}))
            .iter()
            .all(|b| b["state"] == "COMPLETED")
    });
    (done, open)
}

/// Placement parity over the real server: the same data, served first by one
/// store and then while and after its completed instances move into history
/// files, gives byte for byte the same answers on every search route.
#[test]
fn every_search_route_answers_the_same_after_the_split() {
    let scratch = Scratch::new();
    let [port] = ports::reserve_node_ports::<1>();
    let server = Server::boot(&scratch.0, port, &[]);
    let (done, open) = fill(&server);
    let expected = settled_answers(&server);
    drop(server);

    let env = [SPLIT, ("NANOBPMN_HISTORY_SPLIT_FILE_INSTANCES", "4")];
    let server = Server::boot(&scratch.0, port, &env);
    loop {
        // Read before the answers: the last round runs after the last move.
        let settled = in_hot(&scratch.0) == open.iter().copied().collect::<Vec<_>>();
        assert_same(&expected, &answers(&server), "while instances move");
        if settled {
            break;
        }
    }
    assert_eq!(moved(&scratch.0), done.iter().copied().collect::<Vec<_>>());
    drop(server);
    let server = Server::boot(&scratch.0, port, &env);
    assert_same(&expected, &answers(&server), "after a restart");
}

/// The scenario `formal/parity/runtime/history-search.live.test.mjs` runs on
/// live Camunda, over REST on the real server with its finished instances in
/// history files.
#[test]
fn searches_over_the_split_answer_as_camunda_does() {
    let scenario: Value = serde_json::from_str(include_str!(
        "../../formal/parity/runtime/live/history-search.json"
    ))
    .unwrap();
    let scratch = Scratch::new();
    let [port] = ports::reserve_node_ports::<1>();
    let env = [SPLIT, ("NANOBPMN_HISTORY_SPLIT_FILE_INSTANCES", "2")];
    let server = Server::boot(&scratch.0, port, &env);
    server.deploy(
        "history.bpmn",
        &include_str!("../../formal/parity/runtime/live/job-priority.bpmn")
            .replace("PROCESS_ID", "history")
            .replace("JOB_TYPE", "history-work"),
    );
    let mut keys = Vec::new();
    let (mut open, mut done) = (Vec::new(), Vec::new());
    for instance in scenario["instances"].as_array().unwrap() {
        let variables = json!({ "order": instance["order"] }).to_string();
        let key = server.create("history", &variables);
        keys.push(key.to_string());
        let end = text(instance, "end");
        if end == "active" {
            open.push(key);
            continue;
        }
        done.push(key);
        if end == "terminated" {
            server.post(&format!("/v2/process-instances/{key}/cancellation"), "{}");
            continue;
        }
        let filter = json!({ "processInstanceKey": key.to_string() });
        wait("the job is exported", || {
            server.all("/v2/jobs/search", &filter).len() == 1
        });
        let job = server.all("/v2/jobs/search", &filter).remove(0);
        server.post(
            &format!("/v2/jobs/{}/completion", text(&job, "jobKey")),
            "{}",
        );
    }
    wait("every finished instance has moved", || {
        in_hot(&scratch.0) == open && moved(&scratch.0) == done
    });

    for search in scenario["searches"].as_array().unwrap() {
        let mut body = search["body"].to_string().replace("$process", "history");
        for (i, key) in keys.iter().enumerate() {
            body = body.replace(&format!("$instance:{i}"), key);
        }
        let body: Value = serde_json::from_str(&body).unwrap();
        for limit in scenario["pageLimits"].as_array().unwrap() {
            let (mut rows, mut after) = (Vec::new(), Value::Null);
            loop {
                let mut body = body.clone();
                body["page"] = json!({ "limit": limit });
                if !after.is_null() {
                    body["page"]["after"] = after;
                }
                let path = format!("/v2{}", text(search, "path"));
                let answer = server.post(&path, &body.to_string());
                let items = answer["items"].as_array().unwrap();
                for item in items {
                    let row: Vec<Value> = search["fields"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|f| match f.as_str().unwrap() {
                            f @ "processInstanceKey" => {
                                json!(keys.iter().position(|k| k == text(item, f)))
                            }
                            f => item[f].clone(),
                        })
                        .collect();
                    rows.push(Value::from(row));
                }
                after = answer["page"]["endCursor"].clone();
                if (items.len() as u64) < limit.as_u64().unwrap() || after.is_null() {
                    break;
                }
            }
            assert_eq!(
                Value::from(rows),
                search["expect"],
                "{} by {limit}",
                search["name"]
            );
        }
    }
}

fn history_metric(server: &Server, name: &str) -> String {
    let metrics = request(server.port, "GET", "/metrics", "text/plain", "").unwrap();
    metrics
        .1
        .lines()
        .find_map(|l| l.strip_prefix(name))
        .unwrap_or("absent")
        .trim()
        .to_string()
}

/// https://github.com/nanobpm/nano-bpm/issues/4770
#[test]
fn an_age_limit_removes_old_history_and_leaves_running_instances() {
    let scratch = Scratch::new();
    let [port] = ports::reserve_node_ports::<1>();
    const AGE: (&str, &str) = ("NANOBPMN_HISTORY_MAX_AGE", "3s");

    // With `off` it removes nothing.
    let server = Server::boot(&scratch.0, port, &[SPLIT, AGE]);
    let done = server.complete_demo(3);
    let running = server.create("demo", "{}");
    wait("the completed instances have moved", || {
        moved(&scratch.0).len() == done.len()
    });
    std::thread::sleep(Duration::from_secs(5));
    assert_eq!(moved(&scratch.0), done.iter().copied().collect::<Vec<_>>());
    drop(server);

    let archive = scratch.0.join("archive");
    let env = [
        SPLIT,
        AGE,
        ("NANOBPMN_HISTORY_ARCHIVE_DIR", archive.to_str().unwrap()),
    ];
    let server = Server::boot(&scratch.0, port, &env);
    // By name: the node may delete a file before the test has opened it.
    wait("the old history is gone", || {
        history_files(&scratch.0).is_empty()
    });
    let counter = "nanobpm_history_age_evicted_instances_total{mode=\"archive\"}";
    wait("the removals are counted", || {
        history_metric(&server, counter) == "3"
    });
    assert!(!files(&archive, |n| n.ends_with(".ndjson.gz")).is_empty());
    assert_eq!(in_hot(&scratch.0), [running]);
    drop(server);

    // A limit that cannot work is refused.
    for env in [
        &[AGE][..],
        &[SPLIT, ("NANOBPMN_HISTORY_MAX_AGE", "30")],
        &[SPLIT, ("NANOBPMN_HISTORY_MAX_AGE", "0d")],
    ] {
        let fresh = Scratch::new();
        let server = Server::spawn(&fresh.0, port, env);
        let mut status = None;
        wait("the server refuses", || {
            status = server.guard.exited();
            status.is_some()
        });
        assert!(!status.unwrap().success(), "{env:?}");
    }
}
