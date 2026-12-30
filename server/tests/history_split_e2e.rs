//! Real-process tests of separate history files (ADR 0075,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>): the server is started
//! with `NANOBPMN_HISTORY_SPLIT`, killed, and started again, and the files are
//! checked from outside. `.github/workflows/raft-windows.yml` runs them on NTFS.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
mod server_guard;

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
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
        std::fs::create_dir_all(data).unwrap();
        let mut command = common::server_command();
        command
            .env("NANOBPMN_DATA_DIR", data)
            .env("PORT", port.to_string())
            // The host's free disk space is not under test.
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            .stdout(std::process::Stdio::null());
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
    let history = files(dir, |n| n.contains(".history.") && n.ends_with(".sqlite"));
    column(
        &history,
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
    let running = server.create("demo", "{}");
    // The job of the running instance is completed with the others, so one
    // more instance is started afterwards and left alone.
    let mut done = server.complete_demo(25);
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
    let sealed = files(&scratch.0, |n| {
        n.contains(".history.") && n.ends_with(".sqlite")
    });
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
    let mut off = Server::spawn(&scratch.0, port, &[]);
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
            for file in files(dir, |n| n.contains(".history.") && n.ends_with(".sqlite")) {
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
