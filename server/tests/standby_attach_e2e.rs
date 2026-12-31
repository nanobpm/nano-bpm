//! Real-process tests of the standby attach (#4330, ADR 0074 step I2).
//!
//! A loaded single node runs as a standby source (`NANOBPMN_STANDBY_SOURCE=1`).
//! `standby attach` pulls its base copy over the internal listener and
//! recovers it while the source keeps serving; the standby then holds the
//! source's engine state and history at the copy's base position `B`. The
//! pull survives killing either process, or the connection, mid-copy. A
//! missing or wrong secret, a newer source and mismatched settings are each
//! refused with a clear error.
//!
//! `standby follow` (#4331) then tails the source: under load the standby's
//! journal, engine state and history equal the source's at the same
//! position, a restart resumes without a gap or a repeat, and a standby
//! behind the segment-hold budget is told to take a new base copy while the
//! source's journal stays bounded. The same holds for the documents of a
//! `local` document store (#4454).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

#[path = "support/bounded_command.rs"]
mod bounded_command;
mod common;
#[path = "support/ports.rs"]
mod ports;
mod server_guard;
#[path = "support/standby_attach.rs"]
mod standby_attach;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bounded_command::{COMMAND_BUDGET, run_within};
use nano_server_storage::{basecopy, basecopy_transfer, seglog};
use nanobpmn_engine_core::Engine;
use server_guard::ServerGuard;
use standby_attach::{LAST_POINT, RECOVERY_POINTS, ZERO_TRANSFER};

const BUDGET: Duration = Duration::from_secs(60);
const SECRET: &str = "standby-e2e-secret-0123456789abcdef";

struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-standby-e2e-{tag}-{}-{nanos}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Source {
    /// `None` once killed.
    child: Option<ServerGuard>,
    port: u16,
    standby_url: String,
}

impl Source {
    fn boot(data: &Path, outbox: &Path, env: &[(&str, &str)]) -> Self {
        // Leased (#4656): tests kill a source and bind its address again, and
        // an ephemeral port could be taken in between.
        let [internal] = ports::reserve_ports::<1>();
        let mut command = common::server_command();
        command
            .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
            .env("PORT", "0")
            .env("NANOBPMN_STANDBY_SOURCE", "1")
            .env("NANOBPMN_STANDBY_OUTBOX", outbox)
            .env("NANOBPMN_INTERNAL_ADDR", format!("127.0.0.1:{internal}"))
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            .env("NANOBPMN_SNAPSHOT_INTERVAL_MS", "3600000")
            .env("NANOBPMN_CLUSTER_SECRET", SECRET);
        for (k, v) in env {
            if v.is_empty() {
                command.env_remove(k);
            } else {
                command.env(k, v);
            }
        }
        let mut child = ServerGuard::new(command.spawn().expect("spawn source"));
        let stdout = child.child_mut().stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let log_path = data.with_extension("log");
        std::thread::spawn(move || {
            let mut log = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(log_path)
                .unwrap();
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|n| n > 0) {
                let _ = log.write_all(line.as_bytes());
                let l = line.trim();
                if let Some(p) = l.strip_prefix("LISTENING_PORT=") {
                    let _ = tx.send(("port", p.to_string()));
                }
                if let Some(a) = l.strip_prefix("STANDBY_SOURCE_ADDR=") {
                    let _ = tx.send(("standby", a.to_string()));
                }
                line.clear();
            }
        });
        let (mut port, mut standby) = (None, None);
        while port.is_none() || standby.is_none() {
            let (k, v) = rx.recv_timeout(BUDGET).expect("source reported its ports");
            match k {
                "port" => port = Some(v.parse::<u16>().unwrap()),
                _ => standby = Some(v),
            }
        }
        let port = port.unwrap();
        let started = Instant::now();
        while request(port, "GET", "/v2/process-instances/0", None).is_none() {
            assert!(started.elapsed() < BUDGET, "source never became ready");
            std::thread::sleep(Duration::from_millis(50));
        }
        Self {
            child: Some(child),
            port,
            standby_url: format!("http://{}", standby.unwrap()),
        }
    }

    fn kill(&mut self) {
        self.child = None;
    }
}

fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BUDGET)).ok()?;
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).ok()?;
    let raw = String::from_utf8_lossy(&raw);
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b.to_string())?;
    Some((status, body))
}

fn load(port: u16, instances: usize, jobs: usize) {
    for _ in 0..instances {
        let (status, body) = request(
            port,
            "POST",
            "/v2/process-instances",
            Some(r#"{"processDefinitionId":"demo"}"#),
        )
        .expect("create");
        assert_eq!(status, 200, "create: {body}");
    }
    let body = format!(
        r#"{{"type":"demo-work","maxJobsToActivate":{jobs},"timeout":60000,"requestTimeout":-1}}"#
    );
    let (status, resp) = request(port, "POST", "/v2/jobs/activation", Some(&body)).unwrap();
    assert_eq!(status, 200, "activation: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).unwrap();
    for job in json["jobs"].as_array().unwrap() {
        let key = job["jobKey"].as_str().unwrap();
        let (status, resp) = request(
            port,
            "POST",
            &format!("/v2/jobs/{key}/completion"),
            Some("{}"),
        )
        .unwrap();
        assert!((200..300).contains(&status), "complete: {status} {resp}");
    }
}

/// `standby attach` as a command, with the secret unless overridden.
fn standby(source: &str, data: &Path, extra: &[&str], env: &[(&str, &str)]) -> Command {
    standby_command("attach", source, data, extra, env)
}

/// `standby follow` (#4331) as a command.
fn follow(source: &str, data: &Path, extra: &[&str], env: &[(&str, &str)]) -> Command {
    standby_command("follow", source, data, extra, env)
}

fn standby_command(
    sub: &str,
    source: &str,
    data: &Path,
    extra: &[&str],
    env: &[(&str, &str)],
) -> Command {
    let mut command = Command::new(common::server_bin());
    command
        .args(["standby", sub, "--source", source, "--data-dir"])
        .arg(data)
        .args(extra)
        .env("NANOBPMN_CLUSTER_SECRET", SECRET)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env {
        if v.is_empty() {
            command.env_remove(k);
        } else {
            command.env(k, v);
        }
    }
    command
}

fn run(command: Command) -> (i32, String, String) {
    run_within(command, COMMAND_BUDGET)
}

fn base_position(stdout: &str) -> u64 {
    stdout
        .lines()
        .find_map(|l| l.strip_prefix("STANDBY_BASE_POSITION="))
        .expect("base position reported")
        .trim()
        .parse()
        .unwrap()
}

/// Every row of every table of a SQLite file, sorted per table.
fn dump(db: &Path) -> BTreeMap<String, Vec<String>> {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    tables
        .into_iter()
        .map(|t| {
            let mut stmt = conn.prepare(&format!("SELECT * FROM \"{t}\"")).unwrap();
            let cols = stmt.column_count();
            let mut rows: Vec<String> = stmt
                .query_map([], |r| {
                    (0..cols)
                        .map(|i| {
                            r.get::<_, rusqlite::types::Value>(i)
                                .map(|v| format!("{v:?}"))
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .map(|v| v.join("|"))
                })
                .unwrap()
                .map(Result::unwrap)
                .collect();
            rows.sort();
            (t, rows)
        })
        .collect()
}

/// The standby recovered by `standby attach` holds the source's engine state
/// at `B` (the replay of its first `B` events) and its history at `B` (the
/// read model of the source's copy, row for row); the source kept serving.
#[test]
fn a_standby_attaches_to_a_loaded_source_and_holds_its_state_at_b() {
    let scratch = Scratch::new("attach");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    let mut source = Source::boot(&data, &outbox, &[]);
    load(source.port, 40, 20);

    let dest = scratch.0.join("standby");
    let (code, stdout, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let b = base_position(&stdout);
    assert!(b > 0);
    // The readiness status (#4397): the base copy was fully verified at B,
    // and a same-release pair leaves nothing of the history uncompared.
    let readiness: serde_json::Value = serde_json::from_str(
        stdout
            .lines()
            .find_map(|l| l.strip_prefix("STANDBY_READINESS="))
            .expect("readiness reported"),
    )
    .unwrap();
    assert_eq!(readiness["base_position"], b);
    assert_eq!(readiness["history"]["base_copy_verified_at"], b);
    assert_eq!(readiness["history"]["comparable"], true);
    assert_eq!(readiness["history"]["not_compared"], serde_json::json!([]));

    // The source kept serving.
    load(source.port, 5, 2);

    // History at B: the standby's read model is the source's copy at B
    // (which the base-copy tests prove is the source's read model at B).
    let tables = dump(&dest.join("read-model.sqlite"));
    assert!(
        tables
            .get("process_instances")
            .is_some_and(|r| r.len() >= 40),
        "history copied"
    );
    assert_eq!(tables, dump(&outbox.join("read-model.sqlite")));

    // Engine state at B.
    let (engine, recovery) = seglog::recover(&dest).unwrap();
    assert_eq!(recovery.total_events, b);
    source.kill();
    let (_, all) = seglog::recover(&data).unwrap();
    assert!(all.total_events > b, "the source wrote past B");
    let reference = Engine::replay(all.events[..b as usize].iter().cloned());
    assert_eq!(
        serde_json::to_value(engine.snapshot()).unwrap(),
        serde_json::to_value(reference.snapshot()).unwrap(),
        "engine state at B"
    );
}

/// Killing the standby mid-copy, then running again, resumes the same copy.
/// Killing the source (and so the connection) mid-copy fails the pull; the
/// restarted source holds nothing for the old copy, so it takes a new one
/// rather than reuse the outbox (#4455 review). Both end with a copy that
/// recovers and matches the source's.
#[test]
fn an_interrupted_pull_resumes_without_corruption() {
    let scratch = Scratch::new("resume");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    let mut source = Source::boot(&data, &outbox, &[]);
    load(source.port, 60, 30);
    let dest = scratch.0.join("standby");

    // A slow pull so it can be cut off mid-file.
    let slow = ["--rate-bytes-per-sec", "200000"];
    let partial = |dest: &Path| {
        let marker = dest.join(basecopy::IN_PROGRESS_NAME).exists();
        let parts = std::fs::read_dir(dest).is_ok_and(|d| {
            d.flatten().any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .ends_with(basecopy_transfer::PART_SUFFIX)
                    && e.metadata().is_ok_and(|m| m.len() > 0)
            })
        });
        marker && parts
    };

    // 1. Kill the standby mid-copy.
    let child = ServerGuard::new(
        standby(&source.standby_url, &dest, &slow, &[])
            .spawn()
            .unwrap(),
    );
    let started = Instant::now();
    while !partial(&dest) {
        assert!(started.elapsed() < BUDGET, "the pull started");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(child);
    assert!(matches!(
        basecopy::startup_check(&dest, None),
        Err(basecopy::BaseCopyError::Incomplete)
    ));

    let matches_outbox = |dest: &Path, stdout: &str| {
        let (_, recovery) = seglog::recover(dest).unwrap();
        assert_eq!(recovery.total_events, base_position(stdout));
        assert_eq!(
            dump(&dest.join("read-model.sqlite")),
            dump(&outbox.join("read-model.sqlite"))
        );
    };

    // 2. Run it again: only what was not on disk yet moves.
    let (code, stdout, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "resumed standby attach: {stderr}");
    let manifest = basecopy::verify_base_copy(&outbox).unwrap();
    let total: u64 = manifest.files.iter().map(|f| f.bytes).sum();
    let moved: u64 = stderr
        .split_once("pulled (")
        .and_then(|(_, r)| r.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .expect("bytes moved reported");
    assert!(
        moved < total,
        "resumed: {moved} of {total} bytes moved: {stderr}"
    );
    matches_outbox(&dest, &stdout);

    // 3. Kill the source mid-copy (the standby's connection drops).
    let dest = scratch.0.join("standby-source-killed");
    let child = standby(&source.standby_url, &dest, &slow, &[])
        .spawn()
        .unwrap();
    let started = Instant::now();
    while !partial(&dest) {
        assert!(started.elapsed() < BUDGET, "the second pull started");
        std::thread::sleep(Duration::from_millis(10));
    }
    source.kill();
    let out = child.wait_with_output().unwrap();
    server_guard::check_exit(Ok(out.status));
    assert_ne!(
        out.status.code(),
        Some(0),
        "a pull without its source fails"
    );
    assert!(matches!(
        basecopy::startup_check(&dest, None),
        Err(basecopy::BaseCopyError::Incomplete)
    ));

    // 4. Restart the source on the same data and outbox: it regenerates the
    //    copy, and the pull over the old partial files ends with the new one.
    let written = || {
        std::fs::metadata(outbox.join(basecopy::MANIFEST_NAME))
            .and_then(|m| m.modified())
            .unwrap()
    };
    let old_copy = written();
    let source = Source::boot(&data, &outbox, &[]);
    let (code, stdout, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach after a source restart: {stderr}");
    assert_ne!(written(), old_copy, "a restarted source takes a new copy");
    basecopy::verify_base_copy(&outbox).unwrap();
    matches_outbox(&dest, &stdout);
}

/// The read-model backfills a read-model upgrade leaves pending, as their
/// `meta` keys; the attach runs them on the copy, then clears the keys.
const BACKFILL_KEYS: [&str; 3] = [
    "definition_versions_backfill_pending",
    "event_waits_backfill_pending",
    "message_start_subscriptions_backfill_pending",
];

/// The `meta` key of the history archive a read model's rows were archived
/// to; adopting a copy translates it to the standby's own archive (#4329).
const ARCHIVE_ID_KEY: &str = "instance_history_tombstone_archive_id";

fn archive_id(db: &Path) -> Option<i64> {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    conn.query_row("SELECT v FROM meta WHERE k = ?1", [ARCHIVE_ID_KEY], |r| {
        r.get(0)
    })
    .ok()
}

/// The `meta` rows naming a pending backfill.
fn pending_backfills(db: &Path) -> Vec<String> {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    BACKFILL_KEYS
        .iter()
        .filter(|k| {
            conn.query_row("SELECT 1 FROM meta WHERE k = ?1", [k], |_| Ok(()))
                .is_ok()
        })
        .map(|k| (*k).to_string())
        .collect()
}

/// Deploys one resource (multipart) to the source.
fn deploy(port: u16, filename: &str, content: &str) {
    let boundary = "----nanoStandbyBoundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n{content}\r\n\
         --{boundary}--\r\n"
    );
    let raw = format!(
        "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: multipart/form-data; boundary={boundary}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(BUDGET)).unwrap();
    stream.write_all(raw.as_bytes()).unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).unwrap();
    let resp = String::from_utf8_lossy(&resp);
    assert!(
        resp.starts_with("HTTP/1.1 200"),
        "deploy {filename}: {resp}"
    );
}

/// A process parked on a one-hour timer: an open event wait.
const TIMER_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" id="d-waits" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="waits" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="wait" />
    <bpmn:intermediateCatchEvent id="wait"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:timerEventDefinition id="t"><bpmn:timeDuration xsi:type="bpmn:tFormalExpression">PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="wait" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg-waits"><bpmndi:BPMNPlane id="pl-waits" bpmnElement="waits">
    <bpmndi:BPMNShape id="s1" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s2" bpmnElement="wait"><dc:Bounds x="190" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s3" bpmnElement="end"><dc:Bounds x="280" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="e1" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e2" bpmnElement="f2"><di:waypoint x="226" y="118" /><di:waypoint x="280" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// A process started by a message: a message start subscription.
const MESSAGE_START_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="d-msg" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:message id="m" name="standby-probe" />
  <bpmn:process id="by-message" isExecutable="true">
    <bpmn:startEvent id="ms"><bpmn:outgoing>f1</bpmn:outgoing><bpmn:messageEventDefinition id="ms_def" messageRef="m" /></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="ms" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg-msg"><bpmndi:BPMNPlane id="pl-msg" bpmnElement="by-message">
    <bpmndi:BPMNShape id="ms_di" bpmnElement="ms"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="190" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// The projected tables each backfill rebuilds from the engine state; a
/// store upgraded across their schema versions lacks their rows.
const BACKFILLED_TABLES: [&str; 4] = [
    "decision_requirements_versions",
    "decision_definition_versions",
    "event_waits",
    "message_start_subscriptions",
];

/// The row count of each of [`BACKFILLED_TABLES`].
fn backfilled_rows(db: &Path) -> Vec<(&'static str, i64)> {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    BACKFILLED_TABLES
        .iter()
        .map(|t| {
            let n = conn
                .query_row(&format!("SELECT COUNT(*) FROM {t}"), [], |r| r.get(0))
                .unwrap();
            (*t, n)
        })
        .collect()
}

/// #4424: `standby attach` killed at every crash point after its pull, then
/// run again, ends as an uninterrupted attach does: no byte moves again, the
/// engine state and the history equal the source's at `B`, the backfills ran
/// and the recovery record is gone. The source keeps an external history
/// archive, and its read model has every backfill pending, so the copy
/// carries both and each point is reached.
#[test]
fn an_attach_killed_during_its_recovery_resumes() {
    let scratch = Scratch::new("recovery-kill");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    let archive = scratch.0.join("source-archive");
    std::fs::create_dir_all(&data).unwrap();
    let mut source = Source::boot(
        &data,
        &outbox,
        &[("NANOBPMN_HISTORY_ARCHIVE_DIR", archive.to_str().unwrap())],
    );
    load(source.port, 20, 10);
    // Something for each backfill to restore: decision versions, an open
    // event wait and a message start subscription.
    deploy(
        source.port,
        "decision.dmn",
        include_str!("../conformance/conformance-decision.dmn"),
    );
    deploy(source.port, "waits.bpmn", TIMER_BPMN);
    deploy(source.port, "by-message.bpmn", MESSAGE_START_BPMN);
    let (status, body) = request(
        source.port,
        "POST",
        "/v2/process-instances",
        Some(r#"{"processDefinitionId":"waits"}"#),
    )
    .expect("create");
    assert_eq!(status, 200, "create: {body}");
    let db = data.join("read-model.sqlite");
    let started = Instant::now();
    while backfilled_rows(&db).iter().any(|(_, n)| *n == 0) {
        assert!(
            started.elapsed() < BUDGET,
            "the source projects every backfilled table: {:?}",
            backfilled_rows(&db)
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    {
        // As a read-model upgrade leaves them: every backfill pending and
        // the rows they restore missing. The running source does not look
        // again, so its copy carries them.
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.busy_timeout(Duration::from_secs(10)).unwrap();
        for t in BACKFILLED_TABLES {
            conn.execute(&format!("DELETE FROM {t}"), []).unwrap();
        }
        for k in BACKFILL_KEYS {
            conn.execute(
                "INSERT INTO meta (k, v) VALUES (?1, 1) ON CONFLICT(k) DO UPDATE SET v = 1",
                [k],
            )
            .unwrap();
        }
    }

    // A reference attach, never interrupted.
    let attach = |dest: &Path, crash: &str| {
        let standby_archive = dest.join("external").join(basecopy::HISTORY_ARCHIVE_LABEL);
        let env = [
            (
                "NANOBPMN_HISTORY_ARCHIVE_DIR",
                standby_archive.to_str().unwrap().to_string(),
            ),
            ("NANOBPMN_DEBUG_BASE_COPY", "1".to_string()),
            ("NANOBPMN_DEBUG_HANDOVER_CRASH", crash.to_string()),
        ];
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
        run(standby(&source.standby_url, dest, &[], &env))
    };
    let reference = scratch.0.join("standby-reference");
    let (code, stdout, stderr) = attach(&reference, "");
    assert_eq!(code, 0, "standby attach: {stderr}");
    let b = base_position(&stdout);
    let manifest = basecopy::verify_base_copy(&outbox).unwrap();
    assert!(
        manifest.source_history_archive_id.is_some(),
        "the copy carries the history archive"
    );
    assert_eq!(
        pending_backfills(&outbox.join("read-model.sqlite")).len(),
        BACKFILL_KEYS.len(),
        "the copy has its backfills pending"
    );
    assert!(
        backfilled_rows(&outbox.join("read-model.sqlite"))
            .iter()
            .all(|(_, n)| *n == 0),
        "the copy lacks the backfilled rows"
    );
    assert!(pending_backfills(&reference.join("read-model.sqlite")).is_empty());
    let restored = backfilled_rows(&reference.join("read-model.sqlite"));
    assert!(
        restored.iter().all(|(_, n)| *n > 0),
        "the attach restores every backfilled table: {restored:?}"
    );
    // Each standby names its own archive: the copied archive's id is
    // translated from the source's to the standby's, so it is compared apart.
    let source_archive_id = archive_id(&outbox.join("read-model.sqlite"));
    assert!(
        source_archive_id.is_some(),
        "the copy names the source archive"
    );
    let history_at_b = |db: &Path| {
        let id = archive_id(db);
        assert!(
            id.is_some() && id != source_archive_id,
            "{}: the archive is the standby's own",
            db.display()
        );
        let mut tables = dump(db);
        if let Some(meta) = tables.get_mut("meta") {
            meta.retain(|row| !row.contains(ARCHIVE_ID_KEY));
        }
        tables
    };
    let history = history_at_b(&reference.join("read-model.sqlite"));
    let (engine, recovery) = seglog::recover(&reference).unwrap();
    assert_eq!(recovery.total_events, b);
    let state = serde_json::to_value(engine.snapshot()).unwrap();

    for point in RECOVERY_POINTS {
        let dest = scratch
            .0
            .join(format!("standby-{}", point.replace(' ', "-")));
        let (code, _, stderr) = attach(&dest, point);
        assert_ne!(code, 0, "{point}: the attach was killed: {stderr}");
        assert!(
            stderr.contains(&format!("NANOBPMN_DEBUG_HANDOVER_CRASH={point}")),
            "{point}: killed at the point: {stderr}"
        );
        if point == LAST_POINT {
            // The last durable step: the attach is done, nothing resumes.
            assert!(!dest.join(basecopy::RECOVERING_NAME).exists(), "{point}");
        } else {
            assert!(
                dest.join(basecopy::RECOVERING_NAME).exists(),
                "{point}: the recovery record outlives the kill"
            );
            let (code, stdout, stderr) = attach(&dest, "");
            assert_eq!(code, 0, "{point}: the attach again: {stderr}");
            assert!(
                stderr.contains(ZERO_TRANSFER),
                "{point}: no byte moves again: {stderr}"
            );
            assert_eq!(base_position(&stdout), b, "{point}");
        }
        assert!(
            !dest.join(basecopy::RECOVERING_NAME).exists(),
            "{point}: the recovery record is gone"
        );
        basecopy_transfer::check_attached(&dest, &source.standby_url)
            .unwrap_or_else(|e| panic!("{point}: attached: {e}"));
        let db = dest.join("read-model.sqlite");
        assert!(pending_backfills(&db).is_empty(), "{point}: backfilled");
        let tables = history_at_b(&db);
        let differ: Vec<_> = history
            .keys()
            .chain(tables.keys())
            .filter(|t| history.get(*t) != tables.get(*t))
            .map(|t| (t, history.get(t), tables.get(t)))
            .collect();
        assert!(differ.is_empty(), "{point}: the history at B: {differ:?}");
        let (engine, recovery) = seglog::recover(&dest).unwrap();
        assert_eq!(recovery.total_events, b, "{point}");
        assert_eq!(
            serde_json::to_value(engine.snapshot()).unwrap(),
            state,
            "{point}: the engine state at B"
        );
    }

    source.kill();
    let (_, all) = seglog::recover(&data).unwrap();
    let at_b = Engine::replay(all.events[..b as usize].iter().cloned());
    assert_eq!(
        serde_json::to_value(at_b.snapshot()).unwrap(),
        state,
        "the engine state of the source at B"
    );
}

/// A missing or wrong secret, a source without a secret, a newer source and
/// mismatched settings are each refused, with a message naming the reason,
/// before anything is written. The HTTP secret gate is exercised with cluster
/// TLS off on both sides: under the default auto mTLS a missing secret fails
/// at boot and a wrong one at the TLS handshake, which the auto-mTLS cases
/// below pin separately.
#[test]
fn bad_attaches_are_refused_with_a_clear_error() {
    let scratch = Scratch::new("refuse");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    let dest = scratch.0.join("standby");
    const TLS_OFF: (&str, &str) = ("NANOBPMN_CLUSTER_TLS", "off");
    type Case<'a> = (&'a str, Vec<(&'a str, &'a str)>, &'a str);

    // The HTTP secret gate, over plaintext.
    let plain = Source::boot(&data, &outbox, &[TLS_OFF]);
    let secret_cases: Vec<Case> = vec![
        (
            "no secret",
            vec![TLS_OFF, ("NANOBPMN_CLUSTER_SECRET", "")],
            "missing or wrong cluster secret",
        ),
        (
            "wrong secret",
            vec![
                TLS_OFF,
                ("NANOBPMN_CLUSTER_SECRET", "not-the-secret-0123456789"),
            ],
            "missing or wrong cluster secret",
        ),
    ];
    for (name, env, want) in secret_cases {
        let (code, _, stderr) = run(standby(&plain.standby_url, &dest, &[], &env));
        assert_ne!(code, 0, "{name} is refused");
        assert!(stderr.contains(want), "{name}: {stderr}");
        assert!(!dest.exists(), "{name}: nothing written");
    }
    drop(plain);

    let source = Source::boot(&data, &outbox, &[]);
    let url = source.standby_url.clone();
    // Under auto mTLS: no secret fails at boot, a wrong one at the handshake.
    let (code, _, stderr) = run(standby(
        &url,
        &dest,
        &[],
        &[("NANOBPMN_CLUSTER_SECRET", "")],
    ));
    assert_ne!(code, 0, "auto mTLS without a secret is refused");
    assert!(stderr.contains("NANOBPMN_CLUSTER_SECRET"), "{stderr}");
    assert!(
        !dest.exists(),
        "auto mTLS without a secret: nothing written"
    );
    let (code, _, stderr) = run(standby(
        &url,
        &dest,
        &[],
        &[("NANOBPMN_CLUSTER_SECRET", "not-the-secret-0123456789")],
    ));
    assert_ne!(
        code, 0,
        "auto mTLS with a wrong secret is refused: {stderr}"
    );
    assert!(
        !dest.exists(),
        "auto mTLS with a wrong secret: nothing written"
    );

    let cases: Vec<Case> = vec![
        (
            "partitions",
            vec![("NANOBPMN_PARTITIONS", "2")],
            "NANOBPMN_PARTITIONS differs",
        ),
        (
            "durability",
            vec![("NANOBPMN_DURABILITY", "async")],
            "NANOBPMN_DURABILITY differs",
        ),
        (
            "compression",
            vec![("NANOBPMN_JOURNAL_COMPRESS", "1")],
            "NANOBPMN_JOURNAL_COMPRESS differs",
        ),
    ];
    for (name, env, want) in cases {
        let (code, _, stderr) = run(standby(&url, &dest, &[], &env));
        assert_ne!(code, 0, "{name} is refused");
        assert!(stderr.contains(want), "{name}: {stderr}");
        assert!(!dest.exists(), "{name}: nothing written");
    }
    drop(source);

    // A source newer than the standby.
    let newer = Source::boot(
        &data,
        &outbox,
        &[("NANOBPMN_DEBUG_STANDBY_RELEASE", "999.0.0")],
    );
    let (code, _, stderr) = run(standby(&newer.standby_url, &dest, &[], &[]));
    assert_ne!(code, 0);
    assert!(stderr.contains("newer than this standby"), "{stderr}");
    assert!(!dest.exists());
    drop(newer);

    // A source with no secret configured refuses every attach.
    // (Plaintext: under auto mTLS such a source could not boot at all.)
    let open = Source::boot(&data, &outbox, &[TLS_OFF, ("NANOBPMN_CLUSTER_SECRET", "")]);
    let (code, _, stderr) = run(standby(&open.standby_url, &dest, &[], &[TLS_OFF]));
    assert_ne!(code, 0);
    assert!(
        stderr.contains("the source has no cluster secret"),
        "{stderr}"
    );
    assert!(!dest.exists());
}

/// When the newest finished snapshot of a data directory was written, if any.
/// `snapshot.<position>.tmp` is one still being written, so it does not count.
fn newest_snapshot(dir: &Path) -> Option<SystemTime> {
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with("snapshot.") && n.ends_with(".bin")
        })
        .filter_map(|e| e.metadata().and_then(|m| m.modified()).ok())
        .max()
}

#[test]
fn an_unfinished_snapshot_is_not_the_newest_snapshot() {
    let scratch = Scratch::new("newest-snapshot");
    std::fs::create_dir_all(&scratch.0).unwrap();
    std::fs::write(scratch.0.join("snapshot.7.tmp"), b"partial").unwrap();
    assert_eq!(newest_snapshot(&scratch.0), None);
    std::fs::write(scratch.0.join("snapshot.7.bin"), b"whole").unwrap();
    assert!(newest_snapshot(&scratch.0).is_some());
}

/// Every sealed and active journal segment of a data directory, in bytes.
fn journal_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("journal."))
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n == "journal.jsonl" || (n.starts_with("journal.seg.") && n.ends_with(".jsonl"))
        })
        .map(|e| e.metadata().map_or(0, |m| m.len()))
        .sum()
}

/// Under load, with a restart in the middle, the following standby ends
/// with the source's journal records (no gap, no repeat), the source's
/// engine state, and the source's history row for row, dates included
/// (each batch was projected with the source's time).
#[test]
fn a_following_standby_matches_the_source_under_load() {
    follows_under_load("follow", &[]);
}

/// The same with the lean snapshot's variable store: the tail's events carry
/// the variable values, so the standby needs no tail of `var-store.sqlite`.
#[test]
fn a_following_standby_matches_a_lean_source_under_load() {
    follows_under_load("follow-lean", &[("NANOBPMN_LEAN_SNAPSHOT", "1")]);
}

/// The same with variable spill parking payloads in `var-spill.sqlite`: the
/// events carry the values, so the spill cache needs no tail of its own.
#[test]
fn a_following_standby_matches_a_spilling_source_under_load() {
    follows_under_load(
        "follow-spill",
        &[
            ("NANOBPMN_VAR_SPILL", "1"),
            ("NANOBPMN_VAR_SPILL_BUDGET", "1"),
        ],
    );
}

/// Instances parked on a job with variables, one of them large.
fn load_variables(port: u16, n: usize) {
    let blob = "v".repeat(8 * 1024);
    for i in 0..n {
        let body =
            format!(r#"{{"processDefinitionId":"demo","variables":{{"i":{i},"blob":"{blob}"}}}}"#);
        let (status, resp) = request(port, "POST", "/v2/process-instances", Some(&body)).unwrap();
        assert_eq!(status, 200, "create with variables: {resp}");
    }
}

fn follows_under_load(tag: &str, env: &[(&str, &str)]) {
    let scratch = Scratch::new(tag);
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    let mut source = Source::boot(&data, &outbox, env);
    load(source.port, 30, 15);
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], env));
    assert_eq!(code, 0, "standby attach: {stderr}");

    // Follow while the source keeps taking load, then kill the follower
    // mid-stream and load more while it is down.
    let follower = ServerGuard::new(
        follow(&source.standby_url, &dest, &[], env)
            .spawn()
            .unwrap(),
    );
    for _ in 0..4 {
        load(source.port, 10, 6);
        load_variables(source.port, 3);
    }
    std::thread::sleep(Duration::from_millis(300));
    drop(follower);
    load(source.port, 10, 6);

    if env.iter().any(|(k, _)| *k == "NANOBPMN_VAR_SPILL") {
        // The source really parked payloads out of its engine state.
        let started = Instant::now();
        let spilled = || -> i64 {
            rusqlite::Connection::open_with_flags(
                data.join("var-spill.sqlite"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .and_then(|c| c.query_row("SELECT COUNT(*) FROM spill", [], |r| r.get(0)))
            .unwrap_or(0)
        };
        while spilled() == 0 {
            assert!(started.elapsed() < BUDGET, "the source never spilled");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    // The restarted follower resumes from its own position and catches up.
    let (code, stdout, stderr) = run(follow(
        &source.standby_url,
        &dest,
        &["--until-caught-up"],
        env,
    ));
    assert_eq!(code, 0, "standby follow: {stderr}");
    let last = stdout
        .lines()
        .rev()
        .find(|l| l.starts_with("STANDBY_LAG "))
        .expect("lag reported");
    assert!(last.contains(" events=0 "), "caught up: {last}");
    source.kill();

    // Journal: the same records, in order, nothing missing or repeated.
    let (src_engine, src) = seglog::recover(&data).unwrap();
    let (sb_engine, sb) = seglog::recover(&dest).unwrap();
    assert_eq!(sb.total_events, src.total_events, "same position");
    let records = |dir: &Path| -> Vec<nanobpmn_engine_core::Record> {
        let mut out = Vec::new();
        let mut segs: Vec<PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                let n = p.file_name().unwrap().to_string_lossy().into_owned();
                n.starts_with("journal.seg.") && n.ends_with(".jsonl")
            })
            .collect();
        segs.sort();
        segs.push(dir.join("journal.jsonl"));
        for s in segs {
            out.extend(seglog::read_segment_records(&s).unwrap());
        }
        out
    };
    let (src_records, sb_records) = (records(&data), records(&dest));
    let tail = sb_records.len();
    assert!(tail > 0);
    assert_eq!(
        sb_records[..],
        src_records[src_records.len() - tail..],
        "the standby journaled the source's records"
    );

    // Engine state at the same position.
    assert_eq!(
        serde_json::to_value(sb_engine.snapshot()).unwrap(),
        serde_json::to_value(src_engine.snapshot()).unwrap(),
        "engine state"
    );

    // Each side copies completed instances into its terminal archive at its
    // own pace (#4534). A killed node resumes from its durable queue, so once
    // both queues are drained, the archived history is complete and equal.
    let (src_db, sb_db) = (
        data.join("read-model.sqlite"),
        dest.join("read-model.sqlite"),
    );
    let archived = [&src_db, &sb_db].map(|db| {
        let store = nanobpmn_read_model::ReadStore::open(Some(db)).unwrap();
        while store.drain_terminal_captures(1).unwrap() {}
        let archive = store.terminal_archive().unwrap().to_path_buf();
        let ended = store
            .process_instances()
            .iter()
            .filter(|i| i.state != nanobpmn_engine_core::ProcessInstanceState::Active)
            .count();
        drop(store);
        let rows = dump(&archive).remove("process_instances").unwrap();
        assert!(ended > 0, "the load ends instances");
        assert_eq!(rows.len(), ended, "every ended instance is archived");
        rows
    });
    assert_eq!(archived[0], archived[1], "archived history");

    // History at the same position, row for row, except the capture's own
    // bookkeeping: its progress names the store's archive file by a random
    // identity, and a standby that creates its own archive has another one.
    let [src_rm, sb_rm] = [&src_db, &sb_db].map(|db| {
        let mut tables = dump(db);
        let meta = tables.get_mut("meta").unwrap();
        meta.retain(|row| !row.starts_with("Text(\"terminal_capture_"));
        tables.remove("terminal_capture").unwrap();
        tables
    });
    let differing: Vec<&String> = src_rm
        .keys()
        .filter(|t| src_rm.get(*t) != sb_rm.get(*t))
        .collect();
    assert!(differing.is_empty(), "history differs in {differing:?}");
    assert!(
        src_rm
            .get("process_instances")
            .is_some_and(|r| r.len() >= 70),
        "history under load"
    );
}

/// A standby further behind than the source's hold budget is told to take
/// a new base copy (exit 3), and the source compacts past it: its journal
/// stays bounded instead of keeping every segment for the standby.
#[test]
fn a_standby_behind_the_hold_budget_is_told_to_recopy() {
    let scratch = Scratch::new("recopy");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    // The active segment counts against the hold, so the budget is several
    // segments: with less than one, a snapshot tick during the copy could
    // release the hold and refuse the attach. The load below still passes it.
    let hold_budget: u64 = 32 * 1024;
    let budget_env = hold_budget.to_string();
    let env = [
        ("NANOBPMN_STANDBY_HOLD_BYTES", budget_env.as_str()),
        ("NANOBPMN_JOURNAL_SEGMENT_BYTES", "8192"),
        ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "200"),
    ];
    let source = Source::boot(&data, &outbox, &env);
    load(source.port, 10, 5);
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");

    // The standby stays away while the source writes far past the budget.
    for _ in 0..6 {
        load(source.port, 20, 10);
    }
    // The hold is released and compaction moves on: the journal shrinks
    // back below what the standby would have pinned.
    // The source is idle from here on, so the journal cannot grow again.
    let started = Instant::now();
    while journal_bytes(&data) > hold_budget {
        assert!(
            started.elapsed() < BUDGET,
            "the source's journal stayed at {} bytes",
            journal_bytes(&data)
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    let (code, _, stderr) = run(follow(
        &source.standby_url,
        &dest,
        &["--until-caught-up"],
        &[],
    ));
    assert_eq!(code, 3, "told to take a new base copy: {stderr}");
    assert!(
        stderr.contains("standby must take a new base copy"),
        "{stderr}"
    );
    // A new attach after the release gets a fresh copy with a new hold, not
    // the cached copy it can no longer tail (#4455 review): it follows to
    // caught-up instead of being told to recopy again.
    let again = scratch.0.join("standby-again");
    let (code, _, stderr) = run(standby(&source.standby_url, &again, &[], &[]));
    assert_eq!(code, 0, "standby attach after release: {stderr}");
    let (code, _, stderr) = run(follow(
        &source.standby_url,
        &again,
        &["--until-caught-up"],
        &[],
    ));
    assert_eq!(code, 0, "follow after a fresh copy: {stderr}");
}

/// A source with an idle 32 KiB hold budget whose exporter is blocked: the
/// returned connection holds the read model's write lock (#4777).
fn source_past_the_budget(scratch: &Scratch, wait_ms: &str) -> (Source, rusqlite::Connection) {
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let env = [
        ("NANOBPMN_STANDBY_HOLD_BYTES", "32768"),
        ("NANOBPMN_JOURNAL_SEGMENT_BYTES", "8192"),
        ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "200"),
        ("NANOBPMN_DEBUG_STANDBY_BUDGET_WAIT_MS", wait_ms),
    ];
    let source = Source::boot(&data, &scratch.0.join("outbox"), &env);
    let blocker = block_read_model(&data);
    let started = Instant::now();
    while journal_bytes(&data) <= 2 * 32768 {
        assert!(started.elapsed() < BUDGET, "the journal never grew");
        load(source.port, 20, 1);
    }
    (source, blocker)
}

/// Holds the read model's write lock, so that the exporter cannot project.
fn block_read_model(data: &Path) -> rusqlite::Connection {
    let blocker = rusqlite::Connection::open(data.join("read-model.sqlite")).unwrap();
    blocker.busy_timeout(BUDGET).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    blocker
}

/// Whether the read model has yet to project what the newest snapshot covers.
fn behind_newest_snapshot(data: &Path) -> bool {
    basecopy::exported_position(&data.join("read-model.sqlite")).unwrap()
        < basecopy::latest_snapshot_covered(data).unwrap()
}

/// #4777: an attach while the source's exporter is further behind than the
/// hold budget waits for it, and then hands out a copy that can be followed.
#[test]
fn an_attach_waits_for_an_exporter_behind_the_hold_budget() {
    let scratch = Scratch::new("budget-wait");
    let (source, blocker) = source_past_the_budget(&scratch, "60000");
    let dest = scratch.0.join("standby");
    let attach = standby(&source.standby_url, &dest, &[], &[]);
    let attach = std::thread::spawn(move || run(attach));
    let log = scratch.0.join("source.log");
    let started = Instant::now();
    while !std::fs::read_to_string(&log)
        .unwrap()
        .contains("waiting for the read model before the base copy")
    {
        assert!(!attach.is_finished(), "{:?}", attach.join());
        assert!(started.elapsed() < BUDGET, "the attach never waited");
        std::thread::sleep(Duration::from_millis(50));
    }
    blocker.execute_batch("ROLLBACK").unwrap();
    let (code, _, stderr) = attach.join().unwrap();
    assert_eq!(code, 0, "standby attach: {stderr}");
    let caught_up = ["--until-caught-up"];
    let (code, _, stderr) = run(follow(&source.standby_url, &dest, &caught_up, &[]));
    assert_eq!(code, 0, "follow after the attach: {stderr}");
}

/// #4777: when the exporter does not catch up in time, the attach is refused
/// with the reason and what to do, no copy is taken, and a later one works.
#[test]
fn an_attach_past_the_hold_budget_is_refused() {
    let scratch = Scratch::new("budget-refusal");
    let (source, blocker) = source_past_the_budget(&scratch, "1000");
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 1, "refused: {stderr}");
    for part in [
        "events behind its journal",
        "past the hold budget of 32768 bytes",
        "Attach again once the read model has caught up",
    ] {
        assert!(stderr.contains(part), "{part:?} in {stderr}");
    }
    assert!(!scratch.0.join("outbox").exists(), "no copy was taken");

    blocker.execute_batch("ROLLBACK").unwrap();
    // The attach waits only 1 s here, so let the exporter catch up first.
    let started = Instant::now();
    let data = scratch.0.join("source");
    while journal_bytes(&data) > 32768 || behind_newest_snapshot(&data) {
        assert!(started.elapsed() < BUDGET, "the exporter never caught up");
        std::thread::sleep(Duration::from_millis(50));
    }
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "attach once caught up: {stderr}");
    let caught_up = ["--until-caught-up"];
    let (code, _, stderr) = run(follow(&source.standby_url, &dest, &caught_up, &[]));
    assert_eq!(code, 0, "follow after the attach: {stderr}");
}

/// #5070: an exporter within the hold budget can still be behind the newest
/// snapshot, which a base copy must hold. The attach is refused after the same
/// wait, also with the reason and what to do, and a later one works.
#[test]
fn an_attach_behind_the_newest_snapshot_is_refused() {
    let scratch = Scratch::new("snapshot-refusal");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let env = [
        ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "200"),
        ("NANOBPMN_DEBUG_STANDBY_BUDGET_WAIT_MS", "1000"),
    ];
    let source = Source::boot(&data, &scratch.0.join("outbox"), &env);
    let blocker = block_read_model(&data);
    load(source.port, 5, 1);
    let started = Instant::now();
    while !behind_newest_snapshot(&data) {
        assert!(started.elapsed() < BUDGET, "no snapshot after the block");
        std::thread::sleep(Duration::from_millis(20));
    }
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 1, "refused: {stderr}");
    for part in [
        "after a wait of 1 s",
        "events behind its journal",
        "A base copy must hold the newest snapshot",
        "Attach again once the read model has caught up",
    ] {
        assert!(stderr.contains(part), "{part:?} in {stderr}");
    }
    assert!(!scratch.0.join("outbox").exists(), "no copy was taken");

    blocker.execute_batch("ROLLBACK").unwrap();
    // The attach waits only 1 s here, so let the exporter catch up first.
    let started = Instant::now();
    while behind_newest_snapshot(&data) {
        assert!(started.elapsed() < BUDGET, "the exporter never caught up");
        std::thread::sleep(Duration::from_millis(50));
    }
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "attach once caught up: {stderr}");
}

/// #4777: a copy that the source's writes outgrow while it is taken is not
/// handed out. Without snapshots nothing compacts, so only the attach itself
/// can notice. After a snapshot the next attach takes a copy to follow.
#[test]
fn a_copy_outgrown_while_it_is_taken_is_refused() {
    let scratch = Scratch::new("budget-outgrown");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let outbox = scratch.0.join("outbox");
    let hold = scratch.0.join("hold");
    let budget = ("NANOBPMN_STANDBY_HOLD_BYTES", "32768");
    let env = [
        budget,
        ("NANOBPMN_DEBUG_BASE_COPY_HOLD", hold.to_str().unwrap()),
    ];
    let source = Source::boot(&data, &outbox, &env);
    load(source.port, 5, 2);
    let dest = scratch.0.join("standby");
    let attach = standby(&source.standby_url, &dest, &[], &[]);
    let attach = std::thread::spawn(move || run(attach));
    let started = Instant::now();
    while !hold.exists() {
        assert!(!attach.is_finished(), "{:?}", attach.join());
        assert!(started.elapsed() < BUDGET, "the copy never started");
        std::thread::sleep(Duration::from_millis(10));
    }
    let started = Instant::now();
    while journal_bytes(&data) <= 3 * 32768 {
        assert!(started.elapsed() < BUDGET, "the journal never grew");
        load(source.port, 20, 1);
    }
    std::fs::remove_file(&hold).expect("the copy was still held");
    let (code, _, stderr) = attach.join().unwrap();
    assert_eq!(code, 1, "refused: {stderr}");
    for part in [
        "while the base copy was taken",
        "past the hold budget of 32768 bytes",
        "Attach again at a quieter time",
    ] {
        assert!(stderr.contains(part), "{part:?} in {stderr}");
    }
    drop(source);

    let env = [budget, ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "200")];
    let source = Source::boot(&data, &outbox, &env);
    let started = Instant::now();
    while journal_bytes(&data) > 32768 {
        assert!(started.elapsed() < BUDGET, "the journal never shrank");
        std::thread::sleep(Duration::from_millis(50));
    }
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "attach after a snapshot: {stderr}");
    let caught_up = ["--until-caught-up"];
    let (code, _, stderr) = run(follow(&source.standby_url, &dest, &caught_up, &[]));
    assert_eq!(code, 0, "follow after the attach: {stderr}");
}

/// #4777: once a standby followed past its copy's start, the source may have
/// compacted what follows it. A new attach takes a new copy it can follow.
#[test]
fn an_attach_after_a_followed_copy_can_be_followed() {
    let scratch = Scratch::new("followed-copy");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let env = [
        ("NANOBPMN_JOURNAL_SEGMENT_BYTES", "8192"),
        ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "200"),
    ];
    let source = Source::boot(&data, &scratch.0.join("outbox"), &env);
    load(source.port, 10, 5);
    let caught_up = ["--until-caught-up"];
    let first = scratch.0.join("standby");
    let (code, stdout, stderr) = run(standby(&source.standby_url, &first, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let start = base_position(&stdout);
    load(source.port, 40, 20);
    let (code, _, stderr) = run(follow(&source.standby_url, &first, &caught_up, &[]));
    assert_eq!(code, 0, "first follow: {stderr}");
    // Compacted past the first copy: a snapshot sealed the journal after its
    // start, and no sealed segment from before it is left.
    let kept = || {
        std::fs::read_dir(&data).unwrap().flatten().any(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            name.strip_prefix("journal.seg.")
                .and_then(|n| n.strip_suffix(".jsonl"))
                .is_some_and(|n| n.parse::<u64>().unwrap() <= start)
        })
    };
    let started = Instant::now();
    while basecopy::latest_snapshot_covered(&data).unwrap() <= start || kept() {
        assert!(started.elapsed() < BUDGET, "never compacted past the copy");
        std::thread::sleep(Duration::from_millis(50));
    }

    let again = scratch.0.join("standby-again");
    let (code, _, stderr) = run(standby(&source.standby_url, &again, &[], &[]));
    assert_eq!(code, 0, "second attach: {stderr}");
    let (code, _, stderr) = run(follow(&source.standby_url, &again, &caught_up, &[]));
    assert_eq!(code, 0, "follow after the second attach: {stderr}");
}

/// #4455 review: a node and a follower never write one journal together.
/// While the data directory is held (as `standby follow` holds it), a node
/// started on it is refused and adds no record.
#[test]
fn a_node_is_refused_on_a_directory_a_follower_holds() {
    let tmp = Scratch::new("node-vs-follower");
    let data = tmp.0.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let held = basecopy_transfer::lock_data_dir(&data).unwrap();
    let out = common::server_command()
        .stderr(Stdio::piped())
        .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
        .env("PORT", "0")
        .stdin(Stdio::null())
        .output()
        .expect("run server");
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("already in use")
            || String::from_utf8_lossy(&out.stderr).contains("already in use"),
        "{out:?}"
    );
    assert_eq!(journal_bytes(&data), 0);
    drop(held);
}

/// #4455 review: a standby attached to one source journal never tails
/// another one served at the same URL with the same secret. The source is
/// restarted on a different data directory and a fresh attach installs a
/// hold there; the old standby is told to take a new base copy and its
/// journal is left unchanged.
#[test]
fn a_source_restarted_on_another_directory_refuses_the_old_standby() {
    let scratch = Scratch::new("journal-identity");
    let first = scratch.0.join("source-a");
    let second = scratch.0.join("source-b");
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();
    let mut source = Source::boot(&first, &scratch.0.join("outbox-a"), &[]);
    load(source.port, 5, 3);
    let old = scratch.0.join("standby-old");
    let (code, _, stderr) = run(standby(&source.standby_url, &old, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let url = source.standby_url.clone();
    source.kill();

    let addr = url.trim_start_matches("http://").to_string();
    let source = Source::boot(
        &second,
        &scratch.0.join("outbox-b"),
        &[("NANOBPMN_INTERNAL_ADDR", addr.as_str())],
    );
    assert_eq!(source.standby_url, url, "the same URL");
    load(source.port, 5, 3);
    let fresh = scratch.0.join("standby-fresh");
    let (code, _, stderr) = run(standby(&source.standby_url, &fresh, &[], &[]));
    assert_eq!(code, 0, "fresh attach: {stderr}");

    let before = journal_bytes(&old);
    let (code, _, stderr) = run(follow(&url, &old, &["--until-caught-up"], &[]));
    assert_eq!(code, 3, "told to take a new base copy: {stderr}");
    assert!(stderr.contains("different source journal"), "{stderr}");
    assert_eq!(journal_bytes(&old), before, "nothing appended");
}

/// #4543: a source that crashed and restarted on the same data directory
/// keeps its journal identity and reinstalls the standby's segment hold at
/// boot, before its first compaction. The standby attached before the crash
/// follows it to caught-up without a new base copy, although the restarted
/// source compacts aggressively, and ends with the source's records.
#[test]
fn a_standby_follows_a_source_restarted_on_the_same_directory() {
    let scratch = Scratch::new("source-restart");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    let compacting = [
        ("NANOBPMN_JOURNAL_SEGMENT_BYTES", "8192"),
        ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "200"),
    ];
    let mut source = Source::boot(&data, &outbox, &compacting);
    load(source.port, 10, 5);
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let (code, _, stderr) = run(follow(
        &source.standby_url,
        &dest,
        &["--until-caught-up"],
        &[],
    ));
    assert_eq!(code, 0, "follow before the crash: {stderr}");
    let copy = std::fs::metadata(outbox.join(basecopy::MANIFEST_NAME))
        .and_then(|m| m.modified())
        .unwrap();

    // The standby stays away while the source moves on, crashes, restarts
    // on the same directory and moves on further, compacting all along.
    load(source.port, 20, 10);
    let url = source.standby_url.clone();
    source.kill();
    let addr = url.trim_start_matches("http://").to_string();
    let mut env = compacting.to_vec();
    env.push(("NANOBPMN_INTERNAL_ADDR", addr.as_str()));
    let source = Source::boot(&data, &outbox, &env);
    assert_eq!(source.standby_url, url, "the same URL");
    // Wait for two snapshots written after the restart, with writes before
    // each: the tick of the first one compacted before the second began,
    // so the restored hold was really tested by a compaction.
    let mut since = SystemTime::now();
    for _ in 0..2 {
        load(source.port, 20, 10);
        let started = Instant::now();
        let newest = loop {
            if let Some(t) = newest_snapshot(&data).filter(|t| *t > since) {
                break t;
            }
            assert!(started.elapsed() < BUDGET, "no snapshot after the restart");
            std::thread::sleep(Duration::from_millis(100));
        };
        since = newest;
    }

    let (code, stdout, stderr) = run(follow(&url, &dest, &["--until-caught-up"], &[]));
    assert_eq!(code, 0, "follow after the source restarted: {stderr}");
    let last = stdout
        .lines()
        .rev()
        .find(|l| l.starts_with("STANDBY_LAG "))
        .expect("lag reported");
    assert!(last.contains(" events=0 "), "caught up: {last}");
    assert_eq!(
        std::fs::metadata(outbox.join(basecopy::MANIFEST_NAME))
            .and_then(|m| m.modified())
            .unwrap(),
        copy,
        "no new base copy was taken"
    );
    drop(source);
    let (_, src) = seglog::recover(&data).unwrap();
    let (_, sb) = seglog::recover(&dest).unwrap();
    assert_eq!(sb.total_events, src.total_events, "same position");
}

/// #4543 review: a standby attached to a source with only its boot records
/// is refused after the source restarts on the same directory with another
/// durability setting. (A served position of 0 is pinned by the
/// `source_state` unit test: a booted server always has boot records.)
#[test]
fn an_empty_source_restarted_with_another_durability_refuses_the_standby() {
    let scratch = Scratch::new("empty-restart");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    let mut source = Source::boot(&data, &outbox, &[]);
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let before = journal_bytes(&dest);
    let url = source.standby_url.clone();
    source.kill();
    let addr = url.trim_start_matches("http://").to_string();
    let env = [
        ("NANOBPMN_INTERNAL_ADDR", addr.as_str()),
        ("NANOBPMN_DURABILITY", "async"),
    ];
    let source = Source::boot(&data, &outbox, &env);
    assert_eq!(source.standby_url, url, "the same URL");
    let (code, stdout, stderr) = run(follow(&url, &dest, &["--until-caught-up"], &[]));
    assert_eq!(code, 3, "told to take a new base copy: {stdout}{stderr}");
    assert!(
        stderr.contains("attached to a different source journal"),
        "{stderr}"
    );
    assert_eq!(journal_bytes(&dest), before, "nothing appended");
    drop(source);
}

/// The files of `from` whose names start with one of `prefixes`, copied to
/// `to` in place of the ones there.
fn restore_files(from: &Path, to: &Path, prefixes: &[&str]) {
    let named = |dir: &Path| -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                let name = p.file_name().unwrap().to_string_lossy();
                p.is_file() && prefixes.iter().any(|x| name.starts_with(x))
            })
            .collect()
    };
    std::fs::create_dir_all(to).unwrap();
    for p in named(to) {
        std::fs::remove_file(p).unwrap();
    }
    let files = named(from);
    assert!(!files.is_empty(), "nothing to restore for {prefixes:?}");
    for p in files {
        std::fs::copy(&p, to.join(p.file_name().unwrap())).unwrap();
    }
}

/// A source crashes after its standby caught up, and the crash takes back the
/// files named by `lost` to an earlier point, as a power loss does to writes
/// that were not synced. The restarted source moves on past the standby's
/// position before the standby returns; it must not follow.
fn a_loss_of_served_state_needs_a_new_base_copy(tag: &str, lost: &[&str]) {
    let scratch = Scratch::new(tag);
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    let synced = scratch.0.join("synced");
    std::fs::create_dir_all(&data).unwrap();
    let mut source = Source::boot(&data, &outbox, &[]);
    let url = source.standby_url.clone();
    let addr = url.trim_start_matches("http://").to_string();
    let env = [("NANOBPMN_INTERNAL_ADDR", addr.as_str())];
    load(source.port, 5, 2);
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    source.kill();
    restore_files(&data, &synced, lost);

    let mut source = Source::boot(&data, &outbox, &env);
    load(source.port, 5, 2);
    let (code, _, stderr) = run(follow(&url, &dest, &["--until-caught-up"], &[]));
    assert_eq!(code, 0, "follow after a clean crash: {stderr}");
    let before = journal_bytes(&dest);
    source.kill();
    restore_files(&synced, &data, lost);

    // Boot twice: the loss shows only to the first one.
    let mut source = Source::boot(&data, &outbox, &env);
    load(source.port, 20, 10);
    source.kill();
    let source = Source::boot(&data, &outbox, &env);
    let (code, _, stderr) = run(follow(&url, &dest, &["--until-caught-up"], &[]));
    assert_eq!(code, 3, "told to take a new base copy: {stderr}");
    assert!(
        stderr.contains("attached to a different source journal"),
        "{stderr}"
    );
    assert_eq!(journal_bytes(&dest), before, "nothing appended");
    drop(source);
}

/// #4543 review: records served before their fsync (`async` durability) and
/// lost with the source's power are replaced by others.
#[test]
fn a_source_that_lost_served_records_refuses_the_standby() {
    a_loss_of_served_state_needs_a_new_base_copy(
        "lost-records",
        &["journal", "snapshot", "read-model.sqlite"],
    );
}

/// #4543 review: only the read model's last commits are lost, so the source
/// projects records it already served again, with new times.
#[test]
fn a_source_that_lost_served_projection_times_refuses_the_standby() {
    a_loss_of_served_state_needs_a_new_base_copy("lost-times", &["read-model.sqlite"]);
}

/// #4543 review: a standby whose projection was interrupted asks from its
/// read model's cursor, below its journal's end. A source that ends between
/// the two has other records than the standby kept, and must not be reported
/// as caught up with.
#[test]
fn a_source_behind_the_standby_journal_is_refused_after_an_interrupted_projection() {
    let scratch = Scratch::new("behind");
    let data = scratch.0.join("source");
    let outbox = scratch.0.join("outbox");
    std::fs::create_dir_all(&data).unwrap();
    let mut source = Source::boot(&data, &outbox, &[]);
    load(source.port, 5, 2);
    let dest = scratch.0.join("standby");
    let (code, stdout, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let b = base_position(&stdout);
    let projected = scratch.0.join("projected");
    restore_files(&dest, &projected, &["read-model.sqlite"]);
    load(source.port, 5, 2);
    let (code, _, stderr) = run(follow(
        &source.standby_url,
        &dest,
        &["--until-caught-up"],
        &[],
    ));
    assert_eq!(code, 0, "follow: {stderr}");
    let url = source.standby_url.clone();
    source.kill();
    restore_files(&projected, &dest, &["read-model.sqlite"]);

    // A source at the same address whose journal ends at the cursor.
    // port-owner: the `asked` thread. The port is leased to the killed source.
    let listener = std::net::TcpListener::bind(url.trim_start_matches("http://")).unwrap();
    let asked = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut first = String::new();
        reader.read_line(&mut first).unwrap();
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap() > 2 {
            line.clear();
        }
        let body = format!(r#"{{"head":{b},"lag_bytes":0,"batches":[],"records":[]}}"#);
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        first
    });
    // In plaintext, so the stand-in needs no cluster certificate.
    let plain = [("NANOBPMN_CLUSTER_TLS", "off")];
    let (code, stdout, stderr) = run(follow(&url, &dest, &["--until-caught-up"], &plain));
    let asked = asked.join().unwrap();
    assert!(asked.contains(&format!("after={b}&")), "{asked}");
    assert_eq!(code, 3, "told to take a new base copy: {stdout}{stderr}");
}

/// Uploads `content` as document `id` (#4454).
fn upload(port: u16, id: &str, content: &str) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(BUDGET)).unwrap();
    let body = format!(
        "--XX\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{id}.txt\"\r\n\
         Content-Type: text/plain\r\n\r\n{content}\r\n--XX--\r\n"
    );
    let req = format!(
        "POST /v2/documents?documentId={id} HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: multipart/form-data; boundary=XX\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert!(raw.starts_with("HTTP/1.1 201"), "upload {id}: {raw}");
}

fn delete_document(port: u16, id: &str) {
    let (status, body) =
        request(port, "DELETE", &format!("/v2/documents/{id}"), None).expect("delete");
    assert!((200..300).contains(&status), "delete {id}: {status} {body}");
}

/// Every document file in a store directory.
fn documents(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}

fn document_source(scratch: &Scratch, extra: &[(&str, &str)]) -> (Source, PathBuf) {
    let data = scratch.0.join("source");
    let store = scratch.0.join("documents");
    std::fs::create_dir_all(&data).unwrap();
    let mut env = vec![
        ("NANOBPM_DOCUMENT_STORE", "local"),
        ("NANOBPM_DOCUMENT_STORE_PATH", store.to_str().unwrap()),
    ];
    env.extend_from_slice(extra);
    let source = Source::boot(&data, &scratch.0.join("outbox"), &env);
    (source, store)
}

/// #4454: with uploads, deletions and same-id replacements going on before,
/// during and after the base copy, and a follower killed in between, the
/// standby ends with exactly the source's documents.
#[test]
fn a_following_standby_holds_the_source_documents_under_load() {
    let scratch = Scratch::new("documents");
    let (source, store) = document_source(&scratch, &[]);
    let port = source.port;
    load(port, 10, 5);
    for i in 0..20 {
        upload(port, &format!("early-{i}"), &format!("early {i}"));
    }

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let stop = std::sync::Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut n = 0;
            while !stop.load(Ordering::SeqCst) {
                upload(port, &format!("added-{n}"), &format!("added {n}"));
                if n > 0 {
                    delete_document(port, "replaced");
                }
                upload(port, "replaced", &format!("version {n}"));
                if n < 20 {
                    delete_document(port, &format!("early-{n}"));
                }
                if n % 3 == 0 {
                    delete_document(port, &format!("added-{n}"));
                }
                load(port, 1, 1);
                n += 1;
            }
            n
        })
    };
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let follower = ServerGuard::new(
        follow(&source.standby_url, &dest, &[], &[])
            .spawn()
            .unwrap(),
    );
    std::thread::sleep(Duration::from_secs(1));
    // Larger than one response of the document route.
    upload(port, "large", &"large ".repeat(1_500_000));
    std::thread::sleep(Duration::from_millis(500));
    drop(follower);
    std::thread::sleep(Duration::from_millis(500));
    stop.store(true, Ordering::SeqCst);
    let rounds = writer.join().unwrap();
    assert!(rounds > 3, "load during the attach: {rounds} rounds");

    let (code, stdout, stderr) = run(follow(
        &source.standby_url,
        &dest,
        &["--until-caught-up"],
        &[],
    ));
    assert_eq!(code, 0, "standby follow: {stderr}");
    let last = stdout
        .lines()
        .rev()
        .find(|l| l.starts_with("STANDBY_LAG "))
        .expect("lag reported");
    assert!(
        last.contains(" events=0 ") && last.ends_with(" documents=0"),
        "caught up: {last}"
    );
    let (ours, theirs) = (
        documents(&basecopy::documents_dir(&dest)),
        documents(&store),
    );
    assert_eq!(
        ours.keys().collect::<Vec<_>>(),
        theirs.keys().collect::<Vec<_>>(),
        "the same documents"
    );
    assert!(ours == theirs, "the same contents and metadata");
    assert!(theirs.contains_key("large.bin") && theirs.contains_key("replaced.bin"));
    assert!(!theirs.contains_key("added-0.bin"));
}

/// #4454: documents alone take a standby past the hold budget. The source
/// then frees what it held, and a new attach works.
#[test]
fn documents_past_the_hold_budget_need_a_new_base_copy() {
    let scratch = Scratch::new("documents-recopy");
    let (source, store) = document_source(&scratch, &[("NANOBPMN_STANDBY_HOLD_BYTES", "262144")]);
    upload(source.port, "first", "first");
    let dest = scratch.0.join("standby");
    let (code, _, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "standby attach: {stderr}");
    let held = || {
        std::fs::read_dir(&store)
            .unwrap()
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(".standby-tail-")
            })
            .count()
    };
    assert_eq!(held(), 1, "the change log only: the copy's links are gone");
    for i in 0..5 {
        upload(source.port, "big", &"b".repeat(100_000 + i));
        delete_document(source.port, "big");
    }
    let started = Instant::now();
    while held() > 0 {
        assert!(started.elapsed() < BUDGET, "held documents were not freed");
        std::thread::sleep(Duration::from_millis(50));
    }
    let (code, _, stderr) = run(follow(
        &source.standby_url,
        &dest,
        &["--until-caught-up"],
        &[],
    ));
    assert_eq!(code, 3, "told to take a new base copy: {stderr}");

    let again = scratch.0.join("standby-again");
    let (code, _, stderr) = run(standby(&source.standby_url, &again, &[], &[]));
    assert_eq!(code, 0, "attach after the release: {stderr}");
    let (code, _, stderr) = run(follow(
        &source.standby_url,
        &again,
        &["--until-caught-up"],
        &[],
    ));
    assert_eq!(code, 0, "follow after a fresh copy: {stderr}");
    assert!(documents(&basecopy::documents_dir(&again)) == documents(&store));
}
