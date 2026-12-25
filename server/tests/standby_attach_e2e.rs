//! Real-process tests of the standby attach (#4330, ADR 0074 step I2).
//!
//! A loaded single node runs as a standby source (`NANOBPMN_STANDBY_SOURCE=1`).
//! `standby attach` pulls its base copy over the internal listener and
//! recovers it while the source keeps serving; the standby then holds the
//! source's engine state and history at the copy's base position `B`. The
//! pull survives killing either process, or the connection, mid-copy. A
//! missing or wrong secret, a newer source and mismatched settings are each
//! refused with a clear error.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nano_server_storage::{basecopy, basecopy_transfer, seglog};
use nanobpmn_engine_core::Engine;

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
    child: Child,
    port: u16,
    standby_url: String,
    reaped: bool,
}

impl Source {
    fn boot(data: &Path, outbox: &Path, env: &[(&str, &str)]) -> Self {
        let mut command = common::server_command();
        command
            .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
            .env("PORT", "0")
            .env("NANOBPMN_STANDBY_SOURCE", "1")
            .env("NANOBPMN_STANDBY_OUTBOX", outbox)
            .env("NANOBPMN_INTERNAL_ADDR", "127.0.0.1:0")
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
        let mut child = command.spawn().expect("spawn source");
        let stdout = child.stdout.take().unwrap();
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
            child,
            port,
            standby_url: format!("http://{}", standby.unwrap()),
            reaped: false,
        }
    }

    fn kill(&mut self) {
        if self.reaped {
            return;
        }
        self.reaped = true;
        #[cfg(unix)]
        // SAFETY: the child leads its own process group (common::server_command).
        unsafe {
            libc::kill(-(self.child.id() as i32), libc::SIGKILL);
        }
        #[cfg(not(unix))]
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.kill();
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
    let mut command = Command::new(common::server_bin());
    command
        .args(["standby", "attach", "--source", source, "--data-dir"])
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

fn run(mut command: Command) -> (i32, String, String) {
    let out = command.output().expect("run standby attach");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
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

/// Killing the standby, the source, or the connection (the source going
/// away) mid-copy, then running again, resumes the pull and ends with a
/// copy that verifies and recovers.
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
    let mut child = standby(&source.standby_url, &dest, &slow, &[])
        .spawn()
        .unwrap();
    let started = Instant::now();
    while !partial(&dest) {
        assert!(started.elapsed() < BUDGET, "the pull started");
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    let _ = child.wait();
    assert!(matches!(
        basecopy::startup_check(&dest, None),
        Err(basecopy::BaseCopyError::Incomplete)
    ));

    // 2. Kill the source mid-copy (the standby's connection drops).
    let child = standby(&source.standby_url, &dest, &slow, &[])
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    source.kill();
    let out = child.wait_with_output().unwrap();
    assert_ne!(
        out.status.code(),
        Some(0),
        "a pull without its source fails"
    );
    assert!(matches!(
        basecopy::startup_check(&dest, None),
        Err(basecopy::BaseCopyError::Incomplete)
    ));

    // 3. Restart the source on the same data and outbox; the pull resumes
    //    the same copy and finishes.
    let source = Source::boot(&data, &outbox, &[]);
    let (code, stdout, stderr) = run(standby(&source.standby_url, &dest, &[], &[]));
    assert_eq!(code, 0, "resumed standby attach: {stderr}");
    // Only what was not on disk yet moved: the pull resumed the same copy.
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
    let b = base_position(&stdout);
    let (_, recovery) = seglog::recover(&dest).unwrap();
    assert_eq!(recovery.total_events, b);
    assert_eq!(
        dump(&dest.join("read-model.sqlite")),
        dump(&outbox.join("read-model.sqlite"))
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
