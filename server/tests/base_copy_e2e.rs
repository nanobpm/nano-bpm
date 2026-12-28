//! Real-process tests of the base copy (#4329, ADR 0074 step I2).
//!
//! A real server is loaded over HTTP, `POST /debug/base-copy` writes a base
//! copy while the load runs, and the copy is checked against the source at
//! the copy's base position `B`: the engine state and every read-model
//! table. A second test kills the source in the middle of a copy.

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
use std::process::Child;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nano_server_storage::{basecopy, seglog};
use nanobpmn_engine_core::Engine;

/// Time budgets: from spawn to the reported port, and to a ready router.
const PORT_BUDGET: Duration = Duration::from_secs(30);
const READY_BUDGET: Duration = Duration::from_secs(30);
const IO_BUDGET: Duration = Duration::from_secs(30);

struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-basecopy-e2e-{tag}-{}-{nanos}-{}",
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

struct Server {
    child: Child,
    port: u16,
    reaped: bool,
}

impl Server {
    fn boot(data: &Path) -> Self {
        Self::boot_with(data, &[])
    }

    fn boot_with(data: &Path, env: &[(&str, &Path)]) -> Self {
        let mut command = common::server_command();
        for (k, v) in env {
            command.env(k, v);
        }
        command
            .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
            .env("PORT", "0")
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            // Disk-pressure admission is not under test: never let the host's
            // free space reject the load.
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            // No periodic checkpoint during the test: the source journal keeps
            // every event, so the reference engine at B is a plain replay.
            .env("NANOBPMN_SNAPSHOT_INTERVAL_MS", "3600000");
        let mut child = command.spawn().expect("spawn server");
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|n| n > 0) {
                if let Some(p) = line.trim().strip_prefix("LISTENING_PORT=")
                    && let Ok(p) = p.parse::<u16>()
                {
                    let _ = tx.send(p);
                }
                line.clear();
            }
        });
        let port = rx
            .recv_timeout(PORT_BUDGET)
            .expect("server reported a port");
        let server = Self {
            child,
            port,
            reaped: false,
        };
        let started = Instant::now();
        while request(port, "GET", "/v2/process-instances/0", None).is_none() {
            assert!(
                started.elapsed() < READY_BUDGET,
                "server never became ready"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        server
    }

    fn call(&self, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        request(self.port, method, path, body).expect("request")
    }

    /// Kills and reaps the server once: a second call (e.g. `Drop` after an
    /// explicit kill) must not signal a process-group id that may be reused.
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

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(IO_BUDGET)).ok()?;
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

fn create_instance(server: &Server) {
    create_instance_on(server.port);
}

fn create_instance_on(port: u16) {
    let (status, body) = request(
        port,
        "POST",
        "/v2/process-instances",
        Some(r#"{"processDefinitionId":"demo"}"#),
    )
    .expect("create request");
    assert_eq!(status, 200, "create instance: {body}");
}

/// Activates and completes up to `n` `demo-work` jobs.
fn complete_jobs(server: &Server, n: usize) {
    complete_jobs_on(server.port, n);
}

fn complete_jobs_on(port: u16, n: usize) {
    let call = |method: &str, path: &str, body: Option<&str>| {
        request(port, method, path, body).expect("request")
    };
    let body = format!(
        r#"{{"type":"demo-work","maxJobsToActivate":{n},"timeout":60000,"requestTimeout":-1}}"#
    );
    let (status, resp) = call("POST", "/v2/jobs/activation", Some(&body));
    assert_eq!(status, 200, "activation: {resp}");
    let json: serde_json::Value = serde_json::from_str(&resp).unwrap();
    for job in json["jobs"].as_array().unwrap() {
        let key = job["jobKey"].as_str().unwrap();
        let (status, resp) = call("POST", &format!("/v2/jobs/{key}/completion"), Some("{}"));
        assert!(
            (200..300).contains(&status),
            "complete {key}: {status} {resp}"
        );
    }
}

/// `POST /debug/base-copy`, parsed into its `key=value` fields.
fn base_copy(server: &Server, dest: &Path) -> (u16, BTreeMap<String, String>, String) {
    let (status, body) = server.call(
        "POST",
        &format!("/debug/base-copy?dest={}", dest.display()),
        None,
    );
    let fields = body
        .split_whitespace()
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    (status, fields, body)
}

/// Load on its own connections until `stop`: new instances and completed jobs.
fn spawn_load(port: u16, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<u64> {
    std::thread::spawn(move || {
        let mut ops = 0;
        while !stop.load(Ordering::Relaxed) {
            create_instance_on(port);
            complete_jobs_on(port, 1);
            ops += 1;
        }
        ops
    })
}

/// Every row of every table of a SQLite file, sorted per table.
fn dump(db: &Path) -> BTreeMap<String, (Vec<String>, Vec<String>)> {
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
            let names: Vec<String> = stmt.column_names().map(str::to_string).collect();
            let cols = stmt.column_count();
            let rows: Vec<String> = stmt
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
            (t, (names, rows))
        })
        .map(|(t, (names, mut rows))| {
            rows.sort();
            (t, (names, rows))
        })
        .collect()
}

/// The copy taken under load is the source at `B`: the engine state is the
/// replay of the source's first `B` journal events, and the read model is the
/// source's read model as it stood at `B`: the server writes a reference of
/// its read model under the copy barrier, and every table of the copy equals
/// it row for row, with no exemption for rows the load touched later.
#[test]
fn a_base_copy_taken_under_load_recovers_the_source_at_b() {
    let scratch = Scratch::new("under-load");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let reference_db = scratch.0.join("reference.sqlite");
    let mut server = Server::boot_with(
        &data,
        &[("NANOBPMN_DEBUG_BASE_COPY_REFERENCE", &reference_db)],
    );
    // History with end dates before the copy.
    for _ in 0..40 {
        create_instance(&server);
    }
    complete_jobs(&server, 20);

    let stop = Arc::new(AtomicBool::new(false));
    let load = spawn_load(server.port, Arc::clone(&stop));
    std::thread::sleep(Duration::from_millis(300));
    let dest = scratch.0.join("copy");
    let (status, fields, body) = base_copy(&server, &dest);
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::Relaxed);
    let ops = load.join().unwrap();
    assert_eq!(status, 200, "base copy: {body}");
    eprintln!("base copy under load: {body}");
    assert!(ops > 0, "the load ran");
    let b: u64 = fields["base_position"].parse().unwrap();

    // A node whose configuration opens other stores than the copied ones is
    // refused, and the copy stays adoptable (the recovery below adopts it).
    let listing_before = listing(&dest);
    let other_db = dest.join("history.sqlite").display().to_string();
    for (key, value) in [
        ("NANOBPMN_READ_DB", other_db.as_str()),
        ("NANOBPMN_JOURNAL_SEGMENTED", "0"),
        ("NANOBPMN_PARTITIONS", "2"),
        (
            "NANOBPMN_NODES",
            "http://127.0.0.1:18081,http://127.0.0.1:18082",
        ),
    ] {
        let status = common::server_command()
            .env("NANOBPMN_JOURNAL", dest.join("journal.jsonl"))
            .env("NANOBPMN_NODE_ID", "0")
            .env("PORT", "0")
            .env(key, value)
            .stdout(std::process::Stdio::null())
            .status()
            .expect("run a node with another configuration");
        assert_eq!(status.code(), Some(2), "{key}={value} is refused");
        assert_eq!(listing(&dest), listing_before, "and nothing is changed");
    }

    // The copy is verified and recovers to exactly B.
    let (engine, recovery, manifest) = basecopy::recover_base_copy(&dest, None).unwrap();
    assert_eq!(recovery.total_events, b);
    assert_eq!(manifest.base_position, b);

    // Stop the source and read its whole journal: the engine at B is the
    // replay of its first B events.
    server.kill();
    let (_, source) = seglog::recover(&data).unwrap();
    assert_eq!(source.first_index, 0, "no compaction in this run");
    assert!(source.total_events > b, "the load wrote past B");
    let reference = Engine::replay(source.events[..b as usize].iter().cloned());
    assert_eq!(
        serde_json::to_value(engine.snapshot()).unwrap(),
        serde_json::to_value(reference.snapshot()).unwrap(),
        "engine state at B"
    );

    // Every read-model table of the copy is the source's read model at B.
    let copy_tables = dump(&dest.join("read-model.sqlite"));
    assert!(
        copy_tables
            .get("process_instances")
            .is_some_and(|(_, r)| !r.is_empty()),
        "history copied"
    );
    assert_eq!(
        copy_tables,
        dump(&reference_db),
        "the read model at B, row for row"
    );

    // A node starts on the copy and serves its history.
    let on_copy = Server::boot(&dest);
    let (status, body) = on_copy.call(
        "POST",
        "/v2/process-instances/search",
        Some(r#"{"page":{"limit":1}}"#),
    );
    assert_eq!(status, 200, "{body}");
}

/// A node with several partitions (#4343): the copy taken under load holds
/// every partition at one journal position. It recovers from the source's
/// journal up to there, each read-model shard is the source's as it stood
/// there, and only a node with as many partitions starts on the copy.
#[test]
fn a_base_copy_of_several_partitions_recovers_each_at_its_base() {
    const PARTITIONS: usize = 3;
    let scratch = Scratch::new("partitions");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let reference_db = scratch.0.join("reference.sqlite");
    let partitions = ("NANOBPMN_PARTITIONS", Path::new("3"));
    let mut server = Server::boot_with(
        &data,
        &[
            partitions,
            ("NANOBPMN_DEBUG_BASE_COPY_REFERENCE", &reference_db),
        ],
    );
    for _ in 0..40 {
        create_instance(&server);
    }
    complete_jobs(&server, 20);
    let stop = Arc::new(AtomicBool::new(false));
    let load = spawn_load(server.port, Arc::clone(&stop));
    std::thread::sleep(Duration::from_millis(300));
    let dest = scratch.0.join("copy");
    let (status, fields, body) = base_copy(&server, &dest);
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::Relaxed);
    assert!(load.join().unwrap() > 0, "the load ran");
    assert_eq!(status, 200, "base copy: {body}");
    let b: u64 = fields["base_position"].parse().unwrap();

    let listing_before = listing(&dest);
    let status = common::server_command()
        .env("NANOBPMN_JOURNAL", dest.join("journal.jsonl"))
        .env("NANOBPMN_PARTITIONS", "1")
        .env("PORT", "0")
        .stdout(std::process::Stdio::null())
        .status()
        .expect("run a node with one partition");
    assert_eq!(status.code(), Some(2), "another partition count is refused");
    assert_eq!(listing(&dest), listing_before, "and nothing is changed");

    let (recovery, manifest) =
        basecopy::recover_multi_base_copy(&dest, None, |_| Ok(None)).unwrap();
    assert_eq!(recovery.total_events, b);
    assert_eq!(manifest.partitions.len(), PARTITIONS);

    server.kill();
    let owned: Vec<u64> = (0..PARTITIONS as u64).collect();
    let source = seglog::recover_multi(&data, &owned, PARTITIONS, None).unwrap();
    assert_eq!(source.first_index, 0, "no compaction in this run");
    assert!(source.total_events > b, "the load wrote past B");
    assert_eq!(recovery.tagged[..], source.tagged[..b as usize]);
    assert_eq!(recovery.engines.len(), PARTITIONS);
    for base in &manifest.partitions {
        let p = base.partition;
        let events = source.tagged[..b as usize]
            .iter()
            .filter(|(q, _)| *q == p)
            .count() as u64;
        assert_eq!(events, base.base_position, "partition {p}");
        assert!(events > 0, "partition {p} took part");
        let shard = basecopy::shard_file(p);
        let copied = dump(&dest.join(&shard));
        assert!(
            copied
                .get("process_instances")
                .is_some_and(|(_, r)| !r.is_empty()),
            "history of partition {p} copied"
        );
        assert_eq!(
            copied,
            dump(&scratch.0.join(shard.replace("read-model", "reference"))),
            "the shard of partition {p} at its base, row for row"
        );
    }

    // A node with the source's partitions starts on the copy, serves its
    // history and takes new work.
    let on_copy = Server::boot_with(&dest, &[partitions]);
    let (status, body) = on_copy.call(
        "POST",
        "/v2/process-instances/search",
        Some(r#"{"page":{"limit":1}}"#),
    );
    assert_eq!(status, 200, "{body}");
    let found: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        found["page"]["totalItems"].as_u64().unwrap() >= 40,
        "{body}"
    );
    create_instance(&on_copy);
}

/// Killing the source in the middle of a copy leaves its directory valid,
/// releases the compaction hold (a new copy after the restart succeeds), and
/// the cut-off copy is refused: by verification, and by a node started on it,
/// before it opens any store.
#[test]
fn killing_the_source_during_a_copy_leaves_it_valid() {
    let scratch = Scratch::new("kill");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let hold = scratch.0.join("hold");
    let mut server = Server::boot_with(&data, &[("NANOBPMN_DEBUG_BASE_COPY_HOLD", &hold)]);
    for _ in 0..50 {
        create_instance(&server);
    }
    complete_jobs(&server, 25);
    let port = server.port;
    let dest = scratch.0.join("cut");
    let copier = {
        let dest = dest.clone();
        std::thread::spawn(move || {
            request(
                port,
                "POST",
                &format!("/debug/base-copy?dest={}", dest.display()),
                None,
            )
        })
    };
    // Kill at the barrier in the copy, not after a guessed delay.
    let started = Instant::now();
    while !hold.exists() {
        assert!(started.elapsed() < IO_BUDGET, "the copy reached its hold");
        std::thread::sleep(Duration::from_millis(10));
    }
    server.kill();
    let _ = copier.join();

    // The partial copy is refused.
    assert!(matches!(
        basecopy::verify_base_copy(&dest),
        Err(basecopy::BaseCopyError::Incomplete)
    ));
    assert!(matches!(
        basecopy::startup_check(&dest, None),
        Err(basecopy::BaseCopyError::Incomplete)
    ));
    let listing_before = listing(&dest);
    let mut on_cut = common::server_command();
    on_cut
        .env("NANOBPMN_JOURNAL", dest.join("journal.jsonl"))
        .env("PORT", "0")
        .stdout(std::process::Stdio::null());
    let status = on_cut.status().expect("run a node on the cut copy");
    assert_eq!(status.code(), Some(2), "a node refuses the cut copy");
    assert_eq!(listing(&dest), listing_before, "and changes nothing in it");

    // The source directory holds only classified files and recovers.
    assert_eq!(basecopy::unclassified(&data).unwrap(), Vec::<String>::new());
    let server = Server::boot(&data);
    create_instance(&server);
    let again = scratch.0.join("again");
    let (status, fields, body) = base_copy(&server, &again);
    assert_eq!(status, 200, "a copy after the restart: {body}");
    let b: u64 = fields["base_position"].parse().unwrap();
    let (_, recovery, _) = basecopy::recover_base_copy(&again, None).unwrap();
    assert_eq!(recovery.total_events, b);
}

/// Every file under `dir` with its length, sorted.
/// Every data file under `dir` with its size. The empty data-directory lock
/// file is left out: a node takes that lock before it validates the directory
/// (and so before it refuses it), and creating the lock changes no data.
fn listing(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() == nano_server_storage::basecopy_transfer::DATA_DIR_LOCK_NAME {
            continue;
        }
        let meta = entry.metadata().unwrap();
        if meta.is_dir() {
            out.extend(listing(&entry.path()));
        } else {
            out.push((entry.path(), meta.len()));
        }
    }
    out.sort();
    out
}
