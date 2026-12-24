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
        let mut command = common::server_command();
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
        .fold(BTreeMap::new(), |mut tables, (t, (names, rows))| {
            // The archiver moves terminal jobs from `jobs` to `jobs_cold`
            // (same columns) at any time: compare them as one table.
            let t = if t == "jobs_cold" {
                "jobs".to_string()
            } else {
                t
            };
            let entry: &mut (Vec<String>, Vec<String>) = tables.entry(t).or_default();
            entry.0 = names;
            entry.1.extend(rows);
            entry.1.sort();
            tables
        })
}

/// The copy taken under load is the source at `B`: the engine state is the
/// replay of the source's first `B` journal events, and the read model is the
/// source's read model as it stood at `B`. The source keeps running; its read
/// model is captured with a second base copy once the load has stopped and the
/// exporter has drained, and the rows the copy holds must all be in it
/// unchanged (dates included) unless a later event changed them.
#[test]
fn a_base_copy_taken_under_load_recovers_the_source_at_b() {
    let scratch = Scratch::new("under-load");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let mut server = Server::boot(&data);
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
    assert!(ops > 0, "the load ran");
    let b: u64 = fields["base_position"].parse().unwrap();

    // The copy is verified and recovers to exactly B.
    let (engine, recovery, manifest) = basecopy::recover_base_copy(&dest).unwrap();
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

    // Every read-model table of the copy against the source's read model at
    // B. The source's read model moved on past B, so bring it to the end of
    // its journal (restart; the exporter catches up), then compare row by
    // row: a row that differs, or exists on one side only, must belong to an
    // entity a journal event at or after B touched. Every other row, dates
    // included, is identical.
    let copy_tables = dump(&dest.join("read-model.sqlite"));
    assert!(
        copy_tables
            .get("process_instances")
            .is_some_and(|(_, r)| !r.is_empty()),
        "history copied"
    );
    let total = source.total_events;
    let restarted = Server::boot(&data);
    let started = Instant::now();
    while exported_position(&data.join("read-model.sqlite")) < total {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "exporter caught up"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(restarted);
    let source_tables = dump(&data.join("read-model.sqlite"));
    let touched = numbers_in(&source.events[b as usize..]);
    let mut compared = 0;
    for (table, (names, rows)) in &copy_tables {
        if table == "meta" {
            continue;
        }
        let empty = (Vec::new(), Vec::new());
        let (_, theirs) = source_tables.get(table).unwrap_or(&empty);
        // The entity a row belongs to: its process instance when the table
        // has one, else its own key (first column).
        let entity_col = names
            .iter()
            .position(|n| n == "process_instance_key")
            .or_else(|| names.iter().position(|n| n == "instance_key"))
            .unwrap_or(0);
        let only_copy = rows.iter().filter(|r| theirs.binary_search(r).is_err());
        let only_source = theirs.iter().filter(|r| rows.binary_search(r).is_err());
        for row in only_copy.chain(only_source) {
            let key = number_at(row, entity_col);
            assert!(
                key.is_some_and(|k| touched.contains(&k)),
                "table {table}: row {row} differs between the copy and the source at B (in copy: {}, in source: {})",
                rows.binary_search(row).is_ok(),
                theirs.binary_search(row).is_ok()
            );
        }
        compared += rows.len();
    }
    assert!(compared > 0);

    // A node starts on the copy and serves its history.
    let on_copy = Server::boot(&dest);
    let (status, body) = on_copy.call(
        "POST",
        "/v2/process-instances/search",
        Some(r#"{"page":{"limit":1}}"#),
    );
    assert_eq!(status, 200, "{body}");
}

fn exported_position(db: &Path) -> u64 {
    rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .and_then(|c| {
            c.query_row(
                "SELECT v FROM meta WHERE k = 'exported_position'",
                [],
                |r| r.get::<_, i64>(0),
            )
        })
        .map_or(0, |v| v as u64)
}

/// Every entity key (`*instance_key`, `job_key`) the JSON of `events` names.
fn numbers_in(events: &[nanobpmn_engine_core::Event]) -> std::collections::BTreeSet<i64> {
    fn walk(v: &serde_json::Value, out: &mut std::collections::BTreeSet<i64>) {
        match v {
            serde_json::Value::Array(a) => a.iter().for_each(|v| walk(v, out)),
            serde_json::Value::Object(o) => {
                for (k, v) in o {
                    if (k.ends_with("instance_key") || k == "job_key")
                        && let Some(i) = v.as_i64()
                    {
                        out.insert(i);
                    }
                    walk(v, out);
                }
            }
            _ => {}
        }
    }
    let mut out = std::collections::BTreeSet::new();
    for e in events {
        walk(&serde_json::to_value(e).unwrap(), &mut out);
    }
    out
}

/// The integer in column `col` of a dumped row.
fn number_at(row: &str, col: usize) -> Option<i64> {
    let first = row.split('|').nth(col)?;
    let digits: String = first
        .chars()
        .skip_while(|c| !c.is_ascii_digit() && *c != '-')
        .take_while(|c| c.is_ascii_digit() || *c == '-')
        .collect();
    digits.parse().ok()
}

/// Killing the source in the middle of a copy leaves its directory valid,
/// releases the compaction hold (a new copy after the restart succeeds), and
/// the cut-off copy is refused.
#[test]
fn killing_the_source_during_a_copy_leaves_it_valid() {
    let scratch = Scratch::new("kill");
    let data = scratch.0.join("source");
    std::fs::create_dir_all(&data).unwrap();
    let mut server = Server::boot(&data);
    for _ in 0..200 {
        create_instance(&server);
    }
    complete_jobs(&server, 100);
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
    std::thread::sleep(Duration::from_millis(20));
    server.kill();
    let _ = copier.join();

    // Whatever the cut left behind is either a complete copy or refused.
    match basecopy::verify_base_copy(&dest) {
        Ok(_) => basecopy::recover_base_copy(&dest).map(|_| ()).unwrap(),
        Err(e) => assert!(
            matches!(
                e,
                basecopy::BaseCopyError::Incomplete | basecopy::BaseCopyError::Corrupt(_)
            ),
            "{e}"
        ),
    }
    // The source directory holds only classified files and recovers.
    assert_eq!(basecopy::unclassified(&data).unwrap(), Vec::<String>::new());
    let server = Server::boot(&data);
    create_instance(&server);
    let again = scratch.0.join("again");
    let (status, fields, body) = base_copy(&server, &again);
    assert_eq!(status, 200, "a copy after the restart: {body}");
    let b: u64 = fields["base_position"].parse().unwrap();
    let (_, recovery, _) = basecopy::recover_base_copy(&again).unwrap();
    assert_eq!(recovery.total_events, b);
}
