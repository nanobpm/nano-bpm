//! Real-process tests of the planned go-live (#4333, ADR 0074 sections 5 to 8).
//!
//! Each test runs the real server as the source and the real `standby`
//! commands. The crash tests `kill -9` one side at a named point of the
//! handover (`NANOBPMN_DEBUG_HANDOVER_CRASH`), check that at most one node can
//! serve at that moment, then run the documented recovery (start the source
//! again, run `standby go-live` again) and check that exactly one node leads
//! and every acknowledged instance is there once.

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nano_server_storage::handover::{self, Record};
use nano_server_storage::seglog;
use nanobpmn_engine_core::Event;

const BUDGET: Duration = Duration::from_secs(60);
const SECRET: &str = "go-live-e2e-secret-0123456789abcdef";
const LEADER: &str = "http://new.example.com";
const CRASH: &str = "NANOBPMN_DEBUG_HANDOVER_CRASH";

/// A source's and a standby's directories, removed at the end.
struct Pair {
    root: PathBuf,
    /// The source's internal listener, fixed so a restart is found again.
    internal: u16,
}

impl Pair {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "nanobpmn-go-live-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(root.join("source")).unwrap();
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let internal = free.local_addr().unwrap().port();
        Self { root, internal }
    }

    fn source_dir(&self) -> PathBuf {
        self.root.join("source")
    }

    fn standby_dir(&self) -> PathBuf {
        self.root.join("standby")
    }

    fn source(&self, env: &[(&str, &str)]) -> Node {
        let internal = format!("127.0.0.1:{}", self.internal);
        let outbox = self.root.join("outbox");
        let mut all = vec![
            ("NANOBPMN_STANDBY_SOURCE", "1"),
            ("NANOBPMN_STANDBY_OUTBOX", outbox.to_str().unwrap()),
            ("NANOBPMN_INTERNAL_ADDR", internal.as_str()),
        ];
        all.extend_from_slice(env);
        Node::boot(&self.source_dir(), &all)
    }

    fn command(&self, sub: &str, extra: &[&str], env: &[(&str, &str)]) -> Command {
        let mut command = Command::new(common::server_bin());
        command
            .args(["standby", sub, "--source"])
            .arg(format!("http://127.0.0.1:{}", self.internal))
            .arg("--data-dir")
            .arg(self.standby_dir())
            .args(extra)
            .env("NANOBPMN_CLUSTER_SECRET", SECRET)
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .envs(env.iter().copied())
            .stdin(Stdio::null());
        command
    }

    fn attach(&self) {
        let (code, _, err) = run(self.command("attach", &[], &[]));
        assert_eq!(code, 0, "attach: {err}");
    }

    fn go_live(&self, env: &[(&str, &str)]) -> (i32, String, String) {
        let args = ["--new-leader", LEADER, "--ready-ms", "50"];
        run(self.command("go-live", &args, env))
    }

    fn record(&self, dir: &Path) -> Option<Record> {
        handover::load(dir).unwrap()
    }

    /// Whether each directory may be served now, by its durable record.
    fn leaders(&self) -> (bool, bool) {
        let may = |dir: &Path| {
            let attached = dir.join("standby-attached.json").exists();
            handover::may_serve(self.record(dir).as_ref(), attached).is_ok()
        };
        (may(&self.source_dir()), may(&self.standby_dir()))
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn run(mut command: Command) -> (i32, String, String) {
    let out = command.output().expect("run a standby command");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// A server process. A source that fences itself restarts in place and
/// reports its port again.
struct Node {
    child: Child,
    ports: std::sync::mpsc::Receiver<u16>,
    port: u16,
}

impl Node {
    fn spawn(data: &Path, env: &[(&str, &str)]) -> Child {
        let mut command = common::server_command();
        command
            .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
            .env("PORT", "0")
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            .env("NANOBPMN_CLUSTER_SECRET", SECRET)
            .envs(env.iter().copied());
        command.spawn().expect("spawn the server")
    }

    fn boot(data: &Path, env: &[(&str, &str)]) -> Self {
        let mut child = Self::spawn(data, env);
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let (tx, ports) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            while out.read_line(&mut line).is_ok_and(|n| n > 0) {
                if let Some(p) = line.trim().strip_prefix("LISTENING_PORT=") {
                    let _ = tx.send(p.parse().unwrap());
                }
                line.clear();
            }
        });
        let port = ports.recv_timeout(BUDGET).expect("the server listens");
        let node = Self { child, ports, port };
        until("the server answers", || {
            request(node.port, "GET", "/v2/topology", "").is_some_and(|(s, _)| s != 404)
        });
        node
    }

    /// Waits for the restart after the fence.
    fn restarted(&mut self) {
        self.port = self.ports.recv_timeout(BUDGET).expect("it restarts fenced");
    }

    fn kill(&mut self) {
        // SAFETY: the child leads its own process group (common::server_command).
        unsafe {
            libc::kill(-(self.child.id() as i32), libc::SIGKILL);
        }
        let _ = self.child.wait();
    }

    /// Waits for a node that kills itself at a crash point.
    fn died(&mut self) {
        until("the crash point is reached", || {
            self.child.try_wait().unwrap().is_some()
        });
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            self.kill();
        }
    }
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < BUDGET, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn request(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BUDGET)).ok()?;
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).ok()?;
    let raw = String::from_utf8_lossy(&raw).into_owned();
    Some((raw.split_whitespace().nth(1)?.parse().ok()?, raw))
}

fn json(raw: &str) -> serde_json::Value {
    let body = raw.split_once("\r\n\r\n").unwrap().1;
    let body = match (body.find('{'), body.rfind('}')) {
        (Some(a), Some(b)) => &body[a..=b],
        _ => body,
    };
    serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {raw}"))
}

/// Creates one instance; its key when the server acknowledged it.
fn create(port: u16) -> Option<String> {
    let body = r#"{"processDefinitionId":"demo"}"#;
    let (status, raw) = request(port, "POST", "/v2/process-instances", body)?;
    (status == 200).then(|| {
        json(&raw)["processInstanceKey"]
            .as_str()
            .unwrap()
            .to_string()
    })
}

fn create_n(port: u16, n: usize) -> BTreeSet<String> {
    (0..n)
        .map(|_| create(port).expect("an acknowledged create"))
        .collect()
}

/// Activates up to `max` jobs and returns their keys.
fn activate(port: u16, max: usize, lock_ms: u64) -> BTreeSet<String> {
    let body = format!(
        r#"{{"type":"demo-work","maxJobsToActivate":{max},"timeout":{lock_ms},"requestTimeout":-1}}"#
    );
    let (status, raw) = request(port, "POST", "/v2/jobs/activation", &body).unwrap();
    assert_eq!(status, 200, "{raw}");
    json(&raw)["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| j["jobKey"].as_str().unwrap().to_string())
        .collect()
}

fn complete(port: u16, job: &str) -> u16 {
    let path = format!("/v2/jobs/{job}/completion");
    request(port, "POST", &path, "{}").unwrap().0
}

/// The instances the search API lists, one entry per listed item.
fn searched(port: u16) -> Vec<String> {
    let body = r#"{"page":{"limit":5000}}"#;
    let (status, raw) = request(port, "POST", "/v2/process-instances/search", body).unwrap();
    assert_eq!(status, 200, "{raw}");
    json(&raw)["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["processInstanceKey"].as_str().unwrap().to_string())
        .collect()
}

/// Every acknowledged instance is found, and nothing is listed twice.
fn holds_all(port: u16, acked: &BTreeSet<String>) {
    until("the search lists every acknowledged instance", || {
        let found: BTreeSet<String> = searched(port).into_iter().collect();
        acked.is_subset(&found)
    });
    let found = searched(port);
    let distinct: BTreeSet<&String> = found.iter().collect();
    assert_eq!(found.len(), distinct.len(), "an instance is listed twice");
}

/// The fenced source answers 503 and names the new leader.
fn is_fenced(port: u16) {
    let (status, raw) = request(port, "POST", "/v2/process-instances", "{}").unwrap();
    assert_eq!(status, 503, "{raw}");
    assert!(
        raw.contains(&format!("x-nano-new-leader: {LEADER}")),
        "{raw}"
    );
}

/// The server does not start on `dir`, and says why.
fn refuses_to_serve(dir: &Path) {
    let mut child = Node::spawn(dir, &[]);
    until("the server refuses to start", || {
        child.try_wait().unwrap().is_some()
    });
    assert_eq!(child.wait().unwrap().code(), Some(2));
}

/// Under load: no acknowledged write is lost, jobs handed out before the
/// switch stay locked and complete once on the new leader, keys do not
/// collide, search results match, and the old source stays fenced.
#[test]
fn a_go_live_under_load_moves_everything_once() {
    let pair = Pair::new("load");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 30);
    pair.attach();
    let locked = activate(source.port, 10, 600_000);
    assert_eq!(locked.len(), 10);

    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (port, stop) = (source.port, Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut keys = BTreeSet::new();
                while !stop.load(Ordering::Relaxed) {
                    match create(port) {
                        Some(key) => assert!(keys.insert(key)),
                        None => std::thread::sleep(Duration::from_millis(5)),
                    }
                }
                keys
            })
        })
        .collect();
    let (code, out, err) = pair.go_live(&[]);
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        acked.extend(w.join().unwrap());
    }
    assert_eq!(code, 0, "go-live: {err}");
    assert!(out.contains("STANDBY_LEADING"), "{out}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));

    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    let others = activate(leader.port, 5000, 600_000);
    assert!(
        others.is_disjoint(&locked),
        "a locked job was handed out again"
    );
    assert_eq!(others.len() + locked.len(), acked.len(), "one job each");
    for job in &locked {
        assert_eq!(complete(leader.port, job), 204);
        assert_ne!(complete(leader.port, job), 204, "completed twice");
    }
    let new = create_n(leader.port, 5);
    assert!(new.is_disjoint(&acked), "a key was given out twice");
    acked.extend(new);
    holds_all(leader.port, &acked);

    // The fence outlives a restart of the source.
    source.kill();
    let source = pair.source(&[]);
    is_fenced(source.port);

    // In the journals: one creation per instance, one completion per job.
    drop((source, leader));
    let (_, end) = seglog::recover(&pair.standby_dir()).unwrap();
    let (mut created, mut completed) = (BTreeSet::new(), BTreeSet::new());
    for e in &end.events {
        match e {
            Event::ProcessInstanceCreated { instance_key, .. } => {
                assert!(created.insert(*instance_key));
            }
            Event::JobCompleted { job_key, .. } => assert!(completed.insert(*job_key)),
            _ => {}
        }
    }
}

/// Runs one crash and its documented recovery. `on_source` picks the side
/// that dies at `point`; `fenced` is whether the fence was on disk by then.
fn crash(point: &str, on_source: bool, fenced: bool) {
    let pair = Pair::new(point);
    let env = [
        (CRASH, point),
        ("NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS", "3000"),
    ];
    let mut source = pair.source(if on_source { &env } else { &env[1..] });
    let mut acked = create_n(source.port, 5);
    pair.attach();
    acked.extend(create_n(source.port, 5));

    let first = if on_source {
        let args = ["--new-leader", LEADER, "--ready-ms", "50"];
        let mut command = pair.command("go-live", &args, &[]);
        let mut child = command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        source.died();
        // The reply is lost with the source; the standby must not lead.
        let (_, standby) = pair.leaders();
        assert!(
            !standby,
            "{point}: no fence proof, yet the standby may lead"
        );
        assert_eq!(
            matches!(pair.record(&pair.source_dir()), Some(Record::Fenced { .. })),
            fenced,
            "{point}"
        );
        // The documented recovery: start the source again.
        source = pair.source(&[]);
        let status = child.wait().unwrap();
        status.code()
    } else {
        let (code, _, err) = pair.go_live(&env[..1]);
        assert_eq!(code, -1, "{point}: killed, {err}");
        None
    };

    let (on_a, on_b) = pair.leaders();
    assert!(!(on_a && on_b), "{point}: two nodes may lead");
    assert_eq!(on_a, !fenced && first != Some(0), "{point}");
    if !on_b {
        refuses_to_serve(&pair.standby_dir());
    }
    if on_a {
        // Before the fence the source returns to service by itself.
        until("the source serves again", || {
            create(source.port).is_some_and(|k| acked.insert(k))
        });
    }

    // Run the command again: exactly one node leads.
    let (code, _, err) = pair.go_live(&[]);
    let (code, err) = if code == 0 {
        (code, err)
    } else {
        // An aborted attempt is told so once, then tails again.
        let (code, _, second) = pair.go_live(&[]);
        (code, format!("{err}\n{second}"))
    };
    assert_eq!(code, 0, "{point}: {err}");
    assert_eq!(pair.leaders(), (false, true), "{point}");
    until("the source is fenced", || {
        while let Ok(port) = source.ports.try_recv() {
            source.port = port;
        }
        request(source.port, "GET", "/v2/topology", "").is_some_and(|(s, _)| s == 503)
    });
    is_fenced(source.port);
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    acked.extend(create_n(leader.port, 1));
    holds_all(leader.port, &acked);
}

#[test]
fn source_killed_while_draining() {
    crash("source-draining", true, false);
}

#[test]
fn source_killed_before_the_fence_write() {
    crash("source-before-fence", true, false);
}

/// Also the lost fence reply: the fence is durable, the answer never left.
#[test]
fn source_killed_after_the_fence_before_the_reply() {
    crash("source-fenced", true, true);
}

#[test]
fn standby_killed_while_draining() {
    crash("standby-draining", false, false);
}

#[test]
fn standby_killed_after_it_applied() {
    crash("standby-applied", false, false);
}

#[test]
fn standby_killed_with_the_fence_proof() {
    crash("standby-fence-proof", false, true);
}

#[test]
fn standby_killed_after_it_recorded_the_lead() {
    crash("standby-leading", false, true);
}

/// A recorded fence proof is enough while the source is down.
#[test]
fn a_standby_with_the_proof_leads_without_the_source() {
    let pair = Pair::new("proof");
    let mut source = pair.source(&[]);
    let acked = create_n(source.port, 5);
    pair.attach();
    pair.go_live(&[(CRASH, "standby-fence-proof")]);
    source.kill();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
}

/// `--source-unreachable` needs the confirmation and a source that is gone.
#[test]
fn an_unreachable_source_needs_a_confirmed_stop() {
    let pair = Pair::new("unreachable");
    let mut source = pair.source(&[]);
    let acked = create_n(source.port, 5);
    pair.attach();
    let go = |extra: &[&str]| {
        let mut args = vec!["--new-leader", LEADER];
        args.extend_from_slice(extra);
        run(pair.command("go-live", &args, &[]))
    };
    let both = ["--source-unreachable", "--confirm-source-stopped"];
    assert_eq!(go(&both[..1]).0, 2, "no confirmation");
    let (code, _, err) = go(&both);
    assert_eq!(code, 1, "the source still answers: {err}");
    assert_eq!(pair.leaders(), (true, false));
    source.kill();
    let (code, _, err) = go(&both);
    assert_eq!(code, 0, "{err}");
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
}

/// The no-write rollback: the new node gives the lead up for good, then the
/// old source serves again. Killed between its steps, it still ends that way.
/// With a write on the new leader it is refused.
#[test]
fn a_rollback_without_writes_returns_the_lead() {
    let pair = Pair::new("rollback");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 5);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    source.kill();

    let proof = pair.root.join("release.json");
    let rollback = |sub: &str, dir: &Path, env: &[(&str, &str)]| {
        let mut command = Command::new(common::server_bin());
        command
            .args(["standby", sub, "--data-dir"])
            .arg(dir)
            .arg("--proof")
            .arg(&proof)
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .envs(env.iter().copied());
        run(command)
    };
    let (new, old) = (pair.standby_dir(), pair.source_dir());
    assert_eq!(
        rollback("rollback-resume", &old, &[]).0,
        1,
        "no release yet"
    );
    rollback("rollback-release", &new, &[(CRASH, "rollback-released")]);
    assert_eq!(pair.leaders(), (false, false));
    let (code, _, err) = rollback("rollback-release", &new, &[]);
    assert_eq!(code, 0, "{err}");
    refuses_to_serve(&new);
    let (code, _, err) = rollback("rollback-resume", &old, &[]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(pair.leaders(), (true, false));
    let source = pair.source(&[]);
    acked.extend(create_n(source.port, 1));
    holds_all(source.port, &acked);
}

#[test]
fn a_rollback_after_a_write_is_refused() {
    let pair = Pair::new("rollback-late");
    let source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let mut leader = Node::boot(&pair.standby_dir(), &[]);
    create_n(leader.port, 1);
    leader.kill();
    let mut command = Command::new(common::server_bin());
    command
        .args(["standby", "rollback-release", "--data-dir"])
        .arg(pair.standby_dir())
        .arg("--proof")
        .arg(pair.root.join("release.json"));
    let (code, _, err) = run(command);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("would lose"), "{err}");
    assert_eq!(pair.leaders(), (false, true));
}

/// Refused before anything is paused; the source serves on.
#[test]
fn a_source_with_a_local_document_store_is_refused() {
    let pair = Pair::new("documents");
    let mut source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    source.kill();
    let store = pair.root.join("documents");
    let source = pair.source(&[
        ("NANOBPM_DOCUMENT_STORE", "local"),
        ("NANOBPM_DOCUMENT_STORE_PATH", store.to_str().unwrap()),
    ]);
    let (code, _, err) = pair.go_live(&[]);
    assert_ne!(code, 0);
    assert!(
        err.contains("local store") || err.contains("document"),
        "{err}"
    );
    create_n(source.port, 1);
    assert_eq!(pair.leaders(), (true, false));
}
