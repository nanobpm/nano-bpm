//! Real-process tests of the planned go-live (#4333, ADR 0074 sections 5 to 8).
//!
//! Each test runs the real server as the source and the real `standby`
//! commands. The crash tests `kill -9` one side at a named point of the
//! handover (`NANOBPMN_DEBUG_HANDOVER_CRASH`), check that at most one node can
//! serve at that moment, then run the documented recovery (start the source
//! again, run `standby go-live` again) and check that exactly one node leads
//! and every acknowledged instance is there once.
//!
//! A killed process loses nothing it wrote. What a power loss would leave is
//! tested in [`power_loss`].
//!
//! The `cross_release_*` tests (#4568) run the source on an older build. They
//! are ignored unless `scripts/upgrade-harness.sh go-live-run` provides it
//! (`upgrade-harness.yml`, nightly and on merge batches).

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[cfg(target_os = "linux")]
mod power_loss;
mod server_guard;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use nano_server_storage::handover::{self, Record};
use nano_server_storage::seglog;
use nanobpmn_engine_core::Event;
use server_guard::ServerGuard;

const BUDGET: Duration = Duration::from_secs(60);
/// How long one command may run. A go-live under load drains and copies.
/// Less than the 180 s after which nextest kills the test.
const COMMAND_BUDGET: Duration = Duration::from_secs(90);
const SECRET: &str = "go-live-e2e-secret-0123456789abcdef";
const LEADER: &str = "http://new.example.com";
const CRASH: &str = "NANOBPMN_DEBUG_HANDOVER_CRASH";

/// A source's and a standby's directories, removed at the end.
struct Pair {
    root: PathBuf,
    /// The source's internal listener, fixed so a restart is found again.
    internal: u16,
    /// The binary that runs the source, `None` for this build. The standby is
    /// always this build.
    source_bin: Option<PathBuf>,
    /// Set for every server and command of this pair.
    env: Vec<(String, String)>,
}

impl Pair {
    fn new(tag: &str) -> Self {
        Self::with_source(tag, None)
    }

    fn with_source(tag: &str, source_bin: Option<PathBuf>) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "nanobpmn-go-live-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(root.join("source")).unwrap();
        let [internal] = ports::reserve_ports::<1>();
        Self {
            root,
            internal,
            source_bin,
            env: Vec::new(),
        }
    }

    fn source_dir(&self) -> PathBuf {
        self.root.join("source")
    }

    fn standby_dir(&self) -> PathBuf {
        self.root.join("standby")
    }

    fn source(&self, env: &[(&str, &str)]) -> Node {
        self.source_on(&self.source_dir(), env)
    }

    /// Serves `dir` at the source's address.
    fn source_on(&self, dir: &Path, env: &[(&str, &str)]) -> Node {
        self.with_source_env(env, |all| {
            Node::boot_with(self.source_bin.as_deref(), dir, all)
        })
    }

    /// Calls `run` with the settings of a source, and `env`.
    fn with_source_env<T>(
        &self,
        env: &[(&str, &str)],
        run: impl FnOnce(&[(&str, &str)]) -> T,
    ) -> T {
        let internal = format!("127.0.0.1:{}", self.internal);
        let outbox = self.root.join("outbox");
        let mut all = vec![
            ("NANOBPMN_STANDBY_SOURCE", "1"),
            ("NANOBPMN_STANDBY_OUTBOX", outbox.to_str().unwrap()),
            ("NANOBPMN_INTERNAL_ADDR", internal.as_str()),
        ];
        all.extend(self.shared_env());
        all.extend_from_slice(env);
        run(&all)
    }

    fn shared_env(&self) -> impl Iterator<Item = (&str, &str)> {
        self.env.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    fn command(&self, sub: &str, extra: &[&str], env: &[(&str, &str)]) -> Command {
        let mut command = common::server_command();
        command
            .args(["standby", sub, "--source"])
            .arg(format!("http://127.0.0.1:{}", self.internal))
            .arg("--data-dir")
            .arg(self.standby_dir())
            .args(extra)
            .env("NANOBPMN_CLUSTER_SECRET", SECRET)
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .envs(self.shared_env())
            .envs(env.iter().copied());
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

    /// Starts a go-live that the test does not wait for at once.
    fn start_go_live(&self) -> ServerGuard {
        let args = ["--new-leader", LEADER, "--ready-ms", "50"];
        let mut command = self.command("go-live", &args, &[]);
        command.stdout(Stdio::null()).stderr(Stdio::null());
        ServerGuard::new(command.spawn().expect("start a go-live"))
    }

    fn proof(&self) -> PathBuf {
        self.root.join("release.json")
    }

    /// Runs one half of a rollback on `dir`, each with its own side's binary.
    fn rollback(&self, sub: &str, dir: &Path, env: &[(&str, &str)]) -> (i32, String, String) {
        run(self.rollback_command(sub, dir, env))
    }

    fn rollback_command(&self, sub: &str, dir: &Path, env: &[(&str, &str)]) -> Command {
        let mut command = match &self.source_bin {
            Some(bin) if sub == "rollback-resume" => common::server_command_for(bin),
            _ => common::server_command(),
        };
        command
            .args(["standby", sub, "--data-dir"])
            .arg(dir)
            .arg("--proof")
            .arg(self.proof())
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .envs(self.shared_env())
            .envs(env.iter().copied());
        command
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

/// Runs `command` to its end. One that does not end in time (it hangs, or it
/// serves although it had to refuse) is killed and fails the test.
fn run(mut command: Command) -> (i32, String, String) {
    // Its own group, so the guard takes any descendants down with it. The
    // test runner's timeout does not reach that group, so the wait is bounded.
    command
        .process_group(0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = ServerGuard::new(command.spawn().expect("run a standby command"));
    finish(child, COMMAND_BUDGET)
}

/// Waits up to `budget` for `child`, whose output is piped, and ends its group.
fn finish(mut child: ServerGuard, budget: Duration) -> (i32, String, String) {
    // Read while it runs: a full pipe would keep it from exiting.
    let out = drain(child.child_mut().stdout.take().unwrap());
    let err = drain(child.child_mut().stderr.take().unwrap());
    let started = Instant::now();
    let status = loop {
        let status = child.exited();
        if status.is_some() || started.elapsed() > budget {
            break status;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    // Kills what is left of the group, so both pipes end.
    drop(child);
    let (out, err) = (out.join().unwrap(), err.join().unwrap());
    let Some(status) = status else {
        panic!("the command did not end within {budget:?}: {err}");
    };
    (status.code().unwrap_or(-1), out, err)
}

/// Reads `pipe` to its end in the background.
fn drain(mut pipe: impl Read + Send + 'static) -> JoinHandle<String> {
    std::thread::spawn(move || {
        let mut raw = Vec::new();
        pipe.read_to_end(&mut raw).unwrap();
        String::from_utf8_lossy(&raw).into_owned()
    })
}

/// A server process. A source that fences itself restarts in place and
/// reports its port again.
struct Node {
    /// `None` once killed.
    child: Option<ServerGuard>,
    ports: std::sync::mpsc::Receiver<u16>,
    port: u16,
}

impl Node {
    /// Runs `bin`, or this build for `None`.
    fn spawn(bin: Option<&Path>, data: &Path, env: &[(&str, &str)]) -> ServerGuard {
        let mut command = Self::command(bin, data, env);
        ServerGuard::new(command.spawn().expect("spawn the server"))
    }

    /// The server command for `bin`, or this build for `None`, on `data`.
    fn command(bin: Option<&Path>, data: &Path, env: &[(&str, &str)]) -> Command {
        let mut command = match bin {
            Some(bin) => common::server_command_for(bin),
            None => common::server_command(),
        };
        command
            .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
            .env("PORT", "0")
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            .env("NANOBPMN_CLUSTER_SECRET", SECRET)
            .envs(env.iter().copied());
        command
    }

    fn boot(data: &Path, env: &[(&str, &str)]) -> Self {
        Self::boot_with(None, data, env)
    }

    fn boot_with(bin: Option<&Path>, data: &Path, env: &[(&str, &str)]) -> Self {
        let mut child = Self::spawn(bin, data, env);
        let mut out = BufReader::new(child.child_mut().stdout.take().unwrap());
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
        let node = Self {
            child: Some(child),
            ports,
            port,
        };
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
        self.child = None;
    }

    /// Waits for a node that kills itself at a crash point.
    fn died(&mut self) {
        until("the crash point is reached", || {
            self.child.as_mut().unwrap().exited().is_some()
        });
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
    create_of(port, "demo")
}

fn create_of(port: u16, process: &str) -> Option<String> {
    let body = format!(r#"{{"processDefinitionId":"{process}"}}"#);
    let (status, raw) = request(port, "POST", "/v2/process-instances", &body)?;
    (status == 200).then(|| {
        json(&raw)["processInstanceKey"]
            .as_str()
            .unwrap()
            .to_string()
    })
}

fn create_n(port: u16, n: usize) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    add_new(
        &mut keys,
        (0..n).map(|_| create(port).expect("an acknowledged create")),
    );
    keys
}

/// Adds the keys of acknowledged creates to `acked`. Each must be new: a key
/// given out twice would count two creates as one and hide a lost instance.
fn add_new(acked: &mut BTreeSet<String>, keys: impl IntoIterator<Item = String>) {
    for key in keys {
        assert!(!acked.contains(&key), "key {key} was given out twice");
        acked.insert(key);
    }
}

/// Background threads that create instances until they are stopped. A test that
/// fails before it stops them does so on unwind, so none outlives its test.
struct Writers {
    stop: Arc<AtomicBool>,
    created: Arc<AtomicU64>,
    threads: Vec<JoinHandle<BTreeSet<String>>>,
}

impl Writers {
    fn start(n: usize, port: u16, process: &'static str, pause: Duration) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let created = Arc::new(AtomicU64::new(0));
        let threads = (0..n)
            .map(|_| {
                let (stop, created) = (Arc::clone(&stop), Arc::clone(&created));
                std::thread::spawn(move || {
                    let mut keys = BTreeSet::new();
                    while !stop.load(Ordering::Relaxed) {
                        // No answer or a 503 is the pause, or the fence.
                        if let Some(key) = create_of(port, process) {
                            add_new(&mut keys, [key]);
                            created.fetch_add(1, Ordering::Relaxed);
                        }
                        std::thread::sleep(pause);
                    }
                    keys
                })
            })
            .collect();
        Self {
            stop,
            created,
            threads,
        }
    }

    /// Stops them, and returns the keys of every acknowledged create.
    fn stop(mut self) -> BTreeSet<String> {
        self.stop.store(true, Ordering::Relaxed);
        let mut acked = BTreeSet::new();
        // One at a time: if a writer failed, `drop` still joins the others.
        while let Some(thread) = self.threads.pop() {
            add_new(&mut acked, thread.join().unwrap());
        }
        acked
    }
}

impl Drop for Writers {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

/// Activates up to `max` jobs and returns each one's key and instance.
fn activate(port: u16, max: usize, lock_ms: u64) -> Vec<(String, String)> {
    let body = format!(
        r#"{{"type":"demo-work","maxJobsToActivate":{max},"timeout":{lock_ms},"requestTimeout":-1}}"#
    );
    let (status, raw) = request(port, "POST", "/v2/jobs/activation", &body).unwrap();
    assert_eq!(status, 200, "{raw}");
    json(&raw)["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| {
            let key = |name: &str| j[name].as_str().unwrap().to_string();
            (key("jobKey"), key("processInstanceKey"))
        })
        .collect()
}

/// Every acknowledged instance has one of `found` (the key of a `what`, and its
/// instance), and no key or instance is there twice. An instance that is not
/// in `acked` is fine: its create was committed, but the reply was lost with
/// the source. Totals alone would let such an instance hide a lost one.
fn one_each(what: &str, found: &[(String, String)], acked: &BTreeSet<String>) {
    let (mut keys, mut instances) = (BTreeSet::new(), BTreeSet::new());
    for (key, instance) in found {
        assert!(keys.insert(key), "{what} {key} is there twice");
        assert!(instances.insert(instance), "{instance} has two {what}s");
    }
    for instance in acked {
        assert!(instances.contains(instance), "{instance} has no {what}");
    }
}

/// For a test whose every create was acknowledged (`create_n`): the node on
/// `port` hands out one job for each instance in `acked`, and no other.
fn hands_out_one_job_each(port: u16, acked: &BTreeSet<String>) {
    let jobs = activate(port, 5000, 600_000);
    one_each("job", &jobs, acked);
    assert_eq!(jobs.len(), acked.len(), "a job of an unknown instance");
}

fn complete(port: u16, job: &str) -> u16 {
    let path = format!("/v2/jobs/{job}/completion");
    request(port, "POST", &path, "{}").unwrap().0
}

/// The instances the search API lists, one entry per listed item.
fn searched(port: u16) -> Vec<String> {
    search(port, r#"{"page":{"limit":5000}}"#)
}

fn search(port: u16, body: &str) -> Vec<String> {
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

/// The node on `port` holds every write in `acked`, then takes a new one. In
/// this order: a node that lost writes may give their keys out again, and
/// would then seem to hold them.
fn holds_all_and_serves(port: u16, acked: &mut BTreeSet<String>) {
    holds_all(port, acked);
    until("it takes a new write", || {
        let Some(key) = create(port) else {
            return false;
        };
        assert!(acked.insert(key), "a key was given out twice");
        true
    });
    holds_all(port, acked);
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
fn refuses_to_serve(dir: &Path, env: &[(&str, &str)]) {
    refuses_to_serve_with(None, dir, env);
}

/// Returns what it said on stderr.
fn refuses_to_serve_with(bin: Option<&Path>, dir: &Path, env: &[(&str, &str)]) -> String {
    let (code, _, err) = run(Node::command(bin, dir, env));
    assert_eq!(code, 2, "{err}");
    err
}

/// Output longer than a pipe buffer does not keep a command from ending.
#[test]
fn a_command_may_say_more_than_a_pipe_holds() {
    let mut command = Command::new("sh");
    command.args([
        "-c",
        "head -c 1000000 /dev/zero; head -c 1000000 /dev/zero >&2; exit 2",
    ]);
    let (code, out, err) = run(command);
    assert_eq!((code, out.len(), err.len()), (2, 1_000_000, 1_000_000));
}

/// A command that does not end fails the test, and its whole group is killed.
#[test]
fn a_command_that_does_not_end_is_killed_with_its_group() {
    let mut command = Command::new("sleep");
    command
        .arg("30")
        .process_group(0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let hung = ServerGuard::new(command.spawn().unwrap());
    // The other member of the group is this test's own child, so the test can
    // reap it and read how it ended. If nothing kills it, it ends by itself.
    let mut member = Command::new("sleep")
        .arg("30")
        .process_group(hung.id() as i32)
        .spawn()
        .unwrap();
    // Reaped while the guard waits for the group to disappear.
    let member = std::thread::spawn(move || member.wait().unwrap());
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        finish(hung, Duration::from_millis(200))
    }));
    let status = member.join().unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL), "{status:?}");
    let message = *failed.unwrap_err().downcast::<String>().unwrap();
    assert!(message.contains("did not end within"), "{message}");
}

/// A test that fails while the writers run does not leave them running.
#[test]
fn writers_end_with_a_failing_test() {
    // A closed port: every create fails at once.
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    let writers = Writers::start(3, port, "demo", Duration::from_millis(5));
    let stop = Arc::clone(&writers.stop);
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _writers = writers;
        panic!("the test fails");
    }));
    assert!(failed.is_err());
    assert_eq!(Arc::strong_count(&stop), 1, "a writer still runs");
}

/// A writer that failed fails the test, and the others are still joined.
#[test]
fn a_failed_writer_does_not_leave_the_others_running() {
    let stop = Arc::new(AtomicBool::new(false));
    let failing = || std::thread::spawn(|| panic!("a writer fails"));
    let slow = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(5));
            }
            // Busy with its last request.
            std::thread::sleep(Duration::from_millis(300));
            BTreeSet::new()
        })
    };
    let writers = Writers {
        stop: Arc::clone(&stop),
        created: Arc::default(),
        // Whichever end is joined first, a failed one comes before the slow one.
        threads: vec![failing(), slow, failing()],
    };
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| writers.stop()));
    assert!(failed.is_err());
    assert_eq!(Arc::strong_count(&stop), 1, "a writer still runs");
}

/// Two writers that were given one key fail the test: one create is lost.
#[test]
fn a_key_given_to_two_writers_is_not_counted_once() {
    let writer = || std::thread::spawn(|| BTreeSet::from(["1".to_string()]));
    let writers = Writers {
        stop: Arc::default(),
        created: Arc::default(),
        threads: vec![writer(), writer()],
    };
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| writers.stop()));
    let message = *failed.unwrap_err().downcast::<String>().unwrap();
    assert!(message.contains("given out twice"), "{message}");
}

/// A create whose reply was lost may leave a job. A lost job, and a second one
/// for the same instance or under the same key, still fail the test.
#[test]
fn only_acknowledged_creates_must_have_a_job() {
    let check = |jobs: &[(&str, &str)]| {
        let own = |(job, instance): &(&str, &str)| (job.to_string(), instance.to_string());
        let jobs: Vec<_> = jobs.iter().map(own).collect();
        let acked = BTreeSet::from(["a".to_string(), "b".to_string()]);
        std::panic::catch_unwind(|| one_each("job", &jobs, &acked))
            .map_err(|e| *e.downcast::<String>().unwrap())
    };
    assert_eq!(check(&[("1", "a"), ("2", "b")]), Ok(()));
    assert_eq!(check(&[("1", "a"), ("2", "b"), ("3", "unacked")]), Ok(()));
    // As many jobs as acknowledged creates, yet one of those has none.
    for (jobs, why) in [
        ([("1", "a"), ("2", "unacked")], "b has no job"),
        ([("1", "a"), ("2", "a")], "a has two jobs"),
        ([("1", "a"), ("1", "b")], "job 1 is there twice"),
    ] {
        assert_eq!(check(&jobs), Err(why.to_string()));
    }
}

/// A rollback command dies with the test that runs it, also when the runner
/// kills the test, so that no guard is dropped.
#[test]
#[cfg(target_os = "linux")]
fn a_rollback_command_does_not_outlive_its_test() {
    let mut pair = Pair::new("orphan");
    // A source binary that hangs. A shell writes it: this process may fork
    // another test's child while it holds the file open, and the exec would
    // then fail with "text file busy".
    let bin = pair.root.join("hangs");
    let written = Command::new("sh")
        .args([
            "-c",
            "printf '#!/bin/sh\nexec sleep 30\n' > \"$0\" && chmod +x \"$0\"",
        ])
        .arg(&bin)
        .status()
        .unwrap();
    assert!(written.success());
    pair.source_bin = Some(bin);
    let mut command = pair.rollback_command("rollback-resume", &pair.source_dir(), &[]);
    // The death signal is tied to the thread that spawned the command.
    let mut child = std::thread::spawn(move || ServerGuard::new(command.spawn().unwrap()))
        .join()
        .unwrap();
    let started = Instant::now();
    until("the command ends", || child.exited().is_some());
    assert_eq!(child.exited().unwrap().signal(), Some(libc::SIGKILL));
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "it ended by itself"
    );
}

/// A source's port stays its own while the source is down: no other caller, and
/// no socket on an ephemeral port, can take it before the restart binds it.
#[test]
fn a_reserved_port_is_not_given_out_again() {
    let [a, b] = ports::reserve_ports::<2>();
    let [c] = ports::reserve_ports::<1>();
    assert!(a != b && b != c && a != c, "{a} {b} {c}");
    assert!([a, b, c].iter().all(|p| ports::LEASED.contains(p)));
    let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    assert!(!ports::LEASED.contains(&other.local_addr().unwrap().port()));
}

/// Under load: no acknowledged write is lost, jobs handed out before the
/// switch stay locked and complete once on the new leader, keys do not
/// collide, search results match, and the old source stays fenced.
#[test]
fn a_go_live_under_load_moves_everything_once() {
    let pair = Pair::new("load");
    go_live_under_load(&pair, true);
}

/// `same_schema`: both sides are one build, so their read models are equal
/// row for row. A newer standby may have migrated its own.
fn go_live_under_load(pair: &Pair, same_schema: bool) {
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 30);
    pair.attach();
    let mut jobs = activate(source.port, 10, 600_000);
    assert_eq!(jobs.len(), 10);
    let locked: Vec<String> = jobs.iter().map(|(job, _)| job.clone()).collect();

    let writers = Writers::start(3, source.port, "demo", Duration::from_millis(5));
    // The load is real: a background create is acknowledged after the attach
    // before the go-live starts, and the writers keep going through it.
    until("a background create is acknowledged", || {
        writers.created.load(Ordering::Relaxed) > 0
    });
    // The writers never let up, and on a slow machine they outrun the standby.
    // So the lag may not decide when the drain starts, only how long it takes.
    let args = [
        "--new-leader",
        LEADER,
        "--ready-ms",
        "50",
        "--max-lag-events",
        "100000000",
    ];
    let (code, out, err) = run(pair.command("go-live", &args, &[]));
    add_new(&mut acked, writers.stop());
    assert_eq!(code, 0, "go-live: {err}");
    assert!(out.contains("STANDBY_LEADING"), "{out}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
    if same_schema {
        // The history both sides hold at the fence is the same, row for row.
        let history = |dir: &Path| rows(&dir.join("read-model.sqlite"));
        let (old, new) = (history(&pair.source_dir()), history(&pair.standby_dir()));
        assert!(old["process_instances"].len() >= acked.len());
        for (table, rows) in &old {
            assert_eq!(Some(rows), new.get(table), "table {table}");
        }
    }

    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    jobs.extend(activate(leader.port, 5000, 600_000));
    one_each("job", &jobs, &acked);
    for job in &locked {
        assert_eq!(complete(leader.port, job), 204);
        assert_ne!(complete(leader.port, job), 204, "completed twice");
    }
    add_new(&mut acked, create_n(leader.port, 5));
    holds_all(leader.port, &acked);
    // The jobs handed out above stay locked or are completed, so this adds
    // only those of the new leader's own creates, or a job handed out twice.
    jobs.extend(activate(leader.port, 5000, 600_000));
    one_each("job", &jobs, &acked);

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

/// Every row of every table of a read model, sorted.
fn rows(db: &Path) -> std::collections::BTreeMap<String, Vec<String>> {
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
    let dump = |table: &String| {
        let mut stmt = conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
        let columns = stmt.column_count();
        let mut rows: Vec<String> = stmt
            .query_map([], |r| {
                (0..columns)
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
        rows
    };
    tables.iter().map(|t| (t.clone(), dump(t))).collect()
}

const TIMER_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" id="d" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="waits" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="wait" />
    <bpmn:intermediateCatchEvent id="wait"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:timerEventDefinition id="t"><bpmn:timeDuration xsi:type="bpmn:tFormalExpression">PT2S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="wait" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg"><bpmndi:BPMNPlane id="pl" bpmnElement="waits">
    <bpmndi:BPMNShape id="s1" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s2" bpmnElement="wait"><dc:Bounds x="190" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s3" bpmnElement="end"><dc:Bounds x="280" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="e1" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e2" bpmnElement="f2"><di:waypoint x="226" y="118" /><di:waypoint x="280" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// Timers that come due before, during and after the switch each fire once.
#[test]
fn timers_around_a_go_live_fire_once() {
    let pair = Pair::new("timers");
    let source = pair.source(&[]);
    let body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"waits.bpmn\"\r\n\
         Content-Type: application/xml\r\n\r\n{TIMER_BPMN}\r\n--b--\r\n"
    );
    let mut stream = TcpStream::connect(("127.0.0.1", source.port)).unwrap();
    let req = format!(
        "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: multipart/form-data; boundary=b\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
    pair.attach();

    let writers = Writers::start(1, source.port, "waits", Duration::from_millis(20));
    // Long enough for the first timers to fire on the source.
    std::thread::sleep(Duration::from_millis(3000));
    let (code, _, err) = pair.go_live(&[]);
    let acked = writers.stop();
    assert_eq!(code, 0, "{err}");

    let leader = Node::boot(&pair.standby_dir(), &[]);
    until(
        "every acknowledged instance completes on the new leader",
        || {
            let body = r#"{"filter":{"state":"COMPLETED"},"page":{"limit":5000}}"#;
            let completed = BTreeSet::from_iter(search(leader.port, body));
            acked.is_subset(&completed)
        },
    );
    drop(leader);
    let fence = match pair.record(&pair.standby_dir()) {
        Some(Record::Leading { ticket, .. }) => ticket.position as usize,
        other => panic!("{other:?}"),
    };
    let (_, end) = seglog::recover(&pair.standby_dir()).unwrap();
    assert_eq!(
        end.events.len() as u64,
        end.total_events,
        "the whole journal"
    );
    let mut fired = Vec::new();
    let mut before = 0;
    for (i, e) in end.events.iter().enumerate() {
        if let Event::TimerTriggered {
            timer_key,
            instance_key,
            ..
        } = e
        {
            fired.push((timer_key.to_string(), instance_key.to_string()));
            before += usize::from(i < fence);
        }
    }
    assert!(before > 0 && before < fired.len(), "timers on both sides");
    one_each("fired timer", &fired, &acked);
}

/// Two single nodes never write one history archive directory.
#[test]
fn two_nodes_never_share_an_archive() {
    let pair = Pair::new("archive");
    let archive = pair.root.join("archive");
    let env = [("NANOBPMN_HISTORY_ARCHIVE_DIR", archive.to_str().unwrap())];
    let (one, two) = (pair.root.join("one"), pair.root.join("two"));
    std::fs::create_dir_all(&one).unwrap();
    std::fs::create_dir_all(&two).unwrap();
    let first = Node::boot(&one, &env);
    let mut second = Node::spawn(None, &two, &env);
    until("the second node refuses to start", || {
        second.exited().is_some()
    });
    assert_eq!(second.exited().unwrap().code(), Some(2));
    drop(first);
    Node::boot(&two, &env);
}

/// Runs one crash and its documented recovery. `on_source` picks the side
/// that dies at `point`; `fenced` is whether the fence was on disk by then.
fn crash(point: &str, on_source: bool, fenced: bool) {
    crash_on(&Pair::new(point), point, on_source, fenced);
}

fn crash_on(pair: &Pair, point: &str, on_source: bool, fenced: bool) {
    let env = [
        (CRASH, point),
        ("NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS", "3000"),
    ];
    let mut source = pair.source(if on_source { &env } else { &env[1..] });
    let mut acked = create_n(source.port, 5);
    pair.attach();
    add_new(&mut acked, create_n(source.port, 5));

    let first = if on_source {
        let mut go_live = pair.start_go_live();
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
        // The standby has applied everything and only lacks the proof. The
        // source stays down until the go-live gave up, so that no answer can
        // hide a standby that leads once its wait is over. The other points
        // cover a source that is back while the go-live still asks.
        let gives_up = matches!(point, "source-before-fence" | "source-fenced");
        if !gives_up {
            source = pair.source(&[]);
        }
        until("the go-live ends", || go_live.exited().is_some());
        let code = go_live.exited().unwrap().code();
        if gives_up {
            assert_eq!(code, Some(5), "{point}");
            let record = pair.record(&pair.standby_dir());
            assert!(matches!(record, Some(Record::Applied { .. })), "{record:?}");
            refuses_to_serve(&pair.standby_dir(), &[]);
            // The documented recovery: start the source again.
            source = pair.source(&[]);
        }
        code
    } else {
        let (code, _, err) = pair.go_live(&env[..1]);
        assert_eq!(code, -1, "{point}: killed, {err}");
        None
    };

    let (on_a, on_b) = pair.leaders();
    assert!(!(on_a && on_b), "{point}: two nodes may lead");
    assert_eq!(on_a, !fenced && first != Some(0), "{point}");
    if !on_b {
        refuses_to_serve(&pair.standby_dir(), &[]);
    }
    if on_a {
        // Before the fence the source returns to service by itself.
        holds_all_and_serves(source.port, &mut acked);
    }

    finish_go_live(pair, &mut source, acked, point, on_source && on_a);
}

/// The documented recovery of an interrupted go-live, with the source running:
/// run the command again until exactly one node leads, with every write in
/// `acked` and one job for each. `may_reattach` is whether the source restarted
/// without a fence, so that the answer may also be a new copy.
fn finish_go_live(
    pair: &Pair,
    source: &mut Node,
    mut acked: BTreeSet<String>,
    point: &str,
    may_reattach: bool,
) {
    // Run the command again: exactly one node leads.
    let mut all = String::new();
    let mut code = -1;
    for _ in 0..3 {
        let (c, _, err) = pair.go_live(&[]);
        code = c;
        all += &err;
        match c {
            0 => break,
            // An aborted attempt is told so once, then tails again.
            1 => {}
            // A source that restarted without a fence keeps no segments for
            // the old copy, and cannot prove that it is not a backup of a
            // fenced one: the documented answer is a new copy.
            3 | 5 => {
                assert!(may_reattach, "{point}: {err}");
                std::fs::remove_dir_all(pair.standby_dir()).unwrap();
                pair.attach();
            }
            _ => panic!("{point}: {c} {err}"),
        }
    }
    let err = all;
    assert_eq!(code, 0, "{point}: {err}");
    assert_eq!(pair.leaders(), (false, true), "{point}");
    until("the source is fenced", || {
        while let Ok(port) = source.ports.try_recv() {
            source.port = port;
        }
        request(source.port, "GET", "/v2/topology", "").is_some_and(|(s, _)| s == 503)
    });
    is_fenced(source.port);
    let env: Vec<_> = pair.shared_env().collect();
    let leader = Node::boot(&pair.standby_dir(), &env);
    holds_all_and_serves(leader.port, &mut acked);
    // Not `hands_out_one_job_each`: `holds_all_and_serves` retries a create
    // without a reply, and that one may have left an instance with a job.
    one_each("job", &activate(leader.port, 5000, 600_000), &acked);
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

/// The fence is visible, but its name may not be on disk yet.
#[test]
fn source_killed_before_the_fence_is_synced() {
    crash("handover-renamed", true, true);
}

/// A restarted source that finds such a fence must not prove it before it is
/// on disk: a power loss could still take it back, with the standby leading.
#[test]
fn a_fence_that_cannot_be_synced_is_not_proven() {
    let pair = Pair::new("unsynced");
    let mut source = pair.source(&[(CRASH, "handover-renamed")]);
    let acked = create_n(source.port, 5);
    pair.attach();
    let mut go_live = pair.start_go_live();
    source.died();
    let internal = format!("127.0.0.1:{}", pair.internal);
    let mut restarted = Node::spawn(
        None,
        &pair.source_dir(),
        &[
            ("NANOBPMN_STANDBY_SOURCE", "1"),
            ("NANOBPMN_INTERNAL_ADDR", internal.as_str()),
            (CRASH, "handover-unsynced"),
        ],
    );
    until("the source refuses to start", || {
        restarted.exited().is_some()
    });
    assert_eq!(pair.leaders(), (false, false));
    source = pair.source(&[]);
    until("the go-live ends", || go_live.exited().is_some());
    // It may have given up waiting for the source; then it is run again.
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(pair.leaders(), (false, true));
    is_fenced(source.port);
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader.port, &acked);
}

/// Another source knows nothing of this standby's go-live: its answer must
/// not end one whose own source is already fenced.
#[test]
fn a_go_live_asks_only_its_own_source() {
    let mut pair = Pair::new("own-source");
    let other = Pair::new("other-source");
    let mut source = pair.source(&[(CRASH, "source-fenced")]);
    let _other = other.source(&[]);
    let acked = create_n(source.port, 5);
    pair.attach();
    let go_live = pair.start_go_live();
    source.died();
    drop(go_live);
    let own = std::mem::replace(&mut pair.internal, other.internal);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("was attached to"), "{err}");
    let record = pair.record(&pair.standby_dir());
    assert!(matches!(record, Some(Record::Applied { .. })), "{record:?}");
    pair.internal = own;
    let _source = pair.source(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader.port, &acked);
}

/// The fence reply is lost, and another data directory answers at the source's
/// own address: an unrelated one, or a restored backup of the source, from
/// before the drain or from between the drain and the fence. None knows
/// whether the source is fenced, so its answer must not discard the ticket
/// that can still prove it.
#[test]
fn another_directory_at_the_sources_address_ends_no_go_live() {
    let pair = Pair::new("replaced");
    let acked = {
        let source = pair.source(&[]);
        create_n(source.port, 5)
    };
    let (backup, unrelated) = (pair.root.join("backup"), pair.root.join("unrelated"));
    std::fs::create_dir_all(&unrelated).unwrap();
    copy_dir(&pair.source_dir(), &backup);
    let mut source = pair.source(&[(CRASH, "source-fenced")]);
    pair.attach();
    let go_live = pair.start_go_live();
    source.died();
    drop(go_live);
    // The fence is the only write after the drain, so without it this is a
    // backup taken between the two.
    let drained = pair.root.join("drained");
    copy_dir(&pair.source_dir(), &drained);
    std::fs::remove_file(drained.join(handover::HANDOVER_NAME)).unwrap();
    for dir in [&unrelated, &backup, &drained] {
        let _replacement = pair.source_on(dir, &[]);
        let (code, _, err) = pair.go_live(&[]);
        let record = pair.record(&pair.standby_dir());
        assert!(
            matches!(record, Some(Record::Applied { .. })),
            "{}: {record:?} {err}",
            dir.display()
        );
        assert_eq!(code, 5, "{err}");
        assert!(err.contains("does not know whether"), "{err}");
    }
    let _source = pair.source(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(pair.leaders(), (false, true));
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader.port, &acked);
}

/// An abort is proven also after the source restarted: the standby drops the
/// aborted ticket instead of asking for its fence forever.
#[test]
fn an_abort_outlives_the_source_process() {
    let pair = Pair::new("aborted");
    let mut source = pair.source(&[("NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS", "3000")]);
    create_n(source.port, 5);
    pair.attach();
    pair.go_live(&[(CRASH, "standby-applied")]);
    let record = pair.record(&pair.standby_dir());
    assert!(matches!(record, Some(Record::Applied { .. })), "{record:?}");
    until("the abort is on disk", || {
        pair.source_dir().join(handover::ABORTS_NAME).exists()
    });
    create_n(source.port, 1);
    source.kill();
    let _source = pair.source(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("was aborted"), "{err}");
    assert_eq!(pair.record(&pair.standby_dir()), None);
    assert_eq!(pair.leaders(), (true, false));
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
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
    hands_out_one_job_each(leader.port, &acked);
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
    hands_out_one_job_each(leader.port, &acked);
}

/// A standby that cannot make its recovered journal durable must not count on
/// it: neither go-live path records anything, and the next run succeeds.
#[test]
fn a_journal_that_cannot_be_synced_stops_the_go_live() {
    let unsynced = [(CRASH, "standby-journal-unsynced")];
    for unreachable in [false, true] {
        let pair = Pair::new("journal-unsynced");
        let mut source = pair.source(&[]);
        let mut acked = create_n(source.port, 5);
        pair.attach();
        let mut args = vec!["--new-leader", LEADER, "--ready-ms", "50"];
        if unreachable {
            source.kill();
            args.extend(["--source-unreachable", "--confirm-source-stopped"]);
        }
        let go = |env: &[(&str, &str)]| run(pair.command("go-live", &args, env));
        let (code, out, err) = go(&unsynced);
        assert_eq!(code, 1, "{err}");
        assert!(err.contains("the journal sync failed"), "{err}");
        assert!(!out.contains("STANDBY_LAG"), "before the first tail: {out}");
        assert_eq!(pair.record(&pair.standby_dir()), None);
        assert_eq!(pair.leaders(), (true, false));
        if !unreachable {
            // The source serves on.
            add_new(&mut acked, create_n(source.port, 1));
        }
        let (code, _, err) = go(&[]);
        assert_eq!(code, 0, "{err}");
        assert_eq!(pair.leaders(), (unreachable, true));
        let leader = Node::boot(&pair.standby_dir(), &[]);
        holds_all(leader.port, &acked);
        hands_out_one_job_each(leader.port, &acked);
    }
}

/// Settings under which a server opens other stores than the one-partition,
/// segmented ones that a go-live leaves.
const OTHER_LAYOUTS: [&[(&str, &str)]; 3] = [
    &[("NANOBPMN_JOURNAL_SEGMENTED", "0")],
    &[("NANOBPMN_PARTITIONS", "2")],
    &[
        ("NANOBPMN_NODES", "http://127.0.0.1:1,http://127.0.0.1:2"),
        ("NANOBPMN_NODE_ID", "0"),
    ],
];

/// Every file below `dir` with its bytes.
fn tree(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(tree(&path));
        } else {
            files.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    files
}

/// `--serve` hands its settings to the new server. Settings that would open
/// other stores stop every go-live, first or resumed, planned or without the
/// source, before anything is asked of the source or recorded.
#[test]
fn a_go_live_with_another_store_layout_is_refused() {
    let pair = Pair::new("layout");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 5);
    pair.attach();
    let standby = pair.standby_dir();
    let gone = ["--source-unreachable", "--confirm-source-stopped"];
    let refused = |extra: &[&str]| {
        let before = tree(&standby);
        for env in OTHER_LAYOUTS {
            let args = [
                &["--new-leader", LEADER, "--ready-ms", "50", "--serve"],
                extra,
            ]
            .concat();
            let (code, out, err) = run(pair.command("go-live", &args, env));
            assert_eq!(code, 2, "{env:?}: {out} {err}");
            assert!(err.contains(env[0].0), "{env:?}: {err}");
            assert!(!out.contains("STANDBY_DRAINED"), "{out}");
            assert!(before == tree(&standby), "{env:?} changed the standby");
        }
    };
    refused(&[]);
    add_new(&mut acked, create_n(source.port, 1));
    assert_eq!(pair.leaders(), (true, false));

    // Resumed, with the source's fence unknown and then proven.
    pair.go_live(&[(CRASH, "standby-applied")]);
    assert!(matches!(
        pair.record(&standby),
        Some(Record::Applied { .. })
    ));
    refused(&[]);
    // The first run only learns that the source serves on, and tails again.
    let died = (0..3).any(|_| pair.go_live(&[(CRASH, "standby-fence-proof")]).0 == -1);
    assert!(died, "the go-live reached the fence proof");
    assert!(matches!(
        pair.record(&standby),
        Some(Record::FenceProof { .. })
    ));
    refused(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    let leader = Node::boot(&standby, &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader.port, &acked);
    drop((source, leader));

    let pair = Pair::new("layout-gone");
    let mut source = pair.source(&[]);
    create_n(source.port, 1);
    pair.attach();
    source.kill();
    let standby = pair.standby_dir();
    for env in OTHER_LAYOUTS {
        let args = [&["--new-leader", LEADER][..], &gone].concat();
        let (code, _, err) = run(pair.command("go-live", &args, env));
        assert_eq!(code, 2, "{env:?}: {err}");
        assert_eq!(pair.record(&standby), None);
    }
}

/// The server may start later, with other settings than the go-live had. One
/// that would open other stores than the handed-over ones is refused and
/// changes nothing, so correcting the setting is enough.
#[test]
fn a_new_leader_starts_only_on_the_stores_it_took_over() {
    let pair = Pair::new("layout-start");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 20);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    let dir = pair.standby_dir();
    let elsewhere = pair.root.join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let db = elsewhere.join("read-model.sqlite");
    let split = [("NANOBPMN_READ_DB", db.to_str().unwrap())];
    let refused = || {
        let before = tree(&dir);
        for env in OTHER_LAYOUTS.into_iter().chain([&split[..]]) {
            refuses_to_serve(&dir, env);
            assert!(before == tree(&dir), "{env:?} changed the directory");
        }
    };
    // Before its first start, and after it served.
    refused();
    let mut leader = Node::boot(&dir, &[]);
    holds_all(leader.port, &acked);
    add_new(&mut acked, create_n(leader.port, 1));
    leader.kill();
    refused();
    let leader = Node::boot(&dir, &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader.port, &acked);
}

/// A new leader that hands over again and gets the lead back still holds only
/// the stores it once took over (A to B, B to C, back to B).
#[test]
fn a_former_standby_keeps_its_stores_through_a_later_rollback() {
    let first = Pair::new("chain");
    let mut a = first.source(&[]);
    let mut acked = create_n(a.port, 20);
    first.attach();
    let (code, _, err) = first.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    a.restarted();
    a.kill();

    let b_dir = first.standby_dir();
    let second = Pair::new("chain-next");
    let mut b = second.source_on(&b_dir, &[]);
    add_new(&mut acked, create_n(b.port, 1));
    second.attach();
    let (code, _, err) = second.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    b.restarted();
    b.kill();
    for (sub, dir) in [
        ("rollback-release", second.standby_dir()),
        ("rollback-resume", b_dir.clone()),
    ] {
        let (code, _, err) = second.rollback(sub, &dir, &[]);
        assert_eq!(code, 0, "{sub}: {err}");
    }

    let db = second.root.join("read-model.sqlite");
    let split = [("NANOBPMN_READ_DB", db.to_str().unwrap())];
    let before = tree(&b_dir);
    for env in OTHER_LAYOUTS.into_iter().chain([&split[..]]) {
        refuses_to_serve(&b_dir, env);
        assert!(before == tree(&b_dir), "{env:?} changed the directory");
    }
    let b = Node::boot(&b_dir, &[]);
    holds_all(b.port, &acked);
    hands_out_one_job_each(b.port, &acked);
}

/// The no-write rollback: the new node gives the lead up for good, then the
/// old source serves again. Each command is killed before and after its durable
/// step: at most one node can lead then, and running the commands again ends
/// with exactly the old source leading.
#[test]
fn a_rollback_without_writes_returns_the_lead() {
    let pair = Pair::new("rollback");
    // The source was never a standby: its read model may be elsewhere, and
    // after the rollback it still starts with these settings.
    let elsewhere = pair.root.join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let db = elsewhere.join("read-model.sqlite");
    let split = [("NANOBPMN_READ_DB", db.to_str().unwrap())];
    let mut source = pair.source(&split);
    let mut acked = create_n(source.port, 5);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    source.kill();

    let proof = pair.proof();
    let rollback = |sub: &str, dir: &Path, env: &[(&str, &str)]| pair.rollback(sub, dir, env);
    let (new, old) = (pair.standby_dir(), pair.source_dir());
    assert_eq!(
        rollback("rollback-resume", &old, &[]).0,
        1,
        "no release yet"
    );
    let killed = |sub: &str, dir: &Path, point: &str| {
        let (code, out, err) = rollback(sub, dir, &[(CRASH, point)]);
        assert_eq!(code, -1, "{sub} is killed at {point}: {out} {err}");
        assert!(!out.contains("STANDBY_RE"), "{sub} at {point}: {out}");
    };
    // `handover-renamed` hits the first write of a command, which only settles
    // the record it found: the step itself has not happened yet.
    killed("rollback-release", &new, "handover-renamed");
    assert_eq!(pair.leaders(), (false, true));
    killed("rollback-release", &new, "rollback-released");
    assert_eq!(pair.leaders(), (false, false));
    // A release that may not be on disk is not proven to the source.
    let (code, ..) = rollback("rollback-release", &new, &[(CRASH, "handover-unsynced")]);
    assert_eq!((code, proof.exists()), (1, false));
    let (code, _, err) = rollback("rollback-release", &new, &[]);
    assert_eq!(code, 0, "{err}");
    refuses_to_serve(&new, &[]);
    killed("rollback-resume", &old, "handover-renamed");
    assert_eq!(pair.leaders(), (false, false));
    // Killed once the fence is lifted: only the old source can lead, and the
    // documented recovery, both commands again, succeeds and keeps it so.
    killed("rollback-resume", &old, "rollback-resumed");
    let resumed = pair.record(&old);
    assert!(
        matches!(resumed, Some(Record::Resumed { .. })),
        "{resumed:?}"
    );
    assert_eq!(pair.leaders(), (true, false));
    refuses_to_serve(&new, &[]);
    for (sub, dir) in [("rollback-release", &new), ("rollback-resume", &old)] {
        let (code, _, err) = rollback(sub, dir, &[]);
        assert_eq!(code, 0, "{sub} again: {err}");
        assert_eq!(pair.leaders(), (true, false), "after {sub}");
    }
    assert_eq!(pair.record(&old), resumed);
    refuses_to_serve(&new, &[]);
    let source = pair.source(&split);
    add_new(&mut acked, create_n(source.port, 1));
    holds_all(source.port, &acked);
    assert!(!pair.source_dir().join("read-model.sqlite").exists());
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
    let (code, _, err) = pair.rollback("rollback-release", &pair.standby_dir(), &[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("would lose"), "{err}");
    assert_eq!(pair.leaders(), (false, true));
}

/// A soft job lock is not in the journal, yet its worker holds the job: the
/// old source would hand the job out again. So it rules the rollback out too.
#[test]
fn a_rollback_after_only_an_activation_is_refused() {
    let pair = Pair::new("rollback-lock");
    let source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let mut leader = Node::boot(&pair.standby_dir(), &[]);
    assert_eq!(activate(leader.port, 1, 600_000).len(), 1);
    leader.kill();
    let fence = match pair.record(&pair.standby_dir()) {
        Some(Record::Leading { ticket, .. }) => ticket.position,
        other => panic!("{other:?}"),
    };
    let (_, end) = seglog::recover(&pair.standby_dir()).unwrap();
    assert_eq!(end.total_events, fence, "the lock itself is not journaled");
    let (code, _, err) = pair.rollback("rollback-release", &pair.standby_dir(), &[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("handed out jobs"), "{err}");
    assert_eq!(pair.leaders(), (false, true));
}

/// A journal writer that never acknowledges the drain's barrier does not keep
/// the source paused past the drain timeout.
#[test]
fn a_stalled_journal_does_not_outlast_the_drain_timeout() {
    let pair = Pair::new("stalled");
    let source = pair.source(&[
        (CRASH, "source-journal-stalls"),
        ("NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS", "1000"),
    ]);
    create_n(source.port, 1);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    until("the source serves again", || create(source.port).is_some());
    assert_eq!(pair.leaders(), (true, false));
}

/// Where a rename cannot be made durable (Windows), a power loss could take a
/// fence or a release back. So nothing is handed over there, on any of the
/// three nodes, and the source serves on.
#[test]
fn a_platform_without_durable_renames_hands_nothing_over() {
    let no_sync = [(CRASH, "handover-platform")];
    let pair = Pair::new("platform");
    let mut source = pair.source(&no_sync);
    create_n(source.port, 1);
    pair.attach();
    let refused = |(code, _, err): (i32, String, String)| {
        assert_eq!(code, 1, "{err}");
        assert!(err.contains("not supported on this platform"), "{err}");
    };
    refused(pair.go_live(&[]));
    create_n(source.port, 1);
    source.kill();
    let mut source = pair.source(&[]);
    std::fs::remove_dir_all(pair.standby_dir()).unwrap();
    pair.attach();
    refused(pair.go_live(&no_sync));
    assert_eq!(pair.leaders(), (true, false));

    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    source.kill();
    let rollback = |sub: &str, dir: &Path, env: &[(&str, &str)]| pair.rollback(sub, dir, env);
    refused(rollback("rollback-release", &pair.standby_dir(), &no_sync));
    assert_eq!(pair.leaders(), (false, true));
    let (code, _, err) = rollback("rollback-release", &pair.standby_dir(), &[]);
    assert_eq!(code, 0, "{err}");
    refused(rollback("rollback-resume", &pair.source_dir(), &no_sync));
    assert_eq!(pair.leaders(), (false, false));
}

/// A standby can follow it, but the drain refuses before anything is paused:
/// go-live does not hand its documents over yet. The source serves on.
#[test]
fn a_source_with_a_local_document_store_is_refused() {
    let pair = Pair::new("documents");
    let store = pair.root.join("documents");
    let mut source = pair.source(&[
        ("NANOBPM_DOCUMENT_STORE", "local"),
        ("NANOBPM_DOCUMENT_STORE_PATH", store.to_str().unwrap()),
        // Plain, so the test can send the drain itself.
        ("NANOBPMN_CLUSTER_TLS", "off"),
    ]);
    create_n(source.port, 1);
    let plain = [("NANOBPMN_CLUSTER_TLS", "off")];
    let (code, _, err) = run(pair.command("attach", &[], &plain));
    assert_eq!(code, 0, "a standby can follow it: {err}");
    let (code, _, err) = run(pair.command(
        "go-live",
        &["--new-leader", LEADER, "--ready-ms", "50"],
        &plain,
    ));
    assert_ne!(code, 0);
    assert!(err.contains("DOCUMENT_STORE"), "{err}");

    let drain = serde_json::json!({
        "journal": "any", "standby_id": "s", "new_leader": LEADER,
        "position": 0, "max_lag_events": 1_000_000,
        "retention": {"mode": "off"},
    })
    .to_string();
    let mut stream = TcpStream::connect(("127.0.0.1", pair.internal)).unwrap();
    let req = format!(
        "POST /standby/v1/handover/drain HTTP/1.1\r\nHost: localhost\r\nx-nano-cluster-secret: {SECRET}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{drain}",
        drain.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert!(
        raw.contains(" 409 ") && raw.contains("local store"),
        "{raw}"
    );
    create_n(source.port, 1);
    assert!(pair.leaders().0);

    // Nor without the source: the standby would lead without the documents.
    source.kill();
    let gone = ["--source-unreachable", "--confirm-source-stopped"];
    let args = [&["--new-leader", LEADER][..], &gone].concat();
    let (code, _, err) = run(pair.command("go-live", &args, &plain));
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("DOCUMENT_STORE"), "{err}");
    assert_eq!(pair.leaders(), (true, false));
}

/// The older build that runs the source in the `cross_release_*` tests.
fn old_bin() -> PathBuf {
    let bin = std::env::var_os("NANO_UPGRADE_OLD_BIN")
        .expect("NANO_UPGRADE_OLD_BIN must name an older server binary that has `standby go-live`");
    PathBuf::from(bin)
}

/// From an older source to this build, under load: exactly one node leads and
/// no acknowledged write is lost.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_go_live_under_load_moves_everything_once() {
    go_live_under_load(&Pair::with_source("cross-load", Some(old_bin())), false);
}

/// The older source dies right before its fence is on disk, and right after.
/// This build does not serve until the older one has proven the fence.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_standby_waits_for_the_older_sources_fence() {
    for (point, fenced) in [("source-before-fence", false), ("source-fenced", true)] {
        let pair = Pair::with_source(&format!("cross-{point}"), Some(old_bin()));
        crash_on(&pair, point, true, fenced);
    }
}

/// The way back from an upgrade: this build gives the lead up, the older
/// source reads its proof, starts again and leads with every write.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_rollback_returns_the_lead_to_the_older_source() {
    let old = old_bin();
    let pair = Pair::with_source("cross-rollback", Some(old.clone()));
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 5);
    pair.attach();
    add_new(&mut acked, create_n(source.port, 5));
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    source.kill();

    let new_dir = pair.standby_dir();
    for (sub, dir) in [
        ("rollback-release", new_dir.clone()),
        ("rollback-resume", pair.source_dir()),
    ] {
        let (code, _, err) = pair.rollback(sub, &dir, &[]);
        assert_eq!(code, 0, "{sub}: {err}");
    }
    assert_eq!(pair.leaders(), (true, false));
    // Neither build leads on the directory that gave the lead back, and both
    // say it is for that reason (an unstarted standby's attach record also
    // refuses with the same exit code).
    for bin in [None, Some(old.as_path())] {
        let err = refuses_to_serve_with(bin, &new_dir, &[]);
        assert!(
            err.contains("it gave the lead back to its source"),
            "{bin:?}: {err}"
        );
    }

    // The older build's own record, before this build ever reads (and so
    // rewrites) it.
    let older_record = std::fs::read(pair.source_dir().join(handover::HANDOVER_NAME)).unwrap();
    let older = record_json(&pair.source_dir());
    let mut source = pair.source(&[]);
    holds_all(source.port, &acked);
    add_new(&mut acked, create_n(source.port, 1));
    holds_all(source.port, &acked);
    hands_out_one_job_each(source.port, &acked);
    source.kill();

    // This build reads the older one's `resumed` record, also without the
    // field that says whether the directory took over. Booting settles the
    // record in this build's format, so each pass restores the older bytes.
    for strip in [false, true] {
        restore_record(&pair.source_dir(), &older_record, strip);
        let source = Node::boot(&pair.source_dir(), &[]);
        holds_all(source.port, &acked);
        // It read the record rather than ignoring it, which would also serve:
        // what it settled names the same handover, with `took_over` explicit.
        let settled = record_json(&pair.source_dir());
        assert_eq!(settled["state"], "resumed", "strip {strip}: {settled}");
        assert_eq!(settled["ticket"], older["ticket"], "strip {strip}");
        assert_eq!(settled["took_over"], false, "strip {strip}: {settled}");
    }
}

/// Each build keeps a source fenced that the other one fenced, also when the
/// record lacks the `took_over` field.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_fences_hold_for_the_other_build() {
    let old = Some(old_bin());
    for (writer, reader) in [(&old, &None), (&None, &old)] {
        let pair = Pair::with_source("cross-fence", writer.clone());
        let mut source = pair.source(&[]);
        create_n(source.port, 5);
        pair.attach();
        let (code, _, err) = pair.go_live(&[]);
        assert_eq!(code, 0, "{err}");
        source.restarted();
        source.kill();
        // The writer's own fence, before a reader boot settles it in the
        // reader's format.
        let written = std::fs::read(pair.source_dir().join(handover::HANDOVER_NAME)).unwrap();
        for strip in [false, true] {
            restore_record(&pair.source_dir(), &written, strip);
            let fenced = Node::boot_with(reader.as_deref(), &pair.source_dir(), &[]);
            is_fenced(fenced.port);
            drop(fenced);
            assert_eq!(pair.leaders(), (false, true));
        }
    }
}

/// The record in `dir` as it is on disk, without this build's defaults.
fn record_json(dir: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(dir.join(handover::HANDOVER_NAME)).unwrap()).unwrap()
}

/// Puts the record `raw` (as the other build wrote it) back in `dir`; with
/// `strip`, as a build without `took_over` writes it.
fn restore_record(dir: &Path, raw: &[u8], strip: bool) {
    let path = dir.join(handover::HANDOVER_NAME);
    if !strip {
        std::fs::write(&path, raw).unwrap();
        return;
    }
    let mut record: serde_json::Value = serde_json::from_slice(raw).unwrap();
    record.as_object_mut().unwrap().remove("took_over");
    std::fs::write(&path, serde_json::to_vec_pretty(&record).unwrap()).unwrap();
}

/// Runs a go-live that must be refused with `why`, then shows that the source
/// serves on, and that a go-live without the fault moves everything.
fn refused_then_moves(pair: &Pair, source: &mut Node, env: &[(&str, &str)], why: &str) {
    let (code, _, err) = pair.go_live(env);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains(why), "{err}");
    assert_eq!(pair.leaders(), (true, false));
    let acked = create_n(source.port, 1);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    assert_eq!(pair.leaders(), (false, true));
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
}

/// #4339, continuation metadata: a standby at the fence position with every
/// entity, whose key allocator is behind, would issue a key twice. It does not
/// lead. Commands the source rejected leave its allocator where replay puts it.
#[test]
fn a_standby_whose_key_allocator_is_behind_is_refused() {
    let pair = Pair::new("allocator");
    let mut source = pair.source(&[]);
    create_n(source.port, 2);
    let job = activate(source.port, 1, 600_000).remove(0).0;
    assert_eq!(complete(source.port, &job), 204);
    pair.attach();
    assert_ne!(complete(source.port, &job), 204, "completed already");
    let unknown = r#"{"processDefinitionId":"unknown"}"#;
    let (status, body) = request(source.port, "POST", "/v2/process-instances", unknown).unwrap();
    assert!((400..500).contains(&status), "{status} {body}");
    assert!(
        body.contains("unknown"),
        "not a refusal by the engine: {body}"
    );
    let hook = [(CRASH, "standby-allocator-behind")];
    refused_then_moves(&pair, &mut source, &hook, "continuation metadata");
}

/// #4339, soft activation grants: a standby at the fence position without a
/// lock a worker holds on the source would hand the job out again. It does not
/// lead. A lock that ended before the drain, which no record says, is no
/// difference.
#[test]
fn a_standby_without_the_sources_job_locks_is_refused() {
    let pair = Pair::new("locks");
    let mut source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    assert_eq!(activate(source.port, 1, 600_000).len(), 1);
    assert_eq!(activate(source.port, 1, 1).len(), 1);
    let hook = [(CRASH, "standby-lock-lost")];
    refused_then_moves(&pair, &mut source, &hook, "set of job locks");
}

/// #4339, retention: settings changed on one node only are refused before the
/// source pauses anything, whichever side changed.
#[test]
fn a_go_live_with_other_retention_settings_is_refused() {
    let pair = Pair::new("retention");
    let keep = [("NANOBPMN_HISTORY_MAX_INSTANCES", "1000")];
    let mut source = pair.source(&keep);
    create_n(source.port, 1);
    pair.attach();
    let drop = [
        ("NANOBPMN_HISTORY_RETENTION", "drop"),
        ("NANOBPMN_HISTORY_RETENTION_MB", "1"),
    ];
    for (env, standby) in [(&drop[..], "drop, 1 MiB"), (&[], "off")] {
        let (code, out, err) = pair.go_live(env);
        assert_eq!(code, 1, "{err}");
        let why = format!("source: fixed, 1000 instances; standby: {standby}");
        assert!(err.contains(&why), "{err}");
        assert!(!out.contains("STANDBY_DRAINED"), "nothing was paused");
        assert_eq!(pair.leaders(), (true, false));
        create_n(source.port, 1);
    }
    let (code, _, err) = pair.go_live(&keep);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    assert_eq!(pair.leaders(), (false, true));
}
