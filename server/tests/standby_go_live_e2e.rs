//! Real-process tests of the planned go-live (#4333, ADR 0074 sections 5 to 8).
//!
//! Each test runs the real server as the source and the real `standby`
//! commands. The crash tests `kill -9` one side at a named point of the
//! handover (`NANOBPMN_DEBUG_HANDOVER_CRASH`), check that at most one node can
//! serve at that moment, then run the documented recovery (start the source
//! again, run `standby go-live` again) and check that exactly one node leads
//! and every acknowledged instance is there once, with every document as the
//! client left it.
//!
//! A killed process loses nothing it wrote. What a power loss would leave is
//! tested in [`power_loss`].

#![cfg(unix)]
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
#[cfg(target_os = "linux")]
mod power_loss;
mod server_guard;
mod standby_guide;
mod standby_write_pause;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bounded_command::{COMMAND_BUDGET, run_within};
use nano_server_net::cluster_tls::{AutoTls, upgrade_plaintext_url};
use nano_server_net::secret::CLUSTER_SECRET_HEADER;
use nano_server_storage::handover::{self, Record};
use nano_server_storage::{basecopy_transfer, seglog};
use nanobpmn_engine_core::Event;
use server_guard::ServerGuard;

const BUDGET: Duration = Duration::from_secs(60);
const SECRET: &str = "go-live-e2e-secret-0123456789abcdef";
const LEADER: &str = "http://new.example.com";
/// How long a drained source waits for its fence before it serves again, and
/// a standby for the drain.
const DRAIN_TIMEOUT: &str = "NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS";
const CRASH: &str = "NANOBPMN_DEBUG_HANDOVER_CRASH";
/// No periodic snapshot, so only the go-live's checkpoints move events out of
/// the hot journal, and [`whole_journal`] finds them all, however slowly a test
/// ran.
const WHOLE_JOURNAL: (&str, &str) = ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "0");

/// A source's and a standby's directories, removed at the end.
struct Pair {
    root: PathBuf,
    /// The source's internal listener, fixed so a restart is found again.
    internal: u16,
    /// Set for every server and command of this pair.
    env: Vec<(String, String)>,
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
        let [internal] = ports::reserve_ports::<1>();
        Self {
            root,
            internal,
            env: Vec::new(),
        }
    }

    /// A pair whose source is written to throughout the go-live. No lag delays
    /// the drain of [`Pair::go_live_under_load`], so the paused source may not
    /// give up on a slow machine after its default 30 s.
    fn under_load(tag: &str) -> Self {
        let mut pair = Self::new(tag);
        pair.env = vec![(DRAIN_TIMEOUT.into(), "600000".into())];
        pair
    }

    /// Runs the go-live of a pair [`Pair::under_load`] while clients write at
    /// `pace`. Writers that do not wait for the standby outrun it on a slow
    /// machine: each round then takes longer than the one before, and the
    /// go-live may never end (#4755).
    fn go_live_under_load(&self, pace: &Pace, env: &[(&str, &str)]) -> (i32, String, String) {
        let mut command = self.unpaced_go_live(env);
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        pace.limit();
        let mut child = command.spawn().expect("run a standby command");
        let mut stderr = child.stderr.take().unwrap();
        let errors = std::thread::spawn(move || {
            let mut raw = Vec::new();
            stderr.read_to_end(&mut raw).map(|_| raw)
        });
        let mut stdout = Vec::new();
        let mut lines = BufReader::new(child.stdout.take().unwrap());
        loop {
            let from = stdout.len();
            if lines.read_until(b'\n', &mut stdout).unwrap() == 0 {
                break;
            }
            if stdout[from..].starts_with(ROUND.as_bytes()) {
                pace.round();
            }
        }
        let status = child.wait().unwrap();
        pace.lift();
        outcome(std::process::Output {
            status,
            stdout,
            stderr: errors.join().unwrap().unwrap(),
        })
    }

    /// The command of [`Pair::go_live_under_load`]. Only a rehearsal, which
    /// measures an unpaced load, runs it directly.
    fn unpaced_go_live(&self, env: &[(&str, &str)]) -> Command {
        assert!(
            self.shared_env().any(|(k, _)| k == DRAIN_TIMEOUT),
            "an unbounded lag needs a source that waits for it: use Pair::under_load"
        );
        let mut args = vec!["--new-leader", LEADER, "--ready-ms", "50"];
        args.extend(["--max-lag-events", "100000000"]);
        self.command("go-live", &args, env)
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
        self.source_with(&common::server_bin(), dir, env)
    }

    /// [`Pair::source_on`] run by the server binary `bin`.
    fn source_with(&self, bin: &Path, dir: &Path, env: &[(&str, &str)]) -> Node {
        self.source_within(bin, dir, env, BUDGET)
    }

    /// [`Pair::source_with`] that may take `budget` to start.
    fn source_within(
        &self,
        bin: &Path,
        dir: &Path,
        env: &[(&str, &str)],
        budget: Duration,
    ) -> Node {
        self.with_source_env(env, |all| Node::boot_with(bin, dir, all, budget))
    }

    fn try_source_on(&self, dir: &Path, env: &[(&str, &str)]) -> Result<Node, String> {
        self.with_source_env(env, |all| {
            Node::try_boot(&common::server_bin(), dir, all, BUDGET)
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
        let mut command = Command::new(common::server_bin());
        command
            .args(["standby", sub, "--source"])
            .arg(format!("http://127.0.0.1:{}", self.internal))
            .arg("--data-dir")
            .arg(self.standby_dir())
            .args(extra)
            .env("NANOBPMN_CLUSTER_SECRET", SECRET)
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .envs(self.shared_env())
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

    fn proof(&self) -> PathBuf {
        self.root.join("release.json")
    }

    /// Runs one half of a rollback on `dir`.
    fn rollback(&self, sub: &str, dir: &Path, env: &[(&str, &str)]) -> (i32, String, String) {
        let mut command = Command::new(common::server_bin());
        command
            .args(["standby", sub, "--data-dir"])
            .arg(dir)
            .arg("--proof")
            .arg(self.proof())
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .envs(self.shared_env())
            .envs(env.iter().copied());
        run(command)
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

/// Runs a command that must end; one that hangs fails the test with what it
/// printed (#4895).
fn run(command: Command) -> (i32, String, String) {
    run_within(command, COMMAND_BUDGET)
}

/// [`run`] for a command that must exit although `--serve` would keep it
/// running: one that serves instead is killed and fails the test.
fn run_refused(command: Command) -> (i32, String, String) {
    run_within(command, BUDGET)
}

/// A server process. A source that fences itself restarts in place and
/// reports its port again.
struct Node {
    /// `None` once killed.
    child: Option<ServerGuard>,
    ports: std::sync::mpsc::Receiver<u16>,
    port: u16,
    /// How long one start may take.
    budget: Duration,
    /// What the server printed to stdout so far.
    log: Log,
    /// What the server wrote to stderr so far.
    stderr: Arc<Mutex<String>>,
    /// Disconnected once all of stderr is in `stderr`.
    stderr_end: std::sync::mpsc::Receiver<()>,
}

/// What a process printed so far, line by line, with the time it was read.
type Log = Arc<Mutex<Vec<(Instant, String)>>>;

/// Collects what `child` prints; the ports it reports are also sent,
/// each once its line is in the log.
fn watch(child: &mut ServerGuard) -> (Log, std::sync::mpsc::Receiver<u16>) {
    let mut out = BufReader::new(child.child_mut().stdout.take().unwrap());
    let (tx, ports) = std::sync::mpsc::channel();
    let log = Log::default();
    let lines = Arc::clone(&log);
    std::thread::spawn(move || {
        let mut line = String::new();
        while out.read_line(&mut line).is_ok_and(|n| n > 0) {
            let at = Instant::now();
            let text = line.trim().to_string();
            let port = text.strip_prefix("LISTENING_PORT=");
            let port = port.map(|p| p.parse().unwrap());
            // Logged first: who receives the port may read the log at once.
            lines.lock().unwrap().push((at, text));
            if let Some(port) = port {
                let _ = tx.send(port);
            }
            line.clear();
        }
    });
    (log, ports)
}

impl Node {
    fn command(data: &Path, env: &[(&str, &str)]) -> Command {
        Self::configured(common::server_command(), data, env)
    }

    fn configured(mut command: Command, data: &Path, env: &[(&str, &str)]) -> Command {
        command
            .env("NANOBPMN_JOURNAL", data.join("journal.jsonl"))
            .env("PORT", "0")
            .env("NANOBPMN_DEBUG_BASE_COPY", "1")
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            .env("NANOBPMN_CLUSTER_SECRET", SECRET)
            .env("NO_COLOR", "1")
            .envs(env.iter().copied());
        command
    }

    fn spawn(data: &Path, env: &[(&str, &str)]) -> ServerGuard {
        let child = Self::command(data, env).spawn();
        ServerGuard::new(child.expect("spawn the server"))
    }

    fn boot(data: &Path, env: &[(&str, &str)]) -> Self {
        Self::boot_with(&common::server_bin(), data, env, BUDGET)
    }

    /// [`Node::boot`] with another server binary `bin`, which may take
    /// `budget` to start.
    fn boot_with(bin: &Path, data: &Path, env: &[(&str, &str)], budget: Duration) -> Self {
        Self::try_boot(bin, data, env, budget).unwrap_or_else(|why| panic!("{why}"))
    }

    /// Starts a server and waits until it answers. The error says what the
    /// wait last saw, whether the server still runs, and what it wrote.
    fn try_boot(
        bin: &Path,
        data: &Path,
        env: &[(&str, &str)],
        budget: Duration,
    ) -> Result<Self, String> {
        let command = Self::configured(common::server_command_for(bin), data, env);
        let mut node = Self::start(command, budget);
        node.port = node.next_port("the server listens")?;
        let started = Instant::now();
        loop {
            let last = match ask(node.port, "GET", "/v2/topology", "", budget) {
                Ok((status, _)) if status != 404 => return Ok(node),
                Ok((status, _)) => format!("status {status}"),
                Err(e) => e.to_string(),
            };
            // A server that is gone never answers: do not wait for it.
            if node.has_exited() || started.elapsed() >= budget {
                return Err(node.report("the server answers", &last));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Spawns `command`, which may take `budget` per start, and collects what
    /// it writes.
    fn start(mut command: Command, budget: Duration) -> Self {
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = ServerGuard::new(command.spawn().expect("spawn the server"));
        let stderr = Arc::new(Mutex::new(String::new()));
        let mut err = BufReader::new(child.child_mut().stderr.take().unwrap());
        let seen = Arc::clone(&stderr);
        let (reading, stderr_end) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _reading = reading;
            let mut line = Vec::new();
            while err.read_until(b'\n', &mut line).is_ok_and(|n| n > 0) {
                seen.lock()
                    .unwrap()
                    .push_str(&String::from_utf8_lossy(&line));
                line.clear();
            }
        });
        let (log, ports) = watch(&mut child);
        Self {
            child: Some(child),
            ports,
            port: 0,
            budget,
            log,
            stderr,
            stderr_end,
        }
    }

    fn next_port(&mut self, what: &str) -> Result<u16, String> {
        self.ports
            .recv_timeout(self.budget)
            .map_err(|e| self.report(what, &format!("no port reported ({e})")))
    }

    fn has_exited(&mut self) -> bool {
        self.child.as_mut().is_some_and(|c| c.exited().is_some())
    }

    /// Why the wait for `what` failed.
    fn report(&mut self, what: &str, last: &str) -> String {
        // A server that ended, or closed its stdout to end, closes stderr too:
        // wait for all of it, and for the exit. One that runs on never does.
        let closed = std::sync::mpsc::TryRecvError::Disconnected;
        let ends = self.child.is_none()
            || self.has_exited()
            || self.ports.try_recv().is_err_and(|e| e == closed);
        let wait = if ends {
            BUDGET
        } else {
            Duration::from_millis(200)
        };
        let started = Instant::now();
        let _ = self.stderr_end.recv_timeout(wait);
        while ends && self.child.is_some() && !self.has_exited() && started.elapsed() < wait {
            std::thread::sleep(Duration::from_millis(20));
        }
        let state = match self.child.as_mut().map(ServerGuard::exited) {
            None => "killed by the test".to_string(),
            Some(None) => "still running".to_string(),
            Some(Some(status)) => format!("ended with {status}"),
        };
        let stderr = self.stderr.lock().unwrap();
        format!("{what}: last saw: {last}; the server: {state}; its stderr:\n{stderr}")
    }

    /// Waits for the restart after the fence.
    fn restarted(&mut self) {
        self.port = self
            .next_port("it restarts fenced")
            .unwrap_or_else(|why| panic!("{why}"));
    }

    fn kill(&mut self) {
        self.child = None;
    }

    /// Waits for a node that kills itself at a crash point.
    fn died(&mut self) {
        until("the crash point is reached", || self.has_exited());
    }
}

impl Drop for Node {
    /// A failed test shows what its servers wrote, as the reason a command
    /// against them hung or failed is often there (#4895).
    fn drop(&mut self) {
        if std::thread::panicking() {
            let printed = self.log.lock().unwrap_or_else(|e| e.into_inner());
            let printed: Vec<&str> = printed.iter().map(|(_, line)| line.as_str()).collect();
            let stderr = self.stderr.lock().unwrap_or_else(|e| e.into_inner());
            eprintln!(
                "the server on port {} printed:\n{}\nits stderr:\n{stderr}",
                self.port,
                printed.join("\n")
            );
        }
    }
}

fn until(what: &str, done: impl FnMut() -> bool) {
    until_within(BUDGET, what, done);
}

fn until_within(budget: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < budget, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// What a following standby prints once per round.
const ROUND: &str = "STANDBY_LAG ";

/// Ties the writers of a test to the standby's progress: during a go-live they
/// make at most [`Pace::PER_ROUND`] writes per round of the standby, so its
/// backlog stays bounded however slow the machine is (#4755).
struct Pace(AtomicU64);

impl Pace {
    const PER_ROUND: u64 = 20;
    const UNLIMITED: u64 = u64::MAX;

    /// Without a limit, until [`Pace::limit`].
    fn new() -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(Self::UNLIMITED)))
    }

    fn limit(&self) {
        self.0.store(Self::PER_ROUND, Ordering::Relaxed);
    }

    /// The standby finished a round. Unused writes do not add up.
    fn round(&self) {
        self.limit();
    }

    fn lift(&self) {
        self.0.store(Self::UNLIMITED, Ordering::Relaxed);
    }

    /// Whether the caller may write once now; otherwise it asks again later.
    fn admits(&self) -> bool {
        let take = |left: u64| match left {
            Self::UNLIMITED => Some(left),
            left => left.checked_sub(1),
        };
        self.0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, take)
            .is_ok()
    }
}

/// A standby that makes no progress stops the writers.
#[test]
fn writers_wait_for_a_standby_that_falls_behind() {
    let pace = Pace::new();
    let admitted = || (0..1000).filter(|_| pace.admits()).count() as u64;
    assert_eq!(admitted(), 1000, "no go-live yet");
    pace.limit();
    assert_eq!(admitted(), Pace::PER_ROUND);
    assert_eq!(admitted(), 0, "no round since");
    pace.round();
    pace.round();
    assert_eq!(admitted(), Pace::PER_ROUND, "rounds do not add up");
    pace.lift();
    assert_eq!(admitted(), 1000, "the go-live is over");
}

/// A background thread that never outlives its test: it is told to stop and
/// joined when this is dropped, so also when an assertion of the test fails.
struct Background<T> {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<T>>,
}

impl<T: Send + 'static> Background<T> {
    /// Runs `work`, which returns soon after the flag it is given is set.
    fn start(work: impl FnOnce(&AtomicBool) -> T + Send + 'static) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        Self {
            stop,
            thread: Some(std::thread::spawn(move || work(&flag))),
        }
    }

    /// Stops the thread and returns its result; its panic fails the test.
    fn finish(mut self) -> T {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap()
    }
}

impl<T> Drop for Background<T> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[test]
fn a_failed_test_leaves_no_background_thread() {
    let ended = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&ended);
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _load = Background::start(move |stop| {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            seen.store(true, Ordering::Relaxed);
        });
        panic!("expected: an assertion of the test fails");
    }));
    assert!(failed.is_err());
    assert!(ended.load(Ordering::Relaxed), "the thread was detached");
}

/// Why a request got no usable answer.
#[derive(Debug)]
enum NoAnswer {
    /// Nothing listens there.
    Refused(std::io::Error),
    /// The connection was accepted, then nothing came for the whole wait.
    Silent(Duration),
    /// Part of an answer came, then nothing more for the whole wait.
    Stalled(Duration, String),
    /// The connection ended before a whole answer.
    Broken(String),
}

impl std::fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(e) => write!(f, "no connection ({e})"),
            Self::Silent(wait) => write!(f, "a connection, but no reply for {wait:?}"),
            Self::Stalled(wait, raw) => {
                write!(f, "a reply that stopped for {wait:?} after {raw:?}")
            }
            Self::Broken(why) => write!(f, "a connection that broke off ({why})"),
        }
    }
}

/// The status and the raw answer; `None` when no whole answer arrived.
fn request(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
    ask(port, method, path, body, BUDGET).ok()
}

/// Sends one request. Each read waits up to `wait`.
fn ask(
    port: u16,
    method: &str,
    path: &str,
    body: &str,
    wait: Duration,
) -> Result<(u16, String), NoAnswer> {
    use std::io::ErrorKind::{TimedOut, WouldBlock};
    let broken = |e: std::io::Error| NoAnswer::Broken(e.to_string());
    let mut stream = TcpStream::connect(("127.0.0.1", port)).map_err(NoAnswer::Refused)?;
    stream.set_read_timeout(Some(wait)).map_err(broken)?;
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).map_err(broken)?;
    let mut raw = Vec::new();
    let read = stream.read_to_end(&mut raw);
    let missing = missing_part(&raw);
    // On an error, `raw` still holds what came before it.
    let raw = String::from_utf8_lossy(&raw).into_owned();
    read.map_err(|e| match e.kind() {
        WouldBlock | TimedOut if raw.is_empty() => NoAnswer::Silent(wait),
        WouldBlock | TimedOut => NoAnswer::Stalled(wait, raw.clone()),
        _ => NoAnswer::Broken(format!("{e} after {raw:?}")),
    })?;
    if let Some(missing) = missing {
        return Err(NoAnswer::Broken(format!("{missing}: {raw:?}")));
    }
    let status = raw.split_whitespace().nth(1).and_then(|s| s.parse().ok());
    match status {
        Some(status) => Ok((status, raw)),
        None => Err(NoAnswer::Broken(format!("not an HTTP answer: {raw:?}"))),
    }
}

/// What `raw` lacks to be a whole answer, by the framing it declares: the end
/// of its headers, its last chunk, or some of the body its `Content-Length`
/// announces.
fn missing_part(raw: &[u8]) -> Option<String> {
    let Some(head) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Some("no end of the headers".to_string());
    };
    let body = &raw[head + 4..];
    let headers = String::from_utf8_lossy(&raw[..head]);
    let header = |name: &str| {
        headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    };
    if header("transfer-encoding").is_some_and(|v| v.eq_ignore_ascii_case("chunked")) {
        let ended = body.ends_with(b"0\r\n\r\n");
        return (!ended).then(|| "no last chunk".to_string());
    }
    let length: usize = header("content-length")?.parse().ok()?;
    let got = body.len();
    (got < length).then(|| format!("{got} of {length} body bytes"))
}

/// A server that restarts under a request acknowledged nothing: no answer,
/// or part of one, is `None`, never a panic of the worker that asked.
#[test]
fn a_cut_off_answer_acknowledges_nothing() {
    for (answer, acknowledged) in [
        ("", None),
        ("HTTP/1.1 204 No Con", None),
        ("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n{\"a\"", None),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n{\"a\"",
            None,
        ),
        ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", Some(200)),
        ("HTTP/1.1 204 No Content\r\n\r\n", Some(204)),
    ] {
        let [port] = ports::reserve_ports();
        // port-owner: the `served` thread, until it answered. The port is leased,
        // so no other test answers on it afterwards.
        let server = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
        let served = std::thread::spawn(move || {
            let (mut stream, _) = server.accept().unwrap();
            // The whole request, so the close is not a reset.
            let mut got = Vec::new();
            let mut buf = [0; 1024];
            while !got.ends_with(b"\r\n\r\n{}") {
                let n = stream.read(&mut buf).unwrap();
                assert!(n > 0, "the request was cut off");
                got.extend_from_slice(&buf[..n]);
            }
            stream.write_all(answer.as_bytes()).unwrap();
        });
        assert_eq!(complete(port, "1"), acknowledged, "{answer:?}");
        served.join().unwrap();
        // Nothing listens any more.
        assert_eq!(complete(port, "1"), None);
    }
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

/// [`create`] for the process `id`.
fn create_of(port: u16, id: &str) -> Option<String> {
    let body = format!(r#"{{"processDefinitionId":"{id}"}}"#);
    let (status, raw) = request(port, "POST", "/v2/process-instances", &body)?;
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
    activate_of(port, "demo-work", max, lock_ms)
}

/// [`activate`] for jobs of type `job_type`.
fn activate_of(port: u16, job_type: &str, max: usize, lock_ms: u64) -> BTreeSet<String> {
    let body = format!(
        r#"{{"type":"{job_type}","maxJobsToActivate":{max},"timeout":{lock_ms},"requestTimeout":-1}}"#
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

/// The answer to a job completion; `None` when there was none, for example
/// because the server restarted.
fn complete(port: u16, job: &str) -> Option<u16> {
    let path = format!("/v2/jobs/{job}/completion");
    request(port, "POST", &path, "{}").map(|(status, _)| status)
}

/// What a search lists over all its pages, and the count it reports.
struct Found {
    keys: Vec<String>,
    total: u64,
    /// The count is capped: more match than it says.
    more: bool,
}

/// Every instance the search API lists for `filter`, `limit` per page.
fn search_instances(port: u16, filter: &serde_json::Value, limit: usize) -> Found {
    let mut found = Found {
        keys: Vec::new(),
        total: 0,
        more: false,
    };
    let mut page = serde_json::json!({ "limit": limit });
    for first in std::iter::once(true).chain(std::iter::repeat(false)) {
        let body = serde_json::json!({ "filter": filter, "page": page }).to_string();
        let path = "/v2/process-instances/search";
        let (status, raw) = request(port, "POST", path, &body).unwrap();
        assert_eq!(status, 200, "{raw}");
        let v = json(&raw);
        if first {
            found.total = v["page"]["totalItems"].as_u64().unwrap();
            found.more = v["page"]["hasMoreTotalItems"].as_bool().unwrap_or(false);
        }
        let items = v["items"].as_array().unwrap();
        let keys = items.iter().map(|i| &i["processInstanceKey"]);
        found
            .keys
            .extend(keys.map(|k| k.as_str().unwrap().to_string()));
        let Some(end) = v["page"]["endCursor"].as_str() else {
            break;
        };
        if items.is_empty() {
            break;
        }
        page = serde_json::json!({ "limit": limit, "after": end });
    }
    found
}

/// The instances the search API lists, one entry per listed item.
fn searched(port: u16) -> Vec<String> {
    search_instances(port, &serde_json::json!({}), 5000).keys
}

/// A search helper that stopped at its first page would miss instances.
#[test]
fn the_search_helper_reads_every_page() {
    let pair = Pair::new("pages");
    let source = pair.source(&[]);
    let acked = create_n(source.port, 7);
    holds_all(source.port, &acked);
    for limit in [1, 3, 7, 8] {
        let found = search_instances(source.port, &serde_json::json!({}), limit);
        assert_eq!(found.keys.len(), 7, "limit {limit}: each listed once");
        assert_eq!(found.keys.into_iter().collect::<BTreeSet<_>>(), acked);
        assert_eq!((found.total, found.more), (7, false));
    }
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
    let mut child = Node::spawn(dir, env);
    until("the server refuses to start", || child.exited().is_some());
    assert_eq!(child.exited().unwrap().code(), Some(2));
}

/// A source's port stays its own while the source is down: no other caller, and
/// no socket on an ephemeral port, can take it before the restart binds it.
#[test]
fn a_reserved_port_is_not_given_out_again() {
    let [a, b] = ports::reserve_ports::<2>();
    let [c] = ports::reserve_ports::<1>();
    assert!(a != b && b != c && a != c, "{a} {b} {c}");
    assert!([a, b, c].iter().all(|p| ports::LEASED.contains(p)));
    // port-owner: the test, to its end.
    let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    assert!(!ports::LEASED.contains(&other.local_addr().unwrap().port()));
}

/// Node ports are leased like the others, with their internal ports, so neither
/// allocator gives out a port of the other's while its server is down.
#[test]
fn node_ports_are_leased_too() {
    let nodes = ports::reserve_node_ports::<2>();
    for port in nodes.into_iter().chain(ports::reserve_ports::<1>()) {
        assert!(ports::lease(port).is_none(), "{port} is free to take");
    }
    for port in nodes.map(ports::internal_port) {
        assert!(ports::lease(port).is_none(), "{port} is free to take");
    }
}

/// The report has all of a dead server's stderr, however late it is read. Here
/// a process the server left behind writes the end of it.
#[test]
fn a_report_waits_for_the_stderr_of_a_dead_server() {
    use std::os::unix::process::CommandExt;
    let mut command = Command::new("sh");
    command
        .args(["-c", "(sleep 1; echo the reason >&2) & exit 2"])
        .process_group(0);
    let mut node = Node::start(command, BUDGET);
    until("it ends", || node.has_exited());
    let why = node.report("it answers", "nothing");
    assert!(why.contains("ended with exit status: 2"), "{why}");
    assert!(why.contains("the reason"), "{why}");
}

/// A source whose internal port is taken reports its public port, then ends.
/// The wait for its first answer says so at once, with the server's reason.
#[test]
fn a_server_that_ends_before_it_answers_is_reported() {
    let pair = Pair::new("port-taken");
    // port-owner: the test, to its end. The port is leased to `pair`.
    let _taken = std::net::TcpListener::bind(("127.0.0.1", pair.internal)).unwrap();
    let started = Instant::now();
    let Err(why) = pair.try_source_on(&pair.source_dir(), &[]) else {
        panic!("it serves without its internal listener");
    };
    assert!(started.elapsed() < BUDGET, "it waited for a dead server");
    assert!(why.contains("ended with exit status: 2"), "{why}");
    assert!(
        why.contains("cannot bind the standby source listener"),
        "{why}"
    );
}

/// A refused connection, one without a reply, one whose reply stops and one that
/// ends early are told apart.
#[test]
fn a_request_without_an_answer_says_why() {
    // port-owner: the test, then the `closer` thread, until it answered.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let get = |wait| ask(port, "GET", "/", "", wait);
    // Accepted by the kernel, never answered.
    let silent = get(Duration::from_millis(100));
    assert!(matches!(silent, Err(NoAnswer::Silent(_))), "{silent:?}");
    let closer = std::thread::spawn(move || {
        // The first connection is the silent one's.
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 1024]);
        }
    });
    let broken = get(BUDGET);
    assert!(matches!(broken, Err(NoAnswer::Broken(_))), "{broken:?}");
    closer.join().unwrap();
    // port-owner: the `staller` thread, until the test has read its part.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let staller = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let part = b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\npart";
        stream.write_all(part).unwrap();
        let _ = wait.recv();
    });
    // Long enough for the part to arrive on a busy machine.
    let stalled = ask(port, "GET", "/", "", Duration::from_secs(5));
    assert!(
        matches!(&stalled, Err(NoAnswer::Stalled(_, raw)) if raw.ends_with("part")),
        "{stalled:?}"
    );
    drop(done);
    staller.join().unwrap();
    // A clean close before the end of an answer, wherever it cuts: in the status
    // line, in the headers, before the blank line that ends them, in the body.
    for (part, reason) in [
        ("HTTP/1.1 200", "no end of the headers"),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9",
            "no end of the headers",
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n",
            "no end of the headers",
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\npart",
            "4 of 9 body bytes",
        ),
    ] {
        // port-owner: the `cutter` thread, until it answered the one request.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let cutter = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            // Closing with the request unread would reset the connection instead.
            let _ = stream.read(&mut [0; 1024]);
            stream.write_all(part.as_bytes()).unwrap();
        });
        let cut = ask(port, "GET", "/", "", BUDGET);
        assert!(
            matches!(&cut, Err(NoAnswer::Broken(why)) if why.contains(reason)),
            "{part:?}: {cut:?}"
        );
        cutter.join().unwrap();
    }
    let [free] = ports::reserve_ports::<1>();
    let refused = ask(free, "GET", "/", "", BUDGET);
    assert!(matches!(refused, Err(NoAnswer::Refused(_))), "{refused:?}");
}

/// Under load: no acknowledged write is lost, jobs handed out before the
/// switch stay locked and complete once on the new leader, keys do not
/// collide, search results match, and the old source stays fenced.
#[test]
fn a_go_live_under_load_moves_everything_once() {
    let pair = Pair::under_load("load");
    let mut source = pair.source(&[WHOLE_JOURNAL]);
    let mut acked = create_n(source.port, 30);
    pair.attach();
    let locked = activate(source.port, 10, 600_000);
    assert_eq!(locked.len(), 10);

    let pace = Pace::new();
    pace.limit();
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (port, pace) = (source.port, Arc::clone(&pace));
            Background::start(move |stop| {
                let mut keys = BTreeSet::new();
                while !stop.load(Ordering::Relaxed) {
                    // No answer or a 503 is the pause, or the fence.
                    if pace.admits()
                        && let Some(key) = create(port)
                    {
                        assert!(keys.insert(key));
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                keys
            })
        })
        .collect();
    let (code, out, err) = pair.go_live_under_load(&pace, &[]);
    for w in writers {
        acked.extend(w.finish());
    }
    assert_eq!(code, 0, "go-live: {err}");
    assert!(out.contains("STANDBY_LEADING"), "{out}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
    // The history both sides hold at the fence is the same, row for row.
    let history = |dir: &Path| rows(&dir.join("read-model.sqlite"));
    let (old, new) = (history(&pair.source_dir()), history(&pair.standby_dir()));
    assert!(old["process_instances"].len() >= acked.len());
    for (table, rows) in &old {
        assert_eq!(Some(rows), new.get(table), "table {table}");
    }

    let leader = Node::boot(&pair.standby_dir(), &[WHOLE_JOURNAL]);
    holds_all(leader.port, &acked);
    // One more than there should be, so that a surplus job shows.
    let others = activate(leader.port, acked.len() + 1, 600_000);
    assert!(
        others.is_disjoint(&locked),
        "a locked job was handed out again"
    );
    assert_eq!(others.len() + locked.len(), acked.len(), "one job each");
    for job in &locked {
        assert_eq!(complete(leader.port, job), Some(204));
        let again = complete(leader.port, job).expect("an answer");
        assert_ne!(again, 204, "completed twice");
    }
    let new = create_n(leader.port, 5);
    assert!(new.is_disjoint(&acked), "a key was given out twice");
    acked.extend(new);
    holds_all(leader.port, &acked);

    // The fence outlives a restart of the source.
    source.kill();
    let source = pair.source(&[WHOLE_JOURNAL]);
    is_fenced(source.port);

    // In the journals: one creation per instance, one completion per job.
    drop((source, leader));
    let events = whole_journal(&pair.standby_dir());
    let (mut created, mut completed) = (BTreeSet::new(), BTreeSet::new());
    for e in &events {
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

/// Deploys the BPMN model `xml` as the resource `name`.
fn deploy(port: u16, name: &str, xml: &str) {
    let body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"{name}\"\r\n\
         Content-Type: application/xml\r\n\r\n{xml}\r\n--b--\r\n"
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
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
}

/// Every event of `dir` from the first: go-live moves the ones before its
/// checkpoint to the cold archive.
fn whole_journal(dir: &Path) -> Vec<Event> {
    let (mut events, archived) = seglog::read_cold_prefix(dir).unwrap();
    let (_, hot) = seglog::recover(dir).unwrap();
    let first = hot.total_events - hot.events.len() as u64;
    assert!(first <= archived || first == 0, "a gap in the journal");
    events.truncate(first as usize);
    events.extend(hot.events);
    assert_eq!(events.len() as u64, hot.total_events, "the whole journal");
    events
}

/// Timers that come due before, during and after the switch each fire once.
#[test]
fn timers_around_a_go_live_fire_once() {
    let pair = Pair::new("timers");
    let source = pair.source(&[WHOLE_JOURNAL]);
    deploy(source.port, "waits.bpmn", TIMER_BPMN);
    pair.attach();

    let port = source.port;
    let writer = Background::start(move |stop| {
        let mut n = 0;
        while !stop.load(Ordering::Relaxed) {
            let body = r#"{"processDefinitionId":"waits"}"#;
            if request(port, "POST", "/v2/process-instances", body).is_some_and(|(s, _)| s == 200) {
                n += 1;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        n
    });
    // Long enough for the first timers to fire on the source.
    std::thread::sleep(Duration::from_millis(3000));
    let (code, _, err) = pair.go_live(&[]);
    let acked: usize = writer.finish();
    assert_eq!(code, 0, "{err}");

    let leader = Node::boot(&pair.standby_dir(), &[WHOLE_JOURNAL]);
    until("every instance completes on the new leader", || {
        let completed = serde_json::json!({ "state": "COMPLETED" });
        search_instances(leader.port, &completed, 5000).keys.len() >= acked
    });
    drop(leader);
    let fence = match pair.record(&pair.standby_dir()) {
        Some(Record::Leading { ticket, .. }) => ticket.position as usize,
        other => panic!("{other:?}"),
    };
    let events = whole_journal(&pair.standby_dir());
    let mut fired = BTreeSet::new();
    let mut before = 0;
    for (i, e) in events.iter().enumerate() {
        if let Event::TimerTriggered { timer_key, .. } = e {
            assert!(fired.insert(*timer_key), "a timer fired twice");
            before += usize::from(i < fence);
        }
    }
    assert!(before > 0 && before < fired.len(), "timers on both sides");
    assert!(fired.len() >= acked);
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
    let mut second = Node::spawn(&two, &env);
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
    let pair = Pair::new(point);
    let (ours, theirs) = stores(&pair);
    let (ours, theirs) = (local(&ours), local(&theirs));
    let mut env = ours.to_vec();
    env.push((DRAIN_TIMEOUT, "3000"));
    if on_source {
        env.push((CRASH, point));
    }
    let mut source = pair.source(&env);
    let mut acked = create_n(source.port, 5);
    let mut known = Known::new();
    for id in ["kept", "gone", "reused"] {
        put(source.port, &mut known, id, "before the copy");
    }
    pair.attach();
    remove(source.port, &mut known, "gone");
    remove(source.port, &mut known, "reused");
    put(source.port, &mut known, "reused", "after the copy");
    acked.extend(create_n(source.port, 5));

    let first = if on_source {
        let args = ["--new-leader", LEADER, "--ready-ms", "50"];
        let mut command = pair.command("go-live", &args, &theirs);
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
        source = pair.source(&ours);
        let status = child.wait().unwrap();
        status.code()
    } else {
        let (code, _, err) = pair.go_live(&[theirs[0], theirs[1], (CRASH, point)]);
        assert_eq!(code, -1, "{point}: killed, {err}");
        None
    };

    let (on_a, on_b) = pair.leaders();
    assert!(!(on_a && on_b), "{point}: two nodes may lead");
    assert_eq!(on_a, !fenced && first != Some(0), "{point}");
    if !on_b {
        refuses_to_serve(&pair.standby_dir(), &theirs);
    }
    if on_a {
        // Before the fence the source returns to service by itself.
        holds_all_and_serves(source.port, &mut acked);
        until("the source takes documents again", || {
            upload(source.port, "later", "after the crash").is_some_and(|(s, _)| s == 201)
        });
        known.insert("later".into(), Some("after the crash".into()));
    }

    finish_go_live(
        &pair,
        &mut source,
        &theirs,
        acked,
        &known,
        point,
        on_source && on_a,
    );
}

/// The documented recovery of an interrupted go-live, with the source running:
/// run the command again until exactly one node leads, with every write in
/// `acked`. `may_reattach` is whether the source restarted without a fence, so
/// that the answer may also be a new copy.
fn finish_go_live(
    pair: &Pair,
    source: &mut Node,
    theirs: &[(&str, &str)],
    mut acked: BTreeSet<String>,
    known: &Known,
    point: &str,
    may_reattach: bool,
) {
    // Run the command again: exactly one node leads.
    let mut all = String::new();
    let mut code = -1;
    for _ in 0..3 {
        let (c, _, err) = pair.go_live(theirs);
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
    let started = Instant::now();
    loop {
        while let Ok(port) = source.ports.try_recv() {
            source.port = port;
        }
        let last = match ask(source.port, "GET", "/v2/topology", "", BUDGET) {
            Ok((503, _)) => break,
            Ok((status, _)) => format!("status {status}"),
            Err(e) => e.to_string(),
        };
        if source.has_exited() || started.elapsed() >= BUDGET {
            panic!("{point}: {}", source.report("the source is fenced", &last));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    is_fenced(source.port);
    let mut env: Vec<_> = pair.shared_env().collect();
    env.extend_from_slice(theirs);
    let leader = Node::boot(&pair.standby_dir(), &env);
    serves_documents(leader.port, known);
    holds_all_and_serves(leader.port, &mut acked);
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
    let args = ["--new-leader", LEADER, "--ready-ms", "50"];
    let mut go_live = ServerGuard::new(
        pair.command("go-live", &args, &[])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    source.died();
    let internal = format!("127.0.0.1:{}", pair.internal);
    let mut restarted = Node::spawn(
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
    let args = ["--new-leader", LEADER, "--ready-ms", "50"];
    let go_live = ServerGuard::new(
        pair.command("go-live", &args, &[])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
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
    let args = ["--new-leader", LEADER, "--ready-ms", "50"];
    let go_live = ServerGuard::new(
        pair.command("go-live", &args, &[])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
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
}

/// An abort is proven also after the source restarted: the standby drops the
/// aborted ticket instead of asking for its fence forever.
#[test]
fn an_abort_outlives_the_source_process() {
    let pair = Pair::new("aborted");
    let mut source = pair.source(&[(DRAIN_TIMEOUT, "3000")]);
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

/// A standby that cannot make its recovered journal durable must not count on
/// it: neither go-live path records anything, and the next run succeeds.
#[test]
fn a_journal_that_cannot_be_synced_stops_the_go_live() {
    let unsynced = [(CRASH, "standby-journal-unsynced")];
    for unreachable in [false, true] {
        let pair = Pair::new("journal-unsynced");
        let mut source = pair.source(&[]);
        let acked = create_n(source.port, 5);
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
            assert!(create(source.port).is_some(), "the source serves on");
        }
        let (code, _, err) = go(&[]);
        assert_eq!(code, 0, "{err}");
        assert_eq!(pair.leaders(), (unreachable, true));
        let leader = Node::boot(&pair.standby_dir(), &[]);
        holds_all(leader.port, &acked);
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
            let (code, out, err) = run_refused(pair.command("go-live", &args, env));
            assert_eq!(code, 2, "{env:?}: {out} {err}");
            assert!(err.contains(env[0].0), "{env:?}: {err}");
            assert!(!out.contains("STANDBY_DRAINED"), "{out}");
            assert!(before == tree(&standby), "{env:?} changed the standby");
        }
    };
    refused(&[]);
    acked.extend(create_n(source.port, 1));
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
    drop((source, leader));

    let pair = Pair::new("layout-gone");
    let mut source = pair.source(&[]);
    create_n(source.port, 1);
    pair.attach();
    source.kill();
    let standby = pair.standby_dir();
    for env in OTHER_LAYOUTS {
        let args = [&["--new-leader", LEADER][..], &gone].concat();
        let (code, _, err) = run_refused(pair.command("go-live", &args, env));
        assert_eq!(code, 2, "{env:?}: {err}");
        assert_eq!(pair.record(&standby), None);
    }
}

/// An attach that still runs may change what the checks of a go-live read, so
/// they come after the lock it holds (#4548).
#[test]
fn a_go_live_checks_nothing_while_an_attach_runs() {
    let pair = Pair::new("locked");
    let _source = pair.source(&[]);
    pair.attach();
    let attaching = basecopy_transfer::lock_data_dir(&pair.standby_dir()).unwrap();
    let args = ["--new-leader", LEADER, "--ready-ms", "50"];
    let go_live = || run_refused(pair.command("go-live", &args, OTHER_LAYOUTS[0]));
    let (code, _, err) = go_live();
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("already in use"), "{err}");
    drop(attaching);
    assert_eq!(go_live().0, 2);
    assert_eq!(pair.leaders(), (true, false));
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
    acked.extend(create_n(leader.port, 1));
    leader.kill();
    refused();
    let leader = Node::boot(&dir, &[]);
    holds_all(leader.port, &acked);
    assert_eq!(activate(leader.port, 5000, 600_000).len(), acked.len());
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
    acked.extend(create_n(b.port, 1));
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
    assert_eq!(activate(b.port, 5000, 600_000).len(), acked.len());
}

/// #4548: a node that took over without a local document store keeps one
/// elsewhere; after it handed that over and got the lead back, it still starts
/// on it (A without documents to B, B to C with documents, back to B).
#[test]
fn a_former_standby_keeps_its_own_document_store_through_a_later_rollback() {
    let first = Pair::new("chain-documents");
    let mut a = first.source(&[]);
    create_n(a.port, 2);
    first.attach();
    let (code, _, err) = first.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    a.restarted();
    a.kill();

    let b_dir = first.standby_dir();
    let second = Pair::new("chain-documents-next");
    let (elsewhere, theirs) = stores(&second);
    let mut b = second.source_on(&b_dir, &local(&elsewhere));
    let mut known = Known::new();
    put(b.port, &mut known, "a", "content a");
    second.attach();
    let (code, _, err) = second.go_live(&local(&theirs));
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

    assert!(!b_dir.join("external/documents").exists());
    let b = Node::boot(&b_dir, &local(&elsewhere));
    serves_documents(b.port, &known);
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
    acked.extend(create_n(source.port, 1));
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

/// #4895: a source that accepts the connection and never answers ends the
/// go-live, the follow and the attach with an error; none waits forever.
#[test]
fn a_source_that_never_answers_ends_the_go_live() {
    let pair = Pair::new("silent-source");
    let source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    let pid = i32::try_from(source.child.as_ref().unwrap().id()).unwrap();
    // Frozen, its kernel still accepts connections. Killed at the end.
    // SAFETY: signals the child this test owns, which is not reaped yet.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let hook = [(CRASH, "standby-short-silence")];
    for (code, _, err) in [
        pair.go_live(&hook),
        run(pair.command("follow", &["--until-caught-up"], &hook)),
        run(pair.command("attach", &[], &hook)),
    ] {
        assert_eq!(code, 1, "{err}");
        assert!(err.contains("the source did not answer"), "{err}");
    }
    assert_eq!(pair.leaders(), (true, false));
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
    let mut command = Command::new(common::server_bin());
    command
        .args(["standby", "rollback-release", "--data-dir"])
        .arg(pair.standby_dir())
        .arg("--proof")
        .arg(pair.root.join("release.json"));
    let (code, _, err) = run(command);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("handed out jobs"), "{err}");
    assert_eq!(pair.leaders(), (false, true));
}

/// History that differs on the standby stops the go-live before the fence:
/// the source names the table and serves on. A fresh attach goes live.
#[test]
fn a_changed_or_missing_history_row_stops_the_go_live() {
    let drifts = [
        (
            "UPDATE process_instances SET start_date_ms = start_date_ms + 1 \
             WHERE key = (SELECT MAX(key) FROM process_instances)",
            "process_instances",
        ),
        (
            "DELETE FROM jobs WHERE key = (SELECT MAX(key) FROM jobs)",
            "jobs",
        ),
    ];
    let pair = Pair::new("drift");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 5);
    for (drift, table) in drifts {
        pair.attach();
        // The row that differs arrives by the tail, not with the base copy.
        acked.extend(create_n(source.port, 3));
        let (code, _, err) = run(pair.command("follow", &["--until-caught-up"], &[]));
        assert_eq!(code, 0, "follow: {err}");
        let db = rusqlite::Connection::open(pair.standby_dir().join("read-model.sqlite")).unwrap();
        assert_eq!(db.execute(drift, []).unwrap(), 1);
        drop(db);

        let (code, out, err) = pair.go_live(&[]);
        assert_eq!(code, 1, "{out}{err}");
        assert!(
            err.contains(&format!("history differs in {table} at the fence")),
            "{err}"
        );
        assert_eq!(pair.leaders(), (true, false));
        assert_eq!(pair.record(&pair.source_dir()), None, "nothing was fenced");
        acked.extend(create_n(source.port, 1));
        std::fs::remove_dir_all(pair.standby_dir()).unwrap();
    }
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
}

/// Instances the source's retention took after the base copy are no
/// difference, although the standby still has them.
#[test]
fn history_the_source_evicted_does_not_stop_the_go_live() {
    let pair = Pair::new("evicted");
    let keep = [("NANOBPMN_HISTORY_MAX_INSTANCES", "4")];
    let mut source = pair.source(&keep);
    // How many instances the node holds, of those up to `key`.
    let count = |dir: &Path, key: i64| {
        let db = dir.join("read-model.sqlite");
        let db =
            rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        db.query_row(
            "SELECT COUNT(*), COALESCE(MAX(key), 0) FROM process_instances WHERE key <= ?1",
            [key],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    let work = |n: usize| {
        create_n(source.port, n);
        for job in activate(source.port, n, 600_000) {
            assert_eq!(complete(source.port, &job), Some(204));
        }
    };
    work(4);
    pair.attach();
    let (copied, last) = count(&pair.standby_dir(), i64::MAX);
    assert_eq!(copied, 4);
    // The fixed cap runs once per 64 completed instances.
    work(80);
    until("retention evicts the copied instances", || {
        count(&pair.source_dir(), last).0 == 0
    });
    let (code, _, err) = pair.go_live(&keep);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(count(&pair.standby_dir(), last).0, copied);
}

/// The source's retention waits until the go-live is fenced or over, not only
/// until the write pause: it would delete history that both sides compare.
#[test]
fn retention_waits_through_the_write_pause() {
    let pair = Pair::new("held");
    let keep = [
        ("NANOBPMN_HISTORY_RETENTION", "drop"),
        ("NANOBPMN_HISTORY_RETENTION_MB", "8"),
    ];
    let source = pair.source(&keep);
    create_n(source.port, 5);
    for job in activate(source.port, 5, 600_000) {
        assert_eq!(complete(source.port, &job), Some(204));
    }
    pair.attach();
    // The source stays paused: its standby dies before it asks for the fence.
    let env = [&keep[..], &[(CRASH, "standby-applied")]].concat();
    let (code, _, err) = pair.go_live(&env);
    assert_eq!(code, -1, "killed, {err}");

    let db = rusqlite::Connection::open(pair.source_dir().join("read-model.sqlite")).unwrap();
    db.busy_timeout(BUDGET).unwrap();
    let count = || -> i64 {
        db.query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(count(), 5);
    // Past the budget, which the pruner checks every 200 ms.
    db.execute_batch(
        "CREATE TABLE test_ballast (b BLOB); INSERT INTO test_ballast VALUES (zeroblob(16777216));",
    )
    .unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(count(), 5, "retention ran before the fence");

    // The restarted standby has no totals, which ends this go-live.
    let (code, _, err) = pair.go_live(&keep);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("restarted before the fence"), "{err}");
    until("retention runs again", || count() == 0);
    assert_eq!(pair.leaders(), (true, false));
}

/// Asks the source for a new history comparison, as another go-live would.
fn begin_comparison(pair: &Pair) -> Result<(u16, String), reqwest::Error> {
    let attached = std::fs::read(pair.standby_dir().join("standby-attached.json")).unwrap();
    let attached: serde_json::Value = serde_json::from_slice(&attached).unwrap();
    let body = serde_json::json!({"step": "begin", "journal": attached["journal_id"]}).to_string();
    let url = format!(
        "http://127.0.0.1:{}/standby/v1/handover/history",
        pair.internal
    );
    let tls = AutoTls::from_secret(SECRET.as_bytes(), "test").unwrap();
    let tls = tls.client_config(nano_tls::mode()).unwrap();
    let client = nano_tls::reqwest_client_builder().use_preconfigured_tls((*tls).clone());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let answer = client
            .timeout(BUDGET)
            .build()?
            .post(upgrade_plaintext_url(&url).unwrap())
            .header(CLUSTER_SECRET_HEADER, SECRET)
            .body(body)
            .send()
            .await?;
        Ok((answer.status().as_u16(), answer.text().await?))
    })
}

/// A new comparison takes over the retention hold, so it ends the go-live that
/// is drained rather than leave it paused with totals that no longer count.
#[test]
fn a_new_comparison_ends_an_unfinished_drain() {
    let pair = Pair::new("superseded");
    let source = pair.source(&[]);
    create_n(source.port, 1);
    pair.attach();
    // The source stays paused: its standby dies before it asks for the fence.
    let (code, _, err) = pair.go_live(&[(CRASH, "standby-applied")]);
    assert_eq!(code, -1, "killed, {err}");
    assert!(create(source.port).is_none(), "the source is paused");

    let (status, raw) = begin_comparison(&pair).unwrap();
    assert_eq!(status, 200, "{raw}");
    assert!(create(source.port).is_some(), "the source is still paused");

    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("was aborted"), "{err}");
    assert_eq!(pair.leaders(), (true, false));
}

/// Work that blocks the standby for longer than the source keeps a comparison
/// nobody asks about, such as a refreshed checkpoint of large data, does not
/// end the comparison.
#[test]
fn a_round_longer_than_the_comparison_lease_does_not_end_it() {
    let pair = Pair::new("long-round");
    let mut source = pair.source(&[(CRASH, "source-short-lease")]);
    create_n(source.port, 1);
    pair.attach();
    let (code, _, err) = pair.go_live(&[(CRASH, "standby-round-stalls")]);
    assert!(err.contains("the round stalls"), "{err}");
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
}

/// Once the source has compared the histories, no new comparison can take the
/// retention hold away before the fence is durable.
#[test]
fn no_comparison_begins_while_the_source_fences_itself() {
    let pair = Pair::new("fencing");
    let mut source = pair.source(&[(CRASH, "source-fence-stalls")]);
    create_n(source.port, 1);
    pair.attach();
    std::thread::scope(|s| {
        let go_live = s.spawn(|| pair.go_live(&[]));
        until("the histories are compared", || {
            source.stderr.lock().unwrap().contains("the fence stalls")
        });
        // Refused, or cut off by the restart of the fenced source.
        let begun = begin_comparison(&pair);
        assert!(!matches!(begun, Ok((200, _))), "{begun:?}");
        let (code, _, err) = go_live.join().unwrap();
        assert_eq!(code, 0, "{err}");
    });
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
}

/// A journal writer that never acknowledges the drain's barrier does not keep
/// the source paused past the drain timeout.
#[test]
fn a_stalled_journal_does_not_outlast_the_drain_timeout() {
    let pair = Pair::new("stalled");
    let source = pair.source(&[(CRASH, "source-journal-stalls"), (DRAIN_TIMEOUT, "1000")]);
    create_n(source.port, 1);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    until("the source serves again", || create(source.port).is_some());
    assert_eq!(pair.leaders(), (true, false));
}

/// A drain longer than the default 30 s, within the budget both sides are
/// given: the standby waits for its answer as long as the source may take.
#[test]
fn a_slow_drain_within_its_budget_goes_live() {
    let pair = Pair::under_load("slow-drain");
    let mut source = pair.source(&[(CRASH, "source-journal-slow")]);
    create_n(source.port, 1);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    assert_eq!(pair.leaders(), (false, true));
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

/// Uploads `content` as document `id`; the status and the whole answer.
fn upload(port: u16, id: &str, content: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BUDGET)).ok()?;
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
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).ok()?;
    Some((raw.split_whitespace().nth(1)?.parse().ok()?, raw))
}

fn delete_document(port: u16, id: &str) -> Option<u16> {
    request(port, "DELETE", &format!("/v2/documents/{id}"), "").map(|(status, _)| status)
}

/// The documents a client knows of: `None` is a deleted one.
type Known = std::collections::BTreeMap<String, Option<String>>;

fn put(port: u16, known: &mut Known, id: &str, content: &str) {
    let (status, raw) = upload(port, id, content).unwrap();
    assert_eq!(status, 201, "{raw}");
    known.insert(id.into(), Some(content.into()));
}

fn remove(port: u16, known: &mut Known, id: &str) {
    assert_eq!(delete_document(port, id), Some(204));
    known.insert(id.into(), None);
}

/// The node answers every known document as the client left it.
fn serves_documents(port: u16, known: &Known) {
    for (id, content) in known {
        let (status, raw) = request(port, "GET", &format!("/v2/documents/{id}"), "").unwrap();
        match content {
            Some(content) => assert!(status == 200 && raw.contains(content), "{id}: {raw}"),
            None => assert_eq!(status, 404, "{id}: {raw}"),
        }
    }
}

/// The document files in a store directory.
fn document_files(store: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(store)
        .unwrap()
        .flatten()
        .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
        .filter(|(name, _)| !name.starts_with('.'))
        .map(|(name, path)| (name, std::fs::read(path).unwrap()))
        .collect()
}

/// The settings for a `local` document store in `store`.
fn local(store: &str) -> [(&str, &str); 2] {
    [
        ("NANOBPM_DOCUMENT_STORE", "local"),
        ("NANOBPM_DOCUMENT_STORE_PATH", store),
    ]
}

/// The source's and the standby's document directories.
fn stores(pair: &Pair) -> (String, String) {
    let text = |p: PathBuf| p.to_str().unwrap().to_string();
    (
        text(pair.root.join("documents")),
        text(pair.standby_dir().join("external/documents")),
    )
}

/// #4548: uploads, deletions and same-id replacements go on through the
/// go-live. The new leader holds exactly the source's documents, among them
/// every acknowledged change.
#[test]
fn a_go_live_under_load_moves_every_document() {
    let pair = Pair::under_load("documents-load");
    let (ours, theirs) = stores(&pair);
    let mut source = pair.source(&local(&ours));
    create_n(source.port, 2);
    let mut known = Known::new();
    put(source.port, &mut known, "early", "before the copy");
    put(source.port, &mut known, "gone", "deleted after the copy");
    pair.attach();
    remove(source.port, &mut known, "gone");
    let stop = Arc::new(AtomicBool::new(false));
    let pace = Pace::new();
    pace.limit();
    let writers: Vec<_> = (0..3)
        .map(|w| {
            let (port, stop, pace) = (source.port, Arc::clone(&stop), Arc::clone(&pace));
            // Written before the pace applies, so that every admitted turn of
            // this writer replaces it, however late its first turn comes.
            let reused = format!("reused-{w}");
            let mut known = Known::new();
            put(port, &mut known, &reused, "before the go-live");
            std::thread::spawn(move || {
                for n in 0.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    if !pace.admits() {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    // One id is reused, the others are new.
                    for id in [reused.clone(), format!("new-{w}-{n}")] {
                        if id == reused {
                            match delete_document(port, &id) {
                                Some(204) => known.insert(id.clone(), None),
                                // Only after an unanswered or refused change.
                                Some(404) => {
                                    let kept = matches!(known.get(&id), Some(Some(_)));
                                    assert!(!kept, "{id} is not there to be replaced");
                                    None
                                }
                                Some(_) => continue,
                                // No answer: either may be true.
                                None => known.remove(&id),
                            };
                        }
                        let content = format!("content {w} {n}");
                        match upload(port, &id, &content) {
                            Some((201, _)) => known.insert(id, Some(content)),
                            Some(_) => continue,
                            None => known.remove(&id),
                        };
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                known
            })
        })
        .collect();
    let (code, _, err) = pair.go_live_under_load(&pace, &local(&theirs));
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        known.extend(w.join().unwrap());
    }
    assert_eq!(code, 0, "go-live: {err}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(upload(source.port, "late", "x").unwrap().0, 503);
    let files = document_files(Path::new(&ours));
    assert!(files.len() > 10, "documents were written under load");
    assert!(files == document_files(Path::new(&theirs)), "the same");
    let mut leader = Node::boot(&pair.standby_dir(), &local(&theirs));
    serves_documents(leader.port, &known);
    put(leader.port, &mut known, "gone", "a reused id");
    leader.kill();
    let leader = Node::boot(&pair.standby_dir(), &local(&theirs));
    serves_documents(leader.port, &known);
}

/// The drain pauses document changes, not reads, and its end lifts the pause.
#[test]
fn an_aborted_go_live_takes_documents_again() {
    let pair = Pair::new("documents-abort");
    let (ours, theirs) = stores(&pair);
    let mut env = local(&ours).to_vec();
    env.push((DRAIN_TIMEOUT, "4000"));
    let source = pair.source(&env);
    let mut known = Known::new();
    put(source.port, &mut known, "kept", "kept content");
    pair.attach();
    let mut settings = local(&theirs).to_vec();
    settings.push((CRASH, "standby-applied"));
    assert_eq!(pair.go_live(&settings).0, -1);
    let (status, raw) = upload(source.port, "paused", "x").unwrap();
    assert_eq!(status, 503, "{raw}");
    assert!(raw.to_lowercase().contains("retry-after"), "{raw}");
    assert_eq!(delete_document(source.port, "kept"), Some(503));
    serves_documents(source.port, &known);
    until("the source takes documents again", || {
        upload(source.port, "paused", "x").unwrap().0 == 201
    });
    remove(source.port, &mut known, "kept");
    let mut code = 1;
    for _ in 0..3 {
        code = pair.go_live(&local(&theirs)).0;
        if code == 0 {
            break;
        }
    }
    assert_eq!(code, 0);
    let leader = Node::boot(&pair.standby_dir(), &local(&theirs));
    known.insert("paused".into(), Some("x".into()));
    serves_documents(leader.port, &known);
}

/// A new leader with another document store would answer 404 for every
/// document. The go-live refuses it before the source is asked for anything,
/// and so does a later start.
#[test]
fn a_new_leader_serves_the_documents_it_took_over_or_nothing() {
    let pair = Pair::new("documents-config");
    let (ours, theirs) = stores(&pair);
    let mut source = pair.source(&local(&ours));
    let mut known = Known::new();
    put(source.port, &mut known, "a", "content a");
    pair.attach();
    let elsewhere = pair.root.join("elsewhere");
    let elsewhere = local(elsewhere.to_str().unwrap());
    for env in [&[][..], &elsewhere] {
        let (code, out, err) = pair.go_live(env);
        assert_eq!(code, 2, "{err}");
        assert!(err.contains("NANOBPM_DOCUMENT_STORE_PATH"), "{err}");
        assert!(!out.contains("STANDBY_DRAINED"), "{out}");
    }
    assert_eq!(pair.leaders(), (true, false));
    put(source.port, &mut known, "b", "content b");
    let (code, _, err) = pair.go_live(&local(&theirs));
    assert_eq!(code, 0, "{err}");
    source.restarted();
    for env in [&[][..], &elsewhere] {
        refuses_to_serve(&pair.standby_dir(), env);
    }
    needs_its_documents(&pair, &known);
}

/// A leader whose document directory was moved away does not start, whatever
/// store is configured, and does not put an empty one there. With the
/// directory back it serves `known`.
fn needs_its_documents(pair: &Pair, known: &Known) {
    let theirs = stores(pair).1;
    let (own, aside) = (Path::new(&theirs), pair.root.join("aside"));
    std::fs::rename(own, &aside).unwrap();
    let configured = local(&theirs);
    // Twice: the first start must not make the second one pass.
    for env in [&configured[..], &configured, &[]] {
        refuses_to_serve(&pair.standby_dir(), env);
        assert!(!own.exists(), "a refused start created the store");
    }
    std::fs::rename(&aside, own).unwrap();
    let leader = Node::boot(&pair.standby_dir(), &configured);
    serves_documents(leader.port, known);
}

/// The new leader's documents do not reach the old source, so the first
/// change ends the way back. Reading them does not.
#[test]
fn a_rollback_after_a_document_change_is_refused() {
    for change in ["none", "upload", "delete"] {
        let pair = Pair::new("documents-rollback");
        let (ours, theirs) = stores(&pair);
        let mut source = pair.source(&local(&ours));
        let mut known = Known::new();
        put(source.port, &mut known, "a", "content a");
        pair.attach();
        let (code, _, err) = pair.go_live(&local(&theirs));
        assert_eq!(code, 0, "{err}");
        source.restarted();
        source.kill();
        let mut leader = Node::boot(&pair.standby_dir(), &local(&theirs));
        serves_documents(leader.port, &known);
        match change {
            "upload" => put(leader.port, &mut known, "b", "content b"),
            "delete" => remove(leader.port, &mut known, "a"),
            _ => assert_eq!(delete_document(leader.port, "unknown"), Some(404)),
        }
        leader.kill();
        let (code, _, err) = pair.rollback("rollback-release", &pair.standby_dir(), &[]);
        if change == "none" {
            assert_eq!(code, 0, "{err}");
            let (code, _, err) = pair.rollback("rollback-resume", &pair.source_dir(), &[]);
            assert_eq!(code, 0, "{err}");
            let source = pair.source(&local(&ours));
            put(source.port, &mut known, "c", "content c");
            serves_documents(source.port, &known);
        } else {
            assert_eq!(code, 1, "{change}: {err}");
            assert!(err.contains("changed documents"), "{err}");
            assert_eq!(pair.leaders(), (false, true));
        }
    }
}

/// Documents that differ stop the go-live, with the source serving on:
/// damaged content before the drain, anything else at the fence.
#[test]
fn a_standby_with_other_documents_does_not_lead() {
    for (file, damage, why) in [
        ("a.bin", "content X", "content hash"),
        ("a.json", "", "set of documents differs"),
    ] {
        let pair = Pair::new("documents-differ");
        let (ours, theirs) = stores(&pair);
        let source = pair.source(&local(&ours));
        let mut known = Known::new();
        put(source.port, &mut known, "a", "content a");
        pair.attach();
        let path = Path::new(&theirs).join(file);
        let old = std::fs::read_to_string(&path).unwrap();
        let new = if damage.is_empty() {
            old.replace("a.txt", "z.txt")
        } else {
            damage.to_string()
        };
        assert_ne!(old, new);
        // Not in place: the file may be a link.
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, new).unwrap();
        let (code, out, err) = pair.go_live(&local(&theirs));
        assert_eq!(code, 1, "{err}");
        assert!(err.contains(why), "{err}");
        assert_eq!(out.contains("STANDBY_DRAINED"), damage.is_empty(), "{out}");
        assert_eq!(pair.leaders(), (true, false));
        put(source.port, &mut known, "b", "content b");
    }
}

const WITHOUT_SOURCE: [&str; 4] = [
    "--new-leader",
    LEADER,
    "--source-unreachable",
    "--confirm-source-stopped",
];

/// Without the source, the standby leads with the documents it received, and
/// needs them at every later start; an empty store is one too.
#[test]
fn a_go_live_without_the_source_keeps_the_documents() {
    for documents in [&["a"][..], &[]] {
        let pair = Pair::new("documents-unreachable");
        let (ours, theirs) = stores(&pair);
        let mut source = pair.source(&local(&ours));
        let mut known = Known::new();
        for id in documents {
            put(source.port, &mut known, id, "content");
        }
        pair.attach();
        source.kill();
        let (code, _, err) = run(pair.command("go-live", &WITHOUT_SOURCE, &[]));
        assert_eq!(code, 2, "{err}");
        let (code, _, err) = run(pair.command("go-live", &WITHOUT_SOURCE, &local(&theirs)));
        assert_eq!(code, 0, "{err}");
        needs_its_documents(&pair, &known);
    }
}

/// A standby whose document directory is gone lost the documents it received:
/// no command puts an empty one there, so none leads without them.
#[test]
fn a_standby_without_its_document_directory_does_not_lead() {
    for documents in [&["a"][..], &[]] {
        let pair = Pair::new("documents-gone");
        let (ours, theirs) = stores(&pair);
        let own = Path::new(&theirs);
        let mut source = pair.source(&local(&ours));
        let mut known = Known::new();
        for id in documents {
            put(source.port, &mut known, id, "content");
        }
        pair.attach();
        assert!(
            own.exists(),
            "an attach creates the store, also an empty one"
        );
        std::fs::remove_dir_all(own).unwrap();
        // A change the follower would apply.
        put(source.port, &mut known, "later", "later content");
        let refused = |(code, out, err): (i32, String, String)| {
            assert_eq!(code, 1, "{err}");
            assert!(err.contains("is missing"), "{err}");
            assert!(!out.contains("STANDBY_DRAINED"), "{out}");
            assert!(!own.exists());
        };
        refused(run(pair.command("follow", &["--until-caught-up"], &[])));
        refused(pair.go_live(&local(&theirs)));
        // Nor does a server started there by mistake.
        refuses_to_serve(&pair.standby_dir(), &local(&theirs));
        assert!(!own.exists());
        source.kill();
        refused(run(pair.command(
            "go-live",
            &WITHOUT_SOURCE,
            &local(&theirs),
        )));
        assert_eq!(pair.leaders(), (true, false));
    }
}

// ---------------------------------------------------------------------------
// Move and upgrade of a loaded single node through a standby (#4335, ADR 0074
// sections 1 to 6): a source with history and live job workers, user tasks,
// timers and searches is attached, caught up and taken over, and the load
// keeps running against the new node.
// ---------------------------------------------------------------------------

/// Each instance waits on a user task, then a timer, then a service task.
const MOVE_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="m" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="moves" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="review" />
    <bpmn:userTask id="review"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:userTask>
    <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="wait" />
    <bpmn:intermediateCatchEvent id="wait"><bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
      <bpmn:timerEventDefinition id="t"><bpmn:timeDuration xsi:type="bpmn:tFormalExpression">PT1S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f3" sourceRef="wait" targetRef="work" />
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="move-work" /></bpmn:extensionElements><bpmn:incoming>f3</bpmn:incoming><bpmn:outgoing>f4</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:sequenceFlow id="f4" sourceRef="work" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg"><bpmndi:BPMNPlane id="pl" bpmnElement="moves">
    <bpmndi:BPMNShape id="s1" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s2" bpmnElement="review"><dc:Bounds x="180" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s3" bpmnElement="wait"><dc:Bounds x="330" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s4" bpmnElement="work"><dc:Bounds x="410" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s5" bpmnElement="end"><dc:Bounds x="560" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="e1" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="180" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e2" bpmnElement="f2"><di:waypoint x="280" y="118" /><di:waypoint x="330" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e3" bpmnElement="f3"><di:waypoint x="366" y="118" /><di:waypoint x="410" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e4" bpmnElement="f4"><di:waypoint x="510" y="118" /><di:waypoint x="560" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// The previous release's server binary for the cross-release move.
const PREVIOUS_RELEASE_BIN: &str = "NANOBPMN_PREVIOUS_RELEASE_BIN";

/// The instances the search API lists for `moves` in `state` (any when
/// `None`), each once, with the count it reports.
fn moves_found(port: u16, state: Option<&str>) -> (BTreeSet<String>, Found) {
    let mut filter = serde_json::json!({ "processDefinitionId": "moves" });
    if let Some(state) = state {
        filter["state"] = state.into();
    }
    let found = search_instances(port, &filter, 5000);
    let distinct: BTreeSet<String> = found.keys.iter().cloned().collect();
    assert_eq!(
        found.keys.len(),
        distinct.len(),
        "an instance is listed twice"
    );
    (distinct, found)
}

fn moves_searched(port: u16, state: Option<&str>) -> BTreeSet<String> {
    moves_found(port, state).0
}

/// The keys of the open user tasks of `moves`, when the node answers.
fn open_user_tasks(port: u16) -> Option<Vec<String>> {
    let body =
        r#"{"filter":{"processDefinitionId":"moves","state":"CREATED"},"page":{"limit":100}}"#;
    let (status, raw) = request(port, "POST", "/v2/user-tasks/search", body)?;
    (status == 200).then(|| {
        json(&raw)["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["userTaskKey"].as_str().unwrap().to_string())
            .collect()
    })
}

/// The live load: who acknowledged what, against whichever node `target`
/// names.
#[derive(Default)]
struct Acked {
    instances: BTreeSet<String>,
    user_tasks: BTreeSet<String>,
    jobs: BTreeSet<String>,
    /// Each acknowledged create, as time since the load started.
    writes: Vec<Duration>,
}

struct Load {
    target: Arc<std::sync::atomic::AtomicU16>,
    /// How many creates the node on each port acknowledged so far.
    created: Arc<Mutex<BTreeMap<u16, u64>>>,
    /// Of the writer. The workers only finish what it created.
    pace: Arc<Pace>,
    writer: Option<Background<Acked>>,
    workers: Vec<Background<Acked>>,
}

impl Load {
    /// One writer creating instances, one user-task worker and one job
    /// worker. Each asserts it never had one key acknowledged twice.
    fn start(port: u16) -> Self {
        let target = Arc::new(std::sync::atomic::AtomicU16::new(port));
        let created = Arc::new(Mutex::new(BTreeMap::new()));
        let pace = Pace::new();
        let began = Instant::now();
        let writer = {
            let (target, created) = (Arc::clone(&target), Arc::clone(&created));
            let pace = Arc::clone(&pace);
            Background::start(move |stop| {
                let mut acked = Acked::default();
                while !stop.load(Ordering::Relaxed) {
                    let port = target.load(Ordering::Relaxed);
                    let body = r#"{"processDefinitionId":"moves"}"#;
                    if pace.admits()
                        && let Some((200, raw)) =
                            request(port, "POST", "/v2/process-instances", body)
                    {
                        let key = json(&raw)["processInstanceKey"]
                            .as_str()
                            .unwrap()
                            .to_string();
                        assert!(
                            acked.instances.insert(key),
                            "a create was acknowledged twice"
                        );
                        acked.writes.push(began.elapsed());
                        // Counted for the node that answered: the target can
                        // have changed since the request was sent.
                        *created.lock().unwrap().entry(port).or_insert(0) += 1;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                acked
            })
        };
        let users = {
            let target = Arc::clone(&target);
            Background::start(move |stop| {
                let mut acked = Acked::default();
                while !stop.load(Ordering::Relaxed) {
                    let port = target.load(Ordering::Relaxed);
                    for task in open_user_tasks(port).unwrap_or_default() {
                        if acked.user_tasks.contains(&task) {
                            continue; // not projected as completed yet
                        }
                        let path = format!("/v2/user-tasks/{task}/completion");
                        if request(port, "POST", &path, "{}").is_some_and(|(s, _)| s == 204) {
                            acked.user_tasks.insert(task);
                        }
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                acked
            })
        };
        let jobs = {
            let target = Arc::clone(&target);
            Background::start(move |stop| {
                let mut acked = Acked::default();
                while !stop.load(Ordering::Relaxed) {
                    let port = target.load(Ordering::Relaxed);
                    // A short lock: a job handed out just before the switch
                    // whose completion met the fence is handed out again.
                    let body = r#"{"type":"move-work","maxJobsToActivate":20,"timeout":2000,"requestTimeout":-1}"#;
                    let Some((200, raw)) = request(port, "POST", "/v2/jobs/activation", body)
                    else {
                        std::thread::sleep(Duration::from_millis(20));
                        continue;
                    };
                    for job in json(&raw)["jobs"].as_array().unwrap() {
                        let key = job["jobKey"].as_str().unwrap().to_string();
                        assert!(
                            !acked.jobs.contains(&key),
                            "a completed job was handed out again"
                        );
                        if complete(port, &key) == Some(204) {
                            acked.jobs.insert(key);
                        }
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                acked
            })
        };
        Self {
            target,
            created,
            pace,
            writer: Some(writer),
            workers: vec![users, jobs],
        }
    }

    /// Points the load at the node on `port` and waits until that node
    /// acknowledged more than `creates` instances: the old node is fenced by
    /// now, but an answer it gave before can still arrive.
    fn moves_to(&self, port: u16, creates: u64, budget: Duration) {
        self.target.store(port, Ordering::Relaxed);
        self.acknowledged_by(port, creates, budget, "the new node acknowledges creates");
    }

    /// Waits until the node on `port` acknowledged more than `creates`
    /// instances, or fails with `what` after `budget`.
    fn acknowledged_by(&self, port: u16, creates: u64, budget: Duration, what: &str) {
        until_within(budget, what, || {
            let created = self.created.lock().unwrap();
            created.get(&port).is_some_and(|n| *n > creates)
        });
    }

    /// Stops creating instances and returns what was acknowledged; the
    /// workers go on.
    fn stop_writes(&mut self) -> Acked {
        self.writer
            .take()
            .map(Background::finish)
            .unwrap_or_default()
    }

    fn finish(mut self) -> Acked {
        let mut all = self.stop_writes();
        for w in self.workers {
            let a = w.finish();
            all.instances.extend(a.instances);
            all.user_tasks.extend(a.user_tasks);
            all.jobs.extend(a.jobs);
            all.writes.extend(a.writes);
        }
        all
    }
}

/// Answers each request with what `answer` returns for its path (nothing for
/// `None`), one thread per connection, until dropped.
fn stub_node(answer: impl Fn(&str) -> Option<String> + Send + Sync + 'static) -> StubNode {
    // port-owner: the accept thread, until the `StubNode` is dropped.
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    server.set_nonblocking(true).unwrap();
    let port = server.local_addr().unwrap().port();
    let accepting = Background::start(move |stop| {
        std::thread::scope(|scope| {
            while !stop.load(Ordering::Relaxed) {
                let Ok((mut stream, _)) = server.accept() else {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                };
                let answer = &answer;
                scope.spawn(move || {
                    stream.set_nonblocking(false).unwrap();
                    let mut got = Vec::new();
                    let mut buf = [0; 1024];
                    // Every request of the load has a JSON body.
                    while !got.ends_with(b"}") {
                        match stream.read(&mut buf) {
                            Ok(n) if n > 0 => got.extend_from_slice(&buf[..n]),
                            _ => return,
                        }
                    }
                    let got = String::from_utf8_lossy(&got);
                    let path = got.split_whitespace().nth(1).unwrap_or_default();
                    if let Some(body) = answer(path) {
                        let len = body.len();
                        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {len}\r\n\r\n");
                        let _ = stream.write_all((head + &body).as_bytes());
                    }
                });
            }
        });
    });
    StubNode {
        port,
        _accepting: accepting,
    }
}

struct StubNode {
    port: u16,
    _accepting: Background<()>,
}

/// A create the old node answers only after the switch says nothing about the
/// new node: `moves_to` waits for an answer from the new one.
#[test]
fn a_late_answer_of_the_old_node_is_not_progress_on_the_new_one() {
    const CREATE: &str = "/v2/process-instances";
    let (asked, switched) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let old = {
        let (asked, switched) = (Arc::clone(&asked), Arc::clone(&switched));
        stub_node(move |path| {
            if path != CREATE {
                return None;
            }
            asked.store(true, Ordering::Relaxed);
            until("the load moves on", || switched.load(Ordering::Relaxed));
            Some(r#"{"processInstanceKey":"1"}"#.to_string())
        })
    };
    let answered = Arc::new(AtomicBool::new(false));
    let new = {
        let (answered, switched) = (Arc::clone(&answered), Arc::clone(&switched));
        let next = AtomicU64::new(2);
        stub_node(move |path| {
            // Any request here means the load has switched.
            switched.store(true, Ordering::Relaxed);
            if path != CREATE {
                return None;
            }
            // Long enough for a wait satisfied by the old answer to return.
            std::thread::sleep(Duration::from_millis(500));
            answered.store(true, Ordering::Relaxed);
            let key = next.fetch_add(1, Ordering::Relaxed);
            Some(format!(r#"{{"processInstanceKey":"{key}"}}"#))
        })
    };
    let load = Load::start(old.port);
    until("a create is under way on the old node", || {
        asked.load(Ordering::Relaxed)
    });
    load.moves_to(new.port, 0, BUDGET);
    assert!(
        answered.load(Ordering::Relaxed),
        "the old node's answer counted for the new node"
    );
    let acked = load.finish();
    assert!(
        acked.instances.contains("1"),
        "the late answer still counts"
    );
}

/// Removes the archive-capture progress from a read model's [`rows`]: the
/// `terminal_capture` table and the `terminal_capture_*` rows of `meta` (epoch,
/// rotor, position). Each node captures into its own archive file at its own
/// pace, so these rows differ between two nodes with the same history.
fn drop_capture_progress(side: &mut BTreeMap<String, Vec<String>>) {
    side.remove("terminal_capture");
    if let Some(meta) = side.get_mut("meta") {
        meta.retain(|r| !r.starts_with("Text(\"terminal_capture_"));
    }
}

/// Two nodes with the same history but different archive-capture progress
/// compare equal; any other difference still shows.
#[test]
fn capture_progress_is_not_part_of_the_compared_history() {
    let side = |capture: &str, epoch: &str, rotor: &str, instance: &str, exported: &str| {
        let mut side = BTreeMap::from([
            ("process_instances".to_string(), vec![instance.to_string()]),
            ("terminal_capture".to_string(), vec![capture.to_string()]),
            (
                "meta".to_string(),
                vec![
                    format!("Text(\"exported_position\")|{exported}"),
                    format!("Text(\"terminal_capture_epoch\")|{epoch}"),
                    format!("Text(\"terminal_capture_rotor\")|{rotor}"),
                ],
            ),
        ]);
        drop_capture_progress(&mut side);
        side
    };
    let (done, queued) = (
        "Integer(1)|Integer(2)|Integer(9)|Integer(111)",
        "Integer(1)|Integer(0)|Integer(3)|Integer(222)",
    );
    let (active, completed) = (
        "Integer(1)|Text(\"ACTIVE\")",
        "Integer(1)|Text(\"COMPLETED\")",
    );
    let (seven, eight) = ("Integer(7)", "Integer(8)");
    let source = side(done, "Integer(111)", "Integer(1)", completed, seven);
    let standby =
        |instance, exported| side(queued, "Integer(222)", "Integer(2)", instance, exported);
    assert_eq!(source, standby(completed, seven), "capture progress only");
    assert_ne!(source, standby(active, seven), "an instance differs");
    assert_ne!(source, standby(completed, eight), "the position differs");
}

/// Moves a loaded node, served by `source_bin`, to a standby on this build.
fn move_a_loaded_node(tag: &str, source_bin: &Path) {
    let pair = Pair::under_load(tag);
    let mut source = pair.source_with(source_bin, &pair.source_dir(), &[WHOLE_JOURNAL]);
    deploy(source.port, "moves.bpmn", MOVE_BPMN);
    // History: instances that ran to the end before the standby exists.
    let mut load = Load::start(source.port);
    until("some instances complete on the source", || {
        moves_searched(source.port, Some("COMPLETED")).len() >= 5
    });

    pair.attach();
    // The load keeps running through the catch-up and the go-live.
    let (code, out, err) = pair.go_live_under_load(&load.pace, &[]);
    assert_eq!(code, 0, "go-live: {err}");
    assert!(out.contains("STANDBY_LEADING"), "{out}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
    // The history both sides hold at the fence is the same, row for row.
    let history = |dir: &Path| rows(&dir.join("read-model.sqlite"));
    let (mut old, mut new) = (history(&pair.source_dir()), history(&pair.standby_dir()));
    for side in [&mut old, &mut new] {
        drop_capture_progress(side);
    }
    // Attaching migrates the standby's store to its own release's schema, so
    // across releases the schema stamps differ by design: compare them apart,
    // and the history row for row only when the schemas match.
    let schema = |side: &mut BTreeMap<String, Vec<String>>| {
        let meta = side.entry("meta".to_string()).or_default();
        let (stamps, rest): (Vec<String>, Vec<String>) = meta.drain(..).partition(|r| {
            r.starts_with("Text(\"schema_version\")|")
                || r.starts_with("Text(\"schema_fingerprint\")|")
        });
        *meta = rest;
        stamps
    };
    let (old_schema, new_schema) = (schema(&mut old), schema(&mut new));
    for (table, rows) in &old {
        if old_schema == new_schema {
            assert_eq!(Some(rows), new.get(table), "table {table}");
        } else {
            // A migration may reshape a table's columns, never drop its history.
            let moved = new.get(table).map(Vec::len);
            assert_eq!(Some(rows.len()), moved, "table {table} across schemas");
        }
    }

    // The load moves to the new node and keeps running there.
    let leader = Node::boot(&pair.standby_dir(), &[WHOLE_JOURNAL]);
    load.moves_to(leader.port, 5, BUDGET);
    let written = load.stop_writes();
    // The load's whole backlog, not one step: a slow machine works it off slowly.
    until_within(
        BUDGET * 5,
        "every instance completes on the new node",
        || {
            let all = moves_searched(leader.port, None);
            written.instances.is_subset(&all)
                && moves_searched(leader.port, Some("COMPLETED")).len() >= all.len()
        },
    );
    let mut acked = load.finish();
    acked.instances.extend(written.instances);

    // Search results and counts match the journal, and each other.
    let (listed, all) = moves_found(leader.port, None);
    let (completed, done) = moves_found(leader.port, Some("COMPLETED"));
    assert_eq!(listed, completed);
    for found in [all, done] {
        let (total, listed) = (found.total, listed.len() as u64);
        // A capped count says so, and is then only a lower bound.
        assert!(
            total == listed || (found.more && total < listed),
            "the count {total} does not match the {listed} results"
        );
    }
    let after = create_n(leader.port, 1);
    assert!(
        after.is_disjoint(&acked.instances),
        "a key was given out twice"
    );
    drop(leader);
    drop(source);

    // In the new node's journal: every instance once, and every user task,
    // timer and job settled once.
    let events = whole_journal(&pair.standby_dir());
    let (mut created, mut finished) = (BTreeSet::new(), BTreeSet::new());
    // Each settlement, keyed by its own key, to the instance that owns it.
    let (mut fired, mut jobs, mut tasks) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for e in &events {
        match e {
            Event::ProcessInstanceCreated { instance_key, .. } => {
                assert!(created.insert(instance_key.to_string()), "created twice");
            }
            Event::ProcessInstanceCompleted { instance_key } => {
                assert!(finished.insert(instance_key.to_string()), "completed twice");
            }
            Event::TimerTriggered {
                timer_key,
                instance_key,
                ..
            } => {
                let owner = instance_key.to_string();
                assert!(
                    fired.insert(timer_key.to_string(), owner).is_none(),
                    "a timer fired twice"
                );
            }
            Event::JobCompleted {
                job_key,
                instance_key,
                ..
            } => {
                let owner = instance_key.to_string();
                assert!(
                    jobs.insert(job_key.to_string(), owner).is_none(),
                    "a job completed twice"
                );
            }
            Event::UserTaskCompleted {
                user_task_key,
                instance_key,
                ..
            } => {
                let owner = instance_key.to_string();
                assert!(
                    tasks.insert(user_task_key.to_string(), owner).is_none(),
                    "a task completed twice"
                );
            }
            _ => {}
        }
    }
    assert!(
        acked.instances.is_subset(&created),
        "an acknowledged create was lost"
    );
    assert!(
        acked.jobs.iter().all(|j| jobs.contains_key(j)),
        "an acknowledged job completion was lost"
    );
    assert!(
        acked.user_tasks.iter().all(|t| tasks.contains_key(t)),
        "an acknowledged task completion was lost"
    );
    // Every instance the journal created is listed and completed, even one
    // whose create response was lost; only the final `after` instance is not.
    let created: BTreeSet<String> = created.difference(&after).cloned().collect();
    let finished: BTreeSet<String> = finished.difference(&after).cloned().collect();
    assert_eq!(
        created, listed,
        "the journal's instances are the listed ones"
    );
    assert_eq!(finished, listed, "every listed instance completed");
    // Each listed instance settled exactly one timer, job and user task.
    for (kind, settled) in [("timer", &fired), ("job", &jobs), ("user task", &tasks)] {
        let mut per: BTreeMap<&String, usize> = listed.iter().map(|k| (k, 0)).collect();
        for owner in settled.values() {
            let count = per.get_mut(owner);
            assert!(count.is_some(), "a {kind} settled for unlisted {owner}");
            if let Some(count) = count {
                *count += 1;
            }
        }
        for (instance, count) in per {
            assert_eq!(count, 1, "{kind} settlements of {instance}");
        }
    }
}

/// The same release on both sides.
#[test]
fn a_loaded_node_moves_through_a_standby() {
    move_a_loaded_node("move", &common::server_bin());
}

/// The source on the previous release, the standby on this one: an upgrade.
/// `scripts/upgrade-harness.sh standby-run` (nightly) derives the newest
/// published release from the release tags. It skips, with the reason, while
/// that release has no standby source side; from the first one that has it on,
/// it builds that release's server and runs this test, with no edit here.
#[test]
#[ignore = "needs NANOBPMN_PREVIOUS_RELEASE_BIN; run via scripts/upgrade-harness.sh standby-run"]
fn a_loaded_node_upgrades_through_a_standby() {
    let bin = std::env::var_os(PREVIOUS_RELEASE_BIN)
        .expect("NANOBPMN_PREVIOUS_RELEASE_BIN must name the previous release's server binary");
    move_a_loaded_node("upgrade", Path::new(&bin));
}

/// How long one start of a node may take in the rehearsal, in seconds.
const REHEARSAL_START_SECS: &str = "NANOBPMN_REHEARSAL_START_SECS";

/// The start budget `value` names, or an hour: a large directory can recover
/// for many minutes (ADR 0074 measured 562 s for one first start).
fn rehearsal_budget(value: Option<&str>) -> Duration {
    Duration::from_secs(value.map_or(3600, |v| {
        v.trim()
            .parse()
            .expect("NANOBPMN_REHEARSAL_START_SECS must be a number of seconds")
    }))
}

#[test]
fn a_rehearsal_may_start_for_longer_than_a_test() {
    assert!(rehearsal_budget(None) > Duration::from_secs(562));
    assert_eq!(rehearsal_budget(Some("7200")), Duration::from_secs(7200));
}

/// Manual large-data mode: rehearses a move on a copy of a real data
/// directory. Run with
/// `NANOBPMN_REHEARSAL_DATA_DIR=<dir> cargo test --test standby_go_live_e2e
/// rehearse_a_move -- --ignored --nocapture`. The directory itself is never
/// written: the source serves a copy. Reports the copy time, the catch-up
/// time, the source's latency during the copy, and the write pause. Each start
/// may take an hour, or `NANOBPMN_REHEARSAL_START_SECS`.
#[test]
#[ignore = "manual: needs NANOBPMN_REHEARSAL_DATA_DIR"]
fn rehearse_a_move_on_a_copy_of_real_data() {
    let from = PathBuf::from(
        std::env::var_os("NANOBPMN_REHEARSAL_DATA_DIR")
            .expect("set NANOBPMN_REHEARSAL_DATA_DIR to the data directory to rehearse on"),
    );
    let budget = rehearsal_budget(std::env::var(REHEARSAL_START_SECS).ok().as_deref());
    let bin = common::server_bin();
    let pair = Pair::under_load("rehearsal");
    copy_dir(&from, &pair.source_dir());
    let mut source = pair.source_within(&bin, &pair.source_dir(), &[], budget);
    deploy(source.port, "moves.bpmn", MOVE_BPMN);
    let load = Load::start(source.port);
    // The write gap across the switch is measured from a create on the source.
    load.acknowledged_by(
        source.port,
        0,
        budget,
        "the source acknowledged no create before the go-live",
    );

    // Source latency while the standby copies its base.
    let probe = {
        let port = source.port;
        Background::start(move |stop| {
            let mut took = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let at = Instant::now();
                let body = r#"{"page":{"limit":10}}"#;
                if request(port, "POST", "/v2/process-instances/search", body).is_some() {
                    took.push(at.elapsed());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            took
        })
    };
    let began = Instant::now();
    pair.attach();
    let copy_time = began.elapsed();
    let mut latency = probe.finish();
    latency.sort();

    // Catch-up until the drain, then the paused handover.
    let mut go = pair.unpaced_go_live(&[]);
    go.stdout(Stdio::piped());
    let began = Instant::now();
    let mut child = go.spawn().unwrap();
    let (mut drained, mut leading) = (None, None);
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        let line = line.unwrap();
        if line.starts_with("STANDBY_DRAINED") {
            drained = Some(began.elapsed());
        } else if line.starts_with("STANDBY_LEADING") {
            leading = Some(began.elapsed());
        }
    }
    assert!(child.wait().unwrap().success(), "go-live failed");
    source.restarted();
    let (drained, leading) = (drained.unwrap(), leading.unwrap());
    // The writer moves on to the new node, so the pause it sees ends there.
    let leader = Node::boot_with(&bin, &pair.standby_dir(), &[], budget);
    load.moves_to(leader.port, 0, budget);
    let acked = load.finish();
    // Only this load's instances: the copied history can be any size.
    until_within(budget, "the search lists every acknowledged create", || {
        acked
            .instances
            .is_subset(&moves_searched(leader.port, None))
    });

    let pct = |p: usize| latency.get(latency.len().saturating_sub(1) * p / 100);
    let pause = acked
        .writes
        .windows(2)
        .map(|w| w[1].saturating_sub(w[0]))
        .max()
        .unwrap_or_default();
    println!("REHEARSAL copy_time={copy_time:?}");
    println!("REHEARSAL catch_up_time={drained:?}");
    println!(
        "REHEARSAL source_latency_during_copy p50={:?} p99={:?} max={:?} samples={}",
        pct(50),
        pct(99),
        latency.last(),
        latency.len()
    );
    println!(
        "REHEARSAL write_pause drain_to_lead={:?} longest_gap_between_acked_writes={pause:?}",
        leading.saturating_sub(drained)
    );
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
    let job = activate(source.port, 1, 600_000).pop_first().unwrap();
    assert_eq!(complete(source.port, &job), Some(204));
    pair.attach();
    let again = complete(source.port, &job).unwrap();
    assert_ne!(again, 204, "completed already");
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
