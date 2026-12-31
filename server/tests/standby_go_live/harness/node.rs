//! One server process: its start, its output and its end.

use std::io::{BufRead, BufReader};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::*;
use crate::server_guard::ServerGuard;
use crate::{common, ports};

/// A server process. A source that fences itself restarts in place and
/// reports its port again.
pub(crate) struct Node {
    /// `None` once killed.
    pub(crate) child: Option<ServerGuard>,
    pub(crate) ports: std::sync::mpsc::Receiver<u16>,
    pub(crate) port: u16,
    /// How long one start may take.
    budget: Duration,
    /// What the server printed to stdout so far.
    pub(crate) log: Log,
    /// What the server wrote to stderr so far.
    pub(crate) stderr: Arc<Mutex<String>>,
    /// Disconnected once all of stderr is in `stderr`.
    stderr_end: std::sync::mpsc::Receiver<()>,
}

/// What a process printed so far, line by line, with the time it was read.
pub(crate) type Log = Arc<Mutex<Vec<(Instant, String)>>>;

/// Collects what `child` prints; the ports it reports are also sent,
/// each once its line is in the log.
pub(crate) fn watch(child: &mut ServerGuard) -> (Log, std::sync::mpsc::Receiver<u16>) {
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
    /// Runs `bin`, or this build for `None`.
    pub(crate) fn spawn(bin: Option<&Path>, data: &Path, env: &[(&str, &str)]) -> ServerGuard {
        let mut command = Self::command(bin, data, env);
        ServerGuard::new(command.spawn().expect("spawn the server"))
    }

    /// The server command for `bin`, or this build for `None`, on `data`.
    pub(crate) fn command(bin: Option<&Path>, data: &Path, env: &[(&str, &str)]) -> Command {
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
            .env("NO_COLOR", "1")
            .envs(env.iter().copied());
        command
    }

    pub(crate) fn boot(data: &Path, env: &[(&str, &str)]) -> Self {
        Self::boot_with(None, data, env, BUDGET)
    }

    /// [`Node::boot`] with the server binary `bin`, or this build for `None`,
    /// which may take `budget` to start.
    pub(crate) fn boot_with(
        bin: Option<&Path>,
        data: &Path,
        env: &[(&str, &str)],
        budget: Duration,
    ) -> Self {
        Self::try_boot(bin, data, env, budget).unwrap_or_else(|why| panic!("{why}"))
    }

    /// Starts a server and waits until it answers. The error says what the
    /// wait last saw, whether the server still runs, and what it wrote.
    pub(crate) fn try_boot(
        bin: Option<&Path>,
        data: &Path,
        env: &[(&str, &str)],
        budget: Duration,
    ) -> Result<Self, String> {
        let mut node = Self::start(Self::command(bin, data, env), budget);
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
    pub(crate) fn start(mut command: Command, budget: Duration) -> Self {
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

    pub(crate) fn next_port(&mut self, what: &str) -> Result<u16, String> {
        self.ports
            .recv_timeout(self.budget)
            .map_err(|e| self.report(what, &format!("no port reported ({e})")))
    }

    pub(crate) fn has_exited(&mut self) -> bool {
        self.child.as_mut().is_some_and(|c| c.exited().is_some())
    }

    /// Why the wait for `what` failed.
    pub(crate) fn report(&mut self, what: &str, last: &str) -> String {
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
        let state = match self.child.as_ref().map(ServerGuard::exited) {
            None => "killed by the test".to_string(),
            Some(None) => "still running".to_string(),
            Some(Some(status)) => format!("ended with {status}"),
        };
        let stderr = self.stderr.lock().unwrap();
        format!("{what}: last saw: {last}; the server: {state}; its stderr:\n{stderr}")
    }

    /// Waits for the restart after the fence. It keeps its port: the clients of
    /// the source still use it, and must not reach another test's server there.
    pub(crate) fn restarted(&mut self) {
        let port = self
            .next_port("it restarts fenced")
            .unwrap_or_else(|why| panic!("{why}"));
        assert_eq!(port, self.port, "the source moved to another port");
    }

    pub(crate) fn kill(&mut self) {
        self.child = None;
    }

    /// Waits for a node that kills itself at a crash point.
    pub(crate) fn died(&mut self) {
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

/// The server does not start on `dir`, and says why.
pub(crate) fn refuses_to_serve(dir: &Path, env: &[(&str, &str)]) {
    refuses_to_serve_with(None, dir, env);
}

/// Returns what it said on stderr.
pub(crate) fn refuses_to_serve_with(
    bin: Option<&Path>,
    dir: &Path,
    env: &[(&str, &str)],
) -> String {
    let (code, _, err) = run(Node::command(bin, dir, env));
    assert_eq!(code, 2, "{err}");
    err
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
