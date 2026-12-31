//! A source and its standby: their directories, servers and commands.

#[cfg(target_os = "linux")]
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::Instant;

use nano_server_storage::handover;
use nano_server_storage::handover::Record;

use super::*;
use crate::bounded_command::{COMMAND_BUDGET, run_watched, run_within};
use crate::server_guard::ServerGuard;
use crate::{common, ports};

pub(crate) const SECRET: &str = "go-live-e2e-secret-0123456789abcdef";

pub(crate) const LEADER: &str = "http://new.example.com";

/// How long a drained source waits for its fence before it serves again, and
/// a standby for the drain.
pub(crate) const DRAIN_TIMEOUT: &str = "NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS";

pub(crate) const CRASH: &str = "NANOBPMN_DEBUG_HANDOVER_CRASH";

/// No periodic snapshot, so only the go-live's checkpoints move events out of
/// the hot journal, and [`whole_journal`] finds them all, however slowly a test
/// ran.
pub(crate) const WHOLE_JOURNAL: (&str, &str) = ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "0");

/// A source's and a standby's directories, removed at the end.
pub(crate) struct Pair {
    pub(crate) root: PathBuf,
    /// The source's internal listener, fixed so a restart is found again.
    pub(crate) internal: u16,
    /// The source's public listener, fixed for its clients: while a source
    /// restarts they reach nothing, and never another test's server.
    public: u16,
    /// The binary that runs the source, `None` for this build. The standby is
    /// always this build.
    pub(crate) source_bin: Option<PathBuf>,
    /// Set for every server and command of this pair.
    pub(crate) env: Vec<(String, String)>,
}

impl Pair {
    pub(crate) fn new(tag: &str) -> Self {
        Self::with_source(tag, None)
    }

    pub(crate) fn with_source(tag: &str, source_bin: Option<PathBuf>) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "nanobpmn-go-live-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(root.join("source")).unwrap();
        let [internal, public] = ports::reserve_ports::<2>();
        Self {
            root,
            internal,
            public,
            source_bin,
            env: Vec::new(),
        }
    }

    /// A pair whose source is written to throughout the go-live. No lag delays
    /// the drain of [`Pair::go_live_under_load`], so the paused source may not
    /// give up on a slow machine after its default 30 s.
    pub(crate) fn under_load(tag: &str, source_bin: Option<PathBuf>) -> Self {
        let mut pair = Self::with_source(tag, source_bin);
        pair.env = vec![(DRAIN_TIMEOUT.into(), "600000".into())];
        pair
    }

    /// Runs the go-live of a pair [`Pair::under_load`] while clients write at
    /// `pace`. Writers that do not wait for the standby outrun it on a slow
    /// machine: each round then takes longer than the one before, and the
    /// go-live may never end (#4755). With 8 busy loops on 2 CPUs a whole test
    /// with a paced go-live took up to 83 s, so [`COMMAND_BUDGET`] is enough;
    /// after it the command is killed and the test fails with its output.
    pub(crate) fn go_live_under_load(
        &self,
        pace: &Pace,
        env: &[(&str, &str)],
    ) -> (i32, String, String) {
        pace.limit();
        let done = run_watched(self.unpaced_go_live(env), COMMAND_BUDGET, |line| {
            if line.starts_with(ROUND) {
                pace.round();
            }
        });
        pace.lift();
        done
    }

    /// The command of [`Pair::go_live_under_load`]. Only a rehearsal, which
    /// measures an unpaced load, runs it directly.
    pub(crate) fn unpaced_go_live(&self, env: &[(&str, &str)]) -> Command {
        assert!(
            self.shared_env().any(|(k, _)| k == DRAIN_TIMEOUT),
            "an unbounded lag needs a source that waits for it: use Pair::under_load"
        );
        let mut args = vec!["--new-leader", LEADER, "--ready-ms", "50"];
        args.extend(["--max-lag-events", "100000000"]);
        self.command("go-live", &args, env)
    }

    pub(crate) fn source_dir(&self) -> PathBuf {
        self.root.join("source")
    }

    pub(crate) fn standby_dir(&self) -> PathBuf {
        self.root.join("standby")
    }

    pub(crate) fn source(&self, env: &[(&str, &str)]) -> Node {
        self.source_on(&self.source_dir(), env)
    }

    /// Serves `dir` at the source's address.
    pub(crate) fn source_on(&self, dir: &Path, env: &[(&str, &str)]) -> Node {
        self.try_source_on(dir, env)
            .unwrap_or_else(|why| panic!("{why}"))
    }

    pub(crate) fn try_source_on(&self, dir: &Path, env: &[(&str, &str)]) -> Result<Node, String> {
        self.try_source_within(dir, env, BUDGET)
    }

    /// [`Pair::try_source_on`] that may take `budget` to start.
    pub(crate) fn try_source_within(
        &self,
        dir: &Path,
        env: &[(&str, &str)],
        budget: Duration,
    ) -> Result<Node, String> {
        let bin = self.source_bin.as_deref();
        self.with_source_env(env, |all| Node::try_boot(bin, dir, all, budget))
    }

    /// Calls `run` with the settings of a source, and `env`.
    pub(crate) fn with_source_env<T>(
        &self,
        env: &[(&str, &str)],
        run: impl FnOnce(&[(&str, &str)]) -> T,
    ) -> T {
        let internal = format!("127.0.0.1:{}", self.internal);
        let public = self.public.to_string();
        let outbox = self.root.join("outbox");
        let mut all = vec![
            ("PORT", public.as_str()),
            ("NANOBPMN_STANDBY_SOURCE", "1"),
            ("NANOBPMN_STANDBY_OUTBOX", outbox.to_str().unwrap()),
            ("NANOBPMN_INTERNAL_ADDR", internal.as_str()),
        ];
        all.extend(self.shared_env());
        all.extend_from_slice(env);
        run(&all)
    }

    pub(crate) fn shared_env(&self) -> impl Iterator<Item = (&str, &str)> {
        self.env.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    pub(crate) fn command(&self, sub: &str, extra: &[&str], env: &[(&str, &str)]) -> Command {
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

    pub(crate) fn attach(&self) {
        self.attach_within(COMMAND_BUDGET);
    }

    /// [`Pair::attach`] that may take `budget`: it copies the whole source.
    pub(crate) fn attach_within(&self, budget: Duration) {
        let (code, _, err) = run_within(self.command("attach", &[], &[]), budget);
        assert_eq!(code, 0, "attach: {err}");
    }

    pub(crate) fn go_live(&self, env: &[(&str, &str)]) -> (i32, String, String) {
        let args = ["--new-leader", LEADER, "--ready-ms", "50"];
        run(self.command("go-live", &args, env))
    }

    /// Starts a go-live that the test does not wait for at once.
    pub(crate) fn start_go_live(&self, env: &[(&str, &str)]) -> ServerGuard {
        let args = ["--new-leader", LEADER, "--ready-ms", "50"];
        let mut command = self.command("go-live", &args, env);
        command.stdout(Stdio::null()).stderr(Stdio::null());
        ServerGuard::new(command.spawn().expect("start a go-live"))
    }

    pub(crate) fn proof(&self) -> PathBuf {
        self.root.join("release.json")
    }

    /// Runs one half of a rollback on `dir`, each with its own side's binary.
    pub(crate) fn rollback(
        &self,
        sub: &str,
        dir: &Path,
        env: &[(&str, &str)],
    ) -> (i32, String, String) {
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

    pub(crate) fn record(&self, dir: &Path) -> Option<Record> {
        handover::load(dir).unwrap()
    }

    /// Whether each directory may be served now, by its durable record.
    pub(crate) fn leaders(&self) -> (bool, bool) {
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
pub(crate) fn run(command: Command) -> (i32, String, String) {
    run_within(command, COMMAND_BUDGET)
}

/// What a following standby prints once per round.
pub(crate) const ROUND: &str = "STANDBY_LAG ";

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
    let child = std::thread::spawn(move || ServerGuard::new(command.spawn().unwrap()))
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
