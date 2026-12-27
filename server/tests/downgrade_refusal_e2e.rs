//! Downgrade refusal with a real previous-release binary (#4005).
//!
//! `crates/nano-server-storage/tests/cross_release_recovery.rs` (#3964) checks
//! downgrade refusal in-process, by applying a frozen copy of the previous
//! release's reader contract to the storage this build writes. This harness
//! checks the same property with the previous release's own binary:
//!
//! 1. this build runs a single node over a fresh data directory with engine
//!    authorization enforcement on, so it writes the one-way enforcement-policy
//!    fence (#3958), and snapshots and compacts it;
//! 2. the previous release's server binary is started over that data and must
//!    **fail closed**: exit non-zero, naming the record it cannot decode,
//!    without ever serving, and without changing a byte of the storage (no
//!    silent skip of the record, no rewind to an older state).
//!
//! The previous release is the newest release that predates the record under
//! test (`EnforcementPolicyFenced`, the only record this scenario writes),
//! named by `NANO_DOWNGRADE_OLD_BIN`.
//!
//! A second scenario (#4563) interrupts a Raft snapshot adoption after its
//! rebase floor. The newest release that does not know the staged base
//! (`NANO_ADOPTION_OLD_BIN`) must refuse it the same way, and this build must
//! then finish the adoption.
//!
//! Both binaries are built from their tags by
//! `scripts/upgrade-harness.sh downgrade-run`, which CI runs nightly
//! (`.github/workflows/upgrade-harness.yml`); the scenarios are ignored without
//! them.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

mod common;

use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    process::{Child, Command},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// The record this build writes that the previous release cannot decode.
const VARIANT: &str = "EnforcementPolicyFenced";
/// From spawn until this build reports its port and answers HTTP.
const READY: Duration = Duration::from_secs(60);
/// Until the previous release exits over the fenced storage.
const REFUSAL: Duration = Duration::from_secs(120);

fn scratch() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::var("NANO_UPGRADE_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir())
        .join(format!("nano-downgrade-{}-{nanos}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    root
}

/// Turns on what makes this build write the record [`VARIANT`].
fn enforcing(mut cmd: Command) -> Command {
    cmd.env("NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT", "true");
    cmd
}

/// Starts the server `cmd` over `data` with stdout and stderr written to `log`.
fn spawn(mut cmd: Command, data: &Path, log: &Path) -> Child {
    let file = fs::File::create(log).unwrap();
    cmd.env("NANOBPMN_DATA_DIR", data)
        .env("PORT", "0")
        // No periodic maintenance: a periodic snapshot prunes the cold
        // archive, which could drop the fence from replayable history. The
        // test snapshots and compacts once itself, without pruning.
        .env("NANOBPMN_SNAPSHOT_INTERVAL_MS", "0")
        // The harness waits for an INFO line; never inherit a quieter filter.
        .env("RUST_LOG", "info")
        .stdout(file.try_clone().unwrap())
        .stderr(file);
    cmd.spawn().expect("spawn server")
}

/// Owns a server child and kills it on drop, so a failed assertion never
/// strands a server.
///
/// The reap state is part of the guard: once `try_wait` or `wait` has
/// returned a status, the child's ID may belong to another process (group),
/// so the guard never signals it again. `kill` and `Drop` are idempotent.
struct Guard {
    child: Child,
    reaped: bool,
    signals_sent: u32,
}

impl Guard {
    fn new(child: Child) -> Self {
        Self {
            child,
            reaped: false,
            signals_sent: 0,
        }
    }

    /// The exit status if the child has exited, WITHOUT reaping it on Unix
    /// (`waitid(WNOWAIT)`): the zombie keeps holding its ID, so `kill` can
    /// still signal the whole process group (any subprocess the server left
    /// behind) before it reaps the child. Off Unix, `Child::try_wait`, which
    /// reaps and records it.
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        if self.reaped {
            return self.child.try_wait();
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            // SAFETY: `info` is a plain-old-data out-parameter; WNOWAIT leaves
            // the child waitable, so `kill` still reaps it later.
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            let rc = unsafe {
                libc::waitid(
                    libc::P_PID,
                    self.child.id() as libc::id_t,
                    &mut info,
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if rc != 0 {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: valid to read after a successful WEXITED waitid; pid 0
            // means "not exited yet".
            let (pid, status) = unsafe { (info.si_pid(), info.si_status()) };
            if pid == 0 {
                return Ok(None);
            }
            let raw = if info.si_code == libc::CLD_EXITED {
                (status & 0xff) << 8
            } else {
                status & 0x7f
            };
            Ok(Some(std::process::ExitStatus::from_raw(raw)))
        }
        #[cfg(not(unix))]
        {
            let status = self.child.try_wait()?;
            if status.is_some() {
                self.reaped = true;
            }
            Ok(status)
        }
    }

    /// `Child::wait`, recording the reaped child.
    fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        let status = self.child.wait()?;
        self.reaped = true;
        Ok(status)
    }

    /// Kills the child's process group while the child is unreaped, then
    /// reaps it. A no-op once the child is reaped.
    fn kill(&mut self) {
        if self.reaped {
            return;
        }
        self.signals_sent = self.signals_sent.saturating_add(1);
        #[cfg(unix)]
        // SAFETY: server children are process-group leaders
        // (`server_command_for`), and the child is not yet reaped, so its ID
        // still names its own group.
        unsafe {
            libc::kill(-(self.child.id() as i32), libc::SIGKILL);
        }
        #[cfg(not(unix))]
        let _ = self.child.kill();
        if self.child.wait().is_ok() {
            self.reaped = true;
        }
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.kill();
    }
}

fn listening_port(log: &Path) -> Option<u16> {
    listening_port_in(&fs::read_to_string(log).ok()?)
}

fn listening_port_in(log: &str) -> Option<u16> {
    log.lines().find_map(|l| {
        l.trim()
            .strip_prefix("LISTENING_PORT=")
            .and_then(|p| p.parse().ok())
    })
}

/// The status of `GET path`, `None` when the server did not answer.
fn get(port: u16, path: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .ok()?;
    let mut head = String::new();
    let _ = stream.read_to_string(&mut head);
    head.split_whitespace().nth(1)?.parse().ok()
}

/// The status of a JSON `POST path`, `None` when the server did not answer.
fn post(port: u16, path: &str, body: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut head = String::new();
    let _ = stream.read_to_string(&mut head);
    head.split_whitespace().nth(1)?.parse().ok()
}

/// The directory holding this build's segmented journal under `data`.
fn journal_dir(data: &Path) -> PathBuf {
    fn find(dir: &Path) -> Option<PathBuf> {
        let mut subdirs = Vec::new();
        for entry in fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                subdirs.push(path);
            } else if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal."))
            {
                return Some(dir.to_path_buf());
            }
        }
        subdirs.iter().find_map(|d| find(d))
    }
    find(data).unwrap_or_else(|| panic!("no journal under {}", data.display()))
}

/// Takes one snapshot of the stopped node's journal in `dir` and compacts the
/// covered prefix into the cold archive, never pruning it.
fn snapshot_and_compact(dir: &Path) {
    use nano_server_storage::{
        journal::Journal,
        seglog::{compact, write_snapshot},
    };
    let (mut journal, recovery) = Journal::open_segmented(dir).expect("open segmented");
    assert!(
        journal.engine().enforcement_policy_fenced(),
        "this build's journal holds no fence"
    );
    let shared = std::sync::Arc::clone(&recovery.shared);
    let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
    write_snapshot(dir, snap, covered).expect("write snapshot");
    assert!(compact(&shared, covered) >= 1, "nothing compacted");
}

/// Whether the journal files in `files` (the storage inventory) hold the whole
/// event history from index 0, with no gap: the cold archive
/// (`journal.cold.<start>.<end>.jsonl.z`) chains from 0, and the first sealed
/// segment (`journal.seg.<start>.jsonl`) or the active one (start in
/// `journal.head`, 0 when absent) begins no later than the archive ends. Only
/// then must the previous release replay every record, the fence included, and
/// name it in its refusal, rather than refuse on a gap in the history.
fn history_from_zero(files: &BTreeMap<PathBuf, Vec<u8>>) -> bool {
    let mut cold = Vec::new();
    let mut live = Vec::new();
    for (path, bytes) in files {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Some(range) = name
            .strip_prefix("journal.cold.")
            .and_then(|r| r.strip_suffix(".jsonl.z"))
        {
            let Some((a, b)) = range.split_once('.') else {
                return false;
            };
            match (a.parse::<u64>(), b.parse::<u64>()) {
                (Ok(a), Ok(b)) => cold.push((a, b)),
                _ => return false,
            }
        } else if let Some(start) = name
            .strip_prefix("journal.seg.")
            .and_then(|r| r.strip_suffix(".jsonl"))
        {
            match start.parse::<u64>() {
                Ok(start) => live.push(start),
                Err(_) => return false,
            }
        } else if name == "journal.head" {
            match String::from_utf8_lossy(bytes).trim().parse::<u64>() {
                Ok(start) => live.push(start),
                Err(_) => return false,
            }
        }
    }
    cold.sort_unstable();
    let mut frontier = 0u64;
    for (start, end) in cold {
        if start > frontier {
            return false;
        }
        frontier = frontier.max(end);
    }
    live.into_iter().min().unwrap_or(0) <= frontier
}

/// Every file under `dir`, by relative path, with its bytes.
fn inventory(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    fs::read(&path).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

/// The engine's durable storage: the journal (hot tail, cold archive, head and
/// incarnation) and the snapshots. Everything else in the data directory (the
/// read model, the variable spill, lock files) is derived or transient, and a
/// process may touch it while it opens it.
fn is_durable(path: &Path) -> bool {
    path.file_name().is_some_and(|n| {
        let n = n.to_string_lossy();
        n.starts_with("journal.") || n.starts_with("snapshot.")
    })
}

/// Pure verdict over the previous release's run over fenced storage: `Ok` only
/// for a fail-closed refusal.
fn refusal_verdict(
    exit: Option<std::process::ExitStatus>,
    served: bool,
    log: &str,
    before: &BTreeMap<PathBuf, Vec<u8>>,
    after: &BTreeMap<PathBuf, Vec<u8>>,
) -> Result<(), String> {
    if !history_from_zero(before) {
        return Err(format!(
            "this build's journal no longer holds the history from event 0, so a refusal \
             cannot prove the record {VARIANT} is rejected on replay: {:?}",
            before.keys().collect::<Vec<_>>()
        ));
    }
    // The refusal names its cause: the record replay cannot decode
    // (`EventDecodeError::UnknownVariant`). A snapshot-format or fail-closed
    // line alone is not enough: v0.26.1 logs one when migration by replay
    // *starts*, before replay reaches the record, so an unrelated failure
    // after it would otherwise pass.
    let named = format!("unknown variant `{VARIANT}` in journal record");
    fail_closed_verdict(exit, served, log, &named, before, after)
}

/// Whether the previous release exited non-zero for the cause `named` in its
/// log, without serving and without changing the durable storage.
fn fail_closed_verdict(
    exit: Option<std::process::ExitStatus>,
    served: bool,
    log: &str,
    named: &str,
    before: &BTreeMap<PathBuf, Vec<u8>>,
    after: &BTreeMap<PathBuf, Vec<u8>>,
) -> Result<(), String> {
    if served {
        return Err("the previous release served the storage".into());
    }
    // A listening announcement is a failed refusal even if the process exited
    // before a probe reached it.
    if listening_port_in(log).is_some() {
        return Err("the previous release announced a listening port".into());
    }
    match exit {
        None => return Err("the previous release kept running instead of refusing".into()),
        Some(status) if status.success() => {
            return Err(format!("the previous release exited cleanly ({status})"));
        }
        Some(_) => {}
    }
    if !log.contains(named) {
        return Err(format!("the refusal does not name its cause ({named})"));
    }
    for (path, bytes) in before.iter().filter(|(p, _)| is_durable(p)) {
        match after.get(path) {
            None => return Err(format!("{} was removed", path.display())),
            Some(now) if now != bytes => return Err(format!("{} was rewritten", path.display())),
            Some(_) => {}
        }
    }
    let added: Vec<&PathBuf> = after
        .keys()
        .filter(|p| is_durable(p) && !before.contains_key(*p))
        .collect();
    if !added.is_empty() {
        return Err(format!("the refusal wrote storage: {added:?}"));
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn verdict_accepts_only_a_refusal_naming_the_fence() {
    use std::os::unix::process::ExitStatusExt;
    let failed = Some(std::process::ExitStatus::from_raw(1 << 8));
    let clean = Some(std::process::ExitStatus::from_raw(0));
    let log = "Error: unknown variant `EnforcementPolicyFenced` in journal record: this build \
               cannot replay it";
    let before: BTreeMap<PathBuf, Vec<u8>> =
        [(PathBuf::from("journal.jsonl"), b"a".to_vec())].into();
    assert_eq!(
        refusal_verdict(failed, false, log, &before, &before),
        Ok(())
    );
    // The derived read model, opened by the refusing process, is not storage.
    let mut locked = before.clone();
    locked.insert(PathBuf::from("read-model.sqlite-wal"), b"wal".to_vec());
    assert_eq!(
        refusal_verdict(failed, false, log, &before, &locked),
        Ok(())
    );
    // A snapshot-format refusal alone does not name the fence.
    let gap = "snapshot format version 12 is newer than this build supports (max 11); \
               refusing to load (fail-closed)";
    assert!(refusal_verdict(failed, false, gap, &before, &before).is_err());
    // Migration starts with that line; an unrelated crash after it is no refusal.
    let crash = format!("{gap}\nmigrating by replay\nthread 'main' panicked: disk full");
    assert!(refusal_verdict(failed, false, &crash, &before, &before).is_err());
    // A refusal over a journal gap, not over the fence record.
    let refused = "refusing to recover across the gap (fail-closed)";
    assert!(refusal_verdict(failed, false, refused, &before, &before).is_err());
    // Announcing a port is serving, even when it exited before a probe.
    let listened = format!("LISTENING_PORT=4242\n{log}");
    assert!(refusal_verdict(failed, false, &listened, &before, &before).is_err());
    assert!(refusal_verdict(failed, true, log, &before, &before).is_err());
    assert!(refusal_verdict(None, false, log, &before, &before).is_err());
    assert!(refusal_verdict(clean, false, log, &before, &before).is_err());
    assert!(refusal_verdict(failed, false, "Error: disk full", &before, &before).is_err());
    let rewound: BTreeMap<PathBuf, Vec<u8>> =
        [(PathBuf::from("journal.jsonl"), b"".to_vec())].into();
    assert!(refusal_verdict(failed, false, log, &before, &rewound).is_err());
    let mut rewritten = before.clone();
    rewritten.insert(PathBuf::from("snapshot.00000001"), b"s".to_vec());
    assert!(refusal_verdict(failed, false, log, &before, &rewritten).is_err());
    assert!(refusal_verdict(failed, false, log, &before, &BTreeMap::new()).is_err());
    // A pruned cold archive: the fence may be gone from replayable history.
    let pruned: BTreeMap<PathBuf, Vec<u8>> = [
        (PathBuf::from("journal.head"), b"20".to_vec()),
        (PathBuf::from("journal.jsonl"), b"a".to_vec()),
    ]
    .into();
    assert!(refusal_verdict(failed, false, log, &pruned, &pruned).is_err());
}

#[test]
fn history_from_zero_needs_a_gapless_journal() {
    let files = |names: &[(&str, &str)]| -> BTreeMap<PathBuf, Vec<u8>> {
        names
            .iter()
            .map(|(n, b)| (PathBuf::from(n), b.as_bytes().to_vec()))
            .collect()
    };
    let cold = |a: u64, b: u64| format!("journal.cold.{a:020}.{b:020}.jsonl.z");
    let seg = |a: u64| format!("journal.seg.{a:020}.jsonl");
    assert!(history_from_zero(&files(&[("journal.jsonl", "")])));
    assert!(history_from_zero(&files(&[
        (&cold(0, 10), ""),
        (&cold(10, 20), ""),
        ("journal.head", "20"),
    ])));
    assert!(history_from_zero(&files(&[
        (&cold(0, 10), ""),
        (&seg(10), ""),
        ("journal.head", "30"),
    ])));
    // The first cold segment was pruned.
    assert!(!history_from_zero(&files(&[
        (&cold(10, 20), ""),
        ("journal.head", "20"),
    ])));
    // A hole inside the archive.
    assert!(!history_from_zero(&files(&[
        (&cold(0, 10), ""),
        (&cold(15, 20), ""),
        ("journal.head", "20"),
    ])));
    // The whole archive was pruned.
    assert!(!history_from_zero(&files(&[("journal.head", "20")])));
    assert!(!history_from_zero(&files(&[("journal.head", "garbage")])));
}

/// A guard whose child is already reaped never signals its ID again: the ID
/// may since name an unrelated process group.
#[test]
fn reaped_guard_sends_no_signal() {
    let mut cmd = Command::new(if cfg!(windows) { "cmd" } else { "true" });
    if cfg!(windows) {
        cmd.args(["/C", "exit 0"]);
    }
    let mut guard = Guard::new(cmd.spawn().unwrap());
    guard.wait().unwrap();
    guard.kill();
    guard.kill();
    assert_eq!(guard.signals_sent, 0, "signalled a reaped child's ID");
}

/// An unreaped guard signals once; later kills (and drop) are no-ops.
#[test]
fn guard_kill_is_idempotent() {
    let mut cmd = Command::new(if cfg!(windows) { "cmd" } else { "sleep" });
    if cfg!(windows) {
        cmd.args(["/C", "timeout 30"]);
    } else {
        cmd.arg("30");
    }
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut guard = Guard::new(cmd.spawn().unwrap());
    guard.kill();
    guard.kill();
    assert_eq!(guard.signals_sent, 1);
    assert!(guard.reaped);
}

/// An exited but unreaped child (seen by `try_wait`) still has its group
/// killed: `try_wait` only peeks, so subprocesses cannot outlive the test.
#[cfg(unix)]
#[test]
fn exited_guard_still_kills_its_group() {
    let mut cmd = Command::new("sh");
    // `sleep` inherits the stdout pipe: EOF on it proves the subprocess
    // stopped, independent of when its zombie is reaped by its adopter.
    cmd.args(["-c", "sleep 30 & exit 0"])
        .stdout(std::process::Stdio::piped());
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut guard = Guard::new(cmd.spawn().unwrap());
    let mut liveness = guard.child.stdout.take().unwrap();
    let started = Instant::now();
    while guard.try_wait().unwrap().is_none() {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "child never exited"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(!guard.reaped, "try_wait reaped the child");
    guard.kill();
    assert_eq!(guard.signals_sent, 1);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut sink = Vec::new();
        let _ = tx.send(std::io::Read::read_to_end(&mut liveness, &mut sink).map(|_| ()));
    });
    rx.recv_timeout(Duration::from_secs(10))
        .expect("group survived: subprocess still holds the pipe")
        .unwrap();
}

/// Waits until this build's `server` serves, and returns its port.
fn ready(server: &mut Guard, log: &Path) -> u16 {
    let started = Instant::now();
    loop {
        if let Some(port) = listening_port(log)
            && get(port, "/v2/topology") == Some(200)
        {
            return port;
        }
        assert!(
            server.try_wait().unwrap().is_none(),
            "this build exited during start-up:\n{}",
            fs::read_to_string(log).unwrap_or_default()
        );
        assert!(started.elapsed() < READY, "this build never became ready");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Runs the previous release `cmd` over `data` until it exits, serves or
/// [`REFUSAL`] passes. Returns its exit status and whether it served.
fn run_to_refusal(
    cmd: Command,
    data: &Path,
    log: &Path,
) -> (Option<std::process::ExitStatus>, bool) {
    let mut old = Guard::new(spawn(cmd, data, log));
    let started = Instant::now();
    loop {
        if let Some(status) = old.try_wait().unwrap() {
            return (Some(status), false);
        }
        // Any answer, not only a 200, means it served the storage.
        if let Some(port) = listening_port(log)
            && get(port, "/v2/topology").is_some()
        {
            return (None, true);
        }
        if started.elapsed() >= REFUSAL {
            return (None, false);
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
#[ignore = "needs NANO_DOWNGRADE_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_this_builds_storage_fail_closed() {
    let old_bin = PathBuf::from(
        std::env::var("NANO_DOWNGRADE_OLD_BIN")
            .expect("NANO_DOWNGRADE_OLD_BIN must name the previous release's server binary"),
    );
    let old_tag = std::env::var("NANO_DOWNGRADE_OLD_TAG").unwrap_or_else(|_| "previous".into());
    let root = scratch();
    let data = root.join("data");
    eprintln!("[downgrade] scratch {}", root.display());

    // (1) This build writes fenced, snapshotted storage.
    let new_log = root.join("new.log");
    let mut new = Guard::new(spawn(enforcing(common::server_command()), &data, &new_log));
    let port = ready(&mut new, &new_log);
    eprintln!("[downgrade] this build ready on port {port}");
    // Enforcement needs an administrator: the gateway's `loopback` caller,
    // granted every AUTHORIZATION permission.
    let admin = r#"{"ownerId":"loopback","ownerType":"CLIENT","resourceType":"AUTHORIZATION","resourceId":"*","permissionTypes":["CREATE","READ","UPDATE","DELETE"]}"#;
    let started = Instant::now();
    while !post(port, "/v2/authorizations", admin).is_some_and(|s| (200..300).contains(&s)) {
        assert!(
            started.elapsed() < READY,
            "the administrator grant never committed"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    // The policy commits with the fence (#3958), then a snapshot covers it.
    let started = Instant::now();
    while !fs::read_to_string(&new_log)
        .unwrap_or_default()
        .contains("engine authorization enforcement enabled")
    {
        assert!(
            started.elapsed() < READY,
            "this build never enabled enforcement:\n{}",
            fs::read_to_string(&new_log).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    // Stop the node, then snapshot and compact its storage once, without
    // pruning the cold archive (as `cross_release_recovery.rs` does), so the
    // storage holds a snapshot and the fence stays in replayable history.
    new.kill();
    drop(new);
    snapshot_and_compact(&journal_dir(&data));
    let before = inventory(&data);
    eprintln!(
        "[downgrade] this build's storage: {:?}",
        before.keys().collect::<Vec<_>>()
    );

    // (2) The previous release must refuse it, fail closed.
    // A fixed name: a ref may contain `/`; the verdict names the ref.
    let old_log = root.join("old.log");
    let (exit, served) = run_to_refusal(
        enforcing(common::server_command_for(&old_bin)),
        &data,
        &old_log,
    );
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    let after = inventory(&data);
    if let Err(why) = refusal_verdict(exit, served, &log, &before, &after) {
        panic!("{old_tag} did not refuse this build's storage fail closed: {why}\n{log}");
    }
    eprintln!("[downgrade] {old_tag} refused this build's storage fail closed");
    let _ = fs::remove_dir_all(&root);
}

type Variables = BTreeMap<String, nanobpmn_engine_core::Value>;

fn origin(value: &str) -> Variables {
    let value = nanobpmn_engine_core::Value::Str(value.into());
    [("origin".to_string(), value)].into()
}

/// Deploys a process that waits at a job, and starts `count` instances holding
/// `vars`. Returns the last one's key.
fn start_instances(
    journal: &mut nano_server_storage::journal::Journal,
    count: usize,
    vars: &Variables,
) -> u64 {
    use nanobpmn_engine_core::{Command, ProcessBuilder};
    let demo = ProcessBuilder::new("demo")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let _ = journal.apply_synced(Command::DeployProcess(demo)).unwrap();
    let mut key = None;
    for _ in 0..count {
        let create = Command::create_instance_with("demo", vars.clone());
        let events = journal.apply_synced(create).unwrap();
        key = events.iter().find_map(|e| e.instance_key());
    }
    key.unwrap()
}

/// What partition 0 of the stopped node's journal in `dir` recovers: the
/// variables of the instances `keys`.
fn recovered_variables(dir: &Path, keys: [u64; 2]) -> [Option<Variables>; 2] {
    let store = nano_server_storage::varstore::VarStore::open(Some(&dir.join("var-store.sqlite")))
        .expect("open var store");
    let recovery =
        nano_server_storage::seglog::recover_multi(dir, &[0, 1], 2, Some(&store)).expect("recover");
    let (_, engine) = recovery.engines.iter().find(|(p, _)| *p == 0).unwrap();
    keys.map(|key| engine.instance(key).map(|i| i.variables.as_ref().clone()))
}

/// Journals an old state in partition 0 of the stopped node's `dir`, then
/// adopts another replica's snapshot, interrupted after the rebase floor.
/// Returns the key of an instance only the old state has, and of one that has
/// other variables in the adopted state.
fn interrupt_adoption(dir: &Path, donor_dir: &Path) -> [u64; 2] {
    use nano_server_storage::{
        journal::{Journal, SharedWriter},
        varstore::VarStore,
    };
    let (mut donor, _) = Journal::open_segmented(donor_dir).expect("open donor");
    let adopted_key = start_instances(&mut donor, 3, &origin("adopted"));
    let snapshot = donor.engine_snapshot();
    drop(donor);

    let store = VarStore::open(Some(&dir.join("var-store.sqlite"))).expect("open var store");
    let store = std::sync::Arc::new(store);
    let (writer, recovery) =
        SharedWriter::open_segmented(dir, &[0, 1], 2, Some(&store)).expect("open segmented");
    let (_, engine) = recovery.engines.into_iter().find(|(p, _)| *p == 0).unwrap();
    let mut journal = Journal::from_engine_shared(0, engine, false, &writer);
    // The shared writer hands every durable batch to an exporter.
    let (exporter, _batches) = std::sync::mpsc::channel();
    journal.set_exporter(exporter, Default::default());
    journal.set_varstore(store);
    let old_key = start_instances(&mut journal, 4, &origin("old"));
    let permit = journal.seg_shared().unwrap().try_checkpoint_permit();
    let permit = permit.expect("checkpoint gate free");
    // An old checkpoint that holds the old variables.
    journal.checkpoint_base(Some(&permit)).expect("checkpoint");
    let err = journal
        .adopt_snapshot_interrupted_after_floor_for_test(snapshot, &permit)
        .expect_err("the adoption was not interrupted");
    assert!(err.to_string().contains("injected crash"), "{err}");
    [old_key, adopted_key]
}

/// #4563: the newest release that does not know the staged base refuses an
/// adoption interrupted after its rebase floor and leaves it intact; this build
/// then finishes it, with the adopted variables.
#[test]
#[ignore = "needs NANO_ADOPTION_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_an_interrupted_adoption_this_build_finishes() {
    let old_bin = PathBuf::from(
        std::env::var("NANO_ADOPTION_OLD_BIN")
            .expect("NANO_ADOPTION_OLD_BIN must name the previous release's server binary"),
    );
    let old_tag = std::env::var("NANO_ADOPTION_OLD_TAG").unwrap_or_else(|_| "previous".into());
    let root = scratch();
    let data = root.join("data");
    eprintln!("[adoption] scratch {}", root.display());
    // The staged variables matter to a lean node, which needs two partitions.
    let lean = |mut cmd: Command| {
        cmd.env("NANOBPMN_PARTITIONS", "2")
            .env("NANOBPMN_LEAN_SNAPSHOT", "1");
        cmd
    };

    // (1) A node of this build, stopped, then an interrupted adoption in it.
    let new_log = root.join("new.log");
    let mut new = Guard::new(spawn(lean(common::server_command()), &data, &new_log));
    ready(&mut new, &new_log);
    drop(new);
    let dir = journal_dir(&data);
    assert!(dir.join("var-store.sqlite").exists(), "not a lean node");
    let keys = interrupt_adoption(&dir, &root.join("donor"));
    let staged = |files: &BTreeMap<PathBuf, Vec<u8>>| {
        let mut names = files.keys().map(|p| p.to_string_lossy());
        names.any(|n| n.contains("journal.rebase-base."))
    };
    let before = inventory(&data);
    assert!(staged(&before), "no staged base: {:?}", before.keys());

    // (2) The previous release refuses it, fail closed.
    let old_log = root.join("old.log");
    let old_cmd = lean(common::server_command_for(&old_bin));
    let (exit, served) = run_to_refusal(old_cmd, &data, &old_log);
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    let named = "was rebased onto an adopted Raft snapshot";
    let after = inventory(&data);
    if let Err(why) = fail_closed_verdict(exit, served, &log, named, &before, &after) {
        panic!("{old_tag} did not refuse the interrupted adoption fail closed: {why}\n{log}");
    }
    eprintln!("[adoption] {old_tag} refused the interrupted adoption fail closed");

    // (3) This build finishes it.
    let finish_log = root.join("finish.log");
    let mut new = Guard::new(spawn(lean(common::server_command()), &data, &finish_log));
    ready(&mut new, &finish_log);
    drop(new);
    assert!(!staged(&inventory(&data)), "the staged base is still there");
    assert_eq!(
        recovered_variables(&dir, keys),
        [None, Some(origin("adopted"))],
        "not the whole adopted state"
    );
    let _ = fs::remove_dir_all(&root);
}
