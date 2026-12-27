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
//! built from its tag by `scripts/upgrade-harness.sh downgrade-run`, which CI runs
//! nightly (`.github/workflows/upgrade-harness.yml`). The test is
//! ignored unless `NANO_DOWNGRADE_OLD_BIN` names that binary.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

mod common;
#[cfg(unix)]
mod server_guard;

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

/// Starts the server `cmd` over `data` with stdout and stderr written to `log`.
fn spawn(mut cmd: Command, data: &Path, log: &Path) -> Child {
    let file = fs::File::create(log).unwrap();
    cmd.env("NANOBPMN_DATA_DIR", data)
        .env("PORT", "0")
        .env("NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT", "true")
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
            server_guard::peek_exit(self.child.id())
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
    if served {
        return Err("the previous release served the fenced storage".into());
    }
    // A listening announcement is a failed refusal even if the process exited
    // before a probe reached it.
    if listening_port_in(log).is_some() {
        return Err("the previous release announced a listening port".into());
    }
    if !history_from_zero(before) {
        return Err(format!(
            "this build's journal no longer holds the history from event 0, so a refusal \
             cannot prove the record {VARIANT} is rejected on replay: {:?}",
            before.keys().collect::<Vec<_>>()
        ));
    }
    match exit {
        None => return Err("the previous release kept running instead of refusing".into()),
        Some(status) if status.success() => {
            return Err(format!("the previous release exited cleanly ({status})"));
        }
        Some(_) => {}
    }
    // The refusal names its cause: the record replay cannot decode
    // (`EventDecodeError::UnknownVariant`). A snapshot-format or fail-closed
    // line alone is not enough: v0.26.1 logs one when migration by replay
    // *starts*, before replay reaches the record, so an unrelated failure
    // after it would otherwise pass.
    let named = format!("unknown variant `{VARIANT}` in journal record");
    if !log.contains(&named) {
        return Err(format!("the refusal does not name the record ({named})"));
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

/// A child frozen by SIGSTOP is alive, not exited (#4633). macOS `waitid`
/// reports a stop under `WEXITED` alone, and reading it as an exit failed
/// every harness that freezes a member with "node N exited unexpectedly".
/// Covers both peeks: [`server_guard::peek_exit`] and the [`Guard`] above.
#[cfg(unix)]
#[test]
fn stopped_child_is_not_reported_exited() {
    let mut cmd = Command::new("sleep");
    cmd.arg("30");
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut guard = server_guard::ServerGuard::new(cmd.spawn().unwrap());
    let pid = libc::pid_t::try_from(guard.id()).unwrap();
    // SAFETY: the guard has not reaped the child, so `pid` is still ours.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    // Give the kernel time to record the stop for `waitid`.
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(guard.exited(), None, "a stopped child read as exited");
    assert_eq!(server_guard::peek_exit(guard.id()).unwrap(), None);
    // SAFETY: as above.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    let started = Instant::now();
    let status = loop {
        if let Some(status) = guard.exited() {
            break status;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "never died");
        std::thread::sleep(Duration::from_millis(10));
    };
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(libc::SIGKILL));

    let mut stopped = Command::new("sleep");
    stopped.arg("30");
    std::os::unix::process::CommandExt::process_group(&mut stopped, 0);
    let mut own = Guard::new(stopped.spawn().unwrap());
    let pid = libc::pid_t::try_from(own.child.id()).unwrap();
    // SAFETY: `own` has not reaped the child.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        own.try_wait().unwrap().is_none(),
        "a stopped child read as exited"
    );
    own.kill();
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
    let mut new = Guard::new(spawn(common::server_command(), &data, &new_log));
    let started = Instant::now();
    let port = loop {
        if let Some(port) = listening_port(&new_log)
            && get(port, "/v2/topology") == Some(200)
        {
            break port;
        }
        assert!(
            new.try_wait().unwrap().is_none(),
            "this build exited during start-up:\n{}",
            fs::read_to_string(&new_log).unwrap_or_default()
        );
        assert!(started.elapsed() < READY, "this build never became ready");
        std::thread::sleep(Duration::from_millis(200));
    };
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
    let mut old = Guard::new(spawn(common::server_command_for(&old_bin), &data, &old_log));
    let started = Instant::now();
    let mut served = false;
    let exit = loop {
        if let Some(status) = old.try_wait().unwrap() {
            break Some(status);
        }
        // Any answer, not only a 200, means it served the fenced storage.
        if let Some(port) = listening_port(&old_log)
            && get(port, "/v2/topology").is_some()
        {
            served = true;
            break None;
        }
        if started.elapsed() >= REFUSAL {
            break None;
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    old.kill();
    drop(old);
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    let after = inventory(&data);
    if let Err(why) = refusal_verdict(exit, served, &log, &before, &after) {
        panic!("{old_tag} did not refuse this build's storage fail closed: {why}\n{log}");
    }
    eprintln!("[downgrade] {old_tag} refused this build's storage fail closed");
    let _ = fs::remove_dir_all(&root);
}
