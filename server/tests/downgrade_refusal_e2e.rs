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
//! A control run (#4346) repeats the scenario with enforcement off, so this
//! build writes neither the policy (which the previous release can decode) nor
//! its fence. There the same binary must start, serve and hold this build's
//! state, both from the snapshot and by replaying the whole journal, the path
//! on which it refuses the fence. Nothing else in the storage makes it refuse.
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
//! A third scenario (#4730) deploys an ad-hoc sub-process with a compensation
//! boundary and no compensation throw. The newest release before in-container
//! compensation (`NANO_ADHOC_OLD_BIN`) must refuse it rather than run it without compensating, and
//! must serve the same container without the boundary.
//!
//! A fourth scenario (#4814) does the same with an embedded sub-process as a
//! tool of a nested ad-hoc sub-process. That release does not know this shape
//! either, and must refuse it rather than resolve the tool's scope to the outer
//! container. It must serve the released shapes next to it: such a tool in a
//! top-level container, and a leaf tool in a nested one.
//!
//! A fifth (#4663) does the same with an ad-hoc tool that declares a job
//! priority, which that release would drop. A sixth has it replay a waiting
//! execution or task listener job, whose priority 0 it would read as 50.
//!
//! A seventh (#4717) does the same with an event sub-process directly inside
//! an ad-hoc sub-process, which that release never arms. It must serve
//! the released shape: the event sub-process in the body of an embedded
//! sub-process tool. The interruption record such an event sub-process writes
//! is checked on its own: with the fence taken out of the stored definition,
//! that release must refuse the record rather than skip it.
//!
//! The old binaries are built from their tags by
//! `scripts/upgrade-harness.sh downgrade-run`, which CI runs nightly
//! (`.github/workflows/upgrade-harness.yml`); the tests that need one are
//! ignored without it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

mod common;
#[cfg_attr(
    not(unix),
    allow(dead_code, reason = "only the Unix tests use `ServerGuard` itself")
)]
mod server_guard;

use std::{
    collections::{BTreeMap, BTreeSet},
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
/// Until the previous release exits over the fenced storage, or serves the
/// unfenced one.
const REFUSAL: Duration = Duration::from_secs(120);
/// The administrator grant this build writes: the gateway's `loopback` caller,
/// granted every AUTHORIZATION permission (enforcement needs one).
const ADMIN_GRANT: &str = r#"{"ownerId":"loopback","ownerType":"CLIENT","resourceType":"AUTHORIZATION","resourceId":"*","permissionTypes":["CREATE","READ","UPDATE","DELETE"]}"#;
/// The read-only search for [`ADMIN_GRANT`].
const GRANT_SEARCH: &str =
    r#"{"filter":{"ownerId":"loopback","ownerType":"CLIENT","resourceType":"AUTHORIZATION"}}"#;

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

/// Starts the server `cmd` over `data` with stdout and stderr written to `log`,
/// asking for engine authorization enforcement or not.
fn spawn(mut cmd: Command, data: &Path, log: &Path, enforce: bool) -> Child {
    let file = fs::File::create(log).unwrap();
    cmd.env("NANOBPMN_DATA_DIR", data)
        .env("PORT", "0")
        .env(
            "NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT",
            enforce.to_string(),
        )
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
/// Both check that status, whichever call reaped the child: a server that
/// crashed fails its test ([`server_guard::check_exit`]).
struct Guard {
    child: Child,
    /// The status of the child, once it is reaped.
    reaped: Option<std::process::ExitStatus>,
    signals_sent: u32,
}

impl Guard {
    fn new(child: Child) -> Self {
        Self {
            child,
            reaped: None,
            signals_sent: 0,
        }
    }

    /// The exit status if the child has exited, WITHOUT reaping it on Unix
    /// (`waitid(WNOWAIT)`): the zombie keeps holding its ID, so `kill` can
    /// still signal the whole process group (any subprocess the server left
    /// behind) before it reaps the child. Off Unix, `Child::try_wait`, which
    /// reaps and records it.
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        if self.reaped.is_some() {
            return Ok(self.reaped);
        }
        #[cfg(unix)]
        {
            server_guard::peek_exit(self.child.id())
        }
        #[cfg(not(unix))]
        {
            self.reaped = self.child.try_wait()?;
            Ok(self.reaped)
        }
    }

    /// `Child::wait`, recording the reaped child.
    fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        let status = self.child.wait()?;
        self.reaped = Some(status);
        Ok(status)
    }

    /// Kills the child's process group while the child is unreaped, then
    /// reaps it. Once the child is reaped, only checks how it ended.
    fn kill(&mut self) {
        if let Some(status) = self.reaped {
            server_guard::check_exit(Ok(status));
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
        let status = self.wait();
        server_guard::check_exit(status);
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

/// Sends `request` and returns the status and the raw response, `None` when
/// the server did not answer.
fn exchange(port: u16, request: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    let status = response.split_whitespace().nth(1)?.parse().ok()?;
    Some((status, response))
}

/// The status of `GET path`, `None` when the server did not answer.
fn get(port: u16, path: &str) -> Option<u16> {
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    exchange(port, &request).map(|(status, _)| status)
}

/// The status and raw response of a JSON `POST path`, `None` when the server
/// did not answer.
fn post(port: u16, path: &str, body: &str) -> Option<(u16, String)> {
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    exchange(port, &request)
}

/// Waits until `server` announces its port and answers the topology, and
/// returns the port. `Err` when it exits first or `within` passes.
fn await_ready(server: &mut Guard, log: &Path, within: Duration) -> Result<u16, String> {
    let started = Instant::now();
    loop {
        if let Some(port) = listening_port(log)
            && get(port, "/v2/topology") == Some(200)
        {
            return Ok(port);
        }
        if let Some(status) = server.try_wait().map_err(|e| e.to_string())? {
            return Err(format!("exited during start-up ({status})"));
        }
        if started.elapsed() >= within {
            return Err(format!("not ready within {within:?}"));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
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
/// covered prefix into the cold archive, never pruning it. The journal must
/// hold the fence exactly when `fenced`.
fn snapshot_and_compact(dir: &Path, fenced: bool) {
    use nano_server_storage::{
        journal::Journal,
        seglog::{compact, write_snapshot},
    };
    let (mut journal, recovery) = Journal::open_segmented(dir).expect("open segmented");
    assert_eq!(
        journal.engine().enforcement_policy_fenced(),
        fenced,
        "whether this build's journal holds the fence"
    );
    let shared = std::sync::Arc::clone(&recovery.shared);
    let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
    write_snapshot(dir, snap, covered).expect("write snapshot");
    assert!(compact(&shared, covered) >= 1, "nothing compacted");
}

/// Stamps the snapshot in `dir` with the format version the fence selects,
/// leaving its payload alone, so the previous release takes the same path as
/// over fenced storage: it refuses the snapshot and migrates by replaying the
/// whole journal.
fn stamp_snapshot_with_fenced_format(dir: &Path) {
    let snapshots: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("snapshot."))
        })
        .collect();
    let [snapshot] = snapshots.as_slice() else {
        panic!("expected one snapshot, found {snapshots:?}");
    };
    // The envelope: a one-line JSON header, then the payload.
    let bytes = fs::read(snapshot).unwrap();
    let end = bytes.iter().position(|b| *b == b'\n').expect("header line");
    let mut header: serde_json::Value = serde_json::from_slice(&bytes[..end]).unwrap();
    let fenced = nanobpmn_engine_core::PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION;
    let version = header.get_mut("format_version").expect("format_version");
    assert!(
        version.as_u64().unwrap() < u64::from(fenced),
        "unfenced storage already has a snapshot format the fence selects: {version}"
    );
    *version = fenced.into();
    let mut stamped = serde_json::to_vec(&header).unwrap();
    stamped.extend_from_slice(&bytes[end..]);
    fs::write(snapshot, stamped).unwrap();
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

/// Whether an authorization search response lists the grant in [`ADMIN_GRANT`],
/// with every permission. A truncated response lists nothing.
fn lists_admin_grant(response: &str) -> bool {
    let Some((_, body)) = response.split_once("\r\n\r\n") else {
        return false;
    };
    let Ok(body) = serde_json::from_str::<serde_json::Value>(body) else {
        return false;
    };
    let grant: serde_json::Value = serde_json::from_str(ADMIN_GRANT).unwrap();
    let permissions = |v: &serde_json::Value| -> BTreeSet<String> {
        v["permissionTypes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|p| p.as_str().map(str::to_string))
            .collect()
    };
    body["items"].as_array().into_iter().flatten().any(|item| {
        ["ownerId", "ownerType", "resourceType", "resourceId"]
            .iter()
            .all(|field| item[field] == grant[field])
            && permissions(item).is_superset(&permissions(&grant))
    })
}

/// Waits until the server on `port` lists the grant in [`ADMIN_GRANT`], which
/// this build wrote and only recovery can have given it. The probe only reads:
/// it is safe to repeat after a lost answer, where repeating the grant itself
/// could find one the probe had just created.
fn await_recovered_grant(port: u16, within: Duration) -> Result<(), String> {
    let started = Instant::now();
    loop {
        let answer = post(port, "/v2/authorizations/search", GRANT_SEARCH);
        match &answer {
            Some((200, response)) if lists_admin_grant(response) => return Ok(()),
            // Not answered, not ready, or not (yet) holding the grant.
            None | Some((200 | 503, _)) => {}
            Some((status, response)) => {
                return Err(format!("unexpected answer {status}: {response}"));
            }
        }
        if started.elapsed() >= within {
            return Err(format!(
                "it does not hold this build's administrator grant, last: {answer:?}"
            ));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A stand-in server holding the administrator grant or not. A create request
/// stores the grant; the first one gets no answer, as when it is lost.
/// Returns its port.
fn grant_stub(mut held: bool) -> u16 {
    // port-owner: the accept thread, until the process exits.
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let mut answer_creates = false;
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            // Every request ends with its JSON body's closing brace.
            while !request.ends_with(b"}") {
                match stream.read(&mut chunk) {
                    Ok(n) if n > 0 => request.extend_from_slice(&chunk[..n]),
                    _ => break,
                }
            }
            // Another process's connection, or a request cut short.
            let complete = request.ends_with(b"}");
            let search = request.starts_with(b"POST /v2/authorizations/search ");
            if !complete || !(search || request.starts_with(b"POST /v2/authorizations ")) {
                continue;
            }
            let (status, body) = if search {
                let items = if held { ADMIN_GRANT } else { "" };
                ("200 OK", format!(r#"{{"items":[{items}]}}"#))
            } else {
                let existed = std::mem::replace(&mut held, true);
                if !std::mem::replace(&mut answer_creates, true) {
                    continue;
                }
                if existed {
                    ("409 Conflict", "already exists".to_string())
                } else {
                    ("201 Created", String::new())
                }
            };
            let _ = write!(stream, "HTTP/1.1 {status}\r\n\r\n{body}");
        }
    });
    port
}

/// The probe must not create the grant it looks for, even when an answer to it
/// is lost.
#[test]
fn recovered_grant_probe_never_accepts_its_own_grant() {
    let within = Duration::from_secs(1);
    assert_eq!(await_recovered_grant(grant_stub(true), within), Ok(()));
    let lost = await_recovered_grant(grant_stub(false), within);
    assert!(lost.is_err(), "accepted a server that lost the grant");
}

/// Only a complete create request stores the grant. On a busy host another
/// process can connect to the stub's port and send nothing, or something else.
#[test]
fn a_stray_connection_never_creates_the_grant() {
    let port = grant_stub(false);
    let strays = [
        "",
        "GET /v2/topology HTTP/1.1\r\n\r\n",
        "POST /v2/other HTTP/1.1\r\n\r\n{}",
        "POST /v2/authorizations HTTP/1.1\r\n\r\n{\"ownerId\":",
    ];
    for stray in strays {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream.write_all(stray.as_bytes()).unwrap();
        drop(stream);
        let found = await_recovered_grant(port, Duration::ZERO);
        assert!(found.is_err(), "{stray:?} created the grant");
    }
}

/// Writing the grant survives a lost answer: the retry finds it committed.
#[test]
fn administrator_grant_survives_a_lost_answer() {
    write_admin_grant(grant_stub(false), Duration::from_secs(10));
}

#[test]
fn only_the_whole_administrator_grant_is_listed() {
    let list = |items: &str| format!("HTTP/1.1 200 OK\r\n\r\n{{\"items\":[{items}]}}");
    assert!(lists_admin_grant(&list(ADMIN_GRANT)));
    assert!(!lists_admin_grant(&list("")));
    assert!(!lists_admin_grant(&list(
        &ADMIN_GRANT.replace("loopback", "other")
    )));
    assert!(!lists_admin_grant(&list(
        &ADMIN_GRANT.replace("\"CREATE\",", "")
    )));
    let truncated = list(ADMIN_GRANT);
    assert!(!lists_admin_grant(&truncated[..truncated.len() - 1]));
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

/// A crash fails the test also when the guard had already reaped the child, as
/// `try_wait` does off Unix (#4891).
#[test]
fn a_crash_of_a_reaped_child_fails_its_test() {
    let mut cmd = Command::new(if cfg!(windows) { "cmd" } else { "sh" });
    if cfg!(windows) {
        // 0xC0000409, the fail-fast status of `abort`.
        cmd.args(["/C", "exit -1073740791"]);
    } else {
        cmd.args(["-c", "ulimit -c 0; kill -ABRT $$"]);
    }
    let mut guard = Guard::new(cmd.spawn().unwrap());
    let status = guard.wait().unwrap();
    assert!(server_guard::crashed(status), "not a crash: {status}");
    assert_eq!(guard.try_wait().unwrap(), Some(status));
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(guard)));
    let message = dropped.expect_err("the crash went unnoticed");
    let message = message.downcast_ref::<String>().unwrap();
    assert!(message.contains("a server crashed"), "{message}");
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
    assert!(guard.reaped.is_some());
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
    assert!(guard.reaped.is_none(), "try_wait reaped the child");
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
    let guard = server_guard::ServerGuard::new(cmd.spawn().unwrap());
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

/// Waits until this build's `server` serves, and returns its port.
fn ready(server: &mut Guard, log: &Path) -> u16 {
    await_ready(server, log, READY).unwrap_or_else(|why| {
        panic!(
            "this build never became ready: {why}\n{}",
            fs::read_to_string(log).unwrap_or_default()
        )
    })
}

/// Runs the previous release `cmd` over `data` until it exits, serves or
/// [`REFUSAL`] passes. Returns its exit status and whether it served.
fn run_to_refusal(
    cmd: Command,
    data: &Path,
    log: &Path,
    enforce: bool,
) -> (Option<std::process::ExitStatus>, bool) {
    let mut old = Guard::new(spawn(cmd, data, log, enforce));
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

/// The previous release's binary and its ref, from the environment.
fn old_release() -> (PathBuf, String) {
    let bin = std::env::var("NANO_DOWNGRADE_OLD_BIN")
        .expect("NANO_DOWNGRADE_OLD_BIN must name the previous release's server binary");
    let tag = std::env::var("NANO_DOWNGRADE_OLD_TAG").unwrap_or_else(|_| "previous".into());
    (PathBuf::from(bin), tag)
}

/// Creates the administrator grant on this build's server over fresh storage.
/// "Already exists" counts as created: only an earlier attempt whose answer was
/// lost can have written it.
fn write_admin_grant(port: u16, within: Duration) {
    let started = Instant::now();
    loop {
        let answer = post(port, "/v2/authorizations", ADMIN_GRANT);
        match &answer {
            Some((200..=299, _)) => return,
            Some((409, response)) if response.contains("already exists") => return,
            _ => {}
        }
        assert!(
            started.elapsed() < within,
            "the administrator grant never committed, last: {answer:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Runs this build over the fresh directory `root/data` with engine
/// authorization enforcement on or off, then stops it and leaves snapshotted,
/// compacted storage holding the administrator grant and, exactly when
/// `enforce`, the enforcement policy and its fence. Returns the data
/// directory. Everything else is the same for both settings.
fn write_storage(root: &Path, enforce: bool) -> PathBuf {
    let data = root.join("data");
    fs::create_dir_all(&data).unwrap();
    let new_log = root.join("new.log");
    let log = || fs::read_to_string(&new_log).unwrap_or_default();
    let mut new = Guard::new(spawn(common::server_command(), &data, &new_log, enforce));
    let port = ready(&mut new, &new_log);
    eprintln!("[downgrade] this build ready on port {port}");
    write_admin_grant(port, READY);
    // Enforcement on: the policy commits with the fence (#3958). Off: the
    // reconciler has read the policy and left it alone.
    let settled = if enforce {
        "engine authorization enforcement enabled"
    } else {
        "engine authorization enforcement matches the setting"
    };
    let started = Instant::now();
    while !log().contains(settled) {
        assert!(
            started.elapsed() < READY,
            "this build never logged {settled:?}:\n{}",
            log()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    // Stop the node, then snapshot and compact its storage once, without
    // pruning the cold archive (as `cross_release_recovery.rs` does), so the
    // storage holds a snapshot and the whole history stays replayable.
    new.kill();
    drop(new);
    snapshot_and_compact(&journal_dir(&data), enforce);
    data
}

/// An ad-hoc sub-process holding one tool, with a compensation boundary and
/// its handler when `compensating` (#4730). It has no compensation throw, whose
/// tool kind the previous release already refuses.
fn compensation_bpmn(compensating: bool) -> String {
    let compensation = if compensating {
        r#"<bpmn:boundaryEvent id="c" attachedToRef="t"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
<bpmn:serviceTask id="undo" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="undo" /></bpmn:extensionElements></bpmn:serviceTask>
<bpmn:association id="a" sourceRef="c" targetRef="undo" />"#
    } else {
        ""
    };
    adhoc_bpmn(&format!("{}{compensation}", service_task("t")))
}

/// An embedded sub-process tool and a nested ad-hoc sub-process holding a leaf
/// tool. The embedded sub-process is a tool of the nested container when
/// `nested`, else of the outer one, which every release knows (#4814).
fn subprocess_tool_bpmn(nested: bool) -> String {
    let tool = format!(
        r#"<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />{}<bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="t" /></bpmn:subProcess>"#,
        service_task("t")
    );
    let (inner, outer) = if nested {
        (tool, String::new())
    } else {
        (String::new(), tool)
    };
    adhoc_bpmn(&format!(
        r#"{outer}<bpmn:adHocSubProcess id="in1">{}{inner}</bpmn:adHocSubProcess>"#,
        service_task("leaf")
    ))
}

/// An ad-hoc sub-process holding one tool, which declares a job priority when
/// `prioritized` (#4663).
fn tool_priority_bpmn(prioritized: bool) -> String {
    let priority = if prioritized {
        r#"<zeebe:jobPriorityDefinition priority="70" />"#
    } else {
        ""
    };
    adhoc_bpmn(&service_task("t").replace(
        "</bpmn:extensionElements>",
        &format!("{priority}</bpmn:extensionElements>"),
    ))
}

/// An embedded sub-process tool and an interrupting timer event sub-process,
/// which fires at once. The event sub-process sits directly in the ad-hoc
/// container when `direct`, else in the tool's body, which every release knows
/// (#4717).
fn event_subprocess_bpmn(direct: bool) -> String {
    let handler = format!(
        r#"<bpmn:subProcess id="esp" triggeredByEvent="true"><bpmn:startEvent id="es"><bpmn:timerEventDefinition><bpmn:timeDuration>PT0S</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:startEvent>{}<bpmn:sequenceFlow id="ef" sourceRef="es" targetRef="h" /></bpmn:subProcess>"#,
        service_task("h")
    );
    let (inner, outer) = if direct {
        (String::new(), handler)
    } else {
        (handler, String::new())
    };
    adhoc_bpmn(&format!(
        r#"{outer}<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />{}<bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="t" />{inner}</bpmn:subProcess>"#,
        service_task("t")
    ))
}

/// An ad-hoc sub-process with an `end` listener: nested in the container when
/// `nested`, else beside it in an embedded sub-process tool, which every release
/// knows (#4862).
fn end_listener_bpmn(nested: bool) -> String {
    let inner = format!(
        r#"<bpmn:adHocSubProcess id="in"><bpmn:extensionElements><zeebe:executionListeners><zeebe:executionListener eventType="end" type="l" /></zeebe:executionListeners></bpmn:extensionElements>{}</bpmn:adHocSubProcess>"#,
        service_task("t")
    );
    if nested {
        return adhoc_bpmn(&inner);
    }
    adhoc_bpmn(&format!(
        r#"<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />{inner}<bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="in" /></bpmn:subProcess>"#
    ))
}

fn service_task(id: &str) -> String {
    format!(
        r#"<bpmn:serviceTask id="{id}"><bpmn:extensionElements><zeebe:taskDefinition type="{id}" /></bpmn:extensionElements></bpmn:serviceTask>"#
    )
}

/// The process `p`, whose ad-hoc sub-process `host` holds `content`.
fn adhoc_bpmn(content: &str) -> String {
    let host = format!("<bpmn:adHocSubProcess id=\"host\">\n{content}</bpmn:adHocSubProcess>");
    process_bpmn(&host, "host")
}

/// The process `p`, which starts at `element`, whose id is `id`.
fn process_bpmn(element: &str, id: &str) -> String {
    format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" targetNamespace="http://example.com">
<bpmn:process id="p" isExecutable="true"><bpmn:startEvent id="s" />{element}
<bpmn:sequenceFlow id="f" sourceRef="s" targetRef="{id}" /></bpmn:process></bpmn:definitions>"#
    )
}

/// Runs this build over the fresh directory `root/data`, deploys `bpmn` and
/// stops it. With `snapshot`, the storage is then snapshotted and compacted.
/// With `start`, one instance is created first. Returns the data directory.
fn write_model_storage(root: &Path, bpmn: &str, start: bool, snapshot: bool) -> PathBuf {
    let data = deploy_and(root, bpmn, |port, _| {
        if start {
            create_instance(port);
        }
    });
    if snapshot {
        snapshot_and_compact(&journal_dir(&data), false);
    }
    data
}

/// Creates one instance of the process `p`.
fn create_instance(port: u16) {
    let answer = post(
        port,
        "/v2/process-instances",
        r#"{"processDefinitionId":"p"}"#,
    );
    assert!(
        matches!(answer, Some((200, _))),
        "creation failed: {answer:?}"
    );
}

/// Runs this build over the fresh directory `root/data`, deploys `bpmn`, calls
/// `then` with the port and the data directory, and stops it. Returns the data
/// directory.
fn deploy_and(root: &Path, bpmn: &str, then: impl FnOnce(u16, &Path)) -> PathBuf {
    let data = root.join("data");
    fs::create_dir_all(&data).unwrap();
    let log = root.join("new.log");
    let mut new = Guard::new(spawn(common::server_command(), &data, &log, false));
    let port = ready(&mut new, &log);
    let body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"p.bpmn\"\r\n\
         Content-Type: application/octet-stream\r\n\r\n{bpmn}\r\n--b--\r\n"
    );
    let answer = exchange(
        port,
        &format!(
            "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
             Content-Type: multipart/form-data; boundary=b\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(
        matches!(answer, Some((200, _))),
        "deployment failed: {answer:?}"
    );
    then(port, &data);
    new.kill();
    drop(new);
    data
}

/// #4730: the previous release refuses the storage of an ad-hoc sub-process
/// with compensation, from the journal and past a snapshot, instead of
/// dropping the compensation; it serves the same container without it.
#[test]
#[ignore = "needs NANO_ADHOC_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_adhoc_compensation() {
    assert_adhoc_shape_refused(compensation_bpmn, "Compensating");
}

/// #4814: the previous release refuses the storage of a nested ad-hoc
/// sub-process with an embedded sub-process tool, from the journal and past a
/// snapshot; it serves the same elements in released shapes.
#[test]
#[ignore = "needs NANO_ADHOC_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_a_nested_adhoc_subprocess_tool() {
    assert_adhoc_shape_refused(subprocess_tool_bpmn, "NestedSubProcessTool");
}

/// #4663: the previous release refuses the storage of an ad-hoc tool with a job
/// priority, from the journal and past a snapshot, rather than drop it; it
/// serves the same tool without one.
#[test]
#[ignore = "needs NANO_ADHOC_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_an_adhoc_tool_priority() {
    assert_adhoc_shape_refused(tool_priority_bpmn, "PrioritizedTool");
}

/// #4663: the previous release refuses to replay a waiting listener job, whose
/// priority 0 it would read as 50, moving the job in the activation order; it
/// serves an ordinary job, whose record always carried the priority. A snapshot
/// stores the priority of every job, so only the journal is at stake.
#[test]
#[ignore = "needs NANO_ADHOC_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_a_listener_job_it_would_reorder() {
    let root = scratch();
    let listener = |kind: &str, event: &str| {
        format!(
            r#"<zeebe:{kind}Listeners><zeebe:{kind}Listener eventType="{event}" type="l" /></zeebe:{kind}Listeners>"#
        )
    };
    let user_task = format!(
        r#"<bpmn:userTask id="t"><bpmn:extensionElements><zeebe:userTask />{}</bpmn:extensionElements></bpmn:userTask>"#,
        listener("task", "creating")
    );
    let execution = service_task("t").replace(
        "</bpmn:extensionElements>",
        &format!(
            "{}</bpmn:extensionElements>",
            listener("execution", "start")
        ),
    );
    for (name, task, record) in [
        ("execution", execution, Some("ExecutionListenerJobCreated")),
        ("task", user_task, Some("TaskListenerJobCreated")),
        ("none", service_task("t"), None),
    ] {
        let dir = root.join(name);
        let bpmn = process_bpmn(&task, "t");
        let data = write_model_storage(&dir, &bpmn, true, false);
        let expected = record.unwrap_or("JobCreated");
        assert!(
            inventory(&journal_dir(&data))
                .values()
                .any(|bytes| String::from_utf8_lossy(bytes)
                    .contains(&format!("{{\"{expected}\":"))),
            "no {expected} in the journal ({name})"
        );
        assert_adhoc_release(&dir, &data, record.map(|_| "Prioritized"), name);
    }
    let _ = fs::remove_dir_all(&root);
}

/// #4717: the previous release refuses the storage of an ad-hoc sub-process
/// with an event sub-process directly inside it, from the journal and past a
/// snapshot, instead of never arming it; it serves the same elements in a
/// released shape.
#[test]
#[ignore = "needs NANO_ADHOC_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_an_event_subprocess_in_an_adhoc_subprocess() {
    assert_adhoc_shape_refused(event_subprocess_bpmn, "EventSubProcessHost");
}

/// #4862: the previous release refuses the storage of a nested ad-hoc
/// sub-process with an `end` listener, from the journal and past a snapshot,
/// instead of never running it; it serves the same elements in a released shape.
#[test]
#[ignore = "needs NANO_ADHOC_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_nested_adhoc_end_listeners() {
    assert_adhoc_shape_refused(end_listener_bpmn, "NestedEndListeners");
}

/// #4717: the previous release refuses the interruption record on its own, and
/// does not skip it. The definition is deployed before any instance runs, so
/// its fence always refuses first; here the fence is taken out of the journal.
/// The same journal cut just before the record is served, so nothing else in it
/// is refused.
#[test]
#[ignore = "needs NANO_ADHOC_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_the_adhoc_interruption_record() {
    const RECORD: &str = "AdHocInterrupted";
    let root = scratch();
    let interruption = |lines: &[String]| lines.iter().position(|l| l.contains(RECORD));
    let data = deploy_and(&root, &event_subprocess_bpmn(true), |port, data| {
        create_instance(port);
        let started = Instant::now();
        while unfenced_journal(data).is_none_or(|lines| interruption(&lines).is_none()) {
            assert!(started.elapsed() < READY, "the container never interrupted");
            std::thread::sleep(Duration::from_millis(100));
        }
    });
    let lines = unfenced_journal(&data).expect("a readable journal");
    let at = interruption(&lines).expect("the interruption record");
    for refused in [true, false] {
        let kept = if refused { &lines[..] } else { &lines[..at] };
        let dir = root.join(format!("old-{refused}"));
        let data = dir.join("data");
        fs::create_dir_all(&data).unwrap();
        fs::write(data.join(JOURNAL), kept.concat()).unwrap();
        let case = format!("{RECORD}: {refused}");
        assert_adhoc_release(&dir, &data, refused.then_some(RECORD), &case);
    }
    let _ = fs::remove_dir_all(&root);
}

/// The active journal file.
const JOURNAL: &str = "journal.jsonl";

/// The events of the uncompacted journal under `data`, one plain journal line
/// each, with the event sub-process fence taken out of the stored definition.
/// `None` while a write is in progress.
fn unfenced_journal(data: &Path) -> Option<Vec<String>> {
    const FENCE: &str = r#"{"EventSubProcessHost":"JobWorker"}"#;
    let path = journal_dir(data).join(JOURNAL);
    let events = nano_server_storage::journal::Journal::read_events(path).ok()?;
    let stored: Vec<String> = events
        .iter()
        .map(|e| serde_json::to_string(e).unwrap() + "\n")
        .collect();
    assert!(
        stored.iter().any(|l| l.contains(FENCE)),
        "the stored definition holds no {FENCE}"
    );
    let plain = |line: String| line.replace(FENCE, r#""JobWorker""#);
    Some(stored.into_iter().map(plain).collect())
}

/// The newest release without the ad-hoc fences and its ref, from the
/// environment.
fn adhoc_old_release() -> (PathBuf, String) {
    let bin = std::env::var("NANO_ADHOC_OLD_BIN")
        .expect("NANO_ADHOC_OLD_BIN must name the previous release's server binary");
    let tag = std::env::var("NANO_ADHOC_OLD_TAG").unwrap_or_else(|_| "previous".into());
    (PathBuf::from(bin), tag)
}

/// Runs `NANO_ADHOC_OLD_BIN` over this build's storage of `bpmn(true)`, which
/// it must refuse naming the variant `fence`, and of `bpmn(false)`, which it
/// must serve; each from the journal and past a snapshot.
fn assert_adhoc_shape_refused(bpmn: fn(bool) -> String, fence: &str) {
    let root = scratch();
    for snapshot in [false, true] {
        for gated in [true, false] {
            let case = format!("snapshot: {snapshot}, {fence}: {gated}");
            let dir = root.join(format!("{snapshot}-{gated}"));
            let data = write_model_storage(&dir, &bpmn(gated), false, snapshot);
            assert_adhoc_release(&dir, &data, gated.then_some(fence), &case);
        }
    }
    let _ = fs::remove_dir_all(&root);
}

/// Runs `NANO_ADHOC_OLD_BIN` over `data`, logging to `dir`. It must refuse it
/// naming the variant `fence`, or serve it when there is none.
fn assert_adhoc_release(dir: &Path, data: &Path, fence: Option<&str>, case: &str) {
    let (old_bin, old_tag) = adhoc_old_release();
    let before = inventory(data);
    let old_log = dir.join("old.log");
    let (exit, served) =
        run_to_refusal(common::server_command_for(&old_bin), data, &old_log, false);
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    if let Some(fence) = fence {
        let named = format!("unknown variant `{fence}`");
        if let Err(why) = fail_closed_verdict(exit, served, &log, &named, &before, &inventory(data))
        {
            panic!("{old_tag} did not refuse fail closed ({case}): {why}\n{log}");
        }
    } else {
        assert!(served, "{old_tag} did not serve ({case}): {exit:?}\n{log}");
    }
    eprintln!("[downgrade] {old_tag} behaved as expected ({case})");
}

#[test]
#[ignore = "needs NANO_DOWNGRADE_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_this_builds_storage_fail_closed() {
    let (old_bin, old_tag) = old_release();
    let root = scratch();
    eprintln!("[downgrade] scratch {}", root.display());

    // (1) This build writes fenced, snapshotted storage.
    let data = write_storage(&root, true);
    let before = inventory(&data);
    eprintln!(
        "[downgrade] this build's storage: {:?}",
        before.keys().collect::<Vec<_>>()
    );

    // (2) The previous release must refuse it, fail closed.
    // A fixed name: a ref may contain `/`; the verdict names the ref.
    let old_log = root.join("old.log");
    let (exit, served) =
        run_to_refusal(common::server_command_for(&old_bin), &data, &old_log, true);
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    let after = inventory(&data);
    if let Err(why) = refusal_verdict(exit, served, &log, &before, &after) {
        panic!("{old_tag} did not refuse this build's storage fail closed: {why}\n{log}");
    }
    eprintln!("[downgrade] {old_tag} refused this build's storage fail closed");
    let _ = fs::remove_dir_all(&root);
}

/// Runs the control scenario in `root`: this build writes storage without the
/// fence, and the previous release must start over it, serve it and hold the
/// state it records. With `replay`, it must get there by replaying the whole
/// journal instead of loading the snapshot.
fn assert_serves_unfenced_storage(root: &Path, replay: bool) {
    let (old_bin, old_tag) = old_release();
    // (1) This build writes unfenced, snapshotted storage.
    let data = write_storage(root, false);
    if replay {
        stamp_snapshot_with_fenced_format(&journal_dir(&data));
    }
    let before = inventory(&data);
    assert!(
        history_from_zero(&before),
        "the control storage lost the history from event 0: {:?}",
        before.keys().collect::<Vec<_>>()
    );

    // (2) The previous release, started exactly as in the refusal run.
    let old_log = root.join("old.log");
    let mut old = Guard::new(spawn(
        common::server_command_for(&old_bin),
        &data,
        &old_log,
        true,
    ));
    let served = await_ready(&mut old, &old_log, REFUSAL)
        .and_then(|port| await_recovered_grant(port, READY));
    old.kill();
    drop(old);
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    if let Err(why) = served {
        panic!(
            "{old_tag} did not serve this build's unfenced storage (replay: {replay}), so the \
             fence is not the only reason it refuses: {why}\n{log}"
        );
    }
    // The arm took the path it is named for.
    assert_eq!(
        log.contains("snapshot-format migration"),
        replay,
        "whether {old_tag} migrated by replay:\n{log}"
    );
    eprintln!("[downgrade] {old_tag} served this build's unfenced storage (replay: {replay})");
}

/// The control for the refusal above (#4346): the same scenario with
/// enforcement off, so this build writes no fence. If the previous release
/// refused this storage too, something other than the fence would be a cause.
#[test]
#[ignore = "needs NANO_DOWNGRADE_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_serves_this_builds_unfenced_storage() {
    let root = scratch();
    eprintln!("[downgrade] control scratch {}", root.display());
    assert_serves_unfenced_storage(&root.join("snapshot"), false);
    assert_serves_unfenced_storage(&root.join("replay"), true);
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
    let mut new = Guard::new(spawn(
        lean(common::server_command()),
        &data,
        &new_log,
        false,
    ));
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
    let (exit, served) = run_to_refusal(old_cmd, &data, &old_log, false);
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    let named = "was rebased onto an adopted Raft snapshot";
    let after = inventory(&data);
    if let Err(why) = fail_closed_verdict(exit, served, &log, named, &before, &after) {
        panic!("{old_tag} did not refuse the interrupted adoption fail closed: {why}\n{log}");
    }
    eprintln!("[adoption] {old_tag} refused the interrupted adoption fail closed");

    // (3) This build finishes it.
    let finish_log = root.join("finish.log");
    let mut new = Guard::new(spawn(
        lean(common::server_command()),
        &data,
        &finish_log,
        false,
    ));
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
