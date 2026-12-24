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
//! test (`NANO_DOWNGRADE_VARIANT`, default `EnforcementPolicyFenced`), built
//! from its tag by `scripts/upgrade-harness.sh downgrade-run`, which CI runs
//! nightly (`.github/workflows/upgrade-harness-nightly.yml`). The test is
//! ignored unless `NANO_DOWNGRADE_OLD_BIN` names that binary.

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
const DEFAULT_VARIANT: &str = "EnforcementPolicyFenced";
/// The fail-closed refusals storage recovery logs (`nano-server-storage`
/// `seglog`, every release since #1066).
const FAIL_CLOSED: [&str; 3] = ["fail-closed", "failing closed", "refusing to recover"];
/// From spawn until this build reports its port and answers HTTP.
const READY: Duration = Duration::from_secs(60);
/// Until this build's storage holds a snapshot.
const SNAPSHOT: Duration = Duration::from_secs(60);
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
        // Snapshot (and compact) promptly, so the storage holds a snapshot,
        // not only a journal.
        .env("NANOBPMN_SNAPSHOT_INTERVAL_MS", "250")
        .stdout(file.try_clone().unwrap())
        .stderr(file);
    cmd.spawn().expect("spawn server")
}

fn kill(child: &mut Child) {
    #[cfg(unix)]
    // SAFETY: server children are process-group leaders (`server_command_for`).
    unsafe {
        libc::kill(-(child.id() as i32), libc::SIGKILL);
    }
    #[cfg(not(unix))]
    let _ = child.kill();
    let _ = child.wait();
}

/// Kills the child on drop, so a failed assertion never strands a server.
struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        kill(&mut self.0);
    }
}

fn listening_port(log: &Path) -> Option<u16> {
    fs::read_to_string(log).ok()?.lines().find_map(|l| {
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

fn snapshots(dir: &Path) -> Vec<PathBuf> {
    inventory(dir)
        .into_keys()
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("snapshot."))
        })
        .collect()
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
    variant: &str,
    before: &BTreeMap<PathBuf, Vec<u8>>,
    after: &BTreeMap<PathBuf, Vec<u8>>,
) -> Result<(), String> {
    if served {
        return Err("the previous release served the fenced storage".into());
    }
    match exit {
        None => return Err("the previous release kept running instead of refusing".into()),
        Some(status) if status.success() => {
            return Err(format!("the previous release exited cleanly ({status})"));
        }
        Some(_) => {}
    }
    // The refusal names its cause: the record it cannot decode, or a
    // fail-closed refusal of a snapshot it cannot load and a history it cannot
    // rebuild without it.
    let named = format!("unknown variant `{variant}`");
    if !log.contains(&named) && !FAIL_CLOSED.iter().any(|m| log.contains(m)) {
        return Err(format!(
            "the refusal names neither the record ({named}) nor a fail-closed refusal \
             ({FAIL_CLOSED:?})"
        ));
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
fn verdict_accepts_only_a_fail_closed_refusal() {
    use std::os::unix::process::ExitStatusExt;
    let failed = Some(std::process::ExitStatus::from_raw(1 << 8));
    let clean = Some(std::process::ExitStatus::from_raw(0));
    let log = "Error: unknown variant `EnforcementPolicyFenced` in journal record";
    let before: BTreeMap<PathBuf, Vec<u8>> =
        [(PathBuf::from("journal.jsonl"), b"a".to_vec())].into();
    let v = DEFAULT_VARIANT;
    assert_eq!(
        refusal_verdict(failed, false, log, v, &before, &before),
        Ok(())
    );
    // The derived read model, opened by the refusing process, is not storage.
    let mut locked = before.clone();
    locked.insert(PathBuf::from("read-model.sqlite-wal"), b"wal".to_vec());
    assert_eq!(
        refusal_verdict(failed, false, log, v, &before, &locked),
        Ok(())
    );
    // The refusal v0.26.1 logs over this build's fenced storage.
    let gap = "snapshot format version 12 is newer than this build supports (max 11); \
               refusing to load (fail-closed)";
    assert_eq!(
        refusal_verdict(failed, false, gap, v, &before, &before),
        Ok(())
    );
    assert!(refusal_verdict(failed, true, log, v, &before, &before).is_err());
    assert!(refusal_verdict(None, false, log, v, &before, &before).is_err());
    assert!(refusal_verdict(clean, false, log, v, &before, &before).is_err());
    assert!(refusal_verdict(failed, false, "Error: disk full", v, &before, &before).is_err());
    let rewound: BTreeMap<PathBuf, Vec<u8>> =
        [(PathBuf::from("journal.jsonl"), b"".to_vec())].into();
    assert!(refusal_verdict(failed, false, log, v, &before, &rewound).is_err());
    let mut rewritten = before.clone();
    rewritten.insert(PathBuf::from("snapshot.00000001"), b"s".to_vec());
    assert!(refusal_verdict(failed, false, log, v, &before, &rewritten).is_err());
    assert!(refusal_verdict(failed, false, log, v, &before, &BTreeMap::new()).is_err());
}

#[test]
#[ignore = "needs NANO_DOWNGRADE_OLD_BIN (scripts/upgrade-harness.sh downgrade-run)"]
fn previous_release_binary_refuses_this_builds_storage_fail_closed() {
    let old_bin = PathBuf::from(
        std::env::var("NANO_DOWNGRADE_OLD_BIN")
            .expect("NANO_DOWNGRADE_OLD_BIN must name the previous release's server binary"),
    );
    let old_tag = std::env::var("NANO_DOWNGRADE_OLD_TAG").unwrap_or_else(|_| "previous".into());
    let variant = std::env::var("NANO_DOWNGRADE_VARIANT")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_VARIANT.into());
    let root = scratch();
    let data = root.join("data");
    eprintln!("[downgrade] scratch {}", root.display());

    // (1) This build writes fenced, snapshotted storage.
    let new_log = root.join("new.log");
    let mut new = Guard(spawn(common::server_command(), &data, &new_log));
    let started = Instant::now();
    let port = loop {
        if let Some(port) = listening_port(&new_log)
            && get(port, "/v2/topology") == Some(200)
        {
            break port;
        }
        assert!(
            new.0.try_wait().unwrap().is_none(),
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
    let fenced_at = snapshots(&data);
    let started = Instant::now();
    while snapshots(&data).iter().all(|s| fenced_at.contains(s)) {
        assert!(
            started.elapsed() < SNAPSHOT,
            "this build wrote no snapshot after the fence: {fenced_at:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    // Let the snapshot's compaction settle, then stop the node.
    std::thread::sleep(Duration::from_secs(2));
    kill(&mut new.0);
    drop(new);
    let before = inventory(&data);
    eprintln!(
        "[downgrade] this build's storage: {:?}",
        before.keys().collect::<Vec<_>>()
    );

    // (2) The previous release must refuse it, fail closed.
    let old_log = root.join(format!("old-{old_tag}.log"));
    let mut old = Guard(spawn(common::server_command_for(&old_bin), &data, &old_log));
    let started = Instant::now();
    let mut served = false;
    let exit = loop {
        if let Some(status) = old.0.try_wait().unwrap() {
            break Some(status);
        }
        if let Some(port) = listening_port(&old_log)
            && get(port, "/v2/topology") == Some(200)
        {
            served = true;
            break None;
        }
        if started.elapsed() >= REFUSAL {
            break None;
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    kill(&mut old.0);
    drop(old);
    let log = fs::read_to_string(&old_log).unwrap_or_default();
    let after = inventory(&data);
    if let Err(why) = refusal_verdict(exit, served, &log, &variant, &before, &after) {
        panic!("{old_tag} did not refuse this build's storage fail closed: {why}\n{log}");
    }
    eprintln!("[downgrade] {old_tag} refused this build's storage fail closed");
    let _ = fs::remove_dir_all(&root);
}
