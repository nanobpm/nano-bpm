//! Persistent, rotating on-disk sink for project app logs (#962).
//!
//! The supervisor keeps an app's stdout/stderr in a bounded in-RAM ring plus a
//! live SSE broadcast. Both are lost on roll-off or restart, so this module
//! tees every line to `<logs dir>/app-<project>.log` as NDJSON as well. The
//! ring and SSE stay as they are.
//!
//! The sink must never stall the reader task or the app. Lines go through a
//! bounded channel with `try_send` to a dedicated writer thread. A full
//! channel drops the line and counts it, and a failed write is counted and
//! ignored. The file rotates by size: `app-x.log` → `app-x.log.1` → … →
//! `app-x.log.<keep>`, with the oldest removed. A record larger than
//! `max_bytes` is dropped and counted, a failed rotation drops and counts the
//! record instead of growing the active file, and a partial write is truncated
//! back to the last record boundary, so every file stays valid NDJSON and disk
//! use is bounded by `(keep + 1) * max_bytes`. [`AppLogSink::flush`] lets
//! shutdown drain queued records with a bounded wait.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Default size at which the active file rotates.
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024;
/// Default number of rotated files kept besides the active one.
pub const DEFAULT_KEEP: usize = 5;
/// Lines buffered for the writer thread before new lines are dropped.
const CHANNEL_CAP: usize = 4096;
/// Bytes queued for the writer thread before new lines are dropped, so a
/// stalled disk bounds memory by bytes, not only by record count.
const QUEUED_BYTES_CAP: u64 = 16 * 1024 * 1024;

/// One lock per log path, held by a writer thread for its whole life, so two
/// sinks for the same path (a project re-created while the old writer still
/// drains) never write or rotate the file concurrently.
fn path_lock(path: &Path) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();
    let mut map = LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    // Drop locks no writer holds any more, so the map stays bounded.
    map.retain(|_, l| Arc::strong_count(l) > 1);
    map.entry(path.to_path_buf()).or_default().clone()
}

/// Directory for app log files. `NANOBPMN_APP_LOG_DIR` overrides the default
/// `<workspace>/logs`.
pub fn app_log_dir() -> PathBuf {
    match std::env::var("NANOBPMN_APP_LOG_DIR") {
        Ok(d) if !d.is_empty() => PathBuf::from(d),
        // Unit tests must not litter the crate dir (the default workspace
        // is relative to the cwd).
        _ if cfg!(test) => std::env::temp_dir().join("nbpm-app-log-tests"),
        _ => crate::workspace::workspace_dir().join("logs"),
    }
}

/// File name for a project's app log: `app-<readable>-<hash>.log`.
///
/// `<readable>` is the name lower-cased with characters other than ASCII
/// alphanumerics, `-`, `_` and `.` replaced by `_`, so a name can never escape
/// the logs directory. That alone is not injective (`a b`/`a_b`, and
/// `Foo`/`foo` on case-insensitive filesystems), so `<hash>` (64-bit FNV-1a of
/// the raw name) keeps distinct projects in distinct files.
pub fn app_log_file_name(project: &str) -> String {
    let safe: String = project
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let safe = if safe.is_empty() || safe.chars().all(|c| c == '.') {
        "_".to_string()
    } else {
        safe
    };
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in project.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("app-{safe}-{h:016x}.log")
}

/// Path of a project's active app log file under [`app_log_dir`].
pub fn app_log_path(project: &str) -> PathBuf {
    app_log_dir().join(app_log_file_name(project))
}

/// Rotation settings.
#[derive(Clone, Copy, Debug)]
pub struct Rotation {
    pub max_bytes: u64,
    pub keep: usize,
}

impl Default for Rotation {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_BYTES,
            keep: DEFAULT_KEEP,
        }
    }
}

/// A message to the writer thread.
enum Msg {
    Line(Vec<u8>),
    /// Acknowledged once every earlier line has been written.
    Flush(SyncSender<()>),
    /// Flush, acknowledge, then stop the writer thread and close the file.
    Close(SyncSender<()>),
}

/// Handle to a project's app log writer. Cloning shares the writer.
#[derive(Clone)]
pub struct AppLogSink {
    tx: SyncSender<Msg>,
    dropped: Arc<AtomicU64>,
    queued: Arc<AtomicU64>,
    max_bytes: u64,
    path: PathBuf,
}

impl AppLogSink {
    /// Starts a writer thread appending to `path`. Never fails: if the file
    /// cannot be opened, the writer retries on the next line and counts drops.
    pub fn open(path: PathBuf, rotation: Rotation) -> Self {
        let (tx, rx) = sync_channel::<Msg>(CHANNEL_CAP);
        let dropped = Arc::new(AtomicU64::new(0));
        let writer_dropped = dropped.clone();
        let queued = Arc::new(AtomicU64::new(0));
        let writer_queued = queued.clone();
        let writer_path = path.clone();
        let lock = path_lock(&path);
        let spawned = std::thread::Builder::new()
            .name("app-log-sink".to_string())
            .spawn(move || {
                let _held = lock.lock().unwrap_or_else(|e| e.into_inner());
                let mut w = Writer::new(writer_path, rotation);
                let mut close_ack = None;
                while let Ok(msg) = rx.recv() {
                    match msg {
                        Msg::Line(bytes) => {
                            writer_queued.fetch_sub(bytes.len() as u64, Ordering::Relaxed);
                            if w.write(&bytes).is_err() {
                                writer_dropped.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Msg::Flush(ack) => {
                            if let Some(f) = w.file.as_mut() {
                                let _ = f.flush();
                            }
                            let _ = ack.try_send(());
                        }
                        Msg::Close(ack) => {
                            if let Some(f) = w.file.as_mut() {
                                let _ = f.flush();
                            }
                            close_ack = Some(ack);
                            break;
                        }
                    }
                }
                // Close the file and the receiver BEFORE acknowledging, so once
                // `close()` returns every later `write_line` sees a
                // disconnected channel and is counted as dropped.
                drop(w);
                drop(rx);
                if let Some(ack) = close_ack {
                    let _ = ack.try_send(());
                }
            });
        if spawned.is_err() {
            tracing::warn!(path = %path.display(), "app log sink: failed to spawn writer thread");
        }
        Self {
            tx,
            dropped,
            queued,
            max_bytes: rotation.max_bytes,
            path,
        }
    }

    /// Queues one NDJSON record (a trailing newline is added). Never blocks.
    /// An oversized record, or one that would push the queue past its byte
    /// budget, is dropped and counted before anything is copied.
    pub fn write_line(&self, json: &str) {
        let len = json.len() as u64 + 1;
        if len > self.max_bytes || !self.reserve(len) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let mut bytes = Vec::with_capacity(json.len() + 1);
        bytes.extend_from_slice(json.as_bytes());
        bytes.push(b'\n');
        match self.tx.try_send(Msg::Line(bytes)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.queued.fetch_sub(len, Ordering::Relaxed);
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Reserves `len` bytes of the queue budget; false when it would overflow.
    fn reserve(&self, len: u64) -> bool {
        let mut cur = self.queued.load(Ordering::Relaxed);
        loop {
            let next = match cur.checked_add(len) {
                Some(n) if n <= QUEUED_BYTES_CAP => n,
                _ => return false,
            };
            match self
                .queued
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Waits, at most `timeout`, until every line queued before this call is
    /// written. Returns whether the drain completed. Never blocks longer than
    /// `timeout`, even when the queue is full or the writer is stuck.
    pub fn flush(&self, timeout: Duration) -> bool {
        self.send_and_wait(Msg::Flush, timeout)
    }

    /// Drains queued lines, then stops the writer thread and closes the file,
    /// waiting at most `timeout`. Later `write_line` calls count as dropped.
    /// Returns whether the writer acknowledged the close in time.
    pub fn close(&self, timeout: Duration) -> bool {
        self.send_and_wait(Msg::Close, timeout)
    }

    fn send_and_wait(&self, make: fn(SyncSender<()>) -> Msg, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (ack_tx, ack_rx) = sync_channel::<()>(1);
        let mut msg = make(ack_tx);
        loop {
            match self.tx.try_send(msg) {
                Ok(()) => break,
                Err(TrySendError::Disconnected(_)) => return false,
                Err(TrySendError::Full(m)) => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    msg = m;
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        let left = deadline.saturating_duration_since(Instant::now());
        ack_rx.recv_timeout(left).is_ok()
    }

    /// Lines lost to a full channel or a failed write.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Path of the active log file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

struct Writer {
    path: PathBuf,
    rotation: Rotation,
    file: Option<File>,
    size: u64,
    /// Sidecar `<path>.lock`, never rotated: an OS file lock on it serializes
    /// every write, repair and rotation across gateway processes sharing the
    /// workspace (`path_lock` only covers threads of one process).
    lock_file: Option<File>,
}

impl Writer {
    fn new(path: PathBuf, rotation: Rotation) -> Self {
        Self {
            path,
            rotation,
            file: None,
            size: 0,
            lock_file: None,
        }
    }

    fn lock_path(&self) -> PathBuf {
        let mut s = self.path.clone().into_os_string();
        s.push(".lock");
        PathBuf::from(s)
    }

    /// Takes the cross-process lock. Returns the locked handle; the lock is
    /// released by `unlock` (or when the handle drops).
    fn lock_shared_file(&mut self) -> std::io::Result<File> {
        let f = match self.lock_file.take() {
            Some(f) => f,
            None => {
                if let Some(parent) = self.path.parent() {
                    fs::create_dir_all(parent)?;
                }
                OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .truncate(false)
                    .open(self.lock_path())?
            }
        };
        f.lock()?;
        Ok(f)
    }

    fn ensure_open(&mut self) -> std::io::Result<&mut File> {
        if self.file.is_none() {
            if let Some(parent) = self.path.parent() {
                fs::create_dir_all(parent)?;
            }
            // Plain write (not `append`): on Windows an append handle lacks
            // the write-data right `set_len` needs, so tail repair and
            // partial-write rollback would fail. Writes stay at the end
            // because every write holds the per-path and cross-process locks
            // and every truncation re-seeks to the new end.
            let mut f = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&self.path)?;
            // A crash mid-append can leave a partial last record; cut it so
            // the next record starts on a line of its own.
            self.size = truncate_partial_tail(&mut f)?;
            f.seek(SeekFrom::Start(self.size))?;
            self.file = Some(f);
        }
        match self.file.as_mut() {
            Some(f) => Ok(f),
            None => Err(std::io::Error::other("app log file not open")),
        }
    }

    fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if bytes.len() as u64 > self.rotation.max_bytes {
            // A record that cannot fit in one file would break the size bound.
            return Err(std::io::Error::other("app log record exceeds max_bytes"));
        }
        let lock = self.lock_shared_file()?;
        // Another process may have appended to or rotated the file since our
        // last record: drop the cached handle so the reopen below re-reads
        // the real end (and repairs a tail a crashed writer left).
        self.file = None;
        let res = self.write_locked(bytes);
        let _ = lock.unlock();
        self.lock_file = Some(lock);
        res
    }

    fn write_locked(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.ensure_open()?;
        if self.size.saturating_add(bytes.len() as u64) > self.rotation.max_bytes {
            // On failure the record is dropped (counted by the caller) rather
            // than appended to an already-full file.
            self.rotate()?;
            self.ensure_open()?;
        }
        let before = self.size;
        let res = match self.file.as_mut() {
            Some(f) => append_record(f, bytes, before),
            None => Err(std::io::Error::other("app log file not open")),
        };
        match res {
            Ok(()) => {
                self.size = self.size.saturating_add(bytes.len() as u64);
                Ok(())
            }
            Err(e) => {
                // Reopen on the next line (the file may have been removed);
                // the reopen re-reads the real size.
                self.file = None;
                Err(e)
            }
        }
    }

    fn rotated(&self, n: usize) -> PathBuf {
        let mut s = self.path.clone().into_os_string();
        s.push(format!(".{n}"));
        PathBuf::from(s)
    }

    /// Shifts the archives and moves the active file to `.1`. Missing
    /// archives are fine; any other failure is returned so the record is
    /// dropped instead of growing the active file past `max_bytes`.
    fn rotate(&mut self) -> std::io::Result<()> {
        self.file = None;
        self.size = 0;
        if self.rotation.keep == 0 {
            return ignore_missing(fs::remove_file(&self.path));
        }
        ignore_missing(fs::remove_file(self.rotated(self.rotation.keep)))?;
        let mut n = self.rotation.keep;
        while n > 1 {
            ignore_missing(fs::rename(self.rotated(n - 1), self.rotated(n)))?;
            n -= 1;
        }
        fs::rename(&self.path, self.rotated(1))
    }
}

/// A file a record can be appended to and cut back to a length.
trait RecordFile: Write + Seek {
    fn truncate_to(&self, len: u64) -> std::io::Result<()>;
}

impl RecordFile for File {
    fn truncate_to(&self, len: u64) -> std::io::Result<()> {
        self.set_len(len)
    }
}

/// Appends `bytes`. `write_all` may append a prefix before failing, so on
/// error the file is cut back to `before` (the last record boundary) and the
/// next record starts on a fresh line.
fn append_record<F: RecordFile>(f: &mut F, bytes: &[u8], before: u64) -> std::io::Result<()> {
    match f.write_all(bytes) {
        Ok(()) => Ok(()),
        Err(e) => {
            if f.truncate_to(before).is_ok() {
                // Without `append`, the cursor must follow the cut end.
                let _ = f.seek(SeekFrom::Start(before));
            }
            Err(e)
        }
    }
}

/// Cuts `f` back to just after its last `\n` (or to empty) and returns the
/// resulting length.
fn truncate_partial_tail(f: &mut File) -> std::io::Result<u64> {
    let len = f.metadata()?.len();
    let mut end = len;
    let mut buf = [0u8; 4096];
    while end > 0 {
        let start = end.saturating_sub(buf.len() as u64);
        let n = (end - start) as usize;
        let chunk = buf.get_mut(..n).unwrap_or_default();
        f.seek(SeekFrom::Start(start))?;
        f.read_exact(chunk)?;
        if let Some(i) = chunk.iter().rposition(|b| *b == b'\n') {
            let keep = start + i as u64 + 1;
            if keep < len {
                f.set_len(keep)?;
            }
            return Ok(keep);
        }
        end = start;
    }
    if len > 0 {
        f.set_len(0)?;
    }
    Ok(0)
}

fn ignore_missing(r: std::io::Result<()>) -> std::io::Result<()> {
    match r {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let d = std::env::temp_dir().join(format!(
            "nbpm-app-log-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn wait_for(pred: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !pred() {
            assert!(Instant::now() < deadline, "timed out waiting for app log");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn lines(p: &Path) -> Vec<String> {
        fs::read_to_string(p)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn file_name_cannot_escape_the_logs_dir() {
        for (name, prefix) in [
            ("Workforce", "app-workforce-"),
            ("../etc/x", "app-.._etc_x-"),
            ("", "app-_-"),
            ("..", "app-_-"),
        ] {
            let f = app_log_file_name(name);
            assert!(
                f.starts_with(prefix) && f.ends_with(".log"),
                "{name:?} -> {f}"
            );
            assert!(!f.contains('/') && !f.contains('\\'), "{f}");
        }
    }

    #[test]
    fn file_name_is_injective_across_sanitising_and_case() {
        // Names that sanitise to the same text, or differ only in case
        // (one file on macOS/Windows), must still get distinct files.
        let names = ["a b", "a_b", "a/b", "Foo", "foo", "FOO", ".", "..", ""];
        let files: std::collections::BTreeSet<String> = names
            .iter()
            .map(|n| app_log_file_name(n).to_ascii_lowercase())
            .collect();
        assert_eq!(files.len(), names.len());
        assert_eq!(app_log_file_name("x"), app_log_file_name("x"));
    }

    #[test]
    fn lines_persist_and_survive_reopen() {
        let dir = temp_dir("reopen");
        let path = dir.join("app-p.log");
        let s = AppLogSink::open(path.clone(), Rotation::default());
        s.write_line(r#"{"a":1}"#);
        wait_for(|| lines(&path).len() == 1);
        drop(s);
        // A new sink (app or node restart) appends, never truncates.
        let s2 = AppLogSink::open(path.clone(), Rotation::default());
        s2.write_line(r#"{"a":2}"#);
        wait_for(|| lines(&path).len() == 2);
        assert_eq!(lines(&path), vec![r#"{"a":1}"#, r#"{"a":2}"#]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rotation_bounds_disk_use() {
        let dir = temp_dir("rotate");
        let path = dir.join("app-p.log");
        let rot = Rotation {
            max_bytes: 100,
            keep: 2,
        };
        let s = AppLogSink::open(path.clone(), rot);
        for i in 0..200 {
            s.write_line(&format!(r#"{{"i":{i:04}}}"#)); // 11 bytes + \n
        }
        wait_for(|| lines(&path).last().map(String::as_str) == Some(r#"{"i":0199}"#));
        let mut names: Vec<String> = fs::read_dir(&dir)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        assert_eq!(
            names,
            vec!["app-p.log", "app-p.log.1", "app-p.log.2", "app-p.log.lock"]
        );
        names.retain(|n| !n.ends_with(".lock"));
        for n in &names {
            let len = fs::metadata(dir.join(n)).map(|m| m.len()).unwrap_or(0);
            assert!(len <= rot.max_bytes, "{n} is {len} bytes");
        }
        // Newest data is in the active file, the previous chunk in `.1`.
        let one = lines(&dir.join("app-p.log.1"));
        let active = lines(&path);
        assert!(one.last() < active.first());
        assert_eq!(s.dropped(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn oversized_record_is_dropped_and_counted() {
        let dir = temp_dir("oversize");
        let path = dir.join("app-p.log");
        let rot = Rotation {
            max_bytes: 50,
            keep: 1,
        };
        let s = AppLogSink::open(path.clone(), rot);
        s.write_line(&"x".repeat(200)); // into an empty file
        s.write_line(r#"{"a":1}"#);
        s.write_line(&"y".repeat(200)); // into a non-empty file
        s.write_line(r#"{"a":2}"#);
        assert!(s.flush(Duration::from_secs(10)));
        assert_eq!(lines(&path), vec![r#"{"a":1}"#, r#"{"a":2}"#]);
        assert!(!dir.join("app-p.log.1").exists());
        assert_eq!(s.dropped(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reopen_truncates_a_partial_trailing_record() {
        // A crash mid-append leaves an unterminated fragment.
        for (existing, want) in [
            ("{\"a\":1}\n{\"a\":", vec![r#"{"a":1}"#, r#"{"b":2}"#]),
            ("{\"frag", vec![r#"{"b":2}"#]),
        ] {
            let dir = temp_dir("tail");
            let path = dir.join("app-p.log");
            fs::create_dir_all(&dir).unwrap();
            fs::write(&path, existing).unwrap();
            let s = AppLogSink::open(path.clone(), Rotation::default());
            s.write_line(r#"{"b":2}"#);
            assert!(s.flush(Duration::from_secs(10)));
            assert_eq!(lines(&path), want);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn oversized_and_over_budget_records_are_rejected_before_queueing() {
        let dir = temp_dir("budget");
        let path = dir.join("app-p.log");
        let rot = Rotation {
            max_bytes: 50,
            keep: 1,
        };
        // Stall the writer so nothing drains while we queue.
        let lock = path_lock(&path);
        let held = lock.lock().unwrap();
        let s = AppLogSink::open(path.clone(), rot);
        s.write_line(&"x".repeat(200));
        assert_eq!(s.dropped(), 1, "oversized record is dropped up front");
        assert_eq!(s.queued.load(Ordering::Relaxed), 0);
        s.queued.store(QUEUED_BYTES_CAP - 4, Ordering::Relaxed);
        s.write_line(r#"{"a":1}"#);
        assert_eq!(s.dropped(), 2, "byte budget exceeded");
        assert_eq!(s.queued.load(Ordering::Relaxed), QUEUED_BYTES_CAP - 4);
        s.queued.store(0, Ordering::Relaxed);
        drop(held);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn same_path_writers_are_serialized() {
        let dir = temp_dir("samepath");
        let path = dir.join("app-p.log");
        let old = AppLogSink::open(path.clone(), Rotation::default());
        old.write_line(r#"{"a":1}"#);
        assert!(old.flush(Duration::from_secs(10)));
        // While the old writer lives, a new sink for the path must not write.
        let new = AppLogSink::open(path.clone(), Rotation::default());
        new.write_line(r#"{"a":2}"#);
        assert!(!new.flush(Duration::from_millis(200)));
        assert_eq!(lines(&path).len(), 1);
        assert!(old.close(Duration::from_secs(10)));
        assert!(new.flush(Duration::from_secs(10)));
        assert_eq!(lines(&path), vec![r#"{"a":1}"#, r#"{"a":2}"#]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_rotation_drops_instead_of_growing() {
        let dir = temp_dir("rotfail");
        let path = dir.join("app-p.log");
        let rot = Rotation {
            max_bytes: 20,
            keep: 1,
        };
        // A directory where `.1` should go makes the final rename fail.
        fs::create_dir_all(dir.join("app-p.log.1").join("blocker")).unwrap();
        let mut w = Writer::new(path.clone(), rot);
        w.write(b"0123456789\n").unwrap();
        assert!(w.write(b"0123456789\n").is_err());
        assert!(fs::metadata(&path).map(|m| m.len()).unwrap_or(0) <= rot.max_bytes);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Writes half of each buffer, then fails, like a disk filling up.
    struct HalfThenFail<'a>(&'a mut File);

    impl Write for HalfThenFail<'_> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = buf.len() / 2;
            self.0.write_all(&buf[..n])?;
            Err(std::io::Error::other("disk full"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.0.flush()
        }
    }

    impl Seek for HalfThenFail<'_> {
        fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
            self.0.seek(pos)
        }
    }

    impl RecordFile for HalfThenFail<'_> {
        fn truncate_to(&self, len: u64) -> std::io::Result<()> {
            self.0.set_len(len)
        }
    }

    #[test]
    fn partial_write_is_cut_back_to_the_record_boundary() {
        let dir = temp_dir("partial");
        let path = dir.join("app-p.log");
        let mut w = Writer::new(path.clone(), Rotation::default());
        w.write(b"{\"a\":1}\n").unwrap();
        let before = w.size;
        {
            let f = w.file.as_mut().unwrap();
            let mut failing = HalfThenFail(f);
            assert!(append_record(&mut failing, b"{\"lost\":true}\n", before).is_err());
        }
        w.file = None;
        w.write(b"{\"a\":2}\n").unwrap();
        assert_eq!(lines(&path), vec![r#"{"a":1}"#, r#"{"a":2}"#]);
        // The handle stays open after a rollback (no `append` mode): the
        // cursor must follow the cut end so the next record is not written
        // past a zero-filled gap.
        let before = w.size;
        {
            let f = w.file.as_mut().unwrap();
            let mut failing = HalfThenFail(f);
            assert!(append_record(&mut failing, b"{\"lost\":2}\n", before).is_err());
        }
        w.write(b"{\"a\":3}\n").unwrap();
        assert_eq!(
            fs::read(&path).unwrap(),
            b"{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n".to_vec()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// Two writers with independent handles (as two gateway processes have)
    /// must neither overwrite each other's records nor lose any across rotation.
    #[test]
    fn independent_writers_on_one_path_do_not_clobber() {
        let dir = temp_dir("xproc");
        let path = dir.join("app-p.log");
        let rotation = Rotation {
            max_bytes: 200,
            keep: 50,
        };
        let mut a = Writer::new(path.clone(), rotation);
        let mut b = Writer::new(path.clone(), rotation);
        for i in 0..40 {
            a.write(format!("a{i:03}\n").as_bytes()).unwrap();
            b.write(format!("b{i:03}\n").as_bytes()).unwrap();
        }
        let mut all = Vec::new();
        for n in 0..=50 {
            let p = if n == 0 { path.clone() } else { a.rotated(n) };
            if p.exists() {
                all.extend(lines(&p));
            }
        }
        all.sort();
        let mut want: Vec<String> = (0..40)
            .flat_map(|i| [format!("a{i:03}"), format!("b{i:03}")])
            .collect();
        want.sort();
        assert_eq!(all, want);
    }

    #[test]
    fn flush_drains_queued_lines() {
        let dir = temp_dir("flush");
        let path = dir.join("app-p.log");
        let s = AppLogSink::open(path.clone(), Rotation::default());
        for i in 0..500 {
            s.write_line(&format!(r#"{{"i":{i}}}"#));
        }
        assert!(s.flush(Duration::from_secs(10)));
        assert_eq!(lines(&path).len(), 500);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn close_drains_then_stops_the_writer() {
        let dir = temp_dir("close");
        let path = dir.join("app-p.log");
        let s = AppLogSink::open(path.clone(), Rotation::default());
        for i in 0..100 {
            s.write_line(&format!(r#"{{"i":{i}}}"#));
        }
        assert!(s.close(Duration::from_secs(10)));
        assert_eq!(lines(&path).len(), 100);
        // The writer thread has exited: the channel is disconnected, so later
        // lines are counted as dropped and a second flush fails fast.
        std::thread::sleep(Duration::from_millis(50));
        let before = s.dropped();
        s.write_line(r#"{"late":true}"#);
        assert_eq!(s.dropped(), before + 1);
        assert!(!s.flush(Duration::from_secs(1)));
        assert_eq!(lines(&path).len(), 100);
        let _ = fs::remove_dir_all(&dir);
    }
}
