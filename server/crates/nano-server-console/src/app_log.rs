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
//! `app-x.log.<keep>`, with the oldest removed, so disk use is bounded by
//! roughly `(keep + 1) * max_bytes`.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError, sync_channel};

/// Default size at which the active file rotates.
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024;
/// Default number of rotated files kept besides the active one.
pub const DEFAULT_KEEP: usize = 5;
/// Lines buffered for the writer thread before new lines are dropped.
const CHANNEL_CAP: usize = 4096;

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

/// Handle to a project's app log writer. Cloning shares the writer.
#[derive(Clone)]
pub struct AppLogSink {
    tx: SyncSender<Vec<u8>>,
    dropped: Arc<AtomicU64>,
    path: PathBuf,
}

impl AppLogSink {
    /// Starts a writer thread appending to `path`. Never fails: if the file
    /// cannot be opened, the writer retries on the next line and counts drops.
    pub fn open(path: PathBuf, rotation: Rotation) -> Self {
        let (tx, rx) = sync_channel::<Vec<u8>>(CHANNEL_CAP);
        let dropped = Arc::new(AtomicU64::new(0));
        let writer_dropped = dropped.clone();
        let writer_path = path.clone();
        let spawned = std::thread::Builder::new()
            .name("app-log-sink".to_string())
            .spawn(move || {
                let mut w = Writer::new(writer_path, rotation);
                while let Ok(bytes) = rx.recv() {
                    if w.write(&bytes).is_err() {
                        writer_dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        if spawned.is_err() {
            tracing::warn!(path = %path.display(), "app log sink: failed to spawn writer thread");
        }
        Self { tx, dropped, path }
    }

    /// Queues one NDJSON record (a trailing newline is added). Never blocks.
    pub fn write_line(&self, json: &str) {
        let mut bytes = Vec::with_capacity(json.len() + 1);
        bytes.extend_from_slice(json.as_bytes());
        bytes.push(b'\n');
        match self.tx.try_send(bytes) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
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
}

impl Writer {
    fn new(path: PathBuf, rotation: Rotation) -> Self {
        Self {
            path,
            rotation,
            file: None,
            size: 0,
        }
    }

    fn ensure_open(&mut self) -> std::io::Result<&mut File> {
        if self.file.is_none() {
            if let Some(parent) = self.path.parent() {
                fs::create_dir_all(parent)?;
            }
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)?;
            self.size = f.metadata().map(|m| m.len()).unwrap_or(0);
            self.file = Some(f);
        }
        match self.file.as_mut() {
            Some(f) => Ok(f),
            None => Err(std::io::Error::other("app log file not open")),
        }
    }

    fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.ensure_open()?;
        if self.size > 0 && self.size.saturating_add(bytes.len() as u64) > self.rotation.max_bytes {
            self.rotate();
            self.ensure_open()?;
        }
        let res = match self.file.as_mut() {
            Some(f) => f.write_all(bytes),
            None => Err(std::io::Error::other("app log file not open")),
        };
        match res {
            Ok(()) => {
                self.size = self.size.saturating_add(bytes.len() as u64);
                Ok(())
            }
            Err(e) => {
                // Reopen on the next line (the file may have been removed).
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

    fn rotate(&mut self) {
        self.file = None;
        self.size = 0;
        if self.rotation.keep == 0 {
            let _ = fs::remove_file(&self.path);
            return;
        }
        let _ = fs::remove_file(self.rotated(self.rotation.keep));
        let mut n = self.rotation.keep;
        while n > 1 {
            let _ = fs::rename(self.rotated(n - 1), self.rotated(n));
            n -= 1;
        }
        let _ = fs::rename(&self.path, self.rotated(1));
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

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
        assert_eq!(names, vec!["app-p.log", "app-p.log.1", "app-p.log.2"]);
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
}
