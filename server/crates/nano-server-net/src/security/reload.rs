//! Hot-reloaded files (epic #2533): token lists, user stores, cluster secrets.
//!
//! A [`WatchedFile<T>`] holds the last good parsed value of one file as an
//! `Arc<T>` snapshot. A background thread polls the file every
//! [`WatchedFileFactory::poll_period`] (default [`DEFAULT_POLL_PERIOD`], 2 s;
//! bounded to [`MIN_POLL_PERIOD`]..=[`MAX_POLL_PERIOD`]), so a change is picked
//! up within one period, with no restart. On an unreadable or malformed reload
//! the last good value is kept and an error naming the path is logged; the
//! file's contents (and the parser's message, which may quote them) are never
//! logged. The thread exits once every handle to the file is dropped.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use sha2::{Digest, Sha256};

use super::ConfigError;

/// Default poll period.
pub const DEFAULT_POLL_PERIOD: Duration = Duration::from_secs(2);
/// Shortest allowed poll period.
pub const MIN_POLL_PERIOD: Duration = Duration::from_millis(10);
/// Longest allowed poll period.
pub const MAX_POLL_PERIOD: Duration = Duration::from_secs(60);

/// Parses a file's bytes into `T`. The error string is NOT logged (it may quote
/// secret contents); it only feeds the startup error's classification.
pub type ParseFn<T> = dyn Fn(&[u8]) -> Result<T, String> + Send + Sync;

/// Creates [`WatchedFile`]s. The handle every `from_config` receives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchedFileFactory {
    poll_period: Duration,
}

impl Default for WatchedFileFactory {
    fn default() -> Self {
        Self::new(DEFAULT_POLL_PERIOD)
    }
}

impl WatchedFileFactory {
    /// A factory polling every `poll_period`, clamped to the documented bounds.
    pub fn new(poll_period: Duration) -> Self {
        Self {
            poll_period: poll_period.clamp(MIN_POLL_PERIOD, MAX_POLL_PERIOD),
        }
    }

    /// The effective poll period N: a change is visible within N (plus parse
    /// time).
    pub fn poll_period(&self) -> Duration {
        self.poll_period
    }

    /// Loads `path` now (an unreadable or malformed file is a startup error)
    /// and starts watching it.
    pub fn watch<T, F>(
        &self,
        path: impl Into<PathBuf>,
        parse: F,
    ) -> Result<WatchedFile<T>, ConfigError>
    where
        T: Send + Sync + 'static,
        F: Fn(&[u8]) -> Result<T, String> + Send + Sync + 'static,
    {
        let path = path.into();
        let bytes = std::fs::read(&path).map_err(|e| ConfigError::File {
            path: path.clone(),
            detail: format!("unreadable ({})", e.kind()),
        })?;
        let value = parse(&bytes).map_err(|_| ConfigError::File {
            path: path.clone(),
            detail: "malformed (parser details suppressed: they may quote secrets)".into(),
        })?;
        let inner = Arc::new(Inner {
            path,
            parse: Box::new(parse),
            reload_lock: Mutex::new(()),
            state: RwLock::new(State {
                value: Arc::new(value),
                digest: Sha256::digest(&bytes).into(),
                generation: 0,
            }),
        });
        let weak = Arc::downgrade(&inner);
        let period = self.poll_period;
        // A watcher that failed to start would leave the file permanently
        // static (revocations never applied), so that is a startup error.
        std::thread::Builder::new()
            .name("nano-watched-file".into())
            .spawn(move || poll_loop(weak, period))
            .map_err(|e| ConfigError::File {
                path: inner.path.clone(),
                detail: format!("cannot start the reload watcher ({})", e.kind()),
            })?;
        Ok(WatchedFile { inner })
    }
}

struct State<T> {
    value: Arc<T>,
    digest: [u8; 32],
    generation: u64,
}

struct Inner<T> {
    path: PathBuf,
    parse: Box<ParseFn<T>>,
    /// Serializes the whole read/parse/publish of a reload, so an older reload
    /// can never overwrite a newer published value (restoring revoked
    /// credentials). Snapshot readers only take `state`, never this lock.
    reload_lock: Mutex<()>,
    state: RwLock<State<T>>,
}

/// The outcome of one reload attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadOutcome {
    Unchanged,
    Reloaded,
    /// Unreadable or malformed: the last good value was kept.
    KeptLastGood,
}

/// A hot-reloaded, parsed file. Cheap to clone (shared state).
pub struct WatchedFile<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Clone for WatchedFile<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> std::fmt::Debug for WatchedFile<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatchedFile")
            .field("path", &self.inner.path)
            .finish_non_exhaustive()
    }
}

impl<T> WatchedFile<T> {
    /// The current (last good) value.
    pub fn snapshot(&self) -> Arc<T> {
        self.inner
            .state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .value
            .clone()
    }

    /// How many successful reloads happened since the initial load.
    pub fn generation(&self) -> u64 {
        self.inner
            .state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .generation
    }

    /// The watched path.
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Re-reads the file now (the poll thread calls this every period).
    pub fn reload_now(&self) -> ReloadOutcome {
        reload(&self.inner)
    }
}

fn reload<T>(inner: &Inner<T>) -> ReloadOutcome {
    let _serial = inner.reload_lock.lock().unwrap_or_else(|e| e.into_inner());
    let bytes = match std::fs::read(&inner.path) {
        Ok(b) => b,
        Err(e) => {
            tracing::error!(
                path = %inner.path.display(),
                error_kind = %e.kind(),
                "watched security file is unreadable; keeping the last good value"
            );
            return ReloadOutcome::KeptLastGood;
        }
    };
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    {
        let state = inner.state.read().unwrap_or_else(|e| e.into_inner());
        if state.digest == digest {
            return ReloadOutcome::Unchanged;
        }
    }
    match (inner.parse)(&bytes) {
        Ok(value) => {
            let mut state = inner.state.write().unwrap_or_else(|e| e.into_inner());
            state.value = Arc::new(value);
            state.digest = digest;
            state.generation = state.generation.saturating_add(1);
            tracing::info!(path = %inner.path.display(), "reloaded watched security file");
            ReloadOutcome::Reloaded
        }
        Err(_) => {
            // The parser's message is deliberately dropped: it may quote the
            // file's (secret) contents.
            tracing::error!(
                path = %inner.path.display(),
                bytes = bytes.len(),
                "watched security file is malformed; keeping the last good value"
            );
            ReloadOutcome::KeptLastGood
        }
    }
}

fn poll_loop<T>(weak: Weak<Inner<T>>, period: Duration) {
    loop {
        std::thread::sleep(period);
        let Some(inner) = weak.upgrade() else {
            return;
        };
        let _ = reload(&inner);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    const SECRET: &str = "s3cret-contents-never-logged";

    fn parse_kv(b: &[u8]) -> Result<String, String> {
        let s = std::str::from_utf8(b).map_err(|e| e.to_string())?;
        s.strip_prefix("value=")
            .map(|v| v.trim().to_string())
            .ok_or_else(|| format!("bad line: {s}"))
    }

    fn write(path: &Path, s: &str) {
        std::fs::write(path, s).unwrap();
    }

    #[test]
    fn poll_period_is_bounded() {
        assert_eq!(
            WatchedFileFactory::default().poll_period(),
            DEFAULT_POLL_PERIOD
        );
        assert_eq!(
            WatchedFileFactory::new(Duration::ZERO).poll_period(),
            MIN_POLL_PERIOD
        );
        assert_eq!(
            WatchedFileFactory::new(Duration::from_secs(3600)).poll_period(),
            MAX_POLL_PERIOD
        );
    }

    #[test]
    fn change_is_picked_up_within_the_poll_period() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        write(&path, "value=a");
        let n = Duration::from_millis(50);
        let f = WatchedFileFactory::new(n).watch(&path, parse_kv).unwrap();
        assert_eq!(*f.snapshot(), "a");
        write(&path, "value=b");
        let start = Instant::now();
        // N plus generous scheduling slack.
        while *f.snapshot() != "b" {
            assert!(start.elapsed() < n * 40, "change not picked up");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(f.generation(), 1);
    }

    #[test]
    fn startup_errors_name_the_path_but_not_the_contents() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        let err = WatchedFileFactory::default()
            .watch(&missing, parse_kv)
            .unwrap_err();
        assert!(matches!(err, ConfigError::File { .. }));
        let bad = dir.path().join("bad");
        write(&bad, SECRET);
        let err = WatchedFileFactory::default()
            .watch(&bad, parse_kv)
            .unwrap_err();
        assert!(!err.to_string().contains(SECRET), "{err}");
    }

    #[tracing_test::traced_test]
    #[test]
    fn malformed_reload_keeps_last_good_and_logs_no_contents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        write(&path, "value=good");
        // Long poll: drive reloads by hand for determinism.
        let f = WatchedFileFactory::new(MAX_POLL_PERIOD)
            .watch(&path, parse_kv)
            .unwrap();
        write(&path, SECRET);
        assert_eq!(f.reload_now(), ReloadOutcome::KeptLastGood);
        assert_eq!(*f.snapshot(), "good");
        std::fs::remove_file(&path).unwrap();
        assert_eq!(f.reload_now(), ReloadOutcome::KeptLastGood);
        assert_eq!(*f.snapshot(), "good");
        write(&path, "value=good");
        assert_eq!(f.reload_now(), ReloadOutcome::Unchanged);
        assert!(logs_contain("malformed"));
        assert!(logs_contain("unreadable"));
        assert!(!logs_contain(SECRET));
        assert!(!logs_contain("bad line"));
    }

    /// A reload that read old contents and is still parsing must not overwrite
    /// a newer reload's published value: the whole reload is serialized.
    #[test]
    fn concurrent_reloads_never_publish_stale_contents() {
        use std::sync::mpsc;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        write(&path, "value=init");
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let entered_tx = Mutex::new(entered_tx);
        let release_rx = Mutex::new(release_rx);
        let f = WatchedFileFactory::new(MAX_POLL_PERIOD)
            .watch(&path, move |b: &[u8]| {
                let v = parse_kv(b)?;
                if v == "old" {
                    let _ = entered_tx.lock().unwrap().send(());
                    let _ = release_rx.lock().unwrap().recv();
                }
                Ok(v)
            })
            .unwrap();
        write(&path, "value=old");
        let a = {
            let f = f.clone();
            std::thread::spawn(move || f.reload_now())
        };
        // A has read "old" and is parked mid-parse.
        entered_rx.recv().unwrap();
        write(&path, "value=new");
        let (done_tx, done_rx) = mpsc::channel();
        let b = {
            let f = f.clone();
            std::thread::spawn(move || {
                let r = f.reload_now();
                let _ = done_tx.send(());
                r
            })
        };
        // Serialized, B cannot finish while A holds the reload; unserialized,
        // B publishes "new" here and A would then overwrite it with "old".
        let b_finished_early = done_rx.recv_timeout(Duration::from_millis(200)).is_ok();
        release_tx.send(()).unwrap();
        assert_eq!(a.join().unwrap(), ReloadOutcome::Reloaded);
        assert_eq!(b.join().unwrap(), ReloadOutcome::Reloaded);
        assert!(!b_finished_early, "reload B ran concurrently with reload A");
        assert_eq!(*f.snapshot(), "new");
    }
}
