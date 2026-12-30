//! Small marker files and directory changes beside a Raft member directory:
//! atomic writes, idempotent removals and the directory barrier they share.
//! The lineage records of the gateway and the self-promotion protocol are built
//! on these.

use std::io::Write;
use std::path::{Path, PathBuf};

/// Makes the marker's directory entry durable; a failure propagates (fail
/// closed). The real barrier on every platform ([`crate::durable_fs::sync_dir`]).
pub fn sync_marker_parent_dir(parent: Option<&Path>) -> std::io::Result<()> {
    parent.map_or(Ok(()), sync_dir)
}

/// Fsyncs a directory so a rename or a new entry in it is durable.
pub fn sync_dir(dir: &Path) -> std::io::Result<()> {
    crate::durable_fs::sync_dir(normalize_dir(dir))
}

/// An empty path names the current directory (the root of a relative
/// journal such as `journal.jsonl`), but `File::open("")` fails: map it
/// to `.` so every directory sync opens a real path (#3703 review).
fn normalize_dir(dir: &Path) -> &Path {
    if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    }
}

/// The temp file [`write_atomic`] stages `path` in before the rename. The
/// one definition of that name, so a test can block writes to `path`
/// (occupy the staging path) while `path` itself stays readable (#4474).
pub fn atomic_staging_path(path: &Path) -> PathBuf {
    path.with_extension("tmp")
}

/// How far a [`write_atomic_with`] has got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteStage {
    /// The staged file is written and synced; `path` is unchanged.
    Staged,
    /// `path` has the new bytes; its directory is not synced yet.
    Renamed,
}

/// Writes `bytes` to `path` atomically: temp file, fsync, rename, fsync of
/// the parent directory.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    write_atomic_with(path, bytes, |_| ())
}

/// [`write_atomic`]; `reached` runs at each [`WriteStage`].
pub fn write_atomic_with(
    path: &Path,
    bytes: &[u8],
    reached: impl Fn(WriteStage),
) -> std::io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| std::io::Error::other(format!("{} has no parent", path.display())))?;
    let tmp = atomic_staging_path(path);
    step()?;
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        #[cfg(any(test, feature = "test-hooks"))]
        faults::check(path, faults::Op::SyncFile)?;
        crate::durable_fs::sync_file(&f)?;
    }
    reached(WriteStage::Staged);
    step()?;
    std::fs::rename(&tmp, path)?;
    reached(WriteStage::Renamed);
    #[cfg(any(test, feature = "test-hooks"))]
    faults::check(path, faults::Op::SyncAfterRename)?;
    sync_dir(dir)
}

/// Renames `from` to `to`. The caller syncs the directory.
pub fn rename(from: &Path, to: &Path) -> std::io::Result<()> {
    step()?;
    std::fs::rename(from, to)
}

/// Creates the directory that holds the member directory `member`, or a marker
/// beside it (`<data dir>/raft`), durably with everything above it, or a power
/// loss takes every member in it.
pub fn create_members_dir(member: &Path) -> std::io::Result<()> {
    member.parent().map_or(Ok(()), create_dirs_proven)
}

/// Creates the member directory `member` and everything above it, durably.
pub fn create_member_dir(member: &Path) -> std::io::Result<()> {
    create_dirs_proven(member)
}

/// Refuses a filesystem not known to persist the new entries, as the Raft log
/// does for its own files.
fn create_dirs_proven(dir: &Path) -> std::io::Result<()> {
    crate::durable_fs::create_dirs_with(dir, &crate::durable_fs::sync_dir_proven)
}

/// Creates `dir`. The caller syncs its parent.
pub fn create_dir(dir: &Path) -> std::io::Result<()> {
    step()?;
    std::fs::create_dir(dir)
}

/// Reached before every change to the disk made here: where a crash-point test
/// stops the code ([`faults::stop_after`]).
fn step() -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
    faults::step()?;
    Ok(())
}

/// Injected I/O faults, keyed by path so parallel tests never affect each
/// other. They stand in for a disk that accepts a rename and then fails the
/// directory sync or the unlink, which file permissions cannot reproduce.
#[cfg(any(test, feature = "test-hooks"))]
pub mod faults {
    use std::path::{Path, PathBuf};
    use std::sync::mpsc::{Receiver, Sender, channel};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Op {
        /// [`super::write_atomic`]: the staged bytes cannot be synced, so
        /// nothing is renamed.
        SyncFile,
        /// [`super::write_atomic`]: the rename lands, the directory sync fails.
        SyncAfterRename,
        /// [`crate::basecopy_transfer::write_atomic_proven`] and its siblings: the
        /// temp file is written and synced, the rename does not happen.
        Rename,
        /// [`super::remove_file_if_present`]: the file cannot be removed.
        Remove,
        /// [`super::remove_file_durably`]: the file is removed, the directory
        /// sync fails.
        SyncAfterRemove,
    }

    static ARMED: std::sync::Mutex<Vec<(PathBuf, Op)>> = std::sync::Mutex::new(Vec::new());

    fn armed() -> std::sync::MutexGuard<'static, Vec<(PathBuf, Op)>> {
        ARMED.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Fails `op` on `path` until [`clear`].
    pub fn arm(path: &Path, op: Op) {
        armed().push((path.to_path_buf(), op));
    }

    pub fn clear(path: &Path) {
        armed().retain(|(p, _)| p != path);
    }

    struct Pause {
        path: PathBuf,
        op: Op,
        reached: Sender<()>,
        resume: Receiver<()>,
    }

    static PAUSES: std::sync::Mutex<Vec<Pause>> = std::sync::Mutex::new(Vec::new());

    /// An operation that waits where it was told to ([`hold`]) until this is
    /// dropped.
    pub struct Held {
        reached: Receiver<()>,
        _resume: Sender<()>,
    }

    impl Held {
        /// Whether the operation got there within `limit`.
        pub fn reached(&self, limit: std::time::Duration) -> bool {
            self.reached.recv_timeout(limit).is_ok()
        }
    }

    /// Makes the next `op` on `path` wait, blocking its thread, until the
    /// result is dropped. It then fails if [`arm`]ed, and continues otherwise.
    pub fn hold(path: &Path, op: Op) -> Held {
        let (reached_tx, reached) = channel();
        let (_resume, resume) = channel();
        PAUSES
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Pause {
                path: path.to_path_buf(),
                op,
                reached: reached_tx,
                resume,
            });
        Held { reached, _resume }
    }

    fn wait_if_held(path: &Path, op: Op) {
        let pause = {
            let mut pauses = PAUSES.lock().unwrap_or_else(|e| e.into_inner());
            let at = pauses.iter().position(|p| p.path == path && p.op == op);
            at.map(|i| pauses.remove(i))
        };
        if let Some(pause) = pause {
            let _ = pause.reached.send(());
            // Nothing is ever sent: this returns once `Held` is dropped.
            let _ = pause.resume.recv();
        }
    }

    thread_local! {
        /// The changes this thread may still make, `None` for any number.
        static LEFT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    }

    /// Runs `code` as a process that dies before its change number `changes`
    /// (from 0): that one and every later one fails. `None`: it finished first.
    pub fn stop_after<T>(
        changes: usize,
        code: impl FnOnce() -> std::io::Result<T>,
    ) -> Option<std::io::Result<T>> {
        LEFT.set(Some(changes));
        let done = code();
        let left = LEFT.replace(None);
        (left != Some(0) || done.is_ok()).then_some(done)
    }

    pub(super) fn step() -> std::io::Result<()> {
        match LEFT.get() {
            Some(0) => Err(std::io::Error::other("injected crash")),
            left => {
                LEFT.set(left.map(|n| n - 1));
                Ok(())
            }
        }
    }

    pub(crate) fn check(path: &Path, op: Op) -> std::io::Result<()> {
        wait_if_held(path, op);
        if armed().iter().any(|(p, o)| p == path && *o == op) {
            return Err(std::io::Error::other(format!(
                "injected {op:?} fault on {}",
                path.display()
            )));
        }
        Ok(())
    }
}

/// Syncs `dir` when it exists; a never-created directory has nothing to
/// make durable.
pub fn sync_dir_if_present(dir: &Path) -> std::io::Result<()> {
    if dir.is_dir() { sync_dir(dir) } else { Ok(()) }
}

pub fn remove_dir_if_present(dir: &Path) -> std::io::Result<()> {
    step()?;
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub fn remove_file_if_present(path: &Path) -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
    faults::check(path, faults::Op::Remove)?;
    step()?;
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Removes `path` if present, then syncs its directory. Always syncs, so a
/// retry after a removal whose sync failed runs the barrier again.
pub fn remove_file_durably(path: &Path) -> std::io::Result<()> {
    remove_file_if_present(path)?;
    #[cfg(any(test, feature = "test-hooks"))]
    faults::check(path, faults::Op::SyncAfterRemove)?;
    sync_marker_parent_dir(path.parent())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A relative journal (`journal.jsonl`) yields an empty root: syncing it
    /// must open the current directory, not fail with ENOENT (#3703 review).
    #[test]
    fn sync_dir_of_empty_relative_root_syncs_current_dir() {
        assert_eq!(normalize_dir(Path::new("")), Path::new("."));
        assert_eq!(normalize_dir(Path::new("a")), Path::new("a"));
        sync_dir(Path::new("")).expect("empty root syncs as `.`");
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let name = format!("nanobpmn-marker-files-{tag}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// #4861 review: every directory above a member that is not durable yet is
    /// made so, also one that an attempt stopped before its sync left behind.
    #[cfg(unix)]
    #[test]
    fn a_member_directory_is_durable_with_every_directory_above_it() {
        use crate::powerloss::{Loss, Recorder};

        for (tag, left_behind) in [("absent", ""), ("retried", "new/data/raft/p0")] {
            let root = temp_dir(tag);
            let recorder = Recorder::start(&root);
            std::fs::create_dir_all(root.join(left_behind)).unwrap();
            create_member_dir(&root.join("new/data/raft/p0")).unwrap();
            let images = recorder.take_images();
            let lost = images.iter().rfind(|i| i.loss == Loss::Everything);
            let dirs: Vec<_> = lost.unwrap().dirs.iter().map(String::as_str).collect();
            assert_eq!(
                dirs,
                ["new", "new/data", "new/data/raft", "new/data/raft/p0"],
                "{tag}"
            );
            drop(recorder);
            std::fs::remove_dir_all(&root).unwrap();
        }
    }

    /// #4861 review: a member is not created where the entries of its
    /// directories are not known to persist, on any platform.
    #[test]
    fn a_member_directory_needs_a_proven_directory_sync() {
        use crate::durable_fs::sync_fault::unproven;

        let root = temp_dir("unproven");
        let member = root.join("raft").join("p0");
        {
            let _root = unproven(&root);
            assert!(create_members_dir(&member).is_err());
            assert!(create_member_dir(&member).is_err());
        }
        create_members_dir(&member).unwrap();
        {
            let _members = unproven(&root.join("raft"));
            assert!(create_member_dir(&member).is_err());
        }
        create_member_dir(&member).unwrap();
        assert!(member.is_dir());
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// #4861 review: the barrier of the markers and renames is the real one of
    /// `durable_fs` on every platform, never a no-op.
    #[test]
    fn the_directory_barrier_is_never_skipped() {
        let root = temp_dir("barrier");
        {
            let _broken = crate::durable_fs::sync_fault::arm(&root);
            assert!(sync_dir(&root).is_err());
            assert!(sync_marker_parent_dir(Some(&root)).is_err());
            assert!(write_atomic(&root.join("marker"), b"m").is_err());
        }
        write_atomic(&root.join("marker"), b"m").unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }
}
