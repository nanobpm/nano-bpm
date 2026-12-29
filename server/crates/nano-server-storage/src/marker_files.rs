//! Small marker files and directory changes beside a Raft member directory:
//! atomic writes, idempotent removals and the directory barrier they share.
//! The lineage records of the gateway and the self-promotion protocol are built
//! on these.

use std::io::Write;
use std::path::{Path, PathBuf};

/// Makes the marker's directory entry durable. On Unix this is a directory
/// fsync, and a failure propagates (fail closed). Windows cannot flush a
/// directory handle (`FlushFileBuffers` on one opened read-only returns
/// `ERROR_ACCESS_DENIED`) and NTFS journals the entry with the file's own
/// `sync_all`, so there it is a no-op: propagating that error would fence
/// partition 0 on every Windows boot.
pub fn sync_marker_parent_dir(parent: Option<&Path>) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(parent) = parent {
        crate::durable_fs::sync_file(&std::fs::File::open(parent)?)?;
    }
    #[cfg(not(unix))]
    let _ = parent;
    Ok(())
}

/// Fsyncs a directory so a rename or a new entry in it is durable. Reuses
/// the crate's Windows-safe helper: opening a directory as a file fails on
/// Windows, where the rename is already durable once it returns.
pub fn sync_dir(dir: &Path) -> std::io::Result<()> {
    sync_marker_parent_dir(Some(normalize_dir(dir)))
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

/// Writes `bytes` to `path` atomically: temp file, fsync, rename, fsync of
/// the parent directory.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| std::io::Error::other(format!("{} has no parent", path.display())))?;
    let tmp = atomic_staging_path(path);
    step()?;
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        crate::durable_fs::sync_file(&f)?;
    }
    step()?;
    std::fs::rename(&tmp, path)?;
    #[cfg(any(test, feature = "test-hooks"))]
    faults::check(path, faults::Op::SyncAfterRename)?;
    sync_dir(dir)
}

/// Renames `from` to `to`. The caller syncs the directory.
pub fn rename(from: &Path, to: &Path) -> std::io::Result<()> {
    step()?;
    std::fs::rename(from, to)
}

/// Creates the directory that holds the member directory `member`
/// (`<data dir>/raft`) and makes its entry durable, or a power loss takes every
/// member in it. Syncs on every call, not only when this one created it: an
/// earlier attempt may have stopped before its sync.
pub fn create_members_dir(member: &Path) -> std::io::Result<()> {
    let Some(members) = member.parent() else {
        return Ok(());
    };
    std::fs::create_dir_all(members)?;
    members.parent().map_or(Ok(()), sync_dir)
}

/// Creates the member directory `member` and everything above it, durably.
pub fn create_member_dir(member: &Path) -> std::io::Result<()> {
    create_members_dir(member)?;
    std::fs::create_dir_all(member)?;
    member.parent().map_or(Ok(()), sync_dir)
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

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Op {
        /// [`super::write_atomic`]: the rename lands, the directory sync fails.
        SyncAfterRename,
        /// [`super::remove_file_if_present`]: the file cannot be removed.
        Remove,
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

    pub(super) fn check(path: &Path, op: Op) -> std::io::Result<()> {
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
}
