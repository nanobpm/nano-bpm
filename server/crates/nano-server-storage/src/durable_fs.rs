//! Crash-durability primitives shared by the storage and Raft snapshot paths:
//! the directory barrier that makes a rename durable, and the on-disk file
//! identity that proves a path still names the file a handle was opened on.
//! One implementation for both, on Unix and Windows (#4059, #4610).

use std::path::Path;

/// Syncs `file`, or the directory it is a handle of. Every durability barrier
/// of the journal, the Raft log and snapshots, and the lineage directories goes
/// through here, so that the power-loss tests see it (`powerloss`).
pub fn sync_file(file: &std::fs::File) -> std::io::Result<()> {
    #[cfg(all(any(test, feature = "test-hooks"), unix))]
    crate::powerloss::check_sync(file)?;
    file.sync_all()?;
    #[cfg(all(any(test, feature = "test-hooks"), unix))]
    crate::powerloss::synced(file);
    Ok(())
}

/// Fsyncs `dir` so a rename/unlink in it is durable. Failures propagate.
///
/// Unix: `fsync` on a directory handle. Windows: `FlushFileBuffers` on a
/// writable directory handle opened with `FILE_FLAG_BACKUP_SEMANTICS` (a plain
/// `File::open` of a directory fails there), which flushes the directory's
/// metadata. The flush is proven to persist directory entries only on NTFS
/// (MS-FSA Appendix A); a caller that must not rely on anything less uses
/// [`sync_dir_proven`].
pub fn sync_dir(dir: &Path) -> std::io::Result<()> {
    check_and_sync_dir(dir, |_| Ok(()), sync_file)
}

/// [`sync_dir`], refusing a Windows filesystem not known to persist directory
/// entries (ReFS, FAT, exFAT, network shares, ...). Supported: Unix
/// filesystems honouring directory `fsync`, and NTFS on Windows.
pub fn sync_dir_proven(dir: &Path) -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
    sync_fault::check_proven(dir)?;
    #[cfg(windows)]
    let check = |handle: &std::fs::File| ensure_directory_persisting_fs(handle, dir);
    #[cfg(not(windows))]
    let check = |_: &std::fs::File| Ok(());
    check_and_sync_dir(dir, check, sync_file)
}

/// Creates `dir` with every missing directory above it, durably, using `sync`
/// as the directory barrier. Always syncs all the parents: an attempt that was
/// killed, or whose sync failed, leaves its directories behind for the next one
/// to find.
///
/// A parent is synced before anything is created in it. One that this process
/// can never sync (say, it may not read it) therefore holds nothing it created,
/// and is left as it is when the next directory down exists.
pub fn create_dirs_with(
    dir: &Path,
    sync: &dyn Fn(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use std::io::ErrorKind::{InvalidInput, PermissionDenied, ReadOnlyFilesystem, Unsupported};
    let mut children: Vec<&Path> = dir.ancestors().collect();
    children.pop();
    for child in children.into_iter().rev() {
        let parent = match child.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let synced = sync(parent).map_err(|e| {
            std::io::Error::new(e.kind(), format!("syncing {}: {e}", parent.display()))
        });
        if !child.is_dir() {
            synced?;
            match std::fs::create_dir(child) {
                Err(_) if child.is_dir() => {}
                created => created?,
            }
            sync(parent)?;
        } else if let Err(e) = synced
            && !matches!(
                e.kind(),
                PermissionDenied | InvalidInput | Unsupported | ReadOnlyFilesystem
            )
        {
            return Err(e);
        }
    }
    Ok(())
}

/// Opens `dir` once and runs `check`, then `sync`, on that one handle: a path
/// retargeted in between cannot get an unchecked directory synced.
fn check_and_sync_dir(
    dir: &Path,
    check: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
    sync: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
    sync_fault::check(dir)?;
    let handle = open_dir_for_sync(dir)?;
    check(&handle)?;
    sync(&handle)
}

#[cfg(unix)]
fn open_dir_for_sync(dir: &Path) -> std::io::Result<std::fs::File> {
    std::fs::File::open(dir)
}

#[cfg(windows)]
fn open_dir_for_sync(dir: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;

    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)
}

/// The filesystem name (e.g. `NTFS`) of the volume `handle` is open on.
#[cfg(windows)]
fn filesystem_name(handle: &std::fs::File) -> std::io::Result<String> {
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::Storage::FileSystem::GetVolumeInformationByHandleW;
    let mut fs_name = [0u16; 64];
    let len = u32::try_from(fs_name.len()).map_err(std::io::Error::other)?;
    // SAFETY: the handle is open for the call; `fs_name` is a valid buffer of
    // `len` UTF-16 units and every other out-pointer is null (not requested).
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            handle.as_raw_handle(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            fs_name.as_mut_ptr(),
            len,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let end = fs_name
        .iter()
        .position(|&c| c == 0)
        .unwrap_or(fs_name.len());
    Ok(String::from_utf16_lossy(fs_name.get(..end).unwrap_or(&[])))
}

/// Refuses a directory on a filesystem not known to persist directory
/// entries on `FlushFileBuffers` (only NTFS is).
#[cfg(windows)]
fn ensure_directory_persisting_fs(handle: &std::fs::File, dir: &Path) -> std::io::Result<()> {
    let fs = filesystem_name(handle).map_err(|e| {
        std::io::Error::other(format!(
            "directory sync of {dir:?} unproven: cannot read its filesystem ({e})"
        ))
    })?;
    if !fs.eq_ignore_ascii_case("NTFS") {
        return Err(std::io::Error::other(format!(
            "directory sync of {dir:?} unproven: filesystem {fs:?} is not known to persist \
             directory entries (only NTFS is supported on Windows)"
        )));
    }
    Ok(())
}

/// The on-disk identity of an open file, read from the HANDLE (never from a
/// pathname lookup): `(dev, ino)` on Unix, `(volume serial, file index)` on
/// Windows (volume serial + 128-bit `FILE_ID_INFO`). Used to prove a path still names
/// the file a handle was opened on (#3925 review, #4059). There is no
/// size/mtime fallback: a same-size replacement written within one timestamp
/// tick would be indistinguishable, so an unreadable ID fails closed. A target
/// that is neither Unix nor Windows has no implementation and does not compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    device: u64,
    file: u128,
}

impl FileIdentity {
    /// The identity of the file `handle` is open on.
    #[cfg(unix)]
    pub fn of(handle: &std::fs::File) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let meta = handle.metadata()?;
        Ok(Self {
            device: meta.dev(),
            file: u128::from(meta.ino()),
        })
    }

    /// The identity of the file `handle` is open on: the volume serial plus
    /// the full 128-bit `FILE_ID_INFO` id (`GetFileInformationByHandleEx`).
    /// The legacy 64-bit index of `GetFileInformationByHandle` is not unique
    /// on ReFS, so it is never used; a failed query fails the check closed.
    #[cfg(windows)]
    pub fn of(handle: &std::fs::File) -> std::io::Result<Self> {
        use std::os::windows::io::AsRawHandle;

        use windows_sys::Win32::Storage::FileSystem::{
            FILE_ID_INFO, FileIdInfo, GetFileInformationByHandleEx,
        };
        let mut info = FILE_ID_INFO::default();
        let size =
            u32::try_from(std::mem::size_of::<FILE_ID_INFO>()).map_err(std::io::Error::other)?;
        // SAFETY: the handle is open for the duration of the call (borrowed
        // from `handle`) and `info` is a valid out-buffer of `size` bytes.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                handle.as_raw_handle(),
                FileIdInfo,
                std::ptr::from_mut(&mut info).cast(),
                size,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::other(format!(
                "file identity unproven: FILE_ID_INFO unavailable ({})",
                std::io::Error::last_os_error()
            )));
        }
        Ok(Self {
            device: info.VolumeSerialNumber,
            file: u128::from_le_bytes(info.FileId.Identifier),
        })
    }
}

/// Opens `path` itself — never following a final reparse point — so its
/// identity can be read from a handle (Windows has no `lstat` identity).
#[cfg(windows)]
fn open_no_follow(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;

    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE,
    };
    std::fs::OpenOptions::new()
        .access_mode(0)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}

/// The identity of the regular file `path` names (not following a symlink),
/// or an error when it is missing, not a regular file or unreadable.
#[cfg(unix)]
fn identity_at_path(path: &Path) -> std::io::Result<Option<FileIdentity>> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::symlink_metadata(path)?;
    Ok(meta.file_type().is_file().then(|| FileIdentity {
        device: meta.dev(),
        file: u128::from(meta.ino()),
    }))
}

#[cfg(windows)]
fn identity_at_path(path: &Path) -> std::io::Result<Option<FileIdentity>> {
    let at_path = open_no_follow(path)?;
    if !at_path.metadata()?.file_type().is_file() {
        return Ok(None);
    }
    FileIdentity::of(&at_path).map(Some)
}

/// Refuses (fails closed) unless `path` — not following a symlink — names
/// the same regular file as `handle`. A missing path, or one whose identity
/// cannot be read, is a mismatch too.
pub fn ensure_path_names_handle(path: &Path, handle: FileIdentity) -> std::io::Result<()> {
    if identity_at_path(path)? != Some(handle) {
        return Err(std::io::Error::other(format!(
            "refusing to promote {path:?}: the path no longer names the snapshot file that was read"
        )));
    }
    Ok(())
}

/// Test-only fault injection for [`sync_dir`] (#4059): a sync of an armed
/// directory fails, so tests can prove a failed barrier never reports a
/// successful publication.
#[cfg(any(test, feature = "test-hooks"))]
pub mod sync_fault {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    /// Armed directories, each with the number of syncs still let through and
    /// the number that then fail.
    static ARMED: Mutex<Vec<(PathBuf, usize, usize)>> = Mutex::new(Vec::new());

    /// Directories that stand for one on an unproven filesystem.
    static UNPROVEN: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    /// Makes `dir` look like a directory on a filesystem that is not known to
    /// persist entries: only [`super::sync_dir_proven`] fails, until the guard
    /// drops.
    pub fn unproven(dir: &Path) -> UnprovenGuard {
        UNPROVEN
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(dir.to_path_buf());
        UnprovenGuard(dir.to_path_buf())
    }

    pub(super) fn check_proven(dir: &Path) -> std::io::Result<()> {
        let unproven = UNPROVEN.lock().unwrap_or_else(|e| e.into_inner());
        if unproven.iter().any(|d| d == dir) {
            return Err(std::io::Error::other(format!(
                "injected unproven filesystem for {dir:?}"
            )));
        }
        Ok(())
    }

    pub struct UnprovenGuard(PathBuf);

    impl Drop for UnprovenGuard {
        fn drop(&mut self) {
            UNPROVEN
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|d| d != &self.0);
        }
    }

    /// Fails every [`super::sync_dir`] of `dir` until the guard drops.
    pub fn arm(dir: &Path) -> Guard {
        arm_after(dir, 0)
    }

    /// [`arm`], letting the first `passes` syncs of `dir` succeed.
    pub fn arm_after(dir: &Path, passes: usize) -> Guard {
        arm_range(dir, passes, usize::MAX)
    }

    /// Fails only the next [`super::sync_dir`] of `dir`.
    pub fn arm_once(dir: &Path) -> Guard {
        arm_range(dir, 0, 1)
    }

    fn arm_range(dir: &Path, passes: usize, failures: usize) -> Guard {
        ARMED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((dir.to_path_buf(), passes, failures));
        Guard(dir.to_path_buf())
    }

    pub(super) fn check(dir: &Path) -> std::io::Result<()> {
        let mut armed = ARMED.lock().unwrap_or_else(|e| e.into_inner());
        match armed.iter_mut().find(|(d, ..)| d == dir) {
            None => Ok(()),
            Some((_, passes, _)) if *passes > 0 => {
                *passes -= 1;
                Ok(())
            }
            Some((_, _, 0)) => Ok(()),
            Some((_, _, failures)) => {
                *failures -= 1;
                Err(std::io::Error::other(format!(
                    "injected directory sync failure for {dir:?}"
                )))
            }
        }
    }

    pub struct Guard(PathBuf);

    impl Drop for Guard {
        fn drop(&mut self) {
            ARMED
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|(d, ..)| d != &self.0);
        }
    }
}

#[cfg(all(test, unix))]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (unit tests)"
)]
mod tests {
    use super::{FileIdentity, check_and_sync_dir};

    /// #4610: the directory that was checked is the one that is synced, even
    /// when the path is retargeted between the two.
    #[test]
    fn a_retargeted_path_never_syncs_an_unchecked_directory() {
        let root = std::env::temp_dir().join(format!("nanobpmn-durable-fs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let (checked, other, link) = (root.join("a"), root.join("b"), root.join("link"));
        std::fs::create_dir_all(&checked).unwrap();
        std::fs::create_dir_all(&other).unwrap();
        std::os::unix::fs::symlink(&checked, &link).unwrap();
        let mut seen = None;
        let mut synced = None;
        check_and_sync_dir(
            &link,
            |handle| {
                seen = Some(FileIdentity::of(handle)?);
                std::fs::remove_file(&link)?;
                std::os::unix::fs::symlink(&other, &link)
            },
            |handle| {
                synced = Some(FileIdentity::of(handle)?);
                Ok(())
            },
        )
        .unwrap();
        assert!(seen.is_some());
        assert_eq!(seen, synced);
        let _ = std::fs::remove_dir_all(&root);
    }
}
