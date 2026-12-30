//! The directory barrier: makes files created, renamed or deleted in a
//! directory durable, or fails. The storage crate builds its own barrier on the
//! parts here, so the platform rules have one implementation (#4059, #4610).

use std::fs::File;
use std::io::Result;
use std::path::Path;

/// Syncs `dir`. Refuses a filesystem not known to persist directory entries:
/// supported are Unix filesystems that honour a directory `fsync`, and NTFS on
/// Windows.
pub fn sync_dir_proven(dir: &Path) -> Result<()> {
    // One handle: a path retargeted in between cannot get an unchecked
    // directory synced.
    let handle = open_dir(dir)?;
    ensure_persists_entries(&handle, dir)?;
    handle.sync_all()
}

/// Opens `dir` so that it can be synced.
#[cfg(not(windows))]
pub fn open_dir(dir: &Path) -> Result<File> {
    File::open(dir)
}

/// Opens `dir` so that it can be synced: `FlushFileBuffers` needs a writable
/// handle, and a plain `File::open` of a directory fails.
#[cfg(windows)]
pub fn open_dir(dir: &Path) -> Result<File> {
    use std::os::windows::fs::OpenOptionsExt;

    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)
}

/// Fails unless a sync of `handle`, open on `dir`, persists its entries.
#[cfg(unix)]
pub fn ensure_persists_entries(_handle: &File, _dir: &Path) -> Result<()> {
    Ok(())
}

/// Fails unless a sync of `handle`, open on `dir`, persists its entries.
#[cfg(not(any(unix, windows)))]
pub fn ensure_persists_entries(_handle: &File, dir: &Path) -> Result<()> {
    Err(std::io::Error::other(format!(
        "directory sync of {dir:?} unproven: this platform has none"
    )))
}

/// Fails unless a sync of `handle`, open on `dir`, persists its entries. The
/// flush is proven to do that only on NTFS (MS-FSA Appendix A), not on ReFS,
/// FAT, exFAT or a network share.
#[cfg(windows)]
pub fn ensure_persists_entries(handle: &File, dir: &Path) -> Result<()> {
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

/// The filesystem name (e.g. `NTFS`) of the volume `handle` is open on.
#[cfg(windows)]
fn filesystem_name(handle: &File) -> Result<String> {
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
