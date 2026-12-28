//! A model of the disk that forgets unsynced writes, for power-loss tests
//! (#4563).
//!
//! A process kill keeps everything the process wrote. A power loss keeps only
//! what was synced: a file's bytes as of its last fsync, a directory's entries
//! as of the directory's last fsync. A [`Recorder`] watches one flat directory
//! and tracks exactly that, from two sources: the journal's own barriers
//! ([`crate::seglog::sync_file`]) and SQLite's, through a VFS that forwards to
//! the default one ([`store_uri`]).
//!
//! Around every barrier, and at each [`step`], it captures the disks a power
//! loss at that moment could leave ([`Loss`]). A test boots each of them.
//!
//! A barrier the recorder does not see makes its model lose MORE than a real
//! disk would, so a missing hook shows up as a failing test, never as a
//! falsely passing one.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test-only module: clippy.toml allow-unwrap-in-tests covers only cfg(test) modules, \
not one gated by cfg(all(test, unix))"
)]

use std::collections::BTreeMap;
use std::ffi::{CStr, CString, c_char, c_int};
use std::fs::{self, File};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use rusqlite::ffi;

/// What a power loss takes with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Loss {
    /// Every unsynced write: file contents, creations, renames and removals.
    Everything,
    /// Unsynced file contents only: the filesystem had already committed the
    /// creations, renames and removals on its own.
    Contents,
    /// Every unsynced write but one creation, rename or removal of a name: a
    /// filesystem may commit unrelated directory changes in any order.
    AllButOneName,
}

/// The files a power loss leaves behind.
#[derive(Clone)]
pub(crate) struct Image {
    pub(crate) loss: Loss,
    /// The last [`step`] reached, if any.
    pub(crate) after: Option<String>,
    pub(crate) files: BTreeMap<String, Arc<Vec<u8>>>,
}

impl Image {
    /// Writes the image as directory `dir`, replacing what is there.
    pub(crate) fn restore(&self, dir: &Path) {
        let _ = fs::remove_dir_all(dir);
        fs::create_dir_all(dir).unwrap();
        for (name, bytes) in &self.files {
            fs::write(dir.join(name), bytes.as_slice()).unwrap();
        }
    }
}

/// A file with synced contents. The open handle keeps its inode number from
/// being reused by a later file.
struct Synced {
    handle: File,
    bytes: Arc<Vec<u8>>,
}

struct Disk {
    root: PathBuf,
    root_ino: u64,
    /// The directory entries as of its last sync: name to inode.
    entries: BTreeMap<String, u64>,
    contents: BTreeMap<u64, Synced>,
    after: Option<String>,
    images: Vec<Image>,
    /// Whether syncing the directory fails.
    broken: bool,
}

impl Disk {
    /// The current entries. SQLite rebuilds its shared-memory index after a
    /// crash and never syncs it, so it is not part of the disk.
    fn listing(&self) -> BTreeMap<String, u64> {
        let entries = fs::read_dir(&self.root).unwrap().flatten();
        entries
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                // A file removed since the listing is simply not there.
                let meta = e.metadata().ok()?;
                (meta.is_file() && !name.ends_with("-shm")).then(|| (name, meta.ino()))
            })
            .collect()
    }

    fn sync_contents(&mut self, name: &str, ino: u64) {
        if !self.contents.contains_key(&ino) {
            let handle = File::open(self.root.join(name)).unwrap();
            let bytes = Arc::default();
            self.contents.insert(ino, Synced { handle, bytes });
        }
        let synced = self.contents.get_mut(&ino).unwrap();
        let mut bytes = vec![0; synced.handle.metadata().unwrap().len() as usize];
        synced.handle.read_exact_at(&mut bytes, 0).unwrap();
        synced.bytes = Arc::new(bytes);
    }

    /// Records a completed sync of inode `ino`, if it is on this disk.
    fn synced(&mut self, ino: u64) {
        if ino == self.root_ino {
            self.capture();
            self.entries = self.listing();
            self.capture();
        } else if let Some((name, _)) = self.listing().into_iter().find(|(_, i)| *i == ino) {
            self.capture();
            self.sync_contents(&name, ino);
            self.capture();
        }
    }

    /// Captures the disk each [`Loss`] would leave now, unless it was already
    /// captured.
    fn capture(&mut self) {
        let current = self.listing();
        let mut losses = vec![(Loss::Everything, self.entries.clone())];
        let changed = current
            .iter()
            .filter(|(name, ino)| self.entries.get(*name) != Some(*ino));
        for (name, ino) in changed {
            let mut entries = self.entries.clone();
            put(&mut entries, &current, name, *ino);
            losses.push((Loss::AllButOneName, entries));
        }
        for (name, ino) in &self.entries {
            // A name whose file lives on under another one was renamed.
            if !current.contains_key(name) && !current.values().any(|i| i == ino) {
                let mut entries = self.entries.clone();
                entries.remove(name);
                losses.push((Loss::AllButOneName, entries));
            }
        }
        losses.push((Loss::Contents, current));
        for (loss, entries) in losses {
            let files: BTreeMap<_, _> = entries
                .into_iter()
                .map(|(name, ino)| {
                    let bytes = self.contents.get(&ino).map(|s| Arc::clone(&s.bytes));
                    (name, bytes.unwrap_or_default())
                })
                .collect();
            let known = |i: &Image| i.loss == loss && i.after == self.after && i.files == files;
            if !self.images.iter().any(known) {
                let after = self.after.clone();
                self.images.push(Image { loss, after, files });
            }
        }
    }
}

/// Gives `name` to inode `ino` in `entries`. A rename is atomic: the inode loses
/// the name it had, and a file that `name` belonged to has already moved on to
/// its own name in `current`, if it still has one.
fn put(entries: &mut BTreeMap<String, u64>, current: &BTreeMap<String, u64>, name: &str, ino: u64) {
    entries.retain(|n, i| *i != ino || current.get(n) == Some(&ino));
    if let Some(displaced) = entries.insert(name.to_owned(), ino)
        && let Some((moved, _)) = current.iter().find(|(_, i)| **i == displaced)
    {
        entries.insert(moved.clone(), displaced);
    }
}

fn disks() -> MutexGuard<'static, Vec<Disk>> {
    static DISKS: Mutex<Vec<Disk>> = Mutex::new(Vec::new());
    DISKS.lock().unwrap_or_else(|e| e.into_inner())
}

/// Watches one directory until dropped.
pub(crate) struct Recorder {
    root: PathBuf,
}

impl Recorder {
    /// Starts watching `dir`, creating it if needed. What it already holds
    /// counts as synced.
    pub(crate) fn start(dir: &Path) -> Self {
        fs::create_dir_all(dir).unwrap();
        let root = dir.canonicalize().unwrap();
        let mut disk = Disk {
            root_ino: fs::metadata(&root).unwrap().ino(),
            root: root.clone(),
            entries: BTreeMap::new(),
            contents: BTreeMap::new(),
            after: None,
            images: Vec::new(),
            broken: false,
        };
        disk.entries = disk.listing();
        for (name, ino) in disk.entries.clone() {
            disk.sync_contents(&name, ino);
        }
        disks().push(disk);
        Self { root }
    }

    /// Makes every later sync of the directory fail, or succeed again.
    pub(crate) fn break_dir_syncs(&self, broken: bool) {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        disk.broken = broken;
    }

    /// The images captured since the last call, the one of this moment included.
    pub(crate) fn take_images(&self) -> Vec<Image> {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        disk.capture();
        disk.after = None;
        std::mem::take(&mut disk.images)
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        disks().retain(|d| d.root != self.root);
    }
}

/// Fails when `file` is a watched directory whose syncs a test broke.
pub(crate) fn check_sync(file: &File) -> std::io::Result<()> {
    let disks = disks();
    if disks.iter().any(|d| d.broken) {
        let ino = file.metadata()?.ino();
        if disks.iter().any(|d| d.broken && d.root_ino == ino) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
    }
    Ok(())
}

/// Records that `file`, or the directory it is a handle of, was synced.
pub(crate) fn synced(file: &File) {
    let mut disks = disks();
    if disks.is_empty() {
        return;
    }
    let ino = file.metadata().unwrap().ino();
    disks.iter_mut().for_each(|d| d.synced(ino));
}

/// Records that the adoption writing in `dir` reached `name`.
pub(crate) fn step(dir: &Path, name: &str) {
    let mut disks = disks();
    if disks.is_empty() {
        return;
    }
    let root = dir.canonicalize().unwrap();
    for disk in disks.iter_mut().filter(|d| d.root == root) {
        disk.after = Some(name.to_owned());
        disk.capture();
    }
}

/// The path to open the SQLite file `path` by, so that its syncs are recorded.
pub(crate) fn store_uri(path: &Path) -> PathBuf {
    register_vfs();
    PathBuf::from(format!("file:{}?vfs=power-loss", path.display()))
}

type SyncFn = unsafe extern "C" fn(*mut ffi::sqlite3_file, c_int) -> c_int;

/// The files open through the VFS, by `sqlite3_file` address: the default
/// VFS's sync, the path, and whether the file's first sync also syncs its
/// directory (as SQLite does for a journal or WAL it created).
type OpenFiles = BTreeMap<usize, (SyncFn, PathBuf, bool)>;

fn open_files() -> MutexGuard<'static, OpenFiles> {
    static OPEN: OnceLock<Mutex<OpenFiles>> = OnceLock::new();
    let open = OPEN.get_or_init(Mutex::default);
    open.lock().unwrap_or_else(|e| e.into_inner())
}

fn default_vfs() -> *mut ffi::sqlite3_vfs {
    static DEFAULT: OnceLock<usize> = OnceLock::new();
    // SAFETY: a null name asks for the default VFS, which is never freed.
    let find = || unsafe { ffi::sqlite3_vfs_find(std::ptr::null()) } as usize;
    *DEFAULT.get_or_init(find) as *mut ffi::sqlite3_vfs
}

fn register_vfs() {
    static REGISTERED: OnceLock<()> = OnceLock::new();
    REGISTERED.get_or_init(|| {
        // SAFETY: the copy keeps every callback and the private data of the
        // default VFS, so those callbacks behave the same through it; it is
        // leaked, as SQLite keeps the pointer.
        unsafe {
            assert_eq!(ffi::sqlite3_initialize(), ffi::SQLITE_OK);
            let mut vfs = *default_vfs();
            vfs.pNext = std::ptr::null_mut();
            vfs.zName = CString::new("power-loss").unwrap().into_raw();
            vfs.xOpen = Some(vfs_open);
            vfs.xDelete = Some(vfs_delete);
            let vfs = Box::into_raw(Box::new(vfs));
            assert_eq!(ffi::sqlite3_vfs_register(vfs, 0), ffi::SQLITE_OK);
        }
    });
}

unsafe extern "C" fn vfs_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    // SAFETY: SQLite's own arguments, forwarded to the default VFS. After a
    // successful open `file` holds that VFS's method table; the replacement
    // differs in `xSync` only and is leaked, so it outlives the file.
    unsafe {
        let rc = (*default_vfs()).xOpen.unwrap()(vfs, name, file, flags, out_flags);
        if rc == ffi::SQLITE_OK && !name.is_null() {
            let mut methods = *(*file).pMethods;
            let real = methods.xSync.replace(file_sync).unwrap();
            (*file).pMethods = Box::into_raw(Box::new(methods));
            let created = flags & ffi::SQLITE_OPEN_CREATE != 0
                && flags & (ffi::SQLITE_OPEN_MAIN_JOURNAL | ffi::SQLITE_OPEN_WAL) != 0;
            open_files().insert(file as usize, (real, path_of(name), created));
        }
        rc
    }
}

unsafe extern "C" fn file_sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    let (real, path, with_dir) = open_files().get(&(file as usize)).cloned().unwrap();
    // SAFETY: the default VFS's own sync, on the file it opened.
    let rc = unsafe { real(file, flags) };
    if rc == ffi::SQLITE_OK {
        synced_path(&path);
        if with_dir {
            synced_path(path.parent().unwrap());
            if let Some(open) = open_files().get_mut(&(file as usize)) {
                open.2 = false;
            }
        }
    }
    rc
}

unsafe extern "C" fn vfs_delete(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    sync_dir: c_int,
) -> c_int {
    // SAFETY: SQLite's own arguments, forwarded to the default VFS.
    let rc = unsafe { (*default_vfs()).xDelete.unwrap()(vfs, name, sync_dir) };
    if rc == ffi::SQLITE_OK && sync_dir != 0 {
        // SAFETY: SQLite passes a NUL-terminated path.
        synced_path(unsafe { path_of(name) }.parent().unwrap());
    }
    rc
}

/// # Safety
/// `name` must be a NUL-terminated string.
unsafe fn path_of(name: *const c_char) -> PathBuf {
    // SAFETY: the caller's contract.
    PathBuf::from(unsafe { CStr::from_ptr(name) }.to_str().unwrap())
}

/// [`synced`], by path. Opens no handle: closing one would drop SQLite's locks.
fn synced_path(path: &Path) {
    let ino = fs::metadata(path).unwrap().ino();
    disks().iter_mut().for_each(|d| d.synced(ino));
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::seglog::sync_file;

    fn temp_dir(tag: &str) -> PathBuf {
        let name = format!("nanobpmn-powerloss-{tag}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn last(images: &[Image], loss: Loss) -> BTreeMap<&str, &[u8]> {
        let image = images.iter().rfind(|i| i.loss == loss).unwrap();
        let files = image.files.iter();
        files.map(|(n, b)| (n.as_str(), b.as_slice())).collect()
    }

    /// The model itself: contents need the file's sync, names the directory's.
    #[test]
    fn only_synced_writes_survive() {
        let dir = temp_dir("files");
        let recorder = Recorder::start(&dir);
        let mut file = File::create(dir.join("a.tmp")).unwrap();
        file.write_all(b"one").unwrap();
        let images = recorder.take_images();
        assert_eq!(last(&images, Loss::Everything), BTreeMap::new());
        assert_eq!(last(&images, Loss::Contents), [("a.tmp", &b""[..])].into());

        sync_file(&file).unwrap();
        file.write_all(b"two").unwrap();
        fs::rename(dir.join("a.tmp"), dir.join("a")).unwrap();
        let images = recorder.take_images();
        assert_eq!(last(&images, Loss::Everything), BTreeMap::new());
        assert_eq!(last(&images, Loss::Contents), [("a", &b"one"[..])].into());

        crate::seglog::fsync_dir(&dir).unwrap();
        fs::remove_file(dir.join("a")).unwrap();
        let images = recorder.take_images();
        assert_eq!(last(&images, Loss::Everything), [("a", &b"one"[..])].into());
        assert_eq!(last(&images, Loss::Contents), BTreeMap::new());
        drop(recorder);
        fs::remove_dir_all(&dir).unwrap();
    }

    /// One directory change may survive without the others, but a rename never
    /// survives by half.
    #[test]
    fn unrelated_names_survive_alone_and_renames_whole() {
        let dir = temp_dir("names");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("log"), b"old").unwrap();
        fs::write(dir.join("gone"), b"").unwrap();
        let recorder = Recorder::start(&dir);
        fs::rename(dir.join("log"), dir.join("log.0")).unwrap();
        fs::write(dir.join("log"), b"").unwrap();
        fs::remove_file(dir.join("gone")).unwrap();
        let images = recorder.take_images();
        let names: Vec<Vec<&str>> = images
            .iter()
            .filter(|i| i.loss == Loss::AllButOneName)
            .map(|i| i.files.keys().map(String::as_str).collect())
            .collect();
        assert_eq!(
            names,
            [
                vec!["gone", "log", "log.0"],
                vec!["gone", "log.0"],
                vec!["log"]
            ]
        );
        for image in &images {
            assert!(image.files.values().any(|b| b.as_slice() == b"old"));
        }
        drop(recorder);
        fs::remove_dir_all(&dir).unwrap();
    }

    /// The SQLite half: a commit at `synchronous=NORMAL` is lost, one at FULL
    /// is kept.
    #[test]
    fn a_normal_commit_is_lost_and_a_full_one_kept() {
        let dir = temp_dir("sqlite");
        let recorder = Recorder::start(&dir);
        let db = rusqlite::Connection::open(store_uri(&dir.join("db.sqlite"))).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE t (x)")
            .unwrap();
        let survivors = |sync: &str| -> i64 {
            db.execute_batch(&format!(
                "PRAGMA synchronous={sync}; INSERT INTO t VALUES (1)"
            ))
            .unwrap();
            let images = recorder.take_images();
            let lost = images.iter().rfind(|i| i.loss == Loss::Everything).unwrap();
            let after = dir.with_extension("after");
            lost.restore(&after);
            let db = rusqlite::Connection::open(after.join("db.sqlite")).unwrap();
            let count = db.query_row("SELECT count(*) FROM t", [], |r| r.get(0));
            drop(db);
            fs::remove_dir_all(&after).unwrap();
            count.unwrap()
        };
        assert_eq!(survivors("FULL"), 1);
        assert_eq!(survivors("NORMAL"), 1);
        assert_eq!(survivors("FULL"), 3);
        drop(db);
        drop(recorder);
        fs::remove_dir_all(&dir).unwrap();
    }
}
