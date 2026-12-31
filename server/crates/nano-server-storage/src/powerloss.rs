//! A model of the disk that forgets unsynced writes, for power-loss tests
//! (#4563).
//!
//! A process kill keeps everything the process wrote. A power loss keeps only
//! what was synced: a file's bytes as of its last fsync, a directory's entries
//! as of the directory's last fsync. A [`Recorder`] watches one directory tree
//! and tracks exactly that, from two sources: our own barriers
//! ([`crate::durable_fs::sync_file`]) and SQLite's, through a VFS that forwards
//! to the default one ([`store_uri`] for one store,
//! [`Recorder::start_with_stores`] for all of them). A rename must stay within
//! one directory: one across directories is seen as an unrelated creation and
//! removal.
//!
//! Around every barrier, and at each [`step`], it captures the disks a power
//! loss at that moment could leave ([`Loss`]). A test boots each of them.
//!
//! A barrier the recorder does not see makes its model lose MORE than a real
//! disk would, so a missing hook shows up as a failing test, never as a
//! falsely passing one. [`Recorder::ignore_syncs`] uses that to prove that a
//! test needs a barrier: it must fail without it.
//!
//! The reverse, a sync the model assumes and SQLite does not make, could hide a
//! defect: `sqlite_makes_the_syncs_the_model_records` compares the model with
//! the syncs the bundled SQLite really makes.
//!
//! A process kill is the simpler case: it loses nothing that was written, so
//! what it can leave differs by whole commits. [`Recorder::record_kills`]
//! captures the files after each of them instead ([`Loss::Nothing`]).
//!
//! # What the model assumes
//!
//! - SQLite's default VFS is its Unix one, built without
//!   `SQLITE_DISABLE_DIRSYNC`. The first sync of a WAL or rollback journal that
//!   it opened to create also syncs the directory, and so does a deletion that
//!   asks for it.
//! - A rename is atomic: a power loss leaves the old name or the new one.
//! - The filesystem and the disk honour a sync of a file and of a directory:
//!   once it returns, those contents or entries survive.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test-only module: clippy.toml allow-unwrap-in-tests covers only cfg(test) modules, \
not one the test-hooks feature also compiles"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::fs::{self, File};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use rusqlite::ffi;

/// What a power loss, or a process kill, takes with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loss {
    /// Nothing that was written: a process kill ([`Recorder::record_kills`]).
    Nothing,
    /// Every unsynced write: file contents, creations, renames and removals.
    Everything,
    /// Unsynced file contents only: the filesystem had already committed the
    /// creations, renames and removals on its own.
    Contents,
    /// Every unsynced write but one creation, rename or removal of a name: a
    /// filesystem may commit unrelated directory changes in any order. A
    /// recursive removal is one such change per name, so it can be half done.
    AllButOneName,
}

/// The files a power loss leaves behind.
#[derive(Clone)]
pub struct Image {
    pub loss: Loss,
    /// The last [`step`] reached, if any.
    pub after: Option<String>,
    /// By path below the watched directory, `/`-separated.
    pub files: BTreeMap<String, Arc<Vec<u8>>>,
    /// The directories below the watched one, parents first.
    pub dirs: BTreeSet<String>,
}

impl Image {
    /// Writes the image as directory `dir`, replacing what is there.
    pub fn restore(&self, dir: &Path) {
        let _ = fs::remove_dir_all(dir);
        fs::create_dir_all(dir).unwrap();
        for name in &self.dirs {
            fs::create_dir(dir.join(name)).unwrap();
        }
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

/// What a directory entry names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Node {
    ino: u64,
    dir: bool,
}

type Entries = BTreeMap<String, Node>;

/// The entries of every directory, by its inode.
type Tree = BTreeMap<u64, Entries>;

struct Disk {
    root: PathBuf,
    root_ino: u64,
    /// The entries of each directory as of its last sync. One never synced has
    /// none.
    synced: Tree,
    /// Keeps the inode number of each synced directory from being reused.
    dir_handles: BTreeMap<u64, File>,
    contents: BTreeMap<u64, Synced>,
    after: Option<String>,
    images: Vec<Image>,
    /// The completed syncs: the inode, and its path below `root`.
    syncs: Vec<(u64, PathBuf)>,
    /// Whether syncing the directory fails.
    broken: bool,
    /// Whether the syncs of the SQLite files below the root are also made.
    real_syncs: bool,
    /// The paths below the root whose syncs are not recorded.
    ignored: Option<fn(&str) -> bool>,
    /// Whether the images are those of a process kill, not of a power loss.
    kills: bool,
}

impl Disk {
    /// The current entries of every directory, and the path of every inode.
    /// SQLite rebuilds its shared-memory index after a crash and never syncs
    /// it, so it is not part of the disk.
    fn listing(&self) -> (Tree, BTreeMap<u64, PathBuf>) {
        let mut tree = Tree::new();
        let mut paths = BTreeMap::from([(self.root_ino, self.root.clone())]);
        let mut pending = vec![(self.root_ino, self.root.clone())];
        while let Some((dir_ino, dir)) = pending.pop() {
            let mut entries = Entries::new();
            // Something removed since it was listed is simply not there.
            for e in fs::read_dir(&dir).into_iter().flatten().flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let Ok(meta) = e.metadata() else { continue };
                if name.ends_with("-shm") || !(meta.is_file() || meta.is_dir()) {
                    continue;
                }
                let (ino, dir) = (meta.ino(), meta.is_dir());
                paths.insert(ino, e.path());
                if dir {
                    pending.push((ino, e.path()));
                }
                entries.insert(name, Node { ino, dir });
            }
            tree.insert(dir_ino, entries);
        }
        (tree, paths)
    }

    fn sync_contents(&mut self, path: &Path, ino: u64) {
        self.contents.entry(ino).or_insert_with(|| Synced {
            handle: File::open(path).unwrap(),
            bytes: Arc::default(),
        });
        let synced = self.contents.get_mut(&ino).unwrap();
        let mut bytes = vec![0; synced.handle.metadata().unwrap().len() as usize];
        synced.handle.read_exact_at(&mut bytes, 0).unwrap();
        synced.bytes = Arc::new(bytes);
    }

    /// Makes `path`, of inode `ino`, durable as it is now.
    fn sync_node(&mut self, tree: &Tree, path: &Path, ino: u64) {
        if let Some(entries) = tree.get(&ino) {
            let handles = &mut self.dir_handles;
            handles
                .entry(ino)
                .or_insert_with(|| File::open(path).unwrap());
            self.synced.insert(ino, entries.clone());
        } else {
            self.sync_contents(path, ino);
        }
    }

    /// Records a completed sync of inode `ino`, if it is on this disk.
    fn synced(&mut self, ino: u64) {
        if self.kills {
            // A kill keeps what was not synced, and only a commit adds to it.
            return;
        }
        let (tree, paths) = self.listing();
        if let Some(path) = paths.get(&ino) {
            let below = path.strip_prefix(&self.root).unwrap();
            if self.ignored.is_some_and(|f| f(&below.to_string_lossy())) {
                return;
            }
            self.syncs.push((ino, below.to_owned()));
            self.capture();
            self.sync_node(&tree, path, ino);
            self.capture();
        }
    }

    /// Captures the disk each [`Loss`] would leave now, unless it was already
    /// captured.
    fn capture(&mut self) {
        let (current, paths) = self.listing();
        if self.kills {
            // A kill loses what a power loss does once everything is synced.
            for (ino, path) in paths.iter().filter(|(ino, _)| !current.contains_key(ino)) {
                self.sync_contents(path, *ino);
            }
            let image = self.image(Loss::Nothing, &current);
            self.keep(image);
            return;
        }
        let mut losses = vec![(Loss::Everything, self.synced.clone())];
        let none = Entries::new();
        let inos: BTreeSet<u64> = self.synced.keys().chain(current.keys()).copied().collect();
        for dir in inos {
            let synced = self.synced.get(&dir).unwrap_or(&none);
            // A removed directory was emptied first.
            let current = current.get(&dir).unwrap_or(&none);
            for entries in one_name_kept(synced, current) {
                let mut tree = self.synced.clone();
                tree.insert(dir, entries);
                losses.push((Loss::AllButOneName, tree));
            }
        }
        losses.push((Loss::Contents, current));
        for (loss, tree) in losses {
            let image = self.image(loss, &tree);
            self.keep(image);
        }
    }

    /// Adds `image`, unless it was already captured.
    fn keep(&mut self, image: Image) {
        let known = |i: &Image| {
            i.loss == image.loss
                && i.after == image.after
                && i.files == image.files
                && i.dirs == image.dirs
        };
        if !self.images.iter().any(known) {
            self.images.push(image);
        }
    }

    /// The files reachable from the root of `tree`, with their synced contents.
    fn image(&self, loss: Loss, tree: &Tree) -> Image {
        let mut files = BTreeMap::new();
        let mut dirs = BTreeSet::new();
        let mut pending = vec![(self.root_ino, String::new())];
        while let Some((ino, prefix)) = pending.pop() {
            for (name, node) in tree.get(&ino).into_iter().flatten() {
                let path = format!("{prefix}{name}");
                if node.dir {
                    pending.push((node.ino, format!("{path}/")));
                    dirs.insert(path);
                } else {
                    let bytes = self.contents.get(&node.ino).map(|s| Arc::clone(&s.bytes));
                    files.insert(path, bytes.unwrap_or_default());
                }
            }
        }
        Image {
            loss,
            after: self.after.clone(),
            files,
            dirs,
        }
    }
}

/// `synced` with each single change that `current` made to it.
fn one_name_kept(synced: &Entries, current: &Entries) -> Vec<Entries> {
    let mut all = Vec::new();
    for (name, node) in current {
        if synced.get(name) != Some(node) {
            let mut entries = synced.clone();
            put(&mut entries, current, name, *node);
            all.push(entries);
        }
    }
    for (name, node) in synced {
        // A name whose file lives on under another one was renamed.
        if !current.contains_key(name) && !current.values().any(|n| n == node) {
            let mut entries = synced.clone();
            entries.remove(name);
            all.push(entries);
        }
    }
    all
}

/// Gives `name` to `node` in `entries`. A rename is atomic: the inode loses
/// the name it had, and a file that `name` belonged to has already moved on to
/// its own name in `current`, if it still has one.
fn put(entries: &mut Entries, current: &Entries, name: &str, node: Node) {
    entries.retain(|n, i| *i != node || current.get(n) == Some(&node));
    if let Some(displaced) = entries.insert(name.to_owned(), node)
        && let Some((moved, _)) = current.iter().find(|(_, i)| **i == displaced)
    {
        entries.insert(moved.clone(), displaced);
    }
}

fn disks() -> MutexGuard<'static, Vec<Disk>> {
    static DISKS: Mutex<Vec<Disk>> = Mutex::new(Vec::new());
    DISKS.lock().unwrap_or_else(|e| e.into_inner())
}

/// Watches one directory tree until dropped.
pub struct Recorder {
    root: PathBuf,
}

impl Recorder {
    /// Starts watching `dir`, creating it if needed. What it already holds
    /// counts as synced.
    pub fn start(dir: &Path) -> Self {
        nanobpmn_read_model::dir_sync::watch(nanobpmn_read_model::dir_sync::Watch {
            before: check_sync,
            synced,
        });
        fs::create_dir_all(dir).unwrap();
        let root = dir.canonicalize().unwrap();
        let mut disk = Disk {
            root_ino: fs::metadata(&root).unwrap().ino(),
            root: root.clone(),
            synced: Tree::new(),
            dir_handles: BTreeMap::new(),
            contents: BTreeMap::new(),
            after: None,
            images: Vec::new(),
            syncs: Vec::new(),
            broken: false,
            real_syncs: false,
            ignored: None,
            kills: false,
        };
        let (tree, paths) = disk.listing();
        for (ino, path) in &paths {
            disk.sync_node(&tree, path, *ino);
        }
        disks().push(disk);
        Self { root }
    }

    /// [`Self::start`], recording the syncs of every SQLite file opened from now
    /// on, for code that opens its stores itself. The recording VFS stays the
    /// default one of this process, but leaves out real syncs only below the
    /// directory of an active recorder.
    pub fn start_with_stores(dir: &Path) -> Self {
        let vfs = register_vfs();
        // SAFETY: a registered VFS, which is never freed; registering it again
        // only makes it the default.
        assert_eq!(unsafe { ffi::sqlite3_vfs_register(vfs, 1) }, ffi::SQLITE_OK);
        Self::start(dir)
    }

    /// Records no sync of a path (below the directory, empty for itself) that
    /// `ignored` names, as if the code had left it out.
    pub fn ignore_syncs(&self, ignored: fn(&str) -> bool) {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        disk.ignored = Some(ignored);
    }

    /// From now on captures the disks a process kill could leave, not those of a
    /// power loss: one after each commit of each SQLite file in WAL mode, so a
    /// transaction over two attached files is also caught between the two.
    /// Needs [`Self::start_with_stores`] (or [`store_uri`]).
    pub fn record_kills(&self) {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        disk.images.clear();
        disk.kills = true;
        disk.capture();
    }

    /// Also makes every later sync of a SQLite file below the directory, for a
    /// test that compares them with the recorded ones.
    pub fn make_real_syncs(&self) {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        disk.real_syncs = true;
    }

    /// Makes every later sync of the directory fail, or succeed again.
    pub fn break_dir_syncs(&self, broken: bool) {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        disk.broken = broken;
    }

    /// Records that the code under test reached `name`.
    pub fn step(&self, name: &str) {
        step(&self.root, name);
    }

    /// The images captured since the last call, the one of this moment included.
    pub fn take_images(&self) -> Vec<Image> {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        disk.capture();
        disk.after = None;
        std::mem::take(&mut disk.images)
    }

    /// The syncs recorded since the last call, in order: the inode, and its
    /// path below the watched directory (empty for that directory itself).
    pub fn take_syncs(&self) -> Vec<(u64, PathBuf)> {
        let mut disks = disks();
        let disk = disks.iter_mut().find(|d| d.root == self.root).unwrap();
        std::mem::take(&mut disk.syncs)
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        disks().retain(|d| d.root != self.root);
    }
}

/// Fails when `file` is a watched directory whose syncs a test broke.
fn check_sync(file: &File) -> std::io::Result<()> {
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
fn synced(file: &File) {
    let mut disks = disks();
    if disks.is_empty() {
        return;
    }
    let ino = file.metadata().unwrap().ino();
    disks.iter_mut().for_each(|d| d.synced(ino));
}

/// Records that the code writing in the watched directory `dir` reached `name`.
pub fn step(dir: &Path, name: &str) {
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
pub fn store_uri(path: &Path) -> PathBuf {
    register_vfs();
    PathBuf::from(format!("file:{}?vfs=power-loss", path.display()))
}

type SyncFn = unsafe extern "C" fn(*mut ffi::sqlite3_file, c_int) -> c_int;

type WriteFn =
    unsafe extern "C" fn(*mut ffi::sqlite3_file, *const c_void, c_int, ffi::sqlite3_int64) -> c_int;

/// A file open through the VFS.
#[derive(Clone)]
struct OpenFile {
    /// The default VFS's own methods.
    sync: SyncFn,
    write: WriteFn,
    path: PathBuf,
    /// Whether the first sync also syncs the directory, as SQLite does for a
    /// journal or WAL it created.
    sync_dir: bool,
    /// A WAL whose last write was the header of a commit frame.
    committing: bool,
}

/// The files open through the VFS, by `sqlite3_file` address.
type OpenFiles = BTreeMap<usize, OpenFile>;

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

fn register_vfs() -> *mut ffi::sqlite3_vfs {
    static REGISTERED: OnceLock<usize> = OnceLock::new();
    let vfs = *REGISTERED.get_or_init(|| {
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
            vfs as usize
        }
    });
    vfs as *mut ffi::sqlite3_vfs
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
    // differs in `xSync` and a WAL's `xWrite` only and is leaked, so it
    // outlives the file.
    unsafe {
        let rc = (*default_vfs()).xOpen.unwrap()(vfs, name, file, flags, out_flags);
        if rc == ffi::SQLITE_OK && !name.is_null() {
            let mut methods = *(*file).pMethods;
            let sync = methods.xSync.replace(file_sync).unwrap();
            let write = methods.xWrite.unwrap();
            if flags & ffi::SQLITE_OPEN_WAL != 0 {
                methods.xWrite = Some(wal_write);
            }
            (*file).pMethods = Box::into_raw(Box::new(methods));
            let sync_dir = flags & ffi::SQLITE_OPEN_CREATE != 0
                && flags & (ffi::SQLITE_OPEN_MAIN_JOURNAL | ffi::SQLITE_OPEN_WAL) != 0;
            let open = OpenFile {
                sync,
                write,
                path: path_of(name),
                sync_dir,
                committing: false,
            };
            open_files().insert(file as usize, open);
        }
        rc
    }
}

/// The size of a WAL frame's header. Its second big-endian word is nonzero in
/// the last frame of a commit only.
const WAL_FRAME_HEADER: usize = 24;

/// Writes to a WAL, and captures a kill once a commit is whole: SQLite writes a
/// frame's header, then its page. A transaction so large that it spills the page
/// cache may rewrite its headers after that; no test here comes near it.
unsafe extern "C" fn wal_write(
    file: *mut ffi::sqlite3_file,
    data: *const c_void,
    len: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let open = open_files().get(&(file as usize)).cloned().unwrap();
    // SAFETY: SQLite's own arguments, forwarded to the default VFS.
    let rc = unsafe { (open.write)(file, data, len, offset) };
    if rc != ffi::SQLITE_OK {
        return rc;
    }
    // SAFETY: SQLite passes `len` readable bytes.
    let bytes = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), len as usize) };
    let committing = bytes.len() == WAL_FRAME_HEADER && bytes[4..8] != [0; 4];
    if let Some(open) = open_files().get_mut(&(file as usize)) {
        open.committing = committing;
    }
    if open.committing {
        committed(&open.path);
    }
    rc
}

/// Captures the disk that holds the WAL `path`, if it records kills.
fn committed(path: &Path) {
    let mut disks = disks();
    if !disks.iter().any(|d| d.kills) {
        return;
    }
    let Ok(dir) = path.parent().unwrap().canonicalize() else {
        return;
    };
    for disk in disks.iter_mut().filter(|d| d.kills) {
        if dir.starts_with(&disk.root) {
            disk.capture();
        }
    }
}

/// Records the sync. Below the directory of an active recorder it does not do
/// it: what survives a loss there is up to the model.
unsafe extern "C" fn file_sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    let open = open_files().get(&(file as usize)).cloned().unwrap();
    if needs_real_sync(&open.path) {
        // SAFETY: the default VFS's own sync, on the file it opened.
        let rc = unsafe { (open.sync)(file, flags) };
        if rc != ffi::SQLITE_OK {
            return rc;
        }
    }
    synced_path(&open.path);
    if open.sync_dir {
        synced_path(open.path.parent().unwrap());
        if let Some(open) = open_files().get_mut(&(file as usize)) {
            open.sync_dir = false;
        }
    }
    ffi::SQLITE_OK
}

/// Whether SQLite must really sync `path`: a power loss is modelled only below
/// the directory of an active [`Recorder`], every other file is on a real disk.
fn needs_real_sync(path: &Path) -> bool {
    let modelled = |d: &Disk| path.starts_with(&d.root) && !d.real_syncs;
    !disks().iter().any(modelled)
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
    let mut disks = disks();
    if disks.is_empty() {
        return;
    }
    // A file deleted while it is open has no name to survive under.
    let Ok(meta) = fs::metadata(path) else { return };
    let ino = meta.ino();
    disks.iter_mut().for_each(|d| d.synced(ino));
}

/// Observes the syncs this process really makes. SQLite calls `fsync` directly,
/// not through its table of replaceable system calls, so this test binary
/// defines the function itself and forwards to libc's.
#[cfg(test)]
mod native_syncs {
    use std::cell::RefCell;
    use std::ffi::{CStr, c_int};
    use std::fs::File;
    use std::mem::ManuallyDrop;
    use std::os::fd::FromRawFd;
    use std::os::unix::fs::MetadataExt;

    thread_local! {
        /// The inodes this thread synced, while [`observe`] runs.
        static SEEN: RefCell<Option<Vec<u64>>> = const { RefCell::new(None) };
    }

    /// Runs `f` and returns the inode of each sync this thread made in it.
    pub fn observe(f: impl FnOnce()) -> Vec<u64> {
        SEEN.set(Some(Vec::new()));
        f();
        SEEN.take().unwrap()
    }

    /// # Safety
    /// `name` must name a libc function of type `int (int fd)`.
    unsafe fn forward(name: &CStr, fd: c_int) -> c_int {
        // SAFETY: the caller's contract; `RTLD_NEXT` skips the definitions below.
        let rc = unsafe {
            let real = libc::dlsym(libc::RTLD_NEXT, name.as_ptr());
            assert!(!real.is_null(), "libc has no {name:?}");
            std::mem::transmute::<*mut libc::c_void, unsafe extern "C" fn(c_int) -> c_int>(real)(fd)
        };
        if rc == 0 {
            // A thread that is shutting down has no observer left.
            let _ = SEEN.try_with(|seen| {
                if let Some(seen) = seen.borrow_mut().as_mut() {
                    // SAFETY: the sync succeeded, so `fd` is open; it stays the
                    // caller's, as the `File` is never dropped.
                    let file = ManuallyDrop::new(unsafe { File::from_raw_fd(fd) });
                    seen.push(file.metadata().unwrap().ino());
                }
            });
        }
        rc
    }

    #[unsafe(no_mangle)]
    extern "C" fn fsync(fd: c_int) -> c_int {
        // SAFETY: the name and type of this function.
        unsafe { forward(c"fsync", fd) }
    }

    /// What SQLite calls when it is built with `HAVE_FDATASYNC`.
    #[cfg(not(target_vendor = "apple"))]
    #[unsafe(no_mangle)]
    extern "C" fn fdatasync(fd: c_int) -> c_int {
        // SAFETY: the name and type of this function.
        unsafe { forward(c"fdatasync", fd) }
    }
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

    /// A tree: each directory's names need that directory's own sync, and a
    /// recursive removal can be half done.
    #[test]
    fn every_directory_of_a_tree_needs_its_own_sync() {
        let dir = temp_dir("tree");
        let recorder = Recorder::start(&dir);
        let sub = dir.join("sub");
        fs::create_dir(&sub).unwrap();
        for name in ["a", "b"] {
            let file = File::create(sub.join(name)).unwrap();
            sync_file(&file).unwrap();
        }
        crate::seglog::fsync_dir(&dir).unwrap();
        let everything = |images: &[Image]| {
            let lost = images.iter().rfind(|i| i.loss == Loss::Everything);
            let lost = lost.unwrap().clone();
            let dirs: Vec<_> = lost.dirs.into_iter().collect();
            (dirs, lost.files.into_keys().collect::<Vec<_>>())
        };
        let names = |names: &[&str]| -> Vec<String> { names.iter().map(|n| (*n).into()).collect() };
        let images = recorder.take_images();
        assert_eq!(everything(&images), (names(&["sub"]), names(&[])));

        crate::seglog::fsync_dir(&sub).unwrap();
        fs::rename(&sub, dir.join("moved")).unwrap();
        crate::seglog::fsync_dir(&dir).unwrap();
        fs::remove_dir_all(dir.join("moved")).unwrap();
        let images = recorder.take_images();
        let both = names(&["moved/a", "moved/b"]);
        assert_eq!(everything(&images), (names(&["moved"]), both));
        let half = |i: &Image| i.files.len() == 1 && i.files.contains_key("moved/b");
        assert!(images.iter().any(half), "a removal cut short");
        let after = dir.with_extension("after");
        images.iter().find(|i| half(i)).unwrap().restore(&after);
        assert!(after.join("moved/b").is_file());
        drop(recorder);
        fs::remove_dir_all(&after).unwrap();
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

    /// A kill keeps every commit, synced or not, and can fall between the two
    /// files of one transaction.
    #[test]
    fn a_kill_is_captured_after_every_commit_of_every_file() {
        let dir = temp_dir("kills");
        let recorder = Recorder::start(&dir);
        let db = rusqlite::Connection::open(store_uri(&dir.join("a"))).unwrap();
        db.execute("ATTACH ?1 AS b", [store_uri(&dir.join("b")).to_str()])
            .unwrap();
        db.execute_batch(
            "PRAGMA main.journal_mode=WAL; PRAGMA b.journal_mode=WAL; \
             PRAGMA main.synchronous=OFF; PRAGMA b.synchronous=OFF; \
             CREATE TABLE main.t (x); CREATE TABLE b.u (x);",
        )
        .unwrap();
        recorder.record_kills();
        db.execute_batch(
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); \
             BEGIN; INSERT INTO t VALUES (3); INSERT INTO u VALUES (1); COMMIT;",
        )
        .unwrap();
        let after = dir.with_extension("after");
        let rows: Vec<(i64, i64)> = recorder
            .take_images()
            .iter()
            .map(|image| {
                assert_eq!(image.loss, Loss::Nothing);
                image.restore(&after);
                let count = |file: &str, table: &str| {
                    let db = rusqlite::Connection::open(after.join(file)).unwrap();
                    db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                        .unwrap()
                };
                (count("a", "t"), count("b", "u"))
            })
            .collect();
        assert_eq!(rows, [(0, 0), (1, 0), (2, 0), (3, 0), (3, 1)]);
        drop(db);
        drop(recorder);
        fs::remove_dir_all(&after).unwrap();
        fs::remove_dir_all(&dir).unwrap();
    }

    /// The model infers SQLite's directory syncs from open flags. Here they are
    /// compared with the ones it makes, in order: creating a WAL or a rollback
    /// journal, reusing it, and deleting it.
    #[test]
    fn sqlite_makes_the_syncs_the_model_records() {
        // SAFETY: a NUL-terminated option name.
        let disabled = unsafe { ffi::sqlite3_compileoption_used(c"DISABLE_DIRSYNC".as_ptr()) };
        assert_eq!(disabled, 0, "SQLite is built with SQLITE_DISABLE_DIRSYNC");

        let dir = temp_dir("native");
        let recorder = Recorder::start(&dir);
        recorder.make_real_syncs();
        let db = rusqlite::Connection::open(store_uri(&dir.join("db"))).unwrap();
        let check = |sql: &str, expected: &[&str]| {
            let native = native_syncs::observe(|| db.execute_batch(sql).unwrap());
            let (inodes, names): (Vec<u64>, Vec<PathBuf>) =
                recorder.take_syncs().into_iter().unzip();
            assert_eq!(
                native, inodes,
                "SQLite's syncs, the model's ({names:?}): {sql}"
            );
            let expected: Vec<PathBuf> = expected.iter().map(PathBuf::from).collect();
            assert_eq!(names, expected, "{sql}");
        };
        // The empty name is the directory.
        check(
            "PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; CREATE TABLE t (x)",
            &["db-journal", "", "db-journal", "db"],
        );
        check(
            "PRAGMA synchronous=EXTRA; INSERT INTO t VALUES (1)",
            &["db-journal", "", "db-journal", "db", ""],
        );
        // The switch itself is a write to the database header.
        check(
            "PRAGMA synchronous=FULL; PRAGMA journal_mode=WAL",
            &["db-journal", "", "db-journal", "db"],
        );
        check("INSERT INTO t VALUES (2)", &["db-wal", "", "db-wal"]);
        check("INSERT INTO t VALUES (3)", &["db-wal"]);
        drop(db);
        drop(recorder);
        fs::remove_dir_all(&dir).unwrap();
    }

    /// The recording VFS is the default of the whole process, so a store that
    /// no recorder watches must still reach the disk through it (#4960).
    #[test]
    fn only_a_store_below_an_active_recorder_skips_its_real_syncs() {
        let dir = temp_dir("scope");
        // A sibling whose name starts like the watched directory's.
        let other = temp_dir("scope").with_extension("other");
        let _ = fs::remove_dir_all(&other);
        fs::create_dir_all(&other).unwrap();
        let recorder = Recorder::start_with_stores(&dir);
        let open = |dir: &Path| {
            let db = rusqlite::Connection::open(dir.join("db")).unwrap();
            db.execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE t (x)",
            )
            .unwrap();
            db
        };
        let (inside, outside) = (open(&dir), open(&other));
        recorder.take_syncs();
        let insert = |db: &rusqlite::Connection| {
            native_syncs::observe(|| db.execute_batch("INSERT INTO t VALUES (1)").unwrap())
        };
        let wal = |dir: &Path| fs::metadata(dir.join("db-wal")).unwrap().ino();

        assert_eq!(insert(&outside), [wal(&other)], "outside the directory");
        assert!(
            recorder.take_syncs().is_empty(),
            "syncs of another directory"
        );

        assert!(insert(&inside).is_empty(), "a recorded store");
        let recorded = [(wal(&dir), PathBuf::from("db-wal"))];
        assert_eq!(recorder.take_syncs(), recorded);

        drop(recorder);
        // SQLite still owes the directory sync of the WAL it created.
        let owed = [wal(&dir), fs::metadata(&dir).unwrap().ino()];
        assert_eq!(insert(&inside), owed, "after the recorder");
        drop((inside, outside));
        fs::remove_dir_all(&dir).unwrap();
        fs::remove_dir_all(&other).unwrap();
    }
}
