//! The change log of the `local` document store for a standby (ADR 0074
//! section 3, issue #4454), and the standby's side that applies it.
//!
//! Document writes are file operations, not journal events. While a standby
//! is held, the store records every change here, under its own exclusive
//! lock, in the order made: a document stored, or removed (by a request or
//! by the expiry sweep). Each change gets a number and the journal head at
//! that moment, and keeps the content alive through a hard link, so a
//! document that is replaced or deleted meanwhile can still be sent. The log
//! ends with the hold (`crate::standby`), whose byte budget covers it.
//!
//! The base copy links the documents one by one, then replays the changes
//! up to the base position onto the links ([`DocumentTail::replay_onto`]), so
//! the copy holds exactly the documents at that position while uploads go on.
//!
//! Only this process's changes are recorded: a standby source is a single
//! node, and must be the only writer of its document directory.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use nano_server_storage::standby_tail::{DocumentChange, DocumentPut};
use nanobpmn_document_store::{StoredMetadata, content_hash, validate_document_id};

/// Held directories sit in the store directory (hard links need the same
/// file system). The leading `.` keeps them out of the document id namespace.
const HELD_PREFIX: &str = ".standby-tail-";
/// Locked while the directory is in use; a sweep removes one that is not.
const OWNER_NAME: &str = "owner.lock";
/// What a change weighs besides its content and metadata.
const CHANGE_OVERHEAD: u64 = 256;

/// The source's journal head.
pub(crate) type Position = Arc<dyn Fn() -> u64 + Send + Sync>;

/// A private directory in the store, removed when dropped.
pub(crate) struct HeldDir {
    path: PathBuf,
    owner: Option<File>,
}

impl HeldDir {
    /// The caller holds the store's exclusive lock.
    pub(crate) fn create(store: &Path) -> io::Result<Self> {
        let path = store.join(format!("{HELD_PREFIX}{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path)?;
        let mut held = Self { path, owner: None };
        let owner = File::create(held.path.join(OWNER_NAME))?;
        owner.lock()?;
        held.owner = Some(owner);
        fs::create_dir(held.files())?;
        Ok(held)
    }

    /// Where the held files are.
    pub(crate) fn files(&self) -> PathBuf {
        self.path.join("files")
    }
}

impl Drop for HeldDir {
    fn drop(&mut self) {
        drop(self.owner.take());
        if let Err(e) = fs::remove_dir_all(&self.path) {
            tracing::warn!(error = %e, "document store: could not remove a standby's held files; the next sweep retries");
        }
    }
}

/// Whether `path` in a store directory is a [`HeldDir`].
pub(crate) fn is_held_dir(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.starts_with(HELD_PREFIX))
}

/// Removes the held directory `path` if no process uses it any more (its
/// owner ended). The caller holds the store's exclusive lock.
pub(crate) fn remove_stale(path: &Path) -> bool {
    let unused = match OpenOptions::new().write(true).open(path.join(OWNER_NAME)) {
        Ok(owner) => owner.try_lock().is_ok(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    };
    unused && fs::remove_dir_all(path).is_ok()
}

/// A hard link, or a copy where the file system has none. Either fails with
/// `AlreadyExists` when `to` exists.
pub(crate) fn link_or_copy(from: &Path, to: &Path) -> io::Result<()> {
    fs::hard_link(from, to).or_else(|_| copy_new(from, to))
}

/// Copies into a file it creates. `fs::copy` would truncate an existing `to`,
/// and so destroy the content of every other link to it, `from` included.
pub(crate) fn copy_new(from: &Path, to: &Path) -> io::Result<()> {
    let mut source = File::open(from)?;
    let mut target = OpenOptions::new().write(true).create_new(true).open(to)?;
    io::copy(&mut source, &mut target)?;
    target.set_permissions(source.metadata()?.permissions())
}

/// The held content of one change. The file goes with its last user, so a
/// replay can go on after the log dropped the change, or ended.
struct Content {
    path: PathBuf,
    /// Keeps the directory while the file is used.
    _dir: Arc<HeldDir>,
}

impl Drop for Content {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// A recorded change with the content it stored.
#[derive(Clone)]
struct Held {
    change: DocumentChange,
    content: Option<Arc<Content>>,
}

struct Active {
    held: Arc<HeldDir>,
    position: Position,
    /// Changes up to this one are acknowledged, and gone.
    floor: u64,
    changes: VecDeque<Held>,
    bytes: u64,
    /// A change could not be held: the log has a gap and must be given up.
    broken: bool,
}

impl Active {
    /// Whether every change after `seq` is held.
    fn holds_after(&self, seq: u64) -> bool {
        !self.broken && self.floor <= seq
    }
}

/// Frees a log off this thread: a client's write may be what ended it.
fn free(active: Option<Active>) {
    if let Some(active) = active {
        std::thread::spawn(move || drop(active));
    }
}

struct Inner {
    /// The newest change's number. It starts at random, so a number from
    /// another process's log (a source restarted since) is never mistaken
    /// for one of this log ([`DocumentTail::covers`]).
    head: u64,
    active: Option<Active>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            head: uuid::Uuid::new_v4().as_u64_pair().1 >> 2,
            active: None,
        }
    }
}

impl Inner {
    /// The running log, when it holds every change after `seq`.
    fn covering(&self, seq: u64) -> Option<&Active> {
        self.active
            .as_ref()
            .filter(|a| a.holds_after(seq) && seq <= self.head)
    }
}

fn weight(c: &DocumentChange) -> u64 {
    let put = c
        .put
        .as_ref()
        .map_or(0, |p| p.bytes.saturating_add(p.meta.len() as u64));
    put.saturating_add(CHANGE_OVERHEAD)
}

fn content_name(seq: u64) -> String {
    format!("{seq}.bin")
}

/// The change log. Idle (and free) unless a standby is held.
#[derive(Default)]
pub(crate) struct DocumentTail(Mutex<Inner>);

impl DocumentTail {
    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Starts recording unless it already does; returns the newest change's
    /// number. A new log starts at a number of its own: changes made since the
    /// last one ended were not recorded, so no number from before may pass
    /// [`Self::covers`]. The caller holds the store's exclusive lock.
    pub(crate) fn start(&self, store: &Path, position: Position) -> io::Result<u64> {
        let mut inner = self.inner();
        if inner.active.as_ref().is_none_or(|a| a.broken) {
            let held = Arc::new(HeldDir::create(store)?);
            inner.head = inner.head.saturating_add(1);
            let started = Active {
                held,
                position,
                floor: inner.head,
                changes: VecDeque::new(),
                bytes: 0,
                broken: false,
            };
            free(inner.active.replace(started));
        }
        Ok(inner.head)
    }

    /// Stops recording and frees what is held.
    pub(crate) fn end(&self) {
        free(self.inner().active.take());
    }

    /// Records a change made under the store's exclusive lock; `content` is
    /// the stored document's file. Returns whether anything was recorded (the
    /// hold's budget must then be checked). A failure never fails the write:
    /// it breaks the log, and the standby must take a new base copy.
    pub(crate) fn record(&self, id: &str, stored: Option<(&[u8], &Path)>) -> bool {
        let mut inner = self.inner();
        let seq = inner.head.saturating_add(1);
        let Some(active) = inner.active.as_mut() else {
            return false;
        };
        let stored = stored.map(|(meta, bin)| {
            let content = Content {
                path: active.held.files().join(content_name(seq)),
                _dir: Arc::clone(&active.held),
            };
            link_or_copy(bin, &content.path)?;
            let put = DocumentPut {
                meta: String::from_utf8(meta.to_vec()).map_err(io::Error::other)?,
                bytes: fs::metadata(&content.path)?.len(),
            };
            Ok::<_, io::Error>((put, Arc::new(content)))
        });
        match stored.transpose() {
            Ok(stored) => {
                let (put, content) = stored.unzip();
                let change = DocumentChange {
                    seq,
                    at: (active.position)(),
                    id: id.to_string(),
                    put,
                };
                active.bytes = active.bytes.saturating_add(weight(&change));
                active.changes.push_back(Held { change, content });
            }
            Err(e) => {
                tracing::warn!(id, error = %e, "document store: could not hold a change for the standby; it must take a new base copy");
                active.broken = true;
            }
        }
        inner.head = seq;
        true
    }

    /// The newest change's number.
    pub(crate) fn head(&self) -> u64 {
        self.inner().head
    }

    /// The bytes held for the standby; more than any budget once broken.
    pub(crate) fn held_bytes(&self) -> u64 {
        self.inner()
            .active
            .as_ref()
            .map_or(0, |a| if a.broken { u64::MAX } else { a.bytes })
    }

    /// Whether every change after `seq` is still held.
    pub(crate) fn covers(&self, seq: u64) -> bool {
        self.inner().covering(seq).is_some()
    }

    /// Frees every change up to `seq`, which the standby holds durably.
    /// Returns whether every later one is held; if not, nothing is freed. The
    /// check and the release are one step.
    #[must_use]
    pub(crate) fn acknowledge(&self, seq: u64) -> bool {
        // Freed after the lock is released.
        let mut freed = Vec::new();
        let mut inner = self.inner();
        if inner.covering(seq).is_none() {
            return false;
        }
        let Some(active) = inner.active.as_mut() else {
            return false;
        };
        active.floor = seq;
        while active.changes.front().is_some_and(|h| h.change.seq <= seq) {
            if let Some(h) = active.changes.pop_front() {
                active.bytes = active.bytes.saturating_sub(weight(&h.change));
                freed.push(h);
            }
        }
        drop(inner);
        drop(freed);
        true
    }

    /// The newest change's number and up to `limit` changes after `seq`;
    /// `None` when they are not all held. The check and the read are one
    /// step: a change freed in between would be missing without a sign.
    pub(crate) fn changes_after(
        &self,
        seq: u64,
        limit: usize,
    ) -> Option<(u64, Vec<DocumentChange>)> {
        let inner = self.inner();
        let active = inner.covering(seq)?;
        let from = active.changes.partition_point(|h| h.change.seq <= seq);
        Some((
            inner.head,
            active
                .changes
                .iter()
                .skip(from)
                .take(limit)
                .map(|h| h.change.clone())
                .collect(),
        ))
    }

    /// Opens the content of the stored document of change `seq`.
    pub(crate) fn open_content(&self, seq: u64) -> io::Result<File> {
        let content = {
            let inner = self.inner();
            inner.active.as_ref().and_then(|a| {
                let i = a.changes.binary_search_by_key(&seq, |h| h.change.seq);
                i.ok().and_then(|i| a.changes.get(i)?.content.clone())
            })
        };
        File::open(&content.ok_or(io::ErrorKind::NotFound)?.path)
    }

    /// The changes after `from` made at or below journal position `upto`, with
    /// their content kept, to replay without this log's lock: a client's write
    /// waits for that lock while it holds the store's.
    pub(crate) fn snapshot(&self, from: u64, upto: u64) -> io::Result<Replay> {
        let inner = self.inner();
        let active = inner.covering(from).ok_or_else(|| {
            io::Error::other("the document change log ended during the copy; retry the copy")
        })?;
        let first = active.changes.partition_point(|h| h.change.seq <= from);
        Ok(Replay {
            from,
            changes: active
                .changes
                .iter()
                .skip(first)
                .take_while(|h| h.change.at <= upto)
                .cloned()
                .collect(),
        })
    }

    /// Replays the changes of [`Self::snapshot`] onto the linked documents in
    /// `dir`, and returns the last one's number.
    pub(crate) fn replay_onto(&self, dir: &Path, from: u64, upto: u64) -> io::Result<u64> {
        self.snapshot(from, upto)?.onto(dir)
    }
}

/// Changes taken from the log ([`DocumentTail::snapshot`]).
pub(crate) struct Replay {
    from: u64,
    changes: Vec<Held>,
}

impl Replay {
    /// Replays the changes onto the linked documents in `dir`, and returns the
    /// last one's number. The links may already hold some of them: replaying
    /// is idempotent, and ends at the same documents.
    pub(crate) fn onto(&self, dir: &Path) -> io::Result<u64> {
        let mut last = self.from;
        for Held { change, content } in &self.changes {
            let (bin, json) = document_files(dir, &change.id);
            remove_if_present(&json)?;
            remove_if_present(&bin)?;
            if let (Some(put), Some(content)) = (&change.put, content) {
                link_or_copy(&content.path, &bin)?;
                fs::write(&json, &put.meta)?;
            }
            last = change.seq;
        }
        Ok(last)
    }
}

/// The content and metadata files of document `id` in a store directory: the
/// one definition of the store's file layout.
pub(crate) fn document_files(dir: &Path, id: &str) -> (PathBuf, PathBuf) {
    (
        dir.join(format!("{id}.bin")),
        dir.join(format!("{id}.json")),
    )
}

/// The id of the document whose metadata file `path` is.
pub(crate) fn metadata_id(path: &Path) -> Option<&str> {
    let is_metadata = path.extension().and_then(|e| e.to_str()) == Some("json");
    let id = path.file_stem()?.to_str()?;
    (is_metadata && validate_document_id(id).is_ok()).then_some(id)
}

/// The ids of every document in a store directory, sorted.
fn document_ids(dir: &Path) -> io::Result<Vec<String>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        ids.extend(metadata_id(&entry?.path()).map(str::to_string));
    }
    ids.sort();
    Ok(ids)
}

/// `None` when there is no such file.
fn if_present<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        other => other.map(Some),
    }
}

/// One digest over every document in a store directory: its id, its metadata
/// (which names the content hash) and its content's size. The source and the
/// standby compare it at the fence (ADR 0074 section 2, #4548). It reads no
/// content, since writes are paused meanwhile; [`check_contents`] does, before.
/// The caller excludes changes.
pub(crate) fn inventory(dir: &Path) -> io::Result<String> {
    use std::fmt::Write as _;
    let mut all = String::new();
    for id in document_ids(dir)? {
        let (bin, json) = document_files(dir, &id);
        // Neither alone is a document.
        if let (Some(meta), Some(content)) =
            (if_present(fs::read(json))?, if_present(fs::metadata(bin))?)
        {
            let _ = writeln!(all, "{id} {} {}", content_hash(&meta), content.len());
        }
    }
    Ok(content_hash(all.as_bytes()))
}

/// Checks the content of every document in the store directory `dir` against
/// its content hash, for a store no one applies to meanwhile.
pub(crate) fn check_contents(dir: &Path) -> io::Result<()> {
    check_contents_with(dir, &|p: &Path| fs::read(p))
}

/// [`check_contents`] reading content through `read_content`, so a test can
/// interleave a change with the check.
pub(crate) fn check_contents_with(
    dir: &Path,
    read_content: &dyn Fn(&Path) -> io::Result<Vec<u8>>,
) -> io::Result<()> {
    recheck_contents(dir, &suspect_contents_with(dir, read_content)?)
}

/// The ids of the documents in the standby's directory `dir` whose content
/// looks damaged. [`apply`] may run meanwhile, so a read can race with a
/// change: [`recheck_contents`] decides, where nothing applies.
pub(crate) fn suspect_contents(dir: &Path) -> io::Result<Vec<String>> {
    suspect_contents_with(dir, &|p: &Path| fs::read(p))
}

fn suspect_contents_with(
    dir: &Path,
    read_content: &dyn Fn(&Path) -> io::Result<Vec<u8>>,
) -> io::Result<Vec<String>> {
    let mut suspects = Vec::new();
    for id in document_ids(dir)? {
        let (bin, json) = document_files(dir, &id);
        let Some(meta) = if_present(fs::read(&json))? else {
            continue;
        };
        if intact(&meta, if_present(read_content(&bin))?) {
            continue;
        }
        // `apply` removes the metadata before it touches the content, but a
        // replayed change writes the same metadata again: the document looks
        // damaged only if its content still fails once the metadata is back.
        if if_present(fs::read(&json))?.as_ref() == Some(&meta)
            && !intact(&meta, if_present(read_content(&bin))?)
        {
            suspects.push(id);
        }
    }
    Ok(suspects)
}

/// Fails if one of the documents `ids` in `dir` that still has metadata does
/// not match its content hash. The caller excludes changes.
pub(crate) fn recheck_contents(dir: &Path, ids: &[String]) -> io::Result<()> {
    for id in ids {
        let (bin, json) = document_files(dir, id);
        let Some(meta) = if_present(fs::read(&json))? else {
            continue;
        };
        if !intact(&meta, if_present(fs::read(&bin))?) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("document {id} does not match its content hash"),
            ));
        }
    }
    Ok(())
}

/// Whether `content` is what the metadata `meta` names.
fn intact(meta: &[u8], content: Option<Vec<u8>>) -> bool {
    serde_json::from_slice::<StoredMetadata>(meta).is_ok_and(|m| {
        content.is_some_and(|c| c.len() as i64 == m.size && content_hash(&c) == m.content_hash)
    })
}

/// Refuses a store in `dir` holding content without metadata: what a
/// follower killed inside [`apply`] leaves of a document it was replacing or
/// storing, which the store would then answer as missing. Only for a store no
/// one applies to meanwhile (a takeover without the source).
pub(crate) fn check_complete(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(id) = path
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|_| path.extension().and_then(|e| e.to_str()) == Some("bin"))
            .filter(|id| validate_document_id(id).is_ok())
        else {
            continue;
        };
        if !document_files(dir, id).1.try_exists()? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "document {id} has content but no metadata: a change to it was cut off, so \
                     this store may have lost it; go live with the source reachable, or remove \
                     {} if the document is not wanted",
                    path.display()
                ),
            ));
        }
    }
    Ok(())
}

pub(crate) fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Applies the source's `changes`, in order, to the standby's documents in
/// `dir`; `fetch` gets a stored document's content. Only the last change to
/// each document is applied: a deletion that a later upload replaces would
/// otherwise leave neither version for a while, and a follower that ends then
/// has lost a document no takeover could miss (#4548). As it is, the old
/// content stays until the new one is on disk.
pub(crate) fn apply_all<E>(
    dir: &Path,
    changes: &[DocumentChange],
    mut fetch: impl FnMut(&DocumentChange) -> Result<Vec<u8>, E>,
    failed: impl Fn(io::Error) -> E,
) -> Result<(), E> {
    let last: std::collections::HashMap<&str, u64> =
        changes.iter().map(|c| (c.id.as_str(), c.seq)).collect();
    for change in changes {
        if last.get(change.id.as_str()) == Some(&change.seq) {
            let content = fetch(change)?;
            apply(dir, change, &content).map_err(&failed)?;
        }
    }
    Ok(())
}

/// Applies one change of the source to the standby's documents in `dir`,
/// durably except for the directory itself ([`sync_dirs`]). Applying it again
/// after a crash ends at the same documents.
pub(crate) fn apply(dir: &Path, change: &DocumentChange, content: &[u8]) -> io::Result<()> {
    let invalid = |msg: String| io::Error::new(io::ErrorKind::InvalidData, msg);
    validate_document_id(&change.id).map_err(|e| invalid(e.detail()))?;
    let (bin, json) = document_files(dir, &change.id);
    let Some(put) = &change.put else {
        remove_if_present(&json)?;
        return remove_if_present(&bin);
    };
    let meta: StoredMetadata = serde_json::from_str(&put.meta)
        .map_err(|e| invalid(format!("document {}: {e}", change.id)))?;
    if content.len() as u64 != put.bytes || content_hash(content) != meta.content_hash {
        return Err(invalid(format!(
            "document {} does not match its content hash",
            change.id
        )));
    }
    // Never the old metadata over the new content.
    remove_if_present(&json)?;
    write_durable(dir, &bin, content)?;
    write_durable(dir, &json, put.meta.as_bytes())
}

/// Writes through a staging file only one follower uses at a time (it holds
/// the data-directory lock); a crash leaves at most this one behind.
fn write_durable(dir: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(".tmp-standby");
    write_synced(&tmp, bytes)?;
    fs::rename(&tmp, path)
}

/// Writes a file and syncs its content, not its name ([`sync_dir`]).
pub(crate) fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = File::create(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

/// Makes the applied changes durable up to the data directory `root`: the
/// entries in `dir`, and `dir` itself and every directory between them, which
/// the attach may have created. Always all of them: a follower killed
/// before this ran finds them already there.
pub(crate) fn sync_dirs(dir: &Path, root: &Path) -> io::Result<()> {
    sync_dirs_with(dir, root, &sync_dir)
}

pub(crate) fn sync_dirs_with(
    dir: &Path,
    root: &Path,
    sync: &dyn Fn(&Path) -> io::Result<()>,
) -> io::Result<()> {
    for at in dir.ancestors().take_while(|d| d.starts_with(root)) {
        sync(at)?;
    }
    Ok(())
}

/// Creates `dir` with every missing directory above it, durably. Always syncs
/// all the parents: a start that was killed, or whose sync failed, leaves its
/// directories behind for the next one to find.
pub(crate) fn create_dirs(dir: &Path) -> io::Result<()> {
    create_dirs_with(dir, &sync_dir)
}

/// A parent is synced before anything is created in it. One that this process
/// can never sync (say, it may not read it) therefore holds nothing it created,
/// and is left as it is when the next directory down exists.
pub(crate) fn create_dirs_with(
    dir: &Path,
    sync: &dyn Fn(&Path) -> io::Result<()>,
) -> io::Result<()> {
    use io::ErrorKind::{InvalidInput, PermissionDenied, ReadOnlyFilesystem, Unsupported};
    let mut children: Vec<&Path> = dir.ancestors().collect();
    children.pop();
    for child in children.into_iter().rev() {
        let parent = match child.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let synced = sync(parent)
            .map_err(|e| io::Error::new(e.kind(), format!("syncing {}: {e}", parent.display())));
        if !child.is_dir() {
            synced?;
            match fs::create_dir(child) {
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

/// Makes the names in `dir` durable. Only Unix can, and only there is a store
/// handed over ([`nano_server_storage::handover::check_platform`]).
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    sync_opened(&File::open(dir)?)?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Syncs a file or directory opened for reading, which only Unix allows.
#[cfg(unix)]
pub(crate) fn sync_opened(file: &File) -> io::Result<()> {
    file.sync_all()
}

#[cfg(not(unix))]
pub(crate) fn sync_opened(_: &File) -> io::Result<()> {
    Ok(())
}
