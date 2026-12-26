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

/// A hard link, or a copy where the file system has none.
pub(crate) fn link_or_copy(from: &Path, to: &Path) -> io::Result<()> {
    fs::hard_link(from, to).or_else(|_| fs::copy(from, to).map(|_| ()))
}

struct Active {
    held: HeldDir,
    position: Position,
    /// Changes up to this one are acknowledged, and gone.
    floor: u64,
    changes: VecDeque<DocumentChange>,
    bytes: u64,
    /// A change could not be held: the log has a gap and must be given up.
    broken: bool,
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
    /// number. The caller holds the store's exclusive lock.
    pub(crate) fn start(&self, store: &Path, position: Position) -> io::Result<u64> {
        let mut inner = self.inner();
        if inner.active.as_ref().is_none_or(|a| a.broken) {
            inner.active = Some(Active {
                held: HeldDir::create(store)?,
                position,
                floor: inner.head,
                changes: VecDeque::new(),
                bytes: 0,
                broken: false,
            });
        }
        Ok(inner.head)
    }

    /// Stops recording and frees what is held, off this thread: a client's
    /// write may be what ended the hold.
    pub(crate) fn end(&self) {
        if let Some(active) = self.inner().active.take() {
            std::thread::spawn(move || drop(active));
        }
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
        let put = stored.map(|(meta, bin)| {
            let to = active.held.files().join(content_name(seq));
            link_or_copy(bin, &to)?;
            Ok::<_, io::Error>(DocumentPut {
                meta: String::from_utf8(meta.to_vec()).map_err(io::Error::other)?,
                bytes: fs::metadata(&to)?.len(),
            })
        });
        match put.transpose() {
            Ok(put) => {
                let change = DocumentChange {
                    seq,
                    at: (active.position)(),
                    id: id.to_string(),
                    put,
                };
                active.bytes = active.bytes.saturating_add(weight(&change));
                active.changes.push_back(change);
            }
            Err(e) => {
                tracing::warn!(id, error = %e, "document store: could not hold a change for the standby; it must take a new base copy");
                active.broken = true;
            }
        }
        inner.head = seq;
        true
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
        let inner = self.inner();
        inner
            .active
            .as_ref()
            .is_some_and(|a| !a.broken && a.floor <= seq && seq <= inner.head)
    }

    /// Frees every change up to `seq`, which the standby holds durably.
    pub(crate) fn acknowledge(&self, seq: u64) {
        let mut inner = self.inner();
        let seq = seq.min(inner.head);
        let Some(active) = inner.active.as_mut() else {
            return;
        };
        active.floor = active.floor.max(seq);
        while active.changes.front().is_some_and(|c| c.seq <= seq) {
            if let Some(c) = active.changes.pop_front() {
                active.bytes = active.bytes.saturating_sub(weight(&c));
                if c.put.is_some() {
                    let _ = fs::remove_file(active.held.files().join(content_name(c.seq)));
                }
            }
        }
    }

    /// The newest change's number and up to `limit` changes after `seq`;
    /// `None` when they are not all held.
    pub(crate) fn changes_after(
        &self,
        seq: u64,
        limit: usize,
    ) -> Option<(u64, Vec<DocumentChange>)> {
        if !self.covers(seq) {
            return None;
        }
        let inner = self.inner();
        let active = inner.active.as_ref()?;
        let from = active.changes.partition_point(|c| c.seq <= seq);
        Some((
            inner.head,
            active
                .changes
                .iter()
                .skip(from)
                .take(limit)
                .cloned()
                .collect(),
        ))
    }

    /// Opens the content of the stored document of change `seq`.
    pub(crate) fn open_content(&self, seq: u64) -> io::Result<File> {
        let inner = self.inner();
        let active = inner.active.as_ref().ok_or(io::ErrorKind::NotFound)?;
        File::open(active.held.files().join(content_name(seq)))
    }

    /// Replays the changes after `from` made at or below journal position
    /// `upto` onto the linked documents in `dir`, and returns the last one's
    /// number. The links may already hold some of them: replaying is
    /// idempotent, and ends at the same documents.
    pub(crate) fn replay_onto(&self, dir: &Path, from: u64, upto: u64) -> io::Result<u64> {
        let inner = self.inner();
        let active = inner
            .active
            .as_ref()
            .filter(|a| !a.broken && a.floor <= from)
            .ok_or_else(|| {
                io::Error::other("the document change log ended during the copy; retry the copy")
            })?;
        let mut last = from;
        for c in active.changes.iter().filter(|c| c.seq > from) {
            if c.at > upto {
                break;
            }
            let (bin, json) = document_files(dir, &c.id);
            remove_if_present(&json)?;
            remove_if_present(&bin)?;
            if let Some(put) = &c.put {
                link_or_copy(&active.held.files().join(content_name(c.seq)), &bin)?;
                fs::write(&json, &put.meta)?;
            }
            last = c.seq;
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

pub(crate) fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Applies one change of the source to the standby's documents in `dir`,
/// durably except for the directory itself ([`sync_dir`]). Applying it again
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
    let mut f = File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, path)
}

/// Makes the applied changes' directory entries durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}
