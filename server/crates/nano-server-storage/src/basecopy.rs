//! Consistent offline base copy of a running single node (ADR 0074 sections 2
//! and 3, issue #4329).
//!
//! A base copy is a directory that a standby can start from with the normal
//! [`recover`](crate::seglog::recover) path. It is taken from a live node
//! without stopping it:
//!
//! 1. One short barrier fixes the copy. With the journal's
//!    [`CheckpointPermit`](crate::seglog::CheckpointPermit) held (no
//!    checkpoint, seal or compaction) and the read model's
//!    [`copy_barrier`](nanobpmn_read_model::ReadStore::copy_barrier) held (no
//!    projection, prune chunk or move of jobs from `jobs` to `jobs_cold`), the
//!    copy reads the read-model cursor `R` as the base position `B`, opens a
//!    read transaction on every SQLite store, opens every journal file it
//!    needs and records the length of every file of the history archive. The
//!    barrier is then released: the copy itself runs while the node works.
//! 2. Every SQLite store is backed up from its pinned read transaction, so
//!    each is exactly the commit it held at the barrier. A job the archiver
//!    moves to `jobs_cold` is in one of the two tables of that commit. While
//!    pinned, a WAL cannot be checkpointed past the pin; the copy aborts if a
//!    WAL grows past a byte budget.
//! 3. The journal is copied through exactly `B`, from its first retained
//!    event (every retained cold generation and every hot segment). The
//!    retained journal must be contiguous from that event through `B` and
//!    the snapshot must cover every event before it; a gap refuses the copy.
//!    The first retained event is recorded in the manifest. Older cold
//!    generations may have been pruned, so it need not be event 0: like its
//!    source node, the copy then cannot be migrated by replay from event 0,
//!    and starts only on a binary that reads its snapshot format. Whole
//!    sealed segments that end at or below `B` are copied byte for byte, and
//!    the segment holding `B` is streamed record by record into the copy's
//!    active segment.
//! 4. The in-progress marker is written first and removed last; the manifest
//!    (SHA-256 and size per file) is written next to last with an atomic
//!    rename. [`verify_base_copy`] and [`startup_check`] refuse a directory
//!    with the marker (incomplete) or with a file that does not match the
//!    manifest (corrupt).
//! 5. A copy restored under another directory is adopted by
//!    [`startup_check`]: the read model names its history archive by an id
//!    derived from the archive's path, so the source archive's id (recorded
//!    in the manifest) is translated to the copied archive's id before any
//!    store opens. An id that is neither refuses the start.
//!
//! The data-directory inventory ([`classify`]) names what happens to every
//! file the node writes. A file it does not know fails the copy, so a new
//! durable file cannot silently stay behind on the source.
//!
//! Supported surface (ruling R9133): the copy reads what the default or an
//! explicitly configured layout holds, as regular files and directories.
//! Everything else (a symlink, a socket, a device, a pipe, an unreadable or
//! missing configured path, a name the inventory does not know) refuses the
//! copy while it is pinned, before anything is written. A finished copy holds
//! only its own regular files: verification refuses a symlink and, on Unix, a
//! file with more than one hard link (#4382), so a tool that moves a copy must
//! not hard-link its files.
//!
//! Scope: the single-partition segmented layout. The multi-partition layout
//! (`msnapshot.bin`, `*.ppmeta`) is refused; see ADR 0074 step I2.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use nanobpmn_engine_core::Engine;
use nanobpmn_read_model::ReadStore;
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::seglog::{
    self, ACTIVE_NAME, CheckpointPermit, HEAD_NAME, INCARNATION_NAME, MULTI_SNAP_NAME,
    PP_META_SUFFIX, PPHEAD_NAME, RESEED_PENDING_PREFIX, SegRecovery, SegShared, UNIQUE_TMP_INFIX,
};

/// The manifest file of a base copy. Its presence marks a complete copy.
pub const MANIFEST_NAME: &str = "base-copy.manifest.json";

/// The adoption marker of a base copy whose history-archive provenance is
/// being translated (see [`startup_check`]). Written after the copy is
/// verified and before its manifest is retired, removed once the read model
/// names the copied archive, so a crash in between repeats the translation.
pub const ADOPTING_NAME: &str = "base-copy.adopting.json";
/// The staging file the adoption marker is written to before its rename. A
/// crash between the two leaves it behind next to a still-valid copy, so
/// verification ignores it and the next start overwrites it.
pub const ADOPTING_TMP_NAME: &str = "base-copy.adopting.json.tmp";

/// The recovery record of a pulled base copy (#4330): the copy's manifest,
/// written by the standby pull next to the manifest and removed only once the
/// attach has recovered the copy and run the read-model backfills. Adoption
/// retires the manifest, so this record is what lets an attach cut off during
/// recovery or the backfills resume instead of finding a non-empty directory.
pub const RECOVERING_NAME: &str = "base-copy.recovering.json";

/// The label of the history archive among [`BaseCopySources::external`]: the
/// copy holds it at `external/history-archive`.
pub const HISTORY_ARCHIVE_LABEL: &str = "history-archive";

/// The label of the `local` document store in the copy: its documents are at
/// `external/documents` (#4454), in the store's own file layout.
pub const DOCUMENTS_LABEL: &str = "documents";

/// The document directory of the copy (and so of the standby) at `dir`.
pub fn documents_dir(dir: &Path) -> PathBuf {
    dir.join("external").join(DOCUMENTS_LABEL)
}

/// The document directory of the standby at `dir` (or the node that took over
/// there), which must exist. Only an attach creates it, also for an empty
/// store: anything else that finds it missing has lost the documents, and an
/// empty one in its place would hide that (#4548).
pub fn existing_documents_dir(dir: &Path) -> io::Result<PathBuf> {
    let own = documents_dir(dir);
    if own.try_exists()? {
        return Ok(own);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "{} keeps its source's local document store, but {} is missing; restore it, or \
             attach a standby again",
            dir.display(),
            own.display()
        ),
    ))
}

/// The manifest format version this build writes and reads.
pub const MANIFEST_VERSION: u32 = 1;

/// What the base copy does with one data-directory file (ADR 0074 section 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Disposition {
    /// Copied byte for byte with a checksum.
    Copied,
    /// A SQLite database: copied with the online backup API.
    Sqlite,
    /// A journal file: copied up to the base position `B`.
    Journal,
    /// Rebuilt on the copy from the copied files (or by `recover`).
    Regenerated,
    /// A file SQLite or a publisher uses while running (WAL, shared memory,
    /// staging file); its content is inside the copied database or file.
    Transient,
    /// Node-local and not moved (the copy is a different node's directory).
    NotMoved,
    /// Present only while the node is mid-way through a repair; the copy is
    /// refused until it is gone.
    Refused,
}

/// The ONE data-directory inventory: the [`Disposition`] of a file name in the
/// journal directory, or `None` for a name the inventory does not know.
pub fn classify(name: &str) -> Option<Disposition> {
    use Disposition::*;
    // A `.prev` is the checkpoint a promotion preserved while its replacement's
    // directory barrier was pending (#4065): the copy carries the replacement.
    if name.contains(UNIQUE_TMP_INFIX) || name.ends_with(".tmp") || name.ends_with(".bin.prev") {
        return Some(Transient);
    }
    if name == MANIFEST_NAME {
        return Some(Regenerated);
    }
    if name == IN_PROGRESS_NAME || name == ADOPTING_NAME || name == RECOVERING_NAME {
        // A cut-off copy, or one whose adoption has not finished: never a
        // source.
        return Some(Refused);
    }
    if name == ACTIVE_NAME
        || seglog::is_seg_file(name).is_some()
        || seglog::is_cold_file(name).is_some()
    {
        return Some(Journal);
    }
    if seglog::is_snap_file(name).is_some() {
        return Some(Journal);
    }
    if name == HEAD_NAME {
        return Some(Regenerated);
    }
    if name == INCARNATION_NAME
        || name == "journal.rebase-floor"
        || name == "journal.backfill-floor"
        || name.ends_with(".archive-epoch")
        || name == "console-settings.json"
    {
        return Some(Copied);
    }
    if name.starts_with(RESEED_PENDING_PREFIX) || name.starts_with(seglog::STAGED_BASE_PREFIX) {
        return Some(Refused);
    }
    if name == MULTI_SNAP_NAME
        || name == PPHEAD_NAME
        || name.ends_with(PP_META_SUFFIX)
        || name.starts_with("journal.rebase-floor.p")
        || name.starts_with("journal.backfill-floor.p")
    {
        // Multi-partition layout: not supported by this copy (see module doc).
        return Some(Refused);
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        if let Some(db) = name.strip_suffix(suffix) {
            return is_sqlite_store(db).then_some(Transient);
        }
    }
    if is_sqlite_store(name) {
        return Some(Sqlite);
    }
    // `external/` is the managed layout a restored copy carries (its stores
    // are copied from their configured locations, not from here).
    // The data-directory lock is the running process's, never copied.
    if name == "raft"
        || name == "external"
        || name == crate::basecopy_transfer::DATA_DIR_LOCK_NAME
        || name == crate::handover::HANDOVER_NAME
        || name == crate::handover::ABORTS_NAME
        || name == crate::standby_tail::SOURCE_STATE_NAME
        || name == crate::standby_tail::SOURCE_STATE_STAGING_NAME
        || name.ends_with(".promotion-formed-epoch")
    {
        return Some(NotMoved);
    }
    None
}

/// The SQLite stores a single node keeps in its journal directory.
fn is_sqlite_store(name: &str) -> bool {
    matches!(
        name,
        "read-model.sqlite"
            | "read-model.terminal-archive.sqlite"
            | "var-spill.sqlite"
            | "var-store.sqlite"
    )
}

/// The disposition of `name` when it is one of the `configured` SQLite store
/// basenames, or one of their WAL, shared-memory or rollback-journal files.
fn classify_configured(name: &str, configured: &[String]) -> Option<Disposition> {
    if configured.iter().any(|c| c == name) {
        return Some(Disposition::Sqlite);
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        if let Some(db) = name.strip_suffix(suffix)
            && configured.iter().any(|c| c == db)
        {
            return Some(Disposition::Transient);
        }
    }
    None
}

fn same_dir(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

/// Every name in `dir` the inventory does not classify, sorted.
pub fn unclassified(dir: &Path) -> io::Result<Vec<String>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if classify(&name).is_none() {
            out.push(name);
        }
    }
    out.sort();
    Ok(out)
}

/// One copied file in the [`Manifest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestFile {
    /// Path relative to the copy's root, `/`-separated.
    pub path: String,
    pub bytes: u64,
    /// Lower-case hex SHA-256 of the content.
    pub sha256: String,
}

/// The record of a complete base copy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    /// The base position `B`: the journal of the copy ends here, and the read
    /// model of the copy has projected exactly the events below it.
    pub base_position: u64,
    /// Events covered by the copied engine snapshot (`C <= B`), 0 without one.
    pub snapshot_covered: u64,
    /// The first event the copied journal holds (#4329): the cold generations
    /// and hot segments are contiguous from it through `B`, and the snapshot
    /// covers every event before it (`first_retained_event <= C`). 0 only
    /// when nothing was ever pruned.
    #[serde(default)]
    pub first_retained_event: u64,
    /// The read-model shard's cursor `R` in the copy (`== B`).
    pub read_model_position: u64,
    /// The id of the source's history archive, copied to
    /// `external/history-archive` (#4329). The read model names its archive
    /// by an id derived from the archive's path, so a copy restored under
    /// another directory translates this id to the copied archive's id when
    /// it is adopted ([`startup_check`]). `None` when no archive directory
    /// was copied.
    #[serde(default)]
    pub source_history_archive_id: Option<u64>,
    /// The full read-model digest at `B`, taken by the source on the pinned
    /// snapshot it copied (#4397). [`verify_base_copy`] recomputes it over
    /// the copied file before anything migrates it, and refuses a copy
    /// without one.
    #[serde(default)]
    pub read_model_digest: Option<history_digest::CopyDigest>,
    /// The number of the last document change the copy's documents hold
    /// (#4454): the standby asks for the changes after it. `None` when the
    /// source keeps no `local` document store.
    #[serde(default)]
    pub documents_seq: Option<u64>,
    pub files: Vec<ManifestFile>,
}

/// Brings the pinned documents to their state at the base position `B`, and
/// returns the number of the last change they hold.
pub type SettleDocuments = std::sync::Arc<dyn Fn(u64) -> io::Result<u64> + Send + Sync>;

/// The `local` document store as the copy captures it (#4454). Document
/// writes are not journaled, so the caller pins the store (hard links in a
/// directory of its own) before the barrier and records every change since.
#[derive(Clone)]
pub struct DocumentsSource {
    /// The live store. Never read here: it may lie in the journal directory,
    /// where it is not moved with the journal.
    pub store: PathBuf,
    /// The pinned documents: a flat directory of regular files that nothing
    /// but `settle` changes until the copy is done.
    pub pinned: PathBuf,
    /// Called under the barrier once `B` is known. May run more than once.
    pub settle: SettleDocuments,
}

impl std::fmt::Debug for DocumentsSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocumentsSource")
            .field("store", &self.store)
            .field("pinned", &self.pinned)
            .finish_non_exhaustive()
    }
}

/// What the copy reads besides the journal directory. The caller passes the
/// paths the running node actually uses (#4329 review), never names re-derived
/// from the journal directory.
#[derive(Clone, Debug, Default)]
pub struct BaseCopySources {
    /// The read-model shard. Its cursor at the barrier is the base position.
    pub read_model: PathBuf,
    /// Other SQLite stores (terminal archive, variable spill, variable store):
    /// the name the store has in the copy, and its path on the source.
    pub sqlite: Vec<(String, PathBuf)>,
    /// Directories copied as they stand at the barrier (history archive): the
    /// label (`external/<label>` in the copy) and the source directory.
    pub external: Vec<(String, PathBuf)>,
    /// The id the node gives the history archive copied under
    /// [`HISTORY_ARCHIVE_LABEL`] (recorded in the manifest), `None` when no
    /// archive directory is copied.
    pub history_archive_id: Option<u64>,
    /// The `local` document store, `None` when documents are in memory.
    pub documents: Option<DocumentsSource>,
    /// The most a store's WAL may grow while the copy pins it; past it the copy
    /// aborts (0 = [`DEFAULT_WAL_BUDGET_BYTES`]).
    pub wal_budget_bytes: u64,
}

/// The default [`BaseCopySources::wal_budget_bytes`]: 1 GiB.
pub const DEFAULT_WAL_BUDGET_BYTES: u64 = 1 << 30;

/// The in-progress marker: written first, removed last. A directory that
/// holds it is a cut-off copy and is refused.
pub const IN_PROGRESS_NAME: &str = "base-copy.in-progress";

/// Points of the copy a caller can observe (tests stop the copy at them).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyStage {
    /// The state is pinned and the barrier is still held.
    Pinned,
    /// The destination holds the in-progress marker and the read model, and
    /// the rest is still being copied.
    Copying,
}

/// A persisted step of the copy, the pull or the adoption: the point right
/// after one durable change on disk. In unit tests, [`tests::crash_at`] makes
/// the n-th step fail as a crash would (the step's change stays on disk,
/// nothing after it runs), so one table-driven test stops at every step and
/// restarts. In a built binary it is a [`crate::handover::crash_point`]: the
/// real-process tests kill the process there
/// (`NANOBPMN_DEBUG_HANDOVER_CRASH=<step>`, with the debug hooks on);
/// otherwise it does nothing.
#[cfg(not(test))]
pub(crate) fn persisted(step: &'static str) -> io::Result<()> {
    crate::handover::crash_point(step);
    Ok(())
}

#[cfg(test)]
pub(crate) fn persisted(step: &'static str) -> io::Result<()> {
    tests::persisted_step(step)
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// The event count the newest engine snapshot in `dir` covers (0 without one).
pub fn latest_snapshot_covered(dir: &Path) -> io::Result<u64> {
    let mut covered = 0;
    for entry in fs::read_dir(dir)? {
        if let Some(c) = seglog::is_snap_file(&entry?.file_name().to_string_lossy()) {
            covered = covered.max(c);
        }
    }
    Ok(covered)
}

/// Takes a base copy of the single-partition journal directory behind
/// `shared` and the stores in `sources` into `dest` (absent or empty).
///
/// One short barrier fixes the copy: with `permit` held (no checkpoint, seal
/// or compaction) and `store`'s [`copy_barrier`](ReadStore::copy_barrier)
/// held (no projection, prune or cold-jobs move), it reads the read model's
/// cursor as the base position `B`, opens a read transaction on every SQLite
/// store, opens every journal file the copy needs and records the length of
/// every file of the external directories. Both are released before any byte
/// is copied; the copy then reads only what it pinned. A store whose WAL grows
/// past the budget while pinned aborts the copy.
///
/// The read model must have projected at least the newest snapshot's coverage
/// (`R >= C`); the caller waits for that first (a copy with `R < C` is refused).
pub fn create_base_copy(
    shared: &SegShared,
    permit: CheckpointPermit,
    store: &ReadStore,
    dest: &Path,
    sources: &BaseCopySources,
    stage: &dyn Fn(CopyStage),
) -> io::Result<Manifest> {
    if !permit.is_for(shared) {
        return Err(io::Error::other(
            "base copy needs the checkpoint permit of the journal it copies",
        ));
    }
    if !shared.per_partition_total.is_empty() {
        return Err(io::Error::other(
            "base copy supports the single-partition journal layout only",
        ));
    }
    if sources.history_archive_id.is_some()
        && !sources
            .external
            .iter()
            .any(|(label, _)| label == HISTORY_ARCHIVE_LABEL)
    {
        return Err(io::Error::other(
            "base copy: a history archive id was given without the history archive directory",
        ));
    }
    // Validate before creating anything: a refused nested destination must
    // leave no directory behind inside a source.
    let mut read_dirs = vec![shared.dir.clone()];
    read_dirs.extend(sources.external.iter().map(|(_, d)| d.clone()));
    if let Some(docs) = &sources.documents {
        read_dirs.push(docs.store.clone());
        read_dirs.push(docs.pinned.clone());
    }
    reject_nested_dest(dest, &read_dirs)?;
    if dest.exists() && fs::read_dir(dest)?.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("base copy destination {} is not empty", dest.display()),
        ));
    }
    // A history-archive append that outlived its timeout can still be writing
    // after the barrier; pinning then would capture a torn archive. Under the
    // barrier, pin only when no append to a copied directory is in flight,
    // else release it (so the append can finish) and retry, within a bound.
    let deadline = std::time::Instant::now() + ARCHIVE_SETTLE_TIMEOUT;
    let pinned = loop {
        {
            let _barrier = store.copy_barrier();
            let busy = sources
                .external
                .iter()
                .find(|(_, d)| crate::history_archive::in_flight_appends(d) > 0);
            match busy {
                None => {
                    let pinned = pin(shared, sources)?;
                    stage(CopyStage::Pinned);
                    break pinned;
                }
                Some((label, _)) if std::time::Instant::now() >= deadline => {
                    return Err(io::Error::other(format!(
                        "base copy refused: an append to the {label} archive is still in flight; \
                         retry later"
                    )));
                }
                Some(_) => {}
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    drop(permit);
    write(pinned, dest, sources, stage)
}

/// How long the copy waits for in-flight history-archive appends to finish.
const ARCHIVE_SETTLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Fails when the WAL of any store still pinned grew past `budget`.
fn check_wals(wals: &[PathBuf], budget: u64) -> io::Result<()> {
    for wal in wals {
        let wal_bytes = fs::metadata(wal).map_or(0, |m| m.len());
        if wal_bytes > budget {
            return Err(io::Error::other(format!(
                "base copy aborted: the WAL {} grew to {wal_bytes} bytes while the copy held it, \
                 past the budget of {budget} bytes",
                wal.display()
            )));
        }
    }
    Ok(())
}

fn wal_path(db: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", db.display()))
}

/// A SQLite store held at one committed state by an open read transaction.
struct PinnedDb {
    src: PathBuf,
    conn: Connection,
}

impl PinnedDb {
    fn open(src: &Path) -> io::Result<Self> {
        let to_io = |e: rusqlite::Error| io::Error::other(format!("{}: {e}", src.display()));
        require_regular(src)?;
        let conn = Connection::open_with_flags(
            src,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(to_io)?;
        conn.busy_timeout(Duration::from_secs(30)).map_err(to_io)?;
        // The first read of a deferred transaction fixes its snapshot.
        conn.execute_batch("BEGIN DEFERRED").map_err(to_io)?;
        conn.query_row("SELECT count(*) FROM sqlite_schema", [], |r| {
            r.get::<_, i64>(0)
        })
        .map_err(to_io)?;
        Ok(Self {
            src: src.to_path_buf(),
            conn,
        })
    }

    /// The read-model cursor in the pinned state.
    fn exported_position(&self) -> io::Result<u64> {
        exported_position_in(&self.conn)
    }

    /// Writes the pinned state to `dst`, a page batch at a time, aborting when
    /// the WAL of any still-pinned store (`wals`) grows past `budget` bytes: a
    /// pinned read keeps every later commit in its WAL until it is released.
    fn backup_to(&self, dst: &Path, budget: u64, wals: &[PathBuf]) -> io::Result<()> {
        let src = &self.src;
        let to_io = |e: rusqlite::Error| io::Error::other(format!("{}: {e}", src.display()));
        let mut to = Connection::open(dst).map_err(to_io)?;
        {
            let backup = rusqlite::backup::Backup::new(&self.conn, &mut to).map_err(to_io)?;
            loop {
                // The pinned read transaction stays open across steps, so every
                // step reads the same committed state (no backup restart).
                let step = backup.step(BACKUP_PAGES_PER_STEP).map_err(to_io)?;
                check_wals(wals, budget)?;
                match step {
                    rusqlite::backup::StepResult::Done => break,
                    rusqlite::backup::StepResult::More => {}
                    _ => std::thread::sleep(Duration::from_millis(10)),
                }
            }
        }
        // A self-contained file: no WAL beside it in the copy.
        to.pragma_update(None, "journal_mode", "DELETE")
            .map_err(to_io)?;
        drop(to);
        // A writable handle: Windows refuses `sync_all` on a read-only one.
        OpenOptions::new().write(true).open(dst)?.sync_all()
    }
}

/// Pages per backup step: small enough to check the WAL budget often.
const BACKUP_PAGES_PER_STEP: std::ffi::c_int = 1024;

/// One journal file the copy reads through a handle opened at the barrier: a
/// later seal, compaction or archive prune renames or deletes the path, never
/// the content behind the handle.
struct PinnedFile {
    name: String,
    file: File,
    /// The bytes the copy may read (the length at the barrier).
    len: u64,
}

impl PinnedFile {
    fn open(path: &Path, name: String) -> io::Result<Self> {
        require_regular(path)?;
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Self { name, file, len })
    }
}

/// The one surface rule (#4329, ruling R9133): the copy reads only regular
/// files and directories. A missing path, a symlink, a socket, a device or a
/// pipe refuses the copy, before anything is written.
fn require_regular(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("base copy refused: {} cannot be read: {e}", path.display()),
        )
    })?;
    if meta.file_type().is_file() {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "base copy refused: {} is not a regular file",
            path.display()
        ),
    ))
}

/// Like [`require_regular`], for a configured directory.
fn require_dir(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("base copy refused: {} cannot be read: {e}", path.display()),
        )
    })?;
    if meta.file_type().is_dir() {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("base copy refused: {} is not a directory", path.display()),
    ))
}

/// The first event the journal retains, checked against the copy's needs
/// (#4329, ruling R9133): the cold generations and the hot segments must be
/// contiguous from their first event through `base`, and the snapshot must
/// cover every event before that first one. A gap refuses the copy. Older
/// cold generations may have been pruned, so the first retained event need
/// not be 0.
fn first_retained_event(
    cold: &[(u64, u64)],
    hot: &[(u64, u64)],
    active_start: u64,
    covered: u64,
    base: u64,
) -> io::Result<u64> {
    let hot_first = hot.first().map_or(active_start, |s| s.0);
    let mut ranges: Vec<(u64, u64)> = cold.to_vec();
    ranges.sort_unstable();
    ranges.extend_from_slice(hot);
    ranges.push((active_start, u64::MAX));
    let first = ranges.first().map_or(hot_first, |r| r.0);
    let mut cursor = first;
    for &(start, end) in &ranges {
        if cursor >= base {
            break;
        }
        if start > cursor {
            return Err(invalid(format!(
                "base copy refused: the retained journal has a gap [{cursor}, {start})"
            )));
        }
        cursor = cursor.max(end);
    }
    if cursor < base {
        return Err(invalid(format!(
            "base copy refused: the retained journal ends at {cursor}, before the base position \
             {base}"
        )));
    }
    if first > covered {
        return Err(invalid(format!(
            "base copy refused: events [{covered}, {first}) are neither in the snapshot nor in the \
             retained journal"
        )));
    }
    Ok(first)
}

/// A sealed segment the copy needs.
struct PinnedSeg {
    start: u64,
    end: u64,
    file: PinnedFile,
}

/// Everything the copy reads, fixed at the barrier.
struct Pinned {
    base: u64,
    covered: u64,
    first_retained: u64,
    read_model: PinnedDb,
    sqlite: Vec<(String, PinnedDb)>,
    snapshot: Option<PinnedFile>,
    cold: Vec<PinnedFile>,
    sealed: Vec<PinnedSeg>,
    active_start: u64,
    active: PinnedFile,
    small: Vec<(String, Vec<u8>)>,
    external: Vec<PinnedFile>,
    /// The pinned documents at `B`: path and name in the copy. Opened one at
    /// a time while copying (the store may hold more files than handles).
    documents: Vec<(PathBuf, String)>,
    documents_seq: Option<u64>,
}

/// Pins the copy's state. Runs under the barrier: keep it to opening handles.
fn pin(shared: &SegShared, sources: &BaseCopySources) -> io::Result<Pinned> {
    let src = shared.dir.as_path();
    // 1. Inventory: every file must be classified, none may be refused.
    let mut names: Vec<String> = Vec::new();
    for entry in fs::read_dir(src)? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    let mut unknown = Vec::new();
    let mut small = Vec::new();
    // The stores configured in this directory under a custom basename
    // (`NANOBPMN_READ_DB=<journal-dir>/history.sqlite`) and their sidecars.
    let configured: Vec<String> = std::iter::once(&sources.read_model)
        .chain(sources.sqlite.iter().map(|(_, p)| p))
        .filter(|p| p.parent().is_some_and(|d| same_dir(d, src)))
        .filter_map(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
        .collect();
    // External source directories configured inside the journal directory
    // (`NANOBPMN_HISTORY_ARCHIVE_DIR=<journal-dir>/history`) are copied under
    // `external/`, not moved with the journal.
    let external_here: Vec<String> = sources
        .external
        .iter()
        .map(|(_, d)| d)
        .chain(sources.documents.iter().map(|d| &d.store))
        .filter(|d| d.parent().is_some_and(|p| same_dir(p, src)))
        .filter_map(|d| d.file_name().map(|n| n.to_string_lossy().into_owned()))
        .collect();
    for name in &names {
        let kind = classify(name)
            .or_else(|| classify_configured(name, &configured))
            .or_else(|| {
                external_here
                    .iter()
                    .any(|e| e == name)
                    .then_some(Disposition::NotMoved)
            });
        match kind {
            None => unknown.push(name.clone()),
            Some(Disposition::Refused) => {
                return Err(io::Error::other(format!(
                    "base copy refused: {name} is present (a repair is pending, a copy is cut off \
                     or the layout is multi-partition)"
                )));
            }
            Some(Disposition::Copied) => {
                require_regular(&src.join(name))?;
                let bytes = fs::read(src.join(name))?;
                // The console writes its settings in place, outside the copy
                // barrier: a torn read would verify and then silently fall
                // back to defaults on the restored node, so refuse it.
                if name.ends_with(".json")
                    && serde_json::from_slice::<serde_json::Value>(&bytes).is_err()
                {
                    return Err(io::Error::other(format!(
                        "base copy refused: {name} is not valid JSON (written concurrently?); retry the copy"
                    )));
                }
                small.push((name.clone(), bytes));
            }
            Some(Disposition::Journal | Disposition::Sqlite) => require_regular(&src.join(name))?,
            Some(_) => {}
        }
    }
    if !unknown.is_empty() {
        return Err(io::Error::other(format!(
            "base copy refused: the data-directory inventory does not classify {unknown:?}"
        )));
    }

    // 2. The SQLite stores, the read model first: its cursor R becomes B.
    let read_model = PinnedDb::open(&sources.read_model)?;
    let base = read_model.exported_position()?;
    let mut sqlite = Vec::new();
    for (name, path) in &sources.sqlite {
        sqlite.push((name.clone(), PinnedDb::open(path)?));
    }

    // 3. The newest snapshot, C (no checkpoint runs while the permit is held).
    let snapshot = names
        .iter()
        .filter_map(|n| seglog::is_snap_file(n).map(|c| (c, n.clone())))
        .max_by_key(|(c, _)| *c);
    let covered = snapshot.as_ref().map_or(0, |(c, _)| *c);
    if base < covered {
        return Err(io::Error::other(format!(
            "base copy: the read model has projected {base} events, fewer than the snapshot \
             covers ({covered}); retry once the exporter has caught up"
        )));
    }
    let total = shared.total_events.load(Ordering::Acquire);
    if base > total {
        return Err(invalid(format!(
            "read model cursor {base} is past the durable journal end {total}"
        )));
    }
    let snapshot = match snapshot {
        Some((_, name)) => Some(PinnedFile::open(&src.join(&name), name)?),
        None => None,
    };

    // 4. The whole retained journal: every retained cold generation and every
    // hot segment below B, checked contiguous through B (see the module doc).
    let mut cold = Vec::new();
    let mut cold_ranges = Vec::new();
    for name in &names {
        if let Some(range) = seglog::is_cold_file(name) {
            cold_ranges.push(range);
            cold.push(PinnedFile::open(&src.join(name), name.clone())?);
        }
    }
    let listed = shared
        .sealed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let mut sealed = Vec::new();
    for seg in listed.iter().filter(|s| s.start <= base) {
        sealed.push(PinnedSeg {
            start: seg.start,
            end: seg.end,
            file: PinnedFile::open(&seg.path, file_name(&seg.path)?)?,
        });
    }
    // No seal runs while the permit is held, so the active segment's start and
    // file belong together.
    let active_start = shared.active_start.load(Ordering::Acquire);
    let active = PinnedFile::open(&shared.active_path, ACTIVE_NAME.to_string())?;
    let hot: Vec<(u64, u64)> = sealed.iter().map(|s| (s.start, s.end)).collect();
    let first_retained = first_retained_event(&cold_ranges, &hot, active_start, covered, base)?;

    // 5. External directories, as they stand now: the pruner appends to the
    // history archive only between barriers, so each file's length now is a
    // committed prefix (segments and the manifest lines naming them).
    let mut external = Vec::new();
    for (label, dir) in &sources.external {
        require_dir(dir)?;
        pin_tree(dir, &format!("external/{label}"), &mut external)?;
    }

    // 6. The documents, brought to `B`.
    let mut documents = Vec::new();
    let mut documents_seq = None;
    if let Some(docs) = &sources.documents {
        documents_seq = Some((docs.settle)(base)?);
        for entry in fs::read_dir(&docs.pinned)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            documents.push((entry.path(), format!("external/{DOCUMENTS_LABEL}/{name}")));
        }
        documents.sort();
    }

    Ok(Pinned {
        base,
        covered,
        first_retained,
        read_model,
        sqlite,
        snapshot,
        cold,
        sealed,
        active_start,
        active,
        small,
        external,
        documents,
        documents_seq,
    })
}

/// Opens every regular file under `dir` (staging files excepted).
///
/// Fails closed: a configured directory that is missing or unreadable, and
/// any entry that is neither a directory nor a regular file (a symlink, a
/// socket, ...), refuse the copy rather than silently publishing a copy
/// without the data a reader on the source can reach.
fn pin_tree(dir: &Path, prefix: &str, out: &mut Vec<PinnedFile>) -> io::Result<()> {
    let mut stack = vec![(dir.to_path_buf(), prefix.to_string())];
    while let Some((at, rel)) = stack.pop() {
        let mut entries: Vec<_> = fs::read_dir(&at)?.collect::<Result<_, _>>()?;
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.contains(UNIQUE_TMP_INFIX) || name.ends_with(".tmp") {
                continue;
            }
            let child_rel = format!("{rel}/{name}");
            let ty = entry.file_type()?;
            if ty.is_dir() {
                stack.push((entry.path(), child_rel));
            } else if ty.is_file() {
                out.push(PinnedFile::open(&entry.path(), child_rel)?);
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "base copy refused: {} is neither a directory nor a regular file",
                        entry.path().display()
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Writes the pinned state into `dest`: the in-progress marker first, the
/// manifest next to last, the marker's removal last.
fn write(
    pinned: Pinned,
    dest: &Path,
    sources: &BaseCopySources,
    stage: &dyn Fn(CopyStage),
) -> io::Result<Manifest> {
    let Pinned {
        base,
        covered,
        first_retained,
        read_model,
        sqlite,
        snapshot,
        cold,
        sealed,
        active_start,
        active,
        small,
        external,
        documents,
        documents_seq,
    } = pinned;
    let budget = match sources.wal_budget_bytes {
        0 => DEFAULT_WAL_BUDGET_BYTES,
        b => b,
    };
    claim_dest(dest)?;
    persisted("in-progress marker")?;

    let mut files = Vec::new();
    // The read model first; every store stays pinned until its own backup is
    // done, and the budget is checked on every still-pinned WAL throughout
    // (an early error drops, and so releases, every remaining pin).
    // The full history digest of the pinned snapshot the backup writes. The
    // scan keeps every store pinned, so it checks every WAL as it goes.
    let mut read_model = read_model;
    let mut wals: Vec<PathBuf> = vec![wal_path(&read_model.src)];
    wals.extend(sqlite.iter().map(|(_, db)| wal_path(&db.src)));
    let scan_wals = wals.clone();
    let read_model_digest = history_digest::digest_pinned(&mut read_model.conn, move || {
        check_wals(&scan_wals, budget).err().map(|e| e.to_string())
    })
    .map_err(|e| {
        if e.starts_with("base copy aborted") {
            io::Error::other(e)
        } else {
            io::Error::other(format!("digesting the read model: {e}"))
        }
    })?;
    let mut dbs = vec![("read-model.sqlite".to_string(), read_model)];
    dbs.extend(sqlite);
    for (i, (name, db)) in dbs.into_iter().enumerate() {
        let pinned_wals = wals.get(i..).unwrap_or(&[]);
        db.backup_to(&dest.join(&name), budget, pinned_wals)?;
        drop(db);
        let still_pinned = wals.get(i + 1..).unwrap_or(&[]);
        check_wals(still_pinned, budget)?;
        files.push(manifest_entry(dest, &name)?);
        check_wals(still_pinned, budget)?;
        if i == 0 {
            stage(CopyStage::Copying);
        }
    }

    for file in snapshot.into_iter().chain(cold) {
        files.push(copy_pinned(file, dest)?);
    }
    files.extend(copy_journal(
        sealed,
        active_start,
        active,
        covered,
        base,
        dest,
    )?);
    for (name, bytes) in small {
        write_synced(&dest.join(&name), &bytes)?;
        files.push(manifest_entry(dest, &name)?);
    }
    // Every copied directory exists in the copy, even an empty one, so the
    // copied history archive can always be configured.
    for (label, _) in &sources.external {
        fs::create_dir_all(dest.join("external").join(label))?;
    }
    for file in external {
        files.push(copy_pinned(file, dest)?);
    }
    if sources.documents.is_some() {
        fs::create_dir_all(documents_dir(dest))?;
    }
    for (path, name) in documents {
        files.push(copy_pinned(PinnedFile::open(&path, name)?, dest)?);
    }
    // Make every created directory entry durable before the manifest
    // publishes the copy: each directory under `external/`, then `dest`'s
    // own parent (a newly created destination).
    sync_dirs_under(&dest.join("external"))?;
    seglog::fsync_dir(parent_dir_of(dest))?;

    let manifest = Manifest {
        version: MANIFEST_VERSION,
        base_position: base,
        snapshot_covered: covered,
        first_retained_event: first_retained,
        read_model_position: base,
        source_history_archive_id: sources.history_archive_id,
        read_model_digest: Some(read_model_digest),
        documents_seq,
        files,
    };
    write_manifest(dest, &manifest)?;
    persisted("manifest")?;
    fs::remove_file(dest.join(IN_PROGRESS_NAME))?;
    seglog::fsync_dir(dest)?;
    persisted("in-progress marker removed")?;
    Ok(manifest)
}

/// Fsyncs every directory under `root` (children before parents), then
/// `root` and its parent, so the entries the copy created survive a power
/// loss. A missing `root` is nothing to sync. Every failure propagates, and a
/// bare relative `root` syncs `.` as its parent rather than an empty path.
pub(crate) fn sync_dirs_under(root: &Path) -> io::Result<()> {
    sync_dirs_under_with(root, &seglog::fsync_dir)
}

/// The directory holding `path`'s entry: `.` for a bare relative name.
fn parent_dir_of(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

fn sync_dirs_under_with(root: &Path, sync: &dyn Fn(&Path) -> io::Result<()>) -> io::Result<()> {
    if !root.exists() {
        return Ok(());
    }
    let mut dirs = vec![root.to_path_buf()];
    let mut i = 0;
    while let Some(at) = dirs.get(i).cloned() {
        for entry in fs::read_dir(&at)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                dirs.push(entry.path());
            }
        }
        i += 1;
    }
    for dir in dirs.iter().rev() {
        sync(dir)?;
    }
    sync(parent_dir_of(root))
}

/// Copies the pinned bytes of `file` into `dest/<name>`.
fn copy_pinned(file: PinnedFile, dest: &Path) -> io::Result<ManifestFile> {
    let target = dest.join(&file.name);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut to = File::create(&target)?;
    let copied = io::copy(&mut (&file.file).take(file.len), &mut to)?;
    if copied != file.len {
        return Err(invalid(format!(
            "{} shrank during the base copy ({copied} of {} bytes)",
            file.name, file.len
        )));
    }
    to.sync_all()?;
    drop(to);
    fs::set_permissions(&target, file.file.metadata()?.permissions())?;
    manifest_entry(dest, &file.name)
}

/// Copies the journal through `B`: every sealed segment that ends at or below
/// `B` byte for byte, then the events of the segment holding `B` (a sealed
/// one, or the active one) streamed record by record into the copy's active
/// segment.
fn copy_journal(
    sealed: Vec<PinnedSeg>,
    active_start: u64,
    active: PinnedFile,
    covered: u64,
    base: u64,
    dest: &Path,
) -> io::Result<Vec<ManifestFile>> {
    let mut files = Vec::new();
    let first = sealed.first().map_or(active_start, |s| s.start);
    if first > covered {
        return Err(invalid(format!(
            "journal events [{covered}, {first}) are no longer on disk; the base copy cannot be \
             taken"
        )));
    }
    let mut cursor = first;
    let mut tail: Option<(u64, PinnedFile)> = None;
    for seg in sealed {
        if seg.start != cursor {
            return Err(invalid(format!(
                "journal gap before segment at {} (expected {cursor})",
                seg.start
            )));
        }
        if seg.end <= base {
            files.push(copy_pinned(seg.file, dest)?);
            cursor = seg.end;
        } else {
            tail = Some((seg.start, seg.file));
            break;
        }
    }
    let (tail_start, tail_file) = match tail {
        Some(t) => t,
        None => {
            if active_start != cursor {
                return Err(invalid(format!(
                    "journal gap before the active segment at {active_start} (expected {cursor})"
                )));
            }
            (active_start, active)
        }
    };
    let want = base - tail_start;
    let target = dest.join(ACTIVE_NAME);
    {
        let mut src = io::BufReader::new((&tail_file.file).take(tail_file.len));
        let mut to = BufWriter::new(File::create(&target)?);
        let copied = seglog::copy_segment_prefix(&mut src, &mut to, want)?;
        if copied < want {
            return Err(invalid(format!(
                "{} holds {copied} events past {tail_start}, the base copy needs {want}",
                tail_file.name
            )));
        }
        to.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    }
    files.push(manifest_entry(dest, ACTIVE_NAME)?);
    write_synced(&dest.join(HEAD_NAME), tail_start.to_string().as_bytes())?;
    files.push(manifest_entry(dest, HEAD_NAME)?);
    Ok(files)
}

/// The physical path `path` names now, without creating anything: its
/// deepest existing ancestor canonicalized, with the not-yet-created tail
/// appended.
fn resolve_physical(path: &Path) -> io::Result<PathBuf> {
    let abs = std::path::absolute(path)?;
    let mut existing = abs.as_path();
    let mut tail = Vec::new();
    loop {
        match fs::canonicalize(existing) {
            Ok(mut real) => {
                for part in tail.iter().rev() {
                    real.push(part);
                }
                return Ok(real);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let (Some(name), Some(parent)) = (existing.file_name(), existing.parent()) else {
                    return Err(e);
                };
                tail.push(name.to_os_string());
                existing = parent;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Refuses a destination equal to or beneath any directory the copy reads (the
/// journal directory or an external source): copying into one would make the
/// copy read its own output. Canonical paths cover symlink aliases.
fn reject_nested_dest(dest: &Path, read_dirs: &[PathBuf]) -> io::Result<()> {
    let dest = resolve_physical(dest)?;
    for source in read_dirs {
        let Ok(source) = fs::canonicalize(source) else {
            continue;
        };
        if dest.starts_with(&source) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "base copy destination {} lies inside the copied source {}",
                    dest.display(),
                    source.display()
                ),
            ));
        }
    }
    Ok(())
}

fn file_name(path: &Path) -> io::Result<String> {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .ok_or_else(|| invalid(format!("{} has no file name", path.display())))
}

/// The read-model cursor recorded in a (copied) read-model database.
pub fn exported_position(db: &Path) -> io::Result<u64> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| io::Error::other(e.to_string()))?;
    exported_position_in(&conn)
}

fn exported_position_in(conn: &Connection) -> io::Result<u64> {
    let v: i64 = conn
        .query_row(
            "SELECT v FROM meta WHERE k = 'exported_position'",
            [],
            |r| r.get(0),
        )
        .or_else(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Ok(0),
            e => Err(io::Error::other(e.to_string())),
        })?;
    Ok(u64::try_from(v).unwrap_or(0))
}

/// Claims `dest` for one copy: the in-progress marker is created exclusively
/// (a copy already running there holds it), then the directory is rechecked
/// under the claim, so a contender that passed the early emptiness check and
/// resumes after another copy finished (and removed its marker) still finds
/// that copy's files and backs off. The claim is held until publication.
fn claim_dest(dest: &Path) -> io::Result<()> {
    fs::create_dir_all(dest)?;
    let marker = dest.join(IN_PROGRESS_NAME);
    let not_empty = || {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("base copy destination {} is not empty", dest.display()),
        )
    };
    let f = match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
    {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Err(not_empty()),
        Err(e) => return Err(e),
    };
    f.sync_all()?;
    drop(f);
    seglog::fsync_dir(dest)?;
    let mut others = false;
    for entry in fs::read_dir(dest)? {
        if entry?.file_name() != IN_PROGRESS_NAME {
            others = true;
            break;
        }
    }
    if others {
        // Ours alone: no other copy can hold the marker while we do.
        let _ = fs::remove_file(&marker);
        let _ = seglog::fsync_dir(dest);
        return Err(not_empty());
    }
    restrict_dest(dest)
}

/// Removes the base copy at `dir`, whole or cut off, with the directory.
///
/// A directory is only known to hold a base copy by its manifest or its
/// in-progress marker, so one of them must outlive every other entry: the
/// marker is durable before the first entry goes and is the last to go. A
/// removal cut off anywhere (process kill or power loss) then leaves a
/// cut-off copy that can be removed again, never files nobody may delete.
///
/// Nothing is written or deleted through a link: if `dir` is one, only the
/// link goes, and a marker that is already there is not truncated.
pub fn remove_base_copy(dir: &Path) -> io::Result<()> {
    // Without a trailing slash, which would follow a link.
    let dir = dir.components().as_path();
    if fs::symlink_metadata(dir)?.is_symlink() {
        fs::remove_dir_all(dir)?;
        return seglog::fsync_dir(parent_dir_of(dir));
    }
    let marker = dir.join(IN_PROGRESS_NAME);
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&marker)?
        .sync_all()?;
    seglog::fsync_dir(dir)?;
    persisted("stale copy marked")?;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name() == IN_PROGRESS_NAME {
            continue;
        }
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
        persisted("stale entry removed")?;
    }
    seglog::fsync_dir(dir)?;
    persisted("stale copy emptied")?;
    fs::remove_file(&marker)?;
    seglog::fsync_dir(dir)?;
    persisted("stale copy unmarked")?;
    fs::remove_dir(dir)?;
    seglog::fsync_dir(parent_dir_of(dir))
}

/// Makes `dest` private to its owner before any copied data is written: the
/// copy holds process variables and history, and a directory created under
/// the process umask (or a pre-existing empty one) may be readable by other
/// local users. Every copied file lives beneath it.
#[cfg(unix)]
fn restrict_dest(dest: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(dest, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn restrict_dest(_dest: &Path) -> io::Result<()> {
    Ok(())
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = File::create(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

fn sha256_file(path: &Path) -> io::Result<(u64, String)> {
    let mut f = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 16];
    let mut bytes = 0u64;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        bytes += n as u64;
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    Ok((bytes, hex))
}

fn manifest_entry(root: &Path, rel: &str) -> io::Result<ManifestFile> {
    // Every copied file passes here once it is written and synced.
    persisted("copied file")?;
    let (bytes, sha256) = sha256_file(&root.join(rel))?;
    Ok(ManifestFile {
        path: rel.to_string(),
        bytes,
        sha256,
    })
}

fn write_manifest(dest: &Path, manifest: &Manifest) -> io::Result<()> {
    seglog::fsync_dir(dest)?;
    let json = serde_json::to_vec_pretty(manifest).map_err(|e| invalid(e.to_string()))?;
    let tmp = dest.join(format!("{MANIFEST_NAME}.tmp"));
    {
        let mut w = BufWriter::new(File::create(&tmp)?);
        w.write_all(&json)?;
        w.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    }
    fs::rename(&tmp, dest.join(MANIFEST_NAME))?;
    seglog::fsync_dir(dest)
}

/// Why a base copy was refused.
#[derive(Debug)]
pub enum BaseCopyError {
    /// The in-progress marker is present, or there is no manifest: the copy
    /// never finished.
    Incomplete,
    /// A file is missing or does not match the manifest, or the manifest
    /// itself is unreadable.
    Corrupt(String),
    /// The copy is intact but cannot be adopted as configured (its read
    /// model's history-archive provenance cannot be translated, or the node is
    /// configured with other stores than the copied ones).
    Adoption(String),
    Io(io::Error),
}

impl std::fmt::Display for BaseCopyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Incomplete => write!(
                f,
                "base copy is incomplete ({IN_PROGRESS_NAME} present or no {MANIFEST_NAME})"
            ),
            Self::Corrupt(what) => write!(f, "base copy is corrupt: {what}"),
            Self::Adoption(what) => write!(f, "base copy cannot be adopted: {what}"),
            Self::Io(e) => write!(f, "base copy could not be read: {e}"),
        }
    }
}

impl std::error::Error for BaseCopyError {}

impl From<BaseCopyError> for io::Error {
    fn from(e: BaseCopyError) -> Self {
        match e {
            BaseCopyError::Io(e) => e,
            other => io::Error::new(io::ErrorKind::InvalidData, other),
        }
    }
}

/// Checks a base copy against its manifest: every listed file present with
/// the recorded size and SHA-256, the read model at the base position, and
/// its full history digest equal to the one the source recorded (#4397).
pub fn verify_base_copy(dir: &Path) -> Result<Manifest, BaseCopyError> {
    if own_metadata(&dir.join(IN_PROGRESS_NAME))?.is_some() {
        return Err(BaseCopyError::Incomplete);
    }
    let raw = read_own_file(dir, MANIFEST_NAME)?.ok_or(BaseCopyError::Incomplete)?;
    let manifest: Manifest = serde_json::from_slice(&raw)
        .map_err(|e| BaseCopyError::Corrupt(format!("manifest: {e}")))?;
    if manifest.version != MANIFEST_VERSION {
        return Err(BaseCopyError::Corrupt(format!(
            "manifest version {} (this build reads {MANIFEST_VERSION})",
            manifest.version
        )));
    }
    reject_unlisted(dir, &manifest)?;
    for file in &manifest.files {
        let path = dir.join(&file.path);
        let (bytes, sha) = match sha256_file(&path) {
            Ok(v) => v,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(BaseCopyError::Corrupt(format!("{} is missing", file.path)));
            }
            Err(e) => return Err(BaseCopyError::Io(e)),
        };
        if bytes != file.bytes || sha != file.sha256 {
            return Err(BaseCopyError::Corrupt(format!(
                "{} does not match the manifest",
                file.path
            )));
        }
    }
    let r = exported_position(&dir.join("read-model.sqlite")).map_err(BaseCopyError::Io)?;
    if r != manifest.read_model_position
        || r != manifest.base_position
        || manifest.snapshot_covered > manifest.base_position
        || manifest.first_retained_event > manifest.snapshot_covered
    {
        return Err(BaseCopyError::Corrupt(format!(
            "positions disagree: read model {r}, manifest B={} R={} C={} first={}",
            manifest.base_position,
            manifest.read_model_position,
            manifest.snapshot_covered,
            manifest.first_retained_event
        )));
    }
    let Some(digest) = manifest.read_model_digest.as_ref() else {
        return Err(BaseCopyError::Corrupt(
            "the manifest records no read-model digest (a copy taken by an older release); \
             take a new base copy"
                .into(),
        ));
    };
    history_digest::check_copy(&dir.join("read-model.sqlite"), digest)
        .map_err(|e| BaseCopyError::Corrupt(format!("read-model digest: {e}")))?;
    Ok(manifest)
}

/// Root-level names a copy may hold without the manifest listing them: the
/// manifest itself, the files adoption and recovery write next to it, and the
/// data-directory lock attach holds through recovery (the running process's,
/// never read by recovery or the stores).
const RESERVED_NAMES: [&str; 4] = [
    MANIFEST_NAME,
    ADOPTING_TMP_NAME,
    RECOVERING_NAME,
    crate::basecopy_transfer::DATA_DIR_LOCK_NAME,
];

/// Refuses any file in the copy the manifest does not list (other than
/// [`RESERVED_NAMES`]): recovery and the stores read whatever is on disk (an
/// extra journal segment or snapshot, a SQLite WAL or rollback journal), so an
/// unlisted file could change the recovered state without failing the
/// checksums. Directories are walked; `external/` holds listed files only.
/// Every file, reserved or listed, must be the copy's own
/// ([`require_own_file`]).
fn reject_unlisted(dir: &Path, manifest: &Manifest) -> Result<(), BaseCopyError> {
    let listed: std::collections::BTreeSet<&str> =
        manifest.files.iter().map(|f| f.path.as_str()).collect();
    let mut stack = vec![(dir.to_path_buf(), String::new())];
    while let Some((at, prefix)) = stack.pop() {
        for entry in fs::read_dir(&at).map_err(BaseCopyError::Io)? {
            let entry = entry.map_err(BaseCopyError::Io)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let rel = format!("{prefix}{name}");
            let ty = entry.file_type().map_err(BaseCopyError::Io)?;
            if ty.is_dir() && (!prefix.is_empty() || name == "external") {
                stack.push((entry.path(), format!("{rel}/")));
                continue;
            }
            let reserved = prefix.is_empty() && RESERVED_NAMES.contains(&name.as_str());
            if !reserved && (ty.is_dir() || !listed.contains(rel.as_str())) {
                return Err(BaseCopyError::Corrupt(format!(
                    "{rel} is not listed in the manifest"
                )));
            }
            // Does not follow a symlink.
            require_own_file(&rel, &entry.metadata().map_err(BaseCopyError::Io)?)?;
        }
    }
    Ok(())
}

/// Refuses a file of the copy that is, or may be, another directory's file
/// too: anything but a regular file and, on Unix, a file with more than one
/// hard link (#4382). Checksums follow either link, so a link to the source's
/// journal would verify and then be appended to by the restored node, and
/// adoption would write its marker through a linked staging file. The copy
/// tool only writes fresh files. Off Unix std exposes no link count.
fn require_own_file(rel: &str, meta: &fs::Metadata) -> Result<(), BaseCopyError> {
    if !meta.file_type().is_file() {
        return Err(BaseCopyError::Corrupt(format!(
            "{rel} is not a regular file"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 {
            return Err(BaseCopyError::Corrupt(format!(
                "{rel} has more than one hard link; copy the directory without preserving hard \
                 links"
            )));
        }
    }
    Ok(())
}

/// Reads the control file `name` at the root of the copy `dir`, or `None`
/// when there is none. The file is checked ([`require_own_file`]) before it is
/// opened: a link to a pipe or device must be refused, not read, and these
/// files are read before [`reject_unlisted`] walks the directory.
pub(crate) fn read_own_file(dir: &Path, name: &str) -> Result<Option<Vec<u8>>, BaseCopyError> {
    let path = dir.join(name);
    let Some(meta) = own_metadata(&path)? else {
        return Ok(None);
    };
    require_own_file(name, &meta)?;
    fs::read(&path).map(Some).map_err(BaseCopyError::Io)
}

/// The metadata of `path` itself, not of a link's target; `None` when there is
/// no such name. Unlike [`Path::exists`], a dangling link counts as present and
/// an unreadable path is an error, so neither skips a check.
fn own_metadata(path: &Path) -> Result<Option<fs::Metadata>, BaseCopyError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(BaseCopyError::Io(e)),
    }
}

/// Verifies and adopts a base copy ([`startup_check`]), then recovers its
/// engine with the normal [`recover`](seglog::recover) and checks the journal
/// ends at `B`.
pub fn recover_base_copy(
    dir: &Path,
    archive: Option<&ArchiveBinding>,
) -> io::Result<(Engine, SegRecovery, Manifest)> {
    let manifest = verify_base_copy(dir)?;
    // Recovery may rewrite the snapshot and prune cold files (a format
    // migration), so adopt (retiring the manifest) first, as a normal start does.
    startup_check(dir, archive)?;
    let (engine, recovery) = seglog::recover(dir)?;
    if recovery.total_events != manifest.base_position {
        return Err(invalid(format!(
            "recovered journal ends at {}, the base copy was taken at {}",
            recovery.total_events, manifest.base_position
        )));
    }
    Ok((engine, recovery, manifest))
}

/// Writes the committed state of the SQLite store `src` to `dst` (a test
/// reference: called under the copy barrier, it is the store at `B`).
pub fn reference_copy(src: &Path, dst: &Path) -> io::Result<()> {
    let conn = Connection::open_with_flags(src, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| io::Error::other(e.to_string()))?;
    conn.execute("VACUUM INTO ?1", [dst.to_string_lossy()])
        .map_err(|e| io::Error::other(e.to_string()))?;
    Ok(())
}

/// The history archive a starting node is configured with: its directory
/// and the id the node derives for it (the id its read model binds to).
#[derive(Clone, Debug)]
pub struct ArchiveBinding {
    pub dir: PathBuf,
    pub id: u64,
}

/// The adoption marker's content ([`ADOPTING_NAME`]).
#[derive(Serialize, Deserialize)]
struct Adopting {
    source_history_archive_id: u64,
}

/// The startup check (#4329): run before any store in `dir` is opened. A
/// directory holding the in-progress marker is a cut-off copy and is refused;
/// one holding a manifest is a base copy that has not started yet and must
/// match it, and is then adopted: its manifest is retired before any store is
/// opened, and the history-archive provenance of its read model is translated
/// from the source's archive to the copied one (`archive`, the archive this
/// node is configured with). Any other directory passes (an ordinary node
/// directory, or a copy already adopted by an earlier start, even one that
/// crashed).
///
/// Adoption is repeatable: the [`ADOPTING_NAME`] marker is written before the
/// manifest is retired and removed after the translation commits, so a start
/// that crashes in between translates again (an id already translated counts
/// as done). The source's data is never touched.
pub fn startup_check(dir: &Path, archive: Option<&ArchiveBinding>) -> Result<(), BaseCopyError> {
    if own_metadata(&dir.join(IN_PROGRESS_NAME))?.is_some() {
        return Err(BaseCopyError::Incomplete);
    }
    let marker = dir.join(ADOPTING_NAME);
    let pending = match read_own_file(dir, ADOPTING_NAME)? {
        Some(raw) => Some(
            serde_json::from_slice::<Adopting>(&raw)
                .map_err(|e| BaseCopyError::Corrupt(format!("{ADOPTING_NAME}: {e}")))?
                .source_history_archive_id,
        ),
        None => None,
    };
    let source_id = match pending {
        // The copy was verified before the marker was written.
        Some(id) => Some(id),
        None => {
            if own_metadata(&dir.join(MANIFEST_NAME))?.is_none() {
                return Ok(());
            }
            let manifest = verify_base_copy(dir)?;
            if let Some(id) = manifest.source_history_archive_id {
                let json = serde_json::to_vec(&Adopting {
                    source_history_archive_id: id,
                })
                .map_err(|e| BaseCopyError::Io(invalid(e.to_string())))?;
                let tmp = dir.join(ADOPTING_TMP_NAME);
                write_synced(&tmp, &json).map_err(BaseCopyError::Io)?;
                persisted("adoption marker staged").map_err(BaseCopyError::Io)?;
                fs::rename(&tmp, &marker).map_err(BaseCopyError::Io)?;
                seglog::fsync_dir(dir).map_err(BaseCopyError::Io)?;
                persisted("adoption marker").map_err(BaseCopyError::Io)?;
            }
            manifest.source_history_archive_id
        }
    };
    // Verified: retire the check now, before any store is opened. Opening a
    // copied store changes its bytes, so a crash later in this start must not
    // leave a manifest that every following start would refuse.
    retire_startup_check(dir).map_err(BaseCopyError::Io)?;
    persisted("manifest retired").map_err(BaseCopyError::Io)?;
    if let Some(source_id) = source_id {
        adopt_history_archive(dir, source_id, archive)?;
        persisted("archive provenance translated").map_err(BaseCopyError::Io)?;
        fs::remove_file(&marker).map_err(BaseCopyError::Io)?;
        seglog::fsync_dir(dir).map_err(BaseCopyError::Io)?;
        persisted("adoption marker removed").map_err(BaseCopyError::Io)?;
    }
    Ok(())
}

/// The parts of a starting node's configuration that decide which stores it
/// opens. A base copy is taken from, and opens only as, a single node with one
/// partition on the segmented journal.
#[derive(Clone, Copy, Debug)]
pub struct StoreLayout {
    pub segmented: bool,
    pub partitions: usize,
    pub single_node: bool,
}

/// Refuses to adopt the copy in `dir` unless the node is configured with the
/// copy's own stores (#4329): the journal in `dir`, and `dir`'s
/// `read-model.sqlite`. Any other read-model path would open an empty store
/// and leave the copied one, and the terminal archive beside it, unread, so
/// completed history would be gone without an error. The node must also run
/// the segmented journal: the legacy one reads neither the copied snapshot nor
/// the sealed segments, so it would start an emptier engine and reset the
/// copied projection to match. Several partitions, or a multi-node cluster,
/// open other read-model files than the copied one. Run before
/// [`startup_check`], which retires the manifest; a directory holding no copy
/// awaiting adoption passes (one that took over is checked with
/// [`check_layout`] when it is locked).
pub fn check_store_paths(
    dir: &Path,
    journal: Option<&Path>,
    read_model: Option<&Path>,
    layout: StoreLayout,
) -> Result<(), BaseCopyError> {
    if own_metadata(&dir.join(MANIFEST_NAME))?.is_none()
        && own_metadata(&dir.join(ADOPTING_NAME))?.is_none()
    {
        return Ok(());
    }
    check_stores(dir, journal, read_model, layout)
}

/// The checks of [`check_store_paths`] for a directory that takes over from
/// its source (#4333), whether or not its copy was adopted already: an attach
/// adopts it, so there is no manifest left. When the source handed over a
/// local document store, the node must also serve that one (#4548), so
/// `documents` is its configured document directory.
pub fn check_layout(
    dir: &Path,
    journal: Option<&Path>,
    read_model: Option<&Path>,
    layout: StoreLayout,
    documents: Option<&Path>,
) -> Result<(), BaseCopyError> {
    check_stores(dir, journal, read_model, layout)?;
    let own = documents_dir(dir);
    // The handover record, not the directory alone, says a store was handed
    // over: one moved away must not let the node serve without it.
    let record = crate::handover::load(dir).map_err(BaseCopyError::Io)?;
    if record.is_some_and(|r| r.took_documents()) {
        existing_documents_dir(dir).map_err(|e| BaseCopyError::Adoption(e.to_string()))?;
    }
    let present = own.try_exists().map_err(BaseCopyError::Io)?;
    if present && !documents.is_some_and(|d| same_dir(d, &own)) {
        return Err(BaseCopyError::Adoption(format!(
            "the configured document store is {}; it must be the handed-over one: set \
             NANOBPM_DOCUMENT_STORE=local and NANOBPM_DOCUMENT_STORE_PATH={}",
            documents.map_or_else(|| "in memory".to_string(), |p| p.display().to_string()),
            own.display()
        )));
    }
    Ok(())
}

fn check_stores(
    dir: &Path,
    journal: Option<&Path>,
    read_model: Option<&Path>,
    layout: StoreLayout,
) -> Result<(), BaseCopyError> {
    if !layout.segmented {
        return Err(BaseCopyError::Adoption(
            "NANOBPMN_JOURNAL_SEGMENTED=0 selects the legacy journal, which cannot read the \
             copy's snapshot and segments; unset it (or set it to 1)"
                .to_string(),
        ));
    }
    if layout.partitions != 1 || !layout.single_node {
        return Err(BaseCopyError::Adoption(format!(
            "the node is configured with {} partition(s) in a {} cluster; a base copy starts \
             only as a single node with one partition (NANOBPMN_PARTITIONS, NANOBPMN_NODES)",
            layout.partitions,
            if layout.single_node {
                "single-node"
            } else {
                "multi-node"
            },
        )));
    }
    let in_copy = |path: &Path| same_dir(parent_dir(path), dir);
    if !journal.is_some_and(in_copy) {
        return Err(BaseCopyError::Adoption(format!(
            "the configured journal is {}; it must be in the copy's directory {}",
            journal.map_or_else(|| "not set".to_string(), |p| p.display().to_string()),
            dir.display()
        )));
    }
    // By name as well as directory: the terminal archive is found beside the
    // read model from the configured path.
    let own = |p: &Path| in_copy(p) && p.file_name().is_some_and(|n| n == "read-model.sqlite");
    if !read_model.is_some_and(own) {
        return Err(BaseCopyError::Adoption(format!(
            "the configured read model is {}; it must be the copied {}",
            read_model.map_or_else(|| "not set".to_string(), |p| p.display().to_string()),
            dir.join("read-model.sqlite").display()
        )));
    }
    Ok(())
}

/// The directory holding `path` (`.` for a bare file name).
pub fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

/// Translates the read model's history-archive provenance of the copy in
/// `dir` from the source archive `source_id` to the configured `archive`,
/// which must be the copy's own `external/history-archive`. With no
/// provenance recorded there is nothing to translate.
fn adopt_history_archive(
    dir: &Path,
    source_id: u64,
    archive: Option<&ArchiveBinding>,
) -> Result<(), BaseCopyError> {
    let db = dir.join("read-model.sqlite");
    let stored = nanobpmn_read_model::instance_history_archive_provenance(&db)
        .map_err(|e| BaseCopyError::Io(io::Error::other(e.to_string())))?;
    if stored.iter().all(Option::is_none) {
        return Ok(());
    }
    let copied = dir.join("external").join(HISTORY_ARCHIVE_LABEL);
    let configured = archive.filter(|a| same_dir(&a.dir, &copied));
    let Some(binding) = configured else {
        return Err(BaseCopyError::Adoption(format!(
            "its read model names the source node's history archive; configure the history              archive directory as the copied archive {} (configured: {})",
            copied.display(),
            archive.map_or_else(|| "none".to_string(), |a| a.dir.display().to_string())
        )));
    };
    nanobpmn_read_model::translate_instance_history_archive_provenance(&db, source_id, binding.id)
        .map(|_| ())
        .map_err(|e| match e {
            nanobpmn_read_model::ArchiveProvenanceError::UnknownArchive { .. } => {
                BaseCopyError::Adoption(e.to_string())
            }
            nanobpmn_read_model::ArchiveProvenanceError::Sqlite(e) => {
                BaseCopyError::Io(io::Error::other(e.to_string()))
            }
        })
}

/// Retires the startup check of a verified base copy: from then on its files
/// change, so the manifest no longer describes them.
fn retire_startup_check(dir: &Path) -> io::Result<()> {
    match fs::remove_file(dir.join(MANIFEST_NAME)) {
        Ok(()) => seglog::fsync_dir(dir),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub mod history_digest;

#[cfg(test)]
pub(crate) mod tests;
