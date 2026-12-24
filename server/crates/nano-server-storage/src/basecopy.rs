//! Consistent offline base copy of a running single node (ADR 0074 sections 2
//! and 3, issue #4329).
//!
//! A base copy is a directory that a standby can start from with the normal
//! [`recover`](crate::seglog::recover) path. It is taken from a live node
//! without stopping it:
//!
//! 1. The caller holds the journal directory's
//!    [`CheckpointPermit`](crate::seglog::CheckpointPermit), so no checkpoint
//!    and no compaction runs for the whole copy (the compaction hold). The
//!    newest snapshot and every journal segment from that snapshot onwards
//!    therefore stay on disk until the copy has read them.
//! 2. Every SQLite store is copied with the SQLite online backup API in ONE
//!    step, which is one read transaction: the copy is the store exactly as one
//!    commit left it. A job the background archiver moves from `jobs` to
//!    `jobs_cold` is in exactly one of the two tables of that commit, so the
//!    copy can neither lose it nor hold it twice.
//! 3. The read-model shard's cursor `R` (its `exported_position` in the backed
//!    up file) becomes the base position `B`. The journal is copied up to
//!    exactly `B`: whole sealed segments that end at or below `B` byte for byte,
//!    and the remainder re-encoded record by record into the copy's active
//!    segment. The engine state of the copy is the newest snapshot (covering
//!    `C <= R`) plus the journal events `[C, B)`, so engine state and read
//!    model agree at `B` when the copy starts.
//! 4. Every copied file gets a SHA-256 and a size in the manifest, written
//!    LAST with an atomic rename. [`verify_base_copy`] refuses a copy without a
//!    manifest (incomplete) or with a file that does not match it (corrupt).
//!
//! The data-directory inventory ([`classify`]) names what happens to every
//! file the node writes. A file it does not know fails the copy, so a new
//! durable file cannot silently stay behind on the source.
//!
//! Scope: the single-partition segmented layout. The multi-partition layout
//! (`msnapshot.bin`, `*.ppmeta`) is refused; see ADR 0074 step I2.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use nanobpmn_engine_core::{Engine, encode_record_json};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::seglog::{
    self, ACTIVE_NAME, CheckpointPermit, HEAD_NAME, INCARNATION_NAME, MULTI_SNAP_NAME,
    PP_META_SUFFIX, PPHEAD_NAME, RESEED_PENDING_PREFIX, SegRecovery, SegShared, UNIQUE_TMP_INFIX,
};

/// The manifest file of a base copy. Its presence marks a complete copy.
pub const MANIFEST_NAME: &str = "base-copy.manifest.json";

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
    if name.contains(UNIQUE_TMP_INFIX) || name.ends_with(".tmp") {
        return Some(Transient);
    }
    if name == MANIFEST_NAME {
        return Some(Regenerated);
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
    if name.starts_with(RESEED_PENDING_PREFIX) {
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
    if name == "raft" || name == "external" || name.ends_with(".promotion-formed-epoch") {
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
    /// The read-model shard's cursor `R` in the copy (`== B`).
    pub read_model_position: u64,
    pub files: Vec<ManifestFile>,
}

/// Additional directories to copy (document store, history archive): name in
/// the copy (`external/<name>`) and source directory.
#[derive(Clone, Debug, Default)]
pub struct BaseCopyOptions {
    pub external: Vec<(String, PathBuf)>,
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
/// `shared` into `dest` (absent or empty). The caller proves it holds the
/// directory's checkpoint gate with `permit`, so no checkpoint or compaction
/// runs during the copy.
///
/// The read model must have projected at least the newest snapshot's coverage
/// (`R >= C`); the caller waits for that before calling (a `R < C` copy is
/// refused, never produced).
pub fn create_base_copy(
    shared: &SegShared,
    permit: &CheckpointPermit,
    dest: &Path,
    opts: &BaseCopyOptions,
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
    let src = shared.dir.as_path();
    // Validate before creating anything: a refused nested destination must
    // leave no directory behind inside a source.
    reject_nested_dest(dest, src, &opts.external)?;
    prepare_dest(dest)?;

    // 1. Inventory: every file must be classified, none may be refused.
    let mut sqlite = Vec::new();
    let mut copied = Vec::new();
    let mut names: Vec<String> = Vec::new();
    for entry in fs::read_dir(src)? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    let mut unknown = Vec::new();
    for name in &names {
        match classify(name) {
            None => unknown.push(name.clone()),
            Some(Disposition::Refused) => {
                return Err(io::Error::other(format!(
                    "base copy refused: {name} is present (a repair is pending or the layout is \
                     multi-partition)"
                )));
            }
            Some(Disposition::Sqlite) => sqlite.push(name.clone()),
            Some(Disposition::Copied) => copied.push(name.clone()),
            Some(_) => {}
        }
    }
    if !unknown.is_empty() {
        return Err(io::Error::other(format!(
            "base copy refused: the data-directory inventory does not classify {unknown:?}"
        )));
    }

    let mut files = Vec::new();

    // 2. The newest snapshot, C. Unchanged while the permit is held.
    let snapshot = names
        .iter()
        .filter_map(|n| seglog::is_snap_file(n).map(|c| (c, n.clone())))
        .max_by_key(|(c, _)| *c);
    let covered = snapshot.as_ref().map_or(0, |(c, _)| *c);

    // 3. The read model: backed up first, its cursor R becomes B.
    let read_model = "read-model.sqlite";
    if !sqlite.iter().any(|n| n == read_model) {
        return Err(io::Error::other(
            "base copy needs a durable read model (read-model.sqlite)",
        ));
    }
    backup_sqlite(&src.join(read_model), &dest.join(read_model))?;
    let r = exported_position(&dest.join(read_model))?;
    if r < covered {
        return Err(io::Error::other(format!(
            "base copy: the read model has projected {r} events, fewer than the snapshot covers \
             ({covered}); retry once the exporter has caught up"
        )));
    }
    let total = shared.total_events.load(Ordering::Acquire);
    if r > total {
        return Err(invalid(format!(
            "read model cursor {r} is past the durable journal end {total}"
        )));
    }
    let base = r;
    files.push(manifest_entry(dest, read_model)?);
    // The terminal archive and the variable stores after the read model: each
    // is consistent on its own (see the module doc and ADR 0074 section 2).
    for name in &sqlite {
        if name != read_model {
            backup_sqlite(&src.join(name), &dest.join(name))?;
            files.push(manifest_entry(dest, name)?);
        }
    }

    // 4. Snapshot, cold archive and journal up to B.
    if let Some((_, name)) = &snapshot {
        copy_file(&src.join(name), &dest.join(name))?;
        files.push(manifest_entry(dest, name)?);
    }
    for name in &names {
        if seglog::is_cold_file(name).is_some() {
            copy_file(&src.join(name), &dest.join(name))?;
            files.push(manifest_entry(dest, name)?);
        }
    }
    files.extend(copy_journal(shared, dest, covered, base)?);

    // 5. Small durable files copied as they are.
    for name in &copied {
        copy_file(&src.join(name), &dest.join(name))?;
        files.push(manifest_entry(dest, name)?);
    }

    // 6. External directories (document store, history archive).
    for (label, dir) in &opts.external {
        files.extend(copy_tree(dir, dest, &format!("external/{label}"))?);
    }

    let manifest = Manifest {
        version: MANIFEST_VERSION,
        base_position: base,
        snapshot_covered: covered,
        read_model_position: r,
        files,
    };
    write_manifest(dest, &manifest)?;
    Ok(manifest)
}

/// Refuses a destination equal to or beneath any directory the copy reads (the
/// journal directory or an external source): copying into one would make the
/// copy read its own output. Canonical paths cover symlink aliases.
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

fn reject_nested_dest(dest: &Path, src: &Path, external: &[(String, PathBuf)]) -> io::Result<()> {
    let dest = resolve_physical(dest)?;
    let sources = std::iter::once(src).chain(external.iter().map(|(_, d)| d.as_path()));
    for source in sources {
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

fn prepare_dest(dest: &Path) -> io::Result<()> {
    if dest.exists() && fs::read_dir(dest)?.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("base copy destination {} is not empty", dest.display()),
        ));
    }
    fs::create_dir_all(dest)
}

/// Copies the journal events `[C, B)` into `dest`: whole sealed segments that
/// end at or below `B` byte for byte, the rest re-encoded into the copy's
/// active segment.
fn copy_journal(
    shared: &SegShared,
    dest: &Path,
    covered: u64,
    base: u64,
) -> io::Result<Vec<ManifestFile>> {
    let mut files = Vec::new();
    let sealed = shared
        .sealed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    // The segments the copy needs: every one that holds an event in [C, B).
    let needed: Vec<_> = sealed
        .iter()
        .filter(|s| s.end > covered && s.start < base)
        .cloned()
        .collect();
    let first = needed.first().map(|s| s.start);
    let mut cursor = match first {
        Some(start) => start,
        None => shared.active_start.load(Ordering::Acquire).min(base),
    };
    if cursor > covered && base > covered {
        return Err(invalid(format!(
            "journal events [{covered}, {cursor}) are no longer on disk; the base copy cannot \
             be taken (was compaction held?)"
        )));
    }
    let mut tail: Vec<String> = Vec::new();
    for seg in &needed {
        if seg.start != cursor {
            return Err(invalid(format!(
                "journal gap before segment at {} (expected {cursor})",
                seg.start
            )));
        }
        if seg.end <= base {
            let name = file_name(&seg.path)?;
            copy_file(&seg.path, &dest.join(&name))?;
            files.push(manifest_entry(dest, &name)?);
        } else {
            let records = seglog::read_segment_records(&seg.path)?;
            tail.extend(encode(&records, base.saturating_sub(seg.start))?);
        }
        cursor = seg.end.min(base);
    }
    let active_start_of_copy = if needed.iter().any(|s| s.end > base) {
        needed
            .iter()
            .find(|s| s.end > base)
            .map_or(cursor, |s| s.start)
    } else {
        cursor
    };
    if cursor < base {
        // The rest is in the live active segment. Read it through one open file
        // handle whose start index did not move while it was opened: a seal
        // renames the file, but the open handle keeps the content.
        let records = read_active_from(shared, cursor, dest)?;
        let want = base.saturating_sub(cursor);
        if (records.len() as u64) < want {
            return Err(invalid(format!(
                "active segment holds {} events past {cursor}, the base copy needs {want}",
                records.len()
            )));
        }
        tail.extend(encode(&records, want)?);
    }
    // The copy's active segment, and the head naming where it starts (needed
    // when no sealed segment precedes it).
    write_synced(&dest.join(ACTIVE_NAME), tail.concat().as_bytes())?;
    files.push(manifest_entry(dest, ACTIVE_NAME)?);
    let has_sealed_copy = needed.iter().any(|s| s.end <= base);
    if !has_sealed_copy {
        write_synced(
            &dest.join(HEAD_NAME),
            active_start_of_copy.to_string().as_bytes(),
        )?;
        files.push(manifest_entry(dest, HEAD_NAME)?);
    }
    Ok(files)
}

/// Reads the live active segment's records from absolute index `from` on.
fn read_active_from(
    shared: &SegShared,
    from: u64,
    scratch: &Path,
) -> io::Result<Vec<nanobpmn_engine_core::Record>> {
    for _ in 0..64 {
        let start = shared.active_start.load(Ordering::Acquire);
        if start > from {
            // Sealed meanwhile: the events are in a sealed segment now.
            let sealed = shared
                .sealed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let mut out = Vec::new();
            for seg in sealed.iter().filter(|s| s.end > from) {
                let records = seglog::read_segment_records(&seg.path)?;
                let skip = from.saturating_sub(seg.start) as usize;
                out.extend(records.into_iter().skip(skip));
            }
            if out.is_empty() {
                continue;
            }
            return Ok(out);
        }
        // Snapshot the file through a private copy taken with an open handle,
        // then confirm the start did not move under it.
        let mut bytes = Vec::new();
        match File::open(&shared.active_path) {
            Ok(mut f) => {
                f.read_to_end(&mut bytes)?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if shared.active_start.load(Ordering::Acquire) != start {
            continue;
        }
        let tmp = tempfile_in(scratch)?;
        fs::write(&tmp, &bytes)?;
        let records = seglog::read_segment_records(&tmp);
        let _ = fs::remove_file(&tmp);
        let skip = from.saturating_sub(start) as usize;
        return Ok(records?.into_iter().skip(skip).collect());
    }
    Err(io::Error::other(
        "the active journal segment kept rotating during the base copy",
    ))
}

fn tempfile_in(dir: &Path) -> io::Result<PathBuf> {
    let name = format!(
        "base-copy-active{UNIQUE_TMP_INFIX}{}.tmp",
        std::process::id()
    );
    Ok(dir.join(name))
}

fn encode(records: &[nanobpmn_engine_core::Record], take: u64) -> io::Result<Vec<String>> {
    let take = usize::try_from(take)
        .unwrap_or(usize::MAX)
        .min(records.len());
    let mut out = Vec::with_capacity(take);
    for record in &records[..take] {
        let mut line = encode_record_json(&record.event, record.operation_reference)
            .map_err(|e| invalid(e.to_string()))?;
        line.push('\n');
        out.push(line);
    }
    Ok(out)
}

fn file_name(path: &Path) -> io::Result<String> {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .ok_or_else(|| invalid(format!("{} has no file name", path.display())))
}

/// Copies a live SQLite database with the online backup API in one step (one
/// read transaction), so the copy is one committed state of the source.
pub fn backup_sqlite(src: &Path, dst: &Path) -> io::Result<()> {
    let to_io = |e: rusqlite::Error| io::Error::other(format!("{}: {e}", src.display()));
    let from = Connection::open_with_flags(
        src,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(to_io)?;
    from.busy_timeout(Duration::from_secs(30)).map_err(to_io)?;
    let mut to = Connection::open(dst).map_err(to_io)?;
    {
        let backup = rusqlite::backup::Backup::new(&from, &mut to).map_err(to_io)?;
        // -1 pages: the whole database in ONE step, so the copy is one read
        // transaction of the source (one committed state). In WAL mode that
        // read does not block the source's writers. A busy source is retried.
        let mut done = false;
        for _ in 0..3000 {
            match backup.step(-1).map_err(to_io)? {
                rusqlite::backup::StepResult::Done => {
                    done = true;
                    break;
                }
                _ => std::thread::sleep(Duration::from_millis(10)),
            }
        }
        if !done {
            return Err(io::Error::other(format!(
                "{}: the online backup did not complete",
                src.display()
            )));
        }
    }
    // A self-contained file: no WAL beside it in the copy.
    to.pragma_update(None, "journal_mode", "DELETE")
        .map_err(to_io)?;
    drop(to);
    // A writable handle: Windows refuses `sync_all` on a read-only one.
    OpenOptions::new().write(true).open(dst)?.sync_all()
}

/// The read-model cursor recorded in a (copied) read-model database.
pub fn exported_position(db: &Path) -> io::Result<u64> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| io::Error::other(e.to_string()))?;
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

fn copy_file(src: &Path, dst: &Path) -> io::Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut from = File::open(src)?;
    let mut to = File::create(dst)?;
    io::copy(&mut from, &mut to)?;
    // Sync through the writable handle (Windows refuses `sync_all` on a
    // read-only one), then carry the source permissions over.
    to.sync_all()?;
    drop(to);
    fs::set_permissions(dst, from.metadata()?.permissions())
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = File::create(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

/// Copies every regular file under `dir` into `dest/<prefix>/…`.
fn copy_tree(dir: &Path, dest: &Path, prefix: &str) -> io::Result<Vec<ManifestFile>> {
    let mut out = Vec::new();
    let mut stack = vec![(dir.to_path_buf(), prefix.to_string())];
    while let Some((at, rel)) = stack.pop() {
        if !at.exists() {
            continue;
        }
        let mut entries: Vec<_> = fs::read_dir(&at)?.collect::<Result<_, _>>()?;
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let name = entry.file_name().to_string_lossy().into_owned();
            let child_rel = format!("{rel}/{name}");
            let ty = entry.file_type()?;
            if ty.is_dir() {
                stack.push((entry.path(), child_rel));
            } else if ty.is_file() {
                copy_file(&entry.path(), &dest.join(&child_rel))?;
                out.push(manifest_entry(dest, &child_rel)?);
            }
        }
    }
    Ok(out)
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
    let (bytes, sha256) = sha256_file(&root.join(rel))?;
    Ok(ManifestFile {
        path: rel.to_string(),
        bytes,
        sha256,
    })
}

fn write_manifest(dest: &Path, manifest: &Manifest) -> io::Result<()> {
    seglog::fsync_dir(dest);
    let json = serde_json::to_vec_pretty(manifest).map_err(|e| invalid(e.to_string()))?;
    let tmp = dest.join(format!("{MANIFEST_NAME}.tmp"));
    {
        let mut w = BufWriter::new(File::create(&tmp)?);
        w.write_all(&json)?;
        w.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    }
    fs::rename(&tmp, dest.join(MANIFEST_NAME))?;
    seglog::fsync_dir(dest);
    Ok(())
}

/// Why a base copy was refused.
#[derive(Debug)]
pub enum BaseCopyError {
    /// No manifest: the copy never finished.
    Incomplete,
    /// A file is missing or does not match the manifest, or the manifest
    /// itself is unreadable.
    Corrupt(String),
    Io(io::Error),
}

impl std::fmt::Display for BaseCopyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Incomplete => write!(f, "base copy is incomplete (no {MANIFEST_NAME})"),
            Self::Corrupt(what) => write!(f, "base copy is corrupt: {what}"),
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
/// the recorded size and SHA-256, and the read model at the base position.
pub fn verify_base_copy(dir: &Path) -> Result<Manifest, BaseCopyError> {
    let raw = match fs::read(dir.join(MANIFEST_NAME)) {
        Ok(raw) => raw,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(BaseCopyError::Incomplete),
        Err(e) => return Err(BaseCopyError::Io(e)),
    };
    let manifest: Manifest = serde_json::from_slice(&raw)
        .map_err(|e| BaseCopyError::Corrupt(format!("manifest: {e}")))?;
    if manifest.version != MANIFEST_VERSION {
        return Err(BaseCopyError::Corrupt(format!(
            "manifest version {} (this build reads {MANIFEST_VERSION})",
            manifest.version
        )));
    }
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
    {
        return Err(BaseCopyError::Corrupt(format!(
            "positions disagree: read model {r}, manifest B={} R={} C={}",
            manifest.base_position, manifest.read_model_position, manifest.snapshot_covered
        )));
    }
    Ok(manifest)
}

/// Verifies a base copy, then recovers its engine with the normal
/// [`recover`](seglog::recover) and checks the journal ends at `B`.
pub fn recover_base_copy(dir: &Path) -> io::Result<(Engine, SegRecovery, Manifest)> {
    let manifest = verify_base_copy(dir)?;
    let (engine, recovery) = seglog::recover(dir)?;
    if recovery.total_events != manifest.base_position {
        return Err(invalid(format!(
            "recovered journal ends at {}, the base copy was taken at {}",
            recovery.total_events, manifest.base_position
        )));
    }
    Ok((engine, recovery, manifest))
}

#[cfg(test)]
mod tests;
