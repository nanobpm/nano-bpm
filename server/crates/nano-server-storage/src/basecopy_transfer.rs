//! Streaming a base copy from a source to a standby (ADR 0074 section 3,
//! issue #4330).
//!
//! The source writes a complete, verified base copy ([`crate::basecopy`]) into
//! its outbox and serves its manifest and the bytes of each listed file from
//! an offset. The standby pulls it with [`pull_base_copy`]:
//!
//! - **Resumable per file.** A file arrives as `<path>.part`; a pull that is
//!   cut off (either process killed, or the connection dropped) resumes each
//!   unfinished file from the length already on disk. A finished file is
//!   renamed into place only after its SHA-256 matches the manifest.
//! - **Checked.** Every file is checked against the manifest's size and
//!   SHA-256, and the finished copy passes [`verify_base_copy`]. A resumed
//!   file whose bytes do not hash right (a torn tail after a crash) is fetched
//!   again from its first byte.
//! - **Rate-limited.** [`PullOptions::rate_bytes_per_sec`] caps the average
//!   transfer rate.
//! - **Never half-adopted.** The in-progress marker of the base copy is the
//!   first file the pull writes and the last it removes, so a standby started
//!   on a cut-off pull refuses to start ([`crate::basecopy::startup_check`]).
//!
//! When the source has taken a new base copy since (its manifest differs from
//! the one the pull started on), the partial pull is discarded and the new
//! copy is pulled from the start: the two copies are at different positions.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

use nanobpmn_engine_core::Engine;
use sha2::{Digest, Sha256};

use crate::basecopy::{
    ADOPTING_NAME, ArchiveBinding, BaseCopyError, IN_PROGRESS_NAME, MANIFEST_NAME, Manifest,
    ManifestFile, RECOVERING_NAME, persisted, read_own_file, recover_base_copy,
    require_single_partition, startup_check, verify_base_copy,
};
use crate::durable_fs::{sync_dir, sync_dir_proven};
use crate::seglog::SegRecovery;

/// The pull's own record of the manifest it is pulling (removed on success).
pub const PULL_STATE_NAME: &str = "standby-pull.json";

/// The suffix of a file that is still arriving.
pub const PART_SUFFIX: &str = ".part";

/// Where the standby pulls a base copy from.
pub trait CopySource {
    /// The manifest of the source's current base copy.
    fn manifest(&mut self) -> io::Result<Manifest>;
    /// The bytes of the listed file `path` from `offset` to its end.
    fn read_from(&mut self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>>;
}

/// How a pull runs.
#[derive(Clone, Debug, Default)]
pub struct PullOptions {
    /// The most bytes per second the pull transfers on average (0 = no cap).
    pub rate_bytes_per_sec: u64,
}

/// What a pull did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PullReport {
    pub manifest: Manifest,
    /// Bytes transferred by this call (a resumed pull transfers less).
    pub transferred: u64,
    /// Files that were partly on disk and resumed from their length.
    pub resumed_files: usize,
}

/// Why a pull failed. A failed pull is resumable unless noted.
#[derive(Debug)]
pub enum PullError {
    /// The destination holds something other than a pull in progress.
    DestinationNotEmpty(PathBuf),
    /// The manifest names a path outside the copy.
    UnsafePath(String),
    /// A file did not arrive with the size and SHA-256 of the manifest.
    Checksum(String),
    /// The pulled copy did not verify.
    Verify(BaseCopyError),
    Io(io::Error),
}

impl std::fmt::Display for PullError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DestinationNotEmpty(p) => write!(
                f,
                "{} is not empty and holds no base-copy pull in progress",
                p.display()
            ),
            Self::UnsafePath(p) => write!(f, "the source manifest names an unsafe path {p:?}"),
            Self::Checksum(p) => write!(f, "{p} does not match the source manifest"),
            Self::Verify(e) => write!(f, "the pulled base copy does not verify: {e}"),
            Self::Io(e) => write!(f, "base-copy pull: {e}"),
        }
    }
}

impl std::error::Error for PullError {}

impl From<io::Error> for PullError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Whether `path` is a relative, `/`-separated path that stays inside the copy
/// and does not collide with the pull's own bookkeeping.
pub fn safe_relative(path: &str) -> bool {
    if path.is_empty()
        || path.contains('\\')
        || path.ends_with(PART_SUFFIX)
        || path == PULL_STATE_NAME
        || path == MANIFEST_NAME
        || path == IN_PROGRESS_NAME
        || path == RECOVERING_NAME
    {
        return false;
    }
    Path::new(path)
        .components()
        .all(|c| matches!(c, Component::Normal(_)))
}

/// The manifest entry for `path`, if it is listed and safe.
pub fn listed<'a>(manifest: &'a Manifest, path: &str) -> Option<&'a ManifestFile> {
    if !safe_relative(path) {
        return None;
    }
    manifest.files.iter().find(|f| f.path == path)
}

/// Pulls the source's base copy into `dest`, resuming a pull cut off before.
/// The caller holds [`lock_data_dir`] on `dest` across the pull and the
/// attach that follows, so no serving node or second attach validates or
/// writes the same directory meanwhile.
pub fn pull_base_copy(
    source: &mut dyn CopySource,
    dest: &Path,
    opts: &PullOptions,
) -> Result<PullReport, PullError> {
    fs::create_dir_all(dest)?;
    // The copy holds process data: owner-only, as a local base copy is,
    // before any byte is written (a resumed pull included).
    make_private(dest)?;
    let remote = source.manifest()?;
    for f in &remote.files {
        if !safe_relative(&f.path) {
            return Err(PullError::UnsafePath(f.path.clone()));
        }
    }
    match read_state(dest)? {
        Some(local) if local == remote => {}
        Some(_) => {
            // The source took a new copy: the partial one is at another B.
            // The marker and pull state stay throughout, so a kill mid-way
            // leaves a fenced, resumable directory.
            clear_payload(dest)?;
            start(dest, &remote)?;
        }
        None => {
            if dest.join(IN_PROGRESS_NAME).is_file() {
                // Still ours: cut off between the marker and the pull state,
                // or in `finish` after the pull state went (#4424). In the
                // second case every file of the same copy is on disk: keep
                // them, and the loop below checks each and moves no byte.
                if read_recovering(dest)?.as_ref() != Some(&remote) {
                    clear_payload(dest)?;
                }
                start(dest, &remote)?;
            } else if adoption_started(dest)
                && let Some(recorded) = read_recovering(dest)?
            {
                // Pulled and adopted, then cut off during recovery or the
                // backfills: resume them on the same copy.
                if recorded == remote {
                    return Ok(PullReport {
                        manifest: recorded,
                        transferred: 0,
                        resumed_files: 0,
                    });
                }
                return Err(PullError::DestinationNotEmpty(dest.to_path_buf()));
            } else if dest.join(MANIFEST_NAME).is_file() {
                // A finished pull (cut off before the caller recovered it):
                // the same copy when it verifies and matches the source.
                match verify_base_copy(dest) {
                    Ok(manifest) if manifest == remote => {
                        return Ok(PullReport {
                            manifest,
                            transferred: 0,
                            resumed_files: 0,
                        });
                    }
                    _ => return Err(PullError::DestinationNotEmpty(dest.to_path_buf())),
                }
            } else if dir_has_entries_besides_lock(dest)? {
                return Err(PullError::DestinationNotEmpty(dest.to_path_buf()));
            } else {
                start(dest, &remote)?;
            }
        }
    }
    let mut throttle = Throttle::new(opts.rate_bytes_per_sec);
    let mut transferred = 0;
    let mut resumed_files = 0;
    for file in &remote.files {
        let target = dest.join(&file.path);
        if let Ok(meta) = fs::metadata(&target)
            && meta.is_file()
            && meta.len() == file.bytes
            && sha256_file(&target)? == file.sha256
        {
            // Renamed into place only after its checksum matched.
            continue;
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let part = part_path(&target);
        let (moved, resumed) = fetch(source, file, &part, &mut throttle)?;
        transferred += moved;
        if resumed {
            resumed_files += 1;
        }
        fs::rename(&part, &target)?;
        sync_parent(&target)?;
    }
    finish(dest, &remote)?;
    let manifest = verify_base_copy(dest).map_err(PullError::Verify)?;
    Ok(PullReport {
        manifest,
        transferred,
        resumed_files,
    })
}

fn part_path(target: &Path) -> PathBuf {
    let mut name = target.as_os_str().to_os_string();
    name.push(PART_SUFFIX);
    PathBuf::from(name)
}

/// Fetches one file into `part`, resuming from the bytes already there.
/// Returns the bytes moved and whether it resumed.
fn fetch(
    source: &mut dyn CopySource,
    file: &ManifestFile,
    part: &Path,
    throttle: &mut Throttle,
) -> Result<(u64, bool), PullError> {
    let have = fs::metadata(part).map(|m| m.len()).unwrap_or(0);
    let start_at = if have > file.bytes { 0 } else { have };
    let (moved, sha) = fetch_from(source, file, part, start_at, throttle)?;
    if sha == file.sha256 {
        return Ok((moved, start_at > 0));
    }
    if start_at > 0 {
        // A torn tail from a crash: fetch the whole file once more.
        let (again, sha) = fetch_from(source, file, part, 0, throttle)?;
        if sha == file.sha256 {
            return Ok((moved + again, false));
        }
    }
    let _ = fs::remove_file(part);
    Err(PullError::Checksum(file.path.clone()))
}

fn fetch_from(
    source: &mut dyn CopySource,
    file: &ManifestFile,
    part: &Path,
    offset: u64,
    throttle: &mut Throttle,
) -> Result<(u64, String), PullError> {
    let mut hasher = Sha256::new();
    let mut out = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(part)?;
    out.set_len(offset)?;
    if offset > 0 {
        let mut prefix = File::open(part)?.take(offset);
        io::copy(&mut prefix, &mut HashWriter(&mut hasher))?;
    }
    let mut out = io::BufWriter::new({
        use std::io::Seek;
        out.seek(io::SeekFrom::Start(offset))?;
        out
    });
    let mut remaining = file.bytes - offset;
    let mut moved = 0u64;
    if remaining > 0 {
        let mut reader = source.read_from(&file.path, offset)?;
        let mut buf = vec![0u8; 64 * 1024];
        while remaining > 0 {
            let want = buf
                .len()
                .min(usize::try_from(remaining).unwrap_or(buf.len()));
            let n = reader.read(&mut buf[..want])?;
            if n == 0 {
                out.flush()?;
                return Err(PullError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "{} ended after {} of {} bytes",
                        file.path,
                        file.bytes - remaining,
                        file.bytes
                    ),
                )));
            }
            out.write_all(&buf[..n])?;
            hasher.update(&buf[..n]);
            remaining -= n as u64;
            moved += n as u64;
            throttle.account(n as u64);
        }
    }
    out.flush()?;
    out.get_ref().sync_all()?;
    Ok((moved, hex(&hasher.finalize())))
}

struct HashWriter<'a>(&'a mut Sha256);

impl Write for HashWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Average-rate cap: sleeps while the bytes moved run ahead of the rate.
struct Throttle {
    rate: u64,
    started: Instant,
    bytes: u64,
}

impl Throttle {
    fn new(rate: u64) -> Self {
        Self {
            rate,
            started: Instant::now(),
            bytes: 0,
        }
    }

    fn account(&mut self, n: u64) {
        if self.rate == 0 {
            return;
        }
        self.bytes = self.bytes.saturating_add(n);
        let due = Duration::from_secs_f64(self.bytes as f64 / self.rate as f64);
        let elapsed = self.started.elapsed();
        if due > elapsed {
            std::thread::sleep(due - elapsed);
        }
    }
}

fn read_state(dest: &Path) -> Result<Option<Manifest>, PullError> {
    match fs::read(dest.join(PULL_STATE_NAME)) {
        Ok(raw) => match serde_json::from_slice(&raw) {
            Ok(m) => Ok(Some(m)),
            // A torn state file (crash while writing it): start again.
            Err(_) => Ok(Some(Manifest {
                version: 0,
                base_position: 0,
                snapshot_covered: 0,
                first_retained_event: 0,
                read_model_position: 0,
                source_history_archive_id: None,
                read_model_digest: None,
                documents_seq: None,
                partitions: Vec::new(),
                files: Vec::new(),
            })),
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Starts a pull: the in-progress marker first, then the pull state.
fn start(dest: &Path, manifest: &Manifest) -> Result<(), PullError> {
    File::create(dest.join(IN_PROGRESS_NAME))?.sync_all()?;
    sync_dir(dest)?;
    persisted("pull marker")?;
    let raw = serde_json::to_vec(manifest).map_err(io::Error::other)?;
    write_atomic(dest, PULL_STATE_NAME, &raw)?;
    persisted("pull state")?;
    Ok(())
}

/// Finishes a pull: the manifest, then the pull state and the marker go.
fn finish(dest: &Path, manifest: &Manifest) -> Result<(), PullError> {
    let raw = serde_json::to_vec_pretty(manifest).map_err(io::Error::other)?;
    write_atomic(dest, MANIFEST_NAME, &raw)?;
    persisted("pulled manifest")?;
    // Outlives the manifest (adoption retires it) until the attach is done.
    write_atomic(dest, RECOVERING_NAME, &raw)?;
    persisted("recovery record")?;
    fs::remove_file(dest.join(PULL_STATE_NAME))?;
    sync_dir(dest)?;
    persisted("pull state removed")?;
    // Every directory the pull created (e.g. `external/history-archive/p0`)
    // and `dest`'s own entry in its parent must be durable before the marker
    // goes: adoption later retires the manifest, so a lost directory entry
    // could no longer be caught by copy verification.
    crate::basecopy::sync_dirs_under(dest)?;
    fs::remove_file(dest.join(IN_PROGRESS_NAME))?;
    sync_dir(dest)?;
    persisted("pull marker removed")?;
    Ok(())
}

/// Whether a start already began adopting the copy at `dest`: it retired the
/// manifest, or wrote the adoption marker (which [`verify_base_copy`] refuses
/// as unlisted, so such a copy resumes through [`startup_check`] instead).
fn adoption_started(dest: &Path) -> bool {
    !dest.join(MANIFEST_NAME).is_file() || dest.join(ADOPTING_NAME).is_file()
}

fn read_recovering(dest: &Path) -> Result<Option<Manifest>, PullError> {
    match read_own_file(dest, RECOVERING_NAME).map_err(io::Error::from)? {
        Some(raw) => serde_json::from_slice(&raw)
            .map(Some)
            .map_err(|e| PullError::Io(io::Error::other(format!("{RECOVERING_NAME}: {e}")))),
        None => Ok(None),
    }
}

/// Recovers a pulled copy ([`recover_base_copy`]), or resumes the recovery of
/// one whose attach was cut off after adoption, from its recovery record.
pub fn recover_pulled_copy(
    dest: &Path,
    archive: Option<&ArchiveBinding>,
) -> io::Result<(Engine, SegRecovery, Manifest)> {
    if !adoption_started(dest) {
        return recover_base_copy(dest, archive);
    }
    let manifest = match read_recovering(dest) {
        Ok(Some(m)) => m,
        Ok(None) => {
            return Err(io::Error::other(format!(
                "{} holds neither a base copy nor its recovery record",
                dest.display()
            )));
        }
        Err(PullError::Io(e)) => return Err(e),
        Err(e) => return Err(io::Error::other(e.to_string())),
    };
    require_single_partition(&manifest)?;
    // Finishes an adoption cut off mid-way (a no-op once it completed).
    startup_check(dest, archive)?;
    let (engine, recovery) = crate::seglog::recover(dest)?;
    if recovery.total_events != manifest.base_position {
        return Err(io::Error::other(format!(
            "recovered journal ends at {}, the base copy was taken at {}",
            recovery.total_events, manifest.base_position
        )));
    }
    Ok((engine, recovery, manifest))
}

/// Whether `dest` is not yet a finished attach: a pull or its recovery is
/// still pending (or nothing was pulled), so the standby may not follow the
/// tail from it (#4331).
pub fn adoption_pending(dest: &Path) -> bool {
    dest.join(IN_PROGRESS_NAME).exists()
        || dest.join(RECOVERING_NAME).exists()
        || dest.join(PULL_STATE_NAME).exists()
        || dest.join(MANIFEST_NAME).is_file()
        || dest.join(ADOPTING_NAME).is_file()
        || !dest.join(crate::seglog::ACTIVE_NAME).exists()
}

/// The completed-attach record: written as the last durable step of
/// `standby attach`, naming the source it attached to. `standby follow`
/// requires it, so it never journals into a directory that was not attached
/// (an ordinary node's data directory, say) or was attached to another
/// source (#4455 review).
pub const ATTACHED_NAME: &str = "standby-attached.json";

/// The lock file `standby follow` holds for as long as it runs.
pub const DATA_DIR_LOCK_NAME: &str = ".data-dir.lock";

#[derive(serde::Serialize, serde::Deserialize)]
struct AttachedRecord {
    source: String,
    /// The source journal identity the copy came from; every tail request
    /// presents it (#4455 review). Absent from an older record: refused.
    #[serde(default)]
    journal_id: Option<String>,
    /// The last document change of the source this directory holds (#4454);
    /// `None` when the source keeps no `local` document store.
    #[serde(default)]
    documents_seq: Option<u64>,
}

fn same_source(a: &str, b: &str) -> bool {
    a.trim_end_matches('/') == b.trim_end_matches('/')
}

/// Records that the attach at `dest` from `source`, of the journal
/// `journal_id`, completed, and which document change it holds
/// (`documents_seq`). `standby follow` writes it again after every document
/// change it applied, so a restart resumes from there (#4454).
pub fn record_attached(
    dest: &Path,
    source: &str,
    journal_id: &str,
    documents_seq: Option<u64>,
) -> io::Result<()> {
    let raw = serde_json::to_vec(&AttachedRecord {
        source: source.to_owned(),
        journal_id: Some(journal_id.to_owned()),
        documents_seq,
    })
    .map_err(io::Error::other)?;
    write_atomic(dest, ATTACHED_NAME, &raw)
}

/// Refuses `dest` unless an attach from `source` completed there; returns
/// the source journal identity recorded by that attach and the last document
/// change applied.
pub fn check_attached(dest: &Path, source: &str) -> io::Result<(String, Option<u64>)> {
    let not_attached = || {
        io::Error::other(format!(
            "{} is not an attached standby: run `standby attach` first",
            dest.display()
        ))
    };
    if adoption_pending(dest) {
        return Err(not_attached());
    }
    // Past the fence the journal is no longer a tail of the source's (#4333).
    if let Some(record) = crate::handover::load(dest)?
        && !matches!(record, crate::handover::Record::Applied { .. })
    {
        return Err(io::Error::other(format!(
            "{} takes no more of a source's tail: {record}",
            dest.display()
        )));
    }
    let raw = match fs::read(dest.join(ATTACHED_NAME)) {
        Ok(raw) => raw,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(not_attached()),
        Err(e) => return Err(e),
    };
    let rec: AttachedRecord = serde_json::from_slice(&raw)
        .map_err(|e| io::Error::other(format!("{ATTACHED_NAME}: {e}")))?;
    if !same_source(&rec.source, source) {
        return Err(io::Error::other(format!(
            "{} was attached to {}, not {source}: attach it to this source first",
            dest.display(),
            rec.source
        )));
    }
    let journal_id = rec.journal_id.filter(|id| !id.is_empty()).ok_or_else(|| {
        io::Error::other(format!(
            "{} records no source journal identity: attach it again",
            dest.display()
        ))
    })?;
    Ok((journal_id, rec.documents_seq))
}

/// Takes the exclusive cross-process lock on the data directory `dest`.
/// Every journal writer holds it for its whole run (`standby follow` and the
/// serving node), so a second follower, or a node and a follower, are
/// refused rather than appending to one journal together. Released when the
/// returned file is dropped (or the process exits).
pub fn lock_data_dir(dest: &Path) -> io::Result<File> {
    let path = dest.join(DATA_DIR_LOCK_NAME);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!(
                "{} is already in use by another process (lock {})",
                dest.display(),
                path.display()
            ),
        )),
        Err(fs::TryLockError::Error(e)) => Err(e),
    }
}

/// Takes the data-directory lock for a serving node and, under it, durably
/// removes the completed-attach record. A node that serves may append its own
/// events, so its journal is no longer a prefix of the source's; following
/// again must then require a fresh `standby attach` rather than trusting the
/// local cursor (#4455 review). Fails if the record cannot be removed.
///
/// `took_over` runs for a directory that once took over from a source
/// ([`crate::handover::Record::took_over`]), before anything in it changes:
/// it refuses a node configured to open other stores than the ones handed over
/// ([`crate::basecopy::check_layout`]).
pub fn lock_data_dir_for_serving(
    dest: &Path,
    took_over: impl FnOnce() -> Result<(), BaseCopyError>,
) -> io::Result<File> {
    let lock = lock_data_dir(dest)?;
    // The one place a node may become a data directory's leader: a fenced
    // source, or a standby without a completed go-live, never serves (#4333).
    let record = crate::handover::load_settled(dest)?;
    crate::handover::may_serve(record.as_ref(), dest.join(ATTACHED_NAME).exists())
        .map_err(|e| io::Error::other(format!("{}: {e}", dest.display())))?;
    if record.is_some_and(|r| r.took_over()) {
        took_over().map_err(|e| io::Error::other(format!("{}: {e}", dest.display())))?;
    }
    match fs::remove_file(dest.join(ATTACHED_NAME)) {
        Ok(()) => sync_dir(dest)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    Ok(lock)
}

/// Ends an attach: the recovered copy needs no further resume.
pub fn finish_recovery(dest: &Path) -> io::Result<()> {
    match fs::remove_file(dest.join(RECOVERING_NAME)) {
        Ok(()) => sync_dir(dest)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    persisted("recovery record removed")
}

/// Replaces the file `name` in `dir` atomically and durably, through
/// `<name>.tmp`. After an error the new content may be visible or not. On a
/// Windows filesystem other than NTFS the rename may not be durable (see
/// [`sync_dir`]): use [`write_atomic_proven`] where that is not enough.
pub fn write_atomic(dir: &Path, name: &str, raw: &[u8]) -> io::Result<()> {
    write_atomic_with(dir, name, raw, || Ok(()))
}

/// [`write_atomic`], failing on a filesystem not known to make the rename
/// durable. For state that a Raft acknowledgement promises, such as a vote.
pub fn write_atomic_proven(dir: &Path, name: &str, raw: &[u8]) -> io::Result<()> {
    replace(dir, name, raw)?;
    sync_dir_proven(dir)
}

/// Writes `<name>.tmp` and renames it to `name`. The rename is not durable yet.
fn replace(dir: &Path, name: &str, raw: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(raw)?;
        crate::durable_fs::sync_file(&f)?;
    }
    let path = dir.join(name);
    #[cfg(any(test, feature = "test-hooks"))]
    crate::marker_files::faults::check(&path, crate::marker_files::faults::Op::Rename)?;
    fs::rename(&tmp, path)
}

/// [`write_atomic`]; `renamed` runs when the new file is visible but its name
/// may not be on disk yet.
pub(crate) fn write_atomic_with(
    dir: &Path,
    name: &str,
    raw: &[u8],
    renamed: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    replace(dir, name, raw)?;
    renamed()?;
    sync_dir(dir)
}

fn sha256_file(path: &Path) -> io::Result<String> {
    let mut hasher = Sha256::new();
    io::copy(&mut File::open(path)?, &mut HashWriter(&mut hasher))?;
    Ok(hex(&hasher.finalize()))
}

fn make_private(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Whether `dir` holds anything but the data-directory lock file (which a
/// caller holding the lock across the pull has already created).
fn dir_has_entries_besides_lock(dir: &Path) -> io::Result<bool> {
    for entry in fs::read_dir(dir)? {
        if entry?.file_name() != DATA_DIR_LOCK_NAME {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Removes everything but the in-progress marker and the pull state.
fn clear_payload(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == IN_PROGRESS_NAME || name == PULL_STATE_NAME || name == DATA_DIR_LOCK_NAME {
            continue;
        }
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    sync_dir(dir)
}

fn sync_parent(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(p) => sync_dir(p),
        None => Ok(()),
    }
}

/// A [`CopySource`] over a verified base copy in a local directory (the
/// source's outbox; also what the source's HTTP handlers serve from).
pub struct DirSource {
    dir: PathBuf,
}

impl DirSource {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// Opens the listed file `path` at `offset`, checked against the
    /// manifest (a name the manifest does not list is refused).
    pub fn open(&self, manifest: &Manifest, path: &str, offset: u64) -> io::Result<(File, u64)> {
        let Some(entry) = listed(manifest, path) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{path:?} is not in the base copy"),
            ));
        };
        if offset > entry.bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "offset {offset} is past the end of {path} ({})",
                    entry.bytes
                ),
            ));
        }
        let mut f = File::open(self.dir.join(path))?;
        use std::io::Seek;
        f.seek(io::SeekFrom::Start(offset))?;
        Ok((f, entry.bytes - offset))
    }

    pub fn read_manifest(&self) -> io::Result<Manifest> {
        let raw = read_own_file(&self.dir, MANIFEST_NAME)?.ok_or(io::ErrorKind::NotFound)?;
        serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}

impl CopySource for DirSource {
    fn manifest(&mut self) -> io::Result<Manifest> {
        self.read_manifest()
    }

    fn read_from(&mut self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let manifest = self.read_manifest()?;
        let (f, len) = self.open(&manifest, path, offset)?;
        Ok(Box::new(f.take(len)))
    }
}

#[cfg(test)]
mod tests;
