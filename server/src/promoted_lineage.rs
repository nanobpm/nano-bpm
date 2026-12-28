//! Durable lineage of a manual observer promotion (#3703, ADR 0072).
//!
//! An observer replicates onto volatile in-memory logs and journals: that is
//! what keeps observers cheap. When the operator promotes one (#3590), it
//! becomes the sole voter of every partition, so its lineage must survive a
//! restart. At promotion it switches to a durable Raft log per partition
//! (`<data_dir>/raft/p<N>`), seeded with a snapshot of the recovered
//! baseline, and records the promotion in a marker file. The marker is the
//! commit point:
//!
//! 1. [`begin_staging`] durably records the partitions being staged and
//!    clears their member directories;
//! 2. the promotion forms each durable group and snapshots its baseline;
//! 3. [`commit_marker`] writes the marker atomically (temp file, fsync,
//!    rename, fsync of the directory), then drops the staging record.
//!
//! A new promotion is staged only when no marker exists: over a committed
//! marker it is refused before anything changes, since clearing the marked
//! directories could lose acknowledged writes. Restarting the node recovers
//! the lineage; adopting a newer lineage retires the marker.
//!
//! No write is accepted before step 3 completes. At boot,
//! [`recover_at_boot`] resumes a committed promotion, and discards a staged
//! one that never committed (a crash part-way), so the node boots as an
//! observer again. [`verify_recovered_lineage`] fails closed when the marker
//! and the recovered log disagree.

use std::io::Write;
use std::path::{Path, PathBuf};

use nano_server_storage::handover::crash_point;

/// File name of the committed promotion marker under `<data_dir>/raft`.
const MARKER_FILE: &str = "observer-promotion.json";
/// File name of the staging record under `<data_dir>/raft`.
const STAGING_FILE: &str = "observer-promotion.staging";

/// Serializes every read/modify/write of the marker and staging record on
/// this node (#3703 review): retirements of different partitions run under
/// different rebuild locks, so without one node-wide lock a concurrent
/// rewrite could restore an entry another retirement already dropped.
static MARKER_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Proof that the caller holds the node-wide marker lock.
pub(crate) struct MarkerGuard(#[allow(dead_code)] std::sync::MutexGuard<'static, ()>);

/// Takes the node-wide marker lock. Held only across synchronous code.
pub(crate) fn marker_lock() -> MarkerGuard {
    MarkerGuard(MARKER_LOCK.lock().unwrap_or_else(|e| e.into_inner()))
}

/// One partition the promoted observer leads as sole voter.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PromotedPartition {
    pub(crate) partition: u64,
    pub(crate) epoch: u64,
}

/// The committed promotion marker: this `node` was promoted at recovery
/// `generation` and leads each of `partitions` at its epoch.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PromotionMarker {
    pub(crate) node: u64,
    pub(crate) generation: u64,
    pub(crate) partitions: Vec<PromotedPartition>,
}

impl PromotionMarker {
    /// The marked epoch of partition `p`, if the marker covers it.
    pub(crate) fn epoch_of(&self, p: u64) -> Option<u64> {
        self.partitions
            .iter()
            .find(|e| e.partition == p)
            .map(|e| e.epoch)
    }

    /// Whether the marker covers every partition `0..num_partitions`: only
    /// then is it a completed promotion rather than a partly retired one.
    pub(crate) fn covers_all(&self, num_partitions: u64) -> bool {
        (0..num_partitions).all(|p| self.epoch_of(p).is_some())
    }
}

pub(crate) fn raft_dir(root: &Path) -> PathBuf {
    root.join("raft")
}

/// The durable Raft log directory of partition `p` under `root`: the same
/// layout as the voters' (`<data_dir>/raft/p<N>`).
pub(crate) fn member_dir(root: &Path, p: u64) -> PathBuf {
    raft_dir(root).join(format!("p{p}"))
}

pub(crate) fn marker_path(root: &Path) -> PathBuf {
    raft_dir(root).join(MARKER_FILE)
}

fn staging_path(root: &Path) -> PathBuf {
    raft_dir(root).join(STAGING_FILE)
}

/// Fsyncs a directory so a rename or a new entry in it is durable. Reuses
/// the crate's Windows-safe helper: opening a directory as a file fails on
/// Windows, where the rename is already durable once it returns.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    crate::sync_marker_parent_dir(Some(normalize_dir(dir)))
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
pub(crate) fn atomic_staging_path(path: &Path) -> PathBuf {
    path.with_extension("tmp")
}

/// Writes `bytes` to `path` atomically: temp file, fsync, rename, fsync of
/// the parent directory.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| std::io::Error::other(format!("{} has no parent", path.display())))?;
    let tmp = atomic_staging_path(path);
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    #[cfg(test)]
    faults::check(path, faults::Op::SyncAfterRename)?;
    sync_dir(dir)
}

/// Injected I/O faults, keyed by path so parallel tests never affect each
/// other. They stand in for a disk that accepts a rename and then fails the
/// directory sync or the unlink, which file permissions cannot reproduce.
#[cfg(test)]
pub(crate) mod faults {
    use std::path::{Path, PathBuf};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Op {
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
    pub(crate) fn arm(path: &Path, op: Op) {
        armed().push((path.to_path_buf(), op));
    }

    pub(crate) fn clear(path: &Path) {
        armed().retain(|(p, _)| p != path);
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
pub(crate) fn sync_dir_if_present(dir: &Path) -> std::io::Result<()> {
    if dir.is_dir() { sync_dir(dir) } else { Ok(()) }
}

pub(crate) fn remove_dir_if_present(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub(crate) fn remove_file_if_present(path: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    faults::check(path, faults::Op::Remove)?;
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Step 1: records that `partitions` are being staged, then clears their
/// member directories so each durable group starts from an empty log. An
/// observer never uses these directories (it replicates onto volatile logs),
/// so anything there is a leftover.
///
/// Refuses, changing nothing, when a committed marker exists (#3703): the
/// marked directories hold a durable promoted lineage with acknowledged
/// writes, and clearing them before replacements exist could lose those.
/// On any later failure the partial staging is discarded here, so the
/// caller has nothing to undo.
pub(crate) fn begin_staging(root: &Path, partitions: &[u64]) -> std::io::Result<()> {
    let guard = marker_lock();
    if let Some(m) = read_marker(root).map_err(std::io::Error::other)? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "this node already holds a durable promoted lineage (marker {}, recovery \
                 generation {}); restart the node to recover it, or let it adopt a newer \
                 lineage, which retires the marker",
                marker_path(root).display(),
                m.generation
            ),
        ));
    }
    let staged = stage_locked(root, partitions);
    if staged.is_err() {
        // No marker exists, so this only removes what was just staged.
        let _ = abort_staging_locked(&guard, root);
    }
    staged
}

fn stage_locked(root: &Path, partitions: &[u64]) -> std::io::Result<()> {
    let dir = raft_dir(root);
    std::fs::create_dir_all(&dir)?;
    // The `raft` entry itself must survive power loss, or an acknowledged
    // promotion could lose its whole recovery directory. Synced on every
    // attempt, not only when this call created it: a retry after a failed
    // sync must re-run the barrier (#3703 review).
    sync_dir(root)?;
    let list: Vec<String> = partitions.iter().map(u64::to_string).collect();
    write_atomic(&staging_path(root), list.join("\n").as_bytes())?;
    for &p in partitions {
        remove_dir_if_present(&member_dir(root, p))?;
    }
    sync_dir(&dir)
}

/// Step 3, the commit point: writes `marker` atomically, then drops the
/// staging record.
#[cfg(test)]
pub(crate) fn commit_marker(root: &Path, marker: &PromotionMarker) -> std::io::Result<()> {
    commit_marker_if(root, marker, |_| true).map(|_| ())
}

/// Step 3 with revalidation (#3703 review): under the marker lock, commits
/// `marker` only when `still_ours` holds for every partition, so a
/// partition that adopted a newer lineage while the baselines were
/// snapshotted (its retirement found no marker yet) is never published at
/// its obsolete epoch. Retirement takes the same lock across its register
/// move, so the check and the write are atomic against it. `Ok(false)`
/// when a partition was superseded: nothing was written.
pub(crate) fn commit_marker_if(
    root: &Path,
    marker: &PromotionMarker,
    still_ours: impl Fn(&PromotedPartition) -> bool,
) -> std::io::Result<bool> {
    let _guard = marker_lock();
    if !marker.partitions.iter().all(still_ours) {
        return Ok(false);
    }
    let bytes = serde_json::to_vec_pretty(marker).map_err(std::io::Error::other)?;
    write_atomic(&marker_path(root), &bytes)?;
    // The marker is durably committed: the promotion has happened. Dropping
    // the staging record is cleanup only (#3703 review). A failure here must
    // not roll the promotion back: `abort_staging` keys on the staging record
    // and so could not invalidate the committed marker, and boot already
    // drops a staging record a committed marker supersedes.
    if let Err(e) =
        remove_file_if_present(&staging_path(root)).and_then(|()| sync_dir(&raft_dir(root)))
    {
        tracing::warn!(
            "observer promotion: committed the marker under {} but could not drop the staging \
             record ({e}); it is discarded at the next boot",
            raft_dir(root).display()
        );
    }
    Ok(true)
}

/// Undoes a staged promotion that did not commit (or whose commit failed
/// part-way, possibly after the marker was published): durably invalidates
/// any marker FIRST, then removes the member directories it staged, then the
/// staging record. A marker never outlives its directories: when the marker
/// cannot be invalidated, no directory is deleted.
pub(crate) fn abort_staging(root: &Path) -> std::io::Result<()> {
    abort_staging_locked(&marker_lock(), root)
}

/// [`abort_staging`] under a marker lock the caller already holds.
fn abort_staging_locked(_guard: &MarkerGuard, root: &Path) -> std::io::Result<()> {
    let staging = staging_path(root);
    let text = match std::fs::read_to_string(&staging) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    // Always sync after the idempotent removal, even when the marker is
    // already absent: a retry after an unlink whose sync failed must make
    // the removal durable before any directory is deleted (#3703 review).
    remove_file_if_present(&marker_path(root))?;
    sync_dir(&raft_dir(root))?;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let p = line.parse::<u64>().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{}: {e}", staging.display()),
            )
        })?;
        remove_dir_if_present(&member_dir(root, p))?;
    }
    remove_file_if_present(&staging)?;
    sync_dir(&raft_dir(root))
}

/// Durably retires partition `p` from the committed marker (#3703): called
/// before this node adopts another node's higher-epoch lineage of `p`, so a
/// restart never resumes the superseded sole-voter lineage. The marker is
/// rewritten atomically without `p`, or removed when `p` was its last
/// partition. When no marker covers `p` the directory is still synced, so a
/// retry after a retirement whose rename/unlink landed but whose sync failed
/// re-runs the durability barrier before acknowledging (#3703 review).
#[cfg(test)]
pub(crate) fn retire_partition(root: &Path, p: u64, me: u64) -> std::io::Result<()> {
    retire_partition_locked(&marker_lock(), root, p, me)
}

/// [`retire_partition`] under a marker lock the caller already holds, so
/// it can keep the lock across the register move that follows. A marker
/// naming another node than `me` is refused untouched (#3703 review): boot
/// must still find it and refuse to start, never silently run as an observer.
pub(crate) fn retire_partition_locked(
    _guard: &MarkerGuard,
    root: &Path,
    p: u64,
    me: u64,
) -> std::io::Result<()> {
    let dir = raft_dir(root);
    let Some(mut marker) = read_marker(root).map_err(std::io::Error::other)? else {
        return sync_dir_if_present(&dir);
    };
    if marker.node != me {
        return Err(std::io::Error::other(format!(
            "the observer promotion marker {} names node {} but this is node {me}; \
             refusing to modify another node's lineage",
            marker_path(root).display(),
            marker.node
        )));
    }
    if marker.epoch_of(p).is_none() {
        return sync_dir_if_present(&dir);
    }
    marker.partitions.retain(|e| e.partition != p);
    // Reached only by a real retirement: the two sides of its durable write.
    crash_point("promotion-marker-retiring");
    if marker.partitions.is_empty() {
        remove_file_if_present(&marker_path(root))?;
        sync_dir(&raft_dir(root))?;
    } else {
        let bytes = serde_json::to_vec_pretty(&marker).map_err(std::io::Error::other)?;
        write_atomic(&marker_path(root), &bytes)?;
    }
    crash_point("promotion-marker-retired");
    Ok(())
}

/// Reads the committed marker, `None` when there is none.
pub(crate) fn read_marker(root: &Path) -> Result<Option<PromotionMarker>, String> {
    let path = marker_path(root);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| format!("observer promotion marker {}: {e}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("observer promotion marker {}: {e}", path.display())),
    }
}

/// Boot-time recovery for node `me` hosting `num_partitions` partitions:
/// a staged promotion without a marker (a crash before the commit point) is
/// discarded, so the node boots as an observer; a committed marker is
/// returned after checking it names this node and only partitions the
/// cluster has. `Err` when the node must refuse to start.
#[cfg(test)]
pub(crate) fn recover_at_boot(
    root: &Path,
    me: u64,
    num_partitions: u64,
) -> Result<Option<PromotionMarker>, String> {
    recover_at_boot_locked(&marker_lock(), root, me, num_partitions)
}

/// [`recover_at_boot`] under a marker lock the caller already holds, so it
/// can keep the lock while it seeds the promotion register (#3703 review).
pub(crate) fn recover_at_boot_locked(
    guard: &MarkerGuard,
    root: &Path,
    me: u64,
    num_partitions: u64,
) -> Result<Option<PromotionMarker>, String> {
    let marker = read_marker(root)?;
    if marker.is_none() {
        abort_staging_locked(guard, root).map_err(|e| {
            format!(
                "cannot discard an uncommitted observer promotion under {}: {e}",
                raft_dir(root).display()
            )
        })?;
        return Ok(None);
    }
    // A committed marker supersedes a staging record left by a crash
    // between the marker write and the record's removal.
    // Cleanup only: the marker is the commit point, so a failure here must
    // not refuse boot (#3703 review), matching `commit_marker_if`.
    if let Err(e) = remove_file_if_present(&staging_path(root)) {
        tracing::warn!(
            "observer promotion: could not drop the superseded staging record under {} ({e})",
            raft_dir(root).display()
        );
    }
    // A process-only restart after the marker rename but before its
    // directory sync would otherwise trust a rename a later power loss can
    // undo (#3703 review): make it durable before resuming writes.
    sync_dir(&raft_dir(root)).map_err(|e| {
        format!(
            "cannot make the observer promotion marker {} durable: {e}",
            marker_path(root).display()
        )
    })?;
    if let Some(m) = &marker {
        if m.node != me {
            return Err(format!(
                "the observer promotion marker {} names node {} but this is node {me}; \
                 refusing to resume another node's lineage",
                marker_path(root).display(),
                m.node
            ));
        }
        if let Some(bad) = m.partitions.iter().find(|e| e.partition >= num_partitions) {
            return Err(format!(
                "the observer promotion marker {} names partition {} but the cluster has \
                 {num_partitions} partitions",
                marker_path(root).display(),
                bad.partition
            ));
        }
    }
    Ok(marker)
}

/// Per partition, the formed-epoch watermark `(in memory, on disk)` captured
/// before a manual observer promotion raised it (#4231).
pub(crate) type FormedPriors = std::collections::BTreeMap<u64, (Option<u64>, Option<u64>)>;

/// What one manual observer promotion needs to undo itself. Owned by that
/// invocation and passed down its rollback path, never kept on the server, so
/// no other promotion can replace it (#4231 review).
pub(crate) struct PromotionRollback {
    /// The epoch requested for each partition, indexed by partition.
    pub(crate) epochs: Vec<u64>,
    /// `(partition, epoch, previous register)` of each reservation made.
    pub(crate) reserved: Vec<(u64, u64, (u64, u64))>,
    /// The formed-epoch watermarks before the promotion raised them.
    pub(crate) priors: FormedPriors,
}

/// Whether a rolled-back manual observer promotion must restore the
/// formed-epoch watermark of a partition to `prior` (#4231). The staged
/// lineage at `staged` was never published, so its epoch need not be kept;
/// keeping it would leave the watermark above the marker of a later, lower
/// generation, and the next boot would refuse to resume that lineage. Only a
/// watermark this promotion raised (`staged` above `prior`) and nothing raised
/// further since (`current` is still `staged`) is restored.
pub(crate) fn restores_formed_watermark(
    prior: Option<u64>,
    staged: u64,
    current: Option<u64>,
) -> bool {
    let raised = match prior {
        Some(p) => staged > p,
        None => true,
    };
    raised && current == Some(staged)
}

/// Checks the lineage recovered for partition `p` against the marker:
/// this node (`me`) must be the sole voter of the recovered membership
/// (`voters`), and the persisted formed-epoch watermark (`formed_epoch`)
/// must be the marked `epoch`. Pure, so the decision is unit-tested.
pub(crate) fn verify_recovered_lineage(
    me: u64,
    p: u64,
    epoch: u64,
    voters: &[u64],
    formed_epoch: Option<u64>,
) -> Result<(), String> {
    if voters != [me] {
        return Err(format!(
            "the observer promotion marker makes node {me} the sole voter of partition {p} \
             (epoch {epoch}), but its recovered Raft log has voters {voters:?}; refusing to \
             start. Wipe <data_dir>/raft to rejoin as an observer"
        ));
    }
    if formed_epoch != Some(epoch) {
        return Err(format!(
            "the observer promotion marker names epoch {epoch} for partition {p}, but the \
             recovered lineage was formed at {formed_epoch:?}; refusing to start. Wipe \
             <data_dir>/raft to rejoin as an observer"
        ));
    }
    Ok(())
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

    /// #3703 review: once the marker is durably written, a failure to drop
    /// the staging record must not report the commit as failed (the caller
    /// would roll back while `abort_staging` keeps the committed marker).
    #[test]
    fn staging_cleanup_failure_after_commit_still_commits() {
        let root = tempfile::tempdir().expect("tempdir");
        begin_staging(root.path(), &[0, 1]).expect("stage");
        // Make the staging record un-removable as a file: a non-empty dir.
        let staging = staging_path(root.path());
        std::fs::remove_file(&staging).expect("rm staging");
        std::fs::create_dir_all(staging.join("x")).expect("staging dir");
        assert!(commit_marker_if(root.path(), &marker(3), |_| true).expect("commit"));
        assert_eq!(read_marker(root.path()), Ok(Some(marker(3))));
        // Boot must resume the committed lineage despite the leftover.
        assert_eq!(recover_at_boot(root.path(), 3, 4), Ok(Some(marker(3))));
    }

    fn marker(node: u64) -> PromotionMarker {
        PromotionMarker {
            node,
            generation: 1,
            partitions: vec![
                PromotedPartition {
                    partition: 0,
                    epoch: 7,
                },
                PromotedPartition {
                    partition: 1,
                    epoch: 7,
                },
            ],
        }
    }

    fn fill(root: &Path, p: u64) {
        let dir = member_dir(root, p);
        std::fs::create_dir_all(&dir).expect("mkdir");
        std::fs::write(dir.join("log"), b"partial").expect("write");
    }

    #[test]
    fn a_crash_before_the_marker_boots_as_an_observer_and_discards_partial_files() {
        let root = tempfile::tempdir().expect("tempdir");
        begin_staging(root.path(), &[0, 1]).expect("stage");
        fill(root.path(), 0);
        fill(root.path(), 1);
        assert_eq!(recover_at_boot(root.path(), 3, 2), Ok(None));
        assert!(!member_dir(root.path(), 0).exists());
        assert!(!member_dir(root.path(), 1).exists());
        assert!(!staging_path(root.path()).exists());
    }

    #[test]
    fn a_committed_marker_survives_and_supersedes_a_leftover_staging_record() {
        let root = tempfile::tempdir().expect("tempdir");
        begin_staging(root.path(), &[0, 1]).expect("stage");
        fill(root.path(), 0);
        commit_marker(root.path(), &marker(3)).expect("commit");
        // A crash between the rename and the staging removal.
        std::fs::write(staging_path(root.path()), b"0\n1").expect("restage");
        assert_eq!(recover_at_boot(root.path(), 3, 2), Ok(Some(marker(3))));
        assert!(
            member_dir(root.path(), 0).exists(),
            "committed lineage kept"
        );
        assert!(!staging_path(root.path()).exists());
    }

    #[test]
    fn staging_clears_leftover_member_dirs_and_abort_removes_them() {
        let root = tempfile::tempdir().expect("tempdir");
        fill(root.path(), 0);
        begin_staging(root.path(), &[0]).expect("stage");
        assert!(!member_dir(root.path(), 0).exists());
        fill(root.path(), 0);
        abort_staging(root.path()).expect("abort");
        assert!(!member_dir(root.path(), 0).exists());
        assert_eq!(read_marker(root.path()), Ok(None));
    }

    #[test]
    fn a_marker_for_another_node_or_partition_refuses_to_start() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(raft_dir(root.path())).expect("mkdir");
        commit_marker(root.path(), &marker(4)).expect("commit");
        assert!(recover_at_boot(root.path(), 3, 2).is_err());
        assert!(recover_at_boot(root.path(), 4, 1).is_err());
        assert!(recover_at_boot(root.path(), 4, 2).is_ok());
        std::fs::write(marker_path(root.path()), b"{torn").expect("tear");
        assert!(recover_at_boot(root.path(), 4, 2).is_err());
    }

    #[test]
    fn a_recovered_lineage_must_match_the_marker() {
        assert_eq!(verify_recovered_lineage(3, 0, 7, &[3], Some(7)), Ok(()));
        assert!(verify_recovered_lineage(3, 0, 7, &[], Some(7)).is_err());
        assert!(verify_recovered_lineage(3, 0, 7, &[0, 3], Some(7)).is_err());
        assert!(verify_recovered_lineage(3, 0, 7, &[0], Some(7)).is_err());
        assert!(verify_recovered_lineage(3, 0, 7, &[3], Some(8)).is_err());
        assert!(verify_recovered_lineage(3, 0, 7, &[3], None).is_err());
    }

    #[test]
    fn an_abort_after_marker_publication_invalidates_the_marker_before_deleting() {
        // `commit_marker` can fail after the rename (directory sync, staging
        // removal): the rollback must not leave a marker naming deleted dirs.
        let root = tempfile::tempdir().expect("tempdir");
        begin_staging(root.path(), &[0, 1]).expect("stage");
        fill(root.path(), 0);
        fill(root.path(), 1);
        let bytes = serde_json::to_vec(&marker(3)).expect("json");
        write_atomic(&marker_path(root.path()), &bytes).expect("publish");
        abort_staging(root.path()).expect("abort");
        assert_eq!(read_marker(root.path()), Ok(None));
        assert!(!member_dir(root.path(), 0).exists());
        assert_eq!(recover_at_boot(root.path(), 3, 2), Ok(None));
    }

    #[test]
    fn staging_creates_the_raft_dir_under_a_fresh_root() {
        let root = tempfile::tempdir().expect("tempdir");
        let fresh = root.path().join("data");
        std::fs::create_dir(&fresh).expect("mkdir");
        begin_staging(&fresh, &[0]).expect("stage");
        assert!(raft_dir(&fresh).is_dir());
        assert!(staging_path(&fresh).exists());
    }

    #[test]
    fn retiring_a_partition_drops_it_from_the_marker_and_the_last_one_removes_it() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(raft_dir(root.path())).expect("mkdir");
        retire_partition(root.path(), 0, 3).expect("no marker is a no-op");
        commit_marker(root.path(), &marker(3)).expect("commit");
        retire_partition(root.path(), 5, 3).expect("unmarked is a no-op");
        assert_eq!(read_marker(root.path()), Ok(Some(marker(3))));
        retire_partition(root.path(), 0, 3).expect("retire 0");
        let left = read_marker(root.path()).expect("read").expect("marker");
        assert_eq!(left.epoch_of(0), None);
        assert_eq!(left.epoch_of(1), Some(7));
        retire_partition(root.path(), 1, 3).expect("retire 1");
        assert_eq!(read_marker(root.path()), Ok(None));
        assert_eq!(recover_at_boot(root.path(), 3, 2), Ok(None));
    }

    #[test]
    fn retiring_from_another_nodes_marker_is_refused_and_leaves_it_untouched() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(raft_dir(root.path())).expect("mkdir");
        commit_marker(root.path(), &marker(3)).expect("commit");
        assert!(retire_partition(root.path(), 0, 4).is_err());
        assert!(retire_partition(root.path(), 1, 4).is_err());
        assert_eq!(read_marker(root.path()), Ok(Some(marker(3))));
        assert!(recover_at_boot(root.path(), 4, 2).is_err());
    }

    #[test]
    fn concurrent_retirements_of_different_partitions_never_restore_an_entry() {
        for _ in 0..20 {
            let root = tempfile::tempdir().expect("tempdir");
            std::fs::create_dir_all(raft_dir(root.path())).expect("mkdir");
            let mut m = marker(3);
            for p in 2..8 {
                m.partitions.push(PromotedPartition {
                    partition: p,
                    epoch: 7,
                });
            }
            commit_marker(root.path(), &m).expect("commit");
            let path = root.path().to_path_buf();
            let handles: Vec<_> = (0..7)
                .map(|p| {
                    let path = path.clone();
                    std::thread::spawn(move || retire_partition(&path, p, 3).expect("retire"))
                })
                .collect();
            for h in handles {
                h.join().expect("join");
            }
            let left = read_marker(root.path()).expect("read").expect("marker");
            assert_eq!(left.partitions.len(), 1, "{left:?}");
            assert_eq!(left.epoch_of(7), Some(7));
        }
    }

    #[test]
    fn a_retirement_retry_after_the_entry_is_gone_still_succeeds_and_tolerates_no_raft_dir() {
        let root = tempfile::tempdir().expect("tempdir");
        // Never-created raft directory: nothing to sync, no error.
        retire_partition(root.path(), 0, 3).expect("no raft dir");
        std::fs::create_dir_all(raft_dir(root.path())).expect("mkdir");
        commit_marker(root.path(), &marker(3)).expect("commit");
        retire_partition(root.path(), 0, 3).expect("retire");
        // A retry (the earlier sync may have failed) re-runs the barrier.
        retire_partition(root.path(), 0, 3).expect("retry");
        assert_eq!(
            read_marker(root.path())
                .expect("read")
                .expect("m")
                .epoch_of(0),
            None
        );
    }

    #[test]
    fn a_commit_is_refused_when_a_partition_was_superseded_meanwhile() {
        let root = tempfile::tempdir().expect("tempdir");
        begin_staging(root.path(), &[0, 1]).expect("stage");
        let committed =
            commit_marker_if(root.path(), &marker(3), |e| e.partition != 1).expect("commit");
        assert!(!committed);
        assert_eq!(read_marker(root.path()), Ok(None));
        assert!(staging_path(root.path()).exists(), "left for the rollback");
        assert!(commit_marker_if(root.path(), &marker(3), |_| true).expect("commit"));
        assert_eq!(read_marker(root.path()), Ok(Some(marker(3))));
    }

    /// #4231: only a watermark the rolled-back promotion raised, and nothing
    /// raised further since, is restored.
    #[test]
    fn a_rollback_restores_only_the_watermark_it_raised() {
        assert!(restores_formed_watermark(None, 5, Some(5)));
        assert!(restores_formed_watermark(Some(3), 5, Some(5)));
        assert!(
            !restores_formed_watermark(Some(5), 5, Some(5)),
            "not raised"
        );
        assert!(
            !restores_formed_watermark(Some(7), 5, Some(7)),
            "not raised"
        );
        assert!(
            !restores_formed_watermark(Some(3), 5, Some(6)),
            "raised since"
        );
        assert!(!restores_formed_watermark(None, 5, None), "never raised");
    }

    /// #3703: staging over a committed marker is refused before anything
    /// changes (no marker removal, no directory cleared); once the marker
    /// is fully retired, staging works again.
    #[test]
    fn staging_is_refused_over_a_committed_marker_until_it_is_retired() {
        let root = tempfile::tempdir().expect("tempdir");
        begin_staging(root.path(), &[0, 1]).expect("stage");
        fill(root.path(), 0);
        fill(root.path(), 1);
        commit_marker(root.path(), &marker(3)).expect("commit");
        let err = begin_staging(root.path(), &[0, 1]).expect_err("refused");
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(err.to_string().contains("restart the node"), "{err}");
        assert_eq!(read_marker(root.path()), Ok(Some(marker(3))));
        assert!(member_dir(root.path(), 0).join("log").exists());
        assert!(member_dir(root.path(), 1).join("log").exists());
        assert!(!staging_path(root.path()).exists());
        retire_partition(root.path(), 0, 3).expect("retire 0");
        assert!(
            begin_staging(root.path(), &[0, 1]).is_err(),
            "partly retired"
        );
        assert!(member_dir(root.path(), 1).join("log").exists());
        retire_partition(root.path(), 1, 3).expect("retire 1");
        begin_staging(root.path(), &[0, 1]).expect("staging after full retirement");
        assert!(!member_dir(root.path(), 0).exists());
    }

    #[test]
    fn only_a_marker_covering_every_partition_is_complete() {
        let mut m = marker(3);
        assert!(m.covers_all(2));
        assert!(!m.covers_all(3));
        m.partitions.retain(|e| e.partition != 0);
        assert!(!m.covers_all(2));
    }

    #[test]
    fn epoch_of_finds_marked_partitions_only() {
        assert_eq!(marker(3).epoch_of(1), Some(7));
        assert_eq!(marker(3).epoch_of(2), None);
    }
}
