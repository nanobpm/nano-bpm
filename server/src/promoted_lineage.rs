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
//! No write is accepted before step 3 completes. At boot,
//! [`recover_at_boot`] resumes a committed promotion, and discards a staged
//! one that never committed (a crash part-way), so the node boots as an
//! observer again. [`verify_recovered_lineage`] fails closed when the marker
//! and the recovered log disagree.

use std::io::Write;
use std::path::{Path, PathBuf};

/// File name of the committed promotion marker under `<data_dir>/raft`.
const MARKER_FILE: &str = "observer-promotion.json";
/// File name of the staging record under `<data_dir>/raft`.
const STAGING_FILE: &str = "observer-promotion.staging";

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
}

fn raft_dir(root: &Path) -> PathBuf {
    root.join("raft")
}

/// The durable Raft log directory of partition `p` under `root`: the same
/// layout as the voters' (`<data_dir>/raft/p<N>`).
pub(crate) fn member_dir(root: &Path, p: u64) -> PathBuf {
    raft_dir(root).join(format!("p{p}"))
}

fn marker_path(root: &Path) -> PathBuf {
    raft_dir(root).join(MARKER_FILE)
}

fn staging_path(root: &Path) -> PathBuf {
    raft_dir(root).join(STAGING_FILE)
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

/// Writes `bytes` to `path` atomically: temp file, fsync, rename, fsync of
/// the parent directory.
fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| std::io::Error::other(format!("{} has no parent", path.display())))?;
    let tmp = path.with_extension("tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    sync_dir(dir)
}

fn remove_dir_if_present(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn remove_file_if_present(path: &Path) -> std::io::Result<()> {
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
pub(crate) fn begin_staging(root: &Path, partitions: &[u64]) -> std::io::Result<()> {
    let dir = raft_dir(root);
    std::fs::create_dir_all(&dir)?;
    // A marker from an earlier promotion no longer describes the lineage
    // about to be formed: drop it first, so a crash from here on boots the
    // node as an observer rather than resuming wiped directories.
    remove_file_if_present(&marker_path(root))?;
    let list: Vec<String> = partitions.iter().map(u64::to_string).collect();
    write_atomic(&staging_path(root), list.join("\n").as_bytes())?;
    for &p in partitions {
        remove_dir_if_present(&member_dir(root, p))?;
    }
    sync_dir(&dir)
}

/// Step 3, the commit point: writes `marker` atomically, then drops the
/// staging record.
pub(crate) fn commit_marker(root: &Path, marker: &PromotionMarker) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(marker).map_err(std::io::Error::other)?;
    write_atomic(&marker_path(root), &bytes)?;
    remove_file_if_present(&staging_path(root))?;
    sync_dir(&raft_dir(root))
}

/// Undoes a staged promotion that did not commit: removes the member
/// directories it staged, then the staging record. Never touches a
/// committed marker.
pub(crate) fn abort_staging(root: &Path) -> std::io::Result<()> {
    let staging = staging_path(root);
    let text = match std::fs::read_to_string(&staging) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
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
pub(crate) fn recover_at_boot(
    root: &Path,
    me: u64,
    num_partitions: u64,
) -> Result<Option<PromotionMarker>, String> {
    let marker = read_marker(root)?;
    if marker.is_none() {
        abort_staging(root).map_err(|e| {
            format!(
                "cannot discard an uncommitted observer promotion under {}: {e}",
                raft_dir(root).display()
            )
        })?;
        return Ok(None);
    }
    // A committed marker supersedes a staging record left by a crash
    // between the marker write and the record's removal.
    remove_file_if_present(&staging_path(root)).map_err(|e| e.to_string())?;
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
    fn epoch_of_finds_marked_partitions_only() {
        assert_eq!(marker(3).epoch_of(1), Some(7));
        assert_eq!(marker(3).epoch_of(2), None);
    }
}
