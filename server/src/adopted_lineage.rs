//! Durable receiver lineage of a returning voter (#3704, ADR 0072).
//!
//! When an operator promotes an observer (#3590), a fence loop on the
//! promoted observer makes every returning voter step down: it adopts the
//! promotion's higher epoch and rebuilds its member as a **receiver** of the
//! promoted lineage. The receiver runs on a volatile log, so without a record
//! a restart of the returning voter would resume its OLD durable voting log
//! (`<data_dir>/raft/p<N>`), and two such voters could re-form the old quorum
//! beside the promoted observer (split brain). The fence loop cannot catch
//! them again: they are already members of the promoted lineage.
//!
//! So before a voter retires its old member and acknowledges the step-down,
//! it records the adopted `(epoch, leader)` here, durably (temp file, fsync,
//! rename, fsync of the directory); once the old member is retired it
//! discards the old voting log. The record is the commit
//! point: a crash between the record and the discard still boots the
//! partition as a receiver, and boot finishes the discard. At boot
//! ([`recover_at_boot`]) every recorded partition is hosted as a fresh
//! receiver of the recorded leader, never on its old log, and is never
//! formed as a group by this node.
//!
//! The record is only ever moved forward (a later adoption of the same
//! partition overwrites it); it is not retired automatically. Handing voting
//! back to the returning voters is an operator action
//! (https://github.com/nanobpm/nano-bpm/issues/4104).

use std::path::{Path, PathBuf};

use crate::promoted_lineage::{
    member_dir, raft_dir, remove_dir_if_present, sync_dir, write_atomic,
};

/// File name of the adoption record under `<data_dir>/raft`.
const RECORD_FILE: &str = "adopted-lineage.json";

/// Serializes every read/modify/write of the record on this node: adoptions
/// of different partitions run under different rebuild locks.
static RECORD_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// One partition this node follows as a receiver after stepping down.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct AdoptedPartition {
    pub(crate) partition: u64,
    pub(crate) epoch: u64,
    pub(crate) leader: u64,
}

/// The adoption record of `node`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct AdoptionRecord {
    pub(crate) node: u64,
    pub(crate) partitions: Vec<AdoptedPartition>,
}

impl AdoptionRecord {
    /// The recorded adoption of partition `p`, if any.
    pub(crate) fn of(&self, p: u64) -> Option<AdoptedPartition> {
        self.partitions.iter().find(|e| e.partition == p).copied()
    }
}

pub(crate) fn record_path(root: &Path) -> PathBuf {
    raft_dir(root).join(RECORD_FILE)
}

/// Whether a step-down to `leader` must be persisted before it is
/// acknowledged. A lineage led by a configured observer (a manual
/// promotion) is persisted; so is any later adoption of a partition that
/// already has a record, so the record always names the latest lineage this
/// node follows. Other adoptions (a `leader-durable` failover between
/// voters) keep their existing restart behaviour. Pure.
pub(crate) fn must_persist(leader_is_observer: bool, already_recorded: bool) -> bool {
    leader_is_observer || already_recorded
}

/// Reads the record, `None` when there is none.
pub(crate) fn read_record(root: &Path) -> Result<Option<AdoptionRecord>, String> {
    let path = record_path(root);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| format!("adopted receiver lineage record {}: {e}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!(
            "adopted receiver lineage record {}: {e}",
            path.display()
        )),
    }
}

/// Whether partition `p` already has a record. An unreadable record counts
/// as present, so the caller persists (and fails closed) rather than skip.
pub(crate) fn is_recorded(root: &Path, p: u64) -> bool {
    match read_record(root) {
        Ok(Some(r)) => r.of(p).is_some(),
        Ok(None) => false,
        Err(_) => true,
    }
}

/// Durably records that node `me` follows `leader`'s lineage of `p` at
/// `epoch`. Called before the old member is retired and the step-down is
/// acknowledged; `Err` means nothing may be acknowledged. The old voting log
/// is discarded afterwards ([`discard_voting_log`]), once its member no
/// longer holds it open; boot finishes a discard that did not happen.
pub(crate) fn record_adoption(
    root: &Path,
    me: u64,
    p: u64,
    epoch: u64,
    leader: u64,
) -> std::io::Result<()> {
    let _guard = RECORD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut record = read_record(root)
        .map_err(std::io::Error::other)?
        .unwrap_or(AdoptionRecord {
            node: me,
            partitions: Vec::new(),
        });
    if record.node != me {
        return Err(std::io::Error::other(format!(
            "the adopted receiver lineage record {} names node {} but this is node {me}",
            record_path(root).display(),
            record.node
        )));
    }
    let entry = AdoptedPartition {
        partition: p,
        epoch,
        leader,
    };
    match record.partitions.iter_mut().find(|e| e.partition == p) {
        Some(e) => *e = entry,
        None => {
            record.partitions.push(entry);
            record.partitions.sort_by_key(|e| e.partition);
        }
    }
    let dir = raft_dir(root);
    std::fs::create_dir_all(&dir)?;
    // The `raft` entry itself must survive power loss with the record.
    sync_dir(root)?;
    let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
    write_atomic(&record_path(root), &bytes)
}

/// Removes `p`'s old voting log and makes the removal durable.
pub(crate) fn discard_voting_log(root: &Path, p: u64) -> std::io::Result<()> {
    remove_dir_if_present(&member_dir(root, p))?;
    sync_dir(&raft_dir(root))
}

/// Boot-time recovery for node `me` hosting `num_partitions` partitions:
/// returns the recorded adoptions, after finishing any discard a crash
/// interrupted. `Err` when the node must refuse to start (an unreadable or
/// foreign record, or a partition the cluster does not have).
pub(crate) fn recover_at_boot(
    root: &Path,
    me: u64,
    num_partitions: u64,
) -> Result<Option<AdoptionRecord>, String> {
    let _guard = RECORD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some(record) = read_record(root)? else {
        return Ok(None);
    };
    if record.node != me {
        return Err(format!(
            "the adopted receiver lineage record {} names node {} but this is node {me}; \
             refusing to start",
            record_path(root).display(),
            record.node
        ));
    }
    if let Some(bad) = record
        .partitions
        .iter()
        .find(|e| e.partition >= num_partitions)
    {
        return Err(format!(
            "the adopted receiver lineage record {} names partition {} but the cluster has \
             {num_partitions} partitions; refusing to start",
            record_path(root).display(),
            bad.partition
        ));
    }
    for e in &record.partitions {
        discard_voting_log(root, e.partition).map_err(|err| {
            format!(
                "cannot discard the superseded voting log of partition {}: {err}",
                e.partition
            )
        })?;
    }
    Ok(Some(record))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_observer_led_or_already_recorded_adoptions_persist() {
        assert!(must_persist(true, false));
        assert!(must_persist(false, true));
        assert!(must_persist(true, true));
        assert!(!must_persist(false, false));
    }

    #[test]
    fn adoption_is_recorded_and_discards_the_voting_log() {
        let root = tempfile::tempdir().expect("tempdir");
        let log = member_dir(root.path(), 1);
        std::fs::create_dir_all(&log).expect("old voting log");
        std::fs::write(log.join("segment"), b"old lineage").expect("old entry");
        assert!(!is_recorded(root.path(), 1));
        record_adoption(root.path(), 0, 1, 9, 3).expect("record");
        assert!(
            log.exists(),
            "the live member's log is kept until it retires"
        );
        discard_voting_log(root.path(), 1).expect("discard");
        assert!(!log.exists(), "the old voting log is discarded");
        assert!(is_recorded(root.path(), 1));
        assert!(!is_recorded(root.path(), 0));
        // A later adoption of the same partition moves the record forward.
        record_adoption(root.path(), 0, 1, 12, 2).expect("record again");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record p0");
        let record = recover_at_boot(root.path(), 0, 2)
            .expect("boot")
            .expect("record");
        assert_eq!(
            record.partitions,
            vec![
                AdoptedPartition {
                    partition: 0,
                    epoch: 9,
                    leader: 3
                },
                AdoptedPartition {
                    partition: 1,
                    epoch: 12,
                    leader: 2
                },
            ]
        );
    }

    #[test]
    fn boot_finishes_an_interrupted_discard() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record");
        // A crash after the record, before the discard.
        let log = member_dir(root.path(), 0);
        std::fs::create_dir_all(&log).expect("leftover log");
        assert!(recover_at_boot(root.path(), 0, 1).expect("boot").is_some());
        assert!(!log.exists(), "boot never leaves the old voting log");
    }

    #[test]
    fn boot_without_a_record_changes_nothing() {
        let root = tempfile::tempdir().expect("tempdir");
        let log = member_dir(root.path(), 0);
        std::fs::create_dir_all(&log).expect("voting log");
        assert_eq!(recover_at_boot(root.path(), 0, 1), Ok(None));
        assert!(log.exists(), "a voter without a record keeps its log");
    }

    #[test]
    fn foreign_or_out_of_range_record_refuses_to_start() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 1, 2, 9, 3).expect("record");
        assert!(recover_at_boot(root.path(), 0, 4).is_err(), "foreign node");
        assert!(
            recover_at_boot(root.path(), 1, 2).is_err(),
            "unknown partition"
        );
        assert!(
            record_adoption(root.path(), 0, 0, 9, 3).is_err(),
            "never rewrites another node's record"
        );
    }

    #[test]
    fn unreadable_record_counts_as_recorded_and_refuses_to_start() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(raft_dir(root.path())).expect("raft dir");
        std::fs::write(record_path(root.path()), b"{torn").expect("torn record");
        assert!(is_recorded(root.path(), 0));
        assert!(recover_at_boot(root.path(), 0, 1).is_err());
        assert!(record_adoption(root.path(), 0, 0, 9, 3).is_err());
    }
}
