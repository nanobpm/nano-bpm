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
//! partition overwrites it) or superseded: when this node becomes the leader
//! or sole voter of the partition again (a leader-durable failover
//! self-promotion, or a reclaim hand-off), [`supersede_adoption`] retires the
//! entry durably BEFORE the new lineage accepts a write
//! (https://github.com/nanobpm/nano-bpm/issues/4280). Otherwise handing
//! voting back to the returning voters is an operator action
//! (https://github.com/nanobpm/nano-bpm/issues/4104).

use std::path::{Path, PathBuf};

use nano_server_storage::handover::crash_point;
use nano_server_storage::marker_files::{WriteStage, write_atomic_with};

use crate::promoted_lineage::{member_dir, raft_dir, sync_dir, sync_dir_if_present, write_atomic};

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
    /// A hand-off reservation from this adopted lineage's incumbent is in
    /// flight (#4280 review): the old voting log is already discarded, and
    /// the member directory may hold the NEW lineage the incumbent transfers
    /// to this node, so boot keeps the sender fence (it hosts a receiver and
    /// pins it) but never discards that directory. Retired once this node
    /// holds the transferred voting role ([`supersede_adoption`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) handoff_reserved: bool,
    /// The reserved hand-off is still being PREPARED (#4303 review): the
    /// member directory may still hold the competing durable core of the
    /// OLD lineage, and the confirmation that moves the vote has not been
    /// sent. Boot must never resume that directory as the transferred
    /// lineage: it discards it and hosts a fresh durable receiver (the vote
    /// cannot have moved). Cleared durably right before the confirmation
    /// ([`complete_handoff_preparation`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) handoff_preparing: bool,
    /// The lineage epoch the reserved hand-off OFFERED (#4303 review): the
    /// durable receiver boot rebuilds is bound to it, so a restart followed
    /// by a higher-epoch offer from the same incumbent rebuilds the receiver
    /// instead of reusing the previous lineage's snapshot. `None` in records
    /// written before this field (see [`Self::offered_handoff_epoch`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) handoff_offered: Option<u64>,
    /// Where the lineage the reserved hand-off transfers began (#5007 review),
    /// written before the member directory, which names it too, is replaced:
    /// a crash in between must not lose it. `None`: not learned for this offer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) handoff_origin: Option<u64>,
}

impl AdoptedPartition {
    /// The offered lineage epoch a reserved hand-off receiver is bound to:
    /// the recorded offer, else the epoch after the adopted one (a legacy
    /// record). Never unbound, so a mismatching offer rebuilds the receiver.
    pub(crate) fn offered_handoff_epoch(&self) -> u64 {
        self.handoff_offered
            .unwrap_or_else(|| self.epoch.saturating_add(1))
    }

    /// The epoch the incumbent of a reserved hand-off leads: the one before
    /// its offer. A renewed offer moves it past the adopted `epoch`.
    pub(crate) fn incumbent_epoch(&self) -> u64 {
        self.offered_handoff_epoch().saturating_sub(1)
    }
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
    write_adoption(root, me, p, epoch, leader, false)
}

/// Like [`record_adoption`], for the live leader the lineage gate selected
/// (#4684): the recorded lineage is gone, so its entry, reserved or not, is
/// replaced even when it names a newer epoch.
pub(crate) fn record_live_leader(
    root: &Path,
    me: u64,
    p: u64,
    epoch: u64,
    leader: u64,
) -> std::io::Result<()> {
    write_adoption(root, me, p, epoch, leader, true)
}

fn write_adoption(
    root: &Path,
    me: u64,
    p: u64,
    epoch: u64,
    leader: u64,
    replace: bool,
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
        handoff_reserved: false,
        handoff_preparing: false,
        handoff_offered: None,
        handoff_origin: None,
    };
    match record.partitions.iter_mut().find(|e| e.partition == p) {
        // An exact duplicate is readable, but not necessarily durable: a prior
        // attempt may have renamed the record and then failed its directory
        // fsync (#4246 review). Fall through and repeat the barriers. A retry
        // of the SAME lineage keeps any hand-off reservation (#4246 review): the
        // member directory may already hold the transferred lineage, and the
        // reservation is what keeps boot from discarding it and replacements
        // from accepting proposals before the durable retirement.
        Some(e) if !replace && (e.epoch, e.leader) == (epoch, leader) => {
            *e = AdoptedPartition {
                handoff_reserved: e.handoff_reserved,
                handoff_preparing: e.handoff_preparing,
                handoff_offered: e.handoff_offered,
                handoff_origin: e.handoff_origin,
                ..entry
            }
        }
        // Never regress (#4246 review): a stale or tie-losing announcement
        // (e.g. one that beat boot recovery to an empty in-memory register)
        // must not replace a newer durable adoption.
        Some(e) if !replace && !crate::fence::wins(e.epoch, e.leader, epoch, leader) => {
            return Err(std::io::Error::other(format!(
                "partition {p}: refusing to replace the recorded adoption of node {}'s \
                 lineage (epoch {}) with the older or tie-losing node {leader} (epoch {epoch})",
                e.leader, e.epoch
            )));
        }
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
    write_atomic_with(&record_path(root), &bytes, |stage| {
        crash_point(match stage {
            WriteStage::Staged => "adoption-record-staged",
            WriteStage::Renamed => "adoption-record-renamed",
        })
    })
}

/// Removes `p`'s old voting log and makes the removal durable. A copy marked
/// to be kept (#4684) is moved aside instead.
pub(crate) fn discard_voting_log(root: &Path, p: u64) -> std::io::Result<()> {
    crate::self_promotion::discard_or_keep(&member_dir(root, p))?;
    sync_dir(&raft_dir(root))
}

/// `record` without partition `p`'s entry, and whether it had one. Pure.
pub(crate) fn without_partition(mut record: AdoptionRecord, p: u64) -> (AdoptionRecord, bool) {
    let before = record.partitions.len();
    record.partitions.retain(|e| e.partition != p);
    let had = record.partitions.len() != before;
    (record, had)
}

/// Durably retires node `me`'s adoption of partition `p` because this node
/// is about to lead (or be the sole voter of) a NEW lineage of `p`
/// (https://github.com/nanobpm/nano-bpm/issues/4280). Call it before the
/// new lineage can accept a write; `Err` means this node must not take
/// leadership. Returns whether an entry was retired.
///
/// Crash ordering: the old voting log is discarded durably FIRST (a crash
/// there leaves the record, so boot still hosts a receiver and finishes the
/// discard; nothing was acknowledged on the new lineage), THEN the entry is
/// removed atomically. Once the entry is gone there is no old voting log
/// left to resume, and boot never discards the new lineage's log.
///
/// `handoff_from`: when the new lineage is a hand-off from incumbent
/// `(leader, epoch)`, the entry is retired only if it adopted THAT
/// incumbent's lineage at an epoch no newer than `epoch`; otherwise (a
/// delayed acknowledgement from an earlier incumbent) it is kept and `Err`
/// refuses the hand-off. The check runs under the record lock.
///
/// Every `Ok` return has made the directory durable, including the
/// no-entry paths: a retry after a failed directory fsync must not report
/// success before the earlier unlink or rename is durable.
pub(crate) fn supersede_adoption(
    root: &Path,
    me: u64,
    p: u64,
    handoff_from: Option<(u64, u64)>,
) -> std::io::Result<bool> {
    let _guard = RECORD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some(record) = read_record(root).map_err(std::io::Error::other)? else {
        retire_barrier(root)?;
        return Ok(false);
    };
    if record.node != me {
        return Err(std::io::Error::other(format!(
            "the adopted receiver lineage record {} names node {} but this is node {me}",
            record_path(root).display(),
            record.node
        )));
    }
    if let (Some(entry), Some((leader, epoch))) = (record.of(p), handoff_from)
        && (entry.leader != leader || entry.epoch > epoch)
    {
        return Err(std::io::Error::other(format!(
            "partition {p}: the hand-off from node {leader} at epoch {epoch} does not \
             supersede the adoption of node {}'s lineage at epoch {}",
            entry.leader, entry.epoch
        )));
    }
    let reserved = record.of(p).is_some_and(|e| e.handoff_reserved);
    let (record, had) = without_partition(record, p);
    if !had {
        retire_barrier(root)?;
        return Ok(false);
    }
    // A reserved entry's old log is already gone; the member directory may
    // now hold the transferred NEW lineage, which must never be discarded.
    if !reserved {
        discard_voting_log(root, p)?;
    }
    #[cfg(test)]
    if SUPERSEDE_CRASH_AFTER_DISCARD.with(|c| c.replace(false)) {
        return Err(std::io::Error::other("injected crash after the discard"));
    }
    if record.partitions.is_empty() {
        crate::promoted_lineage::remove_file_if_present(&record_path(root))?;
        sync_dir(&raft_dir(root))?;
    } else {
        let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
        write_atomic(&record_path(root), &bytes)?;
    }
    Ok(true)
}

/// Requester side of a hand-off reservation from incumbent `(leader,
/// epoch)` (#4280 review): durably fences node `me`'s adoption of `p` as
/// hand-off-reserved instead of removing it, so a crash before the vote
/// transfer still restarts this node as a pinned receiver of the adopted
/// lineage (never the owner of its configured group). Validates the
/// incumbent exactly as [`supersede_adoption`]. Order: the old voting log is
/// discarded durably FIRST (a crash there leaves an unreserved entry, whose
/// boot finishes the discard), THEN the entry is marked reserved atomically.
/// Returns whether an entry is reserved (no entry: nothing to fence).
///
/// `intent`: a leader-durable hand-off target with NO adoption entry
/// (#4303 review). The confirmation that moves the vote must survive a
/// restart, so a reserved entry naming the incumbent is created durably;
/// boot then hosts the partition through the reserved-hand-off path (a
/// durable receiver, the member directory classified fail-closed) instead
/// of a volatile one. When `intent.discard_old` the member directory holds
/// no live durable core and is discarded FIRST, exactly as for an adopted
/// entry, so a reserved directory only ever holds the transferred lineage.
/// An unknown incumbent (`u64::MAX`) is refused: the entry could not name
/// the lineage boot must follow.
pub(crate) fn reserve_adoption_for_handoff(
    root: &Path,
    me: u64,
    p: u64,
    handoff_from: (u64, u64),
    intent: Option<HandoffIntent>,
) -> std::io::Result<bool> {
    let _guard = RECORD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (leader, epoch) = handoff_from;
    let Some(mut record) = read_record(root).map_err(std::io::Error::other)? else {
        let Some(intent) = intent else {
            retire_barrier(root)?;
            return Ok(false);
        };
        let record = AdoptionRecord {
            node: me,
            partitions: Vec::new(),
        };
        return record_handoff_intent(root, record, p, leader, epoch, intent);
    };
    if record.node != me {
        return Err(std::io::Error::other(format!(
            "the adopted receiver lineage record {} names node {} but this is node {me}",
            record_path(root).display(),
            record.node
        )));
    }
    if !record.partitions.iter().any(|e| e.partition == p) {
        let Some(intent) = intent else {
            retire_barrier(root)?;
            return Ok(false);
        };
        return record_handoff_intent(root, record, p, leader, epoch, intent);
    }
    let Some(entry) = record.partitions.iter_mut().find(|e| e.partition == p) else {
        retire_barrier(root)?;
        return Ok(false);
    };
    if entry.leader != leader || entry.epoch > epoch {
        return Err(std::io::Error::other(format!(
            "partition {p}: the hand-off from node {leader} at epoch {epoch} does not \
             supersede the adoption of node {}'s lineage at epoch {}",
            entry.leader, entry.epoch
        )));
    }
    if !entry.handoff_reserved {
        // #4303 (R9238): honour `intent.discard_old` here too. A live durable
        // core (e.g. a predecessor whose retirement timed out) keeps its
        // directory; reserved and preparing are persisted in ONE write, so a
        // crash before the replacement makes boot discard it, and the normal
        // teardown decision replaces the core.
        if intent.is_some_and(|i| !i.discard_old) {
            entry.handoff_preparing = true;
        } else {
            discard_voting_log(root, p)?;
            #[cfg(test)]
            if SUPERSEDE_CRASH_AFTER_DISCARD.with(|c| c.replace(false)) {
                return Err(std::io::Error::other("injected crash after the discard"));
            }
        }
        entry.handoff_reserved = true;
    } else if entry.offered_handoff_epoch() > epoch.saturating_add(1) {
        // #4303 review: a delayed offer older than the one already reserved.
        // Accepting it would downgrade the binding and make boot discard the
        // newer offer's directory (whose vote may already have moved).
        return Err(std::io::Error::other(format!(
            "partition {p}: the hand-off offer {} from node {leader} is older than the reserved \
             offer {}",
            epoch.saturating_add(1),
            entry.offered_handoff_epoch()
        )));
    } else if entry.offered_handoff_epoch() != epoch.saturating_add(1) {
        // #4303 review: a changed offer on an already-reserved entry. The
        // member directory may still hold the PREVIOUS offer's seeded
        // receiver; persisting the new binding alone would let boot register
        // that stale receiver under the new offer. Mark it preparing in the
        // same write, so a crash before the receiver is replaced makes boot
        // discard the directory, and only the replacement clears it
        // ([`complete_handoff_preparation`]).
        entry.handoff_preparing = true;
        entry.handoff_origin = None;
    }
    entry.handoff_offered = Some(epoch.saturating_add(1));
    let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
    write_atomic(&record_path(root), &bytes)?;
    Ok(true)
}

/// How a leader-durable hand-off target with no adoption entry records its
/// confirmation intent ([`reserve_adoption_for_handoff`], #4303 review).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HandoffIntent {
    /// The member directory holds no live durable core, so its old voting
    /// log is discarded before the reserved entry is written.
    pub(crate) discard_old: bool,
}

/// Appends a reserved entry for `p` (incumbent `leader` at `epoch`) to
/// `record` and writes it atomically, after discarding the old voting log
/// when `intent.discard_old`. Caller holds [`RECORD_LOCK`].
fn record_handoff_intent(
    root: &Path,
    mut record: AdoptionRecord,
    p: u64,
    leader: u64,
    epoch: u64,
    intent: HandoffIntent,
) -> std::io::Result<bool> {
    if leader == u64::MAX {
        return Err(std::io::Error::other(format!(
            "partition {p}: the hand-off incumbent is unknown, so its confirmation cannot be \
             recorded durably"
        )));
    }
    if intent.discard_old {
        discard_voting_log(root, p)?;
    }
    record.partitions.push(AdoptedPartition {
        partition: p,
        epoch,
        leader,
        handoff_reserved: true,
        handoff_preparing: !intent.discard_old,
        handoff_offered: Some(epoch.saturating_add(1)),
        handoff_origin: None,
    });
    let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
    std::fs::create_dir_all(raft_dir(root))?;
    // Sync the root unconditionally: another writer (the formed-epoch marker)
    // may have created `raft/` without making its entry durable.
    sync_dir(root)?;
    write_atomic(&record_path(root), &bytes)?;
    Ok(true)
}

/// Durably records where the lineage of the reserved hand-off `reserved` began
/// (#5007 review). Call it before its member directory is replaced; `Err`: do
/// not replace it. The entry must still be bound to that offer.
pub(crate) fn record_handoff_origin(
    root: &Path,
    reserved: AdoptedPartition,
    origin: u64,
) -> std::io::Result<()> {
    let _guard = RECORD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut record = read_record(root).map_err(std::io::Error::other)?;
    let entry = record
        .iter_mut()
        .flat_map(|r| r.partitions.iter_mut())
        .find(|e| {
            e.partition == reserved.partition
                && e.handoff_reserved
                && e.leader == reserved.leader
                && e.offered_handoff_epoch() == reserved.offered_handoff_epoch()
        });
    let Some(entry) = entry else {
        return Err(std::io::Error::other(format!(
            "partition {}: the reserved hand-off changed while its receiver was built",
            reserved.partition
        )));
    };
    // Written even when unchanged: an earlier write may not be durable.
    entry.handoff_origin = Some(origin);
    let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
    write_atomic(&record_path(root), &bytes)
}

/// Ends the preparation of node `me`'s reserved hand-off of `p` (#4303
/// review): called right before the confirmation that moves the vote, once
/// the competing core is retired and the target runs on the durable member
/// directory. From here on boot resumes the directory as the transferred
/// lineage. `offer` is the `(incumbent, offered epoch)` the caller rebuilt
/// its receiver for: an entry bound to any other offer (a concurrent
/// reservation replaced it) is refused and keeps its preparation, so one
/// offer's handler never clears another's (#4303 review). `Err`: the
/// confirmation must not be sent. A no-op when there is no entry.
pub(crate) fn complete_handoff_preparation(
    root: &Path,
    me: u64,
    p: u64,
    offer: (u64, u64),
) -> std::io::Result<()> {
    let _guard = RECORD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some(mut record) = read_record(root).map_err(std::io::Error::other)? else {
        return Ok(());
    };
    if record.node != me {
        return Err(std::io::Error::other(format!(
            "the adopted receiver lineage record {} names node {} but this is node {me}",
            record_path(root).display(),
            record.node
        )));
    }
    let Some(entry) = record.partitions.iter_mut().find(|e| e.partition == p) else {
        return Ok(());
    };
    let (leader, offered) = offer;
    if entry.leader != leader || entry.offered_handoff_epoch() != offered {
        return Err(std::io::Error::other(format!(
            "partition {p}: the reserved hand-off is bound to node {}'s offer {}, not node \
             {leader}'s offer {offered}",
            entry.leader,
            entry.offered_handoff_epoch()
        )));
    }
    if !entry.handoff_preparing {
        // A concurrent handler may have renamed the record but failed its
        // directory sync: repeat the barrier so no confirmation is sent
        // before the cleared preparation is durable (#4303 review).
        return retire_barrier(root);
    }
    entry.handoff_preparing = false;
    let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
    write_atomic(&record_path(root), &bytes)
}

/// The directory barrier every no-op [`supersede_adoption`] return runs, so
/// a retry after a failed fsync never reports success before the earlier
/// unlink or rename is durable. The idempotent
/// [`complete_handoff_preparation`] return runs it too.
fn retire_barrier(root: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    NOOP_BARRIERS.with(|c| c.set(c.get() + 1));
    sync_dir_if_present(&raft_dir(root))
}

#[cfg(test)]
thread_local! {
    /// Test-only count of [`retire_barrier`] calls on this thread.
    pub(crate) static NOOP_BARRIERS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// Test-only crash point: the next [`supersede_adoption`] on this thread
    /// stops after the durable discard, before the record is rewritten.
    pub(crate) static SUPERSEDE_CRASH_AFTER_DISCARD: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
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
    // A committed local promotion (this node was followed, then promoted
    // itself) supersedes an older adoption of the same partition: its
    // lineage lives in the member directory, so it must never be discarded
    // (#4246 review). Drop the superseded entries durably first.
    let marker = crate::promoted_lineage::read_marker(root)?;
    let mut record = reconcile_with_promotion(record, marker.as_ref(), me);
    if record.partitions.is_empty() {
        crate::promoted_lineage::remove_file_if_present(&record_path(root))
            .and_then(|()| sync_dir(&raft_dir(root)))
            .map_err(|e| format!("cannot retire the superseded adoption record: {e}"))?;
        return Ok(None);
    }
    // #4303 review: a hand-off still being prepared never sent the
    // confirmation, so the vote did not move and its member directory may
    // hold the competing core of the OLD lineage. Finish the preparation
    // durably (discard first, then clear the flag below): boot then hosts a
    // fresh durable receiver, never the old voting membership.
    for e in record.partitions.iter_mut().filter(|e| e.handoff_preparing) {
        discard_voting_log(root, e.partition).map_err(|err| {
            format!(
                "cannot discard the prepared hand-off log of partition {}: {err}",
                e.partition
            )
        })?;
        e.handoff_preparing = false;
    }
    let bytes = serde_json::to_vec_pretty(&record).map_err(|e| e.to_string())?;
    write_atomic(&record_path(root), &bytes)
        .map_err(|e| format!("cannot rewrite the adoption record: {e}"))?;
    // A reserved hand-off's member directory may hold the newer lineage
    // transferred to this node (#4280 review): never discard it.
    for e in record.partitions.iter().filter(|e| !e.handoff_reserved) {
        discard_voting_log(root, e.partition).map_err(|err| {
            format!(
                "cannot discard the superseded voting log of partition {}: {err}",
                e.partition
            )
        })?;
    }
    Ok(Some(record))
}

/// Durably drops every entry of node `me`'s adoption record that its
/// COMMITTED promotion marker supersedes (#4280 review), WITHOUT discarding
/// any voting log: the promoted lineage lives in the member directory. Call
/// it only after the marker committed. A no-op without a record or marker.
pub(crate) fn retire_superseded_by_marker(root: &Path, me: u64) -> std::io::Result<()> {
    let _guard = RECORD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some(record) = read_record(root).map_err(std::io::Error::other)? else {
        return Ok(());
    };
    let marker = crate::promoted_lineage::read_marker(root).map_err(std::io::Error::other)?;
    let before = record.partitions.len();
    let record = reconcile_with_promotion(record, marker.as_ref(), me);
    if record.partitions.len() == before {
        return Ok(());
    }
    if record.partitions.is_empty() {
        crate::promoted_lineage::remove_file_if_present(&record_path(root))?;
        sync_dir(&raft_dir(root))
    } else {
        let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
        write_atomic(&record_path(root), &bytes)
    }
}

/// Drops every adoption a committed local promotion of `me` supersedes:
/// the marker's `(epoch, me)` wins over (or equals) the adopted value. Pure.
pub(crate) fn reconcile_with_promotion(
    mut record: AdoptionRecord,
    marker: Option<&crate::promoted_lineage::PromotionMarker>,
    me: u64,
) -> AdoptionRecord {
    let Some(marker) = marker else {
        return record;
    };
    if marker.node != me {
        return record;
    }
    record
        .partitions
        .retain(|e| match marker.epoch_of(e.partition) {
            Some(epoch) => {
                !((epoch, me) == (e.epoch, e.leader)
                    || crate::fence::wins(e.epoch, e.leader, epoch, me))
            }
            None => true,
        });
    record
}

/// The adoption token an installer may pass on (#3704 review): `observed`
/// only when the pending adoption is durably `persisted`, else 0, which
/// completes no adoption and leaves it pending (fenced, and retried by a
/// duplicate announcement).
pub(crate) fn completion_token(observed: u64, persisted: bool) -> u64 {
    if persisted { observed } else { 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unpersisted_adoption_completes_nothing() {
        assert_eq!(completion_token(7, true), 7);
        assert_eq!(completion_token(7, false), 0);
        assert_eq!(completion_token(0, false), 0);
    }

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
                    leader: 3,
                    handoff_reserved: false,
                    handoff_preparing: false,
                    handoff_offered: None,
                    handoff_origin: None,
                },
                AdoptedPartition {
                    partition: 1,
                    epoch: 12,
                    leader: 2,
                    handoff_reserved: false,
                    handoff_preparing: false,
                    handoff_offered: None,
                    handoff_origin: None,
                },
            ]
        );
    }

    #[test]
    fn a_regressing_adoption_is_refused_and_a_duplicate_is_idempotent() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record");
        // A stale announcement arriving before boot recovery.
        assert!(record_adoption(root.path(), 0, 0, 8, 1).is_err());
        // A tie-losing one (same epoch, higher node id).
        assert!(record_adoption(root.path(), 0, 0, 9, 4).is_err());
        record_adoption(root.path(), 0, 0, 9, 3).expect("duplicate");
        let r = read_record(root.path()).expect("read").expect("record");
        assert_eq!(r.of(0).map(|e| (e.epoch, e.leader)), Some((9, 3)));
        record_adoption(root.path(), 0, 0, 9, 2).expect("tie-winning");
    }

    /// #4246 review: a readable duplicate may not be durable (a prior attempt
    /// renamed the record, then failed its directory fsync), so a retry must
    /// repeat the write barriers rather than return early.
    #[cfg(unix)]
    #[test]
    fn a_duplicate_adoption_repeats_the_durability_barriers() {
        use std::os::unix::fs::MetadataExt;
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record");
        let before = std::fs::metadata(record_path(root.path()))
            .expect("record")
            .ino();
        record_adoption(root.path(), 0, 0, 9, 3).expect("duplicate");
        let after = std::fs::metadata(record_path(root.path()))
            .expect("record")
            .ino();
        assert_ne!(before, after, "the duplicate re-ran the atomic write");
    }

    #[test]
    fn a_later_local_promotion_supersedes_the_adoption_at_boot() {
        use crate::promoted_lineage::{PromotedPartition, PromotionMarker, commit_marker};
        let root = tempfile::tempdir().expect("tempdir");
        // Follow observer 3's lineage, then get promoted at a newer epoch.
        record_adoption(root.path(), 4, 0, 9, 3).expect("record");
        let log = member_dir(root.path(), 0);
        std::fs::create_dir_all(&log).expect("promoted lineage log");
        commit_marker(
            root.path(),
            &PromotionMarker {
                node: 4,
                generation: 1,
                partitions: vec![PromotedPartition {
                    partition: 0,
                    epoch: 10,
                }],
            },
        )
        .expect("marker");
        assert_eq!(recover_at_boot(root.path(), 4, 1), Ok(None));
        assert!(
            log.exists(),
            "the promoted lineage's log survives the restart"
        );
        assert!(!is_recorded(root.path(), 0));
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

    /// #4280: retiring an adoption removes only that partition's entry, after
    /// a durable discard of any leftover old voting log; the last entry
    /// removes the record file.
    #[test]
    fn superseding_retires_only_that_partition() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record p0");
        record_adoption(root.path(), 0, 1, 9, 3).expect("record p1");
        let leftover = member_dir(root.path(), 0);
        std::fs::create_dir_all(&leftover).expect("leftover old log");
        assert_eq!(supersede_adoption(root.path(), 0, 0, None).ok(), Some(true));
        assert!(!leftover.exists(), "the old voting log can never resume");
        assert!(!is_recorded(root.path(), 0));
        assert!(is_recorded(root.path(), 1));
        assert_eq!(
            supersede_adoption(root.path(), 0, 0, None).ok(),
            Some(false)
        );
        assert_eq!(supersede_adoption(root.path(), 0, 1, None).ok(), Some(true));
        assert!(!record_path(root.path()).exists());
        assert_eq!(
            supersede_adoption(root.path(), 0, 1, None).ok(),
            Some(false)
        );
    }

    /// #4280: a record that cannot be read or names another node refuses
    /// the supersede, so the caller does not take leadership.
    #[test]
    fn an_unupdatable_record_refuses_the_supersede() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 1, 0, 9, 3).expect("record");
        assert!(
            supersede_adoption(root.path(), 0, 0, None).is_err(),
            "foreign"
        );
        std::fs::write(record_path(root.path()), b"{torn").expect("torn");
        assert!(
            supersede_adoption(root.path(), 1, 0, None).is_err(),
            "unreadable"
        );
    }

    /// #4280: a crash between the discard and the record update leaves the
    /// old adoption (boot hosts a receiver, no log to resume); a crash after
    /// the update boots with no adoption and keeps the new lineage's log.
    #[test]
    fn a_crash_at_any_supersede_step_never_resumes_the_old_log() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record");
        std::fs::create_dir_all(member_dir(root.path(), 0)).expect("leftover");
        SUPERSEDE_CRASH_AFTER_DISCARD.with(|c| c.set(true));
        assert!(supersede_adoption(root.path(), 0, 0, None).is_err());
        assert!(!member_dir(root.path(), 0).exists());
        let boot = recover_at_boot(root.path(), 0, 1).expect("boot");
        assert_eq!(boot.and_then(|r| r.of(0)).map(|e| e.epoch), Some(9));

        assert_eq!(supersede_adoption(root.path(), 0, 0, None).ok(), Some(true));
        // The new lineage writes its log after the supersede.
        let new_log = member_dir(root.path(), 0);
        std::fs::create_dir_all(&new_log).expect("new lineage log");
        assert_eq!(recover_at_boot(root.path(), 0, 1), Ok(None));
        assert!(
            new_log.exists(),
            "boot never deletes the newer lineage's log"
        );
    }

    /// #4280 review: a delayed hand-off acknowledgement from an earlier
    /// incumbent (another leader, or an older epoch than the adoption)
    /// never retires the newer adoption; the matching incumbent does.
    #[test]
    fn a_stale_handoff_never_retires_a_newer_adoption() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record");
        assert!(supersede_adoption(root.path(), 0, 0, Some((2, 20))).is_err());
        assert!(supersede_adoption(root.path(), 0, 0, Some((3, 8))).is_err());
        assert!(is_recorded(root.path(), 0), "the newer adoption stands");
        assert_eq!(
            supersede_adoption(root.path(), 0, 0, Some((3, 9))).ok(),
            Some(true)
        );
    }

    /// #4280 review: a retry after the entry or file is already gone still
    /// makes the directory durable before it reports success.
    #[test]
    fn a_retry_with_nothing_to_retire_still_syncs_the_directory() {
        let root = tempfile::tempdir().expect("tempdir");
        let barriers = || NOOP_BARRIERS.with(std::cell::Cell::get);
        // No raft directory at all (a fresh node): nothing to sync.
        assert_eq!(
            supersede_adoption(root.path(), 0, 0, None).ok(),
            Some(false)
        );
        record_adoption(root.path(), 0, 1, 9, 3).expect("record p1");
        let before = barriers();
        // Entry absent, record present.
        assert_eq!(
            supersede_adoption(root.path(), 0, 0, None).ok(),
            Some(false)
        );
        assert_eq!(barriers(), before + 1);
        assert_eq!(supersede_adoption(root.path(), 0, 1, None).ok(), Some(true));
        // File absent (a retry after the unlink).
        let before = barriers();
        assert_eq!(
            supersede_adoption(root.path(), 0, 1, None).ok(),
            Some(false)
        );
        assert_eq!(barriers(), before + 1);
    }

    /// #4303 review: a leader-durable hand-off target with no adoption entry
    /// records its confirmation intent durably (a reserved entry naming the
    /// incumbent), with or without an existing record; without intent nothing
    /// is written; an unknown incumbent is refused.
    #[test]
    fn a_handoff_without_an_adoption_records_its_intent_durably() {
        let discard = Some(HandoffIntent { discard_old: true });
        // No record at all.
        let root = tempfile::tempdir().expect("tempdir");
        assert!(!reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), None).expect("noop"));
        assert_eq!(read_record(root.path()).expect("read"), None);
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (u64::MAX, 10), discard).is_err());
        assert_eq!(read_record(root.path()).expect("read"), None);
        let dir = member_dir(root.path(), 1);
        std::fs::create_dir_all(&dir).expect("old log");
        std::fs::write(dir.join("old"), b"x").expect("old log");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), discard).expect("intent"));
        assert!(!dir.exists(), "the old voting log is discarded first");
        let e = read_record(root.path())
            .expect("read")
            .expect("record")
            .of(1)
            .expect("entry");
        assert_eq!((e.epoch, e.leader, e.handoff_reserved), (10, 2, true));
        // A record for another partition gains the entry; a live durable
        // core's directory is kept.
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 0, 9, 3).expect("record p0");
        let dir = member_dir(root.path(), 1);
        std::fs::create_dir_all(&dir).expect("live log");
        let keep = Some(HandoffIntent { discard_old: false });
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("intent"));
        assert!(
            dir.exists(),
            "a live durable core's directory is never discarded"
        );
        let r = read_record(root.path()).expect("read").expect("record");
        assert!(r.of(0).is_some_and(|e| !e.handoff_reserved));
        assert!(r.of(1).is_some_and(|e| e.handoff_reserved));
    }

    /// #4303 review: a hand-off prepared next to a competing durable core
    /// (no discard) is recorded as PREPARING. A crash before the competing
    /// core is retired restarts on a discarded directory (the vote never
    /// moved), never on the old voting membership; once the preparation is
    /// completed (right before the confirmation) boot keeps the directory.
    #[test]
    fn a_preparing_handoff_never_resumes_the_old_membership_at_boot() {
        let keep = Some(HandoffIntent { discard_old: false });
        let root = tempfile::tempdir().expect("tempdir");
        let dir = member_dir(root.path(), 1);
        std::fs::create_dir_all(&dir).expect("old core");
        std::fs::write(dir.join("old-snapshot"), b"x").expect("old core");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("intent"));
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| e.handoff_reserved && e.handoff_preparing));
        // Crash before the rebuild: boot discards the old lineage durably and
        // clears the preparation, keeping the reserved fence.
        let boot = recover_at_boot(root.path(), 0, 2)
            .expect("boot")
            .expect("record");
        assert!(!dir.exists(), "the old voting membership is never resumed");
        assert!(
            boot.of(1)
                .is_some_and(|e| e.handoff_reserved && !e.handoff_preparing)
        );
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| !e.handoff_preparing), "cleared durably");

        // Completed preparation: the directory (now the transferred lineage)
        // survives boot.
        let root = tempfile::tempdir().expect("tempdir");
        let dir = member_dir(root.path(), 1);
        std::fs::create_dir_all(&dir).expect("old core");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("intent"));
        complete_handoff_preparation(root.path(), 0, 1, (2, 11)).expect("complete");
        assert!(complete_handoff_preparation(root.path(), 1, 1, (2, 11)).is_err());
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| e.handoff_reserved && !e.handoff_preparing));
        std::fs::write(dir.join("new-lineage"), b"x").expect("new lineage");
        recover_at_boot(root.path(), 0, 2).expect("boot");
        assert!(
            dir.join("new-lineage").exists(),
            "the transferred lineage is kept"
        );
        // No record: completing is a no-op.
        let root = tempfile::tempdir().expect("tempdir");
        complete_handoff_preparation(root.path(), 0, 1, (2, 11)).expect("noop");
    }

    /// #5007 review: the origin belongs to one offer. It survives a repeated
    /// adoption, reservation and boot, never a changed offer, and a rebuild for
    /// a superseded offer cannot write it.
    #[test]
    fn a_hand_off_origin_stays_with_its_offer() {
        let keep = Some(HandoffIntent { discard_old: false });
        let root = tempfile::tempdir().expect("tempdir");
        let entry = || {
            read_record(root.path())
                .expect("read")
                .and_then(|r| r.of(1))
                .expect("entry")
        };
        record_adoption(root.path(), 0, 1, 10, 2).expect("adopted");
        assert!(record_handoff_origin(root.path(), entry(), 7).is_err());
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("11"));
        let first = entry();
        assert_eq!(first.handoff_origin, None, "not learned yet");
        record_handoff_origin(root.path(), first, 7).expect("recorded");
        record_adoption(root.path(), 0, 1, 10, 2).expect("repeated");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("again"));
        recover_at_boot(root.path(), 0, 2).expect("boot");
        assert_eq!(entry().handoff_origin, Some(7));

        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 12), keep).expect("13"));
        assert_eq!(entry().handoff_origin, None, "another offer");
        assert!(record_handoff_origin(root.path(), first, 7).is_err());
        assert_eq!(entry().handoff_origin, None);
    }

    /// #4303 review: a second ACK handler that finds the preparation already
    /// cleared must repeat the directory barrier before it may confirm, so a
    /// first completion whose rename landed but whose directory sync failed
    /// never lets a confirmation through on an undurable record.
    #[test]
    fn an_already_completed_preparation_repeats_the_directory_barrier() {
        let keep = Some(HandoffIntent { discard_old: false });
        let root = tempfile::tempdir().expect("tempdir");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("intent"));
        complete_handoff_preparation(root.path(), 0, 1, (2, 11)).expect("first");
        let barriers = || NOOP_BARRIERS.with(std::cell::Cell::get);
        let before = barriers();
        complete_handoff_preparation(root.path(), 0, 1, (2, 11)).expect("idempotent");
        assert_eq!(
            barriers(),
            before + 1,
            "the idempotent path re-syncs the directory"
        );
    }

    /// #4303 (R9238): a hand-off on an EXISTING adoption entry whose durable
    /// core is still live (its retirement timed out) honours
    /// `discard_old: false`: the directory is kept, and reserved and
    /// preparing are persisted in one write, so the teardown decision can
    /// replace the core and the retry can complete. `discard_old: true` (or
    /// no intent) still discards first.
    #[test]
    fn an_existing_adoption_with_a_live_core_keeps_its_directory_and_prepares() {
        let keep = Some(HandoffIntent { discard_old: false });
        let root = tempfile::tempdir().expect("tempdir");
        let log = member_dir(root.path(), 1);
        std::fs::create_dir_all(&log).expect("live core log");
        record_adoption(root.path(), 0, 1, 10, 2).expect("adopted");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("reserve"));
        assert!(log.exists(), "the live core's directory is kept");
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| e.handoff_reserved && e.handoff_preparing));
        complete_handoff_preparation(root.path(), 0, 1, (2, 11)).expect("confirm");
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| e.handoff_reserved && !e.handoff_preparing));

        let discard = Some(HandoffIntent { discard_old: true });
        let root = tempfile::tempdir().expect("tempdir");
        let log = member_dir(root.path(), 1);
        std::fs::create_dir_all(&log).expect("old log");
        record_adoption(root.path(), 0, 1, 10, 2).expect("adopted");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), discard).expect("ok"));
        assert!(!log.exists(), "discarded first");
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| e.handoff_reserved && !e.handoff_preparing));
    }

    /// #4303 review: a delayed offer below the reserved one is refused and
    /// leaves the newer binding intact (13 -> 11 downgrade), and completing
    /// the preparation for a stale offer neither succeeds nor clears the
    /// newer offer's preparation.
    #[test]
    fn a_stale_offer_never_downgrades_or_completes_a_newer_reservation() {
        let keep = Some(HandoffIntent { discard_old: false });
        let root = tempfile::tempdir().expect("tempdir");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).expect("11"));
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 12), keep).expect("13"));
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), keep).is_err());
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| e.offered_handoff_epoch() == 13 && e.handoff_preparing));
        assert!(complete_handoff_preparation(root.path(), 0, 1, (2, 11)).is_err());
        assert!(complete_handoff_preparation(root.path(), 0, 1, (3, 13)).is_err());
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| e.handoff_preparing), "13 still preparing");
        complete_handoff_preparation(root.path(), 0, 1, (2, 13)).expect("13");
        let e = read_record(root.path())
            .expect("read")
            .and_then(|r| r.of(1));
        assert!(e.is_some_and(|e| !e.handoff_preparing));
    }

    /// #4280 review: a hand-off reservation keeps a durable fence (the
    /// entry, marked reserved) so a crash before the vote transfer restarts
    /// a pinned receiver; boot never discards the member directory of a
    /// reserved entry (it may hold the transferred newer lineage), and the
    /// final retirement removes the entry without a discard either.
    #[test]
    fn a_reserved_handoff_keeps_the_fence_and_never_discards_the_new_log() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 1, 10, 2).expect("record");
        let dir = member_dir(root.path(), 1);
        std::fs::create_dir_all(&dir).expect("old log");
        std::fs::write(dir.join("old"), b"x").expect("old log");
        // A stale incumbent is refused and nothing changes.
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (3, 10), None).is_err());
        assert!(dir.exists());
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), None).expect("reserve"));
        assert!(!dir.exists(), "the old voting log is discarded first");
        let e = read_record(root.path())
            .expect("read")
            .expect("record")
            .of(1)
            .expect("entry");
        assert!(e.handoff_reserved);
        // The transferred lineage now lives in the member directory.
        std::fs::create_dir_all(&dir).expect("new log");
        std::fs::write(dir.join("new"), b"y").expect("new log");
        let rec = recover_at_boot(root.path(), 0, 2)
            .expect("boot")
            .expect("record");
        assert!(rec.of(1).is_some(), "boot keeps the fence");
        assert!(
            dir.join("new").exists(),
            "boot never discards the new lineage"
        );
        assert!(supersede_adoption(root.path(), 0, 1, None).expect("retire"));
        assert!(dir.join("new").exists(), "retirement never discards it");
        assert!(!is_recorded(root.path(), 1));
    }

    /// #4303 review: a seeded receiver of offer 11 survives; offer 13 is
    /// reserved and the node crashes before the receiver is replaced. Boot
    /// must discard the stale seeded directory rather than host it as offer
    /// 13's receiver. Red before: the changed offer was not preparing, so
    /// boot kept the old snapshot.
    #[test]
    fn a_restart_between_a_changed_offer_and_the_rebuild_discards_the_old_receiver() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 1, 10, 2).expect("record");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), None).expect("reserve"));
        let dir = member_dir(root.path(), 1);
        std::fs::create_dir_all(&dir).expect("seeded");
        std::fs::write(dir.join("old-seed"), b"term-10").expect("seeded");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 12), None).expect("again"));
        // crash here, before the receiver is rebuilt
        let rec = recover_at_boot(root.path(), 0, 2)
            .expect("boot")
            .expect("record");
        let e = rec.of(1).expect("entry");
        assert!(e.handoff_reserved && !e.handoff_preparing);
        assert_eq!(e.offered_handoff_epoch(), 13);
        assert!(
            !dir.join("old-seed").exists(),
            "the stale seed is discarded"
        );
    }

    /// #4303 review: a reserved entry records the OFFERED lineage epoch, so
    /// the receiver boot rebuilds stays bound to it; a later, higher-epoch
    /// offer from the same incumbent re-binds it (a restart then never reuses
    /// the previous lineage's seeded receiver). Red before: no offer was
    /// persisted and boot registered the receiver unbound.
    #[test]
    fn a_reserved_handoff_records_and_rebinds_its_offered_epoch() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 1, 10, 2).expect("record");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), None).expect("reserve"));
        let read = |root: &Path| {
            read_record(root)
                .expect("read")
                .expect("record")
                .of(1)
                .expect("entry")
        };
        assert_eq!(read(root.path()).offered_handoff_epoch(), 11);
        assert!(!read(root.path()).handoff_preparing);
        // A same-offer retry does not reopen the preparation.
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), None).expect("same"));
        assert!(!read(root.path()).handoff_preparing);
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 12), None).expect("again"));
        let e = read(root.path());
        assert_eq!(e.handoff_offered, Some(13));
        assert!(
            e.handoff_preparing,
            "a changed offer is preparing until replaced"
        );
        assert!(!crate::adopted_lineage_guard::receiver_bound_to(
            Some(11),
            e.offered_handoff_epoch()
        ));
        // A same-lineage adoption retry keeps the binding.
        record_adoption(root.path(), 0, 1, 10, 2).expect("retry");
        assert_eq!(read(root.path()).handoff_offered, Some(13));
        // The intent path (no adoption entry) binds too.
        let fresh = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(member_dir(fresh.path(), 1)).expect("old log");
        assert!(
            reserve_adoption_for_handoff(
                fresh.path(),
                0,
                1,
                (2, 4),
                Some(HandoffIntent { discard_old: true })
            )
            .expect("intent")
        );
        assert_eq!(read(fresh.path()).handoff_offered, Some(5));
        // A legacy record (no field) is never unbound.
        let legacy: AdoptedPartition =
            serde_json::from_str(r#"{"partition":1,"epoch":7,"leader":2,"handoff_reserved":true}"#)
                .expect("legacy");
        assert_eq!(legacy.offered_handoff_epoch(), 8);
    }

    /// A same-lineage retry of `record_adoption` (e.g. shutdown recovery
    /// repeating a persist) never drops a hand-off reservation (#4246 review).
    #[test]
    fn a_same_lineage_retry_keeps_the_handoff_reservation() {
        let root = tempfile::tempdir().expect("tempdir");
        record_adoption(root.path(), 0, 1, 10, 2).expect("record");
        assert!(reserve_adoption_for_handoff(root.path(), 0, 1, (2, 10), None).expect("reserve"));
        let dir = member_dir(root.path(), 1);
        std::fs::create_dir_all(&dir).expect("new log");
        std::fs::write(dir.join("new"), b"y").expect("new log");
        record_adoption(root.path(), 0, 1, 10, 2).expect("retry");
        let e = read_record(root.path())
            .expect("read")
            .expect("record")
            .of(1)
            .expect("entry");
        assert!(e.handoff_reserved, "the retry keeps the reservation");
        recover_at_boot(root.path(), 0, 2).expect("boot");
        assert!(
            dir.join("new").exists(),
            "boot never discards the new lineage"
        );
    }

    /// The reserved flag is additive: a record written before it decodes
    /// unreserved, and an unreserved entry serializes without it.
    #[test]
    fn the_reserved_flag_is_backward_compatible() {
        let old = br#"{"node":0,"partitions":[{"partition":1,"epoch":10,"leader":2}]}"#;
        let r: AdoptionRecord = serde_json::from_slice(old).expect("old record");
        assert!(!r.of(1).expect("entry").handoff_reserved);
        let out = serde_json::to_string(&r).expect("json");
        assert!(!out.contains("handoff_reserved"));
    }
}
