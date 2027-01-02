//! The history side of the read model (ADR 0075, slice 1).
//!
//! With the split on, a partition's hot store holds active work and a
//! [`HistoryStore`] holds completed instances. The split is off by default.
//!
//! [`HistoryStore`] is the seam between the two. The callers (mover, retention,
//! deletion, reads) speak only the types in this file, none of which names
//! SQLite, so another implementation can replace the embedded one
//! ([`sqlite::SqliteHistory`]).
//!
//! # The guarantee
//!
//! The hot store owns every unit until [`HistoryStore::hand_off`] returns
//! [`HandOff::Released`]; from then on the history store owns it. At every
//! instant, also across a crash or a power loss, exactly one of them does, and
//! a reader that opens its hot snapshot first sees the unit exactly once
//! (H1). A sequence number is never reused (H2). *How* an implementation gets
//! there is its own business.
//!
//! See `docs/history-retention.md` for the operator's view.

mod age_clock;
pub(crate) mod codec;
pub mod copy;
pub mod exchange;
pub(super) mod hot;
mod incomplete;
mod lookup;
mod mover;
pub(super) mod projection;
pub(super) mod recovery;
pub use recovery::ReplayEnd;
pub mod ranges;
mod retention;
pub use retention::{ArchiveProgress, ArchiveTo, RetentionSummary};
pub(crate) mod shadow;
pub(crate) mod sources;
pub mod split;
pub mod sqlite;
#[cfg(test)]
mod tests;
mod watch;

use std::collections::BTreeMap;
use std::fmt;

use nanobpmn_engine_core::Key;

/// What a history store holds: a process instance with all its rows, or a
/// message correlation projected on another partition than its instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnitId {
    /// A process instance.
    Instance(Key),
    /// A remote correlation, by its message and subscription key.
    Correlation(Key, Key),
}

impl UnitId {
    /// `(kind, key, sub key)`: the stored form.
    pub(crate) fn parts(self) -> (i64, i64, i64) {
        match self {
            Self::Instance(k) => (0, k as i64, 0),
            Self::Correlation(m, s) => (1, m as i64, s as i64),
        }
    }

    pub(crate) fn from_parts(kind: i64, key: i64, sub: i64) -> Self {
        if kind == 0 {
            Self::Instance(key as Key)
        } else {
            Self::Correlation(key as Key, sub as Key)
        }
    }
}

/// One stored value, independent of the database that holds it.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    /// SQL `NULL`.
    Null,
    /// An integer.
    Int(i64),
    /// A floating-point number.
    Real(f64),
    /// Text.
    Text(String),
    /// Bytes.
    Blob(Vec<u8>),
}

/// The rows a unit has in one read-model table, in insertion order.
#[derive(Debug, Clone, PartialEq)]
pub struct TableRows {
    /// Table name.
    pub table: String,
    /// Column names, in the order of each row's cells.
    pub columns: Vec<String>,
    /// The rows.
    pub rows: Vec<Vec<Cell>>,
}

/// One unit with everything that moves with it.
#[derive(Debug, Clone, PartialEq)]
pub struct Unit {
    /// Which unit.
    pub id: UnitId,
    /// The process instance it belongs to: itself, or a correlation's.
    pub instance_key: Key,
    /// Every ancestor instance, recorded when the instance was created, so a
    /// deletion reaches it after the instances in between have expired (H4).
    pub ancestors: Vec<Key>,
    /// Log lineage; rises when the authoritative log lost events (H6).
    pub epoch: u64,
    /// Log position of the last event applied to it (H3). Every replica that
    /// projects the same log computes the same value.
    pub revision: u64,
    /// Log position of its creation, `0` when unknown (from before the split).
    pub created: u64,
    /// End time, `0` when unknown. A remote correlation never has one: only the
    /// owning partition knows when the instance ended.
    pub end_ms: i64,
    /// A remote correlation's consumption-time process definition (H7).
    pub definition: Option<String>,
    /// Its rows.
    pub rows: Vec<TableRows>,
}

/// A batch the mover hands off.
#[derive(Debug, Clone)]
pub struct Batch {
    /// Its sequence number, never used before (H2).
    pub seq: u64,
    /// The segment that takes it: the newest.
    pub segment: u64,
    /// The units.
    pub units: Vec<Unit>,
}

/// What became of a [`Batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandOff {
    /// The history store owns every unit of the batch.
    Released,
    /// The hot store still owns every unit; the copy is ignored and replaced
    /// by a later batch.
    Refused,
}

/// A part of the history that retention drops as a whole. The embedded store
/// has one file per segment.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Segment {
    /// Its number; never reused.
    pub id: u64,
    /// No batch goes into it any more.
    pub sealed: bool,
    /// When it was opened.
    pub opened_ms: i64,
    /// Units handed to it. Copies removed since still count, so this only says
    /// when the segment is full, never how much history is held.
    pub units: u64,
    /// Bytes it takes.
    pub bytes: u64,
    /// Lowest and highest process instance key in it (`min > max` when empty).
    pub min_key: i64,
    /// See `min_key`.
    pub max_key: i64,
    /// Highest sequence number in it.
    pub last_seq: u64,
    /// Removals up to this version have been carried out in it.
    pub applied: u64,
}

/// Why units leave the history without expiring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeReason {
    /// A late change took the instance back to the hot store. The old copy
    /// must outlive the hot one, so it is removed only after the next hand-off.
    Recalled,
    /// A rebuild replaced or withdrew it. The old copy must never come back.
    Retracted,
}

/// Hides every copy of a unit up to a sequence number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Purge {
    /// Which unit.
    pub id: UnitId,
    /// Copies up to this sequence number are void.
    pub upto_seq: u64,
    /// The removal version this purge was given.
    pub version: u64,
    /// Why.
    pub reason: PurgeReason,
}

/// The evidence that retention dropped a unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Expired {
    /// Which unit.
    pub id: UnitId,
    /// The segment it was dropped with.
    pub segment: u64,
    /// See [`Unit::revision`].
    pub revision: u64,
    /// The removal version of the drop, or of the revocation.
    pub version: u64,
    /// The log lost events the unit contained, or the engine runs it again:
    /// its key is free for another instance, and this proves nothing.
    pub revoked: bool,
}

/// The ownership record: what the hot store says about the history. Held in
/// the hot store, and mirrored by [`HistoryStore::confirm`] so that ownership
/// can be proven after the hot store is lost (H5).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Ownership {
    /// Identifies the pair of stores; a history never joins a foreign hot store.
    pub store_id: i64,
    /// Log lineage.
    pub epoch: u64,
    /// Rises with every removal. A read whose snapshot is older than a
    /// removal it runs into starts over.
    pub version: u64,
    /// Counts the confirmations: the hot store commits the next number before
    /// the mirror gets it, so a hot store with a lower one is an older copy.
    pub confirmations: u64,
    /// Batches up to this number belong to the history.
    pub committed_seq: u64,
    /// No sequence number at or above this one was ever used.
    pub next_seq: u64,
    /// No segment number at or above this one was ever used.
    pub next_segment: u64,
    /// The log position the hot store had reached.
    pub cursor: u64,
    /// The highest position it ever reached.
    pub high_position: u64,
    /// The log must reach back to here to rebuild what only the hot store has.
    /// `0` when that cannot be known.
    pub safe_position: u64,
    /// The log may be compacted up to here.
    pub log_bound: u64,
    /// Whether there must be a file with incomplete records beside the hot
    /// store (L4). Only this tells that it expired from that it is lost.
    pub incomplete: bool,
    /// The catalogue. Only it proves that a segment expired (L1).
    pub segments: Vec<Segment>,
    /// Voided copies not yet removed everywhere.
    pub purges: Vec<Purge>,
    /// Deleted instances, with the version of the deletion.
    pub tombstones: BTreeMap<Key, u64>,
    /// Keys whose deletion no longer counts: the log lost the deleted instance
    /// and gave its key to another one. The mirror forgets those deletions.
    pub revoked_tombstones: Vec<Key>,
    /// Units that expired: the proof that a missing one is not lost.
    pub expired: Vec<Expired>,
    /// Definitions received for remote correlations not yet handed off (H7).
    pub answers: Vec<CorrelationAnswer>,
    /// Definitions for other partitions they have not acknowledged. An active
    /// instance does not hold the log, so this is all that repeats them.
    pub unsent: Vec<UnsentAnswer>,
}

/// A definition another partition has not acknowledged, and where the log has
/// the consumption it is from: it goes when the log loses that.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsentAnswer {
    /// What to send.
    pub answer: CorrelationAnswer,
    /// The log position of the consumption.
    pub position: u64,
    /// `false` for a consumption from before the split: it is at `position` or
    /// before.
    pub exact: bool,
}

/// What the instance's partition tells the message's partition about a
/// correlation, so that the correlation outlives the instance (H7).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CorrelationAnswer {
    /// The message.
    pub message_key: Key,
    /// The subscription.
    pub subscription_key: Key,
    /// The instance that consumed it.
    pub instance_key: Key,
    /// The definition the instance had then; `None` if it is not known there.
    pub definition: Option<String>,
    /// The instance's ancestors.
    pub ancestors: Vec<Key>,
}

/// Which segments a read needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// All of them.
    All,
    /// Those that may hold this process instance.
    Instance(Key),
    /// This one.
    Segment(u64),
}

/// One unit as a view lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldUnit {
    /// Which unit.
    pub id: UnitId,
    /// The batch that brought it.
    pub seq: u64,
    /// The process instance it belongs to.
    pub instance_key: Key,
    /// That instance's ancestors.
    pub ancestors: Vec<Key>,
    /// See [`Unit::epoch`].
    pub epoch: u64,
    /// See [`Unit::revision`].
    pub revision: u64,
    /// See [`Unit::created`].
    pub created: u64,
    /// See [`Unit::definition`].
    pub definition: Option<String>,
}

/// An indexed column, and the values looked for in it.
pub type Narrow = (&'static str, Vec<rusqlite::types::Value>);

/// A consistent, read-only state of the history.
pub trait HistoryView: Send {
    /// Every copy held, including void ones: the caller applies the ownership
    /// record it opened the view with.
    fn units(&self) -> Result<Vec<HeldUnit>, HistoryError>;
    /// The copies of the next whole batches above `after`, up to `last`, in
    /// batch order: as few batches as hold `limit` copies. Empty when there is
    /// none. Reads no other copy.
    fn batches(&self, after: u64, last: u64, limit: usize) -> Result<Vec<HeldUnit>, HistoryError>;
    /// The copies of one unit.
    fn find(&self, id: UnitId) -> Result<Vec<HeldUnit>, HistoryError>;
    /// The copies here, void ones included, that descend from `ancestor`.
    fn descendants(&self, ancestor: Key) -> Result<Vec<HeldUnit>, HistoryError>;
    /// Visits the instance copies that may have rows in `table` with one of
    /// `values` in `column`, or any row there without `narrow`, each with all
    /// its rows of that table. The caller applies the condition again.
    fn rows(
        &self,
        table: &str,
        narrow: Option<&Narrow>,
        visit: &mut dyn FnMut(HeldUnit, TableRows) -> Result<(), HistoryError>,
    ) -> Result<(), HistoryError>;
    /// The full unit of batch `seq`.
    fn read(&self, id: UnitId, seq: u64) -> Result<Option<Unit>, HistoryError>;
}

/// The bytes a segment takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentSize {
    /// What changes only with its content.
    pub content: u64,
    /// Its write-ahead log. That can go at any time without a change of the
    /// content: when the last reader of the segment ends.
    pub log: u64,
}

impl SegmentSize {
    /// All of it.
    pub fn total(self) -> u64 {
        self.content.saturating_add(self.log)
    }
}

/// Where a history store keeps the history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// On each node, for that node alone. What one node has says nothing about
    /// what another has.
    PerNode,
    /// In one database for the whole cluster.
    Shared,
}

/// The history side of the split. Every method is idempotent.
pub trait HistoryStore: Send + Sync {
    /// Whether the nodes of a cluster share this history.
    fn placement(&self) -> Placement;

    /// Names the pair this history belongs to. Before that, and for a segment
    /// of another pair, everything that opens a segment fails.
    fn bind(&self, store_id: i64);

    /// The [`Ownership::store_id`] segment `id` was created with.
    fn segment_owner(&self, id: u64) -> Result<i64, HistoryError>;

    /// Makes `batch` durable without making it visible, then calls `release`,
    /// which moves ownership in one atomic, durable step of the hot store, or
    /// declines. The batch is visible only if `release` returned `true`.
    fn hand_off(
        &self,
        batch: &Batch,
        version: u64,
        release: &mut dyn FnMut() -> Result<bool, HistoryError>,
    ) -> Result<HandOff, HistoryError>;

    /// Removes from segment `id` the copies above `committed_seq`: no batch
    /// released them, and they must be gone before a later number is committed.
    fn discard_unreleased(&self, id: u64, committed_seq: u64) -> Result<(), HistoryError>;

    /// A connection to segment `id` with every history table in it, for the
    /// queries that run on each store (see [`sources`]). They are SQL, so a
    /// history that is not SQLite offers them its rows in one.
    fn open_source(&self, id: u64) -> Result<rusqlite::Connection, HistoryError>;

    /// Creates segment `id`. The caller lists it before it hands off to it.
    fn create_segment(&self, id: u64, now_ms: i64) -> Result<(), HistoryError>;

    /// The bytes [`Self::create_segment`] takes before anything is in the segment.
    fn new_segment_bytes(&self) -> Result<u64, HistoryError>;

    /// Announces durably that segment `id` is about to be dropped, so that a
    /// drop interrupted by the loss of the hot store is not undone. `expired`
    /// is what expires with it.
    fn announce_drop(&self, id: u64, expired: &[Expired]) -> Result<(), HistoryError>;

    /// Deletes segment `id`, which the hot store no longer lists.
    fn drop_segment(&self, id: u64) -> Result<(), HistoryError>;

    /// What segment `id` takes now.
    fn segment_size(&self, id: u64) -> Result<SegmentSize, HistoryError>;

    /// Size of segment `id` in bytes, all of it.
    fn segment_bytes(&self, id: u64) -> Result<u64, HistoryError> {
        self.segment_size(id).map(|s| s.total())
    }

    /// The process instances segment `id` holds a unit of, by the batches up
    /// to `committed_seq`: its own, and those of its remote correlations.
    fn instance_keys(&self, id: u64, committed_seq: u64) -> Result<Vec<Key>, HistoryError>;

    /// The end ([`Unit::end_ms`]) of a unit in segment `id` that ended after
    /// `end_ms`, the most recently handed off first; `None` if there is none by
    /// the batches up to `committed_seq`. A unit without an end counts as one
    /// that never ends. Void copies count too.
    fn end_after(
        &self,
        id: u64,
        committed_seq: u64,
        end_ms: i64,
    ) -> Result<Option<i64>, HistoryError>;

    /// The newest known end in segment `id`. Reads the whole segment.
    fn newest_end(&self, id: u64, committed_seq: u64) -> Result<Option<i64>, HistoryError>;

    /// [`Ownership::committed_seq`] and [`Ownership::log_bound`] of the mirrored
    /// record, `0` if there is none.
    fn confirmed_log_bound(&self) -> Result<(u64, u64), HistoryError>;

    /// Mirrors a durable ownership record.
    fn confirm(&self, own: &Ownership) -> Result<(), HistoryError>;

    /// The mirrored ownership record, `None` if there is none.
    fn confirmed(&self) -> Result<Option<Ownership>, HistoryError>;

    /// Carries out the removals `own` asks of segment `id`: tombstones and
    /// retractions, recalls whose newer copy is confirmed, and copies no
    /// batch released.
    fn apply_removals(&self, own: &Ownership, id: u64) -> Result<(), HistoryError>;

    /// Records the definitions of the correlations in `attributed` that segment
    /// `id` holds without one (#4692), all or none; how many it filled.
    /// `before_commit` is told which ones before a reader can see them.
    fn attribute(
        &self,
        id: u64,
        attributed: &[(
            crate::store::UnattributedCorrelation,
            crate::store::CorrelationDefinition,
        )],
        before_commit: &mut dyn FnMut(&[crate::store::UnattributedCorrelation]),
    ) -> Result<usize, HistoryError>;

    /// The segments that exist, listed or not.
    fn existing_segments(&self) -> Result<Vec<u64>, HistoryError>;

    /// The catalogue entry of an existing segment, derived from its content.
    fn describe_segment(&self, id: u64) -> Result<Segment, HistoryError>;

    /// Opens a view of the segments `own` lists that `scope` needs. The caller
    /// must have opened its hot snapshot, which `own` was read from, before.
    fn view(&self, own: &Ownership, scope: Scope) -> Result<Box<dyn HistoryView>, HistoryError>;

    /// The files on this node that a copy of it must hold beside the hot store:
    /// what each name has after the hot store's stem, and its path. Empty when
    /// the history is not on this node. The caller keeps the history from
    /// changing.
    fn local_files(&self, listed: &[Segment]) -> Vec<(String, std::path::PathBuf)>;

    /// Whether there is room for `bytes` more on top of the reserve.
    fn has_room(&self, bytes: u64) -> Result<bool, HistoryError>;
}

/// Why a history operation failed.
#[derive(Debug)]
pub enum HistoryError {
    /// The snapshot is older than a removal: open a new one and retry.
    Stale,
    /// A listed segment is missing or unreadable (L1).
    Unreadable {
        /// Which segment, as an operator can find it.
        segment: String,
        /// Why.
        reason: String,
    },
    /// The stores are being rebuilt from the log and must not serve yet.
    Rebuilding,
    /// It cannot be proven which store owns what (H5).
    OwnershipUnproven(String),
    /// Work must be finished first and could not be.
    Blocked(String),
    /// There is no disk space for it (L4).
    NoRoom,
    /// The step budget of the read is spent.
    Interrupted,
    /// The database failed.
    Database(String),
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale => write!(f, "the history changed under an older snapshot"),
            Self::Unreadable { segment, reason } => {
                write!(
                    f,
                    "history file {segment} is listed but unreadable: {reason}"
                )
            }
            Self::Rebuilding => write!(f, "the read model is being rebuilt from the log"),
            Self::OwnershipUnproven(why) => write!(
                f,
                "cannot prove which completed instances the history owns: {why}. \
                 Restore the missing file, or accept the loss explicitly \
                 (see docs/history-retention.md)"
            ),
            Self::Blocked(why) => write!(f, "{why}"),
            Self::NoRoom => write!(f, "not enough disk space to move history"),
            Self::Interrupted => write!(f, "the read of the history was cut short"),
            Self::Database(e) => write!(f, "history database error: {e}"),
        }
    }
}

impl std::error::Error for HistoryError {}

impl From<rusqlite::Error> for HistoryError {
    fn from(e: rusqlite::Error) -> Self {
        match e.sqlite_error_code() {
            Some(rusqlite::ErrorCode::OperationInterrupted) => Self::Interrupted,
            _ => Self::Database(e.to_string()),
        }
    }
}

impl From<HistoryError> for rusqlite::Error {
    /// For the projection's `rusqlite::Result` signatures.
    fn from(e: HistoryError) -> Self {
        match e {
            HistoryError::Interrupted => crate::query::step_budget::interrupt(),
            e => rusqlite::Error::ToSqlConversionFailure(Box::new(e)),
        }
    }
}
