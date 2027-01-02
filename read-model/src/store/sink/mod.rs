//! The history sink contract (ADR 0075 section 4): what a partition's leader
//! sends to an external history, in log order.

pub(in crate::store) mod backfill;
pub mod cursor;
pub(in crate::store) mod outbox;
pub mod receiver;
pub mod record;
pub mod replicas;
pub mod sqlite;

pub use backfill::{BACKFILL_START, BackfillPage};
pub use cursor::{BadCursor, Cursor};
pub use outbox::{OutboxBatch, parse_lines};
pub use receiver::{
    BackfillSubmission, PartitionState, Refusal, Submission, Target, TargetTx, Writer, backfill,
    partition_state, reserve, submit,
};
pub use record::{Body, RECORD_VERSION, Record, RecordError, Removed, Rows};
pub use replicas::{Replica, ReplicaGate, ReplicaSettings, ReplicaVerdict};
pub use sqlite::SqliteTarget;

/// What the calls of a store's history stream return.
pub type StreamResult<T> = rusqlite::Result<T>;

#[cfg(test)]
mod receiver_tests;
#[cfg(test)]
mod tests;
