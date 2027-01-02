//! The history sink contract (ADR 0075 section 4): what a partition's leader
//! sends to an external history, in log order.

pub(in crate::store) mod backfill;
pub mod cursor;
pub(in crate::store) mod outbox;
pub mod record;

pub use backfill::{BACKFILL_START, BackfillPage};
pub use cursor::{BadCursor, Cursor};
pub use outbox::{OutboxBatch, parse_lines};
pub use record::{Body, RECORD_VERSION, Record, RecordError, Removed, Rows};

#[cfg(test)]
mod tests;
