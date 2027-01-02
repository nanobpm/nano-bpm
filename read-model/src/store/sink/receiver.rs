//! The receiving side of the contract (ADR 0075 section 4). There is one
//! implementation of its rules, here. A target only stores rows, so a store
//! built into the server and nano-exporter cannot differ in them.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::backfill::BACKFILL_START;
use super::cursor::Cursor;
use super::record::{Body, Record, RecordError, Removed, Rows};

/// Who sends a partition's stream. The highest one wins.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Writer {
    /// The lineage of the partition's log.
    pub epoch: u64,
    /// The Raft term in which it leads, or the count of its starts.
    pub term: u64,
}

/// What a target knows of one partition. Stored with the data, in one
/// transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionState {
    pub writer: Writer,
    /// Everything up to here is stored and need not be sent again.
    pub accepted: Cursor,
    /// Everything up to here is as durable as configured. Only this allows a
    /// node to delete.
    pub acked: Cursor,
    /// Where the backfill goes on.
    pub backfilled: i64,
    pub backfill_complete: bool,
    /// How often a range of the stream could not be had. Not `0`: the history
    /// of this partition is incomplete.
    pub gaps: u64,
    /// Patches of instances the target does not have.
    pub orphan_patches: u64,
}

impl Default for PartitionState {
    fn default() -> Self {
        Self {
            writer: Writer::default(),
            accepted: Cursor::START,
            acked: Cursor::START,
            backfilled: BACKFILL_START,
            backfill_complete: false,
            gaps: 0,
            orphan_patches: 0,
        }
    }
}

/// A part of the stream, from `from` (exclusive) through `through`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Submission {
    pub partition: u64,
    pub writer: Writer,
    pub from: Cursor,
    pub through: Cursor,
    pub lines: Vec<String>,
}

/// A page of the backfill.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillSubmission {
    pub partition: u64,
    pub writer: Writer,
    pub after: i64,
    pub as_of: Cursor,
    pub next: i64,
    pub complete: bool,
    pub lines: Vec<String>,
}

/// Why a target took nothing of what it was sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "refused", rename_all = "snake_case")]
pub enum Refusal {
    /// Another node leads the partition now.
    Fenced { writer: Writer },
    /// The sender must go on from `state`.
    OutOfOrder { state: Box<PartitionState> },
    /// It can never be applied. The stream stops here until an operator acts.
    Rejected { at: Cursor, reason: String },
    /// The target cannot answer now. The same request may work later.
    Unavailable { reason: String },
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fenced { writer } => write!(
                f,
                "a newer leader (epoch {}, term {}) sends this partition",
                writer.epoch, writer.term
            ),
            Self::OutOfOrder { state } => write!(f, "the target is at {}", state.accepted),
            Self::Rejected { at, reason } => write!(f, "record {at} was rejected: {reason}"),
            Self::Unavailable { reason } => write!(f, "the target is unavailable: {reason}"),
        }
    }
}

impl std::error::Error for Refusal {}

/// One transaction of a target. Rows are named as in the records.
pub trait TargetTx {
    type Error: fmt::Display;

    fn state(&mut self, partition: u64) -> Result<PartitionState, Self::Error>;
    fn set_state(&mut self, partition: u64, state: &PartitionState) -> Result<(), Self::Error>;

    /// Whether the full history of `key` is here.
    fn has_instance(&mut self, key: u64) -> Result<bool, Self::Error>;
    /// Replaces the history of `key`, except correlations other partitions
    /// sent, and forgets that it was deleted.
    fn put_instance(
        &mut self,
        partition: u64,
        at: Cursor,
        key: u64,
        tables: &[Rows],
    ) -> Result<(), Self::Error>;
    /// Writes and removes rows of an instance that is here.
    fn patch_instance(
        &mut self,
        partition: u64,
        at: Cursor,
        key: u64,
        tables: &[Rows],
        removed: &[Removed],
    ) -> Result<(), Self::Error>;
    /// Writes and removes rows that no instance of `partition` owns: remote
    /// correlations, and decisions evaluated on their own. Leaves out rows of
    /// an instance that was deleted.
    fn put_loose(
        &mut self,
        partition: u64,
        at: Cursor,
        tables: &[Rows],
        removed: &[Removed],
    ) -> Result<(), Self::Error>;
    /// Deletes every row of `keys` and of all their descendants, whichever
    /// partition sent it, and remembers that.
    fn delete_tree(&mut self, partition: u64, at: Cursor, keys: &[u64]) -> Result<(), Self::Error>;
    /// Deletes the rows of one decision evaluation of `instance`.
    fn delete_decision(
        &mut self,
        partition: u64,
        at: Cursor,
        instance: u64,
        evaluation: u64,
    ) -> Result<(), Self::Error>;
    /// Takes back everything `partition` sent after `cursor`. Returns whether
    /// there was anything.
    fn drop_after(&mut self, partition: u64, cursor: Cursor) -> Result<bool, Self::Error>;
}

/// A store that can take the history.
pub trait Target: Send + Sync {
    /// Runs `body` in one durable transaction, which a refusal rolls back.
    fn transact<T>(
        &self,
        body: impl FnOnce(&mut dyn TargetTx<Error = Refusal>) -> Result<T, Refusal>,
    ) -> Result<T, Refusal>;

    /// Up to where the accepted records are as durable as configured. Here:
    /// a commit is enough.
    fn acked(&self, _partition: u64, accepted: Cursor) -> Result<Cursor, Refusal> {
        Ok(accepted)
    }
}

/// What `target` knows of `partition`.
pub fn partition_state(target: &impl Target, partition: u64) -> Result<PartitionState, Refusal> {
    settle(target, partition, |_, _| Ok(()))
}

/// Makes `writer` the only sender of `partition`, unless a later one is.
pub fn reserve(
    target: &impl Target,
    partition: u64,
    writer: Writer,
) -> Result<PartitionState, Refusal> {
    settle(target, partition, |tx, state| {
        if writer < state.writer {
            return Err(Refusal::Fenced {
                writer: state.writer,
            });
        }
        state.writer = writer;
        tx.set_state(partition, state)
    })
}

/// Applies a part of the stream. What the target has already is left out, so a
/// resend changes nothing.
pub fn submit(target: &impl Target, batch: &Submission) -> Result<PartitionState, Refusal> {
    let records = parse(batch.partition, batch.from, &batch.lines)?;
    if records.last().map_or(batch.from, |r| r.cursor) != batch.through {
        return Err(Refusal::Rejected {
            at: batch.from,
            reason: "the batch does not end where it says".to_string(),
        });
    }
    settle(target, batch.partition, |tx, state| {
        check_writer(batch.writer, state)?;
        if batch.from > state.accepted {
            return Err(Refusal::OutOfOrder {
                state: Box::new(state.clone()),
            });
        }
        for r in records {
            if r.cursor > state.accepted {
                apply(tx, state, &r)?;
                state.accepted = r.cursor;
            }
        }
        tx.set_state(batch.partition, state)
    })
}

/// Applies a page of the backfill. It moves neither cursor of the stream.
pub fn backfill(
    target: &impl Target,
    page: &BackfillSubmission,
) -> Result<PartitionState, Refusal> {
    let records: Vec<Record> = page
        .lines
        .iter()
        .map(|l| parse_line(page.partition, page.as_of, l))
        .collect::<Result<_, _>>()?;
    settle(target, page.partition, |tx, state| {
        check_writer(page.writer, state)?;
        // A page older than the target could bring back what was deleted.
        if page.as_of < state.accepted || page.after != state.backfilled || state.backfill_complete
        {
            return Err(Refusal::OutOfOrder {
                state: Box::new(state.clone()),
            });
        }
        for r in records {
            match &r.body {
                Body::Instance { .. } | Body::Correlation { .. } | Body::Patch { key: 0, .. } => {
                    apply(tx, state, &r)?;
                }
                _ => {
                    return Err(Refusal::Rejected {
                        at: page.as_of,
                        reason: "a backfill holds whole histories only".to_string(),
                    });
                }
            }
        }
        state.backfilled = page.next;
        state.backfill_complete = page.complete;
        tx.set_state(page.partition, state)
    })
}

fn check_writer(writer: Writer, state: &PartitionState) -> Result<(), Refusal> {
    if writer == state.writer {
        Ok(())
    } else {
        Err(Refusal::Fenced {
            writer: state.writer,
        })
    }
}

/// Runs `body` with the partition's state, and answers with the state after it.
fn settle(
    target: &impl Target,
    partition: u64,
    body: impl FnOnce(&mut dyn TargetTx<Error = Refusal>, &mut PartitionState) -> Result<(), Refusal>,
) -> Result<PartitionState, Refusal> {
    let mut state = target.transact(|tx| {
        let mut state = tx.state(partition)?;
        body(tx, &mut state)?;
        Ok(state)
    })?;
    state.acked = target.acked(partition, state.accepted)?;
    Ok(state)
}

fn parse_line(partition: u64, at: Cursor, line: &str) -> Result<Record, Refusal> {
    let rejected = |e: RecordError| Refusal::Rejected {
        at,
        reason: e.to_string(),
    };
    let record = Record::parse(line).map_err(rejected)?;
    if record.partition != partition {
        return Err(rejected(RecordError::Malformed(format!(
            "a record of partition {} in the stream of partition {partition}",
            record.partition
        ))));
    }
    Ok(record)
}

fn parse(partition: u64, from: Cursor, lines: &[String]) -> Result<Vec<Record>, Refusal> {
    let mut last = from;
    let mut out = Vec::with_capacity(lines.len());
    for line in lines {
        let record = parse_line(partition, last, line)?;
        if record.cursor <= last {
            return Err(Refusal::Rejected {
                at: record.cursor,
                reason: format!("it follows record {last}"),
            });
        }
        last = record.cursor;
        out.push(record);
    }
    Ok(out)
}

fn apply(
    tx: &mut dyn TargetTx<Error = Refusal>,
    state: &mut PartitionState,
    r: &Record,
) -> Result<(), Refusal> {
    let (partition, at) = (r.partition, r.cursor);
    match &r.body {
        Body::Instance { key, tables } => tx.put_instance(partition, at, *key, tables),
        // Decisions evaluated outside of an instance.
        Body::Patch {
            key: 0,
            tables,
            removed,
        } => tx.put_loose(partition, at, tables, removed),
        Body::Patch {
            key,
            tables,
            removed,
        } => {
            if tx.has_instance(*key)? {
                return tx.patch_instance(partition, at, *key, tables, removed);
            }
            // Without its base it would be a partial instance. The backfill
            // may still bring the whole of it.
            if state.backfill_complete || (*key as i64) <= state.backfilled {
                state.orphan_patches += 1;
            }
            Ok(())
        }
        Body::Correlation { tables } => tx.put_loose(partition, at, tables, &[]),
        Body::Delete { key, descendants } => {
            let mut keys = vec![*key];
            keys.extend(descendants);
            tx.delete_tree(partition, at, &keys)
        }
        Body::DeleteDecision {
            instance,
            evaluation,
        } => tx.delete_decision(partition, at, *instance, *evaluation),
        Body::Epoch { continues } => {
            // What came after it happened in a log that does not count.
            let dropped = tx.drop_after(partition, *continues)?;
            // A target that never had anything gets it all from the backfill.
            if *continues > state.accepted && state.accepted > Cursor::START {
                state.gaps += 1;
            }
            if dropped || *continues > state.accepted {
                restart_backfill(state);
            }
            Ok(())
        }
        Body::Gap { .. } => {
            state.gaps += 1;
            restart_backfill(state);
            Ok(())
        }
    }
}

/// Everything the sender still has is sent again.
fn restart_backfill(state: &mut PartitionState) {
    state.backfilled = BACKFILL_START;
    state.backfill_complete = false;
}
