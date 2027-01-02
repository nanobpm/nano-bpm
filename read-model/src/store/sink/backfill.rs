//! The history a store had before its stream began, and the rule that nothing
//! is deleted here before the sink has it (ADR 0075 section 4).
//!
//! The sink asks for the backfill page by page, by instance key, so it goes on
//! after any interruption. A page is the history as of the end of the stream
//! at that moment. Records up to there that the sink gets later write the same
//! rows again, and the last of them wins.

use rusqlite::{Connection, OptionalExtension};

use super::cursor::Cursor;
use super::outbox::{clean, control, cursor, invalid, set};
use super::record::{Body, Record};
use crate::store::history::{UnitId, codec};
use crate::store::{ReadStore, partition_of, terminal_state_predicate};

/// One page of the backfill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillPage {
    /// The end of the stream when the page was read. The sink must not have
    /// more than this, or the page could bring back what was deleted since.
    pub as_of: Cursor,
    /// Where the next page starts.
    pub next: i64,
    /// Whether this is the last page.
    pub complete: bool,
    /// One record each, all at `as_of`.
    pub lines: Vec<String>,
}

/// Before the first instance, as `after` of [`ReadStore::history_backfill`].
pub const BACKFILL_START: i64 = i64::MIN;

impl ReadStore {
    /// The history of the ended instances after `after`, about `max_bytes`.
    pub fn history_backfill(&self, after: i64, max_bytes: usize) -> rusqlite::Result<BackfillPage> {
        self.with_sink(|conn| {
            let partition =
                control(conn, "partition")?.ok_or(rusqlite::Error::QueryReturnedNoRows)? as u64;
            let mut page = BackfillPage {
                as_of: cursor(conn, "last")?,
                next: after,
                complete: false,
                lines: Vec::new(),
            };
            let mut bytes = 0_usize;
            while bytes < max_bytes || page.lines.is_empty() {
                let Some(instance) = next_instance(conn, page.next)? else {
                    page.complete = true;
                    break;
                };
                page.next = instance;
                let key = instance as u64;
                let tables = clean(codec::read_rows(conn, UnitId::Instance(key))?);
                if tables.is_empty() {
                    continue;
                }
                let body = if key == 0 {
                    // Decisions evaluated outside of an instance.
                    Body::Patch {
                        key,
                        tables,
                        removed: Vec::new(),
                    }
                } else if partition_of(key) != partition {
                    Body::Correlation { tables }
                } else {
                    Body::Instance { key, tables }
                };
                let line = Record::new(partition, page.as_of, body)
                    .to_line()
                    .map_err(invalid)?;
                bytes = bytes.saturating_add(line.len());
                page.lines.push(line);
            }
            Ok(page)
        })
    }

    /// The sink has the backfill up to `through`, or all of it.
    pub fn acknowledge_backfill(&self, through: i64, complete: bool) -> rusqlite::Result<()> {
        self.with_sink(|conn| {
            set(conn, "backfilled", through)?;
            set(conn, "backfill_complete", i64::from(complete))
        })
    }

    /// Whether the sink has all the history from before the stream.
    pub fn history_backfill_complete(&self) -> rusqlite::Result<bool> {
        self.with_sink(|conn| Ok(control(conn, "backfill_complete")?.unwrap_or(0) == 1))
    }
}

/// The next instance with history to send: one that ended, or one of another
/// partition that a message from here correlated to.
fn next_instance(conn: &Connection, after: i64) -> rusqlite::Result<Option<i64>> {
    let own: Option<i64> = conn
        .prepare_cached(&format!(
            "SELECT key FROM process_instances WHERE key > ?1 AND sweep_retired <= 0 AND {} \
             ORDER BY key LIMIT 1",
            terminal_state_predicate("state")
        ))?
        .query_row([after], |r| r.get(0))
        .optional()?;
    let foreign: Option<i64> = conn
        .prepare_cached(&format!(
            "SELECT MIN(instance_key) FROM {} c WHERE instance_key > ?1 \
             AND NOT EXISTS (SELECT 1 FROM process_instances p WHERE p.key = c.instance_key)",
            codec::CORRELATIONS
        ))?
        .query_row([after], |r| r.get(0))?;
    let standalone = after < 0
        && conn
            .prepare_cached("SELECT 1 FROM decision_instances WHERE instance_key = 0 LIMIT 1")?
            .exists([])?;
    Ok(own
        .into_iter()
        .chain(foreign)
        .chain(standalone.then_some(0))
        .min())
}

/// Takes out of `_evict` every instance the sink does not have in full. A
/// store without a stream keeps its own rules.
#[cfg(feature = "native")]
pub(in crate::store) fn retain_unsent(conn: &Connection) -> rusqlite::Result<()> {
    if !crate::store::table_exists(conn, "sink_control")? || control(conn, "partition")?.is_none() {
        return Ok(());
    }
    conn.execute(
        "DELETE FROM _evict WHERE key IN (SELECT instance FROM main.sink_outbox)",
        [],
    )?;
    if control(conn, "backfill_complete")?.unwrap_or(0) != 1 {
        conn.execute(
            "DELETE FROM _evict WHERE key > ?1",
            [control(conn, "backfilled")?.unwrap_or(BACKFILL_START)],
        )?;
    }
    if control(conn, "sweeps")?.unwrap_or(0) != 1 {
        // Only this store knows that the sweep ended these: no record said so.
        conn.execute(
            "DELETE FROM _evict WHERE key IN \
             (SELECT key FROM process_instances WHERE sweep_retired < 0)",
            [],
        )?;
    }
    Ok(())
}
