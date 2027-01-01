//! Notices every write to a unit while the mover copies it (#4975).
//!
//! The mover reads a batch on a connection of its own, without the store's
//! locks. Its release, which needs them, must decline a unit that is no longer
//! what was copied. Reading all rows again to compare them took as long as the
//! first read, so the release does that only for units that may have changed.
//!
//! An update hook on the store's writing connection notes the rowid of each row
//! written in a table a unit has rows in, whatever wrote it: an event, a sweep,
//! a trigger or a statement that is added later. It costs the projection far
//! less than triggers, which doubled the time it took to apply an event. What
//! the hook is not told is caught in other ways:
//!
//! - A row a `REPLACE` or an unconditional `DELETE` removes, and a row that is
//!   new in the unit: the release deletes other rows than were copied
//!   ([`Watch::delete`]).
//! - A write of another connection, and a changed schema: both have a version,
//!   and the release then compares every unit.
//! - The `split_*` tables, of which some have no rowid: the release always reads
//!   what a unit has from them again, which is a few rows.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard};

use rusqlite::{Connection, params_from_iter};

use super::HistoryError;
use super::codec::{NOT_MOVED, RowIds, parts_of};
use super::split::{read_hot, read_hot_head};
use super::{Unit, UnitId};
use crate::store::PROCESS_INSTANCE_HISTORY_TABLES;

/// How many written rows are noted before the watch gives up and every unit is
/// compared: a bound for the memory, far above what a batch sees.
const MAX_ROWS: usize = 1_000_000;

/// The rows written in each table since the watch began.
#[derive(Debug)]
struct Written {
    /// `None` once there are too many, or the watch has ended.
    rows: Option<Vec<(&'static str, HashSet<i64>)>>,
    left: usize,
}

impl Written {
    fn new(limit: usize) -> Self {
        let tables = PROCESS_INSTANCE_HISTORY_TABLES.iter();
        Self {
            rows: Some(tables.map(|(t, _)| (*t, HashSet::new())).collect()),
            left: limit,
        }
    }

    fn note(&mut self, table: &str, rowid: i64) {
        let Some(rows) = &mut self.rows else {
            return;
        };
        let Some((_, rowids)) = rows.iter_mut().find(|(t, _)| *t == table) else {
            return;
        };
        if rowids.insert(rowid) {
            match self.left.checked_sub(1) {
                Some(left) => self.left = left,
                None => self.rows = None,
            }
        }
    }
}

fn lock(written: &Mutex<Written>) -> MutexGuard<'_, Written> {
    written.lock().unwrap_or_else(|e| e.into_inner())
}

/// What changes when another connection commits to the file, and when the
/// schema changes.
fn versions(conn: &Connection) -> rusqlite::Result<(i64, i64)> {
    let pragma = |name| conn.pragma_query_value(None, name, |r| r.get(0));
    Ok((pragma("data_version")?, pragma("schema_version")?))
}

/// The watch over the store while one batch is copied. Dropping it ends it.
#[derive(Debug)]
pub(super) struct Watch {
    written: Arc<Mutex<Written>>,
    versions: (i64, i64),
}

impl Watch {
    /// Watches from now on. `conn` is the store's writing connection, in no
    /// transaction. A copy must be read from a snapshot opened after this. A
    /// connection has one update hook: nothing else on a split store sets it
    /// (the capture worker, which does, needs a terminal archive, and a split
    /// store has none).
    pub(super) fn start(conn: &mut Connection) -> rusqlite::Result<Self> {
        Self::start_limited(conn, MAX_ROWS)
    }

    pub(super) fn start_limited(conn: &mut Connection, limit: usize) -> rusqlite::Result<Self> {
        let written = Arc::new(Mutex::new(Written::new(limit)));
        let hooked = Arc::clone(&written);
        conn.update_hook(Some(move |_, db: &str, table: &str, rowid| {
            if db == "main" {
                lock(&hooked).note(table, rowid);
            }
        }))?;
        Ok(Self {
            written,
            versions: versions(conn)?,
        })
    }

    /// Ends the watch and returns what it saw. Call it in the transaction that
    /// releases the units, before that writes anything.
    pub(super) fn finish(self, conn: &Connection) -> rusqlite::Result<Seen> {
        let rows = lock(&self.written).rows.take();
        let same = versions(conn)? == self.versions;
        Ok(Seen(rows.filter(|_| same)))
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        // The hook stays until the next watch replaces it, and notes nothing.
        lock(&self.written).rows = None;
    }
}

/// The rows written while the batch was copied; `None` when that is not known.
#[derive(Debug)]
pub(super) struct Seen(Option<Vec<(&'static str, HashSet<i64>)>>);

impl Seen {
    fn in_table(&self, table: &str) -> Option<&HashSet<i64>> {
        let (_, rows) = self.0.as_ref()?.iter().find(|(t, _)| *t == table)?;
        Some(rows)
    }

    /// Whether `unit`, copied from the rows `ids`, is still what the hot store
    /// has, as far as the rows that were copied say it: [`Self::delete`] says
    /// the rest. Reads the rows again only when one of them was written to.
    pub(super) fn unchanged(
        &self,
        conn: &Connection,
        unit: &Unit,
        ids: &RowIds,
    ) -> Result<bool, HistoryError> {
        let untouched = ids.iter().all(|(table, rowids)| {
            self.in_table(table)
                .is_some_and(|written| rowids.iter().all(|id| !written.contains(id)))
        });
        if untouched && matches!(unit.id, UnitId::Instance(_)) {
            let Some(now) = read_hot_head(conn, unit.id)? else {
                return Ok(false);
            };
            // Spelled out, so that a new field is not forgotten here.
            let Unit {
                id,
                instance_key,
                ancestors,
                epoch,
                revision,
                created,
                end_ms,
                definition,
                rows: _,
            } = &now;
            return Ok(*id == unit.id
                && *instance_key == unit.instance_key
                && *ancestors == unit.ancestors
                && *epoch == unit.epoch
                && *revision == unit.revision
                && *created == unit.created
                && *end_ms == unit.end_ms
                && *definition == unit.definition);
        }
        Ok(read_hot(conn, unit.id)?.is_some_and(|(now, _)| now == *unit))
    }

    /// Deletes every row of unit `id`. `false` when these were not exactly the
    /// rows `ids` that were copied; the caller must roll back then.
    pub(super) fn delete(
        &self,
        conn: &Connection,
        id: UnitId,
        ids: &RowIds,
    ) -> rusqlite::Result<bool> {
        for (table, filter, params) in parts_of(id) {
            if table == NOT_MOVED {
                conn.prepare_cached(&format!("DELETE FROM main.{table} WHERE {filter}"))?
                    .execute(params_from_iter(params))?;
                continue;
            }
            let copied = ids.iter().find(|(t, _)| *t == table);
            // It had none, and nothing was written there since.
            if copied.is_none() && self.in_table(table).is_some_and(HashSet::is_empty) {
                continue;
            }
            let mut deleted: Vec<i64> = conn
                .prepare_cached(&format!(
                    "DELETE FROM main.{table} WHERE {filter} RETURNING rowid"
                ))?
                .query_map(params_from_iter(params), |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            deleted.sort_unstable();
            if deleted != copied.map_or(&[][..], |(_, rowids)| rowids) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}
