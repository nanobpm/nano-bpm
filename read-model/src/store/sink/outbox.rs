//! The durable outbox of a partition's history stream (ADR 0075 section 4).
//!
//! Triggers note every history row the projection changes. When a log entry is
//! complete, its records are rendered from those rows, in the transaction that
//! projects the entry, so a record exists exactly when its entry is projected.
//! What an entry renders depends on the log alone: each voter of a partition
//! has the same records at the same cursors.
//!
//! The `sink_*` tables outlive every rebuild of the read model. A replay of
//! what the stream has already renders nothing.

use std::collections::BTreeMap;

use nanobpmn_engine_core::{Event, Key};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use super::cursor::Cursor;
use super::record::{Body, Record, RecordError, Removed, Rows};
use crate::store::history::{TableRows, UnitId, codec};
use crate::store::{
    PROCESS_INSTANCE_HISTORY_TABLES, ReadStore, partition_of, table_exists,
    terminal_state_predicate,
};

const DDL: &str = "
CREATE TABLE IF NOT EXISTS sink_control (k TEXT PRIMARY KEY, v INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS sink_outbox (
    epoch INTEGER NOT NULL, position INTEGER NOT NULL, ordinal INTEGER NOT NULL,
    instance INTEGER, record TEXT NOT NULL, PRIMARY KEY (epoch, position, ordinal)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_sink_outbox_instance ON sink_outbox(instance);
-- The rows the open entry changed. `gone`: deleted. `ended`: the instance's row
-- became terminal.
CREATE TABLE IF NOT EXISTS sink_touched (
    instance INTEGER NOT NULL, tbl TEXT NOT NULL, id TEXT NOT NULL, row INTEGER NOT NULL,
    gone INTEGER NOT NULL, ended INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sink_touched ON sink_touched(instance, tbl);
-- The deletions of the open entry.
CREATE TABLE IF NOT EXISTS sink_deleted (
    seq INTEGER PRIMARY KEY, instance INTEGER NOT NULL, body TEXT NOT NULL
);
";

const TRIGGER_PREFIX: &str = "nano_sink_";

/// Columns that say something about one node, or that each store assigns.
pub(super) const NODE_LOCAL: &[(&str, &str)] = &[
    ("process_instances", "sweep_retired"),
    ("incidents", "sweep_resolved"),
    ("decision_instances", "event_position"),
    ("decision_instances", "decision_instance_key"),
    ("sequence_flows_taken", "event_position"),
    ("sequence_flows_taken", "origin_position"),
    ("sequence_flow_ids_taken", "event_position"),
    ("sequence_flow_ids_taken", "origin_position"),
    (codec::CORRELATIONS, "rowid"),
    // Copied at each node's own pace from the shard that owns the instance,
    // which sends its `message_correlation_definitions` itself (#4692).
    ("message_correlation_definitions", "event_position"),
];

/// The table a record names for rows of `table`.
fn logical(table: &str) -> &str {
    if table == "jobs_cold" { "jobs" } else { table }
}

pub(super) fn control(conn: &Connection, k: &str) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached("SELECT v FROM sink_control WHERE k = ?1")?
        .query_row([k], |r| r.get(0))
        .optional()
}

pub(super) fn set(conn: &Connection, k: &str, v: i64) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO sink_control (k, v) VALUES (?1, ?2) \
         ON CONFLICT(k) DO UPDATE SET v = excluded.v",
    )?
    .execute(params![k, v])?;
    Ok(())
}

pub(super) fn cursor(conn: &Connection, name: &str) -> rusqlite::Result<Cursor> {
    let part = |p: &str| -> rusqlite::Result<i64> {
        Ok(control(conn, &format!("{name}_{p}"))?.unwrap_or(0))
    };
    Ok(Cursor::new(
        part("epoch")? as u64,
        part("position")? as u64,
        u32::try_from(part("ordinal")?).unwrap_or(u32::MAX),
    ))
}

fn set_cursor(conn: &Connection, name: &str, c: Cursor) -> rusqlite::Result<()> {
    set(conn, &format!("{name}_epoch"), c.epoch as i64)?;
    set(conn, &format!("{name}_position"), c.position as i64)?;
    set(conn, &format!("{name}_ordinal"), i64::from(c.ordinal))
}

/// The columns of `table`'s primary key, in its order.
pub(super) fn id_columns(conn: &Connection, table: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare_cached("SELECT name FROM pragma_table_info(?1) WHERE pk > 0 ORDER BY pk")?
        .query_map([table], |r| r.get(0))?
        .collect()
}

pub(super) fn invalid(e: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(e))
}

/// Installs the triggers once per connection, and again after a rebuild
/// dropped the tables they are on. They write only while `sink_gate` is open:
/// retention and the move to the history change no history.
fn ensure_triggers(conn: &Connection) -> rusqlite::Result<()> {
    let tables: Vec<_> = PROCESS_INSTANCE_HISTORY_TABLES
        .iter()
        .filter(|(t, _)| *t != codec::NOT_MOVED)
        .collect();
    let installed: i64 = conn
        .prepare_cached(
            "SELECT COUNT(*) FROM temp.sqlite_master WHERE type = 'trigger' \
             AND substr(name, 1, length(?1)) = ?1",
        )?
        .query_row([TRIGGER_PREFIX], |r| r.get(0))?;
    // Three for each table, and the one of the orphan sweep.
    if installed == tables.len() as i64 * 3 + 1 {
        return Ok(());
    }
    let mut ddl = String::from(
        "CREATE TEMP TABLE IF NOT EXISTS sink_gate (open INTEGER NOT NULL);
         DELETE FROM temp.sink_gate; INSERT INTO temp.sink_gate VALUES (0);",
    );
    let settled = |row: &str| {
        format!(
            "({} AND {row}.sweep_retired = 0)",
            terminal_state_predicate(&format!("{row}.state"))
        )
    };
    for (table, column) in tables {
        let ids = id_columns(conn, table)?;
        let id = |row: &str| {
            let list: Vec<String> = ids.iter().map(|c| format!("{row}.{c}")).collect();
            format!("json_array({})", list.join(", "))
        };
        let root = *table == "process_instances";
        for op in ["INSERT", "UPDATE", "DELETE"] {
            let row = if op == "DELETE" { "OLD" } else { "NEW" };
            let ended = match op {
                "INSERT" if root => settled("NEW"),
                "UPDATE" if root => format!("({} AND NOT {})", settled("NEW"), settled("OLD")),
                _ => "0".to_string(),
            };
            let name = format!("{TRIGGER_PREFIX}{table}_{op}");
            ddl.push_str(&format!(
                "DROP TRIGGER IF EXISTS temp.{name};
                 CREATE TEMP TRIGGER {name} AFTER {op} ON main.{table}
                 WHEN (SELECT open FROM sink_gate) = 1 AND {row}.{column} IS NOT NULL
                 BEGIN INSERT INTO sink_touched (instance, tbl, id, row, gone, ended)
                     VALUES ({row}.{column}, '{table}', {}, {row}.rowid, {}, {ended}); END;",
                id(row),
                i32::from(op == "DELETE"),
            ));
        }
    }
    // No event ends an instance the orphan sweep settles, so it gets the
    // position of the next entry. Only where one store alone has the stream:
    // each voter runs its own sweep.
    ddl.push_str(&format!(
        "DROP TRIGGER IF EXISTS temp.{TRIGGER_PREFIX}swept;
         CREATE TEMP TRIGGER {TRIGGER_PREFIX}swept AFTER UPDATE OF sweep_retired
         ON main.process_instances
         WHEN NEW.sweep_retired < 0 AND OLD.sweep_retired >= 0
           AND COALESCE((SELECT v FROM sink_control WHERE k = 'sweeps'), 0) = 1
         BEGIN INSERT INTO sink_touched (instance, tbl, id, row, gone, ended)
             VALUES (NEW.key, 'process_instances', json_array(NEW.key), NEW.rowid, 0, 1); END;"
    ));
    conn.execute_batch(&ddl)
}

fn gate(conn: &Connection, open: bool) -> rusqlite::Result<()> {
    conn.prepare_cached("UPDATE temp.sink_gate SET open = ?1")?
        .execute([open])?;
    Ok(())
}

/// The stream's side of one projected batch.
pub(in crate::store) struct SinkBatch {
    partition: u64,
    /// The last record of the stream.
    last: Cursor,
    /// Whether positions are Raft indexes.
    raft: bool,
    /// The place in the batch after its last Raft entry.
    entries_end: usize,
}

impl SinkBatch {
    /// `None` when this store has no stream.
    pub(in crate::store) fn begin(
        conn: &Connection,
        events: &[&Event],
    ) -> rusqlite::Result<Option<Self>> {
        if !table_exists(conn, "sink_control")? {
            return Ok(None);
        }
        let Some(partition) = control(conn, "partition")? else {
            return Ok(None);
        };
        ensure_triggers(conn)?;
        gate(conn, true)?;
        Ok(Some(Self {
            partition: partition as u64,
            last: cursor(conn, "last")?,
            raft: control(conn, "raft")?.unwrap_or(0) == 1,
            entries_end: events
                .iter()
                .rposition(|e| matches!(e, Event::RaftEntryApplied { .. }))
                .map_or(0, |i| i + 1),
        }))
    }

    /// Call after `event`, the `i`th of the batch, was projected.
    pub(in crate::store) fn projected(
        &mut self,
        conn: &Connection,
        event: &Event,
        i: usize,
        position: u64,
    ) -> rusqlite::Result<()> {
        if let Event::ProcessInstanceHistoryDeleted { instance_key } = event {
            note_deletion(conn, *instance_key)?;
        }
        if let Event::DecisionInstanceDeleted {
            instance_key,
            decision_evaluation_key,
        } = event
        {
            note_decision_deletion(conn, *instance_key, *decision_evaluation_key)?;
        }
        match event {
            Event::RaftEntryApplied { index, .. } => {
                if !self.raft {
                    // The log of a single node ended, and a cluster's began.
                    set(conn, "raft", 1)?;
                    self.raft = true;
                    if self.last != Cursor::START {
                        self.last =
                            open_epoch(conn, self.partition, self.last.epoch + 1, self.last)?;
                    }
                }
                self.close(conn, *index)
            }
            // The entry these belong to is not complete yet.
            _ if self.raft || i < self.entries_end => Ok(()),
            _ => self.close(conn, position),
        }
    }

    /// Renders what the entry at `position` changed.
    fn close(&mut self, conn: &Connection, position: u64) -> rusqlite::Result<()> {
        let touched = conn
            .prepare_cached(
                "SELECT 1 WHERE EXISTS (SELECT 1 FROM sink_touched) \
                 OR EXISTS (SELECT 1 FROM sink_deleted)",
            )?
            .exists([])?;
        if !touched {
            return Ok(());
        }
        // A replay: the stream has it.
        if position > self.last.position {
            let mut ordinal = 0;
            for (instance, body) in render(conn, self.partition)? {
                ordinal += 1;
                let at = Cursor::new(self.last.epoch.max(1), position, ordinal);
                append(conn, self.partition, at, instance, body)?;
                self.last = at;
            }
            set_cursor(conn, "last", self.last)?;
        }
        conn.prepare_cached("DELETE FROM sink_touched")?
            .execute([])?;
        conn.prepare_cached("DELETE FROM sink_deleted")?
            .execute([])?;
        Ok(())
    }

    pub(in crate::store) fn finish(self, conn: &Connection) -> rusqlite::Result<()> {
        gate(conn, false)
    }
}

fn append(
    conn: &Connection,
    partition: u64,
    at: Cursor,
    instance: Option<i64>,
    body: Body,
) -> rusqlite::Result<()> {
    let line = Record::new(partition, at, body)
        .to_line()
        .map_err(invalid)?;
    conn.prepare_cached(
        "INSERT INTO sink_outbox (epoch, position, ordinal, instance, record) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
    )?
    .execute(params![
        at.epoch as i64,
        at.position as i64,
        at.ordinal,
        instance,
        line
    ])?;
    Ok(())
}

/// Starts `epoch`. Its first record says up to where the stream before it
/// counts.
fn open_epoch(
    conn: &Connection,
    partition: u64,
    epoch: u64,
    continues: Cursor,
) -> rusqlite::Result<Cursor> {
    let at = Cursor::new(epoch, 0, 1);
    append(conn, partition, at, None, Body::Epoch { continues })?;
    set_cursor(conn, "last", at)?;
    Ok(at)
}

/// A record that no target confirmed.
struct Unsent {
    at: Cursor,
    instance: Option<i64>,
    body: Body,
}

/// Takes every record out of the outbox, except the starts of epochs.
fn take_unsent(conn: &Connection) -> rusqlite::Result<Vec<Unsent>> {
    let rows: Vec<(Option<i64>, String)> = conn
        .prepare_cached(
            "SELECT instance, record FROM sink_outbox ORDER BY epoch, position, ordinal",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    conn.execute("DELETE FROM sink_outbox", [])?;
    let mut out = Vec::with_capacity(rows.len());
    for (instance, line) in rows {
        let record = Record::parse(&line).map_err(invalid)?;
        if !matches!(record.body, Body::Epoch { .. } | Body::Gap { .. }) {
            out.push(Unsent {
                at: record.cursor,
                instance,
                body: record.body,
            });
        }
    }
    Ok(out)
}

/// Puts `unsent` back in the epoch of `after`, behind it. Records of the epoch
/// `last` is in keep their place in the log; older ones have none there and
/// follow `after` directly.
fn put_unsent(
    conn: &Connection,
    partition: u64,
    after: Cursor,
    last: Cursor,
    unsent: Vec<Unsent>,
) -> rusqlite::Result<()> {
    let mut end = after;
    for u in unsent {
        let place = Cursor::new(after.epoch, u.at.position, u.at.ordinal);
        end = if u.at.epoch == last.epoch && place > end {
            place
        } else {
            Cursor::new(end.epoch, end.position, end.ordinal.saturating_add(1))
        };
        append(conn, partition, end, u.instance, u.body)?;
    }
    // What was projected stays projected: its replay renders nothing.
    let projected = Cursor::new(after.epoch, last.position, last.ordinal);
    set_cursor(conn, "last", end.max(projected))
}

/// Turns the rows a deletion removed into one record, which also names the
/// descendants that were here.
fn note_deletion(conn: &Connection, key: Key) -> rusqlite::Result<()> {
    let descendants: Vec<i64> = conn
        .prepare_cached(
            "SELECT DISTINCT instance FROM sink_touched t \
             WHERE tbl = 'process_instances' AND gone = 1 AND instance <> ?1 \
             AND NOT EXISTS (SELECT 1 FROM process_instances p WHERE p.key = t.instance) \
             ORDER BY instance",
        )?
        .query_map([key as i64], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut forget = conn.prepare_cached("DELETE FROM sink_touched WHERE instance = ?1")?;
    for k in descendants.iter().chain([&(key as i64)]) {
        forget.execute([k])?;
    }
    let body = Body::Delete {
        key,
        descendants: descendants.into_iter().map(|k| k as u64).collect(),
    };
    put_deleted(conn, key, &body)
}

fn put_deleted(conn: &Connection, instance: Key, body: &Body) -> rusqlite::Result<()> {
    conn.prepare_cached("INSERT INTO sink_deleted (instance, body) VALUES (?1, ?2)")?
        .execute(params![
            instance as i64,
            serde_json::to_string(body).map_err(invalid)?
        ])?;
    Ok(())
}

/// A record whether the rows were here or not: retention may have removed them,
/// and it does so at another time on each voter. The rows that were here are not
/// named in a second record.
fn note_decision_deletion(
    conn: &Connection,
    instance: Key,
    evaluation: Key,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "DELETE FROM sink_touched WHERE instance = ?1 AND tbl = 'decision_instances' \
         AND NOT EXISTS (SELECT 1 FROM main.decision_instances d \
             WHERE d.eval_instance_key = json_extract(sink_touched.id, '$[0]'))",
    )?
    .execute([instance as i64])?;
    let body = Body::DeleteDecision {
        instance,
        evaluation,
    };
    put_deleted(conn, instance, &body)
}

/// The records of the open entry: deletions first, then by instance.
fn render(conn: &Connection, partition: u64) -> rusqlite::Result<Vec<(Option<i64>, Body)>> {
    let mut out = Vec::new();
    let deleted: Vec<(i64, String)> = conn
        .prepare_cached("SELECT instance, body FROM sink_deleted ORDER BY seq")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (key, body) in deleted {
        out.push((Some(key), serde_json::from_str(&body).map_err(invalid)?));
    }
    let instances: Vec<(i64, bool)> = conn
        .prepare_cached(
            "SELECT instance, MAX(ended) FROM sink_touched GROUP BY instance ORDER BY instance",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (instance, ended) in instances {
        let terminal: Option<bool> = conn
            .prepare_cached(&format!(
                "SELECT {} FROM process_instances WHERE key = ?1",
                terminal_state_predicate("state")
            ))?
            .query_row([instance], |r| r.get(0))
            .optional()?;
        // Still running: its record comes when it ends.
        if terminal == Some(false) {
            continue;
        }
        let key = instance as u64;
        let body = if ended && terminal == Some(true) {
            Body::Instance {
                key,
                tables: clean(codec::read_rows(conn, UnitId::Instance(key))?),
            }
        } else {
            let (tables, removed) = changes(conn, instance)?;
            if tables.is_empty() && removed.is_empty() {
                continue;
            }
            if key != 0 && partition_of(key) != partition {
                Body::Correlation { tables }
            } else {
                Body::Patch {
                    key,
                    tables,
                    removed,
                }
            }
        };
        out.push((Some(instance), body));
    }
    Ok(out)
}

/// The rows of `instance` the open entry wrote, and those it removed.
fn changes(conn: &Connection, instance: i64) -> rusqlite::Result<(Vec<Rows>, Vec<Removed>)> {
    let names: Vec<&'static str> = PROCESS_INSTANCE_HISTORY_TABLES
        .iter()
        .map(|(t, _)| *t)
        .filter(|t| *t != codec::NOT_MOVED)
        .collect();
    let (mut written, mut removed) = (Vec::new(), Vec::new());
    for table in names {
        let filter = format!(
            "rowid IN (SELECT row FROM main.sink_touched WHERE instance = ?1 AND tbl = '{table}')"
        );
        if let Some((rows, _)) = codec::read_part(conn, (table, filter, vec![instance]))? {
            written.push(rows);
        }
        let ids = id_columns(conn, table)?;
        let same: Vec<String> = ids
            .iter()
            .enumerate()
            .map(|(i, c)| format!("x.{c} = json_extract(t.id, '$[{i}]')"))
            .collect();
        let gone: Vec<String> = conn
            .prepare_cached(&format!(
                "SELECT DISTINCT t.id FROM sink_touched t \
                 WHERE t.instance = ?1 AND t.tbl = '{table}' AND t.gone = 1 \
                 AND NOT EXISTS (SELECT 1 FROM main.{table} x WHERE {}) ORDER BY t.id",
                same.join(" AND ")
            ))?
            .query_map([instance], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        for id in gone {
            let values: Vec<Value> = serde_json::from_str(&id).map_err(invalid)?;
            removed.push(Removed {
                table: logical(table).to_string(),
                id: ids.iter().cloned().zip(values).collect(),
            });
        }
    }
    let written = clean(written);
    // A job that moved between its two tables is not gone.
    removed.retain(|r| {
        !written
            .iter()
            .any(|t| t.table == r.table && holds(t, &r.id))
    });
    Ok((written, removed))
}

fn holds(t: &Rows, id: &BTreeMap<String, Value>) -> bool {
    t.rows.iter().any(|row| {
        id.iter().all(|(column, value)| {
            t.columns
                .iter()
                .position(|c| c == column)
                .and_then(|i| row.get(i))
                == Some(value)
        })
    })
}

/// `tables` as every voter has them: without what belongs to one node, and with
/// columns in the order of their names, since an upgraded store adds columns at
/// the end.
pub(super) fn clean(tables: Vec<TableRows>) -> Vec<Rows> {
    let mut out: Vec<Rows> = Vec::new();
    for t in &tables {
        let rows = Rows::from(t);
        let table = logical(&rows.table).to_string();
        let mut kept: Vec<(usize, &String)> = rows
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| !NODE_LOCAL.contains(&(table.as_str(), c.as_str())))
            .collect();
        kept.sort_by_key(|(_, c)| *c);
        let local = crate::digest::node_local_from(&table)
            .and_then(|(c, from)| Some((rows.columns.iter().position(|x| x == c)?, from)));
        let lines: Vec<Vec<Value>> = rows
            .rows
            .iter()
            .filter(|row| {
                !local.is_some_and(|(i, from)| {
                    row.get(i)
                        .and_then(Value::as_i64)
                        .is_some_and(|v| v as u64 >= from)
                })
            })
            .map(|row| {
                kept.iter()
                    .filter_map(|(i, _)| row.get(*i).cloned())
                    .collect()
            })
            .collect();
        if lines.is_empty() {
            continue;
        }
        let columns: Vec<String> = kept.iter().map(|(_, c)| (*c).clone()).collect();
        match out
            .iter_mut()
            .find(|o| o.table == table && o.columns == columns)
        {
            Some(o) => o.rows.extend(lines),
            None => out.push(Rows {
                table,
                columns,
                rows: lines,
            }),
        }
    }
    for t in &mut out {
        t.rows
            .sort_by_cached_key(|row| row.iter().map(Value::to_string).collect::<Vec<_>>());
    }
    out.sort_by(|a, b| a.table.cmp(&b.table));
    out
}

/// Consecutive records, whole entries only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxBatch {
    /// The cursor the batch continues.
    pub from: Cursor,
    /// The cursor of its last record.
    pub through: Cursor,
    /// One record each.
    pub lines: Vec<String>,
}

impl ReadStore {
    /// Starts this store's history stream for `partition`, or goes on with it.
    /// `sweeps`: an instance only the orphan sweep ended is sent too, which is
    /// right only where no other voter has the same stream.
    pub fn open_history_stream(&self, partition: u64, sweeps: bool) -> rusqlite::Result<()> {
        self.with_sink(|conn| {
            conn.execute_batch(DDL)?;
            if control(conn, "partition")?.is_none() {
                // What was projected before has no records: the backfill
                // brings it.
                let entry = crate::store::entry_instant::raft_cursor(conn)?;
                let before = match entry {
                    Some(index) => index,
                    None => Self::exported_position_on(conn) as u64,
                };
                if before > 0 {
                    let floor = Cursor::new(1, before, u32::MAX);
                    set_cursor(conn, "last", floor)?;
                    set_cursor(conn, "acked", floor)?;
                }
                set(conn, "raft", i64::from(entry.is_some()))?;
            }
            set(conn, "partition", partition as i64)?;
            set(conn, "sweeps", i64::from(sweeps))?;
            ensure_triggers(conn)
        })
    }

    /// Goes on after `accepted`, in a target whose stream this store's does not
    /// continue: another log, or a store that lost its stream. A higher epoch
    /// starts, at least `lowest`. It says that there is a gap, so the target
    /// counts it and takes the backfill again, and holds every unsent record.
    pub fn rejoin_history_stream(
        &self,
        accepted: Cursor,
        lowest: u64,
        reason: &str,
    ) -> rusqlite::Result<Cursor> {
        self.with_sink(|conn| {
            let partition =
                control(conn, "partition")?.ok_or(rusqlite::Error::QueryReturnedNoRows)? as u64;
            let last = cursor(conn, "last")?;
            let epoch = lowest.max(accepted.epoch + 1).max(last.epoch + 1);
            let unsent = take_unsent(conn)?;
            open_epoch(conn, partition, epoch, accepted)?;
            let gap = Body::Gap {
                from: accepted,
                reason: reason.to_string(),
            };
            let end = Cursor::new(epoch, 0, 2);
            append(conn, partition, end, None, gap)?;
            put_unsent(conn, partition, end, last, unsent)?;
            set_cursor(conn, "acked", accepted)?;
            set(conn, "backfilled", super::BACKFILL_START)?;
            set(conn, "backfill_complete", 0)?;
            cursor(conn, "last")
        })
    }

    /// Takes over the epoch another voter of the same log started, of which
    /// the target has the records up to `acked`. Changes nothing unless the
    /// epoch is higher than this stream's.
    pub fn follow_history_epoch(&self, acked: Cursor) -> rusqlite::Result<bool> {
        self.with_sink(|conn| {
            let partition =
                control(conn, "partition")?.ok_or(rusqlite::Error::QueryReturnedNoRows)? as u64;
            let last = cursor(conn, "last")?;
            // A cluster's first entry still raises the epoch here.
            let raft = control(conn, "raft")?.unwrap_or(0) == 1;
            if !raft || acked.epoch <= last.epoch {
                return Ok(false);
            }
            let unsent = take_unsent(conn)?
                .into_iter()
                .filter(|u| (u.at.position, u.at.ordinal) > (acked.position, acked.ordinal))
                .collect();
            put_unsent(conn, partition, acked, last, unsent)?;
            set_cursor(conn, "acked", acked)?;
            Ok(true)
        })
    }

    /// Whether a target ever confirmed a part of this stream.
    pub fn history_was_confirmed(&self) -> rusqlite::Result<bool> {
        self.with_sink(|conn| Ok(control(conn, "confirmed")?.unwrap_or(0) == 1))
    }

    /// The promotion this stream began a new epoch for, if any.
    pub fn history_promotion(&self) -> rusqlite::Result<Option<u64>> {
        self.with_sink(|conn| Ok(control(conn, "promotion")?.map(|v| v as u64)))
    }

    /// See [`Self::history_promotion`].
    pub fn set_history_promotion(&self, promotion: u64) -> rusqlite::Result<()> {
        self.with_sink(|conn| set(conn, "promotion", promotion as i64))
    }

    /// The last record of the stream.
    pub fn history_stream_end(&self) -> rusqlite::Result<Cursor> {
        self.with_sink(|conn| cursor(conn, "last"))
    }

    /// Up to which record the sink has confirmed the stream.
    pub fn history_stream_acked(&self) -> rusqlite::Result<Cursor> {
        self.with_sink(|conn| cursor(conn, "acked"))
    }

    /// Starts a higher epoch, because the log this store follows from now on
    /// does not continue the positions it had. Returns whether it did: `epoch`
    /// not above the current one changes nothing.
    pub fn begin_history_epoch(&self, epoch: u64) -> rusqlite::Result<bool> {
        self.start_epoch(epoch, None)
    }

    fn start_epoch(&self, epoch: u64, survived: Option<Cursor>) -> rusqlite::Result<bool> {
        self.with_sink(|conn| {
            let Some(partition) = control(conn, "partition")? else {
                return Ok(false);
            };
            if epoch <= cursor(conn, "last")?.epoch {
                return Ok(false);
            }
            let continues = survived.map_or_else(|| cursor(conn, "last"), Ok)?;
            // Unsent records of events that are lost must not be sent.
            conn.execute(
                "DELETE FROM sink_outbox WHERE (epoch, position, ordinal) > (?1, ?2, ?3)",
                params![
                    continues.epoch as i64,
                    continues.position as i64,
                    continues.ordinal
                ],
            )?;
            open_epoch(conn, partition as u64, epoch, continues)?;
            Ok(true)
        })
    }

    /// The log of this store ends at journal position `end`. When the stream is
    /// past it, a crash lost events it had, and other events will get their
    /// positions, so a higher epoch starts. Returns whether it did.
    pub fn history_log_ends_at(&self, end: u64) -> rusqlite::Result<bool> {
        let last = self.with_sink(|conn| {
            let journal = control(conn, "raft")?.unwrap_or(0) == 0;
            Ok(journal.then_some(cursor(conn, "last")?))
        })?;
        match last {
            // What came after `end` did not happen.
            Some(last) if last.position > end => {
                let survived = Cursor::new(last.epoch, end, u32::MAX);
                self.start_epoch(last.epoch + 1, Some(survived))
            }
            _ => Ok(false),
        }
    }

    /// The records after `after`: about `max_bytes`, but never a part of an
    /// entry. `None` when there are none.
    pub fn history_outbox(
        &self,
        after: Cursor,
        max_bytes: usize,
    ) -> rusqlite::Result<Option<OutboxBatch>> {
        self.with_sink(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT epoch, position, ordinal, record FROM sink_outbox \
                 WHERE (epoch, position, ordinal) > (?1, ?2, ?3) \
                 ORDER BY epoch, position, ordinal",
            )?;
            let mut rows = stmt.query(params![
                after.epoch as i64,
                after.position as i64,
                after.ordinal
            ])?;
            let (mut lines, mut bytes, mut through) = (Vec::new(), 0_usize, after);
            while let Some(r) = rows.next()? {
                let at = Cursor::new(
                    r.get::<_, i64>(0)? as u64,
                    r.get::<_, i64>(1)? as u64,
                    r.get(2)?,
                );
                let same_entry = (at.epoch, at.position) == (through.epoch, through.position);
                if bytes >= max_bytes && !same_entry && !lines.is_empty() {
                    break;
                }
                let line: String = r.get(3)?;
                bytes = bytes.saturating_add(line.len());
                lines.push(line);
                through = at;
            }
            Ok((!lines.is_empty()).then_some(OutboxBatch {
                from: after,
                through,
                lines,
            }))
        })
    }

    /// The sink has everything up to `acked`. Those records are deleted here.
    /// A cursor after the end of the stream is refused: the sink has another
    /// stream.
    pub fn acknowledge_history(&self, acked: Cursor) -> rusqlite::Result<bool> {
        self.with_sink(|conn| {
            if acked > cursor(conn, "last")? {
                return Ok(false);
            }
            if acked > Cursor::START {
                set(conn, "confirmed", 1)?;
            }
            if acked > cursor(conn, "acked")? {
                set_cursor(conn, "acked", acked)?;
                conn.execute(
                    "DELETE FROM sink_outbox WHERE (epoch, position, ordinal) <= (?1, ?2, ?3)",
                    params![acked.epoch as i64, acked.position as i64, acked.ordinal],
                )?;
            }
            Ok(true)
        })
    }

    /// Runs `body` in a transaction, under the locks of a projection.
    pub(super) fn with_sink<T>(
        &self,
        body: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        let out = body(&tx)?;
        tx.commit()?;
        Ok(out)
    }
}

/// Reads the records of `batch`.
pub fn parse_lines(batch: &OutboxBatch) -> Result<Vec<Record>, RecordError> {
    batch.lines.iter().map(|l| Record::parse(l)).collect()
}
