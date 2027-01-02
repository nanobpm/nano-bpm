//! A history target in one SQLite database, for all partitions.

use std::path::Path;
use std::sync::Mutex;

use rusqlite::{Connection, OptionalExtension, Transaction, params, params_from_iter};
use serde_json::Value;

use super::cursor::Cursor;
use super::outbox::id_columns;
use super::receiver::{PartitionState, Refusal, Target, TargetTx};
use super::record::{RecordError, Removed, Rows, from_json};
use crate::store::history::{TableRows, codec};
use crate::store::{
    PROCESS_INSTANCE_HISTORY_TABLES, create_fresh_schema, retract_decision_evaluation, table_exists,
};

const DDL: &str = "
CREATE TABLE IF NOT EXISTS target_partitions (partition INTEGER PRIMARY KEY, state TEXT NOT NULL);
-- The instances that are here in full, and the last record of each.
CREATE TABLE IF NOT EXISTS target_instances (
    key INTEGER PRIMARY KEY, partition INTEGER NOT NULL,
    epoch INTEGER NOT NULL, position INTEGER NOT NULL, ordinal INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_target_instances ON target_instances(partition, epoch, position);
-- The rows sent outside of an instance's own history.
CREATE TABLE IF NOT EXISTS target_loose (
    tbl TEXT NOT NULL, id TEXT NOT NULL, instance INTEGER NOT NULL, partition INTEGER NOT NULL,
    epoch INTEGER NOT NULL, position INTEGER NOT NULL, ordinal INTEGER NOT NULL,
    PRIMARY KEY (tbl, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_target_loose ON target_loose(partition, epoch, position);
CREATE INDEX IF NOT EXISTS idx_target_loose_instance ON target_loose(instance);
-- The instances that were deleted: a late record restores none of them.
CREATE TABLE IF NOT EXISTS target_deleted (
    key INTEGER PRIMARY KEY, partition INTEGER NOT NULL,
    epoch INTEGER NOT NULL, position INTEGER NOT NULL, ordinal INTEGER NOT NULL
);
";

/// See the module documentation.
pub struct SqliteTarget {
    conn: Mutex<Connection>,
}

impl SqliteTarget {
    /// Opens the database at `path`, or one in memory.
    pub fn open(path: Option<&Path>) -> rusqlite::Result<Self> {
        let conn = match path {
            Some(p) => Connection::open(p)?,
            None => Connection::open_in_memory()?,
        };
        // `FULL`: an acknowledged record is the only copy.
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
        if !table_exists(&conn, "process_instances")? {
            create_fresh_schema(&conn)?;
        }
        conn.execute_batch(DDL)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Runs a read on the database.
    pub fn read<T>(
        &self,
        body: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        body(&self.conn.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

impl Target for SqliteTarget {
    fn transact<T>(
        &self,
        body: impl FnOnce(&mut dyn TargetTx<Error = Refusal>) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut tx = Tx(conn.transaction().map_err(unavailable)?);
        let out = body(&mut tx)?;
        tx.0.commit().map_err(unavailable)?;
        Ok(out)
    }
}

fn unavailable(e: rusqlite::Error) -> Refusal {
    Refusal::Unavailable {
        reason: e.to_string(),
    }
}

/// An error of a statement whose input came from a record: a row that breaks
/// the schema will break it every time.
fn refused(at: Cursor) -> impl Fn(rusqlite::Error) -> Refusal {
    move |e| match e.sqlite_error_code() {
        Some(
            rusqlite::ErrorCode::ConstraintViolation
            | rusqlite::ErrorCode::TypeMismatch
            | rusqlite::ErrorCode::Unknown,
        ) => Refusal::Rejected {
            at,
            reason: e.to_string(),
        },
        _ => unavailable(e),
    }
}

fn malformed(at: Cursor) -> impl Fn(RecordError) -> Refusal {
    move |e| Refusal::Rejected {
        at,
        reason: e.to_string(),
    }
}

struct Tx<'c>(Transaction<'c>);

/// The table of the history named `table`, and its instance column.
fn known(table: &str, at: Cursor) -> Result<(&'static str, &'static str), Refusal> {
    PROCESS_INSTANCE_HISTORY_TABLES
        .iter()
        .find(|(t, _)| *t == table && *t != codec::NOT_MOVED)
        .copied()
        .ok_or_else(|| Refusal::Rejected {
            at,
            reason: format!("this release has no history table {table}"),
        })
}

impl Tx<'_> {
    fn stamp(&self, into: &str, partition: u64, at: Cursor, key: u64) -> Result<(), Refusal> {
        self.0
            .prepare_cached(&format!(
                "INSERT OR REPLACE INTO {into} (key, partition, epoch, position, ordinal) \
                 VALUES (?1, ?2, ?3, ?4, ?5)"
            ))
            .and_then(|mut s| {
                s.execute(params![
                    key as i64,
                    partition as i64,
                    at.epoch as i64,
                    at.position as i64,
                    at.ordinal
                ])
            })
            .map(|_| ())
            .map_err(unavailable)
    }

    /// Writes `tables`. A column a newer release added and this one does not
    /// have is a rejection, never a silent loss.
    fn write(&self, at: Cursor, tables: &[Rows]) -> Result<(), Refusal> {
        for t in tables {
            let (table, _) = known(&t.table, at)?;
            let own: Vec<String> = self
                .0
                .prepare_cached("SELECT name FROM pragma_table_info(?1)")
                .and_then(|mut s| s.query_map([table], |r| r.get(0))?.collect())
                .map_err(unavailable)?;
            if let Some(c) = t.columns.iter().find(|c| !own.contains(c)) {
                return Err(Refusal::Rejected {
                    at,
                    reason: format!("this release has no column {c} in {table}"),
                });
            }
            let rows = TableRows::try_from(t).map_err(malformed(at))?;
            let marks: Vec<String> = (1..=rows.columns.len()).map(|i| format!("?{i}")).collect();
            let sql = format!(
                "INSERT OR REPLACE INTO {table} ({}) VALUES ({})",
                rows.columns.join(", "),
                marks.join(", ")
            );
            let mut stmt = self.0.prepare_cached(&sql).map_err(refused(at))?;
            for row in &rows.rows {
                stmt.execute(params_from_iter(row.iter().map(codec::value)))
                    .map_err(refused(at))?;
            }
        }
        Ok(())
    }

    fn remove(&self, at: Cursor, key: Option<u64>, removed: &[Removed]) -> Result<(), Refusal> {
        for r in removed {
            let (table, column) = known(&r.table, at)?;
            let ids = id_columns(&self.0, table).map_err(unavailable)?;
            // Only whole keys: anything less would remove other rows.
            if r.id.len() != ids.len() || !ids.iter().all(|c| r.id.contains_key(c)) {
                return Err(Refusal::Rejected {
                    at,
                    reason: format!("a removed row of {table} is not named by its key"),
                });
            }
            let mut values = Vec::new();
            let mut wanted = Vec::new();
            for (c, v) in &r.id {
                values.push(codec::value(&from_json(v).map_err(malformed(at))?));
                wanted.push(format!("{c} = ?{}", values.len()));
            }
            if let Some(key) = key {
                values.push(rusqlite::types::Value::Integer(key as i64));
                wanted.push(format!("{column} = ?{}", values.len()));
            }
            self.0
                .prepare_cached(&format!(
                    "DELETE FROM {table} WHERE {}",
                    wanted.join(" AND ")
                ))
                .and_then(|mut s| s.execute(params_from_iter(values)))
                .map_err(refused(at))?;
        }
        Ok(())
    }

    /// Deletes the rows of `key`. `all`: also those other partitions sent.
    fn clear(&self, key: i64, all: bool) -> rusqlite::Result<()> {
        for (table, column) in PROCESS_INSTANCE_HISTORY_TABLES {
            let ids: Vec<String> = id_columns(&self.0, table)?
                .iter()
                .map(|c| format!("{table}.{c}"))
                .collect();
            let keep = if all {
                String::new()
            } else {
                format!(
                    " AND NOT EXISTS (SELECT 1 FROM target_loose l WHERE l.tbl = '{table}' \
                     AND l.id = json_array({}))",
                    ids.join(", ")
                )
            };
            self.0
                .prepare_cached(&format!("DELETE FROM {table} WHERE {column} = ?1{keep}"))?
                .execute([key])?;
        }
        if all {
            self.0
                .prepare_cached("DELETE FROM target_loose WHERE instance = ?1")?
                .execute([key])?;
        }
        self.0
            .prepare_cached("DELETE FROM target_instances WHERE key = ?1")?
            .execute([key])?;
        Ok(())
    }
}

impl TargetTx for Tx<'_> {
    type Error = Refusal;

    fn state(&mut self, partition: u64) -> Result<PartitionState, Refusal> {
        let state: Option<String> = self
            .0
            .query_row(
                "SELECT state FROM target_partitions WHERE partition = ?1",
                [partition as i64],
                |r| r.get(0),
            )
            .optional()
            .map_err(unavailable)?;
        match state {
            None => Ok(PartitionState::default()),
            Some(s) => serde_json::from_str(&s).map_err(|e| Refusal::Unavailable {
                reason: format!("unreadable state of partition {partition}: {e}"),
            }),
        }
    }

    fn set_state(&mut self, partition: u64, state: &PartitionState) -> Result<(), Refusal> {
        let text = serde_json::to_string(state).map_err(|e| Refusal::Unavailable {
            reason: e.to_string(),
        })?;
        self.0
            .execute(
                "INSERT OR REPLACE INTO target_partitions (partition, state) VALUES (?1, ?2)",
                params![partition as i64, text],
            )
            .map(|_| ())
            .map_err(unavailable)
    }

    fn has_instance(&mut self, key: u64) -> Result<bool, Refusal> {
        self.0
            .prepare_cached("SELECT 1 FROM target_instances WHERE key = ?1")
            .and_then(|mut s| s.exists([key as i64]))
            .map_err(unavailable)
    }

    fn put_instance(
        &mut self,
        partition: u64,
        at: Cursor,
        key: u64,
        tables: &[Rows],
    ) -> Result<(), Refusal> {
        self.clear(key as i64, false).map_err(unavailable)?;
        self.write(at, tables)?;
        self.0
            .execute("DELETE FROM target_deleted WHERE key = ?1", [key as i64])
            .map_err(unavailable)?;
        self.stamp("target_instances", partition, at, key)
    }

    fn patch_instance(
        &mut self,
        partition: u64,
        at: Cursor,
        key: u64,
        tables: &[Rows],
        removed: &[Removed],
    ) -> Result<(), Refusal> {
        self.remove(at, Some(key), removed)?;
        self.write(at, tables)?;
        self.stamp("target_instances", partition, at, key)
    }

    fn put_loose(
        &mut self,
        partition: u64,
        at: Cursor,
        tables: &[Rows],
        removed: &[Removed],
    ) -> Result<(), Refusal> {
        self.remove(at, None, removed)?;
        for t in tables {
            let (table, column) = known(&t.table, at)?;
            let ids = id_columns(&self.0, table).map_err(unavailable)?;
            for row in &t.rows {
                let cell = |c: &str| {
                    t.columns
                        .iter()
                        .position(|x| x == c)
                        .and_then(|i| row.get(i))
                        .cloned()
                        .unwrap_or(Value::Null)
                };
                let instance = cell(column).as_i64().unwrap_or(0);
                let deleted = self
                    .0
                    .prepare_cached("SELECT 1 FROM target_deleted WHERE key = ?1")
                    .and_then(|mut s| s.exists([instance]))
                    .map_err(unavailable)?;
                if deleted {
                    continue;
                }
                let one = Rows {
                    table: t.table.clone(),
                    columns: t.columns.clone(),
                    rows: vec![row.clone()],
                };
                self.write(at, std::slice::from_ref(&one))?;
                let id = Value::Array(ids.iter().map(|c| cell(c)).collect()).to_string();
                self.0
                    .prepare_cached(
                        "INSERT OR REPLACE INTO target_loose \
                         (tbl, id, instance, partition, epoch, position, ordinal) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    )
                    .and_then(|mut s| {
                        s.execute(params![
                            table,
                            id,
                            instance,
                            partition as i64,
                            at.epoch as i64,
                            at.position as i64,
                            at.ordinal
                        ])
                    })
                    .map_err(unavailable)?;
            }
        }
        Ok(())
    }

    fn delete_tree(&mut self, partition: u64, at: Cursor, keys: &[u64]) -> Result<(), Refusal> {
        let mut todo: Vec<i64> = keys.iter().map(|k| *k as i64).collect();
        let mut seen = std::collections::BTreeSet::new();
        while let Some(key) = todo.pop() {
            if !seen.insert(key) {
                continue;
            }
            let children: Vec<i64> = self
                .0
                .prepare_cached(
                    "SELECT key FROM process_instances WHERE parent_process_instance_key = ?1",
                )
                .and_then(|mut s| s.query_map([key], |r| r.get(0))?.collect())
                .map_err(unavailable)?;
            todo.extend(children);
            self.clear(key, true).map_err(unavailable)?;
            self.stamp("target_deleted", partition, at, key as u64)?;
        }
        Ok(())
    }

    fn delete_decision(
        &mut self,
        partition: u64,
        at: Cursor,
        instance: u64,
        evaluation: u64,
    ) -> Result<(), Refusal> {
        self.0
            .prepare_cached(
                "DELETE FROM target_loose WHERE tbl = 'decision_instances' AND id IN \
                 (SELECT json_array(eval_instance_key) FROM decision_instances \
                  WHERE instance_key = ?1 AND decision_evaluation_key = ?2 \
                  UNION SELECT json_array(eval_instance_key) FROM decision_instances \
                  WHERE instance_key = ?1 AND root_decision_key = ?2)",
            )
            .and_then(|mut s| s.execute([instance as i64, evaluation as i64]))
            .map_err(unavailable)?;
        retract_decision_evaluation(&self.0, "main", instance, evaluation, u64::MAX)
            .map_err(unavailable)?;
        // Changed at `at`, so it is sent again when that did not happen.
        if instance != 0 && self.has_instance(instance)? {
            self.stamp("target_instances", partition, at, instance)?;
        }
        Ok(())
    }

    fn drop_after(&mut self, partition: u64, cursor: Cursor) -> Result<bool, Refusal> {
        const LATER: &str = "partition = ?1 AND (epoch, position, ordinal) > (?2, ?3, ?4)";
        let at = params![
            partition as i64,
            cursor.epoch as i64,
            cursor.position as i64,
            cursor.ordinal
        ];
        let run = || -> rusqlite::Result<bool> {
            let keys: Vec<i64> = self
                .0
                .prepare(&format!("SELECT key FROM target_instances WHERE {LATER}"))?
                .query_map(at, |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            for key in &keys {
                self.clear(*key, false)?;
            }
            let loose: Vec<(String, String)> = self
                .0
                .prepare(&format!("SELECT tbl, id FROM target_loose WHERE {LATER}"))?
                .query_map(at, |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            for (table, id) in &loose {
                let same: Vec<String> = id_columns(&self.0, table)?
                    .iter()
                    .enumerate()
                    .map(|(i, c)| format!("{c} = json_extract(?1, '$[{i}]')"))
                    .collect();
                self.0.execute(
                    &format!("DELETE FROM {table} WHERE {}", same.join(" AND ")),
                    [id],
                )?;
            }
            self.0
                .execute(&format!("DELETE FROM target_loose WHERE {LATER}"), at)?;
            let undeleted = self
                .0
                .execute(&format!("DELETE FROM target_deleted WHERE {LATER}"), at)?;
            Ok(!keys.is_empty() || !loose.is_empty() || undeleted > 0)
        };
        run().map_err(unavailable)
    }
}
