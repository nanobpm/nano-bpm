//! Re-captures of an instance the terminal archive already holds (#4494).
//!
//! A capture copies in bounded holds ([`super::capture_attached_hold`]). Done
//! in place, a re-capture that needs several of them would leave the archived
//! instance half old and half new in between, and a rebuild would restore that
//! mix. So its rows first go to staging tables in the same archive file, and
//! the archived copy changes in one of three ways:
//!
//! * A re-capture that fits into the rest of one hold needs no staging: it is
//!   one archive transaction.
//! * Otherwise the instance has a row in [`RECAPTURE`]. While `published` is 0,
//!   the staged rows are incomplete and nothing reads them: the archived copy
//!   is still the whole older version.
//! * The transaction that stages the last row, the instance row, also sets
//!   `published` to 1. From then on the newer version counts. Later
//!   transactions move its rows over the archived ones. The staged rows are all
//!   still there or already moved, so this can be finished at any time without
//!   the live store. Whoever reads archived history to restore or edit it calls
//!   [`settle_published`] first, and so never sees the move half done.
//!
//! Correlation history is not staged: it is written through to the archive as
//! it is projected, whatever version of its instance is there
//! ([`archived_independently`]).
//!
//! The staging tables are not part of [`super::SCHEMA`]. Opening the store
//! finishes what is published and drops them ([`settle_at_open`]), so they
//! always have the columns of the current archive. An unpublished re-capture
//! then starts again, as a capture with progress but without its
//! [`RECAPTURE`] row does.

use rusqlite::{Connection, OptionalExtension as _, params};

use super::{
    DISCARD_CHUNK_ROWS, TERMINAL_ARCHIVE_DEP_TABLES, archive_copy_sql, archived_independently,
    commit_or_rollback, delete_dependent_rows, rowids_page, shared_columns,
};

/// The archive table with one row for each instance that has staged rows.
const RECAPTURE: &str = "recapture";

/// The name prefix of the staging tables.
const STAGED_PREFIX: &str = "recapture_";

/// Triggers that make a published version obsolete once anything else replaces
/// or deletes the archived instance row: a retraction, a whole-instance copy,
/// or an older build, which knows nothing of the staged rows. Whoever replaces
/// that row has replaced all dependent rows before it or does so in the same
/// transaction, so no half moved history is left behind. For an older build,
/// [`progress_epoch`] ensures it.
const SUPERSEDED_TRIGGERS: [(&str, &str, &str); 2] = [
    ("recapture_superseded_ins", "INSERT", "NEW"),
    ("recapture_superseded_del", "DELETE", "OLD"),
];

/// The epoch recorded with the progress of a staged copy made in `epoch`. To a
/// build that knows nothing of staging it is another epoch, so that build
/// starts the capture over. In `epoch` itself, it would go on in place where
/// the staged copy stopped, and leave the rows before that as they were.
pub(super) fn progress_epoch(epoch: i64) -> i64 {
    !epoch
}

/// The staging table, in the archive, of the archived `table`.
pub(super) fn staged(table: &str) -> String {
    format!("{STAGED_PREFIX}{table}")
}

/// The dependent tables a re-capture stages.
fn staged_dependents() -> impl Iterator<Item = &'static str> {
    TERMINAL_ARCHIVE_DEP_TABLES
        .into_iter()
        .filter(|table| !archived_independently(table))
}

/// Whether the attached archive has the staging tables.
pub(super) fn tables_exist(conn: &Connection) -> rusqlite::Result<bool> {
    conn.table_exists(Some("terminal_archive"), RECAPTURE)
}

/// Creates the staging tables in the attached archive, if absent, with the
/// columns of the archived ones. They have no unique keys: a hold that is
/// repeated after a crash stages the same rows twice, and moving a row twice
/// changes nothing.
pub(super) fn create_tables(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS terminal_archive.{RECAPTURE} \
         (key INTEGER PRIMARY KEY, published INTEGER NOT NULL)"
    ))?;
    for (table, column) in staged_dependents()
        .map(|table| (table, "instance_key"))
        .chain([("process_instances", "key")])
    {
        let staged = staged(table);
        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS terminal_archive.{staged} AS \
               SELECT * FROM terminal_archive.{table} WHERE 0;\
             CREATE INDEX IF NOT EXISTS terminal_archive.idx_{staged} ON {staged}({column});"
        ))?;
    }
    for (name, op, row) in SUPERSEDED_TRIGGERS {
        conn.execute_batch(&format!(
            "CREATE TRIGGER IF NOT EXISTS terminal_archive.{name} AFTER {op} \
             ON process_instances BEGIN \
             UPDATE {RECAPTURE} SET published = 0 WHERE key = {row}.key; END"
        ))?;
    }
    Ok(())
}

/// What the archive has staged of an instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Staged {
    Nothing,
    /// An incomplete version, or an obsolete one.
    Partial,
    /// A whole version that replaces the archived one.
    Published,
}

/// What is staged of `key`. Requires the staging tables.
pub(super) fn state(conn: &Connection, key: i64) -> rusqlite::Result<Staged> {
    let published = conn
        .prepare_cached(&format!(
            "SELECT published FROM terminal_archive.{RECAPTURE} WHERE key = ?1"
        ))?
        .query_row(params![key], |r| r.get::<_, i64>(0))
        .optional()?;
    Ok(match published {
        None => Staged::Nothing,
        Some(0) => Staged::Partial,
        Some(_) => Staged::Published,
    })
}

/// Starts staging `key`.
pub(super) fn begin(conn: &Connection, key: i64) -> rusqlite::Result<()> {
    conn.prepare_cached(&format!(
        "INSERT OR IGNORE INTO terminal_archive.{RECAPTURE} (key, published) VALUES (?1, 0)"
    ))?
    .execute(params![key])?;
    Ok(())
}

/// Stages the live instance row of `key`, whose dependent rows are all staged,
/// and publishes the version. `cols`: the columns to copy.
pub(super) fn publish(conn: &Connection, key: i64, cols: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(&format!(
        "INSERT INTO terminal_archive.{} ({cols}) \
         SELECT {cols} FROM main.process_instances WHERE key = ?1",
        staged("process_instances")
    ))?
    .execute(params![key])?;
    conn.prepare_cached(&format!(
        "UPDATE terminal_archive.{RECAPTURE} SET published = 1 WHERE key = ?1"
    ))?
    .execute(params![key])?;
    Ok(())
}

/// Moves at most `limit` rows of the published version of `key` over the
/// archived ones, plus the instance row, which goes last. Returns the rows
/// moved and whether that was all. Runs in the caller's transaction.
pub(super) fn move_published(
    conn: &Connection,
    key: i64,
    limit: usize,
) -> rusqlite::Result<(usize, bool)> {
    let mut rows = 0usize;
    for table in staged_dependents() {
        let staged = staged(table);
        loop {
            let chunk = limit.saturating_sub(rows).min(DISCARD_CHUNK_ROWS);
            if chunk == 0 {
                return Ok((rows, false));
            }
            let page = rowids_page(
                conn,
                &format!(
                    "SELECT rowid FROM terminal_archive.{staged} \
                     WHERE instance_key = ?1 ORDER BY rowid"
                ),
                params![key],
                chunk,
            )?;
            let Some(&last) = page.last() else { break };
            let cols = shared_columns(
                conn,
                ("terminal_archive", &staged),
                ("terminal_archive", table),
            )?;
            let range = "WHERE instance_key = ?1 AND rowid <= ?2";
            conn.prepare_cached(&archive_copy_sql(
                table,
                table,
                &cols,
                &format!("SELECT {cols} FROM terminal_archive.{staged} {range}"),
            ))?
            .execute(params![key, last])?;
            conn.prepare_cached(&format!("DELETE FROM terminal_archive.{staged} {range}"))?
                .execute(params![key, last])?;
            rows = rows.saturating_add(page.len());
            if page.len() < chunk {
                break;
            }
        }
    }
    if rows >= limit {
        return Ok((rows, false));
    }
    let parent = staged("process_instances");
    let cols = shared_columns(
        conn,
        ("terminal_archive", &parent),
        ("terminal_archive", "process_instances"),
    )?;
    rows = rows.saturating_add(
        conn.prepare_cached(&format!(
            "INSERT OR REPLACE INTO terminal_archive.process_instances ({cols}) \
             SELECT {cols} FROM terminal_archive.{parent} WHERE key = ?1"
        ))?
        .execute(params![key])?,
    );
    forget(conn, key)?;
    Ok((rows, true))
}

/// Removes the staged instance row of `key` and its [`RECAPTURE`] row, once no
/// dependent row is staged any more.
fn forget(conn: &Connection, key: i64) -> rusqlite::Result<()> {
    for table in [staged("process_instances"), RECAPTURE.to_string()] {
        conn.prepare_cached(&format!(
            "DELETE FROM terminal_archive.{table} WHERE key = ?1"
        ))?
        .execute(params![key])?;
    }
    Ok(())
}

/// Deletes at most `limit` staged rows of `key`. Fewer than `limit` deleted
/// means that nothing of it is staged any more.
pub(super) fn discard(conn: &Connection, key: i64, limit: usize) -> rusqlite::Result<usize> {
    let tables: Vec<(String, String)> = staged_dependents()
        .map(|table| {
            let staged = staged(table);
            (
                format!("SELECT rowid FROM terminal_archive.{staged} WHERE instance_key = ?1"),
                format!("DELETE FROM terminal_archive.{staged} WHERE rowid = ?1"),
            )
        })
        .collect();
    let deleted = delete_dependent_rows(conn, &tables, key, limit, DISCARD_CHUNK_ROWS)?;
    if deleted < limit {
        forget(conn, key)?;
    }
    Ok(deleted)
}

/// Finishes every published re-capture, so that the attached archive holds one
/// version of each instance. Without one it costs a lookup. Requires no open
/// transaction.
pub(super) fn settle_published(conn: &Connection) -> rusqlite::Result<()> {
    if !tables_exist(conn)? {
        return Ok(());
    }
    let keys: Vec<i64> = conn
        .prepare(&format!(
            "SELECT key FROM terminal_archive.{RECAPTURE} WHERE published <> 0"
        ))?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for key in keys {
        loop {
            conn.execute_batch("BEGIN IMMEDIATE")?;
            let moved = move_published(conn, key, DISCARD_CHUNK_ROWS);
            if commit_or_rollback(conn, moved)?.1 {
                break;
            }
        }
    }
    Ok(())
}

/// [`settle_published`], then drops the staging tables: the archive's columns
/// may have changed since they were created.
pub(super) fn settle_at_open(conn: &Connection) -> rusqlite::Result<()> {
    if !tables_exist(conn)? {
        return Ok(());
    }
    settle_published(conn)?;
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let dropped = (|| -> rusqlite::Result<()> {
        // First, as they name a table dropped below.
        for (name, _, _) in SUPERSEDED_TRIGGERS {
            conn.execute_batch(&format!("DROP TRIGGER IF EXISTS terminal_archive.{name}"))?;
        }
        for table in staged_dependents()
            .chain(["process_instances"])
            .map(staged)
            .chain([RECAPTURE.to_string()])
        {
            conn.execute_batch(&format!("DROP TABLE IF EXISTS terminal_archive.{table}"))?;
        }
        Ok(())
    })();
    commit_or_rollback(conn, dropped)
}
