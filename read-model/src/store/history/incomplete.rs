//! The incomplete records (L4 of the issue, L5 of the ADR): instances only the
//! old terminal archive holds. It never kept jobs, incidents or element
//! instances, so they are set apart in a file of their own. Nothing searches
//! or exports it. Only a user deletion, or retention that may delete without
//! an archive, removes from it.
//!
//! The file is the old archive itself, renamed. It is local to the node
//! wherever the history is, because it is a leftover and not part of it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use nanobpmn_engine_core::Key;
use rusqlite::{Connection, OpenFlags};

use super::split::Split;
use super::{HistoryError, Ownership, hot, recovery, sqlite};
use crate::store::{
    ReadStore, archive_present, attach_archive, delete_archived_history, detach_archive, recapture,
};

/// Where the incomplete records of the store at `base` are.
pub(crate) fn path_beside(base: &Path) -> PathBuf {
    let stem = base
        .file_stem()
        .map_or_else(|| "read-model".into(), |s| s.to_string_lossy().into_owned());
    base.with_file_name(format!("{stem}.incomplete.sqlite"))
}

fn io_error(what: &str, path: &Path, e: &std::io::Error) -> HistoryError {
    HistoryError::Database(format!("{what} {}: {e}", path.display()))
}

/// The terminal archive beside `base` that is still to be taken over, if any.
pub(super) fn archive_beside(base: &Path) -> Result<Option<PathBuf>, HistoryError> {
    let archive = ReadStore::terminal_archive_path(base);
    let target = path_beside(base);
    if !archive_present(&archive)? {
        return Ok(None);
    }
    if archive_present(&target)? {
        return Err(HistoryError::Blocked(format!(
            "both {} and {} exist: another build used this store; move one of them away",
            archive.display(),
            target.display()
        )));
    }
    Ok(Some(archive))
}

/// The first half of the takeover of `archive`, before the store at `base` is
/// split. It removes no copy of anything. Every step of both halves can be
/// repeated, and the archive keeps its name until the last one.
pub(super) fn settle_archive(
    base: &Path,
    archive: &Path,
    split: &Split,
) -> Result<(), HistoryError> {
    // That format wipes a schema it cannot migrate. Here the archive is the only
    // copy of what it holds, and the log may no longer rebuild the hot store.
    ReadStore::migrate_schema(archive, None, &|_| {
        if split.config.accept_loss {
            return Ok(());
        }
        Err(HistoryError::Blocked(format!(
            "the schema of {} cannot be migrated, and it is not wiped: it is the only copy of \
             the instances in it. Start the version that wrote it, or accept the loss",
            archive.display()
        )))
    })?;
    if recovery::is_split_file(base)? || sqlite::SqliteHistory::left_beside(base)?.is_some() {
        // Stopped between the two halves, and the hot store may be lost since.
        return Ok(());
    }
    ReadStore::migrate_schema(base, Some(archive), &|conn| {
        recovery::check_schema_wipe(split, conn)
    })?;
    // The previous format's own opening finishes what that format had pending:
    // queued captures and queued retractions.
    drop(ReadStore::open(Some(base))?);
    split.step("archive settled")
}

/// The second half: turns `archive` into the incomplete records. The ownership
/// records must be durable: from here on they are what stops a recovery that
/// lost the hot store, because the archive gives up its copies of what is there.
pub(super) fn set_archive_apart(
    base: &Path,
    archive: &Path,
    split: &Split,
) -> Result<(), HistoryError> {
    let target = path_beside(base);
    {
        let conn = Connection::open(base)?;
        attach_archive(&conn, archive)?;
        // What the hot store holds is complete, or was restored and searchable
        // before: it moves like any other instance.
        let held = (|| -> rusqlite::Result<()> {
            // The records are the archived rows, whatever is staged beside them
            // (#4494).
            recapture::settle_published(&conn)?;
            let keys: Vec<Key> = conn
                .prepare(
                    "SELECT key FROM terminal_archive.process_instances \
                     WHERE key IN (SELECT key FROM main.process_instances)",
                )?
                .query_map([], |r| r.get::<_, i64>(0).map(|k| k as Key))?
                .collect::<rusqlite::Result<_>>()?;
            for part in keys.chunks(500) {
                let tx = conn.unchecked_transaction()?;
                delete_archived_history(&tx, part, usize::MAX)?;
                tx.commit()?;
            }
            Ok(())
        })();
        detach_archive(&conn);
        held?;
    }
    split.step("archive reduced")?;
    // One file, without a log beside it that a rename would leave behind.
    let conn = Connection::open(archive)?;
    let mode: String = conn.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get(0))?;
    drop(conn);
    if mode != "delete" {
        return Err(HistoryError::Blocked(format!(
            "{} is in use",
            archive.display()
        )));
    }
    sqlite::sync_file(archive).map_err(|e| io_error("sync", archive, &e))?;
    split.step("archive closed")?;
    std::fs::rename(archive, &target).map_err(|e| io_error("rename", archive, &e))?;
    sqlite::sync_parent(&target)?;
    split.step("archive renamed")?;
    let count = count(&target)?;
    tracing::info!(
        records = count,
        file = %target.display(),
        "the terminal archive is retired; what only it held is incomplete and kept apart"
    );
    Ok(())
}

pub(super) fn open(path: &Path) -> Result<Option<Connection>, HistoryError> {
    if !archive_present(path)? {
        return Ok(None);
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.pragma_update(None, "synchronous", sqlite::durable())?;
    Ok(Some(conn))
}

/// The parent links of the incomplete records beside the store at `base`, also
/// while they are still in the archive.
pub(super) fn parents(base: &Path) -> Result<HashMap<Key, Key>, HistoryError> {
    let file = archive_beside(base)?.unwrap_or_else(|| path_beside(base));
    let Some(conn) = open(&file)? else {
        return Ok(HashMap::new());
    };
    let links = conn
        .prepare(
            "SELECT key, parent_process_instance_key FROM process_instances \
             WHERE parent_process_instance_key IS NOT NULL",
        )?
        .query_map([], |r| {
            Ok((r.get::<_, i64>(0)? as Key, r.get::<_, i64>(1)? as Key))
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(links)
}

/// The error for a file that must be there.
pub(super) fn missing(file: &Path) -> HistoryError {
    HistoryError::Unreadable {
        segment: file.display().to_string(),
        reason: "the file with the incomplete records does not exist".to_string(),
    }
}

fn count(path: &Path) -> Result<u64, HistoryError> {
    let Some(conn) = open(path)? else {
        return Ok(0);
    };
    count_in(&conn)
}

fn count_in(conn: &Connection) -> Result<u64, HistoryError> {
    let n: i64 = conn.query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))?;
    Ok(n as u64)
}

impl ReadStore {
    /// Whether the file with the incomplete records is there. Refuses a store
    /// whose ownership record says that it must be, unless that loss is
    /// accepted. `recovered`: the record, when the hot store is lost.
    pub(super) fn find_incomplete(
        &self,
        split: &Split,
        recovered: Option<&Ownership>,
    ) -> Result<bool, HistoryError> {
        let (_, path) = self.split_on()?;
        let file = path_beside(path);
        if archive_present(&file)? {
            return Ok(true);
        }
        let expected = match recovered {
            Some(own) => own.incomplete,
            None => self.incomplete_expected()?,
        };
        if expected && !split.config.accept_loss {
            return Err(HistoryError::OwnershipUnproven(format!(
                "{} is missing, and it was not deleted by retention: it holds the instances \
                 only the old terminal archive had",
                file.display()
            )));
        }
        if expected {
            tracing::warn!(
                file = %file.display(),
                "the operator accepted the loss of the incomplete records"
            );
        }
        Ok(false)
    }

    fn incomplete_expected(&self) -> Result<bool, HistoryError> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        Ok(hot::is_split(&conn)? && hot::control(&conn, hot::INCOMPLETE)? != 0)
    }

    /// The incomplete records; `None` when there are none. A file that is
    /// missing although it did not expire is an error. The record is read
    /// second: an expiry clears it before it deletes the file.
    pub(super) fn open_incomplete(&self) -> Result<Option<Connection>, HistoryError> {
        let (_, path) = self.split_on()?;
        let file = path_beside(path);
        let conn = open(&file)?;
        if conn.is_none() && self.incomplete_expected()? {
            return Err(missing(&file));
        }
        Ok(conn)
    }

    /// How many incomplete records are kept, and the bytes they take.
    pub fn incomplete_records(&self) -> Result<(u64, u64), HistoryError> {
        let (_, path) = self.split_on()?;
        let Some(conn) = self.open_incomplete()? else {
            return Ok((0, 0));
        };
        let bytes = std::fs::metadata(path_beside(path)).map_or(0, |m| m.len());
        Ok((count_in(&conn)?, bytes))
    }

    /// The newest end among the incomplete records. A record that has none
    /// counts as one that never ends.
    pub(super) fn incomplete_end(&self) -> Result<Option<i64>, HistoryError> {
        self.max_incomplete_end(i64::MAX)
    }

    /// The newest known end among the incomplete records.
    pub(super) fn newest_incomplete_end(&self) -> Result<Option<i64>, HistoryError> {
        Ok(self.max_incomplete_end(0)?.filter(|end| *end > 0))
    }

    /// The newest end, where a record without one counts as `undated`.
    fn max_incomplete_end(&self, undated: i64) -> Result<Option<i64>, HistoryError> {
        let Some(conn) = self.open_incomplete()? else {
            return Ok(None);
        };
        let dated = conn
            .prepare("SELECT 1 FROM pragma_table_info('process_instances') WHERE name = ?1")?
            .exists(["end_date_ms"])?;
        if !dated {
            return Ok(Some(undated));
        }
        Ok(conn.query_row(
            "SELECT MAX(CASE WHEN end_date_ms > 0 THEN end_date_ms ELSE ?1 END) \
             FROM process_instances",
            [undated],
            |r| r.get(0),
        )?)
    }

    /// Carries out user deletions in the incomplete records.
    pub(super) fn delete_incomplete(&self, split: &Split) -> Result<(), HistoryError> {
        let (_, path) = self.split_on()?;
        let (keys, version) = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            let done = hot::control(&conn, "incomplete_applied")?;
            // Revoked ones too: the records are older than the instance that has
            // the key now.
            let keys: Vec<i64> = conn
                .prepare_cached("SELECT key FROM split_tombstones WHERE version > ?1")?
                .query_map([done], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            (keys, hot::control(&conn, "version")?)
        };
        if keys.is_empty() {
            return Ok(());
        }
        let file = path_beside(path);
        if archive_present(&file)? {
            let conn = Connection::open_in_memory()?;
            attach_archive(&conn, &file)?;
            let tx = conn.unchecked_transaction()?;
            for key in keys {
                // The records' own parent links are all there is of the tree.
                let tree: Vec<Key> = tx
                    .prepare_cached(
                        "WITH RECURSIVE t(key) AS (SELECT ?1 UNION \
                         SELECT p.key FROM terminal_archive.process_instances p \
                         JOIN t ON p.parent_process_instance_key = t.key) SELECT key FROM t",
                    )?
                    .query_map([key], |r| r.get::<_, i64>(0).map(|k| k as Key))?
                    .collect::<rusqlite::Result<_>>()?;
                delete_archived_history(&tx, &tree, usize::MAX)?;
            }
            tx.commit()?;
        } else if self.incomplete_expected()? {
            return Err(missing(&file));
        }
        // What was learned about them may be of a record that is gone.
        split.forget_incomplete_end();
        split.step("incomplete records deleted, not recorded")?;
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        hot::set(&conn, "incomplete_applied", version)?;
        Ok(())
    }

    /// Expires the incomplete records, all at once. `expired` takes how many,
    /// as soon as they are gone: also when an error follows.
    pub(super) fn expire_incomplete(
        &self,
        split: &Split,
        expired: &mut dyn FnMut(u64),
    ) -> Result<(), HistoryError> {
        let (_, path) = self.split_on()?;
        let file = path_beside(path);
        let n = count(&file)?;
        tracing::warn!(
            records = n,
            file = %file.display(),
            "retention deletes the incomplete records of the old terminal archive first"
        );
        split.step("incomplete records about to expire")?;
        {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::set(&conn, hot::INCOMPLETE, 0)?;
        }
        // Both records say so before the file goes. If it stays after all, the
        // next start expects it again.
        self.confirm_split(split)?;
        split.step("incomplete records expired, not deleted")?;
        std::fs::remove_file(&file).map_err(|e| io_error("delete", &file, &e))?;
        split.forget_incomplete_end();
        expired(n);
        sqlite::sync_parent(&file)?;
        Ok(())
    }
}
