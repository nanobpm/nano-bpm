//! The embedded [`HistoryStore`]: one SQLite file per segment, next to the hot
//! store, plus a small ledger file that mirrors the ownership record.
//!
//! | file | content |
//! |---|---|
//! | `<stem>.<id>.sqlite` | one segment: the read-model schema plus `split_units` |
//! | `<stem>.ledger.sqlite` | the second ownership record (H5) |
//!
//! No transaction spans two files. [`SqliteHistory::hand_off`] syncs the copy
//! before the hot store releases the rows, and a reader skips a copy whose
//! sequence number the hot store has not committed, so a crash in between
//! leaves an unused copy and never a gap.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, OnceLock};

use nanobpmn_engine_core::Key;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};

use super::{
    Batch, CorrelationAnswer, Expired, HandOff, HeldUnit, HistoryError, HistoryStore, HistoryView,
    Narrow, Ownership, Placement, Purge, PurgeReason, Scope, Segment, SegmentSize, TableRows, Unit,
    UnitId, UnsentAnswer, codec,
};
use crate::query::step_budget::settle;
use crate::store::{PROCESS_INSTANCE_HISTORY_TABLES, create_fresh_schema, reconcile_to_schema};

/// Free bytes on the volume that holds the files; `None` when unknown.
pub type FreeSpace = Box<dyn Fn() -> Option<u64> + Send + Sync>;

const UNITS_DDL: &str = "
CREATE TABLE IF NOT EXISTS split_meta (k TEXT PRIMARY KEY, v INTEGER NOT NULL);
-- One row per copy. `body` is NULL for the copy whose rows are in the
-- read-model tables, and holds the rows of a copy a newer batch replaced, for
-- readers that still see that one.
CREATE TABLE IF NOT EXISTS split_units (
    kind INTEGER NOT NULL, key INTEGER NOT NULL, sub INTEGER NOT NULL, seq INTEGER NOT NULL,
    instance_key INTEGER NOT NULL, epoch INTEGER NOT NULL, revision INTEGER NOT NULL,
    created INTEGER NOT NULL, end_ms INTEGER NOT NULL, definition TEXT, body BLOB,
    PRIMARY KEY (kind, key, sub, seq)
);
CREATE INDEX IF NOT EXISTS idx_split_units_instance ON split_units(instance_key, seq);
CREATE INDEX IF NOT EXISTS idx_split_units_seq ON split_units(seq);
CREATE INDEX IF NOT EXISTS idx_split_units_replaced ON split_units(kind) WHERE body IS NOT NULL;
-- Per copy: after a rollback of the log a key can name another instance, and
-- the void copy of the one before it may still be here.
CREATE TABLE IF NOT EXISTS split_unit_ancestors (
    kind INTEGER NOT NULL, key INTEGER NOT NULL, sub INTEGER NOT NULL, seq INTEGER NOT NULL,
    ancestor INTEGER NOT NULL,
    PRIMARY KEY (kind, key, sub, seq, ancestor)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_split_unit_ancestors ON split_unit_ancestors(ancestor);
";

const LEDGER_DDL: &str = "
CREATE TABLE IF NOT EXISTS ledger (k TEXT PRIMARY KEY, v INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS segments (
    id INTEGER PRIMARY KEY, sealed INTEGER NOT NULL, opened_ms INTEGER NOT NULL,
    units INTEGER NOT NULL, bytes INTEGER NOT NULL, min_key INTEGER NOT NULL,
    max_key INTEGER NOT NULL, last_seq INTEGER NOT NULL, applied INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS dropping (id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS purges (
    kind INTEGER NOT NULL, key INTEGER NOT NULL, sub INTEGER NOT NULL,
    upto_seq INTEGER NOT NULL, version INTEGER NOT NULL, recalled INTEGER NOT NULL,
    PRIMARY KEY (kind, key, sub)
);
CREATE TABLE IF NOT EXISTS tombstones (key INTEGER PRIMARY KEY, version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS expired (
    kind INTEGER NOT NULL, key INTEGER NOT NULL, sub INTEGER NOT NULL, segment INTEGER NOT NULL,
    revision INTEGER NOT NULL, version INTEGER NOT NULL, revoked INTEGER NOT NULL,
    PRIMARY KEY (kind, key, sub)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS answers (
    message_key INTEGER NOT NULL, subscription_key INTEGER NOT NULL,
    instance_key INTEGER NOT NULL, definition TEXT, ancestors TEXT NOT NULL,
    PRIMARY KEY (message_key, subscription_key)
);
CREATE TABLE IF NOT EXISTS answers_out (
    message_key INTEGER NOT NULL, subscription_key INTEGER NOT NULL,
    instance_key INTEGER NOT NULL, definition TEXT, ancestors TEXT NOT NULL,
    position INTEGER NOT NULL, exact INTEGER NOT NULL,
    PRIMARY KEY (message_key, subscription_key)
);
";

/// See the module documentation.
pub struct SqliteHistory {
    dir: PathBuf,
    stem: String,
    reserve: u64,
    free_space: FreeSpace,
    /// Serializes the writers of the segment files and the ledger.
    writer: Mutex<()>,
    /// See [`HistoryStore::bind`]; `0` before.
    owner: AtomicI64,
}

/// `PRAGMA synchronous` for every commit that ownership depends on.
const PRODUCTION_SYNC: &str = "FULL";

#[cfg(not(test))]
pub(super) fn durable() -> &'static str {
    PRODUCTION_SYNC
}

/// The unit tests stop the process's work, not the machine, so they need no
/// disk sync, and the exhaustive ones would take an hour with it. Those inside
/// [`with_production_sync`] get what production uses. Power loss is tested with
/// the production setting, by `history_power_loss_tests` in `nano-server-storage`.
#[cfg(test)]
pub(super) fn durable() -> &'static str {
    if SYNC_AS_IN_PRODUCTION.get() {
        PRODUCTION_SYNC
    } else {
        "OFF"
    }
}

#[cfg(test)]
thread_local! {
    static SYNC_AS_IN_PRODUCTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `body` with the sync setting of production, on this thread only.
#[cfg(test)]
pub(super) fn with_production_sync<T>(body: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            SYNC_AS_IN_PRODUCTION.set(false);
        }
    }
    let _reset = Reset;
    SYNC_AS_IN_PRODUCTION.set(true);
    body()
}

/// Makes the content of the file at `path` durable. The handle may write:
/// Windows refuses to flush through one that only reads.
pub(super) fn sync_file(path: &Path) -> std::io::Result<()> {
    crate::dir_sync::sync_file(&std::fs::OpenOptions::new().write(true).open(path)?)
}

/// Makes a file created, renamed or deleted at `path` durable. Fails where the
/// filesystem is not known to do that.
pub(super) fn sync_parent(path: &Path) -> Result<(), HistoryError> {
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    crate::dir_sync::sync_dir_proven(dir)
        .map_err(|e| HistoryError::Database(format!("sync {}: {e}", dir.display())))
}

/// Opens an existing file; never creates one.
pub(super) fn open_existing(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(10))?;
    conn.pragma_update(None, "synchronous", durable())?;
    Ok(conn)
}

fn get(conn: &Connection, table: &str, k: &str) -> rusqlite::Result<i64> {
    Ok(conn
        .query_row(&format!("SELECT v FROM {table} WHERE k = ?1"), [k], |r| {
            r.get(0)
        })
        .optional()?
        .unwrap_or(0))
}

fn put(conn: &Connection, table: &str, k: &str, v: i64) -> rusqlite::Result<()> {
    conn.execute(
        &format!(
            "INSERT INTO {table} (k, v) VALUES (?1, ?2) \
             ON CONFLICT(k) DO UPDATE SET v = excluded.v"
        ),
        params![k, v],
    )?;
    Ok(())
}

/// Keys as text, for a column no query looks into.
pub(super) fn join_keys(keys: &[u64]) -> String {
    let texts: Vec<String> = keys.iter().map(u64::to_string).collect();
    texts.join(",")
}

/// Reads what [`join_keys`] wrote, and also what SQLite's
/// `group_concat` of an INTEGER key column writes: keys at or above `2^63`
/// are stored as negative `i64`, so both representations decode to the same
/// `u64` (two's complement). A key in neither form is dropped.
pub(super) fn split_keys(text: &str) -> Vec<u64> {
    text.split(',')
        .filter_map(|k| {
            let k = k.trim();
            k.parse::<u64>()
                .ok()
                .or_else(|| k.parse::<i64>().ok().map(|v| v as u64))
        })
        .collect()
}

impl SqliteHistory {
    /// The history next to the hot store at `hot`: `read-model.p0.sqlite` has
    /// `read-model.p0.history.<id>.sqlite`. `reserve` bytes always stay free.
    pub fn beside(hot: &Path, reserve: u64, free_space: FreeSpace) -> Self {
        let stem = hot
            .file_stem()
            .map_or_else(|| "read-model".into(), |s| s.to_string_lossy().into_owned());
        Self {
            dir: hot.parent().map(Path::to_path_buf).unwrap_or_default(),
            stem: format!("{stem}.history"),
            reserve,
            free_space,
            writer: Mutex::new(()),
            owner: AtomicI64::new(0),
        }
    }

    /// A file with history that belongs to the read model at `hot`, if any. The
    /// incomplete records count: a takeover sets them apart before the hot
    /// store says that it is split.
    pub(crate) fn left_beside(hot: &Path) -> Result<Option<PathBuf>, HistoryError> {
        let history = Self::beside(hot, 0, Box::new(|| None));
        for file in [history.ledger_path(), super::incomplete::path_beside(hot)] {
            if crate::store::archive_present(&file)? {
                return Ok(Some(file));
            }
        }
        if !history.dir.as_os_str().is_empty() && !history.dir.is_dir() {
            return Ok(None);
        }
        Ok(history
            .existing_segments()?
            .first()
            .map(|id| history.segment_path(*id)))
    }

    /// The file of segment `id`.
    pub fn segment_path(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{}.{id}.sqlite", self.stem))
    }

    /// The ledger file.
    pub fn ledger_path(&self) -> PathBuf {
        self.dir.join(format!("{}.ledger.sqlite", self.stem))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ()> {
        self.writer.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn unreadable(&self, id: u64, reason: impl ToString) -> HistoryError {
        HistoryError::Unreadable {
            segment: self.segment_path(id).display().to_string(),
            reason: reason.to_string(),
        }
    }

    /// Opens segment `id`, and proves by what it says about itself that it is
    /// that segment of this pair, and not a file of another shard.
    fn open_segment(&self, id: u64) -> Result<Connection, HistoryError> {
        let (conn, owner) = self.open_any_segment(id)?;
        let own = self.owner.load(Ordering::Acquire);
        if own == 0 || owner != own {
            return Err(self.unreadable(id, "it belongs to another read model"));
        }
        Ok(conn)
    }

    /// [`Self::open_segment`] whoever owns it, and the owner.
    fn open_any_segment(&self, id: u64) -> Result<(Connection, i64), HistoryError> {
        let path = self.segment_path(id);
        if !path.is_file() {
            return Err(self.unreadable(id, "the file does not exist"));
        }
        let check = || -> rusqlite::Result<(Connection, i64, i64)> {
            let conn = open_existing(&path)?;
            let found = match get(&conn, "split_meta", SEGMENT)? {
                0 => get(&conn, "split_meta", SEGMENT_WITH_ROWIDS)?,
                id => id,
            };
            let owner = get(&conn, "split_meta", "store_id")?;
            Ok((conn, found, owner))
        };
        match check() {
            Ok((conn, found, owner)) if found == id as i64 => Ok((conn, owner)),
            Ok((_, found, _)) => Err(self.unreadable(id, format!("it is segment {found}"))),
            Err(e) => Err(self.unreadable(id, e)),
        }
    }

    fn sync_dir(&self) -> Result<(), HistoryError> {
        sync_parent(&self.ledger_path())
    }

    fn remove_files(&self, path: &Path) -> Result<(), HistoryError> {
        for suffix in ["-wal", "-shm", ""] {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            match std::fs::remove_file(&name) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(HistoryError::Database(format!(
                        "delete {}: {e}",
                        path.display()
                    )));
                }
                _ => {}
            }
        }
        self.sync_dir()
    }

    /// Opens the ledger, creating it when `create`.
    fn open_ledger(&self, create: bool) -> Result<Option<Connection>, HistoryError> {
        let path = self.ledger_path();
        if !path.is_file() {
            if !create {
                return Ok(None);
            }
            let conn = Connection::open(&path)?;
            conn.pragma_update(None, "journal_mode", "WAL")?;
            drop(conn);
            self.sync_dir()?;
        }
        let conn = open_existing(&path)?;
        conn.execute_batch(LEDGER_DDL)?;
        Ok(Some(conn))
    }

    fn stage(&self, conn: &mut Connection, batch: &Batch) -> rusqlite::Result<()> {
        let tx = conn.transaction()?;
        // Opening refused a file with older ones, so this holds for all of them.
        if batch
            .units
            .iter()
            .any(|u| u.rows.iter().any(|t| t.table == codec::CORRELATIONS))
        {
            tx.execute(
                "UPDATE split_meta SET k = ?2 WHERE k = ?1",
                [SEGMENT, SEGMENT_WITH_ROWIDS],
            )?;
        }
        for u in &batch.units {
            let (kind, key, sub) = u.id.parts();
            let current: Option<i64> = tx
                .query_row(
                    "SELECT seq FROM split_units \
                     WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND body IS NULL",
                    params![kind, key, sub],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(seq) = current {
                let old = codec::encode(&codec::read_rows(&tx, u.id)?);
                tx.execute(
                    "UPDATE split_units SET body = ?5 \
                     WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND seq = ?4",
                    params![kind, key, sub, seq, old],
                )?;
                codec::delete_rows(&tx, u.id)?;
            }
            codec::write_rows(&tx, &u.rows)?;
            tx.execute(
                "INSERT INTO split_units (kind, key, sub, seq, instance_key, epoch, revision, \
                 created, end_ms, definition) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                params![
                    kind,
                    key,
                    sub,
                    batch.seq as i64,
                    u.instance_key as i64,
                    u.epoch as i64,
                    u.revision as i64,
                    u.created as i64,
                    u.end_ms,
                    u.definition
                ],
            )?;
            for a in &u.ancestors {
                tx.execute(
                    "INSERT OR IGNORE INTO split_unit_ancestors VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![kind, key, sub, batch.seq as i64, *a as i64],
                )?;
            }
        }
        tx.commit()
    }
}

/// In `split_meta`: which segment the file is. No segment is 0.
const SEGMENT: &str = "segment";

/// Takes the place of [`SEGMENT`] with the first correlation, and says that all
/// correlations of the file kept the rowids they had in the hot store. A build
/// that would not keep them (v0.31.0) looks only for the other name, so it
/// cannot open the file and add some of its own.
const SEGMENT_WITH_ROWIDS: &str = "segment_with_rowids";

/// Refuses a segment whose correlations lost their rowids: an earlier build let
/// each file count its own. Searches take two rows with one rowid for one, and
/// nothing says in which order the rows were.
fn check_correlation_rowids(conn: &Connection, id: u64) -> Result<(), HistoryError> {
    if get(conn, "split_meta", SEGMENT_WITH_ROWIDS)? != 0 {
        return Ok(());
    }
    let mut found: bool = conn.query_row(
        &format!("SELECT EXISTS (SELECT 1 FROM {})", codec::CORRELATIONS),
        [],
        |r| r.get(0),
    )?;
    let mut replaced = conn.prepare("SELECT body FROM split_units WHERE body IS NOT NULL")?;
    let mut bodies = replaced.query([])?;
    while !found && let Some(r) = bodies.next()? {
        let rows = codec::decode(&r.get::<_, Vec<u8>>(0)?)?;
        found = rows.iter().any(|t| t.table == codec::CORRELATIONS);
    }
    if found {
        return Err(HistoryError::Blocked(format!(
            "history file {id} holds message correlations an earlier build wrote without their \
             order, so searches could miss some. Nothing was deleted. Go back to that build, or \
             give this history up (see docs/history-retention.md)"
        )));
    }
    Ok(())
}

/// Deletes the copies of `id` with `lo < seq <= hi`; whether there were any.
fn delete_copies(conn: &Connection, id: UnitId, lo: i64, hi: i64) -> rusqlite::Result<bool> {
    let (kind, key, sub) = id.parts();
    let current: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM split_units WHERE kind = ?1 AND key = ?2 AND sub = ?3 \
         AND body IS NULL AND seq > ?4 AND seq <= ?5)",
        params![kind, key, sub, lo, hi],
        |r| r.get(0),
    )?;
    if current {
        codec::delete_rows(conn, id)?;
    }
    let delete = |table: &str| {
        conn.prepare_cached(&format!(
            "DELETE FROM {table} WHERE kind = ?1 AND key = ?2 AND sub = ?3 \
             AND seq > ?4 AND seq <= ?5"
        ))?
        .execute(params![kind, key, sub, lo, hi])
    };
    delete("split_unit_ancestors")?;
    Ok(delete("split_units")? > 0)
}

/// Selects the copies of instance `?1` and of everything that descends from it.
pub(super) const BELONGS: &str = "instance_key = ?1 OR (kind, key, sub, seq) IN \
    (SELECT kind, key, sub, seq FROM split_unit_ancestors WHERE ancestor = ?1)";

/// The newest removal version applied to this segment.
pub(super) fn removed_version(conn: &Connection) -> rusqlite::Result<u64> {
    get(conn, "split_meta", "removed_version").map(|v| v as u64)
}

/// Selects the copies that descend from `?1`.
const DESCENDS: &str = "(kind, key, sub, seq) IN \
                        (SELECT kind, key, sub, seq FROM split_unit_ancestors WHERE ancestor = ?1)";

pub(super) fn units_where(
    conn: &Connection,
    filter: &str,
    args: &[i64],
) -> rusqlite::Result<Vec<(UnitId, i64)>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT kind, key, sub, seq FROM split_units WHERE {filter}"
    ))?;
    let found = stmt
        .query_map(rusqlite::params_from_iter(args), |r| {
            Ok((
                UnitId::from_parts(r.get(0)?, r.get(1)?, r.get(2)?),
                r.get(3)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    settle(&stmt)?;
    Ok(found)
}

fn create_segment_schema(conn: &Connection) -> Result<(), HistoryError> {
    create_fresh_schema(conn)?;
    conn.execute_batch(UNITS_DDL)?;
    Ok(())
}

impl SqliteHistory {
    /// The files are next to one node's hot store.
    pub const PLACEMENT: Placement = Placement::PerNode;
}

impl HistoryStore for SqliteHistory {
    fn placement(&self) -> Placement {
        Self::PLACEMENT
    }

    fn bind(&self, store_id: i64) {
        self.owner.store(store_id, Ordering::Release);
    }

    fn segment_owner(&self, id: u64) -> Result<i64, HistoryError> {
        Ok(self.open_any_segment(id)?.1)
    }

    fn hand_off(
        &self,
        batch: &Batch,
        _version: u64,
        release: &mut dyn FnMut() -> Result<bool, HistoryError>,
    ) -> Result<HandOff, HistoryError> {
        let _w = self.lock();
        let mut conn = self.open_segment(batch.segment)?;
        self.stage(&mut conn, batch)?;
        Ok(if release()? {
            HandOff::Released
        } else {
            HandOff::Refused
        })
    }

    fn discard_unreleased(&self, id: u64, committed_seq: u64) -> Result<(), HistoryError> {
        let _w = self.lock();
        let mut conn = self.open_segment(id)?;
        let tx = conn.transaction()?;
        for (unit, seq) in units_where(&tx, "seq > ?1", &[committed_seq as i64])? {
            delete_copies(&tx, unit, seq - 1, seq)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn create_segment(&self, id: u64, now_ms: i64) -> Result<(), HistoryError> {
        let _w = self.lock();
        let store_id = self.owner.load(Ordering::Acquire);
        let path = self.segment_path(id);
        // Built under another name, so a file with a segment's name is whole.
        // Always the same one (no segment is 0): what a failed attempt left is
        // replaced by the next, which has another number.
        let tmp = self.segment_path(0).with_extension("new");
        self.remove_files(&tmp)?;
        let conn = Connection::open(&tmp)?;
        // Each of the hundreds of schema statements commits. The finished file
        // is synced as a whole below, before it gets its name.
        conn.pragma_update(None, "synchronous", "OFF")?;
        create_segment_schema(&conn)?;
        put(&conn, "split_meta", SEGMENT, id as i64)?;
        put(&conn, "split_meta", "store_id", store_id)?;
        put(&conn, "split_meta", "opened_ms", now_ms)?;
        drop(conn);
        sync_file(&tmp)
            .and_then(|()| std::fs::rename(&tmp, &path))
            .map_err(|e| HistoryError::Database(format!("create {}: {e}", path.display())))?;
        self.sync_dir()?;
        open_existing(&path)?.pragma_update(None, "journal_mode", "WAL")?;
        Ok(())
    }

    fn new_segment_bytes(&self) -> Result<u64, HistoryError> {
        static EMPTY: OnceLock<u64> = OnceLock::new();
        if let Some(bytes) = EMPTY.get() {
            return Ok(*bytes);
        }
        let conn = Connection::open_in_memory()?;
        create_segment_schema(&conn)?;
        let pragma = |name| conn.pragma_query_value(None, name, |r| r.get::<_, i64>(0));
        let file = (pragma("page_count")? * pragma("page_size")?) as u64;
        // Its journal, and the log and the shared memory beside it.
        Ok(*EMPTY.get_or_init(|| file + (128 << 10)))
    }

    fn announce_drop(&self, id: u64, expired: &[Expired]) -> Result<(), HistoryError> {
        let _w = self.lock();
        if let Some(mut conn) = self.open_ledger(true)? {
            let tx = conn.transaction()?;
            tx.execute("INSERT OR IGNORE INTO dropping VALUES (?1)", [id as i64])?;
            for e in expired {
                super::hot::put_expired(&tx, "expired", e)?;
            }
            tx.commit()?;
        }
        Ok(())
    }

    fn drop_segment(&self, id: u64) -> Result<(), HistoryError> {
        let _w = self.lock();
        self.remove_files(&self.segment_path(id))?;
        if let Some(conn) = self.open_ledger(false)? {
            conn.execute("DELETE FROM dropping WHERE id = ?1", [id as i64])?;
        }
        Ok(())
    }

    fn segment_size(&self, id: u64) -> Result<SegmentSize, HistoryError> {
        super::split::count("file size read");
        let path = self.segment_path(id);
        let main = std::fs::metadata(&path).map_err(|e| self.unreadable(id, e))?;
        let mut wal = path.into_os_string();
        wal.push("-wal");
        Ok(SegmentSize {
            content: main.len(),
            log: std::fs::metadata(wal).map_or(0, |m| m.len()),
        })
    }

    fn instance_keys(&self, id: u64, committed_seq: u64) -> Result<Vec<Key>, HistoryError> {
        let conn = self.open_segment(id)?;
        let keys = conn
            .prepare("SELECT DISTINCT instance_key FROM split_units WHERE seq <= ?1")?
            .query_map([committed_seq as i64], |r| {
                r.get::<_, i64>(0).map(|k| k as Key)
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(keys)
    }

    fn end_after(
        &self,
        id: u64,
        committed_seq: u64,
        end_ms: i64,
    ) -> Result<Option<i64>, HistoryError> {
        let conn = self.open_segment(id)?;
        Ok(conn
            .prepare(
                // Older files have the time of the consumption with a correlation.
                "SELECT CASE WHEN end_ms > 0 AND kind = 0 THEN end_ms ELSE ?3 END \
                 FROM split_units INDEXED BY idx_split_units_seq \
                 WHERE seq <= ?1 AND (end_ms > ?2 OR end_ms <= 0 OR kind <> 0) \
                 ORDER BY seq DESC LIMIT 1",
            )?
            .query_row(
                rusqlite::params![committed_seq as i64, end_ms, i64::MAX],
                |r| r.get(0),
            )
            .optional()?)
    }

    fn newest_end(&self, id: u64, committed_seq: u64) -> Result<Option<i64>, HistoryError> {
        let conn = self.open_segment(id)?;
        Ok(conn.query_row(
            "SELECT MAX(end_ms) FROM split_units WHERE seq <= ?1 AND end_ms > 0",
            [committed_seq as i64],
            |r| r.get(0),
        )?)
    }

    fn confirmed_log_bound(&self) -> Result<(u64, u64), HistoryError> {
        let _w = self.lock();
        let Some(conn) = self.open_ledger(false)? else {
            return Ok((0, 0));
        };
        let num = |k: &str| get(&conn, "ledger", k).map(|v| v as u64);
        Ok((num("committed_seq")?, num("log_bound")?))
    }

    fn confirm(&self, own: &Ownership) -> Result<(), HistoryError> {
        let _w = self.lock();
        let Some(mut conn) = self.open_ledger(true)? else {
            return Ok(());
        };
        let tx = conn.transaction()?;
        for (k, v) in [
            ("store_id", own.store_id),
            ("epoch", own.epoch as i64),
            ("version", own.version as i64),
            ("confirmations", own.confirmations as i64),
            ("committed_seq", own.committed_seq as i64),
            ("next_seq", own.next_seq as i64),
            ("next_segment", own.next_segment as i64),
            ("cursor", own.cursor as i64),
            ("high_position", own.high_position as i64),
            ("safe_position", own.safe_position as i64),
            ("log_bound", own.log_bound as i64),
            (super::hot::INCOMPLETE, i64::from(own.incomplete)),
        ] {
            put(&tx, "ledger", k, v)?;
        }
        tx.execute("DELETE FROM segments", [])?;
        for s in &own.segments {
            // Still listed: a drop that was announced did not happen.
            if tx.execute("DELETE FROM dropping WHERE id = ?1", [s.id as i64])? > 0 {
                tx.execute("DELETE FROM expired WHERE segment = ?1", [s.id as i64])?;
            }
            tx.execute(
                "INSERT INTO segments VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    s.id as i64,
                    s.sealed,
                    s.opened_ms,
                    s.units as i64,
                    s.bytes as i64,
                    s.min_key,
                    s.max_key,
                    s.last_seq as i64,
                    s.applied as i64
                ],
            )?;
        }
        tx.execute("DELETE FROM purges", [])?;
        for p in &own.purges {
            let (kind, key, sub) = p.id.parts();
            tx.execute(
                "INSERT INTO purges VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    kind,
                    key,
                    sub,
                    p.upto_seq as i64,
                    p.version as i64,
                    p.reason == PurgeReason::Recalled
                ],
            )?;
        }
        for k in &own.revoked_tombstones {
            tx.execute("DELETE FROM tombstones WHERE key = ?1", [*k as i64])?;
        }
        for (k, v) in &own.tombstones {
            // Again when it was revoked and deleted since the last time.
            tx.execute(
                "INSERT OR REPLACE INTO tombstones VALUES (?1, ?2)",
                params![*k as i64, *v as i64],
            )?;
        }
        for e in &own.expired {
            super::hot::put_expired(&tx, "expired", e)?;
        }
        tx.execute("DELETE FROM answers", [])?;
        for a in &own.answers {
            put_answer(&tx, "answers", a)?;
        }
        tx.execute("DELETE FROM answers_out", [])?;
        for a in &own.unsent {
            put_unsent(&tx, "answers_out", a)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn confirmed(&self) -> Result<Option<Ownership>, HistoryError> {
        let _w = self.lock();
        let Some(conn) = self.open_ledger(false)? else {
            return Ok(None);
        };
        let num = |k: &str| get(&conn, "ledger", k);
        if num("store_id")? == 0 {
            return Ok(None);
        }
        let dropping: Vec<i64> = conn
            .prepare("SELECT id FROM dropping")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let segments: Vec<Segment> = conn
            .prepare("SELECT * FROM segments ORDER BY id")?
            .query_map([], segment_row)?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Some(Ownership {
            store_id: num("store_id")?,
            epoch: num("epoch")? as u64,
            version: num("version")? as u64,
            confirmations: num("confirmations")? as u64,
            committed_seq: num("committed_seq")? as u64,
            next_seq: num("next_seq")? as u64,
            next_segment: num("next_segment")? as u64,
            cursor: num("cursor")? as u64,
            high_position: num("high_position")? as u64,
            safe_position: num("safe_position")? as u64,
            log_bound: num("log_bound")? as u64,
            incomplete: num(super::hot::INCOMPLETE)? != 0,
            segments: segments
                .into_iter()
                .filter(|s| !dropping.contains(&(s.id as i64)))
                .collect(),
            purges: conn
                .prepare("SELECT * FROM purges")?
                .query_map([], purge_row)?
                .collect::<rusqlite::Result<_>>()?,
            tombstones: conn
                .prepare("SELECT key, version FROM tombstones")?
                .query_map([], |r| {
                    Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64))
                })?
                .collect::<rusqlite::Result<_>>()?,
            revoked_tombstones: Vec::new(),
            expired: conn
                .prepare("SELECT * FROM expired")?
                .query_map([], expired_row)?
                .collect::<rusqlite::Result<_>>()?,
            answers: answers(&conn, "answers")?,
            unsent: unsent(&conn, "answers_out")?,
        }))
    }

    fn apply_removals(&self, own: &Ownership, id: u64) -> Result<(), HistoryError> {
        let _w = self.lock();
        let mut conn = self.open_segment(id)?;
        let tx = conn.transaction()?;
        let mut removed = false;
        for p in &own.purges {
            removed |= delete_copies(&tx, p.id, -1, p.upto_seq as i64)?;
        }
        for k in own.tombstones.keys() {
            let doomed = units_where(&tx, BELONGS, &[*k as i64])?;
            for (unit, seq) in doomed {
                removed |= delete_copies(&tx, unit, seq - 1, seq)?;
            }
        }
        if removed {
            put(&tx, "split_meta", "removed_version", own.version as i64)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn attribute(
        &self,
        id: u64,
        attributed: &[(
            crate::store::UnattributedCorrelation,
            crate::store::CorrelationDefinition,
        )],
        before_commit: &mut dyn FnMut(&[crate::store::UnattributedCorrelation]),
    ) -> Result<usize, HistoryError> {
        let _w = self.lock();
        let mut conn = self.open_segment(id)?;
        Ok(crate::store::attribute_correlations_in(
            &mut conn,
            attributed,
            false,
            before_commit,
        )?)
    }

    fn existing_segments(&self) -> Result<Vec<u64>, HistoryError> {
        super::split::count("directory listed");
        let dir = if self.dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            &self.dir
        };
        let prefix = format!("{}.", self.stem);
        let mut out: Vec<u64> = std::fs::read_dir(dir)
            .map_err(|e| HistoryError::Database(format!("list {}: {e}", dir.display())))?
            .filter_map(|f| {
                let name = f.ok()?.file_name().into_string().ok()?;
                name.strip_prefix(&prefix)?
                    .strip_suffix(".sqlite")?
                    .parse()
                    .ok()
            })
            .collect();
        out.sort_unstable();
        Ok(out)
    }

    fn describe_segment(&self, id: u64) -> Result<Segment, HistoryError> {
        let bytes = self.segment_bytes(id)?;
        let conn = self.open_segment(id)?;
        check_correlation_rowids(&conn, id)?;
        // An older build made the file: bring its tables up to this schema.
        reconcile_to_schema(&conn)?;
        let mut s = conn.query_row(
            "SELECT COUNT(*), COALESCE(MIN(instance_key), ?1), \
             COALESCE(MAX(instance_key), ?2), \
             (SELECT COALESCE(MAX(seq), 0) FROM split_units) \
             FROM split_units WHERE body IS NULL",
            params![i64::MAX, i64::MIN],
            |r| {
                Ok(Segment {
                    units: r.get::<_, i64>(0)? as u64,
                    min_key: r.get(1)?,
                    max_key: r.get(2)?,
                    last_seq: r.get::<_, i64>(3)? as u64,
                    ..Segment::default()
                })
            },
        )?;
        s.id = id;
        s.bytes = bytes;
        s.opened_ms = get(&conn, "split_meta", "opened_ms")?;
        Ok(s)
    }

    fn view(&self, own: &Ownership, scope: Scope) -> Result<Box<dyn HistoryView>, HistoryError> {
        let mut segments = Vec::new();
        for s in &own.segments {
            let needed = match scope {
                Scope::All => true,
                Scope::Instance(k) => (s.min_key..=s.max_key).contains(&(k as i64)),
                Scope::Segment(id) => s.id == id,
            };
            if !needed {
                continue;
            }
            let conn = self.open_segment(s.id)?;
            let pinned = (|| -> rusqlite::Result<u64> {
                conn.pragma_update(None, "query_only", true)?;
                conn.execute_batch("BEGIN")?;
                // The first read pins the snapshot.
                removed_version(&conn)
            })()
            .map_err(|e| self.unreadable(s.id, e))?;
            if pinned > own.version {
                return Err(HistoryError::Stale);
            }
            segments.push(conn);
        }
        Ok(Box::new(SqliteView { segments }))
    }

    fn open_source(&self, id: u64) -> Result<Connection, HistoryError> {
        self.open_segment(id)
    }

    fn local_files(&self, listed: &[Segment]) -> Vec<(String, PathBuf)> {
        let mut out = vec![(".history.ledger.sqlite".to_string(), self.ledger_path())];
        out.extend(
            listed
                .iter()
                .map(|s| (format!(".history.{}.sqlite", s.id), self.segment_path(s.id))),
        );
        out
    }

    fn has_room(&self, bytes: u64) -> Result<bool, HistoryError> {
        Ok((self.free_space)().is_none_or(|free| free >= bytes.saturating_add(self.reserve)))
    }
}

/// A `segments` row, in the ledger and in the hot store.
pub(super) fn segment_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Segment> {
    Ok(Segment {
        id: r.get::<_, i64>(0)? as u64,
        sealed: r.get(1)?,
        opened_ms: r.get(2)?,
        units: r.get::<_, i64>(3)? as u64,
        bytes: r.get::<_, i64>(4)? as u64,
        min_key: r.get(5)?,
        max_key: r.get(6)?,
        last_seq: r.get::<_, i64>(7)? as u64,
        applied: r.get::<_, i64>(8)? as u64,
    })
}

/// A `purges` row, in the ledger and in the hot store.
pub(super) fn purge_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Purge> {
    Ok(Purge {
        id: UnitId::from_parts(r.get(0)?, r.get(1)?, r.get(2)?),
        upto_seq: r.get::<_, i64>(3)? as u64,
        version: r.get::<_, i64>(4)? as u64,
        reason: if r.get(5)? {
            PurgeReason::Recalled
        } else {
            PurgeReason::Retracted
        },
    })
}

/// An `expired` row, in the ledger and in the hot store.
pub(super) fn expired_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Expired> {
    Ok(Expired {
        id: UnitId::from_parts(r.get(0)?, r.get(1)?, r.get(2)?),
        segment: r.get::<_, i64>(3)? as u64,
        revision: r.get::<_, i64>(4)? as u64,
        version: r.get::<_, i64>(5)? as u64,
        revoked: r.get(6)?,
    })
}

/// An `answers` row, in the ledger and in the hot store.
pub(super) fn answer_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<CorrelationAnswer> {
    Ok(CorrelationAnswer {
        message_key: r.get::<_, i64>(0)? as u64,
        subscription_key: r.get::<_, i64>(1)? as u64,
        instance_key: r.get::<_, i64>(2)? as u64,
        definition: r.get(3)?,
        ancestors: split_keys(&r.get::<_, String>(4)?),
    })
}

/// All of `table`, which has the columns of `answers`.
pub(super) fn answers(conn: &Connection, table: &str) -> rusqlite::Result<Vec<CorrelationAnswer>> {
    conn.prepare_cached(&format!("SELECT * FROM {table}"))?
        .query_map([], answer_row)?
        .collect()
}

/// Writes one row [`answers`] reads.
pub(super) fn put_answer(
    conn: &Connection,
    table: &str,
    a: &CorrelationAnswer,
) -> rusqlite::Result<()> {
    conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO {table} VALUES (?1,?2,?3,?4,?5)"
    ))?
    .execute(params![
        a.message_key as i64,
        a.subscription_key as i64,
        a.instance_key as i64,
        a.definition,
        join_keys(&a.ancestors)
    ])?;
    Ok(())
}

/// All of `table`, which has the columns of `answers_out`.
pub(super) fn unsent(conn: &Connection, table: &str) -> rusqlite::Result<Vec<UnsentAnswer>> {
    conn.prepare_cached(&format!("SELECT * FROM {table}"))?
        .query_map([], |r| {
            Ok(UnsentAnswer {
                answer: answer_row(r)?,
                position: r.get::<_, i64>(5)? as u64,
                exact: r.get(6)?,
            })
        })?
        .collect()
}

/// Writes one row [`unsent`] reads.
pub(super) fn put_unsent(conn: &Connection, table: &str, u: &UnsentAnswer) -> rusqlite::Result<()> {
    conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO {table} VALUES (?1,?2,?3,?4,?5,?6,?7)"
    ))?
    .execute(params![
        u.answer.message_key as i64,
        u.answer.subscription_key as i64,
        u.answer.instance_key as i64,
        u.answer.definition,
        join_keys(&u.answer.ancestors),
        u.position as i64,
        u.exact
    ])?;
    Ok(())
}

struct SqliteView {
    segments: Vec<Connection>,
}

const HELD: &str = "SELECT kind, key, sub, seq, instance_key, epoch, revision, created, \
                    definition FROM split_units";

pub(super) fn held(
    conn: &Connection,
    filter: &str,
    args: &[i64],
) -> rusqlite::Result<Vec<HeldUnit>> {
    let mut out: Vec<HeldUnit> = conn
        .prepare_cached(&format!("{HELD} {filter}"))?
        .query_map(rusqlite::params_from_iter(args), |r| {
            Ok(HeldUnit {
                id: UnitId::from_parts(r.get(0)?, r.get(1)?, r.get(2)?),
                seq: r.get::<_, i64>(3)? as u64,
                instance_key: r.get::<_, i64>(4)? as u64,
                ancestors: Vec::new(),
                epoch: r.get::<_, i64>(5)? as u64,
                revision: r.get::<_, i64>(6)? as u64,
                created: r.get::<_, i64>(7)? as u64,
                definition: r.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut ancestors = conn.prepare_cached(
        "SELECT ancestor FROM split_unit_ancestors \
         WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND seq = ?4 ORDER BY ancestor",
    )?;
    for u in &mut out {
        let (kind, key, sub) = u.id.parts();
        u.ancestors = ancestors
            .query_map([kind, key, sub, u.seq as i64], |r| {
                r.get::<_, i64>(0).map(|k| k as u64)
            })?
            .collect::<rusqlite::Result<_>>()?;
    }
    Ok(out)
}

impl HistoryView for SqliteView {
    fn units(&self) -> Result<Vec<HeldUnit>, HistoryError> {
        let mut out = Vec::new();
        for conn in &self.segments {
            out.extend(held(conn, "ORDER BY kind, key, sub, seq", &[])?);
        }
        Ok(out)
    }

    fn batches(&self, after: u64, last: u64, limit: usize) -> Result<Vec<HeldUnit>, HistoryError> {
        let mut out = Vec::new();
        for conn in &self.segments {
            out.extend(held(
                conn,
                "WHERE seq > ?1 AND seq <= (SELECT MAX(seq) FROM (SELECT seq FROM split_units \
                 WHERE seq > ?1 AND seq <= ?2 ORDER BY seq LIMIT ?3)) ORDER BY seq",
                &[after as i64, last as i64, limit as i64],
            )?);
        }
        // Each segment gave its own next batches: keep what no segment is
        // still missing a part of.
        out.sort_by_key(|h| h.seq);
        if let Some(upto) = out.get(limit.saturating_sub(1)).map(|h| h.seq) {
            out.retain(|h| h.seq <= upto);
        }
        Ok(out)
    }

    fn find(&self, id: UnitId) -> Result<Vec<HeldUnit>, HistoryError> {
        let (kind, key, sub) = id.parts();
        let mut out = Vec::new();
        for conn in &self.segments {
            out.extend(held(
                conn,
                "WHERE kind = ?1 AND key = ?2 AND sub = ?3",
                &[kind, key, sub],
            )?);
        }
        Ok(out)
    }

    fn descendants(&self, ancestor: Key) -> Result<Vec<HeldUnit>, HistoryError> {
        let mut out = Vec::new();
        for conn in &self.segments {
            out.extend(held(
                conn,
                &format!("WHERE {DESCENDS}"),
                &[ancestor as i64],
            )?);
        }
        Ok(out)
    }

    fn rows(
        &self,
        table: &str,
        narrow: Option<&Narrow>,
        visit: &mut dyn FnMut(HeldUnit, TableRows) -> Result<(), HistoryError>,
    ) -> Result<(), HistoryError> {
        let Some((_, owner)) = PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .find(|(t, _)| *t == table)
        else {
            return Ok(());
        };
        let (filter, values) = match narrow {
            Some((column, values)) => (
                format!("WHERE {column} IN ({})", vec!["?"; values.len()].join(",")),
                values.as_slice(),
            ),
            None => (String::new(), Default::default()),
        };
        for conn in &self.segments {
            let keys: Vec<i64> = conn
                .prepare_cached(&format!("SELECT DISTINCT {owner} FROM {table} {filter}"))?
                .query_map(rusqlite::params_from_iter(values), |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            for key in keys {
                let current = "WHERE kind = 0 AND key = ?1 AND body IS NULL";
                for h in held(conn, current, &[key])? {
                    if let Some(rows) = codec::read_table(conn, h.id, table)? {
                        visit(h, rows)?;
                    }
                }
            }
            // The few copies a newer batch replaced are not in the tables.
            for h in held(conn, "WHERE kind = 0 AND body IS NOT NULL", &[])? {
                let unit = self.read(h.id, h.seq)?;
                let rows = unit.into_iter().flat_map(|u| u.rows);
                for rows in rows.filter(|t| t.table == table) {
                    visit(h.clone(), rows)?;
                }
            }
        }
        Ok(())
    }

    fn read(&self, id: UnitId, seq: u64) -> Result<Option<Unit>, HistoryError> {
        let (kind, key, sub) = id.parts();
        for conn in &self.segments {
            let Some(h) = held(
                conn,
                "WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND seq = ?4",
                &[kind, key, sub, seq as i64],
            )?
            .pop() else {
                continue;
            };
            let (end_ms, body): (i64, Option<Vec<u8>>) = conn.query_row(
                "SELECT end_ms, body FROM split_units \
                 WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND seq = ?4",
                params![kind, key, sub, seq as i64],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            return Ok(Some(Unit {
                id,
                instance_key: h.instance_key,
                ancestors: h.ancestors,
                epoch: h.epoch,
                revision: h.revision,
                created: h.created,
                end_ms,
                definition: h.definition,
                rows: match body {
                    Some(b) => codec::decode(&b)?,
                    None => codec::read_rows(conn, id)?,
                },
            }));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod split_keys_tests {
    use super::{join_keys, split_keys};

    #[test]
    fn split_keys_accepts_signed_sqlite_integers() {
        let big = (5000u64 << 51) | 7;
        let signed = big as i64;
        assert!(signed < 0, "partition 5000 keys are negative as i64");
        assert_eq!(split_keys(&format!("1,{signed}")), vec![1, big]);
        assert_eq!(split_keys(&join_keys(&[1, big])), vec![1, big]);
    }
}
