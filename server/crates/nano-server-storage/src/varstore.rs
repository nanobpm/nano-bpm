//! An authoritative, boot-surviving durable store for process-instance variables.
//!
//! This is the persistence tier that lets snapshots become **control-only**
//! (lean). A periodic engine snapshot otherwise has to serialize every resident
//! instance's variable payload — multi-GB under a large active backlog — and the
//! resulting file `sync_all` (tens of seconds) starves the journal fsync, driving
//! the phase-B tail latency. Moving variables into this store lets the snapshot
//! carry just the control state (jobs, timers, scopes, tokens), so the snapshot
//! file shrinks to the working-set skeleton and its fsync stops competing.
//!
//! Unlike [`crate::varspill::VarSpillStore`] — a *derived, destructive* cache
//! whose rows are taken on rehydration (and only retained across a restart for
//! legacy placeholder-snapshot recovery, #1331) — this store is
//! **authoritative**: it survives a restart and is the source recovery reads to
//! restore variables the lean snapshot omitted. It is written incrementally at
//! each snapshot checkpoint from the engine's dirty-var set (the instances whose
//! variables changed since the last checkpoint), not per event, so the hot
//! single-writer engine thread never touches SQLite; only an off-thread batch
//! does, at snapshot cadence.
//!
//! ## Consistency contract with recovery
//! Each [`checkpoint`](VarStore::checkpoint) upserts the changed instances'
//! *whole* current maps, deletes forgotten (terminal) instances, and records the
//! partition's event `position` — all in one transaction. Because the store
//! accumulates (it is never wiped) it therefore holds the exact current variable
//! map for *every live instance* as of the recorded position. A lean snapshot at
//! that same position can then be rehydrated by [`load_all`](VarStore::load_all)
//! plus a replay of the journal tail past the position (which re-applies any
//! newer creates / variable merges). Position and contents commit together, so
//! they always agree with each other.
//!
//! ## Power loss
//! A commit at `synchronous=NORMAL` survives a process kill, but a power loss can
//! roll it back. The periodic checkpoint commits at NORMAL and then publishes its
//! snapshot, so a power loss can leave a snapshot NEWER than this store. Recovery
//! does not notice: it starts replay at the snapshot's boundary, so the journal
//! events before it, though retained, do not restore the lost variables. That is
//! a known limit (<https://github.com/nanobpm/nano-bpm/issues/4561>).
//!
//! An adopted Raft base does not have it: the journal never held its variables,
//! so they are committed through
//! [`checkpoint_durable`](VarStore::checkpoint_durable) before its snapshot is
//! published.

// Phase 1 scaffolding: the public API (open/checkpoint/position/load_all/…) is
// exercised by unit tests now and wired into the snapshot maintenance + recovery
// paths in later phases (behind NANOBPMN_LEAN_SNAPSHOT). Remove this allow once
// those call sites land.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use nanobpmn_engine_core::{Key, Value};
use rusqlite::{Connection, OptionalExtension, params};

/// The on-disk schema version. Bump when the row/serialization format changes so
/// an incompatible store is discarded (and repopulated from the next full
/// checkpoint) rather than misread.
const SCHEMA_VERSION: i64 = 1;

/// A SQLite-backed authoritative `instance key -> variables` map plus a
/// per-partition event position cursor.
pub struct VarStore {
    conn: Mutex<Connection>,
    /// A read-only connection to the same file, used only by [`VarPin`]
    /// reads (#3807): the off-actor snapshot writer reads every captured
    /// payload, and on `conn` it serialised with the engine actor's spills and
    /// rehydrations for the whole capture. `None` for an in-memory store (a
    /// second connection cannot see it), which reads through `conn`.
    reader: Option<Mutex<Connection>>,
    /// Per-partition pending-spill watermark recorded by
    /// [`mark_capture`](VarStore::mark_capture) when a lean checkpoint captures
    /// its control-only snapshot, and consumed by the following
    /// [`checkpoint`](VarStore::checkpoint) (#1487).
    captured: Mutex<BTreeMap<u64, i64>>,
    /// Capture-bound read views of every live [`VarPin`] (#1893). Lock order:
    /// `views` then `conn`, so a preserve-then-overwrite is atomic with
    /// respect to pin reads.
    views: Mutex<VarViews>,
    /// Test-only seam (#3807): runs in [`VarPin::try_get`] between the live
    /// read and the preserved-payload check, with the key, so a test can land
    /// a write in that window.
    #[cfg(test)]
    after_live_read: Mutex<Option<AfterLiveRead>>,
    /// Test-only seam: `PRAGMA synchronous` as read inside each checkpoint
    /// transaction, just before its commit.
    #[cfg(test)]
    commit_synchronous: Mutex<Vec<i64>>,
}

#[cfg(test)]
type AfterLiveRead = Box<dyn Fn(Key) + Send>;

/// The live [`VarPin`] views, by pin id (#1893).
#[derive(Default)]
struct VarViews {
    views: Vec<(u64, Arc<Mutex<VarView>>)>,
    next_id: u64,
}

/// A capture's scope plus its copy-on-write side table (#1893): the current
/// payload (raw JSON, or `None` when absent) each scoped key held **at
/// capture**, recorded the first time a write changes what
/// [`VarStore::try_get`] returns for it. A key with no entry is unchanged
/// since capture. Bounded: at most one row per captured key.
#[derive(Default)]
struct VarView {
    scope: BTreeSet<Key>,
    rows: BTreeMap<Key, Option<String>>,
}

impl VarViews {
    /// Records, in every live view whose scope holds it and that has not yet
    /// recorded it, the current payload of each of `keys` — before a write
    /// changes it. Must run with `conn` locked, under the `views` lock.
    fn preserve_before_write(
        &self,
        conn: &Connection,
        keys: impl IntoIterator<Item = Key>,
    ) -> rusqlite::Result<()> {
        if self.views.is_empty() {
            return Ok(());
        }
        for key in keys {
            let mut current: Option<Option<String>> = None;
            for (_, view) in &self.views {
                let mut view = view.lock().unwrap_or_else(|e| e.into_inner());
                if !view.scope.contains(&key) || view.rows.contains_key(&key) {
                    continue;
                }
                let row = match &current {
                    Some(row) => row.clone(),
                    None => {
                        let row = VarStore::select_current(conn, key)?;
                        current = Some(row.clone());
                        row
                    }
                };
                view.rows.insert(key, row);
            }
        }
        Ok(())
    }

    fn any_live(&self) -> bool {
        !self.views.is_empty()
    }
}

/// A capture-bound stable read view of a [`VarStore`] (#1893), the lean-mode
/// counterpart of [`crate::varspill::RowPin`].
///
/// A streaming snapshot captures the spilled flags on the engine thread, then
/// resolves the matching payloads off-thread while commands keep applying. A
/// captured instance that is rehydrated, mutated and re-spilled meanwhile
/// would make [`VarStore::try_get`] return the NEWER payload, pairing it with
/// the capture's older applied index. While a pin is alive, every write that
/// changes a scoped key's current payload (`put_current`, `checkpoint`,
/// `discard_pending`) first copies the as-of-capture payload into the pin's
/// side table, so [`VarPin::try_get`] returns the payload as of the capture.
///
/// Copies of a pin share its view; the view is freed when the last copy drops.
#[derive(Clone)]
#[must_use = "the pin preserves the captured payloads only while it is held"]
pub struct VarPin {
    inner: Arc<VarPinInner>,
}

struct VarPinInner {
    store: Arc<VarStore>,
    id: u64,
    view: Arc<Mutex<VarView>>,
}

impl Drop for VarPinInner {
    fn drop(&mut self) {
        let mut views = self.store.views.lock().unwrap_or_else(|e| e.into_inner());
        views.views.retain(|(id, _)| *id != self.id);
    }
}

impl VarPin {
    /// Whether this pin was taken on `store`.
    pub fn pins(&self, store: &VarStore) -> bool {
        std::ptr::eq(&*self.inner.store, store)
    }

    /// [`VarStore::try_get`] as of this pin's capture: the preserved payload
    /// if it changed since, else the live one.
    ///
    /// Takes neither `views` nor `conn` (#3807): the live payload is read on
    /// the store's read-only connection, and only then are the preserved
    /// payloads checked. Every write records its pre-image in the view before
    /// it commits, so if the live read saw a newer payload, the later check
    /// finds the pre-image and returns it.
    pub fn try_get(&self, key: Key) -> rusqlite::Result<Option<BTreeMap<String, Value>>> {
        let store = &self.inner.store;
        // A pre-image, once recorded, stays for the life of the view.
        let json = match self.preserved(key) {
            Some(row) => row,
            None => {
                let live = store.read_live(key)?;
                #[cfg(test)]
                if let Some(hook) = store
                    .after_live_read
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                {
                    hook(key);
                }
                self.preserved(key).unwrap_or(live)
            }
        };
        json.map(|j| crate::varspill::decode(&j)).transpose()
    }

    /// The pre-image of `key` recorded for this capture, if its payload
    /// changed since the capture.
    fn preserved(&self, key: Key) -> Option<Option<String>> {
        self.inner
            .view
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .rows
            .get(&key)
            .cloned()
    }
}

/// Whether lean (control-only) snapshots backed by the authoritative
/// [`VarStore`] are enabled, from `NANOBPMN_LEAN_SNAPSHOT` (default off).
/// Only the bounded-disk segmented multi-partition paths honour it.
pub fn lean_snapshot_enabled() -> bool {
    matches!(
        std::env::var("NANOBPMN_LEAN_SNAPSHOT")
            .unwrap_or_default()
            .trim(),
        "1" | "true" | "on" | "yes"
    )
}

/// The interval between truncating WAL checkpoints of the durable var-store,
/// from `NANOBPMN_VARSTORE_WAL_CHECKPOINT_SECS` (default 30s; `0`/`off` disables).
/// Bounds the `-wal` file's disk growth under a sustained write load (see
/// [`VarStore::checkpoint_wal`]). Driven from the maintenance loop, never the hot
/// engine thread.
pub fn wal_checkpoint_interval() -> Option<std::time::Duration> {
    match std::env::var("NANOBPMN_VARSTORE_WAL_CHECKPOINT_SECS") {
        Ok(v) => {
            let t = v.trim();
            if matches!(t.to_ascii_lowercase().as_str(), "off" | "none" | "false") {
                return None;
            }
            match t.parse::<u64>() {
                Ok(0) => None,
                Ok(secs) => Some(std::time::Duration::from_secs(secs)),
                Err(_) => Some(std::time::Duration::from_secs(30)),
            }
        }
        Err(_) => Some(std::time::Duration::from_secs(30)),
    }
}

/// How durable a checkpoint's commit is when it returns.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitSync {
    /// Survives a process kill. A power loss may roll it back whole.
    Normal,
    /// Survives a power loss.
    Full,
}

impl VarStore {
    /// Opens (creating if absent) the authoritative variable store at `path`, or
    /// an in-memory store when `path` is `None` (tests / ephemeral runs).
    ///
    /// Crucially — and unlike the spill cache — this **does not** wipe existing
    /// rows: the store is durable across restarts. A schema-version mismatch is
    /// the one case where the tables are dropped and recreated empty (the format
    /// changed, so old rows are unreadable); recovery then falls back to a full
    /// snapshot until the next checkpoint repopulates the store.
    pub fn open(path: Option<&Path>) -> rusqlite::Result<Self> {
        let conn = match path {
            Some(p) => Connection::open(p)?,
            None => Connection::open_in_memory()?,
        };
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS schema (version INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS vars (key INTEGER PRIMARY KEY, vars TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS position (partition INTEGER PRIMARY KEY, pos INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS pending (seq INTEGER PRIMARY KEY AUTOINCREMENT, partition INTEGER NOT NULL, key INTEGER NOT NULL, vars TEXT NOT NULL);
             CREATE INDEX IF NOT EXISTS pending_key ON pending (key, seq);
             -- Every pending-table query is partition-scoped (the capture
             -- watermark, promotion, and cleanup all filter `partition = ?`
             -- with a `seq` bound). Without this index a capture on one
             -- partition scans every other partition's pending rows while
             -- holding the shared connection mutex (#1575 review).
             CREATE INDEX IF NOT EXISTS pending_partition_seq ON pending (partition, seq);",
        )?;
        let version: Option<i64> = conn
            .query_row("SELECT version FROM schema LIMIT 1", [], |r| r.get(0))
            .optional()?;
        match version {
            Some(v) if v == SCHEMA_VERSION => {}
            Some(_) => {
                // Incompatible format: discard and recreate empty.
                conn.execute_batch(
                    "DELETE FROM vars; DELETE FROM position; DELETE FROM pending; DELETE FROM schema;",
                )?;
                conn.execute(
                    "INSERT INTO schema (version) VALUES (?1)",
                    params![SCHEMA_VERSION],
                )?;
            }
            None => {
                conn.execute(
                    "INSERT INTO schema (version) VALUES (?1)",
                    params![SCHEMA_VERSION],
                )?;
            }
        }
        // Opened after the schema and WAL mode are in place (#3807).
        let reader = match path {
            Some(p) => Some(Mutex::new(Connection::open_with_flags(
                p,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?)),
            None => None,
        };
        Ok(Self {
            conn: Mutex::new(conn),
            reader,
            captured: Mutex::new(BTreeMap::new()),
            views: Mutex::new(VarViews::default()),
            #[cfg(test)]
            after_live_read: Mutex::new(None),
            #[cfg(test)]
            commit_synchronous: Mutex::default(),
        })
    }

    /// Takes a capture-bound stable read view (#1893) over `scope` — every
    /// variable-spilled instance key the capture references. Reads through
    /// the returned [`VarPin`] see each scoped key's payload as of now; keys
    /// outside `scope` read live. See [`VarPin`].
    pub fn pin_view(self: &Arc<Self>, scope: impl IntoIterator<Item = Key>) -> VarPin {
        let view = Arc::new(Mutex::new(VarView {
            scope: scope.into_iter().collect(),
            rows: BTreeMap::new(),
        }));
        let mut views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        let id = views.next_id;
        views.next_id += 1;
        views.views.push((id, Arc::clone(&view)));
        drop(views);
        VarPin {
            inner: Arc::new(VarPinInner {
                store: Arc::clone(self),
                id,
                view,
            }),
        }
    }

    /// [`try_get`](Self::try_get) through `pin` when it was taken on this
    /// store (the payload as of that capture, #1893), else the live payload.
    pub fn try_get_as_of(
        &self,
        key: Key,
        pin: Option<&VarPin>,
    ) -> rusqlite::Result<Option<BTreeMap<String, Value>>> {
        match pin.filter(|p| p.pins(self)) {
            Some(pin) => pin.try_get(key),
            None => self.try_get(key),
        }
    }

    /// The current payload of `key` for a [`VarPin`] read (#3807): on the
    /// read-only connection when file-backed, so it never waits on `conn`.
    /// Its two reads (pending, then checkpointed) run in one read transaction
    /// so a concurrent promotion cannot fall between them.
    fn read_live(&self, key: Key) -> rusqlite::Result<Option<String>> {
        match &self.reader {
            Some(reader) => {
                let mut reader = reader.lock().unwrap_or_else(|e| e.into_inner());
                let tx = reader.transaction()?;
                let row = Self::select_current(&tx, key)?;
                tx.finish()?;
                Ok(row)
            }
            None => {
                let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                Self::select_current(&conn, key)
            }
        }
    }

    /// The raw current payload for `key` — the newest pending spill row, else
    /// the checkpointed row (#1487). The single definition both
    /// [`try_get`](Self::try_get) and the [`VarPin`] views read.
    fn select_current(conn: &Connection, key: Key) -> rusqlite::Result<Option<String>> {
        let pending: Option<String> = conn
            .query_row(
                "SELECT vars FROM pending WHERE key = ?1 ORDER BY seq DESC LIMIT 1",
                params![key as i64],
                |r| r.get(0),
            )
            .optional()?;
        match pending {
            Some(j) => Ok(Some(j)),
            None => conn
                .query_row(
                    "SELECT vars FROM vars WHERE key = ?1",
                    params![key as i64],
                    |r| r.get(0),
                )
                .optional(),
        }
    }

    /// Applies one checkpoint for `partition` in a single transaction: upsert the
    /// current whole variable map of every instance in `upserts`, delete every
    /// key in `forgets` (instances that reached a terminal state and were
    /// evicted), and record `position` (the partition's applied event count that
    /// this checkpoint is current through). Atomicity keeps the recorded position
    /// consistent with the rows it describes.
    pub fn checkpoint(
        &self,
        partition: u64,
        position: u64,
        upserts: &[(Key, &BTreeMap<String, Value>)],
        forgets: &[Key],
    ) -> rusqlite::Result<()> {
        self.checkpoint_with(CommitSync::Normal, partition, position, upserts, forgets)
    }

    /// [`checkpoint`](VarStore::checkpoint), but on return the commit survives a
    /// power loss, not only a process kill. For a caller that then drops the
    /// only other durable copy of these variables: an adopted Raft base's staged
    /// file ([`crate::seglog::publish_base`]).
    pub(crate) fn checkpoint_durable(
        &self,
        partition: u64,
        position: u64,
        upserts: &[(Key, &BTreeMap<String, Value>)],
        forgets: &[Key],
    ) -> rusqlite::Result<()> {
        self.checkpoint_with(CommitSync::Full, partition, position, upserts, forgets)
    }

    fn checkpoint_with(
        &self,
        sync: CommitSync,
        partition: u64,
        position: u64,
        upserts: &[(Key, &BTreeMap<String, Value>)],
        forgets: &[Key],
    ) -> rusqlite::Result<()> {
        let watermark = self
            .captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&partition);
        let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        if views.any_live() {
            // Copy-on-write (#1893): every key whose current payload this
            // checkpoint changes — upserts, forgets, and only those promoted
            // keys whose `select_current` actually moves. Promotion copies the
            // newest deleted row into `vars`, so the current payload is
            // unchanged unless that key's newest pending row is deleted while
            // an older pending row (another partition's) survives and would
            // then shadow `vars`. Preserving every promoted key would copy a
            // whole spilled backlog into RAM for no reason.
            let mut touched: BTreeSet<Key> = upserts.iter().map(|(k, _)| *k).collect();
            touched.extend(forgets.iter().copied());
            if let Some(mark) = watermark {
                touched.extend(Self::pending_keys(
                    &conn,
                    "SELECT DISTINCT p.key FROM pending p \
                     WHERE p.partition = ?1 AND p.seq <= ?2 \
                       AND p.seq = (SELECT MAX(q.seq) FROM pending q WHERE q.key = p.key) \
                       AND EXISTS (SELECT 1 FROM pending r \
                         WHERE r.key = p.key AND NOT (r.partition = ?1 AND r.seq <= ?2))",
                    params![partition as i64, mark],
                )?);
            }
            views.preserve_before_write(&conn, touched)?;
        }
        // The level cannot change inside a transaction, so it is set around it.
        // At FULL the commit syncs the WAL before it returns, or fails.
        if sync == CommitSync::Full {
            conn.execute_batch("PRAGMA synchronous=FULL")?;
        }
        let mut result =
            self.commit_checkpoint(&mut conn, watermark, partition, position, upserts, forgets);
        if sync == CommitSync::Full {
            result = result.and(conn.execute_batch("PRAGMA synchronous=NORMAL"));
        }
        drop(conn);
        drop(views);
        result
    }

    /// The transaction of [`checkpoint_with`](VarStore::checkpoint_with).
    fn commit_checkpoint(
        &self,
        conn: &mut Connection,
        watermark: Option<i64>,
        partition: u64,
        position: u64,
        upserts: &[(Key, &BTreeMap<String, Value>)],
        forgets: &[Key],
    ) -> rusqlite::Result<()> {
        let tx = conn.transaction()?;
        {
            // Promote this partition's spill rows written BEFORE the snapshot
            // capture (#1487): those instances were spilled at the capture, so
            // the drained upserts skip them and the spill row is the state the
            // control-only snapshot at `position` relies on. Newest row per key
            // wins; the explicit upserts below (fresher, resident at capture)
            // then override. Rows written after the capture stay pending.
            if let Some(mark) = watermark {
                tx.prepare_cached(
                    "INSERT OR REPLACE INTO vars (key, vars) \
                     SELECT p.key, p.vars FROM pending p \
                     WHERE p.partition = ?1 AND p.seq <= ?2 AND p.seq = \
                       (SELECT MAX(q.seq) FROM pending q \
                        WHERE q.key = p.key AND q.partition = ?1 AND q.seq <= ?2)",
                )?
                .execute(params![partition as i64, mark])?;
                tx.prepare_cached("DELETE FROM pending WHERE partition = ?1 AND seq <= ?2")?
                    .execute(params![partition as i64, mark])?;
            }
            let mut put =
                tx.prepare_cached("INSERT OR REPLACE INTO vars (key, vars) VALUES (?1, ?2)")?;
            for (key, vars) in upserts {
                let json = serde_json::to_string(vars)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                put.execute(params![*key as i64, json])?;
            }
            let mut del = tx.prepare_cached("DELETE FROM vars WHERE key = ?1")?;
            let mut del_pending = tx.prepare_cached("DELETE FROM pending WHERE key = ?1")?;
            for &key in forgets {
                del.execute(params![key as i64])?;
                del_pending.execute(params![key as i64])?;
            }
            tx.prepare_cached("INSERT OR REPLACE INTO position (partition, pos) VALUES (?1, ?2)")?
                .execute(params![partition as i64, position as i64])?;
        }
        #[cfg(test)]
        self.commit_synchronous
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Self::synchronous(&tx)?);
        tx.commit()
    }

    #[cfg(test)]
    fn synchronous(conn: &Connection) -> rusqlite::Result<i64> {
        conn.query_row("PRAGMA synchronous", [], |r| r.get(0))
    }

    /// Test-only: `PRAGMA synchronous` of every checkpoint commit attempted so
    /// far (1 = NORMAL, 2 = FULL).
    #[cfg(test)]
    pub(crate) fn commit_synchronous(&self) -> Vec<i64> {
        self.commit_synchronous.lock().unwrap().clone()
    }

    /// Test-only: while `on`, SQLite itself refuses every commit on this store.
    #[cfg(test)]
    pub(crate) fn fail_commits(&self, on: bool) {
        let mut conn = self.conn.lock().unwrap();
        conn.commit_hook(on.then_some(|| true)).unwrap();
    }

    /// The keys returned by a single-column `key` query.
    fn pending_keys(
        conn: &Connection,
        sql: &str,
        params: impl rusqlite::Params,
    ) -> rusqlite::Result<Vec<Key>> {
        let mut stmt = conn.prepare_cached(sql)?;
        let rows = stmt.query_map(params, |r| r.get::<_, i64>(0))?;
        let mut keys = Vec::new();
        for row in rows {
            keys.push(row? as Key);
        }
        Ok(keys)
    }

    /// Writes through a single instance's current variable map outside the
    /// checkpoint cycle — used when variable spill evicts an instance's payload
    /// from hot RAM. The row must be durable *before* the payload leaves memory
    /// (the store is the only copy runtime rehydration reads), so spill calls
    /// this at eviction.
    ///
    /// **Durability ordering (#1487).** The spilling command's journal frame
    /// may not be durable yet (a Raft entry is buffered until its barrier), so
    /// this row must never reach the checkpointed map recovery loads: a torn
    /// frame would otherwise leave recovery with variables NEWER than the
    /// recovered journal, and the re-applied entry would double-apply them.
    /// The row is therefore appended to a separate, sequenced `pending` log
    /// that only [`try_get`](VarStore::try_get) reads. It is promoted into the
    /// authoritative map only by the next [`checkpoint`](VarStore::checkpoint)
    /// whose capture ([`mark_capture`](VarStore::mark_capture)) it precedes —
    /// i.e. once the snapshot at that checkpoint's (durable) position depends
    /// on it — and recovery discards whatever is still pending
    /// ([`discard_pending`](VarStore::discard_pending)).
    pub fn put_current(
        &self,
        partition: u64,
        key: Key,
        vars: &BTreeMap<String, Value>,
    ) -> rusqlite::Result<()> {
        let json = serde_json::to_string(vars)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // Copy-on-write for live snapshot captures (#1893).
        views.preserve_before_write(&conn, [key])?;
        conn.execute(
            "INSERT INTO pending (partition, key, vars) VALUES (?1, ?2, ?3)",
            params![partition as i64, key as i64, json],
        )?;
        drop(conn);
        drop(views);
        Ok(())
    }

    /// Records `partition`'s pending-spill watermark at a lean snapshot
    /// capture (#1487): every spill row written so far precedes the capture,
    /// so the next [`checkpoint`](VarStore::checkpoint) for `partition`
    /// promotes exactly those rows. Must be called on the engine thread at the
    /// capture instant (before any later spill can run).
    pub fn mark_capture(&self, partition: u64) -> rusqlite::Result<()> {
        let mark: i64 = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.query_row(
                "SELECT COALESCE(MAX(seq), 0) FROM pending WHERE partition = ?1",
                params![partition as i64],
                |r| r.get(0),
            )?
        };
        self.captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(partition, mark);
        Ok(())
    }

    /// Drops every not-yet-promoted spill row of `partitions` (#1487). Called
    /// by recovery after it rebuilt those partitions from the checkpointed map
    /// plus the durable journal tail: a pending row may describe effects whose
    /// journal frame was torn, and the rebuilt engine holds every instance's
    /// variables resident anyway, so pending rows are stale by construction.
    pub fn discard_pending(&self, partitions: &[u64]) -> rusqlite::Result<()> {
        let views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        if views.any_live() {
            // Copy-on-write (#1893): dropping a pending row changes its key's
            // current payload.
            for &p in partitions {
                let keys = Self::pending_keys(
                    &conn,
                    "SELECT DISTINCT key FROM pending WHERE partition = ?1",
                    params![p as i64],
                )?;
                views.preserve_before_write(&conn, keys)?;
            }
        }
        let mut del = conn.prepare_cached("DELETE FROM pending WHERE partition = ?1")?;
        for &p in partitions {
            del.execute(params![p as i64])?;
        }
        drop(del);
        drop(conn);
        drop(views);
        let mut captured = self.captured.lock().unwrap_or_else(|e| e.into_inner());
        for p in partitions {
            captured.remove(p);
        }
        Ok(())
    }

    /// Reads an instance's current variable map **non-destructively**: the store
    /// is authoritative, so rehydrating a spilled instance must leave the durable
    /// row in place. `Ok(None)` is a definitive absence (no row), `Err` an
    /// unreadable store or row (#1383); there is no infallible form (#1388).
    pub fn try_get(&self, key: Key) -> rusqlite::Result<Option<BTreeMap<String, Value>>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let json = Self::select_current(&conn, key)?;
        drop(conn);
        json.map(|j| crate::varspill::decode(&j)).transpose()
    }

    /// The last checkpointed event position for `partition` (0 if never
    /// checkpointed). Compaction gates on this so no segment needed to replay the
    /// journal tail past it is deleted.
    pub fn position(&self, partition: u64) -> u64 {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT pos FROM position WHERE partition = ?1",
            params![partition as i64],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .ok()
        .flatten()
        .unwrap_or(0) as u64
    }

    /// Bulk-loads every **checkpointed** instance's variable map (never a
    /// pending spill row, #1487), for recovery to
    /// rehydrate the instances a lean snapshot restored with empty variables.
    /// Rows that fail to deserialize are skipped (the journal tail can still
    /// re-create them), keeping a partially-corrupt store non-fatal.
    pub fn load_all(&self) -> BTreeMap<Key, BTreeMap<String, Value>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = match conn.prepare("SELECT key, vars FROM vars") {
            Ok(s) => s,
            Err(_) => return BTreeMap::new(),
        };
        let rows = match stmt.query_map([], |r| {
            Ok((r.get::<_, i64>(0)? as Key, r.get::<_, String>(1)?))
        }) {
            Ok(rows) => rows,
            Err(_) => return BTreeMap::new(),
        };
        let mut out = BTreeMap::new();
        for row in rows.flatten() {
            let (key, json) = row;
            if let Ok(vars) = serde_json::from_str::<BTreeMap<String, Value>>(&json) {
                out.insert(key, vars);
            }
        }
        out
    }

    /// Forces a **truncating** WAL checkpoint (`PRAGMA wal_checkpoint(TRUNCATE)`):
    /// flushes the write-ahead log's committed pages back into the main database
    /// file and then resets the `-wal` file to zero length.
    ///
    /// Why this is needed. The store runs in `journal_mode=WAL` with
    /// `synchronous=NORMAL`, and it is written continuously (every snapshot tick
    /// plus each spill eviction) while recovery/`load_all` may read concurrently.
    /// SQLite's automatic checkpoint moves pages into the db file but never
    /// *shrinks* the `-wal` file, and a long-lived reader can pin the checkpoint
    /// so the WAL only grows — observed climbing to ~843 MB during a large-payload
    /// soak. A periodic truncating checkpoint (driven off-thread from the
    /// maintenance loop, never the hot engine thread) bounds that disk growth. It
    /// is a no-op cost when the WAL is already small.
    ///
    /// A `SQLITE_BUSY` from a concurrent reader is not fatal — the WAL is simply
    /// truncated on a later tick — so callers should log-and-continue on error.
    pub fn checkpoint_wal(&self) -> rusqlite::Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
    }

    /// Number of instances currently held. Test/observability helper.
    pub fn len(&self) -> usize {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT COUNT(*) FROM (SELECT key FROM vars UNION SELECT key FROM pending)",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0) as usize
    }

    /// Whether the store holds no instances.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(payload: &str) -> BTreeMap<String, Value> {
        let mut m = BTreeMap::new();
        m.insert("data".to_string(), Value::Str(payload.to_string()));
        m
    }

    #[test]
    fn checkpoint_upserts_and_load_all_round_trips() {
        let store = VarStore::open(None).unwrap();
        let a = vars("alpha");
        let b = vars("beta");
        store.checkpoint(0, 10, &[(1, &a), (2, &b)], &[]).unwrap();

        let all = store.load_all();
        assert_eq!(all.len(), 2);
        assert_eq!(
            all.get(&1).and_then(|m| m.get("data")),
            Some(&Value::Str("alpha".into()))
        );
        assert_eq!(
            all.get(&2).and_then(|m| m.get("data")),
            Some(&Value::Str("beta".into()))
        );
        assert_eq!(store.position(0), 10);
    }

    /// Epic #1357 failure-injection guard: a poisoned connection mutex must be
    /// RECOVERED on every public path — never a panic. The store is the durable
    /// variable tier on the recovery path, so availability beats fail-fast here.
    #[test]
    fn poisoned_connection_lock_is_recovered_not_panicked() {
        let store = VarStore::open(None).unwrap();
        store
            .checkpoint(0, 1, &[(1, &vars("before"))], &[])
            .unwrap();

        // Poison the mutex: panic while holding the guard.
        let conn = &store.conn;
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = conn.lock().unwrap();
            panic!("deliberate poison for the recovery test");
        }));
        std::panic::set_hook(prev);
        assert!(poisoned.is_err(), "the poisoning panic must propagate");
        assert!(
            store.conn.lock().is_err(),
            "the mutex is now poisoned (test precondition)"
        );

        // Every public path must still work — no panics.
        store.put_current(0, 2, &vars("after")).unwrap();
        assert_eq!(store.try_get(2).unwrap(), Some(vars("after")));
        store.checkpoint(0, 2, &[(3, &vars("c"))], &[1]).unwrap();
        assert_eq!(store.position(0), 2);
        let all = store.load_all();
        assert!(all.contains_key(&3) && !all.contains_key(&1));
        store.checkpoint_wal().unwrap();
        assert_eq!(store.len(), 2);
        assert!(!store.is_empty());
    }

    /// #1487: a spill row is invisible to recovery until a checkpoint whose
    /// capture it precedes promotes it; rows after the capture stay pending,
    /// `try_get` always sees the newest, and `discard_pending` drops them.
    #[test]
    fn spill_rows_are_promoted_only_by_a_later_capture_checkpoint() {
        let store = VarStore::open(None).unwrap();
        store.checkpoint(0, 1, &[(5, &vars("v1"))], &[]).unwrap();
        store.put_current(0, 5, &vars("v2")).unwrap();
        assert_eq!(store.try_get(5).unwrap(), Some(vars("v2")));
        assert_eq!(
            store.load_all().get(&5),
            Some(&vars("v1")),
            "not yet durable"
        );

        store.mark_capture(0).unwrap();
        // A spill after the capture (and another partition's) stays pending.
        store.put_current(0, 5, &vars("v3")).unwrap();
        store.put_current(1, 9, &vars("p1")).unwrap();
        store.checkpoint(0, 2, &[], &[]).unwrap();
        assert_eq!(
            store.load_all().get(&5),
            Some(&vars("v2")),
            "promoted at capture"
        );
        assert!(!store.load_all().contains_key(&9));
        assert_eq!(store.try_get(5).unwrap(), Some(vars("v3")));

        // A checkpoint without a capture promotes nothing.
        store.checkpoint(0, 3, &[], &[]).unwrap();
        assert_eq!(store.load_all().get(&5), Some(&vars("v2")));

        store.discard_pending(&[0]).unwrap();
        assert_eq!(store.try_get(5).unwrap(), Some(vars("v2")));
        assert_eq!(
            store.try_get(9).unwrap(),
            Some(vars("p1")),
            "partition 1 untouched"
        );
    }

    #[test]
    fn upsert_replaces_and_forget_deletes() {
        let store = VarStore::open(None).unwrap();
        let v1 = vars("one");
        store.checkpoint(0, 1, &[(7, &v1)], &[]).unwrap();
        // Replace 7's map, add 8, forget a not-yet-present key (no-op).
        let v2 = vars("two");
        let v8 = vars("eight");
        store
            .checkpoint(0, 2, &[(7, &v2), (8, &v8)], &[99])
            .unwrap();
        let all = store.load_all();
        assert_eq!(
            all.get(&7).and_then(|m| m.get("data")),
            Some(&Value::Str("two".into()))
        );
        assert_eq!(all.len(), 2);
        // Forget 7 in a later checkpoint.
        store.checkpoint(0, 3, &[], &[7]).unwrap();
        let all = store.load_all();
        assert!(!all.contains_key(&7), "forgotten instance is gone");
        assert!(all.contains_key(&8));
        assert_eq!(store.position(0), 3);
    }

    #[test]
    fn per_partition_positions_are_independent() {
        let store = VarStore::open(None).unwrap();
        let v = vars("x");
        store.checkpoint(0, 5, &[(1, &v)], &[]).unwrap();
        store.checkpoint(1, 9, &[(2, &v)], &[]).unwrap();
        assert_eq!(store.position(0), 5);
        assert_eq!(store.position(1), 9);
        assert_eq!(store.position(2), 0, "unseen partition is 0");
    }

    #[test]
    fn survives_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varstore-reopen-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("vars.sqlite");
        {
            let store = VarStore::open(Some(&path)).unwrap();
            let v = vars("durable");
            store.checkpoint(0, 42, &[(3, &v)], &[]).unwrap();
        }
        // Reopen: rows and position must survive (authoritative, not wiped).
        let store = VarStore::open(Some(&path)).unwrap();
        let all = store.load_all();
        assert_eq!(
            all.get(&3).and_then(|m| m.get("data")),
            Some(&Value::Str("durable".into()))
        );
        assert_eq!(store.position(0), 42);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_checkpoint_truncates_and_preserves_contents() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varstore-wal-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("vars.sqlite");
        let wal = dir.join("vars.sqlite-wal");
        let store = VarStore::open(Some(&path)).unwrap();
        // Write enough distinct instances to grow the WAL past its initial size.
        for i in 0..500i64 {
            let v = vars(&format!("payload-{i}"));
            store
                .checkpoint(0, i as u64, &[(i as Key, &v)], &[])
                .unwrap();
        }
        let before = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
        assert!(before > 0, "WAL should have grown from the writes");

        store
            .checkpoint_wal()
            .expect("truncating checkpoint succeeds");

        // TRUNCATE resets the -wal file to zero length; contents survive (they were
        // flushed into the main db file).
        let after = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
        assert!(
            after < before,
            "WAL should shrink after TRUNCATE: {before} -> {after}"
        );
        assert_eq!(store.len(), 500, "all rows survive the checkpoint");
        assert_eq!(
            store
                .try_get(499)
                .unwrap()
                .and_then(|m| m.get("data").cloned()),
            Some(Value::Str("payload-499".into()))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1893: a [`VarPin`] reads every scoped key as of its capture across
    /// every write path (re-spill, checkpoint promotion/upsert/forget,
    /// discard), reads unscoped keys live, and stops shadowing once dropped.
    #[test]
    fn pin_view_reads_as_of_capture_across_every_write_path() {
        let store = Arc::new(VarStore::open(None).unwrap());
        store
            .checkpoint(0, 1, &[(1, &vars("a1")), (2, &vars("b1"))], &[])
            .unwrap();
        store.put_current(0, 3, &vars("c1")).unwrap();
        store.put_current(0, 4, &vars("d1")).unwrap();

        let pin = store.pin_view([1, 2, 3, 4]);
        let copy = pin.clone();
        // Re-spill (1), upsert via checkpoint (2), forget (4), promotion of a
        // pending row (3) and then its discard, plus an unscoped key (5).
        store.put_current(0, 1, &vars("a2")).unwrap();
        store.put_current(0, 3, &vars("c2")).unwrap();
        store.put_current(0, 5, &vars("e1")).unwrap();
        store.mark_capture(0).unwrap();
        store.checkpoint(0, 2, &[(2, &vars("b2"))], &[4]).unwrap();
        store.put_current(0, 3, &vars("c3")).unwrap();
        store.discard_pending(&[0]).unwrap();

        for p in [&pin, &copy] {
            assert_eq!(p.try_get(1).unwrap(), Some(vars("a1")));
            assert_eq!(p.try_get(2).unwrap(), Some(vars("b1")));
            assert_eq!(p.try_get(3).unwrap(), Some(vars("c1")));
            assert_eq!(p.try_get(4).unwrap(), Some(vars("d1")));
            assert_eq!(
                p.try_get(5).unwrap(),
                Some(vars("e1")),
                "unscoped reads live"
            );
        }
        assert!(pin.pins(&store));
        assert_eq!(
            store.try_get_as_of(2, Some(&pin)).unwrap(),
            Some(vars("b1"))
        );
        assert_eq!(store.try_get_as_of(2, None).unwrap(), Some(vars("b2")));
        // A pin on another store is ignored.
        let other = Arc::new(VarStore::open(None).unwrap());
        assert_eq!(other.try_get_as_of(2, Some(&pin)).unwrap(), None);

        drop(pin);
        drop(copy);
        assert!(store.views.lock().unwrap().views.is_empty(), "view freed");
        assert_eq!(store.try_get(4).unwrap(), None);
        assert_eq!(store.try_get(3).unwrap(), Some(vars("c2")));
    }

    /// #1893 review: a promotion-only checkpoint leaves every current payload
    /// unchanged, so it must not copy promoted payloads into a live pin; the
    /// one case where promotion does move the current payload (an older
    /// other-partition pending row resurfaces) is still preserved.
    #[test]
    fn promotion_only_checkpoint_preserves_only_changed_keys() {
        let store = Arc::new(VarStore::open(None).unwrap());
        store.put_current(0, 1, &vars("a1")).unwrap();
        store.put_current(0, 2, &vars("b1")).unwrap();
        store.put_current(1, 3, &vars("c-old")).unwrap();
        store.put_current(0, 3, &vars("c1")).unwrap();
        let pin = store.pin_view([1, 2, 3]);
        store.mark_capture(0).unwrap();
        store.checkpoint(0, 1, &[], &[]).unwrap();
        {
            let views = store.views.lock().unwrap();
            let kept: Vec<Key> = views
                .views
                .iter()
                .flat_map(|(_, v)| v.lock().unwrap().rows.keys().copied().collect::<Vec<_>>())
                .collect();
            assert_eq!(kept, vec![3], "only the key whose payload moved");
        }
        assert_eq!(pin.try_get(1).unwrap(), Some(vars("a1")));
        assert_eq!(pin.try_get(3).unwrap(), Some(vars("c1")));
        assert_eq!(store.try_get(3).unwrap(), Some(vars("c-old")));
    }

    fn file_store(tag: &str) -> (std::path::PathBuf, Arc<VarStore>) {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varstore-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = VarStore::open(Some(&dir.join("vars.sqlite"))).unwrap();
        (dir, Arc::new(store))
    }

    /// #4500 review: the durable checkpoint commits at `synchronous=FULL`, the
    /// periodic one at NORMAL, and the connection is back at NORMAL after
    /// either, a failed durable commit included.
    #[test]
    fn durable_checkpoint_commits_at_synchronous_full() {
        const NORMAL: i64 = 1;
        const FULL: i64 = 2;
        let (dir, store) = file_store("durable-commit");
        let current = || VarStore::synchronous(&store.conn.lock().unwrap()).unwrap();

        store.checkpoint(0, 1, &[(1, &vars("a"))], &[]).unwrap();
        assert_eq!(store.commit_synchronous(), [NORMAL]);

        store
            .checkpoint_durable(0, 2, &[(1, &vars("b"))], &[])
            .unwrap();
        assert_eq!(store.commit_synchronous(), [NORMAL, FULL]);
        assert_eq!(current(), NORMAL, "restored after a commit");

        store.fail_commits(true);
        store
            .checkpoint_durable(0, 3, &[(1, &vars("c"))], &[])
            .expect_err("the commit is refused");
        store.fail_commits(false);
        assert_eq!(store.commit_synchronous(), [NORMAL, FULL, FULL]);
        assert_eq!(current(), NORMAL, "restored after a failed commit");
        assert_eq!(store.position(0), 2, "the failed commit left nothing");
        assert_eq!(store.try_get(1).unwrap(), Some(vars("b")));

        store.checkpoint(0, 4, &[(1, &vars("d"))], &[]).unwrap();
        assert_eq!(store.commit_synchronous(), [NORMAL, FULL, FULL, NORMAL]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4500 review: SQLite syncs the WAL only for a commit that appends to it.
    /// An adoption can repeat exactly what an unsynced periodic checkpoint wrote
    /// (it appends no events, so even the position can match), so a durable
    /// checkpoint that changes nothing must still append.
    #[test]
    fn durable_checkpoint_that_changes_nothing_still_reaches_the_wal() {
        let (dir, store) = file_store("durable-unchanged");
        let wal = || {
            std::fs::metadata(dir.join("vars.sqlite-wal"))
                .unwrap()
                .len()
        };
        store.checkpoint(0, 1, &[(1, &vars("a"))], &[]).unwrap();
        for upserts in [&[(1, &vars("a"))][..], &[]] {
            let before = wal();
            store.checkpoint_durable(0, 1, upserts, &[]).unwrap();
            assert!(wal() > before, "nothing was appended, so nothing synced");
        }
        assert_eq!(store.position(0), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #3807: the off-actor snapshot writer reads every captured payload
    /// through a [`VarPin`]. It must not wait on the locks the engine actor
    /// takes to spill and rehydrate (`views`, `conn`); holding both here
    /// stands in for the actor.
    #[test]
    fn pin_reads_never_wait_on_the_actor_side_locks() {
        let (dir, store) = file_store("pin-locks");
        store.checkpoint(0, 1, &[(1, &vars("a1"))], &[]).unwrap();
        store.put_current(0, 2, &vars("b1")).unwrap();
        let pin = store.pin_view([1, 2]);
        let views_guard = store.views.lock().unwrap();
        let conn_guard = store.conn.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let _ = tx.send((pin.try_get(1), pin.try_get(2)));
            pin
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(conn_guard);
        drop(views_guard);
        let pin = reader.join().unwrap();
        let (a, b) = got.expect("pin read blocked on the actor-side locks");
        assert_eq!(a.unwrap(), Some(vars("a1")));
        assert_eq!(b.unwrap(), Some(vars("b1")));
        drop(pin);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #3807: a write landing between the pin's live read and its check of
    /// the preserved payloads must not leak into the capture: the writer
    /// records the pre-image before it commits, so the pre-image wins.
    #[test]
    fn write_between_live_read_and_preserved_check_reads_as_of_capture() {
        let (dir, store) = file_store("pin-race");
        store
            .checkpoint(0, 1, &[(1, &vars("a1")), (2, &vars("b1"))], &[])
            .unwrap();
        let pin = store.pin_view([1, 2]);
        store.put_current(0, 2, &vars("b2")).unwrap();
        let hook_store = Arc::clone(&store);
        *store.after_live_read.lock().unwrap() = Some(Box::new(move |key| {
            if key == 1 {
                hook_store.put_current(0, 1, &vars("a2")).unwrap();
            }
        }));
        assert_eq!(pin.try_get(1).unwrap(), Some(vars("a1")));
        assert_eq!(pin.try_get(2).unwrap(), Some(vars("b1")));
        *store.after_live_read.lock().unwrap() = None;
        assert_eq!(store.try_get(1).unwrap(), Some(vars("a2")));
        drop(pin);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
