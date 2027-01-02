//! The split of one shard: its settings, and reads across the two stores.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nanobpmn_engine_core::Key;
use rusqlite::types::Value;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};

use super::{
    HeldUnit, HistoryError, HistoryStore, HistoryView, Narrow, Ownership, Scope, Unit, UnitId,
    codec, hot,
};
#[cfg(feature = "native")]
use crate::store::{InstanceCounter, counter_on};
use crate::store::{ReadStore, evictable_terminal_predicate};

/// The part of the log that exists: positions in `(floor, end]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LogRange {
    /// Events up to here were compacted away.
    pub floor: u64,
    /// Position of the last event.
    pub end: u64,
}

/// What retention may do (L2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RetentionMode {
    /// Keep everything.
    #[default]
    Off,
    /// Drop the oldest segments when the history exceeds the byte budget.
    Drop,
    /// Like `Drop`, but only after every unit of the segment was archived.
    Archive,
}

/// Settings of the split.
#[derive(Debug, Clone)]
pub struct SplitConfig {
    /// This shard's partition (0-based, as in its keys).
    pub partition: u64,
    /// Seal a segment at this size.
    pub segment_bytes: u64,
    /// Seal a segment at this many process instances.
    pub segment_instances: u64,
    /// Units per batch.
    pub batch_units: usize,
    /// What retention may do.
    pub retention: RetentionMode,
    /// Byte budget of the hot store and the history together, for `Drop` and
    /// `Archive`.
    pub max_bytes: u64,
    /// Fixed cap on process instances in the history; `0` for none. Applies in
    /// every mode; in `Archive` only to archived segments.
    pub max_instances: u64,
    /// See [`RetentionLimits::max_age_ms`].
    pub max_age_ms: u64,
    /// The operator accepts that ownership cannot be proven (H5), or that the
    /// log no longer reaches back far enough.
    pub accept_loss: bool,
}

impl Default for SplitConfig {
    fn default() -> Self {
        Self {
            partition: 0,
            segment_bytes: 256 << 20,
            segment_instances: 100_000,
            batch_units: 200,
            retention: RetentionMode::Off,
            max_bytes: u64::MAX,
            max_instances: 0,
            max_age_ms: 0,
            accept_loss: false,
        }
    }
}

/// What retention may do and up to where. Known only once the server has
/// resolved its budgets, which is after the stores are open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionLimits {
    /// See [`SplitConfig::retention`].
    pub mode: RetentionMode,
    /// See [`SplitConfig::max_bytes`].
    pub max_bytes: u64,
    /// See [`SplitConfig::max_instances`].
    pub max_instances: u64,
    /// A segment goes once everything in it ended longer ago than this; `0`
    /// for no age limit. Has no effect where nothing may be deleted: in `Off`
    /// without a cap.
    pub max_age_ms: u64,
}

impl RetentionLimits {
    /// The age limit, when there is one that applies.
    pub(super) fn age_limit(&self) -> Option<u64> {
        let deletes = self.mode != RetentionMode::Off || self.max_instances > 0;
        (deletes && self.max_age_ms > 0).then_some(self.max_age_ms)
    }

    /// How far apart the ends in one segment may be: what the age limit can
    /// keep a unit longer because of its neighbours.
    pub(super) fn age_span(&self) -> Option<u64> {
        const HOUR_MS: u64 = 3_600_000;
        self.age_limit().map(|limit| (limit / 10).max(HOUR_MS))
    }
}

/// The split of one shard. Lock order: `mover`, the history's own lock, the
/// store's write lock, its connection.
pub struct Split {
    pub(super) store: Arc<dyn HistoryStore>,
    /// What the running requests read from.
    pub(crate) sources: Arc<super::sources::Sources>,
    pub(super) config: SplitConfig,
    /// Held by everything that changes the history. The live copy takes it.
    pub(crate) mover: Mutex<()>,
    /// The removal version the ledger has.
    pub(super) confirmed: AtomicU64,
    pub(super) log: Mutex<LogRange>,
    limits: Mutex<RetentionLimits>,
    pub(super) live: Mutex<super::retention::Live>,
    /// See [`super::age_clock`].
    pub(super) clock: Mutex<Option<super::age_clock::Watched>>,
    /// What the mover left behind, see [`super::mover::Waiting`].
    pub(super) waiting: Mutex<super::mover::Waiting>,
    /// Stands in for the wall clock and the running time.
    #[cfg(test)]
    pub(super) test_clocks: Mutex<Option<(u64, u64)>>,
    /// The end of a rebuild that waits for the exporter to deliver the rest of
    /// the log.
    pub(super) deferred: Mutex<Option<super::recovery::ReplayEnd>>,
    /// This process began the rebuild that is under way.
    pub(super) replaying: AtomicBool,
    /// Microseconds the projection waited for the store's locks since the mover
    /// last looked; see [`ReadStore::move_completed_sharing`].
    pub(super) projection_waited_us: AtomicU64,
    /// The mover's own connection, which reads what it copies.
    pub(super) reader: Mutex<Option<Connection>>,
    /// See [`MoverStats`].
    pub(super) moved: AtomicU64,
    pub(super) locked_ns: AtomicU64,
    /// Test-only: called at every step of a move or removal.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) on_step: Mutex<Option<StepHook>>,
}

/// What the mover did since the store was opened (#4975).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MoverStats {
    /// Units handed to the history.
    pub moved: u64,
    /// How long the mover held the store's write lock or connection, which the
    /// projection needs. Includes the batches that were refused.
    pub locked: std::time::Duration,
}

/// See [`Split::step`].
#[cfg(any(test, feature = "test-hooks"))]
pub type StepHook = Box<dyn FnMut(&'static str) -> Result<(), HistoryError> + Send>;

impl Split {
    /// The projection waited `waited` for the store's locks.
    pub(crate) fn projection_waited(&self, waited: std::time::Duration) {
        let us = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
        self.projection_waited_us.fetch_add(us, Ordering::Relaxed);
    }

    pub(super) fn new(store: Box<dyn HistoryStore>, config: SplitConfig, log: LogRange) -> Self {
        let limits = RetentionLimits {
            mode: config.retention,
            max_bytes: config.max_bytes,
            max_instances: config.max_instances,
            max_age_ms: config.max_age_ms,
        };
        let store: Arc<dyn HistoryStore> = Arc::from(store);
        Self {
            sources: Arc::new(super::sources::Sources::new(Arc::clone(&store))),
            store,
            config,
            limits: Mutex::new(limits),
            live: Mutex::default(),
            clock: Mutex::default(),
            waiting: Mutex::default(),
            #[cfg(test)]
            test_clocks: Mutex::default(),
            deferred: Mutex::default(),
            replaying: AtomicBool::new(false),
            projection_waited_us: AtomicU64::new(0),
            reader: Mutex::default(),
            moved: AtomicU64::new(0),
            locked_ns: AtomicU64::new(0),
            mover: Mutex::new(()),
            confirmed: AtomicU64::new(0),
            log: Mutex::new(log),
            #[cfg(any(test, feature = "test-hooks"))]
            on_step: Mutex::new(None),
        }
    }

    pub(super) fn log_range(&self) -> LogRange {
        *self.log.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn limits(&self) -> RetentionLimits {
        *self.limits.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Names a step, so that tests can stop or look there. An error stands for
    /// a crash: nothing after the step runs.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::store) fn step(&self, name: &'static str) -> Result<(), HistoryError> {
        let slot = || self.on_step.lock().unwrap_or_else(|e| e.into_inner());
        let hook = slot().take();
        let Some(mut hook) = hook else { return Ok(()) };
        let result = hook(name);
        *slot() = Some(hook);
        result
    }

    /// See the test version.
    #[cfg(not(any(test, feature = "test-hooks")))]
    #[allow(clippy::unnecessary_wraps, reason = "the test version can fail")]
    pub(in crate::store) fn step(&self, _name: &'static str) -> Result<(), HistoryError> {
        Ok(())
    }
}

/// Where a unit was found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Place {
    /// In the hot store.
    Hot,
    /// In the history store.
    History,
}

/// A consistent state of both stores: every unit is in it exactly once.
pub struct SplitView {
    hot: Connection,
    history: Box<dyn HistoryView>,
    own: Ownership,
}

/// A connection that only reads the hot store; takes no lock of the store.
fn open_reader(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.pragma_update(None, "query_only", true)?;
    Ok(conn)
}

/// Opens views; keeps no lock.
fn open_hot(path: &Path) -> rusqlite::Result<Connection> {
    let conn = open_reader(path)?;
    // The first read pins the snapshot.
    conn.execute_batch("BEGIN; SELECT v FROM split_control LIMIT 1;")?;
    Ok(conn)
}

/// Whether `h` belongs to the history and is not void, by `own`. Tombstones
/// are looked up in `hot`.
pub(super) fn is_visible(
    hot: &Connection,
    own: &Ownership,
    h: &HeldUnit,
) -> rusqlite::Result<bool> {
    Ok(is_owned(own, h) && !hot::tombstoned(hot, h.instance_key, &h.ancestors)?)
}

/// [`is_visible`] without the deletions.
pub(super) fn is_owned(own: &Ownership, h: &HeldUnit) -> bool {
    h.seq <= own.committed_seq
        && !own
            .purges
            .iter()
            .any(|p| p.id == h.id && h.seq <= p.upto_seq)
}

impl SplitView {
    /// Hot first, then the history. The other order would miss a batch that
    /// commits in between.
    pub(super) fn open(path: &Path, split: &Split, scope: Scope) -> Result<Self, HistoryError> {
        let mut last = None;
        // Each retry needs another removal to have landed in between.
        for _ in 0..100 {
            let hot = open_hot(path)?;
            if hot::control(&hot, "rebuilding")? != 0 {
                return Err(HistoryError::Rebuilding);
            }
            let own = hot::ownership(&hot, None)?;
            split.step("view: hot snapshot open")?;
            match split.store.view(&own, scope) {
                Ok(history) => return Ok(Self { hot, history, own }),
                Err(HistoryError::Stale) => {}
                // Retention may have dropped it since: that is expiry.
                Err(e @ HistoryError::Unreadable { .. }) => {
                    if last == Some(own.version) {
                        return Err(e);
                    }
                    last = Some(own.version);
                }
                Err(e) => return Err(e),
            }
        }
        Err(HistoryError::Stale)
    }

    /// Every process instance, with its place.
    pub fn instances(&self) -> Result<Vec<(Key, Place)>, HistoryError> {
        let mut out: Vec<(Key, Place)> = self
            .hot
            .prepare("SELECT key FROM process_instances")?
            .query_map([], |r| Ok((r.get::<_, i64>(0)? as Key, Place::Hot)))?
            .collect::<rusqlite::Result<_>>()?;
        for h in self.history.units()? {
            if let UnitId::Instance(k) = h.id
                && is_visible(&self.hot, &self.own, &h)?
            {
                out.push((k, Place::History));
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    /// Every searchable remote correlation with its definition. One without a
    /// definition is not searchable.
    pub fn correlations(&self) -> Result<Vec<(UnitId, Place, String)>, HistoryError> {
        let mut out: Vec<(UnitId, Place, String)> = self
            .hot
            .prepare(
                "SELECT a.message_key, a.subscription_key, a.definition FROM split_answers_in a \
                 JOIN correlated_message_subscriptions c USING (message_key, subscription_key) \
                 WHERE a.definition IS NOT NULL",
            )?
            .query_map([], |r| {
                Ok((
                    UnitId::from_parts(1, r.get(0)?, r.get(1)?),
                    Place::Hot,
                    r.get(2)?,
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        for h in self.history.units()? {
            if matches!(h.id, UnitId::Correlation(..)) && is_visible(&self.hot, &self.own, &h)? {
                out.extend(h.definition.map(|d| (h.id, Place::History, d)));
            }
        }
        out.sort();
        Ok(out)
    }

    /// Reads one unit, wherever it is.
    pub fn read(&self, id: UnitId) -> Result<Option<(Place, Unit)>, HistoryError> {
        if let Some((unit, _)) = read_hot(&self.hot, id)? {
            return Ok(Some((Place::Hot, unit)));
        }
        for h in self.history.find(id)? {
            if is_visible(&self.hot, &self.own, &h)? {
                return Ok(self
                    .history
                    .read(id, h.seq)?
                    .map(|unit| (Place::History, unit)));
            }
        }
        Ok(None)
    }

    /// Visits what `sql` with `args` finds in the instances of both stores. It
    /// must read only `table`, with unnumbered parameters; `narrow` is a
    /// condition of it that an index serves.
    pub(super) fn select<T>(
        &self,
        table: &str,
        narrow: Option<&Narrow>,
        sql: &str,
        args: &[Value],
        map: fn(&rusqlite::Row) -> rusqlite::Result<T>,
        visit: &mut dyn FnMut(T),
    ) -> Result<(), HistoryError> {
        for row in self
            .hot
            .prepare(sql)?
            .query_map(rusqlite::params_from_iter(args), map)?
        {
            visit(row?);
        }
        self.history.rows(table, narrow, &mut |h, found| {
            if !is_visible(&self.hot, &self.own, &h)? {
                return Ok(());
            }
            // The statement itself decides, on a table of that one row.
            let marks = vec!["?"; found.columns.len()].join(",");
            let mut stmt = self.hot.prepare_cached(&format!(
                "WITH {table}({}) AS (SELECT {marks}) {sql}",
                found.columns.join(",")
            ))?;
            for row in &found.rows {
                let all = row.iter().map(codec::value).chain(args.iter().cloned());
                for row in stmt.query_map(rusqlite::params_from_iter(all), map)? {
                    visit(row?);
                }
            }
            Ok(())
        })
    }

    /// The deletions the incomplete records may still show.
    pub(super) fn incomplete_deletions(&self) -> Result<BTreeSet<Key>, HistoryError> {
        let done = hot::control(&self.hot, "incomplete_applied")?;
        let keys = self
            .hot
            .prepare("SELECT key FROM split_tombstones WHERE version > ?1")?
            .query_map([done], |r| r.get::<_, i64>(0).map(|k| k as Key))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(keys)
    }

    /// Every unit the history owns, for the digest and the archive.
    pub(super) fn history_units(&self) -> Result<Vec<HeldUnit>, HistoryError> {
        let mut out = Vec::new();
        for h in self.history.units()? {
            if is_visible(&self.hot, &self.own, &h)? {
                out.push(h);
            }
        }
        Ok(out)
    }

    /// The units the history owns in the next whole batches above `after`, up
    /// to `last`, and the last batch among them. `None` when there is no batch.
    pub(super) fn next_batches(
        &self,
        after: u64,
        last: u64,
        limit: usize,
    ) -> Result<Option<(u64, Vec<HeldUnit>)>, HistoryError> {
        let held = self.history.batches(after, last, limit)?;
        let Some(upto) = held.last().map(|h| h.seq) else {
            return Ok(None);
        };
        let mut out = Vec::new();
        for h in held {
            if is_visible(&self.hot, &self.own, &h)? {
                out.push(h);
            }
        }
        Ok(Some((upto, out)))
    }

    /// Calls `each` with every unit the history owns.
    pub fn for_each_history_unit(
        &self,
        each: &mut dyn FnMut(Unit) -> Result<(), HistoryError>,
    ) -> Result<(), HistoryError> {
        for h in self.history_units()? {
            if let Some(u) = self.history.read(h.id, h.seq)? {
                each(u)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    /// How often this thread did each kind of work, see [`count`].
    pub(super) static WORK: std::cell::RefCell<std::collections::BTreeMap<&'static str, usize>> =
        const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
}

/// Counts work whose amount a test bounds.
#[cfg(test)]
pub(super) fn count(work: &'static str) {
    WORK.with_borrow_mut(|w| *w.entry(work).or_default() += 1);
}

/// See the test version.
#[cfg(not(test))]
pub(super) fn count(_work: &'static str) {}

/// What an instance has in the hot store besides its rows; `None` when it is not
/// there. Also `None` for a correlation, which has its only row in hand.
pub(super) fn read_hot_head(conn: &Connection, id: UnitId) -> Result<Option<Unit>, HistoryError> {
    let UnitId::Instance(k) = id else {
        return Ok(None);
    };
    let Some(end_ms) = conn
        .prepare_cached("SELECT COALESCE(end_date_ms, 0) FROM process_instances WHERE key = ?1")?
        .query_row([k as i64], |r| r.get(0))
        .optional()?
    else {
        return Ok(None);
    };
    let (created, revision): (i64, i64) = conn
        .prepare_cached("SELECT created, revision FROM split_instances WHERE key = ?1")?
        .query_row([k as i64], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?
        .unwrap_or((0, 0));
    Ok(Some(Unit {
        id,
        instance_key: k,
        ancestors: hot::ancestors(conn, k)?,
        epoch: hot::control(conn, "epoch")? as u64,
        revision: revision as u64,
        created: created as u64,
        end_ms,
        definition: None,
        rows: Vec::new(),
    }))
}

/// Reads a unit from the hot store, and which rows it is made of; `None` when it
/// is not there.
pub(super) fn read_hot(
    conn: &Connection,
    id: UnitId,
) -> Result<Option<(Unit, codec::RowIds)>, HistoryError> {
    count("unit read from hot");
    match id {
        UnitId::Instance(_) => {
            let Some(head) = read_hot_head(conn, id)? else {
                return Ok(None);
            };
            let (rows, ids) = codec::read_rows_with_ids(conn, id)?;
            Ok(Some((Unit { rows, ..head }, ids)))
        }
        UnitId::Correlation(m, s) => {
            let (rows, ids) = codec::read_rows_with_ids(conn, id)?;
            let int = |c| match codec::cell(&rows, codec::CORRELATIONS, c) {
                Some(super::Cell::Int(v)) => Some(*v),
                _ => None,
            };
            let Some(instance) = int("instance_key") else {
                return Ok(None);
            };
            let answer: Option<(Option<String>, String)> = conn
                .prepare_cached(
                    "SELECT definition, ancestors FROM split_answers_in \
                     WHERE message_key = ?1 AND subscription_key = ?2",
                )?
                .query_row(params![m as i64, s as i64], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            let (definition, ancestors) = answer.unwrap_or_default();
            // One event makes a correlation: the one after its pin. None for a
            // correlation no event of this log brought.
            let position = conn
                .prepare_cached(
                    "SELECT COALESCE(pin + 1, 0) FROM split_correlation_pins \
                     WHERE message_key = ?1 AND subscription_key = ?2",
                )?
                .query_row(params![m as i64, s as i64], |r| r.get::<_, i64>(0))
                .optional()?
                .unwrap_or(0) as u64;
            let unit = Unit {
                id,
                instance_key: instance as Key,
                ancestors: super::sqlite::split_keys(&ancestors),
                epoch: hot::control(conn, "epoch")? as u64,
                revision: position,
                created: position,
                end_ms: 0,
                definition,
                rows,
            };
            Ok(Some((unit, ids)))
        }
    }
}

/// The condition that no audit entry of the instance `key` still waits for
/// records of its command. Those may be of other instances and arrive in a later
/// batch, and only an entry in the hot store can take them.
pub(super) fn audit_settled(key: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM audit_logs l INDEXED BY idx_audit_logs_open \
         WHERE l.remaining > 0 AND l.process_instance_key = {key})"
    )
}

/// Whether `id` is complete and settled, so that it may leave the hot store.
pub(super) fn is_movable(conn: &Connection, id: UnitId) -> rusqlite::Result<bool> {
    match id {
        UnitId::Instance(k) => conn
            .prepare_cached(&format!(
                "SELECT 1 FROM process_instances WHERE key = ?1 AND {} \
                 AND NOT EXISTS (SELECT 1 FROM split_answers_out WHERE instance_key = ?1) \
                 AND NOT EXISTS (SELECT 1 FROM split_changes c WHERE c.key = ?1) \
                 AND {}",
                evictable_terminal_predicate("state"),
                audit_settled("?1")
            ))?
            .exists([k as i64]),
        UnitId::Correlation(m, s) => conn
            .prepare_cached(
                "SELECT 1 FROM split_answers_in WHERE message_key = ?1 AND subscription_key = ?2",
            )?
            .exists(params![m as i64, s as i64]),
    }
}

impl ReadStore {
    /// The split, when it is on.
    pub(crate) fn split_on(&self) -> Result<(&Split, &Path), HistoryError> {
        match (&self.split, self.path.as_deref()) {
            (Some(split), Some(path)) => Ok((split, path)),
            _ => Err(HistoryError::Blocked("the split is off".to_string())),
        }
    }

    /// Runs `body` on one new snapshot of the hot store, on the mover's own
    /// connection: the projection does not wait for it.
    pub(super) fn read_beside<T>(
        &self,
        split: &Split,
        body: impl FnOnce(&Connection) -> Result<T, HistoryError>,
    ) -> Result<T, HistoryError> {
        let mut slot = split.reader.lock().unwrap_or_else(|e| e.into_inner());
        // Put back only after success: a new one is without the error's traces.
        let conn = match slot.take() {
            Some(conn) => conn,
            None => {
                let conn = open_reader(self.split_on()?.1)?;
                crate::backend::size_statement_cache(&conn);
                conn
            }
        };
        conn.execute_batch("BEGIN")?;
        let out = body(&conn)?;
        conn.execute_batch("COMMIT")?;
        *slot = Some(conn);
        Ok(out)
    }

    /// Whether this store was opened with the split.
    pub fn is_split(&self) -> bool {
        self.split.is_some()
    }

    /// How many completed instances are still in the hot store, where the mover
    /// has to take them from; `None` when the split is off. Includes those that
    /// may not move yet. Reads a counter, whatever the size of the backlog.
    #[cfg(feature = "native")]
    pub fn split_backlog(&self) -> rusqlite::Result<Option<u64>> {
        if self.split.is_none() {
            return Ok(None);
        }
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let (waiting, _) = counter_on(&conn, InstanceCounter::Evictable)?;
        Ok(Some(waiting as u64))
    }

    /// What the mover did so far; `None` when the split is off.
    pub fn mover_stats(&self) -> Option<MoverStats> {
        self.split.as_ref().map(|split| MoverStats {
            moved: split.moved.load(Ordering::Relaxed),
            locked: std::time::Duration::from_nanos(split.locked_ns.load(Ordering::Relaxed)),
        })
    }

    /// Opens a consistent view of both stores. Fails, naming the segment, when
    /// one it needs cannot be read.
    pub fn split_view(&self, scope: Scope) -> Result<SplitView, HistoryError> {
        let (split, path) = self.split_on()?;
        SplitView::open(path, split, scope)
    }

    /// Test-only: calls `hook` at every step of a move or removal.
    #[cfg(feature = "test-hooks")]
    pub fn on_split_step(&self, hook: StepHook) {
        if let Some(split) = &self.split {
            *split.on_step.lock().unwrap_or_else(|e| e.into_inner()) = Some(hook);
        }
    }

    /// Tells the split which part of the log exists, before a rebuild.
    pub fn set_split_log_range(&self, range: LogRange) {
        if let Some(split) = &self.split {
            *split.log.lock().unwrap_or_else(|e| e.into_inner()) = range;
        }
    }

    /// Replaces the retention limits the split was opened with.
    pub fn set_split_limits(&self, limits: RetentionLimits) {
        if let Some(split) = &self.split {
            *split.limits.lock().unwrap_or_else(|e| e.into_inner()) = limits;
        }
    }

    /// Mirrors the ownership record, so that [`Self::split_log_bound`] follows
    /// the log while nothing completes.
    pub fn refresh_split_log_bound(&self) -> Result<(), HistoryError> {
        let (split, _) = self.split_on()?;
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        self.confirm_split(split).map(drop)
    }

    /// The log may be compacted up to here; `None` when the split is off.
    ///
    /// Recovery works from the mirrored record and the log, so both that record
    /// and what the hot store has now hold the log: an instance the mirror saw
    /// active may have completed since. One handed off since holds it no more
    /// in the hot store, but the mirror does not know the copy yet, and nothing
    /// says any longer what it needs: then the whole log is kept.
    pub fn split_log_bound(&self) -> Result<Option<u64>, HistoryError> {
        let Some(split) = &self.split else {
            return Ok(None);
        };
        // The hot store first: a hand-off in between is then in the mirror or
        // still among what the hot store needs.
        let (committed, needed) = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::log_bound(&conn)?
        };
        let (confirmed, mirrored) = split.store.confirmed_log_bound()?;
        Ok(Some(if confirmed < committed {
            0
        } else {
            needed.min(mirrored)
        }))
    }

    /// Mirrors the ownership record. The hot commit it reads must be durable.
    pub(super) fn confirm_split(&self, split: &Split) -> Result<Ownership, HistoryError> {
        let own = {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            let since = split.confirmed.load(Ordering::Acquire);
            // A synced commit makes every commit before it durable too.
            hot::durably(&mut conn, |tx| {
                let count = hot::control(tx, "confirmations")?;
                hot::set(tx, "confirmations", count + 1)?;
                Ok(hot::ownership(tx, Some(since))?)
            })?
        };
        split.step("hot synced, ledger behind")?;
        split.store.confirm(&own)?;
        split.confirmed.store(own.version, Ordering::Release);
        Ok(own)
    }
}
