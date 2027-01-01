//! The connection seam of the query layer (ADR 0073, seam (a)).
//!
//! The query layer executes ONLY through [`ReadStore::with_read_conn`]. Nothing
//! in `query/` takes the store's writer lock or touches its connection field
//! directly.
//!
//! # Backing: a pool of read-only WAL connections
//!
//! A file-backed store serves `with_read_conn` from a [`ReadPool`] of
//! read-only connections to the same WAL database, so a search never holds the
//! writer connection (`ReadStore::conn`) and one slow query stalls neither the
//! exporter nor any other search. Writes stay on the writer connection.
//!
//! * **Consistency.** Each call runs `f` inside one deferred read transaction,
//!   so every statement `f` issues sees the same committed snapshot (WAL gives
//!   readers the last commit that preceded their first read and never a
//!   partial write). The transaction is rolled back on return, also when `f`
//!   errors or panics, so a pooled connection never pins an old snapshot.
//! * **Checkpointing.** A reader holding a snapshot only stops a checkpoint
//!   from copying frames past its read mark; the writer keeps appending to the
//!   WAL and the next checkpoint after the read finishes catches up. Readers
//!   never block the writer and the writer never blocks readers.
//! * **Size.** At most [`read_pool_size`] connections are open per store
//!   (`NANOBPMN_READ_POOL_SIZE`, default [`DEFAULT_READ_POOL_SIZE`], minimum [`MIN_READ_POOL_SIZE`]).
//!   They open lazily on demand; a caller that finds every connection busy
//!   waits for one to be returned (it never falls back to the writer lock).
//! * **Whole-table reads** (#4392) use a second pool of [`SCAN_POOL_SIZE`]
//!   connections, so they never take a reader an indexed search needs.
//! * **Split stores** (ADR 0075, Q5): a request that selects keys and then
//!   reads their rows holds [`ReadStore::pin`], so all its reads on its thread
//!   use one connection, and so one snapshot over the hot rows and the history.
//!   One that may read a whole table holds [`ReadStore::pin_scan`] instead,
//!   whose connection is of the scan pool.
//! * **In-memory stores** (no path, `:memory:`, `file:` URIs — see
//!   `search_file_for` in `store.rs`) cannot be reopened as the same database,
//!   so they keep reading through the single shared connection. That is the
//!   engine-wasm path, which is unchanged.

use std::cell::RefCell;
use std::panic::Location;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use rusqlite::Connection;

use super::ReadModelError;
use crate::ReadStore;
use crate::hold::{self, HeldGuard, Timer};
use crate::store::history::sources::{self, Attached, Sources};

/// Pool size used when `NANOBPMN_READ_POOL_SIZE` is unset or invalid.
pub const DEFAULT_READ_POOL_SIZE: usize = 4;

/// The smallest configured read pool (#4342): a slow search capped at half
/// the pool must always leave a reader free for other routes, which a pool
/// of one cannot do. A smaller `NANOBPMN_READ_POOL_SIZE` is raised to this.
pub const MIN_READ_POOL_SIZE: usize = 2;

/// The configured read-pool size: `NANOBPMN_READ_POOL_SIZE` (a positive
/// integer, at least [`MIN_READ_POOL_SIZE`]) or [`DEFAULT_READ_POOL_SIZE`].
pub fn read_pool_size() -> usize {
    parse_pool_size(std::env::var("NANOBPMN_READ_POOL_SIZE").ok().as_deref())
}

fn parse_pool_size(raw: Option<&str>) -> usize {
    raw.and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n >= 1)
        .map_or(DEFAULT_READ_POOL_SIZE, |n| n.max(MIN_READ_POOL_SIZE))
}

/// Connections for reads that may walk a whole table (#4392). They are apart
/// from the read pool, so such reads wait only for each other.
pub const SCAN_POOL_SIZE: usize = 2;

thread_local! {
    /// Pooled connections this thread holds. A thread that already holds one
    /// never waits for another (it could be waiting for itself).
    static HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };

    /// The connection every read of a pinned store uses on this thread, by its
    /// read pool.
    static PINNED: RefCell<Vec<(*const ReadPool, Rc<Connection>)>> =
        const { RefCell::new(Vec::new()) };
}

/// The snapshots a request reads its split stores from, until this is dropped
/// (see [`ReadStore::pin`]). Bound to its thread.
#[must_use = "the reads see one snapshot only while this is held"]
#[derive(Default)]
pub struct Pins {
    _held: Vec<Pin>,
    _unattributed: Vec<AttributionHold>,
}

/// Keeps the attribution of correlations (#4692) off a store without a second
/// connection: the one background write that would change which rows a
/// restricted caller sees between a page and its total.
struct AttributionHold(Arc<AtomicUsize>);

impl AttributionHold {
    fn of(store: &ReadStore) -> Self {
        let holds = Arc::clone(&store.attribution_holds);
        holds.fetch_add(1, Ordering::SeqCst);
        // An attribution that did not see the hold has the connection.
        drop(store.conn.lock().unwrap_or_else(|e| e.into_inner()));
        Self(holds)
    }
}

impl Drop for AttributionHold {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Pins {
    /// Pins each of `stores` for point and index-bounded reads.
    #[track_caller]
    pub fn over<'a>(stores: impl IntoIterator<Item = &'a ReadStore>) -> Self {
        Self::each(stores, false, false)
    }

    /// Pins each of `stores` for a request that may read a whole table.
    #[track_caller]
    pub fn scan_over<'a>(stores: impl IntoIterator<Item = &'a ReadStore>) -> Self {
        Self::each(stores, true, false)
    }

    /// [`Self::over`] that also pins each store that is not split (see
    /// [`Self::scan_snapshot_over`]).
    #[track_caller]
    pub fn snapshot_over<'a>(stores: impl IntoIterator<Item = &'a ReadStore>) -> Self {
        Self::each(stores, false, true)
    }

    /// [`Self::scan_over`] that also pins each store that is not split, for a
    /// request that joins rows of several stores and must not lose one to a
    /// removal in between. Every snapshot is taken now. An in-memory store has
    /// no second connection and so no snapshot: only the attribution of its
    /// correlations waits until this is dropped.
    #[track_caller]
    pub fn scan_snapshot_over<'a>(stores: impl IntoIterator<Item = &'a ReadStore>) -> Self {
        Self::each(stores, true, true)
    }

    #[track_caller]
    fn each<'a>(
        stores: impl IntoIterator<Item = &'a ReadStore>,
        scan: bool,
        unsplit: bool,
    ) -> Self {
        let mut pins = Self::default();
        for store in stores {
            if unsplit && store.read_pool.is_none() {
                pins._unattributed.push(AttributionHold::of(store));
            }
            pins._held.extend(Pin::of(store, scan, unsplit));
        }
        pins
    }
}

struct Pin {
    /// The read pool of the store, also when the connection is of its scan
    /// pool. Keeps the address in [`PINNED`] taken.
    pool: Arc<ReadPool>,
    /// `None` when the snapshot could not be taken.
    _conn: Option<PooledConn>,
}

impl Pin {
    /// `None` where there is nothing to do: one file unless `unsplit`, or
    /// pinned already.
    #[track_caller]
    fn of(store: &ReadStore, scan: bool, unsplit: bool) -> Option<Self> {
        let pool = store.read_pool.as_ref()?;
        if (pool.history.is_none() && !unsplit) || store.pinned_conn().is_some() {
            return None;
        }
        let from = |pool: &Arc<ReadPool>| -> rusqlite::Result<_> {
            let mut c = pool.acquire()?;
            let conn = c.conn.clone().ok_or(rusqlite::Error::InvalidQuery)?;
            c.request = pool.begin(&conn)?;
            if pool.history.is_none() {
                // `BEGIN` alone takes no snapshot; the first read does.
                conn.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |_| Ok(()))?;
            }
            Ok((conn, c))
        };
        // As in [`ReadStore::scan_conn`], a scan borrows a reader when it must.
        let taken = match store.scan_pool.as_ref().filter(|_| scan).map(from) {
            Some(Ok(taken)) => Ok(taken),
            Some(Err(_)) | None => from(pool),
        };
        let (conn, pooled) = match taken {
            Ok((conn, pooled)) => (conn, Some(pooled)),
            // The reads must fail, not each take a snapshot of its own: a
            // connection without tables, like [`ReadConn::Detached`].
            Err(e) => {
                tracing::warn!(error = %e, "read-model {} snapshot unavailable", pool.what);
                (Rc::new(Connection::open_in_memory().ok()?), None)
            }
        };
        PINNED.with(|p| p.borrow_mut().push((Arc::as_ptr(pool), conn)));
        Some(Self {
            pool: Arc::clone(pool),
            _conn: pooled,
        })
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let key = Arc::as_ptr(&self.pool);
        // Before `_conn`, which gives the connection back once it is the last.
        let conn = PINNED.with(|p| {
            let mut p = p.borrow_mut();
            let at = p.iter().position(|(k, _)| *k == key);
            at.map(|i| p.remove(i))
        });
        drop(conn);
    }
}

#[derive(Default)]
struct PoolState {
    idle: Vec<Connection>,
    opened: usize,
}

/// A bounded pool of read-only connections to one WAL database file.
pub(crate) struct ReadPool {
    what: &'static str,
    file: String,
    size: usize,
    state: Mutex<PoolState>,
    returned: Condvar,
    /// The history a split store's readers also answer from (ADR 0075).
    history: Option<Arc<Sources>>,
}

impl ReadPool {
    pub(crate) fn new(file: String, size: usize) -> Self {
        Self::named("read pool", file, size)
    }

    pub(crate) fn named(what: &'static str, file: String, size: usize) -> Self {
        Self {
            what,
            file,
            size: size.max(1),
            state: Mutex::new(PoolState::default()),
            returned: Condvar::new(),
            history: None,
        }
    }

    /// The same pool, whose readers also answer from `history` if there is any.
    pub(crate) fn over(mut self, history: Option<Arc<Sources>>) -> Self {
        self.history = history;
        self
    }

    /// Opens the read snapshot of a request on `conn`, over every store.
    fn begin(&self, conn: &Connection) -> rusqlite::Result<Option<Attached>> {
        conn.execute_batch("BEGIN")?;
        self.history
            .as_ref()
            .map(|h| sources::attach(conn, h))
            .transpose()
    }

    fn open(&self) -> rusqlite::Result<Connection> {
        let mut conn = Connection::open_with_flags(
            &self.file,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        super::step_budget::install(&mut conn)?;
        crate::backend::size_statement_cache(&conn);
        if self.history.is_some() {
            crate::store::history::shadow::install(&conn)?;
        }
        Ok(conn)
    }

    fn checked_out(
        self: &Arc<Self>,
        conn: Connection,
        at: &'static Location<'static>,
    ) -> PooledConn {
        HELD.with(|h| h.set(h.get().saturating_add(1)));
        PooledConn {
            pool: Arc::clone(self),
            at,
            since: Timer::start(),
            request: None,
            conn: Some(Rc::new(conn)),
        }
    }

    /// Takes an idle connection, opens a new one under the bound, or waits for
    /// one to be returned. A thread that already holds a pooled connection
    /// opens one past the bound instead of waiting (closed on return).
    #[track_caller]
    fn acquire(self: &Arc<Self>) -> rusqlite::Result<PooledConn> {
        hold::assert_may_block(self.what);
        let at = Location::caller();
        let nested = HELD.with(|h| h.get() > 0);
        let mut waited = None;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let idle = loop {
            if let Some(conn) = state.idle.pop() {
                break Some(conn);
            }
            if nested || state.opened < self.size {
                state.opened = state.opened.saturating_add(1);
                break None;
            }
            waited.get_or_insert_with(Timer::start);
            state =
                hold::off_worker(|| self.returned.wait(state)).unwrap_or_else(|e| e.into_inner());
        };
        drop(state);
        if let Some(since) = waited {
            hold::record_wait(
                &format!("{} (all {} connections busy)", self.what, self.size),
                since.elapsed(),
            );
        }
        let conn = match idle {
            Some(conn) => conn,
            None => match self.open() {
                Ok(conn) => conn,
                Err(e) => {
                    self.forget_one();
                    match self.wait_for_open_one(nested) {
                        Some(conn) => conn,
                        None => return Err(e),
                    }
                }
            },
        };
        Ok(self.checked_out(conn, at))
    }

    /// After a failed open (e.g. descriptor exhaustion): waits for one of the
    /// connections this pool already has. `None` when it has none, or when the
    /// caller holds one itself and could be waiting for itself.
    fn wait_for_open_one(&self, nested: bool) -> Option<Connection> {
        let since = Timer::start();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(conn) = state.idle.pop() {
                drop(state);
                hold::record_wait(
                    &format!("{} (a connection could not be opened)", self.what),
                    since.elapsed(),
                );
                return Some(conn);
            }
            if nested || state.opened == 0 {
                return None;
            }
            state =
                hold::off_worker(|| self.returned.wait(state)).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn forget_one(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.opened = state.opened.saturating_sub(1);
        drop(state);
        // Every waiter: one in `wait_for_open_one` must notice an empty pool.
        self.returned.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn history(&self) -> Option<Arc<Sources>> {
        self.history.clone()
    }

    #[cfg(test)]
    pub(crate) fn opened(&self) -> usize {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).opened
    }
}

/// A connection checked out of a [`ReadPool`]; returned on drop.
pub(crate) struct PooledConn {
    pool: Arc<ReadPool>,
    at: &'static Location<'static>,
    since: Timer,
    /// Ends the request on the history, on a split store.
    request: Option<Attached>,
    /// Shared only with the reads of a [`Pin`].
    conn: Option<Rc<Connection>>,
}

impl Drop for PooledConn {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else {
            return;
        };
        drop(self.request.take());
        HELD.with(|h| h.set(h.get().saturating_sub(1)));
        hold::released(self.pool.what, self.at, self.since);
        let Some(conn) = Rc::into_inner(conn) else {
            // A read outlived its pin and closes the connection.
            self.pool.forget_one();
            return;
        };
        // End the snapshot `read_conn` opened. A connection still inside a
        // transaction (the rollback itself failed) would pin a stale snapshot:
        // close it instead of reusing it.
        if !conn.is_autocommit() {
            let _ = conn.execute_batch("ROLLBACK");
        }
        let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
        if conn.is_autocommit() && state.opened <= self.pool.size {
            state.idle.push(conn);
            drop(state);
        } else {
            drop(state);
            drop(conn);
            self.pool.forget_one();
            return;
        }
        self.pool.returned.notify_one();
    }
}

/// A connection for one read, see [`ReadStore::read_conn`].
pub(crate) enum ReadConn<'a> {
    /// An in-memory store's only connection.
    Shared(HeldGuard<'a, Connection>),
    Pooled(PooledConn),
    /// The snapshot this thread holds on a split store ([`ReadStore::pin`]).
    Pinned(Rc<Connection>),
    /// No reader of a split store could open. The shared connection has only
    /// the hot rows, so this one has no tables: every query on it fails.
    Detached(Connection),
}

impl std::ops::Deref for ReadConn<'_> {
    type Target = Connection;

    #[allow(
        clippy::expect_used,
        reason = "`PooledConn::conn` is only taken by its `Drop`"
    )]
    fn deref(&self) -> &Connection {
        match self {
            Self::Shared(conn) => conn,
            Self::Detached(conn) => conn,
            Self::Pinned(conn) => conn,
            Self::Pooled(p) => p.conn.as_ref().expect("connection present until drop"),
        }
    }
}

impl ReadStore {
    /// Makes every read of this store on this thread see one snapshot until
    /// the guard is dropped (ADR 0075, Q5): what selects the keys of a page and
    /// what reads their rows are separate calls. Does nothing on a store that
    /// is not split, whose searches check the rows they read again.
    #[track_caller]
    pub fn pin(&self) -> Pins {
        Pins::over([self])
    }

    /// [`Self::pin`] for a request that may read a whole table: its reads,
    /// point reads included, use one connection of the scan pool, so it takes
    /// no reader an indexed search needs (#4392).
    #[track_caller]
    pub fn pin_scan(&self) -> Pins {
        Pins::scan_over([self])
    }

    fn pinned_conn(&self) -> Option<Rc<Connection>> {
        let key = Arc::as_ptr(self.read_pool.as_ref()?);
        PINNED.with(|p| {
            let p = p.borrow();
            let (_, conn) = p.iter().find(|(k, _)| *k == key)?;
            Some(Rc::clone(conn))
        })
    }

    /// The connection for a point or index-bounded read (#4392): a pooled
    /// read-only one inside one read snapshot, never the writer connection,
    /// so the read cannot queue behind an export batch, a prune or another
    /// read. An in-memory store has only the shared connection.
    #[track_caller]
    pub(crate) fn read_conn(&self) -> ReadConn<'_> {
        // The shared connection serves in-memory stores, and a file-backed one
        // only when no reader is open and none can be opened.
        self.pooled_from(self.read_pool.as_ref())
            .unwrap_or_else(|| {
                if self.split.is_some()
                    && let Ok(none) = Connection::open_in_memory()
                {
                    return ReadConn::Detached(none);
                }
                ReadConn::Shared(self.conn.lock().unwrap_or_else(|e| e.into_inner()))
            })
    }

    /// The connection for a read that may walk a whole table: like
    /// [`Self::read_conn`], from the separate scan pool. When that pool cannot
    /// open a single connection it borrows a reader: holding the writer
    /// connection for a whole scan would stall every other search.
    #[track_caller]
    pub(crate) fn scan_conn(&self) -> ReadConn<'_> {
        self.pooled_from(self.scan_pool.as_ref())
            .unwrap_or_else(|| self.read_conn())
    }

    /// [`Self::read_conn`] when an index bounds the read, else
    /// [`Self::scan_conn`].
    #[track_caller]
    pub(crate) fn read_or_scan_conn(&self, bounded: bool) -> ReadConn<'_> {
        if bounded {
            self.read_conn()
        } else {
            self.scan_conn()
        }
    }

    #[track_caller]
    fn pooled_from(&self, pool: Option<&Arc<ReadPool>>) -> Option<ReadConn<'_>> {
        if let Some(conn) = self.pinned_conn() {
            return Some(ReadConn::Pinned(conn));
        }
        let pool = pool?;
        pool.acquire()
            .and_then(|mut c| {
                let conn = c.conn.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
                c.request = pool.begin(conn)?;
                Ok(ReadConn::Pooled(c))
            })
            .inspect_err(|e| {
                tracing::warn!(error = %e, "read-model {} connection unavailable", pool.what);
            })
            .ok()
    }

    /// Runs `f` against a connection suitable for read-only queries.
    ///
    /// `f` must not write: on a file-backed store the connection is a pooled
    /// read-only one (see the module docs). All of `f` sees one snapshot.
    #[track_caller]
    pub fn with_read_conn<R>(
        &self,
        f: impl FnOnce(&Connection) -> Result<R, ReadModelError>,
    ) -> Result<R, ReadModelError> {
        let Some(pool) = self.read_pool.as_ref() else {
            if self.split.is_some() {
                return f(&self.read_conn());
            }
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            return f(&conn);
        };
        if let Some(conn) = self.pinned_conn() {
            return f(&conn);
        }
        let mut pooled = pool.acquire().map_err(ReadModelError::Sqlite)?;
        if pool.history.is_some() {
            let conn = pooled.conn.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
            // Dropping `pooled` ends the request and the transaction.
            pooled.request = pool.begin(conn)?;
            let out = f(conn);
            drop(pooled.request.take());
            if !conn.is_autocommit() {
                conn.execute_batch("ROLLBACK")?;
            }
            return out;
        }
        let conn = pooled
            .conn
            .as_ref()
            .ok_or(ReadModelError::Sqlite(rusqlite::Error::InvalidQuery))?;
        // Dropped (rolled back) before `pooled` returns the connection.
        let tx = conn
            .unchecked_transaction()
            .map_err(ReadModelError::Sqlite)?;
        let out = f(&tx);
        drop(tx);
        out
    }
}

/// Residual-predicate callback for [`ReadStore::select_keys`]: decides the
/// predicates SQL could not express for one candidate key, reading whatever it
/// needs through the same connection.
pub type ResidualFn<'a> =
    dyn FnMut(&Connection, i64, &[super::Predicate]) -> Result<bool, ReadModelError> + 'a;

/// Batched residual callback for [`super::select_page_batched`]: decides the
/// residual predicates for a batch of candidate keys, one verdict per key in
/// key-slice order.
pub type BatchResidualFn<'a> =
    dyn FnMut(&Connection, &[i64], &[super::Predicate]) -> Result<Vec<bool>, ReadModelError> + 'a;

impl ReadStore {
    /// Phase 1 of a search (ADR 0073) on this store: the page's keys, in sort
    /// order, under `opts`' row budget. The shared search pipelines reach it
    /// through `nanobpmn_search::source::ReadSource::select_keys`, so the
    /// gateway's sharded read model and engine-wasm's in-memory store run one
    /// pipeline; phase 2 fetches the wide rows for the returned keys only.
    pub fn select_keys(
        &self,
        resource: &super::ResourceDecl,
        spec: &super::QuerySpec,
        opts: super::ReadOptions,
        residual: &mut ResidualFn<'_>,
    ) -> Result<(super::Page<i64>, super::QueryStats), ReadModelError> {
        self.with_read_conn(|conn| {
            super::select_page(conn, resource, spec, opts, residual, |_, keys| {
                Ok(keys.to_vec())
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use nanobpmn_engine_core::Event;

    use super::{DEFAULT_READ_POOL_SIZE, ReadPool, parse_pool_size};
    use crate::ReadStore;

    /// Bound on how long a step that must NOT block may take before the test
    /// declares it blocked. It is a hang detector, not a synchronisation
    /// point: every ordering below is fixed by channels.
    const HANG: Duration = Duration::from_secs(20);

    fn created(instance_key: u64) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 42,
            version: 1,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    fn count(c: &rusqlite::Connection) -> Result<i64, super::ReadModelError> {
        Ok(c.query_row("SELECT count(*) FROM process_instances", [], |r| r.get(0))?)
    }

    fn scratch() -> std::path::PathBuf {
        crate::store::writability_tests::scratch_db()
    }

    fn cleanup(path: &std::path::Path) {
        let archive = path.with_file_name(format!(
            "{}.terminal-archive.sqlite",
            path.file_stem().unwrap().to_string_lossy()
        ));
        for base in [path, archive.as_path()] {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", base.display()));
            }
        }
    }

    /// #4392 review: a reader that cannot open a connection waits for an open
    /// one, and a scan borrows a reader; neither takes the writer connection.
    #[test]
    fn a_failed_open_never_takes_the_writer_connection() {
        let path = scratch();
        let mut store = ReadStore::open(Some(&path)).unwrap();
        let mut pool = Arc::new(ReadPool::new(path.to_string_lossy().into_owned(), 2));
        drop(pool.acquire().unwrap());
        let missing = path
            .with_extension("missing")
            .to_string_lossy()
            .into_owned();
        Arc::get_mut(&mut pool).unwrap().file = missing.clone();
        store.read_pool = Some(pool);
        store.scan_pool = Some(Arc::new(ReadPool::new(missing, 1)));

        let writer = store.conn.lock().unwrap();
        let only = store.read_conn();
        assert!(matches!(only, super::ReadConn::Pooled(_)));
        let (tx, rx) = mpsc::channel();
        let store = &store;
        std::thread::scope(|s| {
            s.spawn(move || {
                let scan = store.scan_conn();
                tx.send(matches!(scan, super::ReadConn::Pooled(_))).unwrap();
            });
            // It has nowhere to go until the only open reader is returned.
            assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
            drop(only);
            let pooled = rx.recv_timeout(HANG);
            drop(writer);
            assert_eq!(pooled, Ok(true), "the scan queued for the writer");
        });
        cleanup(&path);
    }

    /// A long-running read (parked mid-query on a channel) blocks neither a
    /// concurrent read nor the writer, and keeps one consistent snapshot
    /// while the writer commits underneath it.
    #[test]
    fn a_long_read_blocks_neither_a_concurrent_read_nor_the_writer() {
        let path = scratch();
        let mut store = ReadStore::open(Some(&path)).unwrap();
        // Pin two readers: the test needs a second concurrent read, so it
        // must not inherit `NANOBPMN_READ_POOL_SIZE` (which may be 1).
        let file = path.to_string_lossy().into_owned();
        store.read_pool = Some(Arc::new(ReadPool::new(file, 2)));
        store.export(&[&created(1)]).unwrap();

        let (started_tx, started_rx) = mpsc::channel::<i64>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let store = &store;
        std::thread::scope(|s| {
            let long = s.spawn(move || {
                store
                    .with_read_conn(|c| {
                        let before = count(c)?;
                        started_tx.send(before).unwrap();
                        release_rx.recv().unwrap();
                        Ok((before, count(c)?))
                    })
                    .unwrap()
            });
            assert_eq!(started_rx.recv().unwrap(), 1);

            // While the long read is parked: a second read and a write, on
            // another thread so a regression shows up as a failure, not a hang.
            s.spawn(move || {
                let concurrent = store.with_read_conn(count).unwrap();
                assert_eq!(concurrent, 1);
                store.export(&[&created(2)]).unwrap();
                let after_write = store.with_read_conn(count).unwrap();
                assert_eq!(after_write, 2, "a new read sees the committed write");
                done_tx.send(()).unwrap();
            });
            let unblocked = done_rx.recv_timeout(HANG);
            // Release first, so a failure ends the test instead of deadlocking
            // the scope on the parked threads.
            release_tx.send(()).unwrap();
            assert!(
                unblocked.is_ok(),
                "a concurrent read or the writer blocked behind the long read"
            );
            let (before, after) = long.join().unwrap();
            assert_eq!((before, after), (1, 1), "the long read kept its snapshot");
        });
        assert_eq!(store.with_read_conn(count).unwrap(), 2);
        cleanup(&path);
    }

    /// The pool never opens more than its size: with one connection, a
    /// second reader waits for the first to return it, then reuses it.
    #[test]
    fn the_pool_is_bounded_and_reuses_connections() {
        let path = scratch();
        let store = ReadStore::open(Some(&path)).unwrap();
        let file = path.to_string_lossy().into_owned();
        drop(store);
        let pool = &Arc::new(ReadPool::new(file, 1));
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        std::thread::scope(|s| {
            s.spawn(move || {
                let _c = pool.acquire().unwrap();
                held_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            held_rx.recv().unwrap();
            let waiter = s.spawn(|| pool.acquire().map(|_| ()).unwrap());
            assert_eq!(pool.opened(), 1);
            release_tx.send(()).unwrap();
            waiter.join().unwrap();
        });
        assert_eq!(pool.opened(), 1);
        cleanup(&path);
    }

    /// A failing or panicking callback rolls back its read transaction, so
    /// the returned connection sees later commits.
    #[test]
    fn a_failed_read_does_not_pin_a_stale_snapshot() {
        let path = scratch();
        let store = ReadStore::open(Some(&path)).unwrap();
        let err = store.with_read_conn(|c| {
            count(c)?;
            Err::<(), _>(super::ReadModelError::RowBudgetExceeded { budget: 0 })
        });
        assert!(err.is_err());
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            store.with_read_conn(|c| -> Result<(), _> {
                count(c)?;
                panic!("callback panicked")
            })
        }));
        assert!(panicked.is_err());
        store.export(&[&created(7)]).unwrap();
        assert_eq!(store.with_read_conn(count).unwrap(), 1);
        drop(store);
        cleanup(&path);
    }

    /// Pooled connections are read-only: a write through the seam fails.
    #[test]
    fn pooled_connections_reject_writes() {
        let path = scratch();
        let store = ReadStore::open(Some(&path)).unwrap();
        let res = store.with_read_conn(|c| Ok(c.execute("DELETE FROM process_instances", [])?));
        assert!(res.is_err());
        drop(store);
        cleanup(&path);
    }

    /// An in-memory store (the engine-wasm path) has no pool and reads
    /// through its single connection.
    #[test]
    fn in_memory_stores_read_through_the_shared_connection() {
        let store = ReadStore::open(None).unwrap();
        assert!(store.read_pool.is_none());
        store.export(&[&created(3)]).unwrap();
        assert_eq!(store.with_read_conn(count).unwrap(), 1);
    }

    #[test]
    fn pool_size_parses_positive_integers_only() {
        assert_eq!(parse_pool_size(None), DEFAULT_READ_POOL_SIZE);
        assert_eq!(parse_pool_size(Some(" 8 ")), 8);
        assert_eq!(parse_pool_size(Some("0")), DEFAULT_READ_POOL_SIZE);
        assert_eq!(parse_pool_size(Some("x")), DEFAULT_READ_POOL_SIZE);
        // #4342: a pool of one would let one slow search hold every reader.
        assert_eq!(parse_pool_size(Some("1")), super::MIN_READ_POOL_SIZE);
        assert_eq!(parse_pool_size(Some("2")), 2);
    }
}
