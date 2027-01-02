//! The stores one request reads from: the hot snapshot of its connection, and
//! the history segments that snapshot owns (ADR 0075, Q1).
//!
//! The hot snapshot is taken first and says which copies count. A segment is
//! opened only when a query needs it, and then shows exactly those copies: a
//! batch the snapshot has not committed is hidden, and the copy it replaced is
//! put back. Nothing the snapshot needs is removed before the request ends,
//! because [`Sources::readers_before`] holds the removal back.
//!
//! The attribution of correlations (#4692) changes rows of a segment in place,
//! outside the hot store's commits. [`Fills`] says which requests see it, so
//! that a segment opened twice shows one request the same rows.
//!
//! A request is found by the handle of its connection, on its own thread, so
//! the virtual tables ([`super::shadow`]) and the query layer use the same one.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};

use rusqlite::{Connection, params};

pub(crate) use super::ranges::Ranges;
use super::shadow::Statements;
use super::{HistoryError, HistoryStore, Purge, Segment, UnitId, codec, hot, sqlite};
use crate::query::step_budget::{self, settle, with_step_budget};
use crate::query::{Allowance, Predicate, QueryStats, ReadModelError, ResourceDecl};
use crate::store::{
    CORRELATION_DEFINITION_COLS, PROCESS_INSTANCE_HISTORY_TABLES, UnattributedCorrelation,
};

/// Segments the requests of one thread keep open together: a search over many
/// shards holds a request on each. It reads any number, one after another.
const OPEN_PER_THREAD: usize = 16;

/// Segment connections kept for the next request, over all segments.
const IDLE: usize = 32;

/// Reads one store of a request, in which the resource is named as given, on
/// what is left of the allowance.
type Visit<'a> = dyn FnMut(&Connection, &ResourceDecl, &mut Allowance) -> Result<ControlFlow<()>, ReadModelError>
    + 'a;

/// What the requests of one split store share.
pub(crate) struct Sources {
    store: Arc<dyn HistoryStore>,
    idle: Mutex<Vec<(u64, Source)>>,
    readers: Mutex<Readers>,
    /// Per segment, the ranges as of a `last_seq`.
    ranges: Mutex<BTreeMap<u64, (u64, Arc<Ranges>)>>,
    fills: Mutex<Fills>,
}

/// The attributions written to segments while a request runs that must not see
/// them. Kept in memory: a request does not outlive the process either.
#[derive(Default)]
struct Fills {
    /// The newest one that is committed. A request sees those up to the one it
    /// began with.
    done: u64,
    /// Per running request, by its token, what `done` was when it began.
    seen: BTreeMap<u64, u64>,
    /// By number and segment, the rows one fills. Entered before the commit.
    rows: Vec<(u64, u64, Vec<UnattributedCorrelation>)>,
}

impl Fills {
    /// Forgets what every running request sees, and every later one will.
    fn forget(&mut self) {
        let oldest = self.seen.values().copied().min().unwrap_or(self.done);
        self.rows.retain(|(n, _, _)| *n > oldest);
    }
}

/// The running requests and the removal version each one's snapshot has.
#[derive(Default)]
struct Readers {
    next: u64,
    versions: BTreeMap<u64, u64>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Sources {
    pub(super) fn new(store: Arc<dyn HistoryStore>) -> Self {
        Self {
            store,
            idle: Mutex::default(),
            readers: Mutex::default(),
            ranges: Mutex::default(),
            fills: Mutex::default(),
        }
    }

    /// Runs `write`, which fills rows of segment `id` and names them to its
    /// argument before it commits. Requests that run already do not see them.
    /// The caller holds the mover lock, so there is one at a time.
    pub(super) fn fill<T>(
        &self,
        id: u64,
        write: impl FnOnce(&mut dyn FnMut(&[UnattributedCorrelation])) -> T,
    ) -> T {
        let result = write(&mut |rows| {
            let mut fills = lock(&self.fills);
            let n = fills.done.saturating_add(1);
            if !rows.is_empty() {
                fills.rows.push((n, id, rows.to_vec()));
            }
        });
        // Also after a failed commit: its rows are without a value either way.
        let mut fills = lock(&self.fills);
        fills.done = fills.done.saturating_add(1);
        fills.forget();
        result
    }

    /// The rows of segment `id` that were filled after request `token` began.
    fn unseen_fills(&self, id: u64, token: u64) -> Vec<UnattributedCorrelation> {
        let fills = lock(&self.fills);
        let seen = fills.seen.get(&token).copied().unwrap_or(0);
        fills
            .rows
            .iter()
            .filter(|(n, segment, _)| *n > seen && *segment == id)
            .flat_map(|(_, _, rows)| rows.iter().copied())
            .collect()
    }

    #[cfg(test)]
    pub(super) fn kept_fills(&self) -> usize {
        lock(&self.fills).rows.len()
    }

    /// Whether a running request may still need what version `version` removes.
    /// The version must be committed: a request that starts later has it.
    pub(super) fn readers_before(&self, version: u64) -> bool {
        lock(&self.readers).versions.values().any(|v| *v < version)
    }

    /// Closes what is kept of segment `id`, whose file goes away.
    pub(super) fn retire(&self, id: u64) {
        lock(&self.idle).retain(|(i, _)| *i != id);
        lock(&self.ranges).remove(&id);
    }

    fn ranges(&self, hot: &Connection, s: &Segment) -> rusqlite::Result<Arc<Ranges>> {
        if let Some((seq, r)) = lock(&self.ranges).get(&s.id)
            && *seq == s.last_seq
        {
            return Ok(Arc::clone(r));
        }
        let r = Arc::new(Ranges::load(hot, s)?);
        lock(&self.ranges).insert(s.id, (s.last_seq, Arc::clone(&r)));
        Ok(r)
    }
}

/// What the hot snapshot says about the history.
struct Snapshot {
    version: u64,
    committed_seq: u64,
    segments: Vec<(Segment, Arc<Ranges>)>,
    purges: Vec<Purge>,
    /// Deletions some segment still has to apply, with their versions.
    tombstones: Vec<(i64, u64)>,
}

impl Snapshot {
    /// `None` while the hot store is being rebuilt.
    fn load(hot: &Connection, shared: &Sources) -> rusqlite::Result<Option<Self>> {
        if hot::control(hot, "rebuilding")? != 0 {
            return Ok(None);
        }
        let segments = hot::segments(hot)?;
        let applied = segments.iter().map(|s| s.applied).min().unwrap_or(0);
        Ok(Some(Self {
            version: hot::control(hot, "version")? as u64,
            committed_seq: hot::control(hot, "committed_seq")? as u64,
            purges: hot
                .prepare_cached("SELECT * FROM split_purges")?
                .query_map([], sqlite::purge_row)?
                .collect::<rusqlite::Result<_>>()?,
            tombstones: hot
                .prepare_cached(
                    "SELECT key, version FROM split_tombstones WHERE version > ?1 AND revoked = 0",
                )?
                .query_map([applied as i64], |r| {
                    Ok((r.get(0)?, r.get::<_, i64>(1)? as u64))
                })?
                .collect::<rusqlite::Result<_>>()?,
            segments: segments
                .into_iter()
                .map(|s| Ok((shared.ranges(hot, &s)?, s)))
                .map(|r: rusqlite::Result<_>| r.map(|(r, s)| (s, r)))
                .collect::<rusqlite::Result<_>>()?,
        }))
    }
}

/// An open segment. An unqualified history table in it is what the request sees.
pub(super) struct Source {
    /// Goes before `conn`: a connection closes only without statements.
    pub(super) statements: Statements,
    pub(super) conn: Connection,
    /// It has temporary views for this request alone.
    overlaid: bool,
}

/// One running request on a split store.
pub(crate) struct Request {
    shared: Arc<Sources>,
    token: u64,
    snapshot: Option<Snapshot>,
    /// Least recently used first.
    open: RefCell<Vec<(u64, Rc<Source>)>>,
    /// The steps of opening segments outside every allowance, for a lookup
    /// between two reads that have one. The next [`Request::visit`] pays them.
    owed: Cell<u64>,
}

thread_local! {
    static REQUESTS: RefCell<Vec<(usize, Rc<Request>)>> = const { RefCell::new(Vec::new()) };
}

/// Ends the request of a connection when dropped. Bound to its thread.
pub(crate) struct Attached {
    handle: usize,
    _thread: std::marker::PhantomData<Rc<()>>,
}

impl Drop for Attached {
    fn drop(&mut self) {
        // Dropped outside the borrow: closing files must not run inside it.
        let ended = REQUESTS.with(|r| {
            let mut r = r.borrow_mut();
            let at = r.iter().rposition(|(h, _)| *h == self.handle);
            at.map(|i| r.remove(i))
        });
        drop(ended);
    }
}

fn handle(conn: &Connection) -> usize {
    // SAFETY: the handle is only compared, never used.
    unsafe { conn.handle() as usize }
}

/// Starts the request of `conn`, which is in a read transaction. That
/// transaction's snapshot is taken here.
pub(crate) fn attach(conn: &Connection, shared: &Arc<Sources>) -> rusqlite::Result<Attached> {
    // Registered before the snapshot, so no removal slips in between.
    let token = {
        let mut readers = lock(&shared.readers);
        readers.next += 1;
        let token = readers.next;
        readers.versions.insert(token, 0);
        token
    };
    {
        let mut fills = lock(&shared.fills);
        let done = fills.done;
        fills.seen.insert(token, done);
    }
    let mut request = Request {
        shared: Arc::clone(shared),
        token,
        snapshot: None,
        open: RefCell::default(),
        owed: Cell::default(),
    };
    request.snapshot = Snapshot::load(conn, shared)?;
    let version = request.snapshot.as_ref().map_or(u64::MAX, |s| s.version);
    lock(&shared.readers).versions.insert(token, version);
    let handle = handle(conn);
    REQUESTS.with(|r| r.borrow_mut().push((handle, Rc::new(request))));
    Ok(Attached {
        handle,
        _thread: std::marker::PhantomData,
    })
}

/// The request running on the connection with this handle.
pub(super) fn request_of(handle: usize) -> Option<Rc<Request>> {
    REQUESTS.with(|r| {
        let r = r.borrow();
        r.iter()
            .rev()
            .find(|(h, _)| *h == handle)
            .map(|(_, q)| Rc::clone(q))
    })
}

/// The request to run a query on `resource` with, source by source. `None`
/// when `conn` is no reader of a split store or the table never moves.
pub(crate) fn placed(conn: &Connection, resource: &ResourceDecl) -> Option<Rc<Request>> {
    hot_name(resource.table)?;
    request_of(handle(conn))
}

/// `resource` as the hot rows alone.
pub(crate) fn on_hot(resource: &ResourceDecl) -> ResourceDecl {
    ResourceDecl {
        table: hot_name(resource.table).unwrap_or(resource.table),
        ..*resource
    }
}

/// Whether a query on `conn` may name an index of `table`: a view over a
/// segment, and the front of a split store, have none.
pub(crate) fn is_indexed(conn: &Connection, table: &str) -> bool {
    table.starts_with("main.")
        || !conn
            .prepare_cached("SELECT 1 FROM temp.sqlite_schema WHERE name = ?1")
            .and_then(|mut s| s.exists([table]))
            .unwrap_or(false)
}

/// `main.<table>` of a history table: the hot rows without the history.
fn hot_name(table: &str) -> Option<&'static str> {
    static NAMES: LazyLock<BTreeMap<&'static str, String>> = LazyLock::new(|| {
        PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .map(|(t, _)| (*t, format!("main.{t}")))
            .collect()
    });
    NAMES.get(table).map(String::as_str)
}

impl Request {
    fn snapshot(&self) -> Result<&Snapshot, HistoryError> {
        self.snapshot.as_ref().ok_or(HistoryError::Rebuilding)
    }

    /// The newest batch this request sees.
    pub(crate) fn committed_seq(&self) -> Result<u64, HistoryError> {
        Ok(self.snapshot()?.committed_seq)
    }

    /// The segments that took a batch after batch `seq`, newest first.
    pub(crate) fn segments_since(&self, seq: u64) -> Result<Vec<u64>, HistoryError> {
        let segments = self.snapshot()?.segments.iter().rev();
        Ok(segments
            .filter(|(s, _)| s.last_seq > seq)
            .map(|(s, _)| s.id)
            .collect())
    }

    /// Runs `read` on segment `id`. `main.<table>` is all the file holds there,
    /// void copies too, with its indexes.
    pub(crate) fn on_segment<T>(
        &self,
        id: u64,
        read: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let snapshot = self.snapshot()?;
        let (segment, _) = snapshot
            .segments
            .iter()
            .find(|(s, _)| s.id == id)
            .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        read(&self.source(segment)?.conn)
    }

    /// Calls `each` with the hot store and then, newest first, with every
    /// segment that may hold a match, and with `resource` as it is named there.
    /// `skip` is asked right before a segment is opened. Opening one is paid
    /// from `left`: what a snapshot must hide or put back is read then.
    pub(crate) fn visit(
        &self,
        hot: &Connection,
        resource: &ResourceDecl,
        predicates: &[Predicate],
        left: &mut Allowance,
        skip: &dyn Fn(&Ranges) -> bool,
        each: &mut Visit<'_>,
    ) -> Result<(), ReadModelError> {
        let snapshot = self.snapshot().map_err(rusqlite::Error::from)?;
        left.charge(&QueryStats {
            vm_steps: self.owed.take(),
            ..QueryStats::default()
        });
        if each(hot, &on_hot(resource), left)?.is_break() {
            return Ok(());
        }
        for (s, ranges) in snapshot.segments.iter().rev() {
            if ranges.excludes(resource, predicates) || skip(ranges) {
                continue;
            }
            let source = left.pay(|_| Ok(self.source(s).map_err(rusqlite::Error::from)?))?;
            if each(&source.conn, resource, left)?.is_break() {
                break;
            }
        }
        Ok(())
    }

    /// The segments that may hold a row of `table` whose columns have the
    /// values in `equal`, oldest first.
    pub(super) fn holding(
        &self,
        table: &str,
        equal: &[(&str, i64)],
    ) -> Result<Vec<Segment>, HistoryError> {
        let owner = PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .find(|(t, _)| *t == table)
            .map(|(_, c)| *c);
        Ok(self
            .snapshot()?
            .segments
            .iter()
            .filter(|(s, ranges)| {
                !equal.iter().any(|(column, v)| {
                    (Some(*column) == owner && !(s.min_key..=s.max_key).contains(v))
                        || ranges.lacks(table, column, *v)
                })
            })
            .map(|(s, _)| s.clone())
            .collect())
    }

    /// Segment `s`, opened if it is not.
    pub(super) fn source(&self, s: &Segment) -> Result<Rc<Source>, HistoryError> {
        {
            let mut open = self.open.borrow_mut();
            if let Some(i) = open.iter().position(|(id, _)| *id == s.id) {
                let found = open.remove(i);
                let source = Rc::clone(&found.1);
                open.push(found);
                return Ok(source);
            }
        }
        self.make_room()?;
        let source = Rc::new(if step_budget::is_armed() {
            self.open_source(s)?
        } else {
            let (source, cost) = with_step_budget(u64::MAX, || self.open_source(s));
            self.owed.set(self.owed.get().saturating_add(cost.steps));
            source?
        });
        self.open.borrow_mut().push((s.id, Rc::clone(&source)));
        Ok(source)
    }

    /// Closes segments nothing reads, of this request first, until this thread
    /// may open one more. One with a statement still running stays.
    fn make_room(&self) -> Result<(), HistoryError> {
        // Closed outside the borrow, like an ended request.
        let all: Vec<Rc<Request>> =
            REQUESTS.with(|r| r.borrow().iter().map(|(_, q)| Rc::clone(q)).collect());
        let others = || {
            all.iter()
                .map(Rc::as_ref)
                .filter(|q| q.token() != self.token())
        };
        let count = |q: &Request| q.open.borrow().len();
        while others().map(count).sum::<usize>() + count(self) >= OPEN_PER_THREAD {
            if !self.close_unused() && !others().any(Self::close_unused) {
                return Err(HistoryError::Blocked(format!(
                    "this request reads {OPEN_PER_THREAD} history segments at once"
                )));
            }
        }
        Ok(())
    }

    /// Which request this is, over all stores.
    fn token(&self) -> (*const Sources, u64) {
        (Arc::as_ptr(&self.shared), self.token)
    }

    /// Closes the least recently used segment nothing reads; whether one was.
    fn close_unused(&self) -> bool {
        let unused = {
            let mut open = self.open.borrow_mut();
            let at = open.iter().position(|(_, s)| Rc::strong_count(s) == 1);
            at.map(|i| open.remove(i))
        };
        unused.is_some_and(|(id, source)| {
            self.release(id, source);
            true
        })
    }

    #[cfg(test)]
    pub(super) fn open_segments(&self) -> usize {
        self.open.borrow().len()
    }

    fn release(&self, id: u64, source: Rc<Source>) {
        let Some(source) = Rc::into_inner(source) else {
            return;
        };
        if source.overlaid || source.conn.execute_batch("ROLLBACK").is_err() {
            return;
        }
        let mut idle = lock(&self.shared.idle);
        if idle.len() >= IDLE {
            idle.remove(0);
        }
        idle.push((id, source));
    }

    fn open_source(&self, s: &Segment) -> Result<Source, HistoryError> {
        let snapshot = self.snapshot()?;
        let kept = {
            let mut idle = lock(&self.shared.idle);
            let at = idle.iter().rposition(|(id, _)| *id == s.id);
            at.map(|i| idle.remove(i).1)
        };
        let mut source = match kept {
            Some(source) => source,
            None => {
                let mut conn = self.shared.store.open_source(s.id)?;
                step_budget::install(&mut conn)?;
                crate::backend::size_statement_cache(&conn);
                conn.pragma_update(None, "query_only", true)?;
                Source {
                    statements: Statements::default(),
                    conn,
                    overlaid: false,
                }
            }
        };
        source.conn.execute_batch("BEGIN")?;
        if sqlite::removed_version(&source.conn)? > snapshot.version {
            return Err(HistoryError::Stale);
        }
        // After the first read, which fixed what of the file is seen: a fill in
        // it is listed by now.
        let unseen = self.shared.unseen_fills(s.id, self.token);
        source.overlaid = overlay(&source.conn, snapshot, s, &unseen)?;
        Ok(source)
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        for (id, source) in std::mem::take(self.open.get_mut()) {
            self.release(id, source);
        }
        lock(&self.shared.readers).versions.remove(&self.token);
        let mut fills = lock(&self.shared.fills);
        fills.seen.remove(&self.token);
        fills.forget();
    }
}

/// Puts views over the history tables of `conn` when its rows are not those
/// `snapshot` sees, and `unseen` are attributed too late for it; whether it did.
fn overlay(
    conn: &Connection,
    snapshot: &Snapshot,
    s: &Segment,
    unseen: &[UnattributedCorrelation],
) -> Result<bool, HistoryError> {
    let mut void: BTreeSet<(UnitId, i64)> = BTreeSet::new();
    for p in &snapshot.purges {
        let (kind, key, sub) = p.id.parts();
        void.extend(sqlite::units_where(
            conn,
            "kind = ?1 AND key = ?2 AND sub = ?3 AND seq <= ?4",
            &[kind, key, sub, p.upto_seq as i64],
        )?);
    }
    for (key, _) in snapshot.tombstones.iter().filter(|(_, v)| *v > s.applied) {
        void.extend(sqlite::units_where(conn, sqlite::BELONGS, &[*key])?);
    }
    let committed = snapshot.committed_seq as i64;
    // Units whose copy in the tables does not count.
    let mut hidden: BTreeSet<UnitId> = sqlite::units_where(conn, "seq > ?1", &[committed])?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let mut current = conn.prepare_cached(
        "SELECT 1 FROM split_units \
         WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND seq = ?4 AND body IS NULL",
    )?;
    for (id, seq) in &void {
        let (kind, key, sub) = id.parts();
        if current.exists(params![kind, key, sub, seq])? {
            hidden.insert(*id);
        }
        settle(&current)?;
    }
    // Units without a copy in the tables: the batch that replaced it was
    // refused and is gone again, but this snapshot still sees the replaced one.
    let replaced = sqlite::units_where(
        conn,
        "body IS NOT NULL AND seq <= ?1 AND NOT EXISTS (SELECT 1 FROM split_units c \
         WHERE c.kind = split_units.kind AND c.key = split_units.key \
         AND c.sub = split_units.sub AND c.body IS NULL)",
        &[committed],
    )?;
    hidden.extend(
        replaced
            .into_iter()
            .filter(|copy| !void.contains(copy))
            .map(|(id, _)| id),
    );
    if hidden.is_empty() && unseen.is_empty() {
        return Ok(false);
    }
    // The newest replaced copy that counts, where the one in the tables does not.
    let mut old = Vec::new();
    for id in &hidden {
        let (kind, key, sub) = id.parts();
        let mut stmt = conn.prepare_cached(
            "SELECT seq, body FROM split_units WHERE kind = ?1 AND key = ?2 AND sub = ?3 \
             AND body IS NOT NULL AND seq <= ?4 ORDER BY seq DESC",
        )?;
        let mut rows = stmt.query(params![kind, key, sub, committed])?;
        while let Some(r) = rows.next()? {
            if !void.contains(&(*id, r.get(0)?)) {
                old.extend(codec::decode(&r.get::<_, Vec<u8>>(1)?)?);
                break;
            }
        }
        drop(rows);
        settle(&stmt)?;
    }
    conn.pragma_update(None, "query_only", false)?;
    conn.execute_batch(
        "CREATE TEMP TABLE split_hidden (kind INTEGER, key INTEGER, sub INTEGER, \
         PRIMARY KEY (kind, key, sub)) WITHOUT ROWID; \
         CREATE TEMP TABLE split_unfilled (message_key INTEGER, subscription_key INTEGER, \
         instance_key INTEGER, PRIMARY KEY (message_key, subscription_key, instance_key)) \
         WITHOUT ROWID;",
    )?;
    let mut unfill =
        conn.prepare("INSERT OR IGNORE INTO temp.split_unfilled VALUES (?1, ?2, ?3)")?;
    for row in unseen {
        unfill.execute(params![
            row.message_key as i64,
            row.subscription_key as i64,
            row.instance_key as i64
        ])?;
        settle(&unfill)?;
    }
    let mut hide = conn.prepare("INSERT INTO temp.split_hidden VALUES (?1, ?2, ?3)")?;
    for id in &hidden {
        let (kind, key, sub) = id.parts();
        hide.execute(params![kind, key, sub])?;
        settle(&hide)?;
    }
    for (t, column) in PROCESS_INSTANCE_HISTORY_TABLES {
        // The two kinds of `UnitId::parts`.
        let mut seen =
            format!("{column} NOT IN (SELECT key FROM temp.split_hidden WHERE kind = 0)");
        if *t == codec::CORRELATIONS {
            seen.push_str(
                " AND NOT EXISTS (SELECT 1 FROM temp.split_hidden h WHERE h.kind = 1 \
                 AND h.key = message_key AND h.sub = subscription_key)",
            );
        }
        conn.execute_batch(&format!(
            "CREATE TEMP TABLE split_old_{t} AS SELECT * FROM main.{t} WHERE 0;"
        ))?;
        let unfilled = *t == codec::CORRELATIONS && !unseen.is_empty();
        if unfilled {
            put_back_unfilled(conn, t, &mut seen)?;
        }
        let rowid = if has_rowid(conn, t) {
            "rowid AS rowid, "
        } else {
            ""
        };
        // `split_old_*` has no keys, so its own rowids only count its rows.
        let old_rowid = match rowid_key(conn, t)? {
            Some(key) => format!("\"{key}\" AS rowid, "),
            None => rowid.to_owned(),
        };
        for rows in old.iter().filter(|r| r.table == *t) {
            codec::write_rows_to(conn, &format!("temp.split_old_{t}"), rows)?;
        }
        if unfilled {
            // Also in a replaced copy, which was made after the attribution.
            let nulls: Vec<String> = CORRELATION_DEFINITION_COLS
                .iter()
                .map(|c| format!("{c} = NULL"))
                .collect();
            let mut clear = conn.prepare(&format!(
                "UPDATE temp.split_old_{t} SET {} WHERE (message_key, subscription_key, \
                 instance_key) IN (SELECT * FROM temp.split_unfilled)",
                nulls.join(", ")
            ))?;
            clear.execute([])?;
            settle(&clear)?;
        }
        conn.execute_batch(&format!(
            "CREATE TEMP VIEW {t} AS SELECT {rowid}* FROM main.{t} WHERE {seen} \
             UNION ALL SELECT {old_rowid}* FROM temp.split_old_{t};"
        ))?;
    }
    conn.pragma_update(None, "query_only", true)?;
    Ok(true)
}

/// Copies the rows of `table` in `temp.split_unfilled` that meet `seen` to the
/// old ones, each with its rowid, and takes them out of `seen`.
fn put_back_unfilled(
    conn: &Connection,
    table: &str,
    seen: &mut String,
) -> Result<(), HistoryError> {
    let columns: Vec<String> = conn
        .prepare(&format!("PRAGMA main.table_info({table})"))?
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<rusqlite::Result<_>>()?;
    let columns = columns.join(", ");
    // From the few filled rows into the table, by its primary key.
    let mut copy = conn.prepare(&format!(
        "INSERT INTO temp.split_old_{table} (rowid, {columns}) \
         SELECT rowid, {columns} FROM main.{table} WHERE {seen} \
         AND (message_key, subscription_key) IN \
         (SELECT message_key, subscription_key FROM temp.split_unfilled) \
         AND (message_key, subscription_key, instance_key) IN \
         (SELECT * FROM temp.split_unfilled)"
    ))?;
    copy.execute([])?;
    settle(&copy)?;
    seen.push_str(
        " AND NOT EXISTS (SELECT 1 FROM temp.split_unfilled f \
         WHERE f.message_key = correlated_message_subscriptions.message_key \
         AND f.subscription_key = correlated_message_subscriptions.subscription_key \
         AND f.instance_key = correlated_message_subscriptions.instance_key)",
    );
    Ok(())
}

/// The column of `table` that is its rowid: an `INTEGER` that is the whole
/// primary key.
pub(super) fn rowid_key(conn: &Connection, table: &str) -> rusqlite::Result<Option<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA main.table_info({table})"))?;
    let mut key: Vec<(String, String)> = Vec::new();
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        if r.get::<_, i64>(5)? > 0 {
            key.push((r.get(1)?, r.get(2)?));
        }
    }
    Ok(match key.pop() {
        Some((column, ty))
            if key.is_empty() && ty.eq_ignore_ascii_case("INTEGER") && has_rowid(conn, table) =>
        {
            Some(column)
        }
        _ => None,
    })
}

/// Whether the rows of `table` have a rowid.
pub(super) fn has_rowid(conn: &Connection, table: &str) -> bool {
    conn.prepare(&format!("SELECT rowid FROM main.{table} LIMIT 0"))
        .is_ok()
}
