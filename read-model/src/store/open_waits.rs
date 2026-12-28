//! Keyset pages of the OPEN wait-state sources (#3756): the jobs, message
//! subscriptions, user tasks and timer / signal / conditional waits an element
//! instance can be parked on, in one canonical order.
//!
//! The wait-states search combines four tables, so it cannot be one
//! [`ResourceDecl`](crate::query::ResourceDecl) of the generic query layer.
//! This is its adapter onto the layer's rules (ADR 0073): every read runs
//! through [`ReadStore::with_read_conn`] (the read-only pool, never the
//! writer's lock), pages are keyset pages (`(element_instance_key, source
//! key) > cursor … LIMIT n`, never `OFFSET`), and each source is read through
//! a declared `qx_` index ordered by that key
//! ([`crate::query::resources::agent_wait::INDEXES`]), so a page reads
//! O(page) index entries per source instead of every open wait state.
//!
//! The order is ascending `(element_instance_key, source key)` in UNSIGNED key
//! order (engine keys are `u64` stored as `i64`), the default order of the
//! wait-states search. Each source is read in two segments, the non-negative
//! then the negative `element_instance_key` half; within a segment signed and
//! unsigned order agree, so SQLite can walk the index in order.

use std::collections::{BTreeSet, HashMap};

use nanobpmn_engine_core::{JobState, Key, UserTaskState};
use rusqlite::Connection;

use super::{
    EVENT_WAIT_COLS, EventWaitRow, EventWaitType, JOB_COLS, JobRow, MESSAGE_SUBSCRIPTION_COLS,
    MessageSubscriptionRow, ReadStore, USER_TASK_COLS, UserTaskRow, job_state_code, map_event_wait,
    map_job, map_message_subscription, map_user_task, user_task_state_code,
};
use crate::query::ReadModelError;

/// The most open wait states a wait-states search counts for `totalItems`
/// (#3835): a larger total is reported as this bound with
/// `hasMoreTotalItems`, so a page never counts every open wait state.
pub const OPEN_WAITS_COUNT_CAP: u64 = 10_000;

/// The most source rows one wait-states search may read across its keyset
/// chunks while a residual filter rejects rows (#3835); a search that needs
/// more fails with [`ReadModelError::RowBudgetExceeded`] instead of walking
/// every open wait state.
pub const OPEN_WAITS_ROW_BUDGET: usize = 10_000;

/// Keys bound per identity read.
const IDENTITY_CHUNK: usize = 500;

/// Which wait-state sources a page reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct OpenWaitKinds {
    pub job: bool,
    pub message: bool,
    pub user_task: bool,
    pub timer: bool,
    pub signal: bool,
    pub condition: bool,
}

impl OpenWaitKinds {
    /// Every source.
    pub const ALL: Self = Self {
        job: true,
        message: true,
        user_task: true,
        timer: true,
        signal: true,
        condition: true,
    };

    fn event_types(self) -> Vec<EventWaitType> {
        let mut out = Vec::new();
        if self.timer {
            out.push(EventWaitType::Timer);
        }
        if self.signal {
            out.push(EventWaitType::Signal);
        }
        if self.condition {
            out.push(EventWaitType::Condition);
        }
        out
    }
}

/// One open wait-state source row.
pub enum OpenWaitSource {
    Job(JobRow),
    Message(MessageSubscriptionRow),
    UserTask(UserTaskRow),
    Event(EventWaitRow),
}

/// The element instance a wait is parked on, as the wait's snapshot saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenWaitElement {
    pub element_id: String,
    pub element_type: String,
    pub tenant_id: String,
}

/// One open wait state: its source row with the owning process and element
/// read in the SAME snapshot (#4136 review). A migration rewrites all of them,
/// so an authorization judged on [`process_id`](Self::process_id) covers
/// exactly the ids reported; never re-read them by key.
pub struct OpenWait {
    pub source: OpenWaitSource,
    /// The owning instance's process id (`None`: not projected here).
    pub process_id: Option<String>,
    /// The parked element instance (`None`: not projected here).
    pub element: Option<OpenWaitElement>,
    /// The row's own element id is not known to belong to
    /// [`process_id`](Self::process_id), so only a caller who may read every
    /// process may see it. Set only for a wait held on another shard than its
    /// instance, whose id a migration does not rewrite.
    pub unattributed: bool,
}

impl OpenWait {
    /// `(element_instance_key, source key)`: the row's unique position in
    /// the page order.
    pub fn order_key(&self) -> (Key, Key) {
        match &self.source {
            OpenWaitSource::Job(r) => (r.element_instance_key, r.key),
            OpenWaitSource::Message(r) => (r.element_instance_key, r.subscription_key),
            OpenWaitSource::UserTask(r) => (r.element_instance_key, r.key),
            OpenWaitSource::Event(r) => (r.element_instance_key, r.wait_key),
        }
    }

    /// The process an authorization judges the row by (`None`: hidden from
    /// a caller limited to certain processes).
    pub fn attributed_process_id(&self) -> Option<&str> {
        self.process_id.as_deref().filter(|_| !self.unattributed)
    }

    /// The process instance the row belongs to.
    pub fn instance_key(&self) -> Key {
        match &self.source {
            OpenWaitSource::Job(r) => r.instance_key,
            OpenWaitSource::Message(r) => r.instance_key,
            OpenWaitSource::UserTask(r) => r.instance_key,
            OpenWaitSource::Event(r) => r.instance_key,
        }
    }
}

/// One keyset page request.
#[derive(Clone, Copy, Debug)]
pub struct OpenWaitQuery<'a> {
    /// Only these process instances' rows (`None`: every instance).
    pub instances: Option<&'a [Key]>,
    pub kinds: OpenWaitKinds,
    /// Only rows strictly after this `(element_instance_key, source key)`.
    pub after: Option<(Key, Key)>,
    /// At most this many rows.
    pub limit: usize,
    /// The most source rows the read may materialize across every source,
    /// instance scope and shard before the merge (#3835): a read that needs
    /// more fails with [`ReadModelError::RowBudgetExceeded`] after reading at
    /// most one row past it. `usize::MAX` leaves the read unbudgeted.
    pub max_read: usize,
}

impl OpenWaitQuery<'_> {
    /// How many per-source reads one page of this query fans out to on one
    /// store: one per selected source per named instance (#3835 review).
    /// Each read materializes at most `limit` rows, so a page reads at most
    /// `fan_out() * limit` rows before the merge; a caller budgeting the
    /// merged rows it walks scales its raw-read allowance by this.
    pub fn fan_out(&self) -> usize {
        sources(self.kinds)
            .len()
            .saturating_mul(scope_keys(self.instances).len())
    }
}

/// One source table of the wait states.
struct Source {
    table: &'static str,
    cols: &'static str,
    key: &'static str,
    /// The open-row predicate, spelled exactly as the `qx_` partial index's
    /// `WHERE` so SQLite can use it (`None`: every row is open); for the
    /// event waits, the one `wait_type` this source reads (#3835).
    open: Option<String>,
    /// The wait-order index an unscoped page reads, ordered by the full page
    /// order `(element_instance_key, (key < 0), key)`.
    order_index: &'static str,
    /// The same order prefixed by `instance_key`, for instance-scoped pages
    /// (#3835): each named instance is one seek on it.
    instance_index: &'static str,
}

impl Source {
    /// The page query's `FROM` target, pinned with `INDEXED BY` to the index
    /// that serves the page order, so a query-layer index seeking only the
    /// open-row predicate (`user_tasks`' `state` indexes, #3878) can never
    /// win and sort every open row; a missing index fails the query loudly
    /// instead of degrading to a scan.
    fn from(&self, instance: Option<i64>) -> String {
        let index = if instance.is_some() {
            self.instance_index
        } else {
            self.order_index
        };
        format!("{} INDEXED BY {index}", self.table)
    }
}

fn sources(kinds: OpenWaitKinds) -> Vec<(Source, Kind)> {
    let mut out = Vec::new();
    if kinds.job {
        out.push((
            Source {
                table: "jobs",
                cols: JOB_COLS,
                key: "key",
                open: Some(open_jobs_predicate()),
                order_index: "qx_jobs_open_wait_order",
                instance_index: "qx_jobs_open_instance_wait_order",
            },
            Kind::Job,
        ));
    }
    if kinds.message {
        out.push((
            Source {
                table: "message_subscriptions",
                cols: MESSAGE_SUBSCRIPTION_COLS,
                key: "subscription_key",
                open: None,
                order_index: "qx_message_subscriptions_wait_order",
                instance_index: "qx_message_subscriptions_instance_wait_order",
            },
            Kind::Message,
        ));
    }
    if kinds.user_task {
        out.push((
            Source {
                table: "user_tasks",
                cols: USER_TASK_COLS,
                key: "key",
                open: Some(open_user_tasks_predicate()),
                order_index: "qx_user_tasks_open_wait_order",
                instance_index: "qx_user_tasks_open_instance_wait_order",
            },
            Kind::UserTask,
        ));
    }
    // One source per selected event-wait type (#3835): an equality on the
    // `wait_type` prefix of the order index seeks that type's rows, so a
    // TIMER-only page never skips over the SIGNAL / CONDITION entries.
    for t in kinds.event_types() {
        out.push((
            Source {
                table: "event_waits",
                cols: EVENT_WAIT_COLS,
                key: "wait_key",
                open: Some(format!("wait_type = '{}'", t.as_str())),
                order_index: "qx_event_waits_wait_order",
                instance_index: "qx_event_waits_instance_wait_order",
            },
            Kind::Event,
        ));
    }
    out
}

#[derive(Clone, Copy)]
enum Kind {
    Job,
    Message,
    UserTask,
    Event,
}

/// The open-jobs predicate (`Created`/`Activated`), as the partial indexes
/// spell it.
pub(crate) fn open_jobs_predicate() -> String {
    format!(
        "state IN ({}, {})",
        job_state_code(JobState::Created),
        job_state_code(JobState::Activated)
    )
}

/// The open-user-tasks predicate (`Created`), as the partial indexes spell it.
pub(crate) fn open_user_tasks_predicate() -> String {
    format!("state = {}", user_task_state_code(UserTaskState::Created))
}

/// "`col` is strictly after `cursor` in unsigned order" (`cursor` inlined:
/// an integer, no injection surface).
fn unsigned_after(col: &str, cursor: i64) -> String {
    if cursor >= 0 {
        format!("({col} < 0 OR {col} > {cursor})")
    } else {
        format!("({col} < 0 AND {col} > {cursor})")
    }
}

/// The `WHERE` clauses of one source in one `element_instance_key` sign
/// segment, or `None` when the cursor lies beyond the whole segment.
fn segment_clauses(
    src: &Source,
    q: &OpenWaitQuery<'_>,
    instance: Option<i64>,
    negative: bool,
) -> Option<Vec<String>> {
    let eik = "element_instance_key";
    let mut clauses = Vec::new();
    if let Some(open) = &src.open {
        clauses.push(open.clone());
    }
    if let Some(k) = instance {
        clauses.push(format!("instance_key = {k}"));
    }
    clauses.push(if negative {
        format!("{eik} < 0")
    } else {
        format!("{eik} >= 0")
    });
    if let Some((a, b)) = q.after {
        let (a, b) = (a as i64, b as i64);
        // The cursor's element instance is in this segment: resume within it.
        // A cursor in the (unsigned-later) negative segment skips the whole
        // non-negative one; one in the non-negative segment leaves the
        // negative segment unconstrained.
        if (a < 0) == negative {
            clauses.push(format!(
                "{eik} >= {a} AND ({eik} > {a} OR {})",
                unsigned_after(src.key, b)
            ));
        } else if a < 0 {
            return None;
        }
    }
    Some(clauses)
}

fn read_source(
    conn: &Connection,
    src: &Source,
    kind: Kind,
    q: &OpenWaitQuery<'_>,
    instance: Option<i64>,
    allowance: usize,
    out: &mut Vec<OpenWaitSource>,
) -> rusqlite::Result<usize> {
    // At most one row past the allowance is read: it proves the budget is
    // exceeded without materializing the rest (#3835).
    let cap = q.limit.min(allowance.saturating_add(1));
    let mut taken = 0usize;
    for negative in [false, true] {
        if taken >= cap {
            break;
        }
        let Some(clauses) = segment_clauses(src, q, instance, negative) else {
            continue;
        };
        let sql = format!(
            "SELECT {} FROM {} WHERE {} ORDER BY element_instance_key, ({key} < 0), {key} LIMIT ?1",
            src.cols,
            src.from(instance),
            clauses.join(" AND "),
            key = src.key,
        );
        let mut stmt = conn.prepare_cached(&sql)?;
        let remaining = i64::try_from(cap - taken).unwrap_or(i64::MAX);
        let mut rows = stmt.query([remaining])?;
        while let Some(r) = rows.next()? {
            taken += 1;
            match kind {
                Kind::Job => out.push(OpenWaitSource::Job(map_job(r)?)),
                Kind::Message => out.push(OpenWaitSource::Message(map_message_subscription(r)?)),
                Kind::UserTask => out.push(OpenWaitSource::UserTask(map_user_task(r)?)),
                // An unknown `wait_type` cannot match the inlined filter.
                Kind::Event => {
                    if let Some(w) = map_event_wait(r)? {
                        out.push(OpenWaitSource::Event(w));
                    }
                }
            }
        }
    }
    Ok(taken)
}

/// The `(key, value)` rows of `sql` (ending in `IN `) for the distinct `keys`,
/// in chunked keyed reads on `conn`.
fn by_keys<T>(
    conn: &Connection,
    sql: &str,
    keys: impl Iterator<Item = Key>,
    map: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<HashMap<Key, T>> {
    let keys: Vec<i64> = keys
        .collect::<BTreeSet<Key>>()
        .into_iter()
        .map(|k| k as i64)
        .collect();
    let mut out = HashMap::with_capacity(keys.len());
    for chunk in keys.chunks(IDENTITY_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn.prepare(&format!("{sql}({marks})"))?;
        let mut rows = stmt.query(rusqlite::params_from_iter(chunk))?;
        while let Some(r) = rows.next()? {
            out.insert(r.get::<_, i64>(0)? as Key, map(r)?);
        }
    }
    Ok(out)
}

/// Fills in the process and element of `waits` from `conn`'s snapshot, and
/// returns each wait's process definition key. A MESSAGE wait held on the
/// message partition has its instance on another shard and stays unidentified
/// here; the sharded read model asks that shard
/// ([`ReadStore::identify_open_waits`]).
fn identify(conn: &Connection, waits: &mut [OpenWait]) -> rusqlite::Result<Vec<Option<Key>>> {
    let processes = by_keys(
        conn,
        "SELECT key, process_id, process_definition_key FROM process_instances WHERE key IN ",
        waits.iter().map(OpenWait::instance_key),
        |r| Ok((r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
    )?;
    let elements = by_keys(
        conn,
        "SELECT element_instance_key, element_id, element_type, tenant_id \
         FROM element_instances WHERE element_instance_key IN ",
        waits.iter().map(|w| w.order_key().0),
        |r| {
            Ok(OpenWaitElement {
                element_id: r.get(1)?,
                element_type: r.get(2)?,
                tenant_id: r.get(3)?,
            })
        },
    )?;
    Ok(waits
        .iter_mut()
        .map(|w| {
            let process = processes.get(&w.instance_key());
            w.process_id = process.map(|(id, _)| id.clone());
            w.element = elements.get(&w.order_key().0).cloned();
            process.and_then(|(_, key)| key.parse().ok())
        })
        .collect())
}

/// Merges pages (each in ascending unsigned [`OpenWait::order_key`] order —
/// `Key` is `u64`, so tuple order is the unsigned order) into the first
/// `limit` rows of their union: one store's per-source pages, or the shards'
/// pages of a sharded read model.
pub fn merge_open_wait_pages(pages: Vec<Vec<OpenWait>>, limit: usize) -> Vec<OpenWait> {
    let mut all: Vec<OpenWait> = pages.into_iter().flatten().collect();
    all.sort_by_key(OpenWait::order_key);
    all.truncate(limit);
    all
}

/// The page `q` selects, read and identified on `conn`'s one snapshot, plus
/// the source rows read.
fn read_page(
    conn: &Connection,
    q: &OpenWaitQuery<'_>,
) -> Result<(Vec<OpenWait>, usize), ReadModelError> {
    let mut pages = Vec::new();
    let mut read = 0usize;
    // An instance-scoped page is one seek per named instance on the
    // `instance_key`-prefixed order index, merged (#3835).
    let scopes = scope_keys(q.instances);
    for (src, kind) in sources(q.kinds) {
        for instance in &scopes {
            let mut page = Vec::new();
            let allowance = q.max_read.saturating_sub(read);
            let n = read_source(conn, &src, kind, q, *instance, allowance, &mut page)
                .map_err(ReadModelError::Sqlite)?;
            read = read.saturating_add(n);
            if read > q.max_read {
                return Err(ReadModelError::RowBudgetExceeded { budget: q.max_read });
            }
            pages.push(
                page.into_iter()
                    .map(|source| OpenWait {
                        source,
                        process_id: None,
                        element: None,
                        unattributed: false,
                    })
                    .collect(),
            );
        }
    }
    let mut waits = merge_open_wait_pages(pages, q.limit);
    identify(conn, &mut waits).map_err(ReadModelError::Sqlite)?;
    Ok((waits, read))
}

impl ReadStore {
    /// Fills in the process and element of `waits`, whose instances this
    /// store owns, from one snapshot of it, and returns each wait's process
    /// definition key: for waits read on another shard (#4136 review).
    pub fn identify_open_waits(
        &self,
        waits: &mut [OpenWait],
    ) -> Result<Vec<Option<Key>>, ReadModelError> {
        self.with_read_conn(|conn| identify(conn, waits).map_err(ReadModelError::Sqlite))
    }

    /// The first `q.limit` open wait-state rows after `q.after`, in
    /// ascending unsigned `(element_instance_key, source key)` order (see the
    /// module docs). One read transaction on a pooled read connection.
    pub fn open_waits_page(&self, q: &OpenWaitQuery<'_>) -> Result<Vec<OpenWait>, ReadModelError> {
        self.open_waits_page_counted(q).map(|(rows, _)| rows)
    }

    /// [`open_waits_page`](Self::open_waits_page) plus the number of source
    /// rows actually read: the sum of the per-source pages **before** they
    /// are merged and truncated to `q.limit`, so a search's scanned-row
    /// metric reports the real read amplification (#3830). Every wait carries
    /// the process and element ids of the snapshot its row was read in.
    pub fn open_waits_page_counted(
        &self,
        q: &OpenWaitQuery<'_>,
    ) -> Result<(Vec<OpenWait>, usize), ReadModelError> {
        if q.limit == 0 || q.instances.is_some_and(<[Key]>::is_empty) {
            return Ok((Vec::new(), 0));
        }
        self.with_read_conn(|conn| read_page(conn, q))
    }

    /// Every open wait state of `kinds` (of one `instance`, or all) plus the
    /// source rows read, in the page order. Unscoped it reads every open row,
    /// so it takes a scan connection and never starves point lookups (#4392).
    pub fn all_open_waits_counted(
        &self,
        kinds: OpenWaitKinds,
        instance: Option<Key>,
    ) -> Result<(Vec<OpenWait>, usize), ReadModelError> {
        let q = OpenWaitQuery {
            instances: instance.as_ref().map(std::slice::from_ref),
            kinds,
            after: None,
            limit: usize::MAX,
            max_read: usize::MAX,
        };
        read_page(&self.read_or_scan_conn(instance.is_some()), &q)
    }

    /// How many open wait-state rows `instances` / `kinds` select (the
    /// search's `totalItems` when no residual filter applies), counting at
    /// most `cap + 1` index entries (#3835): the result is the exact count
    /// when it is at most `cap`, otherwise `(cap, true)` — a lower bound the
    /// search reports with `hasMoreTotalItems`, so a page never counts every
    /// open wait state. Reads no row.
    pub fn count_open_waits(
        &self,
        instances: Option<&[Key]>,
        kinds: OpenWaitKinds,
        cap: u64,
    ) -> Result<(u64, bool), ReadModelError> {
        if instances.is_some_and(<[Key]>::is_empty) {
            return Ok((0, false));
        }
        let q = OpenWaitQuery {
            instances,
            kinds,
            after: None,
            limit: 0,
            max_read: usize::MAX,
        };
        self.with_read_conn(|conn| {
            let mut total = 0u64;
            for (src, _) in sources(kinds) {
                for instance in scope_keys(q.instances) {
                    // Entries still worth counting: one past the cap proves
                    // the total exceeds it.
                    let left = cap.saturating_add(1).saturating_sub(total);
                    if left == 0 {
                        return Ok((cap, true));
                    }
                    let mut clauses = Vec::new();
                    if let Some(open) = &src.open {
                        clauses.push(open.clone());
                    }
                    if let Some(k) = instance {
                        clauses.push(format!("instance_key = {k}"));
                    }
                    let filter = if clauses.is_empty() {
                        String::new()
                    } else {
                        format!(" WHERE {}", clauses.join(" AND "))
                    };
                    let n: i64 = conn
                        .query_row(
                            &format!(
                                "SELECT COUNT(*) FROM (SELECT 1 FROM {}{filter} LIMIT ?1)",
                                src.from(instance)
                            ),
                            [i64::try_from(left).unwrap_or(i64::MAX)],
                            |r| r.get(0),
                        )
                        .map_err(ReadModelError::Sqlite)?;
                    total = total.saturating_add(u64::try_from(n).unwrap_or(0));
                }
            }
            Ok(if total > cap {
                (cap, true)
            } else {
                (total, false)
            })
        })
    }
}

/// The instance scopes a read seeks: each distinct named instance, or the
/// one unscoped read.
fn scope_keys(instances: Option<&[Key]>) -> Vec<Option<i64>> {
    match instances {
        None => vec![None],
        Some(keys) => {
            let mut keys: Vec<Key> = keys.to_vec();
            keys.sort_unstable();
            keys.dedup();
            keys.into_iter().map(|k| Some(k as i64)).collect()
        }
    }
}

/// The `EXPLAIN QUERY PLAN` of each source's first-segment page query, for
/// the index-use tests.
#[cfg(test)]
pub(crate) fn explain_open_waits(
    conn: &Connection,
    q: &OpenWaitQuery<'_>,
) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    for (src, _) in sources(q.kinds) {
        let instance = q.instances.and_then(|i| i.first()).map(|k| *k as i64);
        let Some(clauses) = segment_clauses(&src, q, instance, false) else {
            continue;
        };
        let sql = format!(
            "EXPLAIN QUERY PLAN SELECT {} FROM {} WHERE {} ORDER BY element_instance_key, ({key} < 0), {key} LIMIT 10",
            src.cols,
            src.from(instance),
            clauses.join(" AND "),
            key = src.key,
        );
        let mut stmt = conn.prepare(&sql).expect("prepare plan");
        let rows: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(3))
            .expect("plan")
            .map(|r| r.expect("plan row"))
            .collect();
        out.push((src.table, rows.join(" | ")));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::resources::agent_wait::INDEXES;

    /// Open and terminal rows of all four sources over 12 instances, with
    /// element-instance keys on both sides of the `i64` sign boundary (a high
    /// partition's keys are negative as `i64`), several sources sharing one
    /// element instance, and source keys of both signs.
    fn fixture() -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        {
            let mut conn = store.conn.lock().unwrap();
            let tx = conn.transaction().unwrap();
            {
                let mut job = tx
                    .prepare(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                         job_type, state, retries, process_definition_id, process_definition_key) \
                         VALUES (?1, ?2, ?3, 'e', 't', ?4, 3, 'p', '1')",
                    )
                    .unwrap();
                let mut task = tx
                    .prepare(
                        "INSERT INTO user_tasks (key, instance_key, element_instance_key, \
                         element_id, state, created_at_ms, process_definition_id, \
                         process_definition_key, process_definition_version) \
                         VALUES (?1, ?2, ?3, 'e', ?4, 0, 'p', '1', 1)",
                    )
                    .unwrap();
                let mut sub = tx
                    .prepare(
                        "INSERT INTO message_subscriptions (subscription_key, instance_key, \
                         element_instance_key, element_id, message_name, correlation_key) \
                         VALUES (?1, ?2, ?3, 'e', 'm', 'c')",
                    )
                    .unwrap();
                let mut wait = tx
                    .prepare(
                        "INSERT INTO event_waits (wait_key, wait_type, instance_key, \
                         element_instance_key, element_id, detail) \
                         VALUES (?1, ?2, ?3, ?4, 'e', 'd')",
                    )
                    .unwrap();
                let high = |k: i64| (k as u64 | (1u64 << 63)) as i64;
                for k in 1..=240i64 {
                    let instance = k % 12 + 1;
                    // Element instances shared by groups of three rows, half of
                    // them in the negative (high-partition) half.
                    let eik = if k % 2 == 0 {
                        k / 3 + 1
                    } else {
                        high(k / 3 + 1)
                    };
                    let open = k % 3 != 0;
                    let js = if !open {
                        job_state_code(JobState::Completed)
                    } else if k % 2 == 0 {
                        job_state_code(JobState::Activated)
                    } else {
                        job_state_code(JobState::Created)
                    };
                    let ts = if open {
                        user_task_state_code(UserTaskState::Created)
                    } else {
                        user_task_state_code(UserTaskState::Completed)
                    };
                    // Source keys of both signs, distinct across tables.
                    let key = |base: i64| if k % 5 == 0 { high(base + k) } else { base + k };
                    job.execute(rusqlite::params![key(1_000), instance, eik, js])
                        .unwrap();
                    task.execute(rusqlite::params![key(2_000), instance, eik, ts])
                        .unwrap();
                    if open {
                        sub.execute(rusqlite::params![key(3_000), instance, eik])
                            .unwrap();
                        let ty = ["TIMER", "SIGNAL", "CONDITION", "LEGACY"][(k % 4) as usize];
                        wait.execute(rusqlite::params![key(4_000), ty, instance, eik])
                            .unwrap();
                    }
                }
            }
            tx.commit().unwrap();
        }
        store
    }

    /// The reference: every open row of the selected sources, through the
    /// full (pre-#3756) readers, sorted and cut at the cursor.
    fn reference(store: &ReadStore, q: &OpenWaitQuery<'_>) -> Vec<(Key, Key)> {
        let mut all: Vec<(Key, Key, Key)> = Vec::new();
        if q.kinds.job {
            all.extend(
                store
                    .open_jobs(None)
                    .into_iter()
                    .map(|r| (r.element_instance_key, r.key, r.instance_key)),
            );
        }
        if q.kinds.message {
            all.extend(
                store
                    .message_subscriptions()
                    .into_iter()
                    .map(|r| (r.element_instance_key, r.subscription_key, r.instance_key)),
            );
        }
        if q.kinds.user_task {
            all.extend(
                store
                    .open_user_tasks(None)
                    .into_iter()
                    .map(|r| (r.element_instance_key, r.key, r.instance_key)),
            );
        }
        let events = q.kinds.event_types();
        all.extend(
            store
                .event_waits()
                .into_iter()
                .filter(|r| events.contains(&r.wait_type))
                .map(|r| (r.element_instance_key, r.wait_key, r.instance_key)),
        );
        let mut keys: Vec<(Key, Key)> = all
            .into_iter()
            .filter(|(_, _, i)| q.instances.is_none_or(|s| s.contains(i)))
            .map(|(e, s, _)| (e, s))
            .filter(|k| q.after.is_none_or(|a| *k > a))
            .collect();
        keys.sort_unstable();
        keys.truncate(q.limit);
        keys
    }

    fn kinds_variants() -> Vec<OpenWaitKinds> {
        let none = OpenWaitKinds::default();
        vec![
            OpenWaitKinds::ALL,
            OpenWaitKinds { job: true, ..none },
            OpenWaitKinds {
                message: true,
                ..none
            },
            OpenWaitKinds {
                user_task: true,
                ..none
            },
            OpenWaitKinds {
                timer: true,
                condition: true,
                ..none
            },
            none,
        ]
    }

    /// Walking every page, for every page size, source subset and scope,
    /// yields exactly the reference order, and each page equals the
    /// reference page from the same cursor.
    #[test]
    fn pages_equal_the_full_scan_reference() {
        let store = fixture();
        let scopes: [Option<&[Key]>; 4] = [None, Some(&[3]), Some(&[1, 5, 12]), Some(&[])];
        for kinds in kinds_variants() {
            for instances in scopes {
                let full = reference(
                    &store,
                    &OpenWaitQuery {
                        instances,
                        kinds,
                        after: None,
                        limit: usize::MAX,
                        max_read: usize::MAX,
                    },
                );
                let n = full.len() as u64;
                assert_eq!(
                    store.count_open_waits(instances, kinds, u64::MAX).unwrap(),
                    (n, false)
                );
                // The bounded count (#3835): exact up to the cap, else the
                // cap flagged as a lower bound.
                for cap in [0, 1, n.saturating_sub(1), n, n + 1] {
                    let want = if n > cap { (cap, true) } else { (n, false) };
                    assert_eq!(
                        store.count_open_waits(instances, kinds, cap).unwrap(),
                        want,
                        "kinds {kinds:?} cap {cap}"
                    );
                }
                for limit in [1usize, 2, 7, 50, 1_000] {
                    let mut after = None;
                    let mut walked = Vec::new();
                    loop {
                        let q = OpenWaitQuery {
                            instances,
                            kinds,
                            after,
                            limit,
                            max_read: usize::MAX,
                        };
                        let page: Vec<(Key, Key)> = store
                            .open_waits_page(&q)
                            .unwrap()
                            .iter()
                            .map(OpenWait::order_key)
                            .collect();
                        assert_eq!(page, reference(&store, &q), "kinds {kinds:?} limit {limit}");
                        let Some(last) = page.last().copied() else {
                            break;
                        };
                        walked.extend(page);
                        after = Some(last);
                    }
                    assert_eq!(walked, full, "kinds {kinds:?} limit {limit}");
                }
            }
        }
    }

    /// The counted read reports every source row read before the per-source
    /// pages are merged and truncated (#3830): with several populated
    /// sources each reading up to `limit` rows, the count exceeds the page.
    #[test]
    fn counted_page_reports_rows_read_before_the_merge() {
        let store = fixture();
        let limit = 5;
        let q = OpenWaitQuery {
            instances: None,
            kinds: OpenWaitKinds::ALL,
            after: None,
            limit,
            max_read: usize::MAX,
        };
        let (rows, read) = store.open_waits_page_counted(&q).unwrap();
        assert_eq!(rows.len(), limit);
        let order: Vec<(Key, Key)> = rows.iter().map(OpenWait::order_key).collect();
        assert_eq!(order, reference(&store, &q));
        let mut per_source = 0usize;
        for (src, kind) in sources(q.kinds) {
            let mut page = Vec::new();
            let conn = store.conn.lock().unwrap();
            read_source(&conn, &src, kind, &q, None, usize::MAX, &mut page).unwrap();
            per_source += page.len();
        }
        assert_eq!(read, per_source);
        assert!(read > limit, "several sources each read a page: {read}");
    }

    /// After `reset()` and `reset_for_reseed()`, an unscoped open-wait
    /// search including user tasks still finds the wait-order indexes it
    /// names with `INDEXED BY` (the reset paths re-apply the query-layer
    /// indexes, #4203), on an empty and on a populated store.
    #[test]
    fn unscoped_search_works_after_both_reset_paths() {
        let q = OpenWaitQuery {
            instances: None,
            kinds: OpenWaitKinds::ALL,
            after: None,
            limit: 50,
            max_read: usize::MAX,
        };
        let user_tasks = OpenWaitQuery {
            kinds: OpenWaitKinds {
                user_task: true,
                ..OpenWaitKinds::default()
            },
            ..q
        };
        let resets: [fn(&ReadStore) -> rusqlite::Result<()>; 2] =
            [ReadStore::reset, ReadStore::reset_for_reseed];
        for reset in resets {
            for populated in [false, true] {
                let store = if populated {
                    fixture()
                } else {
                    ReadStore::open(None).unwrap()
                };
                reset(&store).unwrap();
                for query in [&q, &user_tasks] {
                    assert!(store.open_waits_page(query).unwrap().is_empty());
                    assert_eq!(
                        store.count_open_waits(None, query.kinds, u64::MAX).unwrap(),
                        (0, false)
                    );
                }
            }
        }
    }

    /// A cursor whose row is gone (or never existed) resumes at the next row,
    /// on either side of the sign boundary.
    #[test]
    fn a_cursor_need_not_name_an_existing_row() {
        let store = fixture();
        for after in [
            (0, 0),
            (5, u64::MAX),
            (40, 1 << 63),
            (1 << 63, 0),
            ((1 << 63) | 7, 5),
            (u64::MAX, u64::MAX),
        ] {
            let q = OpenWaitQuery {
                instances: None,
                kinds: OpenWaitKinds::ALL,
                after: Some(after),
                limit: 9,
                max_read: usize::MAX,
            };
            let page: Vec<(Key, Key)> = store
                .open_waits_page(&q)
                .unwrap()
                .iter()
                .map(OpenWait::order_key)
                .collect();
            assert_eq!(page, reference(&store, &q), "after {after:?}");
        }
    }

    /// Each source page walks its `qx_` wait-order index in the FULL page
    /// order, `(key < 0)` included (#3835): no table scan and no temp sort
    /// of any part of the order, unscoped, instance-scoped (the
    /// `instance_key`-prefixed index) and for every single event-wait type
    /// (the `wait_type`-prefixed index seeks that type's rows).
    #[test]
    fn pages_read_the_wait_order_indexes() {
        let store = fixture();
        let conn = store.conn.lock().unwrap();
        let none = OpenWaitKinds::default();
        let kinds = [
            OpenWaitKinds::ALL,
            OpenWaitKinds {
                timer: true,
                ..none
            },
            OpenWaitKinds {
                signal: true,
                ..none
            },
            OpenWaitKinds {
                condition: true,
                ..none
            },
        ];
        let scopes: [Option<&[Key]>; 2] = [None, Some(&[3])];
        for kinds in kinds {
            for instances in scopes {
                for after in [None, Some((5, 0)), Some((5, (1u64 << 63) | 9))] {
                    let q = OpenWaitQuery {
                        instances,
                        kinds,
                        after,
                        limit: 10,
                        max_read: usize::MAX,
                    };
                    let plans = explain_open_waits(&conn, &q);
                    let expected = sources(kinds).len();
                    assert_eq!(plans.len(), expected);
                    for (table, plan) in plans {
                        let index = if instances.is_some() {
                            "instance_wait_order"
                        } else {
                            "wait_order"
                        };
                        assert!(
                            plan.contains("qx_") && plan.contains(index),
                            "{table} plan: {plan}"
                        );
                        if instances.is_some() || table == "event_waits" {
                            // An equality prefix seeks, never walks the index.
                            assert!(plan.contains("SEARCH"), "{table} plan: {plan}");
                        }
                        assert!(
                            !plan.split(" | ").any(|r| r == format!("SCAN {table}")),
                            "{table} plan: {plan}"
                        );
                        assert!(!plan.contains("TEMP B-TREE"), "{table} plan: {plan}");
                    }
                }
            }
        }
    }

    /// The row budget is shared across every instance scope a read fans out
    /// to (#3835 review): each scope may hold a full page, so 10 scopes of 6
    /// rows under a 4-row page would read 60 rows; with `max_read` 20 the
    /// read fails after at most one row past the budget, and a budget that
    /// covers the fan-out reads the merged page as before.
    #[test]
    fn the_row_budget_spans_the_instance_fan_out() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for i in 1..=10i64 {
                    for j in 0..6i64 {
                        let k = i * 100 + j;
                        c.execute(
                            "INSERT INTO event_waits (wait_key, wait_type, instance_key, \
                             element_instance_key, element_id, detail) \
                             VALUES (?1, 'TIMER', ?2, ?1, 'e', 'd')",
                            rusqlite::params![k, i],
                        )?;
                    }
                }
                Ok(())
            })
            .unwrap();
        let instances: Vec<Key> = (1..=10).collect();
        let q = OpenWaitQuery {
            instances: Some(&instances),
            kinds: OpenWaitKinds {
                timer: true,
                ..OpenWaitKinds::default()
            },
            after: None,
            limit: 4,
            max_read: 20,
        };
        match store.open_waits_page_counted(&q) {
            Err(ReadModelError::RowBudgetExceeded { budget: 20 }) => {}
            other => panic!("expected RowBudgetExceeded, got {:?}", other.map(|r| r.1)),
        }
        let (rows, read) = store
            .open_waits_page_counted(&OpenWaitQuery { max_read: 40, ..q })
            .unwrap();
        assert_eq!(
            rows.iter().map(OpenWait::order_key).collect::<Vec<_>>(),
            vec![(100, 100), (101, 101), (102, 102), (103, 103)]
        );
        assert_eq!(read, 40);
    }

    /// A one-type event page reads only that type's rows (#3835): with the
    /// other types' open waits ahead of it in the page order, the per-source
    /// read is still the page, not the skipped rows.
    #[test]
    fn a_one_type_event_page_reads_only_its_type() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for k in 1..=500i64 {
                    let ty = if k > 490 { "TIMER" } else { "SIGNAL" };
                    c.execute(
                        "INSERT INTO event_waits (wait_key, wait_type, instance_key, \
                         element_instance_key, element_id, detail) VALUES (?1, ?2, 1, ?1, 'e', 'd')",
                        rusqlite::params![k, ty],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let q = OpenWaitQuery {
            instances: None,
            kinds: OpenWaitKinds {
                timer: true,
                ..OpenWaitKinds::default()
            },
            after: None,
            limit: 3,
            max_read: usize::MAX,
        };
        let (rows, read) = store.open_waits_page_counted(&q).unwrap();
        assert_eq!(
            rows.iter().map(OpenWait::order_key).collect::<Vec<_>>(),
            vec![(491, 491), (492, 492), (493, 493)]
        );
        assert_eq!(read, 3);
    }

    /// The declared partial indexes spell the reader's open-row predicates,
    /// so SQLite can prove the reader's `WHERE` implies them.
    #[test]
    fn index_predicates_match_the_open_row_predicates() {
        let by_table = |t: &str| INDEXES.iter().find(|i| i.table == t).unwrap();
        assert_eq!(
            by_table("jobs").where_clause,
            Some(open_jobs_predicate().as_str())
        );
        assert_eq!(
            by_table("user_tasks").where_clause,
            Some(open_user_tasks_predicate().as_str())
        );
    }
}
