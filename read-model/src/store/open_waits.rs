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

use nanobpmn_engine_core::{JobState, Key, UserTaskState};
use rusqlite::Connection;

use super::{
    EVENT_WAIT_COLS, EventWaitRow, EventWaitType, JOB_COLS, JobRow, MESSAGE_SUBSCRIPTION_COLS,
    MessageSubscriptionRow, ReadStore, USER_TASK_COLS, UserTaskRow, job_state_code, map_event_wait,
    map_job, map_message_subscription, map_user_task, user_task_state_code,
};
use crate::query::ReadModelError;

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
pub enum OpenWait {
    Job(JobRow),
    Message(MessageSubscriptionRow),
    UserTask(UserTaskRow),
    Event(EventWaitRow),
}

impl OpenWait {
    /// `(element_instance_key, source key)`: the row's unique position in
    /// the page order.
    pub fn order_key(&self) -> (Key, Key) {
        match self {
            Self::Job(r) => (r.element_instance_key, r.key),
            Self::Message(r) => (r.element_instance_key, r.subscription_key),
            Self::UserTask(r) => (r.element_instance_key, r.key),
            Self::Event(r) => (r.element_instance_key, r.wait_key),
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
}

/// One source table of the wait states.
struct Source {
    table: &'static str,
    cols: &'static str,
    key: &'static str,
    /// The open-row predicate, spelled exactly as the `qx_` partial index's
    /// `WHERE` so SQLite can use it (`None`: every row is open).
    open: Option<String>,
    /// The wait-order partial index the unscoped page must read, pinned with
    /// `INDEXED BY` where the table also carries query-layer indexes that
    /// seek the open-row predicate alone (`user_tasks`' `state` indexes,
    /// #3878): SQLite would otherwise pick one and sort every open row.
    wait_order_index: Option<&'static str>,
}

impl Source {
    /// The page query's `FROM` target: the table, pinned to its wait-order
    /// index on an unscoped page (a scoped one keeps the planner's choice,
    /// since an instance index bounds it tighter).
    fn from(&self, q: &OpenWaitQuery<'_>) -> String {
        match (self.wait_order_index, q.instances) {
            (Some(index), None) => format!("{} INDEXED BY {index}", self.table),
            _ => self.table.to_string(),
        }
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
                wait_order_index: None,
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
                wait_order_index: None,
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
                wait_order_index: Some("qx_user_tasks_open_wait_order"),
            },
            Kind::UserTask,
        ));
    }
    let events = kinds.event_types();
    if !events.is_empty() {
        let types: Vec<String> = events.iter().map(|t| format!("'{}'", t.as_str())).collect();
        out.push((
            Source {
                table: "event_waits",
                cols: EVENT_WAIT_COLS,
                key: "wait_key",
                open: Some(format!("wait_type IN ({})", types.join(", "))),
                wait_order_index: None,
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
fn segment_clauses(src: &Source, q: &OpenWaitQuery<'_>, negative: bool) -> Option<Vec<String>> {
    let eik = "element_instance_key";
    let mut clauses = Vec::new();
    if let Some(open) = &src.open {
        clauses.push(open.clone());
    }
    if let Some(instances) = q.instances {
        let list: Vec<String> = instances.iter().map(|k| (*k as i64).to_string()).collect();
        clauses.push(format!("instance_key IN ({})", list.join(", ")));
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
    out: &mut Vec<OpenWait>,
) -> rusqlite::Result<()> {
    let mut taken = 0usize;
    for negative in [false, true] {
        if taken >= q.limit {
            break;
        }
        let Some(clauses) = segment_clauses(src, q, negative) else {
            continue;
        };
        let sql = format!(
            "SELECT {} FROM {} WHERE {} ORDER BY element_instance_key, ({key} < 0), {key} LIMIT ?1",
            src.cols,
            src.from(q),
            clauses.join(" AND "),
            key = src.key,
        );
        let mut stmt = conn.prepare_cached(&sql)?;
        let remaining = i64::try_from(q.limit - taken).unwrap_or(i64::MAX);
        let mut rows = stmt.query([remaining])?;
        while let Some(r) = rows.next()? {
            taken += 1;
            match kind {
                Kind::Job => out.push(OpenWait::Job(map_job(r)?)),
                Kind::Message => out.push(OpenWait::Message(map_message_subscription(r)?)),
                Kind::UserTask => out.push(OpenWait::UserTask(map_user_task(r)?)),
                // An unknown `wait_type` cannot match the inlined filter.
                Kind::Event => {
                    if let Some(w) = map_event_wait(r)? {
                        out.push(OpenWait::Event(w));
                    }
                }
            }
        }
    }
    Ok(())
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

impl ReadStore {
    /// The first `q.limit` open wait-state rows after `q.after`, in
    /// ascending unsigned `(element_instance_key, source key)` order (see the
    /// module docs). One read transaction on a pooled read connection.
    pub fn open_waits_page(&self, q: &OpenWaitQuery<'_>) -> Result<Vec<OpenWait>, ReadModelError> {
        self.open_waits_page_counted(q).map(|(rows, _)| rows)
    }

    /// [`open_waits_page`](Self::open_waits_page) plus the number of source
    /// rows actually read: the sum of the per-source pages **before** they
    /// are merged and truncated to `q.limit`, so a search's scanned-row
    /// metric reports the real read amplification (#3830).
    pub fn open_waits_page_counted(
        &self,
        q: &OpenWaitQuery<'_>,
    ) -> Result<(Vec<OpenWait>, usize), ReadModelError> {
        if q.limit == 0 || q.instances.is_some_and(<[Key]>::is_empty) {
            return Ok((Vec::new(), 0));
        }
        self.with_read_conn(|conn| {
            let mut pages = Vec::new();
            let mut read = 0usize;
            for (src, kind) in sources(q.kinds) {
                let mut page = Vec::new();
                read_source(conn, &src, kind, q, &mut page).map_err(ReadModelError::Sqlite)?;
                read = read.saturating_add(page.len());
                pages.push(page);
            }
            Ok((merge_open_wait_pages(pages, q.limit), read))
        })
    }

    /// How many open wait-state rows `instances` / `kinds` select (the
    /// search's `totalItems` when no residual filter applies). Counts the
    /// narrow `qx_` index entries only; reads no row.
    pub fn count_open_waits(
        &self,
        instances: Option<&[Key]>,
        kinds: OpenWaitKinds,
    ) -> Result<u64, ReadModelError> {
        if instances.is_some_and(<[Key]>::is_empty) {
            return Ok(0);
        }
        let q = OpenWaitQuery {
            instances,
            kinds,
            after: None,
            limit: 0,
        };
        self.with_read_conn(|conn| {
            let mut total = 0u64;
            for (src, _) in sources(kinds) {
                let mut clauses = Vec::new();
                if let Some(open) = &src.open {
                    clauses.push(open.clone());
                }
                if let Some(instances) = q.instances {
                    let list: Vec<String> =
                        instances.iter().map(|k| (*k as i64).to_string()).collect();
                    clauses.push(format!("instance_key IN ({})", list.join(", ")));
                }
                let filter = if clauses.is_empty() {
                    String::new()
                } else {
                    format!(" WHERE {}", clauses.join(" AND "))
                };
                let n: i64 = conn
                    .query_row(
                        &format!("SELECT COUNT(*) FROM {}{filter}", src.table),
                        [],
                        |r| r.get(0),
                    )
                    .map_err(ReadModelError::Sqlite)?;
                total = total.saturating_add(u64::try_from(n).unwrap_or(0));
            }
            Ok(total)
        })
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
        let Some(clauses) = segment_clauses(&src, q, false) else {
            continue;
        };
        let sql = format!(
            "EXPLAIN QUERY PLAN SELECT {} FROM {} WHERE {} ORDER BY element_instance_key, ({key} < 0), {key} LIMIT 10",
            src.cols,
            src.from(q),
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
                    },
                );
                assert_eq!(
                    store.count_open_waits(instances, kinds).unwrap(),
                    full.len() as u64
                );
                for limit in [1usize, 2, 7, 50, 1_000] {
                    let mut after = None;
                    let mut walked = Vec::new();
                    loop {
                        let q = OpenWaitQuery {
                            instances,
                            kinds,
                            after,
                            limit,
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
        };
        let (rows, read) = store.open_waits_page_counted(&q).unwrap();
        assert_eq!(rows.len(), limit);
        let order: Vec<(Key, Key)> = rows.iter().map(OpenWait::order_key).collect();
        assert_eq!(order, reference(&store, &q));
        let mut per_source = 0usize;
        for (src, kind) in sources(q.kinds) {
            let mut page = Vec::new();
            let conn = store.conn.lock().unwrap();
            read_source(&conn, &src, kind, &q, &mut page).unwrap();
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
                    assert_eq!(store.count_open_waits(None, query.kinds).unwrap(), 0);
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

    /// Each source page walks its `qx_` wait-order index in page order: no
    /// table scan and no full sort (a sort of only the right part of the
    /// order, within one element instance, is bounded by the page).
    #[test]
    fn pages_read_the_wait_order_indexes() {
        let store = fixture();
        let conn = store.conn.lock().unwrap();
        for after in [None, Some((5, 0))] {
            let q = OpenWaitQuery {
                instances: None,
                kinds: OpenWaitKinds::ALL,
                after,
                limit: 10,
            };
            let plans = explain_open_waits(&conn, &q);
            assert_eq!(plans.len(), 4);
            for (table, plan) in plans {
                assert!(plan.contains("qx_"), "{table} plan: {plan}");
                assert!(
                    !plan.split(" | ").any(|r| r == format!("SCAN {table}")),
                    "{table} plan: {plan}"
                );
                assert!(
                    !plan.contains("USE TEMP B-TREE FOR ORDER BY"),
                    "{table} plan: {plan}"
                );
            }
        }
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
