//! `agent_wait` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

use nanobpmn_engine_core::identity::read_scope::ReadScope;

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

/// The largest chunk the keyset wait-states read asks for at once (#3756):
/// a residual filter that rejects most rows widens the chunks up to this,
/// so one chunk never holds a read connection for an unbounded scan.
const WAIT_STATE_MAX_CHUNK: usize = 1_024;

/// Test-only interleaving points of the searches, so a test can project an
/// event between two reads of one request (#4136 review).
#[cfg(test)]
pub(crate) mod interleave {
    use std::cell::RefCell;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Point {
        /// Before a keyset chunk after the first one is read.
        NextChunk,
        /// Before the accepted waits are projected to the response.
        Projection,
        /// After a search read open message subscription rows, before it
        /// turns them into entries.
        OpenSubscriptionsRead,
        /// After a correlated search read a chunk of correlations, before it
        /// looks their instances up.
        CorrelationsRead,
        /// After a user task's audit search authorized the task, before it
        /// reads the task's entries.
        UserTaskAuditAuthorized,
    }

    type Hook = Box<dyn FnMut(Point)>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Removes the hook when dropped.
    pub(crate) struct Installed;

    impl Drop for Installed {
        fn drop(&mut self) {
            HOOK.with(|h| *h.borrow_mut() = None);
        }
    }

    /// Calls `hook` at each point this thread reaches while the guard lives.
    #[must_use]
    pub(crate) fn install(hook: impl FnMut(Point) + 'static) -> Installed {
        HOOK.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
        Installed
    }

    /// Runs `f` with `hook` called at each point this thread reaches.
    pub(crate) fn with<R>(hook: impl FnMut(Point) + 'static, f: impl FnOnce() -> R) -> R {
        let _installed = install(hook);
        f()
    }

    pub(in crate::search) fn reach(point: Point) {
        HOOK.with(|h| {
            if let Some(hook) = h.borrow_mut().as_mut() {
                hook(point);
            }
        });
    }
}

/// One element-instance wait state (job, message, user task, timer, signal
/// or condition), as `searchElementInstanceWaitStates` and
/// `getProcessInstanceWaitStateStatistics` (#3206) both read it.
pub(crate) struct WaitState {
    pub(crate) element_instance_key: u64,
    /// The key of the wait's own source (job / subscription / user task /
    /// timer), all from one engine key space. An element instance can
    /// hold several waits (a job plus its boundary timer), so the
    /// tiebreak and the pagination cursor are `(element_instance_key,
    /// source_key)` — unique per row, as `query::paginate` requires.
    pub(crate) source_key: u64,
    pub(crate) process_instance_key: u64,
    /// The owning instance's process id, from the snapshot that yielded
    /// `element_id`: authorize and report this one, never a later re-read
    /// (#4136 review). `None` (unresolved) is hidden from a restricted caller.
    pub(crate) process_id: Option<String>,
    /// `element_id` is not known to belong to `process_id`: hidden from a
    /// restricted caller ([`readstore::OpenWait::unattributed`]).
    pub(crate) unattributed: bool,
    pub(crate) element_id: String,
    pub(crate) element_type: String,
    pub(crate) tenant_id: String,
    /// The discriminated wait-state details; the wait-state type is
    /// derived from it (`wait_state_type_of`), never stored alongside.
    pub(crate) details: models::WaitStateDetails,
}

impl WaitState {
    /// Whether `scope` admits the wait's process.
    pub(crate) fn visible_in(&self, scope: &ReadScope) -> bool {
        scope.is_all()
            || (!self.unattributed && self.process_id.as_deref().is_some_and(|p| scope.admits(p)))
    }
}

/// A wait-state row with what resolves its root instance.
type WaitSortRow<'a> = (WaitState, &'a dyn Fn(u64) -> u64);

/// The one declaration of each `searchElementInstanceWaitStates` sort field.
fn wait_state_sort_field<'a>(field: &str) -> query::SortField<WaitSortRow<'a>> {
    match field {
        "processInstanceKey" => query::SortField::Num(|(ws, _)| ws.process_instance_key as i128),
        "rootProcessInstanceKey" => {
            query::SortField::Num(|(ws, root)| root(ws.process_instance_key) as i128)
        }
        "elementId" => query::SortField::Text(|(ws, _)| ws.element_id.clone()),
        "elementInstanceKey" => query::SortField::Num(|(ws, _)| ws.element_instance_key as i128),
        _ => query::SortField::Num(|(ws, _)| ws.element_instance_key as i128),
    }
}

/// The wait-state sources `wants` selects.
fn wait_kinds(wants: &dyn Fn(models::WaitStateTypeEnum) -> bool) -> readstore::OpenWaitKinds {
    use models::WaitStateTypeEnum as T;
    readstore::OpenWaitKinds {
        job: wants(T::Job),
        message: wants(T::Message),
        user_task: wants(T::UserTask),
        timer: wants(T::Timer),
        signal: wants(T::Signal),
        condition: wants(T::Condition),
    }
}

/// Whether the keyset read selects exactly the rows `filter` matches (#3756),
/// so the narrow index count is the exact `totalItems`: no filter, or only a
/// bare `processInstanceKey` (the instance scope) and a bare
/// `waitStateType` (the source kinds). Destructured without `..`, so a new
/// filter field must be classified here.
fn wait_filter_is_exact(filter: Option<&models::ElementInstanceWaitStateFilter>) -> bool {
    let Some(models::ElementInstanceWaitStateFilter {
        element_instance_key,
        process_instance_key,
        root_process_instance_key,
        element_id,
        element_type,
        wait_state_type,
    }) = filter
    else {
        return true;
    };
    element_instance_key.is_none()
        && root_process_instance_key.is_none()
        && element_id.is_none()
        && element_type.is_none()
        && match process_instance_key {
            None => true,
            // Key scoping parses the key as `u64`, but the residual matcher
            // compares the original string, so only a canonical decimal key
            // (no leading zeros, no sign) selects exactly the matches.
            Some(models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(k)) => {
                is_canonical_key(&k.0)
            }
            Some(_) => false,
        }
        && matches!(
            wait_state_type,
            None | Some(models::WaitStateTypeFilterProperty::WaitStateTypeEnum(_))
        )
}

/// Whether `key` is the canonical decimal form of a `u64` (#3756): the
/// string a parsed key renders back to, so a string comparison against it
/// agrees with the numeric scope.
fn is_canonical_key(key: &str) -> bool {
    key.parse::<u64>().is_ok_and(|n| n.to_string() == key)
}

/// `(totalItems, hasMoreTotalItems)` of a residual-filtered keyset page
/// (#3756): the matches seen are only a lower bound when rows follow the page
/// (`more`) or precede it (`after_cursor`, earlier pages were not counted).
fn residual_page_total(seen: usize, more: bool, after_cursor: bool) -> (i64, bool) {
    let seen = i64::try_from(seen).unwrap_or(i64::MAX);
    (seen.saturating_add(i64::from(more)), more || after_cursor)
}

/// One keyset page of the default-order wait-states search (#3756): reads
/// chunks of the open sources through `fetch(cursor, chunk, left)`
/// (returning the merged rows), keeps the rows
/// `accept` maps to a match, and stops at `limit` matches plus a look-ahead
/// match (`more`) or when the sources are exhausted. The first chunk is the
/// page plus its look-ahead row; a residual filter that rejects rows widens
/// later chunks up to [`WAIT_STATE_MAX_CHUNK`]. The merged rows walked across
/// all chunks are bounded by `budget` (#3835, cf. the query layer's
/// `select_page`): a page whose cursor must walk more than `budget` merged
/// rows fails with
/// [`RowBudgetExceeded`](readstore::query::ReadModelError::RowBudgetExceeded)
/// instead of walking every open wait state. The budget is charged on the
/// merged rows the cursor walks, not on the rows each source and shard reads
/// before the merge: a fan-out over several sources reads a full chunk from
/// each, so charging those would reject a valid mixed-source page (#3835
/// review). `fetch` receives the merged-row budget left as its third
/// argument and bounds its own pre-merge read by it times its fan-out. The
/// budget always covers one full page plus its look-ahead row, so the
/// largest accepted page of an unfiltered read is never rejected. Only rows
/// `charged` admits count against the budget (#4136): a restricted caller's
/// scan-admitted read passes over hidden rows without spending it.
fn keyset_wait_page<T>(
    after: Option<(u64, u64)>,
    limit: usize,
    budget: usize,
    mut fetch: impl FnMut(
        Option<(u64, u64)>,
        usize,
        usize,
    ) -> Result<Vec<readstore::OpenWait>, readstore::query::ReadModelError>,
    mut charged: impl FnMut(&readstore::OpenWait) -> bool,
    mut accept: impl FnMut(readstore::OpenWait) -> Option<T>,
) -> Result<(Vec<T>, bool), readstore::query::ReadModelError> {
    let budget = budget.max(limit.saturating_add(1));
    let mut items: Vec<T> = Vec::new();
    let mut cursor = after;
    let mut read = 0usize;
    let mut chunk = limit.saturating_add(1);
    loop {
        let left = budget.saturating_sub(read);
        if left == 0 {
            return Err(readstore::query::ReadModelError::RowBudgetExceeded { budget });
        }
        let ask = chunk.min(left);
        let rows = fetch(cursor, ask, left).map_err(|e| match e {
            readstore::query::ReadModelError::RowBudgetExceeded { .. } => {
                readstore::query::ReadModelError::RowBudgetExceeded { budget }
            }
            e => e,
        })?;
        read = read.saturating_add(rows.iter().filter(|r| charged(r)).count());
        let exhausted = rows.len() < ask;
        for row in rows {
            cursor = Some(row.order_key());
            let Some(item) = accept(row) else {
                continue;
            };
            if items.len() == limit {
                return Ok((items, true));
            }
            items.push(item);
        }
        if exhausted {
            return Ok((items, false));
        }
        chunk = chunk
            .saturating_mul(2)
            .min(WAIT_STATE_MAX_CHUNK.max(limit.saturating_add(1)));
    }
}

/// The wait state one open source row projects, or `None` when the row
/// is not a wait state of a selected type — the single projection of
/// both the in-memory collector and the SQL-paged read (#3756).
pub(crate) fn wait_state_of(
    row: readstore::OpenWait,
    kinds: readstore::OpenWaitKinds,
) -> Option<WaitState> {
    // Everything reported comes from the row's own snapshot (#4136 review):
    // this function has no store to re-read a migrated instance from.
    let readstore::OpenWait {
        source,
        process_id,
        element,
        unattributed,
    } = row;
    let resolve = |fallback_element_id: &str| -> (String, String, String) {
        match element {
            Some(e) => (
                e.element_type,
                if e.tenant_id.is_empty() {
                    "<default>".to_string()
                } else {
                    e.tenant_id
                },
                e.element_id,
            ),
            None => (
                "UNKNOWN".to_string(),
                "<default>".to_string(),
                fallback_element_id.to_string(),
            ),
        }
    };
    match source {
        // JOB wait states: an element instance parked on an
        // activatable/locked job (`Created`/`Activated`). Failed/terminal
        // jobs are not wait states.
        readstore::OpenWaitSource::Job(job) => {
            use nanobpmn_engine_core::JobState;
            if !kinds.job || !matches!(job.state, JobState::Created | JobState::Activated) {
                return None;
            }
            let (element_type, tenant_id, element_id) = resolve(&job.element_id);
            let (job_kind, listener_event_type_enum) = job_kind_enums(&job.kind);
            // `listenerEventType` is only meaningful for listener jobs.
            let listener_event_type = if matches!(job_kind, models::JobKindEnum::BpmnElement) {
                types::Nullable::Null
            } else {
                types::Nullable::Present(listener_event_type_enum)
            };
            Some(WaitState {
                element_instance_key: job.element_instance_key,
                source_key: job.key,
                process_instance_key: job.instance_key,
                process_id,
                unattributed,
                element_id,
                element_type,
                tenant_id,
                details: models::JobWaitStateDetails::new(
                    models::JobKey(job.key.to_string()),
                    job.job_type.clone(),
                    job_kind,
                    listener_event_type,
                    types::Nullable::Present(job.retries),
                )
                .into(),
            })
        }
        // MESSAGE wait states: an element instance parked on an open
        // message subscription. Correlation key is null for start events
        // (never tracked here) so an empty stored key projects as null.
        readstore::OpenWaitSource::Message(sub) => {
            if !kinds.message {
                return None;
            }
            let (element_type, tenant_id, element_id) = resolve(&sub.element_id);
            let correlation_key = if sub.correlation_key.is_empty() {
                types::Nullable::Null
            } else {
                types::Nullable::Present(sub.correlation_key.clone())
            };
            Some(WaitState {
                element_instance_key: sub.element_instance_key,
                source_key: sub.subscription_key,
                process_instance_key: sub.instance_key,
                process_id,
                unattributed,
                element_id,
                element_type,
                tenant_id,
                details: models::MessageWaitStateDetails::new(
                    sub.message_name.clone(),
                    correlation_key,
                )
                .into(),
            })
        }
        // USER_TASK wait states: an element instance parked on an open
        // (native) user task. Two distinct things share the word "task"
        // here, so keep them separate: the underlying `user_tasks`
        // read-model *row* and the derived wait-state *view* projected
        // from it. Canonical Camunda lifecycle — the row is inserted on
        // `UserTaskCreated` and transitions to a terminal state
        // (`COMPLETED`/`CANCELED`) on completion/cancellation; the row is
        // retained with that terminal state, it is not deleted. The
        // derived wait-state view exists only while the row is still
        // `Created`, so an *open* park is exactly a row in `Created` and
        // terminal rows contribute nothing. The park carries the
        // user-task element instance's own `elementId`/`elementType:
        // USER_TASK`, plus `taskKey` (and `dueDate` when the task
        // declared one).
        readstore::OpenWaitSource::UserTask(task) => {
            use nanobpmn_engine_core::UserTaskState;
            if !kinds.user_task || task.state != UserTaskState::Created {
                return None;
            }
            let (element_type, tenant_id, element_id) = resolve(&task.element_id);
            let due_date = task
                .due_date
                .as_deref()
                .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
                .map(types::Nullable::Present)
                .unwrap_or(types::Nullable::Null);
            let details = models::UserTaskWaitStateDetails::new(
                models::UserTaskKey(task.key.to_string()),
                due_date,
            );
            Some(WaitState {
                element_instance_key: task.element_instance_key,
                source_key: task.key,
                process_instance_key: task.instance_key,
                process_id,
                unattributed,
                element_id,
                element_type,
                tenant_id,
                details: details.into(),
            })
        }
        // TIMER / SIGNAL / CONDITION wait states: an element instance
        // parked on (or guarded by a boundary for) an armed timer or an
        // open signal / conditional subscription. Engine timers are
        // one-shot (no cycles), so `repetitions` is always null; a
        // conditional fires on any change to a variable it references,
        // so `events` is empty (= all events).
        readstore::OpenWaitSource::Event(wait) => {
            let details: models::WaitStateDetails = match wait.wait_type {
                readstore::EventWaitType::Timer if kinds.timer => {
                    models::TimerWaitStateDetails::new(
                        wait.due_at_ms
                            .map(|d| types::Nullable::Present(d as i64))
                            .unwrap_or(types::Nullable::Null),
                        types::Nullable::Null,
                    )
                    .into()
                }
                readstore::EventWaitType::Signal if kinds.signal => {
                    models::SignalWaitStateDetails::new(wait.detail.clone()).into()
                }
                readstore::EventWaitType::Condition if kinds.condition => {
                    models::ConditionWaitStateDetails::new(wait.detail.clone(), Vec::new()).into()
                }
                _ => return None,
            };
            let (element_type, tenant_id, element_id) = resolve(&wait.element_id);
            Some(WaitState {
                element_instance_key: wait.element_instance_key,
                source_key: wait.wait_key,
                process_instance_key: wait.instance_key,
                process_id,
                unattributed,
                element_id,
                element_type,
                tenant_id,
                details,
            })
        }
    }
}

/// The requested sort of a wait-state search (none: the default order).
fn wait_state_sort(body: &Option<models::ElementInstanceWaitStateQuery>) -> Vec<query::SortKey> {
    query::sort_keys(
        body.as_ref().and_then(|q| q.sort.as_ref()),
        |r: &models::ElementInstanceWaitStateQuerySortRequest| (r.field.clone(), r.order),
    )
}

impl ServerImpl {
    /// Every open wait state in the read model whose type `wants` accepts —
    /// the single collector behind `searchElementInstanceWaitStates` (when
    /// its read cannot be paged in SQL) and
    /// `getProcessInstanceWaitStateStatistics` (#3206). It scans every job,
    /// subscription, user task and timer across all instances, or — with
    /// `instance` set — only that process instance's rows, read through the
    /// `instance_key` indexes so a per-instance poll never loads the retained
    /// history of every other instance.
    pub(crate) fn collect_wait_states(
        &self,
        wants: &dyn Fn(models::WaitStateTypeEnum) -> bool,
        instance: Option<u64>,
    ) -> Result<Vec<WaitState>, ()> {
        Ok(self.collect_wait_states_counted(wants, instance)?.0)
    }

    /// [`collect_wait_states`](Self::collect_wait_states) plus the number of
    /// source rows read, for a search's scanned-row metric (#3830).
    pub(crate) fn collect_wait_states_counted(
        &self,
        wants: &dyn Fn(models::WaitStateTypeEnum) -> bool,
        instance: Option<u64>,
    ) -> Result<(Vec<WaitState>, usize), ()> {
        let kinds = wait_kinds(wants);
        let (rows, read) = self
            .store
            .all_open_waits_counted(kinds, instance)
            .map_err(|e| {
                tracing::error!(error = %e, "reading the open wait states failed");
            })?;
        let states = rows
            .into_iter()
            .filter_map(|row| wait_state_of(row, kinds))
            .collect();
        Ok((states, read))
    }

    /// Searches element-instance wait states: element instances currently parked
    /// waiting on an external interaction. Three sources feed it — active jobs
    /// (`JOB`, waiting for a worker) from the jobs read model, open message
    /// subscriptions (`MESSAGE`, waiting for a correlated message) from the
    /// message-subscription read model, and open native user tasks (`USER_TASK`,
    /// waiting for a human) from the user-task read model. A concrete
    /// `waitStateType` filter skips the sources it excludes (see `wants` below).
    /// `rootProcessInstanceKey` resolves to the
    /// top-level ancestor by walking the `parentProcessInstanceKey` chain (issue
    /// #977) — a top-level instance roots to its own key, a call-activity child
    /// (issue #808) to the true top-level instance; see `element_instance_result`.
    /// Local read-model scan, matching the other
    /// `search*` endpoints.
    pub(crate) async fn search_element_instance_wait_states_impl(
        &self,
        body: &Option<models::ElementInstanceWaitStateQuery>,
    ) -> Result<apis::element_instance::SearchElementInstanceWaitStatesResponse, ()> {
        use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;

        // Per-route metrics + slow-query WARN (#3641, #3830): every source
        // row read counts as scanned, the page items as returned. A rejected
        // request (400) is observed too, with zero rows returned.
        let started = std::time::Instant::now();
        let scanned = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observe = |returned: usize| {
            crate::search::observe_query(
                "searchElementInstanceWaitStates",
                &nanobpmn_read_model::query::QueryStats {
                    rows_scanned: scanned.load(std::sync::atomic::Ordering::Relaxed) as u64,
                    rows_returned: returned as u64,
                    ..Default::default()
                },
                started.elapsed(),
            );
        };
        // #4136: only waits of processes the caller may read.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        // A scope admitting no process reads no wait, so hidden waits never
        // exhaust the page budget. The cursor is the search's own composite one.
        if matches!(&visible, ReadScope::Only(ids) if ids.is_empty()) {
            use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
            let page_request = body.as_ref().and_then(|q| q.page.as_ref());
            let sort = wait_state_sort(body);
            // As the search below: an unsorted forward page resumes after any
            // well-formed cursor, every other page looks its cursor up.
            let keyset = sort.is_empty()
                && page_or_400!(query::keyset_window::<(u64, u64)>(page_request), Resp).is_some();
            let response = if keyset {
                query::page_response::<(u64, u64)>(0, None, None)
            } else {
                page_or_400!(
                    super::message_subscriptions::empty_page::<(u64, u64), _>(
                        page_request,
                        &sort,
                        "",
                        wait_state_sort_field
                    ),
                    Resp
                )
            };
            return Ok(Resp::Status200_TheElementInstanceWaitStateSearchResult(
                models::ElementInstanceWaitStateQueryResult::new(response, Vec::new()),
            ));
        }
        // The search reads SQLite synchronously: never on a Tokio worker
        // (#4392). An unscoped whole-table read is admitted to the scan
        // workers first: the indexed attempt stops before it and asks for it.
        let response = {
            let server = self.clone();
            let body = body.clone();
            let visible = visible.clone();
            let scanned = std::sync::Arc::clone(&scanned);
            tokio::task::spawn_blocking(nanobpmn_read_model::hold::propagate(move || {
                server
                    .search_element_instance_wait_states_observed(&body, &visible, &scanned, false)
            }))
            .await
            .map_err(|_| ())?
        };
        let response = match response {
            Some(done) => done,
            None => {
                let server = self.clone();
                let body = body.clone();
                let scanned = std::sync::Arc::clone(&scanned);
                crate::search::scan_blocking(move || {
                    server
                        .search_element_instance_wait_states_observed(
                            &body, &visible, &scanned, true,
                        )
                        .unwrap_or(Err(()))
                })
                .await?
            }
        };
        let returned = match &response {
            Ok(Resp::Status200_TheElementInstanceWaitStateSearchResult(r)) => r.items.len(),
            _ => 0,
        };
        observe(returned);
        response
    }

    /// The wait-states search; call it only from a blocking worker. Without
    /// `scan_admitted` it returns `None` instead of reading every open wait
    /// state (or passing over more hidden ones than the row budget, #4136), so
    /// the caller reruns it under scan admission (#4392).
    pub(crate) fn search_element_instance_wait_states_observed(
        &self,
        body: &Option<models::ElementInstanceWaitStateQuery>,
        visible: &ReadScope,
        scanned: &std::sync::atomic::AtomicUsize,
        scan_admitted: bool,
    ) -> Option<Result<apis::element_instance::SearchElementInstanceWaitStatesResponse, ()>> {
        let needs_scan = std::cell::Cell::new(false);
        let out = self.wait_states_body(body, visible, scanned, scan_admitted, &needs_scan);
        if needs_scan.get() { None } else { Some(out) }
    }

    /// The wait-states search body; adds every source row it reads to
    /// `scanned` for the route's metrics. Sets `needs_scan` (and returns
    /// `Err`) when it would read every open wait state without
    /// `scan_admitted`.
    fn wait_states_body(
        &self,
        body: &Option<models::ElementInstanceWaitStateQuery>,
        visible: &ReadScope,
        scanned: &std::sync::atomic::AtomicUsize,
        scan_admitted: bool,
        needs_scan: &std::cell::Cell<bool>,
    ) -> Result<apis::element_instance::SearchElementInstanceWaitStatesResponse, ()> {
        use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());

        // Whether a wait-state source can contribute any row under the current
        // `waitStateType` filter. This endpoint is polled, and each source below
        // performs a full cross-shard read-model scan, so a concrete
        // `waitStateType` (e.g. `MESSAGE`) would otherwise still scan the jobs and
        // user-task stores only to discard every row post-collection. The guard
        // reuses `match_wait_state_type` — the same predicate the post-collection
        // filter applies — so type matching stays a single source of truth (no
        // duplicated enum logic to drift), and it short-circuits every source
        // uniformly rather than special-casing one.
        let wants = |t: models::WaitStateTypeEnum| {
            filter.is_none_or(|f| query::match_wait_state_type(&f.wait_state_type, &t.to_string()))
        };

        // Push the key scope into the read (#3634, #3643): a
        // `processInstanceKey` / `elementInstanceKey` / `rootProcessInstanceKey`
        // equality (or `$in`) filter reads only the named instances' (or root
        // trees') rows through the `instance_key` indexes instead of every
        // open wait state. The post-collection filter below still applies the
        // full predicate, so this only narrows what is read, never the result.
        let scope = wait_state_scope(
            filter,
            |eik| self.store.element_instance(eik).map(|ei| ei.instance_key),
            |pik| self.store.process_instance(pik).is_some(),
            |pik| self.store.child_process_instance_keys(pik),
        );

        // One memoised root resolver for both the filter and projection passes,
        // so a wait state's root chain is walked once even though the two passes
        // each ask for it.
        let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
        let matches = |ws: &WaitState| match filter {
            // #4136: an unresolvable process is hidden.
            _ if !ws.visible_in(visible) => false,
            None => true,
            Some(f) => {
                query::match_element_instance_key(
                    &f.element_instance_key,
                    &ws.element_instance_key.to_string(),
                ) && query::match_process_instance_key(
                    &f.process_instance_key,
                    &ws.process_instance_key.to_string(),
                ) && (
                    // Only resolve the (potentially multi-hop, per-row) root
                    // chain when a `rootProcessInstanceKey` filter is actually
                    // present — a `None` filter matches every row regardless,
                    // so resolving here would force a parent-chain lookup for
                    // every wait state before pagination for nothing (#977
                    // review). The paged projection below still resolves roots
                    // for the rows it returns.
                    f.root_process_instance_key.is_none()
                        || query::match_process_instance_key(
                            &f.root_process_instance_key,
                            &roots
                                .root_process_instance_key(ws.process_instance_key)
                                .to_string(),
                        )
                ) && query::match_element_id(&f.element_id, &ws.element_id)
                    && query::match_wait_state_element_type(&f.element_type, &ws.element_type)
                    && query::match_wait_state_type(
                        &f.wait_state_type,
                        wait_state_type_of(&ws.details),
                    )
            }
        };
        let project = |ws: WaitState| {
            models::ElementInstanceWaitStateResult::new(
                types::Nullable::Present(models::ProcessInstanceKey(
                    roots
                        .root_process_instance_key(ws.process_instance_key)
                        .to_string(),
                )),
                models::ProcessInstanceKey(ws.process_instance_key.to_string()),
                models::ElementInstanceKey(ws.element_instance_key.to_string()),
                ws.element_id,
                wait_state_element_type(&ws.element_type),
                ws.tenant_id,
                ws.process_id.unwrap_or_default(),
                ws.details,
            )
        };

        let page_request = body.as_ref().and_then(|q| q.page.as_ref());
        let sort_requested = body
            .as_ref()
            .and_then(|q| q.sort.as_ref())
            .is_some_and(|s| !s.is_empty());

        // #3756: in the default order (no sort; the order is the
        // `(elementInstanceKey, source key)` tiebreak) a first page or a
        // forward cursor page is read as keyset pages of the open sources,
        // through their wait-order indexes on the pooled read connections:
        // the read is O(page), not O(open wait states), and each chunk
        // releases its connection before the next one is taken.
        if !sort_requested
            && let Some((after, limit)) =
                page_or_400!(query::keyset_window::<(u64, u64)>(page_request), Resp)
        {
            let kinds = wait_kinds(&wants);
            let instances = scope.as_deref();
            let page = keyset_wait_page(
                after,
                limit,
                readstore::OPEN_WAITS_ROW_BUDGET,
                |cursor, chunk, left| {
                    #[cfg(test)]
                    if cursor != after {
                        interleave::reach(interleave::Point::NextChunk);
                    }
                    let mut q = readstore::OpenWaitQuery {
                        instances,
                        kinds,
                        after: cursor,
                        limit: chunk,
                        max_read: usize::MAX,
                    };
                    // Every source, instance scope and shard reads up to a
                    // chunk before the merge (#3835 review): the raw read
                    // allowance is the merged-row budget left per read.
                    q.max_read = left.saturating_mul(self.store.open_waits_fan_out(&q));
                    let max_read = q.max_read;
                    let counted = self.store.open_waits_page_counted(&q);
                    let (rows, read) = counted.inspect_err(|e| {
                        // An overrun read the whole allowance plus the row
                        // that tripped it: record it before failing (#3835).
                        if matches!(
                            e,
                            readstore::query::ReadModelError::RowBudgetExceeded { .. }
                        ) {
                            scanned.fetch_add(
                                max_read.saturating_add(1),
                                std::sync::atomic::Ordering::Relaxed,
                            );
                        }
                    })?;
                    // Rows read before the per-source and per-shard merges
                    // truncated them to the chunk (#3830).
                    scanned.fetch_add(read, std::sync::atomic::Ordering::Relaxed);
                    Ok(rows)
                },
                // #4136: once admitted as a scan, a restricted read passes
                // over hidden waits for free, so they never fail the search.
                |row| {
                    !scan_admitted
                        || visible.is_all()
                        || row
                            .attributed_process_id()
                            .is_some_and(|p| visible.admits(p))
                },
                |row| wait_state_of(row, kinds).filter(|ws| matches(ws)),
            );
            let (items, more) = match page {
                Ok(p) => p,
                // Hidden waits may have spent the indexed attempt's budget:
                // rerun under scan admission, charging only readable ones.
                Err(readstore::query::ReadModelError::RowBudgetExceeded { .. })
                    if !visible.is_all() && !scan_admitted =>
                {
                    needs_scan.set(true);
                    return Err(());
                }
                Err(readstore::query::ReadModelError::RowBudgetExceeded { budget }) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                        crate::ProblemKind::InvalidArgument,
                        format!(
                            "this wait-state search reads more than {budget} rows; narrow the \
                             filter (for example by processInstanceKey)"
                        ),
                    )));
                }
                Err(_) => return Err(()),
            };
            // The total from the narrow index counts when SQL selects
            // exactly the matches, bounded by `OPEN_WAITS_COUNT_CAP` (#3835:
            // a larger total is the cap flagged by `hasMoreTotalItems`);
            // otherwise counting would need the full scan this path avoids,
            // so the total is the lower bound seen, flagged the same way.
            // A restricted scope is a residual filter too (#4136): the
            // index counts would include hidden rows.
            let (total, has_more_total) = if visible.is_all() && wait_filter_is_exact(filter) {
                let (total, capped) = self
                    .store
                    .count_open_waits(instances, kinds, readstore::OPEN_WAITS_COUNT_CAP)
                    .map_err(|_| ())?;
                (i64::try_from(total).unwrap_or(i64::MAX), capped)
            } else {
                residual_page_total(items.len(), more, after.is_some())
            };
            let mut response = query::page_response(
                total,
                items
                    .first()
                    .map(|ws| (ws.element_instance_key, ws.source_key)),
                items
                    .last()
                    .map(|ws| (ws.element_instance_key, ws.source_key)),
            );
            response.has_more_total_items = has_more_total;
            #[cfg(test)]
            interleave::reach(interleave::Point::Projection);
            let items = items.into_iter().map(project).collect();
            return Ok(Resp::Status200_TheElementInstanceWaitStateSearchResult(
                models::ElementInstanceWaitStateQueryResult::new(response, items),
            ));
        }

        // Push the key scope into the read (#3634, #3643): a
        // `processInstanceKey` / `elementInstanceKey` / `rootProcessInstanceKey`
        // equality (or `$in`) filter reads only the named instances' (or root
        // trees') rows through the `instance_key` indexes instead of every
        // open wait state. The post-collection filter below still applies the
        // full predicate, so this only narrows what is read, never the result.
        // Count the raw source rows read, before projection drops the rows
        // that are not a selected wait state (#3830).
        let mut states: Vec<WaitState> = Vec::new();
        let mut read = 0usize;
        match scope {
            Some(instances) => {
                for k in instances {
                    let (s, n) = self.collect_wait_states_counted(&wants, Some(k))?;
                    states.extend(s);
                    read = read.saturating_add(n);
                }
            }
            None => {
                if !scan_admitted {
                    needs_scan.set(true);
                    return Err(());
                }
                let (s, n) = self.collect_wait_states_counted(&wants, None)?;
                states = s;
                read = n;
            }
        }
        scanned.fetch_add(read, std::sync::atomic::Ordering::Relaxed);
        let matched: Vec<WaitState> = states.into_iter().filter(|ws| matches(ws)).collect();

        // Sort by the requested fields (the shared search sort); the element
        // instance key tiebreaks, so the default (no sort) order is unchanged
        // and cursor pagination stays stable.
        let sort = wait_state_sort(body);
        let root = |key| roots.root_process_instance_key(key);
        let mut sorted: Vec<((u64, u64), WaitSortRow<'_>)> = matched
            .into_iter()
            .map(|ws| ((ws.element_instance_key, ws.source_key), (ws, &root as _)))
            .collect();
        query::sort_items(
            &mut sorted,
            &sort,
            |(_, row), field| wait_state_sort_field(field).value(row),
            |(key, _)| *key,
        );
        let page = page_or_400!(
            query::paginate_pinned(sorted, page_request, &sort, "", wait_state_sort_field),
            Resp
        );
        #[cfg(test)]
        interleave::reach(interleave::Point::Projection);
        let items: Vec<models::ElementInstanceWaitStateResult> =
            page.items.into_iter().map(|(ws, _)| project(ws)).collect();

        Ok(Resp::Status200_TheElementInstanceWaitStateSearchResult(
            models::ElementInstanceWaitStateQueryResult::new(page.response, items),
        ))
    }

    /// `POST /v2/agent-instances/search` — filter, sort and paginate agent
    /// instances from the S4 read model (mirrors `search_element_instances_impl`).
    pub(crate) async fn search_agent_instances_impl(
        &self,
        body: &Option<models::AgentInstanceSearchQuery>,
    ) -> Result<apis::agent_instance::SearchAgentInstancesResponse, ()> {
        use apis::agent_instance::SearchAgentInstancesResponse as Resp;

        // #4136: the scope is part of the filter, so every read path below
        // counts and pages only visible rows.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        let mut scoped = body.clone();
        if !visible.is_all() {
            let f = scoped
                .get_or_insert_with(models::AgentInstanceSearchQuery::new)
                .filter
                .get_or_insert_with(models::AgentInstanceFilter::new);
            crate::read_authz::restrict_string_filter(&mut f.process_definition_id, &visible);
        }
        let body = &scoped;

        // The search reads SQLite synchronously and waits on each shard's
        // search-connection mutex, so it runs on a blocking worker, never on a
        // Tokio worker (#3398): a burst of searches cannot starve unrelated
        // routes. The semaphore bounds how many blocking workers it occupies,
        // and a search whose client disconnects while queued never runs.
        static AGENT_SEARCH_PERMITS: tokio::sync::Semaphore =
            tokio::sync::Semaphore::const_new(AGENT_SEARCH_CONCURRENCY);
        // The query layer (ADR 0073, #3641): every request whose filter, sort
        // and page it can express exactly reads O(page) index entries and
        // only the returned page's wide rows (#3398).
        if let Some(plan) = agent_layer_plan(body.as_ref()) {
            // The same cancellable, permit-bounded snapshot read as the
            // in-memory path: a search whose client disconnected while queued
            // never runs, and the REST projection runs on the blocking worker
            // after the shard snapshots are released (#3657).
            // Per-route metrics + slow-query WARN (#3641): the layer's
            // statistics on success; a failed or rejected request is
            // observed too, with zero rows.
            let started = std::time::Instant::now();
            let page = Arc::clone(&self.store)
                .agent_search_cancellable(
                    &AGENT_SEARCH_PERMITS,
                    move |snapshot| Ok(agent_layer_page(snapshot, &plan)),
                    |page| page.map(|(page, stats)| (page.into_result(), stats)),
                )
                .await;
            let page = match page {
                Ok(Some(Ok((result, stats)))) => {
                    crate::search::observe_query("searchAgentInstances", &stats, started.elapsed());
                    Ok(result)
                }
                Ok(Some(Err(e))) => {
                    // Not a failure where the in-memory pipeline answers and
                    // observes the request.
                    if !e.falls_back(self.store.is_split()) {
                        observe_layer_failure(started);
                    }
                    Err(e)
                }
                _ => {
                    observe_layer_failure(started);
                    return Err(());
                }
            };
            match page {
                Ok(Ok(result)) => return Ok(Resp::Status200_TheAgentInstanceSearchResult(result)),
                Ok(Err(_)) => return Err(()),
                Err(AgentLayerError::InvalidCursor(e)) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                        crate::invalid_cursor_problem(&e),
                    ));
                }
                Err(AgentLayerError::Store) => return Err(()),
                Err(e @ AgentLayerError::OverBudget(budget))
                    if !e.falls_back(self.store.is_split()) =>
                {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                        crate::ProblemKind::InvalidArgument,
                        format!(
                            "this page reads too much of the history: a request may read at most \
                             {budget} agent instances. Use a smaller limit or a narrower filter"
                        ),
                    )));
                }
                // More than the layer's bounds allow: the in-memory
                // pipeline below answers it (#4422, #4476).
                Err(AgentLayerError::TooBroad | AgentLayerError::OverBudget(_)) => {}
            }
        }
        // Per-route metrics + slow-query WARN for the fallback pipeline
        // (#3895): every summary row it reads (across consistency retries)
        // and every full row it loads counts as scanned, the page items as
        // returned. A failed or rejected request is observed with zero rows
        // returned.
        let started = std::time::Instant::now();
        let scanned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // The slow-query line names the request's filter and sort FIELDS
        // (never their values), so a slow fallback says what it served (#4422).
        let shape = agent_fallback_shape(body.as_ref());
        let observe = |returned: usize| {
            crate::search::observe_query(
                "searchAgentInstances",
                &nanobpmn_read_model::query::QueryStats {
                    rows_scanned: scanned.load(std::sync::atomic::Ordering::Relaxed) as u64,
                    rows_returned: returned as u64,
                    plan: vec![shape.clone()],
                    ..Default::default()
                },
                started.elapsed(),
            );
        };
        let body = body.clone();
        let counter = Arc::clone(&scanned);
        let result = Arc::clone(&self.store)
            .agent_search_cancellable(
                &AGENT_SEARCH_PERMITS,
                move |snapshot| {
                    let count = |n: usize| {
                        counter.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
                    };
                    // Only the SQL-bound page runs inside the shard snapshots.
                    Ok(nanobpmn_search::agent::search_agent_instance_page(
                        body.as_ref(),
                        |pushdown| {
                            let rows = snapshot.summaries(pushdown);
                            if let Ok(rows) = &rows {
                                count(rows.len());
                            }
                            rows
                        },
                        |keys| {
                            let rows = snapshot.by_keys(keys);
                            if let Ok(rows) = &rows {
                                count(rows.len());
                            }
                            rows
                        },
                    ))
                },
                // The REST projection runs after they are released (#3657),
                // still on the blocking worker.
                |page| {
                    page.and_then(|page| {
                        page.into_result()
                            .map_err(nanobpmn_search::SearchError::Projection)
                    })
                },
            )
            .await;
        let result = match result {
            Ok(Some(Ok(result))) => result,
            Ok(Some(Err(nanobpmn_search::SearchError::InvalidCursor(e)))) => {
                observe(0);
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
            _ => {
                observe(0);
                return Err(());
            }
        };
        observe(result.items.len());
        Ok(Resp::Status200_TheAgentInstanceSearchResult(result))
    }
}

/// The in-memory pipeline's "plan" for the slow-query line (#4422): the
/// request's filter field names and sort field names, never a value, so the
/// log says which fields kept a search off the query layer without leaking
/// keys or tenant ids.
pub(crate) fn agent_fallback_shape(body: Option<&models::AgentInstanceSearchQuery>) -> String {
    let filter: Vec<String> = body
        .and_then(|b| b.filter.as_ref())
        .and_then(|f| serde_json::to_value(f).ok())
        .and_then(|v| match v {
            serde_json::Value::Object(m) => Some(
                m.into_iter()
                    .filter(|(_, v)| !v.is_null())
                    .map(|(k, _)| k)
                    .collect(),
            ),
            _ => None,
        })
        .unwrap_or_default();
    let sort: Vec<String> =
        nanobpmn_search::query::sort_keys(body.and_then(|b| b.sort.as_ref()), |r| {
            (r.field.clone(), r.order)
        })
        .into_iter()
        .map(|s| s.field)
        .collect();
    format!(
        "in-memory fallback filter=[{}] sort=[{}]",
        filter.join(","),
        sort.join(",")
    )
}

/// Records a failed `searchAgentInstances` query-layer request in the route's
/// metrics, with zero rows (#3641).
fn observe_layer_failure(started: std::time::Instant) {
    crate::search::observe_query(
        "searchAgentInstances",
        &nanobpmn_read_model::query::QueryStats::default(),
        started.elapsed(),
    );
}

/// An agent-instance search the query layer serves exactly: the
/// [`AGENT_INSTANCES`](nanobpmn_read_model::query::resources::agent_wait::AGENT_INSTANCES)
/// predicates and sort, the page size and the decoded cursor.
#[derive(Debug, Clone)]
pub(crate) struct AgentLayerPlan {
    filter: Option<models::AgentInstanceFilter>,
    predicates: Vec<nanobpmn_read_model::query::Predicate>,
    sort: Option<nanobpmn_read_model::query::Sort>,
    limit: usize,
    cursor: Option<(Key, nanobpmn_read_model::query::PageDirection)>,
    /// The `elementInstanceKeys` candidate sets (#4422), resolved to agent
    /// keys through the association inside the search snapshot.
    element_keys: Vec<Vec<i64>>,
    /// The sort values the cursor pins (#4718), if any.
    pinned: Option<Vec<nanobpmn_read_model::query::Value>>,
    /// The request's sort list.
    sort_keys: Vec<nanobpmn_search::query::SortKey>,
}

#[derive(Debug)]
pub(crate) enum AgentLayerError {
    InvalidCursor(nanobpmn_search::query::InvalidCursor),
    Store,
    /// The `elementInstanceKeys` filter matches more agents than one search
    /// binds: the in-memory pipeline answers it (#4422).
    TooBroad,
    /// The page needs more work than its row and step budget, of this many
    /// rows, pays for (a wide date range sorted by another field, #4476). The
    /// in-memory pipeline answers it, but not over split stores: it would read
    /// what their allowance refused (ADR 0075, Q4).
    OverBudget(usize),
}

impl AgentLayerError {
    /// Whether the in-memory pipeline answers the request instead. `split`:
    /// the stores are split.
    fn falls_back(&self, split: bool) -> bool {
        match self {
            Self::TooBroad => true,
            Self::OverBudget(_) => !split,
            Self::InvalidCursor(_) | Self::Store => false,
        }
    }
}

impl From<nanobpmn_read_model::query::ReadModelError> for AgentLayerError {
    fn from(e: nanobpmn_read_model::query::ReadModelError) -> Self {
        use nanobpmn_read_model::query::ReadModelError;
        match e {
            ReadModelError::RowBudgetExceeded { budget } => Self::OverBudget(budget),
            _ => Self::Store,
        }
    }
}

/// Filter fields the layer pushes down, with their REST JSON names.
const AGENT_LAYER_FIELDS: &[&str] = &[
    "agentInstanceKey",
    "agentDefinitionKey",
    "processInstanceKey",
    "rootProcessInstanceKey",
    "processDefinitionKey",
    "status",
    "processDefinitionId",
    "tenantId",
    "elementId",
    "elementInstanceKeys",
    "creationDate",
    "lastUpdatedDate",
    "completionDate",
];

/// Pushes the date filters (#4476) as the matcher decides them, or `None`
/// for a `$neq`: no index seeks it, so like every other `$neq` it stays on
/// the in-memory pipeline.
fn push_agent_dates(
    f: &models::AgentInstanceFilter,
    out: &mut Vec<nanobpmn_read_model::query::Predicate>,
) -> Option<()> {
    use super::jobs::{Absent, push_time};
    for (field, prop, absent) in [
        ("creationDate", &f.creation_date, Absent::Never),
        ("lastUpdatedDate", &f.last_updated_date, Absent::Never),
        ("completionDate", &f.completion_date, Absent::Null),
    ] {
        if let Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(a)) = prop
            && a.dollar_neq.is_some()
        {
            return None;
        }
        push_time(out, field, prop.as_ref(), absent);
    }
    Some(())
}

/// The exact values of an equality form (see [`agent_filter_value_is_exact`]):
/// a bare string, `$eq` or `$in`.
fn agent_filter_exact_strings(v: &serde_json::Value) -> Option<Vec<String>> {
    match v {
        serde_json::Value::String(s) => Some(vec![s.clone()]),
        serde_json::Value::Object(m) if m.len() == 1 => match m.iter().next() {
            Some((op, serde_json::Value::String(s))) if op == "$eq" => Some(vec![s.clone()]),
            Some((op, serde_json::Value::Array(xs))) if op == "$in" => {
                xs.iter().map(|x| x.as_str().map(str::to_owned)).collect()
            }
            _ => None,
        },
        _ => None,
    }
}

/// The `elementInstanceKeys` filter as the layer resolves it (#4422): one
/// candidate key set per list entry (the matcher's "associated with all of
/// the provided keys": an agent matches an entry when ANY of its associated
/// keys is in the entry's set), or `None` when an entry is not an exact
/// equality form of canonical keys.
fn agent_element_key_sets(v: &serde_json::Value) -> Option<Vec<Vec<i64>>> {
    let entries = v.as_array()?;
    let mut sets = Vec::with_capacity(entries.len());
    for e in entries {
        if !agent_filter_value_is_exact(e, true) {
            return None;
        }
        let keys = agent_filter_exact_strings(e)?
            .iter()
            .map(|k| k.parse::<u64>().ok().map(|k| k as i64))
            .collect::<Option<Vec<i64>>>()?;
        sets.push(keys);
    }
    Some(sets)
}

/// Whether `v` is an equality form whose meaning the pushdown captures
/// exactly: a bare string, or an object holding only `$eq` or only `$in`
/// of strings. Key fields additionally need canonical decimal keys, which
/// the pushdown parses without loss.
fn agent_filter_value_is_exact(v: &serde_json::Value, key: bool) -> bool {
    let ok = |s: &serde_json::Value| s.as_str().is_some_and(|s| !key || is_canonical_key(s));
    match v {
        serde_json::Value::String(_) => ok(v),
        serde_json::Value::Object(m) if m.len() == 1 => match m.iter().next() {
            Some((op, x)) if op == "$eq" => ok(x),
            Some((op, serde_json::Value::Array(xs))) if op == "$in" => xs.iter().all(ok),
            _ => false,
        },
        _ => false,
    }
}

/// The layer plan for an agent-instance search, or `None` when some part of
/// the request (a non-equality operator on a non-date field, a `$neq`, an
/// unpushed field, a multi-field or undeclared sort, an offset) needs the
/// in-memory pipeline.
pub(crate) fn agent_layer_plan(
    body: Option<&models::AgentInstanceSearchQuery>,
) -> Option<AgentLayerPlan> {
    use nanobpmn_read_model::query::{Op, PageDirection, Predicate, Sort, Value};
    let filter = body.and_then(|b| b.filter.clone());
    let mut predicates = Vec::new();
    let mut element_keys = Vec::new();
    if let Some(f) = filter.as_ref() {
        let json = serde_json::to_value(f).ok()?;
        for (name, v) in json.as_object()? {
            if v.is_null() {
                continue;
            }
            if !AGENT_LAYER_FIELDS.contains(&name.as_str()) {
                return None;
            }
            if name == "elementInstanceKeys" {
                element_keys = agent_element_key_sets(v)?;
                continue;
            }
            if name == "elementId" {
                if !agent_filter_value_is_exact(v, false) {
                    return None;
                }
                predicates.push(Predicate::new(
                    "elementId",
                    Op::In,
                    agent_filter_exact_strings(v)?
                        .into_iter()
                        .map(Value::Text)
                        .collect(),
                ));
                continue;
            }
            if name.ends_with("Date") {
                // `push_agent_dates` below.
                continue;
            }
            let key = name.ends_with("Key");
            if !agent_filter_value_is_exact(v, key) {
                return None;
            }
        }
        let p = nanobpmn_search::pushdown::agent_instance_pushdown(f);
        let mut push_keys = |field: &str, given: bool, vals: &Option<Vec<Key>>| -> Option<()> {
            if given {
                let vals = vals.as_ref()?;
                predicates.push(Predicate::new(
                    field,
                    Op::In,
                    vals.iter().map(|k| Value::Int(*k as i64)).collect(),
                ));
            }
            Some(())
        };
        push_keys("agentInstanceKey", f.agent_instance_key.is_some(), &p.keys)?;
        push_keys(
            "agentDefinitionKey",
            f.agent_definition_key.is_some(),
            &p.agent_definition_keys,
        )?;
        push_keys(
            "processInstanceKey",
            f.process_instance_key.is_some(),
            &p.process_instance_keys,
        )?;
        push_keys(
            "rootProcessInstanceKey",
            f.root_process_instance_key.is_some(),
            &p.root_process_instance_keys,
        )?;
        push_keys(
            "processDefinitionKey",
            f.process_definition_key.is_some(),
            &p.process_definition_keys,
        )?;
        let mut push_text = |field: &str, given: bool, vals: &Option<Vec<String>>| -> Option<()> {
            if given {
                let vals = vals.as_ref()?;
                predicates.push(Predicate::new(
                    field,
                    Op::In,
                    vals.iter().map(|s| Value::Text(s.clone())).collect(),
                ));
            }
            Some(())
        };
        push_text("status", f.status.is_some(), &p.statuses)?;
        push_text(
            "processDefinitionId",
            f.process_definition_id.is_some(),
            &p.process_definition_ids,
        )?;
        push_text("tenantId", f.tenant_id.is_some(), &p.tenant_ids)?;
        push_agent_dates(f, &mut predicates)?;
        // Each pushed value is one SQLite bind parameter; an oversized set
        // would hit the bind-variable limit, so it keeps the in-memory
        // pipeline, as the pre-layer pushdown does (`PUSHDOWN_MAX_IN`).
        let bound: usize = predicates.iter().map(|p| p.values.len()).sum::<usize>()
            + element_keys.iter().map(Vec::len).sum::<usize>();
        if bound > nanobpmn_read_model::PUSHDOWN_MAX_IN {
            return None;
        }
    }
    let sorts = nanobpmn_search::query::sort_keys(body.and_then(|b| b.sort.as_ref()), |r| {
        (r.field.clone(), r.order)
    });
    let sort = match sorts.as_slice() {
        [] => None,
        [s] if matches!(
            s.field.as_str(),
            "agentInstanceKey" | "creationDate" | "lastUpdatedDate"
        ) =>
        {
            Some(Sort {
                field: s.field.clone(),
                descending: s.descending,
            })
        }
        _ => return None,
    };
    let page = body.and_then(|b| b.page.as_ref());
    let decode = |field, raw: Option<&str>| {
        nanobpmn_search::query::decode_page_cursor(
            field,
            raw,
            nanobpmn_search::query::decode_cursor,
        )
    };
    let (limit, cursor) = match page {
        Some(models::SearchQueryPageRequest::CursorBackwardPagination(p)) => {
            // An undecodable cursor goes to the in-memory pipeline, which
            // answers it with the same 400.
            let before = decode("before", p.before.as_deref()).ok()?;
            // The page size, clamped exactly as a forward page of that limit.
            let forward = models::SearchQueryPageRequest::CursorForwardPagination(
                models::CursorForwardPagination {
                    after: None,
                    limit: p.limit,
                },
            );
            let (_, limit) =
                nanobpmn_search::query::keyset_window::<u64>(Some(&forward)).ok()??;
            (limit, before.map(|k| (k, PageDirection::Before)))
        }
        _ => {
            let (after, limit) = nanobpmn_search::query::keyset_window::<u64>(page).ok()??;
            (limit, after.map(|k| (k, PageDirection::After)))
        }
    };
    if limit == 0 {
        // A count-only page stays on the in-memory pipeline's envelope.
        return None;
    }
    Some(AgentLayerPlan {
        filter,
        predicates,
        sort,
        limit,
        cursor,
        pinned: nanobpmn_search::query::pinned_values(
            page,
            &sorts,
            nanobpmn_search::agent::agent_instance_sort_field,
        ),
        sort_keys: sorts,
        element_keys,
    })
}

/// Runs an [`AgentLayerPlan`] inside one read snapshot per shard (#3398):
/// the cursor check, phase 1 (the page's keys through the
/// `qx_agent_instances_*` indexes), phase 2 (only those rows' wide columns)
/// and the indexed `COUNT(*)` all read the same commit, so a row updated
/// mid-search can never be returned out of order or counted twice.
pub(crate) fn agent_layer_page(
    snapshot: &readstore::AgentSearchSnapshot<'_, '_>,
    plan: &AgentLayerPlan,
) -> Result<
    (
        nanobpmn_search::agent::AgentInstanceSearchPage,
        nanobpmn_read_model::query::QueryStats,
    ),
    AgentLayerError,
> {
    use nanobpmn_read_model::query::Allowance;
    let allowance = Allowance::for_files(plan.limit.saturating_add(2));
    agent_layer_page_within(snapshot, plan, allowance, allowance)
}

/// [`agent_layer_page`], whose page over split stores (ADR 0075, Q4) is paid
/// from `split` and whose total from `counting`, over all shards. When that runs out it is a lower bound.
fn agent_layer_page_within(
    snapshot: &readstore::AgentSearchSnapshot<'_, '_>,
    plan: &AgentLayerPlan,
    mut split: nanobpmn_read_model::query::Allowance,
    mut counting: nanobpmn_read_model::query::Allowance,
) -> Result<
    (
        nanobpmn_search::agent::AgentInstanceSearchPage,
        nanobpmn_read_model::query::QueryStats,
    ),
    AgentLayerError,
> {
    use nanobpmn_read_model::query::resources::agent_wait::AGENT_INSTANCES;
    use nanobpmn_read_model::query::{
        Cursor, PageDirection, QuerySpec, ReadOptions, RowBudget, count_matching_within,
        cursor_sort_values, merge_key_pages, select_page, validate,
    };
    let conns = snapshot.connections().map_err(|_| AgentLayerError::Store)?;
    let (predicates, association_reads) = agent_element_key_predicates(&conns, plan, &mut split)?;
    let cursor = match plan.cursor {
        None => None,
        Some((key, direction)) => {
            let field = match direction {
                PageDirection::After => "after",
                PageDirection::Before => "before",
            };
            // A pinned cursor resumes where the previous page ended (#4718).
            // The row of a key-only one must exist AND match the filter, as
            // in `paginate`: otherwise it cannot be placed.
            let sort: Vec<_> = plan.sort.iter().cloned().collect();
            let mut sort_values = plan.pinned.clone().and_then(|sort_values| {
                let cursor = Cursor {
                    sort_values,
                    key: key as i64,
                };
                nanobpmn_search::query::seekable(&AGENT_INSTANCES, &sort, cursor)
                    .map(|c| c.sort_values)
            });
            for conn in &conns {
                if sort_values.is_some() {
                    break;
                }
                sort_values = cursor_sort_values(
                    conn,
                    &AGENT_INSTANCES,
                    &predicates,
                    key as i64,
                    &sort,
                    &mut split,
                )
                .map_err(AgentLayerError::from)?;
            }
            let sort_values = sort_values.ok_or(AgentLayerError::InvalidCursor(
                nanobpmn_search::query::InvalidCursor { field },
            ))?;
            Some((
                Cursor {
                    sort_values,
                    key: key as i64,
                },
                direction,
            ))
        }
    };
    let spec = QuerySpec {
        predicates: predicates.clone(),
        sort: plan.sort.clone().into_iter().collect(),
        direction: cursor.as_ref().map(|c| c.1).unwrap_or_default(),
        cursor: cursor.map(|c| c.0),
        limit: plan.limit,
    };
    validate(&AGENT_INSTANCES, &spec).map_err(AgentLayerError::from)?;
    // Every predicate is pushed (no residual), so phase 1 reads at most
    // `limit + 1` index entries per shard.
    let opts = ReadOptions {
        budget: RowBudget(plan.limit.saturating_add(2)),
        explain: false,
        split: None,
    };
    let mut pages = Vec::with_capacity(conns.len());
    for conn in &conns {
        let page = select_page(
            conn,
            &AGENT_INSTANCES,
            &spec,
            ReadOptions {
                split: Some(split),
                ..opts
            },
            |_, _, _| Ok(true),
            |_, keys| Ok(keys.to_vec()),
        )
        .map_err(AgentLayerError::from)?;
        split.charge(&page.1);
        pages.push(page);
    }
    let (keys, mut stats) = merge_key_pages(&AGENT_INSTANCES, &spec, pages);
    let page_keys: Vec<Key> = keys.items.iter().map(|k| *k as Key).collect();
    let mut full: std::collections::HashMap<Key, readstore::AgentInstanceRow> =
        std::collections::HashMap::new();
    if !page_keys.is_empty() {
        for row in snapshot
            .by_keys(&page_keys)
            .map_err(|_| AgentLayerError::Store)?
        {
            full.insert(row.agent_instance_key, row);
        }
    }
    // Same snapshot as phase 1, so every selected key is present and still
    // matches; the filter re-check is a guard, never a consistency repair.
    let rows: Vec<readstore::AgentInstanceRow> = page_keys
        .iter()
        .filter_map(|k| full.remove(k))
        .filter(|row| {
            plan.filter
                .as_ref()
                .is_none_or(|f| nanobpmn_search::agent::match_agent_instance_filter(row, f))
        })
        .collect();
    let (mut total, mut capped) = (0_u64, false);
    for conn in &conns {
        let (n, over) = count_matching_within(conn, &AGENT_INSTANCES, &predicates, &mut counting)
            .map_err(AgentLayerError::from)?;
        total = total.saturating_add(n);
        capped = over;
        if capped {
            // The page itself is a lower bound too.
            let seen = rows.len().saturating_add(usize::from(keys.has_more));
            total = total.max(u64::try_from(seen).unwrap_or(u64::MAX));
            break;
        }
    }
    let mut response = nanobpmn_search::query::pinned_page_response(
        i64::try_from(total).unwrap_or(i64::MAX),
        &plan.sort_keys,
        "agentInstanceKey",
        &rows,
        |r| r.agent_instance_key,
        nanobpmn_search::agent::agent_instance_sort_val,
    );
    response.has_more_total_items = capped;
    stats.rows_returned = rows.len() as u64;
    stats.rows_scanned = stats.rows_scanned.saturating_add(association_reads);
    Ok((
        nanobpmn_search::agent::AgentInstanceSearchPage { response, rows },
        stats,
    ))
}

/// The plan's predicates plus, for an `elementInstanceKeys` filter, the
/// agents its association resolves to (#4422), as one `agentInstanceKey IN`
/// predicate (ANDed with any other key filter), and the association rows
/// read. Each entry's set is the union over every shard; the entries
/// intersect. [`AgentLayerError::TooBroad`] once the agents outgrow the
/// bind budget the plan left.
fn agent_element_key_predicates(
    conns: &[&nanobpmn_read_model::query::rusqlite::Connection],
    plan: &AgentLayerPlan,
    split: &mut nanobpmn_read_model::query::Allowance,
) -> Result<(Vec<nanobpmn_read_model::query::Predicate>, u64), AgentLayerError> {
    use nanobpmn_read_model::query::resources::agent_wait::agents_for_element_keys;
    use nanobpmn_read_model::query::{Op, Predicate, Value};
    let mut predicates = plan.predicates.clone();
    if plan.element_keys.is_empty() {
        return Ok((predicates, 0));
    }
    let bound: usize = predicates.iter().map(|p| p.values.len()).sum();
    let max = nanobpmn_read_model::PUSHDOWN_MAX_IN.saturating_sub(bound);
    let mut read = 0u64;
    let mut agents: Option<std::collections::BTreeSet<i64>> = None;
    for set in &plan.element_keys {
        let mut found = std::collections::BTreeSet::new();
        for conn in conns {
            let (keys, n) = agents_for_element_keys(conn, set, max, &plan.predicates, split)
                .map_err(AgentLayerError::from)?;
            read = read.saturating_add(n);
            found.extend(keys.ok_or(AgentLayerError::TooBroad)?);
            if found.len() > max {
                return Err(AgentLayerError::TooBroad);
            }
        }
        agents = Some(match agents {
            None => found,
            Some(prev) => prev.intersection(&found).copied().collect(),
        });
    }
    let agents = agents.unwrap_or_default();
    predicates.push(Predicate::new(
        "agentInstanceKey",
        Op::In,
        agents.into_iter().map(Value::Int).collect(),
    ));
    Ok((predicates, read))
}

#[cfg(test)]
mod tests {
    use super::{is_canonical_key, keyset_wait_page, residual_page_total};

    #[test]
    fn only_canonical_decimal_keys_are_exact() {
        assert!(is_canonical_key("123"));
        assert!(is_canonical_key("0"));
        assert!(!is_canonical_key("000123"));
        assert!(!is_canonical_key("+123"));
        assert!(!is_canonical_key(""));
        assert!(!is_canonical_key("12a"));
    }

    #[test]
    fn residual_total_is_a_lower_bound_after_a_cursor() {
        // Final forward page of eight matches at limit 3: two seen, none
        // after, but six on earlier pages — the total is not exact.
        assert_eq!(residual_page_total(2, false, true), (2, true));
        assert_eq!(residual_page_total(3, true, false), (4, true));
        assert_eq!(residual_page_total(2, false, false), (2, false));
    }

    /// `n` open timer waits, one per element instance `1..=n`.
    fn timers(n: i64) -> nanobpmn_read_model::ReadStore {
        let store = nanobpmn_read_model::ReadStore::open(None).expect("store");
        store
            .with_read_conn(|c| {
                for k in 1..=n {
                    c.execute(
                        "INSERT INTO event_waits (wait_key, wait_type, instance_key, \
                         element_instance_key, element_id, detail) \
                         VALUES (?1, 'TIMER', 1, ?1, 'e', 'd')",
                        [k],
                    )?;
                }
                Ok(())
            })
            .expect("insert");
        store
    }

    fn page_of(
        store: &nanobpmn_read_model::ReadStore,
        limit: usize,
        budget: usize,
        accept: impl Fn(u64) -> bool,
    ) -> (
        Result<(Vec<u64>, bool), nanobpmn_read_model::query::ReadModelError>,
        usize,
    ) {
        let mut read = 0usize;
        let kinds = nanobpmn_read_model::OpenWaitKinds {
            timer: true,
            ..Default::default()
        };
        let page = keyset_wait_page(
            None,
            limit,
            budget,
            |after, chunk, max_read| {
                let (rows, n) =
                    store.open_waits_page_counted(&nanobpmn_read_model::OpenWaitQuery {
                        instances: None,
                        kinds,
                        after,
                        limit: chunk,
                        max_read,
                    })?;
                read += n;
                Ok(rows)
            },
            |_| true,
            |row| Some(row.order_key().0).filter(|k| accept(*k)),
        );
        (page, read)
    }

    /// The residual-filter keyset loop spends a cumulative row budget
    /// (#3835): a filter that rejects every row fails with
    /// `RowBudgetExceeded` after reading at most the budget, instead of
    /// walking every open wait state; within the budget it pages normally.
    #[test]
    fn the_residual_keyset_loop_is_row_budgeted() {
        use nanobpmn_read_model::query::ReadModelError;
        let store = timers(300);
        let (page, read) = page_of(&store, 2, 50, |_| false);
        assert!(
            matches!(page, Err(ReadModelError::RowBudgetExceeded { budget: 50 })),
            "{page:?}"
        );
        assert!(read <= 50, "read {read}");
        // A sparse match inside the budget is found, with its look-ahead.
        let (page, read) = page_of(&store, 2, 1_000, |k| k % 40 == 0);
        assert_eq!(page.unwrap(), (vec![40, 80], true));
        assert!(read <= 1_000, "read {read}");
        // Exhausting the sources within the budget is not an error.
        let (page, _) = page_of(&store, 2, 1_000, |_| false);
        assert_eq!(page.unwrap(), (vec![], false));
        // An unfiltered page needs one chunk, whatever the budget left.
        let (page, read) = page_of(&store, 3, 4, |_| true);
        assert_eq!(page.unwrap(), (vec![1, 2, 3], true));
        assert_eq!(read, 4);
    }

    /// #4136: rows a restricted caller may not read are passed over without
    /// spending the budget; the ones it may read still do.
    #[test]
    fn only_charged_rows_spend_the_keyset_budget() {
        use nanobpmn_read_model::query::ReadModelError;
        let store = timers(300);
        let page = |readable: fn(u64) -> bool, matches: fn(u64) -> bool| {
            keyset_wait_page(
                None,
                2,
                50,
                |after, chunk, _| {
                    let (rows, _) =
                        store.open_waits_page_counted(&nanobpmn_read_model::OpenWaitQuery {
                            instances: None,
                            kinds: nanobpmn_read_model::OpenWaitKinds {
                                timer: true,
                                ..Default::default()
                            },
                            after,
                            limit: chunk,
                            max_read: usize::MAX,
                        })?;
                    Ok(rows)
                },
                |row| readable(row.order_key().0),
                |row| Some(row.order_key().0).filter(|k| readable(*k) && matches(*k)),
            )
        };
        assert_eq!(page(|k| k > 290, |_| true).unwrap(), (vec![291, 292], true));
        assert_eq!(page(|k| k > 290, |_| false).unwrap(), (vec![], false));
        assert!(matches!(
            page(|k| k > 200, |_| false),
            Err(ReadModelError::RowBudgetExceeded { budget: 50 })
        ));
    }

    /// A page fanned out over several sources is charged on the merged rows
    /// it walks, not on the rows each source reads before the merge (#3835
    /// review): with as many TIMER as SIGNAL waits, a budget-sized
    /// unfiltered page is still served, with its look-ahead row, and the raw
    /// read stays within the budget times the fan-out.
    #[test]
    fn a_mixed_source_budget_sized_page_is_served() {
        let store = nanobpmn_read_model::ReadStore::open(None).expect("store");
        store
            .with_read_conn(|c| {
                for k in 1..=120i64 {
                    let kind = if k % 2 == 0 { "TIMER" } else { "SIGNAL" };
                    c.execute(
                        "INSERT INTO event_waits (wait_key, wait_type, instance_key, \
                         element_instance_key, element_id, detail) \
                         VALUES (?1, ?2, 1, ?1, 'e', 'd')",
                        rusqlite::params![k, kind],
                    )?;
                }
                Ok(())
            })
            .expect("insert");
        let kinds = nanobpmn_read_model::OpenWaitKinds {
            timer: true,
            signal: true,
            ..Default::default()
        };
        let mut read = 0usize;
        let page = keyset_wait_page(
            None,
            50,
            50,
            |after, chunk, left| {
                let mut q = nanobpmn_read_model::OpenWaitQuery {
                    instances: None,
                    kinds,
                    after,
                    limit: chunk,
                    max_read: usize::MAX,
                };
                q.max_read = left.saturating_mul(q.fan_out());
                let (rows, n) = store.open_waits_page_counted(&q)?;
                read += n;
                Ok(rows)
            },
            |_| true,
            |row| Some(row.order_key().0),
        );
        assert_eq!(page.unwrap(), ((1..=50).collect::<Vec<u64>>(), true));
        assert!(read <= 2 * 51, "read {read}");
    }

    /// A page as large as the budget still gets its look-ahead row (#3835
    /// review): the budget always covers the page plus one, so the largest
    /// accepted unfiltered page is never rejected.
    #[test]
    fn a_budget_sized_page_keeps_its_look_ahead() {
        let store = timers(300);
        let (page, read) = page_of(&store, 50, 50, |_| true);
        assert_eq!(page.unwrap(), ((1..=50).collect::<Vec<_>>(), true));
        assert_eq!(read, 51);
        let (page, _) = page_of(&store, 300, 300, |_| true);
        assert_eq!(page.unwrap(), ((1..=300).collect::<Vec<_>>(), false));
    }
}

#[cfg(test)]
pub(in crate::search) mod agent_layer_tests {
    //! The query-layer agent-instance search (#3641, #3398) against the
    //! in-memory pipeline it replaces: identical totals, cursors, rows and
    //! row order for every pushed operator, sort, direction and page walk.

    use std::sync::Arc;

    use nanobpmn_read_model::ReadStore;
    use serde_json::json;

    use super::{agent_layer_page, agent_layer_plan};
    use crate::readstore::ReadModel;
    use crate::*;

    const STATUSES: &[&str] = &[
        "IDLE",
        "THINKING",
        "COMPLETED",
        "TOOL_DISCOVERY",
        "TOOL_CALLING",
    ];

    fn shard(range: std::ops::Range<i64>) -> Arc<ReadStore> {
        let store = ReadStore::open(None).expect("store");
        store
            .with_read_conn(|c| {
                for i in range {
                    c.execute(
                        "INSERT INTO agent_instances (agent_instance_key, agent_definition_key, \
                         element_instance_key, element_id, process_instance_key, \
                         root_process_instance_key, process_definition_key, \
                         process_definition_id, tenant_id, status, agent_type, system_prompt, \
                         creation_date_ms, last_updated_date_ms, completion_date_ms, \
                         element_instance_keys_json) \
                         VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?, ?, 'llm', 'p', ?, ?, ?, ?)",
                        nanobpmn_read_model::query::rusqlite::params![
                            1000 + i * 7,
                            i % 3,
                            ["agent", "triage", "review"][(i % 3) as usize],
                            10 + i % 5,
                            10 + i % 2,
                            20 + i % 4,
                            ["a", "b"][(i % 2) as usize],
                            ["t1", "t2", "t3"][(i % 3) as usize],
                            STATUSES[(i % 5) as usize],
                            (i * 7) % 11,
                            (i * 5) % 13,
                            // Every third agent is still running.
                            (i % 3 != 0).then_some((i * 3) % 17),
                            serde_json::to_string(&element_keys(i)).expect("json")
                        ],
                    )?;
                    // The projector writes the association next to the row
                    // (#4422); this fixture inserts rows directly.
                    nanobpmn_read_model::query::resources::agent_wait::replace_element_keys(
                        c,
                        1000 + i * 7,
                        &element_keys(i),
                    )?;
                }
                Ok(())
            })
            .expect("insert");
        Arc::new(store)
    }

    /// Agent `i`'s associated element instances: its own (`5000 + i`), one
    /// shared by every third agent (`500 + i % 3`, a re-entry through a
    /// non-owning element instance) and, for even agents, `700`.
    fn element_keys(i: i64) -> Vec<i64> {
        let mut keys = vec![5000 + i, 500 + i % 3];
        if i % 2 == 0 {
            keys.push(700);
        }
        keys
    }

    fn model() -> ReadModel {
        ReadModel::from_shards(vec![(1, shard(0..23)), (2, shard(23..41))])
    }

    fn filters() -> Vec<serde_json::Value> {
        vec![
            json!(null),
            json!({"agentInstanceKey": "1007"}),
            json!({"agentInstanceKey": {"$eq": "1014"}}),
            json!({"agentInstanceKey": {"$in": ["1000", "1021", "9"]}}),
            json!({"agentDefinitionKey": "1"}),
            json!({"agentDefinitionKey": {"$in": ["0", "2"]}}),
            json!({"processInstanceKey": {"$eq": "12"}}),
            json!({"processInstanceKey": {"$in": ["11", "14", "99"]}}),
            json!({"rootProcessInstanceKey": "11"}),
            json!({"processDefinitionKey": {"$in": ["21", "23"]}}),
            json!({"status": "IDLE"}),
            json!({"status": {"$in": ["TOOL_DISCOVERY", "THINKING"]}}),
            json!({"status": {"$eq": "COMPLETED"}}),
            json!({"tenantId": "t2"}),
            json!({"tenantId": {"$in": ["t1", "t3"]}}),
            json!({"status": "IDLE", "tenantId": {"$eq": "t1"}}),
            json!({"processInstanceKey": "99"}),
            // #4422: the element id and the element-instance association.
            json!({"elementId": "triage"}),
            json!({"elementId": {"$in": ["agent", "review"]}}),
            json!({"elementId": {"$eq": "none"}}),
            json!({"elementInstanceKeys": ["5007"]}),
            json!({"elementInstanceKeys": [{"$eq": "501"}]}),
            json!({"elementInstanceKeys": [{"$in": ["500", "5003", "9"]}]}),
            json!({"elementInstanceKeys": ["501", "700"]}),
            json!({"elementInstanceKeys": ["501", "5004"]}),
            json!({"elementInstanceKeys": ["9"]}),
            json!({"elementInstanceKeys": []}),
            json!({"elementInstanceKeys": ["700"], "agentInstanceKey": {"$in": ["1000", "1007", "1014"]}}),
            json!({"elementInstanceKeys": ["500"], "status": "IDLE", "elementId": "agent"}),
        ]
        .into_iter()
        .chain(date_filters())
        .collect()
    }

    /// The date filters (#4476): every pushed form on every date field,
    /// all-rows and no-rows bounds included, and combined with others.
    fn date_filters() -> Vec<serde_json::Value> {
        let at = |ms: i64| {
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
                .expect("timestamp")
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        };
        let mut out = Vec::new();
        for field in ["creationDate", "lastUpdatedDate", "completionDate"] {
            for value in [
                json!(at(6)),
                json!({"$eq": at(3)}),
                json!({"$in": [at(2), at(9), at(99)]}),
                json!({"$in": []}),
                json!({"$exists": true}),
                json!({"$exists": false}),
                json!({"$exists": false, "$gt": at(1)}),
                json!({"$gte": at(3), "$lt": at(9)}),
                json!({"$gt": at(8), "$lte": at(4)}),
                json!({}),
            ] {
                out.push(json!({ field: value }));
            }
            for op in ["$gt", "$gte", "$lt", "$lte"] {
                for ms in [-1, 0, 5, 99] {
                    out.push(json!({ field: {op: at(ms)} }));
                }
            }
        }
        out.push(json!({"status": "IDLE", "creationDate": {"$gte": at(4)}}));
        out.push(json!({"creationDate": {"$gt": at(1)}, "completionDate": {"$lt": at(12)}}));
        out.push(json!({"elementInstanceKeys": ["700"], "lastUpdatedDate": {"$lt": at(7)}}));
        out
    }

    /// Declares every sort once: each entry is a value of [`sorts`] and its own
    /// page-walk test, so the walk is spread over processes (#5144) and no sort
    /// can be listed without being walked.
    macro_rules! walked_sorts {
        ($($name:ident: $sort:expr,)+) => {
            fn sorts() -> Vec<serde_json::Value> {
                vec![$($sort),+]
            }

            mod layer_matches_the_in_memory_pipeline {
                use super::*;

                $(
                    #[test]
                    fn $name() {
                        assert_walks_match(&$sort);
                    }
                )+
            }
        };
    }

    walked_sorts! {
        unsorted: json!(null),
        by_key_asc: json!([{"field": "agentInstanceKey", "order": "ASC"}]),
        by_key_desc: json!([{"field": "agentInstanceKey", "order": "DESC"}]),
        by_creation_date_asc: json!([{"field": "creationDate", "order": "ASC"}]),
        by_creation_date_desc: json!([{"field": "creationDate", "order": "DESC"}]),
        by_last_updated_date_asc: json!([{"field": "lastUpdatedDate", "order": "ASC"}]),
        by_last_updated_date_desc: json!([{"field": "lastUpdatedDate", "order": "DESC"}]),
    }

    fn query(
        filter: &serde_json::Value,
        sort: &serde_json::Value,
        page: serde_json::Value,
    ) -> models::AgentInstanceSearchQuery {
        let mut q = serde_json::Map::new();
        if !filter.is_null() {
            q.insert("filter".into(), filter.clone());
        }
        if !sort.is_null() {
            q.insert("sort".into(), sort.clone());
        }
        q.insert("page".into(), page);
        serde_json::from_value(serde_json::Value::Object(q)).expect("query")
    }

    type Outcome = (i64, Option<String>, Option<String>, Vec<u64>);

    fn outcome(response: models::SearchQueryPageResponse, keys: Vec<u64>) -> Outcome {
        let cursor = |c: types::Nullable<String>| match c {
            types::Nullable::Present(s) => Some(s),
            types::Nullable::Null => None,
        };
        (
            response.total_items,
            cursor(response.start_cursor),
            cursor(response.end_cursor),
            keys,
        )
    }

    /// The in-memory pipeline's candidate rows for `q`. They depend only on
    /// its filter, not on the sort or the page, and the store never changes, so
    /// a walk reads them once instead of once per page (#5144).
    fn candidates(
        store: &ReadModel,
        q: &models::AgentInstanceSearchQuery,
    ) -> Vec<crate::readstore::AgentInstanceRow> {
        let pushdown = q
            .filter
            .as_ref()
            .map(nanobpmn_search::pushdown::agent_instance_pushdown)
            .unwrap_or_default();
        store
            .with_agent_search_snapshot(|snap| snap.summaries(&pushdown))
            .expect("candidates")
    }

    /// The in-memory pipeline's page of `q` over its [`candidates`].
    fn reference(
        candidates: &[crate::readstore::AgentInstanceRow],
        q: &models::AgentInstanceSearchQuery,
    ) -> Outcome {
        match nanobpmn_search::agent::agent_instance_page(Some(q), candidates) {
            Ok((response, keys)) => outcome(response, keys),
            Err(_) => panic!("reference page failed for {q:?}"),
        }
    }

    fn layer_outcome(page: nanobpmn_search::agent::AgentInstanceSearchPage) -> Outcome {
        let keys = page.rows.iter().map(|r| r.agent_instance_key).collect();
        outcome(page.response, keys)
    }

    fn layer(store: &ReadModel, q: &models::AgentInstanceSearchQuery) -> Outcome {
        let plan = agent_layer_plan(Some(q)).expect("layer-eligible query");
        match store.with_agent_search_snapshot(|snap| Ok(agent_layer_page(snap, &plan))) {
            Ok(Ok((page, stats))) => {
                // The layer reports its statistics for the route metrics.
                assert_eq!(stats.rows_returned, page.rows.len() as u64);
                assert!(stats.statements > 0, "no statement counted for {q:?}");
                assert!(stats.rows_scanned >= stats.rows_returned);
                layer_outcome(page)
            }
            _ => panic!("layer page failed for {q:?}"),
        }
    }

    /// Walks every filter and page size in `sort` order: forward to the end,
    /// then back from the last page.
    fn assert_walks_match(sort: &serde_json::Value) {
        let store = model();
        for filter in filters() {
            let candidates = candidates(&store, &query(&filter, sort, json!({"limit": 1})));
            for limit in [1u16, 3, 100] {
                let mut page = json!({"limit": limit});
                let mut last_start = None;
                for _ in 0..50 {
                    let q = query(&filter, sort, page.clone());
                    let want = reference(&candidates, &q);
                    assert_eq!(layer(&store, &q), want, "{q:?}");
                    if want.3.is_empty() {
                        break;
                    }
                    last_start = want.1.clone();
                    page = json!({"limit": limit, "after": want.2});
                }
                let mut before = last_start;
                for _ in 0..50 {
                    let Some(b) = before else { break };
                    let q = query(&filter, sort, json!({"limit": limit, "before": b}));
                    let want = reference(&candidates, &q);
                    assert_eq!(layer(&store, &q), want, "{q:?}");
                    before = want.1;
                }
            }
        }
    }

    /// ADR 0075, Q4: the total over split shards has one allowance of its own,
    /// and is a lower bound when that runs out. One store counts on.
    #[test]
    fn the_total_of_split_shards_is_a_bound_when_its_allowance_runs_out() {
        use nanobpmn_engine_core::{Event, compose_key};
        use nanobpmn_read_model::query::Allowance;
        const PER_SHARD: u64 = 4;
        const PAGING: usize = 1_000;
        let dir =
            std::env::temp_dir().join(format!("nano-4594-agent-total-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let shards = (1..=2_u64).map(|pid| {
            let store = split_store(&dir, pid);
            let events: Vec<Event> = (1..=PER_SHARD)
                .flat_map(|k| split_agent(compose_key(pid, k), compose_key(pid, 100 + k)))
                .collect();
            store
                .export(&events.iter().collect::<Vec<_>>())
                .expect("export");
            while store.move_completed().expect("move").moved > 0 {}
            (pid, Arc::new(store))
        });
        let split = ReadModel::from_shards(shards.collect());
        let filter = json!({"status": "COMPLETED"});
        let q = query(&filter, &json!(null), json!({"limit": 1}));
        let plan = agent_layer_plan(Some(&q)).expect("layer-eligible query");
        let total = |store: &ReadModel, rows| {
            let read = store.with_agent_search_snapshot(|snap| {
                let counting = Allowance::for_rows(rows);
                Ok(super::agent_layer_page_within(
                    snap,
                    &plan,
                    Allowance::for_rows(PAGING),
                    counting,
                ))
            });
            let Ok(Ok((page, _))) = read else {
                panic!("layer page failed with {rows} rows");
            };
            assert_eq!(page.rows.len(), 1);
            let r = page.response;
            (r.total_items, r.has_more_total_items)
        };
        assert_eq!(total(&split, 100), (8, false));
        // The first shard leaves two rows to the second.
        assert_eq!(total(&split, 6), (6, true));
        // Never below what the page shows.
        assert_eq!(total(&split, 0), (2, true));

        let one = model();
        let exact = total(&one, 100);
        assert!(exact.0 > 1 && !exact.1);
        assert_eq!(total(&one, 0), exact);
        drop(split);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An empty split store of partition `pid` in `dir`, ready to serve.
    pub(in crate::search) fn split_store(dir: &std::path::Path, pid: u64) -> readstore::ReadStore {
        use nano_server_storage::split_history::{LogRange, SplitConfig};
        let store = readstore::ReadStore::open_split(
            &dir.join(format!("{pid}.db")),
            SplitConfig {
                partition: pid,
                batch_units: 1,
                segment_instances: 1,
                ..SplitConfig::default()
            },
            LogRange { floor: 0, end: 0 },
            0,
            Box::new(|| Some(u64::MAX)),
        )
        .expect("split store");
        if store.split_rebuilding().expect("state") {
            store.finish_split_rebuild().expect("rebuild");
        }
        store
    }

    /// ADR 0075, Q4: over split stores a page that outgrows its allowance is
    /// refused: the in-memory pipeline would read what the allowance refused.
    /// One store's page has no such allowance, and falls back (#4476).
    #[test]
    fn a_page_over_its_allowance_is_refused_over_split_stores_only() {
        use nanobpmn_engine_core::{Event, compose_key};
        use nanobpmn_read_model::query::Allowance;
        let dir =
            std::env::temp_dir().join(format!("nano-4594-agent-budget-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let store = split_store(&dir, 1);
        let events: Vec<Event> = (1..=8)
            .flat_map(|k| split_agent(compose_key(1, k), compose_key(1, 100 + k)))
            .collect();
        store
            .export(&events.iter().collect::<Vec<_>>())
            .expect("export");
        while store.move_completed().expect("move").moved > 0 {}
        let split = ReadModel::from_shards(vec![(1, Arc::new(store))]);
        let q = query(
            &json!({"creationDate": {"$gte": "1970-01-01T00:00:00.001Z"}}),
            &json!([{"field": "lastUpdatedDate", "order": "ASC"}]),
            json!({"limit": 5}),
        );
        let plan = agent_layer_plan(Some(&q)).expect("layer-eligible query");
        let page = |rows| {
            split
                .with_agent_search_snapshot(|snap| {
                    let paging = Allowance::for_rows(rows);
                    let counting = Allowance::for_rows(1_000);
                    Ok(super::agent_layer_page_within(
                        snap, &plan, paging, counting,
                    ))
                })
                .expect("snapshot")
        };
        let enough = page(1_000).map(|(p, _)| p.rows.len());
        let over = page(1).map(|(p, _)| p.rows.len());
        assert!(split.is_split());
        drop(split);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(matches!(enough, Ok(5)), "{enough:?}");
        let Err(e @ super::AgentLayerError::OverBudget(1)) = over else {
            panic!("a page over its allowance must fail: {over:?}");
        };
        assert!(!e.falls_back(true));
        assert!(e.falls_back(false));
        assert!(super::AgentLayerError::TooBroad.falls_back(true));
    }

    /// A completed instance with a completed agent.
    fn split_agent(instance: u64, agent: u64) -> [nanobpmn_engine_core::Event; 3] {
        use nanobpmn_engine_core::{
            AgentDefinition, AgentInstance, AgentInstanceLimits, AgentInstanceMetrics,
            AgentInstanceStatus, AgentType, Event,
        };
        [
            Event::ProcessInstanceCreated {
                instance_key: instance,
                process_id: "p".to_string(),
                variables: Default::default(),
                created_at: 5,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: 42,
                version: 1,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            },
            Event::AgentInstanceCreated {
                instance_key: instance,
                agent_instance: AgentInstance {
                    agent_instance_key: agent,
                    agent_definition_key: 7,
                    element_instance_key: agent + 1_000,
                    element_instance_keys: vec![agent + 1_000],
                    element_id: "a".into(),
                    process_instance_key: instance,
                    root_process_instance_key: instance,
                    bpmn_process_id: "p".to_string(),
                    process_definition_key: 42,
                    process_definition_version: 1,
                    process_definition_version_tag: None,
                    tenant_id: "<default>".to_string(),
                    agent_type: AgentType::AiAgentTask,
                    status: AgentInstanceStatus::Completed,
                    definition: AgentDefinition {
                        model: None,
                        provider: None,
                        system_prompt: None,
                    },
                    limits: AgentInstanceLimits::default(),
                    metrics: AgentInstanceMetrics::default(),
                    tools: Vec::new(),
                    job_key: 0,
                    job_lease: String::new(),
                    created_at: 1,
                    last_updated_at: 1,
                    completed_at: 2,
                },
            },
            Event::ProcessInstanceCompleted {
                instance_key: instance,
            },
        ]
    }

    /// A cursor naming a row that does not exist, or one the filter
    /// excludes, is a 400 on both paths, for every sort and direction.
    #[test]
    fn unplaceable_cursors_are_rejected_like_the_in_memory_pipeline() {
        let store = model();
        let encode = |k: u64| nanobpmn_search::query::encode_cursor(k);
        // 1007 exists but is IDLE-excluded by `status: COMPLETED`; 999 never existed.
        for (filter, key) in [
            (json!(null), 999u64),
            (json!({"status": "COMPLETED"}), 999),
            (json!({"status": "COMPLETED"}), 1007),
            (json!({"tenantId": {"$in": ["t1", "t3"]}}), 1007),
        ] {
            for sort in sorts() {
                for dir in ["after", "before"] {
                    let q = query(&filter, &sort, json!({"limit": 3, dir: encode(key)}));
                    let want = store
                        .with_agent_search_snapshot(|snap| {
                            Ok(nanobpmn_search::agent::search_agent_instance_page(
                                Some(&q),
                                |p| snap.summaries(p),
                                |k| snap.by_keys(k),
                            ))
                        })
                        .expect("snapshot");
                    assert!(
                        matches!(want, Err(nanobpmn_search::SearchError::InvalidCursor(_))),
                        "reference accepts {q:?}"
                    );
                    let plan = agent_layer_plan(Some(&q)).expect("layer-eligible query");
                    let got = store
                        .with_agent_search_snapshot(|snap| Ok(agent_layer_page(snap, &plan)))
                        .expect("snapshot");
                    assert!(
                        matches!(got, Err(super::AgentLayerError::InvalidCursor(_))),
                        "layer accepts {q:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn unexpressible_requests_stay_on_the_in_memory_pipeline() {
        for q in [
            json!({"filter": {"elementId": {"$neq": "agent"}}}),
            json!({"filter": {"elementInstanceKeys": [{"$neq": "501"}]}}),
            json!({"filter": {"elementInstanceKeys": ["0501"]}}),
            json!({"filter": {"creationDate": {"$neq": "2026-01-01T00:00:00Z"}}}),
            json!({"filter": {"completionDate": {"$neq": "2026-01-01T00:00:00Z"}}}),
            json!({"filter": {"agentInstanceKey": {"$neq": "1"}}}),
            json!({"filter": {"agentInstanceKey": "007"}}),
            json!({"filter": {"status": "INITIALIZING"}}),
            json!({"sort": [{"field": "status"}]}),
            json!({"sort": [{"field": "creationDate"}, {"field": "agentInstanceKey"}]}),
            json!({"page": {"from": 2, "limit": 3}}),
            json!({"page": {"limit": 0}}),
        ] {
            let q: models::AgentInstanceSearchQuery = serde_json::from_value(q).expect("query");
            assert!(agent_layer_plan(Some(&q)).is_none(), "{q:?}");
        }
    }

    /// Every pushed `$in` value is one SQLite bind parameter, so a plan whose
    /// predicates together exceed `PUSHDOWN_MAX_IN` values must fall back to
    /// the in-memory pipeline rather than fail at the bind-variable limit —
    /// for one oversized field and for several fields that only together
    /// exceed the budget.
    #[test]
    fn oversized_in_sets_stay_on_the_in_memory_pipeline() {
        let max = nanobpmn_read_model::PUSHDOWN_MAX_IN;
        let keys = |n: usize| -> Vec<String> { (1..=n).map(|i| i.to_string()).collect() };
        let at_budget: models::AgentInstanceSearchQuery =
            serde_json::from_value(json!({"filter": {"agentInstanceKey": {"$in": keys(max)}}}))
                .expect("query");
        assert!(agent_layer_plan(Some(&at_budget)).is_some());
        for q in [
            json!({"filter": {"agentInstanceKey": {"$in": keys(max + 1)}}}),
            json!({"filter": {"tenantId": {"$in": keys(max + 1)}}}),
            json!({"filter": {
                "agentInstanceKey": {"$in": keys(max / 2 + 1)},
                "processInstanceKey": {"$in": keys(max / 2 + 1)},
            }}),
        ] {
            let q: models::AgentInstanceSearchQuery = serde_json::from_value(q).expect("query");
            assert!(agent_layer_plan(Some(&q)).is_none());
        }
    }

    /// #4422: an `elementInstanceKeys` lookup on a large table reads the
    /// association and the page, never the table: one agent found through a
    /// non-owning element instance reads a handful of rows, equal to the
    /// in-memory pipeline's answer.
    #[test]
    fn element_instance_key_lookup_reads_o_matches_rows() {
        let store = ReadModel::from_shards(vec![(1, shard(0..3_000)), (2, shard(3_000..6_000))]);
        let q = query(
            &json!({"elementInstanceKeys": ["9123"]}),
            &json!(null),
            json!({"limit": 50}),
        );
        let plan = agent_layer_plan(Some(&q)).expect("layer-eligible query");
        let (page, stats) =
            match store.with_agent_search_snapshot(|snap| Ok(agent_layer_page(snap, &plan))) {
                Ok(Ok(out)) => out,
                _ => panic!("layer page failed"),
            };
        assert_eq!(stats.rows_returned, 1);
        assert!(stats.rows_scanned <= 4, "{stats:?}");
        let want = reference(&candidates(&store, &q), &q);
        assert_eq!(layer_outcome(page), want);
        assert_eq!(want.3, vec![1000 + 4123 * 7]);
    }

    /// #4422: a fallback's slow-query line names the filter and sort fields,
    /// never their values.
    #[test]
    fn fallback_shape_names_fields_not_values() {
        let q = query(
            &json!({"elementInstanceKeys": [{"$neq": "987654321"}], "tenantId": "secret-tenant"}),
            &json!([{"field": "creationDate", "order": "DESC"}]),
            json!({"limit": 5}),
        );
        let shape = super::agent_fallback_shape(Some(&q));
        assert!(shape.contains("elementInstanceKeys"), "{shape}");
        assert!(shape.contains("tenantId"), "{shape}");
        assert!(shape.contains("sort=[creationDate]"), "{shape}");
        assert!(
            !shape.contains("987654321") && !shape.contains("secret-tenant"),
            "{shape}"
        );
        let stats = nanobpmn_read_model::query::QueryStats {
            plan: vec![shape],
            ..Default::default()
        };
        let t = std::time::Duration::from_millis(1);
        let line = crate::search::slow_query_warning(
            "searchAgentInstances",
            &stats,
            std::time::Duration::ZERO,
            None,
            t,
            t,
        )
        .expect("line");
        assert!(line.contains("plan=in-memory fallback filter=["), "{line}");
        assert_eq!(
            super::agent_fallback_shape(None),
            "in-memory fallback filter=[] sort=[]"
        );
    }

    /// #4422: a key associated with more agents than one search binds is
    /// answered by the in-memory pipeline, never failed.
    #[test]
    fn too_broad_element_instance_keys_fall_back() {
        let n = nanobpmn_read_model::PUSHDOWN_MAX_IN as i64 + 1;
        let store = ReadModel::from_shards(vec![(1, shard(0..2 * n))]);
        let q = query(
            &json!({"elementInstanceKeys": ["700"]}),
            &json!(null),
            json!({"limit": 5}),
        );
        let plan = agent_layer_plan(Some(&q)).expect("layer-eligible query");
        let got = store
            .with_agent_search_snapshot(|snap| Ok(agent_layer_page(snap, &plan)))
            .expect("snapshot");
        assert!(matches!(got, Err(super::AgentLayerError::TooBroad)));
    }

    /// #4476: a date range that must sort more agents than the step budget
    /// pays for is answered by the in-memory pipeline, never failed.
    #[tokio::test]
    async fn a_wide_date_range_sorted_by_another_field_falls_back() {
        use crate::apis::agent_instance::SearchAgentInstancesResponse as Resp;
        let server = ServerImpl {
            store: Arc::new(ReadModel::from_shards(vec![(1, shard(0..20_000))])),
            ..Default::default()
        };
        for (field, sort) in [
            ("creationDate", "lastUpdatedDate"),
            ("lastUpdatedDate", "creationDate"),
            ("completionDate", "creationDate"),
        ] {
            let q = query(
                &json!({field: {"$gt": "1970-01-01T00:00:00.001Z"}}),
                &json!([{"field": sort, "order": "ASC"}]),
                json!({"limit": 50}),
            );
            let plan = agent_layer_plan(Some(&q)).expect("layer-eligible query");
            let got = server
                .store
                .with_agent_search_snapshot(|snap| Ok(agent_layer_page(snap, &plan)))
                .expect("snapshot");
            assert!(
                matches!(got, Err(super::AgentLayerError::OverBudget(_))),
                "{field} sorted by {sort} must exceed the layer's budget"
            );
            let Ok(Resp::Status200_TheAgentInstanceSearchResult(page)) =
                server.search_agent_instances_impl(&Some(q)).await
            else {
                panic!("{field} sorted by {sort} must be answered");
            };
            assert_eq!(page.items.len(), 50, "{field} sorted by {sort}");
        }
    }
}
