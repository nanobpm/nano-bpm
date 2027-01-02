//! The two-phase read API: narrow, then fetch.
//!
//! Phase 1 selects only `(key, sort)` through the compiled query, in keyset
//! chunks, evaluating residual predicates in memory until a page of `n + 1`
//! matches is found or the explicit [`RowBudget`] is spent. Phase 2 hands only
//! the page's keys to the caller's `fetch`, so wide columns are read for the
//! returned page and nothing else.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ops::ControlFlow;

use rusqlite::{Connection, Statement, StatementStatus};

use super::ReadModelError;
use super::compiler::{
    CompiledQuery, Cursor, PageDirection, Predicate, QuerySpec, Sort, WhereClauses, compile,
    compile_driven, drive, matching_rows_sql, order_criteria, predicate_clauses, resolved_order,
    row_order_resolved, within_variable_limit,
};
use super::field::{ResourceDecl, Value};
use super::negation::{self, Driver, Floors, Purpose, SPARSE_ROWS};
use super::step_budget::{is_interrupt, steps_for_rows, with_step_budget};
use crate::store::history::sources;

/// Candidate rows read per phase-1 chunk when residual predicates must be
/// evaluated in memory.
pub const RESIDUAL_CHUNK: usize = 256;

/// The maximum number of candidate rows phase 1 may scan. Exceeding it is an
/// error ([`ReadModelError::RowBudgetExceeded`]), never a silent full scan.
/// It also bounds the rows SQLite *examines* behind the SQL filter: phase 1
/// may spend at most [`steps_for_rows`](super::step_budget::steps_for_rows)
/// VM instructions for it, and running out is the same error (#4111).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowBudget(pub usize);

/// Per-query options.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadOptions {
    pub budget: RowBudget,
    /// Record `EXPLAIN QUERY PLAN` of the phase-1 query in [`QueryStats::plan`].
    pub explain: bool,
    /// What a read of several files may spend, in place of `budget` (ADR 0075,
    /// Q4). `None`: what `budget` allows. A read of one table ignores it.
    pub split: Option<Allowance>,
}

impl ReadOptions {
    /// Leaves the next read of the request what this one, which cost `cost`,
    /// did not spend. Changes nothing for reads of one table.
    pub fn charge(&mut self, cost: &QueryStats) {
        let mut left = Allowance::of(*self);
        left.charge(cost);
        self.split = Some(left);
    }
}

/// What is left for one request of the rows and the SQLite VM instructions it
/// may read from the files of split stores, over every shard, table and page.
/// All of its work is charged, so no part gets a fresh allowance. Choosing how
/// to read has steps of its own: a read that ends up with the ordinary plan
/// runs it with every step it would have had without the choice (#5072). Only
/// once those are spent does the probe of a negation take steps of the read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allowance {
    /// What the request had at first, as the error names it.
    budget: usize,
    rows: usize,
    steps: u64,
    /// Whether reads of a store that is not split are paid from it too.
    every_store: bool,
    /// For trials and probes, over every store: as much as `steps` at first,
    /// which many segments cannot multiply. Without it the ordinary plan runs.
    planning: u64,
}

impl Allowance {
    pub fn for_rows(rows: usize) -> Self {
        Self {
            budget: rows,
            rows,
            ..Self::for_steps(steps_for_rows(u64::try_from(rows).unwrap_or(u64::MAX)))
        }
    }

    /// The same allowance, from which reads of a store that is not split are
    /// paid as well: for a request that has no other bound on its work there.
    #[must_use]
    pub fn over_every_store(mut self) -> Self {
        self.every_store = true;
        self
    }

    /// Runs a `read` of a store that is not split, paid only by an allowance
    /// [`Self::over_every_store`].
    pub(crate) fn pay_unsplit<T>(
        &mut self,
        read: impl FnOnce(&mut QueryStats) -> Result<T, ReadModelError>,
    ) -> Result<T, ReadModelError> {
        if self.every_store {
            self.pay(read)
        } else {
            read(&mut QueryStats::default())
        }
    }

    /// `steps` instructions for any number of rows.
    pub(crate) fn for_steps(steps: u64) -> Self {
        Self {
            budget: usize::MAX,
            rows: usize::MAX,
            steps,
            planning: steps,
            every_store: false,
        }
    }

    /// For a read whose `budget` is the size of its page, which one table
    /// never exceeds: every file can have a page of candidates. At least `rows`.
    pub fn for_files(rows: usize) -> Self {
        Self::for_rows(rows.max(100_000))
    }

    /// The allowance a request with `opts` starts with.
    pub fn of(opts: ReadOptions) -> Self {
        opts.split.unwrap_or_else(|| Self::for_rows(opts.budget.0))
    }

    /// Takes off what a read cost.
    pub fn charge(&mut self, cost: &QueryStats) {
        let rows = usize::try_from(cost.rows_scanned).unwrap_or(usize::MAX);
        self.rows = self.rows.saturating_sub(rows);
        self.steps = self.steps.saturating_sub(cost.executed_steps());
        self.planning = self.planning.saturating_sub(cost.planning_steps);
    }

    /// The steps the ordinary plan may take for `rows` rows on trial, or `None`
    /// when too little is left to choose another one after it, by a probe for up
    /// to `bound` matches.
    fn trial_steps(&self, rows: usize, bound: u64) -> Option<u64> {
        negation::can_probe(self.planning)
            .then(|| negation::trial_steps(rows, bound, self.planning).min(self.steps))
    }

    /// The steps of the first trial, which runs before anything is probed
    /// (#5173), or `None` when too little is left for one.
    fn first_trial(&self) -> Option<u64> {
        negation::first_trial(self.planning).filter(|t| *t <= self.steps)
    }

    /// [`negation::choose`] for a read on what is left, and what it cost, which
    /// is charged here: to the planning steps, and past those to the read, so
    /// that many stores cannot probe for free.
    pub(crate) fn choose(
        &mut self,
        conn: &Connection,
        candidates: &mut Vec<Driver>,
        floors: Floors,
    ) -> Result<(Option<Driver>, QueryStats), ReadModelError> {
        let (driver, steps) =
            negation::choose(conn, candidates, floors, self.steps, self.planning)?;
        let cost = QueryStats {
            vm_steps: steps,
            planning_steps: steps.min(self.planning),
            ..QueryStats::default()
        };
        self.charge(&cost);
        Ok((driver, cost))
    }

    /// The rows that are left.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// The SQLite VM instructions that are left.
    pub(crate) fn steps(&self) -> u64 {
        self.steps
    }

    /// Whether a read ran out of it.
    pub fn is_spent(&self) -> bool {
        self.steps == 0
    }

    /// Runs one store's `read`, which says what it cost, on what is left.
    /// Running out is [`ReadModelError::RowBudgetExceeded`], and from then on
    /// nothing is left.
    pub(crate) fn pay<T>(
        &mut self,
        read: impl FnOnce(&mut QueryStats) -> Result<T, ReadModelError>,
    ) -> Result<T, ReadModelError> {
        let overrun = ReadModelError::RowBudgetExceeded {
            budget: self.budget,
        };
        if self.is_spent() {
            return Err(overrun);
        }
        let mut cost = QueryStats::default();
        let (result, spent) = with_step_budget(self.steps, || read(&mut cost));
        // The progress handler does not see a statement too short for it.
        cost.vm_steps = cost.vm_steps.max(spent.steps);
        match result {
            Err(e) if !(spent.exhausted && is_interrupt(&e)) => return Err(e),
            Ok(v)
                if !spent.exhausted
                    && cost.vm_steps <= self.steps
                    && usize::try_from(cost.rows_scanned).is_ok_and(|n| n <= self.rows) =>
            {
                self.charge(&cost);
                return Ok(v);
            }
            _ => {}
        }
        (self.rows, self.steps) = (0, 0);
        Err(overrun)
    }
}

/// What one search cost: the metrics-bench task wires these into per-route
/// rows-scanned/returned metrics and the slow-query WARN.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryStats {
    /// Candidate rows phase 1 read from SQLite.
    pub rows_scanned: u64,
    /// SQLite VM instructions phase 1 executed (`SQLITE_STMTSTATUS_VM_STEP`):
    /// the execution work behind `rows_scanned`, including every row a
    /// non-seekable filter examined and rejected (#3759).
    pub vm_steps: u64,
    /// Those of `vm_steps` spent on choosing a plan: trials given up, and
    /// probes. They are no part of what the read itself may spend.
    pub planning_steps: u64,
    /// Rows phase 1 visited in full-scan loops
    /// (`SQLITE_STMTSTATUS_FULLSCAN_STEP`): non-zero means a filter walked
    /// a table or index instead of seeking it, however few rows it returned.
    pub fullscan_steps: u64,
    /// Rows on the returned page.
    pub rows_returned: u64,
    /// Phase-1 statements executed (keyset chunks).
    pub statements: u64,
    /// Predicates evaluated in memory instead of SQL.
    pub residual_predicates: u64,
    /// `EXPLAIN QUERY PLAN` detail lines of the first phase-1 statement of the
    /// plan that served the read
    /// (empty unless [`ReadOptions::explain`]).
    pub plan: Vec<String>,
}

impl QueryStats {
    /// The instructions that count against the budget of the read: all but
    /// those spent on choosing its plan.
    pub fn executed_steps(&self) -> u64 {
        self.vm_steps.saturating_sub(self.planning_steps)
    }

    /// Adds another query's cost, so one request reports all its reads.
    pub fn add(&mut self, other: &Self) {
        self.rows_scanned = self.rows_scanned.saturating_add(other.rows_scanned);
        self.vm_steps = self.vm_steps.saturating_add(other.vm_steps);
        self.planning_steps = self.planning_steps.saturating_add(other.planning_steps);
        self.fullscan_steps = self.fullscan_steps.saturating_add(other.fullscan_steps);
        self.rows_returned = self.rows_returned.saturating_add(other.rows_returned);
        self.statements = self.statements.saturating_add(other.statements);
        self.residual_predicates = self
            .residual_predicates
            .saturating_add(other.residual_predicates);
        self.plan.extend(other.plan.iter().cloned());
    }

    /// Adds one execution of `stmt` that read `rows` rows, clearing the
    /// statement's counters so a cached one never charges it twice.
    pub fn add_statement(&mut self, stmt: &Statement<'_>, rows: usize) {
        self.statements = self.statements.saturating_add(1);
        self.rows_scanned = self
            .rows_scanned
            .saturating_add(u64::try_from(rows).unwrap_or(u64::MAX));
        self.vm_steps = self
            .vm_steps
            .saturating_add(status(stmt, StatementStatus::VmStep));
        self.fullscan_steps = self
            .fullscan_steps
            .saturating_add(status(stmt, StatementStatus::FullscanStep));
    }
}

/// One page of results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    /// Rows in sort order, as `fetch` returned them.
    pub items: Vec<T>,
    /// The page's positions `(sort value, key)` in sort order; their keys are
    /// what `fetch` was given.
    pub rows: Vec<Cursor>,
    /// More rows exist beyond this page in the walk direction.
    pub has_more: bool,
    /// Cursor of the first / last row (for `searchBefore` / `searchAfter`).
    pub first: Option<Cursor>,
    pub last: Option<Cursor>,
}

/// A statement counter, read and cleared (`sqlite3_stmt_status` with reset).
fn status(stmt: &Statement<'_>, which: StatementStatus) -> u64 {
    u64::try_from(stmt.reset_status(which)).unwrap_or(0)
}

/// `EXPLAIN QUERY PLAN` detail lines for `sql`.
pub fn explain(
    conn: &Connection,
    sql: &str,
    params: &[Value],
) -> Result<Vec<String>, ReadModelError> {
    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
    let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |r| {
        r.get::<_, String>(3)
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Runs a search: phase 1 narrows to the page's keys, phase 2 `fetch`es them.
///
/// `residual(conn, key, predicates)` decides residual predicates for one
/// candidate (only called when the compiler left some). `fetch(conn, keys)`
/// must return the rows for `keys` in the order given.
pub fn select_page<T>(
    conn: &Connection,
    resource: &ResourceDecl,
    spec: &QuerySpec,
    opts: ReadOptions,
    mut residual: impl FnMut(&Connection, i64, &[Predicate]) -> Result<bool, ReadModelError>,
    fetch: impl FnOnce(&Connection, &[i64]) -> Result<Vec<T>, ReadModelError>,
) -> Result<(Page<T>, QueryStats), ReadModelError> {
    select_page_in_batches(
        conn,
        resource,
        spec,
        opts,
        1,
        |c, keys, p| {
            let mut out = Vec::with_capacity(keys.len());
            for k in keys {
                out.push(residual(c, *k, p)?);
            }
            Ok(out)
        },
        fetch,
    )
}

/// Candidates whose residual predicates [`select_page_batched`] decides in
/// one `residual` call.
pub const RESIDUAL_BATCH: usize = 64;

/// [`select_page`] with a batched residual: `residual(conn, keys,
/// predicates)` decides up to [`RESIDUAL_BATCH`] candidates at once and
/// returns one verdict per key, in `keys` order, so the caller reads the
/// matcher's rows in one statement per batch instead of one per candidate
/// (#3880). The page, cursor and stats are exactly [`select_page`]'s.
pub fn select_page_batched<T>(
    conn: &Connection,
    resource: &ResourceDecl,
    spec: &QuerySpec,
    opts: ReadOptions,
    residual: impl FnMut(&Connection, &[i64], &[Predicate]) -> Result<Vec<bool>, ReadModelError>,
    fetch: impl FnOnce(&Connection, &[i64]) -> Result<Vec<T>, ReadModelError>,
) -> Result<(Page<T>, QueryStats), ReadModelError> {
    select_page_in_batches(conn, resource, spec, opts, RESIDUAL_BATCH, residual, fetch)
}

/// A candidate row: its key and its sort values.
type Candidate = (i64, Vec<Value>);

/// The rows of one chunk, and whether the step budget ran out.
type ChunkRows = (Result<Vec<Candidate>, ReadModelError>, bool);

/// How the chunks of one store are read: through the few matches of a negated
/// filter (#4180) from the start, or, where another filter narrows the read, once
/// a very short trial of the ordinary plan ran out (#5173); through those of a
/// presence floor once a longer trial on some chunk did (#5072).
struct Plan {
    /// What may still drive the read; empty once that is decided.
    candidates: Vec<Driver>,
    /// Whether the ordinary plan gets a first trial, before any probe.
    narrowed: bool,
    /// The most matches the next probe of a floor looks for.
    bound: u64,
    /// `None`: the ordinary plan.
    driver: Option<Driver>,
}

impl Plan {
    fn new(resource: &ResourceDecl, spec: &QuerySpec) -> Self {
        Self {
            candidates: negation::candidates(resource, &spec.predicates, Purpose::Page),
            narrowed: negation::narrowed(resource, &spec.predicates),
            bound: SPARSE_ROWS,
            driver: None,
        }
    }
}

/// How [`read_chunk`] reads and reports.
struct Chunk {
    /// The sort values selected per row.
    width: usize,
    /// Charge every instruction, also those the progress handler does not see.
    exact: bool,
    /// Record the plan in the stats, unless they have one.
    explain: bool,
}

/// Reads one keyset chunk from one store by `plan`, which is settled here: for
/// negations before the first chunk or when its short first trial runs out, for
/// presence floors when a longer trial of the ordinary plan does, and again while
/// they have too many matches for the last probe. All of it is paid from the
/// planning steps of `allowed`: the chosen plan starts with the steps left before
/// them.
/// Once too few are left, the ordinary plan runs without a trial.
#[allow(
    clippy::too_many_arguments,
    reason = "one store's part of a read, with the budget and stats of the whole"
)]
fn read_chunk(
    conn: &Connection,
    resource: &ResourceDecl,
    spec: &QuerySpec,
    cursor: Option<&Cursor>,
    fetch_n: usize,
    plan: &mut Plan,
    how: &Chunk,
    allowed: &mut Allowance,
    stats: &mut QueryStats,
) -> Result<ChunkRows, ReadModelError> {
    // Opened again, a segment can have become a view, which nothing drives.
    let open = !plan.candidates.is_empty() || plan.driver.is_some();
    let drivable = open && sources::is_indexed(conn, resource.table);
    loop {
        // Settled by one probe, which leaves no negation among the candidates.
        let first = drivable && plan.candidates.first().is_some_and(|d| d.negation);
        let first_trial = allowed.first_trial().filter(|_| first && plan.narrowed);
        if first && first_trial.is_none() {
            let (driver, cost) =
                allowed.choose(conn, &mut plan.candidates, Floors::BesideDriver)?;
            plan.driver = driver;
            stats.add(&cost);
        }
        let driver = plan.driver.as_ref().filter(|_| drivable);
        let (before, vm_before) = (allowed.steps, stats.vm_steps);
        let trial = if first_trial.is_some() {
            first_trial
        } else if drivable && !plan.candidates.is_empty() {
            allowed.trial_steps(fetch_n, plan.bound)
        } else {
            None
        };
        let floors = negation::trial_plan(trial.is_some(), &plan.candidates);
        let q = compile_driven(resource, spec, cursor, fetch_n, driver, floors)?;
        if how.explain && stats.plan.is_empty() {
            stats.plan = explain(conn, &q.sql, &q.params)?;
        }
        let steps = trial.unwrap_or(before);
        let (rows, exhausted) =
            run_chunk(conn, resource, &q, how, steps, &mut allowed.steps, stats)?;
        // A trial can also end past the budget without an interrupt, between two
        // calls of the progress handler. It must not fail the read either.
        let gave_up = match &rows {
            Ok(_) => true,
            Err(e) => is_interrupt(e),
        };
        if !(trial.is_some() && exhausted && gave_up) {
            return Ok((rows, exhausted));
        }
        // The trial was no part of the read after all.
        let worked = stats.vm_steps.saturating_sub(vm_before);
        let tried = before.saturating_sub(allowed.steps).max(worked);
        allowed.steps = before;
        stats.planning_steps = stats.planning_steps.saturating_add(worked);
        let floors = if first_trial.is_some() {
            Floors::BesideDriver
        } else {
            Floors::AfterTrial(plan.bound)
        };
        let (driver, cost) = allowed.choose(conn, &mut plan.candidates, floors)?;
        plan.driver = driver;
        if first_trial.is_none() {
            // What is left has more matches, and can only drive a read of one chunk.
            plan.bound = negation::widened(plan.bound);
            if !q.residual.is_empty() {
                // But in a group the ordinary plan sorts all its matches too.
                plan.candidates.retain(|d| d.scoped);
            }
        }
        stats.add(&cost);
        // After the probes, whose share is one of all that was left.
        allowed.planning = allowed.planning.saturating_sub(tried);
        // Report the plan that serves the read, not the abandoned one.
        if how.explain {
            stats.plan.clear();
        }
    }
}

/// Runs the statement of one chunk with `steps` armed, charging `steps_left`
/// and `stats`: the rows, and whether the step budget ran out. When `exact`, every
/// instruction is charged, also of a statement too short for the progress
/// handler, so the budget can run out although the statement succeeded.
fn run_chunk(
    conn: &Connection,
    resource: &ResourceDecl,
    q: &CompiledQuery,
    how: &Chunk,
    steps: u64,
    steps_left: &mut u64,
    stats: &mut QueryStats,
) -> Result<ChunkRows, ReadModelError> {
    let &Chunk { width, exact, .. } = how;
    stats.statements += 1;
    let mut stmt = conn.prepare_cached(&q.sql)?;
    // A cached statement keeps its counters across uses: clear them so
    // the stats charge this execution only.
    stmt.reset_status(StatementStatus::VmStep);
    stmt.reset_status(StatementStatus::FullscanStep);
    let (rows, spent) = with_step_budget(steps, || {
        let mut out: Vec<Candidate> = Vec::new();
        let mut rs = stmt.query(rusqlite::params_from_iter(q.params.iter()))?;
        while let Some(r) = rs.next()? {
            let k: i64 = r.get(0)?;
            let mut s = Vec::with_capacity(width);
            for i in 1..=width {
                s.push(Value::from_sql(r.get_ref(i)?, resource.key_column)?);
            }
            out.push((k, s));
        }
        Ok::<_, ReadModelError>(out)
    });
    let worked = status(&stmt, StatementStatus::VmStep);
    stats.vm_steps = stats.vm_steps.saturating_add(worked);
    stats.fullscan_steps = stats
        .fullscan_steps
        .saturating_add(status(&stmt, StatementStatus::FullscanStep));
    let used = if exact {
        spent.steps.max(worked)
    } else {
        spent.steps
    };
    let exhausted = spent.exhausted || (exact && used > *steps_left);
    *steps_left = steps_left.saturating_sub(used);
    Ok((rows, exhausted))
}

/// The one phase-1/phase-2 implementation behind [`select_page`] and
/// [`select_page_batched`]: residual verdicts are asked for `batch`
/// candidates at a time, in scan order, and only as far as the page needs.
fn select_page_in_batches<T>(
    conn: &Connection,
    resource: &ResourceDecl,
    spec: &QuerySpec,
    opts: ReadOptions,
    batch: usize,
    mut residual: impl FnMut(&Connection, &[i64], &[Predicate]) -> Result<Vec<bool>, ReadModelError>,
    fetch: impl FnOnce(&Connection, &[i64]) -> Result<Vec<T>, ReadModelError>,
) -> Result<(Page<T>, QueryStats), ReadModelError> {
    let batch = batch.max(1);
    let want = spec.limit.saturating_add(1);
    let mut stats = QueryStats::default();
    let mut hits: Vec<(i64, Vec<Value>)> = Vec::new();
    let width = order_criteria(resource, &spec.sort).len().max(1);
    let mut cursor = spec.cursor.clone();
    let mut scanned = 0usize;
    // Decided in memory, whichever plan reads the candidates.
    let undecided = compile(resource, spec, None, 0)?.residual;
    let has_residual = !undecided.is_empty();
    stats.residual_predicates = undecided.len() as u64;
    let placed = sources::placed(conn, resource);
    let mut allowed = match placed {
        Some(_) => Allowance::of(opts),
        None => Allowance::for_rows(opts.budget.0),
    };
    let Allowance {
        budget: whole,
        rows: budget,
        steps: at_first,
        ..
    } = allowed;
    let overrun = || ReadModelError::RowBudgetExceeded { budget: whole };
    let order = resolved_order(resource, spec);
    let backwards = spec.direction == PageDirection::Before;
    // The first sort column, and whether this walk goes down it.
    let leading = order_criteria(resource, &spec.sort)
        .first()
        .and_then(|s| Some((resource.field(&s.field)?.column, s.descending != backwards)));
    // How each store is read, by file and table name: a later chunk goes on with
    // the plan chosen before.
    let mut plans: BTreeMap<(String, &str), Plan> = BTreeMap::new();
    // The one of a read of one table.
    let mut only: Option<Plan> = None;
    loop {
        // Conservative: a full chunk that ends exactly on the budget errors
        // even if the table happened to end there too.
        let left = budget.saturating_sub(scanned);
        if left == 0 {
            return Err(overrun());
        }
        let chunk = if has_residual {
            want.max(RESIDUAL_CHUNK)
        } else {
            want.saturating_sub(hits.len())
        };
        let fetch_n = chunk.min(left);
        let rows = match &placed {
            None => {
                let plan = only.get_or_insert_with(|| Plan::new(resource, spec));
                let (rows, exhausted) = read_chunk(
                    conn,
                    resource,
                    spec,
                    cursor.as_ref(),
                    fetch_n,
                    plan,
                    &Chunk {
                        width,
                        exact: false,
                        explain: opts.explain,
                    },
                    &mut allowed,
                    &mut stats,
                )?;
                // The SQL filter examined more rows than the budget pays for
                // (#4111): fail closed exactly as a candidate-row overrun does.
                let rows = match rows {
                    Err(e) if exhausted && is_interrupt(&e) => return Err(overrun()),
                    r => r?,
                };
                scanned += rows.len();
                rows
            }
            Some(request) => {
                // The chunk of one store: the first rows of every store's own.
                let merged: RefCell<Vec<Candidate>> = RefCell::default();
                let mut hot = true;
                request.visit(
                    conn,
                    resource,
                    &spec.predicates,
                    &mut allowed,
                    &|ranges| {
                        let Some((column, descending)) = leading else {
                            return false;
                        };
                        let rows = merged.borrow();
                        let last = rows.get(fetch_n.saturating_sub(1));
                        let all_after = |down: bool, v: Option<&Value>| {
                            matches!(v, Some(Value::Int(v))
                                if ranges.all_after(resource.table, column, down, *v))
                        };
                        // Past the chunk, or before where it starts.
                        all_after(descending, last.and_then(|(_, s)| s.first()))
                            || all_after(
                                !descending,
                                cursor.as_ref().and_then(|c| c.sort_values.first()),
                            )
                    },
                    &mut |c, named, allowed| {
                        // What each store returns is charged, also what the
                        // merge drops. One row more shows an overrun.
                        let left = budget.saturating_sub(scanned).saturating_add(1);
                        let file = (c.path().unwrap_or_default().to_owned(), named.table);
                        let plan = plans.entry(file).or_insert_with(|| Plan::new(named, spec));
                        let (rows, exhausted) = read_chunk(
                            c,
                            named,
                            spec,
                            cursor.as_ref(),
                            fetch_n.min(left),
                            plan,
                            &Chunk {
                                width,
                                exact: true,
                                // The hot store comes first; a segment has the
                                // same indexes.
                                explain: opts.explain && std::mem::take(&mut hot),
                            },
                            allowed,
                            &mut stats,
                        )?;
                        let rows = match rows {
                            Err(e) if !(exhausted && is_interrupt(&e)) => return Err(e),
                            Ok(rows) if !exhausted => rows,
                            _ => return Err(overrun()),
                        };
                        scanned = scanned.saturating_add(rows.len());
                        if scanned > budget {
                            return Err(overrun());
                        }
                        let mut all = merged.borrow_mut();
                        all.extend(rows);
                        all.sort_by(|(ka, a), (kb, b)| {
                            let o = row_order_resolved(&order, (a, *ka), (b, *kb));
                            if backwards { o.reverse() } else { o }
                        });
                        all.truncate(fetch_n);
                        Ok(ControlFlow::Continue(()))
                    },
                )?;
                // Also what opening the segments took.
                let executed = at_first.saturating_sub(allowed.steps);
                stats.vm_steps = stats
                    .vm_steps
                    .max(executed.saturating_add(stats.planning_steps));
                merged.into_inner()
            }
        };
        stats.rows_scanned = scanned as u64;
        let full_chunk = rows.len() == fetch_n;
        let mut done = false;
        let mut verdicts: Vec<bool> = Vec::new();
        for (i, (k, s)) in rows.iter().enumerate() {
            cursor = Some(Cursor {
                sort_values: s.clone(),
                key: *k,
            });
            let keep = if !has_residual {
                true
            } else {
                let at = i % batch;
                if at == 0 {
                    let end = rows.len().min(i.saturating_add(batch));
                    let keys: Vec<i64> = rows[i..end].iter().map(|(k, _)| *k).collect();
                    verdicts = residual(conn, &keys, &undecided)?;
                    if verdicts.len() != keys.len() {
                        return Err(ReadModelError::InvalidValue {
                            field: resource.key_column.to_owned(),
                            reason: "the batched residual must return one verdict per key",
                        });
                    }
                }
                verdicts.get(at).copied().unwrap_or(false)
            };
            if keep {
                hits.push((*k, s.clone()));
                if hits.len() >= want {
                    done = true;
                    break;
                }
            }
        }
        if done || !full_chunk {
            break;
        }
    }
    let has_more = hits.len() > spec.limit;
    hits.truncate(spec.limit);
    if spec.direction == PageDirection::Before {
        hits.reverse();
    }
    let rows: Vec<Cursor> = hits
        .into_iter()
        .map(|(key, sort_values)| Cursor { sort_values, key })
        .collect();
    let first = rows.first().cloned();
    let last = rows.last().cloned();
    let keys: Vec<i64> = rows.iter().map(|c| c.key).collect();
    let items = if keys.is_empty() {
        Vec::new()
    } else {
        fetch(conn, &keys)?
    };
    stats.rows_returned = items.len() as u64;
    Ok((
        Page {
            items,
            rows,
            has_more,
            first,
            last,
        },
        stats,
    ))
}

/// The `WHERE` of a read that must select exactly what `predicates` select:
/// a predicate the SQL cannot express fails closed instead of widening it.
pub(crate) fn exact_where(
    resource: &ResourceDecl,
    predicates: &[Predicate],
) -> Result<(String, Vec<Value>), ReadModelError> {
    let w = exact_clauses(resource, predicates)?;
    Ok((where_sql(&w.clauses), w.params))
}

/// The [`WhereClauses`] behind [`exact_where`], failing closed like it.
fn exact_clauses(
    resource: &ResourceDecl,
    predicates: &[Predicate],
) -> Result<WhereClauses, ReadModelError> {
    let w = predicate_clauses(resource, predicates)?;
    if let Some(p) = w.residual.first() {
        return Err(ReadModelError::InvalidValue {
            field: p.field.clone(),
            reason: "the predicate has no exact SQL form",
        });
    }
    Ok(w)
}

/// ` WHERE a AND b ...`, or nothing at all when there are no clauses: an
/// unfiltered query must carry no `WHERE` (not even `WHERE 1`), or SQLite
/// loses its optimized `COUNT(*)` and walks the whole index per page.
pub(crate) fn where_sql(clauses: &[String]) -> String {
    if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    }
}

/// `COUNT(*)` of `resource`'s rows matching every one of `predicates` (each
/// must have an exact SQL form). The one count both a search handler's
/// `totalItems` and its benchmark probe run.
pub fn count_matching(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
) -> Result<u64, ReadModelError> {
    count_matching_stats(conn, resource, predicates).map(|(n, _)| n)
}

/// [`count_matching`], also returning what the count cost.
pub(crate) fn count_matching_stats(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
) -> Result<(u64, QueryStats), ReadModelError> {
    if sources::placed(conn, resource).is_some() {
        let all = Allowance::for_steps(u64::MAX);
        return capped_count(conn, resource, predicates, u64::MAX, all)
            .map(|(n, _, _, stats)| (n, stats));
    }
    let mut all = Allowance::for_steps(u64::MAX);
    let mut stats = QueryStats::default();
    if let Some(n) = count_on_trial(conn, resource, predicates, u64::MAX, &mut all, &mut stats)? {
        return Ok((n, stats));
    }
    let (sql, params, cost) = count_sql(conn, resource, predicates)?;
    stats.add(&cost);
    let mut stmt = conn.prepare(&sql)?;
    let n: i64 = stmt.query_row(rusqlite::params_from_iter(params.iter()), |r| r.get(0))?;
    stats.add_statement(&stmt, 1);
    Ok((u64::try_from(n).unwrap_or(0), stats))
}

/// The statement and parameters of [`count_matching`] when its first trial runs
/// out, and what choosing its plan cost.
pub(crate) fn count_sql(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
) -> Result<(String, Vec<Value>, QueryStats), ReadModelError> {
    let mut all = Allowance::for_steps(u64::MAX);
    let (source, params, cost) = count_source(conn, resource, predicates, &mut all)?;
    let (sql, params) = within_variable_limit(format!("SELECT COUNT(*) FROM {source}"), params);
    Ok((sql, params, cost))
}

/// The first `spec.limit` keys the pushed predicates of `spec` admit, for a
/// caller that decides the rest itself, and what reading them cost. Chooses
/// its plan like [`select_page`] (#4180).
pub fn candidate_keys(
    conn: &Connection,
    resource: &ResourceDecl,
    spec: &QuerySpec,
) -> Result<(Vec<i64>, QueryStats), ReadModelError> {
    let mut candidates = negation::candidates(resource, &spec.predicates, Purpose::Page);
    let mut driver = None;
    let mut bound = SPARSE_ROWS;
    let mut stats = QueryStats::default();
    let mut planning = Allowance::for_steps(u64::MAX);
    let narrowed = negation::narrowed(resource, &spec.predicates);
    if !narrowed && candidates.first().is_some_and(|d| d.negation) {
        (driver, stats) = planning.choose(conn, &mut candidates, Floors::BesideDriver)?;
    }
    loop {
        // Its probe leaves no negation among the candidates.
        let first = planning
            .first_trial()
            .filter(|_| candidates.first().is_some_and(|d| d.negation));
        let floors = negation::trial_plan(true, &candidates);
        let q = compile_driven(resource, spec, None, spec.limit, driver.as_ref(), floors)?;
        let mut stmt = conn.prepare(&q.sql)?;
        let mut read = || {
            stmt.query_map(rusqlite::params_from_iter(q.params.iter()), |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<i64>>>()
                .map_err(ReadModelError::from)
        };
        if candidates.is_empty() {
            let keys = read()?;
            stats.add_statement(&stmt, keys.len());
            return Ok((keys, stats));
        }
        let steps = first.unwrap_or_else(|| negation::trial_steps(spec.limit, bound, u64::MAX));
        let (keys, spent) = with_step_budget(steps, read);
        match keys {
            Err(e) if spent.exhausted && is_interrupt(&e) => {
                stats.add_statement(&stmt, 0);
                stats.planning_steps = stats.vm_steps;
                let floors = if first.is_some() {
                    Floors::BesideDriver
                } else {
                    Floors::AfterTrial(bound)
                };
                let cost;
                (driver, cost) = planning.choose(conn, &mut candidates, floors)?;
                if first.is_none() {
                    bound = negation::widened(bound);
                }
                stats.add(&cost);
            }
            keys => {
                let keys = keys?;
                stats.add_statement(&stmt, keys.len());
                return Ok((keys, stats));
            }
        }
    }
}

/// The source (`FROM` body) of a count on what is left of `allowed`, with its
/// bound values and what choosing it cost, which is charged: through a sparse
/// filter's matches when there is one (#4180, #5072), like the page read, else
/// split per partial index when the filter mixes guards (#4190).
fn count_source(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    allowed: &mut Allowance,
) -> Result<(String, Vec<Value>, QueryStats), ReadModelError> {
    let w = exact_clauses(resource, predicates)?;
    let (driver, cost) = allowed.choose(
        conn,
        &mut negation::candidates(resource, predicates, Purpose::Count),
        Floors::UpTo(SPARSE_ROWS),
    )?;
    let (source, params) = counted_rows(resource, predicates, w, driver.as_ref());
    Ok((source, params, cost))
}

/// The source of a count whose `WHERE` is `w`, read through `driver` or, without
/// one, by the ordinary plan.
fn counted_rows(
    resource: &ResourceDecl,
    predicates: &[Predicate],
    mut w: WhereClauses,
    driver: Option<&Driver>,
) -> (String, Vec<Value>) {
    if driver.is_none()
        && let Some(rows) = matching_rows_sql(resource, predicates, &w)
    {
        return (format!("({rows})"), w.params);
    }
    let from = drive(resource, driver, &mut w.clauses, &mut w.params);
    (format!("{from}{}", where_sql(&w.clauses)), w.params)
}

/// The count by the ordinary plan, when that ends within a first trial, read up
/// to one row past `cap`. `None` when it does not, when there is no plan to
/// choose, or when no other filter narrows the count (#5173). A trial given up is
/// charged to the planning steps of `allowed`; one that ends is only in `stats`.
fn count_on_trial(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    cap: u64,
    allowed: &mut Allowance,
    stats: &mut QueryStats,
) -> Result<Option<u64>, ReadModelError> {
    let Some(steps) = allowed.first_trial() else {
        return Ok(None);
    };
    let w = exact_clauses(resource, predicates)?;
    if !negation::narrowed(resource, predicates)
        || negation::candidates(resource, predicates, Purpose::Count).is_empty()
        || !sources::is_indexed(conn, resource.table)
    {
        return Ok(None);
    }
    let (source, params) = counted_rows(resource, predicates, w, None);
    let mut cost = QueryStats::default();
    let (n, r, _) = count_rows(conn, &source, params, cap, steps, &mut cost)?;
    if r.is_break() {
        cost.planning_steps = cost.vm_steps;
        // The plan that serves the count reads them again.
        cost.rows_scanned = 0;
        allowed.charge(&cost);
    }
    stats.add(&cost);
    Ok(r.is_continue().then_some(n))
}

/// Counts the rows of `source` up to one past `cap` with `steps` armed: the
/// count, whether the steps ran out ([`ControlFlow::Break`]), and how many were
/// spent. Adds the statement to `stats`.
fn count_rows(
    conn: &Connection,
    source: &str,
    mut params: Vec<Value>,
    cap: u64,
    steps: u64,
    stats: &mut QueryStats,
) -> Result<(u64, ControlFlow<()>, u64), ReadModelError> {
    let mut sql = format!("SELECT 1 FROM {source}");
    // Without a cap nothing is bound: the filter can be at the variable limit.
    if cap < u64::MAX {
        sql.push_str(" LIMIT ?");
        params.push(Value::Int(
            i64::try_from(cap.saturating_add(1)).unwrap_or(i64::MAX),
        ));
    }
    let (sql, params) = within_variable_limit(sql, params);
    let mut stmt = conn.prepare_cached(&sql)?;
    // A cached statement keeps its counters across uses.
    stmt.reset_status(StatementStatus::VmStep);
    stmt.reset_status(StatementStatus::FullscanStep);
    let mut n: u64 = 0;
    let (r, spent) = with_step_budget(steps, || -> Result<(), ReadModelError> {
        let mut rs = stmt.query(rusqlite::params_from_iter(params.iter()))?;
        while rs.next()?.is_some() {
            n = n.saturating_add(1);
        }
        Ok(())
    });
    stats.add_statement(&stmt, usize::try_from(n).unwrap_or(usize::MAX));
    match r {
        Ok(()) => Ok((n, ControlFlow::Continue(()), spent.steps)),
        Err(e) if spent.exhausted && is_interrupt(&e) => {
            Ok((n, ControlFlow::Break(()), spent.steps))
        }
        Err(e) => Err(e),
    }
}

/// [`count_matching`], where a count over several files is paid from `split`,
/// which the counts of one request share: `(count, capped)`, where `capped`
/// means they ran out of it and `count` is a lower bound.
pub fn count_matching_within(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    split: &mut Allowance,
) -> Result<(u64, bool), ReadModelError> {
    if sources::placed(conn, resource).is_none() {
        return Ok((count_matching(conn, resource, predicates)?, false));
    }
    count_matching_capped_within(conn, resource, predicates, u64::MAX, split)
        .map(|(n, capped, _)| (n, capped))
}

/// `COUNT(*)` of `resource`'s rows matching every one of `predicates`, read
/// no further than `cap` rows: `(count, capped)`, where `capped` means `count`
/// is a lower bound (as `hasMoreTotalItems` reports it). Like
/// [`count_matching`] it carries no `ORDER BY`, so SQLite counts through
/// whichever index filters cheapest (#3880).
///
/// Two bounds apply: at most `cap` matching rows, and at most
/// [`steps_for_rows(cap)`](super::step_budget::steps_for_rows) SQLite VM
/// instructions, so a filter no index can seek stops examining non-matching
/// history once the budget is spent and reports the matches seen so far as a
/// lower bound (#4111).
pub fn count_matching_capped(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    cap: u64,
) -> Result<(u64, bool), ReadModelError> {
    count_matching_capped_steps(conn, resource, predicates, cap, steps_for_rows(cap))
        .map(|(n, capped, _)| (n, capped))
}

/// [`count_matching_capped`] with an explicit VM step budget, also returning
/// the steps it spent, those of choosing its plan included.
pub fn count_matching_capped_steps(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    cap: u64,
    steps: u64,
) -> Result<(u64, bool, u64), ReadModelError> {
    capped_count(conn, resource, predicates, cap, Allowance::for_steps(steps))
        .map(|(n, capped, spent, _)| (n, capped, spent))
}

/// [`count_matching_capped`], also returning what the count cost.
pub fn count_matching_capped_stats(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    cap: u64,
) -> Result<(u64, bool, QueryStats), ReadModelError> {
    let allowed = Allowance::for_steps(steps_for_rows(cap));
    capped_count(conn, resource, predicates, cap, allowed)
        .map(|(n, capped, _, stats)| (n, capped, stats))
}

/// [`count_matching_capped_stats`], where a count over several files is paid
/// from `split`, which the counts of one request share.
pub fn count_matching_capped_within(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    cap: u64,
    split: &mut Allowance,
) -> Result<(u64, bool, QueryStats), ReadModelError> {
    let (cap, allowed) = match sources::placed(conn, resource) {
        // Past the rows the other counts left, the total is a lower bound.
        Some(_) => (
            cap.min(u64::try_from(split.rows).unwrap_or(u64::MAX)),
            *split,
        ),
        None => (cap, Allowance::for_steps(steps_for_rows(cap))),
    };
    let (n, capped, _, stats) = capped_count(conn, resource, predicates, cap, allowed)?;
    split.charge(&stats);
    Ok((n, capped, stats))
}

/// The one capped count: `(count, capped, budget steps spent, stats)`. What
/// choosing its plans took of the planning steps comes on top of the steps of
/// `left`, and is part of the spend.
fn capped_count(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    cap: u64,
    mut left: Allowance,
) -> Result<(u64, bool, u64, QueryStats), ReadModelError> {
    let Some(request) = sources::placed(conn, resource) else {
        let steps = left.steps;
        let (n, capped, used, stats) = capped_count_in(conn, resource, predicates, cap, &mut left)?;
        let spent = steps
            .saturating_sub(left.steps)
            .saturating_add(used)
            .saturating_add(stats.planning_steps)
            // A probe can run past both allowances (#5173).
            .max(stats.vm_steps);
        return Ok((n, capped, spent, stats));
    };
    let (mut n, mut capped) = (0_u64, false);
    let mut stats = QueryStats::default();
    let steps = left.steps;
    let visited = request.visit(
        conn,
        resource,
        predicates,
        &mut left,
        &|_| false,
        &mut |c, named, left| {
            let before = left.steps;
            let (more, over, used, cost) =
                capped_count_in(c, named, predicates, cap.saturating_sub(n), left)?;
            n = n.saturating_add(more);
            // With what the probes took of these steps, and also what a
            // statement too short for the progress handler did.
            let used = before
                .saturating_sub(left.steps)
                .saturating_add(used)
                .max(cost.executed_steps());
            stats.add(&cost);
            capped = over || used > before;
            left.steps = before.saturating_sub(used);
            Ok(if capped {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        },
    );
    match visited {
        // Nothing is left to open the next segment with.
        Err(ReadModelError::RowBudgetExceeded { .. }) => capped = true,
        r => r?,
    }
    let spent = steps
        .saturating_sub(left.steps)
        .saturating_add(stats.planning_steps);
    // Also what opening the segments took.
    stats.vm_steps = stats.vm_steps.max(spent);
    Ok((n, capped, spent, stats))
}

/// [`capped_count`] in one store, on all the steps of `allowed`: the count, and
/// the steps it spent itself, which are not charged yet. Those of choosing its
/// plan are, and are in the stats too.
fn capped_count_in(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    cap: u64,
    allowed: &mut Allowance,
) -> Result<(u64, bool, u64, QueryStats), ReadModelError> {
    let mut stats = QueryStats::default();
    if let Some(n) = count_on_trial(conn, resource, predicates, cap, allowed, &mut stats)? {
        let spent = stats.executed_steps();
        return Ok((n.min(cap), n > cap, spent, stats));
    }
    let (source, params, cost) = count_source(conn, resource, predicates, allowed)?;
    stats.add(&cost);
    let (n, ended, spent) = count_rows(conn, &source, params, cap, allowed.steps, &mut stats)?;
    Ok((n.min(cap), ended.is_break() || n > cap, spent, stats))
}

/// The sort values of the row `key`, if that row exists AND matches every
/// one of `predicates`: the check a cursor must pass before a page seeks from
/// it (a cursor naming a vanished or filtered-out row cannot be placed). The
/// values are the [`order_criteria`] columns in order (`sort`, then any
/// identity), or the key itself when there are none, exactly the [`Cursor::sort_values`] a page row would carry.
/// A lookup in several files is paid from `split`.
pub fn cursor_sort_values(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    key: i64,
    sort: &[Sort],
    split: &mut Allowance,
) -> Result<Option<Vec<Value>>, ReadModelError> {
    let Some(request) = sources::placed(conn, resource) else {
        return cursor_sort_values_in(conn, resource, predicates, key, sort);
    };
    let mut found = None;
    request.visit(
        conn,
        resource,
        predicates,
        split,
        &|ranges| ranges.lacks(resource.table, resource.key_column, key),
        &mut |c, named, _| {
            found = cursor_sort_values_in(c, named, predicates, key, sort)?;
            Ok(if found.is_some() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        },
    )?;
    Ok(found)
}

/// [`cursor_sort_values`] in one store.
fn cursor_sort_values_in(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    key: i64,
    sort: &[Sort],
) -> Result<Option<Vec<Value>>, ReadModelError> {
    let criteria = order_criteria(resource, sort);
    let mut columns: Vec<&'static str> = Vec::with_capacity(criteria.len().max(1));
    for s in &criteria {
        columns.push(
            resource
                .field(&s.field)
                .ok_or_else(|| ReadModelError::UnknownField {
                    resource: resource.name,
                    field: s.field.clone(),
                })?
                .column,
        );
    }
    if columns.is_empty() {
        columns.push(resource.key_column);
    }
    let (filter, mut params) = exact_where(resource, predicates)?;
    let key_clause = format!("{} = ?", resource.key_column);
    let filter = if filter.is_empty() {
        format!(" WHERE {key_clause}")
    } else {
        format!("{filter} AND {key_clause}")
    };
    let select = columns
        .iter()
        .map(|c| super::compiler::operand(c))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select} FROM {}{filter}", resource.table);
    params.push(Value::Int(key));
    let (sql, params) = within_variable_limit(sql, params);
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
    match rows.next()? {
        Some(r) => {
            let mut out = Vec::with_capacity(columns.len());
            for (i, c) in columns.iter().enumerate() {
                out.push(Value::from_sql(r.get_ref(i)?, c)?);
            }
            Ok(Some(out))
        }
        None => Ok(None),
    }
}

/// Merges per-shard key pages of the same `spec` into one page, as if the
/// shards were one table: the gateway's sharded read model runs the search on
/// every shard (each bounded by the same page size) and merges here.
pub fn merge_key_pages(
    resource: &ResourceDecl,
    spec: &QuerySpec,
    pages: Vec<(Page<i64>, QueryStats)>,
) -> (Page<i64>, QueryStats) {
    let (page, stats, _) = merge_key_pages_sourced(resource, spec, pages);
    (page, stats)
}

/// [`merge_key_pages`], also naming for every merged row the index of the
/// page (shard) it came from, so a caller fetching rows maps each merged row
/// back by `(page, key)`: a key alone is only shard-local for a resource
/// with a declared identity (its key may be a per-shard `rowid`).
///
/// Duplicates are dropped by the row's identity: its declared identity
/// values when the resource has one (replicas of one identity carry
/// different rowids, and distinct identities may share one), else its key.
pub fn merge_key_pages_sourced(
    resource: &ResourceDecl,
    spec: &QuerySpec,
    pages: Vec<(Page<i64>, QueryStats)>,
) -> (Page<i64>, QueryStats, Vec<usize>) {
    let mut stats = QueryStats::default();
    let mut rows: Vec<(Cursor, usize)> = Vec::new();
    let mut has_more = false;
    for (source, (page, s)) in pages.into_iter().enumerate() {
        if stats.statements == 0 {
            stats.plan = s.plan;
        }
        stats.rows_scanned = stats.rows_scanned.saturating_add(s.rows_scanned);
        stats.vm_steps = stats.vm_steps.saturating_add(s.vm_steps);
        stats.planning_steps = stats.planning_steps.saturating_add(s.planning_steps);
        stats.fullscan_steps = stats.fullscan_steps.saturating_add(s.fullscan_steps);
        stats.statements = stats.statements.saturating_add(s.statements);
        stats.residual_predicates = stats.residual_predicates.max(s.residual_predicates);
        has_more |= page.has_more;
        rows.extend(page.rows.into_iter().map(|c| (c, source)));
    }
    let order = resolved_order(resource, spec);
    rows.sort_by(|(a, _), (b, _)| {
        row_order_resolved(&order, (&a.sort_values, a.key), (&b.sort_values, b.key))
    });
    // Replicated resources (definitions, resources) live on several shards:
    // one identity is one row, so keep its first occurrence before paging.
    let criteria = order_criteria(resource, &spec.sort);
    let identity_at: Vec<usize> = resource
        .identity
        .iter()
        .filter_map(|id| criteria.iter().position(|s| s.field == *id))
        .collect();
    let mut seen_keys = std::collections::HashSet::new();
    let mut seen_ids: std::collections::BTreeSet<Vec<Value>> = std::collections::BTreeSet::new();
    rows.retain(|(c, _)| {
        if identity_at.is_empty() {
            return seen_keys.insert(c.key);
        }
        let id: Vec<Value> = identity_at
            .iter()
            .map(|&i| c.sort_values.get(i).cloned().unwrap_or(Value::Null))
            .collect();
        seen_ids.insert(id)
    });
    if rows.len() > spec.limit {
        has_more = true;
        match spec.direction {
            PageDirection::After => rows.truncate(spec.limit),
            PageDirection::Before => {
                rows.drain(..rows.len() - spec.limit);
            }
        }
    }
    let sources: Vec<usize> = rows.iter().map(|(_, s)| *s).collect();
    let rows: Vec<Cursor> = rows.into_iter().map(|(c, _)| c).collect();
    let items: Vec<i64> = rows.iter().map(|c| c.key).collect();
    stats.rows_returned = items.len() as u64;
    let page = Page {
        first: rows.first().cloned(),
        last: rows.last().cloned(),
        items,
        rows,
        has_more,
    };
    (page, stats, sources)
}

#[cfg(test)]
mod where_sql_tests {
    use super::where_sql;

    #[test]
    fn no_clauses_emit_no_where() {
        assert_eq!(where_sql(&[]), "");
    }

    #[test]
    fn clauses_join_with_and() {
        assert_eq!(
            where_sql(&["a = ?".into(), "b = ?".into()]),
            " WHERE a = ? AND b = ?"
        );
    }
}
