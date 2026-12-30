//! Realistic request shapes for the search-route benchmark (#3843).
//!
//! The registry probes (`search_routes/`) each run one route's unfiltered
//! first page. Real clients filter and page: a worker dashboard lists the jobs
//! of one type and state, then follows `searchAfter` to the next page. These
//! shapes run those requests through the same query-layer reads the handlers
//! issue (`select_page`, then the batched row fetch and the
//! `totalItems` count), with filters a real request sends and a second page
//! reached through the first page's cursor. They are budgeted like the routes
//! and checked both alone and under the concurrent-load check.
//!
//! Every shape is required: a read error, an empty page or a second page that
//! was never reached is an `Err`, which fails the benchmark on every timed
//! invocation (never an unbenchmarked or in-budget result).
//!
//! Lives in a subdirectory and is included by `#[path]`, so Cargo does not
//! auto-discover it as a benchmark target of its own.

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::read::select_page;
use nanobpmn_read_model::query::resources::element_instances as ei_q;
use nanobpmn_read_model::query::resources::jobs::{JOBS, jobs_on};
use nanobpmn_read_model::query::{
    Cursor, Op, Predicate, QuerySpec, ReadOptions, RowBudget, Value, compile, rusqlite,
};

use crate::search_routes::{PAGE, ProbeOutcome, SEARCH_BUDGET_MS, fixture, outcome};

/// One realistic request against a registered route.
#[derive(Clone, Copy, Debug)]
pub struct RequestShape {
    /// A label: the route's `operationId` plus the shape.
    pub name: &'static str,
    pub budget_ms: u64,
    pub probe: fn(&ReadStore) -> Result<ProbeOutcome, String>,
}

/// Page size of a shape: [`PAGE`] at nwf scale; on the smoke fixture a page
/// small enough that each filter matches more than one page, so the
/// `searchAfter` continuation is always exercised.
fn shape_page() -> usize {
    if fixture::Scale::from_env() == fixture::Scale::SMOKE {
        10
    } else {
        PAGE as usize
    }
}

/// Checks that a two-page walk reached its second page and returned rows.
fn require_two_pages(pages: usize, returned: usize) -> Result<(), String> {
    if pages < 2 {
        return Err("second page never reached: filter matched a single page".into());
    }
    if returned == 0 {
        return Err("second page returned no rows".into());
    }
    Ok(())
}

/// The read budget a handler grants one page read.
const READ_BUDGET: RowBudget = RowBudget(50_000);

/// `searchJobs` filtered by `type` and `state`, first page then the
/// `searchAfter` page, each with its `totalItems` count.
fn jobs_by_type_two_pages(s: &ReadStore) -> Result<ProbeOutcome, String> {
    let predicates = vec![
        Predicate::new(
            "type",
            Op::Eq,
            vec![Value::Text(format!("job-type-{}", 3 % fixture::JOB_TYPES))],
        ),
        // Completed jobs: the bulk of an nwf-scale table.
        Predicate::new("state", Op::Eq, vec![Value::Int(4)]),
    ];
    let limit = shape_page();
    let mut scanned = 0usize;
    let mut returned = 0usize;
    let mut pages = 0usize;
    let mut cursor: Option<Cursor> = None;
    for _ in 0..2 {
        pages += 1;
        // Like `read_jobs`, each page request acquires its own connection
        // and selects, fetches and counts in that one snapshot.
        let (page, page_scanned) = s
            .with_read_conn(|c| {
                let spec = QuerySpec {
                    predicates: predicates.clone(),
                    cursor: cursor.clone(),
                    limit,
                    ..QuerySpec::default()
                };
                let opts = ReadOptions {
                    budget: READ_BUDGET,
                    explain: false,
                    split: None,
                };
                let (page, stats) =
                    select_page(c, &JOBS, &spec, opts, |_, _, _| Ok(true), jobs_on)?;
                let count_spec = QuerySpec {
                    predicates: predicates.clone(),
                    ..QuerySpec::default()
                };
                let q = compile(&JOBS, &count_spec, None, i64::MAX as usize)?;
                let total: i64 = c.query_row(
                    &format!("SELECT COUNT(*) FROM ({})", q.sql),
                    rusqlite::params_from_iter(q.params.iter()),
                    |r| r.get(0),
                )?;
                Ok((
                    page,
                    stats.rows_scanned as usize + usize::try_from(total).unwrap_or(0),
                ))
            })
            .map_err(|e| format!("read failed: {e}"))?;
        scanned += page_scanned;
        returned = page.items.len();
        if !page.has_more {
            break;
        }
        cursor = page.last;
    }
    require_two_pages(pages, returned)?;
    Ok(outcome(scanned, returned))
}

/// `searchElementInstances` filtered by `type` and `state`, first page then
/// the `searchAfter` page: capped count, keyset key walk, row fetch.
fn element_instances_by_type_two_pages(s: &ReadStore) -> Result<ProbeOutcome, String> {
    let predicates = vec![
        Predicate::new("type", Op::Eq, vec![Value::Text("SERVICE_TASK".into())]),
        Predicate::new("state", Op::Eq, vec![Value::Int(1)]),
    ];
    let count_spec = QuerySpec {
        predicates: predicates.clone(),
        ..QuerySpec::default()
    };
    let limit = shape_page();
    let mut scanned = 0usize;
    let mut returned = 0usize;
    let mut pages = 0usize;
    let mut cursor: Option<Cursor> = None;
    for _ in 0..2 {
        pages += 1;
        // The handler counts `totalItems` on every page request.
        let (counted, _, _) = s
            .with_read_conn(|conn| {
                ei_q::count_capped(
                    conn,
                    &count_spec,
                    ei_q::COUNT_SCAN_CAP,
                    &mut nanobpmn_read_model::query::Allowance::for_rows(ei_q::COUNT_SCAN_CAP),
                )
            })
            .map_err(|e| format!("count failed: {e}"))?;
        let spec = QuerySpec {
            predicates: predicates.clone(),
            cursor: cursor.clone(),
            limit,
            ..QuerySpec::default()
        };
        let opts = ReadOptions {
            budget: READ_BUDGET,
            explain: false,
            split: None,
        };
        // Like the handler's `select_rows`, keys and rows come from one
        // connection and snapshot per page.
        let (page, stats) = s
            .with_read_conn(|conn| {
                select_page(
                    conn,
                    &ei_q::ELEMENT_INSTANCES,
                    &spec,
                    opts,
                    |_, _, _| Ok(true),
                    ei_q::fetch,
                )
            })
            .map_err(|e| format!("page read failed: {e}"))?;
        let rows = page.items.len();
        scanned += counted as usize + stats.rows_scanned as usize + rows;
        returned = rows;
        if !page.has_more {
            break;
        }
        cursor = page.last;
    }
    require_two_pages(pages, returned)?;
    Ok(outcome(scanned, returned))
}

pub const SHAPES: &[RequestShape] = &[
    RequestShape {
        name: "searchJobs[type+state, page 2]",
        budget_ms: SEARCH_BUDGET_MS,
        probe: jobs_by_type_two_pages,
    },
    RequestShape {
        name: "searchElementInstances[type+state, page 2]",
        budget_ms: SEARCH_BUDGET_MS,
        probe: element_instances_by_type_two_pages,
    },
];
