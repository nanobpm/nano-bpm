//! Realistic request shapes for the search-route benchmark (#3843).
//!
//! The registry probes (`search_routes/`) each run one route's unfiltered
//! first page. Real clients filter and page: a worker dashboard lists the jobs
//! of one type and state, then follows `searchAfter` to the next page. These
//! shapes run those requests through the same query-layer reads the handlers
//! issue (`select_page` / `select_keys`, then the batched row fetch and the
//! `totalItems` count), with filters a real request sends and a second page
//! reached through the first page's cursor. They are budgeted like the routes
//! and checked both alone and under the concurrent-load check.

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
    pub probe: fn(&ReadStore) -> ProbeOutcome,
}

/// The read budget a handler grants one page read.
const READ_BUDGET: RowBudget = RowBudget(50_000);

/// `searchJobs` filtered by `type` and `state`, first page then the
/// `searchAfter` page, each with its `totalItems` count.
fn jobs_by_type_two_pages(s: &ReadStore) -> ProbeOutcome {
    let predicates = vec![
        Predicate::new(
            "type",
            Op::Eq,
            vec![Value::Text(format!("job-type-{}", 3 % fixture::JOB_TYPES))],
        ),
        // Completed jobs: the bulk of an nwf-scale table.
        Predicate::new("state", Op::Eq, vec![Value::Int(4)]),
    ];
    s.with_read_conn(|c| {
        let mut scanned = 0usize;
        let mut returned = 0usize;
        let mut cursor: Option<Cursor> = None;
        for _ in 0..2 {
            let spec = QuerySpec {
                predicates: predicates.clone(),
                cursor: cursor.clone(),
                limit: PAGE as usize,
                ..QuerySpec::default()
            };
            let opts = ReadOptions {
                budget: READ_BUDGET,
                explain: false,
            };
            let (page, stats) = select_page(c, &JOBS, &spec, opts, |_, _, _| Ok(true), jobs_on)?;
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
            scanned += stats.rows_scanned as usize + usize::try_from(total).unwrap_or(0);
            returned = page.items.len();
            if !page.has_more {
                break;
            }
            cursor = page.last;
        }
        Ok((scanned, returned))
    })
    .map_or_else(|_| ProbeOutcome::default(), |(s, r)| outcome(s, r))
}

/// `searchElementInstances` filtered by `type` and `state`, first page then
/// the `searchAfter` page: capped count, keyset key walk, row fetch.
fn element_instances_by_type_two_pages(s: &ReadStore) -> ProbeOutcome {
    let predicates = vec![
        Predicate::new("type", Op::Eq, vec![Value::Text("SERVICE_TASK".into())]),
        Predicate::new("state", Op::Eq, vec![Value::Int(1)]),
    ];
    let count_spec = QuerySpec {
        predicates: predicates.clone(),
        ..QuerySpec::default()
    };
    let Ok((counted, _)) =
        s.with_read_conn(|conn| ei_q::count_capped(conn, &count_spec, ei_q::COUNT_SCAN_CAP))
    else {
        return ProbeOutcome::default();
    };
    let mut scanned = counted as usize;
    let mut returned = 0usize;
    let mut cursor: Option<Cursor> = None;
    for _ in 0..2 {
        let spec = QuerySpec {
            predicates: predicates.clone(),
            cursor: cursor.clone(),
            limit: PAGE as usize,
            ..QuerySpec::default()
        };
        let opts = ReadOptions {
            budget: READ_BUDGET,
            explain: false,
        };
        let mut residual = |_: &rusqlite::Connection, _: i64, _: &[Predicate]| Ok::<bool, _>(true);
        let Ok((page, stats)) = s.select_keys(&ei_q::ELEMENT_INSTANCES, &spec, opts, &mut residual)
        else {
            return ProbeOutcome::default();
        };
        let rows = s
            .with_read_conn(|conn| ei_q::fetch(conn, &page.items))
            .map_or(0, |r| r.len());
        scanned += stats.rows_scanned as usize + rows;
        returned = rows;
        if !page.has_more {
            break;
        }
        cursor = page.last;
    }
    outcome(scanned, returned)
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
