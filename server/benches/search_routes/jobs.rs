//! `jobs` family routes (handlers in `server/src/search/jobs.rs`); see `mod.rs`.
//!
//! Probes run the read(s) the handler issues today.

use nanobpmn_read_model::query::read::select_page;
use nanobpmn_read_model::query::resources::jobs::{JOBS, job_on};
use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget, compile, rusqlite};

use super::{PAGE, SEARCH_BUDGET_MS, SearchRoute, outcome};

pub const ROUTES: &[SearchRoute] = &[SearchRoute {
    operation_id: "searchJobs",
    method: "POST",
    path: "/jobs/search",
    budget_ms: SEARCH_BUDGET_MS,
    expected_over_budget: false,
    // An unfiltered first page, the handler's keyset path: the page's keys
    // in `qx_jobs_key_order` order (`LIMIT n + 1`), its wide rows by key,
    // and the exact `totalItems` (`COUNT(*)` of the same compiled query).
    probe: |s| {
        let spec = QuerySpec {
            limit: PAGE as usize,
            ..Default::default()
        };
        let opts = ReadOptions {
            budget: RowBudget(PAGE as usize + 1),
            explain: false,
        };
        let (page, stats, total) = s
            .with_read_conn(|c| {
                let (page, stats) = select_page(
                    c,
                    &JOBS,
                    &spec,
                    opts,
                    |_, _, _| Ok(true),
                    |c, keys| {
                        let mut rows = Vec::with_capacity(keys.len());
                        for k in keys {
                            rows.extend(job_on(c, *k)?);
                        }
                        Ok(rows)
                    },
                )?;
                let q = compile(&JOBS, &QuerySpec::default(), None, i64::MAX as usize)?;
                let total: i64 = c.query_row(
                    &format!("SELECT COUNT(*) FROM ({})", q.sql),
                    rusqlite::params_from_iter(q.params.iter()),
                    |r| r.get(0),
                )?;
                Ok((page, stats, total))
            })
            .expect("jobs page read");
        assert!(total >= 0, "a row count");
        outcome(stats.rows_scanned as usize, page.items.len())
    },
}];
