//! `agent_wait` family routes (handlers in `server/src/search/agent_wait.rs`); see `mod.rs`.
//!
//! Probes run the read(s) the handler issues today.

use super::{SEARCH_BUDGET_MS, SearchRoute, outcome};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchAgentInstances",
        method: "POST",
        path: "/agent-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // The handler's two-phase page read (narrow summaries, then the
        // page's full rows by key) inside one search snapshot.
        probe: |s| {
            let mut scanned = 0usize;
            let page = s.with_agent_search_snapshot(|snap| {
                Ok(nanobpmn_search::agent::search_agent_instance_page(
                    None,
                    |pushdown| {
                        let rows = snap.summaries(pushdown)?;
                        scanned += rows.len();
                        Ok(rows)
                    },
                    |keys| snap.by_keys(keys),
                ))
            });
            // A failing read must fail the benchmark, never pass as "no rows".
            let returned = page
                .expect("agent search snapshot")
                .expect("agent instance page")
                .rows
                .len();
            outcome(scanned, returned)
        },
    },
    SearchRoute {
        operation_id: "searchElementInstanceWaitStates",
        method: "POST",
        path: "/element-instances/wait-states/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // The shared wait-state collector's JOB source: the open jobs (the
        // open-row partial index), each resolved to its element instance by
        // primary key. The subscription / user-task / timer sources are
        // empty in the fixture.
        probe: |s| {
            let jobs = s.open_jobs(None);
            let resolved = jobs
                .iter()
                .filter(|j| s.element_instance(j.element_instance_key).is_some())
                .count();
            outcome(jobs.len() + resolved, jobs.len())
        },
    },
];
