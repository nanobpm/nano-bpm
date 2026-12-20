//! `agent_wait` family routes (handlers in `server/src/search/agent_wait.rs`); see `mod.rs`.
//!
//! Probes run the read(s) the handler issues today.

use super::{PAGE, SEARCH_BUDGET_MS, SearchRoute, outcome};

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
        // The default-order first page reads keyset pages of the open
        // sources (#3756), so it is O(page), not O(open wait states).
        expected_over_budget: false,
        // The handler's unfiltered first page (#3756): one keyset chunk of
        // the open sources (page plus its look-ahead row) through their
        // wait-order indexes, each row resolved to its element instance by
        // primary key, and the exact total from the narrow index counts.
        probe: |s| {
            use nanobpmn_read_model::{OpenWaitKinds, OpenWaitQuery};
            let limit = usize::try_from(PAGE).unwrap_or(usize::MAX);
            // A failing read must fail the benchmark, never pass as "no rows".
            let rows = s
                .open_waits_page(&OpenWaitQuery {
                    instances: None,
                    kinds: OpenWaitKinds::ALL,
                    after: None,
                    limit: limit.saturating_add(1),
                })
                .expect("open wait-states page");
            let _total = s
                .count_open_waits(None, OpenWaitKinds::ALL)
                .expect("open wait-states count");
            let returned = rows
                .iter()
                .take(limit)
                .filter(|r| s.element_instance(r.order_key().0).is_some())
                .count();
            outcome(rows.len(), returned)
        },
    },
];
