//! `agent_wait` family routes (handlers in `server/src/search/agent_wait.rs`); see `mod.rs`.
//!
//! Probes run the query-layer reads the handlers issue (epic #3641).

use super::{PAGE, SEARCH_BUDGET_MS, SearchRoute, outcome};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchAgentInstances",
        method: "POST",
        path: "/agent-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        // The query layer's two phases (ADR 0073): a page of keys through the
        // agent-instance key index, then only that page's wide rows (#3398).
        probe: |s| {
            use nanobpmn_read_model::query::resources::agent_wait::AGENT_INSTANCES;
            use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget};
            let spec = QuerySpec {
                limit: PAGE as usize,
                ..QuerySpec::default()
            };
            let opts = ReadOptions {
                budget: RowBudget(PAGE as usize + 2),
                explain: false,
            };
            let (keys, stats) = s
                .select_keys(&AGENT_INSTANCES, &spec, opts, &mut |_, _, _| Ok(true))
                .expect("agent instance keys");
            let keys: Vec<u64> = keys.items.iter().map(|k| *k as u64).collect();
            let rows = s
                .try_agent_instances_by_keys(&keys)
                .expect("agent instance page");
            // The handler's `totalItems`: the same production count.
            let total = s
                .with_read_conn(|c| {
                    nanobpmn_read_model::query::count_matching(
                        c,
                        &AGENT_INSTANCES,
                        &spec.predicates,
                    )
                })
                .expect("agent instance count");
            outcome(
                stats.rows_scanned as usize + rows.len() + total as usize,
                rows.len(),
            )
        },
    },
    SearchRoute {
        operation_id: "searchElementInstanceWaitStates",
        method: "POST",
        path: "/element-instances/wait-states/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        // The handler's keyset read of the open wait sources (#3756, #3634):
        // one chunk of the page plus its look-ahead row through the
        // wait-order indexes, never every open job or element instance;
        // each candidate's element-instance resolution, the returned page's
        // process / root-chain reads, and the exact `count_open_waits`.
        probe: |s| {
            use nanobpmn_read_model::{OpenWaitKinds, OpenWaitQuery};
            let rows = s
                .open_waits_page(&OpenWaitQuery {
                    instances: None,
                    kinds: OpenWaitKinds::ALL,
                    after: None,
                    limit: PAGE as usize + 1,
                })
                .expect("open wait page");
            let returned = rows.len().min(PAGE as usize);
            let mut reads = 0usize;
            for (i, row) in rows.iter().enumerate() {
                let ei = s.element_instance(row.order_key().0);
                reads += 1;
                if i >= returned {
                    continue;
                }
                // `bpmnProcessId` plus the root walk up the parent chain.
                let mut pik = ei.map(|ei| ei.instance_key);
                while let Some(k) = pik {
                    let pi = s.process_instance(k);
                    reads += 1;
                    pik = pi.and_then(|pi| pi.parent_process_instance_key);
                }
            }
            let total = s
                .count_open_waits(None, OpenWaitKinds::ALL)
                .expect("open wait count");
            outcome(rows.len() + reads + total as usize, returned)
        },
    },
];
