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
                split: None,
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
        // The default-order first page reads keyset pages of the open
        // sources (#3756), so it is O(page), not O(open wait states). The
        // bench also runs it as a background load for every other route.
        expected_over_budget: false,
        // The handler's unfiltered first page (#3756): one keyset chunk of
        // the open sources (page plus its look-ahead row) through their
        // wait-order indexes, each row resolved to its element instance by
        // primary key, and the total from the narrow index counts, bounded
        // by `OPEN_WAITS_COUNT_CAP` (#3835).
        probe: |s| {
            use nanobpmn_read_model::{
                OPEN_WAITS_COUNT_CAP, OPEN_WAITS_ROW_BUDGET, OpenWaitKinds, OpenWaitQuery,
                RootResolver,
            };
            let limit = usize::try_from(PAGE).unwrap_or(usize::MAX);
            // A failing read must fail the benchmark, never pass as "no rows".
            // The counted read reports the source rows read before the
            // per-source merge truncates them, as the handler records.
            let (rows, read) = s
                .open_waits_page_counted(&OpenWaitQuery {
                    instances: None,
                    kinds: OpenWaitKinds::ALL,
                    after: None,
                    limit: limit.saturating_add(1),
                    max_read: OPEN_WAITS_ROW_BUDGET,
                })
                .expect("open wait-states page");
            let _total = s
                .count_open_waits(None, OpenWaitKinds::ALL, OPEN_WAITS_COUNT_CAP)
                .expect("open wait-states count");
            // The handler's projection of the returned page: the element
            // instance per row, then the owning process instance for
            // `bpmnProcessId` and its memoised root resolution. Every
            // auxiliary row read counts as scanned (the `outcome` contract).
            let aux = std::cell::Cell::new(0usize);
            let roots = RootResolver::new(|k| {
                let pi = s.process_instance(k);
                aux.set(aux.get() + usize::from(pi.is_some()));
                pi
            });
            let mut returned = 0usize;
            for row in rows.iter().take(limit) {
                let Some(ei) = s.element_instance(row.order_key().0) else {
                    continue;
                };
                aux.set(aux.get() + 1);
                let pik = ei.instance_key;
                let pi = s.process_instance(pik);
                aux.set(aux.get() + usize::from(pi.is_some()));
                let _bpmn_process_id = pi.map(|pi| pi.process_id).unwrap_or_default();
                let _root = roots.root_process_instance_key(pik);
                returned += 1;
            }
            drop(roots);
            outcome(read.saturating_add(aux.get()), returned)
        },
    },
];
