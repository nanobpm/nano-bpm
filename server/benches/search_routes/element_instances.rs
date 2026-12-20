//! `element_instances` family routes (handlers in `server/src/search/element_instances.rs`); see `mod.rs`.
//!
//! Probes run the read(s) the handler issues today (unbounded loaders for
//! unmigrated routes).

use super::{SEARCH_BUDGET_MS, SearchRoute, fixture_keys, full_load, outcome, unbenchmarked};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "getProcessDefinitionStatistics",
        method: "POST",
        path: "/process-definitions/{processDefinitionKey}/statistics/element-instances",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // The handler collects facts through `statistics_instance_facts`
        // (definition scope + active-owner filter) on `ServerImpl`, which a
        // `ReadStore` fixture cannot reach.
        probe: unbenchmarked,
    },
    SearchRoute {
        operation_id: "getProcessInstanceStatistics",
        method: "GET",
        path: "/process-instances/{processInstanceKey}/statistics/element-instances",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // The handler's scoped, indexed read of one instance's elements.
        probe: |s| {
            let rows = s
                .element_instances_of_instance(fixture_keys::PROCESS_INSTANCE)
                .len();
            outcome(rows, rows)
        },
    },
    SearchRoute {
        operation_id: "searchElementInstanceIncidents",
        method: "POST",
        path: "/element-instances/{elementInstanceKey}/incidents/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| {
            let matched = s.incidents().len();
            outcome(s.element_instances().len() + matched, matched)
        },
    },
    SearchRoute {
        operation_id: "searchElementInstances",
        method: "POST",
        path: "/element-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.element_instances().len()),
    },
];
