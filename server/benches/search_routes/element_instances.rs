//! `element_instances` family routes (handlers in `server/src/search/element_instances.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, full_load};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "getProcessDefinitionStatistics",
        method: "POST",
        path: "/process-definitions/{processDefinitionKey}/statistics/element-instances",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.element_instances().len()),
    },
    SearchRoute {
        operation_id: "getProcessInstanceStatistics",
        method: "GET",
        path: "/process-instances/{processInstanceKey}/statistics/element-instances",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.element_instances().len()),
    },
    SearchRoute {
        operation_id: "searchElementInstanceIncidents",
        method: "POST",
        path: "/element-instances/{elementInstanceKey}/incidents/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.element_instances().len() + s.incidents().len()),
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
