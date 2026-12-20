//! `process` family routes (handlers in `server/src/search/process.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, full_load};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchProcessDefinitions",
        method: "POST",
        path: "/process-definitions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.process_definitions().len()),
    },
    SearchRoute {
        operation_id: "searchProcessInstances",
        method: "POST",
        path: "/process-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.process_instances().len()),
    },
];
