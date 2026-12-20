//! `decisions` family routes (handlers in `server/src/search/decisions.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, full_load};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchDecisionDefinitions",
        method: "POST",
        path: "/decision-definitions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.decision_definitions().len()),
    },
    SearchRoute {
        operation_id: "searchDecisionInstances",
        method: "POST",
        path: "/decision-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.decision_instances().len()),
    },
    SearchRoute {
        operation_id: "searchDecisionRequirements",
        method: "POST",
        path: "/decision-requirements/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.decision_requirements().len()),
    },
];
