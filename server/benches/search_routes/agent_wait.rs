//! `agent_wait` family routes (handlers in `server/src/search/agent_wait.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, full_load};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchAgentInstances",
        method: "POST",
        path: "/agent-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.agent_instances().len()),
    },
    SearchRoute {
        operation_id: "searchElementInstanceWaitStates",
        method: "POST",
        path: "/element-instances/wait-states/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.element_instances().len() + s.jobs().len()),
    },
];
