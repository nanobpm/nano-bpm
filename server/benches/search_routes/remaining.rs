//! `remaining` family routes (handlers in `server/src/search/remaining.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, full_load};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchAgentInstanceHistory",
        method: "POST",
        path: "/agent-instances/{agentInstanceKey}/history/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.agent_instances().len()),
    },
    SearchRoute {
        operation_id: "searchAuditLogs",
        method: "POST",
        path: "/audit-logs/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.audit_logs().len()),
    },
    SearchRoute {
        operation_id: "searchBatchOperationItems",
        method: "POST",
        path: "/batch-operation-items/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.process_instances().len()),
    },
    SearchRoute {
        operation_id: "searchBatchOperations",
        method: "POST",
        path: "/batch-operations/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.process_instances().len()),
    },
    SearchRoute {
        operation_id: "searchClusterVariables",
        method: "POST",
        path: "/cluster-variables/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.variables().len()),
    },
    SearchRoute {
        operation_id: "searchIncidents",
        method: "POST",
        path: "/incidents/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.incidents().len()),
    },
    SearchRoute {
        operation_id: "searchResources",
        method: "POST",
        path: "/resources/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.resources_meta().len()),
    },
    SearchRoute {
        operation_id: "searchUserTaskAuditLogs",
        method: "POST",
        path: "/user-tasks/{userTaskKey}/audit-logs/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.audit_logs().len()),
    },
    SearchRoute {
        operation_id: "searchUserTasks",
        method: "POST",
        path: "/user-tasks/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.user_tasks().len()),
    },
    SearchRoute {
        operation_id: "searchVariables",
        method: "POST",
        path: "/variables/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.variables().len()),
    },
];
