//! `remaining` family routes (handlers in `server/src/search/remaining.rs`); see `mod.rs`.
//!
//! Probes run the read(s) the handler issues today (unbounded loaders for
//! unmigrated routes).

use super::{SEARCH_BUDGET_MS, SearchRoute, fixture_keys, full_load, outcome, unbenchmarked};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchAgentInstanceHistory",
        method: "POST",
        path: "/agent-instances/{agentInstanceKey}/history/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // The handler's per-agent history read (`try_agent_history_of`, the
        // COMMITTED default of `agent_history_commit_statuses`).
        probe: |s| {
            // Count the rows inside the pipeline's single fetch, so the timed
            // probe issues exactly the handler's one read.
            let mut scanned = 0;
            let rows = nanobpmn_search::agent::search_agent_instance_history(
                fixture_keys::AGENT_INSTANCE,
                None,
                |agent, statuses| {
                    let read = s.try_agent_history_of(agent, statuses);
                    if let Ok(rows) = &read {
                        scanned = rows.len();
                    }
                    read
                },
            )
            .expect("agent history search over the fixture")
            .items
            .len();
            outcome(scanned, rows)
        },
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
        // Read from a store the `ReadStore` fixture does not build.
        probe: unbenchmarked,
    },
    SearchRoute {
        operation_id: "searchBatchOperations",
        method: "POST",
        path: "/batch-operations/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // Read from a store the `ReadStore` fixture does not build.
        probe: unbenchmarked,
    },
    SearchRoute {
        operation_id: "searchClusterVariables",
        method: "POST",
        path: "/cluster-variables/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // Read from a store the `ReadStore` fixture does not build.
        probe: unbenchmarked,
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
        // The handler's task-scoped, indexed audit-log read.
        probe: |s| {
            let rows = s.audit_logs_for_user_task(fixture_keys::USER_TASK).len();
            outcome(rows, rows)
        },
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
