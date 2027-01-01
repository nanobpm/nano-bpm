//! `remaining` family routes (handlers in `server/src/search/remaining.rs`); see `mod.rs`.
//!
//! Probes run the read(s) the handler issues today (unbounded loaders for
//! unmigrated routes).

use super::{PAGE, SEARCH_BUDGET_MS, SearchRoute, fixture_keys, outcome, unbenchmarked};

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
        expected_over_budget: false,
        // The handler's query-layer reads (`search::remaining::audit_logs_layer`):
        // the capped key-only count, the first page's keys, then that page's
        // rows only.
        probe: |s| {
            use nanobpmn_read_model::query::resources::remaining::AUDIT_LOGS;
            use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget};
            const TOTAL_CAP: usize = 10_000;
            let read = |limit: usize| {
                s.select_keys(
                    &AUDIT_LOGS,
                    &QuerySpec {
                        predicates: Vec::new(),
                        limit,
                        ..QuerySpec::default()
                    },
                    ReadOptions {
                        budget: RowBudget(limit + 2),
                        explain: false,
                        split: None,
                    },
                    &mut |_, _, _| Ok(true),
                )
                .expect("audit-log keys over the fixture")
            };
            let (_, count) = read(TOTAL_CAP);
            let (page, stats) = read(PAGE as usize);
            let keys: Vec<u64> = page.items.iter().map(|k| *k as u64).collect();
            let rows = s.audit_logs_by_keys(&keys);
            outcome(
                (count.rows_scanned + stats.rows_scanned) as usize + rows.len(),
                rows.len(),
            )
        },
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
        expected_over_budget: false,
        // The handler's query-layer reads (`search::remaining::incidents_layer`):
        // the capped key-only count, the first page's keys, then that page's
        // rows only.
        probe: |s| {
            use nanobpmn_read_model::RowPushdown;
            use nanobpmn_read_model::query::resources::remaining::INCIDENTS;
            use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget};
            const TOTAL_CAP: usize = 10_000;
            let read = |limit: usize| {
                s.select_keys(
                    &INCIDENTS,
                    &QuerySpec {
                        limit,
                        ..QuerySpec::default()
                    },
                    ReadOptions {
                        budget: RowBudget(limit + 2),
                        explain: false,
                        split: None,
                    },
                    &mut |_, _, _| Ok(true),
                )
                .expect("incident keys over the fixture")
            };
            let (_, count) = read(TOTAL_CAP);
            let (page, stats) = read(PAGE as usize);
            let rows = s.incidents_matching(&RowPushdown {
                keys: Some(page.items.iter().map(|k| *k as u64).collect()),
                ..RowPushdown::default()
            });
            outcome(
                (count.rows_scanned + stats.rows_scanned) as usize + rows.len(),
                rows.len(),
            )
        },
    },
    SearchRoute {
        operation_id: "searchResources",
        method: "POST",
        path: "/resources/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        // The handler's query-layer reads (`search::remaining::resources_layer`):
        // the capped key-only count, the first page's keys, then that page's
        // rows only.
        probe: |s| {
            use nanobpmn_read_model::query::resources::remaining::RESOURCE_META;
            use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget};
            const TOTAL_CAP: usize = 10_000;
            let read = |limit: usize| {
                s.select_keys(
                    &RESOURCE_META,
                    &QuerySpec {
                        predicates: Vec::new(),
                        limit,
                        ..QuerySpec::default()
                    },
                    ReadOptions {
                        budget: RowBudget(limit + 2),
                        explain: false,
                        split: None,
                    },
                    &mut |_, _, _| Ok(true),
                )
                .expect("resource keys over the fixture")
            };
            let (_, count) = read(TOTAL_CAP);
            let (page, stats) = read(PAGE as usize);
            let keys: Vec<u64> = page.items.iter().map(|k| *k as u64).collect();
            let rows = s.resources_meta_by_keys(&keys);
            outcome(
                (count.rows_scanned + stats.rows_scanned) as usize + rows.len(),
                rows.len(),
            )
        },
    },
    SearchRoute {
        operation_id: "searchUserTaskAuditLogs",
        method: "POST",
        path: "/user-tasks/{userTaskKey}/audit-logs/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        // The handler's query-layer reads (`search::remaining::audit_logs_layer`)
        // for the path's user task: count, page keys, page rows.
        probe: |s| {
            use nanobpmn_read_model::query::resources::remaining::AUDIT_LOGS;
            use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget};
            const TOTAL_CAP: usize = 10_000;
            let read = |limit: usize| {
                s.select_keys(
                    &AUDIT_LOGS,
                    &QuerySpec {
                        predicates: vec![nanobpmn_read_model::query::Predicate::new(
                            "userTaskKey",
                            nanobpmn_read_model::query::Op::Eq,
                            vec![nanobpmn_read_model::query::Value::Int(
                                fixture_keys::USER_TASK as i64,
                            )],
                        )],
                        limit,
                        ..QuerySpec::default()
                    },
                    ReadOptions {
                        budget: RowBudget(limit + 2),
                        explain: false,
                        split: None,
                    },
                    &mut |_, _, _| Ok(true),
                )
                .expect("audit-log keys over the fixture")
            };
            let (_, count) = read(TOTAL_CAP);
            let (page, stats) = read(PAGE as usize);
            let keys: Vec<u64> = page.items.iter().map(|k| *k as u64).collect();
            let rows = s.audit_logs_by_keys(&keys);
            outcome(
                (count.rows_scanned + stats.rows_scanned) as usize + rows.len(),
                rows.len(),
            )
        },
    },
    SearchRoute {
        operation_id: "searchUserTasks",
        method: "POST",
        path: "/user-tasks/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        // The handler's query-layer reads (`search::remaining::user_tasks_layer`):
        // the capped key-only count, the first page's keys, then that page's
        // rows only.
        probe: |s| {
            use nanobpmn_read_model::RowPushdown;
            use nanobpmn_read_model::query::resources::remaining::USER_TASKS;
            use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget};
            const TOTAL_CAP: usize = 10_000;
            let read = |limit: usize| {
                s.select_keys(
                    &USER_TASKS,
                    &QuerySpec {
                        limit,
                        ..QuerySpec::default()
                    },
                    ReadOptions {
                        budget: RowBudget(limit + 2),
                        explain: false,
                        split: None,
                    },
                    &mut |_, _, _| Ok(true),
                )
                .expect("user task keys over the fixture")
            };
            let (_, count) = read(TOTAL_CAP);
            let (page, stats) = read(PAGE as usize);
            let rows = s.user_tasks_matching(&RowPushdown {
                keys: Some(page.items.iter().map(|k| *k as u64).collect()),
                ..RowPushdown::default()
            });
            outcome(
                (count.rows_scanned + stats.rows_scanned) as usize + rows.len(),
                rows.len(),
            )
        },
    },
    SearchRoute {
        operation_id: "searchVariables",
        method: "POST",
        path: "/variables/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        // The handler's query-layer reads (`search::remaining::variables_layer`):
        // the capped key-only count, the first page's keys, then that page's
        // rows only.
        probe: |s| {
            use nanobpmn_read_model::VariablePushdown;
            use nanobpmn_read_model::query::resources::remaining::VARIABLES;
            use nanobpmn_read_model::query::{QuerySpec, ReadOptions, RowBudget};
            const TOTAL_CAP: usize = 10_000;
            let read = |limit: usize| {
                s.select_keys(
                    &VARIABLES,
                    &QuerySpec {
                        limit,
                        ..QuerySpec::default()
                    },
                    ReadOptions {
                        budget: RowBudget(limit + 2),
                        explain: false,
                        split: None,
                    },
                    &mut |_, _, _| Ok(true),
                )
                .expect("variable keys over the fixture")
            };
            let (_, count) = read(TOTAL_CAP);
            let (page, stats) = read(PAGE as usize);
            let rows = s.variables_matching(&VariablePushdown {
                keys: Some(page.items.iter().map(|k| *k as u64).collect()),
                ..VariablePushdown::default()
            });
            outcome(
                (count.rows_scanned + stats.rows_scanned) as usize + rows.len(),
                rows.len(),
            )
        },
    },
];
