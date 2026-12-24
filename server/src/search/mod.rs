//! Per-family search route handlers (ADR 0073, epic #3641).
//!
//! Every search/list REST handler lives in exactly one family module below, so
//! a family's migration onto the read-model query layer
//! (`nanobpmn_read_model::query`) edits only its own module and never
//! `main.rs`. `main.rs` declares this module and the generated API trait impl
//! (`stub_impls.rs`) dispatches to the `*_impl` methods, which are inherent
//! `impl ServerImpl` blocks defined here.
//!
//! Handler-to-family table (the authoritative copy is ADR 0073,
//! `docs/adr/0073-declarative-read-model-query-layer.md`; keep them in step):
//!
//! | module | handlers |
//! |---|---|
//! | [`jobs`] | `search_jobs_impl` |
//! | [`message_subscriptions`] | `search_message_subscriptions_impl`, `search_correlated_message_subscriptions_impl`, `matched_message_subscriptions` |
//! | [`decisions`] | `search_decision_instances_impl`, `search_decision_definitions_impl`, `search_decision_requirements_impl` |
//! | [`process`] | `search_process_instances_impl`, `search_process_definitions_impl` |
//! | [`element_instances`] | `search_element_instances_impl`, `search_element_instance_incidents_impl` (all cfg variants), `get_process_definition_statistics_impl`, `get_process_instance_statistics_impl` (flow-node statistics) |
//! | [`remaining`] | `search_incidents_impl`, `search_user_tasks_impl`, `search_variables_impl`, `search_resources_impl`, `search_cluster_variables_impl`, `search_audit_logs_impl`, `search_user_task_audit_logs_impl`, `search_agent_instance_history_impl`, `search_batch_operations_impl`, `search_batch_operation_items_impl` |
//! | [`agent_wait`] | `search_agent_instances_impl`, `search_element_instance_wait_states_impl`, `collect_wait_states` |
//!
//! Non-search loader callers (batch operations, instance collection,
//! get-by-key, incident resolution, the job/process statistics routes other
//! than the flow-node ones) deliberately stay where they are.

pub(crate) mod agent_wait;
pub(crate) mod decisions;
pub(crate) mod element_instances;
pub(crate) mod jobs;
pub(crate) mod message_subscriptions;
pub(crate) mod process;
pub(crate) mod remaining;

/// Env key of the slow-query alert threshold, in milliseconds: a search
/// route query at or above it logs a WARN with the route and the plan.
pub(crate) const SLOW_QUERY_WARN_MS_ENV: &str = "NANOBPMN_SLOW_QUERY_WARN_MS";

/// Slow-query threshold used when [`SLOW_QUERY_WARN_MS_ENV`] is unset or
/// invalid.
pub(crate) const DEFAULT_SLOW_QUERY_WARN_MS: u64 = 500;

/// Parses the threshold: a non-negative integer number of milliseconds,
/// else [`DEFAULT_SLOW_QUERY_WARN_MS`]. `0` warns on every query.
pub(crate) fn parse_slow_query_warn_ms(raw: Option<&str>) -> std::time::Duration {
    let ms = raw
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SLOW_QUERY_WARN_MS);
    std::time::Duration::from_millis(ms)
}

/// The configured slow-query threshold, read once per process.
pub(crate) fn slow_query_warn_threshold() -> std::time::Duration {
    static THRESHOLD: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        parse_slow_query_warn_ms(std::env::var(SLOW_QUERY_WARN_MS_ENV).ok().as_deref())
    })
}

/// The slow-query WARN line for one query, or `None` below `threshold`.
pub(crate) fn slow_query_warning(
    route: &str,
    stats: &nanobpmn_read_model::query::QueryStats,
    elapsed: std::time::Duration,
    threshold: std::time::Duration,
) -> Option<String> {
    if elapsed < threshold {
        return None;
    }
    let plan = if stats.plan.is_empty() {
        "<not captured>".to_owned()
    } else {
        stats.plan.join(" | ")
    };
    Some(format!(
        "slow search query: route={route} elapsed_ms={} threshold_ms={} rows_scanned={} \
         vm_steps={} fullscan_steps={} rows_returned={} statements={} residual_predicates={} \
         plan={plan}",
        elapsed.as_millis(),
        threshold.as_millis(),
        stats.rows_scanned,
        stats.vm_steps,
        stats.fullscan_steps,
        stats.rows_returned,
        stats.statements,
        stats.residual_predicates,
    ))
}

/// Records one search route query: the per-route rows-scanned / rows-returned
/// / latency metrics, and a WARN carrying route and plan when it took at least
/// the configured threshold. Every family handler that runs a query-layer read
/// calls this with its route (the operation id) and the layer's
/// [`QueryStats`](nanobpmn_read_model::query::QueryStats).
pub(crate) fn observe_query(
    route: &str,
    stats: &nanobpmn_read_model::query::QueryStats,
    elapsed: std::time::Duration,
) {
    crate::metrics::observe_search_query(
        route,
        stats.rows_scanned,
        stats.rows_returned,
        elapsed.as_secs_f64(),
    );
    if let Some(line) = slow_query_warning(route, stats, elapsed, slow_query_warn_threshold()) {
        tracing::warn!(route, "{line}");
    }
}

/// Every family module's source, for the source-scanning guards
/// (`bare_spawn_caller_guard`, `no_direct_engine_apply_guard`): handler code
/// moved out of `main.rs` must stay under the same guards.
#[cfg(test)]
pub(crate) const FAMILY_SOURCES: &[(&str, &str)] = &[
    ("agent_wait.rs", include_str!("agent_wait.rs")),
    ("decisions.rs", include_str!("decisions.rs")),
    ("element_instances.rs", include_str!("element_instances.rs")),
    ("jobs.rs", include_str!("jobs.rs")),
    (
        "message_subscriptions.rs",
        include_str!("message_subscriptions.rs"),
    ),
    ("process.rs", include_str!("process.rs")),
    ("remaining.rs", include_str!("remaining.rs")),
];

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nanobpmn_read_model::query::QueryStats;

    fn stats() -> QueryStats {
        QueryStats {
            rows_scanned: 21,
            vm_steps: 4_000,
            fullscan_steps: 300,
            rows_returned: 20,
            statements: 1,
            residual_predicates: 0,
            plan: vec!["SEARCH jobs USING INDEX idx (state=?)".to_owned()],
        }
    }

    #[test]
    fn slow_query_threshold_parses_env_with_default() {
        assert_eq!(
            super::parse_slow_query_warn_ms(None),
            Duration::from_millis(500)
        );
        assert_eq!(
            super::parse_slow_query_warn_ms(Some(" 250 ")),
            Duration::from_millis(250)
        );
        assert_eq!(super::parse_slow_query_warn_ms(Some("0")), Duration::ZERO);
        assert_eq!(
            super::parse_slow_query_warn_ms(Some("-1")),
            Duration::from_millis(500)
        );
        assert_eq!(
            super::parse_slow_query_warn_ms(Some("x")),
            Duration::from_millis(500)
        );
    }

    #[test]
    fn slow_query_warning_fires_at_threshold_and_carries_route_and_plan() {
        let t = Duration::from_millis(100);
        assert_eq!(
            super::slow_query_warning("searchJobs", &stats(), Duration::from_millis(99), t),
            None
        );
        let line = super::slow_query_warning("searchJobs", &stats(), t, t).unwrap();
        assert!(line.contains("route=searchJobs"), "{line}");
        assert!(
            line.contains("plan=SEARCH jobs USING INDEX idx (state=?)"),
            "{line}"
        );
        assert!(
            line.contains("rows_scanned=21 vm_steps=4000 fullscan_steps=300 rows_returned=20"),
            "{line}"
        );
        let no_plan = QueryStats {
            plan: vec![],
            ..stats()
        };
        let line = super::slow_query_warning("r", &no_plan, t, t).unwrap();
        assert!(line.contains("plan=<not captured>"), "{line}");
    }

    #[test]
    fn observe_query_records_per_route_rows_scanned_and_returned() {
        let route = "testObserveQueryRoute";
        let before = crate::metrics::search_query_totals(route);
        super::observe_query(route, &stats(), Duration::from_millis(1));
        let after = crate::metrics::search_query_totals(route);
        assert_eq!(after.0 - before.0, 21);
        assert_eq!(after.1 - before.1, 20);
        assert_eq!(after.2 - before.2, 1);
    }

    /// `FAMILY_SOURCES` lists exactly the modules on disk, so a new family
    /// file cannot slip past the source-scanning guards.
    #[test]
    fn family_sources_cover_every_module_file() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/search");
        let mut on_disk: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".rs") && n != "mod.rs")
            .collect();
        on_disk.sort();
        let listed: Vec<String> = super::FAMILY_SOURCES
            .iter()
            .map(|(n, _)| (*n).to_owned())
            .collect();
        assert_eq!(listed, on_disk);
    }
}
