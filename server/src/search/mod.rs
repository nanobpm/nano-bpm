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

use nanobpmn_read_model::hold;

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

/// The slow-query WARN line for one search, or `None` below `threshold`.
/// `wait_ms` is the part of `elapsed_ms` spent queued for a permit, a worker,
/// a connection or a lock, `query_ms` the rest (#4392).
pub(crate) fn slow_query_warning(
    route: &str,
    stats: &nanobpmn_read_model::query::QueryStats,
    waited: std::time::Duration,
    waited_for: Option<&str>,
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
        "slow search query: route={route} elapsed_ms={} wait_ms={} query_ms={} \
         longest_wait=\"{}\" threshold_ms={} rows_scanned={} \
         vm_steps={} fullscan_steps={} rows_returned={} statements={} residual_predicates={} \
         plan={plan}",
        elapsed.as_millis(),
        waited.min(elapsed).as_millis(),
        elapsed.saturating_sub(waited).as_millis(),
        waited_for.unwrap_or("<none>"),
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
/// / latency metrics. Inside [`observe_route`] the statistics go to its slow
/// line; a caller outside it gets the WARN here, with no wait measured. Every family handler that runs a query-layer read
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
    if let Some(recorder) = hold::current() {
        recorder.add_stats(stats);
        return;
    }
    let threshold = slow_query_warn_threshold();
    if let Some(line) = slow_query_warning(
        route,
        stats,
        std::time::Duration::ZERO,
        None,
        elapsed,
        threshold,
    ) {
        tracing::warn!(route, "{line}");
    }
}

/// Blocking workers whole-table (scan) fallbacks may occupy at once: the
/// read model's scan pool size, so admitted scans never queue for a scan
/// connection on a blocking worker (#4392).
pub(crate) static SCAN_PERMITS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(nanobpmn_read_model::query::conn::SCAN_POOL_SIZE);

/// Runs a synchronous whole-table read on a blocking worker, after awaiting a
/// [`SCAN_PERMITS`] permit ([`admitted_blocking`]).
pub(crate) async fn scan_blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ()> {
    scan_blocking_with(&SCAN_PERMITS, f).await
}

/// Runs a synchronous read on a blocking worker: under scan admission
/// ([`scan_blocking`]) unless `selective` says an index narrows it to a few
/// rows, which take an indexed reader and need no scan permit (#4392). Pass
/// the read model's own decision (`RowPushdown::is_selective`), so admission
/// and connection choice cannot drift.
pub(crate) async fn read_blocking<T: Send + 'static>(
    selective: bool,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ()> {
    read_blocking_with(&SCAN_PERMITS, selective, f).await
}

async fn read_blocking_with<T: Send + 'static>(
    permits: &'static tokio::sync::Semaphore,
    selective: bool,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ()> {
    if !selective {
        return scan_blocking_with(permits, f).await;
    }
    tokio::task::spawn_blocking(hold::propagate(f))
        .await
        .map_err(|_| ())
}

async fn scan_blocking_with<T: Send + 'static>(
    permits: &'static tokio::sync::Semaphore,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ()> {
    admitted_blocking(permits, "a scan permit", f).await
}

/// Runs the synchronous read `f` on a blocking worker, after awaiting one of
/// `permits` (reported as `what`). The permit moves into the closure, so a
/// cancelled caller holds it until the blocking work really ends.
pub(crate) async fn admitted_blocking<T: Send + 'static>(
    permits: &'static tokio::sync::Semaphore,
    what: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ()> {
    let permit = hold::waiting_for(what, permits.acquire())
        .await
        .map_err(|_| ())?;
    tokio::task::spawn_blocking(hold::propagate(move || {
        let _permit = permit;
        f()
    }))
    .await
    .map_err(|_| ())
}

/// Runs one search route's handler and logs a WARN when it took at least the
/// slow-query threshold, telling the time it waited from the time it worked
/// (#4392). The generated `stub_impls` wrap every search route in it, and the MCP
/// tools their direct calls, so a
/// route that never reports query statistics (some in-memory fallbacks) is
/// covered too; its counters are then all zero.
pub(crate) async fn observe_route<F: std::future::Future>(route: &str, handler: F) -> F::Output {
    let started = std::time::Instant::now();
    let recorder = hold::WaitRecorder::new(route);
    let out = recorded(&recorder, handler).await;
    if let Some(line) = route_warning(
        route,
        &recorder,
        started.elapsed(),
        slow_query_warn_threshold(),
    ) {
        tracing::warn!(route, "{line}");
    }
    out
}

/// Polls `fut` with `recorder` current. The task may move between threads, so
/// the recorder is entered for each poll, not once.
async fn recorded<F: std::future::Future>(
    recorder: &std::sync::Arc<hold::WaitRecorder>,
    fut: F,
) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    std::future::poll_fn(|cx| {
        let _entered = recorder.enter();
        fut.as_mut().poll(cx)
    })
    .await
}

fn route_warning(
    route: &str,
    recorder: &hold::WaitRecorder,
    elapsed: std::time::Duration,
    threshold: std::time::Duration,
) -> Option<String> {
    slow_query_warning(
        route,
        &recorder.stats().unwrap_or_default(),
        recorder.waited(),
        recorder.longest_wait().as_deref(),
        elapsed,
        threshold,
    )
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
#[path = "tests/pinned_walk.rs"]
mod pinned_walk_tests;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nanobpmn_read_model::query::QueryStats;

    /// A scan queued for admission occupies no blocking worker, so unrelated
    /// blocking work still runs while every scan permit is taken (#4392).
    #[test]
    fn a_queued_scan_does_not_occupy_a_blocking_worker() {
        static PERMITS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let held = PERMITS.acquire().await.unwrap();
            let queued = tokio::spawn(super::scan_blocking_with(&PERMITS, || 7));
            tokio::task::yield_now().await;
            let other =
                tokio::time::timeout(Duration::from_secs(5), tokio::task::spawn_blocking(|| 1))
                    .await;
            assert!(
                matches!(other, Ok(Ok(1))),
                "unrelated blocking work stalled"
            );
            assert!(!queued.is_finished());
            drop(held);
            assert_eq!(queued.await.unwrap(), Ok(7));
        });
    }

    /// A point lookup the read model serves from an indexed reader runs
    /// while every scan permit is taken; a non-selective read still queues
    /// for one (#4392).
    #[tokio::test]
    async fn a_selective_read_skips_scan_admission() {
        static PERMITS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let held = PERMITS.acquire().await.unwrap();
        let point = tokio::time::timeout(
            Duration::from_secs(5),
            super::read_blocking_with(&PERMITS, true, || 1),
        )
        .await;
        assert_eq!(point, Ok(Ok(1)), "a point lookup waited for scan admission");
        let scan = tokio::spawn(super::read_blocking_with(&PERMITS, false, || 2));
        tokio::task::yield_now().await;
        assert!(!scan.is_finished(), "a scan bypassed admission");
        drop(held);
        assert_eq!(scan.await.unwrap(), Ok(2));
    }

    fn stats() -> QueryStats {
        QueryStats {
            rows_scanned: 21,
            vm_steps: 4_000,
            planning_steps: 0,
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
            super::slow_query_warning(
                "searchJobs",
                &stats(),
                Duration::ZERO,
                None,
                Duration::from_millis(99),
                t
            ),
            None
        );
        let line =
            super::slow_query_warning("searchJobs", &stats(), Duration::ZERO, None, t, t).unwrap();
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
        let line = super::slow_query_warning("r", &no_plan, Duration::ZERO, None, t, t).unwrap();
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

    /// #4392: the slow line of a route tells the time it queued from the time
    /// it worked, and names what it queued for, across the async handler and
    /// the blocking worker it moves to.
    #[tokio::test]
    async fn a_route_line_separates_waiting_from_working() {
        use nanobpmn_read_model::hold;
        let recorder = hold::WaitRecorder::new("r");
        super::recorded(&recorder, async {
            tokio::task::yield_now().await;
            let job = hold::propagate(|| {
                let current = hold::current().unwrap();
                current.add_wait(
                    "shared connection (held by store.rs:1)",
                    Duration::from_secs(27),
                );
                super::observe_query("r", &stats(), Duration::from_secs(28));
            });
            tokio::task::spawn_blocking(job).await.unwrap();
        })
        .await;
        assert!(hold::current().is_none());
        let t = Duration::from_millis(500);
        // Queueing for the worker adds a little real time to the 27 s.
        let waited = recorder.waited();
        let elapsed = waited + Duration::from_secs(1);
        let line = super::route_warning("r", &recorder, elapsed, t).unwrap();
        for part in [
            format!("wait_ms={} ", waited.as_millis()),
            "longest_wait=\"shared connection (held by store.rs:1)\"".to_owned(),
            format!("rows_scanned={}", stats().rows_scanned),
        ] {
            assert!(line.contains(&part), "missing {part:?} in {line}");
        }
        assert!(line.contains("query_ms=1000 "), "{line}");
        assert_eq!(super::route_warning("r", &recorder, t / 2, t), None);
    }

    /// Every implemented search route goes through [`super::observe_route`].
    #[test]
    fn every_search_route_is_observed() {
        let src = include_str!("../stub_impls.rs");
        let mut observed = 0;
        for method in src.split("    async fn ").skip(1) {
            let name = method.split('(').next().unwrap_or_default();
            // The identity searches answer from the engine's identity state,
            // never from the read model.
            let identity = method.contains("identity_api::");
            let implemented = method.contains("_impl(");
            if name.starts_with("search_") && implemented && !identity {
                assert!(method.contains("observe_route("), "{name} is not observed");
                observed += 1;
            }
        }
        assert!(observed >= 20, "only {observed} search routes found");
    }
}
