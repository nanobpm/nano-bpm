//! Handler-level search-route benchmark (#3947).
//!
//! The `search_route_bench` target (`server/benches/`) re-issues the
//! query-layer reads a handler uses against the nwf-scale `ReadStore`
//! fixture. The server package has no lib target, so a bench target cannot
//! reach the handlers on [`ServerImpl`]. This in-crate module closes that gap:
//! it builds a real [`ServerImpl`] whose read model is the fixture
//! (`read-model/benches/fixture/`, shared by path) and sends real REST request
//! bodies (filters, `after` / `before` cursor pages) through the `*_impl`
//! handlers, so request-to-`QuerySpec` translation, permit and blocking-pool
//! scheduling and response mapping are all inside the timed region.
//!
//! * [`handler_shapes_walk_real_pages`] runs every shape on the smoke fixture
//!   on every `cargo test` run: each must return rows, reach its `after` page
//!   and walk `before` back to the first page. No latency is asserted there.
//! * [`search_handler_bench`] (`#[ignore]`d; run by
//!   `make bench-search-routes`) builds the fixture at
//!   `NANOBPMN_BENCH_SCALE` (default nwf scale), checks each shape's median
//!   against its budget alone, then again while every shape loops
//!   concurrently as background load, under the same
//!   `NANOBPMN_BENCH_DEADLINE_S` watchdog as the query-layer bench.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value as J, json};

use super::*;

/// The nwf-scale fixture, shared by path with the `search_route_bench` target.
#[path = "../../read-model/benches/fixture/mod.rs"]
pub(crate) mod fixture;

/// Budget of one shape (all of its page requests) at nwf scale; the same
/// per-route budget the query-layer benchmark uses.
const SEARCH_BUDGET_MS: u64 = 250;

/// Timed runs per shape; the median is compared with the budget.
const ITERATIONS: usize = 3;

/// One realistic request walk through a real handler.
#[derive(Clone, Copy)]
struct HandlerShape {
    name: &'static str,
    route: Route,
    /// The request `filter` (and optional `sort`), without `page`.
    query: fn() -> J,
}

#[derive(Clone, Copy)]
enum Route {
    Jobs,
    ElementInstances,
    ProcessInstances,
}

const SHAPES: &[HandlerShape] = &[
    HandlerShape {
        name: "searchJobs[type+state, after, before]",
        route: Route::Jobs,
        query: || {
            json!({ "filter": {
                "type": format!("job-type-{}", 3 % fixture::JOB_TYPES),
                "state": "COMPLETED",
            }})
        },
    },
    HandlerShape {
        name: "searchElementInstances[type+state, after, before]",
        route: Route::ElementInstances,
        query: || json!({ "filter": { "type": "SERVICE_TASK", "state": "COMPLETED" } }),
    },
    HandlerShape {
        name: "searchProcessInstances[state, after, before]",
        route: Route::ProcessInstances,
        query: || json!({ "filter": { "state": "COMPLETED" } }),
    },
];

/// Page size: the REST default at nwf scale; on the smoke fixture small
/// enough that every filter spans several pages.
fn page_size(scale: &fixture::Scale) -> u64 {
    if *scale == fixture::Scale::SMOKE {
        10
    } else {
        100
    }
}

/// Deserializes `body` as the route's request model (exactly as the REST
/// layer does), calls its handler and returns the 200 result as JSON.
async fn call(server: &ServerImpl, route: Route, body: J) -> Result<J, String> {
    fn ok<T: serde::Serialize>(r: T) -> Result<J, String> {
        serde_json::to_value(r).map_err(|e| format!("response mapping: {e}"))
    }
    let bad = |what: &dyn std::fmt::Debug| Err(format!("non-200 response: {what:?}"));
    match route {
        Route::Jobs => {
            use apis::job::SearchJobsResponse as R;
            let q = serde_json::from_value(body).map_err(|e| format!("request: {e}"))?;
            match server.search_jobs_impl(&Some(q)).await {
                Ok(R::Status200_TheJobSearchResult(r)) => ok(r),
                other => bad(&other),
            }
        }
        Route::ElementInstances => {
            use apis::element_instance::SearchElementInstancesResponse as R;
            let q = serde_json::from_value(body).map_err(|e| format!("request: {e}"))?;
            match server.search_element_instances_impl(&Some(q)).await {
                Ok(R::Status200_TheElementInstanceSearchResult(r)) => ok(r),
                other => bad(&other),
            }
        }
        Route::ProcessInstances => {
            use apis::process_instance::SearchProcessInstancesResponse as R;
            let q = serde_json::from_value(body).map_err(|e| format!("request: {e}"))?;
            match server.search_process_instances_impl(&Some(q)).await {
                Ok(R::Status200_TheProcessInstanceSearchResult(r)) => ok(r),
                other => bad(&other),
            }
        }
    }
}

fn items(r: &J) -> Vec<J> {
    r["items"].as_array().cloned().unwrap_or_default()
}

fn cursor(r: &J, field: &str) -> Option<String> {
    r["page"][field].as_str().map(str::to_owned)
}

/// Runs one shape: the first page, the `after` page from its `endCursor`,
/// then the `before` page from the second page's `startCursor`, which must
/// equal the first page. Returns the rows the walk returned.
async fn walk(server: &ServerImpl, shape: &HandlerShape, limit: u64) -> Result<usize, String> {
    let page = |p: J| {
        let mut body = (shape.query)();
        body["page"] = p;
        body
    };
    let first = call(server, shape.route, page(json!({ "limit": limit }))).await?;
    let first_items = items(&first);
    if first_items.len() as u64 != limit {
        return Err(format!(
            "first page returned {} of {limit} rows: filter matched a single page",
            first_items.len()
        ));
    }
    let end = cursor(&first, "endCursor").ok_or("first page issued no endCursor")?;
    let second = call(
        server,
        shape.route,
        page(json!({ "limit": limit, "after": end })),
    )
    .await?;
    let second_items = items(&second);
    if second_items.is_empty() {
        return Err("after page returned no rows".into());
    }
    if second_items.first() == first_items.first() {
        return Err("after page repeated the first page".into());
    }
    let start = cursor(&second, "startCursor").ok_or("after page issued no startCursor")?;
    let back = call(
        server,
        shape.route,
        page(json!({ "limit": limit, "before": start })),
    )
    .await?;
    if items(&back) != first_items {
        return Err("before page did not return the first page".into());
    }
    Ok(first_items.len() + second_items.len() + first_items.len())
}

/// A [`ServerImpl`] whose single read-model shard is the fixture at `scale`.
fn fixture_server(dir: &std::path::Path, scale: &fixture::Scale) -> ServerImpl {
    let store = fixture::build(&dir.join("read-model.db"), scale).expect("fixture builds");
    let journal = Journal::in_memory();
    let model = ReadModel::from_shards(vec![(journal.partition_id(), Arc::new(store))]);
    build_server(vec![journal], Arc::new(model), cluster::Topology::single(1))
}

/// Every handler shape walks real pages on the smoke fixture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handler_shapes_walk_real_pages() {
    let dir = tempfile::tempdir().expect("tempdir");
    let scale = fixture::Scale::SMOKE;
    let server = fixture_server(dir.path(), &scale);
    for shape in SHAPES {
        let rows = walk(&server, shape, page_size(&scale))
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", shape.name));
        assert!(rows > 0, "{}", shape.name);
    }
}

async fn median(server: &ServerImpl, shape: &HandlerShape, limit: u64) -> Result<Duration, String> {
    let mut times = Vec::with_capacity(ITERATIONS);
    for _ in 0..ITERATIONS {
        let t = Instant::now();
        walk(server, shape, limit)
            .await
            .map_err(|e| format!("{}: {e}", shape.name))?;
        times.push(t.elapsed());
    }
    times.sort();
    Ok(times[ITERATIONS / 2])
}

/// Measures every shape and returns the failures (an error or a median over
/// budget), labelled with `context`.
async fn measure(server: &ServerImpl, limit: u64, context: &str) -> Vec<String> {
    let mut failures = Vec::new();
    for shape in SHAPES {
        match median(server, shape, limit).await {
            Ok(med) => {
                let over = med > Duration::from_millis(SEARCH_BUDGET_MS);
                println!(
                    "{context:<12} {:<52} {:>8}ms / {SEARCH_BUDGET_MS}ms  {}",
                    shape.name,
                    med.as_millis(),
                    if over { "OVER BUDGET" } else { "ok" }
                );
                if over {
                    failures.push(format!(
                        "{context}: {} median {med:?} > budget {SEARCH_BUDGET_MS}ms",
                        shape.name
                    ));
                }
            }
            Err(e) => failures.push(format!("{context}: {e}")),
        }
    }
    failures
}

/// The handler-level benchmark: every shape alone, then under the mixed
/// concurrent load of every shape looping on its own task. Run by
/// `make bench-search-routes`; bounded by a fixed iteration count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "nwf-scale benchmark: run with `make bench-search-routes`"]
async fn search_handler_bench() {
    // This phase runs in its own process, after the query-layer bench's
    // watchdog has gone, so it enforces the deadline itself, before the
    // fixture build and through load-task shutdown.
    fixture::spawn_watchdog(fixture::deadline());
    let scale = fixture::Scale::from_env();
    let dir = tempfile::tempdir().expect("tempdir");
    let t = Instant::now();
    let server = Arc::new(fixture_server(dir.path(), &scale));
    println!("handler fixture {scale:?} built in {:?}", t.elapsed());
    let limit = page_size(&scale);

    let mut failures = measure(&server, limit, "alone").await;

    let stop = Arc::new(AtomicBool::new(false));
    let mut loads = Vec::new();
    for shape in SHAPES {
        let (server, stop) = (Arc::clone(&server), Arc::clone(&stop));
        let begun = Arc::new(AtomicU64::new(0));
        let runs = Arc::clone(&begun);
        loads.push((
            begun,
            tokio::spawn(async move {
                loop {
                    runs.fetch_add(1, Ordering::SeqCst);
                    let r = walk(&server, shape, limit).await;
                    if r.is_err() || stop.load(Ordering::SeqCst) {
                        return r
                            .map(|_| ())
                            .map_err(|e| format!("load {}: {e}", shape.name));
                    }
                }
            }),
        ));
    }
    // Measure only once every background walk is executing.
    for (begun, _) in &loads {
        while begun.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    }
    failures.extend(measure(&server, limit, "under load").await);
    stop.store(true, Ordering::SeqCst);
    for (begun, handle) in loads {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => failures.push(e),
            Err(e) => failures.push(format!("load task: {e}")),
        }
        println!("background load ran {}x", begun.load(Ordering::SeqCst));
    }
    assert!(
        failures.is_empty(),
        "handler benchmark failed:\n{}",
        failures.join("\n")
    );
}
