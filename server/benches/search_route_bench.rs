//! nwf-scale search-route benchmark (epic #3641, ADR 0073 seam (e)).
//!
//! Builds the deterministic nwf-scale read-model fixture
//! (`read-model/benches/fixture/`), then:
//!
//! 1. runs every registered route's probe (`benches/search_routes/`) a fixed
//!    number of times and compares the median against the route's budget. A
//!    route over budget fails the run unless it is `expected_over_budget`
//!    (tracked, not failing — it still reads through an unbounded loader);
//! 2. the concurrent-load check: while the heaviest route (and each route in
//!    `LOAD_PROBES`) runs in a loop on
//!    another thread, every in-budget route and a keyed point read must still
//!    meet their budgets, so one heavy search cannot stall the other routes;
//! 3. the mixed concurrent-load check (#3843): the [`MIXED_LOAD`] heaviest
//!    benchmarked routes run together, each looping on its own thread, while
//!    the same in-budget routes and point read are measured, so latency that
//!    only appears when several heavy searches contend is caught too.
//!
//! Besides each route's unfiltered first page, the realistic request shapes
//! (`request_shapes/`: filters plus a `searchAfter` second page) are
//! budgeted alone and re-checked under every load. Shapes are required: a
//! read error, empty result or missed second page on any timed invocation
//! fails the run.
//!
//! Bounded for CI: a fixed iteration count, no retries, and a wall-clock
//! deadline (`NANOBPMN_BENCH_DEADLINE_S`, default 1800), enforced by a
//! watchdog thread that exits unsuccessfully even if a read blocks. A route
//! whose probe returns no rows (an unpopulated fixture table, or a read the
//! fixture cannot reach) is reported as unbenchmarked, never as in budget. `NANOBPMN_BENCH_SCALE=smoke` runs the same
//! checks on a tiny fixture.
//!
//! These probes re-issue the handlers' query-layer reads. The same fixture
//! driven through the real REST handlers (request models, `after`/`before`
//! pages, response mapping) is the in-crate `search_handler_bench`
//! (`server/src/search_handler_bench.rs`, #3947), which
//! `make bench-search-routes` runs after this target.
//!
//! Run: `cargo bench --manifest-path server/Cargo.toml --bench search_route_bench`
//! (or `make bench-search-routes`).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (benchmark)"
)]

#[path = "request_shapes/mod.rs"]
mod request_shapes;
#[path = "search_routes/mod.rs"]
mod search_routes;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nanobpmn_read_model::ReadStore;
use request_shapes::{RequestShape, SHAPES};
use search_routes::{FAMILIES, ProbeOutcome, SearchRoute, fixture};

/// Probe runs per route; the median is compared with the budget.
const ITERATIONS: usize = 3;

/// Budget of the keyed point read used as the always-in-budget control route.
const POINT_READ_BUDGET: Duration = Duration::from_millis(50);

fn deadline() -> Duration {
    let secs = std::env::var("NANOBPMN_BENCH_DEADLINE_S")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(1_800);
    Duration::from_secs(secs)
}

/// Enforces the deadline independently of the benchmark thread: a fixture
/// build, probe, point read or worker join that blocks can never return to
/// check a deadline itself, so a watchdog thread exits the process
/// unsuccessfully once it passes.
fn spawn_watchdog(limit: Duration) {
    std::thread::spawn(move || {
        std::thread::sleep(limit);
        eprintln!("FAIL deadline of {limit:?} exceeded (watchdog)");
        std::process::exit(1);
    });
}

fn median(route: &SearchRoute, store: &ReadStore) -> (Duration, ProbeOutcome) {
    median_of(route.probe, store)
}

fn median_of(probe: fn(&ReadStore) -> ProbeOutcome, store: &ReadStore) -> (Duration, ProbeOutcome) {
    let mut times = Vec::with_capacity(ITERATIONS);
    let mut outcome = ProbeOutcome::default();
    for _ in 0..ITERATIONS {
        let t = Instant::now();
        outcome = probe(store);
        times.push(t.elapsed());
    }
    times.sort();
    (times[ITERATIONS / 2], outcome)
}

/// Median of a required request shape. Every timed invocation must succeed:
/// an `Err` (read error, empty result, missed continuation) is a failure.
fn shape_median(
    shape: &RequestShape,
    store: &ReadStore,
) -> Result<(Duration, ProbeOutcome), String> {
    let mut times = Vec::with_capacity(ITERATIONS);
    let mut outcome = ProbeOutcome::default();
    for _ in 0..ITERATIONS {
        let t = Instant::now();
        outcome = (shape.probe)(store).map_err(|e| format!("{}: {e}", shape.name))?;
        times.push(t.elapsed());
    }
    times.sort();
    Ok((times[ITERATIONS / 2], outcome))
}

/// A keyed point read through the request-path accessor
/// (`ReadStore::element_instance`): the cheapest route shape, which must stay
/// within budget whatever else runs. It shares the connection the heavy
/// legacy probes use, so a heavy search that blocks real point reads fails it.
fn point_read(store: &ReadStore) -> Duration {
    let t = Instant::now();
    let found = store.element_instance(fixture::EI_BASE as u64);
    assert!(
        found.is_some(),
        "control element instance missing from fixture"
    );
    t.elapsed()
}

fn main() {
    let scale = fixture::Scale::from_env();
    let deadline = deadline();
    spawn_watchdog(deadline);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read-model.db");
    let t = Instant::now();
    let store = Arc::new(fixture::build(&path, &scale).unwrap());
    println!("fixture {scale:?} built in {:?}", t.elapsed());

    let mut failures = Vec::new();
    let mut ranked: Vec<(Duration, SearchRoute)> = Vec::new();
    println!(
        "{:<22} {:<38} {:>10} {:>8} {:>12} {:>9}  status",
        "family", "route", "median_ms", "budget", "scanned", "returned"
    );
    let mut unbenchmarked: Vec<&'static str> = Vec::new();
    for family in FAMILIES {
        for route in family.routes {
            let (med, out) = median(route, &store);
            if !out.is_benchmarked() {
                // No rows: an empty fixture table, or a read the fixture
                // cannot reach. Its latency is not a budget result.
                unbenchmarked.push(route.operation_id);
                println!(
                    "{:<22} {:<38} {:>10} {:>8} {:>12} {:>9}  unbenchmarked (no fixture rows)",
                    family.name,
                    route.operation_id,
                    med.as_millis(),
                    route.budget_ms,
                    out.rows_scanned,
                    out.rows_returned
                );
                continue;
            }
            let over = med > Duration::from_millis(route.budget_ms);
            let status = match (over, route.expected_over_budget) {
                (false, false) => "ok",
                (true, true) => "over (expected)",
                (false, true) => "ok (flip expected_over_budget off)",
                (true, false) => "OVER BUDGET",
            };
            if over && !route.expected_over_budget {
                failures.push(format!(
                    "{}: median {med:?} > budget {}ms",
                    route.operation_id, route.budget_ms
                ));
            }
            println!(
                "{:<22} {:<38} {:>10} {:>8} {:>12} {:>9}  {status}",
                family.name,
                route.operation_id,
                med.as_millis(),
                route.budget_ms,
                out.rows_scanned,
                out.rows_returned
            );
            ranked.push((med, *route));
        }
    }

    // Realistic request shapes, alone.
    for shape in SHAPES {
        let (med, out) = match shape_median(shape, &store) {
            Ok(r) => r,
            Err(e) => {
                println!("{:<61} FAILED: {e}", shape.name);
                failures.push(e);
                continue;
            }
        };
        let over = med > Duration::from_millis(shape.budget_ms);
        if over {
            failures.push(format!(
                "{}: median {med:?} > budget {}ms",
                shape.name, shape.budget_ms
            ));
        }
        println!(
            "{:<61} {:>10} {:>8} {:>12} {:>9}  {}",
            shape.name,
            med.as_millis(),
            shape.budget_ms,
            out.rows_scanned,
            out.rows_returned,
            if over { "OVER BUDGET" } else { "ok" }
        );
    }

    // Heaviest first (stable, so ties keep registry order).
    ranked.sort_by_key(|r| std::cmp::Reverse(r.0));
    let heaviest = ranked.first().copied();

    // Concurrent-load check: under the heaviest route, and under every
    // route named in `LOAD_PROBES` (#3830) whatever its rank, so a search
    // that is cheap on its own is still checked as a background load.
    let mut loads: Vec<SearchRoute> = heaviest.map(|(_, h)| h).into_iter().collect();
    for route in FAMILIES.iter().flat_map(|f| f.routes) {
        if LOAD_PROBES.contains(&route.operation_id)
            && !unbenchmarked.contains(&route.operation_id)
            && !loads.iter().any(|l| l.operation_id == route.operation_id)
        {
            loads.push(*route);
        }
    }
    for heavy in loads {
        under_load(&[heavy], &store, &unbenchmarked, &mut failures);
    }
    // Mixed concurrent load: the heaviest routes contend together.
    let mixed: Vec<SearchRoute> = ranked.iter().take(MIXED_LOAD).map(|(_, r)| *r).collect();
    if mixed.len() > 1 {
        under_load(&mixed, &store, &unbenchmarked, &mut failures);
    }
    if !unbenchmarked.is_empty() {
        println!(
            "unbenchmarked ({}): {}",
            unbenchmarked.len(),
            unbenchmarked.join(", ")
        );
    }

    if failures.is_empty() {
        println!("search-route benchmark: ok");
    } else {
        for f in &failures {
            eprintln!("FAIL {f}");
        }
        std::process::exit(1);
    }
}

/// Routes that also run as the background load of the concurrent-load
/// check, whether or not they are the heaviest (#3830).
const LOAD_PROBES: &[&str] = &["searchElementInstanceWaitStates"];

/// How many of the heaviest benchmarked routes run together as the mixed
/// concurrent load (#3843).
const MIXED_LOAD: usize = 3;

/// While every route in `heavy` runs in a loop on its own thread, every
/// other in-budget route, every realistic request shape and a keyed point
/// read must still meet their budgets.
fn under_load(
    heavy: &[SearchRoute],
    store: &Arc<ReadStore>,
    unbenchmarked: &[&'static str],
    failures: &mut Vec<String>,
) {
    let label = heavy
        .iter()
        .map(|h| h.operation_id)
        .collect::<Vec<_>>()
        .join(" + ");
    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::with_capacity(heavy.len());
    for h in heavy {
        let h = *h;
        // Heavy probe runs begun / completed by this worker.
        let begun = Arc::new(AtomicU64::new(0));
        let completed = Arc::new(AtomicU64::new(0));
        let handle = {
            let (store, stop, begun, completed) = (
                Arc::clone(store),
                Arc::clone(&stop),
                Arc::clone(&begun),
                Arc::clone(&completed),
            );
            std::thread::spawn(move || {
                // Checked after each run, so at least one run always starts.
                loop {
                    begun.fetch_add(1, Ordering::SeqCst);
                    (h.probe)(&store);
                    completed.fetch_add(1, Ordering::SeqCst);
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                }
            })
        };
        workers.push((h, begun, completed, handle));
    }
    // Measure only once every heavy search is actually executing (each
    // worker has begun a run); the watchdog bounds this wait.
    for (_, begun, _, _) in &workers {
        while begun.load(Ordering::SeqCst) == 0 {
            std::thread::yield_now();
        }
    }
    let mut checked = 0;
    for route in FAMILIES.iter().flat_map(|f| f.routes) {
        if route.expected_over_budget
            || heavy.iter().any(|h| h.operation_id == route.operation_id)
            || unbenchmarked.contains(&route.operation_id)
        {
            continue;
        }
        let (med, _) = median(route, store);
        checked += 1;
        if med > Duration::from_millis(route.budget_ms) {
            failures.push(format!(
                "under load from {label}: {} median {med:?} > budget {}ms",
                route.operation_id, route.budget_ms
            ));
        }
    }
    for shape in SHAPES {
        let med = match shape_median(shape, store) {
            Ok((med, _)) => med,
            Err(e) => {
                failures.push(format!("under load from {label}: {e}"));
                continue;
            }
        };
        checked += 1;
        if med > Duration::from_millis(shape.budget_ms) {
            failures.push(format!(
                "under load from {label}: {} median {med:?} > budget {}ms",
                shape.name, shape.budget_ms
            ));
        }
    }
    let mut points: Vec<Duration> = (0..ITERATIONS).map(|_| point_read(store)).collect();
    points.sort();
    let point = points[ITERATIONS / 2];
    if point > POINT_READ_BUDGET {
        failures.push(format!(
            "under load from {label}: point read median {point:?} > {POINT_READ_BUDGET:?}"
        ));
    }
    // Every worker had begun a run before the first measurement and only
    // leaves its loop after `stop`, so every heavy probe was executing for
    // the whole measurement window.
    stop.store(true, Ordering::SeqCst);
    let mut runs = Vec::with_capacity(workers.len());
    for (h, _, completed, handle) in workers {
        handle.join().unwrap();
        runs.push(format!(
            "{} {}x",
            h.operation_id,
            completed.load(Ordering::SeqCst)
        ));
    }
    println!(
        "concurrent load: {}; {checked} in-budget route(s)/shape(s) + point read ({point:?}) checked",
        runs.join(", ")
    );
}
