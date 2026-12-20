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
//!    meet their budgets, so one heavy search cannot stall the other routes.
//!
//! Bounded for CI: a fixed iteration count, no retries, and a wall-clock
//! deadline (`NANOBPMN_BENCH_DEADLINE_S`, default 1800), enforced by a
//! watchdog thread that exits unsuccessfully even if a read blocks. A route
//! whose probe returns no rows (an unpopulated fixture table, or a read the
//! fixture cannot reach) is reported as unbenchmarked, never as in budget. `NANOBPMN_BENCH_SCALE=smoke` runs the same
//! checks on a tiny fixture.
//!
//! Run: `cargo bench --manifest-path server/Cargo.toml --bench search_route_bench`
//! (or `make bench-search-routes`).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (benchmark)"
)]

#[path = "search_routes/mod.rs"]
mod search_routes;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nanobpmn_read_model::ReadStore;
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
    let mut times = Vec::with_capacity(ITERATIONS);
    let mut outcome = ProbeOutcome::default();
    for _ in 0..ITERATIONS {
        let t = Instant::now();
        outcome = (route.probe)(store);
        times.push(t.elapsed());
    }
    times.sort();
    (times[ITERATIONS / 2], outcome)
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
    let mut heaviest: Option<(Duration, SearchRoute)> = None;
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
            if heaviest.is_none_or(|(d, _)| med > d) {
                heaviest = Some((med, *route));
            }
        }
    }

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
        under_load(heavy, &store, &unbenchmarked, &mut failures);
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

/// While `heavy` runs in a loop on another thread, every other in-budget
/// route and a keyed point read must still meet their budgets.
fn under_load(
    heavy: SearchRoute,
    store: &Arc<ReadStore>,
    unbenchmarked: &[&'static str],
    failures: &mut Vec<String>,
) {
    let stop = Arc::new(AtomicBool::new(false));
    // Heavy probe runs begun / completed by the worker.
    let begun = Arc::new(AtomicU64::new(0));
    let completed = Arc::new(AtomicU64::new(0));
    let worker = {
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
                (heavy.probe)(&store);
                completed.fetch_add(1, Ordering::SeqCst);
                if stop.load(Ordering::SeqCst) {
                    break;
                }
            }
        })
    };
    // Measure only once the heavy search is actually executing (the
    // worker has begun a run); the watchdog bounds this wait.
    while begun.load(Ordering::SeqCst) == 0 {
        std::thread::yield_now();
    }
    let mut checked = 0;
    for route in FAMILIES.iter().flat_map(|f| f.routes) {
        if route.expected_over_budget
            || route.operation_id == heavy.operation_id
            || unbenchmarked.contains(&route.operation_id)
        {
            continue;
        }
        let (med, _) = median(route, store);
        checked += 1;
        if med > Duration::from_millis(route.budget_ms) {
            failures.push(format!(
                "under load from {}: {} median {med:?} > budget {}ms",
                heavy.operation_id, route.operation_id, route.budget_ms
            ));
        }
    }
    let mut points: Vec<Duration> = (0..ITERATIONS).map(|_| point_read(store)).collect();
    points.sort();
    let point = points[ITERATIONS / 2];
    if point > POINT_READ_BUDGET {
        failures.push(format!(
            "under load from {}: point read median {point:?} > {POINT_READ_BUDGET:?}",
            heavy.operation_id
        ));
    }
    // The worker had begun a run before the first measurement and only
    // leaves its loop after `stop`, so the heavy probe was executing for
    // the whole measurement window.
    stop.store(true, Ordering::SeqCst);
    worker.join().unwrap();
    let runs = completed.load(Ordering::SeqCst);
    println!(
        "concurrent load: {} ran {runs}x; {checked} in-budget route(s) + point read ({point:?}) checked",
        heavy.operation_id
    );
}
