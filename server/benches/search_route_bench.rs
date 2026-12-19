//! nwf-scale search-route benchmark (epic #3641, ADR 0073 seam (e)).
//!
//! Builds the deterministic nwf-scale read-model fixture
//! (`read-model/benches/fixture/`), then:
//!
//! 1. runs every registered route's probe (`benches/search_routes/`) a fixed
//!    number of times and compares the median against the route's budget. A
//!    route over budget fails the run unless it is `expected_over_budget`
//!    (tracked, not failing — it still reads through an unbounded loader);
//! 2. the concurrent-load check: while the heaviest route runs in a loop on
//!    another thread, every in-budget route and a keyed point read must still
//!    meet their budgets, so one heavy search cannot stall the other routes.
//!
//! Bounded for CI: a fixed iteration count, no retries, and a wall-clock
//! deadline (`NANOBPMN_BENCH_DEADLINE_S`, default 1800) that fails the run
//! rather than letting it hang. `NANOBPMN_BENCH_SCALE=smoke` runs the same
//! checks on a tiny fixture.
//!
//! Run: `cargo bench --manifest-path server/Cargo.toml --bench search_route_bench`
//! (or `make bench-search-routes`).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (benchmark)"
)]

#[path = "../../read-model/benches/fixture/mod.rs"]
mod fixture;
#[path = "search_routes/mod.rs"]
mod search_routes;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::ReadModelError;
use search_routes::{FAMILIES, ProbeOutcome, SearchRoute};

/// Probe runs per route; the median is compared with the budget.
const ITERATIONS: usize = 3;

/// Budget of the keyed point read used as the always-in-budget control route.
const POINT_READ_BUDGET: Duration = Duration::from_millis(50);

fn deadline() -> Instant {
    let secs = std::env::var("NANOBPMN_BENCH_DEADLINE_S")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(1_800);
    Instant::now() + Duration::from_secs(secs)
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

/// A keyed read of one open job: the cheapest route shape, which must stay
/// within budget whatever else runs.
fn point_read(store: &ReadStore) -> Duration {
    let t = Instant::now();
    let found: i64 = store
        .with_read_conn(|c| {
            Ok::<_, ReadModelError>(c.query_row(
                "SELECT COUNT(*) FROM jobs WHERE key = ?1",
                [fixture::JOB_BASE],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(found, 1);
    t.elapsed()
}

fn main() {
    let scale = fixture::Scale::from_env();
    let deadline = deadline();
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
    for family in FAMILIES {
        for route in family.routes {
            if Instant::now() > deadline {
                failures.push("deadline exceeded during the per-route pass".to_owned());
                break;
            }
            let (med, out) = median(route, &store);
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

    // Concurrent-load check.
    if let Some((_, heavy)) = heaviest {
        let stop = Arc::new(AtomicBool::new(false));
        let started = Arc::new(std::sync::Barrier::new(2));
        let worker = {
            let (store, stop, started) =
                (Arc::clone(&store), Arc::clone(&stop), Arc::clone(&started));
            std::thread::spawn(move || {
                started.wait();
                let mut runs = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    (heavy.probe)(&store);
                    runs += 1;
                }
                runs
            })
        };
        // The heavy search is running (or about to) from here on.
        started.wait();
        let mut checked = 0;
        for route in FAMILIES.iter().flat_map(|f| f.routes) {
            if route.expected_over_budget || route.operation_id == heavy.operation_id {
                continue;
            }
            let (med, _) = median(route, &store);
            checked += 1;
            if med > Duration::from_millis(route.budget_ms) {
                failures.push(format!(
                    "under load from {}: {} median {med:?} > budget {}ms",
                    heavy.operation_id, route.operation_id, route.budget_ms
                ));
            }
        }
        let mut points: Vec<Duration> = (0..ITERATIONS).map(|_| point_read(&store)).collect();
        points.sort();
        let point = points[ITERATIONS / 2];
        if point > POINT_READ_BUDGET {
            failures.push(format!(
                "under load from {}: point read median {point:?} > {POINT_READ_BUDGET:?}",
                heavy.operation_id
            ));
        }
        stop.store(true, Ordering::Relaxed);
        let runs = worker.join().unwrap();
        println!(
            "concurrent load: {} ran {runs}x; {checked} in-budget route(s) + point read ({point:?}) checked",
            heavy.operation_id
        );
    }
    if Instant::now() > deadline {
        failures.push("deadline exceeded".to_owned());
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
