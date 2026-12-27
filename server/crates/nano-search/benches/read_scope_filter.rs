//! #2704: the cost of the in-query read filter. Runs the incident search
//! pipeline over a synthetic read model (`ROWS` incidents spread over
//! `PROCESSES` process ids) for:
//!
//! - an unrestricted caller (no authorization check: `|_| true`),
//! - a wildcard grant (`ReadScope::All`),
//! - a caller restricted to one process (`ReadScope::Only`, 1% of rows),
//! - a caller restricted to half the processes (50% of rows).
//!
//! Prints the median of `ITERATIONS` runs per case. A plain `main`
//! (`harness = false`): `cargo bench -p nanobpmn-search --bench read_scope_filter`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (benchmark)"
)]

use std::collections::BTreeSet;
use std::hint::black_box;
use std::time::{Duration, Instant};

use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_engine_core::{IncidentKind, IncidentState};
use nanobpmn_read_model as readstore;
use nanobpmn_search::incident::search_incident_rows;

const ROWS: u64 = 100_000;
const PROCESSES: u64 = 100;
const ITERATIONS: usize = 21;

/// A read-scope predicate over an incident row.
type Scope<'a> = &'a dyn Fn(&readstore::IncidentRow) -> bool;

fn rows() -> Vec<readstore::IncidentRow> {
    (0..ROWS)
        .map(|key| readstore::IncidentRow {
            key,
            instance_key: key,
            element_instance_key: key,
            element_id: "task".into(),
            kind: IncidentKind::JobNoRetries,
            state: IncidentState::Active,
            reason: "boom".into(),
            job_key: None,
            created_at_ms: key,
            process_definition_id: format!("process-{}", key % PROCESSES),
            process_definition_key: (key % PROCESSES).to_string(),
        })
        .collect()
}

fn median(
    rows: &[readstore::IncidentRow],
    scope: impl Fn(&readstore::IncidentRow) -> bool,
) -> (Duration, i64) {
    let mut times = Vec::with_capacity(ITERATIONS);
    let mut total = 0;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let r = search_incident_rows(black_box(rows), None, &scope).expect("search");
        times.push(start.elapsed());
        total = r.page.total_items;
        black_box(r);
    }
    times.sort();
    (times[ITERATIONS / 2], total)
}

fn main() {
    let rows = rows();
    let one = ReadScope::Only(BTreeSet::from(["process-7".to_string()]));
    let half = ReadScope::Only((0..PROCESSES / 2).map(|p| format!("process-{p}")).collect());
    let cases: [(&str, Scope); 4] = [
        ("unrestricted (no check)", &|_| true),
        ("wildcard grant (All)", &|r| {
            ReadScope::All.admits(&r.process_definition_id)
        }),
        ("one process (1% visible)", &|r| {
            one.admits(&r.process_definition_id)
        }),
        ("half the processes (50% visible)", &|r| {
            half.admits(&r.process_definition_id)
        }),
    ];
    println!("incident search over {ROWS} rows, {PROCESSES} processes, median of {ITERATIONS}");
    for (name, scope) in cases {
        let (t, total) = median(&rows, scope);
        println!(
            "{name:<34} {:>9.2} ms  totalItems={total}",
            t.as_secs_f64() * 1e3
        );
    }
}
