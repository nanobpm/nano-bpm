//! Variable-search latency on a store of at least one million variables
//! (#4385, the measurement acceptance criterion of #4342).
//!
//! Builds the shared read-model fixture (`read-model/benches/fixture/`) with
//! only process instances and [`VARIABLES`] variables, then sends real
//! `POST /v2/variables/search` request bodies through
//! [`ServerImpl::search_variables_impl`] and prints the median latency of
//! each shape:
//!
//! * `unfiltered` — no filter, first page;
//! * `name` — `name` equality (matches one variable per instance);
//! * `scoped` — `processInstanceKey` equality;
//! * `value` — `value` equality on the last-inserted variable (the unindexed
//!   worst case, #4363);
//! * `unfiltered under value load` — the unfiltered page while value
//!   searches loop on other tasks, so a slow value search that stalls other
//!   reads shows up here.
//!
//! The module only uses the handler signature, so the same file measures
//! the code before and after a change (copy it onto the older commit).
//! It asserts no latency: it reports numbers. Run (release build):
//!
//! ```text
//! cd server && cargo test --release --bin nanobpm-gateway-rest-server \
//!   variable_search_bench::variable_search_latency -- --ignored --exact --nocapture
//! ```
//!
//! `NANOBPMN_BENCH_VARIABLES` overrides the variable count (default 1M).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value as J, json};

use super::*;
use crate::search_handler_bench::fixture;

/// Default variable count: the issue's "at least one million".
const VARIABLES: u64 = 1_000_000;
/// Process instances the variables are spread over (1000 variables each).
const INSTANCES: u64 = 1_000;
/// Timed runs per shape; the median is reported.
const ITERATIONS: usize = 5;
/// Page size: the REST default.
const LIMIT: u64 = 100;

fn scale(variables: u64) -> fixture::Scale {
    fixture::Scale {
        process_instances: INSTANCES,
        element_instances: 0,
        jobs: 0,
        open_jobs: 0,
        agent_instances: 0,
        agent_blob_bytes: 0,
        history_turns: 0,
        audit_logs: 0,
        audited_user_tasks: 0,
        incidents: 0,
        open_incidents: 0,
        user_tasks: 0,
        open_user_tasks: 0,
        message_subscriptions: 0,
        correlated_message_subscriptions: 0,
        variables,
    }
}

/// The measured request bodies (without `page`).
fn shapes(variables: u64) -> Vec<(&'static str, J)> {
    vec![
        ("unfiltered", json!({})),
        ("name", json!({ "filter": { "name": "var-4" } })),
        (
            "scoped",
            json!({ "filter": { "processInstanceKey": (fixture::PI_BASE + 7).to_string() } }),
        ),
        (
            "value",
            json!({ "filter": { "value": format!("\"value-{}\"", variables - 1) } }),
        ),
    ]
}

/// Sends `body` with a first page of [`LIMIT`] and returns the row count.
async fn search(server: &ServerImpl, body: &J) -> Result<usize, String> {
    use apis::variable::SearchVariablesResponse as R;
    let mut body = body.clone();
    body["page"] = json!({ "limit": LIMIT });
    let q = serde_json::from_value(body).map_err(|e| format!("request: {e}"))?;
    let params = models::SearchVariablesQueryParams {
        truncate_values: None,
    };
    match server.search_variables_impl(&params, &Some(q)).await {
        Ok(R::Status200_TheVariableSearchResult(r)) => Ok(r.items.len()),
        other => Err(format!("non-200 response: {other:?}")),
    }
}

async fn median(server: &ServerImpl, body: &J) -> Result<(Duration, usize), String> {
    let mut times = Vec::with_capacity(ITERATIONS);
    let mut rows = 0;
    for _ in 0..ITERATIONS {
        let t = Instant::now();
        rows = search(server, body).await?;
        times.push(t.elapsed());
    }
    times.sort();
    Ok((times[ITERATIONS / 2], rows))
}

/// Every shape returns rows on a small store (runs on every `cargo test`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn variable_search_shapes_return_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = fixture_server(dir.path(), 5_000);
    for (name, body) in shapes(5_000) {
        let rows = search(&server, &body)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert!(rows > 0, "{name} returned no rows");
    }
}

fn fixture_server(dir: &std::path::Path, variables: u64) -> ServerImpl {
    let store =
        fixture::build(&dir.join("read-model.db"), &scale(variables)).expect("fixture builds");
    let journal = Journal::in_memory();
    let model = ReadModel::from_shards(vec![(journal.partition_id(), Arc::new(store))]);
    build_server(vec![journal], Arc::new(model), cluster::Topology::single(1))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "1M-variable latency report (#4385): run by hand, see the module docs"]
async fn variable_search_latency() {
    let variables = std::env::var("NANOBPMN_BENCH_VARIABLES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(VARIABLES);
    let dir = tempfile::tempdir().expect("tempdir");
    let t = Instant::now();
    let server = Arc::new(fixture_server(dir.path(), variables));
    println!("fixture: {variables} variables built in {:?}", t.elapsed());

    let shapes = shapes(variables);
    for (name, body) in &shapes {
        let (med, rows) = median(&server, body).await.expect(name);
        println!(
            "{name:<30} {:>8.1}ms  ({rows} rows)",
            med.as_secs_f64() * 1e3
        );
    }

    // The unfiltered page while value searches loop concurrently.
    let stop = Arc::new(AtomicBool::new(false));
    let value = shapes[3].1.clone();
    let mut loads = Vec::new();
    for _ in 0..2 {
        let (server, stop, value) = (Arc::clone(&server), Arc::clone(&stop), value.clone());
        let runs = Arc::new(AtomicU64::new(0));
        let begun = Arc::clone(&runs);
        loads.push((
            begun,
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    runs.fetch_add(1, Ordering::SeqCst);
                    // A failed value search invalidates the "under load" figure.
                    search(&server, &value).await?;
                }
                Ok::<(), String>(())
            }),
        ));
    }
    for (begun, _) in &loads {
        while begun.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    }
    let (med, rows) = median(&server, &shapes[0].1).await.expect("under load");
    println!(
        "{:<30} {:>8.1}ms  ({rows} rows)",
        "unfiltered under value load",
        med.as_secs_f64() * 1e3
    );
    stop.store(true, Ordering::SeqCst);
    for (_, h) in loads {
        h.await
            .expect("load task")
            .unwrap_or_else(|e| panic!("background value search failed: {e}"));
    }
}
