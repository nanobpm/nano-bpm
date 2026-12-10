//! #2840 probe: per-create cost and actor-side snapshot capture cost as the
//! active backlog grows (no workers, one parked service-task job per instance).
//!
//! `cargo run --release --features serde --example create_depth_probe -- <N> <KB>`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_methods,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;
use std::time::Instant;

use nanobpmn_engine_core::{Command, Engine, ProcessBuilder, Value};

fn main() {
    let n: usize = std::env::args()
        .nth(1)
        .map_or(300_000, |a| a.parse().unwrap());
    let kb: usize = std::env::args().nth(2).map_or(1, |a| a.parse().unwrap());
    let def = ProcessBuilder::new("bench")
        .start_event("start")
        .service_task("task", "test-job")
        .end_event("end")
        .connect("start", "task")
        .connect("task", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let mut vars = BTreeMap::new();
    vars.insert("data".to_string(), Value::Str("x".repeat(kb * 1024)));
    let band = (n / 10).max(1);
    let mut t = Instant::now();
    for i in 0..n {
        engine
            .apply_command_at(Command::create_instance_with("bench", vars.clone()), 1_000)
            .unwrap();
        if (i + 1) % band == 0 {
            let per = t.elapsed().as_secs_f64() * 1e6 / band as f64;
            let c = Instant::now();
            let full = engine.snapshot();
            let snap_ms = c.elapsed().as_secs_f64() * 1e3;
            let c = Instant::now();
            let decomposed = Engine::decompose_state_for_streaming(full.state);
            let dec_ms = c.elapsed().as_secs_f64() * 1e3;
            drop(decomposed);
            let c = Instant::now();
            let bytes = engine.resident_variable_bytes();
            let rvb_ms = c.elapsed().as_secs_f64() * 1e3;
            println!(
                "{:>8} : {per:.1}us/create | clone {snap_ms:.0}ms decompose {dec_ms:.0}ms | resident_variable_bytes {rvb_ms:.1}ms ({bytes} B)",
                i + 1
            );
            t = Instant::now();
        }
    }
}
