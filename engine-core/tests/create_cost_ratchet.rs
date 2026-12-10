//! #2840 cost ratchet: per-create engine cost must not grow with the active
//! backlog. Counts heap allocations (deterministic, unlike wall time) for a
//! band of creates at a small and at a large backlog of parked instances (one
//! open service-task job each, no workers) and fails if the large-backlog band
//! costs more than `K`x the small one. An O(backlog) step anywhere on the
//! create path (a scan, a rebuild, a clone of a growing map) blows straight
//! through the ratio.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use nanobpmn_engine_core::{Command, Engine, ProcessBuilder, Value};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

// SAFETY: forwards to the system allocator unchanged; only counts.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: same contract as the caller's.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: same contract as the caller's.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        // SAFETY: same contract as the caller's.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const BAND: usize = 200;
/// Allowed growth of per-create cost between the small and the large backlog
/// (20x more parked instances). B-tree depth grows logarithmically, so the
/// honest ratio is ~1; an O(n) step would be ~20x.
const K: u64 = 2;

fn band_cost(engine: &mut Engine, vars: &BTreeMap<String, Value>) -> (u64, u64) {
    let a0 = ALLOCS.load(Ordering::Relaxed);
    let b0 = BYTES.load(Ordering::Relaxed);
    for _ in 0..BAND {
        engine
            .apply_command_at(Command::create_instance_with("bench", vars.clone()), 1_000)
            .unwrap();
    }
    (
        ALLOCS.load(Ordering::Relaxed) - a0,
        BYTES.load(Ordering::Relaxed) - b0,
    )
}

#[test]
fn create_cost_is_flat_in_active_backlog() {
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
    vars.insert("data".to_string(), Value::Str("x".repeat(1024)));

    let fill = |engine: &mut Engine, to: usize| {
        while engine.state().instances.len() < to {
            engine
                .apply_command_at(Command::create_instance_with("bench", vars.clone()), 1_000)
                .unwrap();
        }
    };
    fill(&mut engine, 1_000);
    let (small_allocs, small_bytes) = band_cost(&mut engine, &vars);
    fill(&mut engine, 20_000);
    let (large_allocs, large_bytes) = band_cost(&mut engine, &vars);

    assert!(
        large_allocs <= K * small_allocs,
        "per-create allocations grew with the backlog: {small_allocs} -> {large_allocs}"
    );
    assert!(
        large_bytes <= K * small_bytes,
        "per-create allocated bytes grew with the backlog: {small_bytes} -> {large_bytes}"
    );
}
