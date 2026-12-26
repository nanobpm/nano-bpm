//! #3075: a large same-instance signal broadcast. One instance holds `N`
//! signal subscribers (a parallel multi-instance sub-process, each child
//! waiting on a signal catch); one `BroadcastSignal` plus its `ContinueFanout`
//! chain delivers to all of them. Prints the wall time per phase so a
//! regression to per-chunk (or per-recipient) rescans of the instance's
//! active map shows up as super-linear growth.
//!
//! `cargo run --release --features serde --example signal_fanout_bench -- [N] [BUDGET]`
//!
//! `serde` is required: without it the journal byte measure is zero, so the
//! `BUDGET` never splits the broadcast and serialization cost is not timed.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_methods,
    reason = "non-production target: a wall-clock benchmark, off the apply path"
)]

use std::collections::BTreeMap;
use std::time::Instant;

use nanobpmn_engine_core::{Command, Engine, Event, MultiInstance, ProcessBuilder, Value};

fn main() {
    let mut args = std::env::args().skip(1);
    let n: usize = args.next().map_or(10_000, |a| a.parse().unwrap());
    let budget: Option<u64> = args.next().map(|a| a.parse().unwrap());
    let def = ProcessBuilder::new("fanout")
        .start_event("start")
        .sub_process("each", "s_start")
        .start_event("s_start")
        .signal_intermediate_catch_event("await", "go")
        .end_event("s_end")
        .contained_in("s_start", "each")
        .contained_in("await", "each")
        .contained_in("s_end", "each")
        .connect("s_start", "await")
        .connect("await", "s_end")
        .with_multi_instance(
            "each",
            MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .end_event("end")
        .connect("start", "each")
        .connect("each", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    if let Some(b) = budget {
        engine.set_fanout_byte_budget(b);
    }
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let items: Vec<Value> = (0..n as i64).map(Value::Int).collect();
    let t = Instant::now();
    let mut vars = BTreeMap::new();
    vars.insert("items".to_string(), Value::List(items));
    engine
        .apply_command(Command::create_instance_with("fanout", vars))
        .unwrap();
    println!("create {n} subscribers: {:?}", t.elapsed());
    let t = Instant::now();
    let mut commands = 1usize;
    let mut out = engine
        .apply_command(Command::BroadcastSignal {
            signal_name: "go".into(),
            variables: BTreeMap::new(),
            signal_key: None,
        })
        .unwrap();
    let mut correlated = count(&out);
    while let Some(key) = engine.pending_fanout_keys().first().copied() {
        out = engine
            .apply_command(Command::ContinueFanout { key })
            .unwrap();
        correlated += count(&out);
        commands += 1;
    }
    assert_eq!(correlated, n, "every subscriber receives the signal");
    println!(
        "broadcast to {n} subscribers in {commands} commands: {:?}",
        t.elapsed()
    );
}

fn count(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
        .count()
}
