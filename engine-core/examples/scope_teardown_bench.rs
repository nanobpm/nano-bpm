//! #4058: staged teardown of a scope with many sibling containers. One
//! instance holds a sub-process `outer` with `N` parallel multi-instance
//! sub-processes, each parking a user task; an interrupting signal (a
//! boundary on `outer`, or an event sub-process on the process root) tears
//! them all down through staged `ContinueFanout` chunks. Prints the total
//! and the slowest single command (the time the partition's apply thread is
//! held), so a per-chunk or per-member rescan shows up as super-linear
//! growth, plus a digest of the journal records to compare two builds.
//!
//! `cargo run --release --features serde --example scope_teardown_bench -- [N] [BUDGET]`
//!
//! `serde` is required: without it the journal byte measure is zero, so the
//! `BUDGET` never splits the teardown.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_methods,
    reason = "non-production target: a wall-clock benchmark, off the apply path"
)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use nanobpmn_engine_core::digest::ConsistencyHasher;
use nanobpmn_engine_core::{
    encode_record_json, Command, Engine, Event, EventSubProcessTrigger, MultiInstance,
    ProcessBuilder, ProcessDefinition, Value,
};

fn definition(boundary: bool) -> ProcessDefinition {
    let b = ProcessBuilder::new("teardown")
        .start_event("start")
        .sub_process("outer", "outer_start")
        .start_event("outer_start")
        .sub_process("each", "s_start")
        .start_event("s_start")
        .user_task("work")
        .end_event("s_end")
        .end_event("outer_end")
        .end_event("end")
        .contained_in("outer_start", "outer")
        .contained_in("each", "outer")
        .contained_in("outer_end", "outer")
        .contained_in("s_start", "each")
        .contained_in("work", "each")
        .contained_in("s_end", "each")
        .connect("start", "outer")
        .connect("outer", "end")
        .connect("outer_start", "each")
        .connect("each", "outer_end")
        .connect("s_start", "work")
        .connect("work", "s_end")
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
        );
    if boundary {
        b.end_event("after")
            .signal_boundary_event("sig", "outer", "stop")
            .connect("sig", "after")
    } else {
        b.event_sub_process(
            "esp",
            "esp_start",
            EventSubProcessTrigger::Signal {
                signal_name: "stop".into(),
            },
            true,
        )
        .start_event("esp_start")
        .end_event("esp_end")
        .connect("esp_start", "esp_end")
        .contained_in("esp_start", "esp")
        .contained_in("esp_end", "esp")
    }
    .build()
    .unwrap()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let n: usize = args.next().map_or(1_000, |a| a.parse().unwrap());
    let budget: u64 = args.next().map_or(64 * 1024, |a| a.parse().unwrap());
    for (shape, boundary) in [("boundary", true), ("event sub-process", false)] {
        let mut engine = Engine::new();
        engine.set_fanout_byte_budget(budget);
        engine.set_fanout_teardown_continuations(true);
        engine.set_scope_teardown_stages(true);
        engine.set_scope_teardown_stage_cleanup(true);
        engine
            .apply_command(Command::DeployProcess(definition(boundary)))
            .unwrap();
        let items: Vec<Value> = (0..n as i64).map(Value::Int).collect();
        engine
            .apply_command(Command::create_instance_with(
                "teardown",
                BTreeMap::from([("items".to_string(), Value::List(items))]),
            ))
            .unwrap();
        let mut run = Run::default();
        run.apply(
            &mut engine,
            Command::BroadcastSignal {
                signal_name: "stop".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            },
        );
        let first = run.total;
        loop {
            let keys = engine.pending_fanout_keys();
            if keys.is_empty() {
                break;
            }
            for key in keys {
                run.apply(&mut engine, Command::ContinueFanout { key });
            }
        }
        assert_eq!(run.canceled, n, "every user task is cancelled once");
        println!(
            "{shape}: {n} siblings, {} commands, total {:?}, first {first:?}, slowest {:?}, digest {:032x}",
            run.commands,
            run.total,
            run.slowest,
            run.digest.finish()
        );
    }
}

#[derive(Default)]
struct Run {
    commands: usize,
    canceled: usize,
    total: Duration,
    slowest: Duration,
    digest: ConsistencyHasher,
}

impl Run {
    fn apply(&mut self, engine: &mut Engine, command: Command) {
        let t = Instant::now();
        let out = engine.apply_command(command).unwrap();
        let took = t.elapsed();
        self.commands += 1;
        self.total += took;
        self.slowest = self.slowest.max(took);
        self.record(&out);
    }

    /// Untimed. Hashes the journal lines, so a command that emits no event
    /// leaves the digest alone.
    fn record(&mut self, events: &[Event]) {
        self.canceled += events
            .iter()
            .filter(|e| matches!(e, Event::UserTaskCanceled { .. }))
            .count();
        for event in events {
            let line = encode_record_json(event, None).unwrap();
            self.digest.update(line.as_bytes());
            self.digest.update(b"\n");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_digest_covers_journal_records_not_command_boundaries() {
        let both = [
            Event::ProcessInstanceCompleted { instance_key: 1 },
            Event::ProcessInstanceCompleted { instance_key: 2 },
        ];
        let digest = |commands: &[&[Event]]| {
            let mut run = Run::default();
            for events in commands {
                run.record(events);
            }
            run.digest.finish()
        };
        let one = digest(&[&both]);
        assert_eq!(one, digest(&[&both[..1], &[], &both[1..]]));
        assert_ne!(one, digest(&[&both[1..], &both[..1]]));
    }
}
