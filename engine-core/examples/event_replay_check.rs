//! Cross-release **event replay** check (ADR 0074 section 1, issue I5,
//! https://github.com/nanobpm/nano-bpm/issues/4334).
//!
//! A standby (ADR 0074) never re-executes commands: it loads the source's
//! snapshot and applies the source's journal tail with
//! [`Engine::apply_replayed_events`], exactly as recovery does. Its state is
//! only right if this build gives every recorded event the same *meaning*
//! (`state::apply`) as the release that wrote it. The serde drift guard pins
//! the event *shape*; this check pins the meaning.
//!
//! Inputs are produced by the **previous release** (built from its tag by
//! `scripts/determinism-ci.sh prev-release`, running the determinism corpus):
//!
//! * `--records` — the previous release's runner records, run with
//!   `--state-every 1`: the events each corpus entry emitted
//!   (`{"i":N,"events":[…]}`) and its state right after it (`{"i":N,"state":…}`);
//! * `--base` / `--base-at K` — its snapshot after entries `[0, K)` (the
//!   standby's base copy);
//! * `--live` — its snapshot after the whole corpus (the live source's state).
//!
//! This build then rebuilds the engine twice from the previous release's
//! events alone and compares each, after EVERY entry, with the previous
//! release's state at that point (and the last checkpoint with the live
//! state). Comparing only the final state would let a later event (a
//! deletion, a lease expiry) erase a wrongly applied effect:
//!
//! 1. **snapshot + tail** — `from_snapshot(base)` + `apply_replayed_events`
//!    over the events of entries `[K, end)` (the standby path);
//! 2. **full replay** — `Engine::replay` over every event (the
//!    `replay_partition` recovery path).
//!
//! All three states are decoded and re-encoded by **this** build, so the
//! comparison is release-neutral: a field the previous release never wrote
//! decodes to this build's default on every side. `now` is masked: replay
//! starts at `now: 0` by design (ADR 0074, "Experiment"), and the server sets
//! the clock from its wall clock on the next command.
//!
//! The check also fails when the events it applied miss any of the event
//! kinds the standby must carry (leased jobs, timers, user tasks, messages,
//! incidents, decisions, multi-instance, identity, cluster variables), so a
//! corpus that stops exercising one cannot make it pass vacuously.
//!
//! ```bash
//! cargo run --features serde --example event_replay_check -- \
//!     --records PREV_RECORDS --base PREV_SNAP --base-at K --live PREV_FINAL
//! ```
//!
//! Exit status 0 = equal; 1 = diverged or a required event kind is missing.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_methods,
    reason = "non-production target (integration tests / examples); CLI argument parsing is not an apply path (#1663)"
)]

#[path = "event_replay_check/check.rs"]
mod check;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut records = None;
    let mut base = None;
    let mut base_at = None;
    let mut live = None;
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        let mut val = || it.next().unwrap_or_else(|| panic!("{arg} needs a value"));
        match arg.as_str() {
            "--records" => records = Some(val()),
            "--base" => base = Some(val()),
            "--base-at" => base_at = Some(val().parse::<u64>().expect("--base-at")),
            "--live" => live = Some(val()),
            _ => panic!("unexpected argument {arg}"),
        }
    }
    let usage = "usage: event_replay_check --records R --base SNAP --base-at K --live SNAP";
    let read = |p: Option<String>| std::fs::read(p.expect(usage)).expect("read input");
    let input = check::Input {
        records: read(records),
        base: read(base),
        base_at: base_at.expect(usage),
        live: read(live),
    };
    match check::run(&input) {
        Ok(report) => println!("{report}"),
        Err(e) => {
            eprintln!("::error::event replay check (ADR 0074, #4334): {e}");
            std::process::exit(1);
        }
    }
}
