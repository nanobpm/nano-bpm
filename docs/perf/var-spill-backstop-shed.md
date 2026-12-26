# Var-spill backstop: synchronous shed stall (#2879)

Follow-up to https://github.com/nanobpm/nano-bpm/pull/2866, which made the
per-command var-spill hard-cap backstop (`Journal::maybe_spill`,
`server/crates/nano-server-storage/src/journal.rs`) shed to a low-water mark
`cap - cap/8` (~32k instances at the default 262,144 cap) once per ~cap/8
creates, in one synchronous batch on the actor.

## Fix

- Each backstop check sheds at most `SPILL_SHED_CHUNK` (4,096) candidates.
  An unfinished plan continues on the very next command
  (`SpillShedResume`), without another O(N) count scan and starting from
  the key where the last chunk stopped. The memory bound still holds,
  because each continuation sheds far more candidates than one command adds.
- `Engine::spillable_instances` no longer collects every candidate and sorts
  them. Instances iterate in key order, so it stops at `limit`.

## Measurement

Harness: `spill_backstop_shed_latency_profile` (ignored, wall-clock). It
floods 750,000 creates into one in-memory journal at the default 262,144 cap
and reports the per-command apply latency for the over-cap phase (487,856
commands). It ran on an Apple-silicon laptop:

```bash
cd server/crates/nano-server-storage
cargo test --release --lib spill_backstop_shed_latency_profile -- --ignored --nocapture
```

| Backlog | Cap | Variant | p50 | p99 | p99.9 | p99.99 | max (shed stall) | full scans |
|---------|-----|---------|-----|-----|-------|--------|------------------|------------|
| 750k | 262,144 | before (one ~32k batch) | 5 µs | 16 µs | 106 µs | 5.3 ms | **255 ms** (shed p50 91 ms) | 15 |
| 750k | 262,144 | after (4k chunks + early-stop pick) | 5 µs | 11 µs | 30 µs | 5.5 ms | **45 ms** (shed p50 32 ms) | 15 |
| 750k | 262,144 | after, shed stats counting every chunk (re-run on a loaded shared host) | 5 µs | 12 µs | 522 µs | 29 ms | 149 ms (135 shed commands, shed p50 5.8 ms, p99 131 ms) | 15 |

The first two rows sampled only the commands that ran a full scan, so their
shed statistics left out the resumed chunks. The harness now counts every
command that shed a chunk (`spill_shed_check_count`). The third row was taken
on a host running several other builds, so its absolute tail is noisier than
the first two; its shed p50 of 5.8 ms is the typical chunk.

The remaining worst case is the first command of each plan. It runs the
O(N) `resident_spillable_count` scan, which grows with backlog, so chunking
does not bound it. Continuation chunks cost about 5 ms each (p99.99).

The deterministic ratchet `spill_backstop_sheds_in_bounded_chunks` gates
CI: no single-create command may shed more than `SPILL_SHED_CHUNK` candidates
(plus the one create since the last check), and the cap must still hold.

A Raft entry runs one check for its whole batch, so a resumed chunk also sheds
the candidates charged since the last check. Every chunk then makes net
progress, and a batch adding more than `SPILL_SHED_CHUNK` candidates cannot
grow the resident set without bound
(`spill_backstop_chunked_shed_outpaces_large_raft_batches`).

## Drain scan rate near the cap (#3188)

The 0.22.0 perf matrix drained a 750k single-node backlog at ~321/s
(0.21: 2.8k/s) while 600k improved. A journal-level reproduction (create N
at the default 262,144 cap, then FIFO activate+complete) ran **39** backstop
scans for the 600k drain and **270** for 750k. The 750k flood stopped
~28.8k creates into a shed window, leaving 258,376 candidates, just under
the cap. A scan under the cap shed nothing, so its skip was the 3,768 left
of headroom. A drain keeps the candidate count flat (each activation
rehydrates one, each completion settles it), so every later scan found the
same count, and every ~1.9k completions paid a full O(backlog) scan. Whether
a backlog hit this depended on where `N` fell within a `cap/8` window. That
is why the cliff appeared at one size and not at a smaller one.

Fix: a scan above low-water (`cap - cap/8`) sheds to low-water even when it
is still under the cap, so every scan leaves the full `cap/8` window.
Ratchet: `spill_backstop_drain_scan_rate_is_independent_of_backlog_size`
sweeps where the flood stops inside a window and bounds the drain's scans to
one per `cap/16` completions (a drain job charges the window twice).
