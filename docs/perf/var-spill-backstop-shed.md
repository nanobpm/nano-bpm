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

The remaining worst case is the first command of each plan. It runs the
O(N) `resident_spillable_count` scan, which grows with backlog, so chunking
does not bound it. Continuation chunks cost about 5 ms each (p99.99).

The deterministic ratchet `spill_backstop_sheds_in_bounded_chunks` gates
CI: no command may shed more than `SPILL_SHED_CHUNK` candidates, and the cap
must still hold.
