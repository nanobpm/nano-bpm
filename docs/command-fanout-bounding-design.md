# Bounding per-command fan-out (#2578)

Status: **decided and implemented** (https://github.com/nanobpm/nano-bpm/issues/2578).
The decisions are recorded at https://github.com/nanobpm/nano-bpm/pull/2647#issuecomment-7501441140.

`MAX_ACTIVATIONS_PER_COMMAND` (`engine-core/src/engine/step_budget.rs`) is charged
per call-tree root. Before this change, the commands below did work in
proportion to partition state, so a single command could stall a replica:

| Command | Fan-out | Bounding |
|---|---|---|
| `TriggerTimers` | every due timer | truncate |
| `ExpireJobs` / `ExpireJobsByDurability` | every expired lock | truncate |
| `ActivateJobs` / `ActivateJobsByKey` | `max_jobs` / `job_keys` | truncate |
| `BroadcastSignal` | every matching signal subscription | continuation |
| `CancelInstance` | every job, timer and subscription of the instance tree | continuation |

Every path is capped at `MAX_FANOUT_PER_COMMAND`
(`engine-core/src/engine/fanout_budget.rs`). Below the cap, behaviour and events
are byte-identical to the unbounded engine.

## Pure kernel

The decision lives in `fanout_budget.rs`, in two functions:

- `plan_chunk` returns how many items to take and whether a continuation remains.
- `truncate` clamps a candidate list.
- `probe_limit` and `charge` drive the chunked cancel's capped collectors
  (#2663): each phase is read in key order only up to the unspent budget plus
  one, never materialized and sorted in full.

Both are total: they cannot panic and their arithmetic saturates. They take only
plain integers and slices. The Kani harness `fanout_chunk_is_bounded_and_progresses`
proves three things:

- a chunk never exceeds the cap;
- a chunk takes at least one item while items remain;
- the chunks sum to the total.

The collector, `engine/fanout.rs`, gathers keys from `State` in deterministic
order and calls the kernel.

## Truncation (decision 1)

`TriggerTimers`, `ExpireJobs*` and `ActivateJobs*` process at most the cap.
Timers and expiries are taken in (deadline, key) order. Whatever is left stays
due, and the leader's next tick re-proposes these commands as it already did.
Drain tests in `engine-core/src/engine/tests/fanout.rs` show that repeated ticks
drain everything exactly once and oldest first.

## Continuations (decisions 2 and 3)

A must-complete fan-out runs its first chunk inline. If work remains, the
command records `Event::FanoutContinuationRecorded { partition, key,
continuation }`. That event is applied into replicated engine state
(`state.pending_fanouts`). The last chunk emits `Event::FanoutContinuationCleared`.

- **Signal broadcast uses snapshot semantics.** The continuation keeps a key
  watermark: the highest subscription key that existed at broadcast time. A
  subscriber created between chunks never receives the signal, and every
  recipient gets it exactly once.
- **Cancel is terminating from chunk 1.** `instance_is_halted` covers suspended
  instances and instances with a pending cancel. Commands addressed to the
  instance or its jobs are rejected the way Zeebe rejects them for a
  terminating instance (`pending_cancel_rejection`: job / scope not found). Its
  jobs never activate. A repeated `CancelInstance` is idempotent: it is
  accepted, emits no events and starts no second chain.
- **The leader proposes the next chunk through the log.** There is no in-memory
  queue. The server partition tick reads `pending_fanout_keys()` and proposes
  `Command::ContinueFanout { key }` for each key, so every replica applies the
  same chunk.
  - The state is replicated, so a new leader resumes the chain after failover.
  - A duplicate proposal never repeats a chunk. It finds the key either cleared
    (a no-op) or already advanced (it runs the next chunk).
  - `rf3_chunked_broadcast_resumes_exactly_once_after_failover`
    (`nano-server-raft`) kills the leader in the middle of a chain to test this.
  - The standalone (non-Raft) tick applies continuations directly through
    `Journal::continue_fanouts`.
- **Cold tier.** `ContinueFanout` brings into residency the same instances as
  the command it continues, and resolves the same cascade deadlines
  (`Engine::fanout_residency_proxy`).

## Emitted-bytes bound (#2584)

The count cap alone does not bound a chunk's journal bytes: a
`BroadcastSignal` copies its payload into several records per recipient, so a
large payload times `MAX_FANOUT_PER_COMMAND` recipients could exceed the
atomic journal frame (`MAX_ATOMIC_FRAME_BYTES`). The broadcast chunk is
therefore also sized by bytes:

- The bound is **measured, not estimated**. A byte-bounded chunk delivers
  its recipients one at a time at quiescence (the `TriggerTimers` pattern,
  #1712): each recipient's trigger and everything downstream of it (mappings,
  the waiting gateway's outputs, call activities, teardown) drains to
  completion before the next. Before admitting each recipient the engine
  measures the records the command has actually emitted
  (`fanout::journal_bytes`: serialized JSON plus per-record framing) and the
  pure kernel `fanout_budget::admit_recipient` admits it only while that is
  below `MAX_FANOUT_EMITTED_BYTES_PER_COMMAND` (`MAX_ATOMIC_FRAME_BYTES / 8`,
  the `ENTRY_OUTPUT_AMPLIFICATION` the Raft admission bound assumes), and
  always the first so a chain makes progress. The rest go to the
  continuation, deterministically (every replica measures the same records).
  A chunk therefore emits at most the budget plus its last recipient's output
  plus the continuation record. One recipient whose own work exceeds the
  budget still goes alone; splitting that work itself is
  https://github.com/nanobpm/nano-bpm/issues/3049.
- Under the bound, recipients drain one at a time, so a chunk's records are
  ordered per recipient instead of every trigger first. An unbounded budget
  (`u64::MAX`, entries a pre-#2584 leader wrote) keeps the previous order
  exactly.
- Kani harness `fanout_byte_cap_fits_the_budget`; tests in
  `engine-core/src/engine/tests/fanout_bytes.rs` measure every chunk against
  the budget plus one recipient's measured output, for every receiving shape
  and for outputs no estimate covered (a call activity after an unmapped
  catch, event-based gateway outputs, literal mappings).
- Rolling upgrade: a separate replicated mark `fanout_byte_bounds`, gated on
  `FEATURE_FANOUT_BYTE_BOUNDS` (`fanout-byte-bounds-v1`) and stamped
  `CLUSTER_VERSION_FANOUT_BYTE_BOUNDS` (10). An unmarked entry applies with
  an unbounded byte budget (`fanout_byte_budget_for`), as the previous release
  did.

## Rolling upgrade

A replica on the previous release runs every fan-out unbounded. The cap is
therefore a replicated per-entry decision, following the `stored_value_bounds`
latch:

- Members advertise `FEATURE_FANOUT_BOUNDS` (`fanout-bounds-v1`).
- The leader marks an entry `fanout_bounds` only while every member advertises
  that feature.
- The mark stamps `CLUSTER_VERSION_FANOUT_BOUNDS` (5). A binary supporting at
  most `CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2` (4) therefore fails closed on a
  marked entry instead of applying it unbounded. The test
  `fanout_cluster_version_is_single_sourced` keeps this value equal to the
  constant.
- Rolling-upgrade boundary: nodes supporting a cluster version below 5 keep the
  old, unbounded semantics. The cap turns on only when every member advertises
  `fanout-bounds-v1`, that is, runs a build supporting version 5.
- Every replica applies an entry under its mark (`fanout_cap_for`). An unmarked
  entry runs unbounded.
- A marked entry is never shipped to a peer that does not advertise the feature.

The in-browser `TestEngine` (engine-wasm) has no tick to propose continuations,
so it runs every fan-out whole.

## Replay compatibility

The new `Event` variants and `Command::ContinueFanout` are additive. There is no
`SNAPSHOT_FORMAT_VERSION` bump, and the golden corpus (`command_shapes.v6.json`)
has been refreshed.
