# Bounding per-command fan-out (design draft, #2578)

Status: **draft — awaiting design decision** (https://github.com/nanobpm/nano-bpm/issues/2578)

`MAX_ACTIVATIONS_PER_COMMAND` (`engine-core/src/engine/step_budget.rs`) is charged
per call-tree root, so these commands do work proportional to partition state:

| Command | Fan-out |
|---|---|
| `BroadcastSignal` | every matching signal subscription |
| `TriggerTimers` | every due timer, each to quiescence |
| `ExpireJobs` / `ExpireJobsByDurability` | every expired lock |
| `CancelInstance` | every job/timer/subscription of the instance tree |
| `ActivateJobs` / `ActivateJobsByKey` | `max_jobs` / `job_keys` uncapped |

## Proposed approach

1. **Engine-side caps where semantics allow truncation** (no protocol change):
   `ActivateJobs.max_jobs` and `ActivateJobsByKey.job_keys` clamp to a constant
   (`MAX_JOBS_PER_ACTIVATION`); `ExpireJobs*` and `TriggerTimers` process at most
   `MAX_FANOUT_PER_COMMAND` items in deterministic key order. The rest stays due
   and is picked up by the next tick, which the leader already re-proposes.
2. **Continuation for must-complete fan-out** (`BroadcastSignal`, `CancelInstance`):
   the command processes a deterministic prefix (ordered by subscription / element
   key) and emits a new additive `Event::FanoutContinuation { kind, cursor }`; the
   leader re-proposes a new `Command::ContinueFanout { cursor }` until no cursor is
   emitted. Replay re-applies events, so it is deterministic. Additive variants →
   no `SNAPSHOT_FORMAT_VERSION` bump; golden corpus refreshed.
3. **Pure kernel** `engine/fanout_budget.rs`: `(remaining: usize, cap: usize) ->
   (take: usize, continue: bool)`, with a Kani harness.
4. Adversarial tests per path (scaled down to stay inside CI time).

## Open questions

- Broadcast semantics: a signal broadcast is visible to subscriptions created
  *between* chunks. Acceptable, or must the cursor snapshot the subscriber set?
- Cancel: while a cancel is mid-flight, the instance is in a partially cancelled
  state; should other commands against it be rejected until it finishes?
- Who re-proposes continuations — the leader's tick loop (server) or a
  self-scheduling internal command queue in engine-core?
