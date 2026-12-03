# Kani: code-level proofs over `engine-core` (#1960)

TLA+ (`formal/tla`) proves properties of a *model*; trace validation and fuzzing
link it to `engine-core` by sampling. [Kani](https://github.com/model-checking/kani)
is a bounded model checker over the Rust code itself: within the bound, every
input is covered, and any panic, arithmetic overflow or out-of-bounds access is a
counterexample (the code-level complement of the unwrap/expect ratchet, #1357).

Harnesses are compiled only under `cfg(kani)` (declared in
`engine-core/Cargo.toml`'s `check-cfg`), so normal builds are unaffected.

## What is proven

| Harness | File | Property | Bound |
|---|---|---|---|
| `flow_arrivals_preserve_join_invariant` | `engine-core/src/state/kani_proofs.rs` | Any interleaving of join arrivals (`record`/`add`) and firings (`consume_one_each`) keeps every stored token count positive, entries strictly sorted (one per flow), conserves tokens, never under/overflows. Restates the `TokenFlow.tla` join invariant. Proven over `BoundedArrivals` (fixed-array stand-in, `kani_model.rs`). | 3 ops over 2 symbolic flows (the three-flow case is covered by the `kani_model.rs` refinement test, not by Kani), checked against a ghost count per flow, `add` ≤ 2 tokens; a firing (as in the engine) only once every flow holds a token |
| `job_index_resync_keeps_lockstep` | `engine-core/src/state/kani_proofs.rs` | The `resync_job_index` algorithm — the one index maintainer every job applier arm calls after a state change — keeps `activatable_jobs`, `deferred_jobs` / `deferred_job_deadlines` and `activated_jobs` in lockstep with the job across any two consecutive changes to any of the six job states, with or without a retry backoff (any deadline), at any priority. Proven over `JobIndexes` (bounded-set stand-in, `kani_model.rs`), which shares the membership decision `job_index_membership` with production. | 2 transitions from a `Created` job |
| `parallel_join_fires_only_when_every_flow_taken` | `engine-core/src/state/kani_proofs.rs` | The parallel-diamond join (`P2`, two incoming flows) under the guard `Engine::activate_join` applies: over any arrival order it fires exactly when both flows have been taken, once per full round (`fired == min(from_A, from_B)`), keeps the surplus, and is never left ready-but-waiting. Proven over `BoundedArrivals` (`kani_model.rs`); a `cover!` keeps the firing branch non-vacuous. | 3 arrivals |
| `join_ready_kernel_total_and_exact` | `engine-core/src/engine/join_guard/kani_proofs.rs` | The pure join guard kernel `join_guard::join_ready` (#2010) — the code the Lean refinement proof `formal/lean/Refinement/Proof.lean` is about — never panics or overflows on any graph (including out-of-range targets/live nodes), saturates the Nano-only `unidentified` count, accepts whenever every incoming flow is accounted for, never accepts with no arrival, and for a parallel join accepts exactly when all flows arrived. Two `cover!`s keep the inclusive-accept-with-pending and still-waiting branches non-vacuous. Full functional equality with Zeebe is the Lean proof, not this harness. | 2 nodes, one symbolic out-edge each, 1 live source, 2 incoming flows, unwind 3 (complete: BFS ≤ 2 rounds, ≤ 2 incoming; Kani's unwinding assertions hold). Cost: ~4.4 GiB peak RSS, ~2 min verification (`check.sh`, 4-core/16 GiB host). Unwind 4 exceeded 7 GiB and killed the hosted runner (#2040); 3 nodes / unwind 5 likewise. |
| `ack_outcome_kernel_is_consistent` | `engine-core/src/engine/ack_outcome/kani_proofs.rs` | The pure ack-outcome kernel `ack_outcome::ack_outcome` (#2037) — the answer (`consumed` / `accepted` / `deferred`) the instance partition gives an ack-paced buffered delivery (#1949) — never panics, never accepts an unconsumed delivery, never defers a consumed or accepted one, defers only on a suspended instance, and answers nothing for an absent subscription. Three `cover!`s keep the accepted, deferred and consumed-but-closed branches non-vacuous. Tied to the pre-extraction engine derivation by the exhaustive equivalence test `ack_outcome::tests`. | all 2^6 boolean inputs (no loops); expected to prove in seconds |
| `publication_decision_kernel_is_safe` | `engine-core/src/engine/publication_decision/kani_proofs.rs` | The pure buffered-publication retry / delivery kernel `publication_decision::publication_decision` (#2213, from #1943) never panics; never reports success (publishes) over a still-buffered `messageId` (no false success) or over an already-recorded partition-0 delivery (no double delivery); records a delivery only when keyed by id + message key off the buffering partition; answers a differing retry (variables, or TTL / business id on a TTL-known record) with a 409 mismatch and an identical one with plain ALREADY_EXISTS; and never publishes an expired delivery. Eight `cover!`s keep every decision non-vacuous. Tied to the pre-extraction inline derivation by the exhaustive equivalence test `publication_decision::tests`. | all 2^11 boolean inputs (no loops); expected to prove in seconds |
| `definition_suspension_step_total_and_exact` | `engine-core/src/engine/definition_suspension/kani_proofs.rs` | The pure process-definition suspension kernel (#2177): `suspension_step` never panics, lands on the requested state, changes state (emits `ProcessDefinitionSuspensionChanged`) only when the request differs from the current state, and `creation_allowed` admits a new instance exactly when the resulting state is not suspended. Two `cover!`s keep the change and unchanged branches non-vacuous. Tied to the engine by the exhaustive test `definition_suspension::tests`. | all 2^2 boolean inputs (no loops); expected to prove in seconds |
| `definition_suspension_revision_monotonic` | `engine-core/src/engine/definition_suspension/kani_proofs.rs` | The suspension revision guard (#2177): `revision_applies` admits a `ProcessDefinitionSuspensionChanged` only when its revision is strictly newer than the stored one (or both are the pre-revision `0`, the upgrade boundary), and `next_revision` always yields a revision that applies unless saturated, so reordered or re-seeded transitions converge on every replica. `cover!`s keep the applies and rejects branches non-vacuous. Tied to the engine by `definition_suspension::tests` and the replica-convergence tests in `engine::tests::definition_suspension`. | two unconstrained `u64`s (no loops); expected to prove in seconds |
| `definition_suspension_seed_never_drops_state` | `engine-core/src/engine/definition_suspension/kani_proofs.rs` | The deployment-seed filter (#2186): `seed_carries_suspension` carries a version's suspension state exactly when it ever transitioned (a recorded revision, including the legacy `0`) or is suspended, so a seed never drops a suspension and never adds a record for a never-transitioned active version (which keeps the seed decodable by old-binary peers). `cover!`s keep the carried and skipped branches non-vacuous. Tied to the engine by `engine::tests::definition_suspension::suspension_state_is_replica_identical_across_every_delivery_path` and the `seed_*` tests. | all 2^2 boolean inputs (no loops); expected to prove in seconds |
| `resource_deletion_step_total_and_exact` | `engine-core/src/engine/resource_deletion/kani_proofs.rs` | The pure resource-deletion kernel (#1954): `deletion_step` never panics, reports not-found exactly for an unclassified key, rejects exactly a process definition with live instances, and deletes everything else. Three `cover!`s keep every step non-vacuous. Tied to the engine by the exhaustive test `resource_deletion::tests` and `engine::tests::resource_deletion`. | all 5 kinds x unconstrained `usize` count (no loops); expected to prove in seconds |
| `resource_deletion_distributed_step_is_idempotent` | `engine-core/src/engine/resource_deletion/kani_proofs.rs` | The per-partition copy decision of resource deletion (#1954): `distributed_step` never rejects (no not-found, no live-instance rejection) and is a no-op exactly when the partition already holds the tombstone, so a copy proposed through each partition's Raft log is idempotent and safe to retry. Two `cover!`s keep both branches non-vacuous. Tied to the engine by `resource_deletion::tests` and `engine::tests::resource_deletion`. | one `bool` (no loops); expected to prove in seconds |
| `resource_deletion_successor_latest_is_max_of_rest` | `engine-core/src/engine/resource_deletion/kani_proofs.rs` | The latest-version successor scan of resource deletion (#1954): `successor_latest` never panics, never picks the deleted index, stays in bounds, and picks a maximum of the remaining versions (`None` only when no other version remains), so deleting the latest version re-points the latest-by-id index at the highest survivor. `cover!`s keep the found and empty branches non-vacuous. Tied to the engine by the exhaustive `resource_deletion::tests` and `engine::tests::resource_deletion`. | slices of up to 4 unconstrained `i32`s, unwind 5; expected to prove in seconds |
| `inclusive_join_ready_iff_no_active_path` | `engine-core/src/engine/join_guard/kani_proofs.rs` | #2024: an inclusive join with at least one but not every incoming flow taken fires (`join_ready`) **iff** no live token can still reach an untaken incoming flow (checked against a closed-form reachability oracle, so CBMC runs one search); with every flow taken it fires regardless of live tokens, with none it never fires. Two `cover!`s keep the held-by-live-path and live-token-that-cannot-reach branches non-vacuous. | 2 nodes (node 1 = join), one symbolic edge out of node 0, 1 live source, 2 incoming flows, unwind 3 (complete; same order of cost as `join_ready_kernel_total_and_exact`). Unwind 4 exceeded the hard memory cap on the hosted runner (#2040). |
| `event_gateway_trigger_first_wins` | `engine-core/src/engine/event_gateway_trigger.rs` | #2004: the pure event-based gateway trigger kernel `decide` is total and accepts only the first trigger of a real subscription target (an index below the gateway's target count); a gateway already triggered rejects every later one. Two `cover!`s keep the accept and reject branches non-vacuous. | scalar inputs, no loops (seconds) |
| `mi_start_total_and_sound` | `engine-core/src/engine/mi_start.rs` | #2108: the pure multi-instance start kernel `mi_start::mi_start` (the decision half of `first_mi_step`) is total, completes exactly an empty loop, starts the first child directly exactly for a non-empty sequential loop and takes the batch hop exactly for a non-empty parallel loop. Three `cover!`s keep every branch non-vacuous. Exhaustive unit test `mi_start::tests`. | scalar inputs, no loops (seconds) |
| `gateway_route_exclusive_total_and_sound` | `engine-core/src/engine/gateway_route/kani_proofs.rs` | #1983: the pure exclusive split-gateway route kernel `gateway_route::select_exclusive` (called by `Engine::select_exclusive_flow` after it evaluates the conditions) never panics, only takes an in-range flow that is not failing/erroring, takes the first holding condition ahead of every fallback, takes the default only when every other flow fails, reports an error only at an erroring condition, and reports no-match only when every flow fails. `cover!` keeps the default and non-empty no-match branches non-vacuous. Equivalence with the pre-#1983 engine loop: exhaustive unit test over every guard sequence ≤ 5 flows (`gateway_route/tests.rs`). | ≤ 3 flows (any of the 5 guards each), unwind 4. Cost: not yet measured on the hosted runner (the first nightly leg reports peak RSS / wall); expected small (no heap, ≤ 3 iterations). |
| `gateway_route_inclusive_total_and_sound` | `engine-core/src/engine/gateway_route/kani_proofs.rs` | #1983: `gateway_route::select_inclusive` never panics (also with a mask shorter than the flows), marks every holding/unconditional flow and nothing failing/erroring, returns the exact marked count (≥ 1), and marks the default only when no other flow is taken; errors/no-match as for exclusive. `cover!` keeps a two-flow selection non-vacuous. | ≤ 3 flows, mask ≤ 3, unwind 4. Cost: as above. |
| `completion_plan_total_and_sound` | `engine-core/src/engine/completion_step/kani_proofs.rs` | #2049: the pure completion-step kernel `completion_step::completion_plan` (shared by `Engine::complete`'s inline tail and `Engine::finalize_completion` via `Engine::route_completion`) never panics; a pending compensation handler always routes back and never registers compensation; link throws / error ends route by kind; only an event-based gateway's flows race; taking flows always registers compensation first. Two `cover!`s keep the deferred error-end and racing branches non-vacuous. Equivalence with the pre-#2049 engine branch order: exhaustive unit test `completion_step/tests.rs`. | all 2×2×5 inputs (no loops). Cost: ~14 s (`check.sh`, local host) |
| `escalation_plan_total_and_sound` | `engine-core/src/engine/completion_step/kani_proofs.rs` | #2049: `completion_step::escalation_plan` (decision half of `Engine::raise_escalation_from_throw`) never panics; the throw's token continues unless an interrupting catch takes it; no catch step exactly when uncaught. `cover!`s keep the interrupting-boundary and non-interrupting-ESP branches non-vacuous. | all 5 catch shapes (no loops). Cost: ~10 s |
| `token_flow_initial_state_satisfies_invariants` | `engine-core/src/engine/token_flow/kani_proofs.rs` | #2050: base case of the `TokenFlow.tla` token invariants over the extracted kernels. A bounded token-flow machine (`engine/token_flow.rs`, `cfg(any(test, kani))`) holds only the spec's bookkeeping (`pending`, `joinTokens`, element instances) and delegates every decision to the production kernels (`completion_step::activation_route` / `completion_plan`, `gateway_route::select_exclusive` / `select_inclusive`, `join_guard::join_decision` / `distinct_taken` / `has_active_path`). The inclusive join's active-path search is an unconstrained oracle under Kani (`token_flow::active_path`): a sound over-approximation, as the invariants must hold whichever way the join decides; the search itself is proved by `inclusive_join_ready_iff_no_active_path` / `join_ready_kernel_total_and_exact`, and the unit tests run the real kernel (incl. `inclusive_join_waits_for_live_sibling_then_fires`). On every graph and start flow the creation state satisfies **no element instance is both active and completed** and **every token is an active element instance or a taken flow** (in transit, or held on a join's incoming flow) against a ghost count updated only from kernel outputs. Random-run test: `token_flow/tests.rs` (20 000 graphs × 12 steps). | 3 nodes, 3 flows, unwind 4. Cost: 10 s wall, 722 MiB peak RSS (hosted runner, PR Kani run 45874142925). |
| `token_flow_drain_preserves_invariants` | `engine-core/src/engine/token_flow/kani_proofs.rs` | #2050: inductive step (drain). From **any** state satisfying both invariants (per-flow counts ≤ 2, 3 instance slots), on any graph (any kinds and wiring, inclusive joins included), draining any flow with any guards keeps both invariants; a refused drain changes nothing. This is single-step preservation from bounded pre-states: the bounded domain (counts ≤ 2, 3 slots) is not closed under transitions (e.g. completing a task with three self-flows and pending `[2,0,0]` yields `[3,1,1]`), so with the base case it covers step sequences only while they stay inside the bound; longer runs are exercised by the random-run unit tests, not proved. `cover!`s keep a join firing, an inclusive join holding and an exclusive split routing non-vacuous. | 3 nodes, 3 flows, 3 slots, counts ≤ 2, 1 step, unwind 4 (complete: every loop is over ≤ 3 elements). Cost: 15 s wall, 794 MiB peak RSS (as above). |
| `token_flow_complete_task_preserves_invariants` | `engine-core/src/engine/token_flow/kani_proofs.rs` | #2050: inductive step (task completion), as above for `CompleteTask` on any slot. `cover!` keeps a completion non-vacuous. | as above. Cost: 16 s wall, 824 MiB peak RSS (as above). |
| `step_guard_total_and_exact` | `engine-core/src/engine/step_guard/kani_proofs.rs` | #2107: the pure queued-step liveness kernel `step_guard::step_is_stale` (the decision half of `Engine::step_targets_dead_scope`, incl. Zeebe's `hasActiveFlowScopeInstance` guard for a called child's activation) keeps a step exactly when its instance is present and not terminated and no checked scope / element instance / owner is dead. Two `cover!`s keep the kept-with-live-targets and dropped-with-live-instance branches non-vacuous. Exhaustive unit test: `step_guard/tests.rs` (all 108 inputs). | Whole input space (2 bools, 3 three-valued targets), no loops. Cost: seconds, negligible RSS. |
| `step_budget_bounds_activations` | `engine-core/src/engine/step_budget/kani_proofs.rs` | #2301: the per-command activation budget kernel `step_budget::admit` (consulted by `Engine::charge_activation` for every element activation and join firing, per instance and drain) is total, never charges past the budget, runs an activation exactly while budget remains and parks it otherwise; over a sequence of attempts the admitted activations never exceed the budget, which is what makes every command's drain finite (a wait-free cycle parks on a `STEP_BUDGET_EXCEEDED` incident). `cover!` keeps a run-to-exhaustion path non-vacuous. Exhaustive unit test: `step_budget/tests.rs`. | Symbolic `u32` budget and start count, 5 attempts, unwind 6. Cost: seconds (not yet measured on the hosted runner). |
| `start_message_guard_exact` | `engine-core/src/engine/start_message_guard/kani_proofs.rs` | #2198: the pure kernel `start_message_guard::is_starting_message`, shared by the publish-time subscription match and `Engine::next_buffered_candidate`, excludes a message exactly when it is the instance's starting message. Two `cover!`s keep the excluded and kept-with-a-starting-message branches non-vacuous. Exhaustive unit test: `start_message_guard/tests.rs`. | Whole input space (`Option<u64>`, `u64`), no loops. Cost: seconds, negligible RSS. |
| `stranded_completion_total_and_sound` | `engine-core/src/engine/stranded_completion/kani_proofs.rs` | #2087: the stranded-completion safety-net kernel `stranded_completion::decide` (called by `Engine::stranded_completion_repair`) never panics, completes end-event tokens only for an active instance whose every token rests on a plain end event with no pending job/incident, and completes a drained (zero-token) active instance only when its last journaled step completed a plain root-scope end event and it owns no pending job/incident (#2165), and releases a parent only for a completed child with no live sibling on the call and no pending job/open incident on the call-activity token itself (e.g. a failed output mapping). `cover!` keeps all three repair branches non-vacuous. Exhaustive unit tests: `stranded_completion/tests.rs`. | Unbounded symbolic inputs (no loops, no heap). Cost: not yet measured on the hosted runner; expected trivial. |
| `message_start_publish_decision_total_and_sound` | `engine-core/src/engine/message_start_lock.rs` | #2137: the message-start lock decision (`publish_decision`) is total, starts unlocked exactly for an empty correlation key, takes the lock exactly when it is free, defers exactly a held lock with a TTL > 0 and drops exactly a held lock with TTL 0. `cover!`s keep the defer and drop branches non-vacuous. | Symbolic `bool`, `bool`, `u64`; no loops. Cost: seconds (not yet measured on the hosted runner). |
| `message_start_next_startable_deferred_is_first_startable` | `engine-core/src/engine/message_start_lock.rs` | #2137: the release scan `next_startable_deferred` (the same kernel production calls) is total and returns the first deferred start (publish order) that is live (`deadline > now`) and whose definition is not suspended, or `None`. `cover!`s keep the skip-an-expired and skip-a-suspended branches non-vacuous. | Up to 3 entries, unwind 4 (complete). Cost: seconds (not yet measured on the hosted runner). |
| `take_flow_arrival_total_and_exact` | `engine-core/src/engine/join_bookkeeping/kani_proofs.rs` | #2048: the pure kernels `join_bookkeeping::join_kind_of` / `take_flow_counts_arrival` (the decision half of `Engine::join_kind` and of `Engine::take_flow`'s `ParallelJoinTokenArrived`) are total; a taken flow counts a join arrival exactly when its target is a parallel or inclusive gateway with more than one incoming flow, and the join kind follows the gateway kind. `cover!`s keep the counted and the single-incoming-gateway branches non-vacuous. Equivalence with the pre-#2048 inline derivation: exhaustive unit tests `join_bookkeeping/tests.rs`. | scalar inputs, no loops (seconds) |
| `active_path_collector_total_and_exact` | `engine-core/src/engine/join_bookkeeping/kani_proofs.rs` | #2048: the decisions of the inclusive join's active-path collector (`Engine::has_active_path_to`, `JoinGraph::collect`) — `source_is_live` admits an active element / in-transit flow activation / triggered catch exactly when it is in the join's instance and scope and is not the join; `flow_tokens` is `0` off the join and saturates into `u32`; `live_indices` keeps exactly the resolved sources, in order. `cover!`s keep the live-triggered-catch, rejected-active-element and two-resolved-sources branches non-vacuous. Equivalence: `join_bookkeeping/tests.rs`. | 3 resolved sources, unwind 4 (complete). Cost: not yet measured on the hosted runner; expected seconds (one 3-element loop). |

The earlier engine-level diamond harness (full deploy + create-instance through `Engine::apply_command`) did not prove inside the CI box — it needed unwind 24 over the whole command path — so it was replaced by the pure join transition above.

## Stand-in types (#1994)

The heap-backed production types (`Vec<(IncomingFlow, usize)>`, `BTreeMap` /
`BTreeSet`) do not fit a GitHub-hosted runner (OOM / formula build > 7 min), so
all three harnesses prove over the fixed-size, bounded-length stand-ins in
`engine-core/src/state/kani_model.rs`. The stand-ins are tied to production by
the `state::kani_model::refinement` unit tests, which run stand-in and
production through **every** operation sequence up to a bound (4 arrival ops
over 3 flows; 3 job transitions over 6 states × 3 backoffs × 4 priorities) and
assert identical observable state.

The three `state` harnesses declare `#[kani::unwind(4)]` (capacity-3 array loops + exit); `join_ready_kernel_total_and_exact` declares `#[kani::unwind(3)]` (its loops run at most twice); `--default-unwind 3` covers anything else. Never raise an unwind beyond the loops' real bound: each extra round multiplies the formula (#2040). Setting `KANI_UNWIND` passes `--unwind`, overriding every harness.

## Running

```bash
formal/kani/check.sh            # every harness; installs the pinned kani-verifier on first use
formal/kani/check.sh <harness>  # just that harness
```

`check.sh` is **Linux-only**: its hard memory cap (`memguard.sh`) reads
`/proc/meminfo` and needs util-linux `setsid` and `ps -g`. On other hosts it
exits 2 rather than run a harness uncapped; use a Linux VM/container (or the
nightly workflow) there.

### CI: nightly, non-gating

Kani is **not** a PR gate. `.github/workflows/kani-nightly.yml` runs every
harness nightly (and on `workflow_dispatch`, and on PRs that touch the harnesses
as a non-required preview) on a GitHub-hosted `ubuntu-24.04` runner, one matrix
leg per harness. It is never a required check.

Each harness is boxed by `check.sh`:

- **Wall time:** `KANI_HARNESS_TIMEOUT` seconds (default 420: a ~2 min cold
  build plus ~5 min of verification).
- **Memory (hard cap, #2040):** `KANI_MAX_RSS_PCT` (default 60) percent of
  host memory is enforced *while the harness runs*: `formal/kani/memguard.sh`
  first sets a kernel-backed `RLIMIT_DATA` of the cap on every process (so a
  burst allocation fails in the kernel, between samples) and, where a
  transient systemd scope can be created (user manager or passwordless
  `sudo`), an aggregate cgroup `MemoryMax` of cap + 25% with no swap, so
  concurrent sub-cap bursts cannot sum past it either; then it runs it in its
  own process group, samples the group's total RSS every second and kills it
  the moment it crosses the cap, failing the leg cleanly with a
  `memory` record (`kani <harness> killed at peak RSS …: over the hard cap`).
  An allocation the kernel limit refuses exits with the tool's own status, so
  `check.sh` also records `memory` when the output carries an allocator OOM
  diagnostic (CBMC `Out of memory`, `std::bad_alloc`, …; the one definition is
  `formal/kani/oom.sh`, exercised by the self-check).
  A post-exit check alone could never fire on a harness that exhausts memory,
  because the OOM killer takes the runner down first and nothing is reported.
  Peak RSS (exact via `/usr/bin/time -v` when installed, else the sample) is
  printed with the wall time (`kani <harness>: peak RSS <n> MiB, wall <s>s`),
  and a harness over the cap **fails even if it proved**.
  `formal/kani/memguard-selftest.sh` (run in every leg before the harness)
  proves both layers: a slow tree-wide overrun is killed by the sampler, and a
  single 2 GiB burst is refused by the kernel limit, and (when scoped) four
  concurrent 200 MiB bursts are stopped by the cgroup limit.

The per-run cost is in each leg's job summary. A harness that passes on one run
and is killed on the next is a defect in the harness bound, not a flaky test:
shrink its bound or replace it with a smaller transition rather than tuning
the solver.

The `report failures` job runs whenever any leg did not succeed — including
a leg cancelled or lost with its runner, which uploads no outcome record and
is reported as `timeout-or-lost`. On PR previews it writes the failures to the
job summary and fails; only scheduled/dispatched runs file issues.

A failing scheduled run files an issue titled `kani: <harness> <class>`, with a
`<!-- kani-signature:… -->` marker built from the failure class
(`timeout | verification | vacuous-cover | memory | error`), the harness and the
first failed check. If an open issue already has that signature, the run
comments on it instead of filing a duplicate. This is the same dedupe-by-signature
pattern the nightly fuzz workflows use.

Self-hosted runs with larger bounds are deferred until engine-core has more
provable code (#1983).

## Defects found

None so far. Any counterexample is filed as an issue and fixed red/green.

Further harnesses (bounded `kani::any()` graphs from the `formal/corpus`
vocabulary, `take_flow` / `has_active_path_to`) are tracked in the follow-up
checklist issue.
