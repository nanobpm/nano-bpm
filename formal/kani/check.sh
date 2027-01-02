#!/usr/bin/env bash
# Run the engine-core Kani proof harnesses (#1960). See formal/kani/README.md.
# Installs the pinned cargo-kani on first use (cached by CI under ~/.cargo and
# ~/.kani), then proves each harness with a bounded default unwind.
set -euo pipefail

KANI_VERSION="0.67.0"
# An explicit KANI_UNWIND overrides every harness (--unwind beats
# #[kani::unwind]); otherwise each harness's own attribute wins and 3 is only
# the default for loops a harness does not bound itself.
if [[ -n "${KANI_UNWIND:-}" ]]; then
  UNWIND_ARGS=(--unwind "$KANI_UNWIND")
else
  UNWIND_ARGS=(--default-unwind 3)
fi
# Wall-clock box per harness, including its ~2 min cold `cargo kani` build
# (so ~5 min of verification): one that cannot prove within it must shrink its
# input domain, not be given more time (README "Running").
HARNESS_TIMEOUT="${KANI_HARNESS_TIMEOUT:-420}"
# Memory headroom (#1994, #2040): this percentage of the host's MemTotal is a
# HARD cap enforced while the harness runs (memguard.sh kills the process
# group on crossing it), and also re-checked against the exact post-exit peak,
# so a bound that only fits sometimes fails cleanly every time instead of
# being OOM-killed with the runner.
MAX_RSS_PCT="${KANI_MAX_RSS_PCT:-60}"
# When set, the first failure is recorded there as `<class> <harness> <detail>`
# (class: timeout | verification | vacuous-cover | memory | error) so the
# nightly workflow can file/dedupe an issue by signature.
FAILURE_FILE="${KANI_FAILURE_FILE:-}"
fail() { # class harness detail
  [[ -n "$FAILURE_FILE" ]] && echo "$1 $2 $3" > "$FAILURE_FILE"
  return 0
}
# KANI_REQUIRE_RSS=1 (set by CI) fails a harness whose peak RSS could not be
# measured, so the memory bound can never be skipped silently.
REQUIRE_RSS="${KANI_REQUIRE_RSS:-0}"
mem_total_kb="$(sed -n 's/^MemTotal:\s*\([0-9]*\) kB/\1/p' /proc/meminfo 2>/dev/null || true)"

# Pass harness names to prove only those (CI runs one harness per matrix leg).
ALL_HARNESSES=(
  flow_arrivals_preserve_join_invariant
  job_index_resync_keeps_lockstep
  parallel_join_fires_only_when_every_flow_taken
  join_ready_kernel_total_and_exact
  ack_outcome_kernel_is_consistent
  definition_suspension_step_total_and_exact
  definition_suspension_revision_monotonic
  definition_suspension_seed_never_drops_state
  exporting_phase_watermark_respects_hold
  exporting_phase_aggregate_is_unanimous
  exporting_phase_revision_is_monotonic
  exporting_record_is_ordered
  reseed_finish_never_reconciles_ahead_of_the_gate
  exporting_record_adopts_only_legacy_pauses
  install_stage_step_total_and_exact
  install_stage_staged_total_fits_exact
  install_stage_fragment_step_never_publishes_partial
  resource_deletion_step_total_and_exact
  resource_deletion_distributed_step_is_idempotent
  resource_deletion_successor_latest_is_max_of_rest
  resource_deletion_dispatched_start_exact
  resource_deletion_fence_step_exact
  resource_deletion_finalize_step_exact
  resource_deletion_fence_attempts_exact
  resource_deletion_release_outbox_exact
  resource_deletion_cleanup_intent_iff_committed
  resource_deletion_deferred_cleanup_waits_for_drain
  resource_deletion_release_step_tombstone_wins
  inclusive_join_ready_iff_no_active_path
  gateway_route_exclusive_total_and_sound
  gateway_route_inclusive_total_and_sound
  completion_plan_total_and_sound
  escalation_plan_total_and_sound
  token_flow_initial_state_satisfies_invariants
  token_flow_drain_preserves_invariants
  token_flow_complete_task_preserves_invariants
  step_guard_total_and_exact
  step_budget_bounds_activations
  fanout_chunk_is_bounded_and_progresses
  fanout_byte_cap_fits_the_budget
  signal_output_chunk_fits_and_progresses
  recipient_teardown_never_exceeds_the_budget
  teardown_admission_is_bounded_and_progresses
  scope_teardown_chunk_fits_the_budget
  announcement_stage_fits_the_budget
  teardown_start_metadata_fits_the_budget
  fanout_capped_charge_matches_full_count
  tick_budget_is_shared_and_bounded
  message_start_instances_share_one_root
  listener_chain_order_is_a_grouped_permutation
  event_gateway_trigger_first_wins
  boundary_canceling_gate_decision_total_and_sound
  boundary_canceling_last_deferred_chain_is_none_deferring
  mi_start_total_and_sound
  compensation_trigger_order_total_and_sound
  stranded_completion_total_and_sound
  message_start_next_startable_deferred_is_first_startable
  next_count_is_total_and_inverse
  compensation_target_total_and_exact
  interrupted_tool_picks_newest_dead_member
  dead_tool_release_is_consistent
  adhoc_event_host_drains_only_when_idle
  adhoc_closes_after_listeners_exactly_when_idle
  adhoc_drained_step_total_and_exact
  adhoc_waits_for_tools_total_and_exact
  adhoc_runs_end_listeners_total_and_exact
  adhoc_cancel_keeps_end_listener_total_and_exact
  adhoc_refusal_records_cancel_total_and_exact
  adhoc_completes_now_total_and_exact
  adhoc_cancels_container_job_total_and_exact
  unhandled_error_retry_total_and_exact
  script_result_route_follows_scope_captures
  seeded_result_scope_follows_scope_captures
  handoff_has_outputs_is_exact
  accept_copy_converges_to_newest
  journal_fence_only_before_first_revisioned_record
  message_start_publish_decision_total_and_sound
  deferred_drop_admission_is_bounded
  live_start_admission_is_bounded
  start_message_guard_exact
  publication_decision_kernel_is_safe
  take_flow_arrival_total_and_exact
  active_path_collector_total_and_exact
  start_dispatch_exactly_once_across_redelivery
  start_dispatch_below_latch_journals_nothing_new
  start_dispatch_exactly_once_with_in_flight_copies
  start_dispatch_dedup_kernels_total
  start_admission_shed_never_starts_nor_loses_dispatch
  chain_decide_first_non_abstain
  authorizer_decide_sound_and_complete
  engine_authz_decide_sound_and_complete
  policy_transition_rolls_forward_only
  policy_guard_refuses_only_lockout
  identity_revision_admission_never_rewinds
  cluster_tls_select_mode_is_fail_closed
  cluster_tls_scalar_check_is_sound
  cluster_tls_expiry_is_total
  cluster_channel_never_public
  cluster_tls_signature_cap_is_sound
  cluster_tls_leaf_decision_bounds_signatures
  cluster_tls_handshake_bucket_is_bounded
  cluster_tls_pq_node_trusts_no_classical_ca_by_default
  offheap_recheck_decision_fails_closed
  decide_hold_is_total_and_bounded
  split_batches_tiles
  select_documents_never_sends_an_event_before_its_documents
  takeover_never_two_leaders
  decide_takeover_planned_needs_fence_proof
  genesis_voter_slots_are_distinct
  genesis_placement_is_total
  may_start_on_layout_runs_only_on_the_first_generation
  first_layout_voters_only_from_an_agreeing_majority
  may_vote_only_from_the_known_directory
  identity_at_start_never_takes_another_members_directory
  next_grow_step_is_the_first_unfinished_step
  next_cancel_step_never_removes_a_voter
)
# Harnesses outside engine-core, mapped to their crate dir (relative to the
# repo root). Every other harness runs in engine-core. A `server/` workspace
# member needs the gitignored codegen crates for `cargo metadata`, so those run
# under scripts/with-fmt-stubs.sh (parse-only stubs; the crate does not
# depend on them).
harness_crate() {
  case "$1" in
    chain_decide_first_non_abstain | authorizer_decide_sound_and_complete | \
      cluster_tls_select_mode_is_fail_closed | cluster_tls_scalar_check_is_sound | \
      cluster_tls_expiry_is_total | cluster_tls_signature_cap_is_sound | \
      cluster_tls_leaf_decision_bounds_signatures | \
      cluster_tls_handshake_bucket_is_bounded | \
      cluster_tls_pq_node_trusts_no_classical_ca_by_default | cluster_channel_never_public) echo server/crates/nano-server-net ;;
    offheap_recheck_decision_fails_closed | decide_hold_is_total_and_bounded | \
      split_batches_tiles | select_documents_never_sends_an_event_before_its_documents) echo server/crates/nano-server-storage ;;
    takeover_never_two_leaders | decide_takeover_planned_needs_fence_proof | \
      genesis_voter_slots_are_distinct | genesis_placement_is_total | may_start_on_layout_runs_only_on_the_first_generation | \
      first_layout_voters_only_from_an_agreeing_majority | \
      may_vote_only_from_the_known_directory | identity_at_start_never_takes_another_members_directory | \
      next_grow_step_is_the_first_unfinished_step | next_cancel_step_never_removes_a_voter) echo server/crates/nano-server-runtime ;;
    *) echo engine-core ;;
  esac
}
# `--list` prints the canonical harness list (one per line) and exits; the
# nightly workflow derives its matrix and failure report from it.
if [[ "${1:-}" == --list ]]; then
  printf '%s\n' "${ALL_HARNESSES[@]}"
  exit 0
fi
# `--compile` builds every harness crate the way `cargo kani` does, without
# proving anything (#5279). Kani replaces std's assert macros, so code that is
# clean under rustc can still break its `-D warnings` build; ci.yml runs this on PRs.
COMPILE_ONLY=0
if [[ "${1:-}" == --compile ]]; then
  [[ $# -eq 1 ]] || { echo "usage: check.sh --compile" >&2; exit 2; }
  COMPILE_ONLY=1
  shift
fi
if [[ $# -gt 0 ]]; then
  for h in "$@"; do
    [[ " ${ALL_HARNESSES[*]} " == *" $h "* ]] || { echo "unknown harness: $h" >&2; exit 2; }
  done
  HARNESSES=("$@")
else
  HARNESSES=("${ALL_HARNESSES[@]}")
fi

here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=formal/kani/oom.sh
source "$here/oom.sh"
# shellcheck source=formal/kani/net-retry.sh
source "$here/net-retry.sh"
root="$(cd "$here/../.." && pwd)"
# Linux-only by design: the hard cap needs /proc/meminfo and util-linux setsid
# (memguard.sh). Fail closed rather than run a harness with no memory cap.
# Any failure before a harness starts is a setup failure (#2437): record it as
# `error <harness> setup-failed` so the nightly report never blames the
# harness bound for a host, install or toolchain problem.
setup_failed() { # message
  echo "check.sh: $1" >&2
  local who="all"
  [[ ${#HARNESSES[@]} -eq 1 ]] && who="${HARNESSES[0]}"
  fail error "$who" setup-failed
  exit 2
}
[[ -n "$mem_total_kb" ]] || setup_failed "cannot read MemTotal from /proc/meminfo; check.sh is Linux-only (the memory cap needs it)"
command -v setsid >/dev/null || setup_failed "setsid (util-linux) not found; check.sh is Linux-only (memguard needs it)"
cap_kb=$(( mem_total_kb * MAX_RSS_PCT / 100 ))
if ! cargo kani --version 2>/dev/null | grep -q "$KANI_VERSION"; then
  # `cargo kani --version` can itself trigger first-time setup; a failed
  # download leaves a partial ~/.kani that the directory check below would
  # trust. Clear it so the explicit, retried setup always runs (#2916).
  rm -rf "$HOME/.kani"
  net_retry 4 5 cargo install --locked kani-verifier --version "$KANI_VERSION" || setup_failed "cargo install kani-verifier $KANI_VERSION failed"
fi
# Kani's backing Rust toolchain lives under ~/.rustup and is only symlinked
# from ~/.kani, so a restored ~/.kani cache can hold dangling links. Re-run
# setup whenever the install is absent or any link in it is broken.
if [[ ! -d "$HOME/.kani" ]] || [[ -n "$(find "$HOME/.kani" -xtype l -print -quit)" ]]; then
  rm -rf "$HOME/.kani"
  # The bundle download is a single curl; retry a transient reset (#2916),
  # clearing any half-written install between attempts.
  # shellcheck disable=SC2016 # expanded at retry time, by eval
  NET_RETRY_BEFORE='rm -rf "$HOME/.kani"' net_retry 4 5 cargo kani setup || setup_failed "cargo kani setup failed"
fi

# engine-core and server/ are separate workspaces that build engine-core with
# different features. In one shared CARGO_TARGET_DIR Kani links the wrong copy
# into the other workspace, so a set one is split per workspace (#5279).
shared_target="${CARGO_TARGET_DIR:-}"
enter_crate() { # crate
  cd "$root/$1"
  [[ -z "$shared_target" ]] || export CARGO_TARGET_DIR="$shared_target/kani-${1%%/*}"
}

if [[ $COMPILE_ONLY -eq 1 ]]; then
  crates="$(for h in "${HARNESSES[@]}"; do harness_crate "$h"; done | sort -u)"
  failed=()
  for crate in $crates; do
    wrap=()
    [[ "$crate" == server/* ]] && wrap=("$root/scripts/with-fmt-stubs.sh")
    echo "::group::kani compile $crate"
    rc=0
    (enter_crate "$crate" && "${wrap[@]}" cargo kani --only-codegen) || rc=$?
    echo "::endgroup::"
    if [[ $rc -ne 0 ]]; then
      echo "::error::$crate does not compile under Kani (exit $rc)"
      failed+=("$crate")
    fi
  done
  [[ ${#failed[@]} -eq 0 ]] || exit 1
  echo "kani compile: every harness crate builds"
  exit 0
fi

for h in "${HARNESSES[@]}"; do
  crate="$(harness_crate "$h")"
  enter_crate "$crate"
  wrap=()
  [[ "$crate" == server/* ]] && wrap=("$root/scripts/with-fmt-stubs.sh")
  echo "::group::kani $h"
  start=$(date +%s)
  log="$(mktemp)"
  rc=0
  cover_bad=0
  # Peak memory (#1994): report max RSS via GNU time so each run records how
  # close the harness is to the runner's memory ceiling.
  timefile="$(mktemp)"
  timer=()
  [[ -x /usr/bin/time ]] && timer=(/usr/bin/time -v -o "$timefile")
  # Hard cap (#2040): memguard kills the run the moment its process-group
  # RSS crosses the cap, so an over-budget bound fails cleanly with a
  # `memory` record instead of taking the runner down unreported.
  peakfile="$(mktemp)"
  "$here/memguard.sh" "$cap_kb" "$peakfile" -- \
    timeout "$HARNESS_TIMEOUT" "${timer[@]}" "${wrap[@]}" cargo kani "${UNWIND_ARGS[@]}" --harness "$h" 2>&1 | tee "$log" || rc=$?
  sampled_kb="$(cat "$peakfile" 2>/dev/null || echo 0)"
  rm -f "$peakfile"
  # A kernel-limit refusal (RLIMIT_DATA -> ENOMEM) exits with the tool's own
  # status, not 125; its allocator diagnostic makes it a memory failure too.
  if [[ $rc -ne 0 && $rc -ne 124 && $rc -ne 125 ]] && alloc_oom_in "$log"; then
    rc=125
  fi
  if [[ $rc -eq 125 ]]; then
    echo "::endgroup::"
    echo "::error::kani $h killed at peak RSS $((sampled_kb / 1024)) MiB: over the hard cap of ${MAX_RSS_PCT}% of host memory ($((cap_kb / 1024)) MiB); shrink the bound"
    fail memory "$h" "over-${MAX_RSS_PCT}pct"
    rm -f "$log" "$timefile"
    exit 1
  fi
  echo "::endgroup::"
  elapsed=$(( $(date +%s) - start ))
  grep -E '^(VERIFICATION:|Verification Time:|Complete - )' "$log" || true
  # Kani reports an unreachable `kani::cover!` without failing the run; treat
  # it as a vacuous proof (a guarded branch the harness never exercises).
  # Only cover records count: an ordinary assertion may legitimately be
  # reported UNREACHABLE (e.g. a default match branch) on a passing proof.
  failed_check="$(awk '/^Check [0-9]+: /{name=$3} /Status: FAILURE/{print name; exit}' "$log")"
  if awk '/^Check [0-9]+: /{cover = ($3 ~ /\.cover\./)} cover && /Status: (UNSATISFIABLE|UNREACHABLE)/{found=1} END{exit !found}' "$log"; then
    echo "::error::kani $h has an unsatisfiable/unreachable cover! (vacuous branch)"
    rc=1
    cover_bad=1
  fi
  rm -f "$log"
  peak_kb="$(sed -n 's/^\s*Maximum resident set size (kbytes): //p' "$timefile")"
  rm -f "$timefile"
  # GNU time is exact but optional; the memguard sample is always present.
  if [[ -z "$peak_kb" ]] || (( sampled_kb > peak_kb )); then
    (( sampled_kb > 0 )) && peak_kb="$sampled_kb"
  fi
  if [[ -z "$peak_kb" && "$REQUIRE_RSS" == 1 && $rc -eq 0 ]]; then
    echo "::error::kani $h: peak RSS not measured (neither memguard sample nor /usr/bin/time)"
    fail error "$h" "no-rss"
    exit 1
  fi
  if [[ -n "$peak_kb" ]]; then
    echo "kani $h: peak RSS $((peak_kb / 1024)) MiB, wall ${elapsed}s"
    if [[ -n "$mem_total_kb" ]] && (( peak_kb * 100 > mem_total_kb * MAX_RSS_PCT )); then
      echo "::error::kani $h peak RSS $((peak_kb / 1024)) MiB exceeds ${MAX_RSS_PCT}% of $((mem_total_kb / 1024)) MiB host memory (shrink the bound)"
      [[ $rc -eq 0 ]] && { fail memory "$h" "over-${MAX_RSS_PCT}pct"; exit 1; }
    fi
  fi
  if [[ $rc -ne 0 ]]; then
    if [[ $rc -eq 124 ]]; then fail timeout "$h" "box-${HARNESS_TIMEOUT}s"
    elif [[ $cover_bad -eq 1 ]]; then fail vacuous-cover "$h" "-"
    elif [[ -n "$failed_check" ]]; then fail verification "$h" "$failed_check"
    else fail error "$h" "exit-$rc"; fi
    echo "::error::kani $h failed (exit $rc, ${elapsed}s; 124 = exceeded ${HARNESS_TIMEOUT}s box)"
    exit 1
  fi
  echo "kani $h: VERIFICATION:- SUCCESSFUL in ${elapsed}s"
done
