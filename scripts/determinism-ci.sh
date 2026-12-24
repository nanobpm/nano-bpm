#!/usr/bin/env bash
# Determinism CI (ADR 0066 slice 6, #1665).
#
# Re-executes the command corpus (engine-core/examples/determinism/) and
# compares the generated records + canonical state checkpoints across:
#   * hash seeds and process restarts  — `cell` (several fresh processes, each
#     with its own random std hash seed, plus snapshot-restart splits), over
#     both the pre-latch corpus and the post-latch (#2004) corpus;
#   * build profiles and platforms      — `cell` per matrix entry, then
#     `compare` over the per-cell digests;
#   * the previous release              — `prev-release` (re-execution, a
#     mixed-binary split, and HEAD applying the previous release's events,
#     ADR 0074 / #4334);
# and proves the gate can fail:
#   * `canary` — a seeded HashMap-iteration non-determinism MUST be detected.
#
# Usage:
#   scripts/determinism-ci.sh cell OUTDIR [debug|release]
#   scripts/determinism-ci.sh compare DIGEST_FILE...
#   scripts/determinism-ci.sh canary OUTDIR
#   scripts/determinism-ci.sh prev-release OUTDIR [TAG]
#   scripts/determinism-ci.sh prev-tag
#   scripts/determinism-ci.sh strip-head-only RUNNER_RS PREV_ENGINE_DIR
set -euo pipefail
# Bash clears errexit inside $(...) by default, so a failing producer inside a
# command substitution would be masked by a later successful command (e.g. the
# digest printf). Make every substitution inherit errexit (bash >= 4.4).
# shellcheck source=scripts/lib-require-bash.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib-require-bash.sh"
shopt -s inherit_errexit

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENGINE="$ROOT/engine-core"
RUNS="${DET_RUNS:-3}"
STATE_EVERY="${DET_STATE_EVERY:-50}"
RANDOM_INSTANCES="${DET_RANDOM:-400}"

# Resolve Cargo's EFFECTIVE target dir rather than guessing <crate>/target: a
# redirected CARGO_TARGET_DIR (a spaced worktree pins one via .cargo/config.toml,
# #1716) moves the examples, and the guess would read a stale/absent binary.
# shellcheck source=scripts/lib-cargo-target-dir.sh
. "$ROOT/scripts/lib-cargo-target-dir.sh"

sha() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi; }

# build PROFILE — builds the examples in ENGINE (cwd-independent).
build() {
  # Test seam: DET_TEST_BIN points at stub examples, skipping cargo.
  if [ -n "${DET_TEST_BIN:-}" ]; then BIN="$DET_TEST_BIN"; return 0; fi
  local flag=()
  [ "$1" = release ] && flag=(--release)
  (cd "$ENGINE" && cargo build --features serde ${flag[@]+"${flag[@]}"} --example determinism_corpus --example determinism_replay --example event_replay_check)
  # Same cwd ($ENGINE) and manifest as the build above, so a relative
  # CARGO_TARGET_DIR and config discovery resolve exactly as they did for it.
  local target; target=$(cd "$ENGINE" && cargo_target_dir Cargo.toml cargo) || {
    echo "::error::cannot resolve engine-core effective target dir (#1716)"; exit 1;
  }
  BIN="$target/$1/examples"
}

emit() { "$BIN/determinism_corpus" emit "$1" --random "$RANDOM_INSTANCES"; }

# cell_mode OUTDIR [--post-latch] — one corpus through every same-release
# check (fresh processes / hash seeds, restart splits). Prints the corpus and
# run digests as "CORPUS_SHA RUN_SHA". `--post-latch` (#2004) generates the
# corpus under the `event-gateway-runtime-v1` envelope (keys harvested from
# the latched engine) and replays it with `--event-gateway-runtime`, so the
# gateway-owned trigger runtime is determinism-checked too.
cell_mode() {
  # Runs inside $(...) from cmd_cell. Errexit is NOT reliable here (it is
  # ignored if a caller ever puts this call left of `||`/`&&` or in `if`), so
  # every producer is checked explicitly with `|| exit 1`.
  local out="$1" emit_flags=() replay_flags=()
  if [ "${2:-}" = --post-latch ]; then
    emit_flags=(--post-latch); replay_flags=(--event-gateway-runtime)
  fi
  mkdir -p "$out"
  "$BIN/determinism_corpus" emit "$out/corpus.jsonl" --random "$RANDOM_INSTANCES" ${emit_flags[@]+"${emit_flags[@]}"} || exit 1
  local total; total=$(grep -c . "$out/corpus.jsonl") || exit 1
  local ref=""
  for n in $(seq 1 "$RUNS"); do
    "$BIN/determinism_replay" "$out/corpus.jsonl" --out "$out/run$n.jsonl" --state-every "$STATE_EVERY" \
      ${replay_flags[@]+"${replay_flags[@]}"} || exit 1
    local d; d=$(sha "$out/run$n.jsonl") || exit 1
    echo "$out run $n (fresh process / hash seed): $d" >&2
    if [ -z "$ref" ]; then ref="$d"; elif [ "$d" != "$ref" ]; then
      echo "::error::determinism ($out): run $n differs from run 1 (hash-seed / process non-determinism)" >&2
      diff <(head -c 200000 "$out/run1.jsonl") <(head -c 200000 "$out/run$n.jsonl") | head -20 >&2 || true
      exit 1
    fi
  done
  for split in 1 $((total / 3)) $((total / 2 + 1)); do
    "$BIN/determinism_replay" "$out/corpus.jsonl" --out "$out/a.jsonl" --state-every "$STATE_EVERY" \
      --stop-after "$split" --snapshot-out "$out/snap.json" ${replay_flags[@]+"${replay_flags[@]}"} || exit 1
    "$BIN/determinism_replay" "$out/corpus.jsonl" --out "$out/b.jsonl" --state-every "$STATE_EVERY" \
      --resume "$out/snap.json" --start-at "$split" ${replay_flags[@]+"${replay_flags[@]}"} || exit 1
    cat "$out/a.jsonl" "$out/b.jsonl" >"$out/restart.jsonl" || exit 1
    local d; d=$(sha "$out/restart.jsonl") || exit 1
    echo "$out restart at $split: $d" >&2
    if [ "$d" != "$ref" ]; then
      echo "::error::determinism ($out): process restart at entry $split diverges from an uninterrupted run" >&2
      exit 1
    fi
  done
  local corpus_sha; corpus_sha=$(sha "$out/corpus.jsonl") || exit 1
  printf '%s %s' "$corpus_sha" "$ref"
}

cmd_cell() {
  local out="$1" profile="${2:-debug}"
  mkdir -p "$out"
  build "$profile"
  # Pre-latch (the mixed-version / previous-release shape) and post-latch
  # (#2004) corpora; the cell digest covers both.
  local pre post
  # Plain assignments: under set -e a failed substitution aborts here.
  pre=$(cell_mode "$out/pre-latch")
  post=$(cell_mode "$out/post-latch" --post-latch)
  printf '%s %s\n' "$pre" "$post" >"$out/digest.txt"
  echo "cell digest: $(cat "$out/digest.txt")"
}

cmd_compare() {
  [ "$#" -ge 2 ] || { echo "compare needs >= 2 digest files" >&2; exit 2; }
  local ref; ref=$(cat "$1")
  for f in "$@"; do
    echo "$f: $(cat "$f")"
    if [ "$(cat "$f")" != "$ref" ]; then
      echo "::error::determinism: $f differs from $1 (profile/platform non-determinism)"
      exit 1
    fi
  done
  echo "all $# cells agree"
}

cmd_canary() {
  local out="$1"
  mkdir -p "$out"
  build debug
  emit "$out/corpus.jsonl"
  "$BIN/determinism_replay" "$out/corpus.jsonl" --out "$out/c1.jsonl" --canary
  "$BIN/determinism_replay" "$out/corpus.jsonl" --out "$out/c2.jsonl" --canary
  if [ "$(sha "$out/c1.jsonl")" = "$(sha "$out/c2.jsonl")" ]; then
    echo "::error::determinism: the seeded HashMap canary was NOT detected — the gate is blind"
    exit 1
  fi
  echo "canary non-determinism detected (gate is live)"
}

# prev_tag — the newest release tag that does NOT contain HEAD (#2097). On a
# release commit the newest tag points at HEAD itself; picking it compared the
# release against itself (with the head-only lines stripped from one side),
# which is not the previous-release check and produced a phantom divergence.
prev_tag() {
  git -C "$ROOT" tag --list 'v[0-9]*' --sort=-v:refname --no-contains HEAD | head -1
}

# strip_head_only RUNNER_RS PREV_ENGINE_DIR — prints RUNNER_RS for the previous
# release's build. A line marked `determinism:head-only(SYMBOL)` calls engine
# API the previous release may lack; it is dropped ONLY when PREV_ENGINE_DIR/src
# does not define `fn SYMBOL`. Stripping a switch the previous release DOES have
# silently flips its behaviour against head's (#2097). A marker without a
# symbol fails closed.
strip_head_only() {
  local runner="$1" prev="$2" line sym
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      *determinism:head-only*)
        sym=$(printf '%s' "$line" | sed -n 's/.*determinism:head-only(\([A-Za-z_][A-Za-z0-9_]*\)).*/\1/p')
        if [ -z "$sym" ]; then
          echo "::error::head-only marker without a symbol (use determinism:head-only(fn_name)): $line" >&2
          return 1
        fi
        if grep -rqE "fn ${sym}\b" "$prev/src"; then printf '%s\n' "$line"; fi
        ;;
      *) printf '%s\n' "$line" ;;
    esac
  done <"$runner"
}

cmd_prev_release() {
  local out="$1" tag="${2:-}"
  mkdir -p "$out"
  if [ -z "$tag" ]; then
    git -C "$ROOT" fetch --quiet --tags origin || true
    tag=$(prev_tag)
  fi
  [ -n "$tag" ] || { echo "::error::no previous release tag found"; exit 1; }
  echo "previous release: $tag"
  build debug
  emit "$out/corpus.jsonl"

  PREV_SRC="$out/prev-src"
  git -C "$ROOT" worktree remove --force "$PREV_SRC" 2>/dev/null || true
  rm -rf "$PREV_SRC"
  git -C "$ROOT" worktree add --detach "$PREV_SRC" "$tag" >/dev/null
  trap 'git -C "$ROOT" worktree remove --force "$PREV_SRC" 2>/dev/null || true' EXIT
  # The previous release has no runner: build HEAD's (API-minimal) runner
  # against the previous release's engine.
  mkdir -p "$PREV_SRC/engine-core/examples/determinism"
  cp "$ENGINE/examples/determinism_replay.rs" "$PREV_SRC/engine-core/examples/"
  # Lines tagged `determinism:head-only(SYMBOL)` call engine API (e.g. a
  # feature-gate switch, #2004) the previous release may not have; they are
  # kept when it does (#2097).
  strip_head_only "$ENGINE/examples/determinism/runner.rs" "$PREV_SRC/engine-core" \
    >"$PREV_SRC/engine-core/examples/determinism/runner.rs"
  # Build the previous release into an ISOLATED target dir, never the shared
  # one: under an absolute CARGO_TARGET_DIR (#1716) HEAD and the previous
  # release would resolve to the SAME directory, so this build would overwrite
  # HEAD's determinism_replay and both replays below would run the old binary —
  # the cross-release gate would pass without testing HEAD. Export the isolated
  # dir so the build and the resolution below see the same setting; `local`
  # keeps it scoped to this function. Resolve it ABSOLUTE and fail on a space:
  # the previous release's C dependencies (tikv-jemalloc-sys) cannot build under
  # a spaced target dir (#1716), and a relative one would resolve under
  # $PREV_SRC, not $out.
  local prev_target; prev_target=$(mkdir -p "$out/prev-target" && cd "$out/prev-target" && pwd -P)
  case "$prev_target" in
    *" "*) echo "::error::prev-release target dir contains a space ($prev_target); tikv-jemalloc-sys cannot build (#1716). Use a space-free OUTDIR."; exit 1 ;;
  esac
  (export CARGO_TARGET_DIR="$prev_target"; cd "$PREV_SRC/engine-core" && cargo build --features serde --example determinism_replay)
  # Resolve the previous-release binary with that same isolated target dir.
  prev_target=$(cd "$PREV_SRC/engine-core" && CARGO_TARGET_DIR="$prev_target" cargo_target_dir Cargo.toml cargo) || {
    echo "::error::cannot resolve previous-release effective target dir (#1716)"; exit 1;
  }
  local prev_bin="$prev_target/debug/examples/determinism_replay"

  # Probe which entries the old build cannot decode (newer command variants
  # or model shapes), drop them, then replay the same filtered corpus on both.
  # Regenerate (not line-filter) the corpus without them so later keys are
  # re-harvested; it fails if a kept entry's outcome would change. State
  # checkpoints are compared too whenever the snapshot format matches.
  #
  # Every dropped entry must be EXPLAINED by the additive set derived from
  # the golden corpus — vocabulary(golden @ HEAD) − vocabulary(golden @ $tag)
  # — and the kept share must clear the coverage floor; behavioural changes
  # are compared against the ratified divergence allowlist, which expires
  # once $tag is at or past each entry's introducing release (#1698).
  local prev_golden="$out/prev-golden"
  rm -rf "$prev_golden"
  mkdir -p "$prev_golden"
  git -C "$ROOT" archive "$tag" engine-core/tests/fixtures/golden | tar -x -C "$prev_golden"
  local golden=(--golden-head "$ENGINE/tests/fixtures/golden"
    --golden-prev "$prev_golden/engine-core/tests/fixtures/golden")
  "$prev_bin" "$out/corpus.jsonl" --out "$out/probe.jsonl" --skip-undecodable
  "$BIN/determinism_corpus" emit-compatible "$out/probe.jsonl" "$out/compat.jsonl" \
    --random "$RANDOM_INSTANCES" "${golden[@]}"
  "$prev_bin" "$out/compat.jsonl" --out "$out/prev.jsonl" --state-every "$STATE_EVERY"
  "$BIN/determinism_replay" "$out/compat.jsonl" --out "$out/head.jsonl" --state-every "$STATE_EVERY"
  "$BIN/determinism_corpus" cross-release "$out/head.jsonl" "$out/prev.jsonl" \
    --corpus "$out/compat.jsonl" --prev-tag "$tag" \
    --allowlist "$ENGINE/examples/determinism/divergence-allowlist.json" "${golden[@]}"

  mixed_binary_split "$out" "$prev_bin" "$tag" "${golden[@]}"
  event_replay "$out" "$prev_bin"
}

# mixed_split OUT — the corpus index where the previous release hands over
# (its snapshot prev-snap.json covers entries [0, split)).
mixed_split() {
  local total; total=$(grep -c . "$1/compat.jsonl")
  echo $((total / 2))
}

# event_replay OUT PREV_BIN — the standby's cross-release property (ADR 0074
# section 1, #4334). HEAD never re-executes the previous release's commands
# here: it loads the previous release's snapshot and APPLIES its recorded
# events (snapshot + tail, and a full replay), then compares with the
# previous release's live state. A change to what `state::apply` does with an
# event (its meaning), even with its serde shape unchanged, fails it.
event_replay() {
  local out="$1" prev_bin="$2"
  local split; split=$(mixed_split "$out")
  # prev-snap.json (its snapshot at the mixed-binary split) is reused. The
  # new run records a state checkpoint after EVERY entry, so the check
  # compares each intermediate state, not only the final one (which a later
  # deletion or lease expiry could make hide a wrong effect).
  "$prev_bin" "$out/compat.jsonl" --out "$out/prev-final.jsonl" --state-every 1 --snapshot-out "$out/prev-final.json"
  "$BIN/event_replay_check" --records "$out/prev-final.jsonl" --base "$out/prev-snap.json" \
    --base-at "$split" --live "$out/prev-final.json"
}

# mixed_binary_split OUT PREV_BIN TAG GOLDEN_FLAGS... — mixed-binary rollout
# evidence (#2178). The cells above run every replica on ONE binary; a rolling
# upgrade runs an old-binary replica alongside a new one. Here the previous
# release applies the first half of the compatible corpus and writes its
# snapshot (its recovery point); HEAD boots from that snapshot — the upgraded
# replica — and applies the rest. The stitched run must match the
# previous release's run up to the ratified divergence allowlist (the
# allowlist's staleness check reads the whole run, so it is not re-applied
# HEAD-vs-stitched: the stitched suffix already is HEAD). Then the
# upgraded replica applies a stranded-completion repair (#2145), which the
# previous release cannot decode and so never saw (it ships inside the v0.16.0
# quiesced upgrade boundary, with no capability gate), and must emit exactly
# what a HEAD-only replica emits for the same entries — events AND a state
# checkpoint after every entry, so a snapshot handoff that lost an instance,
# a child or its output diverges here even when the tail's repair is a no-op.
# A non-no-op repair across a snapshot handoff at every upgrade position is
# pinned in engine-core/tests/stranded_repair_rollout.rs (SCENARIOS).
mixed_binary_split() {
  local out="$1" prev_bin="$2" tag="$3"; shift 3
  local allow="$ENGINE/examples/determinism/divergence-allowlist.json"
  local total; total=$(grep -c . "$out/compat.jsonl")
  local split; split=$(mixed_split "$out")
  "$prev_bin" "$out/compat.jsonl" --out "$out/mixed-a.jsonl" --state-every "$STATE_EVERY" \
    --stop-after "$split" --snapshot-out "$out/prev-snap.json"
  "$BIN/determinism_replay" "$out/compat.jsonl" --out "$out/mixed-b.jsonl" --state-every "$STATE_EVERY" \
    --resume "$out/prev-snap.json" --start-at "$split" --snapshot-out "$out/mixed-snap.json"
  cat "$out/mixed-a.jsonl" "$out/mixed-b.jsonl" >"$out/mixed.jsonl"
  echo "mixed-binary split at $split of $total: $tag prefix, HEAD suffix"
  "$BIN/determinism_corpus" cross-release "$out/mixed.jsonl" "$out/prev.jsonl" \
    --corpus "$out/compat.jsonl" --prev-tag "$tag" --allowlist "$allow" "$@"

  # Across the boundary: the same tail on the upgraded replica and on a
  # HEAD-only replica of the same corpus.
  "$BIN/determinism_replay" "$out/compat.jsonl" --out "$out/head-full.jsonl" \
    --snapshot-out "$out/head-snap.json"
  boundary_tail >"$out/boundary.jsonl"
  local side
  for side in mixed head; do
    "$BIN/determinism_replay" "$out/boundary.jsonl" --out "$out/$side-boundary.jsonl" \
      --state-every 1 --resume "$out/$side-snap.json"
    if grep -qE '"(err|undecodable)"' "$out/$side-boundary.jsonl"; then
      echo "::error::mixed-binary: the $side replica rejected the upgrade boundary (#2178)"
      cat "$out/$side-boundary.jsonl"
      exit 1
    fi
  done
  # A pre-v5 binary never records `last_root_completed` (#2165), so the
  # upgraded replica legitimately lacks it on instances the previous release
  # last touched. The evidence is only READ for a drained instance (and a
  # drained one lacking it routes the production loader to the replay
  # migrator), so it is erased only where it is inert: instances that still
  # hold an active element. Events, and the evidence on drained instances,
  # stay compared strictly.
  # Likewise a pre-#2198 binary never records `start_message_key`: an
  # instance the previous release started carries no starting-message key,
  # exactly as it would have on that release (the exclusion only applies to
  # instances started under HEAD). It is erased from instance state only;
  # any behavioural difference would still surface in the compared events.
  # Likewise a pre-#3026 binary never records a user task's `terminal_at`: a
  # task the previous release completed or canceled carries none on the
  # upgraded replica. It is erased from user-task state only; the terminal
  # events (and their instants) stay compared strictly.
  # Likewise a pre-#3391 binary never records an instance's migration log
  # (`migrations`): a migration the previous release applied before the
  # handoff is absent from the upgraded replica's log. The log only steers
  # read-model snapshot adoption (an empty log falls back to the legacy
  # re-home), so it is erased from instance state only; the migration
  # events themselves stay compared strictly.
  # Likewise a pre-#3278 binary never records the usage ledger (`usage`):
  # the upgraded replica restores it with unknown coverage and only the
  # usage folded after the handoff, so it legitimately differs from a
  # HEAD-only replica's. It is erased from state only; the usage-creating
  # events stay compared strictly.
  local inert='del(.state.state.usage)
    | (if .state.state.user_tasks then
      .state.state.user_tasks |= map_values(del(.terminal_at))
    else . end)
    | if .state.state.instances then
      .state.state.instances |= map_values(
        del(.start_message_key)
        | del(.migrations)
        | if (.active // {}) != {} then del(.last_root_completed) else . end)
    else . end'
  jq -c "$inert" "$out/mixed-boundary.jsonl" >"$out/mixed-boundary.norm.jsonl"
  jq -c "$inert" "$out/head-boundary.jsonl" >"$out/head-boundary.norm.jsonl"
  if ! cmp -s "$out/mixed-boundary.norm.jsonl" "$out/head-boundary.norm.jsonl"; then
    echo "::error::mixed-binary: the upgraded replica diverged from HEAD across the stranded-repair boundary (#2178)"
    diff "$out/mixed-boundary.norm.jsonl" "$out/head-boundary.norm.jsonl" | head -20 || true
    exit 1
  fi
  echo "mixed-binary: upgraded replica agrees with HEAD across the boundary"
}

# boundary_tail — a stranded-completion repair (#2145) naming no live
# instance (a deterministic no-op on any state), applied after the upgrade.
boundary_tail() {
  local max=18446744073709551615
  printf '{"now":9000000000002,"command":{"RecoverStrandedCompletions":{"instance_keys":[%s],"call_releases":[[%s,%s]]}}}\n' "$max" "$max" "$max"
}

case "${1:-}" in
  cell) shift; cmd_cell "$@" ;;
  compare) shift; cmd_compare "$@" ;;
  canary) shift; cmd_canary "$@" ;;
  prev-release) shift; cmd_prev_release "$@" ;;
  prev-tag) prev_tag ;;
  strip-head-only) shift; strip_head_only "$@" ;;
  *) sed -n '2,22p' "$0"; exit 2 ;;
esac
