#!/usr/bin/env bash
# Render the issue body for a failed nightly Kani leg (#2437).
# Args: MARKER HARNESS CLASS DETAIL RUN_URL. A leg whose proof never ran
# (`setup-failed`) points at the failed setup step, not at the harness. The
# list job's own failures (#4228) name no harness at all.
set -euo pipefail
marker="$1" harness="$2" class="$3" detail="$4" run_url="$5"
# shellcheck disable=SC2016 # backticks are literal Markdown
if [[ "$detail" == setup-failed ]]; then
  printf '%s\n\nNightly Kani leg `%s` failed during setup: **%s** (`%s`). The proof never ran, so this says nothing about the harness bound or the code.\n\nRun: %s\n\nInspect the failed setup step in that run (toolchain install, cache, memory-cap self-check).\n' \
    "$marker" "$harness" "$class" "$detail" "$run_url"
elif [[ "$detail" == guard-failed ]]; then
  printf '%s\n\nThe Kani harness cost guard failed: a harness has no measured peak RSS in formal/kani/README.md, or one over the cap. The proofs ran regardless.\n\nRun: %s\n\nRepro: `formal/kani/cost-guard.sh`. It names each harness to measure with `check.sh`.\n' \
    "$marker" "$run_url"
elif [[ "$detail" == list-unavailable ]]; then
  printf '%s\n\nThe nightly Kani run could not derive its harness list. No proof ran.\n\nRun: %s\n\nRepro: `formal/kani/check.sh --list`. If that works, inspect the `kani (list harnesses)` job in that run.\n' \
    "$marker" "$run_url"
else
  printf '%s\n\nNightly Kani harness `%s` failed: **%s** (`%s`).\n\nRun: %s\n\nRepro: `formal/kani/check.sh %s` (formal/kani/README.md). A harness that fails intermittently is a defect in its bound or in the code, not a flaky test (#1994).\n' \
    "$marker" "$harness" "$class" "$detail" "$run_url" "$harness"
fi
