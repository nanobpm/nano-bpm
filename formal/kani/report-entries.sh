#!/usr/bin/env bash
# List what failed in a nightly Kani run, one `<class> <name> <detail>` line
# each (#4228). Args: the directory of downloaded `kani-outcome-<harness>`
# records. Inputs (env): HARNESSES_JSON (the list job's harness array) and
# GUARD_OUTCOME (its cost-guard step outcome). Prints nothing when all passed.
set -euo pipefail
outcomes="$1"

harnesses="$(jq -r '.[]' <<<"${HARNESSES_JSON:-[]}" 2>/dev/null || true)"

# The guard step is its own failure, never a harness's. Only `success` passes: a
# cancelled or missing outcome is incomplete. Without a list, a guard that never
# started is just a consequence of the list failure below.
case "${GUARD_OUTCOME:-}" in
  success) ;;
  failure) echo "error cost-guard guard-failed" ;;
  '' | skipped) [[ -z "$harnesses" ]] || echo "error cost-guard guard-incomplete" ;;
  *) echo "error cost-guard guard-incomplete" ;;
esac

# Fail closed: with no harness list no proof ran, which is itself a failure.
if [[ -z "$harnesses" ]]; then
  echo "error harness-list list-unavailable"
  exit 0
fi

for h in $harnesses; do
  rec="$outcomes/kani-outcome-$h/record"
  if [[ -s "$rec" ]]; then
    read -r class harness detail < "$rec" || true
  else
    # The leg timed out or lost its runner before recording an outcome.
    class=error harness="$h" detail=timeout-or-lost
  fi
  [[ "$class" == pass ]] && continue
  echo "$class ${harness:-$h} ${detail:-unknown}"
done
exit 0
