#!/usr/bin/env bash
# Classify one nightly Kani leg's outcome into a one-line record (#2437).
# Inputs (env): HARNESS, OUTCOME (job.status), PROOF_OUTCOME (steps.proof.outcome),
# FAILURE_FILE (check.sh's KANI_FAILURE_FILE). Prints the record on stdout.
set -euo pipefail
if [[ "${OUTCOME:-}" == success ]]; then
  echo pass
elif [[ -n "${FAILURE_FILE:-}" && -s "$FAILURE_FILE" ]]; then
  cat "$FAILURE_FILE"
elif [[ -z "${PROOF_OUTCOME:-}" || "$PROOF_OUTCOME" == skipped ]]; then
  # The proof never started: a setup step failed, so this says nothing
  # about the harness bound.
  echo "error ${HARNESS} setup-failed"
else
  echo "error ${HARNESS} no-result"
fi
