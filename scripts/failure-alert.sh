#!/usr/bin/env bash
# Failure alert for a workflow nobody watches (a push or scheduled run). A
# failed run opens (or comments on) ONE tracking issue carrying LABEL; a later
# successful run closes it. Used by the `alert` jobs of pages.yml (#2592) and
# parity-mutation-nightly.yml (#5296).
# Inputs (env): RESULT (success|failure), RUN_URL, LABEL, SUBJECT (names what
# runs, e.g. "nanobpm.io Pages deploy"), IMPACT (one sentence on what stays
# broken until it is fixed), plus gh's GH_TOKEN/GH_REPO.
# Tested by scripts/failure-alert.test.mjs with a stubbed `gh`.
set -euo pipefail
: "${RESULT:?RESULT must be set}" "${RUN_URL:?RUN_URL must be set}" "${LABEL:?LABEL must be set}"
: "${SUBJECT:?SUBJECT must be set}" "${IMPACT:?IMPACT must be set}"
open=$(gh issue list --label "$LABEL" --state open --json number --jq '.[0].number // empty')
if [ "$RESULT" = success ]; then
  if [ -n "$open" ]; then
    gh issue close "$open" --comment "$SUBJECT succeeded again: $RUN_URL"
  fi
  exit 0
fi
if [ -n "$open" ]; then
  gh issue comment "$open" --body "$SUBJECT failed again: $RUN_URL"
else
  gh label create "$LABEL" --color B60205 --description "$SUBJECT is failing" 2>/dev/null || true
  gh issue create --label "$LABEL" \
    --title "$SUBJECT is failing" \
    --body "$SUBJECT failed: $RUN_URL. $IMPACT This issue closes itself on the next successful run."
fi
