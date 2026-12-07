#!/usr/bin/env bash
# Pages deploy failure alert (#2592), run by pages.yml's `alert` job. A failed
# run on main opens (or comments on) ONE tracking issue labelled
# `pages-deploy-failure`; a later successful run closes it.
# Inputs (env): RESULT (success|failure), RUN_URL, plus gh's GH_TOKEN/GH_REPO.
# Tested by scripts/pages-deploy-alert.test.mjs with a stubbed `gh`.
set -euo pipefail
: "${RESULT:?RESULT must be set}" "${RUN_URL:?RUN_URL must be set}"
label=pages-deploy-failure
open=$(gh issue list --label "$label" --state open --json number --jq '.[0].number // empty')
if [ "$RESULT" = success ]; then
  if [ -n "$open" ]; then
    gh issue close "$open" --comment "Pages deploy succeeded again: $RUN_URL"
  fi
  exit 0
fi
if [ -n "$open" ]; then
  gh issue comment "$open" --body "Pages deploy failed again: $RUN_URL"
else
  gh label create "$label" --color B60205 --description "nanobpm.io Pages deploy is failing" 2>/dev/null || true
  gh issue create --label "$label" \
    --title "nanobpm.io Pages deploy is failing" \
    --body "The Pages deploy on main failed: $RUN_URL. nanobpm.io is not receiving merged changes until this is fixed. This issue closes itself on the next successful deploy."
fi
