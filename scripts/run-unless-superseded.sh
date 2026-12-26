#!/usr/bin/env bash
# Runs <cmd...> for a pull_request run and stops it, with SUCCESS, once the PR's
# head moves past the commit this run was started for (#2974).
#
# Why not `concurrency: cancel-in-progress`: a superseded run would then leave a
# CANCELLED check on the PR, and a CANCELLED check blocks the merge (#2768,
# https://github.com/nanobpm/nano-bpm/pull/2944). Here the old run notices the
# new push itself, kills its build and exits 0, so its check reports success
# for a commit that is no longer the head, while the new push's run does the
# real build. The runner (a macOS one, for the darwin dry run) is freed within
# one poll interval.
#
# Usage: run-unless-superseded.sh <cmd...>
# Env:   GH_TOKEN, GITHUB_REPOSITORY, PR_NUMBER, PR_HEAD_SHA,
#        SUPERSEDE_POLL_SECONDS (default 60)
set -euo pipefail
: "${GITHUB_REPOSITORY:?}" "${PR_NUMBER:?}" "${PR_HEAD_SHA:?}"
poll="${SUPERSEDE_POLL_SECONDS:-60}"

current_head() {
  gh api "repos/$GITHUB_REPOSITORY/pulls/$PR_NUMBER" --jq .head.sha 2>/dev/null || true
}

superseded() {
  local head
  head="$(current_head)"
  # An unreadable head (API hiccup) never stops the build: fail open to building.
  [ -n "$head" ] && [ "$head" != "$PR_HEAD_SHA" ]
}

if superseded; then
  echo "::notice::PR #$PR_NUMBER head moved past $PR_HEAD_SHA before the build started; skipping (the newer run builds)"
  exit 0
fi

# Job control gives the command its own process group, so a stop reaches the
# whole build tree (cargo, rustc, cc, the linker), not just the top process.
set -m
"$@" &
pid=$!
set +m
while kill -0 "$pid" 2>/dev/null; do
  sleep "$poll" &
  wait $! || true
  kill -0 "$pid" 2>/dev/null || break
  if superseded; then
    echo "::notice::PR #$PR_NUMBER head moved past $PR_HEAD_SHA; stopping this superseded build (the newer run builds)"
    kill -TERM -- "-$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    exit 0
  fi
done
wait "$pid"
