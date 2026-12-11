#!/usr/bin/env bash
# Fail unless <dir> holds exactly one file per build-matrix leg (#2288).
#
# A pattern download (actions/download-artifact `pattern:`) succeeds with only
# the artifacts still available, so an expired or deleted artifact would let a
# release ship without that platform. The expected set is DERIVED from the run
# itself, not restated: every build leg is named `Build <asset>` (the workflow's
# `name: Build ${{ matrix.asset }}`), so the run's `Build ` jobs are the matrix.
#
# Only the CURRENT attempt's jobs count (#2860): `jobs?filter=all` also returns
# earlier attempts, and a failed attempt's skipped, never-expanded matrix job is
# named literally `Build ${{ matrix.asset }}`, so every re-run failed. Skipped
# jobs and unexpanded (`${{`) names are ignored too, as a second line of defence.
#
# Usage: verify-release-artifacts.sh <dir>
# Env:   GH_TOKEN (actions: read), GITHUB_REPOSITORY, GITHUB_RUN_ID,
#        GITHUB_RUN_ATTEMPT
set -euo pipefail

dir="${1:?usage: verify-release-artifacts.sh <dir>}"
: "${GITHUB_REPOSITORY:?}" "${GITHUB_RUN_ID:?}" "${GITHUB_RUN_ATTEMPT:?}"

# shellcheck disable=SC2016 # `${{` is a literal jq string, not a shell expansion
expected="$(gh api --paginate "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/attempts/$GITHUB_RUN_ATTEMPT/jobs?per_page=100" \
  --jq '.jobs[] | select(.conclusion != "skipped") | .name | select(startswith("Build ") and (contains("${{") | not)) | sub("^Build "; "")' \
  | LC_ALL=C sort -u)"
if [ -z "$expected" ]; then
  echo "::error::no 'Build <asset>' jobs found in run $GITHUB_RUN_ID attempt $GITHUB_RUN_ATTEMPT; cannot verify the artifact set" >&2
  exit 1
fi
# No exemption for SHA256SUMS: this runs before the manifest is written, so a
# downloaded one would be hashed into (and attested in) the new manifest.
actual="$(cd "$dir" && ls -A | LC_ALL=C sort)"

if [ "$expected" != "$actual" ]; then
  echo "::error::downloaded artifacts do not match the build matrix" >&2
  diff <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") >&2 || true
  exit 1
fi
echo "verified $(printf '%s\n' "$expected" | wc -l | tr -d ' ') artifacts against the build matrix"
