#!/usr/bin/env bash
# Fail unless <dir> holds exactly one file per build-matrix leg (#2288).
#
# A pattern download (actions/download-artifact `pattern:`) succeeds with only
# the artifacts still available, so an expired or deleted artifact would let a
# release ship without that platform. The expected set is DERIVED from the run
# itself, not restated: every build leg is named `Build <asset>` (the workflow's
# `name: Build ${{ matrix.asset }}`), so the run's `Build ` jobs are the matrix.
#
# Jobs from EVERY attempt count (`filter=all`), deduplicated: a failed-jobs or
# publish-only re-run does not re-list the Build legs that succeeded earlier, yet
# their artifacts are still downloaded. A failed attempt's skipped, never-expanded
# matrix job is named literally `Build ${{ matrix.asset }}` (#2860), so skipped
# jobs and unexpanded (`${{`) names are excluded.
#
# A leg may ship companion binaries next to its asset (#4599: nano-exporter
# with each server binary). Each `<asset-prefix>=<companion-prefix>` argument
# adds, for every leg asset starting with <asset-prefix>, the same name with
# that prefix swapped for <companion-prefix>, so the companion set is derived
# from the same legs and a missing companion fails like a missing leg.
#
# Usage: verify-release-artifacts.sh <dir> [<asset-prefix>=<companion-prefix> ...]
# Env:   GH_TOKEN (actions: read), GITHUB_REPOSITORY, GITHUB_RUN_ID
set -euo pipefail

dir="${1:?usage: verify-release-artifacts.sh <dir> [<asset-prefix>=<companion-prefix> ...]}"
shift
: "${GITHUB_REPOSITORY:?}" "${GITHUB_RUN_ID:?}"

# shellcheck disable=SC2016 # `${{` is a literal jq string, not a shell expansion
expected="$(gh api --paginate "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/jobs?filter=all&per_page=100" \
  --jq '.jobs[] | select(.conclusion != "skipped") | .name | select(startswith("Build ") and (contains("${{") | not)) | sub("^Build "; "")' \
  | LC_ALL=C sort -u)"
if [ -z "$expected" ]; then
  echo "::error::no 'Build <asset>' jobs found in run $GITHUB_RUN_ID; cannot verify the artifact set" >&2
  exit 1
fi
legs="$expected"
for map in "$@"; do
  from="${map%%=*}"; to="${map#*=}"
  if [ "$from" = "$map" ] || [ -z "$from" ] || [ -z "$to" ]; then
    echo "::error::bad companion mapping '$map' (want <asset-prefix>=<companion-prefix>)" >&2
    exit 2
  fi
  companions="$(printf '%s\n' "$legs" | while IFS= read -r a; do
    if [[ "$a" == "$from"* ]]; then printf '%s%s\n' "$to" "${a#"$from"}"; fi
  done)"
  if [ -z "$companions" ]; then
    echo "::error::no build leg asset starts with '$from'; companion '$to' cannot be derived" >&2
    exit 1
  fi
  expected="$(printf '%s\n%s\n' "$expected" "$companions" | LC_ALL=C sort -u)"
done
# No exemption for SHA256SUMS: this runs before the manifest is written, so a
# downloaded one would be hashed into (and attested in) the new manifest.
actual="$(cd "$dir" && ls -A | LC_ALL=C sort)"

if [ "$expected" != "$actual" ]; then
  echo "::error::downloaded artifacts do not match the build matrix" >&2
  diff <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") >&2 || true
  exit 1
fi
echo "verified $(printf '%s\n' "$expected" | wc -l | tr -d ' ') artifacts against the build matrix"
