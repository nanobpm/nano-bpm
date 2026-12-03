#!/usr/bin/env bash
# Verify a PUBLISHED release exactly as users will download it (#2288).
#
#   scripts/verify-published-release.sh <repo> <tag> <outdir> <signer-workflow> <expected-SHA256SUMS>
#
# Fails unless release <tag> of <repo> exists, is NOT a draft, and its assets,
# downloaded fresh into the empty/new <outdir>, pass scripts/verify-release-dir.sh
# (exact SHA256SUMS set, checksums, pinned build provenance), AND its SHA256SUMS
# is byte-for-byte the locally verified <expected-SHA256SUMS> (the build-matrix
# set), so a release that lost a platform binary and its manifest line after
# upload cannot pass on a valid subset. Run it before any
# pointer (plugin marker, S3 `latest/`) is moved to the release, and mirror only
# from <outdir>, so nothing selects or redistributes an unverified or draft release.
# Env: RELEASE_GH_TOKEN (reads <repo>'s release), ATTEST_GH_TOKEN (attestations read),
#      GITHUB_REPOSITORY, GITHUB_REF_NAME.
set -euo pipefail
fail() { echo "::error::$*" >&2; exit 1; }
: "${RELEASE_GH_TOKEN:?}"

repo="$1" tag="$2" out="$3" wf="$4" expected="${5:-}"
[ -n "$expected" ] && [ -f "$expected" ] || fail "expected SHA256SUMS (arg 5) missing: '$expected'"

draft="$(GH_TOKEN="$RELEASE_GH_TOKEN" gh release view "$tag" --repo "$repo" --json isDraft --jq .isDraft)" \
  || fail "release $tag of $repo not found"
[ "$draft" = false ] || fail "release $tag of $repo is a draft (isDraft=$draft); refusing to select it"
[ ! -e "$out" ] || [ -z "$(ls -A "$out")" ] || fail "$out must be empty"
mkdir -p "$out"
GH_TOKEN="$RELEASE_GH_TOKEN" gh release download "$tag" --repo "$repo" --dir "$out"
"$(dirname "$0")/verify-release-dir.sh" "$out" "$wf"
cmp -s "$expected" "$out/SHA256SUMS" \
  || fail "published SHA256SUMS of $tag differs from the verified build set $expected (missing or changed assets)"
