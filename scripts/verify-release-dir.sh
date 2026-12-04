#!/usr/bin/env bash
# Fail unless <dir> is a complete, checksum- AND provenance-verified release set (#2288).
#
#   scripts/verify-release-dir.sh <dir> <signer-workflow>
#
# <dir> must hold exactly SHA256SUMS and the files it lists (no extra, none
# missing), every listed file must match (`sha256sum --check --strict`), and
# every listed file must carry a build-provenance attestation of THIS release:
# `gh attestation verify` pinned to the repo, the tag (refs/tags/<tag>) and the
# publishing workflow <signer-workflow> (e.g. .github/workflows/x.yml), so an
# attestation of another release or workflow does not pass. Fails closed on
# any doubt; there is no skip switch.
# Env: ATTEST_GH_TOKEN (reads this repo's attestations; the workflow's own
#      github.token), GITHUB_REPOSITORY, GITHUB_REF_NAME.
set -euo pipefail

dir="${1:?usage: verify-release-dir.sh <dir> <signer-workflow>}"
wf="${2:?usage: verify-release-dir.sh <dir> <signer-workflow>}"
: "${GITHUB_REPOSITORY:?}" "${GITHUB_REF_NAME:?}" "${ATTEST_GH_TOKEN:?}"

fail() { echo "::error::$*" >&2; exit 1; }

[ -f "$dir/SHA256SUMS" ] || fail "$dir/SHA256SUMS is missing"
names="$(awk '{ f = $2; sub(/^\*/, "", f); print f }' "$dir/SHA256SUMS" | LC_ALL=C sort)"
[ -n "$names" ] || fail "$dir/SHA256SUMS lists no files"
[ "$(uniq -d <<<"$names")" = "" ] || fail "$dir/SHA256SUMS lists a file twice"
expected="$( { echo SHA256SUMS; echo "$names"; } | LC_ALL=C sort)"
actual="$(cd "$dir" && find . -mindepth 1 -maxdepth 1 | sed 's|^\./||' | LC_ALL=C sort)"
[ "$actual" = "$expected" ] \
  || fail "$dir must hold exactly SHA256SUMS and the files it lists; got: $(tr '\n' ' ' <<<"$actual")"
(cd "$dir" && sha256sum --check --strict SHA256SUMS)

while read -r name; do
  GH_TOKEN="$ATTEST_GH_TOKEN" gh attestation verify "$dir/$name" --repo "$GITHUB_REPOSITORY" \
    --source-ref "refs/tags/$GITHUB_REF_NAME" \
    --signer-workflow "$GITHUB_REPOSITORY/$wf" >/dev/null \
    || fail "$name has no build-provenance attestation from $wf at refs/tags/$GITHUB_REF_NAME"
done <<<"$names"
echo "verified $(wc -l <<<"$names" | tr -d ' ') files against SHA256SUMS and their provenance"
