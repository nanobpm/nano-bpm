#!/usr/bin/env bash
# Attach a directory of release assets to a GitHub release, immutably (#2288).
#
#   scripts/publish-release-assets.sh <repo> <tag> <dir> <title> <notes> [<gh release create flags>...]
#
# <dir> must already hold a SHA256SUMS file covering every other file in it
# (written with `sha256sum`). A missing release is created as a DRAFT (with
# the extra `gh release create` flags when given; default `--verify-tag`: the
# tag must already exist in <repo>), every asset is uploaded and verified, and
# only then is the draft published. So a cancelled or failed run never leaves
# a public release with unverifiable or missing assets, and the flow also works
# with GitHub's immutable-releases setting (a published release takes no new
# assets). Assets are never overwritten (`--clobber` is banned by
# scripts/release-supply-chain.test.mjs). On a re-run (fail closed):
#   * every SHA256SUMS line must be exactly `<sha256> <space|*><name>` (#2462),
#   * <dir> must hold exactly SHA256SUMS and the files it lists (no extras),
#   * a published SHA256SUMS must equal ours byte for byte, so a different
#     build can never fill in an asset an interrupted run did not upload,
#   * the release may carry no asset outside SHA256SUMS and its entries,
#   * an asset already on the release must be fully uploaded and its
#     GitHub-reported sha256 digest (or, without one, its downloaded content)
#     must match ours; anything else fails the step, never replaced,
#   * an asset on the release while SHA256SUMS is not fails (partial earlier
#     upload that cannot be verified),
#   * missing assets are uploaded (SHA256SUMS first) ONLY to a draft; an
#     already-public release is a no-op when complete and fails before any
#     upload when incomplete,
#   * before the draft is published, the final asset set must be exactly
#     SHA256SUMS and its entries, re-verified (state, digest, manifest bytes).
# All local checks run before the release is created or touched.
# Authenticates through GH_TOKEN. Needs gh, jq and sha256sum. Portable across GNU
# and BSD userlands (Linux CI, macOS): no GNU-only flags such as `find -printf`,
# `sed -i` or `readlink -f` (guarded by scripts/release-supply-chain.test.mjs).
# Recovery from a failed run (#2403): re-run to adopt the leftover draft; on a
# mismatch, delete the DRAFT (never a published release) and re-run. See RELEASE.md,
# "If something goes wrong".
set -euo pipefail

repo="$1" tag="$2" dir="$3" title="$4" notes="$5"
shift 5
create_flags=("$@")
[ ${#create_flags[@]} -gt 0 ] || create_flags=(--verify-tag)

fail() { echo "::error::$*" >&2; exit 1; }

[ -f "$dir/SHA256SUMS" ] || fail "$dir/SHA256SUMS is missing"
# Whole-line format (#2462): each line is exactly `<64 hex> <space|*><name>`, the name
# free of whitespace and `/`, so the manifest parsed below is the manifest that is checked.
bad_line="$(grep -nvE '^[0-9a-f]{64} [ *][^[:space:]/]+$' "$dir/SHA256SUMS" | head -1 || true)"
[ -z "$bad_line" ] || fail "$dir/SHA256SUMS has a malformed line (want '<sha256>  <name>'): $bad_line"
(cd "$dir" && sha256sum --check --strict SHA256SUMS)

# Names listed in our manifest (`*` binary markers dropped), plus SHA256SUMS.
manifest() { awk '{ f = $2; sub(/^\*/, "", f); print $1, f }' "$1" | LC_ALL=C sort; }
expected="$( { echo SHA256SUMS; manifest "$dir/SHA256SUMS" | awk '{ print $2 }'; } | LC_ALL=C sort -u)"
local_files="$(cd "$dir" && find . -mindepth 1 -maxdepth 1 | sed 's|^\./||' | LC_ALL=C sort)"
[ "$local_files" = "$expected" ] \
  || fail "$dir must hold exactly SHA256SUMS and the files it lists; extra: $(LC_ALL=C comm -23 <(echo "$local_files") <(echo "$expected") | tr '\n' ' ')"

# Local manifest checks run before ANY release change (no stray draft on failure).
if ! gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  gh release create "$tag" --repo "$repo" --draft --title "$title" --notes "$notes" "${create_flags[@]}"
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# Verify every asset present on the release: no extras, SHA256SUMS byte-exact,
# each listed asset fully uploaded with our digest. Sets $release/$published.
verify_remote() {
  release="$(gh release view "$tag" --repo "$repo" --json isDraft,assets)"
  published="$(jq -r '.assets[].name' <<<"$release" | LC_ALL=C sort)"
  local extra sum name state digest
  extra="$(LC_ALL=C comm -23 <(echo "$published" | sed '/^$/d') <(echo "$expected"))"
  [ -z "$extra" ] \
    || fail "release $tag carries assets not listed in this build's SHA256SUMS: $(tr '\n' ' ' <<<"$extra"); delete the release to re-cut it"
  if grep -qx SHA256SUMS <<<"$published"; then
    rm -f "$tmp/SHA256SUMS"
    gh release download "$tag" --repo "$repo" --pattern SHA256SUMS --dir "$tmp"
    cmp -s "$tmp/SHA256SUMS" "$dir/SHA256SUMS" \
      || fail "release $tag carries a SHA256SUMS that differs from this build's; refusing to mix builds (delete the release to re-cut it)"
  fi
  while read -r sum name; do
    grep -qx -- "$name" <<<"$published" || continue
    grep -qx SHA256SUMS <<<"$published" \
      || fail "$name is on release $tag but not covered by its published SHA256SUMS (partial earlier upload?); delete the release to re-cut it"
    state="$(jq -r --arg n "$name" '.assets[] | select(.name == $n) | .state // ""' <<<"$release")"
    [ "$state" = uploaded ] \
      || fail "$name on release $tag is in state '${state:-unknown}', not fully uploaded; delete the release to re-cut it"
    digest="$(jq -r --arg n "$name" '.assets[] | select(.name == $n) | .digest // ""' <<<"$release")"
    if [ -z "$digest" ]; then
      rm -rf "$tmp/dl"; mkdir -p "$tmp/dl"
      gh release download "$tag" --repo "$repo" --pattern "$name" --dir "$tmp/dl"
      digest="sha256:$(sha256sum "$tmp/dl/$name" | awk '{ print $1 }')"
    fi
    [ "$digest" = "sha256:$sum" ] \
      || fail "$name on release $tag has digest $digest, this build sha256:$sum; refusing to replace a published asset"
  done < <(manifest "$dir/SHA256SUMS")
}

verify_remote
draft="$(jq -r '.isDraft' <<<"$release")"

missing="$(LC_ALL=C comm -13 <(echo "$published" | sed '/^$/d') <(echo "$expected"))"
if [ -n "$missing" ] && [ "$draft" != true ]; then
  fail "release $tag is already public but lacks: $(tr '\n' ' ' <<<"$missing"); refusing to modify a published release (delete it to re-cut)"
fi
# SHA256SUMS goes up first, so any later partial upload stays verifiable.
if grep -qx SHA256SUMS <<<"$missing"; then gh release upload "$tag" "$dir/SHA256SUMS" --repo "$repo"; fi
while read -r name; do
  [ -n "$name" ] && [ "$name" != SHA256SUMS ] || continue
  gh release upload "$tag" "$dir/$name" --repo "$repo"
done <<<"$missing"

# Re-verify states, digests and the manifest bytes of what was actually stored.
verify_remote
[ "$published" = "$expected" ] \
  || fail "release $tag assets after upload do not match SHA256SUMS exactly; not publishing"

if [ "$draft" = true ]; then
  # A leftover draft (an earlier cancelled run, or one prepared by hand) keeps
  # whatever body it was created with; set THIS run's notes as it is published,
  # so a stale or empty body never ships (#2520).
  gh release edit "$tag" --repo "$repo" --notes "$notes" --draft=false
fi
