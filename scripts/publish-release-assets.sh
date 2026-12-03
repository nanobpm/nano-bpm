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
#   * a published SHA256SUMS must equal ours exactly, so a different build can
#     never fill in an asset an interrupted run did not upload,
#   * an asset already on the release must be fully uploaded and its
#     GitHub-reported sha256 digest (or, without one, its downloaded content)
#     must match ours; anything else fails the step, never replaced,
#   * an asset on the release while SHA256SUMS is not fails (partial earlier
#     upload that cannot be verified),
#   * missing assets are uploaded, SHA256SUMS first.
# Authenticates through GH_TOKEN. Needs gh, jq and sha256sum.
set -euo pipefail

repo="$1" tag="$2" dir="$3" title="$4" notes="$5"
shift 5
create_flags=("$@")
[ ${#create_flags[@]} -gt 0 ] || create_flags=(--verify-tag)

fail() { echo "::error::$*" >&2; exit 1; }

[ -f "$dir/SHA256SUMS" ] || fail "$dir/SHA256SUMS is missing"
(cd "$dir" && sha256sum --check --strict SHA256SUMS)

if ! gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  gh release create "$tag" --repo "$repo" --draft --title "$title" --notes "$notes" "${create_flags[@]}"
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

release="$(gh release view "$tag" --repo "$repo" --json isDraft,assets)"
published="$(jq -r '.assets[].name' <<<"$release")"

# Normalised manifest: "<sum> <name>" sorted, `*` binary markers dropped.
manifest() { awk '{ f = $2; sub(/^\*/, "", f); print $1, f }' "$1" | LC_ALL=C sort; }

if grep -qx SHA256SUMS <<<"$published"; then
  gh release download "$tag" --repo "$repo" --pattern SHA256SUMS --dir "$tmp"
  if [ "$(manifest "$tmp/SHA256SUMS")" != "$(manifest "$dir/SHA256SUMS")" ]; then
    fail "release $tag already carries a SHA256SUMS that differs from this build's; refusing to mix builds (delete the release to re-cut it)"
  fi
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
    mkdir -p "$tmp/dl"
    gh release download "$tag" --repo "$repo" --pattern "$name" --dir "$tmp/dl"
    digest="sha256:$(sha256sum "$tmp/dl/$name" | awk '{ print $1 }')"
  fi
  [ "$digest" = "sha256:$sum" ] \
    || fail "$name on release $tag has digest $digest, this build sha256:$sum; refusing to replace a published asset"
done < <(manifest "$dir/SHA256SUMS")

# SHA256SUMS goes up first, so any later partial upload stays verifiable.
upload() {
  local f="$1" name
  name="$(basename "$f")"
  if grep -qx -- "$name" <<<"$published"; then
    echo "= $name already published"
  else
    gh release upload "$tag" "$f" --repo "$repo"
  fi
}
upload "$dir/SHA256SUMS"
for f in "$dir"/*; do
  [ "$(basename "$f")" = SHA256SUMS ] || upload "$f"
done

if [ "$(jq -r '.isDraft' <<<"$release")" = true ]; then
  gh release edit "$tag" --repo "$repo" --draft=false
fi
