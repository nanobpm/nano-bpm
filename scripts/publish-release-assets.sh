#!/usr/bin/env bash
# Attach a directory of release assets to a GitHub release, immutably (#2288).
#
#   scripts/publish-release-assets.sh <repo> <tag> <dir> <title> <notes> [<gh release create flags>...]
#
# <dir> must already hold a SHA256SUMS file covering every other file in it
# (written with `sha256sum`). The release is created if absent, with the extra
# `gh release create` flags when given (default `--verify-tag`: the tag must
# already exist in <repo>). Assets are
# never overwritten (`--clobber` is banned by scripts/release-supply-chain.test.mjs):
#   * an asset already on the release is left alone when its published
#     SHA256SUMS line matches ours (an idempotent re-run of the same build),
#   * a published asset whose checksum DIFFERS fails the step — a published
#     binary is never silently replaced; delete the release to re-cut it,
#   * missing assets are uploaded.
# Authenticates through GH_TOKEN.
set -euo pipefail

repo="$1" tag="$2" dir="$3" title="$4" notes="$5"
shift 5
create_flags=("$@")
[ ${#create_flags[@]} -gt 0 ] || create_flags=(--verify-tag)

[ -f "$dir/SHA256SUMS" ] || { echo "::error::$dir/SHA256SUMS is missing" >&2; exit 1; }
(cd "$dir" && sha256sum --check --strict SHA256SUMS)

if ! gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  gh release create "$tag" --repo "$repo" --title "$title" --notes "$notes" "${create_flags[@]}"
fi

published="$(gh release view "$tag" --repo "$repo" --json assets -q '.assets[].name')"
if grep -qx SHA256SUMS <<<"$published"; then
  tmp="$(mktemp -d)"
  trap 'rm -rf "$tmp"' EXIT
  gh release download "$tag" --repo "$repo" --pattern SHA256SUMS --dir "$tmp"
  theirs_file="$tmp/SHA256SUMS"
else
  theirs_file=/dev/null
fi
# Fail closed: every one of our assets already on the release must be covered
# by the published SHA256SUMS with the same checksum. A partial earlier run
# (binaries uploaded, SHA256SUMS not) leaves assets we cannot verify, so they
# are refused rather than skipped as "already published".
while read -r sum name; do
  name="${name#\*}"
  grep -qx -- "$name" <<<"$published" || continue
  theirs="$(awk -v n="$name" '{ f = $2; sub(/^\*/, "", f) } f == n { print $1 }' "$theirs_file")"
  if [ -z "$theirs" ]; then
    echo "::error::$name is on release $tag but not covered by its published SHA256SUMS (partial earlier upload?); delete the release to re-cut it" >&2
    exit 1
  fi
  if [ "$theirs" != "$sum" ]; then
    echo "::error::$name on release $tag has sha256 $theirs, this build $sum; refusing to replace a published asset" >&2
    exit 1
  fi
done <"$dir/SHA256SUMS"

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
