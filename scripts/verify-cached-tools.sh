#!/usr/bin/env bash
# Verify a restored release-scoped cache entry against pinned digests (#2286).
#
#   verify-cached-tools.sh <manifest> <scope> <path>...
#
# Exits 0 only when every <path> exists and every regular file under it has a
# sha256 listed for <scope> in <manifest> under the same file name. It fails
# CLOSED: a missing path, a missing/unreadable manifest, a symlink or other
# non-regular file, an unpinned digest, or ANY error (find, hashing, awk) makes
# it remove ALL given paths and exit non-zero, so the caller reinstalls from
# upstream instead of running an unverified executable.
#
# With DROP_EMPTY_TOPLEVEL_LOCKS=1, empty regular `.*.lock` files directly
# under each <path> (binary-install's lock metadata in a warm wasm-pack cache)
# are deleted before verification; they are never executed. Anything else,
# including a non-empty or nested lock file, must still be pinned.
set -euo pipefail

if [ "$#" -lt 3 ]; then
  echo "usage: $0 <manifest> <scope> <path>..." >&2
  exit 2
fi
manifest=$1
scope=$2
shift 2

listing=
# Any non-zero exit (explicit or via `set -e`) discards every given path.
cleanup() {
  rc=$?
  [ -z "$listing" ] || rm -f -- "$listing"
  if [ "$rc" -ne 0 ]; then
    for p in "$@"; do { [ -L "$p" ] || chmod -R u+rwx -- "$p" 2>/dev/null; } || true; rm -rf -- "$p" || true; done
    echo "cached-tool verify: discarded unverified cache for $scope; reinstalling from upstream" >&2
  fi
  exit "$rc"
}
# shellcheck disable=SC2064 # expand the path list now
trap "cleanup $(printf '%q ' "$@")" EXIT

fail() { echo "::warning::cached-tool verify: $*" >&2; exit 1; }

# Created only after the trap is armed, so a mktemp failure still discards the paths.
listing=$(mktemp) || fail "cannot create a temp file"

[ -f "$manifest" ] && [ -r "$manifest" ] || fail "manifest $manifest is missing or unreadable"

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

allowed() { # <digest> <basename>
  awk -v s="$scope" -v d="$1" -v n="$2" \
    '$1 !~ /^#/ && NF == 3 && $1 == s && $2 == d && $3 == n { found = 1 } END { exit !found }' "$manifest"
}

for p in "$@"; do
  [ -e "$p" ] || [ -L "$p" ] || fail "$p is missing"
  if [ "${DROP_EMPTY_TOPLEVEL_LOCKS:-}" = 1 ] && [ -d "$p" ] && [ ! -L "$p" ]; then
    find "$p" -mindepth 1 -maxdepth 1 -type f -name '.*.lock' -empty -delete || fail "cannot drop lock files in $p"
  fi
  # Every non-directory entry (files, symlinks, FIFOs, sockets, devices) is
  # listed so anything but a regular file fails closed below.
  # Not a process substitution: find's exit status must be checked.
  find "$p" ! -type d -print0 > "$listing" || fail "cannot list $p"
  [ -s "$listing" ] || fail "$p contains no files"
  while IFS= read -r -d '' f; do
    if [ -L "$f" ] || [ ! -f "$f" ]; then fail "$f is not a regular file"; fi
    d=$(sha256 "$f")
    [ "${#d}" -eq 64 ] || fail "cannot hash $f"
    allowed "$d" "$(basename "$f")" || fail "$f sha256 $d is not pinned for $scope"
  done < "$listing"
done
echo "cached-tool verify: $scope OK"
