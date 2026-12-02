#!/usr/bin/env bash
# Verify a restored release-scoped cache entry against pinned digests (#2286).
#
#   verify-cached-tools.sh <manifest> <scope> <path>...
#
# Exits 0 only when every regular file under each existing <path> has a
# sha256 listed for <scope> in <manifest> under the same file name (symlinks
# are rejected outright). Missing paths are fine (nothing restored, nothing to
# run). On any mismatch it removes ALL given paths and exits 1, so the caller
# reinstalls from upstream instead of running an unverified executable.
set -euo pipefail

if [ "$#" -lt 3 ]; then
  echo "usage: $0 <manifest> <scope> <path>..." >&2
  exit 2
fi
manifest=$1
scope=$2
shift 2

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

allowed() { # <digest> <basename>
  awk -v s="$scope" -v d="$1" -v n="$2" \
    '$1 !~ /^#/ && NF == 3 && $1 == s && $2 == d && $3 == n { found = 1 } END { exit !found }' "$manifest"
}

bad=0
for p in "$@"; do
  [ -e "$p" ] || [ -L "$p" ] || continue
  while IFS= read -r -d '' f; do
    if [ -L "$f" ] || [ ! -f "$f" ]; then
      echo "::warning::cached-tool verify: $f is not a regular file" >&2
      bad=1
      continue
    fi
    d=$(sha256 "$f")
    if ! allowed "$d" "$(basename "$f")"; then
      echo "::warning::cached-tool verify: $f sha256 $d is not pinned for $scope" >&2
      bad=1
    fi
  done < <(find "$p" \( -type f -o -type l \) -print0)
done

if [ "$bad" -ne 0 ]; then
  for p in "$@"; do rm -rf -- "$p"; done
  echo "cached-tool verify: discarded unverified cache for $scope; reinstalling from upstream" >&2
  exit 1
fi
echo "cached-tool verify: $scope OK"
