#!/bin/sh
# Mirror nano-workforce's install.sh into the site, pinned + verified (#2289).
#
#   website/mirror-install-sh.sh <out-dir>     fetch at the pinned commit, verify
#                                              sha256, write install.sh and
#                                              install.sh.sha256 into <out-dir>
#   website/mirror-install-sh.sh --bump <sha>  rewrite website/install-sh.pin to
#                                              <sha> and its checksum (commit by PR)
#
# INSTALL_SH_BASE_URL overrides the raw-content base (tests use file://).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
pin="${INSTALL_SH_PIN:-$here/install-sh.pin}"
base="${INSTALL_SH_BASE_URL:-https://raw.githubusercontent.com/nanobpm/nano-workforce}"

fetch() { curl -fsSL --retry 3 --retry-all-errors --retry-delay 2 -o "$2" "$base/$1/install.sh"; }
sum() { sha256sum "$1" | cut -d' ' -f1; }

if [ "${1:-}" = "--bump" ]; then
  new="${2:?usage: --bump <40-hex commit sha>}"
  printf '%s' "$new" | grep -Eq '^[0-9a-f]{40}$' || { echo "error: --bump needs a full 40-hex commit sha" >&2; exit 2; }
  tmp=$(mktemp); fetch "$new" "$tmp"; s=$(sum "$tmp"); rm -f "$tmp"
  # Portable in-place edit: GNU `sed -i` takes the next arg as BSD sed's backup suffix on macOS.
  sed -e "s/^commit=.*/commit=$new/" -e "s/^sha256=.*/sha256=$s/" "$pin" > "$pin.tmp" && mv "$pin.tmp" "$pin"
  echo "pinned install.sh to $new (sha256 $s)"; exit 0
fi

outdir="${1:?usage: mirror-install-sh.sh <out-dir> | --bump <sha>}"
commit=$(sed -n 's/^commit=//p' "$pin")
want=$(sed -n 's/^sha256=//p' "$pin")
printf '%s' "$commit" | grep -Eq '^[0-9a-f]{40}$' || { echo "::error::install-sh.pin: commit must be a full 40-hex sha" >&2; exit 1; }
printf '%s' "$want" | grep -Eq '^[0-9a-f]{64}$' || { echo "::error::install-sh.pin: sha256 must be 64 hex chars" >&2; exit 1; }

out="$outdir/install.sh"
tmp="$out.tmp"
fetch "$commit" "$tmp"
got=$(sum "$tmp")
if [ "$got" != "$want" ]; then
  rm -f "$tmp"
  echo "::error::install.sh at $commit has sha256 $got, pin expects $want" >&2; exit 1
fi
head -n1 "$tmp" | grep -q '^#!/bin/sh' || { rm -f "$tmp"; echo "::error::install.sh has no #!/bin/sh shebang" >&2; exit 1; }
mv "$tmp" "$out"
printf '%s  install.sh\n' "$got" > "$out.sha256"
echo "mirrored install.sh (sha256 $got) from nano-workforce@$commit"
