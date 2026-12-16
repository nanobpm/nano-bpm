#!/usr/bin/env bash
# Verus refinement proof of the Raft log store index (#3260). See README.md.
#
# Installs the pinned Verus release binary on first use (no sudo: it unpacks
# into $VERUS_HOME, default ~/.cache/nano-verus), proves
# logstore_refinement.rs, then runs the negative controls: each mutation of
# the port must be REJECTED, so the proof cannot pass vacuously.
set -euo pipefail

VERUS_VERSION="0.2026.12.13.c2ee748"
# Verus pins its own Rust toolchain; rustup installs it on first use.
VERUS_RUST="1.100.1"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VERUS_HOME="${VERUS_HOME:-$HOME/.cache/nano-verus}"

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) PLATFORM=x86-linux ;;
  Linux-aarch64) PLATFORM=arm64-linux ;;
  Darwin-arm64) PLATFORM=arm64-macos ;;
  Darwin-x86_64) PLATFORM=x86-macos ;;
  *) echo "unsupported platform $(uname -s)-$(uname -m)" >&2; exit 2 ;;
esac

VERUS_DIR="$VERUS_HOME/$VERUS_VERSION/verus-$PLATFORM"
VERUS="${VERUS_BIN:-$VERUS_DIR/verus}"
if [[ ! -x "$VERUS" ]]; then
  mkdir -p "$VERUS_HOME/$VERUS_VERSION"
  zip="$VERUS_HOME/$VERUS_VERSION/verus.zip"
  curl -fsSL -o "$zip" \
    "https://github.com/verus-lang/verus/releases/download/release/$VERUS_VERSION/verus-$VERUS_VERSION-$PLATFORM.zip"
  unzip -qo "$zip" -d "$VERUS_HOME/$VERUS_VERSION"
  rm -f "$zip"
  rustup toolchain install "$VERUS_RUST" --profile minimal
fi

run() { # file -> prints the verification summary, returns verus' exit code
  local log
  log="$(mktemp)"
  local rc=0
  "$VERUS" --crate-type=lib "$1" >"$log" 2>&1 || rc=$?
  grep -E '^(error|verification results)' "$log" || true
  rm -f "$log"
  return "$rc"
}

echo "== proof: logstore_refinement.rs"
run "$HERE/logstore_refinement.rs"

# Negative controls: a mutation sed-applied to a scratch copy; each must fail.
controls=(
  # purge forgets the durable marker -> wf (marker == base - 1) breaks
  's/        self.last_purged = Some(p);//'
  # truncate keeps one entry too many -> suffix refinement breaks
  's/self.log.truncate(keep as usize);/self.log.truncate((keep + 1) as usize);/'
  # get_log_state ignores the purge marker on an empty log
  's/} else { self.last_purged }/} else { None }/'
  # purge keeps the purged boundary entry (off-by-one)
  's/let drop = p.index + 1 - self.base;/let drop = p.index - self.base;/'
)
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
failed=0
for c in "${controls[@]}"; do
  sed "$c" "$HERE/logstore_refinement.rs" >"$scratch/m.rs"
  if cmp -s "$HERE/logstore_refinement.rs" "$scratch/m.rs"; then
    echo "control did not apply (stale sed): $c" >&2; failed=1; continue
  fi
  if run "$scratch/m.rs" >/dev/null; then
    echo "NEGATIVE CONTROL ACCEPTED (proof is vacuous): $c" >&2; failed=1
  else
    echo "rejected as expected: $c"
  fi
done
exit "$failed"
