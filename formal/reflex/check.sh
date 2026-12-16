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
  curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 -o "$zip" \
    "https://github.com/verus-lang/verus/releases/download/release/$VERUS_VERSION/verus-$VERUS_VERSION-$PLATFORM.zip"
  unzip -qo "$zip" -d "$VERUS_HOME/$VERUS_VERSION"
  rm -f "$zip"
fi
# Checked on every run, independent of the binary cache: an interrupted
# toolchain install after the unpack must be repaired, not skipped.
if ! rustup run "$VERUS_RUST" rustc --version >/dev/null 2>&1; then
  rustup toolchain install "$VERUS_RUST" --profile minimal
fi

run() { # file -> prints diagnostics, returns 0 verified, 1 a proof obligation failed, 2 other error
  local log
  log="$(mktemp)"
  local rc=0
  "$VERUS" --crate-type=lib "$1" >"$log" 2>&1 || rc=$?
  if [[ "$rc" -eq 0 ]]; then
    grep -E '^verification results' "$log" || true
    rm -f "$log"; return 0
  fi
  # A rejection only counts when Verus reached proof checking and reported at
  # least one failed obligation; compile errors or crashes are not rejections.
  if grep -Eq '^verification results:: [0-9]+ verified, [1-9][0-9]* errors' "$log"; then
    grep -E '^(error|verification results)' "$log" || true
    rm -f "$log"; return 1
  fi
  echo "verus failed without a verification summary (rc=$rc):" >&2
  cat "$log" >&2
  rm -f "$log"; return 2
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
  rc=0; run "$scratch/m.rs" >/dev/null || rc=$?
  case "$rc" in
    0) echo "NEGATIVE CONTROL ACCEPTED (proof is vacuous): $c" >&2; failed=1 ;;
    1) echo "rejected as expected: $c" ;;
    *) echo "NEGATIVE CONTROL ERRORED (not a proof failure): $c" >&2; failed=1 ;;
  esac
done
exit "$failed"
