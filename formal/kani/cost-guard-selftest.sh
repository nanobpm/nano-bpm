#!/usr/bin/env bash
# Self-check for the Kani harness cost guard (#3764): each way to sneak an
# unmeasured harness past it must fail, and a well-formed fixture must pass.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

row() { echo "| \`$1\` | \`f.rs\` | p | $2 |"; }
setup() {
  printf 'a\nb\nc\n' >"$tmp/h"
  { echo '| Harness | File | Property | Bound |'; echo '|---|---|---|---|'
    row a '1 op. Cost: 12 MiB peak RSS'; row b 'unmeasured'; row c 'unmeasured'; } >"$tmp/readme"
  printf '# max: 2\nb\nc\n' >"$tmp/allow"
  cp "$tmp/allow" "$tmp/base"
}
run() {
  KANI_COST_HARNESSES="$tmp/h" KANI_COST_README="$tmp/readme" \
    KANI_COST_ALLOW="$tmp/allow" KANI_COST_BASE_ALLOW="$tmp/base" \
    "$here/cost-guard.sh" >/dev/null 2>"$tmp/err"
}
# Portable in-place edit (GNU-only `sed -i` is banned): sed_readme <script>.
sed_readme() { sed "$1" "$tmp/readme" >"$tmp/readme.new" && mv "$tmp/readme.new" "$tmp/readme"; }
expect_fail() {
  if run; then echo "selftest: $1: guard passed, want failure" >&2; exit 1; fi
  grep -q "$2" "$tmp/err" || { echo "selftest: $1: no '$2' message" >&2; cat "$tmp/err" >&2; exit 1; }
}

setup; run || { echo "selftest: valid fixture failed" >&2; cat "$tmp/err" >&2; exit 1; }

# Measure c, then swap a new unmeasured d into the freed slot: count stays 2.
setup; echo d >>"$tmp/h"; row d unmeasured >>"$tmp/readme"
sed_readme 's/^| `c` .*/| `c` | `f.rs` | p | Cost: 1 GiB peak RSS |/'
printf '# max: 2\nb\nd\n' >"$tmp/allow"
expect_fail "replaced exemption" "d: added to unmeasured-harnesses.txt"

# A grandfathered harness still needs its README row.
setup; sed_readme '/^| `b` /d'
expect_fail "missing grandfathered row" "b: no row"

# Growth past the frozen count.
setup; echo d >>"$tmp/h"; row d unmeasured >>"$tmp/readme"; echo d >>"$tmp/allow"
expect_fail "grown list" "grew to 3"

# Unmeasured, not grandfathered.
setup; echo d >>"$tmp/h"; row d unmeasured >>"$tmp/readme"
expect_fail "new unmeasured" "d: README Bound column records no measured"

# Over the cap.
setup; sed_readme 's/12 MiB/20 GiB/'
expect_fail "over cap" "not under"

# A formatted number must not be parsed by its suffix ("10,000" -> "000").
setup; sed_readme 's/12 MiB/10,000 MiB/'
expect_fail "comma number" "unsupported number formatting"
setup; sed_readme 's/12 MiB/10 000 MiB/'
expect_fail "space-grouped number" "unsupported number formatting"
setup; sed_readme 's/12 MiB/1e4 MiB/'
expect_fail "scientific number" "unsupported number formatting"
setup; sed_readme 's/12 MiB/1E+4 MiB/'
expect_fail "scientific signed number" "unsupported number formatting"

# Grouped row: a later over-cap measurement must fail even if the first passes.
setup; sed_readme 's/12 MiB peak RSS/12 MiB peak RSS; x: 20 GiB peak RSS/'
expect_fail "grouped row" "20 GiB peak RSS is not under"

# An empty (but read) base list still forbids every exemption.
setup; : >"$tmp/base"
expect_fail "empty baseline" "b: added to unmeasured-harnesses.txt"

echo "cost-guard selftest: ok"
