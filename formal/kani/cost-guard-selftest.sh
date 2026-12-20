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

# Grouped row with per-member labels: a's measurement must not cover b.
setup; sed_readme '/^| `b` /d' ; sed_readme 's/^| `a` | `f.rs` | p | .*/| `a` \/ `b` | `f.rs` | p | a: 12 MiB peak RSS; b: unmeasured |/'
printf '# max: 1\nc\n' >"$tmp/allow"; cp "$tmp/allow" "$tmp/base"
expect_fail "labelled group lends measurement" "b: README Bound column records no measured"
# ...and the same group passes once b records its own cost.
sed_readme 's/b: unmeasured/b: 30 MiB peak RSS/'
run || { echo "selftest: labelled group failed" >&2; cat "$tmp/err" >&2; exit 1; }
# ...and a repeated label cannot hide a later over-cap measurement.
sed_readme 's/a: 12 MiB peak RSS;/a: 12 MiB peak RSS; a: 20 GiB peak RSS;/'
expect_fail "repeated label" "20 GiB peak RSS is not under"
# ...and an unlabelled shared segment still faces the cap.
sed_readme 's/a: 12 MiB peak RSS; a: 20 GiB peak RSS;/a: 12 MiB peak RSS; group total 12000 MiB peak RSS;/'
expect_fail "labelled group shared segment" "12000 MiB peak RSS is not under"
# ...and a formatted shared number is rejected, not skipped.
sed_readme 's/group total 12000 MiB/group total 10,000 MiB/'
expect_fail "labelled group shared formatted" "unsupported number formatting"
sed_readme 's/group total 10,000 MiB/group total 1e4 MiB/'
expect_fail "labelled group shared scientific" "unsupported number formatting"

# Grandfathered members without own measurements: shared cost still capped.
setup; sed_readme '/^| `b` /d'; sed_readme 's/^| `a` | `f.rs` | p | .*/| `a` \/ `b` | `f.rs` | p | a: unmeasured; b: unmeasured; group total 12000 MiB peak RSS |/'
printf '# max: 3\na\nb\nc\n' >"$tmp/allow"; cp "$tmp/allow" "$tmp/base"
expect_fail "grandfathered group shared over cap" "12000 MiB peak RSS is not under"

# An empty (but read) base list still forbids every exemption.
setup; : >"$tmp/base"
expect_fail "empty baseline" "b: added to unmeasured-harnesses.txt"

echo "cost-guard selftest: ok"
