#!/usr/bin/env bash
# Kani harness cost guard (#3764). Every harness in check.sh's ALL_HARNESSES
# must have a row in formal/kani/README.md whose Bound column records a
# measured peak RSS ("<n> MiB peak RSS" or "<n> GiB peak RSS") under the
# memory cap check.sh enforces (KANI_MAX_RSS_PCT of a 16 GiB hosted runner).
# A harness that joins check.sh without a measured cost is how
# offheap_rows_to_check_covers_unvalidated reached every PR at 9.3 GiB.
#
# Harnesses that predate the guard and were never measured are grandfathered
# in unmeasured-harnesses.txt. The list only shrinks: a listed harness whose
# row now records a peak RSS must be removed from it, and nothing new may be
# added (a new harness is measured before it lands). "Nothing new" is checked
# by name against the base revision's list, not only by count: measuring one
# legacy harness must not free a slot for a new unmeasured one. Grandfathering
# exempts only the missing measurement; every harness still needs its row.
#
# Usage: formal/kani/cost-guard.sh   (exit 0 = ok, 1 = violations)
# Env: KANI_COST_BASE        git ref of the base revision (default origin/main;
#                            skipped with a notice when it does not resolve)
#      KANI_COST_BASE_ALLOW  file holding the base list (overrides the ref)
#      KANI_COST_README, KANI_COST_ALLOW, KANI_COST_HARNESSES (a file, one
#      harness per line, instead of check.sh --list): fixtures for the selftest
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
readme="${KANI_COST_README:-$here/README.md}"
allow="${KANI_COST_ALLOW:-$here/unmeasured-harnesses.txt}"
# 60% (check.sh's default KANI_MAX_RSS_PCT) of a 16 GiB hosted runner.
cap_mib="${KANI_COST_CAP_MIB:-9590}"
# Frozen size of the grandfather list: it may shrink, never grow.
max_allow="${KANI_UNMEASURED_MAX:-$(sed -n 's/^# max: \([0-9]*\)$/\1/p' "$allow")}"

status=0
err() { echo "cost-guard: $*" >&2; status=1; }

if [[ -n "${KANI_COST_HARNESSES:-}" ]]; then
  mapfile -t harnesses < <(grep -vE '^\s*$' "$KANI_COST_HARNESSES")
else
  mapfile -t harnesses < <("$here/check.sh" --list)
fi
mapfile -t grandfathered < <(grep -vE '^\s*(#|$)' "$allow" || true)

# Shrink-only by name: every entry must already be on the base revision's list.
base_list=""
if [[ -n "${KANI_COST_BASE_ALLOW:-}" ]]; then
  base_list="$(cat "$KANI_COST_BASE_ALLOW")"
else
  base_ref="${KANI_COST_BASE:-origin/main}"
  rel="$(git -C "$here" rev-parse --show-prefix 2>/dev/null || true)unmeasured-harnesses.txt"
  if base_list="$(git -C "$here" show "$base_ref:$rel" 2>/dev/null)"; then
    :
  else
    base_list=""
    echo "cost-guard: notice: no base list at $base_ref; name check skipped" >&2
  fi
fi
if [[ -n "$base_list" ]]; then
  mapfile -t base_entries < <(grep -vE '^\s*(#|$)' <<<"$base_list" || true)
  for g in "${grandfathered[@]}"; do
    found=0
    for b in "${base_entries[@]}"; do [[ "$b" == "$g" ]] && { found=1; break; }; done
    [[ $found -eq 1 ]] || err "$g: added to unmeasured-harnesses.txt (not on the base list): measure it instead"
  done
fi

[[ ${#grandfathered[@]} -le $max_allow ]] ||
  err "unmeasured-harnesses.txt grew to ${#grandfathered[@]} entries (max $max_allow): measure the new harness instead"

is_grandfathered() {
  local g
  for g in "${grandfathered[@]}"; do [[ "$g" == "$1" ]] && return 0; done
  return 1
}

for h in "${harnesses[@]}"; do
  row="$(grep -E "^\| [^|]*\`$h\`" "$readme" | head -1 || true)"
  if [[ -z "$row" ]]; then
    err "$h: no row in formal/kani/README.md"
    continue
  fi
  # Bound column: the last cell of the table row.
  bound="$(awk -F'|' '{print $(NF-1)}' <<<"$row")"
  m="$(grep -oE '[0-9]+(\.[0-9]+)? ?(MiB|GiB) peak RSS' <<<"$bound" | head -1 || true)"
  if [[ -z "$m" ]]; then
    is_grandfathered "$h" ||
      err "$h: README Bound column records no measured peak RSS (\"<n> MiB peak RSS\"); run formal/kani/check.sh $h and record it"
    continue
  fi
  is_grandfathered "$h" &&
    err "$h: now records a peak RSS; remove it from formal/kani/unmeasured-harnesses.txt"
  num="${m%% *}"; num="${num%MiB*}"; num="${num%GiB*}"
  mib="$(awk -v n="$num" -v u="$m" 'BEGIN { printf "%d", (u ~ /GiB/) ? n * 1024 : n }')"
  [[ "$mib" -lt "$cap_mib" ]] ||
    err "$h: recorded peak RSS $m is not under the ${cap_mib} MiB cap; shrink the bound"
done

for g in "${grandfathered[@]}"; do
  [[ " ${harnesses[*]} " == *" $g "* ]] || err "$g: in unmeasured-harnesses.txt but not a check.sh harness"
done

[[ $status -eq 0 ]] && echo "cost-guard: ${#harnesses[@]} harnesses, ${#grandfathered[@]} grandfathered unmeasured"
exit $status
