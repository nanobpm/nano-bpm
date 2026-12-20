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
# base_read tracks whether a baseline was read at all, separately from its
# contents: an empty base list is a real baseline (nothing may be added).
base_list=""
base_read=0
if [[ -n "${KANI_COST_BASE_ALLOW:-}" ]]; then
  base_list="$(cat "$KANI_COST_BASE_ALLOW")"
  base_read=1
else
  base_ref="${KANI_COST_BASE:-origin/main}"
  rel="$(git -C "$here" rev-parse --show-prefix 2>/dev/null || true)unmeasured-harnesses.txt"
  if base_list="$(git -C "$here" show "$base_ref:$rel" 2>/dev/null)"; then
    base_read=1
  else
    base_list=""
    echo "cost-guard: notice: no base list at $base_ref; name check skipped" >&2
  fi
fi
if [[ $base_read -eq 1 ]]; then
  base_entries=()
  [[ -n "$base_list" ]] && mapfile -t base_entries < <(grep -vE '^\s*(#|$)' <<<"$base_list" || true)
  for g in "${grandfathered[@]}"; do
    found=0
    for b in "${base_entries[@]+"${base_entries[@]}"}"; do [[ "$b" == "$g" ]] && { found=1; break; }; done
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
  # A grouped row (several harnesses in the first cell) may record one cost per
  # member as "<name>: ...; <name>: ...". Once any member is labelled, each
  # member is judged on all of its own segments (a repeated label counts every
  # time), so "a: 12 MiB peak RSS; b:
  # unmeasured" cannot lend a's measurement to b. An unlabelled cell is one
  # shared cost for the whole group.
  names="$(awk -F'|' '{print $2}' <<<"$row" | grep -oE '`[^`]+`' | tr -d '`' || true)"
  bound="$(NAMES="$names" H="$h" perl -ne '
    chomp; my $b = $_; my $h = $ENV{H};
    my @n = grep { length } split /\n/, $ENV{NAMES};
    my $lab = sub { my $q = quotemeta shift; qr/(?:^|[;(]\s*|\s)`?$q`?\s*:/ };
    if (@n > 1 && grep { $b =~ $lab->($_) } @n) {
      my $re = $lab->($h); my @seg;
      while ($b =~ /$re([^;]*)/g) { push @seg, $1 }
      # Unlabelled segments (shared measurements) still face the cap check.
      my @shared = grep { my $s = $_; !grep { $s =~ $lab->($_) } @n } split /;/, $b;
      print join(";", @seg), "\n", join(";", @shared);
    } else { print $b, "\n" }' <<<"$bound")"
  # Line 1: this harness's own segments (presence); line 2: shared segments.
  own="${bound%%$'\n'*}"
  # Every "<n> MiB|GiB peak RSS" in the cell counts (grouped rows record one
  # per harness). The number must be a whole token: a letter, sign, comma or
  # underscore before it, or a digit group split by whitespace, means
  # unsupported formatting ("10,000", "10 000", "1e4", "1E+4"), which is an error
  # rather than a suffix silently parsed as "000 MiB".
  if perl -ne 'exit 0 if /(?:[A-Za-z,+_-]|[0-9]\s+)(?<![0-9.])[0-9]+(?:\.[0-9]+)? ?(?:MiB|GiB) peak RSS/; exit 1' <<<"${bound//$'\n'/;}"; then
    err "$h: README Bound column records a peak RSS with unsupported number formatting; write plain digits (e.g. \"10000 MiB peak RSS\")"
    continue
  fi
  mapfile -t ms < <(grep -oE '(^|[^0-9.,])[0-9]+(\.[0-9]+)? ?(MiB|GiB) peak RSS' <<<"$bound" | sed -E 's/^[^0-9]//' || true)
  # The cap applies to every measurement in the cell, own or shared, even when
  # this harness itself is grandfathered (unmeasured) and so has none of its own.
  for m in "${ms[@]+"${ms[@]}"}"; do
    num="${m%% *}"; num="${num%MiB*}"; num="${num%GiB*}"
    mib="$(awk -v n="$num" -v u="$m" 'BEGIN { printf "%d", (u ~ /GiB/) ? n * 1024 : n }')"
    [[ "$mib" -lt "$cap_mib" ]] ||
      err "$h: recorded peak RSS $m is not under the ${cap_mib} MiB cap; shrink the bound"
  done
  if ! grep -qE '(^|[^0-9.,])[0-9]+(\.[0-9]+)? ?(MiB|GiB) peak RSS' <<<"$own"; then
    is_grandfathered "$h" ||
      err "$h: README Bound column records no measured peak RSS (\"<n> MiB peak RSS\"); run formal/kani/check.sh $h and record it"
    continue
  fi
  is_grandfathered "$h" &&
    err "$h: now records a peak RSS; remove it from formal/kani/unmeasured-harnesses.txt"
done

for g in "${grandfathered[@]}"; do
  [[ " ${harnesses[*]} " == *" $g "* ]] || err "$g: in unmeasured-harnesses.txt but not a check.sh harness"
done

[[ $status -eq 0 ]] && echo "cost-guard: ${#harnesses[@]} harnesses, ${#grandfathered[@]} grandfathered unmeasured"
exit $status
