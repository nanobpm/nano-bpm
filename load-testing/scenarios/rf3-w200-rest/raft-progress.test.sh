#!/usr/bin/env bash
# Fixture tests for raft-progress.awk (#2296). Run: ./raft-progress.test.sh
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
fails=0
check() { # <name> <expect: pass|fail> <expected substring or ""> [after_only] ; stdin = samples
  local name=$1 expect=$2 want=$3 out
  out=$(awk -v after_only="${4:-0}" -v nodes=3 -v lag_during=100 -v lag_after=0 -f "$HERE/raft-progress.awk")
  if [ "$expect" = pass ] && [ -n "$out" ]; then echo "FAIL $name: expected pass, got: $out"; fails=$((fails+1)); return; fi
  if [ "$expect" = fail ] && ! grep -qF -- "$want" <<<"$out"; then echo "FAIL $name: expected '$want', got: $out"; fails=$((fails+1)); return; fi
  echo "ok   $name"
}
healthy() { # all three replicas advance together and converge
  for s in 1 2 3; do for n in 0 1 2; do for p in 0 1; do echo "during $s $n $p $((s*10+p))"; done; done; done
  for n in 0 1 2; do for p in 0 1; do echo "after 4 $n $p 50"; done; done
}
healthy | check healthy pass ""
# node 2 stops applying entirely: leaders still commit on a majority of 2.
{ for s in 1 2 3; do for n in 0 1; do for p in 0 1; do echo "during $s $n $p $((s*10+p))"; done; done
    for p in 0 1; do echo "during $s 2 $p 5"; done; done
  for n in 0 1; do for p in 0 1; do echo "after 4 $n $p 50"; done; done
  for p in 0 1; do echo "after 4 2 $p 5"; done
} | check stalled-replica fail "node 2: FAILED (Raft applied index stalled"
# node 1 advances but trails beyond the in-run bound.
{ for s in 1 2; do for n in 0 2; do echo "during $s $n 0 $((s*1000))"; done; echo "during $s 1 0 $((s*1000-500))"; done
  for n in 0 1 2; do echo "after 3 $n 0 3000"; done
} | check lagging-replica fail "node 1: FAILED (partition 0 replica 500 entries behind (bound 100) in during sample 1)"
# replicas never converge after the load stops.
{ for s in 1 2; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done; done
  echo "after 3 0 0 30"; echo "after 3 1 0 30"; echo "after 3 2 0 29"
} | check not-converged fail "node 2: FAILED (partition 0 replica 1 entries behind (bound 0) in after sample 3)"
# a node that never reports a partition replica.
{ for s in 1 2; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done; for n in 0 1; do echo "during $s $n 1 $((s*10))"; done; done
  for n in 0 1 2; do echo "after 3 $n 0 30"; done
} | check missing-replica fail "node 2: FAILED (partition 1 replica missing in during sample 1)"
# a node whose scrape is missing from a sample.
{ for s in 1 2; do for n in 0 1; do echo "during $s $n 0 $((s*10))"; done; done
  for n in 0 1 2; do echo "after 3 $n 0 30"; done
} | check missing-node fail "node 2: FAILED (no Raft progress series in during sample 1)"
: | check no-samples fail "cluster: FAILED (no nanobpm_raft_last_applied_index samples"
{ for n in 0 1 2; do echo "during 1 $n 0 10"; echo "after 2 $n 0 10"; done; } | check one-sample fail "fewer than 2 Raft progress samples"
# the settle probe (after_only) checks convergence of a lone post-run sample.
{ for n in 0 1 2; do echo "after 1 $n 0 10"; done; } | check settled pass "" 1
{ echo "after 1 0 0 10"; echo "after 1 1 0 10"; echo "after 1 2 0 8"; } | check unsettled fail "node 2: FAILED (partition 0 replica 2 entries behind (bound 0) in after sample 1)" 1
[ "$fails" = 0 ] || { echo "$fails failing case(s)"; exit 1; }
