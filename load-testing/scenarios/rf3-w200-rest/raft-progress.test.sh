#!/usr/bin/env bash
# Fixture tests for raft-progress.awk (#2296). Run: ./raft-progress.test.sh
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
fails=0
check() { # <name> <expect: pass|fail> <expected substring or ""> [after_only] [partitions]; stdin = samples
  # Returns 1 on mismatch; callers use `... | check ... || fails=...` so the count || fails=$((fails+1))
  # is updated in this shell, not the pipeline's subshell.
  local name=$1 expect=$2 want=$3 out
  out=$(awk -v after_only="${4:-0}" -v partitions="${5:-0}" -v nodes=3 -v lag_during=100 -v lag_after=0 -f "$HERE/raft-progress.awk")
  if [ "$expect" = pass ] && [ -n "$out" ]; then echo "FAIL $name: expected pass, got: $out"; return 1; fi
  if [ "$expect" = fail ] && ! grep -qF -- "$want" <<<"$out"; then echo "FAIL $name: expected '$want', got: $out"; return 1; fi
  echo "ok   $name"
}
healthy() { # all three replicas advance together and converge
  for s in 1 2 3; do for n in 0 1 2; do for p in 0 1; do echo "during $s $n $p $((s*10+p))"; done; done; done
  for n in 0 1 2; do for p in 0 1; do echo "after 4 $n $p 50"; done; done
}
healthy | check healthy pass "" || fails=$((fails+1))
# node 2 stops applying entirely: leaders still commit on a majority of 2.
{ for s in 1 2 3; do for n in 0 1; do for p in 0 1; do echo "during $s $n $p $((s*10+p))"; done; done
    for p in 0 1; do echo "during $s 2 $p 5"; done; done
  for n in 0 1; do for p in 0 1; do echo "after 4 $n $p 50"; done; done
  for p in 0 1; do echo "after 4 2 $p 5"; done
} | check stalled-replica fail "node 2: FAILED (Raft applied index stalled" || fails=$((fails+1))
# node 1 advances but trails beyond the in-run bound.
{ for s in 1 2; do for n in 0 2; do echo "during $s $n 0 $((s*1000))"; done; echo "during $s 1 0 $((s*1000-500))"; done
  for n in 0 1 2; do echo "after 3 $n 0 3000"; done
} | check lagging-replica fail "node 1: FAILED (partition 0 replica 500 entries behind (bound 100) in during sample 1)" || fails=$((fails+1))
# replicas never converge after the load stops.
{ for s in 1 2; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done; done
  echo "after 3 0 0 30"; echo "after 3 1 0 30"; echo "after 3 2 0 29"
} | check not-converged fail "node 2: FAILED (partition 0 replica 1 entries behind (bound 0) in after sample 3)" || fails=$((fails+1))
# a node that never reports a partition replica.
{ for s in 1 2; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done; for n in 0 1; do echo "during $s $n 1 $((s*10))"; done; done
  for n in 0 1 2; do echo "after 3 $n 0 30"; done
} | check missing-replica fail "node 2: FAILED (partition 1 replica missing in during sample 1)" || fails=$((fails+1))
# a node whose scrape is missing from a sample.
{ for s in 1 2; do for n in 0 1; do echo "during $s $n 0 $((s*10))"; done; done
  for n in 0 1 2; do echo "after 3 $n 0 30"; done
} | check missing-node fail "node 2: FAILED (no Raft progress series in during sample 1)" || fails=$((fails+1))
: | check no-samples fail "cluster: FAILED (no nanobpm_raft_last_applied_index samples" || fails=$((fails+1))
{ for n in 0 1 2; do echo "during 1 $n 0 10"; echo "after 2 $n 0 10"; done; } | check one-sample fail "fewer than 2 Raft progress samples" || fails=$((fails+1))
# the settle probe (after_only) checks convergence of a lone post-run sample.
{ for n in 0 1 2; do echo "after 1 $n 0 10"; done; } | check settled pass "" 1 || fails=$((fails+1))
{ echo "after 1 0 0 10"; echo "after 1 1 0 10"; echo "after 1 2 0 8"; } | check unsettled fail "node 2: FAILED (partition 0 replica 2 entries behind (bound 0) in after sample 1)" 1 || fails=$((fails+1))
# leaders keep advancing after the load (background proposals): replicas that
# reached the fixed post-load target pass even though they differ from each other.
{ for n in 0 1 2; do echo "target 0 $n 0 $((100+n))"; done
  echo "after 1 0 0 104"; echo "after 1 1 0 103"; echo "after 1 2 0 102"
} | check moving-past-target pass "" 1 || fails=$((fails+1))
# a replica still short of the fixed target fails.
{ for n in 0 1 2; do echo "target 0 $n 0 100"; done
  echo "after 1 0 0 104"; echo "after 1 1 0 103"; echo "after 1 2 0 99"
} | check short-of-target fail "node 2: FAILED (partition 0 replica 1 entries behind (bound 0) in after sample 1)" 1 || fails=$((fails+1))
# only the leader reports the committed index; a target round that missed the
# leader's scrape has no row for the partition and must fail, not pass 80/80/80.
{ echo "target 0 mark"
  echo "after 1 0 0 80"; echo "after 1 1 0 80"; echo "after 1 2 0 80"
} | check target-missing-leader fail "cluster: FAILED (partition 0 committed index missing in target sample)" 1 || fails=$((fails+1))
# a target missing one of several partitions' leaders fails for that partition.
{ echo "target 0 mark"; echo "target 0 1 0 10"; for n in 0 1 2; do for p in 0 1; do echo "after 1 $n $p 10"; done; done
} | check target-partition-missing fail "cluster: FAILED (partition 1 committed index missing in target sample)" 1 2 || fails=$((fails+1))
# a complete target alone (the shell's retry probe) reports nothing.
{ echo "target 0 mark"; echo "target 0 2 0 10"; } | check target-only-complete pass "" 1 || fails=$((fails+1))
# a leadership change discarded an uncommitted suffix: the old leader's log
# reached 120 but only 100 was committed; replicas converging at 100 pass.
{ echo "target 0 mark"; echo "target 0 1 0 100"
  for n in 0 1 2; do echo "after 1 $n 0 100"; done
} | check discarded-suffix pass "" 1 || fails=$((fails+1))
# a sampling round where all three scrapes failed (only its marker survives).
{ for s in 1 2 3; do echo "during $s mark"; [ "$s" = 2 ] && continue; for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done; done
  echo "after 4 mark"; for n in 0 1 2; do echo "after 4 $n 0 40"; done
} | check all-scrapes-failed fail "node 0: FAILED (no Raft progress series in during sample 2)" || fails=$((fails+1))
# an expected partition that no node ever reported.
{ for s in 1 2; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done; done
  for n in 0 1 2; do echo "after 3 $n 0 30"; done
} | check unobserved-partition fail "node 0: FAILED (partition 1 replica missing in during sample 1)" 0 2 || fails=$((fails+1))
# partition 1 stalled below a STATIONARY target [100,100,90] for three rounds
# while partition 0 advances everywhere: the maximum never grows, yet node 2 is stuck.
{ for s in 1 2 3; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done
    echo "during $s 0 1 100"; echo "during $s 1 1 100"; echo "during $s 2 1 90"; done
  for n in 0 1 2; do echo "after 4 $n 0 40"; echo "after 4 $n 1 100"; done
} | check stationary-target-stall fail "node 2: FAILED (partition 1 replica stalled at 90 between samples 1 and 2)" || fails=$((fails+1))
# one replica of partition 1 stalls while partition 0 keeps its node total growing.
{ for s in 1 2 3; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; done
    for n in 0 1; do echo "during $s $n 1 $((s*10))"; done; echo "during $s 2 1 $((s<2?10:15))"; done
  for n in 0 1 2; do for p in 0 1; do echo "after 4 $n $p 40"; done; done
} | check stalled-partition-replica fail "node 2: FAILED (partition 1 replica stalled at 15 between samples 2 and 3)" || fails=$((fails+1))
# synchronized replicas scraped sequentially: each round shows a newly observed
# maximum that the earlier-scraped replica had not reached yet; not a stall.
{ echo "during 1 0 0 10"; echo "during 1 1 0 11"; echo "during 1 2 0 11"
  echo "during 2 0 0 11"; echo "during 2 1 0 11"; echo "during 2 2 0 12"
  echo "during 3 0 0 12"; echo "during 3 1 0 13"; echo "during 3 2 0 13"
  for n in 0 1 2; do echo "after 4 $n 0 13"; done
} | check sequential-scrape-interleaving pass "" || fails=$((fails+1))
# an idle partition (no replica moves) is fine while another partition advances.
{ for s in 1 2 3; do for n in 0 1 2; do echo "during $s $n 0 $((s*10))"; echo "during $s $n 1 7"; done; done
  for n in 0 1 2; do echo "after 4 $n 0 40"; echo "after 4 $n 1 7"; done
} | check idle-partition pass "" 0 2 || fails=$((fails+1))
# The target samples the leader's COMMITTED index, not the applied index
# (raft-sample.sh): all replicas applied at 100 while 120 is committed must fail.
# shellcheck source=raft-sample.sh
. "$HERE/raft-sample.sh"
metrics='nanobpm_raft_last_applied_index{partition="0"} 100
nanobpm_raft_last_log_index{partition="0"} 130
nanobpm_raft_committed_index{partition="0"} 120'
if [ "$(raft_parse target 0 0 <<<"$metrics")" = "target 0 0 0 120" ]; then echo "ok   target-uses-committed-index"
else echo "FAIL target-uses-committed-index"; fails=$((fails+1)); fi
if [ "$(raft_parse after 1 0 <<<"$metrics")" = "after 1 0 0 100" ]; then echo "ok   after-uses-applied-index"
else echo "FAIL after-uses-applied-index"; fails=$((fails+1)); fi
{ for n in 0 1 2; do raft_parse target 0 "$n" <<<"$metrics"; done
  for n in 0 1 2; do raft_parse after 1 "$n" <<<"$metrics"; done
} | check unapplied-log-tail fail "node 0: FAILED (partition 0 replica 20 entries behind (bound 0) in after sample 1)" 1 || fails=$((fails+1))
[ "$fails" = 0 ] || { echo "$fails failing case(s)"; exit 1; }
