#!/usr/bin/env bash
# Local three-node RF3 cluster + W200 REST loadgen run (#2259).
#
# Usage: local-rf3.sh <gateway-binary> <label> [duration_s]
#   LOADGEN=<path to release loadgen>  (load-testing/rust-worker, --bin loadgen)
#   OUT=<results dir>                   (default /tmp/rf3-w200)
#
# Starts nodes 0..2 on 127.0.0.1:18080..18082 (RF=3, 12 partitions, Raft on,
# leader-durable; DURABILITY=async by default because three nodes
# sharing one laptop SSD under sync fsync are disk-bound at ~40 jobs/s, far
# below the ~4k jobs/s the issue is about — set DURABILITY=sync on real disks), deploys the
# single-service-task fixture, runs loadgen TRANSPORT=rest WORKERS=200 against
# every node (one per node, 200 workers each — the SDK matrix W200 REST cell
# fanned out like soak.sh), then records:
#   - the RESULT line per loadgen,
#   - the count of `timeout after 1s when AppendEntries` per node,
#   - the nanobpm_raft_rpc_seconds / _wire_bytes series per node (absent on
#     binaries that predate #2256),
#   - per-replica Raft progress (#2296): every node's
#     nanobpm_raft_last_applied_index{partition} is sampled every
#     RAFT_SAMPLE_S (default 5) s across the loadgens' shared measurement window and once more
#     after the load stops (waiting up to RAFT_SETTLE_S, default 30, for the
#     replicas to converge). The run FAILS if any replica's applied total stops
#     growing between in-window samples, trails its partition's most advanced
#     replica by more than RAFT_LAG_DURING (default 5000) entries during the
#     run or more than RAFT_LAG_AFTER (default 0) short of the fixed
#     post-load target (the leader-reported committed index) after it, or is missing — HTTP
#     readiness and positive throughput alone can mask a stalled follower,
#     since leaders keep committing on a majority. See raft-progress.awk.
set -euo pipefail
BIN=$1; LABEL=$2; DUR=${3:-120}
LOADGEN=${LOADGEN:?set LOADGEN}
OUT=${OUT:-/tmp/rf3-w200}/$LABEL
HERE=$(cd "$(dirname "$0")" && pwd)
rm -rf "$OUT"; mkdir -p "$OUT"
NODES="http://127.0.0.1:18080,http://127.0.0.1:18081,http://127.0.0.1:18082"
PIDS=()
SAMPLER=""
cleanup() { kill "${PIDS[@]}" $SAMPLER 2>/dev/null || true; wait 2>/dev/null || true; }
RAFT_SAMPLE_S=${RAFT_SAMPLE_S:-5}; RAFT_SETTLE_S=${RAFT_SETTLE_S:-30}
RAFT_LAG_DURING=${RAFT_LAG_DURING:-5000}; RAFT_LAG_AFTER=${RAFT_LAG_AFTER:-0}
# Appends one Raft progress sample (`<phase> <sample> <node> <partition>
# <applied>` per replica) to stdout; a failed scrape contributes no lines for
# that node, which raft-progress.awk reports as a missing node. A leading
# `<phase> <sample> mark` line registers the sample even when every scrape
# fails, so a cluster-wide scrape failure cannot vanish from the record.
# Partition count: one source for the cluster config and the Raft checker.
PARTITIONS=${PARTITIONS:-12}
# shellcheck source=raft-sample.sh
. "$HERE/raft-sample.sh"
raft_sample() { # <phase> <sample> [per-scrape timeout s, default 5]
  echo "$1 $2 mark"
  for i in 0 1 2; do
    curl -fsS --max-time "${3:-5}" "http://127.0.0.1:$((18080+i))/metrics" 2>/dev/null |
      raft_parse "$1" "$2" "$i" || true
  done
}
raft_check() { # <after_only> <samples file>
  awk -v after_only="$1" -v nodes=3 -v partitions="$PARTITIONS" -v lag_during="$RAFT_LAG_DURING" \
    -v lag_after="$RAFT_LAG_AFTER" -f "$HERE/raft-progress.awk" "$2"; }
trap cleanup EXIT
# The timeout count below matches OpenRaft's ERROR line for a 1 s deadline, so
# both the deadline and the log filter are pinned per node (an inherited
# NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS / RUST_LOG would make it read 0).
for i in 0 1 2; do
  env PORT=$((18080+i)) NANOBPMN_NODES="$NODES" NANOBPMN_NODE_ID=$i \
    NANOBPMN_CLUSTER_SECRET="${CLUSTER_SECRET:-local-rf3-secret}" \
    NANOBPMN_RF=3 NANOBPMN_PARTITIONS="$PARTITIONS" NANOBPMN_RAFT=1 \
    NANOBPMN_REPLICATION=leader-durable NANOBPMN_DURABILITY="${DURABILITY:-async}" \
    NANOBPMN_JOURNAL=segmented NANOBPMN_JOURNAL_LINGER_US=0 \
    NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS=1000 \
    NANOBPMN_DATA_DIR="$OUT/data-$i" RUST_LOG=warn \
    "$BIN" >"$OUT/node-$i.log" 2>&1 &
  PIDS+=($!)
done
# Readiness: each launched child must still be alive and have bound its own
# port (LISTENING_PORT=<port> on stdout) before its topology answers — else a
# stale cluster on these ports would silently take the load.
for i in 0 1 2; do
  ok=""
  for _ in $(seq 120); do
    kill -0 "${PIDS[$i]}" 2>/dev/null || { echo "node $i exited during startup; see $OUT/node-$i.log"; exit 1; }
    if grep -qx "LISTENING_PORT=$((18080+i))" "$OUT/node-$i.log" &&
       curl -fs "http://127.0.0.1:$((18080+i))/v2/topology" >/dev/null; then ok=1; break; fi
    sleep 1
  done
  [ -n "$ok" ] || { echo "node $i not ready within 120s; see $OUT/node-$i.log"; exit 1; }
done
sleep 10 # let every partition elect a leader
PDK=""
for _ in $(seq 30); do
  PDK=$(curl -fs -X POST http://127.0.0.1:18080/v2/deployments \
    -F "resources=@$HERE/test-job.bpmn" | sed -n 's/.*"processDefinitionKey":"\{0,1\}\([0-9]*\).*/\1/p') && [ -n "$PDK" ] && break
  sleep 2
done
[ -n "$PDK" ] || { echo "deploy failed"; exit 1; }
LG=()
for i in 0 1 2; do
  env BASE_URL="http://127.0.0.1:$((18080+i))" PDK="$PDK" TRANSPORT=rest \
    WORKERS=200 MAXPAR="${MAXPAR:-32}" PROD_CONNS="${PROD_CONNS:-8}" RATE=0 MAX_INFLIGHT=0 \
    WARMUP_S=15 DURATION_S="$DUR" DRAIN_S=10 PROGRESS=1 \
    timeout $((DUR + 60)) "$LOADGEN" >"$OUT/loadgen-$i.log" 2>&1 &
  LG+=($!)
done
# Sample per-replica Raft progress across the measurement window only, keyed on
# loadgen's own MEASURE_START / MEASURE_END markers (startup and ready_pause
# vary, so a launch-relative timer would drift): start once every loadgen is
# measuring, stop as soon as ANY one has left its window (the shared window is
# the intersection, so drain on one loadgen cannot satisfy the gate). A sample
# that straddles a MEASURE_END is discarded rather than recorded.
all_marked() { for i in 0 1 2; do grep -q "\[loadgen\] $1" "$OUT/loadgen-$i.log" || return 1; done; }
any_marked() { for i in 0 1 2; do grep -q "\[loadgen\] $1" "$OUT/loadgen-$i.log" && return 0; done; return 1; }
(
  wait_end=$((SECONDS + DUR + 60))
  until all_marked MEASURE_START; do [ "$SECONDS" -lt "$wait_end" ] || exit 0; sleep 0.5; done
  k=0
  until any_marked MEASURE_END; do
    [ "$SECONDS" -lt "$wait_end" ] || break
    s=$(raft_sample during "$((k+1))")
    any_marked MEASURE_END && break
    k=$((k+1)); printf '%s\n' "$s"; sleep "$RAFT_SAMPLE_S"
  done
) >"$OUT/raft-progress.txt" &
SAMPLER=$!
# Per-loadgen exit status (`wait a b c` reports only the last child's).
LGRC=()
for pid in "${LG[@]}"; do rc=0; wait "$pid" || rc=$?; LGRC+=("$rc"); done
wait "$SAMPLER" 2>/dev/null || true; SAMPLER=""
# Post-run convergence: once the load stops every replica must catch up to a
# FIXED per-partition target — the leader's COMMITTED index (see raft-sample.sh)
# in a first post-load sample, so a committed-but-unapplied tail fails while a
# discarded uncommitted suffix does not — rather than to a moving maximum (background proposals can keep the
# leaders advancing, so exact equality across sequential scrapes is not
# convergence). Retry until a wall-clock RAFT_SETTLE_S deadline (each scrape's
# timeout is capped by the remaining budget, so hung endpoints cannot stretch
# it); keep only the final sample. At least one sample is always taken.
settle_end=$((SECONDS + RAFT_SETTLE_S))
# Per-scrape timeout for one 3-replica sample, capped by the remaining budget
# (single source for every settle-phase scrape).
settle_per() {
  local left=$((settle_end - SECONDS)); [ "$left" -ge 1 ] || left=1
  local p=$(( (left + 2) / 3 )); [ "$p" -le 5 ] || p=5; echo "$p"
}
# The target needs every partition's leader row (only leaders report it), so
# retry an incomplete one within the same deadline; raft-progress.awk fails
# the run if it is still incomplete.
while :; do
  raft_sample target 0 "$(settle_per)" >"$OUT/raft-progress-target.txt"
  [ -z "$(raft_check 1 "$OUT/raft-progress-target.txt")" ] && break
  [ "$SECONDS" -lt "$settle_end" ] || break
  sleep 1
done
while :; do
  { cat "$OUT/raft-progress-target.txt"; raft_sample after 999999 "$(settle_per)"; } >"$OUT/raft-progress-after.txt"
  [ -z "$(raft_check 1 "$OUT/raft-progress-after.txt")" ] && break
  [ "$SECONDS" -lt "$settle_end" ] || break
  sleep 1
done
cat "$OUT/raft-progress-after.txt" >>"$OUT/raft-progress.txt"; rm -f "$OUT/raft-progress-after.txt"
for i in 0 1 2; do
  # A node that died under load fails the run (its peers' loadgens can still
  # report positive rates).
  kill -0 "${PIDS[$i]}" 2>/dev/null || { echo "node $i exited during the load run; see $OUT/node-$i.log"; exit 1; }
  # A failed scrape fails the run; a successful scrape with no RPC series
  # (binaries predating #2256) leaves an empty file.
  curl -fsS "http://127.0.0.1:$((18080+i))/metrics" >"$OUT/metrics-$i.txt" ||
    { echo "metrics scrape failed for node $i"; exit 1; }
  grep -E '^nanobpm_raft_rpc' "$OUT/metrics-$i.txt" >"$OUT/rpc-metrics-$i.txt" || true
done
summarize() {
  echo "== $LABEL"
  for i in 0 1 2; do
    # RESULT when loadgen exits cleanly; otherwise (only on a `timeout` kill,
    # rc 124 — REST worker shutdown can outlive it) derive completed/s from the
    # PROGRESS ticker, but only if it covers the whole measurement window.
    rc=${LGRC[$i]}
    # An empty run (loadgen can drop create errors and still exit 0) fails:
    # RESULT needs positive producedRate and tput, PROGRESS positive sums.
    if [ "$rc" = 0 ] && awk '/^RESULT/ { line=$0; p=0; t=0
        for (f=1; f<=NF; f++) { split($f,kv,"="); if (kv[1]=="producedRate") p=kv[2]+0; if (kv[1]=="tput") t=kv[2]+0 }
        ok=(p>0 && t>0) }
      END { if (ok) { print line; exit 0 } exit 1 }' "$OUT/loadgen-$i.log"; then continue; fi
    # Ticks are deltas since the previous tick and can be late under load, so
    # divide by the elapsed time actually covered (previous tick -> last tick),
    # never by the tick count.
    if [ "$rc" = 124 ] && awk -v n="$i" -v d="$DUR" '/^PROGRESS/ {
        split($2,t,"="); split($3,p,"="); split($4,c,"="); ts=t[2]+0
        if (ts>15 && ts<=15+d) { if (!k) start=(seen ? prev : 15); sum+=c[2]; psum+=p[2]; k++; last=ts }
        prev=ts; seen=1 }
      END { span=last-start
            if (k && last >= 15+d-1 && span > 0 && sum > 0 && psum > 0) { printf "node %d: completed/s=%.0f (PROGRESS, %d completions over %.1fs)\n", n, sum/span, sum, span; exit 0 }
            exit 1 }' "$OUT/loadgen-$i.log"; then continue; fi
    echo "node $i: FAILED (loadgen exit $rc, no RESULT with positive producedRate/tput, and PROGRESS does not cover the ${DUR}s window with positive counts; see $OUT/loadgen-$i.log)"
  done
  for i in 0 1 2; do
    # A replica that fail-stopped on divergence and auto-resynced still lets
    # every loadgen report positive rates, so a degraded run must not pass:
    # any non-zero divergence counter or DIVERGE log line fails it.
    div=$(awk '/^nanobpm_raft_divergence_total/ { s+=$NF } END { print s+0 }' "$OUT/metrics-$i.txt")
    dlog=$(grep -cE 'DIVERGE' "$OUT/node-$i.log" || true)
    if [ "$div" != 0 ] || [ "$dlog" != 0 ]; then
      echo "node $i: FAILED (replica divergence: divergence_total=$div, DIVERGE log lines=$dlog; see $OUT/node-$i.log)"
    fi
  done
  # Per-replica Raft progress (#2296): stalls, lag beyond bound, or missing
  # replicas fail the run even when every loadgen reported positive rates.
  rp=$(raft_check 0 "$OUT/raft-progress.txt")
  if [ -n "$rp" ]; then echo "$rp"; else
    echo "raft progress: every replica advanced across $(awk '$1=="during" {print $2}' "$OUT/raft-progress.txt" | sort -u | wc -l | tr -d ' ') in-window samples and converged after the run"
  fi
  for i in 0 1 2; do
    # OpenRaft logs each replication RPC error twice (WARN "error replication"
    # and ERROR "RPCError"); count only the ERROR site, 1 s deadline only.
    echo "node $i AppendEntries 1s timeouts: $(grep -cE 'RPCError.*timeout after 1s when AppendEntries' "$OUT/node-$i.log" || true)"
  done
}
summarize > "$OUT/summary.txt"
cat "$OUT/summary.txt"
grep -q FAILED "$OUT/summary.txt" && exit 1
exit 0
