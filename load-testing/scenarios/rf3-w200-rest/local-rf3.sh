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
#     binaries that predate #2256).
set -euo pipefail
BIN=$1; LABEL=$2; DUR=${3:-120}
LOADGEN=${LOADGEN:?set LOADGEN}
OUT=${OUT:-/tmp/rf3-w200}/$LABEL
HERE=$(cd "$(dirname "$0")" && pwd)
rm -rf "$OUT"; mkdir -p "$OUT"
NODES="http://127.0.0.1:18080,http://127.0.0.1:18081,http://127.0.0.1:18082"
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }
trap cleanup EXIT
for i in 0 1 2; do
  env PORT=$((18080+i)) NANOBPMN_NODES="$NODES" NANOBPMN_NODE_ID=$i \
    NANOBPMN_RF=3 NANOBPMN_PARTITIONS=12 NANOBPMN_RAFT=1 \
    NANOBPMN_REPLICATION=leader-durable NANOBPMN_DURABILITY=${DURABILITY:-async} \
    NANOBPMN_JOURNAL=segmented NANOBPMN_JOURNAL_LINGER_US=0 \
    NANOBPMN_DATA_DIR="$OUT/data-$i" RUST_LOG=${RUST_LOG:-warn} \
    "$BIN" >"$OUT/node-$i.log" 2>&1 &
  PIDS+=($!)
done
for i in 0 1 2; do
  for _ in $(seq 120); do curl -fs "http://127.0.0.1:$((18080+i))/v2/topology" >/dev/null && break; sleep 1; done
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
    WORKERS=200 MAXPAR=${MAXPAR:-32} PROD_CONNS=${PROD_CONNS:-8} RATE=0 MAX_INFLIGHT=0 \
    WARMUP_S=15 DURATION_S="$DUR" DRAIN_S=10 PROGRESS=1 \
    timeout $((DUR + 60)) "$LOADGEN" >"$OUT/loadgen-$i.log" 2>&1 &
  LG+=($!)
done
wait "${LG[@]}" || true
for i in 0 1 2; do
  curl -fs "http://127.0.0.1:$((18080+i))/metrics" | grep -E '^nanobpm_raft_rpc' >"$OUT/rpc-metrics-$i.txt" || true
done
{
  echo "== $LABEL"
  for i in 0 1 2; do
    # RESULT when loadgen exits cleanly; otherwise derive completed/s from the
    # PROGRESS ticker (REST worker shutdown can outlive the timeout).
    grep -h '^RESULT' "$OUT/loadgen-$i.log" || awk -v n="$i" -v d="$DUR" '/^PROGRESS/ {
        split($2,t,"="); split($4,c,"="); if (t[2]>15 && t[2]<=15+d) {sum+=c[2]; k++} }
      END { if (k) printf "node %d: completed/s=%.0f (PROGRESS mean over %d ticks)\n", n, sum/k, k; else printf "node %d: no data\n", n }' "$OUT/loadgen-$i.log"
  done
  for i in 0 1 2; do
    echo "node $i AppendEntries 1s timeouts: $(grep -cE 'timeout after .* when AppendEntries' "$OUT/node-$i.log" || true)"
  done
} | tee "$OUT/summary.txt"
