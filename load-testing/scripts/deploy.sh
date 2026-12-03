#!/bin/bash
# deploy.sh - swap in nano-gw-new + wipe-restart all 3 nodes on OOTB defaults
# (leader-durable, RF3, 12 partitions, adaptive rails; the verification launcher).
# Usage: deploy.sh <MAXBKLOG|default|off> [CAP] [LIVENESS]
SSHK="-i /home/joshua.wulf/.ssh/google_compute_engine -o StrictHostKeyChecking=no -o ConnectTimeout=10"
NODES="10.128.0.19 10.128.0.20 10.128.0.18"
MAXBKLOG="${1:-default}"; CAP="${2:-100000}"; LIVENESS="${3:-600000}"
# Read-model exporter A/B (pluggable-exporter epic #133): set NANO_EXP_MODE=remote|tee
# and NANO_EXP_ENDPOINT=http://<exporter-vm>:9700/ingest to run nodes off-node.
EXP_MODE="${NANO_EXP_MODE:-}"; EXP_ENDPOINT="${NANO_EXP_ENDPOINT:-}"
# Falcon cluster-channel secret (ADR 0039). REQUIRED: a multi-node gateway refuses
# to start without NANOBPMN_CLUSTER_SECRET (#2302). Validated here, BEFORE the
# destructive stop+wipe loop below, so a missing secret never wipes the cluster.
CLUSTER_SECRET="${NANO_CLUSTER_SECRET:-}"
if [ -z "$CLUSTER_SECRET" ]; then
  echo "deploy.sh: NANO_CLUSTER_SECRET is required (multi-node gateways refuse to start without it, #2302); nothing was stopped or wiped" >&2
  exit 2
fi
# A non-loopback listen requires NANOBPM_API_TOKEN of >= 32 chars (issue #2299);
# the launcher reads it from NANO_API_TOKEN, forwarded to each node below. Validated
# here, BEFORE the destructive stop+wipe loop, so a missing or short token (which
# every node would refuse at startup) never wipes the cluster.
NANO_API_TOKEN="${NANO_API_TOKEN:-}"
if [ "${#NANO_API_TOKEN}" -lt 32 ]; then
  echo "deploy.sh: NANO_API_TOKEN must be set to >= 32 chars (the nodes listen on 0.0.0.0 and refuse a shorter NANOBPM_API_TOKEN); nothing was stopped or wiped" >&2
  exit 2
fi
# The server trims the token before its 32-char check (resolve_api_token), so
# whitespace would let a padded short token past the length check above; reject it.
case "$NANO_API_TOKEN" in
  *[[:space:]]*) echo "deploy.sh: NANO_API_TOKEN must not contain whitespace; nothing was stopped or wiped" >&2; exit 2 ;;
  *"'"*) echo "deploy.sh: NANO_API_TOKEN must not contain a single quote; nothing was stopped or wiped" >&2; exit 2 ;;
esac
LB64="IyEvYmluL2Jhc2gKIyBWZXJpZmljYXRpb24gbGF1bmNoZXI6IE5FVyBiaW5hcnkgKG5hbm8tZ3ctbmV3IC0+IG5hbm8tZ3cpIHVuZGVyIGxlYWRlci1kdXJhYmxlCiMgd2l0aCB0aGUgTkVXIERFRkFVTFRTLiBEb2VzIE5PVCBzZXQgTkFOT0JQTU5fUkVQTElDQVRFX0FDVElWQVRJT04gKHNvIHRoZSBuZXcKIyBtb2RlLWRlcGVuZGVudCBkZWZhdWx0IGFwcGxpZXM6IGxlYWRlci1sb2NhbCB1bmRlciBsZWFkZXItZHVyYWJsZSkuIEFkbWlzc2lvbgojIGJhY2tsb2cgaXMgcGFyYW1ldGVyaXplZDogImRlZmF1bHQiIG9taXRzIHRoZSBlbnYgKGFkYXB0aXZlIGJhY2tzdG9wKSwgIm9mZiIKIyBkaXNhYmxlcywgYSBudW1iZXIgc2V0cyBhbiBleHBsaWNpdCBwZXItbm9kZSBjYXAuCiMKIyBSZWFkLW1vZGVsIGV4cG9ydGVyIG1vZGUgaXMgcGFyYW1ldGVyaXplZCB2aWEgcG9zaXRpb25hbCBhcmdzIDQgJiA1IChmb3J3YXJkZWQKIyBieSBkZXBsb3kuc2ggZnJvbSBOQU5PX0VYUF9NT0RFIC8gTkFOT19FWFBfRU5EUE9JTlQpLCBzbyB0aGUgcmVtb3RlLWV4cG9ydGVyIEEvQgojIG5lZWRzIG5vIHJlLWVuY29kaW5nIG9mIHRoaXMgbGF1bmNoZXI6CiMgICAkNCBFWFBfTU9ERSAgICAgc3FsaXRlIChkZWZhdWx0KSB8IHRlZSB8IHJlbW90ZSAgIC0+IE5BTk9CUE1OX1JFQURfRVhQT1JURVIKIyAgICQ1IEVYUF9FTkRQT0lOVCBjZW50cmFsIG5hbm8tZXhwb3J0ZXIgYmF0Y2ggVVJMICAgIC0+IE5BTk9CUE1OX0VYUE9SVEVSX0VORFBPSU5UCnNldCAtZQpNQVhCS0xPRz0iJHsxOi1kZWZhdWx0fSIKQ0FQPSIkezI6LTEwMDAwMH0iCkxJVkVORVNTPSIkezM6LTYwMDAwMH0iCkVYUF9NT0RFPSIkezQ6LX0iCkVYUF9FTkRQT0lOVD0iJHs1Oi19IgojIEZhbGNvbiBjbHVzdGVyLWNoYW5uZWwgc2VjcmV0IChBRFIgMDAzOSkuIFBlZXJzIGRpYWwgL2NsdXN0ZXI7IHdoZW4gdGhpcyBpcyBzZXQgdGhlCiMgaGFuZHNoYWtlIHJlcXVpcmVzIHgtbmFuby1jbHVzdGVyLXNlY3JldC4gRm9yd2FyZGVkIGJ5IGRlcGxveS5zaCBhcyAkNiBmcm9tCiMgTkFOT19DTFVTVEVSX1NFQ1JFVC4gUmVxdWlyZWQ6IGEgbXVsdGktbm9kZSBnYXRld2F5IHJlZnVzZXMgdG8gc3RhcnQgd2l0aG91dCBpdAojICgjMjMwMikuIEFsbCBub2RlcyBtdXN0IHNoYXJlIHRoZSB2YWx1ZS4KQ0xVU1RFUl9TRUNSRVQ9IiR7NjotfSIKWyAtbiAiJENMVVNURVJfU0VDUkVUIiBdIHx8IHsgZWNobyAibm9kZS1sYXVuY2gtdmVyaWZ5OiBjbHVzdGVyIHNlY3JldCAoXCQ2KSBpcyByZXF1aXJlZCAoIzIzMDIpIiA+JjI7IGV4aXQgMjsgfQpOSUQ9IiR7SE9TVE5BTUUjIyotfSIKTk9ERVM9Imh0dHA6Ly8xMC4xMjguMC4xOTo4MDgwLGh0dHA6Ly8xMC4xMjguMC4yMDo4MDgwLGh0dHA6Ly8xMC4xMjguMC4xODo4MDgwIgpjcCAtZiAiJEhPTUUvbmFuby1ndy1uZXciICIkSE9NRS9uYW5vLWd3IgpCS0xPR19BUkc9KCkKY2FzZSAiJE1BWEJLTE9HIiBpbgogIGRlZmF1bHQpIDogOzsgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAjIG9taXQgLT4gYWRhcHRpdmUgZGVmYXVsdAogICopICAgICAgIEJLTE9HX0FSRz0oLS1zZXRlbnY9TkFOT0JQTU5fQURNSVNTSU9OX01BWF9CQUNLTE9HPSIkTUFYQktMT0ciKSA7Owplc2FjCiMgUmVhZC1tb2RlbCBleHBvcnRlciBzZWxlY3Rpb24gKHBsdWdnYWJsZS1leHBvcnRlciBlcGljICMxMzMpLiBPbWl0dGVkID0+IHNxbGl0ZS4KRVhQX0FSRz0oKQppZiBbIC1uICIkRVhQX01PREUiIF0gJiYgWyAiJEVYUF9NT0RFIiAhPSAic3FsaXRlIiBdOyB0aGVuCiAgRVhQX0FSRys9KC0tc2V0ZW52PU5BTk9CUE1OX1JFQURfRVhQT1JURVI9IiRFWFBfTU9ERSIpCiAgWyAtbiAiJEVYUF9FTkRQT0lOVCIgXSAmJiBFWFBfQVJHKz0oLS1zZXRlbnY9TkFOT0JQTU5fRVhQT1JURVJfRU5EUE9JTlQ9IiRFWFBfRU5EUE9JTlQiKQpmaQojIEZhbGNvbiBjbHVzdGVyLWNoYW5uZWwgc2VjcmV0IChBRFIgMDAzOSkuIEFsd2F5cyBzZXQ6IHRoZSBndWFyZCBhYm92ZSBleGl0cyAyCiMgd2hlbiAkNiBpcyBlbXB0eSwgc28gZXZlcnkgbm9kZSBnZXRzIHRoZSBzaGFyZWQgc2VjcmV0ICgjMjMwMikuClNFQ19BUkc9KC0tc2V0ZW52PU5BTk9CUE1OX0NMVVNURVJfU0VDUkVUPSIkQ0xVU1RFUl9TRUNSRVQiKQpzdWRvIHN5c3RlbWQtcnVuIC0tdW5pdD1uYW5vIC0tY29sbGVjdCBcCiAgLS11aWQ9JChpZCAtdSkgLS1naWQ9JChpZCAtZykgXAogIC0tc2V0ZW52PUhPTUU9JEhPTUUgLS1zZXRlbnY9UE9SVD04MDgwIC0tc2V0ZW52PU5BTk9CUE1fTElTVEVOPTAuMC4wLjAgLS1zZXRlbnY9TkFOT0JQTV9BUElfVE9LRU49IiR7TkFOT19BUElfVE9LRU46P3NldCBOQU5PX0FQSV9UT0tFTiAoPj0gMzIgY2hhcnMpOiBhIG5vbi1sb29wYmFjayBsaXN0ZW4gcmVxdWlyZXMgTkFOT0JQTV9BUElfVE9LRU59IiBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fTk9ERVM9IiROT0RFUyIgLS1zZXRlbnY9TkFOT0JQTU5fTk9ERV9JRD0iJE5JRCIgXAogIC0tc2V0ZW52PU5BTk9CUE1OX1JGPTMgLS1zZXRlbnY9TkFOT0JQTU5fUEFSVElUSU9OUz0xMiBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fSk9VUk5BTD1zZWdtZW50ZWQgLS1zZXRlbnY9TkFOT0JQTU5fTEVBTl9TTkFQU0hPVD0xIFwKICAtLXNldGVudj1OQU5PQlBNTl9EQVRBX0RJUj0kSE9NRS9uYW5vLWRhdGEgXAogIC0tc2V0ZW52PU5BTk9CUE1OX1ZBUl9TUElMTD1hZGFwdGl2ZSAtLXNldGVudj1OQU5PQlBNTl9WQVJfU1BJTExfTUI9NzAwIFwKICAtLXNldGVudj1OQU5PQlBNTl9DT0xEX1NQSUxMPWFkYXB0aXZlIC0tc2V0ZW52PU5BTk9CUE1OX0NPTERfU1BJTExfTUI9NzAwIFwKICAtLXNldGVudj1OQU5PQlBNTl9ISVNUT1JZX1JFVEVOVElPTj1hZGFwdGl2ZSAtLXNldGVudj1OQU5PQlBNTl9ISVNUT1JZX1JFVEVOVElPTl9NQj02MDAwIFwKICAtLXNldGVudj1OQU5PQlBNTl9FWFBPUlRFUl9RVUVVRT1hZGFwdGl2ZSAtLXNldGVudj1OQU5PQlBNTl9NRU1fV0FURVJNQVJLPWFkYXB0aXZlIFwKICAtLXNldGVudj1OQU5PQlBNTl9SQUZUPTEgLS1zZXRlbnY9TkFOT0JQTU5fUkVQTElDQVRJT049bGVhZGVyLWR1cmFibGUgXAogIC0tc2V0ZW52PU5BTk9CUE1OX0RVUkFCSUxJVFk9c3luYyAtLXNldGVudj1OQU5PQlBNTl9KT1VSTkFMX0xJTkdFUl9VUz0wIFwKICAtLXNldGVudj1OQU5PQlBNTl9TTEFfTU9ERT1sYXRlbmN5IFwKICAiJHtCS0xPR19BUkdbQF19IiBcCiAgIiR7RVhQX0FSR1tAXX0iIFwKICAiJHtTRUNfQVJHW0BdfSIgXAogIC0tc2V0ZW52PU5BTk9CUE1OX0FETUlTU0lPTl9NQVhfQ1JFQVRFX1FVRVVFPSIkQ0FQIiBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fU1RSRUFNX0xJVkVORVNTX01TPSIkTElWRU5FU1MiIFwKICAkSE9NRS9uYW5vLWd3CnNsZWVwIDMKc3lzdGVtY3RsIGlzLWFjdGl2ZSBuYW5vLnNlcnZpY2UgJiYgZWNobyAiTEFVTkNIRUQtVkVSSUZZIG5vZGUtJE5JRCByZXBsaWNhdGVfYWN0aXZhdGlvbj1ERUZBVUxUIG1heEJhY2tsb2c9JE1BWEJLTE9HIGxpdmVuZXNzPSRMSVZFTkVTUyBleHBvcnRlcj0ke0VYUF9NT0RFOi1zcWxpdGV9IGNsdXN0ZXJfc2VjcmV0PXNldCBzaGEgJChzaGEyNTZzdW0gfi9uYW5vLWd3fGN1dCAtYzEtMTYpIgo="
# Derive the launcher from the decoded reference when it sits next to this script
# (the repo checkout), so the two cannot drift; the embedded copy is the fallback
# for a deploy.sh copied alone to the ops host.
REF="$(dirname "$0")/node-launch-verify.reference.sh"
[ -f "$REF" ] && LB64="$(tail -n +6 "$REF" | base64 | tr -d '\n')"
for ip in $NODES; do
  echo "--- deploy+wipe $ip ---"
  ssh $SSHK $ip "echo '$LB64' | base64 -d > ~/node-launch-verify.sh && chmod +x ~/node-launch-verify.sh; for p in \$(pgrep -x nano-gw); do kill \$p; done; for i in \$(seq 1 40); do pgrep -x nano-gw >/dev/null || break; sleep 1; done; if pgrep -x nano-gw >/dev/null; then for p in \$(pgrep -x nano-gw); do kill -9 \$p; done; fi; sleep 1; rm -rf ~/nano-data; echo wiped-\$(pgrep -x nano-gw|wc -l)"
done
# --- disk preflight: refuse to launch a soak without headroom (prevents ENOSPC crash) ---
GUARD="$(dirname "$0")/disk-guard.sh"; [ -x "$GUARD" ] || GUARD="$HOME/disk-guard.sh"
if [ -x "$GUARD" ]; then
  "$GUARD" preflight "${DISK_MIN_FREE_GB:-40}" || { echo "ABORT: disk preflight failed (see above)"; exit 1; }
fi
echo "=== staggered start (leader-durable, DEFAULT activation, maxBacklog=$MAXBKLOG) ==="
for ip in $NODES; do
  ssh $SSHK $ip "NANO_API_TOKEN='$NANO_API_TOKEN' nohup ~/node-launch-verify.sh $MAXBKLOG $CAP $LIVENESS \"$EXP_MODE\" \"$EXP_ENDPOINT\" \"$CLUSTER_SECRET\" >~/nano-launch.log 2>&1 & echo started-$ip"
  sleep 8
done
sleep 4
for ip in $NODES; do ssh $SSHK $ip "cat ~/nano-launch.log 2>/dev/null | tail -1"; done
echo "=== DEPLOY DONE ==="
