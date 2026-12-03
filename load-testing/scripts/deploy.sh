#!/bin/bash
# deploy.sh - swap in nano-gw-new + wipe-restart all 3 nodes on OOTB defaults
# (leader-durable, RF3, 12 partitions, adaptive rails; the verification launcher).
# Usage: deploy.sh <MAXBKLOG|default|off> [CAP] [LIVENESS]
SSHK="-i /home/joshua.wulf/.ssh/google_compute_engine -o StrictHostKeyChecking=no -o ConnectTimeout=10"
NODES="10.128.0.19 10.128.0.20 10.128.0.18"
MAXBKLOG="${1:-default}"; CAP="${2:-100000}"; LIVENESS="${3:-600000}"
# Positional args are interpolated unquoted into the remote command: allow only
# default|off|digits for MAXBKLOG and digits for CAP/LIVENESS, before the wipe (#2302).
case "$MAXBKLOG" in
  default|off) ;;
  ''|*[!0-9]*) echo "deploy.sh: MAXBKLOG (\$1) must be default, off or digits; nothing was stopped or wiped" >&2; exit 2 ;;
esac
for v in "CAP:$CAP" "LIVENESS:$LIVENESS"; do
  case "${v#*:}" in
    ''|*[!0-9]*) echo "deploy.sh: ${v%%:*} must be digits only; nothing was stopped or wiped" >&2; exit 2 ;;
  esac
done
# Read-model exporter A/B (pluggable-exporter epic #133): set NANO_EXP_MODE=remote|tee
# and NANO_EXP_ENDPOINT=http://<exporter-vm>:9700/ingest to run nodes off-node.
EXP_MODE="${NANO_EXP_MODE:-}"; EXP_ENDPOINT="${NANO_EXP_ENDPOINT:-}"
# Every value below is interpolated into the remote ssh command line, so each is
# validated here in EVERY exporter mode, BEFORE the destructive stop+wipe loop
# (#2302): shell metacharacters would be executed by the remote shell, and
# whitespace/control characters cannot travel in the HTTP header that carries a
# secret (and both services reject blank secrets).
ssh_safe() { # <name> <value>: reject shell metacharacters
  case "$2" in
    *[\"\$\`\\]*|*"'"*) echo "deploy.sh: $1 must not contain quotes, \$, backticks or backslashes; nothing was stopped or wiped" >&2; exit 2 ;;
  esac
}
header_safe() { # <name> <value>: printable ASCII (0x21-0x7E) only
  # Locale-independent allowlist: [:cntrl:] depends on LC_ALL and misses Unicode
  # controls (e.g. U+0085) that the Rust validator (char::is_control) rejects.
  local LC_ALL=C
  case "$2" in
    *[!!-~]*) echo "deploy.sh: $1 must be printable ASCII without whitespace or control characters; nothing was stopped or wiped" >&2; exit 2 ;;
  esac
}
secret_safe() { # <name> <value>: ssh_safe + header_safe
  ssh_safe "$1" "$2"
  header_safe "$1" "$2"
}
case "$EXP_MODE" in
  ""|sqlite|tee|remote) ;;
  *) echo "deploy.sh: NANO_EXP_MODE must be sqlite, tee or remote; nothing was stopped or wiped" >&2; exit 2 ;;
esac
ssh_safe NANO_EXP_ENDPOINT "$EXP_ENDPOINT"
header_safe NANO_EXP_ENDPOINT "$EXP_ENDPOINT"
# Falcon cluster-channel secret (ADR 0039). REQUIRED: a multi-node gateway refuses
# to start without NANOBPMN_CLUSTER_SECRET (#2302).
CLUSTER_SECRET="${NANO_CLUSTER_SECRET:-}"
if [ -z "$CLUSTER_SECRET" ]; then
  echo "deploy.sh: NANO_CLUSTER_SECRET is required (multi-node gateways refuse to start without it, #2302); nothing was stopped or wiped" >&2
  exit 2
fi
secret_safe NANO_CLUSTER_SECRET "$CLUSTER_SECRET"
# Shared nano-exporter secret (#2302 item 5): required for remote/tee export (the
# exporter 401s unauthenticated batches and the node retries them forever).
EXPORTER_SECRET="${NANO_EXPORTER_SECRET:-}"
secret_safe NANO_EXPORTER_SECRET "$EXPORTER_SECRET"
if [ -n "$EXP_MODE" ] && [ "$EXP_MODE" != "sqlite" ]; then
  if [ -z "$EXPORTER_SECRET" ]; then
    echo "deploy.sh: NANO_EXPORTER_SECRET is required for NANO_EXP_MODE=$EXP_MODE (the exporter rejects unauthenticated batches, #2302); nothing was stopped or wiped" >&2
    exit 2
  fi
else
  EXPORTER_SECRET="" # unused off the remote/tee path: never forward it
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
header_safe NANO_API_TOKEN "$NANO_API_TOKEN" # sent as a bearer header: printable ASCII only
LB64="IyEvYmluL2Jhc2gKIyBWZXJpZmljYXRpb24gbGF1bmNoZXI6IE5FVyBiaW5hcnkgKG5hbm8tZ3ctbmV3IC0+IG5hbm8tZ3cpIHVuZGVyIGxlYWRlci1kdXJhYmxlCiMgd2l0aCB0aGUgTkVXIERFRkFVTFRTLiBEb2VzIE5PVCBzZXQgTkFOT0JQTU5fUkVQTElDQVRFX0FDVElWQVRJT04gKHNvIHRoZSBuZXcKIyBtb2RlLWRlcGVuZGVudCBkZWZhdWx0IGFwcGxpZXM6IGxlYWRlci1sb2NhbCB1bmRlciBsZWFkZXItZHVyYWJsZSkuIEFkbWlzc2lvbgojIGJhY2tsb2cgaXMgcGFyYW1ldGVyaXplZDogImRlZmF1bHQiIG9taXRzIHRoZSBlbnYgKGFkYXB0aXZlIGJhY2tzdG9wKSwgIm9mZiIKIyBkaXNhYmxlcywgYSBudW1iZXIgc2V0cyBhbiBleHBsaWNpdCBwZXItbm9kZSBjYXAuCiMKIyBSZWFkLW1vZGVsIGV4cG9ydGVyIG1vZGUgaXMgcGFyYW1ldGVyaXplZCB2aWEgcG9zaXRpb25hbCBhcmdzIDQgJiA1IChmb3J3YXJkZWQKIyBieSBkZXBsb3kuc2ggZnJvbSBOQU5PX0VYUF9NT0RFIC8gTkFOT19FWFBfRU5EUE9JTlQpLCBzbyB0aGUgcmVtb3RlLWV4cG9ydGVyIEEvQgojIG5lZWRzIG5vIHJlLWVuY29kaW5nIG9mIHRoaXMgbGF1bmNoZXI6CiMgICAkNCBFWFBfTU9ERSAgICAgc3FsaXRlIChkZWZhdWx0KSB8IHRlZSB8IHJlbW90ZSAgIC0+IE5BTk9CUE1OX1JFQURfRVhQT1JURVIKIyAgICQ1IEVYUF9FTkRQT0lOVCBjZW50cmFsIG5hbm8tZXhwb3J0ZXIgYmF0Y2ggVVJMICAgIC0+IE5BTk9CUE1OX0VYUE9SVEVSX0VORFBPSU5UCnNldCAtZQpNQVhCS0xPRz0iJHsxOi1kZWZhdWx0fSIKQ0FQPSIkezI6LTEwMDAwMH0iCkxJVkVORVNTPSIkezM6LTYwMDAwMH0iCkVYUF9NT0RFPSIkezQ6LX0iCkVYUF9FTkRQT0lOVD0iJHs1Oi19IgojIEZhbGNvbiBjbHVzdGVyLWNoYW5uZWwgc2VjcmV0IChBRFIgMDAzOSkuIFBlZXJzIGRpYWwgL2NsdXN0ZXI7IHdoZW4gdGhpcyBpcyBzZXQgdGhlCiMgaGFuZHNoYWtlIHJlcXVpcmVzIHgtbmFuby1jbHVzdGVyLXNlY3JldC4gRm9yd2FyZGVkIGJ5IGRlcGxveS5zaCBhcyAkNiBmcm9tCiMgTkFOT19DTFVTVEVSX1NFQ1JFVC4gUmVxdWlyZWQ6IGEgbXVsdGktbm9kZSBnYXRld2F5IHJlZnVzZXMgdG8gc3RhcnQgd2l0aG91dCBpdAojICgjMjMwMikuIEFsbCBub2RlcyBtdXN0IHNoYXJlIHRoZSB2YWx1ZS4KQ0xVU1RFUl9TRUNSRVQ9IiR7NjotfSIKWyAtbiAiJENMVVNURVJfU0VDUkVUIiBdIHx8IHsgZWNobyAibm9kZS1sYXVuY2gtdmVyaWZ5OiBjbHVzdGVyIHNlY3JldCAoXCQ2KSBpcyByZXF1aXJlZCAoIzIzMDIpIiA+JjI7IGV4aXQgMjsgfQojIFNoYXJlZCBuYW5vLWV4cG9ydGVyIHNlY3JldCAoIzIzMDIgaXRlbSA1KSwgZm9yd2FyZGVkIGJ5IGRlcGxveS5zaCBhcyAkNyBmcm9tCiMgTkFOT19FWFBPUlRFUl9TRUNSRVQuIFJlcXVpcmVkIGZvciByZW1vdGUvdGVlIGV4cG9ydDogdGhlIGV4cG9ydGVyIGFuc3dlcnMgNDAxCiMgdG8gYmF0Y2hlcyB3aXRob3V0IGl0LCBhbmQgdGhlIG5vZGUgcmV0cmllcyB0aGVtIGZvcmV2ZXIuCkVYUE9SVEVSX1NFQ1JFVD0iJHs3Oi19IgpOSUQ9IiR7SE9TVE5BTUUjIyotfSIKTk9ERVM9Imh0dHA6Ly8xMC4xMjguMC4xOTo4MDgwLGh0dHA6Ly8xMC4xMjguMC4yMDo4MDgwLGh0dHA6Ly8xMC4xMjguMC4xODo4MDgwIgpjcCAtZiAiJEhPTUUvbmFuby1ndy1uZXciICIkSE9NRS9uYW5vLWd3IgpCS0xPR19BUkc9KCkKY2FzZSAiJE1BWEJLTE9HIiBpbgogIGRlZmF1bHQpIDogOzsgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAjIG9taXQgLT4gYWRhcHRpdmUgZGVmYXVsdAogICopICAgICAgIEJLTE9HX0FSRz0oLS1zZXRlbnY9TkFOT0JQTU5fQURNSVNTSU9OX01BWF9CQUNLTE9HPSIkTUFYQktMT0ciKSA7Owplc2FjCiMgUmVhZC1tb2RlbCBleHBvcnRlciBzZWxlY3Rpb24gKHBsdWdnYWJsZS1leHBvcnRlciBlcGljICMxMzMpLiBPbWl0dGVkID0+IHNxbGl0ZS4KRVhQX0FSRz0oKQppZiBbIC1uICIkRVhQX01PREUiIF0gJiYgWyAiJEVYUF9NT0RFIiAhPSAic3FsaXRlIiBdOyB0aGVuCiAgRVhQX0FSRys9KC0tc2V0ZW52PU5BTk9CUE1OX1JFQURfRVhQT1JURVI9IiRFWFBfTU9ERSIpCiAgWyAtbiAiJEVYUF9FTkRQT0lOVCIgXSAmJiBFWFBfQVJHKz0oLS1zZXRlbnY9TkFOT0JQTU5fRVhQT1JURVJfRU5EUE9JTlQ9IiRFWFBfRU5EUE9JTlQiKQogIFsgLW4gIiRFWFBPUlRFUl9TRUNSRVQiIF0gfHwgeyBlY2hvICJub2RlLWxhdW5jaC12ZXJpZnk6IGV4cG9ydGVyIHNlY3JldCAoXCQ3KSBpcyByZXF1aXJlZCBmb3IgZXhwb3J0ZXIgbW9kZSAkRVhQX01PREUgKCMyMzAyKSIgPiYyOyBleGl0IDI7IH0KICBFWFBfQVJHKz0oLS1zZXRlbnY9TkFOT0JQTU5fRVhQT1JURVJfU0VDUkVUPSIkRVhQT1JURVJfU0VDUkVUIikKZmkKIyBGYWxjb24gY2x1c3Rlci1jaGFubmVsIHNlY3JldCAoQURSIDAwMzkpLiBBbHdheXMgc2V0OiB0aGUgZ3VhcmQgYWJvdmUgZXhpdHMgMgojIHdoZW4gJDYgaXMgZW1wdHksIHNvIGV2ZXJ5IG5vZGUgZ2V0cyB0aGUgc2hhcmVkIHNlY3JldCAoIzIzMDIpLgpTRUNfQVJHPSgtLXNldGVudj1OQU5PQlBNTl9DTFVTVEVSX1NFQ1JFVD0iJENMVVNURVJfU0VDUkVUIikKc3VkbyBzeXN0ZW1kLXJ1biAtLXVuaXQ9bmFubyAtLWNvbGxlY3QgXAogIC0tdWlkPSQoaWQgLXUpIC0tZ2lkPSQoaWQgLWcpIFwKICAtLXNldGVudj1IT01FPSRIT01FIC0tc2V0ZW52PVBPUlQ9ODA4MCAtLXNldGVudj1OQU5PQlBNX0xJU1RFTj0wLjAuMC4wIC0tc2V0ZW52PU5BTk9CUE1fQVBJX1RPS0VOPSIke05BTk9fQVBJX1RPS0VOOj9zZXQgTkFOT19BUElfVE9LRU4gKD49IDMyIGNoYXJzKTogYSBub24tbG9vcGJhY2sgbGlzdGVuIHJlcXVpcmVzIE5BTk9CUE1fQVBJX1RPS0VOfSIgXAogIC0tc2V0ZW52PU5BTk9CUE1OX05PREVTPSIkTk9ERVMiIC0tc2V0ZW52PU5BTk9CUE1OX05PREVfSUQ9IiROSUQiIFwKICAtLXNldGVudj1OQU5PQlBNTl9SRj0zIC0tc2V0ZW52PU5BTk9CUE1OX1BBUlRJVElPTlM9MTIgXAogIC0tc2V0ZW52PU5BTk9CUE1OX0pPVVJOQUw9c2VnbWVudGVkIC0tc2V0ZW52PU5BTk9CUE1OX0xFQU5fU05BUFNIT1Q9MSBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fREFUQV9ESVI9JEhPTUUvbmFuby1kYXRhIFwKICAtLXNldGVudj1OQU5PQlBNTl9WQVJfU1BJTEw9YWRhcHRpdmUgLS1zZXRlbnY9TkFOT0JQTU5fVkFSX1NQSUxMX01CPTcwMCBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fQ09MRF9TUElMTD1hZGFwdGl2ZSAtLXNldGVudj1OQU5PQlBNTl9DT0xEX1NQSUxMX01CPTcwMCBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fSElTVE9SWV9SRVRFTlRJT049YWRhcHRpdmUgLS1zZXRlbnY9TkFOT0JQTU5fSElTVE9SWV9SRVRFTlRJT05fTUI9NjAwMCBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fRVhQT1JURVJfUVVFVUU9YWRhcHRpdmUgLS1zZXRlbnY9TkFOT0JQTU5fTUVNX1dBVEVSTUFSSz1hZGFwdGl2ZSBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fUkFGVD0xIC0tc2V0ZW52PU5BTk9CUE1OX1JFUExJQ0FUSU9OPWxlYWRlci1kdXJhYmxlIFwKICAtLXNldGVudj1OQU5PQlBNTl9EVVJBQklMSVRZPXN5bmMgLS1zZXRlbnY9TkFOT0JQTU5fSk9VUk5BTF9MSU5HRVJfVVM9MCBcCiAgLS1zZXRlbnY9TkFOT0JQTU5fU0xBX01PREU9bGF0ZW5jeSBcCiAgIiR7QktMT0dfQVJHW0BdfSIgXAogICIke0VYUF9BUkdbQF19IiBcCiAgIiR7U0VDX0FSR1tAXX0iIFwKICAtLXNldGVudj1OQU5PQlBNTl9BRE1JU1NJT05fTUFYX0NSRUFURV9RVUVVRT0iJENBUCIgXAogIC0tc2V0ZW52PU5BTk9CUE1OX1NUUkVBTV9MSVZFTkVTU19NUz0iJExJVkVORVNTIiBcCiAgJEhPTUUvbmFuby1ndwpzbGVlcCAzCnN5c3RlbWN0bCBpcy1hY3RpdmUgbmFuby5zZXJ2aWNlICYmIGVjaG8gIkxBVU5DSEVELVZFUklGWSBub2RlLSROSUQgcmVwbGljYXRlX2FjdGl2YXRpb249REVGQVVMVCBtYXhCYWNrbG9nPSRNQVhCS0xPRyBsaXZlbmVzcz0kTElWRU5FU1MgZXhwb3J0ZXI9JHtFWFBfTU9ERTotc3FsaXRlfSBjbHVzdGVyX3NlY3JldD1zZXQgc2hhICQoc2hhMjU2c3VtIH4vbmFuby1nd3xjdXQgLWMxLTE2KSIK"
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
  ssh $SSHK $ip "NANO_API_TOKEN='$NANO_API_TOKEN' nohup ~/node-launch-verify.sh $MAXBKLOG $CAP $LIVENESS \"$EXP_MODE\" \"$EXP_ENDPOINT\" \"$CLUSTER_SECRET\" \"$EXPORTER_SECRET\" >~/nano-launch.log 2>&1 & echo started-$ip"
  sleep 8
done
sleep 4
for ip in $NODES; do ssh $SSHK $ip "cat ~/nano-launch.log 2>/dev/null | tail -1"; done
echo "=== DEPLOY DONE ==="
