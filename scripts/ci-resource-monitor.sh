#!/usr/bin/env bash
# Background resource monitor for long CI steps (#2422).
#
# Prints disk, memory and the top-RSS processes every INTERVAL seconds, so a
# job that starves the hosted runner ("lost communication", no log) still
# leaves a trail of what grew. Usage, inside a step:
#   scripts/ci-resource-monitor.sh 30 [LOG_FILE] & MON=$!; trap 'kill $MON' EXIT
# With LOG_FILE, each sample is also appended there, so a later `if: always()`
# step can upload it as an artifact (the step log is lost with the runner).
set -u
interval="${1:-30}"
log="${2:-/dev/null}"
while true; do
  {
  echo "::group::[monitor $(date -u +%H:%M:%S)] df / free / top RSS"
  df -h / "${RUNNER_TEMP:-/tmp}" 2>/dev/null | sort -u
  free -m
  ps -eo pid,ppid,rss,pcpu,etimes,comm --sort=-rss | head -n 12
  echo "server children: $(pgrep -c -f nanobpm-gateway-rest-server 2>/dev/null || echo 0)"
  echo "::endgroup::"
  } 2>&1 | tee -a "$log"
  sleep "$interval"
done
