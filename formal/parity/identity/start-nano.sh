#!/usr/bin/env bash
# Start Nano for the identity/authorization differential
# (https://github.com/nanobpm/nano-bpm/issues/2707), configured like
# start-camunda.sh: Basic authentication only (no loopback provider, so an
# unauthenticated local request is really unauthenticated), authorizations
# ENABLED, and one user `demo`/`demo` holding every permission (Camunda's
# built-in `admin` role).
#
#   formal/parity/identity/start-nano.sh <nanobpm-gateway-rest-server binary> [port]
#   kill "$(cat "$TMPDIR/identity-nano/pid")"
#
# Until Nano has identity entities (https://github.com/nanobpm/nano-bpm/issues/2701),
# the admin is a gateway grant set in the security config file; when the
# engine's built-in roles land, this switches to the same initialization
# config Camunda uses.
set -euo pipefail

bin="${1:?usage: start-nano.sh <server binary> [port]}"
port="${2:-8090}"
dir="${TMPDIR:-/tmp}/identity-nano"
rm -rf "$dir" && mkdir -p "$dir"

hash="$(printf '%s' demo | "$bin" security hash --kind password)"
cat > "$dir/users.toml" <<USERS
[[user]]
username = "demo"
hash = "$hash"
USERS

{
  cat <<CONFIG
[security]
providers = ["basic"]

[security.basic]
file = "$dir/users.toml"

[security.authorizations]
enabled = true
CONFIG
  # Every resource type and permission of nano-server-net's authz.rs, except
  # CLUSTER_PEER (cluster-internal traffic, never a user's permission).
  for rt in PROCESS_DEFINITION PROCESS_INSTANCE JOB USER_TASK DECISION MESSAGE SIGNAL \
    DEPLOYMENT RESOURCE INCIDENT VARIABLE ELEMENT_INSTANCE TENANT USER GROUP ROLE \
    AUTHORIZATION DOCUMENT CLUSTER_VARIABLE AGENT BATCH_OPERATION AUDIT_LOG SYSTEM CONSOLE; do
    cat <<GRANT

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "basic:demo"
resource-type = "$rt"
resource-ids = ["*"]
permissions = ["READ", "CREATE", "UPDATE", "DELETE", "CREATE_PROCESS_INSTANCE", "UPDATE_PROCESS_INSTANCE", "DELETE_PROCESS_INSTANCE", "CANCEL_PROCESS_INSTANCE", "WORK", "CORRELATE", "EVALUATE", "ADMIN"]
GRANT
  done
} > "$dir/security.toml"

PORT="$port" "$bin" --config "$dir/security.toml" > "$dir/nano.log" 2>&1 &
echo $! > "$dir/pid"
echo "started nano (pid $(cat "$dir/pid")) on :$port, log $dir/nano.log"

for _ in $(seq 1 60); do
  if curl -sf -m 5 -u demo:demo "http://localhost:$port/v2/topology" >/dev/null; then
    echo "nano ready"
    exit 0
  fi
  if ! kill -0 "$(cat "$dir/pid")" 2>/dev/null; then break; fi
  sleep 2
done
echo "nano did not become ready" >&2
tail -100 "$dir/nano.log" >&2
exit 1
