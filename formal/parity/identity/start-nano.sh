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

here=$(cd "$(dirname "$0")" && pwd)
authz="$here/../../../server/crates/nano-server-net/src/security/authz.rs"
enums=$(node --input-type=module -e "
import { readFileSync } from 'node:fs';
import { authzEnums } from '$here/lib.mjs';
const e = authzEnums(readFileSync(process.argv[1], 'utf8'));
console.log(e.actions.filter((a) => a !== 'CLUSTER_PEER').map((a) => JSON.stringify(a)).join(', '));
console.log(e.resourceTypes.join('\\n'));
" "$authz")
permissions=$(head -n1 <<<"$enums")
resource_types=$(tail -n +2 <<<"$enums")
[ -n "$permissions" ] && [ -n "$resource_types" ] || { echo "start-nano.sh: could not derive grants from $authz" >&2; exit 1; }

{
  cat <<CONFIG
[security]
providers = ["basic"]

[security.basic]
file = "$dir/users.toml"

[security.authorizations]
enabled = true
CONFIG
  # Every resource type and every user action, derived from nano-server-net's
  # authz.rs ResourceType::ALL / Action::ALL (no hand-kept copy). The action
  # CLUSTER_PEER (cluster-internal traffic, never a user's permission) is left out.
  while IFS= read -r rt; do
    cat <<GRANT

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "basic:demo"
resource-type = "$rt"
resource-ids = ["*"]
permissions = [$permissions]
GRANT
  done <<<"$resource_types"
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
