#!/usr/bin/env bash
# Start a throwaway Camunda 8 (8.9+) for the identity/authorization
# differential (https://github.com/nanobpm/nano-bpm/issues/2707), with Basic
# authentication and authorizations ENABLED, and wait until it is healthy.
#
#   formal/parity/identity/start-camunda.sh [image] [port] [management-port]
#   docker rm -f identity-camunda
#
# The image is the one the runtime differential derives from the Zeebe pin
# (formal/parity/runtime/camunda-image.mjs), so both harnesses test the same
# Camunda. Config:
#   * Basic auth, protected API, authorizations on: the surface under test.
#   * One initial user `demo`/`demo` in the built-in `admin` role: the
#     scenarios' admin actor (run.mjs IDENTITY_ADMIN_USER/PASSWORD).
#   * H2 in-memory secondary storage (the lightest config that boots the
#     webapps, as in formal/parity/runtime/start-camunda.sh), small log
#     segments, disk monitoring off.
#   * The management port exposes `configprops` (with values) so
#     observe-defaults.mjs can read the effective camunda.security.* defaults.
#   * Published on 127.0.0.1 only.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
image="${1:-$(node "$here/../runtime/camunda-image.mjs")}"
port="${2:-8080}"
mgmt="${3:-9600}"
name=identity-camunda

docker rm -f "$name" >/dev/null 2>&1 || true
docker run -d --name "$name" -p "127.0.0.1:$port:8080" -p "127.0.0.1:$mgmt:9600" \
  -e ZEEBE_BROKER_DATA_LOGSEGMENTSIZE=16MB \
  -e ZEEBE_BROKER_DATA_DISK_ENABLEMONITORING=false \
  -e CAMUNDA_DATA_SECONDARY_STORAGE_TYPE=rdbms \
  -e 'CAMUNDA_DATA_SECONDARY_STORAGE_RDBMS_URL=jdbc:h2:mem:identity;DB_CLOSE_DELAY=-1;MODE=PostgreSQL' \
  -e CAMUNDA_DATA_SECONDARY_STORAGE_RDBMS_USERNAME=sa \
  -e CAMUNDA_DATA_SECONDARY_STORAGE_RDBMS_PASSWORD= \
  -e CAMUNDA_DATA_SECONDARY_STORAGE_RDBMS_AUTO_DDL=true \
  -e CAMUNDA_SECURITY_AUTHENTICATION_METHOD=BASIC \
  -e CAMUNDA_SECURITY_AUTHENTICATION_UNPROTECTEDAPI=false \
  -e CAMUNDA_SECURITY_AUTHORIZATIONS_ENABLED=true \
  -e CAMUNDA_SECURITY_INITIALIZATION_USERS_0_USERNAME=demo \
  -e CAMUNDA_SECURITY_INITIALIZATION_USERS_0_PASSWORD=demo \
  -e CAMUNDA_SECURITY_INITIALIZATION_USERS_0_NAME=Demo \
  -e CAMUNDA_SECURITY_INITIALIZATION_USERS_0_EMAIL=demo@example.com \
  -e CAMUNDA_SECURITY_INITIALIZATION_DEFAULTROLES_ADMIN_USERS_0=demo \
  -e MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,configprops \
  -e MANAGEMENT_ENDPOINT_CONFIGPROPS_SHOWVALUES=ALWAYS \
  "$image" >/dev/null
echo "started $image on :$port (management :$mgmt)"

for _ in $(seq 1 60); do
  if curl -sf -m 5 -u demo:demo "http://localhost:$port/v2/topology" |
    grep -q '"role":"leader","health":"healthy"'; then
    echo "camunda ready"
    exit 0
  fi
  sleep 5
done
echo "camunda did not become ready within 300s" >&2
docker logs "$name" 2>&1 | tail -100 >&2
exit 1
