#!/usr/bin/env bash
# The real Camunda AI Agent connector against ad-hoc script tools on RF3 (#3388).
#
# Runs the ignored scenarios of server/tests/ai_agent_connector_e2e.rs: a
# 3-node RF3 cluster of this build, the pinned connector runtime (Docker, host
# networking) and a scripted stub OpenAI-compatible model server in place of a
# real model (no model credentials). This script is the one place the runtime
# version is pinned.
#
# Usage:
#   scripts/ai-agent-connector-harness.sh image   # print the pinned image
#   scripts/ai-agent-connector-harness.sh run     # pull it and run the scenarios
#
# NANO_CONNECTORS_IMAGE overrides the pin (for trying another runtime locally).
set -euo pipefail
# shellcheck source=scripts/lib-require-bash.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib-require-bash.sh"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# connectors 8.8 is the first line shipping the AI Agent job worker
# (io.camunda.agenticai:aiagent-job-worker:1). Pinned by digest.
PINNED_IMAGE="camunda/connectors-bundle:8.8.33@sha256:799148b4e641b4b9b89b605c94120a78a408903257c3e6380b08d50e66a37adc"
IMAGE="${NANO_CONNECTORS_IMAGE:-$PINNED_IMAGE}"

case "${1:-}" in
  image) echo "$IMAGE" ;;
  run)
    docker pull --quiet "$IMAGE" >&2
    (cd "$ROOT/server" && NANO_CONNECTORS_IMAGE="$IMAGE" \
      cargo test --test ai_agent_connector_e2e -- --include-ignored --test-threads=1 --nocapture)
    ;;
  *)
    echo "usage: $0 image|run" >&2
    exit 2
    ;;
esac
