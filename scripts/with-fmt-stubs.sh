#!/usr/bin/env bash
# Runs a command with the parse-only codegen stubs from fmt-stub-codegen.sh in
# place, removing exactly the stubs it created afterwards (even on failure or
# interrupt), so `make fmt` / `make fmt-check` work in a fresh clone and leave
# the tree clean. Real generated files are never touched (#2222).
#
# Re-entrant: if stubs are already being managed by an outer caller (the state
# file exists), it runs the command without creating or removing anything, so
# the outer owner's cleanup stays authoritative.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
state_file=$(cd "$repo_root" && git rev-parse --path-format=absolute --git-path fmt-stubs.created)

if [ -f "$state_file" ]; then
	exec "$@"
fi

cleanup() { "$repo_root/scripts/fmt-stub-codegen.sh" --cleanup || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM
"$repo_root/scripts/fmt-stub-codegen.sh"
"$@"
