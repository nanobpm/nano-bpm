#!/usr/bin/env bash
# Runs a command with the parse-only codegen stubs from fmt-stub-codegen.sh in
# place, removing exactly the stubs it created afterwards (even on failure or
# interrupt), so `make fmt` / `make fmt-check` work in a fresh clone and leave
# the tree clean. Real generated files are never touched (#2222).
#
# Nested calls (NANO_FMT_STUBS_OWNER inherited from an outer wrapper) run the
# command directly. Independent concurrent callers are serialized on a lock
# directory, so one caller's cleanup can never remove stubs another still
# needs. Stubs created externally (a manual `fmt-stub-codegen.sh` run: the
# state file exists but no wrapper owns it) are used and left in place.
set -euo pipefail

if [ -n "${NANO_FMT_STUBS_OWNER:-}" ]; then
	exec "$@"
fi

repo_root=$(git rev-parse --show-toplevel)
git_dir() { (cd "$repo_root" && git rev-parse --path-format=absolute --git-path "$1"); }
state_file=$(git_dir fmt-stubs.created)
lock_dir=$(git_dir fmt-stubs.lock)

# Acquire the lock; reclaim it if its holder is gone (killed with SIGKILL).
while ! mkdir "$lock_dir" 2>/dev/null; do
	holder=$(cat "$lock_dir/pid" 2>/dev/null || true)
	if [ -n "$holder" ] && ! kill -0 "$holder" 2>/dev/null; then
		rm -rf "$lock_dir"
		continue
	fi
	sleep 0.2
done
echo $$ >"$lock_dir/pid"

owned=0
cleanup() {
	if [ "$owned" = 1 ]; then "$repo_root/scripts/fmt-stub-codegen.sh" --cleanup || true; fi
	rm -rf "$lock_dir"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

if [ ! -f "$state_file" ]; then
	owned=1
	"$repo_root/scripts/fmt-stub-codegen.sh"
fi
export NANO_FMT_STUBS_OWNER=$$
"$@"
