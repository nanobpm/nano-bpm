#!/usr/bin/env bash
# Runs a command with the parse-only codegen stubs from fmt-stub-codegen.sh in
# place, removing exactly the stubs it created afterwards (even on failure or
# interrupt), so `make fmt` / `make fmt-check` work in a fresh clone and leave
# the tree clean. Real generated files are never touched (#2222).
#
# Nested calls (NANO_FMT_STUBS_OWNER inherited from an outer wrapper) run the
# command directly. Independent concurrent callers are serialized on a kernel
# file lock, so one caller's cleanup can never remove stubs another still
# needs. Stubs created externally (a manual `fmt-stub-codegen.sh` run: the
# state file exists but no wrapper owns it) are used and left in place.
set -euo pipefail

if [ -n "${NANO_FMT_STUBS_OWNER:-}" ]; then
	exec "$@"
fi

repo_root=$(git rev-parse --show-toplevel)
git_dir() { (cd "$repo_root" && git rev-parse --path-format=absolute --git-path "$1"); }
state_file=$(git_dir fmt-stubs.created)
lock_file=$(git_dir fmt-stubs.lock)

# Acquire an exclusive kernel lock (flock(2)) on fd 9. The kernel drops it
# when the holder dies, however it dies, so there is no stale lock to reclaim
# and no window where a lock exists without an owner. flock(1) where present
# (Linux), else perl's flock (macOS, Git for Windows).
exec 9>"$lock_file"
if command -v flock >/dev/null 2>&1; then
	flock 9
else
	perl -e 'use Fcntl qw(:flock); open(my $f, ">&=", 9) or die "fd 9: $!"; flock($f, LOCK_EX) or die "flock: $!"'
fi

owned=0
cleanup() {
	if [ "$owned" = 1 ]; then "$repo_root/scripts/fmt-stub-codegen.sh" --cleanup || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

if [ ! -f "$state_file" ]; then
	owned=1
	"$repo_root/scripts/fmt-stub-codegen.sh"
fi
export NANO_FMT_STUBS_OWNER=$$
"$@" 9>&-
