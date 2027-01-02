#!/usr/bin/env bash
# Runs a command with the parse-only codegen stubs from fmt-stub-codegen.sh in
# place, removing exactly the stubs it created afterwards (even on failure or
# interrupt), so `make fmt` / `make fmt-check` work in a fresh clone and leave
# the tree clean. Real generated files are never touched (#2222).
#
# While a generated crate is a stub, cargo resolves without that crate's real
# dependencies and may drop them from server/Cargo.lock. So the lock file is put
# back exactly as it was before the command, uncommitted edits included (#5289).
# With real generated crates a lock change is legitimate and is kept.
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
lock="$repo_root/server/Cargo.lock"
lock_backup=$(git_dir fmt-stubs.Cargo.lock.backup)
lock_state=unguarded # unguarded | present | absent (before the command)

# shellcheck disable=SC2317,SC2329 # invoked by the EXIT trap
restore_lock() {
	case "$lock_state" in
	present)
		if ! cmp -s "$lock_backup" "$lock" && ! cp "$lock_backup" "$lock"; then
			echo "with-fmt-stubs: could not restore server/Cargo.lock; its original content is in $lock_backup" >&2
			return 1
		fi
		rm -f "$lock_backup"
		;;
	absent) rm -f "$lock" ;;
	esac
}
# shellcheck disable=SC2317,SC2329 # invoked by the EXIT trap
cleanup() {
	local status=$?
	trap '' INT TERM HUP # a second signal must not cut the cleanup short
	restore_lock || status=1
	if [ "$owned" = 1 ]; then "$repo_root/scripts/fmt-stub-codegen.sh" --cleanup || true; fi
	exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
trap 'exit 129' HUP

if [ ! -f "$state_file" ]; then
	owned=1
	"$repo_root/scripts/fmt-stub-codegen.sh"
fi

# A stub crate has an empty src/lib.rs; a real one never does. Looking at the
# crate itself also covers stubs that this wrapper did not create.
is_stub_crate() { [ -f "$repo_root/$1/src/lib.rs" ] && [ ! -s "$repo_root/$1/src/lib.rs" ]; }
if is_stub_crate generated || is_stub_crate generated-console; then
	if [ -f "$lock" ]; then
		cp "$lock" "$lock_backup"
		lock_state=present
	else
		lock_state=absent
	fi
fi

export NANO_FMT_STUBS_OWNER=$$
"$@" 9>&-
