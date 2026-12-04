#!/usr/bin/env bash
# Guard (#2418): every committed Cargo.lock must be in sync with its workspace
# manifests. There is no workspace root (ADR 0064), so each lockfile is checked
# on its own; the list is DERIVED from `git ls-files`, never hand-maintained, so
# a new workspace is covered the moment its lockfile is committed.
#
# A manifest change merged without regenerating a lockfile turns every later
# `--locked` build red (cargo deny (engine-wasm) on main, #2418). `cargo metadata
# --locked` fails exactly when cargo would have to rewrite the lockfile.
#
# engine-wasm and server have path deps on the gitignored codegen crates, so run
# `make generate` first: parse-only stubs would prune dependencies from the
# resolved graph and report a false mismatch.
#
#   scripts/check-cargo-lockfiles.sh [REPO_ROOT]
set -euo pipefail

root=${1:-$(git rev-parse --show-toplevel)}
cd "$root"

failed=()
checked=0
while IFS= read -r lock; do
	dir=$(dirname "$lock")
	[ -f "$dir/Cargo.toml" ] || continue
	checked=$((checked + 1))
	if ! out=$(cargo metadata --locked --format-version 1 --manifest-path "$dir/Cargo.toml" 2>&1 >/dev/null); then
		printf '::error file=%s::%s is stale; regenerate it (cargo update --workspace --manifest-path %s/Cargo.toml)\n%s\n' \
			"$lock" "$lock" "$dir" "$out" >&2
		failed+=("$lock")
	fi
done < <(git ls-files -- 'Cargo.lock' '*/Cargo.lock')

if [ "$checked" -eq 0 ]; then
	echo "check-cargo-lockfiles: no committed Cargo.lock found under $root" >&2
	exit 1
fi
if [ "${#failed[@]}" -gt 0 ]; then
	echo "check-cargo-lockfiles: ${#failed[@]} stale lockfile(s): ${failed[*]}" >&2
	exit 1
fi
echo "check-cargo-lockfiles: $checked lockfile(s) in sync"
