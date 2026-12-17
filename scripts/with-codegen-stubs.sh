#!/usr/bin/env bash
# Runs a command (typically `cargo check` / `cargo test` / `cargo clippy` on a
# server/ member crate) in a fresh clone without `make generate` (#3390):
#
#   scripts/with-codegen-stubs.sh cargo check -p nano-server-net
#
# It reuses the parse-only codegen stubs of scripts/with-fmt-stubs.sh (created
# only where missing, removed afterwards, real files never touched), and also:
#
#   - creates a placeholder console/dist/index.html when console/dist is
#     missing, so crates embedding the console (rust_embed) compile; it is
#     removed afterwards. The binary built this way serves a placeholder page.
#   - restores server/Cargo.lock if the command changed it (the stub crates
#     resolve differently from the real generated ones).
#   - refuses up front, naming `make generate`, when a `-p/--package` target
#     depends on a generated crate: the stubs are empty, so such crates cannot
#     type-check against them. That crate list is derived from `cargo metadata`,
#     never hard-coded; print it with `--list-generated-dependents`.
#
# The command's exit status is kept. `make generate` (Java + uv) remains the
# normal full setup; this wrapper is the fast path for crates that don't need it.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
GENERATED_PKGS='["nanobpm-gateway-rest","nanobpm-console-api"]'

# Packages (server workspace members) that depend, directly or transitively,
# on a generated crate. Needs the stubs in place (cargo metadata resolves
# every path dependency).
generated_dependents() {
	(cd "$repo_root/server" && cargo metadata --format-version 1) |
		node -e '
const m = JSON.parse(require("fs").readFileSync(0, "utf8"));
const gen = new Set(JSON.parse(process.argv[1]));
const name = new Map(m.packages.map((p) => [p.id, p.name]));
const deps = new Map(m.resolve.nodes.map((n) => [n.id, n.deps.map((d) => d.pkg)]));
const memo = new Map();
const needs = (id) => {
  if (memo.has(id)) return memo.get(id);
  memo.set(id, false);
  const r = (deps.get(id) || []).some((d) => gen.has(name.get(d)) || needs(d));
  memo.set(id, r);
  return r;
};
for (const id of m.workspace_members) if (needs(id)) console.log(name.get(id));
' "$GENERATED_PKGS"
}

if [ -n "${NANO_CODEGEN_STUBS_INNER:-}" ]; then
	if [ "${1:-}" = "--list-generated-dependents" ]; then
		generated_dependents
		exit 0
	fi
	# Refuse targets that need the real generated crates.
	gen_dir_real=1
	grep -qx generated "$NANO_CODEGEN_STATE" 2>/dev/null && gen_dir_real=0
	grep -qx generated-console "$NANO_CODEGEN_STATE" 2>/dev/null && gen_dir_real=0
	if [ "$gen_dir_real" = 0 ]; then
		targets=()
		prev=
		for a in "$@"; do
			case "$prev" in -p | --package) targets+=("$a") ;; esac
			case "$a" in --package=*) targets+=("${a#--package=}") ;; esac
			prev=$a
		done
		if [ "${#targets[@]}" -gt 0 ]; then
			dependents=$(generated_dependents)
			for t in "${targets[@]}"; do
				if printf '%s\n' "$dependents" | grep -qx "$t"; then
					{
						echo "with-codegen-stubs: package '$t' depends on generated code; run 'make generate' first (needs Java and uv)."
						echo "Packages that need 'make generate':"
						printf '%s\n' "$dependents" | sed 's/^/  /'
					} >&2
					exit 2
				fi
			done
		fi
	fi
	exec "$@"
fi

lock="$repo_root/server/Cargo.lock"
lock_backup=$(mktemp)
lock_existed=0
if [ -f "$lock" ]; then
	cp "$lock" "$lock_backup"
	lock_existed=1
fi
dist="$repo_root/console/dist"
dist_created=0
cleanup() {
	if [ "$lock_existed" = 1 ]; then
		cmp -s "$lock_backup" "$lock" || cp "$lock_backup" "$lock"
	else
		rm -f "$lock"
	fi
	rm -f "$lock_backup"
	if [ "$dist_created" = 1 ]; then rm -rf "$dist"; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

if [ ! -e "$dist" ]; then
	mkdir -p "$dist"
	printf '<!doctype html><title>console placeholder</title><p>console/dist placeholder from scripts/with-codegen-stubs.sh; build the console (cd console &amp;&amp; npm run build) for the real UI.</p>\n' >"$dist/index.html"
	dist_created=1
fi

state=$(cd "$repo_root" && git rev-parse --path-format=absolute --git-path fmt-stubs.created)
set +e
NANO_CODEGEN_STUBS_INNER=1 NANO_CODEGEN_STATE="$state" \
	"$repo_root/scripts/with-fmt-stubs.sh" "$repo_root/scripts/with-codegen-stubs.sh" "$@"
status=$?
set -e
exit "$status"
