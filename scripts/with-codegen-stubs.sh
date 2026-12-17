#!/usr/bin/env bash
# Runs a command (typically `cargo check` / `cargo test` / `cargo clippy` on a
# server/ member crate) in a fresh clone without `make generate` (#3390):
#
#   scripts/with-codegen-stubs.sh cargo check -p nano-server-net
#
# It reuses the parse-only codegen stubs of scripts/with-fmt-stubs.sh (created
# only where missing, removed afterwards, real files never touched), and also:
#
#   - creates a placeholder index.html in console/dist and console/dist-observe
#     when missing, so crates embedding the console (rust_embed) compile; it is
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
GENERATED_PKGS=${NANO_CODEGEN_GENERATED_PKGS:-'["nanobpm-gateway-rest","nanobpm-console-api"]'}

# Packages (server workspace members) that depend, directly or transitively,
# on a generated crate. Needs the stubs in place (cargo metadata resolves
# every path dependency). Takes the generated package list (JSON array) as
# its argument so callers pass the subset explicitly. Any further arguments
# are cargo feature flags forwarded to `cargo metadata`, so the resolve sees
# the same optional dependencies (e.g. the `console` feature's
# nanobpm-console-api) as the wrapped command (#3446).
generated_dependents() {
	local pkgs=$1
	shift
	(cd "$repo_root/server" && cargo metadata --format-version 1 "$@") |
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
' "$pkgs"
}

usage() {
	echo "usage: $0 <command> [args...]   (e.g. $0 cargo check --manifest-path server/Cargo.toml -p nano-tls)" >&2
	echo "       $0 --list-generated-dependents" >&2
	exit 2
}

if [ -z "${NANO_CODEGEN_STUBS_INNER:-}" ]; then
	# Outer phase: hand over to with-fmt-stubs.sh, which takes the shared,
	# reentrant stub lock and creates the codegen stubs. Everything else
	# (lockfile backup, console placeholders, cleanup) runs in the inner phase
	# below, i.e. while that lock is held, so overlapping invocations never
	# restore each other's lockfile or remove each other's placeholders.
	[ "$#" -gt 0 ] || usage
	state=$(cd "$repo_root" && git rev-parse --path-format=absolute --git-path fmt-stubs.created)
	NANO_CODEGEN_STUBS_INNER=1 NANO_CODEGEN_STATE="$state" \
		exec "$repo_root/scripts/with-fmt-stubs.sh" "$repo_root/scripts/with-codegen-stubs.sh" "$@"
fi

# Inner phase (under the stub lock). Never `exec "$@"` with no arguments:
# bash's exec then returns and would fall through.
[ "$#" -gt 0 ] || usage
# Back up server/Cargo.lock first: the dependency check below runs `cargo
# metadata`, which can rewrite it against the stubs.
lock="$repo_root/server/Cargo.lock"
lock_backup=$(mktemp)
lock_existed=0
if [ -f "$lock" ]; then
	cp "$lock" "$lock_backup"
	lock_existed=1
fi
# Both console asset profiles: `console` embeds console/dist and
# `console-observe` embeds console/dist-observe.
dists_created=()
# shellcheck disable=SC2317,SC2329 # invoked by the EXIT trap
cleanup() {
	if [ "$lock_existed" = 1 ]; then
		cmp -s "$lock_backup" "$lock" || cp "$lock_backup" "$lock"
	else
		rm -f "$lock"
	fi
	rm -f "$lock_backup"
	for d in ${dists_created[@]+"${dists_created[@]}"}; do rm -rf "$d"; done
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Listing runs `cargo metadata` too, so it goes through the lockfile backup
# and cleanup above.
if [ "$1" = "--list-generated-dependents" ]; then
	generated_dependents "$GENERATED_PKGS"
	exit 0
fi

# Refuse targets that depend on a generated crate that is only a stub right
# now. Only the stubbed crates count: with real `generated/` but no
# `generated-console/`, REST-only consumers still compile.
stubbed='[]'
if [ -f "$NANO_CODEGEN_STATE" ]; then
	stubbed=$(node -e '
const fs = require("fs");
const dirs = fs.readFileSync(process.argv[1], "utf8").split("\n").map((l) => l.trim().replace(/\/+$/, "").split("/").pop());
const pkgs = { "generated": "nanobpm-gateway-rest", "generated-console": "nanobpm-console-api" };
console.log(JSON.stringify(Object.keys(pkgs).filter((d) => dirs.includes(d)).map((d) => pkgs[d])));
' "$NANO_CODEGEN_STATE")
fi
if [ "$stubbed" != '[]' ]; then
	# Package selectors in every cargo spelling (-p NAME, -pNAME, -p=NAME, --package
	# NAME, --package=NAME, each optionally NAME@VERSION), and the feature
	# flags, which change the resolve and so must reach `cargo metadata`.
	targets=()
	features=()
	prev=
	for a in "$@"; do
		case "$prev" in
		-p | --package) targets+=("$a") ;;
		-F | --features) features+=(--features "$a") ;;
		esac
		case "$a" in
		--package=*) targets+=("${a#--package=}") ;;
		-p=*) targets+=("${a#-p=}") ;;
		-p?*) targets+=("${a#-p}") ;;
		--features=*) features+=(--features "${a#--features=}") ;;
		-F=*) features+=(--features "${a#-F=}") ;;
		-F?*) features+=(--features "${a#-F}") ;;
		--all-features | --no-default-features) features+=("$a") ;;
		esac
		[ "$a" = -- ] && break
		prev=$a
	done
	if [ "${#targets[@]}" -gt 0 ]; then
		dependents=$(generated_dependents "$stubbed" ${features[@]+"${features[@]}"})
		for t in "${targets[@]}"; do
			t=${t%%@*}
			if grep -qx -- "$t" <<<"$dependents"; then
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

for name in dist dist-observe; do
	d="$repo_root/console/$name"
	if [ ! -e "$d" ]; then
		mkdir -p "$d"
		dists_created+=("$d")
		printf '<!doctype html><title>console placeholder</title><p>console/%s placeholder from scripts/with-codegen-stubs.sh; build the console for the real UI.</p>\n' "$name" >"$d/index.html"
	fi
done

set +e
"$@"
status=$?
set -e
exit "$status"
