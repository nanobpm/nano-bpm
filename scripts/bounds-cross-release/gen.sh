#!/usr/bin/env bash
# Regenerates the #2390 cross-release fixture from a PREVIOUS release's
# engine-core: scripts/bounds-cross-release/gen.sh <git-rev> > <fixture>
#
# The previous-release source is extracted unchanged; the generator only
# applies commands through its public API.
set -euo pipefail
rev="${1:?usage: gen.sh <git-rev>}"
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$here" rev-parse --show-toplevel)"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
git -C "$repo" archive "$rev" engine-core | tar -x -C "$scratch"
mkdir -p "$scratch/gen/src"
cp "$here/main.rs" "$scratch/gen/src/main.rs"
cat > "$scratch/gen/Cargo.toml" <<TOML
[package]
name = "bounds-cross-release-gen"
version = "0.0.0"
edition = "2021"
publish = false
[workspace]
[dependencies]
nanobpmn-engine-core = { path = "../engine-core", features = ["serde"] }
serde_json = "1"
TOML
cargo run -q --manifest-path "$scratch/gen/Cargo.toml" --target-dir "${CARGO_TARGET_DIR:-$scratch/target}"
