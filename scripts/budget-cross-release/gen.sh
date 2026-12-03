#!/usr/bin/env bash
# Regenerates the #2370 cross-release fixture from a PREVIOUS release's
# engine-core: scripts/budget-cross-release/gen.sh <git-rev> > <fixture>
#
# The only change made to the extracted previous-release source is exposing its
# existing test knob `set_activation_budget_for_test` (cfg(test), pub(crate))
# so the generator can lower the budget; the knob only sets a field, so the
# previous release's apply semantics are untouched.
set -euo pipefail
rev="${1:?usage: gen.sh <git-rev>}"
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$here" rev-parse --show-toplevel)"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
git -C "$repo" archive "$rev" engine-core | tar -x -C "$scratch"
perl -0pi -e 's/#\[cfg\(test\)\]\s*pub\(crate\) fn set_activation_budget_for_test/pub fn set_activation_budget_for_test/' \
  "$scratch/engine-core/src/engine/setup.rs"
grep -q 'pub fn set_activation_budget_for_test' "$scratch/engine-core/src/engine/setup.rs"
mkdir -p "$scratch/gen/src"
cp "$here/main.rs" "$scratch/gen/src/main.rs"
cat > "$scratch/gen/Cargo.toml" <<TOML
[package]
name = "budget-cross-release-gen"
version = "0.0.0"
edition = "2021"
publish = false
[workspace]
[dependencies]
nanobpmn-engine-core = { path = "../engine-core", features = ["serde"] }
serde_json = "1"
TOML
cargo run -q --manifest-path "$scratch/gen/Cargo.toml" --target-dir "${CARGO_TARGET_DIR:-$scratch/target}"
