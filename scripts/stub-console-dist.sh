#!/usr/bin/env bash
# Create placeholder console bundles so server builds compile in a fresh clone
# (#3889). The `console` feature rust-embeds console/dist and `console-observe`
# embeds console/dist-observe; both are gitignored, CI-built outputs. Without
# them `cargo build` / `cargo clippy --all-features` fail with
# "no associated function `get` found for struct `Assets`".
#
# Mirrors CI's "Stub console assets" step. Never clobbers a real bundle.
# Usage: scripts/stub-console-dist.sh [repo-root]   (default: this checkout)
set -euo pipefail
root="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
for d in console/dist console/dist-observe; do
    if [ ! -f "$root/$d/index.html" ]; then
        mkdir -p "$root/$d"
        printf '<!doctype html>\n' > "$root/$d/index.html"
        echo "  stubbed $d (build the real console with: cd console && npm install && npm run build)"
    fi
done
