#!/usr/bin/env bash
# Guard (#2287): third_party/openraft-0.9.24 (wired in by server/Cargo.toml's
# [patch.crates-io]) must equal the PUBLISHED openraft 0.9.24 crate plus exactly
# the committed patch third_party/openraft-0.9.24.patch — nothing else. The
# vendored tree is not our code and no reviewer re-reads it, so an unrecorded
# edit (or a silently swapped tree) would otherwise ship unnoticed.
#
#   scripts/check-vendored-openraft.sh           # verify (CI)
#   scripts/check-vendored-openraft.sh --update  # regenerate the patch after an
#                                                # intentional vendored edit
#
# The crate archive is pinned by sha256, so the baseline itself cannot drift.
set -euo pipefail

NAME=openraft
VERSION=0.9.24
SHA256=80d35e2f60cdf9bcfc39a020966091017c6dc2a4b43b355a22ca3e76106f4a0a
# Packaging metadata cargo adds to the published archive; absent from a vendored tree.
EXCLUDES=(.cargo_vcs_info.json Cargo.toml.orig)

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
vendored="third_party/${NAME}-${VERSION}"
patch_file="third_party/${NAME}-${VERSION}.patch"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

curl --fail --silent --show-error --location --retry 5 --retry-all-errors \
	-o "$work/crate.tar.gz" "https://static.crates.io/crates/${NAME}/${NAME}-${VERSION}.crate"
echo "${SHA256}  $work/crate.tar.gz" | sha256sum --check --quiet -
mkdir -p "$work/a/third_party" "$work/b/third_party"
tar xzf "$work/crate.tar.gz" -C "$work"
for f in "${EXCLUDES[@]}"; do rm -f "$work/${NAME}-${VERSION}/$f"; done
mv "$work/${NAME}-${VERSION}" "$work/a/${vendored}"
cp -R "$vendored" "$work/b/third_party/"

if [[ "${1:-}" == "--update" ]]; then
	# diff exits 1 when the trees differ; that is the expected case here.
	(cd "$work/a" && diff -ruN "$vendored" "../b/$vendored" | sed -e 's#\.\./b/##g' -e 's#^\(---\|+++\) \([^	]*\)	.*#\1 \2#') >"$patch_file" || true
	echo "wrote $patch_file"
	exit 0
fi

# Verify: upstream + committed patch must reproduce the vendored tree exactly.
(cd "$work/a" && patch --quiet --forward --strip=0 <"$repo_root/$patch_file")
if ! diff -r "$work/a/$vendored" "$vendored"; then
	echo "::error::$vendored differs from ${NAME} ${VERSION} (crates.io) + $patch_file." >&2
	echo "If the vendored edit is intentional, run scripts/check-vendored-openraft.sh --update and commit the patch." >&2
	exit 1
fi
echo "$vendored == ${NAME} ${VERSION} (sha256 ${SHA256:0:12}…) + $patch_file"
