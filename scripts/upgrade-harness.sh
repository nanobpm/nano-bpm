#!/usr/bin/env bash
# Mixed-binary upgrade harness for capability latches (#2052).
#
# Capability latches (`message-correlation-ack-v1` #1949, and later ack-v2 /
# event-gateway-runtime) are unit-tested by SIMULATING capability sets with the
# current binary. This harness runs a REAL 3-node Raft cluster that mixes the
# previous released server binary with the current build and checks, per latch:
#   1. before the latch: no latch is recorded while an old member is present,
#      and every replica applies every entry (replica states are identical);
#   2. rolling upgrade: the latch is recorded exactly once per partition, only
#      after every member runs the new binary;
#   3. recovery: a member restarted from snapshot + journal on both sides of the
#      latch converges to its peers' state;
#   4. rollback refusal: an old binary started on post-latch data refuses to
#      serve it (latches are one-way — rollback means restoring a pre-latch
#      backup, see USERGUIDE.md "Rolling upgrades and capability latches").
#
# The scenarios live in `server/tests/upgrade_e2e.rs` (ignored unless
# NANO_UPGRADE_OLD_BIN is set); this script only provides the binaries.
#
# Usage:
#   scripts/upgrade-harness.sh old-ref FEATURE        # newest v* tag lacking FEATURE
#                                                     # (or base commit, see below)
#                                                     # (empty: none can roll to HEAD)
#   scripts/upgrade-harness.sh build-old OUTDIR [REF] # build REF's server into OUTDIR/bin
#   scripts/upgrade-harness.sh run OUTDIR [REF]       # build-old + run the scenarios
#   scripts/upgrade-harness.sh tls-ref                # newest rolling-upgradable v* tag
#   scripts/upgrade-harness.sh tls-run OUTDIR [REF]   # build-old + /cluster TLS interop
#                                                     # (server/tests/cluster_tls_interop_e2e.rs, #2742)
#   scripts/upgrade-harness.sh downgrade-ref [VARIANT] # newest v* tag whose Event lacks VARIANT
#   scripts/upgrade-harness.sh adoption-ref           # newest v* tag without staged bases (#4563)
#   scripts/upgrade-harness.sh adhoc-ref              # newest v* tag without the ad-hoc fences (#4730, #4814, #4717, #4862)
#   scripts/upgrade-harness.sh downgrade-run OUTDIR [REF [ADOPTION_REF [ADHOC_REF]]]
#                                                     # build them + downgrade refusal
#                                                     # (server/tests/downgrade_refusal_e2e.rs,
#                                                     # #4005, #4563, #4730, #4814, #4717)
#   scripts/upgrade-harness.sh go-live-ref            # newest v* tag whose `standby go-live` HEAD can use
#                                                     # (until one exists: the commit that added it)
#   scripts/upgrade-harness.sh go-live-run OUTDIR [REF] # go-live from REF to HEAD
#                                                     # (server/tests/standby_go_live/cross_release.rs, #4568);
#                                                     # a release tag runs its published binary (#5033),
#                                                     # a commit is built from source
#   scripts/upgrade-harness.sh standby-ref            # newest v* tag, if it can be a standby's source
#                                                     # (empty: it has no standby source side yet)
#   scripts/upgrade-harness.sh standby-run OUTDIR     # build it + upgrade through a standby
#                                                     # (server/tests/standby_go_live/move_node.rs, #4335)
#   scripts/upgrade-harness.sh history-split-ref      # newest v* tag whose history files lack the rowid mark
#   scripts/upgrade-harness.sh history-split-run OUTDIR [REF]
#                                                     # its history files under HEAD and back
#                                                     # (server/tests/history_split/cross_release.rs, #5141);
#                                                     # a release tag runs its published binary, as above
#
# REF is a release tag or a commit. With NANO_UPGRADE_ALLOW_UNRELEASED=1,
# `old-ref` falls back to the newest base-branch commit in HEAD lacking
# FEATURE when no release tag can roll onto HEAD (#2404): a latch introduced in
# the same release cycle as an upgrade boundary still gets a real
# previous-build <-> HEAD rolling upgrade (the build just before the latch
# landed), instead of being skipped until the next release.
#
# OUTDIR/bin/<commit>/nanobpm-gateway-rest-server is reused when present, so CI
# caches OUTDIR/bin keyed by REF's commit (a tag or `HEAD~1` can move).
#
# The old tag must also be rolling-upgradable to HEAD: if it and HEAD's
# workspace version straddle a boundary in the determinism ledger
# (engine-core/examples/determinism/upgrade-boundaries.json, the source the
# falcon cluster-join gate is derived from), the join gate refuses the mix. Then
# `old-ref` prints nothing and `run` skips the scenarios with a notice (#2132).
set -euo pipefail
# Command substitutions ($(cmd_build_old ...)) run with errexit OFF unless this
# is set: without it a failed build could fall through and cache a stale binary.
# shellcheck source=scripts/lib-require-bash.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib-require-bash.sh"
shopt -s inherit_errexit

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_NAME=nanobpm-gateway-rest-server
# The latch under test. The old binary must predate it, otherwise the "before
# the latch" scenario is vacuous; `old-ref` derives the tag from git so it never
# needs a hand-maintained pin.
FEATURE="${NANO_UPGRADE_FEATURE:-message-correlation-ack-v1}"
FEATURES_SRC=server/crates/nano-falcon-protocol/src/cluster_join.rs
# Capabilities of a model shape are named here; the list above only refers to
# their constants.
MODEL_FEATURES_SRC=engine-core/src/model_capability.rs
# HEAD's release version (overridable for tests), checked against the ledger.
# Cargo.toml names the last release until the release PR bumps it, but the
# ledger records a breaking change's boundary under the next release as soon as
# it merges (#2224). The helper lifts HEAD to that boundary so an old release
# that cannot roll onto HEAD is skipped (quiesced all-nodes upgrade) instead of
# diverging mid-run.
if [ -n "${NANO_UPGRADE_NEW_VERSION:-}" ]; then
  NEW_VERSION="$NANO_UPGRADE_NEW_VERSION"
else
  CARGO_VERSION="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT/server/Cargo.toml" | head -n1)"
  if [ -z "$CARGO_VERSION" ]; then
    echo "::error::could not determine HEAD's release version from server/Cargo.toml" >&2
    exit 1
  fi
  NEW_VERSION="$(node "$ROOT/scripts/upgrade-boundary.mjs" head-version "$CARGO_VERSION")" || NEW_VERSION=""
fi

if [ -z "$NEW_VERSION" ]; then
  echo "::error::could not determine HEAD's release version from server/Cargo.toml" >&2
  exit 1
fi

# Fails closed: returns 0 iff the helper explicitly reports no boundary (its
# exit 11); on a crossing (exit 10) prints the boundary to stdout and returns
# 10; anything else (usage, ledger/version errors, a crash, or a helper exit 0
# from a CLI block that never ran) returns 1 (#2132).
check_straddle() {
  local rc=0 out
  out=$(node "$ROOT/scripts/upgrade-boundary.mjs" straddled "$1" "$NEW_VERSION") || rc=$?
  case "$rc" in
    10) echo "$out"; return 10 ;;
    11) return 0 ;;
    *) echo "::error::upgrade-boundary check failed (exit $rc) for $1 -> v$NEW_VERSION" >&2; return 1 ;;
  esac
}

# shellcheck source=scripts/lib-cargo-target-dir.sh
. "$ROOT/scripts/lib-cargo-target-dir.sh"

# Whether file PATH at REF contains TEXT. A ref whose (successfully listed)
# tree has no such path does not; a tree-listing or read error fails closed
# rather than counting as "absent". Never `git show | grep -q` here: under
# pipefail grep's early exit SIGPIPEs git show, so a MATCH read as "lacking"
# and the harness picked a build that already ships the latch as the old
# binary (#2691).
ref_file_contains() {
  local ref="$1" path="$2" text="$3" src listing
  if ! listing="$(git -C "$ROOT" ls-tree --name-only "$ref" -- "$path")"; then
    echo "::error::could not list $path at $ref" >&2
    exit 1
  fi
  [ -n "$listing" ] || return 1
  if ! src="$(git -C "$ROOT" show "$ref:$path")"; then
    echo "::error::could not read $path at $ref" >&2
    exit 1
  fi
  grep -qF "$text" <<<"$src"
}

# Whether REF's capability lists name FEATURE.
ref_has_feature() {
  ref_file_contains "$1" "$FEATURES_SRC" "\"$2\"" ||
    ref_file_contains "$1" "$MODEL_FEATURES_SRC" "\"$2\""
}

# Whether HEAD's history has REF. Only exit 1 of `merge-base` means that it
# has not; any other failure is an error, never a "no" that would pick another
# build and pass.
in_history() {
  local rc=0
  git -C "$ROOT" merge-base --is-ancestor "$1" HEAD || rc=$?
  case "$rc" in
    0) return 0 ;;
    1) return 1 ;;
    *) echo "::error::could not tell whether $1 is in HEAD's history (git exit $rc)" >&2; exit 1 ;;
  esac
}

# Prints the published release tags in HEAD's history, newest first. Published
# means origin has the tag: `fetch --tags` keeps tags that exist only in this
# clone, and one of those could make a command test HEAD against itself. Any
# failure is an error: from stale tags a command could report a skip, or test an
# older release, although a newer one that qualifies is published. The tags are
# listed before the fetch, so every listed tag is present after it. Capture the
# output (`tags=$(release_tags) || return 1`): a `for` over it hides a failure.
# To run offline, pass REF where the command takes one.
release_tags() {
  local listing ref
  if ! listing="$(git -C "$ROOT" ls-remote --tags --refs --sort=-v:refname origin 'refs/tags/v[0-9]*')" ||
    ! git -C "$ROOT" fetch --quiet --tags origin >&2; then
    echo "::error::could not refresh the release tags from origin; not choosing a release from stale tags" >&2
    return 1
  fi
  while read -r _ ref; do
    [ -n "$ref" ] || continue
    if in_history "$ref"; then echo "${ref#refs/tags/}"; fi
  done <<<"$listing"
}

cmd_old_ref() {
  local feature="$1" tag tags
  tags=$(release_tags) || return 1
  for tag in $tags; do
    if ! ref_has_feature "$tag" "$feature"; then
      # Older tags lie further below every boundary this one straddles, so the
      # newest feature-lacking tag is the only candidate.
      local boundary rc=0
      boundary=$(check_straddle "$tag") || rc=$?
      [ "$rc" -eq 0 ] || [ "$rc" -eq 10 ] || return 1
      if [ "$rc" -eq 10 ]; then
        echo "::notice::newest tag lacking '$feature' is $tag, but $tag -> v$NEW_VERSION crosses upgrade boundary v$boundary (upgrade-boundaries.json); no rolling-upgradable old release, skipping" >&2
        if [ "${NANO_UPGRADE_ALLOW_UNRELEASED:-}" = 1 ]; then
          unreleased_old_ref "$feature"
          return
        fi
        return 0
      fi
      echo "$tag"
      return 0
    fi
  done
  echo "::error::no release tag predates capability '$feature'" >&2
  return 1
}

# The release version REF ships as: a `vX.Y.Z` tag names it; any other ref
# (an unreleased commit) is lifted to its own ledger's highest boundary, as
# HEAD is (`head-version`).
ref_version() {
  local ref="$1" cargo ledger rc=0 out
  case "$ref" in
    v[0-9]*) echo "$ref"; return 0 ;;
  esac
  cargo="$(git -C "$ROOT" show "$ref:server/Cargo.toml" | sed -n 's/^version = "\(.*\)"$/\1/p' | head -n1)"
  if [ -z "$cargo" ]; then
    echo "::error::could not determine $ref's version from server/Cargo.toml" >&2
    return 1
  fi
  ledger="$(mktemp)"
  git -C "$ROOT" show "$ref:engine-core/examples/determinism/upgrade-boundaries.json" > "$ledger" || rc=$?
  [ "$rc" -eq 0 ] && { out=$(node "$ROOT/scripts/upgrade-boundary.mjs" head-version "$cargo" "$ledger") || rc=$?; }
  rm -f "$ledger"
  [ "$rc" -eq 0 ] && [ -n "$out" ] || { echo "::error::could not determine $ref's release version" >&2; return 1; }
  echo "$out"
}

# Opt-in fallback (NANO_UPGRADE_ALLOW_UNRELEASED=1): the newest commit on the
# base branch's first-parent line (NANO_UPGRADE_BASE_REF, default origin/main)
# that is an ancestor of HEAD and lacks FEATURE, if it can roll onto HEAD.
# Walking the BASE line, not HEAD's, matters on a PR branch: its own earlier
# commits may carry a half-built protocol under no feature name. Prints nothing
# when there is none.
unreleased_old_ref() {
  local feature="$1" commit commits version rc base="${NANO_UPGRADE_BASE_REF:-origin/main}"
  git -C "$ROOT" rev-parse --verify --quiet "$base^{commit}" >/dev/null || base=HEAD
  commits=$(git -C "$ROOT" rev-list --first-parent --max-count=2000 "$base") || return 1
  for commit in $commits; do
    in_history "$commit" || continue
    if ! ref_has_feature "$commit" "$feature"; then
      version=$(ref_version "$commit") || return 1
      rc=0
      check_straddle "$version" >/dev/null || rc=$?
      case "$rc" in
        0) echo "::notice::no release lacking '$feature' can roll to v$NEW_VERSION; using unreleased commit $commit (v$version) as the previous build" >&2
           echo "$commit" ;;
        10) echo "::notice::newest commit lacking '$feature' ($commit) cannot roll to v$NEW_VERSION either" >&2 ;;
        *) return 1 ;;
      esac
      return 0
    fi
  done
  return 0
}

# An explicitly passed tag (e.g. workflow_dispatch input) gets the same check
# as a derived one: a straddling tag errors out here, not at the join gate.
require_rollable() {
  local boundary version rc=0
  version=$(ref_version "$1") || exit 1
  boundary=$(check_straddle "$version") || rc=$?
  case "$rc" in
    0) ;;
    10) echo "::error::$1 -> v$NEW_VERSION crosses upgrade boundary v$boundary (upgrade-boundaries.json); the cluster-join gate would refuse it" >&2; exit 1 ;;
    *) exit 1 ;;
  esac
}

cmd_build_old() {
  local out="$1" tag="${2:-}"
  if [ -n "$tag" ]; then require_rollable "$tag"; else tag=$(cmd_old_ref "$FEATURE"); fi
  if [ -z "$tag" ]; then
    echo "::error::no rolling-upgradable old release for '$FEATURE'" >&2
    return 1
  fi
  build_ref "$out" "$tag"
}

# Builds REF's server into OUTDIR/bin/<its commit> (reused when present) and
# prints its path. REF is resolved once, so the check, the build and the cache
# all use the same commit. No rolling-upgrade check: callers that mix it into a
# cluster check first.
build_ref() {
  local out="$1" tag="$2" commit
  commit=$(older_commit "$tag")
  mkdir -p "$out"
  out=$(cd "$out" && pwd -P)
  case "$out" in
    *" "*) echo "::error::OUTDIR contains a space ($out); tikv-jemalloc-sys cannot build (#1716)" >&2; exit 1 ;;
  esac
  local dest="$out/bin/$commit/$BIN_NAME"
  if [ -x "$dest" ]; then
    echo "old binary ($tag, $commit) cached at $dest" >&2
    echo "$dest"
    return 0
  fi
  local src="$out/old-src"
  git -C "$ROOT" worktree remove --force "$src" 2>/dev/null || true
  rm -rf "$src"
  git -C "$ROOT" worktree add --detach "$src" "$commit" >&2
  # Isolated target dir: a shared absolute CARGO_TARGET_DIR would let the old
  # build overwrite HEAD's binary (same trap as determinism-ci.sh prev-release).
  local target="$out/old-target"
  mkdir -p "$target" "$src/console/dist"
  [ -f "$src/console/dist/index.html" ] || echo stub > "$src/console/dist/index.html"
  # The old release resolves its generator JAR under its own PROJECT_ROOT, so
  # seed it with HEAD's cached JARs (restored by CI); the old release selects
  # and checksum-verifies its pinned version, so a Maven outage cannot fail it.
  if compgen -G "$ROOT/build/tools/openapi-generator-cli-*.jar" >/dev/null; then
    mkdir -p "$src/build/tools"
    cp -n "$ROOT"/build/tools/openapi-generator-cli-*.jar "$src/build/tools/"
  fi
  (cd "$src" && make generate) >&2
  (export CARGO_TARGET_DIR="$target"; cd "$src/server" && cargo build --bin "$BIN_NAME") >&2
  local built; built=$(cd "$src/server" && CARGO_TARGET_DIR="$target" cargo_target_dir Cargo.toml cargo)
  mkdir -p "$(dirname "$dest")"
  cp "$built/debug/$BIN_NAME" "$dest"
  git -C "$ROOT" worktree remove --force "$src" >&2 || true
  echo "$dest"
}

cmd_run() {
  local out="$1" tag="${2:-}"
  if [ -n "$tag" ]; then require_rollable "$tag"; else tag=$(cmd_old_ref "$FEATURE"); fi
  if [ -z "$tag" ]; then
    echo "::notice::upgrade scenarios skipped: no release lacking '$FEATURE' can roll to v$NEW_VERSION" >&2
    return 0
  fi
  echo "old release for '$FEATURE': $tag" >&2
  local old; old=$(cmd_build_old "$out" "$tag")
  # The oversized scope teardown journals over half a gigabyte, too slow in a
  # debug build: that scenario alone runs an optimized HEAD binary.
  local opt=''
  if [ "$FEATURE" = scope-teardown-stages-v1 ]; then
    (cd "$ROOT/server" && cargo build --profile deploy-fast --bin "$BIN_NAME") >&2
    opt=$(cd "$ROOT/server" && cargo_target_dir Cargo.toml cargo)
    opt="$opt/deploy-fast/$BIN_NAME"
  fi
  # The one-CPU scenario is no upgrade: it needs a cpuset of one CPU and its own
  # optimized binary, and fails without them.
  (cd "$ROOT/server" && NANO_UPGRADE_OLD_BIN="$old" NANO_UPGRADE_OLD_TAG="$tag" \
    NANO_UPGRADE_NEW_OPT_BIN="$opt" NANO_UPGRADE_FEATURE="$FEATURE" \
    cargo test --test upgrade_e2e -- --include-ignored --test-threads=1 --nocapture \
    --skip every_partition_keeps_its_leader_through_an_oversized_create_on_one_cpu)
}

# The commit REF names now. A REF that does not resolve is an error.
commit_of() {
  git -C "$ROOT" rev-parse --verify "$1^{commit}"
}

# Whether REF names HEAD's own commit.
is_head() {
  local commit head
  commit=$(commit_of "$1") || exit 1
  head=$(commit_of HEAD) || exit 1
  [ "$commit" = "$head" ]
}

# The commit REF names. Every scenario gets its older binary through this, so
# this is where a REF that is HEAD itself (passed explicitly) is refused: it
# would pair the build with itself and pass without testing two builds.
older_commit() {
  local commit
  commit=$(commit_of "$1")
  if is_head "$commit"; then
    echo "::error::$1 is HEAD itself, so it is not an older build" >&2
    exit 1
  fi
  echo "$commit"
}

# Whether REF is exactly the name of a release tag. Another REF can start the
# same way (`v0.31.0^{commit}`, a branch `v0.31.0-fix`), so the shape of the name
# is not enough.
is_release_tag() {
  case "$1" in
    v[0-9]*) git -C "$ROOT" show-ref --verify --quiet "refs/tags/$1" ;;
    *) return 1 ;;
  esac
}

# Where publish-c8ctl-binaries.yml publishes the server binaries of release
# vX.Y.Z: the release `nanobpmn-vX.Y.Z` of this repository.
PUBLISHED_REPO=jwulf/c8ctl-plugin-nano
PUBLISHED_PREFIX=nanobpmn-
BUILD_MATRIX=.github/c8ctl-build-matrix.json

sha256_of() {
  local sum
  if command -v sha256sum >/dev/null; then sum=$(sha256sum "$1"); else sum=$(shasum -a 256 "$1"); fi
  echo "${sum%% *}"
}

# Downloads the published server binary of release TAG for this platform (#5033)
# to OUTDIR/published/TAG, checks it against the release's SHA256SUMS and prints
# its path. A binary from an earlier run is kept if it still matches. Anything
# missing or different is an error, never a reason to build from source.
published_binary() {
  local out="$1" tag="$2" matrix host asset url dir want got
  older_commit "$tag" >/dev/null
  # The release's own build matrix names the asset of each target.
  matrix=$(git -C "$ROOT" show "$tag:$BUILD_MATRIX")
  host=$(rustc -vV | sed -n 's/^host: //p')
  asset=$(node -e 'const [matrix, host] = process.argv.slice(1);
    console.log(JSON.parse(matrix).find((leg) => leg.target === host)?.asset ?? "")' "$matrix" "$host")
  if [ -z "$asset" ]; then
    echo "::error::release $tag publishes no server binary for $host; pass a commit as REF to build the source instead" >&2
    exit 1
  fi
  url="https://github.com/$PUBLISHED_REPO/releases/download/$PUBLISHED_PREFIX$tag"
  dir="$out/published/$tag"
  mkdir -p "$dir"
  dir=$(cd "$dir" && pwd -P)
  fetch_published "$url/SHA256SUMS" "$dir/SHA256SUMS"
  want=$(awk -v asset="$asset" '$2 == asset || $2 == "*" asset { print $1 }' "$dir/SHA256SUMS")
  if ! [[ "$want" =~ ^[0-9a-f]{64}$ ]]; then
    echo "::error::the SHA256SUMS of release $tag does not list $asset exactly once ($url/SHA256SUMS)" >&2
    exit 1
  fi
  got=''
  if [ -f "$dir/$asset" ]; then got=$(sha256_of "$dir/$asset"); fi
  if [ "$got" != "$want" ]; then
    fetch_published "$url/$asset" "$dir/$asset"
    got=$(sha256_of "$dir/$asset")
  fi
  if [ "$got" != "$want" ]; then
    rm -f "$dir/$asset"
    echo "::error::$asset of release $tag has SHA-256 $got, but its SHA256SUMS says $want; not running it, and not building from source instead" >&2
    exit 1
  fi
  chmod +x "$dir/$asset"
  echo "published binary of $tag: $url/$asset (SHA-256 $got, as in SHA256SUMS)" >&2
  echo "$dir/$asset"
}

# Downloads URL to FILE, which is left absent on a failure.
fetch_published() {
  rm -f "$2"
  if ! curl -fsSL --connect-timeout 30 --retry 5 --retry-all-errors --retry-delay 5 -o "$2.part" "$1"; then
    rm -f "$2.part"
    echo "::error::could not download $1; not building from source instead. A release that was just tagged may still be publishing its binaries (publish-c8ctl-binaries.yml)" >&2
    exit 1
  fi
  mv "$2.part" "$2"
}

# The previous release for the /cluster TLS interop scenarios (#2742): the
# newest v* release tag older than HEAD that can roll onto HEAD. Unlike a
# capability latch there is no feature to predate: the interop contract is
# "the release operators run today links with this build". Prints nothing
# (with a notice) when the newest release cannot roll onto HEAD.
cmd_tls_ref() {
  local tag tags boundary rc
  tags=$(release_tags) || return 1
  for tag in $tags; do
    is_head "$tag" && continue
    rc=0
    boundary=$(check_straddle "$tag") || rc=$?
    case "$rc" in
      0) echo "$tag" ;;
      10) echo "::notice::newest release $tag -> v$NEW_VERSION crosses upgrade boundary v$boundary (upgrade-boundaries.json); no rolling-upgradable release, skipping" >&2 ;;
      *) return 1 ;;
    esac
    return 0
  done
  echo "::error::no release tag older than HEAD in its history" >&2
  return 1
}

cmd_tls_run() {
  local out="$1" tag="${2:-}"
  if [ -n "$tag" ]; then require_rollable "$tag"; else tag=$(cmd_tls_ref); fi
  if [ -z "$tag" ]; then
    echo "::notice::cluster TLS interop skipped: no release can roll to v$NEW_VERSION" >&2
    return 0
  fi
  echo "old release for cluster TLS interop: $tag" >&2
  local old; old=$(cmd_build_old "$out" "$tag")
  (cd "$ROOT/server" && NANO_UPGRADE_OLD_BIN="$old" NANO_UPGRADE_OLD_TAG="$tag" \
    cargo test --test cluster_tls_interop_e2e -- --include-ignored --test-threads=1 --nocapture)
}

# The previous release for the downgrade-refusal scenario (#4005): the newest
# v* release tag in HEAD's history whose `Event` enum lacks VARIANT (default
# the enforcement-policy fence, #3958), so its decoder cannot read the record
# this build writes. A downgrade is a single node restarted on another binary,
# not a rolling mix, so the upgrade-boundary ledger does not apply.
# `downgrade-run` is pinned to the fence: the scenario writes exactly that
# record, so a lookup for any other variant would test a record never written.
DOWNGRADE_VARIANT=EnforcementPolicyFenced
# Prints `yes` when `pub enum Event` in REF's engine-core/src/event.rs
# declares exactly VARIANT, else `no`. Only declarations inside that enum count
# (a name in another enum, a comment or a match arm does not), and a source that
# cannot be read, or holds no `Event` enum, is an error, never proof of absence.
event_has_variant() {
  local ref="$1" variant="$2" src names
  if ! src=$(git -C "$ROOT" show "$ref:engine-core/src/event.rs" 2>/dev/null); then
    echo "::error::cannot read engine-core/src/event.rs at $ref" >&2
    return 1
  fi
  names=$(awk '
    /^pub enum Event \{/ { inside = 1; found = 1; next }
    inside && /^}/ { inside = 0; exit }
    inside && /^    [A-Z][A-Za-z0-9_]*([ ({,]|$)/ {
      name = $0; sub(/^    /, "", name); sub(/[ ({,].*/, "", name); print name
    }
    END { if (!found) exit 2 }
  ' <<<"$src") || { echo "::error::no 'pub enum Event' in engine-core/src/event.rs at $ref" >&2; return 1; }
  if grep -qxF "$variant" <<<"$names"; then echo yes; else echo no; fi
}
cmd_downgrade_ref() {
  local variant="${1:-$DOWNGRADE_VARIANT}" tag tags
  tags=$(release_tags) || return 1
  local has
  has=$(event_has_variant HEAD "$variant") || return 1
  if [ "$has" != yes ]; then
    echo "::error::HEAD's Event enum has no '$variant' variant" >&2
    return 1
  fi
  for tag in $tags; do
    has=$(event_has_variant "$tag" "$variant") || return 1
    if [ "$has" = no ]; then
      echo "$tag"
      return 0
    fi
  done
  echo "::error::no release in HEAD's history predates '$variant'" >&2
  return 1
}

# The previous release for the interrupted-adoption scenario (#4563): the newest
# v* release tag in HEAD's history whose storage does not know the staged base
# of a Raft snapshot adoption, so only the rebase floor can stop it.
STAGED_BASE_SRC=server/crates/nano-server-storage/src/seglog.rs
STAGED_BASE_MARK='const STAGED_BASE_PREFIX'
cmd_adoption_ref() { newest_release_without "$STAGED_BASE_SRC" "$STAGED_BASE_MARK"; }

# The previous release for the ad-hoc compensation (#4730), nested sub-process
# tool (#4814), event sub-process (#4717) and nested `end` listener (#4862)
# scenarios: the newest v* release tag in HEAD's history that does not know the
# compensation fence. `main` had the first two capabilities before it had that
# fence, and the others came after, so this release knows none of them.
ADHOC_FENCE_SRC=engine-core/src/model.rs
ADHOC_FENCE_MARK='Compensating('
cmd_adhoc_ref() { newest_release_without "$ADHOC_FENCE_SRC" "$ADHOC_FENCE_MARK"; }

# Prints the newest v* release tag in HEAD's history whose file SRC does not
# contain MARK. A file that cannot be read is an error, never proof of absence.
newest_release_without() {
  local source="$1" mark="$2" tag tags src
  tags=$(release_tags) || return 1
  # The mark must exist at HEAD, else its absence in a release proves nothing.
  src=$(git -C "$ROOT" show "HEAD:$source") || return 1
  if ! grep -qF "$mark" <<<"$src"; then
    echo "::error::no '$mark' in $source at HEAD" >&2
    return 1
  fi
  for tag in $tags; do
    if ! src=$(git -C "$ROOT" show "$tag:$source" 2>/dev/null); then
      echo "::error::cannot read $source at $tag" >&2
      return 1
    fi
    if ! grep -qF "$mark" <<<"$src"; then
      echo "$tag"
      return 0
    fi
  done
  echo "::error::no release in HEAD's history lacks '$mark' in $source" >&2
  return 1
}

cmd_downgrade_run() {
  local out="$1" tag="${2:-}" adoption_tag="${3:-}" adhoc_tag="${4:-}"
  [ -n "$tag" ] || tag=$(cmd_downgrade_ref "$DOWNGRADE_VARIANT")
  echo "previous release for downgrade refusal ($DOWNGRADE_VARIANT): $tag" >&2
  [ -n "$adoption_tag" ] || adoption_tag=$(cmd_adoption_ref)
  echo "previous release for the interrupted adoption: $adoption_tag" >&2
  [ -n "$adhoc_tag" ] || adhoc_tag=$(cmd_adhoc_ref)
  echo "previous release for the ad-hoc shapes: $adhoc_tag" >&2
  local old; old=$(build_ref "$out" "$tag")
  local adoption_old; adoption_old=$(build_ref "$out" "$adoption_tag")
  local adhoc_old; adhoc_old=$(build_ref "$out" "$adhoc_tag")
  (cd "$ROOT/server" && NANO_DOWNGRADE_OLD_BIN="$old" NANO_DOWNGRADE_OLD_TAG="$tag" \
    NANO_ADOPTION_OLD_BIN="$adoption_old" NANO_ADOPTION_OLD_TAG="$adoption_tag" \
    NANO_ADHOC_OLD_BIN="$adhoc_old" NANO_ADHOC_OLD_TAG="$adhoc_tag" \
    cargo test --test downgrade_refusal_e2e -- --include-ignored --test-threads=1 --nocapture)
}

# The older source for the cross-release go-live (#4568): the newest v* release
# tag older than HEAD whose `standby go-live` HEAD can take over from. Until a
# release has it, the commit that added it, the oldest such build, so the scenarios
# are never skipped and move to a real release by themselves. A standby applies
# events and never mixes into a cluster, so the upgrade-boundary ledger does
# not apply (ADR 0074 section 1).
#
# The marker is the file that came with the current handover messages (the
# history comparison, #4608, unreleased until then): HEAD cannot go live from
# an older build, which answers 404 to it. If the messages change again, these
# scenarios fail: keep a released build's messages readable, or name a newer
# file here if none was released.
GO_LIVE_SRC=server/src/standby/history_check.rs
# Prints `yes` when REF has that go-live, else `no`. A tree that cannot be listed is
# an error, never proof of absence.
ref_has_go_live() {
  local listing
  if ! listing=$(git -C "$ROOT" ls-tree --name-only "$1" -- "$GO_LIVE_SRC"); then
    echo "::error::could not list $GO_LIVE_SRC at $1" >&2
    return 1
  fi
  if [ -n "$listing" ]; then echo yes; else echo no; fi
}
cmd_go_live_ref() {
  local tag tags has shallow commits added
  # A shallow checkout hides releases, and makes its oldest commit look like
  # the one that added go-live.
  shallow=$(git -C "$ROOT" rev-parse --is-shallow-repository) || return 1
  if [ "$shallow" != false ]; then
    echo "::error::this checkout is shallow, so the older source cannot be derived; fetch the full history (git fetch --unshallow) or pass REF" >&2
    return 1
  fi
  has=$(ref_has_go_live HEAD) || return 1
  if [ "$has" != yes ]; then
    echo "::error::HEAD has no $GO_LIVE_SRC; update GO_LIVE_SRC if it moved" >&2
    return 1
  fi
  tags=$(release_tags) || return 1
  for tag in $tags; do
    # A tag on HEAD would pair the build with itself.
    is_head "$tag" && continue
    has=$(ref_has_go_live "$tag") || return 1
    if [ "$has" = yes ]; then
      echo "$tag"
      return 0
    fi
    # Version order is not history order: an older tag can still carry a
    # backport, so keep scanning.
  done
  commits=$(git -C "$ROOT" rev-list HEAD -- "$GO_LIVE_SRC") || return 1
  added=$(tail -n1 <<<"$commits")
  if is_head "$added"; then
    echo "::error::no build older than HEAD has \`standby go-live\`" >&2
    return 1
  fi
  echo "::notice::no release has a \`standby go-live\` that HEAD can take over from yet; using the unreleased commit that added it" >&2
  echo "$added"
}

# The ignored tests of the test target $1 whose function name starts with $2,
# whatever module holds them. None is an error: cargo passes a filter that
# matches nothing.
ignored_tests() {
  local listed
  listed=$(cargo test --test "$1" -- --ignored --list "$2") || return 1
  if ! sed -n 's/: test$//p' <<<"$listed" | grep -E "^(.*::)?$2[^:]*\$"; then
    echo "::error::$1 has no $2 tests" >&2
    return 1
  fi
}

# Runs the ignored `cross_release_` tests of the test target $1 with REF $3 as
# the older build, for which OUTDIR is $2. A release tag runs the binary that
# release published (#5033), any other REF a build of its source.
run_cross_release() {
  local target="$1" out="$2" tag="$3" old listed kind
  if is_release_tag "$tag"; then
    kind="the published binary of $tag"
    old=$(published_binary "$out" "$tag")
  else
    kind="a source build of $tag"
    old=$(build_ref "$out" "$tag")
  fi
  cd "$ROOT/server"
  listed=$(ignored_tests "$target" cross_release_)
  echo "these scenarios all run with $kind as the older source:" >&2
  sed 's/^/  /' <<<"$listed" >&2
  NANO_UPGRADE_OLD_BIN="$old" \
    cargo test --test "$target" -- --ignored --test-threads=1 --nocapture cross_release_
}

# The handover crash points are in every build, switched on by an environment
# variable, so a published binary and a source build both run every scenario.
cmd_go_live_run() {
  local out="$1" tag="${2:-}" has
  [ -n "$tag" ] || tag=$(cmd_go_live_ref)
  tag="${tag#refs/tags/}"
  has=$(ref_has_go_live "$tag")
  if [ "$has" != yes ]; then
    echo "::error::$tag has no \`standby go-live\` that HEAD can take over from, so it cannot be the source" >&2
    exit 1
  fi
  echo "older source for the cross-release go-live: $tag" >&2
  run_cross_release standby_go_live_e2e "$out" "$tag"
}

# The source of an upgrade through a standby (#4335): the newest v* release tag
# in HEAD's history, if its server has the standby source side. Derived from the
# tag's own code, not from HEAD's version, which is bumped before that release
# is tagged. Prints nothing (with a notice) while the newest release predates
# the source side; no release tag at all is an error, never a skip. A standby
# copies the journal instead of joining a cluster, so the upgrade-boundary
# ledger does not apply. A tag on HEAD is skipped: it is not an older build.
STANDBY_SRC=server/src/standby/handover.rs
STANDBY_MARK='"/standby/v1/handover/drain"'
cmd_standby_ref() {
  local tag tags
  tags=$(release_tags) || return 1
  if ! ref_file_contains HEAD "$STANDBY_SRC" "$STANDBY_MARK"; then
    echo "::error::HEAD's $STANDBY_SRC has no $STANDBY_MARK: update the standby source marker" >&2
    return 1
  fi
  for tag in $tags; do
    is_head "$tag" && continue
    if ref_file_contains "$tag" "$STANDBY_SRC" "$STANDBY_MARK"; then
      echo "$tag"
    else
      echo "::notice::the newest release $tag has no standby source side yet; the upgrade through a standby is skipped until one has" >&2
    fi
    return 0
  done
  echo "::error::no release tag older than HEAD in its history" >&2
  return 1
}

cmd_standby_run() {
  local out="$1" tag old test
  tag=$(cmd_standby_ref)
  [ -n "$tag" ] || return 0
  echo "source release for the upgrade through a standby: $tag" >&2
  old=$(build_ref "$out" "$tag")
  cd "$ROOT/server"
  test=$(ignored_tests standby_go_live_e2e a_loaded_node_upgrades_through_a_standby)
  NANOBPMN_PREVIOUS_RELEASE_BIN="$old" \
    cargo test --test standby_go_live_e2e "$test" -- --exact --ignored --nocapture
}

# The previous release for the split history files (#5141): the newest v*
# release tag in HEAD's history whose history files do not say that their
# message correlations kept their rowids. A single node is restarted on another
# binary, so the upgrade-boundary ledger does not apply.
HISTORY_SPLIT_SRC=read-model/src/store/history/sqlite.rs
HISTORY_SPLIT_MARK='const SEGMENT_WITH_ROWIDS'
cmd_history_split_ref() { newest_release_without "$HISTORY_SPLIT_SRC" "$HISTORY_SPLIT_MARK"; }

cmd_history_split_run() {
  local out="$1" tag="${2:-}"
  [ -n "$tag" ] || tag=$(cmd_history_split_ref)
  tag="${tag#refs/tags/}"
  echo "previous release for the split history files: $tag" >&2
  run_cross_release history_split_e2e "$out" "$tag"
}

case "${1:-}" in
  history-split-ref) cmd_history_split_ref ;;
  history-split-run) shift; cmd_history_split_run "$@" ;;
  go-live-ref) cmd_go_live_ref ;;
  go-live-run) shift; cmd_go_live_run "$@" ;;
  standby-ref) cmd_standby_ref ;;
  standby-run) shift; cmd_standby_run "$@" ;;
  downgrade-ref) shift; cmd_downgrade_ref "$@" ;;
  adoption-ref) cmd_adoption_ref ;;
  adhoc-ref) cmd_adhoc_ref ;;
  downgrade-run) shift; cmd_downgrade_run "$@" ;;
  tls-ref) cmd_tls_ref ;;
  tls-run) shift; cmd_tls_run "$@" ;;
  old-ref) shift; cmd_old_ref "${1:-$FEATURE}" ;;
  build-old) shift; cmd_build_old "$@" ;;
  run) shift; cmd_run "$@" ;;
  *) sed -n '2,67p' "$0"; exit 2 ;;
esac
