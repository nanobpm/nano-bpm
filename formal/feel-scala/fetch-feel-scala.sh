#!/usr/bin/env bash
# Resolves the feel-scala engine jar Zeebe embeds at the pinned Zeebe commit and
# prints its local path. The version is DERIVED, never duplicated: it is read
# from `<version.feel-scala>` in the pinned camunda/camunda `parent/pom.xml`
# (repository + sha from formal/parity/zeebe-pin.json, the single Zeebe pin).
# The `-complete` (self-contained) jar is downloaded from Maven Central into a
# cache dir and verified against Central's published SHA-1. Idempotent; a cached
# jar is re-verified, not re-downloaded.
#
# Usage: formal/feel-scala/fetch-feel-scala.sh   (prints the jar path on stdout)
#   FEEL_SCALA_CACHE overrides the cache dir (default ~/.cache/nanobpm-feel-scala).
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
pin="$here/../parity/zeebe-pin.json"
cache="${FEEL_SCALA_CACHE:-$HOME/.cache/nanobpm-feel-scala}"

read -r repo sha < <(node -e '
  const p = JSON.parse(require("fs").readFileSync(process.argv[1], "utf8"));
  const m = /^https:\/\/github\.com\/([^/]+\/[^/]+?)(\.git)?$/.exec(p.repository);
  if (!m || !/^[0-9a-f]{40}$/.test(p.sha)) { console.error("bad zeebe pin"); process.exit(1); }
  console.log(m[1], p.sha);' "$pin")

# One download helper: on failure (e.g. a Maven Central 429 that outlasted the
# retries) stop with ONE explicit error, never fall through to follow-on
# errors such as `cut: …sha1: No such file or directory` (#3087).
fetch() { # fetch <url> <dest>
  if ! curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 "$1" -o "$2.tmp"; then
    rm -f "$2.tmp"
    echo "FAIL: download failed: $1 (upstream error or rate limit after retries; re-run once the cache is warm or upstream recovers)" >&2
    exit 1
  fi
  mv "$2.tmp" "$2"
}

mkdir -p "$cache"
pom="$cache/parent-pom-$sha.xml"
if [ ! -s "$pom" ]; then
  fetch "https://raw.githubusercontent.com/$repo/$sha/parent/pom.xml" "$pom"
fi
version="$(sed -n 's|.*<version.feel-scala>\(.*\)</version.feel-scala>.*|\1|p' "$pom")"
if ! [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "FAIL: could not derive version.feel-scala from $repo@$sha parent/pom.xml (got '$version')" >&2
  exit 1
fi

# Maven Central's repo1 CDN intermittently 404s from GitHub runners (#3147 CI):
# try each mirror of the same artifact in turn; the SHA-1 check below pins content.
path="org/camunda/feel/feel-engine/$version/feel-engine-$version-complete.jar"
mirrors=(https://repo1.maven.org/maven2 https://maven-central.storage-download.googleapis.com/maven2)
jar="$cache/feel-engine-$version-complete.jar"
fetch_mirrored() { # fetch_mirrored <suffix> <dest>
  local m
  for m in "${mirrors[@]}"; do
    if curl -fsSL --retry 3 --retry-all-errors --retry-delay 5 "$m/$path$1" -o "$2.tmp"; then
      mv "$2.tmp" "$2"
      return 0
    fi
  done
  rm -f "$2.tmp"
  echo "FAIL: could not download $path$1 from any mirror" >&2
  exit 1
}
[ -s "$jar.sha1" ] || fetch_mirrored .sha1 "$jar.sha1"
[ -s "$jar" ] || fetch_mirrored "" "$jar"
want="$(cut -c1-40 "$jar.sha1")"
got="$( (command -v sha1sum >/dev/null && sha1sum "$jar" || shasum -a 1 "$jar") | cut -c1-40)"
if [ "$want" != "$got" ]; then
  rm -f "$jar"
  echo "FAIL: feel-engine-$version-complete.jar SHA-1 mismatch (want $want, got $got)" >&2
  exit 1
fi
echo "feel-scala $version (from $repo@$sha)" >&2
echo "$jar"
