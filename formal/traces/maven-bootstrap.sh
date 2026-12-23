#!/usr/bin/env bash
# The Maven bootstrap closure of the pinned Zeebe checkout (#3749, #3758).
#
# Zeebe's `.mvn/extensions.xml` declares core extensions that Maven resolves at
# bootstrap, before any dependency cache helps. The warm zeebe-traces job keeps
# their whole resolution closure in a cache keyed independently of the pin. The
# closure is DERIVED here, by letting Maven resolve the extensions into an empty
# local repository, never hand-listed: a hand-written list of groups covered one
# extension of four and missed most of its transitive dependencies.
#
#   maven-bootstrap.sh seed    DIR   resolve the closure into the empty DIR (network)
#   maven-bootstrap.sh verify  DIR   resolve it again OFFLINE from DIR alone
#   maven-bootstrap.sh install DIR   copy DIR into ~/.m2/repository (no overwrite)
#
# seed and verify need the pinned checkout (capture.sh fetches it) and a JDK.
set -euo pipefail

mode="${1:-}"; dir="${2:-}"
if [ -z "$mode" ] || [ -z "$dir" ]; then
  echo "usage: maven-bootstrap.sh seed|verify|install DIR" >&2; exit 2
fi
here="$(cd "$(dirname "$0")" && pwd)"
sha="$(node -p 'require(process.argv[1]).sha' "$here/../parity/zeebe-pin.json")"
src="${NANO_TRACES_CACHE:-$HOME/.cache/nano-zeebe-traces}/camunda-$sha"

if [ "$mode" = install ]; then
  [ -d "$dir" ] || exit 0
  mkdir -p "$HOME/.m2/repository"
  cp -R -n "$dir/." "$HOME/.m2/repository/"
  exit 0
fi

export JAVA_HOME="${ZEEBE_TRACES_JAVA_HOME:-${JAVA_HOME:-}}"
[ -f "$src/.mvn/extensions.xml" ] || { echo "maven-bootstrap.sh: no pinned checkout at $src" >&2; exit 2; }
# A minimal project carrying only the pinned extensions: `validate` on it loads
# every core extension and nothing else, so the repository ends up holding
# exactly the bootstrap closure.
probe="$(mktemp -d)"
trap 'rm -rf "$probe"' EXIT
mkdir -p "$probe/.mvn"
cp "$src/.mvn/extensions.xml" "$probe/.mvn/"
cp -R "$src/.mvn/wrapper" "$probe/.mvn/"
cp "$src/mvnw" "$probe/"
cat > "$probe/pom.xml" <<'POM'
<project><modelVersion>4.0.0</modelVersion><groupId>nano.probe</groupId><artifactId>bootstrap</artifactId><version>1</version><packaging>pom</packaging></project>
POM
mkdir -p "$dir"
dir="$(cd "$dir" && pwd)"
case "$mode" in
  seed)
    (cd "$probe" && ./mvnw -q -e -B -Daether.connector.http.retryHandler.count=5 \
      -Daether.connector.http.retryHandler.interval=10000 \
      -Dmaven.wagon.http.retryHandler.count=5 -Dmaven.repo.local="$dir" validate) ;;
  verify)
    if ! (cd "$probe" && ./mvnw -q -e -B -o -Dmaven.repo.local="$dir" validate); then
      echo "maven-bootstrap.sh: the bootstrap closure in $dir is incomplete (offline resolution failed)" >&2
      exit 1
    fi ;;
  *) echo "maven-bootstrap.sh: unknown mode $mode" >&2; exit 2 ;;
esac
