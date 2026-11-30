#!/usr/bin/env bash
# Scope build-tools' apt to the distro archive (#2086).
#
# The runner image preinstalls third-party apt repos we never install from
# (packages.microsoft.com, …). When one of them breaks (2026-11-27: a 403 and
# "no longer signed"), `apt-get update -o APT::Update::Error-Mode=any` fails
# every attempt and the job dies before any code runs — even though every
# package we install comes from the Ubuntu archive. So apt only ever sees the
# distro sources: this copies the distro source files from <parts-dir> into
# <out-dir>, which install.sh passes as Dir::Etc::SourceParts (with
# Dir::Etc::SourceList=/dev/null, so sources.list is ignored). Error-Mode=any
# still fails closed on a real archive outage (retried, #1546).
#
# Usage: apt-sources.sh <parts-dir> <out-dir>
set -euo pipefail
parts=$1 out=$2
mkdir -p "$out"
# The distro archive: deb822 ubuntu.sources (24.04+) / debian.sources.
for f in ubuntu.sources debian.sources; do
  if [ -f "$parts/$f" ]; then
    cp "$parts/$f" "$out/$f"
  fi
done
