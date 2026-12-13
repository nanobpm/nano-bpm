#!/usr/bin/env bash
#
# Shared helper for locating, fetching and verifying the pinned
# openapi-generator-cli JAR.
#
# Sourced by scripts/generate.sh and scripts/generate-console.sh so the pinned
# version, its SHA-256, the JAR location and the (outage tolerant) download
# logic live in exactly one place — no drift between the two generators. CI
# caches build/tools via .github/actions/openapi-generator-cache, keyed on this
# file's hash, so bumping the pin below busts the cache (#1684).
#
# Contract: the caller must have PROJECT_ROOT set. After sourcing, call
# `ensure_openapi_generator_jar` to populate the `JAR` variable with a
# ready-to-use, checksum-verified path, downloading it into the build cache
# (build/tools, git-ignored) on first use.

# shellcheck shell=bash

# The single source of truth for the generator pin. A leading "v" is tolerated
# (the former Docker image tag used it); the Maven coordinate has no "v".
OPENAPI_GENERATOR_DEFAULT_VERSION="7.21.0"
OPENAPI_GENERATOR_DEFAULT_SHA256="124727eacdb64fd6c9c1c3a78e353207ec1378d071bbdc15de79b0a30ed2ad6d"

OPENAPI_GENERATOR_VERSION="${OPENAPI_GENERATOR_VERSION:-${OPENAPI_GENERATOR_DEFAULT_VERSION}}"
OPENAPI_GENERATOR_VERSION="${OPENAPI_GENERATOR_VERSION#v}"

# Overriding the version requires supplying its checksum: an unverified JAR is
# never executed.
if [[ -z "${OPENAPI_GENERATOR_SHA256:-}" ]]; then
  if [[ "${OPENAPI_GENERATOR_VERSION}" == "${OPENAPI_GENERATOR_DEFAULT_VERSION}" ]]; then
    OPENAPI_GENERATOR_SHA256="${OPENAPI_GENERATOR_DEFAULT_SHA256}"
  else
    echo "error: OPENAPI_GENERATOR_VERSION=${OPENAPI_GENERATOR_VERSION} overrides the pin; set OPENAPI_GENERATOR_SHA256 to its SHA-256 too." >&2
    exit 1
  fi
fi

# Print the SHA-256 of $1.
_openapi_generator_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    echo "error: neither 'sha256sum' nor 'shasum' is available to verify the generator JAR." >&2
    exit 1
  fi
}

# Succeeds iff $1 matches the pinned checksum; otherwise reports the mismatch.
verify_openapi_generator_jar() {
  local actual
  actual="$(_openapi_generator_sha256 "$1")"
  if [[ "${actual}" != "${OPENAPI_GENERATOR_SHA256}" ]]; then
    echo "error: SHA-256 mismatch for $1" >&2
    echo "  expected ${OPENAPI_GENERATOR_SHA256}" >&2
    echo "  actual   ${actual}" >&2
    return 1
  fi
}

# Longest Retry-After (seconds) we honour; a larger value is clamped.
OPENAPI_GENERATOR_MAX_RETRY_AFTER="${OPENAPI_GENERATOR_MAX_RETRY_AFTER:-120}"

# Prints the seconds from now until HTTP-date $1 (0 if past), or nothing if
# unparseable. GNU date first, then BSD/macOS date (IMF-fixdate form).
_openapi_generator_http_date_delay() {
  local target now
  target="$(date -u -d "$1" +%s 2>/dev/null)" \
    || target="$(date -u -j -f '%a, %d %b %Y %H:%M:%S GMT' "$1" +%s 2>/dev/null)" \
    || return 0
  [[ "${target}" =~ ^[0-9]+$ ]] || return 0
  now="$(date -u +%s)"
  if [[ "${target}" -gt "${now}" ]]; then echo $((target - now)); else echo 0; fi
}

# Fetch $1 into $2 once. Succeeds on HTTP 2xx with a clean curl exit. On failure, sets
# _OPENAPI_FETCH_RETRY_AFTER to the server's Retry-After delay in seconds
# (clamped; 0 when absent, unparseable, or a date already past). Retry-After is
# either delta-seconds or an HTTP-date (RFC 9110 §10.2.3); both are honoured.
_openapi_generator_fetch() {
  _OPENAPI_FETCH_RETRY_AFTER=0
  if command -v curl >/dev/null 2>&1; then
    local headers code ra rc=0
    headers="$(mktemp)"
    code="$(curl -sSL --connect-timeout 20 --max-time 300 -D "${headers}" -o "$2" -w '%{http_code}' "$1" 2>/dev/null)" || rc=$?
    code="${code:-000}"
    # Accept only a clean transfer: curl can report 200 yet exit nonzero on a
    # truncated or timed-out body, which must fall through to the next mirror.
    if [[ "${rc}" -eq 0 && "${code}" == 2?? ]]; then
      rm -f "${headers}"
      return 0
    fi
    ra="$(tr -d '\r' <"${headers}" | awk 'tolower($0) ~ /^retry-after[ \t]*:/ {sub(/^[^:]*:[ \t]*/, ""); sub(/[ \t]+$/, ""); v=$0} END{print v}')"
    rm -f "${headers}"
    if [[ -n "${ra}" && ! "${ra}" =~ ^[0-9]+$ ]]; then
      ra="$(_openapi_generator_http_date_delay "${ra}")"
    fi
    if [[ "${ra}" =~ ^[0-9]+$ ]]; then
      # Force base 10 (a leading-zero "08" is otherwise invalid octal); cap long values first.
      if [[ ${#ra} -gt 9 ]]; then ra="${OPENAPI_GENERATOR_MAX_RETRY_AFTER}"; else ra=$((10#${ra})); fi
      if [[ "${ra}" -gt "${OPENAPI_GENERATOR_MAX_RETRY_AFTER}" ]]; then ra="${OPENAPI_GENERATOR_MAX_RETRY_AFTER}"; fi
      _OPENAPI_FETCH_RETRY_AFTER="${ra}"
    fi
    echo "warning: HTTP ${code} (curl exit ${rc}) from $1" >&2
    return 1
  elif command -v wget >/dev/null 2>&1; then
    wget -q --tries=1 -O "$2" "$1"
  else
    echo "error: neither 'curl' nor 'wget' is available to download the generator JAR." >&2
    exit 1
  fi
}

ensure_openapi_generator_jar() {
  local tools_dir="${PROJECT_ROOT}/build/tools"
  local jar_path="org/openapitools/openapi-generator-cli/${OPENAPI_GENERATOR_VERSION}/openapi-generator-cli-${OPENAPI_GENERATOR_VERSION}.jar"
  # Maven Central, its alternate hostname, then Google's Maven Central mirror
  # (a separate CDN, so a Central rate limit does not reach it). Every mirror is
  # equally trusted only because the SHA-256 below is checked on every fetch.
  local mirrors=(
    "https://repo1.maven.org/maven2"
    "https://repo.maven.apache.org/maven2"
    "https://maven-central.storage-download.googleapis.com/maven2"
  )
  JAR="${tools_dir}/openapi-generator-cli-${OPENAPI_GENERATOR_VERSION}.jar"

  if [[ -f "${JAR}" ]]; then
    # A cache hit must never serve a corrupt or partial file: fail loudly.
    if ! verify_openapi_generator_jar "${JAR}"; then
      echo "error: cached generator JAR failed verification; delete ${JAR} (or the CI cache entry) and retry." >&2
      exit 1
    fi
    return 0
  fi

  echo "Downloading openapi-generator-cli ${OPENAPI_GENERATOR_VERSION} into build/tools"
  mkdir -p "${tools_dir}"

  # Maven Central rate-limits (HTTP 429) for minutes at a time, which killed the
  # v0.20.0 release (#2860; release jobs run cold, never from the actions
  # cache — #2286). Try each mirror per round; on 429/503 wait what the server
  # asks for (Retry-After, capped), otherwise back off with a growing delay.
  local attempts="${OPENAPI_GENERATOR_FETCH_ROUNDS:-4}"
  local attempt mirror wait retry_after=0
  for attempt in $(seq 1 "${attempts}"); do
    retry_after=0
    for mirror in "${mirrors[@]}"; do
      if _openapi_generator_fetch "${mirror}/${jar_path}" "${JAR}.tmp"; then
        # A downloaded file with the wrong checksum is a hard failure, never retried.
        if ! verify_openapi_generator_jar "${JAR}.tmp"; then
          rm -f "${JAR}.tmp"
          exit 1
        fi
        mv "${JAR}.tmp" "${JAR}"
        return 0
      fi
      echo "warning: download from ${mirror} failed (round ${attempt}/${attempts}${_OPENAPI_FETCH_RETRY_AFTER:+, Retry-After ${_OPENAPI_FETCH_RETRY_AFTER}s})." >&2
      rm -f "${JAR}.tmp"
      if [[ "${_OPENAPI_FETCH_RETRY_AFTER:-0}" -gt "${retry_after}" ]]; then
        retry_after="${_OPENAPI_FETCH_RETRY_AFTER}"
      fi
    done
    if [[ "${attempt}" -lt "${attempts}" ]]; then
      wait=$(( attempt * 15 ))
      if [[ "${retry_after}" -gt "${wait}" ]]; then wait="${retry_after}"; fi
      echo "Retrying the generator JAR download in ${wait}s." >&2
      sleep "${wait}"
    fi
  done
  echo "error: failed to download the generator JAR after ${attempts} rounds across ${#mirrors[@]} mirrors." >&2
  exit 1
}
