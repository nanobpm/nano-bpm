#!/usr/bin/env bash
# Bounded retry for the NETWORK steps of Kani setup (#2916).
#
# Nightly run 49019133032 filed `cluster_tls_signature_cap_is_sound` as
# `setup-failed`: `cargo kani setup` downloads its release bundle from GitHub
# and the single curl attempt died with "Connection reset by peer". The proof
# never ran. A one-shot download on the proof path turns every transient
# network blip into a red nightly leg and an issue.
#
# This retries only toolchain downloads/installs (never a proof: a harness
# must pass on its first run). Attempts and backoff are bounded so a real
# outage still fails within the leg timeout and is classified `setup-failed`.
#
# Usage: source it, then `net_retry <attempts> <delay-seconds> <cmd...>`.
# Optional NET_RETRY_BEFORE: a command run before every retry (e.g. to remove
# a half-written install).
net_retry() { # attempts delay cmd...
  local attempts="$1" delay="$2" n=1
  shift 2
  while true; do
    "$@" && return 0
    if (( n >= attempts )); then
      echo "net_retry: giving up after $n attempt(s): $*" >&2
      return 1
    fi
    echo "net_retry: attempt $n/$attempts failed, retrying in ${delay}s: $*" >&2
    sleep "$delay"
    [[ -n "${NET_RETRY_BEFORE:-}" ]] && eval "$NET_RETRY_BEFORE"
    n=$(( n + 1 ))
    delay=$(( delay * 2 ))
  done
}
