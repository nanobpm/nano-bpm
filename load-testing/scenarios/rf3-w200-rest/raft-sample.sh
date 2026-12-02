# shellcheck shell=bash
# Raft progress sample parsing for local-rf3.sh, sourced by it and by
# raft-progress.test.sh (#2296) so the phase -> metric choice has one source.
#
# The fixed post-load `target` uses each replica's LAST LOG index: a target
# taken from applied indices would let a run pass with an unapplied log tail
# (all replicas applied at 100 while the leader's log reaches 120). The
# `during` and `after` samples use the applied index, so convergence means
# every replica APPLIED through the leader's log end.
raft_metric() { # <phase>
  if [ "$1" = target ]; then echo nanobpm_raft_last_log_index; else echo nanobpm_raft_last_applied_index; fi
}
# Reads a /metrics body on stdin; prints `<phase> <sample> <node> <partition> <index>`.
raft_parse() { # <phase> <sample> <node>
  sed -n "s/^$(raft_metric "$1"){partition=\"\([0-9]*\)\"} \([0-9]*\)\$/\1 \2/p" |
    while read -r p a; do echo "$1 $2 $3 $p $a"; done
}
