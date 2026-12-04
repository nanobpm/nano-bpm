# shellcheck shell=bash
# Raft progress sample parsing for local-rf3.sh, sourced by it and by
# raft-progress.test.sh (#2296) so the phase -> metric choice has one source.
#
# The fixed post-load `target` uses the leader-reported COMMITTED index
# (openraft's commit state; followers emit no such series): a target taken from
# applied indices would let a run pass with a committed-but-unapplied tail,
# while the longest last_log_index could include an uncommitted suffix that a
# new leader legitimately discards, rejecting healthy replicas. The `during`
# and `after` samples use the applied index, so convergence means every
# replica APPLIED through everything the cluster committed.
raft_metric() { # <phase>
  if [ "$1" = target ]; then echo nanobpm_raft_committed_index; else echo nanobpm_raft_last_applied_index; fi
}
# Reads a /metrics body on stdin; prints `<phase> <sample> <node> <partition> <index>`.
raft_parse() { # <phase> <sample> <node>
  sed -n "s/^$(raft_metric "$1"){partition=\"\([0-9]*\)\"} \([0-9]*\)\$/\1 \2/p" |
    while read -r p a; do echo "$1 $2 $3 $p $a"; done
}
