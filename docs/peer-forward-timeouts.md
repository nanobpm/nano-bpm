# Peer job-forward timeouts vs. Raft AppendEntries timeouts (#2094)

Follow-up to https://github.com/nanobpm/nano-bpm/issues/2093. Observed on nano-3node
under ~3k jobs/s (run-1795747527450, lane 7): each burst of `peer request timed out`
on forwarded job commands came ~2 s after an openraft
`timeout after 1s when AppendEntries` on the leader.

## Effective timeouts (single sources of truth)

| Knob | Default | Where | Bounds |
|---|---|---|---|
| `NANOBPMN_WRITE_FORWARD_TIMEOUT_MS` | 2 500 ms | `peer::fast_forward_timeout` (`nano-server-raft/src/peer.rs`) | every fast forward: job complete/fail/throwError, activation pulls, by-key reads, simple mutations, and gateway create forwards (`write_forward_timeout` in `server/src/main.rs` delegates to it) |
| `NANOBPMN_PEER_TIMEOUT_MS` | 30 000 ms | `peer::request_timeout` | only `await_completion` creates and other long forwards |
| `NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS` | 1 000 ms | `raft.rs` raft config | one AppendEntries RPC |

Forwarded job commands never use the 30 s peer timeout, so a ~2.5 s forward
timeout is the **default** and does not imply the perf deployment overrides
anything. Before this change the gateway kept its own copy of the
`NANOBPMN_WRITE_FORWARD_TIMEOUT_MS` parse; it now delegates to
`peer::fast_forward_timeout`, so the two budgets cannot drift apart.

## Reading the timeline

A forward is answered only after the owner commits the command through Raft
(quorum AppendEntries) and applies it. If the leader stalls (commit/apply
backlog, fsync, or a busy follower) at time *t*:

- the in-flight AppendEntries times out at *t* + ≤1 s, which is logged;
- a forward sent at about *t* times out at *t* + 2.5 s, about 1.5 to 2 s after
  the AppendEntries log line.

That is the observed gap. Both log lines are symptoms of **one shared stall on
the partition leader**, not two independent misconfigurations. Making either
timeout longer would hide the stall without removing it.

## Conclusions

1. No config override is needed to explain the timings. The defaults reproduce
   them.
2. The forward deadline (2.5 s) correctly stays above the AppendEntries RPC
   timeout (1 s), so one aborted replication round does not by itself fail a
   forward. A unit test pins this
   (`peer::fast_forward_timeout_tests`).
3. The unknown-outcome forward is surfaced as a 504 by the
   https://github.com/nanobpm/nano-bpm/issues/2093 work, so clients retry
   idempotently instead of seeing a spurious failure.
4. Root cause to chase under load is the leader's commit/apply latency at
   ~3k jobs/s. Raising `NANOBPMN_WRITE_FORWARD_TIMEOUT_MS` is a mitigation only.
   To confirm on a live cluster, print the effective env
   (`cat /proc/<pid>/environ | tr '\0' '\n' | grep NANOBPMN_`) and correlate
   the timeouts with the leader's apply-lag metrics.
