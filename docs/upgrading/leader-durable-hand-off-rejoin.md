# `leader-durable`: a former leader can wait for the leader's upgrade (#4880)

This applies only to a cluster that runs `leader-durable` **and** set
`NANOBPMN_RECLAIM_HANDOFF=1` on release 0.30.1 or older. Without that setting
those releases do not hand a partition back, and there is nothing to do.

**What happens**

During a rolling upgrade, a node that led a partition for a while and handed it
back restarts on the new release. The partition's leader still runs the old
release, and its newest snapshot can be from before the hand-off. That snapshot
names the restarted node as the leader, so the node refuses it: installing it would
make two nodes lead the partition
([#4854](https://github.com/nanobpm/nano-bpm/issues/4854)). A leader on the new
release replaces such a snapshot by itself. A leader on the old release does not,
so the node waits, without a copy of that partition.

The partition stays available and accepts writes. The wait ends by itself when the
old leader takes its next snapshot:

- about 10 seconds after writes to the partition pause (two compaction ticks,
  `NANOBPMN_RAFT_COMPACT_TICK_MS`);
- under steady writes, only after `NANOBPMN_RAFT_SNAPSHOT_LOGS` log entries (5,000
  by default, more while a node recovers) or 128 MiB of log.

It also ends when the leader is upgraded, but stopping that leader is safe only as
described below.

**How to recognise it**

`caught-up.sh` from the [cluster runbook](../runbook-cluster.md) keeps failing for
one partition. In `/debug/raft`, the restarted node shows `applied=-1` for it. The
old leader's log repeats `failed to send snapshot` with
`status 500 (partition <P>, target <the restarted node>)`.

**What to do**

1. Pause writes for about 10 seconds, then run `caught-up.sh` again. If it passes,
   the wait is over.
2. If it still fails for that partition only, for example because
   `NANOBPMN_RAFT_COMPACT_TICK_MS=0` turns the compaction tick off, upgrade the
   leader of that partition next:
   1. **Keep writes paused.**
   2. In `/debug/raft`, check **every** partition that leader leads: each other node
      must show the same `applied` as the leader. The only exception is the waiting
      node's `applied=-1` for the partition it waits for. Do not stop the leader
      before this holds.
   3. Upgrade the leader. The partition can be without a leader until it is back.
   4. Resume writes once `caught-up.sh` passes.

If you cannot pause writes, do not stop that leader. Leave the cluster as it is until
the leader takes its next snapshot; the partition keeps working.

**Why writes must be paused.** When a `leader-durable` leader stops, a node that is
behind can take the partition over, and the confirmed work it had not received is
lost, also after the old leader returns
([#4878](https://github.com/nanobpm/nano-bpm/issues/4878)). While writes continue, an
equal `applied` is already out of date when you read it. `caught-up.sh` alone is not
enough for this step: it accepts a node that is up to 50 log entries behind.

Do not set `NANOBPMN_LEAD_FROM_EMPTY=1` on the waiting node, even if its log
suggests it while the leader is down. That gives up the leader's data.

**What was tested**

Three-node clusters with real 0.30.1 and new binaries: the waiting node never led
beside the leader, writes went on, and every confirmed instance was there after the
leader's next snapshot and after the leader's upgrade. Before each restart, writes
were paused and the other copies had caught up. The upgrade harness repeats
both cases (`leader-durable-hand-off-rejoin` in `server/tests/upgrade_e2e.rs`).
