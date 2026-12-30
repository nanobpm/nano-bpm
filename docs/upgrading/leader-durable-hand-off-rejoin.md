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

It also ends when the leader is upgraded.

**How to recognise it**

`caught-up.sh` from the [cluster runbook](../runbook-cluster.md) keeps failing for
one partition. In `/debug/raft`, the restarted node shows `applied=-1` for it. The
old leader's log repeats `failed to send snapshot` with
`status 500 (partition <P>, target <the restarted node>)`.

**What to do**

1. Pause writes for about 10 seconds, then run `caught-up.sh` again. Go on with the
   upgrade once it passes.
2. If you cannot pause writes, upgrade the leader of that partition next, although
   `caught-up.sh` does not pass. Check first that the third node shows the same
   `applied` as the leader for that partition, or is close behind. The partition can
   be without a leader until the upgraded node is back, so do this quickly. Then run
   `caught-up.sh` until it passes before you touch another node.

Do not set `NANOBPMN_LEAD_FROM_EMPTY=1` on the waiting node, even if its log
suggests it while the leader is down. That gives up the leader's data.

**What was tested**

Three-node clusters with real 0.30.1 and new binaries: the waiting node never led
beside the leader, writes went on, and every confirmed instance was there after the
leader's next snapshot and after the leader's upgrade. The upgrade harness repeats
both cases (`leader-durable-hand-off-rejoin` in `server/tests/upgrade_e2e.rs`).
