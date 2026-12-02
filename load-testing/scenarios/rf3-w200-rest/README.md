# RF3 W200 REST — Raft RPC codec offload validation (#2259)

Follow-up to https://github.com/nanobpm/nano-bpm/pull/2256, which moved the
AppendEntries / InstallSnapshot codec onto the blocking pool and added the
per-stage `nanobpm_raft_rpc_seconds{side,stage}` and
`nanobpm_raft_rpc_wire_bytes{kind}` metrics.

## How to run

```bash
# release gateway built from the commit under test, plus the loadgen:
(cd server && cargo build --release --bin nanobpm-gateway-rest-server)
(cd load-testing/rust-worker && cargo build --release --bin loadgen)
LOADGEN=<target>/release/loadgen \
  load-testing/scenarios/rf3-w200-rest/local-rf3.sh <target>/release/nanobpm-gateway-rest-server after 90
```

`local-rf3.sh` starts three nodes (RF=3, 12 partitions, Raft, leader-durable),
deploys `test-job.bpmn` (start → one service task → end), runs one
`TRANSPORT=rest WORKERS=200` loadgen per node, and writes to
`$OUT/<label>/` (default `/tmp/rf3-w200`): `summary.txt` (throughput and the
count of `timeout after 1s when AppendEntries` per node), `rpc-metrics-<n>.txt`
(the RPC series, empty on binaries before #2256), `raft-progress.txt` and the
node and loadgen logs.

### Per-replica Raft progress (#2296)

HTTP readiness and positive aggregate throughput do not prove every replica is
keeping up: leaders commit on a majority, so a stalled follower is invisible to
both. Each node exposes the scrape-computed gauges
`nanobpm_raft_last_applied_index{partition}` and
`nanobpm_raft_last_log_index{partition}` for every Raft replica it hosts, and
the partition leader also exposes `nanobpm_raft_committed_index{partition}`
(openraft's committed index).
`local-rf3.sh` samples the applied index on every node every `RAFT_SAMPLE_S`
(default 5) seconds across the measurement window, then once more after the
load stops (waiting up to `RAFT_SETTLE_S`, default 30, for convergence), into
`raft-progress.txt`. The post-load catch-up target is each partition's
committed index (not applied index), so a committed-but-unapplied tail fails
the run, while an uncommitted suffix a new leader discards does not. `raft-progress.awk` fails the run when a replica:

- stops advancing (its applied total does not grow between two in-window samples),
- trails its partition's most advanced replica by more than `RAFT_LAG_DURING`
  (default 5000) entries during the run, or by more than `RAFT_LAG_AFTER`
  (default 0) after it,
- or is missing (failed scrape, absent partition, or a binary without the gauge).

`./raft-progress.test.sh` exercises the checker against fixture samples.

## Results (2026-12-02, one 14-core Apple-silicon laptop, `DURABILITY=async`, 90 s)

| build | commit | job handler invocations/s (node 0 / 1 / 2) | AppendEntries 1 s timeouts |
|---|---|---|---|
| before | `d80c57f~1` (main before #2256) | 37 / 38 / 39 (≈114 total) | 0 / 0 / 0 |
| after | `9c3de8b` (main, includes #2256) | 34 / 34 / 35 (≈103 total) | 0 / 0 / 0 |

The rate column is loadgen's `completed` counter, which increments when the
job handler is entered, before the completion request is sent. It therefore
counts handler invocations, not acknowledged completions: a failed completion
or a reactivated job still counts. Read it as an upper bound on completed
jobs/s.

Per-stage RPC latency on the `after` build (node 0, about 7k AppendEntries
each way; nodes 1 and 2 are the same within noise):

| side / stage | mean | ≤ 1 ms | ≤ 10 ms |
|---|---|---|---|
| leader `encode` | 0.16 ms | 98.8 % | 100 % |
| leader `link` | 0.004 ms | 100 % | 100 % |
| leader `round_trip` | 0.44 ms | 92.8 % | 100 % |
| follower `decode` | 0.07 ms | 99.7 % | 100 % |
| follower `dispatch` | 0.04 ms | 99.8 % | 100 % |

AppendEntries averaged about 640 bytes on the wire (4.4 MB over 6,929 RPCs).

## Reading

- **No replication-deadline breaches on either build.** Neither run logged a
  `timeout after 1s when AppendEntries`; that log line, not the histograms,
  is the per-request evidence. The histograms only bound the aggregate: every
  observed round trip fell in the ≤ 10 ms bucket, two orders of magnitude
  inside `append_entries_timeout` (1 s).
- **The codec is not where the time goes at this load.** Encode and decode
  stay under 1 ms for about 99 % of RPCs, so blocking-pool offload has nothing
  to contend for. The before/after throughput difference (about 10 %) is within
  run-to-run noise on a shared laptop: one run each, and the cluster was
  producer-bound.
- **The local cluster does not reach the regime from #1933.** Three nodes on
  one machine top out at about 110 jobs/s, roughly 40 creates/s per node at
  `PROD_CONNS=8`, which is leader-durable create latency. That is far below the
  ~4k jobs/s where the 1 s timeouts were seen. Batches are therefore small
  (about 640 B). The multi-MB AppendEntries that #2256 targets do not occur
  here. To confirm the fix where it matters, rerun the same workload with the
same metrics on the multi-host perf-matrix cluster (`DURABILITY=sync` on real
disks). `local-rf3.sh` cannot do that as it stands: it hard-codes the three
nodes to loopback addresses and starts every gateway and loadgen locally, so
running it on a perf-cluster host still puts the whole cluster on one machine.
A multi-host run needs the nodes started on separate hosts (one gateway per
host, `NANOBPMN_NODES` listing the real addresses) and one loadgen pointed at
each node's `BASE_URL`; the summary steps (RESULT/PROGRESS, AppendEntries
timeout count, `nanobpm_raft_rpc` scrape) apply unchanged. The timeout log
lines count deadline breaches; the per-stage histograms are aggregates, so they
show which stage's latency distribution reaches the 1 s range but cannot
attribute an individual timed-out request to a stage.
