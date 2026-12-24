# Cold-job backlog move after upgrading a large job history (#4322)

The first start of a version with cold-job archival (#3979) on a store with
many completed or canceled jobs moves that whole history from `jobs` to
`jobs_cold`, about 100,000 jobs per shard per minute. The archiver pauses
between batches at least as long as each batch took, so reads get the shard
between batches, but reads can still be slower until the move ends. The log
shows `cold-job archiver: moving a backlog` when it starts and
`backlog move finished` with the row count when it ends. To run the move at a
quiet time instead, start with `NANOBPMN_COLD_JOB_INTERVAL_SECS=0` and remove
it later. No other action is needed.

The 100,000 jobs per minute figure is an upper bound of the default
schedule, not a rate the archiver reaches: each pass moves at most 100,000
jobs per shard, then the archiver waits 60 seconds
(`NANOBPMN_COLD_JOB_INTERVAL_SECS`) before the next pass. With the time a
pass takes, the sustained rate is lower, and it depends on the disk and the
load on the host. Plan for the move to take somewhat longer than one minute
per 100,000 jobs per shard. The measurement below drained the backlog in one
uninterrupted run with no waits between passes (about 320,000 to 355,000
jobs per minute), so it shows the latency effect of pacing, not the default
schedule's throughput.

## Measured results (#4340)

One store with 1,000,000 jobs, measured twice with the
`cold_job_backlog_latency_report` harness (release build). One reader
searched jobs by instance in a loop while the archiver moved the whole
backlog.

| Run | Pacing | Time to move | Slowest search |
|---|---|---|---|
| 1 | none (before #4327) | 54.4 s | 20.7 s |
| 1 | paced (`ColdJobPacing::DEFAULT`) | 187.2 s | 787 ms |
| 2 | none (before #4327) | 120.8 s | 2.3 s |
| 2 | paced (`ColdJobPacing::DEFAULT`) | 169.0 s | 330 ms |

With pacing, the slowest search stayed under 1 s in both runs. The move took
1.4 to 3.4 times longer.

The searches above go through the store's shared write connection
(`jobs_of_instance`), so they measure the worst case: a reader queued behind
the archiver's write transactions. `POST /v2/jobs/search` on a file-backed
store reads through a separate pool of read-only WAL connections instead,
which do not wait for the writer. Run 3 measured both paths on 300,000 jobs,
each in its own reader thread, so a stall on the shared connection never pauses
the read-pool probes (they sample the whole move: over 500,000 searches each run):

| Run | Pacing | Time to move | Slowest search, shared connection | Slowest search, read pool (REST path) |
|---|---|---|---|---|
| 3 | none (before #4327) | 40.5 s | 566 ms | 32.2 ms |
| 3 | paced (`ColdJobPacing::DEFAULT`) | 127.8 s | 535 ms | 34.2 ms |

On the read-pool path the move did not stall searches in either mode: the
slowest search stayed in the tens of milliseconds (read-pool p99: 2.1 ms unpaced, 3.1 ms paced; idle p99: 0.26 ms). Pacing
mainly protects readers that use the shared connection.

Limits of this measurement:

- It ran on a shared, busy host, with another build running for part of the
  time. The absolute numbers are rough, and the two unpaced runs differ a lot.
- The unpaced runs have few samples, because a stalled reader cannot issue
  more searches. Compare the slowest searches, not the percentiles.
- The data is synthetic, in one store. It is not a production measurement.
