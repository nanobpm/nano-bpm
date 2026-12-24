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
