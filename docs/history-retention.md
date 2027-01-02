# Read-model history retention

The read model (`read-model.sqlite`, one shard per partition) keeps the
history of process instances: the instance, its variables, jobs, incidents,
user tasks and element instances. It grows with every instance that
completes. This page says how the node bounds that growth. The design comes
from https://github.com/nanobpm/nano-bpm/issues/1781.
[ADR 0075](adr/0075-hot-and-history-read-stores.md) splits this database into a
hot store and a history store. That split is
[switched off by default](#separate-history-files-switched-off). The rest of
this page describes the behaviour without it.

**Principle:** the node never deletes history that the operator has neither
archived nor agreed to lose. Under disk pressure it rejects new work first. It
does not delete history and it does not crash.

## Modes

Set the mode with `NANOBPMN_HISTORY_RETENTION`.

| Mode | When it applies | What happens to old terminal instances |
|---|---|---|
| `off` | **The default when no archive directory is set** | Kept. Disk use is bounded by disk-pressure degradation (see below). |
| `archive` | **The default when `NANOBPMN_HISTORY_ARCHIVE_DIR`, `NANOBPMN_HISTORY_ARCHIVE_S3_BUCKET` or `NANOBPMN_HISTORY_ARCHIVE_ENDPOINT` is set** | Written to the archive and acknowledged (`fsync`ed, acked by every object-storage PUT and read back intact, or acked by nano-exporter), then deleted. If the archive fails, nothing is deleted. |
| `drop` (`adaptive`, `auto` and `dynamic` are legacy aliases) | Opt-in | Deleted without an archive. Each batch is logged at WARN and counted. |
| fixed cap (`NANOBPMN_HISTORY_MAX_INSTANCES=<n>`) | Opt-in, legacy | The newest `n` terminal instances are kept and the rest are deleted without an archive, in chunks of at most 128 instances with projection between them, so a sweep does not hold back new search results for longer than one chunk. Each batch is logged and counted. |

`NANOBPMN_HISTORY_RETENTION=archive` without an archive target resolves to
`off`. The node never falls back to deleting.

## Budget

`archive` and `drop` prune once the read model reaches its byte budget. Pruning
then evicts the oldest terminal instances until the read model is back under
7/8 of the budget. By default the budget is:

```
min(60% × capacity − terminal-archive size, current read-model size + (free − reserve))
```

The terminal-audit archive (`read-model.terminal-archive.sqlite`, next to each
shard) is the durable record of completed history that snapshot recovery and
history deletion read. Retention never prunes it, in any mode: it is kept, and
its size at startup is deducted from the 60% history share. This is startup
accounting, not a combined-size limit: the archive is measured once, and the
budget is not recomputed as the archive grows afterwards, so the read model and
the archive together can exceed the 60% share until the next restart. The
separate safeguard against filling the disk is the reserve and disk-pressure
degradation described below. Its size is logged in the retention inputs and
reported as `nanobpm_history_storage_bytes{kind="terminal_archive"}`.

The node measures the budget at startup on the data-dir volume and logs its
inputs as `read-model retention inputs`. The 8 GiB fallback applies only when
the volume cannot be measured. `NANOBPMN_HISTORY_RETENTION_MB` overrides the
budget. The budget is the total across all shards.

## Reserve and disk-pressure degradation

The **reserve** is free space kept for the journal, snapshots, the WAL and the
OS. By default it is 10% of the volume, at least 2 GiB and at most half the
volume. Set it with `NANOBPMN_HISTORY_RESERVE_MB`. Setting it to `0` disables
the reserve.

While free space is below the reserve, the node is in **disk-pressure
degradation**:

- It rejects new process instances with the same retryable admission
  rejection as the other admission-control rails. The rail label is
  `disk_pressure` in `nanobpm_admission_shed_total`. That counter holds only
  rejected creates: placement load probes that see a tripped rail are counted
  separately in `nanobpm_admission_shed_probe_total{reason}`.
- In-flight instances keep completing.
- It logs `DISK PRESSURE` at ERROR when it enters degradation and logs at INFO
  when it leaves.
- `nanobpm_disk_pressure_degraded` is `1`.

To recover, add disk, set an archive directory, or opt in to `drop`. To report
the reserve without enforcing it, set `NANOBPMN_DISK_PRESSURE_SHED=off`.

If the free space of no protected data volume can be read, the rail **fails
open**: creates are still accepted, because the node cannot tell whether the
disk is full. It then sets `nanobpm_disk_pressure_unmeasurable` to `1` and logs
`DISK PRESSURE UNMEASURABLE` at WARN on the first such sample and about every
five minutes after. Alert on that gauge: while it is `1`, nothing stops the
disk from filling.

## Reading archived history (experimental)

The console API can serve archived instances (get-by-key fallback and
`GET /console/api/instances?include=archive`, see
[the design](design/fused-history-view.md)). This is **experimental:
deletion coverage is incomplete**, so it is off by default. Set
`NANOBPMN_HISTORY_COLD_READS=1` to turn it on. With it off, reads are
hot-only and deleted history can never reappear from the archive.

At most `NANOBPMN_HISTORY_COLD_READS_MAX` archive reads run at once (default
4, capped at 64; `0` or an invalid value means the default). A read over the
limit is answered without archive rows and marked `busy` in its archive
completeness, so concurrent archive reads cannot saturate the blocking pool.

Cold reads work for a directory archive and for a nano-exporter archive whose
exporter keeps a readable copy (`NANO_EXPORTER_ARCHIVE_DIR`, see
[below](#archive-to-nano-exporter)). For nano-exporter, the node fetches the
manifests and the segments it needs from `GET <archive endpoint>/files` and
`GET <archive endpoint>/files/<name>` with the shared exporter secret, under
the same per-read limits (segments, bytes, records, wall time); a fetched file
is staged in a temporary directory removed when the read ends. If the exporter
keeps no readable copy (`501`), refuses the secret or cannot be reached, the
archive is reported unavailable in the completeness notice and a hot miss on
get-by-key answers `503`, never a definitive `404`. An S3 archive is not
readable yet and is reported the same way.

## Separate history files (switched off)

`NANOBPMN_HISTORY_SPLIT=1` moves each completed instance out of the read model
into history files next to it (`<read model>.history.<n>.sqlite`). Retention
then deletes whole files instead of rows. Searches, statistics and lookups answer
from the read model and the history files together, as if nothing had moved. **Do
not turn it on in production yet:** the cost is still being measured in
https://github.com/nanobpm/nano-bpm/issues/4678.

| Variable | Meaning |
|---|---|
| `NANOBPMN_HISTORY_SPLIT` | `1`, `true`, `on` or `yes` turns it on. It needs a read model on disk and the segmented journal; otherwise the node refuses to start. On Windows the read model must be on NTFS: no other filesystem there is known to keep a renamed file through a power failure. |
| `NANOBPMN_HISTORY_SPLIT_FILE_INSTANCES` | A history file is sealed at this many instances. |
| `NANOBPMN_HISTORY_SPLIT_FILE_MB` | A history file is sealed at this many MiB. |
| `NANOBPMN_HISTORY_MAX_AGE` | Removes history this long after the instance ended, for example `30d`. See [Age limit](#age-limit). Not set by default. |
| `NANOBPMN_HISTORY_SPLIT_ACCEPT_LOSS` | Lets a node start although it cannot prove which history it owns. Set it only after you accept that loss. |

- The modes above keep their meaning, but retention is less precise: it drops
  one whole sealed file at a time. A file it cannot delete is an error in the
  log; it tries again, and drops no other file until that one is gone.
- The byte budget covers the read model and its history files together, and the
  default budget credits both as the current read-model size. Free pages in the
  read model's file are not credited. The old terminal archive
  (`<read model>.incomplete.sqlite`) is credited in `drop` mode, which can
  delete it, and otherwise deducted like the terminal archive.
- A fixed cap counts process instances. On a partition that only holds messages
  it counts the instances its message correlations belong to.
- In `archive` mode a file is deleted only after the archive acknowledged all of
  it since the node last started. After a restart the node sends a file that was
  partly archived again from its beginning, because the archive can be another
  one by then. Deduplicate on `instanceKey`.
  Stop the node before you move, replace or empty the archive: it does not
  notice that while it runs.
- In `archive` mode a file that holds message correlations of instances on
  another partition is kept: the archive has no record for them yet, so such
  files can exceed the budget. A warning names the file.
- The read model keeps one small row for each instance that expired. It tells an
  expired instance from a lost one after the read model's file was lost.
- Existing completed instances move in the background. This needs disk space
  for a second copy of the retained history, because deleting rows does not
  shrink the read model's file. The move never uses the reserve.
- The move shares the read model's write lock with the projection. The lock is
  first come, first served, and one projected batch takes about 4000 events or
  4 MiB at most, before journal compression (a single command's events stay
  together, and a command that reaches the limit alone is a batch of its own).
  After the projection had to wait, the move rests for three times as long, at
  most 5 s at a time. So the move goes on while the projection is behind, but
  slowly.
- The mover reads what it copies on a connection of its own, so the projection
  does not wait for that. It needs the lock only to take the instances out of the
  read model. Measured with the `history_drain` example of the `read-model` crate
  for 60 s, twice at each rate, with 19 events per instance, on a 10-core laptop
  (https://github.com/nanobpm/nano-bpm/issues/4975):

  | Created and completed | Moved | Waiting at the end | Locked per moved instance | Projection waited |
  |---|---|---|---|---|
  | 150/s | 150/s | 0 to 9 | 0.42 ms | 0.6% |
  | 300/s | 298 to 299/s | 0 to 103 | 0.34 ms | 1.2% |

  **The measured sustained rate is about 300 instances/s per partition there.**
  An earlier run on a slower machine that other jobs used too needed about 1 ms
  per instance: it sustained 150/s, and at 300/s only 175 to 221/s moved, so
  completed instances piled up. Count on 150 to 200/s on such a machine. A whole
  node has not been measured with this yet.
- `nanobpm_history_waiting_instances` says how many instances wait to be moved. If
  it keeps growing, instances complete faster than they move, and the read
  model's file grows with it. The rows read per moved instance do not grow with
  the number that waits.
- The batch limit applies with the split off as well: there the capture worker
  competes for the write lock. In sustained runs at 300 instances/s with the
  split off, the projection kept up with flat latency both with the limit and
  without it. Batches there averaged about 80 events, about 2% of the limit, so
  those runs show that the limit costs nothing at that rate. They do not show
  how it behaves when the projection is far behind, and they do not cover the
  split on, where the projection has not been shown to keep up at that rate.
- A deletion also finds the instances and decision evaluations that moved, by
  key and by every filter. What only the old terminal archive held can be
  deleted by instance, not by single decision evaluation.
- A search opens only the history files whose key and date ranges can hold a
  match, and only while it reads them. A filter on neither keys nor dates opens
  them all, one after another. The row budget of a search is shared by the read
  model and all its files, and by the partitions of a node. Opening a file is
  paid from it too. A total has a budget of its own: when that runs out, the
  total is a lower bound and `hasMoreTotalItems` is true.
- While the read model is built again, a search that needs it fails instead of
  returning a part of the history.
- A missing or unreadable history file is an error, never an expiry. The node
  does not replace it with an empty one. A history file of another shard or node
  is refused too, and never deleted.
- The ownership record says whether the old terminal archive
  (`<read model>.incomplete.sqlite`) must be there. The node refuses to start
  when that file is missing and retention did not delete it. Restore the file,
  or set `NANOBPMN_HISTORY_SPLIT_ACCEPT_LOSS`.
- Back up and restore the read model, its history files and its ownership record
  (`<read model>.history.ledger.sqlite`) together. The node refuses to start with
  a read model that is older than its ownership record.
- History files that v0.31.0 or another earlier build wrote with message
  correlations in them are refused: those builds did not keep the order of the
  correlations, so a search could miss some. The node does not start, and deletes
  nothing. `NANOBPMN_HISTORY_SPLIT_ACCEPT_LOSS` does not change that. Go back to
  the build that wrote them, or take a backup and remove the read model, its
  history files and its ownership record together: the node then builds the read
  model from the journal again, without the history the journal no longer has.
- The way back is closed too: once this build has moved a message correlation to
  a history file, v0.31.0 refuses that file (`it is segment 0`) and does not
  start. Go forward to this build again, or restore a backup from before the
  upgrade.
- Neither the source nor the standby of a go-live can have the split on. The two
  nodes could not compare their history, so the standby refuses to take over and
  the source keeps serving.
- The split cannot be on together with `NANOBPMN_READ_MODEL_REPLICAS=voters`: each
  node moves instances at its own pace, so voters would answer the same search
  differently. The node refuses to start.
- There is no way back in place. A build or a configuration without the split
  refuses a read model that has been split, and also refuses to start when only
  its history files or the old terminal archive (`<read model>.incomplete.sqlite`)
  are left. That includes a first start with the split that was interrupted.
  Remove those files only to give that history up. Take a backup first.
- Message correlations of instances on another partition that were there before
  the split move once that partition sent their definition. Until then only the
  read model has them: if its file is lost and the journal was compacted, the
  node refuses to start.
- If the journal loses events, the definitions they would have sent to another
  partition are withdrawn. For a message consumed before the split, the node
  only knows that this was before the takeover: if the journal lost events from
  before it and was also compacted, the node refuses to start. Accept the loss
  to withdraw those definitions.
- If the read model's file is lost, the node answers the message consumptions
  since the last ownership record from the journal and the engine. If the journal
  was compacted and an instance migrated after such a consumption, the definition
  it had then may be unknown: the node refuses to start. Accept the loss to go on
  without it.
- If an upgrade cannot migrate the read model's schema, the node refuses to
  start when the journal cannot rebuild completed instances that did not move
  yet. Start the previous version until they moved, or accept the loss.

### Age limit

`NANOBPMN_HISTORY_MAX_AGE` removes the history of an instance once it ended
longer ago than this. The value is a whole number and a unit: `d` (days), `h`,
`m` or `s`, for example `30d` or `12h`. **It is not set by default, and then no
history is removed because of its age.**

It needs `NANOBPMN_HISTORY_SPLIT=1`. The node refuses to start when it is set
without the split, or when the value is not an age.

It works together with the byte budget and the fixed cap: whichever limit is
reached first applies. The retention mode says what may happen:

| Mode | At the age limit |
|---|---|
| `off` | Nothing is removed. The node logs a warning at startup that the age limit has no effect. This is also the mode when nothing else is configured. |
| `archive` | Removed once the archive target acknowledged it. While the target cannot be reached, nothing is removed. If it refuses a record that is past the limit, removal waits at that file; a file that is not past the limit keeps no other. |
| `drop` or a fixed cap | Deleted without an archive, logged at WARN and counted. |

**History can stay longer than the limit, never shorter.** Retention deletes
whole files, and only when everything in the file is past the limit. With an age
limit, a file takes only instances that ended in the same period of a tenth of
the limit, but at least one hour. So with `30d` an instance goes at most 3 days
late, and with `12h` at most 1 hour late. It can take longer in these cases:

- Files from before the limit was set or changed can span any time. They go when
  their newest instance is past the limit.
- Time the node was not running, and changes of its clock, count late (see below).
- Message correlations of instances on another partition never get too old: this
  partition does not know when the instance ended. They have files of their own,
  which only the byte budget or the fixed cap removes, and which stay in `archive`
  mode. A file from before the limit was set that holds one stays too.
- An instance without an end date never gets too old.
- An instance that moves to the history files late, for example because of an open
  audit entry, can wait one more hour before it moves. So can any instance while
  history of another period, or without an end date, moves. A restart starts
  that hour again.
- Files that get too old together go in steps of at most 50, with a short pause
  between them, so that other work on the history gets its turn.

The archive does not have to be reachable when the node starts. The node keeps
trying to open it, at most 30 seconds apart, and removes history once it is open
and has acknowledged that history. No restart is needed. One exception: when the
node may not look up the path of the archive directory at startup (for example,
permission denied on a parent directory), retention stays off and nothing is
removed. The node logs an error; correct the access and restart it.

Running instances are never affected. Each instance is measured by its own end:
a called instance that ended can go while its parent still runs. The node does
not keep a hierarchy together. The records of the old terminal archive go
together, when the newest of them is past the limit, and only where history is
deleted without an archive.

**A wrong clock does not remove history early.** The node compares its wall clock
with its running time. When the wall clock moves ahead of the running time, the
node does not trust the difference until it has run for a whole age limit since.
A clock that jumps forwards, or one that was behind and is set right, therefore
changes nothing at first; if it jumps back, nothing happened. This state survives
a restart. If it is lost, or when the limit is first set, the node starts from the
newest end date in its history. The node cannot tell the time it was stopped from
a jump, so that time counts late too: after a stop of one day, history goes up to
one day late until the node has run for one age limit.

A file also stays until the node has run for one age limit since the last instance
was added to it. So an end date from a short clock error that nobody saw removes
nothing early. This also holds for old history that moves to the files only after
the limit was set, and for an instance that a late change moves again: both go one
age limit after that move. History that moved while the limit was switched off
waits one age limit from when you set it again. The same holds for history that
an earlier release, which has no age limit, moved after a rollback.

**When you set the limit for the first time, nothing is removed by age until the
node has run for one age limit**, however old the history is: with `30d`, an
instance that ended 90 days ago goes after 30 more days of running time. The same
applies when the read model was lost and rebuilt. When you raise the limit, the
node again distrusts a clock difference that only the shorter limit had accepted.

This protects against the node's own clock. End dates written by another node of
the cluster come from that node's clock, so keep the clocks synchronised.

## Archive format (local or mounted directory)

Set `NANOBPMN_HISTORY_ARCHIVE_DIR` to a local or mounted (for example NAS)
directory. Each shard writes the following files:

- `history-p<partition>-<YYYYMMDD>-<seq>.ndjson.gz`: concatenated gzip
  members, one per eviction batch, with one JSON record per instance per
  line. A segment rotates when the UTC day changes and when it reaches 64 MiB.
  Read it with `zcat … | jq`.
- `manifest-p<partition>.ndjson`: one line per acknowledged batch:
  `{"file","instances","minKey","maxKey","bytes","archivedAtMs"}`.
- `.lock-p<partition>`: an exclusive `flock` held by the writing process,
  which records its pid there. A second process that opens the same shard's
  archive fails at startup with an error naming the holder's pid, and retention
  stays disabled for that shard.
- `.nano-writer.lock`: held by every node that uses the directory. The nodes of one
  cluster can share it. A single node needs a directory of its own: another node
  that uses the same one refuses to start.

Each record has the form
`{"format":1,"instanceKey":<key>,"tables":{"process_instances":[…],"variables":[…],"jobs":[…],…}}`.
It contains every row of every instance-scoped read-model table, keyed by
column name.

The node deletes a batch only after the segment and the manifest line are
`fsync`ed. A crash between the archive write and the delete can archive a
batch twice. Deduplicate on `instanceKey`.

## Archive to S3-compatible object storage

Set `NANOBPMN_HISTORY_ARCHIVE_S3_BUCKET` to archive evicted history to an
S3-compatible bucket: AWS S3, Cloudflare R2, Backblaze B2, MinIO and others.
Precedence when several targets are set: directory, then bucket, then
nano-exporter.

| Variable | Default | Meaning |
|---|---|---|
| `NANOBPMN_HISTORY_ARCHIVE_S3_BUCKET` | (unset) | Bucket name. Selects this target. |
| `NANOBPMN_HISTORY_ARCHIVE_S3_ENDPOINT` | `https://s3.<region>.amazonaws.com` | Endpoint URL, e.g. `http://minio:9000`, `https://<account>.r2.cloudflarestorage.com`, `https://s3.<region>.backblazeb2.com`. |
| `NANOBPMN_HISTORY_ARCHIVE_S3_REGION` | `AWS_REGION`, else `us-east-1` | SigV4 signing region (R2: `auto`). |
| `NANOBPMN_HISTORY_ARCHIVE_S3_PREFIX` | `nanobpm-history` | Key prefix. |
| `NANOBPMN_HISTORY_ARCHIVE_S3_ACCESS_KEY_ID` | `AWS_ACCESS_KEY_ID` | Required. |
| `NANOBPMN_HISTORY_ARCHIVE_S3_SECRET_ACCESS_KEY` | `AWS_SECRET_ACCESS_KEY` | Required. |
| `NANOBPMN_HISTORY_ARCHIVE_S3_SESSION_TOKEN` | `AWS_SESSION_TOKEN` | Optional (temporary credentials). |
| `NANOBPMN_HISTORY_ARCHIVE_S3_PATH_STYLE` | `true` | Path-style URLs (`<endpoint>/<bucket>/<key>`); `false` for virtual-hosted style. |
| `NANOBPMN_HISTORY_ARCHIVE_S3_MAX_ATTEMPTS` | `5` | PUT attempts per object. |

A bucket without credentials, or with an invalid value, is logged as an error
at startup and ignored: it never causes history to be deleted.

Each eviction batch is split by partition key and written as one
zstd-compressed NDJSON object per key, holding the same versioned records as a
directory segment:

```
<prefix>/date=YYYY-MM-DD/processDefinitionId=<id>/p<partition>-<digest>.ndjson.zst
```

`<digest>` is the first 128 bits of the SHA-256 of the object's content, so
independent writers sharing a bucket, prefix and partition never overwrite each
other's different batches, and re-uploading identical content reuses the key.

`date` is the UTC day the instance **started**, so a record's location does not
depend on when it was evicted. Bytes of the process definition id outside
`[A-Za-z0-9_-]` are percent-escaped (`ordér` becomes `ord%C3%A9r`), the
escaping Hive-style partition discovery decodes, so distinct ids never share a
directory. A record without an id goes to `__HIVE_DEFAULT_PARTITION__`. The
Hive-style layout lets query engines prune by date and definition, for example
DuckDB:

```sql
SELECT * FROM read_json('s3://bucket/nanobpm-history/**/*.ndjson.zst',
                        hive_partitioning = true)
WHERE date = '2026-12-01' AND processDefinitionId = 'order';
```

- Every request is signed with AWS Signature V4. An object counts as
  acknowledged only after its `PUT` returned a `2xx` **and** a signed read-back
  `GET` returned the same bytes (SHA-256) and, when the store sends one, the
  same `ETag`. The node deletes a batch only once **every** object of it was
  acknowledged; a failed or mismatched read-back is retried like a failed
  `PUT`. The node needs `s3:GetObject` as well as `s3:PutObject` on the prefix.
- Transport errors, `429` and `5xx` are retried with exponential backoff
  (200 ms, doubling, capped at 5 s) up to the attempt limit, reusing the same
  key so a retry overwrites. Other statuses (a wrong bucket or credential) fail
  at once. A failed or timed-out batch is rolled back and retried on a later
  pass; objects the node already saw acknowledged are skipped, so a large
  batch makes progress across passes instead of restarting. A group whose
  records changed gets a new key, so duplicates remain possible: deduplicate on
  `instanceKey`.
- The timeout and stall behaviour below applies unchanged; keep
  `NANOBPMN_HISTORY_ARCHIVE_TIMEOUT_SECS` above the total retry time.

## Archive to nano-exporter

Set `NANOBPMN_HISTORY_ARCHIVE_ENDPOINT` to nano-exporter's archive URL (for
example `https://exporter-host:9700/archive`) to make nano-exporter the archive
target instead of a directory. If both are set, the directory wins.

- Each eviction batch is sent as `POST /archive` with the shard in
  `x-nano-partition` and the shared secret (`NANOBPMN_EXPORTER_SECRET`, the
  same one `/ingest` uses) in `x-nano-exporter-secret`. The body is NDJSON:
  the same versioned records a directory segment holds, one per line.
- nano-exporter answers `204` only after its downstream target has accepted
  every record. The node deletes the batch only on that `2xx`. Any other
  answer, a network error or a timeout rolls the eviction back, and the batch
  is retried on a later pass.
- With Elasticsearch (`NANO_EXPORTER_ES_URL`), records go to
  `NANO_EXPORTER_ES_ARCHIVE_INDEX` (default `<NANO_EXPORTER_ES_INDEX>-history`)
  with the document id `p<partition>-<instanceKey>-<digest>` (an FNV-1a 64
  digest of the record). A redelivered identical record overwrites itself, but
  differing snapshots of one instance become separate documents, so readers
  must pick the latest per `instanceKey`. nano-exporter creates the archive
  index on first use with `instanceKey` mapped as `unsigned_long` (keys exceed
  the signed `long` range) and date detection off (a date-looking business id must not pin a `date` mapping); a pre-existing index keeps its own mapping. A
  malformed batch is rejected whole with `400`.
- A batch is split into POSTs of at most
  `NANOBPMN_HISTORY_ARCHIVE_MAX_BODY_BYTES` (default 8 MiB), well under
  nano-exporter's default `NANO_EXPORTER_MAX_BODY_BYTES` (64 MiB). If you lower
  the exporter limit, set this one to the same value or less; otherwise every
  oversized POST is answered `413`, the eviction rolls back each pass and the
  history is never pruned (it is kept, not lost; the failures are counted in
  `nanobpm_history_archive_failures_total`). A single record larger than the
  exporter limit can never be archived; raise the exporter limit.
- With `NANO_EXPORTER_ARCHIVE_DIR` set, nano-exporter also writes every batch
  to that directory in the directory archive format above (one writer per
  partition; give each exporter its own directory) and answers `204` only once
  it is `fsync`ed there and, with Elasticsearch, indexed too. Without
  Elasticsearch the directory alone is the durable target. The directory is
  served read-only behind the secret: `GET /archive/files` lists its manifest
  and segment files as `[{"name","bytes"}]`, and `GET /archive/files/<name>`
  returns one. Nodes use these for cold reads. Without the directory both
  answer `501`.
- Each `POST /archive` also carries the node's archive time for the batch in
  `x-nano-archived-at-ms`. The node is the source of truth for that time (it
  compares it with its own deletion coverage), so the directory stores it, not
  the exporter's clock. A batch from an older node without the header is
  stamped with the exporter's clock, and the exporter logs a warning.
- The archive time is data, never an order. Each `POST /archive` also carries
  a per-partition generation in `x-nano-archive-generation` (`<epoch>.<seq>`).
  The node takes a fresh one before every request and never reuses one: the
  epoch is kept in `<read-model shard file>.archive-epoch` and is bumped and
  `fsync`ed at startup, before anything is sent. The exporter keeps, per
  partition, the newest generation it accepted (`.archive-generation-p<N>`,
  `fsync`ed before the batch's content). A batch whose generation is not newer
  is answered `409` with that watermark in the same header, and nothing is
  written or acknowledged. The only exception is an exact retry (same
  generation and content) of the newest batch this exporter process made
  durable. On a `409` the node moves its epoch past the watermark and
  retries, so a delayed older request never lands after a newer snapshot,
  and a new partition owner with a lower epoch catches up after one rejected
  attempt. A batch without the header (an older node) is written unordered.
- Cross-owner fencing: before its first request, and again after a `409`
  once it has re-confirmed that it still leads the partition, the node reserves a writer epoch with `POST /archive/epoch` (same
  secret and partition header; its newest local generation in
  `x-nano-archive-generation` as a floor). The exporter answers an epoch newer
  than every epoch it reserved or accepted and than the floor, records it
  durably (`.archive-epoch-p<N>`), and from then on answers `409` to every
  batch of an older epoch, even one newer than the watermark. So a request
  still in flight from an earlier owner of the partition cannot land after
  the new owner reserved its epoch. After a `409` the archive pauses (no
  epoch reservation, no write) until the node re-confirms partition
  leadership, so a deposed owner cannot out-fence the new one by reserving
  a newer epoch. An exporter without a readable directory
  answers `501` (an older one `404`), and the node keeps its local epoch.
- Bounded growth during an Elasticsearch outage: when the directory append
  succeeds but Elasticsearch fails, the node retries at a fresh generation.
  The exporter remembers, per partition, the batches it made durable whose
  content is still the newest copy of each of their instances (up to 4096,
  the most requests one eviction sends; dropped before any later write
  touching one of their instances, and on restart). A retry with the same
  content and the same time provenance moves the watermark without writing
  the content again, so a long outage, including whole retries of a split
  eviction, does not grow the archive. After an exporter restart a batch is
  written at most once more.
- If the directory is created empty while Elasticsearch is configured,
  Elasticsearch may already hold history the directory never received. The
  exporter then writes `coverage-start.json` (`{"coverageStartMs": …}`) into
  the directory and reports it in the listing's
  `x-nano-archive-coverage-start-ms` header. Cold-read hits are served as
  usual, but a get-by-key miss answers `503` (the instance may have been
  archived before the directory existed), never a definitive `404`. A
  directory that already holds archive files is left without a marker.
  Optional later step: backfill the directory from Elasticsearch (not yet
  automated), then delete `coverage-start.json` to declare it complete.
- The timeout and stall behaviour below applies unchanged.

The remote read-model exporter (`NANOBPMN_READ_EXPORTER=remote`) is
ack-gated in the same way: the journal-compaction watermark advances only once
nano-exporter has acknowledged a batch, through the contiguous acknowledged
prefix, so compaction never passes a batch that is still retryable. One
exception: a batch nano-exporter rejects permanently (a non-retryable `4xx`)
is counted as dropped and resolved, so the watermark moves past it; that loss
is visible in the server's dropped-batch counter, not silent.

### A blocked archive target

An archive write that hangs (for example on a stalled NFS mount) must not stop
the read model from reclaiming its SQLite WAL, which the same pruner thread
does. Each append therefore runs on its own thread and is bounded by
`NANOBPMN_HISTORY_ARCHIVE_TIMEOUT_SECS` (default `30`, minimum `1`):

- When an append times out, its batch is rolled back, so nothing is deleted,
  and the failure is counted in `nanobpm_history_archive_failures_total`.
- While the timed-out append is still blocked, no further batch is sent to the
  archive (backpressure: at most one append is in flight), eviction pauses, and
  `nanobpm_history_archive_stalled` is `1`. Alert on it.
- WAL checkpointing continues throughout. If the disk keeps filling,
  disk-pressure degradation takes over.
- When the blocked append returns, eviction resumes. Its batch was rolled back
  already and is archived again, so the archive may hold a duplicate.

## Send the history to nano-exporter

`NANOBPMN_HISTORY_SINK_ENDPOINT` sends the history of every instance that ended
to nano-exporter, in the order of each partition's log, soon after it ended. This
is not the archive above: an archive gets an instance when retention evicts it,
and this target also gets later changes and deletions. The contract is in
[ADR 0075, section 4](adr/0075-hot-and-history-read-stores.md#4-external-sink-contract).

1. Start nano-exporter with `NANO_EXPORTER_HISTORY_DIR` set to a directory on
   disk. It keeps one SQLite database there, `history.sqlite`, for all partitions.
2. Set this on **every** node, and restart them one at a time:

   ```bash
   NANOBPMN_HISTORY_SINK_ENDPOINT=http://localhost:9700
   NANOBPMN_EXPORTER_SECRET=change-me
   ```

The endpoint is the base URL, without a path such as `/ingest`.

- A cluster also needs `NANOBPMN_READ_MODEL_REPLICAS=voters`, because every node
  must be able to go on sending. The node refuses to start without it, with
  `NANOBPMN_READ_EXPORTER=remote` or with `NANOBPMN_HISTORY_SPLIT=1`.
- History from before you set it is sent too, in the background. This goes on
  where it stopped after a restart.
- The engine never waits for the target. While the target is away, unsent records
  stay in the read model. On a single node, retention keeps every instance the
  target has not confirmed, in all modes, so the read model can exceed its budget.
- A single node that [grows to three](runbook-cluster.md#grow-a-single-node-to-three)
  goes on in the same target.
- A record the target refuses stops that partition. Nothing is skipped. The log
  has the reason: usually nano-exporter is older than the nodes, so upgrade it. To
  start over, give nano-exporter an empty directory: it gets all history that the
  nodes still have, and counts a gap.
- In a cluster, an instance that only the orphan sweep ended (one the engine no
  longer knows) is not sent.
- The target is as durable as its disk. If it is lost, what the nodes deleted after
  it confirmed it is lost too. Back it up.

| Metric, per partition | Meaning |
|---|---|
| `nanobpm_history_sink_leading` | `1` on the node that sends |
| `nanobpm_history_sink_entries_behind` | Log entries the target does not have yet. Alert when it keeps growing. |
| `nanobpm_history_sink_backfill_complete` | `1` once the target has the history from before |
| `nanobpm_history_sink_gaps` | Ranges the target never got in order. **Alert above 0**: its history may be incomplete. |
| `nanobpm_history_sink_orphan_patches` | Changes of instances the target does not have. Alert above 0. |
| `nanobpm_history_sink_stalled` | `1` while the last attempt failed. The log has the reason. |

## Where the history is stored

`NANOBPMN_HISTORY_STORE` chooses the store that searches read. Only `sqlite`, the
default, is available. Any other value stops startup with an error.

SQLite history is stored **per node**. A cluster's node says at startup what that
means: with `NANOBPMN_READ_MODEL_REPLICAS=voters` every node has all of it and
needs disk space for all of it, otherwise only a partition's owner has the
history of that partition. If a node misses history, its log names the partitions
and `GET /health` lists them as `incompleteHistoryPartitions`. The field is absent
when nothing is missing, and it does not change the health status.

## Archived correlation history GC

Correlation history (`correlated_message_subscriptions`) is written through to
each shard's terminal archive, because for an instance evicted below the
snapshot floor the archive is its only copy. A background GC
(`NANOBPMN_CORRELATION_GC_INTERVAL_SECS`, default `300`, `0` disables) removes
an archived row only once its instance is **provably** gone: the instance's
owning shard holds it neither live nor in its archive, and has already
projected a newer instance of the same partition (so projection lag, a journal
replay or a reseed in progress never qualifies). Rows whose owning partition
is not hosted on this node are kept. Once the owner proves an instance gone
(for example after its history was deleted on the owning shard), the GC removes
**both** copies of its correlation rows on the message shard: the live row
first, then the archived row (#2645). Otherwise the surviving live row would
keep the archived copy forever and a below-floor recovery would restore it.
Rows of an instance whose process instance the shard itself still holds live
are never deleted. The scan covers keys from the live store and from the
archive, so a cleanup interrupted between the two stores finishes on a later
pass. Each pass examines at most 512 instances per shard.

A completed instance is queued for the terminal archive in the same
transaction that projects its completion, so the queue survives a crash. One
worker thread per shard copies the queue in bounded steps, so the exporter never
does (#4495). The worker wakes at startup and whenever something is queued, and
between steps a waiting batch goes first. Each step costs an archive fsync, so
the worker waits until a full step (64 instances) is pending, 64 batches have
passed, or no batch has arrived for 250 ms; then it drains the whole queue,
whatever its size. While more batches wait, up to 4096 instances stay queued,
and beyond that one step runs per batch (#4534). A failed step is retried after
1 s, then at growing intervals of up to 60 s.
An instance that is already archived and changes is archived again. If that takes
several steps, its new rows are staged beside the archived ones and replace them
only once all are there, so a rebuild at any point restores the older or the
newer version whole, never a mix (#4494).

Back up and restore the archive together with its read model. If only the
archive is restored from an older backup, the shard finds it behind the read
model, evicts nothing against it, and archives every completed instance that
the read model still holds again (#4507). What the backup lacks of instances
that were already evicted is lost: the archive was their only copy.

Queued instances stay in the read model and remain searchable. A rebuild that
wipes the read model archives them first. If it cannot, the rebuild stops,
except when an incompatible old schema makes them unreadable: then it continues
and logs how many were not archived.

"Not in its archive" only proves the instance is gone because eviction is
gated on the terminal archive: the capture is deferred and best-effort, so
the pruner keeps live any terminal instance the archive still does not hold (or
every candidate, if the archive cannot be read). With a fixed count, the
exporter prunes again once the worker has archived them. A persistently failing archive therefore stops
eviction rather than letting the GC delete an instance's last history.
A below-floor reseed likewise archives every terminal instance before it wipes
the live tables, and fails if it cannot.

Archives written before this gate existed may lack instances an older binary
pruned unarchived. So the first time a binary with the GC opens an archive, it
records a per-partition floor: the highest instance key with archived
correlation history. The GC never deletes rows at or below that floor, and
deletes nothing if no floor was recorded.

## Observability (Prometheus)

| Metric | Meaning |
|---|---|
| `nanobpm_history_retention_mode{mode}` | `1` on the active mode (`off`, `archive`, `drop` or `fixed`) |
| `nanobpm_history_storage_bytes{kind}` | `read_model` (at startup; with its separate history files), `terminal_archive` (at startup; the never-pruned #831 terminal-audit archive, #2274), `budget`, `disk_free`, `reserve` |
| `nanobpm_history_evicted_instances_total{mode}` | Evicted instances: `archive` (archived first) or `drop` (deleted without an archive) |
| `nanobpm_history_age_evicted_instances_total{mode}` | Instances removed only because of [the age limit](#age-limit), with the same modes. Unlike the metric above it also counts the records of the old terminal archive. |
| `nanobpm_history_archive_failures_total` | Batches the archive did not acknowledge. These were rolled back, so nothing was deleted. |
| `nanobpm_history_archive_stalled` | `1` while an archive append has outlived its timeout and is still blocked |
| `nanobpm_history_archive_last_success_timestamp_seconds` | Time of the last acknowledged archive batch. Archive lag is now minus this value. |
| `nanobpm_history_archive_lag_seconds{partition}` | Seconds since the partition's archive last acknowledged a batch while its evictions fail or stall; `0` while it keeps up. Alert when it grows. |
| `nanobpm_projection_latency_seconds{partition}` | Histogram: time from a command's events being queued for projection to being searchable in the partition's read model. Compare partitions; a higher tail on one means its projection is held up, for example by eviction (#4571). A stall shows once the delayed batch is projected. Not reported with `NANOBPMN_READ_EXPORTER=remote`, where the node does not see when the target makes events searchable. |
| `nanobpm_projection_stage_seconds{partition,stage}` | Histogram: time one exported batch spent in each projection stage: `queue` (queued until the exporter took it), `trace_ingest`, `lock_wait` (the shard's write lock and connection), `apply`, `commit` (including any WAL auto-checkpoint), `after` (archive retractions and correlation write-through), `capture` (one archive step of the shard's capture worker, which runs beside the exporter, #4495) and `prune`. When `nanobpm_projection_latency_seconds` grows on one partition, the stage whose sum grows names the cause (#4571). |
| `nanobpm_projection_batch_events{partition}` | Histogram: events per projected batch |
| `nanobpm_read_model_wal_bytes{partition,file}` | Size of the partition's read-model (`file="read_model"`) and terminal-archive (`file="archive"`) WAL after the last batch. A WAL that only grows means readers keep it from being reset. |
| `nanobpm_history_waiting_instances{partition}` | Completed instances that are still in the read model and have not moved to its [separate history files](#separate-history-files-switched-off). Only reported with `NANOBPMN_HISTORY_SPLIT=1`. Alert when it keeps growing. |
| `nanobpm_history_archive_retries_total` | Object-storage PUTs retried after a transient failure |
| `nanobpm_history_archive_uploaded_bytes_total` | Compressed bytes acknowledged by object storage |
| `nanobpm_disk_pressure_degraded` | `1` while new process instances are rejected for disk pressure |
| `nanobpm_disk_pressure_unmeasurable` | `1` while no protected volume can be measured, so the rail fails open |

### Projection memory per shard

The projection connection of each open read-model shard has a page cache of up
to 64 MiB (`NANOBPMN_READ_CACHE_KIB`, in KiB). SQLite fills it as pages are
used, so a small store does not use the maximum. The connection that captures
completed instances adds up to 16 MiB for the terminal archive. Statement
journals of both connections stay in memory. If the cache is much smaller than
the index pages the projection keeps touching, each event re-reads pages and
costs more as the store grows (#4571).

### Reading the archive back

Each record carries a `format` version (currently `1`). The read model keeps a
decoder for every format it has ever written (`decode_archive_record`), and a
frozen fixture per format pins that older records stay readable.
`history_archive::read_segment` streams a segment line by line (memory is bounded
by the per-record cap, not the segment size). It reports and skips corrupt or
unknown-format records and a torn gzip tail in its `ReadReport`, and does not fail on them.

Eviction streams records to the archive in sub-batches of at most 4 MiB. Archive
I/O runs on the pruner thread *outside* the write lock that the projection
(exporter) takes, so a slow archive only slows pruning. Disk-pressure shedding
bounds the history that accumulates meanwhile. The lock is held only for the
short delete transaction.

## Cold jobs of live instances

Completed and canceled jobs leave the hot `jobs` table once they ended more
than `NANOBPMN_COLD_JOB_RETENTION_SECS` ago (default `3600`), even while their
instance is still running: a background task
(`NANOBPMN_COLD_JOB_INTERVAL_SECS`, default `60`, `0` disables) moves them to
the `jobs_cold` table of the same shard in short batches of at most 1000 jobs.
Every job read, including `POST /v2/jobs/search` with its cursors and
`totalItems`, reads both tables, so results do not change; open-job reads and
their indexes no longer carry the completed history. Failed and errored jobs
stay hot (they can still be retried). Cold jobs are deleted and archived with
their instance like every other history row.

The archiver pauses between batches for at least as long as each batch took,
so reads on the shard get its connection between batches. The pause is
capped at 2 s, so a batch that takes longer than 2 s gives the archiver more
than half of the shard's connection. A pass moves at most 100 batches
(100,000 jobs) per shard and the next pass starts one interval after it ends,
so a backlog drains at less than 100,000 jobs per shard per interval; see
[the cold-job backlog guide](upgrading/cold-job-backlog.md) for the
estimate. After an upgrade
that adds `jobs_cold` to a store with a large job history, the first move can
take many passes and reads may be slower until it ends; the log has one line
when such a backlog move starts and one, with the row count, when it ends.
Set `NANOBPMN_COLD_JOB_INTERVAL_SECS=0` to postpone it to a quiet time.
