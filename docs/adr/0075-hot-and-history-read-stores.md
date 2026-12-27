# ADR 0075 — Split the read model into a hot store and a history store, with an external history sink

Status: **Proposed**
Date: 2026-12-27
Relates to: issue https://github.com/nanobpm/nano-bpm/issues/4557 (this decision); ADR 0073
(`0073-declarative-read-model-query-layer.md`), ADR 0074
(`0074-standby-catch-up-and-planned-go-live.md`), ADR 0066 (`0066-replication-model.md`), ADR 0012
(`0012-decoupling-terminal-state-from-exporter-lag.md`), ADR 0003 (write-path durability tiers);
`docs/history-retention.md`; `docs/design/fused-history-view.md`.

Code references are to `main` at `27dfc46b`. Claims marked **(open)** were not verified while writing
this ADR. The slice that depends on one must settle it first.

## Summary

| Question | Decision |
|---|---|
| Hand-off point | On terminal state, in paced batches, with no grace timer. A sequence number committed in the hot store decides which store owns an instance. |
| Local format | SQLite files per partition, rotated into buckets. Retention drops whole files. |
| Existing formats | The terminal archive and `jobs_cold` are absorbed. NDJSON becomes the export record only. |
| Queries | Always local by default. Both stores run the same compiled query, and the pages are merged. |
| External sink | nano-exporter, one versioned record per instance, cumulative acknowledgement by position. |
| Sink replication | The acknowledgement can wait for N replicas of the target. |
| Replicating our SQLite files | Rejected. |
| Raft | Leader-only by default. With a sink and quorum replication, every voter projects. |

## Context

Each partition's read model is one SQLite database. Active and completed instances share its tables,
indexes and WAL. Active rows change constantly. Completed rows rarely change and only accumulate.

### What the measurements show

The issue cites a drain that slows as history grows, and three supporting references. Checked against
their sources, all three references concern a **different database**, the engine's variable spill
(`var-spill.sqlite`):

- The 14.6 GiB WAL was `var-spill.sqlite-wal`
  (https://github.com/nanobpm/nano-bpm/issues/3188, tracked in
  https://github.com/nanobpm/nano-bpm/issues/4047). https://github.com/nanobpm/nano-bpm/pull/4345
  bounded it.
- The 59% of CPU in `walFindFrame` was "all of it on varspill reads" (the same issue). It fell to 4.4%
  after https://github.com/nanobpm/nano-bpm/pull/4040.
- https://github.com/nanobpm/nano-bpm/issues/4409 is also about the variable spill.

This split does not touch the variable spill, so it must not be justified by those numbers or expected
to improve them. What does support it:

- After the spill fix, the read-model exporter thread took 34% of samples in the steady drain window.
- Terminal capture slowed the exporter enough for search to fall behind at 300 creates/s
  (https://github.com/nanobpm/nano-bpm/issues/4534).
- Completed jobs already had to be moved out of the `jobs` indexes (`jobs_cold`,
  https://github.com/nanobpm/nano-bpm/issues/3979).
- Retention deletes completed instances row by row, on the write lock projection needs.

How much drain the split recovers is **(open)**. Slice 1 measures it before the split becomes the
default (see *Slices*).

### Completed history is stored in several places today

| Copy | Contents | Weakness |
|---|---|---|
| `read-model.sqlite` | Everything | Mixed with active rows |
| `jobs_cold` table | Old finished jobs | Same file and WAL as the active rows |
| `read-model.terminal-archive.sqlite` | Terminal instances and seven dependent tables (`TERMINAL_ARCHIVE_DEP_TABLES`) | No jobs, element instances or incidents. Never pruned |
| NDJSON segments, S3 objects or nano-exporter | Full record of each evicted instance | Search does not read it |
| `.ndjson.gz.sqlite` sidecars | Index over the NDJSON segments | Exists only to make NDJSON readable |

### How Camunda does it

Zeebe's RocksDB holds runtime state only. Exporters stream records to a secondary store
(Elasticsearch/OpenSearch, or an RDBMS since 8.8), which serves all queries. An archiver moves
completed instances into dated indices with lifecycle retention. Nano keeps its queries local because
it ships as one binary.

## Decision

### 1. Hand-off: on terminal state, owned by a committed sequence number

**When.** An instance becomes eligible once the projection has applied its terminal event. Today's
eviction rule applies (`evictable_terminal_predicate`): a retirement the orphan sweep only inferred
stays hot until it is settled. There is no grace window. Queries read both stores, so a recently
completed instance needs no special residence, and a timer would only keep the hot store larger.
"Recently completed" therefore means "waiting for the mover".

The mover reuses the pacing of today's terminal capture
(https://github.com/nanobpm/nano-bpm/issues/4534): bounded batches, held back while the exporter is
busy, with a cap on the queue. It replaces that capture, so each instance is still copied once.

**Unit.** One process instance with all its rows from `PROCESS_INSTANCE_HISTORY_TABLES`. That list stays
the single definition of what belongs to an instance. A called child moves independently of its parent.
Its root and parent keys are resolved and stored in the record at hand-off, because the parent chain may
later span both stores.

**Why not one transaction.** SQLite does not commit atomically across attached files in WAL mode if the
host crashes, so `ATTACH` plus one `COMMIT` can lose or duplicate an instance.

**Protocol.** One mover per partition numbers its batches `seq = 1, 2, 3…`. Every history row carries its
batch's `seq`. The hot store's `meta` table holds `handed_off_seq`, the last batch history owns.

1. Delete any history rows with `seq > handed_off_seq`, left by a crash.
2. Copy batch `n = handed_off_seq + 1` into the history store and commit with `synchronous=FULL`.
3. In **one hot transaction**, check that the instances did not change since the copy, delete their rows
   and set `handed_off_seq = n`. If one changed, roll back and repeat from step 1.

**Read rule.** A query opens its hot snapshot first and reads `handed_off_seq = c` from it. It then opens
its history snapshot and ignores rows with `seq > c`.

| Instance's batch, as the hot snapshot sees it | Hot | History | Result |
|---|---|---|---|
| Not copied yet | present | absent | once, from hot |
| Copied, step 3 not committed | present | present, `seq > c` | once, from hot |
| Copied after the hot snapshot opened | present | present, `seq > c` | once, from hot |
| Step 3 committed | absent | present, `seq <= c` | once, from history |

So no instance is missing or duplicated for a query, including across a crash. The order of the two
snapshots matters: history first could miss a batch that commits between them. If the hot commit is lost
in a power failure, the delete and `handed_off_seq` are lost together, and step 1 repairs it.

The mover's decision (what to discard, copy or commit from `c` and the stored `seq`) is a pure kernel as
`AGENTS.md` describes, with an exhaustive test over every interleaving of the steps, a crash and a read.

**Changes after hand-off.** Terminal instances are not strictly immutable: a late `VariablesUpdated` can
still project onto one. Such an event amends the history row and increments its `revision`. The history
commit comes first and the hot export cursor second, so a crash replays an idempotent amendment.

**Explicit deletion.** The deletion tombstone commits in the hot store first and hides the instance at
once. The history rows are then deleted, and the tombstone is kept until that delete and any sink
delete (section 4) are acknowledged.

**Rebuilds.** A wipe or reseed of the hot store never touches the history store. Before a wipe, the mover
drains the terminal queue. If it cannot, the wipe stops, as it does today when terminal capture fails.
After a wipe, `handed_off_seq` is reset to the highest `seq` in history, because that may be the only
copy, and the rebuild skips instances history already holds.

**What stays hot.** Definitions, open messages, batch operations, standalone decision evaluations and
audit entries with no instance. They grow too, but they need their own retention rule and are not part of
this decision. Correlation history is stored on the message's partition. It moves to that partition's
history store and expires with its bucket, which replaces the correlation GC.

### 2. Local history store: bucketed SQLite

Each partition has its own history files: `history.p<N>.<bucket>.sqlite`, next to its shard. They use the
read model's schema, migrations, row mappers and index declarations.

**Buckets.** Instances are written to the newest bucket in hand-off order. A bucket is sealed when it
reaches 1/16 of the partition's history budget or is 30 days old. Both numbers are starting values that
slice 1 may tune. A catalogue in the hot store records each bucket's range of keys, end dates and
positions, so queries can skip buckets.

Buckets follow hand-off order rather than exact end date, so late hand-offs never reopen a sealed file.
Amendments and explicit deletions may still write to one.

**Retention.** Retention removes the oldest bucket: first its catalogue entry, in the hot store, then the
file. A query that already opened the file finishes on it. One that finds a
listed file missing treats that bucket as expired. The modes keep their meaning:

| Mode | A sealed bucket is dropped when |
|---|---|
| `off` | never |
| `archive` | over budget **and** the sink acknowledged every record in it |
| `drop` | over budget |
| fixed cap | the newer buckets alone hold at least `n` instances |

Retention becomes coarser: up to one bucket more than the budget or cap can be kept. The budget now
covers the hot store and all history, including what the terminal archive used today without a limit.

**Why not Parquet locally:**

| | SQLite buckets | Parquet segments |
|---|---|---|
| Lookup by key | Index seek | Row-group scan, or a separate index |
| Camunda filters, sorts and cursors | The ADR 0073 compiler, unchanged | A second query engine to keep in parity |
| Late change or explicit delete | One row | Rewrite the segment |
| Large analytical scans | Slower | Much faster, and smaller on disk |
| Dependencies | None new | Arrow/Parquet or DuckDB in the server |

Search parity needs the first three rows. Parquet's strength is analytics, so it is a sink target
(section 4). This matches the earlier choice of SQLite for sealed segments
(https://github.com/nanobpm/nano-bpm/issues/2677).

**One local format, one export format:**

- `read-model.terminal-archive.sqlite` is **replaced**. The history store does its job (surviving a wipe)
  with the complete instance instead of a subset.
- `jobs_cold` stays for finished jobs of instances that are **still running**. They belong to an active
  instance and cannot move. When the instance ends, they join its record as `jobs`.
- NDJSON is no longer a store. It is the export record, and the directory and S3 targets become sinks
  for it.
- Existing NDJSON archives stay readable through `history_cold.rs` until the operator removes them. No new
  sidecars are written. The cold-read path is removed once the local store is the default and a release
  has announced it.

### 3. Query routing and merge

**Routing.** Each resource declares which states can exist in history. The router derives its choice from
that declaration, not from per-handler code.

| Query | Reads |
|---|---|
| Process instances, `ACTIVE` | Hot |
| Process instances, `COMPLETED` or `TERMINATED` | Both (the hot store may hold instances waiting for the mover) |
| No state filter | Both |
| Jobs, variables, element instances and other dependents | Both, unless a filter allows only states history cannot hold |
| By key | Hot, then the buckets whose key range matches |

**Merge.** The gateway already merges pages from several shards as if they were one table
(`merge_key_pages`). Hot and each bucket become further sources for the same function:

1. Every source runs the same compiled `QuerySpec` with the same cursor and a limit of `limit + 1`.
2. The pages are merged by the full sort key, with the entity key as the final tie-breaker.
3. The first `limit` rows are returned.

A source is skipped when its catalogue range cannot match. For key and end-date sorts, buckets are opened
in range order only until the page is full. Other sorts read every bucket, which is why the number of
buckets is bounded. Buckets are separate connections, not `ATTACH`ed, because SQLite attaches at most 10
databases by default.

**Cursors.** The REST cursor carries only the entity key. The query reads that row's sort values
(`cursor_sort_values`) and seeks from them. With the split, the router resolves the row **once**, across
both stores under the same `c`, and passes the same values to every source. The cursor never names a
store or bucket, so an instance that moves between two page requests keeps its place. If the row's bucket
was dropped in between, the cursor behaves as it does today for an evicted instance. `searchBefore` runs
the reversed order in every source and reverses the merged page.

**Totals.** `totalItems` is the sum over the sources, using the same `c`. If any source stops at its
bound, the result is a lower bound with `hasMoreTotalItems: true`, as today.

**Unsupported shapes.** Some filters still fall back to an in-memory matcher that loads whole tables. A
route may span history only through the ADR 0073 layer, or with the fallback reading both stores at
today's cost. A source that exceeds its `RowBudget` fails the query. The merge never returns a page that
silently omits a store.

**Parity tests.** Slice 2 delivers all three:

1. **Placement test.** The same data is loaded into one store and into the split. Every search route, with
   its filters, sorts, cursors and totals, must answer identically for every placement of instances
   (hot, mid-hand-off, history, several buckets). The single store is the oracle.
2. **Race test.** Pages are read while the mover runs. Walking all pages returns each unchanged instance
   exactly once.
3. **Camunda test.** Search scenarios over a mix of active, completed and terminated instances join
   `formal/parity/runtime` and run against a live Camunda. Today its Nano side is the in-process
   `TestEngine`, which has no split, so this needs a backend that drives the real server over REST.

In-memory stores (no data directory, `engine-wasm`) stay unsplit.

### 4. External sink contract

**Record.** Append-only NDJSON in two kinds. `instance` carries the whole instance, and `delete` carries
an explicit user deletion.

| Field | Meaning |
|---|---|
| `format` | Record version. Readers keep a decoder for every version ever written, as today |
| `kind` | `instance` or `delete` |
| `clusterId`, `partition`, `instanceKey` | Identity |
| `position` | Position in the partition's replicated log of the event that produced this record |
| `revision` | `1` at hand-off. Higher after a late change |
| `tables` | The instance's rows (`instance` only) |

There is one current record per instance. A higher revision replaces the lower one. Without `delete`,
data a user removed would survive in the sink. **Retention never sends a `delete`**: dropping a local
bucket leaves the sink's copy alone.

**When it is sent.** Once the instance is handed off, not when it is evicted. The sink therefore follows
completion closely, and dropping a bucket later needs no further I/O.

**Position.** `(lineage epoch, log index, event ordinal)`, compared in that order. The log index is the
Raft index, or the partition's journal position without Raft. The epoch rises when a promotion or
adoption starts a new log. A node-local value such as `seq` is not usable: another replica would number
its batches differently.

**Acknowledgement.** Batches go in position order. The sink answers with two cumulative positions:

- `accepted`: received, so the node need not resend it.
- `acked`: durable to the configured level. **Only this allows the node to delete anything.**

Keeping them apart lets an acknowledgement wait for replicas (section 5) without holding a request open.
The node asks for both positions at startup and after a leader change, and then continues from there.

**Deduplication and fencing.** The sink stores its position per partition in the same transaction as the
records, and skips positions it already has. Writes are upserts on `(clusterId, partition, instanceKey)`
that apply only if `(position, revision)` is newer. A deleted instance leaves a marker so that a late
resend cannot restore it. Only the partition leader sends. An epoch reservation answers a deposed
leader's requests with `409`, reusing today's `/archive/epoch` mechanism.

A target that cannot store the position atomically with the data, such as Parquet on S3, writes
content-addressed files and commits them with a manifest that holds the position.

**Permanent rejection.** `/ingest` counts a batch rejected with a `4xx` as dropped and moves on. The
history sink must not: the position stops, nothing after it is acknowledged, and an alert metric is
raised. An operator can skip the record explicitly, and that is logged.

**Targets.** nano-exporter owns every adapter, so the server gains no database client: Postgres first,
then Parquet on S3 (readable with DuckDB), then Elasticsearch/OpenSearch and ClickHouse. The existing
`/archive` endpoint stays for older nodes during the transition. `/ingest` is unchanged: it carries raw
events. A node in `remote` mode has no local read model and so produces no history records.

**Queries when history is external:**

- **Active instances are always served locally**, never from the target. Camunda serves every query from
  secondary storage. For Nano that would make the target's availability and lag part of every read, and
  would bring back a required external database.
- **Completed instances are served locally while their bucket is retained.** With a sink, that is a cache
  whose size the operator sets.
- **Older instances are not served by default.** Search and get-by-key behave as in Camunda after its
  retention has deleted an instance. Operators query the target directly.
- **Proxying is opt-in, for targets that can run the search contract.** Postgres is the only one planned.
  nano-exporter compiles the same resource declarations to Postgres SQL and becomes one more merge
  source. Dropped buckets define a position floor: below it the target answers, at or above it the local
  store does, so nothing appears twice. If the target is unreachable, a query that needs it fails with
  `503`. It never returns a partial page. Pending deletion tombstones are applied to its rows.

### 5. Database replication: rejected for our files, supported behind the sink

**Rejected: replicating the engine's own SQLite files.**

- Litestream and LiteFS copy every page change, so they ship the hot store's churn. The result is a
  backup of the current state, not a history store.
- Deletes propagate. When retention prunes locally, the replica loses the same rows.
- Postgres logical replication with a publication limited to inserts and updates would avoid that, but
  only if the read model ran on Postgres. That gives up the single binary.

**Supported: replication of the sink's target.** The target database is where durability across regions,
disaster recovery and read scaling belong. Camunda's RDBMS secondary storage works this way: its exporter
acknowledges a position only when enough replicas have the write, so log compaction waits for replication
([operator input](https://github.com/nanobpm/nano-bpm/issues/4557#issuecomment-8108931028)). Nano adopts
that contract in nano-exporter:

| Setting (Camunda's name) | Meaning in nano-exporter | Default |
|---|---|---|
| `minSyncReplicas` | Replicas that must have a position before it is `acked` | `0` (primary commit is enough) |
| `maxLag` | Replica lag that counts as unhealthy | unset |
| `pauseOnMaxLagExceeded` | Stop accepting batches while lag exceeds `maxLag` | `false` |
| `pollingInterval` | How often replica progress is read | set in slice 3 |

- Progress is measured by log position (LSN) where the target exposes it. A time-based delay is a weaker
  option for targets that do not, and must be chosen explicitly.
- `maxLag` never causes an early acknowledgement. It only raises an alert and, if configured, pauses.
- While acknowledgements wait, nothing is deleted locally. History accumulates, and disk-pressure
  degradation rejects new instances before the disk fills.
- With `minSyncReplicas: 0`, losing the primary can lose history that the node has already deleted. The
  documentation must say so.
- When the target has replicas, **a replica serves the proxied historical reads**, not the primary and not
  the engine. The position floor then advances only to what that replica has applied, and a bucket is
  dropped only below it, so an instance never vanishes between the two.

### 6. Defaults and migration

A fresh install is one binary with a local history store and no external dependency. Retention mode
defaults do not change.

Migration is a one-off move in the background, by the normal mover, while the node serves:

1. Finish any interrupted archive recovery (`replay_terminal_archive`), so the hot store is complete.
2. Hand off the existing terminal instances in batches, oldest first. Search is correct throughout,
   because the read rule holds at every step.
3. Carry over what only the terminal archive holds: correlation history, and instances that retention
   had already evicted. The latter lack jobs and element instances and are not searchable today. They go
   into the oldest bucket marked `partial`, stay out of search results, and expire with it.
4. Delete the terminal archive once everything is copied and synced.

Replay is not the primary path: the journal is compacted, so it cannot rebuild old history. Each step
resumes after a restart. Progress is logged at start, at intervals (instances moved, remaining, rate) and
at the end, and exposed as a metric. The move needs free space for about one batch plus one bucket,
since freed hot pages are reused. The hot file does not shrink without a `VACUUM`, which stays manual.

**Downgrade.** An older binary does not refuse a newer read model. `ensure_schema_on` migrates any version
other than its own and keeps the higher version number, so it would open the split store and show no
history. A released binary cannot be fixed afterwards, so the refusal of a newer schema version must ship
in a release **before** the one that turns the split on. Downgrading further back than that needs a
backup, and the release notes must say so.

### 7. Raft

**Today.** Only a partition's owner projects a read model. Followers apply the log to a replica engine and
evict terminal instances themselves (`raft_bootstrap`). A promoted observer builds an in-memory shard from
engine state.

**Constraint.** Engine state does not contain finished element instances, taken flows or past variables.
A new leader therefore cannot build a complete record for an instance that was running, or not yet
acknowledged, at the failover. Zeebe avoids this by streaming every record as it happens. One record per
instance needs the projection to exist before the failover.

**Decision:**

| Configuration | Who projects and keeps history | After a leader change |
|---|---|---|
| No sink (default) | The owner only, as today | Local history is not highly available. It returns with the owner |
| Sink, quorum replication | **Every voter** projects its own hot and history stores. Only the leader sends | The new leader reads the sink's position and continues |
| Sink, `leader-durable` | The owner only | No guarantee for unacknowledged history, matching that tier's durability |

In the second case:

- The leader replicates the `acked` position through the Raft log. A follower may drop a bucket only below
  it. A follower's stale value is safe, because it only causes a resend.
- A new leader first applies all committed entries and projects them, reserves an epoch, reads the sink's
  position and resumes. The sink discards what it already has.
- A voter that rejoins through a snapshot lacks history for the gap. It must copy a peer's hot and history
  stores, reusing ADR 0074's base copy. Until then it may lead but must not export, and an alert metric
  shows it.
- Observers keep no history and never export. After a promotion they are subject to
  https://github.com/nanobpm/nano-bpm/issues/4381.

The cost is projection on every voter, roughly RF times the read-model CPU and disk writes. It is paid
only when a sink is configured.

**Prerequisite: deterministic projection.** Two replicas must produce the same record for the same
position. They do not today: the projector stamps `endDate` from its own wall clock (ADR 0074, section 3).
The time must come from the replicated entry. Whether locally minted values such as variable keys are
also identical is **(open)**. Slice 3 must compare records from two replicas byte for byte.

## Consequences

**Better**

- The hot store's size follows active work, not completed history.
- Retention drops files instead of deleting rows under the projection's write lock.
- Completed history has one local format, and a wipe no longer loses jobs and element instances.
- One contract covers every external target, and adding one does not change the server.
- Sink durability can be raised to match a multi-region database without changing the engine.

**Worse**

- Searches without a state filter read several files. Their cost grows with the number of buckets.
- Each completion now costs a delete in the hot store soon after the copy, where today that delete waits
  for retention. If the mover cannot keep up during a drain, the hot store grows until it catches up.
- Retention is less precise, by up to one bucket.
- Reading a consistent result now depends on the snapshot order in section 1. All reads must go through
  one helper that enforces it, and a guard test must reject a direct open of a history file.
- Downgrading past the release that added the refusal needs a backup.
- With a sink and quorum replication, followers do much more work.

## Alternatives considered

- **Hand-off after a grace window.** Rejected: it keeps the hot store larger and makes no query simpler.
- **Copy at completion, but switch ownership later.** Rejected: queries would have to skip a whole window
  of not-yet-owned history rows instead of one batch.
- **One history file per partition, without buckets.** Simpler to query, but retention would delete rows
  again and the file would never shrink.
- **Keep the terminal archive next to the history store.** Rejected: a second copy of the same history
  that can drift.
- **Serve everything from an external database, as Camunda does.** Rejected as a default: it needs a
  second system to run at all.
- **Stream raw events to the sink and build instances there.** This is what `/ingest` does. It avoids
  projection on followers, but every target would need its own copy of the projector.

## Slices

To be filed in the milestone **after this ADR is accepted**, in this order:

1. **Local split.** Mover, buckets, retention by file and migration. The downgrade refusal ships
   first, one release ahead. The split lands
   **switched off**, because search would miss completed instances until slice 2. Acceptance:
   - crash and interleaving tests for section 1;
   - a deterministic ratchet: hot-store pages, and pages written per completion, do not grow with the
     number of completed instances;
   - drain at 150k, 600k and 750k compared with the previous build in at least three runs each, since
     identical runs vary by 20–30%. The result is reported even if there is no gain.
2. **Query routing and merge**, with the three parity suites. The split becomes the default here, if
   slice 1's drain numbers show no regression.
3. **Sink contract in nano-exporter.** Records, positions, fencing, `accepted`/`acked`, the replication
   gate, deterministic projection and projection on voters. Tested with a leader change during export.
4. **Postgres target**, including replica progress by LSN and the opt-in query proxy.
5. **Parquet target** on S3-compatible storage.

## Open questions

- How much drain improves. If slice 1 shows no gain, the case for the split rests on retention cost, disk
  use and the sink.
- Bucket size and age limits, to be tuned with slice 2's search latency.
- Whether an instance that completes on an interim leader reaches the returning owner's read model today.
  Followers do not project, so there may already be a gap. Slice 3 needs a test for it.
- How a settled orphan-sweep retirement gets a `position`, since no event produced it and replicas may
  settle it at different times.
- How standalone decision evaluations and audit entries without an instance should be retained.
