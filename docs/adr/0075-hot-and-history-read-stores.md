# ADR 0075 — Split the read model into a hot store and a history store, with an external history sink

Status: **Accepted**
Date: 2026-12-27
Relates to: issue https://github.com/nanobpm/nano-bpm/issues/4557 (this decision); ADR 0073
(`0073-declarative-read-model-query-layer.md`), ADR 0074 (`0074-standby-catch-up-and-planned-go-live.md`), ADR 0066
(`0066-replication-model.md`), ADR 0012 (`0012-decoupling-terminal-state-from-exporter-lag.md`), ADR 0003 (write-path
durability tiers); `docs/history-retention.md`; `docs/design/fused-history-view.md`.

Code references are to `main` at `27dfc46b`. Claims marked **(open)** were not verified while writing this ADR.

**Scope.** This ADR records what was decided, why, and which guarantees must hold: the numbered invariants (H, L, Q, S,
P). How a guarantee is implemented belongs to the slice that owns it, where code and tests can settle it.

## Summary

| Question | Decision |
|---|---|
| 1. Hand-off point | On terminal state, in paced batches, with no grace timer. A sequence number committed in the hot store decides which store owns an instance. |
| 2. Local store | One history interface with two implementations: embedded SQLite (the default, per node) and Postgres (shared, later). SQLite files per partition, rotated into buckets. Retention drops whole files. One history format replaces the terminal archive. NDJSON is only the export record. |
| 3. Queries | Always local by default. Both stores run the same compiled query, and the pages are merged. |
| 4. External history | Stores Nano searches are built into the server and chosen by config: embedded SQLite (default) or Postgres. Export-only targets (Elasticsearch, Parquet, custom) go through nano-exporter. Both take the same versioned records, sent by the leader in log order from a durable outbox, with cumulative acknowledgement. |
| 5. Database replication | Rejected for our SQLite files. Supported for the sink's target: the acknowledgement can wait for N replicas. |
| 6. Defaults | One binary, local history, no external dependency. Only the configured store starts, and an unknown one stops startup. Migration is a one-off background move. |
| 7. Raft | Every voter projects. With SQLite history each keeps the full history, with shared history only what is not acknowledged yet. Only the leader sends. |

## Context

Each partition's read model is one SQLite database. Active and completed instances share its tables, indexes and WAL.
Active rows change constantly. Completed rows rarely change and only accumulate.

### What the measurements show

The issue cites three references for a drain that slows as history grows. Checked against their sources, all three
concern a **different database**, the engine's variable spill (`var-spill.sqlite`):

- The 14.6 GiB WAL was `var-spill.sqlite-wal` (https://github.com/nanobpm/nano-bpm/issues/3188, tracked in
  https://github.com/nanobpm/nano-bpm/issues/4047). https://github.com/nanobpm/nano-bpm/pull/4345 bounded it.
- The 59% of CPU in `walFindFrame` was "all of it on varspill reads" (the same issue). It fell to 4.4% after
  https://github.com/nanobpm/nano-bpm/pull/4040.
- https://github.com/nanobpm/nano-bpm/issues/4409 is also about the variable spill.

This split does not touch the variable spill, so those numbers neither justify it nor will improve with it. What does
support it:

- After the spill fix, the read-model exporter thread took 34% of samples in the steady drain window.
- Terminal capture slowed the exporter enough for search to fall behind at 300 creates/s
  (https://github.com/nanobpm/nano-bpm/issues/4534).
- Completed jobs already had to be moved out of the `jobs` indexes (`jobs_cold`,
  https://github.com/nanobpm/nano-bpm/issues/3979).
- Retention deletes completed instances row by row, on the write lock projection needs.

How much drain the split recovers is **(open)**. Slice 1 measures it before the split becomes the default. If there is no
gain, the case rests on retention cost, disk use and the sink.

**Completed history is stored in several places today:** in the read model itself (with old finished jobs in
`jobs_cold`); in `read-model.terminal-archive.sqlite`, which lacks jobs, element instances and incidents and is never
pruned; and as NDJSON segments with `.sqlite` sidecars, S3 objects or nano-exporter records, which search does not read.

**In Camunda,** Zeebe's RocksDB holds runtime state only. Exporters stream records to a secondary store
(Elasticsearch/OpenSearch, or an RDBMS since 8.8), which serves all queries. An archiver moves completed instances into
dated indices with lifecycle retention. Nano keeps its queries local because it ships as one binary.

## Decision

### 1. Hand-off: on terminal state, owned by a committed sequence number

| | Decision |
|---|---|
| When | An instance is eligible once its terminal event is projected and today's eviction rule (`evictable_terminal_predicate`) allows it. There is no grace window: queries read both stores, so a recently completed instance needs no special residence, and a timer would only keep the hot store larger. |
| How fast | One mover per partition works in bounded batches and yields to a busy exporter. It replaces today's terminal capture, so each instance is still copied once. |
| What | One process instance with all its rows (`PROCESS_INSTANCE_HISTORY_TABLES` stays the single definition). A called child moves independently of its parent. A message correlation projected on another partition than its instance is a unit of its own, owned by the message partition. |
| Who owns an instance | SQLite does not commit atomically across attached files in WAL mode, so one transaction over both stores is not crash-safe. Instead, each batch has a sequence number. It is copied to history first, and one hot transaction then deletes the hot rows and records the number. That commit is the hand-off. A query opens its hot snapshot first and ignores history rows with a higher number. |
| Late changes | Terminal instances are not immutable: `SetVariables` accepts them, and `DeleteDecisionInstance` removes rows from them. Each instance therefore carries a `revision`, the replicated log position of the last event applied to it. |
| Rebuilds | A rebuild from an engine snapshot keeps history, which the snapshot cannot recreate. A rebuild from the authoritative journal replaces the instances it recreates and keeps the others. |
| What stays hot | Definitions, open messages, batch operations, standalone decision evaluations and audit entries without an instance. They need their own retention rule and are not part of this decision. |

| | Invariant |
|---|---|
| H1 | A query sees every instance exactly once, during a move and across a crash. It never mixes the states before and after a wipe. |
| H2 | A sequence number is never reused, not even after a wipe, retention or the loss of a file. |
| H3 | A late change takes effect exactly once, wherever the instance is, including a change that arrives during the move. It never creates a fragment of an instance that has expired. |
| H4 | A user deletion hides the instance and all its descendants at once, in every store of its partition. It reaches every other partition, does not depend on rows that have expired, and is never undone by a rebuild, a replay or a delivery in flight. |
| H5 | Loss of the hot file never makes an unconfirmed copy authoritative and never forgets a pending deletion or change. If ownership cannot be proven, recovery stops with an error. |
| H6 | A rebuild never keeps state from events the authoritative journal has lost, and never drops an instance that its source cannot recreate. |
| H7 | A remote correlation stays searchable without its instance, with the process definition it was consumed under. Only its own expiry or a user deletion hides it. |

### 2. Local history store: bucketed SQLite

**One interface, two implementations** (maintainer decision of 27 December 2026,
https://github.com/nanobpm/nano-bpm/issues/4593). History sits behind the `HistoryStore` interface. The mover,
retention, deletion and queries use only that interface, so Postgres can replace SQLite without changing them.

| | Embedded SQLite (default) | Postgres (not built yet) |
|---|---|---|
| Placement | **Per node**: next to the partition's hot store, reached in process | **Shared**: one database that several nodes use |
| Dependencies | None: one binary, no network hop, no nano-exporter | A Postgres server |
| Availability | That of the node's disk. History returns with the node | That of the database |

The interface states the guarantee of a hand-off, not its mechanism: a reader sees every instance exactly once, whatever
crashes (H1, H2). For SQLite this is the committed sequence number of section 1. Another implementation may reach it
differently. A shared Postgres store can hold the **only** full copy of the history: a node may delete an instance locally
once it is `acked` (section 4).

Every store declares its placement, per node or shared, and a per-node store is never treated as shared. A cluster with
per-node history says at startup what that means, and names the partitions whose history is incomplete on a node in its
log and in `GET /health`.

The rest of this section describes the embedded implementation. Each partition has its own history files, `<read model>.history.<bucket>.sqlite`, with the read model's schema, row mappers and
index declarations. Instances are written to the newest bucket in hand-off order. A bucket is sealed by size or age. A
catalogue in the hot store lists the buckets and the ranges they cover.

Retention removes the oldest sealed bucket. The modes keep their meaning, and the budget covers the hot store and all
history. `off` never drops a bucket. `archive` drops one when over budget **and** the archive target has acknowledged
everything in it (L2). `drop` drops one when over budget. A fixed cap drops one when the newer buckets alone hold at
least the configured number of instances. An instance counts once, also when only remote correlations of it are held.

An optional age limit (https://github.com/nanobpm/nano-bpm/issues/4770) also drops any bucket in which everything ended
longer ago than the limit, not only the oldest one. The mode decides as above whether it may be dropped and whether it is
archived first. The limit is not measured with the wall clock alone, see
[Age limit](../history-retention.md#age-limit).

Each unit that expires leaves a record of its key in the catalogue and in its mirror. Keys expire out of order, so no
"highest expired key" can prove an expiry. Today's archive has no record for a remote correlation, so until slice 3 a
bucket that holds one is not dropped in `archive` mode (L2).

**Why not Parquet locally:**

| | SQLite buckets | Parquet segments |
|---|---|---|
| Lookup by key | Index seek | Row-group scan, or a separate index |
| Camunda filters, sorts and cursors | The ADR 0073 compiler, unchanged | A second query engine to keep in parity |
| Late change or explicit delete | One row | Rewrite the segment |
| Large analytical scans | Slower | Much faster, and smaller on disk |
| Dependencies | None new | Arrow/Parquet or DuckDB in the server |

Search parity needs the first three rows. Parquet's strength is analytics, so it is a sink target. This matches the
earlier choice of SQLite for sealed segments (https://github.com/nanobpm/nano-bpm/issues/2677).

**One local format, one export format.** The history store replaces the terminal archive. `jobs_cold` stays for finished
jobs of instances that are still running. NDJSON is only the export record, and its directory and S3 targets become
sinks. Existing NDJSON archives stay readable through `history_cold.rs` until a release has announced its removal.

| | Invariant |
|---|---|
| L1 | Only the catalogue proves expiry. A listed but missing or unreadable file fails every read that needs it. It is never treated as expired and never replaced by an empty file. |
| L2 | In `archive` mode nothing is deleted locally before the archive target has acknowledged a full record of it and every later change. A unit that was never sent counts as not acknowledged. |
| L3 | A copy of a live store (standby, voter or backup) holds every instance exactly once before it serves or exports. |
| L4 | Migration keeps search correct at every step, resumes after a restart and never uses the disk reserve. |
| L5 | An incomplete record from the old terminal archive is never searchable or exported as a complete instance, and is never deleted in `off` or `archive` mode except by a user deletion. |

### 3. Query routing and merge

**Routing** derives from each resource's declaration of the states that can exist in history, not from per-handler code.
`ACTIVE` process instances read the hot store only. `COMPLETED`, `TERMINATED` and unfiltered searches, and dependents
such as jobs and variables, read both stores, because the hot store may hold instances waiting for the mover. A lookup
by key reads the hot store, then the buckets that may hold the key.

**Merge.** The gateway already merges pages from several shards as if they were one table (`merge_key_pages_sourced`).
The hot store and each bucket become further sources for the same function. Each runs the same compiled `QuerySpec`. A
cursor is resolved to its sort values once, and every source seeks from the same values. Totals are the sum over the
sources. A route may span history only through the ADR 0073 layer or its existing in-memory fallback. In-memory stores
(no data directory, `engine-wasm`) stay unsplit.

| | Invariant |
|---|---|
| Q1 | Rows, order, `searchAfter`/`searchBefore` pages and totals are the same as from a single store, for every placement of the instances. A cursor stays valid when its row moves. |
| Q2 | An identity means the same row in every store. A number a store assigned itself is never merged, compared, put in a cursor or exported. |
| Q3 | A bucket is skipped only if a range recorded for the filtered resource **and** column excludes it, or if it provably cannot change the page or its next-page marker. |
| Q4 | One budget, time limit and connection limit bound the whole request, whatever the number of buckets. When the budget runs out, the query fails. It never returns a page that silently omits a source. |
| Q5 | A returned row is the version that was selected, even if it is amended or deleted while the query runs. |

**Parity tests** (all in slice 2). *Placement:* every search route answers identically from one store and from the split,
for every placement of the instances. *Race:* walking all pages while the mover, amendments, deletions and a wipe run
returns each unchanged instance exactly once. *Camunda:* searches over active, completed and terminated instances join
`formal/parity/runtime` and run against a live Camunda, through a backend that drives the real server over REST.

### 4. External sink contract

| | Decision |
|---|---|
| Record | Append-only, versioned NDJSON, one `instance` record per process instance, when it ends. Smaller kinds follow it up: `patch` for the rows a late change wrote or removed, `correlation` for a remote correlation, `delete` for a user deletion, and `delete_decision` for the deletion of one decision evaluation. Two kinds are about the stream: `epoch` starts a lineage and names the cursor it continues, and `gap` names a range that cannot be sent. The sink holds one current state per instance. Retention never sends a deletion. |
| Position | Records are ordered by the replicated log position of the event that caused them, preceded by a lineage epoch and followed by the record's number within that position. The epoch rises when a promotion starts a new log, when a single node grows to a cluster (which starts a Raft log) and when the authoritative log has lost events. An election does not raise it. A node-local number is not usable, because another replica would number differently. |
| Sending | Only the partition leader sends, fenced by the epoch and its Raft term, which it reserves at the sink first. The transaction that projects an event also writes its entry to a durable outbox. Entries are sent in order and removed only once acknowledged. The mover has no part in this. |
| Acknowledgement | The sink answers with two cumulative cursors: `accepted` (need not be resent) and `acked` (durable to the configured level, section 5). Only `acked` allows a node to delete. It stores its cursor atomically with the data. After a leader change, the new leader reads the cursor and continues after it. |

| | Invariant |
|---|---|
| S1 | A cursor covers everything before it. No record can appear later below a cursor already sent, and a range that cannot be sent is reported, never passed over silently. |
| S2 | Every record has a unique cursor, and all replicas give the same record the same cursor and content. |
| S3 | A resend, a deposed leader or a late record never restores an older state or deleted data, and never creates a partial instance. |
| S4 | Every row a user removes is removed from the sink, including descendants, remote correlations and data that has expired locally. |
| S5 | A record the sink rejects permanently stops the cursor and raises an alert. Only an explicit, logged operator action skips it. |
| S6 | A node exports only if its stores have no gap for what it exports. |

**Where the stores live** (maintainer decision of 27 December 2026, https://github.com/nanobpm/nano-bpm/issues/4595. It
replaces "nano-exporter owns every adapter, so the server gains no database client").

| | Stores Nano searches | Export-only targets |
|---|---|---|
| Which | Embedded SQLite (default), Postgres (slice 4) | Elasticsearch, Parquet on S3, custom targets |
| Where | Built into the server | nano-exporter |
| Chosen by | `NANOBPMN_HISTORY_STORE`. Only that one starts. An unknown value stops startup | `NANOBPMN_HISTORY_SINK_ENDPOINT`, and nano-exporter's own settings |

There are no shared-library or WebAssembly plugins for now. Both paths use one implementation of record, cursor, fencing
and acknowledgement (`read-model/src/store/sink/`). A target only stores rows, in a transaction that also holds its
cursor, so two targets cannot differ in the rules. nano-exporter's first target is a SQLite database
(`NANO_EXPORTER_HISTORY_DIR`).

What the earlier parts became: `ProjectionSink` and `NANOBPMN_READ_EXPORTER` still choose where events are projected, and
`RemoteSink` with `/ingest` still carries raw events. `RemoteSink` sends several batches at once, which this contract
cannot allow, so the sender is a separate, ordered one on the same HTTP client and secret. `/archive` stays for older nodes
during the transition.

**How slice 3 meets the invariants:**

- *Outbox.* It is in the store the event is projected into, and written in the same transaction. Records are rendered from
  the rows an entry changed, so a change that no event handler knows about cannot be missed. Columns that belong to one
  node are left out.
- *Other voters* write the same outbox and read the sink's cursors themselves, so they drop what is `acked` and can
  continue as leader. No message between nodes is needed for that.
- *A new leader* sends only after it proved that its store holds every committed entry (S6). Then it reserves the
  partition and continues after the sink's cursor.
- *A stream that does not fit the sink's* is never joined silently, for example after either side was restored from a
  backup. It starts a new epoch with a `gap`, the sink counts the gap, and all history the node has is sent again.
- *History from before the sink* is sent as a backfill, in pages by instance key, next to the stream. The sink stores its
  progress, so it resumes after a restart. It moves neither cursor, and retention keeps what it has not sent.
- *A rejected record* stops the partition's stream and raises an alert (S5). There is no command to skip one. An empty
  target gets the history again, with the gap counted.
- *An instance only the orphan sweep ended* has no event. On a single node it gets the position of the next entry, never
  one below a cursor already sent. In a cluster each voter sweeps for itself, so the record could differ. It is not sent,
  and retention keeps it.

**Queries when history is external.** With a shared store, that store is the history that searches read. The rest of this
paragraph is about an export of history that the nodes keep as well. Active instances are always served locally. Serving them from the target, as
Camunda does, would make its availability and lag part of every read and bring back a required external database.
Completed instances are served locally while their bucket is retained. Older ones are not served by default, as in
Camunda after its retention has deleted them. Proxying them is opt-in, for targets that can run the search contract.
Only Postgres is planned, as a built-in store: export-only targets are never searched. The store then becomes one more
merge source.

| | Invariant |
|---|---|
| P1 | An instance held or deleted locally is never answered from the target, whether or not the local row matches the filter. |
| P2 | The target sorts, pages and resolves cursors exactly as the local stores do. If a query needs it and it is unreachable, the query fails with `503`. |
| P3 | An instance never disappears between local expiry and its appearance in the replica that serves proxied reads, including after a switch of replica. |

### 5. Database replication: rejected for our files, supported behind the sink

**Rejected: replicating the engine's own SQLite files.**

- Litestream and LiteFS copy every page change, so they ship the hot store's churn. The result is a backup of the
  current state, not a history store.
- Deletes propagate. When retention prunes locally, the replica loses the same rows.
- Postgres logical replication limited to inserts and updates would avoid that, but only if the read model ran on
  Postgres. That gives up the single binary.

**Supported: replication of the sink's target.** Durability across regions, disaster recovery and read scaling belong
there. Camunda's RDBMS exporter acknowledges a position only when enough replicas have the write
([operator input](https://github.com/nanobpm/nano-bpm/issues/4557#issuecomment-8108931028)).
The same contract and setting names apply here. The process that writes to the database applies them: the server for a
built-in store such as Postgres, nano-exporter for an export-only target. The rule that turns them into `acked` is shared
(`sink/replicas.rs`). SQLite has no replicas, so a durable commit there is `acked` and these settings do not apply.

| Setting | Meaning | Default |
|---|---|---|
| `minSyncReplicas` | Replicas that must have a record before it is `acked` | `0` (primary commit is enough) |
| `maxLag` | Replica lag that counts as unhealthy. It alerts, and never causes an early `acked` | unset |
| `pauseOnMaxLagExceeded` | Stop accepting batches while lag exceeds `maxLag` | `false` |
| `pollingInterval` | How often replica progress is read | 1 second |

Progress is measured by log position (LSN) where the target exposes it. While acknowledgements wait, history accumulates
locally, and disk-pressure degradation rejects new instances before the disk fills. With `minSyncReplicas: 0`, losing
the primary can lose history the node has already deleted, and the documentation must say so. Proxied reads go to one
designated replica, not to the primary.

### 6. Defaults and migration

A fresh install is one binary with a local history store and no external dependency. Retention defaults do not change.
`NANOBPMN_HISTORY_STORE` is `sqlite` when unset. Only the chosen store starts. Any other value, and `postgres` until slice 4
ships it, stops startup with an error that names the setting. Nothing is exported unless an endpoint is set.

Migration is a one-off background move by the normal mover while the node serves, with progress logged and exposed as a
metric. Replay is not the primary path: the journal is compacted and cannot rebuild old history. Records that only the
terminal archive holds are incomplete, so they are kept apart (L5). The terminal archive is deleted once everything in
it is copied. The move needs disk space for a **second copy of the retained history**, because deleting rows from the
hot file returns no space to the filesystem.

**Downgrade.** An older binary does not refuse a newer read model (`ensure_schema_on`): it would open the split store
and show no history. The refusal must therefore ship in a release **before** the one that turns the split on.

### 7. Raft

Today only a partition's owner projects a read model. Engine state does not contain finished element instances, taken
flows or past variables, so a new leader cannot build the record of an instance that was running at the failover. Zeebe
avoids this by streaming every record as it happens. One record per instance needs the projection to exist before the
failover.

| Configuration | Who projects and keeps history | After a leader change |
|---|---|---|
| No sink (default) | **Every voter** (amended, see below) | Searches go to a voter that is complete and caught up |
| SQLite history and a sink, quorum replication | **Every voter, the full history**. Only the leader sends | The new leader proves its store is complete, reads the sink's cursor and continues |
| Shared history (Postgres, slice 4), quorum replication | **Every voter**: its hot store and the history that is not `acked` | The same |
| Sink, `leader-durable` or owner-only | Not supported: the node refuses to start | None |

**Amendment, 2026-12-27 (https://github.com/nanobpm/nano-bpm/issues/4603).** Without a sink the table said "the owner
only". The maintainer decided that every voter keeps the searchable data of its partitions, with today's combined read
model as well as after the split. Until its measured cost is accepted as the default, `NANOBPMN_READ_MODEL_REPLICAS=voters`
turns it on. How it works:

- Each voter projects the entries its replica applied. The store records the last Raft index in the same transaction.
- An entry that does not follow the recorded index is a gap. The voter then answers nothing from that store until it has
  a copy from a complete voter. This includes a partition's owner that received a snapshot. A copy whose store records
  that it misses history is refused, because its source can receive a snapshot while it hands the copy out.
- A read goes to this node if its stores of all partitions are proven current for that read, else to a peer, else it is refused with 503.
  Audit reads keep their old routing: refused commands are audited outside the log, on one node. Job statistics keep
  theirs too, which each node counts in memory for the jobs it handled.
- The console's reads of this data and the MCP read tools are routed in the same way
  (https://github.com/nanobpm/nano-bpm/issues/4808). An MCP request can batch reads with writes, so each of its frames is
  routed on its own, and a peer runs only a frame that reads.
- The node that answers a peer's read filters rows by the rights of the caller the read names. A read that names neither
  a caller nor explicitly none is refused. As for other forwarded commands, a peer admitted to the cluster channel is
  trusted to name the caller, and the outer security gate does not run again on the answering node.
- A copy replaces a store while reads may still use the old one, so the old files are deleted when the last read ends.
- An empty store is filled from a copy, not from the log, so that dates taken from a node's clock are the same everywhere.
  An owner that had to rebuild its store from log entries without an instant (an earlier release wrote them) needs a copy too.
- Only entries of the partition's log reach a voter's store. Under Raft that includes every deployment.
- A hard exporting pause stops the projection on every voter, as it stops the exporters. The store records the pause and
  the last entry before it, because a snapshot taken during the pause does not say when it began.
- The projection has its own queue, bounded by events and bytes, and its own thread, so it never delays a commit. Log
  cleanup waits for it up to `NANOBPMN_READ_MODEL_LOG_HOLD_MS`, and then goes ahead and raises an alert.
  "It" means a store synced to disk: SQLite commits without a sync, and a power loss must not take back entries whose
  log is gone. The projector syncs only when log cleanup asks.

**Amendment, 2027-01-02 (https://github.com/nanobpm/nano-bpm/issues/4595).** With SQLite history every voter keeps the
full history, with or without a sink, so each node needs disk space for all of it. A sink in a cluster needs
`NANOBPMN_READ_MODEL_REPLICAS=voters`: without it a new leader has no history to send.

A follower reads `acked` from the sink and deletes only up to it. A voter that rejoins through a snapshot copies a
peer's stores (L3) before it may export (S6). Observers keep no history and never export. The cost is roughly RF times
the read-model CPU and disk writes.
S2 requires deterministic projection. Since #4603 each Raft entry carries its instant, and every projected date comes from
it. All voters give the same answers at the same index, which `server/tests/voter_read_model_e2e.rs` checks.

## Consequences

**Better**

- The hot store's size follows active work, and retention drops files instead of deleting rows under the write lock.
- Completed history has one local format, and a wipe no longer loses jobs and element instances.
- One contract covers every external store and target, and its durability can match a multi-region database.

**Worse**

- Searches read several files, without an upper limit in `off` and `archive` mode, so a costly one can exceed its budget.
- Each completion costs a hot delete soon after the copy. If the mover falls behind, the hot store grows.
- Retention is less precise, by up to one bucket.
- All reads must go through one helper that enforces the snapshot order. A guard test rejects direct opens.
- A lost or unmounted history file makes searches fail, where a shorter answer would hide the loss.
- SQLite files can no longer be backed up independently, and the log is kept longer to make recovery provable.
- Message correlation and history deletion across partitions need extra routed messages.
- Migration needs a second copy's disk space, and a downgrade past the refusal release needs a backup.
- When every voter projects, followers do much more work.

## Alternatives considered

- **Hand-off after a grace window.** Rejected: it keeps the hot store larger and makes no query simpler.
- **Copy at completion, switch ownership later.** Rejected: queries would skip a whole window instead of one batch.
- **One history file per partition, without buckets.** Rejected: retention would delete rows again.
- **Keep the terminal archive as well.** Rejected: a second copy of the same history that can drift.
- **Serve everything from an external database, as Camunda does.** Rejected as a default: it needs a second system.
- **Stream raw events to the sink and build instances there.** Rejected: every target would need its own projector.

## Slices

To be built in this order. Each slice designs its mechanics and proves
its invariants. The failure cases found in review are required tests. The full list, grouped by slice, is in
https://github.com/nanobpm/nano-bpm/pull/4558#issuecomment-8110194356 and is copied into the slice issues.

| Slice | Design tasks | Proves | Required tests include |
|---|---|---|---|
| **1. Local split** (lands switched off), https://github.com/nanobpm/nano-bpm/issues/4593 | Mover and crash recovery; proof of ownership after loss of the hot file; amendments, deletion and retraction; remote-correlation exchange; bucket sizes and retention; live-copy procedure; migration | H1–H7, L1–L5 | A crash at every step; a change between copy and commit; hot file lost mid-move; deletion of a tree whose middle instance has expired; a copy taken while everything runs; too little disk space |
| **2. Query routing and merge**, https://github.com/nanobpm/nano-bpm/issues/4594 | Resource ranges, identities, connection and budget limits | Q1–Q5 | The three parity suites; overlapping buckets; equal local numbers in two stores; more buckets than connections |
| **3. Sink contract**, shared by the server and nano-exporter, https://github.com/nanobpm/nano-bpm/issues/4595 | Record format and cursor; outbox; fencing; replication gate; backfill; lineage epoch for a grown cluster; placement of a store, per node or shared | S1–S6, L2 for the new contract | Leader change during export; several records per event and events per log entry; deletions before and after local expiry; records of two replicas compared byte for byte |
| **4. Postgres history store**, built into the server, https://github.com/nanobpm/nano-bpm/issues/4596 | Replica progress by LSN; searches on shared history | P1–P3 | Paging both ways through rows only Postgres holds; text and null order; a lagging replica |
| **5. Parquet target**, in nano-exporter, https://github.com/nanobpm/nano-bpm/issues/4597 | Atomic cursor on S3-compatible storage; applying patches and deletes | S1–S5 for this target | A crash between data and cursor; a deletion after export |

Two gates apply:

- **Slice 1 measures the gain** before the split becomes the default: drain at 150k, 600k and 750k against the previous
  build, at least three runs each, since identical runs vary by 20–30%. The result is reported even if there is no gain.
  A deterministic test also shows that hot-store pages, and pages written per completion, do not grow with the number of
  completed instances. The downgrade refusal ships one release ahead.
- **Slice 2 makes the split the default** only if slice 1's numbers show no regression. Until slice 3, `archive` mode
  uses today's targets and their acknowledgement, and L2 applies to them.

## Open questions

- How standalone decision evaluations and audit entries without an instance should be retained.

**Answered by slice 3:**

- *Does an instance that completes on an interim leader reach the returning owner's read model?* Yes when every voter
  projects: the returning node projects the entries it missed, or copies a complete store. With owner-only projection it
  may not, for example when the owner gets a snapshot instead. The owner then reports its history as incomplete, and such a
  cluster cannot have a sink.
- *How does a retirement by the orphan sweep get a position?* On a single node it takes that of the next entry. In a
  cluster it is not sent, and retention keeps it (section 4).
- *How is history from before a sink sent?* As a resumable backfill beside the stream, which moves neither cursor
  (section 4).
