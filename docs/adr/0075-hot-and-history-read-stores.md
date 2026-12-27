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
| External sink | nano-exporter, one versioned record per instance plus patches, deletes and remote correlations, sent from a durable outbox in log order, with cumulative acknowledgement. |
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
the single definition of what belongs to an instance. A called child moves independently of its parent. The
one exception is a correlation row on another partition than its instance (see *Remote correlations*).

**Ancestor path.** Every instance stores the keys of all its ancestors, from its parent up to the root. The
path is written when the instance is created, by appending the parent's key to the parent's path. The parent is
on the same partition and still running then. The path moves with the instance, so finding a tree never
depends on an intermediate row that retention may already have dropped. For instances older than the split,
migration fills it from the parent links in the hot store and the terminal archive. It stops at the first
missing link, as today's walk does.

**Why not one transaction.** SQLite does not commit atomically across attached files in WAL mode if the
host crashes, so `ATTACH` plus one `COMMIT` can lose or duplicate an instance.

**Protocol.** One mover per partition numbers its batches `seq = 1, 2, 3…`. Every history row carries its
batch's `seq`. The hot store's `meta` table holds `handed_off_seq`, the last batch history owns.

1. Delete any history rows with `seq > handed_off_seq`, left by a crash.
2. Copy batch `n = handed_off_seq + 1` into the history store and commit with `synchronous=FULL`.
3. In **one hot transaction**, check that no instance's `revision` changed since the copy, delete their rows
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

**Changes after hand-off.** Terminal instances are not strictly immutable: `SetVariables` does not reject
a terminal instance, so a late `VariablesUpdated` can still project onto one. Every instance row, hot or
history, therefore stores a `revision`: the log position (section 4) of the last event applied to it. It
is not a counter, so it does not depend on when a node handed the instance off.

- An amendment applies only if the event's position is higher than the stored `revision`. The rows and the
  new `revision` commit in one history transaction.
- The history commit comes first and the hot export cursor second. After a crash between them, the replayed
  event is not newer than `revision`, so it changes nothing.
- If the bucket was already dropped, there is nothing to amend. The projector creates no local row, since a
  variable without its instance would be a fragment. With a sink, the change still reaches it as a `patch`
  (section 4). Without one, the only copy has expired, and the change is discarded and counted in a metric.
- A change can also **remove** rows: `DeleteDecisionInstance` deletes one evaluation and leaves its instance. It
  is an amendment like any other. The row deletion is queued in the hot store, hides the rows at once, and is
  kept until history and any sink have applied it.

**Explicit deletion.** `ProcessInstanceHistoryDeleted` names one instance and removes it with every
descendant. Its tombstone commits in the hot store first and hides, at once, every instance that has the key as
its own or in its ancestor path, in whichever store it is. The history rows are then deleted from every bucket.
The tombstone is kept until that delete, any sink delete (section 4) and the other partitions (below) are done.
The tombstone and the sink delete are written even if the instance is no longer held locally, because a
descendant, a remote correlation or the sink's copy may outlive it.

**Remote correlations.** A message can correlate on another partition than the instance's. That partition has
the row in `correlated_message_subscriptions`, but neither the instance row nor its terminal event. Such a row
is therefore a unit of its own, owned by the **message partition**:

- It is complete when its correlation is projected and does not change afterwards, so it is eligible for the
  mover at once. It uses the same batches, `seq` and read rule as instances. Its key is
  `(message key, subscription key)`.
- It carries its instance's key and ancestor path. The path travels in the subscription-open event as a new
  field with `#[serde(default)]`.
- It expires with its bucket on the message partition, independently of the instance.
- When an instance history is deleted, its partition sends the deletion to every other partition as a routed,
  replicated follow-up, and repeats it until each has committed it. Each then applies the same tombstone rule to
  its own rows. The follow-up needs no list of descendants, which would differ between replicas.
- A delivery still in flight could project a correlation after the deletion. The message partition therefore
  keeps the tombstone until no open delivery names the deleted key or has it in its path, and a correlation that
  matches a tombstone writes neither a row nor an outbox entry.
- Rows older than the split have no path. For them, the deletion also carries the descendant keys that the
  sending leader can still resolve. This is safe because the list is part of the replicated command and is not
  computed when it is applied.

This replaces the correlation GC. The GC infers a deletion from the instance's absence on its own partition,
which bucket expiry would make true for every old instance.

If the correlation is on the instance's own partition, the row belongs to the instance and moves with it.

**Rebuilds.** Before any wipe, the mover drains the terminal queue. If it cannot, the wipe stops, as it does
today when terminal capture fails. `handed_off_seq` is set to the highest `seq` in history in the same
transaction as the wipe. Pending tombstones, retractions and outbox entries (section 4) survive the wipe. What
happens to history depends on what the hot store is rebuilt from:

| Rebuilt from | Authority | History |
|---|---|---|
| Engine snapshot (`reset_for_reseed`) | History, for terminal instances. The snapshot cannot rebuild them | Kept. The reseed skips instances history already holds |
| Journal (`reset_for_replay`) | The journal, for every instance it creates | Those instances are retracted and rebuilt. Instances created before the replay's start are kept, since history may be their only copy |

A journal rebuild cannot keep the old rows of an instance it recreates: they may hold changes from events the
journal has lost. Retraction is crash-safe and extends what `reset_for_replay` does for the terminal archive:

1. The transaction that wipes the hot store also queues the keys of the recreated instances for retraction.
2. A queued key hides that instance's history rows from every read, like a tombstone.
3. The history rows are deleted and committed, and then the queue entries are removed. Only then does the
   replay start, so it can never retract a row it has rebuilt. A crash repeats this step.

If the **authoritative** log itself lost events, the rebuild also starts a new lineage epoch (section 4) and
stamps the replayed events with it. New events that reuse a lost log index then still compare as newer. A Raft
voter that rebuilds from the intact replicated log keeps the epoch.

**What stays hot.** Definitions, open messages, batch operations, standalone decision evaluations and
audit entries with no instance. They grow too, but they need their own retention rule and are not part of
this decision.

### 2. Local history store: bucketed SQLite

Each partition has its own history files: `history.p<N>.<bucket>.sqlite`, next to its shard. They use the
read model's schema, migrations, row mappers and index declarations.

**Buckets.** Instances are written to the newest bucket in hand-off order. A bucket is sealed when it reaches
1/16 of the partition's history budget or is 30 days old. Both numbers are starting values that slice 1 may
tune. A catalogue in the hot store records each bucket's range of instance keys and end dates, and separately
the key and time ranges of its remote correlations, so queries can skip buckets. The ranges are widened in the
same transaction that advances `handed_off_seq`, so they always cover the rows a snapshot may read. Ranges of
different buckets can overlap.

Buckets follow hand-off order rather than exact end date, so late hand-offs never reopen a sealed file.
Amendments and explicit deletions may still write to one.

**Retention.** Retention removes the oldest bucket: first its catalogue entry, in the hot store, then the
file. A query that already opened the file finishes on it. One that finds a
listed file missing treats that bucket as expired. The modes keep their meaning:

| Mode | A sealed bucket is dropped when |
|---|---|
| `off` | never |
| `archive` | over budget **and** the sink acknowledged a full record of **every** unit still in it, and every later entry for them |
| `drop` | over budget |
| fixed cap | the newer buckets alone hold at least `n` instances, counting the instance of a remote correlation as one |

In `archive` mode the proof must be positive. A unit that never had an outbox entry (history from before the
sink, a `partial` instance from section 6, or a range skipped after a reseed) is **not** acknowledged, and it
keeps its whole bucket. The absence of pending entries proves nothing.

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

A source is skipped when its catalogue range cannot match the filter. A full page is **not** a reason to stop:
bucket ranges overlap, so with buckets `[1, 100]` and `[2, 3]`, ascending keys and `limit` 2, the first bucket
fills the page but the answer is `1, 2`. For instance-key and end-date sorts, buckets are opened in range
order. Reading stops only when `limit + 1` merged rows exist **and** the range of every unopened bucket lies
strictly after the last of them in sort order. The extra row is included because it decides whether there is a
next page. An equal bound or an unknown range means the bucket must be opened. Other sorts read every bucket,
which is why the number of buckets is bounded. Buckets are separate connections, not `ATTACH`ed, because SQLite
attaches at most 10 databases by default.

**Cursors.** The REST cursor carries only the entity key. The query reads that row's sort values
(`cursor_sort_values`) and seeks from them. With the split, the router resolves the row **once**, across
both stores under the same `c`, and passes the same values to every source. The cursor never names a
store or bucket, so an instance that moves between two page requests keeps its place. If the row's bucket
was dropped in between, the cursor behaves as it does today for an evicted instance. `searchBefore` runs
the reversed order in every source and reverses the merged page.

**Totals.** `totalItems` is the sum over the sources, using the same `c`. It includes buckets the page did not
need to open. If any source stops at its
bound, the result is a lower bound with `hasMoreTotalItems: true`, as today.

**Unsupported shapes.** Some filters still fall back to an in-memory matcher that loads whole tables. A
route may span history only through the ADR 0073 layer, or with the fallback reading both stores at
today's cost. A source that exceeds its `RowBudget` fails the query. The merge never returns a page that
silently omits a store.

**Parity tests.** Slice 2 delivers all three:

1. **Placement test.** The same data is loaded into one store and into the split. Every search route, with
   its filters, sorts, cursors and totals, must answer identically for every placement of instances
   (hot, mid-hand-off, history, several buckets with overlapping ranges). The single store is the oracle.
2. **Race test.** Pages are read while the mover runs. Walking all pages returns each unchanged instance
   exactly once.
3. **Camunda test.** Search scenarios over a mix of active, completed and terminated instances join
   `formal/parity/runtime` and run against a live Camunda. Today its Nano side is the in-process
   `TestEngine`, which has no split, so this needs a backend that drives the real server over REST.

In-memory stores (no data directory, `engine-wasm`) stay unsplit.

### 4. External sink contract

**Record.** Append-only NDJSON in four kinds. `instance` carries the whole instance, `patch` carries the rows
one late event changed or removed, `correlation` carries one remote correlation (section 1), and `delete`
removes records.

| Field | Meaning |
|---|---|
| `format` | Record version. Readers keep a decoder for every version ever written, as today |
| `kind` | `instance`, `patch`, `correlation` or `delete` |
| `clusterId`, `partition`, `instanceKey` | Identity. A `correlation` adds its message and subscription keys |
| `ancestorKeys` | The ancestor path, for `instance` and `correlation` |
| `position` | Position in the partition's replicated log of the event that caused this record |
| `revision` | Position of the last event whose effect the record contains. Equal to `position` for every kind but `instance` |
| `tables` | All rows (`instance`, `correlation`), or only the changed rows (`patch`) |
| `removed` | `patch` only: the rows to delete, as table and key |
| `scope` | `delete` only: `tree` or `self` |

The sink holds one current state per instance, and a higher revision replaces or patches the lower one. Without
deletions, data a user removed would survive in the sink. **Retention never sends one**: dropping a local
bucket leaves the sink's copy alone.

**Row removal.** A patch is built from everything the event did to the instance's rows, deletions included. For
`DeleteDecisionInstance`, `removed` names `decision_instances` and the evaluation key, which covers every row of
that evaluation. Keys in `removed` must be replicated ones, never numbers a store assigned itself, such as
`decision_instance_key`. If the instance is still running, there is no patch: its record is built later without
the rows. A standalone evaluation is not exported, so it needs none.

**Delete scope.**

| `scope` | Sent for | Removes |
|---|---|---|
| `tree` | A user deletion | Every `instance` and `correlation` whose `instanceKey` is the deleted key, or whose `ancestorKeys` contain it |
| `self` | An instance retracted by a rebuild | That instance only. Its descendants are retracted, or kept, in their own right |

One `tree` entry is enough for the whole tree, including descendants whose local buckets have expired and
records whose intermediate parent never reached the sink. A `delete` applies only to records of its **own
partition**, because positions of different partitions cannot be compared. Called children are on their parent's
partition. For remote correlations, each message partition sends its own `tree` delete when it commits the
routed deletion, at that position in its own log. A correlation from before the split has no `ancestorKeys`, so
the partition adds a delete for each descendant key the routed deletion listed.

A late change is **always** sent as a `patch`, whether or not the bucket is still held. What a node sends then
does not depend on its own retention, and no node needs the full record again after dropping it. In `archive`
mode the sink has the full record before the bucket can be dropped, so a patch always finds its base. In `drop`
mode it may not. The sink then ignores the patch and counts it, and never creates a partial instance.

**Position.** `(lineage epoch, log index, event ordinal)`, compared in that order. The log index is the
Raft index, or the partition's journal position without Raft. The epoch rises when a promotion or
adoption starts a new log, or when a rebuild finds that the authoritative log lost events (section 1). A
node-local value such as `seq` is not usable: another replica would number its batches differently.

**Outbox.** The hot store holds a durable outbox. The transaction that projects an event also writes its
entry: a terminal event adds `instance`, a late change adds `patch` with its changed rows and removed keys, a
remote correlation adds `correlation`, and a user deletion adds `delete`. An event that adds more than one
entry numbers them by ordinal. Events are projected in log order, so once the projection has reached a
position, every entry up to it exists. The mover has no part in this, so an instance it has not moved yet
cannot be overtaken by a later record.

- Entries are sent strictly in position order. The sender builds an `instance` record from whichever store owns
  the instance under the read rule. If it already contains a later change, its `revision` says so, and the
  sink ignores the patch that follows.
- An entry whose instance was deleted in the meantime, itself or through an ancestor, is skipped, because the
  `delete` follows. In `drop` mode an entry whose bucket was dropped before it was sent is skipped, logged and
  counted.
- Each batch states the position it is complete **through**, which covers skipped entries.
- An entry is removed only when it is `acked`. A wipe keeps the outbox, and a journal replay writes entries by
  position, so it repeats none.
- A reseed from a snapshot can skip events that were never projected, so their entries are missing. A voter
  then must not export until it has copied a peer's stores (section 7). A node without a peer cannot recover
  them: it logs the skipped range, raises an alert metric and continues after it.

Sending therefore follows completion closely, and dropping a bucket later needs no further I/O.

After a rebuild that started a new epoch, the outbox first sends a `delete` with scope `self` for every retracted
unit, then the rebuilt records, all in the new epoch. The sink then drops state that came from the lost events.

**Acknowledgement.** The sink answers with two cumulative positions:

- `accepted`: received, so the node need not resend it.
- `acked`: durable to the configured level. In `archive` mode, **only this allows the node to delete
  anything.**

Both are safe as single numbers because the outbox has no gaps below what was sent. Keeping them apart lets
an acknowledgement wait for replicas (section 5) without holding a request open. The node asks for both
positions at startup and after a leader change, and continues after `accepted`. If the target failed over and
`accepted` went back, the entries above `acked` are still in the outbox and are sent again.

**Deduplication and fencing.** The sink stores its position per partition in the same transaction as the
records, and skips positions it already has. Writes are upserts on the record's identity that apply only if
`revision` is newer. A `delete` leaves a marker with its key, scope and revision. An older record that the
marker covers, through its own key or its `ancestorKeys`, is not stored, so a late resend cannot restore it,
while a rebuilt instance from a newer epoch can. Only the partition leader sends. An epoch reservation answers
a deposed leader's requests with `409`, reusing today's `/archive/epoch` mechanism.

A target that cannot store the position atomically with the data, such as Parquet on S3, writes
content-addressed files and commits them with a manifest that holds the position. It stores patches, removed
keys and delete markers as rows with their `revision`, and readers or a compaction job apply them.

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
  source. If the target is unreachable, a query that needs it fails with `503`. It never returns a partial page.

**Which store answers when proxying.** The target also holds every instance that is still local. The rule is
membership, by instance key: **a target row is discarded if its instance is in the hot snapshot or in a
retained bucket**, or if a pending tombstone, row deletion or retraction covers it. A tombstone also covers
target rows through their `ancestorKeys`. For a remote correlation, membership is checked by its own key, on
the message partition. No position floor can express this, because a late change gives an instance in an old
bucket a higher position than instances in newer buckets.

- The check does not depend on whether the local row matched the filter. Otherwise an older revision in the
  target could match a filter that the current local revision does not.
- Discarded rows do not count towards the page. The router keeps reading the target until it has enough
  remaining rows or the target is exhausted.
- `totalItems` counts only target rows that were read and kept. Unless the target was exhausted, it is a lower
  bound with `hasMoreTotalItems: true`.
- If a listed bucket file has gone missing, a proxied query starts again on a new hot snapshot, which no longer
  lists it. Treating it as expired would hide instances the target can answer for.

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
- When the target has replicas, **one designated replica serves the proxied historical reads**, not the
  primary and not the engine. The membership rule in section 4 applies unchanged, so an older revision on a
  lagging replica never competes with a local one. With proxying on, a bucket is dropped, and a tombstone or
  row deletion removed, only once that replica has applied every outbox entry concerned. An instance then
  never vanishes between the two. Another replica may take over only when it has applied as much. Until then,
  queries that need the target get `503`. A patch to an instance whose bucket is already dropped appears when
  the replica applies it.

### 6. Defaults and migration

A fresh install is one binary with a local history store and no external dependency. Retention mode
defaults do not change.

Migration is a one-off move in the background, by the normal mover, while the node serves:

1. Classify before anything is moved. In one transaction, record the keys that exist only in the terminal archive
   as `partial`. They lack jobs, element instances and incidents. `replay_terminal_archive` must **not** run
   first, not even to finish an interrupted recovery: it restores these rows into the searchable hot store,
   where they can no longer be told apart. After an interrupted recovery, every terminal instance found only in
   the archive is therefore `partial`.
2. Hand off the terminal instances in the hot store in batches, oldest first. Search is correct throughout,
   because the read rule holds at every step. Rows that an earlier release already restored from the archive
   are searchable today, so they move as they are and stay searchable.
3. Copy what only the terminal archive holds, directly into history. Correlation history goes to a normal
   bucket. The `partial` instances go to a separate bucket marked `partial`, which is never a query source and
   is not exported. The log reports how many there are and their size.
4. Delete the terminal archive once everything is copied and synced. `replay_terminal_archive` is not used
   on a split store.

After step 4 the `partial` bucket is the only audit copy of its instances, so its retention follows the mode:

| Mode | The `partial` bucket |
|---|---|
| `off`, `archive` | Kept. Only an explicit user deletion removes rows from it. In `archive` mode it is never acknowledged, so the rule in section 2 already keeps it |
| `drop`, fixed cap | The first to expire, since the operator accepted losing history. The loss is logged and counted |

A kept `partial` bucket is deducted from the history budget, as the terminal archive is today.

Replay is not the primary path: the journal is compacted, so it cannot rebuild old history. Each step
resumes after a restart. Progress is logged at start, at intervals (instances moved, remaining, rate) and
at the end, and exposed as a metric.

**Disk space.** The move needs room for a **second copy of the history**. Deleting hot rows frees pages inside
the hot file, which later hot rows reuse, but it gives no space back to the filesystem for the history files.
With retention `off`, 60 GiB of completed history needs about another 60 GiB, plus indexes and WAL. With a
budget, buckets over it are dropped as the move proceeds, so the extra is about the budget, or more while
`archive` mode waits for the sink.

- Before it starts, the mover estimates the space needed and compares it with what is free above the disk
  reserve. If it does not fit, the migration does not start, and the log states both numbers.
- It checks again before each batch and pauses before it reaches the reserve. The node keeps serving, because a
  half-finished move is a valid state. It continues when there is room.
- The hot file shrinks only with a `VACUUM`, which stays manual and needs temporary space of its own.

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

- Every voter fills its own outbox while projecting, so all outboxes hold the same entries.
- The leader replicates the `acked` position through the Raft log. A follower removes outbox entries, and may
  drop a bucket, only up to it. A stale value is safe, because it only keeps data longer.
- A new leader first applies all committed entries and projects them, reserves an epoch, reads the sink's
  position and resumes. The sink discards what it already has.
- A voter that rejoins through a snapshot lacks history for the gap. It must copy a peer's hot and history
  stores, reusing ADR 0074's base copy. Until then it may lead but must not export, and an alert metric
  shows it.
- Observers keep no history and never export. After a promotion they are subject to
  https://github.com/nanobpm/nano-bpm/issues/4381.

The cost is projection on every voter, roughly RF times the read-model CPU and disk writes. It is paid
only when a sink is configured.

**Prerequisite: deterministic projection.** Two replicas must produce the same record for the same instance and
`revision`. They do not today: the projector stamps `endDate` from its own wall clock (ADR 0074, section 3).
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
- Migration needs free disk space for a second copy of the retained history.
- With a sink and quorum replication, followers do much more work.
- Deleting an instance's history becomes a message to every partition, and message-subscription events grow by
  the ancestor path.
- In `off` and `archive` mode, the incomplete records from the old terminal archive stay on disk for good.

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
   - crash and interleaving tests for section 1, including a replayed amendment, a change after the bucket was
     dropped, and a crash at each step of a retraction;
   - deletion tests for a tree whose intermediate instance has expired, and for a remote correlation that is
     projected after the deletion;
   - migration tests with an interrupted archive recovery and with too little disk space, and one that
     `partial` instances survive every budget in `off` and `archive` mode;
   - a deterministic ratchet: hot-store pages, and pages written per completion, do not grow with the
     number of completed instances;
   - drain at 150k, 600k and 750k compared with the previous build in at least three runs each, since
     identical runs vary by 20–30%. The result is reported even if there is no gain.
2. **Query routing and merge**, with the three parity suites. The split becomes the default here, if
   slice 1's drain numbers show no regression.
3. **Sink contract in nano-exporter.** Records, positions, fencing, `accepted`/`acked`, the replication
   gate, deterministic projection and projection on voters. Tested with a leader change during export, and with
   a deletion of one evaluation, of a tree and of its remote correlations, before and after local expiry. A guard
   test requires every event that can remove a row from `PROCESS_INSTANCE_HISTORY_TABLES` after the instance
   ended to produce a `removed` key or a `delete`.
4. **Postgres target**, including replica progress by LSN and the opt-in query proxy.
5. **Parquet target** on S3-compatible storage.

## Open questions

- How much drain improves. If slice 1 shows no gain, the case for the split rests on retention cost, disk
  use and the sink.
- Bucket size and age limits, to be tuned with slice 2's search latency.
- Whether an instance that completes on an interim leader reaches the returning owner's read model today.
  Followers do not project, so there may already be a gap. Slice 3 needs a test for it.
- How a settled orphan-sweep retirement gets a `position`, since no event produced it and replicas may
  settle it at different times. It must not enter the outbox below a position already sent. Slice 3 must
  settle this, probably by replicating the settlement.
- How history that existed before a sink was configured is sent. It has no outbox entries. A backfill must not
  advance the acknowledged position, and `archive` mode must keep those buckets until it is done.
- How standalone decision evaluations and audit entries without an instance should be retained.
