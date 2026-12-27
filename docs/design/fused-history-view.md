# Fused history view (https://github.com/nanobpm/nano-bpm/issues/1783)

One view over the hot read model and the history archive that
archive-then-prune (https://github.com/nanobpm/nano-bpm/pull/2272) moves
evicted instances into.

[ADR 0075](../adr/0075-hot-and-history-read-stores.md) (proposed) would replace
this cold-read path with a searchable local history store.

## Decision: bounded engine reads over NDJSON.gz (replaces ATTACH + UNION ALL)

The original idea was to `ATTACH` sealed cold databases next to the hot read
model and `UNION ALL` the two. **That design is replaced.** The archive stays
what archive-then-prune shipped:

- segments `history-p<partition>-<YYYYMMDD>-<seq>.ndjson.gz`, one JSON line per
  instance holding every read-model table row for it (`format` versioned);
- a per-partition manifest `manifest-p<partition>.ndjson` with one line per
  segment: `file`, `instances`, `minKey`, `maxKey`, `bytes`, `archivedAtMs`.

Nothing in that format can be attached or unioned, so the **engine reads cold
data itself through a bounded read path**
(`server/crates/nano-server-storage/src/history_cold.rs`). There is no sidecar:
we ship one binary, and a sidecar would add a deployment and an auth surface
for no gain at this size.

### Bounded reads

Every cold read runs under a `ColdBudget` (segments, decompressed bytes,
records and wall time per request; defaults 64 segments, 256 MiB, 10 000
records, 5 s) on a blocking thread with an outer timeout, so a history query
cannot stall a request handler or the engine. A read the budget stops is
reported as truncated, together with the budget that stopped it.

### Schema drift

An archived record is decoded through the read model's own row mappers
(`ArchivedInstance::{process_instance_row, variable_rows, incident_rows}` in
`read-model/src/store.rs`), the code the live read model uses, so a hot row and
its archived copy decode identically (pinned by
`archived_rows_decode_identically_to_the_live_rows`). Records of an unknown
`format` are counted as corrupt, never guessed at.

### Sealed segments (https://github.com/nanobpm/nano-bpm/issues/2677)

The NDJSON.gz segment and its manifest line stay the source of truth. When the
writer rotates away from a segment (day change or size limit) it seals the
closed segment into a SQLite sidecar `<segment>.ndjson.gz.sqlite`. A
restarted writer never reopens an existing segment, so on open it also queues
every manifest-listed segment that has no valid sidecar yet (the previous
writer's open segment) with the manifest's acknowledged count
(`server/crates/nano-server-storage/src/history_seal.rs`): a `records` table
(`ord`, `instance_key`, `format`, `record` — the archived line verbatim, so the
record `format` version is kept) indexed on `instance_key`, plus a `meta` table
(`sealFormat`, `segment`, `segmentBytes`, `records`).

- A segment is sealed only when it reads back clean and its record count equals
  what the manifest acknowledges; sealing is best effort and runs after the
  acknowledgement, so it never fails an append or delays its durability. It
  does add latency to the append that runs it (a re-read of one segment plus a
  SQLite write): queued seals are drained one segment per append.
- The bounded cold read uses a sidecar only while it is valid (known
  `sealFormat`, same segment name, segment length unchanged); otherwise it reads
  the gzip segment as before. Point lookups become one indexed query; scans
  read the sidecar in append order under the same `ColdBudget`.
- Sidecar and gzip reads return identical records. Every row's
  `instance_key` column must match the key in its payload (checked on open and
  per streamed row; a mismatch makes the sidecar unusable, so the gzip segment
  is read — never a silent miss). `record` keeps the line minus its `\n`
  (including any `\r`), so the record-size cap measures the same bytes as the
  gzip reader (`sealFormat` 2; format-1 sidecars are re-sealed).
- Tools can attach sidecars directly:
  `ATTACH 'history-p1-20260101-0000.ndjson.gz.sqlite' AS seg; SELECT record FROM seg.records WHERE instance_key = 42;`
- When pruning the archive, delete a segment's sidecar with it. A sidecar
  without its segment is never read.

SQLite over Parquet: SQLite is already linked and gives indexed point lookups
and `ATTACH` with no new dependency; Parquet would add an arrow/parquet stack
for a columnar-scan win that whole-record, per-key history reads do not use.

## Surfaces (console API)

> **Experimental: deletion coverage incomplete.** Cold reads (both surfaces
> below) are off unless `NANOBPMN_HISTORY_COLD_READS=1` is set. With the flag
> off, reads are hot-only (get-by-key misses answer 404, `include=archive`
> returns hot rows with an `available: false` notice), so deleted history can
> never come back from the archive. Turning it on by default is gated on
> https://github.com/nanobpm/nano-bpm/issues/2716,
> https://github.com/nanobpm/nano-bpm/issues/2717 and
> https://github.com/nanobpm/nano-bpm/issues/2734.

- **Get by key**, `GET /console/api/instances/{key}`: when the hot read model
  misses, the manifests' key ranges pick the candidate segments, which are read
  newest first. A hit is returned with `instance.archived: {segment,
  archivedAt}`, with variables and incidents from the archive and no live jobs or
  tokens (an archived instance is terminal).
- **List**, `GET /console/api/instances?include=archive`: hot and archived rows
  merged newest first (by key) and de-duplicated with the hot row winning (the
  two overlap until pruning commits), under the same state and incident
  filters. The page carries an `archive` **completeness notice**: `complete`,
  `available`/`reason`, `truncated`/`truncatedBy`, per-partition
  `segmentsTotal`/`segmentsScanned` with the archive-time range `from`–`to`
  scanned, unreadable segments, and corrupt records. A truncated or degraded
  read is never presented as complete. Without `include=archive` the archive is
  never touched.

## ProcessOS analytics over archived history (https://github.com/nanobpm/nano-bpm/issues/2676)

ProcessOS builds its DuckDB analysis view (`processos/src/analysis.rs`) from the
hot traces **and** archived history. It does not open the NDJSON.gz segments
itself: it pages `GET /console/api/instances?include=archive` on the target Nano
(`NanoClient::archived_history`), so the archive is still read by exactly one
implementation — the bounded `history_cold` path, with its manifest key/time
ranges, `ColdBudget`, deletion tombstones and the `NANOBPMN_HISTORY_COLD_READS`
switch — and deleted history cannot resurface in analytics.

- Archived rows land in `archived_instances` (no key repeats `instances`: the
  server de-duplicates with the hot row winning). Only the read-model row
  survives eviction, so there are no `jobs`/`incidents` rows for them.
- The completeness notice is kept verbatim in `archive_coverage` (one row),
  `archive_partitions` and `archive_unavailable`, and in the investigation's
  `dataset.archive`. Pages are merged pessimistically (complete only if every
  page was); stopping at the row limit before the end of the list is reported
  as `truncatedBy: "limit"`. A failed request, an older Nano without the fused
  view, or a captured dataset yields `available: false` with a reason — never
  an empty, complete archive.

## Deleted history stays deleted

The NDJSON archive is append-only, so explicitly deleted history (#1948) is
still in its segments. Every deletion also writes an instance-deletion
tombstone (the root and each resolved call-activity descendant) to the read
model's `deleted_process_instances` table, in the same transaction that
removes the live rows. Both cold paths consult it: get-by-key answers 404 for
a tombstoned key, and `include=archive` skips tombstoned rows (items and
total). Tombstones survive restarts and every schema rebuild. A sweeper (at
boot, then hourly) drops a tombstone only once no retained segment's manifest
key range can hold its key, and never within an hour of the deletion (an
archive append in flight); when the archive cannot be fully read it drops
nothing. The archive format is unchanged.

## Deletions before the v31->v32 upgrade

A store upgraded from v31 or older already projected its history deletions
without tombstones, and the engine state does not keep them, so they cannot
be backfilled (https://github.com/nanobpm/nano-bpm/issues/2715). The upgrade
records its instant in `meta` (`instance_history_deletion_coverage_from_ms`,
carried across every schema rebuild). A cold read of a record archived before
the upgrade cannot prove the instance was not deleted, so it reports the
record as unavailable: get-by-key answers 503, and `include=archive` hides it
and marks the page incomplete. Records archived after the upgrade are served
normally, and the pre-upgrade ones age out with archive retention.

"Before the upgrade" is decided by append order, not by the wall clock
(https://github.com/nanobpm/nano-bpm/issues/3046): a clock that jumped
backward across the upgrade would otherwise date a pre-upgrade record after
it. The upgrade also records a durable boundary in `meta`
(`instance_history_deletion_coverage_from_seq`): the number of entries the
shard's archive manifest held, which never rotates. Each cold-read record
carries the manifest position of the entry that acknowledged its batch, and
is covered only past the boundary. The boundary starts pending (`-1`, nothing
covered) and is set once: by the pruner of a directory archive, which holds
the writer lock and counts the manifest before its first append, or else by
the first cold read that reads the shard's manifest to its end. Any count
taken after the upgrade bounds every earlier entry, so the later count is
still sound, only more conservative. A store whose coverage was started by
an older build (an instant, no boundary) is given a pending boundary on
open, so it too is bounded by manifest position, never by the clock. A
record read from a segment that was not read completely and consistently
(torn tail, record-count mismatch, budget stop) carries position `0` and is
never covered.

## Follow-ups

- Console badge and completeness notice: https://github.com/nanobpm/nano-bpm/issues/2675
- ProcessOS over archived history: https://github.com/nanobpm/nano-bpm/issues/2676 (done, see above)
- Sealed SQLite/Parquet segment format: https://github.com/nanobpm/nano-bpm/issues/2677 (done: SQLite sidecars, see above)
- Cold reads for exporter-backed archives: https://github.com/nanobpm/nano-bpm/issues/2678 (done: nano-exporter keeps a readable directory archive, `NANO_EXPORTER_ARCHIVE_DIR`, and serves its manifests and segments; the node reads them with the same reader and `ColdBudget`, see `history_cold_remote.rs`)
- Keep tombstones until in-flight archive appends finish: https://github.com/nanobpm/nano-bpm/issues/2716
- Restrict cold reads to owned partitions: https://github.com/nanobpm/nano-bpm/issues/2717
- Hot/cold merge-order tests and a cold-read concurrency limit: https://github.com/nanobpm/nano-bpm/issues/2734
