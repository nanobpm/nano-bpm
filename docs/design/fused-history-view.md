# Fused history view — scoping notes (https://github.com/nanobpm/nano-bpm/issues/1783)

Status: draft, awaiting a scoping decision.

## What landed in #1781 (https://github.com/nanobpm/nano-bpm/pull/2272)

The cold archive is **not** the format #1783 assumes:

- Segments are `history-p<partition>-<YYYYMMDD>-<seq>.ndjson.gz` (gzip members of
  versioned JSON records), not sealed SQLite files or Parquet.
- The manifest is `manifest-p<partition>.ndjson` in the archive directory
  (`file, instances, minKey, maxKey, bytes, archivedAtMs`), not a table in the hot store.
- A remote target goes through nano-exporter (`remote_sink.rs`).
- `history_archive::read_segment` already streams a segment back through the
  read model's versioned decoder.

So "read-only `ATTACH` + `UNION ALL`" is not available on the cold side without
first changing the segment format.

## Open decisions

1. Cold format: keep NDJSON.gz (get-by-key via manifest key range + `read_segment`;
   list/search by scan) or change the archive writer to sealed SQLite / Parquet.
2. Engine reads cold data itself vs delegating cold lookups to a sidecar
   (ProcessOS / nano-exporter) — the issue lists this as an open question.
3. Slicing: the issue spans storage, REST (OpenAPI/codegen), Console and ProcessOS;
   one PR for all of it is very large.
