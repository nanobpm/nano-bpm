# Pausing exporting (`/v2/exporting/pause`)

Nano serves the Camunda exporting control API (#3276):

- `POST /v2/exporting/pause` hard-pauses exporting on every partition.
- `POST /v2/exporting/pause?soft=true` soft-pauses it: exporters keep
  exporting, but compaction stops at the position acknowledged when the pause
  took effect (#3430).
- `POST /v2/exporting/resume` resumes it.
- `GET /v2/exporting` reports the phase aggregated over every replica of
  every partition (#3740): it is a single phase only when every replica
  reports it, and `MIXED` otherwise (a pause or resume still in flight, or a
  lagging follower). When a replica cannot be reached the endpoint answers
  `503` rather than a phase. Backup tooling should treat only `PAUSED` and
  `SOFT_PAUSED` as confirmation that exporting is paused.

With authorizations enabled, all three endpoints require `EXPORTER:PAUSE`
(Zeebe's permission). A caller without it gets `403 FORBIDDEN` and no phase,
including on the status read and when the gateway forwards to a partition
leader (the check runs on the node that serves the phase).

While exporting is paused (hard or soft), the journal is not compacted past
the position the exporter had acknowledged when the pause took effect. The
hold is recorded in the same transaction that reads the acknowledged position,
so a concurrent acknowledgement cannot slip past it. A follower that adopts a
leader's snapshot takes the phase from the adopted state, and a read model
reprojected from the engine snapshot after a wipe restores the engine's phase,
holding compaction at the journal floor.

The exporter persists the request revision of the phase it recorded with the
hold. On a restart, phase changes can reach it out of log order: an older
pending snapshot-adoption marker, or an older resume replayed from the
unacknowledged tail. A change older than the recorded one is ignored, so it can
neither lift a newer pause's hold nor let the replayed pause reinstall the hold
at a later position. A pause recorded by an older release carries no revision.
At boot, before the tail replays, it adopts the recovered engine state's revision
when the engine is in the same phase, so a replayed older pause and resume cycle
is rejected and the hold stays at the original pause boundary. Otherwise a
revisioned change keeps the legacy hold until the next ordered resume lifts it. While a restored adoption leaves the boot tail held by a
hard pause, its final read-model reconcile waits for a later boot, so changes
behind the pause never reach the projection early.

With `NANOBPMN_READ_MODEL_REPLICAS=voters` (#4603), a hard pause also stops the
read model of every voter, and a replica reports `PAUSED` only once its own has
stopped. A voter keeps the entries behind the pause in a bounded queue in
memory; if they do not fit, it copies the store of a complete node after the resume.

## The held suffix stays in the journal (#3624)

While a hard pause is in effect, work keeps committing (for example, repeating
timers on running instances fire). On the segmented journal (the default,
single- or multi-partition), each partition's exporter does **not** keep those batches in
memory: the journal writer stamps every export batch with its position in the
partition's log, and the paused exporter keeps only the position ranges. On
resume it re-reads the ranges from the journal, one segment at a time, and
exports them in their original order, in batches within the projection's limit
that never split a command. The compaction hold recorded on the pause
keeps those segments on disk until they are exported, so a long pause costs
disk (the uncompacted journal), not memory.

A few things are still held in memory during a hard pause, because they cannot
be re-read from the journal:

- control markers: snapshot-adoption reseeds and the projection fences queued
  just before the pause (one small entry each). No fence is queued during a hard
  pause: a read or deletion that needs one fails at once with a retryable 503.
  At any time at most 1024 fences per partition are queued; one more fails the
  same way;
- the boot-tail events held after a restart during a hard pause (already in
  memory from recovery);
- after a snapshot adoption marker inside a pause, every later batch of that
  pause (the reseed re-bases the shard, so the exporter does not reason about
  log positions across it). The journal keeps stamping positions after an
  adoption (from the log position the adopted snapshot covers, #4012), so
  every later pause is journal-backed again;
- every batch on the in-memory journal, which the exporter cannot re-read.

A hard pause is refused (503) on the legacy single-file journal
(`NANOBPMN_JOURNAL_SEGMENTED=0`, #4009): its batches carry no journal position,
so the paused suffix could only be held in memory. Use a soft pause there, or
enable segmented journals.

To watch what is held in memory:

- The gauge `nanobpm_exporting_paused_held_bytes` reports the JSON-encoded bytes
  of the events currently held in memory across all partitions on the node. It
  returns to `0` on resume. Journal-backed ranges do not count toward it.
- The exporter logs a warning when a partition's held bytes first reach 16 MiB
  and again each time they double.

## The held suffix and the reconcilers (#3448)

Each shard's exporting gate owns one *held-suffix-pending* signal: set while
a hard pause is in effect or anything it held (boot tail or live batches) is
not delivered yet, cleared once the last released item was delivered. While
it is set:

- the boot and runtime orphan sweeps skip the shard (the runtime sweep also
  skips a partition whose engine is hard-paused, read with its live set), so
  an instance cancelled while paused is not retired as `Completed`;
- the boot guard (`boot_redelivered`) stays in place until every held
  boot-tail segment was delivered, so remote-index reconciliation and the
  deferred read-model deletion reconcile run only after the whole boot tail.

A hard pause returns `204` only once each local exporter acknowledged it in
effect: the pause batch, and so every export admitted before it, was
delivered. A stalled exporter yields a retryable `503`.
