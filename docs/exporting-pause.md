# Pausing exporting (`/v2/exporting/pause`)

Nano serves the Camunda exporting control API (#3276):

- `POST /v2/exporting/pause` hard-pauses exporting on every partition.
- `POST /v2/exporting/pause?soft=true` soft-pauses it: exporters keep
  exporting, but compaction stops at the position acknowledged when the pause
  took effect (#3430).
- `POST /v2/exporting/resume` resumes it.
- `GET /v2/exporting` reports the aggregated phase across partitions
  (`MIXED` unless every partition agrees). The status is **leader-confirmed**:
  each partition's phase is read from its leader after a read barrier, not
  from every replica (#3740). A lagging follower may briefly still be
  exporting while the endpoint returns `PAUSED`, so do not treat the response
  as confirmation from every replica.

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

## Held batches grow with the pause's duration

A hard pause is an explicit operator action, and it has a memory cost. While
paused, each partition's exporter holds every newly committed export batch **in
memory**, in order, and releases them on resume. Work keeps committing during a
pause (for example, repeating timers on running instances fire), so the held
batches grow for as long as the pause lasts, with no upper bound. Keep hard
pauses short (for example, the length of a backup) and always resume.

To watch it:

- The gauge `nanobpm_exporting_paused_held_bytes` reports the JSON-encoded bytes
  of the events currently held across all partitions on the node, including
  boot-tail events held after a restart during a hard pause. It returns to `0`
  on resume.
- The exporter logs a warning when a partition's held bytes first reach 16 MiB
  and again each time they double.

Keeping the paused suffix in the journal, and re-reading it on resume instead
of holding it in memory, is tracked in #3624.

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
