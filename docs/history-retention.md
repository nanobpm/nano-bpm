# Read-model history retention

The read model (`read-model.sqlite`, one shard per partition) keeps the
history of process instances: the instance, its variables, jobs, incidents,
user tasks and element instances. It grows with every instance that
completes. This page says how the node bounds that growth. The design comes
from https://github.com/nanobpm/nano-bpm/issues/1781.

**Principle:** the node never deletes history that the operator has neither
archived nor agreed to lose. Under disk pressure it rejects new work first. It
does not delete history and it does not crash.

## Modes

Set the mode with `NANOBPMN_HISTORY_RETENTION`.

| Mode | When it applies | What happens to old terminal instances |
|---|---|---|
| `off` | **The default when no archive directory is set** | Kept. Disk use is bounded by disk-pressure degradation (see below). |
| `archive` | **The default when `NANOBPMN_HISTORY_ARCHIVE_DIR` is set** | Written to the archive and `fsync`ed, then deleted. If the archive fails, nothing is deleted. |
| `drop` (`adaptive`, `auto` and `dynamic` are legacy aliases) | Opt-in | Deleted without an archive. Each batch is logged at WARN and counted. |
| fixed cap (`NANOBPMN_HISTORY_MAX_INSTANCES=<n>`) | Opt-in, legacy | The newest `n` terminal instances are kept and the rest are deleted without an archive. Each batch is logged and counted. |

`NANOBPMN_HISTORY_RETENTION=archive` without an archive directory resolves to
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
  stays disabled for that shard. Give every node its own archive directory.

Each record has the form
`{"format":1,"instanceKey":<key>,"tables":{"process_instances":[…],"variables":[…],"jobs":[…],…}}`.
It contains every row of every instance-scoped read-model table, keyed by
column name.

The node deletes a batch only after the segment and the manifest line are
`fsync`ed. A crash between the archive write and the delete can archive a
batch twice. Deduplicate on `instanceKey`.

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

## Observability (Prometheus)

| Metric | Meaning |
|---|---|
| `nanobpm_history_retention_mode{mode}` | `1` on the active mode (`off`, `archive`, `drop` or `fixed`) |
| `nanobpm_history_storage_bytes{kind}` | `read_model` (at startup), `terminal_archive` (at startup; the never-pruned #831 terminal-audit archive, #2274), `budget`, `disk_free`, `reserve` |
| `nanobpm_history_evicted_instances_total{mode}` | Evicted instances: `archive` (archived first) or `drop` (deleted without an archive) |
| `nanobpm_history_archive_failures_total` | Batches the archive did not acknowledge. These were rolled back, so nothing was deleted. |
| `nanobpm_history_archive_stalled` | `1` while an archive append has outlived its timeout and is still blocked |
| `nanobpm_history_archive_last_success_timestamp_seconds` | Time of the last acknowledged archive batch. Archive lag is now minus this value. |
| `nanobpm_disk_pressure_degraded` | `1` while new process instances are rejected for disk pressure |
| `nanobpm_disk_pressure_unmeasurable` | `1` while no protected volume can be measured, so the rail fails open |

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
