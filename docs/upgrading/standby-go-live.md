# Moving a single node to a new host or release

A standby copies a running single node, follows it, and takes over with a short pause in writes. The
design is [ADR 0074](../adr/0074-standby-catch-up-and-planned-go-live.md).

**Before an upgrade, know the way back.** Going back is free until the new node writes its first
event, hands out its first job, or stores, deletes or expires its first document. After that, a newer release cannot hand over to an older one: the only way back is a restore
from backup, which loses the writes since the switch.

## Before you start

- The source is a single node with `NANOBPMN_STANDBY_SOURCE=1`, `NANOBPMN_INTERNAL_ADDR`,
  `NANOBPMN_STANDBY_OUTBOX` and a cluster secret. The standby uses the same secret.
- When the source has a local document store (`NANOBPM_DOCUMENT_STORE=local`), its documents move to
  `<dir>/external/documents`. Set `NANOBPM_DOCUMENT_STORE=local` and
  `NANOBPM_DOCUMENT_STORE_PATH=<dir>/external/documents` for `go-live` and for every later start on
  `<dir>`. With any other document store both exit 2 without changing anything on the source. If
  `<dir>/external/documents` goes missing after the attach, `follow`, `go-live` and a start on `<dir>`
  fail rather than go on with an empty store: restore it, or attach again before the go-live. The
  source must be the only process that writes to its document directory. In-memory documents do not
  move.
- Go-live and rollback do not run on Windows, on either side: a power loss there could undo a recorded
  fence, and both nodes would lead.
- **Never start a fenced source, a standby that has not gone live, or a rolled-back new node with a
  release that lacks this feature.** An older binary ignores `handover.json`, so it would lead next to
  the other node.
- The new node keeps the source's store layout: one node, one partition, the segmented journal, and the
  journal and `read-model.sqlite` both in `<dir>`. `go-live` exits 2 before it asks the source for
  anything if `NANOBPMN_JOURNAL_SEGMENTED=0`, `NANOBPMN_PARTITIONS` or `NANOBPMN_NODES` says
  otherwise. Every later start on `<dir>`, also after a further go-live and its rollback, checks the
  same and refuses without changing `<dir>`:
  correct the setting and start it again.
- Run `go-live`, and later the server on `<dir>`, with the source's history retention settings
  (`NANOBPMN_HISTORY_RETENTION`, `NANOBPMN_HISTORY_MAX_INSTANCES`, `NANOBPMN_HISTORY_RETENTION_MB` and
  the same kind of archive). They are not part of the copy, and other settings could delete history the
  source kept. `go-live` refuses a difference before the source pauses writes. Change them after the
  switch. The archive directory itself must differ.
- Two nodes never share one history archive directory. The second one to start refuses.

## Go live

```bash
nanobpm-gateway-rest-server standby attach  --source <source URL> --data-dir <dir>
nanobpm-gateway-rest-server standby go-live --source <source URL> --data-dir <dir> \
  --new-leader https://new.example.com --serve
```

`<source URL>` is the source's internal listener. `go-live` follows the source until its lag has been
under 1,000 events and document changes for 2 seconds (`--max-lag-events`, `--ready-ms`). Before that it reads
every document once and checks its content hash, and both nodes read their whole history once. Then the
source stops writes, uploads and deletions (they answer 503; downloads go on), the standby applies the
rest, and the source compares five things with its own: the engine state, what the engine goes on from
(key allocator, timers, buffered messages), the job locks, the documents and the history. If they agree,
the source fences itself durably and the standby leads. Without `--serve`, start the server on `<dir>`
yourself. Then move the client address.

On 15.9 GB of data the pause was 2.6 s, without the change of the client address
([measurement](../adr/0074-standby-catch-up-and-planned-go-live.md#implementation-notes-measured-write-pause-4537)).
The attach before it took 45 minutes, while the source kept serving. Go live at a quiet time: the source
refuses to stop writes while its own read model is more than `--max-lag-events` behind.

The old source answers every request with 503 and an `x-nano-new-leader` header, also after a restart.
Reading the history takes longer on a large data directory, but the source serves meanwhile. It
deletes no old history until the go-live ends, so leave some free disk space. If anything
differs, the message names it, nothing is fenced, and the source serves on:
remove `<dir>`, attach and go live again. If it differs again, restart the source first, so that it
takes a new base copy.

Audit log entries of commands the source rejected after the base copy stay on the source.

Writes paused on the source for up to `NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS` (30 s) resume if the
go-live does not finish. To allow a longer pause, set it on the source and also for the `go-live`
command, which waits that long for the source to stop writes.

A job locked before the switch stays locked, and its worker can complete it on the new node. A worker
that did its work but could not report it sees the job again after the lock expires, as after any
restart.

## If something fails

A source that accepts the connection but sends nothing for 30 s ends `attach`, `follow` and `go-live`
with exit code 1. Only the base copy has no such limit, as the source sends nothing while it writes it.

Start the source again if it stopped, then run the same `go-live` command again. It continues from
`handover.json` in its data directory.

| Exit code | Meaning | What to do |
|---|---|---|
| 0 | This node leads. | Start the server if you did not use `--serve`. |
| 1 | It failed; the message says why. | Fix the cause and run it again. |
| 2 | Wrong usage or configuration. | Correct the command. |
| 3 | The copy can no longer follow the source, for example because the source restarted. | Remove `<dir>`, attach and go live again. |
| 4 | The source ended the follow. | Read the message. |
| 5 | It is unknown whether the source is fenced. This node does not lead. | Start the source on its own data directory, not a backup, and run it again. If the source does run there and serves clients, it restarted before the fence: remove `<dir>`, attach and go live again. |

If the source is gone for good, power it off or detach its volume, then add
`--source-unreachable --confirm-source-stopped`. **Nothing can check that statement: a source that
comes back would lead too.** Events and document changes the standby had not received are lost, and so
are job locks the source never journaled: those jobs are handed out again. None of the comparisons
above can run.

## Go back before the first write

The new node counts any event as a write, including a timer, any job it handed out, and any document it stored, deleted or expired. Stop it and run on its host:

```bash
nanobpm-gateway-rest-server standby rollback-release --data-dir <dir> --proof release.json
```

It refuses if the node has written anything, handed out a job or changed a document. Stop the old source, copy `release.json` to its host, run
the next command there, and start it:

```bash
nanobpm-gateway-rest-server standby rollback-resume --data-dir <source dir> --proof release.json
```

The new node's directory never leads again. Both commands can be repeated after a crash.
