# Moving a single node to a new host or release

A standby copies a running single node, follows it, and takes over with a short pause in writes. Use it
to move a node to another host, to upgrade it, or both at once. The design is
[ADR 0074](../adr/0074-standby-catch-up-and-planned-go-live.md).

- [Know the way back first](#know-the-way-back-first)
- [What moves and what stays](#what-moves-and-what-stays)
- [Requirements](#requirements)
- [Move a node](#move-a-node)
- [Upgrade a node](#upgrade-a-node)
- [Go back](#go-back)
- [If something fails](#if-something-fails)

"Old host" and "new host" name where a command runs. The first line of each command block says which, and
whether the server there must be stopped first. Stop a server with SIGTERM, for example with your service
manager. A test runs every command block on this page against real processes and checks the output shown
(`server/tests/standby_go_live_e2e.rs`).

## Know the way back first

| When | Way back | What you lose |
|---|---|---|
| Before the old node is fenced | None needed: the old node serves on. | Nothing |
| After the go-live, before the new node's first write | [Two commands](#before-the-first-write) return the lead. | Nothing |
| After the new node's first write | On the same release: move back with a new standby, as in [Move a node](#move-a-node). After an upgrade: [restore a backup](#after-the-first-write). | Same release: nothing. After an upgrade: **every write since the backup** |

A newer release cannot hand over to an older one. **So once the upgraded node accepts writes, going back
to the old release means a restore, and the writes since then are lost.** Take the backup before you
upgrade.

A write is any event, including one from a timer that comes due, any job handed out, and any document
stored, deleted or expired. On a node with timers or connected workers it can happen within a second.

## What moves and what stays

These move: deployments, instances, variables, jobs and their locks, timers, messages, incidents, users
and roles, cluster variables, the history, the audit log, the console settings, a history archive
directory, and the documents of a local document store.

These stay on the old host. Set them up on the new one yourself:

| Not moved | What to do |
|---|---|
| Environment variables and the config file, including stored secrets (`NANOBPMN_SECRET_*` and the like) | Configure the new node the same way. |
| Cluster CA, TLS certificates and keys | Provide them on the new host. |
| Console projects and workers (`NANOBPMN_WORKSPACE_DIR`, `NANOBPMN_PROJECTS_DIR`) | Copy the directories. |
| History archive in S3 or at an endpoint | It stays where it is. Configure the same kind of archive on the new node. |
| Documents of an in-memory document store | They are lost, as in any restart. |
| Job statistics | They start again at zero. |
| Trace file (`NANOBPMN_TRACE_FILE`) | Copy it if you need it. |
| Audit log entries of commands the old node rejected after the copy was taken | They stay in the old data directory. |

**Jobs stay at-least-once.** A job locked before the switch stays locked, and its worker can complete it
on the new node. But a worker that did its work and could not report it sees the job again after the
lock expires. Restarting the old node in step 2 releases all job locks, so jobs in progress are handed
out again then too. If a job has an external side effect, such as a payment or an e-mail, make it safe to
repeat: for example, send the job key as an idempotency key.

## Requirements

- **Old node:** a single node with one partition and the segmented journal, on a release after v0.30.1.
  Earlier releases cannot be a source: upgrade those by stopping the server.
- **New node:** the same release or a newer one.
- **Neither side runs Windows.** A power loss there could undo a recorded fence, and both nodes would lead.
- **Network:** the new host reaches the old node's internal listener (port 9080 below).
- **Same settings on both nodes:** `NANOBPMN_CLUSTER_SECRET`, `NANOBPMN_PARTITIONS`,
  `NANOBPMN_DURABILITY`, `NANOBPMN_LEAN_SNAPSHOT`, `NANOBPMN_JOURNAL_COMPRESS`, and the history retention
  settings (`NANOBPMN_HISTORY_RETENTION`, `NANOBPMN_HISTORY_MAX_INSTANCES`,
  `NANOBPMN_HISTORY_RETENTION_MB` and the same kind of archive). A difference is refused before writes
  pause. You can change the retention settings after the switch.
- **No split history on either node:** go-live cannot compare a read model that is split, so it refuses
  `NANOBPMN_HISTORY_SPLIT=1`. The age limit needs the split, so leave `NANOBPMN_HISTORY_MAX_AGE` unset on
  both nodes too. A node whose history is already split cannot be a source: upgrade it by stopping the
  server.
- **Layout of the new node:** the journal and `read-model.sqlite` are both in its data directory. Do not
  set `NANOBPMN_JOURNAL`, `NANOBPMN_READ_DB`, `NANOBPMN_NODES` or `NANOBPMN_JOURNAL_SEGMENTED=0`. Every
  later start checks this, and refuses without changing the directory.
- **Local document store:** the old node must be the only process that writes to its document directory.
  The documents move to `external/documents` in the new data directory, and must stay there.

- **History archive directory:** on the new host, set `NANOBPMN_HISTORY_ARCHIVE_DIR` to
  `external/history-archive` in the new data directory, for every command and for the server. Two nodes
  never share one archive directory: the second to start refuses.

**Disk space.** Add the document and history archive directories to the size of the data directory, then plan for:

| Host | Free space |
|---|---|
| Old | One more full copy, in the outbox. Also up to 512 MiB of held journal (`NANOBPMN_STANDBY_HOLD_BYTES`), and room to grow: the node deletes no old history during the go-live. |
| Old, for an upgrade | Also the backup, on the file system that holds it: up to one more full copy, as data that is already compressed does not shrink. A [restore](#after-the-first-write) needs one more, because it keeps the fenced directory. |
| New | One full copy, plus growth. For an upgrade, plan for two: a new release may rewrite stores. |

**Time.** On 15.9 GB of data the attach took 45 minutes while the old node served, and writes then paused
for 2.6 s, without the change of the client address
([measurement](../adr/0074-standby-catch-up-and-planned-go-live.md#implementation-notes-measured-write-pause-4537)).

## Move a node

The examples use the data directory `/var/lib/nanobpm/data` on both hosts. `old.internal.example.com` is
the old host, `https://new.example.com` reaches the new node directly, and `https://nano.example.com` is
the address your clients use. If the node requires authentication, add your credentials to the `curl`
commands.

### 1. Check the disk space

```bash
# old host
du -sh /var/lib/nanobpm/data
df -h /var/lib/nanobpm
```

```text
<size> /var/lib/nanobpm/data
Filesystem ... Mounted on
```

```bash
# new host
df -h /var/lib/nanobpm
```

```text
Filesystem ... Mounted on
```

If clients find the node through DNS, lower the TTL of the record now, for example to 60 seconds.

### 2. Set up the old node

If the node has no cluster secret yet, create one. Then copy the file to the same path on the new host.

```bash
# old host
(umask 077; openssl rand -hex 32 > /etc/nanobpm/cluster-secret)
```

Add these settings to the ones the node already has. The outbox must be outside the data directory.

```bash
# old host
export NANOBPMN_DATA_DIR=/var/lib/nanobpm/data
export NANOBPMN_CLUSTER_SECRET="$(cat /etc/nanobpm/cluster-secret)"
export NANOBPMN_STANDBY_SOURCE=1
export NANOBPMN_STANDBY_OUTBOX=/var/lib/nanobpm/outbox
export NANOBPMN_INTERNAL_ADDR=0.0.0.0:9080
```

Restart the node with them, and avoid another restart before the go-live. If the node does restart after
the attach, keep the copy and run the command you were at again (`follow` or `go-live`). With the same
release and settings it can go on from there. Attach again only if the command
[exits with 3 or 5](#if-something-fails) and tells you to. With a local document store that is always
needed, because the old node keeps the list of document changes only in memory.

```bash
# old host, server stopped
nanobpm-gateway-rest-server
```

```text
LISTENING_PORT=8080
```

Check that it is healthy:

```bash
# old host
curl -fsS http://localhost:8080/health
```

```text
"status":"healthy"
```

### 3. Copy the old node

On the new host, use the old node's other settings and these. The new node is not a source, so it does not
take over the three settings that step 2 added for that. Leave out the two document settings if the old
node has no local document store.

```bash
# new host
unset NANOBPMN_STANDBY_SOURCE NANOBPMN_STANDBY_OUTBOX NANOBPMN_INTERNAL_ADDR
export NANOBPMN_DATA_DIR=/var/lib/nanobpm/data
export NANOBPMN_CLUSTER_SECRET="$(cat /etc/nanobpm/cluster-secret)"
export NANOBPM_DOCUMENT_STORE=local
export NANOBPM_DOCUMENT_STORE_PATH=/var/lib/nanobpm/data/external/documents
```

The data directory must be empty or absent. The old node serves during the copy. To limit the load on it,
add `--rate-bytes-per-sec <n>`. After an interruption, run the same command again: it resumes.

```bash
# new host
nanobpm-gateway-rest-server standby attach \
  --source http://old.internal.example.com:9080 --data-dir /var/lib/nanobpm/data
```

```text
STANDBY_BASE_POSITION=<n>
STANDBY_READINESS=...
```

A copy starts where the old node's read model is. If that is more than the journal budget behind
(`NANOBPMN_STANDBY_HOLD_BYTES`, 512 MiB), the new node could not follow the copy. The attach then waits up
to 60 seconds for the read model to catch up. If that is not enough, it
[refuses](#the-attach-is-refused-because-of-the-hold-budget), and the old node serves on.

Go on soon. If the new node falls more than 512 MiB of journal behind, the old node stops holding the
journal for it, and you have to attach again. To wait longer, keep the command in step 4 running without
`--until-caught-up`, and stop it before the go-live.

### 4. Check before the go-live

Let the new node catch up. The command ends when nothing is missing.

```bash
# new host
nanobpm-gateway-rest-server standby follow \
  --source http://old.internal.example.com:9080 --data-dir /var/lib/nanobpm/data \
  --until-caught-up
```

```text
STANDBY_LAG position=<n> head=<n> events=0 bytes=<n> documents=0
```

Go on only if all of these are true:

- The last `STANDBY_LAG` line shows `events=0` and `documents=0`. `bytes` is the journal the old node
  still holds for the new one, so it need not be 0.
- The old node is still healthy (the check in step 2).
- The new host has the secrets, certificates and projects from
  [What moves and what stays](#what-moves-and-what-stays).
- You can change the client address now, and know [the way back](#know-the-way-back-first).
- For an upgrade: you have the backup, and it is readable.
- It is a quiet time. The old node refuses to stop writes while its own read model is more than 1,000
  events behind.

### 5. Go live

```bash
# new host
nanobpm-gateway-rest-server standby go-live \
  --source http://old.internal.example.com:9080 --data-dir /var/lib/nanobpm/data \
  --new-leader https://new.example.com --serve
```

```text
STANDBY_LEADING position=<n>
LISTENING_PORT=8080
```

With `--serve` the command becomes the server. Under a service manager, leave `--serve` out and start the
service, with the settings of step 3, as soon as the command exits 0. Writes stay paused until it runs.

What happens:

1. The new node reads every document and checks its content hash, and both nodes read their whole
   history. This can take long, but the old node serves meanwhile.
2. Once the lag has stayed under 1,000 events and document changes for 2 seconds (`--max-lag-events`,
   `--ready-ms`), the old node stops writes, uploads and deletions. They answer 503; downloads go on.
3. The new node applies the rest. The old node compares the engine state, what the engine goes on from
   (key allocator, timers, buffered messages), the job locks, the documents and the history.
4. If they agree, the old node fences itself durably and the new node leads. If anything differs, the
   message names it, nothing is fenced, and the old node serves on.

If the go-live does not finish, writes resume on the old node after at most
`NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS` (30 s). To allow a longer pause, set it on the old node and also for
the `go-live` command.

### 6. Move the client address

The nodes do not move the address. Do it as soon as `STANDBY_LEADING` appears:

| Clients reach the node through | Do this |
|---|---|
| A reverse proxy or load balancer | Change the upstream to the new node and reload. This is the fastest. |
| DNS | Point the record to the new host. Clients keep using the old node until the TTL ends, and some until they restart. |
| A floating IP address | Assign it to the new host. |

Until a client arrives at the new node, the old one answers each request with 503 and the header
`x-nano-new-leader`, also after a restart. Clients and workers that retry then go on by themselves.
Falcon streams close and reconnect.

Check the new node directly. `gatewayVersion` is the new node's release.

```bash
# new host
curl -fsS http://localhost:8080/v2/topology
```

```text
"gatewayVersion":"<version>"
```

Then check it through the client address. An error 503 means that the address still leads to the old node:

```bash
# new host
curl -fsS https://nano.example.com/v2/topology
```

```text
"gatewayVersion":"<version>"
```

Check that the old node is fenced. It restarts itself after the fence, so it can refuse connections for a
moment:

```bash
# old host
curl -si http://localhost:8080/v2/topology
```

```text
HTTP/1.1 503 Service Unavailable
x-nano-new-leader: https://new.example.com
```

### 7. Clean up

Leave the old node running, fenced, until no client uses it. Then stop it and remove the outbox:

```bash
# old host, server stopped
rm -r /var/lib/nanobpm/outbox
```

Keep the old data directory until you are sure that you do not need it.
**Never start it, a standby that has not gone live, or a rolled-back new node with a release that lacks
this feature (v0.30.1 or earlier).** An older binary ignores the fence and would lead next to the other
node.

## Upgrade a node

An upgrade is a move whose new node runs the new release. The slow first start of a new release happens
while the old node serves. **Read [Know the way back first](#know-the-way-back-first): after the first
write on the new release, only a restore brings the old release back.**

You can use a second host, or the same one. On the same host, give the new node another data directory,
another `PORT`, and its own copy of the binary. Start it without `NANOBPMN_STANDBY_SOURCE`,
`NANOBPMN_STANDBY_OUTBOX` and `NANOBPMN_INTERNAL_ADDR`: the fenced old node keeps that listener, and with
the same address only one of the two can start. `--source` still names the old node's listener. The disk
needs the space of all rows in [Requirements](#requirements).

### Upgrade step 1: check the release

Read the [upgrade notes](../upgrading.md) of every release in between. Install the new release on the new
host only, and check it:

```bash
# new host
nanobpm-gateway-rest-server --version
```

```text
nanobpm-gateway-rest-server <version>
```

### Upgrade step 2: set up the old node and back it up

Do step [1](#1-check-the-disk-space) of the move, and check the space for the backup too:

```bash
# old host
df -h /var/backups
```

```text
Filesystem ... Mounted on
```

Then do step [2](#2-set-up-the-old-node) of the move. While the node is stopped for its restart in step
2, make the backup, so that it stops only once:

```bash
# old host, server stopped
(umask 077; tar -C /var/lib/nanobpm -czf /var/backups/nanobpm-data.tar.gz data)
tar -tzf /var/backups/nanobpm-data.tar.gz
```

```text
data/
```

The API is down while the archive is written. Back up a local document directory at the same time. Keep
the old binary too.

### Upgrade step 3: copy, check and go live

Do steps [3](#3-copy-the-old-node) to [6](#6-move-the-client-address) of the move, with the new release
on the new host. If the old release is newer, or writes something the new one cannot read, the attach
refuses and the old node serves on.

Decide quickly: check the new node before you move the client address, because it is still likely to have
no writes then. To go back, see below.

### Upgrade step 4: clean up

When you no longer want to go back, do step [7](#7-clean-up) of the move.

## Go back

### Before the first write

This works on any pair of releases. Stop the new node and release its lead:

```bash
# new host, server stopped
nanobpm-gateway-rest-server standby rollback-release \
  --data-dir /var/lib/nanobpm/data --proof /var/lib/nanobpm/release.json
```

```text
STANDBY_RELEASED proof=/var/lib/nanobpm/release.json
```

It refuses if the node has written an event, handed out a job or changed a document. Otherwise, stop the
old node, copy `release.json` to the same path on the old host, and lift the fence there:

```bash
# old host, server stopped
nanobpm-gateway-rest-server standby rollback-resume \
  --data-dir /var/lib/nanobpm/data --proof /var/lib/nanobpm/release.json
```

```text
STANDBY_RESUMED position=<n>
```

Start the old node as in [step 2](#2-set-up-the-old-node), and move the client address back. Both
commands can be repeated after a crash. The new node's directory never leads again: remove it before
another attach.

### After the first write

**On the same release**, nothing is lost: do the move again, from the new node to an empty directory on
the old host.

**After an upgrade**, restore the backup. Every write since the backup is lost, and workers may repeat
jobs that they completed since then. Stop the new node for good first, or both nodes lead. The old data
directory cannot be used: it is fenced. It stays as `data-fenced`, so the restore needs the space of one
more full copy. If that is missing, remove the outbox first.

```bash
# old host, server stopped
mv /var/lib/nanobpm/data /var/lib/nanobpm/data-fenced
tar -C /var/lib/nanobpm -xzpf /var/backups/nanobpm-data.tar.gz
```

Restore the document directory as well if you have one. Then start the old release as in
[step 2](#2-set-up-the-old-node), and move the client address back.

## If something fails

Start the old node again if it stopped, then run the same `go-live` command again. It continues from
`handover.json` in its data directory.

If the message says that the two nodes differ, remove the new data directory, attach and go live again. If
they differ again, restart the old node before the next attach, so that it takes a new base copy.

An old node that accepts the connection but then stays silent ends `attach`, `follow` and `go-live` with exit
code 1. During the fence it ends `go-live` with exit code 5 instead, because the old node may be fenced. How
long each command waits depends on the request:

| Request | Limit | What a healthy node may wait for |
|---|---|---|
| Attach handshake, document, history comparison | 30 s of silence | Nothing long. |
| Events (`follow`, `go-live`) | 5 min of silence | A long query or history deletion on the old node. |
| File of the base copy (`attach`) | 1 h of silence | A base copy that the old node writes for another `attach`. |
| Base copy (`attach`) | None | The old node sends nothing until the copy is written. If it is stuck there, stop the command. |
| Write pause (`go-live`) | `NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS` (30 s by default) plus 5 s | The last writes. |
| Fence (`go-live`) | About 1 min, with retries | The old node's restart. Exit code 5. |

| Exit code | Meaning | What to do |
|---|---|---|
| 0 | This node leads. | Start the server if you did not use `--serve`. |
| 1 | It failed; the message says why. | Fix the cause and run it again. |
| 2 | Wrong usage or configuration. | Correct the command. |
| 3 | The copy can no longer follow the old node, for example because it fell too far behind, or because the old node restarted with a local document store, another release or other settings. | Remove the new data directory, attach and go live again. |
| 4 | The old node ended the follow. | Read the message. |
| 5 | It is unknown whether the old node is fenced. This node does not lead. | Start the old node on its own data directory, not a backup, and run it again. If the old node does run there and serves clients, it restarted before the fence: remove the new data directory, attach and go live again. |

If the new data directory's `external/documents` goes missing after the attach, `follow`, `go-live` and a
start fail rather than go on with an empty store. Restore it, or attach again before the go-live.

### The attach is refused because of the hold budget

The attach exits with 1, and the message contains `past the hold budget` or `base copy refused`. The old
node serves on.
Do what fits the message, then run the same `attach` command again:

| The message says | What to do |
|---|---|
| The read model is still behind its journal, past the hold budget or before the newest snapshot. | Wait until it has caught up, for example at a quieter time. If it does not catch up, look for `read-model export failed` in the old node's log and fix that first. |
| The current journal segment is too large. | Wait for the old node's next snapshot. This happens only if the budget is smaller than a journal segment, or if you turned off the size limit of segments (`NANOBPMN_JOURNAL_SEGMENT_BYTES=0`). |
| The journal and documents grew past the budget during the copy. | Attach at a quieter time. If it happens again, restart the old node with a larger `NANOBPMN_STANDBY_HOLD_BYTES`, and plan the disk space for it. |

### The old host is lost

If the old host is gone for good before the go-live, the new node can lead with what it has received.
Power the old host off or detach its volume first. **Nothing can check that: an old node that comes back
would lead too.**

Events and document changes that the new node had not received are lost, and so are job locks that the old
node never journaled: those jobs are handed out again. None of the comparisons above can run.

```bash
# new host
nanobpm-gateway-rest-server standby go-live \
  --source http://old.internal.example.com:9080 --data-dir /var/lib/nanobpm/data \
  --new-leader https://new.example.com --serve \
  --source-unreachable --confirm-source-stopped
```

```text
STANDBY_LEADING position=<n>
LISTENING_PORT=8080
```
