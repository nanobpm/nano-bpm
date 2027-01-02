# Runbook: a three-machine cluster (RF=3)

How to run and repair a Nano BPM cluster of three nodes on three machines, where
every partition has three copies (RF=3). Such a cluster keeps working when one
machine is lost. It stops accepting writes when two are lost.

| Situation | Go to |
|---|---|
| Is the cluster healthy? May I touch the next node? | [Check that every node has caught up](#check-that-every-node-has-caught-up) |
| Reboot or service one machine | [Take one node down and up](#take-one-node-down-and-up) |
| Turn a single node into a cluster | [Grow a single node to three](#grow-a-single-node-to-three) |
| Install a new release | [Rolling upgrade](#rolling-upgrade) |
| A machine lost its disk or data directory | [Replace a node that lost its data](#replace-a-node-that-lost-its-data) |
| A machine gets a new name or address | [Change a machine's address](#change-a-machines-address) |
| Two machines are down | [Loss of two nodes](#loss-of-two-nodes) |
| Back up, or go back to a backup | [Backup and restore](#backup-and-restore) |
| Leaders change, or writes are slow | [Placement and timing](#placement-and-timing) |
| Processes use documents | [Document storage](#document-storage) |

**How this was tested.** The steps were run with server 0.30.1 and
`c8ctl-plugin-nano` 1.147.0 or the same multi-host code just before that release.
Three separate state homes on one computer stood in for the three machines, so
real network and hardware faults were simulated. Steps that were not run say so.

## Before you start

The examples use `a.example.com` (node 0), `b.example.com` (node 1) and
`c.example.com` (node 2), all on port 8080. `c8ctl nano` commands act only on
the machine you run them on. You need `c8ctl-plugin-nano` 1.147.0 or later.

For the first start, follow
[Multi-host clusters](https://github.com/jwulf/c8ctl-plugin-nano#multi-host-clusters-one-node-per-machine)
in the plugin README. It covers the shared secret, the listen address, the
firewall and TLS. If you already have a single node with data, follow
[Grow a single node to three](#grow-a-single-node-to-three) instead.

### Use quorum replication

**Set these two variables on every machine, before the first start and before
every later start:**

```bash
export NANOBPMN_REPLICATION=quorum
export NANOBPMN_DURABILITY=sync
export NANOBPM_API_TOKEN=...     # the same token on every machine
```

Without them the plugin starts nodes with `leader-durable` and `async`. That is
faster, but one node alone confirms each write, and some repairs then lose
confirmed work. The plugin does not store these settings, so put them where every
start finds them, such as the service definition. Do not change the replication
mode of a cluster that already has data.

This runbook assumes `quorum`. If your cluster runs `leader-durable`, read
[If the cluster runs leader-durable](#if-the-cluster-runs-leader-durable) first.

## Grow a single node to three

This turns a single node with data into a cluster of three nodes, and keeps its
running instances and its history. The node restarts once. After that it takes
work while the two new nodes copy its data. The number of partitions stays the same.

**How this was tested.** With three real server processes on one computer, under
load, and with each node killed before and after every step. No confirmed work was
lost. It was not run on three machines
([#4866](https://github.com/nanobpm/nano-bpm/issues/4866)), nor through
`c8ctl nano`, so the steps below use the server's own settings.

### Before you grow

- **Back up the single node** as in [Back up](#back-up). There is no way back to a
  single node without a backup, and an older release cannot open the data afterwards.
- All three nodes run the same release, and it has this feature.
- The two new nodes have **empty** data directories, that of `NANOBPMN_READ_DB`
  included, each with more free space than
  the existing node's data takes.
- **Documents are not copied.** If the node keeps them in a directory, all three
  nodes must mount that one directory, not copies of it (see [Document storage](#document-storage)).
  The growth does not start otherwise. Documents kept in memory are lost at the
  restart, as at any restart.
- Decide on `NANOBPMN_READ_MODEL_REPLICAS`. **Set it to `voters`** unless you accept
  the loss described here:

  | Value | After the growth, when the first node is lost |
  |---|---|
  | `voters` | Work continues, and searches find the full history on every node. Every node needs the disk space for all of it |
  | `owner` (the default) | Work continues, but **searches and history are gone** until the first node returns. If its disk is lost, its history is lost for good |

  `voters` has conditions of its own: see
  [Keep searches working when a node is lost](#keep-searches-working-when-a-node-is-lost).
- If the node has a history archive directory (`NANOBPMN_HISTORY_ARCHIVE_DIR`), all three
  nodes can use that same directory. With `voters`, also set
  `NANOBPMN_HISTORY_RETENTION=off` on all three: an archive directory turns on the
  deletion of archived history, and a node with `voters` refuses to start with that.
  The files already in the archive stay.

### Grow

1. Set the same values on all three machines. The existing node must be the
   **first** in the list:

   ```bash
   export NANOBPMN_GROW=1
   export NANOBPMN_NODES=http://a.example.com:8080,http://b.example.com:8080,http://c.example.com:8080
   export NANOBPMN_RF=3
   export NANOBPMN_RAFT=on
   export NANOBPMN_REPLICATION=quorum
   export NANOBPMN_DURABILITY=sync
   export NANOBPMN_READ_MODEL_REPLICAS=voters
   export NANOBPMN_CLUSTER_SECRET=...   # the same on every machine
   export NANOBPM_API_TOKEN=...         # the same on every machine
   ```

   Set `NANOBPMN_NODE_ID` to `0` on the existing node, and to `1` and `2` on the new
   ones. Keep the number of partitions of the existing node on all three.
2. Stop the existing node and start it with these settings and its own data
   directory. It converts its data and then takes work again, as a cluster of one.
   If it stops while it converts, start it again.
   A start that is refused for one of these settings has changed nothing.
3. Start the two new nodes. The growth starts by itself when both have answered.
4. Watch it on any node:

   ```bash
   curl -s -H "Authorization: Bearer $NANOBPM_API_TOKEN" http://a.example.com:8080/debug/layout
   ```

   It is finished when `layout.change` is gone and every entry of
   `layout.partitions` has the `voters` 0, 1 and 2. With `voters`, `projectors` lists
   all three nodes too. If it does not move, read `waitingFor`.
5. Remove `NANOBPMN_GROW` from the settings when you like. It has no effect any more.
   Keep all others.

**A node of a grown cluster cannot yet come back with an empty data directory, or without
one**, whatever `NANOBPMN_GROW` says. The other two keep working, but that node gets no
vote and no data. See [Replace a node that lost its data](#replace-a-node-that-lost-its-data).

**Until each partition has three voters**, the first node is still the only one
that must not be lost: if its disk is lost before that, so is its data. Its history
is safe only when the growth is finished. Any node may be restarted at any time, and
the growth then continues.

**All partitions stay with the first node** as their preferred leader. The other two
take over when it is lost, but the load is not spread.

| `waitingFor`, or the start error | What to do |
|---|---|
| `member 1 was not started with NANOBPMN_GROW=1, …` | Set it on that node, or upgrade the node, and restart it |
| `member 1 has other settings: …` or `has another NANOBPMN_READ_MODEL_REPLICAS` | Give all three nodes the same values |
| `does not have the same document directory as member 0` | Mount the shared directory on that node. A copy of the directory is not enough. If it is the same directory, wait: each node looks for the files the others leave in it (`.nano-mark-*`) every 30 seconds |
| `has … bytes of free disk space, and the data of member 0 needs …` | Free or add disk space |
| `needs a data directory` | Set `NANOBPMN_DATA_DIR` on that node |
| `NANOBPMN_GROW needs NANOBPMN_RAFT=1, …` | Set it on that node, and keep it after the growth |
| `has no data of a single node` | Node 0 must be the existing node, with its own data directory |
| `member 0: its data is not measured: …` | Nothing if the measurement has not finished yet. For any other reason, make the data directory of that node readable. It measures again after 30 seconds |
| `cannot use its document directory: …` | Make the document directory readable and writable for that node. If member 0 is named, do it there |
| `a cluster reads only …journal.jsonl, not the journal …` | The node ran with an unsegmented journal under another name. Rename that file as the message says, or move it away if it is out of date |
| `NANOBPMN_PARTITIONS is …, but the data in … has …` | Set the number of partitions the existing node has, on all three nodes |
| `already has data` | A new node needs an empty data directory, and an empty one for `NANOBPMN_READ_DB` if that is separate. The message names a file it found |
| `is from a member of another cluster` | Node 0 has old `read-model.voter.*` files beside its read model. Move them away |

### Cancel

```bash
curl -s -X POST -H "Authorization: Bearer $NANOBPM_API_TOKEN" http://a.example.com:8080/debug/layout/cancel
```

This stops the growth where it is. **It does not undo it**: a partition that already
has three voters keeps them, and then needs two of the three nodes. All other
partitions stay on the first node alone. The same holds for the group that stores
the layout: `voters` in the answer of `/debug/layout` shows whether the new nodes
vote in it.

To go on, send the same request to `/debug/layout/grow`. Only the node that leads
the layout group takes these requests. Another one answers `409` and names the
leader.

## Check that every node has caught up

**Take a node down only when all three nodes are up and caught up.** A node that
answers requests may still be behind. `/health` does not help: it still says
`healthy` on a node that has lost its majority.

Save this as `caught-up.sh`:

```bash
# caught-up.sh <partitions> <base URL of each of the 3 nodes>; needs NANOBPM_API_TOKEN
set -o pipefail   # a failed curl must count as DOWN
bad_args=
case "$1" in ''|0*|*[!0-9]*) bad_args=1 ;; esac
if [ "$#" -ne 4 ] || [ -n "$bad_args" ]; then
  echo "usage: caught-up.sh <partitions> <url> <url> <url>" >&2; exit 2
fi
partitions=$1; shift
for u in "$@"; do
  curl -fsS -m 5 -H "Authorization: Bearer $NANOBPM_API_TOKEN" "$u/debug/raft" \
    | sed "s|^|url=$u |" || echo "$u DOWN"
done | awk -v want="$#" -v parts="$partitions" '
  / DOWN$/ { print; bad = 1; next }
  { delete f; for (i = 1; i <= NF; i++) { split($i, kv, "="); f[kv[1]] = kv[2] }
    ok = f["state"] != ""   # a missing number would compare as 0
    split("partition node term leader applied", need, " ")
    for (i in need) if (f[need[i]] !~ /^[0-9]+$/) ok = 0
    if (!ok) { print f["url"] ": unreadable row: " $0; bad = 1; next }
    n++; p = f["partition"]; key[n] = p; node[n] = f["url"]; state[n] = f["state"]
    if (!((p, f["node"]) in had)) { had[p, f["node"]] = 1; seen[p]++ }
    app[n] = f["applied"] + 0; term[n] = f["term"]; lead[n] = f["leader"]
    if (f["state"] == "Leader") { leaders[p]++; lapp[p] = f["applied"] + 0; lterm[p] = f["term"]; lid[p] = f["leader"] } }
  END {
    for (p = 0; p < parts; p++) { expected[p] = 1
      if (leaders[p] != 1) { print "partition " p ": " leaders[p] + 0 " leaders"; bad = 1 }
      if (seen[p] != want) { print "partition " p ": reported by " seen[p] + 0 " of " want " nodes"; bad = 1 } }
    for (i = 1; i <= n; i++) {
      if (!(key[i] in expected)) { print node[i] " partition " key[i] ": not expected"; bad = 1 }
      if (state[i] !~ /^(Leader|Follower|Learner)$/) { print node[i] " partition " key[i] ": state " state[i]; bad = 1 }
      if (term[i] != lterm[key[i]] || lead[i] != lid[key[i]] || app[i] + 50 < lapp[key[i]]) {
        print node[i] " partition " key[i] ": behind (applied " app[i] ", leader " lapp[key[i]] ")"; bad = 1 } }
    print bad ? "NOT caught up" : "caught up"; exit bad }'
```

Run it with the number of partitions and the address of every node. The number is
`partitions` in `<state home>/cluster-topology.json`, and is 3 unless you chose
another with `--partitions`:

```bash
bash caught-up.sh 3 http://a.example.com:8080 http://b.example.com:8080 http://c.example.com:8080
```

It prints `caught up` and exits 0 when all three nodes answer and report every
expected partition, each partition has exactly one leader, and no node is more
than 50 log entries behind. Otherwise it names the problem and exits with an
error. A row with a missing or unreadable value also counts as a problem. The
script reads `/debug/raft`, which needs the API token from another machine.

Two other views are easy to misread:

- `/v2/topology` reports the version of **the node you ask** for every member.
  To check versions, ask each node itself.
- `/v2/topology` lists only the nodes that the node you ask hears from. A node that
  stops disappears from it after about 5 seconds, and one that starts appears within
  about a second of its first answer. It does not show whether a node has caught up.
- A process-instance search counts only the partitions of the node you ask. In
  one drill the three nodes reported 33, 30 and 27 of 90 instances. Add them up.
  With fewer partitions than nodes, a node that is the preferred leader of none
  reports 0, although it holds a full copy and can take over.
  With `NANOBPMN_READ_MODEL_REPLICAS=voters` every node counts all of them (see
  [below](#keep-searches-working-when-a-node-is-lost)).
- When a client reconnects to such a node to await an instance, the node asks the
  preferred leader first, and again at least every 2 s, because its own copy may
  have stopped following the partition. While the preferred leader does not
  answer, it uses the ends it keeps itself until the preferred leader has
  projected them. It keeps about 64 MiB of unprojected ends per partition. If the
  preferred leader stays away for longer than that covers, or is down when an older
  end is asked for, the await times out with `processCompleted: false`: ask again
  once the preferred leader is back. A node without a copy of the instance's
  partition asks the preferred leader, and the other copies while that is down.
- A node that would hold no copy of any partition refuses to start, because nothing
  would ever reach it. With one partition and `NANOBPMN_RF=3`, that is every voting
  node after the third. Without Raft, a node must own a partition.

## Take one node down and up

1. Run `caught-up.sh`. Continue only if it passes.
2. On the machine: `c8ctl nano stop`
3. Do the work.
4. On the machine: `c8ctl nano start`
5. Run `caught-up.sh` until it passes. Only then go to the next machine.

A plain `start` brings back the same node with the same peers and data.

**What to expect.** The other two nodes take over within about 2 seconds. Clients
connected to the stopped node must use another one. In the drills no pause in
writes was longer than 0.7 seconds, for a clean stop and for `kill -9`. All
confirmed instances were kept, and the node caught up within 2 seconds. A longer
outage or a busier cluster takes longer.

While a node is down, **completed** instances of the partition it owns cannot be
read (HTTP 503), unless
[every voter keeps the searchable data](#keep-searches-working-when-a-node-is-lost).
They come back with the node. The returned node does not take
its partition's leadership back, which is normal.

## Rolling upgrade

### Does the release support it?

1. Read the release notes of **every** release between yours and the new one, and
   the [upgrade notes](upgrading.md). A rolling upgrade is supported only between
   consecutive releases whose notes say so. Otherwise do a full stop.
2. In a clone of this repository, check for a known upgrade boundary:

   ```bash
   node scripts/upgrade-boundary.mjs straddled v0.30.0 v0.30.1; echo "exit $?"
   ```

   Exit 11 means there is none. Exit 10 prints the boundary, for example
   `0.19.0`: use a full stop. Any other exit code means the check failed.

Exit 11 alone is not permission. The release notes decide.

### Choose the plugin version

Each `c8ctl-plugin-nano` version contains one server release. Find a plugin version
that contains the release you just checked, and write it down. Its
[release tag](https://github.com/jwulf/c8ctl-plugin-nano/tags) has a file
`nanobpmn-binary.json` that names the server version:

```bash
curl -fsS https://raw.githubusercontent.com/jwulf/c8ctl-plugin-nano/v1.147.0/nanobpmn-binary.json
```

Install that exact version on every machine. **Do not use `c8ctl nano update` for
this:** it installs whatever is newest at that moment, which may be a release you
have not checked.

### Upgrade one node at a time

1. [Back up the cluster](#backup-and-restore). It is your only way back.
2. Run `caught-up.sh`. Continue only if it passes.
3. On one machine, with the plugin version you chose in place of `1.147.0`:

   ```bash
   c8ctl load plugin c8ctl-plugin-nano@1.147.0
   c8ctl nano stop
   c8ctl nano start
   ```

4. Run `caught-up.sh` until it passes, and check that this node runs the version
   you expect with `c8ctl nano status` on that machine.
5. Repeat steps 2 to 4 on the next machine.

If the cluster has [observers](adr/0072-observer-nodes.md), upgrade them first. Once
all voting nodes run the new release, they can refuse an observer that runs the old
one. It then answers with old data, and creates sent to it fail, until you upgrade it.

To go up several releases, finish all three machines on one release before you start
the next. Repeat the whole procedure, including the checks, for each release.

Rolls from 0.30.0 and from 0.29.0 to 0.30.1 kept every confirmed instance, with no
pause in writes over 0.7 seconds. The 0.29.0 roll skipped a release, so it is a
test result and not a supported path. The drills switched server versions between
`stop` and `start`. Installing a chosen plugin version with `c8ctl load plugin` was
checked separately, without a running cluster: it replaced the server in both
directions between 0.30.0 and 0.30.1.

### Full stop

Back up, stop all three nodes, install the same
[chosen plugin version](#choose-the-plugin-version) on all three, then start all
three. Nothing runs in between.

### Going back

Downgrades are [not supported](upgrading.md#downgrades-are-not-supported). Stop
all three nodes and restore the backup with the old release. One downgraded node
may appear to work (0.30.1 to 0.30.0 started) or refuse to start (0.30.1 to
0.29.0 did).

## Keep searches working when a node is lost

By default only a partition's owner keeps its searchable data: finished
instances, element instances, variables and so on. While the owner is down, that
data cannot be found. Set this on **every** node to keep it on every voter:

```bash
NANOBPMN_READ_MODEL_REPLICAS=voters
```

A node refuses to start with it unless the cluster uses quorum replication, every
node holds every partition (`NANOBPMN_RF` equal to the number of nodes), history
retention and `NANOBPMN_HISTORY_SPLIT` are off, history is in the local SQLite read model, and a data directory
(`NANOBPMN_DATA_DIR`) is set. It costs CPU and
disk on every node: see [the measurement](perf/voter-read-model-cost.md).

**What changes.** Any node answers a `/v2` search, statistic or read by key for
all partitions, and so do the console's lists of instances and processes, its
instance view and the MCP read tools, from its own stores or through another node whose stores are
complete. Before each read the node checks with the leaders that its stores
have caught up. Every such read needs the stores of all partitions on one node:
parent instances can be on any partition, and a definition is in every store. If no reachable node can
answer completely, the read gets HTTP 503, never a shorter result. Audit log
reads work as without the setting, because a refused command is recorded only
on the node that refused it. Job statistics (`/v2/jobs/statistics/...`) also work
as without the setting: each node counts only the completed and failed jobs and the
errors it handled itself, in memory. The console's metrics and traces are about the
node that was asked in the same way. An MCP tool that cannot be answered completely
returns an error result with status 503.

**Turn it on** one node at a time, as in a [rolling upgrade](#rolling-upgrade).
The stores fill in the background, each from a node that is already switched and
complete. Until its own are complete, a switched node answers searches through
another one, or with 503. So during the change, send searches to nodes that are
not switched yet, and expect 503 for a short time around the last restart.
Until `nanobpm_read_model_voter_complete` is `1` for every partition on every
node, also on a new cluster, some data may still be on its owner only: do not
rely on losing a node before that.

**A node that was away** longer than the Raft log is kept, or that got a snapshot,
copies the missing stores from a complete node before it answers from them. The
log says `voter read model filled from node N`.

**A node whose own store was rebuilt** below the journal's compaction floor may
miss finished history. So may one that caught up through a Raft snapshot, also
when that was before you turned the setting on. One rebuilt from a journal of an
earlier release has new dates, because that journal has none. Such a node
answers nothing from that store and copies a complete one. If no node has a
complete store, for example because this happened on an owner before you turned
the setting on, reads stay at 503 and do not recover by themselves. This is so when
`nanobpm_read_model_voter_complete` stays `0` for the same partition on **every**
node; while a copy is only in progress, at least one node reports `1`. `GET /health`
lists such partitions as `incompleteHistoryPartitions`. The owner
keeps the rows it had, but what happened while it was behind is missing from
them. To accept the loss, restart that owner once
with `NANOBPMN_READ_MODEL_LOSSY_REBUILD=1`. Its store then counts as complete,
and the other nodes copy it. A copy that already replaced it is kept.

**While exporting is [paused](exporting-pause.md)** the stores of all nodes stop
at the pause, and searches answer as of the pause. The exporting status
shows `PAUSED` once every node has stopped. After a long pause a node may need a copy.

**Watch these metrics**, one value per partition:

| Metric | Meaning |
|---|---|
| `nanobpm_read_model_voter_current` | `1` when this node's store was recently proven complete and caught up. Alert when it stays `0`. |
| `nanobpm_read_model_voter_complete` | `0` when entries are missing and a copy from another node is needed. |
| `nanobpm_read_model_voter_log_overruns_total` | Log cleanup went ahead of a slow projection, after `NANOBPMN_READ_MODEL_LOG_HOLD_MS`. **Alert on any increase**: the disk of this node is too slow for the load. |
| `nanobpm_read_model_voter_queued_events` | Events waiting for the projection. |
| `nanobpm_read_model_voter_queued_bytes` | Their estimated size. Past 500,000 events or 256 MiB per partition the oldest are dropped, and the store needs a copy from another node. |
| `nanobpm_read_model_voter_raft_index` | The last log entry in the store. |

**Do not delete `read-model.voter.*` files by hand.** For a partition whose owner
once needed a copy, that file is its only complete store. Do not turn the setting
off on such a node either (its log says `a snapshot skipped entries this node's
own read model needs`): it would go back to its own, incomplete store. On other
nodes, unset the setting to turn it off.

## Replace a node that lost its data

For a machine that lost its data directory, or a new machine **with the same
address**.

> **Active work is safe. Completed history may not be.** Only the node that owns a
> partition stores the history of its completed instances. In a drill where the
> other nodes had already compacted their logs, all 130 completed instances of the
> lost node's partition were gone. To keep that history you need a backup
> ([ADR 0075](adr/0075-hot-and-history-read-stores.md)).

**This does not work in a cluster that [grew from a single node](#grow-a-single-node-to-three).**
Its layout knows the data directory of each node, and an empty one is refused: the node
gets no vote and no data, and its `waitingFor` in `/debug/layout` says `the cluster layout
knows another data directory for this member`. The other two nodes keep working, but
**must both stay up**. Replacing a node there is a later step of
[ADR 0076](adr/0076-persisted-versioned-cluster-layout.md).

1. Check that **the other two nodes are up**. Look at `/debug/raft` on one of them:

   ```bash
   curl -s -H "Authorization: Bearer $NANOBPM_API_TOKEN" http://a.example.com:8080/debug/raft
   ```

   Between them, the two nodes must lead all three partitions (`state=Leader`).
   Do not start the empty node before that.

   **Nothing stops you if you do.** The empty node votes like any other. If one of
   the other two was down and missed writes, it and the empty node form a majority
   without those writes: they are lost, and their keys are given out again
   ([#4713](https://github.com/nanobpm/nano-bpm/issues/4713)).
2. On the damaged machine, delete what is left of the data. This keeps the
   cluster settings and the secret:

   ```bash
   c8ctl nano stop
   c8ctl nano clean
   ```

3. Start it empty: `c8ctl nano start`

   On a **new** machine, first install the plugin and copy the `cluster-secret`
   file from another node. Then use the full first-start command with the **same**
   `--node-id` and `--nodes` as before.
4. Run `caught-up.sh` until it passes.

In the drills the empty node caught up in 1 to 8 seconds, and no active instance
or job was lost. A large data set takes longer.

**Do not restore only this node from an old backup.** It would return with a log
that lacks writes it had already confirmed. Let it copy the current state from
the others.

### The stored cluster layout

The nodes of a cluster agree on a cluster layout: the members, and which of them
hold each partition. Each node stores it in its data directory, in `layout.json`.
**From then on the layout alone decides where the partitions are.** The settings
no longer do.

The nodes make the layout once, when all of them run a release with this feature
and have the same settings. A new cluster does so on its first start. **An existing
cluster does so after you have upgraded its last node.** It stores the placement it
already has, so no partition moves. Until then it works as before.

Ask a node for the layout with:

```bash
curl -s -H "Authorization: Bearer $NANOBPM_API_TOKEN" http://a.example.com:8080/debug/layout
```

| Field | Meaning |
|---|---|
| `layout` | The stored layout, or `null` until the nodes have agreed |
| `waitingFor` | What the layout still waits for, or `null` |
| `layout.change` | The change in progress, such as a [growth](#grow-a-single-node-to-three). Missing if there is none |
| `settingsDiffer` | Settings of this node that differ from the layout |
| `leader` | `null` on a node that sees no leader of the layout group |
| `millisSinceQuorumAck` | Keeps growing on a leader that lost the majority of the `voters` |

The answer is `null` on a single node, which has no layout. **The partitions do not
wait for the layout**: they start and keep serving without it.

If `layout` stays `null`, read `waitingFor` on the first voting node (normally node
0). The log has the same text:

| Reason | What to do |
|---|---|
| `members [2] have not answered` | Start that node, or upgrade it |
| `member 2 has other settings: NANOBPMN_RF is 3 here and 2 there` | Find out which value is right, correct the other node and restart it. If the cluster already has data, the nodes placed its partitions differently until now. [Back up](#backup-and-restore) first |
| `member 3: this observer was promoted …` | Hand the votes back to the voting nodes first |

After the layout is stored, the settings mean this:

| Setting | Effect |
|---|---|
| `NANOBPMN_NODES` | Only finds the other nodes. A new address in the place of a member's old one is used. Any other difference is reported and has no effect |
| `NANOBPMN_NODE_ID` | Must be the id of the data directory, or the node refuses to start |
| `NANOBPMN_PARTITIONS`, `NANOBPMN_REPLICATION` | Must match the layout, or the node refuses to start |
| `NANOBPMN_RF`, `NANOBPMN_OBSERVERS` | Ignored, with a warning if they differ |

**Do not delete or edit `layout.json`, or copy it from another node.** It also holds
the votes of its node. A node whose file is missing, unreadable or from another node
refuses to start. Restore the whole data directory from a backup of this node, or
empty it as in [Replace a node that lost its data](#replace-a-node-that-lost-its-data).
A node also refuses a layout that a later release has changed. Start it with that
release.

### The node refuses to start: wrong data directory

Each node records its node id in its data directory on its first start, in
`node-identity.json`. If the id in the settings is another one, it stops with:

```text
nanobpm: refusing to start: the data directory … belongs to cluster member 1, but NANOBPMN_NODE_ID is 2. …
```

The node checks every directory it opens store files in. The directory in the
message can therefore also be the one of `NANOBPMN_READ_DB`, or the target of a
symlink. A separate `NANOBPMN_READ_DB` directory gets no file of its own, so the
node cannot see that such a directory was used by another member.

Correct `--node-id` (`NANOBPMN_NODE_ID`) or the data directory. **Do not delete or
edit the file.** With the wrong id, the node would vote as another member, with
that member's place in the cluster but not its data. A changed address does not
matter here. `c8ctl nano clean` removes the file with the rest of the data, so an
emptied node starts as a new directory of the same member.

## Change a machine's address

Use DNS names in `--nodes`, not IP addresses, so that a machine can move without
a change to the cluster. A DNS name that starts pointing to a new IP address was
not tested. If the peers do not reconnect, restart them one at a time.

If the name or port in `--nodes` has to change, every node needs the new list.
`nano start` refuses a changed `--nodes` for a stored node, so edit the file.

### The machine still has its data

1. [Back up the cluster](#backup-and-restore).
2. Stop all three nodes: `c8ctl nano stop`
3. On **every** machine, edit `<state home>/cluster-topology.json`. Change `url`,
   `host` and `port` of the moved node in `nodes`. Keep the order, because the
   position is the node id.
4. If you use certificate files for cluster TLS, issue a certificate for the new
   name (not tested; see the plugin README).
5. Start all three nodes: `c8ctl nano start`
6. Run `caught-up.sh` with the new addresses until it passes.

The drill kept all 92 instances. With `quorum` a move one node at a time also
worked, but the moved node cannot follow until its peers have the new list. Until
then the cluster cannot survive another failure. Prefer the full stop.

### The machine and its data are gone

1. Stop the two remaining nodes, edit the file on both as above, and start both.
2. Wait until the two lead all three partitions, as in step 1 of
   [Replace a node that lost its data](#replace-a-node-that-lost-its-data).
3. Start the new, empty machine with the full first-start command and the new
   `--nodes` list.
4. Run `caught-up.sh` until it passes.

The drill kept all 109 active instances. **Never do this with `leader-durable`:**
the same steps lost about a third of the instances.

## Loss of two nodes

One node of three has no majority, and it stops rather than guess.

**What stops:**

- Creating instances, completing jobs and all other writes. Requests time out or
  fail.
- Reading an instance by key (HTTP 503). A search may still answer, with old and
  incomplete data.

A write that timed out **may still take effect** once a second node returns. Check
before you send it again.

**Safe:**

- **Bring back either lost node with its data.** This is the best repair. Writes
  resumed about 2 seconds later in the drill, and all confirmed instances were
  kept.
- **If both disks are lost, first copy the remaining node's state home.** Stop the
  node, copy it, and start it again. With that node **running**, start the two
  replacement nodes empty, at their old addresses. The drill recovered all 80
  active instances. Completed history of the two lost nodes may be gone.

**Not safe:**

- **Do not start two empty nodes while the remaining node is off.** After 30
  seconds they form a new, empty group of their own. They are a majority, so they
  can outvote the only good copy.
- **Do not run `nano clean` on the remaining node.** It holds the only copy.
- **Do not turn the remaining node into a single-node cluster** or change its peer
  list to get writes back. There is no tested way to do that.
- **Do not switch it to `leader-durable`** to get writes back.

If all three disks are lost, [restore a backup](#restore).

## Backup and restore

A backup is one archive **per node**, made while that node is stopped. Do not copy
the data directory of a running node. A copy of one node cannot replace the other
two, because each node holds the only history of its own completed instances.

### Back up

One machine at a time, so the cluster stays available:

1. Run `caught-up.sh`. Continue only if it passes.
2. On the machine, from its state home (the directory that holds
   `cluster-topology.json`):

   ```bash
   c8ctl nano stop
   (umask 077; tar -czf /backup/node-0.tar.gz data cluster-topology.json cluster-secret)
   c8ctl nano start
   ```

3. Run `caught-up.sh` until it passes, then do the next machine.

Keep the three archives together as one set. They contain the cluster secret, so
protect them. Back up a [document directory](#document-storage), your
`NANOBPM_CONFIG` file and any TLS files separately.

To get all nodes at the same moment, stop all three, copy all three, then start
them. Both methods restored correctly.

### Restore

Restoring takes the **whole cluster** back in time. Everything written after the
backup is lost, and workers may repeat jobs that they had completed since then.

1. Stop all three nodes.
2. On every machine, move the old state home away and unpack that node's archive
   from the **same set**:

   ```bash
   tar -xzpf /backup/node-0.tar.gz
   ```

3. If you are going back after an upgrade, install the plugin version that
   contains the old server release, as in
   [Choose the plugin version](#choose-the-plugin-version).
4. Start all three nodes.
5. Run `caught-up.sh` until it passes.

The machines need the same addresses as before. If they changed, edit
`cluster-topology.json` on all three before step 4.

| Backup method | Confirmed before the backup | Kept after the restore |
|---|---|---|
| All nodes stopped | 281 | 281 |
| One node at a time, during writes | 269 | 269 |

For the second method, "before the backup" means before the first node was copied.
A write made while the backup runs may or may not be in it. Practise a restore
before you need one.

## Placement and timing

### Keep heavy disk work off the data disk

A busy processor alone caused no trouble. Builds that write to the **same disk** as
the engine did, because every confirmed write waits for that disk.

All rows use the default timing. The computer had 10 processor cores, and each run
lasted 40 seconds. Each "build job" computed and then forced 4 MiB to disk, over
and over.

| Load next to the cluster | Typical write (median) | Time with a partition without a leader |
|---|---|---|
| None | 199 ms | none |
| 200 processes, processor only | 229 ms | none |
| 2 build jobs | 226 ms | none |
| 4 build jobs | 316 ms | none |
| 10 build jobs | 673 ms | none |
| 40 build jobs (two runs) | about 2,400 ms | 25% and 54% |
| 40 build jobs at `nice -n 19` | 2,592 ms | 81% |
| 200 build jobs | no write succeeded | none |

So, on a shared machine:

- Put the engine's state home on a different physical disk from the builds. This
  follows from the results, but was not measured.
- Limit how many build jobs run at once. Here 10 made writes three times slower.
  With 2 and 4 jobs the median stayed close to normal, but the engine turned away
  many requests with HTTP 503 because its disk writes were slow. Clients must retry
  those.
- Do not rely on `nice`. It gives the engine more processor time, not more disk
  time.
- Put at most one node of the cluster on any one machine.

### Heartbeat and election settings

| Variable | Default | Meaning |
|---|---|---|
| `NANOBPMN_RAFT_HEARTBEAT_MS` | 250 | How often a leader reports to the others |
| `NANOBPMN_RAFT_ELECTION_MIN_MS` | 500 | Shortest silence before a new election |
| `NANOBPMN_RAFT_ELECTION_MAX_MS` | 1000 | Longest silence before a new election |

One node's connections were slowed down on purpose. "Slower" is 500 / 2500 / 5000.
"Failover" is the time to a new leader after the old one is killed.

| Link of the slow node | Default: result | Default: failover | Slower: result | Slower: failover |
|---|---|---|---|---|
| Normal | stable | 2.1 s | stable | 8.0 s |
| 50 ms round trip | stable | 1.8 s | not measured | |
| 200 ms round trip | stable | 1.7 s | stable | 8.5 s |
| 600 ms round trip | **one partition never got a leader** | none in 60 s | stable | 9.1 s |
| 0.8 s freeze every 10 s | stable | 1.6 s | stable | 8.8 s |
| 2 s freeze every 10 s | **4 leader changes** | not measurable | stable | 8.9 s |

**Recommendation:**

- **Keep the defaults** for a round trip up to 200 ms and freezes under a second.
- For a slower link, or freezes of about 2 seconds, use the slower values. The
  price is a failover of 8 to 9 seconds instead of about 2.
- Do not use them to hide a busy disk. With 40 build jobs they prevented the
  missing leaders, but writes still took about 2.5 seconds.

Set the same values on every machine, and restart one node at a time:

```bash
export NANOBPMN_RAFT_HEARTBEAT_MS=500
export NANOBPMN_RAFT_ELECTION_MIN_MS=2500
export NANOBPMN_RAFT_ELECTION_MAX_MS=5000
```

Each combination was run once, so treat the numbers as a guide and measure your own
link. Round trips between 200 and 600 ms were not tested.

## Document storage

By default each node keeps documents in its own memory. In the drill the other two
nodes answered 404 for a document, and it was gone after a restart. The cluster
does **not** replicate documents.

Give every node the **same shared directory**, such as a network file system, and
the same link secret:

```bash
export NANOBPM_DOCUMENT_STORE=local
export NANOBPM_DOCUMENT_STORE_PATH=/mnt/shared/nano-documents
export NANOBPM_DOCUMENT_LINK_SECRET=...   # openssl rand -hex 32, once for the cluster
```

A local directory of the same name on each machine is not enough, because each node
would see only its own documents.

With a shared directory and secret, all three nodes served the document and its
link, and the document stayed available with the uploading node down. The drill used
one directory on one computer, not a network file system. The directory is now a
single point of failure, so protect it and back it up.

These variables only select `in-memory` or `local`. To use another store, have your
workers keep files there and pass references in process variables.

## If the cluster runs leader-durable

`leader-durable` is the plugin's default. A single node confirms each write, which
changes several rules above.

A node does not lead a partition while a node it can reach holds more of it, and a
node that took a partition over still has it after its own restart
([#4684](https://github.com/nanobpm/nano-bpm/issues/4684)). Up to server 0.30.1
neither was true, and the drills **permanently lost confirmed work**. If you run
one of those versions, upgrade, or avoid all four of these:

| Do not | Result in the drill, up to 0.30.1 | Now |
|---|---|---|
| Restart a node that took over a partition while the partition's owner is still down | All 154 writes made to that partition during the outage lost | Kept |
| Start an emptied node before another node leads its partition | 111 of 333 instances lost | Kept, if they had been replicated |
| Start two emptied nodes while the remaining node is off | 197 of 298 instances lost | Kept: the emptied nodes wait for the remaining one |
| Give a lost machine a new address by restarting the other two | 97 of 282 instances lost | Not tested again: still avoid it |

**Upgrading from 0.30.1 or older with `NANOBPMN_RECLAIM_HANDOFF=1`.** An upgraded
node can stay without a copy of one partition while that partition's leader still
runs the old release. Pause writes for about 10 seconds. Do not stop that leader
before you have read the [upgrade note](upgrading/leader-durable-hand-off-rejoin.md):
if another node's copy is behind, confirmed work is lost.

**A partition that no node leads.** A node that holds nothing of a partition
refuses to lead it while a node that may hold the data does not answer. This applies
to an emptied node, to the first start of a new cluster (start all its nodes), and to
a full stop: only the node that led a partition has it on disk, the others keep their
copy in memory. So if you stop all nodes and start them without one:

- Partitions the missing node did not lead come back by themselves, 30 to 40 seconds
  after the start.
- Partitions it led have no leader until it is back, however long that takes.
  Requests for the instances they hold answer 503; new instances start on the other
  partitions. They recover by themselves within seconds of its return, with
  everything they held.

`/v2/topology` shows this: the missing node is not in `brokers`, although `clusterSize`
still counts it, and no node has the role `leader` for the partition. (Up to server
0.30.1 it still reported the missing node as a healthy leader.) `/health` does not show
it, on purpose: a probe that restarted the waiting nodes would not help. From about 30
seconds after the start, the log and `/debug/raft` on the waiting nodes name the node
they wait for:

```text
lineage_gate=held partition=1 node=1 reason="this node holds no data for it and node 2, which may, does not answer; ..."
```

Start the node it names. If that node never returns, either:

- start an empty replacement at its old address. It leads the partition once every
  other node answers that it holds nothing; or
- restart **one** of the waiting nodes with `NANOBPMN_LEAD_FROM_EMPTY=1`, and remove
  the setting afterwards. **Before that restart, let the other nodes catch up:** in
  `/debug/raft`, every partition that node leads must show the same `applied` on each
  running node. Otherwise those partitions wait for it too, as described next.

**A leader lost while it copies a partition to the others.** After a full stop the
other nodes copy each partition again from nothing. If its leader goes down before
that first copy is complete, no node takes the partition over: it waits for the
leader, and recovers by itself when the leader is back
([#4878](https://github.com/nanobpm/nano-bpm/issues/4878)). The log and `/debug/raft`
say how far the copy got and which node to start:

```text
lineage_gate=declined partition=1 node=0 reason="this node's first copy of it is not complete (120 of 4500 log entries) and node 1, which may hold the rest, does not answer; ..."
```

The end of that reason lists what each other replica said it holds.

If two nodes wait, one can name the other because that one holds more: follow the one
that says `first copy`. If the leader never returns, the most that is left is the part
that node holds, **in memory: restarting it drops that part**. So do not restart it.
Either:

- start an empty replacement at the leader's old address. Once every other replica
  answers, the longest part leads, without a restart of any waiting node; or
- restart **another** replica of the partition with `NANOBPMN_LEAD_FROM_EMPTY=1`. It
  loses its own part, but its setting also lets the node with the longest part lead.
  Remove the setting afterwards.

If only one waiting node runs, the replacement alone is not enough: the node also waits
for the other silent replica. Bring that one back too, or start the empty replacement with
`NANOBPMN_LEAD_FROM_EMPTY=1`, and remove the setting afterwards. The waiting node then
leads with its part. Do not restart the waiting node with the setting: it would lead from
nothing, and its part would be lost as well.

A follower that completed its copy once takes over at once, as before. During a rolling
upgrade, a node still on an older release can take over with an incomplete copy, so let
the nodes catch up before you stop the next one.

**These options give up whatever only the missing node held.** If that node returns
with its disk after either one, it follows, and its own copy is kept as described below,
so you do not have to copy its directory first. This needs a release with that fix on
every replica of the partition: an older one may delete the copy.

A returning node also keeps its copy when the current leader cannot say whether data
was given up, for example because it does not answer at that moment or runs an older
release. The same holds when the node rebuilds a stopped member, and when it stopped
halfway through taking a partition back. Such a copy may hold nothing that is missing:
compare it, then delete it.

- **Bring a missing node back at its old address.** To move it, wait until all are
  caught up and use the full stop.
- **A node that is off cannot be asked.** An owner with older data of its own still
  starts leading when every node that holds more is off. When such a node returns
  it follows the current leader, and its own copy is kept in its data directory as
  `raft/p<N>.diverged-<epoch>-<n>`, not deleted. Start the nodes that were
  running last first.
- **After two nodes fail, the last one keeps confirming writes.** Those writes have
  a single copy until another node returns.
- **A network split can confirm writes on both sides.** When it heals, one side's
  writes are dropped. In a 20-second split, 534 of 1,527 instances were lost, and
  some instance keys were given out twice. With `quorum` the same split lost none.

Taking one node down and up, the full-stop address change, and backup and restore
all kept every confirmed instance in this mode too.

To move to `quorum`, start a new cluster with empty data. Changing the mode on
existing data is [not supported](adr/0003-write-path-durability-tiers.md).
