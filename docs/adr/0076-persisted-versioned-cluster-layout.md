# ADR 0076 — A persisted, versioned cluster layout for adding, removing and replacing nodes

Status: **Accepted**, 2026-12-28.
Date: 2026-12-27
Relates to: issue https://github.com/nanobpm/nano-bpm/issues/4588 (this decision); first user
https://github.com/nanobpm/nano-bpm/issues/4337 (grow one node to RF=3);
https://github.com/nanobpm/nano-bpm/issues/4603 (every voter builds the read model); ADR 0066
(`0066-replication-model.md`), ADR 0072 (`0072-observer-nodes.md`), ADR 0074
(`0074-standby-catch-up-and-planned-go-live.md`), ADR 0075 (`0075-hot-and-history-read-stores.md`), ADR 0019
(`0019-leadership-handoff-reclaim.md`), ADR 0003 (`0003-write-path-durability-tiers.md`).

Code references are to `main` at `67a46d05`. Claims marked **(open)** were not verified while writing this ADR.

**Amended 2027-01-02 (openraft 0.10.2).** openraft now comes unmodified from crates.io; the vendored 0.9.24 copy and its
patch are gone (https://github.com/nanobpm/nano-bpm/issues/3405). The decisions below are unchanged:

- The check on the expected membership entry needs no patch. `Raft::append_membership` writes one membership entry and
  takes `Precondition::LastMembershipLogId` and `Precondition::CommittedLeaderId`, which the Raft core checks in the same
  turn that appends the entry. Do not use `change_membership_if` for this: it checks only the first of its two phases.
- 0.10 has a leader-transfer call, `trigger().transfer_leader()`, but it takes no precondition. How a leader move is
  checked where it acts is therefore **(open)**, for the slice that builds it.

**Scope.** This ADR records what was decided, why, and which guarantees must hold: the numbered invariants (V, C, M, D,
R). How a guarantee is implemented belongs to the slice that owns it. The partition count does not change here, and
nothing scales automatically.

## Summary

| Question | Decision |
|---|---|
| 1. Contents | Members, and per partition: voters, learners, preferred leader and projectors. The preferred leader and the projectors are separate. |
| 2. Where it lives | In its own small Raft group, always on durable quorum, whatever tier the partitions use. `NANOBPMN_*` placement settings only describe the first start. |
| 3. Changes | One change at a time, stored in the layout as a list of steps. Each step can be repeated. Losing a majority pauses the change; nothing is forced automatically. |
| 4. Basic operation | Add a copy: seed the engine, catch up as a learner, become a voter. The searchable stores are copied in the background and never delay the vote. The inverse removes the vote first, then the copy. |
| 5. Composition | Grow, add, drain and replace are lists of the same steps. A replacement machine gets a new member id. |
| 6. Routing | Writes follow the Raft leader. Reads go to any voter whose searchable copy is complete and caught up. The layout version only tells a node to refresh. |
| 7. Existing clusters | Today's computed placement becomes version 1. Nothing moves, and no change is accepted until every member supports layouts. |

## Context

Placement is computed, not stored. `Topology::owner_of` (`server/crates/nano-server-runtime/src/cluster.rs`) returns
`voters[p % num_voters]` from `NANOBPMN_NODES`, and `replicas_of` takes the next RF voters. So:

- Editing the node list moves the owners of existing partitions, with no handover.
- A clustered node that owned no partition panicked at startup unless it was an observer, so one partition could not
  have three voters. Fixed in slice 1 ([#4716](https://github.com/nanobpm/nano-bpm/issues/4716)): such a voter starts
  and follows every partition it holds. A node that would hold none still refuses to start.
- "Owner" means three things: the preferred leader, the node that forms the Raft group, and the only node with a
  searchable copy. `read_route` therefore sends by-key reads to the owner even when another node leads, and they fail
  while it is down.

Raft already stores who votes in each partition, and changes it safely. What is missing is a stored answer to "who
*should* hold what", and a safe way to get there.

**Camunda** has the same split (`zeebe/dynamic-config` in https://github.com/camunda/camunda, read at `9b319ea4`):

| | Camunda | This ADR |
|---|---|---|
| Storage | A versioned configuration file on every broker, spread by gossip and merged | A Raft log. There is one order of versions, so nothing needs merging |
| Who changes it | A coordinator, by default the lowest member id. A forced request may name another broker | The leader of the layout group, which fails over by election |
| A change | A graph of operations. Independent ones may run together. Each has an applier with `init` (check, mark as started) and `apply` | An ordered list of steps with the same two halves. No parallel steps at first |
| Join | Two phases: join as `LEARNER`, then promote. A restart in `JOINING` retries, and one in `LEARNER` recovers from disk | The same |
| Preferred leader | A priority per replica | One preferred leader per partition |
| Lost majority | `PartitionForceReconfigureOperation` keeps only the named members | An operator command with independent fencing and a recovery generation (ADR 0072) |
| Request routing | `RoutingState`: its own version, with request handling and message correlation apart. Merging two different states of one version is an error | Not needed while the partition count is fixed. Reserved, see section 6 |

We adopt their two-phase join, stored progress and separately versioned routing. We do not adopt gossip: it exists there
because the configuration has no log, and we already run one.

## Decision

### 1. What the layout holds

| Part | Contents |
|---|---|
| Header | Cluster id, layout generation, version, partition count, replication mode, history placement |
| Members | Member id, address, role (`voting` or `observer`), state (`joining`, `active`, `draining`, `excluded`, `removed`) and the identity of its data directory |
| Each partition | Target RF, **voters**, **learners**, **preferred leader**, **projectors**, its own generation, an id for each engine copy, and an id for each set of searchable stores |
| Layout group | Its voters and learners |
| Change | None, or the one change in progress: its id, steps, finished steps, and the start record of the current step |

- **Preferred leader and projectors are separate.** A preference moves in seconds. A searchable copy takes as long as
  its files take to copy. If one implied the other, moving a leader would lose search.
- **A voter does not need to be a preferred leader.** It may follow every partition it holds.
- **The layout does not store who leads now, or how far a copy has got.** Raft knows the first. Each member reports the
  second (`building` or `complete`, with a log position). Storing either would create a second source of truth.
- **Raft's committed membership decides who votes.** The layout says who should. A step is recorded as finished only
  after Raft's committed membership shows it, so outside a change the two agree.
- **Member ids are never reused.** Today's id is an index into `NANOBPMN_NODES`; adopted clusters keep those ids, and a
  new member gets the next unused one.
- **Copy ids and store ids are never reused either.** A copy that is removed and later added again to the same member
  gets a new id and its own directory. The searchable stores have an id and a directory of their own, because they can
  be dropped or copied again while the engine copy keeps voting. Each new attempt to copy them gets a new store id. An
  id contains the layout generation, so a forced recovery cannot hand one out twice.
- The data directory identity stops an emptied disk from voting under its old id. Such a voter has forgotten the writes
  it acknowledged, and could help elect a leader without them. This happens today, see below.

**What an emptied voter does today** (tested with real processes, three nodes, RF=3, `quorum`:
`server/tests/emptied_voter_e2e.rs`, https://github.com/nanobpm/nano-bpm/issues/4713). Nothing stops it from voting.

| When it returns | What happens |
|---|---|
| Both other voters are up and lead every partition | It copies the current state and follows. Nothing is lost |
| One other voter is up, and that one missed acknowledged writes | The two elect leaders **without those writes**. They are lost, and new instances get the lost keys again |
| After that, the voter with the only good copy returns | It is outvoted. In a manual run, Raft stopped on it for two of three partitions, with a failed assertion (`Some(log_id) <= self.committed()`) |

**What the identity check covers.** The file (`node-identity.json`) holds the cluster id, the member id and a random
directory id. At startup it catches only a directory used under **another member id**. An emptied directory holds no
file, so the start looks like a first one and writes a new directory id. `may_vote` catches it by comparing that id with
the one the layout knows. Until the layout stores it and voting asks `may_vote`, the second row stays possible.

In `leader-durable` mode the group has one Raft voter and the other replicas are learners (ADR 0003). There, "voters" in
the layout means the replicas allowed to take over.

### 2. Where it lives

**A dedicated Raft group, the layout group.** It always acknowledges by quorum with a durable log, and holds nothing but
the layout. Its voters are up to five voting members, and every other member is a learner. Every member therefore has
the layout on its own disk. The first voters are chosen only from members that take part in forming the group, never from
`excluded` ones (section 7). Traffic is a few entries per change.

| Alternative | Why not |
|---|---|
| Partition 0's log | It saves one group. But in `leader-durable` mode its voter is one node, so losing that node could lose a step that already happened. Promotion there also starts a new log, and the layout would depend on a partition it is moving. Layout entries would become engine commands and events, which every release must replay. |
| A file on each node, spread by gossip | It needs merge rules, and two nodes can each start a change. |
| An external store (etcd, Postgres) | It gives up the single binary. |
| Environment variables | They are today's problem: no order, no history, and no handover. |

**Versions.** Every committed entry raises the version by one. Layouts are compared by `(layout generation, version)`.
The layout group and each partition have a **generation** of their own. One rises only when that group is replaced in a
forced recovery (section 3), so recovering the layout group alone changes nothing for a healthy partition.

**A stale or restarted node** loads the layout from its disk and starts. It resumes the partitions its own Raft logs say
it holds, then learns the current version from the layout group. Being behind is safe, because votes and leadership come
from each partition's Raft log and never from the layout. **Partitions keep serving while the layout group has no
quorum**; only layout changes stop. A new member starts with the address of any member, the cluster secret and an empty
data directory, and holds nothing until a change gives it a copy.

**A plain single node has no layout group** and pays nothing. It gets one when it first grows.

**Settings after the first start:**

| Setting | First start | Later |
|---|---|---|
| `NANOBPMN_NODES` | Input to version 1 | Only addresses to find the cluster. A difference is logged and shown in the status, and never changes placement |
| `NANOBPMN_NODE_ID` | This node's id | Must match the id stored in the data directory, otherwise the node refuses to start |
| `NANOBPMN_OBSERVERS`, `NANOBPMN_RF` | Input to version 1 | Ignored, with a warning when they differ |
| `NANOBPMN_PARTITIONS`, `NANOBPMN_REPLICATION` | Input to version 1 | Must match the layout, otherwise the node refuses to start |

A stale `NANOBPMN_NODES` must not stop a start: after a replacement, every node's setting is out of date.

| | Invariant |
|---|---|
| V1 | For one layout generation there is one sequence of layouts. Two nodes never hold different layouts with the same generation and version. |
| V2 | A layout version is durable on a quorum of the layout group before anything acts on it. |
| V3 | No node votes, leads or accepts a write because of the layout alone. |
| V4 | Once a layout exists, placement is never computed from settings again. |
| V5 | Losing the layout group's quorum never stops a partition that has its own quorum. |

### 3. How it changes

An operator asks for a goal ("three voters", "replace member 2") and names the version it is based on. A pure planner
turns the goal into steps. One entry stores the whole plan, and is refused if the version is out of date or a change is
already running. The plan can be previewed.

**The leader of the layout group runs the steps** in order. For each one it:

1. reads the real state: Raft membership, copy progress;
2. does nothing if the step's result already holds;
3. checks the step is still safe, commits its start, then asks the partition's leader or the target member to do it;
4. waits for the result in the real state, then commits "step finished".

So a crash anywhere leads to the same place: the next layout leader reads the real state and continues.

**A late request must have no effect.** A deposed runner, or the network, may deliver a request long after its change was
finished or cancelled. Comparing it with the current membership is not enough, because a cancel may leave the membership
as it was. Three rules close this:

- **Start record.** Before a step sends anything, its start is committed to the layout, with the id of the membership
  log entry it expects to replace. A deposed runner cannot commit one, so it can never name a newer entry. If the
  membership moves on, for example into a joint one, the runner commits a new start record first.
- **Requests to a partition** (membership, and moving the leader) carry the partition's generation and that entry id. A
  leader move also carries the term. The request is refused if the current entry or term differs.
- **The check and the append are one action.** A check in front of openraft is not enough: `Raft::change_membership`
  sends two separate requests to the Raft core, one for the joint membership and one for the final one. The caller can
  stop between them, and continue after a cancel once its node leads again. So the expected entry goes **into** the
  core's request, and the core compares it in the same uninterrupted turn that appends the entry. openraft
  0.10 offers this as a precondition on `Raft::append_membership`. The runner sends each of the two phases as a
  request of its own, each with its own start record, and never uses the two-phase call.
- **A leader move is checked where it acts.** The core compares again in the turn that stops the heartbeats, and the
  target's core in the turn that starts its election. A target that has not yet seen the newer entry cannot win, because
  a quorum has a newer log.
- **Requests to a member** (seed, copy stores, delete) carry the layout generation, the partition's generation, and the
  copy id, or the store id for the searchable stores. A member refuses a generation older than the one it knows. A late
  delete can only reach the copy it was meant for, never a later one. A late seed or store copy can only fill the
  directory of an id that no layout names. That directory is never used, and is deleted once the member's layout shows
  that its change has ended. A dead member therefore cannot hold up a cancel. A member refuses a seed for a copy that
  already has its engine, and stores for a set that is already complete, so a late request never overwrites one in use.
  A delete that has started is finished, never undone.
- **Stores are used only when the layout names their id.** Cancelling S5 on a voter that stays removes the store id from
  the layout first, and then deletes the files. A store copy that arrives later fills an unnamed directory, as above. The
  voter keeps voting without a searchable copy, until a new change adds one under a new store id.

**A cancel closes the partition before it completes.** The cancel is committed first, so no new start record can follow,
except for the steps that settle it. The partition of the current step must then commit a membership entry newer than
every start record. If settling the step produced none, the runner writes the **unchanged** membership again. Openraft
appends that as a new entry (`append_membership` in openraft's `src/core/raft_core.rs`). Every request
still in flight then names an old entry and is refused. The layout group's own membership follows the same rule. Without
a quorum the cancel waits, like any other step. A leader move that ends without a new term is closed in the same way.

**A vote change is not a single entry.** Openraft goes through a joint membership that needs a majority of both the old
and the new voters. If the leader dies there, the group stays joint until someone finishes it. Asking again for the same
target finishes it (`next_membership` in openraft's `src/raft_state/membership_state/mod.rs`).

**Waiting.** A step has no deadline after which it is forced or skipped. When one makes no progress, the change is
reported as stalled, with the reason, and an alert is raised.

**What a cancel leaves.** It settles the current step first. If the step can still be undone it is, by its inverse;
otherwise it is finished. The remaining steps are dropped, and learners that this change added and did not promote are
removed. Partitions that already changed stay changed: the layout is valid, but may be uneven. Going back is a new
change.

**Losing a majority midway:**

| Lost | What happens | Way out |
|---|---|---|
| Majority of a partition | It stops accepting writes, as today. The change pauses | The members return and the change resumes |
| Majority of the layout group only | Partitions keep serving. The change pauses | The same |
| Either, for good | Nothing automatic | **Forced recovery** by the operator |

**Forced recovery works per group.** It replaces only the groups that have lost their majority: the layout group, some
partitions, or both. A group that still has a quorum keeps its log, its voters and its generation. With layout voters
`{A,B,C,D,E}`, losing A, B and C loses the layout group, but a partition on `{D,F,G}` still has all its voters. Only the
layout group is then recovered. Restarting that partition on D alone would let F and G go on committing without it (M2).

It extends observer promotion and the takeover kernel (`takeover.rs`, ADR 0074 section 7), which today refuses if any
voter is reachable. The rule becomes:

1. The operator names the lost members, confirms that they are stopped, and supplies a higher generation. Every other
   member must be reachable, and reports its generations, logs and copies.
2. A group may be replaced only if its remaining voters cannot form a quorum of the **newest** membership that any
   reachable member has in its log (of both halves, if it is joint). A target that only the layout names does not count:
   if node 1 is lost before G6 is appended, 2 and 3 are not yet a quorum of anything.
3. Every remaining member that is a voter in **any** membership found in those logs, in the layout or in its unfinished
   change first records durably that it has left the old generation. From then on it neither votes nor accepts entries
   there. If one of them cannot do so, the group is not replaced.
4. The one with the most recent log, compared as in a Raft election, starts the group's new generation, and records that
   with one durable marker per group. The others are seeded again from it.

The layout group is recovered first, and then runs the recovery of the partitions as recorded steps, so a crash in
between can be resumed. The lost members become `excluded` (section 7): peers refuse them, and they return only as new,
empty members. Writes acknowledged only by lost members are gone, and the report states the last position kept in each
replaced group (M7).

**The recovered layout may be behind the partitions**, because its last entries can be lost too. So the unfinished change
is dropped, and before a new change may start, the new layout leader takes over the committed membership and the reported
copies of every partition. Each partition that kept its generation also completes any joint membership and commits a newer
membership entry, as in a cancel. Requests from the dropped change are then refused there too (C3). Partitions keep
serving during this.

Today observer promotion does not know about layouts. Until its slice lands, it is refused once a layout has changed from
version 1. The refusal must say so, because this **removes a disaster option** for that time. The slice order below keeps
it from reaching clusters with observers.

| | Invariant |
|---|---|
| C1 | At most one change is in progress, and it is stored before its first step runs. |
| C2 | Every step can be run again, by any runner, after a crash at any point, with the same result. |
| C3 | Once a change has finished, been cancelled or been superseded, a request from it changes no membership, no leader and no copy that a layout names, however late it arrives. |
| C4 | A step is recorded as finished only when its result is committed or durable where it happened. |
| C5 | Every state between two steps is one the cluster can run in indefinitely. |
| C6 | No timeout or failure ever forces a membership. Only an operator does, with a new generation. |

### 4. The basic operation: add a copy of a partition

| Step | What happens | Inverse |
|---|---|---|
| **S1. Reserve** | The member is recorded as a learner-to-be. It checks release compatibility, free disk space (for the searchable stores too), its data directory and the document store | Drop the reservation |
| **S2. Seed** | The target receives an engine snapshot, and nothing else | Delete the snapshot |
| **S3. Follow** | It joins the Raft group as a learner with a durable log, and catches up | Remove the learner |
| **S4. Vote** | When its lag is small, the voter set changes. Several new voters of a partition change **together** | Change the voter set back, keeping it as a learner |
| **S5. Searchable** | In the background, it receives the searchable stores from a voter whose copy is complete, and projects until it is caught up. Only now may it answer reads | Take the store id out of the layout, stop projecting, then delete the stores |

**Order of S4 and S5.** Voting waits for the engine state only. The store copy may start as soon as S3 does, but no step
before S5 waits for it. A replacement with hundreds of gigabytes of history would otherwise leave the partition one
failure away from stopping for hours. This also holds for today's combined read model, whose one file holds running work
and history together. The change is not finished until S5 is.

**Two copies, two positions.** ADR 0074 counts positions in one node's journal, and journals of two voters differ.
Between voters the position is the partition's Raft log index.

| | Engine (S2) | Searchable stores (S5) |
|---|---|---|
| Files | The Raft snapshot | The read-model files of the ADR 0074 base copy, **without documents** (see below) |
| Position | `S`, the snapshot | `R`, the last entry projected into the stores |
| What must be kept | The source keeps its log from `S` until the learner has caught up | The target keeps the events it produces from `S` onwards until the stores arrive |
| Past the limit | The source drops the hold, and the engine is seeded again | The target drops the oldest events, and needs stores with a later `R` |

Both use the ADR 0074 transfer: checksummed, resumable and rate-limited. The source is a voter other than the leader when
there is one.

- The stores are accepted only if the target still has every event after `R`. It then projects from there. The stores are
  taken after the engine snapshot, so normally `R ≥ S`.
- Otherwise the copy is refused and a newer one is taken. The target cannot recreate events from before `S`.
- If the target later falls so far behind that Raft sends it a newer snapshot, it has a gap. It goes back to `building`
  and copies the stores again.
- If one copy takes longer than the kept events cover, S5 cannot finish. It is reported as stalled, and the operator
  raises the limit or the rate. The voter still votes. After the ADR 0075 split this is unlikely, because sealed history
  files do not change and only the small hot store has to be recent.

A slow target never blocks writes or fills a disk.

**Documents are not part of a partition copy.** Uploads and deletions do not go through a partition's log
(`server/src/documents.rs`), and a document belongs to no partition. Replaying entries after `R` could never keep a copied
document store complete. ADR 0074 needs a separate document tail with its own position (`documents_seq`) for this, and
that tail follows one source with one writer, which a cluster does not have. So:

- In a cluster, the `local` document store must be one directory that every member mounts, as `documents.rs` already
  provides for. Adding a copy then has nothing to copy, and a later upload or deletion is visible to every member.
- S1 checks that the target sees the same document directory as the other members. If it does not, the change is refused
  before it starts. This includes growing a single node whose document directory is not shared: the operator moves it to
  shared storage first.
- The `in-memory` store stays as it is: per process, and lost on restart. The plan says so, and no step copies it.
- No layout guarantee (D1, D4, R2) covers documents. Replicating them inside the cluster would be a decision of its own.

**A returning voter** uses the same rule. If the log still reaches back to its `R`, it catches up. If not, it copies the
stores from a complete peer. In both cases it votes at once, and answers reads only after S5.
Copying again, here or after a gap, first commits a new store id to the layout. The old set stays unused and is deleted.

**Moving the preferred leader** needs a voter that is caught up and complete. The layout entry changes first, then
leadership moves. A voter rejects a candidate while the current leader's lease
is valid, so the old leader must pause writes and stop its heartbeats first. The voter set is **not** reduced to the
target, as the `leader-durable` hand-off does: in quorum mode that would drop redundancy. If the target does not win, any
voter may lead. The cost is a short election, never two leaders. The preference is only a hint: a node leads because it
won an election.

**Removing a copy** runs backwards: move the preferred leader away, change the voter set, stop projecting, remove the
learner, then delete the files. The files are deleted only after the membership without this member is committed.

| | Invariant |
|---|---|
| M1 | Within one generation of a group, a write acknowledged under quorum is in the log of every later leader, across every step. A forced recovery of that group ends its generation, and M7 applies instead. A group that is not recovered keeps M1. |
| M2 | A partition never has two leaders that can both commit, including during a joint membership and after a forced recovery. |
| M3 | A member votes only with a durable log, a caught-up engine and the data directory the layout knows. An emptied, restored or unknown one never votes: it joins again as a new member. |
| M4 | A step never reduces the number of failures a partition survives below what it was before the change, unless the operator asked for fewer copies. |
| M5 | A removed or excluded member can neither vote nor disturb an election. Peers refuse its links. |
| M6 | Between two steps, and in a joint membership, losing one more member never stops a group that would have kept running after that loss both with the voters before the change and with the voters it aims for. |
| M7 | A forced recovery replaces a group only when no quorum of its old generation can form again. It starts from one unbroken prefix of the old generation's log, and reports where it ends. Every acknowledged write up to there is kept. Later ones may be lost, which the operator accepts beforehand. Nothing the old generation commits afterwards enters the new one. |

M1–M7 hold for the layout group as well as for partitions. M4 counts failures, and M6 asks **which** member may fail. Both
are needed: `{1}` and `{1,2}` each survive no failure, but in `{1,2}` the loss of the new node 2 stops a healthy node 1.
M6 still allows a goal of two voters, because then the target itself has that weakness.

#### Hot store and history in each placement

ADR 0075 is extended by the maintainer's decision of 27 December 2026: history sits behind one interface with an
embedded SQLite and a Postgres implementation. The layout records which one a cluster uses.

| | Per-node history (SQLite), full copy on every voter | Shared history (Postgres) |
|---|---|---|
| **Every voter holds** | Hot store and all history files | Hot store and history that Postgres has not acknowledged |
| **Add** (S5; the vote waits for neither) | Copy both. Time grows with the history | Copy the hot store and the unacknowledged history. Time does not grow with the history |
| **Move** | Add on the target, then remove from the source | The same |
| **Remove** | Refused if it would leave no complete copy | Refused if it would leave unacknowledged history on no complete voter |
| **Replace a dead node** | Copy from any complete voter | The same, but small |
| **A search needs** | One complete, caught-up voter per partition | The same for running instances, plus Postgres for older history |
| **Postgres is down** | Not affected | Searches that need it fail with `503` (ADR 0075, P2). Running instances stay searchable, and unacknowledged history accumulates |

**Today's combined read model** works with the first column: one file per partition is both hot store and history, and is
copied whole. After the split, the hot store and the history files are copied by one coordinated procedure (ADR 0075,
L3). The layout does not change, because it names projectors and not files.

**Decided: the placement.** With per-node history, every voter keeps the full history. That is the maintainer's decision
of 27 December 2026, and the target of every operation in this ADR. History on the preferred leader only is not an
alternative default.

**Open: the shipped default.** Whether and when a release turns this on by default waits for the cost report of
https://github.com/nanobpm/nano-bpm/issues/4603. Until then a cluster may still have one projector per partition, as
today. The layout can describe both.

**Rejected: history on the preferred leader only.** It costs about one third of the projection work and disk of three
full copies. But losing that node makes all its data unsearchable, and losing its disk loses the history for good. It is
also today's behaviour, so version 1 must be able to describe it: one projector per partition.

| | Invariant |
|---|---|
| D1 | A copy is `complete` only if it holds every row up to its position. A gap makes it `building`. It is never skipped. |
| D2 | A `building` copy never answers a read, never exports and is never a source for another copy. |
| D3 | A step never removes the last complete copy. If the last one is already lost, the loss is reported and accepted by the operator, never hidden. |
| D4 | Two complete copies at the same log position give identical answers. |
| D5 | A copy, however slow, never blocks commits or a vote. It holds back log cleanup, and keeps events, only up to a stated limit. |

D4 needs a deterministic projection, which does not hold today: `endDate` comes from the projector's own clock
(ADR 0074, section 3), and whether locally assigned values such as variable keys agree is **(open)**. It belongs to
https://github.com/nanobpm/nano-bpm/issues/4603.

### 5. How the operations compose

| Goal | Steps |
|---|---|
| **Grow 1 to 3** | Convert the single node, add two members, grow the layout group, add two copies of each partition |
| **Add a node** | Add the member. Then add copies and remove others, one partition at a time, until the load is even. This is a separate request: an added node may stay empty |
| **Drain and remove** | Mark it `draining` so it gets nothing new. For each partition, add a copy elsewhere, then remove this one. Take it out of the layout group. Mark it `removed` |
| **Replace a dead machine** | Add a member with a new id. For each partition, seed a learner and swap the dead voter for it in **one** membership change. Do the same in the layout group. Mark the dead one `removed` |

A request that leaves fewer voting members than the target RF is refused, unless it also lowers the RF.

**Crash analysis: grow 1 to 3.** "Node 1" is the running single node; 2 and 3 are new and empty. "Killed" means the
process stops and its disk survives. A new node that loses its disk is replaced by another empty one.

| Step | Node 1 is killed | Node 2 or 3 is killed |
|---|---|---|
| **G1. Convert.** Node 1 drains, starts a one-voter Raft group per partition from its state and a one-voter layout group with version 1, then writes one durable marker. It also changes its exclusive lock on the history archive to a shared one | Before the marker: it starts as a single node from its journal, and deletes the unfinished groups. After: it starts as a cluster of one. No writes are accepted in between | Not involved |
| **G2. Add members 2 and 3** | The members are in the layout or they are not. The request is repeated | It joins again with the same id and disk |
| **G3. Grow the layout group.** 2 and 3 catch up as learners, then all three vote | In the joint membership, layout changes wait for node 1. Before and after, see the last row | Before the vote: the step waits. After: two of three remain |
| **G4. Seed the engine (S1–S2)** for every partition | Service stops until it restarts, as for any single node. The copy resumes, or restarts if the snapshot is gone | The copy resumes. Node 1 releases the log it holds past the limit |
| **G5. Follow (S3)** | The same. Learners continue where they were | The learner catches up, or is seeded again |
| **G6. Vote (S4).** `{1}` becomes `{1,2,3}` in one change, per partition | Before the joint entry commits: `{1}` still decides. In the joint membership: node 1 is needed until it returns, and nothing acknowledged is lost. After: 2 or 3 is elected | Before: the step waits. In the joint membership and after: two of three remain, enough together with node 1 |
| **G7. Searchable (S5)** | 2 or 3 leads. Writes continue. If no other copy is complete yet, reads answer `503`, and the store copy waits until node 1 returns | The copy continues after the restart |
| **G8. Finish.** The change is closed. Moving preferred leaders is a separate change | The new layout leader closes it | The same |

- **Never by way of two voters.** `{1,2}` needs both nodes, so losing the new node 2 would stop a healthy node 1 (M6).
- **The layout group grows first**, so a later step can continue without node 1.
- **If node 1's disk is lost before G6 is committed,** writes that never reached another node are lost, as on any single
  node. Redundancy starts at G6 for writes, and at G7 for search and history: a disk lost between the two loses the
  history that no other node has yet. The operator's guide must say this.
- G1 needs a write pause. Whether it can happen inside the running process, or needs a restart, is for its slice.

**Crash analysis: replace a dead node.** Voters are `{A, B, D}`, D is dead and N is new.

| Step | A or B is killed (its disk survives) | N is killed | D comes back |
|---|---|---|---|
| **P1. Add N** and mark D as being replaced | No quorum until it restarts. The request is then stored or repeated | It joins again | It is still a voter, and helps. The change can be cancelled |
| **P2. Swap D for N in the layout group** (N catches up first) | No quorum until it restarts. A joint membership is then finished by asking again | Before the swap: waits. In the joint membership: A and B are a majority of both sets | Before the commit: a voter. After: refused |
| **P3. Seed and follow** (S1–S3), per partition | That partition stops until the node restarts. N then resumes | It resumes | A normal voter again |
| **P4. Vote.** `{A,B,D}` becomes `{A,B,N}` | Before the joint entry commits: no quorum, wait. In the joint membership: the same, because one of A and B is not a majority of `{A,B,D}`. After: the other one and N remain | A and B are a majority of both sets | Before the commit: a voter. After: M5 |
| **P5. Searchable** | The other one still has a complete copy. N continues from it | It resumes | Refused |
| **P6. Mark D `removed`** | The new layout leader repeats it | No effect | Refused for good. It must join as a new, empty member |

- **D is `excluded`** if it was dead when layouts were adopted (section 7), or named as lost in a forced recovery. It is then
  refused in every row, returns only as a new member, and stays excluded if the change is cancelled. If it was excluded at
  adoption, it is not in the layout group, so P2 adds N there instead of swapping: `{A,B}` becomes `{A,B,N}`. The P2 row
  holds for that too.
- Until P4 is committed, a second failure stops the partition but loses no acknowledged write. This is why voting does
  not wait for the history.
- **D is not removed first.** `{A,B}` also survives no failure, and D could no longer help if it returned.
- **With RF=2, a dead node is a lost majority.** Only its return or a forced recovery helps.
- **If D held the only searchable copy** (today's placement), its history is lost with its disk. Running instances can be
  rebuilt from the engine state only in part: it does not hold their finished elements, taken flows or past variables
  (ADR 0075, section 7). Only a copy on every voter prevents this.

### 6. Routing

| Traffic | Goes to | During a change |
|---|---|---|
| Writes and job activation | The partition's current Raft leader. If none is known, any voter, starting with the preferred leader | Raft decides. A former leader refuses, and the caller tries again |
| By-key reads | This node if its copy is complete and caught up, otherwise another such voter | A copy counts only after S5 |
| Searches | One complete, caught-up voter for each partition | The same. A partition with none fails the search with `503`. It is never left out silently |
| Peer links | The addresses in the layout, checked by cluster id, member id and data directory | A new member is accepted once its entry is known, and a removed one is refused |

**"Caught up"** means that the copy has projected to within a stated lag of the commit index it last heard from the
leader, and has heard from the leader recently. A copy that has not is passed over. "Not found" may only come from a
complete, caught-up copy. As today, a read may be slightly behind a write.

**Paging across a failover.** D4 compares copies at the same position, and another caught-up voter may still be behind
the one that issued the cursor. It may not have the cursor's row yet. A voter that is **ahead** is a problem too: a page
of active instances ends at X, X completes, and X no longer matches the filter. Today's search looks up the cursor's
row, requires it to match, and answers `400` in both cases (`server/src/search/process.rs`). So:

- **A cursor is a place in the sort order, not a row.** It carries the sort values and the key of the last row, as they
  were when the page was read. The next page starts after that place. The row is not looked up, so it may have changed,
  stopped matching or been deleted. This applies to every search, and also on one node.
- It also carries, for each partition searched, the generation and the position its page was read at. Cursors are opaque
  to clients, so this does not change the API.
- Rows may still change between two pages, as today. A row whose sort value moved can be seen twice or not at all.
- The next page may come from any complete copy that has reached those positions. The same voter is preferred.
- A copy that is behind may wait briefly. If no copy gets there in time, the answer is `503`, and the client repeats the
  same request.
- After a forced recovery of a partition its positions no longer compare. An older cursor that covers that partition is
  refused, and the client starts again from the first page.
- **During a rolling upgrade, nodes keep issuing today's cursor** until every member that can serve a search reads the new
  one. An older release refuses any other length (`decode_cursor` in `server/crates/nano-search/src/query.rs`), and the
  next page may reach any node. Every upgraded node reads both formats from the start. Support is announced in the join
  handshake, like support for layouts (section 7), and an unknown member counts as not supporting it.
- Today's cursor has neither sort values nor positions, so it keeps today's behaviour, `400` included. R4 covers only the
  new one. If a node is downgraded later, it refuses new cursors, and the client starts again from the first page.

**The layout version is a hint, never a permission.** Links and forwarded requests carry `(generation, version)`. A node
that sees a higher one fetches it. A node that receives a misdirected request refuses it with its own version, and the
sender refreshes and tries again. A node never refuses work it can prove it may do only because the sender's version is
old.

**Adding partitions later** would need what `RoutingState` holds: which partitions accept new instances, and which
partition a correlation key belongs to. The two must have versions of their own, because a new partition can take new
instances before it can take part in correlation. The layout format leaves room for them. This ADR does not design them.

| | Invariant |
|---|---|
| R1 | A stale layout can cost a retry. It never causes a write on the wrong partition, a false "not found" or a shorter search result. |
| R2 | Losing one node leaves every search over running instances answerable, if the other voters of its partitions are complete and caught up. With per-node history the same holds for finished instances. |
| R3 | A read is never answered by a `building` copy, a removed or excluded member, or a voter cut off from the leader. |
| R4 | A page is never read from a copy that is behind the positions in its cursor. Within one generation of the partitions searched, neither a failover nor a change to the cursor's row makes a valid cursor in the new format invalid. |

### 7. Existing clusters and rolling upgrades

**Adoption.** After the upgrade, every node computes today's placement one last time, with the current formula. That is
version 1: the replica sets, the owner as preferred leader, and the nodes that project today as projectors. An
observer is a learner of every partition. The nodes compare digests of their result. When all agree and all support
layouts, the layout group is formed and version 1 is committed. No data, leader or vote moves. Until then the cluster
works from the computed placement, which is the same.

- If the digests differ, adoption stops with an error that names the setting. Today such a cluster can run with
  different ideas of its placement.
- If a node is dead, adoption would wait for ever, and the node could not be replaced. The operator may therefore adopt
  without a named node, as long as a majority of voting members agrees and supports layouts. Version 1 then lists that
  node as `excluded`.
- **`excluded` is final.** The node's data directory was never checked, so it may not vote again (M3). Peers refuse its
  links whatever release it runs, and it returns only as a new, empty member. It stays in the **partition** voter sets it
  had until a change replaces it, so the partitions keep the quorum size they had. This costs a new copy if the node was
  healthy after all.
- **An `excluded` node is never a voter of the new layout group.** Its first voters are up to five of the voting members
  that agreed to the adoption, lowest ids first. Otherwise version 1 might never commit: with nine voting members and
  four of them dead, a group of five that included the dead ones would have one voter left.
- **Only one layout group can form.** The majority is counted over **all** voting members in the settings, the excluded
  ones included, so any two majorities share a member. Before the group forms, each member durably records the version 1
  and the first voters it agreed to. It agrees to others only once the earlier group can no longer form (V1).
- **A partition led by a promoted observer (ADR 0072) blocks adoption**, because version 1 would not describe reality.
  Voting must be handed back first (https://github.com/nanobpm/nano-bpm/issues/4104).

**Mixed versions.**

- A node that supports layouts says so in the cluster join handshake, like every other feature
  (`server/crates/nano-falcon-protocol/src/cluster_join.rs`).
- No change starts until every member supports layouts, **not counting `excluded` and `removed` ones**. They can neither
  vote nor connect, so their release does not matter. From the first change on, a node without support is refused.
- The same goes for every new format that another node must read: it is sent only once all its possible readers support
  it. For cursors, which travel through the client, those are all members that can serve a search (section 6).
- Example: with RF=3, A and B are upgraded and D dies on the old release. The operator adopts without D, and the
  replacement of D can start at once.
- A new member follows the join checks that exist today, including upgrade boundaries (ADR 0066). A rolling upgrade
  should not run at the same time as a change, but a change that is running survives restarts.
- `all_peers_support` (`nano-server-raft/src/peer.rs`) asks every voting node in the static list. It must ask the
  current members instead, without `excluded` ones, or a removed node would block new features for ever.

**Downgrade.** It is safe only while the layout is **version 1 without an `excluded` member**, because an older release
then computes the same placement, **and only if the settings the older release starts with reproduce the stored
placement**. Section 2 lets placement settings differ from the layout without changing it: for example, adopt two nodes
with three partitions, then add a third address to `NANOBPMN_NODES` for discovery only. The layout still places
partition 2 on node 0, but an older release computes node 2 (`server/crates/nano-server-runtime/src/cluster.rs`). So
`may_downgrade` also takes the placement the downgrade settings compute and answers yes only when it equals the stored
one. The predecessor-release guard makes the same check at startup, but only in a release that still computes placement
from settings. A release that takes placement from the layout, as slice 1 does, never refuses to start because
`NANOBPMN_NODES` differs (section 2). Any other layout is unsafe:

- After a change, an older release would compute owners from its settings and might form groups that should not exist.
- After an adoption with an exclusion, an older release does not know the exclusion, even though no change has run. It
  would let the excluded node connect and vote again, against M5.
- After a forced recovery, the same holds for the lost members.
- Copying the stores again after a gap also raises the version. An older release would not find the new directory.

As in ADR 0075, the refusal to start on such a layout must ship **one release before** the first change, exclusion or
forced recovery is possible. It checks the layout itself, not whether a change has run.

**`leader-durable` clusters** adopt version 1, but changes are refused at first. Their writes are acknowledged by one
node, and failover starts a new lineage, so M1 cannot hold as stated. A later slice defines what "keeps acknowledged
writes" means there.

### 8. Relation to other ADRs

| ADR | Effect |
|---|---|
| 0066 | Unchanged. Copies apply the same commands. The layout is not engine state, so it adds nothing that must be deterministic |
| 0072 | An observer is a learner of every partition, now listed in the layout. Its rule that a changed observer set needs a restart of the whole cluster goes away. Promotion becomes one form of forced recovery |
| 0074 | Its base copy is the seed, and its section 7 kernel is the forced recovery. Step I6 is the first user |
| 0075 | Section 7 is extended: with per-node history, every voter projects without a sink. L3, S6 and P1–P3 apply as they are |
| 0019 | The static owner becomes the preferred leader. Its rule that a live leader is not displaced stands |

## Kernels, models and proofs

As `AGENTS.md` requires, each decision is a pure kernel with small inputs, apart from the code that gathers them. Names
are suggestions.

| Kernel | Decides | Evidence |
|---|---|---|
| `genesis_placement` | Version 1 from the settings | Equivalence test against `Topology` for all small clusters |
| `first_layout_voters` | Voting members, and which agreed or are excluded, to the first voters of the layout group, or a refusal | Kani: only members that agreed, never an excluded one, and never without a majority of all voting members (V1) |
| `may_issue_new_cursor` | Which members can serve a search, and which read the new cursor, to yes or no | Kani: never yes while one that can serve a search does not support it, or is unknown (R4) |
| `plan_change` | Goal and layout to steps, or a refusal | Kani: every state in between, joint ones included, satisfies C5, M4, M6 and D3 |
| `may_start_change` | Member states and capabilities to yes or no | Kani: a member that can still vote or connect is never skipped, and an `excluded` or `removed` one never blocks |
| `next_step` | Layout and observed state to do, wait or finished | Kani: repeating it changes nothing (C2). `cover!` for every step |
| `accept_membership_request` | Expected and current generation and entry, and the term for a leader move, to accept or refuse. Called by the Raft core in the turn that appends | Kani: accepted only if all are equal (C3) |
| `cancel_complete` | Start records and the committed membership entry to done, or rewrite first | Kani: once done, `accept_membership_request` refuses every request the change could have sent (C3) |
| `accept_copy_request` | Generations, copy or store id, layout and local copy state to accept or refuse | Kani: never touches a copy or store set other than the one named, and never overwrites one in use (C3) |
| `may_replace_group` | All known memberships of a group, and which voters are lost, fenced or neither, to yes or no | Kani: never yes while a quorum of the newest one remains, or while a remaining voter is not fenced (M2, M7) |
| `may_vote` | Identity, log and lag to yes or no | Kani: M3 |
| `may_downgrade` | Version, generations, exclusions, stored placement and the placement the downgrade settings compute, to yes or no | Kani: yes only for version 1 of the first generation without exclusions whose computed placement equals the stored one |
| `choose_reader` | Copy states and the cursor's positions to a voter, or none | Kani: never a `building` or cut-off copy (R3), nor one behind the cursor (R4) |
| `copy_covers` | `R` and the oldest event the target kept to accept or refuse | Kani: an accepted copy has no gap (D1) |

**TLA+.** One new model covers what a kernel cannot: the layout group and one partition group running together, with
crashes, two runners, a cancel, a forced recovery, and messages that arrive at any later time. It checks V1, C1–C3, M1
within a generation, M2, M6, and M7 across generations, and that a change finishes once crashes stop. Joint membership
is modelled as openraft does it. The model must fail in each of these cases:

- the check for the expected membership entry is removed, or a runner may send without a start record;
- the check and the append are two actions: a runner stops between the joint and the final membership, a cancel completes,
  and the runner continues after its node is elected again;
- a cancel completes without a newer membership entry;
- a store copy that arrives after a cancel may fill the stores that the layout names;
- a forced recovery replaces a partition that still has a quorum, or does not fence a remaining voter;
- the voter change goes by way of two voters, or an emptied disk may vote.

`formal/tla/raft/RaftHandoff.tla` has a constant `Owner`. It becomes a variable when `leader-durable` changes are
allowed.

## Implementation slices

To be filed once this ADR is accepted, and built in this order.

| Slice | Contents | Proves |
|---|---|---|
| **1. Stored layout, version 1** | The layout group, `genesis_placement`, adoption, data directory identity, and settings after the first start. All placement questions go to the layout. **A voter may start without preferring any partition.** Also the refusal to start on any layout but version 1 without exclusions, for the release before slice 2. No changes yet | V1–V5 |
| **2. Grow 1 to 3** (https://github.com/nanobpm/nano-bpm/issues/4337) | The change slot, runner and cancel; S1–S5 for new voters; G1–G8; the TLA+ model | C1–C6, M1–M4, M6, D1–D3, D5 |
| **3. Move and remove** | Moving the preferred leader, removing a copy, add and drain a node | M5, and C3, M4, M6 and D3 for moves and removal |
| **4. Replace a dead node** | P1–P6, adoption without a dead node (`excluded`) | M3 with a lost disk, M5 for a returning node, M6 with a node down |
| **5. Forced recovery** | A lost majority, the layout group included. Observer promotion on layouts | V1 and M2 across generations, M7, C3 after a recovery of the layout group alone |
| **6. Clusters with observers** | Adding and removing observers without a restart. Until slice 5, changes are refused in clusters with observers | |
| **7. `leader-durable` changes** | What is kept, and the changed `RaftHandoff.tla` | M1 restated for that tier |
| **8. Shared history** | The second column of section 4, after https://github.com/nanobpm/nano-bpm/issues/4596 | D1–D3 for unacknowledged history |

R1–R4 and D4 belong to https://github.com/nanobpm/nano-bpm/issues/4603, which builds the read model on every voter and
chooses the voter that answers. It does not have to wait for slice 1: until then it can take voters from `Topology`.

**Slice 1 is the smallest one that unblocks https://github.com/nanobpm/nano-bpm/issues/4337.** Its acceptance test uses
real processes: one partition and three voters, started fresh, survive the loss of the leader and restart in any order.
An existing cluster upgrades one node at a time, and no partition moves.

**What changes in https://github.com/nanobpm/nano-bpm/issues/4337:**

- It depends on slice 1 and on https://github.com/nanobpm/nano-bpm/issues/4603.
- It builds the general runner and the "add a copy" operation, and no growth path of its own.
- Its work becomes G1–G8. New voters join in one change, never by way of two voters.
- "Seeded from the standby base copy" now means its files and transfer, with Raft log positions, and only for S5. The
  vote needs the engine snapshot alone (section 4).
- Its placement problem is solved by slice 1. Growing changes no preferred leader, so with several partitions they all
  stay on the first node until a later change spreads them.
- "Killed at any step" is tested at every row of the crash table, with the disk kept. Losing the first node's disk before
  G6 is documented as a loss, not tested as a guarantee.
- "Full history after killing the leader" is tested after G8, when all three copies are complete.
- A document directory on disk must be shared before the first growth step (section 4).
- It handles the archive lock of https://github.com/nanobpm/nano-bpm/pull/4544 in G1.

**How slice 2 was built:**

- **G1 needs a restart** of the single node. It converts its data under the data directory lock before it serves.
- **The steps are not stored as a list.** The layout stores what is finished, and `next_grow_step` or
  `next_cancel_step` (`nano-server-runtime/src/layout_change.rs`) derives the next step from it. An exhaustive test
  covers both for two members and two partitions, and Kani proves both for up to three of each (`formal/kani/README.md`).
- **A start record names the record it replaces.** Without that, a runner that was stopped could store an old start
  record over the one of a newer runner or of a cancel, and then send a late request. The TLA+ model found this.
- **A runner reads only the committed membership entry.** openraft's effective one may still be lost with its leader, and
  the layout would then record voters that never committed. The model found this too.
- The check of the expected entry (C3) is in the Raft core, in the turn that appends. `change_membership_once` sends one
  `append_membership` request per phase, with `Precondition::LastMembershipLogId`. From one voter to three that is two
  requests: the joint entry, then the final one.
- A new leader refuses membership changes until it has committed an entry of its own term (`UncommittedLeaderLog`). A
  step waits up to five seconds for that, and then the runner tries it again.
- **An emptied member of a grown cluster has no vote**, also when `NANOBPMN_GROW` was unset (M3). A member without
  the record answers a partition message only when its sender said that the cluster did not grow. That includes a
  member without a data directory: it has no layout file, so it asks the others (`OriginWatch`). In a cluster that did
  not grow, an emptied voter still votes, as in section 1.
- A new voter counts as caught up when it is at most 1000 log entries behind.
- `formal/tla/raft/LayoutGrow.tla` checks the rules. The case of a forced recovery is left to slice 5.
- With `NANOBPMN_READ_MODEL_REPLICAS=owner` the change skips G7, and only the first node is searchable.

## Consequences

**Better**

- Nodes can be added, removed and replaced while the cluster runs, and one partition can have three voters.
- Editing the node list can no longer move data by accident.
- One operation, with one crash analysis, serves growth, moves and replacement.
- Losing a node loses neither search nor history, once every voter projects.

**Worse**

- One more Raft group per cluster, with its own quorum to watch and to recover.
- Settings and layout can differ, so the status must show the layout and every difference.
- With per-node history, a replaced node is searchable only after all history is copied, although it votes long before.
  Three voters do about three times the projection work and disk writes of one.
- Growing pauses writes once, in G1.
- A downgrade after the first change, exclusion or forced recovery needs a backup.
- Growing needs a document directory that every member can mount, if documents are stored on disk.
- A voter restored from a backup may not vote again. It must join as a new member.

## Alternatives considered

- **Only allow voters without a partition, and keep computed placement.** It would unblock the one-partition case, but
  with more partitions growth would still move owners by formula, and a dead node could not be replaced.
- **A growth path only for 1 to 3.** Rejected by the issue: replacement would need a second one.
- **Remove a dead voter first, then add the new one.** Rejected: two changes instead of one, and no safer in between.
- **Give a replacement machine the old id.** Rejected: an empty disk would vote with a forgotten past (M3).
- **Vote only when the history is complete.** Rejected: redundancy for writes would wait for a large copy.
- **Run independent steps in parallel, as Camunda now does.** Deferred: a list is easier to prove, and the plan format
  can later add dependencies between steps.

## Open questions

- Whether and when a release turns full per-node history on by default, after
  https://github.com/nanobpm/nano-bpm/issues/4603 has reported its cost.
- How a restored, older data directory with the right identity is recognised (slice 4).
- How long the write pause of G1 is on a large data directory. It was not measured.
