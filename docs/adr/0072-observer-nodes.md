# ADR 0072 — Non-voting observer nodes

Status: **Accepted**
Date: 2026-12-18
Relates to: issue https://github.com/nanobpm/nano-bpm/issues/3577 (this decision); amends
ADR 0003 (`0003-write-path-durability-tiers.md`) and ADR 0066 (`0066-replication-model.md`);
ADR 0002 (lease digest); ADR 0019 (handoff / reclaim). Follow-ups:
https://github.com/nanobpm/nano-bpm/issues/3590 (manual promotion),
https://github.com/nanobpm/nano-bpm/issues/3591 (lag metrics and topology).

## Context

Every node owns partitions. Placement is `owner_of(p) = p % num_nodes`, the owner is the initial
leader (`quorum`) or the sole voter (`leader-durable`, ADR 0003). A replica kept in a distant region
for disaster recovery therefore owns about 1/n of the partitions, votes, and triggers failover when
the inter-region link drops. Every write to its partitions crosses regions.

## Decision

A node can be an **observer**: a non-voting replica of every partition.

- **Config.** `NANOBPMN_OBSERVERS=<node ids>` (comma-separated indices into `NANOBPMN_NODES`). Every
  node must use the same value. It is parsed by one function (`cluster::parse_observers`), which
  refuses an unparsable or out-of-range id and a set with no voter. A server refuses to start on an
  invalid value, or on observers without Raft (`NANOBPMN_RAFT=1`).
- **Placement.** Placement round-robins over the voting nodes only:
  `owner_of(p) = voters[p % num_voters]`, the replica set is `RF` consecutive voters, and RF is
  clamped to `[1, num_voters]`. `owner_of`, `leader_of` and `replicas_of` never return an observer.
  With no observers this is exactly the old formula (an equivalence test pins it).
- **Raft membership.** `learners_of(p)` is every observer, for every partition. The leader that forms
  a group adds them as openraft learners after it is established, in both modes (in
  `leader-durable` the other replicas are learners too). The learner set is reconciled
  periodically: by the `leader-durable` recovery tick, and by a small quorum-mode loop that runs only
  when observers are configured. A `leader-durable` failover promotion re-adds observers to the
  fresh lineage through the same step-down barrier as the surviving replicas. One function
  (`bootstrap_learners`) decides the learner set for all three paths.
- **Hosting.** An observer owns no partition and has no local journal. It hosts a learner member of
  every partition (`hosted_partitions`) on a replica engine, like a follower. Its read model has no
  shards: reads are served by the partitions' owners. Writes are forwarded to the partition leader,
  as from any gateway.
- **Join validation.** The cluster join handshake carries `x-nano-cluster-observers` (canonical,
  ascending ids). Both the acceptor and the dialer refuse a peer whose set differs
  (`JoinRejection::ObserverMismatch`). A peer that sends no header (an older binary, or one with no
  observers) is read as the empty set: it joins an observer-less cluster, so rolling upgrades work,
  and is refused by a cluster with observers, because it would place partitions on the observers.

### Open questions settled

- **Lease digest (ADR 0002).** Observers receive the lease digest, and the retirement and
  watermark digests, like any follower: the leader sends them to `members_of(p)` (replica set plus
  observers). A promoted observer therefore already holds redelivery state, and its replica engines
  retire terminal instances instead of growing without bound.
- **Determinism (ADR 0066).** An observer re-runs the engine on committed commands, exactly like a
  follower. It adds no new determinism surface, so observer support does not wait for the open
  defects (node-local cluster variables, deployments installed outside the log). Those defects affect
  followers and observers the same way and are fixed there once.
- **Handoff and reclaim (ADR 0019).** Failover, reclaim and hand-off iterate the replica set
  (`replica_partitions`, `replicas_of`), which never contains an observer. The settle barrier waits
  only on replica-set peers, so a down observer never delays group formation. An observer never
  self-promotes.
- **Snapshots over a slow link.** An observer is a disposable learner in both modes: on restart it
  re-joins fresh and installs the leader's snapshot (see *Recovery keys on the voting role*). A
  far-behind observer catches up by InstallSnapshot.
  It never gates commits, so a slow link costs only its own lag.

### Recovery keys on the voting role

Whether a replica is disposable (rebuilt as a fresh receiver after a Raft core shutdown or a
divergence fail-stop, and hosted fresh on boot) depends on the node's **voting role**, not on the
replication mode: an observer is a non-voting learner in both modes, so it always resyncs from the
leader, like a `leader-durable` follower. Only a `quorum` voter must resume its durable log.

### Manual promotion for disaster recovery

When every voter is lost, an operator can promote an observer to the sole voter of every
partition (https://github.com/nanobpm/nano-bpm/issues/3590). It is an admin command, **never
automatic**: failover, reclaim and hand-off still iterate the replica set only, so an observer
never promotes itself.

- **Command.** `POST /debug/cluster/promote-observer?generation=<N>` on the observer (behind the same
  authentication as every other route), or the CLI
  `nanobpm-gateway-rest-server cluster promote-observer --generation <N> [--url <observer base URL>]`, which posts
  to it (sending `NANOBPM_API_TOKEN` as a bearer token when set). The response lists, per
  partition, the promotion epoch, whether the observer now leads it, and `appliedIndex`: the last
  entry of the lost lineage the observer had applied, i.e. the recovery point, and `durable`:
  whether the promoted lineage is on a durable Raft log that survives a restart (`false` only
  without a data directory).
- **Recovery generation.** The operator must supply the generation; it is never defaulted or
  derived (a request without a positive one is refused, 400, with how to choose it). Generation
  `N` promotes at epoch `N * 2^32` (`fence::recovery_epoch`). Two observers that last saw the
  same epoch cannot tell their recoveries apart locally, so a derived epoch could tie and the
  lower node id would win, leaving the later recovery unable to fence the earlier one. The
  operator therefore gives every promotion a generation higher than every earlier one in the
  cluster; the highest wins. A generation whose epoch does not supersede the register the
  observer already saw is refused (409) before anything changes, naming the minimum. So is one
  below the formed-epoch watermark a failed or crashed earlier attempt left on the observer's disk,
  because a restart could not resume that lineage. A repeated
  request with the same generation returns the completed report while that promotion is still
  live. Once a promoted lineage's core has shut down (it is not rebuilt as a receiver) the
  operator re-runs the command with a higher generation, but only on a node without a durable
  promoted lineage: a node with a committed promotion marker (#3703, below) refuses any new
  promotion (409) and the operator restarts it to recover that lineage.
- **Promotion reservation and its precondition (#4447).** Before an observer asks its peers for
  their lineages, it reserves the promotion in its own register, and an observer holding a live
  reservation reports itself to a peer that asks. Two observers promoted at overlapping times
  that **can reach each other** therefore see each other, and at most one succeeds; a refused
  promotion releases its reservation, so a retry works. The reservation does **not** cover
  observers that cannot reach each other: a peer observer that does not answer counts as lost,
  exactly like a voter (*Liveness probe*). Two observers cut off from each other while every
  voter is down can both be promoted; preventing that would need a quorum that does not exist in
  this situation. It is the operator's responsibility: before promoting, confirm that every other
  observer is reachable or really stopped, and promote **only one**. If two are promoted anyway,
  both serve writes until they can reach each other. Then, per partition, the ordinary promotion
  fence decides (`fence::wins` in `handle_promotion`): the higher epoch wins (higher generation;
  on an equal epoch the lower node id). The losing observer adopts the winning lineage, retires
  that partition from its promotion marker and rebuilds as a receiver, discarding its own log, so
  every write it accepted since its promotion is lost.
- **Liveness probe.** A voter that answers the observer's handshake and refuses the link
  (version, observer-set or required-feature mismatch, an HTTP rejection) is alive, so it counts
  as reachable and refuses the promotion. Only a voter that does not answer counts as lost.
- **Refusal.** One pure kernel (`nano_server_runtime::observer_promotion::decide_promotion`, the
  `Disaster` input of the shared takeover kernel `nano_server_runtime::takeover::decide_takeover`,
  ADR 0074 section 7) decides. The request is refused (409) on a node that is not an observer, and while **any**
  voter is reachable: a reachable voter means the voting cluster can still recover itself, and a
  second lineage beside it would be a split brain.
- **All-or-nothing.** Before any lineage changes, a preflight
  (`observer_promotion::preflight_partitions`) refuses the request (409) if the observer hosts no
  replica of some partition, or its replica is divergence-latched. Then every partition is
  promoted **locally** first, without telling any peer: a staged lineage is hidden from solicit
  answers and learner reconciliation until every partition succeeds. If one fails, every partition touched so
  far is rolled back to a leaderless receiver, the request answers 500 naming the failed
  partition, and nothing was announced; the operator retries. A slow partition is not a failed one:
  the promotion waits up to 30 seconds for each partition's election and for each seed snapshot
  (https://github.com/nanobpm/nano-bpm/issues/5061). Only when every partition is
  promoted is each one announced and its members re-added. After a rollback, a retry reports
  `appliedIndex` as unknown (the engine state is kept, the lost lineage's index is not).
- **Lineage.** For each partition the observer forms a fresh single-voter group on its applied
  state, at the generation's epoch, exactly as a `leader-durable` failover does
  (`promote_partition`), in both replication modes. `change_voters_to` on the old group is not
  usable: it needs a commit by a voter quorum, and the precondition is that no voter answers.
- **Fencing.** The promotion is announced at its epoch, and a fence loop on the promoted observer
  re-adds every member missing from the fresh group through the step-down barrier for as long as
  it leads at that epoch. A returning voter therefore adopts the higher epoch and rebuilds as a
  **receiver** of the promoted lineage, discarding its own log, instead of re-forming the old group.
- **Serving.** A published promotion is served: the promoted observer takes creates, activates
  jobs and fires timers on the partitions it leads. The observer serving fence
  (`node_may_serve_led_partition`) admits exactly that lineage, through the one predicate
  `published_manual_promotion` (an observer whose promotion register names it leader, with a
  lineage no longer staged). A staged lineage and a stale voting membership stay fenced. The
  observer reconciliation loop keys on the same predicate and never demotes such a leader:
  handing voting back to returning voters is an operator action.
- **Reads after promotion (limitation).** A promoted observer projects its promoted partitions into
  an in-memory read-model shard, so GET and search serve them. That shard is not durable yet:
  instances that finish after promotion can disappear from GET and search after a restart, until
  durable promoted shards land (https://github.com/nanobpm/nano-bpm/issues/4381).
- **No automatic path undoes a promotion.** Every automatic path that can move, reclaim or hand
  off leadership checks one guard, `partition_led_by_live_promoted_observer` ("this partition is
  led by a live, manually promoted observer"): the observer reconciliation loop, the
  `leader-durable` recovery tick on a returning owner (neither a reclaim self-promote nor a
  hand-off request), and the acceptance side of a hand-off request (`handle_handoff_request`), so
  a request from an older or unaware node is refused too. On the leader the guard is
  `published_manual_promotion`; on any other node it holds when the partition's leader (the Raft
  leader, else the promotion register's named leader) is a configured observer that is **live**.
  Live means its link can be dialled (`peer_reachable`); a promoted observer whose link cannot be
  dialled counts as **dead**, and the existing `leader-durable` recovery takes the partition over
  as for any lost leader. Only the operator hand-back bypasses the guard
  (https://github.com/nanobpm/nano-bpm/issues/4104).
- **Hand-back.** Once the voters return and catch up as learners, the operator runs
  `POST /debug/cluster/hand-back` on the promoted observer, or the CLI
  `nanobpm-gateway-rest-server cluster hand-back [--url <observer base URL>]`. For every partition
  the observer leads through the published promotion, it changes the voters to the most
  caught-up non-observer learner (the same choice as `voters_without_observers`; the observer
  stays a learner). All-or-nothing preflight: it is refused (409), with nothing changed, on a node
  that leads no promoted partition, while any promoted partition has no caught-up returning voter,
  and when the vote would move from disk to memory or to a voter that cannot keep it (see
  *Durable hand-back*). A membership change that fails part-way
  returns 500 listing the partitions already handed back; a retry hands back the rest. A change
  that times out or errors after it committed (the committed membership excludes this node) counts
  as moved. One whose final membership is appended but not committed is still owed, although Raft
  no longer reports this node as leader: a retry waits for that commit, and the command never
  reports success, or drops the completed-promotion record, before every transfer is committed.
  When every vote has moved and only a marker retirement was missing, a retry returns 200 with an
  empty list, also when a reconciliation tick retired the marker first. Once the
  observer has seen the committed membership without its vote, that holds whatever epoch and voter
  the lineage reaches later. If an announcement overtook that membership, the observer recognises
  the lineage at `e + 1`, or at the higher epoch the voter reserved for it (a voter that restarted
  after its first reservation reserves the next one). Any other later epoch may be a fresh log, so
  it is not reported as a finished hand-back.
  The **promotion identity moves with the vote**: the partition's promotion register goes from the
  observer to the new voter at the next epoch. No message carries this. Every node derives it from
  the replicated membership (`moved_vote_register`), because nodes other than the two involved read
  the register too. Only the new voter moves it on its own appended entry (it is the only voter of
  that configuration); every other node decides from its committed (applied) membership alone, so
  it waits until the final membership is committed, and a later uncommitted change (say, a learner
  addition) does not hide a hand-back that did commit. A final
  entry that is only appended does not prove the new voter holds it, and the hand-back may never
  commit. The next epoch (`e + 1`) always names the **inherited** log. The new voter may
  self-promote a **fresh** log while the hand-back commits through its old one (it cannot dial the
  observer, whose appends still reach it), so a self-promotion over a promoted observer's register
  claims `e + 2` (`next_self_promotion_epoch`). That announcement supersedes the register of every
  bystander, whether or not it applied the hand-back, and rebuilds it as a receiver. Recovery
  generations are 2^32 epochs apart, so the next generation still supersedes both. So, if the new voter is lost as well, another observer can be promoted while
  the first one, now a learner, is still reachable. The new voter also takes over the step-down
  fence: a replica that missed the promotion or the hand-back steps down to its lineage when it
  returns, in both replication modes.
  The old observer is pinned in memory to the moved lineage, as every other receiver of it is, so
  its member refuses Raft RPCs of the lost lineage, also on the empty receiver a recovery installs.
  While a transfer is in flight the register still names the observer, and that alone arms the same
  sender guard.
  The snapshot and log prefix the new voter inherited still name the observer as sole voter. An
  observer that comes back empty would install them and elect itself beside the new voter, so an
  observer refuses any replicated membership in which it is the sole voter, and the new voter
  compacts its log past the committed hand-back so that the observer can resync.
- **Data-loss bound.** Every entry the voters committed that the observer had not yet applied
  when they were lost is gone: the partition recovers up to `appliedIndex`, and nothing after it.
  The bound is the observer's replication lag at the moment of the disaster (a lost completion
  redelivers; a lost create was acknowledged to its producer and is not recovered). Entries the
  returning voters still hold past that point are discarded when they rejoin as receivers.
- **Operating limits.** This first slice is a minimal, fail-closed promotion. Read these limits
  before using it; take a backup of the promoted node first.
  - **Restart behaviour.** With a data directory, the promoted observer survives a restart (see
    *Durable promoted lineage* below). Without one (an in-memory deployment) the promoted lineage
    stays volatile: the report says `"durable": false`, and a restart loses the recovered state and
    later writes and boots the node as an observer again. A returning voter may be restarted
    after it stepped down (https://github.com/nanobpm/nano-bpm/issues/3704): see *Returning
    voters*. If a
    promoted lineage's Raft core shuts down, it is not rebuilt; re-run the command with a higher
    generation.
  - **Reseeding of receivers.** A receiver rebuilt empty (its engine died or was fenced) is
    marked unseeded and the preflight refuses to promote it until a leader reseeds it. The mark
    clears once the rebuilt member applies any entry from a leader; that entry is not yet
    required to come from an authoritative baseline (a snapshot or the full log), so the check is
    a guard, not a proof of completeness (https://github.com/nanobpm/nano-bpm/issues/3774). After a
    manual promotion, `announce_promoted_partition` calls `ensure_promotion_seed_snapshot`, which
    snapshots the seeded engine and purges the log up to it, and `add_learner_through_stepdown`
    refuses to add a returning voter as a learner until that snapshot and compaction have
    succeeded, so a returning voter is always rebuilt from the recovery point
    (https://github.com/nanobpm/nano-bpm/issues/3689). If the compaction keeps failing, the
    promoted observer still serves writes, but returning voters stay out of the group: the log
    warns `partition <p> has not snapshotted its seeded engine ... deferring learner admission to
    the recovery tick` and every recovery tick retries. The operator fixes the cause (usually
    disk space or I/O on the promoted node); the voters then rejoin on the next tick.
  - **Returning voters.** A returning voter adopts the higher epoch and rebuilds as a receiver of
    the promoted lineage, discarding its own log and every entry past `appliedIndex`. Its
    adoption is recorded per `(epoch, leader)`, not yet bound to the live receiver member, so a
    receiver that is later rebuilt is still reported as adopted until the fence loop re-adds it
    (https://github.com/nanobpm/nano-bpm/issues/3773).
    With a data directory the step-down is durable (#3704, `adopted_lineage`): before it
    retires its old member and acknowledges, the voter writes `<data_dir>/raft/adopted-lineage.json`
    (the adopted epoch and leader of each partition; temp file, fsync, rename, fsync of the
    directory), and once the old member is retired it deletes its old voting log
    `<data_dir>/raft/p<N>`. If the record cannot be written the step-down is not acknowledged and
    the fence loop retries. At boot every recorded partition is hosted as a fresh receiver of the
    recorded leader, with the promotion register seeded from the record; it never resumes the old
    log (a leftover one is deleted) and is never formed as a group by this node, so restarted
    returning voters cannot re-form the old quorum beside the promoted observer. The old core is
    stopped before the record is written, and while the write is unfinished or fails the node starts
    no core on the old log (https://github.com/nanobpm/nano-bpm/issues/4312). **Restart window:** that
    pending mark is in memory only. A node that restarts before the record is durable is again an
    ordinary member of its old group, and with enough such voters that group can elect a leader and
    accept writes until the promoted observer's next announcement (its fence loop runs every 500 ms)
    fences them; those writes are then discarded. This is accepted, with no second durable mark
    (https://github.com/nanobpm/nano-bpm/issues/4943): the node acknowledged nothing to the promoted
    observer, so it is in the same state as a voter that returned and has not heard the announcement
    yet, which no local file can prevent; a mark would have to be written by the same durable write
    that the record is; and the record is written as soon as the core has stopped. As for any
    returning voter, the operator keeps the promoted observer reachable while old voters start. A
    record that is
    unreadable, names another node or an unknown partition refuses to start. The record only
    moves forward (a later adoption of the partition rewrites it) until this node leads the
    partition again: a `leader-durable` failover self-promotion (the promoted observer was lost)
    or a reclaim hand-off reservation supersedes the entry durably BEFORE the new lineage exists
    or the vote can move (https://github.com/nanobpm/nano-bpm/issues/4280). The supersede first
    deletes any leftover old voting log durably, then removes the entry atomically, and clears the
    in-memory pin once the new group is installed; a crash in between leaves either the old
    adoption with nothing acknowledged on the new lineage, or no adoption and no old log to
    resume, so boot never deletes the log of a newer lineage. A record that cannot be updated
    refuses the leadership. A hand-off supersedes only after its epoch reservation is durable,
    under the partition's rebuild lock, and only when the incumbent is the adopted lineage's
    leader at an epoch no older than the adoption, so a delayed acknowledgement from an earlier
    incumbent keeps a newer adoption. A hand-off reservation does not remove the entry: it deletes
    the old voting log durably, then marks the entry `handoff_reserved` atomically, so a crash
    before the vote transfer restarts the node as a pinned receiver of the adopted lineage (never
    the owner of its configured group), and boot never deletes the member directory of a reserved
    entry (it may already hold the transferred newer lineage). The in-memory sender pin and the
    reserved entry stay until the receiver's committed membership names this node a voter (the
    accepted acknowledgement precedes catch-up and the vote transfer, so the receiver may still be
    empty and only the pin keeps the original leader out); then the entry is removed durably
    (without a discard) and only then the pin cleared. That release runs under the partition's
    rebuild lock for the still-installed core (an inbound RPC, the hand-off completion before it
    campaigns, and the shutdown recovery before it classifies the core), so a stale read never
    clears a newer adoption's pin; a completion whose entry cannot be removed does not campaign.
    Proposals on the receiver are held from the durable reservation until that removal, so an
    automatic election of the transferred voter cannot acknowledge a write while the record still
    names it a receiver; a failed removal (including an unreadable record, which never counts as
    removed, and a missing entry, which repeats the directory barrier) shuts the core down, and
    the shutdown recovery retries the removal and leaves the partition down, rebuilding and
    discarding nothing, while it fails. **The vote moves only to a durable receiver**
    (https://github.com/nanobpm/nano-bpm/issues/4303). In `leader-durable` mode, after its
    reservation (which deletes an adopted node's old voting log) and before it confirms that
    reservation (the confirmation is what lets the incumbent transfer the vote), the requester
    hosts its receiver on an EMPTY durable log in its member directory
    (`RaftPartition::bootstrap_fresh_durable_receiver`, after deleting that directory durably).
    A receiver that cannot be moved onto a durable log never confirms, so the incumbent keeps the
    vote and keeps leading. Once the vote moves, the sole voter's log, vote and snapshot of the
    lineage are on disk: a shutdown recovery resumes a voter on a durable log from that log (it
    is the lineage's durability point, never a disposable learner), and boot hosts a reserved
    entry by classifying the member directory fallibly (`probe_handoff_target_dir`): a
    published, readable seed snapshot is resumed from that snapshot, never from an engine
    journal that may still name the superseded lineage (a crash between the pointer's
    publication and the engine's adoption), and the durable log after it is replayed; a
    positively unseeded directory (no published snapshot, no replicated entry, no commit)
    becomes a fresh durable receiver (the incumbent still holds the vote); anything unreadable,
    corrupt or ambiguous is left untouched and the node refuses to start. While a reservation
    is recorded, every rebuilt receiver of the partition (an accepted hand-off, a promotion
    announcement, a shutdown recovery) is built on an empty durable log, never a volatile one,
    because the incumbent may still hold this node's confirmation. So a crash at any point of the
    hand-off leaves exactly one member able to resume the lineage: the incumbent until the vote
    moves, the durable requester after. Only an in-memory deployment (no member directory) still
    transfers to a volatile receiver; a shutdown recovery never rebuilds such a voter (as an
    empty receiver it would drop the group's voter, and there is no durable copy to resume), so
    the partition stays down for an operator restart.
    The sole-voter election of a live core supersedes under the partition's rebuild lock after revalidating that the core is still installed, so a concurrent newer
    adoption is never retired. A staged manual observer promotion retires an earlier adoption
    (record entry and pin) only after its promotion marker commits; a failed or crashed staging
    keeps it, and boot drops any entry a committed marker supersedes. Its pins are cleared under
    each partition's rebuild lock and only when the committed epoch supersedes them, so a newer
    adoption installed meanwhile keeps its sender fence. Otherwise voting stays with the promoted lineage until the operator
    re-forms the cluster (https://github.com/nanobpm/nano-bpm/issues/4104).
  - **One promotion at a time, per observer.** A node-wide guard serializes requests on one
    observer, and each partition is staged under its own rebuild lock. Nothing coordinates two
    observers: the operator must promote one observer only, with a generation higher than any
    earlier one.
  - **Publish is one step** (https://github.com/nanobpm/nano-bpm/issues/3772). With the rebuild
    lock of every partition held (taken in ascending order), publish checks that each staged
    member is still installed, still running and still holds its reservation, commits the marker,
    projects the partitions and releases their proposals. If any check fails, the whole promotion
    is refused. A rollback also decides under those locks and rebuilds only the partitions whose
    register still holds this promotion's reservation, so a newer lineage adopted meanwhile is
    preserved. An announcement that arrives during publish waits and is judged afterwards.
    A staged partition declines an automatic hand-off request, as a published one does.
  - **Staged members commit nothing.** The proposal hold is enforced where every proposal enters
    a partition's log, so internal proposers (the orphan quarantine) are refused as well; an
    orphan report made while staged is proposed after publish.
  - **Authentication.** The command is protected by the shared route authentication only; restrict
    who can reach the observer's admin routes.
- **Test.** `clustered_startup_tests::observer_rf3::manual_observer_promotion_recovers_every_partition_after_losing_all_voters`:
  3 voters + 1 observer, promotion refused on a voter and while voters are reachable, then every
  voter is killed, an injected failure on the last partition rolls the others back, the retry
  promotes the observer and every partition recovers its applied state and
  takes writes. It then creates, activates a job and fires a timer through the normal server
  paths, and a returning voter rejoins as a learner while the production reconciliation loop
  runs, without being handed voting back.

### Durable promoted lineage

https://github.com/nanobpm/nano-bpm/issues/3703. Two decisions:

- **Observers stay cheap; the promotion switches to a durable journal.** An observer keeps
  replicating onto volatile in-memory logs and journals. Only a promotion moves it to a durable
  Raft log per partition, `<data_dir>/raft/p<N>` (the voters' layout), in `server/src/promoted_lineage.rs`:
  1. Before any lineage changes, a staging record (`<data_dir>/raft/observer-promotion.staging`,
     the partitions being staged, each with its formed-epoch watermark before the promotion
     raises it) is written and fsynced, and the member directories are cleared. A failure here discards the partial staging and refuses the promotion (HTTP 500).
     When a committed marker already exists this step is never reached: the promotion is refused
     first (see below).
  2. Each partition forms its fresh single-voter group on an empty durable log
     (`RaftPartition::bootstrap_fresh_durable_member`, which ignores the volatile journal's
     applied record of the lost lineage) and holds every proposal.
  3. Once every partition is promoted, each one snapshots its recovered baseline into its durable
     directory (`ensure_promotion_seed_snapshot`; the snapshot files are fsynced).
  4. The marker `<data_dir>/raft/observer-promotion.json` (node, generation, and each partition's
     epoch; the leader is the node) is written last and atomically: temp file, fsync, rename,
     fsync of the directory. Then the staging record is removed.

  No write is accepted before step 4: the lineages are published (proposals released) only after
  it. If any step fails, every partition is rolled back to a receiver, the staged directories are
  discarded and the node remains an observer. A crash before the marker leaves only the staging
  record; at boot the node discards the staged directories, restores the formed-epoch watermarks
  the promotion raised (https://github.com/nanobpm/nano-bpm/issues/4622) and boots as an observer,
  so a later promotion may use a lower generation than the crashed one. A rollback in a running
  process that cannot finish this cleanup (an I/O fault) keeps the staging record; the next
  promotion request finishes the cleanup before it reads any watermark, or is refused (HTTP 500)
  with nothing changed, so a retry never replaces the original watermarks in the record
  (https://github.com/nanobpm/nano-bpm/issues/4775). Without a
  data directory the lineage stays volatile, and the report's `durable` is `false`.
- **The marker overrides the configured observer role.** At boot an observer with a committed
  marker hosts each marked partition on its durable log, as that partition's sole voter, and
  seeds the promotion register `(epoch, this node)`, so the lineage is served and not demoted.
  `observer_membership_guard` is skipped only for these partitions; the others stay observers.
  The node refuses to start when the marker names another node or a partition the cluster does
  not have, or when the recovered log disagrees with it: its voters are not exactly this node, or
  the persisted formed-epoch watermark (`<data_dir>/raft/p<N>.promotion-formed-epoch`) is not the
  marked epoch (`promoted_lineage::verify_recovered_lineage`). The completed-promotion record and
  the fence loop are restored too, so a repeated request at the same generation is idempotent.
  Fencing the returning old voters across their restart is delivered by https://github.com/nanobpm/nano-bpm/issues/3704 (see *Returning voters*).
- **No restaging over a committed lineage.** While a committed marker exists, any new promotion
  request (any generation) is refused with HTTP 409 before anything changes: no marker removal,
  no directory cleared, no member touched. Clearing the marked directories before replacements
  exist could lose acknowledged writes. The error tells the operator that this node already holds
  a durable promoted lineage: restart the node to recover it, or let the node adopt a newer
  lineage, which retires the marker partition by partition. `begin_staging` refuses too, as a
  second guard. A new promotion is allowed again only once the marker is fully retired. A
  repeated request at the same generation while the promotion is live stays idempotent.
- **Test.** `clustered_startup_tests::observer_rf3::promoted_observer_lineage_survives_a_restart`:
  a failed promotion leaves no marker and no staged directory; a promotion, writes, then a restart
  of the promoted observer as a fresh process: every partition is led again by the node as sole
  voter with its writes, and takes new ones; a marker whose epoch disagrees with the recovered log
  is refused; a higher-generation request with one promoted core shut down and the others still
  leading is refused with the marker and directories untouched, and the restart then recovers
  every acknowledged write. Unit tests in `promoted_lineage` cover a crash between baseline and marker (boots as
  an observer, partial files removed), the mismatched-marker refusals, and staging refused over a
  committed marker until it is fully retired.

### Durable hand-back

A returning voter with a Raft log on disk takes the vote through the leadership hand-off protocol
(https://github.com/nanobpm/nano-bpm/issues/3479, https://github.com/nanobpm/nano-bpm/issues/4303),
with the promoted observer as its incumbent, in both replication modes
(https://github.com/nanobpm/nano-bpm/issues/4673). Moving the vote directly would lose data: the
voter's adoption record makes it discard its log at the next restart.

1. The observer takes the partition's hand-off lease, publishes a seed snapshot and offers the
   hand-off. The lease holds back new instances of that partition until the vote has moved.
2. The voter durably reserves the next epoch, rebuilds its member on an empty durable log, stamps
   that log with the epoch (`lineage.json`), and confirms. The stamp tells a handed-back sole voter
   from an ordinary group when the partition has only one configured voter. The observer waits for
   the confirmation and for the voter to catch up.
3. The observer changes the voters to that voter alone.
4. Once its **committed** membership excludes it, the observer records whom it follows, then retires
   its promotion marker, then notes the new epoch, then moves its register, in that order. An
   announcement of the voter may arrive before the observer applies that membership; adopting it
   also records whom the observer follows before the marker goes.
5. The voter, as sole voter, retires its adoption record and accepts writes.

At every crash point at most one side can lead on its own:

| Crash | Observer after a restart | Voter after a restart |
|---|---|---|
| Before the vote moves | Resumes the marked lineage as sole voter | Resumes its reserved directory as a receiver |
| In the joint membership | Resumes it; cannot commit without the voter | Resumes it; cannot commit without the observer |
| After the final membership commits | Finds itself outside the membership; records whom it follows, then retires the marker (boot finishes a retirement cut short in between) | Resumes as sole voter with every acknowledged write |

A lost completion message needs no operator: the periodic reconciliation derives it from the
replicated membership (`settle_moved_vote`). If the observer led the joint membership again after
a crash, the operator repeats the command, which resumes. Automatic paths still never move the
vote off a promoted observer.

A voter that restarts before the vote moved resumes its copy although the other voters are down.
It stays held back while another voter reports a longer copy of the same lineage, because the
observer may be lost; the operator then hands back to that voter. What the remaining voters say
does not change that: one may still be starting, or lead the superseded lineage.

- **Test.** `clustered_startup_tests::observer_rf3::durable_hand_back`, in both replication modes:
  restarts of both nodes after the hand-back (also with one configured voter), a crash at each row
  of the table, and a marker retirement that fails.

### Not in this decision's first slice

- **Lag per observer and partition** in metrics and the console topology:
  https://github.com/nanobpm/nano-bpm/issues/3591.

## Accepted limits

- **The operator hand-back never moves a vote from disk to memory.** It is refused (409) before
  anything changes when the promoted observer keeps its Raft log on disk and a selected returning
  voter does not, when a returning voter does not report where its log is (`raftLogOnDisk` in its
  `PromotionLineages` answer: unreachable, still recovering, or an older version), or when a
  disk-backed returning voter runs a version without the durable hand-back. There is no force
  option.

## Consequences

- A remote observer adds no cross-region round trip to any write, and losing it changes nothing
  about availability or which majorities can form.
- Every node must agree on `NANOBPMN_OBSERVERS`, like `NANOBPMN_PARTITIONS`. It is read
  only until the cluster has a stored layout (ADR 0076); later it is ignored. Changing it before that is
  a re-placement and needs a full-cluster restart. A restart alone is not enough to turn an existing
  voter into an observer: its durable Raft log restores its voting membership, so a node configured
  as an observer whose recovered log names it a voter refuses to start. Demote it with a membership
  change first, or wipe its Raft data so it rejoins as a fresh learner.
- With `RF=1`, observers are still remote replicas: retirement digests and watermarks are sent
  whenever observers are configured, not only at `RF > 1`.
- Tests: placement and parsing (`nano-server-runtime` `cluster` tests), join validation
  (`cluster_join::tests::observer_sets_must_agree`), and an in-process 3 voters + 1 observer cluster
  (`clustered_startup_tests::observer_rf3`): no partition is owned or led by the observer, it is a
  learner (never a voter) of every group, every committed entry reaches its replica engine, and
  writes keep committing while it is cut off.
