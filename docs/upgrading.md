# Upgrading Nano BPM

## Downgrades are not supported

Upgrades are one-way. A cluster upgrade can include a one-way protocol
transition (a *cluster-version transition*, such as the durable
start-dispatch acknowledgement, `start-dispatch-ack-v1`). Each member
advertises it, and the cluster commits it through its replicated log once
every member supports it. After that commit, going back to an older binary
is a downgrade, and Nano BPM does not support downgrades.

- **Before the transition commits** (some members still run the old release),
  you can roll back to the previous release as usual. One exception: if an
  observer crashed during a manual promotion under the new release, start it
  once with the new release first
  ([details](upgrading/observer-promotion-crash-rollback.md)).
- **After it commits**, do not roll back. A binary that finds a committed
  cluster version newer than it supports, in its Raft log or in a snapshot,
  refuses to start with an error that says so. It does not run on and ignore
  state it does not understand. Start a binary at least as new as the one
  that committed the transition, or restore a backup taken before the
  upgrade.

## Upgrade notes

Each change that needs operator action has its own page under
[`docs/upgrading/`](upgrading/), so parallel changes do not collide in one
file. Add a new page there and link it here, newest first.

- [Clusters on an unreleased `main` build: upgrade all members together (#4927)](upgrading/adhoc-refusal-main-builds.md)
- [Observer: finish a crashed promotion before going back to the older release (#4775)](upgrading/observer-promotion-crash-rollback.md)
- [`leader-durable`: a former leader can wait for the leader's upgrade (#4880)](upgrading/leader-durable-hand-off-rejoin.md)
- [Element instance `startDate` and `endDate` come from the log (#4906)](upgrading/element-instance-dates.md)
- [Ad-hoc sub-processes run their `end` listeners when they cancel remaining instances (#4853)](upgrading/adhoc-cancelled-end-listeners.md)
- [Listener jobs can no longer throw a BPMN error (#4839)](upgrading/listener-job-errors.md)
- [Cluster version 27: event sub-processes directly inside an ad-hoc sub-process (#4717)](upgrading/cluster-version-27.md)
- [Cluster version 28: `end` listeners of a nested ad-hoc sub-process (#4862)](upgrading/cluster-version-28.md)
- [Cluster version 25: embedded sub-process tools in a nested ad-hoc sub-process (#4729)](upgrading/cluster-version-25.md)
- [Cluster version 24: compensation inside an ad-hoc sub-process (#4730)](upgrading/cluster-version-24.md)
- [Moving or upgrading a single node through a standby: operator guide (#4333, #4336)](upgrading/standby-go-live.md)
- [Cold-job backlog move after upgrading a large job history (#4322)](upgrading/cold-job-backlog.md)
- [Cluster version 26: job priority follows Camunda (#4663)](upgrading/job-priority.md)
- [Cluster version 22: ad-hoc sub-process output mappings (#4222)](upgrading/cluster-version-22.md)
- [Cluster version 23: capability gates stay on when a member is down (#4237)](upgrading/cluster-version-23.md)
- [Process id on canonical message subscriptions (#3927)](upgrading/subscription-process-id.md)
- [`activateJobs` no longer returns `jobs[].leaseToken` (#3230)](upgrading/activate-jobs-lease-token.md)
- [Cluster version 21: staged signal recipient output (#4052)](upgrading/cluster-version-21.md)
- [Cluster version 20: staged scope-teardown announcements (#3698)](upgrading/cluster-version-20.md)
- [Cluster version 19: ordered configuration distribution (#3606)](upgrading/cluster-version-19.md)
- [Cluster version 18: canceling listeners before an interrupting timer boundary (#3464)](upgrading/cluster-version-18.md)
- [Cluster version 17: authorization enforcement policy stamp (#3455, #3597)](upgrading/cluster-version-17.md)
- [Cluster version 16: synchronous message correlation authorization (#3454)](upgrading/cluster-version-16.md)
- [Cluster version 15: fan-out teardown continuations (#3049)](upgrading/cluster-version-15.md)
- [Cluster version 13: reused definition on identical redeployment (#3080)](upgrading/cluster-version-13.md)
- [Cluster version 12: ad-hoc script tools (#2906)](upgrading/cluster-version-12.md)
- [Cluster version 9: receive tasks (#2751)](upgrading/cluster-version-9.md)
- [Cluster version 8: ad-hoc tool boundaries (#632)](upgrading/cluster-version-8.md)
- [v0.15.x → v0.16.0](upgrading/v0.15-to-v0.16.md)
