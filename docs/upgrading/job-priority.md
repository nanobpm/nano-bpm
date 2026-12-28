# Job priority follows Camunda (#4663)

Nano now reads `zeebe:jobPriorityDefinition` on job-based elements and on the
process, and resolves, orders and updates job priorities as Camunda 8.10 does.
The full behaviour is in
[Camunda compatibility](../camunda-compatibility.md#job-priority).

**What changes for a running system**

- **A job without a declared priority gets 0 instead of 50.** Jobs created before
  the upgrade keep 50, so they are served before new undeclared jobs. If some
  models declare priorities between 0 and 50, those jobs were served after
  undeclared ones and are now served before them.
- **Out-of-range values are errors.** Any 32-bit integer is accepted and used as
  written, where values were clamped to 0..=100 before. A literal that is not a
  32-bit integer is rejected at deploy, and an expression that yields one raises
  an incident.
- **`zeebe:priorityDefinition` on a job-based task is deprecated.** It still
  works and logs a warning at deploy. Replace it with
  `zeebe:jobPriorityDefinition`; Camunda reads the old one on user tasks only.
- **The read model gains a `priority` column** (schema version 60). Live jobs are
  filled in at the first start. Jobs that already ended have no stored priority:
  search returns 0 for them, sorts them last by `priority` in both directions,
  and a `priority` filter does not match them. If the read model is rebuilt, a
  rebuilt job takes the priority the journal or snapshot holds, usually 50.

**Rolling upgrade**

A partition switches to the new rules once every member supports
`job-priority-v1`, through the one-way latch described in
[cluster version 23](cluster-version-23.md). Until then:

- jobs get the priority the previous release would give them;
- a request to change a job's priority is refused with `503` (retry it after the
  upgrade), because an older member would ignore the change.

After the switch a member that is down does not turn the rules off, and a member
on a previous release cannot rejoin. Finish the upgrade before you deploy models
that rely on the new rules.

**Ad-hoc sub-process tools with a priority (cluster version 26)**

The release bumps the supported cluster version to **26**
(`CLUSTER_VERSION_JOB_PRIORITY`). Only definitions with an ad-hoc sub-process
tool that declares a job priority are affected.

- While any member runs the previous release, such a deployment is refused with a
  retryable `503`.
- Downgrade stops being possible once such a definition is deployed. The previous
  release would drop the priority, so it refuses the storage instead. The Raft
  log entry carries cluster version 26. The journal, snapshots and staged
  installs hold the container with an `impl_type` value the previous release does
  not know, so a load fails with ``unknown variant `PrioritizedTool` ``. If the
  container also needs the fence of [cluster version 24](cluster-version-24.md)
  or [25](cluster-version-25.md), the error names that one.

**Downgrade with a listener job in the journal**

The previous release gives every execution and task listener job priority 50. It
would move such a job in the activation order when it replays one that this
release created with priority 0, so it refuses the journal instead, with
``unknown variant `Prioritized` ``. This also holds on a single node, for every
listener job in the part of the journal it replays. Take a backup before you
upgrade if you may need to go back; [downgrades are not
supported](../upgrading.md).
