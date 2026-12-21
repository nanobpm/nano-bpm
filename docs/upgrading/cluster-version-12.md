# Cluster version 12: ad-hoc script tools (#2906)

The release that ships #2906 bumps the supported cluster version to **12**
(`CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`, capability `adhoc-script-tools-v1`) and
the snapshot format to **10**. It adds two things:

- An **inline-FEEL script task** can be an ad-hoc tool. Its script runs
  inside the engine, without a job. The previous release cannot read such a
  process definition.
- A job result of an **ad-hoc tool** (an AI Agent tool call) lands in the
  tool's own scope, so the container's `outputElement` reads it. The
  previous release wrote it to the container's scope.

Both are gated per replicated entry:

- **While any member runs the previous release**, the leader does not mark
  entries. Every replica routes a tool's job result the previous way, and a
  deployment that contains a script-task tool is rejected (`INVALID_ARGUMENT`)
  before it reaches the log. Redeploy it after the roll completes.
- **Once every member advertises `adhoc-script-tools-v1`**, the leader marks
  each new entry. A marked entry carries cluster version 12, and every replica
  applies the new routing to it.
- **Entries already in the log** keep the previous routing on replay.

Once a partition has deployed a script-task tool, its snapshots are written
at format 10 and are sent only to peers that advertise the capability. After
the first marked entry commits, a previous-release binary refuses to start on
that log. Roll the whole cluster forward.

## Read database: ad-hoc containers are retyped on open

This release reports an ad-hoc sub-process container as `AD_HOC_SUB_PROCESS`
(as Zeebe does). The previous release wrote it to the read database as
`SERVICE_TASK`. The read model uses a **migration**, not dual-type readers:
the first open under this release (read-model schema version 37,
`ADHOC_CONTAINER_TYPE_SCHEMA_VERSION`) retypes the container's `definition_elements` row and all of its `element_instances` rows,
live and completed, to `AD_HOC_SUB_PROCESS`. A container is the element whose
synthetic `<container>#innerInstance` row exists in the same definition, so
genuine service tasks are not touched. Version 37 is the migration boundary:
a database stored at any earlier version, including 35 and 36, runs the
retype on its first open. Only the type column changes: history
and the saved export cursor are kept, and no reprojection runs.
