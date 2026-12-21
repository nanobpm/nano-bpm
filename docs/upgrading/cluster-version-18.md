# Cluster version 18: canceling listeners before an interrupting timer boundary (#3464)

The release that ships #3464 bumps the supported cluster version to **18**
(`CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS`, capability
`boundary-canceling-listeners-v1`) and the snapshot format to **13**. When an
interrupting timer boundary fires on an element holding resting user tasks
with `canceling` task listeners, those listeners now run first; the boundary
takes its flow once the last one completes. The previous release interrupts
synchronously.

- **While any member runs the previous release**, the leader does not mark
  entries, and every replica interrupts synchronously.
- **Once every member advertises `boundary-canceling-listeners-v1`**, the
  leader marks each new entry. A marked entry carries cluster version 18. The
  first deferred boundary records a one-way partition latch, after which
  snapshots are written at format 13.

After the first marked entry commits, or a format-13 snapshot is written, a
previous-release binary refuses to start on that data. Roll the whole cluster
forward.
