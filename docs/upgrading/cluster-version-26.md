# Cluster version 26: event sub-processes directly inside an ad-hoc sub-process (#4717)

The release that runs an event sub-process placed directly inside an
`adHocSubProcess` (#4717, capability `adhoc-event-subprocess-v1`) bumps the
supported cluster version to **26** (`CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS`).
Only definitions with such an event sub-process are affected.

- **While any member runs the previous release**, such a deployment is refused
  with a retryable `503`. Nothing is written, so a downgrade remains possible.
- **Do not downgrade once such a definition is deployed.** The previous release
  never arms the event sub-process and completes the container around it.
  - A Raft log entry carrying the definition is stamped with cluster version
    26, which the previous release refuses when it reloads its log.
  - **The journal and snapshots are not protected by the definition itself.**
    They carry no cluster version, so a downgraded single node, or a member
    whose log entry was already compacted into a snapshot, reads it instead of
    refusing it. [Cluster version 25](cluster-version-25.md) has the same gap
    (https://github.com/nanobpm/nano-bpm/issues/4814).
- **Every other definition is unaffected**: it is stored and stamped as before.

Roll the whole cluster forward.
