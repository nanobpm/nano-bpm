# Cluster version 27: event sub-processes directly inside an ad-hoc sub-process (#4717)

The release that runs an event sub-process placed directly inside an
`adHocSubProcess` (#4717, capability `adhoc-event-subprocess-v1`) bumps the
supported cluster version to **27** (`CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS`).
Only definitions with such an event sub-process are affected.

- **While any member runs the previous release**, such a deployment is refused
  with a retryable `503`. Nothing is written, so a downgrade remains possible.
  An upgraded member also refuses it instead of forwarding it to a deployment
  leader on the previous release.
  Before it forwards to such a leader, it also refuses what it cannot parse
  itself (`400`), and an `.xml` resource whose process it rejects (`503`).
- **The previous release itself has no such check.** A deployment sent to a
  member that still runs it, while such a member also leads partition 0, is
  accepted as before: the definition is stored without its event sub-process,
  also after the upgrade. Deploy these definitions once every member is
  upgraded. If one was deployed earlier, deploy it again: that creates a new
  version, which has the event sub-process.
- **Downgrade stops being possible once such a definition is deployed.** The
  previous release would never arm the event sub-process and would complete the
  container around it, so it refuses the storage instead:
  - A Raft log entry carrying the definition is stamped with cluster version
    27, which the previous release refuses when it reloads its log.
  - The container is stored with an `impl_type` value (`EventSubProcessHost`)
    that the previous release does not know. The journal, snapshots and staged
    installs all carry it, so replay or a snapshot load fails with
    ``unknown variant `EventSubProcessHost` ``. If the definition also needs
    [cluster version 24](cluster-version-24.md), [25](cluster-version-25.md) or
    [26](job-priority.md), the error may name `Compensating`,
    `NestedSubProcessTool` or `PrioritizedTool` instead.
  - The record of an interruption (`AdHocInterrupted`) is refused in the same
    way, never skipped.
- **Every other definition is unaffected**: it is stored and stamped as before.
- **Deleting the definition does not restore the downgrade**: the journal
  still holds its deployment.

Roll the whole cluster forward.
