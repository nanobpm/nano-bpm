# Cluster version 25: embedded sub-process tools in a nested ad-hoc sub-process (#4729)

The release that runs an embedded `subProcess` as a tool of a *nested*
`adHocSubProcess` (#4729, capability `adhoc-nested-subprocess-v1`) bumps the
supported cluster version to **25** (`CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS`,
#4730). Only definitions with such a tool are affected.

- **While any member runs the previous release**, such a deployment is refused
  with a retryable `503`. Nothing is written, so a downgrade remains possible.
- **Downgrade stops being possible once such a definition is deployed.** The
  previous release would resolve the tool's scope to the outer container and
  plan modifications and migrations of it differently, so it refuses the storage
  instead:
  - A Raft log entry carrying the definition is stamped with cluster version
    25, which the previous release refuses when it reloads its log.
  - The nested container is stored with an `impl_type` value
    (`NestedSubProcessTool`, #4814) that the previous release does not know. The
    journal, snapshots and staged installs all carry it, so replay or a snapshot
    load fails with ``unknown variant `NestedSubProcessTool` ``. If the container
    also takes part in compensation, the error names `Compensating`
    ([cluster version 24](cluster-version-24.md)) instead.
- **Every other definition is unaffected**: it is stored and stamped as before.
- **Deleting the definition does not restore the downgrade**: the journal
  still holds its deployment.

Builds of `main` between #4729 and #4814, which were never released, wrote these
definitions without the stored fence, and those before #4730 also without the
stamp. This build still reads them, but an older binary does not refuse a
journal or snapshot without the fence, or a log entry without the stamp. As for
[cluster version 24](cluster-version-24.md), the replica divergence digest
covers the stored form, so a node that has to rebuild its state by replaying a
journal from one of those builds fails closed. Do not carry a Raft data
directory with such a deployment over from one of them.

Roll the whole cluster forward.
