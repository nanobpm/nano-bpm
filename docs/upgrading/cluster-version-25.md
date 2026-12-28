# Cluster version 25: embedded sub-process tools in a nested ad-hoc sub-process (#4729)

The release that runs an embedded `subProcess` as a tool of a *nested*
`adHocSubProcess` (#4729, capability `adhoc-nested-subprocess-v1`) bumps the
supported cluster version to **25** (`CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS`,
#4730). Only definitions with such a tool are affected.

- **While any member runs the previous release**, such a deployment is refused
  with a retryable `503`. Nothing is written, so a downgrade remains possible.
- **Do not downgrade once such a definition is deployed.** The previous release
  resolves the tool's scope to the outer container, so it would plan
  modifications and migrations of it differently.
  - A Raft log entry carrying the definition is stamped with cluster version
    25, which the previous release refuses when it reloads its log.
  - **The journal and snapshots are not protected yet.** They carry no cluster
    version, so a downgraded single node, or a member whose log entry was
    already compacted into a snapshot, reads the definition instead of refusing
    it. https://github.com/nanobpm/nano-bpm/issues/4814 tracks that fence. A
    definition that also uses compensation is refused there, through the fence
    of [cluster version 24](cluster-version-24.md).
- **Every other definition is unaffected**: it is stored and stamped as before.

Builds of `main` between #4729 and #4730, which were never released, wrote these
entries without the stamp. This build still reads them, but an older binary does
not refuse them.

Roll the whole cluster forward.
