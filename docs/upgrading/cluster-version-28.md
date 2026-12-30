# Cluster version 28: `end` listeners of a nested ad-hoc sub-process (#4862)

The release that runs the `end` execution listeners of an `adHocSubProcess` that
is a tool of another one (#4862, capability `adhoc-nested-end-listeners-v1`) bumps
the supported cluster version to **28**
(`CLUSTER_VERSION_NESTED_ADHOC_END_LISTENERS`). Only definitions with such a
listener are affected. Earlier releases reject them at deploy.

- **While any member runs the previous release**, such a deployment is refused
  with a retryable `503`. Nothing is written, so a downgrade remains possible.
- **Downgrade stops being possible once such a definition is deployed.** The
  previous release would complete the nested sub-process without running its
  listeners, so it refuses the storage instead:
  - A Raft log entry carrying the definition is stamped with cluster version 28,
    which the previous release refuses when it reloads its log.
  - The nested container is stored with an `impl_type` value
    (`NestedEndListeners`) that the previous release does not know. The journal,
    snapshots and staged installs all carry it, so replay or a snapshot load
    fails with an ``unknown variant`` error. If the definition also needs an
    earlier cluster version, the error may name that version's variant instead.
- **Every other definition is unaffected**: it is stored and stamped as before.
- **Deleting the definition does not restore the downgrade**: the journal still
  holds its deployment.

Roll the whole cluster forward.
