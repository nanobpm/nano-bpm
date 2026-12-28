# Cluster version 24: compensation inside an ad-hoc sub-process (#4730)

The release that ships compensation inside an ad-hoc sub-process (#633,
capability `adhoc-compensation-v1`) bumps the supported cluster version to
**24** (`CLUSTER_VERSION_ADHOC_COMPENSATION`). The affected definitions are
those with an `adHocSubProcess` that takes part in compensation: it holds a
compensation boundary, handler or throw, or carries a compensation boundary
itself.

- **While any member runs the previous release**, such a deployment is refused
  with a retryable `503`. Nothing is written, so a downgrade remains possible.
- **Downgrade stops being possible once such a definition is deployed.** The
  previous release would run the container without compensating, so it refuses
  the storage instead:
  - A Raft log entry carrying the definition is stamped with cluster version
    24, which the previous release refuses when it reloads its log.
  - The definition itself is stored with an `impl_type` value
    (`Compensating`) that the previous release does not know. The journal,
    snapshots and staged installs all carry it, so replay or a snapshot load
    fails with ``unknown variant `Compensating` ``.
- **Every other definition is unaffected.** An ad-hoc sub-process without
  compensation is stored and stamped exactly as before.
- **Deleting the definition does not restore the downgrade**: the journal
  still holds its deployment.

Builds of `main` between #633 and #4730, which were never released, wrote these
definitions without the stamp and the fence. This build reads them and keeps
compensating, but an older binary does not refuse them. The replica divergence
digest covers the stored form, so if such a node later has to rebuild its state
by replaying a journal written by one of those builds, the recorded digest does
not match and recovery fails closed. Do not carry a Raft data directory with
such a deployment over from one of those builds.

Roll the whole cluster forward.
