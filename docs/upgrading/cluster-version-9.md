# Cluster version 9: receive tasks (#2751)

The release that ships #2751 bumps the supported cluster version to **9**
(`CLUSTER_VERSION_RECEIVE_TASK`, capability `receive-task-v1`). A
`receiveTask` with a `messageRef` now deploys as a message wait, a new
element kind that the previous release cannot decode in a deployment entry,
an install record or a snapshot.

- **While any member runs the previous release**, the deploy owner refuses a
  deployment holding such a receive task with a retryable `503`
  (`Receive task unavailable`), before anything reaches the log. Other
  deployments, including a `receiveTask` without `messageRef` (still a
  pass-through), are unaffected.
- **Once every member advertises `receive-task-v1`**, the deployment is
  accepted. Its entry carries cluster version 9, and it never ships to a peer
  that does not advertise the capability.
- **After a partition has applied or staged one**, it keeps requiring the
  capability across restarts and snapshot installs, so a previous-release
  member can no longer rejoin.

Roll the whole cluster forward before deploying receive tasks. A single-node
deployment upgrades in one step.
