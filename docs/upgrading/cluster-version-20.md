# Cluster version 20: staged scope-teardown announcements (#3698)

The release that ships #3698 bumps the supported cluster version to **20**
(`CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES`, capability
`scope-teardown-stages-v1`) and the snapshot format to **15**. A scope
teardown now journals its containers' `ElementTerminating` announcements
within the fan-out byte budget, across commands, where the previous release
journals them all in the starting command.

- **While any member runs the previous release**, the leader does not mark
  entries, so every replica announces every container at once, as before.
- **A marked entry** carries cluster version 20, and the transport does not
  replicate it to a member without the capability.
- **Once a partition has staged a teardown** it journals a
  `ScopeTeardownStaged` fence, writes snapshots at format 15 (which the
  previous release refuses) and requires the capability of every peer.

Roll the whole cluster forward.
