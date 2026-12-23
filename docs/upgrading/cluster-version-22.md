# Cluster version 22: ad-hoc sub-process output mappings (#4222)

The release that ships #4222 bumps the supported cluster version to **22**
(`CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS`, capability
`adhoc-container-outputs-v1`). When an ad-hoc sub-process completes, it now
applies its own `zeebe:output` mappings after it propagates its
`outputCollection`, as Camunda does. The previous release drops them, so an AI
Agent's answer mapped out of the container (for example
`=agent.responseText`) never reached the process. A mapping that fails raises
an `IO_MAPPING_ERROR` incident on the container; resolving it re-runs the
completion.

- **While any member runs the previous release**, the leader does not mark
  entries, so every replica completes the container as before, without its
  output mappings.
- **A marked entry** carries cluster version 22. The transport does not
  replicate it to a member without the capability, and the previous release
  refuses it when it reloads its log.
- **Activation is one-way per partition.** As soon as the leader first
  confirms that every member supports `adhoc-container-outputs-v1` (on the
  next entry, or on an idle capability tick, without waiting for an ad-hoc
  completion), the partition journals `AdhocContainerOutputsActivated` and
  records the latch in its state. From then on every completing ad-hoc
  sub-process applies its output mappings, even when a later entry is
  unmarked because a member restarts or is unreachable, or a new leader has
  not yet learnt its peers' capabilities. The latch survives a leader change,
  a restart, log replay and snapshot install.
- **Downgrade stops being possible at activation.** Once a partition is
  activated it writes snapshot format **17**, which the previous release
  refuses (`FormatMismatch`), and its replay rejects the journaled
  `AdhocContainerOutputsActivated` record (`UnknownVariant`), so it fails
  closed instead of dropping the outputs. A member without the capability is
  also refused at join (including `/cluster`). Before activation (any member
  still on the previous release), snapshots stay at format 16 and a downgrade
  remains possible.
- **Replay of existing journals is unchanged**: journals record events, and
  completions committed before the upgrade keep the variables they wrote.

Roll the whole cluster forward. Processes that relied on the previous
behaviour (an ad-hoc sub-process whose output mappings had no effect) now see
those mappings applied once the cluster is fully upgraded.
