# Cluster version 21: staged signal recipient output (#4052)

The release that ships #4052 bumps the supported cluster version to **21**
(`CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING`, capability
`signal-output-staging-v1`) and the snapshot format to **16**. A signal
broadcast whose recipient's output-mapping writes alone exceed the fan-out
byte budget stages them across commands (`SignalOutputStaged`,
`SignalOutputCommitted`, `SignalOutputStagingCleared`, #3611). The previous
release cannot decode those records.

- **While any member runs the previous release**, the leader does not mark
  entries, so every replica delivers the recipient whole, as before.
- **A marked entry** carries cluster version 21, and the transport does not
  replicate it to a member without the capability.
- **Once a partition has staged a recipient output** it writes snapshots at
  format 16 (which the previous release refuses), keeps staging, and requires
  the capability of every peer.

Roll the whole cluster forward.
