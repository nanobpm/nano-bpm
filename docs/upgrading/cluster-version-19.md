# Cluster version 19: ordered configuration distribution (#3606)

The release that ships #3606 bumps the supported cluster version to **19**
(`CLUSTER_VERSION_CONFIG_DISTRIBUTION`, capability
`config-distribution-v1`). Distributed copies of cluster variables and global
task listeners now carry an authoritative revision, and partition 0
acknowledges each finished distribution. Once a revisioned configuration
write has applied, snapshots are written at format **14**, which the
previous release refuses. The previous release would drop the
revision and apply a copy last-writer-wins.

- **While any member runs the previous release**, the transport does not
  replicate a distribution-carrying entry to it.
- **An entry carrying a distribution** (a revisioned copy or an
  acknowledgement) carries cluster version 19. Other entries keep their
  previous stamp.
- **Entries already in the log** keep their previous shape on replay.

After the first such entry commits, a previous-release binary refuses to
start on that log instead of silently losing the ordering. Roll the whole
cluster forward.
