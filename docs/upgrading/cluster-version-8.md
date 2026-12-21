# Cluster version 8: ad-hoc tool boundaries (#632)

The release that ships #632 bumps the supported cluster version to **8**
(`CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES`, capability
`adhoc-tool-boundaries-v1`). It changes how an **interrupting boundary on an
ad-hoc tool** behaves: the interrupted tool leaves the ad-hoc container's
active set and the agent is re-driven (the container can complete). Leaf
tools (service, user, call activity) also arm their own boundaries, and a
tool's boundaries disarm when it completes. The previous release kept the
interrupted tool in the active set, so the container could hang.

This affects already-deployed models, so the new routing is gated per
replicated entry:

- **While any member runs the previous release**, the leader does not mark
  entries, and every replica (old and new) applies the previous routing
  exactly. Mixed-version replicas do not diverge.
- **Once every member advertises `adhoc-tool-boundaries-v1`**, the leader
  marks each new entry, and every replica applies the new routing to it. A
  marked entry carries cluster version 8.
- **Entries already in the log** (written before the upgrade) keep the
  previous routing on replay, so recovery reproduces history.

After the first marked entry commits, a previous-release binary refuses to
start on that log (see [Downgrades are not supported](../upgrading.md#downgrades-are-not-supported)). Roll the whole
cluster forward. A single-node deployment upgrades in one step: its only
member supports the capability once it runs the new binary.
