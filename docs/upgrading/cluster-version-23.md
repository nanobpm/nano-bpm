# Cluster version 23: capability gates stay on when a member is down (#4237)

The release that ships #4237 bumps the supported cluster version to **23**
(`CLUSTER_VERSION_CAPABILITY_ACTIVATION`, capability
`capability-activation-latch-v1`). Before it, the leader decided entry by
entry whether every member supports a feature, and counted a member that was
down or had not yet reconnected as unsupported. In a fully upgraded cluster,
one restarting member therefore switched these features back to the previous
release's behaviour until it returned:

| Capability | Behaviour that switched back |
|---|---|
| `terminal-deadlines-v1` | terminal job deadlines were stripped |
| `cancel-suspended-instance-v1` | cancelling a suspended instance was refused |
| `stored-value-bounds-v1` / `-v2` | input and DMN bounds reverted |
| `adhoc-tool-boundaries-v1` | ad-hoc tool boundary routing reverted |
| `adhoc-script-tools-v1` | script-task tools were refused |
| `deployment-reused-definition-v1` | reused-definition records were dropped |
| `config-distribution-v1` | configuration writes lost their revisions |
| `usage-metrics-v1` | assignments lost their `assigned_at` |
| `caller-attribution-v1` | caller attribution was stripped |
| `resource-deletion-drain-v1` (sequence-flow ids) | sequence-flow ids were stripped |

The audit behind this list is
[capability-gate-fallback-audit.md](../design/capability-gate-fallback-audit.md).

- **While any member runs the previous release** (it does not advertise
  `capability-activation-latch-v1`), nothing is latched: every gate keeps
  deciding entry by entry as before, and snapshots stay at format 17, so a
  downgrade remains possible.
- **Activation is one-way per partition.** Once every member advertises the
  latch capability and a feature, the leader names the feature in an entry's
  `activate_capabilities` (on the next entry, or on an idle capability tick).
  Every replica journals `CapabilitiesActivated` when it applies that entry
  and records the feature in its state. From then on the gate stays open for
  that partition whoever leads and whichever member is down: the leader reads
  the latch from its applied state, never from peer reachability. The latch
  survives a member restart, a member being down, a leader change (including
  a leader that has never seen the down member), log replay and snapshot
  install.
- **An activating entry** carries cluster version 23. The transport does not
  replicate it to a member that lacks the latch capability or any feature it
  names, and the previous release refuses it when it reloads its log. A
  feature name this build does not know fails the decode closed.
- **Downgrade stops being possible at activation.** An activated partition
  writes snapshot format **18**, which the previous release refuses, and its
  replay rejects the `CapabilitiesActivated` record (`UnknownVariant`). A
  member without the latch capability or an activated feature is refused at
  join (including `/cluster`).
- **The dedicated latches are unchanged.** `adhoc-container-outputs-v1`
  ([cluster version 22](cluster-version-22.md)) and the other latches keep
  their own records.

Roll the whole cluster forward.
