# Capability gates in a fully upgraded cluster with one member down

Audit for https://github.com/nanobpm/nano-bpm/issues/4237.

`cluster_capability_gate` (`server/crates/nano-server-raft/src/raft/batcher.rs`)
is `all_members_support && transport.cluster_supports`. `cluster_supports`
opens a link to every non-observer node and counts an unreachable node as
unsupported, so **one member that is down closes every
`cluster_capability_gate`**. The gates that use only `all_members_support` /
`checked_members_support` read the cached peer advertisement.

| Feature (batcher) | Durable one-way latch? | Effect when the gate falsely closes |
|---|---|---|
| TERMINAL_DEADLINES (strip) | no | different data: terminal job record loses its deadline |
| CANCEL_SUSPENDED_INSTANCE (strip) | no | refused request: cancelling a suspended root is rejected |
| MESSAGE_CORRELATION_ACK | yes (`remote_buffered_delivery_latched`) | none after the latch |
| EVENT_GATEWAY_RUNTIME | yes | none after the latch |
| BOUNDARY_CANCELING_LISTENERS | yes | none after the latch |
| SUBSCRIPTION_PROCESS_ID_ENVELOPE | yes | none after the latch |
| MESSAGE_CORRELATION_ACK_V2 | yes | none after the latch |
| START_DISPATCH_ACK | yes | none after the latch |
| STORED_VALUE_BOUNDS | no | requests judged by the previous release's limits |
| STORED_VALUE_BOUNDS_V2 | no | DMN evaluated with the v1 budget |
| FANOUT_BOUNDS | no | none visible (unbounded fan-out; resource risk only) |
| FANOUT_BYTE_BOUNDS | with SIGNAL_OUTPUT_STAGING (once staged) | none visible (count-capped chunks only). Before it followed that latch, a close between two staged chunks delivered the recipient whole and orphaned its staging, halting the instance |
| SIGNAL_OUTPUT_STAGING | partial (once staged) | none visible (output delivered whole) |
| ADHOC_TOOL_BOUNDARIES | no | different data: previous tool routing |
| ADHOC_SCRIPT_TOOLS | no (only a "required" marker) | refused deploy of script tools; tool result routed the old way |
| DEPLOYMENT_REUSED_DEFINITION | no | different data: `DeploymentCreated` without the reused key |
| ADHOC_CONTAINER_OUTPUTS | yes (#4226) | none after the latch |
| CONFIG_DISTRIBUTION | no | different data: revision 0, last-writer-wins copies |
| FANOUT_TEARDOWN_CONTINUATIONS | no | none visible (inline teardown) |
| SCOPE_TEARDOWN_STAGES | partial | none visible |
| USAGE_METRICS | no | lost data: `assigned_at` = 0 |
| CALLER_ATTRIBUTION (strip) | no | lost data: no `CallerAttributed` |
| SEQUENCE_FLOW_IDS (strip) | no | permanently lost data: definition stored without flow ids |
| START_ADMISSION_SHED | no | under disk pressure, starts are not shed |
| REPLICA_DIGEST / _CUTOVER | cutover latch re-arms | none visible (divergence check paused) |

## Status

Resolved by https://github.com/nanobpm/nano-bpm/pull/4256 (cluster version
23, [upgrade note](../upgrading/cluster-version-23.md)):

- **The 11 user-visible, unlatched gates** (TERMINAL_DEADLINES,
  CANCEL_SUSPENDED_INSTANCE, STORED_VALUE_BOUNDS, STORED_VALUE_BOUNDS_V2,
  ADHOC_TOOL_BOUNDARIES, ADHOC_SCRIPT_TOOLS, DEPLOYMENT_REUSED_DEFINITION,
  CONFIG_DISTRIBUTION, USAGE_METRICS, CALLER_ATTRIBUTION, SEQUENCE_FLOW_IDS)
  are activated through one generic one-way latch
  (`capability-activation-latch-v1`, `LATCHABLE_FEATURES` in
  `server/crates/nano-server-raft/src/raft/capability_activation.rs`). The
  leader names a feature in an entry's `activate_capabilities` once every
  member advertises it and the latch capability; every replica journals
  `CapabilitiesActivated`. After that the batcher treats the gate as open
  from applied state, so the strips (terminal deadlines, cancel-suspended,
  caller attribution, sequence-flow ids) stop as well. Tests:
  `every_latchable_gate_survives_a_voter_down_and_a_leader_change` and
  `a_mixed_version_group_never_latches_a_capability`.
- **Latch-only capabilities.** `scope-teardown-stage-cleanup-v1`
  (https://github.com/nanobpm/nano-bpm/issues/4055) and
  `adhoc-completion-wait-v1`
  (https://github.com/nanobpm/nano-bpm/issues/4779) have no per-entry gate:
  the engine keeps the previous release's behaviour until the partition
  activates them through the same latch, so they never fall back once
  activated. A non-replicated journal has no peer to agree with and always
  runs them, without the latch. `adhoc-terminated-tool-release-v1`
  (https://github.com/nanobpm/nano-bpm/issues/4761: a modification releases
  the ad-hoc tools it terminates and registers those it activates),
  `event-subprocess-enclosing-compensation-v1`
  (https://github.com/nanobpm/nano-bpm/issues/4798: a compensation throw in an
  event sub-process also compensates the enclosing scope) and
  `listener-job-error-rejection-v1`
  (https://github.com/nanobpm/nano-bpm/issues/4839: a listener job cannot throw
  a BPMN error) work the same way, as does `adhoc-cancelled-end-listeners-v1`
  (https://github.com/nanobpm/nano-bpm/issues/4853: an ad-hoc sub-process that
  cancels its remaining instances runs its `end` listeners) and
  `element-lifecycle-instants-v1`
  (https://github.com/nanobpm/nano-bpm/issues/4906: element lifecycle records
  carry the instant they happened, and scope-teardown chunks are sized with the
  records as journaled rather than as planned).
- **The dedicated latches** (MESSAGE_CORRELATION_ACK, EVENT_GATEWAY_RUNTIME,
  BOUNDARY_CANCELING_LISTENERS, SUBSCRIPTION_PROCESS_ID_ENVELOPE,
  MESSAGE_CORRELATION_ACK_V2, START_DISPATCH_ACK, ADHOC_CONTAINER_OUTPUTS)
  are unchanged.
- **The gates whose fallback is harmless** (FANOUT_BOUNDS,
  FANOUT_BYTE_BOUNDS, SIGNAL_OUTPUT_STAGING, FANOUT_TEARDOWN_CONTINUATIONS,
  SCOPE_TEARDOWN_STAGES, START_ADMISSION_SHED, REPLICA_DIGEST / _CUTOVER)
  stay per entry, each with a comment at the gate saying why.
