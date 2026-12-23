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
| FANOUT_BYTE_BOUNDS | no | none visible (count-capped chunks only) |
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

Status: inventory only. The user-visible, unlatched gates (11) still need a
one-way activation; see the PR for the open design decision.
