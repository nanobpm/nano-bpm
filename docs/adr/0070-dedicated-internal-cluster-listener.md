# ADR 0070 — A multi-node cluster always uses a dedicated internal cluster listener

Status: **Accepted**, 2026-12-08.
Supersedes: the shared-port placement of ADR 0039 (decision 4, "`/cluster` merged into the
main app when `NANOBPMN_INTERNAL_ADDR` is unset") and the "Placement" section of ADR 0068
(TLS first-byte sniffing on the public port).
Relates to: https://github.com/nanobpm/nano-bpm/issues/2674 (this decision),
https://github.com/nanobpm/nano-bpm/issues/2575, https://github.com/nanobpm/nano-bpm/issues/2302,
https://github.com/nanobpm/nano-bpm/pull/2632.

## Context

Without `NANOBPMN_INTERNAL_ADDR`, a multi-node gateway served `/cluster` (Raft, replication,
membership) on its **public client port**: in plaintext mode protected only by the shared
secret, and in auto-mTLS mode behind a first-byte TLS sniffer
(`cluster_tls::split_public_listener`). That was the silent default, and it meant:

1. The control plane could not be firewalled apart from client traffic (Zeebe separates the
   ports for this reason).
2. In plaintext mode the cluster secret crossed the client port unencrypted.
3. Unauthenticated public clients reached the cluster CA's TLS handshake code, and shared one
   handshake-slot budget with peers: a flood of half-open public handshakes could starve peer
   handshakes, turning a client-side DoS into a loss of consensus.
4. It blocked native public TLS on the client port (PR 2632's "sniffed cluster port" case).

## Decision

- A multi-node node **always** serves `/cluster` on a dedicated internal listener. There is no
  public placement: `ClusterMount` has only `None` (single node) and `Internal { port }`.
- The internal port is **derived**, not configured: the port of the node's own
  `NANOBPMN_NODES` entry (its scheme default when the URL has none) **+ 1000**
  (`CLUSTER_PORT_OFFSET`). Peers derive each other's internal address the same way from
  `NANOBPMN_NODES`, so the topology stays the single source of truth and nothing new needs
  configuring. An offset (not one fixed port) lets several nodes share a host.
- The listener binds the public listener's IP. `NANOBPMN_INTERNAL_ADDR` remains as an
  override of the **bind address** only; its port must equal the derived port, else the node
  refuses to start (peers would dial a port nothing serves).
- If no internal listener can be planned (derived port overflows) or bound, the node fails
  closed at startup with an actionable message. There is no fallback to the public port.
- The TLS sniffer (`split_public_listener`, `SniffedPlainListener`) is deleted.
- The decision is the pure kernel `nano_server_net::cluster_channel_kernel::plan_cluster_channel`,
  with an exhaustive unit test and the Kani harness `cluster_channel_never_public`.

## Consequences

- **BREAKING (v0.19.0).** Operators must open the internal port (client port + 1000) between
  nodes — firewalls, security groups, `NetworkPolicy`, container port mappings — before
  upgrading. It should stay closed to clients.
- The public port answers `404` to `/cluster` in every mode.
- Files-mode TLS no longer requires `NANOBPMN_INTERNAL_ADDR`, and the console's peer health
  probes reach the internal listener over mTLS (no more "unreachable" limitation).
- The c8ctl nano plugin must open/pass the internal port for multi-node clusters (tracked in
  https://github.com/jwulf/c8ctl-plugin-nano).
