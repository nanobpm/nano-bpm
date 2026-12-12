# ADR 0068 — Cluster mTLS by default: a CA derived from the cluster secret

Status: **Accepted**, 2026-12-07.
Relates to: ADR 0039 (the `/cluster` channel), issues https://github.com/nanobpm/nano-bpm/issues/2302
(optional peer TLS), https://github.com/nanobpm/nano-bpm/issues/2575 (this decision),
https://github.com/nanobpm/nano-bpm/issues/2454 (ML-DSA signatures), PR https://github.com/nanobpm/nano-bpm/pull/2567
(`[cluster.mtls]` and the rotatable secret file).

## Context

Peers authenticate on `/cluster` with the shared cluster secret, a bearer value in a header.
Mutual TLS existed (#2302, `[cluster.mtls]` from PR 2567) but was opt-in and needed
hand-made PEM files, so most clusters ran plaintext `ws://`, where anyone who can watch the
link can read and replay the secret.

## Decision

Cluster transport has three modes, chosen by `[cluster.mtls] mode` or `NANOBPMN_CLUSTER_TLS`:

- **`auto`** (the default for a node with peers). Every node derives the **same** ECDSA P-384
  CA key pair from the cluster secret: HKDF-SHA384 with salt `nanobpm/cluster-ca/v1` and info
  `ca-key‖counter`, retried until the output is a valid P-384 scalar. The CA certificate is
  built deterministically from that key. Each node issues itself a 7-day leaf in memory, signed
  by that CA, and serves and dials mutual TLS with it. No file is written. Peers dial TLS
  whatever the scheme of their `NANOBPMN_NODES` URL, so `http://` configs keep working. The
  leaf is re-issued at half its lifetime, or when the secret set changes; only new handshakes
  see the new leaf, so established links are never dropped. Every accepted secret (`current`
  and `next` of the secret file) yields a trusted CA, so a secret rotation does not split the
  cluster. The node re-checks the secret set every 2 s (the secret file's reload poll), so
  removing a secret from the file revokes its CA for new handshakes within a few seconds, with
  no restart; links already established under the removed secret are not torn down.
- **`files`**: an operator-held CA (`cert`, `key`, `ca`), with the `cluster-tls init/issue`
  subcommand to generate P-384 material. Selected automatically when certificate files are set.
- **`off`**: plaintext, with a loud startup warning. For rolling upgrades from releases without
  auto mode, and for networks the operator fully trusts.

A single node with no peers is unchanged (no `/cluster` channel at all).

### Trust model

In auto mode, **possession of the cluster secret is equivalent to CA authority**: whoever holds
the secret can mint a certificate every node accepts. That is the same trust as before, because
the secret already authenticates peers. What changes is that the secret never crosses the wire
in the clear any more, and a passive observer learns nothing. Auto mode verifies cluster
membership (a chain to a derived CA), not host names: node addresses are often IPs or change
over time, and the leaf name carries no authority beyond the secret.

### Why auto is the default, and why `files` exists

Auto mode needs no extra configuration, so every multi-node cluster gets an encrypted,
mutually authenticated channel by default. Operators who want CA authority held separately
from the runtime secret, for example a CA key kept offline or issued by their PKI, use `files`.

### No P-256

Chrome will distrust ECDSA P-256 CA keys from 2027-03-15 and recommends CNSA 1.0 chains. This
feature does not use P-256 anywhere:

- Generated material (auto mode and `cluster-tls`) is P-384 only. There is no P-256 option.
- In files mode a P-256 CA refuses startup with an error naming the key type; a P-256 leaf logs
  a warning (no peer will accept its signatures).
- The cluster channel's verifiers, on both sides, use a restricted signature-algorithm list
  without `ECDSA_NISTP256_SHA256`. Outbound HTTPS to third parties is not affected.

### Placement

> **Superseded by [ADR 0070](0070-dedicated-internal-cluster-listener.md)** (https://github.com/nanobpm/nano-bpm/issues/2674): `/cluster` is now always served on a dedicated internal listener (client port + 1000); the public-port TLS sniffer below was removed.

When `NANOBPMN_INTERNAL_ADDR` is set, `/cluster` is served there with TLS, as before. Without
it, auto mode serves `/cluster` on the public port, but only to connections whose first byte
is a TLS handshake record; plaintext connections reach the public app, which does not mount
`/cluster`. The TLS side requires a cluster client certificate. Files mode still requires the internal listener (#2302).

### Moving to post-quantum signatures

The derivation label is versioned (`v1`). Implemented in #2454: a separate label,
`nanobpm/cluster-ca/mldsa65/v1`, derives a 32-byte seed for FIPS 204 `ML-DSA.KeyGen_internal`
(aws-lc-rs `PqdsaKeyPair::from_seed`), so every node derives the same ML-DSA-65 CA. Rather than
a two-release transition, each node presents a leaf in the configured algorithm
(`NANOBPMN_CLUSTER_TLS_SIG`; the #2454 release defaulted to `ecdsa-p384` so a rolling upgrade from
the ECDSA-only release needed no configuration, and #2745 switched the default to `mldsa65` once
that release had shipped). An
`ecdsa-p384` node trusts the CAs of both algorithms. An `mldsa65` node trusts **only** the ML-DSA
CA, because also trusting the P-384 CA would keep a classical authentication path and cancel the
post-quantum claim; `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true` adds the P-384 CA for a rolling
upgrade only (startup warning while set, and a refused P-384 peer logs an error naming the flag).
A node from the earlier ECDSA-only release trusts only the P-384 CA; `ecdsa-p384`
links with it, and `mldsa65` is safe to roll to only after every node runs the #2454 release (see
`docs/security/cluster.md`). The upgrade boundary of this ADR (plaintext vs TLS) is
unchanged.

Because ML-DSA signing is hedged, each node's self-signed copy of the ML-DSA CA certificate has
a different signature over identical contents; trust anchors are subject plus key, so this does
not matter for verification.

Side-channel hardening (eprint 2026/472). **Decision (2026-12-12, https://github.com/nanobpm/nano-bpm/issues/2746,
replacing the earlier "alert-only (partial)" cap): rotate automatically in auto mode, alert only
in files mode, and rate-limit inbound handshakes.** In TLS 1.3 a node signs `CertificateVerify`
on every inbound `/cluster` handshake before the client authenticates, so anyone who can reach
the port can make it sign as often as they like; the attack recovers ML-DSA keys from about
5,000-35,000 leaky signatures (given a side channel on the signing host). At handshake rates an
alert-only cap is crossed in minutes, long before an operator can react, so the cap protects
only if it is enforced automatically. A healthy cluster performs very few handshakes, so
rotation only ever happens under abnormal load.

- **Auto mode: rotate the leaf in memory at the cap** (`NANOBPMN_CLUSTER_TLS_LEAF_MAX_SIGNATURES`,
  default 1000). The handshake that finds its leaf exhausted issues a fresh leaf (new key pair,
  signed by the derived CA) and swaps it in for **new** handshakes; established links are not
  renegotiated and peers need no coordination because they trust the CA. Nothing is written to
  disk. The swap is atomic: each handshake reserves a distinct signature slot with an atomic
  fetch-add and holds an `Arc` to the leaf it reserved on, and only slots `0..cap` sign
  (`leaf_decision` kernel, Kani harness `cluster_tls_leaf_decision_bounds_signatures`). **Bound:
  a leaf key makes at most `cap` signatures, exactly, whatever the concurrency**; concurrent
  handshakes (and a handshake re-checking under the rotation lock) push only the slot counter
  past the cap; the counter counts reservation attempts, not signatures, and none of those
  excess reservations signs with the exhausted leaf. Leaf swaps are serialised
  with the scheduled rotation. The CA now signs once per `cap` handshakes, which the handshake
  rate limit bounds; it still never signs a handshake. Each rotation is logged at info level
  with the old and new leaf fingerprints and counted in `nanobpm_cluster_tls_leaf_rotations_total`.
- **Files mode: alert only (accepted residual risk).** This node does not hold the operator's
  CA, so it cannot rotate. Past the cap the certificate keeps signing; the node warns once and
  counts each signature in `nanobpm_cluster_tls_leaf_over_cap_signatures_total`. Operator
  guidance: keep `/cluster` on a private network, alert on that counter, and rotate leaves
  externally (`cluster-tls issue`).
- **Inbound handshake rate limit before signing:** refusal of non-peer source addresses, a
  per-source token bucket (`NANOBPMN_CLUSTER_HANDSHAKE_RATE`, default 20/s burst 100) and a
  node-wide ceiling across all sources (`NANOBPMN_CLUSTER_HANDSHAKE_GLOBAL_RATE`, default 50/s
  burst 250), both on the `admit_handshake` kernel. The ceiling is taken only after the
  source's own bucket admits, so one flooding source cannot starve real peers. Refusals are
  counted in `nanobpm_cluster_tls_refused_total{reason}` and warned about at most once per 10 s
  (with the suppressed count). The defaults admit a partition-heal reconnect storm of a
  15-node cluster on the first attempt (`defaults_admit_a_partition_heal_reconnect_storm`).

Also: hedged signing with a guard test, and a structural guarantee that the CA key is never a
handshake key (`cluster_ca::Issuer` exposes no key; startup refuses a leaf whose SPKI is a CA
SPKI). See `docs/security/cluster.md`, "Threat model".

## Consequences

- **Upgrade boundary.** A node on the new default refuses plaintext from an older node. A
  rolling upgrade of a multi-node cluster needs `NANOBPMN_CLUSTER_TLS=off` during the roll
  (older binaries ignore it), then a second roll without it; or an all-at-once upgrade.
- The console's peer health and metrics probes of `http://` peers are upgraded to the same
  mutual TLS in auto mode, so the secret they carry never crosses the wire in the clear. The
  TLS side of the public port therefore serves the public app (behind its auth gate) to
  certificate-holding peers, as well as `/cluster`.
- Code: the decisions are pure kernels in `server/crates/nano-server-net/src/cluster_tls_kernel.rs`
  (mode selection, P-384 scalar validity, expiry class, curve policy, rotation), with Kani
  harnesses; derivation and issuance in `cluster_ca.rs`; wiring in `cluster_tls.rs`.
