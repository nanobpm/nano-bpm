# Cluster channel security

Part of https://github.com/nanobpm/nano-bpm/issues/2533. For the config file location, precedence and the full schema, see [README.md](README.md).

Nodes in a cluster talk to each other over the `/cluster` WebSocket channel. That channel has two independent protections:

- **The cluster secret.** It is required for any multi-node cluster. A peer presents it in the `x-nano-cluster-secret` header on the upgrade. Without an accepted secret the upgrade gets `401`.
- **Mutual TLS.** It is **on by default** for any node with peers (`auto` mode, https://github.com/nanobpm/nano-bpm/issues/2575): every node derives the same cluster CA from the cluster secret and connects only to peers holding a certificate from it. This also keeps the secret off the wire. Operators who want their own CA use `files` mode. `off` is the explicit plaintext escape hatch. See [ADR 0068](../adr/0068-cluster-mtls-auto-ca.md).

## Ports: the internal cluster listener

Since v0.19.0 (https://github.com/nanobpm/nano-bpm/issues/2674, [ADR 0070](../adr/0070-dedicated-internal-cluster-listener.md)) a multi-node node **never** serves intra-cluster traffic on its client port. `/cluster` is served only on a dedicated **internal cluster listener**, bound on a port derived from the node's own `NANOBPMN_NODES` entry:

```
internal port = the port in the node's NANOBPMN_NODES URL + 1000
```

The port of a URL without one is its scheme default (80 for `http`, 443 for `https`). With `NANOBPMN_NODES=http://10.0.0.1:8080,http://10.0.0.2:8080`, every node serves clients on 8080 and `/cluster` on **9080**, and peers dial `10.0.0.x:9080`. Peers derive the port the same way, so there is nothing to configure — but **open the internal port between the nodes** (firewall, security groups, Kubernetes `NetworkPolicy`, container port mappings). It does not need to be reachable by clients; keep it closed to them. A node whose derived port would exceed 65535 refuses to start.

The listener binds on the client listener's IP (`--listen <ip>` / `NANOBPM_LISTEN`, port from `PORT`). `NANOBPMN_INTERNAL_ADDR` optionally overrides the **bind address** (for example a private interface, `10.0.0.1:9080`); its port must be the derived one, otherwise the node refuses to start, because peers would dial a port nothing listens on. A single node with no peers has no internal listener.

**Binding for multi-host clusters.** The default bind address is `127.0.0.1` (loopback only, issue #2299), so by default both the client port and the internal cluster port are reachable only from the same host. That is enough for nodes that share one host, but a cluster whose nodes run on **different hosts never forms** on the default: peers cannot reach a loopback listener. For a multi-host cluster, bind each node to an address its peers can reach: `--listen <ip>` (or `NANOBPM_LISTEN=<ip>`; `--listen-all` for `0.0.0.0`), typically the node's own private IP from its `NANOBPMN_NODES` entry. To keep the client port on loopback and expose only `/cluster`, leave `--listen` unset and set `NANOBPMN_INTERNAL_ADDR=<private-ip>:<client port + 1000>` instead. A node whose internal listener is bound to loopback while `NANOBPMN_NODES` lists peers on other hosts logs a startup warning naming those peers.

The public port answers `404` to `/cluster` in every mode, plaintext or TLS; there is no first-byte TLS detection on it.

## Cluster secret

### One secret (shorthand)

```sh
NANOBPMN_CLUSTER_SECRET='a-long-random-value'
```

This is the shorthand for a set with a single secret. Changing it needs a restart of every node, and the nodes cannot talk to each other while some have the old value and some have the new one. Use the file to rotate without downtime.

### Secret file (rotatable)

```toml
# nanobpm.toml (passed with --config or NANOBPM_CONFIG)
[cluster.secret]
file = "/etc/nanobpm/cluster-secret.toml"
```

```toml
# /etc/nanobpm/cluster-secret.toml
current = "the-secret-this-node-presents"
# optional:
next    = "a-secret-this-node-also-accepts"
```

- A peer is admitted if it presents **any** listed secret. All of them are compared in constant time.
- When this node dials a peer, it presents `current`.
- The node rereads the file every poll period (2 s by default), so it needs no restart. A change applies to new `/cluster` connections. Links that are already established stay up.
- If a reread finds the file unreadable or malformed, the node **keeps the last good set** and logs an error. The error names the path, never the contents. At startup, a missing or malformed file stops the node.
- If both the file and `NANOBPMN_CLUSTER_SECRET` are set, the file wins and a startup warning names the variable (never its value).
- Format: a TOML document, parsed by a real TOML parser. Only the top-level keys `current` (required, non-empty) and `next` (optional, non-empty) are allowed; any other key or table is refused, and a duplicated key is refused. Values may use any TOML string form (basic, literal or multi-line, with escapes), but the decoded value must be visible ASCII only (`0x21`–`0x7E`: no spaces, control characters or non-ASCII), so it fits in the cluster-secret HTTP header. Comments (whole-line or trailing) and blank lines are allowed.

Protect the file like a private key: `chmod 600`, owned by the service user.

### Rotation runbook

Rotate one node at a time. Every node keeps accepting every other node's `current` at every step, so the cluster keeps talking throughout. (This is checked by `nodes_rotated_one_at_a_time_keep_talking` in `server/crates/nano-server-net/src/secret.rs` and by `server/tests/security_cluster_secret.rs`.)

1. **Stage.** On every node, add the new secret as `next`:
   ```toml
   current = "OLD"
   next    = "NEW"
   ```
   Wait for one poll period after the last node. Every node now accepts both secrets and still presents `OLD`.
2. **Flip.** On each node, one at a time, swap the two:
   ```toml
   current = "NEW"
   next    = "OLD"
   ```
   A flipped node presents `NEW`, which the unflipped nodes accept as `next`. It still accepts `OLD` from the nodes you have not flipped yet.
3. **Retire.** Once every node is flipped, remove the old secret everywhere:
   ```toml
   current = "NEW"
   ```
   `OLD` is now revoked. A peer that still presents it gets `401` on its next connection.

Wait at least one poll period between steps. Do not start step 3 until every node has finished step 2.

**In cluster TLS auto mode, wait longer.** The node rereads the secret file every poll period, but it applies the new CA trust and re-issues its certificate on a separate refresh that runs every 60 seconds. So after step 1 (on the last node) and after each node's step 2, wait at least **70 seconds** (one TLS refresh plus a poll period) before the next step. Otherwise a node can present a `NEW` certificate before another node trusts `NEW`, or `OLD` can be retired while a node still presents an `OLD` certificate, and reconnects are rejected until the refresh runs.

**Replace the file atomically; never edit it in place.** A poll can land while an editor or a `>` redirect is half-way through rewriting the file. A partial file that fails to parse is ignored (the node keeps its last good set), but a partial file that still parses, such as only the `current = "NEW"` line of step 2, is loaded and rejects peers still presenting `OLD`. Write the new contents to a temporary file in the same directory, then rename it over the old one, so a poll sees either the whole old file or the whole new one:

```sh
(umask 077; cat > /etc/nanobpm/cluster-secret.toml.tmp <<'EOF'
current = "NEW"
next    = "OLD"
EOF
)
mv /etc/nanobpm/cluster-secret.toml.tmp /etc/nanobpm/cluster-secret.toml
```

## Mutual TLS (`[cluster.mtls]`)

The cluster transport has three modes. A single node with no peers has no cluster channel and is unaffected.

| Mode | Selected when | What happens |
| --- | --- | --- |
| `auto` | the default for a node with peers | A CA derived from the cluster secret; each node issues itself a short-lived certificate in memory. No files. |
| `files` | `mode = "files"`, `enabled = true`, or the `NANOBPMN_CLUSTER_TLS_CERT/KEY/CA` variables are set | Your own CA and node certificates (for example from `cluster-tls init/issue`). |
| `off` | `mode = "off"` or `NANOBPMN_CLUSTER_TLS=off` | Plaintext `ws://`, protected only by the secret. The node logs a warning at startup. |

The mode comes from `[cluster.mtls] mode`; when the file does not set it, from `NANOBPMN_CLUSTER_TLS=auto|files|off`; when neither is set, from whether certificate files are configured. Contradictions refuse to start rather than guess: `mode = "auto"` together with certificate files, `enabled = true` with another `mode`, an unknown `NANOBPMN_CLUSTER_TLS` value, or a partial file set (a certificate without its key, or a CA without both).

```toml
[cluster.mtls]
mode = "auto"   # auto (default) | files | off
```

In every TLS mode the cluster secret is still checked inside the tunnel: mTLS adds to the secret, it does not replace it. Certificates and keys are **ML-DSA-65** (FIPS 204, post-quantum, the default) or **ECDSA P-384** (for classical peers); never P-256 ([Signature algorithm](#signature-algorithm-ml-dsa-65), [No P-256](#no-p-256)).

### Auto mode (default)

Every node derives the **same** CA key pair from the cluster secret (HKDF-SHA384 into a 32-byte ML-DSA-65 key-generation seed, label `nanobpm/cluster-ca/mldsa65/v1`; for `ecdsa-p384`, a P-384 scalar under label `nanobpm/cluster-ca/v1`), then issues itself a 7-day node certificate signed by that CA, in memory, and serves and dials mutual TLS with it. An `ecdsa-p384` node trusts the CA of both algorithms for every accepted secret. An `mldsa65` node trusts **only** the ML-DSA-65 CA, unless `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true` also adds the P-384 CA for a rolling upgrade ([Rolling to ML-DSA](#rolling-to-ml-dsa)).

- Peers dial TLS **whatever the scheme** of their `NANOBPMN_NODES` URL, so existing `http://` peer lists keep working, now encrypted. A plaintext connection to `/cluster` is refused.
- `/cluster` is served with TLS on the [internal cluster listener](#ports-the-internal-cluster-listener) only. The public port never serves it: a request for `/cluster` there gets `404`.
- Peers are verified by their chain to the derived CA, not by host name, so IP addresses and renamed hosts need nothing extra.
- The node certificate is re-issued at half its lifetime (about every 3.5 days) and whenever the secret set changes. Only new connections use the new certificate; established peer links are not dropped.
- Trust model: whoever holds the cluster secret can mint a certificate every node accepts. That is the same trust as before, since the secret already admits peers; what auto mode adds is that the secret is never sent in the clear and a passive observer learns nothing. If you want CA authority kept apart from the runtime secret, use `files` mode.
- The console's health and metrics probes of peers use the same mutual TLS on the internal listener, which serves `/cluster` and, to authenticated peers, the public routes (under the usual auth gate). The probe's cluster secret therefore never reaches the public port.

#### Secret rotation in auto mode

Every secret the node accepts (`current` and `next` in the [secret file](#secret-file-rotatable)) yields a trusted CA, and the node certificate is signed by the `current` one. Mutual TLS needs trust in both directions, so follow the [rotation runbook](#rotation-runbook) in order: first add `next` on **every** node, then switch `current` node by node, then drop the old secret. Nodes pick up the change within about a minute, without a restart; the runbook gives the [waits auto mode needs](#rotation-runbook) between steps. Switching `current` on one node before every node accepts the new secret splits the cluster until they do.

### Files mode: your own CA

```toml
[cluster.mtls]
mode = "files"                            # or `enabled = true` (PR 2567 spelling)
cert = "/etc/nanobpm/tls/node.pem"        # this node's certificate chain (PEM)
key  = "/etc/nanobpm/tls/node.key"        # its private key (PEM)
ca   = "/etc/nanobpm/tls/cluster-ca.pem"  # the cluster CA bundle (PEM)
```

The same can be set with `NANOBPMN_CLUSTER_TLS_CERT`, `NANOBPMN_CLUSTER_TLS_KEY` and `NANOBPMN_CLUSTER_TLS_CA`. The node loads the material at startup. A missing file, a key that does not match its certificate, an expired node certificate or a P-256 CA stops the node. A node certificate that expires within 30 days logs a warning. TLS is never silently dropped to plaintext. Once enabled:

- The [internal cluster listener](#ports-the-internal-cluster-listener) terminates TLS and **requires** a client certificate signed by `ca`. A peer with no certificate, or a certificate from another CA, is dropped during the handshake, before any HTTP is read.
- The peer uplink trusts only `ca`, checks the peer's host name against its certificate, and presents `cert` as its client certificate.
- Peers must be listed with `https://` URLs in `NANOBPMN_NODES`. A plaintext peer URL is refused, so the secret is never sent in the clear.
- Certificates are loaded once. Restart a node to pick up new certificates.

#### Generating certificates: `cluster-tls`

The server binary has a small CA tool. It makes ML-DSA-65 material by default; `--alg ecdsa-p384` makes ECDSA P-384 instead, for a peer that cannot verify ML-DSA-65 (a release before #2454). It has no P-256 option. Files mode loads either kind of PEM key.

```sh
# once, on a trusted machine (keep ca-key.pem offline):
nanobpm-gateway-rest-server cluster-tls init --out ./cluster-ca
# per node:
nanobpm-gateway-rest-server cluster-tls issue --ca ./cluster-ca --node node-0 \
  --san node-0.internal,10.0.0.1 --days 365 --out ./node-0
```

`init` writes `ca.pem` and `ca-key.pem` (mode 0600) and refuses to overwrite. `issue` writes `<node>.pem` and `<node>-key.pem` (the key mode 0600), with both `serverAuth` and `clientAuth` usages and the given DNS names or IP addresses, then prints the three `NANOBPMN_CLUSTER_TLS_*` lines for the node. Re-run `issue` before a node certificate expires and restart the node.

#### Worker client certificates: `cluster-tls issue-client`

The same CA can issue client certificates for workers and API clients of the public listener, verified by `[server.tls] client-ca` (`NANOBPMN_TLS_CLIENT_CA`, #2627):

```sh
nanobpm-gateway-rest-server cluster-tls issue-client --ca ./cluster-ca --name worker-1 \
  --days 90 --out ./worker-1
```

`issue-client` writes `<name>.pem` and `<name>-key.pem` (the key mode 0600, never overwritten) with the `clientAuth` usage only, so a worker certificate cannot pose as a server or a cluster node's listener. `--san` is optional; `--alg` and `--days` work as for `issue`. It prints the worker's certificate and key paths and the `[server.tls] client-ca` line pointing at the CA's `ca.pem`. Use a separate CA for workers if node certificates and worker certificates should not trust each other: a `client-ca` admits every certificate the CA signed, node certificates included, and `cluster.mtls` likewise admits any `clientAuth` certificate from its CA.

#### Setup

1. Create the CA and one certificate per node (above). The SAN must match the host name in that node's `NANOBPMN_NODES` URL.
2. Copy the node's certificate, key and `ca.pem` to it (`chmod 600` on the key). Add the `[cluster.mtls]` section (or the variables).
3. List each node in `NANOBPMN_NODES` with an `https://` URL of its **public** address. Peers dial the derived internal port on the same host (port + 1000), so the certificate's SAN must match that host name, and the internal port must be open between the nodes. Do not put a TLS-terminating proxy in front of the internal port: it would break end-to-end mTLS. The console's health and metrics probes dial the internal listener too, over the same mTLS.
4. Restart the nodes. Nodes in different modes cannot talk to each other, so changing mode in a live cluster means a short window where they are split.

### Signature algorithm: ML-DSA-65

`NANOBPMN_CLUSTER_TLS_SIG=mldsa65|ecdsa-p384` selects the signature algorithm of auto mode's derived CA and node certificate. The default is `mldsa65` (since https://github.com/nanobpm/nano-bpm/issues/2745; the previous release defaulted to `ecdsa-p384`). **ML-DSA-65** (FIPS 204, NIST category 3) pairs with the `X25519MLKEM768` key exchange, so the peer channel is post-quantum for both confidentiality and authentication. **The authentication claim holds only when every node runs `mldsa65` and `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY` is unset (or `false`) on every node**: with `ecdsa-p384`, or with the flag set, a node trusts the classical P-384 CA, so an attacker who can break P-384 could forge a trusted peer. An unknown value refuses to start. Every link logs the peer's signature scheme and the key-exchange group when it is established, and `/metrics` exposes `nanobpm_cluster_tls_links_total{direction,peer_signature,key_exchange}` plus the hardening counters below.

#### Rolling to ML-DSA

An `mldsa65` node refuses a peer whose certificate is signed by the P-384 CA, and logs an error that names `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY`. `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true|false` (default `false`; any other value refuses to start) lets an `mldsa65` node also trust the P-384 CA during a roll. While it is `true` the node logs a startup warning that cluster authentication is not post-quantum. It has no effect on an `ecdsa-p384` node.

To move a cluster from P-384 to ML-DSA (including from a release with ECDSA-only auto mode, which trusts only the P-384 CA and cannot verify ML-DSA):

1. If any node runs a release with ECDSA-only auto mode, first upgrade every node to this release with `NANOBPMN_CLUSTER_TLS_SIG=ecdsa-p384`.
2. Roll each node to `mldsa65` (the default: unset `NANOBPMN_CLUSTER_TLS_SIG`, or set it to `mldsa65`) **with** `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true`. The P-384 nodes trust both CAs and the ML-DSA nodes trust the P-384 CA, so every pair still links.
3. Once every node runs `mldsa65`, roll each node again to remove `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY`. Only then is cluster authentication post-quantum.

**Mixed-version clusters.** A node of this release with `NANOBPMN_CLUSTER_TLS_SIG=ecdsa-p384` and a node of the ECDSA-only release form a cluster in both directions: the P-384 CA derivation (`nanobpm/cluster-ca/v1`) is unchanged (pinned by the `derivation_known_answer` test in `cluster_ca.rs`), and `ecdsa_p384_node_links_with_the_ecdsa_only_release_both_ways` (`server/crates/nano-server-net/tests/pq_tls.rs`) links such a node with a peer built to that release's contract (trusts only the P-384 CA, verifies only ECDSA P-384). A node of the release before this one (default `ecdsa-p384`) trusts the ML-DSA-65 CA, so it verifies a default (`mldsa65`) node of this release; the `mldsa65` node accepts its P-384 leaf only with `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true` (pinned against the real previous binary by `server/tests/cluster_tls_interop_e2e.rs`). Without the flag a default node does **not** link with a P-384 node; follow the steps above.

The public client API listener is **out of scope** and stays classical: browsers and SDK TLS stacks cannot verify ML-DSA certificates yet.

### Threat model: run `/cluster` on a private network

In TLS 1.3 the server signs a `CertificateVerify` on **every** handshake, before it authenticates the client. Anyone who can reach `/cluster` can therefore make a node sign on demand. Signatures seen only on the network leak nothing, but an attacker who also has a side channel or can inject faults on the signing host (shared or co-located hardware: a noisy neighbour VM, a shared CPU cache) can combine the two: Schubert et al. ([eprint 2026/472](https://eprint.iacr.org/2026/472)) recover ML-DSA subkeys from as few as 5,000-35,000 leaky signatures.

**On shared or co-located hardware, put `/cluster` on a private network** (`NANOBPMN_INTERNAL_ADDR` on a private interface, or a firewall that admits only peers). Nano also limits what an attacker can get out of a reachable node:

| Mitigation | Default | Setting |
| --- | --- | --- |
| **Handshakes never make the CA sign a handshake.** The derived CA key signs only node certificates: at startup, at the scheduled rotation (half its 7-day lifetime, or when the secret set changes), and once per signature cap (below). An unauthenticated peer can make the leaf key sign, and at most one CA signature per `cap` handshakes, which the rate limits bound. Guarded by `unauthenticated_handshakes_make_the_ca_sign_once_per_cap` (`server/crates/nano-server-net/tests/pq_tls.rs`). | always | — |
| **Signature cap per leaf key.** **Auto mode rotates**: the handshake that finds its leaf at the cap issues a fresh leaf in memory (new key pair, signed by the derived CA) for new handshakes; established links stay up and peers accept the new leaf without coordination. A leaf key makes at most `cap` signatures, exactly, however many handshakes run concurrently. Each rotation is logged (old and new leaf fingerprints) and counted in `nanobpm_cluster_tls_leaf_rotations_total`; a rising counter means someone other than peers is reaching `/cluster`. **Files mode alerts only**: the node does not hold your CA, so past the cap it keeps signing, warns once and counts the excess in `nanobpm_cluster_tls_leaf_over_cap_signatures_total` (an accepted residual risk, ADR 0068). In files mode keep `/cluster` on a private network, alert on that counter, and reissue the leaf (`cluster-tls issue`) when it rises. | 1000 | `NANOBPMN_CLUSTER_TLS_LEAF_MAX_SIGNATURES` |
| **Non-peer refusal.** When peers are configured, a TCP connection from an address that is not a resolved peer address is closed **before** the TLS handshake, so it never makes the node sign. Add addresses peers dial *from* (NAT, a second interface) with `NANOBPMN_CLUSTER_ALLOWED_SOURCES=ip,ip`; `NANOBPMN_CLUSTER_PEER_FILTER=off` disables the filter (for example behind a load balancer). | on | `NANOBPMN_CLUSTER_PEER_FILTER`, `NANOBPMN_CLUSTER_ALLOWED_SOURCES` |
| **Handshake rate limit per source IP.** A token bucket per source address bounds unauthenticated signing; excess connections are closed before the handshake. Up to 4096 source addresses are tracked; when the table is full, only buckets that have refilled to the burst are evicted (an exhausted bucket is never evicted), and any further new address shares one overflow bucket, so cycling through many addresses cannot earn fresh bursts. | 20/s, burst 100; overflow bucket 20/s, burst 100 (fixed) | `NANOBPMN_CLUSTER_HANDSHAKE_RATE=<rate>/<burst>` |
| **Node-wide handshake ceiling.** One more token bucket shared by every source, taken after the source's own bucket admits (so one flooding source cannot use up the ceiling and lock real peers out). It bounds a distributed flood. The defaults admit a whole-cluster reconnect after a partition heals on the first attempt. | 50/s, burst 250 | `NANOBPMN_CLUSTER_HANDSHAKE_GLOBAL_RATE=<rate>/<burst>` |
| **Hedged signing.** ML-DSA signs in aws-lc-rs's default hedged (randomized) mode, never deterministic, which is more exposed to fault attacks. A guard test asserts two signatures over one message differ. | always | — |
| **The CA key never signs handshakes.** The derived CA key signs only node certificates; the type holding it exposes no key to rustls, and startup refuses a leaf whose key is a CA key. | always | — |

Refusals are counted in `nanobpm_cluster_tls_refused_total{reason="non_peer"|"rate_limited"|"global_rate_limited"}`; rate-limit refusals log a warning at most once per 10 seconds, with the number suppressed since the last one. One consequence of hedged signing: each node's copy of the derived ML-DSA CA certificate has the same subject and key but a different signature, so do not compare CA certificate bytes across nodes; compare the key.

### No P-256

Chrome will distrust ECDSA P-256 CA keys from 2027-03-15 and recommends CNSA 1.0 chains. The cluster channel does not use P-256:

- Auto mode and `cluster-tls` generate ML-DSA-65 or P-384 only.
- Files mode **refuses to start** when the CA key is P-256, with an error naming the key type. A P-256 node certificate logs a startup warning; no peer accepts its signatures, so replace it.
- The cluster channel's certificate verifiers (listener and uplink) do not accept `ECDSA_NISTP256_SHA256` signatures. Outbound HTTPS to other services is not affected.

To replace a P-256 CA: create a new one with `cluster-tls init`, issue new node certificates, and restart all nodes together.

### Off

`mode = "off"` (or `NANOBPMN_CLUSTER_TLS=off`) keeps the plaintext transport, with a warning at startup. The secret travels in the clear on `ws://` and can be replayed by anyone who can watch the link. Use it only on a network you fully trust.

### Upgrading to auto mode

Auto mode is a **breaking default for multi-node clusters**: a node on the new release refuses plaintext from a node on an older release. **Upgrade all nodes at once** (stop all, upgrade, start all). A rolling upgrade is not possible across v0.19.0 in any mode: that release also moved `/cluster` to the dedicated internal port (https://github.com/nanobpm/nano-bpm/issues/2674, [ADR 0070](../adr/0070-dedicated-internal-cluster-listener.md)), so older and newer nodes dial different ports.

### Rolling mTLS rollout (enabled but not enforced)

To move a running cluster from `off` (or from a release that runs it without cluster TLS) to mutual TLS **without stopping every node**, use the enabled-but-not-enforced stage, `NANOBPMN_CLUSTER_TLS_ENFORCE=false` (https://github.com/nanobpm/nano-bpm/issues/3045). It applies to auto mode only: with `off` or `files` the node refuses to start; a single node with no peers ignores it. Values are `true` (default) or `false`; anything else refuses to start.

A node with the flag runs auto mode and:

- serves peers that present the cluster CA over mutual TLS, **and** peers that dial in plaintext on the internal listener. Plaintext peers still pass the [non-peer and handshake-rate admission](#threat-model-run-cluster-on-a-private-network) and the cluster secret check;
- dials each peer over TLS first and, when that link fails (the peer does not speak TLS yet), falls back to a plaintext link, with a warning naming the peer;
- logs `CLUSTER TLS IS NOT ENFORCED` at startup.

While any node runs with the flag, the cluster secret can travel in the clear and an active attacker can force a plaintext link: it is a rollout stage, not a configuration. Roll in this order, one node at a time, checking the cluster after each restart:

1. Restart (or upgrade) each node with auto mode and `NANOBPMN_CLUSTER_TLS_ENFORCE=false` (remove `NANOBPMN_CLUSTER_TLS=off`). Nodes still without TLS keep linking in plaintext; pairs of upgraded nodes link over mutual TLS.
2. Once every node runs with the flag, restart each node again **without** it. Enforcing nodes refuse plaintext, but every peer already dials TLS first, so no link is lost.

Pinned against the previous release by `old_release_without_mtls_rolls_to_enforced_mtls_with_head` in `server/tests/cluster_tls_interop_e2e.rs` (old node `off`, new node not enforced, then the old node upgraded, then enforcement switched on node by node).

Clusters already on files mode, and single nodes, need nothing. A files-mode cluster with a P-256 CA must replace it first ([No P-256](#no-p-256)).

Tests: `server/crates/nano-server-net/src/cluster_tls_kernel.rs` (mode, curve, expiry and rotation kernels, Kani harnesses), `cluster_ca.rs` (derivation and issuance), `cluster_tls.rs` (`mtls` unit tests: auto-mode handshakes, rotation, P-256 refusal), and `server/tests/security_cluster_mtls.rs` (real binary).
