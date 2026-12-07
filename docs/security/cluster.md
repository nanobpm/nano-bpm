# Cluster channel security

Part of https://github.com/nanobpm/nano-bpm/issues/2533. For the config file location, precedence and the full schema, see [README.md](README.md).

Nodes in a cluster talk to each other over the `/cluster` WebSocket channel. That channel has two independent protections:

- **The cluster secret.** It is required for any multi-node cluster. A peer presents it in the `x-nano-cluster-secret` header on the upgrade. Without an accepted secret the upgrade gets `401`.
- **Mutual TLS.** It is optional and off by default. The internal listener speaks only TLS and requires a client certificate signed by the cluster CA. This also keeps the secret off the wire in plaintext.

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
- Format: a strict TOML subset. Only the keys `current` (required, non-empty) and `next` (optional, non-empty) are allowed, each at most once. Values are double-quoted strings of visible ASCII (no spaces, control characters or non-ASCII; no `"` or `\`), so they fit in the cluster-secret HTTP header. Blank lines and whole-line `#` comments are allowed; a trailing comment after a value is not.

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

mTLS is off by default. If the `[cluster.mtls]` section is absent, or has `enabled = false`, the cluster channel works as before: plaintext, or TLS from the `NANOBPMN_CLUSTER_TLS_*` environment variables. If the section lists paths while `enabled = false`, the node logs a warning and ignores those paths. It does not turn off TLS that the `NANOBPMN_CLUSTER_TLS_*` variables configure: if they set a CA, the internal listener still requires client certificates.

```toml
[cluster.mtls]
enabled = true
cert = "/etc/nanobpm/tls/node.pem"        # this node's certificate chain (PEM)
key  = "/etc/nanobpm/tls/node.key"        # its private key (PEM)
ca   = "/etc/nanobpm/tls/cluster-ca.pem"  # the cluster CA bundle (PEM)
```

With `enabled = true`, all three paths are required. The node loads the material at startup. A missing file, a key that does not match its certificate, or a missing key stops the node. TLS is never silently dropped to plaintext. Once enabled:

- The internal listener (`NANOBPMN_INTERNAL_ADDR`) terminates TLS and **requires** a client certificate signed by `ca`. A peer with no certificate, or a certificate from another CA, is dropped during the handshake, before any HTTP is read.
- The peer uplink trusts only `ca` and presents `cert` as its client certificate.
- Peers must be listed with `https://` URLs in `NANOBPMN_NODES`. A plaintext peer URL is refused, so the secret is never sent in the clear.
- The cluster secret is still checked inside the TLS tunnel. mTLS adds to the secret; it does not replace it.
- Certificates are loaded once. Restart a node to pick up new certificates.

### Setup

1. Create a private cluster CA, for example with `openssl` or `step`. Use it only for the cluster channel.
2. For each node, issue a leaf certificate:
   - the SAN must match the host name in that node's `NANOBPMN_NODES` URL;
   - the extended key usage must include **both** `serverAuth` and `clientAuth`, because the same certificate serves the listener and the uplink.
3. Copy `node.pem`, `node.key` and `cluster-ca.pem` to the node (`chmod 600` on the key). Add the `[cluster.mtls]` section and set `NANOBPMN_INTERNAL_ADDR`.
4. Point peers at the internal TLS listener. Peers dial the URLs in `NANOBPMN_NODES`, not `NANOBPMN_INTERNAL_ADDR`, so each node's entry must be an `https://` URL that reaches **that node's internal listener directly** (host:port of `NANOBPMN_INTERNAL_ADDR`), not the public gateway listener, which neither terminates cluster TLS nor mounts `/cluster` (ADR 0039). Do not put a TLS-terminating proxy in between: it would break end-to-end mTLS. Clients keep using the gateway listener for every other route; only peer traffic moves.

   **Known limitation:** the console's node health and metrics probes also dial the `NANOBPMN_NODES` URL. The internal listener serves only `/cluster`, so once peers point at it, healthy remote nodes show as unreachable in the console and their metrics are left out. Until separate probe addresses are supported, monitor each node through its own public gateway listener (for example, scrape `/metrics` and check health on each node's gateway address directly).
5. Restart the nodes. Nodes with mTLS and nodes without it cannot talk to each other, so turning mTLS on in a live cluster means a short window where they are split.

Example with openssl, for one node:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout cluster-ca.key -out cluster-ca.pem -days 3650 -subj "/CN=nanobpm cluster CA"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout node.key -out node.csr -subj "/CN=node-0"
openssl x509 -req -in node.csr -CA cluster-ca.pem -CAkey cluster-ca.key -CAcreateserial \
  -out node.pem -days 825 \
  -extfile <(printf "subjectAltName=DNS:node-0.internal\nextendedKeyUsage=serverAuth,clientAuth")
```

Tests: `server/crates/nano-server-net/src/cluster_tls.rs` (`mtls` unit tests) and `server/tests/security_cluster_mtls.rs` (real binary, rcgen certificates).
