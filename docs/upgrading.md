# Upgrading Nano BPM

## Downgrades are not supported

Upgrades are one-way. A cluster upgrade can include a one-way protocol
transition (a *cluster-version transition*, such as the durable
start-dispatch acknowledgement, `start-dispatch-ack-v1`). Each member
advertises it, and the cluster commits it through its replicated log once
every member supports it. After that commit, going back to an older binary
is a downgrade, and Nano BPM does not support downgrades.

- **Before the transition commits** (some members still run the old release),
  you can roll back to the previous release as usual.
- **After it commits**, do not roll back. A binary that finds a committed
  cluster version newer than it supports, in its Raft log or in a snapshot,
  refuses to start with an error that says so. It does not run on and ignore
  state it does not understand. Start a binary at least as new as the one
  that committed the transition, or restore a backup taken before the
  upgrade.

## `activateJobs` no longer returns `jobs[].leaseToken` (#3230)

The deprecated pre-8.10 alias `leaseToken` on each activated job (#1283) has
been removed. Activated jobs carry the lease token only as `jobLeaseToken`, as
in Camunda 8.10. Upgrade workers (including `c8ctl-plugin-nano`) to a release
that reads `jobLeaseToken` before upgrading the gateway. The legacy `leaseToken`
request field on job commands is still accepted.

## Cluster version 20: process id on canonical message subscriptions (#3927)

The release that ships #3927 bumps the supported cluster version to **20**
(`CLUSTER_VERSION_SUBSCRIPTION_PROCESS_ID`, capability
`subscription-process-id-v2`; binaries from #3595 advertise only
`subscription-process-id-v1` and support at most version 19). A message subscription whose canonical copy
lives on another partition records the subscribing process id, so a
synchronous correlation is authorized against a process-scoped grant.

- **While any member lacks the capability**, the leader keeps the process id
  off every routed subscription opening, so all replicas journal the same
  bytes.
- **Once every member advertises it**, the leader marks its entries and they
  carry cluster version 20. A marked entry never ships to a peer without
  `subscription-process-id-v2`. Process-id-bearing opens that earlier binaries
  journaled below version 20 still reload.
- **Once a partition has recorded a process id** (live, from a retained log or
  from a snapshot alone), the node keeps requiring the capability from every
  peer (`subscription-process-id-v1`), even after the subscription closes.

After the first such entry commits, a previous-release binary refuses to
start on that log instead of dropping the id. Roll the whole cluster forward.

## Cluster version 19: ordered configuration distribution (#3606)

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

## Cluster version 18: canceling listeners before an interrupting timer boundary (#3464)

The release that ships #3464 bumps the supported cluster version to **18**
(`CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS`, capability
`boundary-canceling-listeners-v1`) and the snapshot format to **13**. When an
interrupting timer boundary fires on an element holding resting user tasks
with `canceling` task listeners, those listeners now run first; the boundary
takes its flow once the last one completes. The previous release interrupts
synchronously.

- **While any member runs the previous release**, the leader does not mark
  entries, and every replica interrupts synchronously.
- **Once every member advertises `boundary-canceling-listeners-v1`**, the
  leader marks each new entry. A marked entry carries cluster version 18. The
  first deferred boundary records a one-way partition latch, after which
  snapshots are written at format 13.

After the first marked entry commits, or a format-13 snapshot is written, a
previous-release binary refuses to start on that data. Roll the whole cluster
forward.

## Cluster version 17: authorization enforcement policy stamp (#3455, #3597)

The release that ships #3455 supports cluster version **17**
(`CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2`) and snapshot format **12**.
The capability `authz-enforcement-policy-v3` covers only reading that stamp
and snapshot format. Fenced commands and state (the downgrade fence below,
and the stamp-17 entries and format-12 snapshots written after it) require
`authz-enforcement-policy-fence-v1`, which implies `-v3`. Releases v0.21
through v0.24.0 decode the replicated authorization enforcement policy but do
not check commands against it, so a node downgraded to one of them would apply
commands its peers refuse. v0.24.1 enforces the policy. The policy rolls in two
steps (#3597):

- **Rolling transition (v0.24.1 compatible).** This release advertises both
  `authz-enforcement-policy-v2` (enforces the policy per command, as v0.24.1
  does), `-v3` and `authz-enforcement-policy-fence-v1`. Until the downgrade
  fence below is applied, a policy-bearing entry
  keeps the stamp v0.24.1 reads, snapshots keep the format v0.24.1 reads
  (8, or 9 with identity revisions), and the policy command and the peer
  requirement need only `-v2`. So a cluster that already enforces the policy
  on v0.24.1 rolls one node at a time without losing quorum, and v0.24.1
  members keep rejecting unauthorized writes throughout. v0.21 through
  v0.24.0 advertise only `-v1`, so they still block the policy and cannot join
  a cluster that enforces it.
- **Downgrade fence (one way).** Once the policy is in force and every voter
  advertises `authz-enforcement-policy-fence-v1` (a #3455 release advertises
  `-v3` but cannot decode the fence, so it does not count), the leader commits
  `Command::FenceEnforcementPolicy`. Every partition records the sticky
  `EnforcementPolicyFenced` event. From then on, policy-bearing entries are
  stamped 17 (decided from the applied fence, so every leader stamps alike),
  snapshots are written at format 12, and every member must advertise the
  fence capability. A single node records the fence inline with the first
  policy write, or on start-up when the policy is already in force (#3569).
- **The fence survives compaction.** v0.24.1 and earlier refuse format 12.
  Their fallback, the replay migrator, then meets the `EnforcementPolicyFenced`
  record in the journal (hot tail or cold archive), a variant they do not
  know, and fails closed. They never silently reload the policy-bearing log as
  a policy they do not honour (`a_previous_release_refuses_to_restart_after_compaction`).
  Before the fence, a downgrade to v0.24.1 stays possible, which is safe
  because v0.24.1 enforces the policy.

## Cluster version 16: synchronous message correlation authorization (#3454)

The release that ships #3454 bumps the supported cluster version to **16**
(`CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ`, capability
`message-correlation-authz-v1`). `POST /messages/correlation` is authorized
against the process it matches, not as a publication. The leader replicates
such a correlation only once every member advertises the capability, and the
entry carries cluster version 16. After the first one commits, a
previous-release binary refuses to start on that log instead of replaying it
under the publication permission. Roll the whole cluster forward.

## Cluster version 13: reused definition on identical redeployment (#3080)

The release that ships #3080 bumps the supported cluster version to **13**
(`CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION`, capability
`deployment-reused-definition-v1`). When every process a deployment submits
is identical to its latest version, no new version is created; the
`DeploymentCreated` record now names the first reused definition, so the
deployment's audit-log entry answers `processDefinitionKey` filters. The
previous release journals the record without it.

- **While any member runs the previous release**, the leader does not mark
  entries, and every replica journals the previous release's record.
- **Once every member advertises `deployment-reused-definition-v1`**, the
  leader marks each new entry. A marked entry carries cluster version 13, and
  every replica names the reused definition.
- **Entries already in the log** keep the previous record on replay.

After the first marked entry commits, a previous-release binary refuses to
start on that log. Roll the whole cluster forward.

## Cluster version 12: ad-hoc script tools (#2906)

The release that ships #2906 bumps the supported cluster version to **12**
(`CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`, capability `adhoc-script-tools-v1`) and
the snapshot format to **10**. It adds two things:

- An **inline-FEEL script task** can be an ad-hoc tool. Its script runs
  inside the engine, without a job. The previous release cannot read such a
  process definition.
- A job result of an **ad-hoc tool** (an AI Agent tool call) lands in the
  tool's own scope, so the container's `outputElement` reads it. The
  previous release wrote it to the container's scope.

Both are gated per replicated entry:

- **While any member runs the previous release**, the leader does not mark
  entries. Every replica routes a tool's job result the previous way, and a
  deployment that contains a script-task tool is rejected (`INVALID_ARGUMENT`)
  before it reaches the log. Redeploy it after the roll completes.
- **Once every member advertises `adhoc-script-tools-v1`**, the leader marks
  each new entry. A marked entry carries cluster version 12, and every replica
  applies the new routing to it.
- **Entries already in the log** keep the previous routing on replay.

Once a partition has deployed a script-task tool, its snapshots are written
at format 10 and are sent only to peers that advertise the capability. After
the first marked entry commits, a previous-release binary refuses to start on
that log. Roll the whole cluster forward.

### Read database: ad-hoc containers are retyped on open

This release reports an ad-hoc sub-process container as `AD_HOC_SUB_PROCESS`
(as Zeebe does). The previous release wrote it to the read database as
`SERVICE_TASK`. The read model uses a **migration**, not dual-type readers:
the first open under this release (read-model schema version 37,
`ADHOC_CONTAINER_TYPE_SCHEMA_VERSION`) retypes the container's `definition_elements` row and all of its `element_instances` rows,
live and completed, to `AD_HOC_SUB_PROCESS`. A container is the element whose
synthetic `<container>#innerInstance` row exists in the same definition, so
genuine service tasks are not touched. Version 37 is the migration boundary:
a database stored at any earlier version, including 35 and 36, runs the
retype on its first open. Only the type column changes: history
and the saved export cursor are kept, and no reprojection runs.

## Cluster version 9: receive tasks (#2751)

The release that ships #2751 bumps the supported cluster version to **9**
(`CLUSTER_VERSION_RECEIVE_TASK`, capability `receive-task-v1`). A
`receiveTask` with a `messageRef` now deploys as a message wait, a new
element kind that the previous release cannot decode in a deployment entry,
an install record or a snapshot.

- **While any member runs the previous release**, the deploy owner refuses a
  deployment holding such a receive task with a retryable `503`
  (`Receive task unavailable`), before anything reaches the log. Other
  deployments, including a `receiveTask` without `messageRef` (still a
  pass-through), are unaffected.
- **Once every member advertises `receive-task-v1`**, the deployment is
  accepted. Its entry carries cluster version 9, and it never ships to a peer
  that does not advertise the capability.
- **After a partition has applied or staged one**, it keeps requiring the
  capability across restarts and snapshot installs, so a previous-release
  member can no longer rejoin.

Roll the whole cluster forward before deploying receive tasks. A single-node
deployment upgrades in one step.

## Cluster version 8: ad-hoc tool boundaries (#632)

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
start on that log (see *Downgrades are not supported* above). Roll the whole
cluster forward. A single-node deployment upgrades in one step: its only
member supports the capability once it runs the new binary.

## v0.15.x → v0.16.0

v0.16.0 changes several defaults so that a node is closed to the network
unless you open it. A deployment that relied on the old open defaults stops
working, or refuses to start, until you set the options below. v0.16.0 is also
an upgrade boundary: stop every node and upgrade them all together.

### Before you start

1. **Back up the data directory** (`NANOBPMN_DATA_DIR`) of every node while it
   is stopped. The first start of v0.16.0 may rewrite the snapshot (see
   [Snapshot format v5](#snapshot-format-v5)). A backup is the only way back to
   v0.15.x.
2. **No rolling upgrade.** Raft members re-execute committed commands, so a
   cluster must not mix v0.15.x and v0.16.0 members. Stop all nodes, upgrade
   all of them, then start them. A member whose version straddles the boundary
   is refused when it joins the cluster.
3. Decide, per deployment shape below, which settings you need, and set them
   before the first start.

### Breaking defaults

| Area | v0.15.x | v0.16.0 | What to configure |
| --- | --- | --- | --- |
| Gateway listen address | All interfaces | `127.0.0.1` only | `--listen-all`, `--listen <ip>` or `NANOBPM_LISTEN=<ip>` to expose it. |
| Gateway API token | None; the API was open | A non-loopback listener requires `NANOBPM_API_TOKEN` (at least 32 characters), or the gateway refuses to start. Remote clients send `Authorization: Bearer <token>`. `/health` and webhook ingresses are exempt. | Set `NANOBPM_API_TOKEN`, give it to every client and to every cluster member. Add extra host names in `NANOBPM_ALLOWED_HOSTS`. |
| Console API and app-view proxy | Reachable from any peer | Local operator only; remote peers get `403` | `NANOBPM_CONSOLE_REMOTE=on` for remote users; `NANOBPM_TRUSTED_PROXIES` for a same-host reverse proxy. |
| Cluster secret (multi-node) | Optional | `NANOBPMN_CLUSTER_SECRET` is required when `NANOBPMN_NODES` lists more than one node; without it the node exits at startup. A single node no longer serves `/cluster`. | The same secret on every node. Add peer TLS (`NANOBPMN_CLUSTER_TLS_*`) on a network that is not private. |
| Read-model exporter (`nano-exporter`) | Listened on all interfaces, no authentication | Listens on `127.0.0.1:9700` and requires `NANO_EXPORTER_SECRET` | `NANO_EXPORTER_BIND` to listen elsewhere; the same value in `NANO_EXPORTER_SECRET` (exporter) and `NANOBPMN_EXPORTER_SECRET` (nodes). |
| Secret resolution at job activation | `camunda.secrets.<name>` resolved from `NANOBPMN_SECRET_<name>` | Off; references stay unresolved in the activated job | `NANOBPMN_SECRET_RESOLUTION_ENABLED=true`. `NANOBPMN_SECRET_ENV_PREFIX` still sets the prefix. |
| ProcessOS | Listened on all interfaces | Listens on loopback. A non-loopback `PROCESSOS_BIND` requires `PROCESSOS_AUTH_TOKEN`, or ProcessOS refuses to start. Tool changes and binary settings stay local-operator only. | `PROCESSOS_BIND`, `PROCESSOS_AUTH_TOKEN`, and `PROCESSOS_ALLOWED_HOSTS` for extra host names. |

Generate tokens and secrets with a random source, for example
`openssl rand -hex 32`.

### Snapshot format v5

The snapshot format is now version 5. It records evidence that the engine
uses to repair a call-activity child whose completion did not reach its
parent.

On the first start of v0.16.0:

- A v4 snapshot with no affected instance loads unchanged. Nothing else
  happens.
- A v4 snapshot that does hold such an instance is refused, and the node
  rebuilds its state by replaying the journal (the cold archive plus the hot
  log), then writes a fresh v5 snapshot. The node logs `INFO` lines: one when
  the migration starts (`snapshot-format migration starting: snapshot
  unreadable (…); replaying N events …`), a progress line about every 5
  seconds (events replayed / total, percent, events per second, ETA), and one
  when it finishes (`snapshot-format migration finished in …: N events
  replayed, new snapshot written`). Progress lines mean the node is working,
  not hung.
- If the retained journal cannot rebuild the whole history (part of the cold
  archive was pruned), the node refuses to start rather than start with lost
  state. Restore the backup and contact the maintainers.

The replay takes about as long as replaying the retained journal at startup:
seconds for a small journal, longer for a large one. The node does not serve
requests until the replay finishes. Raise the start timeouts of your process
supervisor or orchestrator for the first start. Later starts load the new
snapshot as usual.

The read model also migrates to schema 29 on first start, with a one-time
backfill of retained decision versions (logged once). Every other projection
is kept.

### Steps by deployment shape

#### Single node

Nothing to do if clients run on the same host: the gateway listens on
`127.0.0.1` and loopback needs no token.

If clients run on other hosts:

```bash
export NANOBPM_API_TOKEN=$(openssl rand -hex 32)
./nanobpm-gateway-rest-server --listen-all
```

Give the token to every client (`Authorization: Bearer <token>`). If you use
`camunda.secrets.<name>` references, add
`NANOBPMN_SECRET_RESOLUTION_ENABLED=true`.

#### Multi-node cluster

On every node:

1. Set the same `NANOBPMN_CLUSTER_SECRET`.
2. Peer links now use **mutual TLS by default** (`auto` mode,
   https://github.com/nanobpm/nano-bpm/issues/2575): every node derives the same
   cluster CA from `NANOBPMN_CLUSTER_SECRET`.
   **The default signature algorithm is now ML-DSA-65**
   (`NANOBPMN_CLUSTER_TLS_SIG=mldsa65`,
   https://github.com/nanobpm/nano-bpm/issues/2745; the previous release
   defaulted to `ecdsa-p384`). A node of the previous release trusts the
   ML-DSA-65 CA, but an upgraded node refuses the previous release's P-384
   certificate unless `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true`. So roll every
   node to this release with `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true`, then
   roll again to remove the flag; until it is gone, cluster authentication is
   not post-quantum. To stay classical instead, set
   `NANOBPMN_CLUSTER_TLS_SIG=ecdsa-p384` on every node (required when
   upgrading from a release with ECDSA-only auto mode, which cannot verify
   ML-DSA; then follow
   [docs/security/cluster.md](security/cluster.md#rolling-to-ml-dsa)). Auto mode needs no files and no
   change to your `http://` `NANOBPMN_NODES` URLs. **This is an upgrade
   boundary:** a node on the new release refuses plaintext from an older node.
   To use your own CA instead, set `NANOBPMN_CLUSTER_TLS_CERT`,
   `NANOBPMN_CLUSTER_TLS_KEY` and `NANOBPMN_CLUSTER_TLS_CA` (`files` mode; make
   them with `nanobpm-gateway-rest-server cluster-tls init/issue`, ML-DSA-65 by default or `--alg ecdsa-p384`;
   a P-256 CA refuses to start). Files mode needs `https://` peer URLs; see
   [docs/security/cluster.md](security/cluster.md).
3. **Stop every node before upgrading; there is no rolling upgrade to this
   release.** Older nodes dial `/cluster` on the client port and newer nodes
   dial the internal port below, so mixed versions cannot talk, even with
   `NANOBPMN_CLUSTER_TLS=off`. Stop all nodes, upgrade them, then start them all.
4. **Open the internal cluster port between the nodes** (https://github.com/nanobpm/nano-bpm/issues/2674):
   `/cluster` is now served only on a dedicated internal listener at each node's
   `NANOBPMN_NODES` port + 1000 (8080 → 9080), never on the client port. Peers
   dial it there, so it must be reachable node-to-node (keep it closed to
   clients). `NANOBPMN_INTERNAL_ADDR`, if set, must use that port.
5. Nodes on separate hosts listen on a non-loopback address, so they also need
   `--listen <ip>` (or `NANOBPM_LISTEN`) and the same `NANOBPM_API_TOKEN` on
   every node: members send it on their calls to each other.
6. Stop all nodes, upgrade all of them, start them.

**Rolling out mutual TLS (`[cluster.mtls]`).** A node with mTLS on accepts
only peers that present a certificate from the cluster CA, so enable it on
**all** peers before any node enforces it. Put the certificate, key, CA and
the `[cluster.mtls]` section on every node first, then restart them together.
Do not restart one node at a time: a node with mTLS and a node without it
cannot talk to each other, so a partial rollout splits the cluster. See
[Cluster security](security/cluster.md#mutual-tls-clustermtls). To move to
auto-mode mTLS one node at a time instead, roll every node with
`NANOBPMN_CLUSTER_TLS_ENFORCE=false` first (mTLS enabled, plaintext peers
still accepted), then roll again without it; see
[Rolling mTLS rollout](security/cluster.md#rolling-mtls-rollout-enabled-but-not-enforced).

See [Cluster configuration](../README.md#cluster-configuration) for every
variable.

#### Docker and other containers

Inside a container, `127.0.0.1` is the container's own loopback, so a
published port reaches nothing until the gateway listens on all interfaces.
Pass `--listen-all` (or `NANOBPM_LISTEN=0.0.0.0`) and a token:

```bash
docker run -p 8080:8080 \
  -e NANOBPM_API_TOKEN="$NANOBPM_API_TOKEN" \
  -e NANOBPMN_DATA_DIR=/data -v nano-data:/data \
  <image> nanobpm-gateway-rest-server --listen-all
```

Container health checks can keep using `/health` without a token. The console
is then remote for every browser. `NANOBPM_CONSOLE_REMOTE=on` alone is not
enough for browser access: the bearer token also guards `/console` and its
assets, and a browser navigation sends no `Authorization` header, so it gets
HTTP 401. To open the console through the published port, put a
token-injecting reverse proxy that authenticates its users in front of the
container as described in
[Behind a reverse proxy](#behind-a-reverse-proxy), and set
`NANOBPM_CONSOLE_REMOTE=on`.

#### Behind a reverse proxy

A request that carries a forwarding header (`X-Forwarded-*`, `Forwarded`,
`X-Real-IP`) is always treated as remote, even when the proxy connects from
loopback. For nginx, Caddy or a similar same-host proxy:

1. Set `NANOBPM_API_TOKEN` and have the proxy add
   `Authorization: Bearer <token>` to forwarded requests.
2. List the proxy's address in `NANOBPM_TRUSTED_PROXIES` (for example
   `127.0.0.1,::1`).
3. Set `NANOBPM_CONSOLE_REMOTE=on` if users reach the console through the
   proxy from other machines.
4. If clients use a host name that is not a loopback name, list it in
   `NANOBPM_ALLOWED_HOSTS`. The console checks `Host`, `X-Forwarded-Host`
   and `Origin` on its own, so such a host name also needs
   `NANOBPM_CONSOLE_REMOTE=on`, even for a browser on the same machine.

**Security warning.** A proxy that injects the token gives every client that
can reach the proxy full, authenticated API and console access: the gateway
can no longer tell users apart. The proxy must therefore authenticate users
itself (for example SSO, basic auth or client certificates), or be reachable
only by trusted users (for example a same-host reverse proxy reachable only over a
VPN or overlay network, never a relay ingress or a public listener). Never expose a
token-injecting proxy to the internet without its own authentication.

The complete walk-through is in
[`docs/getting-started.md`](getting-started.md#2-start-nano).

#### c8ctl plugin (`c8 nano start`)

`c8 nano start` runs the nodes on localhost, so the loopback default needs no
change for a single node. The plugin passes your environment through to every
node, so for a multi-node cluster export the cluster secret first:

```bash
export NANOBPMN_CLUSTER_SECRET=$(openssl rand -hex 32)
c8 nano start 3 --rf 3
```

Keep the same value for later starts and restarts of that cluster. (Tracked:
https://github.com/nanobpm/nano-bpm/issues/2439, for the plugin to generate it
itself.) Export `NANOBPM_API_TOKEN` and `NANOBPM_LISTEN` the same way if the
nodes must be reachable from other hosts.

### After the upgrade

- Check each node's startup log for refusals (missing token, missing cluster
  secret, missing exporter secret) and for the snapshot migration line.
- `GET /v2/topology` with the token from a remote client confirms that the
  gateway is reachable and every member is up.
