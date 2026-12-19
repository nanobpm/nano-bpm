# Gateway security

This page is part of the pluggable security provider epic (https://github.com/nanobpm/nano-bpm/issues/2533).

The planned move of identity and authorization into the engine, with Camunda 8.8/8.9 parity, is recorded in [ADR 0071](../adr/0071-engine-identity-authorization-parity.md) (Proposed).

## Overview

All inbound traffic passes through one choke point, `server/src/security_gate.rs`. That covers:

- REST requests.
- The Falcon WebSocket upgrade (`/falcon`). The principal admitted at the upgrade is kept for the session, and each frame is authorized against it.
- `/metrics`, which can be made exempt.
- The console, which is merged into the same router. People sign in to it with a login form or OIDC, and their session carries their principal: see [console-login.md](console-login.md). Embedded app UIs can be served from a separate origin so they never run with that session: see [app-ui-isolation.md](app-ui-isolation.md).

The gate does two things:

1. **Authentication.** An ordered chain of providers (`nano_server_net::security`) is tried in turn. Each provider returns one of three results:
   - `None`: the request does not carry this provider's kind of credential, so the next provider is tried.
   - `Some(Ok(principal))`: the request is admitted.
   - `Some(Err(reason))`: the request is rejected, and no later provider is tried.

   The decision itself is a pure, total kernel (`security/chain.rs`). It has unit tests, a proptest and a Kani harness.
2. **Authorization.** The request or frame is mapped to an `(Action, Resource)` pair (`server/src/security_mapping.rs`), and the `Authorizer` decides. By default that is `AllowAuthenticated`.

The gate fails closed. If the gateway binds to a non-loopback address and no configured provider can admit remote callers, it refuses to start.

## Providers

| name | what it does | status |
|---|---|---|
| `loopback` | Admits direct loopback requests: no proxy headers, and a loopback `Host`/`Origin`. | available |
| `static-tokens` | Bearer tokens. `NANOBPM_API_TOKEN` becomes the token named `default`; it must be at least 32 characters and is compared in constant time. | env token available; the token file is covered in [static-tokens.md](static-tokens.md) |
| `oidc` | JWTs from the configured issuers. | [oidc.md](oidc.md) |
| `basic` | Users authenticated with `Authorization: Basic`. | [basic.md](basic.md) |
| `none` | Admits everyone as anonymous and logs a loud warning. It is only used when listed explicitly; it is never the default. | available |

The default chain is `["loopback", "static-tokens"]`, which matches today's behaviour. `/health` and webhook ingress are exempt from authentication. On `/cluster`, a peer that presents the cluster secret is admitted ([cluster.md](cluster.md)).

## Config file

The config file is TOML. The gateway looks for it in this order:

1. `--config <path>`, if `<path>` ends in `.toml`. If it has another extension, it is the YAML runtime config, not this file.
2. The `NANOBPM_CONFIG` environment variable.
3. No file: the gateway runs on environment variables only, as it does today.

Settings in the file take precedence over environment variables:

- `NANOBPM_API_TOKEN` is shorthand for the static-tokens token named `default`.
- `NANOBPMN_CLUSTER_SECRET` is shorthand for a single cluster secret.

If the file configures the same setting, the file wins, and a startup warning names the overridden variable (never its value).

The gateway refuses to start, and names the offending key, if the file:

- cannot be read or is malformed,
- contains an unknown key or a bad enum value,
- contains a section whose feature is not implemented yet.

### Schema

Order matters: the chain stops at the first provider that decides. `static-tokens` rejects every unmatched Bearer token, so list `oidc` before it; `oidc` abstains on tokens that are not JWTs from a configured issuer, letting opaque tokens fall through to `static-tokens`.

```toml
[security]
providers = ["loopback", "oidc", "static-tokens", "basic"]  # order = chain order

[security.static-tokens]
file = "/etc/nanobpm/tokens.toml"          # hashed tokens, hot reloaded

[[security.oidc]]                          # any number of issuers
name = "corp"
issuer = "https://idp.example.com"
audiences = ["nanobpm"]
client-id-claim = "azp"
groups-claim = "groups"
username-claim = "sub"
prefer-username-claim = true               # prefer username-claim (`sub` here) over client-id-claim
jwks-uri = "https://idp.example.com/jwks"  # optional; default from discovery
additional-jwks-uris = []

[security.basic]
file = "/etc/nanobpm/users.toml"

[security.client-cert]                     # #2630: list "client-cert" in providers
identity = "san-uri"                       # san-uri (default) | san-dns | cn

[security.authorizations]
enabled = false
multi-tenancy-checks-enabled = false
[[security.authorizations.grants]]
owner-type = "group"                       # principal | group | tenant
owner-id = "ops"
resource-type = "PROCESS_INSTANCE"
resource-ids = ["*"]
permissions = ["READ", "CREATE_PROCESS_INSTANCE"]

[security.metrics]
exempt = false                             # true: /metrics needs no credentials

[security.caller-claims]                   # #2700: recorded with each command
token-claims = ["department"]              # OIDC claims persisted (default: none)

[cluster.secret]
file = "/etc/nanobpm/cluster-secret.toml"  # current + next, for rotation

[server.tls]                               # native TLS on the public port (#2627)
cert = "/etc/nanobpm/server.pem"           # hot reloaded
key = "/etc/nanobpm/server.key"
client-ca = "/etc/nanobpm/clients-ca.pem"  # optional
client-auth = "optional"                   # optional | required

[cluster.mtls]
enabled = false
cert = "/etc/nanobpm/node.pem"
key = "/etc/nanobpm/node.key"
ca = "/etc/nanobpm/ca.pem"
```

### Client certificates (#2630)

With `[server.tls] client-ca` set, the public listener verifies client certificates at the handshake. Listing `client-cert` in `providers` maps the verified leaf certificate to a principal: its id is the leaf's URI SAN (`identity = "san-uri"`, the default, e.g. a SPIFFE id), DNS SAN (`san-dns`) or subject CN (`cn`), in the `cert` namespace. Grant it with `owner-type = "principal"`, `owner-id = "cert:<identity>"`; authorization (REST per request, Falcon per frame) applies unchanged.

- No certificate (loopback plaintext, or none presented under `client-auth = "optional"`): the provider abstains and the next one decides.
- A certificate whose chosen field is absent, or carries more than one distinct value: rejected (`invalid_credential`), never passed on to a later provider.
- `client-cert` listed without a client CA (file or `NANOBPMN_TLS_CLIENT_CA`): startup fails.

`security/config.rs` only checks that the file is well formed. If a section is present but its feature is not implemented yet, startup fails with `not yet supported: <key>`. That error comes from the module's own `from_config`, not from the schema.

## The command caller (#2700)

The gate's admitted principal is recorded with every engine command it
issues, as Camunda's claims map (`CallerClaims`): a lead `CallerAttributed`
record ahead of the command's records, in the journal, the Raft log and every
export. `nano_server_raft::caller::claims_of` is the one conversion. The REST
middleware `security_gate::scope_rest_caller` (inside the gate) and the Falcon
reader establish the caller for the request, the generated REST handlers
receive it as their `claims` (`RestCaller`), and the command funnels (the Raft
propose, the peer forward, the engine mailbox) read it from that scope. A
forwarded command carries its original caller on the peer frame; only the
cluster channel honours it. In a Raft group the leader replicates the caller
only while every member advertises `caller-attribution-v1`, and an attributed
entry is stamped cluster version 6, so a mixed-version group journals the
command unattributed on every replica rather than diverge. See
`docs/camunda-compatibility.md` for the
differences from Camunda.

## The `from_config` seam

Each feature module exposes one constructor:

```rust
pub fn from_config(section: &<ItsSection>, files: &WatchedFileFactory)
    -> Result<Option<Arc<...>>, ConfigError>
```

| module | section type | called by |
|---|---|---|
| `security::static_tokens` | `StaticTokensSection` | the provider registry |
| `security::oidc` | `[OidcIssuerSection]` | the provider registry |
| `security::basic` | `BasicSection` | the provider registry |
| `security::client_cert` | `ClientCertSection` | the provider registry (always `Some`; the chain only includes it when listed) |
| `security::authorizer` | `AuthorizationsSection` | `security_gate::build_authorizer`, only when `enabled` is true |
| `secret::ClusterSecretSet` | `ClusterSecretSection` | `config_file::build_cluster` |
| `cluster_tls` | `ClusterMtlsSection` | `config_file::build_cluster` |
| `public_tls` | `ServerTlsSection` | `config_file::build_public_tls` (falls back to `NANOBPMN_TLS_*`) |

If a module's section is absent from the file, `from_config` returns `Ok(None)`. The exceptions are static-tokens and the cluster secret, which fall back to their environment variables instead. To enable a feature, a slice fills in its module's constructor; the call sites stay the same.

`WatchedFileFactory::watch(path, parse)` loads a file and re-reads it on a fixed poll period. The period defaults to 2 s and is clamped between 10 ms and 60 s. If a reload finds the file malformed or unreadable, the last good value is kept and the error is logged without the file's contents. Readers get an `Arc` snapshot of the current value.

## Known limitation: gateway tenant checks (#3040)

The gateway authorizer does not check tenants. `[security.authorizations] multi-tenancy-checks-enabled = true` is **refused at startup** with `not yet supported: security.authorizations.multi-tenancy-checks-enabled`, because:

- the REST route / Falcon frame mapping (`server/src/security_mapping.rs`) does not resolve a request's target tenant, so every resource reaches the authorizer tenant-less and the check would pass every request (fail open);
- the identity mapping carries no tenant from OIDC (`[[security.oidc]]` sets no tenants); only basic users (users file) and static tokens carry tenants.

Refusing the option keeps the gateway fail-closed instead of advertising a check it cannot enforce. The refusal is pinned by `tenant_checks_refuse_startup_until_mapping_carries_tenants` (`security/authorizer.rs`).

No tenant isolation is enforced today, by the gateway or the engine. The engine's replicated enforcement policy (`IdentityCommand::SetEnforcementPolicy`, see [authorizations.md](authorizations.md#replicated-enforcement-policy-adr-0071-rule-4-2827)) has a tenant-check flag (`multi_tenancy_checks_enabled`), and the authorization kernel implements Camunda's `CslTenantCheck`, but command authorization (`engine-core/src/engine/command_authz.rs`) does not yet supply a target tenant, so the kernel skips the membership check even when the flag is on. Both the engine policy and the gateway option await target-tenant integration. The gateway option is lifted only once the mapping resolves target tenants.

## CLI

```sh
echo -n "$SECRET"   | nanobpm-gateway-rest-server security hash --kind token     # static-tokens
echo -n "$PASSWORD" | nanobpm-gateway-rest-server security hash --kind password  # basic
```

## Observability

- Authentication failures are logged with the provider and the reason, never the credentials.
- `/metrics` exposes:
  - auth-failure counters by provider and reason,
  - per-principal request counters, with bounded cardinality.

## Tests

- `server/tests/support/security_parity.rs` provides `assert_rest_falcon_same_decision(server_cfg, request_credentials, expected)`, which checks that REST and Falcon reach the same decision.
- `server/tests/security_chain.rs` covers the provider chain end to end.
- `server/crates/nano-server-net/tests/authz_migration_baseline.rs` pins the allow/deny decision of every principal x resource type x operation (resources as today's REST/Falcon mappings produce them: no id, no tenant) for a bootable previous-release `[security.authorizations]` state (`tests/fixtures/authz-migration/`). It is the contract for the migration to engine identity state in [ADR 0071](../adr/0071-engine-identity-authorization-parity.md) (section 3, required test 1): the migrated state must reproduce `decisions.golden` exactly, so no grant is lost and no denied operation becomes allowed. Regenerate the table only for a deliberate fixture change: `UPDATE_GOLDEN=1 cargo test -p nano-server-net --test authz_migration_baseline`.

## Migrating authorizations (ADR 0071)

Before upgrading, add a nonempty `[security.initialization] admins = [...]` binding naming the principals that become identity administrators (members of the built-in `admin` role). Migrated grants are never elevated to administrator. Without that binding the migration does not run: partition 0 leaves initialization uncommitted, logs an error naming the missing binding, and the gateway check of today (with the TOML grants and credential files as the management surface) stays in force.

With the binding in place, on the first start of a release that carries engine identity state, `[security.authorizations]` grants and the basic users file become initialization config: partition 0 seeds them once (with the static token file's groups and tenants as client memberships), as journaled identity commands, keeping each password hash and each provider-qualified id (`oidc:corp:alice`, `static:ci`); a basic user's TOML id `basic:alice` becomes the bare engine username `alice`. Engine enforcement switches on only after that seed is installed on every partition; until then today's gateway check stays in force. Grants for actions with no Camunda equivalent (`CLUSTER_PEER`, clock or backups `ADMIN`) stay gateway checks, are named in the startup log and stay managed in the TOML: edit or remove them there to change or revoke them. After initialization, edit migrated identity through the `/v2` API; later TOML edits of migrated grants are ignored with a startup warning.
