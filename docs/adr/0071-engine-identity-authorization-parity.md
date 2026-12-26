# ADR 0071 — Engine-level identity and authorization with Camunda 8.8/8.9 parity

Status: **Proposed**
Date: 2026-12-08
Relates to: issue https://github.com/nanobpm/nano-bpm/issues/2699 (this decision); the gateway
security provider chain, https://github.com/nanobpm/nano-bpm/issues/2533 (merged in
https://github.com/nanobpm/nano-bpm/pull/2612); full multi-tenancy,
https://github.com/nanobpm/nano-bpm/issues/2613; ADR 0028 (Urban app-user identity); ADR 0051
(Nano Workforce); ADR 0066 (replication model); [`docs/security/`](../security/README.md).

## Context

Today Nano authenticates and authorizes at the gateway only (`server/src/security_gate.rs`). The
provider chain admits a `Principal` (loopback, static token, OIDC, basic). The gateway then maps each
REST route or Falcon frame to one of 13 coarse `Action`s on a `ResourceType`
(`server/src/security_mapping.rs`) and asks a grants authorizer built from TOML
(`[security.authorizations]`, see [authorizations.md](../security/authorizations.md)). This has three
limits:

- **The engine never sees the caller.** Commands reach `engine-core` with no identity, so a decision
  that depends on the target (a process definition id, a user-task property, a tenant) can only be
  made at the gateway, where the target is often unknown. Specific `resource-ids` therefore match
  nothing today, and `multi-tenancy-checks-enabled = true` is refused at startup.
- **Identity is static config, not data.** Users, groups and grants live in files on each node. There
  is no `/v2/users`, `/v2/groups`, `/v2/roles`, `/v2/tenants`, `/v2/mapping-rules` or
  `/v2/authorizations` surface, so Camunda clients, Identity/Admin UIs and Nano Workforce cannot
  manage them, and nodes can drift.
- **The model is not Camunda's.** Camunda 8.8 moved identity and authorization into the engine
  (`CslAuthorizationCheck`, `CslTenantCheck`, `AuthorizationResourceType`), and 8.9 added user-task
  property grants and the audit log. A client written for Camunda gets different status codes and
  semantics from Nano.

The goal of the parity plan is user identities in the engine and multi-player Nano Workforce, with
behaviour matching Camunda (status codes, error bodies, semantics). With authorizations disabled,
behaviour must stay exactly as today: that is Nano's zero-config default.

## Decision

### 1. Authentication stays at the gateway; the caller travels with the command

Authentication does not move. The provider chain from
https://github.com/nanobpm/nano-bpm/issues/2533 still decides *who* is calling, and nothing in the
engine verifies credentials.

What changes is that the admitted `Principal` is converted into a **claims map equivalent to
Camunda's** (`zeebe/auth/.../Authorization.java`, built by `BrokerRequestAuthorizationConverter`) and
attached to every engine command:

| Camunda claim | Nano source |
|---|---|
| `authorized_username` | a basic user, or an OIDC token admitted as a `User` (by `username-claim`, whether it was preferred or the only claim present, `security/oidc.rs`) |
| `authorized_client_id` | an OIDC token admitted as a `Client` (by `client-id-claim`), or the static token name |
| `authorized_client_id` = `loopback` | the `loopback` principal (`PrincipalKind::Loopback`). It is not internal: it gets this ordinary client claim, so existing grants with `owner-id = "loopback"` migrate to client authorizations for owner `loopback` and keep matching it. The migration baseline includes the loopback principal |
| `authorized_anonymous_user` = `true` | the `none` provider's built-in `anonymous` principal (`none` is Camunda's `camunda.security.authentication.unprotected-api=true`). As in Camunda (`CslAuthorizationCheck`), the flag skips the permission check, so with authorizations enabled an anonymous caller has unlimited access. To avoid silently widening existing configs (today `none` callers are grant-checked, `server/src/security_gate.rs`), startup is **refused** with an error explaining the change whenever the `none` provider is combined with authorizations enabled, unless the operator opts in explicitly with `[security.authorizations] allow-unprotected-anonymous = true` (Camunda has no such switch; it only guards the migration). This covers both an existing config with grants naming owner `anonymous` and one with no anonymous grants at all, which today denies anonymous everything and would otherwise silently become unlimited. Even with the opt-in, startup is still refused while any TOML grant or engine authorization names owner `anonymous`, since those grants would be dead. Tests cover the refusal without the opt-in (with and without anonymous grants), the refusal with the opt-in plus an anonymous grant, and unlimited anonymous access with the opt-in. With authorizations disabled (`[security.authorizations]` absent or `enabled = false`, Camunda's `camunda.security.authorizations.enabled=false`) the check is skipped for every admitted caller, so the single-user unlimited default keeps working exactly as today; with authorizations enabled, an unlimited user is a member of the bootstrap `admin` role (section 5), assigned by the initialization config |
| *(not a claim)* tenants | `authorized_tenants` is **not** a claim the gateway sends. As in Camunda, the engine resolves the caller's tenants itself, from its tenant memberships in engine state (directly and through its groups, roles and mapping rules), never from the principal or the command record. Static-token clients' token-file tenants (copied into `Principal.tenants` today, `security/static_tokens.rs`) are initialization-only, like file groups: initialization seeds them as engine memberships, and after that removing a membership through the API revokes it even though the token file still lists the tenant |
| `user_groups_claims` | the OIDC `groups-claim` only. Basic users and static-token clients get no group claims: initialization seeds their file groups (users file for basic users, token file for static tokens, `security/static_tokens.rs`) as engine memberships, and after that their memberships come only from engine state, so removing one from a group through the API revokes access even though its file still lists the group (today `security/basic.rs` and `security/static_tokens.rs` copy file groups into the principal) |
| `user_token_claims` | the verified JWT claims (OIDC only), for mapping-rule evaluation |

Exactly one identity claim is set, the one matching the admitted principal's kind: a `User` gets
`authorized_username` and no `authorized_client_id` (even if the token also carries a client-id
claim), a `Client` gets `authorized_client_id` only. This is a deviation: Camunda can set both
`authorized_username` and `authorized_client_id` on one command and matches owners of either kind.
Nano admits a request as exactly one principal, so a token admitted as a user is never also checked
as a client (listed in `docs/camunda-compatibility.md`). The value is the provider-qualified id, so the
claim always matches the principal the gateway admitted.

Nano keeps its provider-qualified ids (`oidc:corp:alice`, `static:ci`) as the principal key; a basic
user is keyed by its bare username (`alice`; TOML grants and `admins` still write `basic:alice`, mapped
on migration), so the no-cross-issuer-leak property of today's grants survives. `metrics` maps to an internal caller
kind, not to a Camunda claim. **The authenticated principal is preserved end to end.** When a request
is forwarded (a follower forwarding to the leader, a gateway routing to another node's partition, or a
Falcon request), the original caller's claims travel unchanged and the receiving engine checks them.
Committed **identity and deployment** distribution copies (partition 0 distributing an identity or
deployment copy) are different, and only these: the change was already authorized and committed on partition 0, so each copy executes as
an internal command (section 4, rule 1) and is never re-checked. The copy still carries the original
caller as audit attribution only, so propagation cannot be blocked by the caller losing a permission
after the commit. This exemption does not extend to other distributed commands: Camunda re-checks
distributed commands such as batch operations and signal broadcasts on every partition with the
original caller's claims, and Nano does the same, so each partition that executes them checks the
claims carried with the command. The forwarding node never substitutes its own node identity,
the cluster secret's identity or a service identity for the caller, and the engine check always
evaluates the claims of the principal the gateway authenticated. Only commands the engine or cluster
generates itself (section 4, rule 1) carry the internal caller, and the internal caller cannot be set
from a request: the gateway strips any caller field supplied by a client and builds the claims from
the admitted `Principal` only. `loopback` does **not**: a local REST or Falcon caller stays subject to
authorization and needs explicit grants, as today (`docs/security/authorizations.md`). Internal caller
status is reserved for commands the engine or trusted cluster machinery generates.

The claims map is **stored on the command record** in the partition's Raft log. Two replay paths
must be kept apart. **Raft command re-application** (a follower, or a leader re-applying its log)
re-runs the same check on the same input and reaches the same decision, so a rejection is as
deterministic as any other engine decision. **Crash recovery and migration-by-replay** fold journaled
*events*, not commands (`engine-core/src/engine/setup.rs`), so they never re-run checks; the caller
attribution therefore also goes on every persisted event and on exports, so the audit projection
(section 6) stays rebuildable after the Raft log is compacted. It is an
additive `#[serde(default)]` field: older records decode with no caller and are treated as internal
(they were admitted before checks existed), which keeps the event-frame rules of `AGENTS.md`.

### 2. Identity is replicated engine state, written on partition 0 and distributed to every partition

Users, groups, roles, tenants, mapping rules, authorizations and memberships become engine state,
changed only by commands (`CreateUser`, `AddEntityToGroup`, `CreateAuthorization`, …) and recorded as
events like any other state.

**Distribution: partition-0 routing with distribution to every partition, as for deployments.** An
identity command is routed to partition 0, which validates it, assigns the key and journals it. The
resulting record is then installed in every other partition's own log, the same path deployments use
today (`Command::InstallDeployment`, `log_deployed_partitions` in `server/src/main.rs`).

Why this choice:

- **Every partition must check locally.** The check runs in the engine for each command (section 4),
  so every partition needs the full identity state in memory. A partition-0-only store would turn
  every command into a cross-partition read on the hot path.
- **One writer gives one order.** Identity mutations must serialize: a duplicate username, a role
  deleted while a membership is added. Routing writes to one partition gives a single total order and
  a single key space, as Camunda does with its deployment partition and `CommandDistribution`.
- **Each partition folds identity from its own log.** A replica never sees identity state its log has
  not delivered, so replicas cannot diverge from their leader. This is the property that the
  deployment path already earned (#2224, #2229, #2241, #2284), and identity reuses it rather than
  inventing a second distributor.
- **Why not per-partition fan-out, as for resource deletion and cluster variables?** Those fan-outs
  are driven by the gateway, are not yet a durable, restart-resuming distributor, and an interrupted
  fan-out surfaces as a request error. For authorization data that would leave partitions with
  different grants after a crash, which is a security defect, not just a stale read.

The cost is that an identity change is visible on partition N only once its copy is installed there.
That window is the same as for deployments and is documented as eventual across partitions; a
command racing a revocation on another partition may still pass once, as in Camunda.

**Decision (accepted by the owner):** this eventual cross-partition window for identity changes is
accepted, as in Camunda. Nano does not add a synchronous barrier for identity changes; the window is
recorded in `docs/camunda-compatibility.md`.

### 3. The authorization model is Camunda's

The engine adopts Camunda's model as-is:

- **Resource type × permission table** from `AuthorizationResourceType.java` (for example
  `PROCESS_DEFINITION` × `CREATE_PROCESS_INSTANCE`, `READ_PROCESS_INSTANCE`, `UPDATE_USER_TASK`, …;
  `USER`, `GROUP`, `ROLE`, `TENANT`, `MAPPING_RULE`, `AUTHORIZATION`, `RESOURCE`, `SYSTEM`,
  `MESSAGE`, `DECISION_DEFINITION`, `DECISION_REQUIREMENTS_DEFINITION`, `BATCH`, `DOCUMENT`,
  `CLUSTER_VARIABLE`, `AUDIT_LOG`, …). The table is one generated source of truth, not hand-copied
  into both gateway and engine.
- **Owners** `USER`, `CLIENT`, `GROUP`, `ROLE`, `MAPPING_RULE` and `TENANT`. A caller's effective
  owners are its user or client id, its groups (from claims and from engine memberships), the roles
  of all of those, the mapping rules its token claims match (`MembershipStateAdapter`), and its
  tenants.
- **`*` wildcard** on the resource id, plus resource-property grants: **user-task grants by property**
  (8.9: `assignee`, `candidateUsers`, `candidateGroups`, evaluated as `UserTaskAuthorizationCheck`
  does).

This **replaces** the gateway's simplified 13-action model. The gateway mapping stays only for the
checks that are not commands (section 4).

**Migration of today's config.** The current TOML is reinterpreted as **initialization config**, the
equivalent of Camunda's `camunda.security.initialization`: on first start of an empty cluster,
partition 0 turns `[[security.authorizations.grants]]` and the basic users file into identity commands
(users, groups, authorizations), plus the static token file's groups and tenants as `CLIENT` memberships, so a static token that today gets access through a token-file group (for example `workers`) keeps it. After that, the engine state is authoritative and edits go through
the API. Owner-type `principal` maps to `USER` (basic) or `CLIENT` (static token). A legacy OIDC
principal grant (`oidc:<issuer>:<id>`) matches the qualified id only, not the token kind, so today it
authorizes both a user token and a client token carrying that id: it migrates to **both** a `USER`
and a `CLIENT` authorization, so neither kind loses access. An id-restricted grant (`resource-ids`
other than `*`) is inert today, because the gateway's REST/Falcon mappings never carry a resource id;
it migrates **disabled** (reported in the startup warning), never as an effective authorization,
because activating it would widen access. The 13 actions map to their Camunda permissions with a published table, and an action with
no Camunda equivalent (`CLUSTER_PEER`, `ADMIN` on the clock or backups) stays a gateway check. Credentials
move with the users: `POST /v2/users` requires a password and `PATCH` updates it (`spec/users.yaml`),
so a user's password hash is part of the replicated user record, and every gateway authenticates
basic users against engine state. That makes an API-created user able to log in, and a password
change reaches every node through the same replicated path. The basic users file is read only at
initialization; the hash is stored, never the plaintext (see Risks). A startup warning names migrated grants whose later TOML edits are ignored because the cluster
is already initialized. F ships in the same release as, or after, the /v2 identity APIs (slice I),
so the API is always there once the files stop being authoritative. Gateway-only grants (no Camunda equivalent, below) are never migrated, so
the TOML stays their authoritative store: editing or removing them in `[security.authorizations]`
still changes or revokes them, as today.

**Migration of an existing cluster upgraded in place.** "First start" means *identity state absent*,
not *empty cluster*. A cluster upgraded from the previous release already holds process data but no
identity state, and its journals and snapshots contain no identity events. On the first start of the
new release, partition 0 sees that identity is uninitialized and runs the same initialization from
the existing TOML grants and users file, so every existing identity keeps its permissions: the
same id (`oidc:corp:alice`, `static:ci`; a basic user `basic:alice` becomes the bare `alice`), the same password hash,
and a Camunda grant for each existing grant through the published action table. Initialization is
itself a journaled command, so it runs exactly once per cluster: a restart, a replay or a second node
starting later reads the initialized state and does not re-seed. Enforcement in the engine (slice E)
is not switched on until that initialization is committed on partition 0 and installed on every
partition; until then the gateway check of today stays in force, so there is no window in which an
upgraded cluster runs with no grants or with default-open grants. A grant that cannot be translated
(an action with no Camunda equivalent) stays a gateway check and is named in the startup log; it is
never silently dropped. Pre-identity records replayed by migration-by-replay carry no caller and are
treated as internal (section 1), so replaying an old journal never fails an authorization check.

**An administrator survives the migration.** Once TOML edits are ignored, the identity APIs are
only useful if some principal may call them: creating an authorization needs `AUTHORIZATION/CREATE`
and assigning a role needs `ROLE/UPDATE` (`spec/authorizations.yaml`, `spec/roles.yaml`). So
initialization always produces an identity administrator, but never by elevating a migrated grant.
Legacy `ADMIN` is resource-scoped (the fixture's `SYSTEM/ADMIN` principal is still denied
`Authorization/Create` and `Role/Update` in the golden table), so holding it does **not** make a
principal a member of Camunda's built-in `admin` role; migrated grants keep exactly their legacy
permissions. The operator names the identity administrators explicitly with
`[security.initialization] admins = [...]`, and only those principals join the `admin` role, which
carries every permission on `AUTHORIZATION`, `ROLE`, `USER`, `GROUP`, `TENANT` and `MAPPING_RULE`,
as Camunda's `camunda.security.initialization` does. If that binding is absent or empty,
initialization **fails closed**: partition 0 does not commit it, the node logs an error naming the
missing binding, and the gateway check of today stays in force. For a cluster that later loses its
last administrator, there is an out-of-band recovery path: a node-local CLI command, run with
filesystem access to the node (not over the API), submits a journaled internal command that adds a
named principal to the `admin` role. Slice F's tests cover the cases separately. The successful
upgrade test migrates the golden fixture plus an `admins` binding naming a principal that is not
among the golden table's legacy principals: every legacy principal, including the `SYSTEM/ADMIN`
one, keeps exactly its golden-table decisions (still denied `Authorization/Create` and
`Role/Update`), and only the named administrator can create an authorization and assign a role
through the API. The unmodified golden fixture, which has no `admins` binding, is reserved for the
failure test: it leaves initialization uncommitted.

### 4. Checks run in the engine, per command, as `CslAuthorizationCheck` does

Each command processor asks a single check before it changes state:

1. **Internal commands pass.** Commands the engine or cluster issues itself (timers, job timeouts,
   committed identity and deployment distribution copies, `InstallDeployment`, replay of pre-identity records) carry an internal caller
   and are never checked. Other distributed commands (batch-operation and signal-broadcast copies)
   are not internal: they carry the original caller's claims and are re-checked on every partition.
2. **No caller.** A command with no caller is rejected only when authorizations are enabled; with
   them disabled it passes, which keeps today's behaviour.
3. **Permission before tenant.** The permission check runs first, then the tenant check
   (`CslTenantCheck`), so the status code tells the caller what Camunda would tell it.
4. **Policy is replicated, not node-local.** Whether authorizations and tenant checks are enabled
   is cluster state, not a per-node flag: today these come from node-local config
   (`security/authorizer.rs`), and replicas with different flags would decide the same logged
   command differently, breaking ADR 0066's deterministic apply. The enforcement mode is written on
   partition 0 by a journaled policy command and distributed like other identity state; the config
   flags only seed that command at initialization. The enforcement cutover (section 3) is the commit
   of that policy command. Partitions have independent logs, so there is no shared position: all
   replicas of one partition switch at the distributed copy's position in that partition's log, and
   different partitions switch at different times. Until the policy is installed on every partition,
   the gateway check stays in force (section 3), so no partition runs unchecked meanwhile. The policy
   command is delivered by slice B and seeded by slice F. Identity commands, and enforcement, are
   also gated on the `CLUSTER_VERSION` capability event (see Risks, rolling upgrade): each partition
   switches on at that event's distributed copy in its own log, at a different position per
   partition but deterministically (replay reaches the same point). The two gates combine as a
   conjunction: a partition enforces from the later of the two positions in its own log (the policy
   command's copy and the `CLUSTER_VERSION` copy), in whichever order they were committed; until both
   are in its log the gateway check stays in force. Re-applying a command evaluates it against the policy in force at its log
   position, never against node config.
5. **Status codes as Camunda's.** A missing permission is `403 FORBIDDEN`. The tenant rejection
   type is **per command**, as in Camunda, not one global rule: lookups that must hide records owned
   by other tenants (for example user-task commands resolving the task by key) reject with
   `NOT_FOUND`, so the record's existence does not leak; creation in a tenant the caller is not
   assigned to (for example deployment create) rejects with `FORBIDDEN`; and search get-by-key reads
   reject with `403`. Each command's rejection type is taken from the matching Camunda processor and
   pinned by a test. Error bodies use Camunda's problem-detail shape and messages.

The decision follows the kernel rule of `AGENTS.md`: an impure collector resolves the claims and
identity state into dense indices, and a pure, total kernel decides (as
`authorizer_kernel.rs` does today), with an equivalence test and a Kani harness.

**What stays in the gateway:** checks on things that are not engine commands. These are the console,
`/cluster` peer traffic (the cluster secret and mTLS, ADR 0068), the Falcon upgrade itself, `/metrics`
and operator endpoints such as the clock and backups. Reads served by the read model apply the same
permission table through the same kernel. **Search** endpoints follow Camunda: a principal without the read permission for the searched
resource type gets `200` with results filtered by its authorized resource ids and tenants (empty when
it has none), never `403` (`AbstractResourceAccessController.doPreFiltering`). This replaces today's
`403`, and slice F's migration gate checks that the change exposes no data. **Point reads** (for example `GET /v2/process-instances/{key}`, served by
`get_process_instance_impl`) keep the permission and tenant errors their contract defines
(`spec/process-instances.yaml`): 403 for a missing permission, and for the tenant check the
per-command rejection type of rule 5 above.

### 5. Default roles at bootstrap

On initialization, partition 0 creates Camunda's default roles with Camunda's grants
(`PlatformDefaultEntities.java`): **admin**, **readonly-admin**, **connectors**,
**app-integrations**, **rpa** and **task-worker**. Initialization config may assign users, clients,
groups and mapping rules to them. They are ordinary roles afterwards (editable, deletable), as in
Camunda.

**Rejected commands are durable.** A command that fails the check is not just answered with an
error: the partition journals a **command-rejection record** (as Camunda writes a `COMMAND_REJECTION`
record) carrying the caller attribution, the command type and target, the rejection type
(`FORBIDDEN` or `NOT_FOUND`) and the reason. It is written to the partition's log before the error is
returned, so a rejection survives a restart and a leader change, and it is exported like any other
record. The rejection changes no other state, so replay folds it as a no-op for engine state and as
an entry for the audit projection.

### 6. Audit log (8.9) is a read-model projection

The 8.9 audit log is **not** a new engine state. It is a projection in `read-model` built from the
exported records, which now carry the caller claims (section 1), matching Camunda's
`camunda-exporter` audit-log handlers and the `audit-logs.yaml` v2 API. It is queryable under the
`AUDIT_LOG` resource type. Because it derives from the log, it is rebuilt by replay and has no second
source of truth. It includes the command-rejection records of section 4, so denied
attempts are audited with the principal and reason, not only successful changes.

### 7. Out of scope

- **Full multi-tenancy** (https://github.com/nanobpm/nano-bpm/issues/2613): tenant-scoped resources,
  `tenantId` on every entity and per-tenant deployment. This ADR only defines tenants as identity
  entities and the order of the tenant check, so #2613 can plug in.
- **App-user identity** (ADR 0028): the end users of an Urban app are the app's concern, not engine
  principals.

**ADR 0051's open question — who is a Nano Workforce user ("captain")?** A captain is an engine
**user** (a human principal: basic or OIDC username), not a tenant and not a project role. Crew
workers are **clients** (static tokens or OIDC client credentials) holding the `task-worker` and
`connectors` roles. Per-project access is a **group** (one per project) with grants on that project's
process definitions and user tasks; captain approvals are user tasks granted by property
(`candidateGroups` = the project group). Tenants are reserved for hard isolation and arrive with
#2613.

### Deviations

Any behaviour that cannot match Camunda is listed in
[`docs/camunda-compatibility.md`](../camunda-compatibility.md) by the slice that introduces it. Known
ahead of time: provider-qualified principal ids, the one-identity-claim rule (section 1, internal and
not observable by clients), and the eventual (not synchronous) visibility of
identity changes across partitions noted in section 2.

## Follow-up issues and their dependencies

The slices are filed as follow-up issues of https://github.com/nanobpm/nano-bpm/issues/2699 and land
in this order:

```text
A. Caller claims on commands (+ record field, replay)      ──┐
B. Identity state + policy commands on p0, distributed     ──┼─> D. Engine check kernel (CslAuthorizationCheck parity)
C. Permission table as one generated source of truth       ──┘        │
                                                                       ├─> E. Per-command checks wired, gateway mapping reduced (also needs F, I, J)
B, G, I, J ─> F. Initialization config + migration of TOML grants     │
B ─> G. Default roles at bootstrap                                     ├─> H. User-task property grants (8.9)
B ─> I. /v2 identity APIs (users, groups, roles, tenants,              ├─> J. Read-model filtering by permission
        mapping rules, authorizations)                                 │
A, E ─> K. Audit-log projection + /v2/audit-logs (8.9)                 └─> L. Tenant check hook (handed to #2613)
```

A, B and C are independent and can run in parallel. D needs all three. E is the switch that moves
enforcement into the engine and is gated on D plus F (so existing TOML deployments keep their grants)
and on the replicated enforcement-policy command (section 4, rule 4) that B delivers and F seeds.
E is also gated on I: once F migrates the TOML grants and basic-user file into the log, edits to
those files no longer take effect, so the /v2 identity APIs must work before E ships. Otherwise an
upgraded deployment would have no supported way to revoke a migrated grant or change a password.
E is likewise gated on J: once identity state is authoritative, read-model searches and point reads
must be checked against it too, or a READ revoked through the identity API would leave existing read
access granted by the startup TOML intact.
F also needs G: F binds the configured administrators to the built-in `admin` role, which G creates
with its permissions, so F (and therefore E) cannot ship before G.
For the same reasons F itself does not ship before I and J: F's initialization runs on the first
start of the release that contains it, so that release must already contain I and J. Until then no migration runs
and the files remain the management surface.
F's migration is also activated only in the same release as E, never before it: if F made identity
state authoritative while command checks still used the startup TOML grants, a write permission
revoked through the identity API would not stop the corresponding REST/Falcon command. F's code may
merge earlier behind a disabled switch, but the release that turns on F's migration, and retires the
files as the management surface, is the release that turns on E.
K needs A for the caller on each record and consumes the rejection records E produces, so its
rejection-audit test (test 3 below) lands with K, after E.

### Required tests (acceptance gates)

The design is backed by tests that each slice must land with. Slice E (switching enforcement into
the engine) is blocked until tests 1, 2 and 4 pass, and must itself land the rejection records that
test 3 reads. Test 3 gates slice K, which builds the audit log on those records, so no gate waits on
a slice that comes after it:

1. **In-place upgrade keeps identities and permissions** (slice F). A fixture of the previous
   release's on-disk state (journal, snapshot and TOML grants plus users file and static token file, with a token whose only access comes from a token-file group), checked in next to the
   golden replay corpus, is started under the new build with an added `admins` binding naming a
   principal outside the fixture's legacy principals (the fixture alone must fail closed, section 3). The test asserts that every existing user and
   client keeps its id and password hash, that each grant became the mapped Camunda authorization, that
   a command allowed before the upgrade is still allowed and one denied is still denied, that a
   restart does not re-seed initialization, and that no command is accepted unchecked between start
   and the end of initialization.
   **The permission-preservation contract is already pinned** by
   `server/crates/nano-server-net/tests/authz_migration_baseline.rs`: it loads a previous-release
   authorization state (`tests/fixtures/authz-migration/previous-release.toml`: basic, OIDC and
   static-token principals, with one OIDC id as both a user and a client token; principal, group and
   tenant grants; an id-restricted grant; ungranted principals and a principal whose bare id collides
   with a granted one under another provider), builds it through the production constructor (so it
   is a configuration the previous release can boot: tenant checks are refused at startup and are
   not part of the contract), and checks the allow/deny decision of today's authorizer for every
   principal x resource type x operation against the checked-in table `decisions.golden`. Resources
   carry no id and no tenant, the shape today's REST/Falcon mappings produce, so the table records the
   decisions requests really get: the id-restricted grant shows as inert (`DENY`). Slice F's test
   migrates the same fixture into engine identity state, evaluates the same table through the
   engine's check (including operation restrictions; loopback is added to the evaluated principals) and must produce a
   byte-identical table: any lost grant shows as an `ALLOW` turned `DENY`, any widened grant as a
   `DENY` turned `ALLOW`. The fixture and golden table are never regenerated to make slice F pass.
   The abstract table is necessary but not sufficient: today's gateway actions do not map 1:1 to
   Camunda's. For example the fixture grants Alice `USER_TASK`/`UPDATE` but not `WORK`, so assignment
   is denied today (`server/src/security_mapping.rs`), while Camunda's `USER_TASK`/`UPDATE` alone
   would allow it (`spec/user-tasks.yaml`). Migration therefore maps each legacy grant to the exact
   set of Camunda permissions whose operations it allowed, never to a coarser one. Where Camunda has a
   permission that fits a legacy grant exactly, migration uses it: `USER_TASK` × `CLAIM` and
   `COMPLETE`, and `PROCESS_DEFINITION` × `CLAIM_USER_TASK`, `COMPLETE_USER_TASK` and
   `UPDATE_USER_TASK` (for example a legacy grant that allows only claiming and completing maps to `CLAIM`
   plus `COMPLETE`, with no restriction). `CLAIM` covers only self-assignment: assigning to another
   user and unassigning need `USER_TASK`/`UPDATE` or `PROCESS_DEFINITION`/`UPDATE_USER_TASK`
   (`spec/user-tasks.yaml`). Legacy `WORK` allows both (`server/src/security_mapping.rs`), so it
   migrates to `CLAIM` plus `COMPLETE` plus `UPDATE` restricted to assignment and unassignment
   (excluding PATCH), never to `CLAIM` plus `COMPLETE` alone, which would revoke access. Operation restrictions are used only
   for what these permissions cannot express: a legacy permission
   that covers only part of a Camunda permission's operations is migrated as that permission plus an
   engine-enforced **operation restriction** stored on the authorization (the set of operations the
   legacy grant allowed, e.g. `USER_TASK`/`UPDATE` restricted to PATCH, excluding assignment). The
   engine's own check honours the restriction, so the previously allowed subset (Alice's
   `PATCH /v2/user-tasks/{key}`) is still accepted by the engine and the operations Camunda would add
   are rejected by the engine, not by a gateway check that could not override an engine rejection.
   The restriction is removed only when an operator grants the unrestricted permission explicitly. Slice F's test also replays every
   REST and Falcon operation in the fixture's operation catalogue for every principal before and
   after migration and compares access, not legacy status codes: for every principal × operation the set of records
   the principal can read or change must be identical, and no `DENY` may become `ALLOW`. Status codes
   may change only to Camunda's (a search that was `403` becomes a `200` with filtered, empty results),
   and the test checks that each such change exposes no data. The golden decisions table is kept
   alongside this data-visibility comparison, so a widening hidden by the action mapping fails the
   gate.
2. **The authenticated OIDC principal is used for authorization** (slices A and E). An OIDC caller
   sends a command through a node that is not the partition leader (forwarded) and through Falcon. The
   test asserts that the claims on the journaled command and on the exported record are the OIDC
   principal's (`oidc:<issuer>:<subject>`, its groups and filtered token claims), never the node's,
   the cluster secret's or a service identity, and that a grant to that principal allows the command
   while a grant only to the node identity does not. A request that tries to supply a caller field
   itself is rejected or stripped.
3. **Rejected commands are durably audited** (lands with slice K, on top of E). A command denied for a missing
   permission and one denied by the tenant check each produce a command-rejection record with the
   principal, command, rejection type and reason. The test restarts the node (and, in a cluster test,
   fails over the leader) and asserts that both rejections are still in `/v2/audit-logs` and rebuild
   identically from replay.
4. **Mixed-version cluster cuts over at the `CLUSTER_VERSION` event's position in each partition's
   log** (slice B, extended by E). In a cluster with old- and new-version nodes, identity commands are
   refused before the `CLUSTER_VERSION` event is committed; after it they are accepted, and each
   partition enforces from the later of its copies of the `CLUSTER_VERSION` event and the policy
   command (tested with both commit orders), with the gateway check in force until then, including
   after replay; and a node downgraded to the previous version refuses to start on that log.

## Consequences

- Camunda clients and UIs can manage identity through the v2 API, and get Camunda's status codes.
- Fine-grained grants (specific process ids, user-task properties) become possible because the check
  runs where the target is known.
- Identity is consistent across nodes because it is replicated state, not per-node files.
- With authorizations disabled, nothing changes: no caller is required and no check rejects.

## Risks

- **Cost on the command hot path.** Every command now resolves the caller's effective owners and asks
  the kernel. Mitigation: resolve owners once per command into dense indices, cache only the
  **state-derived** memberships per principal, keyed by the identity state's version, and union the
  command's own group and token-claim owners per command (two tokens for one user can carry different
  claims without any state change, so claims are never part of a cached owner set), and skip the whole path when authorizations are
  disabled. A benchmark slice measures the overhead before E is switched on by default.
- **Raft and peer envelope compatibility across versions.** Commands and records gain a caller field,
  and new identity commands travel in peer and Raft frames. In a rolling upgrade an old node may
  receive them. Mitigation: additive `#[serde(default)]` fields, new variants only, the golden
  serde-drift guard, and the rule that a node rejects an unknown variant explicitly
  (`decode_event_json`'s `UnknownVariant`), never drops it. Identity commands are gated by the
  cluster-version cutover below.
- **Rolling upgrade: one cluster-version cutover, roll forward only (decided,
  https://github.com/nanobpm/nano-bpm/issues/2788#issuecomment-7570199801 and
  https://github.com/nanobpm/nano-bpm/issues/2810 item 7).** Once every node runs a version that knows
  identity commands, a single capability event (`CLUSTER_VERSION`) is committed on partition 0 and
  distributed to every partition the same way identity changes are (section 2). Identity commands and
  engine enforcement (section 4, slice E) switch on at that event's distributed copy in each
  partition's own log (partitions have no shared position, so they switch at different times, each
  deterministically, and replay reaches the same decision). Enforcement also needs the policy
  command's copy in that log: a partition enforces from the later of the two (section 4, rule 4).
  Before the event, identity commands are refused. After it the cluster can only roll forward: a node
  of an older version refuses to start on a log that contains the event (downgrade is refused). Slice B
  lands the event, its distribution and the command gate; slice E keys enforcement on it. Required
  test 4 covers it.
- **Secrets in the replicated log and exports.** Password hashes and raw token claims would be copied
  to every replica, snapshot, cold archive and exporter. Mitigation: only a slow salted hash
  (argon2id/bcrypt, as the users file uses today) enters the log, never a plaintext password; read
  APIs, exporters and the audit log never return it; only the claims needed for a
  decision are stored (`user_token_claims` filtered to the claims mapping rules reference), and
  exporters redact them unless explicitly configured. Records keep ids, not credentials.

## Security review and Camunda parity verification (issue #2788)

Review of the open points left by https://github.com/nanobpm/nano-bpm/pull/2740, tracked in
https://github.com/nanobpm/nano-bpm/issues/2788:

1. **Rolling-upgrade capability handshake and authorization cutover: signed off** by the decision
   owner (@jwulf, 2026-12-10). The handshake is the single `CLUSTER_VERSION` event committed on
   partition 0 and distributed like identity (Risks, rolling upgrade). A mixed-version cluster never
   authorizes under the weaker policy because identity commands are refused before the event and
   older nodes refuse to start on a log that contains it; the cutover is atomic per partition because
   each partition switches at a deterministic position in its own log (section 4, rule 4). The
   eventual cross-partition window for identity changes (a command racing a revocation on another
   partition may pass once) is accepted, as in Camunda. Cutover implementation PRs are therefore no
   longer blocked on this review.
2. **Camunda parity verified** against `camunda/camunda` `main` at commit `586970bc8e`
   (8.11.0-SNAPSHOT, 2026-12-09), by source reading
   (https://github.com/nanobpm/nano-bpm/issues/2788#issuecomment-7570199801 and the comment before
   it). Gaps found (search without read permission returns 200 with filtered results, not 403;
   tenant rejection type chosen per command; `authorized_tenants` resolved in the engine, not sent by
   the gateway; `CLAIM`/`COMPLETE` user-task permissions; re-checking of batch-operation and signal
   copies; anonymous / `none` behaviour) were folded into this ADR as parity requirements by
   https://github.com/nanobpm/nano-bpm/issues/2810.

## Open questions

- Whether the read-model filtering (J) can share the engine kernel unchanged, or needs a batched
  variant for search results.
