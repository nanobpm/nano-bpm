# Authorizations

Part of https://github.com/nanobpm/nano-bpm/issues/2533. For the config file and the `from_config` seam, see [README.md](README.md).

Authentication decides *who* is calling. Authorization decides what that caller may do. By default (`[security.authorizations]` absent, or `enabled = false`) every authenticated caller may do anything (`AllowAuthenticated`), which is today's behaviour.

With `enabled = true` the gateway uses the **grants authorizer**, modelled on Camunda 8 `camunda.security.authorizations`. Anything that is not granted is refused with `403`, over REST and over Falcon (the WebSocket upgrade and each frame).

```toml
[security.authorizations]
enabled = true
multi-tenancy-checks-enabled = false  # true is refused at startup for now

# The token `default` may read cluster/system resources (topology, status, ...).
[[security.authorizations.grants]]
owner-type = "principal"        # principal | group | tenant
owner-id = "static:default"     # provider-qualified, see below
resource-type = "SYSTEM"
resource-ids = ["*"]            # "*" or empty = every id
permissions = ["READ"]

# Members of group `workers` may activate/complete jobs.
[[security.authorizations.grants]]
owner-type = "group"
owner-id = "workers"
resource-type = "JOB"
permissions = ["WORK"]

# Every principal in tenant `acme` may start and read process instances.
# (Creation maps to PROCESS_INSTANCE today, not PROCESS_DEFINITION as in
# Camunda; see security_mapping.rs. Specific resource-ids match nothing yet.)
[[security.authorizations.grants]]
owner-type = "tenant"
owner-id = "acme"
resource-type = "PROCESS_INSTANCE"
resource-ids = ["*"]
permissions = ["CREATE_PROCESS_INSTANCE", "READ"]
```

## Semantics

- A grant applies to a principal when its owner matches: `principal` = the **provider-qualified** principal id; `group` = one of the principal's groups; `tenant` = one of the principal's tenants.
- A request is allowed when some applicable grant has the request's resource type, covers its resource id (`*`/empty covers every id; a grant listing specific ids does not cover a request whose id is unknown at the gate), and includes the action.
- Resource types and permissions use the names of `ResourceType` / `Action` in `server/crates/nano-server-net/src/security/authz.rs` (SCREAMING_SNAKE_CASE). How each REST route and Falcon frame maps onto them is in `server/src/security_mapping.rs`. For example, `GET /v2/topology` and the Falcon upgrade are `READ` on `SYSTEM`.
- `multi-tenancy-checks-enabled = true` is **refused at startup** (`not yet supported`) for now: the route/frame mapping does not yet resolve a request's target tenant, so the check could only pass every request. The kernel already implements it (a resource carrying a tenant is refused unless the principal is a member of that tenant, whatever the grants say); it is enabled once the mapping carries tenants. The engine's [replicated enforcement policy](#replicated-enforcement-policy-adr-0071-rule-4-2827) does not enforce tenants yet either: command authorization supplies no target tenant, so its tenant flag has no effect until target-tenant integration lands. See [the known limitation](README.md#known-limitation-gateway-tenant-checks-3040).
- The mapping does not yet resolve resource ids either, so a grant listing specific `resource-ids` currently matches nothing (fail closed). Use `*`/empty until id resolution lands.
- Loopback callers are principals too: once authorizations are enabled, grant to principal `loopback` explicitly if local tools need access.

## Principal ids are namespaced by provider

A `principal` grant names the provider that authenticated the caller, so the same name from two identity sources is two different principals (no cross-issuer privilege leak):

| Caller | `owner-id` |
|---|---|
| static token named `ci` | `static:ci` |
| basic user `alice` | `basic:alice` |
| OIDC subject/client `alice` from the `[[security.oidc]]` entry named `corp` | `oidc:corp:alice` |
| built-in loopback / anonymous / metrics-exempt caller | `loopback` / `anonymous` / `metrics` |

- An unqualified `principal` owner (e.g. `owner-id = "alice"`) is a **startup error** naming the expected form. An OIDC issuer `name` may not contain `:`.
- The built-in ids (`loopback`, `anonymous`, `metrics`) are reserved: an external identity whose id is one of them (e.g. an OIDC token with `sub = "loopback"`) is **rejected at authentication** (`401`), so it can never pick up the built-in principal's grants.
- `group` and `tenant` owners are **deliberately not namespaced**: they are organisation-wide labels shared by every provider, so a `group = "admins"` grant applies to any caller whose groups include `admins`, whichever issuer asserted it. A group or tenant claim is therefore only as trustworthy as the least-trusted provider that emits it: configure `groups-claim` only on `[[security.oidc]]` entries you trust to assert your organisation's group names (OIDC sets no tenants; basic users get theirs from the users file) (pinned by `group_and_tenant_grants_are_shared_across_providers`).

## Implementation

`authorizer.rs` is the collector: it resolves the principal and resource strings into dense inputs. `authorizer_kernel.rs` holds the pure, total decision `decide`, which has unit tests, an equivalence proptest against a string-level reference, and the Kani harness `authorizer_decide_sound_and_complete` (`formal/kani/check.sh authorizer_decide_sound_and_complete`).

## Identity initialization (`[security.initialization]`, ADR 0071, #2701)

Identity entities (users, groups, roles, tenants, mapping rules,
authorizations, memberships) are replicated engine state. On the first start
of a cluster whose identity is empty, the node that writes partition 0
commits Camunda's defaults (tenant `<default>`, roles `admin`,
`readonly-admin`, `connectors`, `app-integrations`, `rpa`, `task-worker`)
plus this section, and distributes them to every partition like a
deployment. Off by default; while off, nothing changes.

```toml
[security.initialization]
enabled = true
admins = ["basic:alice", "oidc:corp:ops"]   # required: else fail closed

[[security.initialization.users]]
username = "demo"
password = "…"            # hashed with argon2id at startup; or password-hash = "$argon2id$…"

[[security.initialization.mapping-rules]]
mapping-rule-id = "eng"
claim-name = "groups"
claim-value = "eng"

[[security.initialization.role-memberships]]
role-id = "task-worker"
member = "mapping-rule:eng"   # or group:<id>, or a provider-qualified principal
```

If `admins` is empty, initialization is refused: nothing is committed, the
error names the missing binding, and the gateway grants above stay in force.

The same pass migrates today's surfaces: basic users become users
keyed by the bare `<name>` (TOML `basic:<name>` maps to it; same argon2id hash) with their group and tenant
memberships; static tokens' groups and tenants become `CLIENT` memberships of
`static:<name>`; `principal` owners map to `USER` (`basic:<name>` becomes `<name>`), `CLIENT`
(`static:`) or both (`oidc:`). Grants with specific `resource-ids` (inert
today) are not migrated as effective authorizations. Actions map as follows
(the single table is `server/src/identity_init.rs::translate`):

| Legacy grant | Camunda authorization |
|---|---|
| `PROCESS_INSTANCE` `CREATE_PROCESS_INSTANCE` / `DELETE_PROCESS_INSTANCE` / `CANCEL_PROCESS_INSTANCE` | `PROCESS_DEFINITION` same |
| `USER_TASK` `READ` | `USER_TASK` `READ` |
| `DECISION` `READ` | `DECISION_DEFINITION` `READ_DECISION_DEFINITION`, `READ_DECISION_INSTANCE`; `DECISION_REQUIREMENTS_DEFINITION` `READ` |
| `DECISION` `EVALUATE` | `DECISION_DEFINITION` `CREATE_DECISION_INSTANCE`; `EXPRESSION` `EVALUATE` |
| `MESSAGE` `CORRELATE` / `READ` | `MESSAGE` `CREATE` / `READ` |
| `DEPLOYMENT` `CREATE` | `RESOURCE` `CREATE` |
| `RESOURCE` `READ` | `RESOURCE` `READ` |
| `RESOURCE` `DELETE` | `RESOURCE` `DELETE_RESOURCE`, `DELETE_PROCESS`, `DELETE_DRD`, `DELETE_FORM` |
| `DOCUMENT` `CREATE` / `READ` / `DELETE` | `DOCUMENT` same |
| `AUDIT_LOG` `READ` | same |
| `SYSTEM` `READ` | `SYSTEM` `READ` + `READ_USAGE_METRIC`, `BACKUP` `READ`, `GLOBAL_LISTENER` `READ_TASK_LISTENER` (every read the gateway routes under `SYSTEM`) |
| `TENANT`, `USER`, `GROUP`, `AUTHORIZATION`, `CLUSTER_VARIABLE` CRUD | same |
| `ROLE` CRUD | `ROLE` and `MAPPING_RULE` same (the gateway routes mapping rules under `ROLE`) |
| anything else (`WORK`, `ADMIN`, `CLUSTER_PEER`, `USER_TASK` `UPDATE`, `PROCESS_INSTANCE` `UPDATE_PROCESS_INSTANCE` / `READ` (Camunda's equivalents also permit job, incident and variable operations that need separate grants today), `PROCESS_DEFINITION` `READ` (it also gates form reads and definition statistics, which Camunda gates elsewhere), and aliases no route checks such as `PROCESS_DEFINITION` `CREATE_PROCESS_INSTANCE`, `PROCESS_INSTANCE` `CREATE`, `PROCESS_DEFINITION`/`DECISION` `DELETE`, `MESSAGE` `CREATE`, `DEPLOYMENT` `READ`/`DELETE`, `RESOURCE` `CREATE`) | not migrated: stays a gateway check (logged) |

## Engine authorization check (ADR 0071 §4, #2703)

`engine-core/src/identity/authz.rs` is Camunda's `CslAuthorizationCheck`,
`CslTenantCheck` and `UserTaskAuthorizationCheck` over the replicated identity
state: internal and anonymous callers skip; a caller with no principal is
refused (`No authenticated user or client could be determined for the
request.`) only while authorizations are enabled; then the permission check
(`AuthorizationResourceType` × `PermissionType`, `*` wildcard, specific ids,
8.9 user-task property grants), then the tenant check with the per-command
rejection (`FORBIDDEN` or `NOT_FOUND`). Effective owners follow
`MembershipStateAdapter`: the `USER`/`CLIENT` principal, mapping rules matched
against `user_token_claims`, groups (the groups claim when present, else
memberships of the principal and its mapping rules), roles (of the principal,
its groups and its mapping rules); tenants additionally through roles and
groups' roles. The pure kernel is `identity/authz_kernel.rs` (Kani harness
`engine_authz_decide_sound_and_complete`, equivalence proptest
`kernel_path_matches_reference`).

### Per-command enforcement (#2828)

`engine-core/src/engine/command_authz.rs` runs the check for every client
command, before the command is planned (a refused command changes nothing),
whenever the replicated policy below is on. With the policy off (the default)
nothing is checked and behaviour is unchanged. Each command is checked against
the resource it targets:

| Command | Required authorization |
|---|---|
| deploy (process, resources, DRG, forms, generic, bundle) | `RESOURCE` `CREATE` (`*`) |
| delete resource | `RESOURCE` `DELETE_PROCESS` on the BPMN process id; other resources `RESOURCE` `DELETE_RESOURCE` (`*`) |
| create process instance | `PROCESS_DEFINITION` `CREATE_PROCESS_INSTANCE` on the BPMN process id (creation by key: the process the key selects) |
| delete process instance history | `PROCESS_DEFINITION` `DELETE_PROCESS_INSTANCE` on `*` (instance residency is replica-local, so an id-scoped grant cannot be checked deterministically) |
| delete decision instance | `DECISION_DEFINITION` `DELETE_DECISION_INSTANCE` (`*`: decision instances are not engine state) |
| cancel / modify / suspend+resume instance | `PROCESS_DEFINITION` `CANCEL_PROCESS_INSTANCE` / `MODIFY_PROCESS_INSTANCE` / `SUSPEND_PROCESS_INSTANCE` |
| migrate, set variables, resolve incident, every job command | `PROCESS_DEFINITION` `UPDATE_PROCESS_INSTANCE` on the instance's BPMN process id |
| suspend/resume process definition | `PROCESS_DEFINITION` `SUSPEND_PROCESS_DEFINITION` |
| evaluate decision | `DECISION_DEFINITION` `CREATE_DECISION_INSTANCE` on the decision id |
| publish message | `MESSAGE` `CREATE` (`*`) |
| correlate message (`POST /messages/correlation`) | per partition, on what the message matches there: `PROCESS_DEFINITION` `UPDATE_PROCESS_INSTANCE` on each matched subscription's process, else `CREATE_PROCESS_INSTANCE` on each message-start process (a subscription whose instance lives on another partition needs the grant on `*`); nothing matched needs no grant. `MESSAGE` `CREATE` does not authorize a correlation (#3454). While a peer predates this check, a correlation answers `503` whatever the policy (a policy read could race an enforcement change) |
| cluster variable create / update / delete | `CLUSTER_VARIABLE` `CREATE` / `UPDATE` / `DELETE` on the name |
| user task complete | `PROCESS_DEFINITION` `COMPLETE_USER_TASK` or `USER_TASK` `COMPLETE` (by key or property), or the update alternatives |
| user task claim (assign to self) | `CLAIM_USER_TASK` / `USER_TASK` `CLAIM`, or the update alternatives |
| user task assign / unassign / update | `PROCESS_DEFINITION` `UPDATE_USER_TASK` or `USER_TASK` `UPDATE`; self-unassign also `USER_TASK` `CLAIM` (`ASSIGNEE_ONLY`) |
| identity commands | `USER`/`GROUP`/`ROLE`/`TENANT`/`MAPPING_RULE` `CREATE`/`UPDATE`/`DELETE` on the id, `AUTHORIZATION` × op (`*`), membership changes `UPDATE` on the group/role/tenant; Camunda's bare rejection reason |

A command whose target does not exist is not checked; the command answers its
own not-found rejection, as Camunda looks the record up first. That covers an
unknown process id, pinned version or definition key on create, and an unknown
decision id or key on evaluate (#3518). The history cleanup of a
`deleteHistory` resource deletion is authorized by the deletion's own resource
grant: its batch items run as internal work, so the caller needs no
`DELETE_PROCESS_INSTANCE` / `DELETE_DECISION_INSTANCE` grant for them. Engine- and
cluster-generated commands (timers, job expiry, routed and distributed copies,
deployment installs, the identity bootstrap and the policy itself) are never
checked, nor is a command applied without caller claims: the host attaches the
request's claims to every client command (#2700), so a claim-less command is
engine work outside any request scope. A refusal is
`EngineError::AuthorizationRejected`, whose shared ProblemDetail is
`403 FORBIDDEN` (or `404 NOT_FOUND` for a tenant check that hides existence);
the server's `engine_forbidden` layer answers it with HTTP 403 on every
endpoint, whatever response variants the generated handler declares.

### The gateway check once enforcement is effective (#3519)

**Once engine enforcement is effective, the commands the engine authorizes
use the engine grants, and the file grants (`[security.authorizations]`) no
longer apply to them.** Until then the gateway checks every command against
the file grants exactly as before; nothing changes while enforcement is off,
and file grants are not copied into the engine.

The gateway leaves a command to the engine only when all of these hold (one
decision, `engine_enforcement::engine_decides_command`, used by REST and by
each Falcon frame alike):

- enforcement is *effective*, not merely requested: this node has read the
  policy in force from its own applied replica of **every** partition of the
  cluster (a command may be forwarded to any of them). A partition this node
  does not host, or cannot read, is unknown, so a node that hosts only some
  partitions keeps the gateway check. Every cluster peer must also advertise
  caller retention (`authz-caller-retention-v1`): an older leader may strip a
  forwarded command's caller, which would leave it unchecked, so a
  mixed-version cluster keeps the gateway check, and once the flag latches
  this node refuses links to a peer without it. The flag only latches on, as
  the policy only rolls forward, so there is no moment, during a rolling
  upgrade or while enforcement is being switched on, when neither layer checks;
- the caller has engine caller claims (a cluster peer, the metrics-exempt or
  an exempt caller has none, and a command without claims is not checked by
  the engine);
- the request is a command the engine checks with the caller
  (`server/src/security_mapping.rs`, `ENGINE_CHECKED_REST` and
  `falcon_engine_checked`): process instance create / cancel / delete /
  migrate / modify / suspend / resume (by key), element-instance variables,
  incident resolution, message publish and correlate, decision evaluation,
  conditional evaluation.

Deploy, resource deletion, job complete / fail / throw error / update, user
task complete / assign / unassign / update and decision instance deletion are
checked by the engine too, but keep the gateway check: their adapters do not
yet carry the engine's refusal through as a 403, so delegating them would turn
a denial into a 400 or 500.

These keep the gateway check even when enforcement is effective, because the
engine does not authorize them with the caller: job activation (and Falcon job
subscriptions and credits), signal broadcast, the filter-based batch
operations (`/process-instances/cancellation`, `/migration`, `/modification`,
`/suspension`, `/resumption`, `/deletion`, `/incident-resolution`, and
`/process-definitions/suspension` / `/resumption`), per-instance incident
resolution (`/process-instances/{key}/incident-resolution`), business-id
assignment, ad-hoc activation, agents, documents, batch-operation control,
cluster variables and identity administration. The console, cluster-peer,
Falcon session-upgrade and every read and search check are never skipped.

### Read filtering of searches and gets (#2704)

With the enforcement policy on, the top-level searches and gets of each
family below return only what the caller may read, as Camunda's search client applies its authorized-ids filter.
The decision is the engine's (`engine-core/src/identity/read_scope.rs`), over
the same replicated identity state and policy as the command check; the server
maps each read family to its permission once (`server/src/read_authz.rs`).
The instance-keyed reads take the same scope and `403` as the instance get:
sequence flows, element and wait-state statistics, the call hierarchy (which
stops at the first ancestor the caller cannot read), element-instance incident
searches, and a definition's element statistics (`READ_PROCESS_INSTANCE` on
its process). A user task's form takes the user-task scope of the task get.
Each taken sequence flow is authorized by the process it was taken under,
as Camunda filters on the flow row's own process id, rather than by the
instance's current process: after a migration from `A` to `B`, a reader of
`B` only does not see the flows taken under `A`, a reader of `A` only still
does, and flows taken after the migration are visible to a reader of `B`.
A migration re-stamps only the flows on which a token is still parked at
an open parallel or inclusive join: as Zeebe re-takes those flows under the
target process, they move to the target, so after a migration from `A` to
`B` a reader of `B` sees them and a reader of `A` only does not
(https://github.com/nanobpm/nano-bpm/issues/4207).

**Limit: only exactly known waiting flows are re-stamped.** The read model
(from schema 57) re-stamps a flow only when it saw the flow's token arrive at
the join, with the flow scope of the join, and saw everything that happened
to that join since. When it cannot tell which tokens of a join still wait, it
forgets the join's tokens instead of guessing. That happens:

- on a legacy join event that names no flow scope, or a legacy migration that
  merged an element's joins across scopes;
- on an arrival over a flow whose taking the read model did not record by flow
  id: a legacy event, or a flow defined without an id, names only its
  endpoints, which the target process may not have;
- when the read model skipped events, for example when it was below the
  compaction floor (a flow replayed from the journal tail is not tracked
  either);
- after a reseed or an adopted engine snapshot, for every join whose tokens do
  not match the engine's one to one, or whose instance the snapshot omits.

Such a flow is not re-stamped: it stays readable under the process it was
taken under, and a reader of the target process only does not see it. A flow
whose token was already consumed is never re-stamped, because that would
change who can read it.

A flow whose origin is unknown (taken before read-model schema 52, or
replayed from a journal tail that cannot name its process) is shown only to a
caller who may read every process.

Aggregate statistics (#4136) count only what the caller may read, and answer
zeros or an empty list, not `403`, without a grant. A thrown job error whose
process is unknown is counted only for a caller who may read every process. An
agent instance's history takes the scope of the agent's get, and a user task's
audit entries take the user-task scope of the task get. A restricted
process-instance search still loads every instance before filtering
(https://github.com/nanobpm/nano-bpm/issues/4121).

| Read family | Permission needed |
|---|---|
| Process instances, variables, incidents, jobs, element instances and their wait states, agent instances and their history, message subscriptions (open and correlated), process-instance, incident and message-subscription statistics, job error statistics | `PROCESS_DEFINITION` `READ_PROCESS_INSTANCE` on the BPMN process id |
| Process definitions (and their XML and start form) | `PROCESS_DEFINITION` `READ_PROCESS_DEFINITION` |
| User tasks | `PROCESS_DEFINITION` `READ_USER_TASK`, or `USER_TASK` `READ` on the task key or by property (`assignee`, `candidateUsers`, `candidateGroups`) |
| Decision definitions (and their XML) | `DECISION_DEFINITION` `READ_DECISION_DEFINITION` on the decision id |
| Decision instances | `DECISION_DEFINITION` `READ_DECISION_INSTANCE` on the decision id |
| Job metrics (global, by type, by worker, time series) | `SYSTEM` `READ_JOB_METRIC` |
| Audit logs | `AUDIT_LOG` `READ` on the category (`ADMIN`, `DEPLOYED_RESOURCES`, `USER_TASKS`) |
| Batch operations and their items | `BATCH` `READ` on the batch operation key |
| Forms by key | `RESOURCE` `READ` on the form id |

- **Searches** restrict rows inside the query, before sorting and paging, so
  `totalItems` and pages count only visible rows. Jobs push the restriction
  into SQL as an `IN` predicate on `processDefinitionId`; agent instances,
  message subscriptions and audit logs add it to the request's own filter, so
  every read path applies it; the other families
  apply it in the match over the candidate rows (a restricted caller skips
  the query-layer fast path, which has no restriction predicate). With
  enforcement off, or a wildcard grant, every read is unchanged and keeps the
  fast path.
- **Open message subscriptions across partitions (accepted limit).** In a
  multi-partition cluster, a message subscription can be held on another
  partition than its process instance. The two partitions commit independently,
  so after a migration the process known for the instance can be out of date.
  A caller limited to certain processes therefore never sees such an open
  subscription, and it is not counted, so they may see fewer rows and lower
  counts. Rows held on the instance's own partition, and callers who may read
  every process, are unaffected.
- **Correlated messages across partitions.** A correlation is read under the
  process its instance ran when it consumed the message, also after a
  migration, and wherever the row is held
  (https://github.com/nanobpm/nano-bpm/issues/4692). A row held on another
  partition than its instance gets that process, with the key and version of
  its definition, from the instance's partition in the background, every `NANOBPMN_CORRELATION_ATTRIBUTION_INTERVAL_SECS`
  seconds (default `5`, `0` disables), and in the read models a node keeps as a
  voter. Rows from before an upgrade are included if their process was recorded
  at the time. Rows that cannot be
  filled yet do not delay newer ones. Until then, a caller limited to certain processes does not see the
  row and it is not counted. If another node owns the instance's partition, that node
  is asked (https://github.com/nanobpm/nano-bpm/issues/5302), so the row also
  waits while that node cannot be reached or runs a release that cannot answer.
  Such a row is shown from what it records, also after the history of its
  instance was deleted on the other node
  (see [history retention](../history-retention.md#archived-correlation-history-gc)).
  The row stays hidden, on whichever partition it is
  held, for a correlation whose process was never recorded (stored before read-model
  schema 23, or not known after a recovery) or whose process definition
  was deleted before the row was filled, unless the instance still runs it, or if the instance's
  partition lost the end of its journal and nothing shows that the recorded
  process is from before the loss. A filled row keeps
  its process when the definition is deleted later, also in the archive.
  **Accepted limit:** a correlation stored before read-model schema 23 has no
  recorded process, so after an upgrade it stays hidden for good from a caller
  limited to certain processes, also once its instance has ended. The process is
  not inferred from the instance's other rows, because they do not prove that the
  instance consumed the message. Callers who may read every process still see it.
- **Message wait states across partitions (accepted limit).** The wait-state
  search and statistics take the process and element of a message wait from the
  partition that holds its instance. If that partition holds no such element
  instance, or no partition on the answering node holds the instance, the wait
  is hidden from a caller limited to certain processes and not counted. If it
  does hold the element instance, the wait is shown under the process recorded
  there. Until that partition has applied a migration, this is the source
  process, so a caller who may read only the source process can briefly see the
  message name and correlation key of a wait opened under the target process.
- **Gets** of a row the caller cannot read answer `403` with Camunda's
  `Unauthorized to perform operation '<PERMISSION>' on resource '<TYPE>'`
  detail, as Camunda does (`ResourceAccessDeniedException`). A row forwarded
  from a peer is checked on the gateway the same way.

### Replicated enforcement policy (ADR 0071 rule 4, #2827)

Whether the engine enforces authorizations and tenant checks is cluster state,
not node config: `IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy)`
is written on partition 0 and recorded as
`IdentityRecord::EnforcementPolicySet`, which every partition installs in its
own log like other identity records and folds into `IdentityState::enforcement`.

- **Off by default.** A fresh or pre-#2827 state decodes with both flags off,
  and the field is omitted from snapshots while off.
- **Roll forward only.** A request that would switch off a flag that is on is
  rejected `INVALID_STATE`; requesting the policy already in force emits
  nothing. Folding is a per-flag OR, so a late copy or a whole-state sync can
  never switch a check off. A reconcile seed carries the policy as its own
  `EnforcementPolicySet` record after the `Synced` state
  (`IdentityState::sync_records`), never as a field a previous binary would
  silently drop.
- **Versioned through `CLUSTER_VERSION`, in two steps (#3455, #3597).** The
  policy command needs every voter to advertise `authz-enforcement-policy-v2`
  (a binary that enforces the policy per command, #2828: v0.24.1 and later;
  v0.21-v0.24.0 advertise only `-v1`, so they block it). This binary
  advertises `-v2`, `-v3` and `authz-enforcement-policy-fence-v1`. Until the
  downgrade fence, a policy-bearing
  entry (`Command::carries_enforcement_policy`) keeps the stamp v0.24.1
  reads, snapshots keep format 8 (`policy_control`, or 9 with identity
  revisions), and peers need only `-v2`, so an enforcing v0.24.1 cluster rolls
  node by node.
- **Downgrade fence.** Once the policy is in force and every voter advertises
  the fence capability `authz-enforcement-policy-fence-v1` (which implies
  `-v3`; `-v3` alone covers only the stamp-17 and format-12 formats: a #3455
  release reads stamp 17 but cannot decode the fence, so fenced commands and
  state require the fence capability), the
  leader commits `Command::FenceEnforcementPolicy`
  (`Event::EnforcementPolicyFenced`, sticky `State::enforcement_policy_fenced`;
  a single node records it inline). After the fence, policy-bearing entries
  are stamped `CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2` (17), decided by
  the leader from the applied fence state rather than peer readiness;
  snapshots are written at `SNAPSHOT_FORMAT_VERSION` 12
  (`enforcement_control`), and every peer must advertise the fence
  capability. Earlier releases refuse stamp 17 and
  format 12, and their replay fallback refuses the fence record, so the fence
  holds after compaction. The host re-derives the peer requirement from the
  engine after a snapshot-only restart, so a fenced snapshot is never sent to
  an older peer.
  Install chunk sizing charges the policy stamp to the records that carry it.

The per-command checks above read this policy; the setting below is the one
way an operator turns it on.

### Turning engine enforcement on (`[security.engine-enforcement]`, #4083)

```toml
[security.engine-enforcement]
enabled = true
```

or `NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT=true` (the environment variable
overrides the key; `true`/`false`, also `1`/`0`, `yes`/`no`, `on`/`off`; any
other value refuses to start). It is separate from
`[security.authorizations] enabled`, which controls the gateway check only.

- **Unset (the default): nothing changes**, on fresh or existing data. An
  upgrade alone never switches enforcement on.
- **`true`:** at start-up the node that writes partition 0 submits
  `SetEnforcementPolicy` with authorizations on (other flags already on are
  kept), retrying every few seconds until it commits. Every node runs the
  reconcile, so a leader change or a restart hands it over; once the policy is
  in force it is a no-op. During a mixed-version rolling upgrade the
  rolling-upgrade gate (#3958) refuses the command with a retryable `503`
  until every peer supports it (the guarded form also needs every peer to
  advertise `authz-enforcement-policy-guard-v1`): start-up waits and retries,
  it does not fail.
- **It cannot be undone.** The policy only rolls forward. Setting `false` on a
  cluster that already enforces logs an error saying the policy cannot be
  switched off, and enforcement stays on.
- **It refuses to lock everyone out.** It is not enabled while no principal
  would hold every `AUTHORIZATION` permission on `*` (directly, or through a
  role it is a member of, a group or a mapping rule, as the built-in `admin`
  role grants): the node logs an error and re-checks, so enforcement switches
  on as soon as an administrator exists. A single-user deployment stays
  possible: make that one user the administrator. The engine itself
  re-checks this when it applies the guarded command (#4091), on the state it
  applies it to, so an administrator revoked between the node's check and the
  command cannot leave enforcement on with nobody to administer it: the
  command is rejected and the node keeps re-checking.
- Tenant checks are not switched on: command checks supply no target tenant
  yet.

#### The window before enforcement takes effect (#4092)

Setting `enabled = true` asks for enforcement; it does not put it in force.
Until the policy has committed on partition 0 **and** reached a partition,
that partition does not check commands, which is how it behaves with the
setting off. Every client write accepted in that window runs unchecked. The
window can be long: it lasts while no administrator exists (the reconcile
refuses and re-checks), and during a rolling upgrade while an older peer
does not support the policy.

**Confirming enforcement is in force.** Each node's `/metrics` reports:

| Gauge | Meaning |
|---|---|
| `nanobpm_engine_enforcement_requested` | The setting on this node: `-1` unset, `0` false, `1` true. |
| `nanobpm_engine_enforcement_effective` | `1` once the policy is in force on every partition this node hosts. |
| `nanobpm_engine_enforcement_strict` | `1` when strict mode is on. |

Enforcement is in force cluster-wide when every node reports
`nanobpm_engine_enforcement_effective 1`. Requested `1` with effective `0` is
the window above; the node log says why (`refusing to enable engine
authorization enforcement: no principal would hold every AUTHORIZATION
permission`, or `not reconciled yet; retrying` while a peer is upgraded).
A node that hosts no partition never reports effective.

**Strict mode (optional, off by default).** To refuse writes rather than run
them unchecked:

```toml
[security.engine-enforcement]
enabled = true
strict = true
```

or `NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT_STRICT=true` (needs
`enabled = true`; otherwise the node refuses to start). While the policy is
not in force on every partition the node hosts, the node refuses ordinary
client writes, REST and Falcon, with a retryable `503` (`Retry-After`). These
still pass, so enforcement can always be switched on:

- identity set-up: users and authentication, roles and mapping rules,
  groups, tenants and authorizations (create the administrator this way);
- reads, including `POST …/search` queries;
- operator actions on the node (`/v2/clock`, backups, …) and the console;
- intra-cluster traffic (`/cluster`, the cluster Falcon channel) and
  engine-generated work.

Once the node observes the policy in force it admits writes for good: the
policy only rolls forward.

**Before enabling it:**

1. Make sure identity is initialized with at least one administrator
   (`[security.initialization] enabled = true` with `admins = [...]`, or a
   member added to the `admin` role through the `/v2` API).
2. Grant every other principal (users, clients, groups, mapping rules) the
   permissions its commands need (table above): once enabled, a client
   command without a matching grant is refused `403`.
3. Check that every node runs a release that supports the policy.
4. Set the key (or variable) on every node and restart them. The policy is
   cluster state, so after it commits the setting on other nodes no longer
   matters; keep it set so a restart reports any mismatch.

## Upgrading an enforcing cluster from v0.29.0 (#3519)

On a multi-node cluster that already enforces engine grants, a member still
running v0.29.0 that leads a partition can skip the engine check for a
command while another member is restarting or not yet linked: that release
drops the caller from the replicated batch in that state, so its engine has
no caller to check. The gateway check on the member that received the
request still applies. This behaviour is in the released v0.29.0 binary and
cannot be changed from a newer one. Partitions led by a member on the new
version keep the caller and check it.

The exposure ends once every node runs the new version. Until then:

- finish the rolling upgrade promptly, one member after another, without
  leaving members on v0.29.0 longer than needed;
- keep the gateway file grants (`[security.authorizations]`) no wider than the
  engine grants until the roll is done, so the gateway check refuses what the
  engine would refuse.
