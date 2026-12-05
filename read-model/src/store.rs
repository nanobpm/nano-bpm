//! The SQLite-backed read model (the query side of a CQRS split).
//!
//! Camunda 8 keeps the broker's execution state separate from the data Operate
//! and the Query API read: an exporter streams the record log into an external
//! store, and reads are served from there, eventually consistent. This module is
//! that store for nanobpmn. The engine's hot [`crate::journal::Journal`] holds
//! only *live* execution state (completed instances are evicted once exported);
//! every `search*`/`get*` query is answered from here instead.
//!
//! The store is a pure projection of the engine's event stream: each event is
//! upserted into denormalized tables (so a row already carries the
//! process-definition identity a result needs, with no cross-table joins at read
//! time). Because it is fully derived, it can always be rebuilt by replaying the
//! journal — the journal remains the single source of truth. A persisted
//! `exported_position` lets a warm restart skip rows it already holds; if the
//! database is missing, stale, or a schema mismatch, it is recreated and
//! rebuilt from scratch.
//!
//! A non-persistent (`:memory:`) store backs the engine's in-memory mode so
//! reads still work while nothing is persisted.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use nanobpmn_engine_core::{
    AgentHistoryCommitStatus, AgentHistoryContent, AgentHistoryContentType, AgentHistoryRecord,
    AgentHistoryRole, AgentInstance, AgentInstanceStatus, Event, IncidentKind, IncidentState,
    JobKind, JobState, Key, LOCAL_MASK, ListenerEventType, ProcessInstanceState,
    TaskListenerEventType, UserTaskState, Value, partition_of,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::backend;

/// Monotonic read-model schema version, recorded in `meta(schema_version)`.
///
/// **Bump this by one whenever [`SCHEMA`] changes** (the CI drift guard
/// `schema_edit_requires_version_bump` fails the build if you forget). It lets an
/// already-current database short-circuit the additive reconcile on open, and it
/// is the monotonic ladder the issue #831 fix is built around.
const SCHEMA_VERSION: i64 = 30;
/// The schema version whose migration re-keys every `variables` row into the
/// partition-encoded, content-derived key space ([`derive_variable_key`],
/// #1939). Earlier versions minted `variables.key` from a per-store SQLite
/// AUTOINCREMENT counter, which collides across the gateway's shards.
const VARIABLE_KEY_SCHEMA_VERSION: i64 = 22;
/// The schema version that introduced `event_waits`.
const EVENT_WAITS_SCHEMA_VERSION: i64 = 9;
/// `meta` key flagging that `event_waits` awaits an engine-state backfill.
const EVENT_WAITS_BACKFILL_KEY: &str = "event_waits_backfill_pending";
/// The schema version that introduced the job replay-identity floor
/// (`jobs.last_event_identity_ms`, #1344). A database migrated across it
/// receives the column as `0`, so its rows need the floor backfilled from the
/// best instant the migrated row already carries (see
/// [`ReadStore::ensure_schema_on`]).
const JOB_REPLAY_FLOOR_SCHEMA_VERSION: i64 = 12;
/// The schema version that introduced the durable per-event job replay
/// identity (`jobs.last_event_position`, #1347). A database migrated across it
/// receives the column as `0`; every existing row already reflects every event
/// below `exported_position`, so the migration backfills the column to that
/// cursor (see [`ReadStore::ensure_schema_on`]).
const JOB_EVENT_POSITION_SCHEMA_VERSION: i64 = 13;
/// The schema version whose migration normalizes legacy terminal job rows to
/// the single backward-clock policy (#1494, `bounded_creation`): a terminal
/// row projected before the policy can carry `created_at_ms > end_ms` (a
/// backward clock adjustment or a legacy batch-time creation fallback), which
/// a clean reseed would resolve to `created_at_ms == end_ms`. The migration
/// bounds those rows in place so a warm upgrade converges with a reseed
/// without replaying the journal (see [`ReadStore::ensure_schema_on`]).
const JOB_TERMINAL_CREATION_BOUND_SCHEMA_VERSION: i64 = 14;
/// The schema version that introduced `message_start_subscriptions` (the
/// definition-scoped message start event subscriptions carrying the MCP tool
/// metadata, #1499). A database migrated across it starts with the table empty
/// while the warm cursor keeps the already-deployed subscriptions' creation
/// events below it, so the migration flags an engine-state backfill
/// ([`MESSAGE_START_SUBSCRIPTIONS_BACKFILL_KEY`]).
const MESSAGE_START_SUBSCRIPTIONS_SCHEMA_VERSION: i64 = 15;
/// The schema version that introduced the durable replay identity of a
/// message start subscription (`message_start_subscriptions.last_event_position`).
/// A database migrated across it receives `0`; every existing row already
/// reflects every event below the warm cursor, so the migration stamps it.
const MESSAGE_START_POSITION_SCHEMA_VERSION: i64 = 16;
/// The schema version that introduced the durable replay identity of an open
/// message wait (`message_subscriptions.last_event_position`, #2037). A
/// database migrated across it receives `0`; every existing row already
/// reflects every event below the warm cursor, so the migration stamps it.
const MESSAGE_SUBSCRIPTION_POSITION_SCHEMA_VERSION: i64 = 21;
/// The schema version that added the per-key `decision_requirements_versions`
/// / `decision_definition_versions` tables (#1954). Older stores are
/// backfilled from their latest-by-id rows, and flagged for an additive
/// backfill of every retained version from the engine snapshot
/// ([`DEFINITION_VERSIONS_BACKFILL_KEY`]): the latest-by-id rows are the only
/// versions an older store kept, but the engine retains every version, so only
/// the engine can restore an older retained DRG/decision version. The backfill
/// touches nothing but the two version tables, so no projected history
/// (evaluations, completed elements, terminal instances) is reset.
const DECISION_VERSIONS_SCHEMA_VERSION: i64 = 29;
/// The schema version that added `deleted_resources`, the read model's
/// persisted deletion tombstones (#2278). A store migrated across it has
/// already projected its deletions without tombstones, so the migration flags
/// a post-catch-up reconciliation from the engine snapshot
/// ([`DELETION_RECONCILE_KEY`]).
const DELETION_TOMBSTONES_SCHEMA_VERSION: i64 = 30;
/// `meta` key flagging that this store's DRG/decision version tables await an
/// additive backfill from the boot engine snapshot before it resumes
/// projecting (an upgrade boundary, #1954: see
/// [`DECISION_VERSIONS_SCHEMA_VERSION`] and
/// [`ReadStore::backfill_retained_definition_versions`]). The backfill clears
/// it; so does a reset's schema rebuild (a reseed projects every version).
const DEFINITION_VERSIONS_BACKFILL_KEY: &str = "definition_versions_backfill_pending";
/// `meta` key flagging that this store, migrated across
/// [`DELETION_TOMBSTONES_SCHEMA_VERSION`], must reconcile the engine's
/// deletions (remove resurrected rows, record tombstones) once its journal
/// catch-up has finished (#2278). It is deliberately separate from
/// [`DEFINITION_VERSIONS_BACKFILL_KEY`]: that backfill runs BEFORE the pending
/// journal suffix replays, but the engine `state` already reflects that
/// suffix, so applying its deletions early could remove a row a replayed
/// event still needs (e.g. a `ProcessInstanceMigrated` target deleted later
/// in the suffix). See [`ReadStore::reconcile_engine_deletions`].
const DELETION_RECONCILE_KEY: &str = "deletion_reconcile_pending";
/// `meta` key flagging that `message_start_subscriptions` awaits an
/// engine-state backfill (see [`ReadStore::backfill_pending_event_waits`]).
const MESSAGE_START_SUBSCRIPTIONS_BACKFILL_KEY: &str =
    "message_start_subscriptions_backfill_pending";

/// The content fingerprint of [`SCHEMA`] as of the current [`SCHEMA_VERSION`].
///
/// This is **only** a CI/test drift assertion — the guard test
/// `schema_edit_requires_version_bump` asserts `schema_fingerprint()` still
/// equals this constant, so any edit to `SCHEMA` fails the build until the author
/// bumps [`SCHEMA_VERSION`] and refreshes this value. It is **never** a runtime
/// wipe trigger (that destructive behaviour was the root cause of issue #831).
#[cfg(test)]
const SCHEMA_FINGERPRINT: i64 = 7168282833725572661;

/// The read model is a SQLite projection of the engine's event stream. Its
/// on-disk schema used to be identified by a content fingerprint of [`SCHEMA`],
/// and **any** edit to `SCHEMA` (even a purely additive column) made
/// [`ReadStore::ensure_schema`] DROP every table and recreate from scratch on the
/// next open. That was the root cause of issue #831: once the journal has
/// compacted (the steady state), a wiped read model sits below the compaction
/// floor, so the #732 boot recovery can only reproject *live* instances from the
/// engine snapshot — every completed/terminal instance, which lived **only** in
/// the read model, is silently and unrecoverably lost. It recurred on every
/// schema-changing release.
///
/// The schema now evolves via **non-destructive additive migration**
/// ([`ReadStore::reconcile_to_schema`]): on open the live database is brought
/// *up to* [`SCHEMA`] by adding any missing tables, columns and indexes
/// (`CREATE TABLE`, `ALTER TABLE ADD COLUMN`, `CREATE INDEX`) — **existing rows
/// are never dropped**. The target shape is *derived* from `SCHEMA` itself
/// (introspected from a throwaway in-memory database built from it), so there is
/// no hand-maintained migration ladder to drift out of sync: adding a column or
/// table to `SCHEMA` *is* the migration. Destructive rebuild is reserved for the
/// explicit [`ReadStore::reset`] path (a corrupt/truncated journal forcing a full
/// replay), where a reprojection restores the data anyway.
fn schema_fingerprint() -> i64 {
    fnv1a_64(SCHEMA.as_bytes())
}

/// FNV-1a (64-bit). Split out from [`schema_fingerprint`] so the hash itself is
/// unit-testable against known vectors and can't silently change behaviour.
fn fnv1a_64(bytes: &[u8]) -> i64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash as i64
}

/// The `(table, instance-key column)` pairs cleared by
/// [`Event::ProcessInstanceHistoryDeleted`] (#1948) for the instance and every
/// descendant (call-activity child) instance. `process_instances` is last: the
/// descendant walk reads it. `history_deletion_covers_every_instance_scoped_table`
/// pins this list to [`SCHEMA`] so a new instance-scoped table cannot be left
/// behind.
const PROCESS_INSTANCE_HISTORY_TABLES: &[(&str, &str)] = &[
    ("element_instances", "instance_key"),
    ("variables", "instance_key"),
    ("jobs", "instance_key"),
    ("incidents", "instance_key"),
    ("user_tasks", "instance_key"),
    ("decision_instances", "instance_key"),
    ("message_subscriptions", "instance_key"),
    ("event_waits", "instance_key"),
    ("correlated_message_subscriptions", "instance_key"),
    ("paced_message_correlations", "instance_key"),
    ("message_correlation_definitions", "instance_key"),
    ("agent_history", "process_instance_key"),
    ("agent_instances", "process_instance_key"),
    ("process_instances", "key"),
];

pub(crate) const SCHEMA: &str = "
CREATE TABLE process_definitions (
    key        INTEGER PRIMARY KEY,
    process_id TEXT NOT NULL,
    version    INTEGER NOT NULL,
    name       TEXT,
    xml        TEXT NOT NULL DEFAULT '',
    start_form_id TEXT,
    -- 1 while the version is suspended (Camunda 8.11 definition suspension,
    -- #2177): projected from ProcessDefinitionSuspensionChanged.
    suspended  INTEGER NOT NULL DEFAULT 0,
    -- Journal position of the last projected ProcessDefinitionSuspensionChanged
    -- (#1347-style replay identity): a transition applies iff its position is
    -- STRICTLY greater, so an overlapping-prefix replay of an older suspend
    -- never reverses a newer resume (or vice versa). `0` = none yet.
    suspension_position INTEGER NOT NULL DEFAULT 0,
    -- The event's per-version monotonic suspension revision (#2177): a
    -- revisioned transition applies iff STRICTLY newer, so a reordered or
    -- re-seeded older transition never undoes a newer one. Pre-revision
    -- records (revision 0) fall back to the position guard, only while no
    -- revisioned transition has been projected (the upgrade boundary).
    suspension_revision INTEGER NOT NULL DEFAULT 0
);
-- UNIQUE enforces one row per (process_id, version) so a redeploy of the same
-- version can never create ambiguous \"latest version per id\" rows, and the
-- index also backs the MAX(version)/ORDER BY lookups below.
CREATE UNIQUE INDEX idx_process_definitions_id_version
    ON process_definitions(process_id, version);
CREATE TABLE process_instances (
    key                    INTEGER PRIMARY KEY,
    process_id             TEXT NOT NULL,
    process_definition_id  TEXT NOT NULL,
    process_definition_key TEXT NOT NULL,
    version                INTEGER NOT NULL,
    state                  INTEGER NOT NULL,
    start_date_ms          INTEGER NOT NULL,
    has_incident           INTEGER NOT NULL,
    tags                   TEXT NOT NULL,
    business_id            TEXT,
    parent_process_instance_key INTEGER,
    parent_element_instance_key INTEGER,
    suspended_date_ms INTEGER
);
-- Backs the call-activity descendant walk of history deletion (#1948).
CREATE INDEX idx_process_instances_parent ON process_instances(parent_process_instance_key);
-- Backs the processDefinitionKey search pushdown (#1890).
CREATE INDEX idx_process_instances_definition ON process_instances(process_definition_key);
-- Partial index over suspended instances only (#2186): the `isSuspended`
-- user-task search and `suspended_process_instance_keys` read it instead of
-- scanning every instance.
CREATE INDEX idx_process_instances_suspended ON process_instances(suspended_date_ms)
    WHERE suspended_date_ms IS NOT NULL;
CREATE TABLE jobs (
    business_id            TEXT,
    key                    INTEGER PRIMARY KEY,
    instance_key           INTEGER NOT NULL,
    element_instance_key   INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    job_type               TEXT NOT NULL,
    state                  INTEGER NOT NULL,
    retries                INTEGER NOT NULL,
    worker                 TEXT,
    deadline_ms            INTEGER,
    process_definition_id  TEXT NOT NULL,
    process_definition_key TEXT NOT NULL,
    job_kind               INTEGER NOT NULL DEFAULT 0,
    listener_event_type    INTEGER NOT NULL DEFAULT 0,
    created_at_ms          INTEGER NOT NULL DEFAULT 0,
    -- Job timing for the Camunda-parity read model (#1344). `last_update_ms` is
    -- the record-timestamp of the most recent projected job event (CREATED and
    -- every subsequent FAILED / TIMED_OUT / RETRIES_UPDATED / TIMEOUT_UPDATED /
    -- ERROR_THROWN / COMPLETED / CANCELED — activation is NOT projected, matching
    -- Camunda). `end_ms` is the record-timestamp of the active→terminal
    -- COMPLETED / CANCELED transition only (failures, timeouts and errors leave it
    -- NULL). Both are NULL for rows migrated from a pre-#1344 database.
    last_update_ms         INTEGER,
    end_ms                 INTEGER,
    -- Replay identity of the last projected job event (#1344 overlapping-prefix
    -- idempotency): the engine-carried logical instant of the most recent event
    -- that had one (CREATED's `created_at`, ACTIVATED's `activated_at`), else
    -- `0`. `state` cannot carry this identity — lock expiry, a retryable
    -- failure and incident resolution all RETURN a job to `Created`, so a
    -- state-guarded upsert cannot tell a replayed `JobCreated` from the genuine
    -- one. A replayed prefix re-stamps the SAME identity, never a larger one
    -- (a genuine new event is always later), so the job-CREATION upsert gates
    -- its state/retries/worker/deadline refresh on `created_at >=
    -- COALESCE(last_event_identity_ms, 0)` and ACTIVATED raises the floor —
    -- making a replayed `JobCreated` over a returned-to-`Created` row a no-op
    -- while a genuine later event still applies. `0`/NULL (legacy events and
    -- migrated rows that carry no timestamp) disables the gate, preserving the
    -- prior last-writer-wins behaviour for pre-field journals.
    last_event_identity_ms INTEGER NOT NULL DEFAULT 0,
    -- Durable per-event replay identity (#1347): the absolute, 1-based journal
    -- position (this shard's `exported_position` index) of the most recent job
    -- event projected onto this row. Every job event is applied iff its
    -- position is STRICTLY greater, so an overlapping-prefix replay (same
    -- position) is a total no-op and a genuine event — even one in the same
    -- millisecond as its predecessor — always applies. `0` = no positioned
    -- event yet (a migrated row is backfilled to the cursor it reflects).
    last_event_position INTEGER NOT NULL DEFAULT 0,
    -- Declared read-set (`fetchVariables`) recorded on the durable
    -- `JobActivated` event: the variable names the worker asked for on the most
    -- recent activation that declared a non-empty set. Preserved across a later
    -- fetch-all re-activation (not overwritten by a declaration-free activation).
    -- Engine-native read provenance for reification (issue #986). A JSON array;
    -- '[]' means no durable activation has declared a set (fetch-all / undeclared
    -- reads) or the job has not been activated with a declared set.
    read_set               TEXT NOT NULL DEFAULT '[]',
    lease_token            TEXT,
    -- Zeebe job `errorMessage` / `errorCode` / `hasFailedWithRetriesLeft`
    -- (#1327): the last worker-reported failure/thrown-error message, the last
    -- thrown error code, and whether the last FAILED / ERROR_THROWN left
    -- retries > 0.
    error_message          TEXT,
    error_code             TEXT,
    has_failed_with_retries_left INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE incidents (
    key                    INTEGER PRIMARY KEY,
    instance_key           INTEGER NOT NULL,
    element_instance_key   INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    kind                   INTEGER NOT NULL,
    state                  INTEGER NOT NULL,
    reason                 TEXT NOT NULL,
    job_key                INTEGER,
    created_at_ms          INTEGER NOT NULL,
    process_definition_id  TEXT NOT NULL,
    process_definition_key TEXT NOT NULL
);
CREATE TABLE meta (k TEXT PRIMARY KEY, v INTEGER NOT NULL);
-- A ProcessDefinitionSuspensionChanged projected BEFORE its definition's
-- ProcessDeployed (a live transition overtaking a peer's startup seed, #2177).
-- Retained under the same position/revision guard and merged into
-- process_definitions when the deployment lands, so it is never lost.
CREATE TABLE pending_definition_suspensions (
    key                 INTEGER PRIMARY KEY,
    suspended           INTEGER NOT NULL,
    suspension_position INTEGER NOT NULL,
    suspension_revision INTEGER NOT NULL
);
CREATE TABLE user_tasks (
    business_id            TEXT,
    key                    INTEGER PRIMARY KEY,
    instance_key           INTEGER NOT NULL,
    element_instance_key   INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    state                  INTEGER NOT NULL,
    assignee               TEXT,
    candidate_groups       TEXT NOT NULL DEFAULT '[]',
    candidate_users        TEXT NOT NULL DEFAULT '[]',
    due_date               TEXT,
    follow_up_date         TEXT,
    priority               INTEGER NOT NULL DEFAULT 50,
    created_at_ms          INTEGER NOT NULL,
    process_definition_id  TEXT NOT NULL,
    process_definition_key TEXT NOT NULL,
    process_definition_version INTEGER NOT NULL,
    form_key               INTEGER,
    external_form_reference TEXT
);
CREATE TABLE variables (
    key                    INTEGER PRIMARY KEY,
    instance_key           INTEGER NOT NULL,
    scope_key              INTEGER NOT NULL,
    name                   TEXT NOT NULL,
    value                  TEXT NOT NULL,
    process_definition_id  TEXT NOT NULL,
    process_definition_key TEXT NOT NULL,
    UNIQUE(scope_key, name)
);
-- Pushdown indexes for `POST /v2/variables/search` (#1886): the selective
-- `processInstanceKey` / `name` predicates resolve through these instead of a
-- full table scan. `scope_key` is served by the UNIQUE(scope_key, name) index
-- and `key` by the primary key.
CREATE INDEX idx_variables_instance ON variables(instance_key);
CREATE INDEX idx_variables_name ON variables(name);
CREATE TABLE decision_requirements (
    drg_id        TEXT PRIMARY KEY,
    drg_key       INTEGER NOT NULL,
    name          TEXT NOT NULL,
    version       INTEGER NOT NULL,
    resource_name TEXT NOT NULL DEFAULT '',
    xml           TEXT NOT NULL DEFAULT ''
);
CREATE TABLE decision_definitions (
    decision_id                   TEXT PRIMARY KEY,
    decision_key                  INTEGER NOT NULL,
    name                          TEXT NOT NULL,
    version                       INTEGER NOT NULL,
    decision_requirements_key     INTEGER NOT NULL,
    decision_requirements_id      TEXT NOT NULL,
    decision_requirements_name    TEXT NOT NULL DEFAULT '',
    decision_requirements_version INTEGER NOT NULL DEFAULT 0
);
-- Every deployed DRG / decision version, keyed by its unique key (#1954):
-- the latest-by-id tables above hold one row per id, so deleting the latest
-- version restores the highest remaining one from here.
CREATE TABLE decision_requirements_versions (
    drg_key       INTEGER PRIMARY KEY,
    drg_id        TEXT NOT NULL,
    name          TEXT NOT NULL,
    version       INTEGER NOT NULL,
    resource_name TEXT NOT NULL DEFAULT '',
    xml           TEXT NOT NULL DEFAULT ''
);
-- Deletion tombstones (#2278): every resource key a ResourceDeleted removed.
-- A deploy record for a tombstoned key (an out-of-order durable copy, or a
-- startup seed captured before the deletion) is never projected, mirroring
-- the engine's `state.deleted_resources`. Survives every schema rebuild.
CREATE TABLE deleted_resources (
    resource_key INTEGER PRIMARY KEY
);
CREATE TABLE decision_definition_versions (
    decision_key              INTEGER PRIMARY KEY,
    decision_id               TEXT NOT NULL,
    name                      TEXT NOT NULL,
    version                   INTEGER NOT NULL,
    decision_requirements_key INTEGER NOT NULL
);
CREATE TABLE decision_instances (
    business_id            TEXT,
    eval_instance_key         TEXT PRIMARY KEY,
    decision_evaluation_key   INTEGER NOT NULL,
    idx                       INTEGER NOT NULL,
    decision_id               TEXT NOT NULL,
    decision_key              INTEGER NOT NULL,
    decision_name             TEXT NOT NULL,
    decision_type             TEXT NOT NULL,
    version                   INTEGER NOT NULL,
    decision_requirements_id  TEXT NOT NULL,
    decision_requirements_key INTEGER NOT NULL,
    root_decision_key         INTEGER NOT NULL,
    instance_key              INTEGER NOT NULL,
    element_instance_key      INTEGER NOT NULL,
    process_definition_key    TEXT NOT NULL DEFAULT '',
    state                     TEXT NOT NULL,
    evaluation_failure        TEXT,
    evaluation_date_ms        INTEGER NOT NULL,
    result_json               TEXT NOT NULL,
    inputs_json               TEXT NOT NULL,
    rules_json                TEXT NOT NULL,
    tenant_id                 TEXT NOT NULL
);
CREATE TABLE definition_elements (
    process_definition_key INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    element_type           TEXT NOT NULL,
    element_name           TEXT,
    PRIMARY KEY (process_definition_key, element_id)
);
CREATE TABLE element_instances (
    element_instance_key   INTEGER PRIMARY KEY,
    instance_key           INTEGER NOT NULL,
    process_definition_id  TEXT NOT NULL,
    process_definition_key TEXT NOT NULL,
    element_id             TEXT NOT NULL,
    element_name           TEXT,
    element_type           TEXT NOT NULL,
    state                  INTEGER NOT NULL,
    start_date_ms          INTEGER NOT NULL,
    end_date_ms            INTEGER,
    scope_key              INTEGER NOT NULL DEFAULT 0,
    incident_key           INTEGER,
    has_incident           INTEGER NOT NULL DEFAULT 0,
    tenant_id              TEXT NOT NULL DEFAULT '<default>'
);
CREATE INDEX idx_element_instances_instance ON element_instances(instance_key);
CREATE TABLE message_subscriptions (
    business_id            TEXT,
    subscription_key       INTEGER PRIMARY KEY,
    instance_key           INTEGER NOT NULL,
    element_instance_key   INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    message_name           TEXT NOT NULL,
    correlation_key        TEXT NOT NULL,
    created_at_ms          INTEGER NOT NULL DEFAULT 0,
    non_interrupting       INTEGER NOT NULL DEFAULT 0,
    -- journal position of the newest event the row reflects (its creation, or
    -- the ack that re-pointed it, #2037; a migration stamps the shard cursor):
    -- an event applies only from a strictly later position, so an
    -- overlapping or out-of-order replay never regresses the element.
    last_event_position    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_message_subscriptions_instance ON message_subscriptions(instance_key);
CREATE TABLE message_start_subscriptions (
    message_name           TEXT PRIMARY KEY,
    process_definition_key INTEGER NOT NULL,
    process_id             TEXT NOT NULL,
    start_element_id       TEXT NOT NULL,
    tool_name              TEXT,
    tool_properties        TEXT NOT NULL DEFAULT '{}',
    created_at_ms          INTEGER NOT NULL DEFAULT 0,
    -- journal position of the creation event the row reflects (a seed stamps
    -- the shard cursor): a same-definition replacement applies only from a
    -- strictly later position, so an overlapping replay never regresses it.
    last_event_position    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE event_waits (
    wait_key               INTEGER PRIMARY KEY,
    wait_type              TEXT NOT NULL,
    instance_key           INTEGER NOT NULL,
    element_instance_key   INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    detail                 TEXT NOT NULL,
    due_at_ms              INTEGER,
    non_interrupting       INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_event_waits_instance ON event_waits(instance_key);
CREATE TABLE correlated_message_subscriptions (
    business_id            TEXT,
    message_key            INTEGER NOT NULL,
    subscription_key       INTEGER NOT NULL,
    instance_key           INTEGER NOT NULL,
    element_instance_key   INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    message_name           TEXT NOT NULL,
    correlation_key        TEXT NOT NULL,
    correlation_time_ms    INTEGER NOT NULL,
    partition_id           INTEGER NOT NULL,
    PRIMARY KEY (message_key, subscription_key)
);
CREATE INDEX idx_correlated_message_subscriptions_instance ON correlated_message_subscriptions(instance_key);
-- In-flight ack-paced (#1949) deliveries: the open wait's metadata captured at
-- reservation time, so a consuming acknowledgement still records history after
-- a routed close already dropped the open wait. Removed on a settling ack.
CREATE TABLE paced_message_correlations (
    subscription_key       INTEGER NOT NULL,
    message_key            INTEGER NOT NULL,
    instance_key           INTEGER NOT NULL,
    element_instance_key   INTEGER NOT NULL,
    element_id             TEXT NOT NULL,
    message_name           TEXT NOT NULL,
    correlation_key        TEXT NOT NULL,
    PRIMARY KEY (subscription_key, message_key)
);
CREATE INDEX idx_paced_message_correlations_instance ON paced_message_correlations(instance_key);
-- The process definition an instance was running when it CONSUMED a message
-- (#2045), snapshotted on the instance's own shard from `MessageCorrelated`
-- (local, remote, paced or not) and `MessageStartEventCorrelated`. Keyed like
-- `correlated_message_subscriptions`, whose row may live on another (message)
-- shard; the search joins the two, so a later migration of the instance never
-- re-attributes a past correlation. First write wins (replay-idempotent).
CREATE TABLE message_correlation_definitions (
    message_key            INTEGER NOT NULL,
    subscription_key       INTEGER NOT NULL,
    instance_key           INTEGER NOT NULL,
    process_definition_key TEXT NOT NULL,
    PRIMARY KEY (message_key, subscription_key)
);
CREATE INDEX idx_message_correlation_definitions_instance ON message_correlation_definitions(instance_key);
CREATE TABLE forms (
    form_key      INTEGER PRIMARY KEY,
    form_id       TEXT NOT NULL,
    version       INTEGER NOT NULL,
    schema        TEXT NOT NULL,
    resource_name TEXT NOT NULL DEFAULT '',
    tenant_id     TEXT NOT NULL DEFAULT '<default>'
);
CREATE INDEX idx_forms_id ON forms(form_id);
CREATE TABLE resources (
    resource_key   INTEGER PRIMARY KEY,
    resource_id    TEXT NOT NULL,
    resource_name  TEXT NOT NULL,
    version        INTEGER NOT NULL,
    version_tag    TEXT,
    content        TEXT NOT NULL,
    tenant_id      TEXT NOT NULL DEFAULT '<default>',
    deployment_key INTEGER
);
CREATE INDEX idx_resources_id ON resources(resource_id);
CREATE TABLE agent_instances (
    agent_instance_key         INTEGER PRIMARY KEY,
    agent_definition_key       INTEGER NOT NULL DEFAULT 0,
    element_instance_key       INTEGER NOT NULL,
    element_id                 TEXT NOT NULL,
    process_instance_key       INTEGER NOT NULL,
    root_process_instance_key  INTEGER NOT NULL,
    process_definition_key     INTEGER NOT NULL,
    process_definition_id      TEXT NOT NULL,
    process_definition_version INTEGER NOT NULL DEFAULT 0,
    tenant_id                  TEXT NOT NULL,
    status                     TEXT NOT NULL,
    agent_type                 TEXT NOT NULL,
    model                      TEXT,
    provider                   TEXT,
    system_prompt              TEXT,
    system_prompt_json         TEXT,
    max_tokens                 INTEGER NOT NULL DEFAULT -1,
    max_model_calls            INTEGER NOT NULL DEFAULT -1,
    max_tool_calls             INTEGER NOT NULL DEFAULT -1,
    input_tokens               INTEGER NOT NULL DEFAULT 0,
    output_tokens              INTEGER NOT NULL DEFAULT 0,
    reasoning_token_count      INTEGER NOT NULL DEFAULT 0,
    cache_creation_token_count INTEGER NOT NULL DEFAULT 0,
    cache_read_token_count     INTEGER NOT NULL DEFAULT 0,
    model_calls                INTEGER NOT NULL DEFAULT 0,
    tool_calls                 INTEGER NOT NULL DEFAULT 0,
    job_key                    INTEGER NOT NULL DEFAULT 0,
    tools_json                 TEXT NOT NULL DEFAULT '[]',
    creation_date_ms           INTEGER NOT NULL,
    last_updated_date_ms       INTEGER NOT NULL,
    completion_date_ms         INTEGER,
    process_definition_version_tag TEXT,
    element_instance_keys_json TEXT NOT NULL DEFAULT '[]',
    job_lease                 TEXT NOT NULL DEFAULT ''
);
CREATE INDEX idx_agent_instances_process_instance ON agent_instances(process_instance_key);
CREATE TABLE agent_history (
    agent_history_key          INTEGER PRIMARY KEY,
    agent_instance_key         INTEGER NOT NULL,
    element_instance_key       INTEGER NOT NULL,
    process_instance_key       INTEGER NOT NULL,
    root_process_instance_key  INTEGER NOT NULL,
    process_definition_key     INTEGER NOT NULL,
    process_definition_id      TEXT NOT NULL,
    tenant_id                  TEXT NOT NULL,
    job_key                    INTEGER NOT NULL DEFAULT 0,
    loop_iteration             INTEGER NOT NULL,
    role                       TEXT NOT NULL,
    produced_at_ms             INTEGER NOT NULL,
    content_json               TEXT NOT NULL DEFAULT '[]',
    system_prompt              TEXT,
    system_prompt_json         TEXT,
    tool_calls_json            TEXT NOT NULL DEFAULT '[]',
    input_tokens               INTEGER,
    output_tokens              INTEGER,
    reasoning_token_count      INTEGER,
    cache_creation_token_count INTEGER,
    cache_read_token_count     INTEGER,
    duration_ms                INTEGER,
    history_item_id            TEXT,
    tools_json                 TEXT NOT NULL DEFAULT '[]',
    model                      TEXT,
    provider                   TEXT,
    is_duplicate               INTEGER NOT NULL DEFAULT 0,
    commit_status              TEXT NOT NULL,
    job_lease                  TEXT NOT NULL DEFAULT '',
    limits_json                TEXT,
    metrics_json               TEXT
);
CREATE INDEX idx_agent_history_instance ON agent_history(agent_instance_key);
-- Instance-keyed indexes backing history deletion (#1948): without them each
-- deleted instance full-scans these tables. Pinned by
-- `history_deletion_covers_every_instance_scoped_table`.
CREATE INDEX idx_jobs_instance ON jobs(instance_key);
CREATE INDEX idx_incidents_instance ON incidents(instance_key);
CREATE INDEX idx_user_tasks_instance ON user_tasks(instance_key);
CREATE INDEX idx_decision_instances_instance ON decision_instances(instance_key);
CREATE INDEX idx_agent_history_process_instance ON agent_history(process_instance_key);
";

// --- read-model schema migration (issue #831) ---
//
// The additive-migration machinery below is deliberately *derivation-based*: the
// target shape is introspected from a throwaway in-memory database built from
// [`SCHEMA`], so there is a single source of truth (`SCHEMA`) and no
// hand-maintained migration ladder that could drift out of sync with it.

/// A column as reported by `PRAGMA table_info` — enough to reconstruct a legal
/// `ALTER TABLE ADD COLUMN` for any *additive* column.
struct ColumnShape {
    name: String,
    decl_type: String,
    notnull: bool,
    dflt: Option<String>,
    primary_key: bool,
}

/// The introspected shape of a database: table name -> (create statement, columns
/// in declared order), plus non-auto index name -> create statement.
struct SchemaShape {
    tables: std::collections::BTreeMap<String, (String, Vec<ColumnShape>)>,
    indexes: std::collections::BTreeMap<String, String>,
}

/// Introspects the shape of the database behind `conn` (its user tables, their
/// columns, and their explicit indexes).
fn introspect_shape(conn: &Connection) -> rusqlite::Result<SchemaShape> {
    let mut tables = std::collections::BTreeMap::new();
    let table_meta: Vec<(String, String)> = {
        let mut stmt = conn.prepare(
            "SELECT name, sql FROM sqlite_master \
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (name, create_sql) in table_meta {
        let mut cols = Vec::new();
        let mut stmt = conn.prepare(&format!(
            "PRAGMA table_info(\"{}\")",
            name.replace('"', "\"\"")
        ))?;
        let rows = stmt.query_map([], |r| {
            Ok(ColumnShape {
                name: r.get::<_, String>(1)?,
                decl_type: r.get::<_, String>(2)?,
                notnull: r.get::<_, i64>(3)? != 0,
                dflt: r.get::<_, Option<String>>(4)?,
                primary_key: r.get::<_, i64>(5)? != 0,
            })
        })?;
        for col in rows {
            cols.push(col?);
        }
        tables.insert(name, (create_sql, cols));
    }
    let mut indexes = std::collections::BTreeMap::new();
    {
        // Only indexes with an explicit `sql` (created by a CREATE INDEX
        // statement); auto-indexes backing UNIQUE/PRIMARY KEY have a NULL sql and
        // are recreated implicitly with their table.
        let mut stmt = conn.prepare(
            "SELECT name, sql FROM sqlite_master \
             WHERE type = 'index' AND sql IS NOT NULL AND name NOT LIKE 'sqlite_%'",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        for row in rows {
            let (name, sql) = row?;
            indexes.insert(name, sql);
        }
    }
    Ok(SchemaShape { tables, indexes })
}

/// The introspected shape of [`SCHEMA`], built by executing it into a throwaway
/// in-memory database. This is the migration *target* (single source of truth).
fn target_shape() -> rusqlite::Result<SchemaShape> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch(SCHEMA)?;
    introspect_shape(&conn)
}

/// Non-destructively brings the live database at `conn` up to [`SCHEMA`]: creates
/// any missing table, adds any missing column (`ALTER TABLE ADD COLUMN`), and
/// creates any missing index. Historical numeric lease columns are converted to
/// text without losing their values or any rows. Idempotent: a partially-applied
/// run is completed on the next open.
fn reconcile_to_schema(conn: &Connection) -> rusqlite::Result<()> {
    let target = target_shape()?;
    let live = introspect_shape(conn)?;
    let mut ddl = String::new();
    for (table, (create_sql, target_cols)) in &target.tables {
        match live.tables.get(table) {
            None => {
                // Missing table: create it verbatim from the target statement,
                // preserving UNIQUE / AUTOINCREMENT / PRIMARY KEY that a
                // reconstructed DDL would lose.
                ddl.push_str(create_sql);
                ddl.push_str(";\n");
            }
            Some((_, live_cols)) => {
                let have: std::collections::HashSet<&str> =
                    live_cols.iter().map(|c| c.name.as_str()).collect();
                for col in target_cols {
                    let old = live_cols.iter().find(|old| old.name == col.name);
                    let lease_affinity = matches!(col.name.as_str(), "lease_token" | "job_lease")
                        && col.decl_type == "TEXT"
                        && old.is_some_and(|old| old.decl_type != "TEXT");
                    let nullable_history_metric = table == "agent_history"
                        && col.decl_type == "INTEGER"
                        && !col.notnull
                        && !col.primary_key
                        && old.is_some_and(|old| old.notnull);
                    if lease_affinity || nullable_history_metric {
                        // INTEGER affinity would coerce fresh opaque tokens such as "0007".
                        // Historical metrics also need their NOT NULL constraint relaxed.
                        // Column replacement preserves values and derives the new shape from SCHEMA.
                        let legacy = format!("__nano_legacy_{}", col.name);
                        let cast = if lease_affinity {
                            format!("CAST(\"{legacy}\" AS TEXT)")
                        } else {
                            format!("\"{legacy}\"")
                        };
                        let value = if col.notnull {
                            format!(
                                "COALESCE({cast}, {})",
                                col.dflt.as_deref().unwrap_or_else(|| {
                                    panic!("non-null lease column has a schema default")
                                })
                            )
                        } else {
                            cast
                        };
                        ddl.push_str(&format!(
                            "SAVEPOINT column_shape;\n\
                             ALTER TABLE \"{table}\" RENAME COLUMN \"{}\" TO \"{legacy}\";\n",
                            col.name,
                        ));
                        ddl.push_str(&add_column_ddl(table, col));
                        ddl.push_str(&format!(
                            "\nUPDATE \"{table}\" SET \"{}\" = {value};\n\
                             ALTER TABLE \"{table}\" DROP COLUMN \"{legacy}\";\n\
                             RELEASE column_shape;\n",
                            col.name,
                        ));
                    }
                    if !have.contains(col.name.as_str()) {
                        ddl.push_str(&add_column_ddl(table, col));
                        ddl.push('\n');
                    }
                }
            }
        }
    }
    for (name, create_sql) in &target.indexes {
        if !live.indexes.contains_key(name) {
            ddl.push_str(create_sql);
            ddl.push_str(";\n");
        }
    }
    if !ddl.is_empty() {
        conn.execute_batch(&ddl)?;
    }
    Ok(())
}

/// Builds a legal `ALTER TABLE ADD COLUMN` for an additive column. SQLite
/// requires a NOT NULL column added to a (possibly non-empty) table to carry a
/// non-NULL default; an additive `SCHEMA` change must therefore give new NOT NULL
/// columns a `DEFAULT`, which this faithfully reproduces from the target shape.
fn add_column_ddl(table: &str, col: &ColumnShape) -> String {
    let mut s = format!(
        "ALTER TABLE \"{}\" ADD COLUMN \"{}\" {}",
        table.replace('"', "\"\""),
        col.name.replace('"', "\"\""),
        col.decl_type
    );
    if let Some(d) = &col.dflt {
        s.push_str(" DEFAULT ");
        s.push_str(d);
    }
    if col.notnull {
        s.push_str(" NOT NULL");
    }
    s.push(';');
    s
}

/// User tables (excluding SQLite's internal `sqlite_%` tables) present in `conn`.
fn list_user_tables(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(
        "SELECT name FROM sqlite_master \
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    )?;
    let names = stmt.query_map([], |r| r.get::<_, String>(0))?;
    names.collect::<rusqlite::Result<Vec<_>>>()
}

/// Drops every user table in `conn` (derived from `sqlite_master`, so it can
/// never fall behind `SCHEMA`). Used only by the destructive [`ReadStore::reset`].
fn drop_all_user_tables(conn: &Connection) -> rusqlite::Result<()> {
    let mut drop_sql = String::new();
    for name in list_user_tables(conn)? {
        drop_sql.push_str(&format!(
            "DROP TABLE IF EXISTS \"{}\";",
            name.replace('"', "\"\"")
        ));
    }
    if !drop_sql.is_empty() {
        conn.execute_batch(&drop_sql)?;
    }
    Ok(())
}

/// Creates the full [`SCHEMA`] on an empty database and stamps the current
/// version/fingerprint with `exported_position = 0`.
fn create_fresh_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(SCHEMA)?;
    conn.execute(
        "INSERT INTO meta (k, v) VALUES ('schema_version', ?1) \
         ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        params![SCHEMA_VERSION],
    )?;
    conn.execute(
        "INSERT INTO meta (k, v) VALUES ('schema_fingerprint', ?1) \
         ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        params![schema_fingerprint()],
    )?;
    conn.execute(
        "INSERT INTO meta (k, v) VALUES ('exported_position', 0) \
         ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        [],
    )?;
    Ok(())
}

// --- durable terminal-audit archive (issue #831) ---
//
// Completed/terminal instances live ONLY in the read model, so a below-floor
// snapshot reprojection (#732 — which recovers only *live* instances from the
// engine snapshot) silently loses them. The archive is a co-located SQLite file
// sharing [`SCHEMA`] (so it evolves via the same additive migrations and is never
// destructively wiped) into which terminal instances are copied as they become
// terminal, and replayed back on top of a reprojection.

/// Instance-scoped dependent tables copied alongside a terminal
/// `process_instances` row (keyed by `instance_key`).
///
/// `message_correlation_definitions` (#2144): a consumption-time definition
/// snapshot is an immutable fact that a correlation history row on ANOTHER
/// (message) shard still references after retention prunes the instance here.
/// Without it, an archive recovery restores the instance (with its current,
/// possibly post-migration definition) but not the snapshot, and search
/// re-attributes the past correlation.
///
/// `correlated_message_subscriptions` (#2147): correlation history is an
/// immutable fact the engine state does not carry, so a below-floor reseed
/// cannot rebuild it. Listing it here archives the instance-shard rows on
/// terminal capture and makes replay / retraction cover the table. A
/// cross-shard consumption's row lives on the MESSAGE shard, which never sees
/// the instance turn terminal, so every history row is ALSO written through
/// to the archive as it is projected (see [`archive_pending_correlations`]).
const TERMINAL_ARCHIVE_DEP_TABLES: [&str; 5] = [
    "user_tasks",
    "variables",
    "decision_instances",
    "message_correlation_definitions",
    "correlated_message_subscriptions",
];

/// Creates (idempotently) the connection-local TEMP table that records the
/// keys of every correlation history row projected in the current export
/// batch, for [`archive_pending_correlations`] (#2147). Being TEMP, its
/// writes join the projection transaction and roll back with it.
const CORRELATION_PENDING_DDL: &str = "CREATE TEMP TABLE IF NOT EXISTS _correlation_pending( \
     message_key INTEGER NOT NULL, subscription_key INTEGER NOT NULL, \
     PRIMARY KEY (message_key, subscription_key))";

/// Writes the correlation history rows projected since the last call through
/// to the durable archive (`INSERT OR REPLACE`: the main store's row wins,
/// see [`copy_correlations_to_archive`]) and clears the pending set (#2147). With no archive the set is
/// only cleared. Best-effort like terminal capture; on failure the set is kept
/// so the next export retries.
fn archive_pending_correlations(conn: &Connection, archive: Option<&Path>) -> rusqlite::Result<()> {
    conn.execute_batch(CORRELATION_PENDING_DDL)?;
    let pending: i64 =
        conn.query_row("SELECT COUNT(*) FROM temp._correlation_pending", [], |r| {
            r.get(0)
        })?;
    if pending == 0 {
        return Ok(());
    }
    if let Some(archive) = archive {
        copy_correlations_to_archive(conn, archive, true)?;
    }
    conn.execute_batch("DELETE FROM temp._correlation_pending")
}

/// Copies correlation history rows from the main store into the archive
/// (`INSERT OR REPLACE`: the main store's row wins over an archived row with
/// the same key, so a replay after an authoritative [`ReadStore::reset`] that
/// reuses a key overwrites the stale row from the discarded history). With `pending_only`, only the rows
/// keyed in `temp._correlation_pending`; the join is driven from that small
/// table (`CROSS JOIN` fixes the order) and probes the history table's
/// primary key, so export cost scales with the batch, not the history.
/// Without it, every row: the reconcile that recovers write-through work a
/// crash or a failed copy lost with the TEMP queue (#2147).
fn copy_correlations_to_archive(
    conn: &Connection,
    archive: &Path,
    pending_only: bool,
) -> rusqlite::Result<()> {
    attach_archive(conn, archive)?;
    let copy = (|| -> rusqlite::Result<()> {
        let cols = shared_column_list(
            conn,
            "main",
            "terminal_archive",
            "correlated_message_subscriptions",
        )?;
        let select = cols
            .split(", ")
            .map(|c| format!("c.{c}"))
            .collect::<Vec<_>>()
            .join(", ");
        let source = if pending_only {
            "temp._correlation_pending p CROSS JOIN main.correlated_message_subscriptions c \
             ON c.message_key = p.message_key AND c.subscription_key = p.subscription_key"
        } else {
            "main.correlated_message_subscriptions c"
        };
        conn.execute(
            &format!(
                "INSERT OR REPLACE INTO terminal_archive.correlated_message_subscriptions \
                 ({cols}) SELECT {select} FROM {source}"
            ),
            [],
        )?;
        Ok(())
    })();
    let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
    copy
}

/// Version of the one-time terminal-archive backfill (stored as the value of
/// the `terminal_archive_backfilled` meta key). Bump it whenever the archived
/// table set ([`TERMINAL_ARCHIVE_DEP_TABLES`]) grows, so a store already
/// backfilled under the smaller set re-runs the (idempotent, `INSERT OR
/// IGNORE`) copy and archives the new table for previously completed
/// instances. v1: #831 (`process_instances` + 3 deps); v2: #2144
/// (`message_correlation_definitions`); v3: #2147
/// (`correlated_message_subscriptions`, every row — see
/// [`TERMINAL_ARCHIVE_DEP_TABLES`]).
const TERMINAL_ARCHIVE_BACKFILL_VERSION: i64 = 3;

/// Attaches the terminal-audit archive database at `archive` to `conn` under the
/// schema name `terminal_archive`. The filename is bound as a parameter so no
/// path escaping is needed.
fn attach_archive(conn: &Connection, archive: &Path) -> rusqlite::Result<()> {
    conn.execute(
        "ATTACH DATABASE ?1 AS terminal_archive",
        params![archive.to_string_lossy()],
    )?;
    // The archive is the *durable source of truth* for completed history: unlike
    // the derived read model (rebuildable from the journal), a terminal instance
    // evicted below the snapshot floor lives ONLY here, so losing a recently
    // archived commit on power/OS loss is unrecoverable. `synchronous` is a
    // per-attached-database setting, so we give `terminal_archive` its own
    // power-safe profile (default FULL) on every attach rather than inheriting the
    // read model's throughput-tuned NORMAL from the main connection. Harmless on
    // the read-only replay path; archive writes are infrequent (only as instances
    // become terminal), so the per-commit fsync is off the read model's hot path.
    // See `archive_sync_pragma`.
    conn.pragma_update(
        Some("terminal_archive"),
        "synchronous",
        archive_sync_pragma(),
    )?;
    Ok(())
}

/// `synchronous` durability level for the terminal-audit archive (issue #831).
/// Defaults to `FULL` (per-commit fsync, power-loss safe) because the archive is
/// the durable source of truth for completed history and is *not* rebuildable
/// from the journal once an instance has been evicted below the snapshot floor —
/// so it must not inherit the read model's throughput-tuned `NORMAL`.
/// `NANOBPMN_ARCHIVE_SYNC` overrides (e.g. `NORMAL` to trade archive durability
/// for speed, matching the read model).
fn archive_sync_pragma() -> String {
    std::env::var("NANOBPMN_ARCHIVE_SYNC").unwrap_or_else(|_| "FULL".into())
}

/// Column names common to the `table` copies in the two attached databases
/// `src_schema` and `dst_schema` (e.g. `main` and `terminal_archive`), quoted
/// and comma-joined for use in a cross-database `INSERT (<cols>) SELECT <cols>`.
///
/// Additive migrations (`ALTER TABLE ADD COLUMN`) append columns to *existing*
/// tables, so two copies of the same logical table — a freshly-created archive
/// vs. a migrated live DB, or vice versa — can end up with different *physical*
/// column orders, or one may (transiently) carry a column the other lacks. A
/// positional `SELECT *` copy would then silently write values into the wrong
/// columns and corrupt the destination; enumerating the shared columns by name
/// makes the copy order-independent and drift-safe (issue #831).
fn shared_column_list(
    conn: &Connection,
    src_schema: &str,
    dst_schema: &str,
    table: &str,
) -> rusqlite::Result<String> {
    let columns_of = |schema: &str| -> rusqlite::Result<Vec<String>> {
        let mut stmt = conn.prepare(&format!(
            "PRAGMA {schema}.table_info(\"{}\")",
            table.replace('"', "\"\"")
        ))?;
        let cols = stmt
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(cols)
    };
    let dst: std::collections::HashSet<String> = columns_of(dst_schema)?.into_iter().collect();
    let list = columns_of(src_schema)?
        .into_iter()
        .filter(|c| dst.contains(c))
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(list)
}

/// The root instance key of every [`Event::ProcessInstanceHistoryDeleted`] in
/// `events`.
fn history_deletions<'a>(events: impl IntoIterator<Item = &'a Event>) -> Vec<Key> {
    events
        .into_iter()
        .filter_map(|e| match e {
            Event::ProcessInstanceHistoryDeleted { instance_key } => Some(*instance_key),
            _ => None,
        })
        .collect()
}

/// `meta` key prefix of the durable archive-retraction OUTBOX (#1948). A
/// history deletion removes the live rows and enqueues every resolved tree key
/// here in the SAME main-store transaction that advances the projection cursor
/// (one file, so it is crash-atomic). The archive copy is then retracted in a
/// separate archive-only transaction and the outbox entries cleared
/// ([`drain_archive_retractions`]). A crash anywhere between leaves the entries
/// queued, and every path that could restore archived history (open, reset,
/// [`ReadStore::replay_terminal_archive`]) drains them first — so a deletion
/// can never be resurrected from the archive. It is a transient work queue
/// derived from the journaled event, not a second record of deletions: it is
/// empty whenever the archive is in sync.
const ARCHIVE_RETRACTION_PREFIX: &str = "pending_archive_retraction:";

#[cfg(test)]
thread_local! {
    /// Test-only fault injection: fail the archive half of
    /// [`drain_archive_retractions`] before it commits, simulating a crash
    /// after the main store committed the deletion and cursor advance.
    static FAIL_ARCHIVE_DRAIN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Test-only fault injection: fail a schema rebuild after the drop and
    /// re-create but before the outbox is re-enqueued (a crash mid-reset).
    static FAIL_SCHEMA_REBUILD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The outbox's queued archive-retraction keys (see [`ARCHIVE_RETRACTION_PREFIX`]).
fn pending_archive_retractions(conn: &Connection) -> rusqlite::Result<Vec<Key>> {
    let mut stmt = conn.prepare_cached("SELECT v FROM main.meta WHERE k LIKE ?1 ORDER BY v")?;
    let keys = stmt
        .query_map(params![format!("{ARCHIVE_RETRACTION_PREFIX}%")], |r| {
            r.get::<_, i64>(0)
        })?
        .map(|r| r.map(|k| k as Key))
        .collect::<rusqlite::Result<Vec<Key>>>()?;
    Ok(keys)
}

/// Queues `keys` in the archive-retraction outbox on `conn` (idempotent).
fn enqueue_archive_retractions(conn: &Connection, keys: &[Key]) -> rusqlite::Result<()> {
    for &k in keys {
        conn.execute(
            "INSERT INTO main.meta (k, v) VALUES (?1, ?2) \
             ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            params![format!("{ARCHIVE_RETRACTION_PREFIX}{k}"), k as i64],
        )?;
    }
    Ok(())
}

/// Drains the archive-retraction outbox: deletes every queued key's rows from
/// the archive in ONE archive-only transaction, then clears the queued
/// entries from the main store. Idempotent; a failure (or crash) leaves the
/// entries queued for the next drain. With no archive file, there is nothing
/// to retract and the entries are simply cleared.
fn drain_archive_retractions(conn: &Connection, archive: Option<&Path>) -> rusqlite::Result<()> {
    let keys = pending_archive_retractions(conn)?;
    if keys.is_empty() {
        return Ok(());
    }
    if let Some(a) = archive.filter(|a| a.exists()) {
        attach_archive(conn, a)?;
        let result = (|| -> rusqlite::Result<()> {
            conn.execute_batch("BEGIN IMMEDIATE")?;
            let body = (|| -> rusqlite::Result<()> {
                for &k in &keys {
                    for table in TERMINAL_ARCHIVE_DEP_TABLES {
                        conn.execute(
                            &format!(
                                "DELETE FROM terminal_archive.{table} WHERE instance_key = ?1"
                            ),
                            params![k as i64],
                        )?;
                    }
                    conn.execute(
                        "DELETE FROM terminal_archive.process_instances WHERE key = ?1",
                        params![k as i64],
                    )?;
                }
                #[cfg(test)]
                if FAIL_ARCHIVE_DRAIN.with(|f| f.get()) {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok(())
            })();
            match body {
                Ok(()) => conn.execute_batch("COMMIT"),
                Err(e) => {
                    let _ = conn.execute_batch("ROLLBACK");
                    Err(e)
                }
            }
        })();
        let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
        result?;
    }
    for &k in &keys {
        conn.execute(
            "DELETE FROM main.meta WHERE k = ?1",
            params![format!("{ARCHIVE_RETRACTION_PREFIX}{k}")],
        )?;
    }
    Ok(())
}

/// What [`rebuild_schema_preserving_retractions`] carries across the rebuild
/// besides the archive-retraction outbox (always kept).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RebuildKeep {
    /// Replay-from-journal `reset`: the journal re-derives everything.
    RetractionsOnly,
    /// Incompatible-schema fallback: keeps the immutable correlation
    /// definition snapshots (#2045) but NOT final-state deletion tombstones,
    /// because catch-up replays the journal from cursor 0 (#2278 review).
    CorrelationSnapshots,
    /// Below-floor reseed from an engine snapshot (#732): keeps snapshots and
    /// deletion tombstones, since no journal replay re-derives them.
    ReseedState,
}

/// Destructively rebuilds the schema on `conn` while carrying the
/// archive-retraction outbox across the rebuild, so a queued retraction is
/// never lost to a reset or an incompatible-schema rebuild (#1948).
///
/// The read / drop / create / re-enqueue sequence runs in ONE transaction
/// (SQLite DDL is transactional): the outbox lives only in `meta`, so a crash
/// between dropping `meta` and re-enqueuing would otherwise lose the durable
/// deletion record and let archive replay restore deleted history.
fn rebuild_schema_preserving_retractions(
    conn: &Connection,
    keep: RebuildKeep,
) -> rusqlite::Result<()> {
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let body = (|| -> rusqlite::Result<()> {
        // A meta table that cannot be read (legacy/corrupt) has no outbox to keep.
        let pending = pending_archive_retractions(conn).unwrap_or_default();
        // #2045: a consumption-time definition snapshot is an immutable fact the
        // engine state does not carry, so a reseed from the engine snapshot
        // cannot rebuild it. Its correlation row may live on (and survive in)
        // another shard, so dropping it here would re-attribute that past
        // correlation to the instance's current, post-migration definition.
        // Unreadable (legacy/corrupt) tables have nothing to keep.
        //
        // Only a rebuild that is NOT followed by a full journal replay keeps
        // them: when the journal is replayed (store ahead of a truncated log),
        // the replay is the source of truth and may reissue the same keys for a
        // different consumption, which a stale first-write-wins row would shadow.
        let snapshots = if keep != RebuildKeep::RetractionsOnly {
            correlation_definition_snapshots(conn).unwrap_or_default()
        } else {
            Vec::new()
        };
        // #2278: a deletion tombstone survives a rebuild that is NOT followed
        // by a full journal replay (the reseed from an engine snapshot, whose
        // journal prefix — and with it the deletion record — may be compacted
        // away). A replay-from-journal rebuild re-derives every tombstone in
        // journal order, so carrying the final-state set across it would hide
        // deployments that preceded their deletion (needed by the replayed
        // history) and, for a truncated journal whose deletion did not
        // survive, a definition the rebuilt engine still considers live. The
        // incompatible-schema fallback is such a replay (catch-up restarts
        // from cursor 0), so only the reseed keeps them.
        let tombstones = if keep == RebuildKeep::ReseedState {
            deletion_tombstones(conn).unwrap_or_default()
        } else {
            Vec::new()
        };
        drop_all_user_tables(conn)?;
        create_fresh_schema(conn)?;
        restore_correlation_definition_snapshots(conn, &snapshots)?;
        for key in &tombstones {
            conn.execute(
                "INSERT OR IGNORE INTO deleted_resources (resource_key) VALUES (?1)",
                params![key],
            )?;
        }
        #[cfg(test)]
        if FAIL_SCHEMA_REBUILD.with(|f| f.get()) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        enqueue_archive_retractions(conn, &pending)
    })();
    match body {
        Ok(()) => conn.execute_batch("COMMIT"),
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Every persisted deletion tombstone on `conn` (#2278), read so a schema
/// rebuild can carry them over.
fn deletion_tombstones(conn: &Connection) -> rusqlite::Result<Vec<i64>> {
    let mut stmt = conn.prepare("SELECT resource_key FROM deleted_resources")?;
    let rows = stmt.query_map([], |r| r.get(0))?;
    rows.collect()
}

/// Copies the engine's deletion tombstones (`state.deleted_resources`) into
/// the read model (#2278). Idempotent.
fn insert_deletion_tombstones(
    tx: &rusqlite::Transaction<'_>,
    state: &nanobpmn_engine_core::State,
) -> rusqlite::Result<()> {
    for key in state.deleted_resources.keys() {
        tx.execute(
            "INSERT OR IGNORE INTO deleted_resources (resource_key) VALUES (?1)",
            params![*key as i64],
        )?;
    }
    Ok(())
}

/// Whether `resource_key` carries a deletion tombstone (#2278): a deploy
/// record for it must not be projected, so a stale seed or an out-of-order
/// durable copy can never resurrect a deleted definition.
fn is_resource_tombstoned(
    tx: &rusqlite::Transaction<'_>,
    resource_key: Key,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT 1 FROM deleted_resources WHERE resource_key = ?1",
        params![resource_key as i64],
        |_| Ok(()),
    )
    .optional()
    .map(|r| r.is_some())
}

/// Every `(message_key, subscription_key, instance_key, process_definition_key)`
/// consumption-time snapshot on `conn` (#2045), read so a schema rebuild can
/// carry them over.
fn correlation_definition_snapshots(
    conn: &Connection,
) -> rusqlite::Result<Vec<(i64, i64, i64, String)>> {
    let mut stmt = conn.prepare(
        "SELECT message_key, subscription_key, instance_key, process_definition_key \
         FROM message_correlation_definitions",
    )?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
    rows.collect()
}

/// Re-inserts snapshots read by [`correlation_definition_snapshots`] into the
/// freshly created schema (first write wins, like projection).
fn restore_correlation_definition_snapshots(
    conn: &Connection,
    snapshots: &[(i64, i64, i64, String)],
) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare(
        "INSERT INTO message_correlation_definitions (message_key, subscription_key, \
         instance_key, process_definition_key) VALUES (?1, ?2, ?3, ?4) \
         ON CONFLICT(message_key, subscription_key) DO NOTHING",
    )?;
    for (message_key, subscription_key, instance_key, definition_key) in snapshots {
        stmt.execute(params![
            message_key,
            subscription_key,
            instance_key,
            definition_key
        ])?;
    }
    Ok(())
}

/// Retracts ONE deleted instance's history tree (#1948) from the LIVE store on
/// `conn`, inside the caller's transaction. The tree is the root and every
/// call-activity descendant reachable through the live store's parent edges
/// and (when `archived`, i.e. the archive is attached as `terminal_archive`)
/// the archive's — retention can prune an intermediate child into the archive
/// while its descendants stay live. The event journals only the root: engine
/// residency is replica-local, so a journaled descendant set would diverge
/// between replicas. Each recursive branch is an indexed
/// parent lookup (`idx_process_instances_parent`, shared `SCHEMA`). The archive
/// is only READ here, so the caller's transaction writes one file and commits
/// atomically; when `enqueue`, every resolved key is queued in the
/// archive-retraction outbox ([`ARCHIVE_RETRACTION_PREFIX`]) in that same
/// transaction, for [`drain_archive_retractions`] to apply to the archive.
fn retract_history_tree(
    conn: &Connection,
    archived: bool,
    enqueue: bool,
    key: Key,
) -> rusqlite::Result<()> {
    let walk = if archived {
        "WITH RECURSIVE tree(k) AS ( \
           SELECT ?1 \
           UNION SELECT p.key FROM main.process_instances p \
             JOIN tree ON p.parent_process_instance_key = tree.k \
           UNION SELECT a.key FROM terminal_archive.process_instances a \
             JOIN tree ON a.parent_process_instance_key = tree.k \
         ) SELECT k FROM tree"
    } else {
        "WITH RECURSIVE tree(k) AS ( \
           SELECT ?1 \
           UNION SELECT p.key FROM main.process_instances p \
             JOIN tree ON p.parent_process_instance_key = tree.k \
         ) SELECT k FROM tree"
    };
    let mut tree: std::collections::BTreeSet<Key> = std::collections::BTreeSet::new();
    {
        let mut stmt = conn.prepare_cached(walk)?;
        for k in stmt.query_map(params![key as i64], |r| r.get::<_, i64>(0))? {
            tree.insert(k? as Key);
        }
    }
    for &k in &tree {
        for (table, column) in PROCESS_INSTANCE_HISTORY_TABLES {
            conn.execute(
                &format!("DELETE FROM main.{table} WHERE {column} = ?1"),
                params![k as i64],
            )?;
        }
    }
    if enqueue {
        enqueue_archive_retractions(conn, &tree.into_iter().collect::<Vec<_>>())?;
    }
    Ok(())
}

/// Removes the history of the given deleted instance trees from the live
/// projection on `conn` (union walk over the live store and, when present, the
/// archive) and queues them in the archive-retraction outbox in ONE main-store
/// transaction, then drains the outbox into the archive (#1948). Without this,
/// a snapshot-gap recovery's [`ReadStore::replay_terminal_archive`] would
/// resurrect deleted history and then advance the cursor past the deletion
/// event.
fn delete_history_from_archive(
    conn: &Connection,
    archive: Option<&Path>,
    deletions: &[Key],
) -> rusqlite::Result<()> {
    if deletions.is_empty() {
        return Ok(());
    }
    let archived = match archive {
        Some(a) if a.exists() => {
            attach_archive(conn, a)?;
            true
        }
        _ => false,
    };
    let result = (|| -> rusqlite::Result<()> {
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let body = deletions
            .iter()
            .try_for_each(|&key| retract_history_tree(conn, archived, archive.is_some(), key));
        match body {
            Ok(()) => conn.execute_batch("COMMIT"),
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    })();
    if archived {
        let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
    }
    result?;
    drain_archive_retractions(conn, archive)
}

/// Copies the given terminal instances (and their instance-scoped dependent rows)
/// from the live store on `conn` into the durable archive at `archive`
/// (`INSERT OR REPLACE`, append-only in effect since keys are unique and
/// monotonic). Runs outside the export transaction as autocommit statements: the
/// archive is a best-effort durability backstop, so cross-file atomicity is not
/// required (a torn capture is simply re-captured, and reprojection degrades to
/// the prior #732 behaviour for anything unarchived).
fn copy_terminal_to_archive(
    conn: &Connection,
    archive: &Path,
    keys: &[Key],
) -> rusqlite::Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    attach_archive(conn, archive)?;
    let result = (|| -> rusqlite::Result<()> {
        // Materialize the keys into a temp table rather than string-joining them
        // into a single inline `IN (...)` literal: a large catch-up/rebuild batch
        // can hold very many terminal keys, and an inline list would build an
        // enormous SQL statement (slow, and eventually past SQLite's SQL-length
        // limit). A temp table keeps every copy statement a fixed size regardless
        // of batch size, mirroring the eviction path's `_evict` pattern.
        conn.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS _terminal_copy(key INTEGER PRIMARY KEY);
             DELETE FROM _terminal_copy;",
        )?;
        {
            let mut insert =
                conn.prepare("INSERT OR IGNORE INTO _terminal_copy(key) VALUES (?1)")?;
            for k in keys {
                insert.execute(params![*k as i64])?;
            }
        }
        let pi_cols = shared_column_list(conn, "main", "terminal_archive", "process_instances")?;
        conn.execute(
            &format!(
                "INSERT OR REPLACE INTO terminal_archive.process_instances ({pi_cols}) \
                 SELECT {pi_cols} FROM main.process_instances \
                 WHERE key IN (SELECT key FROM _terminal_copy)"
            ),
            [],
        )?;
        for table in TERMINAL_ARCHIVE_DEP_TABLES {
            let cols = shared_column_list(conn, "main", "terminal_archive", table)?;
            conn.execute(
                &format!(
                    "INSERT OR REPLACE INTO terminal_archive.{table} ({cols}) \
                     SELECT {cols} FROM main.{table} \
                     WHERE instance_key IN (SELECT key FROM _terminal_copy)"
                ),
                [],
            )?;
        }
        conn.execute_batch("DELETE FROM _terminal_copy")?;
        Ok(())
    })();
    // Always detach, even on error, so a later attach does not fail with
    // "database terminal_archive is already in use".
    let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
    result
}

// --- enum <-> integer code mappings (kept beside the engine enums) ---

const fn instance_state_code(s: ProcessInstanceState) -> i64 {
    match s {
        ProcessInstanceState::Active => 0,
        ProcessInstanceState::Completed => 1,
        ProcessInstanceState::Terminated => 2,
        // A transient cancelling state (ADR 0037 §6): the instance's tokens are
        // discarded and a `canceling` task-listener chain is draining before it
        // becomes `Terminated`. Projected as its own code so the read model can
        // show "cancelling".
        ProcessInstanceState::Terminating => 3,
        // A suspended instance is still in-flight: it keeps the `Active` base
        // code (0) so `WHERE state = 0` active-count / orphan queries still
        // count it, and its suspension is tracked out-of-band by the nullable
        // `suspended_date_ms` column — the single source of truth from which the
        // derived `Suspended` state and the `suspendedDate` value are both read.
        ProcessInstanceState::Suspended => 0,
    }
}

/// The terminal process-instance state codes (`Completed`, `Terminated`),
/// **derived** from the canonical [`instance_state_code`] mapping rather than
/// hard-coded. Every terminal-selection query (eviction, adaptive pruning,
/// terminal-archive copy/backfill — issue #831) builds its `state IN (...)`
/// predicate from this single source via [`terminal_state_predicate`], so the
/// SQL can never drift from the enum-to-int codes.
const TERMINAL_INSTANCE_STATE_CODES: [i64; 2] = [
    instance_state_code(ProcessInstanceState::Completed),
    instance_state_code(ProcessInstanceState::Terminated),
];

/// Builds a `<column> IN (<terminal codes>)` SQL predicate from
/// [`TERMINAL_INSTANCE_STATE_CODES`]. Use this instead of writing a literal
/// `state IN (1, 2)`, so the terminal-state code set has one source of truth.
fn terminal_state_predicate(column: &str) -> String {
    let [completed, terminated] = TERMINAL_INSTANCE_STATE_CODES;
    format!("{column} IN ({completed}, {terminated})")
}
fn instance_state_from(code: i64) -> ProcessInstanceState {
    match code {
        1 => ProcessInstanceState::Completed,
        2 => ProcessInstanceState::Terminated,
        3 => ProcessInstanceState::Terminating,
        _ => ProcessInstanceState::Active,
    }
}

const fn job_state_code(s: JobState) -> i64 {
    match s {
        JobState::Created => 0,
        JobState::Activated => 1,
        JobState::Failed => 2,
        JobState::Errored => 3,
        JobState::Completed => 4,
        JobState::Canceled => 5,
    }
}

/// The terminal job-state codes that carry **no** `endTime` (`Failed`,
/// `Errored`), **derived** from the canonical [`job_state_code`] mapping rather
/// than hard-coded. These are the states the `lastUpdateTime`-freeze arm must
/// hold at (a terminal `endTime`-less job must not have `lastUpdateTime` pushed
/// past its first terminal transition — #1344). Mirrors
/// [`TERMINAL_INSTANCE_STATE_CODES`] so the SQL can never drift from the
/// enum-to-int codes should [`job_state_code`] ever be renumbered.
const ENDTIMELESS_TERMINAL_JOB_STATE_CODES: [i64; 2] = [
    job_state_code(JobState::Failed),
    job_state_code(JobState::Errored),
];

/// Builds a `<column> IN (<endTime-less terminal job codes>)` SQL predicate from
/// [`ENDTIMELESS_TERMINAL_JOB_STATE_CODES`]. Use this instead of writing a
/// literal `state IN (2, 3)`, so the freeze arm has one source of truth (mirrors
/// [`terminal_state_predicate`]).
fn endtimeless_terminal_job_predicate(column: &str) -> String {
    let [failed, errored] = ENDTIMELESS_TERMINAL_JOB_STATE_CODES;
    format!("{column} IN ({failed}, {errored})")
}
fn job_state_from(code: i64) -> JobState {
    match code {
        1 => JobState::Activated,
        2 => JobState::Failed,
        3 => JobState::Errored,
        4 => JobState::Completed,
        5 => JobState::Canceled,
        _ => JobState::Created,
    }
}

/// Lifecycle state of an element (flow-node) instance, mirroring Camunda 8's
/// `ElementInstanceStateEnum`. Stored as the integer code below.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElementInstanceState {
    Active,
    Completed,
    Terminated,
}

fn element_instance_state_code(s: ElementInstanceState) -> i64 {
    match s {
        ElementInstanceState::Active => 0,
        ElementInstanceState::Completed => 1,
        ElementInstanceState::Terminated => 2,
    }
}
fn element_instance_state_from(code: i64) -> ElementInstanceState {
    match code {
        1 => ElementInstanceState::Completed,
        2 => ElementInstanceState::Terminated,
        _ => ElementInstanceState::Active,
    }
}

/// Wall-clock milliseconds since the Unix epoch, used to stamp element-instance
/// start/end dates at projection time (the lifecycle events carry no
/// engine-authored timestamp — see [`ElementInstanceRow`]).
///
/// The clock source is per-platform: the same projection runs on the gateway
/// server (`native`) and the in-browser test engine (`wasm`), which have
/// different clocks. Only the *source* differs; the value semantics (Unix-epoch
/// milliseconds) are identical, so the projection code above is unchanged.
#[cfg(not(target_arch = "wasm32"))]
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// `wasm32-unknown-unknown` has no platform clock — `std::time::SystemTime::now()`
/// unconditionally panics there ("time not implemented on this platform"), which
/// would abort the projection on its very first `export`. Read the wall clock
/// from JavaScript's `Date.now()` (available in both the browser and node)
/// instead: the exact browser/node analog of the native Unix-epoch millisecond
/// clock, so element-instance timestamps stay meaningful and the projection runs
/// without panicking.
#[cfg(target_arch = "wasm32")]
fn now_ms() -> u64 {
    js_sys::Date::now() as u64
}

/// Encodes a [`JobKind`] into the `(job_kind, listener_event_type)` column pair
/// stored on the jobs read-model row (ADR 0037). Ordinary element jobs store
/// `(0, 0)`; execution-listener jobs store `(1, start=0/end=1)`; task-listener
/// jobs store `(2, creating=0/assigning=1/updating=2/completing=3/canceling=4)`.
/// The listener index/scope are not projected.
/// The record instant of a terminal job event (#1440): the engine's command
/// instant when the event carries one, else (a pre-field record, `0`) the batch
/// observation time. Shared by both terminal projectors so the live projection
/// and a snapshot reseed (`Job::terminal_end`) derive `endTime` identically.
fn terminal_instant(event_at: u64, now_ms: u64) -> u64 {
    if event_at != 0 { event_at } else { now_ms }
}

/// The single backward-clock policy for a job's `creationTime` (#1494), shared
/// by the event-driven terminal projection (`MIN(created_at_ms, terminal)` in
/// the `JobCompleted`/`JobCanceled` SQL) and the snapshot reseed: the engine
/// does not enforce clock monotonicity, so a creation recorded after the
/// terminal instant (backward clock adjustment, or a legacy batch-time
/// fallback) is bounded by that instant. `creationTime <= endTime` therefore
/// holds on both paths, and they agree. A live (non-terminal) job keeps its
/// recorded creation.
fn bounded_creation(created_ms: u64, end_ms: Option<u64>) -> u64 {
    end_ms.map_or(created_ms, |end| created_ms.min(end))
}

fn job_kind_codes(kind: &JobKind) -> (i64, i64) {
    match kind {
        JobKind::BpmnElement => (0, 0),
        JobKind::ExecutionListener { event_type, .. } => (
            1,
            match event_type {
                ListenerEventType::Start => 0,
                ListenerEventType::End => 1,
            },
        ),
        JobKind::TaskListener { event_type, .. } => (
            2,
            match event_type {
                TaskListenerEventType::Creating => 0,
                TaskListenerEventType::Assigning => 1,
                TaskListenerEventType::Updating => 2,
                TaskListenerEventType::Completing => 3,
                TaskListenerEventType::Canceling => 4,
            },
        ),
    }
}

/// Reconstructs the display-relevant [`JobKind`] from the stored column pair.
/// The listener index/scope/user-task key are not persisted, so they default
/// to `0`.
fn job_kind_from(job_kind: i64, listener_event_type: i64) -> JobKind {
    match job_kind {
        1 => JobKind::ExecutionListener {
            event_type: if listener_event_type == 1 {
                ListenerEventType::End
            } else {
                ListenerEventType::Start
            },
            index: 0,
            scope: 0,
        },
        2 => JobKind::TaskListener {
            event_type: match listener_event_type {
                1 => TaskListenerEventType::Assigning,
                2 => TaskListenerEventType::Updating,
                3 => TaskListenerEventType::Completing,
                4 => TaskListenerEventType::Canceling,
                _ => TaskListenerEventType::Creating,
            },
            index: 0,
            user_task_key: 0,
        },
        _ => JobKind::BpmnElement,
    }
}

fn user_task_state_code(s: UserTaskState) -> i64 {
    match s {
        UserTaskState::Created => 0,
        UserTaskState::Completed => 1,
        UserTaskState::Canceled => 2,
    }
}
fn user_task_state_from(code: i64) -> UserTaskState {
    match code {
        1 => UserTaskState::Completed,
        2 => UserTaskState::Canceled,
        _ => UserTaskState::Created,
    }
}

fn incident_state_code(s: IncidentState) -> i64 {
    match s {
        IncidentState::Active => 0,
        IncidentState::Resolved => 1,
    }
}
fn incident_state_from(code: i64) -> IncidentState {
    match code {
        1 => IncidentState::Resolved,
        _ => IncidentState::Active,
    }
}

fn incident_kind_code(k: IncidentKind) -> i64 {
    match k {
        IncidentKind::JobNoRetries => 0,
        IncidentKind::NoMatchingSequenceFlow => 1,
        IncidentKind::UnhandledError => 2,
        IncidentKind::ExpressionEvaluation => 3,
        IncidentKind::DecisionEvaluation => 4,
        IncidentKind::CalledElementError => 5,
        IncidentKind::IoMapping => 6,
        // A failed value-extraction expression (job type, #1390) — Zeebe
        // `EXTRACT_VALUE_ERROR`.
        IncidentKind::ExtractValueError => 8,
        // An off-heap orphan's spilled variables were definitively lost
        // (#1384) — raised by the storage layer, not a BPMN element.
        IncidentKind::VariablesLost => 9,
        // A wait-free cycle hit the per-command activation budget (#2301).
        IncidentKind::StepBudgetExceeded => 10,
    }
}
fn incident_kind_from(code: i64) -> IncidentKind {
    match code {
        1 => IncidentKind::NoMatchingSequenceFlow,
        2 => IncidentKind::UnhandledError,
        3 => IncidentKind::ExpressionEvaluation,
        4 => IncidentKind::DecisionEvaluation,
        5 => IncidentKind::CalledElementError,
        // 6 and the legacy 7 (formerly `IoMappingOutput`, collapsed into the one
        // `IoMapping` kind in #946) both map to `IoMapping`.
        6 | 7 => IncidentKind::IoMapping,
        8 => IncidentKind::ExtractValueError,
        9 => IncidentKind::VariablesLost,
        10 => IncidentKind::StepBudgetExceeded,
        _ => IncidentKind::JobNoRetries,
    }
}

// --- denormalized read rows (carry everything a result projection needs) ---

pub struct ProcessInstanceRow {
    pub key: Key,
    pub process_id: String,
    pub process_definition_id: String,
    pub process_definition_key: String,
    pub version: i32,
    pub state: ProcessInstanceState,
    pub start_date_ms: u64,
    pub has_incident: bool,
    pub tags: Vec<String>,
    pub business_id: Option<String>,
    /// C8 parent linkage for a call-activity **child** process instance: the
    /// calling instance's key and the spawning call-activity element instance
    /// key. Both `None` for a top-level instance. Surfaced so the C8
    /// `parentProcessInstanceKey` field/filter return real data.
    pub parent_process_instance_key: Option<Key>,
    pub parent_element_instance_key: Option<Key>,
    /// Epoch-milliseconds instant at which this instance most recently entered
    /// `Suspended` (via [`nanobpmn_engine_core::Command::SuspendInstance`]), or
    /// `None` when it is not currently suspended. This nullable column is the
    /// **single source of truth** for suspension: [`map_instance`] derives the
    /// `Suspended` state from its presence, and the gateway's `suspendedDate`
    /// result field is read straight from it.
    pub suspended_date_ms: Option<u64>,
}

/// Resolves the `rootProcessInstanceKey` for `key` (C8 parity, issue #977) by
/// walking the `parentProcessInstanceKey` chain — supplied by `lookup` — to the
/// top-level ancestor. A top-level instance (no parent) roots to its own key; a
/// call-activity child (issue #808), however deeply nested, roots to the
/// top-level instance that started the whole tree.
///
/// The walk is parameterised by `lookup` so it is the **single** root-resolution
/// algorithm shared by every read surface: the server's sharded
/// `ReadModel` routes each hop across partitions, the single-partition
/// [`ReadStore`] (and the `engine-wasm` `TestEngine`) looks up in place — same
/// chain, one implementation, no drift.
///
/// Best-effort at the boundaries: if `key` itself is unknown, or an ancestor row
/// has been pruned/not-yet-projected, the walk stops and returns the furthest
/// ancestor key it could observe (the child key, or that missing parent's key)
/// rather than fabricating a root. A `visited` set guards against a corrupt
/// parent cycle (e.g. a lasso `A → B → A`), terminating at the first ring member
/// re-encountered instead of looping.
///
/// This is a one-shot convenience over [`resolve_root_with_cache`]: it resolves a
/// single key with a throwaway cache. Callers projecting many rows in one
/// response should use a [`RootResolver`] instead so the walked chain is memoised
/// across rows.
pub fn resolve_root_process_instance_key(
    key: Key,
    mut lookup: impl FnMut(Key) -> Option<ProcessInstanceRow>,
) -> Key {
    let mut cache = std::collections::HashMap::new();
    resolve_root_with_cache(key, &mut lookup, &mut cache)
}

/// The canonical root walk, memoising **every** key it visits (not just `key`).
///
/// All keys on one parent chain share the same top-level ancestor, so a single
/// walk that touches `N` ancestors seeds `N` cache entries — a later sibling or
/// descendant row in the same response reuses the shared prefix (or the whole
/// chain) instead of re-walking it. This collapses projecting a page from
/// `O(rows × chain-depth)` point lookups to `O(distinct keys)`.
///
/// Termination and boundary semantics match [`resolve_root_process_instance_key`]:
/// a definitive top-level root (parent `None`) and a best-effort furthest-observed
/// ancestor (a pruned/absent parent row) are cached for the whole path, because
/// every key on the path resolves to that same value. A detected cycle terminates
/// at the re-encountered ring member and is **not** cached, since a corrupt ring
/// has no well-defined root to memoise.
fn resolve_root_with_cache(
    key: Key,
    lookup: &mut dyn FnMut(Key) -> Option<ProcessInstanceRow>,
    cache: &mut std::collections::HashMap<Key, Key>,
) -> Key {
    if let Some(&root) = cache.get(&key) {
        return root;
    }
    walk_root_to_top(
        key,
        Vec::new(),
        std::collections::HashSet::new(),
        lookup,
        cache,
    )
}

/// Like [`resolve_root_with_cache`], but for an entry row the caller **already
/// holds** (every projection row comes straight out of `process_instances()`),
/// so the walk skips the redundant point lookup of the entry's *own* key and
/// reads its `parent_process_instance_key` link directly. A top-level entry
/// (parent `None`) self-roots with **no** lookup at all — collapsing an
/// otherwise `O(page_size)` burst of point queries for a page of top-level rows.
///
/// Semantically identical to `resolve_root_with_cache(entry.key, …)`: the same
/// `visited`/`cache`/cycle-termination behaviour (the entry key is seeded into
/// `visited` and `path` exactly as the first loop step would), differing only by
/// not re-reading a row already in hand. Both entry points share the single
/// [`walk_root_to_top`] core, so there is no second root-walk to drift.
fn resolve_root_from_row_with_cache(
    entry: &ProcessInstanceRow,
    lookup: &mut dyn FnMut(Key) -> Option<ProcessInstanceRow>,
    cache: &mut std::collections::HashMap<Key, Key>,
) -> Key {
    if let Some(&root) = cache.get(&entry.key) {
        return root;
    }
    match entry.parent_process_instance_key {
        // Definitive top-level ancestor: self-roots, no lookup needed.
        None => {
            cache.insert(entry.key, entry.key);
            entry.key
        }
        Some(parent) => {
            let mut visited = std::collections::HashSet::new();
            visited.insert(entry.key);
            walk_root_to_top(parent, vec![entry.key], visited, lookup, cache)
        }
    }
}

/// The shared root-walk core: from `current` (with any already-walked `path` and
/// `visited` prefix), climb the `parentProcessInstanceKey` chain to the
/// top-level ancestor, memoising **every** key visited (see
/// [`resolve_root_with_cache`] for the caching/termination guarantees).
fn walk_root_to_top(
    mut current: Key,
    mut path: Vec<Key>,
    mut visited: std::collections::HashSet<Key>,
    lookup: &mut dyn FnMut(Key) -> Option<ProcessInstanceRow>,
    cache: &mut std::collections::HashMap<Key, Key>,
) -> Key {
    let root = loop {
        // A previously-resolved ancestor short-circuits the rest of the walk.
        if let Some(&cached) = cache.get(&current) {
            break cached;
        }
        if !visited.insert(current) {
            // Cycle: terminate at the re-encountered ring member without
            // poisoning the cache with an ambiguous root.
            return current;
        }
        match lookup(current) {
            // `current`'s row is absent: an unknown entry key self-roots, and a
            // named-but-pruned ancestor is the furthest observable root. Either
            // way `current` is the root for the whole path.
            None => break current,
            Some(row) => match row.parent_process_instance_key {
                // Definitive top-level ancestor (`row.key == current`).
                None => break row.key,
                Some(parent) => {
                    path.push(current);
                    current = parent;
                }
            },
        }
    };
    // Seed the whole walked path plus its terminal so common ancestors are reused.
    for k in path {
        cache.insert(k, root);
    }
    cache.insert(current, root);
    root
}

/// A per-response memoiser over [`resolve_root_with_cache`]. Built once around a
/// `lookup` closure (a `ReadStore` / sharded `ReadModel` point lookup) and shared
/// across every row projected in one search/get response, so a call-activity
/// hierarchy's parent chain is walked once and every descendant row reuses it —
/// see [`resolve_root_with_cache`] for the caching guarantee.
///
/// Interior mutability lets it be shared behind `&self` through a projection map,
/// exactly like the read model it wraps; the cache cannot go stale because the
/// read model is immutable for the life of a response.
pub struct RootResolver<'a> {
    lookup: std::cell::RefCell<Box<dyn FnMut(Key) -> Option<ProcessInstanceRow> + 'a>>,
    cache: std::cell::RefCell<std::collections::HashMap<Key, Key>>,
}

impl<'a> RootResolver<'a> {
    /// Wraps `lookup` (a `parentProcessInstanceKey`-carrying row point lookup)
    /// in a fresh, empty memoiser.
    pub fn new(lookup: impl FnMut(Key) -> Option<ProcessInstanceRow> + 'a) -> Self {
        Self {
            lookup: std::cell::RefCell::new(Box::new(lookup)),
            cache: std::cell::RefCell::new(std::collections::HashMap::new()),
        }
    }

    /// The `rootProcessInstanceKey` for `key`, memoising the whole walked chain.
    pub fn root_process_instance_key(&self, key: Key) -> Key {
        let mut lookup = self.lookup.borrow_mut();
        let mut cache = self.cache.borrow_mut();
        resolve_root_with_cache(key, &mut **lookup, &mut cache)
    }

    /// The `rootProcessInstanceKey` for an **already-loaded** row, skipping the
    /// redundant point lookup of the row's own key (a top-level row self-roots
    /// with no lookup at all). Prefer this over [`Self::root_process_instance_key`]
    /// whenever the projection already holds the [`ProcessInstanceRow`] — it is
    /// semantically identical but avoids one point query per projected row. See
    /// [`resolve_root_from_row_with_cache`].
    pub fn root_of_row(&self, row: &ProcessInstanceRow) -> Key {
        let mut lookup = self.lookup.borrow_mut();
        let mut cache = self.cache.borrow_mut();
        resolve_root_from_row_with_cache(row, &mut **lookup, &mut cache)
    }

    /// Point lookup of the process-instance row for `key` through the same
    /// lookup the resolver walks, so a projection holding a resolver needs no
    /// second store handle (e.g. the user task's owning-instance suspension).
    pub fn process_instance(&self, key: Key) -> Option<ProcessInstanceRow> {
        let mut lookup = self.lookup.borrow_mut();
        (*lookup)(key)
    }
}

pub struct JobRow {
    pub key: Key,
    pub instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    pub job_type: String,
    pub state: JobState,
    pub retries: i32,
    pub worker: Option<String>,
    pub deadline_ms: Option<u64>,
    pub process_definition_id: String,
    pub process_definition_key: String,
    /// Ordinary BPMN-element job or an execution-listener job (ADR 0037). Only
    /// the display-relevant discriminant (kind + listener event type) is
    /// preserved in the read model; the listener index/scope are not projected.
    pub kind: JobKind,
    /// Wall-clock instant (epoch ms) the job was created, carried from
    /// [`crate::Event::JobCreated`]. `0` for jobs created before the engine
    /// recorded the field. Feeds the `/v2/jobs/statistics/*` `created` counters.
    pub created_at_ms: u64,
    /// Record-timestamp (epoch ms) of the most recent projected job event — the
    /// Camunda `lastUpdateTime` (#1344). Set on `JobCreated` and every subsequent
    /// projected job event (fail, timeout, retries update, timeout update, error,
    /// completion, cancellation). `None` for rows migrated from a pre-#1344
    /// database that never saw a fresh job event.
    pub last_update_ms: Option<u64>,
    /// Record-timestamp (epoch ms) of the active→terminal `JobCompleted` /
    /// `JobCanceled` transition — the Camunda `endTime` (#1344). `None` while the
    /// job is live, and for a job that reached a non-completing terminal state
    /// (failed / errored). Stamped once; a re-delivery of the terminal event is a
    /// no-op.
    pub end_ms: Option<u64>,
    /// Replay identity of the last projected job event (#1344): the
    /// engine-carried logical instant of the most recent event that had one
    /// (CREATED's `created_at`, ACTIVATED's `activated_at`), else `0`. Internal
    /// to the projection — it is the monotone floor that lets a replayed
    /// event be told from a genuine new one (which `state` alone cannot: lock
    /// expiry / a retryable failure / incident resolution all return a job to
    /// `Created`). `0` for legacy events and migrated rows.
    pub last_event_identity_ms: u64,
    /// Durable replay identity (#1347): the absolute, 1-based journal position
    /// of the most recent job event projected onto this row (`0` = none).
    /// Internal to the projection — every job event applies iff its position is
    /// strictly greater, so a replay at the same position is a no-op.
    pub last_event_position: u64,
    /// The declared read-set (`fetchVariables`) recorded on the most recent
    /// durable [`crate::Event::JobActivated`] for this job that declared a
    /// non-empty set — the variable names the worker was handed. Preserved across
    /// a later fetch-all re-activation (a declaration-free activation does not
    /// overwrite it). Engine-native read provenance for reification (issue #986).
    /// Empty when no durable activation has declared a set (fetch-all / undeclared
    /// reads), or when the job's activation was never durably recorded (e.g.
    /// leader-local activation, which does not export `JobActivated`).
    pub read_set: Vec<String>,
    pub lease_token: Option<String>,
    /// The owning process instance's `businessId` as it stood when this
    /// artifact was created (snapshot — a later assignment does not enrich it).
    pub business_id: Option<String>,
    /// The last worker-reported message from [`crate::Event::JobFailed`] /
    /// [`crate::Event::JobErrorThrown`] (Zeebe job `errorMessage`, #1327).
    pub error_message: Option<String>,
    /// The last thrown error code from [`crate::Event::JobErrorThrown`].
    pub error_code: Option<String>,
    /// Whether the last fail / thrown error left the job with retries > 0
    /// (Zeebe exporter `jobFailedWithRetriesLeft`).
    pub has_failed_with_retries_left: bool,
}

pub struct UserTaskRow {
    pub key: Key,
    pub instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    pub state: UserTaskState,
    pub assignee: Option<String>,
    pub candidate_groups: Vec<String>,
    pub candidate_users: Vec<String>,
    pub due_date: Option<String>,
    pub follow_up_date: Option<String>,
    pub priority: i32,
    pub created_at_ms: u64,
    pub process_definition_id: String,
    pub process_definition_key: String,
    pub process_definition_version: i32,
    pub form_key: Option<Key>,
    pub external_form_reference: Option<String>,
    /// The owning process instance's `businessId` as it stood when this
    /// artifact was created (snapshot — a later assignment does not enrich it).
    pub business_id: Option<String>,
}

pub struct IncidentRow {
    pub key: Key,
    pub instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    pub kind: IncidentKind,
    pub state: IncidentState,
    pub reason: String,
    pub job_key: Option<Key>,
    pub created_at_ms: u64,
    pub process_definition_id: String,
    pub process_definition_key: String,
}

/// A projected element (flow-node) instance record, materialized from the
/// engine's per-element lifecycle events (`ElementActivating`/`ElementActivated`
/// /`ElementCompleted`) for the element-instance query API. One row per element
/// instance the engine activates.
///
/// `start_date_ms`/`end_date_ms` are stamped at projection time (the lifecycle
/// events carry no engine-authored timestamp), so a full read-model rebuild from
/// the journal re-dates them; engine-authored element timestamps are a follow-up.
pub struct ElementInstanceRow {
    pub element_instance_key: Key,
    pub instance_key: Key,
    pub process_definition_id: String,
    pub process_definition_key: String,
    pub element_id: String,
    pub element_name: Option<String>,
    /// Camunda element `type` spelling (e.g. `SERVICE_TASK`), resolved from the
    /// deployed model via `definition_elements`; `UNKNOWN` when unresolved.
    pub element_type: String,
    pub state: ElementInstanceState,
    pub start_date_ms: u64,
    pub end_date_ms: Option<u64>,
    /// The scope-owning element instance (enclosing sub-process/multi-instance
    /// body), or `0` for the process-level scope.
    pub scope_key: Key,
    pub incident_key: Option<Key>,
    pub has_incident: bool,
    pub tenant_id: String,
}

/// A projected open message subscription: a running element instance parked on a
/// message catch (intermediate catch event, receive task or message boundary),
/// materialized from `MessageSubscriptionCreated`. Interrupting subscriptions are
/// dropped on `MessageCorrelated`/`RemoteMessageCorrelation`; a non-interrupting
/// boundary subscription stays open (it can correlate repeatedly) and is dropped
/// only on `MessageSubscriptionCanceled` or instance termination. Each correlation
/// is additionally recorded in `correlated_message_subscriptions`.
/// Feeds the MESSAGE variant of the element-instance wait-state API.
pub struct MessageSubscriptionRow {
    pub subscription_key: Key,
    pub instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    pub message_name: String,
    pub correlation_key: String,
    /// Projection-time timestamp (ms since epoch) of when this subscription row
    /// was first materialised; surfaces as `lastUpdatedDate` in the search API.
    pub created_at_ms: u64,
    /// The owning process instance's `businessId` as it stood when this
    /// artifact was created (snapshot — a later assignment does not enrich it).
    pub business_id: Option<String>,
}

/// A projected **message start event** subscription: the definition-scoped
/// subscription a deployed process's message start event holds, materialized
/// from `MessageStartSubscriptionCreated` (Camunda 8.10 `START_EVENT` type,
/// #1499). Keyed by message name — re-deploying a process with the same start
/// message replaces the row. Unlike a [`MessageSubscriptionRow`] it is not
/// bound to an instance (`instance_key`/`element_instance_key` are absent) and
/// never settles; it stays open for the life of the deployment. Carries the MCP
/// tool metadata the start event declared via `zeebe:properties`
/// (`io.camunda.tool:*`).
pub struct MessageStartSubscriptionRow {
    /// The stable, unique `messageSubscriptionKey` of this subscription,
    /// derived by [`message_start_subscription_key`] from
    /// `(process_definition_key, message_name)`. A process may declare several
    /// message start events, so the definition key alone is not unique.
    pub subscription_key: Key,
    /// The BPMN message name that triggers a new instance (the primary key).
    pub message_name: String,
    /// The definition (and version) whose instances this start event creates.
    pub process_definition_key: Key,
    pub process_id: String,
    /// The start event element a new instance begins at.
    pub start_element_id: String,
    /// The MCP tool name (`io.camunda.tool:name`), when the start event
    /// declares one.
    pub tool_name: Option<String>,
    /// The start event's `io.camunda.tool:*` zeebe:properties subset as a JSON
    /// object string (the wire representation of the REST `toolProperties`
    /// field). `"{}"` when the start event declares no tool properties.
    pub tool_properties: String,
    /// Projection-time timestamp (ms since epoch) of when this row was
    /// materialised; surfaces as `lastUpdatedDate` in the search API.
    pub created_at_ms: u64,
}

/// The kind of a non-job, non-message event wait (the TIMER / SIGNAL /
/// CONDITION variants of the element-instance wait-state API).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventWaitType {
    Timer,
    Signal,
    Condition,
}

impl EventWaitType {
    /// The stored `wait_type` code (also the spec's `waitStateType` value).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Timer => "TIMER",
            Self::Signal => "SIGNAL",
            Self::Condition => "CONDITION",
        }
    }

    fn parse(code: &str) -> Option<Self> {
        [Self::Timer, Self::Signal, Self::Condition]
            .into_iter()
            .find(|t| t.as_str() == code)
    }
}

/// A projected open timer / signal / conditional wait: a running element
/// instance parked on (or guarded by a boundary for) a timer, a signal
/// subscription or a conditional subscription. Materialized from
/// `TimerCreated` / `SignalSubscriptionCreated` /
/// `ConditionalSubscriptionCreated`; dropped when it settles (fires, correlates
/// or is cancelled) or its instance ends. A non-interrupting boundary signal or
/// condition stays open after firing, mirroring the engine (it can fire again).
pub struct EventWaitRow {
    /// The timer key or subscription key (one engine key space).
    pub wait_key: Key,
    pub wait_type: EventWaitType,
    pub instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    /// The signal name (SIGNAL) or condition expression (CONDITION); empty for
    /// a TIMER.
    pub detail: String,
    /// When a TIMER is due (ms since epoch); `None` for the other types.
    pub due_at_ms: Option<u64>,
}

/// A projected *correlated* message subscription: the historical record of a
/// message that correlated to an instance-scoped subscription, materialized from
/// `MessageCorrelated`/`RemoteMessageCorrelation` (capturing the message name and
/// correlation key from the open subscription row before it is dropped). Feeds
/// the `searchCorrelatedMessageSubscriptions` API. Unlike open subscriptions,
/// these rows are retained after the subscription settles.
pub struct CorrelatedMessageSubscriptionRow {
    pub message_key: Key,
    pub subscription_key: Key,
    pub instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    pub message_name: String,
    pub correlation_key: String,
    /// Projection-time timestamp (ms since epoch) of the correlation.
    pub correlation_time_ms: u64,
    /// The id of the partition that correlated the message.
    pub partition_id: i32,
    /// The owning process instance's `businessId` as it stood when this
    /// artifact was created (snapshot — a later assignment does not enrich it).
    pub business_id: Option<String>,
}

pub struct ProcessDefinitionRow {
    pub key: Key,
    pub process_id: String,
    pub version: i32,
    pub name: Option<String>,
    pub is_latest: bool,
    /// The version is suspended (#2177): no new instance can be created from it.
    pub suspended: bool,
}

pub struct VariableRow {
    pub key: Key,
    pub instance_key: Key,
    pub scope_key: Key,
    pub name: String,
    /// The variable's value as a serialized-JSON string (e.g. `"text"`, `42`,
    /// `true`), mirroring Camunda's wire representation.
    pub value: String,
    pub process_definition_id: String,
    pub process_definition_key: String,
}

/// A projected decision-instance record (one per evaluated decision in a
/// `businessRuleTask`'s decision evaluation), materialized from
/// [`Event::DecisionEvaluated`] for the DecisionInstance query API.
pub struct DecisionInstanceRow {
    /// `<decisionEvaluationKey>-<index>`, the decision instance's unique id.
    pub eval_instance_key: String,
    pub decision_evaluation_key: Key,
    /// 1-based index of this decision within its evaluation.
    pub idx: i64,
    pub decision_id: String,
    pub decision_key: Key,
    pub decision_name: String,
    /// Camunda decision type spelling (e.g. `DECISION_TABLE`).
    pub decision_type: String,
    pub version: i32,
    pub decision_requirements_id: String,
    pub decision_requirements_key: Key,
    pub root_decision_key: Key,
    pub instance_key: Key,
    pub element_instance_key: Key,
    /// The owning process definition key (decimal string), or empty when the
    /// instance row is not colocated in this shard.
    pub process_definition_key: String,
    /// Camunda decision-instance state spelling (`EVALUATED` / `FAILED`).
    pub state: String,
    pub evaluation_failure: Option<String>,
    pub evaluation_date_ms: u64,
    /// The decision output as a JSON-document string.
    pub result_json: String,
    /// Serialized `Vec<EvaluatedInput>` (engine-core DMN audit).
    pub inputs_json: String,
    /// Serialized `Vec<MatchedRule>` (engine-core DMN audit).
    pub rules_json: String,
    pub tenant_id: String,
    /// The owning process instance's `businessId` as it stood when this
    /// artifact was created (snapshot — a later assignment does not enrich it).
    pub business_id: Option<String>,
}

/// A projected decision-requirements-graph (one per DRG id, latest version).
#[derive(Debug, Clone)]
pub struct DecisionRequirementsRow {
    pub drg_id: String,
    pub drg_key: Key,
    pub name: String,
    pub version: i32,
    /// Synthesized `{drg_id}.dmn` (the engine does not retain the original name).
    pub resource_name: String,
    /// The verbatim DMN XML the graph was parsed from (empty for graphs built
    /// programmatically rather than parsed).
    pub xml: String,
}

/// A projected decision definition (one per decision id, latest version) with its
/// owning DRG's id/name/version denormalized in for querying.
#[derive(Debug, Clone)]
pub struct DecisionDefinitionRow {
    pub decision_id: String,
    pub decision_key: Key,
    pub name: String,
    pub version: i32,
    pub decision_requirements_key: Key,
    pub decision_requirements_id: String,
    pub decision_requirements_name: String,
    pub decision_requirements_version: i32,
}

/// A projected form row, one per deployed form version (keyed by `form_key`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormRow {
    pub form_id: String,
    pub form_key: Key,
    pub version: i32,
    pub schema: String,
    pub resource_name: String,
    pub tenant_id: String,
}

/// A projected generic-resource row, one per deployed resource version (keyed by
/// `resource_key`). For a generic resource `resource_id` equals `resource_name`
/// (the filename); versions increment per `resource_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourceRow {
    pub resource_key: Key,
    pub resource_id: String,
    pub resource_name: String,
    pub version: i32,
    pub version_tag: Option<String>,
    pub content: String,
    pub tenant_id: String,
}

/// The metadata-only projection of a generic-resource row — every column of
/// [`ResourceRow`] except the (potentially large) `content` blob. Used by the
/// list/search path (`searchResources`), whose response returns only metadata,
/// so it never pays to read `content` for every projected version. Full content
/// is reserved for the by-key endpoints (`getResource*`), mirroring how process
/// definitions list only `key/process_id/version` and fetch the BPMN `xml`
/// separately by key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourceMetaRow {
    pub resource_key: Key,
    pub resource_id: String,
    pub resource_name: String,
    pub version: i32,
    pub version_tag: Option<String>,
    pub tenant_id: String,
    /// The key of the deployment that created this resource version, when
    /// known. `None` only for a row projected before schema v17 (or seeded from
    /// a legacy engine snapshot whose `deployment_key` is `0`) — sorts as absent.
    pub deployment_key: Option<Key>,
}

/// Minimum `-wal` sidecar size (bytes) before the adaptive pruner spends a
/// `wal_checkpoint(TRUNCATE)`. Below this the raised autocheckpoint keeps the WAL
/// bounded, so the pruner skips the extra copy-back+truncate — cutting the former
/// ~5/s TRUNCATE storm (each a full-WAL copy-back into the random-access main DB)
/// down to an occasional file-space reclaim. Default 32 MiB, deliberately below
/// the autocheckpoint backstop so the pruner (off the exporter thread) does the
/// checkpointing first and the exporter's inline autocheckpoint rarely fires.
/// `NANOBPMN_READ_WAL_TRUNCATE_MB` overrides (0 = checkpoint on every pruner wake,
/// the pre-throttle behavior, for A/B).
#[cfg(feature = "native")]
fn read_wal_truncate_bytes() -> u64 {
    std::env::var("NANOBPMN_READ_WAL_TRUNCATE_MB")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(32)
        * 1024
        * 1024
}

/// Reads a SQLite database's size as `(file_bytes, live_bytes)` from its header:
/// `file_bytes = page_count × page_size` (the whole allocated file, freelist
/// included) and `live_bytes = (page_count − freelist_count) × page_size` (the
/// pages holding actual data). All three PRAGMAs are O(1) header reads, so this
/// is cheap enough for a hot loop.
///
/// This is the single canonical implementation of read-model space accounting.
/// The `server` crate re-exports it as `crate::sqlite_space::page_stats` so its
/// disk-relative retention / var-spill sizing reuse the exact same derivation
/// (no drift surface). Native-only: it underpins the server-only pruning and
/// disk-sizing methods below, none of which exist on the wasm (in-memory) build.
#[cfg(feature = "native")]
pub fn page_stats(conn: &Connection) -> (u64, u64) {
    let page_count: i64 = conn
        .query_row("PRAGMA page_count", [], |r| r.get(0))
        .unwrap_or(0);
    let freelist: i64 = conn
        .query_row("PRAGMA freelist_count", [], |r| r.get(0))
        .unwrap_or(0);
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |r| r.get(0))
        .unwrap_or(4096);
    let ps = page_size.max(0) as u64;
    let file = page_count.max(0) as u64 * ps;
    let live = (page_count - freelist).max(0) as u64 * ps;
    (file, live)
}

/// Result of one retention eviction batch (#1781): how many terminal instances
/// were evicted, their key range and their start-time span. Every batch is
/// summarised so history loss is never silent — the caller logs it and counts
/// it in a metric. `Default` is the empty batch (`count == 0`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EvictionSummary {
    /// Terminal instances evicted.
    pub count: usize,
    /// Smallest evicted process-instance key (`0` when `count == 0`).
    pub min_key: u64,
    /// Largest evicted process-instance key (`0` when `count == 0`).
    pub max_key: u64,
    /// Earliest `start_date_ms` among the evicted instances.
    pub min_start_ms: Option<u64>,
    /// Latest `start_date_ms` among the evicted instances.
    pub max_start_ms: Option<u64>,
}

impl EvictionSummary {
    /// Folds `other` into `self` (sum of counts, union of ranges).
    pub fn merge(&mut self, other: EvictionSummary) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        self.count += other.count;
        self.min_key = self.min_key.min(other.min_key);
        self.max_key = self.max_key.max(other.max_key);
        self.min_start_ms = opt_fold(self.min_start_ms, other.min_start_ms, u64::min);
        self.max_start_ms = opt_fold(self.max_start_ms, other.max_start_ms, u64::max);
    }
}

fn opt_fold(a: Option<u64>, b: Option<u64>, f: fn(u64, u64) -> u64) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(f(x, y)),
        (x, None) => x,
        (None, y) => y,
    }
}

/// The archive acknowledgement hook for archive-then-prune retention (#1781).
/// Called one or more times per eviction batch (sub-batches of at most
/// [`ARCHIVE_HOOK_MAX_BYTES`]) before any row is deleted, with one NDJSON line
/// per evicted instance (its full record: every row of every
/// [`PROCESS_INSTANCE_HISTORY_TABLES`] table). It runs outside the write lock
/// the projection uses, so slow archive I/O backpressures only the pruner. It
/// must return `Ok` only once the lines are durably stored; an `Err` abandons
/// the batch, so nothing is deleted that was not archived.
pub type ArchiveHook<'a, 'h> = &'a mut (dyn FnMut(&[String]) -> std::io::Result<()> + 'h);

/// Version of the archived-instance record shape written through
/// [`ArchiveHook`]. Bump on a breaking change to the record layout.
pub const ARCHIVE_RECORD_FORMAT: u32 = 1;

/// Why a retention eviction failed.
#[derive(Debug)]
pub enum PruneError {
    /// The SQLite eviction itself failed.
    Sql(rusqlite::Error),
    /// The archive did not acknowledge the batch; nothing was deleted.
    Archive(std::io::Error),
}

impl std::fmt::Display for PruneError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PruneError::Sql(e) => write!(f, "read-model eviction failed: {e}"),
            PruneError::Archive(e) => {
                write!(
                    f,
                    "history archive did not acknowledge the batch (nothing deleted): {e}"
                )
            }
        }
    }
}

impl std::error::Error for PruneError {}

/// A retention pass that failed part-way: `committed` is what earlier chunks
/// of the same pass already evicted (and, in archive mode, archived) before
/// `error` stopped it. Those chunks are committed, so the caller must still
/// record them; only the failing chunk was rolled back.
#[derive(Debug)]
pub struct PrunePassError {
    /// Evictions committed by this pass before the failure.
    pub committed: EvictionSummary,
    /// Why the pass stopped.
    pub error: PruneError,
}

impl std::fmt::Display for PrunePassError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} (after {} committed evictions)",
            self.error, self.committed.count
        )
    }
}

impl std::error::Error for PrunePassError {}

impl From<rusqlite::Error> for PruneError {
    fn from(e: rusqlite::Error) -> Self {
        PruneError::Sql(e)
    }
}

/// Converts one SQLite cell into JSON for an archived record: integers and
/// reals as numbers, text as a string, a blob as a lowercase hex string.
#[cfg(feature = "native")]
fn sql_cell_json(v: rusqlite::types::ValueRef<'_>) -> serde_json::Value {
    use rusqlite::types::ValueRef;
    match v {
        ValueRef::Null => serde_json::Value::Null,
        ValueRef::Integer(i) => serde_json::Value::from(i),
        ValueRef::Real(r) => serde_json::Value::from(r),
        ValueRef::Text(t) => serde_json::Value::from(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => {
            let mut hex = String::with_capacity(b.len() * 2);
            for byte in b {
                hex.push_str(&format!("{byte:02x}"));
            }
            serde_json::Value::from(hex)
        }
    }
}

/// Upper bound on the NDJSON bytes handed to the [`ArchiveHook`] in one call
/// (#1781): eviction streams records into sub-batches of at most this size, so
/// a batch of very large instances never materialises in memory at once. A
/// single record larger than the cap is delivered alone.
pub const ARCHIVE_HOOK_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Renders one instance's full record as an NDJSON line:
/// `{"format":1,"instanceKey":k,"tables":{table:[row,…]}}`, with every column
/// of every [`PROCESS_INSTANCE_HISTORY_TABLES`] row keyed by its column name.
/// Schema-agnostic, so a new column is archived without a code change, and the
/// table list is the same one eviction deletes from. Read back with
/// [`decode_archive_record`].
#[cfg(feature = "native")]
fn archive_line_for_instance(conn: &Connection, key: i64) -> rusqlite::Result<String> {
    let mut tables = serde_json::Map::new();
    for (table, column) in PROCESS_INSTANCE_HISTORY_TABLES {
        let mut stmt =
            conn.prepare_cached(&format!("SELECT * FROM {table} WHERE {column} = ?1"))?;
        let names: Vec<String> = stmt.column_names().map(|c| c.to_string()).collect();
        let mut rows = stmt.query(params![key])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let mut obj = serde_json::Map::with_capacity(names.len());
            for (i, name) in names.iter().enumerate() {
                obj.insert(name.clone(), sql_cell_json(row.get_ref(i)?));
            }
            out.push(serde_json::Value::Object(obj));
        }
        if !out.is_empty() {
            tables.insert((*table).to_string(), serde_json::Value::Array(out));
        }
    }
    Ok(serde_json::json!({
        "format": ARCHIVE_RECORD_FORMAT,
        // SQLite stores keys as i64; a high-partition key (bit 63 set) reads
        // back negative. Restore the public u64 identity.
        "instanceKey": key as Key,
        "tables": tables,
    })
    .to_string())
}

/// Streams the full records of `keys` to `hook` in sub-batches of at most
/// `max_bytes` NDJSON bytes (a single oversized record goes alone), so memory
/// is bounded by the cap rather than by the batch size.
///
/// Each sub-batch is captured in its own short read transaction that is
/// **closed before** `hook` runs (#1781): archive I/O (gzip + fsync on a
/// possibly slow or stalled mount) must never hold a read snapshot open, or it
/// would pin the WAL and stop checkpoints reclaiming frames while projection
/// keeps writing. Records in different sub-batches may come from different
/// snapshots; phase 2's per-record digest check is what guarantees deletes
/// match what was archived.
#[cfg(feature = "native")]
fn stream_archive_records(
    conn: &mut Connection,
    keys: &[i64],
    max_bytes: usize,
    hook: ArchiveHook<'_, '_>,
) -> Result<Vec<u64>, PruneError> {
    let mut digests = Vec::with_capacity(keys.len());
    let mut next = 0usize;
    while next < keys.len() {
        let mut buf: Vec<String> = Vec::new();
        let mut buf_bytes = 0usize;
        {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)?;
            while let Some(&key) = keys.get(next) {
                let line = archive_line_for_instance(&tx, key)?;
                let len = line.len().saturating_add(1);
                if !buf.is_empty() && buf_bytes.saturating_add(len) > max_bytes {
                    // Not consumed: re-read at the start of the next capture.
                    break;
                }
                digests.push(archive_line_digest(&line));
                buf_bytes = buf_bytes.saturating_add(len);
                buf.push(line);
                next += 1;
            }
            tx.commit()?;
        }
        // The capture transaction is closed here: no snapshot spans the hook.
        hook(&buf).map_err(PruneError::Archive)?;
    }
    Ok(digests)
}

/// Content digest of an archived record line, used by phase 2 of
/// [`prune_oldest_terminal`] to prove the rows it deletes are exactly the rows
/// phase 1 archived. `DefaultHasher::new()` is fixed-keyed, so the digest is
/// stable within the process (it is never persisted).
#[cfg(feature = "native")]
fn archive_line_digest(line: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    line.hash(&mut h);
    h.finish()
}

/// A decoded archived-instance record (#1781), whatever format wrote it.
#[derive(Debug, Clone, PartialEq)]
pub struct ArchivedInstance {
    /// The record format the line was written in.
    pub format: u32,
    /// The evicted process-instance key.
    pub instance_key: Key,
    /// Rows per instance-scoped table, each a JSON object keyed by column.
    pub tables: serde_json::Map<String, serde_json::Value>,
}

/// Why an archived line could not be decoded. Readers report and skip it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArchiveDecodeError {
    /// Not a JSON object.
    Malformed(String),
    /// A `format` this build has no reader for (written by a newer build).
    UnknownFormat(u64),
    /// A required field is missing or has the wrong type.
    Invalid(&'static str),
}

impl std::fmt::Display for ArchiveDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(e) => write!(f, "malformed archive record: {e}"),
            Self::UnknownFormat(v) => write!(f, "unknown archive record format {v}"),
            Self::Invalid(field) => write!(f, "archive record field `{field}` missing or invalid"),
        }
    }
}

impl std::error::Error for ArchiveDecodeError {}

/// Decodes one archived NDJSON line, dispatching on its `format`. Every format
/// ever written keeps a reader here (append an arm when bumping
/// [`ARCHIVE_RECORD_FORMAT`]; never remove one), so an archive written by an
/// older build stays readable.
pub fn decode_archive_record(line: &str) -> Result<ArchivedInstance, ArchiveDecodeError> {
    let v: serde_json::Value =
        serde_json::from_str(line).map_err(|e| ArchiveDecodeError::Malformed(e.to_string()))?;
    let serde_json::Value::Object(mut obj) = v else {
        return Err(ArchiveDecodeError::Malformed("not a JSON object".into()));
    };
    let format = obj
        .get("format")
        .and_then(serde_json::Value::as_u64)
        .ok_or(ArchiveDecodeError::Invalid("format"))?;
    match format {
        1 => decode_archive_record_v1(&mut obj),
        other => Err(ArchiveDecodeError::UnknownFormat(other)),
    }
}

fn decode_archive_record_v1(
    obj: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<ArchivedInstance, ArchiveDecodeError> {
    let instance_key = obj
        .get("instanceKey")
        .and_then(serde_json::Value::as_u64)
        .ok_or(ArchiveDecodeError::Invalid("instanceKey"))?;
    let tables = match obj.remove("tables") {
        Some(serde_json::Value::Object(t)) => t,
        _ => return Err(ArchiveDecodeError::Invalid("tables")),
    };
    if !tables.values().all(serde_json::Value::is_array) {
        return Err(ArchiveDecodeError::Invalid("tables"));
    }
    Ok(ArchivedInstance {
        format: 1,
        instance_key,
        tables,
    })
}

/// Evicts every instance listed in the TEMP `_evict` table from every
/// instance-scoped table ([`PROCESS_INSTANCE_HISTORY_TABLES`] — the single
/// canonical list, shared with history deletion so retention can never leave a
/// table's rows behind). Does not commit; the caller owns the transaction.
#[cfg(feature = "native")]
fn evict_marked_instances(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<EvictionSummary> {
    let (count, min_key, max_key, min_start, max_start): (
        i64,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
    ) = tx.query_row(
        "SELECT COUNT(*), MIN(e.key), MAX(e.key), MIN(p.start_date_ms), MAX(p.start_date_ms) \
         FROM _evict e LEFT JOIN process_instances p ON p.key = e.key",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )?;
    if count == 0 {
        return Ok(EvictionSummary::default());
    }
    for (table, column) in PROCESS_INSTANCE_HISTORY_TABLES {
        tx.execute(
            &format!("DELETE FROM {table} WHERE {column} IN (SELECT key FROM _evict)"),
            [],
        )?;
    }
    // Timestamps clamp at zero; keys are a bit-pattern round trip (a
    // high-partition key is stored as a negative i64) and must not be clamped.
    let clamp_ms = |v: Option<i64>| v.map(|x| x.max(0) as u64);
    let key_of = |v: Option<i64>| v.map(|x| x as Key).unwrap_or(0);
    Ok(EvictionSummary {
        count: count.max(0) as usize,
        min_key: key_of(min_key),
        max_key: key_of(max_key),
        min_start_ms: clamp_ms(min_start),
        max_start_ms: clamp_ms(max_start),
    })
}

/// Evicts up to `batch` of the **oldest** terminal instances (and their child
/// rows) in a single small transaction, returning a summary of what was evicted.
///
/// Unlike [`ReadStore::prune_terminal_instances`] this takes no keep-count and
/// does **no `OFFSET` scan**: `ORDER BY key ASC LIMIT batch` walks the primary
/// key index from the oldest key, and since the oldest instances are the ones
/// that completed long ago it collects a full batch after scanning ~`batch`
/// rows (plus any still-active stragglers). That makes each sweep O(batch)
/// rather than O(keep_target), so the decoupled pruner can outpace inserts even
/// while the exporter saturates the writer. Operates on a caller-owned
/// connection (the pruner's second connection to the shard) so it never blocks
/// the exporter's mutex; the two serialize only at SQLite's write lock, briefly,
/// per small batch. With `archive`, the batch is archived before it is deleted
/// and an archive failure rolls the whole batch back (#1781).
#[cfg(feature = "native")]
fn prune_oldest_terminal(
    conn: &mut Connection,
    batch: usize,
    archive: Option<ArchiveHook<'_, '_>>,
    write_lock: &Mutex<()>,
    archive_max_bytes: usize,
) -> Result<EvictionSummary, PruneError> {
    if batch == 0 {
        return Ok(EvictionSummary::default());
    }
    let select = format!(
        "SELECT key FROM process_instances WHERE {} ORDER BY key ASC LIMIT ?1",
        terminal_state_predicate("state")
    );
    let Some(hook) = archive else {
        let _write = write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        tx.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS _evict(key INTEGER PRIMARY KEY);
             DELETE FROM _evict;",
        )?;
        tx.execute(
            &format!("INSERT INTO _evict(key) {select}"),
            params![batch as i64],
        )?;
        let summary = evict_marked_instances(&tx)?;
        tx.commit()?;
        return Ok(summary);
    };
    // Phase 1 — archive, WITHOUT the write lock (#1781): the archive's gzip +
    // fsync I/O must never stall the projection, and each capture's read
    // transaction closes before archive I/O so it never pins the WAL. Terminal instances are NOT immutable
    // (e.g. `SetVariables` still projects onto them), so phase 1 also records a
    // digest of each archived record for phase 2 to revalidate.
    let keys: Vec<i64> = {
        let mut stmt = conn.prepare(&select)?;
        let rows = stmt.query_map(params![batch as i64], |r| r.get::<_, i64>(0))?;
        rows.collect::<rusqlite::Result<Vec<i64>>>()?
    };
    if keys.is_empty() {
        return Ok(EvictionSummary::default());
    }
    let digests = stream_archive_records(conn, &keys, archive_max_bytes, hook)?;
    // Phase 2 — delete under the write lock, only keys still present, terminal
    // AND whose current record is byte-identical to what phase 1 archived. A key
    // evicted meanwhile is skipped (the archive may then hold a duplicate, which
    // consumers dedupe); a key updated during archive I/O is kept for the next
    // sweep, which archives its new state — never a delete of unarchived data.
    let _write = write_lock.lock().unwrap_or_else(|e| e.into_inner());
    let tx = conn.transaction()?;
    tx.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS _evict(key INTEGER PRIMARY KEY);
         DELETE FROM _evict;",
    )?;
    {
        let mut ins = tx.prepare(&format!(
            "INSERT INTO _evict(key) SELECT key FROM process_instances \
             WHERE key = ?1 AND {}",
            terminal_state_predicate("state")
        ))?;
        for (k, digest) in keys.iter().zip(&digests) {
            if archive_line_digest(&archive_line_for_instance(&tx, *k)?) == *digest {
                ins.execute(params![k])?;
            }
        }
    }
    let summary = evict_marked_instances(&tx)?;
    tx.commit()?;
    Ok(summary)
}

/// The read model. Wraps a single SQLite connection behind a mutex: SQLite
/// serializes writes anyway, and this keeps the projection (exporter thread) and
/// the queries (request handlers) on one shared database — including for the
/// `:memory:` backend, where separate connections would not see each other's
/// data. The mutex is independent of the engine lock, so reads never contend
/// with engine writes.
pub struct ReadStore {
    conn: Mutex<Connection>,
    /// In-process write-coordination lock shared by the two independent SQLite
    /// writers on this shard's WAL file: the exporter (`export`, on `conn`) and
    /// the decoupled adaptive pruner (`adaptive_prune_once`, on the separate
    /// connection from `prune_connection`). WAL permits only one writer, so a
    /// long pruner delete + `wal_checkpoint(TRUNCATE)` would otherwise trip the
    /// other connection's `busy_timeout` and surface as `database is locked`
    /// (dropped/retried export batches — see #96/#97). Gating both writers on
    /// this mutex turns that cross-connection SQLite lock race into a cheap
    /// in-process wait, so their writes interleave cleanly and never error.
    /// Held only around actual write statements and short enough (the pruner
    /// acquires it per delete chunk) that neither side is starved; reads
    /// (`page_stats`, request-handler queries) never take it.
    write_lock: Mutex<()>,
    /// The shard's on-disk path (None for `:memory:`). Retained so the decoupled
    /// adaptive pruner can open its own second connection to the same WAL file and
    /// evict on an independent schedule, rather than competing for CPU with
    /// projection inside the single exporter thread. Only the `native` backend's
    /// server-only orchestration reads it; the wasm (in-memory) build never has a
    /// path, so the field is inert there.
    #[cfg_attr(not(feature = "native"), allow(dead_code))]
    path: Option<PathBuf>,
    /// Path of the co-located **durable terminal-audit archive** (issue #831), or
    /// `None` for `:memory:` stores and for the archive store itself (which never
    /// nests an archive). Completed/terminal instances are copied here as they
    /// become terminal, so that history survives a below-floor snapshot
    /// reprojection (#732) — the reprojection only recovers *live* instances from
    /// the engine snapshot, and terminal instances lived **only** in the read
    /// model. See [`ReadStore::archive_terminal_instances`] /
    /// [`ReadStore::replay_terminal_archive`].
    archive_path: Option<PathBuf>,
}

/// Result of projecting a batch of events into the read model.
pub struct ExportOutcome {
    /// Keys of instances that made a *genuine* Active->terminal transition in
    /// this batch (idempotent re-deliveries excluded). Used to evict hot engine
    /// state exactly once per instance.
    pub terminal_keys: Vec<Key>,
    /// Exact net change to the in-flight instance gauge for this batch:
    /// `+genuine_creates - genuine_terminals`. Because it counts only real state
    /// transitions (never raw event occurrences), re-delivered create/terminal
    /// events contribute zero, so the gauge cannot drift under idempotent replay.
    pub inflight_delta: i64,
}

impl ReadStore {
    /// Opens the read store at `path`, or an in-memory database when `path` is
    /// `None`. A persistent database whose schema version lags is brought current
    /// via **non-destructive additive migration** ([`reconcile_to_schema`]), so
    /// existing rows are preserved (issue #831). A destructive drop-and-recreate
    /// is reserved for the case where the live schema is genuinely incompatible
    /// with an additive migration (or cannot be read); a subsequent rebuild from
    /// the journal then repopulates it.
    pub fn open(path: Option<&Path>) -> rusqlite::Result<Self> {
        Self::open_inner(path, true)
    }

    /// Co-located durable terminal-audit archive path for a read-model file:
    /// `read-model.sqlite` -> `read-model.terminal-archive.sqlite` (issue #831).
    fn terminal_archive_path(base: &Path) -> PathBuf {
        let stem = base
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "read-model".into());
        let name = match base.extension() {
            Some(ext) => format!("{stem}.terminal-archive.{}", ext.to_string_lossy()),
            None => format!("{stem}.terminal-archive"),
        };
        base.with_file_name(name)
    }

    /// Opens the read store. When `with_archive` and the store is file-backed, a
    /// co-located durable terminal-audit archive is opened once (creating/migrating
    /// its schema — it shares [`SCHEMA`], so it benefits from the same additive
    /// migrations and is never destructively wiped) and its path is retained.
    fn open_inner(path: Option<&Path>, with_archive: bool) -> rusqlite::Result<Self> {
        let conn = backend::open_connection(path)?;
        let archive_path = match (with_archive, path) {
            (true, Some(p)) => {
                let ap = Self::terminal_archive_path(p);
                // Open once to create/migrate the archive schema and prove it is
                // writable, then drop the connection — capture/replay re-attach it.
                Self::open_inner(Some(&ap), false)?;
                Some(ap)
            }
            _ => None,
        };
        let store = Self {
            conn: Mutex::new(conn),
            write_lock: Mutex::new(()),
            path: path.map(|p| p.to_path_buf()),
            archive_path,
        };
        store.ensure_schema()?;
        // A persistent store whose schema already matched is opened without any
        // write so far, so a read-only file (or directory) would not surface
        // until the first exporter batch — where it logs "attempt to write a
        // readonly database" every time and silently never advances the read
        // model. Probe writability now so that case fails fast at startup.
        if path.is_some() {
            store.check_writable()?;
        }
        // One-time capture of any terminal history that predates the archive, so
        // it is durable from the first boot of this fix (issue #831).
        if with_archive && path.is_some() {
            store.backfill_terminal_archive();
            // #1948: finish any archive retraction a crash left queued.
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(e) = drain_archive_retractions(&conn, store.archive_path.as_deref()) {
                tracing::warn!(
                    error = %e,
                    "failed to drain queued terminal-archive retractions at open \
                     (#1948); archive replay retries before restoring history"
                );
            }
            // #2147: the write-through queue is TEMP, so a crash between the
            // projection commit and the archive copy drops it; reconcile.
            if let Some(archive) = store.archive_path.as_deref()
                && let Err(e) = copy_correlations_to_archive(&conn, archive, false)
            {
                tracing::warn!(
                    error = %e,
                    "failed to reconcile correlation history into the durable \
                     audit archive at open (#2147)"
                );
            }
        }
        Ok(store)
    }

    /// Performs a trivial no-op write to confirm the database (and the directory
    /// it lives in) are writable. A self-assignment changes no data but still
    /// opens a write transaction and creates the rollback journal, exercising
    /// both file and directory permissions.
    fn check_writable(&self) -> rusqlite::Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute("UPDATE meta SET v = v WHERE k = 'schema_fingerprint'", [])?;
        Ok(())
    }

    fn ensure_schema(&self) -> rusqlite::Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        Self::ensure_schema_on(&conn)
    }

    /// Brings the database at `conn` up to [`SCHEMA`] **non-destructively**
    /// (issue #831). Three cases:
    ///
    /// * **Fresh** (no user tables): create the whole schema from [`SCHEMA`] and
    ///   stamp `schema_version`/`exported_position = 0`.
    /// * **Already current** (`meta.schema_version == SCHEMA_VERSION`): nothing to
    ///   do — the fast path on every warm restart.
    /// * **Older, or a legacy fingerprint-only database**: additively reconcile
    ///   the live schema up to [`SCHEMA`] (add missing tables/columns/indexes,
    ///   never dropping data) and stamp the new version. `exported_position` is
    ///   preserved, so the projection is **not** reset below the compaction floor
    ///   — this is exactly the case that used to wipe completed history.
    fn ensure_schema_on(conn: &Connection) -> rusqlite::Result<()> {
        let user_tables = list_user_tables(conn)?;
        if user_tables.is_empty() {
            create_fresh_schema(conn)?;
            return Ok(());
        }
        let stored_version: Option<i64> = conn
            .query_row("SELECT v FROM meta WHERE k = 'schema_version'", [], |r| {
                r.get(0)
            })
            .optional()
            .unwrap_or(None);
        if stored_version == Some(SCHEMA_VERSION) {
            return Ok(());
        }
        // Older (or legacy fingerprint-only) database: migrate forward without
        // dropping any data. If the live schema is genuinely incompatible with an
        // additive migration (e.g. a foreign table missing a NOT NULL column that
        // cannot be back-filled), fall back to a destructive rebuild — the #732
        // below-floor recovery then reprojects live instances from the engine
        // snapshot. Additive evolution (the common case) never reaches this.
        if let Err(migrate_err) = reconcile_to_schema(conn) {
            tracing::warn!(
                error = %migrate_err,
                "read-model schema could not be additively migrated to the current \
                 version; rebuilding from scratch (live instances are recovered by the \
                 engine-snapshot reprojection, issue #732/#831)"
            );
            rebuild_schema_preserving_retractions(conn, RebuildKeep::CorrelationSnapshots)?;
            return Ok(());
        }
        // Stamp version monotonically (never downgrade a database written by a
        // newer binary) and keep the fingerprint row in sync for tooling. Seed
        // `exported_position` only if absent — a warm database keeps its cursor,
        // so the projection is never reset below the compaction floor.
        // `event_waits` (v9) is projected from `*Created` events only, so a store
        // migrated from before v9 has no rows for waits armed before the upgrade.
        // Flag it; the boot catch-up backfills them from the engine snapshot
        // (`backfill_pending_event_waits`) before replaying the journal tail.
        if stored_version.is_none_or(|v| v < EVENT_WAITS_SCHEMA_VERSION) {
            conn.execute(
                "INSERT OR REPLACE INTO meta (k, v) VALUES (?1, 1)",
                params![EVENT_WAITS_BACKFILL_KEY],
            )?;
        }
        // The job replay-identity floor (`last_event_identity_ms`, v12) is added
        // by the reconcile above as `0` on every existing row, and a normal
        // restart resumes from `exported_position` WITHOUT reseeding from engine
        // state — so a migrated row would keep the disabled (`0`) floor while the
        // journal tail replays. A replayed `JobCreated` (`created_at > 0`) would
        // then pass the strict-newer gate over a job that had genuinely advanced
        // before the upgrade and RETURNED to `Created` (lock expiry / retryable
        // failure), regressing its retries and `lastUpdateTime`. Backfill the
        // floor from the best instant the migrated row already carries: a
        // pre-#1344 database has no `last_update_ms`, so `created_at_ms` (the
        // job's genuine creation instant) is the only available lower bound. It
        // is exact for a never-activated job (floor == creation identity, so the
        // replayed genuine CREATED re-stamps the SAME value — a no-op) and the
        // tightest available bound for a previously-activated one (the genuine
        // activation instant is not recoverable from the migrated row). A legacy
        // (`created_at_ms == 0`) row keeps floor `0`, preserving the pre-field
        // last-writer-wins behaviour the `0` floor documents.
        //
        // The pre-#1347 overlap window this bound left open (a job activated
        // and then returned to `Created` before the upgrade, whose activation
        // instant is unrecoverable) is closed by the v13 durable-position
        // backfill below, which holds any replay at or below the warm cursor.
        // `message_start_subscriptions` (v15) is likewise projected from
        // creation events only: flag the same boot-time engine-state backfill
        // so already-deployed message start subscriptions are not missing
        // from search after a warm upgrade.
        if stored_version.is_none_or(|v| v < MESSAGE_START_SUBSCRIPTIONS_SCHEMA_VERSION) {
            conn.execute(
                "INSERT OR REPLACE INTO meta (k, v) VALUES (?1, 1)",
                params![MESSAGE_START_SUBSCRIPTIONS_BACKFILL_KEY],
            )?;
            rekey_legacy_start_correlations(conn)?;
        }
        if stored_version.is_none_or(|v| v < JOB_REPLAY_FLOOR_SCHEMA_VERSION) {
            conn.execute(
                "UPDATE jobs SET last_event_identity_ms = \
                 MAX(COALESCE(last_event_identity_ms, 0), COALESCE(created_at_ms, 0))",
                [],
            )?;
        }
        // #1347: rows migrated across v13 receive `last_event_position = 0`. Each
        // already reflects every journal event below the warm cursor, so the
        // exact durable floor is that cursor — this closes the pre-#1347
        // migration overlap window (a job activated and returned to `Created`
        // before the upgrade): any replay of an event at or below the cursor is
        // now held, while every event the exporter delivers past it applies.
        if stored_version.is_none_or(|v| v < JOB_EVENT_POSITION_SCHEMA_VERSION) {
            stamp_job_positions_to_cursor(conn)?;
        }
        // #1494: a terminal row projected before the single backward-clock
        // policy can carry `created_at_ms > end_ms` (a backward clock
        // adjustment or a legacy batch-time creation fallback), while a clean
        // reseed of the same job bounds creation by the retained terminal
        // instant (`bounded_creation`). Bound those rows in place — the same
        // `MIN(created_at_ms, end_ms)` the event-driven terminal projection
        // applies — so a warm upgrade converges with a reseed without
        // replaying the journal. Only `created_at_ms` moves: the terminal
        // instant (`end_ms`, `last_update_ms`) and the replay floors
        // (`last_event_identity_ms`, `last_event_position`) are preserved, so
        // terminal history and replay identity are untouched.
        if stored_version.is_none_or(|v| v < JOB_TERMINAL_CREATION_BOUND_SCHEMA_VERSION) {
            conn.execute(
                "UPDATE jobs SET created_at_ms = MIN(created_at_ms, end_ms) \
                 WHERE end_ms IS NOT NULL AND created_at_ms > end_ms",
                [],
            )?;
        }
        if stored_version.is_none_or(|v| v < MESSAGE_START_POSITION_SCHEMA_VERSION) {
            conn.execute(
                "UPDATE message_start_subscriptions SET last_event_position = \
                 MAX(last_event_position, \
                 COALESCE((SELECT v FROM meta WHERE k = 'exported_position'), 0))",
                [],
            )?;
        }
        if stored_version.is_none_or(|v| v < MESSAGE_SUBSCRIPTION_POSITION_SCHEMA_VERSION) {
            stamp_message_subscription_positions_to_cursor(conn)?;
        }
        if stored_version.is_none_or(|v| v < VARIABLE_KEY_SCHEMA_VERSION) {
            rekey_variables(conn)?;
        }
        if stored_version.is_none_or(|v| v < DECISION_VERSIONS_SCHEMA_VERSION) {
            backfill_decision_versions(conn)?;
        }
        // The backfill restores only the latest version of each id; every
        // older version the engine still retains is added from the engine
        // snapshot at boot (#1954), without resetting any other table.
        if stored_version.is_none_or(|v| v < DECISION_VERSIONS_SCHEMA_VERSION) {
            conn.execute(
                "INSERT OR REPLACE INTO meta (k, v) VALUES (?1, 1)",
                params![DEFINITION_VERSIONS_BACKFILL_KEY],
            )?;
        }
        // A pre-tombstone store reconciles the engine's deletions after its
        // journal catch-up (#2278, see [`DELETION_RECONCILE_KEY`]).
        if stored_version.is_none_or(|v| v < DELETION_TOMBSTONES_SCHEMA_VERSION) {
            conn.execute(
                "INSERT OR REPLACE INTO meta (k, v) VALUES (?1, 1)",
                params![DELETION_RECONCILE_KEY],
            )?;
        }
        let new_version = stored_version.map_or(SCHEMA_VERSION, |v| v.max(SCHEMA_VERSION));
        conn.execute(
            "INSERT INTO meta (k, v) VALUES ('schema_version', ?1) \
             ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            params![new_version],
        )?;
        conn.execute(
            "INSERT INTO meta (k, v) VALUES ('schema_fingerprint', ?1) \
             ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            params![schema_fingerprint()],
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO meta (k, v) VALUES ('exported_position', 0)",
            [],
        )?;
        Ok(())
    }

    /// How many journal events have already been durably projected. A boot
    /// catch-up replays only events at or after this offset.
    pub fn exported_position(&self) -> usize {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let v: i64 = conn
            .query_row(
                "SELECT v FROM meta WHERE k = 'exported_position'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        v.max(0) as usize
    }

    /// Advances `exported_position` by `n` events **without** projecting them
    /// into the instance/variable tables. Used by the remote-only projection
    /// sink: the heavy projection is offloaded to a remote target, but this
    /// shard is still the journal-compaction watermark keeper, so it must track
    /// how far the log has been handed off. This is a single integer `UPDATE`
    /// (tens of bytes of WAL) per batch — negligible next to full projection —
    /// so it removes the read model's dominant disk cost while keeping the
    /// compaction watermark honest. `n == 0` is a no-op.
    ///
    /// NOTE: like `export`, the watermark advances once the batch has been
    /// handed to the sink, not once a remote target has durably acknowledged it;
    /// ack-gated advancement (so a crash cannot compact past an un-acked batch)
    /// is a later milestone (see issue #133).
    pub fn advance_exported(&self, n: usize) -> rusqlite::Result<()> {
        if n == 0 {
            return Ok(());
        }
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE meta SET v = v + ?1 WHERE k = 'exported_position'",
            params![n as i64],
        )?;
        Ok(())
    }

    /// Drops **every** user table and recreates the schema from scratch,
    /// resetting `exported_position` to 0. This is the sole remaining
    /// *destructive* rebuild path (contrast [`ReadStore::ensure_schema`], which is
    /// now additive — issue #831). It is used only when the persisted position is
    /// ahead of the journal (a corrupt or truncated log), forcing a full rebuild
    /// by replay, or by the below-floor reprojection recovery (issue #732), which
    /// immediately reseeds from the authoritative engine snapshot afterwards.
    ///
    /// The drop set is derived from `sqlite_master` (not a hand-maintained list,
    /// which silently drifts as `SCHEMA` gains tables), so it can never fall
    /// behind `SCHEMA`.
    ///
    /// The terminal-audit archive is kept in full, including its correlation
    /// history rows (#2147): for an instance evicted below the snapshot floor
    /// the archive is the only durable copy, so no rebuild may delete it. A
    /// replay that reuses a key overwrites the archived row through
    /// `INSERT OR REPLACE` with the replayed (newer) row for that key.
    pub fn reset(&self) -> rusqlite::Result<()> {
        // Serialize against the adaptive pruner's separate connection in-process
        // (see `write_lock`), exactly like `export`/`advance_exported`: `reset`
        // performs destructive DDL, so running it concurrently with a pruning /
        // export / replay WAL writer would race SQLite's lock and trip
        // `database is locked`.
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // #1948: a queued archive retraction survives the reset, so the archive
        // replay that typically follows still honours the deletion.
        // #2045: a replay-from-journal rebuild re-derives every correlation
        // snapshot, so stale ones must not survive to shadow the replayed rows.
        rebuild_schema_preserving_retractions(&conn, RebuildKeep::RetractionsOnly)
    }

    /// Like [`ReadStore::reset`], but keeps the consumption-time correlation
    /// definition snapshots (#2045). For the below-floor reseed (#732) only: the
    /// engine snapshot it reseeds from cannot rebuild those immutable facts, and
    /// no journal replay re-derives them. Never use it before a replay from the
    /// journal start — see [`ReadStore::reset`].
    pub fn reset_for_reseed(&self) -> rusqlite::Result<()> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // #2147: archive every correlation history row first, so write-through
        // work a crash or a failed copy dropped is not lost with the tables.
        // Fail closed: if the copy fails, abort before the destructive rebuild,
        // since rows missing from the archive could not be reconstructed.
        if let Some(archive) = &self.archive_path {
            copy_correlations_to_archive(&conn, archive, false)?;
        }
        rebuild_schema_preserving_retractions(&conn, RebuildKeep::ReseedState)
    }

    /// Projects a batch of consecutive journal `events` into the store in one
    /// transaction and advances `exported_position` by `events.len()`. Returns
    /// the keys of instances that completed in this batch, so the caller can
    /// evict them from hot engine state. Projection is idempotent, so replaying
    /// an overlapping prefix is safe. Takes event references so a caller batching
    /// several `Arc<Vec<Event>>` can project them without deep-copying payloads.
    pub fn export(&self, events: &[&Event]) -> rusqlite::Result<ExportOutcome> {
        // Serialize against the adaptive pruner's separate connection in-process
        // (see `write_lock`) so the two WAL writers never race SQLite's lock and
        // trip `database is locked`; this is a cheap uncontended lock on the
        // common path (pruner idle) and a short wait when the pruner is active.
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // #1948: a deletion removes the live rows at its own LOG POSITION (so a
        // descendant projected earlier in this batch is reached through its
        // still-present parent) and queues the resolved tree in the
        // archive-retraction outbox, all in the SAME main-store transaction
        // that advances the cursor — one file, so crash-atomic. The archive is
        // attached (read-only, for the union walk) only for batches that carry
        // a deletion, and is retracted by the outbox drain after the commit.
        let has_deletion = !history_deletions(events.iter().copied()).is_empty();
        let archived = match self.archive_path.as_deref() {
            Some(a) if a.exists() && has_deletion => {
                attach_archive(&conn, a)?;
                true
            }
            _ => false,
        };
        let enqueue = self.archive_path.is_some();
        let result = Self::export_in(&mut conn, events, archived, enqueue);
        if archived {
            let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
        }
        let (terminal_keys, inflight_delta) = result?;
        if has_deletion
            && let Err(e) = drain_archive_retractions(&conn, self.archive_path.as_deref())
        {
            // The deletion is committed and queued; the outbox is drained again
            // before anything can restore archived history (open / reset /
            // archive replay), so this is retried, never lost.
            tracing::warn!(
                error = %e,
                "failed to retract deleted history from the terminal archive \
                 (#1948); queued for retry"
            );
        }
        // Durably archive any newly-terminal instances (issue #831) so their
        // audit history survives a below-floor snapshot reprojection, which can
        // only recover *live* instances from the engine snapshot. Best-effort: a
        // capture failure must never fail the (already-committed) projection or
        // stall the exporter, so it is logged and swallowed — the read model still
        // holds the terminal rows until they are pruned, and the next reprojection
        // path degrades to the prior (#732) behaviour for anything unarchived.
        // #2147: correlation history (possibly of an instance on another
        // shard) is written through to the archive as it is projected.
        if let Err(e) = archive_pending_correlations(&conn, self.archive_path.as_deref()) {
            tracing::warn!(
                error = %e,
                "failed to write correlation history to the durable audit archive \
                 (#2147); retried on the next export"
            );
        }
        if !terminal_keys.is_empty()
            && let Some(archive) = &self.archive_path
            && let Err(e) = copy_terminal_to_archive(&conn, archive, &terminal_keys)
        {
            tracing::warn!(
                error = %e,
                count = terminal_keys.len(),
                "failed to write terminal instances to the durable audit archive \
                 (issue #831); the read model still holds them until pruned"
            );
        }
        Ok(ExportOutcome {
            terminal_keys,
            inflight_delta,
        })
    }

    /// The transactional core of [`Self::export`]: projects `events` in one
    /// transaction and advances the cursor. Each history deletion retracts its
    /// tree from the live store at its own log position (walking the archive
    /// too when `archived`) and, when `enqueue`, queues it in the
    /// archive-retraction outbox — inside the same transaction (#1948).
    fn export_in(
        conn: &mut Connection,
        events: &[&Event],
        archived: bool,
        enqueue: bool,
    ) -> rusqlite::Result<(Vec<Key>, i64)> {
        let tx = conn.transaction()?;
        let mut terminal_keys = Vec::new();
        let mut inflight_delta: i64 = 0;
        let now = now_ms();
        // #1347: each event's durable identity is its absolute, 1-based journal
        // position — the cursor before this batch plus its offset. Read inside
        // the same transaction that advances the cursor, so it is exact.
        let base: i64 = tx
            .query_row(
                "SELECT v FROM meta WHERE k = 'exported_position'",
                [],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        for (i, &event) in events.iter().enumerate() {
            let position = base.max(0) as u64 + i as u64 + 1;
            if (archived || enqueue)
                && let Event::ProcessInstanceHistoryDeleted { instance_key } = event
            {
                retract_history_tree(&tx, archived, enqueue, *instance_key)?;
            }
            let d = project(&tx, event, position, now)?;
            inflight_delta += d;
            // Collect only GENUINE terminal transitions (d < 0) for hot-state
            // eviction; a re-delivered terminal (d == 0) was already evicted.
            if d < 0
                && let Event::ProcessInstanceCompleted { instance_key }
                | Event::ProcessInstanceTerminated { instance_key } = event
            {
                terminal_keys.push(*instance_key);
            }
        }
        tx.cexecute(
            "UPDATE meta SET v = v + ?1 WHERE k = 'exported_position'",
            params![events.len() as i64],
        )?;
        tx.commit()?;
        Ok((terminal_keys, inflight_delta))
    }

    /// Copies every terminal instance currently in the read model into the
    /// durable archive **once** (issue #831), gated by a `meta` flag so it runs a
    /// single time per (re)built read model. This captures history that completed
    /// *before* the archive existed — the exact merlin.local data that was
    /// unrecoverable — so it becomes durable on the first boot of a binary carrying
    /// this fix, not only for instances that complete afterwards. Best-effort: a
    /// failure is logged and swallowed so it never blocks startup.
    fn backfill_terminal_archive(&self) {
        let Some(archive) = &self.archive_path else {
            return;
        };
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let done: i64 = conn
            .query_row(
                "SELECT v FROM meta WHERE k = 'terminal_archive_backfilled'",
                [],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None)
            .unwrap_or(0);
        if done >= TERMINAL_ARCHIVE_BACKFILL_VERSION {
            return;
        }
        let result = (|| -> rusqlite::Result<()> {
            attach_archive(&conn, archive)?;
            let copy = (|| -> rusqlite::Result<()> {
                let terminal = terminal_state_predicate("state");
                let pi_cols =
                    shared_column_list(&conn, "main", "terminal_archive", "process_instances")?;
                conn.execute(
                    &format!(
                        "INSERT OR IGNORE INTO terminal_archive.process_instances ({pi_cols}) \
                         SELECT {pi_cols} FROM main.process_instances WHERE {terminal}"
                    ),
                    [],
                )?;
                for table in TERMINAL_ARCHIVE_DEP_TABLES {
                    let cols = shared_column_list(&conn, "main", "terminal_archive", table)?;
                    conn.execute(
                        &format!(
                            "INSERT OR IGNORE INTO terminal_archive.{table} ({cols}) \
                             SELECT {cols} FROM main.{table} WHERE instance_key IN \
                             (SELECT key FROM main.process_instances WHERE {terminal})"
                        ),
                        [],
                    )?;
                }
                // #2147: a foreign (message-shard) correlation row has no
                // instance here, so the terminal filter above misses it.
                let cols = shared_column_list(
                    &conn,
                    "main",
                    "terminal_archive",
                    "correlated_message_subscriptions",
                )?;
                conn.execute(
                    &format!(
                        "INSERT OR REPLACE INTO terminal_archive.correlated_message_subscriptions \
                         ({cols}) SELECT {cols} FROM main.correlated_message_subscriptions"
                    ),
                    [],
                )?;
                Ok(())
            })();
            let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
            copy?;
            conn.execute(
                "INSERT INTO meta (k, v) VALUES ('terminal_archive_backfilled', ?1) \
                 ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                params![TERMINAL_ARCHIVE_BACKFILL_VERSION],
            )?;
            Ok(())
        })();
        if let Err(e) = result {
            tracing::warn!(
                error = %e,
                "failed to backfill pre-existing terminal history into the durable \
                 audit archive (issue #831); newly-completing instances are still archived"
            );
        }
    }

    /// #1948 review: retracts the history of every instance deleted by a
    /// [`Event::ProcessInstanceHistoryDeleted`] in `events` from BOTH the live
    /// store and the durable terminal archive (one union descendant walk).
    /// Recovery paths that advance the cursor over a surviving journal tail
    /// WITHOUT exporting it (compacted-gap reprojection) must call this after
    /// restoring the archive, or a committed-but-unexported deletion would leave
    /// restored history searchable. Idempotent.
    pub fn retract_deleted_history<'a>(
        &self,
        events: impl IntoIterator<Item = &'a Event>,
    ) -> rusqlite::Result<()> {
        let deleted = history_deletions(events);
        if deleted.is_empty() {
            return Ok(());
        }
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        delete_history_from_archive(&conn, self.archive_path.as_deref(), &deleted)
    }

    /// Replays the durable terminal-audit archive (issue #831) into this shard,
    /// restoring completed/terminal instances (and their user tasks, variables and
    /// decision evaluations) that a snapshot reprojection could not recover from
    /// the live-only engine snapshot. `INSERT OR IGNORE` so a live row from the
    /// snapshot is never clobbered by an older archived copy. Returns the number
    /// of process instances restored. A no-op for `:memory:` stores or when the
    /// archive file does not yet exist.
    pub fn replay_terminal_archive(&self) -> rusqlite::Result<usize> {
        let Some(archive) = &self.archive_path else {
            return Ok(0);
        };
        if !archive.exists() {
            return Ok(0);
        }
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // #1948: never restore history whose deletion is still queued for the
        // archive — drain first, and fail closed if that is impossible.
        drain_archive_retractions(&conn, Some(archive))?;
        attach_archive(&conn, archive)?;
        let restored = (|| -> rusqlite::Result<usize> {
            let pi_cols =
                shared_column_list(&conn, "terminal_archive", "main", "process_instances")?;
            let n = conn.execute(
                &format!(
                    "INSERT OR IGNORE INTO main.process_instances ({pi_cols}) \
                     SELECT {pi_cols} FROM terminal_archive.process_instances"
                ),
                [],
            )?;
            for table in TERMINAL_ARCHIVE_DEP_TABLES {
                let cols = shared_column_list(&conn, "terminal_archive", "main", table)?;
                conn.execute(
                    &format!(
                        "INSERT OR IGNORE INTO main.{table} ({cols}) \
                         SELECT {cols} FROM terminal_archive.{table}"
                    ),
                    [],
                )?;
            }
            Ok(n)
        })();
        let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
        restored
    }

    /// Whether this store was migrated across the #1954 upgrade boundary
    /// ([`DECISION_VERSIONS_SCHEMA_VERSION`]) and still awaits
    /// [`Self::backfill_retained_definition_versions`].
    pub fn definition_versions_backfill_pending(&self) -> rusqlite::Result<bool> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        Ok(conn
            .query_row(
                "SELECT v FROM meta WHERE k = ?1",
                params![DEFINITION_VERSIONS_BACKFILL_KEY],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some())
    }

    /// Adds every DRG/decision version the engine `state` retains to the
    /// per-key version tables of a store migrated across the #1954 upgrade
    /// boundary, then clears the pending flag. Strictly additive (`INSERT OR
    /// IGNORE` into the two version tables only): every other projection —
    /// decision evaluations, completed-element rows, terminal history — and
    /// the export cursor are left untouched, so the caller resumes the normal
    /// journal replay afterwards. Call it BEFORE replaying the tail the
    /// `state` already reflects (a replayed deploy is an idempotent upsert and
    /// a replayed deletion removes the row). No-op returning `false` when no
    /// backfill is pending.
    pub fn backfill_retained_definition_versions(
        &self,
        state: &nanobpmn_engine_core::State,
    ) -> rusqlite::Result<bool> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        let pending = tx
            .query_row(
                "SELECT v FROM meta WHERE k = ?1",
                params![DEFINITION_VERSIONS_BACKFILL_KEY],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some();
        if !pending {
            return Ok(false);
        }
        for dep in state
            .decision_requirements_versions
            .values()
            .chain(state.decision_requirements.values())
        {
            tx.execute(
                "INSERT OR IGNORE INTO decision_requirements_versions \
                 (drg_key, drg_id, name, version, resource_name, xml) \
                 VALUES (?1, ?2, ?3, ?4, '', ?5)",
                params![
                    dep.key as i64,
                    dep.drg.id,
                    dep.drg.name,
                    dep.version,
                    dep.drg.xml
                ],
            )?;
        }
        for dep in state
            .decision_versions
            .values()
            .chain(state.decisions.values())
        {
            tx.execute(
                "INSERT OR IGNORE INTO decision_definition_versions \
                 (decision_key, decision_id, name, version, decision_requirements_key) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    dep.key as i64,
                    dep.decision_id,
                    dep.decision_name,
                    dep.version,
                    dep.decision_requirements_key as i64
                ],
            )?;
        }
        tx.execute(
            "DELETE FROM meta WHERE k = ?1",
            params![DEFINITION_VERSIONS_BACKFILL_KEY],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Reconciles the engine's resource deletions into a store migrated
    /// across [`DELETION_TOMBSTONES_SCHEMA_VERSION`] (#2278), then clears the
    /// pending flag. Call it AFTER the journal catch-up has replayed every
    /// event `state` reflects: a pre-tombstone store may have re-projected a
    /// stale deploy record after its deletion, and only the engine's final
    /// state is authoritative about that — but applying it before the replay
    /// would remove rows the replayed suffix still reads (a migration target
    /// deleted later in the suffix). Each deletion is idempotent (a row the
    /// store never held deletes nothing). No-op returning `false` when no
    /// reconciliation is pending.
    pub fn reconcile_engine_deletions(
        &self,
        state: &nanobpmn_engine_core::State,
    ) -> rusqlite::Result<bool> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        let pending = tx
            .query_row(
                "SELECT v FROM meta WHERE k = ?1",
                params![DELETION_RECONCILE_KEY],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some();
        if !pending {
            return Ok(false);
        }
        for (key, kind) in &state.deleted_resources {
            project_resource_deleted(&tx, *key, *kind)?;
        }
        insert_deletion_tombstones(&tx, state)?;
        tx.execute(
            "DELETE FROM meta WHERE k = ?1",
            params![DELETION_RECONCILE_KEY],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Backfills `event_waits` (and, independently, `message_start_subscriptions`)
    /// from the boot engine `state` if this store was migrated from a schema
    /// predating it (see [`Self::ensure_schema_on`]), then clears the pending
    /// flag(s). Call it BEFORE replaying the journal tail
    /// the `state` already reflects: replaying a `*Created` for a backfilled
    /// wait is a no-op and a later settle event deletes it, so the result
    /// matches a full projection. Returns whether a backfill ran.
    pub fn backfill_pending_event_waits(
        &self,
        state: &nanobpmn_engine_core::State,
    ) -> rusqlite::Result<bool> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        let pending = tx
            .query_row(
                "SELECT v FROM meta WHERE k = ?1",
                params![EVENT_WAITS_BACKFILL_KEY],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some();
        if pending {
            project_event_waits_from_state(&tx, state)?;
            tx.execute(
                "DELETE FROM meta WHERE k = ?1",
                params![EVENT_WAITS_BACKFILL_KEY],
            )?;
        }
        let start_pending = tx
            .query_row(
                "SELECT v FROM meta WHERE k = ?1",
                params![MESSAGE_START_SUBSCRIPTIONS_BACKFILL_KEY],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some();
        if start_pending {
            project_message_start_subscriptions_from_state(&tx, state, now_ms())?;
            tx.execute(
                "DELETE FROM meta WHERE k = ?1",
                params![MESSAGE_START_SUBSCRIPTIONS_BACKFILL_KEY],
            )?;
        }
        tx.commit()?;
        Ok(pending || start_pending)
    }

    /// Rebuilds this (reset) shard's rows from a boot engine [`State`] snapshot,
    /// WITHOUT advancing `exported_position` — the caller then plants the cursor
    /// at the absolute event count this `State` already reflects (typically
    /// `total_events`). Used only by the below-compaction-floor recovery
    /// path (issue #732), where the journal events that would replay into the read
    /// model have been compacted away but the authoritative engine snapshot still
    /// holds every live entity. Idempotent — reused rows are guarded with
    /// `ON CONFLICT ... DO NOTHING` (mirroring the event projector), so it is
    /// safe over a freshly `reset()` shard.
    pub fn seed_from_engine_state(
        &self,
        state: &nanobpmn_engine_core::State,
    ) -> rusqlite::Result<()> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        project_engine_state(&tx, state, now_ms())?;
        tx.commit()?;
        Ok(())
    }

    /// Raises every job row's durable replay floor (#1347) to the current
    /// `exported_position`. Call after materialising rows wholesale from a source
    /// that already reflects every event below the cursor — the engine-state
    /// reseed ([`ReadStore::seed_from_engine_state`] + cursor plant) — so a later
    /// re-delivery of an event at or below the cursor is held, exactly as for
    /// rows built by projection.
    pub fn stamp_job_positions_to_cursor(&self) -> rusqlite::Result<()> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        stamp_job_positions_to_cursor(&conn)?;
        // The same floor for the open message waits (#2037) the reseed
        // materialised, so an at-or-below-cursor ack never re-points them.
        stamp_message_subscription_positions_to_cursor(&conn)
    }

    /// Caps retained *terminal* (Completed/Terminated) process instances at
    /// `max_keep`, deleting the oldest beyond the cap together with all their
    /// dependent rows (variables, jobs, incidents, user tasks). Active instances
    /// are never touched. Returns the number of instances evicted.
    ///
    /// This bounds read-model memory to the working set instead of letting it
    /// grow without limit with cumulative throughput: without it, every
    /// completed instance — and its full variable payload — is retained forever,
    /// so a long-running engine's memory climbs indefinitely even with no active
    /// processes. An in-memory (`:memory:`) store never returns freed pages to
    /// the OS, so the win is *prevention* — pruning continuously keeps the page
    /// arena from ballooning in the first place (freed pages are reused by new
    /// instances). `max_keep == 0` disables pruning (unbounded history, the
    /// default — see `NANOBPMN_HISTORY_MAX_INSTANCES`).
    ///
    /// Terminal instances are ordered by `key`, which is monotonic in creation
    /// order, so the most recently created terminal instances are retained.
    ///
    /// `max_delete` bounds a single sweep to the *oldest* `max_delete` terminal
    /// instances beyond `max_keep` (0 = unbounded). This is essential when a
    /// store that has grown well past budget first crosses the retention
    /// watermark: pruning the entire backlog in one transaction would build a
    /// multi-gigabyte WAL and block this shard's single exporter thread for
    /// seconds, during which the unbounded exporter channel backs up with events
    /// and process RSS explodes. Bounding each sweep keeps every prune transaction
    /// small and quick so the exporter stays responsive; a backlog is worked down
    /// gently across successive sweeps, while steady-state sweeps (only a
    /// prune-threshold's worth of new completions exceed `max_keep`) delete a
    /// small batch and the store holds flat. After a non-empty sweep the WAL is
    /// checkpoint-truncated so it does not accumulate the freed pages.
    #[cfg(feature = "native")]
    pub fn prune_terminal_instances(
        &self,
        max_keep: usize,
        max_delete: usize,
    ) -> rusqlite::Result<EvictionSummary> {
        if max_keep == 0 {
            return Ok(EvictionSummary::default());
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        // Materialize the keys to evict: of the terminal instances beyond the most
        // recent `max_keep` (inner `LIMIT -1 OFFSET max_keep` = "all but the newest
        // max_keep"), take the OLDEST `max_delete` of them (outer `ORDER BY key ASC
        // LIMIT`). `max_delete == 0` => `LIMIT -1` (unbounded).
        tx.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS _evict(key INTEGER PRIMARY KEY);
             DELETE FROM _evict;",
        )?;
        let del_limit: i64 = if max_delete == 0 {
            -1
        } else {
            max_delete as i64
        };
        tx.execute(
            &format!(
                "INSERT INTO _evict(key) \
                 SELECT key FROM ( \
                   SELECT key FROM process_instances WHERE {} \
                   ORDER BY key DESC LIMIT -1 OFFSET ?1 \
                 ) ORDER BY key ASC LIMIT ?2",
                terminal_state_predicate("state")
            ),
            params![max_keep as i64, del_limit],
        )?;
        let summary = evict_marked_instances(&tx)?;
        if summary.count == 0 {
            tx.commit()?;
            return Ok(summary);
        }
        tx.commit()?;
        // Return the WAL's freed pages to a bounded size — but only once it has
        // grown meaningfully. TRUNCATE-ing after every sweep copies the whole WAL
        // back into the random-access main DB and was a dominant write-amplifier;
        // size-gating it (default 32 MiB) keeps the WAL bounded via the raised
        // autocheckpoint and reclaims file space only occasionally. TRUNCATE is
        // best-effort: a concurrent reader can hold it back, and that is fine —
        // the next sweep retries.
        if self.wal_len_bytes() >= read_wal_truncate_bytes() {
            let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        }
        Ok(summary)
    }

    // --- queries used by the search/get handlers ---

    /// The on-disk size of this shard's SQLite database in bytes, as
    /// `(file_bytes, live_bytes)`: `file_bytes` is the total allocated file
    /// (`page_count × page_size`, including freelist pages SQLite keeps for
    /// reuse and does not return to the OS without `VACUUM`); `live_bytes`
    /// excludes the freelist (`(page_count − freelist_count) × page_size`) and
    /// tracks the actual data. Adaptive retention keeps `live_bytes` near its
    /// budget by evicting old terminal instances; `file_bytes` stays at the
    /// high-watermark (freed pages are reused, not returned to the OS) and so
    /// plateaus rather than growing without bound.
    #[cfg(feature = "native")]
    pub fn db_page_stats(&self) -> (u64, u64) {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        page_stats(&conn)
    }

    /// Opens a second connection to this shard's database file for the decoupled
    /// adaptive pruner (see [`prune_oldest_terminal`]). Returns `Ok(None)` for an
    /// in-memory store (a second connection would be a distinct empty database),
    /// so the caller keeps pruning inline in that case. This connection's delete
    /// transactions are serialized against the exporter by the shared in-process
    /// [`ReadStore::write_lock`] (see [`ReadStore::adaptive_prune_once`]), so the
    /// two writers never race SQLite's WAL lock; `busy_timeout` remains only as a
    /// backstop for any writer this process does not coordinate (e.g. an external
    /// reader holding a checkpoint back).
    #[cfg(feature = "native")]
    pub fn prune_connection(&self) -> rusqlite::Result<Option<Connection>> {
        let Some(path) = self.path.as_ref() else {
            return Ok(None);
        };
        let conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(Some(conn))
    }

    /// Runs one adaptive-prune wake on the pruner's own `conn`. Cheap when under
    /// budget: a single O(1) `page_stats` read and return. When `live_bytes`
    /// reaches `high_bytes`, evicts the oldest terminal instances in `batch`
    /// chunks until `live_bytes` falls to `low_bytes` (hysteresis prevents
    /// per-insert thrashing), or `max_deletes` rows have been evicted this wake
    /// (bounds how long the write lock is held away from the exporter), or no
    /// terminal instances remain. Returns a summary of the evicted batch (count,
    /// key range, completion-time span) so the caller can record the loss. With
    /// `archive` (archive-then-prune, #1781), each chunk is handed to the hook
    /// before it is deleted; a hook error rolls that chunk back and is returned,
    /// so nothing unarchived is ever deleted. The error carries the chunks this
    /// pass already committed ([`PrunePassError::committed`]).
    #[cfg(feature = "native")]
    pub fn adaptive_prune_once(
        &self,
        conn: &mut Connection,
        high_bytes: u64,
        low_bytes: u64,
        batch: usize,
        max_deletes: usize,
        mut archive: Option<ArchiveHook<'_, '_>>,
    ) -> Result<EvictionSummary, PrunePassError> {
        let mut total = EvictionSummary::default();
        let (_, live) = page_stats(conn);
        if live < high_bytes {
            return Ok(total);
        }
        while total.count < max_deletes {
            let (_, live) = page_stats(conn);
            if live <= low_bytes {
                break;
            }
            let want = batch.min(max_deletes - total.count);
            // Gate each delete chunk on the shared in-process write lock so the
            // pruner's connection never writes to the WAL while the exporter's
            // does (no `database is locked`); the lock is released between chunks
            // so the exporter interleaves and is never starved for a whole wake.
            // The write lock is taken inside, for the delete only: archive I/O
            // runs outside it so it never blocks the exporter (#1781).
            let evicted = {
                match prune_oldest_terminal(
                    conn,
                    want,
                    archive.as_deref_mut(),
                    &self.write_lock,
                    ARCHIVE_HOOK_MAX_BYTES,
                ) {
                    Ok(evicted) => evicted,
                    // Earlier chunks of this pass are committed: report them
                    // with the error so the caller still records them.
                    Err(error) => {
                        return Err(PrunePassError {
                            committed: total,
                            error,
                        });
                    }
                }
            };
            if evicted.count == 0 {
                break;
            }
            total.merge(evicted);
        }
        // Checkpointing is deferred to the size-gated `maybe_checkpoint_wal`
        // (called every pruner wake): TRUNCATE-ing the whole WAL back into the
        // random-access main DB after *every* delete sweep was a dominant source
        // of read-model write amplification.
        Ok(total)
    }

    /// Size of this shard's `-wal` sidecar file in bytes (0 if absent / in-memory).
    /// An O(1) `stat`; cheap enough for the pruner's per-wake gate.
    #[cfg(feature = "native")]
    fn wal_len_bytes(&self) -> u64 {
        let Some(path) = self.path.as_ref() else {
            return 0;
        };
        let mut wal = path.clone().into_os_string();
        wal.push("-wal");
        std::fs::metadata(std::path::PathBuf::from(wal))
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// Size-gated WAL checkpoint, run once per pruner wake on the pruner's own
    /// connection (off the exporter's hot path). When the `-wal` sidecar has grown
    /// to at least [`read_wal_truncate_bytes`], TRUNCATE-checkpoints it back into
    /// the main DB and reclaims the WAL file space; otherwise a no-op. This
    /// concentrates all checkpoint copy-back into infrequent, coalesced passes
    /// instead of a per-delete-sweep storm, and keeps those passes off the single
    /// exporter thread so projection never stalls mid-checkpoint. Returns whether
    /// a checkpoint ran. Best-effort: a concurrent reader can hold TRUNCATE back,
    /// which is fine — the next wake retries.
    #[cfg(feature = "native")]
    pub fn maybe_checkpoint_wal(&self, conn: &Connection) -> bool {
        self.checkpoint_wal_if_larger_than(conn, read_wal_truncate_bytes())
    }

    /// Core of [`maybe_checkpoint_wal`] with an explicit byte threshold (so tests
    /// can exercise the gate without racing a process-global env var).
    #[cfg(feature = "native")]
    fn checkpoint_wal_if_larger_than(&self, conn: &Connection, threshold: u64) -> bool {
        if self.path.is_none() {
            return false;
        }
        if self.wal_len_bytes() < threshold {
            return false;
        }
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        true
    }

    /// Total number of process instances (active + terminal) in this shard, via
    /// a live `COUNT(*)`. This is O(rows), so the adaptive-retention caller must
    /// only invoke it when a shard is over its byte budget (never on the
    /// below-budget ramp) and throttle it in time — a naive event-count proxy is
    /// unsafe here because projection is idempotent/re-delivered, so counting
    /// `ProcessInstanceCreated` events over-counts the deduplicated rows and
    /// inflates the keep target until pruning silently evicts nothing.
    pub fn instance_count(&self) -> usize {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row("SELECT COUNT(*) FROM process_instances", [], |r| {
            r.get::<_, i64>(0)
        })
        .map(|n| n.max(0) as usize)
        .unwrap_or(0)
    }

    /// The number of non-terminal (Active) process instances currently in the
    /// read model. Used once at startup to seed the in-flight backpressure gauge
    /// after a journal replay, so the watermark reflects recovered work.
    pub fn active_instance_count(&self) -> usize {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT COUNT(*) FROM process_instances WHERE state = 0",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map(|n| n as usize)
        .unwrap_or(0)
    }

    /// Reconciles orphaned `Active` rows against authoritative engine state.
    ///
    /// A read row can be stranded in `Active` (`state = 0`) when its CREATE was
    /// projected here but the matching terminal event never was — e.g. this shard
    /// projected the create while it led the partition, then leadership moved and
    /// the completion was applied+exported by the *new* leader, so the terminal
    /// transition never reached this read model. Such a row inflates
    /// [`active_instance_count`](Self::active_instance_count) — and hence the
    /// in-flight admission gauge it seeds at boot — forever, even though the
    /// engine holds no such live instance (the engine evicts an instance the
    /// instant it reaches a terminal state).
    ///
    /// `live` is the set of instance keys the engine actually holds (hot ∪ cold)
    /// for the partitions this shard covers. Every `Active` row whose key is
    /// absent from `live` is transitioned to `Completed` (best effort: the engine
    /// evicted it on reaching a terminal state, and completion is the dominant
    /// drain path). The `WHERE state = 0` guard makes this idempotent and safe to
    /// race with a genuinely in-flight completion event: whichever applies first
    /// transitions the row, the other is a no-op, so the instance is counted
    /// exactly once. Returns the number of rows reconciled — the amount by which
    /// the in-flight gauge was over-counting.
    pub fn reconcile_orphaned_active(&self, live: &std::collections::BTreeSet<Key>) -> usize {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let active: Vec<i64> = {
            let mut stmt = match conn.prepare("SELECT key FROM process_instances WHERE state = 0") {
                Ok(s) => s,
                Err(_) => return 0,
            };
            let rows = match stmt.query_map([], |r| r.get::<_, i64>(0)) {
                Ok(r) => r,
                Err(_) => return 0,
            };
            rows.filter_map(|r| r.ok()).collect()
        };
        let orphans: Vec<i64> = active
            .into_iter()
            .filter(|k| !live.contains(&(*k as Key)))
            .collect();
        if orphans.is_empty() {
            return 0;
        }
        let tx = match conn.transaction() {
            Ok(t) => t,
            Err(_) => return 0,
        };
        let completed = instance_state_code(ProcessInstanceState::Completed);
        let resolved = incident_state_code(IncidentState::Resolved);
        let active_inc = incident_state_code(IncidentState::Active);
        let mut reconciled = 0usize;
        for k in &orphans {
            if let Ok(1) = tx.cexecute(
                "UPDATE process_instances SET state = ?2, has_incident = 0 \
                 WHERE key = ?1 AND state = 0",
                params![*k, completed],
            ) {
                reconciled += 1;
            }
            // Close any still-open incident so the reconciled instance does not
            // surface as having an open incident.
            let _ = tx.cexecute(
                "UPDATE incidents SET state = ?2 WHERE instance_key = ?1 AND state = ?3",
                params![*k, resolved, active_inc],
            );
        }
        if tx.commit().is_err() {
            return 0;
        }
        reconciled
    }

    /// One page of process instances, newest first (`key DESC` — keys are
    /// monotonic), skipping `offset` rows and returning at most `limit`. Rides
    /// the integer PRIMARY KEY index, so it is `O(offset + limit)` in SQLite —
    /// the unfiltered console instance list must never load and sort every row
    /// in memory (that made the console hang on large datasets, #2169).
    pub fn newest_process_instances(&self, offset: usize, limit: usize) -> Vec<ProcessInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(NEWEST_PROCESS_INSTANCES_SQL)
            .or_corrupt("prepare newest_process_instances");
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let offset = i64::try_from(offset).unwrap_or(i64::MAX);
        let rows = stmt
            .query_map(params![limit, offset], map_instance)
            .or_corrupt("query newest_process_instances");
        rows.filter_map(Result::ok).collect()
    }

    pub fn process_instances(&self) -> Vec<ProcessInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(PROCESS_INSTANCES_SQL)
            .or_corrupt("prepare process_instances");
        let rows = stmt
            .query_map([], map_instance)
            .or_corrupt("query process_instances");
        rows.filter_map(Result::ok).collect()
    }

    /// The parent process instance of `key` across the live store AND the
    /// durable terminal archive (#1948): retention can prune an intermediate
    /// call-activity child into the archive while its descendants stay live, so
    /// ancestry resolved from the live store alone breaks at the pruned link.
    /// This mirrors the live+archive hierarchy that history deletion walks.
    /// `Ok(None)` when `key` is a root or unknown to both stores.
    pub fn try_parent_process_instance_key_any(&self, key: Key) -> rusqlite::Result<Option<Key>> {
        const SQL: &str =
            "SELECT parent_process_instance_key FROM process_instances WHERE key = ?1";
        let live: Option<Option<i64>> = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.query_row(SQL, params![key as i64], |r| r.get(0))
                .optional()?
        };
        if let Some(parent) = live {
            return Ok(parent.map(|p| p as Key));
        }
        let Some(archive) = self.archive_path.as_deref().filter(|a| a.exists()) else {
            return Ok(None);
        };
        let conn =
            Connection::open_with_flags(archive, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let archived: Option<Option<i64>> = conn
            .query_row(SQL, params![key as i64], |r| r.get(0))
            .optional()?;
        Ok(archived.flatten().map(|p| p as Key))
    }

    /// A process instance across the live store AND the durable terminal
    /// archive (#1948): retention prunes ended instances from the live store
    /// into the archive, and such an instance's history must still be
    /// deletable, so existence for deletion is resolved over both. The archive
    /// only ever holds terminal instances. `Ok(None)` when unknown to both.
    pub fn try_process_instance_any(
        &self,
        key: Key,
    ) -> rusqlite::Result<Option<ProcessInstanceRow>> {
        if let Some(row) = self.try_process_instance(key)? {
            return Ok(Some(row));
        }
        let Some(archive) = self.archive_path.as_deref().filter(|a| a.exists()) else {
            return Ok(None);
        };
        let conn =
            Connection::open_with_flags(archive, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.query_row(
            PROCESS_INSTANCE_BY_KEY_SQL,
            params![key as i64],
            map_instance,
        )
        .optional()
    }

    /// Every process instance across the live store AND the durable terminal
    /// archive (#1948), deduplicated by key (the live row wins). This is the
    /// candidate set for history DELETION, which must reach instances that
    /// retention already pruned into the archive — the same existence domain
    /// [`Self::try_process_instance_any`] resolves for a single key.
    pub fn try_process_instances_any(&self) -> rusqlite::Result<Vec<ProcessInstanceRow>> {
        let mut rows = self.process_instances();
        let Some(archive) = self.archive_path.as_deref().filter(|a| a.exists()) else {
            return Ok(rows);
        };
        let live: std::collections::HashSet<Key> = rows.iter().map(|r| r.key).collect();
        let conn =
            Connection::open_with_flags(archive, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut stmt = conn.prepare(PROCESS_INSTANCES_SQL)?;
        for row in stmt.query_map([], map_instance)? {
            let row = row?;
            if !live.contains(&row.key) {
                rows.push(row);
            }
        }
        Ok(rows)
    }

    pub fn process_instance(&self, key: Key) -> Option<ProcessInstanceRow> {
        self.try_process_instance(key)
            .or_corrupt("query process_instance")
    }

    /// Keys of every live instance whose derived state is `Suspended`, in one
    /// query (the `isSuspended` user-task filter's bulk index, instead of one
    /// point lookup per owning instance). Rows decode through `map_instance`,
    /// so terminal-state precedence is the same single derivation.
    pub fn suspended_process_instance_keys(&self) -> Vec<Key> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(SUSPENDED_PROCESS_INSTANCES_SQL)
            .or_corrupt("prepare suspended process_instances");
        let rows = stmt
            .query_map([], map_instance)
            .or_corrupt("query suspended process_instances");
        rows.filter_map(Result::ok)
            .filter(|r| r.state == ProcessInstanceState::Suspended)
            .map(|r| r.key)
            .collect()
    }

    /// Look up a process instance, distinguishing absence from a failed read.
    ///
    /// Static SQL and an ensured schema make a *prepare*/decode failure a
    /// corruption signal, but a file-backed page read can still fail at runtime
    /// with `SQLITE_IOERR` — this fallible path lets a caller propagate that
    /// instead of taking the infallible wrapper's fail-fast panic (#1357).
    pub fn try_process_instance(&self, key: Key) -> rusqlite::Result<Option<ProcessInstanceRow>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            PROCESS_INSTANCE_BY_KEY_SQL,
            params![key as i64],
            map_instance,
        )
        .optional()
    }

    /// Resolves `key`'s `rootProcessInstanceKey` (issue #977) by walking the
    /// `parentProcessInstanceKey` chain via this store's own point lookups. A
    /// call-activity hierarchy is partition-co-located — the engine mints a child
    /// on its parent's partition (`compose_key(self.partition_id, …)` in
    /// `engine-core`), so the whole parent → child → grandchild chain lives in a
    /// single store — hence a single-store walk resolves the true top-level root
    /// without any cross-partition routing. Delegates to the shared
    /// [`resolve_root_process_instance_key`] so this shares the gateway's exact
    /// algorithm.
    pub fn root_process_instance_key(&self, key: Key) -> Key {
        resolve_root_process_instance_key(key, |k| self.process_instance(k))
    }

    pub fn jobs(&self) -> Vec<JobRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!("SELECT {JOB_COLS} FROM jobs"))
            .or_corrupt("prepare jobs");
        let rows = stmt.query_map([], map_job).or_corrupt("query jobs");
        rows.filter_map(Result::ok).collect()
    }

    pub fn user_tasks(&self) -> Vec<UserTaskRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!("SELECT {USER_TASK_COLS} FROM user_tasks"))
            .or_corrupt("prepare user_tasks");
        let rows = stmt
            .query_map([], map_user_task)
            .or_corrupt("query user_tasks");
        rows.filter_map(Result::ok).collect()
    }

    pub fn user_task(&self, key: Key) -> Option<UserTaskRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!("SELECT {USER_TASK_COLS} FROM user_tasks WHERE key = ?1"),
            params![key as i64],
            map_user_task,
        )
        .optional()
        .or_corrupt("query user_task")
    }

    pub fn incidents(&self) -> Vec<IncidentRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!("SELECT {INCIDENT_COLS} FROM incidents"))
            .or_corrupt("prepare incidents");
        let rows = stmt
            .query_map([], map_incident)
            .or_corrupt("query incidents");
        rows.filter_map(Result::ok).collect()
    }

    pub fn incident(&self, key: Key) -> Option<IncidentRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!("SELECT {INCIDENT_COLS} FROM incidents WHERE key = ?1"),
            params![key as i64],
            map_incident,
        )
        .optional()
        .or_corrupt("query incident")
    }

    /// All element-instance rows in this shard.
    pub fn element_instances(&self) -> Vec<ElementInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {ELEMENT_INSTANCE_COLS} FROM element_instances"
            ))
            .or_corrupt("prepare element_instances");
        let rows = stmt
            .query_map([], map_element_instance)
            .or_corrupt("query element_instances");
        rows.filter_map(Result::ok).collect()
    }

    /// A single element instance by its key.
    pub fn element_instance(&self, key: Key) -> Option<ElementInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!(
                "SELECT {ELEMENT_INSTANCE_COLS} FROM element_instances WHERE element_instance_key = ?1"
            ),
            params![key as i64],
            map_element_instance,
        )
        .optional()
        .or_corrupt("query element_instance")
    }

    /// The `Active` element instances for one process instance (its live token
    /// positions). Selects by `instance_key` via `idx_element_instances_instance`
    /// and filters to the `Active` state code in SQL, so this stays O(rows for
    /// this instance) rather than scanning every element instance in the shard.
    pub fn active_element_instances(&self, instance_key: Key) -> Vec<ElementInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {ELEMENT_INSTANCE_COLS} FROM element_instances \
                 WHERE instance_key = ?1 AND state = ?2"
            ))
            .or_corrupt("prepare active_element_instances");
        let rows = stmt
            .query_map(
                params![
                    instance_key as i64,
                    element_instance_state_code(ElementInstanceState::Active)
                ],
                map_element_instance,
            )
            .or_corrupt("query active_element_instances");
        rows.filter_map(Result::ok).collect()
    }

    /// All open message subscriptions in this shard (MESSAGE wait states).
    pub fn message_subscriptions(&self) -> Vec<MessageSubscriptionRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {MESSAGE_SUBSCRIPTION_COLS} FROM message_subscriptions"
            ))
            .or_corrupt("prepare message_subscriptions");
        let rows = stmt
            .query_map([], map_message_subscription)
            .or_corrupt("query message_subscriptions");
        rows.filter_map(Result::ok).collect()
    }

    /// All message **start event** subscriptions in this shard (the
    /// definition-scoped `START_EVENT` subscriptions, #1499), keyed by message
    /// name.
    pub fn message_start_subscriptions(&self) -> Vec<MessageStartSubscriptionRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {MESSAGE_START_SUBSCRIPTION_COLS} FROM message_start_subscriptions"
            ))
            .or_corrupt("prepare message_start_subscriptions");
        let rows = stmt
            .query_map([], map_message_start_subscription)
            .or_corrupt("query message_start_subscriptions");
        rows.filter_map(Result::ok).collect()
    }

    /// All open timer / signal / conditional waits in this shard.
    pub fn event_waits(&self) -> Vec<EventWaitRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT wait_key, wait_type, instance_key, element_instance_key, element_id, \
                 detail, due_at_ms FROM event_waits",
            )
            .or_corrupt("prepare event_waits");
        let rows = stmt
            .query_map([], |r| {
                let code: String = r.get(1)?;
                let Some(wait_type) = EventWaitType::parse(&code) else {
                    return Ok(None);
                };
                Ok(Some(EventWaitRow {
                    wait_key: r.get::<_, i64>(0)? as Key,
                    wait_type,
                    instance_key: r.get::<_, i64>(2)? as Key,
                    element_instance_key: r.get::<_, i64>(3)? as Key,
                    element_id: r.get(4)?,
                    detail: r.get(5)?,
                    due_at_ms: r.get::<_, Option<i64>>(6)?.map(|v| v.max(0) as u64),
                }))
            })
            .or_corrupt("query event_waits");
        rows.filter_map(|r| r.ok().flatten()).collect()
    }

    /// All correlated (historical) message subscriptions in this shard.
    pub fn correlated_message_subscriptions(&self) -> Vec<CorrelatedMessageSubscriptionRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS} FROM correlated_message_subscriptions"
            ))
            .or_corrupt("prepare correlated_message_subscriptions");
        let rows = stmt
            .query_map([], map_correlated_message_subscription)
            .or_corrupt("query correlated_message_subscriptions");
        rows.filter_map(Result::ok).collect()
    }

    /// Every consumption-time definition snapshot in this shard (#2045), as
    /// `(message_key, subscription_key, process_definition_key)`. Joined to
    /// [`Self::correlated_message_subscriptions`] (possibly from another shard).
    pub fn message_correlation_definitions(&self) -> Vec<(Key, Key, String)> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT message_key, subscription_key, process_definition_key \
                 FROM message_correlation_definitions",
            )
            .or_corrupt("prepare message_correlation_definitions");
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)? as Key,
                    r.get::<_, i64>(1)? as Key,
                    r.get::<_, String>(2)?,
                ))
            })
            .or_corrupt("query message_correlation_definitions");
        rows.filter_map(Result::ok).collect()
    }

    /// All decision-instance rows in this shard.
    pub fn decision_instances(&self) -> Vec<DecisionInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let sql = format!("SELECT {DECISION_INSTANCE_COLS} FROM decision_instances");
        let mut stmt = conn.prepare(&sql).or_corrupt("prepare decision_instances");
        let rows = stmt
            .query_map([], map_decision_instance)
            .or_corrupt("query decision_instances");
        rows.filter_map(Result::ok).collect()
    }

    /// A single decision-instance by its `<decisionEvaluationKey>-<index>` id.
    pub fn decision_instance(&self, eval_instance_key: &str) -> Option<DecisionInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let sql = format!(
            "SELECT {DECISION_INSTANCE_COLS} FROM decision_instances WHERE eval_instance_key = ?1"
        );
        conn.query_row(&sql, params![eval_instance_key], map_decision_instance)
            .optional()
            .or_corrupt("query decision_instance")
    }

    /// Every decision-instance row sharing a `decision_evaluation_key` (one per
    /// evaluated decision in that evaluation), ordered by within-evaluation index.
    /// Used by the DeleteDecisionInstance handler to resolve the owning process
    /// instance (for partition routing) and to detect a not-found evaluation.
    pub fn decision_instances_by_evaluation_key(
        &self,
        decision_evaluation_key: Key,
    ) -> Vec<DecisionInstanceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let sql = format!(
            "SELECT {DECISION_INSTANCE_COLS} FROM decision_instances \
             WHERE decision_evaluation_key = ?1 ORDER BY idx"
        );
        let mut stmt = conn
            .prepare(&sql)
            .or_corrupt("prepare decision_instances_by_evaluation_key");
        let rows = stmt
            .query_map(
                params![decision_evaluation_key as i64],
                map_decision_instance,
            )
            .or_corrupt("query decision_instances_by_evaluation_key");
        rows.filter_map(Result::ok).collect()
    }

    pub fn process_definitions(&self) -> Vec<ProcessDefinitionRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // Return EVERY deployed version (Camunda/Zeebe parity: each version is a
        // distinct, searchable process definition, e.g. so `version` filters and
        // by-key lookups resolve superseded versions). `is_latest` marks the
        // highest version per id for callers that want only the current one.
        let mut stmt = conn
            .prepare(
                "SELECT key, process_id, version, name, \
                 (version = MAX(version) OVER (PARTITION BY process_id)) AS is_latest, \
                 suspended \
                 FROM process_definitions",
            )
            .or_corrupt("prepare process_definitions");
        let rows = stmt
            .query_map([], |r| {
                Ok(ProcessDefinitionRow {
                    key: r.get::<_, i64>(0)? as Key,
                    process_id: r.get(1)?,
                    version: r.get(2)?,
                    name: r.get(3)?,
                    is_latest: r.get::<_, i64>(4)? != 0,
                    suspended: r.get::<_, i64>(5)? != 0,
                })
            })
            .or_corrupt("query process_definitions");
        rows.filter_map(Result::ok).collect()
    }

    /// Fetches a single process definition by its `processDefinitionKey`,
    /// resolving any version (not just the latest), or `None` if no such key was
    /// ever deployed. Backs the get-by-key endpoint.
    pub fn process_definition_by_key(&self, key: Key) -> Option<ProcessDefinitionRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(PROCESS_DEFINITION_BY_KEY_SQL)
            .or_corrupt("prepare process_definition_by_key");
        stmt.query_row([key as i64], map_process_definition)
            .optional()
            .or_corrupt("query process_definition_by_key")
    }

    pub fn decision_requirements(&self) -> Vec<DecisionRequirementsRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {DECISION_REQUIREMENTS_COLS} FROM decision_requirements"
            ))
            .or_corrupt("prepare decision_requirements");
        let rows = stmt
            .query_map([], map_decision_requirements)
            .or_corrupt("query decision_requirements");
        rows.filter_map(Result::ok).collect()
    }

    /// A single decision-requirements graph by its numeric key.
    pub fn decision_requirements_by_key(&self, key: Key) -> Option<DecisionRequirementsRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!(
                "SELECT {DECISION_REQUIREMENTS_COLS} FROM decision_requirements WHERE drg_key = ?1"
            ),
            params![key as i64],
            map_decision_requirements,
        )
        .optional()
        .or_corrupt("query decision_requirements_by_key")
    }

    /// The verbatim DMN XML for the DRG with `key`, or `None` when no such graph
    /// is projected. Empty-string XML (a graph built programmatically rather than
    /// parsed) is returned as `Some("")`.
    pub fn decision_requirements_xml(&self, key: Key) -> Option<String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT xml FROM decision_requirements WHERE drg_key = ?1",
            params![key as i64],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .or_corrupt("query decision_requirements_xml")
    }

    pub fn decision_definitions(&self) -> Vec<DecisionDefinitionRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {DECISION_DEFINITION_COLS} FROM decision_definitions"
            ))
            .or_corrupt("prepare decision_definitions");
        let rows = stmt
            .query_map([], map_decision_definition)
            .or_corrupt("query decision_definitions");
        rows.filter_map(Result::ok).collect()
    }

    /// A single decision definition by its numeric key.
    pub fn decision_definition_by_key(&self, key: Key) -> Option<DecisionDefinitionRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!("SELECT {DECISION_DEFINITION_COLS} FROM decision_definitions WHERE decision_key = ?1"),
            params![key as i64],
            map_decision_definition,
        )
        .optional()
        .or_corrupt("query decision_definition_by_key")
    }

    /// The DMN XML of the DRG owning the decision definition with `key`, or `None`
    /// when no such decision is projected.
    pub fn decision_definition_xml(&self, key: Key) -> Option<String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT r.xml FROM decision_definitions d \
             JOIN decision_requirements r ON r.drg_key = d.decision_requirements_key \
             WHERE d.decision_key = ?1",
            params![key as i64],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .or_corrupt("query decision_definition_xml")
    }

    /// A single deployed form by its per-version numeric key. Each deployed form
    /// version is retained under its own `form_key`, so a redeploy that mints a
    /// new key never invalidates an earlier one. `None` when no such form is
    /// projected.
    pub fn form_by_key(&self, key: Key) -> Option<FormRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!("SELECT {FORM_COLS} FROM forms WHERE form_key = ?1"),
            params![key as i64],
            map_form,
        )
        .optional()
        .or_corrupt("query form_by_key")
    }

    /// The latest deployed form for a given form id (highest version), used to
    /// resolve a process start form (`GetStartProcessForm`) by its declared
    /// `formId`. `None` when no form with that id is projected.
    pub fn form_by_id(&self, form_id: &str) -> Option<FormRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!(
                "SELECT {FORM_COLS} FROM forms WHERE form_id = ?1 \
                 ORDER BY version DESC LIMIT 1"
            ),
            params![form_id],
            map_form,
        )
        .optional()
        .or_corrupt("query form_by_id")
    }

    /// A single deployed generic resource by its per-version numeric key. Each
    /// deployed version is retained under its own `resource_key`, so a redeploy
    /// that mints a new key never invalidates an earlier one. `None` when no such
    /// resource is projected.
    pub fn resource_by_key(&self, key: Key) -> Option<ResourceRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!("SELECT {RESOURCE_COLS} FROM resources WHERE resource_key = ?1"),
            params![key as i64],
            map_resource,
        )
        .optional()
        .or_corrupt("query resource_by_key")
    }

    /// Metadata (no `content`) for a single generic resource by key, for the
    /// by-key metadata endpoint (`getResource`), which returns no content.
    pub fn resource_by_key_meta(&self, key: Key) -> Option<ResourceMetaRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!("SELECT {RESOURCE_META_COLS} FROM resources WHERE resource_key = ?1"),
            params![key as i64],
            map_resource_meta,
        )
        .optional()
        .or_corrupt("query resource_by_key_meta")
    }

    /// Metadata (no `content`) for every projected generic-resource row, for the
    /// list/search path. Omits the `content` blob so a search over many/large
    /// resources does not read every version's full body. Callers apply search
    /// filters / sort / pagination in the gateway.
    pub fn resources_meta(&self) -> Vec<ResourceMetaRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {RESOURCE_META_COLS} FROM resources ORDER BY resource_key"
            ))
            .or_corrupt("prepare resources_meta");
        stmt.query_map([], map_resource_meta)
            .or_corrupt("query resources_meta")
            .filter_map(Result::ok)
            .collect()
    }

    /// when no such definition is projected (only the latest version per process
    /// id is retained, mirroring the engine). Empty-string XML (a definition
    /// built programmatically rather than parsed) is returned as `Some("")`.
    pub fn process_definition_xml(&self, key: Key) -> Option<String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT xml FROM process_definitions WHERE key = ?1",
            params![key as i64],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .or_corrupt("query process_definition_xml")
    }

    /// The `zeebe:formDefinition formId` declared on a process definition's start
    /// event (its start form), by process-definition key. The outer `Option` is
    /// `None` when no such definition is projected; the inner is `None` when the
    /// definition exists but declares no start form.
    pub fn process_definition_start_form_id(&self, key: Key) -> Option<Option<String>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT start_form_id FROM process_definitions WHERE key = ?1",
            params![key as i64],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .or_corrupt("query process_definition_start_form_id")
    }

    pub fn variables(&self) -> Vec<VariableRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT key, instance_key, scope_key, name, value, \
                 process_definition_id, process_definition_key FROM variables",
            )
            .or_corrupt("prepare variables");
        let rows = stmt
            .query_map([], map_variable)
            .or_corrupt("query variables");
        rows.filter_map(Result::ok).collect()
    }

    pub fn variable(&self, key: Key) -> Option<VariableRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key FROM variables WHERE key = ?1",
            params![key as i64],
            map_variable,
        )
        .optional()
        .or_corrupt("query variable")
    }

    /// Returns every variable belonging to a process instance, ordered by name
    /// for deterministic results. Used to assemble the variable payload returned
    /// by an `awaitCompletion` create request.
    pub fn instance_variables(&self, instance_key: Key) -> Vec<VariableRow> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT key, instance_key, scope_key, name, value, \
                 process_definition_id, process_definition_key FROM variables \
                 WHERE instance_key = ?1 ORDER BY name",
            )
            .or_corrupt("prepare instance variables");
        let rows = stmt
            .query_map(params![instance_key as i64], map_variable)
            .or_corrupt("query instance variables");
        rows.filter_map(Result::ok).collect()
    }

    /// The variable rows that satisfy the indexed equality / `$in` predicates of
    /// `pushdown` (#1886). Each constrained column is turned into an
    /// `IN (...)` predicate resolved through an index (`key` → primary key,
    /// `instance_key` → `idx_variables_instance`, `scope_key` →
    /// UNIQUE(scope_key, name), `name` → `idx_variables_name`), so a selective
    /// search reads only the matching rows rather than the whole table.
    ///
    /// The result is a **superset-safe candidate set**: callers still apply the
    /// full filter semantics in memory. An unconstrained pushdown is exactly
    /// [`ReadStore::variables`]. Rows are ordered by `key`.
    pub fn variables_matching(&self, pushdown: &VariablePushdown) -> Vec<VariableRow> {
        if pushdown.is_empty_result() {
            return Vec::new();
        }
        let (sql, args) = pushdown.select_sql();
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(&sql).or_corrupt("prepare variables_matching");
        let rows = stmt
            .query_map(rusqlite::params_from_iter(args), map_variable)
            .or_corrupt("query variables_matching");
        rows.filter_map(Result::ok).collect()
    }

    /// Runs the canonical pushdown SELECT for `table` (#1890) and maps every
    /// row with `map`. Empty when the pushdown admits no row.
    fn rows_matching<T>(
        &self,
        table: PushdownTable,
        pushdown: &RowPushdown,
        map: fn(&rusqlite::Row) -> rusqlite::Result<T>,
    ) -> Vec<T> {
        if pushdown.is_empty_result() {
            return Vec::new();
        }
        let (sql, args) = pushdown.select_sql(table);
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(&sql).or_corrupt("prepare rows_matching");
        let rows = stmt
            .query_map(rusqlite::params_from_iter(args), map)
            .or_corrupt("query rows_matching");
        rows.filter_map(Result::ok).collect()
    }

    /// The process-instance rows admitted by the indexed predicates of
    /// `pushdown` (#1890): `keys` → primary key, `definition_keys` →
    /// `idx_process_instances_definition`. A superset-safe candidate set — the
    /// caller still applies the full filter. Unconstrained = every row.
    pub fn process_instances_matching(&self, pushdown: &RowPushdown) -> Vec<ProcessInstanceRow> {
        self.rows_matching(PushdownTable::ProcessInstances, pushdown, map_instance)
    }

    /// The element-instance rows admitted by `pushdown` (#1890): `keys` →
    /// `element_instance_key` (primary key), `instance_keys` →
    /// `idx_element_instances_instance`. Superset-safe; see
    /// [`Self::process_instances_matching`].
    pub fn element_instances_matching(&self, pushdown: &RowPushdown) -> Vec<ElementInstanceRow> {
        self.rows_matching(
            PushdownTable::ElementInstances,
            pushdown,
            map_element_instance,
        )
    }

    /// The job rows admitted by `pushdown` (#1890): `keys` → primary key,
    /// `instance_keys` → `idx_jobs_instance`. Superset-safe.
    pub fn jobs_matching(&self, pushdown: &RowPushdown) -> Vec<JobRow> {
        self.rows_matching(PushdownTable::Jobs, pushdown, map_job)
    }

    /// The incident rows admitted by `pushdown` (#1890): `keys` → primary key,
    /// `instance_keys` → `idx_incidents_instance`. Superset-safe.
    pub fn incidents_matching(&self, pushdown: &RowPushdown) -> Vec<IncidentRow> {
        self.rows_matching(PushdownTable::Incidents, pushdown, map_incident)
    }
}

/// Above this many `$in` values a pushdown predicate is skipped (left to the
/// in-memory matcher) so the statement stays well inside SQLite's bound-
/// parameter limit. Skipping only widens the candidate set, never narrows it.
const PUSHDOWN_MAX_IN: usize = 500;

/// Indexed equality / `$in` predicates pushed down into a variables search
/// (#1886). Each field is `None` when unconstrained, or the set of values the
/// column must take (`Some(vec![])` matches nothing). This is a private
/// optimisation behind the gateway's spec-derived matcher: it only ever narrows
/// the candidate rows to a superset of the true result.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VariablePushdown {
    pub keys: Option<Vec<Key>>,
    pub instance_keys: Option<Vec<Key>>,
    pub scope_keys: Option<Vec<Key>>,
    pub names: Option<Vec<String>>,
}

impl VariablePushdown {
    /// Whether some constrained column admits no value at all, so no row can
    /// match and the query can be skipped.
    pub fn is_empty_result(&self) -> bool {
        self.keys.as_ref().is_some_and(Vec::is_empty)
            || self.instance_keys.as_ref().is_some_and(Vec::is_empty)
            || self.scope_keys.as_ref().is_some_and(Vec::is_empty)
            || self.names.as_ref().is_some_and(Vec::is_empty)
    }

    /// The single canonical SELECT (and its bound arguments) for this pushdown.
    fn select_sql(&self) -> (String, Vec<rusqlite::types::Value>) {
        let mut sql = String::from(
            "SELECT key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key FROM variables",
        );
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        let mut clauses: Vec<String> = Vec::new();
        push_key_predicate(&mut clauses, &mut args, "key", &self.keys);
        push_key_predicate(&mut clauses, &mut args, "instance_key", &self.instance_keys);
        push_key_predicate(&mut clauses, &mut args, "scope_key", &self.scope_keys);
        push_text_predicate(&mut clauses, &mut args, "name", &self.names);
        finish_pushdown_sql(&mut sql, &clauses, "key");
        (sql, args)
    }
}

/// Appends `col IN (?, …)` for an integer-key candidate set — the single
/// canonical predicate builder every pushdown shares (#1886, #1890). A set
/// larger than [`PUSHDOWN_MAX_IN`] is skipped (widening, never narrowing).
fn push_key_predicate(
    clauses: &mut Vec<String>,
    args: &mut Vec<rusqlite::types::Value>,
    col: &str,
    keys: &Option<Vec<Key>>,
) {
    if let Some(keys) = keys.as_ref().filter(|k| k.len() <= PUSHDOWN_MAX_IN) {
        clauses.push(format!("{col} IN ({})", vec!["?"; keys.len()].join(",")));
        args.extend(
            keys.iter()
                .map(|k| rusqlite::types::Value::Integer(*k as i64)),
        );
    }
}

/// [`push_key_predicate`] for a TEXT column.
fn push_text_predicate(
    clauses: &mut Vec<String>,
    args: &mut Vec<rusqlite::types::Value>,
    col: &str,
    values: &Option<Vec<String>>,
) {
    if let Some(values) = values.as_ref().filter(|v| v.len() <= PUSHDOWN_MAX_IN) {
        clauses.push(format!("{col} IN ({})", vec!["?"; values.len()].join(",")));
        args.extend(values.iter().cloned().map(rusqlite::types::Value::Text));
    }
}

/// Appends the `WHERE … AND …` (when constrained) and the `ORDER BY`.
fn finish_pushdown_sql(sql: &mut String, clauses: &[String], order_by: &str) {
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY ");
    sql.push_str(order_by);
}

/// The tables [`RowPushdown`] can narrow (#1890), each naming the indexed
/// columns its fields map onto. The single source of the column mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushdownTable {
    ProcessInstances,
    ElementInstances,
    Jobs,
    Incidents,
}

impl PushdownTable {
    /// `(table, column list, row-key column, owning-instance column,
    /// indexed process-definition-key column)`. `None` = that predicate is not
    /// pushed for this table (left to the in-memory matcher).
    fn columns(
        self,
    ) -> (
        &'static str,
        &'static str,
        &'static str,
        Option<&'static str>,
        Option<&'static str>,
    ) {
        match self {
            // `processInstanceKey` IS the row key: the collector sets `keys`.
            PushdownTable::ProcessInstances => (
                "process_instances",
                PROCESS_INSTANCE_COLS,
                "key",
                None,
                Some("process_definition_key"),
            ),
            PushdownTable::ElementInstances => (
                "element_instances",
                ELEMENT_INSTANCE_COLS,
                "element_instance_key",
                Some("instance_key"),
                None,
            ),
            PushdownTable::Jobs => ("jobs", JOB_COLS, "key", Some("instance_key"), None),
            PushdownTable::Incidents => (
                "incidents",
                INCIDENT_COLS,
                "key",
                Some("instance_key"),
                None,
            ),
        }
    }
}

/// Indexed equality / `$in` predicates pushed down into a process-instance,
/// element-instance, job or incident search (#1890), generalising
/// [`VariablePushdown`]. Each field is `None` when unconstrained, or the set of
/// values the column must take (`Some(vec![])` matches nothing). It only ever
/// narrows the scan to a superset of the true result; callers still apply the
/// full spec-derived matcher.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowPushdown {
    /// The row's own key (`processInstanceKey`, `elementInstanceKey`,
    /// `jobKey`, `incidentKey`).
    pub keys: Option<Vec<Key>>,
    /// The owning process instance (`processInstanceKey`). Ignored for
    /// [`PushdownTable::ProcessInstances`], whose row key it is.
    pub instance_keys: Option<Vec<Key>>,
    /// `processDefinitionKey` (decimal strings, as stored). Only pushed where
    /// the table indexes it.
    pub definition_keys: Option<Vec<String>>,
}

impl RowPushdown {
    /// Whether some constrained field admits no value, so no row can match.
    /// Only fields actually pushed for SOME table count; an empty set on a
    /// field is a contradiction on every table (the matcher would reject every
    /// row too), so skipping the query is always correct.
    pub fn is_empty_result(&self) -> bool {
        self.keys.as_ref().is_some_and(Vec::is_empty)
            || self.instance_keys.as_ref().is_some_and(Vec::is_empty)
            || self.definition_keys.as_ref().is_some_and(Vec::is_empty)
    }

    /// The single canonical SELECT (and bound arguments) for `table`.
    fn select_sql(&self, table: PushdownTable) -> (String, Vec<rusqlite::types::Value>) {
        let (name, cols, key_col, instance_col, definition_col) = table.columns();
        let mut sql = format!("SELECT {cols} FROM {name}");
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        let mut clauses: Vec<String> = Vec::new();
        push_key_predicate(&mut clauses, &mut args, key_col, &self.keys);
        if let Some(col) = instance_col {
            push_key_predicate(&mut clauses, &mut args, col, &self.instance_keys);
        }
        if let Some(col) = definition_col {
            push_text_predicate(&mut clauses, &mut args, col, &self.definition_keys);
        }
        finish_pushdown_sql(&mut sql, &clauses, key_col);
        (sql, args)
    }
}

/// Full-row scan of `process_instances`, in the column order `map_instance`
/// reads. The single source of the column list: every instance query (live
/// store and archive, scan and point lookup) derives from it so none can drift.
macro_rules! process_instance_cols {
    () => {
        "key, process_id, process_definition_id, process_definition_key, \
         version, state, start_date_ms, has_incident, tags, business_id, \
         parent_process_instance_key, parent_element_instance_key, suspended_date_ms"
    };
}
macro_rules! process_instances_select {
    () => {
        concat!(
            "SELECT ",
            process_instance_cols!(),
            " FROM process_instances"
        )
    };
}
/// Column list for `process_instances` selects (see [`process_instances_select`]).
const PROCESS_INSTANCE_COLS: &str = process_instance_cols!();
/// Column list for `jobs` selects, in the order `map_job` reads.
const JOB_COLS: &str = "key, instance_key, element_instance_key, element_id, job_type, state, \
     retries, worker, deadline_ms, process_definition_id, process_definition_key, \
     job_kind, listener_event_type, created_at_ms, read_set, CAST(lease_token AS TEXT), \
     business_id, error_message, error_code, has_failed_with_retries_left, \
     last_update_ms, end_ms, last_event_identity_ms, last_event_position";
/// Column list for `incidents` selects, in the order `map_incident` reads.
const INCIDENT_COLS: &str = "key, instance_key, element_instance_key, element_id, kind, state, \
     reason, job_key, created_at_ms, process_definition_id, process_definition_key";
/// One process-definition row with its per-id `is_latest` (correlated
/// `MAX(version)` over `idx_process_definitions_id_version`).
macro_rules! process_definition_select {
    () => {
        "SELECT key, process_id, version, name, \
         (version = (SELECT MAX(version) FROM process_definitions \
                     WHERE process_id = pd.process_id)) AS is_latest, \
         suspended \
         FROM process_definitions pd"
    };
}
/// One version by key.
const PROCESS_DEFINITION_BY_KEY_SQL: &str =
    concat!(process_definition_select!(), " WHERE key = ?1");
fn map_process_definition(r: &rusqlite::Row) -> rusqlite::Result<ProcessDefinitionRow> {
    Ok(ProcessDefinitionRow {
        key: r.get::<_, i64>(0)? as Key,
        process_id: r.get(1)?,
        version: r.get(2)?,
        name: r.get(3)?,
        is_latest: r.get::<_, i64>(4)? != 0,
        suspended: r.get::<_, i64>(5)? != 0,
    })
}

const PROCESS_INSTANCES_SQL: &str = process_instances_select!();
/// Newest-first bounded page (`?1` = LIMIT, `?2` = OFFSET).
const NEWEST_PROCESS_INSTANCES_SQL: &str = concat!(
    process_instances_select!(),
    " ORDER BY key DESC LIMIT ?1 OFFSET ?2"
);
/// Point lookup of one process instance by key, shared by the live-store and
/// archive lookups.
const PROCESS_INSTANCE_BY_KEY_SQL: &str = concat!(process_instances_select!(), " WHERE key = ?1");
/// Candidate suspended instances (the timestamp is necessary, `map_instance`
/// decides with terminal-state precedence).
const SUSPENDED_PROCESS_INSTANCES_SQL: &str = concat!(
    process_instances_select!(),
    " WHERE suspended_date_ms IS NOT NULL"
);

fn map_instance(r: &rusqlite::Row) -> rusqlite::Result<ProcessInstanceRow> {
    let tags_str: String = r.get(8)?;
    let tags = if tags_str.is_empty() {
        Vec::new()
    } else {
        tags_str.split(',').map(|s| s.to_string()).collect()
    };
    let mut row = ProcessInstanceRow {
        key: r.get::<_, i64>(0)? as Key,
        process_id: r.get(1)?,
        process_definition_id: r.get(2)?,
        process_definition_key: r.get(3)?,
        version: r.get(4)?,
        state: instance_state_from(r.get(5)?),
        start_date_ms: r.get::<_, i64>(6)? as u64,
        has_incident: r.get::<_, i64>(7)? != 0,
        tags,
        business_id: r.get(9)?,
        parent_process_instance_key: r.get::<_, Option<i64>>(10)?.map(|k| k as Key),
        parent_element_instance_key: r.get::<_, Option<i64>>(11)?.map(|k| k as Key),
        suspended_date_ms: r.get::<_, Option<i64>>(12)?.map(|k| k as u64),
    };
    // Single source of truth: an in-flight instance carrying a suspension
    // timestamp is `Suspended`. A terminal base state (Completed/Terminated/
    // Terminating) always wins — a suspension record never resurrects it.
    if row.suspended_date_ms.is_some() && row.state == ProcessInstanceState::Active {
        row.state = ProcessInstanceState::Suspended;
    }
    Ok(row)
}

fn map_job(r: &rusqlite::Row) -> rusqlite::Result<JobRow> {
    Ok(JobRow {
        key: r.get::<_, i64>(0)? as Key,
        instance_key: r.get::<_, i64>(1)? as Key,
        element_instance_key: r.get::<_, i64>(2)? as Key,
        element_id: r.get(3)?,
        job_type: r.get(4)?,
        state: job_state_from(r.get(5)?),
        retries: r.get(6)?,
        worker: r.get(7)?,
        deadline_ms: r.get::<_, Option<i64>>(8)?.map(|v| v as u64),
        process_definition_id: r.get(9)?,
        process_definition_key: r.get(10)?,
        kind: job_kind_from(r.get(11)?, r.get(12)?),
        // Clamp before the `u64` cast so a negative persisted timestamp (DB
        // corruption / manual edits / a bad migration) can never wrap to a huge
        // `u64` and skew `/v2/jobs/statistics/*`. Mirrors `map_message_subscription`
        // — one canonical convention for every `created_at_ms` mapper.
        created_at_ms: r.get::<_, i64>(13)?.max(0) as u64,
        // Stored as a JSON array (mirrors `candidate_groups`); a malformed value
        // degrades to an empty read-set rather than failing the whole row map.
        read_set: serde_json::from_str::<Vec<String>>(&r.get::<_, String>(14)?).unwrap_or_default(),
        lease_token: r.get(15)?,
        business_id: r.get(16)?,
        error_message: r.get(17)?,
        error_code: r.get(18)?,
        has_failed_with_retries_left: r.get::<_, i64>(19)? != 0,
        last_update_ms: r.get::<_, Option<i64>>(20)?.map(|v| v.max(0) as u64),
        end_ms: r.get::<_, Option<i64>>(21)?.map(|v| v.max(0) as u64),
        last_event_identity_ms: r.get::<_, i64>(22)?.max(0) as u64,
        last_event_position: r.get::<_, i64>(23)?.max(0) as u64,
    })
}

/// Column list for `user_tasks` selects, shared by scan and point lookup.
const USER_TASK_COLS: &str = "key, instance_key, element_instance_key, element_id, state, \
     assignee, candidate_groups, candidate_users, due_date, follow_up_date, \
     priority, created_at_ms, process_definition_id, process_definition_key, \
     process_definition_version, form_key, external_form_reference, business_id";

fn map_user_task(r: &rusqlite::Row) -> rusqlite::Result<UserTaskRow> {
    let candidate_groups: String = r.get(6)?;
    let candidate_users: String = r.get(7)?;
    Ok(UserTaskRow {
        key: r.get::<_, i64>(0)? as Key,
        instance_key: r.get::<_, i64>(1)? as Key,
        element_instance_key: r.get::<_, i64>(2)? as Key,
        element_id: r.get(3)?,
        state: user_task_state_from(r.get(4)?),
        assignee: r.get(5)?,
        candidate_groups: serde_json::from_str(&candidate_groups).unwrap_or_default(),
        candidate_users: serde_json::from_str(&candidate_users).unwrap_or_default(),
        due_date: r.get(8)?,
        follow_up_date: r.get(9)?,
        priority: r.get(10)?,
        created_at_ms: r.get::<_, i64>(11)?.max(0) as u64,
        process_definition_id: r.get(12)?,
        process_definition_key: r.get(13)?,
        process_definition_version: r.get(14)?,
        form_key: r.get::<_, Option<i64>>(15)?.map(|k| k as Key),
        external_form_reference: r.get(16)?,
        business_id: r.get(17)?,
    })
}

fn map_incident(r: &rusqlite::Row) -> rusqlite::Result<IncidentRow> {
    Ok(IncidentRow {
        key: r.get::<_, i64>(0)? as Key,
        instance_key: r.get::<_, i64>(1)? as Key,
        element_instance_key: r.get::<_, i64>(2)? as Key,
        element_id: r.get(3)?,
        kind: incident_kind_from(r.get(4)?),
        state: incident_state_from(r.get(5)?),
        reason: r.get(6)?,
        job_key: r.get::<_, Option<i64>>(7)?.map(|v| v as Key),
        created_at_ms: r.get::<_, i64>(8)?.max(0) as u64,
        process_definition_id: r.get(9)?,
        process_definition_key: r.get(10)?,
    })
}

fn map_variable(r: &rusqlite::Row) -> rusqlite::Result<VariableRow> {
    Ok(VariableRow {
        key: r.get::<_, i64>(0)? as Key,
        instance_key: r.get::<_, i64>(1)? as Key,
        scope_key: r.get::<_, i64>(2)? as Key,
        name: r.get(3)?,
        value: r.get(4)?,
        process_definition_id: r.get(5)?,
        process_definition_key: r.get(6)?,
    })
}

/// Column list for `element_instances` selects, shared by scan and point lookup.
const ELEMENT_INSTANCE_COLS: &str = "element_instance_key, instance_key, process_definition_id, \
     process_definition_key, element_id, element_name, element_type, state, start_date_ms, \
     end_date_ms, scope_key, incident_key, has_incident, tenant_id";

fn map_element_instance(r: &rusqlite::Row) -> rusqlite::Result<ElementInstanceRow> {
    Ok(ElementInstanceRow {
        element_instance_key: r.get::<_, i64>(0)? as Key,
        instance_key: r.get::<_, i64>(1)? as Key,
        process_definition_id: r.get(2)?,
        process_definition_key: r.get(3)?,
        element_id: r.get(4)?,
        element_name: r.get(5)?,
        element_type: r.get(6)?,
        state: element_instance_state_from(r.get(7)?),
        start_date_ms: r.get::<_, i64>(8)? as u64,
        end_date_ms: r.get::<_, Option<i64>>(9)?.map(|v| v as u64),
        scope_key: r.get::<_, i64>(10)? as Key,
        incident_key: r.get::<_, Option<i64>>(11)?.map(|v| v as Key),
        has_incident: r.get::<_, i64>(12)? != 0,
        tenant_id: r.get(13)?,
    })
}

/// Column list for `message_subscriptions` selects.
const MESSAGE_SUBSCRIPTION_COLS: &str = "subscription_key, instance_key, element_instance_key, \
     element_id, message_name, correlation_key, created_at_ms, business_id";

fn map_message_subscription(r: &rusqlite::Row) -> rusqlite::Result<MessageSubscriptionRow> {
    Ok(MessageSubscriptionRow {
        subscription_key: r.get::<_, i64>(0)? as Key,
        instance_key: r.get::<_, i64>(1)? as Key,
        element_instance_key: r.get::<_, i64>(2)? as Key,
        element_id: r.get(3)?,
        message_name: r.get(4)?,
        correlation_key: r.get(5)?,
        created_at_ms: r.get::<_, i64>(6)?.max(0) as u64,
        business_id: r.get(7)?,
    })
}

/// Re-keys pre-v14 start-event correlation history (#1499) to the canonical
/// derived [`message_start_subscription_key`], preserving every other column
/// (notably `correlation_time_ms`). Before v14 a `MessageStartEventCorrelated`
/// row stored the event's definition-key placeholder as its `subscription_key`
/// (start correlations are the only rows with `element_instance_key = 0`), so
/// filtering by a `START_EVENT` row's derived key would miss them and a
/// replayed old correlation would insert a duplicate under the new key instead
/// of conflicting with the retained row. Derived keys live in `[2^62, 2^63)`,
/// so already-migrated rows are skipped and the step is idempotent.
fn rekey_legacy_start_correlations(conn: &Connection) -> rusqlite::Result<()> {
    let legacy: Vec<(i64, i64, String)> = {
        let mut stmt = conn.prepare(
            "SELECT message_key, subscription_key, message_name \
             FROM correlated_message_subscriptions \
             WHERE element_instance_key = 0 AND subscription_key < ?1",
        )?;
        stmt.query_map(params![1i64 << 62], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?
    };
    let mut update = conn.prepare(
        "UPDATE correlated_message_subscriptions SET subscription_key = ?3 \
         WHERE message_key = ?1 AND subscription_key = ?2",
    )?;
    for (message_key, definition_key, message_name) in legacy {
        let derived = message_start_subscription_key(definition_key as Key, &message_name) as i64;
        update.execute(params![message_key, definition_key, derived])?;
    }
    Ok(())
}

/// The canonical `messageSubscriptionKey` of a definition-scoped message start
/// subscription (#1499): a deterministic FNV-1a hash of
/// `(process_definition_key, message_name)`. Stable across restarts and
/// reseeds (it depends only on the subscription's identity), unique per start
/// event of a definition, and confined to `[2^62, 2^63)` so it stays a
/// positive `i64` and is disjoint from engine-allocated keys (which are far
/// below `2^62`).
pub fn message_start_subscription_key(process_definition_key: Key, message_name: &str) -> Key {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h = OFFSET;
    for b in process_definition_key
        .to_le_bytes()
        .iter()
        .chain(message_name.as_bytes())
    {
        h ^= u64::from(*b);
        h = h.wrapping_mul(PRIME);
    }
    (h & ((1u64 << 62) - 1)) | (1u64 << 62)
}

/// Column list for `message_start_subscriptions` selects.
const MESSAGE_START_SUBSCRIPTION_COLS: &str = "message_name, process_definition_key, process_id, \
     start_element_id, tool_name, tool_properties, created_at_ms";

fn map_message_start_subscription(
    r: &rusqlite::Row,
) -> rusqlite::Result<MessageStartSubscriptionRow> {
    let message_name: String = r.get(0)?;
    let process_definition_key = r.get::<_, i64>(1)? as Key;
    Ok(MessageStartSubscriptionRow {
        subscription_key: message_start_subscription_key(process_definition_key, &message_name),
        message_name,
        process_definition_key,
        process_id: r.get(2)?,
        start_element_id: r.get(3)?,
        tool_name: r.get(4)?,
        tool_properties: r.get(5)?,
        created_at_ms: r.get::<_, i64>(6)?.max(0) as u64,
    })
}

/// Column list for `correlated_message_subscriptions` selects.
const CORRELATED_MESSAGE_SUBSCRIPTION_COLS: &str = "message_key, subscription_key, instance_key, element_instance_key, element_id, \
     message_name, correlation_key, correlation_time_ms, partition_id, business_id";

fn map_correlated_message_subscription(
    r: &rusqlite::Row,
) -> rusqlite::Result<CorrelatedMessageSubscriptionRow> {
    Ok(CorrelatedMessageSubscriptionRow {
        message_key: r.get::<_, i64>(0)? as Key,
        subscription_key: r.get::<_, i64>(1)? as Key,
        instance_key: r.get::<_, i64>(2)? as Key,
        element_instance_key: r.get::<_, i64>(3)? as Key,
        element_id: r.get(4)?,
        message_name: r.get(5)?,
        correlation_key: r.get(6)?,
        correlation_time_ms: r.get::<_, i64>(7)? as u64,
        partition_id: r.get::<_, i64>(8)? as i32,
        business_id: r.get(9)?,
    })
}

/// Column list for `decision_instances` selects, shared by scan and point lookup.
const DECISION_INSTANCE_COLS: &str = "eval_instance_key, decision_evaluation_key, idx, decision_id, \
     decision_key, decision_name, decision_type, version, decision_requirements_id, \
     decision_requirements_key, root_decision_key, instance_key, element_instance_key, \
     process_definition_key, state, evaluation_failure, evaluation_date_ms, result_json, \
     inputs_json, rules_json, tenant_id, business_id";

fn map_decision_instance(r: &rusqlite::Row) -> rusqlite::Result<DecisionInstanceRow> {
    Ok(DecisionInstanceRow {
        eval_instance_key: r.get(0)?,
        decision_evaluation_key: r.get::<_, i64>(1)? as Key,
        idx: r.get(2)?,
        decision_id: r.get(3)?,
        decision_key: r.get::<_, i64>(4)? as Key,
        decision_name: r.get(5)?,
        decision_type: r.get(6)?,
        version: r.get(7)?,
        decision_requirements_id: r.get(8)?,
        decision_requirements_key: r.get::<_, i64>(9)? as Key,
        root_decision_key: r.get::<_, i64>(10)? as Key,
        instance_key: r.get::<_, i64>(11)? as Key,
        element_instance_key: r.get::<_, i64>(12)? as Key,
        process_definition_key: r.get(13)?,
        state: r.get(14)?,
        evaluation_failure: r.get(15)?,
        evaluation_date_ms: r.get::<_, i64>(16)? as u64,
        result_json: r.get(17)?,
        inputs_json: r.get(18)?,
        rules_json: r.get(19)?,
        tenant_id: r.get(20)?,
        business_id: r.get(21)?,
    })
}

const DECISION_REQUIREMENTS_COLS: &str = "drg_id, drg_key, name, version, resource_name, xml";

fn map_decision_requirements(r: &rusqlite::Row) -> rusqlite::Result<DecisionRequirementsRow> {
    Ok(DecisionRequirementsRow {
        drg_id: r.get(0)?,
        drg_key: r.get::<_, i64>(1)? as Key,
        name: r.get(2)?,
        version: r.get(3)?,
        resource_name: r.get(4)?,
        xml: r.get(5)?,
    })
}

const DECISION_DEFINITION_COLS: &str = "decision_id, decision_key, name, version, \
     decision_requirements_key, decision_requirements_id, decision_requirements_name, \
     decision_requirements_version";

fn map_decision_definition(r: &rusqlite::Row) -> rusqlite::Result<DecisionDefinitionRow> {
    Ok(DecisionDefinitionRow {
        decision_id: r.get(0)?,
        decision_key: r.get::<_, i64>(1)? as Key,
        name: r.get(2)?,
        version: r.get(3)?,
        decision_requirements_key: r.get::<_, i64>(4)? as Key,
        decision_requirements_id: r.get(5)?,
        decision_requirements_name: r.get(6)?,
        decision_requirements_version: r.get(7)?,
    })
}

const FORM_COLS: &str = "form_id, form_key, version, schema, resource_name, tenant_id";

fn map_form(r: &rusqlite::Row) -> rusqlite::Result<FormRow> {
    Ok(FormRow {
        form_id: r.get(0)?,
        form_key: r.get::<_, i64>(1)? as Key,
        version: r.get(2)?,
        schema: r.get(3)?,
        resource_name: r.get(4)?,
        tenant_id: r.get(5)?,
    })
}

const RESOURCE_COLS: &str =
    "resource_key, resource_id, resource_name, version, version_tag, content, tenant_id";

fn map_resource(r: &rusqlite::Row) -> rusqlite::Result<ResourceRow> {
    Ok(ResourceRow {
        resource_key: r.get::<_, i64>(0)? as Key,
        resource_id: r.get(1)?,
        resource_name: r.get(2)?,
        version: r.get(3)?,
        version_tag: r.get(4)?,
        content: r.get(5)?,
        tenant_id: r.get(6)?,
    })
}

const RESOURCE_META_COLS: &str =
    "resource_key, resource_id, resource_name, version, version_tag, tenant_id, deployment_key";

fn map_resource_meta(r: &rusqlite::Row) -> rusqlite::Result<ResourceMetaRow> {
    Ok(ResourceMetaRow {
        resource_key: r.get::<_, i64>(0)? as Key,
        resource_id: r.get(1)?,
        resource_name: r.get(2)?,
        version: r.get(3)?,
        version_tag: r.get(4)?,
        tenant_id: r.get(5)?,
        deployment_key: r.get::<_, Option<i64>>(6)?.map(|k| k as Key),
    })
}
/// Serializes an engine [`Value`] to the serialized-JSON string Camunda uses on
/// the wire: strings are JSON-quoted (so a string `myValue` becomes `"myValue"`),
/// numbers and booleans render bare, and lists/objects render as JSON.
fn json_value(value: &Value) -> String {
    crate::value_to_json(value).to_string()
}

/// The byte length beyond which a variable value is truncated in search results
/// (when `truncateValues` is on), and `isTruncated` is flagged. Single source of
/// truth for the gateway's `server` crate and the in-browser `engine-wasm`
/// `TestEngine`, both of which import this rather than redeclaring it, so the two
/// REST surfaces can never drift on the preview length. Mirrors the order of
/// magnitude of Camunda's variable value preview; nano's typical values are far
/// shorter, so it only fires for pathologically large payloads.
pub const VARIABLE_VALUE_PREVIEW_LEN: usize = 8192;

/// Converts an engine [`Value`] into a `serde_json::Value`. Shared by the read
/// model's projection (variable/DMN JSON encoding here) and the gateway's REST
/// result mapping in the `server` crate, which re-exports this as
/// `crate::value_to_json` so both sides encode identically (single source of
/// truth, no drift).
pub fn value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::Int(i) => serde_json::Value::Number((*i).into()),
        Value::Double(d) => serde_json::Number::from_f64(*d)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Str(s) => serde_json::Value::String(s.clone()),
        Value::List(items) => serde_json::Value::Array(items.iter().map(value_to_json).collect()),
        Value::Map(entries) => serde_json::Value::Object(
            entries
                .iter()
                .map(|(k, v)| (k.clone(), value_to_json(v)))
                .collect(),
        ),
    }
}

/// Converts a `serde_json::Value` (the REST wire form) into an engine [`Value`].
/// The inverse of [`value_to_json`]. Shared by the read model and the gateway's
/// REST mapping (which re-exports it as `crate::json_to_value`) so the two sides
/// use a single, drift-free encoding.
pub fn json_to_value(json: &serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else {
                Value::number(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => Value::Str(s.clone()),
        serde_json::Value::Array(items) => Value::List(items.iter().map(json_to_value).collect()),
        serde_json::Value::Object(entries) => Value::Map(
            entries
                .iter()
                .map(|(k, v)| (k.clone(), json_to_value(v)))
                .collect(),
        ),
    }
}

/// The Zeebe/Camunda REST name for a DMN decision logic type. Shared by the read
/// model's decision-instance projection and the gateway's REST mapping (which
/// re-exports it as `crate::dmn_decision_type_name`).
pub fn dmn_decision_type_name(kind: &nanobpmn_engine_core::dmn::DecisionType) -> &'static str {
    use nanobpmn_engine_core::dmn::DecisionType::*;
    match kind {
        DecisionTable => "DECISION_TABLE",
        LiteralExpression => "LITERAL_EXPRESSION",
        Context => "CONTEXT",
        Invocation => "INVOCATION",
        List => "LIST",
        Relation => "RELATION",
        Unknown => "UNKNOWN",
    }
}

/// The Camunda 8 element-instance `type` an element is exposed as in the read
/// model, derived from the deployed element as the single source of truth.
///
/// This wraps [`ElementKind::type_name`](nanobpmn_engine_core::ElementKind::type_name)
/// and overrides the cases the kind alone cannot disambiguate:
/// `CompensationThrowEvent` and `EscalationThrowEvent` each cover both the
/// `<intermediateThrowEvent>` and `<endEvent>` throw flavours (the engine infers
/// the end-event flavour purely from having no outgoing flow — runtime routing is
/// unaffected). `type_name()` hard-codes both to `INTERMEDIATE_THROW_EVENT`; a
/// terminal (no-outgoing-flow) throw is an end event, so classify it as
/// `END_EVENT` here (#917, #1173). Every other kind passes through unchanged.
/// Every `(element_id, element_type, element_name)` row a deployed definition
/// contributes to `definition_elements` — the single derivation shared by the
/// deploy projection and the snapshot rebuild. Besides `def.elements` it
/// covers the ad-hoc catalog tools (pruned from the executable graph) and each
/// container's synthetic `<container>#innerInstance`, so a migration whose
/// derived mapping targets either resolves its metadata (#1630 review).
fn definition_element_rows(
    def: &nanobpmn_engine_core::ProcessDefinition,
) -> Vec<(String, String, Option<String>)> {
    let mut rows: Vec<(String, String, Option<String>)> = def
        .elements
        .iter()
        .map(|(id, el)| {
            (
                id.clone(),
                element_type_name(el).to_string(),
                el.name.clone(),
            )
        })
        .collect();
    for ad in &def.adhoc {
        rows.push((
            nanobpmn_engine_core::adhoc_inner_instance_id(&ad.container_id),
            "AD_HOC_SUB_PROCESS_INNER_INSTANCE".to_string(),
            None,
        ));
        for tool in &ad.tools {
            if def.elements.contains_key(&tool.element_id) {
                continue;
            }
            let ty = match tool.kind {
                nanobpmn_engine_core::AdHocToolKind::ServiceTask { .. } => "SERVICE_TASK",
                nanobpmn_engine_core::AdHocToolKind::UserTask(_) => "USER_TASK",
                nanobpmn_engine_core::AdHocToolKind::CallActivity { .. } => "CALL_ACTIVITY",
                nanobpmn_engine_core::AdHocToolKind::SubProcess { .. } => "SUB_PROCESS",
                nanobpmn_engine_core::AdHocToolKind::Other => "UNKNOWN",
            };
            let name = (!tool.name.is_empty()).then(|| tool.name.clone());
            rows.push((tool.element_id.clone(), ty.to_string(), name));
        }
    }
    rows
}

fn element_type_name(element: &nanobpmn_engine_core::Element) -> &'static str {
    match element.kind {
        nanobpmn_engine_core::ElementKind::CompensationThrowEvent
        | nanobpmn_engine_core::ElementKind::EscalationThrowEvent { .. }
            if element.outgoing.is_empty() =>
        {
            "END_EVENT"
        }
        _ => element.kind.type_name(),
    }
}

/// Upserts a batch of variables into a single variable scope. For a root-scope
/// write (`VariablesUpdated`) the caller passes `scope_key == instance_key`; for
/// a nested scope (`ScopedVariablesUpdated` — a sub-process, multi-instance body
/// or child) it passes the scope-owning element instance key. Names are sorted
/// so the autoincrement variable keys are assigned deterministically on a rebuild
/// (a `VariablesUpdated`/`ProcessInstanceCreated` event carries an unordered map).
/// An already-known (scope, name) keeps its key and has its value overwritten.
/// Prepared-statement caching for the projection hot path. Plain
/// `Connection::execute` / `query_row` recompile the SQL text on every call; the
/// exporter runs one statement per projected event, so under load that
/// (re)parsing dominated a CPU profile (`sqlite3RunParser` / `sqlite3GetToken` /
/// `yy_reduce` were the exporter's top self-time symbols). Routing the hot
/// statements through `prepare_cached` compiles each SQL string once per
/// connection and reuses the cached plan, keeping only bytecode execution on the
/// per-event path. Semantics are identical — same SQL, same params.
trait CachedSql {
    fn cexecute<P: rusqlite::Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize>;
    fn cquery_row<T, P, F>(&self, sql: &str, params: P, f: F) -> rusqlite::Result<T>
    where
        P: rusqlite::Params,
        F: FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>;
}

impl CachedSql for rusqlite::Connection {
    fn cexecute<P: rusqlite::Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize> {
        self.prepare_cached(sql)?.execute(params)
    }

    fn cquery_row<T, P, F>(&self, sql: &str, params: P, f: F) -> rusqlite::Result<T>
    where
        P: rusqlite::Params,
        F: FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    {
        self.prepare_cached(sql)?.query_row(params, f)
    }
}

/// Collapses an infallible-by-construction read-model query `Result` to its
/// value, panicking with context on the error path.
///
/// The read model is a projection whose SQL is **static** and runs against a
/// schema **ensured at open** ([`ReadStore::ensure_schema`]), so a `prepare`/
/// `query`/column-decode error here is not a runtime-recoverable condition the
/// store's (deliberately infallible) read API could surface — it signals
/// unrecoverable database corruption or a programming bug. Epic #1357 bans a
/// bare `.unwrap()`/`.expect()` in production; routing these sites through a
/// single `.unwrap_or_else(|e| panic!(..))` helper keeps the identical
/// fail-fast behaviour while (a) carrying a uniform, greppable diagnostic and
/// (b) leaving the crate-wide `unwrap_used`/`expect_used` deny free to catch any
/// *new* naked panic the next author introduces.
trait OrCorrupt<T> {
    /// Unwrap `self`, panicking with `ctx` (and the underlying error) on `Err`.
    fn or_corrupt(self, ctx: &str) -> T;
}

impl<T, E: std::fmt::Display> OrCorrupt<T> for Result<T, E> {
    #[track_caller]
    fn or_corrupt(self, ctx: &str) -> T {
        self.unwrap_or_else(|e| {
            panic!(
                "read-model invariant violated at `{ctx}`: {e}. The read model's \
                 SQL is static and runs against a schema ensured at open, so this \
                 indicates unrecoverable database corruption or a programming bug, \
                 not a runtime-recoverable condition."
            )
        })
    }
}

fn upsert_variables(
    tx: &rusqlite::Transaction,
    instance_key: Key,
    scope_key: Key,
    variables: &std::collections::BTreeMap<String, Value>,
) -> rusqlite::Result<()> {
    if variables.is_empty() {
        return Ok(());
    }
    let (def_id, def_key) = instance_def(tx, instance_key);
    let mut entries: Vec<(&String, &Value)> = variables.iter().collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));
    for (name, value) in entries {
        let value = json_value(value);
        let updated = tx.cexecute(
            "UPDATE variables SET value = ?3 WHERE scope_key = ?1 AND name = ?2",
            params![scope_key as i64, name, value],
        )?;
        if updated > 0 {
            continue;
        }
        let key = mint_variable_key(tx, scope_key, name)?;
        tx.cexecute(
            "INSERT INTO variables (key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                key,
                instance_key as i64,
                scope_key as i64,
                name,
                value,
                def_id,
                def_key
            ],
        )?;
    }
    Ok(())
}

/// The canonical `variableKey` for the variable `name` in scope `scope_key`
/// (#1939). The key lives in the engine's partition-encoded key space: its high
/// partition bits are the scope's (so the gateway routes `getVariable` to the
/// owning shard and two partitions can never collide), and its local bits are an
/// FNV-1a digest of `(scope_key, name)`. Being a pure function of the variable's
/// identity, the key is independent of projection order and of how instances are
/// split across shards. [`mint_variable_key`] resolves the (astronomically rare)
/// in-store digest collision by probing.
///
/// Accepted collision risk (#1939, PR review decision): two distinct
/// `(scope_key, name)` identities in one partition share a digest with
/// probability ~2^-51 per pair. When they do, the probe in
/// [`mint_variable_key`] makes the second-minted one's key depend on
/// projection order and store contents (live rows only, not archived), so a
/// rebuild or snapshot reseed may swap their keys, and an archived row may be
/// overwritten by a colliding capture. No read-model-local scheme can fix this:
/// a rebuild has no record of which colliding identity came first, so only an
/// engine-minted key carried on the event could. At this probability we accept
/// the risk rather than change the event frame.
fn derive_variable_key(scope_key: Key, name: &str) -> u64 {
    let mut bytes = Vec::with_capacity(8 + name.len());
    bytes.extend_from_slice(&scope_key.to_be_bytes());
    bytes.extend_from_slice(name.as_bytes());
    let local = (fnv1a_64(&bytes) as u64) & LOCAL_MASK;
    (scope_key & !LOCAL_MASK) | local
}

/// Mints the key for a new `(scope_key, name)` variable row: the derived key
/// ([`derive_variable_key`]), linearly probed within the scope's partition on a
/// digest collision with a different variable already stored.
fn mint_variable_key(conn: &Connection, scope_key: Key, name: &str) -> rusqlite::Result<i64> {
    let base = derive_variable_key(scope_key, name);
    let partition = base & !LOCAL_MASK;
    let mut local = base & LOCAL_MASK;
    loop {
        let candidate = (partition | local) as i64;
        let taken: bool = conn.cquery_row(
            "SELECT EXISTS(SELECT 1 FROM variables WHERE key = ?1)",
            params![candidate],
            |r| r.get(0),
        )?;
        if !taken {
            return Ok(candidate);
        }
        local = local.wrapping_add(1) & LOCAL_MASK;
    }
}

/// Re-keys every stored variable into the [`derive_variable_key`] key space
/// (the v22 migration, #1939), in the stored key order so probing is
/// deterministic. Rows are re-inserted so a new key may take an old key's slot.
fn rekey_variables(conn: &Connection) -> rusqlite::Result<()> {
    // The re-key DELETEs durable rows and re-inserts them from a TEMP copy, so
    // it must be all-or-nothing: a failure part-way would otherwise lose rows
    // that `exported_position` stops the journal from replaying. A SAVEPOINT
    // nests inside any caller transaction and rolls the whole re-key back.
    conn.execute_batch("SAVEPOINT rekey_variables;")?;
    match rekey_variables_inner(conn) {
        Ok(()) => conn.execute_batch("RELEASE rekey_variables;"),
        Err(e) => {
            // Best effort: the original error is the one worth surfacing.
            let _ = conn.execute_batch(
                "ROLLBACK TO rekey_variables; RELEASE rekey_variables; \
                 DROP TABLE IF EXISTS temp.__variables_rekey;",
            );
            Err(e)
        }
    }
}

fn rekey_variables_inner(conn: &Connection) -> rusqlite::Result<()> {
    let rows: Vec<(i64, i64, String)> = {
        let mut stmt = conn.prepare("SELECT key, scope_key, name FROM variables ORDER BY key")?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?
    };
    if rows.is_empty() {
        return Ok(());
    }
    // `CREATE TABLE ... AS SELECT` copies no index, so key the TEMP copy
    // explicitly: each re-insert below looks a row up by its old key.
    conn.execute_batch(
        "CREATE TEMP TABLE __variables_rekey AS SELECT * FROM variables; \
         CREATE UNIQUE INDEX temp.__variables_rekey_key ON __variables_rekey(key); \
         DELETE FROM variables;",
    )?;
    for (old, scope_key, name) in rows {
        let new = mint_variable_key(conn, scope_key as Key, &name)?;
        conn.execute(
            "INSERT INTO variables (key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key) \
             SELECT ?1, instance_key, scope_key, name, value, process_definition_id, \
             process_definition_key FROM __variables_rekey WHERE key = ?2",
            params![new, old],
        )?;
    }
    conn.execute_batch("DROP TABLE __variables_rekey;")
}

/// The process-definition identity (`process_definition_id`,
/// `process_definition_key`) carried by an instance row, used to denormalize
/// jobs and incidents onto their owning definition. Defaults to empty values
/// when the instance is unknown (it always precedes its jobs/incidents in the
/// event order, so this is only a safety net).
fn instance_def(tx: &rusqlite::Transaction, instance_key: Key) -> (String, String) {
    tx.cquery_row(
        "SELECT process_definition_id, process_definition_key FROM process_instances WHERE key = ?1",
        params![instance_key as i64],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .ok()
    .flatten()
    .unwrap_or_default()
}

/// Inserts (or refreshes) an ACTIVE element-instance row, resolving its owning
/// process definition and its `type`/`elementName` from `definition_elements`.
/// `scope` (from `ElementActivated`) is stamped when known; a re-delivery keeps
/// the row's terminal state (only `scope_key` is refreshed).
fn upsert_element_instance(
    tx: &rusqlite::Transaction,
    now_ms: u64,
    instance_key: Key,
    element_instance_key: Key,
    element_id: &str,
    scope: Option<Key>,
) -> rusqlite::Result<()> {
    let (def_id, def_key) = instance_def(tx, instance_key);
    let def_key_int: i64 = def_key.parse().unwrap_or(-1);
    // An ad-hoc sub-process's synthetic inner instance (`<container>#innerInstance`)
    // has no entry in the deployed model, so it is resolved by its id postfix
    // rather than a `definition_elements` lookup — matching Zeebe's
    // `AD_HOC_SUB_PROCESS_INNER_INSTANCE` element type. The postfix is owned by
    // engine-core (the single source of truth shared with the engine that mints
    // these instances).
    let (element_type, element_name): (String, Option<String>) =
        if element_id.ends_with(nanobpmn_engine_core::ADHOC_INNER_INSTANCE_ID_POSTFIX) {
            ("AD_HOC_SUB_PROCESS_INNER_INSTANCE".to_string(), None)
        } else {
            tx.cquery_row(
                "SELECT element_type, element_name FROM definition_elements \
                 WHERE process_definition_key = ?1 AND element_id = ?2",
                params![def_key_int, element_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .ok()
            .flatten()
            .unwrap_or_else(|| ("UNKNOWN".to_string(), None))
        };
    tx.cexecute(
        "INSERT INTO element_instances (element_instance_key, instance_key, process_definition_id, \
         process_definition_key, element_id, element_name, element_type, state, start_date_ms, \
         end_date_ms, scope_key, incident_key, has_incident) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL, ?10, NULL, 0) \
         ON CONFLICT(element_instance_key) DO UPDATE SET \
         scope_key = CASE WHEN ?11 THEN excluded.scope_key ELSE element_instances.scope_key END",
        params![
            element_instance_key as i64,
            instance_key as i64,
            def_id,
            def_key,
            element_id,
            element_name,
            element_type,
            element_instance_state_code(ElementInstanceState::Active),
            now_ms as i64,
            scope.unwrap_or(0) as i64,
            scope.is_some(),
        ],
    )?;
    Ok(())
}

/// The deployed version of the definition behind an instance (defaults to 1
/// when the instance row is not yet present).
fn instance_version(tx: &rusqlite::Transaction, instance_key: Key) -> i32 {
    tx.cquery_row(
        "SELECT version FROM process_instances WHERE key = ?1",
        params![instance_key as i64],
        |r| r.get(0),
    )
    .optional()
    .ok()
    .flatten()
    .unwrap_or(1)
}

/// Projects the LIVE materialized engine [`State`] (from a boot snapshot) into an
/// empty read model, row-for-row matching what the event projector [`project`]
/// would have produced — the recovery path for a read model that has fallen below
/// the journal compaction floor (issue #732). The engine snapshot is the
/// authoritative capture the compaction invariant guarantees covers everything
/// below the floor, so this rebuilds every operationally-live entity losslessly.
///
/// Deliberately NOT reconstructable here (only ever lived in the read model,
/// already evicted from the engine): terminal-instance audit history and decision
/// evaluation history. Insertion order mirrors the event stream's causal order so
/// the denormalizing `instance_def`/`instance_version`/`definition_elements`
/// lookups resolve: definitions and decisions first, then instances (+ their
/// variables), then per-instance element instances / jobs / incidents / user
/// tasks / message subscriptions.
fn project_engine_state(
    tx: &rusqlite::Transaction,
    state: &nanobpmn_engine_core::State,
    now_ms: u64,
) -> rusqlite::Result<()> {
    // 0) Deletion tombstones (#2278), so a deploy record replayed after the
    //    reseed cannot resurrect a version the engine already deleted.
    insert_deletion_tombstones(tx, state)?;
    // 1) Process definitions + their element metadata. `state.process_versions`
    //    retains EVERY deployed version keyed by process-definition key, while
    //    `state.processes` is only the latest-by-id index over it. Project the
    //    full version-retention map so superseded definitions survive a
    //    compaction-floor recovery — matching the read model's "every version is
    //    searchable / get-by-key resolves superseded versions" semantics. A
    //    pre-retention snapshot deserializes `process_versions` empty
    //    (`serde(default)`); fall back to the latest-by-id index there, where the
    //    latest version per id is the only version that was ever preserved.
    let deployed_defs: Vec<&nanobpmn_engine_core::DeployedProcess> =
        if state.process_versions.is_empty() {
            state.processes.values().collect()
        } else {
            state.process_versions.values().collect()
        };
    for deployed in deployed_defs {
        let def = &deployed.definition;
        tx.cexecute(
            "INSERT INTO process_definitions (process_id, key, version, name, xml, start_form_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT(key) DO UPDATE SET process_id = excluded.process_id, version = excluded.version, name = excluded.name, xml = excluded.xml, start_form_id = excluded.start_form_id",
            params![
                def.id,
                deployed.key as i64,
                deployed.version,
                def.name.as_ref(),
                def.xml,
                def.start_form_id.as_ref()
            ],
        )?;
        tx.cexecute(
            "UPDATE process_definitions SET suspended = ?2, suspension_revision = ?3 WHERE key = ?1",
            params![
                deployed.key as i64,
                state.suspended_process_definitions.contains(&deployed.key) as i64,
                state.definition_suspension_revision(deployed.key) as i64
            ],
        )?;
        for (element_id, element_type, element_name) in definition_element_rows(def) {
            tx.cexecute(
                "INSERT INTO definition_elements (process_definition_key, element_id, element_type, element_name) \
                 VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(process_definition_key, element_id) DO UPDATE SET \
                 element_type = excluded.element_type, element_name = excluded.element_name",
                params![deployed.key as i64, element_id, element_type, element_name],
            )?;
        }
    }

    // 2) Decision requirements graphs (before decisions: the decision row's
    //    denormalized DRG identity is resolved from this table).
    // Every retained version plus the latest-by-id entries (pre-retention
    // snapshots carry those without a `*_versions` copy); the upsert keeps the
    // highest version per id as the latest row.
    for dep in state
        .decision_requirements_versions
        .values()
        .chain(state.decision_requirements.values())
    {
        // `resource_name` is not retained in engine state; default to '' as
        // the column does (it only backs a display field).
        upsert_decision_requirements(
            tx,
            dep.key,
            &dep.drg.id,
            &dep.drg.name,
            dep.version,
            "",
            &dep.drg.xml,
        )?;
    }
    // 3) Decision definitions.
    for dep in state
        .decision_versions
        .values()
        .chain(state.decisions.values())
    {
        upsert_decision_definition(
            tx,
            dep.key,
            &dep.decision_id,
            &dep.decision_name,
            dep.version,
            dep.decision_requirements_key,
        )?;
    }
    // 4) Forms: every retained version (#1954), plus the latest-by-id map as
    //    the fallback for legacy snapshots that predate `form_versions`.
    for dep in state.form_versions.values().chain(state.forms.values()) {
        tx.cexecute(
            "INSERT INTO forms (form_key, form_id, version, schema, resource_name, tenant_id) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT(form_key) DO UPDATE SET form_id = excluded.form_id, \
             version = excluded.version, schema = excluded.schema, \
             resource_name = excluded.resource_name, tenant_id = excluded.tenant_id",
            // `tenant_id` is not modeled in engine state; default to '<default>'.
            params![
                dep.key as i64,
                dep.form_id,
                dep.version,
                dep.schema,
                dep.resource_name,
                "<default>"
            ],
        )?;
    }

    // 4b) Generic resources: every retained version (#1954), plus the
    //     latest-by-id fallback for legacy snapshots.
    for res in state
        .resource_versions
        .values()
        .chain(state.resources.values())
    {
        tx.cexecute(
            "INSERT INTO resources (resource_key, resource_id, resource_name, version, \
             version_tag, content, tenant_id, deployment_key) \
             VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?7) \
             ON CONFLICT(resource_key) DO UPDATE SET resource_id = excluded.resource_id, \
             resource_name = excluded.resource_name, version = excluded.version, \
             version_tag = excluded.version_tag, content = excluded.content, \
             tenant_id = excluded.tenant_id, \
             deployment_key = COALESCE(excluded.deployment_key, resources.deployment_key)",
            // `tenant_id` is not modeled in engine state; default to '<default>'.
            // `deployment_key` is carried by the snapshot; only the legacy `0`
            // means unknown, which binds NULL and preserves any existing value.
            params![
                res.key as i64,
                res.resource_id,
                res.resource_name,
                res.version,
                res.content,
                "<default>",
                (res.deployment_key != 0).then_some(res.deployment_key as i64),
            ],
        )?;
    }

    // 5) Process instances (+ their variables). Resolve the deployed identity the
    //    same way the create projection does: the version the instance is
    //    PINNED to — live, or deleted with `deleteHistory: false` (#1954), in
    //    which case it survives only in the deletion archive and must not
    //    degrade to `-1`/`0` — falling back to the latest version on record
    //    only for a legacy instance pinned to none.
    for inst in state.instances.values() {
        let pinned = (inst.process_definition_key != 0)
            .then(|| {
                state
                    .process_by_key(inst.process_definition_key)
                    .or_else(|| {
                        state
                            .deleted_resource_archive
                            .processes
                            .get(&inst.process_definition_key)
                    })
            })
            .flatten();
        let (def_key, version): (String, i32) = if let Some(deployed) = pinned {
            (deployed.key.to_string(), deployed.version)
        } else {
            tx.cquery_row(
                "SELECT key, version FROM process_definitions WHERE process_id = ?1 \
                 ORDER BY version DESC LIMIT 1",
                params![inst.process_id],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i32>(1)?)),
            )
            .optional()?
            .map(|(k, v)| (k.to_string(), v))
            .unwrap_or_else(|| ("-1".to_string(), 0))
        };
        tx.cexecute(
            "INSERT INTO process_instances (key, process_id, process_definition_id, \
             process_definition_key, version, state, start_date_ms, has_incident, tags, business_id, \
             parent_process_instance_key, parent_element_instance_key, suspended_date_ms) \
             VALUES (?1, ?2, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?8, ?9, ?10, ?11) \
             ON CONFLICT(key) DO NOTHING",
            params![
                inst.key as i64,
                inst.process_id,
                def_key,
                version,
                instance_state_code(inst.state),
                inst.created_at as i64,
                inst.tags.join(","),
                inst.business_id.as_ref(),
                inst.parent_process_instance_key.map(|k| k as i64),
                inst.parent_element_instance_key.map(|k| k as i64),
                inst.suspended_at.map(|t| t as i64),
            ],
        )?;
        // Process-level variables (scope == instance key), then each nested scope.
        // A spilled instance carries no variables in the snapshot (they live in
        // the authoritative var store); those are re-materialized on demand, not
        // here.
        upsert_variables(tx, inst.key, inst.key, inst.variables.as_ref())?;
        for (scope, vars) in &inst.scope_variables {
            upsert_variables(tx, inst.key, *scope, vars)?;
        }
        for agent in inst.agent_instances.values() {
            project_agent_instance(tx, agent)?;
        }
        for (agent_key, history) in &inst.agent_history {
            for record in history {
                project_agent_history_record(tx, record)?;
                if record.commit_status != AgentHistoryCommitStatus::Pending {
                    transition_agent_history(
                        tx,
                        *agent_key,
                        &[record.agent_history_key],
                        record.commit_status,
                    )?;
                }
            }
        }
    }

    // 6) Live element instances (all ACTIVE — the engine only tracks open tokens).
    // A parked join (#1244) is registered in `active` to hold its waiting
    // tokens but never activated, so it has no element-instance record (Zeebe
    // rejects the `ACTIVATE_ELEMENT` command): skip it here, or recovery would
    // resurrect an ACTIVE row the event stream never wrote — and the projector
    // ignores `ParallelJoinReset`, so the row would stay ACTIVE even after the
    // join is torn down.
    for inst in state.instances.values() {
        for (eik, element_id) in &inst.active {
            if inst.parked_joins.contains(eik) {
                continue;
            }
            upsert_element_instance(
                tx,
                now_ms,
                inst.key,
                *eik,
                element_id.as_str(),
                inst.scopes.get(eik).copied(),
            )?;
        }
    }

    // 7) Jobs (carry their current state/worker/deadline/kind directly).
    for job in state.jobs.values() {
        let (def_id, def_key) = instance_def(tx, job.instance_key);
        let (kind_code, event_code) = job_kind_codes(&job.kind);
        // Timing (#1344, #1440): a snapshotted job is USUALLY live — a terminal
        // job is evicted from engine state together with its owning instance —
        // so `end_ms` stays NULL and `last_update_ms` seeds from the creation
        // instant, the best lower bound available without the per-event
        // history, matching `creationTime <= lastUpdateTime`. But the engine
        // drops a job only when its owning INSTANCE goes terminal, so a
        // parallel/multi-instance process can be snapshotted with a
        // COMPLETED/CANCELED job whose sibling branch is still active. For such
        // a job the engine retains the terminal transition's instant and the
        // deadline it held (`Job::terminal_end`, #1440): seed `end_ms` and
        // `last_update_ms` from that instant and `deadline_ms` from the retained
        // deadline — exactly what the event-driven `JobCompleted`/`JobCanceled`
        // projection writes (the first terminal transition stamps `end_ms` and
        // keeps the last projected deadline). A reseed has no events to order,
        // so this engine-retained state is the only source (the #1347 durable
        // position cannot recover it).
        // On a CONFLICT we deliberately do NOT overwrite `created_at_ms` /
        // `last_update_ms` / `end_ms`: an existing read-model row already
        // carries the authoritative event-derived values, which a
        // compaction-floor reseed must not clobber — with ONE exception: when
        // the existing row has NO terminal instant (`end_ms IS NULL`) and the
        // snapshot carries one, the upsert accepts the snapshot's `end_ms` and
        // must move `last_update_ms` to that same instant (the terminal
        // transition IS the last update). Leaving `last_update_ms` at the
        // pre-terminal value would surface a stale `lastUpdateTime` that no
        // later terminal-event delivery can repair (the terminal projection is
        // `end_ms`-guarded, so it is a no-op once `end_ms` is set). When an
        // end time already exists, both values are preserved — except that
        // `created_at_ms` is STILL bounded against the retained `end_ms`
        // (`MIN(created_at_ms, end_ms)`, the single backward-clock policy of
        // #1494): a terminal row projected before the policy can carry
        // `created_at_ms > end_ms`, and a reseed must converge it with a
        // clean seed (which bounds creation by the terminal instant via
        // `bounded_creation`) instead of preserving the pre-policy pair
        // forever. The v14 warm-upgrade migration applies the same bound to
        // rows that never see a reseed. Seed `created_at_ms` with
        // the SAME batch-observation fallback as `last_update_ms` when the
        // snapshot predates `created_at` (legacy `0`), so a recovered legacy
        // job surfaces a non-null `creationTime` (== `lastUpdateTime`) rather
        // than a null creation time.
        // Seed the replay-identity floor with the NEWEST engine-carried instant
        // the snapshot has for this job — `max(created_at, activated_at)`, not
        // creation alone: a job snapshotted while ACTIVATED carries its current
        // activation instant in `activated_at`, and seeding only from creation
        // would leave the floor below it. The journal tail then replays that
        // same activation (`activated_at == floor`). The seeded row sets
        // `last_update_ms == created_at_ms`, so the gate's `fresh` discriminator
        // (`COALESCE(last_update_ms, created_at_ms) <= created_at_ms`) reads
        // TRUE and the `at == prior_floor && fresh` arm APPLIES the replay —
        // a no-op only because the replayed worker/deadline equal the seeded
        // values (value-idempotence), not because the gate holds a non-fresh
        // row. (The genuinely-held non-fresh path — a returned-to-`Created` row
        // with `last_update_ms > created_at_ms` — is covered by
        // `replayed_activation_is_held_on_a_non_fresh_row`.) On CONFLICT the
        // floor is never lowered.
        let terminal_end = job.terminal_end;
        let end_ms = terminal_end.map(|t| t.at);
        // Unknown (legacy `0`) creation falls back to the retained terminal
        // instant when there is one — never the later batch time, which would
        // put `creationTime` after `endTime` — else to the batch time.
        let last_update = if job.created_at != 0 {
            job.created_at
        } else {
            end_ms.unwrap_or(now_ms)
        };
        let creation_ms = bounded_creation(last_update, end_ms);
        let last_update = end_ms.unwrap_or(last_update);
        let deadline = job.deadline.or(terminal_end.and_then(|t| t.deadline));
        let replay_floor = job.created_at.max(job.activated_at.unwrap_or(0));
        tx.cexecute(
            "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, job_type, \
             state, retries, worker, deadline_ms, process_definition_id, process_definition_key, \
             job_kind, listener_event_type, lease_token, error_message, error_code, \
             has_failed_with_retries_left, created_at_ms, last_update_ms, business_id, \
             last_event_identity_ms, end_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, \
             ?18, ?19, (SELECT business_id FROM process_instances WHERE key = ?2), ?20, ?21) \
             ON CONFLICT(key) DO UPDATE SET state = excluded.state, retries = excluded.retries, \
             worker = excluded.worker, deadline_ms = excluded.deadline_ms, \
             lease_token = excluded.lease_token, error_message = excluded.error_message, \
             error_code = excluded.error_code, \
             has_failed_with_retries_left = excluded.has_failed_with_retries_left, \
             end_ms = COALESCE(jobs.end_ms, excluded.end_ms), \
             created_at_ms = CASE WHEN jobs.end_ms IS NULL AND excluded.end_ms IS NOT NULL \
                 THEN MIN(jobs.created_at_ms, excluded.end_ms) \
                 WHEN jobs.end_ms IS NOT NULL \
                 THEN MIN(jobs.created_at_ms, jobs.end_ms) \
                 ELSE jobs.created_at_ms END, \
             last_update_ms = CASE WHEN jobs.end_ms IS NULL AND excluded.end_ms IS NOT NULL \
                 THEN excluded.last_update_ms ELSE jobs.last_update_ms END, \
             last_event_identity_ms = MAX(COALESCE(jobs.last_event_identity_ms, 0), excluded.last_event_identity_ms)",
            params![
                job.key as i64,
                job.instance_key as i64,
                job.element_instance_key as i64,
                job.element_id,
                job.job_type,
                job_state_code(job.state),
                job.retries,
                // Normalize the seeded worker exactly as the event-driven
                // projection does: a pre-normalization snapshot can carry
                // `Some("")` for a job activated with an explicitly-empty worker,
                // which is not an attribution and must seed SQL `NULL`, not `""`.
                // Otherwise a later terminal `COALESCE(?, worker)` (whose own
                // capture is now `None`) would preserve the empty string and pin
                // the row to a bogus empty worker (#1191).
                worker_attribution(job.worker.as_deref()),
                deadline.map(|d| d as i64),
                def_id,
                def_key,
                kind_code,
                event_code,
                job.lease_token,
                // Zeebe job error metadata (#1327). Retained in engine state so a
                // compaction-floor rebuild re-seeds them here instead of losing
                // them to the compacted `JobFailed`/`JobErrorThrown` events.
                job.error_message,
                job.error_code,
                // A terminal job is never retry-eligible (#1551 review): a
                // snapshot recorded before the engine cleared the flag at the
                // terminal transition can carry `true` on a Completed/Canceled
                // job, and seeding it verbatim would let that terminal job
                // select its instance for `hasRetriesLeft` searches and
                // migration batches. Converge with the current reducer
                // semantics (which clear the flag on every terminal
                // transition) instead of preserving the pre-change value.
                i64::from(
                    job.has_failed_with_retries_left
                        && !matches!(job.state, JobState::Completed | JobState::Canceled),
                ),
                creation_ms as i64,
                last_update as i64,
                replay_floor as i64,
                end_ms.map(|e| e as i64),
            ],
        )?;
    }

    // 8) Incidents (+ surface their flag on the owning instance/element while active).
    for inc in state.incidents.values() {
        let (def_id, def_key) = instance_def(tx, inc.instance_key);
        tx.cexecute(
            "INSERT INTO incidents (key, instance_key, element_instance_key, element_id, kind, \
             state, reason, job_key, created_at_ms, process_definition_id, process_definition_key) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
             ON CONFLICT(key) DO UPDATE SET state = excluded.state",
            params![
                inc.key as i64,
                inc.instance_key as i64,
                inc.element_instance_key as i64,
                inc.element_id,
                incident_kind_code(inc.kind),
                incident_state_code(inc.state),
                inc.reason,
                inc.job_key.map(|k| k as i64),
                inc.created_at as i64,
                def_id,
                def_key,
            ],
        )?;
        if inc.state == IncidentState::Active {
            tx.cexecute(
                "UPDATE process_instances SET has_incident = 1 WHERE key = ?1",
                params![inc.instance_key as i64],
            )?;
            tx.cexecute(
                "UPDATE element_instances SET has_incident = 1, incident_key = ?2 \
                 WHERE element_instance_key = ?1",
                params![inc.element_instance_key as i64, inc.key as i64],
            )?;
        }
    }

    // 9) User tasks.
    for ut in state.user_tasks.values() {
        let (def_id, def_key) = instance_def(tx, ut.instance_key);
        let version = instance_version(tx, ut.instance_key);
        let groups = serde_json::to_string(&ut.candidate_groups).unwrap_or_else(|_| "[]".into());
        let users = serde_json::to_string(&ut.candidate_users).unwrap_or_else(|_| "[]".into());
        tx.cexecute(
            "INSERT INTO user_tasks (key, instance_key, element_instance_key, element_id, \
             state, assignee, candidate_groups, candidate_users, due_date, follow_up_date, \
             priority, created_at_ms, process_definition_id, process_definition_key, \
             process_definition_version, form_key, external_form_reference, business_id) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, \
             (SELECT business_id FROM process_instances WHERE key = ?2)) \
             ON CONFLICT(key) DO UPDATE SET state = excluded.state",
            params![
                ut.key as i64,
                ut.instance_key as i64,
                ut.element_instance_key as i64,
                ut.element_id,
                user_task_state_code(ut.state),
                ut.assignee.as_ref(),
                groups,
                users,
                ut.due_date.as_ref(),
                ut.follow_up_date.as_ref(),
                ut.priority,
                ut.created_at as i64,
                def_id,
                def_key,
                version,
                ut.form_key.map(|k| k as i64),
                ut.external_form_reference.as_ref(),
            ],
        )?;
    }

    // 10) Open message subscriptions (waiting states). A settled subscription
    //     (Correlated/Canceled) is retained in engine state as an audit trail but
    //     is not a live wait, so the event projector deletes its read-model row;
    //     mirror that by projecting only the open ones. An ack-paced (#1949)
    //     subscription awaiting its acknowledgement is still a live wait (the
    //     event projector keeps it until the ack settles it), even when a
    //     one-shot reservation already marked it `Correlated`; its captured
    //     paced-correlation metadata is rebuilt below so the ack still
    //     records history after the reseed. A CANCELED subscription is never
    //     a live wait, even with an ack in flight (its close already dropped
    //     the wait in the event projector, and a later accepted ack would not
    //     drop a recreated one): only its captured metadata is rebuilt.
    for sub in state.message_subscriptions.values() {
        if !is_tracked_message_wait(sub.element_instance_key, &sub.kind) {
            continue;
        }
        let live_wait = match sub.state {
            nanobpmn_engine_core::MessageSubscriptionState::Open
            | nanobpmn_engine_core::MessageSubscriptionState::Opening => true,
            nanobpmn_engine_core::MessageSubscriptionState::Canceled => false,
            _ => sub.awaiting_ack.is_some(),
        };
        if live_wait {
            let non_interrupting = is_non_interrupting(&sub.kind);
            tx.cexecute(
                "INSERT INTO message_subscriptions (subscription_key, instance_key, \
                 element_instance_key, element_id, message_name, correlation_key, created_at_ms, \
                 non_interrupting, business_id) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, (SELECT business_id FROM process_instances WHERE key = ?2)) \
                 ON CONFLICT(subscription_key) DO UPDATE SET \
                 element_instance_key = excluded.element_instance_key, \
                 element_id = excluded.element_id, \
                 message_name = excluded.message_name, \
                 correlation_key = excluded.correlation_key, \
                 non_interrupting = excluded.non_interrupting",
                params![
                    sub.key as i64,
                    sub.instance_key as i64,
                    wait_host_key(sub.instance_key, sub.element_instance_key) as i64,
                    sub.element_id,
                    sub.message_name,
                    sub.correlation_key,
                    now_ms as i64,
                    non_interrupting as i64,
                ],
            )?;
        }
        if let Some(awaiting) = &sub.awaiting_ack {
            tx.cexecute(
                "INSERT OR REPLACE INTO paced_message_correlations (subscription_key, \
                     message_key, instance_key, element_instance_key, element_id, \
                     message_name, correlation_key) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    sub.key as i64,
                    awaiting.message_key as i64,
                    sub.instance_key as i64,
                    wait_host_key(sub.instance_key, sub.element_instance_key) as i64,
                    sub.element_id,
                    sub.message_name,
                    sub.correlation_key,
                ],
            )?;
        }
    }

    // 11) Message start event subscriptions (definition-scoped, #1499). These
    //     never settle, so every one held in engine state is live; project them
    //     all, keyed by message name like the event projector.
    project_message_start_subscriptions_from_state(tx, state, now_ms)?;

    project_event_waits_from_state(tx, state)
}

/// Projects every message start subscription held by the live engine `state`
/// (definition-scoped, never settle — so all are live). Shared by the #732
/// reseed and the schema-v15 upgrade backfill
/// ([`ReadStore::backfill_pending_event_waits`]); idempotent.
fn project_message_start_subscriptions_from_state(
    tx: &rusqlite::Transaction,
    state: &nanobpmn_engine_core::State,
    now_ms: u64,
) -> rusqlite::Result<()> {
    // Seeded rows reflect every event below the cursor: that is their floor.
    let cursor: i64 = tx
        .query_row(
            "SELECT v FROM meta WHERE k = 'exported_position'",
            [],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    for sub in state.message_start_subscriptions.values() {
        upsert_message_start_subscription(
            tx,
            &sub.message_name,
            sub.process_definition_key,
            &sub.process_id,
            &sub.start_element_id,
            sub.tool_name.as_deref(),
            &sub.tool_properties,
            cursor.max(0) as u64,
            now_ms,
        )?;
    }
    Ok(())
}

/// The single upsert for a `message_start_subscriptions` row, shared by the
/// event projector and the engine-state seed/backfill.
///
/// Replay-safe under `ReadStore::export`'s overlapping-prefix contract: a row
/// is only replaced by a **strictly newer** definition (process definition
/// keys are allocated monotonically, so a later deployment always carries a
/// larger key). Replaying the same or an older deployment's creation is a
/// no-op — it neither regresses the definition/tool metadata nor re-stamps
/// `created_at_ms` (`lastUpdatedDate`). The ordering is durable in the row
/// itself, so it holds equally after a snapshot seed.
///
/// Same-definition conflict (older journals: two starts in one definition whose
/// names resolve to the same message, e.g. `go` and `="go"`): the engine keeps
/// the **later** creation, so a same-key creation for a *different* element
/// replaces the element/tool fields — but only from a **strictly later**
/// journal `position` than the row's `last_event_position` (seeds stamp the
/// cursor), so replaying the earlier creation after the later one is a no-op.
/// It never re-stamps `created_at_ms`.
#[allow(clippy::too_many_arguments)]
fn upsert_message_start_subscription(
    tx: &rusqlite::Transaction,
    message_name: &str,
    process_definition_key: Key,
    process_id: &str,
    start_element_id: &str,
    tool_name: Option<&str>,
    tool_properties: &std::collections::BTreeMap<String, String>,
    position: u64,
    now_ms: u64,
) -> rusqlite::Result<()> {
    let tool_properties_json =
        serde_json::to_string(tool_properties).unwrap_or_else(|_| "{}".to_string());
    tx.cexecute(
        "INSERT INTO message_start_subscriptions (message_name, process_definition_key, \
         process_id, start_element_id, tool_name, tool_properties, created_at_ms, \
         last_event_position) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(message_name) DO UPDATE SET \
         process_definition_key = excluded.process_definition_key, \
         process_id = excluded.process_id, \
         start_element_id = excluded.start_element_id, \
         tool_name = excluded.tool_name, \
         tool_properties = excluded.tool_properties, \
         created_at_ms = CASE WHEN excluded.process_definition_key > \
         message_start_subscriptions.process_definition_key THEN excluded.created_at_ms \
         ELSE message_start_subscriptions.created_at_ms END, \
         last_event_position = MAX(excluded.last_event_position, \
         message_start_subscriptions.last_event_position) \
         WHERE excluded.process_definition_key > message_start_subscriptions.process_definition_key \
         OR (excluded.process_definition_key = message_start_subscriptions.process_definition_key \
         AND excluded.start_element_id <> message_start_subscriptions.start_element_id \
         AND excluded.last_event_position > message_start_subscriptions.last_event_position)",
        params![
            message_name,
            process_definition_key as i64,
            process_id,
            start_element_id,
            tool_name,
            tool_properties_json,
            now_ms as i64,
            position as i64,
        ],
    )?;
    Ok(())
}

/// Projects every open timer / signal / conditional wait held by the live engine
/// `state` into `event_waits` — row-for-row what [`project`] produces from the
/// `*Created` events. Shared by the #732 reseed and the schema-v9 upgrade
/// backfill ([`ReadStore::backfill_pending_event_waits`]); idempotent.
fn project_event_waits_from_state(
    tx: &rusqlite::Transaction,
    state: &nanobpmn_engine_core::State,
) -> rusqlite::Result<()> {
    use nanobpmn_engine_core::{MessageSubscriptionState, TimerState};
    let open = |s: MessageSubscriptionState| {
        matches!(
            s,
            MessageSubscriptionState::Open | MessageSubscriptionState::Opening
        )
    };
    for t in state.timers.values() {
        if t.state == TimerState::Created {
            insert_event_wait(
                tx,
                t.key,
                EventWaitType::Timer,
                t.instance_key,
                t.element_instance_key,
                &t.element_id,
                "",
                Some(t.due_at),
                is_non_interrupting_timer(&t.kind),
            )?;
        }
    }
    for sub in state.signal_subscriptions.values() {
        if open(sub.state) {
            insert_event_wait(
                tx,
                sub.key,
                EventWaitType::Signal,
                sub.instance_key,
                sub.element_instance_key,
                &sub.element_id,
                &sub.signal_name,
                None,
                is_non_interrupting(&sub.kind),
            )?;
        }
    }
    for sub in state.conditional_subscriptions.values() {
        if open(sub.state) {
            insert_event_wait(
                tx,
                sub.key,
                EventWaitType::Condition,
                sub.instance_key,
                sub.element_instance_key,
                &sub.element_id,
                &sub.condition,
                None,
                is_non_interrupting(&sub.kind),
            )?;
        }
    }
    Ok(())
}

/// An *empty* worker string is not an attribution: a job activated with an
/// explicitly-supplied `""` (e.g. forwarded verbatim by the REST activation
/// handler) carries no worker, so a terminal row must project it to SQL `NULL`
/// — leaving any pre-existing attribution untouched under `COALESCE(?, worker)`
/// — rather than overwriting the row with an empty attribution. The engine's
/// `JobActivated` reducer normalizes this at the source for freshly-emitted
/// events; this guard keeps the projection correct when *replaying* any event
/// persisted before that normalization existed, and when *seeding* from a
/// pre-normalization snapshot in `project_engine_state`.
fn is_non_interrupting(kind: &nanobpmn_engine_core::MessageSubscriptionKind) -> bool {
    // Derived from the engine's own retention rule (a non-interrupting
    // boundary or a non-interrupting event sub-process start stays open after
    // it triggers), so the projection cannot drift from the engine (#1555).
    kind.stays_open_after_trigger()
}

/// Whether a timer is non-interrupting (projected as such). Mirrors
/// [`is_non_interrupting`] for the timer kinds.
fn is_non_interrupting_timer(kind: &nanobpmn_engine_core::TimerKind) -> bool {
    matches!(
        kind,
        nanobpmn_engine_core::TimerKind::NonInterruptingBoundary { .. }
            | nanobpmn_engine_core::TimerKind::EventSubProcess {
                interrupting: false,
                ..
            }
    )
}

/// The element-instance key a wait projects under. The engine parks a
/// process-level event sub-process start (#1555) on the engine-only host key
/// `0` — the process scope itself — but the process scope's element instance
/// IS the process instance, so the read model reports the process-instance key
/// there (Zeebe parity; filters by that key must match). Every wait insert —
/// open message / timer / signal / conditional rows, the seed path, and the
/// correlation history — routes through this one normalisation (review
/// r4578375368), so no projection path can leak the `0`.
fn wait_host_key(instance_key: Key, element_instance_key: Key) -> Key {
    if element_instance_key == 0 {
        instance_key
    } else {
        element_instance_key
    }
}

/// Whether a message subscription is an instance wait state the read model
/// tracks. Every engine message subscription belongs to a running instance;
/// the only one resting on element instance `0` is a process-level event
/// sub-process start (#1555), which rests on the process scope itself.
fn is_tracked_message_wait(
    element_instance_key: Key,
    kind: &nanobpmn_engine_core::MessageSubscriptionKind,
) -> bool {
    element_instance_key != 0
        || matches!(
            kind,
            nanobpmn_engine_core::MessageSubscriptionKind::EventSubProcess { .. }
        )
}

/// Upserts one open timer / signal / conditional wait row — the single insert
/// shared by the event projector and the engine-state seed/backfill.
#[allow(clippy::too_many_arguments)]
fn insert_event_wait(
    tx: &rusqlite::Transaction,
    wait_key: Key,
    wait_type: EventWaitType,
    instance_key: Key,
    element_instance_key: Key,
    element_id: &str,
    detail: &str,
    due_at_ms: Option<u64>,
    non_interrupting: bool,
) -> rusqlite::Result<()> {
    tx.cexecute(
        "INSERT INTO event_waits (wait_key, wait_type, instance_key, element_instance_key, \
         element_id, detail, due_at_ms, non_interrupting) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(wait_key) DO NOTHING",
        params![
            wait_key as i64,
            wait_type.as_str(),
            instance_key as i64,
            wait_host_key(instance_key, element_instance_key) as i64,
            element_id,
            detail,
            due_at_ms.map(|d| d as i64),
            non_interrupting as i64,
        ],
    )?;
    Ok(())
}

fn worker_attribution(worker: Option<&str>) -> Option<&str> {
    worker.filter(|w| !w.is_empty())
}

/// Applies a single event to the read model and returns its exact contribution
/// to the in-flight instance gauge: `+1` when it genuinely creates a new active
/// instance, `-1` when it genuinely transitions an active instance to terminal,
/// and `0` otherwise — crucially including idempotent re-deliveries, which must
/// not move the gauge (they were the source of the historical `active_backlog`
/// drift where re-delivered creates permanently inflated the counter).
///
/// Only events that surface in a `search*`/`get*` projection are materialized;
/// the rest (element lifecycle, sequence flows, timers, message subscriptions,
/// start subscriptions) carry no queryable read-model state and are ignored.
/// The job a job-lifecycle event targets, for the durable position gate
/// (#1347). Only events whose projection touches nothing but that job's row
/// are listed — they are skipped wholesale when stale. (`IncidentResolved`
/// also returns its job to `Created`, but touches other tables, so it gates
/// its job write locally via [`job_event_is_stale`].)
fn job_lifecycle_event_key(event: &Event) -> Option<Key> {
    match event {
        Event::JobCreated { job_key, .. }
        | Event::ExecutionListenerJobCreated { job_key, .. }
        | Event::TaskListenerJobCreated { job_key, .. }
        | Event::JobActivated { job_key, .. }
        | Event::JobLockExpired { job_key, .. }
        | Event::JobFailed { job_key, .. }
        | Event::JobErrorThrown { job_key, .. }
        | Event::JobCompleted { job_key, .. }
        | Event::JobCanceled { job_key, .. }
        | Event::JobRetriesUpdated { job_key, .. }
        | Event::JobTimeoutUpdated { job_key, .. } => Some(*job_key),
        _ => None,
    }
}

/// `true` iff the job row exists and already reflects an event at or after
/// `position` — i.e. this event is a replay of (or older than) what the row
/// holds and must be a no-op (#1347). An absent row is never stale.
fn job_event_is_stale(
    tx: &rusqlite::Transaction,
    job_key: Key,
    position: u64,
) -> rusqlite::Result<bool> {
    let last: Option<i64> = tx
        .query_row(
            "SELECT last_event_position FROM jobs WHERE key = ?1",
            params![job_key as i64],
            |r| r.get(0),
        )
        .optional()?;
    Ok(last.is_some_and(|l| position as i64 <= l))
}

/// Records `position` as the newest event projected onto the job row (#1347).
fn stamp_job_position(
    tx: &rusqlite::Transaction,
    job_key: Key,
    position: u64,
) -> rusqlite::Result<()> {
    tx.cexecute(
        "UPDATE jobs SET last_event_position = MAX(last_event_position, ?2) WHERE key = ?1",
        params![job_key as i64, position as i64],
    )?;
    Ok(())
}

/// Raises every job row's durable position floor to the shard's cursor: used
/// when rows were materialised wholesale to reflect every event below the
/// cursor (the v13 migration and the engine-state reseed), never per event.
fn stamp_job_positions_to_cursor(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE jobs SET last_event_position = MAX(last_event_position, \
         COALESCE((SELECT v FROM meta WHERE k = 'exported_position'), 0))",
        [],
    )?;
    Ok(())
}

/// Raises every open message wait's durable position floor to the shard's
/// cursor (#2037): the v21 migration and the engine-state reseed, never per
/// event (see [`stamp_job_positions_to_cursor`]).
fn stamp_message_subscription_positions_to_cursor(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE message_subscriptions SET last_event_position = MAX(last_event_position, \
         COALESCE((SELECT v FROM meta WHERE k = 'exported_position'), 0))",
        [],
    )?;
    Ok(())
}

/// Projects one journal `event` whose durable identity is `position` — its
/// absolute, 1-based index in this shard's journal (#1347).
fn project(
    tx: &rusqlite::Transaction,
    event: &Event,
    position: u64,
    now_ms: u64,
) -> rusqlite::Result<i64> {
    let job_key = job_lifecycle_event_key(event);
    if let Some(job_key) = job_key {
        if job_event_is_stale(tx, job_key, position)? {
            return Ok(0);
        }
        let delta = project_event(tx, event, position, now_ms)?;
        stamp_job_position(tx, job_key, position)?;
        return Ok(delta);
    }
    project_event(tx, event, position, now_ms)
}

/// One instance-scoped `correlated_message_subscriptions` history row.
struct CorrelationHistory<'a> {
    subscription_key: Key,
    message_key: Key,
    host_key: Key,
    instance_key: Key,
    element_id: &'a str,
    message_name: &'a str,
    correlation_key: &'a str,
}

/// #2037: the message shard never sees the owning instance's migration, so a
/// retained open wait still names the pre-migration element. The ack carries
/// the element the engine resolved; re-point the open wait to it — but only
/// when the ack at journal `position` is strictly newer than the event the
/// row already reflects, so an overlapping or out-of-order replay of an older
/// ack never regresses it. A legacy ack (`None`) leaves the row untouched.
fn repoint_open_wait_element(
    tx: &rusqlite::Transaction<'_>,
    subscription_key: u64,
    resolved: Option<&str>,
    position: u64,
) -> rusqlite::Result<()> {
    if let Some(element_id) = resolved {
        tx.cexecute(
            "UPDATE message_subscriptions SET element_id = ?2, last_event_position = ?3 \
             WHERE subscription_key = ?1 AND last_event_position < ?3",
            params![subscription_key as i64, element_id, position as i64],
        )?;
    }
    Ok(())
}

/// Snapshots the definition `instance_key` runs on this shard at the moment it
/// consumes `message_key` through `subscription_key` (#2045). A no-op when the
/// instance is not projected here; first write wins, so a replay after a later
/// migration never re-attributes the correlation.
fn snapshot_correlation_definition(
    tx: &rusqlite::Transaction,
    message_key: Key,
    subscription_key: Key,
    instance_key: Key,
) -> rusqlite::Result<()> {
    tx.cexecute(
        "INSERT INTO message_correlation_definitions (message_key, subscription_key, \
         instance_key, process_definition_key) \
         SELECT ?1, ?2, key, process_definition_key FROM process_instances WHERE key = ?3 \
         ON CONFLICT(message_key, subscription_key) DO NOTHING",
        params![
            message_key as i64,
            subscription_key as i64,
            instance_key as i64
        ],
    )?;
    Ok(())
}

/// The single canonical insert of an instance-scoped correlation history row.
fn insert_correlation_history(
    tx: &rusqlite::Transaction,
    now_ms: u64,
    h: CorrelationHistory<'_>,
) -> rusqlite::Result<()> {
    tx.cexecute(
        "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
         instance_key, element_instance_key, element_id, message_name, correlation_key, \
         correlation_time_ms, partition_id, business_id) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, (SELECT business_id FROM process_instances WHERE key = ?3)) \
         ON CONFLICT(message_key, subscription_key) DO NOTHING",
        params![
            h.message_key as i64,
            h.subscription_key as i64,
            h.instance_key as i64,
            h.host_key as i64,
            h.element_id,
            h.message_name,
            h.correlation_key,
            now_ms as i64,
            // 1-based partition id (Camunda/Zeebe convention), to
            // match the topology mapping in main.rs.
            (partition_of(h.subscription_key) + 1) as i64,
        ],
    )?;
    // #2147: queue the row for the post-commit write-through to the archive.
    tx.cexecute(CORRELATION_PENDING_DDL, [])?;
    tx.cexecute(
        "INSERT OR IGNORE INTO temp._correlation_pending (message_key, subscription_key) \
         VALUES (?1, ?2)",
        params![h.message_key as i64, h.subscription_key as i64],
    )?;
    Ok(())
}

/// Records a message correlation's history row and settles its open wait
/// row (kept for a non-interrupting boundary, which can correlate again).
/// `host_key` is the wait's [`wait_host_key`].
fn project_message_correlation(
    tx: &rusqlite::Transaction,
    now_ms: u64,
    subscription_key: Key,
    message_key: Key,
    host_key: Key,
    instance_key: Key,
    element_id: &str,
) -> rusqlite::Result<()> {
    // Only a subscription the open read model tracks (see
    // `is_tracked_message_wait`) has an open row to recover the message
    // name / key / flag from; the row lookup below is that check, so a
    // process-level event sub-process wait (element instance `0`) is
    // recorded too (#1555).
    {
        // Recover the message name / correlation key / interrupting flag
        // from the open row. If the open row is absent (out-of-order replay
        // or partial seeding), skip the history insert entirely rather than
        // record a row with an empty message name / correlation key that
        // would silently corrupt `searchCorrelatedMessageSubscriptions`.
        let captured: Option<(String, String, bool)> = tx
            .query_row(
                "SELECT message_name, correlation_key, non_interrupting \
                 FROM message_subscriptions WHERE subscription_key = ?1",
                params![subscription_key as i64],
                |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0)),
            )
            .optional()?;
        if let Some((message_name, correlation_key, non_interrupting)) = captured {
            insert_correlation_history(
                tx,
                now_ms,
                CorrelationHistory {
                    subscription_key,
                    message_key,
                    host_key,
                    instance_key,
                    element_id,
                    message_name: &message_name,
                    correlation_key: &correlation_key,
                },
            )?;
            // A non-interrupting boundary subscription stays open in the
            // engine so it can correlate again (each correlation spawns a
            // parallel token); keep its open read-model row so subsequent
            // correlations are still recorded. Interrupting boundaries and
            // intermediate catches settle, so their open row is dropped.
            if non_interrupting {
                return Ok(());
            }
        }
    }
    tx.cexecute(
        "DELETE FROM message_subscriptions WHERE subscription_key = ?1",
        params![subscription_key as i64],
    )?;
    Ok(())
}

/// Projects [`Event::ResourceDeleted`] (#1954): removes the deleted
/// resource's definition rows. A process version takes its element metadata
/// any parked suspension and its message start subscriptions with it (search derives `is_latest` from the
/// remaining rows, so the previous version becomes the latest); a DRG takes
/// every decision definition it contains. Idempotent: a replay, or a shard
/// that never held the resource, deletes nothing.
fn project_resource_deleted(
    tx: &rusqlite::Transaction<'_>,
    resource_key: Key,
    kind: nanobpmn_engine_core::DeletedResourceKind,
) -> rusqlite::Result<()> {
    use nanobpmn_engine_core::DeletedResourceKind as K;
    let key = resource_key as i64;
    // #2278: persist the tombstone so a later deploy record for this key (a
    // stale startup seed, an out-of-order durable copy) is not re-projected.
    tx.cexecute(
        "INSERT OR IGNORE INTO deleted_resources (resource_key) VALUES (?1)",
        params![key],
    )?;
    match kind {
        K::Process => {
            tx.cexecute(
                "DELETE FROM process_definitions WHERE key = ?1",
                params![key],
            )?;
            tx.cexecute(
                "DELETE FROM definition_elements WHERE process_definition_key = ?1",
                params![key],
            )?;
            tx.cexecute(
                "DELETE FROM pending_definition_suspensions WHERE key = ?1",
                params![key],
            )?;
            // Mirrors the engine, which drops the version's start
            // subscriptions: no orphaned START_EVENT row survives it.
            tx.cexecute(
                "DELETE FROM message_start_subscriptions WHERE process_definition_key = ?1",
                params![key],
            )?;
        }
        K::DecisionRequirements => delete_decision_requirements(tx, key)?,
        K::Form => {
            tx.cexecute("DELETE FROM forms WHERE form_key = ?1", params![key])?;
        }
        K::Resource => {
            tx.cexecute(
                "DELETE FROM resources WHERE resource_key = ?1",
                params![key],
            )?;
        }
    }
    Ok(())
}

/// Seeds the per-key DRG/decision version tables from the latest-by-id rows
/// of a pre-[`DECISION_VERSIONS_SCHEMA_VERSION`] store (#1954), so deleting
/// such a latest version finds it in the version tables. Idempotent.
fn backfill_decision_versions(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO decision_requirements_versions \
         (drg_key, drg_id, name, version, resource_name, xml) \
         SELECT drg_key, drg_id, name, version, resource_name, xml FROM decision_requirements",
        [],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO decision_definition_versions \
         (decision_key, decision_id, name, version, decision_requirements_key) \
         SELECT decision_key, decision_id, name, version, decision_requirements_key \
         FROM decision_definitions",
        [],
    )?;
    Ok(())
}

/// Upserts one deployed DRG version (#1954): always into the per-key
/// `decision_requirements_versions`, and into the latest-by-id
/// `decision_requirements` only when it is not older than the row there, so
/// the latest table mirrors the engine's `state.decision_requirements`
/// regardless of projection order. The single writer of both tables.
fn upsert_decision_requirements(
    tx: &rusqlite::Transaction<'_>,
    drg_key: Key,
    drg_id: &str,
    name: &str,
    version: i32,
    resource_name: &str,
    xml: &str,
) -> rusqlite::Result<()> {
    let key = drg_key as i64;
    tx.cexecute(
        "INSERT INTO decision_requirements_versions (drg_key, drg_id, name, version, resource_name, xml) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
         ON CONFLICT(drg_key) DO UPDATE SET drg_id = excluded.drg_id, name = excluded.name, \
         version = excluded.version, resource_name = excluded.resource_name, xml = excluded.xml",
        params![key, drg_id, name, version, resource_name, xml],
    )?;
    tx.cexecute(
        "INSERT INTO decision_requirements (drg_id, drg_key, name, version, resource_name, xml) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
         ON CONFLICT(drg_id) DO UPDATE SET drg_key = excluded.drg_key, \
         name = excluded.name, version = excluded.version, \
         resource_name = excluded.resource_name, xml = excluded.xml \
         WHERE excluded.version >= decision_requirements.version",
        params![drg_id, key, name, version, resource_name, xml],
    )?;
    Ok(())
}

/// Upserts one deployed decision version (#1954), the decision counterpart of
/// [`upsert_decision_requirements`]: per key into
/// `decision_definition_versions`, and into the latest-by-id
/// `decision_definitions` unless an equal-or-newer version is already there.
/// The denormalized DRG identity is resolved from the exact DRG version the
/// decision belongs to (projected first, in emission order).
fn upsert_decision_definition(
    tx: &rusqlite::Transaction<'_>,
    decision_key: Key,
    decision_id: &str,
    name: &str,
    version: i32,
    drg_key: Key,
) -> rusqlite::Result<()> {
    tx.cexecute(
        "INSERT INTO decision_definition_versions \
         (decision_key, decision_id, name, version, decision_requirements_key) \
         VALUES (?1, ?2, ?3, ?4, ?5) \
         ON CONFLICT(decision_key) DO UPDATE SET decision_id = excluded.decision_id, \
         name = excluded.name, version = excluded.version, \
         decision_requirements_key = excluded.decision_requirements_key",
        params![
            decision_key as i64,
            decision_id,
            name,
            version,
            drg_key as i64
        ],
    )?;
    // A miss (`None`) happens when a reconciled OLDER DRG version is
    // re-installed after a newer one replaced the latest-only DRG row
    // (#2284): the decision's existing DRG metadata for this same DRG key is
    // then preserved rather than blanked.
    let owner = drg_owner(tx, drg_key)?;
    let found = owner.is_some();
    let (drg_id, drg_name, drg_version) = owner.unwrap_or_default();
    tx.cexecute(
        "INSERT INTO decision_definitions \
         (decision_id, decision_key, name, version, decision_requirements_key, \
          decision_requirements_id, decision_requirements_name, decision_requirements_version) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(decision_id) DO UPDATE SET decision_key = excluded.decision_key, \
         name = excluded.name, version = excluded.version, \
         decision_requirements_id = CASE WHEN ?9 OR decision_definitions.decision_requirements_key \
           != excluded.decision_requirements_key THEN excluded.decision_requirements_id \
           ELSE decision_definitions.decision_requirements_id END, \
         decision_requirements_name = CASE WHEN ?9 OR decision_definitions.decision_requirements_key \
           != excluded.decision_requirements_key THEN excluded.decision_requirements_name \
           ELSE decision_definitions.decision_requirements_name END, \
         decision_requirements_version = CASE WHEN ?9 OR decision_definitions.decision_requirements_key \
           != excluded.decision_requirements_key THEN excluded.decision_requirements_version \
           ELSE decision_definitions.decision_requirements_version END, \
         decision_requirements_key = excluded.decision_requirements_key \
         WHERE excluded.version >= decision_definitions.version",
        params![
            decision_id,
            decision_key as i64,
            name,
            version,
            drg_key as i64,
            drg_id,
            drg_name,
            drg_version,
            found,
        ],
    )?;
    Ok(())
}

/// Projects the deletion of DRG version `drg_key` (#1954), mirroring the
/// engine's `apply_resource_deleted`: drops the version and every decision
/// version it contains, and wherever it was the latest of its id re-points the
/// latest-by-id row at the highest remaining version (or drops it when none
/// remains).
fn delete_decision_requirements(
    tx: &rusqlite::Transaction<'_>,
    drg_key: i64,
) -> rusqlite::Result<()> {
    let decision_ids: Vec<String> = {
        let mut stmt = tx.prepare_cached(
            "SELECT decision_id FROM decision_definition_versions WHERE decision_requirements_key = ?1 \
             UNION SELECT decision_id FROM decision_definitions WHERE decision_requirements_key = ?1",
        )?;
        let rows = stmt.query_map(params![drg_key], |r| r.get(0))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    let drg_ids: Vec<String> = {
        let mut stmt = tx.prepare_cached(
            "SELECT drg_id FROM decision_requirements_versions WHERE drg_key = ?1 \
             UNION SELECT drg_id FROM decision_requirements WHERE drg_key = ?1",
        )?;
        let rows = stmt.query_map(params![drg_key], |r| r.get(0))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    tx.cexecute(
        "DELETE FROM decision_definition_versions WHERE decision_requirements_key = ?1",
        params![drg_key],
    )?;
    tx.cexecute(
        "DELETE FROM decision_requirements_versions WHERE drg_key = ?1",
        params![drg_key],
    )?;
    tx.cexecute(
        "DELETE FROM decision_definitions WHERE decision_requirements_key = ?1",
        params![drg_key],
    )?;
    tx.cexecute(
        "DELETE FROM decision_requirements WHERE drg_key = ?1",
        params![drg_key],
    )?;
    // Restore DRGs first: a restored decision resolves its DRG identity from
    // the versions table, which is already final.
    for drg_id in drg_ids {
        let survivor: Option<(i64, String, i32, String, String)> = tx
            .cquery_row(
                "SELECT drg_key, name, version, resource_name, xml FROM decision_requirements_versions \
                 WHERE drg_id = ?1 ORDER BY version DESC, drg_key DESC LIMIT 1",
                params![drg_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;
        if let Some((key, name, version, resource_name, xml)) = survivor
            && tx
                .cquery_row(
                    "SELECT 1 FROM decision_requirements WHERE drg_id = ?1",
                    params![drg_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_none()
        {
            upsert_decision_requirements(
                tx,
                key as Key,
                &drg_id,
                &name,
                version,
                &resource_name,
                &xml,
            )?;
        }
    }
    for decision_id in decision_ids {
        let survivor: Option<(i64, String, i32, i64)> = tx
            .cquery_row(
                "SELECT decision_key, name, version, decision_requirements_key \
                 FROM decision_definition_versions WHERE decision_id = ?1 \
                 ORDER BY version DESC, decision_key DESC LIMIT 1",
                params![decision_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        if let Some((key, name, version, drg)) = survivor
            && tx
                .cquery_row(
                    "SELECT 1 FROM decision_definitions WHERE decision_id = ?1",
                    params![decision_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_none()
        {
            upsert_decision_definition(tx, key as Key, &decision_id, &name, version, drg as Key)?;
        }
    }
    Ok(())
}

/// The single guarded projection of a definition-suspension transition: a
/// revisioned transition applies iff strictly newer than the recorded
/// revision; a pre-revision one (revision 0) iff no revisioned transition is
/// recorded and its position is strictly greater. With no definition row yet
/// the transition is retained (same guard) in `pending_definition_suspensions`
/// and merged when `ProcessDeployed` lands.
fn project_definition_suspension(
    tx: &rusqlite::Transaction,
    process_definition_key: Key,
    suspended: bool,
    position: u64,
    revision: u64,
) -> rusqlite::Result<()> {
    let args = params![
        process_definition_key as i64,
        suspended as i64,
        position as i64,
        revision as i64
    ];
    let exists = tx
        .cquery_row(
            "SELECT 1 FROM process_definitions WHERE key = ?1",
            params![process_definition_key as i64],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if exists {
        tx.cexecute(
            "UPDATE process_definitions \
             SET suspended = ?2, suspension_position = MAX(suspension_position, ?3), \
                 suspension_revision = MAX(suspension_revision, ?4) \
             WHERE key = ?1 AND ( \
                 (?4 > 0 AND ?4 > suspension_revision) \
                 OR (?4 = 0 AND suspension_revision = 0 AND ?3 > suspension_position))",
            args,
        )?;
    } else {
        tx.cexecute(
            "INSERT INTO pending_definition_suspensions \
                 (key, suspended, suspension_position, suspension_revision) \
             VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT(key) DO UPDATE SET suspended = excluded.suspended, \
                 suspension_position = MAX(suspension_position, excluded.suspension_position), \
                 suspension_revision = MAX(suspension_revision, excluded.suspension_revision) \
             WHERE (excluded.suspension_revision > 0 \
                     AND excluded.suspension_revision > suspension_revision) \
                 OR (excluded.suspension_revision = 0 AND suspension_revision = 0 \
                     AND excluded.suspension_position > suspension_position)",
            args,
        )?;
    }
    Ok(())
}

/// Takes (removes and returns) the transition retained for `key` before its
/// definition was deployed.
fn pending_definition_suspension(
    tx: &rusqlite::Transaction,
    key: Key,
) -> rusqlite::Result<Option<(bool, u64, u64)>> {
    let pending = tx
        .cquery_row(
            "SELECT suspended, suspension_position, suspension_revision \
             FROM pending_definition_suspensions WHERE key = ?1",
            params![key as i64],
            |r| {
                Ok((
                    r.get::<_, i64>(0)? != 0,
                    r.get::<_, i64>(1)? as u64,
                    r.get::<_, i64>(2)? as u64,
                ))
            },
        )
        .optional()?;
    if pending.is_some() {
        tx.cexecute(
            "DELETE FROM pending_definition_suspensions WHERE key = ?1",
            params![key as i64],
        )?;
    }
    Ok(pending)
}

/// The owning DRG's `(id, name, version)` for a decision's DRG key (#2284
/// round 8): from the per-version `decision_requirements_versions` (#1954),
/// the single per-key DRG version store, falling back to the
/// latest-only row (a store migrated mid-flight). `None` only when neither
/// knows the key.
fn drg_owner(
    tx: &rusqlite::Transaction,
    drg_key: u64,
) -> rusqlite::Result<Option<(String, String, i32)>> {
    let row = |sql: &str| {
        tx.cquery_row(sql, params![drg_key as i64], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()
    };
    match row(
        "SELECT drg_id, name, version FROM decision_requirements_versions WHERE drg_key = ?1",
    )? {
        Some(owner) => Ok(Some(owner)),
        None => row("SELECT drg_id, name, version FROM decision_requirements WHERE drg_key = ?1"),
    }
}

fn project_event(
    tx: &rusqlite::Transaction,
    event: &Event,
    position: u64,
    now_ms: u64,
) -> rusqlite::Result<i64> {
    let mut delta: i64 = 0;
    match event {
        Event::ProcessDefinitionSuspensionChanged {
            process_definition_key,
            suspended,
            revision,
        } => {
            if is_resource_tombstoned(tx, *process_definition_key)? {
                return Ok(delta);
            }
            project_definition_suspension(
                tx,
                *process_definition_key,
                *suspended,
                position,
                *revision,
            )?;
        }
        Event::ProcessDeployed {
            process_definition_key,
            version,
            process,
            ..
        } => {
            if is_resource_tombstoned(tx, *process_definition_key)? {
                return Ok(delta);
            }
            let pending = pending_definition_suspension(tx, *process_definition_key)?;
            // Retain EVERY deployed version, keyed by processDefinitionKey (one
            // row per version), so getProcessDefinitionXML / the console diagram
            // can serve any version's verbatim BPMN — including versions that a
            // later redeploy has superseded but whose instances are still around
            // (a redeploy no longer overwrites the prior version's XML, which
            // previously blanked the Explorer diagram of every older-version
            // instance). Search returns every retained version and marks the latest
            // per id with `is_latest`. `ON CONFLICT(key)` refreshes idempotently on
            // replay/re-delivery of the same ProcessDeployed event.
            tx.cexecute(
                "INSERT INTO process_definitions (process_id, key, version, name, xml, start_form_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                 ON CONFLICT(key) DO UPDATE SET process_id = excluded.process_id, version = excluded.version, name = excluded.name, xml = excluded.xml, start_form_id = excluded.start_form_id",
                params![
                    process.id,
                    *process_definition_key as i64,
                    version,
                    process.name.as_ref(),
                    process.xml,
                    process.start_form_id.as_ref()
                ],
            )?;
            // Element metadata (type + BPMN name) keyed by (definition, element
            // id): the per-element lifecycle events carry only an element id, so
            // the element-instance read model resolves `type`/`elementName` here,
            // from the deployed model (the single source of truth).
            for (element_id, element_type, element_name) in definition_element_rows(process) {
                tx.cexecute(
                    "INSERT INTO definition_elements (process_definition_key, element_id, element_type, element_name) \
                     VALUES (?1, ?2, ?3, ?4) \
                     ON CONFLICT(process_definition_key, element_id) DO UPDATE SET \
                     element_type = excluded.element_type, element_name = excluded.element_name",
                    params![
                        *process_definition_key as i64,
                        element_id,
                        element_type,
                        element_name
                    ],
                )?;
            }
            if let Some((suspended, position, revision)) = pending {
                project_definition_suspension(
                    tx,
                    *process_definition_key,
                    suspended,
                    position,
                    revision,
                )?;
            }
        }

        Event::ProcessInstanceCreated {
            instance_key,
            process_id,
            created_at,
            variables,
            tags,
            business_id,
            process_definition_key,
            version,
            parent_process_instance_key,
            parent_element_instance_key,
        } => {
            // Prefer the definition identity the event carries — it pins the
            // instance to the exact version it was created on (a by-key or
            // by-id+version create may target a non-latest version). Fall back to
            // the latest-deployed-so-far lookup for events written before version
            // pinning (`process_definition_key == 0`): during an ordered replay
            // only versions deployed before this create are on record, so the
            // highest version is the one the instance was created on.
            let (def_key, version): (String, i32) = if *process_definition_key != 0 {
                (process_definition_key.to_string(), *version)
            } else {
                tx.query_row(
                    "SELECT key, version FROM process_definitions WHERE process_id = ?1 \
                     ORDER BY version DESC LIMIT 1",
                    params![process_id],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i32>(1)?)),
                )
                .optional()?
                .map(|(k, v)| (k.to_string(), v))
                .unwrap_or_else(|| ("-1".to_string(), 0))
            };
            // Serialize tags as comma-separated string for storage
            let tags_str = tags.join(",");
            // `DO NOTHING` (not `DO UPDATE`): a create is the first event for a
            // key, so the only conflict is an idempotent re-delivery carrying
            // identical fields — refreshing them would be a no-op. `DO NOTHING`
            // lets the row count distinguish a genuine new instance (1 row) from
            // a re-delivery (0 rows), which is what keeps the in-flight gauge
            // exact under replay.
            let inserted = tx.cexecute(
                "INSERT INTO process_instances (key, process_id, process_definition_id, \
                 process_definition_key, version, state, start_date_ms, has_incident, tags, business_id, \
                 parent_process_instance_key, parent_element_instance_key) \
                 VALUES (?1, ?2, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?8, ?9, ?10) \
                 ON CONFLICT(key) DO NOTHING",
                params![
                    *instance_key as i64,
                    process_id,
                    def_key,
                    version,
                    instance_state_code(ProcessInstanceState::Active),
                    *created_at as i64,
                    tags_str,
                    business_id.as_ref(),
                    parent_process_instance_key.map(|k| k as i64),
                    parent_element_instance_key.map(|k| k as i64),
                ],
            )? == 1;
            if inserted {
                delta = 1;
                // Variables the instance was created with (the process-instance
                // row exists now, so the scope's denormalized definition
                // resolves). Skipped on re-delivery: the row already carries
                // them and the instance may since have been pruned/spilled, so
                // re-upserting could resurrect reclaimed variables.
                upsert_variables(tx, *instance_key, *instance_key, variables)?;
            }
        }

        Event::ProcessInstanceCompleted { instance_key } => {
            // `AND state = 0` (Active): only a genuine Active->terminal transition
            // updates a row (1 change => delta -1); a re-delivered completion
            // finds the row already terminal (0 changes) and must not move the
            // gauge.
            let transitioned = tx.cexecute(
                "UPDATE process_instances SET state = ?2 WHERE key = ?1 AND state = 0",
                params![
                    *instance_key as i64,
                    instance_state_code(ProcessInstanceState::Completed)
                ],
            )? == 1;
            if transitioned {
                delta = -1;
            }
            // A completed instance holds no open message subscriptions; drop any
            // so they stop surfacing as MESSAGE wait states.
            tx.cexecute(
                "DELETE FROM message_subscriptions WHERE instance_key = ?1",
                params![*instance_key as i64],
            )?;
            tx.cexecute(
                "DELETE FROM event_waits WHERE instance_key = ?1",
                params![*instance_key as i64],
            )?;
        }

        Event::ProcessInstanceTerminated { instance_key } => {
            // `AND state = 0`: count a genuine Active->Terminated transition only
            // (see ProcessInstanceCompleted).
            let transitioned = tx.cexecute(
                "UPDATE process_instances SET state = ?2, has_incident = 0 WHERE key = ?1 AND state = 0",
                params![
                    *instance_key as i64,
                    instance_state_code(ProcessInstanceState::Terminated)
                ],
            )? == 1;
            if transitioned {
                delta = -1;
            }
            // Close any incident still active on the terminated instance, so it
            // no longer surfaces as open in incident search.
            tx.cexecute(
                "UPDATE incidents SET state = ?2 WHERE instance_key = ?1 AND state = ?3",
                params![
                    *instance_key as i64,
                    incident_state_code(IncidentState::Resolved),
                    incident_state_code(IncidentState::Active),
                ],
            )?;
            // Every element instance still ACTIVE when the process is terminated
            // transitions to TERMINATED (the engine emits no per-element terminate
            // event — termination is a process-scope event).
            tx.cexecute(
                "UPDATE element_instances SET state = ?2, end_date_ms = ?3, has_incident = 0, \
                 incident_key = NULL WHERE instance_key = ?1 AND state = ?4",
                params![
                    *instance_key as i64,
                    element_instance_state_code(ElementInstanceState::Terminated),
                    now_ms as i64,
                    element_instance_state_code(ElementInstanceState::Active),
                ],
            )?;
            // A terminated instance holds no open message subscriptions.
            tx.cexecute(
                "DELETE FROM message_subscriptions WHERE instance_key = ?1",
                params![*instance_key as i64],
            )?;
            tx.cexecute(
                "DELETE FROM event_waits WHERE instance_key = ?1",
                params![*instance_key as i64],
            )?;
        }

        Event::ProcessInstanceSuspended { instance_key, at } => {
            // Record the most-recent suspension instant. `AND state = 0` guards
            // against suspending a row that has already reached a terminal base
            // state; a suspended instance keeps its `Active` base code (0) and
            // stays in the in-flight gauge, so `delta` is unchanged. The
            // nullable `suspended_date_ms` column is the single source of truth
            // from which the derived `Suspended` state and `suspendedDate` value
            // are both read (see `map_instance`).
            tx.cexecute(
                "UPDATE process_instances SET suspended_date_ms = ?2 WHERE key = ?1 AND state = 0",
                params![*instance_key as i64, *at as i64],
            )?;
        }

        Event::ProcessInstanceResumed { instance_key } => {
            // Clear the suspension record so the instance derives back to
            // `Active` and its `suspendedDate` reverts to null. The base state
            // code was never moved off 0, so the gauge is unchanged.
            tx.cexecute(
                "UPDATE process_instances SET suspended_date_ms = NULL WHERE key = ?1",
                params![*instance_key as i64],
            )?;
        }

        // Audit record only: the modification's element activations and
        // terminations arrive as their own events and are projected there.
        Event::ProcessInstanceModified { .. } => {}

        Event::ElementActivating {
            instance_key,
            element_instance_key,
            element_id,
            scope,
            ..
        } => {
            // A token parked in `ACTIVATING` on an activation-time incident
            // never emits `ElementActivated`, so stamp its scope here. `0` is
            // ambiguous (root scope, or a legacy record predating the field)
            // and must not overwrite an already-known scope on replay.
            upsert_element_instance(
                tx,
                now_ms,
                *instance_key,
                *element_instance_key,
                element_id,
                (*scope != 0).then_some(*scope),
            )?;
        }

        Event::ElementActivated {
            instance_key,
            element_instance_key,
            element_id,
            scope,
        } => {
            // `ElementActivating` may have been pruned/spilled or never observed
            // (older journals); upsert so the row exists, and stamp the scope.
            upsert_element_instance(
                tx,
                now_ms,
                *instance_key,
                *element_instance_key,
                element_id,
                Some(*scope),
            )?;
        }

        Event::ElementCompleted {
            element_instance_key,
            ..
        } => {
            // Only a genuine Active->Completed transition stamps an end date; a
            // re-delivery finds the row already terminal and is a no-op.
            tx.cexecute(
                "UPDATE element_instances SET state = ?2, end_date_ms = ?3 \
                 WHERE element_instance_key = ?1 AND state = ?4",
                params![
                    *element_instance_key as i64,
                    element_instance_state_code(ElementInstanceState::Completed),
                    now_ms as i64,
                    element_instance_state_code(ElementInstanceState::Active),
                ],
            )?;
        }

        Event::ElementTerminated {
            element_instance_key,
            ..
        } => {
            // An element interrupted by a boundary / event sub-process /
            // teardown (#1535) ends TERMINATED, not COMPLETED (Camunda parity).
            tx.cexecute(
                "UPDATE element_instances SET state = ?2, end_date_ms = ?3 \
                 WHERE element_instance_key = ?1 AND state = ?4",
                params![
                    *element_instance_key as i64,
                    element_instance_state_code(ElementInstanceState::Terminated),
                    now_ms as i64,
                    element_instance_state_code(ElementInstanceState::Active),
                ],
            )?;
        }

        // --- Timer / signal / conditional waits (TIMER/SIGNAL/CONDITION) -----
        Event::TimerCreated {
            timer_key,
            instance_key,
            element_instance_key,
            element_id,
            due_at,
            kind,
            ..
        } => insert_event_wait(
            tx,
            *timer_key,
            EventWaitType::Timer,
            *instance_key,
            *element_instance_key,
            element_id,
            "",
            Some(*due_at),
            is_non_interrupting_timer(kind),
        )?,
        Event::SignalSubscriptionCreated {
            subscription_key,
            instance_key,
            element_instance_key,
            element_id,
            signal_name,
            kind,
        } => insert_event_wait(
            tx,
            *subscription_key,
            EventWaitType::Signal,
            *instance_key,
            *element_instance_key,
            element_id,
            signal_name,
            None,
            is_non_interrupting(kind),
        )?,
        Event::ConditionalSubscriptionCreated {
            subscription_key,
            instance_key,
            element_instance_key,
            element_id,
            condition,
            kind,
            ..
        } => insert_event_wait(
            tx,
            *subscription_key,
            EventWaitType::Condition,
            *instance_key,
            *element_instance_key,
            element_id,
            condition,
            None,
            is_non_interrupting(kind),
        )?,
        // A timer fires once (the engine has no cycle timers), so it always
        // settles; cancellation settles every kind.
        Event::TimerTriggered { timer_key: key, .. }
        | Event::TimerCanceled { timer_key: key, .. }
        | Event::SignalSubscriptionCanceled {
            subscription_key: key,
            ..
        }
        | Event::ConditionalSubscriptionCanceled {
            subscription_key: key,
            ..
        } => {
            tx.cexecute(
                "DELETE FROM event_waits WHERE wait_key = ?1",
                params![*key as i64],
            )?;
        }
        // A non-interrupting boundary signal/condition stays open in the engine
        // (it can fire again); anything else settles on firing.
        Event::SignalCorrelated {
            subscription_key: key,
            ..
        }
        | Event::ConditionalTriggered {
            subscription_key: key,
            ..
        } => {
            tx.cexecute(
                "DELETE FROM event_waits WHERE wait_key = ?1 AND non_interrupting = 0",
                params![*key as i64],
            )?;
        }

        // --- Message subscriptions (MESSAGE wait states) ---------------------
        // Only instance-scoped subscriptions (a running element instance parked
        // on a message catch) are tracked; message-*start* subscriptions carry
        // no element instance and are not element-instance wait states.
        Event::MessageSubscriptionCreated {
            start_message_key: _,
            subscription_key,
            instance_key,
            element_instance_key,
            element_id,
            message_name,
            correlation_key,
            kind,
        } => {
            if is_tracked_message_wait(*element_instance_key, kind) {
                let non_interrupting = is_non_interrupting(kind);
                tx.cexecute(
                    "INSERT INTO message_subscriptions (subscription_key, instance_key, \
                     element_instance_key, element_id, message_name, correlation_key, created_at_ms, \
                     non_interrupting, business_id, last_event_position) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, (SELECT business_id FROM process_instances WHERE key = ?2), ?9) \
                     ON CONFLICT(subscription_key) DO UPDATE SET \
                     element_instance_key = excluded.element_instance_key, \
                     element_id = excluded.element_id, \
                     message_name = excluded.message_name, \
                     correlation_key = excluded.correlation_key, \
                     non_interrupting = excluded.non_interrupting, \
                     last_event_position = excluded.last_event_position \
                     WHERE excluded.last_event_position > message_subscriptions.last_event_position",
                    params![
                        *subscription_key as i64,
                        *instance_key as i64,
                        wait_host_key(*instance_key, *element_instance_key) as i64,
                        element_id,
                        message_name,
                        correlation_key,
                        now_ms as i64,
                        non_interrupting as i64,
                        position as i64,
                    ],
                )?;
            }
        }

        // A process-level message start event subscription opened at deploy time
        // (#1499): the definition-scoped `START_EVENT` row, carrying the MCP tool
        // metadata the start event declared via `zeebe:properties`. Keyed by
        // message name — a redeploy with the same start message replaces the row
        // (mirroring the engine's `message_start_subscriptions` map). The
        // `tool_properties` map is stored as a JSON object string (the REST
        // `toolProperties` wire shape).
        Event::MessageStartSubscriptionCreated {
            process_definition_key,
            process_id,
            message_name,
            start_element_id,
            tool_name,
            tool_properties,
        } => {
            upsert_message_start_subscription(
                tx,
                message_name,
                *process_definition_key,
                process_id,
                start_element_id,
                tool_name.as_deref(),
                tool_properties,
                position,
                now_ms,
            )?;
        }

        // A message correlated to an open subscription: record it in the
        // correlated (history) table. The open row still holds the message name,
        // correlation key and interrupting flag at this point (none of which are
        // carried on the correlation event), so capture them before deciding
        // whether to drop it. `RemoteMessageCorrelation` is the multi-partition
        // counterpart of `MessageCorrelated` — when the process instance lives on
        // another partition, the message partition settles the canonical
        // subscription with this event instead. In both cases `subscription_key`
        // is the canonical (message-partition) subscription, so its partition is
        // the one that correlated the message.
        Event::MessageCorrelated {
            subscription_key,
            message_key,
            instance_key,
            element_instance_key,
            element_id,
            ..
        } => {
            // Emitted on the INSTANCE partition for every consumption
            // (local or remote, paced or not), so this shard knows the
            // definition the instance runs at consumption (#2045).
            snapshot_correlation_definition(tx, *message_key, *subscription_key, *instance_key)?;
            project_message_correlation(
                tx,
                now_ms,
                *subscription_key,
                *message_key,
                wait_host_key(*instance_key, *element_instance_key),
                *instance_key,
                element_id,
            )?;
        }
        Event::RemoteMessageCorrelation {
            subscription_key,
            message_key,
            instance_key,
            element_instance_key,
            element_id,
            ack_partition: None,
            ..
        } => {
            project_message_correlation(
                tx,
                now_ms,
                *subscription_key,
                *message_key,
                wait_host_key(*instance_key, *element_instance_key),
                *instance_key,
                element_id,
            )?;
        }
        // An ack-paced (#1949) delivery is only a RESERVATION: the instance
        // partition may still defer it (suspended) or reject it. Capture the
        // open wait's metadata now, because a routed close (e.g. a
        // non-interrupting boundary whose scope ends) can drop the open wait
        // before the consuming acknowledgement arrives. The open wait and its
        // history row are settled only by the acknowledgement (below).
        Event::RemoteMessageCorrelation {
            subscription_key,
            message_key,
            ack_partition: Some(_),
            ..
        } => {
            tx.cexecute(
                "INSERT OR REPLACE INTO paced_message_correlations (subscription_key, \
                 message_key, instance_key, element_instance_key, element_id, message_name, \
                 correlation_key) \
                 SELECT subscription_key, ?2, instance_key, element_instance_key, element_id, \
                 message_name, correlation_key FROM message_subscriptions \
                 WHERE subscription_key = ?1",
                params![*subscription_key as i64, *message_key as i64],
            )?;
        }
        // A deferral (suspended instance) releases the reservation but keeps
        // the open wait: the resume re-delivers through a fresh reservation
        // that re-captures the metadata, so drop this message's captured row
        // now — otherwise a message that expires before the resume leaves it
        // behind forever (Copilot r4701976472).
        Event::MessageCorrelationAcknowledged {
            subscription_key,
            message_key,
            deferred: true,
            element_id: resolved_element_id,
            ..
        } => {
            repoint_open_wait_element(
                tx,
                *subscription_key,
                resolved_element_id.as_deref(),
                position,
            )?;
            tx.cexecute(
                "DELETE FROM paced_message_correlations \
                 WHERE subscription_key = ?1 AND message_key = ?2",
                params![*subscription_key as i64, *message_key as i64],
            )?;
        }
        // The settling answer to an ack-paced reservation. Otherwise: a consuming ack records history
        // from the captured metadata, and `accepted == false` means the
        // engine closed the subscription (a one-shot consumed, or a
        // permanently rejected delivery such as a losing event-gateway catch,
        // whose reservation already marked it correlated so no cancellation
        // follows) — drop the open wait.
        Event::MessageCorrelationAcknowledged {
            subscription_key,
            message_key,
            accepted,
            consumed,
            deferred: false,
            element_id: resolved_element_id,
            ..
        } => {
            let captured: Option<(i64, i64, String, String, String)> = tx
                .query_row(
                    "SELECT instance_key, element_instance_key, element_id, message_name, \
                     correlation_key FROM paced_message_correlations \
                     WHERE subscription_key = ?1 AND message_key = ?2",
                    params![*subscription_key as i64, *message_key as i64],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()?;
            if *consumed
                && let Some((instance_key, host_key, element_id, message_name, correlation_key)) =
                    &captured
            {
                    insert_correlation_history(
                        tx,
                        now_ms,
                        CorrelationHistory {
                            subscription_key: *subscription_key,
                            message_key: *message_key,
                            host_key: *host_key as Key,
                            instance_key: *instance_key as Key,
                            // The ack's resolved (post-migration) element
                            // wins over the one captured at reservation
                            // (#2037); a legacy ack carries none.
                            element_id: resolved_element_id.as_ref().unwrap_or(element_id),
                            message_name,
                            correlation_key,
                        },
                    )?;
            }
            tx.cexecute(
                "DELETE FROM paced_message_correlations \
                 WHERE subscription_key = ?1 AND message_key = ?2",
                params![*subscription_key as i64, *message_key as i64],
            )?;
            if *accepted {
                repoint_open_wait_element(
                tx,
                *subscription_key,
                resolved_element_id.as_deref(),
                position,
            )?;
            } else {
                tx.cexecute(
                    "DELETE FROM message_subscriptions WHERE subscription_key = ?1",
                    params![*subscription_key as i64],
                )?;
            }
        }

        // A message correlated to a process-level message start event (#1300).
        // There is no open instance-scoped row to settle; the event carries the
        // message name / correlation key itself. The start event has not been
        // activated yet, so its element instance key is unknown (0). The
        // business id is snapshotted from the instance the message created
        // (projected by the preceding `ProcessInstanceCreated`). The
        // subscription key is the canonical derived start-subscription key
        // ([`message_start_subscription_key`]) — the same identity the
        // `START_EVENT` search rows carry — rather than the event's
        // definition-key placeholder, which is shared by every message start
        // event of one definition (#1499).
        Event::MessageStartEventCorrelated {
            message_key,
            process_definition_key,
            instance_key,
            element_id,
            message_name,
            correlation_key,
            ..
        } => {
            tx.cexecute(
                "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
                 instance_key, element_instance_key, element_id, message_name, correlation_key, \
                 correlation_time_ms, partition_id, business_id) \
                 VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6, ?7, ?8, (SELECT business_id FROM process_instances WHERE key = ?3)) \
                 ON CONFLICT(message_key, subscription_key) DO NOTHING",
                params![
                    *message_key as i64,
                    message_start_subscription_key(*process_definition_key, message_name) as i64,
                    *instance_key as i64,
                    element_id,
                    message_name,
                    correlation_key,
                    now_ms as i64,
                    // The partition that minted (and correlated into) the
                    // instance, 1-based like the instance-scoped rows.
                    (partition_of(*instance_key) + 1) as i64,
                ],
            )?;
            // The instance was just created from this definition (#2045).
            tx.cexecute(
                "INSERT INTO message_correlation_definitions (message_key, subscription_key, \
                 instance_key, process_definition_key) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(message_key, subscription_key) DO NOTHING",
                params![
                    *message_key as i64,
                    message_start_subscription_key(*process_definition_key, message_name) as i64,
                    *instance_key as i64,
                    process_definition_key.to_string(),
                ],
            )?;
        }

        // A cancelled subscription is no longer waiting and did not correlate: drop
        // the open row without recording a correlation.
        Event::MessageSubscriptionCanceled {
            subscription_key, ..
        } => {
            tx.cexecute(
                "DELETE FROM message_subscriptions WHERE subscription_key = ?1",
                params![*subscription_key as i64],
            )?;
        }

        Event::JobCreated {
            job_key,
            instance_key,
            element_instance_key,
            element_id,
            job_type,
            retries,
            created_at,
            ..
        } => {
            let (def_id, def_key) = instance_def(tx, *instance_key);
            // Camunda seeds both `creationTime` and the first `lastUpdateTime`
            // from the CREATED record timestamp. Prefer the engine-carried,
            // replay-stable `created_at`; fall back to the batch observation time
            // for older events that never recorded it (#1344). Seed BOTH columns
            // from the same value so a legacy (created_at == 0) job surfaces a
            // non-null `creationTime` (== `lastUpdateTime`) after recovery rather
            // than a null creation time against a populated last-update time.
            let creation_ms = if *created_at != 0 {
                *created_at
            } else {
                now_ms
            };
            let last_update = creation_ms;
            // The ON CONFLICT path fires only on re-delivery / overlapping-prefix
            // replay — a job's single genuine CREATED already landed — so it must
            // be a replay no-op and must never regress a row that has since
            // advanced (#1344 projection idempotency). `state` alone cannot carry
            // that identity: lock expiry, a retryable failure and incident
            // resolution all RETURN a job to `Created`, so a state-guarded upsert
            // would mistake the replayed CREATED for the genuine one and
            // overwrite state/retries/worker/deadline and re-stamp
            // `last_update_ms`. The replay discriminator is the event's
            // engine-carried `created_at` against the stored
            // `last_event_identity_ms` floor (the logical instant of the most
            // recent event that carried one): a replayed prefix re-stamps the
            // SAME identity, a genuine new event is always later. The gate is
            // STRICTLY newer (`>`), not `>=`: a replay's identity is always `<=`
            // the floor, and the floor is not always strictly above it — the
            // engine stamps `created_at` and `activated_at` from the same
            // per-command `self.now`, so a same-tick create+activate raises the
            // floor only to a value EQUAL to `created_at`. A non-strict gate
            // would then admit the replayed CREATED (equal passes) and re-stamp
            // `lastUpdateTime` off a later lock-expiry/failure update.
            // - `created_at_ms`: keep the stored value unless THIS event carries a
            //   real (nonzero) `created_at` that is STRICTLY NEWER than the floor
            //   (`?12 > last_event_identity_ms`). A legacy (`created_at == 0`)
            //   re-delivery must NOT re-stamp a fresh batch-time fallback (that
            //   would move `creationTime` every replay); a later real timestamp
            //   still repairs a stale fallback. The strict-newer gate also stops an
            //   OLDER-identity replayed CREATED from regressing a creationTime a
            //   newer-created repair already advanced (#1346): the repair raises
            //   the floor, so the replay's identity is at/below it and held.
            // - state/retries/worker/deadline: refreshed only when this CREATED
            //   is strictly newer than the floor (`?12 > last_event_identity_ms`)
            //   AND the row is still live-and-unactivated (`jobs.state = ?6`). The
            //   identity gate alone is not enough for a TERMINAL row: without the
            //   state guard a replayed CREATED would resurrect a Completed/Failed
            //   job back to `Created`. Requiring `jobs.state = ?6` (Created) keeps
            //   the refresh to the genuine creation / a repair on a still-created
            //   row; a replayed CREATED over an advanced (Activated) or terminal
            //   row leaves it untouched.
            // - `last_update_ms`: frozen at `end_ms` when set; otherwise moved
            //   only when this CREATED is strictly newer than the floor (a replay
            //   holds it), preserving `lastUpdateTime == creationTime` on the
            //   genuine creation without moving it on a re-delivery.
            // - `last_event_identity_ms`: raised to this event's `created_at`
            //   (never lowered); a legacy `0` leaves the floor where it is.
            tx.cexecute(
                &format!(
                    "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, job_type, \
                 state, retries, worker, deadline_ms, process_definition_id, process_definition_key, \
                 created_at_ms, last_update_ms, business_id, last_event_identity_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, NULL, ?8, ?9, ?10, ?11, \
                 (SELECT business_id FROM process_instances WHERE key = ?2), ?12) \
                 ON CONFLICT(key) DO UPDATE SET \
                 state = CASE WHEN jobs.state = ?6 AND ?12 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.state ELSE jobs.state END, \
                 retries = CASE WHEN jobs.state = ?6 AND ?12 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.retries ELSE jobs.retries END, \
                 worker = CASE WHEN jobs.state = ?6 AND ?12 > COALESCE(jobs.last_event_identity_ms, 0) THEN NULL ELSE jobs.worker END, \
                 deadline_ms = CASE WHEN jobs.state = ?6 AND ?12 > COALESCE(jobs.last_event_identity_ms, 0) THEN NULL ELSE jobs.deadline_ms END, \
                 created_at_ms = CASE WHEN ?12 <> 0 AND ?12 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.created_at_ms ELSE jobs.created_at_ms END, \
                 last_update_ms = CASE \
                     WHEN jobs.end_ms IS NOT NULL THEN jobs.end_ms \
                     WHEN {freeze_jobs} THEN jobs.last_update_ms \
                     WHEN ?12 <> 0 AND ?12 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.last_update_ms \
                     ELSE jobs.last_update_ms END, \
                 last_event_identity_ms = MAX(COALESCE(jobs.last_event_identity_ms, 0), ?12)",
                    freeze_jobs = endtimeless_terminal_job_predicate("jobs.state"),
                ),
                params![
                    *job_key as i64,
                    *instance_key as i64,
                    *element_instance_key as i64,
                    element_id,
                    job_type,
                    job_state_code(JobState::Created),
                    *retries,
                    def_id,
                    def_key,
                    creation_ms as i64,
                    last_update as i64,
                    *created_at as i64,
                ],
            )?;
        }

        Event::ExecutionListenerJobCreated {
            job_key,
            instance_key,
            element_instance_key,
            element_id,
            job_type,
            event_type,
            retries,
            created_at,
            ..
        } => {
            let (def_id, def_key) = instance_def(tx, *instance_key);
            let (kind_code, event_code) = job_kind_codes(&JobKind::ExecutionListener {
                event_type: *event_type,
                index: 0,
                scope: 0,
            });
            let last_update = if *created_at != 0 {
                *created_at
            } else {
                now_ms
            };
            let creation_ms = last_update;
            // See `JobCreated`: the ON CONFLICT path is a replay no-op that must
            // not move `created_at_ms`/`last_update_ms` for a legacy re-delivery
            // nor regress an advanced/terminal row (#1344). The replay
            // discriminator is the event's `created_at` against the stored
            // `last_event_identity_ms` floor (state alone cannot carry it — a
            // job is legitimately RETURNED to `Created` by lock expiry, a
            // retryable failure and incident resolution).
            tx.cexecute(
                &format!(
                    "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, job_type, \
                 state, retries, worker, deadline_ms, process_definition_id, process_definition_key, \
                 job_kind, listener_event_type, created_at_ms, last_update_ms, business_id, last_event_identity_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, NULL, ?8, ?9, ?10, ?11, ?12, ?13, \
                 (SELECT business_id FROM process_instances WHERE key = ?2), ?14) \
                 ON CONFLICT(key) DO UPDATE SET \
                 state = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.state ELSE jobs.state END, \
                 retries = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.retries ELSE jobs.retries END, \
                 worker = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN NULL ELSE jobs.worker END, \
                 deadline_ms = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN NULL ELSE jobs.deadline_ms END, \
                 created_at_ms = CASE WHEN ?14 <> 0 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.created_at_ms ELSE jobs.created_at_ms END, \
                 last_update_ms = CASE \
                     WHEN jobs.end_ms IS NOT NULL THEN jobs.end_ms \
                     WHEN {freeze_jobs} THEN jobs.last_update_ms \
                     WHEN ?14 <> 0 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.last_update_ms \
                     ELSE jobs.last_update_ms END, \
                 last_event_identity_ms = MAX(COALESCE(jobs.last_event_identity_ms, 0), ?14)",
                    freeze_jobs = endtimeless_terminal_job_predicate("jobs.state"),
                ),
                params![
                    *job_key as i64,
                    *instance_key as i64,
                    *element_instance_key as i64,
                    element_id,
                    job_type,
                    job_state_code(JobState::Created),
                    *retries,
                    def_id,
                    def_key,
                    kind_code,
                    event_code,
                    creation_ms as i64,
                    last_update as i64,
                    *created_at as i64,
                ],
            )?;
        }

        Event::TaskListenerJobCreated {
            job_key,
            instance_key,
            element_instance_key,
            element_id,
            job_type,
            event_type,
            retries,
            created_at,
            ..
        } => {
            let (def_id, def_key) = instance_def(tx, *instance_key);
            let (kind_code, event_code) = job_kind_codes(&JobKind::TaskListener {
                event_type: *event_type,
                index: 0,
                user_task_key: 0,
            });
            let last_update = if *created_at != 0 {
                *created_at
            } else {
                now_ms
            };
            let creation_ms = last_update;
            // See `JobCreated`: the ON CONFLICT path is a replay no-op that must
            // not move `created_at_ms`/`last_update_ms` for a legacy re-delivery
            // nor regress an advanced/terminal row (#1344). The replay
            // discriminator is the event's `created_at` against the stored
            // `last_event_identity_ms` floor (state alone cannot carry it — a
            // job is legitimately RETURNED to `Created` by lock expiry, a
            // retryable failure and incident resolution).
            tx.cexecute(
                &format!(
                    "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, job_type, \
                 state, retries, worker, deadline_ms, process_definition_id, process_definition_key, \
                 job_kind, listener_event_type, created_at_ms, last_update_ms, business_id, last_event_identity_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, NULL, ?8, ?9, ?10, ?11, ?12, ?13, \
                 (SELECT business_id FROM process_instances WHERE key = ?2), ?14) \
                 ON CONFLICT(key) DO UPDATE SET \
                 state = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.state ELSE jobs.state END, \
                 retries = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.retries ELSE jobs.retries END, \
                 worker = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN NULL ELSE jobs.worker END, \
                 deadline_ms = CASE WHEN jobs.state = ?6 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN NULL ELSE jobs.deadline_ms END, \
                 created_at_ms = CASE WHEN ?14 <> 0 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.created_at_ms ELSE jobs.created_at_ms END, \
                 last_update_ms = CASE \
                     WHEN jobs.end_ms IS NOT NULL THEN jobs.end_ms \
                     WHEN {freeze_jobs} THEN jobs.last_update_ms \
                     WHEN ?14 <> 0 AND ?14 > COALESCE(jobs.last_event_identity_ms, 0) THEN excluded.last_update_ms \
                     ELSE jobs.last_update_ms END, \
                 last_event_identity_ms = MAX(COALESCE(jobs.last_event_identity_ms, 0), ?14)",
                    freeze_jobs = endtimeless_terminal_job_predicate("jobs.state"),
                ),
                params![
                    *job_key as i64,
                    *instance_key as i64,
                    *element_instance_key as i64,
                    element_id,
                    job_type,
                    job_state_code(JobState::Created),
                    *retries,
                    def_id,
                    def_key,
                    kind_code,
                    event_code,
                    creation_ms as i64,
                    last_update as i64,
                    *created_at as i64,
                ],
            )?;
        }

        Event::JobActivated {
            job_key,
            worker,
            deadline,
            fetch_variables,
            lease_token,
            activated_at,
            ..
        } => {
            // Raise the replay-identity floor (#1344): `activated_at` is the
            // engine-carried logical instant of this activation, so it orders at
            // or after the job's `created_at` (both derive from the engine's
            // per-command `self.now`, so a same-tick create+activate makes them
            // EQUAL — the floor then equals `created_at`, which is exactly why
            // the creation-upsert gate is strict `>`, not `>=`). Recording it
            // lets a later replayed `JobCreated` (same identity as the stored
            // floor's origin) be told from the genuine creation even after the
            // job returned to `Created` — the replayed CREATED's identity is then
            // AT OR BELOW the floor and its upsert becomes a no-op. `MAX` never
            // lowers the floor; a legacy `None` (`activated_at` predates the
            // field) leaves it where it is.
            //
            // Replay gating (#1347): `project` has already held this event if
            // the row reflects its durable journal position or a later one, so
            // reaching here means the activation is genuinely new — including a
            // re-activation in the same millisecond as the failure/lock expiry
            // that returned the job to `Created`, which the former
            // millisecond-identity gate could not tell from a replay.
            //
            // ABSENT-ROW TOLERANCE (#1346 review): a task-listener job created
            // before `TaskListenerJobCreated` was projected has NO row; its
            // surviving `JobActivated` tail replays against an absent row. Every
            // write below is `WHERE key = ?1`, so that stays a clean no-op rather
            // than an error that would roll back the whole export batch.
            let apply_transition = tx
                .query_row(
                    "SELECT 1 FROM jobs WHERE key = ?1",
                    params![*job_key as i64],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            tx.cexecute(
                "UPDATE jobs SET last_event_identity_ms = \
                 MAX(COALESCE(last_event_identity_ms, 0), ?2) WHERE key = ?1",
                params![*job_key as i64, activated_at.unwrap_or(0) as i64],
            )?;
            if apply_transition {
                if fetch_variables.is_empty() {
                    tx.cexecute(
                        "UPDATE jobs SET state = ?2, worker = ?3, deadline_ms = ?4, lease_token = ?5 WHERE key = ?1",
                        params![
                            *job_key as i64,
                            job_state_code(JobState::Activated),
                            worker_attribution(Some(worker.as_str())),
                            *deadline as i64,
                            lease_token,
                        ],
                    )?;
                } else {
                    let read_set =
                        serde_json::to_string(fetch_variables).unwrap_or_else(|_| "[]".into());
                    tx.cexecute(
                        "UPDATE jobs SET state = ?2, worker = ?3, deadline_ms = ?4, read_set = ?5, lease_token = ?6 \
                         WHERE key = ?1",
                        params![
                            *job_key as i64,
                            job_state_code(JobState::Activated),
                            worker_attribution(Some(worker.as_str())),
                            *deadline as i64,
                            read_set,
                            lease_token,
                        ],
                    )?;
                }
            }
        }

        Event::JobLockExpired { job_key, .. } => {
            // Camunda projects the TIMED_OUT record timestamp onto `lastUpdateTime`
            // (not `endTime`). Stamped only on the genuine Activated→Created
            // transition, so a re-delivery is a no-op (#1344). The `end_ms`-guard
            // is redundant with the `state = Activated` guard (a terminal job is
            // never Activated) but is kept for class-uniformity with the other
            // subsequent-event projections; the `state IN (2, 3)` arm is likewise
            // class-uniform (a Failed/Errored job is never Activated either).
            tx.cexecute(
                &format!(
                    "UPDATE jobs SET state = ?2, worker = NULL, deadline_ms = NULL, \
                 last_update_ms = CASE \
                     WHEN end_ms IS NOT NULL THEN end_ms \
                     WHEN {freeze} THEN last_update_ms \
                     ELSE ?4 END \
                 WHERE key = ?1 AND state = ?3",
                    freeze = endtimeless_terminal_job_predicate("state"),
                ),
                params![
                    *job_key as i64,
                    job_state_code(JobState::Created),
                    job_state_code(JobState::Activated),
                    now_ms as i64,
                ],
            )?;
        }

        Event::JobFailed {
            job_key,
            retries,
            worker,
            error_message,
            ..
        } => {
            // Zeebe parity (#1327): every fail records the worker's message and
            // whether retries remain. `COALESCE` keeps the last known message for
            // events serialized before the field existed. `lastUpdateTime` is
            // frozen once the job is terminal (#1344): a re-delivered / replayed
            // FAILED for a job that has already ended must NOT push
            // `lastUpdateTime` past `endTime` (the `lastUpdateTime == endTime`
            // invariant + the "re-delivery doesn't move the times" contract).
            // Frozen at `endTime` when it is set (Completed/Canceled), and held
            // at its current value once the job is in a terminal state that has
            // NO `endTime` (Failed/Errored) — a re-delivered FAILED must not move
            // `lastUpdateTime` off the first terminal transition.
            //
            // Retryable path (#1346): a retryable FAILED (retries > 0) is a
            // genuine Activated→Created transition — the direct sibling of
            // `JobLockExpired`. Stamp `lastUpdateTime` only on that genuine
            // transition (`state = Activated`), so a whole-prefix replay that the
            // `JobActivated` gate holds in `Created` leaves the stamp a no-op
            // rather than re-stamping `lastUpdateTime` off the genuine failure
            // instant. This is NOT a last-writer-wins admin op like
            // `JobRetriesUpdated`: a re-delivered FAILED carries no newer
            // information. The terminal path (retries == 0) is unaffected — its
            // `end_ms`/terminal freeze arms already hold the re-delivery.
            let retryable = *retries > 0;
            tx.cexecute(
                &format!(
                    "UPDATE jobs SET error_message = COALESCE(?2, error_message), \
                 has_failed_with_retries_left = ?3, \
                 last_update_ms = CASE \
                     WHEN end_ms IS NOT NULL THEN end_ms \
                     WHEN {freeze} THEN last_update_ms \
                     WHEN ?5 AND state <> ?6 THEN last_update_ms \
                     ELSE ?4 END \
                 WHERE key = ?1",
                    freeze = endtimeless_terminal_job_predicate("state"),
                ),
                params![
                    *job_key as i64,
                    error_message,
                    i64::from(*retries > 0),
                    now_ms as i64,
                    i64::from(retryable),
                    job_state_code(JobState::Activated),
                ],
            )?;
            if retryable {
                // Back to the activatable pool — drop the last activating worker.
                tx.cexecute(
                    "UPDATE jobs SET state = ?2, retries = ?3, worker = NULL, deadline_ms = NULL \
                     WHERE key = ?1",
                    params![*job_key as i64, job_state_code(JobState::Created), retries],
                )?;
            } else {
                // Terminal, incident-bearing park: set `worker` from the event so
                // the incident (joined by `jobKey`) can attribute the failure even
                // on the leader-local path, where `JobActivated` is never exported
                // and the row's `worker` was therefore still NULL (Zeebe parity).
                // `COALESCE(?4, worker)` keeps any existing *real*
                // attribution for events serialized before the field existed
                // (`worker == NULL`), while `NULLIF(worker, '')` drops a legacy
                // empty-string attribution — a pre-#1191 read-model DB, migrated
                // non-destructively, can still hold `worker = ''` written by the
                // old `JobActivated` projection, and a bare `COALESCE(NULL, '')`
                // would pin the terminal row to that bogus empty worker (#1191).
                tx.cexecute(
                    "UPDATE jobs SET state = ?2, retries = ?3, worker = COALESCE(?4, NULLIF(worker, '')), \
                     deadline_ms = NULL WHERE key = ?1",
                    params![
                        *job_key as i64,
                        job_state_code(JobState::Failed),
                        retries,
                        worker_attribution(worker.as_deref())
                    ],
                )?;
            }
        }

        Event::JobErrorThrown {
            job_key,
            worker,
            error_code,
            error_message,
            ..
        } => {
            // Zeebe parity (#1327): the thrown code and message land on the job;
            // the exporter keys `jobFailedWithRetriesLeft` off the record's
            // (unchanged) retries for ERROR_THROWN as well as FAILED.
            // `lastUpdateTime` freeze (#1344): ERROR_THROWN transitions the job to
            // terminal `Errored` but deliberately leaves `end_ms` NULL (Camunda
            // stamps no `endTime` for an errored job), so the `end_ms`-guard alone
            // never engages here and a re-delivered/replayed ERROR_THROWN would
            // stamp a fresh `now_ms` every time. Freeze at `endTime` when set
            // (Completed/Canceled), and hold the current value once the job is in
            // a terminal `endTime`-less state (Failed/Errored) — the first
            // transition still stamps `now_ms`, a re-delivery is then a no-op.
            tx.cexecute(
                &format!(
                    "UPDATE jobs SET error_code = ?2, error_message = COALESCE(?3, error_message), \
                 has_failed_with_retries_left = (retries > 0), \
                 last_update_ms = CASE \
                     WHEN end_ms IS NOT NULL THEN end_ms \
                     WHEN {freeze} THEN last_update_ms \
                     ELSE ?4 END \
                 WHERE key = ?1",
                    freeze = endtimeless_terminal_job_predicate("state"),
                ),
                params![*job_key as i64, error_code, error_message, now_ms as i64],
            )?;
            // Terminal, incident-bearing transition: set `worker` from the event
            // for attribution (see `JobFailed`); `COALESCE` keeps any existing
            // value for pre-field events, and `NULLIF(worker, '')` drops a legacy
            // empty-string attribution from a pre-#1191 migrated DB.
            tx.cexecute(
                "UPDATE jobs SET state = ?2, worker = COALESCE(?3, NULLIF(worker, '')), deadline_ms = NULL \
                 WHERE key = ?1",
                params![
                    *job_key as i64,
                    job_state_code(JobState::Errored),
                    worker_attribution(worker.as_deref())
                ],
            )?;
        }

        Event::JobCompleted {
            job_key,
            worker,
            completed_at,
            deadline,
            ..
        } => {
            // Set `worker` from the event so a *successful* completion is
            // attributable to the activating worker on the read-model
            // leader-local path too, where `JobActivated` is never exported and
            // the row's `worker` was therefore still NULL (symmetric with the
            // `JobFailed` / `JobErrorThrown` terminal rows). `COALESCE(?3, worker)`
            // keeps any existing value for events serialized before the field
            // existed (`worker == NULL`), and `NULLIF(worker, '')` drops a legacy
            // empty-string attribution from a pre-#1191 migrated DB. This is what
            // makes a husked agent round (a COMPLETED job that minted no
            // AgentInstance) attributable via the
            // `AgentInstance.jobKey → completed Job.worker` join.
            //
            // Timing (#1344, #1440): stamp `lastUpdateTime` and `endTime` from the
            // event's command instant (`completed_at`), falling back to the batch
            // observation time only for a pre-field record (`0`) — the SAME
            // instant a snapshot reseed seeds (`Job::terminal_end`), so live and
            // reseeded rows agree. Only on the first active→terminal transition
            // (`end_ms IS NULL`), so a re-delivery is a no-op — mirroring
            // `ElementCompleted`. The deadline is NOT cleared: Camunda keeps the
            // last deadline on a completed job; the event carries it (#1440) so a
            // leader-local activation that was never exported still projects it,
            // and a pre-field record (`None`) keeps the row's value.
            //
            // Replay safety (#1347): a replayed recovered-then-completed prefix
            // (`[JobFailed, JobRetriesUpdated, IncidentResolved, JobActivated,
            // JobCompleted]`) is held event-by-event by the durable position
            // gate in `project`, so it can no longer clear the retained deadline.
            //
            // Deadline authority (#1440): a MODERN record (`completed_at != 0`)
            // carries the deadline the engine resolved at completion — `None`
            // INCLUDED. A soft activation followed by an unexported lock change
            // (`JobTimeoutUpdated`) and an unjournaled soft expiry completes
            // with `deadline == None`; keeping the row's stale projected
            // deadline here would diverge from a snapshot reseed, which seeds
            // `None` from `Job::terminal_end`. So a modern record OVERWRITES
            // (`?6`); only a pre-field record (`completed_at == 0`, `?5 == 0`)
            // falls back to keeping the row's value.
            //
            // Backward-clock policy (#1494, shared with the snapshot reseed via
            // `bounded_creation`): the engine stamps `JobCreated.created_at` and
            // the terminal instant from the same wall clock without enforcing
            // monotonicity, so a backward clock adjustment (or a legacy
            // batch-time creation fallback) can leave creation AFTER the
            // terminal instant. BOTH paths bound creation by the terminal
            // instant at the first terminal transition, so `creationTime <=
            // endTime` always holds and live and reseeded rows agree.
            //
            // The retries-left flag clears unconditionally (#1551 review): a
            // completed job is no longer retry-eligible, so `hasRetriesLeft`
            // must stop matching it even when the completion is a re-delivery.
            tx.cexecute(
                "UPDATE jobs SET state = ?2, worker = COALESCE(?3, NULLIF(worker, '')), \
                 created_at_ms = CASE WHEN end_ms IS NULL THEN MIN(created_at_ms, ?4) ELSE created_at_ms END, \
                 has_failed_with_retries_left = 0, \
                 deadline_ms = CASE WHEN end_ms IS NULL THEN CASE WHEN ?5 THEN COALESCE(?6, deadline_ms) ELSE ?6 END ELSE deadline_ms END, \
                 last_update_ms = CASE WHEN end_ms IS NULL THEN ?4 ELSE last_update_ms END, \
                 end_ms = CASE WHEN end_ms IS NULL THEN ?4 ELSE end_ms END \
                 WHERE key = ?1",
                params![
                    *job_key as i64,
                    job_state_code(JobState::Completed),
                    worker_attribution(worker.as_deref()),
                    terminal_instant(*completed_at, now_ms) as i64,
                    *completed_at == 0,
                    deadline.map(|d| d as i64),
                ],
            )?;
        }

        Event::JobCanceled {
            job_key,
            canceled_at,
            deadline,
            ..
        } => {
            // Camunda stamps `endTime` on CANCELED too (but keeps the deadline).
            // Instant and deadline come from the event exactly as for
            // `JobCompleted` (#1440) — including the modern-record deadline
            // authority and the shared backward-clock creation bound (#1494,
            // see there). Guard on the first terminal transition so a re-delivery
            // is a no-op; a job that was already FAILED/ERRORED (no `end_ms`)
            // still gets its cancellation `endTime` here (#1344). The
            // retries-left flag clears too (#1551 review): a canceled job is no
            // longer retry-eligible, so `hasRetriesLeft` must stop matching it.
            tx.cexecute(
                "UPDATE jobs SET state = ?2, worker = NULL, \
                 created_at_ms = CASE WHEN end_ms IS NULL THEN MIN(created_at_ms, ?3) ELSE created_at_ms END, \
                 has_failed_with_retries_left = 0, \
                 deadline_ms = CASE WHEN end_ms IS NULL THEN CASE WHEN ?4 THEN COALESCE(?5, deadline_ms) ELSE ?5 END ELSE deadline_ms END, \
                 last_update_ms = CASE WHEN end_ms IS NULL THEN ?3 ELSE last_update_ms END, \
                 end_ms = CASE WHEN end_ms IS NULL THEN ?3 ELSE end_ms END \
                 WHERE key = ?1",
                params![
                    *job_key as i64,
                    job_state_code(JobState::Canceled),
                    terminal_instant(*canceled_at, now_ms) as i64,
                    *canceled_at == 0,
                    deadline.map(|d| d as i64),
                ],
            )?;
        }

        Event::JobRetriesUpdated {
            job_key, retries, ..
        } => {
            // RETRIES_UPDATED is a projected job event: refresh `lastUpdateTime`
            // (#1344). It never ends the job, so `end_ms` is untouched.
            //
            // Unlike `JobTimeoutUpdated` (which the engine gates to an Activated
            // job), the engine *permits* a retries update on a parked
            // `Failed`/`Errored` job — `update_job_properties` only rejects
            // Completed/Canceled, and incident resolution explicitly requires
            // topping up retries on the parked job first. So a RETRIES_UPDATED
            // observed in a terminal `endTime`-less state is NOT necessarily a
            // re-delivery: it can be a genuine, newer update. Camunda parity
            // (#1344: `lastUpdateTime` = the record timestamp of *every*
            // projected job event) therefore requires stamping `now_ms` here even
            // for a Failed/Errored job — the `state IN (2, 3)` freeze arm used by
            // the genuinely-terminal-event projections must NOT apply. A
            // re-delivered RETRIES_UPDATED re-stamps `now_ms` too, matching
            // Camunda's last-writer-wins exporter (which applies every record);
            // in practice batch times are monotonic, so this never moves
            // `lastUpdateTime` backwards.
            //
            // The `end_ms`-guard is kept: a Completed/Canceled job can never
            // legitimately receive a retries update (the engine rejects it), so
            // one observed there is always a replay, and `lastUpdateTime` stays
            // frozen at `endTime`.
            //
            // Retries-left flag (#1551 review): the column feeds the
            // process-instance `hasRetriesLeft` filter, so it must track the
            // update — a failure whose retries are drained to zero stops
            // matching, a parked zero-retry failure topped up (the
            // incident-resolution flow) starts matching. Derive it from the
            // failure-bearing states (Failed/Errored) plus the NEW retries: a
            // job that returned to the activatable pool keeps the flag its
            // retryable failure set (it can only lose retries here), and the
            // `end_ms IS NULL` guard keeps a replayed update from re-arming a
            // Completed/Canceled row.
            tx.cexecute(
                "UPDATE jobs SET retries = ?2, \
                 has_failed_with_retries_left = CASE WHEN end_ms IS NULL THEN \
                     ((?2 > 0) AND (has_failed_with_retries_left OR state IN (?4, ?5))) \
                     ELSE has_failed_with_retries_left END, \
                 last_update_ms = CASE WHEN end_ms IS NOT NULL THEN end_ms ELSE ?3 END \
                 WHERE key = ?1",
                params![
                    *job_key as i64,
                    retries,
                    now_ms as i64,
                    job_state_code(JobState::Failed),
                    job_state_code(JobState::Errored),
                ],
            )?;
        }

        Event::JobTimeoutUpdated {
            job_key, deadline, ..
        } => {
            // TIMEOUT_UPDATED is a projected job event: refresh `lastUpdateTime`
            // alongside the extended deadline (#1344). The `end_ms`-guard freezes
            // `lastUpdateTime` at `endTime` for an already-terminal job, and the
            // `state IN (2, 3)` arm holds it for a terminal job with NO `endTime`
            // (Failed/Errored), so a re-delivery/replay cannot push it past the
            // terminal transition.
            tx.cexecute(
                &format!(
                    "UPDATE jobs SET deadline_ms = ?2, \
                 last_update_ms = CASE \
                     WHEN end_ms IS NOT NULL THEN end_ms \
                     WHEN {freeze} THEN last_update_ms \
                     ELSE ?3 END \
                 WHERE key = ?1",
                    freeze = endtimeless_terminal_job_predicate("state"),
                ),
                params![*job_key as i64, *deadline as i64, now_ms as i64],
            )?;
        }

        Event::UserTaskCreated {
            user_task_key,
            instance_key,
            element_instance_key,
            element_id,
            created_at,
            assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
            form_key,
            external_form_reference,
        } => {
            let (def_id, def_key) = instance_def(tx, *instance_key);
            let version = instance_version(tx, *instance_key);
            let groups = serde_json::to_string(candidate_groups).unwrap_or_else(|_| "[]".into());
            let users = serde_json::to_string(candidate_users).unwrap_or_else(|_| "[]".into());
            tx.cexecute(
                "INSERT INTO user_tasks (key, instance_key, element_instance_key, element_id, \
                 state, assignee, candidate_groups, candidate_users, due_date, follow_up_date, \
                 priority, created_at_ms, process_definition_id, process_definition_key, \
                 process_definition_version, form_key, external_form_reference, business_id) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, \
                 (SELECT business_id FROM process_instances WHERE key = ?2)) \
                 ON CONFLICT(key) DO UPDATE SET state = excluded.state",
                params![
                    *user_task_key as i64,
                    *instance_key as i64,
                    *element_instance_key as i64,
                    element_id,
                    user_task_state_code(UserTaskState::Created),
                    assignee,
                    groups,
                    users,
                    due_date,
                    follow_up_date,
                    *priority,
                    *created_at as i64,
                    def_id,
                    def_key,
                    version,
                    form_key.map(|k| k as i64),
                    external_form_reference.as_ref(),
                ],
            )?;
        }

        Event::UserTaskAssigned {
            user_task_key,
            assignee,
            ..
        } => {
            tx.cexecute(
                "UPDATE user_tasks SET assignee = ?2 WHERE key = ?1",
                params![*user_task_key as i64, assignee],
            )?;
        }

        Event::UserTaskUpdated {
            user_task_key,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
            ..
        } => {
            if let Some(groups) = candidate_groups {
                let json = serde_json::to_string(groups).unwrap_or_else(|_| "[]".into());
                tx.cexecute(
                    "UPDATE user_tasks SET candidate_groups = ?2 WHERE key = ?1",
                    params![*user_task_key as i64, json],
                )?;
            }
            if let Some(users) = candidate_users {
                let json = serde_json::to_string(users).unwrap_or_else(|_| "[]".into());
                tx.cexecute(
                    "UPDATE user_tasks SET candidate_users = ?2 WHERE key = ?1",
                    params![*user_task_key as i64, json],
                )?;
            }
            if let Some(due) = due_date {
                tx.cexecute(
                    "UPDATE user_tasks SET due_date = ?2 WHERE key = ?1",
                    params![*user_task_key as i64, due],
                )?;
            }
            if let Some(follow_up) = follow_up_date {
                tx.cexecute(
                    "UPDATE user_tasks SET follow_up_date = ?2 WHERE key = ?1",
                    params![*user_task_key as i64, follow_up],
                )?;
            }
            if let Some(p) = priority {
                tx.cexecute(
                    "UPDATE user_tasks SET priority = ?2 WHERE key = ?1",
                    params![*user_task_key as i64, p],
                )?;
            }
        }

        Event::UserTaskCompleted { user_task_key, .. } => {
            tx.cexecute(
                "UPDATE user_tasks SET state = ?2 WHERE key = ?1",
                params![
                    *user_task_key as i64,
                    user_task_state_code(UserTaskState::Completed)
                ],
            )?;
        }

        Event::UserTaskCanceled { user_task_key, .. } => {
            tx.cexecute(
                "UPDATE user_tasks SET state = ?2 WHERE key = ?1",
                params![
                    *user_task_key as i64,
                    user_task_state_code(UserTaskState::Canceled)
                ],
            )?;
        }

        Event::IncidentRaised {
            incident_key,
            instance_key,
            element_instance_key,
            element_id,
            kind,
            reason,
            job_key,
            created_at,
            redrive: _,
        } => {
            let (def_id, def_key) = instance_def(tx, *instance_key);
            tx.cexecute(
                "INSERT INTO incidents (key, instance_key, element_instance_key, element_id, kind, \
                 state, reason, job_key, created_at_ms, process_definition_id, process_definition_key) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
                 ON CONFLICT(key) DO UPDATE SET state = excluded.state",
                params![
                    *incident_key as i64,
                    *instance_key as i64,
                    *element_instance_key as i64,
                    element_id,
                    incident_kind_code(*kind),
                    incident_state_code(IncidentState::Active),
                    reason,
                    job_key.map(|k| k as i64),
                    *created_at as i64,
                    def_id,
                    def_key,
                ],
            )?;
            tx.cexecute(
                "UPDATE process_instances SET has_incident = 1 WHERE key = ?1",
                params![*instance_key as i64],
            )?;
            // Surface the incident on its element instance too.
            tx.cexecute(
                "UPDATE element_instances SET has_incident = 1, incident_key = ?2 \
                 WHERE element_instance_key = ?1",
                params![*element_instance_key as i64, *incident_key as i64],
            )?;
        }

        Event::IncidentResolved {
            incident_key,
            instance_key,
            job_key,
            resolved_at: _,
            operation_reference: _,
        } => {
            tx.cexecute(
                "UPDATE incidents SET state = ?2 WHERE key = ?1",
                params![
                    *incident_key as i64,
                    incident_state_code(IncidentState::Resolved)
                ],
            )?;
            // `hasIncident` reflects only still-active incidents.
            let active: i64 = tx.cquery_row(
                "SELECT COUNT(*) FROM incidents WHERE instance_key = ?1 AND state = ?2",
                params![
                    *instance_key as i64,
                    incident_state_code(IncidentState::Active)
                ],
                |r| r.get(0),
            )?;
            tx.cexecute(
                "UPDATE process_instances SET has_incident = ?2 WHERE key = ?1",
                params![*instance_key as i64, i64::from(active > 0)],
            )?;
            // Clear the incident flag on the element instance it was raised on
            // (only when this incident is the one currently referenced there).
            tx.cexecute(
                "UPDATE element_instances SET has_incident = 0, incident_key = NULL \
                 WHERE incident_key = ?1",
                params![*incident_key as i64],
            )?;
            // A recoverable job-incident returns its parked job to the pool.
            // Gated on the durable position (#1347) like every job lifecycle
            // event, so a replayed resolution never rewinds a job that has since
            // been re-activated or completed.
            if let Some(job_key) = job_key
                && !job_event_is_stale(tx, *job_key, position)?
            {
                // Only a FAILED job is parked on the incident; mirror the
                // engine reducer and never resurrect a job that was canceled
                // (e.g. by an interrupting boundary, #1508) or otherwise ended.
                let changed = tx.cexecute(
                    "UPDATE jobs SET state = ?2, worker = NULL, deadline_ms = NULL \
                     WHERE key = ?1 AND state = ?3",
                    params![
                        *job_key as i64,
                        job_state_code(JobState::Created),
                        job_state_code(JobState::Failed)
                    ],
                )?;
                if changed > 0 {
                    stamp_job_position(tx, *job_key, position)?;
                }
            }
        }

        Event::VariablesUpdated {
            instance_key,
            variables,
        } => {
            upsert_variables(tx, *instance_key, *instance_key, variables)?;
        }

        // A write to a nested variable scope (sub-process, multi-instance body or
        // child): materialize it under its own `scope_key` so `searchVariables`
        // reports the Zeebe-correct `scopeKey`. The scope's local variables are
        // retained after the scope tears down (the read model keeps history, like
        // an instance's variables after it completes).
        Event::ScopedVariablesUpdated {
            instance_key,
            scope_key,
            variables,
        } => {
            upsert_variables(tx, *instance_key, *scope_key, variables)?;
        }

        // A multi-instance child's locals (`inputElement`, `loopCounter`, the
        // seeded `outputElement` root and its input-mapped values) are carried
        // only on its activation event — never a discrete
        // `ScopedVariablesUpdated` — so materialize them under the child's own
        // scope key here (#1724), exactly as the engine reducer seeds the
        // child scope (and as a snapshot reseed projects `scope_variables`).
        Event::MultiInstanceChildActivated {
            instance_key,
            child_key,
            local_variables,
            ..
        } => {
            upsert_variables(tx, *instance_key, *child_key, local_variables)?;
        }

        Event::DecisionRequirementsDeployed {
            decision_requirements_key,
            version,
            drg,
            ..
        } => {
            // Latest version per DRG id (a redeploy replaces; a LATE older
            // version — a partition-log install landing after a newer one,
            // #2284 — never regresses the row), mirroring the
            // engine's `state.decision_requirements`. The resource name is not
            // retained by the engine, so it is synthesized from the DRG id (as the
            // process read model does for BPMN); the raw XML is carried on the DRG.
            if is_resource_tombstoned(tx, *decision_requirements_key)? {
                return Ok(delta);
            }
            let resource_name = format!("{}.dmn", drg.id);
            upsert_decision_requirements(
                tx,
                *decision_requirements_key,
                &drg.id,
                &drg.name,
                *version,
                &resource_name,
                &drg.xml,
            )?;
        }

        Event::DecisionDeployed {
            decision_requirements_key,
            decision_key,
            decision_id,
            decision_name,
            version,
            ..
        } => {
            // A decision belongs to its DRG: a deleted DRG takes it along.
            if is_resource_tombstoned(tx, *decision_requirements_key)?
                || is_resource_tombstoned(tx, *decision_key)?
            {
                return Ok(delta);
            }
            upsert_decision_definition(
                tx,
                *decision_key,
                decision_id,
                decision_name,
                *version,
                *decision_requirements_key,
            )?;
        }

        Event::FormDeployed {
            form_key,
            version,
            form_id,
            resource_name,
            schema,
            ..
        } => {
            if is_resource_tombstoned(tx, *form_key)? {
                return Ok(delta);
            }
            // One row per deployed form version, keyed by its unique form_key so
            // GetFormByKey resolves every version. The upsert is idempotent on a
            // journal replay (the same event re-projects identical data).
            tx.cexecute(
                "INSERT INTO forms (form_key, form_id, version, schema, resource_name, tenant_id) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                 ON CONFLICT(form_key) DO UPDATE SET form_id = excluded.form_id, \
                 version = excluded.version, schema = excluded.schema, \
                 resource_name = excluded.resource_name, tenant_id = excluded.tenant_id",
                params![
                    *form_key as i64,
                    form_id,
                    version,
                    schema,
                    resource_name,
                    "<default>",
                ],
            )?;
        }

        Event::GenericResourceDeployed {
            deployment_key,
            resource_key,
            version,
            resource_id,
            resource_name,
            content,
            ..
        } => {
            if is_resource_tombstoned(tx, *resource_key)? {
                return Ok(delta);
            }
            // One row per deployed generic-resource version, keyed by its unique
            // resource_key so GetResourceByKey resolves every version. The upsert
            // is idempotent on a journal replay.
            tx.cexecute(
                "INSERT INTO resources (resource_key, resource_id, resource_name, version, \
                 version_tag, content, tenant_id, deployment_key) \
                 VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?7) \
                 ON CONFLICT(resource_key) DO UPDATE SET resource_id = excluded.resource_id, \
                 resource_name = excluded.resource_name, version = excluded.version, \
                 version_tag = excluded.version_tag, content = excluded.content, \
                 tenant_id = excluded.tenant_id, deployment_key = excluded.deployment_key",
                params![
                    *resource_key as i64,
                    resource_id,
                    resource_name,
                    version,
                    content,
                    "<default>",
                    *deployment_key as i64,
                ],
            )?;
        }

        Event::DecisionEvaluated {
            instance_key,
            element_instance_key,
            decision_key: root_decision_key,
            evaluated_decisions,
            evaluated_at,
            failure,
            decision_requirements_key,
            decision_requirements_id,
            ..
        } => {
            // The evaluation's own key (#1292): minted per evaluation, so repeat
            // and standalone evaluations never collide. Legacy records derive it
            // canonically (see `Event::decision_evaluation_key`).
            let evaluation_key = event
                .decision_evaluation_key()
                .unwrap_or_else(|| panic!("DecisionEvaluated always identifies its evaluation"));
            let last = evaluated_decisions.len();
            // The owning process definition key (join within this shard; the
            // businessRuleTask instance is projected here). Empty when absent.
            let process_definition_key: String = tx
                .cquery_row(
                    "SELECT process_definition_key FROM process_instances WHERE key = ?1",
                    params![*instance_key as i64],
                    |r| r.get(0),
                )
                .optional()
                .ok()
                .flatten()
                .unwrap_or_default();
            // One decision-instance row per evaluated decision (required
            // decisions first, root decision last), indexed 1-based within the
            // evaluation, mirroring Zeebe's decision-instance records. A failed
            // evaluation's trail ends with the decision that failed: that row is
            // FAILED and carries the failure; the others stay EVALUATED (Zeebe
            // exporter parity).
            for (i, ed) in evaluated_decisions.iter().enumerate() {
                let idx = i + 1;
                let eval_instance_key = nanobpmn_engine_core::dmn::decision_evaluation_instance_key(
                    evaluation_key,
                    idx,
                );
                let idx = idx as i64;
                // The engine stamps the exact definition evaluated (within the
                // evaluated DRG version) and the DRG itself; records from before
                // #1292 (`0` / empty) fall back to the latest deployment by id —
                // all such a record can say.
                let (decision_key, version, drg_id, drg_key): (i64, i32, String, i64) = if ed
                    .decision_key
                    != 0
                    && *decision_requirements_key != 0
                {
                    (
                        ed.decision_key as i64,
                        ed.decision_version,
                        decision_requirements_id.clone(),
                        *decision_requirements_key as i64,
                    )
                } else {
                    tx.cquery_row(
                            "SELECT decision_key, version, decision_requirements_id, \
                             decision_requirements_key FROM decision_definitions WHERE decision_id = ?1",
                            params![ed.decision_id],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                        )
                        .optional()
                        .ok()
                        .flatten()
                        .unwrap_or((*root_decision_key as i64, 1, String::new(), 0))
                };
                let failed = failure.as_ref().filter(|_| i + 1 == last);
                let result_json = serde_json::to_string(&crate::value_to_json(&ed.decision_output))
                    .unwrap_or_else(|_| "null".to_string());
                let inputs_json = serde_json::to_string(
                    &ed.evaluated_inputs
                        .iter()
                        .map(|inp| {
                            serde_json::json!({
                                "inputId": inp.input_id,
                                "inputName": inp.input_name,
                                "inputValue": serde_json::to_string(&crate::value_to_json(&inp.input_value))
                                    .unwrap_or_else(|_| "null".to_string()),
                            })
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap_or_else(|_| "[]".to_string());
                let rules_json = serde_json::to_string(
                    &ed.matched_rules
                        .iter()
                        .map(|rule| {
                            serde_json::json!({
                                "ruleId": rule.rule_id,
                                "ruleIndex": rule.rule_index,
                                "evaluatedOutputs": rule
                                    .evaluated_outputs
                                    .iter()
                                    .map(|out| {
                                        serde_json::json!({
                                            "outputId": out.output_id,
                                            "outputName": out.output_name,
                                            "outputValue": serde_json::to_string(&crate::value_to_json(&out.output_value))
                                                .unwrap_or_else(|_| "null".to_string()),
                                        })
                                    })
                                    .collect::<Vec<_>>(),
                            })
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap_or_else(|_| "[]".to_string());
                let decision_type = crate::dmn_decision_type_name(&ed.decision_type);
                tx.cexecute(
                    "INSERT INTO decision_instances \
                     (eval_instance_key, decision_evaluation_key, idx, decision_id, decision_key, \
                      decision_name, decision_type, version, decision_requirements_id, \
                      decision_requirements_key, root_decision_key, instance_key, \
                      element_instance_key, process_definition_key, state, evaluation_failure, \
                      evaluation_date_ms, result_json, inputs_json, rules_json, tenant_id, business_id) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, \
                      ?16, ?17, ?18, ?19, ?20, ?21, (SELECT business_id FROM process_instances WHERE key = ?12)) \
                     ON CONFLICT(eval_instance_key) DO NOTHING",
                    params![
                        eval_instance_key,
                        evaluation_key as i64,
                        idx,
                        ed.decision_id,
                        decision_key,
                        ed.decision_name,
                        decision_type,
                        version,
                        drg_id,
                        drg_key,
                        *root_decision_key as i64,
                        *instance_key as i64,
                        *element_instance_key as i64,
                        process_definition_key,
                        if failed.is_some() { "FAILED" } else { "EVALUATED" },
                        failed.map(|f| f.message.clone()),
                        *evaluated_at as i64,
                        result_json,
                        inputs_json,
                        rules_json,
                        "<default>",
                    ],
                )?;
            }
        }

        Event::DecisionInstanceDeleted {
            decision_evaluation_key,
            instance_key,
        } => {
            // Retract every decision-instance row of this evaluation (one per
            // evaluated decision). Idempotent: a replay or a broadcast to a shard
            // that never held the rows deletes nothing. Because this is journaled
            // on the owning instance's partition (same shard as the originating
            // DecisionEvaluated), the deletion survives replay/rebuild.
            //
            // Scoped to the owning instance (`0` for a standalone evaluation).
            // Records written before #1292 carry the evaluation's root decision
            // *definition* key rather than an evaluation key, so the second arm
            // retracts that instance's rows of that decision — whether they were
            // projected under the legacy definition-keyed scheme or re-projected
            // under the per-evaluation scheme. Evaluation keys and definition
            // keys come from one key space, so the arms never cross-match.
            tx.cexecute(
                "DELETE FROM decision_instances WHERE instance_key = ?2 \
                 AND (decision_evaluation_key = ?1 OR root_decision_key = ?1)",
                params![*decision_evaluation_key as i64, *instance_key as i64],
            )?;
        }

        Event::ResourceDeleted {
            resource_key, kind, ..
        } => {
            project_resource_deleted(tx, *resource_key, *kind)?;
        }

        Event::ProcessInstanceHistoryDeleted { instance_key } => {
            // #1948: remove an ENDED instance tree's history — the instance row,
            // every descendant (call-activity child) instance, and all their
            // instance-scoped rows. The engine already rejected a live tree, so
            // this only ever retracts finished history. Idempotent: a replay,
            // or a shard that never held the instance, deletes nothing. One
            // canonical implementation, shared with the archive-aware export.
            retract_history_tree(tx, false, false, *instance_key)?;
        }

        Event::ProcessInstanceMigrated {
            instance_key,
            target_process_id,
            target_process_definition_key,
            element_mappings,
            ..
        } => {
            // Re-home the read model onto the target definition, mirroring the
            // engine applier (`state::apply`): the instance's definition
            // identity moves, and every LIVE runtime row's `element_id` is
            // remapped by its ORIGINAL id (never chained). Completed/terminal
            // history rows keep the definition + element id they ran under.
            let ik = *instance_key as i64;
            let target_key_str = target_process_definition_key.to_string();
            let target_key_i = *target_process_definition_key as i64;
            let target_version: i32 = tx
                .query_row(
                    "SELECT version FROM process_definitions WHERE key = ?1",
                    params![target_key_i],
                    |r| r.get::<_, i32>(0),
                )
                .optional()?
                .ok_or_else(|| {
                    // The engine validated the target definition is deployed
                    // before emitting this event, so a missing row is read-model
                    // corruption — fail loudly rather than writing version=0.
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(format!(
                            "migration projection: target process definition key {target_key_i} \
                             missing from process_definitions"
                        )),
                    )
                })?;

            // 1) Re-point the instance row itself.
            tx.cexecute(
                "UPDATE process_instances SET process_id = ?2, process_definition_id = ?2, \
                 process_definition_key = ?3, version = ?4 WHERE key = ?1",
                params![ik, target_process_id, target_key_str, target_version],
            )?;

            // 2) Remap live runtime element ids in a single logical pass. A
            //    control-char (`SOH`) temp namespace — illegal in a BPMN NCName
            //    id — makes the two SQL passes equivalent to the engine's
            //    remap-by-original-id map even when a target id equals another
            //    mapping's source (loops / swaps). Job types are preserved (the
            //    worker keeps its lease), matching the applier.
            let active_el = element_instance_state_code(ElementInstanceState::Active);
            let tmp = |target: &str| format!("\u{1}mig:{target}");

            // Phase A — stamp matched live rows with a collision-free temp id.
            for (source_id, target_id) in element_mappings {
                let t = tmp(target_id);
                tx.cexecute(
                    "UPDATE element_instances SET element_id = ?3 \
                     WHERE instance_key = ?1 AND element_id = ?2 AND state = ?4",
                    params![ik, source_id, t, active_el],
                )?;
                // No state filter on jobs / user_tasks / incidents: the engine
                // applier re-points `element_id` on *every* such row the instance
                // owns — it loops all of `state.jobs`, `state.user_tasks` and
                // `state.incidents` filtering only by `instance_key`, and never
                // removes terminal rows — so a job that is live-but-parked
                // (`Failed` with retries=0) or terminal (`Errored`/`Completed`/
                // `Canceled`), a user task that is `Completed`/`Canceled`, and a
                // `Resolved` incident are all remapped there too. Filtering to a
                // "live" state here (`Created` user tasks / `Active` incidents)
                // would be a narrower, divergent notion of "live" than the single
                // source of truth (the engine) and would silently leave terminal
                // rows pointing at stale source element ids (and, for those tables
                // re-homed in Phase B, stale definition identity) — and adding a
                // new state would silently widen that drift. Mirror the applier
                // exactly and remap by original element id alone. (Only the
                // `element_instances` remap keeps a state filter, because the
                // applier likewise remaps only *active* element instances — the
                // ids in `instance.active`.)
                tx.cexecute(
                    "UPDATE jobs SET element_id = ?3 \
                     WHERE instance_key = ?1 AND element_id = ?2",
                    params![ik, source_id, t],
                )?;
                tx.cexecute(
                    "UPDATE user_tasks SET element_id = ?3 \
                     WHERE instance_key = ?1 AND element_id = ?2",
                    params![ik, source_id, t],
                )?;
                tx.cexecute(
                    "UPDATE incidents SET element_id = ?3 \
                     WHERE instance_key = ?1 AND element_id = ?2",
                    params![ik, source_id, t],
                )?;
                // Message subscriptions in the read model are all live (rows are
                // dropped on correlation/cancel/termination), and carry no
                // definition-identity columns, so remap by original element id
                // with no state filter. A migrated instance waiting on a message
                // catch event must re-home its subscription alongside the token.
                tx.cexecute(
                    "UPDATE message_subscriptions SET element_id = ?3 \
                     WHERE instance_key = ?1 AND element_id = ?2",
                    params![ik, source_id, t],
                )?;
                // In-flight ack-paced captures (#1949) are live waits too: a
                // delivery reserved before the migration is consumed on the
                // MAPPED element, so its history must record that id.
                tx.cexecute(
                    "UPDATE paced_message_correlations SET element_id = ?3 \
                     WHERE instance_key = ?1 AND element_id = ?2",
                    params![ik, source_id, t],
                )?;
            }

            // Phase B — resolve temp ids to the target id + re-home the
            //    definition identity (once per distinct target).
            let mut resolved: std::collections::HashSet<&str> = std::collections::HashSet::new();
            for (_source_id, target_id) in element_mappings {
                if !resolved.insert(target_id.as_str()) {
                    continue;
                }
                let t = tmp(target_id);
                let (t_name, t_type): (Option<String>, String) = tx
                    .query_row(
                        "SELECT element_name, element_type FROM definition_elements \
                         WHERE process_definition_key = ?1 AND element_id = ?2",
                        params![target_key_i, target_id],
                        |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, String>(1)?)),
                    )
                    .optional()?
                    .ok_or_else(|| {
                        // The engine validated every mapped target element exists
                        // before emitting this event, so missing metadata is read
                        // model corruption — fail loudly rather than overwriting
                        // `element_type` with an empty string.
                        rusqlite::Error::SqliteFailure(
                            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                            Some(format!(
                                "migration projection: target element '{target_id}' missing from \
                                 definition_elements for process definition key {target_key_i}"
                            )),
                        )
                    })?;
                tx.cexecute(
                    "UPDATE element_instances SET element_id = ?2, element_name = ?3, \
                     element_type = ?4, process_definition_id = ?5, process_definition_key = ?6 \
                     WHERE instance_key = ?1 AND element_id = ?7",
                    params![
                        ik,
                        target_id,
                        t_name,
                        t_type,
                        target_process_id,
                        target_key_str,
                        t
                    ],
                )?;
                tx.cexecute(
                    "UPDATE jobs SET element_id = ?2, process_definition_id = ?3, \
                     process_definition_key = ?4 WHERE instance_key = ?1 AND element_id = ?5",
                    params![ik, target_id, target_process_id, target_key_str, t],
                )?;
                tx.cexecute(
                    "UPDATE user_tasks SET element_id = ?2, process_definition_id = ?3, \
                     process_definition_key = ?4, process_definition_version = ?5 \
                     WHERE instance_key = ?1 AND element_id = ?6",
                    params![
                        ik,
                        target_id,
                        target_process_id,
                        target_key_str,
                        target_version,
                        t
                    ],
                )?;
                tx.cexecute(
                    "UPDATE incidents SET element_id = ?2, process_definition_id = ?3, \
                     process_definition_key = ?4 WHERE instance_key = ?1 AND element_id = ?5",
                    params![ik, target_id, target_process_id, target_key_str, t],
                )?;
                // Resolve the temp-stamped message subscriptions (they carry no
                // definition identity, so only the element id moves).
                tx.cexecute(
                    "UPDATE message_subscriptions SET element_id = ?2 \
                     WHERE instance_key = ?1 AND element_id = ?3",
                    params![ik, target_id, t],
                )?;
                tx.cexecute(
                    "UPDATE paced_message_correlations SET element_id = ?2 \
                     WHERE instance_key = ?1 AND element_id = ?3",
                    params![ik, target_id, t],
                )?;
            }

            // Variables carry the definition identity but no element id, so
            // re-home them wholesale for the instance.
            tx.cexecute(
                "UPDATE variables SET process_definition_id = ?2, process_definition_key = ?3 \
                 WHERE instance_key = ?1",
                params![ik, target_process_id, target_key_str],
            )?;
        }

        Event::AgentInstanceCreated {
            instance_key: _,
            agent_instance,
        } => {
            project_agent_instance(tx, agent_instance)?;
        }

        Event::AgentInstanceUpdated {
            instance_key: _,
            agent_instance,
        }
        | Event::AgentInstanceCompleted {
            instance_key: _,
            agent_instance,
        } => {
            project_agent_instance(tx, agent_instance)?;
        }

        Event::AgentHistoryCreated {
            instance_key: _,
            record,
        } => {
            project_agent_history_record(tx, record)?;
        }

        Event::AgentHistoryCommitted {
            instance_key: _,
            agent_instance_key,
            agent_history_keys,
        } => {
            transition_agent_history(
                tx,
                *agent_instance_key,
                agent_history_keys,
                AgentHistoryCommitStatus::Committed,
            )?;
        }

        Event::AgentHistoryDiscarded {
            instance_key: _,
            agent_instance_key,
            agent_history_keys,
        } => {
            transition_agent_history(
                tx,
                *agent_instance_key,
                agent_history_keys,
                AgentHistoryCommitStatus::Discarded,
            )?;
        }

        Event::ProcessInstanceBusinessIdAssigned {
            instance_key,
            business_id,
        } => {
            // Camunda 8.10 business-id assignment on job completion: the row's
            // `business_id` is the single source every derived `businessId`
            // (instance, and artifacts created afterwards) reads from.
            tx.cexecute(
                "UPDATE process_instances SET business_id = ?2 WHERE key = ?1",
                params![*instance_key as i64, business_id],
            )?;
        }

        // Events with no queryable read-model projection. Listed explicitly
        // (no `_` catch-all) so a NEW `Event` variant fails to compile here
        // until someone decides whether the read model must project it — a
        // wildcard silently dropped new variants from every query surface.
        Event::AdHocActivated { .. }
        | Event::AdHocCompleted { .. }
        | Event::AdHocCompletionConditionFulfilled { .. }
        | Event::AdHocIterated { .. }
        | Event::AdHocToolActivated { .. }
        | Event::AdHocToolCompleted { .. }
        | Event::AgentHistoryDeduplicated { .. }
        | Event::CompensationHandlerCompleted { .. }
        | Event::CompensationScopeSubscriptionCompleted { .. }
        | Event::CompensationSubscriptionCreated { .. }
        | Event::CompensationTriggered { .. }
        | Event::DeploymentCreated { .. }
        | Event::ElementCompleting { .. }
        | Event::ElementTerminating { .. }
        | Event::GatewayRouteSelected { .. }
        // Gateway-owned subscription bookkeeping (#2003): not yet emitted.
        | Event::EventGatewaySubscriptionsOpened { .. }
        | Event::EventGatewayTriggered { .. }
        | Event::EventGatewayTriggerDiscarded { .. }
        | Event::MessagePublished { .. }
        // Engine-internal message buffer (#1874): the correlation records
        // that follow carry everything the read model projects.
        | Event::MessageBuffered { .. }
        | Event::MessageExpired { .. }
        | Event::MessageDeliveryRecorded { .. }
        | Event::BufferedMessageCorrelated { .. }
        // The ack-paced drain's handshake (#1874): a rejection only follows
        // the instance partition closing its own record, which the read model
        // already projects.
        | Event::MessageCorrelationAcknowledging { .. }
        // The resume handshake (#1949) is a routing record only.
        | Event::MessageSubscriptionResuming { .. }
        | Event::MessageSubscriptionResumed { .. }
        | Event::MessageSubscriptionResumeConfirmed { .. }
        // Receipt settlement (#1949) is ledger bookkeeping.
        | Event::MessageCorrelationSettled { .. }
        | Event::MessageCorrelationReceiptSettled { .. }
        | Event::StartInstanceDispatchDelivered { .. }
        | Event::StartInstanceDispatchAcknowledged { .. }
        | Event::StartInstanceDispatchSettled { .. }
        // The activation latch (#1949) is partition bookkeeping.
        | Event::RemoteBufferedDeliveryActivated { .. }
        // The event-gateway runtime latch (#2004) is partition bookkeeping.
        | Event::EventGatewayRuntimeActivated { .. }
        | Event::MessageCorrelationAckV2Activated { .. }
        | Event::StartDispatchAckActivated { .. }
        | Event::MessageSubscriptionClosing { .. }
        | Event::MessageSubscriptionOpening { .. }
        | Event::MultiInstanceActivated { .. }
        | Event::MultiInstanceCompletionConditionFulfilled { .. }
        | Event::MultiInstanceChildCompleted { .. }
        | Event::MultiInstanceCompleted { .. }
        | Event::ParallelJoinFired { .. }
        | Event::ParallelJoinOpened { .. }
        | Event::ParallelJoinReset { .. }
        | Event::ParallelJoinTokenArrived { .. }
        | Event::ProcessInstanceTerminating { .. }
        | Event::ProcessStartTimerArmed { .. }
        | Event::ProcessStartTimerFired { .. }
        // A Raft applied-entry record (#1405): no read-model state.
        | Event::RaftEntryApplied { .. }
        // Replicated lenient-completion mode (#1661): engine-internal config.
        | Event::LenientCompletionSet { .. }
        // A retained call-activity release (#2118): engine-internal; the
        // child's variables are projected from its own variable events.
        | Event::CallReleaseOutputsRetained { .. }
        | Event::CallReleaseStarted { .. }
        // A call-activity child's inline seed marker (#2114): the child and
        // its variables are projected from its `ProcessInstanceCreated`.
        | Event::CalledProcessSeeded { .. }
        // Staged install records (#2387) are invisible until their unit's
        // commit batch journals them as ordinary deployment records, which
        // project then.
        | Event::DeploymentInstallStaged { .. }
        | Event::DeploymentInstallStagingCleared {}
        | Event::DeploymentInstallStagingActivated { .. }
        // Engine-internal routed-delivery dedup / close-tombstone ledger
        // (#1497): no read-model projection.
        | Event::RoutedDeliveryRecorded { .. }
        // Cluster variables (#1657) are served from replicated engine state
        // (the one source of truth), not projected into the read model.
        | Event::ClusterVariableCreated { .. }
        | Event::ClusterVariableUpdated { .. }
        | Event::ClusterVariableDeleted { .. }
        | Event::ScopedCompensationCleared { .. }
        | Event::SequenceFlowTaken { .. }
        | Event::SignalBroadcast { .. }
        | Event::StartInstanceDispatched { .. }
        // Engine-internal message-start lock bookkeeping (#2137); the
        // correlation itself projects via `MessageStartEventCorrelated`.
        | Event::MessageStartLockAcquired { .. }
        | Event::MessageStartDeferred { .. }
        | Event::MessageStartDeferredRemoved { .. }
        | Event::MessageStartLockReleased { .. }
        | Event::MessageStartLockReleaseDispatched { .. }
        // Engine-internal settlement ledger (#1181); the terminal job event
        // that follows carries everything the read model projects.
        | Event::JobSettlementRecorded { .. }
        | Event::UserTaskCorrectionsApplied { .. }
        | Event::UserTaskTransitionDeferred { .. }
        | Event::UserTaskTransitionResolved { .. }
        | Event::VariableScopeCreated { .. }
        | Event::VariableScopeDestroyed { .. }
        | Event::EventSubProcessPayloadHeld { .. }
        // Engine-internal quarantine dedup tombstone (#1574): the read model
        // projects the companion `IncidentRaised`.
        | Event::VariablesLostQuarantined { .. }
        // Engine-internal orphan-stamp supersede signal (#1587 review): no
        // projection — the re-proposed quarantine raises its own incident.
        | Event::OrphanStampSuperseded { .. }
        // Engine-internal cross-partition deletion fence (#2279): transient
        // per-partition state; the deletion itself projects via
        // `ResourceDeleted`.
        | Event::ResourceDeletionFenceChanged { .. }
        | Event::ResourceDeletionFenceReleasedThrough { .. }
        | Event::ResourceDeletionReleaseQueued { .. }
        | Event::ResourceDeletionReleaseAcked { .. } => {}
    }
    Ok(delta)
}

// ---------------------------------------------------------------------------
// AgentInstance / AgentHistory read model (Camunda 8.10 parity, slice S4)
// ---------------------------------------------------------------------------
//
// The engine is the system-of-record for AgentInstance state; here we project
// its `AgentInstanceCreated` / `AgentHistory{Created,Committed,Discarded}` record
// streams into two denormalized tables so the gateway REST layer (S5) can search
// them by filter and sort. Both projections are idempotent/replay-safe: the
// instance is a full-record UPSERT (a re-delivered `CREATED` — or a future
// `UPDATED`/`COMPLETED` reusing [`project_agent_instance`] — refreshes the same
// row), and a history turn is an append-only insert whose only post-insert
// mutation is the PENDING -> COMMITTED / PENDING -> DISCARDED commit-status
// transition (immutable once it leaves PENDING).

/// The `SELECT` column list for [`AgentInstanceRow`], single-sourced so the
/// full-scan search and the by-key lookup can never drift.
const AGENT_INSTANCE_COLS: &str = "agent_instance_key, agent_definition_key, element_instance_key, \
     element_id, process_instance_key, root_process_instance_key, process_definition_key, \
     process_definition_id, process_definition_version, tenant_id, status, agent_type, model, \
     provider, system_prompt, max_tokens, max_model_calls, max_tool_calls, input_tokens, \
     output_tokens, reasoning_token_count, cache_creation_token_count, cache_read_token_count, \
     model_calls, tool_calls, job_key, tools_json, creation_date_ms, last_updated_date_ms, \
     completion_date_ms, process_definition_version_tag, element_instance_keys_json, CAST(job_lease AS TEXT), system_prompt_json";

/// The `SELECT` column list for [`AgentHistoryRow`], single-sourced.
const AGENT_HISTORY_COLS: &str = "agent_history_key, agent_instance_key, element_instance_key, \
     process_instance_key, root_process_instance_key, process_definition_key, \
     process_definition_id, tenant_id, job_key, loop_iteration, role, produced_at_ms, \
     content_json, system_prompt, tool_calls_json, input_tokens, output_tokens, \
     reasoning_token_count, cache_creation_token_count, cache_read_token_count, duration_ms, \
     history_item_id, tools_json, model, provider, is_duplicate, commit_status, \
     CAST(job_lease AS TEXT), limits_json, metrics_json, system_prompt_json";

/// Full-record UPSERT of an [`AgentInstance`] into the `agent_instances` table.
/// Keyed by `agent_instance_key`; on conflict the mutable state (status, metrics,
/// tools, job key, last-updated / completion timestamps) is refreshed while the
/// creation identity is preserved — so a re-delivered `CREATED` is idempotent and
/// a later `UPDATED`/`COMPLETED` event can reuse this same projection unchanged.
fn project_agent_instance(tx: &rusqlite::Transaction, ai: &AgentInstance) -> rusqlite::Result<()> {
    let tools_json = serde_json::to_string(&ai.tools).unwrap_or_else(|_| "[]".to_string());
    let element_instance_keys_json =
        serde_json::to_string(&ai.element_instance_keys).unwrap_or_else(|_| "[]".to_string());
    // `0` in the engine means "not completed yet"; store it as SQL NULL so the
    // completionDate filter/sort distinguishes live from completed instances.
    let completion: Option<i64> = if ai.completed_at == 0 {
        None
    } else {
        Some(ai.completed_at as i64)
    };
    tx.cexecute(
        "INSERT INTO agent_instances (\
             agent_instance_key, agent_definition_key, element_instance_key, element_id, \
             process_instance_key, root_process_instance_key, process_definition_key, \
             process_definition_id, process_definition_version, tenant_id, status, agent_type, \
             model, provider, system_prompt, max_tokens, max_model_calls, max_tool_calls, \
             input_tokens, output_tokens, reasoning_token_count, cache_creation_token_count, \
             cache_read_token_count, model_calls, tool_calls, job_key, tools_json, \
             creation_date_ms, last_updated_date_ms, completion_date_ms, \
             process_definition_version_tag, element_instance_keys_json, job_lease, system_prompt_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, \
             ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, ?34) \
         ON CONFLICT(agent_instance_key) DO UPDATE SET \
             status = excluded.status, model = excluded.model, provider = excluded.provider, \
             system_prompt = excluded.system_prompt, system_prompt_json = excluded.system_prompt_json, max_tokens = excluded.max_tokens, \
             max_model_calls = excluded.max_model_calls, max_tool_calls = excluded.max_tool_calls, \
             input_tokens = excluded.input_tokens, output_tokens = excluded.output_tokens, \
             reasoning_token_count = excluded.reasoning_token_count, \
             cache_creation_token_count = excluded.cache_creation_token_count, \
             cache_read_token_count = excluded.cache_read_token_count, \
             model_calls = excluded.model_calls, tool_calls = excluded.tool_calls, \
             job_key = excluded.job_key, tools_json = excluded.tools_json, \
             last_updated_date_ms = excluded.last_updated_date_ms, \
             completion_date_ms = excluded.completion_date_ms, \
             process_definition_version_tag = excluded.process_definition_version_tag, \
             element_instance_keys_json = excluded.element_instance_keys_json, \
             element_instance_key = excluded.element_instance_key, job_lease = excluded.job_lease",
        params![
            ai.agent_instance_key as i64,
            ai.agent_definition_key as i64,
            ai.element_instance_key as i64,
            ai.element_id,
            ai.process_instance_key as i64,
            ai.root_process_instance_key as i64,
            ai.process_definition_key as i64,
            ai.bpmn_process_id,
            ai.process_definition_version,
            ai.tenant_id,
            ai.status.as_str(),
            ai.agent_type.as_str(),
            ai.definition.model.as_ref(),
            ai.definition.provider.as_ref(),
            rusqlite::types::Null,
            ai.limits.max_tokens,
            ai.limits.max_model_calls,
            ai.limits.max_tool_calls,
            ai.metrics.input_tokens,
            ai.metrics.output_tokens,
            ai.metrics.reasoning_token_count,
            ai.metrics.cache_creation_token_count,
            ai.metrics.cache_read_token_count,
            ai.metrics.model_calls,
            ai.metrics.tool_calls,
            ai.job_key as i64,
            tools_json,
            ai.created_at as i64,
            ai.last_updated_at as i64,
            completion,
            ai.process_definition_version_tag.as_ref(),
            element_instance_keys_json,
            ai.job_lease,
            ai.definition.system_prompt.as_ref().map(serde_json::to_string).transpose()
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?,
        ],
    )?;
    Ok(())
}

/// Append-only insert of one materialised [`AgentHistoryRecord`] turn into the
/// `agent_history` table. `ON CONFLICT(agent_history_key) DO NOTHING`: a turn is
/// immutable once recorded, and a later commit/discard transition (applied by
/// [`transition_agent_history`]) must survive a re-delivered `CREATED`.
fn project_agent_history_record(
    tx: &rusqlite::Transaction,
    r: &AgentHistoryRecord,
) -> rusqlite::Result<()> {
    let content_json = serde_json::to_string(&r.content).unwrap_or_else(|_| "[]".to_string());
    let tool_calls_json = serde_json::to_string(&r.tool_calls).unwrap_or_else(|_| "[]".to_string());
    let tools_json = serde_json::to_string(&r.tools).unwrap_or_else(|_| "[]".to_string());
    tx.cexecute(
        "INSERT INTO agent_history (\
             agent_history_key, agent_instance_key, element_instance_key, process_instance_key, \
             root_process_instance_key, process_definition_key, process_definition_id, tenant_id, \
             job_key, loop_iteration, role, produced_at_ms, content_json, system_prompt, \
             tool_calls_json, input_tokens, output_tokens, reasoning_token_count, \
             cache_creation_token_count, cache_read_token_count, duration_ms, history_item_id, \
             tools_json, model, provider, is_duplicate, commit_status, job_lease, limits_json, metrics_json, system_prompt_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, \
             ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31) \
         ON CONFLICT(agent_history_key) DO NOTHING",
        params![
            r.agent_history_key as i64,
            r.agent_instance_key as i64,
            r.element_instance_key as i64,
            r.process_instance_key as i64,
            r.root_process_instance_key as i64,
            r.process_definition_key as i64,
            r.bpmn_process_id,
            r.tenant_id,
            r.job_key as i64,
            r.loop_iteration,
            r.role.as_str(),
            r.produced_at as i64,
            content_json,
            rusqlite::types::Null,
            tool_calls_json,
            r.metrics.as_ref().and_then(|m| m.input_tokens),
            r.metrics.as_ref().and_then(|m| m.output_tokens),
            r.metrics.as_ref().and_then(|m| m.reasoning_token_count),
            r.metrics.as_ref().and_then(|m| m.cache_creation_token_count),
            r.metrics.as_ref().and_then(|m| m.cache_read_token_count),
            r.metrics.as_ref().and_then(|m| m.duration_ms),
            r.history_item_id.as_ref(),
            tools_json,
            r.model.as_ref(),
            r.provider.as_ref(),
            i64::from(r.is_duplicate),
            r.commit_status.as_str(),
            r.job_lease,
            r.limits
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?,
            serde_json::to_string(&r.metrics)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?,
            r.system_prompt.as_ref().map(serde_json::to_string).transpose()
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?,
        ],
    )?;
    Ok(())
}

/// Apply a PENDING -> `target` commit-status transition to the named turns of an
/// agent instance. `AND commit_status = 'PENDING'` enforces immutability: only a
/// still-pending turn transitions, so a re-delivered COMMITTED/DISCARDED event is
/// a no-op and a committed turn can never be discarded (or vice versa).
fn transition_agent_history(
    tx: &rusqlite::Transaction,
    agent_instance_key: Key,
    agent_history_keys: &[Key],
    target: AgentHistoryCommitStatus,
) -> rusqlite::Result<()> {
    if agent_history_keys.is_empty() {
        return Ok(());
    }
    let placeholders = vec!["?"; agent_history_keys.len()].join(", ");
    let sql = format!(
        "UPDATE agent_history SET commit_status = ?1 \
         WHERE agent_instance_key = ?2 AND commit_status = 'PENDING' \
           AND agent_history_key IN ({placeholders})",
    );
    let mut values: Vec<rusqlite::types::Value> = Vec::with_capacity(agent_history_keys.len() + 2);
    values.push(rusqlite::types::Value::Text(target.as_str().to_string()));
    values.push(rusqlite::types::Value::Integer(agent_instance_key as i64));
    for k in agent_history_keys {
        values.push(rusqlite::types::Value::Integer(*k as i64));
    }
    tx.execute(&sql, rusqlite::params_from_iter(values))?;
    Ok(())
}

/// A projected AgentInstance row (the read-model shape the 8.10
/// `/v2/agent-instances` REST layer serves).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentInstanceRow {
    pub agent_instance_key: Key,
    pub agent_definition_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    pub process_instance_key: Key,
    pub root_process_instance_key: Key,
    pub process_definition_key: Key,
    pub process_definition_id: String,
    pub process_definition_version: i32,
    pub tenant_id: String,
    pub status: AgentInstanceStatus,
    pub agent_type: String,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub system_prompt: Option<Vec<AgentHistoryContent>>,
    pub max_tokens: i64,
    pub max_model_calls: i64,
    pub max_tool_calls: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub reasoning_token_count: i64,
    pub cache_creation_token_count: i64,
    pub cache_read_token_count: i64,
    pub model_calls: i64,
    pub tool_calls: i64,
    pub job_key: Key,
    /// The tools available to the agent, as a JSON array string (as projected).
    pub tools_json: String,
    pub creation_date_ms: u64,
    pub last_updated_date_ms: u64,
    /// The completion instant (ms), `None` until the instance is COMPLETED.
    pub completion_date_ms: Option<u64>,
    /// The process definition version tag, if any.
    pub process_definition_version_tag: Option<String>,
    /// Every element instance associated with this agent instance (the owning
    /// `element_instance_key` is always the first). Projected as a JSON array.
    pub element_instance_keys: Vec<Key>,
    pub job_lease: String,
}

/// A projected AgentHistory turn row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentHistoryRow {
    pub agent_history_key: Key,
    pub agent_instance_key: Key,
    pub element_instance_key: Key,
    pub process_instance_key: Key,
    pub root_process_instance_key: Key,
    pub process_definition_key: Key,
    pub process_definition_id: String,
    pub tenant_id: String,
    pub job_key: Key,
    pub loop_iteration: i32,
    pub role: AgentHistoryRole,
    pub produced_at_ms: u64,
    pub content_json: String,
    pub system_prompt: Option<Vec<AgentHistoryContent>>,
    pub tool_calls_json: String,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub reasoning_token_count: Option<i64>,
    pub cache_creation_token_count: Option<i64>,
    pub cache_read_token_count: Option<i64>,
    pub duration_ms: Option<i64>,
    pub history_item_id: Option<String>,
    pub tools_json: String,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub is_duplicate: bool,
    pub commit_status: AgentHistoryCommitStatus,
    pub job_lease: String,
    pub limits_json: Option<String>,
    pub metrics_json: Option<String>,
}

/// Parse a stored `AgentInstanceStatus` label back to the enum. An unrecognised
/// value (only possible if a record predates a status) degrades to
/// `INITIALIZING` rather than erroring the read.
fn agent_status_from_label(s: &str) -> AgentInstanceStatus {
    match s {
        "TOOL_DISCOVERY" => AgentInstanceStatus::ToolDiscovery,
        "THINKING" => AgentInstanceStatus::Thinking,
        "TOOL_CALLING" => AgentInstanceStatus::ToolCalling,
        "IDLE" => AgentInstanceStatus::Idle,
        "COMPLETED" => AgentInstanceStatus::Completed,
        _ => AgentInstanceStatus::Initializing,
    }
}

fn agent_role_from_label(s: &str) -> AgentHistoryRole {
    match s {
        "ASSISTANT" => AgentHistoryRole::Assistant,
        "TOOL_RESULT" => AgentHistoryRole::ToolResult,
        "CONFIGURATION" => AgentHistoryRole::Configuration,
        _ => AgentHistoryRole::User,
    }
}

fn commit_status_from_label(s: &str) -> AgentHistoryCommitStatus {
    match s {
        "PENDING" => AgentHistoryCommitStatus::Pending,
        "DISCARDED" => AgentHistoryCommitStatus::Discarded,
        _ => AgentHistoryCommitStatus::Committed,
    }
}

fn map_agent_instance(r: &rusqlite::Row) -> rusqlite::Result<AgentInstanceRow> {
    Ok(AgentInstanceRow {
        agent_instance_key: r.get::<_, i64>(0)? as Key,
        agent_definition_key: r.get::<_, i64>(1)? as Key,
        element_instance_key: r.get::<_, i64>(2)? as Key,
        element_id: r.get(3)?,
        process_instance_key: r.get::<_, i64>(4)? as Key,
        root_process_instance_key: r.get::<_, i64>(5)? as Key,
        process_definition_key: r.get::<_, i64>(6)? as Key,
        process_definition_id: r.get(7)?,
        process_definition_version: r.get(8)?,
        tenant_id: r.get(9)?,
        status: agent_status_from_label(&r.get::<_, String>(10)?),
        agent_type: r.get(11)?,
        model: r.get(12)?,
        provider: r.get(13)?,
        system_prompt: read_agent_prompt(r, 14, 33)?,
        max_tokens: r.get(15)?,
        max_model_calls: r.get(16)?,
        max_tool_calls: r.get(17)?,
        input_tokens: r.get(18)?,
        output_tokens: r.get(19)?,
        reasoning_token_count: r.get(20)?,
        cache_creation_token_count: r.get(21)?,
        cache_read_token_count: r.get(22)?,
        model_calls: r.get(23)?,
        tool_calls: r.get(24)?,
        job_key: r.get::<_, i64>(25)? as Key,
        tools_json: r.get(26)?,
        creation_date_ms: r.get::<_, i64>(27)? as u64,
        last_updated_date_ms: r.get::<_, i64>(28)? as u64,
        completion_date_ms: r.get::<_, Option<i64>>(29)?.map(|v| v as u64),
        process_definition_version_tag: r.get(30)?,
        element_instance_keys: {
            let json: String = r.get(31)?;
            serde_json::from_str::<Vec<i64>>(&json)
                .map(|v| v.into_iter().map(|k| k as Key).collect())
                .unwrap_or_default()
        },
        job_lease: r.get(32)?,
    })
}

fn map_agent_history(r: &rusqlite::Row) -> rusqlite::Result<AgentHistoryRow> {
    Ok(AgentHistoryRow {
        agent_history_key: r.get::<_, i64>(0)? as Key,
        agent_instance_key: r.get::<_, i64>(1)? as Key,
        element_instance_key: r.get::<_, i64>(2)? as Key,
        process_instance_key: r.get::<_, i64>(3)? as Key,
        root_process_instance_key: r.get::<_, i64>(4)? as Key,
        process_definition_key: r.get::<_, i64>(5)? as Key,
        process_definition_id: r.get(6)?,
        tenant_id: r.get(7)?,
        job_key: r.get::<_, i64>(8)? as Key,
        loop_iteration: r.get(9)?,
        role: agent_role_from_label(&r.get::<_, String>(10)?),
        produced_at_ms: r.get::<_, i64>(11)? as u64,
        content_json: r.get(12)?,
        system_prompt: read_agent_prompt(r, 13, 30)?,
        tool_calls_json: r.get(14)?,
        input_tokens: r.get(15)?,
        output_tokens: r.get(16)?,
        reasoning_token_count: r.get(17)?,
        cache_creation_token_count: r.get(18)?,
        cache_read_token_count: r.get(19)?,
        duration_ms: r.get(20)?,
        history_item_id: r.get(21)?,
        tools_json: r.get(22)?,
        model: r.get(23)?,
        provider: r.get(24)?,
        is_duplicate: r.get::<_, i64>(25)? != 0,
        commit_status: commit_status_from_label(&r.get::<_, String>(26)?),
        job_lease: r.get(27)?,
        limits_json: r.get(28)?,
        metrics_json: match r.get::<_, Option<String>>(29)? {
            Some(json) => Some(json),
            None => Some(
                serde_json::to_string(&nanobpmn_engine_core::AgentHistoryMetrics {
                    input_tokens: r.get(15)?,
                    output_tokens: r.get(16)?,
                    reasoning_token_count: r.get(17)?,
                    cache_creation_token_count: r.get(18)?,
                    cache_read_token_count: r.get(19)?,
                    duration_ms: r.get(20)?,
                })
                .map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        29,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })?,
            ),
        },
    })
}

fn read_agent_prompt(
    row: &rusqlite::Row,
    legacy_column: usize,
    canonical_column: usize,
) -> rusqlite::Result<Option<Vec<AgentHistoryContent>>> {
    if let Some(json) = row.get::<_, Option<String>>(canonical_column)? {
        return serde_json::from_str(&json).map(Some).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(
                canonical_column,
                rusqlite::types::Type::Text,
                Box::new(e),
            )
        });
    }
    // The old column is explicitly plain text, even when it looks like JSON.
    Ok(row.get::<_, Option<String>>(legacy_column)?.map(|text| {
        vec![AgentHistoryContent {
            content_type: AgentHistoryContentType::Text,
            text: Some(text),
            document_reference: None,
            object: None,
        }]
    }))
}

impl ReadStore {
    /// Every AgentInstance row, ordered by `agent_instance_key ASC`. Filtering,
    /// sorting and paging belong to the shared search layer
    /// (`nanobpmn_search::agent`), the one filter implementation (#2169).
    pub fn agent_instances(&self) -> Vec<AgentInstanceRow> {
        self.try_agent_instances()
            .or_corrupt("query agent_instances")
    }

    /// [`Self::agent_instances`] without hiding malformed persisted projections.
    pub fn try_agent_instances(&self) -> rusqlite::Result<Vec<AgentInstanceRow>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(&format!(
            "SELECT {AGENT_INSTANCE_COLS} FROM agent_instances ORDER BY agent_instance_key ASC"
        ))?;
        let rows = stmt.query_map([], map_agent_instance)?;
        rows.collect()
    }

    /// A single AgentInstance by its dedicated key.
    pub fn agent_instance(&self, key: Key) -> Option<AgentInstanceRow> {
        self.try_agent_instance(key)
            .or_corrupt("query agent_instance")
    }

    /// Look up an agent, distinguishing absence from corrupt persisted data.
    pub fn try_agent_instance(&self, key: Key) -> rusqlite::Result<Option<AgentInstanceRow>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            &format!(
                "SELECT {AGENT_INSTANCE_COLS} FROM agent_instances WHERE agent_instance_key = ?1"
            ),
            params![key as i64],
            map_agent_instance,
        )
        .optional()
    }

    /// One agent's history turns whose commit status is in `commit_statuses`
    /// (an empty slice matches nothing), in the engine's canonical
    /// `(loop_iteration, produced_at_ms, agent_history_key)` order. The
    /// COMMITTED-only default and every other filter property belong to the
    /// shared search layer (`nanobpmn_search::agent`, #2169); this is only the
    /// indexed per-agent pre-selection.
    pub fn agent_history_of(
        &self,
        agent_instance_key: Key,
        commit_statuses: &[AgentHistoryCommitStatus],
    ) -> Vec<AgentHistoryRow> {
        self.try_agent_history_of(agent_instance_key, commit_statuses)
            .or_corrupt("query agent_history")
    }

    /// [`Self::agent_history_of`] without silently dropping malformed rows.
    pub fn try_agent_history_of(
        &self,
        agent_instance_key: Key,
        commit_statuses: &[AgentHistoryCommitStatus],
    ) -> rusqlite::Result<Vec<AgentHistoryRow>> {
        use rusqlite::types::Value;
        if commit_statuses.is_empty() {
            return Ok(Vec::new());
        }
        let mut values: Vec<Value> = Vec::with_capacity(commit_statuses.len() + 1);
        values.push(Value::Integer(agent_instance_key as i64));
        let mut placeholders: Vec<String> = Vec::with_capacity(commit_statuses.len());
        for status in commit_statuses {
            values.push(Value::Text(status.as_str().to_string()));
            placeholders.push(format!("?{}", values.len()));
        }
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let sql = format!(
            "SELECT {AGENT_HISTORY_COLS} FROM agent_history \
             WHERE agent_instance_key = ?1 AND commit_status IN ({}) \
             ORDER BY loop_iteration ASC, produced_at_ms ASC, agent_history_key ASC",
            placeholders.join(", ")
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(values), map_agent_history)?;
        rows.collect()
    }
}

#[cfg(test)]
mod writability_tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use nanobpmn_engine_core::Event;

    use super::ReadStore;
    use super::read_surface_tests::{apply_at, job_row, replay_at};

    static COUNTER: AtomicU32 = AtomicU32::new(0);

    pub(super) fn scratch_db() -> std::path::PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "nanobpm-readstore-{}-{}.sqlite",
            std::process::id(),
            n
        ))
    }

    #[test]
    fn open_succeeds_on_a_writable_db() {
        let path = scratch_db();
        ReadStore::open(Some(&path)).expect("fresh writable db opens");
        // Re-open (schema already matches) still validates writability.
        ReadStore::open(Some(&path)).expect("existing writable db re-opens");
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn file_backed_store_runs_in_wal_mode() {
        // The read model is a derived projection rebuilt from the journal, so it
        // runs WAL + synchronous=NORMAL to keep the exporter's per-commit fsync off
        // the projection hot path. Lock that in so a future change can't silently
        // revert to the default (DELETE journal + synchronous=FULL) durability.
        let path = scratch_db();
        let store = ReadStore::open(Some(&path)).expect("open file-backed db");
        let (mode, sync): (String, i64) = {
            let conn = store.conn.lock().unwrap();
            let mode = conn
                .query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
                .unwrap();
            let sync = conn
                .query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))
                .unwrap();
            (mode, sync)
        };
        assert_eq!(
            mode.to_lowercase(),
            "wal",
            "read store must use WAL journal"
        );
        assert_eq!(sync, 1, "read store must use synchronous=NORMAL (1)");
        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn archive_attaches_with_power_safe_full_synchronous() {
        // Defect-class guard (issue #831): the terminal-audit archive is the
        // durable source of truth for completed history and — unlike the derived
        // read model — is NOT rebuildable from the journal once an instance is
        // evicted below the snapshot floor. It must therefore NOT silently inherit
        // the read model's throughput-tuned synchronous=NORMAL (which can drop a
        // recently-archived completion on power/OS loss). `attach_archive` must
        // give the attached archive its own power-safe FULL profile regardless of
        // the main connection's NORMAL.
        let path = scratch_db();
        let store = ReadStore::open(Some(&path)).expect("open file-backed db (creates archive)");
        let archive = ReadStore::terminal_archive_path(&path);
        let archive_sync: i64 = {
            let conn = store.conn.lock().unwrap();
            let main_sync = conn
                .query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))
                .unwrap();
            assert_eq!(
                main_sync, 1,
                "precondition: main read model runs NORMAL (1)"
            );
            super::attach_archive(&conn, &archive).expect("attach archive");
            let s = conn
                .query_row("PRAGMA terminal_archive.synchronous", [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap();
            let _ = conn.execute_batch("DETACH DATABASE terminal_archive");
            s
        };
        assert_eq!(
            archive_sync, 2,
            "archive must attach with power-safe synchronous=FULL (2), not the read model's NORMAL (1)"
        );
        drop(store);
        let cleanup = |p: &std::path::Path| {
            std::fs::remove_file(p).ok();
            std::fs::remove_file(p.with_extension("sqlite-wal")).ok();
            std::fs::remove_file(p.with_extension("sqlite-shm")).ok();
        };
        cleanup(&path);
        cleanup(&archive);
    }

    #[cfg(unix)]
    #[test]
    fn open_fails_fast_on_a_readonly_db() {
        use std::os::unix::fs::PermissionsExt;

        let path = scratch_db();
        // Create a healthy db with the current schema, then drop the handle.
        ReadStore::open(Some(&path)).expect("seed db");
        // Make the file itself read-only: re-open finds a matching schema (so it
        // writes nothing during open) and must fail on the writability probe.
        let mut perms = std::fs::metadata(&path).unwrap().permissions();
        perms.set_mode(0o444);
        std::fs::set_permissions(&path, perms).unwrap();

        let err = match ReadStore::open(Some(&path)) {
            Ok(_) => panic!("read-only db must fail fast"),
            Err(e) => e,
        };
        assert!(
            err.to_string().to_lowercase().contains("readonly"),
            "expected a readonly error, got: {err}"
        );

        // Restore perms so cleanup can remove the file.
        let mut perms = std::fs::metadata(&path).unwrap().permissions();
        perms.set_mode(0o644);
        std::fs::set_permissions(&path, perms).unwrap();
        std::fs::remove_file(&path).ok();
    }

    // --- schema drift guards (the "derive, don't duplicate" invariant) ---------

    #[test]
    fn fnv1a_is_deterministic_and_content_sensitive() {
        use super::fnv1a_64;
        // Known FNV-1a/64 vectors (offset basis for empty input; a canonical
        // "hello" vector) pin the algorithm so a refactor can't silently change
        // the fingerprint of every existing database.
        assert_eq!(fnv1a_64(b"") as u64, 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a_64(b"hello") as u64, 0xa430_d846_80aa_bd0b);
        // Any change to the hashed bytes must change the digest (this is the
        // property `ensure_schema` relies on to notice a SCHEMA edit).
        assert_ne!(fnv1a_64(b"jobs(a,b)"), fnv1a_64(b"jobs(a,b,c)"));
    }

    #[test]
    fn schema_edit_requires_version_bump() {
        // CI drift guard (issue #831): the fingerprint is no longer a runtime wipe
        // trigger, but it still pins SCHEMA to a recorded value. If you edit
        // SCHEMA, this fails until you bump SCHEMA_VERSION and update
        // SCHEMA_FINGERPRINT — the "fingerprint changed => a migration was added"
        // invariant, enforced in the test suite instead of by dropping tables.
        assert_eq!(
            super::schema_fingerprint(),
            super::SCHEMA_FINGERPRINT,
            "SCHEMA changed: bump SCHEMA_VERSION (currently {}) and set \
             SCHEMA_FINGERPRINT = {}",
            super::SCHEMA_VERSION,
            super::schema_fingerprint(),
        );
    }

    #[test]
    fn additive_schema_change_preserves_rows() {
        // The core issue #831 guarantee: an additive SCHEMA change across an
        // upgrade preserves every existing read-model row (and does not reset the
        // exported_position below the compaction floor). Seed rows under a vN
        // schema, then reopen after an additive (ADD COLUMN + new TABLE) change and
        // assert nothing was dropped.
        let path = scratch_db();
        {
            let store = ReadStore::open(Some(&path)).expect("fresh open");
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO process_instances \
                 (key, process_id, process_definition_id, process_definition_key, \
                  version, state, start_date_ms, has_incident, tags, business_id) \
                 VALUES (7, 'p', 'p', '1', 1, 1, 0, 0, '[]', NULL)",
                [],
            )
            .unwrap();
            conn.execute("UPDATE meta SET v = 500 WHERE k = 'exported_position'", [])
                .unwrap();
        }

        // Simulate the vN+1 binary: additively evolve the live database exactly as
        // `reconcile_to_schema` would for an additive SCHEMA edit, and clear the
        // stored `schema_version` so the next open actually takes the migration
        // (reconcile) branch of `ensure_schema_on` rather than the "already
        // current" fast path — otherwise this test never exercises the invariant
        // it claims to (that an additive reconcile preserves `exported_position`
        // while stamping the new version).
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "ALTER TABLE process_instances ADD COLUMN priority INTEGER NOT NULL DEFAULT 50;
                 CREATE TABLE new_feature (id INTEGER PRIMARY KEY, note TEXT);
                 DELETE FROM meta WHERE k = 'schema_version';",
            )
            .unwrap();
        }

        // Reopen with the current binary: the additive columns/tables are kept and
        // the seeded row + cursor survive (no destructive wipe), and the reconcile
        // path re-stamps the current schema version.
        let store = ReadStore::open(Some(&path)).expect("additive reopen self-heals");
        let (count, stamped_version): (i64, i64) = {
            let conn = store.conn.lock().unwrap();
            let count = conn
                .query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
                .unwrap();
            let version = conn
                .query_row("SELECT v FROM meta WHERE k = 'schema_version'", [], |r| {
                    r.get(0)
                })
                .unwrap();
            (count, version)
        };
        assert_eq!(count, 1, "additive migration must preserve existing rows");
        assert_eq!(
            stamped_version,
            super::SCHEMA_VERSION,
            "additive reconcile must stamp the current schema version"
        );
        assert_eq!(
            store.exported_position(),
            500,
            "additive migration must NOT reset the exported_position (compaction floor)"
        );
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn ensure_schema_migrates_additively_without_dropping() {
        // Guard: a database missing a purely-additive column (a genuine prior-nano
        // read model) is brought up to SCHEMA by ADD COLUMN — never by dropping the
        // table (which is what silently destroyed completed history, issue #831).
        // We reproduce a jobs table lacking only the additive `listener_event_type`
        // column (which carries a DEFAULT) and assert its row survives.
        let path = scratch_db();
        {
            let store = ReadStore::open(Some(&path)).expect("fresh open");
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO jobs \
                 (key, instance_key, element_instance_key, element_id, job_type, \
                  state, retries, process_definition_id, process_definition_key) \
                 VALUES (11, 1, 1, 'e', 't', 0, 3, 'p', '1')",
                [],
            )
            .unwrap();
        }
        // Regress the schema to before an additive column existed, and clear the
        // version stamp so the next open runs the migration path.
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "ALTER TABLE jobs DROP COLUMN listener_event_type;
                 DELETE FROM meta WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        let store = ReadStore::open(Some(&path)).expect("additive migration on open");
        let cols: Vec<String> = {
            let conn = store.conn.lock().unwrap();
            let mut stmt = conn.prepare("PRAGMA table_info(jobs)").unwrap();
            stmt.query_map([], |r| r.get::<_, String>(1))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert!(
            cols.iter().any(|c| c == "listener_event_type"),
            "migrated jobs table must regain listener_event_type, got {cols:?}"
        );
        let count: i64 = {
            let conn = store.conn.lock().unwrap();
            conn.query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(count, 1, "additive migration must preserve the jobs row");
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    /// #1347 acceptance: the pre-#1347 migration overlap window is closed. A
    /// job activated and then RETURNED to `Created` (lock expiry) before the
    /// upgrade carries only the v12 creation-instant floor (100) — its genuine
    /// activation instant (200) is unrecoverable — so under the millisecond gate
    /// a replayed `JobActivated` passed (`200 > 100`) and re-stamped the stale
    /// worker/deadline. The v13 migration backfills the durable position floor
    /// to the warm cursor the row already reflects, so the replay (at its
    /// original position, below the cursor) is held — across a process restart
    /// — while the next genuine activation the exporter delivers still applies.
    #[test]
    fn migration_closes_the_returned_to_created_activation_replay_window() {
        let path = scratch_db();
        let activation = |worker: &str, deadline: u64, at: u64| Event::JobActivated {
            job_key: 13,
            instance_key: 1,
            durable: false,
            worker: worker.to_string(),
            deadline,
            activated_at: Some(at),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        {
            let store = ReadStore::open(Some(&path)).expect("fresh open");
            let conn = store.conn.lock().unwrap();
            // Positions 1..=3 (create, activate, lock expiry) were projected
            // before the upgrade: the row is back in `Created` with the v12
            // creation-only floor.
            conn.execute_batch(
                "INSERT INTO jobs \
                 (key, instance_key, element_instance_key, element_id, job_type, \
                  state, retries, process_definition_id, process_definition_key, \
                  created_at_ms, last_update_ms, last_event_identity_ms) \
                 VALUES (13, 1, 1, 'e', 't', 0, 3, 'p', '1', 100, 2000, 100);
                 UPDATE meta SET v = 3 WHERE k = 'exported_position';",
            )
            .unwrap();
        }
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "ALTER TABLE jobs DROP COLUMN last_event_position;
                 UPDATE meta SET v = 12 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        {
            let store = ReadStore::open(Some(&path)).expect("migration on open");
            // Replay the pre-upgrade activation at its ORIGINAL position (2).
            replay_at(&store, &activation("w1", 60_000, 200), 2, 9_000);
            let row = job_row(&store, 13);
            assert_eq!(row.state, nanobpmn_engine_core::JobState::Created);
            assert_eq!(row.worker, None, "replayed activation must be held");
            assert_eq!(row.deadline_ms, None);
            assert_eq!(row.last_update_ms, Some(2_000));
        }
        // Restart (crash-equivalent: drop + reopen the file) and deliver the
        // next genuine activation through the exporter path.
        let store = ReadStore::open(Some(&path)).expect("reopen");
        replay_at(&store, &activation("w1", 60_000, 200), 2, 9_500);
        assert_eq!(job_row(&store, 13).worker, None, "still held after restart");
        assert_eq!(store.exported_position(), 3);
        store.export(&[&activation("w2", 70_000, 3_000)]).unwrap();
        let row = job_row(&store, 13);
        assert_eq!(row.state, nanobpmn_engine_core::JobState::Activated);
        assert_eq!(row.worker.as_deref(), Some("w2"));
        assert_eq!(row.deadline_ms, Some(70_000));
        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    /// #1494 review: a terminal row projected BEFORE the single backward-clock
    /// policy can carry `created_at_ms > end_ms` (creation 900, end 600), and a
    /// normal restart never reseeds — so without a versioned normalization the
    /// row keeps the pre-policy pair forever while a clean reseed of the same
    /// job resolves it to `(600, 600)`. The v14 migration bounds every such
    /// row in place (`MIN(created_at_ms, end_ms)`), preserving the terminal
    /// instant and the replay floors.
    #[test]
    fn migration_normalizes_a_pre_policy_terminal_creation() {
        let path = scratch_db();
        {
            let store = ReadStore::open(Some(&path)).expect("fresh open");
            let conn = store.conn.lock().unwrap();
            // A pre-policy terminal row: creation (900) AFTER the terminal
            // instant (600), with its replay floors already backfilled.
            conn.execute_batch(
                "INSERT INTO jobs \
                 (key, instance_key, element_instance_key, element_id, job_type, \
                  state, retries, process_definition_id, process_definition_key, \
                  created_at_ms, last_update_ms, end_ms, last_event_identity_ms) \
                 VALUES (14, 1, 1, 'e', 't', 1, 3, 'p', '1', 900, 600, 600, 900);
                 UPDATE meta SET v = 13 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        let store = ReadStore::open(Some(&path)).expect("warm upgrade migrates");
        let row = job_row(&store, 14);
        assert_eq!(
            row.created_at_ms, 600,
            "a pre-policy terminal creation is bounded by endTime on upgrade"
        );
        assert_eq!(row.end_ms, Some(600), "the terminal instant is preserved");
        assert_eq!(
            row.last_update_ms,
            Some(600),
            "lastUpdateTime stays at the terminal instant"
        );
        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    /// #1494 review: a compaction-floor reseed CONFLICTING with a pre-policy
    /// terminal row must converge it with a clean seed — bound the existing
    /// `created_at_ms` against the retained `end_ms` even when the terminal
    //  instant itself is preserved (not overwritten from the snapshot).
    #[test]
    fn reseed_bounds_a_conflicting_pre_policy_terminal_creation() {
        use nanobpmn_engine_core::{Job, JobKind, JobTerminalEnd, ProcessInstance, State};

        let store = ReadStore::open(None).unwrap();
        // The pre-policy row: creation 900 after the terminal instant 600.
        apply_at(
            &store,
            &Event::JobCreated {
                job_key: 8_700,
                instance_key: 7_700,
                element_instance_key: 7_701,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 900,
                priority: 0,
                retries: 3,
                secret_provenance: Vec::new(),
            },
            900,
        );
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE jobs SET state = 1, end_ms = 600, last_update_ms = 600 \
                 WHERE key = 8700",
                [],
            )
            .unwrap();
        }
        // The snapshot reseed carries the same job, terminal at 600.
        let mut state = State::default();
        let mut inst = ProcessInstance {
            start_message_key: None,
            key: 7_700,
            process_id: "p".to_string(),
            process_definition_key: 0,
            state: nanobpmn_engine_core::ProcessInstanceState::Active,
            terminated_epoch: 0,
            suspended_at: None,
            created_at: 50,
            tags: Vec::new(),
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
            active: Default::default(),
            scopes: Default::default(),
            variables: Default::default(),
            join_counts: Default::default(),
            join_flow_arrivals: Default::default(),
            join_instances: Default::default(),
            parked_joins: Default::default(),
            activating: Default::default(),
            gateway_routes: Default::default(),
            races: Default::default(),
            gateway_subscriptions: Default::default(),
            gateway_triggers: Default::default(),
            latched_activations: Default::default(),
            incidents: Vec::new(),
            variables_spilled: false,
            multi_instances: Default::default(),
            adhoc_instances: Default::default(),
            scope_parents: Default::default(),
            scope_variables: Default::default(),
            compensable: Default::default(),
            compensation_waits: Default::default(),
            agent_instances: Default::default(),
            esp_held_payloads: Default::default(),
            agent_history: Default::default(),
            last_root_completed: None,
        };
        inst.active.insert(7_701, "t".to_string());
        state.instances.insert(7_700, inst);
        state.jobs.insert(
            8_700,
            Job {
                key: 8_700,
                instance_key: 7_700,
                element_instance_key: 7_701,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                state: nanobpmn_engine_core::JobState::Completed,
                worker: None,
                deadline: None,
                activated_at: None,
                activation_timeout: None,
                lease_token: None,
                durable_activation: false,
                activated: false,
                retries: 3,
                priority: 0,
                created_at: 900,
                kind: JobKind::BpmnElement,
                error_message: None,
                error_code: None,
                has_failed_with_retries_left: false,
                settled_tokens: Vec::new(),
                terminal_end: Some(JobTerminalEnd {
                    at: 600,
                    deadline: None,
                }),
                secret_provenance: Vec::new(),
                retry_backoff_until: None,
            },
        );
        store.seed_from_engine_state(&state).unwrap();
        let row = job_row(&store, 8_700);
        assert_eq!(row.end_ms, Some(600), "the terminal instant is preserved");
        assert_eq!(
            row.created_at_ms, 600,
            "a reseed bounds a conflicting pre-policy creation by endTime"
        );
    }

    #[test]
    fn migration_backfills_the_job_replay_identity_floor() {
        // Defect-class guard (#1346 review): the additive migration adds
        // `jobs.last_event_identity_ms` as `0` on every existing row, and a
        // normal restart resumes from `exported_position` WITHOUT reseeding from
        // engine state — so a migrated row would keep the disabled (`0`) floor
        // while the journal tail replays. A replayed `JobCreated`
        // (`created_at > 0`) would then pass the strict-newer gate over a job
        // that had genuinely advanced before the upgrade and RETURNED to
        // `Created` (lock expiry / retryable failure), regressing its retries
        // and re-stamping `lastUpdateTime`. The migration must backfill the
        // floor from the best instant the migrated row carries
        // (`created_at_ms`), so the replayed CREATED re-stamps an identity at
        // or below the floor and is held.
        let path = scratch_db();
        {
            let store = ReadStore::open(Some(&path)).expect("fresh open");
            let conn = store.conn.lock().unwrap();
            // A job created at t=100, activated at t=200, then returned to
            // `Created` by a retryable failure at t=3_000 (state Created,
            // retries 2, last_update_ms 3_000, floor 200).
            conn.execute(
                "INSERT INTO jobs \
                 (key, instance_key, element_instance_key, element_id, job_type, \
                  state, retries, process_definition_id, process_definition_key, \
                  created_at_ms, last_update_ms, last_event_identity_ms) \
                 VALUES (12, 1, 1, 'e', 't', 0, 2, 'p', '1', 100, 3000, 200)",
                [],
            )
            .unwrap();
        }
        // Regress the database to a pre-#1344 schema: drop the replay-identity
        // floor (and the sibling timing columns a pre-#1344 database lacks) and
        // stamp the version to just before the floor was introduced, so the
        // next open runs the migration path across the v12 boundary.
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "ALTER TABLE jobs DROP COLUMN last_event_identity_ms;
                 ALTER TABLE jobs DROP COLUMN last_update_ms;
                 UPDATE meta SET v = 11 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        let store = ReadStore::open(Some(&path)).expect("migration on open");
        // The backfill raised the floor from the migration default `0` to the
        // row's creation instant (the pre-#1344 row carried no later instant).
        let floor: i64 = {
            let conn = store.conn.lock().unwrap();
            conn.query_row(
                "SELECT last_event_identity_ms FROM jobs WHERE key = 12",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert_eq!(
            floor, 100,
            "migration must backfill the replay floor from created_at_ms"
        );

        // The regression the finding cites: replaying the genuine CREATED
        // (identity 100) over the migrated row must now be a no-op — with the
        // migration-default `0` floor it would have passed the strict-newer
        // gate and reset retries to the event's 3.
        let created = Event::JobCreated {
            job_key: 12,
            instance_key: 1,
            element_instance_key: 1,
            element_id: "e".to_string(),
            job_type: "t".to_string(),
            created_at: 100,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        apply_at(&store, &created, 9_000);
        let row = job_row(&store, 12);
        assert_eq!(
            row.retries, 2,
            "replayed CREATED must not reset retries on a migrated row"
        );
        assert_eq!(
            row.last_event_identity_ms, 100,
            "the replayed identity must not raise the backfilled floor"
        );
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn schema_fingerprint_is_stable_within_a_build() {
        // Derived purely from SCHEMA, so it is constant across calls and never
        // hand-maintained.
        assert_eq!(super::schema_fingerprint(), super::schema_fingerprint());
    }

    #[test]
    fn incompatible_schema_is_rebuilt() {
        // Reproduces the production incident: a database left behind by an older
        // build whose `jobs` table lacks the `job_kind`/`listener_event_type`
        // columns *and* several NOT NULL columns that cannot be back-filled
        // additively. Such a genuinely-incompatible schema falls back to a
        // destructive rebuild (which #732 reprojection then recovers live data
        // for), NOT a half-shaped table that panics on the first query.
        let path = scratch_db();
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE meta (k TEXT PRIMARY KEY, v INTEGER NOT NULL);
                 INSERT INTO meta (k, v) VALUES ('schema_fingerprint', 1);
                 INSERT INTO meta (k, v) VALUES ('exported_position', 42);
                 CREATE TABLE jobs (
                     key INTEGER PRIMARY KEY,
                     job_type TEXT NOT NULL
                 );
                 INSERT INTO jobs (key, job_type) VALUES (1, 'stale');",
            )
            .unwrap();
        }

        let store = ReadStore::open(Some(&path)).expect("incompatible schema self-heals on open");

        // The rebuilt `jobs` table carries the current columns...
        let cols: Vec<String> = {
            let conn = store.conn.lock().unwrap();
            let mut stmt = conn.prepare("PRAGMA table_info(jobs)").unwrap();
            stmt.query_map([], |r| r.get::<_, String>(1))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert!(
            cols.iter().any(|c| c == "job_kind"),
            "rebuilt jobs table must have job_kind, got {cols:?}"
        );
        assert!(cols.iter().any(|c| c == "listener_event_type"));

        // ...the reads that used to panic on the missing column now succeed...
        assert_eq!(store.active_instance_count(), 0);
        // ...the stale projection state was reset for a clean journal re-replay...
        assert_eq!(store.exported_position(), 0);
        // ...and the stored version now equals the current one, so a second open is
        // a no-op (no rebuild).
        drop(store);
        let store2 = ReadStore::open(Some(&path)).unwrap();
        let stored: Option<i64> = {
            let conn = store2.conn.lock().unwrap();
            conn.query_row("SELECT v FROM meta WHERE k = 'schema_version'", [], |r| {
                r.get(0)
            })
            .ok()
        };
        assert_eq!(stored, Some(super::SCHEMA_VERSION));
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn matching_version_does_not_rebuild() {
        // When the stored version already matches, open must NOT drop the
        // projection: durable derived state (e.g. exported_position) has to
        // survive a restart, or every boot would needlessly re-replay the journal.
        let path = scratch_db();
        let store = ReadStore::open(Some(&path)).unwrap();
        {
            let conn = store.conn.lock().unwrap();
            conn.execute("UPDATE meta SET v = 99 WHERE k = 'exported_position'", [])
                .unwrap();
        }
        drop(store);

        let store2 = ReadStore::open(Some(&path)).unwrap();
        assert_eq!(
            store2.exported_position(),
            99,
            "a schema that already matches must not be rebuilt"
        );
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }
}

#[cfg(test)]
mod definition_xml_tests {
    use nanobpmn_engine_core::{Event, ProcessBuilder, ProcessDefinition};

    use super::read_surface_tests::{apply_at, job_row, replay_at};
    use super::{ReadStore, RootResolver};

    fn deployed_event(key: u64, xml: &str) -> Event {
        deployed_event_versioned("p", key, 1, xml)
    }

    fn deployed_event_versioned(process_id: &str, key: u64, version: i32, xml: &str) -> Event {
        let mut def: ProcessDefinition = ProcessBuilder::new(process_id)
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        def.xml = xml.to_string();
        Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: key,
            version,
            process: def,
        }
    }

    #[test]
    fn projects_and_serves_the_deployment_xml_by_key() {
        let store = ReadStore::open(None).unwrap();
        let xml = "<bpmn:definitions>…verbatim…</bpmn:definitions>";
        let event = deployed_event(42, xml);
        store.export(&[&event]).unwrap();

        assert_eq!(store.process_definition_xml(42).as_deref(), Some(xml));
        // Unknown key has no XML.
        assert_eq!(store.process_definition_xml(999), None);
    }

    #[test]
    fn projects_resource_deletion_of_every_kind() {
        use nanobpmn_engine_core::DeletedResourceKind as K;
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deployed_event(42, "")]).unwrap();
        store
            .export(&[
                &Event::FormDeployed {
                    deployment_key: 1,
                    form_key: 50,
                    version: 1,
                    form_id: "f".into(),
                    resource_name: "f.form".into(),
                    schema: "{}".into(),
                    version_tag: None,
                },
                &Event::GenericResourceDeployed {
                    deployment_key: 1,
                    resource_key: 60,
                    version: 1,
                    resource_id: "r.md".into(),
                    resource_name: "r.md".into(),
                    content: "#".into(),
                    version_tag: None,
                },
            ])
            .unwrap();
        assert!(store.process_definition_by_key(42).is_some());
        assert!(store.form_by_key(50).is_some());
        assert!(store.resource_by_key(60).is_some());
        let deleted = |resource_key, kind| Event::ResourceDeleted {
            resource_key,
            kind,
            delete_history: false,
        };
        store
            .export(&[
                &deleted(42, K::Process),
                &deleted(50, K::Form),
                &deleted(60, K::Resource),
            ])
            .unwrap();
        assert!(store.process_definition_by_key(42).is_none());
        assert!(store.process_definitions().is_empty());
        assert!(store.form_by_key(50).is_none());
        assert!(store.resource_by_key(60).is_none());
        // Idempotent: re-delivery (and an unknown key) deletes nothing more.
        store
            .export(&[
                &deleted(42, K::Process),
                &deleted(7, K::DecisionRequirements),
            ])
            .unwrap();
    }

    /// #2278: every deploy-record kind (`Event::is_deployment`) that arrives
    /// AFTER its resource's deletion — a startup seed captured before the
    /// deletion, an out-of-order durable copy — is ignored, including across a
    /// schema rebuild (`reset` / `reset_for_reseed`), mirroring the engine's
    /// `deleted_resources`. A decision of a deleted DRG is ignored too.
    #[test]
    fn stale_deploy_records_never_resurrect_deleted_resources() {
        use nanobpmn_engine_core::DeletedResourceKind as K;
        let drg = Event::DecisionRequirementsDeployed {
            deployment_key: 1,
            decision_requirements_key: 70,
            version: 1,
            drg: nanobpmn_engine_core::dmn::DecisionRequirementsGraph {
                id: "drg".into(),
                name: "DRG".into(),
                namespace: String::new(),
                decisions: Vec::new(),
                xml: String::new(),
            },
        };
        let decision = Event::DecisionDeployed {
            deployment_key: 1,
            decision_requirements_key: 70,
            decision_key: 71,
            decision_id: "d".into(),
            decision_name: "D".into(),
            version: 1,
        };
        let form = Event::FormDeployed {
            deployment_key: 1,
            form_key: 50,
            version: 1,
            form_id: "f".into(),
            resource_name: "f.form".into(),
            schema: "{}".into(),
            version_tag: None,
        };
        let resource = Event::GenericResourceDeployed {
            deployment_key: 1,
            resource_key: 60,
            version: 1,
            resource_id: "r.md".into(),
            resource_name: "r.md".into(),
            content: "#".into(),
            version_tag: None,
        };
        let process = deployed_event(42, "<x/>");
        let suspension = Event::ProcessDefinitionSuspensionChanged {
            process_definition_key: 42,
            suspended: true,
            revision: 1,
        };
        let seed = [&process, &suspension, &drg, &decision, &form, &resource];
        // Guard the defect class: the seed covers every deploy-record kind.
        assert!(seed.iter().all(|e| e.is_deployment()));
        let deleted = |resource_key, kind| Event::ResourceDeleted {
            resource_key,
            kind,
            delete_history: false,
        };
        let deletions = [
            deleted(42, K::Process),
            deleted(70, K::DecisionRequirements),
            deleted(50, K::Form),
            deleted(60, K::Resource),
        ];
        let assert_gone = |store: &ReadStore, when: &str| {
            assert!(
                store.process_definition_by_key(42).is_none(),
                "{when}: process"
            );
            assert!(store.process_definitions().is_empty(), "{when}: processes");
            assert!(store.decision_requirements().is_empty(), "{when}: drg");
            assert!(store.decision_definitions().is_empty(), "{when}: decision");
            assert!(store.form_by_key(50).is_none(), "{when}: form");
            assert!(store.resource_by_key(60).is_none(), "{when}: resource");
        };
        type Rebuild = fn(&ReadStore) -> rusqlite::Result<()>;
        let rebuilds: [(&str, Option<Rebuild>); 3] = [
            ("no rebuild", None),
            ("reset", Some(ReadStore::reset)),
            ("reset_for_reseed", Some(ReadStore::reset_for_reseed)),
        ];
        for (name, rebuild) in rebuilds {
            let store = ReadStore::open(None).unwrap();
            store.export(&seed).unwrap();
            assert!(store.process_definition_by_key(42).is_some());
            store.export(&deletions.iter().collect::<Vec<_>>()).unwrap();
            assert_gone(&store, name);
            if let Some(rebuild) = rebuild {
                rebuild(&store).unwrap();
            }
            if name == "reset" {
                // A replay-from-journal rebuild re-derives the tombstones in
                // journal order: the deploys project, then their deletions.
                store.export(&seed).unwrap();
                assert!(store.process_definition_by_key(42).is_some());
                store.export(&deletions.iter().collect::<Vec<_>>()).unwrap();
            }
            // The stale seed lands after the deletion.
            store.export(&seed).unwrap();
            assert_gone(&store, name);
        }
    }

    /// #2278 review: a replay-from-journal `reset` does not carry final-state
    /// tombstones, so a deployment that preceded its deletion projects during
    /// replay (its metadata feeds the replayed history), and a truncated
    /// journal whose deletion did not survive leaves the definition live.
    #[test]
    fn journal_replay_reset_does_not_carry_final_state_tombstones() {
        use nanobpmn_engine_core::DeletedResourceKind as K;
        let store = ReadStore::open(None).unwrap();
        let process = deployed_event(42, "<x/>");
        let deletion = Event::ResourceDeleted {
            resource_key: 42,
            kind: K::Process,
            delete_history: false,
        };
        store.export(&[&process, &deletion]).unwrap();
        assert!(store.process_definition_by_key(42).is_none());
        store.reset().unwrap();
        // Truncated journal: only the deploy survived.
        store.export(&[&process]).unwrap();
        assert!(store.process_definition_by_key(42).is_some());
        // Full lifecycle replay: deploy projects, the deletion removes it.
        store.reset().unwrap();
        store.export(&[&process]).unwrap();
        assert!(store.process_definition_by_key(42).is_some());
        store.export(&[&deletion]).unwrap();
        assert!(store.process_definition_by_key(42).is_none());
    }

    /// #2278 review: the incompatible-schema fallback is followed by a full
    /// journal replay from cursor 0, so it must not carry final-state
    /// tombstones: the replayed deploy projects (a migration target can be
    /// resolved) and the replayed deletion then removes it.
    #[test]
    fn incompatible_schema_fallback_does_not_carry_tombstones() {
        use nanobpmn_engine_core::DeletedResourceKind as K;
        let path = super::writability_tests::scratch_db();
        let process = deployed_event(42, "<x/>");
        let deletion = Event::ResourceDeleted {
            resource_key: 42,
            kind: K::Process,
            delete_history: false,
        };
        {
            // A legacy store that already projected deploy -> deletion: its
            // tombstone is present, and its `jobs` table cannot be migrated
            // additively (the incompatible-schema fallback fires).
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE meta (k TEXT PRIMARY KEY, v INTEGER NOT NULL);
                 INSERT INTO meta (k, v) VALUES ('schema_fingerprint', 1);
                 INSERT INTO meta (k, v) VALUES ('exported_position', 2);
                 CREATE TABLE jobs (key INTEGER PRIMARY KEY, job_type TEXT NOT NULL);
                 INSERT INTO jobs (key, job_type) VALUES (1, 'stale');
                 CREATE TABLE deleted_resources (resource_key INTEGER PRIMARY KEY);
                 INSERT INTO deleted_resources (resource_key) VALUES (42);",
            )
            .unwrap();
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        assert_eq!(store.exported_position(), 0, "fallback rebuilt the store");
        store.export(&[&process]).unwrap();
        assert!(store.process_definition_by_key(42).is_some());
        store.export(&[&deletion]).unwrap();
        assert!(store.process_definition_by_key(42).is_none());
    }

    /// #2278 review: upgrading a pre-tombstone store that already projected
    /// deploy -> deletion -> stale deploy removes the resurrected row during
    /// the engine-snapshot backfill, not only records the tombstone.
    #[test]
    fn upgrade_backfill_removes_resurrected_deleted_rows() {
        use nanobpmn_engine_core::DeletedResourceKind as K;
        let store = ReadStore::open(None).unwrap();
        let process = deployed_event(42, "<x/>");
        store.export(&[&process]).unwrap();
        // Legacy (v29) behaviour: the stale row is present, no tombstone.
        {
            let conn = store.conn.lock().unwrap();
            conn.execute("DELETE FROM deleted_resources", []).unwrap();
            conn.execute(
                "UPDATE meta SET v = ?1 WHERE k = 'schema_version'",
                rusqlite::params![super::DELETION_TOMBSTONES_SCHEMA_VERSION - 1],
            )
            .unwrap();
            ReadStore::ensure_schema_on(&conn).unwrap();
        }
        assert!(store.process_definition_by_key(42).is_some());
        let mut state = nanobpmn_engine_core::State::default();
        state.deleted_resources.insert(42, K::Process);
        // The pre-replay backfill must NOT remove it: the pending journal
        // suffix may still read the row (e.g. a migration target).
        store.backfill_retained_definition_versions(&state).unwrap();
        assert!(store.process_definition_by_key(42).is_some());
        assert!(store.reconcile_engine_deletions(&state).unwrap());
        assert!(store.process_definition_by_key(42).is_none());
        assert!(!store.reconcile_engine_deletions(&state).unwrap());
        store.export(&[&process]).unwrap();
        assert!(store.process_definition_by_key(42).is_none());
    }

    /// #2278: a reseed from an engine snapshot that already holds the
    /// deletion (the `ResourceDeleted` record compacted away) carries the
    /// engine's tombstones, so a stale deploy copy replayed afterwards is
    /// still ignored.
    #[test]
    fn engine_reseed_carries_deletion_tombstones() {
        use nanobpmn_engine_core::{Command, DeletedResourceKind as K, Engine};
        let mut engine = Engine::new();
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let deployed = engine.apply_command(Command::DeployProcess(def)).unwrap();
        let key = deployed
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        engine.install_deployment(&[Event::ResourceDeleted {
            resource_key: key,
            kind: K::Process,
            delete_history: false,
        }]);
        assert!(engine.state().deleted_resources.contains_key(&key));
        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(engine.state()).unwrap();
        let stale: Vec<&Event> = deployed.iter().filter(|e| e.is_deployment()).collect();
        store.export(&stale).unwrap();
        assert!(store.process_definition_by_key(key).is_none());
    }

    /// #1954 review: deleting the latest DRG version restores the previous
    /// one (and its decisions) as the latest rows, exactly as the engine's
    /// `apply_resource_deleted` does; deleting the last version leaves none.
    #[test]
    fn deleting_the_latest_drg_restores_the_previous_version() {
        use nanobpmn_engine_core::DeletedResourceKind as K;
        let store = ReadStore::open(None).unwrap();
        let drg = |key, version| Event::DecisionRequirementsDeployed {
            deployment_key: 1,
            decision_requirements_key: key,
            version,
            drg: nanobpmn_engine_core::dmn::DecisionRequirementsGraph {
                id: "drg".into(),
                name: format!("DRG v{version}"),
                namespace: String::new(),
                decisions: Vec::new(),
                xml: format!("<v{version}/>"),
            },
        };
        let decision = |drg_key, key, version| Event::DecisionDeployed {
            deployment_key: 1,
            decision_requirements_key: drg_key,
            decision_key: key,
            decision_id: "d".into(),
            decision_name: format!("D v{version}"),
            version,
        };
        store
            .export(&[
                &drg(10, 1),
                &decision(10, 11, 1),
                &drg(20, 2),
                &decision(20, 21, 2),
            ])
            .unwrap();
        assert_eq!(store.decision_requirements()[0].drg_key, 20);
        assert_eq!(store.decision_definitions()[0].decision_key, 21);

        let deleted = |key| Event::ResourceDeleted {
            resource_key: key,
            kind: K::DecisionRequirements,
            delete_history: false,
        };
        store.export(&[&deleted(20)]).unwrap();
        let drgs = store.decision_requirements();
        assert_eq!(drgs.len(), 1);
        assert_eq!((drgs[0].drg_key, drgs[0].version), (10, 1));
        assert_eq!(drgs[0].xml, "<v1/>");
        let decisions = store.decision_definitions();
        assert_eq!(decisions.len(), 1);
        assert_eq!((decisions[0].decision_key, decisions[0].version), (11, 1));
        assert_eq!(decisions[0].decision_requirements_key, 10);
        assert_eq!(decisions[0].decision_requirements_version, 1);
        assert!(store.decision_requirements_by_key(20).is_none());
        assert!(store.decision_definition_by_key(21).is_none());

        // Deleting a non-latest version never disturbs the latest row.
        store
            .export(&[&drg(30, 3), &decision(30, 31, 3), &deleted(10)])
            .unwrap();
        assert_eq!(store.decision_requirements()[0].drg_key, 30);
        assert_eq!(store.decision_definitions()[0].decision_key, 31);

        store.export(&[&deleted(30)]).unwrap();
        assert!(store.decision_requirements().is_empty());
        assert!(store.decision_definitions().is_empty());
    }

    /// A pre-v29 store held only latest-by-id DRG rows; the migration backfills
    /// them into the version tables, so a v2 deployed after the upgrade and
    /// then deleted restores that legacy v1 rather than leaving no DRG.
    #[test]
    fn backfilled_legacy_drg_is_restored_after_deleting_its_successor() {
        use nanobpmn_engine_core::DeletedResourceKind as K;
        let store = ReadStore::open(None).unwrap();
        let drg = |key, version| Event::DecisionRequirementsDeployed {
            deployment_key: 1,
            decision_requirements_key: key,
            version,
            drg: nanobpmn_engine_core::dmn::DecisionRequirementsGraph {
                id: "drg".into(),
                name: "DRG".into(),
                namespace: String::new(),
                decisions: Vec::new(),
                xml: String::new(),
            },
        };
        store.export(&[&drg(10, 1)]).unwrap();
        {
            // Simulate the legacy store: no version rows yet.
            let conn = store.conn.lock().unwrap();
            conn.execute("DELETE FROM decision_requirements_versions", [])
                .unwrap();
            super::backfill_decision_versions(&conn).unwrap();
            super::backfill_decision_versions(&conn).unwrap();
        }
        store
            .export(&[
                &drg(20, 2),
                &Event::ResourceDeleted {
                    resource_key: 20,
                    kind: K::DecisionRequirements,
                    delete_history: false,
                },
            ])
            .unwrap();
        let drgs = store.decision_requirements();
        assert_eq!(drgs.len(), 1);
        assert_eq!(drgs[0].drg_key, 10);
    }

    /// #1954 upgrade boundary: migrating a pre-v29 store flags an additive
    /// version backfill from the engine snapshot (the only source of an older
    /// retained DRG version); the backfill clears the flag, and so does a
    /// reseed's schema rebuild.
    #[test]
    fn migrating_across_decision_versions_flags_a_version_backfill() {
        let store = ReadStore::open(None).unwrap();
        assert!(!store.definition_versions_backfill_pending().unwrap());
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE meta SET v = ?1 WHERE k = 'schema_version'",
                rusqlite::params![super::DECISION_VERSIONS_SCHEMA_VERSION - 1],
            )
            .unwrap();
            ReadStore::ensure_schema_on(&conn).unwrap();
        }
        assert!(store.definition_versions_backfill_pending().unwrap());
        let state = nanobpmn_engine_core::State::default();
        assert!(store.backfill_retained_definition_versions(&state).unwrap());
        assert!(!store.definition_versions_backfill_pending().unwrap());
        assert!(!store.backfill_retained_definition_versions(&state).unwrap());
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE meta SET v = ?1 WHERE k = 'schema_version'",
                rusqlite::params![super::DECISION_VERSIONS_SCHEMA_VERSION - 1],
            )
            .unwrap();
            ReadStore::ensure_schema_on(&conn).unwrap();
        }
        store.reset_for_reseed().unwrap();
        assert!(!store.definition_versions_backfill_pending().unwrap());
        // A store already at the current version is never flagged.
        {
            let conn = store.conn.lock().unwrap();
            ReadStore::ensure_schema_on(&conn).unwrap();
        }
        assert!(!store.definition_versions_backfill_pending().unwrap());
    }

    #[test]
    fn projects_definition_suspension_and_resumption() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deployed_event(42, "")]).unwrap();
        let suspended = |store: &ReadStore| store.process_definition_by_key(42).unwrap().suspended;
        assert!(!suspended(&store));
        store
            .export(&[&Event::ProcessDefinitionSuspensionChanged {
                process_definition_key: 42,
                suspended: true,
                revision: 1,
            }])
            .unwrap();
        assert!(suspended(&store));
        assert!(store.process_definitions()[0].suspended);
        store
            .export(&[&Event::ProcessDefinitionSuspensionChanged {
                process_definition_key: 42,
                suspended: false,
                revision: 2,
            }])
            .unwrap();
        assert!(!suspended(&store));
    }

    /// Replaying an older transition at its ORIGINAL position (an
    /// overlapping-prefix replay) must not reverse a newer one — in either
    /// direction.
    #[test]
    fn overlapping_replay_of_older_transition_never_reverses_newer_one() {
        use super::read_surface_tests::{apply_at, replay_at};
        for first in [true, false] {
            let store = ReadStore::open(None).unwrap();
            store.export(&[&deployed_event(42, "")]).unwrap();
            // Pre-revision (legacy) records: the position guard decides.
            let change = |s| Event::ProcessDefinitionSuspensionChanged {
                process_definition_key: 42,
                suspended: s,
                revision: 0,
            };
            let p1 = apply_at(&store, &change(first), 1);
            apply_at(&store, &change(!first), 2);
            replay_at(&store, &change(first), p1, 3);
            assert_eq!(
                store.process_definition_by_key(42).unwrap().suspended,
                !first,
                "replayed older transition reversed the newer state"
            );
        }
    }

    /// Revisioned transitions delivered in ANY order (each at a fresh, later
    /// position — a reordered peer delivery or a re-seed) converge on the
    /// newest revision's state, and a legacy record never undoes one (#2177).
    #[test]
    fn revisioned_transitions_converge_regardless_of_delivery_order() {
        let change = |s, revision| Event::ProcessDefinitionSuspensionChanged {
            process_definition_key: 42,
            suspended: s,
            revision,
        };
        let transitions = [change(true, 1), change(false, 2), change(true, 3)];
        let orders: [[usize; 3]; 6] = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        for order in orders {
            let store = ReadStore::open(None).unwrap();
            store.export(&[&deployed_event(42, "")]).unwrap();
            for i in order {
                store.export(&[&transitions[i]]).unwrap();
            }
            store.export(&[&change(false, 0)]).unwrap();
            assert!(
                store.process_definition_by_key(42).unwrap().suspended,
                "{order:?}"
            );
        }
    }

    /// A live transition that reaches the projection BEFORE its definition's
    /// `ProcessDeployed` (it overtook a peer's startup seed) is retained and
    /// merged on deployment; a stale older seed transition afterwards never
    /// undoes it — in both directions, revisioned and legacy (#2177).
    #[test]
    fn suspension_before_deployment_survives_deployment_and_stale_seed() {
        let change = |s, revision| Event::ProcessDefinitionSuspensionChanged {
            process_definition_key: 42,
            suspended: s,
            revision,
        };
        for want in [true, false] {
            let store = ReadStore::open(None).unwrap();
            // The newer transition arrives first, then an older one, both
            // before the deployment.
            store.export(&[&change(want, 2)]).unwrap();
            store.export(&[&change(!want, 1)]).unwrap();
            store.export(&[&deployed_event(42, "")]).unwrap();
            assert_eq!(
                store.process_definition_by_key(42).unwrap().suspended,
                want,
                "pending suspension lost on deployment"
            );
            // The stale seed (older revision, or a legacy record) arrives last.
            store.export(&[&change(!want, 1)]).unwrap();
            store.export(&[&change(!want, 0)]).unwrap();
            assert_eq!(
                store.process_definition_by_key(42).unwrap().suspended,
                want,
                "stale seed reversed the newer suspension"
            );
            // A re-delivered deployment re-applies nothing stale.
            store.export(&[&deployed_event(42, "")]).unwrap();
            assert_eq!(store.process_definition_by_key(42).unwrap().suspended, want);
        }
        // Legacy (revision 0) record before deployment: retained too.
        let store = ReadStore::open(None).unwrap();
        store.export(&[&change(true, 0)]).unwrap();
        store.export(&[&deployed_event(42, "")]).unwrap();
        assert!(store.process_definition_by_key(42).unwrap().suspended);
    }

    #[test]
    fn programmatic_definition_has_empty_xml() {
        let store = ReadStore::open(None).unwrap();
        let event = deployed_event(7, "");
        store.export(&[&event]).unwrap();
        // Present but empty — the handler maps this to a 204, not a 404.
        assert_eq!(store.process_definition_xml(7).as_deref(), Some(""));
    }

    #[test]
    fn redeploy_retains_every_version_xml_by_key() {
        let store = ReadStore::open(None).unwrap();
        // Deploy v1 (key 6) then a new version v2 (key 297) of the same process id.
        let v1 = deployed_event_versioned("p", 6, 1, "<xml>v1</xml>");
        let v2 = deployed_event_versioned("p", 297, 2, "<xml>v2</xml>");
        store.export(&[&v1]).unwrap();
        store.export(&[&v2]).unwrap();

        // Both versions' XML remain servable by key: an older-version instance's
        // Explorer diagram survives a redeploy (the bug this fixes).
        assert_eq!(
            store.process_definition_xml(6).as_deref(),
            Some("<xml>v1</xml>")
        );
        assert_eq!(
            store.process_definition_xml(297).as_deref(),
            Some("<xml>v2</xml>")
        );

        // Search now surfaces every version (Camunda parity), with `is_latest`
        // marking the highest version per id.
        let mut defs = store.process_definitions();
        defs.sort_by_key(|d| d.version);
        assert_eq!(defs.len(), 2);
        assert_eq!(defs[0].version, 1);
        assert_eq!(defs[0].key, 6);
        assert!(!defs[0].is_latest);
        assert_eq!(defs[1].version, 2);
        assert_eq!(defs[1].key, 297);
        assert!(defs[1].is_latest);

        // Get-by-key resolves any version, including the superseded one.
        let v1_row = store.process_definition_by_key(6).expect("v1 by key");
        assert_eq!(v1_row.version, 1);
        assert!(!v1_row.is_latest);
        assert!(store.process_definition_by_key(999).is_none());
    }

    #[test]
    fn seed_from_engine_state_projects_every_retained_version() {
        use nanobpmn_engine_core::{DeployedProcess, State};

        // A below-compaction-floor recovery rebuilds the read model from the live
        // engine snapshot. `State::process_versions` retains EVERY deployed
        // version; the projection must surface all of them (not just the
        // latest-by-id index in `state.processes`), or a superseded definition
        // would silently vanish from search / get-by-key after recovery.
        let mk = |key: u64, version: i32, xml: &str| {
            let mut def: ProcessDefinition = ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap();
            def.xml = xml.to_string();
            DeployedProcess {
                key,
                version,
                deployment_key: 0,
                definition: def,
            }
        };

        let mut state = State::default();
        let v1 = mk(6, 1, "<xml>v1</xml>");
        let v2 = mk(297, 2, "<xml>v2</xml>");
        state.process_versions.insert(6, v1.clone());
        state.process_versions.insert(297, v2.clone());
        // `processes` is the latest-by-id index — v2 only. If the projection read
        // this instead of `process_versions`, v1 would be dropped.
        state.processes.insert("p".to_string(), v2.clone());

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(&state).unwrap();

        let mut defs = store.process_definitions();
        defs.sort_by_key(|d| d.version);
        assert_eq!(defs.len(), 2, "both retained versions must be projected");
        assert_eq!(
            (defs[0].version, defs[0].key, defs[0].is_latest),
            (1, 6, false)
        );
        assert_eq!(
            (defs[1].version, defs[1].key, defs[1].is_latest),
            (2, 297, true)
        );
        // The superseded version resolves by key after recovery.
        assert_eq!(
            store.process_definition_xml(6).as_deref(),
            Some("<xml>v1</xml>")
        );
        assert_eq!(
            store.process_definition_by_key(6).map(|d| d.version),
            Some(1)
        );
    }

    /// #1954 review: deleting the only definition with `deleteHistory: false`
    /// keeps its ended instances' history. A below-compaction-floor reseed
    /// from engine state must project their pinned definition identity (from
    /// the deletion archive), never degrade it to key `-1` / version `0`.
    #[test]
    fn seed_from_engine_state_keeps_definition_identity_of_deleted_definitions() {
        use nanobpmn_engine_core::{Command, Engine};

        let mut engine = Engine::new();
        let def: ProcessDefinition = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        let def_key = engine.state().processes["p"].key;
        let created = engine.apply_command(Command::create_instance("p")).unwrap();
        let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
        engine
            .apply_command(Command::DeleteResource {
                resource_key: def_key,
                distributed: None,
                attempt: 0,
                delete_history: false,
            })
            .unwrap();
        assert!(engine.state().processes.is_empty());
        assert!(
            engine.state().instances.contains_key(&instance_key),
            "the ended instance's history is retained"
        );

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(engine.state()).unwrap();
        let row = store.process_instance(instance_key).expect("retained row");
        assert_eq!(row.process_definition_key, def_key.to_string());
        assert_eq!(row.version, 1);
    }

    /// #1954 review: a snapshot reseed must project every retained form and
    /// generic-resource version, not just the latest, so deleting v2 after a
    /// reseed leaves the surviving v1 resolvable (both kinds).
    #[test]
    fn reseed_then_delete_latest_keeps_older_form_and_resource_versions() {
        use nanobpmn_engine_core::{Command, Engine, FormResource, GenericResource};

        let form = |v: &str| FormResource {
            id: "f".to_string(),
            resource_name: "f.form".to_string(),
            schema: format!(r#"{{"id":"f","v":"{v}"}}"#),
            version_tag: None,
        };
        let res = |v: &str| GenericResource {
            resource_id: "r.txt".to_string(),
            resource_name: "r.txt".to_string(),
            content: v.to_string(),
            version_tag: None,
        };
        let mut engine = Engine::new();
        for v in ["1", "2"] {
            engine
                .apply_command(Command::DeployForms(vec![form(v)]))
                .unwrap();
            engine
                .apply_command(Command::DeployGenericResources(vec![res(v)]))
                .unwrap();
        }
        let (f2, r2) = (
            engine.state().forms["f"].key,
            engine.state().resources["r.txt"].key,
        );
        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(engine.state()).unwrap();
        for k in [f2, r2] {
            let evs = engine
                .apply_command(Command::DeleteResource {
                    resource_key: k,
                    distributed: None,
                    attempt: 0,
                    delete_history: false,
                })
                .unwrap();
            store.export(&evs.iter().collect::<Vec<_>>()).unwrap();
        }
        let f = store.form_by_id("f").expect("form v1 survives");
        assert_eq!(f.version, 1);
        let r = store
            .resources_meta()
            .into_iter()
            .find(|r| r.resource_id == "r.txt")
            .expect("resource v1 survives");
        assert_eq!(r.version, 1);
    }

    #[test]
    fn seed_from_engine_state_carries_resource_deployment_key() {
        use nanobpmn_engine_core::{DeployedResource, State};

        let mk = |key, deployment_key| DeployedResource {
            key,
            version: 1,
            resource_id: format!("r{key}.txt"),
            resource_name: format!("r{key}.txt"),
            content: "c".to_string(),
            deployment_key,
            version_tag: None,
        };
        let mut state = State::default();
        state.resources.insert("r7.txt".to_string(), mk(7, 99));
        state.resources.insert("r8.txt".to_string(), mk(8, 0));

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(&state).unwrap();
        assert_eq!(
            store.resource_by_key_meta(7).unwrap().deployment_key,
            Some(99)
        );
        assert_eq!(store.resource_by_key_meta(8).unwrap().deployment_key, None);

        // A legacy (0) snapshot value must not clobber a known key.
        state.resources.insert("r7.txt".to_string(), mk(7, 0));
        store.seed_from_engine_state(&state).unwrap();
        assert_eq!(
            store.resource_by_key_meta(7).unwrap().deployment_key,
            Some(99)
        );
    }

    #[test]
    fn seed_from_engine_state_falls_back_to_latest_index_for_legacy_snapshots() {
        use nanobpmn_engine_core::{DeployedProcess, State};

        // A pre-retention snapshot deserializes `process_versions` empty
        // (`serde(default)`); the projection must fall back to the latest-by-id
        // index so the latest definition still recovers.
        let mut def: ProcessDefinition = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        def.xml = "<xml>latest</xml>".to_string();

        let mut state = State::default();
        state.processes.insert(
            "p".to_string(),
            DeployedProcess {
                key: 42,
                version: 3,
                deployment_key: 0,
                definition: def,
            },
        );
        assert!(state.process_versions.is_empty());

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(&state).unwrap();

        let defs = store.process_definitions();
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].key, 42);
        assert_eq!(defs[0].version, 3);
        assert!(defs[0].is_latest);
        assert_eq!(
            store.process_definition_xml(42).as_deref(),
            Some("<xml>latest</xml>")
        );
    }

    /// Defect-class guard (#1346 review): `seed_from_engine_state` must seed the
    /// replay-identity floor from the NEWEST engine-carried instant the snapshot
    /// has for the job — `max(created_at, activated_at)` — not creation alone.
    /// A job snapshotted while ACTIVATED carries its current activation instant
    /// in `Job::activated_at`; seeding only from creation leaves the floor below
    /// it, so the journal tail's replayed `JobActivated` (`activated_at` ABOVE
    /// the creation-seeded floor) would re-apply the transition over the
    /// already-seeded Activated row — and over a row that has since returned to
    /// `Created` it would restore stale worker/deadline data. With the floor at
    /// the activation instant, the replayed activation lands at
    /// `at == prior_floor`. The seeded row is still `fresh` (`last_update_ms ==
    /// created_at_ms`), so the gate APPLIES that replay — a no-op only because
    /// the replayed worker/deadline equal the seeded values (value-idempotence).
    /// The genuinely-HELD case is a returned-to-`Created` row whose
    /// `last_update_ms` has advanced past `created_at_ms` (non-fresh); see
    /// `replayed_activation_is_held_on_a_non_fresh_row`.
    #[test]
    fn seed_from_engine_state_seeds_the_replay_floor_from_the_max_job_instant() {
        use nanobpmn_engine_core::{Job, JobKind, ProcessInstance, State};

        let mut state = State::default();
        let mut inst = ProcessInstance {
            start_message_key: None,
            key: 7_700,
            process_id: "p".to_string(),
            process_definition_key: 0,
            state: nanobpmn_engine_core::ProcessInstanceState::Active,
            terminated_epoch: 0,
            suspended_at: None,
            created_at: 50,
            tags: Vec::new(),
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
            active: Default::default(),
            scopes: Default::default(),
            variables: Default::default(),
            join_counts: Default::default(),
            join_flow_arrivals: Default::default(),
            join_instances: Default::default(),
            parked_joins: Default::default(),
            activating: Default::default(),
            gateway_routes: Default::default(),
            races: Default::default(),
            gateway_subscriptions: Default::default(),
            gateway_triggers: Default::default(),
            latched_activations: Default::default(),
            incidents: Vec::new(),
            variables_spilled: false,
            multi_instances: Default::default(),
            adhoc_instances: Default::default(),
            scope_parents: Default::default(),
            scope_variables: Default::default(),
            esp_held_payloads: Default::default(),
            compensable: Default::default(),
            compensation_waits: Default::default(),
            agent_instances: Default::default(),
            agent_history: Default::default(),
            last_root_completed: None,
        };
        inst.active.insert(7_701, "t".to_string());
        state.instances.insert(7_700, inst);
        state.jobs.insert(
            8_700,
            Job {
                key: 8_700,
                instance_key: 7_700,
                element_instance_key: 7_701,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                state: nanobpmn_engine_core::JobState::Activated,
                worker: Some("w1".to_string()),
                deadline: Some(60_000),
                activated_at: Some(200),
                activation_timeout: Some(60_000),
                lease_token: None,
                durable_activation: false,
                activated: true,
                retries: 3,
                priority: 0,
                created_at: 100,
                kind: JobKind::BpmnElement,
                error_message: None,
                error_code: None,
                has_failed_with_retries_left: false,
                settled_tokens: Vec::new(),
                terminal_end: None,
                secret_provenance: Vec::new(),
                retry_backoff_until: None,
            },
        );

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(&state).unwrap();

        let seeded = job_row(&store, 8_700);
        assert_eq!(
            seeded.state,
            nanobpmn_engine_core::JobState::Activated,
            "the seed projects the snapshotted Activated state"
        );
        assert_eq!(
            seeded.last_event_identity_ms, 200,
            "the floor seeds from max(created_at, activated_at), not creation alone"
        );

        // The journal tail then re-delivers the SAME activation. The value is
        // identical to the seeded one, so applying it is value-idempotent; the
        // position-held replay path (#1347) is exercised by
        // `replayed_activation_is_held_on_a_non_fresh_row` below.
        let replayed_activation = Event::JobActivated {
            job_key: 8_700,
            instance_key: 7_700,
            durable: false,
            worker: "w1".to_string(),
            deadline: 60_000,
            activated_at: Some(200),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        apply_at(&store, &replayed_activation, 9_000);
        let after = job_row(&store, 8_700);
        assert_eq!(after.state, nanobpmn_engine_core::JobState::Activated);
        assert_eq!(after.last_event_identity_ms, 200);
    }

    /// Defect-class guard (#1346 adversarial → #1347): a job that left
    /// `Created` and returned (lock expiry / retryable failure) must not be
    /// re-activated by a REPLAY of its earlier activation. The replay re-projects
    /// at the activation's original durable position, which the row already
    /// reflects, so it is held — it must not re-stamp worker/deadline onto the
    /// returned-to-`Created` row.
    #[test]
    fn replayed_activation_is_held_on_a_non_fresh_row() {
        let store = ReadStore::open(None).unwrap();

        // A genuine creation (identity 100) then a genuine activation (identity
        // 200) project the row to Activated with floor 200.
        apply_at(
            &store,
            &Event::JobCreated {
                job_key: 8_800,
                instance_key: 7_800,
                element_instance_key: 7_801,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 100,
                priority: 0,
                retries: 3,
                secret_provenance: Vec::new(),
            },
            100,
        );
        let activation_pos = apply_at(
            &store,
            &Event::JobActivated {
                job_key: 8_800,
                instance_key: 7_800,
                durable: false,
                worker: "w1".to_string(),
                deadline: 60_000,
                activated_at: Some(200),
                fetch_variables: Vec::new(),
                lease_token: None,
            },
            200,
        );
        let activated = job_row(&store, 8_800);
        assert_eq!(activated.state, nanobpmn_engine_core::JobState::Activated);
        assert_eq!(activated.last_event_identity_ms, 200);

        // The job's lock then expires (or it fails retryably) and it returns to
        // `Created`: the engine clears worker/deadline and advances
        // `last_update_ms` PAST `created_at_ms`, marking the row non-fresh.
        // Model that returned-to-`Created` state directly so the gate's
        // `fresh` discriminator reads false.
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE jobs SET state = ?2, worker = NULL, deadline_ms = NULL, \
                 lease_token = NULL, last_update_ms = ?3 WHERE key = ?1",
                rusqlite::params![
                    8_800i64,
                    super::job_state_code(nanobpmn_engine_core::JobState::Created),
                    300i64 // last_update_ms advanced past created_at_ms (100) -> non-fresh
                ],
            )
            .unwrap();
        }
        let returned = job_row(&store, 8_800);
        assert_eq!(returned.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(returned.worker, None);
        assert_eq!(returned.last_update_ms, Some(300));
        assert!(returned.last_update_ms.unwrap() > returned.created_at_ms);

        // The journal tail now REPLAYS the same activation (identity 200 ==
        // floor). On a non-fresh row the gate must HOLD it: the row stays
        // `Created` with cleared worker/deadline, NOT re-stamped to the stale
        // activation's w1/60000.
        replay_at(
            &store,
            &Event::JobActivated {
                job_key: 8_800,
                instance_key: 7_800,
                durable: false,
                worker: "w1".to_string(),
                deadline: 60_000,
                activated_at: Some(200),
                fetch_variables: Vec::new(),
                lease_token: None,
            },
            activation_pos,
            9_000,
        );
        let after = job_row(&store, 8_800);
        assert_eq!(
            after.state,
            nanobpmn_engine_core::JobState::Created,
            "a replayed activation at the floor is HELD on a non-fresh row"
        );
        assert_eq!(
            after.worker, None,
            "the held replay must not re-stamp the stale worker"
        );
        assert_eq!(
            after.deadline_ms, None,
            "the held replay must not re-stamp the stale deadline"
        );
        assert_eq!(after.last_event_identity_ms, 200);
    }

    #[test]
    fn replayed_activation_over_an_absent_job_row_is_a_no_op_not_a_batch_failure() {
        // Defect-class guard (#1346 review, finding #1): this PR newly projects
        // `TaskListenerJobCreated` into a `jobs` row, but on `main` that event
        // was a no-op — so a task-listener job created before the upgrade has NO
        // row (its create predates the projecting code and already sits below
        // `exported_position`, so it is never replayed to create the row). Its
        // surviving `JobActivated` tail then replays against an ABSENT row. The
        // gate's identity lookup must tolerate that: a bare `?` on
        // `QueryReturnedNoRows` would propagate out of `project` and roll back
        // the ENTIRE export batch, wedging the exporter on the first activation
        // after upgrade. The handler must instead be a clean no-op.
        let store = ReadStore::open(None).unwrap();

        // No `JobCreated`/`TaskListenerJobCreated` was projected for this job, so
        // its row is absent. Export a batch whose sole event is the activation.
        let outcome = store
            .export(&[&Event::JobActivated {
                job_key: 9_900,
                instance_key: 7_900,
                durable: false,
                worker: "w".to_string(),
                deadline: 60_000,
                activated_at: Some(200),
                fetch_variables: Vec::new(),
                lease_token: None,
            }])
            .expect("a JobActivated over an absent job row must not error the batch");

        // The batch committed and the absent job stayed absent (exactly as on
        // `main`, where these jobs never appear in the read model).
        assert_eq!(outcome.inflight_delta, 0);
        assert!(
            store.jobs().into_iter().all(|j| j.key != 9_900),
            "the activation over an absent row must not fabricate a job row"
        );

        // A trailing JobLockExpired over the same absent row is likewise inert.
        store
            .export(&[&Event::JobLockExpired {
                job_key: 9_900,
                instance_key: 7_900,
            }])
            .expect("a JobLockExpired over an absent job row must not error the batch");
        assert!(store.jobs().into_iter().all(|j| j.key != 9_900));
    }

    /// Defect-class guard (#1346 review → fixed by #1440): a snapshot CAN now
    /// recover terminal-job timing. The engine drops a job only when its owning
    /// INSTANCE goes terminal (`evict_instance`), so a parallel process can be
    /// snapshotted with a COMPLETED job whose sibling branch is still ACTIVE.
    /// The engine retains the terminal transition's instant and the
    /// last-projected deadline on the job (`Job::terminal_end`, stamped by the
    /// `JobCompleted`/`JobCanceled` reducer from the event's `completed_at` /
    /// `canceled_at`), and seeding that snapshot must recreate the row with
    /// `end_ms`/`last_update_ms` at that instant and the retained deadline —
    /// exactly what the event-driven projection would have written.
    #[test]
    fn seed_from_engine_state_recovers_terminal_job_timing() {
        use nanobpmn_engine_core::{Job, JobKind, JobTerminalEnd, ProcessInstance, State};

        let mut state = State::default();
        // A still-ACTIVE owning instance (a parallel branch is still running)…
        let mut inst = ProcessInstance {
            start_message_key: None,
            key: 7_600,
            process_id: "p".to_string(),
            process_definition_key: 0,
            state: nanobpmn_engine_core::ProcessInstanceState::Active,
            terminated_epoch: 0,
            suspended_at: None,
            created_at: 50,
            tags: Vec::new(),
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
            active: Default::default(),
            scopes: Default::default(),
            variables: Default::default(),
            join_counts: Default::default(),
            join_flow_arrivals: Default::default(),
            join_instances: Default::default(),
            parked_joins: Default::default(),
            activating: Default::default(),
            gateway_routes: Default::default(),
            races: Default::default(),
            gateway_subscriptions: Default::default(),
            gateway_triggers: Default::default(),
            latched_activations: Default::default(),
            incidents: Vec::new(),
            variables_spilled: false,
            multi_instances: Default::default(),
            adhoc_instances: Default::default(),
            scope_parents: Default::default(),
            scope_variables: Default::default(),
            esp_held_payloads: Default::default(),
            compensable: Default::default(),
            compensation_waits: Default::default(),
            agent_instances: Default::default(),
            agent_history: Default::default(),
            last_root_completed: None,
        };
        inst.active.insert(7_601, "t".to_string());
        state.instances.insert(7_600, inst);
        // …holding a COMPLETED job (engine kept it: `JobCompleted` only flips
        // `state`; eviction happens with the instance, which is still active).
        // The live `deadline`/`activated_at` were cleared on completion, but the
        // engine retained the terminal instant and the last-projected deadline.
        state.jobs.insert(
            8_600,
            Job {
                key: 8_600,
                instance_key: 7_600,
                element_instance_key: 7_601,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                state: nanobpmn_engine_core::JobState::Completed,
                worker: None,
                deadline: None,
                activated_at: None,
                activation_timeout: None,
                lease_token: None,
                durable_activation: false,
                activated: false,
                retries: 3,
                priority: 0,
                created_at: 100,
                kind: JobKind::BpmnElement,
                error_message: None,
                error_code: None,
                has_failed_with_retries_left: false,
                settled_tokens: Vec::new(),
                terminal_end: Some(JobTerminalEnd {
                    at: 600,
                    deadline: Some(70_000),
                }),
                secret_provenance: Vec::new(),
                retry_backoff_until: None,
            },
        );

        // A legacy (`created_at == 0`, pre-field snapshot) job that went
        // terminal after the upgrade: its unknown creation must fall back to
        // the retained terminal instant, never to the (later) reseed time, or
        // `creationTime > endTime`.
        let mut legacy = state.jobs.get(&8_600).unwrap().clone();
        legacy.key = 8_601;
        legacy.created_at = 0;
        state.jobs.insert(8_601, legacy);

        // A GENUINE creation recorded after the terminal instant (backward
        // clock adjustment, #1494): bounded by the terminal instant under the
        // single backward-clock policy shared with the event projection.
        let mut backward = state.jobs.get(&8_600).unwrap().clone();
        backward.key = 8_602;
        backward.created_at = 900;
        state.jobs.insert(8_602, backward);

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(&state).unwrap();

        let backward = job_row(&store, 8_602);
        assert_eq!(backward.end_ms, Some(600));
        assert_eq!(
            backward.created_at_ms, 600,
            "a backward-clock creation is bounded by endTime on reseed"
        );

        // The event-driven projection applies the SAME policy (#1494).
        let projected = ReadStore::open(None).unwrap();
        apply_at(
            &projected,
            &Event::JobCreated {
                job_key: 8_602,
                instance_key: 7_600,
                element_instance_key: 7_601,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 900,
                priority: 0,
                retries: 3,
                secret_provenance: Vec::new(),
            },
            900,
        );
        apply_at(
            &projected,
            &Event::JobCompleted {
                job_key: 8_602,
                instance_key: 7_600,
                created_at: 900,
                job_type: "worker".to_string(),
                worker: None,
                completed_at: 600,
                deadline: Some(70_000),
            },
            950,
        );
        let projected = job_row(&projected, 8_602);
        assert_eq!(
            (
                projected.created_at_ms,
                projected.end_ms,
                projected.last_update_ms
            ),
            (
                backward.created_at_ms,
                backward.end_ms,
                backward.last_update_ms
            ),
            "event projection and reseed agree on a backward clock"
        );

        let legacy = job_row(&store, 8_601);
        assert_eq!(legacy.end_ms, Some(600));
        assert_eq!(
            legacy.created_at_ms, 600,
            "unknown creation falls back to the terminal instant, not the reseed time"
        );
        assert_eq!(legacy.last_update_ms, Some(600));

        let seeded = job_row(&store, 8_600);
        assert_eq!(
            seeded.state,
            nanobpmn_engine_core::JobState::Completed,
            "the seed projects the snapshotted terminal state"
        );
        assert_eq!(
            seeded.end_ms,
            Some(600),
            "the retained terminal instant recovers endTime"
        );
        assert_eq!(
            seeded.last_update_ms,
            Some(600),
            "lastUpdateTime recovers to the terminal instant, not creation"
        );
        assert_eq!(
            seeded.deadline_ms,
            Some(70_000),
            "the retained terminal deadline recovers (Camunda keeps it on a completed job)"
        );
    }

    /// Defect-class guard (#1440) over the whole durability path, not a
    /// hand-built `State`: drive a REAL engine to one COMPLETED and one
    /// CANCELED job of a still-active parallel instance, then rebuild the read
    /// model two ways — (a) event-driven, projecting the journal with each
    /// batch observed at its command instant, and (b) a compaction-floor
    /// reseed from the engine snapshot after a serialize → deserialize →
    /// `Engine::from_snapshot` recovery (and from a journal-replayed engine,
    /// the crash/restart / follower path). Every terminal job's timing columns
    /// must be identical across both — the reseed may not lose what the event
    /// projection would have written.
    #[test]
    fn seed_from_engine_snapshot_matches_event_projection_for_terminal_jobs() {
        use nanobpmn_engine_core::{Command, Engine, EngineSnapshot, ProcessBuilder};

        let def = ProcessBuilder::new("terminal-seed")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("a", "ja")
            .service_task("b", "jb")
            .service_task("c", "jc")
            .parallel_gateway("join")
            .end_event("done")
            .connect("start", "fork")
            .connect("fork", "a")
            .connect("fork", "b")
            .connect("fork", "c")
            .connect("a", "join")
            .connect("b", "join")
            .connect("c", "join")
            .connect("join", "done")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut batches: Vec<(Vec<Event>, u64)> = Vec::new();
        let mut run = |engine: &mut Engine, cmd: Command, now: u64| {
            let events = engine.apply_command_at(cmd, now).unwrap();
            batches.push((events.clone(), now));
            events
        };
        run(&mut engine, Command::DeployProcess(def), 1_000);
        let inst = run(
            &mut engine,
            Command::create_instance("terminal-seed"),
            2_000,
        )
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
        let key_of = |engine: &Engine, ty: &str| {
            engine
                .state()
                .jobs
                .values()
                .find(|j| j.job_type == ty)
                .unwrap()
                .key
        };
        let (ja, jb) = (key_of(&engine, "ja"), key_of(&engine, "jb"));
        // DURABLE (leased) activations (#1440): the lock is journaled, so the
        // terminal deadline is replicated and identical on every replica — the
        // only case this PR carries a terminal deadline for. A leader-local
        // (soft) activation records NO terminal deadline (see
        // `a_soft_terminal_job_recovers_no_deadline`).
        let lease = |with_lease| nanobpmn_engine_core::JobActivationOptions {
            fetch_variables: Vec::new(),
            with_lease,
        };
        run(
            &mut engine,
            Command::activate_jobs_by_key(vec![ja], "w", 60_000, 3_000, lease(true)),
            3_000,
        );
        run(
            &mut engine,
            Command::activate_jobs_by_key(vec![jb], "w", 40_000, 3_500, lease(true)),
            3_500,
        );
        // A leased completion must echo the activation's lease token (#1181).
        let ja_lease = engine.state().jobs.get(&ja).unwrap().lease_token.clone();
        run(
            &mut engine,
            Command::complete_job(ja).with_lease_token(ja_lease),
            5_000,
        );
        let b_eik = engine.state().jobs.get(&jb).unwrap().element_instance_key;
        run(
            &mut engine,
            Command::modify_instance(inst, vec![], vec![b_eik]),
            7_000,
        );

        // (a) Event-driven projection, under every export shape: batches
        // observed at their command instant AND exported later than it (the
        // terminal projectors must use the event's instant, not the batch
        // time), and with/without `JobActivated` exported (a durable lease is
        // journaled, but the terminal deadline must reach the projection via
        // the terminal event regardless of export shape).
        let mut projections = Vec::new();
        for (lag, soft) in [(0, false), (4_000, false), (0, true), (4_000, true)] {
            let projected = ReadStore::open(None).unwrap();
            for (events, now) in &batches {
                for e in events {
                    if soft && matches!(e, Event::JobActivated { .. }) {
                        continue;
                    }
                    super::read_surface_tests::apply_at(&projected, e, *now + lag);
                }
            }
            projections.push((format!("lag={lag} soft={soft}"), projected));
        }

        // (b) Snapshot recovery, from the live engine and from a replayed one
        // (including a follower whose journal omits the activations).
        let journal: Vec<Event> = batches.iter().flat_map(|(e, _)| e.clone()).collect();
        let soft_journal: Vec<Event> = journal
            .iter()
            .filter(|e| !matches!(e, Event::JobActivated { .. }))
            .cloned()
            .collect();
        for (path, source) in [
            ("live", engine.snapshot()),
            ("replayed", Engine::replay(journal).snapshot()),
            ("soft-replayed", Engine::replay(soft_journal).snapshot()),
        ] {
            let bytes = serde_json::to_vec(&source).unwrap();
            let decoded: EngineSnapshot = serde_json::from_slice(&bytes).unwrap();
            let recovered = Engine::from_snapshot(decoded);
            let seeded = ReadStore::open(None).unwrap();
            seeded.seed_from_engine_state(recovered.state()).unwrap();

            for ((key, end, deadline), (shape, projected)) in
                [(ja, 5_000, 63_000), (jb, 7_000, 43_500)]
                    .into_iter()
                    .flat_map(|j| projections.iter().map(move |p| (j, p)))
            {
                let path = format!("{path} vs {shape}");
                let want = super::read_surface_tests::job_row(projected, key);
                let got = super::read_surface_tests::job_row(&seeded, key);
                assert_eq!(
                    want.deadline_ms,
                    Some(deadline),
                    "{path}: projected deadline"
                );
                assert_eq!(got.state, want.state, "{path}: job {key} state");
                assert_eq!(want.end_ms, Some(end), "{path}: projected endTime");
                assert_eq!(got.end_ms, want.end_ms, "{path}: job {key} endTime");
                assert_eq!(
                    got.last_update_ms, want.last_update_ms,
                    "{path}: job {key} lastUpdateTime"
                );
                assert_eq!(
                    got.deadline_ms, want.deadline_ms,
                    "{path}: job {key} retained deadline"
                );
            }
        }
    }

    /// DOCUMENTED behaviour (#1440, follow-up #963): a leader-local (soft)
    /// activation is unreplicated by design (ADR 0002), so its deadline is
    /// replica-local. The engine therefore records NO terminal deadline for a
    /// soft job (`Job::terminal_end.deadline == None`), and a snapshot reseed
    /// seeds `deadline_ms = NULL` — matching the event-driven projection of a
    /// follower that never saw the soft activation. Making terminal metadata
    /// authoritative for soft jobs is the architectural follow-up in #963; this
    /// pins the documented absence so a regression re-introducing replica-local
    /// stamping is caught.
    #[test]
    fn a_soft_terminal_job_recovers_no_deadline() {
        use nanobpmn_engine_core::{Command, Engine, EngineSnapshot, ProcessBuilder};

        let def = ProcessBuilder::new("soft-terminal-seed")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("a", "ja")
            .service_task("c", "jc")
            .parallel_gateway("join")
            .end_event("done")
            .connect("start", "fork")
            .connect("fork", "a")
            .connect("fork", "c")
            .connect("a", "join")
            .connect("c", "join")
            .connect("join", "done")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine
            .apply_command(Command::SetLenientCompletion { lenient: true })
            .unwrap();
        engine
            .apply_command_at(Command::DeployProcess(def), 1_000)
            .unwrap();
        engine
            .apply_command_at(Command::create_instance("soft-terminal-seed"), 2_000)
            .unwrap();
        // Soft activation (`with_lease: false`): leader-local, never journaled.
        engine
            .apply_command_at(Command::activate_jobs("ja", "w", 1, 60_000, 3_000), 3_000)
            .unwrap();
        let ja = engine
            .state()
            .jobs
            .values()
            .find(|j| j.job_type == "ja")
            .unwrap()
            .key;
        assert_eq!(
            engine.job(ja).unwrap().lease_token,
            None,
            "soft = unleashed"
        );
        engine
            .apply_command_at(Command::complete_job(ja), 5_000)
            .unwrap();

        // The engine retains the terminal instant but NO deadline.
        let terminal_end = engine.job(ja).unwrap().terminal_end.unwrap();
        assert_eq!(terminal_end.at, 5_000);
        assert_eq!(terminal_end.deadline, None, "soft job records no deadline");

        // A snapshot reseed recovers the instant and a NULL deadline.
        let bytes = serde_json::to_vec(&engine.snapshot()).unwrap();
        let decoded: EngineSnapshot = serde_json::from_slice(&bytes).unwrap();
        let recovered = Engine::from_snapshot(decoded);
        let seeded = ReadStore::open(None).unwrap();
        seeded.seed_from_engine_state(recovered.state()).unwrap();
        let row = super::read_surface_tests::job_row(&seeded, ja);
        assert_eq!(row.end_ms, Some(5_000));
        assert_eq!(
            row.deadline_ms, None,
            "a soft terminal job reseeds with no deadline (#963)"
        );
    }

    /// Regression (#1440 review): a compaction-floor reseed can CONFLICT with a
    /// live row that has no terminal instant yet (`end_ms IS NULL`) while the
    /// snapshot's job went terminal. Accepting the snapshot's `end_ms` must
    /// move `last_update_ms` to that same instant — the terminal transition IS
    /// the last update — or the row surfaces a stale `lastUpdateTime` that no
    /// later terminal-event delivery can repair (the terminal projection is
    /// `end_ms`-guarded, so it is a no-op once `end_ms` is set). When the row
    /// already carries an end time, BOTH values are preserved.
    #[test]
    fn a_reseed_accepting_a_missing_terminal_instant_moves_last_update() {
        use nanobpmn_engine_core::{Command, Engine, EngineSnapshot, ProcessBuilder};

        let def = ProcessBuilder::new("terminal-reseed-last-update")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("a", "ja")
            .service_task("c", "jc")
            .parallel_gateway("join")
            .end_event("done")
            .connect("start", "fork")
            .connect("fork", "a")
            .connect("fork", "c")
            .connect("a", "join")
            .connect("c", "join")
            .connect("join", "done")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine
            .apply_command(Command::SetLenientCompletion { lenient: true })
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        let run = |engine: &mut Engine, cmd: Command, now: u64| {
            let events = engine.apply_command_at(cmd, now).unwrap();
            for e in &events {
                super::read_surface_tests::apply_at(&store, e, now);
            }
            events
        };
        run(&mut engine, Command::DeployProcess(def), 1_000);
        run(
            &mut engine,
            Command::create_instance("terminal-reseed-last-update"),
            2_000,
        );
        let ja = engine
            .state()
            .jobs
            .values()
            .find(|j| j.job_type == "ja")
            .unwrap()
            .key;

        // The store saw the job live (created at 2_000 — `end_ms` NULL,
        // `last_update_ms` at the creation instant).
        let live = super::read_surface_tests::job_row(&store, ja);
        assert_eq!(live.end_ms, None, "the row is still live");
        assert_eq!(live.last_update_ms, Some(2_000));

        // The engine then drives the job terminal at 5_000 (soft activation:
        // no deadline) while a sibling branch keeps the instance alive.
        engine
            .apply_command_at(Command::complete_job(ja), 5_000)
            .unwrap();
        assert_eq!(
            engine.job(ja).unwrap().terminal_end,
            Some(nanobpmn_engine_core::JobTerminalEnd {
                at: 5_000,
                deadline: None,
            })
        );

        // A compaction-floor reseed over the still-live row accepts the
        // snapshot's terminal instant — and must move `last_update_ms` with it.
        let bytes = serde_json::to_vec(&engine.snapshot()).unwrap();
        let decoded: EngineSnapshot = serde_json::from_slice(&bytes).unwrap();
        let recovered = Engine::from_snapshot(decoded);
        store.seed_from_engine_state(recovered.state()).unwrap();
        let row = super::read_surface_tests::job_row(&store, ja);
        assert_eq!(row.end_ms, Some(5_000), "the terminal instant is accepted");
        assert_eq!(
            row.last_update_ms,
            Some(5_000),
            "accepting a missing terminal instant moves lastUpdateTime to it"
        );

        // A SECOND reseed (row already terminal) preserves both values.
        store.seed_from_engine_state(recovered.state()).unwrap();
        let row = super::read_surface_tests::job_row(&store, ja);
        assert_eq!(row.end_ms, Some(5_000));
        assert_eq!(row.last_update_ms, Some(5_000));
    }

    /// Defect-class guard (#1244 review): a parked join is registered in the
    /// engine's `active` set (to hold its waiting tokens) but never activated,
    /// so it has no element-instance record — Zeebe rejects the unready
    /// `ACTIVATE_ELEMENT` command. `seed_from_engine_state` must NOT project it
    /// as an ACTIVE row: the projector ignores `ParallelJoinReset`, so a seeded
    /// row would stay ACTIVE even after the join is torn down. Drive a real
    /// engine to a parked join, snapshot-seed, and assert no row exists for the
    /// parked key — before and after a teardown reseed.
    #[test]
    fn seed_from_engine_state_skips_parked_joins() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        // start -> fork -> {a(ja), b(jb)} -> join(parallel) -> done
        let def = ProcessBuilder::new("parked-join-seed")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("a", "ja")
            .service_task("b", "jb")
            .parallel_gateway("join")
            .end_event("done")
            .connect("start", "fork")
            .connect("fork", "a")
            .connect("fork", "b")
            .connect("a", "join")
            .connect("b", "join")
            .connect("join", "done")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        let created = engine
            .apply_command(Command::create_instance_with(
                "parked-join-seed".to_string(),
                Default::default(),
            ))
            .unwrap();
        let inst = created.iter().find_map(|e| e.instance_key()).unwrap();
        // One branch arrives: the join parks (no lifecycle record).
        let job = engine
            .activate_jobs("ja", "w", 1, 60_000, 0)
            .into_iter()
            .next()
            .unwrap();
        engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
        let parked = *engine
            .state()
            .instances
            .get(&inst)
            .unwrap()
            .parked_joins
            .iter()
            .next()
            .expect("the join is parked after the first arrival");

        // Snapshot recovery: the parked join must not surface as an
        // element-instance row.
        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(engine.state()).unwrap();
        assert!(
            store.element_instance(parked).is_none(),
            "a parked join has no element-instance record to recover"
        );
        assert!(
            store
                .element_instances()
                .iter()
                .all(|r| r.element_id != "join"),
            "no ACTIVE row for the join (found {} element-instance rows)",
            store.element_instances().len()
        );

        // Tear the join down and reseed: still no row (previously a seeded
        // ACTIVE row would have survived the reset, which the projector
        // ignores).
        engine
            .apply_command(Command::ModifyInstance {
                instance_key: inst,
                activate_instructions: vec![],
                terminate_instructions: vec![],
                terminate_element_ids: vec!["join".into()],
                move_instructions: vec![],
            })
            .unwrap();
        assert!(
            engine
                .state()
                .instances
                .get(&inst)
                .unwrap()
                .parked_joins
                .is_empty()
        );
        store.seed_from_engine_state(engine.state()).unwrap();
        assert!(
            store.element_instance(parked).is_none(),
            "a reset parked join leaves no element-instance row"
        );
    }

    /// #1508 follow-up: an interrupting boundary emits `JobCanceled` and THEN
    /// `IncidentResolved` for the same parked job. The resolution is newer than
    /// the cancellation, so the position gate does not hold it; the projection
    /// must still mirror the engine reducer and reset ONLY a `Failed` job —
    /// never resurrect a `Canceled` one to `Created`.
    #[test]
    fn resolving_an_incident_never_resurrects_a_canceled_job() {
        let store = ReadStore::open(None).unwrap();
        let history = [
            Event::JobCreated {
                job_key: 8_950,
                instance_key: 7_950,
                element_instance_key: 7_951,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 100,
                priority: 0,
                retries: 1,
                secret_provenance: Vec::new(),
            },
            Event::JobFailed {
                job_key: 8_950,
                instance_key: 7_950,
                retries: 0,
                worker: None,
                error_message: None,
                retry_backoff_until: None,
            },
            Event::JobCanceled {
                job_key: 8_950,
                instance_key: 7_950,
                canceled_at: 300,
                deadline: None,
            },
            Event::IncidentResolved {
                incident_key: 55_950,
                instance_key: 7_950,
                job_key: Some(8_950),
                resolved_at: 400,
                operation_reference: None,
            },
        ];
        for (i, e) in history.iter().enumerate() {
            apply_at(&store, e, 2_000 + i as u64);
        }
        assert_eq!(
            job_row(&store, 8_950).state,
            nanobpmn_engine_core::JobState::Canceled,
            "a canceled job stays Canceled after its incident is resolved"
        );
    }

    /// Defect-class guard (#1346 review → fixed by #1347): a job that failed
    /// and was RECOVERED before completing has the genuine history `[JobCreated,
    /// JobActivated, JobFailed, JobRetriesUpdated, IncidentResolved,
    /// JobActivated, JobCompleted]`. Replaying that whole prefix over the
    /// completed row (each event at its ORIGINAL durable position) must be a
    /// total no-op: under the former millisecond gate the replayed
    /// failure/resolution cleared `deadline_ms`, the replayed final activation
    /// was held, and the completion could not restore it (NULL). The durable
    /// per-event position makes every prefix transition order-aware.
    #[test]
    fn a_recovered_then_completed_replay_retains_the_deadline() {
        let store = ReadStore::open(None).unwrap();
        let history = [
            Event::JobCreated {
                job_key: 8_900,
                instance_key: 7_900,
                element_instance_key: 7_901,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 100,
                priority: 0,
                retries: 1,
                secret_provenance: Vec::new(),
            },
            Event::JobActivated {
                job_key: 8_900,
                instance_key: 7_900,
                durable: false,
                worker: "w1".to_string(),
                deadline: 60_000,
                activated_at: Some(200),
                fetch_variables: Vec::new(),
                lease_token: None,
            },
            Event::JobFailed {
                job_key: 8_900,
                instance_key: 7_900,
                retries: 0,
                worker: Some("w1".to_string()),
                error_message: None,
                retry_backoff_until: None,
            },
            Event::JobRetriesUpdated {
                job_key: 8_900,
                instance_key: 7_900,
                retries: 1,
                operation_reference: None,
            },
            Event::IncidentResolved {
                incident_key: 55_000,
                instance_key: 7_900,
                job_key: Some(8_900),
                resolved_at: 400,
                operation_reference: None,
            },
            Event::JobActivated {
                job_key: 8_900,
                instance_key: 7_900,
                durable: false,
                worker: "w2".to_string(),
                deadline: 70_000,
                activated_at: Some(500),
                fetch_variables: Vec::new(),
                lease_token: None,
            },
            Event::JobCompleted {
                job_key: 8_900,
                instance_key: 7_900,
                created_at: 600,
                job_type: "worker".to_string(),
                worker: Some("w2".to_string()),
                completed_at: 0,
                deadline: None,
            },
        ];
        let positions: Vec<u64> = history
            .iter()
            .enumerate()
            .map(|(i, e)| apply_at(&store, e, 1_000 + i as u64))
            .collect();
        let completed = job_row(&store, 8_900);
        assert_eq!(completed.state, nanobpmn_engine_core::JobState::Completed);
        assert_eq!(
            completed.deadline_ms,
            Some(70_000),
            "Camunda keeps the last projected deadline on a completed job"
        );

        // Replay the WHOLE prefix in a later batch at the original positions.
        for (e, pos) in history.iter().zip(&positions) {
            replay_at(&store, e, *pos, 9_000);
        }
        let after = job_row(&store, 8_900);
        assert_eq!(after.state, completed.state);
        assert_eq!(
            after.deadline_ms,
            Some(70_000),
            "retained deadline survives replay"
        );
        assert_eq!(after.worker, completed.worker);
        assert_eq!(after.retries, completed.retries);
        assert_eq!(after.last_update_ms, completed.last_update_ms);
        assert_eq!(after.end_ms, completed.end_ms);
    }

    #[test]
    fn export_inflight_delta_is_exact_under_idempotent_redelivery() {
        let store = ReadStore::open(None).unwrap();

        // A genuine create contributes +1.
        let created = created_event(1);
        assert_eq!(store.export(&[&created]).unwrap().inflight_delta, 1);
        // Re-delivering the same create must NOT move the gauge (this is the
        // historical drift: idempotent projection double-counted raw events).
        let out = store.export(&[&created]).unwrap();
        assert_eq!(out.inflight_delta, 0);
        assert!(out.terminal_keys.is_empty());

        // A genuine completion contributes -1 and reports the terminal key once.
        let done = Event::ProcessInstanceCompleted { instance_key: 1 };
        let out = store.export(&[&done]).unwrap();
        assert_eq!(out.inflight_delta, -1);
        assert_eq!(out.terminal_keys, vec![1]);
        // Re-delivering the completion (or a late create re-delivery) is inert.
        let out = store.export(&[&done]).unwrap();
        assert_eq!(out.inflight_delta, 0);
        assert!(out.terminal_keys.is_empty());
        assert_eq!(store.export(&[&created]).unwrap().inflight_delta, 0);

        // Net gauge over the whole life is zero, and the row is terminal.
        assert_eq!(store.active_instance_count(), 0);
    }

    #[test]
    fn reconcile_orphaned_active_retires_rows_absent_from_the_live_set() {
        use nanobpmn_engine_core::ProcessInstanceState;
        let store = ReadStore::open(None).unwrap();
        // Three creates, none completed: all Active.
        for k in [10u64, 11, 12] {
            store.export(&[&created_event(k)]).unwrap();
        }
        assert_eq!(store.active_instance_count(), 3);

        // Engine truth: only 11 is genuinely live (e.g. cold-spilled). 10 and 12
        // are orphans — their CREATE was projected but the terminal event never
        // was — so the engine holds no such instance.
        let mut live = std::collections::BTreeSet::new();
        live.insert(11u64);

        let reconciled = store.reconcile_orphaned_active(&live);
        assert_eq!(reconciled, 2, "10 and 12 are retired; 11 is live");
        assert_eq!(store.active_instance_count(), 1);
        // The live instance is untouched and still Active; the orphans are now
        // Completed (not deleted — the row is preserved for queries).
        assert_eq!(
            store.process_instance(11).map(|r| r.state),
            Some(ProcessInstanceState::Active)
        );
        assert_eq!(
            store.process_instance(10).map(|r| r.state),
            Some(ProcessInstanceState::Completed)
        );

        // Idempotent: a second sweep with the same live set retires nothing.
        assert_eq!(store.reconcile_orphaned_active(&live), 0);

        // A late genuine completion re-delivery for an already-reconciled orphan
        // is inert (the `WHERE state = 0` guard), so the gauge never double-counts.
        let done = Event::ProcessInstanceCompleted { instance_key: 10 };
        assert_eq!(store.export(&[&done]).unwrap().inflight_delta, 0);
        assert_eq!(store.active_instance_count(), 1);
    }

    #[test]
    fn suspend_and_resume_drive_suspended_state_and_suspended_date() {
        use nanobpmn_engine_core::ProcessInstanceState;
        let store = ReadStore::open(None).unwrap();

        // A live instance starts Active with no suspension timestamp.
        assert_eq!(
            store.export(&[&created_event(7)]).unwrap().inflight_delta,
            1
        );
        let row = store.process_instance(7).unwrap();
        assert_eq!(row.state, ProcessInstanceState::Active);
        assert_eq!(row.suspended_date_ms, None);

        // Suspending records the instant and derives the Suspended state, but
        // leaves it counted as in-flight (gauge unchanged).
        let out = store
            .export(&[&Event::ProcessInstanceSuspended {
                instance_key: 7,
                at: 1_700_000_000_000,
            }])
            .unwrap();
        assert_eq!(out.inflight_delta, 0);
        let row = store.process_instance(7).unwrap();
        assert_eq!(row.state, ProcessInstanceState::Suspended);
        assert_eq!(row.suspended_date_ms, Some(1_700_000_000_000));
        assert_eq!(store.active_instance_count(), 1);

        // Resuming clears the timestamp and reverts to Active.
        let out = store
            .export(&[&Event::ProcessInstanceResumed { instance_key: 7 }])
            .unwrap();
        assert_eq!(out.inflight_delta, 0);
        let row = store.process_instance(7).unwrap();
        assert_eq!(row.state, ProcessInstanceState::Active);
        assert_eq!(row.suspended_date_ms, None);

        // A completion after resume still terminates cleanly (gauge -1).
        let out = store
            .export(&[&Event::ProcessInstanceCompleted { instance_key: 7 }])
            .unwrap();
        assert_eq!(out.inflight_delta, -1);
        assert_eq!(
            store.process_instance(7).map(|r| r.state),
            Some(ProcessInstanceState::Completed)
        );
    }

    #[test]
    fn business_id_assignment_projects_onto_the_instance_row() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&created_event(7)]).unwrap();
        assert_eq!(store.process_instance(7).unwrap().business_id, None);
        let out = store
            .export(&[&Event::ProcessInstanceBusinessIdAssigned {
                instance_key: 7,
                business_id: "order-9".into(),
            }])
            .unwrap();
        assert_eq!(out.inflight_delta, 0);
        assert_eq!(
            store.process_instance(7).unwrap().business_id.as_deref(),
            Some("order-9")
        );
    }

    #[test]
    fn timer_signal_and_conditional_waits_project_open_rows_until_they_settle() {
        use nanobpmn_engine_core::{Key, MessageSubscriptionKind as SubKind, TimerKind};

        use super::EventWaitType;
        let store = ReadStore::open(None).unwrap();
        store.export(&[&created_event(7)]).unwrap();
        let waits = |store: &ReadStore| {
            let mut w: Vec<(Key, EventWaitType)> = store
                .event_waits()
                .into_iter()
                .map(|w| (w.wait_key, w.wait_type))
                .collect();
            w.sort_by_key(|(k, _)| *k);
            w
        };
        let ni = SubKind::NonInterruptingBoundary {
            boundary_element_id: "b".into(),
        };
        store
            .export(&[
                &Event::TimerCreated {
                    repetitions: None,
                    timer_key: 10,
                    instance_key: 7,
                    element_instance_key: 20,
                    element_id: "wait".into(),
                    due_at: 5_000,
                    kind: TimerKind::IntermediateCatch,
                },
                &Event::SignalSubscriptionCreated {
                    subscription_key: 11,
                    instance_key: 7,
                    element_instance_key: 21,
                    element_id: "sig".into(),
                    signal_name: "go".into(),
                    kind: SubKind::IntermediateCatch,
                },
                &Event::ConditionalSubscriptionCreated {
                    subscription_key: 12,
                    instance_key: 7,
                    element_instance_key: 22,
                    element_id: "cond".into(),
                    condition: "= x > 1".into(),
                    referenced_vars: vec!["x".into()],
                    kind: ni.clone(),
                },
                &Event::SignalSubscriptionCreated {
                    subscription_key: 13,
                    instance_key: 7,
                    element_instance_key: 23,
                    element_id: "sig-ni".into(),
                    signal_name: "tick".into(),
                    kind: ni,
                },
            ])
            .unwrap();
        assert_eq!(
            waits(&store),
            vec![
                (10, EventWaitType::Timer),
                (11, EventWaitType::Signal),
                (12, EventWaitType::Condition),
                (13, EventWaitType::Signal),
            ]
        );
        let rows = store.event_waits();
        let timer = rows.iter().find(|w| w.wait_key == 10).unwrap();
        assert_eq!(
            (timer.due_at_ms, timer.element_instance_key),
            (Some(5_000), 20)
        );
        let cond = rows.iter().find(|w| w.wait_key == 12).unwrap();
        assert_eq!(cond.detail, "= x > 1");

        // Firing settles a timer / interrupting signal; a non-interrupting
        // conditional or signal boundary stays open (it can fire again).
        store
            .export(&[
                &Event::TimerTriggered {
                    timer_key: 10,
                    instance_key: 7,
                    element_instance_key: 20,
                    element_id: "wait".into(),
                },
                &Event::SignalCorrelated {
                    subscription_key: 11,
                    signal_key: 99,
                    instance_key: 7,
                    element_instance_key: 21,
                    element_id: "sig".into(),
                },
                &Event::ConditionalTriggered {
                    subscription_key: 12,
                    instance_key: 7,
                    element_instance_key: 22,
                    element_id: "cond".into(),
                },
                &Event::SignalCorrelated {
                    subscription_key: 13,
                    signal_key: 99,
                    instance_key: 7,
                    element_instance_key: 23,
                    element_id: "sig-ni".into(),
                },
            ])
            .unwrap();
        assert_eq!(
            waits(&store),
            vec![(12, EventWaitType::Condition), (13, EventWaitType::Signal)]
        );

        // Cancellation settles; instance termination clears whatever remains.
        store
            .export(&[&Event::ConditionalSubscriptionCanceled {
                subscription_key: 12,
                instance_key: 7,
                element_instance_key: 22,
                element_id: "cond".into(),
            }])
            .unwrap();
        assert_eq!(waits(&store), vec![(13, EventWaitType::Signal)]);
        store
            .export(&[&Event::ProcessInstanceTerminated { instance_key: 7 }])
            .unwrap();
        assert!(waits(&store).is_empty());
    }

    #[test]
    fn message_start_subscription_keys_are_unique_per_start_event_and_stable() {
        let a = super::message_start_subscription_key(7, "order");
        let b = super::message_start_subscription_key(7, "refund");
        assert_ne!(
            a, b,
            "two start events of one definition need distinct keys"
        );
        assert_eq!(a, super::message_start_subscription_key(7, "order"));
        assert_ne!(a, super::message_start_subscription_key(8, "order"));
        assert!((1 << 62..1 << 63).contains(&a));
    }

    fn start_created(def_key: super::Key, tool: &str) -> Event {
        Event::MessageStartSubscriptionCreated {
            process_definition_key: def_key,
            process_id: "p".into(),
            message_name: "go".into(),
            start_element_id: "s".into(),
            tool_name: Some(tool.into()),
            tool_properties: std::collections::BTreeMap::new(),
        }
    }

    #[test]
    fn replaying_older_or_duplicate_message_start_creations_leaves_the_row_unchanged() {
        let store = ReadStore::open(None).unwrap();
        replay_at(&store, &start_created(20, "new"), 1, 1_000);
        let row = |s: &ReadStore| {
            let r = s.message_start_subscriptions().pop().unwrap();
            (r.process_definition_key, r.tool_name, r.created_at_ms)
        };
        assert_eq!(row(&store), (20, Some("new".into()), 1_000));
        // Duplicate replay: no re-stamp of lastUpdatedDate.
        replay_at(&store, &start_created(20, "new"), 1, 5_000);
        assert_eq!(row(&store), (20, Some("new".into()), 1_000));
        // Older deployment replay: no regression of definition/tool metadata.
        replay_at(&store, &start_created(10, "old"), 0, 6_000);
        assert_eq!(row(&store), (20, Some("new".into()), 1_000));
        // A genuine later deployment replaces it.
        replay_at(&store, &start_created(30, "newer"), 2, 7_000);
        assert_eq!(row(&store), (30, Some("newer".into()), 7_000));
    }

    /// Regression (#1954 review): deleting a process version drops its
    /// message start subscriptions in the engine, so the read model must drop
    /// the projected rows too (no orphaned START_EVENT subscription), while a
    /// subscription owned by another definition survives.
    #[test]
    fn deleting_a_process_drops_its_message_start_subscriptions() {
        let store = ReadStore::open(None).unwrap();
        replay_at(&store, &start_created(20, "t"), 1, 1_000);
        let mut other = start_created(30, "u");
        if let Event::MessageStartSubscriptionCreated { message_name, .. } = &mut other {
            *message_name = "other".into();
        }
        replay_at(&store, &other, 2, 1_000);
        replay_at(
            &store,
            &Event::ResourceDeleted {
                resource_key: 20,
                kind: nanobpmn_engine_core::DeletedResourceKind::Process,
                delete_history: false,
            },
            3,
            2_000,
        );
        let keys: Vec<_> = store
            .message_start_subscriptions()
            .into_iter()
            .map(|r| r.process_definition_key)
            .collect();
        assert_eq!(keys, vec![30]);
    }

    /// Regression (#1586 review): an older journal can hold two starts in ONE
    /// definition resolving to the same message name; the engine keeps the
    /// later creation, so cold replay must expose the second element — without
    /// re-stamping `created_at_ms`, and a same-element duplicate stays a no-op.
    #[test]
    fn same_definition_message_name_conflict_keeps_the_later_start() {
        let store = ReadStore::open(None).unwrap();
        let created = |element: &str| Event::MessageStartSubscriptionCreated {
            process_definition_key: 20,
            process_id: "p".into(),
            message_name: "go".into(),
            start_element_id: element.into(),
            tool_name: None,
            tool_properties: std::collections::BTreeMap::new(),
        };
        let row = |s: &ReadStore| {
            let r = s.message_start_subscriptions().pop().unwrap();
            (r.start_element_id, r.created_at_ms)
        };
        replay_at(&store, &created("first"), 1, 1_000);
        replay_at(&store, &created("second"), 2, 2_000);
        assert_eq!(row(&store), ("second".to_string(), 1_000));
        replay_at(&store, &created("second"), 2, 3_000);
        assert_eq!(row(&store), ("second".to_string(), 1_000));
        // Overlapping replay of the EARLIER creation must not regress the row.
        replay_at(&store, &created("first"), 1, 4_000);
        assert_eq!(row(&store), ("second".to_string(), 1_000));
    }

    /// Regression (#1540 review): a warm v13→v15 upgrade must re-key retained
    /// start-correlation history from the definition-key placeholder to the
    /// derived start-subscription key — so filtering by a `START_EVENT` row's
    /// key finds it — while preserving its timestamp, and a replayed old
    /// correlation must conflict with (not duplicate) the migrated row.
    #[test]
    fn upgrading_to_v15_rekeys_legacy_start_correlations() {
        let path = std::env::temp_dir().join(format!(
            "nanobpm-start-corr-rekey-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = ReadStore::open(Some(&path)).unwrap();
        {
            let conn = store.conn.lock().unwrap();
            conn.execute_batch(
                "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
                 instance_key, element_instance_key, element_id, message_name, correlation_key, \
                 correlation_time_ms, partition_id, business_id) \
                 VALUES (55, 900, 7001, 0, 'start', 'order-placed', 'c-1', 1234, 1, NULL); \
                 DROP TABLE message_start_subscriptions; \
                 UPDATE meta SET v = 13 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        drop(store);

        let store = ReadStore::open(Some(&path)).unwrap();
        let derived = super::message_start_subscription_key(900, "order-placed");
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].subscription_key, derived);
        assert_eq!(corr[0].correlation_time_ms, 1234, "timestamp preserved");

        // Overlapping replay of the old correlation: conflicts, no duplicate.
        store
            .export(&[&Event::MessageStartEventCorrelated {
                message_key: 55,
                subscription_key: 900,
                process_definition_key: 900,
                process_id: "p".into(),
                instance_key: 7001,
                element_id: "start".into(),
                message_name: "order-placed".into(),
                correlation_key: "c-1".into(),
                lock_partition: None,
            }])
            .unwrap();
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].correlation_time_ms, 1234);
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn upgrading_from_before_message_start_subscriptions_backfills_them_from_engine_state() {
        use nanobpmn_engine_core::{MessageStartSubscription, State};
        let path = std::env::temp_dir().join(format!(
            "nanobpm-msg-start-backfill-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = ReadStore::open(Some(&path)).unwrap();
        assert!(
            !store
                .backfill_pending_event_waits(&State::default())
                .unwrap()
        );
        // Wind it back to a v13 store (no `message_start_subscriptions`).
        {
            let conn = store.conn.lock().unwrap();
            conn.execute_batch(
                "DROP TABLE message_start_subscriptions; \
                 UPDATE meta SET v = 13 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        drop(store);

        let store = ReadStore::open(Some(&path)).unwrap();
        assert!(store.message_start_subscriptions().is_empty());
        let mut state = State::default();
        state.message_start_subscriptions.insert(
            "go".into(),
            MessageStartSubscription {
                process_definition_key: 5,
                process_id: "p".into(),
                message_name: "go".into(),
                start_element_id: "s".into(),
                tool_name: Some("tool".into()),
                tool_properties: std::collections::BTreeMap::new(),
            },
        );
        assert!(store.backfill_pending_event_waits(&state).unwrap());
        let rows = store.message_start_subscriptions();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tool_name.as_deref(), Some("tool"));
        // The flag is cleared: the backfill runs once.
        assert!(!store.backfill_pending_event_waits(&state).unwrap());
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn upgrading_from_before_event_waits_backfills_live_waits_from_the_engine_state() {
        use nanobpmn_engine_core::{
            ConditionalSubscription, MessageSubscriptionKind, MessageSubscriptionState, State,
            Timer, TimerKind, TimerState,
        };

        use super::EventWaitType;
        let path = std::env::temp_dir().join(format!(
            "nanobpm-event-waits-backfill-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        // A fresh store never needs the backfill.
        let store = ReadStore::open(Some(&path)).unwrap();
        assert!(
            !store
                .backfill_pending_event_waits(&State::default())
                .unwrap()
        );
        // Wind it back to a v8 store (no `event_waits` table).
        {
            let conn = store.conn.lock().unwrap();
            conn.execute_batch(
                "DROP TABLE event_waits; UPDATE meta SET v = 8 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        drop(store);

        let store = ReadStore::open(Some(&path)).unwrap();
        let mut state = State::default();
        let timer = |key, state| Timer {
            repetitions: None,
            key,
            instance_key: 7,
            element_instance_key: 20,
            element_id: "wait".into(),
            due_at: 5_000,
            state,
            kind: TimerKind::IntermediateCatch,
        };
        state.timers.insert(10, timer(10, TimerState::Created));
        state.timers.insert(11, timer(11, TimerState::Triggered));
        state.conditional_subscriptions.insert(
            12,
            ConditionalSubscription {
                key: 12,
                instance_key: 7,
                element_instance_key: 22,
                element_id: "cond".into(),
                condition: "= x > 1".into(),
                referenced_vars: vec!["x".into()],
                state: MessageSubscriptionState::Open,
                kind: MessageSubscriptionKind::IntermediateCatch,
            },
        );
        assert!(store.backfill_pending_event_waits(&state).unwrap());
        let mut got: Vec<_> = store
            .event_waits()
            .into_iter()
            .map(|w| (w.wait_key, w.wait_type, w.due_at_ms))
            .collect();
        got.sort_by_key(|w| w.0);
        assert_eq!(
            got,
            vec![
                (10, EventWaitType::Timer, Some(5_000)),
                (12, EventWaitType::Condition, None),
            ]
        );
        // The flag is cleared: the backfill runs once.
        assert!(!store.backfill_pending_event_waits(&state).unwrap());
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn export_inflight_delta_sums_a_mixed_batch() {
        let store = ReadStore::open(None).unwrap();
        // Two creates + one completion in one batch => net +1.
        let c2 = created_event(2);
        let c3 = created_event(3);
        let done2 = Event::ProcessInstanceCompleted { instance_key: 2 };
        let out = store.export(&[&c2, &c3, &done2]).unwrap();
        assert_eq!(out.inflight_delta, 1);
        assert_eq!(out.terminal_keys, vec![2]);
        assert_eq!(store.active_instance_count(), 1);
    }

    #[test]
    fn preexisting_terminal_history_is_backfilled_into_the_archive() {
        // History that completed BEFORE the archive existed (the merlin.local data)
        // is captured once on the first boot carrying this fix, so it too survives a
        // later reprojection — not only instances that complete afterwards.
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "nanobpm-backfill-{}-{}.sqlite",
            std::process::id(),
            n
        ));
        let cleanup = |p: &std::path::Path| {
            let _ = std::fs::remove_file(p);
            let _ = std::fs::remove_file(p.with_extension("sqlite-wal"));
            let _ = std::fs::remove_file(p.with_extension("sqlite-shm"));
        };
        cleanup(&path);

        // A read model that already holds a terminal instance which was NEVER
        // captured (inserted directly, as if it completed under an older binary),
        // and whose backfill has not run.
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO process_instances \
                 (key, process_id, process_definition_id, process_definition_key, \
                  version, state, start_date_ms, has_incident, tags, business_id) \
                 VALUES (77, 'legacy', 'legacy', '1', 1, 1, 0, 0, '[]', NULL)",
                [],
            )
            .unwrap();
            conn.execute(
                "DELETE FROM meta WHERE k = 'terminal_archive_backfilled'",
                [],
            )
            .unwrap();
        }

        // Reopen: the one-time backfill copies the pre-existing terminal instance
        // into the durable archive.
        let store = ReadStore::open(Some(&path)).unwrap();
        // Wipe (reprojection stand-in) and replay: the legacy history is restored.
        store.reset().unwrap();
        assert!(store.process_instance(77).is_none());
        let restored = store.replay_terminal_archive().unwrap();
        assert_eq!(
            restored, 1,
            "the pre-existing terminal instance was backfilled"
        );
        assert_eq!(
            store.process_instance(77).map(|r| r.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Completed),
            "legacy completed history survives reprojection after backfill (issue #831)"
        );

        drop(store);
        cleanup(&path);
        let archive = path.with_file_name(format!(
            "{}.terminal-archive.sqlite",
            path.file_stem().unwrap().to_string_lossy()
        ));
        cleanup(&archive);
    }

    #[test]
    fn terminal_history_survives_reprojection_via_durable_archive() {
        // The issue #831 durability guarantee: a terminal instance is copied to the
        // durable terminal-audit archive as it completes, so that after a below-floor
        // snapshot reprojection wipes the read model (which the engine snapshot can
        // only refill with *live* instances), the completed history is restored from
        // the archive. Reproduces the merlin.local loss and asserts it no longer
        // occurs.
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "nanobpm-archive-{}-{}.sqlite",
            std::process::id(),
            n
        ));
        let cleanup = |p: &std::path::Path| {
            let _ = std::fs::remove_file(p);
            let _ = std::fs::remove_file(p.with_extension("sqlite-wal"));
            let _ = std::fs::remove_file(p.with_extension("sqlite-shm"));
        };
        cleanup(&path);

        let store = ReadStore::open(Some(&path)).unwrap();
        // Create and complete an instance: the completion is a genuine terminal
        // transition, so `export` archives it durably.
        let created = created_event(42);
        let done = Event::ProcessInstanceCompleted { instance_key: 42 };
        let out = store.export(&[&created, &done]).unwrap();
        assert_eq!(out.terminal_keys, vec![42]);
        assert_eq!(
            store.process_instance(42).map(|r| r.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Completed),
            "instance completed and present before the wipe"
        );

        // Simulate the below-floor reprojection: the read model is reset (wiped),
        // and the engine snapshot holds only live instances — so the terminal
        // instance is NOT reprojected and would be lost without the archive.
        store.reset().unwrap();
        assert!(
            store.process_instance(42).is_none(),
            "reset wipes the read model (stands in for the reprojection)"
        );

        // Replaying the durable archive restores the completed history.
        let restored = store.replay_terminal_archive().unwrap();
        assert_eq!(
            restored, 1,
            "one terminal instance restored from the archive"
        );
        assert_eq!(
            store.process_instance(42).map(|r| r.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Completed),
            "terminal/completed history is queryable again after reprojection (issue #831)"
        );

        drop(store);
        cleanup(&path);
        let archive = path.with_file_name(format!(
            "{}.terminal-archive.sqlite",
            path.file_stem().unwrap().to_string_lossy()
        ));
        cleanup(&archive);
    }

    fn created_event(instance_key: super::Key) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    /// A create event that pins the instance to an explicit definition
    /// (`key`/`version`) — the on-the-wire shape a by-key or by-id+version
    /// create produces.
    fn created_event_pinned(
        instance_key: super::Key,
        process_id: &str,
        process_definition_key: super::Key,
        version: i32,
    ) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: process_id.to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key,
            version,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    /// A create event carrying the call-activity parent linkage (issue #977):
    /// the calling instance's key and the spawning call-activity element instance
    /// key, so a hierarchy can be seeded event-first.
    fn created_event_with_parent(
        instance_key: super::Key,
        parent_pi: super::Key,
        parent_ei: super::Key,
    ) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: Some(parent_pi),
            parent_element_instance_key: Some(parent_ei),
        }
    }

    /// `ReadStore::root_process_instance_key` walks the `parentProcessInstanceKey`
    /// chain to the top-level ancestor within a single (partition-co-located)
    /// store: a top-level instance self-roots and every call-activity descendant
    /// — however deeply nested — roots to the top-level instance, never its own
    /// key. This is the walk the `engine-wasm` `TestEngine` read model relies on.
    #[test]
    fn root_process_instance_key_walks_a_co_located_hierarchy_to_the_top() {
        let store = ReadStore::open(None).unwrap();
        // top (no parent) <- child (via EI 111) <- grandchild (via EI 222).
        store
            .export(&[
                &created_event(10),
                &created_event_with_parent(20, 10, 111),
                &created_event_with_parent(30, 20, 222),
            ])
            .unwrap();

        assert_eq!(store.root_process_instance_key(10), 10, "top self-roots");
        assert_eq!(
            store.root_process_instance_key(20),
            10,
            "direct child roots to the top"
        );
        assert_eq!(
            store.root_process_instance_key(30),
            10,
            "nested descendant roots to the top, not its own or its parent's key"
        );
    }

    /// Best-effort boundaries plus the cycle guard: an unknown key self-roots
    /// (nothing to walk); a known child whose parent row is absent roots to that
    /// furthest observable ancestor key; and a corrupt `A → B → A` parent cycle
    /// terminates at the re-encountered ring member instead of looping forever
    /// (issue #977, the lasso guard).
    #[test]
    fn root_process_instance_key_is_best_effort_and_cycle_safe() {
        let store = ReadStore::open(None).unwrap();
        // `child` (2000) names a parent (7777) that was never projected/pruned.
        store
            .export(&[&created_event_with_parent(2000, 7777, 111)])
            .unwrap();
        // A lasso cycle: A(40) -> B(41) -> A(40) -> …
        store
            .export(&[
                &created_event_with_parent(40, 41, 333),
                &created_event_with_parent(41, 40, 444),
            ])
            .unwrap();

        // Unknown key: nothing to walk, roots to itself.
        assert_eq!(store.root_process_instance_key(9999), 9999);
        // Known child, absent parent: the furthest known ancestor is the parent
        // key, so that is the reported root (not the child).
        assert_eq!(store.root_process_instance_key(2000), 7777);
        // The cycle terminates at a ring member rather than hanging; the
        // guarantee under test is termination, not a value.
        let cycle_root = store.root_process_instance_key(40);
        assert!(
            cycle_root == 40 || cycle_root == 41,
            "a parent cycle terminates at a ring member, got {cycle_root}"
        );
    }

    /// A [`RootResolver`] walks each parent chain **once** and memoises every key
    /// it touches, so projecting a page of co-located descendants is
    /// `O(distinct keys)` point lookups, not `O(rows × chain-depth)` (issue #977
    /// review: the naive per-row walk repeated shared-ancestor lookups).
    #[test]
    fn root_resolver_memoises_the_whole_walked_chain() {
        let store = ReadStore::open(None).unwrap();
        // top(10) <- child(20) <- grandchild(30) <- great-grandchild(40).
        store
            .export(&[
                &created_event(10),
                &created_event_with_parent(20, 10, 111),
                &created_event_with_parent(30, 20, 222),
                &created_event_with_parent(40, 30, 333),
            ])
            .unwrap();

        let lookups = std::cell::Cell::new(0usize);
        let resolver = RootResolver::new(|k| {
            lookups.set(lookups.get() + 1);
            store.process_instance(k)
        });

        // Resolving the deepest descendant seeds every ancestor on the chain.
        assert_eq!(resolver.root_process_instance_key(40), 10);
        let after_deep = lookups.get();
        assert_eq!(
            after_deep, 4,
            "one walk looks up each of the four chain keys exactly once"
        );

        // Every other chain member now resolves from cache — no further lookups.
        assert_eq!(resolver.root_process_instance_key(30), 10);
        assert_eq!(resolver.root_process_instance_key(20), 10);
        assert_eq!(resolver.root_process_instance_key(10), 10);
        assert_eq!(resolver.root_process_instance_key(40), 10);
        assert_eq!(
            lookups.get(),
            after_deep,
            "cached ancestors trigger no re-walk"
        );
    }

    /// `root_of_row` resolves an already-loaded row identically to
    /// `root_process_instance_key(row.key)` but skips the redundant lookup of the
    /// row's own key — a top-level row self-roots with **zero** lookups, and a
    /// child row does one fewer lookup than the by-key walk. Guards the
    /// read-amplification fix (issue #977 review) and the parity of the two entry
    /// points (a top-level row, a co-located child chain, and a corrupt cycle).
    #[test]
    fn root_of_row_matches_the_by_key_walk_without_the_self_lookup() {
        let store = ReadStore::open(None).unwrap();
        // top(10) <- child(20) <- grandchild(30); plus a lasso A(40)->B(41)->A.
        store
            .export(&[
                &created_event(10),
                &created_event_with_parent(20, 10, 111),
                &created_event_with_parent(30, 20, 222),
                &created_event_with_parent(40, 41, 333),
                &created_event_with_parent(41, 40, 444),
            ])
            .unwrap();

        // Top-level row self-roots with NO lookup at all.
        let lookups = std::cell::Cell::new(0usize);
        let resolver = RootResolver::new(|k| {
            lookups.set(lookups.get() + 1);
            store.process_instance(k)
        });
        let top = store.process_instance(10).unwrap();
        assert_eq!(resolver.root_of_row(&top), 10);
        assert_eq!(lookups.get(), 0, "a top-level row needs no point lookup");

        // A child row: one fewer lookup than the by-key walk (its own key is not
        // re-read), same resolved root.
        let by_key = RootResolver::new(|k| store.process_instance(k));
        let child = store.process_instance(30).unwrap();
        let lookups2 = std::cell::Cell::new(0usize);
        let from_row = RootResolver::new(|k| {
            lookups2.set(lookups2.get() + 1);
            store.process_instance(k)
        });
        assert_eq!(
            from_row.root_of_row(&child),
            by_key.root_process_instance_key(30)
        );
        assert_eq!(from_row.root_of_row(&child), 10);
        assert_eq!(
            lookups2.get(),
            2,
            "walking from key 30's parent looks up only 20 and 10, not 30 itself"
        );

        // Cycle parity: `root_of_row` terminates at the same ring member as the
        // by-key walk (best-effort, termination is the guarantee).
        let cyc = RootResolver::new(|k| store.process_instance(k));
        let row_a = store.process_instance(40).unwrap();
        assert_eq!(
            cyc.root_of_row(&row_a),
            by_key.root_process_instance_key(40),
            "a corrupt cycle terminates identically for both entry points"
        );
    }

    #[test]
    fn read_model_reports_each_instance_its_pinned_version() {
        // Two versions of the same process id are deployed; one instance is
        // created against the *older* version (by-key) and one against the
        // latest. The read model must report the version each instance was
        // actually created on — not merely the newest deployed.
        let store = ReadStore::open(None).unwrap();
        let v1 = deployed_event_versioned("order", 6, 1, "<xml>v1</xml>");
        let v2 = deployed_event_versioned("order", 297, 2, "<xml>v2</xml>");
        store.export(&[&v1, &v2]).unwrap();

        // Instance A pins v1 (key 6); instance B pins v2 (key 297).
        let a = created_event_pinned(1000, "order", 6, 1);
        let b = created_event_pinned(1001, "order", 297, 2);
        store.export(&[&a, &b]).unwrap();

        let row_a = store.process_instance(1000).expect("instance A present");
        assert_eq!(row_a.version, 1, "A reports the version it was created on");
        assert_eq!(row_a.process_definition_key, "6");

        let row_b = store.process_instance(1001).expect("instance B present");
        assert_eq!(row_b.version, 2, "B reports the latest version");
        assert_eq!(row_b.process_definition_key, "297");
    }

    #[test]
    fn prune_terminal_instances_caps_history_keeping_active_and_newest() {
        let store = ReadStore::open(None).unwrap();
        // 5 terminal instances (keys 1..=5) + 2 active (keys 100, 101).
        for k in 1..=5u64 {
            let created = created_event(k);
            let done = Event::ProcessInstanceCompleted { instance_key: k };
            store.export(&[&created, &done]).unwrap();
        }
        for k in [100u64, 101] {
            let created = created_event(k);
            store.export(&[&created]).unwrap();
        }

        // max_keep == 0 disables pruning.
        assert_eq!(store.prune_terminal_instances(0, 0).unwrap().count, 0);
        assert!(store.process_instance(1).is_some());
        // COUNT(*) over all instances: 5 terminal + 2 active = 7.
        assert_eq!(store.instance_count(), 7);

        // Batched: with a delete cap of 1, only the oldest terminal beyond the
        // cap (key 1) is evicted this sweep; keys 2,3 remain until later sweeps.
        assert_eq!(store.prune_terminal_instances(2, 1).unwrap().count, 1);
        assert!(store.process_instance(1).is_none());
        assert!(store.process_instance(2).is_some());
        assert!(store.process_instance(3).is_some());
        assert_eq!(store.instance_count(), 6);

        // Unbounded (max_delete == 0): evict the remaining overflow (keys 2, 3),
        // keeping the 2 newest terminal instances (keys 4, 5).
        let evicted = store.prune_terminal_instances(2, 0).unwrap();
        assert_eq!(evicted.count, 2);
        assert!(store.process_instance(2).is_none());
        assert!(store.process_instance(3).is_none());
        assert!(store.process_instance(4).is_some());
        assert!(store.process_instance(5).is_some());
        // Active instances are never evicted.
        assert!(store.process_instance(100).is_some());
        assert!(store.process_instance(101).is_some());
        assert_eq!(store.active_instance_count(), 2);
        // 2 newest terminal (4,5) + 2 active (100,101) = 4.
        assert_eq!(store.instance_count(), 4);

        // Re-pruning at the same cap is a no-op (nothing beyond the cap).
        assert_eq!(store.prune_terminal_instances(2, 0).unwrap().count, 0);
    }

    /// A terminal instance with a variable and a raw element-instance row, so
    /// both an event-projected child table and a table the old hand-written
    /// eviction lists skipped are populated.
    fn seed_terminal_with_children(store: &ReadStore, key: super::Key) {
        let mut vars = std::collections::BTreeMap::new();
        vars.insert(
            "orderId".to_string(),
            nanobpmn_engine_core::Value::Str(format!("o-{key}")),
        );
        let created = match created_event(key) {
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                created_at,
                tags,
                business_id,
                process_definition_key,
                version,
                parent_process_instance_key,
                parent_element_instance_key,
                ..
            } => Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                variables: vars,
                created_at,
                tags,
                business_id,
                process_definition_key,
                version,
                parent_process_instance_key,
                parent_element_instance_key,
            },
            other => other,
        };
        let done = Event::ProcessInstanceCompleted { instance_key: key };
        store.export(&[&created, &done]).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO element_instances(element_instance_key, instance_key, \
                 process_definition_id, process_definition_key, element_id, element_type, \
                 state, start_date_ms) VALUES (?1, ?2, 'p', '0', 'start', 'START_EVENT', 1, 0)",
                rusqlite::params![key.wrapping_mul(1000) as i64, key as i64],
            )
            .unwrap();
    }

    fn rows_left_for(store: &ReadStore, key: super::Key) -> Vec<&'static str> {
        let conn = store.conn.lock().unwrap();
        let mut left = Vec::new();
        for (table, column) in super::PROCESS_INSTANCE_HISTORY_TABLES {
            let n: i64 = conn
                .query_row(
                    &format!("SELECT COUNT(*) FROM {table} WHERE {column} = ?1"),
                    rusqlite::params![key as i64],
                    |r| r.get(0),
                )
                .unwrap();
            if n > 0 {
                left.push(*table);
            }
        }
        left
    }

    #[test]
    fn retention_eviction_clears_every_instance_scoped_table() {
        // #1781 defect class: the retention paths deleted from hand-written
        // table lists that had drifted from the canonical instance-scoped list
        // (the adaptive pruner left `element_instances` behind, both left
        // decision/agent/subscription rows). Both paths must now leave no row
        // of an evicted instance in ANY instance-scoped table.
        let store = ReadStore::open(None).unwrap();
        seed_terminal_with_children(&store, 1);
        seed_terminal_with_children(&store, 2);
        store.export(&[&created_event(100)]).unwrap();

        // Adaptive path (oldest-first batch).
        {
            let mut conn = store.conn.lock().unwrap();
            let s = super::prune_oldest_terminal(
                &mut conn,
                1,
                None,
                &store.write_lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap();
            assert_eq!(s.count, 1);
            assert_eq!((s.min_key, s.max_key), (1, 1));
        }
        assert_eq!(rows_left_for(&store, 1), Vec::<&str>::new());
        // Fixed path (keep-count).
        let s = store.prune_terminal_instances(1, 0).unwrap();
        assert_eq!(s.count, 0, "one terminal left, cap is one");
        seed_terminal_with_children(&store, 3);
        let s = store.prune_terminal_instances(1, 0).unwrap();
        assert_eq!((s.count, s.min_key, s.max_key), (1, 2, 2));
        assert_eq!(rows_left_for(&store, 2), Vec::<&str>::new());
        // The active instance is never touched.
        assert!(store.process_instance(100).is_some());
    }

    #[test]
    fn archive_hook_receives_full_records_before_eviction() {
        let store = ReadStore::open(None).unwrap();
        seed_terminal_with_children(&store, 7);
        seed_terminal_with_children(&store, 8);
        let mut archived: Vec<String> = Vec::new();
        let summary = {
            let mut hook = |lines: &[String]| -> std::io::Result<()> {
                archived.extend_from_slice(lines);
                Ok(())
            };
            let mut conn = store.conn.lock().unwrap();
            super::prune_oldest_terminal(
                &mut conn,
                10,
                Some(&mut hook),
                &store.write_lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap()
        };
        assert_eq!(summary.count, 2);
        assert_eq!((summary.min_key, summary.max_key), (7, 8));
        assert_eq!(archived.len(), 2);
        let rec: serde_json::Value = serde_json::from_str(&archived[0]).unwrap();
        assert_eq!(rec["format"], super::ARCHIVE_RECORD_FORMAT);
        assert_eq!(rec["instanceKey"], 7);
        let tables = &rec["tables"];
        assert_eq!(tables["process_instances"][0]["key"], 7);
        assert_eq!(tables["variables"][0]["name"], "orderId");
        assert_eq!(tables["element_instances"][0]["element_id"], "start");
        assert!(store.process_instance(7).is_none());
        assert!(store.process_instance(8).is_none());
    }

    #[test]
    fn high_partition_keys_keep_their_identity_in_archive_and_summary() {
        // Keys from partitions 4096-8191 have bit 63 set and are stored as
        // negative i64s. Neither the archive record nor the eviction audit
        // range may clamp or sign-flip them.
        let key: super::Key = (1u64 << 63) | 42;
        let store = ReadStore::open(None).unwrap();
        seed_terminal_with_children(&store, key);
        let mut archived: Vec<String> = Vec::new();
        let summary = {
            let mut hook = |lines: &[String]| -> std::io::Result<()> {
                archived.extend_from_slice(lines);
                Ok(())
            };
            let mut conn = store.conn.lock().unwrap();
            super::prune_oldest_terminal(
                &mut conn,
                10,
                Some(&mut hook),
                &store.write_lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap()
        };
        assert_eq!(summary.count, 1);
        assert_eq!((summary.min_key, summary.max_key), (key, key));
        let rec: serde_json::Value = serde_json::from_str(&archived[0]).unwrap();
        assert_eq!(rec["instanceKey"].as_u64(), Some(key));
    }

    #[test]
    fn archive_failure_rolls_back_and_deletes_nothing() {
        let store = ReadStore::open(None).unwrap();
        seed_terminal_with_children(&store, 5);
        let mut hook = |_: &[String]| -> std::io::Result<()> {
            Err(std::io::Error::other("archive unreachable"))
        };
        let err = {
            let mut conn = store.conn.lock().unwrap();
            super::prune_oldest_terminal(
                &mut conn,
                10,
                Some(&mut hook),
                &store.write_lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap_err()
        };
        assert!(matches!(err, super::PruneError::Archive(_)), "{err}");
        assert!(store.process_instance(5).is_some());
        assert!(rows_left_for(&store, 5).contains(&"variables"));
        assert!(rows_left_for(&store, 5).contains(&"element_instances"));
    }

    #[test]
    fn adaptive_prune_failure_reports_already_committed_chunks() {
        let path = std::env::temp_dir().join(format!(
            "nanobpm-pruner-partial-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = ReadStore::open(Some(&path)).unwrap();
        for k in 1..=4u64 {
            let created = created_event(k);
            let done = Event::ProcessInstanceCompleted { instance_key: k };
            store.export(&[&created, &done]).unwrap();
        }
        let mut conn = store.prune_connection().unwrap().expect("file-backed");
        // First chunk (2 instances) is acknowledged, the second fails.
        let mut calls = 0;
        let mut hook = |_: &[String]| -> std::io::Result<()> {
            calls += 1;
            if calls == 1 {
                Ok(())
            } else {
                Err(std::io::Error::other("archive unreachable"))
            }
        };
        let err = store
            .adaptive_prune_once(&mut conn, 1, 1, 2, 4096, Some(&mut hook))
            .unwrap_err();
        assert!(matches!(err.error, super::PruneError::Archive(_)), "{err}");
        assert_eq!(err.committed.count, 2);
        assert_eq!((err.committed.min_key, err.committed.max_key), (1, 2));
        assert!(store.process_instance(1).is_none());
        assert!(store.process_instance(3).is_some());
        drop(conn);
        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn archive_records_stream_in_byte_capped_sub_batches() {
        // #1781: an eviction batch must not materialise all its records at
        // once. With a cap smaller than two records, every hook call carries
        // one record; with a roomy cap, one call carries all.
        let store = ReadStore::open(None).unwrap();
        for k in 1..=5u64 {
            seed_terminal_with_children(&store, k);
        }
        let mut calls: Vec<(usize, usize)> = Vec::new();
        {
            let mut hook = |lines: &[String]| -> std::io::Result<()> {
                calls.push((lines.len(), lines.iter().map(|l| l.len() + 1).sum()));
                Ok(())
            };
            let mut conn = store.conn.lock().unwrap();
            let s =
                super::prune_oldest_terminal(&mut conn, 3, Some(&mut hook), &store.write_lock, 1)
                    .unwrap();
            assert_eq!(s.count, 3);
        }
        assert_eq!(calls.len(), 3, "a record larger than the cap goes alone");
        assert!(calls.iter().all(|(n, _)| *n == 1));
        let one = calls[0].1;
        calls.clear();
        {
            let mut hook = |lines: &[String]| -> std::io::Result<()> {
                calls.push((lines.len(), lines.iter().map(|l| l.len() + 1).sum()));
                Ok(())
            };
            let mut conn = store.conn.lock().unwrap();
            // Room for exactly one record per call plus slack, never two.
            let cap = one + one / 2;
            super::prune_oldest_terminal(&mut conn, 2, Some(&mut hook), &store.write_lock, cap)
                .unwrap();
            assert!(calls.iter().all(|(_, b)| *b <= cap), "{calls:?}");
        }
        assert_eq!(calls.len(), 2);
    }

    #[test]
    fn archive_io_runs_without_the_projection_write_lock() {
        // #1781: archive I/O (gzip + fsync) must never hold the write lock the
        // exporter needs, or a slow archive stalls projection.
        let store = ReadStore::open(None).unwrap();
        seed_terminal_with_children(&store, 1);
        let mut lock_free_during_hook = None;
        {
            let lock = &store.write_lock;
            let mut hook = |_: &[String]| -> std::io::Result<()> {
                lock_free_during_hook = Some(lock.try_lock().is_ok());
                Ok(())
            };
            let mut conn = store.conn.lock().unwrap();
            let s = super::prune_oldest_terminal(
                &mut conn,
                10,
                Some(&mut hook),
                lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap();
            assert_eq!(s.count, 1);
        }
        assert_eq!(lock_free_during_hook, Some(true));
        assert!(store.process_instance(1).is_none());
    }

    #[test]
    fn archive_io_holds_no_read_snapshot_so_checkpoints_reclaim_the_wal() {
        // #1781: a slow/stalled archive hook must not pin the WAL. While every
        // hook call runs, a concurrent writer projects and a TRUNCATE
        // checkpoint must complete (busy = 0), which is impossible while the
        // pruner holds a read transaction open.
        let path = std::env::temp_dir().join(format!(
            "rm-1781-walpin-{}-{:?}.sqlite",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_file(&path);
        let store = ReadStore::open(Some(&path)).unwrap();
        for k in 1..=3u64 {
            seed_terminal_with_children(&store, k);
        }
        let mut busy: Vec<i64> = Vec::new();
        {
            let writer = rusqlite::Connection::open(&path).unwrap();
            let mut hook = |_: &[String]| -> std::io::Result<()> {
                writer
                    .execute(
                        "UPDATE variables SET value = value WHERE instance_key = 99",
                        [],
                    )
                    .unwrap();
                let b: i64 = writer
                    .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
                    .unwrap();
                busy.push(b);
                Ok(())
            };
            let mut conn = store.prune_connection().unwrap().unwrap();
            // Cap 1 forces one hook call per record: every call is checked.
            let s =
                super::prune_oldest_terminal(&mut conn, 10, Some(&mut hook), &store.write_lock, 1)
                    .unwrap();
            assert_eq!(s.count, 3);
        }
        assert_eq!(busy, vec![0, 0, 0], "a read snapshot spanned archive I/O");
        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn an_update_projected_during_archive_io_is_not_deleted_unarchived() {
        // #1781: terminal instances still accept `SetVariables`; an update that
        // lands between phase 1 (archive) and phase 2 (delete) must not be
        // deleted, since the archive holds only the earlier snapshot.
        let path = std::env::temp_dir().join(format!(
            "rm-1781-race-{}-{:?}.sqlite",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_file(&path);
        let store = ReadStore::open(Some(&path)).unwrap();
        seed_terminal_with_children(&store, 1);
        let mut archived = Vec::new();
        {
            let writer = rusqlite::Connection::open(&path).unwrap();
            let mut hook = |lines: &[String]| -> std::io::Result<()> {
                archived.extend_from_slice(lines);
                writer
                    .execute(
                        "UPDATE variables SET value = '\"o-updated\"' WHERE instance_key = 1",
                        [],
                    )
                    .unwrap();
                Ok(())
            };
            let mut conn = store.prune_connection().unwrap().unwrap();
            let s = super::prune_oldest_terminal(
                &mut conn,
                10,
                Some(&mut hook),
                &store.write_lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap();
            assert_eq!(s.count, 0, "changed record must not be deleted");
        }
        assert!(store.process_instance(1).is_some());
        assert!(!archived[0].contains("o-updated"));
        // The next sweep archives the new state, then deletes it.
        let mut second = Vec::new();
        {
            let mut hook = |lines: &[String]| -> std::io::Result<()> {
                second.extend_from_slice(lines);
                Ok(())
            };
            let mut conn = store.prune_connection().unwrap().unwrap();
            let s = super::prune_oldest_terminal(
                &mut conn,
                10,
                Some(&mut hook),
                &store.write_lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap();
            assert_eq!(s.count, 1);
        }
        assert!(second[0].contains("o-updated"));
        assert!(store.process_instance(1).is_none());
        drop(store);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// A format-1 record exactly as the first archive-writing build emitted it.
    /// Frozen: never edit it. When the format is bumped, this must still decode.
    const FROZEN_FORMAT_1_RECORD: &str = r#"{"format":1,"instanceKey":9223372036854775850,"tables":{"process_instances":[{"key":-9223372036854775766,"state":2,"process_definition_id":"p"}],"variables":[{"instance_key":-9223372036854775766,"name":"orderId","value":"\"o-1\""}]}}"#;

    #[test]
    fn a_frozen_format_1_record_stays_readable() {
        let rec = super::decode_archive_record(FROZEN_FORMAT_1_RECORD).unwrap();
        assert_eq!(rec.format, 1);
        assert_eq!(rec.instance_key, (1u64 << 63) | 42);
        assert_eq!(rec.tables["variables"][0]["name"], "orderId");
    }

    #[test]
    fn records_written_now_decode_with_the_current_reader() {
        let store = ReadStore::open(None).unwrap();
        seed_terminal_with_children(&store, 3);
        let mut archived = Vec::new();
        {
            let mut hook = |lines: &[String]| -> std::io::Result<()> {
                archived.extend_from_slice(lines);
                Ok(())
            };
            let mut conn = store.conn.lock().unwrap();
            super::prune_oldest_terminal(
                &mut conn,
                10,
                Some(&mut hook),
                &store.write_lock,
                super::ARCHIVE_HOOK_MAX_BYTES,
            )
            .unwrap();
        }
        let rec = super::decode_archive_record(&archived[0]).unwrap();
        assert_eq!(rec.format, super::ARCHIVE_RECORD_FORMAT);
        assert_eq!(rec.instance_key, 3);
        assert_eq!(rec.tables["process_instances"][0]["key"], 3);
    }

    #[test]
    fn corrupt_or_unknown_records_are_typed_errors_not_panics() {
        use super::{ArchiveDecodeError as E, decode_archive_record as d};
        assert!(matches!(d("{not json"), Err(E::Malformed(_))));
        assert!(matches!(d("[1]"), Err(E::Malformed(_))));
        assert_eq!(
            d(r#"{"instanceKey":1,"tables":{}}"#),
            Err(E::Invalid("format"))
        );
        assert_eq!(
            d(r#"{"format":99,"instanceKey":1,"tables":{}}"#),
            Err(E::UnknownFormat(99))
        );
        assert_eq!(
            d(r#"{"format":1,"tables":{}}"#),
            Err(E::Invalid("instanceKey"))
        );
        assert_eq!(
            d(r#"{"format":1,"instanceKey":1,"tables":[]}"#),
            Err(E::Invalid("tables"))
        );
        assert_eq!(
            d(r#"{"format":1,"instanceKey":1,"tables":{"t":1}}"#),
            Err(E::Invalid("tables"))
        );
    }

    #[test]
    fn eviction_summary_merge_unions_ranges() {
        let mut a = super::EvictionSummary::default();
        a.merge(super::EvictionSummary {
            count: 2,
            min_key: 10,
            max_key: 20,
            min_start_ms: Some(5),
            max_start_ms: None,
        });
        a.merge(super::EvictionSummary::default());
        a.merge(super::EvictionSummary {
            count: 1,
            min_key: 3,
            max_key: 4,
            min_start_ms: Some(9),
            max_start_ms: Some(11),
        });
        assert_eq!(
            a,
            super::EvictionSummary {
                count: 3,
                min_key: 3,
                max_key: 20,
                min_start_ms: Some(5),
                max_start_ms: Some(11),
            }
        );
    }

    #[test]
    fn adaptive_prune_once_evicts_oldest_terminal_in_bounded_batches() {
        // File-backed so the pruner can open its own second connection.
        let path = std::env::temp_dir().join(format!(
            "nanobpm-pruner-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = ReadStore::open(Some(&path)).unwrap();
        // 5 terminal (keys 1..=5) + 2 active (100, 101).
        for k in 1..=5u64 {
            let created = created_event(k);
            let done = Event::ProcessInstanceCompleted { instance_key: k };
            store.export(&[&created, &done]).unwrap();
        }
        for k in [100u64, 101] {
            store.export(&[&created_event(k)]).unwrap();
        }
        let mut conn = store.prune_connection().unwrap().expect("file-backed");

        // Under budget (huge high-water): a cheap no-op, evicts nothing.
        assert_eq!(
            store
                .adaptive_prune_once(&mut conn, u64::MAX, u64::MAX, 4096, 4096, None)
                .unwrap()
                .count,
            0
        );
        assert_eq!(store.instance_count(), 7);

        // Over budget (high=low=1 forces eviction), capped at 2 deletes this wake:
        // the OLDEST two terminal (keys 1, 2) go first.
        assert_eq!(
            store
                .adaptive_prune_once(&mut conn, 1, 1, 4096, 2, None)
                .unwrap()
                .count,
            2
        );
        assert!(store.process_instance(1).is_none());
        assert!(store.process_instance(2).is_none());
        assert!(store.process_instance(3).is_some());
        assert_eq!(store.instance_count(), 5);

        // Next wake with a generous cap drains the remaining terminal (3,4,5)…
        assert_eq!(
            store
                .adaptive_prune_once(&mut conn, 1, 1, 4096, 4096, None)
                .unwrap()
                .count,
            3
        );
        // …but never the active instances.
        assert!(store.process_instance(100).is_some());
        assert!(store.process_instance(101).is_some());
        assert_eq!(store.active_instance_count(), 2);
        assert_eq!(store.instance_count(), 2);

        // Nothing terminal left: a no-op even while "over budget".
        assert_eq!(
            store
                .adaptive_prune_once(&mut conn, 1, 1, 4096, 4096, None)
                .unwrap()
                .count,
            0
        );

        drop(conn);
        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn wal_checkpoint_is_size_gated() {
        // The size-gate is what turns the former ~5/s TRUNCATE storm (a dominant
        // read-model write amplifier) into an occasional file-space reclaim: below
        // the threshold `maybe_checkpoint_wal` must be a no-op; at/above it must
        // TRUNCATE the WAL back into the main DB (shrinking the -wal sidecar).
        let path = std::env::temp_dir().join(format!(
            "nanobpm-ckptgate-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = ReadStore::open(Some(&path)).unwrap();
        // Write enough committed rows to grow the WAL sidecar past zero. The raised
        // autocheckpoint (48 MiB) will not have truncated it for this small volume.
        for k in 1..=200u64 {
            store.export(&[&created_event(k)]).unwrap();
        }
        let conn = store.prune_connection().unwrap().expect("file-backed");
        let wal_before = store.wal_len_bytes();
        assert!(wal_before > 0, "WAL should hold uncheckpointed frames");

        // Threshold above the current WAL size → gated off, no checkpoint, WAL unchanged.
        assert!(!store.checkpoint_wal_if_larger_than(&conn, wal_before + 1));
        assert_eq!(
            store.wal_len_bytes(),
            wal_before,
            "no-op must not shrink WAL"
        );

        // Threshold at/below the WAL size → checkpoint runs and TRUNCATE shrinks it.
        assert!(store.checkpoint_wal_if_larger_than(&conn, 1));
        assert!(
            store.wal_len_bytes() < wal_before,
            "TRUNCATE checkpoint must reclaim WAL file space"
        );

        drop(conn);
        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn export_waits_on_the_shared_write_lock_instead_of_erroring() {
        // Regression for #97: the exporter and the adaptive pruner are two
        // independent WAL writers. With only SQLite's `busy_timeout` a long
        // pruner write would surface to the exporter as `database is locked`
        // (dropped/retried batch). The shared in-process `write_lock` must turn
        // that into a clean wait: while the lock is held, `export` blocks and
        // then succeeds — it never errors.
        let path = std::env::temp_dir().join(format!(
            "nanobpm-writelock-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = std::sync::Arc::new(ReadStore::open(Some(&path)).unwrap());

        // Hold the write lock, mimicking a pruner mid delete+checkpoint.
        let guard = store.write_lock.lock().expect("write lock");

        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handle = {
            let store = store.clone();
            let done = done.clone();
            std::thread::spawn(move || {
                let created = created_event(1);
                // Blocks on `write_lock` until the main thread releases it; must
                // return Ok (no `database is locked`).
                store.export(&[&created]).expect("export must not error");
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        };

        // While the lock is held the export cannot have completed.
        std::thread::sleep(std::time::Duration::from_millis(150));
        assert!(
            !done.load(std::sync::atomic::Ordering::SeqCst),
            "export completed while the write lock was held — it did not serialize"
        );

        // Release; the export now proceeds and commits.
        drop(guard);
        handle.join().expect("export thread panicked");
        assert!(done.load(std::sync::atomic::Ordering::SeqCst));
        assert!(store.process_instance(1).is_some());

        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn reset_waits_on_the_shared_write_lock_instead_of_erroring() {
        // Regression guard: `reset` runs destructive DDL (drop-all + recreate)
        // and is one more independent WAL writer alongside the exporter and the
        // adaptive pruner. Like `export`/`advance_exported` it must serialize on
        // the shared in-process `write_lock`, so a `reset` racing a pruner mid
        // delete+checkpoint blocks cleanly instead of tripping
        // `database is locked`.
        let path = std::env::temp_dir().join(format!(
            "nanobpm-resetlock-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = std::sync::Arc::new(ReadStore::open(Some(&path)).unwrap());

        let guard = store.write_lock.lock().expect("write lock");

        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handle = {
            let store = store.clone();
            let done = done.clone();
            std::thread::spawn(move || {
                store.reset().expect("reset must not error");
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        };

        std::thread::sleep(std::time::Duration::from_millis(150));
        assert!(
            !done.load(std::sync::atomic::Ordering::SeqCst),
            "reset completed while the write lock was held — it did not serialize"
        );

        drop(guard);
        handle.join().expect("reset thread panicked");
        assert!(done.load(std::sync::atomic::Ordering::SeqCst));

        drop(store);
        std::fs::remove_file(&path).ok();
        std::fs::remove_file(path.with_extension("sqlite-wal")).ok();
        std::fs::remove_file(path.with_extension("sqlite-shm")).ok();
    }

    #[test]
    fn terminal_state_predicate_is_derived_from_the_canonical_state_codes() {
        use nanobpmn_engine_core::ProcessInstanceState;

        use super::{
            TERMINAL_INSTANCE_STATE_CODES, instance_state_code, instance_state_from,
            terminal_state_predicate,
        };

        // Drift guard (issue #831): every terminal-selection query (eviction,
        // adaptive pruning, terminal-archive copy/backfill) must build its
        // `state IN (...)` predicate from `TERMINAL_INSTANCE_STATE_CODES`, which
        // is itself derived from `instance_state_code`. If the enum-to-int codes
        // ever change, this predicate follows automatically instead of a magic
        // `state IN (1, 2)` literal silently drifting out of sync.
        assert_eq!(
            TERMINAL_INSTANCE_STATE_CODES,
            [
                instance_state_code(ProcessInstanceState::Completed),
                instance_state_code(ProcessInstanceState::Terminated),
            ]
        );
        // The two codes must map back to genuinely terminal states, never to a
        // live (`Active`) or transient (`Terminating`) one.
        for code in TERMINAL_INSTANCE_STATE_CODES {
            assert!(matches!(
                instance_state_from(code),
                ProcessInstanceState::Completed | ProcessInstanceState::Terminated
            ));
        }
        let [completed, terminated] = TERMINAL_INSTANCE_STATE_CODES;
        assert_eq!(
            terminal_state_predicate("state"),
            format!("state IN ({completed}, {terminated})")
        );
    }

    #[test]
    fn endtimeless_terminal_job_predicate_is_derived_from_the_canonical_job_codes() {
        use nanobpmn_engine_core::JobState;

        use super::{
            ENDTIMELESS_TERMINAL_JOB_STATE_CODES, endtimeless_terminal_job_predicate,
            job_state_code, job_state_from,
        };

        // Drift guard: the `lastUpdateTime`-freeze arm (#1344) in every
        // subsequent-event job projection (JobLockExpired, JobFailed,
        // JobErrorThrown, JobRetriesUpdated, JobTimeoutUpdated) builds its
        // `state IN (...)` predicate from `ENDTIMELESS_TERMINAL_JOB_STATE_CODES`,
        // itself derived from `job_state_code`. If the enum-to-int codes are ever
        // renumbered the SQL follows automatically instead of a magic
        // `state IN (2, 3)` literal silently freezing the wrong states.
        assert_eq!(
            ENDTIMELESS_TERMINAL_JOB_STATE_CODES,
            [
                job_state_code(JobState::Failed),
                job_state_code(JobState::Errored),
            ]
        );
        // The two codes must map back to the genuinely terminal, `endTime`-less
        // states, never to a live or completed/canceled (`endTime`-bearing) one.
        for code in ENDTIMELESS_TERMINAL_JOB_STATE_CODES {
            assert!(matches!(
                job_state_from(code),
                JobState::Failed | JobState::Errored
            ));
        }
        let [failed, errored] = ENDTIMELESS_TERMINAL_JOB_STATE_CODES;
        assert_eq!(
            endtimeless_terminal_job_predicate("state"),
            format!("state IN ({failed}, {errored})")
        );
    }

    /// #1939: `variableKey` must be globally unique across the gateway's shards
    /// and independent of how instances are split across them. Two stores each
    /// projecting a different instance must not mint the same key, and a store
    /// projecting both must mint exactly the keys the two shards did.
    #[test]
    fn variable_keys_are_unique_across_shards_and_shard_split_independent() {
        use nanobpmn_engine_core::{Value, compose_key, partition_of};

        let vars = |instance_key: super::Key| Event::VariablesUpdated {
            instance_key,
            variables: std::collections::BTreeMap::from([
                ("a".to_string(), Value::Int(1)),
                ("b".to_string(), Value::Int(2)),
            ]),
        };
        let (i1, i2) = (compose_key(1, 7), compose_key(2, 7));
        let project = |keys: &[super::Key]| {
            let store = ReadStore::open(None).unwrap();
            for &k in keys {
                store.export(&[&created_event(k), &vars(k)]).unwrap();
            }
            let mut out: Vec<(super::Key, String, super::Key)> = store
                .variables()
                .into_iter()
                .map(|r| (r.scope_key, r.name, r.key))
                .collect();
            out.sort();
            out
        };
        let mut sharded = project(&[i1]);
        sharded.extend(project(&[i2]));
        sharded.sort();
        let keys: std::collections::BTreeSet<_> = sharded.iter().map(|r| r.2).collect();
        assert_eq!(
            keys.len(),
            4,
            "variable keys collide across shards: {sharded:?}"
        );
        for (scope, _, key) in &sharded {
            assert_eq!(
                partition_of(*key),
                partition_of(*scope),
                "key routes to its shard"
            );
        }
        assert_eq!(
            project(&[i1, i2]),
            sharded,
            "keys depend on the shard split"
        );
        // Re-projection keeps the key; an update overwrites the value in place.
        let store = ReadStore::open(None).unwrap();
        store.export(&[&created_event(i1), &vars(i1)]).unwrap();
        let snap = |s: &ReadStore| -> Vec<(super::Key, String, String)> {
            s.variables()
                .into_iter()
                .map(|r| (r.key, r.name, r.value))
                .collect()
        };
        let before = snap(&store);
        store.export(&[&vars(i1)]).unwrap();
        assert_eq!(snap(&store), before);
    }

    /// #1939: a store written before v22 (AUTOINCREMENT keys) is re-keyed into the
    /// derived key space on open.
    #[test]
    fn legacy_autoincrement_variable_keys_are_rekeyed_on_upgrade() {
        let dir = std::env::temp_dir().join(format!("rm-1939-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.db");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO variables (key, instance_key, scope_key, name, value, \
                 process_definition_id, process_definition_key) VALUES (1, 9, 9, 'x', '1', 'p', '1')",
                [],
            )
            .unwrap();
            conn.execute("UPDATE meta SET v = 21 WHERE k = 'schema_version'", [])
                .unwrap();
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        let rows = store.variables();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key, super::derive_variable_key(9, "x"));
        assert_eq!(rows[0].value, "1");
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1939: a re-key that fails part-way rolls back, so no durable variable
    /// row is lost (the journal will not replay them below `exported_position`).
    #[test]
    fn interrupted_variable_rekey_loses_no_rows() {
        let store = ReadStore::open(None).unwrap();
        let conn = store.conn.lock().unwrap();
        conn.execute_batch(
            "INSERT INTO variables (key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key) VALUES \
             (1, 9, 9, 'a', '1', 'p', '1'), (2, 9, 9, 'b', '2', 'p', '1'); \
             CREATE TEMP TRIGGER fail_b BEFORE INSERT ON main.variables \
             WHEN NEW.name = 'b' BEGIN SELECT RAISE(ABORT, 'boom'); END;",
        )
        .unwrap();
        assert!(super::rekey_variables(&conn).is_err());
        let rows: Vec<(i64, String)> = conn
            .prepare("SELECT key, name FROM variables ORDER BY key")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(rows, vec![(1, "a".to_string()), (2, "b".to_string())]);
        // The TEMP copy is gone, so a retried migration starts clean.
        conn.execute_batch("DROP TRIGGER fail_b;").unwrap();
        super::rekey_variables(&conn).unwrap();
        let n: i64 = conn
            .query_row("SELECT COUNT(*) FROM variables", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 2);
    }

    #[test]
    fn scoped_variables_are_projected_under_their_own_scope_key() {
        use nanobpmn_engine_core::Value;

        let store = ReadStore::open(None).unwrap();
        let instance_key: super::Key = 1;
        let scope_key: super::Key = 50; // a sub-process / MI-child element instance
        store.export(&[&created_event(instance_key)]).unwrap();

        // A root-scope write and a nested-scope write of the SAME name.
        store
            .export(&[
                &Event::VariablesUpdated {
                    instance_key,
                    variables: std::collections::BTreeMap::from([(
                        "amount".to_string(),
                        Value::Int(10),
                    )]),
                },
                &Event::ScopedVariablesUpdated {
                    instance_key,
                    scope_key,
                    variables: std::collections::BTreeMap::from([
                        ("amount".to_string(), Value::Int(20)),
                        ("item".to_string(), Value::Int(7)),
                    ]),
                },
            ])
            .unwrap();

        let mut rows = store.instance_variables(instance_key);
        rows.sort_by_key(|a| (a.scope_key, a.name.clone()));
        // Three distinct rows: root `amount`, scoped `amount`, scoped `item` —
        // the same name coexists across scopes because UNIQUE is (scope_key, name).
        assert_eq!(rows.len(), 3);

        let root_amount = rows
            .iter()
            .find(|r| r.scope_key == instance_key && r.name == "amount")
            .expect("root amount");
        assert_eq!(root_amount.value, "10");

        let scoped_amount = rows
            .iter()
            .find(|r| r.scope_key == scope_key && r.name == "amount")
            .expect("scoped amount");
        assert_eq!(scoped_amount.value, "20");
        assert_eq!(scoped_amount.instance_key, instance_key);

        let scoped_item = rows
            .iter()
            .find(|r| r.scope_key == scope_key && r.name == "item")
            .expect("scoped item");
        assert_eq!(scoped_item.value, "7");

        // Re-writing the nested scope updates in place (keeps its key/scope).
        let before = scoped_amount.key;
        store
            .export(&[&Event::ScopedVariablesUpdated {
                instance_key,
                scope_key,
                variables: std::collections::BTreeMap::from([(
                    "amount".to_string(),
                    Value::Int(99),
                )]),
            }])
            .unwrap();
        let after = store
            .instance_variables(instance_key)
            .into_iter()
            .find(|r| r.scope_key == scope_key && r.name == "amount")
            .unwrap();
        assert_eq!(after.key, before, "upsert keeps the variable key");
        assert_eq!(after.value, "99");
    }

    /// #1724: a multi-instance child's locals (`item`, `loopCounter`, its
    /// input-mapped values) arrive only in `MultiInstanceChildActivated.local_variables`.
    /// They must be projected under the child's scope key — searchable exactly
    /// like any other scoped variable — identically on the live export, a full
    /// journal replay, and a snapshot-recovery reseed.
    #[test]
    fn multi_instance_child_locals_are_projected_live_replayed_and_reseeded() {
        use nanobpmn_engine_core::{
            Command, Engine, EngineSnapshot, IoMapping, Mapping, MultiInstance, ProcessBuilder,
            Value,
        };

        let def = ProcessBuilder::new("mi-locals")
            .start_event("start")
            .service_task("work", "w")
            .with_multi_instance(
                "work",
                MultiInstance {
                    input_collection: "=items".to_string(),
                    input_element: Some("item".to_string()),
                    output_collection: None,
                    output_element: None,
                    completion_condition: None,
                    cancel_remaining_instances: true,
                    sequential: false,
                },
            )
            .with_io(
                "work",
                IoMapping {
                    inputs: vec![Mapping {
                        source: "=item * 10".to_string(),
                        target: "scaled".to_string(),
                    }],
                    outputs: Vec::new(),
                },
            )
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut journal: Vec<Event> = Vec::new();
        journal.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
        journal.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "mi-locals",
                    std::collections::BTreeMap::from([(
                        "items".to_string(),
                        Value::List(vec![Value::Int(1), Value::Int(2)]),
                    )]),
                ))
                .unwrap(),
        );
        let inst = journal.iter().find_map(|e| e.instance_key()).unwrap();
        let children: Vec<super::Key> = journal
            .iter()
            .filter_map(|e| match e {
                Event::MultiInstanceChildActivated { child_key, .. } => Some(*child_key),
                _ => None,
            })
            .collect();
        assert_eq!(children.len(), 2);

        // (scope, name, value) for the child scopes, sorted.
        let child_locals = |store: &ReadStore| {
            let mut rows: Vec<(super::Key, String, String)> = store
                .instance_variables(inst)
                .into_iter()
                .filter(|r| children.contains(&r.scope_key))
                .map(|r| (r.scope_key, r.name, r.value))
                .collect();
            rows.sort();
            rows
        };
        let mut want = Vec::new();
        for (child, item) in children.iter().zip([1, 2]) {
            want.push((*child, "item".to_string(), item.to_string()));
            want.push((*child, "loopCounter".to_string(), item.to_string()));
            want.push((*child, "scaled".to_string(), (item * 10).to_string()));
        }
        want.sort();

        let live = ReadStore::open(None).unwrap();
        for e in &journal {
            live.export(&[e]).unwrap();
        }
        assert_eq!(child_locals(&live), want, "live export");

        let replayed = ReadStore::open(None).unwrap();
        let refs: Vec<&Event> = journal.iter().collect();
        replayed.export(&refs).unwrap();
        assert_eq!(child_locals(&replayed), want, "journal replay");

        let bytes = serde_json::to_vec(&Engine::replay(journal.clone()).snapshot()).unwrap();
        let decoded: EngineSnapshot = serde_json::from_slice(&bytes).unwrap();
        let reseeded = ReadStore::open(None).unwrap();
        reseeded
            .seed_from_engine_state(Engine::from_snapshot(decoded).state())
            .unwrap();
        assert_eq!(child_locals(&reseeded), want, "snapshot recovery");
    }
}

#[cfg(test)]
mod decision_deletion_tests {
    use nanobpmn_engine_core::dmn::{DecisionType, EvaluatedDecision};
    use nanobpmn_engine_core::{Event, Value};

    use super::ReadStore;

    /// Root decision definition key every [`evaluated_event`] evaluates.
    const ROOT_DECISION_KEY: u64 = 9_000;

    /// A DecisionEvaluated for process instance `instance_key` (`0` =
    /// standalone) with its own minted evaluation key `eval_key`, carrying `n`
    /// evaluated decisions stamped with their definition key/version (so it
    /// projects `n` decision-instance rows).
    fn evaluated_event(instance_key: u64, eval_key: u64, n: usize) -> Event {
        let evaluated_decisions = (0..n)
            .map(|i| EvaluatedDecision {
                decision_id: format!("d{i}"),
                decision_name: format!("Decision {i}"),
                decision_type: DecisionType::DecisionTable,
                decision_output: Value::Int(i as i64),
                evaluated_inputs: Vec::new(),
                matched_rules: Vec::new(),
                decision_key: ROOT_DECISION_KEY + i as u64,
                decision_version: 1,
            })
            .collect();
        Event::DecisionEvaluated {
            instance_key,
            element_instance_key: if instance_key == 0 {
                0
            } else {
                instance_key + 1
            },
            element_id: if instance_key == 0 {
                String::new()
            } else {
                "brt".to_string()
            },
            decision_key: ROOT_DECISION_KEY,
            decision_id: "d0".to_string(),
            decision_output: Value::Int(0),
            evaluated_decisions,
            evaluated_at: 123,
            decision_evaluation_key: eval_key,
            failure: None,
            decision_requirements_key: 77,
            decision_requirements_id: "drg".to_string(),
        }
    }

    /// The same evaluation as a journal written before #1292 records it: no
    /// evaluation key, no DRG, unstamped decisions.
    fn legacy_evaluated_event(instance_key: u64, n: usize) -> Event {
        let Event::DecisionEvaluated {
            instance_key,
            element_instance_key,
            element_id,
            decision_key,
            decision_id,
            decision_output,
            mut evaluated_decisions,
            evaluated_at,
            ..
        } = evaluated_event(instance_key, 0, n)
        else {
            unreachable!()
        };
        for d in &mut evaluated_decisions {
            d.decision_key = 0;
            d.decision_version = 0;
        }
        Event::DecisionEvaluated {
            instance_key,
            element_instance_key,
            element_id,
            decision_key,
            decision_id,
            decision_output,
            evaluated_decisions,
            evaluated_at,
            decision_evaluation_key: 0,
            failure: None,
            decision_requirements_key: 0,
            decision_requirements_id: String::new(),
        }
    }

    /// #1292: two evaluations of the same decision in the same instance are
    /// two decision instances (they used to share the definition-keyed rows).
    #[test]
    fn repeat_evaluations_of_one_decision_are_distinct_decision_instances() {
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[&evaluated_event(5, 100, 2), &evaluated_event(5, 200, 2)])
            .unwrap();
        let first = store.decision_instances_by_evaluation_key(100);
        let second = store.decision_instances_by_evaluation_key(200);
        assert_eq!((first.len(), second.len()), (2, 2));
        let keys: Vec<_> = first
            .iter()
            .chain(&second)
            .map(|r| r.eval_instance_key.as_str())
            .collect();
        assert_eq!(keys, ["100-1", "100-2", "200-1", "200-2"]);
        assert!(
            first
                .iter()
                .chain(&second)
                .all(|r| r.root_decision_key == ROOT_DECISION_KEY && r.state == "EVALUATED")
        );
    }

    /// Rows report the definition the engine stamped (the evaluated DRG
    /// version), never the latest deployment of the id.
    #[test]
    fn rows_report_the_stamped_definition_and_drg() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&evaluated_event(5, 100, 2)]).unwrap();
        let rows = store.decision_instances_by_evaluation_key(100);
        let got: Vec<_> = rows
            .iter()
            .map(|r| {
                (
                    r.decision_key,
                    r.version,
                    r.decision_requirements_key,
                    r.decision_requirements_id.as_str(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                (ROOT_DECISION_KEY, 1, 77, "drg"),
                (ROOT_DECISION_KEY + 1, 1, 77, "drg")
            ]
        );
    }

    /// A failed evaluation's trail ends with the decision that failed: only
    /// that row is FAILED and carries the failure (Zeebe exporter parity).
    #[test]
    fn failed_evaluation_marks_only_the_last_row_failed() {
        let store = ReadStore::open(None).unwrap();
        let Event::DecisionEvaluated {
            instance_key,
            element_instance_key,
            element_id,
            decision_key,
            decision_id,
            decision_output,
            evaluated_decisions,
            evaluated_at,
            decision_evaluation_key,
            decision_requirements_key,
            decision_requirements_id,
            ..
        } = evaluated_event(5, 100, 2)
        else {
            unreachable!()
        };
        store
            .export(&[&Event::DecisionEvaluated {
                instance_key,
                element_instance_key,
                element_id,
                decision_key,
                decision_id,
                decision_output,
                evaluated_decisions,
                evaluated_at,
                decision_evaluation_key,
                failure: Some(nanobpmn_engine_core::dmn::EvaluationFailure {
                    message: "boom".to_string(),
                    failed_decision_id: "d1".to_string(),
                }),
                decision_requirements_key,
                decision_requirements_id,
            }])
            .unwrap();
        let rows = store.decision_instances_by_evaluation_key(100);
        let got: Vec<_> = rows
            .iter()
            .map(|r| (r.state.as_str(), r.evaluation_failure.as_deref()))
            .collect();
        assert_eq!(got, [("EVALUATED", None), ("FAILED", Some("boom"))]);
    }

    /// A standalone evaluation (no process instance) is a decision instance too.
    #[test]
    fn standalone_evaluation_projects_instance_less_rows() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&evaluated_event(0, 300, 1)]).unwrap();
        let rows = store.decision_instances_by_evaluation_key(300);
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].instance_key, rows[0].element_instance_key), (0, 0));
        assert_eq!(rows[0].process_definition_key, "");
        assert_eq!(rows[0].business_id, None);
        // ...and it is deletable through its own evaluation key.
        store
            .export(&[&Event::DecisionInstanceDeleted {
                instance_key: 0,
                decision_evaluation_key: 300,
            }])
            .unwrap();
        assert!(store.decision_instances_by_evaluation_key(300).is_empty());
    }

    /// Pre-#1292 journals: an evaluation is identified by its element instance
    /// key, and a legacy deletion (which named the root decision *definition*
    /// key) retracts only the owning instance's rows of that decision.
    #[test]
    fn legacy_records_key_by_element_instance_and_delete_per_instance() {
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[&legacy_evaluated_event(5, 2), &legacy_evaluated_event(9, 1)])
            .unwrap();
        // Element instance keys are instance_key + 1.
        assert_eq!(store.decision_instances_by_evaluation_key(6).len(), 2);
        assert!(store.decision_instance("6-1").is_some());
        assert_eq!(store.decision_instances_by_evaluation_key(10).len(), 1);
        store
            .export(&[&Event::DecisionInstanceDeleted {
                instance_key: 5,
                decision_evaluation_key: ROOT_DECISION_KEY,
            }])
            .unwrap();
        assert!(store.decision_instances_by_evaluation_key(6).is_empty());
        assert_eq!(
            store.decision_instances_by_evaluation_key(10).len(),
            1,
            "a legacy deletion stays within its instance"
        );
    }

    /// Every artifact snapshots the owning instance's `businessId` when it is
    /// created: a later assignment must NOT retroactively enrich artifacts that
    /// already existed (Camunda 8.10 contract, #1295 review).
    #[test]
    fn artifacts_snapshot_the_business_id_current_at_their_creation() {
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        let job = |job_key| Event::JobCreated {
            job_key,
            instance_key: 7,
            element_instance_key: 70,
            element_id: "task".into(),
            job_type: "t".into(),
            created_at: 0,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let task = |user_task_key| Event::UserTaskCreated {
            user_task_key,
            instance_key: 7,
            element_instance_key: 71,
            element_id: "ut".into(),
            created_at: 0,
            assignee: None,
            candidate_groups: Vec::new(),
            candidate_users: Vec::new(),
            due_date: None,
            follow_up_date: None,
            priority: 50,
            form_key: None,
            external_form_reference: None,
        };
        let sub = |subscription_key| Event::MessageSubscriptionCreated {
            start_message_key: None,
            subscription_key,
            instance_key: 7,
            element_instance_key: 72,
            element_id: "catch".into(),
            message_name: "m".into(),
            correlation_key: "k".into(),
            kind: MessageSubscriptionKind::IntermediateCatch,
        };
        let correlate = |subscription_key, message_key| Event::MessageCorrelated {
            subscription_key,
            message_key,
            instance_key: 7,
            element_instance_key: 72,
            element_id: "catch".into(),
            variables: std::collections::BTreeMap::new(),
            boundary_element_id: None,
        };
        let created = Event::ProcessInstanceCreated {
            instance_key: 7,
            process_id: "p".into(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        // Before the assignment: one of each artifact, plus a correlation.
        store
            .export(&[
                &created,
                &job(1),
                &task(2),
                &sub(3),
                &sub(4),
                &correlate(3, 30),
                &evaluated_event(7, 100, 1),
            ])
            .unwrap();
        store
            .export(&[&Event::ProcessInstanceBusinessIdAssigned {
                instance_key: 7,
                business_id: "order-9".into(),
            }])
            .unwrap();
        // After it: one more of each.
        store
            .export(&[
                &job(11),
                &task(12),
                &sub(13),
                &correlate(4, 40),
                &evaluated_event(7, 200, 1),
            ])
            .unwrap();

        let bid = |v: Option<String>| v;
        let order = Some("order-9".to_string());
        let jobs = store.jobs();
        let job_bid = |k| {
            bid(jobs
                .iter()
                .find(|j| j.key == k)
                .unwrap()
                .business_id
                .clone())
        };
        assert_eq!((job_bid(1), job_bid(11)), (None, order.clone()));
        let tasks = store.user_tasks();
        let task_bid = |k| {
            bid(tasks
                .iter()
                .find(|t| t.key == k)
                .unwrap()
                .business_id
                .clone())
        };
        assert_eq!((task_bid(2), task_bid(12)), (None, order.clone()));
        let subs = store.message_subscriptions();
        let sub_bid = |k| {
            bid(subs
                .iter()
                .find(|s| s.subscription_key == k)
                .unwrap()
                .business_id
                .clone())
        };
        // Sub 4 was opened before the assignment (it correlated after it).
        assert_eq!((sub_bid(13), subs.len()), (order.clone(), 1));
        let corr = store.correlated_message_subscriptions();
        let corr_bid = |k| {
            bid(corr
                .iter()
                .find(|c| c.message_key == k)
                .unwrap()
                .business_id
                .clone())
        };
        // A correlation record is created when the message correlates.
        assert_eq!((corr_bid(30), corr_bid(40)), (None, order.clone()));
        let dec_bid = |k| {
            store.decision_instances_by_evaluation_key(k)[0]
                .business_id
                .clone()
        };
        assert_eq!((dec_bid(100), dec_bid(200)), (None, order));
    }

    #[test]
    fn decision_instance_deleted_retracts_all_rows_of_the_evaluation() {
        let store = ReadStore::open(None).unwrap();
        // Two evaluations: eval_key 100 (2 decisions) and eval_key 200 (1 decision).
        store.export(&[&evaluated_event(5, 100, 2)]).unwrap();
        store.export(&[&evaluated_event(9, 200, 1)]).unwrap();

        assert_eq!(store.decision_instances_by_evaluation_key(100).len(), 2);
        assert!(store.decision_instance("100-1").is_some());
        assert!(store.decision_instance("100-2").is_some());
        assert_eq!(store.decision_instances_by_evaluation_key(200).len(), 1);

        // Delete evaluation 100: both of its rows go, evaluation 200 is untouched.
        store
            .export(&[&Event::DecisionInstanceDeleted {
                instance_key: 5,
                decision_evaluation_key: 100,
            }])
            .unwrap();

        assert!(store.decision_instances_by_evaluation_key(100).is_empty());
        assert!(store.decision_instance("100-1").is_none());
        assert!(store.decision_instance("100-2").is_none());
        assert_eq!(
            store.decision_instances_by_evaluation_key(200).len(),
            1,
            "deleting one evaluation must not touch another"
        );
    }

    #[test]
    fn decision_instance_deleted_is_idempotent() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&evaluated_event(5, 100, 2)]).unwrap();

        let del = Event::DecisionInstanceDeleted {
            instance_key: 5,
            decision_evaluation_key: 100,
        };
        store.export(&[&del]).unwrap();
        // Re-delivery (replay/broadcast) of the same deletion is inert, not an error.
        store.export(&[&del]).unwrap();
        // A deletion for an evaluation that never existed is also a harmless no-op.
        store
            .export(&[&Event::DecisionInstanceDeleted {
                instance_key: 7,
                decision_evaluation_key: 999,
            }])
            .unwrap();

        assert!(store.decision_instances_by_evaluation_key(100).is_empty());
    }
}

#[cfg(test)]
mod element_instance_tests {
    use std::collections::{BTreeMap, HashMap};

    use nanobpmn_engine_core::{Event, JobKind, JobState, Key, ProcessBuilder};

    use super::{ElementInstanceState, ReadStore};

    const DEF_KEY: u64 = 500;
    const INST: u64 = 1000;
    const TASK_EI: u64 = 1001;

    /// Deploys a process `p` with a named service task `t`, so the projector can
    /// resolve the task's `type`/`elementName` from `definition_elements`.
    fn deploy() -> Event {
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .service_task("t", "worker")
            .with_name("t", "My Task")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: DEF_KEY,
            version: 1,
            process: def,
        }
    }

    fn created() -> Event {
        Event::ProcessInstanceCreated {
            instance_key: INST,
            process_id: "p".to_string(),
            variables: BTreeMap::new(),
            created_at: 1,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    #[test]
    fn projects_call_activity_parent_linkage_into_the_process_instance_row() {
        // The C8 `parentProcessInstanceKey` / `parentElementInstanceKey` surface is
        // consumer-facing, so a regression that dropped these columns from the
        // projection would be silent. Assert a `ProcessInstanceCreated` carrying
        // parent linkage round-trips into the row (and that the default top-level
        // create leaves both `None`).
        let store = ReadStore::open(None).unwrap();
        const CHILD: u64 = 2000;
        const CALL_EI: u64 = 1002;
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::ProcessInstanceCreated {
                    instance_key: CHILD,
                    process_id: "p".to_string(),
                    variables: BTreeMap::new(),
                    created_at: 2,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: DEF_KEY,
                    version: 1,
                    parent_process_instance_key: Some(INST),
                    parent_element_instance_key: Some(CALL_EI),
                },
            ])
            .unwrap();

        let child = store.process_instance(CHILD).expect("child row exists");
        assert_eq!(child.parent_process_instance_key, Some(INST));
        assert_eq!(child.parent_element_instance_key, Some(CALL_EI));

        let parent = store.process_instance(INST).expect("parent row exists");
        assert_eq!(parent.parent_process_instance_key, None);
        assert_eq!(parent.parent_element_instance_key, None);
    }

    #[test]
    fn activating_only_element_is_scoped_and_legacy_zero_keeps_known_scope() {
        // A token parked in ACTIVATING on an activation-time incident never
        // emits ElementActivated: its scope must come from ElementActivating.
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        let activating = |scope| Event::ElementActivating {
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "t".to_string(),
            scope,
            race: None,
        };
        store.export(&[&activating(77)]).unwrap();
        assert_eq!(store.element_instance(TASK_EI).unwrap().scope_key, 77);
        // A legacy (default-zero) record must not clobber the known scope.
        store.export(&[&activating(0)]).unwrap();
        assert_eq!(store.element_instance(TASK_EI).unwrap().scope_key, 77);
    }

    #[test]
    fn projects_activate_complete_terminate_and_incident_linkage() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();

        // Activation materializes an ACTIVE row with resolved type + name.
        store
            .export(&[
                &Event::ElementActivating {
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    scope: 0,
                    race: None,
                },
                &Event::ElementActivated {
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    scope: 0,
                },
            ])
            .unwrap();

        let row = store.element_instance(TASK_EI).expect("row exists");
        assert_eq!(row.instance_key, INST);
        assert_eq!(row.element_id, "t");
        assert_eq!(row.element_name.as_deref(), Some("My Task"));
        assert_eq!(row.element_type, "SERVICE_TASK");
        assert_eq!(row.state, ElementInstanceState::Active);
        assert_eq!(row.process_definition_key, DEF_KEY.to_string());
        assert!(row.end_date_ms.is_none());
        assert!(!row.has_incident);

        // An incident on the element links back by key and flips has_incident.
        store
            .export(&[&Event::IncidentRaised {
                incident_key: 7,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "t".to_string(),
                kind: nanobpmn_engine_core::IncidentKind::JobNoRetries,
                reason: "boom".to_string(),
                job_key: Some(42),
                created_at: 5,
                redrive: None,
            }])
            .unwrap();
        let row = store.element_instance(TASK_EI).unwrap();
        assert!(row.has_incident);
        assert_eq!(row.incident_key, Some(7));

        // Resolving the incident clears the flag.
        store
            .export(&[&Event::IncidentResolved {
                incident_key: 7,
                instance_key: INST,
                job_key: Some(42),
                resolved_at: 6,
                operation_reference: None,
            }])
            .unwrap();
        let row = store.element_instance(TASK_EI).unwrap();
        assert!(!row.has_incident);
        assert_eq!(row.incident_key, None);

        // Completion transitions to COMPLETED and stamps an end date.
        store
            .export(&[&Event::ElementCompleted {
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "t".to_string(),
            }])
            .unwrap();
        let row = store.element_instance(TASK_EI).unwrap();
        assert_eq!(row.state, ElementInstanceState::Completed);
        assert!(row.end_date_ms.is_some());
    }

    #[test]
    fn terminating_the_process_terminates_still_active_elements() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store
            .export(&[&Event::ElementActivated {
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "t".to_string(),
                scope: 0,
            }])
            .unwrap();

        store
            .export(&[&Event::ProcessInstanceTerminated { instance_key: INST }])
            .unwrap();
        let row = store.element_instance(TASK_EI).unwrap();
        assert_eq!(row.state, ElementInstanceState::Terminated);
        assert!(row.end_date_ms.is_some());
    }

    #[test]
    fn an_interrupted_element_is_terminated_not_completed() {
        // #1535: a boundary-interrupted element journals ElementTerminated;
        // the element-instance query must report TERMINATED (Camunda parity).
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store
            .export(&[&Event::ElementActivated {
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "t".to_string(),
                scope: 0,
            }])
            .unwrap();
        store
            .export(&[
                &Event::ElementTerminating {
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                },
                &Event::ElementTerminated {
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                },
            ])
            .unwrap();
        let row = store.element_instance(TASK_EI).unwrap();
        assert_eq!(row.state, ElementInstanceState::Terminated);
        assert!(row.end_date_ms.is_some());
    }

    #[test]
    fn unresolved_element_type_falls_back_to_unknown() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        // An element id not present in the deployed model (e.g. an inlined
        // call-activity child) resolves to UNKNOWN with no name.
        store
            .export(&[&Event::ElementActivated {
                instance_key: INST,
                element_instance_key: 2002,
                element_id: "mystery".to_string(),
                scope: 0,
            }])
            .unwrap();
        let row = store.element_instance(2002).unwrap();
        assert_eq!(row.element_type, "UNKNOWN");
        assert_eq!(row.element_name, None);
    }

    /// Gap #9 (issue #614): the synthetic ad-hoc inner instance
    /// (`<container>#innerInstance`) is not in the deployed model, so it must be
    /// resolved to the `AD_HOC_SUB_PROCESS_INNER_INSTANCE` element type by its id
    /// postfix rather than falling back to UNKNOWN — matching Zeebe's read model.
    #[test]
    fn adhoc_inner_instance_resolves_to_its_element_type() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        let inner_id = nanobpmn_engine_core::adhoc_inner_instance_id("agent");
        store
            .export(&[&Event::ElementActivated {
                instance_key: INST,
                element_instance_key: 2003,
                element_id: inner_id,
                scope: 0,
            }])
            .unwrap();
        let row = store.element_instance(2003).unwrap();
        assert_eq!(row.element_type, "AD_HOC_SUB_PROCESS_INNER_INSTANCE");
        assert_eq!(row.element_name, None);
    }

    /// #917: `ElementKind::CompensationThrowEvent` covers both the
    /// `<intermediateThrowEvent>` and `<endEvent>` compensation-throw flavours,
    /// disambiguated at runtime purely by outgoing-flow emptiness. The read model
    /// must expose a terminal (no-outgoing-flow) compensation throw as
    /// `END_EVENT`, and one with an outgoing flow as `INTERMEDIATE_THROW_EVENT`,
    /// rather than hard-coding both to `INTERMEDIATE_THROW_EVENT`.
    #[test]
    fn compensation_throw_end_event_flavour_classifies_as_end_event() {
        const COMP_DEF_KEY: u64 = 600;
        const COMP_INST: u64 = 1100;
        let def = ProcessBuilder::new("comp")
            .start_event("s")
            .compensation_throw_event("mid")
            .compensation_throw_event("term")
            .connect("s", "mid")
            .connect("mid", "term")
            .build()
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &Event::ProcessDeployed {
                    deployment_key: 2,
                    process_definition_key: COMP_DEF_KEY,
                    version: 1,
                    process: def,
                },
                &Event::ProcessInstanceCreated {
                    instance_key: COMP_INST,
                    process_id: "comp".to_string(),
                    variables: BTreeMap::new(),
                    created_at: 1,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: COMP_DEF_KEY,
                    version: 1,
                    parent_process_instance_key: None,
                    parent_element_instance_key: None,
                },
                // Intermediate flavour: has an outgoing flow.
                &Event::ElementActivated {
                    instance_key: COMP_INST,
                    element_instance_key: 3001,
                    element_id: "mid".to_string(),
                    scope: 0,
                },
                // Terminal flavour: no outgoing flow.
                &Event::ElementActivated {
                    instance_key: COMP_INST,
                    element_instance_key: 3002,
                    element_id: "term".to_string(),
                    scope: 0,
                },
            ])
            .unwrap();

        assert_eq!(
            store.element_instance(3001).unwrap().element_type,
            "INTERMEDIATE_THROW_EVENT"
        );
        assert_eq!(
            store.element_instance(3002).unwrap().element_type,
            "END_EVENT"
        );
    }

    /// #1173: `ElementKind::EscalationThrowEvent` likewise covers both the
    /// `<intermediateThrowEvent>` and `<endEvent>` escalation-throw flavours,
    /// disambiguated purely by outgoing-flow emptiness. The read model must
    /// expose a terminal (no-outgoing-flow) escalation throw as `END_EVENT` and
    /// one with an outgoing flow as `INTERMEDIATE_THROW_EVENT`, rather than
    /// hard-coding both to `INTERMEDIATE_THROW_EVENT`.
    #[test]
    fn escalation_throw_end_event_flavour_classifies_as_end_event() {
        const ESC_DEF_KEY: u64 = 601;
        const ESC_INST: u64 = 1101;
        let def = ProcessBuilder::new("esc")
            .start_event("s")
            .escalation_throw_event("mid", "OVERLOAD")
            .escalation_throw_event("term", "OVERLOAD")
            .connect("s", "mid")
            .connect("mid", "term")
            .build()
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &Event::ProcessDeployed {
                    deployment_key: 3,
                    process_definition_key: ESC_DEF_KEY,
                    version: 1,
                    process: def,
                },
                &Event::ProcessInstanceCreated {
                    instance_key: ESC_INST,
                    process_id: "esc".to_string(),
                    variables: BTreeMap::new(),
                    created_at: 1,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: ESC_DEF_KEY,
                    version: 1,
                    parent_process_instance_key: None,
                    parent_element_instance_key: None,
                },
                // Intermediate flavour: has an outgoing flow.
                &Event::ElementActivated {
                    instance_key: ESC_INST,
                    element_instance_key: 3101,
                    element_id: "mid".to_string(),
                    scope: 0,
                },
                // Terminal flavour: no outgoing flow.
                &Event::ElementActivated {
                    instance_key: ESC_INST,
                    element_instance_key: 3102,
                    element_id: "term".to_string(),
                    scope: 0,
                },
            ])
            .unwrap();

        assert_eq!(
            store.element_instance(3101).unwrap().element_type,
            "INTERMEDIATE_THROW_EVENT"
        );
        assert_eq!(
            store.element_instance(3102).unwrap().element_type,
            "END_EVENT"
        );
    }

    /// `active_element_instances` returns only the `Active` rows for the given
    /// instance — the live token positions the explorer overlays. Completed or
    /// terminated elements, and elements belonging to other instances, are
    /// excluded.
    #[test]
    fn active_element_instances_returns_only_active_rows_for_the_instance() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();

        // Two elements activate on INST; one then completes.
        store
            .export(&[
                &Event::ElementActivated {
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    scope: 0,
                },
                &Event::ElementActivated {
                    instance_key: INST,
                    element_instance_key: TASK_EI + 1,
                    element_id: "t".to_string(),
                    scope: 0,
                },
                &Event::ElementCompleted {
                    instance_key: INST,
                    element_instance_key: TASK_EI + 1,
                    element_id: "t".to_string(),
                },
            ])
            .unwrap();

        // A different instance's active element must not leak in.
        store
            .export(&[
                &Event::ProcessInstanceCreated {
                    instance_key: INST + 100,
                    process_id: "p".to_string(),
                    variables: BTreeMap::new(),
                    created_at: 1,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: 0,
                    version: 0,
                    parent_process_instance_key: None,
                    parent_element_instance_key: None,
                },
                &Event::ElementActivated {
                    instance_key: INST + 100,
                    element_instance_key: TASK_EI + 2,
                    element_id: "t".to_string(),
                    scope: 0,
                },
            ])
            .unwrap();

        let active = store.active_element_instances(INST);
        assert_eq!(active.len(), 1, "only the still-active element on INST");
        assert_eq!(active[0].element_instance_key, TASK_EI);
        assert!(
            active
                .iter()
                .all(|e| e.state == ElementInstanceState::Active && e.instance_key == INST)
        );
    }

    #[test]
    fn message_subscriptions_are_projected_and_dropped_on_correlate_and_terminate() {
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();

        // An instance-scoped subscription (element_instance_key != 0) materializes
        // a MESSAGE wait-state row.
        store
            .export(&[&Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 3001,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                message_name: "OrderPlaced".to_string(),
                correlation_key: "A1".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
            }])
            .unwrap();
        let subs = store.message_subscriptions();
        assert_eq!(subs.len(), 1);
        assert_eq!(subs[0].subscription_key, 3001);
        assert_eq!(subs[0].element_instance_key, TASK_EI);
        assert_eq!(subs[0].message_name, "OrderPlaced");
        assert_eq!(subs[0].correlation_key, "A1");

        // A subscription with no element instance (element_instance_key == 0,
        // e.g. a message-start subscription) is not an element-instance wait
        // state and must not be projected.
        store
            .export(&[&Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 3002,
                instance_key: INST,
                element_instance_key: 0,
                element_id: "start".to_string(),
                message_name: "Kickoff".to_string(),
                correlation_key: String::new(),
                kind: MessageSubscriptionKind::IntermediateCatch,
            }])
            .unwrap();
        assert_eq!(store.message_subscriptions().len(), 1);

        // Correlation releases the token and drops the subscription.
        store
            .export(&[&Event::MessageCorrelated {
                subscription_key: 3001,
                message_key: 9,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                variables: BTreeMap::new(),
                boundary_element_id: None,
            }])
            .unwrap();
        assert!(store.message_subscriptions().is_empty());
        // Correlation is recorded in the history read model, capturing the message
        // name and correlation key from the (now-dropped) open subscription row.
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].message_key, 9);
        assert_eq!(corr[0].subscription_key, 3001);
        assert_eq!(corr[0].instance_key, INST);
        assert_eq!(corr[0].element_instance_key, TASK_EI);
        assert_eq!(corr[0].message_name, "OrderPlaced");
        assert_eq!(corr[0].correlation_key, "A1");

        // A subscription still open when the process terminates is cleaned up.
        store
            .export(&[&Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 3003,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                message_name: "OrderPlaced".to_string(),
                correlation_key: "A2".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
            }])
            .unwrap();
        assert_eq!(store.message_subscriptions().len(), 1);
        store
            .export(&[&Event::ProcessInstanceTerminated { instance_key: INST }])
            .unwrap();
        assert!(store.message_subscriptions().is_empty());

        // A remote correlation (multi-partition: the instance lives elsewhere)
        // settles the canonical subscription with RemoteMessageCorrelation and
        // must also clear the row.
        store
            .export(&[&Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 3004,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                message_name: "OrderPlaced".to_string(),
                correlation_key: "A3".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
            }])
            .unwrap();
        assert_eq!(store.message_subscriptions().len(), 1);
        store
            .export(&[&Event::RemoteMessageCorrelation {
                subscription_key: 3004,
                message_key: 10,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
                variables: std::collections::BTreeMap::new(),
                delivery_key: 0,
                ack_partition: None,
            }])
            .unwrap();
        assert!(store.message_subscriptions().is_empty());
    }

    /// #1949 (Copilot r4701729249): an ack-paced delivery is only a
    /// reservation. Deferral or rejection must leave the open wait and record
    /// no history; only a CONSUMING acknowledgement settles it.
    #[test]
    fn ack_paced_correlation_projects_only_on_consuming_ack() {
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store
            .export(&[&Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 3101,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                message_name: "OrderPlaced".to_string(),
                correlation_key: "P1".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
            }])
            .unwrap();
        let paced = |message_key| Event::RemoteMessageCorrelation {
            subscription_key: 3101,
            message_key,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "await".to_string(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            variables: std::collections::BTreeMap::new(),
            delivery_key: 77 + message_key,
            ack_partition: Some(0),
        };
        let ack =
            |message_key, accepted, consumed, deferred| Event::MessageCorrelationAcknowledged {
                subscription_key: 3101,
                message_key,
                accepted,
                consumed,
                deferred,
                partition: 0,
                element_id: None,
            };
        // Deferred (suspended instance): still waiting, no history.
        store
            .export(&[&paced(11), &ack(11, true, false, true)])
            .unwrap();
        assert_eq!(store.message_subscriptions().len(), 1, "deferral");
        assert!(store.correlated_message_subscriptions().is_empty());
        // The deferred message's captured row is released with it, so a
        // message that expires before the resume leaks nothing.
        assert_eq!(paced_in_flight(&store), 0, "deferral leaks capture");
        // A later consuming delivery settles the wait and records history.
        store
            .export(&[&paced(13), &ack(13, false, true, false)])
            .unwrap();
        assert!(store.message_subscriptions().is_empty());
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].message_key, 13);
        assert_eq!(corr[0].instance_key, INST);
        assert_eq!(corr[0].element_instance_key, TASK_EI);
        assert_eq!(corr[0].element_id, "await");
    }

    fn paced_sub_created(subscription_key: Key) -> Event {
        Event::MessageSubscriptionCreated {
            start_message_key: None,
            subscription_key,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "await".to_string(),
            message_name: "OrderPlaced".to_string(),
            correlation_key: "P1".to_string(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        }
    }

    fn paced_delivery(subscription_key: Key, message_key: Key) -> Event {
        Event::RemoteMessageCorrelation {
            subscription_key,
            message_key,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "await".to_string(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
            variables: std::collections::BTreeMap::new(),
            delivery_key: 900 + message_key,
            ack_partition: Some(0),
        }
    }

    fn paced_ack(subscription_key: Key, message_key: Key, accepted: bool, consumed: bool) -> Event {
        Event::MessageCorrelationAcknowledged {
            subscription_key,
            message_key,
            accepted,
            consumed,
            deferred: false,
            partition: 0,
            element_id: None,
        }
    }

    /// #2037: an instance migrated between the reservation and the
    /// consumption — the history row names the element the ack resolved
    /// (post-migration), not the one captured at reservation.
    #[test]
    fn paced_history_uses_the_acks_post_migration_element() {
        let store = ReadStore::open(None).unwrap();
        let mut ack = paced_ack(3301, 41, false, true);
        if let Event::MessageCorrelationAcknowledged { element_id, .. } = &mut ack {
            *element_id = Some("await-v2".to_string());
        }
        store
            .export(&[&deploy(), &created(), &paced_sub_created(3301)])
            .unwrap();
        store.export(&[&paced_delivery(3301, 41), &ack]).unwrap();
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].element_id, "await-v2");
    }

    /// #2037 (Copilot r4706477790): a persistent subscription's open wait is
    /// re-pointed to the ack's resolved (post-migration) element, on both the
    /// accepted and the deferred arm; a legacy ack leaves it unchanged.
    #[test]
    fn paced_ack_repoints_the_retained_open_wait_element() {
        for (deferred, resolved, want) in [
            (false, Some("await-v2"), "await-v2"),
            (true, Some("await-v2"), "await-v2"),
            (false, None, "await"),
            (true, None, "await"),
        ] {
            let store = ReadStore::open(None).unwrap();
            let mut ack = paced_ack(3401, 51, true, !deferred);
            if let Event::MessageCorrelationAcknowledged {
                element_id,
                deferred: d,
                ..
            } = &mut ack
            {
                *element_id = resolved.map(str::to_string);
                *d = deferred;
            }
            store
                .export(&[&deploy(), &created(), &paced_sub_created(3401)])
                .unwrap();
            store.export(&[&paced_delivery(3401, 51), &ack]).unwrap();
            let subs = store.message_subscriptions();
            assert_eq!(subs.len(), 1, "deferred={deferred}");
            assert_eq!(
                subs[0].element_id, want,
                "deferred={deferred} resolved={resolved:?}"
            );
        }
    }

    fn project_at(store: &ReadStore, event: &Event, position: u64) {
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        super::project(&tx, event, position, 1_000).unwrap();
        tx.commit().unwrap();
    }

    fn resolved_ack(subscription_key: Key, message_key: Key, element: &str) -> Event {
        let mut ack = paced_ack(subscription_key, message_key, true, true);
        if let Event::MessageCorrelationAcknowledged { element_id, .. } = &mut ack {
            *element_id = Some(element.to_string());
        }
        ack
    }

    fn open_wait_element(store: &ReadStore, subscription_key: Key) -> String {
        store
            .message_subscriptions()
            .into_iter()
            .find(|s| s.subscription_key == subscription_key)
            .expect("open wait present")
            .element_id
    }

    /// #2037: the open wait is re-pointed only by an ack strictly newer than
    /// the event the row reflects — an out-of-order or overlapping replay of
    /// an older ack (or of the creation) never regresses the element.
    #[test]
    fn paced_ack_repoint_is_gated_on_the_journal_position() {
        let store = ReadStore::open(None).unwrap();
        project_at(&store, &deploy(), 1);
        project_at(&store, &created(), 2);
        project_at(&store, &paced_sub_created(3501), 3);
        project_at(&store, &resolved_ack(3501, 61, "await-v3"), 10);
        assert_eq!(open_wait_element(&store, 3501), "await-v3");
        // An older ack delivered after the newer one is held.
        project_at(&store, &resolved_ack(3501, 60, "await-v2"), 8);
        assert_eq!(open_wait_element(&store, 3501), "await-v3");
        // Re-delivery of the same ack is idempotent.
        project_at(&store, &resolved_ack(3501, 61, "await-v3"), 10);
        assert_eq!(open_wait_element(&store, 3501), "await-v3");
        // A replayed creation (older position) does not revert the re-point.
        project_at(&store, &paced_sub_created(3501), 3);
        assert_eq!(open_wait_element(&store, 3501), "await-v3");
        // A genuinely newer ack still applies.
        project_at(&store, &resolved_ack(3501, 62, "await-v4"), 11);
        assert_eq!(open_wait_element(&store, 3501), "await-v4");
    }

    /// #2037: a database migrated across the v21 schema receives the
    /// position column stamped to the warm cursor, so an ack replayed at or
    /// below the cursor is held while one past it applies.
    #[test]
    fn message_subscription_position_migration_stamps_the_cursor() {
        let path = std::env::temp_dir().join(format!(
            "nanobpm-readstore-2037-{}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        {
            let store = ReadStore::open(Some(&path)).expect("fresh open");
            store
                .export(&[&deploy(), &created(), &paced_sub_created(3601)])
                .unwrap();
            assert_eq!(store.exported_position(), 3);
        }
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                // A v20 table (rebuilt: SQLite's DROP COLUMN cannot drop a
                // trailing column that follows a comment).
                "CREATE TABLE ms_v20 AS SELECT business_id, subscription_key, \
                 instance_key, element_instance_key, element_id, message_name, \
                 correlation_key, created_at_ms, non_interrupting FROM message_subscriptions;
                 DROP TABLE message_subscriptions;
                 ALTER TABLE ms_v20 RENAME TO message_subscriptions;
                 UPDATE meta SET v = 20 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        {
            let store = ReadStore::open(Some(&path)).expect("migration on open");
            let stamped: i64 = store
                .conn
                .lock()
                .unwrap()
                .query_row(
                    "SELECT last_event_position FROM message_subscriptions \
                     WHERE subscription_key = 3601",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(stamped, 3);
            // An ack at or below the cursor was already reflected: held.
            project_at(&store, &resolved_ack(3601, 71, "stale"), 3);
            assert_eq!(open_wait_element(&store, 3601), "await");
            // The next ack the exporter delivers past the cursor applies.
            store
                .export(&[&resolved_ack(3601, 72, "await-v2")])
                .unwrap();
            assert_eq!(open_wait_element(&store, 3601), "await-v2");
        }
        let _ = std::fs::remove_file(&path);
    }

    /// #1949 (Copilot r4701849028): a permanently rejected one-shot delivery
    /// (e.g. a losing event-gateway catch) closes the subscription in the
    /// engine with no cancellation, so the open wait must be dropped — and no
    /// history recorded.
    #[test]
    fn ack_paced_permanent_rejection_drops_the_open_wait() {
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[&deploy(), &created(), &paced_sub_created(3201)])
            .unwrap();
        store
            .export(&[
                &paced_delivery(3201, 21),
                &paced_ack(3201, 21, false, false),
            ])
            .unwrap();
        assert!(store.message_subscriptions().is_empty());
        assert!(store.correlated_message_subscriptions().is_empty());
        assert_eq!(paced_in_flight(&store), 0);
    }

    /// #1949 (Copilot r4701849083): the routed close can drop the open wait
    /// (the subscription's shard) before the consuming acknowledgement
    /// arrives; the correlation must still be recorded from the metadata
    /// captured at reservation time.
    #[test]
    fn ack_paced_consuming_ack_after_close_still_records_history() {
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[&deploy(), &created(), &paced_sub_created(3301)])
            .unwrap();
        store
            .export(&[
                &paced_delivery(3301, 31),
                &Event::MessageSubscriptionCanceled {
                    subscription_key: 3301,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "await".to_string(),
                },
                &paced_ack(3301, 31, false, true),
            ])
            .unwrap();
        assert!(store.message_subscriptions().is_empty());
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].message_key, 31);
        assert_eq!(corr[0].element_instance_key, TASK_EI);
        assert_eq!(corr[0].message_name, "OrderPlaced");
        assert_eq!(paced_in_flight(&store), 0);
    }

    /// #1949 (Copilot r4703349799): reserve -> migrate -> deliver ->
    /// acknowledge. The continuation consumes the message on the MAPPED
    /// element, so the captured metadata must re-home with the migration and
    /// the history must record the target element id.
    #[test]
    fn ack_paced_history_records_the_migrated_element_id() {
        let store = ReadStore::open(None).unwrap();
        let target = ProcessBuilder::new("p2")
            .start_event("s2")
            .message_intermediate_catch_event("await2", "OrderPlaced", "=orderId")
            .end_event("e2")
            .connect("s2", "await2")
            .connect("await2", "e2")
            .build()
            .unwrap();
        let target_key: u64 = 601;
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::ProcessDeployed {
                    deployment_key: 2,
                    process_definition_key: target_key,
                    version: 3,
                    process: target,
                },
                &paced_sub_created(3401),
                &paced_delivery(3401, 41),
                &Event::ProcessInstanceMigrated {
                    instance_key: INST,
                    target_process_id: "p2".to_string(),
                    target_process_definition_key: target_key,
                    element_mappings: vec![("await".to_string(), "await2".to_string())],
                    migrated_flow_scopes: vec![],
                    subscriptions: vec![],
                    child_instances: vec![],
                    join_scoped: true,
                    compensation_subscriptions: vec![],
                    compensation_migrated: true,
                },
                &paced_ack(3401, 41, false, true),
            ])
            .unwrap();
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].element_id, "await2");
        assert_eq!(paced_in_flight(&store), 0);
    }

    /// A consuming ack whose persistent scope survives (`accepted`) keeps
    /// the open wait (it can correlate again).
    #[test]
    fn ack_paced_accepted_consuming_ack_keeps_the_wait() {
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[&deploy(), &created(), &paced_sub_created(3401)])
            .unwrap();
        store
            .export(&[&paced_delivery(3401, 41), &paced_ack(3401, 41, true, true)])
            .unwrap();
        assert_eq!(store.message_subscriptions().len(), 1);
        assert_eq!(store.correlated_message_subscriptions().len(), 1);
        assert_eq!(paced_in_flight(&store), 0);
    }

    /// #1949 (operator review): a reseed from engine state while an
    /// ack-paced delivery is in flight must rebuild both the open wait (a
    /// one-shot reservation already marked the subscription `Correlated`)
    /// and its captured metadata, so the later consuming ack still settles
    /// the wait and records history — exactly as the event projector would.
    #[test]
    fn reseed_then_ack_records_paced_correlation() {
        use nanobpmn_engine_core::{
            AwaitingAck, MessageSubscription, MessageSubscriptionKind, MessageSubscriptionState,
            State,
        };
        let mut state = State::default();
        state.message_subscriptions.insert(
            3501,
            MessageSubscription {
                start_message_key: None,
                key: 3501,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".into(),
                message_name: "OrderPlaced".into(),
                correlation_key: "P1".into(),
                state: MessageSubscriptionState::Correlated,
                kind: MessageSubscriptionKind::IntermediateCatch,
                correlated_message_keys: Default::default(),
                awaiting_ack: Some(AwaitingAck {
                    message_key: 51,
                    delivery_key: 951,
                }),
                rescan_from: None,
                resume_pending: false,
                resume_generation: 0,
                deferred: false,
                last_answered_delivery: 0,
            },
        );
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store.seed_from_engine_state(&state).unwrap();
        assert_eq!(store.message_subscriptions().len(), 1, "wait reseeded");
        assert_eq!(paced_in_flight(&store), 1, "capture reseeded");
        store.export(&[&paced_ack(3501, 51, false, true)]).unwrap();
        assert!(store.message_subscriptions().is_empty());
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].message_key, 51);
        assert_eq!(corr[0].element_instance_key, TASK_EI);
        assert_eq!(corr[0].message_name, "OrderPlaced");
        assert_eq!(paced_in_flight(&store), 0);
    }

    /// #1949 review r-cancel: a subscription closed while its consuming
    /// accepted ack is in flight must not be resurrected as a live wait by a
    /// reseed; the delayed ack still records history from the rebuilt capture.
    #[test]
    fn reseed_of_canceled_awaiting_ack_keeps_no_phantom_wait() {
        use nanobpmn_engine_core::{
            AwaitingAck, MessageSubscription, MessageSubscriptionKind, MessageSubscriptionState,
            State,
        };
        let mut state = State::default();
        state.message_subscriptions.insert(
            3502,
            MessageSubscription {
                start_message_key: None,
                key: 3502,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".into(),
                message_name: "OrderPlaced".into(),
                correlation_key: "P1".into(),
                state: MessageSubscriptionState::Canceled,
                kind: MessageSubscriptionKind::IntermediateCatch,
                correlated_message_keys: Default::default(),
                awaiting_ack: Some(AwaitingAck {
                    message_key: 52,
                    delivery_key: 952,
                }),
                rescan_from: None,
                resume_pending: false,
                resume_generation: 0,
                deferred: false,
                last_answered_delivery: 0,
            },
        );
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store.seed_from_engine_state(&state).unwrap();
        assert!(store.message_subscriptions().is_empty(), "no phantom wait");
        assert_eq!(paced_in_flight(&store), 1, "capture reseeded");
        store.export(&[&paced_ack(3502, 52, true, true)]).unwrap();
        assert!(store.message_subscriptions().is_empty(), "still no wait");
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].message_key, 52);
        assert_eq!(paced_in_flight(&store), 0);
    }

    fn paced_in_flight(store: &ReadStore) -> i64 {
        let conn = store.conn.lock().unwrap();
        conn.query_row("SELECT COUNT(*) FROM paced_message_correlations", [], |r| {
            r.get(0)
        })
        .unwrap()
    }

    #[test]
    fn migration_remaps_live_message_subscription_onto_target_element() {
        use nanobpmn_engine_core::MessageSubscriptionKind;
        // An instance waiting on a message catch event carries a live
        // `message_subscriptions` row. Migrating it must re-home that row's
        // `element_id` onto the mapped target element, alongside the token —
        // otherwise the read model points at the source element id the engine no
        // longer runs under.
        let store = ReadStore::open(None).unwrap();

        // Target definition `p2` carries the mapped target element `await2` as a
        // message intermediate catch event (matching the source token's
        // `IntermediateCatch` subscription kind and the realistic
        // `definition_elements` metadata/type), so its metadata is resolvable.
        let target = ProcessBuilder::new("p2")
            .start_event("s2")
            .message_intermediate_catch_event("await2", "OrderPlaced", "=orderId")
            .end_event("e2")
            .connect("s2", "await2")
            .connect("await2", "e2")
            .build()
            .unwrap();
        let target_key: u64 = 600;
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::ProcessDeployed {
                    deployment_key: 2,
                    process_definition_key: target_key,
                    version: 3,
                    process: target,
                },
                &Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: 4001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "await".to_string(),
                    message_name: "OrderPlaced".to_string(),
                    correlation_key: "A1".to_string(),
                    kind: MessageSubscriptionKind::IntermediateCatch,
                },
            ])
            .unwrap();
        assert_eq!(store.message_subscriptions()[0].element_id, "await");

        store
            .export(&[&Event::ProcessInstanceMigrated {
                instance_key: INST,
                target_process_id: "p2".to_string(),
                target_process_definition_key: target_key,
                element_mappings: vec![("await".to_string(), "await2".to_string())],
                migrated_flow_scopes: vec![],
                subscriptions: vec![],
                child_instances: vec![],
                join_scoped: true,
                compensation_subscriptions: vec![],
                compensation_migrated: true,
            }])
            .unwrap();

        // The subscription re-homes onto the target element id; the instance row
        // re-homes onto the target definition + its version (looked up loudly).
        let subs = store.message_subscriptions();
        assert_eq!(subs.len(), 1);
        assert_eq!(subs[0].element_id, "await2");
        let inst = store.process_instance(INST).unwrap();
        assert_eq!(inst.process_definition_id, "p2");
        assert_eq!(inst.process_definition_key, target_key.to_string());
        assert_eq!(inst.version, 3);
    }

    /// The migration a correlation-definition test applies after consuming.
    fn migrate_to(target_key: u64) -> Vec<Event> {
        let target = ProcessBuilder::new("p2")
            .start_event("s2")
            .message_intermediate_catch_event("await2", "OrderPlaced", "=orderId")
            .end_event("e2")
            .connect("s2", "await2")
            .connect("await2", "e2")
            .build()
            .unwrap();
        vec![
            Event::ProcessDeployed {
                deployment_key: 2,
                process_definition_key: target_key,
                version: 3,
                process: target,
            },
            Event::ProcessInstanceMigrated {
                instance_key: INST,
                target_process_id: "p2".to_string(),
                target_process_definition_key: target_key,
                element_mappings: vec![("await".to_string(), "await2".to_string())],
                migrated_flow_scopes: vec![],
                subscriptions: vec![],
                child_instances: vec![],
                join_scoped: true,
                compensation_subscriptions: vec![],
                compensation_migrated: true,
            },
        ]
    }

    fn consumed(subscription_key: u64, message_key: u64) -> Event {
        Event::MessageCorrelated {
            subscription_key,
            message_key,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "await".to_string(),
            variables: BTreeMap::new(),
            boundary_element_id: None,
        }
    }

    #[test]
    fn correlation_definition_snapshot_survives_a_shard_reset() {
        // #2045: a below-floor recovery resets the instance shard and reseeds it
        // from engine state, which does not carry consumption-time definitions.
        // The correlation row may survive on another (message) shard, so the
        // snapshot must survive the reset or the old consumption is
        // re-attributed to the post-migration definition.
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: 4001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "await".to_string(),
                    message_name: "OrderPlaced".to_string(),
                    correlation_key: "A1".to_string(),
                    kind: MessageSubscriptionKind::NonInterruptingBoundary {
                        boundary_element_id: "b".to_string(),
                    },
                },
                &consumed(4001, 9),
            ])
            .unwrap();
        let before = store.message_correlation_definitions();
        assert_eq!(before.len(), 1);
        store.reset_for_reseed().unwrap();
        assert_eq!(store.message_correlation_definitions(), before);
    }

    #[test]
    fn replay_reset_drops_correlation_snapshots_so_replayed_definition_wins() {
        // #2045: `reset` precedes a full journal replay (store ahead of a
        // truncated log). A truncated journal can reissue the same keys for a
        // different consumption; a snapshot kept across the reset would win
        // (first write wins) over the replayed one.
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        let sub = Event::MessageSubscriptionCreated {
            start_message_key: None,
            subscription_key: 4001,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "await".to_string(),
            message_name: "OrderPlaced".to_string(),
            correlation_key: "A1".to_string(),
            kind: MessageSubscriptionKind::NonInterruptingBoundary {
                boundary_element_id: "b".to_string(),
            },
        };
        store
            .export(&[&deploy(), &created(), &sub, &consumed(4001, 9)])
            .unwrap();
        // Plant a stale pre-truncation definition for the same keys.
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE message_correlation_definitions SET process_definition_key = 'stale'",
                [],
            )
            .unwrap();
        }
        store.reset().unwrap();
        assert!(store.message_correlation_definitions().is_empty());
        store
            .export(&[&deploy(), &created(), &sub, &consumed(4001, 9)])
            .unwrap();
        let after = store.message_correlation_definitions();
        assert_eq!(after.len(), 1);
        assert_ne!(after[0].2, "stale");
    }

    #[test]
    fn correlation_definition_is_snapshotted_at_consumption_and_survives_migration() {
        // #2045: a correlation is attributed to the definition the instance ran
        // when it CONSUMED the message. A later migration of the still-running
        // instance — and a replay of the consumption after it — must not
        // re-attribute it to the new definition.
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: 4001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "await".to_string(),
                    message_name: "OrderPlaced".to_string(),
                    correlation_key: "A1".to_string(),
                    kind: MessageSubscriptionKind::NonInterruptingBoundary {
                        boundary_element_id: "b".to_string(),
                    },
                },
                &consumed(4001, 9),
            ])
            .unwrap();
        let source = store.process_instance(INST).unwrap().process_definition_key;
        let migration = migrate_to(600);
        store.export(&migration.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(
            store.process_instance(INST).unwrap().process_definition_key,
            "600"
        );
        // Overlapping replay of the old consumption, then a new one.
        store
            .export(&[&consumed(4001, 9), &consumed(4001, 10)])
            .unwrap();

        let mut snaps = store.message_correlation_definitions();
        snaps.sort();
        assert_eq!(
            snaps,
            vec![(9, 4001, source.clone()), (10, 4001, "600".to_string())]
        );
        assert_eq!(store.correlated_message_subscriptions().len(), 2);
    }

    #[test]
    fn pruned_correlation_snapshot_is_restored_from_the_archive_across_shards() {
        // #2144: the correlation history row of a cross-shard consumption lives
        // on the message shard (B), its consumption-time definition snapshot on
        // the instance shard (A). Retention pruning on A evicts the terminal
        // instance with its snapshot; a later archive recovery restores the
        // instance (post-migration definition) but must also restore the
        // snapshot, or search re-attributes the past correlation to the
        // migration target.
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::temp_dir().join(format!("nanobpm-2144-{}-{}", std::process::id(), n));
        std::fs::create_dir_all(&base).unwrap();
        let (sub_key, msg_key) = (7_000_001, 42);

        // Shard A: the instance consumes, migrates, then completes.
        let shard_a = ReadStore::open(Some(&base.join("a.sqlite"))).unwrap();
        shard_a
            .export(&[&deploy(), &created(), &consumed(sub_key, msg_key)])
            .unwrap();
        let source = shard_a
            .process_instance(INST)
            .unwrap()
            .process_definition_key;
        let migration = migrate_to(600);
        shard_a
            .export(&migration.iter().collect::<Vec<_>>())
            .unwrap();
        shard_a
            .export(&[&Event::ProcessInstanceCompleted { instance_key: INST }])
            .unwrap();

        // Shard B: the message shard records the correlation history row.
        let shard_b = ReadStore::open(Some(&base.join("b.sqlite"))).unwrap();
        shard_b
            .export(&[
                &Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: sub_key,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "await".to_string(),
                    message_name: "OrderPlaced".to_string(),
                    correlation_key: "A1".to_string(),
                    kind: MessageSubscriptionKind::NonInterruptingBoundary {
                        boundary_element_id: "b".to_string(),
                    },
                },
                &Event::RemoteMessageCorrelation {
                    subscription_key: sub_key,
                    message_key: msg_key,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "await".to_string(),
                    kind: MessageSubscriptionKind::NonInterruptingBoundary {
                        boundary_element_id: "b".to_string(),
                    },
                    variables: BTreeMap::new(),
                    delivery_key: 0,
                    ack_partition: None,
                },
            ])
            .unwrap();
        assert_eq!(shard_b.correlated_message_subscriptions().len(), 1);

        // Prune on shard A: keep only a newer terminal instance.
        let newer = Event::ProcessInstanceCreated {
            instance_key: INST + 1_000,
            process_id: "p".to_string(),
            variables: BTreeMap::new(),
            created_at: 2,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let done = Event::ProcessInstanceCompleted {
            instance_key: INST + 1_000,
        };
        shard_a.export(&[&newer, &done]).unwrap();
        assert!(shard_a.prune_terminal_instances(1, 0).unwrap().count >= 1);
        assert!(shard_a.process_instance(INST).is_none());
        assert!(shard_a.message_correlation_definitions().is_empty());

        // Archive recovery (below-floor reseed, #732/#831) of shard A; shard B
        // keeps its correlation history row.
        shard_a.reset_for_reseed().unwrap();
        assert_eq!(shard_a.replay_terminal_archive().unwrap(), 2);

        // The search join (server `search_correlated_message_subscriptions_impl`):
        // the history row on B resolves its definition from A's snapshot, with
        // the instance's current row only as the legacy fallback.
        let shards = [&shard_a, &shard_b];
        let snapshots: Vec<(Key, Key, String)> = shards
            .iter()
            .flat_map(|s| s.message_correlation_definitions())
            .collect();
        let rows: Vec<_> = shards
            .iter()
            .flat_map(|s| s.correlated_message_subscriptions())
            .collect();
        assert_eq!(rows.len(), 1, "the history row survives on shard B");
        let current = shards
            .iter()
            .find_map(|s| s.process_instance(INST))
            .expect("the archive restores the instance")
            .process_definition_key;
        assert_eq!(current, "600", "the restored instance is post-migration");
        let reported = snapshots
            .iter()
            .find(|(m, s, _)| (*m, *s) == (rows[0].message_key, rows[0].subscription_key))
            .map(|(_, _, d)| d.clone())
            .unwrap_or(current);
        assert_eq!(
            reported, source,
            "search reports the consumption-time definition after prune + recovery"
        );

        drop(shard_a);
        drop(shard_b);
        let _ = std::fs::remove_dir_all(&base);
    }

    /// #2147: a cross-shard correlation history row exported to a message
    /// shard that never hosts the instance.
    fn remote_correlation_events(sub_key: Key, msg_key: Key) -> Vec<Event> {
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let kind = MessageSubscriptionKind::NonInterruptingBoundary {
            boundary_element_id: "b".to_string(),
        };
        vec![
            Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: sub_key,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                message_name: "OrderPlaced".to_string(),
                correlation_key: "A1".to_string(),
                kind: kind.clone(),
            },
            Event::RemoteMessageCorrelation {
                subscription_key: sub_key,
                message_key: msg_key,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                kind,
                variables: BTreeMap::new(),
                delivery_key: 0,
                ack_partition: None,
            },
        ]
    }

    fn temp_base(tag: &str) -> std::path::PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::temp_dir().join(format!("nanobpm-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();
        base
    }

    #[test]
    fn correlation_history_lost_write_through_is_reconciled_before_a_reseed() {
        // #2147: the write-through queue is TEMP, so a crash (or failed copy)
        // after the projection commit loses it. Simulate that by deleting the
        // archived row, then check both the reopen and the reseed reconcile.
        for reopen in [true, false] {
            let base = temp_base("2147-lost");
            let path = base.join("b.sqlite");
            let mut shard_b = ReadStore::open(Some(&path)).unwrap();
            let events = remote_correlation_events(7_000_002, 43);
            shard_b.export(&events.iter().collect::<Vec<_>>()).unwrap();
            let archive = shard_b.archive_path.clone().unwrap();
            let n = rusqlite::Connection::open(&archive)
                .unwrap()
                .execute("DELETE FROM correlated_message_subscriptions", [])
                .unwrap();
            assert_eq!(n, 1, "the write-through archived the row");
            if reopen {
                drop(shard_b);
                shard_b = ReadStore::open(Some(&path)).unwrap();
                // The open-time reconcile alone must restore the archive row,
                // before any reseed (which also reconciles) runs.
                let restored: i64 = rusqlite::Connection::open(&archive)
                    .unwrap()
                    .query_row(
                        "SELECT COUNT(*) FROM correlated_message_subscriptions",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(restored, 1, "ReadStore::open reconciles the archive");
            }
            shard_b.reset_for_reseed().unwrap();
            shard_b.replay_terminal_archive().unwrap();
            let after = shard_b.correlated_message_subscriptions();
            assert_eq!(after.len(), 1, "reopen={reopen}: the correlation survives");
            assert_eq!(after[0].message_key, 43);
            drop(shard_b);
            let _ = std::fs::remove_dir_all(&base);
        }
    }

    #[test]
    fn replayed_correlation_with_a_reused_key_replaces_the_stale_archive_row() {
        // #2147: an authoritative reset() keeps the archive. When the replay
        // that follows reuses a (message, subscription) key with different
        // metadata, the replayed row must win in the archive, so a later
        // below-floor reseed restores it rather than the stale one.
        let base = temp_base("2147-reuse");
        let shard_b = ReadStore::open(Some(&base.join("b.sqlite"))).unwrap();
        let stale = remote_correlation_events(7_000_003, 44);
        shard_b.export(&stale.iter().collect::<Vec<_>>()).unwrap();
        shard_b.reset().unwrap();
        let mut replayed = remote_correlation_events(7_000_003, 44);
        for e in &mut replayed {
            if let Event::RemoteMessageCorrelation { element_id, .. }
            | Event::MessageSubscriptionCreated { element_id, .. } = e
            {
                *element_id = "replayed".to_string();
            }
        }
        shard_b
            .export(&replayed.iter().collect::<Vec<_>>())
            .unwrap();
        assert_eq!(
            shard_b.correlated_message_subscriptions()[0].element_id,
            "replayed"
        );
        shard_b.reset_for_reseed().unwrap();
        shard_b.replay_terminal_archive().unwrap();
        let after = shard_b.correlated_message_subscriptions();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].element_id, "replayed", "the replayed row wins");
        drop(shard_b);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn tail_rebuild_reset_keeps_archived_correlations_of_the_compacted_prefix() {
        // #2147: the compacted-floor tail rebuild calls reset(), advances to
        // the floor and exports only the tail. The archive is the only copy of
        // the compacted prefix's correlations, so reset() must keep it.
        let base = temp_base("2147-tail");
        let shard_b = ReadStore::open(Some(&base.join("b.sqlite"))).unwrap();
        let prefix = remote_correlation_events(7_000_007, 47);
        shard_b.export(&prefix.iter().collect::<Vec<_>>()).unwrap();
        shard_b.reset_for_reseed().unwrap();
        shard_b.reset().unwrap();
        shard_b.advance_exported(prefix.len()).unwrap();
        let tail = remote_correlation_events(7_000_008, 48);
        shard_b.export(&tail.iter().collect::<Vec<_>>()).unwrap();
        shard_b.reset_for_reseed().unwrap();
        shard_b.replay_terminal_archive().unwrap();
        let mut keys: Vec<_> = shard_b
            .correlated_message_subscriptions()
            .iter()
            .map(|r| r.subscription_key)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, vec![7_000_007, 7_000_008]);
        drop(shard_b);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn no_rebuild_reset_loses_an_evicted_instances_archived_correlation() {
        // #2147: once an instance is evicted below the snapshot floor, the
        // archive holds the only copy of its correlations. No rebuild path —
        // a whole-journal replay or a tail rebuild from any floor — may
        // delete that row: after reset + rebuild + reseed it stays searchable.
        for floor in [0_u64, 1] {
            let base = temp_base(&format!("2147-keep-{floor}"));
            let shard_b = ReadStore::open(Some(&base.join("b.sqlite"))).unwrap();
            let evicted = remote_correlation_events(7_000_009, 49);
            shard_b.export(&evicted.iter().collect::<Vec<_>>()).unwrap();
            // Below-floor eviction: the row now lives only in the archive.
            shard_b.reset_for_reseed().unwrap();
            assert!(shard_b.correlated_message_subscriptions().is_empty());
            shard_b.reset().unwrap();
            if floor > 0 {
                shard_b.advance_exported(floor as usize).unwrap();
            }
            let replayed = remote_correlation_events(7_000_010, 50);
            shard_b
                .export(&replayed.iter().collect::<Vec<_>>())
                .unwrap();
            shard_b.reset_for_reseed().unwrap();
            shard_b.replay_terminal_archive().unwrap();
            let mut keys: Vec<_> = shard_b
                .correlated_message_subscriptions()
                .iter()
                .map(|r| r.subscription_key)
                .collect();
            keys.sort_unstable();
            assert_eq!(keys, vec![7_000_009, 7_000_010], "floor {floor}");
            drop(shard_b);
            let _ = std::fs::remove_dir_all(&base);
        }
    }

    #[test]
    fn correlation_history_survives_a_below_floor_reseed_of_the_message_shard() {
        // #2147: the message shard never sees the instance turn terminal, so
        // only a write-through capture can keep its history row across a
        // below-floor reseed (reset + engine-state seed + archive replay).
        let base = temp_base("2147-msg");
        let shard_b = ReadStore::open(Some(&base.join("b.sqlite"))).unwrap();
        let events = remote_correlation_events(7_000_001, 42);
        shard_b.export(&events.iter().collect::<Vec<_>>()).unwrap();
        let before = shard_b.correlated_message_subscriptions();
        assert_eq!(before.len(), 1);

        shard_b.reset_for_reseed().unwrap();
        assert!(shard_b.correlated_message_subscriptions().is_empty());
        shard_b.replay_terminal_archive().unwrap();

        // Found through the search surface's source rows after the reseed.
        let after = shard_b.correlated_message_subscriptions();
        assert_eq!(after.len(), 1, "the correlation survives the reseed");
        assert_eq!(after[0].message_key, 42);
        assert_eq!(after[0].subscription_key, 7_000_001);
        assert_eq!(after[0].instance_key, INST);
        assert_eq!(after[0].message_name, before[0].message_name);
        assert_eq!(after[0].correlation_key, before[0].correlation_key);
        assert_eq!(after[0].correlation_time_ms, before[0].correlation_time_ms);
        drop(shard_b);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn correlation_history_survives_a_below_floor_reseed_of_the_instance_shard() {
        // #2147: a local consumption keeps its row on the instance's own
        // shard; after the instance completes, a reseed must restore it.
        let base = temp_base("2147-inst");
        let shard = ReadStore::open(Some(&base.join("a.sqlite"))).unwrap();
        let mut events = vec![deploy(), created()];
        events.extend(remote_correlation_events(7_000_001, 42));
        events.push(Event::ProcessInstanceCompleted { instance_key: INST });
        shard.export(&events.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(shard.correlated_message_subscriptions().len(), 1);

        shard.reset_for_reseed().unwrap();
        assert_eq!(shard.replay_terminal_archive().unwrap(), 1);
        let rows = shard.correlated_message_subscriptions();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].instance_key, INST);
        drop(shard);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn failed_reseed_reconcile_preserves_the_live_correlation_rows() {
        // #2147: if the pre-reseed archive reconcile fails, the reset must
        // abort rather than drop rows the archive may not hold.
        let base = temp_base("2147-fail");
        let mut shard = ReadStore::open(Some(&base.join("a.sqlite"))).unwrap();
        let mut events = vec![deploy(), created()];
        events.extend(remote_correlation_events(7_000_001, 42));
        shard.export(&events.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(shard.correlated_message_subscriptions().len(), 1);

        // A directory cannot be attached as a database: the copy fails.
        let bad = base.join("not-a-db");
        std::fs::create_dir_all(&bad).unwrap();
        shard.archive_path = Some(bad);
        assert!(shard.reset_for_reseed().is_err());
        assert_eq!(
            shard.correlated_message_subscriptions().len(),
            1,
            "a failed reconcile must leave the live rows in place"
        );
        drop(shard);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn retention_pruning_drops_correlation_history_with_its_instance() {
        // #2147: both retention modes evict the instance's correlation
        // history rows with it, so they never accumulate orphaned.
        for adaptive in [false, true] {
            let store = ReadStore::open(None).unwrap();
            let mut events = vec![deploy(), created()];
            events.extend(remote_correlation_events(7_000_001, 42));
            events.push(Event::ProcessInstanceCompleted { instance_key: INST });
            store.export(&events.iter().collect::<Vec<_>>()).unwrap();
            assert_eq!(store.correlated_message_subscriptions().len(), 1);
            let evicted = if adaptive {
                let mut conn = store.conn.lock().unwrap();
                super::prune_oldest_terminal(
                    &mut conn,
                    10,
                    None,
                    &store.write_lock,
                    super::ARCHIVE_HOOK_MAX_BYTES,
                )
                .unwrap()
                .count
            } else {
                let newer = Event::ProcessInstanceCreated {
                    instance_key: INST + 1_000,
                    process_id: "p".to_string(),
                    variables: BTreeMap::new(),
                    created_at: 2,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: 0,
                    version: 0,
                    parent_process_instance_key: None,
                    parent_element_instance_key: None,
                };
                let done = Event::ProcessInstanceCompleted {
                    instance_key: INST + 1_000,
                };
                store.export(&[&newer, &done]).unwrap();
                store.prune_terminal_instances(1, 0).unwrap().count
            };
            assert!(evicted >= 1);
            assert!(store.process_instance(INST).is_none());
            assert!(
                store.correlated_message_subscriptions().is_empty(),
                "adaptive={adaptive}"
            );
        }
    }

    #[test]
    fn retention_pruning_drops_correlation_definition_snapshots() {
        // #2045 review: both retention modes must evict an instance's
        // consumption-time snapshots with it, or they accumulate orphaned.
        for adaptive in [false, true] {
            let store = ReadStore::open(None).unwrap();
            store
                .export(&[
                    &deploy(),
                    &created(),
                    &consumed(7_000_001, 42),
                    &Event::ProcessInstanceCompleted { instance_key: INST },
                ])
                .unwrap();
            assert_eq!(store.message_correlation_definitions().len(), 1);
            let evicted = if adaptive {
                let mut conn = store.conn.lock().unwrap();
                super::prune_oldest_terminal(
                    &mut conn,
                    10,
                    None,
                    &store.write_lock,
                    super::ARCHIVE_HOOK_MAX_BYTES,
                )
                .unwrap()
                .count
            } else {
                // keep 1 newest terminal: add a newer completed instance.
                let newer = match created() {
                    Event::ProcessInstanceCreated { .. } => Event::ProcessInstanceCreated {
                        instance_key: INST + 1_000,
                        process_id: "p".to_string(),
                        variables: BTreeMap::new(),
                        created_at: 2,
                        tags: Vec::new(),
                        business_id: None,
                        process_definition_key: 0,
                        version: 0,
                        parent_process_instance_key: None,
                        parent_element_instance_key: None,
                    },
                    other => other,
                };
                let done = Event::ProcessInstanceCompleted {
                    instance_key: INST + 1_000,
                };
                store.export(&[&newer, &done]).unwrap();
                store.prune_terminal_instances(1, 0).unwrap().count
            };
            assert!(evicted >= 1);
            assert!(store.process_instance(INST).is_none());
            assert!(
                store.message_correlation_definitions().is_empty(),
                "adaptive={adaptive}"
            );
        }
    }

    #[test]
    fn upgrade_backfill_archives_snapshots_of_already_backfilled_stores() {
        // #2144 review: a store backfilled by an older binary (marker = 1, before
        // `message_correlation_definitions` was archived) must still archive the
        // snapshots of instances that completed before the upgrade, or prune +
        // archive recovery loses their consumption-time definition.
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "nanobpm-backfill-v2-{}-{}.sqlite",
            std::process::id(),
            n
        ));
        let archive = path.with_file_name(format!(
            "{}.terminal-archive.sqlite",
            path.file_stem().unwrap().to_string_lossy()
        ));
        let cleanup = |p: &std::path::Path| {
            let _ = std::fs::remove_file(p);
            let _ = std::fs::remove_file(p.with_extension("sqlite-wal"));
            let _ = std::fs::remove_file(p.with_extension("sqlite-shm"));
        };
        cleanup(&path);
        cleanup(&archive);
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            store
                .export(&[
                    &deploy(),
                    &created(),
                    &consumed(7_000_001, 42),
                    &Event::ProcessInstanceCompleted { instance_key: INST },
                ])
                .unwrap();
            // Simulate the pre-#2144 state: the snapshot never reached the
            // archive, and the old binary's backfill marker is set.
            let conn = store.conn.lock().unwrap();
            super::attach_archive(&conn, &archive).unwrap();
            conn.execute(
                "DELETE FROM terminal_archive.message_correlation_definitions",
                [],
            )
            .unwrap();
            conn.execute_batch("DETACH DATABASE terminal_archive")
                .unwrap();
            conn.execute(
                "UPDATE meta SET v = 1 WHERE k = 'terminal_archive_backfilled'",
                [],
            )
            .unwrap();
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        let expected = store.message_correlation_definitions();
        assert_eq!(expected.len(), 1);
        {
            let mut conn = store.conn.lock().unwrap();
            assert!(
                super::prune_oldest_terminal(
                    &mut conn,
                    10,
                    None,
                    &store.write_lock,
                    super::ARCHIVE_HOOK_MAX_BYTES
                )
                .unwrap()
                .count
                    >= 1
            );
        }
        assert!(store.message_correlation_definitions().is_empty());
        store.reset().unwrap();
        store.replay_terminal_archive().unwrap();
        assert_eq!(
            store.message_correlation_definitions(),
            expected,
            "upgrade backfill archived the pre-existing snapshot"
        );
        drop(store);
        cleanup(&path);
        cleanup(&archive);
    }

    #[test]
    fn remote_consumption_snapshots_the_definition_on_the_instance_shard() {
        // #2045: a cross-shard correlation's history row lives on the message
        // shard, which never sees the instance's definition. The instance shard
        // has no open wait row (so records no history) yet still snapshots the
        // consumption-time definition, keyed for the cross-shard join.
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[&deploy(), &created(), &consumed(7_000_001, 42)])
            .unwrap();
        let source = store.process_instance(INST).unwrap().process_definition_key;
        let migration = migrate_to(600);
        store.export(&migration.iter().collect::<Vec<_>>()).unwrap();
        assert!(store.correlated_message_subscriptions().is_empty());
        assert_eq!(
            store.message_correlation_definitions(),
            vec![(42, 7_000_001, source)]
        );
    }

    #[test]
    fn message_start_correlation_snapshots_its_definition() {
        // #2045: a start-event correlation is attributed to the definition that
        // created the instance, under the same derived subscription key its
        // history row carries.
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::MessageStartEventCorrelated {
                    message_key: 55,
                    subscription_key: DEF_KEY,
                    process_definition_key: DEF_KEY,
                    process_id: "p".into(),
                    instance_key: INST,
                    element_id: "start".into(),
                    message_name: "order-placed".into(),
                    correlation_key: "c-1".into(),
                    lock_partition: None,
                },
            ])
            .unwrap();
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(
            store.message_correlation_definitions(),
            vec![(55, corr[0].subscription_key, DEF_KEY.to_string())]
        );
    }

    #[test]
    fn migration_remaps_parked_and_terminal_job_element_ids() {
        // The engine applier re-points `element_id` on *every* job the instance
        // owns — it loops all of `state.jobs` and never removes terminal rows —
        // so a parked (`Failed`, retries=0) or terminal (`Errored`) job is
        // remapped there too. The read model must mirror that, or a job row is
        // left pointing at the source `element_id` the engine no longer runs
        // under. This guards the whole defect class (any job state, not just the
        // two the projection used to allow-list) against silent drift.
        let store = ReadStore::open(None).unwrap();

        let target = ProcessBuilder::new("p2")
            .start_event("s2")
            .service_task("t2", "worker")
            .with_name("t2", "My Task 2")
            .end_event("e2")
            .connect("s2", "t2")
            .connect("t2", "e2")
            .build()
            .unwrap();
        let target_key: u64 = 600;

        store
            .export(&[
                &deploy(),
                &created(),
                &Event::ProcessDeployed {
                    deployment_key: 2,
                    process_definition_key: target_key,
                    version: 3,
                    process: target,
                },
                // A parked job (retries exhausted) on the source element `t`.
                &Event::JobCreated {
                    job_key: 7001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobFailed {
                    job_key: 7001,
                    instance_key: INST,
                    retries: 0,
                    worker: None,
                    error_message: None,
                    retry_backoff_until: None,
                },
                // A terminal errored job on the same source element.
                &Event::JobCreated {
                    job_key: 7002,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobErrorThrown {
                    job_key: 7002,
                    instance_key: INST,
                    error_code: "BOOM".to_string(),
                    worker: None,
                    error_message: None,
                },
            ])
            .unwrap();
        let before: HashMap<Key, JobState> =
            store.jobs().into_iter().map(|j| (j.key, j.state)).collect();
        assert_eq!(before.get(&7001), Some(&JobState::Failed));
        assert_eq!(before.get(&7002), Some(&JobState::Errored));

        store
            .export(&[&Event::ProcessInstanceMigrated {
                instance_key: INST,
                target_process_id: "p2".to_string(),
                target_process_definition_key: target_key,
                element_mappings: vec![("t".to_string(), "t2".to_string())],
                migrated_flow_scopes: vec![],
                subscriptions: vec![],
                child_instances: vec![],
                join_scoped: true,
                compensation_subscriptions: vec![],
                compensation_migrated: true,
            }])
            .unwrap();

        // Both the parked and the terminal job re-home onto the target element
        // id and pick up the target definition identity — matching the engine.
        for job in store.jobs() {
            assert_eq!(
                job.element_id, "t2",
                "job {} left pointing at stale source element id",
                job.key
            );
            assert_eq!(job.process_definition_id, "p2");
            assert_eq!(job.process_definition_key, target_key.to_string());
        }
    }

    #[test]
    fn preserves_the_activating_worker_on_terminal_failed_and_errored_jobs() {
        // #959 — the read model must mirror the engine: a terminal, incident-bearing
        // job transition (`JobFailed` with 0 retries → Failed, `JobErrorThrown` →
        // Errored) retains the last activating `worker` so an incident joined by
        // `jobKey` can attribute the failure. A job that returns to the activatable
        // pool (retries remaining) drops its worker.
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                // A job that fails terminally after activation by `w1`.
                &Event::JobCreated {
                    job_key: 8001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobActivated {
                    job_key: 8001,
                    instance_key: INST,
                    worker: "w1".to_string(),
                    deadline: 60_000,
                    activated_at: Some(1),
                    lease_token: None,
                    durable: false,
                    fetch_variables: Vec::new(),
                },
                &Event::JobFailed {
                    job_key: 8001,
                    instance_key: INST,
                    retries: 0,
                    worker: Some("w1".to_string()),
                    error_message: None,
                    retry_backoff_until: None,
                },
                // A job that throws a terminal (uncaught) error after activation by `w2`.
                &Event::JobCreated {
                    job_key: 8002,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobActivated {
                    job_key: 8002,
                    instance_key: INST,
                    worker: "w2".to_string(),
                    deadline: 60_000,
                    activated_at: Some(1),
                    lease_token: None,
                    durable: false,
                    fetch_variables: Vec::new(),
                },
                &Event::JobErrorThrown {
                    job_key: 8002,
                    instance_key: INST,
                    error_code: "BOOM".to_string(),
                    worker: Some("w2".to_string()),
                    error_message: None,
                },
                // A job that fails with retries left, returning to the pool after `w3`.
                &Event::JobCreated {
                    job_key: 8003,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 2,
                    secret_provenance: Vec::new(),
                },
                &Event::JobActivated {
                    job_key: 8003,
                    instance_key: INST,
                    worker: "w3".to_string(),
                    deadline: 60_000,
                    activated_at: Some(1),
                    lease_token: None,
                    durable: false,
                    fetch_variables: Vec::new(),
                },
                &Event::JobFailed {
                    job_key: 8003,
                    instance_key: INST,
                    retries: 1,
                    worker: Some("w3".to_string()),
                    error_message: None,
                    retry_backoff_until: None,
                },
            ])
            .unwrap();

        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();

        let failed = &jobs[&8001];
        assert_eq!(failed.state, JobState::Failed);
        assert_eq!(failed.worker.as_deref(), Some("w1"));

        let errored = &jobs[&8002];
        assert_eq!(errored.state, JobState::Errored);
        assert_eq!(errored.worker.as_deref(), Some("w2"));

        let requeued = &jobs[&8003];
        assert_eq!(requeued.state, JobState::Created);
        assert_eq!(requeued.worker, None);
    }

    #[test]
    fn attributes_the_worker_on_terminal_jobs_from_the_event_without_a_projected_activation() {
        // #959 — regression guard for the *leader-local* activation path: under
        // leader-local activation `Journal::activate_jobs` never exports
        // `JobActivated`, so the read-model row's `worker` is still NULL when the
        // terminal event arrives. Preserving the existing (NULL) column was a
        // no-op there — `/v2/jobs` still showed an empty worker. The terminal
        // event now *carries* the activating worker, so the projection sets it
        // even with no preceding `JobActivated`, making the incident attributable.
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                // Failed terminally — NO JobActivated was exported (leader-local).
                &Event::JobCreated {
                    job_key: 9001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobFailed {
                    job_key: 9001,
                    instance_key: INST,
                    retries: 0,
                    worker: Some("host-a-senior".to_string()),
                    error_message: None,
                    retry_backoff_until: None,
                },
                // Errored terminally — again no JobActivated projection.
                &Event::JobCreated {
                    job_key: 9002,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobErrorThrown {
                    job_key: 9002,
                    instance_key: INST,
                    error_code: "BOOM".to_string(),
                    worker: Some("host-b-senior".to_string()),
                    error_message: None,
                },
            ])
            .unwrap();

        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();

        let failed = &jobs[&9001];
        assert_eq!(failed.state, JobState::Failed);
        assert_eq!(failed.worker.as_deref(), Some("host-a-senior"));

        let errored = &jobs[&9002];
        assert_eq!(errored.state, JobState::Errored);
        assert_eq!(errored.worker.as_deref(), Some("host-b-senior"));
    }

    #[test]
    fn attributes_the_worker_on_a_successful_completion_including_a_husk() {
        // #1191 — closes the asymmetric attribution gap: a *successful* completion
        // must retain the activating worker on the read-model leader-local path
        // too (where `JobActivated` is never exported), mirroring the terminal
        // `JobFailed` / `JobErrorThrown` rows. This is what makes a **husk** — a
        // COMPLETED job that minted no AgentInstance — attributable to its worker
        // via the `AgentInstance.jobKey → completed Job.worker` join.
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                // Completed — NO JobActivated was exported (leader-local path).
                &Event::JobCreated {
                    job_key: 9101,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "review-round".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobCompleted {
                    job_key: 9101,
                    instance_key: INST,
                    created_at: 1,
                    job_type: "review-round".to_string(),
                    worker: Some("host-a-senior".to_string()),
                    completed_at: 0,
                    deadline: None,
                },
                // A completion with no activating worker leaves it NULL, not "".
                &Event::JobCreated {
                    job_key: 9102,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "review-round".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobCompleted {
                    job_key: 9102,
                    instance_key: INST,
                    created_at: 1,
                    job_type: "review-round".to_string(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
            ])
            .unwrap();

        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();

        let husk = &jobs[&9101];
        assert_eq!(husk.state, JobState::Completed);
        assert_eq!(husk.worker.as_deref(), Some("host-a-senior"));

        let no_worker = &jobs[&9102];
        assert_eq!(no_worker.state, JobState::Completed);
        assert_eq!(no_worker.worker, None);
    }

    #[test]
    fn an_empty_worker_on_a_terminal_event_projects_to_null_not_an_empty_attribution() {
        // #1191 — an *empty* worker string on a persisted terminal event
        // (`Some("")`, e.g. replayed from before the engine reducer normalized it
        // at the source) must NOT be stored as an attribution: under
        // `COALESCE(?, worker)` a non-NULL `""` would overwrite / pin the row to
        // an empty worker instead of leaving it NULL. The projection normalizes
        // `Some("")` to `None` so the row stays NULL across all three terminal
        // paths (completed / failed / errored).
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::JobCreated {
                    job_key: 9201,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "review-round".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobCompleted {
                    job_key: 9201,
                    instance_key: INST,
                    created_at: 1,
                    job_type: "review-round".to_string(),
                    worker: Some(String::new()),
                    completed_at: 0,
                    deadline: None,
                },
                &Event::JobCreated {
                    job_key: 9202,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobFailed {
                    job_key: 9202,
                    instance_key: INST,
                    retries: 0,
                    worker: Some(String::new()),
                    error_message: None,
                    retry_backoff_until: None,
                },
                &Event::JobCreated {
                    job_key: 9203,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobErrorThrown {
                    job_key: 9203,
                    instance_key: INST,
                    error_code: "BOOM".to_string(),
                    worker: Some(String::new()),
                    error_message: None,
                },
            ])
            .unwrap();

        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();

        let completed = &jobs[&9201];
        assert_eq!(completed.state, JobState::Completed);
        assert_eq!(completed.worker, None);

        let failed = &jobs[&9202];
        assert_eq!(failed.state, JobState::Failed);
        assert_eq!(failed.worker, None);

        let errored = &jobs[&9203];
        assert_eq!(errored.state, JobState::Errored);
        assert_eq!(errored.worker, None);
    }

    #[test]
    fn an_empty_durable_activation_worker_is_not_pinned_onto_the_completed_row() {
        // #1191 — the terminal `COALESCE(?, worker)` only leaves the completed row
        // NULL if the *activation* projection did not already write an empty
        // string. A durable activation carrying `worker: ""` (an explicitly
        // supplied empty worker, or replay of a `JobActivated` written before the
        // engine reducer normalized it) must project to SQL NULL, not `""` —
        // otherwise the completion, which now normalizes its own capture to
        // `worker: None`, would `COALESCE(NULL, "")` and pin the completed row to
        // an empty attribution. Guard the activation → completion path end to end.
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::JobCreated {
                    job_key: 9301,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "review-round".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                // Durable activation with an explicitly-empty worker: the
                // projection must land NULL, not `""`.
                &Event::JobActivated {
                    job_key: 9301,
                    instance_key: INST,
                    worker: String::new(),
                    deadline: 60_000,
                    activated_at: Some(1),
                    lease_token: None,
                    durable: true,
                    fetch_variables: Vec::new(),
                },
                // Completion carries no attribution (the engine normalized its
                // capture to `None`); `COALESCE(NULL, worker)` must not resurrect
                // an empty activation string.
                &Event::JobCompleted {
                    job_key: 9301,
                    instance_key: INST,
                    created_at: 1,
                    job_type: "review-round".to_string(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
            ])
            .unwrap();

        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();
        let completed = &jobs[&9301];
        assert_eq!(completed.state, JobState::Completed);
        assert_eq!(completed.worker, None);
    }

    #[test]
    fn a_snapshot_seeded_empty_worker_is_not_pinned_onto_the_completed_row() {
        use nanobpmn_engine_core::{Job, JobKind, State};

        // #1191 — below-compaction-floor recovery seeds job rows directly from
        // the engine snapshot via `project_engine_state`, NOT from the
        // event-driven projection. A snapshot written before the engine reducer
        // normalized empty workers can hold `Job.worker == Some("")` for a job
        // activated with an explicitly-empty worker. Seeding that verbatim would
        // write `""` into the row; a subsequent `JobCompleted` (whose own capture
        // is now normalized to `None`) would then `COALESCE(NULL, "")` and pin the
        // completed row to a bogus empty attribution. The seeding binding must
        // normalize through `worker_attribution` exactly like the event path, so
        // the seeded row lands SQL NULL and the terminal COALESCE stays clean.
        let mut state = State::default();
        state.jobs.insert(
            9401,
            Job {
                key: 9401,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "t".to_string(),
                job_type: "review-round".to_string(),
                state: JobState::Activated,
                worker: Some(String::new()),
                deadline: Some(60_000),
                activated_at: Some(1),
                activation_timeout: Some(60_000),
                lease_token: None,
                durable_activation: true,
                activated: true,
                retries: 1,
                priority: 0,
                created_at: 1,
                kind: JobKind::BpmnElement,
                error_message: None,
                error_code: None,
                has_failed_with_retries_left: false,
                settled_tokens: Vec::new(),
                terminal_end: None,
                secret_provenance: Vec::new(),
                retry_backoff_until: None,
            },
        );

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(&state).unwrap();

        // The seed itself must have normalized the empty worker to NULL.
        let seeded: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();
        assert_eq!(
            seeded[&9401].worker, None,
            "seeded empty worker must be NULL"
        );

        // A completion carrying no attribution must not resurrect the empty string.
        store
            .export(&[&Event::JobCompleted {
                job_key: 9401,
                instance_key: INST,
                created_at: 2,
                job_type: "review-round".to_string(),
                worker: None,
                completed_at: 0,
                deadline: None,
            }])
            .unwrap();

        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();
        let completed = &jobs[&9401];
        assert_eq!(completed.state, JobState::Completed);
        assert_eq!(completed.worker, None);
    }

    #[test]
    fn a_compaction_floor_rebuild_preserves_job_error_message_code_and_retries_left_flag() {
        use nanobpmn_engine_core::{Job, JobKind, State};

        // #1327 / #1328 review — below-compaction-floor recovery re-seeds job rows
        // from the engine snapshot via `project_engine_state`, NOT from the (now
        // compacted) `JobFailed`/`JobErrorThrown` events. The engine retains the
        // last error message/code and the retries-left flag on `Job`, so the
        // seeding binding must carry them through; otherwise a reset/corrupt read
        // model comes back with NULL/false even for failures written by this
        // version. Covers all three fields across a failed-with-retries job, a
        // terminally-failed job, and a thrown-error job.
        let base_job = |key, state| Job {
            key,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            state,
            worker: None,
            deadline: None,
            activated_at: None,
            activation_timeout: None,
            lease_token: None,
            durable_activation: false,
            activated: true,
            retries: 0,
            priority: 0,
            created_at: 1,
            kind: JobKind::BpmnElement,
            error_message: None,
            error_code: None,
            has_failed_with_retries_left: false,
            settled_tokens: Vec::new(),
            terminal_end: None,
            secret_provenance: Vec::new(),
            retry_backoff_until: None,
        };
        let mut state = State::default();
        // Failed with retries left.
        state.jobs.insert(9601, {
            let mut j = base_job(9601, JobState::Created);
            j.retries = 2;
            j.error_message = Some("upstream 503".to_string());
            j.has_failed_with_retries_left = true;
            j
        });
        // Terminally failed (retries exhausted).
        state.jobs.insert(9602, {
            let mut j = base_job(9602, JobState::Failed);
            j.error_message = Some("gave up".to_string());
            j
        });
        // Thrown error (code + message, retries left → flag set).
        state.jobs.insert(9603, {
            let mut j = base_job(9603, JobState::Errored);
            j.retries = 1;
            j.error_code = Some("E42".to_string());
            j.error_message = Some("card declined".to_string());
            j.has_failed_with_retries_left = true;
            j
        });

        // Pre-#1551 snapshot shapes: a terminal job whose retries-left flag was
        // never cleared (the engine only began clearing it at the terminal
        // transition in #1551). Seeding must not let these select their
        // instance for `hasRetriesLeft` searches / migration batches.
        state.jobs.insert(9604, {
            let mut j = base_job(9604, JobState::Completed);
            j.retries = 2;
            j.has_failed_with_retries_left = true;
            j
        });
        state.jobs.insert(9605, {
            let mut j = base_job(9605, JobState::Canceled);
            j.retries = 2;
            j.has_failed_with_retries_left = true;
            j
        });

        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(&state).unwrap();
        let seeded: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();

        assert_eq!(seeded[&9601].error_message.as_deref(), Some("upstream 503"));
        assert!(seeded[&9601].has_failed_with_retries_left);
        assert!(seeded[&9601].error_code.is_none());

        assert_eq!(seeded[&9602].error_message.as_deref(), Some("gave up"));
        assert!(!seeded[&9602].has_failed_with_retries_left);

        assert_eq!(seeded[&9603].error_code.as_deref(), Some("E42"));
        assert_eq!(
            seeded[&9603].error_message.as_deref(),
            Some("card declined")
        );
        assert!(seeded[&9603].has_failed_with_retries_left);

        // #1551 review — the pre-change snapshot shapes seed with the flag
        // CLEARED: a terminal job is never retry-eligible, so it must not
        // select its instance for `hasRetriesLeft` searches / migration batches.
        assert!(
            !seeded[&9604].has_failed_with_retries_left,
            "a completed job seeded from a pre-#1551 snapshot must not match hasRetriesLeft"
        );
        assert!(
            !seeded[&9605].has_failed_with_retries_left,
            "a canceled job seeded from a pre-#1551 snapshot must not match hasRetriesLeft"
        );
    }

    #[test]
    fn a_legacy_empty_worker_row_is_cleared_by_a_terminal_event_carrying_no_attribution() {
        use rusqlite::params;

        // #1191 — the read-model DB is migrated *non-destructively* (additive
        // ALTER/CREATE; existing rows survive — a destructive rebuild only happens
        // on a format-version bump, which reprojects anyway), so a database written
        // before this PR can still hold `worker = ''` for a job the *old*
        // `JobActivated` projection recorded from an explicitly-empty worker. A
        // later terminal event carrying no attribution (`worker == None`) must not
        // resurrect that bogus empty string: a bare `COALESCE(NULL, worker)` would
        // keep `''`, so the terminal paths fall back through
        // `COALESCE(?, NULLIF(worker, ''))` and land SQL NULL. Covers all three
        // terminal paths (completed / failed / errored).
        for (job_key, terminal) in [
            (
                9501u64,
                Event::JobCompleted {
                    job_key: 9501,
                    instance_key: INST,
                    created_at: 2,
                    job_type: "review-round".to_string(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
            ),
            (
                9502,
                Event::JobFailed {
                    job_key: 9502,
                    instance_key: INST,
                    retries: 0,
                    worker: None,
                    error_message: None,
                    retry_backoff_until: None,
                },
            ),
            (
                9503,
                Event::JobErrorThrown {
                    job_key: 9503,
                    instance_key: INST,
                    error_code: "BOOM".to_string(),
                    worker: None,
                    error_message: None,
                },
            ),
        ] {
            let store = ReadStore::open(None).unwrap();
            // Simulate the legacy persisted row directly: the current projection
            // normalizes `''` away at the source, so bypass it and write the row
            // exactly as a pre-#1191 build would have left it.
            store
                .conn
                .lock()
                .unwrap()
                .execute(
                    "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                     job_type, state, retries, worker, process_definition_id, \
                     process_definition_key) \
                     VALUES (?1, ?2, ?3, 't', 'review-round', ?4, 1, '', 'p', '500')",
                    params![
                        job_key as i64,
                        INST as i64,
                        TASK_EI as i64,
                        super::job_state_code(JobState::Activated),
                    ],
                )
                .unwrap();

            // Precondition: the legacy row really does hold an empty attribution.
            let before: HashMap<Key, super::JobRow> =
                store.jobs().into_iter().map(|j| (j.key, j)).collect();
            assert_eq!(
                before[&job_key].worker,
                Some(String::new()),
                "legacy row must start with an empty-string worker"
            );

            store.export(&[&terminal]).unwrap();

            let jobs: HashMap<Key, super::JobRow> =
                store.jobs().into_iter().map(|j| (j.key, j)).collect();
            assert_eq!(
                jobs[&job_key].worker, None,
                "terminal event carrying no attribution must clear the legacy '' worker to NULL"
            );
        }
    }

    #[test]
    fn projects_job_timing_creation_last_update_and_end() {
        // #1344 — Camunda-parity job timing. A created→completed job satisfies
        // `creationTime <= lastUpdateTime == endTime`; a re-delivery is a no-op; a
        // cancelled job carries an `endTime` while a failed or timed-out one does
        // not; and the deadline is NOT cleared on completion.
        let store = ReadStore::open(None).unwrap();
        let job = |key, eik, element_id: &str| Event::JobCreated {
            job_key: key,
            instance_key: INST,
            element_instance_key: eik,
            element_id: element_id.to_string(),
            job_type: "worker".to_string(),
            created_at: 123,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let activate = |key, deadline| Event::JobActivated {
            job_key: key,
            instance_key: INST,
            worker: "W".into(),
            deadline,
            // `activated_at` is the engine's monotonic activation instant, always
            // `>= created_at` (123) — a value below it is impossible in
            // production and would trip the #1346 replay gate.
            activated_at: Some(124),
            fetch_variables: Vec::new(),
            lease_token: None,
            durable: false,
        };
        let complete = |key| Event::JobCompleted {
            job_key: key,
            instance_key: INST,
            created_at: 0,
            job_type: String::new(),
            worker: None,
            completed_at: 0,
            deadline: None,
        };
        let get = |k: Key| store.jobs().into_iter().find(|j| j.key == k).unwrap();

        store
            .export(&[&deploy(), &created(), &job(7001, TASK_EI, "t")])
            .unwrap();
        let created_row = get(7001);
        assert_eq!(created_row.created_at_ms, 123);
        // `lastUpdateTime` seeds from the (deterministic) creation instant; the
        // job has not ended yet.
        assert_eq!(created_row.last_update_ms, Some(123));
        assert_eq!(created_row.end_ms, None);

        // Activate (not projected onto the timing row — Camunda parity) then
        // complete.
        store.export(&[&activate(7001, 9999)]).unwrap();
        assert_eq!(
            get(7001).last_update_ms,
            Some(123),
            "activation must NOT move lastUpdateTime"
        );
        store.export(&[&complete(7001)]).unwrap();
        let completed = get(7001);
        assert!(completed.end_ms.is_some(), "a completed job has an endTime");
        assert_eq!(
            completed.last_update_ms, completed.end_ms,
            "lastUpdateTime == endTime on completion"
        );
        assert!(
            completed.created_at_ms <= completed.last_update_ms.unwrap(),
            "creationTime <= lastUpdateTime"
        );
        assert_eq!(
            completed.deadline_ms,
            Some(9999),
            "the deadline is kept on completion (Camunda parity)"
        );

        // Re-delivering the terminal event is a no-op for both timestamps.
        store.export(&[&complete(7001)]).unwrap();
        let redelivered = get(7001);
        assert_eq!(redelivered.end_ms, completed.end_ms);
        assert_eq!(redelivered.last_update_ms, completed.last_update_ms);

        // A cancelled job gets an endTime.
        store.export(&[&job(7002, 1002, "t")]).unwrap();
        store
            .export(&[&Event::JobCanceled {
                job_key: 7002,
                instance_key: INST,
                canceled_at: 0,
                deadline: None,
            }])
            .unwrap();
        assert!(get(7002).end_ms.is_some(), "a cancelled job has an endTime");

        // A terminally failed job (retries exhausted) has NO endTime, but its
        // lastUpdateTime moved off the creation instant.
        store.export(&[&job(7003, 1003, "t")]).unwrap();
        store
            .export(&[&Event::JobFailed {
                job_key: 7003,
                instance_key: INST,
                retries: 0,
                worker: None,
                error_message: None,
                retry_backoff_until: None,
            }])
            .unwrap();
        let failed = get(7003);
        assert_eq!(failed.end_ms, None, "a failed job has no endTime");
        assert!(failed.last_update_ms.is_some());

        // A timed-out (lock-expired) job likewise has no endTime.
        store.export(&[&job(7004, 1004, "t")]).unwrap();
        store.export(&[&activate(7004, 50)]).unwrap();
        store
            .export(&[&Event::JobLockExpired {
                job_key: 7004,
                instance_key: INST,
            }])
            .unwrap();
        assert_eq!(get(7004).end_ms, None, "a timed-out job has no endTime");
    }

    #[test]
    fn job_timing_last_update_frozen_once_terminal() {
        // #1344 regression — the `lastUpdateTime == endTime` invariant + the
        // "re-delivering events doesn't move the times" contract must survive a
        // stray non-terminal job event landing on an ALREADY-terminal job (the
        // overlapping-prefix replay the `export` docstring promises is idempotent
        // re-projects the WHOLE prefix with a fresh batch `now_ms`, so a terminal
        // job's earlier FAILED/RETRIES_UPDATED/TIMEOUT_UPDATED record re-runs
        // after its COMPLETED/CANCELED). Without the `end_ms`-guard on
        // `last_update_ms` these would push `lastUpdateTime` PAST `endTime`.
        let store = ReadStore::open(None).unwrap();
        let job = |key, eik, element_id: &str| Event::JobCreated {
            job_key: key,
            instance_key: INST,
            element_instance_key: eik,
            element_id: element_id.to_string(),
            job_type: "worker".to_string(),
            created_at: 123,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let get = |k: Key| store.jobs().into_iter().find(|j| j.key == k).unwrap();

        // Completed job, then every non-terminal job event re-delivered for it.
        store
            .export(&[
                &deploy(),
                &created(),
                &job(8001, TASK_EI, "t"),
                &Event::JobCompleted {
                    job_key: 8001,
                    instance_key: INST,
                    created_at: 0,
                    job_type: String::new(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
            ])
            .unwrap();
        let completed = get(8001);
        let end = completed.end_ms.expect("completed job has an endTime");
        assert_eq!(completed.last_update_ms, Some(end));

        for stray in [
            Event::JobFailed {
                job_key: 8001,
                instance_key: INST,
                retries: 2,
                worker: None,
                error_message: Some("late".into()),
                retry_backoff_until: None,
            },
            Event::JobErrorThrown {
                job_key: 8001,
                instance_key: INST,
                error_code: "E".into(),
                worker: None,
                error_message: None,
            },
            Event::JobRetriesUpdated {
                job_key: 8001,
                instance_key: INST,
                retries: 5,
                operation_reference: None,
            },
            Event::JobTimeoutUpdated {
                job_key: 8001,
                instance_key: INST,
                deadline: 77,
                operation_reference: None,
            },
        ] {
            store.export(&[&stray]).unwrap();
            let row = get(8001);
            assert_eq!(
                row.end_ms,
                Some(end),
                "a stray non-terminal event must not change endTime"
            );
            assert_eq!(
                row.last_update_ms,
                Some(end),
                "lastUpdateTime stays frozen at endTime for a terminal job (no inversion)"
            );
            assert!(
                row.last_update_ms.unwrap() <= row.end_ms.unwrap(),
                "lastUpdateTime must never exceed endTime"
            );
        }

        // A cancelled job (end set) is equally protected against a stray FAILED.
        store.export(&[&job(8002, 1002, "t")]).unwrap();
        store
            .export(&[&Event::JobCanceled {
                job_key: 8002,
                instance_key: INST,
                canceled_at: 0,
                deadline: None,
            }])
            .unwrap();
        let canceled_end = get(8002).end_ms.expect("cancelled job has an endTime");
        store
            .export(&[&Event::JobFailed {
                job_key: 8002,
                instance_key: INST,
                retries: 1,
                worker: None,
                error_message: None,
                retry_backoff_until: None,
            }])
            .unwrap();
        assert_eq!(
            get(8002).last_update_ms,
            Some(canceled_end),
            "lastUpdateTime stays frozen at endTime for a cancelled job"
        );
    }

    #[test]
    fn job_timing_last_update_frozen_for_terminal_states_without_end_time() {
        // #1344 regression — a FAILED (retries exhausted) or ERROR_THROWN job is
        // TERMINAL but deliberately keeps `end_ms` NULL (Camunda stamps no
        // `endTime` for a failed/errored job). The `end_ms`-guard alone therefore
        // never engages for these states, so re-delivering the SAME terminal event
        // (the overlapping-prefix replay `export` promises is idempotent) would
        // stamp a fresh `now_ms` onto `lastUpdateTime` every time. The freeze must
        // ALSO hold the value once the job sits in a terminal `endTime`-less state
        // (Failed/Errored), while still stamping the FIRST transition.
        let store = ReadStore::open(None).unwrap();
        let job = |key, eik, element_id: &str| Event::JobCreated {
            job_key: key,
            instance_key: INST,
            element_instance_key: eik,
            element_id: element_id.to_string(),
            job_type: "worker".to_string(),
            created_at: 123,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let get = |k: Key| store.jobs().into_iter().find(|j| j.key == k).unwrap();

        // Terminal FAILED (retries exhausted): first delivery stamps, re-delivery
        // must NOT move `lastUpdateTime`.
        store
            .export(&[&deploy(), &created(), &job(8201, TASK_EI, "t")])
            .unwrap();
        let fail = |key| Event::JobFailed {
            job_key: key,
            instance_key: INST,
            retries: 0,
            worker: None,
            error_message: Some("boom".into()),
            retry_backoff_until: None,
        };
        store.export(&[&fail(8201)]).unwrap();
        let failed = get(8201);
        assert_eq!(failed.end_ms, None, "a failed job has no endTime");
        let failed_lu = failed
            .last_update_ms
            .expect("a failed job has a lastUpdateTime");
        assert!(
            failed_lu > 123,
            "the first terminal transition stamps lastUpdateTime"
        );
        store.export(&[&fail(8201)]).unwrap();
        assert_eq!(
            get(8201).last_update_ms,
            Some(failed_lu),
            "re-delivering FAILED must not move lastUpdateTime (no endTime to freeze at)"
        );

        // Terminal ERROR_THROWN: same contract — first stamps, re-delivery frozen.
        store.export(&[&job(8202, 1002, "t")]).unwrap();
        let throw = |key| Event::JobErrorThrown {
            job_key: key,
            instance_key: INST,
            error_code: "E".into(),
            worker: None,
            error_message: None,
        };
        store.export(&[&throw(8202)]).unwrap();
        let errored = get(8202);
        assert_eq!(errored.end_ms, None, "an errored job has no endTime");
        let errored_lu = errored
            .last_update_ms
            .expect("an errored job has a lastUpdateTime");
        store.export(&[&throw(8202)]).unwrap();
        assert_eq!(
            get(8202).last_update_ms,
            Some(errored_lu),
            "re-delivering ERROR_THROWN must not move lastUpdateTime"
        );

        // A terminal-state job must ALSO be frozen against EVERY stray
        // genuinely-terminal event replayed after it (a re-delivered FAILED /
        // ERROR_THROWN / TIMEOUT_UPDATED) — none may move `lastUpdateTime`.
        // `RETRIES_UPDATED` is deliberately NOT in this set: the engine permits a
        // genuine retries top-up on a parked Failed/Errored job (incident
        // recovery), so it is not always a re-delivery — see the dedicated test
        // `retries_update_on_a_parked_terminal_job_stamps_last_update`.
        for stray in [
            Event::JobFailed {
                job_key: 8202,
                instance_key: INST,
                retries: 0,
                worker: None,
                error_message: Some("stray".into()),
                retry_backoff_until: None,
            },
            Event::JobErrorThrown {
                job_key: 8202,
                instance_key: INST,
                error_code: "E2".into(),
                worker: None,
                error_message: None,
            },
            Event::JobTimeoutUpdated {
                job_key: 8202,
                instance_key: INST,
                deadline: 77,
                operation_reference: None,
            },
        ] {
            store.export(&[&stray]).unwrap();
            assert_eq!(
                get(8202).last_update_ms,
                Some(errored_lu),
                "a stray terminal-event re-delivery must not move an errored job's lastUpdateTime"
            );
        }
    }

    #[test]
    fn legacy_job_without_created_at_surfaces_non_null_creation_time() {
        // #1344 — a legacy `JobCreated` (created_at == 0, serialized before the
        // field existed) must still surface a non-null `creationTime`: both
        // `created_at_ms` and `last_update_ms` fall back to the batch observation
        // time, so `creationTime == lastUpdateTime` rather than a null creation
        // time against a populated last-update time. Covers both the event path
        // and the snapshot (`project_engine_state`) reseed path.
        let store = ReadStore::open(None).unwrap();
        let get = |k: Key| store.jobs().into_iter().find(|j| j.key == k).unwrap();

        store
            .export(&[
                &deploy(),
                &created(),
                &Event::JobCreated {
                    job_key: 8101,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 0,
                    priority: 0,
                    retries: 3,
                    secret_provenance: Vec::new(),
                },
            ])
            .unwrap();
        let row = get(8101);
        assert_ne!(
            row.created_at_ms, 0,
            "a legacy job must surface a non-null creationTime (batch-time fallback)"
        );
        assert_eq!(
            Some(row.created_at_ms),
            row.last_update_ms,
            "creationTime == lastUpdateTime for a legacy job"
        );
    }

    /// Defect-class guard (#1344 review): every job-creation variant the engine
    /// emits must land a row in the durable jobs table — a creation event routed
    /// to the projector's no-op arm leaves the job invisible to the jobs read
    /// surface (and to every subsequent timing projection). `JobCreated` and
    /// `ExecutionListenerJobCreated` were covered; `TaskListenerJobCreated`
    /// (ADR 0037 §6) was silently dropped. This pins the task-listener variant:
    /// creation projects the row with `JobKind::TaskListener` and seeds
    /// `creationTime`/`lastUpdateTime` from the engine-carried `created_at`,
    /// exactly like its siblings.
    #[test]
    fn task_listener_job_created_projects_into_the_jobs_table() {
        use nanobpmn_engine_core::TaskListenerEventType;
        let store = ReadStore::open(None).unwrap();
        let created = || Event::TaskListenerJobCreated {
            job_key: 8151,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "ut".to_string(),
            user_task_key: 8150,
            job_type: "task-listener".to_string(),
            event_type: TaskListenerEventType::Completing,
            listener_index: 0,
            created_at: 1_234,
            retries: 3,
        };
        store.export(&[&deploy(), &created(), &created()]).unwrap();

        let row = store
            .jobs()
            .into_iter()
            .find(|j| j.key == 8151)
            .expect("a task-listener job must be projected into the jobs table");
        assert_eq!(row.state, JobState::Created);
        assert_eq!(
            row.kind,
            JobKind::TaskListener {
                event_type: TaskListenerEventType::Completing,
                index: 0,
                user_task_key: 0,
            },
            "the kind discriminant + listener event type survive the projection"
        );
        assert_eq!(row.created_at_ms, 1_234);
        assert_eq!(
            row.last_update_ms,
            Some(1_234),
            "creationTime == lastUpdateTime at creation (#1344)"
        );

        // The ON CONFLICT replay no-op is shared with the sibling creation
        // variants: a re-delivery must not move either timestamp.
        store.export(&[&created()]).unwrap();
        let again = store.jobs().into_iter().find(|j| j.key == 8151).unwrap();
        assert_eq!(again.created_at_ms, 1_234);
        assert_eq!(again.last_update_ms, Some(1_234));
    }

    #[test]
    fn legacy_snapshot_job_surfaces_non_null_creation_time() {
        use nanobpmn_engine_core::{Job, JobKind, State};
        // The snapshot reseed path (`project_engine_state`) must apply the same
        // batch-time fallback to `created_at_ms` for a legacy job (created_at == 0)
        // so a compaction-floor recovery does not leave `creationTime` null while
        // `lastUpdateTime` is populated (#1344).
        let mut state = State::default();
        state.jobs.insert(
            8201,
            Job {
                key: 8201,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                state: JobState::Created,
                worker: None,
                deadline: None,
                activated_at: None,
                activation_timeout: None,
                lease_token: None,
                durable_activation: false,
                activated: false,
                retries: 3,
                priority: 0,
                created_at: 0,
                kind: JobKind::BpmnElement,
                error_message: None,
                error_code: None,
                has_failed_with_retries_left: false,
                settled_tokens: Vec::new(),
                terminal_end: None,
                secret_provenance: Vec::new(),
                retry_backoff_until: None,
            },
        );
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store.seed_from_engine_state(&state).unwrap();
        let row = store.jobs().into_iter().find(|j| j.key == 8201).unwrap();
        assert_ne!(
            row.created_at_ms, 0,
            "a legacy snapshot-seeded job must surface a non-null creationTime"
        );
        assert_eq!(
            Some(row.created_at_ms),
            row.last_update_ms,
            "creationTime == lastUpdateTime for a legacy snapshot job"
        );
    }

    #[test]
    fn projects_opaque_job_leases_for_both_activation_read_set_forms() {
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                &Event::JobCreated {
                    job_key: 7001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".into(),
                    job_type: "worker".into(),
                    created_at: 1,
                    priority: 0,
                    retries: 3,
                    secret_provenance: Vec::new(),
                },
            ])
            .unwrap();
        assert!(store.jobs()[0].lease_token.is_none());
        for (token, fetch_variables) in [
            ("lease:opaque/0001", Vec::new()),
            ("lease:opaque/0002", vec!["input".into()]),
        ] {
            store
                .export(&[&Event::JobActivated {
                    job_key: 7001,
                    instance_key: INST,
                    worker: "W".into(),
                    deadline: 100,
                    activated_at: Some(1),
                    fetch_variables,
                    lease_token: Some(token.into()),
                    durable: false,
                }])
                .unwrap();
            assert_eq!(store.jobs()[0].lease_token.as_deref(), Some(token));
        }
        {
            let conn = store.conn.lock().unwrap();
            conn.execute_batch(
                "ALTER TABLE jobs RENAME COLUMN lease_token TO old_lease_token; \
                 ALTER TABLE jobs ADD COLUMN lease_token INTEGER; \
                 UPDATE jobs SET lease_token = 314;",
            )
            .unwrap();
        }
        assert_eq!(store.jobs()[0].lease_token.as_deref(), Some("314"));
    }

    #[test]
    fn projects_job_error_message_code_and_failed_with_retries_left() {
        // #1327 — Zeebe stores the worker's errorMessage on the job on EVERY fail
        // (retries left or not) and errorCode on a thrown error; the exporter
        // sets `jobFailedWithRetriesLeft` on FAILED / ERROR_THROWN from the
        // record's retries. The row must carry all three.
        let store = ReadStore::open(None).unwrap();
        let job = |key| Event::JobCreated {
            job_key: key,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 1,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let row = |store: &ReadStore, key| store.jobs().into_iter().find(|j| j.key == key).unwrap();
        store
            .export(&[&deploy(), &created(), &job(7001), &job(7002)])
            .unwrap();
        assert!(row(&store, 7001).error_message.is_none());
        assert!(!row(&store, 7001).has_failed_with_retries_left);

        store
            .export(&[&Event::JobFailed {
                job_key: 7001,
                instance_key: INST,
                retries: 2,
                worker: None,
                error_message: Some("upstream 503".to_string()),
                retry_backoff_until: None,
            }])
            .unwrap();
        let r = row(&store, 7001);
        assert_eq!(r.error_message.as_deref(), Some("upstream 503"));
        assert!(r.has_failed_with_retries_left);
        assert!(r.error_code.is_none());

        // A legacy (pre-field) event keeps the last known message; the final
        // fail overwrites it and clears the retries-left flag.
        store
            .export(&[&Event::JobFailed {
                job_key: 7001,
                instance_key: INST,
                retries: 1,
                worker: None,
                error_message: None,
                retry_backoff_until: None,
            }])
            .unwrap();
        assert_eq!(
            row(&store, 7001).error_message.as_deref(),
            Some("upstream 503")
        );
        store
            .export(&[&Event::JobFailed {
                job_key: 7001,
                instance_key: INST,
                retries: 0,
                worker: None,
                error_message: Some("gave up".to_string()),
                retry_backoff_until: None,
            }])
            .unwrap();
        let r = row(&store, 7001);
        assert_eq!(r.error_message.as_deref(), Some("gave up"));
        assert!(!r.has_failed_with_retries_left);

        store
            .export(&[&Event::JobErrorThrown {
                job_key: 7002,
                instance_key: INST,
                error_code: "E42".to_string(),
                worker: None,
                error_message: Some("card declined".to_string()),
            }])
            .unwrap();
        let r = row(&store, 7002);
        assert_eq!(r.error_code.as_deref(), Some("E42"));
        assert_eq!(r.error_message.as_deref(), Some("card declined"));
        // Exporter parity: ERROR_THROWN with retries > 0 counts as "failed with
        // retries left" (JobHandler keys the flag off the record's retries).
        assert!(r.has_failed_with_retries_left);
    }

    #[test]
    fn retries_left_flag_tracks_retry_updates_and_terminal_transitions() {
        // #1551 review — the read-model `has_failed_with_retries_left` column
        // feeds the process-instance `hasRetriesLeft` filter (search + batch
        // migration), so it must describe retry eligibility NOW, not the last
        // failure record: track `JobRetriesUpdated` in both directions and clear
        // on the terminal transitions.
        let store = ReadStore::open(None).unwrap();
        let job = |key| Event::JobCreated {
            job_key: key,
            instance_key: INST,
            element_instance_key: TASK_EI,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 1,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let row = |store: &ReadStore, key| store.jobs().into_iter().find(|j| j.key == key).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                &job(7001),
                &job(7002),
                &job(7003),
                &job(7004),
            ])
            .unwrap();

        // Direction 1: retryable failure, retries later drained to zero.
        store
            .export(&[&Event::JobFailed {
                job_key: 7001,
                instance_key: INST,
                retries: 2,
                worker: None,
                error_message: Some("flaky".to_string()),
                retry_backoff_until: None,
            }])
            .unwrap();
        assert!(row(&store, 7001).has_failed_with_retries_left);
        store
            .export(&[&Event::JobRetriesUpdated {
                job_key: 7001,
                instance_key: INST,
                retries: 0,
                operation_reference: None,
            }])
            .unwrap();
        assert!(
            !row(&store, 7001).has_failed_with_retries_left,
            "a failure whose retries were drained to zero must stop matching hasRetriesLeft"
        );

        // Direction 2: zero-retry failure topped up (the incident-resolution flow).
        store
            .export(&[&Event::JobFailed {
                job_key: 7002,
                instance_key: INST,
                retries: 0,
                worker: None,
                error_message: Some("gave up".to_string()),
                retry_backoff_until: None,
            }])
            .unwrap();
        assert!(!row(&store, 7002).has_failed_with_retries_left);
        store
            .export(&[&Event::JobRetriesUpdated {
                job_key: 7002,
                instance_key: INST,
                retries: 3,
                operation_reference: None,
            }])
            .unwrap();
        assert!(
            row(&store, 7002).has_failed_with_retries_left,
            "a parked zero-retry failure topped up must start matching hasRetriesLeft"
        );

        // Terminal transitions clear the flag on a retryable failure.
        store
            .export(&[&Event::JobFailed {
                job_key: 7003,
                instance_key: INST,
                retries: 2,
                worker: None,
                error_message: Some("flaky".to_string()),
                retry_backoff_until: None,
            }])
            .unwrap();
        assert!(row(&store, 7003).has_failed_with_retries_left);
        store
            .export(&[&Event::JobCompleted {
                job_key: 7003,
                instance_key: INST,
                created_at: 1,
                job_type: "worker".to_string(),
                worker: None,
                completed_at: 2,
                deadline: None,
            }])
            .unwrap();
        assert!(
            !row(&store, 7003).has_failed_with_retries_left,
            "a completed job must not keep matching hasRetriesLeft"
        );

        store
            .export(&[&Event::JobFailed {
                job_key: 7004,
                instance_key: INST,
                retries: 2,
                worker: None,
                error_message: Some("flaky".to_string()),
                retry_backoff_until: None,
            }])
            .unwrap();
        assert!(row(&store, 7004).has_failed_with_retries_left);
        store
            .export(&[&Event::JobCanceled {
                job_key: 7004,
                instance_key: INST,
                canceled_at: 2,
                deadline: None,
            }])
            .unwrap();
        assert!(
            !row(&store, 7004).has_failed_with_retries_left,
            "a canceled job must not keep matching hasRetriesLeft"
        );
    }

    #[test]
    fn projects_the_declared_read_set_from_job_activated_onto_the_row() {
        // #986 — a `JobActivated` that carries a declared read-set (`fetchVariables`)
        // must surface it on the read-model job row (engine-native read provenance
        // for reification). A declaration-free activation leaves the read-set empty
        // ("undeclared / fetch-all"), and re-activating with an empty set does not
        // erase a previously declared set.
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[
                &deploy(),
                &created(),
                // Declared: worker asked for [a, c].
                &Event::JobCreated {
                    job_key: 7001,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobActivated {
                    job_key: 7001,
                    instance_key: INST,
                    worker: "w1".to_string(),
                    deadline: 60_000,
                    activated_at: Some(1),
                    fetch_variables: vec!["a".to_string(), "c".to_string()],
                    lease_token: None,
                    durable: false,
                },
                // Declaration-free: no fetchVariables ⇒ read-set stays empty.
                &Event::JobCreated {
                    job_key: 7002,
                    instance_key: INST,
                    element_instance_key: TASK_EI,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 1,
                    priority: 0,
                    retries: 1,
                    secret_provenance: Vec::new(),
                },
                &Event::JobActivated {
                    job_key: 7002,
                    instance_key: INST,
                    worker: "w2".to_string(),
                    deadline: 60_000,
                    activated_at: Some(1),
                    fetch_variables: Vec::new(),
                    lease_token: None,
                    durable: false,
                },
            ])
            .unwrap();

        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();

        assert_eq!(jobs[&7001].read_set, vec!["a".to_string(), "c".to_string()]);
        assert!(
            jobs[&7002].read_set.is_empty(),
            "declaration-free activation leaves an empty (undeclared) read-set"
        );

        // A later declaration-free re-activation (e.g. lock re-lease) must not
        // erase the previously declared provenance.
        store
            .export(&[&Event::JobActivated {
                job_key: 7001,
                instance_key: INST,
                worker: "w1".to_string(),
                deadline: 120_000,
                activated_at: Some(2),
                fetch_variables: Vec::new(),
                lease_token: None,
                durable: false,
            }])
            .unwrap();
        let jobs: HashMap<Key, super::JobRow> =
            store.jobs().into_iter().map(|j| (j.key, j)).collect();
        assert_eq!(
            jobs[&7001].read_set,
            vec!["a".to_string(), "c".to_string()],
            "a declaration-free re-activation preserves the last declared read-set"
        );
    }

    #[test]
    fn event_subprocess_message_waits_are_tracked_and_retained_per_interrupting_flag() {
        // #1555: a process-level event sub-process subscription rests on the
        // process scope (element instance 0) yet is a live wait; a
        // non-interrupting one stays open after each correlation while an
        // interrupting one settles.
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        let esp = |interrupting| MessageSubscriptionKind::EventSubProcess {
            esp_element_id: "esp".to_string(),
            interrupting,
        };
        let created_sub = |key, interrupting| Event::MessageSubscriptionCreated {
            start_message_key: None,
            subscription_key: key,
            instance_key: INST,
            element_instance_key: 0,
            element_id: "esp_start".to_string(),
            message_name: "Ping".to_string(),
            correlation_key: "K1".to_string(),
            kind: esp(interrupting),
        };
        let correlate = |key, message_key| Event::MessageCorrelated {
            subscription_key: key,
            message_key,
            instance_key: INST,
            element_instance_key: 0,
            element_id: "esp_start".to_string(),
            variables: BTreeMap::new(),
            boundary_element_id: None,
        };
        store
            .export(&[&created_sub(5001, false), &created_sub(5002, true)])
            .unwrap();
        assert_eq!(
            store.message_subscriptions().len(),
            2,
            "root ESP waits projected"
        );
        store
            .export(&[
                &correlate(5001, 21),
                &correlate(5001, 22),
                &correlate(5002, 23),
            ])
            .unwrap();
        let open: Vec<_> = store
            .message_subscriptions()
            .into_iter()
            .map(|s| s.subscription_key)
            .collect();
        assert_eq!(
            open,
            vec![5001],
            "non-interrupting stays open, interrupting settles"
        );
        assert_eq!(
            store.correlated_message_subscriptions().len(),
            3,
            "every correlation recorded in history"
        );
        // Review r4578375368: the engine-only host key `0` must not leak. A
        // root ESP wait rests on the process scope, whose element instance is
        // the process instance itself — so both the open wait and every history
        // row carry the process-instance key (filters by it then match).
        assert!(
            store
                .message_subscriptions()
                .iter()
                .all(|s| s.element_instance_key == INST)
        );
        assert!(
            store
                .correlated_message_subscriptions()
                .iter()
                .all(|c| c.element_instance_key == INST)
        );
    }

    #[test]
    fn root_event_subprocess_timer_and_signal_waits_use_the_process_instance_key() {
        // Review r4578375368 (the class): every wait projected from an event
        // resting on the process scope (element instance `0`) — timer, signal,
        // conditional — reports the process-instance key, not `0`.
        use nanobpmn_engine_core::{MessageSubscriptionKind, TimerKind};
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        let ni = MessageSubscriptionKind::EventSubProcess {
            esp_element_id: "esp".to_string(),
            interrupting: false,
        };
        store
            .export(&[
                &Event::TimerCreated {
                    repetitions: None,
                    timer_key: 6001,
                    instance_key: INST,
                    element_instance_key: 0,
                    element_id: "esp_start".to_string(),
                    due_at: 5_000,
                    kind: TimerKind::EventSubProcess {
                        esp_element_id: "esp".to_string(),
                        interrupting: false,
                    },
                },
                &Event::SignalSubscriptionCreated {
                    subscription_key: 6002,
                    instance_key: INST,
                    element_instance_key: 0,
                    element_id: "esp_start".to_string(),
                    signal_name: "go".to_string(),
                    kind: ni,
                },
            ])
            .unwrap();
        let waits = store.event_waits();
        assert_eq!(waits.len(), 2);
        assert!(
            waits.iter().all(|w| w.element_instance_key == INST),
            "root ESP waits carry the process-instance key"
        );
    }

    #[test]
    fn event_subprocess_waits_reseed_from_engine_state() {
        // The #732 reseed must project the same ESP rows the event projector
        // does: a root (element instance 0) message wait, and non-interrupting
        // signal / conditional / timer waits flagged as such.
        use nanobpmn_engine_core::{
            ConditionalSubscription, MessageSubscription, MessageSubscriptionKind as SubKind,
            MessageSubscriptionState as S, SignalSubscription, State, Timer, TimerKind, TimerState,
        };
        let ni = SubKind::EventSubProcess {
            esp_element_id: "esp".into(),
            interrupting: false,
        };
        let mut state = State::default();
        state.message_subscriptions.insert(
            1,
            MessageSubscription {
                start_message_key: None,
                key: 1,
                instance_key: INST,
                element_instance_key: 0,
                element_id: "esp_start".into(),
                message_name: "Ping".into(),
                correlation_key: "K1".into(),
                state: S::Open,
                kind: ni.clone(),
                correlated_message_keys: Default::default(),
                awaiting_ack: None,
                rescan_from: None,
                resume_pending: false,
                resume_generation: 0,
                deferred: false,
                last_answered_delivery: 0,
            },
        );
        state.signal_subscriptions.insert(
            2,
            SignalSubscription {
                key: 2,
                instance_key: INST,
                element_instance_key: 0,
                element_id: "esp_start".into(),
                signal_name: "go".into(),
                state: S::Open,
                kind: ni.clone(),
            },
        );
        state.conditional_subscriptions.insert(
            3,
            ConditionalSubscription {
                key: 3,
                instance_key: INST,
                element_instance_key: 0,
                element_id: "esp_start".into(),
                condition: "=x".into(),
                referenced_vars: vec!["x".into()],
                state: S::Open,
                kind: ni,
            },
        );
        state.timers.insert(
            4,
            Timer {
                repetitions: None,
                key: 4,
                instance_key: INST,
                element_instance_key: 0,
                element_id: "esp_start".into(),
                due_at: 5_000,
                state: TimerState::Created,
                kind: TimerKind::EventSubProcess {
                    esp_element_id: "esp".into(),
                    interrupting: false,
                },
            },
        );
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store.seed_from_engine_state(&state).unwrap();
        let subs = store.message_subscriptions();
        assert_eq!(subs.len(), 1, "root ESP message wait reseeded");
        assert_eq!(
            subs[0].element_instance_key, INST,
            "reseeded root ESP wait carries the process-instance key, not 0"
        );
        assert!(
            store
                .event_waits()
                .iter()
                .all(|w| w.element_instance_key == INST),
            "reseeded root ESP timer/signal/conditional waits carry the process-instance key"
        );
        assert_eq!(
            store.event_waits().len(),
            3,
            "ESP signal/conditional/timer waits reseeded"
        );
        // Reseeded as non-interrupting: firing the signal / condition keeps the
        // wait open (the ESP can fire again).
        store
            .export(&[
                &Event::SignalCorrelated {
                    subscription_key: 2,
                    signal_key: 90,
                    instance_key: INST,
                    element_instance_key: 0,
                    element_id: "esp_start".into(),
                },
                &Event::ConditionalTriggered {
                    subscription_key: 3,
                    instance_key: INST,
                    element_instance_key: 0,
                    element_id: "esp_start".into(),
                },
            ])
            .unwrap();
        assert_eq!(
            store.event_waits().len(),
            3,
            "non-interrupting ESP signal / conditional waits stay open"
        );
    }

    #[test]
    fn non_interrupting_boundary_stays_open_and_records_each_correlation() {
        use nanobpmn_engine_core::MessageSubscriptionKind;
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();

        // A non-interrupting message boundary subscription: correlating spawns a
        // parallel token but leaves the subscription open, so it can correlate
        // again for every matching message.
        store
            .export(&[&Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 4001,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "task".to_string(),
                message_name: "Ping".to_string(),
                correlation_key: "K1".to_string(),
                kind: MessageSubscriptionKind::NonInterruptingBoundary {
                    boundary_element_id: "boundary".to_string(),
                },
            }])
            .unwrap();
        assert_eq!(store.message_subscriptions().len(), 1);

        // First correlation: history recorded AND the open row is kept.
        store
            .export(&[&Event::MessageCorrelated {
                subscription_key: 4001,
                message_key: 11,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "task".to_string(),
                variables: BTreeMap::new(),
                boundary_element_id: None,
            }])
            .unwrap();
        assert_eq!(
            store.message_subscriptions().len(),
            1,
            "non-interrupting subscription stays open after correlating"
        );
        assert_eq!(store.correlated_message_subscriptions().len(), 1);

        // Second correlation (different message): another history row, still open.
        store
            .export(&[&Event::MessageCorrelated {
                subscription_key: 4001,
                message_key: 12,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "task".to_string(),
                variables: BTreeMap::new(),
                boundary_element_id: None,
            }])
            .unwrap();
        assert_eq!(store.message_subscriptions().len(), 1);
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 2, "each correlation is recorded in history");
        // partition_id is stored 1-based (Camunda/Zeebe convention).
        assert!(corr.iter().all(|c| c.partition_id == 1));
        assert!(corr.iter().all(|c| c.message_name == "Ping"));

        // Cancelling (activity completes / instance ends) finally drops the row.
        store
            .export(&[&Event::MessageSubscriptionCanceled {
                subscription_key: 4001,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "task".to_string(),
            }])
            .unwrap();
        assert!(store.message_subscriptions().is_empty());
        // History survives the cancel.
        assert_eq!(store.correlated_message_subscriptions().len(), 2);
    }

    #[test]
    fn message_start_correlation_is_recorded_with_business_id() {
        // #1300: a message that starts an instance via a message start event is
        // a correlated message subscription (Zeebe parity); it has no open
        // subscription row, so the start-correlation record itself carries
        // name / correlation key, and the instance's businessId is snapshotted.
        let store = ReadStore::open(None).unwrap();
        let created = Event::ProcessInstanceCreated {
            instance_key: 7001,
            process_id: "p".into(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: Some("biz-7".into()),
            process_definition_key: 900,
            version: 1,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        store
            .export(&[
                &created,
                &Event::MessageStartEventCorrelated {
                    message_key: 55,
                    subscription_key: 900,
                    process_definition_key: 900,
                    process_id: "p".into(),
                    instance_key: 7001,
                    element_id: "start".into(),
                    message_name: "order-placed".into(),
                    correlation_key: "c-1".into(),
                    lock_partition: None,
                },
            ])
            .unwrap();
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        let row = &corr[0];
        assert_eq!(
            (row.message_key, row.subscription_key, row.instance_key),
            (
                55,
                super::message_start_subscription_key(900, "order-placed"),
                7001
            )
        );
        assert_eq!(row.element_instance_key, 0, "start event not yet activated");
        assert_eq!(row.element_id, "start");
        assert_eq!(row.message_name, "order-placed");
        assert_eq!(row.correlation_key, "c-1");
        assert_eq!(row.business_id.as_deref(), Some("biz-7"));
        assert!(store.message_subscriptions().is_empty());
    }

    #[test]
    fn correlation_without_an_open_row_records_no_history() {
        // A correlation event whose open subscription row is absent (out-of-order
        // replay / partial seeding) must not fabricate a history row with an empty
        // message name / correlation key.
        let store = ReadStore::open(None).unwrap();
        store.export(&[&deploy(), &created()]).unwrap();
        store
            .export(&[&Event::MessageCorrelated {
                subscription_key: 5001,
                message_key: 13,
                instance_key: INST,
                element_instance_key: TASK_EI,
                element_id: "await".to_string(),
                variables: BTreeMap::new(),
                boundary_element_id: None,
            }])
            .unwrap();
        assert!(
            store.correlated_message_subscriptions().is_empty(),
            "no history row without a captured open subscription"
        );
    }
}

/// Read-surface parity checks for the shared projection, exercising the exact
/// readstore-shaped queries the in-browser (wasm) test engine will serve through
/// this same crate: `GetFormByKey` and `searchUserTasks` (with its open/closed
/// `state` filter). The projection and SQL are backend-agnostic — identical on
/// `native` and `wasm` — so proving them here (natively runnable, on the default
/// backend) proves the query surface the wasm backend answers byte-for-byte.
///
/// This is the acceptance coverage for the wasm read-model backend (epic
/// Magikcraft/nano-bpm#796): it mirrors the epic's spike, so a regression in the
/// shared read surface fails a plain `cargo test` regardless of backend.
#[cfg(test)]
mod read_surface_tests {
    use nanobpmn_engine_core::{Event, UserTaskState};

    use super::{Key, ReadStore};

    fn form_deployed(form_key: Key, form_id: &str, version: i32, schema: &str) -> Event {
        Event::FormDeployed {
            deployment_key: 1,
            form_key,
            version,
            form_id: form_id.to_string(),
            resource_name: format!("{form_id}.form"),
            schema: schema.to_string(),
            version_tag: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn user_task_created(user_task_key: Key, instance_key: Key, element_id: &str) -> Event {
        Event::UserTaskCreated {
            user_task_key,
            instance_key,
            element_instance_key: instance_key,
            element_id: element_id.to_string(),
            created_at: 0,
            assignee: None,
            candidate_groups: Vec::new(),
            candidate_users: Vec::new(),
            due_date: None,
            follow_up_date: None,
            priority: 0,
            form_key: None,
            external_form_reference: None,
        }
    }

    /// `GetFormByKey` resolves each deployed form version by its unique key, and a
    /// redeploy of the same `form_id` yields the *latest* schema at the latest
    /// version — the spike's "form_by_key returns the latest schema".
    #[test]
    fn form_by_key_serves_the_latest_deployed_schema() {
        let store = ReadStore::open(None).expect("in-memory read store opens");

        // Deploy v1 then a new version v2 of the same form id, each with a
        // distinct schema and its own unique form key.
        let v1 = form_deployed(10, "greeting", 1, r#"{"schemaVersion":1}"#);
        let v2 = form_deployed(11, "greeting", 2, r#"{"schemaVersion":2}"#);
        store.export(&[&v1]).expect("project form v1");
        store.export(&[&v2]).expect("project form v2");

        // The latest key resolves the latest schema/version.
        let latest = store.form_by_key(11).expect("latest form version resolves");
        assert_eq!(latest.form_id, "greeting");
        assert_eq!(latest.version, 2);
        assert_eq!(latest.schema, r#"{"schemaVersion":2}"#);

        // Every prior version remains servable by its own key (Zeebe parity).
        let older = store
            .form_by_key(10)
            .expect("older form version still resolves");
        assert_eq!(older.version, 1);
        assert_eq!(older.schema, r#"{"schemaVersion":1}"#);

        // An unknown key has no form.
        assert!(store.form_by_key(999).is_none());
    }

    /// The projection records a `state` per user task, distinguishing open
    /// (`Created`) from completed tasks off the exact projected data — the spike's
    /// second assertion. This validates the *state projection*: `user_tasks()` is
    /// unfiltered, so the open/completed split is asserted here in Rust, which is
    /// exactly the data `searchUserTasks({state:'CREATED'})` filters on downstream.
    #[test]
    fn user_tasks_projection_records_open_and_completed_state() {
        let store = ReadStore::open(None).expect("in-memory read store opens");

        // Two user tasks are created (both open); one is then completed.
        let open = user_task_created(100, 1, "review");
        let closing = user_task_created(101, 1, "approve");
        store.export(&[&open]).expect("project open task");
        store.export(&[&closing]).expect("project task to complete");
        let completed = Event::UserTaskCompleted {
            user_task_key: 101,
            instance_key: 1,
        };
        store.export(&[&completed]).expect("project completion");

        let tasks = store.user_tasks();
        assert_eq!(tasks.len(), 2, "both tasks remain projected");

        // Filtering to the open state (what searchUserTasks({state:'CREATED'})
        // does) yields exactly the un-completed task.
        let open_only: Vec<Key> = tasks
            .iter()
            .filter(|t| t.state == UserTaskState::Created)
            .map(|t| t.key)
            .collect();
        assert_eq!(open_only, vec![100]);

        // The completed task carries the terminal state, so it is excluded above
        // and included by a complementary filter.
        let completed_only: Vec<Key> = tasks
            .iter()
            .filter(|t| t.state == UserTaskState::Completed)
            .map(|t| t.key)
            .collect();
        assert_eq!(completed_only, vec![101]);
    }

    /// Issue #1095 (mirrors #977 for user tasks): the root of a user task is
    /// derived from the **single** existing resolver walking the task's
    /// `processInstanceKey` up the call-activity parent chain — a task parked on a
    /// call-activity child instance roots to the top-level parent, while a
    /// top-level task self-roots. Both the gateway REST projection and the
    /// engine-wasm `searchUserTasks` inherit their `rootProcessInstanceKey` from
    /// exactly this walk, so there is no duplicate root derivation to drift.
    #[test]
    fn user_task_root_key_resolves_through_the_call_activity_hierarchy() {
        let store = ReadStore::open(None).expect("in-memory read store opens");

        // top (10, no parent) <- child (20, spawned by call activity on 10).
        // A user task is parked on the child instance, and a second on the top.
        let top_instance = Event::ProcessInstanceCreated {
            instance_key: 10,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let child_instance = Event::ProcessInstanceCreated {
            instance_key: 20,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: Some(10),
            parent_element_instance_key: Some(111),
        };
        store
            .export(&[
                &top_instance,
                &child_instance,
                &user_task_created(200, 20, "child-review"),
                &user_task_created(100, 10, "top-review"),
            ])
            .unwrap();

        let tasks = store.user_tasks();
        let child_task = tasks
            .iter()
            .find(|t| t.key == 200)
            .expect("child user task projected");
        let top_task = tasks
            .iter()
            .find(|t| t.key == 100)
            .expect("top user task projected");

        // The child-instance task roots to the top-level parent, not its own
        // instance key — the correlation the escalation → epic proof needs.
        assert_eq!(
            store.root_process_instance_key(child_task.instance_key),
            10,
            "a task on a call-activity child roots to the top-level parent"
        );
        // No-regression guard: a top-level task self-roots.
        assert_eq!(
            store.root_process_instance_key(top_task.instance_key),
            top_task.instance_key,
            "a top-level task roots to its own process instance key"
        );
    }

    /// Defect-class guard: a `JobCreated` replay/repair must *refresh*
    /// `created_at_ms`, not leave it stuck at a stale value. The
    /// `/v2/jobs/statistics/*` aggregations count `created` jobs off
    /// `created_at_ms`, so a row whose `created_at_ms` was persisted as `0` by an
    /// older projection (predating the column) would be under-counted forever if
    /// the upsert's `ON CONFLICT` clause did not overwrite it. Re-projecting the
    /// same job with its real timestamp must repair the stale value. Since #1344
    /// a legacy (`created_at == 0`) projection no longer lands a literal `0`
    /// either — it seeds the batch-observation fallback so `creationTime` is
    /// non-null — but the refresh-on-conflict contract is what this guards.
    #[test]
    fn job_created_replay_repairs_stale_created_at_ms() {
        let store = ReadStore::open(None).unwrap();
        // Initial projection of a legacy (created_at == 0) event lands a
        // non-authoritative batch-time fallback (#1344), standing in for the
        // stale value an old DB predating the column would carry.
        store
            .export(&[&Event::JobCreated {
                job_key: 8001,
                instance_key: 7000,
                element_instance_key: 7001,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 0,
                priority: 0,
                retries: 3,
                secret_provenance: Vec::new(),
            }])
            .unwrap();
        assert_ne!(
            store
                .jobs()
                .into_iter()
                .find(|j| j.key == 8001)
                .unwrap()
                .created_at_ms,
            1_724_000_000_000,
            "precondition: stale row does not yet carry the authoritative timestamp"
        );

        // A repair/replay re-projects the same job carrying its real creation time.
        store
            .export(&[&Event::JobCreated {
                job_key: 8001,
                instance_key: 7000,
                element_instance_key: 7001,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 1_724_000_000_000,
                priority: 0,
                retries: 3,
                secret_provenance: Vec::new(),
            }])
            .unwrap();

        assert_eq!(
            store
                .jobs()
                .into_iter()
                .find(|j| j.key == 8001)
                .unwrap()
                .created_at_ms,
            1_724_000_000_000,
            "ON CONFLICT must refresh created_at_ms so statistics stop under-counting"
        );
    }

    /// Apply one event at an explicit `now_ms` (bypassing wall clock) so a
    /// re-delivery/replay in a *later* batch can be modelled deterministically.
    /// `pub(super)` so the sibling migration/seed test modules can drive the
    /// same deterministic-replay scenarios.
    ///
    /// The event is projected as a GENUINE new journal event: at the next
    /// durable position (#1347), advancing the store's cursor exactly like
    /// [`ReadStore::export`]. Model an overlapping-prefix replay with
    /// [`replay_at`], which re-projects at the event's ORIGINAL position.
    /// Returns the position the event was projected at.
    pub(super) fn apply_at(store: &ReadStore, event: &Event, now_ms: u64) -> u64 {
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        let base: i64 = tx
            .query_row(
                "SELECT v FROM meta WHERE k = 'exported_position'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let position = base as u64 + 1;
        super::project(&tx, event, position, now_ms).unwrap();
        tx.execute(
            "UPDATE meta SET v = v + 1 WHERE k = 'exported_position'",
            [],
        )
        .unwrap();
        tx.commit().unwrap();
        position
    }

    /// Re-projects `event` at its ORIGINAL durable `position` — an
    /// overlapping-prefix replay / re-delivery (#1347). Does not move the cursor.
    pub(super) fn replay_at(store: &ReadStore, event: &Event, position: u64, now_ms: u64) {
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        super::project(&tx, event, position, now_ms).unwrap();
        tx.commit().unwrap();
    }

    pub(super) fn job_row(store: &ReadStore, key: Key) -> super::JobRow {
        store
            .jobs()
            .into_iter()
            .find(|j| j.key == key)
            .expect("job present")
    }

    /// Defect-class guard (#1344, finding 1): a legacy (`created_at == 0`)
    /// `JobCreated` seeds its `creationTime`/`lastUpdateTime` from the
    /// *batch-observation* fallback. Re-delivering or replaying that SAME legacy
    /// event in a later batch must be an idempotent no-op — the `ON CONFLICT`
    /// upsert must NOT overwrite the already-seeded timestamps with a fresh
    /// `now_ms`, or `creationTime` (and a live row's `lastUpdateTime`) would
    /// jump on every re-delivery. The sibling `ExecutionListenerJobCreated`
    /// upsert shares the class and the same guard clause.
    #[test]
    fn legacy_job_created_redelivery_does_not_move_timestamps() {
        let store = ReadStore::open(None).unwrap();
        let legacy = Event::JobCreated {
            job_key: 8300,
            instance_key: 7300,
            element_instance_key: 7301,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 0,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        // First delivery stamps the batch-time fallback for both timestamps.
        apply_at(&store, &legacy, 1_000);
        let first = job_row(&store, 8300);
        assert_eq!(first.created_at_ms, 1_000);
        assert_eq!(first.last_update_ms, Some(1_000));

        // A later-batch re-delivery (different `now_ms`) of the SAME legacy
        // CREATED must not move either timestamp.
        apply_at(&store, &legacy, 9_999);
        let again = job_row(&store, 8300);
        assert_eq!(
            again.created_at_ms, 1_000,
            "legacy re-delivery must not move creationTime"
        );
        assert_eq!(
            again.last_update_ms,
            Some(1_000),
            "legacy re-delivery must not move lastUpdateTime"
        );
    }

    /// Defect-class guard (#1440 review): a MIXED-VERSION replay projects a
    /// legacy `JobCreated` (`created_at == 0`) at its batch observation time,
    /// then a MODERN terminal event whose command instant is EARLIER (export
    /// lag). Under the single backward-clock policy (#1494, `bounded_creation`)
    /// BOTH the projection and the snapshot reseed bound creation by the
    /// terminal instant, so `creationTime <= endTime` holds and they agree. A
    /// re-delivery of the terminal event must stay a no-op. Both terminal
    /// projectors share the class.
    #[test]
    fn mixed_version_replay_repairs_an_unknown_creation_at_the_terminal_transition() {
        for (terminal, want_state) in [
            (
                Event::JobCompleted {
                    job_key: 8350,
                    instance_key: 7350,
                    created_at: 0,
                    job_type: "worker".to_string(),
                    worker: None,
                    completed_at: 5_000,
                    deadline: None,
                },
                nanobpmn_engine_core::JobState::Completed,
            ),
            (
                Event::JobCanceled {
                    job_key: 8350,
                    instance_key: 7350,
                    canceled_at: 5_000,
                    deadline: None,
                },
                nanobpmn_engine_core::JobState::Canceled,
            ),
        ] {
            let store = ReadStore::open(None).unwrap();
            // Legacy CREATED projected at a LATER batch time (export lag).
            apply_at(
                &store,
                &Event::JobCreated {
                    job_key: 8350,
                    instance_key: 7350,
                    element_instance_key: 7351,
                    element_id: "t".to_string(),
                    job_type: "worker".to_string(),
                    created_at: 0,
                    priority: 0,
                    retries: 3,
                    secret_provenance: Vec::new(),
                },
                9_000,
            );
            let seeded = job_row(&store, 8350);
            assert_eq!(seeded.created_at_ms, 9_000, "legacy batch-time fallback");

            apply_at(&store, &terminal, 9_500);
            let row = job_row(&store, 8350);
            assert_eq!(row.state, want_state);
            assert_eq!(row.end_ms, Some(5_000));
            // Creation is bounded by the terminal instant (#1494), exactly
            // as the snapshot reseed seeds it.
            assert_eq!(
                row.created_at_ms, 5_000,
                "creation bounded by the terminal instant, matching the reseed"
            );
            assert_eq!(row.last_update_ms, Some(5_000));

            // A re-delivery of the terminal event is a no-op (the write is
            // guarded by `end_ms IS NULL`).
            apply_at(&store, &terminal, 9_900);
            let again = job_row(&store, 8350);
            assert_eq!(again.created_at_ms, 5_000);
            assert_eq!(again.end_ms, Some(5_000));
            assert_eq!(again.last_update_ms, Some(5_000));
        }
    }

    /// Defect-class guard (#1440 review, "previously missed"): a MODERN
    /// terminal record's `deadline` is authoritative — `None` INCLUDED. A soft
    /// activation whose lock was changed by a durable `JobTimeoutUpdated` and
    /// then expired WITHOUT an exported event completes with `deadline ==
    /// None`; keeping the row's stale projected deadline would diverge from a
    /// snapshot reseed (which seeds `None` from `Job::terminal_end`). Only a
    /// PRE-FIELD record (`completed_at`/`canceled_at == 0`) keeps the row's
    /// value. Both terminal projectors share the class.
    #[test]
    fn a_modern_terminal_absence_clears_the_stale_projected_deadline() {
        for (terminal, legacy_terminal) in [
            (
                Event::JobCompleted {
                    job_key: 8360,
                    instance_key: 7360,
                    created_at: 1_000,
                    job_type: "worker".to_string(),
                    worker: None,
                    completed_at: 5_000,
                    deadline: None,
                },
                Event::JobCompleted {
                    job_key: 8361,
                    instance_key: 7361,
                    created_at: 1_000,
                    job_type: "worker".to_string(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
            ),
            (
                Event::JobCanceled {
                    job_key: 8360,
                    instance_key: 7360,
                    canceled_at: 5_000,
                    deadline: None,
                },
                Event::JobCanceled {
                    job_key: 8361,
                    instance_key: 7361,
                    canceled_at: 0,
                    deadline: None,
                },
            ),
        ] {
            let store = ReadStore::open(None).unwrap();
            for key in [8360_i64, 8361] {
                apply_at(
                    &store,
                    &Event::JobCreated {
                        job_key: key as u64,
                        instance_key: (key - 1000) as u64,
                        element_instance_key: (key - 999) as u64,
                        element_id: "t".to_string(),
                        job_type: "worker".to_string(),
                        created_at: 1_000,
                        priority: 0,
                        retries: 3,
                        secret_provenance: Vec::new(),
                    },
                    1_000,
                );
                // The stale projected deadline: a durable timeout update
                // projected while the soft lock was still held.
                apply_at(
                    &store,
                    &Event::JobTimeoutUpdated {
                        job_key: key as u64,
                        instance_key: (key - 1000) as u64,
                        deadline: 60_000,
                        operation_reference: None,
                    },
                    2_000,
                );
                assert_eq!(
                    job_row(&store, key as u64).deadline_ms,
                    Some(60_000),
                    "precondition: the projection holds the stale deadline"
                );
            }

            // Modern record: `None` is authoritative — the stale deadline goes.
            apply_at(&store, &terminal, 5_000);
            let modern = job_row(&store, 8360);
            assert_eq!(modern.end_ms, Some(5_000));
            assert_eq!(
                modern.deadline_ms, None,
                "a modern terminal record with no deadline clears the stale projection \
                 (the reseed seeds None from Job::terminal_end)"
            );

            // Pre-field record: no terminal metadata — the row's value is kept.
            apply_at(&store, &legacy_terminal, 5_000);
            let legacy = job_row(&store, 8361);
            assert_eq!(
                legacy.deadline_ms,
                Some(60_000),
                "a pre-field record keeps the projected deadline"
            );
        }
    }

    /// Defect-class guard (#1344, finding 2): replaying a whole committed prefix
    /// `[JobCreated, JobFailed]` (or `[JobCreated, JobErrorThrown]`) must not
    /// resurrect a terminal, end-time-less job back to `Created` nor un-freeze
    /// its `lastUpdateTime`. The replayed `JobCreated` hits the `ON CONFLICT`
    /// path, which must preserve the advanced/terminal state and its frozen
    /// timestamp so the trailing terminal event stays an idempotent no-op.
    #[test]
    fn whole_prefix_replay_keeps_terminal_job_frozen() {
        for terminal in [
            Event::JobFailed {
                job_key: 8400,
                instance_key: 7400,
                retries: 0,
                worker: None,
                error_message: Some("boom".to_string()),
                retry_backoff_until: None,
            },
            Event::JobErrorThrown {
                job_key: 8400,
                instance_key: 7400,
                error_code: "ERR".to_string(),
                worker: None,
                error_message: Some("boom".to_string()),
            },
        ] {
            let store = ReadStore::open(None).unwrap();
            let created = Event::JobCreated {
                job_key: 8400,
                instance_key: 7400,
                element_instance_key: 7401,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 123,
                priority: 0,
                retries: 0,
                secret_provenance: Vec::new(),
            };
            apply_at(&store, &created, 1_000);
            apply_at(&store, &terminal, 2_000);
            let frozen = job_row(&store, 8400);
            assert_eq!(frozen.end_ms, None, "terminal park carries no endTime");
            assert_eq!(
                frozen.last_update_ms,
                Some(2_000),
                "the terminal event stamps lastUpdateTime"
            );
            let terminal_state = frozen.state;

            // Replay the WHOLE prefix in a later batch: the replayed CREATED must
            // not regress the terminal state nor un-freeze lastUpdateTime, so the
            // trailing terminal event stays a no-op.
            apply_at(&store, &created, 5_000);
            let after_created = job_row(&store, 8400);
            assert_eq!(
                after_created.state, terminal_state,
                "replayed CREATED must not regress a terminal job to Created"
            );
            assert_eq!(
                after_created.last_update_ms,
                Some(2_000),
                "replayed CREATED must not move a terminal job's lastUpdateTime"
            );

            apply_at(&store, &terminal, 6_000);
            let after_terminal = job_row(&store, 8400);
            assert_eq!(
                after_terminal.last_update_ms,
                Some(2_000),
                "whole-prefix replay must leave lastUpdateTime frozen"
            );
        }
    }

    /// Defect-class guard (#1344 review, overlapping-prefix replay): `Created`
    /// does NOT mean "this row never advanced" — lock expiry, a retryable
    /// failure and incident resolution all RETURN a job to `Created`. Replaying
    /// the whole prefix `[JobCreated, JobActivated, JobLockExpired]` over such a
    /// row must not let the replayed `JobCreated` overwrite
    /// state/retries/worker/deadline nor re-stamp `creationTime`/`lastUpdateTime`.
    /// The discriminator is the engine-carried event identity (`created_at` /
    /// `activated_at`) against the stored `last_event_identity_ms` floor — a
    /// replayed prefix re-stamps the SAME identity, never a larger one. (The
    /// replayed `JobLockExpired` timing write is not identity-gated — a TIMED_OUT
    /// carries no engine timestamp, so a replay is indistinguishable from a
    /// genuine legacy expiry; the finding's overwrite vector is the CREATED.)
    #[test]
    fn whole_prefix_replay_ending_in_a_live_created_job_is_a_no_op() {
        let store = ReadStore::open(None).unwrap();
        let created = Event::JobCreated {
            job_key: 8600,
            instance_key: 7600,
            element_instance_key: 7601,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 100,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let activated = Event::JobActivated {
            job_key: 8600,
            instance_key: 7600,
            durable: false,
            worker: "w1".to_string(),
            deadline: 60_000,
            activated_at: Some(200),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        let lock_expired = Event::JobLockExpired {
            job_key: 8600,
            instance_key: 7600,
        };

        // Genuine history: create (t=100) -> activate (t=200) -> lock expiry
        // (batch 2_000) returns the job to Created.
        let p_created = apply_at(&store, &created, 1_000);
        let p_activated = apply_at(&store, &activated, 1_500);
        let p_lock_expired = apply_at(&store, &lock_expired, 2_000);
        let live = job_row(&store, 8600);
        assert_eq!(
            live.state,
            nanobpmn_engine_core::JobState::Created,
            "lock expiry returns to Created"
        );
        assert_eq!(live.worker, None);
        assert_eq!(live.deadline_ms, None);
        assert_eq!(live.last_update_ms, Some(2_000));
        assert_eq!(live.created_at_ms, 100);
        assert_eq!(
            live.last_event_identity_ms, 200,
            "the activation raised the replay-identity floor"
        );

        // Replay the WHOLE prefix in a later batch (batch 6_000). The replayed
        // CREATED is a no-op (its identity 100 is below the floor 200 the
        // activation raised): it must NOT overwrite state/retries/worker/deadline
        // nor re-stamp creationTime/lastUpdateTime. The replayed ACTIVATED and
        // LOCK_EXPIRED re-apply their (identical) payload; LOCK_EXPIRED's timing
        // write is not identity-gated (a TIMED_OUT carries no engine timestamp, so
        // a replay is indistinguishable from a genuine legacy expiry), but the
        // replayed CREATED — the event the finding cites — is held.
        replay_at(&store, &created, p_created, 6_000);
        let after_created = job_row(&store, 8600);
        assert_eq!(after_created.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(
            after_created.retries, 3,
            "replayed CREATED must not touch retries"
        );
        assert_eq!(after_created.worker, None);
        assert_eq!(after_created.deadline_ms, None);
        assert_eq!(
            after_created.created_at_ms, 100,
            "replayed CREATED must not move creationTime"
        );
        assert_eq!(
            after_created.last_update_ms,
            Some(2_000),
            "replayed CREATED must not re-stamp lastUpdateTime"
        );
        assert_eq!(after_created.last_event_identity_ms, 200);
        // The rest of the prefix replays without regressing the row.
        replay_at(&store, &activated, p_activated, 6_000);
        replay_at(&store, &lock_expired, p_lock_expired, 6_000);
        let replayed = job_row(&store, 8600);
        assert_eq!(replayed.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(replayed.retries, 3);
        assert_eq!(replayed.created_at_ms, 100);
        assert_eq!(replayed.last_event_identity_ms, 200);
    }

    /// The sibling return-to-`Created` path (#1344): a retryable `JobFailed`
    /// (retries > 0) parks the job back in the activatable pool. A whole-prefix
    /// replay `[JobCreated, JobActivated, JobFailed]` must not re-stamp
    /// `lastUpdateTime` off the genuine failure instant.
    #[test]
    fn whole_prefix_replay_through_a_retryable_failure_is_a_no_op() {
        let store = ReadStore::open(None).unwrap();
        let created = Event::JobCreated {
            job_key: 8601,
            instance_key: 7601,
            element_instance_key: 7602,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 100,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let activated = Event::JobActivated {
            job_key: 8601,
            instance_key: 7601,
            durable: false,
            worker: "w1".to_string(),
            deadline: 60_000,
            activated_at: Some(200),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        let failed = Event::JobFailed {
            job_key: 8601,
            instance_key: 7601,
            retries: 2,
            worker: Some("w1".to_string()),
            error_message: Some("boom".to_string()),
            retry_backoff_until: None,
        };

        let p_created = apply_at(&store, &created, 1_000);
        let p_activated = apply_at(&store, &activated, 1_500);
        let p_failed = apply_at(&store, &failed, 3_000);
        let live = job_row(&store, 8601);
        assert_eq!(
            live.state,
            nanobpmn_engine_core::JobState::Created,
            "a retryable failure returns to Created"
        );
        assert_eq!(live.retries, 2);
        assert_eq!(live.last_update_ms, Some(3_000));

        replay_at(&store, &created, p_created, 7_000);
        let after_created = job_row(&store, 8601);
        assert_eq!(after_created.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(
            after_created.retries, 2,
            "replayed CREATED must not reset retries"
        );
        assert_eq!(
            after_created.last_update_ms,
            Some(3_000),
            "replayed CREATED must not re-stamp lastUpdateTime"
        );
        replay_at(&store, &activated, p_activated, 7_000);
        replay_at(&store, &failed, p_failed, 7_000);
        let replayed = job_row(&store, 8601);
        assert_eq!(replayed.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(replayed.retries, 2);
        assert_eq!(replayed.last_event_identity_ms, 200);
        assert_eq!(
            replayed.last_update_ms,
            Some(3_000),
            "replayed FAILED must not re-stamp lastUpdateTime off the genuine failure instant"
        );
    }

    /// The identity floor only suppresses a replayed CREATED at/below what was
    /// already seen — a CREATED carrying a LATER `created_at` (a repair, or a
    /// genuinely newer record) still refreshes the row. This pins that the floor
    /// is a *replay* guard, not a freeze of a live `Created` job: a newer
    /// creation event re-applies state/retries and re-stamps the timestamps.
    #[test]
    fn newer_created_still_refreshes_a_returned_to_created_job() {
        let store = ReadStore::open(None).unwrap();
        let created = |at: u64| Event::JobCreated {
            job_key: 8602,
            instance_key: 7602,
            element_instance_key: 7603,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: at,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let activated = Event::JobActivated {
            job_key: 8602,
            instance_key: 7602,
            durable: false,
            worker: "w1".to_string(),
            deadline: 60_000,
            activated_at: Some(200),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        let lock_expired = Event::JobLockExpired {
            job_key: 8602,
            instance_key: 7602,
        };

        let p_created = apply_at(&store, &created(100), 1_000);
        apply_at(&store, &activated, 1_500);
        apply_at(&store, &lock_expired, 2_000);
        assert_eq!(job_row(&store, 8602).last_event_identity_ms, 200);

        // A replayed CREATED (identity 100, below the floor) is a no-op…
        replay_at(&store, &created(100), p_created, 6_000);
        assert_eq!(job_row(&store, 8602).created_at_ms, 100);
        assert_eq!(job_row(&store, 8602).last_update_ms, Some(2_000));

        // …but a CREATED carrying a NEWER `created_at` (250 > the 200 floor)
        // refreshes the row and raises the floor.
        apply_at(&store, &created(250), 7_000);
        let row = job_row(&store, 8602);
        assert_eq!(
            row.created_at_ms, 250,
            "a newer created_at repairs creationTime"
        );
        assert_eq!(row.last_update_ms, Some(250));
        assert_eq!(
            row.last_event_identity_ms, 250,
            "the floor follows the newer event"
        );
    }

    /// Defect-class guard (#1346 review, "older JobCreated replay regresses
    /// repaired creationTime"): after a newer-created repair raises both the
    /// stored `created_at_ms` and the `last_event_identity_ms` floor to 250,
    /// replaying the ORIGINAL `JobCreated` (identity 100, below the floor) must
    /// be a no-op for `created_at_ms` — not regress it back to 100. The
    /// `created_at_ms` arm previously gated only on `? <> 0` (nonzero), so any
    /// real-timestamped replay overwrote a newer repaired value. The fix gates
    /// the write on the same strict-newer comparison (`> floor`) that
    /// `last_update_ms` already uses: a replay's identity is always `<=` the
    /// floor, only a genuinely newer `created_at` (a repair) re-applies.
    #[test]
    fn older_created_replay_does_not_regress_repaired_creation_time() {
        let store = ReadStore::open(None).unwrap();
        let created = |at: u64| Event::JobCreated {
            job_key: 8620,
            instance_key: 7620,
            element_instance_key: 7621,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: at,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let activated = Event::JobActivated {
            job_key: 8620,
            instance_key: 7620,
            durable: false,
            worker: "w1".to_string(),
            deadline: 60_000,
            activated_at: Some(200),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        let lock_expired = Event::JobLockExpired {
            job_key: 8620,
            instance_key: 7620,
        };

        // Genuine history: create (t=100) -> activate (t=200) -> lock expiry
        // returns the job to Created. Then a newer-created repair (250) refreshes
        // the row and raises the floor to 250.
        let p_created = apply_at(&store, &created(100), 1_000);
        apply_at(&store, &activated, 1_500);
        apply_at(&store, &lock_expired, 2_000);
        apply_at(&store, &created(250), 7_000);
        let repaired = job_row(&store, 8620);
        assert_eq!(repaired.created_at_ms, 250);
        assert_eq!(repaired.last_event_identity_ms, 250);

        // Overlapping-prefix replay of the ORIGINAL created(100) (identity 100,
        // below the 250 floor) must NOT regress creationTime back to 100.
        replay_at(&store, &created(100), p_created, 9_000);
        let after = job_row(&store, 8620);
        assert_eq!(
            after.created_at_ms, 250,
            "an older-identity replayed CREATED must not regress a repaired creationTime"
        );
        assert_eq!(
            after.last_update_ms,
            Some(250),
            "the repaired lastUpdateTime must likewise hold"
        );
        assert_eq!(after.last_event_identity_ms, 250);
    }

    /// Defect-class guard (#1346 review, "replay of lock expiry moves
    /// `lastUpdateTime`"): a whole-prefix replay `[JobCreated, JobActivated,
    /// JobLockExpired]` over a job that genuinely returned to `Created` must be a
    /// no-op for `lastUpdateTime`. A TIMED_OUT carries no engine timestamp, so
    /// the projection would otherwise stamp the replay batch's fresh `now_ms`.
    /// The fix gates the `JobActivated` state transition: a replayed activation
    /// (its identity at/below the floor, on a row the genuine expiry made
    /// non-fresh) no longer re-activates the row, so the trailing replayed
    /// `JobLockExpired`'s `state = Activated` guard keeps it a no-op.
    #[test]
    fn whole_prefix_replay_lock_expiry_does_not_move_last_update() {
        let store = ReadStore::open(None).unwrap();
        let created = Event::JobCreated {
            job_key: 8605,
            instance_key: 7605,
            element_instance_key: 7606,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 100,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let activated = Event::JobActivated {
            job_key: 8605,
            instance_key: 7605,
            durable: false,
            worker: "w1".to_string(),
            deadline: 60_000,
            activated_at: Some(200),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        let lock_expired = Event::JobLockExpired {
            job_key: 8605,
            instance_key: 7605,
        };

        // Genuine history: create (t=100) -> activate (t=200) -> lock expiry
        // (batch 2_000) returns the job to Created, stamping lastUpdateTime=2000.
        let p_created = apply_at(&store, &created, 1_000);
        let p_activated = apply_at(&store, &activated, 1_500);
        let p_lock_expired = apply_at(&store, &lock_expired, 2_000);
        let live = job_row(&store, 8605);
        assert_eq!(live.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(live.last_update_ms, Some(2_000));

        // Replay the WHOLE prefix in a later batch (batch 9_000). The replayed
        // ACTIVATED must NOT re-activate the row, so the replayed LOCK_EXPIRED
        // stays a no-op and does NOT re-stamp lastUpdateTime.
        replay_at(&store, &created, p_created, 9_000);
        replay_at(&store, &activated, p_activated, 9_000);
        replay_at(&store, &lock_expired, p_lock_expired, 9_000);
        let replayed = job_row(&store, 8605);
        assert_eq!(replayed.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(
            replayed.last_update_ms,
            Some(2_000),
            "a replayed lock-expiry must not move lastUpdateTime to the replay batch time"
        );
    }

    /// The `JobActivated` gate must not over-suppress a GENUINE re-activation:
    /// after a lock expiry returns the job to `Created`, a worker genuinely
    /// re-activates it at a strictly-later instant (a positive lock timeout makes
    /// the re-activation's `activated_at` exceed the floor), and that activation
    /// must land.
    #[test]
    fn genuine_reactivation_after_lock_expiry_still_applies() {
        let store = ReadStore::open(None).unwrap();
        let created = Event::JobCreated {
            job_key: 8610,
            instance_key: 7610,
            element_instance_key: 7611,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 100,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        let activated = |at: u64, worker: &str| Event::JobActivated {
            job_key: 8610,
            instance_key: 7610,
            durable: false,
            worker: worker.to_string(),
            deadline: 60_000,
            activated_at: Some(at),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        let lock_expired = Event::JobLockExpired {
            job_key: 8610,
            instance_key: 7610,
        };

        apply_at(&store, &created, 1_000);
        apply_at(&store, &activated(200, "w1"), 1_500);
        apply_at(&store, &lock_expired, 2_000);
        assert_eq!(
            job_row(&store, 8610).state,
            nanobpmn_engine_core::JobState::Created
        );
        // Genuine re-activation at a strictly-later instant (300 > the 200 floor).
        apply_at(&store, &activated(300, "w2"), 2_500);
        let row = job_row(&store, 8610);
        assert_eq!(
            row.state,
            nanobpmn_engine_core::JobState::Activated,
            "a genuine re-activation must apply"
        );
        assert_eq!(row.worker.as_deref(), Some("w2"));
    }

    /// Defect-class guard (#1344, equal-identity replay): the engine stamps both
    /// `created_at` and `activated_at` from the SAME per-command `self.now`, so a
    /// job created and activated within one wall-clock millisecond has
    /// `activated_at == created_at`. The activation then raises the
    /// `last_event_identity_ms` floor only to that SAME value (`MAX` of equals),
    /// leaving the floor EQUAL to the replayed CREATED's identity — not strictly
    /// above it. If the job subsequently returns to `Created` (lock expiry), an
    /// overlapping-prefix replay of that CREATED must STILL be a no-op: a
    /// non-strict (`>=`) identity gate would admit it (equal passes) and re-stamp
    /// `lastUpdateTime` back to `creationTime`, undoing the genuine lock-expiry
    /// update. The gate is therefore strict (`>`): a replay's identity is always
    /// `<=` the floor, and only a genuinely newer `created_at` (a repair — at
    /// most one per job) may re-apply.
    #[test]
    fn same_tick_created_activated_replayed_created_is_a_no_op() {
        let store = ReadStore::open(None).unwrap();
        let created = Event::JobCreated {
            job_key: 8603,
            instance_key: 7603,
            element_instance_key: 7604,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 100,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        };
        // Same-tick activation: `activated_at == created_at` (both from the
        // engine's per-command `self.now`).
        let activated = Event::JobActivated {
            job_key: 8603,
            instance_key: 7603,
            durable: false,
            worker: "w1".to_string(),
            deadline: 60_000,
            activated_at: Some(100),
            fetch_variables: Vec::new(),
            lease_token: None,
        };
        let lock_expired = Event::JobLockExpired {
            job_key: 8603,
            instance_key: 7603,
        };

        // Genuine history: create (t=100) -> same-tick activate (t=100) -> lock
        // expiry (batch 2_000) returns the job to Created.
        apply_at(&store, &created, 1_000);
        apply_at(&store, &activated, 1_100);
        apply_at(&store, &lock_expired, 2_000);
        let live = job_row(&store, 8603);
        assert_eq!(live.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(live.last_update_ms, Some(2_000));
        assert_eq!(
            live.last_event_identity_ms, 100,
            "same-tick activation leaves the floor EQUAL to created_at"
        );

        // Overlapping-prefix replay of the CREATED (identity 100, EQUAL to the
        // 100 floor) in a later batch. With a non-strict gate this passes
        // `100 >= 100` and re-stamps `lastUpdateTime` 2_000 -> 100; with the
        // strict gate it is held and the row is untouched.
        apply_at(&store, &created, 6_000);
        let after = job_row(&store, 8603);
        assert_eq!(after.state, nanobpmn_engine_core::JobState::Created);
        assert_eq!(after.retries, 3, "replayed CREATED must not touch retries");
        assert_eq!(after.worker, None);
        assert_eq!(after.deadline_ms, None);
        assert_eq!(after.created_at_ms, 100);
        assert_eq!(
            after.last_update_ms,
            Some(2_000),
            "an equal-identity replayed CREATED must not re-stamp lastUpdateTime"
        );
        assert_eq!(after.last_event_identity_ms, 100);
    }

    /// #1344 review regression — a GENUINE `RETRIES_UPDATED` on a parked
    /// `Failed`/`Errored` job is a real, newer event (the engine's
    /// `update_job_properties` permits it and incident resolution requires
    /// topping up retries before resolving), NOT a re-delivery. Camunda parity
    /// (`lastUpdateTime` = the record timestamp of every projected job event)
    /// requires it to stamp `lastUpdateTime`; the terminal freeze must not pin it
    /// to the earlier failure/error instant. Uses explicit batch times via
    /// `apply_at` so the move is deterministic.
    #[test]
    fn retries_update_on_a_parked_terminal_job_stamps_last_update() {
        let store = ReadStore::open(None).unwrap();
        let created = Event::JobCreated {
            job_key: 8500,
            instance_key: 7500,
            element_instance_key: 7501,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: 123,
            priority: 0,
            retries: 1,
            secret_provenance: Vec::new(),
        };
        let fail = Event::JobFailed {
            job_key: 8500,
            instance_key: 7500,
            retries: 0,
            worker: None,
            error_message: Some("boom".into()),
            retry_backoff_until: None,
        };

        apply_at(&store, &created, 1_000);
        apply_at(&store, &fail, 2_000);
        let parked = job_row(&store, 8500);
        assert_eq!(parked.state, nanobpmn_engine_core::JobState::Failed);
        assert_eq!(parked.end_ms, None, "a failed job has no endTime");
        assert_eq!(parked.last_update_ms, Some(2_000));

        // The incident-recovery top-up: a genuine retries update on the parked
        // job. It must refresh `retries` AND stamp `lastUpdateTime` to the new
        // batch time — not leave it frozen at the failure instant.
        let top_up = Event::JobRetriesUpdated {
            job_key: 8500,
            instance_key: 7500,
            retries: 3,
            operation_reference: None,
        };
        apply_at(&store, &top_up, 3_500);
        let updated = job_row(&store, 8500);
        assert_eq!(updated.retries, 3, "the retries top-up lands");
        assert_eq!(
            updated.last_update_ms,
            Some(3_500),
            "a genuine retries update on a parked terminal job stamps lastUpdateTime (Camunda parity)"
        );
    }

    /// Defect-class guard: `created_at_ms` is persisted as a signed `INTEGER`,
    /// so a negative value in the DB (corruption, manual edits, a bad migration)
    /// must not survive the read-back as a wrapped, enormous `u64` — it would
    /// badly skew `/v2/jobs/statistics/*` created counts and window filters. The
    /// mappers clamp with `.max(0)`; this pins that for the job/user-task/incident
    /// mappers together, since they share the one canonical convention.
    #[test]
    fn negative_created_at_ms_clamps_to_zero_on_read() {
        let store = ReadStore::open(None).unwrap();
        store
            .export(&[&Event::JobCreated {
                job_key: 8100,
                instance_key: 7100,
                element_instance_key: 7101,
                element_id: "t".to_string(),
                job_type: "worker".to_string(),
                created_at: 1_724_000_000_000,
                priority: 0,
                retries: 3,
                secret_provenance: Vec::new(),
            }])
            .unwrap();

        // Simulate a corrupt / hand-edited row carrying a negative timestamp.
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE jobs SET created_at_ms = ?1 WHERE key = ?2",
                rusqlite::params![-5_i64, 8100_i64],
            )
            .unwrap();
        }

        let job = store
            .jobs()
            .into_iter()
            .find(|j| j.key == 8100)
            .expect("job present");
        assert_eq!(
            job.created_at_ms, 0,
            "a negative persisted created_at_ms must clamp to 0, not wrap to a huge u64"
        );
    }
}

#[cfg(test)]
mod agent_projection_tests {
    use nanobpmn_engine_core::{
        AgentDefinition, AgentHistoryCommitStatus, AgentHistoryMetrics, AgentHistoryRecord,
        AgentHistoryRole, AgentInstance, AgentInstanceLimits, AgentInstanceMetrics,
        AgentInstanceStatus, AgentType, Event, Key,
    };

    use super::{AgentHistoryRow, ReadStore};

    /// One agent's history pre-selection: `(agent_instance_key, commit statuses)`.
    struct HistoryQuery(Key, Vec<AgentHistoryCommitStatus>);

    fn query_history(store: &ReadStore, q: &HistoryQuery) -> Vec<AgentHistoryRow> {
        store.agent_history_of(q.0, &q.1)
    }

    fn try_history(store: &ReadStore, q: &HistoryQuery) -> rusqlite::Result<Vec<AgentHistoryRow>> {
        store.try_agent_history_of(q.0, &q.1)
    }

    fn instance(
        key: Key,
        element_id: &str,
        status: AgentInstanceStatus,
        created_at: u64,
    ) -> AgentInstance {
        AgentInstance {
            agent_instance_key: key,
            agent_definition_key: 7,
            element_instance_key: key + 1000,
            element_instance_keys: vec![key + 1000],
            element_id: element_id.to_string(),
            process_instance_key: 42,
            root_process_instance_key: 42,
            bpmn_process_id: "proc".to_string(),
            process_definition_key: 99,
            process_definition_version: 1,
            process_definition_version_tag: None,
            tenant_id: "<default>".to_string(),
            agent_type: AgentType::AiAgentTask,
            status,
            definition: AgentDefinition {
                model: Some("gpt".to_string()),
                provider: Some("openai".to_string()),
                system_prompt: Some(vec![nanobpmn_engine_core::AgentHistoryContent {
                    content_type: nanobpmn_engine_core::AgentHistoryContentType::Text,
                    text: Some("be helpful".to_string()),
                    document_reference: None,
                    object: None,
                }]),
            },
            limits: AgentInstanceLimits::default(),
            metrics: AgentInstanceMetrics::default(),
            tools: Vec::new(),
            job_key: 0,
            job_lease: String::new(),
            created_at,
            last_updated_at: created_at,
            completed_at: if matches!(status, AgentInstanceStatus::Completed) {
                created_at + 500
            } else {
                0
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        key: Key,
        instance_key: Key,
        loop_iteration: i32,
        produced_at: u64,
        role: AgentHistoryRole,
    ) -> AgentHistoryRecord {
        AgentHistoryRecord {
            changed_attributes: Vec::new(),
            agent_history_key: key,
            agent_instance_key: instance_key,
            element_instance_key: instance_key + 1000,
            process_instance_key: 42,
            root_process_instance_key: 42,
            bpmn_process_id: "proc".to_string(),
            process_definition_key: 99,
            tenant_id: "<default>".to_string(),
            job_key: 0,
            job_lease: String::new(),
            loop_iteration,
            role,
            produced_at,
            content: Vec::new(),
            system_prompt: None,
            tool_calls: Vec::new(),
            metrics: None,
            history_item_id: None,
            tools: Vec::new(),
            model: None,
            provider: None,
            limits: None,
            is_duplicate: false,
            commit_status: AgentHistoryCommitStatus::Pending,
        }
    }

    fn store_with(events: &[Event]) -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        let refs: Vec<&Event> = events.iter().collect();
        store.export(&refs).unwrap();
        store
    }

    /// Issue #1298: `searchResources` sorts on `deploymentKey`, so the resource
    /// projection must retain the creating deployment's key (resources of one
    /// deployment share it), not substitute the per-resource key.
    #[test]
    fn generic_resource_projection_retains_deployment_key() {
        let deployed = |deployment_key, resource_key, id: &str| Event::GenericResourceDeployed {
            deployment_key,
            resource_key,
            version: 1,
            resource_id: id.to_string(),
            resource_name: id.to_string(),
            content: String::new(),
            version_tag: None,
        };
        let store = store_with(&[
            deployed(10, 11, "a.txt"),
            deployed(10, 12, "b.txt"),
            deployed(20, 21, "c.txt"),
        ]);
        let got: Vec<(Key, Option<Key>)> = store
            .resources_meta()
            .into_iter()
            .map(|r| (r.resource_key, r.deployment_key))
            .collect();
        assert_eq!(got, vec![(11, Some(10)), (12, Some(10)), (21, Some(20))]);
    }

    #[test]
    fn legacy_prompt_rows_preserve_json_looking_text() {
        let agent = instance(1, "agent", AgentInstanceStatus::Thinking, 10);
        let store = store_with(&[Event::AgentInstanceCreated {
            instance_key: 42,
            agent_instance: agent,
        }]);
        for prompt in [
            "ordinary prompt",
            r#"[{"content_type":"Text","text":"not a block"}]"#,
            "[]",
        ] {
            store
                .conn
                .lock()
                .unwrap()
                .execute(
                    "UPDATE agent_instances SET system_prompt = ?1, system_prompt_json = NULL",
                    rusqlite::params![prompt],
                )
                .unwrap();
            let row = store.agent_instance(1).unwrap();
            let encoded = serde_json::to_value(row.system_prompt).unwrap();
            assert!(
                encoded.is_array(),
                "legacy text must decode as a typed content array"
            );
            assert_eq!(encoded[0]["text"], prompt);
        }
    }

    #[test]
    fn canonical_prompt_rows_are_arrays_and_corruption_is_not_legacy_text() {
        let agent = instance(1, "agent", AgentInstanceStatus::Thinking, 10);
        let history = record(2, 1, 1, 20, AgentHistoryRole::Configuration);
        let store = store_with(&[
            Event::AgentInstanceCreated {
                instance_key: 42,
                agent_instance: agent,
            },
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: history,
            },
        ]);
        let blocks = serde_json::json!([
            {"content_type":"Text","text":"[]","document_reference":null,"object":null},
        ]);
        for table in ["agent_instances", "agent_history"] {
            store
                .conn
                .lock()
                .unwrap()
                .execute(
                    &format!(
                        "UPDATE {table} SET system_prompt_json = ?1, system_prompt = 'old fallback'"
                    ),
                    rusqlite::params![blocks.to_string()],
                )
                .unwrap();
        }
        let filter = HistoryQuery(1, vec![AgentHistoryCommitStatus::Pending]);
        assert_eq!(
            serde_json::to_value(store.agent_instance(1).unwrap().system_prompt).unwrap(),
            blocks
        );
        assert_eq!(
            serde_json::to_value(&query_history(&store, &filter)[0].system_prompt).unwrap(),
            blocks
        );
        for corrupt in [
            "broken JSON",
            r#""a new-column string is not legacy text""#,
            "[{}]",
        ] {
            for table in ["agent_instances", "agent_history"] {
                store
                    .conn
                    .lock()
                    .unwrap()
                    .execute(
                        &format!("UPDATE {table} SET system_prompt_json = ?1"),
                        rusqlite::params![corrupt],
                    )
                    .unwrap();
            }
            assert!(store.try_agent_instance(1).is_err());
            assert!(store.try_agent_instances().is_err());
            assert!(try_history(&store, &filter).is_err());
        }
    }

    #[test]
    fn history_metric_columns_allow_absence_without_zero() {
        let store = ReadStore::open(None).unwrap();
        let conn = store.conn.lock().unwrap();
        for column in [
            "input_tokens",
            "output_tokens",
            "reasoning_token_count",
            "cache_creation_token_count",
            "cache_read_token_count",
            "duration_ms",
        ] {
            let notnull: i64 = conn
                .query_row(
                    "SELECT \"notnull\" FROM pragma_table_info('agent_history') WHERE name = ?1",
                    rusqlite::params![column],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(notnull, 0, "{column} must preserve absent observations");
        }
    }

    #[test]
    fn history_metric_nullability_migration_preserves_existing_observations() {
        let mut old = record(2, 1, 1, 20, AgentHistoryRole::Assistant);
        old.metrics = Some(AgentHistoryMetrics {
            input_tokens: Some(2),
            output_tokens: Some(0),
            duration_ms: Some(7),
            ..Default::default()
        });
        let store = store_with(&[Event::AgentHistoryCreated {
            instance_key: 42,
            record: old,
        }]);
        {
            let conn = store.conn.lock().unwrap();
            let columns = super::target_shape()
                .unwrap()
                .tables
                .remove("agent_history")
                .unwrap()
                .1;
            for column in columns
                .into_iter()
                .filter(|c| c.decl_type == "INTEGER" && !c.notnull && !c.primary_key)
            {
                conn.execute_batch(&format!(
                    "ALTER TABLE agent_history RENAME COLUMN \"{0}\" TO old_metric;
                     ALTER TABLE agent_history ADD COLUMN \"{0}\" INTEGER NOT NULL DEFAULT 0;
                     UPDATE agent_history SET \"{0}\" = COALESCE(old_metric, 0);
                     ALTER TABLE agent_history DROP COLUMN old_metric;",
                    column.name,
                ))
                .unwrap();
            }
            conn.execute("UPDATE agent_history SET metrics_json = NULL", [])
                .unwrap();
            super::reconcile_to_schema(&conn).unwrap();
        }
        let fresh = record(3, 1, 1, 30, AgentHistoryRole::Assistant);
        store
            .export(&[&Event::AgentHistoryCreated {
                instance_key: 42,
                record: fresh,
            }])
            .unwrap();
        let rows = query_history(
            &store,
            &HistoryQuery(1, vec![AgentHistoryCommitStatus::Pending]),
        );
        assert_eq!(rows[0].input_tokens, Some(2));
        assert_eq!(rows[0].output_tokens, Some(0));
        assert_eq!(rows[1].input_tokens, None);
        assert_eq!(rows[1].metrics_json.as_deref(), Some("null"));
    }

    #[test]
    fn legacy_history_metrics_preserve_observed_counters() {
        let mut history = record(2, 1, 1, 20, AgentHistoryRole::Assistant);
        history.metrics = Some(AgentHistoryMetrics {
            input_tokens: Some(2),
            output_tokens: Some(0),
            duration_ms: Some(7),
            ..Default::default()
        });
        let store = store_with(&[Event::AgentHistoryCreated {
            instance_key: 42,
            record: history,
        }]);
        store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE agent_history SET metrics_json = NULL", [])
            .unwrap();
        let filter = HistoryQuery(1, vec![AgentHistoryCommitStatus::Pending]);
        let rows = query_history(&store, &filter);
        let metrics: AgentHistoryMetrics =
            serde_json::from_str(rows[0].metrics_json.as_deref().unwrap()).unwrap();
        assert_eq!(metrics.input_tokens, Some(2));
        assert_eq!(metrics.output_tokens, Some(0));
        assert_eq!(metrics.duration_ms, Some(7));
    }

    #[test]
    fn history_projection_preserves_loop_iteration_boundary() {
        let mut history = record(2, 1, 1, 20, AgentHistoryRole::User);
        history.loop_iteration = i32::MAX;
        let store = store_with(&[Event::AgentHistoryCreated {
            instance_key: 42,
            record: history,
        }]);
        let filter = HistoryQuery(1, vec![AgentHistoryCommitStatus::Pending]);
        let rows = try_history(&store, &filter).unwrap();
        assert_eq!(rows[0].loop_iteration, i32::MAX);
    }

    #[test]
    fn lease_projection_schema_preserves_opaque_and_legacy_values() {
        let store = ReadStore::open(None).unwrap();
        let conn = store.conn.lock().unwrap();
        for (table, column) in [
            ("jobs", "lease_token"),
            ("agent_instances", "job_lease"),
            ("agent_history", "job_lease"),
        ] {
            let ty: String = conn
                .query_row(
                    "SELECT type FROM pragma_table_info(?1) WHERE name = ?2",
                    rusqlite::params![table, column],
                    |r| r.get(0),
                )
                .expect("lease column must exist");
            assert_eq!(ty, "TEXT");
        }
    }

    #[test]
    fn agent_lease_projection_round_trips_opaque_and_legacy_numeric_rows() {
        let mut agent = instance(1, "agent", AgentInstanceStatus::Thinking, 100);
        agent.job_lease = "lease:opaque/0007".into();
        let mut history = record(10, 1, 1, 100, AgentHistoryRole::User);
        history.job_lease = agent.job_lease.clone();
        let store = store_with(&[
            Event::AgentInstanceCreated {
                instance_key: 42,
                agent_instance: agent,
            },
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: history,
            },
        ]);
        let filter = HistoryQuery(1, vec![AgentHistoryCommitStatus::Pending]);
        assert_eq!(
            store.agent_instance(1).unwrap().job_lease,
            "lease:opaque/0007"
        );
        assert_eq!(
            query_history(&store, &filter)[0].job_lease,
            "lease:opaque/0007"
        );
        {
            let conn = store.conn.lock().unwrap();
            for table in ["agent_instances", "agent_history"] {
                conn.execute_batch(&format!(
                    "ALTER TABLE {table} RENAME COLUMN job_lease TO old_job_lease; \
                     ALTER TABLE {table} ADD COLUMN job_lease INTEGER NOT NULL DEFAULT 0; \
                     UPDATE {table} SET job_lease = 314;"
                ))
                .unwrap();
            }
        }
        assert_eq!(store.agent_instance(1).unwrap().job_lease, "314");
        assert_eq!(query_history(&store, &filter)[0].job_lease, "314");
        {
            let conn = store.conn.lock().unwrap();
            super::reconcile_to_schema(&conn).unwrap();
            for table in ["agent_instances", "agent_history"] {
                conn.execute(&format!("UPDATE {table} SET job_lease = ?1"), ["0007"])
                    .unwrap();
            }
        }
        assert_eq!(store.agent_instance(1).unwrap().job_lease, "0007");
        assert_eq!(query_history(&store, &filter)[0].job_lease, "0007");
    }

    #[test]
    fn projects_agent_instances_in_key_order() {
        let store = store_with(&[
            Event::AgentInstanceCreated {
                instance_key: 42,
                agent_instance: instance(1, "agent-a", AgentInstanceStatus::Thinking, 100),
            },
            Event::AgentInstanceCreated {
                instance_key: 42,
                agent_instance: instance(2, "agent-b", AgentInstanceStatus::Completed, 200),
            },
        ]);

        // Unfiltered: both instances project.
        let all = store.agent_instances();
        assert_eq!(all.len(), 2);

        // Projected in key order with their mutable state.
        assert_eq!(all[0].agent_instance_key, 1);
        assert_eq!(all[0].status, AgentInstanceStatus::Thinking);
        assert_eq!(all[1].agent_instance_key, 2);
        assert_eq!(all[1].status, AgentInstanceStatus::Completed);
        assert_eq!(all[1].completion_date_ms, Some(700));

        // By-key lookup.
        assert_eq!(store.agent_instance(1).unwrap().element_id, "agent-a");
        assert!(store.agent_instance(999).is_none());
    }

    #[test]
    fn projects_version_tag_and_element_instance_keys() {
        let mut ai = instance(5, "agent-c", AgentInstanceStatus::Idle, 300);
        ai.process_definition_version_tag = Some("v1.2.3".to_string());
        ai.element_instance_keys = vec![1005, 2005, 3005];
        let store = store_with(&[Event::AgentInstanceCreated {
            instance_key: 42,
            agent_instance: ai,
        }]);
        let row = store.agent_instance(5).expect("instance projects");
        assert_eq!(
            row.process_definition_version_tag.as_deref(),
            Some("v1.2.3"),
            "the version tag is projected"
        );
        assert_eq!(
            row.element_instance_keys,
            vec![1005, 2005, 3005],
            "the full element-instance-key set is projected as a JSON array"
        );

        // ON CONFLICT must refresh the version tag: a later UPDATED event carrying a
        // non-null tag replaces a previously-projected NULL (additive projection
        // preserves the row, so the UPSERT must update the tag, not keep it stale).
        let mut untagged = instance(6, "agent-d", AgentInstanceStatus::Initializing, 400);
        untagged.process_definition_version_tag = None;
        let mut tagged = instance(6, "agent-d", AgentInstanceStatus::Thinking, 400);
        tagged.process_definition_version_tag = Some("v9.9.9".to_string());
        let store = store_with(&[
            Event::AgentInstanceCreated {
                instance_key: 42,
                agent_instance: untagged,
            },
            Event::AgentInstanceUpdated {
                instance_key: 42,
                agent_instance: tagged,
            },
        ]);
        let row = store.agent_instance(6).expect("instance projects");
        assert_eq!(
            row.process_definition_version_tag.as_deref(),
            Some("v9.9.9"),
            "the version tag is refreshed on conflicting UPSERT, not left NULL"
        );
    }

    #[test]
    fn agent_instances_are_returned_in_key_order() {
        let store = store_with(&[
            Event::AgentInstanceCreated {
                instance_key: 42,
                agent_instance: instance(2, "b", AgentInstanceStatus::Thinking, 100),
            },
            Event::AgentInstanceCreated {
                instance_key: 42,
                agent_instance: instance(1, "a", AgentInstanceStatus::Thinking, 300),
            },
        ]);
        assert_eq!(
            store
                .agent_instances()
                .iter()
                .map(|r| r.agent_instance_key)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn history_of_selects_exactly_the_requested_commit_statuses() {
        // Three turns; commit #10, discard #12, leave #11 pending.
        let store = store_with(&[
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: record(10, 1, 0, 100, AgentHistoryRole::User),
            },
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: record(11, 1, 0, 200, AgentHistoryRole::Assistant),
            },
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: record(12, 1, 1, 300, AgentHistoryRole::ToolResult),
            },
            Event::AgentHistoryCommitted {
                instance_key: 42,
                agent_instance_key: 1,
                agent_history_keys: vec![10],
            },
            Event::AgentHistoryDiscarded {
                instance_key: 42,
                agent_instance_key: 1,
                agent_history_keys: vec![12],
            },
        ]);

        // COMMITTED only.
        let committed = query_history(
            &store,
            &HistoryQuery(1, vec![AgentHistoryCommitStatus::Committed]),
        );
        assert_eq!(
            committed
                .iter()
                .map(|r| r.agent_history_key)
                .collect::<Vec<_>>(),
            vec![10]
        );

        // Explicit PENDING filter surfaces the still-pending turn.
        let pending = query_history(
            &store,
            &HistoryQuery(1, vec![AgentHistoryCommitStatus::Pending]),
        );
        assert_eq!(
            pending
                .iter()
                .map(|r| r.agent_history_key)
                .collect::<Vec<_>>(),
            vec![11]
        );

        // Explicit DISCARDED filter surfaces the discarded turn.
        let discarded = query_history(
            &store,
            &HistoryQuery(1, vec![AgentHistoryCommitStatus::Discarded]),
        );
        assert_eq!(
            discarded
                .iter()
                .map(|r| r.agent_history_key)
                .collect::<Vec<_>>(),
            vec![12]
        );

        // An empty status set matches nothing (the COMMITTED default lives in
        // the shared search layer, `nanobpmn_search::agent`).
        assert!(query_history(&store, &HistoryQuery(1, vec![])).is_empty());
        // Another agent's turns are never selected.
        assert!(
            query_history(
                &store,
                &HistoryQuery(2, vec![AgentHistoryCommitStatus::Committed])
            )
            .is_empty()
        );
    }

    #[test]
    fn history_of_returns_the_canonical_turn_order() {
        // All three committed so the default filter returns them.
        let store = store_with(&[
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: record(30, 1, 2, 100, AgentHistoryRole::User),
            },
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: record(31, 1, 0, 300, AgentHistoryRole::Assistant),
            },
            Event::AgentHistoryCreated {
                instance_key: 42,
                record: record(32, 1, 1, 200, AgentHistoryRole::ToolResult),
            },
            Event::AgentHistoryCommitted {
                instance_key: 42,
                agent_instance_key: 1,
                agent_history_keys: vec![30, 31, 32],
            },
        ]);
        let q = HistoryQuery(1, vec![AgentHistoryCommitStatus::Committed]);

        // (loop_iteration, produced_at_ms, agent_history_key) ascending.
        assert_eq!(
            query_history(&store, &q)
                .iter()
                .map(|r| r.agent_history_key)
                .collect::<Vec<_>>(),
            vec![31, 32, 30]
        );
    }

    #[test]
    fn projection_is_idempotent_and_replay_safe() {
        let created = Event::AgentInstanceCreated {
            instance_key: 42,
            agent_instance: instance(1, "agent-a", AgentInstanceStatus::Thinking, 100),
        };
        let turn = Event::AgentHistoryCreated {
            instance_key: 42,
            record: record(10, 1, 0, 100, AgentHistoryRole::User),
        };
        let commit = Event::AgentHistoryCommitted {
            instance_key: 42,
            agent_instance_key: 1,
            agent_history_keys: vec![10],
        };
        let store = store_with(&[created.clone(), turn.clone(), commit.clone()]);

        // Redeliver every event: counts stay put and the commit status is preserved.
        store.export(&[&created, &turn, &commit]).unwrap();
        assert_eq!(store.agent_instances().len(), 1);
        let committed = query_history(
            &store,
            &HistoryQuery(1, vec![AgentHistoryCommitStatus::Committed]),
        );
        assert_eq!(committed.len(), 1);
        assert_eq!(
            committed[0].commit_status,
            AgentHistoryCommitStatus::Committed
        );

        // A committed turn can never be discarded (PENDING-guarded transition).
        store
            .export(&[&Event::AgentHistoryDiscarded {
                instance_key: 42,
                agent_instance_key: 1,
                agent_history_keys: vec![10],
            }])
            .unwrap();
        let still = query_history(
            &store,
            &HistoryQuery(1, vec![AgentHistoryCommitStatus::Discarded]),
        );
        assert!(
            still.is_empty(),
            "a committed turn must not become discarded"
        );
    }

    #[test]
    fn update_and_completed_events_reproject_the_mutable_state() {
        // The read model must reflect a PATCH's status advance and a COMPLETE's
        // terminal status + completion date (both events reuse the CREATE upsert),
        // else GET-after-PATCH on the REST channel (S5) reports stale INITIALIZING.
        let created = Event::AgentInstanceCreated {
            instance_key: 42,
            agent_instance: instance(1, "agent-a", AgentInstanceStatus::Initializing, 100),
        };
        let store = store_with(&[created]);
        assert_eq!(
            store.agent_instance(1).unwrap().status,
            AgentInstanceStatus::Initializing
        );

        // UPDATED advances the projected status.
        let updated = Event::AgentInstanceUpdated {
            instance_key: 42,
            agent_instance: instance(1, "agent-a", AgentInstanceStatus::Thinking, 100),
        };
        store.export(&[&updated]).unwrap();
        assert_eq!(
            store.agent_instance(1).unwrap().status,
            AgentInstanceStatus::Thinking,
            "an AgentInstanceUpdated event reprojects the advanced status"
        );

        // COMPLETED drives to the terminal status and records the completion date.
        let completed = Event::AgentInstanceCompleted {
            instance_key: 42,
            agent_instance: instance(1, "agent-a", AgentInstanceStatus::Completed, 100),
        };
        store.export(&[&completed]).unwrap();
        let row = store.agent_instance(1).unwrap();
        assert_eq!(row.status, AgentInstanceStatus::Completed);
        assert!(
            row.completion_date_ms.is_some(),
            "a completed instance carries its completion date"
        );
    }
}

#[cfg(test)]
mod try_query_tests {
    use super::{Event, Key, ReadStore};

    fn created_event(instance_key: Key) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    #[test]
    fn try_process_instance_distinguishes_absence_from_corrupt_rows() {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&created_event(1)]).unwrap();

        // A healthy row reads back; an absent key is `Ok(None)`, not an error.
        assert_eq!(store.try_process_instance(1).unwrap().unwrap().key, 1);
        assert!(store.try_process_instance(999).unwrap().is_none());

        // A malformed persisted projection (here: TEXT stored in the INTEGER
        // state column — SQLite's dynamic typing admits it past the column
        // constraints, but decoding it as i64 fails) is a typed decode error on
        // the fallible path — never a silent absence and never the infallible
        // wrapper's panic (#1357).
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE process_instances SET state = 'not-an-int' WHERE key = 1",
                [],
            )
            .unwrap();
        assert!(store.try_process_instance(1).is_err());
        assert!(store.try_process_instance(999).unwrap().is_none());
    }
}

/// #1347: the job projection is gated on the event's durable journal position
/// (its absolute, 1-based index in the shard's log), not a wall-clock
/// millisecond. Every scenario is driven through the public [`ReadStore::export`]
/// path (the exporter / boot catch-up), so the position is the one production
/// assigns.
#[cfg(test)]
mod job_position_gate_tests {
    use nanobpmn_engine_core::{Event, JobState};

    use super::ReadStore;

    fn created(job_key: u64, at: u64) -> Event {
        Event::JobCreated {
            job_key,
            instance_key: 7_000,
            element_instance_key: 7_001,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            created_at: at,
            priority: 0,
            retries: 3,
            secret_provenance: Vec::new(),
        }
    }

    fn activated(job_key: u64, worker: &str, deadline: u64, at: u64) -> Event {
        Event::JobActivated {
            job_key,
            instance_key: 7_000,
            durable: false,
            worker: worker.to_string(),
            deadline,
            activated_at: Some(at),
            fetch_variables: Vec::new(),
            lease_token: None,
        }
    }

    fn row(store: &ReadStore, key: u64) -> super::JobRow {
        store
            .jobs()
            .into_iter()
            .find(|j| j.key == key)
            .expect("job present")
    }

    /// Same-millisecond ambiguity (#1347 §2): a genuine re-activation landing in
    /// the same millisecond as the retryable failure that returned the job to
    /// `Created` must apply. A millisecond gate holds it (worker/deadline stale).
    #[test]
    fn same_millisecond_genuine_reactivation_applies() {
        let store = ReadStore::open(None).unwrap();
        let fail = Event::JobFailed {
            job_key: 1,
            instance_key: 7_000,
            retries: 2,
            worker: Some("w1".to_string()),
            error_message: None,
            retry_backoff_until: None,
        };
        store
            .export(&[
                &created(1, 100),
                &activated(1, "w1", 10_000, 200),
                &fail,
                &activated(1, "w2", 20_000, 200),
            ])
            .unwrap();
        let r = row(&store, 1);
        assert_eq!(r.state, JobState::Activated);
        assert_eq!(r.worker.as_deref(), Some("w2"));
        assert_eq!(r.deadline_ms, Some(20_000));
    }
}

#[cfg(test)]
mod adhoc_migration_export_tests {
    use std::collections::BTreeMap;

    use nanobpmn_engine_core::{
        AdHocActivateElement, AdHocJobResult, Command, Engine, Event, ProcessDefinition,
        bpmn::parse_bpmn,
    };

    use super::ReadStore;

    fn adhoc(process: &str, container: &str, tool_a: &str, tool_b: &str) -> ProcessDefinition {
        let xml = format!(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:process id="{process}">
            <bpmn:startEvent id="s" />
            <bpmn:adHocSubProcess id="{container}">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="agent-worker" />
                <zeebe:adHoc outputCollection="results" outputElement="=result" />
              </bpmn:extensionElements>
              <bpmn:serviceTask id="{tool_a}" name="Tool A">
                <bpmn:extensionElements><zeebe:taskDefinition type="tool" /></bpmn:extensionElements>
              </bpmn:serviceTask>
              <bpmn:serviceTask id="{tool_b}">
                <bpmn:extensionElements><zeebe:taskDefinition type="tool" /></bpmn:extensionElements>
              </bpmn:serviceTask>
            </bpmn:adHocSubProcess>
            <bpmn:endEvent id="e" />
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="{container}" />
            <bpmn:sequenceFlow id="f2" sourceRef="{container}" targetRef="e" />
          </bpmn:process>
        </bpmn:definitions>"#
        );
        parse_bpmn(&xml).unwrap().remove(0)
    }

    fn deployed_key(events: &[Event]) -> u64 {
        events
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap()
    }

    /// The complete journal of a mid-flight ad-hoc migration (renamed
    /// container + tools, an active tool and its synthetic inner instance)
    /// exports through `ReadStore` (#1630 review): every derived mapping
    /// target resolves its `definition_elements` metadata, and the projected
    /// `adHocSubProcessElements` variable advertises the TARGET tool ids.
    #[test]
    fn adhoc_migration_journal_exports_and_projects_refreshed_catalog() {
        let mut engine = Engine::new();
        let mut log: Vec<Event> = Vec::new();
        let ev = engine
            .apply_command(Command::DeployProcess(adhoc(
                "src", "agent", "toolA", "toolB",
            )))
            .unwrap();
        log.extend(ev);
        let ev = engine
            .apply_command(Command::DeployProcess(adhoc(
                "tgt", "agent2", "toolA2", "toolB2",
            )))
            .unwrap();
        let target_key = deployed_key(&ev);
        log.extend(ev);
        let ev = engine
            .apply_command(Command::create_instance("src"))
            .unwrap();
        let inst = ev.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(ev);
        let agent = engine.activate_jobs("agent-worker", "W", 10, 1_000, 0);
        let ev = engine
            .apply_command(Command::complete_job_with_result(
                agent[0].key,
                BTreeMap::new(),
                AdHocJobResult {
                    activate_elements: vec![AdHocActivateElement {
                        element_id: "toolA".to_string(),
                        variables: BTreeMap::new(),
                    }],
                    ..Default::default()
                },
            ))
            .unwrap();
        log.extend(ev);
        let ev = engine
            .apply_command(Command::migrate_instance(
                inst,
                target_key,
                vec![
                    ("agent".to_string(), "agent2".to_string()),
                    ("toolA".to_string(), "toolA2".to_string()),
                    ("toolB".to_string(), "toolB2".to_string()),
                ],
            ))
            .unwrap();
        log.extend(ev);

        let store = ReadStore::open(None).unwrap();
        let refs: Vec<&Event> = log.iter().collect();
        store.export(&refs).unwrap();

        let catalog = store
            .instance_variables(inst)
            .into_iter()
            .find(|v| v.name == "adHocSubProcessElements")
            .expect("catalog variable projected");
        assert!(
            catalog.value.contains("toolA2") && catalog.value.contains("toolB2"),
            "projected catalog advertises target ids: {}",
            catalog.value
        );
        assert!(
            !catalog.value.contains("\"toolA\""),
            "no stale source id: {}",
            catalog.value
        );
    }
}

#[cfg(test)]
mod row_pushdown_tests {
    //! #1890: selective process-instance / element-instance / job / incident
    //! searches resolve through indexes (a deterministic query-plan guard, as
    //! `variable_pushdown_tests` does for variables), and every pushdown returns
    //! exactly the rows its predicates admit.

    use super::{PushdownTable, ReadStore, RowPushdown};

    const INSTANCES: u64 = 1_000;
    /// Element instances / jobs / incidents per process instance.
    const PER_INSTANCE: u64 = 3;
    /// Instances are spread over this many process definitions.
    const DEFINITIONS: u64 = 10;

    const TABLES: [PushdownTable; 4] = [
        PushdownTable::ProcessInstances,
        PushdownTable::ElementInstances,
        PushdownTable::Jobs,
        PushdownTable::Incidents,
    ];

    /// Instance `i` (1-based) has definition `100 + i % DEFINITIONS`; its
    /// children have keys `i * 10 + n` for `n` in `0..PER_INSTANCE`.
    fn fixture() -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        {
            let mut conn = store.conn.lock().unwrap();
            let tx = conn.transaction().unwrap();
            {
                let mut pi = tx
                    .prepare(
                        "INSERT INTO process_instances (key, process_id, process_definition_id, \
                         process_definition_key, version, state, start_date_ms, has_incident, tags) \
                         VALUES (?1, 'p', 'p', ?2, 1, 0, 0, 0, '')",
                    )
                    .unwrap();
                let mut ei = tx
                    .prepare(
                        "INSERT INTO element_instances (element_instance_key, instance_key, \
                         process_definition_id, process_definition_key, element_id, element_type, \
                         state, start_date_ms) VALUES (?1, ?2, 'p', ?3, 'e', 'SERVICE_TASK', 0, 0)",
                    )
                    .unwrap();
                let mut job = tx
                    .prepare(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                         job_type, state, retries, process_definition_id, process_definition_key) \
                         VALUES (?1, ?2, ?1, 'e', 't', 0, 3, 'p', ?3)",
                    )
                    .unwrap();
                let mut inc = tx
                    .prepare(
                        "INSERT INTO incidents (key, instance_key, element_instance_key, element_id, \
                         kind, state, reason, created_at_ms, process_definition_id, \
                         process_definition_key) VALUES (?1, ?2, ?1, 'e', 0, 0, 'r', 0, 'p', ?3)",
                    )
                    .unwrap();
                for i in 1..=INSTANCES {
                    let def = (100 + i % DEFINITIONS).to_string();
                    pi.execute(rusqlite::params![i as i64, def]).unwrap();
                    for n in 0..PER_INSTANCE {
                        let child = (i * 10 + n) as i64;
                        let p = rusqlite::params![child, i as i64, def];
                        ei.execute(p).unwrap();
                        job.execute(p).unwrap();
                        inc.execute(p).unwrap();
                    }
                }
            }
            tx.commit().unwrap();
        }
        store
    }

    fn plan(store: &ReadStore, table: PushdownTable, p: &RowPushdown) -> String {
        let (sql, args) = p.select_sql(table);
        let conn = store.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let rows = stmt
            .query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))
            .unwrap();
        rows.map(Result::unwrap).collect::<Vec<_>>().join(" | ")
    }

    fn table_name(t: PushdownTable) -> &'static str {
        t.columns().0
    }

    #[test]
    fn selective_searches_resolve_through_an_index() {
        let store = fixture();
        for table in TABLES {
            let name = table_name(table);
            // Unconstrained is the full scan the pushdown replaces.
            assert!(plan(&store, table, &RowPushdown::default()).contains(&format!("SCAN {name}")));
            let mut shapes = vec![RowPushdown {
                keys: Some(vec![12, 13]),
                ..Default::default()
            }];
            if table == PushdownTable::ProcessInstances {
                shapes.push(RowPushdown {
                    definition_keys: Some(vec!["103".to_string()]),
                    ..Default::default()
                });
            } else {
                shapes.push(RowPushdown {
                    instance_keys: Some(vec![7, 8]),
                    ..Default::default()
                });
            }
            for p in shapes {
                let plan = plan(&store, table, &p);
                assert!(
                    plan.contains(&format!("SEARCH {name}"))
                        && !plan.contains(&format!("SCAN {name}")),
                    "{table:?} {p:?} must not full-scan {name}; plan: {plan}"
                );
            }
        }
    }

    #[test]
    fn pushdown_returns_exactly_the_admitted_rows() {
        let store = fixture();
        // Process instances: by key, by definition, and both (AND).
        let keys = |rows: Vec<super::ProcessInstanceRow>| -> Vec<u64> {
            rows.iter().map(|r| r.key).collect()
        };
        assert_eq!(
            keys(store.process_instances_matching(&RowPushdown {
                keys: Some(vec![5, 6, 999_999]),
                ..Default::default()
            })),
            vec![5, 6]
        );
        let by_def = keys(store.process_instances_matching(&RowPushdown {
            definition_keys: Some(vec!["103".to_string()]),
            ..Default::default()
        }));
        assert_eq!(by_def.len() as u64, INSTANCES / DEFINITIONS);
        assert!(by_def.iter().all(|k| k % DEFINITIONS == 3));
        assert_eq!(
            keys(store.process_instances_matching(&RowPushdown {
                keys: Some(vec![3, 4]),
                definition_keys: Some(vec!["103".to_string()]),
                ..Default::default()
            })),
            vec![3]
        );
        // Children: by owning instance and by own key.
        let eis: Vec<u64> = store
            .element_instances_matching(&RowPushdown {
                instance_keys: Some(vec![7]),
                ..Default::default()
            })
            .iter()
            .map(|r| r.element_instance_key)
            .collect();
        assert_eq!(eis, vec![70, 71, 72]);
        let jobs: Vec<u64> = store
            .jobs_matching(&RowPushdown {
                instance_keys: Some(vec![7, 8]),
                keys: Some(vec![71, 80, 90]),
                ..Default::default()
            })
            .iter()
            .map(|r| r.key)
            .collect();
        assert_eq!(jobs, vec![71, 80]);
        let incs: Vec<u64> = store
            .incidents_matching(&RowPushdown {
                keys: Some(vec![42]),
                ..Default::default()
            })
            .iter()
            .map(|r| r.key)
            .collect();
        assert_eq!(incs, vec![42]);
        // Unconstrained is the whole table; an empty set matches nothing.
        assert_eq!(
            store.jobs_matching(&RowPushdown::default()).len(),
            store.jobs().len()
        );
        assert_eq!(
            store
                .element_instances_matching(&RowPushdown::default())
                .len(),
            store.element_instances().len()
        );
        assert_eq!(
            store.incidents_matching(&RowPushdown::default()).len(),
            store.incidents().len()
        );
        assert_eq!(
            store
                .process_instances_matching(&RowPushdown::default())
                .len(),
            store.process_instances().len()
        );
        assert!(
            store
                .incidents_matching(&RowPushdown {
                    instance_keys: Some(Vec::new()),
                    ..Default::default()
                })
                .is_empty()
        );
    }
}

#[cfg(test)]
mod variable_pushdown_tests {
    //! #1886: a selective variables search must resolve through indexes, not a
    //! full table scan, and the pushdown must return exactly the rows the
    //! predicates admit.

    use super::{ReadStore, VariablePushdown};

    const INSTANCES: u64 = 2_000;
    const VARS_PER_INSTANCE: u64 = 10;

    /// A large fixture: `INSTANCES` instances × `VARS_PER_INSTANCE` root-scope
    /// variables named `v0`..`v9`.
    fn fixture() -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        {
            let mut conn = store.conn.lock().unwrap();
            let tx = conn.transaction().unwrap();
            {
                let mut ins = tx
                    .prepare(
                        "INSERT INTO variables (instance_key, scope_key, name, value, \
                         process_definition_id, process_definition_key) \
                         VALUES (?1, ?1, ?2, '\"x\"', 'p', '1')",
                    )
                    .unwrap();
                for i in 0..INSTANCES {
                    for n in 0..VARS_PER_INSTANCE {
                        ins.execute(rusqlite::params![(i + 1) as i64, format!("v{n}")])
                            .unwrap();
                    }
                }
            }
            tx.commit().unwrap();
        }
        store
    }

    /// The query plan SQLite chooses for the pushdown's canonical SELECT — a
    /// deterministic row-scan guard (not a wall-clock one): a full scan of
    /// `variables` shows up as `SCAN variables`.
    fn plan(store: &ReadStore, p: &VariablePushdown) -> String {
        let (sql, args) = p.select_sql();
        let conn = store.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let rows = stmt
            .query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))
            .unwrap();
        rows.map(Result::unwrap).collect::<Vec<_>>().join(" | ")
    }

    #[test]
    fn selective_search_resolves_through_an_index() {
        let store = fixture();
        assert!(plan(&store, &VariablePushdown::default()).contains("SCAN variables"));
        for p in [
            // processInstanceKey + name: the merlin query shape from #1886.
            VariablePushdown {
                instance_keys: Some(vec![1_234]),
                names: Some(vec!["v3".to_string()]),
                ..Default::default()
            },
            VariablePushdown {
                instance_keys: Some(vec![7, 8]),
                ..Default::default()
            },
            VariablePushdown {
                names: Some(vec!["v3".to_string()]),
                ..Default::default()
            },
            VariablePushdown {
                scope_keys: Some(vec![7]),
                ..Default::default()
            },
            VariablePushdown {
                keys: Some(vec![77]),
                ..Default::default()
            },
        ] {
            let plan = plan(&store, &p);
            assert!(
                plan.contains("SEARCH variables") && !plan.contains("SCAN variables"),
                "{p:?} must not full-scan variables; plan: {plan}"
            );
        }
        // And the selective merlin shape returns exactly its one row.
        let rows = store.variables_matching(&VariablePushdown {
            instance_keys: Some(vec![1_234]),
            names: Some(vec!["v3".to_string()]),
            ..Default::default()
        });
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn pushdown_returns_exactly_the_admitted_rows() {
        let store = fixture();
        let rows = store.variables_matching(&VariablePushdown {
            instance_keys: Some(vec![5, 6, 999_999]),
            names: Some(vec!["v1".to_string(), "v2".to_string()]),
            ..Default::default()
        });
        let mut got: Vec<(u64, String)> = rows
            .iter()
            .map(|v| (v.instance_key, v.name.clone()))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                (5, "v1".to_string()),
                (5, "v2".to_string()),
                (6, "v1".to_string()),
                (6, "v2".to_string()),
            ]
        );
        // An empty candidate set matches nothing.
        assert!(
            store
                .variables_matching(&VariablePushdown {
                    names: Some(Vec::new()),
                    ..Default::default()
                })
                .is_empty()
        );
        // An over-long `$in` is skipped (widened), never wrongly narrowed.
        let many: Vec<u64> = (1..=600).collect();
        let rows = store.variables_matching(&VariablePushdown {
            instance_keys: Some(many),
            names: Some(vec!["v0".to_string()]),
            ..Default::default()
        });
        assert_eq!(rows.len() as u64, INSTANCES);
        // Unconstrained = every row, ordered by key.
        let all: Vec<u64> = store
            .variables_matching(&VariablePushdown::default())
            .iter()
            .map(|v| v.key)
            .collect();
        let mut expected: Vec<u64> = store.variables().iter().map(|v| v.key).collect();
        expected.sort_unstable();
        assert_eq!(all, expected);
    }
}

#[cfg(test)]
mod history_deletion_tests {
    use std::collections::BTreeMap;

    use nanobpmn_engine_core::{Command, Engine, Event, ProcessBuilder, Value};

    use super::{PROCESS_INSTANCE_HISTORY_TABLES, ReadStore, SCHEMA};

    fn rows(store: &ReadStore, table: &str, column: &str, key: u64) -> i64 {
        let conn = store.conn.lock().unwrap();
        conn.query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE {column} = ?1"),
            [key as i64],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn total_rows(store: &ReadStore, key: u64) -> i64 {
        PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .map(|(t, c)| rows(store, t, c, key))
            .sum()
    }

    /// Defect-class guard (#1948): every instance-scoped table in [`SCHEMA`]
    /// (one carrying an `instance_key` / `process_instance_key` column) must be
    /// cleared by history deletion, so adding such a table without extending
    /// [`PROCESS_INSTANCE_HISTORY_TABLES`] fails here instead of leaking rows.
    #[test]
    fn history_deletion_covers_every_instance_scoped_table() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
            .unwrap();
        let tables: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        for table in tables {
            let mut cols = conn
                .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
                .unwrap();
            let cols: Vec<String> = cols
                .query_map([], |r| r.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            for col in ["instance_key", "process_instance_key"] {
                if cols.iter().any(|c| c == col) {
                    assert!(
                        PROCESS_INSTANCE_HISTORY_TABLES
                            .iter()
                            .any(|(t, c)| *t == table && *c == col),
                        "instance-scoped table {table}.{col} is not cleared by history deletion"
                    );
                }
            }
        }
        // Every deletion is keyed lookup, not a full scan: the column must be
        // the table's integer primary key or lead an index.
        for (table, column) in PROCESS_INSTANCE_HISTORY_TABLES {
            let plan: String = conn
                .query_row(
                    &format!("EXPLAIN QUERY PLAN DELETE FROM {table} WHERE {column} = 1"),
                    [],
                    |r| r.get(3),
                )
                .unwrap();
            assert!(
                !plan.starts_with("SCAN"),
                "history deletion of {table}.{column} full-scans: {plan}"
            );
        }
        assert!(
            PROCESS_INSTANCE_HISTORY_TABLES
                .last()
                .is_some_and(|(t, _)| *t == "process_instances"),
            "process_instances must be deleted last (the descendant walk reads it)"
        );
    }

    /// A real engine journal: an instance with a variable and a job is
    /// terminated, then its history deleted. Every instance-scoped row of it —
    /// and of a call-activity child — disappears; an unrelated instance stays.
    /// Replaying the deletion is a no-op.
    #[test]
    fn deletes_instance_and_descendant_history_only() {
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .service_task("t", "worker")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log: Vec<Event> = engine.apply_command(Command::DeployProcess(def)).unwrap();
        let create = |engine: &mut Engine, log: &mut Vec<Event>| {
            let mut vars = BTreeMap::new();
            vars.insert("x".to_string(), Value::Int(1));
            let ev = engine
                .apply_command(Command::create_instance_with("p", vars))
                .unwrap();
            let key = ev.iter().find_map(|e| e.instance_key()).unwrap();
            log.extend(ev);
            key
        };
        let doomed = create(&mut engine, &mut log);
        let kept = create(&mut engine, &mut log);
        log.extend(
            engine
                .apply_command(Command::cancel_instance(doomed))
                .unwrap(),
        );
        let store = ReadStore::open(None).unwrap();
        store.export(&log.iter().collect::<Vec<_>>()).unwrap();
        // A synthetic call-activity child of the doomed instance.
        let child = 9_999_999;
        let def_key = store
            .process_instance(doomed)
            .unwrap()
            .process_definition_key;
        store
            .export(&[&Event::ProcessInstanceCreated {
                instance_key: child,
                process_id: "p".to_string(),
                variables: BTreeMap::new(),
                created_at: 2,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: def_key.parse().unwrap(),
                version: 1,
                parent_process_instance_key: Some(doomed),
                parent_element_instance_key: Some(doomed + 1),
            }])
            .unwrap();
        assert!(rows(&store, "variables", "instance_key", doomed) > 0);
        assert!(rows(&store, "jobs", "instance_key", doomed) > 0);
        assert!(rows(&store, "element_instances", "instance_key", doomed) > 0);
        let kept_before = total_rows(&store, kept);

        let del = engine
            .apply_command(Command::DeleteProcessInstanceHistory {
                instance_key: doomed,
            })
            .unwrap();
        store.export(&del.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(total_rows(&store, doomed), 0);
        assert_eq!(total_rows(&store, child), 0);
        assert!(store.process_instance(doomed).is_none());
        assert!(store.process_instance(child).is_none());
        assert_eq!(total_rows(&store, kept), kept_before);
        // Idempotent replay.
        store.export(&del.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(total_rows(&store, kept), kept_before);
    }

    fn created(key: u64, parent: Option<u64>) -> Event {
        Event::ProcessInstanceCreated {
            instance_key: key,
            process_id: "p".to_string(),
            variables: BTreeMap::new(),
            created_at: 1,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 1,
            version: 1,
            parent_process_instance_key: parent,
            parent_element_instance_key: parent.map(|p| p + 1),
        }
    }

    /// #1948 review: deletion must also retract the instance tree from the
    /// durable terminal archive, else snapshot-gap recovery
    /// (`replay_terminal_archive`) resurrects the deleted history. File-backed
    /// delete-then-recover; an unrelated archived instance is still restored.
    #[test]
    fn deleted_history_is_not_resurrected_by_archive_replay() {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("nanobpm-history-del-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("read-model.sqlite");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let events = [
                created(10, None),
                created(20, Some(10)),
                created(30, None),
                Event::ProcessInstanceCompleted { instance_key: 20 },
                Event::ProcessInstanceTerminated { instance_key: 10 },
                Event::ProcessInstanceCompleted { instance_key: 30 },
            ];
            store.export(&events.iter().collect::<Vec<_>>()).unwrap();
            store
                .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 10 }])
                .unwrap();
            assert!(store.process_instance(10).is_none());
            assert!(store.process_instance(20).is_none());

            // Snapshot-gap recovery stand-in: wipe, then replay the archive.
            store.reset().unwrap();
            store.replay_terminal_archive().unwrap();
            assert!(
                store.process_instance(10).is_none(),
                "deleted root resurrected"
            );
            assert!(
                store.process_instance(20).is_none(),
                "deleted child resurrected"
            );
            assert!(
                store.process_instance(30).is_some(),
                "unrelated archived history must still be restored"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn history_del_dir(tag: &str) -> std::path::PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "nanobpm-history-del-{tag}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// #1948 review: retention pruned an intermediate child (it survives only in
    /// the archive) while its root was live and its grandchild was retained.
    /// Deleting the root must still clear the grandchild from the live store and
    /// the whole tree from the archive.
    #[test]
    fn deletion_reaches_descendants_of_a_pruned_intermediate_child() {
        let dir = history_del_dir("pruned");
        let path = dir.join("read-model.sqlite");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let events = [
                created(10, None),
                created(20, Some(10)),
                created(40, Some(20)),
                Event::ProcessInstanceCompleted { instance_key: 40 },
                Event::ProcessInstanceCompleted { instance_key: 20 },
            ];
            store.export(&events.iter().collect::<Vec<_>>()).unwrap();
            // Keep only the newest terminal instance (40): the child 20 is pruned.
            store.prune_terminal_instances(1, 0).unwrap();
            assert!(store.process_instance(20).is_none(), "child not pruned");
            assert!(store.process_instance(40).is_some());
            store
                .export(&[
                    &Event::ProcessInstanceTerminated { instance_key: 10 },
                    &Event::ProcessInstanceHistoryDeleted { instance_key: 10 },
                ])
                .unwrap();
            assert!(store.process_instance(10).is_none());
            assert!(
                store.process_instance(40).is_none(),
                "grandchild under a pruned child left behind"
            );
            store.reset().unwrap();
            store.replay_terminal_archive().unwrap();
            for k in [10, 20, 40] {
                assert!(store.process_instance(k).is_none(), "{k} resurrected");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1948 review: a file-backed catch-up batch carries a descendant's
    /// projection AND, later in the same batch, its root's deletion, while the
    /// root and intermediate child were exported by an earlier batch. The
    /// archive retraction must run at the deletion's log position (not as a
    /// pre-pass over the batch), or it removes the intermediate child before the
    /// grandchild is projected and the deletion no longer reaches it.
    #[test]
    fn deletion_in_a_split_prefix_batch_reaches_descendants_projected_earlier() {
        let dir = history_del_dir("split-prefix");
        let path = dir.join("read-model.sqlite");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let prefix = [
                created(10, None),
                created(20, Some(10)),
                Event::ProcessInstanceCompleted { instance_key: 20 },
                Event::ProcessInstanceTerminated { instance_key: 10 },
            ];
            store.export(&prefix.iter().collect::<Vec<_>>()).unwrap();
            let tail = [
                created(40, Some(20)),
                Event::ProcessInstanceCompleted { instance_key: 40 },
                Event::ProcessInstanceHistoryDeleted { instance_key: 10 },
            ];
            store.export(&tail.iter().collect::<Vec<_>>()).unwrap();
            for k in [10, 20, 40] {
                assert!(store.process_instance(k).is_none(), "{k} left searchable");
            }
            store.reset().unwrap();
            store.replay_terminal_archive().unwrap();
            for k in [10, 20, 40] {
                assert!(store.process_instance(k).is_none(), "{k} resurrected");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1948 review: an ended instance pruned into the terminal archive is
    /// still found for deletion (`try_process_instance_any`), and once deleted
    /// it stays deleted across archive replay (prune -> delete -> replay).
    #[test]
    fn pruned_instance_is_deletable_and_stays_deleted_after_archive_replay() {
        let dir = history_del_dir("pruned-root");
        let path = dir.join("read-model.sqlite");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let events = [
                created(10, None),
                created(30, None),
                Event::ProcessInstanceCompleted { instance_key: 10 },
                Event::ProcessInstanceCompleted { instance_key: 30 },
            ];
            store.export(&events.iter().collect::<Vec<_>>()).unwrap();
            store.prune_terminal_instances(1, 0).unwrap();
            assert!(store.process_instance(10).is_none(), "10 not pruned");
            let found = store.try_process_instance_any(10).unwrap();
            assert_eq!(
                found.map(|r| r.state),
                Some(nanobpmn_engine_core::ProcessInstanceState::Completed),
                "a pruned instance must still resolve from the archive"
            );
            assert!(store.try_process_instance_any(99).unwrap().is_none());

            store
                .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 10 }])
                .unwrap();
            assert!(store.try_process_instance_any(10).unwrap().is_none());
            store.reset().unwrap();
            store.replay_terminal_archive().unwrap();
            assert!(store.process_instance(10).is_none(), "10 resurrected");
            assert!(store.try_process_instance_any(10).unwrap().is_none());
            assert!(store.process_instance(30).is_some());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1948 review: batch deletion's candidate set must include instances
    /// retention pruned into the archive, once each (live row wins).
    #[test]
    fn process_instances_any_lists_live_and_pruned_instances() {
        let dir = history_del_dir("list-any");
        let path = dir.join("read-model.sqlite");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let events = [
                created(10, None),
                created(30, None),
                Event::ProcessInstanceCompleted { instance_key: 10 },
                Event::ProcessInstanceCompleted { instance_key: 30 },
            ];
            store.export(&events.iter().collect::<Vec<_>>()).unwrap();
            store.prune_terminal_instances(1, 0).unwrap();
            assert!(store.process_instance(10).is_none(), "10 not pruned");
            let mut keys: Vec<u64> = store
                .try_process_instances_any()
                .unwrap()
                .into_iter()
                .map(|r| r.key)
                .collect();
            keys.sort_unstable();
            assert_eq!(keys, vec![10, 30]);
            store
                .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 10 }])
                .unwrap();
            let keys: Vec<u64> = store
                .try_process_instances_any()
                .unwrap()
                .into_iter()
                .map(|r| r.key)
                .collect();
            assert_eq!(keys, vec![30]);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1948 review: ancestry for batch dedupe must follow a link whose
    /// intermediate child survives only in the archive.
    #[test]
    fn parent_lookup_follows_a_pruned_intermediate_child() {
        let dir = history_del_dir("parent-any");
        let path = dir.join("read-model.sqlite");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let events = [
                created(10, None),
                created(20, Some(10)),
                created(40, Some(20)),
                Event::ProcessInstanceCompleted { instance_key: 40 },
                Event::ProcessInstanceCompleted { instance_key: 20 },
            ];
            store.export(&events.iter().collect::<Vec<_>>()).unwrap();
            store.prune_terminal_instances(1, 0).unwrap();
            assert!(store.process_instance(20).is_none(), "child not pruned");
            assert_eq!(
                store.try_parent_process_instance_key_any(40).unwrap(),
                Some(20)
            );
            assert_eq!(
                store.try_parent_process_instance_key_any(20).unwrap(),
                Some(10)
            );
            assert_eq!(store.try_parent_process_instance_key_any(10).unwrap(), None);
            assert_eq!(store.try_parent_process_instance_key_any(99).unwrap(), None);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1948 review: a deletion committed to the journal but not yet exported,
    /// then compacted-gap recovery (reset + archive replay, cursor planted past
    /// the tail). `retract_deleted_history` over the surviving tail must keep the
    /// restored archive from resurrecting the deleted tree.
    #[test]
    fn retract_deleted_history_after_archive_replay() {
        let dir = history_del_dir("unexported");
        let path = dir.join("read-model.sqlite");
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            let events = [
                created(10, None),
                created(20, Some(10)),
                created(30, None),
                Event::ProcessInstanceCompleted { instance_key: 20 },
                Event::ProcessInstanceTerminated { instance_key: 10 },
                Event::ProcessInstanceCompleted { instance_key: 30 },
            ];
            store.export(&events.iter().collect::<Vec<_>>()).unwrap();
            let tail = [Event::ProcessInstanceHistoryDeleted { instance_key: 10 }];
            store.reset().unwrap();
            store.replay_terminal_archive().unwrap();
            assert!(store.process_instance(10).is_some());
            store.retract_deleted_history(tail.iter()).unwrap();
            assert!(store.process_instance(10).is_none());
            assert!(store.process_instance(20).is_none());
            assert!(store.process_instance(30).is_some());
            store.reset().unwrap();
            store.replay_terminal_archive().unwrap();
            assert!(
                store.process_instance(10).is_none(),
                "archive still holds 10"
            );
            assert!(store.process_instance(30).is_some());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn pending(store: &ReadStore) -> Vec<u64> {
        let conn = store.conn.lock().unwrap();
        super::pending_archive_retractions(&conn).unwrap()
    }

    /// #1948 crash-consistency: the main store commits the deletion, the
    /// cursor advance and the archive-retraction outbox atomically; a crash
    /// BEFORE the archive retraction commits (injected) leaves the outbox
    /// queued. Archive replay without draining fails closed, and a restart
    /// drains the outbox, so the deleted tree is never resurrected.
    #[test]
    fn crash_between_live_delete_and_archive_retraction_is_consistent_after_restart() {
        let dir = history_del_dir("crash");
        let path = dir.join("read-model.sqlite");
        let prefix = [
            created(10, None),
            created(20, Some(10)),
            Event::ProcessInstanceCompleted { instance_key: 20 },
            Event::ProcessInstanceTerminated { instance_key: 10 },
        ];
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            store.export(&prefix.iter().collect::<Vec<_>>()).unwrap();
            super::FAIL_ARCHIVE_DRAIN.with(|f| f.set(true));
            store
                .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 10 }])
                .unwrap();
            assert_eq!(store.exported_position(), prefix.len() + 1);
            for k in [10, 20] {
                assert!(store.process_instance(k).is_none(), "{k} left live");
            }
            assert_eq!(pending(&store), vec![10, 20], "outbox not queued");
            // Recovery while the archive is still unwritable: the queued
            // retraction survives the reset and replay fails closed rather than
            // restoring deleted history.
            store.reset().unwrap();
            assert_eq!(pending(&store), vec![10, 20], "reset lost the outbox");
            assert!(store.replay_terminal_archive().is_err());
            for k in [10, 20] {
                assert!(store.process_instance(k).is_none(), "{k} resurrected");
            }
            super::FAIL_ARCHIVE_DRAIN.with(|f| f.set(false));
        }
        {
            // Restart: open drains the outbox into the archive.
            let store = ReadStore::open(Some(&path)).unwrap();
            assert!(pending(&store).is_empty(), "open did not drain");
            store.reset().unwrap();
            store.replay_terminal_archive().unwrap();
            for k in [10, 20] {
                assert!(store.process_instance(k).is_none(), "{k} resurrected");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1948 crash-consistency of the reset itself: a failure (crash) after
    /// the destructive drop/re-create but before the outbox is re-enqueued
    /// must roll the whole rebuild back, so the queued archive retraction is
    /// never lost.
    #[test]
    fn interrupted_reset_keeps_the_archive_retraction_outbox() {
        let dir = history_del_dir("reset-crash");
        let path = dir.join("read-model.sqlite");
        let store = ReadStore::open(Some(&path)).unwrap();
        let prefix = [
            created(10, None),
            created(20, Some(10)),
            Event::ProcessInstanceCompleted { instance_key: 20 },
            Event::ProcessInstanceTerminated { instance_key: 10 },
        ];
        store.export(&prefix.iter().collect::<Vec<_>>()).unwrap();
        super::FAIL_ARCHIVE_DRAIN.with(|f| f.set(true));
        store
            .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 10 }])
            .unwrap();
        super::FAIL_ARCHIVE_DRAIN.with(|f| f.set(false));
        assert_eq!(pending(&store), vec![10, 20], "outbox not queued");
        super::FAIL_SCHEMA_REBUILD.with(|f| f.set(true));
        let interrupted = store.reset();
        super::FAIL_SCHEMA_REBUILD.with(|f| f.set(false));
        assert!(interrupted.is_err(), "fault not injected");
        assert_eq!(
            pending(&store),
            vec![10, 20],
            "interrupted reset lost the outbox"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1948 replay contract: re-delivering an overlapping journal range that
    /// starts BEFORE the deletion (creation, completion, then the deletion
    /// event itself) transiently re-projects the rows and converges to the
    /// deleted state once the range's deletion event applies — the deletion is
    /// just another event in the log.
    #[test]
    fn overlapping_replay_from_before_the_deletion_converges() {
        let store = ReadStore::open(None).unwrap();
        let journal = [
            created(10, None),
            created(20, Some(10)),
            Event::ProcessInstanceCompleted { instance_key: 20 },
            Event::ProcessInstanceTerminated { instance_key: 10 },
            Event::ProcessInstanceHistoryDeleted { instance_key: 10 },
        ];
        let refs: Vec<&Event> = journal.iter().collect();
        store.export(&refs).unwrap();
        store.export(&refs).unwrap();
        for k in [10, 20] {
            assert_eq!(total_rows(&store, k), 0, "{k} resurrected by replay");
        }
    }

    /// #1948 reseed resurrection guard: the engine apply of the deletion event
    /// removes the ended instance from engine state, so the snapshot-gap
    /// recovery's `seed_from_engine_state` (which reseeds from that state after
    /// the deletion event is compacted away) cannot bring it back.
    #[test]
    fn reseed_from_engine_state_after_deletion_does_not_resurrect() {
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        let ev = engine.apply_command(Command::create_instance("p")).unwrap();
        let key = ev.iter().find_map(|e| e.instance_key()).unwrap();
        engine.apply_command(Command::cancel_instance(key)).unwrap();
        // Control: before the deletion, the terminal shell reseeds.
        let before = ReadStore::open(None).unwrap();
        before.seed_from_engine_state(engine.state()).unwrap();
        assert!(before.process_instance(key).is_some(), "shell not reseeded");
        engine
            .apply_command(Command::DeleteProcessInstanceHistory { instance_key: key })
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        store.seed_from_engine_state(engine.state()).unwrap();
        assert_eq!(
            total_rows(&store, key),
            0,
            "reseed resurrected deleted history"
        );
    }
}

/// #2006 (#1963 slice iv): an event-based gateway owns its subscriptions, so
/// the read model reports the GATEWAY's element instance key on every wait
/// the gateway opens (message, timer and signal), with the target catch
/// element id — Zeebe's `PROCESS_MESSAGE_SUBSCRIPTION` records carry the
/// gateway's `elementInstanceKey`. Driven end to end through a real engine,
/// on both read-model paths (event projection and snapshot reseed).
#[cfg(test)]
mod event_gateway_subscription_tests {
    use std::collections::BTreeMap;

    use nanobpmn_engine_core::{Command, Engine, Event, Key, ProcessBuilder, Value};

    use super::{EventWaitType, ReadStore};

    fn deploy_and_start(engine: &mut Engine, journal: &mut Vec<Event>) -> (Key, Key) {
        let def = ProcessBuilder::new("evt")
            .start_event("start")
            .event_based_gateway("gw")
            .message_intermediate_catch_event("onMsg", "M1", "=key")
            .timer_intermediate_catch_event("onTimer", 60_000)
            .signal_intermediate_catch_event("onSig", "S1")
            // Park after the winning catch so the instance stays active:
            // `ProcessInstanceCompleted` wipes every wait table for the
            // instance, which would mask a missing per-subscription cleanup.
            .service_task("park", "park")
            .end_event("end")
            .connect("start", "gw")
            .connect("gw", "onMsg")
            .connect("gw", "onTimer")
            .connect("gw", "onSig")
            .connect("onMsg", "park")
            .connect("onTimer", "park")
            .connect("onSig", "park")
            .connect("park", "end")
            .build()
            .unwrap();
        journal.extend(
            engine
                .apply_command_at(Command::DeployProcess(def), 1_000)
                .unwrap(),
        );
        let vars = BTreeMap::from([("key".to_string(), Value::Str("k1".into()))]);
        let created = engine
            .apply_command_at(Command::create_instance_with("evt", vars), 2_000)
            .unwrap();
        let inst = created.iter().find_map(Event::instance_key).unwrap();
        let gw = created
            .iter()
            .find_map(|e| match e {
                Event::ElementActivated {
                    element_instance_key,
                    element_id,
                    ..
                } if element_id == "gw" => Some(*element_instance_key),
                _ => None,
            })
            .unwrap();
        journal.extend(created);
        (inst, gw)
    }

    fn project(journal: &[Event]) -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        let refs: Vec<&Event> = journal.iter().collect();
        store.export(&refs).unwrap();
        store
    }

    /// The instance must still be running (parked on `park`), so empty wait
    /// tables prove per-subscription cleanup rather than completion's wipe.
    fn assert_still_active(store: &ReadStore, inst: Key) {
        let pi = store.process_instance(inst).expect("instance projected");
        assert_eq!(
            pi.state,
            super::ProcessInstanceState::Active,
            "instance must not have completed"
        );
    }

    fn assert_gateway_owned(store: &ReadStore, inst: Key, gw: Key, path: &str) {
        let subs = store.message_subscriptions();
        assert_eq!(subs.len(), 1, "{path}: one message wait");
        assert_eq!(subs[0].instance_key, inst);
        assert_eq!(subs[0].element_instance_key, gw, "{path}: gateway-owned");
        assert_eq!(subs[0].element_id, "onMsg", "{path}: tagged with catch id");
        let mut waits = store.event_waits();
        waits.sort_by(|a, b| a.element_id.cmp(&b.element_id));
        assert_eq!(waits.len(), 2, "{path}: timer + signal waits");
        for w in &waits {
            assert_eq!(
                w.element_instance_key, gw,
                "{path}: {} gateway-owned",
                w.element_id
            );
        }
        assert_eq!(waits[0].element_id, "onSig");
        assert_eq!(waits[0].wait_type, EventWaitType::Signal);
        assert_eq!(waits[1].element_id, "onTimer");
        assert_eq!(waits[1].wait_type, EventWaitType::Timer);
    }

    #[test]
    fn gateway_owned_waits_report_the_gateway_element_instance_key() {
        let mut engine = Engine::new();
        let mut journal = Vec::new();
        let (inst, gw) = deploy_and_start(&mut engine, &mut journal);

        assert_gateway_owned(&project(&journal), inst, gw, "projected");
        let seeded = ReadStore::open(None).unwrap();
        seeded.export(&[&journal[0]]).unwrap();
        seeded.seed_from_engine_state(engine.state()).unwrap();
        assert_gateway_owned(&seeded, inst, gw, "reseeded");
    }

    #[test]
    fn correlating_a_gateway_owned_message_records_the_gateway_key_and_clears_all_waits() {
        let mut engine = Engine::new();
        let mut journal = Vec::new();
        let (inst, gw) = deploy_and_start(&mut engine, &mut journal);
        journal.extend(
            engine
                .apply_command_at(Command::correlate_message("M1", "k1"), 3_000)
                .unwrap(),
        );
        let store = project(&journal);
        assert_still_active(&store, inst);
        assert!(store.message_subscriptions().is_empty());
        assert!(store.event_waits().is_empty(), "loser waits deleted");
        let corr = store.correlated_message_subscriptions();
        assert_eq!(corr.len(), 1);
        assert_eq!(corr[0].instance_key, inst);
        assert_eq!(corr[0].element_instance_key, gw);
        assert_eq!(corr[0].element_id, "onMsg");
    }

    #[test]
    fn firing_a_gateway_owned_timer_or_signal_clears_every_wait() {
        for trigger in [
            Command::TriggerTimers { now: 70_000 },
            Command::BroadcastSignal {
                signal_key: None,
                signal_name: "S1".into(),
                variables: BTreeMap::new(),
            },
        ] {
            let mut engine = Engine::new();
            let mut journal = Vec::new();
            let (inst, _) = deploy_and_start(&mut engine, &mut journal);
            journal.extend(engine.apply_command_at(trigger, 70_000).unwrap());
            let store = project(&journal);
            assert_still_active(&store, inst);
            assert!(store.message_subscriptions().is_empty());
            assert!(store.event_waits().is_empty());
            assert!(store.correlated_message_subscriptions().is_empty());
        }
    }
}

/// #2186: the suspended-instance search (which the user-task `isSuspended`
/// filter reads) goes through its partial index, never a full scan. Pinned on
/// the query plan (deterministic, not wall-clock).
#[cfg(test)]
mod suspension_index_tests {
    #![allow(clippy::unwrap_used, reason = "test")]
    use super::{PROCESS_DEFINITION_BY_KEY_SQL, ReadStore, SUSPENDED_PROCESS_INSTANCES_SQL};

    /// The query plan SQLite chooses (binding `?1` when the SQL has one).
    fn plan(store: &ReadStore, sql: &str) -> String {
        let conn = store.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let args: Vec<i64> = if sql.contains("?1") {
            vec![1]
        } else {
            Vec::new()
        };
        let rows = stmt
            .query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))
            .unwrap();
        rows.map(Result::unwrap).collect::<Vec<_>>().join(" | ")
    }

    #[test]
    fn suspended_searches_use_partial_indexes() {
        let store = ReadStore::open(None).unwrap();
        let instances = plan(&store, SUSPENDED_PROCESS_INSTANCES_SQL);
        assert!(
            instances.contains("idx_process_instances_suspended"),
            "{instances}"
        );
        let by_key = plan(&store, PROCESS_DEFINITION_BY_KEY_SQL);
        assert!(!by_key.contains("SCAN pd"), "{by_key}");
    }
}

/// #2169: the read model only pre-selects rows; filtering belongs to the shared
/// search layer (`nanobpmn_search`), the one filter implementation. A
/// read-model-side REST filter type is a second implementation that drifts
/// from it, so the retired ones must not come back.
#[cfg(test)]
mod no_duplicate_filter_layer {
    #[test]
    fn read_model_carries_no_retired_search_filter_types() {
        let source = include_str!("store.rs");
        for retired in [
            "AgentInstanceFilter",
            "AgentHistoryFilter",
            "InstanceFilter",
            "AgentInstanceSortField",
            "AgentHistorySortField",
            "process_instances_page",
        ] {
            for decl in ["pub struct ", "pub enum ", "pub fn "] {
                let needle = format!("{decl}{retired}");
                assert_eq!(
                    source.matches(needle.as_str()).count(),
                    // This test's own `format!` builds the needle at run time,
                    // so the literal never appears in the source.
                    0,
                    "{needle} is back in the read model; filter through nanobpmn_search instead"
                );
            }
        }
    }

    /// #2284: a partition-log install can journal an OLDER DMN version after a
    /// newer one. The latest-by-id DRG and decision rows must not regress.
    #[test]
    fn late_older_dmn_install_never_regresses_latest_rows() {
        use nanobpmn_engine_core::Event as E;
        use nanobpmn_engine_core::dmn::DecisionRequirementsGraph;

        use crate::ReadStore;
        let store = ReadStore::open(None).unwrap();
        let drg = |name: &str| DecisionRequirementsGraph {
            id: "drg".to_string(),
            name: name.to_string(),
            namespace: String::new(),
            decisions: Vec::new(),
            xml: String::new(),
        };
        let deploy = |drg_key: u64, dec_key: u64, version: i32, name: &str| {
            vec![
                E::DecisionRequirementsDeployed {
                    deployment_key: drg_key,
                    decision_requirements_key: drg_key,
                    version,
                    drg: drg(name),
                },
                E::DecisionDeployed {
                    deployment_key: drg_key,
                    decision_requirements_key: drg_key,
                    decision_key: dec_key,
                    decision_id: "d".to_string(),
                    decision_name: name.to_string(),
                    version,
                },
            ]
        };
        let v2 = deploy(20, 21, 2, "v2");
        let v1 = deploy(10, 11, 1, "v1");
        store.export(&v2.iter().collect::<Vec<_>>()).unwrap();
        store.export(&v1.iter().collect::<Vec<_>>()).unwrap();
        let drgs = store.decision_requirements();
        assert_eq!(drgs.len(), 1);
        assert_eq!(drgs[0].version, 2);
        let decs = store.decision_definitions();
        assert_eq!(decs.len(), 1);
        assert_eq!(decs[0].version, 2);
        assert_eq!(decs[0].decision_key, 21);
        assert_eq!(decs[0].decision_requirements_version, 2);
        // A same-version re-install (idempotent) still lands.
        store.export(&v2.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(store.decision_definitions()[0].version, 2);
    }

    /// #2284 round 8: a decision whose owning DRG version arrives AFTER a newer
    /// version replaced the latest-only DRG row still resolves its owner —
    /// both on its first arrival and when reconciliation moves an existing
    /// decision to a previously missed intermediate DRG key.
    #[test]
    fn late_drg_versions_keep_decision_owner_metadata() {
        use nanobpmn_engine_core::Event as E;
        use nanobpmn_engine_core::dmn::DecisionRequirementsGraph;

        use crate::ReadStore;
        let drg_v = |key: u64, version: i32, name: &str| E::DecisionRequirementsDeployed {
            deployment_key: key,
            decision_requirements_key: key,
            version,
            drg: DecisionRequirementsGraph {
                id: "drg".to_string(),
                name: name.to_string(),
                namespace: String::new(),
                decisions: Vec::new(),
                xml: String::new(),
            },
        };
        let dec = |id: &str, drg_key: u64, key: u64, version: i32| E::DecisionDeployed {
            deployment_key: drg_key,
            decision_requirements_key: drg_key,
            decision_key: key,
            decision_id: id.to_string(),
            decision_name: id.to_string(),
            version,
        };

        // First arrival: v2 (without A) lands before v1 (with A).
        let store = ReadStore::open(None).unwrap();
        let v2 = [drg_v(20, 2, "v2")];
        let v1 = [drg_v(10, 1, "v1"), dec("a", 10, 11, 1)];
        store.export(&v2.iter().collect::<Vec<_>>()).unwrap();
        store.export(&v1.iter().collect::<Vec<_>>()).unwrap();
        let decs = store.decision_definitions();
        assert_eq!(decs.len(), 1);
        assert_eq!(decs[0].decision_requirements_key, 10);
        assert_eq!(decs[0].decision_requirements_id, "drg");
        assert_eq!(decs[0].decision_requirements_name, "v1");
        assert_eq!(decs[0].decision_requirements_version, 1);
        // The latest DRG row is still v2.
        assert_eq!(store.decision_requirements()[0].version, 2);

        // Missed intermediate: B v1 (DRG v1) and DRG v3 (without B) are
        // known; reconciliation then delivers DRG v2 holding B v2.
        let store = ReadStore::open(None).unwrap();
        let first = [drg_v(10, 1, "v1"), dec("b", 10, 11, 1)];
        let latest = [drg_v(30, 3, "v3")];
        let missed = [drg_v(20, 2, "v2"), dec("b", 20, 21, 2)];
        store.export(&first.iter().collect::<Vec<_>>()).unwrap();
        store.export(&latest.iter().collect::<Vec<_>>()).unwrap();
        store.export(&missed.iter().collect::<Vec<_>>()).unwrap();
        let decs = store.decision_definitions();
        assert_eq!(decs.len(), 1);
        assert_eq!(decs[0].version, 2);
        assert_eq!(decs[0].decision_requirements_key, 20);
        assert_eq!(decs[0].decision_requirements_id, "drg");
        assert_eq!(decs[0].decision_requirements_name, "v2");
        assert_eq!(decs[0].decision_requirements_version, 2);
    }

    /// #2284: re-installing (reconciling) an older DRG version that holds a
    /// decision the newer DRG removed must keep that decision's DRG metadata,
    /// not blank it because the latest-only DRG row no longer has that key.
    #[test]
    fn reconciled_removed_decision_keeps_its_drg_metadata() {
        use nanobpmn_engine_core::Event as E;
        use nanobpmn_engine_core::dmn::DecisionRequirementsGraph;

        use crate::ReadStore;
        let store = ReadStore::open(None).unwrap();
        let drg_v = |key: u64, version: i32, name: &str| E::DecisionRequirementsDeployed {
            deployment_key: key,
            decision_requirements_key: key,
            version,
            drg: DecisionRequirementsGraph {
                id: "drg".to_string(),
                name: name.to_string(),
                namespace: String::new(),
                decisions: Vec::new(),
                xml: String::new(),
            },
        };
        let dec_a = E::DecisionDeployed {
            deployment_key: 10,
            decision_requirements_key: 10,
            decision_key: 11,
            decision_id: "a".to_string(),
            decision_name: "A".to_string(),
            version: 1,
        };
        let v1 = [drg_v(10, 1, "v1"), dec_a];
        let v2 = [drg_v(20, 2, "v2")];
        store.export(&v1.iter().collect::<Vec<_>>()).unwrap();
        store.export(&v2.iter().collect::<Vec<_>>()).unwrap();
        // Reconciliation re-installs v1 after v2.
        store.export(&v1.iter().collect::<Vec<_>>()).unwrap();
        let decs = store.decision_definitions();
        assert_eq!(decs.len(), 1);
        assert_eq!(decs[0].decision_requirements_key, 10);
        assert_eq!(decs[0].decision_requirements_id, "drg");
        assert_eq!(decs[0].decision_requirements_name, "v1");
        assert_eq!(decs[0].decision_requirements_version, 1);
    }
}
