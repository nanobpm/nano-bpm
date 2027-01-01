//! The `audit_logs` table (#2705): the SQL side of [`crate::audit_log`].
//!
//! A `SUCCESS` entry opens on the command's [`Event::CallerAttributed`] lead
//! record with `remaining` set to the number of records the command produced;
//! each following record merges its [`AuditFacts`] in (first wins) and counts
//! `remaining` down, so the entry closes exactly at the command boundary even
//! when a Raft batch flattens several commands into one export batch. A
//! `FAIL` entry is written whole by [`ReadStore::record_audit_rejection`].

use nanobpmn_engine_core::{CallerClaims, Command, Event, Key};
use rusqlite::{OptionalExtension, params};

use super::{CachedSql, OrCorrupt, ReadStore};
use crate::audit_log::{
    AUDIT_FAIL_KEY_BASE, AUDIT_LOG_MAX_ROWS, AuditDescriptor, AuditEntity, AuditFacts, AuditOwner,
    actor_of, audit_descriptor,
};

/// The tenant every Nano entry belongs to.
const DEFAULT_TENANT: &str = "<default>";

/// One projected audit-log entry (`AuditLogResult`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditLogRow {
    /// Shard-local key: the journal position of the command's lead record
    /// (`SUCCESS`), or a key at or above [`AUDIT_FAIL_KEY_BASE`] (`FAIL`).
    pub key: u64,
    pub operation_type: String,
    pub entity_type: String,
    pub category: String,
    pub result: String,
    pub actor_type: String,
    pub actor_id: Option<String>,
    pub tenant_id: String,
    pub timestamp_ms: u64,
    pub entity_key: Option<super::Key>,
    pub facts: AuditFacts,
}

const AUDIT_COLS: &str = "key, operation_type, entity_type, category, result, actor_type, \
     actor_id, tenant_id, timestamp_ms, process_instance_key, element_instance_key, \
     process_definition_key, process_definition_id, job_key, user_task_key, incident_key, \
     decision_requirements_key, decision_requirements_id, decision_definition_key, \
     decision_definition_id, decision_evaluation_key, deployment_key, resource_key, \
     entity_description";

/// The audit entries of the shard-local `keys` on `conn`, in `keys` order; a
/// key without an entry is skipped (#4311). Phase 2 of a query-layer read of
/// [`crate::query::resources::remaining::AUDIT_LOGS`].
pub fn fetch_audit_logs(
    conn: &rusqlite::Connection,
    keys: &[i64],
) -> rusqlite::Result<Vec<AuditLogRow>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {AUDIT_COLS} FROM audit_logs WHERE key = ?1"
    ))?;
    let mut out = Vec::with_capacity(keys.len());
    for &k in keys {
        if let Some(row) = stmt.query_row([k], map_audit).optional()? {
            out.push(row);
        }
    }
    Ok(out)
}

fn opt_key(r: &rusqlite::Row, i: usize) -> rusqlite::Result<Option<Key>> {
    Ok(r.get::<_, Option<i64>>(i)?.map(|k| k as Key))
}

fn map_audit(r: &rusqlite::Row) -> rusqlite::Result<AuditLogRow> {
    let entity_type: String = r.get(2)?;
    let facts = AuditFacts {
        process_instance_key: opt_key(r, 9)?,
        element_instance_key: opt_key(r, 10)?,
        process_definition_key: opt_key(r, 11)?,
        process_definition_id: r.get(12)?,
        job_key: opt_key(r, 13)?,
        user_task_key: opt_key(r, 14)?,
        incident_key: opt_key(r, 15)?,
        decision_requirements_key: opt_key(r, 16)?,
        decision_requirements_id: r.get(17)?,
        decision_definition_key: opt_key(r, 18)?,
        decision_definition_id: r.get(19)?,
        decision_evaluation_key: opt_key(r, 20)?,
        deployment_key: opt_key(r, 21)?,
        resource_key: opt_key(r, 22)?,
        entity_description: r.get(23)?,
    };
    let entity_key = entity_of(&entity_type).and_then(|e| facts.entity_key(e));
    Ok(AuditLogRow {
        key: r.get::<_, i64>(0)? as u64,
        operation_type: r.get(1)?,
        entity_type,
        category: r.get(3)?,
        result: r.get(4)?,
        actor_type: r.get(5)?,
        actor_id: r.get(6)?,
        tenant_id: r.get(7)?,
        timestamp_ms: r.get::<_, i64>(8)? as u64,
        entity_key,
        facts,
    })
}

/// The [`AuditEntity`] of a stored `entity_type` spelling.
fn entity_of(spelling: &str) -> Option<AuditEntity> {
    [
        AuditEntity::Decision,
        AuditEntity::Incident,
        AuditEntity::Job,
        AuditEntity::ProcessInstance,
        AuditEntity::Resource,
        AuditEntity::UserTask,
        AuditEntity::Variable,
    ]
    .into_iter()
    .find(|e| e.as_str() == spelling)
}

fn k(key: Option<Key>) -> Option<i64> {
    key.map(|k| k as i64)
}

/// Inserts a whole entry (`remaining` records still to merge). Returns whether
/// it is new: a record projected again keeps its entry.
#[allow(clippy::too_many_arguments)]
fn insert_entry(
    conn: &rusqlite::Connection,
    key: u64,
    d: AuditDescriptor,
    result: &str,
    caller: &CallerClaims,
    now_ms: u64,
    facts: &AuditFacts,
    remaining: u64,
) -> rusqlite::Result<bool> {
    let (actor_type, actor_id) = actor_of(caller);
    let inserted = conn.cexecute(
        "INSERT OR IGNORE INTO audit_logs (key, operation_type, entity_type, category, result, \
         actor_type, actor_id, tenant_id, timestamp_ms, process_instance_key, \
         element_instance_key, process_definition_key, process_definition_id, job_key, \
         user_task_key, incident_key, decision_requirements_key, decision_requirements_id, \
         decision_definition_key, decision_definition_id, decision_evaluation_key, \
         deployment_key, resource_key, entity_description, remaining) VALUES \
         (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, \
         ?19, ?20, ?21, ?22, ?23, ?24, ?25)",
        params![
            key as i64,
            d.operation.as_str(),
            d.entity.as_str(),
            d.category.as_str(),
            result,
            actor_type,
            actor_id,
            DEFAULT_TENANT,
            now_ms as i64,
            k(facts.process_instance_key),
            k(facts.element_instance_key),
            k(facts.process_definition_key),
            facts.process_definition_id,
            k(facts.job_key),
            k(facts.user_task_key),
            k(facts.incident_key),
            k(facts.decision_requirements_key),
            facts.decision_requirements_id,
            k(facts.decision_definition_key),
            facts.decision_definition_id,
            k(facts.decision_evaluation_key),
            k(facts.deployment_key),
            k(facts.resource_key),
            facts.entity_description,
            remaining as i64,
        ],
    )?;
    Ok(inserted > 0)
}

/// How often (in recorded entries, for journaled ones on average) a cap is
/// enforced: amortises its cost.
const CAP_EVERY: i64 = 256;

/// `meta` key: how many journaled entries this store recorded. Only
/// differences of it are used, so where a store started to count is irrelevant.
const JOURNALED_KEY: &str = "audit_journaled";
/// `meta` key: the count of older releases, which included rejected commands.
const LEGACY_COUNT_KEY: &str = "audit_inserts";
/// The `meta` key prefix of the marks [`cap_journaled`] leaves, followed by
/// the position; the value is the [`JOURNALED_KEY`] count there.
const MARK_PREFIX: &str = "audit_mark_";
/// Selects the marks; `` ` `` is the character after `_`.
const IS_MARK: &str = "k >= 'audit_mark_' AND k < 'audit_mark`'";

/// Increments the persisted, monotonic `meta` counter `name` and returns its
/// new value (1 on first use).
fn bump_counter(conn: &rusqlite::Connection, name: &str) -> rusqlite::Result<i64> {
    conn.query_row(
        "INSERT INTO meta (k, v) VALUES (?1, 1) \
         ON CONFLICT(k) DO UPDATE SET v = v + 1 RETURNING v",
        params![name],
        |r| r.get(0),
    )
}

/// Whether the entry at `position` gets a mark: one in [`CAP_EVERY`] does,
/// chosen by the position alone (the SplitMix64 finalizer), so that every node
/// marks the same entries wherever it started to count. Two nodes may run
/// different releases, so this function must not change.
fn is_marked(position: u64) -> bool {
    let mut z = position;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)).is_multiple_of(CAP_EVERY as u64)
}

fn set_mark(conn: &rusqlite::Connection, position: u64, count: i64) -> rusqlite::Result<()> {
    conn.cexecute(
        "INSERT OR REPLACE INTO meta (k, v) VALUES (?1, ?2)",
        params![format!("{MARK_PREFIX}{position}"), count],
    )?;
    Ok(())
}

/// Counts and marks the journaled entries below `before` that a store from an
/// older release already has, as a replay of the journal would have. Does
/// nothing in a store that counts them already. What such a store no longer
/// has it cannot count, so until it has recorded [`AUDIT_LOG_MAX_ROWS`] more
/// entries it may keep more of the old ones than a replay.
pub(super) fn adopt_journaled(conn: &rusqlite::Connection, before: u64) -> rusqlite::Result<()> {
    let adopted: bool = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM meta WHERE k = ?1) \
             AND NOT EXISTS (SELECT 1 FROM meta WHERE k = ?2)",
        )?
        .query_row(params![JOURNALED_KEY, LEGACY_COUNT_KEY], |r| r.get(0))?;
    if adopted {
        return Ok(());
    }
    conn.execute(
        &format!("DELETE FROM meta WHERE k = ?1 OR ({IS_MARK})"),
        params![LEGACY_COUNT_KEY],
    )?;
    let before = before.min(AUDIT_FAIL_KEY_BASE) as i64;
    let mut count = 0;
    let mut stmt = conn.prepare("SELECT key FROM audit_logs WHERE key < ?1 ORDER BY key")?;
    let mut rows = stmt.query(params![before])?;
    while let Some(row) = rows.next()? {
        count += 1;
        let position = row.get::<_, i64>(0)? as u64;
        if is_marked(position) {
            set_mark(conn, position, count)?;
        }
    }
    conn.execute(
        "INSERT OR REPLACE INTO meta (k, v) VALUES (?1, ?2)",
        params![JOURNALED_KEY, count],
    )?;
    Ok(())
}

/// [`adopt_journaled`] for the whole store, when it is opened: before a base
/// copy of it is taken, and before retention removes more of its entries.
pub(super) fn adopt_journaled_at_open(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    adopt_journaled(&tx, AUDIT_FAIL_KEY_BASE)?;
    tx.commit()
}

/// Counts the journaled entry just inserted at `position`, and at every marked
/// one ([`is_marked`]) drops the entries up to the latest mark that has at
/// least `cap` entries after it.
///
/// What it drops follows from the journal alone, so a standby that follows the
/// journal, or a store rebuilt from it, drops the same entries at the same
/// position (#4542). It must therefore not depend on the rows present: only the
/// serving node has the `FAIL` entries of rejected commands, and retention
/// removes entries on that node only. Nor may it depend on where a store
/// started to count, so the marks are chosen by position and only the
/// difference between two counts is used.
fn cap_journaled(conn: &rusqlite::Connection, position: u64, cap: i64) -> rusqlite::Result<()> {
    // Not the entry just inserted, which is counted below.
    adopt_journaled(conn, position)?;
    let n = bump_counter(conn, JOURNALED_KEY)?;
    if !is_marked(position) {
        return Ok(());
    }
    set_mark(conn, position, n)?;
    let old: Option<i64> = conn.query_row(
        &format!(
            "SELECT MAX(CAST(substr(k, {}) AS INTEGER)) FROM meta WHERE {IS_MARK} AND v <= ?1",
            MARK_PREFIX.len() + 1
        ),
        params![n - cap],
        |r| r.get(0),
    )?;
    if let Some(old) = old {
        conn.cexecute("DELETE FROM audit_logs WHERE key <= ?1", params![old])?;
        conn.cexecute(
            &format!("DELETE FROM meta WHERE {IS_MARK} AND v <= ?1"),
            params![n - cap],
        )?;
    }
    Ok(())
}

/// Every [`CAP_EVERY`] rejections, drops the entries of those older than the
/// last `cap`; `seq` counts them. Never touches a journaled entry.
fn cap_rejected(conn: &rusqlite::Connection, seq: i64, cap: i64) -> rusqlite::Result<()> {
    if seq % CAP_EVERY == 0 {
        let base = AUDIT_FAIL_KEY_BASE as i64;
        conn.cexecute(
            "DELETE FROM audit_logs WHERE key >= ?1 AND key < ?2",
            params![base, base.saturating_add(seq.saturating_sub(cap))],
        )?;
    }
    Ok(())
}

/// Fills an entry's instance-scoped metadata from the owning `user_tasks`
/// row when the entry names a user task: an ordinary assignment, unassignment
/// or update journals only records that carry no definition metadata, so
/// without this the entry would drop out of definition-filtered queries.
/// Only fills absent values (`COALESCE`), never overwrites recorded ones.
fn enrich_from_user_task(conn: &rusqlite::Connection, key: i64) -> rusqlite::Result<()> {
    enrich_from_owner_rows(conn, OwnerTable::UserTask, "main", ENTRY_SELECTOR, key)
}

/// The owner row an entry inherits instance-scoped metadata from: a user task
/// or a job, both of which carry the element instance and definition (#3080).
#[derive(Clone, Copy)]
enum OwnerTable {
    UserTask,
    Job,
}

impl OwnerTable {
    /// The owner table and the audit column naming its key.
    fn names(self) -> (&'static str, &'static str) {
        match self {
            OwnerTable::UserTask => ("user_tasks", "user_task_key"),
            OwnerTable::Job => ("jobs", "job_key"),
        }
    }
}

/// Selects the one completed entry `?1`.
const ENTRY_SELECTOR: &str = "key = ?1 AND remaining = 0";

/// Fills absent instance, element-instance and definition metadata of the
/// entries `selector` picks (`?1` bound to `arg`) from the `owner` row (in
/// `schema`: `main`, or the attached `terminal_archive`) their owner key
/// names. The one owner-enrichment implementation: an entry completed or
/// rejected while the owner row exists ([`ENTRY_SELECTOR`]), a `FAIL` entry
/// recorded before its owner was exported (backfilled on the owner's
/// creation), and one whose owner is already archived all go through it
/// (#3080). A recorded definition that disagrees with the owner's is kept,
/// and no definition metadata is filled then, so the key and id filters
/// never disagree; the instance and element-instance keys are still filled.
/// An entry whose recorded instance is not the owner's (a parent's `CREATE`
/// naming a user task its call-activity child started) is never enriched from
/// that owner: its element instance belongs to another instance.
fn enrich_from_owner_rows(
    conn: &rusqlite::Connection,
    owner: OwnerTable,
    schema: &str,
    selector: &str,
    arg: i64,
) -> rusqlite::Result<()> {
    let (table, col) = owner.names();
    enrich_from_owner_table(conn, table, col, schema, selector, arg)?;
    // A job archived to `jobs_cold` (#3979) is still the entry's owner:
    // moving it must not change what later entries inherit.
    if matches!(owner, OwnerTable::Job) && schema == "main" {
        enrich_from_owner_table(conn, "jobs_cold", col, schema, selector, arg)?;
    }
    Ok(())
}

/// [`enrich_from_owner_rows`] against one owner `table`.
fn enrich_from_owner_table(
    conn: &rusqlite::Connection,
    table: &str,
    col: &str,
    schema: &str,
    selector: &str,
    arg: i64,
) -> rusqlite::Result<()> {
    // #4520: a first capture copies an instance's rows before the instance, so
    // until then the archive may hold rows of a history that was discarded.
    // Only an archive has such rows, and `main` is asked on every job event.
    let published = if schema == "main" {
        String::new()
    } else {
        super::capture_incomplete_filter(conn, schema, "o.instance_key")?
    };
    let row = format!("FROM {schema}.{table} o WHERE o.key = main.audit_logs.{col}{published}");
    // Instance and element-instance keys survive a migration unchanged, so
    // they are filled regardless of definition agreement: a rejection
    // recorded after a migration whose export still trails names the target
    // definition while the owner row names the source, and gating these keys
    // on that would leave the entry unsearchable by exact key for good.
    conn.cexecute(
        &format!(
            "UPDATE main.audit_logs SET \
             process_instance_key = COALESCE(process_instance_key, (SELECT o.instance_key {row})), \
             element_instance_key = COALESCE(element_instance_key, \
               (SELECT o.element_instance_key {row})) \
             WHERE {selector} AND {col} IS NOT NULL \
             AND EXISTS (SELECT 1 {row}) \
             AND (process_instance_key IS NULL OR process_instance_key = \
               (SELECT o.instance_key {row}))"
        ),
        params![arg],
    )?;
    conn.cexecute(
        &format!(
            "UPDATE main.audit_logs SET \
             process_definition_key = COALESCE(process_definition_key, \
               (SELECT CAST(o.process_definition_key AS INTEGER) {row})), \
             process_definition_id = COALESCE(process_definition_id, \
               (SELECT o.process_definition_id {row})) \
             WHERE {selector} AND {col} IS NOT NULL \
             AND EXISTS (SELECT 1 {row}) \
             AND (process_instance_key IS NULL OR process_instance_key = \
               (SELECT o.instance_key {row})) \
             AND (process_definition_key IS NULL OR process_definition_key = \
               (SELECT CAST(o.process_definition_key AS INTEGER) {row}))"
        ),
        params![arg],
    )?;
    Ok(())
}

/// Fills an entry's process-definition metadata from the owning
/// `process_instances` row when the entry names a process instance (#2815):
/// a cancel, suspension, variable update, incident resolution or job update
/// journals records that name the instance but not its definition, and
/// Camunda 8.9 records `processDefinitionKey`/`Id` on those entries (its
/// transformers copy them from the record value), so the definition filters of
/// `searchAuditLogs` find them. Only fills absent values (`COALESCE`), never
/// overwrites recorded ones.
///
/// Runs only once the entry is complete (`remaining = 0`): a command such as a
/// migration journals records naming the *old* definition before the record
/// naming the new one, so enriching mid-command would pin the wrong
/// definition. A definition id is first resolved from an already-recorded
/// definition key, and the instance row is consulted only when it agrees with
/// that key, so the key and id filters never disagree.
fn enrich_from_process_instance(conn: &rusqlite::Connection, key: i64) -> rusqlite::Result<()> {
    enrich_from_instances_in(conn, "main", key)
}

/// [`enrich_from_process_instance`] over the `process_instances` table of
/// `schema` (`main`, or the attached `terminal_archive`: an instance pruned
/// from the live store keeps its definition only there, #2815).
fn enrich_from_instances_in(
    conn: &rusqlite::Connection,
    schema: &str,
    key: i64,
) -> rusqlite::Result<()> {
    conn.cexecute(
        "UPDATE main.audit_logs SET process_definition_id = \
           (SELECT process_id FROM process_definitions \
            WHERE process_definitions.key = audit_logs.process_definition_key) \
         WHERE key = ?1 AND remaining = 0 AND process_definition_id IS NULL \
         AND process_definition_key IS NOT NULL",
        params![key],
    )?;
    conn.cexecute(
        &format!(
            "UPDATE main.audit_logs SET \
         process_definition_key = COALESCE(process_definition_key, \
           (SELECT CAST(process_definition_key AS INTEGER) FROM {schema}.process_instances \
            WHERE process_instances.key = audit_logs.process_instance_key)), \
         process_definition_id = COALESCE(process_definition_id, \
           (SELECT process_definition_id FROM {schema}.process_instances \
            WHERE process_instances.key = audit_logs.process_instance_key)) \
         WHERE key = ?1 AND remaining = 0 AND process_instance_key IS NOT NULL \
         AND (process_definition_key IS NULL OR process_definition_key = \
           (SELECT CAST(process_definition_key AS INTEGER) FROM {schema}.process_instances \
            WHERE process_instances.key = audit_logs.process_instance_key))"
        ),
        params![key],
    )?;
    Ok(())
}

/// Fills the definition key and id of every `FAIL` entry naming instance
/// `instance_key` that lacks them, from its (just exported) instance row.
fn backfill_fail_entries_of_instance(
    conn: &rusqlite::Connection,
    instance_key: Key,
) -> rusqlite::Result<()> {
    conn.cexecute(
        "UPDATE audit_logs SET \
         process_definition_key = (SELECT CAST(process_definition_key AS INTEGER) \
           FROM process_instances WHERE process_instances.key = audit_logs.process_instance_key), \
         process_definition_id = (SELECT process_definition_id FROM process_instances \
           WHERE process_instances.key = audit_logs.process_instance_key) \
         WHERE process_instance_key = ?1 AND result = 'FAIL' \
         AND process_definition_key IS NULL AND process_definition_id IS NULL \
         AND EXISTS (SELECT 1 FROM process_instances \
           WHERE process_instances.key = audit_logs.process_instance_key)",
        params![instance_key as i64],
    )?;
    Ok(())
}

/// Back-fills every `FAIL` entry from the owner and instance rows present
/// now, through the same enrichment the per-event backfills use. Run after a
/// state seed or reconciliation (#3080): those write task, job and instance
/// rows without their creation events, so the event-driven backfills in
/// [`project_audit`] never fire for a rejection recorded before the owner
/// was exported.
pub(super) fn backfill_all_fail_entries(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    backfill_all_fail_entries_from(conn, "main")
}

/// [`backfill_all_fail_entries`] against the owner and instance rows of the
/// attached database `schema` (`main`, or `terminal_archive` for owners of
/// archived instances). Definitions always resolve from `main`.
pub(super) fn backfill_all_fail_entries_from(
    conn: &rusqlite::Connection,
    schema: &str,
) -> rusqlite::Result<()> {
    const ALL_FAIL: &str = "result = 'FAIL' AND ?1 = ?1";
    enrich_from_owner_rows(conn, OwnerTable::UserTask, schema, ALL_FAIL, 0)?;
    enrich_from_owner_rows(conn, OwnerTable::Job, schema, ALL_FAIL, 0)?;
    conn.cexecute(
        &format!(
            "UPDATE main.audit_logs SET \
         process_definition_key = (SELECT CAST(process_definition_key AS INTEGER) \
           FROM {schema}.process_instances WHERE process_instances.key = audit_logs.process_instance_key), \
         process_definition_id = (SELECT process_definition_id FROM {schema}.process_instances \
           WHERE process_instances.key = audit_logs.process_instance_key) \
         WHERE result = 'FAIL' AND process_instance_key IS NOT NULL \
         AND process_definition_key IS NULL AND process_definition_id IS NULL \
         AND EXISTS (SELECT 1 FROM {schema}.process_instances \
           WHERE process_instances.key = audit_logs.process_instance_key)"
        ),
        [],
    )?;
    conn.cexecute(
        "UPDATE main.audit_logs SET process_definition_id = \
           (SELECT process_id FROM main.process_definitions \
            WHERE process_definitions.key = audit_logs.process_definition_key) \
         WHERE result = 'FAIL' AND process_definition_id IS NULL \
         AND process_definition_key IS NOT NULL \
         AND EXISTS (SELECT 1 FROM main.process_definitions \
           WHERE process_definitions.key = audit_logs.process_definition_key)",
        [],
    )?;
    Ok(())
}

/// Stashes the audit trail before a destructive schema rebuild (#2705):
/// audit entries are facts no engine snapshot carries, so a rebuild that is
/// not followed by a full journal replay (`keep_success`) keeps every entry,
/// and any rebuild keeps the `FAIL` entries, which no journal records. The
/// FAIL-key counter always rides along so a FAIL key is never reused. The
/// journaled-entry counter and the cap marks ride along only with their
/// entries (`keep_success`): a full replay counts and marks them itself.
/// Copied into a TEMP table, which the user-table drop does not touch.
pub(super) fn stash_audit(conn: &rusqlite::Connection, keep_success: bool) -> rusqlite::Result<()> {
    conn.execute_batch(
        "DROP TABLE IF EXISTS temp.audit_keep; DROP TABLE IF EXISTS temp.audit_meta_keep;",
    )?;
    let filter = if keep_success { "" } else { " WHERE key >= ?1" };
    conn.execute(
        &format!("CREATE TEMP TABLE audit_keep AS SELECT * FROM main.audit_logs{filter}"),
        if keep_success {
            params![]
        } else {
            params![AUDIT_FAIL_KEY_BASE as i64]
        },
    )?;
    // An old mark would make a replay drop entries too early.
    let journaled = if keep_success {
        format!(" OR k IN ('{JOURNALED_KEY}', '{LEGACY_COUNT_KEY}') OR ({IS_MARK})")
    } else {
        String::new()
    };
    conn.execute_batch(&format!(
        "CREATE TEMP TABLE audit_meta_keep AS SELECT k, v FROM main.meta \
         WHERE k = 'audit_fail_seq'{journaled}"
    ))?;
    Ok(())
}

/// Restores what [`stash_audit`] kept into the rebuilt schema, minus the
/// entries of instances whose history was deleted (their tombstones are
/// restored first). A history deletion's own `DELETE PROCESS_INSTANCE`
/// entry outlives the purge it records, so it is kept. An entry still
/// collecting records is closed.
pub(super) fn restore_audit(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "INSERT OR IGNORE INTO main.audit_logs SELECT * FROM temp.audit_keep \
         WHERE process_instance_key IS NULL \
           OR (operation_type = 'DELETE' AND entity_type = 'PROCESS_INSTANCE') \
           OR process_instance_key NOT IN (SELECT key FROM main.deleted_process_instances); \
         UPDATE main.audit_logs SET remaining = 0 WHERE remaining > 0; \
         INSERT INTO main.meta (k, v) SELECT k, v FROM temp.audit_meta_keep WHERE true \
           ON CONFLICT(k) DO UPDATE SET v = excluded.v; \
         DROP TABLE temp.audit_keep; DROP TABLE temp.audit_meta_keep;",
    )
}

/// Captures audit metadata a history retraction destroys: deleting instance
/// `instance_key`'s history removes the instance row the open
/// `DELETE PROCESS_INSTANCE` entry would take its definition from (#2815), so
/// the definition is copied onto the open entry first. Called by the one
/// retraction implementation, so every path (in-memory projection and the
/// archive-aware export, which retracts before projecting) captures it.
pub(super) fn capture_deleted_instance_definition(
    conn: &rusqlite::Connection,
    archived: bool,
    instance_key: Key,
) -> rusqlite::Result<()> {
    // An ended instance may already be evicted to the attached terminal
    // archive, so its definition is resolved over both stores when attached.
    let source = if archived {
        "(SELECT process_definition_key, process_definition_id FROM main.process_instances \
           WHERE key = ?1 \
         UNION ALL SELECT process_definition_key, process_definition_id \
           FROM terminal_archive.process_instances WHERE key = ?1)"
    } else {
        "(SELECT process_definition_key, process_definition_id FROM main.process_instances \
           WHERE key = ?1)"
    };
    // Only the open `DELETE PROCESS_INSTANCE` entry for this instance is
    // filled: an unrelated open entry must never inherit this definition.
    conn.cexecute(
        &format!(
            "UPDATE main.audit_logs SET \
             process_definition_key = COALESCE(process_definition_key, \
               (SELECT CAST(process_definition_key AS INTEGER) FROM {source} \
                WHERE process_definition_key IS NOT NULL LIMIT 1)), \
             process_definition_id = COALESCE(process_definition_id, \
               (SELECT process_definition_id FROM {source} \
                WHERE process_definition_id IS NOT NULL LIMIT 1)) \
             WHERE remaining > 0 AND operation_type = 'DELETE' \
             AND entity_type = 'PROCESS_INSTANCE' \
             AND (process_instance_key IS NULL OR process_instance_key = ?1)"
        ),
        params![instance_key as i64],
    )?;
    Ok(())
}

/// Fills the definition id of every `FAIL` entry that names definition
/// `definition_key` but lacks its id: a command refused before its target
/// deployment was exported (a migration) names only the key (#2815).
fn backfill_fail_entries_of_definition(
    conn: &rusqlite::Connection,
    definition_key: Key,
    definition_id: &str,
) -> rusqlite::Result<()> {
    conn.cexecute(
        "UPDATE audit_logs SET process_definition_id = ?2 \
         WHERE result = 'FAIL' AND process_definition_key = ?1 \
         AND process_definition_id IS NULL",
        params![definition_key as i64, definition_id],
    )?;
    Ok(())
}

/// The audit-log projection of one journal record at `position`.
pub(super) fn project_audit(
    tx: &rusqlite::Transaction,
    event: &Event,
    position: u64,
    now_ms: u64,
) -> rusqlite::Result<()> {
    if let Event::CallerAttributed {
        command,
        caller,
        records,
    } = event
    {
        // A new command ends any entry still open (a truncated command).
        tx.cexecute(
            "UPDATE audit_logs SET remaining = 0 WHERE remaining > 0",
            [],
        )?;
        if let Some(d) = audit_descriptor(command)
            && *records > 0
        {
            let inserted = insert_entry(
                tx,
                position,
                d,
                "SUCCESS",
                caller,
                now_ms,
                &AuditFacts::default(),
                *records,
            )?;
            if inserted {
                cap_journaled(tx, position, AUDIT_LOG_MAX_ROWS)?;
            }
        }
        return Ok(());
    }
    // A FAIL entry recorded before this instance's creation was exported
    // (the read model trails the engine) has no definition metadata yet:
    // back-fill it now that the instance row exists, since a completed entry
    // is not enriched again otherwise.
    if let Event::ProcessInstanceCreated { instance_key, .. } = event {
        backfill_fail_entries_of_instance(tx, *instance_key)?;
    }
    // Likewise a FAIL entry naming a user task or job not yet exported lacks
    // its element instance and definition until the owner row exists (#3080).
    let owner_created = match event {
        Event::UserTaskCreated { user_task_key, .. } => {
            Some((OwnerTable::UserTask, *user_task_key))
        }
        Event::JobCreated { job_key, .. }
        | Event::ExecutionListenerJobCreated { job_key, .. }
        | Event::TaskListenerJobCreated { job_key, .. } => Some((OwnerTable::Job, *job_key)),
        _ => None,
    };
    if let Some((owner, owner_key)) = owner_created {
        let (_, col) = owner.names();
        enrich_from_owner_rows(
            tx,
            owner,
            "main",
            &format!("result = 'FAIL' AND {col} = ?1"),
            owner_key as i64,
        )?;
    }
    if let Event::ProcessDeployed {
        process_definition_key,
        process,
        ..
    } = event
    {
        backfill_fail_entries_of_definition(tx, *process_definition_key, &process.id)?;
    }
    let open: Option<i64> = tx
        .prepare_cached("SELECT key FROM audit_logs WHERE remaining > 0 LIMIT 1")?
        .query_row([], |r| r.get(0))
        .optional()?;
    let Some(key) = open else {
        return Ok(());
    };
    let f = AuditFacts::of_event(event);
    // Instance-scoped metadata (definition, element instance) is taken only
    // from records of the audited instance: a command on a parent can create
    // a child (a call activity), whose records name the child's definition.
    let owning = match f.process_instance_key {
        None => true,
        Some(pik) => tx
            .prepare_cached("SELECT process_instance_key FROM audit_logs WHERE key = ?1")?
            .query_row(params![key], |r| r.get::<_, Option<i64>>(0))?
            .is_none_or(|own| own == pik as i64),
    };
    tx.cexecute(
        "UPDATE audit_logs SET remaining = remaining - 1, \
         process_instance_key = COALESCE(process_instance_key, ?2), \
         element_instance_key = CASE WHEN ?17 THEN COALESCE(element_instance_key, ?3) \
         ELSE element_instance_key END, \
         process_definition_key = CASE WHEN ?17 THEN COALESCE(process_definition_key, ?4) \
         ELSE process_definition_key END, \
         process_definition_id = CASE WHEN ?17 THEN COALESCE(process_definition_id, ?5) \
         ELSE process_definition_id END, \
         job_key = COALESCE(job_key, ?6), \
         user_task_key = COALESCE(user_task_key, ?7), \
         incident_key = COALESCE(incident_key, ?8), \
         decision_requirements_key = COALESCE(decision_requirements_key, ?9), \
         decision_requirements_id = COALESCE(decision_requirements_id, ?10), \
         decision_definition_key = COALESCE(decision_definition_key, ?11), \
         decision_definition_id = COALESCE(decision_definition_id, ?12), \
         decision_evaluation_key = COALESCE(decision_evaluation_key, ?13), \
         deployment_key = COALESCE(deployment_key, ?14), \
         resource_key = COALESCE(resource_key, ?15), \
         entity_description = COALESCE(entity_description, ?16), \
         result = CASE WHEN ?18 THEN 'FAIL' ELSE result END \
         WHERE key = ?1",
        params![
            key,
            k(f.process_instance_key),
            k(f.element_instance_key),
            k(f.process_definition_key),
            f.process_definition_id,
            k(f.job_key),
            k(f.user_task_key),
            k(f.incident_key),
            k(f.decision_requirements_key),
            f.decision_requirements_id,
            k(f.decision_definition_key),
            f.decision_definition_id,
            k(f.decision_evaluation_key),
            k(f.deployment_key),
            k(f.resource_key),
            f.entity_description,
            owning,
            AuditFacts::fails_command(event),
        ],
    )?;
    enrich_from_user_task(tx, key)?;
    enrich_from_owner_rows(tx, OwnerTable::Job, "main", ENTRY_SELECTOR, key)?;
    enrich_from_process_instance(tx, key)?;
    Ok(())
}

impl ReadStore {
    /// Records the `FAIL` entry of a command the engine rejected (#2705):
    /// a rejection journals no record, so the entry is built from the
    /// command. Returns `false` (and writes nothing) for a command that is not
    /// audited. `owning_instance` is the instance owning the command's keyed
    /// target ([`nanobpmn_engine_core::Engine::command_target_instance`]).
    /// Best-effort: a write failure is logged, never surfaced to the
    /// rejected command's caller.
    pub fn record_audit_rejection(
        &self,
        command: &Command,
        caller: &CallerClaims,
        owning_instance: Option<super::Key>,
        now_ms: u64,
    ) -> bool {
        self.record_audit_failure(
            command.kind(),
            AuditFacts::of_command(command),
            caller,
            owning_instance.map(AuditOwner::instance),
            now_ms,
        )
    }

    /// [`record_audit_rejection`](Self::record_audit_rejection) with the
    /// owning instance's definition resolved from ENGINE state at rejection
    /// time (#2815). The read model trails the engine, so its
    /// `process_instances` row may not exist yet, may already be deleted, or
    /// may still name a pre-migration definition; the engine's answer is the
    /// authoritative one and is recorded on the entry, so later enrichment
    /// (which only fills absent values) can never replace it.
    pub fn record_audit_rejection_owned(
        &self,
        command: &Command,
        caller: &CallerClaims,
        owner: Option<AuditOwner>,
        now_ms: u64,
    ) -> bool {
        self.record_audit_failure(
            command.kind(),
            AuditFacts::of_command(command),
            caller,
            owner,
            now_ms,
        )
    }

    /// Records a `FAIL` entry for a command of kind `command_kind`
    /// ([`Command::kind`]) refused with the keys `facts`. The one `FAIL`
    /// sink: [`record_audit_rejection`](Self::record_audit_rejection) feeds it
    /// an engine rejection, and the gateway feeds it a command it refused
    /// before the engine saw it (for example a deployment whose resources do
    /// not parse, #2815). Returns `false` (and writes nothing) for a kind that
    /// is not audited. Best-effort, like `record_audit_rejection`.
    pub fn record_audit_failure(
        &self,
        command_kind: &str,
        mut facts: AuditFacts,
        caller: &CallerClaims,
        owner: Option<AuditOwner>,
        now_ms: u64,
    ) -> bool {
        let Some(d) = audit_descriptor(command_kind) else {
            return false;
        };
        // The instance owning a keyed target (resolved by the caller from
        // engine state), so the entry is retained and deleted with it.
        if let Some(owner) = owner.filter(|o| o.instance_key != 0) {
            if facts.process_instance_key.is_none() {
                facts.process_instance_key = Some(owner.instance_key);
            }
            // The owner's definition names the entry only when the entry is
            // about that instance and names no definition of its own (a
            // refused migration names its TARGET definition, #2815).
            if facts.process_instance_key == Some(owner.instance_key)
                && facts.process_definition_key.is_none()
                && facts.process_definition_id.is_none()
                && let Some((key, id)) = owner.definition
            {
                facts.process_definition_key = Some(key);
                facts.process_definition_id = Some(id);
            }
        }
        if self.is_split()
            && let Err(e) = self.fill_from_history(&mut facts)
        {
            tracing::warn!(error = %e, "a rejected command's owner could not be read");
        }
        // Same lock order as `export`: the shard write lock serialises this
        // write against the pruner's separate connection.
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // An instance already pruned from the live store keeps its definition
        // only in the terminal archive (#2815), so a rejection naming an
        // instance attaches it (read-only use) to resolve the definition.
        let archived = (facts.process_instance_key.is_some() || facts.user_task_key.is_some())
            && (facts.process_definition_id.is_none()
                || (facts.user_task_key.is_some() && facts.element_instance_key.is_none()))
            && match self.archive_path.as_deref() {
                Some(a) if a.exists() => super::attach_archive(&conn, a).is_ok(),
                _ => false,
            };
        let res = (|| -> rusqlite::Result<i64> {
            // A persisted counter that only goes up: a FAIL key is never
            // reused, even after the cap or a history deletion drops every
            // FAIL row.
            let seq = bump_counter(&conn, "audit_fail_seq")?;
            let next = AUDIT_FAIL_KEY_BASE.saturating_add((seq - 1) as u64);
            insert_entry(&conn, next, d, "FAIL", caller, now_ms, &facts, 0)?;
            enrich_from_user_task(&conn, next as i64)?;
            enrich_from_owner_rows(&conn, OwnerTable::Job, "main", ENTRY_SELECTOR, next as i64)?;
            if archived {
                // A user task of an archived instance lives on only in the
                // archive, with its element instance (#3080).
                enrich_from_owner_rows(
                    &conn,
                    OwnerTable::UserTask,
                    "terminal_archive",
                    ENTRY_SELECTOR,
                    next as i64,
                )?;
            }
            enrich_from_process_instance(&conn, next as i64)?;
            if archived {
                enrich_from_instances_in(&conn, "terminal_archive", next as i64)?;
            }
            Ok(seq)
        })();
        if archived {
            super::detach_archive(&conn);
        }
        // #4467 review: after the detach, so this last main-store write runs
        // with the configured auto-checkpoint threshold restored.
        let res = res.and_then(|seq| cap_rejected(&conn, seq, AUDIT_LOG_MAX_ROWS));
        if let Err(e) = res {
            tracing::warn!(error = %e, "failed to record a rejected command's audit entry");
            return false;
        }
        true
    }

    /// What [`enrich_from_owner_rows`] and [`enrich_from_process_instance`] fill
    /// in, by the same rules, from an owner that may have moved to the history
    /// of a split store (ADR 0075).
    fn fill_from_history(&self, facts: &mut AuditFacts) -> rusqlite::Result<()> {
        use rusqlite::OptionalExtension;
        let conn = self.read_conn();
        let key = |v: Option<i64>| v.map(|k| k as Key);
        for (table, owner) in [
            ("user_tasks", facts.user_task_key),
            ("jobs", facts.job_key),
            ("jobs_cold", facts.job_key),
            ("process_instances", None),
        ] {
            let instance = table == "process_instances";
            let Some(owner) = (if instance {
                facts.process_instance_key
            } else {
                owner
            }) else {
                continue;
            };
            let (own, element) = if instance {
                ("key", "NULL")
            } else {
                ("instance_key", "element_instance_key")
            };
            let row = conn
                .prepare_cached(&format!(
                    "SELECT {own}, {element}, CAST(process_definition_key AS INTEGER), \
                     process_definition_id FROM {table} WHERE key = ?1"
                ))?
                .query_row([owner as i64], |r| {
                    Ok((
                        key(r.get(0)?),
                        key(r.get(1)?),
                        key(r.get(2)?),
                        r.get::<_, Option<String>>(3)?,
                    ))
                })
                .optional()?;
            let Some((instance_key, element_key, definition_key, definition_id)) = row else {
                continue;
            };
            if facts.process_instance_key.is_some() && facts.process_instance_key != instance_key {
                continue;
            }
            facts.process_instance_key = instance_key;
            facts.element_instance_key = facts.element_instance_key.or(element_key);
            if facts.process_definition_key.is_none()
                || facts.process_definition_key == definition_key
            {
                facts.process_definition_key = definition_key;
                if facts.process_definition_id.is_none() {
                    facts.process_definition_id = definition_id;
                }
            }
        }
        Ok(())
    }

    /// Every audit-log entry in this shard.
    pub fn audit_logs(&self) -> Vec<AuditLogRow> {
        self.query_audit("", None)
    }

    /// The audit entries of one user task.
    pub fn audit_logs_for_user_task(&self, user_task_key: Key) -> Vec<AuditLogRow> {
        self.query_audit("WHERE user_task_key = ?1", Some(user_task_key as i64))
    }

    /// One audit entry by its shard-local key.
    pub fn audit_log(&self, key: u64) -> Option<AuditLogRow> {
        self.query_audit("WHERE key = ?1", Some(key as i64))
            .into_iter()
            .next()
    }

    /// The audit entries of `keys` (shard-local), in no particular order; a
    /// key without an entry is skipped. The query layer's fetch phase
    /// (#4138): only the page's rows are read.
    pub fn audit_logs_by_keys(&self, keys: &[u64]) -> Vec<AuditLogRow> {
        if keys.is_empty() {
            return Vec::new();
        }
        // The WAL read pool on a file-backed store: the fetch never waits
        // behind (or blocks) an export holding the writer connection.
        self.with_read_conn(|conn| {
            let mut out = Vec::with_capacity(keys.len());
            // Chunked under SQLite's bound-parameter limit.
            for chunk in keys.chunks(500) {
                let marks = vec!["?"; chunk.len()].join(", ");
                let sql = format!("SELECT {AUDIT_COLS} FROM audit_logs WHERE key IN ({marks})");
                let mut stmt = conn.prepare(&sql).or_corrupt("prepare audit_logs");
                let rows = stmt
                    .query_map(
                        rusqlite::params_from_iter(chunk.iter().map(|k| *k as i64)),
                        map_audit,
                    )
                    .or_corrupt("query audit_logs");
                out.extend(rows.map(|r| r.or_corrupt("decode row")));
            }
            Ok(out)
        })
        .or_corrupt("read audit_logs")
    }

    fn query_audit(&self, filter: &str, arg: Option<i64>) -> Vec<AuditLogRow> {
        let conn = self.read_or_scan_conn(arg.is_some());
        let sql = format!("SELECT {AUDIT_COLS} FROM audit_logs {filter}");
        let mut stmt = conn.prepare(&sql).or_corrupt("prepare audit_logs");
        let rows = match arg {
            Some(a) => stmt.query_map(params![a], map_audit),
            None => stmt.query_map([], map_audit),
        }
        .or_corrupt("query audit_logs");
        rows.map(|r| r.or_corrupt("decode row")).collect()
    }
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::{CallerClaims, Command, Engine, Event, ProcessBuilder};

    use super::ReadStore;

    fn engine_with_task() -> (Engine, Vec<Event>) {
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .service_task("t", "worker")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let log = engine.apply_command(Command::DeployProcess(def)).unwrap();
        (engine, log)
    }

    fn export(store: &ReadStore, log: &[Event]) {
        store.export(&log.iter().collect::<Vec<_>>()).unwrap();
    }

    #[test]
    fn attributed_create_and_cancel_are_audited_with_their_keys() {
        let (mut engine, mut log) = engine_with_task();
        let alice = CallerClaims::user("alice");
        let created = engine
            .apply_command_attributed(Command::create_instance("p"), Some(&alice))
            .unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        // An unattributed command (engine-generated) is not audited.
        log.extend(engine.apply_command(Command::create_instance("p")).unwrap());
        log.extend(
            engine
                .apply_command_attributed(
                    Command::cancel_instance(pik),
                    Some(&CallerClaims::client("ops")),
                )
                .unwrap(),
        );
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let mut rows = store.audit_logs();
        rows.sort_by_key(|r| r.key);
        assert_eq!(rows.len(), 2, "{rows:#?}");
        let create = &rows[0];
        assert_eq!(create.operation_type, "CREATE");
        assert_eq!(create.entity_type, "PROCESS_INSTANCE");
        assert_eq!(create.result, "SUCCESS");
        assert_eq!(create.category, "DEPLOYED_RESOURCES");
        assert_eq!(create.actor_type, "USER");
        assert_eq!(create.actor_id.as_deref(), Some("alice"));
        assert_eq!(create.entity_key, Some(pik));
        assert_eq!(create.facts.process_definition_id.as_deref(), Some("p"));
        assert!(create.facts.process_definition_key.is_some());
        let cancel = &rows[1];
        assert_eq!(cancel.operation_type, "CANCEL");
        assert_eq!(cancel.actor_type, "CLIENT");
        assert_eq!(cancel.entity_key, Some(pik));
        assert_eq!(store.audit_log(cancel.key), Some(cancel.clone()));
    }

    #[test]
    fn a_rejected_command_is_a_fail_entry() {
        let store = ReadStore::open(None).unwrap();
        let cmd = Command::cancel_instance(42);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("bob"), None, 7));
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("bob"), None, 8));
        assert!(!store.record_audit_rejection(
            &Command::ContinueFanout { key: 1 },
            &CallerClaims::user("bob"),
            None,
            9
        ));
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .all(|r| r.result == "FAIL" && r.entity_key == Some(42))
        );
        assert_ne!(rows[0].key, rows[1].key);
        assert!(rows.iter().all(|r| r.key >= super::AUDIT_FAIL_KEY_BASE));
    }

    #[test]
    fn a_rejection_recorded_before_the_creation_is_exported_gets_definition_metadata() {
        let (mut engine, mut log) = engine_with_task();
        let alice = CallerClaims::user("alice");
        let created = engine
            .apply_command_attributed(Command::create_instance("p"), Some(&alice))
            .unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        // The rejection is recorded while the creation is not yet exported.
        let cmd = Command::cancel_instance(pik);
        assert!(store.record_audit_rejection(&cmd, &alice, Some(pik), 3));
        let fail = store
            .audit_logs()
            .into_iter()
            .find(|r| r.result == "FAIL")
            .unwrap();
        assert_eq!(fail.facts.process_definition_id, None);
        log.clear();
        log.extend(created);
        export(&store, &log);
        let fail = store.audit_log(fail.key).unwrap();
        assert_eq!(fail.facts.process_definition_id.as_deref(), Some("p"));
        assert!(fail.facts.process_definition_key.is_some());
    }

    #[test]
    fn deleting_instance_history_drops_its_entries_but_keeps_the_delete() {
        let (mut engine, mut log) = engine_with_task();
        let u = CallerClaims::user("u");
        let created = engine
            .apply_command_attributed(Command::create_instance("p"), Some(&u))
            .unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        log.extend(
            engine
                .apply_command_attributed(Command::cancel_instance(pik), Some(&u))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command_attributed(
                    Command::DeleteProcessInstanceHistory { instance_key: pik },
                    Some(&u),
                )
                .unwrap(),
        );
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].operation_type, "DELETE");
        assert_eq!(rows[0].entity_key, Some(pik));
        // The definition is captured before the deletion removes the
        // instance row it is read from (#2815).
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("p"));
        assert!(rows[0].facts.process_definition_key.is_some());
    }

    fn deploy_catch(engine: &mut Engine, id: &str) -> (Vec<Event>, u64) {
        let def = ProcessBuilder::new(id)
            .start_event("s")
            .message_intermediate_catch_event("c", "msg", "=\"k\"")
            .end_event("e")
            .connect("s", "c")
            .connect("c", "e")
            .build()
            .unwrap();
        let log = engine.apply_command(Command::DeployProcess(def)).unwrap();
        let key = log
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        (log, key)
    }

    /// A migration disarms the source definition's catch subscription before
    /// it journals the migration record; the entry must name the target
    /// definition, not the source one (#2815).
    #[test]
    fn a_migration_entry_names_the_target_definition() {
        let mut engine = Engine::new();
        let (mut log, _) = deploy_catch(&mut engine, "p");
        let (more, target) = deploy_catch(&mut engine, "q");
        log.extend(more);
        let created = engine.apply_command(Command::create_instance("p")).unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        log.extend(
            engine
                .apply_command_attributed(
                    Command::migrate_instance(pik, target, vec![("c".into(), "c".into())]),
                    Some(&CallerClaims::user("u")),
                )
                .unwrap(),
        );
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].operation_type, "MIGRATE");
        assert_eq!(rows[0].facts.process_definition_key, Some(target));
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("q"));
    }

    /// A refused migration names its target definition key; the id must be
    /// the target's too, never the source instance's (#2815).
    #[test]
    fn a_rejected_migration_has_consistent_definition_metadata() {
        let mut engine = Engine::new();
        let (mut log, _) = deploy_catch(&mut engine, "p");
        let (more, target) = deploy_catch(&mut engine, "q");
        log.extend(more);
        let created = engine.apply_command(Command::create_instance("p")).unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let cmd = Command::migrate_instance(pik, target, vec![]);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), Some(pik), 1));
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].facts.process_definition_key, Some(target));
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("q"));
    }

    /// #2815 review: audit metadata survives a history deletion and a late
    /// export. A `FAIL` entry recorded (with the engine-resolved owner) before
    /// its instance is exported keeps that definition and its caller once the
    /// instance row arrives; the `DELETE PROCESS_INSTANCE` entry takes its
    /// definition from the instance row its own deletion removes. (A history
    /// deletion removes the instance's earlier entries with it, by design.)
    #[test]
    fn audit_metadata_survives_a_late_export_and_a_history_deletion() {
        let def = ProcessBuilder::new("d")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = engine.apply_command(Command::DeployProcess(def)).unwrap();
        let dk = log
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        let created = engine.apply_command(Command::create_instance("d")).unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        let store = ReadStore::open(None).unwrap();
        // Refused while the read model has not exported the instance yet.
        let owner = super::AuditOwner {
            instance_key: pik,
            definition: Some((dk, "d".to_string())),
        };
        assert!(store.record_audit_rejection_owned(
            &Command::cancel_instance(pik),
            &CallerClaims::user("bob"),
            Some(owner),
            1
        ));
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].result, "FAIL");
        assert_eq!(rows[0].actor_id.as_deref(), Some("bob"));
        assert_eq!(rows[0].facts.process_definition_key, Some(dk));
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("d"));
        let deleted = engine
            .apply_command_attributed(
                Command::DeleteProcessInstanceHistory { instance_key: pik },
                Some(&CallerClaims::user("alice")),
            )
            .unwrap();
        export(&store, &deleted);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        let r = &rows[0];
        assert_eq!(
            (r.operation_type.as_str(), r.result.as_str()),
            ("DELETE", "SUCCESS")
        );
        assert_eq!(r.actor_id.as_deref(), Some("alice"));
        assert_eq!(r.facts.process_instance_key, Some(pik));
        assert_eq!(r.facts.process_definition_key, Some(dk));
        assert_eq!(r.facts.process_definition_id.as_deref(), Some("d"));
    }

    /// #2815 review: a file-backed store retracts the deleted history before
    /// it projects the deletion record; the `DELETE` entry must still name the
    /// instance's definition.
    #[test]
    fn a_file_backed_history_deletion_keeps_the_delete_definition() {
        let (mut engine, mut log) = engine_with_task();
        let created = engine.apply_command(Command::create_instance("p")).unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        log.extend(engine.apply_command(Command::cancel_instance(pik)).unwrap());
        let path = crate::store::writability_tests::scratch_db();
        let store = ReadStore::open(Some(&path)).unwrap();
        export(&store, &log);
        let deleted = engine
            .apply_command_attributed(
                Command::DeleteProcessInstanceHistory { instance_key: pik },
                Some(&CallerClaims::user("alice")),
            )
            .unwrap();
        export(&store, &deleted);
        let rows = store.audit_logs();
        drop(store);
        for ext in ["", "sqlite-wal", "sqlite-shm"] {
            let f = if ext.is_empty() {
                path.clone()
            } else {
                path.with_extension(ext)
            };
            std::fs::remove_file(f).ok();
        }
        std::fs::remove_file(ReadStore::terminal_archive_path(&path)).ok();
        let del = rows
            .iter()
            .find(|r| r.operation_type == "DELETE")
            .unwrap_or_else(|| panic!("{rows:#?}"));
        assert_eq!(del.facts.process_definition_id.as_deref(), Some("p"));
        assert!(del.facts.process_definition_key.is_some());
    }

    /// #3080 review: a below-floor recovery seeds the task owner from engine
    /// state without replaying its creation, so the seed itself must enrich a
    /// retained rejection recorded before the owner was exported.
    #[test]
    fn a_state_seed_enriches_a_rejection_recorded_before_its_owner() {
        let (mut engine, log) = engine_with_task();
        let alice = CallerClaims::user("alice");
        let created = engine
            .apply_command_attributed(Command::create_instance("p"), Some(&alice))
            .unwrap();
        let job_key = created
            .iter()
            .find_map(|e| match e {
                Event::JobCreated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let cmd = Command::update_job_retries(job_key, 2);
        assert!(store.record_audit_rejection(&cmd, &alice, None, 3));
        let fail = store
            .audit_logs()
            .into_iter()
            .find(|r| r.result == "FAIL")
            .unwrap();
        assert_eq!(fail.facts.element_instance_key, None);
        store.reset_for_reseed().unwrap();
        store.seed_from_engine_state(engine.state()).unwrap();
        let fail = store.audit_log(fail.key).unwrap();
        assert!(fail.facts.element_instance_key.is_some());
        assert!(fail.facts.process_instance_key.is_some());
        assert_eq!(fail.facts.process_definition_id.as_deref(), Some("p"));
    }

    /// #3080 review: a warm upgrade keeps the export cursor, so the owner's
    /// creation event never replays; the schema migration itself must enrich
    /// a FAIL entry left without its element instance by an older build.
    #[test]
    fn a_warm_upgrade_enriches_an_incomplete_rejection() {
        let (mut engine, mut log) = engine_with_task();
        let alice = CallerClaims::user("alice");
        let created = engine
            .apply_command_attributed(Command::create_instance("p"), Some(&alice))
            .unwrap();
        let job_key = created
            .iter()
            .find_map(|e| match e {
                Event::JobCreated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .unwrap();
        log.extend(created);
        let path = crate::store::writability_tests::scratch_db();
        let store = ReadStore::open(Some(&path)).unwrap();
        export(&store, &log);
        let cursor = store.exported_position();
        let cmd = Command::update_job_retries(job_key, 2);
        assert!(store.record_audit_rejection(&cmd, &alice, None, 3));
        let key = store
            .audit_logs()
            .into_iter()
            .find(|r| r.result == "FAIL")
            .unwrap()
            .key;
        {
            // What an older build left behind: no owner enrichment, v41.
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE audit_logs SET element_instance_key = NULL, \
                 process_instance_key = NULL, process_definition_key = NULL, \
                 process_definition_id = NULL WHERE result = 'FAIL'",
                [],
            )
            .unwrap();
            conn.execute("UPDATE meta SET v = 41 WHERE k = 'schema_version'", [])
                .unwrap();
        }
        drop(store);
        let store = ReadStore::open(Some(&path)).unwrap();
        assert_eq!(store.exported_position(), cursor, "warm cursor kept");
        let fail = store.audit_log(key).unwrap();
        drop(store);
        for ext in ["", "sqlite-wal", "sqlite-shm"] {
            let f = if ext.is_empty() {
                path.clone()
            } else {
                path.with_extension(ext)
            };
            std::fs::remove_file(f).ok();
        }
        std::fs::remove_file(ReadStore::terminal_archive_path(&path)).ok();
        assert!(fail.facts.element_instance_key.is_some(), "{fail:#?}");
        assert!(fail.facts.process_instance_key.is_some());
        assert_eq!(fail.facts.process_definition_id.as_deref(), Some("p"));
    }

    /// #2815 review: a rejection naming an instance pruned from the live store
    /// (and evicted from the engine, so no owner definition) resolves its
    /// definition from the terminal archive.
    #[test]
    fn a_rejection_of_an_archived_instance_gets_its_definition() {
        let (mut engine, mut log) = engine_with_task();
        let mut piks = Vec::new();
        for _ in 0..2 {
            let created = engine.apply_command(Command::create_instance("p")).unwrap();
            let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
            log.extend(created);
            log.extend(engine.apply_command(Command::cancel_instance(pik)).unwrap());
            piks.push(pik);
        }
        let path = crate::store::writability_tests::scratch_db();
        let store = ReadStore::open(Some(&path)).unwrap();
        export(&store, &log);
        assert_eq!(store.prune_terminal_instances(1, 0).unwrap().count, 1);
        assert!(store.process_instance(piks[0]).is_none(), "evicted");
        let cmd = Command::cancel_instance(piks[0]);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("a"), Some(piks[0]), 9));
        let fail = store
            .audit_logs()
            .into_iter()
            .find(|r| r.result == "FAIL")
            .unwrap();
        drop(store);
        for ext in ["", "sqlite-wal", "sqlite-shm"] {
            let f = if ext.is_empty() {
                path.clone()
            } else {
                path.with_extension(ext)
            };
            std::fs::remove_file(f).ok();
        }
        std::fs::remove_file(ReadStore::terminal_archive_path(&path)).ok();
        assert_eq!(fail.facts.process_definition_id.as_deref(), Some("p"));
        assert!(fail.facts.process_definition_key.is_some());
    }

    /// #2815 review: the deployment-export backfill of FAIL definition ids is
    /// served by a partial index, not a scan of every retained entry.
    #[test]
    fn the_definition_backfill_uses_its_partial_index() {
        let store = ReadStore::open(None).unwrap();
        let conn = store.conn.lock().unwrap();
        let plan: Vec<String> = conn
            .prepare(
                "EXPLAIN QUERY PLAN UPDATE audit_logs SET process_definition_id = ?2 \
                 WHERE result = 'FAIL' AND process_definition_key = ?1 \
                 AND process_definition_id IS NULL",
            )
            .unwrap()
            .query_map(rusqlite::params![1_i64, "x"], |r| r.get::<_, String>(3))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            plan.iter()
                .any(|d| d.contains("idx_audit_logs_fail_missing_definition")),
            "{plan:?}"
        );
    }

    /// #2815 adversarial review: an ended instance already evicted to the
    /// terminal archive still lends its definition to the `DELETE` entry.
    #[test]
    fn an_archived_history_deletion_keeps_the_delete_definition() {
        let (mut engine, mut log) = engine_with_task();
        let mut piks = Vec::new();
        for _ in 0..2 {
            let created = engine.apply_command(Command::create_instance("p")).unwrap();
            let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
            log.extend(created);
            log.extend(engine.apply_command(Command::cancel_instance(pik)).unwrap());
            piks.push(pik);
        }
        let path = crate::store::writability_tests::scratch_db();
        let store = ReadStore::open(Some(&path)).unwrap();
        export(&store, &log);
        let s = store.prune_terminal_instances(1, 0).unwrap();
        assert_eq!(s.count, 1);
        assert!(store.process_instance(piks[0]).is_none(), "evicted");
        let deleted = engine
            .apply_command_attributed(
                Command::DeleteProcessInstanceHistory {
                    instance_key: piks[0],
                },
                Some(&CallerClaims::user("alice")),
            )
            .unwrap();
        export(&store, &deleted);
        let rows = store.audit_logs();
        drop(store);
        for ext in ["", "sqlite-wal", "sqlite-shm"] {
            let f = if ext.is_empty() {
                path.clone()
            } else {
                path.with_extension(ext)
            };
            std::fs::remove_file(f).ok();
        }
        std::fs::remove_file(ReadStore::terminal_archive_path(&path)).ok();
        let del = rows
            .iter()
            .find(|r| r.operation_type == "DELETE")
            .unwrap_or_else(|| panic!("{rows:#?}"));
        assert_eq!(del.facts.process_definition_id.as_deref(), Some("p"));
        assert!(del.facts.process_definition_key.is_some());
    }

    /// #2815 review: a migration refused before its target deployment is
    /// exported gets the target id once the deployment arrives.
    #[test]
    fn a_rejected_migration_gets_its_target_id_on_a_late_deployment_export() {
        let mut engine = Engine::new();
        let (mut log, _) = deploy_catch(&mut engine, "p");
        let (target_log, target) = deploy_catch(&mut engine, "q");
        let created = engine.apply_command(Command::create_instance("p")).unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let cmd = Command::migrate_instance(pik, target, vec![]);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), Some(pik), 1));
        export(&store, &target_log);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].facts.process_definition_key, Some(target));
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("q"));
    }

    /// Camunda's `searchAuditLogs` filters by exact key match: an entry is
    /// found by `processDefinitionKey` / `elementInstanceKey` only when it
    /// records them (#3080). The parity checks below select rows the way
    /// those filters do.
    fn filtered(
        rows: &[super::AuditLogRow],
        definition: Option<super::Key>,
        element_instance: Option<super::Key>,
    ) -> Vec<super::AuditLogRow> {
        rows.iter()
            .filter(|r| definition.is_none() || r.facts.process_definition_key == definition)
            .filter(|r| {
                element_instance.is_none() || r.facts.element_instance_key == element_instance
            })
            .cloned()
            .collect()
    }

    fn user_task_instance(
        engine: &mut Engine,
    ) -> (Vec<Event>, super::Key, super::Key, super::Key, super::Key) {
        let def = ProcessBuilder::new("ut")
            .start_event("s")
            .user_task("t")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut log = engine.apply_command(Command::DeployProcess(def)).unwrap();
        let created = engine
            .apply_command(Command::create_instance("ut"))
            .unwrap();
        let (pik, utk, eik, pdk) = created
            .iter()
            .find_map(|e| match e {
                Event::UserTaskCreated {
                    user_task_key,
                    instance_key,
                    element_instance_key,
                    ..
                } => Some((*instance_key, *user_task_key, *element_instance_key)),
                _ => None,
            })
            .map(|(p, u, e)| {
                let pdk = created
                    .iter()
                    .find_map(|ev| match ev {
                        Event::ProcessInstanceCreated {
                            process_definition_key,
                            ..
                        } => Some(*process_definition_key),
                        _ => None,
                    })
                    .unwrap();
                (p, u, e, pdk)
            })
            .unwrap();
        log.extend(created);
        (log, pik, utk, eik, pdk)
    }

    fn remove_scratch(path: &std::path::Path) {
        for ext in ["", "sqlite-wal", "sqlite-shm"] {
            let f = if ext.is_empty() {
                path.to_path_buf()
            } else {
                path.with_extension(ext)
            };
            std::fs::remove_file(f).ok();
        }
        std::fs::remove_file(ReadStore::terminal_archive_path(path)).ok();
    }

    /// #3080: a user-task command rejected after its instance was archived
    /// still names the task's element instance and definition, so filtered
    /// searches find it.
    #[test]
    fn a_rejected_user_task_command_of_an_archived_instance_keeps_its_metadata() {
        let mut engine = Engine::new();
        let (mut log, pik, utk, eik, pdk) = user_task_instance(&mut engine);
        log.extend(engine.apply_command(Command::cancel_instance(pik)).unwrap());
        let newer = engine
            .apply_command(Command::create_instance("ut"))
            .unwrap();
        let newer_pik = newer.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(newer);
        log.extend(
            engine
                .apply_command(Command::cancel_instance(newer_pik))
                .unwrap(),
        );
        let path = crate::store::writability_tests::scratch_db();
        let store = ReadStore::open(Some(&path)).unwrap();
        export(&store, &log);
        assert_eq!(store.prune_terminal_instances(1, 0).unwrap().count, 1);
        assert!(store.process_instance(pik).is_none(), "evicted");
        let cmd = Command::complete_user_task(utk);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), Some(pik), 9));
        let rows = store.audit_logs();
        drop(store);
        remove_scratch(&path);
        let fail = rows.iter().find(|r| r.result == "FAIL").unwrap();
        assert_eq!(fail.facts.element_instance_key, Some(eik), "{fail:#?}");
        assert_eq!(fail.facts.process_definition_key, Some(pdk), "{fail:#?}");
        assert_eq!(fail.facts.process_definition_id.as_deref(), Some("ut"));
        assert_eq!(filtered(&rows, Some(pdk), Some(eik)).len(), 1, "{rows:#?}");
    }

    /// #3080: a user-task command rejected before the task's creation was
    /// exported (the read model trails the engine) gets its element instance
    /// and definition once the creation arrives.
    #[test]
    fn a_rejected_user_task_command_is_backfilled_on_a_late_task_export() {
        let mut engine = Engine::new();
        let (log, pik, utk, eik, pdk) = user_task_instance(&mut engine);
        let store = ReadStore::open(None).unwrap();
        let cmd = Command::complete_user_task(utk);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), Some(pik), 1));
        assert!(store.audit_logs()[0].facts.element_instance_key.is_none());
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows[0].facts.element_instance_key, Some(eik), "{rows:#?}");
        assert_eq!(rows[0].facts.process_definition_key, Some(pdk));
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("ut"));
        assert_eq!(filtered(&rows, Some(pdk), Some(eik)).len(), 1);
    }

    /// #3080: a job command rejected before the job's creation was exported
    /// gets the job's element instance and definition once it arrives, and
    /// one rejected after it names them at once.
    #[test]
    fn a_rejected_job_command_names_the_job_element_instance() {
        let (mut engine, mut log) = engine_with_task();
        let created = engine.apply_command(Command::create_instance("p")).unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        let (job_key, eik) = created
            .iter()
            .find_map(|e| match e {
                Event::JobCreated {
                    job_key,
                    element_instance_key,
                    ..
                } => Some((*job_key, *element_instance_key)),
                _ => None,
            })
            .unwrap();
        log.extend(created);
        let store = ReadStore::open(None).unwrap();
        let cmd = Command::update_job_retries(job_key, -1);
        let caller = CallerClaims::user("u");
        assert!(store.record_audit_rejection(&cmd, &caller, Some(pik), 1));
        export(&store, &log);
        assert!(store.record_audit_rejection(&cmd, &caller, Some(pik), 2));
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 2, "{rows:#?}");
        for r in &rows {
            assert_eq!(r.facts.element_instance_key, Some(eik), "{r:#?}");
            assert_eq!(r.facts.process_definition_id.as_deref(), Some("p"));
        }
        assert_eq!(filtered(&rows, None, Some(eik)).len(), 2);
    }

    /// #3080: a listener job populates `jobs` too, so a job command rejected
    /// before an execution- or task-listener job's creation was exported is
    /// backfilled when that creation arrives.
    #[test]
    fn a_rejected_listener_job_command_is_backfilled_on_a_late_export() {
        for task_listener in [false, true] {
            let (mut engine, mut log) = engine_with_task();
            let created = engine.apply_command(Command::create_instance("p")).unwrap();
            let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
            let mut ids = None;
            let created: Vec<Event> = created
                .into_iter()
                .map(|e| match e {
                    Event::JobCreated {
                        job_key,
                        instance_key,
                        element_instance_key,
                        element_id,
                        job_type,
                        created_at,
                        retries,
                        ..
                    } => {
                        ids = Some((job_key, element_instance_key));
                        if task_listener {
                            Event::TaskListenerJobCreated {
                                priority: 0,
                                job_key,
                                instance_key,
                                element_instance_key,
                                element_id,
                                user_task_key: job_key,
                                job_type,
                                event_type: nanobpmn_engine_core::TaskListenerEventType::Creating,
                                listener_index: 0,
                                created_at,
                                retries,
                            }
                        } else {
                            Event::ExecutionListenerJobCreated {
                                priority: 0,
                                job_key,
                                instance_key,
                                element_instance_key,
                                element_id,
                                job_type,
                                event_type: nanobpmn_engine_core::ListenerEventType::Start,
                                listener_index: 0,
                                scope: instance_key,
                                created_at,
                                retries,
                            }
                        }
                    }
                    other => other,
                })
                .collect();
            let (job_key, eik) = ids.unwrap();
            log.extend(created);
            let store = ReadStore::open(None).unwrap();
            let cmd = Command::update_job_retries(job_key, -1);
            assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), Some(pik), 1));
            assert!(store.audit_logs()[0].facts.element_instance_key.is_none());
            export(&store, &log);
            let rows = store.audit_logs();
            assert_eq!(rows[0].facts.element_instance_key, Some(eik), "{rows:#?}");
            assert_eq!(filtered(&rows, None, Some(eik)).len(), 1);
        }
    }

    /// #3080: a rejection whose recorded definition disagrees with the owner
    /// row's (a migration whose export still trails) keeps its definition but
    /// still gets the unchanged instance and element-instance keys.
    #[test]
    fn a_definition_mismatch_still_fills_the_element_instance_key() {
        let mut engine = Engine::new();
        let (log, pik, utk, eik, pdk) = user_task_instance(&mut engine);
        let store = ReadStore::open(None).unwrap();
        let cmd = Command::complete_user_task(utk);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), Some(pik), 1));
        let other = pdk as i64 + 1_000_000;
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE audit_logs SET process_definition_key = ?1, process_instance_key = NULL",
                rusqlite::params![other],
            )
            .unwrap();
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows[0].facts.element_instance_key, Some(eik), "{rows:#?}");
        assert_eq!(rows[0].facts.process_instance_key, Some(pik));
        assert_eq!(rows[0].facts.process_definition_key, Some(other as u64));
        assert!(rows[0].facts.process_definition_id.is_none());
    }

    /// #3080 review: an entry whose recorded instance is not the owner's (a
    /// parent CREATE naming a user task its call-activity child started)
    /// takes nothing from that owner, or exact element-instance searches
    /// would return an unrelated entry.
    #[test]
    fn an_owner_of_another_instance_never_enriches_the_entry() {
        let mut engine = Engine::new();
        let (log, pik, utk, _eik, _pdk) = user_task_instance(&mut engine);
        let store = ReadStore::open(None).unwrap();
        let cmd = Command::complete_user_task(utk);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), Some(pik), 1));
        let parent = pik as i64 + 1_000_000;
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE audit_logs SET process_instance_key = ?1, \
                 element_instance_key = NULL, process_definition_key = NULL, \
                 process_definition_id = NULL",
                rusqlite::params![parent],
            )
            .unwrap();
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows[0].facts.process_instance_key, Some(parent as u64));
        assert!(rows[0].facts.element_instance_key.is_none(), "{rows:#?}");
        assert!(rows[0].facts.process_definition_key.is_none());
        assert!(rows[0].facts.process_definition_id.is_none());
    }

    /// #3080 (from #2994): an identical redeployment returns the existing
    /// definition and journals no `ProcessDeployed`; its `SUCCESS` entry
    /// still names that definition.
    #[test]
    fn an_identical_redeployment_names_the_reused_definition() {
        let (mut engine, log) = engine_with_task();
        let pdk = log
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        let def = match engine.state().processes.get("p") {
            Some(p) => p.definition.clone(),
            None => panic!("deployed"),
        };
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let again = engine
            .apply_command_attributed(
                Command::DeployProcess(def),
                Some(&CallerClaims::user("alice")),
            )
            .unwrap();
        assert!(
            !again
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. }))
        );
        export(&store, &again);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].result, "SUCCESS");
        assert_eq!(rows[0].facts.process_definition_key, Some(pdk));
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("p"));
        assert_eq!(filtered(&rows, Some(pdk), None).len(), 1);
    }

    /// #3080: the owner backfill run on every job / user-task creation is
    /// served by a partial index, not a scan of every retained entry.
    #[test]
    fn the_owner_backfills_use_their_partial_indexes() {
        let store = ReadStore::open(None).unwrap();
        let conn = store.conn.lock().unwrap();
        for (col, idx) in [
            ("job_key", "idx_audit_logs_fail_job"),
            ("user_task_key", "idx_audit_logs_fail_user_task"),
        ] {
            let plan: Vec<String> = conn
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN UPDATE audit_logs SET element_instance_key = 1 \
                     WHERE result = 'FAIL' AND {col} = ?1 AND {col} IS NOT NULL"
                ))
                .unwrap()
                .query_map(rusqlite::params![1_i64], |r| r.get::<_, String>(3))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert!(plan.iter().any(|d| d.contains(idx)), "{col}: {plan:?}");
        }
    }

    fn set_meta(conn: &rusqlite::Connection, k: &str, v: i64) {
        conn.execute("INSERT OR REPLACE INTO meta VALUES (?1, ?2)", (k, v))
            .unwrap();
    }

    fn journaled(conn: &rusqlite::Connection, position: u64, cap: i64) {
        let d = super::audit_descriptor("create_instance").unwrap();
        let (caller, facts) = (CallerClaims::user("u"), super::AuditFacts::default());
        assert!(super::insert_entry(conn, position, d, "SUCCESS", &caller, 1, &facts, 0).unwrap());
        super::cap_journaled(conn, position, cap).unwrap();
    }

    fn keys(conn: &rusqlite::Connection) -> std::collections::BTreeSet<i64> {
        let mut stmt = conn.prepare("SELECT key FROM audit_logs").unwrap();
        let keys = stmt.query_map([], |r| r.get(0)).unwrap();
        keys.collect::<rusqlite::Result<_>>().unwrap()
    }

    #[test]
    fn the_cap_drops_the_oldest_rejections_only() {
        let store = ReadStore::open(None).unwrap();
        {
            let conn = store.conn.lock().unwrap();
            journaled(&conn, 7, 512);
            set_meta(&conn, "audit_fail_seq", super::CAP_EVERY - 5);
        }
        for t in 0..5 {
            store.record_audit_rejection(
                &Command::cancel_instance(1),
                &CallerClaims::user("u"),
                None,
                t,
            );
        }
        let conn = store.conn.lock().unwrap();
        super::cap_rejected(&conn, super::CAP_EVERY - 1, 2).unwrap();
        assert_eq!(keys(&conn).len(), 6, "only every CAP_EVERY rejections");
        super::cap_rejected(&conn, super::CAP_EVERY, 2).unwrap();
        let last = super::AUDIT_FAIL_KEY_BASE as i64 + super::CAP_EVERY - 1;
        assert_eq!(keys(&conn), [7, last - 1, last].into());
    }

    /// Which journaled entries the cap drops depends on the journal only, not
    /// on what else a node removed or recorded (#4542).
    #[test]
    fn the_cap_drops_the_same_journaled_entries_on_every_node() {
        const CAP: i64 = 512;
        let (a, b) = (
            ReadStore::open(None).unwrap(),
            ReadStore::open(None).unwrap(),
        );
        let (ca, cb) = (a.conn.lock().unwrap(), b.conn.lock().unwrap());
        // Marks are CAP_EVERY entries apart on average only.
        const SLACK: i64 = 8 * super::CAP_EVERY;
        for n in 1..=6_000 {
            let position = n * 3 + 1;
            journaled(&ca, position, CAP);
            journaled(&cb, position, CAP);
            // Retention removes entries on one node.
            if n % 5 == 0 {
                ca.execute("DELETE FROM audit_logs WHERE key = ?1", [position as i64])
                    .unwrap();
            }
            let mut expected = keys(&cb);
            assert!(expected.len() as i64 >= CAP.min(n as i64));
            assert!((expected.len() as i64) < CAP + SLACK);
            expected.retain(|k| (k - 1) / 3 % 5 != 0);
            assert_eq!(keys(&ca), expected, "after {n} entries");
        }
        let marks: i64 = ca
            .query_row(
                "SELECT COUNT(*) FROM meta WHERE k LIKE 'audit_mark_%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(keys(&cb).len() < 6_000, "the cap was passed");
        assert!(
            marks < (CAP + SLACK) / super::CAP_EVERY,
            "used marks are removed"
        );
    }

    /// A reseed keeps the marks with the entries. A replay projects the
    /// entries again, so an old mark would drop them too early.
    #[test]
    fn a_rebuild_keeps_the_marks_only_with_their_entries() {
        for keep in [true, false] {
            let store = ReadStore::open(None).unwrap();
            let conn = store.conn.lock().unwrap();
            set_meta(&conn, "audit_mark_256", 9);
            super::stash_audit(&conn, keep).unwrap();
            conn.execute_batch("DELETE FROM meta; DELETE FROM audit_logs;")
                .unwrap();
            super::restore_audit(&conn).unwrap();
            let mark: bool = conn
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM meta WHERE k = 'audit_mark_256')",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(mark, keep);
        }
    }

    /// A replay counts the journaled entries from zero, so the cap drops the
    /// same entries as on a node that never rebuilt (#4542). A reseed projects
    /// nothing again, so it keeps the count.
    #[test]
    fn a_replay_after_a_rebuild_drops_the_same_entries_as_no_rebuild() {
        const CAP: i64 = 512;
        const BEFORE: u64 = 300;
        for keep in [true, false] {
            let (rebuilt, fresh) = (
                ReadStore::open(None).unwrap(),
                ReadStore::open(None).unwrap(),
            );
            let (cr, cf) = (rebuilt.conn.lock().unwrap(), fresh.conn.lock().unwrap());
            for position in 1..=BEFORE {
                journaled(&cr, position, CAP);
                journaled(&cf, position, CAP);
            }
            set_meta(&cr, "audit_fail_seq", 7);
            super::stash_audit(&cr, keep).unwrap();
            cr.execute_batch("DELETE FROM meta; DELETE FROM audit_logs;")
                .unwrap();
            super::restore_audit(&cr).unwrap();
            assert_eq!(super::bump_counter(&cr, "audit_fail_seq").unwrap(), 8);
            if !keep {
                for position in 1..=BEFORE {
                    journaled(&cr, position, CAP);
                }
            }
            for position in BEFORE + 1..=4_000 {
                journaled(&cr, position, CAP);
                journaled(&cf, position, CAP);
                assert_eq!(keys(&cr), keys(&cf), "keep {keep}, at {position}");
            }
            assert!(keys(&cf).len() < 4_000, "the cap was passed");
        }
    }

    /// A store from an older release, whose count included rejections, drops
    /// the same journaled entries as a replay of the same journal (#4542
    /// review), also when it is rebuilt around its entries first.
    #[test]
    fn an_upgraded_store_drops_the_same_entries_as_a_replay() {
        const CAP: i64 = 512;
        for reseeded in [false, true] {
            let (upgraded, replayed) = (
                ReadStore::open(None).unwrap(),
                ReadStore::open(None).unwrap(),
            );
            let (cu, cr) = (upgraded.conn.lock().unwrap(), replayed.conn.lock().unwrap());
            for position in 1..=300 {
                journaled(&cu, position, CAP);
                journaled(&cr, position, CAP);
            }
            // What the older release left: one count, 100 rejections in it.
            cu.execute("DELETE FROM meta WHERE k LIKE 'audit_%'", [])
                .unwrap();
            set_meta(&cu, "audit_inserts", 400);
            if reseeded {
                super::stash_audit(&cu, true).unwrap();
                cu.execute_batch("DELETE FROM meta; DELETE FROM audit_logs;")
                    .unwrap();
                super::restore_audit(&cu).unwrap();
            }
            for position in 301..=4_000 {
                journaled(&cu, position, CAP);
                journaled(&cr, position, CAP);
                assert_eq!(keys(&cu), keys(&cr), "at {position}");
            }
            assert!(keys(&cr).len() < 4_000, "the cap was passed");
        }
    }

    /// An older release may have dropped entries that a replay still has. The
    /// two agree once enough entries were recorded after the upgrade.
    #[test]
    fn an_upgraded_store_with_gaps_converges_to_a_replay() {
        const CAP: i64 = 512;
        let (upgraded, replayed) = (
            ReadStore::open(None).unwrap(),
            ReadStore::open(None).unwrap(),
        );
        let (cu, cr) = (upgraded.conn.lock().unwrap(), replayed.conn.lock().unwrap());
        for position in 1..=1_000 {
            if position > 700 {
                journaled(&cu, position, CAP);
            }
            journaled(&cr, position, CAP);
        }
        cu.execute("DELETE FROM meta WHERE k LIKE 'audit_%'", [])
            .unwrap();
        set_meta(&cu, "audit_inserts", 1_234);
        super::adopt_journaled_at_open(&cu).unwrap();
        for position in 1_001..=6_000 {
            journaled(&cu, position, CAP);
            journaled(&cr, position, CAP);
            if position > 4_000 {
                assert_eq!(keys(&cu), keys(&cr), "at {position}");
            }
        }
    }

    #[test]
    fn fail_keys_are_never_reused_after_their_rows_are_dropped() {
        let store = ReadStore::open(None).unwrap();
        let cmd = Command::cancel_instance(1);
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), None, 1));
        let first = store.audit_logs()[0].key;
        store
            .conn
            .lock()
            .unwrap()
            .execute("DELETE FROM audit_logs", [])
            .unwrap();
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), None, 2));
        assert!(store.audit_logs()[0].key > first);
    }

    /// A UNIQUE table whose two rules both match `"xx"`: evaluating it with
    /// `lang = "xx"` fails (Camunda `DecisionEvaluation:FAILED`).
    const FAILING_DMN: &str = r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="drg" name="drg">
      <decision id="root" name="Root">
        <decisionTable hitPolicy="UNIQUE">
          <input id="ri"><inputExpression id="re" typeRef="string"><text>lang</text></inputExpression></input>
          <output id="ro" name="result" typeRef="string" />
          <rule id="r1"><inputEntry id="a"><text>"xx"</text></inputEntry><outputEntry id="b"><text>"a"</text></outputEntry></rule>
          <rule id="r2"><inputEntry id="c"><text>"xx"</text></inputEntry><outputEntry id="d"><text>"b"</text></outputEntry></rule>
        </decisionTable>
      </decision>
    </definitions>"#;

    fn evaluate(engine: &mut Engine, lang: &str, caller: &CallerClaims) -> Vec<Event> {
        let mut variables = std::collections::BTreeMap::new();
        variables.insert(
            "lang".to_string(),
            nanobpmn_engine_core::Value::Str(lang.into()),
        );
        engine
            .apply_command_attributed(
                Command::EvaluateDecision {
                    decision: nanobpmn_engine_core::DecisionReference::Id("root".into()),
                    variables,
                },
                Some(caller),
            )
            .unwrap()
    }

    #[test]
    fn only_a_standalone_failed_evaluation_fails_its_command() {
        // A business-rule task failing inside an instance (create/resolve)
        // raises an incident; the command itself succeeds and must not FAIL.
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployDecisionRequirements(vec![
                nanobpmn_engine_core::dmn::parse_dmn(FAILING_DMN).unwrap(),
            ]))
            .unwrap();
        let failed = evaluate(&mut engine, "xx", &CallerClaims::user("u"));
        let mut ev = failed
            .into_iter()
            .find(|e| matches!(e, Event::DecisionEvaluated { .. }))
            .unwrap();
        assert!(crate::audit_log::AuditFacts::fails_command(&ev));
        if let Event::DecisionEvaluated { instance_key, .. } = &mut ev {
            *instance_key = 42;
        }
        assert!(!crate::audit_log::AuditFacts::fails_command(&ev));
    }

    #[test]
    fn a_failed_decision_evaluation_is_an_evaluate_fail_entry() {
        // #2815, Camunda 8.9 `DecisionEvaluationAuditLogTransformer`: a
        // `DecisionEvaluation:FAILED` event is audited as EVALUATE / DECISION
        // with result FAIL, keyed like a successful evaluation.
        let mut engine = Engine::new();
        let mut log = engine
            .apply_command(Command::DeployDecisionRequirements(vec![
                nanobpmn_engine_core::dmn::parse_dmn(FAILING_DMN).unwrap(),
            ]))
            .unwrap();
        let u = CallerClaims::user("u");
        let failed = evaluate(&mut engine, "xx", &u);
        assert!(
            matches!(
                failed.as_slice(),
                [
                    Event::CallerAttributed { .. },
                    Event::DecisionEvaluated {
                        failure: Some(_),
                        ..
                    }
                ]
            ),
            "{failed:#?}"
        );
        let failed_key = failed.iter().find_map(Event::decision_evaluation_key);
        log.extend(failed);
        log.extend(evaluate(&mut engine, "en", &u));
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let mut rows = store.audit_logs();
        rows.sort_by_key(|r| r.key);
        let shape: Vec<_> = rows
            .iter()
            .map(|r| {
                (
                    r.operation_type.as_str(),
                    r.entity_type.as_str(),
                    r.result.as_str(),
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("EVALUATE", "DECISION", "FAIL"),
                ("EVALUATE", "DECISION", "SUCCESS")
            ]
        );
        assert_eq!(rows[0].facts.decision_evaluation_key, failed_key);
        assert_eq!(rows[0].entity_key, failed_key);
        assert_eq!(
            rows[0].facts.decision_definition_id.as_deref(),
            Some("root")
        );
        assert_eq!(
            rows[0].facts.decision_requirements_id.as_deref(),
            Some("drg")
        );
    }

    #[test]
    fn a_process_deployment_names_its_process_definition() {
        // #2815, Camunda 8.9 `ProcessAuditLogTransformer`: the entry of a
        // process deployment carries processDefinitionKey / Id.
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let log = engine
            .apply_command_attributed(Command::DeployProcess(def), Some(&CallerClaims::user("u")))
            .unwrap();
        let pdk = log
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].facts.process_definition_key, Some(pdk));
        assert_eq!(rows[0].facts.process_definition_id.as_deref(), Some("p"));
        assert_eq!(rows[0].facts.resource_key, Some(pdk));
    }

    #[test]
    fn instance_scoped_entries_name_the_instance_definition() {
        // #2815: Camunda 8.9 records the process definition on every
        // instance-scoped entry (cancel, variables, ...), success or fail, so
        // the processDefinitionKey / Id filters find them. Nano's cancel
        // records name only the instance, so the entry takes the definition
        // from the instance's row.
        let (mut engine, mut log) = engine_with_task();
        let pdk = log
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        let created = engine.apply_command(Command::create_instance("p")).unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        log.extend(created);
        let alice = CallerClaims::user("alice");
        log.extend(
            engine
                .apply_command_attributed(Command::cancel_instance(pik), Some(&alice))
                .unwrap(),
        );
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        // A rejected command on the (now cancelled) instance.
        assert!(store.record_audit_rejection(&Command::cancel_instance(pik), &alice, None, 5));
        let mut rows = store.audit_logs();
        rows.sort_by_key(|r| r.key);
        let shape: Vec<_> = rows
            .iter()
            .map(|r| (r.operation_type.as_str(), r.result.as_str()))
            .collect();
        assert_eq!(shape, [("CANCEL", "SUCCESS"), ("CANCEL", "FAIL")]);
        for r in &rows {
            assert_eq!(r.facts.process_instance_key, Some(pik), "{r:#?}");
            assert_eq!(r.facts.process_definition_key, Some(pdk), "{r:#?}");
            assert_eq!(
                r.facts.process_definition_id.as_deref(),
                Some("p"),
                "{r:#?}"
            );
        }
    }

    #[test]
    fn a_generic_resource_deployment_records_its_resource_key() {
        let mut engine = Engine::new();
        let log = engine
            .apply_command_attributed(
                Command::DeployGenericResources(vec![nanobpmn_engine_core::GenericResource {
                    resource_id: "a.md".into(),
                    resource_name: "a.md".into(),
                    content: "hi".into(),
                    version_tag: None,
                }]),
                Some(&CallerClaims::user("u")),
            )
            .unwrap();
        let rk = log
            .iter()
            .find_map(|e| match e {
                Event::GenericResourceDeployed { resource_key, .. } => Some(*resource_key),
                _ => None,
            })
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].facts.resource_key, Some(rk));
        assert_eq!(rows[0].entity_key, Some(rk));
    }

    #[test]
    fn a_child_instance_does_not_leak_its_definition_into_the_parent_entry() {
        let child = ProcessBuilder::new("child")
            .start_event("cs")
            .service_task("ct", "w")
            .end_event("ce")
            .connect("cs", "ct")
            .connect("ct", "ce")
            .build()
            .unwrap();
        let parent = ProcessBuilder::new("parent")
            .start_event("s")
            .user_task("ut")
            .call_activity("ca", "child")
            .end_event("e")
            .connect("s", "ut")
            .connect("ut", "ca")
            .connect("ca", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = engine.apply_command(Command::DeployProcess(child)).unwrap();
        log.extend(
            engine
                .apply_command(Command::DeployProcess(parent))
                .unwrap(),
        );
        let created = engine
            .apply_command(Command::create_instance("parent"))
            .unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        let utk = created
            .iter()
            .find_map(|e| match e {
                Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
                _ => None,
            })
            .unwrap();
        log.extend(created);
        let completed = engine
            .apply_command_attributed(
                Command::complete_user_task(utk),
                Some(&CallerClaims::user("u")),
            )
            .unwrap();
        assert!(
            completed
                .iter()
                .any(|e| matches!(e, Event::ProcessInstanceCreated { process_id, .. } if process_id == "child")),
            "the completion must activate the call activity: {completed:#?}"
        );
        log.extend(completed);
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 1, "{rows:#?}");
        assert_eq!(rows[0].facts.process_instance_key, Some(pik));
        assert_ne!(
            rows[0].facts.process_definition_id.as_deref(),
            Some("child")
        );
    }

    #[test]
    fn a_rejected_user_task_command_names_its_owning_instance() {
        let def = ProcessBuilder::new("ut")
            .start_event("s")
            .user_task("t")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        let created = engine
            .apply_command(Command::create_instance("ut"))
            .unwrap();
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        let utk = created
            .iter()
            .find_map(|e| match e {
                Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
                _ => None,
            })
            .unwrap();
        let cmd = Command::complete_user_task(utk);
        let owner = engine.command_target_instance(&cmd);
        assert_eq!(owner, Some(pik));
        let store = ReadStore::open(None).unwrap();
        assert!(store.record_audit_rejection(&cmd, &CallerClaims::user("u"), owner, 1));
        let rows = store.audit_logs();
        assert_eq!(rows[0].facts.process_instance_key, Some(pik));
        assert_eq!(rows[0].facts.user_task_key, Some(utk));
    }

    #[test]
    fn user_task_entries_carry_the_owning_task_definition() {
        let def = ProcessBuilder::new("ut")
            .start_event("s")
            .user_task("t")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = engine.apply_command(Command::DeployProcess(def)).unwrap();
        let created = engine
            .apply_command(Command::create_instance("ut"))
            .unwrap();
        let utk = created
            .iter()
            .find_map(|e| match e {
                Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
                _ => None,
            })
            .unwrap();
        log.extend(created);
        let u = CallerClaims::user("u");
        for cmd in [
            Command::assign_user_task(utk, "amy"),
            Command::unassign_user_task(utk),
        ] {
            log.extend(engine.apply_command_attributed(cmd, Some(&u)).unwrap());
        }
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        // A FAIL entry on the same task is enriched the same way.
        let cmd = Command::assign_user_task(utk, "zed");
        let owner = engine.command_target_instance(&cmd);
        assert!(store.record_audit_rejection(&cmd, &u, owner, 9));
        let rows = store.audit_logs();
        assert_eq!(rows.len(), 3);
        for r in &rows {
            assert_eq!(r.facts.user_task_key, Some(utk), "{r:?}");
            assert_eq!(
                r.facts.process_definition_id.as_deref(),
                Some("ut"),
                "{r:?}"
            );
            assert!(r.facts.process_definition_key.is_some(), "{r:?}");
        }
    }

    #[test]
    fn a_reseed_keeps_the_audit_trail_minus_deleted_history() {
        let (mut engine, mut log) = engine_with_task();
        let alice = CallerClaims::user("alice");
        let mut piks = Vec::new();
        for _ in 0..2 {
            let created = engine
                .apply_command_attributed(Command::create_instance("p"), Some(&alice))
                .unwrap();
            piks.push(created.iter().find_map(|e| e.instance_key()).unwrap());
            log.extend(created);
        }
        log.extend(
            engine
                .apply_command_attributed(Command::cancel_instance(piks[1]), Some(&alice))
                .unwrap(),
        );
        let store = ReadStore::open(None).unwrap();
        export(&store, &log);
        let cmd = Command::cancel_instance(999_999);
        assert!(store.record_audit_rejection(&cmd, &alice, None, 3));
        let fail_key = store
            .audit_logs()
            .into_iter()
            .find(|r| r.result == "FAIL")
            .unwrap()
            .key;
        let del = engine
            .apply_command_attributed(
                Command::DeleteProcessInstanceHistory {
                    instance_key: piks[1],
                },
                Some(&alice),
            )
            .unwrap();
        export(&store, &del);
        let before = store.audit_logs();
        assert!(
            before
                .iter()
                .all(|r| r.facts.process_instance_key != Some(piks[1])
                    || r.operation_type == "DELETE")
        );
        assert!(
            before.iter().any(|r| r.operation_type == "DELETE"
                && r.entity_type == "PROCESS_INSTANCE"
                && r.facts.process_instance_key == Some(piks[1])),
            "the attributed deletion left no audit entry: {before:?}"
        );

        store.reset_for_reseed().unwrap();
        let after = store.audit_logs();
        assert_eq!(after, before, "the reseed dropped audit entries");

        // A full journal reset keeps only the FAIL entries (the journal
        // re-derives the rest) and never reuses a FAIL key.
        store.reset().unwrap();
        let fails = store.audit_logs();
        assert_eq!(fails.len(), 1, "{fails:?}");
        assert_eq!(fails[0].key, fail_key);
        assert!(store.record_audit_rejection(&cmd, &alice, None, 4));
        assert!(store.audit_logs().iter().any(|r| r.key > fail_key));
    }
}
