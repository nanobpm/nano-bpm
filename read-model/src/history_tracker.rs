//! A read model's history totals, kept current while the projection writes
//! (ADR 0074 section 4, #4542).
//!
//! A go-live compares the history of two nodes while the source accepts no
//! writes, so it cannot read all of it then. A [`HistoryTracker`] reads it
//! once before the pause, in the background, from a pinned snapshot, and
//! follows every later row change: `TEMP` triggers on the store's writing
//! connection add the hash of each new row and take out the hash of each old
//! one. [`HistoryTracker::totals`] then costs one small read, however large
//! the history is.
//!
//! The triggers write a `TEMP` table inside the projection's own transaction,
//! so a rolled-back batch leaves no trace, and they see what was stored, not
//! what the projection meant to store.
//!
//! **Retention.** The source evicts old instances by its own clock and
//! settings, and the standby evicts nothing. So the source first stops its
//! retention ([`HistoryHold`]); the standby names what retention can have
//! evicted ([`evictable`]), and the instances the source no longer has
//! ([`absent`]) are left out on both sides. An instance the source still has
//! is always compared.
//!
//! **Rejected commands.** They journal nothing, so the standby cannot have
//! their audit entries, and neither side counts them ([`node_local_from`]).
//! Nor do they, or evicted instances, change which other audit entries the
//! projection drops at the cap (`cap_journaled` in `store/audit.rs`).
//!
//! **Hot and history stores (ADR 0075).** A split read model is refused, on
//! either side: its history is spread over files the triggers do not see.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, params};

use crate::ReadStore;
use crate::digest::{
    DigestPlan, HistoryDigest, NotCompared, RowSum, SchemaInfo, finish_table, hash_row,
    instance_column, interruptible, is_excluded, meta_value, node_local_from, open_for_digest,
    planned_tables, quote, stored_columns,
};

const DELTA_TABLE: &str = "nano_history_delta";
/// Holds the connection's `recursive_triggers` from before the install.
const PRIOR_TABLE: &str = "nano_history_prior";
const TRIGGER_PREFIX: &str = "nano_history_";
/// `(sum, sign, instance, values...)`: the sum with one row added or taken out.
const ADD_FN: &str = "nano_history_add";

/// Columns whose value depends on what the node itself did, not only on the
/// events, each with the schema version whose release first left it out. They
/// are no history, so two nodes may differ in them. (A base copy has the very
/// same rows, so its check does compare them.)
///
/// Each node derives the plan with its own release, and a table's digest
/// covers its column names. So a new entry needs a new schema version: a peer
/// from before it still compares the column, and this release must as well.
pub(crate) const NODE_LOCAL_COLUMNS: &[(i64, &str, &str)] = &[
    // How often the serving node's orphan sweep looked at the row. A standby
    // runs no sweep. Every release with a live plan leaves it out.
    (0, "process_instances", "sweep_retired"),
    // Journal positions for the recovery of this store. An upgrade stamps the
    // existing rows with the cursor the node had by then, and a row restored
    // from an old archive has none (#4554).
    (61, "decision_instances", "event_position"),
    (61, "sequence_flows_taken", "event_position"),
    (61, "sequence_flows_taken", "origin_position"),
    (61, "sequence_flow_ids_taken", "event_position"),
    (61, "sequence_flow_ids_taken", "origin_position"),
    // A tie-breaker each store assigns in the order it got its rows.
    (61, "decision_instances", "decision_instance_key"),
];

/// The version that added [`UNSENT_COLUMNS`], and nothing else to the history.
const UNSENT_SINCE: i64 = 62;

/// Columns a live node keeps out of the schema it compares with
/// ([`live_schema`]): the process of a correlation, copied from the shard that
/// owns the instance at each node's own pace (#4692), and a journal position as
/// in [`NODE_LOCAL_COLUMNS`].
pub(crate) const UNSENT_COLUMNS: &[(&str, &str)] = &[
    ("correlated_message_subscriptions", "process_definition_id"),
    ("correlated_message_subscriptions", "process_definition_key"),
    (
        "correlated_message_subscriptions",
        "process_definition_version",
    ),
    ("message_correlation_definitions", "event_position"),
];

/// The schema a live node compares its history by, and sends to its peer.
///
/// [`NODE_LOCAL_COLUMNS`] cannot leave out the columns of [`UNSENT_COLUMNS`]
/// when an older release was rolled back onto a store that has them: it does
/// not know they are node-local, so it compares every column both schemas
/// name. They are therefore not named, and the version is the one before them,
/// whose tables these are. A peer refuses equal versions with unequal tables.
pub fn live_schema(mut schema: SchemaInfo) -> SchemaInfo {
    if schema.version == UNSENT_SINCE {
        schema.version = UNSENT_SINCE - 1;
    }
    for (table, column) in UNSENT_COLUMNS {
        if let Some(columns) = schema.tables.get_mut(*table) {
            columns.remove(*column);
        }
    }
    schema
}

/// The plan two live nodes compare, given the [`live_schema`] of each:
/// [`DigestPlan::between`] without the bookkeeping both releases leave out
/// ([`NODE_LOCAL_COLUMNS`]). `None` when their schemas are incomparable.
///
/// The exclusions follow what each node's *release* knows
/// ([`SchemaInfo::release_version`]), not the version stored in its file: a
/// release rolled back after an upgrade keeps the newer stored version but
/// still compares the columns its own list lacks (#5137).
pub fn live_plan(a: &SchemaInfo, b: &SchemaInfo) -> Option<DigestPlan> {
    let mut plan = DigestPlan::between(a, b)?;
    let older = a.release_version.min(b.release_version);
    for (since, table, column) in NODE_LOCAL_COLUMNS {
        if older < *since {
            continue;
        }
        if let Some(columns) = plan.tables.get_mut(*table) {
            columns.remove(*column);
            plan.not_compared
                .remove(&NotCompared::Column((*table).into(), (*column).into()));
        }
    }
    Some(plan)
}

/// While it lives, only the projection deletes history from the store:
/// retention waits. A newer hold on the same store replaces it.
pub struct HistoryHold {
    store: Arc<ReadStore>,
    id: u64,
}

impl HistoryHold {
    pub fn take(store: Arc<ReadStore>) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        {
            // Waits for a running retention chunk; later ones see the hold.
            let _barrier = store.copy_barrier();
            store.history_hold.store(id, Ordering::Release);
        }
        Self { store, id }
    }

    fn is_current(&self) -> bool {
        self.store.history_hold.load(Ordering::Acquire) == self.id
    }
}

impl Drop for HistoryHold {
    fn drop(&mut self) {
        let _barrier = self.store.copy_barrier();
        if self.is_current() {
            let conn = self.store.conn.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(e) = uninstall(&conn) {
                tracing::warn!("the history tracker could not be removed: {e}");
            }
            self.store.history_hold.store(0, Ordering::Release);
        }
    }
}

/// What retention deletes, each named by its process instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evictable {
    /// Ended instances.
    Instances,
    /// The marks of instances whose history was deleted on request.
    Tombstones,
    /// Correlations that outlived their instance.
    Correlations,
}

impl Evictable {
    pub const ALL: [Self; 3] = [Self::Instances, Self::Tombstones, Self::Correlations];
}

/// Up to `limit` instances after `after`, in key order, that retention may
/// have evicted elsewhere.
pub fn evictable(
    store: &ReadStore,
    kind: Evictable,
    after: Option<i64>,
    limit: usize,
) -> rusqlite::Result<Vec<i64>> {
    evictable_page(&store.read_conn(), kind, after, limit)
}

fn evictable_page(
    conn: &Connection,
    kind: Evictable,
    after: Option<i64>,
    limit: usize,
) -> rusqlite::Result<Vec<i64>> {
    // One plain bound for every page, so that each seeks to its first key.
    let Some(from) = after.map_or(Some(i64::MIN), |key| key.checked_add(1)) else {
        return Ok(Vec::new());
    };
    let sql = match kind {
        // `+state`: the index on the state would sort all later keys first.
        Evictable::Instances => format!(
            "SELECT key FROM process_instances WHERE key >= ?1 AND {} \
             ORDER BY key LIMIT ?2",
            crate::store::terminal_state_predicate("+state")
        ),
        Evictable::Tombstones => "SELECT key FROM deleted_process_instances \
             WHERE key >= ?1 ORDER BY key LIMIT ?2"
            .into(),
        Evictable::Correlations => "SELECT DISTINCT instance_key \
             FROM correlated_message_subscriptions c \
             WHERE instance_key >= ?1 AND NOT EXISTS \
               (SELECT 1 FROM process_instances p WHERE p.key = c.instance_key) \
             ORDER BY instance_key LIMIT ?2"
            .into(),
    };
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare(&sql)?;
    let keys = stmt.query_map(params![from, limit], |r| r.get(0))?;
    keys.collect()
}

/// Which of `keys` this store no longer has.
pub fn absent(store: &ReadStore, kind: Evictable, keys: &[i64]) -> rusqlite::Result<Vec<i64>> {
    let table = match kind {
        // Correlations are collected in chunks once the instance is gone, so
        // what is left of them is not comparable.
        Evictable::Instances | Evictable::Correlations => "process_instances",
        Evictable::Tombstones => "deleted_process_instances",
    };
    let conn = store.read_conn();
    let mut stmt = conn.prepare(&format!("SELECT 1 FROM {table} WHERE key = ?1"))?;
    let mut out = Vec::new();
    for key in keys {
        if !stmt.exists([key])? {
            out.push(*key);
        }
    }
    Ok(out)
}

/// The scan's result, once it ended.
type Scan = Arc<Mutex<Option<Result<BTreeMap<String, RowSum>, String>>>>;

/// The running totals of a store's history (see the module docs).
pub struct HistoryTracker {
    hold: HistoryHold,
    plan: Arc<DigestPlan>,
    scan: Scan,
    stop: Arc<AtomicBool>,
}

impl HistoryTracker {
    /// Starts to track the store under `hold`. The rows of the instances in
    /// `excluded` do not count. The scan pins a snapshot, which keeps the WAL
    /// from being reused; past `wal_budget` bytes it gives up.
    pub fn start(
        hold: HistoryHold,
        plan: DigestPlan,
        excluded: HashSet<i64>,
        wal_budget: u64,
    ) -> Result<Self, String> {
        let text = |e: rusqlite::Error| e.to_string();
        // The mover, a recall and a removal change which file holds an instance
        // without a change to the history, and the triggers see one file only.
        // Two equal histories would differ, and moved instances would pass for
        // evicted ones and not be compared at all.
        if hold.store.is_split() {
            return Err(
                "the history of a read model that is split into a hot and a history \
                 store cannot be compared while it is written"
                    .into(),
            );
        }
        let path = hold
            .store
            .path()
            .ok_or("the read model is in memory")?
            .to_path_buf();
        let plan = Arc::new(plan);
        let excluded = Arc::new(excluded);
        let snapshot = open_for_digest(&path).map_err(text)?;
        {
            // The snapshot and the triggers start at the same commit.
            let _barrier = hold.store.copy_barrier();
            if !hold.is_current() {
                return Err(REPLACED.into());
            }
            let conn = hold.store.conn.lock().unwrap_or_else(|e| e.into_inner());
            snapshot
                .execute_batch("BEGIN DEFERRED; SELECT COUNT(*) FROM (SELECT 1 FROM meta LIMIT 1);")
                .map_err(text)?;
            install(&conn, &plan, &excluded).map_err(text)?;
        }
        let tracker = Self {
            hold,
            plan: Arc::clone(&plan),
            scan: Scan::default(),
            stop: Arc::new(AtomicBool::new(false)),
        };
        let (scan, stop) = (Arc::clone(&tracker.scan), Arc::clone(&tracker.stop));
        std::thread::Builder::new()
            .name("history-scan".into())
            .spawn(move || {
                let sums = scan_history(snapshot, &path, &plan, &excluded, stop, wal_budget);
                *scan.lock().unwrap_or_else(|e| e.into_inner()) = Some(sums);
            })
            .map_err(|e| e.to_string())?;
        Ok(tracker)
    }

    /// Whether the scan is done, so that [`Self::totals`] answers at once.
    /// An error means it never will.
    pub fn ready(&self) -> Result<bool, String> {
        if !self.hold.is_current() {
            return Err(REPLACED.into());
        }
        match &*self.scan.lock().unwrap_or_else(|e| e.into_inner()) {
            None => Ok(false),
            Some(Ok(_)) => Ok(true),
            Some(Err(e)) => Err(format!("the history could not be read: {e}")),
        }
    }

    /// The digest of the history as it is now, at the position it names.
    pub fn totals(&self) -> Result<HistoryDigest, String> {
        if !self.ready()? {
            return Err("the history is still being read".into());
        }
        let text = |e: rusqlite::Error| e.to_string();
        let (exported_position, deltas) = {
            let conn = self
                .hold
                .store
                .conn
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // Not a newer tracker's changes.
            if !self.hold.is_current() {
                return Err(REPLACED.into());
            }
            (
                meta_value(&conn, "exported_position")
                    .map_err(text)?
                    .unwrap_or(0),
                read_deltas(&conn).map_err(text)?,
            )
        };
        let scan = self.scan.lock().unwrap_or_else(|e| e.into_inner());
        let Some(Ok(base)) = &*scan else {
            return Err("the history is still being read".into());
        };
        let mut tables = Vec::with_capacity(base.len());
        for (name, sum) in base {
            let (Some(columns), Some(Some(delta))) = (self.plan.tables.get(name), deltas.get(name))
            else {
                return Err(format!("the changes to {name} were not followed"));
            };
            tables.push(finish_table(name, columns, sum.merge(*delta)));
        }
        Ok(HistoryDigest {
            exported_position,
            tables,
            not_compared: self.plan.not_compared.clone(),
        })
    }
}

impl Drop for HistoryTracker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

const REPLACED: &str = "a newer history comparison replaced this one";

fn wal_bytes(db: &Path) -> u64 {
    let wal = PathBuf::from(format!("{}-wal", db.display()));
    std::fs::metadata(wal).map_or(0, |m| m.len())
}

fn scan_history(
    mut snapshot: Connection,
    path: &Path,
    plan: &DigestPlan,
    excluded: &HashSet<i64>,
    stop: Arc<AtomicBool>,
    wal_budget: u64,
) -> Result<BTreeMap<String, RowSum>, String> {
    let db = path.to_path_buf();
    let give_up = move || {
        if stop.load(Ordering::Relaxed) {
            return Some("no longer needed".into());
        }
        let bytes = wal_bytes(&db);
        (bytes > wal_budget)
            .then(|| format!("the WAL grew to {bytes} bytes, past the budget of {wal_budget}"))
    };
    interruptible(&mut snapshot, give_up, |conn| {
        planned_tables(conn, plan)?
            .iter()
            .map(|t| Ok((t.name.to_string(), t.sum(conn, plan, Some(excluded))?)))
            .collect()
    })
}

/// Creates the triggers, which start from zero.
fn install(
    conn: &Connection,
    plan: &DigestPlan,
    excluded: &Arc<HashSet<i64>>,
) -> rusqlite::Result<()> {
    uninstall(conn)?;
    let excluded = Arc::clone(excluded);
    conn.create_scalar_function(
        ADD_FN,
        -1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        move |ctx| {
            // An error here would fail the projection, so an unreadable sum
            // becomes NULL, which `totals` reports.
            let ValueRef::Blob(raw) = ctx.get_raw(0) else {
                return Ok(None);
            };
            let Some(sum) = RowSum::from_bytes(raw) else {
                return Ok(None);
            };
            if is_excluded(ctx.get_raw(2), &excluded) {
                return Ok(Some(raw.to_vec()));
            }
            let row = hash_row((3..ctx.len()).map(|i| Ok(ctx.get_raw(i))))?;
            let sum = if ctx.get_raw(1) == ValueRef::Integer(1) {
                sum.add(row)
            } else {
                sum.remove(row)
            };
            Ok(Some(sum.to_bytes()))
        },
    )?;
    // Without this a REPLACE deletes the old row and fires no trigger.
    conn.execute_batch(&format!(
        "CREATE TEMP TABLE {PRIOR_TABLE} AS \
         SELECT recursive_triggers AS prior FROM pragma_recursive_triggers;"
    ))?;
    conn.pragma_update(None, "recursive_triggers", true)?;
    let mut sql = format!(
        "SAVEPOINT nano_history; \
         CREATE TEMP TABLE {DELTA_TABLE} (name TEXT PRIMARY KEY, nano_sum BLOB) WITHOUT ROWID;"
    );
    for t in planned_tables(conn, plan)? {
        sql += &format!(
            "INSERT INTO {DELTA_TABLE} VALUES ('{}', x'{}');",
            t.name,
            "00".repeat(RowSum::default().to_bytes().len())
        );
        for source in &t.sources {
            let stored = stored_columns(conn, source)?;
            let values = t.select_list(plan, &stored);
            let step = |row: &str, sign: i32| {
                let columns: Vec<String> = stored
                    .iter()
                    .map(|c| format!("{row}.{c} AS {c}", c = quote(c)))
                    .collect();
                let instance = instance_column(source).map_or("NULL".into(), quote);
                let counted = node_local_from(source).map_or(String::new(), |(c, from)| {
                    format!(" AND {row}.{} < {from}", quote(c))
                });
                format!(
                    "UPDATE {DELTA_TABLE} SET nano_sum = \
                       (SELECT {ADD_FN}(nano_sum, {sign}, {instance}, {values}) \
                        FROM (SELECT {})) \
                     WHERE name = '{}'{counted};",
                    columns.join(", "),
                    t.name
                )
            };
            for (op, body) in [
                ("INSERT", step("NEW", 1)),
                ("DELETE", step("OLD", -1)),
                ("UPDATE", step("OLD", -1) + &step("NEW", 1)),
            ] {
                sql += &format!(
                    "CREATE TEMP TRIGGER {TRIGGER_PREFIX}{op}_{source} \
                     AFTER {op} ON main.{} BEGIN {body} END;",
                    quote(source)
                );
            }
        }
    }
    sql += "RELEASE nano_history;";
    conn.execute_batch(&sql).inspect_err(|_| {
        let _ = conn.execute_batch("ROLLBACK TO nano_history; RELEASE nano_history;");
        let _ = uninstall(conn);
    })
}

/// Removes the triggers and what they use, if there are any, and restores the
/// connection's setting.
fn uninstall(conn: &Connection) -> rusqlite::Result<()> {
    let triggers: Vec<String> = {
        let mut stmt = conn.prepare(
            "SELECT name FROM temp.sqlite_master \
             WHERE type = 'trigger' AND substr(name, 1, ?1) = ?2",
        )?;
        let names = stmt.query_map(params![TRIGGER_PREFIX.len() as i64, TRIGGER_PREFIX], |r| {
            r.get(0)
        })?;
        names.collect::<rusqlite::Result<_>>()?
    };
    for name in triggers {
        conn.execute_batch(&format!("DROP TRIGGER temp.{}", quote(&name)))?;
    }
    conn.execute_batch(&format!("DROP TABLE IF EXISTS temp.{DELTA_TABLE}"))?;
    // It holds the excluded instances. Only after the triggers that call it.
    conn.remove_function(ADD_FN, -1)?;
    let installed: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM temp.sqlite_master WHERE type = 'table' AND name = ?1)",
        [PRIOR_TABLE],
        |r| r.get(0),
    )?;
    if installed {
        let prior: bool =
            conn.query_row(&format!("SELECT prior FROM temp.{PRIOR_TABLE}"), [], |r| {
                r.get(0)
            })?;
        conn.pragma_update(None, "recursive_triggers", prior)?;
        conn.execute_batch(&format!("DROP TABLE temp.{PRIOR_TABLE}"))?;
    }
    Ok(())
}

/// How many of the tracker's triggers `store` has.
#[cfg(any(test, feature = "test-hooks"))]
pub fn installed_triggers(store: &ReadStore) -> rusqlite::Result<usize> {
    let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
    conn.query_row(
        "SELECT COUNT(*) FROM temp.sqlite_master \
         WHERE type = 'trigger' AND substr(name, 1, ?1) = ?2",
        params![TRIGGER_PREFIX.len() as i64, TRIGGER_PREFIX],
        |r| r.get::<_, i64>(0),
    )
    .map(|n| usize::try_from(n).unwrap_or(0))
}

/// The change of each table since the install; `None` for one lost track of.
fn read_deltas(conn: &Connection) -> rusqlite::Result<BTreeMap<String, Option<RowSum>>> {
    let mut stmt = conn.prepare(&format!("SELECT name, nano_sum FROM temp.{DELTA_TABLE}"))?;
    let rows = stmt.query_map([], |r| {
        let raw: Option<Vec<u8>> = r.get(1)?;
        Ok((r.get(0)?, raw.and_then(|raw| RowSum::from_bytes(&raw))))
    })?;
    rows.collect()
}

#[cfg(test)]
#[path = "history_tracker/tests.rs"]
mod tests;
