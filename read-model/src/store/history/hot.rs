//! The hot store's side of the split: the `split_*` tables, which hold the
//! ownership record and survive every rebuild of the read model.

use nanobpmn_engine_core::{Key, LOCAL_BITS, MAX_PARTITION_ID};
use rusqlite::{Connection, OptionalExtension, params};

use super::sqlite::{answers, expired_row, purge_row, segment_row, split_keys, unsent};
use super::{Expired, HistoryError, Ownership, PurgeReason, Segment, UnitId};

const DDL: &str = "
CREATE TABLE IF NOT EXISTS split_control (k TEXT PRIMARY KEY, v INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS split_segments (
    id INTEGER PRIMARY KEY, sealed INTEGER NOT NULL, opened_ms INTEGER NOT NULL,
    units INTEGER NOT NULL, bytes INTEGER NOT NULL, min_key INTEGER NOT NULL,
    max_key INTEGER NOT NULL, last_seq INTEGER NOT NULL, applied INTEGER NOT NULL
);
-- Per held instance: where the log created it, its last event, and the log
-- position after which the log must be intact to rebuild it (NULL: unknown).
-- `done`: its state is terminal. The index keeps a batch's cost independent of
-- how many completed instances wait.
CREATE TABLE IF NOT EXISTS split_instances (
    key INTEGER PRIMARY KEY, created INTEGER NOT NULL, revision INTEGER NOT NULL, pin INTEGER,
    done INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_split_instances_done ON split_instances(pin) WHERE done = 1;
CREATE TABLE IF NOT EXISTS split_ancestors (
    key INTEGER NOT NULL, ancestor INTEGER NOT NULL, PRIMARY KEY (key, ancestor)
);
CREATE INDEX IF NOT EXISTS idx_split_ancestors ON split_ancestors(ancestor);
-- `revoked`: the log lost that instance, and another one has its key now.
CREATE TABLE IF NOT EXISTS split_tombstones (
    key INTEGER PRIMARY KEY, version INTEGER NOT NULL, revoked INTEGER NOT NULL DEFAULT 0
);
-- Unique: a reader that takes the deletions in pages goes on after a version.
CREATE UNIQUE INDEX IF NOT EXISTS idx_split_tombstones ON split_tombstones(version);
-- One row per unit retention dropped. Never pruned: only this tells an expired
-- instance from a lost one.
CREATE TABLE IF NOT EXISTS split_expired (
    kind INTEGER NOT NULL, key INTEGER NOT NULL, sub INTEGER NOT NULL, segment INTEGER NOT NULL,
    revision INTEGER NOT NULL, version INTEGER NOT NULL, revoked INTEGER NOT NULL,
    PRIMARY KEY (kind, key, sub)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_split_expired ON split_expired(version);
CREATE TABLE IF NOT EXISTS split_purges (
    kind INTEGER NOT NULL, key INTEGER NOT NULL, sub INTEGER NOT NULL,
    upto_seq INTEGER NOT NULL, version INTEGER NOT NULL, recalled INTEGER NOT NULL,
    PRIMARY KEY (kind, key, sub)
);
-- Late events for an instance that may be in a listed but unreadable segment.
CREATE TABLE IF NOT EXISTS split_changes (
    position INTEGER PRIMARY KEY, key INTEGER NOT NULL, now_ms INTEGER NOT NULL,
    event TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_split_changes ON split_changes(key);
-- Consumption-time definitions the message's partition has not stored yet. The
-- log has the consumption at `position`, or if not `exact`, there or before.
CREATE TABLE IF NOT EXISTS split_answers_out (
    message_key INTEGER NOT NULL, subscription_key INTEGER NOT NULL,
    instance_key INTEGER NOT NULL, definition TEXT, ancestors TEXT NOT NULL,
    position INTEGER NOT NULL, exact INTEGER NOT NULL,
    PRIMARY KEY (message_key, subscription_key)
);
CREATE INDEX IF NOT EXISTS idx_split_answers_out ON split_answers_out(instance_key);
-- Only during a rebuild: consumptions of messages of other partitions by
-- instances that started below the log's floor. The engine brings those only at
-- the end, with the definition they have then. `definition`: the one a
-- migration before the consumption set. `migrated`: one followed it.
CREATE TABLE IF NOT EXISTS split_unresolved (
    message_key INTEGER NOT NULL, subscription_key INTEGER NOT NULL,
    instance_key INTEGER NOT NULL, position INTEGER NOT NULL,
    definition TEXT, migrated INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (message_key, subscription_key)
);
CREATE INDEX IF NOT EXISTS idx_split_unresolved ON split_unresolved(instance_key);
-- Only during a rebuild: the definition such an instance last migrated to.
CREATE TABLE IF NOT EXISTS split_unresolved_definitions (
    instance_key INTEGER PRIMARY KEY, definition TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS split_answers_in (
    message_key INTEGER NOT NULL, subscription_key INTEGER NOT NULL,
    instance_key INTEGER NOT NULL, definition TEXT, ancestors TEXT NOT NULL,
    PRIMARY KEY (message_key, subscription_key)
);
CREATE INDEX IF NOT EXISTS idx_split_answers_in ON split_answers_in(instance_key);
-- The log must reach back to `pin` to bring a remote correlation again (NULL:
-- unknown). Every remote correlation here has a row.
CREATE TABLE IF NOT EXISTS split_correlation_pins (
    message_key INTEGER NOT NULL, subscription_key INTEGER NOT NULL, pin INTEGER,
    PRIMARY KEY (message_key, subscription_key)
);
CREATE INDEX IF NOT EXISTS idx_split_correlation_pins ON split_correlation_pins(pin);
-- The last batch of a segment that the archive acknowledged. Per segment, as
-- the age limit does not take them in order. `archived_seq` in `split_control`
-- is from before this table: everything up to there is archived too.
CREATE TABLE IF NOT EXISTS split_segment_archived (
    segment INTEGER PRIMARY KEY, seq INTEGER NOT NULL
);
-- The archive target that acknowledged what `split_segment_archived` and
-- `archived_seq` record. Another or an unknown target has none of it.
CREATE TABLE IF NOT EXISTS split_archive_target (
    k INTEGER PRIMARY KEY CHECK (k = 0), identity TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS split_peers (partition INTEGER PRIMARY KEY, version INTEGER NOT NULL);
";

/// Control: every consumption the log has up to here was answered, or its answer
/// is in `split_answers_out`. Kept from before a rebuild until its end.
pub(super) const ANSWERED: &str = "answered_position";

/// Control: `1` while there must be a file with incomplete records. Set before
/// the takeover makes it, cleared before retention deletes it.
pub(super) const INCOMPLETE: &str = "incomplete";

/// What lives on read-model tables, which every rebuild drops.
fn triggers() -> String {
    let terminal = crate::store::terminal_state_predicate("NEW.state");
    let evictable = crate::store::evictable_terminal_predicate("state");
    format!(
        "
CREATE INDEX IF NOT EXISTS idx_split_completed ON process_instances(end_date_ms, key)
    WHERE {evictable};
-- The orphan sweep changes a state outside an export.
DROP TRIGGER IF EXISTS split_done;
CREATE TRIGGER split_done AFTER UPDATE OF state ON process_instances
WHEN NEW.state <> OLD.state
BEGIN
    UPDATE split_instances SET done = {terminal} WHERE key = NEW.key;
END;
DROP TRIGGER IF EXISTS split_lineage;
CREATE TRIGGER split_lineage AFTER INSERT ON process_instances
WHEN NEW.parent_process_instance_key IS NOT NULL
BEGIN
    INSERT OR IGNORE INTO split_ancestors
        SELECT NEW.key, NEW.parent_process_instance_key
        UNION SELECT NEW.key, ancestor FROM split_ancestors
              WHERE key = NEW.parent_process_instance_key;
END;
-- Keys are minted as MAX + 1, and the largest may have moved to the history.
DROP TRIGGER IF EXISTS split_decision_key;
CREATE TRIGGER split_decision_key AFTER INSERT ON decision_instances
WHEN NEW.decision_instance_key <= COALESCE(
    (SELECT v FROM split_control WHERE k = 'decision_key'), 0)
  AND NOT EXISTS (SELECT 1 FROM split_control WHERE k = 'recalling' AND v = 1)
BEGIN
    UPDATE decision_instances
        SET decision_instance_key = 1 + (SELECT v FROM split_control WHERE k = 'decision_key')
        WHERE eval_instance_key = NEW.eval_instance_key;
END;
-- So are the rowids of the correlations.
DROP TRIGGER IF EXISTS split_correlation_rowid;
CREATE TRIGGER split_correlation_rowid AFTER INSERT ON correlated_message_subscriptions
WHEN NEW.rowid <= COALESCE(
    (SELECT v FROM split_control WHERE k = 'correlation_rowid'), 0)
  AND NOT EXISTS (SELECT 1 FROM split_control WHERE k = 'recalling' AND v = 1)
BEGIN
    UPDATE correlated_message_subscriptions
        SET rowid = 1 + (SELECT v FROM split_control WHERE k = 'correlation_rowid')
        WHERE message_key = NEW.message_key AND subscription_key = NEW.subscription_key;
END;
"
    )
}

/// SQL for "this message key belongs to another partition".
pub(super) fn foreign(column: &str, partition: u64) -> String {
    format!("(({column} >> {LOCAL_BITS}) & {MAX_PARTITION_ID}) <> {partition}")
}

/// The last batch of `segment` that is archived.
pub(super) fn archived(conn: &Connection, segment: u64) -> rusqlite::Result<u64> {
    let own: i64 = conn
        .prepare_cached(
            "SELECT COALESCE(MAX(seq), 0) FROM split_segment_archived WHERE segment = ?1",
        )?
        .query_row([segment as i64], |r| r.get(0))?;
    Ok(own.max(control(conn, "archived_seq")?) as u64)
}

pub(super) fn set_archived(conn: &Connection, segment: u64, seq: u64) -> rusqlite::Result<()> {
    conn.prepare_cached("INSERT OR REPLACE INTO split_segment_archived VALUES (?1, ?2)")?
        .execute([segment as i64, seq as i64])?;
    Ok(())
}

/// Makes the acknowledgements recorded so far belong to `identity`. When they
/// belong to another target, or to one not known (a record from before this
/// table), they are forgotten: that target's acknowledgements say nothing of
/// what `identity` holds, so every batch is sent to it again.
pub(super) fn claim_archive_target(conn: &Connection, identity: &str) -> rusqlite::Result<bool> {
    let known: Option<String> = conn
        .prepare_cached("SELECT identity FROM split_archive_target WHERE k = 0")?
        .query_row([], |r| r.get(0))
        .optional()?;
    if known.as_deref() == Some(identity) {
        return Ok(false);
    }
    conn.execute("DELETE FROM split_segment_archived", [])?;
    set(conn, "archived_seq", 0)?;
    conn.execute(
        "INSERT OR REPLACE INTO split_archive_target (k, identity) VALUES (0, ?1)",
        [identity],
    )?;
    Ok(true)
}

pub(super) fn forget_archived(conn: &Connection, segment: u64) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM split_segment_archived WHERE segment = ?1",
        [segment as i64],
    )?;
    Ok(())
}

/// Creates what is missing. Idempotent.
pub(super) fn ensure(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(DDL)?;
    conn.execute_batch(super::ranges::DDL)?;
    conn.execute_batch(super::age_clock::DDL)?;
    conn.execute_batch(&triggers())
}

/// Records what no event brought: the instances and remote correlations from
/// before the split, and the instances seeded from the engine's state. The log
/// position that brings them again is unknown.
pub(in crate::store) fn adopt_rows(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        &format!(
            "INSERT OR IGNORE INTO split_instances (key, created, revision, pin, done) \
             SELECT key, 0, 0, NULL, {} FROM process_instances",
            crate::store::terminal_state_predicate("state")
        ),
        [],
    )?;
    conn.execute(
        &format!(
            "INSERT OR IGNORE INTO split_correlation_pins \
             SELECT message_key, subscription_key, NULL FROM correlated_message_subscriptions \
             WHERE {}",
            foreign("instance_key", control(conn, "partition")? as u64)
        ),
        [],
    )?;
    Ok(())
}

/// `INSERT` of the definitions still to be sent for the consumptions among
/// `message_correlation_definitions d` that `filter` selects. `?1` and `?2` are
/// `position` and `exact` of `split_answers_out`.
fn queue_answers_sql(filter: &str) -> String {
    format!(
        "INSERT OR IGNORE INTO split_answers_out \
         SELECT d.message_key, d.subscription_key, d.instance_key, d.process_definition_key, \
         COALESCE((SELECT group_concat(ancestor) FROM split_ancestors a \
                   WHERE a.key = d.instance_key), ''), ?1, ?2 \
         FROM message_correlation_definitions d WHERE {filter}"
    )
}

/// Queues the definition of the consumption the log has at `position`, for the
/// partition of its message.
pub(super) fn queue_answer(
    conn: &Connection,
    message_key: Key,
    subscription_key: Key,
    position: u64,
) -> rusqlite::Result<()> {
    conn.prepare_cached(&queue_answers_sql(
        "d.message_key = ?3 AND d.subscription_key = ?4",
    ))?
    .execute(params![
        position as i64,
        true,
        message_key as i64,
        subscription_key as i64
    ])?;
    Ok(())
}

/// Records the consumption at `position` when the instance is not here to say
/// which definition it has. [`super::recovery`] answers it.
pub(super) fn note_unresolved(
    conn: &Connection,
    message_key: Key,
    subscription_key: Key,
    instance_key: Key,
    position: u64,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT OR IGNORE INTO split_unresolved \
         SELECT ?1, ?2, ?3, ?4, \
         (SELECT definition FROM split_unresolved_definitions WHERE instance_key = ?3), 0 \
         WHERE NOT EXISTS (SELECT 1 FROM message_correlation_definitions \
                           WHERE message_key = ?1 AND subscription_key = ?2) \
         AND NOT EXISTS (SELECT 1 FROM split_answers_out \
                         WHERE message_key = ?1 AND subscription_key = ?2)",
    )?
    .execute([message_key, subscription_key, instance_key, position].map(|v| v as i64))?;
    Ok(())
}

/// Follows a migration to `definition` of an instance that is not here.
pub(super) fn note_unresolved_migration(
    conn: &Connection,
    instance_key: Key,
    definition: Key,
) -> rusqlite::Result<()> {
    conn.prepare_cached("UPDATE split_unresolved SET migrated = 1 WHERE instance_key = ?1")?
        .execute([instance_key as i64])?;
    conn.prepare_cached(
        "INSERT OR REPLACE INTO split_unresolved_definitions \
         SELECT ?1, ?2 WHERE NOT EXISTS (SELECT 1 FROM process_instances WHERE key = ?1)",
    )?
    .execute(params![instance_key as i64, definition.to_string()])?;
    Ok(())
}

/// Empties what only a rebuild uses.
pub(super) fn forget_unresolved(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("DELETE FROM split_unresolved; DELETE FROM split_unresolved_definitions;")
}

/// Queues the definitions of every consumption from before the split. The log
/// has them somewhere up to the cursor.
pub(super) fn queue_existing_answers(conn: &Connection, partition: u64) -> rusqlite::Result<()> {
    conn.execute(
        &queue_answers_sql(&foreign("d.message_key", partition)),
        params![exported(conn)? as i64, false],
    )?;
    Ok(())
}

/// Whether the split owns part of this store.
pub(in crate::store) fn is_split(conn: &Connection) -> rusqlite::Result<bool> {
    crate::store::table_exists(conn, "split_control")
}

/// Called inside the transaction that is about to wipe the read-model tables:
/// the old copy of an instance that was taken back counts again, because the
/// newer rows go. The replay brings the late change once more.
pub(in crate::store) fn before_wipe(conn: &Connection) -> rusqlite::Result<()> {
    if is_split(conn)? && crate::store::table_exists(conn, "process_instances")? {
        if control(conn, "rebuilding")? == 0 {
            set(conn, ANSWERED, exported(conn)? as i64)?;
        }
        conn.execute(
            "DELETE FROM split_purges WHERE recalled = 1 AND kind = 0 \
             AND key IN (SELECT key FROM process_instances)",
            [],
        )?;
    }
    Ok(())
}

/// Called inside the transaction that wiped and recreated the read-model
/// tables: forgets what described the wiped rows, keeps every ownership fact.
pub(in crate::store) fn after_wipe(conn: &Connection) -> rusqlite::Result<()> {
    if !is_split(conn)? {
        return Ok(());
    }
    conn.execute_batch(
        "DELETE FROM split_instances; DELETE FROM split_ancestors; DELETE FROM split_changes; \
         DELETE FROM split_correlation_pins;",
    )?;
    ensure(conn)?;
    forget_unresolved(conn)?;
    // Readers must not take the empty store for a complete one.
    set(conn, "rebuilding", 1)?;
    conn.execute(
        "INSERT OR IGNORE INTO deleted_process_instances (key, deleted_at_ms) \
         SELECT key, 0 FROM split_tombstones WHERE revoked = 0",
        [],
    )?;
    mark_format(conn)
}

/// Marks the store so that a build or a configuration without the split
/// refuses it (L5).
pub(super) fn mark_format(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO meta (k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
        params![
            crate::store::REQUIRED_FORMAT_KEY,
            crate::store::SPLIT_FORMAT
        ],
    )?;
    Ok(())
}

pub(in crate::store) fn control(conn: &Connection, k: &str) -> rusqlite::Result<i64> {
    Ok(conn
        .prepare_cached("SELECT v FROM split_control WHERE k = ?1")?
        .query_row([k], |r| r.get(0))
        .optional()?
        .unwrap_or(0))
}

pub(super) fn set(conn: &Connection, k: &str, v: i64) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO split_control (k, v) VALUES (?1, ?2) \
         ON CONFLICT(k) DO UPDATE SET v = excluded.v",
    )?
    .execute(params![k, v])?;
    Ok(())
}

/// A new removal version, for a purge or tombstone written with it.
pub(super) fn bump_version(conn: &Connection) -> rusqlite::Result<u64> {
    let v = control(conn, "version")? + 1;
    set(conn, "version", v)?;
    Ok(v as u64)
}

pub(super) fn exported(conn: &Connection) -> rusqlite::Result<u64> {
    conn.query_row(
        "SELECT v FROM main.meta WHERE k = 'exported_position'",
        [],
        |r| r.get::<_, i64>(0).map(|v| v.max(0) as u64),
    )
}

/// Runs `body` in a transaction that is synced to disk when it commits.
pub(super) fn durably<T>(
    conn: &mut Connection,
    body: impl FnOnce(&Connection) -> Result<T, HistoryError>,
) -> Result<T, HistoryError> {
    let sync: i64 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
    conn.pragma_update(None, "synchronous", super::sqlite::durable())?;
    let result = (|| {
        let tx = conn.transaction()?;
        let out = body(&tx)?;
        tx.commit()?;
        Ok(out)
    })();
    conn.pragma_update(None, "synchronous", sync)?;
    result
}

/// Whether a terminal row has an unknown pin, and the smallest known one. Two
/// facts: an unknown pin must not hide a known one, which still holds the log.
pub(super) const TERMINAL_PINS: &str = "SELECT \
     EXISTS (SELECT 1 FROM split_instances INDEXED BY idx_split_instances_done \
             WHERE done = 1 AND pin IS NULL), \
     (SELECT pin FROM split_instances INDEXED BY idx_split_instances_done \
      WHERE done = 1 AND pin IS NOT NULL ORDER BY pin LIMIT 1)";

fn terminal_pins(conn: &Connection) -> rusqlite::Result<(bool, Option<i64>)> {
    conn.prepare_cached(TERMINAL_PINS)?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))
}

/// Compares the indexed answer in [`ownership`] with the rows themselves.
#[cfg(debug_assertions)]
fn check_terminal_pins(conn: &Connection) -> rusqlite::Result<()> {
    let scanned: (bool, Option<i64>) = conn.query_row(
        &format!(
            "SELECT COUNT(*) > COUNT(i.pin), MIN(i.pin) FROM process_instances p \
             LEFT JOIN split_instances i ON i.key = p.key WHERE {}",
            crate::store::terminal_state_predicate("p.state")
        ),
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    debug_assert_eq!(
        terminal_pins(conn)?,
        scanned,
        "split_instances.done is out of date"
    );
    Ok(())
}

/// [`TERMINAL_PINS`] of the remote correlations still here.
pub(super) const CORRELATION_PINS: &str = "SELECT \
     EXISTS (SELECT 1 FROM split_correlation_pins WHERE pin IS NULL), \
     (SELECT pin FROM split_correlation_pins WHERE pin IS NOT NULL ORDER BY pin LIMIT 1)";

/// Whether something only this store has needs the log from an unknown position,
/// and the position after which the rest of it does, at most `cursor`.
fn log_needs(conn: &Connection, cursor: u64) -> rusqlite::Result<(bool, u64)> {
    // Rows only this store has. Unknown pins cannot hold the log.
    let (unknown, pinned) = terminal_pins(conn)?;
    let queued: Option<i64> = conn
        .prepare_cached("SELECT MIN(position) - 1 FROM split_changes")?
        .query_row([], |r| r.get(0))?;
    let (unknown_correlation, correlations): (bool, Option<i64>) = conn
        .prepare_cached(CORRELATION_PINS)?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let needed = [pinned, queued, correlations]
        .into_iter()
        .flatten()
        .map(|p| p.max(0) as u64)
        .fold(cursor, u64::min);
    Ok((unknown || unknown_correlation, needed))
}

/// How many batches were released, and [`Ownership::log_bound`], as of now.
pub(super) fn log_bound(conn: &Connection) -> rusqlite::Result<(u64, u64)> {
    #[cfg(debug_assertions)]
    check_terminal_pins(conn)?;
    let incomplete = control(conn, "recovering")? != 0 || control(conn, "rebuilding")? != 0;
    let needed = log_needs(conn, exported(conn)?)?.1;
    Ok((
        control(conn, "committed_seq")? as u64,
        if incomplete { 0 } else { needed },
    ))
}

/// The ownership record, with the tombstones and expiries newer than `since`;
/// `None` for none at all.
pub(super) fn ownership(conn: &Connection, since: Option<u64>) -> rusqlite::Result<Ownership> {
    #[cfg(debug_assertions)]
    check_terminal_pins(conn)?;
    ownership_in_batch(conn, since)
}

/// [`ownership`] inside a batch, which records where its instances came from
/// only at its end: the log bounds are those of before the batch.
pub(super) fn ownership_in_batch(
    conn: &Connection,
    since: Option<u64>,
) -> rusqlite::Result<Ownership> {
    let n = |k: &str| control(conn, k).map(|v| v as u64);
    let cursor = exported(conn)?;
    let (unknown, needed) = log_needs(conn, cursor)?;
    let recovering = n("recovering")? != 0;
    let rebuilding = n("rebuilding")? != 0;
    Ok(Ownership {
        store_id: control(conn, "store_id")?,
        epoch: n("epoch")?,
        version: n("version")?,
        confirmations: n("confirmations")?,
        committed_seq: n("committed_seq")?,
        next_seq: n("next_seq")?,
        next_segment: n("next_segment")?,
        cursor: if rebuilding {
            cursor.min(n(ANSWERED)?)
        } else {
            cursor
        },
        high_position: n("high_position")?.max(cursor),
        safe_position: if unknown || recovering { 0 } else { needed },
        log_bound: if recovering || rebuilding { 0 } else { needed },
        incomplete: n(INCOMPLETE)? != 0,
        segments: segments(conn)?,
        purges: conn
            .prepare_cached("SELECT * FROM split_purges")?
            .query_map([], purge_row)?
            .collect::<rusqlite::Result<_>>()?,
        tombstones: match since {
            Some(v) => conn
                .prepare_cached(
                    "SELECT key, version FROM split_tombstones WHERE version > ?1 AND revoked = 0",
                )?
                .query_map([v as i64], |r| {
                    Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64))
                })?
                .collect::<rusqlite::Result<_>>()?,
            None => Default::default(),
        },
        revoked_tombstones: match since {
            Some(v) => conn
                .prepare_cached(
                    "SELECT key FROM split_tombstones WHERE version > ?1 AND revoked = 1",
                )?
                .query_map([v as i64], |r| r.get::<_, i64>(0).map(|k| k as Key))?
                .collect::<rusqlite::Result<_>>()?,
            None => Vec::new(),
        },
        expired: match since {
            Some(v) => conn
                .prepare_cached("SELECT * FROM split_expired WHERE version > ?1")?
                .query_map([v as i64], expired_row)?
                .collect::<rusqlite::Result<_>>()?,
            None => Vec::new(),
        },
        answers: answers(conn, "split_answers_in")?,
        unsent: unsent(conn, "split_answers_out")?,
    })
}

pub(super) fn segments(conn: &Connection) -> rusqlite::Result<Vec<Segment>> {
    conn.prepare_cached("SELECT * FROM split_segments ORDER BY id")?
        .query_map([], segment_row)?
        .collect()
}

pub(super) fn put_segment(conn: &Connection, s: &Segment) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO split_segments VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![
            s.id as i64,
            s.sealed,
            s.opened_ms,
            s.units as i64,
            s.bytes as i64,
            s.min_key,
            s.max_key,
            s.last_seq as i64,
            s.applied as i64
        ],
    )?;
    Ok(())
}

/// Hides every copy of `id` up to now. A retraction is never softened.
pub(super) fn purge(conn: &Connection, id: UnitId, reason: PurgeReason) -> rusqlite::Result<()> {
    let (kind, key, sub) = id.parts();
    let version = bump_version(conn)?;
    conn.execute(
        "INSERT INTO split_purges VALUES (?1, ?2, ?3, \
         (SELECT COALESCE(MAX(v), 0) FROM split_control WHERE k = 'committed_seq'), ?4, ?5) \
         ON CONFLICT(kind, key, sub) DO UPDATE SET upto_seq = excluded.upto_seq, \
         version = excluded.version, recalled = MIN(recalled, excluded.recalled)",
        params![
            kind,
            key,
            sub,
            version as i64,
            reason == PurgeReason::Recalled
        ],
    )?;
    Ok(())
}

pub(super) fn ancestors(conn: &Connection, key: Key) -> rusqlite::Result<Vec<Key>> {
    conn.prepare_cached("SELECT ancestor FROM split_ancestors WHERE key = ?1 ORDER BY ancestor")?
        .query_map([key as i64], |r| r.get::<_, i64>(0).map(|k| k as Key))?
        .collect()
}

/// Whether `key` or one of its `ancestors` was deleted.
pub(super) fn tombstoned(conn: &Connection, key: Key, ancestors: &[Key]) -> rusqlite::Result<bool> {
    let mut stmt =
        conn.prepare_cached("SELECT 1 FROM split_tombstones WHERE key = ?1 AND revoked = 0")?;
    for k in std::iter::once(&key).chain(ancestors) {
        if stmt.exists([*k as i64])? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether retention dropped `id`.
pub(super) fn expired(conn: &Connection, id: UnitId) -> rusqlite::Result<bool> {
    let (kind, key, sub) = id.parts();
    conn.prepare_cached(
        "SELECT 1 FROM split_expired WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND revoked = 0",
    )?
    .exists([kind, key, sub])
}

pub(super) fn put_expired(conn: &Connection, table: &str, e: &Expired) -> rusqlite::Result<()> {
    let (kind, key, sub) = e.id.parts();
    conn.prepare_cached(&format!(
        "INSERT OR REPLACE INTO {table} VALUES (?1,?2,?3,?4,?5,?6,?7)"
    ))?
    .execute(params![
        kind,
        key,
        sub,
        e.segment as i64,
        e.revision as i64,
        e.version as i64,
        e.revoked
    ])?;
    Ok(())
}

/// The engine runs `id` although it expired: the evidence is from a lost
/// lineage.
pub(super) fn revoke_expiry(conn: &Connection, id: UnitId) -> rusqlite::Result<()> {
    if expired(conn, id)? {
        let version = bump_version(conn)?;
        let (kind, key, sub) = id.parts();
        conn.execute(
            "UPDATE split_expired SET revoked = 1, version = ?4 \
             WHERE kind = ?1 AND key = ?2 AND sub = ?3",
            [kind, key, sub, version as i64],
        )?;
    }
    Ok(())
}

/// The log lost everything after `end`: what expired with an event from there
/// may exist again, as the log now has it.
pub(super) fn revoke_lost_expiries(conn: &Connection, end: u64) -> rusqlite::Result<()> {
    let version = bump_version(conn)?;
    conn.execute(
        "UPDATE split_expired SET revoked = 1, version = ?2 WHERE revision > ?1 AND revoked = 0",
        params![end as i64, version as i64],
    )?;
    Ok(())
}

/// Whether a segment may still hold copies that are void.
pub(in crate::store) fn removals_pending(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM split_purges) OR EXISTS ( \
           SELECT 1 FROM split_tombstones WHERE revoked = 0 AND version > \
           (SELECT COALESCE(MIN(applied), ?1) FROM split_segments))",
        [i64::MAX],
        |r| r.get(0),
    )
}

/// Records the deletion of `key`; `false` when it was recorded before.
pub(super) fn tombstone(conn: &Connection, key: Key) -> rusqlite::Result<bool> {
    if tombstoned(conn, key, &[])? {
        return Ok(false);
    }
    let version = bump_version(conn)?;
    conn.execute(
        "INSERT INTO split_tombstones VALUES (?1, ?2, 0) \
         ON CONFLICT(key) DO UPDATE SET version = excluded.version, revoked = 0",
        params![key as i64, version as i64],
    )?;
    Ok(true)
}

/// [`tombstone`] for an instance of this partition that an ancestor's deletion
/// reached. Reads of the archive go by the table that this also fills.
pub(super) fn tombstone_descendant(
    conn: &Connection,
    key: Key,
    now_ms: u64,
) -> rusqlite::Result<bool> {
    conn.execute(
        "INSERT OR IGNORE INTO deleted_process_instances (key, deleted_at_ms) VALUES (?1, ?2)",
        params![key as i64, now_ms as i64],
    )?;
    tombstone(conn, key)
}

/// [`tombstone_descendant`] when the deletion of one of `ancestors` came
/// before. It has the time of the first deletion that reached it, its own
/// included, so replicas agree whenever each of them finds the descendant. The
/// versions have the order of the deletions; the times need not, because the
/// clock may go back. `now_ms` is only for a deletion without an entry, as one
/// of another partition.
pub(super) fn tombstone_found_later(
    conn: &Connection,
    key: Key,
    ancestors: &[Key],
    now_ms: u64,
) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare_cached(
        "SELECT t.version, d.deleted_at_ms FROM split_tombstones t \
         JOIN deleted_process_instances d USING (key) WHERE t.key = ?1 AND t.revoked = 0",
    )?;
    let mut first: Option<(i64, i64)> = None;
    for k in std::iter::once(&key).chain(ancestors) {
        let deletion = stmt
            .query_row([*k as i64], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        first = first.into_iter().chain(deletion).min();
    }
    if let Some((_, at)) = first {
        // Its own deletion may have come in between.
        conn.prepare_cached(
            "UPDATE deleted_process_instances SET deleted_at_ms = ?2 \
             WHERE key = ?1 AND deleted_at_ms <> ?2",
        )?
        .execute([key as i64, at])?;
    }
    tombstone_descendant(conn, key, first.map_or(now_ms, |(_, at)| at.max(0) as u64))
}

/// The log creates `key` at a position it never had before in this lineage.
/// Whatever the history says about that key is of an instance the log lost, so
/// none of it counts from here on: no copy, whichever way it got there and
/// whatever its revision, no expiry and no deletion.
pub(super) fn supersede(conn: &Connection, key: Key) -> rusqlite::Result<()> {
    let id = UnitId::Instance(key);
    // By the key ranges alone: this needs no history file, so one that cannot
    // be read hides its copy too.
    let maybe_held = conn
        .prepare_cached("SELECT 1 FROM split_segments WHERE ?1 BETWEEN min_key AND max_key")?
        .exists([key as i64])?;
    if maybe_held {
        purge(conn, id, PurgeReason::Retracted)?;
    }
    revoke_expiry(conn, id)?;
    if tombstoned(conn, key, &[])? {
        let version = bump_version(conn)?;
        conn.execute(
            "UPDATE split_tombstones SET revoked = 1, version = ?2 WHERE key = ?1",
            params![key as i64, version as i64],
        )?;
        conn.execute(
            "DELETE FROM deleted_process_instances WHERE key = ?1",
            [key as i64],
        )?;
    }
    Ok(())
}

/// Removes the rows `key`'s deletion reaches here: its own, its descendants',
/// and the remote correlations of all of them. Records the deletion of each
/// instance it reaches, because their lineage goes with the rows. Returns the
/// instances it reached.
pub(super) fn delete_tree(conn: &Connection, key: Key, now_ms: u64) -> rusqlite::Result<Vec<Key>> {
    let mut doomed: Vec<Key> = vec![key];
    doomed.extend(
        conn.prepare_cached("SELECT key FROM split_ancestors WHERE ancestor = ?1")?
            .query_map([key as i64], |r| r.get::<_, i64>(0).map(|k| k as Key))?
            .collect::<rusqlite::Result<Vec<_>>>()?,
    );
    let remote: Vec<(i64, i64, i64, String)> = conn
        .prepare_cached(
            "SELECT message_key, subscription_key, instance_key, ancestors FROM split_answers_in",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (m, s, k, ancestors) in remote {
        if k as Key == key || split_keys(&ancestors).contains(&key) {
            let id = UnitId::Correlation(m as Key, s as Key);
            tombstone(conn, k as Key)?;
            super::codec::delete_rows(conn, id)?;
            unpin_correlation(conn, id)?;
            conn.execute(
                "DELETE FROM split_answers_in WHERE message_key = ?1 AND subscription_key = ?2",
                params![m, s],
            )?;
        }
    }
    let unanswered: Vec<(i64, i64)> = conn
        .prepare_cached(
            "SELECT message_key, subscription_key FROM split_correlation_pins \
             JOIN correlated_message_subscriptions USING (message_key, subscription_key) \
             WHERE instance_key = ?1",
        )?
        .query_map([key as i64], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (m, s) in unanswered {
        let id = UnitId::Correlation(m as Key, s as Key);
        super::codec::delete_rows(conn, id)?;
        unpin_correlation(conn, id)?;
    }
    for &k in &doomed {
        // The projection removed the root's rows, and then wrote the audit
        // entry of the deletion, which outlives them.
        if k != key {
            super::codec::delete_rows(conn, UnitId::Instance(k))?;
            tombstone_descendant(conn, k, now_ms)?;
        } else {
            tombstone(conn, k)?;
        }
        forget(conn, k)?;
    }
    Ok(doomed)
}

/// The log need not bring `id` again.
pub(super) fn unpin_correlation(conn: &Connection, id: UnitId) -> rusqlite::Result<()> {
    let (_, m, s) = id.parts();
    conn.prepare_cached(
        "DELETE FROM split_correlation_pins WHERE message_key = ?1 AND subscription_key = ?2",
    )?
    .execute([m, s])?;
    Ok(())
}

/// Drops the bookkeeping of an instance this store no longer holds.
pub(super) fn forget(conn: &Connection, key: Key) -> rusqlite::Result<()> {
    conn.prepare_cached("DELETE FROM split_instances WHERE key = ?1")?
        .execute([key as i64])?;
    conn.prepare_cached("DELETE FROM split_ancestors WHERE key = ?1")?
        .execute([key as i64])?;
    Ok(())
}
