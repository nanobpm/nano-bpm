//! Opening the split, and proving who owns what after the hot store was lost,
//! rebuilt or replaced (H5, H6, L5).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::Ordering;

use nanobpmn_engine_core::{Event, Key};
use rusqlite::{Connection, OptionalExtension, params};

use super::projection::{Route, SplitBatch, next_queued};
use super::split::{LogRange, Split, SplitConfig, is_owned, is_visible};
use super::{
    CorrelationAnswer, HistoryError, HistoryStore, HistoryView, Ownership, Purge, PurgeReason,
    Scope, UnitId, UnsentAnswer, codec, hot, incomplete, sqlite,
};
use crate::audit_log::AUDIT_FAIL_KEY_BASE;
use crate::store::{ReadStore, now_ms, partition_of, terminal_state_predicate};

fn unproven(why: impl Into<String>) -> HistoryError {
    HistoryError::OwnershipUnproven(why.into())
}

/// A random, never-zero number for a new pair of stores.
fn new_store_id() -> i64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(now_ms());
    ((h.finish() >> 1) as i64).max(1)
}

/// Whether the file at `path` is a store the split owns.
pub(super) fn is_split_file(path: &Path) -> Result<bool, HistoryError> {
    if !crate::store::archive_present(path)? {
        return Ok(false);
    }
    Ok(hot::is_split(&Connection::open(path)?)?)
}

/// What ends a rebuild once the whole log was replayed.
pub struct ReplayEnd {
    /// The engine as of the end of that log.
    pub state: Option<nanobpmn_engine_core::State>,
    /// The instances the log completed.
    pub completed: Vec<Key>,
}

impl ReadStore {
    /// Opens the store at `path` with the split and the embedded history next
    /// to it. `log` is the part of the log that exists.
    pub fn open_split(
        path: &Path,
        config: SplitConfig,
        log: LogRange,
        reserve: u64,
        free_space: sqlite::FreeSpace,
    ) -> Result<Self, HistoryError> {
        let history = sqlite::SqliteHistory::beside(path, reserve, free_space);
        Self::open_split_with(path, config, log, Box::new(history))
    }

    /// [`Self::open_split`] with any history store.
    pub fn open_split_with(
        path: &Path,
        config: SplitConfig,
        log: LogRange,
        history: Box<dyn HistoryStore>,
    ) -> Result<Self, HistoryError> {
        // Before anything changes: every hand-off relies on it.
        sqlite::sync_parent(path)?;
        Self::open_with_split(path, Split::new(history, config, log))
    }

    pub(super) fn open_with_split(path: &Path, split: Split) -> Result<Self, HistoryError> {
        let archive = incomplete::archive_beside(path)?;
        if let Some(archive) = &archive {
            incomplete::settle_archive(path, archive, &split)?;
        }
        // Attached first: opening may have to wipe the store, and then the split
        // decides whether that loses anything.
        let store = Self::open_for_split(path, split)?;
        let (split, _) = store.split_on()?;
        store.join_history(split, archive.is_some())?;
        // Only now: the copies it gives up are the only ones left if the hot
        // store is lost while no ownership record says that it was there.
        if let Some(archive) = &archive {
            incomplete::set_archive_apart(path, archive, split)?;
        }
        Ok(store)
    }

    /// Brings the hot store and the history into one proven state. `archive`:
    /// the old terminal archive is still to become the incomplete records.
    fn join_history(&self, split: &Split, archive: bool) -> Result<(), HistoryError> {
        let known = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            if hot::is_split(&conn)? {
                hot::control(&conn, "store_id")?
            } else {
                0
            }
        };
        let ledger = split.store.confirmed()?;
        let files = split.store.existing_segments()?;
        let accept = split.config.accept_loss;
        // From here on a segment of another pair cannot be opened.
        split
            .store
            .bind(ledger.as_ref().map_or(known, |own| own.store_id));
        let recovered = match (known, ledger) {
            (0, None) if !files.is_empty() => {
                if !accept {
                    return Err(unproven(
                        "both ownership records are lost, and history files exist",
                    ));
                }
                tracing::warn!("the operator accepted history files without an ownership record");
                Some(self.adopt_files(split, &files)?)
            }
            (0, None) => None,
            (0, Some(own)) => {
                self.check_recoverable(split, &own)?;
                Some(own)
            }
            (id, Some(own)) if own.store_id != id => {
                return Err(unproven("the history belongs to another hot store"));
            }
            (_, Some(own)) => {
                let (committed, version, confirmations) = {
                    let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                    (
                        hot::control(&conn, "committed_seq")? as u64,
                        hot::control(&conn, "version")? as u64,
                        hot::control(&conn, "confirmations")? as u64,
                    )
                };
                // An older copy of the hot store was put back: it would hide,
                // and rebuild, what the history already owns, show what was
                // deleted since, or replace what only the mirror still has (an
                // unsent answer). The mirror never runs ahead of a durable hot
                // record, so neither a crash nor an interrupted rebuild can
                // look like this.
                if committed < own.committed_seq
                    || version < own.version
                    || confirmations < own.confirmations
                {
                    return Err(unproven("the hot store is older than the ownership record"));
                }
                split.confirmed.store(own.version, Ordering::Release);
                None
            }
            // The mirror is written again below, from the primary record.
            (_, None) => None,
        };
        let incomplete = archive || self.find_incomplete(split, recovered.as_ref())?;
        {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                hot::ensure(tx)?;
                if known == 0 {
                    install(tx, split, recovered.as_ref())?;
                    hot::adopt_rows(tx)?;
                    split.store.bind(hot::control(tx, "store_id")?);
                }
                let partition = hot::control(tx, "partition")?;
                if partition as u64 != split.config.partition {
                    return Err(unproven(format!("the store is partition {partition}'s")));
                }
                // Mirrored below, and so before the archive is renamed.
                hot::set(tx, hot::INCOMPLETE, i64::from(incomplete))?;
                hot::mark_format(tx)?;
                Ok(())
            })?;
        }
        self.sweep_unlisted(split)?;
        // Only listed ones are left. Brings their schema up to this build's.
        for id in split.store.existing_segments()? {
            split.store.describe_segment(id)?;
        }
        self.confirm_split(split)?;
        Ok(())
    }

    /// Finishes every creation or removal of a file that a crash or an error
    /// interrupted. `false` when a running request may still read one, so that
    /// a file stays for the next pass.
    pub(super) fn sweep_unlisted(&self, split: &Split) -> Result<bool, HistoryError> {
        let (own_id, version, listed): (i64, u64, Vec<u64>) = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            (
                hot::control(&conn, "store_id")?,
                hot::control(&conn, "version")? as u64,
                hot::segments(&conn)?.into_iter().map(|s| s.id).collect(),
            )
        };
        let mut gone = true;
        for id in split.store.existing_segments()? {
            if listed.contains(&id) {
                continue;
            }
            if split.store.segment_owner(id)? == own_id {
                if split.sources.readers_before(version) {
                    gone = false;
                    continue;
                }
                split.sources.retire(id);
                split.store.drop_segment(id)?;
            } else {
                // Not a leftover of this pair, so not this pair's to delete.
                return Err(unproven(format!(
                    "history file {id} belongs to another read model"
                )));
            }
        }
        Ok(gone)
    }

    /// Whether the log can rebuild what only the lost hot store had.
    fn check_recoverable(&self, split: &Split, own: &Ownership) -> Result<(), HistoryError> {
        let log = split.log_range();
        if log.floor > own.safe_position && !split.config.accept_loss {
            return Err(unproven(format!(
                "the hot store is lost and the log starts after position {}, but completed \
                 instances only the hot store had need it from position {}",
                log.floor, own.safe_position
            )));
        }
        Ok(())
    }

    /// An ownership record derived from the files alone. It cannot know which
    /// copies were released, deleted or expired.
    fn adopt_files(&self, split: &Split, files: &[u64]) -> Result<Ownership, HistoryError> {
        // They must be of one pair: nothing else says whose they are.
        let mut owners = BTreeSet::new();
        for id in files {
            owners.insert(split.store.segment_owner(*id)?);
        }
        let mut owners = owners.into_iter();
        let (Some(store_id), None) = (owners.next(), owners.next()) else {
            return Err(unproven(
                "the history files belong to different read models",
            ));
        };
        split.store.bind(store_id);
        let mut own = Ownership {
            store_id,
            epoch: 1,
            version: 1,
            // The pair keeps its name. Above any count it can have reached, so
            // that a copy of the lost hot store is still an older one.
            confirmations: now_ms(),
            ..Ownership::default()
        };
        for id in files {
            let mut s = split.store.describe_segment(*id)?;
            s.sealed = true;
            own.committed_seq = own.committed_seq.max(s.last_seq);
            own.next_segment = own.next_segment.max(id + 1);
            own.segments.push(s);
        }
        own.next_seq = own.committed_seq + 1;
        // Which copy of a unit counted is unknown: take the newest.
        let mut copies: BTreeMap<UnitId, Vec<u64>> = BTreeMap::new();
        for h in split.store.view(&own, Scope::All)?.units()? {
            copies.entry(h.id).or_default().push(h.seq);
            own.high_position = own.high_position.max(h.revision);
        }
        for (id, mut seqs) in copies {
            seqs.sort_unstable();
            seqs.pop();
            own.purges.extend(seqs.pop().map(|upto_seq| Purge {
                id,
                upto_seq,
                version: own.version,
                reason: PurgeReason::Retracted,
            }));
        }
        Ok(own)
    }

    /// Must succeed before the read model is wiped: completed instances the log
    /// cannot bring back go to the history first (H6).
    pub(in crate::store) fn drain_before_wipe(&self) -> Result<(), HistoryError> {
        let Some(split) = &self.split else {
            return Ok(());
        };
        if self.split_rebuilding()? {
            // Everything here came from the log since the last wipe.
            return Ok(());
        }
        let drained = loop {
            match self.move_completed() {
                Ok(m) if m.moved == 0 && !m.refused => break Ok(()),
                Ok(_) => {}
                Err(e) => break Err(e),
            }
        };
        let own = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::ownership(&conn, None)?
        };
        if own.safe_position >= split.log_range().floor || split.config.accept_loss {
            return Ok(());
        }
        let why = drained.err().map_or_else(
            || "some still wait for another partition or a history file".to_string(),
            |e| e.to_string(),
        );
        Err(HistoryError::Blocked(format!(
            "the read model is not wiped: the log cannot rebuild completed instances that \
             are not in the history yet ({why})"
        )))
    }

    /// [`Self::drain_before_wipe`] for the wipe a schema that cannot be migrated
    /// needs while the store opens. Nothing can be moved out of such a store,
    /// so it stays as it is unless the log can bring everything back.
    pub(in crate::store) fn check_schema_wipe(
        &self,
        conn: &Connection,
    ) -> Result<(), HistoryError> {
        self.split
            .as_ref()
            .map_or(Ok(()), |split| check_schema_wipe(split, conn))
    }

    /// Starts a rebuild of the read model from the log. Until
    /// [`Self::finish_split_rebuild`], reads of the split fail. Call it after
    /// the reset and before the replay, with the log range set.
    pub fn begin_split_rebuild(&self) -> Result<(), HistoryError> {
        let Some(split) = &self.split else {
            return Ok(());
        };
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        let log = split.log_range();
        {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                hot::set(tx, "rebuilding", 1)?;
                // Consumptions of another lineage need answers of their own.
                let answered = hot::control(tx, hot::ANSWERED)?;
                hot::set(tx, hot::ANSWERED, answered.min(log.end as i64))?;
                let high = hot::control(tx, "high_position")? as u64;
                if log.end < high {
                    // The log lost events (H6): what follows is another
                    // lineage, which may use the same positions and keys again.
                    hot::set(tx, "epoch", hot::control(tx, "epoch")? + 1)?;
                    hot::set(tx, "high_position", log.end as i64)?;
                    retract_lost(tx, split, log)?;
                    retract_lost_answers(tx, split, log)?;
                    hot::revoke_lost_expiries(tx, log.end)?;
                }
                Ok(())
            })?;
        }
        self.confirm_split(split)?;
        split.replaying.store(true, Ordering::Release);
        Ok(())
    }

    /// Whether this process began the rebuild under way. One that a crash
    /// interrupted must begin again.
    pub fn split_replaying(&self) -> bool {
        self.split
            .as_ref()
            .is_some_and(|s| s.replaying.load(Ordering::Acquire))
    }

    /// Ends a rebuild: the read model holds everything up to its cursor.
    pub fn finish_split_rebuild(&self) -> Result<(), HistoryError> {
        let Some(split) = &self.split else {
            return Ok(());
        };
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                settle_seeded(tx, split)?;
                settle_consumptions(tx, split)?;
                settle_replayed_audit(tx, split)?;
                hot::set(tx, "rebuilding", 0)?;
                hot::set(tx, "recovering", 0)?;
                Ok(())
            })?;
        }
        self.confirm_split(split)?;
        split.replaying.store(false, Ordering::Release);
        Ok(())
    }

    /// Ends a rebuild whose log was replayed: takes from the engine what started
    /// before the log's floor, and checks that nothing is missing.
    pub fn end_split_replay(&self, end: &ReplayEnd) -> rusqlite::Result<()> {
        if let Some(state) = &end.state {
            self.reconcile_from_engine_state(state)?;
            self.stamp_job_positions_to_cursor()?;
        }
        self.check_split_replay(end.completed.iter().copied())?;
        self.finish_split_rebuild()?;
        Ok(())
    }

    /// Leaves [`Self::end_split_replay`] to
    /// [`Self::end_deferred_split_replay`]: the exporter delivers the rest of
    /// the log, and may hold it behind a pause. Until then the split is not
    /// readable and the log is not compacted.
    pub fn defer_split_replay_end(&self, end: ReplayEnd) -> Result<(), HistoryError> {
        let (split, _) = self.split_on()?;
        *split.deferred.lock().unwrap_or_else(|e| e.into_inner()) = Some(end);
        Ok(())
    }

    /// Runs the end of the rebuild that was put off, if any. Kept on an error.
    pub fn end_deferred_split_replay(&self) -> rusqlite::Result<bool> {
        let Some(split) = &self.split else {
            return Ok(false);
        };
        let mut slot = split.deferred.lock().unwrap_or_else(|e| e.into_inner());
        let Some(end) = slot.as_ref() else {
            return Ok(false);
        };
        self.end_split_replay(end)?;
        *slot = None;
        Ok(true)
    }

    /// Checks, before a rebuild ends, that every instance the replayed log
    /// completed is somewhere. One that started before the log's floor cannot
    /// be replayed; if the engine evicted it as well, it is lost. After the
    /// loss of the hot store that stops the recovery (H5).
    pub fn check_split_replay(
        &self,
        completed: impl Iterator<Item = Key>,
    ) -> Result<(), HistoryError> {
        let (split, _) = self.split_on()?;
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let own = hot::ownership(&conn, None)?;
        let view = split.store.view(&own, Scope::All)?;
        let mut lost = 0u64;
        for key in completed {
            // Another partition's, expired, or deleted.
            if partition_of(key) != split.config.partition
                || hot::expired(&conn, UnitId::Instance(key))?
                || hot::tombstoned(&conn, key, &hot::ancestors(&conn, key)?)?
            {
                continue;
            }
            let held = conn
                .prepare_cached("SELECT 1 FROM process_instances WHERE key = ?1")?
                .exists([key as i64])?;
            if !held && view.find(UnitId::Instance(key))?.is_empty() {
                lost += 1;
            }
        }
        if lost == 0 {
            return Ok(());
        }
        if hot::control(&conn, "recovering")? != 0 && !split.config.accept_loss {
            return Err(unproven(format!(
                "{lost} instances completed after the last hand-off, and the log no longer \
                 has their start"
            )));
        }
        tracing::error!(
            lost,
            "completed instances could not be rebuilt: the log no longer has their start"
        );
        Ok(())
    }

    /// Whether a rebuild was started and not finished.
    pub fn split_rebuilding(&self) -> rusqlite::Result<bool> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        Ok(self.split.is_some() && hot::control(&conn, "rebuilding")? != 0)
    }

    /// Applies late changes that waited for a history file to come back.
    pub(super) fn apply_queued_changes(&self, split: &Split) -> Result<(), HistoryError> {
        let mut after = -1;
        // A key whose first change still waits keeps the later ones waiting.
        let mut waiting = BTreeSet::new();
        loop {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            let Some((position, at, json)) = next_queued(&conn, after)? else {
                return Ok(());
            };
            after = position;
            let event: Event = serde_json::from_str(&json)
                .map_err(|e| HistoryError::Database(format!("a queued change: {e}")))?;
            let key = event.instance_key().unwrap_or(0);
            if waiting.contains(&key) {
                continue;
            }
            let tx = conn.transaction()?;
            tx.execute("DELETE FROM split_changes WHERE position = ?1", [position])?;
            let mut batch = SplitBatch::begin(&tx, split)?;
            batch.ignore_queue();
            // Queues it again, unchanged, while the file is still missing.
            if batch.route(&tx, &event, position as u64, at as u64)? == Route::Project {
                // Not the audit trail: that took the record when it was queued.
                crate::store::project_state(&tx, &event, position as u64, at as u64)?;
                batch.projected(&tx, &event, position as u64, at as u64)?;
            }
            let end = hot::exported(&tx)?;
            batch.finish(&tx, end)?;
            let again = tx
                .prepare("SELECT 1 FROM split_changes WHERE position = ?1")?
                .exists([position])?;
            if again {
                waiting.insert(key);
            }
            tx.commit()?;
        }
    }
}

/// Whether a schema that cannot be migrated may be wiped at `conn`, in a store
/// the split owns or is about to take over.
pub(super) fn check_schema_wipe(split: &Split, conn: &Connection) -> Result<(), HistoryError> {
    let floor = split.log_range().floor;
    if floor == 0 || split.config.accept_loss {
        return Ok(());
    }
    let safe = if !hot::is_split(conn)? {
        // From before the split: nothing says where the log brought what it
        // holds. A schema may be older than the correlations.
        let any = |table: &str, filter: String| -> rusqlite::Result<bool> {
            conn.prepare(&format!("SELECT 1 FROM {table} WHERE {filter}"))?
                .exists([])
        };
        !any(
            "process_instances",
            crate::store::terminal_state_predicate("state"),
        )? && !(crate::store::table_exists(conn, codec::CORRELATIONS)?
            && any(
                codec::CORRELATIONS,
                hot::foreign("instance_key", split.config.partition),
            )?)
    } else {
        hot::control(conn, "rebuilding")? != 0 || hot::ownership(conn, None)?.safe_position >= floor
    };
    if safe {
        return Ok(());
    }
    Err(HistoryError::Blocked(
        "the schema of the read model cannot be migrated, and it is not wiped: the log \
         cannot rebuild completed instances that are not in the history yet. Start the \
         version that wrote it until they moved, or accept the loss"
            .to_string(),
    ))
}

/// Writes the first ownership record of a hot store: a fresh one, or the one
/// recovered from the ledger.
fn install(tx: &Connection, split: &Split, own: Option<&Ownership>) -> Result<(), HistoryError> {
    hot::set(tx, "partition", split.config.partition as i64)?;
    let Some(own) = own else {
        hot::set(tx, "store_id", new_store_id())?;
        hot::set(tx, "epoch", 1)?;
        hot::set(tx, "next_seq", 1)?;
        hot::set(tx, "next_segment", 1)?;
        hot::set(tx, "high_position", hot::exported(tx)? as i64)?;
        adopt_existing(tx, split)?;
        return Ok(());
    };
    // Numbers the lost store took after its last confirmation may be in use in
    // a file: skip past every one of them (H2).
    let mut next_seq = own.next_seq.max(own.committed_seq + 1);
    let mut next_segment = own.next_segment;
    for id in split.store.existing_segments()? {
        next_segment = next_segment.max(id + 1);
        if own.segments.iter().any(|s| s.id == id) {
            next_seq = next_seq.max(split.store.describe_segment(id)?.last_seq + 1);
            split.store.discard_unreleased(id, own.committed_seq)?;
        }
    }
    let version = own.version + 1;
    for (k, v) in [
        ("store_id", own.store_id),
        ("epoch", own.epoch as i64),
        ("version", version as i64),
        ("confirmations", own.confirmations as i64),
        ("committed_seq", own.committed_seq as i64),
        ("next_seq", next_seq as i64),
        ("next_segment", next_segment as i64),
        ("high_position", own.high_position as i64),
        (hot::ANSWERED, own.cursor as i64),
        // Reads fail, and the log is kept, until the replay is complete.
        ("rebuilding", 1),
        ("recovering", 1),
    ] {
        hot::set(tx, k, v)?;
    }
    for s in &own.segments {
        hot::put_segment(tx, s)?;
        // When it took its units is lost too: no earlier than now for the age
        // limit, whose running time starts again.
        super::age_clock::handed_off(tx, s.id, Some(0))?;
    }
    for (k, v) in &own.tombstones {
        tx.execute(
            "INSERT INTO split_tombstones VALUES (?1, ?2, 0)",
            params![*k as i64, *v as i64],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO deleted_process_instances (key, deleted_at_ms) VALUES (?1, 0)",
            [*k as i64],
        )?;
    }
    for e in &own.expired {
        hot::put_expired(tx, "split_expired", e)?;
    }
    for a in &own.answers {
        sqlite::put_answer(tx, "split_answers_in", a)?;
    }
    for a in &own.unsent {
        sqlite::put_unsent(tx, "split_answers_out", a)?;
    }
    // A recalled instance was only in the lost store: its old copy counts
    // again, and the log brings the change once more. Not when a newer copy
    // was handed off since.
    let lookup = Ownership {
        purges: Vec::new(),
        ..own.clone()
    };
    for p in &own.purges {
        let superseded = p.reason == PurgeReason::Retracted || {
            let scope = match p.id {
                UnitId::Instance(k) => Scope::Instance(k),
                UnitId::Correlation(..) => Scope::All,
            };
            let mut newer = false;
            for h in split.store.view(&lookup, scope)?.find(p.id)? {
                newer |= h.seq > p.upto_seq && h.seq <= own.committed_seq;
            }
            newer
        };
        if superseded {
            let (kind, key, sub) = p.id.parts();
            tx.execute(
                "INSERT INTO split_purges VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    kind,
                    key,
                    sub,
                    p.upto_seq as i64,
                    p.version as i64,
                    p.reason == PurgeReason::Recalled
                ],
            )?;
        }
    }
    // Decision keys are minted from the hot table, and the keys of rejected
    // commands' audit entries from a counter in it. Both start empty.
    let (mut minted, mut rejected, mut rowid) = (0, 0, 0);
    let view = split.store.view(&lookup, Scope::All)?;
    for h in view.units()? {
        if let Some(u) = view.read(h.id, h.seq)? {
            let max = |table, column| {
                codec::ints(&u.rows, table, column)
                    .into_iter()
                    .max()
                    .unwrap_or(0)
            };
            minted = minted.max(max("decision_instances", "decision_instance_key"));
            rejected = rejected.max(max("audit_logs", "key"));
            rowid = rowid.max(max(codec::CORRELATIONS, "rowid"));
        }
    }
    hot::set(tx, "decision_key", minted)?;
    hot::set(tx, "correlation_rowid", rowid)?;
    let taken = rejected - AUDIT_FAIL_KEY_BASE as i64 + 1;
    if taken > 0 {
        tx.execute(
            "INSERT INTO meta (k, v) VALUES ('audit_fail_seq', ?1) \
             ON CONFLICT(k) DO UPDATE SET v = MAX(v, excluded.v)",
            [taken],
        )?;
    }
    Ok(())
}

/// Takes over a store from before the split (L5): its lineage, deletions and
/// correlation definitions. Its completed instances move like any others.
fn adopt_existing(tx: &Connection, split: &Split) -> Result<(), HistoryError> {
    complete_lineage(tx, None)?;
    tx.execute_batch(
        "INSERT INTO split_tombstones
             SELECT key, ROW_NUMBER() OVER (ORDER BY key), 0 FROM deleted_process_instances;",
    )?;
    let version: i64 = tx.query_row(
        "SELECT MAX(1, COALESCE(MAX(version), 0)) FROM split_tombstones",
        [],
        |r| r.get(0),
    )?;
    hot::set(tx, "version", version)?;
    hot::queue_existing_answers(tx, split.config.partition)?;
    Ok(())
}

/// Completes the ancestry of the hot instances. A row names only its parent,
/// and a parent may be in the history or among the incomplete records.
fn complete_lineage(
    tx: &Connection,
    history: Option<(&Ownership, &dyn HistoryView)>,
) -> Result<(), HistoryError> {
    tx.execute_batch(
        "INSERT OR IGNORE INTO split_ancestors
         WITH RECURSIVE up(key, ancestor) AS (
             SELECT key, parent_process_instance_key FROM process_instances
             WHERE parent_process_instance_key IS NOT NULL
             UNION
             SELECT up.key, p.parent_process_instance_key FROM up
             JOIN process_instances p ON p.key = up.ancestor
             WHERE p.parent_process_instance_key IS NOT NULL
         ) SELECT key, ancestor FROM up;",
    )?;
    let elsewhere: Vec<Key> = tx
        .prepare(
            "SELECT DISTINCT ancestor FROM split_ancestors \
             WHERE ancestor NOT IN (SELECT key FROM process_instances)",
        )?
        .query_map([], |r| r.get::<_, i64>(0).map(|k| k as Key))?
        .collect::<rusqlite::Result<_>>()?;
    if elsewhere.is_empty() {
        return Ok(());
    }
    let incomplete = match tx.path() {
        Some(p) if !p.is_empty() => incomplete::parents(Path::new(p))?,
        _ => Default::default(),
    };
    for from in elsewhere {
        let mut above = BTreeSet::new();
        let mut next = vec![from];
        while let Some(k) = next.pop() {
            let mut up = hot::ancestors(tx, k)?;
            up.extend(incomplete.get(&k));
            if let Some((own, view)) = history {
                for h in view.find(UnitId::Instance(k))? {
                    if is_owned(own, &h) {
                        up.extend(h.ancestors);
                    }
                }
            }
            next.extend(up.into_iter().filter(|a| above.insert(*a)));
        }
        for a in above {
            tx.prepare_cached(
                "INSERT OR IGNORE INTO split_ancestors \
                 SELECT key, ?2 FROM split_ancestors WHERE ancestor = ?1",
            )?
            .execute([from as i64, a as i64])?;
        }
    }
    Ok(())
}

/// Withdraws the copies that contain events the log lost.
fn retract_lost(tx: &Connection, split: &Split, log: LogRange) -> Result<(), HistoryError> {
    let own = hot::ownership(tx, None)?;
    let view = split.store.view(&own, Scope::All)?;
    for h in view.units()? {
        if h.revision <= log.end || !is_owned(&own, &h) {
            continue;
        }
        if !is_visible(tx, &own, &h)? {
            // Deleted. The deletion stops counting when the log gives the key
            // to another instance, and must not show this copy then.
            hot::purge(tx, h.id, PurgeReason::Retracted)?;
            continue;
        }
        // The replay rebuilds the instance as the log now has it, if the log
        // still holds its beginning.
        let created_lost = h.created > log.end;
        let replayable = h.created > log.floor;
        if !created_lost && !replayable && !split.config.accept_loss {
            return Err(unproven(format!(
                "process instance {} contains events the log lost, and the log no longer \
                 reaches back to its creation",
                h.instance_key
            )));
        }
        if created_lost || replayable {
            hot::purge(tx, h.id, PurgeReason::Retracted)?;
            // The instance's partition sent this once and will not again.
            if let UnitId::Correlation(message_key, subscription_key) = h.id {
                let answer = CorrelationAnswer {
                    message_key,
                    subscription_key,
                    instance_key: h.instance_key,
                    definition: h.definition,
                    ancestors: h.ancestors,
                };
                sqlite::put_answer(tx, "split_answers_in", &answer)?;
            }
        }
    }
    Ok(())
}

/// Withdraws the definitions not sent yet whose consumption the log lost: its
/// keys may name another one now.
fn retract_lost_answers(tx: &Connection, split: &Split, log: LogRange) -> Result<(), HistoryError> {
    for u in sqlite::unsent(tx, "split_answers_out")? {
        if u.position <= log.end {
            continue;
        }
        // Where the consumption is not known, a replay of the whole log queues
        // it again if it is still there.
        if !u.exact && log.floor > 0 && !split.config.accept_loss {
            return Err(unproven(format!(
                "the log lost events, and it is not known whether process instance {} still \
                 consumed a message of another partition: that was before the split, and the \
                 log no longer reaches back to its start",
                u.answer.instance_key
            )));
        }
        tx.execute(
            "DELETE FROM split_answers_out WHERE message_key = ?1 AND subscription_key = ?2",
            [
                u.answer.message_key as i64,
                u.answer.subscription_key as i64,
            ],
        )?;
    }
    Ok(())
}

/// Resolves instances a seed from the engine's state brought back although the
/// history owns them, or although they were deleted.
pub(in crate::store) fn settle_seeded(tx: &Connection, split: &Split) -> Result<(), HistoryError> {
    let own = hot::ownership(tx, None)?;
    let view = split.store.view(&own, Scope::All)?;
    complete_lineage(tx, Some((&own, view.as_ref())))?;
    let hot_keys: Vec<(i64, bool)> = tx
        .prepare(&format!(
            "SELECT key, {} FROM process_instances",
            terminal_state_predicate("state")
        ))?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (k, terminal) in hot_keys {
        let id = UnitId::Instance(k as Key);
        let mut doomed = hot::tombstoned(tx, k as Key, &hot::ancestors(tx, k as Key)?)?;
        if hot::expired(tx, id)? {
            if terminal {
                doomed = true;
            } else {
                hot::revoke_expiry(tx, id)?;
            }
        }
        for h in view.find(id)? {
            if is_visible(tx, &own, &h)? {
                if terminal {
                    doomed = true;
                } else {
                    // The engine runs it: the copy is from a lost lineage.
                    hot::purge(tx, id, PurgeReason::Retracted)?;
                }
            }
        }
        if doomed {
            codec::delete_rows(tx, id)?;
            hot::forget(tx, k as Key)?;
        }
    }
    Ok(())
}

/// Answers the consumptions the replay could not, because the engine brought
/// their instance only now, and completes the ancestors of every queued answer:
/// some of those started below the log's floor as well. After the loss of the
/// hot store, a consumption that cannot be answered stops the recovery (H5):
/// its message's partition would wait for the definition forever.
fn settle_consumptions(tx: &Connection, split: &Split) -> Result<(), HistoryError> {
    let unresolved: Vec<(Key, Key, Key, u64)> = tx
        .prepare(
            "SELECT message_key, subscription_key, instance_key, position FROM split_unresolved",
        )?
        .query_map([], |r| {
            let key = |i| r.get::<_, i64>(i).map(|k| k as Key);
            Ok((key(0)?, key(1)?, key(2)?, key(3)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut lost = 0u64;
    for (message, subscription, instance, position) in unresolved {
        if hot::tombstoned(tx, instance, &hot::ancestors(tx, instance)?)?
            || hot::expired(tx, UnitId::Instance(instance))?
        {
            continue;
        }
        // Without a migration after it, the instance still has the definition
        // it consumed the message under.
        let known = tx
            .prepare_cached(
                "INSERT OR IGNORE INTO message_correlation_definitions \
                 (message_key, subscription_key, instance_key, process_definition_key) \
                 SELECT u.message_key, u.subscription_key, u.instance_key, \
                 COALESCE(u.definition, p.process_definition_key) \
                 FROM split_unresolved u JOIN process_instances p ON p.key = u.instance_key \
                 WHERE u.message_key = ?1 AND u.subscription_key = ?2 \
                 AND (u.definition IS NOT NULL OR u.migrated = 0)",
            )?
            .execute([message as i64, subscription as i64])?;
        if known == 0 {
            lost += 1;
        } else {
            hot::queue_answer(tx, message, subscription, position)?;
        }
    }
    if lost > 0 {
        if hot::control(tx, "recovering")? != 0 && !split.config.accept_loss {
            return Err(unproven(format!(
                "{lost} messages of other partitions were consumed after the last mirrored \
                 ownership record, and the log no longer tells under which process definition"
            )));
        }
        tracing::error!(
            lost,
            "messages of other partitions were consumed under a process definition the log no \
             longer tells: their correlations cannot be found by it"
        );
    }
    hot::forget_unresolved(tx)?;
    for u in sqlite::unsent(tx, "split_answers_out")? {
        let mut ancestors: BTreeSet<Key> = u.answer.ancestors.iter().copied().collect();
        ancestors.extend(hot::ancestors(tx, u.answer.instance_key)?);
        if ancestors.len() > u.answer.ancestors.len() {
            let answer = CorrelationAnswer {
                ancestors: ancestors.into_iter().collect(),
                ..u.answer
            };
            sqlite::put_unsent(tx, "split_answers_out", &UnsentAnswer { answer, ..u })?;
        }
    }
    Ok(())
}

/// Removes the audit entries the replay wrote again although they moved, or
/// expired, with their instance. An open entry stays: records of its command
/// are still to come.
fn settle_replayed_audit(tx: &Connection, split: &Split) -> Result<(), HistoryError> {
    let mut replayed: BTreeMap<Key, Vec<i64>> = BTreeMap::new();
    for row in tx
        .prepare(
            "SELECT process_instance_key, key FROM audit_logs a \
             WHERE process_instance_key IS NOT NULL AND remaining = 0 AND key < ?1 \
             AND NOT (operation_type = 'DELETE' AND entity_type = 'PROCESS_INSTANCE') \
             AND NOT EXISTS (SELECT 1 FROM process_instances p \
                             WHERE p.key = a.process_instance_key)",
        )?
        .query_map([AUDIT_FAIL_KEY_BASE as i64], |r| {
            Ok((r.get::<_, i64>(0)? as Key, r.get::<_, i64>(1)?))
        })?
    {
        let (instance, key) = row?;
        replayed.entry(instance).or_default().push(key);
    }
    if replayed.is_empty() {
        return Ok(());
    }
    let own = hot::ownership(tx, None)?;
    let view = split.store.view(&own, Scope::All)?;
    for (instance, mut keys) in replayed {
        let id = UnitId::Instance(instance);
        let expired: Option<i64> = tx
            .prepare_cached(
                "SELECT revision FROM split_expired WHERE kind = 0 AND key = ?1 AND revoked = 0",
            )?
            .query_row([instance as i64], |r| r.get(0))
            .optional()?;
        let mut moved = Vec::new();
        for h in view.find(id)? {
            if is_owned(&own, &h)
                && let Some(u) = view.read(id, h.seq)?
            {
                moved.extend(codec::ints(&u.rows, "audit_logs", "key"));
            }
        }
        keys.retain(|k| moved.contains(k) || expired.is_some_and(|revision| *k <= revision));
        for k in keys {
            tx.prepare_cached("DELETE FROM audit_logs WHERE key = ?1")?
                .execute([k])?;
        }
    }
    Ok(())
}
