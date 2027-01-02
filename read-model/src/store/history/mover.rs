//! Moves completed units from the hot store to the history, and removes from
//! the history what was deleted, recalled or retracted.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use nanobpmn_engine_core::Key;
use rusqlite::{Connection, params};

use super::split::{Split, audit_settled, is_movable, is_owned, read_hot};
use super::{
    Batch, Cell, HandOff, HistoryError, Ownership, PurgeReason, Scope, Segment, Unit, UnitId,
    age_clock,
    codec::{self, RowIds},
    hot, ranges,
    watch::Watch,
};
use crate::hold::held_by_this_thread;
use crate::store::{ReadStore, evictable_terminal_predicate, now_ms};

/// The window of the open segment, see [`window`], and the span it is of.
const OPENED_WITH: &str = "opened_with";
const OPENED_SPAN: &str = "opened_span";
/// The segment these are about, and its last batch when they were recorded.
const OPENED_SEGMENT: &str = "opened_segment";
const OPENED_SEQ: &str = "opened_seq";
/// The window of a segment that may hold units of any time.
const ANY_TIME: i64 = -1;
/// How long a unit waits that is older than the open segment.
const LATE_WAIT_MS: u64 = 3_600_000;
/// How many windows [`Waiting`] may keep that the last batch did not show.
const MAX_WAITING: usize = 1_000;

/// The start of the window of `span` milliseconds that `end_ms` is in. Under an
/// age limit a segment takes the units of one window: the newest one keeps all
/// the others. Without an end, a unit never gets too old, so those stay apart,
/// as window `0`.
fn window(end_ms: i64, span: i64) -> i64 {
    if end_ms > 0 {
        (end_ms - end_ms % span).max(1)
    } else {
        0
    }
}

/// The window the segment `open` takes units of. Nothing is known about a
/// segment that says none, or one of another span, or that an older release
/// added to since: such a segment takes no more units.
fn open_window(conn: &Connection, open: &Segment, span: i64) -> rusqlite::Result<i64> {
    let known = hot::control(conn, OPENED_SPAN)? == span
        && hot::control(conn, OPENED_SEGMENT)? == open.id as i64
        && hot::control(conn, OPENED_SEQ)? == open.last_seq as i64;
    if known {
        hot::control(conn, OPENED_WITH)
    } else {
        Ok(ANY_TIME)
    }
}

/// Since when units wait in the hot store because others moved before them, by
/// the running time. Each window waits for itself: units that keep arriving for
/// one do not make the wait of another longer.
#[derive(Debug, Default)]
pub(super) struct Waiting(BTreeMap<i64, u64>);

impl Waiting {
    /// The window of those in `windows` that waited the longest, if that was
    /// long enough by `now`.
    fn overdue(&self, windows: &BTreeSet<i64>, now: u64) -> Option<i64> {
        windows
            .iter()
            .filter_map(|w| Some((*self.0.get(w)?, *w)))
            .filter(|(since, _)| now.saturating_sub(*since) >= LATE_WAIT_MS)
            .min()
            .map(|(_, w)| w)
    }

    /// Notes that units of `windows` wait by `now`. A batch that is `full` may
    /// not show all that do, so the others are kept too, up to a limit: their
    /// units may also have been deleted.
    fn note(&mut self, windows: &BTreeSet<i64>, full: bool, now: u64) {
        if !full || self.0.len() > MAX_WAITING {
            self.0.retain(|w, _| windows.contains(w));
        }
        for w in windows {
            self.0.entry(*w).or_insert(now);
        }
    }
}

/// The window the next batch is for, of units that are in `windows`. `open` is
/// that of the open segment. Batches are archived in their order, so only one
/// segment is open, and another window closes it. Time goes on, so a later one
/// may do that once nothing is left for the open one. A unit of an earlier one
/// waits in the hot store, or each of them would make two small files. What is
/// `overdue` goes before all others. `None` when all wait; not when the batch is
/// `full`, as nothing else would be seen.
fn next_window(
    windows: &BTreeSet<i64>,
    open: Option<i64>,
    overdue: Option<i64>,
    full: bool,
) -> Option<i64> {
    let from = open.unwrap_or(ANY_TIME);
    overdue
        .or_else(|| windows.range(from..).next().copied())
        .or_else(|| windows.first().copied().filter(|_| full))
}

/// How long the mover leaves the projection alone, as a multiple of what the
/// projection waited: three means it waits a quarter of the time at most.
const REST_PER_WAIT: u32 = 3;

/// The longest rest, so that the mover is never stopped and notices a shutdown.
const MAX_REST: Duration = Duration::from_secs(5);

/// How long to rest after the projection waited `waited`.
fn rest_for(waited: Duration) -> Duration {
    waited.saturating_mul(REST_PER_WAIT).min(MAX_REST)
}

/// What one pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MoveSummary {
    /// Units handed to the history.
    pub moved: usize,
    /// The batch was refused because one of its units changed meanwhile.
    pub refused: bool,
}

/// The completed instances to move, oldest first. Must stay an index walk: a
/// scan or a sort would make every batch pay for the whole backlog.
pub(super) fn completed_sql() -> String {
    format!(
        "SELECT key, COALESCE(end_date_ms, 0) FROM process_instances INDEXED BY idx_split_completed WHERE {} \
         AND NOT EXISTS (SELECT 1 FROM split_changes c WHERE c.key = process_instances.key) \
         AND NOT EXISTS (SELECT 1 FROM split_answers_out o \
                         WHERE o.instance_key = process_instances.key) \
         AND {} \
         ORDER BY end_date_ms, key LIMIT ?1",
        evictable_terminal_predicate("state"),
        audit_settled("process_instances.key")
    )
}

/// The next units to move, oldest first, and when each ended (`0`: unknown).
fn candidates(conn: &Connection, split: &Split) -> rusqlite::Result<Vec<(UnitId, i64)>> {
    let limit = split.config.batch_units as i64;
    let mut out: Vec<(UnitId, i64)> = conn
        .prepare_cached(&completed_sql())?
        .query_map([limit], |r| {
            Ok((UnitId::Instance(r.get::<_, i64>(0)? as Key), r.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let room = limit - out.len() as i64;
    let remote: Vec<(UnitId, i64)> = conn
        .prepare_cached(
            "SELECT a.message_key, a.subscription_key FROM split_answers_in a \
             JOIN correlated_message_subscriptions c USING (message_key, subscription_key) \
             LIMIT ?1",
        )?
        .query_map([room], |r| {
            Ok((UnitId::from_parts(1, r.get(0)?, r.get(1)?), 0))
        })?
        .collect::<rusqlite::Result<_>>()?;
    out.extend(remote);
    Ok(out)
}

/// A rough size on disk, for the free-space check.
fn bytes_of(units: &[Unit]) -> u64 {
    let cell = |c: &Cell| match c {
        Cell::Text(t) => t.len() as u64 + 2,
        Cell::Blob(b) => b.len() as u64 + 2,
        _ => 8,
    };
    units
        .iter()
        .flat_map(|u| &u.rows)
        .map(|t| t.rows.iter().flatten().map(cell).sum::<u64>() + 64 * t.rows.len() as u64)
        .sum()
}

/// Marks every listed segment as full. `sizes` has those that are not yet.
fn seal(tx: &Connection, sizes: &[(u64, u64)]) -> Result<(), HistoryError> {
    for mut s in hot::segments(tx)?.into_iter().filter(|s| !s.sealed) {
        s.sealed = true;
        s.bytes = sizes.iter().find(|(id, _)| *id == s.id).map_or(0, |b| b.1);
        hot::put_segment(tx, &s)?;
    }
    Ok(())
}

impl ReadStore {
    /// [`Self::move_completed`] beside a running projection (#4974). The locks
    /// serve both in turn, which alone would let the mover take up to half of
    /// the projection's time. So it first rests in proportion to what the
    /// projection has waited since the last call, and not at all when the
    /// projection did not wait.
    pub fn move_completed_sharing(&self) -> Result<MoveSummary, HistoryError> {
        let rest = self.mover_rest()?;
        if !rest.is_zero() {
            std::thread::sleep(rest);
        }
        self.move_completed()
    }

    /// The rest the mover owes the projection; it is owed once.
    pub(super) fn mover_rest(&self) -> Result<Duration, HistoryError> {
        let (split, _) = self.split_on()?;
        let waited = split.projection_waited_us.swap(0, Ordering::Relaxed);
        Ok(rest_for(Duration::from_micros(waited)))
    }

    /// Hands one batch to the history, then carries out pending removals.
    /// Call it until it moves nothing. Safe to stop or crash at any point.
    pub fn move_completed(&self) -> Result<MoveSummary, HistoryError> {
        let (split, _) = self.split_on()?;
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        let before = held_by_this_thread();
        let result = self
            .age_now(split)
            .and_then(|_| self.apply_queued_changes(split))
            .and_then(|()| self.move_completed_locked(split));
        let locked = held_by_this_thread().saturating_sub(before).as_nanos();
        let locked = u64::try_from(locked).unwrap_or(u64::MAX);
        split.locked_ns.fetch_add(locked, Ordering::Relaxed);
        if let Ok(done) = &result {
            split.moved.fetch_add(done.moved as u64, Ordering::Relaxed);
        }
        result
    }

    pub(super) fn move_completed_locked(&self, split: &Split) -> Result<MoveSummary, HistoryError> {
        let mut waiting = split.waiting.lock().unwrap_or_else(|e| e.into_inner());
        let span = split.limits().age_span();
        let span = span.map(|s| i64::try_from(s).unwrap_or(i64::MAX));
        let found = self.read_beside(split, |conn| {
            if hot::control(conn, "rebuilding")? != 0 {
                return Ok(None);
            }
            Ok(Some(candidates(conn, split)?))
        })?;
        let Some(found) = found else {
            return Ok(MoveSummary::default());
        };
        if found.is_empty() {
            *waiting = Waiting::default();
            self.apply_pending_removals(split)?;
            return Ok(MoveSummary::default());
        }
        let mut open = self.open_segment(split)?;
        let mut start = ANY_TIME;
        if let Some(span) = span {
            let opened = match &open {
                Some(s) => {
                    let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                    Some(open_window(&conn, s, span)?)
                }
                None => None,
            };
            let windows: BTreeSet<i64> = found.iter().map(|(_, end)| window(*end, span)).collect();
            let now = split.read_clocks().1;
            let full = found.len() >= split.config.batch_units;
            waiting.note(&windows, full, now);
            let overdue = waiting.overdue(&windows, now);
            let Some(next) = next_window(&windows, opened, overdue, full) else {
                self.apply_pending_removals(split)?;
                return Ok(MoveSummary::default());
            };
            open = open.filter(|_| opened == Some(next));
            start = next;
        } else {
            *waiting = Waiting::default();
        }
        // Whole units only of the window that moves: a backlog can have many.
        let in_window = |end: i64| span.is_none_or(|span| window(end, span) == start);
        let ids: Vec<UnitId> = found
            .iter()
            .filter(|(_, end)| in_window(*end))
            .map(|(id, _)| *id)
            .collect();
        // Watched before they are read, so no write falls in between.
        let watch = {
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            Watch::start(&mut conn)?
        };
        let (units, rowids): (Vec<Unit>, Vec<RowIds>) = self.read_beside(split, |conn| {
            let mut read = Vec::new();
            for id in ids {
                // It may have changed since; the release looks once more.
                read.extend(read_hot(conn, id)?.filter(|(u, _)| in_window(u.end_ms)));
            }
            Ok(read.into_iter().unzip())
        })?;
        if units.is_empty() {
            return Ok(MoveSummary {
                moved: 0,
                refused: true,
            });
        }
        split.step("units read from hot")?;
        // Everything in the batch had ended by now.
        let ran = split.running_time();
        // Deleting hot rows frees nothing for the history files, so the copy
        // needs room of its own; indexes roughly double it.
        let mut needed = bytes_of(&units).saturating_mul(3);
        if open.is_none() {
            needed = needed.saturating_add(split.store.new_segment_bytes()?);
        }
        if !split.store.has_room(needed)? {
            return Err(HistoryError::NoRoom);
        }
        // What a refused batch or a crash left must go first: the commit of a
        // later number would release it. Only one segment can have any.
        let (staged, committed) = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            let staging = hot::control(&conn, "staging_segment")? as u64;
            let listed = hot::segments(&conn)?.into_iter().any(|s| s.id == staging);
            (
                listed.then_some(staging),
                hot::control(&conn, "committed_seq")? as u64,
            )
        };
        if let Some(id) = staged {
            split.store.discard_unreleased(id, committed)?;
        }
        split.step("leftovers discarded")?;
        let segment = match open {
            Some(s) => s,
            None => self.start_segment(split)?,
        };
        // Taken for good before anything is staged under it (H2).
        let (seq, version) = {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                let seq = hot::control(tx, "next_seq")?.max(1);
                hot::set(tx, "next_seq", seq + 1)?;
                hot::set(tx, "staging_segment", segment.id as i64)?;
                // Before the units: the segment never holds one it does not say.
                hot::set(tx, OPENED_WITH, start)?;
                hot::set(tx, OPENED_SPAN, span.unwrap_or(0))?;
                hot::set(tx, OPENED_SEGMENT, segment.id as i64)?;
                hot::set(tx, OPENED_SEQ, segment.last_seq as i64)?;
                Ok((seq as u64, hot::control(tx, "version")? as u64))
            })?
        };
        split.step("sequence number taken")?;
        let batch = Batch {
            seq,
            segment: segment.id,
            units,
        };
        let moved = batch.units.len();
        let mut watch = Some(watch);
        let handed = split.store.hand_off(&batch, version, &mut || {
            split.step("copy synced, hot still owns")?;
            let watch = watch.take().ok_or_else(|| {
                HistoryError::Database("a batch is released only once".to_string())
            })?;
            self.release(&batch, &rowids, watch, ran)
        })?;
        if handed == HandOff::Released {
            waiting.0.remove(&start);
        }
        split.step("hot released, ledger behind")?;
        self.confirm_split(split)?;
        split.step("ledger confirmed")?;
        self.apply_pending_removals(split)?;
        Ok(match handed {
            HandOff::Released => MoveSummary {
                moved,
                refused: false,
            },
            HandOff::Refused => MoveSummary {
                moved: 0,
                refused: true,
            },
        })
    }

    /// [`ReadStore::attribute_correlations`] of the rows that are not hot, each
    /// in the segment it was read from. A row read as a hot one went to the
    /// newest segment if it moved just now; another is the next sweep's. An
    /// unreadable segment holds up no other: its rows stay listed.
    pub(in crate::store) fn attribute_moved_correlations(
        &self,
        attributed: &[(
            crate::store::UnattributedCorrelation,
            crate::store::CorrelationDefinition,
        )],
    ) -> rusqlite::Result<usize> {
        let Ok((split, _)) = self.split_on() else {
            return Ok(0);
        };
        let moved = || -> rusqlite::Result<(Vec<_>, Vec<Segment>)> {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut hot = conn.prepare_cached(&format!(
                "SELECT 1 FROM main.{} WHERE message_key = ?1 AND subscription_key = ?2",
                codec::CORRELATIONS
            ))?;
            let mut moved = Vec::new();
            for a in attributed {
                if !hot.exists(params![a.0.message_key as i64, a.0.subscription_key as i64])? {
                    moved.push(a.clone());
                }
            }
            Ok((moved, hot::segments(&conn)?))
        };
        if moved()?.0.is_empty() {
            return Ok(0);
        }
        // No segment is dropped, archived or copied meanwhile, and no row moves:
        // what was read before this is checked again.
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        let (moved, segments) = moved()?;
        let newest = segments.last().map(|s| s.id);
        let mut by_segment: BTreeMap<u64, Vec<_>> = BTreeMap::new();
        for a in moved {
            if let Some(id) = a.0.segment.or(newest) {
                by_segment.entry(id).or_default().push(a);
            }
        }
        let mut filled = 0usize;
        for s in segments {
            let Some(mut here) = by_segment.remove(&s.id) else {
                continue;
            };
            here.retain(|(row, _)| (s.min_key..=s.max_key).contains(&(row.instance_key as i64)));
            if here.is_empty() {
                continue;
            }
            let result = split.sources.fill(s.id, |before_commit| {
                split.store.attribute(s.id, &here, before_commit)
            });
            match result {
                Ok(n) => filled = filled.saturating_add(n),
                Err(e) => tracing::warn!(
                    segment = s.id,
                    error = %e,
                    "correlations in a history file could not be attributed (#4692)"
                ),
            }
        }
        Ok(filled)
    }

    /// The commit that moves ownership. Declines when a unit is no longer what
    /// was copied.
    fn release(
        &self,
        batch: &Batch,
        rowids: &[RowIds],
        watch: Watch,
        ran: Option<u64>,
    ) -> Result<bool, HistoryError> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut other_rows = false;
        let released = hot::durably(&mut conn, |tx| {
            if hot::control(tx, "rebuilding")? != 0 {
                return Ok(false);
            }
            let seen = watch.finish(tx)?;
            for (u, ids) in batch.units.iter().zip(rowids) {
                if !is_movable(tx, u.id)? || !seen.unchanged(tx, u, ids)? {
                    return Ok(false);
                }
            }
            let Some(mut segment) = hot::segments(tx)?
                .into_iter()
                .find(|s| s.id == batch.segment)
            else {
                return Ok(false);
            };
            let recorded = segment.clone();
            // Both are minted as MAX + 1 of the hot table.
            for (k, column, table) in [
                (
                    "decision_key",
                    "decision_instance_key",
                    "decision_instances",
                ),
                ("correlation_rowid", "rowid", codec::CORRELATIONS),
            ] {
                let minted: i64 = tx.query_row(
                    &format!("SELECT COALESCE(MAX({column}), 0) FROM main.{table}"),
                    [],
                    |r| r.get(0),
                )?;
                hot::set(tx, k, minted.max(hot::control(tx, k)?))?;
            }
            for (u, ids) in batch.units.iter().zip(rowids) {
                if !seen.delete(tx, u.id, ids)? {
                    other_rows = true;
                    // Rolls back what is deleted already.
                    return Err(HistoryError::Database(
                        "a unit changed while it was copied".to_string(),
                    ));
                }
                match u.id {
                    UnitId::Instance(k) => {
                        hot::forget(tx, k)?;
                    }
                    UnitId::Correlation(m, s) => {
                        tx.execute(
                            "DELETE FROM split_answers_in \
                             WHERE message_key = ?1 AND subscription_key = ?2",
                            params![m as i64, s as i64],
                        )?;
                        hot::unpin_correlation(tx, u.id)?;
                    }
                }
                segment.units += 1;
                segment.min_key = segment.min_key.min(u.instance_key as i64);
                segment.max_key = segment.max_key.max(u.instance_key as i64);
            }
            ranges::record(tx, &recorded, batch.seq, &batch.units)?;
            segment.last_seq = batch.seq;
            hot::put_segment(tx, &segment)?;
            if let Some(ran) = ran {
                age_clock::handed_off(tx, segment.id, batch.seq, ran)?;
            }
            hot::set(tx, OPENED_SEQ, batch.seq as i64)?;
            hot::set(tx, "committed_seq", batch.seq as i64)?;
            Ok(true)
        });
        if other_rows { Ok(false) } else { released }
    }

    /// The segment that takes the next batch; `None` when it must be created.
    fn open_segment(&self, split: &Split) -> Result<Option<Segment>, HistoryError> {
        let newest = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::segments(&conn)?.pop()
        };
        if let Some(s) = newest.filter(|s| !s.sealed) {
            // Fails when the file is missing: it is never recreated empty.
            let bytes = split.store.segment_bytes(s.id)?;
            if bytes < split.config.segment_bytes && s.units < split.config.segment_instances {
                return Ok(Some(s));
            }
        }
        Ok(None)
    }

    /// The segments that are not sealed yet, with their sizes.
    fn unsealed_sizes(&self, split: &Split) -> Result<Vec<(u64, u64)>, HistoryError> {
        let listed = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::segments(&conn)?
        };
        listed
            .into_iter()
            .filter(|s| !s.sealed)
            .map(|s| Ok((s.id, split.store.segment_bytes(s.id)?)))
            .collect()
    }

    /// Seals every segment. Takes no disk space for a new one, so retention can
    /// free some when there is none left.
    pub(super) fn seal_segments(&self, split: &Split) -> Result<(), HistoryError> {
        let sizes = self.unsealed_sizes(split)?;
        {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| seal(tx, &sizes))?;
        }
        split.step("segment sealed, ledger behind")?;
        self.confirm_split(split)?;
        Ok(())
    }

    /// Creates and lists a segment, and seals the others.
    fn start_segment(&self, split: &Split) -> Result<Segment, HistoryError> {
        let write = |body: &dyn Fn(&Connection) -> Result<Segment, HistoryError>| {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, body)
        };
        let now = split.read_clocks().0 as i64;
        // The number is taken for good first, so a file left by a crash before
        // it is listed is never mistaken for a later one.
        let segment = write(&|tx| {
            let id = hot::control(tx, "next_segment")?.max(1);
            hot::set(tx, "next_segment", id + 1)?;
            Ok(Segment {
                id: id as u64,
                opened_ms: now,
                min_key: i64::MAX,
                max_key: i64::MIN,
                ..Segment::default()
            })
        })?;
        split.store.create_segment(segment.id, now)?;
        split.step("segment created, not listed")?;
        let sizes = self.unsealed_sizes(split)?;
        let segment = write(&|tx| {
            seal(tx, &sizes)?;
            let fresh = Segment {
                applied: hot::control(tx, "version")? as u64,
                ..segment.clone()
            };
            hot::put_segment(tx, &fresh)?;
            ranges::begin(tx, fresh.id)?;
            Ok(fresh)
        })?;
        split.step("segment listed, ledger behind")?;
        self.confirm_split(split)?;
        Ok(segment)
    }

    /// The ownership record with the removals that can be carried out now. The
    /// copies of a deleted instance's descendants are the only thing that says
    /// they are its descendants, so each gets a tombstone of its own first: a
    /// late event must find them deleted, not unknown.
    fn due_removals(&self, split: &Split) -> Result<Ownership, HistoryError> {
        loop {
            let own = {
                let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                let mut own = hot::ownership(&conn, None)?;
                let oldest = own.segments.iter().map(|s| s.applied).min().unwrap_or(0);
                own.tombstones = hot::ownership(&conn, Some(oldest))?.tombstones;
                // The old copy of a recalled unit is all there is until the hot
                // store has handed it off again.
                let mut due = Vec::new();
                for p in own.purges {
                    if p.reason == PurgeReason::Retracted || read_hot(&conn, p.id)?.is_none() {
                        due.push(p);
                    }
                }
                own.purges = due;
                own
            };
            let mut descendants: BTreeMap<(Key, UnitId), Vec<Key>> = BTreeMap::new();
            if !own.tombstones.is_empty() {
                for s in &own.segments {
                    let view = match split.store.view(&own, Scope::Segment(s.id)) {
                        Ok(v) => v,
                        // Its copies stay, and so does what they say.
                        Err(HistoryError::Unreadable { .. }) => continue,
                        Err(e) => return Err(e),
                    };
                    for k in own.tombstones.keys() {
                        // A void copy says nothing: the log lost that
                        // instance, or the hot store has it.
                        for h in view.descendants(*k)? {
                            if is_owned(&own, &h) {
                                descendants.insert((h.instance_key, h.id), h.ancestors);
                            }
                        }
                    }
                }
            }
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            let recorded = hot::durably(&mut conn, |tx| {
                let mut recorded = false;
                for ((k, id), ancestors) in descendants {
                    // A hot one with this ancestor is gone by now: this is
                    // another instance, from after the log lost the old one.
                    let hot = tx
                        .prepare_cached("SELECT 1 FROM process_instances WHERE key = ?1")?
                        .exists([k as i64])?;
                    recorded |= !hot
                        && match id {
                            UnitId::Instance(_) => {
                                hot::tombstone_found_later(tx, k, &ancestors, now_ms())?
                            }
                            UnitId::Correlation(..) => hot::tombstone(tx, k)?,
                        };
                }
                Ok(recorded)
            })?;
            if !recorded {
                return Ok(own);
            }
        }
    }

    /// Removes void copies from the segments. Until this has run the hot
    /// store's record hides them, so a crash or an unreadable file only delays
    /// it. The record is mirrored first: what a lost hot store would forget is
    /// never removed early.
    pub(super) fn apply_pending_removals(&self, split: &Split) -> Result<(), HistoryError> {
        self.delete_incomplete(split)?;
        let pending = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::removals_pending(&conn)?
        };
        if !pending {
            return Ok(());
        }
        let own = self.due_removals(split)?;
        // A request that started before still reads what goes. The next pass
        // removes it.
        if split.sources.readers_before(own.version) {
            return Ok(());
        }
        self.confirm_split(split)?;
        split.step("removals mirrored, not applied")?;
        let mut failed = None;
        for s in &own.segments {
            if let Err(e) = split.store.apply_removals(&own, s.id) {
                tracing::warn!(segment = s.id, error = %e, "history removal is still pending");
                failed = Some(e);
                continue;
            }
            split.step("removals applied to a segment")?;
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute(
                "UPDATE split_segments SET applied = ?2 WHERE id = ?1",
                params![s.id as i64, own.version as i64],
            )?;
        }
        if failed.is_none() {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            for p in &own.purges {
                let (kind, key, sub) = p.id.parts();
                conn.execute(
                    "DELETE FROM split_purges \
                     WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND version = ?4",
                    params![kind, key, sub, p.version as i64],
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every batch is full, and what the earlier ones showed is deleted before
    /// it moves, so no later batch says that it is gone.
    #[test]
    fn windows_whose_units_were_deleted_are_forgotten_under_a_backlog() {
        let mut waiting = Waiting::default();
        for w in 0..3 * MAX_WAITING as i64 {
            let shown = BTreeSet::from([w, i64::MAX]);
            waiting.note(&shown, true, w as u64);
            assert!(waiting.0.len() <= MAX_WAITING + shown.len());
        }
        // What is still there has waited since it was first seen.
        assert_eq!(waiting.0[&i64::MAX], 0);
    }
}
