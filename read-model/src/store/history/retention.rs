//! Retention of the history (L2): whole segments, oldest first.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use nanobpmn_engine_core::Key;

use super::split::is_visible;
use super::split::{RetentionMode, Split, SplitView};
use super::{Expired, HistoryError, Scope, Segment, UnitId, hot};
use crate::store::{ReadStore, archive_line, page_stats};

/// Takes archive records. What it returned `Ok` for is archived durably.
pub type ArchiveSink<'a> = &'a mut dyn FnMut(&[String]) -> std::io::Result<()>;

/// Units per call of the [`ArchiveSink`].
const ARCHIVE_BATCH: usize = 100;

/// What one retention pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionSummary {
    /// Segments dropped.
    pub segments: usize,
    /// Process instances that expired with them.
    pub instances: u64,
    /// Units newly archived.
    pub archived: u64,
    /// Incomplete records of the old terminal archive that expired.
    pub incomplete: u64,
    /// Those of `segments` that went because of the age limit alone.
    pub aged_segments: usize,
    /// Those of `instances` and `incomplete` that went because of the age limit
    /// alone.
    pub aged_instances: u64,
}

/// A segment's number, last batch and last removals: together they say what is
/// in it.
type SegmentState = (u64, u64, u64);

fn state(s: &Segment) -> SegmentState {
    (s.id, s.last_seq, s.applied)
}

/// What a pass learned about the segments, so that the next one reads only
/// those that changed.
#[derive(Default)]
pub(super) struct Live {
    keys: BTreeMap<SegmentState, Vec<Key>>,
    /// The segments `totals` is for.
    of: Vec<SegmentState>,
    /// The distinct instances in all of them, and in all but the oldest.
    totals: [Option<u64>; 2],
    /// The segments that wait because the archive cannot take a correlation.
    unarchivable: BTreeSet<SegmentState>,
    /// Per segment the end of one of its units: before that is past the age
    /// limit, there is no need to look at the segment again. Units that are
    /// added do not change that.
    ends: BTreeMap<u64, i64>,
    /// The same for the incomplete records.
    incomplete_end: Option<i64>,
}

impl Split {
    /// How many process instances the history holds a unit of, without those
    /// only the oldest segment holds when `newer`. An instance counts once,
    /// however many correlations or replaced copies it has. Removals must have
    /// been carried out in every segment.
    fn live_instances(
        &self,
        segments: &[Segment],
        committed: u64,
        newer: bool,
    ) -> Result<u64, HistoryError> {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        let of: Vec<SegmentState> = segments.iter().map(state).collect();
        if live.of != of {
            live.keys.retain(|k, _| of.contains(k));
            live.totals = [None; 2];
            live.of = of;
        }
        let which = usize::from(newer);
        if let Some(total) = live.totals[which] {
            return Ok(total);
        }
        let wanted: Vec<SegmentState> = live.of.iter().skip(which).copied().collect();
        let mut distinct: HashSet<Key> = HashSet::new();
        for s in wanted {
            let keys = match live.keys.entry(s) {
                Entry::Occupied(known) => known.into_mut(),
                Entry::Vacant(new) => new.insert(self.store.instance_keys(s.0, committed)?),
            };
            distinct.extend(keys.iter());
        }
        let total = distinct.len() as u64;
        live.totals[which] = Some(total);
        Ok(total)
    }
}

impl ReadStore {
    /// The bytes the history files take, `0` without the split. A dropped file
    /// counts until it is deleted. A file whose size cannot be read counts as
    /// nothing: retention stops with an error on it, so a budget that is too
    /// small then deletes nothing.
    pub fn split_history_bytes(&self) -> u64 {
        let Some(split) = &self.split else {
            return 0;
        };
        let ids = split.store.existing_segments().unwrap_or_default();
        ids.iter()
            .map(|id| split.store.segment_bytes(*id).unwrap_or(0))
            .fold(0, u64::saturating_add)
    }

    /// Archives what the mode asks for, then drops the oldest segments while
    /// the history exceeds its limits, and every segment past the age limit. In
    /// `Archive` mode a segment is dropped only once every unit in it was
    /// acknowledged; without a `sink` nothing is archived, and so nothing is
    /// dropped.
    pub fn enforce_retention(
        &self,
        mut sink: Option<ArchiveSink<'_>>,
    ) -> Result<RetentionSummary, HistoryError> {
        let (split, path) = self.split_on()?;
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = RetentionSummary::default();
        let config = split.limits();
        // What an earlier pass could not delete still takes space. While that
        // stays so, dropping more would lose history and free nothing.
        if !self.sweep_unlisted(split)? {
            return Ok(out);
        }
        // What ended at this time or before is past the age limit.
        let expiry = self
            .age_now(split)?
            .and_then(|now| now.checked_sub(config.max_age_ms))
            .and_then(|t| i64::try_from(t).ok());
        loop {
            if self.split_rebuilding()? {
                return Ok(out);
            }
            // Void copies must not count as history.
            self.apply_pending_removals(split)?;
            let (segments, committed, busy, hot_bytes) = {
                let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                (
                    hot::segments(&conn)?,
                    hot::control(&conn, "committed_seq")? as u64,
                    hot::removals_pending(&conn)?,
                    // Free pages are no history, and the hot store reuses them.
                    page_stats(&conn).1,
                )
            };
            // One budget covers both stores.
            let mut bytes = hot_bytes;
            for s in &segments {
                // A missing file is an error to repair, not space that is free.
                bytes += split.store.segment_bytes(s.id)?;
            }
            // Where history may be deleted without an archive, the incomplete
            // records count and go first. In the other modes nothing but a
            // user deletion removes them (L4).
            let (records, record_bytes) = match config.mode {
                RetentionMode::Archive => (0, 0),
                RetentionMode::Off if config.max_instances == 0 => (0, 0),
                _ => self.incomplete_records()?,
            };
            // The cap is what must stay: the oldest goes only when everything
            // newer than it reaches the cap alone. The units are never fewer
            // than the instances, and known without reading a segment.
            let reached = |newer: bool| -> Result<bool, HistoryError> {
                let units: u64 = segments
                    .iter()
                    .skip(usize::from(newer))
                    .map(|s| s.units)
                    .sum();
                Ok(config.max_instances > 0
                    && units >= config.max_instances
                    && split.live_instances(&segments, committed, newer)? >= config.max_instances)
            };
            if record_bytes > 0 {
                let over = (config.mode == RetentionMode::Drop
                    && bytes + record_bytes > config.max_bytes)
                    || (records > 0 && reached(false)?);
                if over || self.incomplete_past(split, expiry)? {
                    let expired = self.expire_incomplete(split)?;
                    out.incomplete += expired;
                    if !over {
                        out.aged_instances += expired;
                    }
                    continue;
                }
            }
            let over_bytes = config.mode != RetentionMode::Off && bytes > config.max_bytes;
            let archives = config.mode == RetentionMode::Archive;
            // For space the oldest goes, for its age any: one that is newer or
            // cannot be archived does not keep the others.
            let mut due = None;
            if let Some(oldest) = segments.first()
                && (over_bytes || reached(true)?)
                && !(archives && self.holds_unarchivable(split, oldest)?)
            {
                due = Some((0, false));
            }
            if let (None, Some(expiry)) = (due, expiry) {
                for (i, s) in segments.iter().enumerate() {
                    if self.segment_past(split, s, committed, expiry)?
                        && !(archives && self.holds_unarchivable(split, s)?)
                    {
                        due = Some((i, true));
                        break;
                    }
                }
            }
            let Some((at, aged)) = due else {
                return Ok(out);
            };
            let segment = &segments[at];
            // The old copy of a recalled instance is what recovery needs: the
            // mover hands the instance off again first. A copy that could not
            // be removed yet makes the counts too high. A segment without a
            // committed batch goes like any other: what a crash left staged in
            // it is still owned by the hot store.
            if busy {
                return Ok(out);
            }
            if !segment.sealed {
                self.seal_segments(split)?;
            }
            if archives {
                let Some(sink) = sink.as_mut() else {
                    return Ok(out);
                };
                // The archive's position is one number: what comes before the
                // segment is archived with it, also when it stays.
                for s in &segments[..=at] {
                    out.archived += self.archive_segment(split, path, s, sink)?;
                }
            }
            let Some(instances) = self.drop_segment(split, segment)? else {
                return Ok(out);
            };
            out.segments += 1;
            out.instances += instances;
            if aged {
                out.aged_segments += 1;
                out.aged_instances += instances;
            }
            // Until a running request ends, the file stays and takes space.
            if !self.sweep_unlisted(split)? {
                return Ok(out);
            }
        }
    }

    /// Whether everything in `segment` ended at `expiry` or before.
    fn segment_past(
        &self,
        split: &Split,
        segment: &Segment,
        committed: u64,
        expiry: i64,
    ) -> Result<bool, HistoryError> {
        let mut live = split.live.lock().unwrap_or_else(|e| e.into_inner());
        if live.ends.get(&segment.id).is_some_and(|end| *end > expiry) {
            return Ok(false);
        }
        let newer = split.store.end_after(segment.id, committed, expiry)?;
        match newer {
            Some(end) => live.ends.insert(segment.id, end),
            None => live.ends.remove(&segment.id),
        };
        Ok(newer.is_none())
    }

    /// [`Self::segment_past`] for the incomplete records.
    fn incomplete_past(&self, split: &Split, expiry: Option<i64>) -> Result<bool, HistoryError> {
        let Some(expiry) = expiry else {
            return Ok(false);
        };
        let mut live = split.live.lock().unwrap_or_else(|e| e.into_inner());
        if live.incomplete_end.is_none() {
            live.incomplete_end = self.incomplete_end()?;
        }
        Ok(live.incomplete_end.is_none_or(|end| end <= expiry))
    }

    /// Whether `segment` holds a remote correlation. The archive has records of
    /// process instances only, so such a segment is not dropped in `Archive`
    /// mode: its correlations would be gone without a copy.
    fn holds_unarchivable(&self, split: &Split, segment: &Segment) -> Result<bool, HistoryError> {
        let now = state(segment);
        if split
            .live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unarchivable
            .contains(&now)
        {
            return Ok(true);
        }
        let found = self
            .expiring(split, segment)?
            .iter()
            .any(|e| matches!(e.id, UnitId::Correlation(..)));
        if found {
            tracing::warn!(
                segment = segment.id,
                "history retention waits: the archive cannot take the remote message \
                 correlations in this file"
            );
            let mut live = split.live.lock().unwrap_or_else(|e| e.into_inner());
            live.unarchivable.retain(|s| s.0 != segment.id);
            live.unarchivable.insert(now);
        }
        Ok(found)
    }

    /// The units `segment` owns: what expires when it is dropped.
    fn expiring(&self, split: &Split, segment: &Segment) -> Result<Vec<Expired>, HistoryError> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut own = hot::ownership(&conn, None)?;
        own.segments = vec![segment.clone()];
        let mut out = Vec::new();
        for h in split.store.view(&own, Scope::All)?.units()? {
            if is_visible(&conn, &own, &h)? {
                out.push(Expired {
                    id: h.id,
                    segment: segment.id,
                    revision: h.revision,
                    version: 0,
                    revoked: false,
                });
            }
        }
        Ok(out)
    }

    /// Archives the units of `segment` that were not acknowledged yet.
    fn archive_segment(
        &self,
        split: &Split,
        path: &Path,
        segment: &Segment,
        sink: &mut ArchiveSink<'_>,
    ) -> Result<u64, HistoryError> {
        let mut archived = 0;
        loop {
            let after = {
                let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                hot::control(&conn, "archived_seq")? as u64
            };
            // A new view per batch: what was deleted meanwhile is not archived.
            let view = SplitView::open(path, split, Scope::Segment(segment.id))?;
            // Batches are acknowledged whole, so the position is exact.
            let Some((upto, due)) = view.next_batches(after, segment.last_seq, ARCHIVE_BATCH)?
            else {
                return Ok(archived);
            };
            let mut lines = Vec::new();
            for h in &due {
                if let (UnitId::Instance(k), Some((_, unit))) = (h.id, view.read(h.id)?) {
                    lines.push(archive_line(k, &unit.rows));
                }
            }
            drop(view);
            split.step("archive batch read")?;
            for part in lines.chunks(ARCHIVE_BATCH) {
                sink(part).map_err(|e| {
                    HistoryError::Blocked(format!("the archive did not take the history: {e}"))
                })?;
            }
            archived += lines.len() as u64;
            split.step("archived, not recorded")?;
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                Ok(hot::set(tx, "archived_seq", upto as i64)?)
            })?;
        }
    }

    /// Unlists a segment in both records, then deletes its file. A reader that
    /// started before keeps the file until it ends.
    /// Returns how many instances expired; `None` when a late change or a
    /// deletion came first and the segment stays.
    fn drop_segment(&self, split: &Split, segment: &Segment) -> Result<Option<u64>, HistoryError> {
        let expired = self.expiring(split, segment)?;
        split.store.announce_drop(segment.id, &expired)?;
        split.step("drop announced")?;
        let dropped = {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                if hot::removals_pending(tx)? {
                    return Ok(false);
                }
                tx.execute(
                    "DELETE FROM split_segments WHERE id = ?1",
                    [segment.id as i64],
                )?;
                super::ranges::forget(tx, segment.id)?;
                let version = hot::bump_version(tx)?;
                for e in &expired {
                    hot::put_expired(tx, "split_expired", &Expired { version, ..*e })?;
                }
                Ok(true)
            })?
        };
        split.step("segment unlisted, file left")?;
        // Also takes the announcement back when the segment stays.
        self.confirm_split(split)?;
        if !dropped {
            return Ok(None);
        }
        if self.sweep_unlisted(split)? {
            split.step("segment file deleted")?;
        }
        let instances = expired
            .iter()
            .filter(|e| matches!(e.id, UnitId::Instance(_)));
        Ok(Some(instances.count() as u64))
    }
}
