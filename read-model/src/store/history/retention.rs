//! Retention of the history (L2): whole segments, oldest first.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use nanobpmn_engine_core::Key;

use super::split::is_visible;
use super::split::{RetentionMode, Split, SplitView};
use super::{Expired, HistoryError, Scope, Segment, UnitId, age_clock, hot};
use crate::store::{ReadStore, archive_line, page_stats};

/// Takes archive records. What it returned `Ok` for is archived durably.
pub type ArchiveSink<'a> = &'a mut dyn FnMut(&[String]) -> std::io::Result<()>;

/// What one opened archive acknowledged of the files that are still here: per
/// segment, the last batch. It belongs to that opened archive and is never
/// stored. After a restart nothing proves that the archive is the same one: its
/// address can lead to another store, and a directory can be replaced. So a
/// newly opened archive starts from an empty one and is sent the whole file.
#[derive(Debug, Default)]
pub struct ArchiveProgress(BTreeMap<u64, u64>);

impl ArchiveProgress {
    /// How many files it is about.
    #[cfg(test)]
    pub(super) fn files(&self) -> usize {
        self.0.len()
    }
}

/// An opened archive: where its batches go, and what it acknowledged so far.
pub struct ArchiveTo<'a> {
    pub sink: ArchiveSink<'a>,
    pub progress: &'a mut ArchiveProgress,
}

/// Units per call of the [`ArchiveSink`].
const ARCHIVE_BATCH: usize = 100;

/// Files that one pass drops at most. The next pass goes on: in between, what
/// waits for the mover gets its turn.
pub(super) const MAX_DROPS: usize = 50;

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
    /// Per segment and its last removals, the end of one of its units: before
    /// that is past the age limit, there is no need to look at the segment
    /// again. Units that are added do not change that, a removal does.
    ends: BTreeMap<(u64, u64), i64>,
    /// The same for the incomplete records, until one is deleted.
    incomplete_end: Option<i64>,
}

impl Live {
    /// Forgets what is about a segment that is gone or has changed.
    fn keep(&mut self, segments: &[Segment]) {
        let of: BTreeSet<SegmentState> = segments.iter().map(state).collect();
        self.unarchivable.retain(|s| of.contains(s));
        let of: BTreeSet<(u64, u64)> = segments.iter().map(|s| (s.id, s.applied)).collect();
        self.ends.retain(|s, _| of.contains(s));
    }

    /// The most files that one of the records is about.
    #[cfg(test)]
    pub(super) fn remembered(&self) -> usize {
        self.unarchivable.len().max(self.ends.len())
    }
}

impl Split {
    /// Deletes the file of segment `id`, which `version` of the record does not
    /// list. `false` when a running request may still read it, so that it stays
    /// for the next pass.
    pub(super) fn delete_unlisted(&self, id: u64, version: u64) -> Result<bool, HistoryError> {
        if self.sources.readers_before(version) {
            return Ok(false);
        }
        self.sources.retire(id);
        self.store.drop_segment(id)?;
        Ok(true)
    }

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

    pub(super) fn forget_incomplete_end(&self) {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        live.incomplete_end = None;
    }
}

/// What is past the age limit.
#[derive(Clone, Copy)]
struct Expiry {
    /// What ended at this time or before,
    end: i64,
    /// and was handed off when the node had run for this long, or less.
    ran: u64,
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
    /// dropped. One call drops a bounded number of files, so call it again for
    /// the rest.
    /// The `sink` is a newly opened archive in every call. To go on with one
    /// that is open, use [`Self::enforce_retention_into`].
    pub fn enforce_retention(
        &self,
        sink: Option<ArchiveSink<'_>>,
    ) -> Result<RetentionSummary, HistoryError> {
        let mut out = RetentionSummary::default();
        let mut progress = ArchiveProgress::default();
        let archive = sink.map(|sink| ArchiveTo {
            sink,
            progress: &mut progress,
        });
        self.enforce_retention_into(archive, &mut out)?;
        Ok(out)
    }

    /// [`Self::enforce_retention`] that adds to `out` what it did when it did
    /// it: what is gone before an error is counted, as no later pass can.
    pub fn enforce_retention_into(
        &self,
        mut archive: Option<ArchiveTo<'_>>,
        out: &mut RetentionSummary,
    ) -> Result<(), HistoryError> {
        let (split, path) = self.split_on()?;
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        let config = split.limits();
        // What an earlier pass could not delete still takes space. While that
        // stays so, dropping more would lose history and free nothing.
        if !self.sweep_unlisted(split)? {
            return Ok(());
        }
        let expiry = self.age_now(split)?.and_then(|now| {
            Some(Expiry {
                end: i64::try_from(now.wall.checked_sub(config.max_age_ms)?).ok()?,
                ran: now.ran.checked_sub(config.max_age_ms)?,
            })
        });
        // The segments the age limit leaves alone in this pass. One that changes
        // is looked at again.
        let mut stay: BTreeSet<SegmentState> = BTreeSet::new();
        let mut pruned = false;
        // The sizes of the files, read again only when one changes, or had a
        // log: that can go without a change.
        let mut sizes: BTreeMap<SegmentState, u64> = BTreeMap::new();
        let mut drops = 0;
        while drops < MAX_DROPS {
            if self.split_rebuilding()? {
                return Ok(());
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
            if !std::mem::replace(&mut pruned, true) {
                let mut live = split.live.lock().unwrap_or_else(|e| e.into_inner());
                live.keep(&segments);
                if let Some(to) = archive.as_mut() {
                    to.progress
                        .0
                        .retain(|id, _| segments.iter().any(|s| s.id == *id));
                }
            }
            // One budget covers both stores.
            let mut bytes = hot_bytes;
            for s in &segments {
                // A missing file is an error to repair, not space that is free.
                bytes += match sizes.entry(state(s)) {
                    Entry::Occupied(known) => *known.get(),
                    Entry::Vacant(new) => {
                        let size = split.store.segment_size(s.id)?;
                        if size.log == 0 {
                            new.insert(size.content);
                        }
                        size.total()
                    }
                };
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
                    self.expire_incomplete(split, &mut |expired| {
                        out.incomplete += expired;
                        if !over {
                            out.aged_instances += expired;
                        }
                    })?;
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
                    if stay.contains(&state(s)) {
                        continue;
                    }
                    if self.segment_past(split, s, committed, expiry)?
                        && !(archives && self.holds_unarchivable(split, s)?)
                    {
                        due = Some((i, true));
                        break;
                    }
                    stay.insert(state(s));
                }
            }
            let Some((at, aged)) = due else {
                return Ok(());
            };
            let segment = &segments[at];
            // The old copy of a recalled instance is what recovery needs: the
            // mover hands the instance off again first. A copy that could not
            // be removed yet makes the counts too high. A segment without a
            // committed batch goes like any other: what a crash left staged in
            // it is still owned by the hot store.
            if busy {
                return Ok(());
            }
            if !segment.sealed {
                self.seal_segments(split)?;
            }
            if archives {
                let Some(to) = archive.as_mut() else {
                    return Ok(());
                };
                self.archive_segment(split, path, segment, to, &mut out.archived)?;
            }
            // Until a running request ends, the file stays and takes space.
            if !self.drop_segment(split, segment, aged, out)? {
                return Ok(());
            }
            drops += 1;
        }
        Ok(())
    }

    /// Whether everything in `segment` is past the age limit.
    fn segment_past(
        &self,
        split: &Split,
        segment: &Segment,
        committed: u64,
        expiry: Expiry,
    ) -> Result<bool, HistoryError> {
        split.step("age of a segment checked")?;
        let handed_off = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            age_clock::handed_off_at(&conn, segment.id, segment.last_seq)?
        };
        // Closed before it took a batch: there is no hand-off to wait for.
        let never_used = segment.sealed && segment.last_seq == 0;
        if !never_used && handed_off.is_none_or(|ran| ran > expiry.ran) {
            return Ok(false);
        }
        let known = (segment.id, segment.applied);
        let mut live = split.live.lock().unwrap_or_else(|e| e.into_inner());
        if live.ends.get(&known).is_some_and(|end| *end > expiry.end) {
            return Ok(false);
        }
        let newer = split.store.end_after(segment.id, committed, expiry.end)?;
        match newer {
            Some(end) => live.ends.insert(known, end),
            None => live.ends.remove(&known),
        };
        Ok(newer.is_none())
    }

    /// [`Self::segment_past`] for the incomplete records.
    fn incomplete_past(&self, split: &Split, expiry: Option<Expiry>) -> Result<bool, HistoryError> {
        let Some(expiry) = expiry else {
            return Ok(false);
        };
        let mut live = split.live.lock().unwrap_or_else(|e| e.into_inner());
        if live.incomplete_end.is_none() {
            live.incomplete_end = self.incomplete_end()?;
        }
        Ok(live.incomplete_end.is_none_or(|end| end <= expiry.end))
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

    /// Archives the units of `segment` that were not acknowledged yet, and adds
    /// them to `archived` once they are.
    fn archive_segment(
        &self,
        split: &Split,
        path: &Path,
        segment: &Segment,
        to: &mut ArchiveTo<'_>,
        archived: &mut u64,
    ) -> Result<(), HistoryError> {
        loop {
            let after = to.progress.0.get(&segment.id).copied().unwrap_or(0);
            // A file that could not be dropped is asked for again.
            if after >= segment.last_seq {
                return Ok(());
            }
            split.step("archive view opens")?;
            // A new view per batch: what was deleted meanwhile is not archived.
            let view = SplitView::open(path, split, Scope::Segment(segment.id))?;
            // Batches are acknowledged whole, so the position is exact.
            let Some((upto, due)) = view.next_batches(after, segment.last_seq, ARCHIVE_BATCH)?
            else {
                return Ok(());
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
                (to.sink)(part).map_err(|e| {
                    HistoryError::Blocked(format!("the archive did not take the history: {e}"))
                })?;
            }
            *archived += lines.len() as u64;
            to.progress.0.insert(segment.id, upto);
            split.step("archive batch acknowledged")?;
        }
    }

    /// Unlists a segment in both records, then deletes its file. A reader that
    /// started before keeps the file until it ends.
    /// Adds what expired to `out`. Returns `false` when the file is still there:
    /// for such a reader, or because a late change or a deletion came first and
    /// the segment stays.
    fn drop_segment(
        &self,
        split: &Split,
        segment: &Segment,
        aged: bool,
        out: &mut RetentionSummary,
    ) -> Result<bool, HistoryError> {
        let expired = self.expiring(split, segment)?;
        split.store.announce_drop(segment.id, &expired)?;
        split.step("drop announced")?;
        let dropped = {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                if hot::removals_pending(tx)? {
                    return Ok(None);
                }
                tx.execute(
                    "DELETE FROM split_segments WHERE id = ?1",
                    [segment.id as i64],
                )?;
                super::ranges::forget(tx, segment.id)?;
                age_clock::forget(tx, segment.id)?;
                let version = hot::bump_version(tx)?;
                for e in &expired {
                    hot::put_expired(tx, "split_expired", &Expired { version, ..*e })?;
                }
                Ok(Some(version))
            })?
        };
        if dropped.is_some() {
            // From here on no later pass sees the segment.
            let instances = expired
                .iter()
                .filter(|e| matches!(e.id, UnitId::Instance(_)))
                .count() as u64;
            out.segments += 1;
            out.instances += instances;
            if aged {
                out.aged_segments += 1;
                out.aged_instances += instances;
            }
        }
        split.step("segment unlisted, file left")?;
        // Also takes the announcement back when the segment stays.
        self.confirm_split(split)?;
        let Some(version) = dropped else {
            return Ok(false);
        };
        let gone = split.delete_unlisted(segment.id, version)?;
        if gone {
            split.step("segment file deleted")?;
        }
        Ok(gone)
    }
}
