//! Retention of the history (L2): whole segments, oldest first.

use std::path::Path;

use super::split::{RetentionMode, Split, SplitView};
use super::{HistoryError, PurgeReason, Scope, Segment, UnitId, hot};
use crate::store::{ReadStore, archive_line};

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
}

impl ReadStore {
    /// Archives what the mode asks for, then drops the oldest segments while
    /// the history exceeds its limits. In `Archive` mode a segment is dropped
    /// only once every unit in it was acknowledged; without a `sink` nothing
    /// is archived, and so nothing is dropped.
    pub fn enforce_retention(
        &self,
        mut sink: Option<ArchiveSink<'_>>,
    ) -> Result<RetentionSummary, HistoryError> {
        let (split, path) = self.split_on()?;
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = RetentionSummary::default();
        let config = &split.config;
        loop {
            let (segments, busy) = {
                let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                let recalled = hot::ownership(&conn, None)?
                    .purges
                    .iter()
                    .any(|p| p.reason == PurgeReason::Recalled);
                let busy = recalled || hot::control(&conn, "rebuilding")? != 0;
                (hot::segments(&conn)?, busy)
            };
            let mut bytes = 0;
            for s in &segments {
                // A missing file is an error to repair, not space that is free.
                bytes += split.store.segment_bytes(s.id)?;
            }
            let instances: u64 = segments.iter().map(|s| s.instances).sum();
            // Where history may be deleted without an archive, the incomplete
            // records count and go first. In the other modes nothing but a
            // user deletion removes them (L4).
            let (records, record_bytes) = match config.retention {
                RetentionMode::Archive => (0, 0),
                RetentionMode::Off if config.max_instances == 0 => (0, 0),
                _ => self.incomplete_records()?,
            };
            if record_bytes > 0
                && ((config.retention == RetentionMode::Drop
                    && bytes + record_bytes > config.max_bytes)
                    || (config.max_instances > 0 && instances + records > config.max_instances))
            {
                out.incomplete += self.expire_incomplete(split)?;
                continue;
            }
            let over_bytes = config.retention != RetentionMode::Off && bytes > config.max_bytes;
            let over_count = config.max_instances > 0 && instances > config.max_instances;
            let Some(oldest) = segments.first().filter(|_| over_bytes || over_count) else {
                return Ok(out);
            };
            // The old copy of a recalled instance is what recovery needs. The
            // mover hands the instance off again first.
            if busy || oldest.last_seq == 0 {
                return Ok(out);
            }
            if !oldest.sealed {
                self.start_segment(split)?;
            }
            if config.retention == RetentionMode::Archive {
                let Some(sink) = sink.as_mut() else {
                    return Ok(out);
                };
                out.archived += self.archive_segment(split, path, oldest, sink)?;
            }
            self.drop_segment(split, oldest)?;
            out.segments += 1;
            out.instances += oldest.instances;
        }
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
            let view = SplitView::open(path, split, Scope::All)?;
            let mut due: Vec<_> = view
                .history_units()?
                .into_iter()
                .filter(|h| h.seq > after && h.seq <= segment.last_seq)
                .collect();
            due.sort_by_key(|h| h.seq);
            // Batches are acknowledged whole, so the position is exact.
            let Some(cut) = due.get(ARCHIVE_BATCH.min(due.len()).saturating_sub(1)) else {
                return Ok(archived);
            };
            let upto = cut.seq;
            let mut lines = Vec::new();
            for h in due.iter().filter(|h| h.seq <= upto) {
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
    /// started before keeps its open file, or starts over and sees it expired.
    fn drop_segment(&self, split: &Split, segment: &Segment) -> Result<(), HistoryError> {
        split.store.announce_drop(segment.id)?;
        split.step("drop announced")?;
        {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                tx.execute(
                    "DELETE FROM split_segments WHERE id = ?1",
                    [segment.id as i64],
                )?;
                let expired = hot::control(tx, "expired_key")?.max(segment.max_key);
                hot::set(tx, "expired_key", expired)?;
                hot::bump_version(tx)?;
                Ok(())
            })?;
        }
        split.step("segment unlisted, file left")?;
        self.confirm_split(split)?;
        split.store.drop_segment(segment.id)?;
        split.step("segment file deleted")
    }
}
