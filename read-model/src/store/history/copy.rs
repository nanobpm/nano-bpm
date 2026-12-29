//! What a live copy of the node needs from the split (L3): its files, held at
//! one state together with the hot store, and a digest that does not depend on
//! which store holds an instance.
//!
//! A move is not an event, so replaying the log cannot repair a copy whose
//! files are from different moments. [`ReadStore::copy_barrier`] therefore
//! stops the mover and retention as well as the projection, and the copy pins
//! every file while it holds the barrier.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use rusqlite::Connection;

use super::split::is_visible;
use super::sqlite::{SqliteHistory, held};
use super::{HeldUnit, HistoryError, HistoryStore, UnitId, codec, hot, incomplete};
use crate::digest::{
    DigestPlan, HistoryDigest, PlannedTable, RowSum, digest_with, open_for_digest,
};
use crate::store::{
    CopyBarrier, PROCESS_INSTANCE_HISTORY_TABLES, ReadStore, archive_present, create_fresh_schema,
};

/// A file the split keeps beside the hot store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitFile {
    /// A segment of the history.
    Segment(u64),
    /// The ledger, or the incomplete records.
    Other,
    /// A file SQLite uses while running, or an unfinished new segment.
    Transient,
}

/// What the file `name` beside the hot store at `hot` is to the split; `None`
/// when it is not the split's.
pub fn split_file(hot: &Path, name: &str) -> Option<SplitFile> {
    let part = name.strip_prefix(hot.file_stem()?.to_str()?)?;
    let whole = |part: &str| {
        if matches!(part, ".history.ledger.sqlite" | ".incomplete.sqlite") {
            return Some(SplitFile::Other);
        }
        let id = part.strip_prefix(".history.")?;
        if id
            .strip_suffix(".new")
            .is_some_and(|i| i.parse::<u64>().is_ok())
        {
            return Some(SplitFile::Transient);
        }
        Some(SplitFile::Segment(
            id.strip_suffix(".sqlite")?.parse().ok()?,
        ))
    };
    for suffix in ["-wal", "-shm", "-journal"] {
        if let Some(db) = part.strip_suffix(suffix) {
            return whole(db).map(|_| SplitFile::Transient);
        }
    }
    whole(part)
}

impl ReadStore {
    /// The files a copy must hold beside the hot store, as `(what the name has
    /// after the hot store's stem, path)`. They fit together, and to the hot
    /// store, only while the barrier is held. Empty without the split.
    pub fn split_files(
        &self,
        _barrier: &CopyBarrier<'_>,
    ) -> Result<Vec<(String, PathBuf)>, HistoryError> {
        let Ok((split, path)) = self.split_on() else {
            return Ok(Vec::new());
        };
        let (listed, expected) = {
            // Its own connection: with several partitions the journal writer is
            // paused here, so this must not wait for a query on the store's.
            let conn = open_for_digest(path)?;
            // A copy taken now would keep only part of the history.
            if hot::control(&conn, "rebuilding")? != 0 {
                return Err(HistoryError::Rebuilding);
            }
            (
                hot::segments(&conn)?,
                hot::control(&conn, hot::INCOMPLETE)? != 0,
            )
        };
        let mut out = split.store.local_files(&listed);
        let incomplete = incomplete::path_beside(path);
        if archive_present(&incomplete)? {
            out.push((".incomplete.sqlite".to_string(), incomplete));
        } else if expected {
            // The copy would look like one without such records.
            return Err(incomplete::missing(&incomplete));
        }
        Ok(out)
    }
}

/// What a segment's tables hold beyond, or short of, its visible units.
struct SegmentRows<'a> {
    conn: &'a Connection,
    /// In the tables, but void: deleted, taken back or never released.
    void: Vec<UnitId>,
    /// Visible, but replaced in the tables by a copy that is void.
    replaced: Connection,
}

impl<'a> SegmentRows<'a> {
    fn new(
        hot: &Connection,
        own: &super::Ownership,
        conn: &'a Connection,
    ) -> Result<Self, HistoryError> {
        let bodies: BTreeSet<(UnitId, u64)> = conn
            .prepare("SELECT kind, key, sub, seq FROM split_units WHERE body IS NOT NULL")?
            .query_map([], |r| {
                Ok((
                    UnitId::from_parts(r.get(0)?, r.get(1)?, r.get(2)?),
                    r.get::<_, i64>(3)? as u64,
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let replaced = Connection::open_in_memory()?;
        create_fresh_schema(&replaced)?;
        let mut void = Vec::new();
        let units: Vec<HeldUnit> = held(conn, "", &[])?;
        for h in units {
            let apart = bodies.contains(&(h.id, h.seq));
            match (is_visible(hot, own, &h)?, apart) {
                (false, false) => void.push(h.id),
                (true, true) => {
                    let (kind, key, sub) = h.id.parts();
                    let body: Vec<u8> = conn.query_row(
                        "SELECT body FROM split_units \
                         WHERE kind = ?1 AND key = ?2 AND sub = ?3 AND seq = ?4",
                        [kind, key, sub, h.seq as i64],
                        |r| r.get(0),
                    )?;
                    codec::write_rows(&replaced, &codec::decode(&body)?)?;
                }
                (true, false) | (false, true) => {}
            }
        }
        Ok(Self {
            conn,
            void,
            replaced,
        })
    }

    fn sum(&self, wanted: &PlannedTable<'_>, plan: &DigestPlan) -> rusqlite::Result<RowSum> {
        let mut out = RowSum::default();
        for (table, _) in PROCESS_INSTANCE_HISTORY_TABLES {
            if wanted.covers(table) {
                for conn in [self.conn, &self.replaced] {
                    out = out.merge(wanted.sum_where(conn, plan, table, "", &[], None)?);
                }
            }
        }
        for id in &self.void {
            for (table, filter, params) in codec::parts_of(*id) {
                if wanted.covers(table) {
                    let filter = format!("WHERE {filter}");
                    out = out
                        .without(wanted.sum_where(self.conn, plan, table, &filter, &params, None)?);
                }
            }
        }
        Ok(out)
    }
}

/// The digest of the read model whose hot store is on `hot`, in the read
/// transaction the caller holds on it and on each of `segments`. It equals the
/// digest of any store with the same history, however the instances are split
/// between hot store and history, and that of a store without the split.
pub fn digest_in_snapshot(
    hot: &Connection,
    segments: &BTreeMap<u64, &Connection>,
    plan: &DigestPlan,
) -> Result<HistoryDigest, HistoryError> {
    let mut parts = Vec::new();
    if hot::is_split(hot)? {
        let own = hot::ownership(hot, None)?;
        for s in &own.segments {
            let conn = segments
                .get(&s.id)
                .ok_or_else(|| HistoryError::Unreadable {
                    segment: s.id.to_string(),
                    reason: "it is not in the copy".to_string(),
                })?;
            parts.push(SegmentRows::new(hot, &own, conn)?);
        }
    }
    Ok(digest_with(hot, plan, &mut |table| {
        let mut out = RowSum::default();
        for p in &parts {
            out = out.merge(p.sum(table, plan)?);
        }
        Ok(out)
    })?)
}

/// [`digest_in_snapshot`] of the hot store at `path` and the history beside
/// it. Nothing may write them meanwhile.
pub fn digest_files(path: &Path, plan: &DigestPlan) -> Result<HistoryDigest, HistoryError> {
    let begin = |path: &Path| -> rusqlite::Result<Connection> {
        let conn = open_for_digest(path)?;
        conn.execute_batch("BEGIN DEFERRED")?;
        Ok(conn)
    };
    let hot = begin(path)?;
    let history = SqliteHistory::beside(path, 0, Box::new(|| None));
    let mut open = BTreeMap::new();
    for id in history.existing_segments()? {
        open.insert(id, begin(&history.segment_path(id))?);
    }
    digest_in_snapshot(&hot, &open.iter().map(|(id, c)| (*id, c)).collect(), plan)
}
