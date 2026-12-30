//! Remote correlations (H7): the instance's partition sends what the message's
//! partition needs to keep a correlation searchable after the instance is
//! gone, and tells it which instances were deleted. The server carries the
//! messages; each side repeats a message until it is acknowledged, and an
//! acknowledgement is given only for what both ownership records hold.

use nanobpmn_engine_core::Key;
use rusqlite::{OptionalExtension, params};

use super::projection::HistoryNow;
use super::sqlite::{answer_row, put_answer};
use super::{CorrelationAnswer, HistoryError, UnitId, codec, hot};
use crate::store::{ReadStore, partition_of};

/// What one partition sends another.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct PeerUpdate {
    /// Definitions for correlations of the receiver's messages.
    pub answers: Vec<CorrelationAnswer>,
    /// Instances of the sender that were deleted.
    pub deleted: Vec<Key>,
    /// The sender's removal version `deleted` reaches.
    pub version: u64,
}

/// More than a [`PeerUpdate`] without rows takes as JSON.
const ENVELOPE_BYTES: usize = 100;

/// The first of `rows` that take at most `max_bytes` as JSON, but at least one:
/// a row that is larger must not stop the exchange.
fn page<T: serde::Serialize>(
    rows: impl Iterator<Item = rusqlite::Result<T>>,
    max_bytes: usize,
) -> Result<Vec<T>, HistoryError> {
    let mut out = Vec::new();
    let mut bytes = 0;
    for row in rows {
        let row = row?;
        let json = serde_json::to_vec(&row)
            .map_err(|e| HistoryError::Database(format!("an update for a partition: {e}")))?;
        bytes += json.len() + 1;
        if bytes > max_bytes && !out.is_empty() {
            break;
        }
        out.push(row);
    }
    Ok(out)
}

impl ReadStore {
    /// The next update for partition `peer`; `None` when it has everything.
    /// It has at most `limit` rows of each kind and, unless a single row is
    /// larger, at most `max_bytes` as JSON. Each kind gets half of that, so
    /// neither keeps the other waiting. Also `None` during a rebuild: only its
    /// end completes the ancestors of what the replay queued.
    pub fn split_update_for(
        &self,
        peer: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Option<PeerUpdate>, HistoryError> {
        self.split_on()?;
        let half = max_bytes.saturating_sub(ENVELOPE_BYTES) / 2;
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        if hot::control(&conn, "rebuilding")? != 0 {
            return Ok(None);
        }
        // `foreign(.., peer)` is "not the peer's".
        let answers: Vec<CorrelationAnswer> = page(
            conn.prepare_cached(&format!(
                "SELECT * FROM split_answers_out WHERE NOT ({}) LIMIT ?1",
                hot::foreign("message_key", peer)
            ))?
            .query_map([limit as i64], answer_row)?,
            half,
        )?;
        let since: i64 = conn
            .query_row(
                "SELECT version FROM split_peers WHERE partition = ?1",
                [peer as i64],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        // No two deletions share a version, so a page may end after any.
        let deleted: Vec<(Key, u64)> = page(
            conn.prepare_cached(
                "SELECT key, version FROM split_tombstones WHERE version > ?1 AND revoked = 0 \
                 ORDER BY version LIMIT ?2",
            )?
            .query_map(params![since, limit as i64], |r| {
                Ok((r.get::<_, i64>(0)? as Key, r.get::<_, i64>(1)? as u64))
            })?,
            half,
        )?;
        let version = deleted.last().map_or(since as u64, |d| d.1);
        Ok(
            (!answers.is_empty() || !deleted.is_empty()).then_some(PeerUpdate {
                answers,
                deleted: deleted
                    .into_iter()
                    .map(|d| d.0)
                    .filter(|k| partition_of(*k) != peer)
                    .collect(),
                version,
            }),
        )
    }

    /// Takes an update in. When it returns `Ok`, the sender may forget it.
    pub fn split_receive(&self, update: &PeerUpdate) -> Result<(), HistoryError> {
        let (split, _) = self.split_on()?;
        let _mover = split.mover.lock().unwrap_or_else(|e| e.into_inner());
        {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                for k in &update.deleted {
                    if hot::tombstone(tx, *k)? {
                        hot::delete_tree(tx, *k, crate::store::now_ms())?;
                    }
                }
                // Most updates need it, but one of deletions alone does not.
                let mut history = None;
                for a in &update.answers {
                    let id = UnitId::Correlation(a.message_key, a.subscription_key);
                    if hot::tombstoned(tx, a.instance_key, &a.ancestors)? {
                        // A replay may bring it once more, without the ancestors.
                        hot::tombstone(tx, a.instance_key)?;
                        codec::delete_rows(tx, id)?;
                        hot::unpin_correlation(tx, id)?;
                    } else if !hot::expired(tx, id)? {
                        let history = match &mut history {
                            Some(h) => h,
                            none => none.insert(HistoryNow::open(tx, split)?),
                        };
                        if !history.holds(tx, id)? {
                            // It may come before the correlation itself.
                            put_answer(tx, "split_answers_in", a)?;
                        }
                    }
                }
                Ok(())
            })?;
        }
        self.confirm_split(split)?;
        Ok(())
    }

    /// The peer acknowledged `update`.
    pub fn split_acknowledged(&self, peer: u64, update: &PeerUpdate) -> Result<(), HistoryError> {
        self.split_on()?;
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        for a in &update.answers {
            tx.execute(
                "DELETE FROM split_answers_out WHERE message_key = ?1 AND subscription_key = ?2",
                params![a.message_key as i64, a.subscription_key as i64],
            )?;
        }
        tx.execute(
            "INSERT INTO split_peers VALUES (?1, ?2) ON CONFLICT(partition) \
             DO UPDATE SET version = MAX(version, excluded.version)",
            params![peer as i64, update.version as i64],
        )?;
        tx.commit()?;
        Ok(())
    }
}
