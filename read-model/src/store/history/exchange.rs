//! Remote correlations (H7): the instance's partition sends what the message's
//! partition needs to keep a correlation searchable after the instance is
//! gone, and tells it which instances were deleted. The server carries the
//! messages; each side repeats a message until it is acknowledged, and an
//! acknowledgement is given only for what both ownership records hold.

use nanobpmn_engine_core::Key;
use rusqlite::{Connection, OptionalExtension, params};

use super::projection::holds_correlation;
use super::sqlite::{answer_row, join_keys};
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

pub(super) fn put_answer(conn: &Connection, a: &CorrelationAnswer) -> rusqlite::Result<()> {
    conn.prepare_cached("INSERT OR REPLACE INTO split_answers_in VALUES (?1,?2,?3,?4,?5)")?
        .execute(params![
            a.message_key as i64,
            a.subscription_key as i64,
            a.instance_key as i64,
            a.definition,
            join_keys(&a.ancestors)
        ])?;
    Ok(())
}

impl ReadStore {
    /// The next update for partition `peer`; `None` when it has everything.
    pub fn split_update_for(
        &self,
        peer: u64,
        limit: usize,
    ) -> Result<Option<PeerUpdate>, HistoryError> {
        self.split_on()?;
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // `foreign(.., peer)` is "not the peer's".
        let answers: Vec<CorrelationAnswer> = conn
            .prepare_cached(&format!(
                "SELECT * FROM split_answers_out WHERE NOT ({}) LIMIT ?1",
                hot::foreign("message_key", peer)
            ))?
            .query_map([limit as i64], answer_row)?
            .collect::<rusqlite::Result<_>>()?;
        let since: i64 = conn
            .query_row(
                "SELECT version FROM split_peers WHERE partition = ?1",
                [peer as i64],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        // A store taken over gives many deletions one version: a page never
        // ends inside one.
        let last: Option<i64> = conn
            .prepare_cached(
                "SELECT MAX(version) FROM (SELECT version FROM split_tombstones \
                 WHERE version > ?1 ORDER BY version LIMIT ?2)",
            )?
            .query_row(params![since, limit as i64], |r| r.get(0))?;
        let version = last.unwrap_or(since);
        let deleted: Vec<Key> = conn
            .prepare_cached(
                "SELECT key FROM split_tombstones WHERE version > ?1 AND version <= ?2",
            )?
            .query_map([since, version], |r| r.get::<_, i64>(0).map(|k| k as Key))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(
            (!answers.is_empty() || version > since).then_some(PeerUpdate {
                answers,
                deleted: deleted
                    .into_iter()
                    .filter(|k| partition_of(*k) != peer)
                    .collect(),
                version: version as u64,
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
                        hot::delete_tree(tx, *k)?;
                    }
                }
                for a in &update.answers {
                    let id = UnitId::Correlation(a.message_key, a.subscription_key);
                    if hot::tombstoned(tx, a.instance_key, &a.ancestors)? {
                        codec::delete_rows(tx, id)?;
                        hot::unpin_correlation(tx, id)?;
                    } else if !hot::expired(tx, id)? && !holds_correlation(tx, split, id)? {
                        // It may come before the correlation itself.
                        put_answer(tx, a)?;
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
