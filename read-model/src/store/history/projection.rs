//! The projection's side of the split: what an event does to an instance the
//! history owns (H3, H4, H6). Runs inside the projection's own transaction, so
//! the ownership change, the event and the cursor commit together.

use std::collections::HashMap;

use nanobpmn_engine_core::{Event, Key};
use rusqlite::{Connection, OptionalExtension, params};

use super::split::{Split, is_owned};
use super::{
    HeldUnit, HistoryError, HistoryView, Ownership, PurgeReason, Scope, TableRows, UnitId, codec,
    hot,
};
use crate::store::{CORRELATION_PENDING_DDL, message_start_subscription_key, partition_of};

/// What to do with an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::store) enum Route {
    /// Project it.
    Project,
    /// Its effect is in the history already, or its instance is gone. Only the
    /// audit trail, which is no part of the instance, still takes it.
    Skip,
}

/// The bookkeeping of one hot instance this batch touched.
struct Track {
    /// Set by a creation in this batch.
    created: Option<u64>,
    revision: u64,
}

/// One projected batch.
pub(in crate::store) struct SplitBatch<'a> {
    split: &'a Split,
    /// Positions up to here may be a replay.
    high: u64,
    queued: bool,
    /// The log lost events before: a new instance may have the key of one the
    /// history still knows.
    keys_reused: bool,
    /// During a rebuild: consumptions after this position need an answer, also
    /// when their instance is not here yet.
    unanswered_after: Option<u64>,
    /// Instances known to be hot.
    hot: HashMap<Key, Track>,
    /// Opened by the first lookup; the write lock keeps it current.
    view: Option<(Ownership, Box<dyn HistoryView>)>,
}

/// Where an instance is that is not hot.
enum Held {
    Yes(HeldUnit),
    /// Only as a copy that its own or an ancestor's deletion hides. Has the
    /// ancestors.
    Deleted(Vec<Key>),
    No,
    Unreadable(HistoryError),
}

impl<'a> SplitBatch<'a> {
    pub(in crate::store) fn begin(conn: &Connection, split: &'a Split) -> rusqlite::Result<Self> {
        Ok(Self {
            split,
            high: hot::control(conn, "high_position")? as u64,
            queued: conn
                .prepare_cached("SELECT 1 FROM split_changes")?
                .exists([])?,
            keys_reused: hot::control(conn, "epoch")? > 1,
            unanswered_after: if hot::control(conn, "rebuilding")? != 0 {
                Some(hot::control(conn, hot::ANSWERED)? as u64)
            } else {
                None
            },
            hot: HashMap::new(),
            view: None,
        })
    }

    /// For applying the queue itself, in order.
    pub(super) fn ignore_queue(&mut self) {
        self.queued = false;
    }

    fn is_hot(&self, conn: &Connection, key: Key) -> rusqlite::Result<bool> {
        Ok(self.hot.contains_key(&key)
            || conn
                .prepare_cached("SELECT 1 FROM process_instances WHERE key = ?1")?
                .exists([key as i64])?)
    }

    fn track(&mut self, key: Key, position: u64, created: bool) {
        let t = self.hot.entry(key).or_insert(Track {
            created: None,
            revision: position,
        });
        t.revision = position;
        if created {
            t.created = Some(position);
        }
    }

    /// Looks `id` up in the history.
    fn find(&mut self, conn: &Connection, id: UnitId, of: Key) -> Result<Held, HistoryError> {
        // One view serves the batch when every segment is readable; otherwise
        // each lookup opens those it needs.
        if self.view.is_none() {
            let own = hot::ownership_in_batch(conn, None)?;
            if own.segments.is_empty() {
                return Ok(Held::No);
            }
            match self.split.store.view(&own, Scope::All) {
                Ok(v) => self.view = Some((own, v)),
                Err(HistoryError::Unreadable { .. }) => {
                    // A segment whose range excludes the key cannot hold it.
                    return match self.split.store.view(&own, Scope::Instance(of)) {
                        Ok(v) => pick(conn, &own, v.as_ref(), id),
                        Err(e @ HistoryError::Unreadable { .. }) => Ok(Held::Unreadable(e)),
                        Err(e) => Err(e),
                    };
                }
                Err(e) => return Err(e),
            }
        }
        match &self.view {
            Some((own, v)) => pick(conn, own, v.as_ref(), id),
            None => Ok(Held::No),
        }
    }

    /// Records the deletion of the descendants of `key` in the history, whose
    /// lineage is only there. The removal pass does it for those in a file that
    /// cannot be read now.
    fn tombstone_descendants(
        &self,
        conn: &Connection,
        key: Key,
        now_ms: u64,
    ) -> Result<(), HistoryError> {
        let own = hot::ownership_in_batch(conn, None)?;
        for s in &own.segments {
            let view = match self.split.store.view(&own, Scope::Segment(s.id)) {
                Ok(v) => v,
                Err(e @ HistoryError::Unreadable { .. }) => {
                    tracing::warn!(instance = key, error = %e, "a deletion waits for a history file");
                    continue;
                }
                Err(e) => return Err(e),
            };
            for h in view.descendants(key)? {
                // A void copy says nothing. The projection finds the hot ones.
                if is_owned(&own, &h) && !self.is_hot(conn, h.instance_key)? {
                    match h.id {
                        UnitId::Instance(k) => hot::tombstone_descendant(conn, k, now_ms)?,
                        // Its instance is of another partition.
                        UnitId::Correlation(..) => hot::tombstone(conn, h.instance_key)?,
                    };
                }
            }
        }
        Ok(())
    }

    /// Decides what `event` at `position` does, taking its instance back from
    /// the history first when it changes it.
    pub(in crate::store) fn route(
        &mut self,
        conn: &Connection,
        event: &Event,
        position: u64,
        now_ms: u64,
    ) -> Result<Route, HistoryError> {
        let Some(key) = event.instance_key() else {
            return Ok(Route::Project);
        };
        if partition_of(key) != self.split.config.partition {
            return Ok(Route::Project);
        }
        if let Event::ProcessInstanceHistoryDeleted { .. } = event {
            // Hides every copy, here and in the history, from this commit on.
            if hot::tombstone(conn, key)? {
                self.tombstone_descendants(conn, key, now_ms)?;
            }
            return Ok(Route::Project);
        }
        let created = matches!(event, Event::ProcessInstanceCreated { .. });
        // Later changes wait behind a queued one, to keep their order.
        if self.queued
            && conn
                .prepare_cached("SELECT 1 FROM split_changes WHERE key = ?1")?
                .exists([key as i64])?
        {
            queue(conn, key, event, position, now_ms)?;
            return Ok(Route::Skip);
        }
        // A key is new when its creation is: nothing to look up, which keeps
        // the common path free of the history.
        let new = created && position > self.high;
        if new && self.keys_reused {
            hot::supersede(conn, key)?;
        }
        if new || self.is_hot(conn, key)? {
            self.track(key, position, created);
            return Ok(Route::Project);
        }
        // Before anything may skip it: a deletion of its ancestor must still
        // reach the descendants replayed after it.
        note_lineage(conn, event)?;
        let ancestors = hot::ancestors(conn, key)?;
        if hot::tombstoned(conn, key, &ancestors)? {
            hot::tombstone_found_later(conn, key, &ancestors, now_ms)?;
            return Ok(Route::Skip);
        }
        match self.find(conn, UnitId::Instance(key), key)? {
            Held::Yes(h) if position <= h.revision => Ok(Route::Skip),
            Held::Deleted(ancestors) => {
                // The copy that shows it will be removed.
                hot::tombstone_found_later(conn, key, &ancestors, now_ms)?;
                Ok(Route::Skip)
            }
            Held::Yes(h) => {
                self.recall(conn, &h, position)?;
                self.track(key, position, false);
                Ok(Route::Project)
            }
            Held::Unreadable(e) => {
                tracing::warn!(instance = key, error = %e, "a late change waits for its history file");
                queue(conn, key, event, position, now_ms)?;
                self.queued = true;
                Ok(Route::Skip)
            }
            // Also its creation, when a replay brings that again.
            Held::No if hot::expired(conn, UnitId::Instance(key))? => Ok(Route::Skip),
            Held::No => {
                self.track(key, position, created);
                Ok(Route::Project)
            }
        }
    }

    /// Takes an instance back to the hot store. The copy stays in the history,
    /// hidden, until the instance is handed off again: until then it is what a
    /// rebuild after the loss of the hot store starts from, so the log is needed
    /// only from the change at `position` that takes the instance back.
    fn recall(
        &mut self,
        conn: &Connection,
        h: &HeldUnit,
        position: u64,
    ) -> Result<(), HistoryError> {
        let unit = match &self.view {
            Some((_, v)) => v.read(h.id, h.seq)?,
            None => {
                let own = hot::ownership_in_batch(conn, None)?;
                self.split
                    .store
                    .view(&own, Scope::Instance(h.instance_key))?
                    .read(h.id, h.seq)?
            }
        }
        .ok_or_else(|| HistoryError::Database("a held unit has no rows".to_string()))?;
        hot::purge(conn, h.id, PurgeReason::Recalled)?;
        // The rows keep the keys they were given.
        hot::set(conn, "recalling", 1)?;
        let replayed = take_replayed_audit(conn, &unit.rows)?;
        codec::write_rows(conn, &unit.rows)?;
        for (audit, remaining) in replayed {
            conn.prepare_cached("UPDATE main.audit_logs SET remaining = ?2 WHERE key = ?1")?
                .execute([audit, remaining])?;
        }
        hot::set(conn, "recalling", 0)?;
        for a in &h.ancestors {
            conn.prepare_cached("INSERT OR IGNORE INTO split_ancestors VALUES (?1, ?2)")?
                .execute(params![h.instance_key as i64, *a as i64])?;
        }
        conn.prepare_cached("INSERT OR REPLACE INTO split_instances VALUES (?1, ?2, ?3, ?4, 1)")?
            .execute(params![
                h.instance_key as i64,
                h.created as i64,
                h.revision as i64,
                position.saturating_sub(1) as i64
            ])?;
        Ok(())
    }

    /// Follows the projection of `event` at `position`.
    pub(in crate::store) fn projected(
        &mut self,
        conn: &Connection,
        event: &Event,
        position: u64,
        now_ms: u64,
    ) -> rusqlite::Result<()> {
        if let Some((message, subscription)) = consumption(event)
            && partition_of(message) != self.split.config.partition
        {
            hot::queue_answer(conn, message, subscription, position)?;
            if let Some(instance) = event.instance_key()
                && self.unanswered_after.is_some_and(|after| position > after)
            {
                hot::note_unresolved(conn, message, subscription, instance, position)?;
            }
        }
        if let Event::ProcessInstanceMigrated {
            instance_key,
            target_process_definition_key,
            ..
        } = event
            && self.unanswered_after.is_some()
        {
            hot::note_unresolved_migration(conn, *instance_key, *target_process_definition_key)?;
        }
        if let Event::ProcessInstanceHistoryDeleted { instance_key } = event {
            conn.execute(
                "DELETE FROM split_changes WHERE key = ?1 OR key IN \
                 (SELECT key FROM split_ancestors WHERE ancestor = ?1)",
                [*instance_key as i64],
            )?;
            for k in hot::delete_tree(conn, *instance_key, now_ms)? {
                self.hot.remove(&k);
            }
        }
        Ok(())
    }

    /// Records what the batch did, before it commits.
    pub(in crate::store) fn finish(
        mut self,
        conn: &Connection,
        end: u64,
    ) -> Result<(), HistoryError> {
        for (key, t) in std::mem::take(&mut self.hot) {
            // Rows from before the split have no creation position and no pin.
            conn.prepare_cached(&format!(
                "INSERT INTO split_instances (key, created, revision, pin, done) \
                 SELECT ?1, COALESCE(?2, 0), ?3, ?2 - 1, {} \
                 FROM process_instances WHERE key = ?1 \
                 ON CONFLICT(key) DO UPDATE SET revision = excluded.revision, done = excluded.done",
                crate::store::terminal_state_predicate("state")
            ))?
            .execute(params![
                key as i64,
                t.created.map(|c| c as i64),
                t.revision as i64
            ])?;
        }
        self.settle_correlations(conn)?;
        if end > self.high {
            hot::set(conn, "high_position", end as i64)?;
        }
        Ok(())
    }

    /// Drops the remote correlations this batch wrote again that the history
    /// holds already, or whose instance was deleted before they arrived.
    fn settle_correlations(&mut self, conn: &Connection) -> Result<(), HistoryError> {
        conn.prepare_cached(CORRELATION_PENDING_DDL)?.execute([])?;
        let written: Vec<(i64, i64, i64, i64)> = conn
            .prepare_cached(&format!(
                "SELECT c.message_key, c.subscription_key, c.instance_key, p.position \
                 FROM temp._correlation_pending p \
                 JOIN main.correlated_message_subscriptions c USING (message_key, subscription_key) \
                 WHERE {}",
                hot::foreign("c.instance_key", self.split.config.partition)
            ))?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (m, s, instance, position) in written {
            let id = UnitId::Correlation(m as Key, s as Key);
            conn.prepare_cached(
                "INSERT OR IGNORE INTO split_correlation_pins VALUES (?1, ?2, ?3)",
            )?
            .execute([m, s, position - 1])?;
            let gone = hot::tombstoned(conn, instance as Key, &[])?
                || hot::expired(conn, id)?
                || match self.find(conn, id, instance as Key)? {
                    Held::Yes(_) | Held::Deleted(_) => true,
                    Held::No => false,
                    // Committing it could show it twice; the export retries.
                    Held::Unreadable(e) => return Err(e),
                };
            if gone {
                codec::delete_rows(conn, id)?;
                hot::unpin_correlation(conn, id)?;
            }
        }
        Ok(())
    }
}

/// Removes the audit entries among `rows` that a replay wrote again, and
/// returns them with the records of their command still to come. The entry
/// itself is a record of the log and not of the instance, so a replay projects
/// it even when the history owns the instance.
fn take_replayed_audit(conn: &Connection, rows: &[TableRows]) -> rusqlite::Result<Vec<(i64, i64)>> {
    let mut stmt =
        conn.prepare_cached("DELETE FROM main.audit_logs WHERE key = ?1 RETURNING remaining")?;
    let mut out = Vec::new();
    for key in codec::ints(rows, "audit_logs", "key") {
        let remaining: Option<i64> = stmt.query_row([key], |r| r.get(0)).optional()?;
        out.extend(remaining.map(|r| (key, r)));
    }
    Ok(out)
}

/// The message and subscription of a consumption by an instance: the events
/// whose projection writes `message_correlation_definitions`.
fn consumption(event: &Event) -> Option<(Key, Key)> {
    match event {
        Event::MessageCorrelated {
            message_key,
            subscription_key,
            ..
        } => Some((*message_key, *subscription_key)),
        Event::MessageStartEventCorrelated {
            message_key,
            process_definition_key,
            message_name,
            ..
        } => Some((
            *message_key,
            message_start_subscription_key(*process_definition_key, message_name),
        )),
        _ => None,
    }
}

/// Keeps the lineage of an instance whose creation may not be projected again.
fn note_lineage(conn: &Connection, event: &Event) -> rusqlite::Result<()> {
    if let Event::ProcessInstanceCreated {
        instance_key,
        parent_process_instance_key: Some(parent),
        ..
    } = event
    {
        conn.prepare_cached(
            "INSERT OR IGNORE INTO split_ancestors SELECT ?1, ?2 \
             UNION SELECT ?1, ancestor FROM split_ancestors WHERE key = ?2",
        )?
        .execute([*instance_key as i64, *parent as i64])?;
    }
    Ok(())
}

/// The history as of one transaction that moves nothing. Opened once, however
/// many lookups follow.
pub(super) struct HistoryNow {
    own: Ownership,
    view: Box<dyn HistoryView>,
}

impl HistoryNow {
    pub(super) fn open(conn: &Connection, split: &Split) -> Result<Self, HistoryError> {
        split.step("history opened for an exchange")?;
        let own = hot::ownership_in_batch(conn, None)?;
        let view = split.store.view(&own, Scope::All)?;
        Ok(Self { own, view })
    }

    /// Whether the history owns correlation `id`.
    pub(super) fn holds(&self, conn: &Connection, id: UnitId) -> Result<bool, HistoryError> {
        let held = pick(conn, &self.own, self.view.as_ref(), id)?;
        Ok(matches!(held, Held::Yes(_)))
    }
}

/// The one copy of `id` the history owns.
fn pick(
    conn: &Connection,
    own: &Ownership,
    view: &dyn HistoryView,
    id: UnitId,
) -> Result<Held, HistoryError> {
    let mut deleted = None;
    for h in view.find(id)? {
        if !is_owned(own, &h) {
            continue;
        }
        if !hot::tombstoned(conn, h.instance_key, &h.ancestors)? {
            return Ok(Held::Yes(h));
        }
        deleted = Some(h.ancestors);
    }
    Ok(deleted.map_or(Held::No, Held::Deleted))
}

fn queue(
    conn: &Connection,
    key: Key,
    event: &Event,
    position: u64,
    now_ms: u64,
) -> Result<(), HistoryError> {
    let json = serde_json::to_string(event).map_err(|e| HistoryError::Database(e.to_string()))?;
    conn.prepare_cached("INSERT OR IGNORE INTO split_changes VALUES (?1, ?2, ?3, ?4)")?
        .execute(params![position as i64, key as i64, now_ms as i64, json])?;
    Ok(())
}

/// The oldest queued change whose file may be readable again.
pub(super) fn next_queued(
    conn: &Connection,
    after: i64,
) -> rusqlite::Result<Option<(i64, i64, String)>> {
    conn.prepare_cached(
        "SELECT position, now_ms, event FROM split_changes WHERE position > ?1 \
         ORDER BY position LIMIT 1",
    )?
    .query_row([after], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    .optional()
}
