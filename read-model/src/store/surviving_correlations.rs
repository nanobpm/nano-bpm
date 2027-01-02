//! Message correlation history of a journal tail that recovery plants the
//! cursor past without exporting it (#4520).
//!
//! The engine state holds no correlation history, and the terminal archive lacks
//! what was not yet exported when the read model was lost. So the tail's message
//! records go through the live projector into a scratch store in memory, and the
//! rows it makes that the read model lacks are copied over.

use std::collections::BTreeSet;

use nanobpmn_engine_core::{Event, Key, MessageSubscription, State};
use rusqlite::{Connection, OptionalExtension as _, Transaction, params};

use super::{
    CORRELATION_PENDING_DDL, REPLACE_CORRELATION, ReadStore, entry_instant, is_non_interrupting,
    is_tracked_message_wait, project_event, wait_host_key,
};

/// What the tail says about messages.
#[derive(Default)]
struct Tail {
    /// The instances its message records name.
    instances: BTreeSet<Key>,
    /// The subscriptions it opens.
    opened: BTreeSet<Key>,
    /// The `(subscription, message)` pairs it correlates or acknowledges.
    correlated: BTreeSet<(Key, Key)>,
    /// Whether it starts an instance by message.
    starts: bool,
}

impl Tail {
    fn of(events: &[&Event]) -> Self {
        let mut tail = Self::default();
        for event in events {
            match event {
                Event::MessageSubscriptionCreated {
                    subscription_key,
                    instance_key,
                    ..
                } => {
                    tail.opened.insert(*subscription_key);
                    tail.instances.insert(*instance_key);
                }
                Event::MessageCorrelated {
                    subscription_key,
                    message_key,
                    instance_key,
                    ..
                }
                | Event::RemoteMessageCorrelation {
                    subscription_key,
                    message_key,
                    instance_key,
                    ..
                } => {
                    tail.correlated.insert((*subscription_key, *message_key));
                    tail.instances.insert(*instance_key);
                }
                Event::MessageCorrelationAcknowledged {
                    subscription_key,
                    message_key,
                    ..
                } => {
                    tail.correlated.insert((*subscription_key, *message_key));
                }
                Event::MessageStartEventCorrelated { instance_key, .. } => {
                    tail.starts = true;
                    tail.instances.insert(*instance_key);
                }
                _ => {}
            }
        }
        tail
    }
}

/// Projects the message records of `events` into a scratch store. `None` when
/// they correlate nothing. `floor` is the journal position before the first
/// event, and `state` the engine state after the last one.
pub(super) fn replay(
    store: &ReadStore,
    state: &State,
    floor: u64,
    events: &[&Event],
) -> rusqlite::Result<Option<ReadStore>> {
    let mut tail = Tail::of(events);
    if tail.correlated.is_empty() && !tail.starts {
        return Ok(None);
    }
    // The waits that were opened below the floor. The engine keeps a settled one
    // for as long as its instance.
    let older: Vec<(&MessageSubscription, Key)> = tail
        .correlated
        .iter()
        .filter(|(subscription, _)| !tail.opened.contains(subscription))
        .filter_map(|(subscription, message)| {
            Some((state.message_subscriptions.get(subscription)?, *message))
        })
        .filter(|(sub, _)| is_tracked_message_wait(sub.element_instance_key, &sub.kind))
        .collect();
    tail.instances
        .extend(older.iter().map(|(sub, _)| sub.instance_key));

    let scratch = ReadStore::open(None)?;
    // A creation from before version pinning looks its definition up.
    scratch.seed_definitions_from_engine_state(state)?;
    {
        let mut conn = scratch.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        let created: BTreeSet<Key> = events
            .iter()
            .filter_map(|event| match event {
                Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .collect();
        for key in tail.instances.difference(&created) {
            seed_instance(&tx, store, state, *key)?;
        }
        // One that gets its business id in the tail had none at the floor.
        for event in events {
            if let Event::ProcessInstanceBusinessIdAssigned { instance_key, .. } = event {
                tx.execute(
                    "UPDATE process_instances SET business_id = NULL WHERE key = ?1",
                    params![*instance_key as i64],
                )?;
            }
        }
        for (sub, message_key) in older {
            seed_wait(&tx, sub, message_key)?;
        }
        let instants = entry_instant::entry_instants(events, super::now_ms());
        for ((event, now_ms), position) in events.iter().zip(instants).zip(floor + 1..) {
            match event {
                Event::ProcessInstanceCreated { instance_key, .. }
                | Event::ProcessInstanceBusinessIdAssigned { instance_key, .. }
                    if !tail.instances.contains(instance_key) => {}
                Event::ProcessInstanceCreated { .. }
                | Event::ProcessInstanceBusinessIdAssigned { .. }
                | Event::MessageSubscriptionCreated { .. }
                | Event::MessageSubscriptionCanceled { .. }
                | Event::MessageCorrelated { .. }
                | Event::RemoteMessageCorrelation { .. }
                | Event::MessageCorrelationAcknowledged { .. }
                | Event::MessageStartEventCorrelated { .. } => {
                    project_event(&tx, event, position, now_ms)?;
                }
                _ => {}
            }
        }
        tx.commit()?;
    }
    Ok(Some(scratch))
}

/// Gives the scratch store an instance created below the floor, for its business
/// id. What it ran when it consumed a message is not known here, and not copied.
fn seed_instance(
    tx: &Transaction,
    store: &ReadStore,
    state: &State,
    key: Key,
) -> rusqlite::Result<()> {
    let row: Option<(String, Option<String>)> = {
        let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT process_id, business_id FROM process_instances WHERE key = ?1",
            params![key as i64],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
    };
    // An adoption restores the instances it runs only after this.
    let row = row.or_else(|| {
        let instance = state.instances.get(&key)?;
        Some((instance.process_id.clone(), instance.business_id.clone()))
    });
    let Some((process_id, business_id)) = row else {
        // It runs on another partition.
        return Ok(());
    };
    tx.execute(
        "INSERT OR IGNORE INTO process_instances (key, process_id, process_definition_id, \
         process_definition_key, version, state, start_date_ms, has_incident, tags, business_id) \
         VALUES (?1, ?2, ?2, '', 0, 0, 0, 0, '', ?3)",
        params![key as i64, process_id, business_id],
    )
    .map(|_| ())
}

/// Gives the scratch store a wait opened below the floor, and its reservation
/// for `message_key`, which may have been made there too.
fn seed_wait(
    tx: &Transaction,
    sub: &MessageSubscription,
    message_key: Key,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO message_subscriptions (subscription_key, instance_key, \
         element_instance_key, element_id, message_name, correlation_key, created_at_ms, \
         non_interrupting, business_id) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, \
         (SELECT business_id FROM process_instances WHERE key = ?2))",
        params![
            sub.key as i64,
            sub.instance_key as i64,
            wait_host_key(sub.instance_key, sub.element_instance_key) as i64,
            sub.element_id,
            sub.message_name,
            sub.correlation_key,
            is_non_interrupting(&sub.kind) as i64,
        ],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO paced_message_correlations (subscription_key, message_key, \
         instance_key, element_instance_key, element_id, message_name, correlation_key, \
         business_id, business_id_captured) \
         SELECT subscription_key, ?2, instance_key, element_instance_key, element_id, \
         message_name, correlation_key, business_id, 1 \
         FROM message_subscriptions WHERE subscription_key = ?1",
        params![sub.key as i64, message_key as i64],
    )
    .map(|_| ())
}

/// Copies the correlation history of the scratch store `from` to `to`, and queues
/// it for the archive. A row `to` has stays if it says the same as the event. If
/// not, it is of an event the journal lost, whose keys were given out again.
pub(super) fn copy(from: &Connection, to: &Transaction) -> rusqlite::Result<()> {
    copy_rows(
        from,
        to,
        "correlated_message_subscriptions",
        &format!(
            "{REPLACE_CORRELATION} \
             WHERE {}",
            [
                "instance_key",
                "element_instance_key",
                "element_id",
                "message_name",
                "correlation_key",
            ]
            .map(|c| format!("correlated_message_subscriptions.{c} IS NOT excluded.{c}"))
            .join(" OR ")
        ),
    )?;
    from.execute_batch(CORRELATION_PENDING_DDL)?;
    to.execute_batch(CORRELATION_PENDING_DDL)?;
    copy_rows(from, to, "_correlation_pending", "ON CONFLICT DO NOTHING")
}

fn copy_rows(
    from: &Connection,
    to: &Transaction,
    table: &str,
    on_conflict: &str,
) -> rusqlite::Result<()> {
    let mut select = from.prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))?;
    let columns = select.column_names().collect::<Vec<_>>().join(", ");
    let count = select.column_count();
    let places = vec!["?"; count].join(", ");
    let mut insert = to.prepare(&format!(
        "INSERT INTO {table} ({columns}) VALUES ({places}) {on_conflict}"
    ))?;
    let mut rows = select.query([])?;
    while let Some(row) = rows.next()? {
        let values = (0..count)
            .map(|i| row.get::<_, rusqlite::types::Value>(i))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        insert.execute(rusqlite::params_from_iter(values))?;
    }
    Ok(())
}
