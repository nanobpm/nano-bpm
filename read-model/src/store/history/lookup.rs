//! What a history deletion has to find: the rows of a completed instance are
//! still deletable after it moved. Search does not come through here.

use std::collections::{BTreeSet, HashMap};

use nanobpmn_engine_core::Key;
use rusqlite::params_from_iter;
use rusqlite::types::Value;

use super::{HistoryError, Narrow, Scope, incomplete};
use crate::store::{
    DECISION_INSTANCE_COLS, DecisionInstanceRow, PUSHDOWN_MAX_IN, ProcessInstanceRow,
    PushdownTable, ReadStore, RowPushdown, map_decision_instance, map_instance,
};

/// The condition of `pushdown` that finds the fewest instances.
fn narrow(pushdown: &RowPushdown) -> Option<Narrow> {
    let keys = pushdown.keys.as_ref().map(|keys| {
        let keys = keys.iter().map(|k| Value::Integer(*k as i64));
        ("key", keys.collect::<Vec<_>>())
    });
    let definitions = pushdown.definition_keys.as_ref().map(|keys| {
        let keys = keys.iter().cloned().map(Value::Text);
        ("process_definition_key", keys.collect())
    });
    [keys, definitions]
        .into_iter()
        .flatten()
        .find(|(_, values)| values.len() <= PUSHDOWN_MAX_IN)
}

/// Whether `key` or an instance above it is in `deleted`.
fn is_deleted(key: Key, deleted: &BTreeSet<Key>, parents: &HashMap<Key, Key>) -> bool {
    let mut seen = BTreeSet::new();
    let mut next = Some(key);
    while let Some(k) = next.filter(|k| seen.insert(*k)) {
        if deleted.contains(&k) {
            return true;
        }
        next = parents.get(&k).copied();
    }
    false
}

impl ReadStore {
    /// The instance `key`, wherever it is.
    pub(in crate::store) fn split_process_instance(
        &self,
        key: Key,
    ) -> Result<Option<ProcessInstanceRow>, HistoryError> {
        let by_key = RowPushdown {
            keys: Some(vec![key]),
            ..RowPushdown::default()
        };
        self.split_instances(&by_key, Scope::Instance(key))
            .map(|mut rows| rows.pop())
    }

    /// The instances that `pushdown` admits, wherever they are, by key.
    pub(in crate::store) fn split_process_instances(
        &self,
        pushdown: &RowPushdown,
    ) -> Result<Vec<ProcessInstanceRow>, HistoryError> {
        self.split_instances(pushdown, Scope::All)
    }

    /// Also the incomplete records: only a user deletion removes them.
    fn split_instances(
        &self,
        pushdown: &RowPushdown,
        scope: Scope,
    ) -> Result<Vec<ProcessInstanceRow>, HistoryError> {
        let mut rows = Vec::new();
        if pushdown.is_empty_result() {
            return Ok(rows);
        }
        let (sql, args) = pushdown.select_sql(PushdownTable::ProcessInstances);
        let view = self.split_view(scope)?;
        view.select(
            "process_instances",
            narrow(pushdown).as_ref(),
            &sql,
            &args,
            map_instance,
            &mut |row| rows.push(row),
        )?;
        let (_, path) = self.split_on()?;
        if let Some(conn) = incomplete::open(&incomplete::path_beside(path))? {
            let found: Vec<ProcessInstanceRow> = conn
                .prepare(&sql)?
                .query_map(params_from_iter(&args), map_instance)?
                .collect::<rusqlite::Result<_>>()?;
            if !found.is_empty() {
                let deleted = view.incomplete_deletions()?;
                let parents = match deleted.is_empty() {
                    true => HashMap::new(),
                    false => incomplete::parents(path)?,
                };
                let complete: BTreeSet<Key> = rows.iter().map(|r| r.key).collect();
                rows.extend(found.into_iter().filter(|r| {
                    !complete.contains(&r.key) && !is_deleted(r.key, &deleted, &parents)
                }));
            }
        }
        rows.sort_by_key(|r| r.key);
        Ok(rows)
    }

    /// Visits the decision instances with this key in this column, or all of
    /// them, wherever they are. Those of an incomplete record are left out: they
    /// go with its instance.
    pub(in crate::store) fn split_decision_instances(
        &self,
        of: Option<(&'static str, Key)>,
        visit: &mut dyn FnMut(DecisionInstanceRow),
    ) -> Result<(), HistoryError> {
        let narrow: Option<Narrow> =
            of.map(|(column, key)| (column, vec![Value::Integer(key as i64)]));
        let mut sql = format!("SELECT {DECISION_INSTANCE_COLS} FROM decision_instances");
        let mut args = Vec::new();
        if let Some((column, values)) = &narrow {
            sql.push_str(&format!(" WHERE {column} = ?"));
            args.clone_from(values);
        }
        self.split_view(Scope::All)?.select(
            "decision_instances",
            narrow.as_ref(),
            &sql,
            &args,
            map_decision_instance,
            visit,
        )
    }
}
