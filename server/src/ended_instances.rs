//! Selecting the ended instances of a process definition for history deletion
//! (#2281, #4311).

use nanobpmn_engine_core::ProcessInstanceState;

use crate::{dedupe_selected_descendants, readstore};

/// The keys of the ENDED (COMPLETED or TERMINATED) instances of
/// `process_definition_keys` that `read` — the live store plus terminal archive
/// enumeration, narrowed by a [`readstore::RowPushdown`] (#4311) — returns,
/// sorted (#2281). A failed read is an error, never a fallback to the live
/// store alone: that would silently leave archived history behind while the
/// batch reports completed.
///
/// Descendants covered by a selected ancestor are dropped
/// ([`dedupe_selected_descendants`]) using this node's own parent links,
/// which may pass through instances of other definitions or states: those
/// ancestors are read by key, one level at a time. A call-activity child runs
/// in its parent's engine, so both rows live on the same node and every node
/// dedupes its OWN selection — including a peer answering
/// `ListDefinitionInstances { ended: true }`, whose parent rows the
/// coordinator's store does not hold (#2281).
pub(crate) fn ended_definition_instance_keys<E: std::fmt::Display>(
    read: impl Fn(&readstore::RowPushdown) -> Result<Vec<readstore::ProcessInstanceRow>, E>,
    process_definition_keys: &[u64],
) -> Result<Vec<u64>, String> {
    let read = |pushdown: readstore::RowPushdown| {
        read(&pushdown).map_err(|e| format!("history enumeration failed (archive unreadable): {e}"))
    };
    let ended = [
        ProcessInstanceState::Completed,
        ProcessInstanceState::Terminated,
    ];
    let keys: std::collections::BTreeSet<String> =
        process_definition_keys.iter().map(u64::to_string).collect();
    let keys: Vec<String> = keys.into_iter().collect();
    let mut parents: std::collections::HashMap<u64, Option<u64>> = std::collections::HashMap::new();
    let mut out: Vec<u64> = Vec::new();
    // A set above `PUSHDOWN_MAX_IN` would not be pushed at all: read in chunks.
    for chunk in keys.chunks(readstore::PUSHDOWN_MAX_IN) {
        let rows = read(readstore::RowPushdown {
            definition_keys: Some(chunk.to_vec()),
            states: Some(ended.to_vec()),
            ..readstore::RowPushdown::default()
        })?;
        // The pushdown is a superset filter: re-check every row.
        for row in rows {
            if chunk.contains(&row.process_definition_key) && ended.contains(&row.state) {
                parents.insert(row.key, row.parent_process_instance_key);
                out.push(row.key);
            }
        }
    }
    // Walk a frontier of parents found by the previous level and not read
    // yet: a level never rescans rows already read, and a parent cycle ends.
    let mut frontier: std::collections::BTreeSet<u64> = parents
        .values()
        .filter_map(|p| *p)
        .filter(|p| !parents.contains_key(p))
        .collect();
    while !frontier.is_empty() {
        let level: Vec<u64> = std::mem::take(&mut frontier).into_iter().collect();
        // A parent with no row anywhere ends its chain.
        parents.extend(level.iter().map(|k| (*k, None)));
        for chunk in level.chunks(readstore::PUSHDOWN_MAX_IN) {
            let rows = read(readstore::RowPushdown {
                keys: Some(chunk.to_vec()),
                ..readstore::RowPushdown::default()
            })?;
            for row in rows {
                if chunk.contains(&row.key) {
                    parents.insert(row.key, row.parent_process_instance_key);
                    if let Some(p) = row.parent_process_instance_key {
                        frontier.insert(p);
                    }
                }
            }
        }
        frontier.retain(|p| !parents.contains_key(p));
    }
    out.sort_unstable();
    out.dedup();
    Ok(dedupe_selected_descendants(out, |key| {
        parents.get(&key).copied().flatten()
    }))
}
