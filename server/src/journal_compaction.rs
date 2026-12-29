//! Compaction of the journal by the periodic snapshot loops (#4694).
//!
//! The read model commits without a sync, so a power loss can rewind it. These
//! are the loops' only way to compact: they make its position durable first,
//! and when that fails they keep the whole journal. Both do blocking file I/O:
//! call them on the blocking pool.

use crate::readstore::ReadModel;
use crate::seglog::{self, SegShared};

/// Compacts a single-partition journal up to `bound`, but never past what the
/// read model has durably projected. Returns the number of segments removed.
pub(crate) fn compact(shared: &SegShared, store: &ReadModel, bound: u64) -> usize {
    when_synced(store, 1, |exported| {
        let exported = exported.first().copied().unwrap_or(0);
        seglog::compact(shared, bound.min(exported))
    })
}

/// Compacts a multi-partition journal. A sealed segment may go only once every
/// partition's snapshot covers it (`covered`), every partition has durably
/// projected it AND, in lean mode, its variables are durable in the var store
/// (`var_position`). Hence the per-partition min of the last two. All slices
/// are indexed by global partition id. Returns the number of segments removed.
pub(crate) fn compact_multi(
    shared: &SegShared,
    store: &ReadModel,
    covered: &[u64],
    var_position: &[u64],
) -> usize {
    when_synced(store, var_position.len(), |exported| {
        let gate: Vec<u64> = exported
            .iter()
            .zip(var_position)
            .map(|(e, v)| (*e).min(*v))
            .collect();
        seglog::compact_multi(shared, covered, &gate)
    })
}

/// Runs `compact` with the per-partition positions that the read model keeps
/// through a power loss, or not at all when they could not be made durable.
fn when_synced(
    store: &ReadModel,
    partitions: usize,
    compact: impl FnOnce(&[u64]) -> usize,
) -> usize {
    match store.sync_compaction_watermarks(partitions) {
        Ok(exported) => compact(&exported),
        Err(e) => {
            tracing::warn!(
                "journal compaction skipped: syncing the read model's exported position failed: {e}"
            );
            0
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::readstore::ReadStore;

    /// One shard that cannot be synced keeps the journal for every partition.
    #[test]
    fn nothing_is_compacted_when_a_shard_fails_to_sync() {
        let dir = tempfile::tempdir().unwrap();
        let path = |p: u64| dir.path().join(format!("p{p}.sqlite"));
        let shards = (0..2).map(|p| {
            let shard = ReadStore::open(Some(&path(p))).unwrap();
            shard.advance_exported(5 + p as usize).unwrap();
            (p, Arc::new(shard))
        });
        let store = ReadModel::from_shards(shards.collect());
        let removed = when_synced(&store, 2, |exported| {
            assert_eq!(exported, [5, 6]);
            3
        });
        assert_eq!(removed, 3);

        let mut wal = path(1).into_os_string();
        wal.push("-wal");
        std::fs::remove_file(wal).unwrap();
        let removed = when_synced(&store, 2, |_| panic!("compacted after a failed sync"));
        assert_eq!(removed, 0);
    }
}
