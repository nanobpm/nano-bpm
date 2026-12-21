//! The in-memory Raft log store.

use super::*;

/// In-memory Raft log store (v2 `RaftLogStorage`). Holds the log entries, the
/// persisted vote, and the committed marker in memory.
///
/// NOTE (milestone A): in-memory means the *replicated log* is volatile — only
/// the applied engine state is durable (via the state machine's `Commit`). A
/// later milestone swaps this for a `Journal`-backed store so the log itself is
/// crash-durable; the trait seam here is exactly that swap point.
#[derive(Clone, Default)]
pub struct MemLogStore {
    pub(super) inner: Arc<Mutex<MemLogInner>>,
}

#[derive(Default)]
pub(super) struct MemLogInner {
    pub(super) log: BTreeMap<u64, Entry<RaftConfig>>,
    pub(super) last_purged: Option<LogId<NodeId>>,
    pub(super) committed: Option<LogId<NodeId>>,
    pub(super) vote: Option<Vote<NodeId>>,
}

/// Normalize an openraft log-entry range request into an inclusive `lo..=hi`,
/// or `None` when the request is empty.
///
/// openraft 0.9.24 can hand the log reader a **degenerate** range (`start >
/// end`, or an exclusive end of `0`) during a promoted single-voter group's
/// rejoin/snapshot-send race: the leader keeps applying at full rate while it
/// retries an `InstallSnapshot` to the returning member, and the apply loop's
/// `(last_applied, committed]` window can momentarily invert. Passing such a
/// range straight to [`BTreeMap::range`] **panics** ("range start is greater
/// than range end in BTreeMap"). That panic used to abort the whole node (every
/// partition it hosts) under the old fatal-panic build; even now it would
/// needlessly unwind this partition's raft task. Clamping to an empty result
/// here keeps a single partition's storage read total, so a transient openraft
/// edge case can never destabilize the process.
pub(crate) fn clamp_log_range<RB: RangeBounds<u64>>(
    range: &RB,
) -> Option<std::ops::RangeInclusive<u64>> {
    use std::ops::Bound;
    let lo = match range.start_bound() {
        Bound::Included(&i) => i,
        Bound::Excluded(&i) => i.checked_add(1)?,
        Bound::Unbounded => u64::MIN,
    };
    let hi = match range.end_bound() {
        Bound::Included(&i) => i,
        Bound::Excluded(&i) => i.checked_sub(1)?, // exclusive end of 0 => empty
        Bound::Unbounded => u64::MAX,
    };
    if lo <= hi { Some(lo..=hi) } else { None }
}

impl RaftLogReader<RaftConfig> for MemLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<RaftConfig>>, StorageError<NodeId>> {
        // Guard against a degenerate (inverted/empty) range before touching the
        // BTreeMap, which would otherwise panic and unwind this partition's raft
        // task (losing the partition on this node). See `clamp_log_range`.
        let Some(bounds) = clamp_log_range(&range) else {
            return Ok(Vec::new());
        };
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(inner.log.range(bounds).map(|(_, e)| e.clone()).collect())
    }
}

impl RaftLogStorage<RaftConfig> for MemLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<RaftConfig>, StorageError<NodeId>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let last_log_id = inner
            .log
            .values()
            .next_back()
            .map(|e| e.log_id)
            .or(inner.last_purged);
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).vote = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.lock().unwrap_or_else(|e| e.into_inner()).vote)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<RaftConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<RaftConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for entry in entries {
                inner.log.insert(entry.log_id.index, entry);
            }
        }
        // In-memory: the write is immediately "durable", so report completion now.
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // Remove everything from `log_id.index` onward (inclusive).
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let _removed = inner.log.split_off(&log_id.index);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // Drop everything up to and including `log_id.index`, keep the rest.
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.last_purged = Some(log_id);
        inner.log = inner.log.split_off(&(log_id.index + 1));
        Ok(())
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .committed)
    }
}
