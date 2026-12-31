//! The runtime orphan sweep: retires read-model rows still `Active` for
//! instances the engine no longer holds.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::{
    RemoteInflight, ServerImpl, exporter_queue_drained, inflight_saturating_add_signed,
    is_orphan_suspect, orphan_candidate_in_collected, orphan_sweep_admitted, remote_sink,
};

/// Told each time the orphan sweep is about to use the read model.
#[cfg(test)]
pub(crate) type SweepProbe = Arc<std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>>;

impl ServerImpl {
    #[cfg(test)]
    fn report_sweep_uses_read_model(&self) {
        let probe = self.sweep_uses_read_model_for_test.lock();
        if let Some(probe) = &*probe.unwrap_or_else(|e| e.into_inner()) {
            let _ = probe.send(());
        }
    }

    /// One pass of the orphan sweep; returns how many rows it retired.
    ///
    /// It reads and writes the read model on the blocking pool, never on an
    /// async worker: a projection may hold the store for minutes, and a member
    /// with one worker would answer nothing meanwhile (#4988).
    pub(crate) async fn reconcile_orphans_once(&self) -> usize {
        if !orphan_sweep_admitted(
            self.orphan_sweep_authoritative.load(Ordering::Relaxed),
            self.gc_recovery_incomplete.load(Ordering::Relaxed),
            self.processing.load(Ordering::Relaxed),
        ) {
            return 0;
        }
        // #3723: heal partitions whose deferred repair was waiting on snapshot
        // recovery before they are judged by the sweep.
        self.repair_pending_partitions().await;
        // #2634: snapshot the remote indexes' candidates BEFORE collecting the
        // live set, so a key created after this point is never retired.
        let remote_indexes: Vec<RemoteInflight> = self
            .remote_inflight_indexes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        // They also mark the index's adoptions so far (#5179): a snapshot adopted
        // after this point can make a key live again, and bars the retirement.
        let remote_candidates: Vec<remote_sink::RetireCandidates> =
            remote_indexes.iter().map(|(i, _)| i.candidates()).collect();
        // Resident keys only matter to a remote index: skip collecting them
        // (a full B-tree per sweep, on each engine actor) in sqlite/tee mode.
        let want_resident = !remote_indexes.is_empty();
        // #3723: a partition with no handle this sweep contributes NOTHING to
        // `live`, so its running instances would look orphaned; candidates are
        // scoped to the collected partitions below (fail closed per partition).
        let (mut live, mut resident, mut collected) =
            self.collect_hosted_live_sets(want_resident).await;
        // #4311: page the SQLite Active rows and keep only those this first
        // live set does not hold, never the whole active backlog.
        let store = Arc::clone(&self.store);
        #[cfg(test)]
        self.report_sweep_uses_read_model();
        let suspects = tokio::task::spawn_blocking(move || {
            let suspects = store.orphan_suspects(&|k| is_orphan_suspect(k, &live, &collected));
            (suspects, live, resident, collected)
        });
        let mut sqlite_candidates;
        (sqlite_candidates, live, resident, collected) = match suspects.await {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!(%error, "read-model reconcile: reading the suspects failed");
                return 0;
            }
        };
        #[cfg(test)]
        {
            let hook = self
                .after_orphan_scan_for_test
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(hook) = hook {
                hook.await;
            }
        }
        // #3106: a suspect may be a row a concurrent snapshot adoption inserted
        // after that live set (a new running instance), so suspects are judged
        // only by a live set captured AFTER them. No suspect, no second capture.
        if !sqlite_candidates.is_empty() {
            (live, resident, collected) = self.collect_hosted_live_sets(want_resident).await;
        }
        // #3448: skip shards with held projection work (a hard pause): a row
        // whose terminal event the gate still holds is not an orphan.
        self.store.exclude_held_suffix(&mut collected);
        sqlite_candidates.retain(|k| orphan_candidate_in_collected(k, &collected));
        // Read each exporter queue AFTER `resident`: an empty queue then proves
        // every terminal enqueued before (incl. ones whose shell a snapshot
        // adoption evicted) has been applied to the index.
        let remote_retired = remote_indexes.iter().zip(remote_candidates.iter()).fold(
            0usize,
            |acc, ((index, queued), candidates)| {
                let drained = exporter_queue_drained(queued.as_deref());
                acc.saturating_add(index.retire_absent(
                    candidates,
                    &live,
                    &resident,
                    drained,
                    &|k| orphan_candidate_in_collected(k, &collected),
                ))
            },
        );
        if remote_retired > 0 {
            inflight_saturating_add_signed(
                &self.inflight,
                -(i64::try_from(remote_retired).unwrap_or(i64::MAX)),
            );
            tracing::info!(
                remote_retired,
                live = live.len(),
                "remote in-flight reconcile: retired keys the engine no longer holds \
                 (terminal never exported, e.g. dropped by an adopted snapshot)"
            );
        }
        let live_count = live.len();
        let server = self.clone();
        #[cfg(test)]
        self.report_sweep_uses_read_model();
        // The gauge follows in the same job, so a sweep dropped while it waits
        // cannot retire rows without counting them.
        let retired = tokio::task::spawn_blocking(move || {
            server.retire_orphans(sqlite_candidates, &live, &collected)
        });
        let reconciled = match retired.await {
            Ok(reconciled) => reconciled,
            Err(error) => {
                tracing::warn!(%error, "read-model reconcile: retiring the orphans failed");
                return 0;
            }
        };
        if reconciled > 0 {
            tracing::info!(
                reconciled,
                live = live_count,
                "read-model reconcile: retired orphaned Active rows (runtime sweep)"
            );
        }
        reconciled
    }
}
