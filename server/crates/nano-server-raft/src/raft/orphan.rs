//! Leader-proposed off-heap orphan quarantine.

use super::*;

/// The engine-actor → Raft-leader propose channel for off-heap orphans
/// (#1447): an orphan detected inside replicated state-machine application is
/// handed to this queue (via [`OrphanQueueSink`]) and proposed by the
/// partition LEADER as a STAMPED `Command::QuarantineOffheapOrphan` — the
/// leader resolves the incident metadata from its own state, so every replica
/// applies the identical incident whatever its local residency. Unbounded:
/// orphan detection is rare (a lost spill row) and each item is tiny; the
/// journal's in-flight set keeps a key from being queued twice.
pub(super) type OrphanQueue = tokio::sync::mpsc::UnboundedSender<(
    nanobpmn_engine_core::Key,
    nanobpmn_engine_core::OrphanKind,
)>;

/// The journal-facing half of the orphan propose channel (#1447): implements
/// the storage layer's `OrphanSink` trait so the engine actor can hand an
/// orphan key off without blocking.
#[derive(Debug)]
pub(super) struct OrphanQueueSink {
    tx: OrphanQueue,
}

impl nano_server_storage::journal::OrphanSink for OrphanQueueSink {
    fn enqueue_orphan(
        &self,
        instance_key: nanobpmn_engine_core::Key,
        kind: nanobpmn_engine_core::OrphanKind,
    ) -> bool {
        self.tx.send((instance_key, kind)).is_ok()
    }
}

/// Wall-clock milliseconds since the Unix epoch, for the leader's replicated
/// `now` stamp on a proposed quarantine command (#1447).
pub(super) fn orphan_now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Runs `f` on the engine actor under this member's lifecycle epoch (#1473):
/// `None` (and nothing runs) once the member is retired, so a delayed task of a
/// retired predecessor can never touch the successor's journal state.
///
/// The shared lifecycle guard is moved INTO the queued actor closure, not held
/// by this future (#1574 review): the orphan drainer/watcher run under a
/// shutdown `select!`, so this future can be CANCELLED after the callback was
/// queued — a future-held guard would drop with it, letting retirement's
/// exclusive lock advance the epoch while the queued update still runs. Owned
/// by the closure, the guard is released only when the job has finished (or
/// when the actor drains it on death), so the epoch cannot advance underneath
/// a pending update.
pub(super) async fn with_member_engine<R: Send + 'static>(
    engine: &DeepthiHandle,
    epoch: u64,
    f: impl FnOnce(&mut Journal) -> R + Send + 'static,
) -> Option<R> {
    let lifecycle = engine.lifecycle_enter(epoch).await?;
    Some(
        engine
            .with(move |journal| {
                let _lifecycle = lifecycle;
                f(journal)
            })
            .await,
    )
}

/// [`with_member_engine`] with a probe fired once the shared lifecycle guard
/// is held, before the actor callback is queued — so the cancellation test can
/// drop the calling future at the exact point the #1574-review race needs.
#[cfg(test)]
pub(super) async fn with_member_engine_observed<R: Send + 'static>(
    engine: &DeepthiHandle,
    epoch: u64,
    f: impl FnOnce(&mut Journal) -> R + Send + 'static,
    on_guard: impl FnOnce() + Send,
) -> Option<R> {
    let lifecycle = engine.lifecycle_enter(epoch).await?;
    on_guard();
    Some(
        engine
            .with(move |journal| {
                let _lifecycle = lifecycle;
                f(journal)
            })
            .await,
    )
}

/// Proposes one orphan report as a leader-STAMPED quarantine (#1447). The
/// report stays in the journal's backlog until the command applies: a stamp of
/// `None` (the leader already holds the incident, or the instance is terminal
/// here) settles it; a failed or rejected proposal returns it to the backlog
/// for the next drain. Returns `false` once the member is retired.
pub(super) async fn propose_orphan(
    batcher: &Batcher,
    engine: &DeepthiHandle,
    epoch: u64,
    key: nanobpmn_engine_core::Key,
    kind: nanobpmn_engine_core::OrphanKind,
) -> bool {
    let Some(pending) = with_member_engine(engine, epoch, move |journal| {
        journal.orphan_pending_stamp(key, kind)
    })
    .await
    else {
        return false;
    };
    // Stale queued item (#1574 review): the report was settled or discarded on
    // engine adoption (a healthy snapshot install) — never propose it.
    let Some(stamp) = pending else {
        return true;
    };
    let Some(stamp) = stamp else {
        return with_member_engine(engine, epoch, move |j| j.orphan_proposal_settled(key))
            .await
            .is_some();
    };
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(stamp),
    };
    // No caller operationReference for an internal quarantine proposal (#1556).
    let failure = match batcher
        .submit(command, orphan_now_millis(), None, None, None)
        .await
    {
        Ok(item) => item
            .error
            .map(|(status, message)| format!("{status}: {message}")),
        Err(err) => Some(err.to_string()),
    };
    if let Some(error) = failure {
        tracing::error!(
            target: super::LOG_TARGET,
            instance_key = key,
            %error,
            "orphan quarantine proposal failed (#1447); the report stays in the \
             backlog and is re-proposed by the next drain"
        );
        return with_member_engine(engine, epoch, move |j| j.orphan_proposal_failed(key))
            .await
            .is_some();
    }
    true
}

/// Stop handle for the orphan propose tasks of one partition member (#1574
/// review). The drainer task holds the engine handle and a [`Batcher`] (which
/// holds the Raft), while the channel's sender lives inside that same engine's
/// journal — an ownership cycle in which `rx.recv()` alone never returns
/// `None`. The tasks therefore also exit on an EXPLICIT stop: when this handle
/// is [stopped](Self::stop) or dropped (it is owned by [`RaftPartition`]), or
/// when the Raft core has shut down. Exiting drops their engine/Batcher/Raft
/// clones, breaking the cycle.
pub(super) struct OrphanProposeStop {
    tx: tokio::sync::watch::Sender<bool>,
}

impl OrphanProposeStop {
    pub(super) fn stop(&self) {
        self.tx.send_replace(true);
    }
}

impl Drop for OrphanProposeStop {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Resolves once the orphan propose tasks must exit (#1574 review): the stop
/// handle fired or was dropped, or the Raft core shut down (its metrics report
/// `Shutdown`, or the metrics channel closed with the core).
pub(super) async fn orphan_propose_stopped(
    mut stop: tokio::sync::watch::Receiver<bool>,
    mut metrics: openraft::type_config::alias::WatchReceiverOf<
        RaftConfig,
        openraft::RaftMetrics<RaftConfig>,
    >,
) {
    let stop_fired = async move {
        // `wait_for` errs when the sender is dropped — also a stop.
        let _ = stop.wait_for(|stopped| *stopped).await;
    };
    let raft_down = async move {
        while metrics.borrow_watched().state != openraft::ServerState::Shutdown {
            if metrics.changed().await.is_err() {
                break;
            }
        }
    };
    tokio::select! {
        () = stop_fired => {}
        () = raft_down => {}
    }
}

/// Wires the orphan propose channel for one partition member (#1447). Every
/// task is bound to the member's lifecycle `epoch` (#1473) and stops once it is
/// retired, so a rebuilt successor sharing the engine actor cannot have its
/// sink or leadership flag overwritten by a delayed predecessor. Both tasks
/// also exit when the returned [`OrphanProposeStop`] fires / drops or the Raft
/// core shuts down (#1574 review), so the drainer ⇄ journal ownership cycle
/// cannot keep them (and the Raft they hold) alive past shutdown:
///
/// 1. The journal gets an [`OrphanQueueSink`] plus the member's CURRENT
///    leadership (wiring drains anything parked before it).
/// 2. A drainer proposes each queued orphan through the partition's
///    [`Batcher`] as a leader-stamped quarantine ([`propose_orphan`]).
/// 3. A metrics watcher keeps the journal's leadership flag fresh, draining the
///    parked backlog on promotion.
pub(super) fn wire_orphan_propose(
    raft: &crate::oraft::Raft,
    batcher: &Batcher,
    engine: &DeepthiHandle,
    epoch: u64,
) -> (
    OrphanProposeStop,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
) {
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let sink: Arc<dyn nano_server_storage::journal::OrphanSink> = Arc::new(OrphanQueueSink { tx });
    let node_id = raft.metrics().borrow_watched().id;
    let mut metrics = raft.metrics();
    let engine_for_watch = engine.clone();
    let watch_stopped = orphan_propose_stopped(stop_rx.clone(), raft.metrics());
    // Seed the sink first, then keep the leadership flag fresh — one task, so
    // the seed is ordered before the first leadership publish.
    let watcher = tokio::spawn(async move {
        let work = async move {
            let seeded = with_member_engine(&engine_for_watch, epoch, move |journal| {
                journal.set_orphan_sink(sink);
            })
            .await;
            if seeded.is_none() {
                return; // retired before wiring
            }
            loop {
                let is_leader =
                    super::live_leader::named_leader(&metrics.borrow_watched()) == Some(node_id);
                let published = with_member_engine(&engine_for_watch, epoch, move |journal| {
                    journal.set_orphan_leadership(is_leader)
                })
                .await;
                if published.is_none() || metrics.changed().await.is_err() {
                    break; // retired, or Raft dropped
                }
            }
        };
        tokio::select! {
            () = work => {}
            () = watch_stopped => {}
        }
    });
    let batcher = batcher.clone();
    let engine = engine.clone();
    let drain_stopped = orphan_propose_stopped(stop_rx, raft.metrics());
    let drainer = tokio::spawn(async move {
        let work = async move {
            while let Some((key, kind)) = rx.recv().await {
                // #3772: a held member refuses every submission. Keep the
                // report queued until the release instead of failing it back
                // to the backlog, where nothing would re-drain it.
                batcher.released().await;
                if !propose_orphan(&batcher, &engine, epoch, key, kind).await {
                    break; // retired: the successor wires its own channel
                }
            }
        };
        tokio::select! {
            () = work => {}
            () = drain_stopped => {}
        }
    });
    (OrphanProposeStop { tx: stop_tx }, watcher, drainer)
}
