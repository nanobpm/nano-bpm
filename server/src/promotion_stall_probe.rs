//! Test-only stalls of a promoted member's Raft core (#5061), kept out of
//! `main.rs`: they hold a core until the wait under test has fixed its deadline,
//! and record how long that wait took. Tests arm them through
//! [`crate::RebuildDepthProbe`].

use std::sync::Arc;

use crate::ServerImpl;

/// A partition and the sender that releases whatever its Raft core waits on.
pub(crate) type PartitionSignal = Arc<std::sync::Mutex<Option<(u64, std::sync::mpsc::Sender<()>)>>>;

/// How long a test may hold a Raft core before the hold gives up (#5061).
const CORE_HOLD_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Queues a stall of `part`'s Raft core: it holds the core until the returned
/// sender is used, and then for `stall`. The hold is bounded, and dropping the
/// sender ends it. A stall that is never started is skipped, which a test sees
/// as a short wait (#5061).
async fn queue_core_stall(
    part: &crate::raft::RaftPartition,
    stall: std::time::Duration,
) -> std::sync::mpsc::Sender<()> {
    let (start, until_started) = std::sync::mpsc::channel::<()>();
    part.raft
        .external_request(move |_| {
            tokio::task::block_in_place(|| {
                if until_started.recv_timeout(CORE_HOLD_LIMIT).is_ok() {
                    std::thread::sleep(stall);
                }
            });
        })
        .await
        .expect("a running core");
    start
}

/// Awaits `waiting` and returns how long it took. Starts the stall behind
/// `start` once `waiting` has been polled and so has fixed its deadline: no
/// scheduling of this task can shorten what the wait has to outlast (#5061).
async fn start_stall_once_waiting<T>(
    start: std::sync::mpsc::Sender<()>,
    waiting: impl std::future::Future<Output = T>,
) -> (T, std::time::Duration) {
    let started = std::time::Instant::now();
    // `join!` first polls in order: the wait before the start of the stall.
    let (output, ()) = tokio::join!(waiting, async {
        start.send(()).ok();
    });
    (output, started.elapsed())
}

impl ServerImpl {
    /// Initializes `part`, stalling its core before it counts its own vote when
    /// a test armed `stall_election` for `p` (#5061). The core handles queued
    /// requests before votes, so a stall queued right behind the initialization
    /// delays the election. The core is held
    /// until both are queued, and the stall lasts its duration from the start of
    /// the leadership wait ([`Self::start_election_stall_once_waiting`]), so no
    /// scheduling of this task can shorten what that wait has to outlast.
    pub(crate) async fn initialize_with_stalled_election(
        &self,
        p: u64,
        part: &crate::raft::RaftPartition,
        members: std::collections::BTreeMap<u64, openraft::BasicNode>,
    ) -> anyhow::Result<()> {
        let armed = self
            .rebuild_depth_probe
            .stall_election
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take_if(|(at, _)| *at == p);
        let Some((_, stall)) = armed else {
            return part.initialize(members).await;
        };
        let (queued, until_queued) = std::sync::mpsc::channel::<()>();
        part.raft
            .external_request(move |_| {
                tokio::task::block_in_place(|| until_queued.recv_timeout(CORE_HOLD_LIMIT).ok());
            })
            .await
            .expect("a running core");
        // Since openraft 0.10 an initialization answers only once its entry is
        // flushed, which the stalled core cannot see: it is left to finish on its
        // own, and one that fails shows as a member that never leads.
        let raft = part.raft.clone();
        let mut initializing = Box::pin(async move { raft.initialize(members).await });
        let stall_queued = async {
            let start = queue_core_stall(part, stall).await;
            *self
                .rebuild_depth_probe
                .election_stall_start
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some((p, start));
            queued.send(()).ok();
        };
        // Polled in order: the initialization is queued before the stall.
        tokio::select! {
            biased;
            initialized = &mut initializing => return Ok(initialized?),
            () = stall_queued => {}
        }
        tokio::spawn(initializing);
        Ok(())
    }

    /// Awaits `leading`, the leadership wait of `p`. When its election is
    /// stalled, the stall's duration starts once the wait has been polled and so
    /// has fixed its deadline, and the wait's length is recorded (#5061).
    pub(crate) async fn start_election_stall_once_waiting<T>(
        &self,
        p: u64,
        leading: impl std::future::Future<Output = T>,
    ) -> T {
        let stalled = self
            .rebuild_depth_probe
            .election_stall_start
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take_if(|(at, _)| *at == p);
        let Some((_, start)) = stalled else {
            return leading.await;
        };
        let (led, waited) = start_stall_once_waiting(start, leading).await;
        *self
            .rebuild_depth_probe
            .stalled_election_wait
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((p, waited));
        led
    }

    /// Awaits `compacting`, the seed-snapshot wait of `p`. When a test armed
    /// `stall_seed_snapshot` for `p`, the core of `part` is held before the wait
    /// starts, the stall's duration starts once the wait has fixed its deadline,
    /// and the wait's length is recorded (#5061).
    pub(crate) async fn stall_seed_snapshot_once_waiting<T>(
        &self,
        part: &crate::raft::RaftPartition,
        p: u64,
        compacting: impl std::future::Future<Output = T>,
    ) -> T {
        let armed = self
            .rebuild_depth_probe
            .stall_seed_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take_if(|(at, _)| *at == p);
        let Some((_, stall)) = armed else {
            return compacting.await;
        };
        let start = queue_core_stall(part, stall).await;
        let (compacted, waited) = start_stall_once_waiting(start, compacting).await;
        *self
            .rebuild_depth_probe
            .stalled_seed_snapshot_wait
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((p, waited));
        compacted
    }
}
