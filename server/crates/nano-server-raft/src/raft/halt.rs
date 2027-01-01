//! The halt seam a member's state machine shares with its
//! [`RaftPartition`](super::RaftPartition) (#4497).
//!
//! `Raft::shutdown()` joins the openraft core and ticker, but not the
//! state-machine worker's in-flight `install_snapshot` (the worker task is
//! detached). An install parked before publication would otherwise hold the
//! engine lifecycle lock shared, so a crash could neither join it nor stop it
//! publishing into a durable directory a recovered member has reopened.
//!
//! [`SmHalt`] is the cancellation half of the joined shutdown
//! ([`RaftPartition::crash`](super::RaftPartition::crash)): once halted, an
//! install that has not published yet refuses to publish, and an install
//! parked on the test-only install barrier is released into that refusal.
//!
//! [`SnapshotGate`] covers the other work outside the lifecycle lock: the
//! snapshot files openraft reads and writes from tasks it never joins.

use std::fs::File;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// Owns every snapshot file a member hands to openraft (#4497, #4828).
///
/// openraft writes a received snapshot from the RPC's task and keeps a partial
/// one for as long as the `Raft` handle lives, and it sends a snapshot from a
/// detached task. Closing the gate drains the file operations already started,
/// closes the files and refuses every later operation, so the directory can be
/// moved (NTFS refuses that while a file in it is open).
#[derive(Default)]
pub(crate) struct SnapshotGate {
    state: Mutex<GateState>,
}

#[derive(Default)]
struct GateState {
    closed: bool,
    handles: Vec<Weak<GatedHandle>>,
}

/// One file of a [`SnapshotGate`]; `None` once closed or taken.
pub(crate) struct GatedHandle {
    file: Mutex<Option<File>>,
}

impl GatedHandle {
    /// Runs one file operation, or refuses it once the file is closed.
    pub(crate) fn with<T>(
        &self,
        op: impl FnOnce(&File) -> std::io::Result<T>,
    ) -> std::io::Result<T> {
        // Held across the operation, so `SnapshotGate::close` waits for it.
        let file = self.file.lock().unwrap_or_else(|e| e.into_inner());
        op(file.as_ref().ok_or_else(retired)?)
    }

    /// Takes the file out of the gate. The caller must hold the member's
    /// lifecycle lock for as long as it keeps the file open.
    pub(crate) fn take(&self) -> std::io::Result<File> {
        let mut file = self.file.lock().unwrap_or_else(|e| e.into_inner());
        file.take().ok_or_else(retired)
    }
}

fn retired() -> std::io::Error {
    std::io::Error::other("refusing to use a snapshot file: the raft member is retired")
}

impl SnapshotGate {
    /// Puts `file` under the gate. A closed gate closes it at once.
    pub(crate) fn adopt(&self, file: File) -> Arc<GatedHandle> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let handle = Arc::new(GatedHandle {
            file: Mutex::new((!state.closed).then_some(file)),
        });
        state.handles.retain(|h| h.strong_count() > 0);
        state.handles.push(Arc::downgrade(&handle));
        handle
    }

    /// Closes the gate and its files, waiting for an operation already under
    /// way. Idempotent: a repeated call waits for the same operations. Blocks:
    /// call it from a blocking task.
    pub(crate) fn close(&self) {
        let handles = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            state.handles.clone()
        };
        for handle in handles.iter().filter_map(Weak::upgrade) {
            *handle.file.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }
}

/// Cancellation shared by a member's state machine and its partition handle.
#[derive(Default)]
pub(crate) struct SmHalt {
    halted: AtomicBool,
    notify: tokio::sync::Notify,
    snapshot_gate: Arc<SnapshotGate>,
    /// The test-only install barrier armed on this member, if any.
    #[cfg(any(test, feature = "test-hooks"))]
    install_barrier: Mutex<Option<InstallBarrier>>,
    /// The test-only barrier the next snapshot build takes, if any.
    #[cfg(test)]
    build_publish_barrier: Mutex<Option<BuildPublishBarrier>>,
}

/// Test-only `(reached, release)` pair that parks a snapshot build once it is
/// published, before openraft hears that it finished.
#[cfg(test)]
pub(super) type BuildPublishBarrier = (Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>);

impl SmHalt {
    /// Halts the member: every not-yet-published install refuses to publish.
    pub(crate) fn halt(&self) {
        self.halted.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// The gate that owns this member's open snapshot files.
    pub(crate) fn snapshot_gate(&self) -> Arc<SnapshotGate> {
        Arc::clone(&self.snapshot_gate)
    }

    /// Whether [`halt`](Self::halt) ran.
    pub(crate) fn is_halted(&self) -> bool {
        self.halted.load(Ordering::SeqCst)
    }

    /// Resolves once the member is halted.
    pub(crate) async fn halted(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register before the check, so a halt between the check and the
            // await still wakes this waiter.
            notified.as_mut().enable();
            if self.is_halted() {
                return;
            }
            notified.await;
        }
    }

    /// Arms the test-only install barrier.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn arm_install_barrier(&self, barrier: InstallBarrier) {
        *self
            .install_barrier
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(barrier);
    }

    /// Arms the test-only publish barrier of the next snapshot build.
    #[cfg(test)]
    pub(super) fn arm_build_publish_barrier(&self, barrier: BuildPublishBarrier) {
        *self
            .build_publish_barrier
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(barrier);
    }

    /// Takes the armed publish barrier, so that only one build parks on it.
    #[cfg(test)]
    pub(super) fn take_build_publish_barrier(&self) -> Option<BuildPublishBarrier> {
        self.build_publish_barrier
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    /// The install-side half of the barrier: called after the received body is
    /// deserialized and before anything is published. Signals that the install
    /// reached the barrier, then parks until the test releases it or the member
    /// is halted. The barrier is one-shot.
    pub(crate) async fn install_checkpoint(&self) {
        // #4539: an operator/harness hook a real binary honours, so a process
        // can be SIGKILLed while an install is provably in flight.
        if take_debug_install_park(
            std::env::var(DEBUG_PARK_INSTALL_ENV).ok().as_deref(),
            &DEBUG_INSTALL_PARKED,
        ) {
            tracing::warn!(
                "{DEBUG_INSTALL_PARKED_LINE}: the received snapshot is deserialized and \
                 unpublished ({DEBUG_PARK_INSTALL_ENV} is set); parked until the member is halted"
            );
            self.halted().await;
        } else {
            self.await_install_barrier().await;
        }
    }

    /// Parks on the test-only install barrier, if one is armed. A no-op in
    /// builds without the hook. Kept apart from
    /// [`install_checkpoint`](Self::install_checkpoint) so that no statement
    /// there is last only in some feature configurations (#4807).
    async fn await_install_barrier(&self) {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let armed = self
                .install_barrier
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(barrier) = armed {
                barrier.reached.notify_one();
                tokio::select! {
                    () = barrier.release.notified() => {}
                    () = self.halted() => {}
                }
            }
        }
    }
}

/// Debug hook (#4539): when set to `1`/`true`, the FIRST snapshot install this
/// process receives parks after deserializing the body and before publishing
/// it, logging [`DEBUG_INSTALL_PARKED_LINE`], until the member is halted. The
/// upgrade harness kills the process there, so the kill reliably lands
/// mid-install. Off (unset) by default; never set it in production.
pub const DEBUG_PARK_INSTALL_ENV: &str = "NANOBPMN_DEBUG_PARK_SNAPSHOT_INSTALL";

/// The log line a parked install writes; the harness waits on it.
pub const DEBUG_INSTALL_PARKED_LINE: &str = "debug: snapshot install parked before publication";

static DEBUG_INSTALL_PARKED: AtomicBool = AtomicBool::new(false);

/// Whether this install parks: the hook is enabled by `value` and no install
/// of this process has parked yet (one-shot, claimed through `parked`).
fn take_debug_install_park(value: Option<&str>, parked: &AtomicBool) -> bool {
    matches!(value.map(str::trim), Some("1") | Some("true")) && !parked.swap(true, Ordering::SeqCst)
}

/// A test-only barrier a receiving member's `install_snapshot` reaches after
/// deserializing the body and before publishing it (#4497).
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Clone, Default)]
pub struct InstallBarrier {
    reached: std::sync::Arc<tokio::sync::Notify>,
    release: std::sync::Arc<tokio::sync::Notify>,
}

#[cfg(any(test, feature = "test-hooks"))]
impl InstallBarrier {
    /// A fresh, unreached barrier.
    pub fn new() -> Self {
        Self::default()
    }

    /// Resolves once an install has reached the barrier.
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    /// Lets a parked install continue to publication.
    pub fn release(&self) {
        self.release.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #4539: the debug park is opt-in and parks one install per process.
    #[test]
    fn the_debug_install_park_is_opt_in_and_one_shot() {
        let parked = AtomicBool::new(false);
        for off in [None, Some(""), Some("0"), Some("yes")] {
            assert!(!take_debug_install_park(off, &parked), "{off:?} parks");
        }
        assert!(take_debug_install_park(Some(" 1 "), &parked));
        assert!(!take_debug_install_park(Some("1"), &parked), "parks twice");
        assert!(take_debug_install_park(
            Some("true"),
            &AtomicBool::new(false)
        ));
    }

    #[tokio::test]
    async fn a_halt_releases_a_parked_install_and_latches() {
        let halt = Arc::new(SmHalt::default());
        let barrier = InstallBarrier::new();
        halt.arm_install_barrier(barrier.clone());
        let parked = tokio::spawn({
            let halt = Arc::clone(&halt);
            async move { halt.install_checkpoint().await }
        });
        barrier.reached().await;
        assert!(!parked.is_finished(), "the install parks at the barrier");
        halt.halt();
        parked.await.expect("the halt releases the parked install");
        assert!(halt.is_halted());
        // Already halted: waiting resolves at once.
        halt.halted().await;
    }

    #[tokio::test]
    async fn a_release_lets_the_install_continue_and_the_barrier_is_one_shot() {
        let halt = Arc::new(SmHalt::default());
        let barrier = InstallBarrier::new();
        halt.arm_install_barrier(barrier.clone());
        let parked = tokio::spawn({
            let halt = Arc::clone(&halt);
            async move { halt.install_checkpoint().await }
        });
        barrier.reached().await;
        barrier.release();
        parked.await.expect("released");
        assert!(!halt.is_halted());
        // Disarmed: a second install passes straight through.
        halt.install_checkpoint().await;
    }
}
