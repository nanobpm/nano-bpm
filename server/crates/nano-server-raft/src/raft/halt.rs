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

#[cfg(any(test, feature = "test-hooks"))]
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

/// Cancellation shared by a member's state machine and its partition handle.
#[derive(Default)]
pub(crate) struct SmHalt {
    halted: AtomicBool,
    notify: tokio::sync::Notify,
    /// The test-only install barrier armed on this member, if any.
    #[cfg(any(test, feature = "test-hooks"))]
    install_barrier: Mutex<Option<InstallBarrier>>,
}

impl SmHalt {
    /// Halts the member: every not-yet-published install refuses to publish.
    pub(crate) fn halt(&self) {
        self.halted.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Whether [`halt`](Self::halt) ran.
    pub(crate) fn is_halted(&self) -> bool {
        self.halted.load(Ordering::SeqCst)
    }

    /// Resolves once the member is halted.
    #[cfg(any(test, feature = "test-hooks"))]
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

    /// The install-side half of the barrier: called after the received body is
    /// deserialized and before anything is published. Signals that the install
    /// reached the barrier, then parks until the test releases it or the member
    /// is halted. The barrier is one-shot.
    pub(crate) async fn install_checkpoint(&self) {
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
    use std::sync::Arc;

    use super::*;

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
