//! The dedicated terminal-capture worker (#4495): one thread per shard that
//! copies queued terminal instances into the terminal archive, so whoever
//! projects (the exporter, a standby) never runs a capture hold itself.
//!
//! It wakes at startup (a crash or restart may have left captures queued) and
//! whenever a capture may have been queued: after each projected batch, and on
//! any other write that queues captures or makes finished ones stale, which
//! SQLite's update hook on the shared connection reports. Between holds
//! it re-reads what the projection does and lets callers already waiting for
//! the store's locks go first
//! ([`HeldMutex::lock_yielding`](crate::hold::HeldMutex::lock_yielding)), so a
//! batch waits for at most the hold in progress.
//!
//! A hold costs an archive fsync, so the worker paces itself (#4534): see
//! [`ReadStore::pace_terminal_captures`]. Once no batch arrived for
//! [`CAPTURE_IDLE`] it drains the whole queue, however small or large.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::thread::ThreadId;
use std::time::Duration;

use rusqlite::hooks::Action;

use super::{ReadStore, lock_for_capture, table_exists, terminal_captures_pending};
use crate::hold::Timer;

/// How long no batch may have been projected before the worker captures
/// whatever is queued (#4534). Long enough that a steady stream of small
/// batches does not pay for an archive commit after each one.
pub const CAPTURE_IDLE: Duration = Duration::from_millis(250);

/// The first and the longest wait before a failed capture is retried.
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(60);

/// Told how long each step of the worker took that ran a capture hold.
pub type CaptureObserver = Box<dyn Fn(Duration) + Send>;

#[derive(Default)]
struct State {
    /// A worker owns the captures.
    running: bool,
    stop: bool,
    /// More batches wait to be projected.
    behind: bool,
    /// Batches projected so far.
    batches: u64,
    /// Captures may be queued. Cleared only when a step starts, so a capture
    /// queued during the step is not missed.
    pending: bool,
    /// The worker's thread while it runs a step: its own progress updates to
    /// the queue are not new work.
    stepping: Option<ThreadId>,
    /// Steps finished so far that ran a hold. Outlives the worker.
    finished: u64,
}

/// What the projection tells the capture worker.
#[derive(Default)]
pub(super) struct CaptureSignal {
    state: Mutex<State>,
    wake: Condvar,
}

impl CaptureSignal {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether a worker runs the captures, so that no one else has to.
    pub(super) fn is_running(&self) -> bool {
        self.state().running
    }

    /// A batch was projected (and committed).
    pub(super) fn projected(&self) {
        let mut state = self.state();
        state.batches = state.batches.wrapping_add(1);
        state.pending = true;
        drop(state);
        self.wake.notify_all();
    }

    /// The queue was written, or finished captures may be stale. Called for
    /// every row, so it wakes the worker only when it believes there is no work.
    fn queued(&self) {
        let mut state = self.state();
        if state.pending || state.stepping == Some(std::thread::current().id()) {
            return;
        }
        state.pending = true;
        drop(state);
        self.wake.notify_all();
    }

    fn set_behind(&self, behind: bool) {
        let mut state = self.state();
        if state.behind != behind {
            state.behind = behind;
            drop(state);
            self.wake.notify_all();
        }
    }

    /// Whether the worker still has captures to run or runs one now.
    fn is_pending(&self) -> bool {
        let state = self.state();
        state.running && (state.pending || state.stepping.is_some())
    }

    /// Waits for `timeout`, or less if the worker is told to stop. Returns
    /// whether it was.
    fn stopped_within(&self, timeout: Duration) -> bool {
        let (state, _) = self
            .wake
            .wait_timeout_while(self.state(), timeout, |s| !s.stop)
            .unwrap_or_else(|e| e.into_inner());
        state.stop
    }
}

/// A running capture worker. Dropping it stops the worker and waits for the
/// hold in progress: afterwards nothing of it touches the store's files.
#[must_use = "dropping it stops the worker"]
pub struct CaptureWorker {
    signal: Arc<CaptureSignal>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for CaptureWorker {
    fn drop(&mut self) {
        self.signal.state().stop = true;
        self.signal.wake.notify_all();
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            tracing::error!("the terminal-capture worker panicked");
        }
        // Captures are the projecting caller's again.
        let mut state = self.signal.state();
        *state = State {
            finished: state.finished,
            ..State::default()
        };
    }
}

/// One step of the worker.
#[derive(Clone, Copy)]
enum Step {
    /// A batch was projected: run a hold if enough waits to be worth it.
    Pace { behind: bool },
    /// The projection is quiet: run a hold for whatever is queued.
    Drain,
}

impl ReadStore {
    /// Starts this store's capture worker (#4495). While it runs, exports and
    /// retention sweeps leave the captures to it. `None` when there is nothing
    /// to do for it: the store has no terminal archive, or a worker runs
    /// already. `observe` is told how long each hold took.
    pub fn start_capture_worker(
        self: &Arc<Self>,
        observe: CaptureObserver,
    ) -> std::io::Result<Option<CaptureWorker>> {
        if self.archive_path.is_none() {
            return Ok(None);
        }
        {
            let mut state = self.capture_signal.state();
            if state.running {
                return Ok(None);
            }
            *state = State {
                running: true,
                // Whatever an earlier process left queued.
                pending: true,
                behind: state.behind,
                finished: state.finished,
                ..State::default()
            };
        }
        let signal = Arc::clone(&self.capture_signal);
        let mut worker = CaptureWorker {
            signal: Arc::clone(&signal),
            thread: None,
        };
        // Every write on the shared connection that can queue a capture wakes
        // the worker, whichever statement or trigger makes it. The writer holds
        // the write lock until it committed and a hold takes that lock first,
        // so the hold sees the change that woke it.
        let hooked = Arc::clone(&signal);
        self.conn
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .update_hook(Some(move |action, _: &str, table: &str, _| {
                let deleted = action == Action::SQLITE_DELETE;
                // Deleting the capture epoch from `meta` makes every finished
                // capture stale without writing the queue
                // (`invalidate_terminal_captures`). The hook does not see which
                // `meta` row went, so any of these rare deletes wakes the
                // worker, which then finds out with an index probe.
                if (table == "terminal_capture" && !deleted) || (table == "meta" && deleted) {
                    hooked.queued();
                }
            }))
            .map_err(std::io::Error::other)?;
        let store = Arc::downgrade(self);
        worker.thread = Some(
            std::thread::Builder::new()
                .name("nanobpmn-capture".into())
                .spawn(move || run(&store, &signal, &observe))?,
        );
        Ok(Some(worker))
    }

    /// Tells the capture worker whether more batches wait to be projected
    /// (#4534): while they do, captures stay queued up to a limit.
    pub fn set_projection_behind(&self, behind: bool) {
        self.capture_signal.set_behind(behind);
    }

    /// Tells the capture worker that a connection other than the shared one,
    /// which its hook does not see, may have queued captures or made finished
    /// ones stale.
    pub(super) fn captures_queued_elsewhere(&self) {
        self.capture_signal.queued();
    }

    /// Runs one capture hold if anything is queued. Returns `None` if nothing
    /// is, else whether the hold left work.
    fn drain_queued_captures(&self) -> rusqlite::Result<Option<bool>> {
        let queued = {
            let conn = lock_for_capture(&self.conn);
            table_exists(&conn, "terminal_capture")? && terminal_captures_pending(&conn)?
        };
        if !queued {
            return Ok(None);
        }
        self.drain_terminal_captures(1).map(Some)
    }

    /// Whether a running capture worker still has captures to finish.
    pub fn captures_pending(&self) -> bool {
        self.capture_signal.is_pending()
    }

    /// How many steps of the capture worker that ran a hold have finished.
    /// Unchanged since an earlier look, and nothing [pending](Self::captures_pending)
    /// before this one, means that nothing was archived in between: unlike
    /// looking at what is pending, this cannot miss captures that were queued
    /// and finished between two looks.
    pub fn captures_finished(&self) -> u64 {
        self.capture_signal.state().finished
    }
}

fn run(store: &Weak<ReadStore>, signal: &CaptureSignal, observe: &CaptureObserver) {
    let mut seen = 0;
    let mut quiet_since = Timer::start();
    // A batch was projected (or a hold left a full one) since the last look
    // at how much is queued.
    let mut look = false;
    let mut retry = RETRY_FIRST;
    loop {
        let mut state = signal.state();
        let step = loop {
            if state.stop {
                return;
            }
            if state.batches != seen {
                seen = state.batches;
                quiet_since = Timer::start();
                look = true;
            }
            if !state.pending {
                state = signal.wake.wait(state).unwrap_or_else(|e| e.into_inner());
                // The batch that queued it may not be committed yet.
                quiet_since = Timer::start();
                continue;
            }
            if std::mem::take(&mut look) {
                break Step::Pace {
                    behind: state.behind,
                };
            }
            if state.behind {
                state = signal.wake.wait(state).unwrap_or_else(|e| e.into_inner());
                continue;
            }
            let left = CAPTURE_IDLE.saturating_sub(quiet_since.elapsed());
            if left.is_zero() {
                break Step::Drain;
            }
            state = signal
                .wake
                .wait_timeout(state, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        };
        state.pending = false;
        state.stepping = Some(std::thread::current().id());
        drop(state);

        let started = Timer::start();
        let stepped = match store.upgrade() {
            Some(store) => match step {
                Step::Pace { behind } => store.pace_terminal_captures(behind),
                Step::Drain => store.drain_queued_captures(),
            },
            None => return,
        };
        // Before the worker may count as done: whoever waits for
        // `captures_pending` has then seen every hold reported.
        let held = matches!(stepped, Ok(Some(_)));
        if held {
            observe(started.elapsed());
        }
        let mut state = signal.state();
        state.stepping = None;
        // Together with `stepping`: no one sees a finished step uncounted.
        state.finished = state.finished.wrapping_add(u64::from(held));
        // A paced step says nothing about a small rest: the drain finds out.
        state.pending |= !matches!((step, &stepped), (Step::Drain, Ok(None | Some(false))));
        drop(state);
        match stepped {
            Ok(None) => {}
            Ok(Some(left)) => {
                retry = RETRY_FIRST;
                // While batches wait, one hold per batch.
                look = left && matches!(step, Step::Pace { behind: false });
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    retry_in = ?retry,
                    "failed to write terminal instances to the durable audit archive \
                     (issue #831); the capture stays queued and the read model holds \
                     them until captured"
                );
                if signal.stopped_within(retry) {
                    return;
                }
                retry = retry.saturating_mul(2).min(RETRY_MAX);
            }
        }
    }
}
