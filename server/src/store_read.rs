//! Read-store lookups from async code (#4791).
//!
//! A store read is synchronous: it may wait for a connection or for the
//! projection that holds the store. Since #4988 such a wait on a Tokio worker
//! stops no *other* task (`read-model/src/hold.rs`), so a short keyed read may
//! run in the async code that needs it. What the wait still stops is the task
//! itself, and with it every deadline that task polls: the deadline cannot fire
//! just when it matters.
//!
//! So the rule is about deadlines:
//!
//! * a deadline is set with [`within`] or [`within_at`], never with
//!   `tokio::time::timeout`;
//! * a store read under one goes through [`read`], which runs it on a blocking
//!   worker. So does a read that may walk a table, wherever it is
//!   ([`read_blocking`](crate::search::read_blocking));
//! * the worker keeps its permit until the read ends, also when the caller gave
//!   up, so abandoned reads cannot use up the blocking pool.
//!
//! Two guards hold it: the store panics in debug builds when it is read under a
//! deadline ([`hold::enter_deadline`]), and the tests below refuse a raw timeout
//! in production code.

use std::{
    future::{Future, IntoFuture},
    time::Duration,
};

use nanobpmn_read_model::hold;
use tokio::{
    sync::Semaphore,
    time::{Instant, Timeout},
};

/// Blocking workers that reads under a deadline may occupy at once. Far fewer
/// than the blocking pool has, so reads stuck behind a stalled store leave room
/// for other blocking work; more than a store has connections, so the permits
/// never limit a healthy one.
const READ_PERMITS: usize = 32;

static PERMITS: Semaphore = Semaphore::const_new(READ_PERMITS);

/// `fut`, given up after `bound`. A store read inside it must use [`read`].
pub(crate) fn within<F: IntoFuture>(
    bound: Duration,
    fut: F,
) -> Timeout<impl Future<Output = F::Output>> {
    tokio::time::timeout(bound, marked(fut))
}

/// [`within`] for a deadline shared by several steps.
pub(crate) fn within_at<F: IntoFuture>(
    deadline: Instant,
    fut: F,
) -> Timeout<impl Future<Output = F::Output>> {
    tokio::time::timeout_at(deadline, marked(fut))
}

/// Polls `fut` with the thread marked as under a deadline. The task may move
/// between threads, so each poll is marked.
fn marked<F: IntoFuture>(fut: F) -> impl Future<Output = F::Output> {
    let mut fut = Box::pin(fut.into_future());
    std::future::poll_fn(move |cx| {
        let _under = hold::enter_deadline();
        fut.as_mut().poll(cx)
    })
}

/// Runs the keyed store read `f` on a blocking worker, so the caller's deadline
/// can fire meanwhile. `Err` when the read panicked or the runtime stops.
pub(crate) async fn read<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ()> {
    crate::search::admitted_blocking(&PERMITS, "a read permit", f).await
}

#[cfg(test)]
#[path = "store_read_tests.rs"]
pub(crate) mod tests;
