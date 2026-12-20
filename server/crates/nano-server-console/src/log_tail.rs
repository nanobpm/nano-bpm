//! Bounds on long-lived log-tail SSE streams (#3822).
//!
//! `GET /console/api/workers/{name}/logs` and `GET /console/api/projects/{name}/logs`
//! hold a broadcast subscription and a connection open for as long as the
//! client listens. Unbounded, a leaked tab or a misbehaving client keeps them
//! open forever and an unbounded number of them can pile up. Every log tail is
//! therefore admitted through [`admit`]: at most [`MAX_CONCURRENT`] tails are
//! open at once (the rest get `503` with `Retry-After`), and each ends after
//! [`MAX_LIFETIME`] (an `EventSource` client reconnects on its own and
//! receives the history replay again).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};

/// Most log-tail streams open at once on this node.
pub const MAX_CONCURRENT: usize = 64;
/// Longest a single log-tail stream stays open.
pub const MAX_LIFETIME: Duration = Duration::from_secs(30 * 60);

static OPEN: AtomicUsize = AtomicUsize::new(0);

/// A held log-tail slot; released on drop (when the stream ends or the
/// client disconnects).
#[derive(Debug)]
pub struct Permit(&'static AtomicUsize);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn try_acquire(counter: &'static AtomicUsize, max: usize) -> Option<Permit> {
    counter
        .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
            (n < max).then_some(n + 1)
        })
        .ok()
        .map(|_| Permit(counter))
}

/// Admits one log tail, or the `503` a caller over the cap gets.
pub fn admit() -> Result<Permit, TooManyLogTails> {
    try_acquire(&OPEN, MAX_CONCURRENT).ok_or(TooManyLogTails)
}

/// The over-cap rejection: `503` with `Retry-After`.
#[derive(Debug)]
pub struct TooManyLogTails;

impl IntoResponse for TooManyLogTails {
    fn into_response(self) -> Response {
        rejected()
    }
}

fn rejected() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "5")],
        "too many open log streams; retry later",
    )
        .into_response()
}

/// Ends `s` after `lifetime` and holds `permit` until the stream is dropped.
pub fn bound<S: Stream>(s: S, permit: Permit, lifetime: Duration) -> impl Stream<Item = S::Item> {
    s.take_until(Box::pin(tokio::time::sleep(lifetime)))
        .map(move |item| {
            let _held = &permit;
            item
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_is_capped_and_released_on_drop() {
        static C: AtomicUsize = AtomicUsize::new(0);
        let a = try_acquire(&C, 2).unwrap();
        let b = try_acquire(&C, 2).unwrap();
        assert!(try_acquire(&C, 2).is_none(), "third tail over a cap of 2");
        drop(a);
        let c = try_acquire(&C, 2).expect("slot freed by drop");
        drop((b, c));
        assert_eq!(C.load(Ordering::Acquire), 0);
    }

    #[test]
    fn rejection_is_503_with_retry_after() {
        let r = rejected();
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r.headers().contains_key(header::RETRY_AFTER));
    }

    #[tokio::test]
    async fn stream_ends_at_lifetime_and_releases_its_permit() {
        static C: AtomicUsize = AtomicUsize::new(0);
        let permit = try_acquire(&C, 1).unwrap();
        // A never-ending tail.
        let s = bound(
            futures_util::stream::pending::<u8>(),
            permit,
            Duration::from_millis(20),
        );
        let mut s = Box::pin(s);
        assert_eq!(s.next().await, None, "ended by the lifetime bound");
        assert_eq!(C.load(Ordering::Acquire), 1, "held until dropped");
        drop(s);
        assert_eq!(C.load(Ordering::Acquire), 0);
    }
}
