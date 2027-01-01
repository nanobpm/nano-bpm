//! What this member has for the copies of a grow, measured at most now and then.
//!
//! The measurement looks at every file of the data directories. So it runs on a
//! thread where it blocks no other async task, one at a time, and its result is
//! used again for [`REUSE`].

use std::panic::AssertUnwindSafe;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::{AskResources, Resources};

/// How long one measurement is used, from its end.
pub(super) const REUSE: Duration = Duration::from_secs(30);

/// How long a caller waits for a measurement that runs. The member that asked for
/// it waits [`HELLO_TIMEOUT`](super::HELLO_TIMEOUT), and asks again.
const WAIT: Duration = Duration::from_millis(500);

type Measured = (Instant, Result<Resources, String>);

/// The newest measurement. It is `None` in the channel while it runs.
#[derive(Default)]
pub(super) struct Measurement(Mutex<Option<watch::Receiver<Option<Measured>>>>);

impl Measurement {
    /// The result of a measurement that is not too old, or why there is none.
    pub(super) async fn get(&self, ask: &AskResources) -> Result<Resources, String> {
        let mut measured = self.newest(ask);
        let done = measured.wait_for(Option::is_some);
        match tokio::time::timeout(WAIT, done).await {
            Err(_) => Err("the measurement has not finished yet".into()),
            Ok(Err(_)) => Err("the measurement was stopped".into()),
            Ok(Ok(done)) => match &*done {
                Some((_, result)) => result.clone(),
                None => Err("the measurement has not finished yet".into()),
            },
        }
    }

    /// The measurement that runs or can be used again, else a new one.
    fn newest(&self, ask: &AskResources) -> watch::Receiver<Option<Measured>> {
        let mut newest = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let usable = |m: &watch::Receiver<Option<Measured>>| {
            let done = m.borrow();
            done.as_ref().is_none_or(|(at, _)| at.elapsed() < REUSE)
        };
        if let Some(measured) = newest.as_ref().filter(|m| usable(m)) {
            return measured.clone();
        }
        let (done, measured) = watch::channel(None);
        let ask = ask.clone();
        tokio::task::spawn_blocking(move || {
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| ask()))
                .unwrap_or_else(|_| Err("the measurement panicked".into()));
            if let Err(e) = &result {
                tracing::warn!("cannot measure the data of this member for a grow: {e}");
            }
            done.send_replace(Some((Instant::now(), result)));
        });
        *newest = Some(measured.clone());
        measured
    }

    /// Makes the next [`get`](Self::get) measure again.
    #[cfg(test)]
    pub(super) fn forget(&self) {
        *self.0.lock().unwrap() = None;
    }
}
