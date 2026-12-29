//! What resolving an unhandled-error incident retries, as a pure kernel.
//!
//! A listener job cannot throw a BPMN error (#4839), but a previous release
//! accepted one and left an incident behind. This module is the *decision*
//! half; the *gathering* half is `Engine::unhandled_error_retry_step`. Keep it
//! dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code").

/// The work an unhandled-error incident retries once it is resolved.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum UnhandledErrorRetry {
    /// Create the job of the listener that threw again.
    ListenerJob,
    /// Repeat the throw of an error end event.
    ErrorEndThrow,
    /// Create the element's own job again.
    ElementJob,
}

/// `active`: the partition runs the listener rules of #4839; before that the
/// previous release's retry is kept. `listener_threw`: the job that threw
/// belongs to a listener. `error_end_event`: the element throws by itself.
pub(crate) fn unhandled_error_retry(
    active: bool,
    listener_threw: bool,
    error_end_event: bool,
) -> UnhandledErrorRetry {
    if active && listener_threw {
        UnhandledErrorRetry::ListenerJob
    } else if error_end_event {
        UnhandledErrorRetry::ErrorEndThrow
    } else {
        UnhandledErrorRetry::ElementJob
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without the listener rules, or for an error no listener threw, the
    /// decision is the inline rule it replaced.
    #[test]
    fn only_a_listener_error_changes_the_replaced_rule() {
        for bits in 0..8u8 {
            let (active, listener, end) = (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0);
            let replaced = if end {
                UnhandledErrorRetry::ErrorEndThrow
            } else {
                UnhandledErrorRetry::ElementJob
            };
            let expected = if active && listener {
                UnhandledErrorRetry::ListenerJob
            } else {
                replaced
            };
            assert_eq!(unhandled_error_retry(active, listener, end), expected);
        }
    }
}

#[cfg(kani)]
mod kani_proofs;
