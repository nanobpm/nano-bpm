//! The starting-message exclusion as a pure kernel (#2198).
//!
//! A message that started a process instance through a message start event
//! must never correlate back into that same instance — neither when it is
//! published (the open-subscription match in `Engine` publish handling) nor
//! when a newly opened subscription drains the buffer
//! (`Engine::next_buffered_candidate`). Both engine paths gather the
//! instance's `start_message_key` and the candidate message key and call this
//! one kernel, so the rule has a single canonical implementation.
//!
//! Keep this module dependency-free and in the subset Aeneas extracts (see
//! AGENTS.md, "Write Provable Code").

/// `true` when `message_key` is the message that started the instance whose
/// starting-message key is `start_message_key`, so it must not correlate.
pub fn is_starting_message(start_message_key: Option<u64>, message_key: u64) -> bool {
    match start_message_key {
        Some(k) => k == message_key,
        None => false,
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
