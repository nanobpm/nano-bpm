//! Process-definition suspension as a pure kernel (#2177, Camunda 8.11
//! `POST /process-definitions/suspension` / `resumption`).
//!
//! This module is the *decision* half; the *gathering* half (resolving the
//! definition key and reading whether it is currently suspended) stays in the
//! engine's `SetProcessDefinitionSuspension` / `CreateInstance` handlers. Keep
//! it dependency-free and in the subset Aeneas extracts (see AGENTS.md,
//! "Write Provable Code"): plain `bool` inputs, no panics, no allocation.

/// What a suspend/resume request does to one definition version.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SuspensionStep {
    /// The version changes state: emit `ProcessDefinitionSuspensionChanged`.
    /// The REST outcome is `SUSPENDED` / `RESUMED`.
    Change,
    /// The version is already in the requested state: emit nothing. The REST
    /// outcome is `ALREADY_SUSPENDED` / `ALREADY_RESUMED`.
    Unchanged,
}

/// The single canonical derivation of a suspend/resume step: a change exactly
/// when the requested state differs from the current one.
pub fn suspension_step(currently_suspended: bool, suspend: bool) -> SuspensionStep {
    if currently_suspended == suspend {
        SuspensionStep::Unchanged
    } else {
        SuspensionStep::Change
    }
}

/// Whether a new instance may be created from a definition version: exactly
/// when it is not suspended.
pub fn creation_allowed(definition_suspended: bool) -> bool {
    !definition_suspended
}

/// The revision a new suspend/resume transition carries: one past the
/// version's current revision (saturating, so the kernel is total). Revisions
/// are per definition version and strictly increase with every transition
/// the owner emits, so every replica orders transitions identically no matter
/// the order in which they are delivered or re-seeded.
pub fn next_revision(current: u64) -> u64 {
    current.saturating_add(1)
}

/// Whether a `ProcessDefinitionSuspensionChanged` carrying `incoming` applies
/// over the `stored` revision: only a strictly newer revision does, so a
/// reordered, duplicated or re-seeded older transition can never undo a newer
/// one. Revision `0` is the single upgrade boundary: records journaled before
/// revisions existed decode as `0` and keep their original (journal-order)
/// semantics only while no revisioned transition has been applied.
pub fn revision_applies(stored: u64, incoming: u64) -> bool {
    incoming > stored || (incoming == 0 && stored == 0)
}

/// Whether the deployment seed carries a version's suspension state (#2186):
/// exactly when the version ever transitioned (`transitioned`: a revision is
/// recorded, including the legacy revision `0`) or is currently suspended.
/// A never-transitioned, active version is skipped: the receiver's default
/// already matches, and omitting it keeps a never-suspended seed decodable by
/// old-binary peers. A legacy (revision-0) suspension or resumption is
/// carried, so a seeded replica can never lose or keep a stale suspension.
pub fn seed_carries_suspension(transitioned: bool, suspended: bool) -> bool {
    transitioned || suspended
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
