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

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
