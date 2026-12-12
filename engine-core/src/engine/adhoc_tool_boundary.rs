//! The interrupting ad-hoc tool-boundary decisions as pure kernels (#632):
//! which container member an interrupting boundary took over, and when that
//! dead member is released from the container's active set.
//!
//! This module is the *decision* half; the *gathering* half (reading the
//! container's active set, the instance's live element instances, and the
//! events/steps the boundary's own completion produced) stays in
//! `Engine::complete_adhoc_tool_boundary`. Keep it dependency-free and in the
//! subset Aeneas extracts (see AGENTS.md, "Write Provable Code"): borrowed
//! slices, explicit indexed loops, no panics, no allocation.

/// The newest dead (no longer live) container member minted before the
/// boundary's inner instance `inner_key`: the tool that inner instance wraps.
///
/// `members[i]` is a member key of the container's active set and `live[i]`
/// whether it is still a live element instance. Returns the index into
/// `members` of the chosen member, or `None` when no member qualifies (or the
/// slices disagree in length beyond the shorter one, which is ignored).
pub fn interrupted_tool(members: &[u64], live: &[bool], inner_key: u64) -> Option<usize> {
    let n = if members.len() < live.len() {
        members.len()
    } else {
        live.len()
    };
    let mut best: Option<usize> = None;
    let mut i = 0;
    while i < n {
        let k = members[i];
        if k < inner_key && !live[i] {
            best = match best {
                Some(b) if members[b] >= k => Some(b),
                _ => Some(i),
            };
        }
        i += 1;
    }
    best
}

/// When the dead tool an interrupting boundary took over leaves the
/// container's active set.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeadToolRelease {
    /// Keep it: an incident defers the boundary's own completion, whose
    /// resolution re-drives this decision; or a sibling boundary parked in the
    /// same `#innerInstance` still needs the path (its completion releases it).
    Retain,
    /// Release it after the replacement tools' queued activations, so a
    /// sibling boundary in the same command never sees a drained container.
    AfterReplacements,
    /// Release it now, ahead of the completion's events (a leaf path).
    Now,
}

/// The release decision. `blocking_incident`: the boundary's completion
/// raised an incident other than a container-level agent-job incident (whose
/// resolution only re-mints the agent job, so it must not retain the tool).
/// `path_pending`: another element instance (a parked non-interrupting
/// boundary) is still pending in the tool's `#innerInstance`, so the path
/// stays outstanding until it drains. `continues`: the completion queued
/// replacement tool activations.
pub fn dead_tool_release(
    blocking_incident: bool,
    path_pending: bool,
    continues: bool,
) -> DeadToolRelease {
    if blocking_incident || path_pending {
        DeadToolRelease::Retain
    } else if continues {
        DeadToolRelease::AfterReplacements
    } else {
        DeadToolRelease::Now
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
