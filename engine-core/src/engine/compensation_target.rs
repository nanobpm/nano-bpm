//! The compensation-target decision as a pure kernel (#2709): which of the
//! subscriptions recorded directly in a compensation throw's scope the throw
//! triggers.
//!
//! This module is the *decision* half; the *gathering* half (indexing the
//! instance's `compensable` subscriptions by scope, matching element ids
//! against the throw's `activityRef`, resolving handlers and boundaries) stays
//! in `Engine::plan_compensation_fanout`. Keep it dependency-free and in the
//! subset Aeneas extracts (AGENTS.md, "Write Provable Code").
//!
//! Zeebe reference: `BpmnCompensationSubscriptionBehaviour.triggerCompensation`
//! — a throw without `activityRef` triggers every subscription of its scope; a
//! throw with `activityRef` triggers only the subscriptions of the referenced
//! activity, i.e. every completed instance of it (a multi-instance activity
//! records one subscription per completed inner instance).

/// What the throw does with one subscription recorded directly in its scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Selection {
    /// Not triggered: a targeted throw referencing another activity.
    Skip,
    /// Triggered as-is (its handler runs, or — for a scope subscription — the
    /// trigger fans out into the subscriptions nested inside it).
    Trigger,
    /// Triggered through its completed inner instances instead of itself: a
    /// referenced multi-instance activity whose body recorded an explicit
    /// handler subscription over per-instance subscriptions of the same
    /// activity. Every completed instance (possibly none, for an empty input
    /// collection) is compensated, and the body's own subscription is consumed
    /// without running its handler.
    ExpandInstances,
}

/// Decides, per direct subscription `i` of the throw's scope:
///
/// * `targeted` — the throw carries an `activityRef`;
/// * `matches[i]` — subscription `i` belongs to the referenced activity;
/// * `has_instances[i]` — subscription `i` is the explicit (non-scope)
///   subscription of a multi-instance BODY; its completed inner instances (zero
///   or more) are triggered in its place.
///
/// A whole-scope throw triggers everything. Total: a missing flag reads as
/// `false`, and the result always has `matches.len()` entries.
pub fn select_targets(targeted: bool, matches: &[bool], has_instances: &[bool]) -> Vec<Selection> {
    let n = matches.len();
    let mut out: Vec<Selection> = Vec::with_capacity(n);
    let mut i: usize = 0;
    while i < n {
        let matched = match matches.get(i) {
            Some(flag) => *flag,
            None => false,
        };
        let selection = if !targeted {
            Selection::Trigger
        } else if !matched {
            Selection::Skip
        } else {
            let expand = match has_instances.get(i) {
                Some(flag) => *flag,
                None => false,
            };
            if expand {
                Selection::ExpandInstances
            } else {
                Selection::Trigger
            }
        };
        out.push(selection);
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
