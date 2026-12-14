//! The equal-write capture rule as a pure kernel (#1711, #2906): whether a
//! scope consumes a propagated variable write, and where an inline ad-hoc
//! script tool's result goes.
//!
//! This is the single source of truth for Zeebe `VariableBehavior.mergeDocument`'s
//! per-scope decision: a scope holding the name with a DIFFERENT value captures
//! the write; one holding it with an EQUAL value does not (the name keeps
//! propagating), unless equal-write suppression is off for the instance
//! (#1640), in which case an equal value captures too. The gathering half (the
//! scope walk, pending-batch values, the suppression flag) stays in
//! `Engine::propagate_variables` and `Engine::activate_adhoc_tool`. Keep this
//! module dependency-free and in the subset Aeneas extracts (see AGENTS.md,
//! "Write Provable Code").

/// Whether a scope captures (consumes) a propagated write of one name.
///
/// `holds`: the scope defines the name; `equal`: it holds an equal value;
/// `suppress`: equal-write suppression is on for the instance.
pub fn scope_captures(holds: bool, equal: bool, suppress: bool) -> bool {
    holds && !(suppress && equal)
}

/// Where an inline ad-hoc script tool's result is written.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ScriptResultRoute {
    /// Not captured by the tool scope: propagate from the container upward.
    Propagate,
    /// Captured and changed: write it to the tool's own scope.
    WriteLocal,
    /// Captured, but the tool scope already holds an equal value (a path
    /// seed or a task-local input mapping) and equal writes are suppressed:
    /// no record (#1537, #2906 review).
    Drop,
}

/// The script result's route. `has_outputs`: the tool's output mappings own
/// the projection, so the tool scope always captures; `declared` / `equal`:
/// the tool scope's PATH seed declares the name / the tool scope (path seed
/// or task-local input mapping) already holds an equal value — so `equal`
/// may hold without `declared`; `suppress` as in [`scope_captures`].
pub fn script_result_route(
    has_outputs: bool,
    declared: bool,
    equal: bool,
    suppress: bool,
) -> ScriptResultRoute {
    if !(has_outputs || scope_captures(declared, equal, suppress)) {
        ScriptResultRoute::Propagate
    } else if equal && suppress {
        ScriptResultRoute::Drop
    } else {
        ScriptResultRoute::WriteLocal
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
