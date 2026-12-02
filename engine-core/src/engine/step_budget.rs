//! The per-command engine step budget as a pure kernel (#2301).
//!
//! The engine drains a command to quiescence in one run-to-completion loop
//! (`Engine::run_with_inner`). A wait-free cycle (gateways or pass-through
//! tasks routed back on themselves with no wait state) never quiesces, so
//! without a bound one command would stall its partition forever. Zeebe has
//! no such stall: it writes each follow-up as a separate command and
//! interleaves other work, so the same model loops forever until an operator
//! cancels it. Nano bounds the drain instead: each process instance may run at
//! most [`MAX_ACTIVATIONS_PER_COMMAND`] element activations per command. The
//! activation that would exceed it is parked in `ACTIVATING` under a
//! `STEP_BUDGET_EXCEEDED` incident; resolving the incident re-runs that
//! activation with a fresh budget, so the instance keeps making progress one
//! command (one budget) at a time and every other instance is unaffected.
//!
//! A join's firing is charged as well (`Engine::activate_join`), since a
//! cycle made only of joins never reaches an activation body; a refused join
//! keeps its arrival on the parked join under the same incident, and
//! resolution re-evaluates the join without adding a token.
//!
//! This module is the *decision* half; `Engine::charge_activation` is the
//! collector that keeps the per-instance counts (reset by every drain). Keep it dependency-free and in the subset
//! Aeneas extracts (see AGENTS.md, "Write Provable Code").

/// Element activations one process instance may run in a single command.
/// Large enough that any terminating model of bounded size (a multi-instance
/// fan-out at the cardinality cap, a deep sub-process tree) runs to completion
/// in one command; small enough that a wait-free cycle is cut off in well
/// under a second of engine time.
pub const MAX_ACTIVATIONS_PER_COMMAND: u32 = 1_000_000;

/// What to do with the next activation of an instance.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Admission {
    /// Run the activation, charging one unit.
    Run,
    /// The instance's budget is spent: park the activation under an incident.
    Park,
}

/// Decides the next activation of an instance that has already run `used`
/// activations in this command, under a budget of `max`. Returns the decision
/// and the instance's new count (charged only when the activation runs, so it
/// never exceeds `max`). Total: no overflow, no panic.
pub fn admit(used: u32, max: u32) -> (Admission, u32) {
    if used >= max {
        (Admission::Park, used)
    } else {
        (Admission::Run, used.saturating_add(1))
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
