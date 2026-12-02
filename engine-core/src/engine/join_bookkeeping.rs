//! Join bookkeeping as pure kernels (#2048, part of #1983): the decisions
//! [`Engine::take_flow`](super::Engine) and the collector half of the
//! inclusive join's active-path search ([`Engine::has_active_path_to`],
//! `JoinGraph::collect`) used to make inline over `Engine` / `State`.
//!
//! - [`join_kind_of`]: which join an element is (`Engine::join_kind`), and so
//!   whether taking a flow into it counts an arrival
//!   ([`take_flow_counts_arrival`], the `ParallelJoinTokenArrived` decision of
//!   `take_flow`).
//! - [`source_is_live`]: whether an active element instance or a queued step is
//!   a live source of the active-path search.
//! - [`flow_tokens`]: the token count `taken[f]` a flow carries in the dense
//!   graph view (saturated into `u32`).
//! - [`live_indices`]: the dense live-source list from the resolved sources.
//!
//! The collectors read the engine, resolve ids and classify elements/steps
//! into the fieldless enums below; the kernels only decide. Dependency-free
//! and in the subset Aeneas extracts (AGENTS.md, "Write Provable Code").

use super::join_guard::JoinKind;

/// The element classes the join decision distinguishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GatewayClass {
    Parallel,
    Inclusive,
    /// Any other element kind.
    Other,
}

/// `Engine::join_kind`: a parallel or inclusive gateway with more than one
/// incoming flow is a join; anything else is not.
pub(crate) fn join_kind_of(class: GatewayClass, incoming: usize) -> Option<JoinKind> {
    if incoming <= 1 {
        return None;
    }
    match class {
        GatewayClass::Parallel => Some(JoinKind::Parallel),
        GatewayClass::Inclusive => Some(JoinKind::Inclusive),
        GatewayClass::Other => None,
    }
}

/// `Engine::take_flow`: a flow taken into a join counts an arrival on it
/// (`ParallelJoinTokenArrived`, Zeebe's `ProcessInstanceSequenceFlowTakenApplier`).
pub(crate) fn take_flow_counts_arrival(class: GatewayClass, incoming: usize) -> bool {
    join_kind_of(class, incoming).is_some()
}

/// What a candidate source of the active-path search is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SourceClass {
    /// An active element instance of the instance (`same_instance` is implied).
    ActiveElement,
    /// A queued `Step::Activate` that came over a flow (`via: Some(_)`).
    FlowActivation,
    /// A queued `Step::ActivateTriggeredCatch` (#2004). Any other queued step
    /// is never a source; the collector does not classify it.
    TriggeredCatch,
}

/// Whether a candidate is a live source for the join's guard: in the join's
/// instance and flow scope, not the join itself, and an active element or a
/// flow activation / triggered catch in transit. Every class obeys the same
/// rule today; the class is kept so a future divergence is one arm here.
pub(crate) fn source_is_live(
    class: SourceClass,
    same_instance: bool,
    same_scope: bool,
    is_join: bool,
) -> bool {
    match class {
        SourceClass::ActiveElement | SourceClass::FlowActivation | SourceClass::TriggeredCatch => {
            same_instance && same_scope && !is_join
        }
    }
}

/// The tokens a flow carries in the dense view: its arrivals when it is a flow
/// into the join, else `0`; saturated into `u32`.
pub(crate) fn flow_tokens(into_join: bool, arrivals: usize) -> u32 {
    if !into_join {
        return 0;
    }
    u32::try_from(arrivals).unwrap_or(u32::MAX)
}

/// The dense live-source list: every source that resolved to a graph node, in
/// order (an unresolved source is dropped).
pub(crate) fn live_indices(resolved: &[Option<usize>]) -> Vec<usize> {
    let mut live = Vec::with_capacity(resolved.len());
    let mut i = 0;
    while i < resolved.len() {
        if let Some(Some(node)) = resolved.get(i) {
            live.push(*node);
        }
        i += 1;
    }
    live
}

#[cfg(kani)]
mod kani_proofs;
#[cfg(test)]
mod tests;
