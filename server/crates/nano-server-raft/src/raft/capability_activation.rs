//! The generic one-way capability activation latch (#4237).
//!
//! A capability gate in the propose batcher asks, entry by entry, whether
//! every member supports a feature right now, and counts an unreachable or
//! unknown member as unsupported. In a fully upgraded cluster one member that
//! restarts or is down would switch the feature back to the previous
//! release's behaviour. For the gates listed in [`LATCHABLE_FEATURES`], the
//! leader instead activates the feature durably, once, through the log:
//!
//! 1. **Activation.** While every member advertises the feature AND
//!    [`FEATURE_CAPABILITY_ACTIVATION_LATCH`], the leader names it in an
//!    entry's `activate_capabilities` (stamped `CLUSTER_VERSION` 23). Every
//!    replica journals `CapabilitiesActivated` when it applies that entry.
//! 2. **After activation.** The batcher treats the gate as open because the
//!    partition's applied state says so, and every replica applies each
//!    entry with the feature on whatever the entry's own mark says. Neither
//!    reads peer state while applying.
//!
//! The feature names are the stable capability strings peers advertise. A
//! name this build does not know fails the decode closed.

pub use nano_falcon_protocol::cluster_join::FEATURE_CAPABILITY_ACTIVATION_LATCH;
use nano_falcon_protocol::cluster_join::{
    FEATURE_ADHOC_CANCELLED_END_LISTENERS, FEATURE_ADHOC_COMPLETION_WAIT,
    FEATURE_ADHOC_SCRIPT_TOOLS, FEATURE_ADHOC_TERMINATED_TOOL_RELEASE,
    FEATURE_ADHOC_TOOL_BOUNDARIES, FEATURE_CALLER_ATTRIBUTION, FEATURE_CANCEL_SUSPENDED_INSTANCE,
    FEATURE_CONFIG_DISTRIBUTION, FEATURE_DEPLOYMENT_REUSED_DEFINITION,
    FEATURE_ELEMENT_LIFECYCLE_INSTANTS, FEATURE_EVENT_SUBPROCESS_ENCLOSING_COMPENSATION,
    FEATURE_JOB_PRIORITY, FEATURE_LISTENER_JOB_ERROR_REJECTION,
    FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP, FEATURE_STORED_VALUE_BOUNDS,
    FEATURE_STORED_VALUE_BOUNDS_V2, FEATURE_TERMINAL_DEADLINES, FEATURE_USAGE_METRICS,
};

use super::batcher::SEQUENCE_FLOW_IDS_FEATURE;

/// The capabilities whose gate falls back to the previous release's
/// behaviour, with a user-visible effect, when one member of a fully
/// upgraded cluster is down (the 11 gates audited in
/// `docs/design/capability-gate-fallback-audit.md`), the ones added since, and
/// the latch-only capabilities that have no per-entry gate at all (#4055 stage
/// cleanup, #4779 ad-hoc completion wait, #4761 terminated ad-hoc tools, #4798
/// compensation around an event sub-process, #4839 listener job errors, #4853
/// `end` listeners of a cancelled ad-hoc container, #4906 element instants: the engine runs the previous
/// release's semantics until the partition activates it). Each is activated
/// through the generic latch. Order is the order the batcher proposes them in
/// and carries no meaning on the wire (an entry's list is sorted).
pub const LATCHABLE_FEATURES: [&str; 19] = [
    FEATURE_TERMINAL_DEADLINES,
    FEATURE_CANCEL_SUSPENDED_INSTANCE,
    FEATURE_STORED_VALUE_BOUNDS,
    FEATURE_STORED_VALUE_BOUNDS_V2,
    FEATURE_ADHOC_TOOL_BOUNDARIES,
    FEATURE_ADHOC_SCRIPT_TOOLS,
    FEATURE_DEPLOYMENT_REUSED_DEFINITION,
    FEATURE_CONFIG_DISTRIBUTION,
    FEATURE_USAGE_METRICS,
    FEATURE_CALLER_ATTRIBUTION,
    SEQUENCE_FLOW_IDS_FEATURE,
    FEATURE_JOB_PRIORITY,
    FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP,
    FEATURE_ADHOC_COMPLETION_WAIT,
    FEATURE_ADHOC_TERMINATED_TOOL_RELEASE,
    FEATURE_EVENT_SUBPROCESS_ENCLOSING_COMPENSATION,
    FEATURE_LISTENER_JOB_ERROR_REJECTION,
    FEATURE_ADHOC_CANCELLED_END_LISTENERS,
    FEATURE_ELEMENT_LIFECYCLE_INSTANTS,
];

/// Whether `name` is a capability this build can activate through the latch.
pub fn is_latchable(name: &str) -> bool {
    LATCHABLE_FEATURES.contains(&name)
}

/// The first name in `names` this build cannot activate, if any: the
/// fail-closed check for a decoded entry and for recovered state.
pub fn first_unknown<'a>(names: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    names.into_iter().find(|name| !is_latchable(name))
}

/// The pure activation decision (#4237): the indices into
/// [`LATCHABLE_FEATURES`] an entry must activate, given whether the generic
/// latch capability is cluster-wide (`latch_gate`), and for each feature
/// whether the partition already activated it (`latched`) and whether its
/// cluster-wide gate is open right now (`live`). Nothing is activated while
/// any member lacks the latch capability, so a mixed-version cluster keeps
/// the per-entry behaviour. Total: a short slice yields no index past it.
pub fn due_activations(latch_gate: bool, latched: &[bool], live: &[bool]) -> Vec<usize> {
    let mut due = Vec::new();
    if !latch_gate {
        return due;
    }
    let n = if latched.len() < live.len() {
        latched.len()
    } else {
        live.len()
    };
    let mut i = 0;
    while i < n {
        if live[i] && !latched[i] {
            due.push(i);
        }
        i += 1;
    }
    due
}

/// The applied-state barrier decision (#4237 review): whether this
/// replica may read its APPLIED latch state to gate a batch. A leader must
/// first apply an entry of its own term (its election blank entry), which
/// orders every entry committed by an earlier leader, including a
/// `CapabilitiesActivated` record, before the read. A non-leader's proposal
/// is refused by Raft anyway, so it never waits.
pub fn latch_state_current(
    is_leader: bool,
    current_term: u64,
    last_applied_term: Option<u64>,
) -> bool {
    !is_leader || last_applied_term == Some(current_term)
}

/// The gate-to-proposal term binding (#4237 review): a batch's latchable
/// gates were gathered for leadership term `gathered_term` (`None` when the
/// node was not leader, so the applied-state barrier was skipped). They may
/// gate a proposal only while the node is still leader of that same term: a
/// node promoted, or re-elected, after the gather may hold a stale latch view
/// that would strip data an intervening activation now requires. Total.
pub fn gates_bound_to_term(gathered_term: Option<u64>, is_leader: bool, current_term: u64) -> bool {
    is_leader && gathered_term == Some(current_term)
}

/// The capability dependency rule (#4237 review): a feature in
/// [`LATCHABLE_FEATURES`] may open (and so activate) only while every
/// feature it builds on is open in the same verdict. `requires[i]` is the
/// index `i` depends on, if any. Applied in index order so a chain resolves
/// when prerequisites precede dependents. Total: out-of-range indices are
/// treated as closed.
pub fn close_unmet_dependencies(open: &mut [bool], requires: &[Option<usize>]) {
    let mut i = 0;
    while i < open.len() && i < requires.len() {
        if let Some(dep) = requires[i] {
            let dep_open = dep < open.len() && dep != i && open[dep];
            if !dep_open {
                open[i] = false;
            }
        }
        i += 1;
    }
}

/// For each [`LATCHABLE_FEATURES`] entry, the index of the feature it
/// requires: `stored-value-bounds-v2` refines the v1 bounds and is applied
/// only on an entry that also carries v1, so it must never open alone.
pub fn latchable_requirements() -> [Option<usize>; LATCHABLE_FEATURES.len()] {
    let mut req = [None; LATCHABLE_FEATURES.len()];
    let v1 = LATCHABLE_FEATURES
        .iter()
        .position(|f| *f == FEATURE_STORED_VALUE_BOUNDS);
    let v2 = LATCHABLE_FEATURES
        .iter()
        .position(|f| *f == FEATURE_STORED_VALUE_BOUNDS_V2);
    if let (Some(v1), Some(v2)) = (v1, v2)
        && let Some(slot) = req.get_mut(v2)
    {
        *slot = Some(v1);
    }
    req
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A follower-started gather, or one from an earlier term, never gates
    /// a proposal of the node's current leadership.
    #[test]
    fn gates_are_bound_to_the_gathering_leader_term() {
        assert!(gates_bound_to_term(Some(5), true, 5));
        assert!(!gates_bound_to_term(None, true, 5), "promoted after gather");
        assert!(!gates_bound_to_term(Some(4), true, 5), "re-elected");
        assert!(!gates_bound_to_term(Some(5), false, 5), "lost leadership");
        assert!(!gates_bound_to_term(None, false, 5));
    }

    /// v1 down, v2 up (a member reconnected between the probes): v2 must
    /// not open, so it is never activated alone.
    #[test]
    fn stored_value_bounds_v2_never_opens_without_v1() {
        let req = latchable_requirements();
        let pos = |f: &str| LATCHABLE_FEATURES.iter().position(|x| *x == f).unwrap();
        let (v1, v2) = (
            pos(FEATURE_STORED_VALUE_BOUNDS),
            pos(FEATURE_STORED_VALUE_BOUNDS_V2),
        );
        for (o1, o2) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut open = [false; LATCHABLE_FEATURES.len()];
            open[v1] = o1;
            open[v2] = o2;
            close_unmet_dependencies(&mut open, &req);
            assert_eq!(open[v1], o1);
            assert_eq!(open[v2], o1 && o2);
        }
        let mut open = [true, true];
        close_unmet_dependencies(&mut open, &[None, Some(7)]);
        assert_eq!(open, [true, false], "out-of-range dependency is closed");
    }

    /// A leader whose log caught up but whose apply lags behind its own
    /// term (an earlier leader's activation committed, not yet applied)
    /// must not read the latch; once its term's entry applied, it may.
    #[test]
    fn a_leader_reads_the_latch_only_after_applying_its_own_term() {
        assert!(!latch_state_current(true, 5, None));
        assert!(!latch_state_current(true, 5, Some(4)));
        assert!(latch_state_current(true, 5, Some(5)));
        assert!(latch_state_current(false, 5, Some(4)));
        assert!(latch_state_current(false, 5, None));
    }

    #[test]
    fn every_latchable_feature_is_advertised_by_this_build() {
        let local = nano_falcon_protocol::cluster_join::LOCAL_CLUSTER_FEATURES;
        for feature in LATCHABLE_FEATURES {
            assert!(local.contains(&feature), "{feature}");
        }
        assert!(local.contains(&FEATURE_CAPABILITY_ACTIVATION_LATCH));
        let mut sorted = LATCHABLE_FEATURES.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), LATCHABLE_FEATURES.len(), "no duplicates");
    }

    #[test]
    fn an_unknown_name_is_reported() {
        assert_eq!(first_unknown(["terminal-deadlines-v1"]), None);
        assert_eq!(
            first_unknown(["terminal-deadlines-v1", "made-up-v9"]),
            Some("made-up-v9")
        );
        assert!(!is_latchable(FEATURE_CAPABILITY_ACTIVATION_LATCH));
    }

    /// Exhaustive over 3 features: activation needs the latch gate, and
    /// names exactly the live features not yet latched.
    #[test]
    fn due_activations_is_the_live_unlatched_set_behind_the_latch_gate() {
        for gate in [false, true] {
            for mask in 0u8..64 {
                let latched: Vec<bool> = (0..3).map(|i| mask & (1 << i) != 0).collect();
                let live: Vec<bool> = (0..3).map(|i| mask & (8 << i) != 0).collect();
                let expected: Vec<usize> =
                    (0..3).filter(|&i| gate && live[i] && !latched[i]).collect();
                assert_eq!(due_activations(gate, &latched, &live), expected);
            }
        }
        assert!(due_activations(true, &[false], &[true, true]) == vec![0]);
    }
}
