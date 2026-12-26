//! The roll-forward-only enforcement-policy decision (#2827), as a pure,
//! dependency-free kernel so the Kani harness below can prove it in
//! isolation (`formal/kani/check.sh policy_transition_rolls_forward_only`).
//!
//! The collector (`validate.rs`, `IdentityCommand::SetEnforcementPolicy`)
//! unpacks the current and requested `AuthorizationPolicy` into plain flags.

/// The outcome of a requested enforcement-policy change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PolicyTransition {
    /// The requested policy is already in force.
    Unchanged,
    /// Every flag stays on or turns on, and at least one turns on.
    Forward,
    /// Some flag that is on would turn off: refused (roll forward only).
    Downgrade,
}

/// One policy as plain flags: `(authorizations, tenant checks)`.
pub(crate) type PolicyFlags = (bool, bool);

/// Total: no state, no allocation, no panic.
pub(crate) fn decide(current: PolicyFlags, requested: PolicyFlags) -> PolicyTransition {
    let off_authz = current.0 && !requested.0;
    let off_tenant = current.1 && !requested.1;
    if off_authz || off_tenant {
        PolicyTransition::Downgrade
    } else if current.0 == requested.0 && current.1 == requested.1 {
        PolicyTransition::Unchanged
    } else {
        PolicyTransition::Forward
    }
}

/// The lock-out guard (#4091): a guarded policy change that turns
/// authorization checks on is refused when no principal could administer
/// authorizations afterwards. Total: no state, no allocation, no panic.
pub(crate) fn guard_refuses(enables_authorizations: bool, has_administrator: bool) -> bool {
    enables_authorizations && !has_administrator
}

#[cfg(kani)]
mod kani_harness {
    use super::*;

    /// Over symbolic current/requested flags: a downgrade exactly when an
    /// enabled flag would turn off; otherwise unchanged exactly when equal,
    /// and forward exactly when some flag turns on.
    #[kani::proof]
    fn policy_transition_rolls_forward_only() {
        let current: PolicyFlags = (kani::any(), kani::any());
        let requested: PolicyFlags = (kani::any(), kani::any());
        let out = decide(current, requested);
        let disables = (current.0 && !requested.0) || (current.1 && !requested.1);
        let enables = (!current.0 && requested.0) || (!current.1 && requested.1);
        match out {
            PolicyTransition::Downgrade => assert!(disables),
            PolicyTransition::Unchanged => assert!(!disables && current == requested),
            PolicyTransition::Forward => assert!(!disables && enables),
        }
        kani::cover!(out == PolicyTransition::Downgrade);
        kani::cover!(out == PolicyTransition::Unchanged);
        kani::cover!(out == PolicyTransition::Forward);
    }

    /// #4091: the guard refuses exactly an enabling change with no
    /// administrator.
    #[kani::proof]
    fn policy_guard_refuses_only_lockout() {
        let enables: bool = kani::any();
        let has_admin: bool = kani::any();
        let refused = guard_refuses(enables, has_admin);
        assert!(refused == (enables && !has_admin));
        kani::cover!(refused);
        kani::cover!(!refused);
    }
}
