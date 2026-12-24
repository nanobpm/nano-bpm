//! The caller-attribution strip decision (#2700, #3519 review).
//!
//! A leader strips the caller from an entry while some member of the group
//! is not known to journal `CallerAttributed` records (a rolling upgrade, or
//! a voter this leader has not linked to yet). Once the replicated
//! enforcement policy is in force on the partition, a stripped caller would
//! make `Engine::authorize_command` skip the check, while the gateway leaves
//! engine-checked commands to the engine (#3519): neither layer would check
//! it. So under an in-force policy the caller is never stripped, and when the
//! leader cannot establish the policy state the command is refused
//! (retryable) instead of stripped.
//!
//! Keeping the caller is safe: the policy is only admitted once every peer
//! supports it, and an attributed entry is never shipped to a peer without
//! the capability.

/// What the batcher does with the callers of one entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CallerDecision {
    /// Replicate the callers unchanged.
    Keep,
    /// Strip them (policy off, some member predates caller attribution).
    Strip,
    /// Refuse the attributed commands with a retryable error: the policy
    /// state is unknown, so stripping could leave them unchecked.
    Refuse,
}

/// The pure kernel. `policy_in_force` is the partition's enforcement policy
/// read after this leader applied everything committed (`None`: it could not
/// be established, e.g. leadership or quorum lost).
pub(crate) fn caller_decision(
    any_caller: bool,
    all_members_support: bool,
    policy_in_force: Option<bool>,
) -> CallerDecision {
    if !any_caller || all_members_support {
        return CallerDecision::Keep;
    }
    match policy_in_force {
        Some(false) => CallerDecision::Strip,
        Some(true) => CallerDecision::Keep,
        None => CallerDecision::Refuse,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhaustive() {
        for any in [false, true] {
            for all in [false, true] {
                for p in [None, Some(false), Some(true)] {
                    let d = caller_decision(any, all, p);
                    let want = if !any || all {
                        CallerDecision::Keep
                    } else {
                        match p {
                            Some(false) => CallerDecision::Strip,
                            Some(true) => CallerDecision::Keep,
                            None => CallerDecision::Refuse,
                        }
                    };
                    assert_eq!(d, want, "{any} {all} {p:?}");
                    // Never strips under an in-force or unknown policy.
                    if p != Some(false) {
                        assert_ne!(d, CallerDecision::Strip);
                    }
                }
            }
        }
    }
}
