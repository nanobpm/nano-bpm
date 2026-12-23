//! The opt-in engine authorization enforcement setting (#4083):
//! `[security.engine-enforcement] enabled` or
//! `NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT`, reconciled by the partition 0
//! writer into the replicated enforcement policy (#2827) at start-up.
//!
//! The policy only rolls forward, so this never switches it off, and never
//! switches it on unless asked to: with the setting unset nothing happens.

use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;

/// The environment variable that overrides the config key.
pub const ENV: &str = "NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT";

/// The effective setting: the environment variable when set (non-empty),
/// otherwise the config key. `None` leaves the policy alone.
pub fn resolve(file: Option<bool>, env: Option<&str>) -> Result<Option<bool>, String> {
    match env.map(str::trim) {
        None | Some("") => Ok(file),
        Some(v) => match v.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Ok(Some(true)),
            "false" | "0" | "no" | "off" => Ok(Some(false)),
            _ => Err(format!(
                "{ENV}={v:?} is not a boolean (use `true` or `false`)"
            )),
        },
    }
}

/// What partition 0's state seen by the reconciler holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observed {
    /// The replicated policy in force.
    pub current: AuthorizationPolicy,
    /// Whether some principal can administer authorizations
    /// ([`nanobpmn_engine_core::identity::admin_access::has_administrator`]).
    pub has_administrator: bool,
}

/// One reconcile decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// The policy already matches the setting: done.
    Satisfied,
    /// Submit this policy (authorizations on, other flags kept).
    Enable(AuthorizationPolicy),
    /// Asked to enable, but nobody could administer authorizations after:
    /// refuse (and keep re-checking, so granting an administrator later
    /// completes it).
    NoAdministrator,
    /// Asked for off, but the cluster already enforces: the policy cannot be
    /// switched off. Report it; nothing to submit.
    CannotDisable,
}

/// The pure decision for a resolved setting `desired`.
pub fn decide(desired: bool, observed: Observed) -> Step {
    let on = observed.current.authorizations_enabled;
    match (desired, on) {
        (true, true) | (false, false) => Step::Satisfied,
        (false, true) => Step::CannotDisable,
        (true, false) if !observed.has_administrator => Step::NoAdministrator,
        (true, false) => Step::Enable(AuthorizationPolicy {
            authorizations_enabled: true,
            ..observed.current
        }),
    }
}

/// Classifies a failed enabling submission (#4091). `status` is the HTTP
/// status of the refusal; `no_administrator` is, for a guard refusal (409),
/// whether a follow-up read saw no administrator and enforcement still off
/// (`None` when that read failed or was not taken). `Ok` is the step to
/// report; `Err(retryable)` is a failure. A 409 guard refusal is
/// state-dependent, so it is always retryable: the administrator may be
/// restored before the follow-up read, or that read may fail transiently.
pub fn classify_enable_failure(status: u16, no_administrator: Option<bool>) -> Result<Step, bool> {
    if status == 409 {
        return match no_administrator {
            Some(true) => Ok(Step::NoAdministrator),
            _ => Err(true),
        };
    }
    Err(crate::identity_init::bootstrap_retryable(status))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OFF: AuthorizationPolicy = AuthorizationPolicy {
        authorizations_enabled: false,
        multi_tenancy_checks_enabled: false,
    };
    const ON: AuthorizationPolicy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: false,
    };

    fn obs(current: AuthorizationPolicy, has_administrator: bool) -> Observed {
        Observed {
            current,
            has_administrator,
        }
    }

    #[test]
    fn env_overrides_file_and_unset_leaves_policy_alone() {
        assert_eq!(resolve(None, None), Ok(None));
        assert_eq!(resolve(Some(true), None), Ok(Some(true)));
        assert_eq!(resolve(Some(true), Some("")), Ok(Some(true)));
        assert_eq!(resolve(Some(true), Some("false")), Ok(Some(false)));
        assert_eq!(resolve(None, Some(" TRUE ")), Ok(Some(true)));
        assert_eq!(resolve(None, Some("1")), Ok(Some(true)));
        assert_eq!(resolve(None, Some("off")), Ok(Some(false)));
        assert!(resolve(None, Some("maybe")).is_err());
    }

    #[test]
    fn decisions() {
        assert_eq!(decide(true, obs(OFF, true)), Step::Enable(ON));
        assert_eq!(decide(true, obs(OFF, false)), Step::NoAdministrator);
        assert_eq!(decide(true, obs(ON, false)), Step::Satisfied);
        assert_eq!(decide(false, obs(OFF, true)), Step::Satisfied);
        assert_eq!(decide(false, obs(ON, true)), Step::CannotDisable);
        // Other flags already on are kept, never turned off.
        let tenants = AuthorizationPolicy {
            authorizations_enabled: false,
            multi_tenancy_checks_enabled: true,
        };
        assert_eq!(
            decide(true, obs(tenants, true)),
            Step::Enable(AuthorizationPolicy {
                authorizations_enabled: true,
                multi_tenancy_checks_enabled: true,
            })
        );
    }

    #[test]
    fn a_guard_refusal_is_always_retryable() {
        assert_eq!(
            classify_enable_failure(409, Some(true)),
            Ok(Step::NoAdministrator)
        );
        // Administrator restored before the follow-up read.
        assert_eq!(classify_enable_failure(409, Some(false)), Err(true));
        // Follow-up read failed transiently.
        assert_eq!(classify_enable_failure(409, None), Err(true));
        assert_eq!(classify_enable_failure(503, None), Err(true));
        assert_eq!(classify_enable_failure(400, None), Err(false));
    }
}
