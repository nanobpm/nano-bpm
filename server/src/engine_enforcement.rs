//! The opt-in engine authorization enforcement setting (#4083):
//! `[security.engine-enforcement] enabled` or
//! `NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT`, reconciled by the partition 0
//! writer into the replicated enforcement policy (#2827) at start-up.
//!
//! The policy only rolls forward, so this never switches it off, and never
//! switches it on unless asked to: with the setting unset nothing happens.
//!
//! Until the policy commits and reaches a partition, that partition does not
//! check commands (#4092). [`Status`] makes that window visible (requested
//! against effective, on `/metrics`), and the optional strict mode refuses
//! ordinary client writes until it closes ([`admits`]).

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use nano_server_net::security::authz::{Action, ResourceType};
use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;

/// The environment variable that overrides the config key.
pub const ENV: &str = "NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT";

/// The environment variable that overrides `strict` (#4092).
pub const STRICT_ENV: &str = "NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT_STRICT";

/// The `503` detail of a write strict mode refuses (#4092).
pub const STRICT_REFUSAL: &str = "Engine authorization enforcement is enabled in strict mode but \
     is not in force on this node yet (no administrator, or a peer still being upgraded); \
     client writes are refused until it is. Retry later.";

/// The resolved setting: the requested policy and whether strict mode is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Setting {
    /// `None` leaves the policy alone.
    pub desired: Option<bool>,
    pub strict: bool,
}

/// The effective setting: the environment variable when set (non-empty),
/// otherwise the config key. `None` leaves the policy alone.
pub fn resolve(file: Option<bool>, env: Option<&str>) -> Result<Option<bool>, String> {
    resolve_bool(ENV, file, env)
}

fn resolve_bool(name: &str, file: Option<bool>, env: Option<&str>) -> Result<Option<bool>, String> {
    match env.map(str::trim) {
        None | Some("") => Ok(file),
        Some(v) => match v.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Ok(Some(true)),
            "false" | "0" | "no" | "off" => Ok(Some(false)),
            _ => Err(format!(
                "{name}={v:?} is not a boolean (use `true` or `false`)"
            )),
        },
    }
}

/// [`resolve`] for both keys. Strict mode without `enabled = true` is
/// refused: it would hold writes for a policy nobody asked for.
pub fn resolve_setting(
    file_enabled: Option<bool>,
    env_enabled: Option<&str>,
    file_strict: Option<bool>,
    env_strict: Option<&str>,
) -> Result<Setting, String> {
    let desired = resolve(file_enabled, env_enabled)?;
    let strict = resolve_bool(STRICT_ENV, file_strict, env_strict)?.unwrap_or(false);
    if strict && desired != Some(true) {
        return Err(format!(
            "`[security.engine-enforcement] strict = true` ({STRICT_ENV}) needs \
             `enabled = true` ({ENV})"
        ));
    }
    Ok(Setting { desired, strict })
}

/// Whether a client request classified as `(action, resource)` is an
/// ordinary client write strict mode holds back (#4092). Reads, intra-cluster
/// traffic, operator actions on the node and identity set-up (tenants, users
/// and authentication, groups, roles and mapping rules, authorizations) are
/// not: without identity set-up no administrator could ever be created, and
/// enforcement could never switch on.
pub fn is_ordinary_client_write(action: Action, resource: ResourceType) -> bool {
    use ResourceType as R;
    let passes_action = matches!(action, Action::Read | Action::ClusterPeer | Action::Admin);
    let passes_resource = matches!(
        resource,
        R::Tenant | R::User | R::Group | R::Role | R::Authorization | R::System | R::Console
    );
    !(passes_action || passes_resource)
}

/// The strict-mode decision for one client request: admitted unless strict
/// mode is on, enforcement is not effective yet, and it is an ordinary write.
pub fn admits(strict: bool, effective: bool, action: Action, resource: ResourceType) -> bool {
    !strict || effective || !is_ordinary_client_write(action, resource)
}

/// Whether every observed partition enforces: `policies` holds the
/// authorizations flag of each partition this node hosts (`None` when it
/// could not be read). No partition read means not effective.
pub fn all_enforce(policies: &[Option<bool>]) -> bool {
    !policies.is_empty() && policies.iter().all(|p| *p == Some(true))
}

/// Whether every partition of the cluster enforces, read on this node:
/// `cluster` holds one entry per partition `0..partition_count`, `None` when
/// this node could not read it (no local replica, or no answer). Any unknown
/// partition, or an empty cluster, means not in force (#3519, fail closed).
pub fn all_partitions_enforce(cluster: &[Option<bool>]) -> bool {
    all_enforce(cluster)
}

/// Whether the gateway may start leaving commands to the engine (#3519):
/// every partition enforces AND every peer retains forwarded callers
/// (`FEATURE_AUTHZ_CALLER_RETENTION`), so no older leader can strip a
/// caller and leave the command unchecked by both layers.
pub fn commands_effective(all_partitions_enforce: bool, all_peers_retain_callers: bool) -> bool {
    all_partitions_enforce && all_peers_retain_callers
}

/// The ONE decision, shared by REST and Falcon (#3519), of whether the gateway
/// may leave a client command's authorization to the engine instead of
/// checking its `[security.authorizations]` grants:
///
/// - `engine_checked`: the request is a command the engine authorizes
///   (`security_mapping::rest_engine_checked` / `falcon_engine_checked`);
/// - `has_engine_caller`: the command carries caller claims, which the engine
///   checks (a claim-less command is engine work and is never checked);
/// - `commands_effective`: enforcement is in force on every partition
///   ([`Status::commands_effective`]), not merely requested.
///
/// Any of them false keeps the gateway check, so there is no moment where
/// neither layer checks.
pub fn engine_decides_command(
    engine_checked: bool,
    has_engine_caller: bool,
    commands_effective: bool,
) -> bool {
    engine_checked && has_engine_caller && commands_effective
}

/// The entry [`all_enforce`] gets for a partition with no engine actor on
/// this node: `Some(None)` (unknown, so not in force) when this node is
/// configured to host it — its actor is still being registered — and `None`
/// (skip) when the partition lives elsewhere.
pub fn unregistered_policy(configured_here: bool) -> Option<Option<bool>> {
    configured_here.then_some(None)
}

/// This node's view of the setting and of whether it is in force (#4092).
/// `effective` only latches on: the policy only rolls forward.
#[derive(Debug, Default)]
pub struct Status {
    /// 0 unset, 1 `false`, 2 `true`.
    requested: AtomicU8,
    strict: AtomicBool,
    effective: AtomicBool,
    /// Whether enforcement is in force on EVERY partition of the cluster, each
    /// read from this node's own applied replica (#3519). Only then may the
    /// gateway leave a command's authorization to the engine: a command can be
    /// forwarded to any partition, so a partition this node cannot read is
    /// unknown and keeps the gateway check.
    commands_effective: AtomicBool,
}

impl Status {
    /// Records the resolved setting (at start-up).
    pub fn configure(&self, setting: Setting) {
        let r = match setting.desired {
            None => 0,
            Some(false) => 1,
            Some(true) => 2,
        };
        self.requested.store(r, Ordering::Release);
        self.strict.store(setting.strict, Ordering::Release);
    }

    /// The requested policy (`None` = unset).
    pub fn requested(&self) -> Option<bool> {
        match self.requested.load(Ordering::Acquire) {
            0 => None,
            1 => Some(false),
            _ => Some(true),
        }
    }

    pub fn strict(&self) -> bool {
        self.strict.load(Ordering::Acquire)
    }

    /// Whether enforcement is in force on every partition this node hosts,
    /// as last observed.
    pub fn effective(&self) -> bool {
        self.effective.load(Ordering::Acquire)
    }

    /// Latches `effective` on when `now` is true; returns the latched value.
    pub fn observe(&self, now: bool) -> bool {
        if now {
            self.effective.store(true, Ordering::Release);
        }
        self.effective()
    }

    /// Whether enforcement is in force on every partition of the cluster, as
    /// last observed by this node (see [`all_partitions_enforce`]).
    pub fn commands_effective(&self) -> bool {
        self.commands_effective.load(Ordering::Acquire)
    }

    /// Latches `commands_effective` on when `now` is true; returns the
    /// latched value. The policy only rolls forward, so it never unlatches.
    pub fn observe_commands(&self, now: bool) -> bool {
        if now {
            self.commands_effective.store(true, Ordering::Release);
        }
        self.commands_effective()
    }

    /// [`admits`] against this status.
    pub fn admits(&self, action: Action, resource: ResourceType) -> bool {
        admits(self.strict(), self.effective(), action, resource)
    }

    /// Prometheus text for the three gauges.
    pub fn prometheus_text(&self) -> String {
        let requested = match self.requested() {
            None => -1,
            Some(false) => 0,
            Some(true) => 1,
        };
        format!(
            "# HELP nanobpm_engine_enforcement_requested Engine authorization enforcement \
             requested on this node (-1 unset, 0 false, 1 true).\n\
             # TYPE nanobpm_engine_enforcement_requested gauge\n\
             nanobpm_engine_enforcement_requested {requested}\n\
             # HELP nanobpm_engine_enforcement_effective 1 when engine authorization \
             enforcement is in force on every partition this node hosts.\n\
             # TYPE nanobpm_engine_enforcement_effective gauge\n\
             nanobpm_engine_enforcement_effective {}\n\
             # HELP nanobpm_engine_enforcement_strict 1 when strict mode refuses client \
             writes until enforcement is in force.\n\
             # TYPE nanobpm_engine_enforcement_strict gauge\n\
             nanobpm_engine_enforcement_strict {}\n",
            u8::from(self.effective()),
            u8::from(self.strict()),
        )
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

impl crate::ServerImpl {
    /// Re-reads whether engine enforcement is in force on every partition
    /// this node hosts (#4092) and latches it into the status; returns the
    /// latched value. A partition that does not answer, or that this node is
    /// configured to host but has not registered yet, counts as not in force.
    pub(crate) async fn refresh_engine_enforcement_effective(&self) -> bool {
        if self.engine_enforcement.effective() && self.engine_enforcement.commands_effective() {
            return true;
        }
        let mut policies = Vec::new();
        // #3519: every partition of the cluster, `None` where this node has no
        // replica to read; only all `Some(true)` lets the gateway leave
        // commands to the engine.
        let mut cluster = Vec::new();
        // Without Raft, `spawn_raft_bootstrap` builds no follower actors, so
        // only partitions that already have an actor are expected; with Raft a
        // hosted replica whose actor has not registered yet is still pending.
        let hosted = if crate::raft_enabled() {
            self.engine.topology().hosted_partitions()
        } else {
            Default::default()
        };
        for p in 0..self.engine.partition_count() as u64 {
            let Some(handle) = self.engine_handle_for(p) else {
                // A configured member whose actor `raft_bootstrap` has not
                // registered yet is unknown, never skipped: skipping it would
                // latch `effective` before that partition is ready.
                if let Some(missing) = unregistered_policy(hosted.contains(&p)) {
                    policies.push(missing);
                }
                cluster.push(None);
                continue;
            };
            let on = crate::store_read::within(
                crate::ENGINE_HEALTH_PROBE_BOUND,
                handle.try_with(|journal| {
                    journal
                        .engine()
                        .state()
                        .identity
                        .enforcement
                        .authorizations_enabled
                }),
            )
            .await
            .ok()
            .flatten();
            policies.push(on);
            cluster.push(on);
        }
        self.latch_engine_commands(&cluster).await;
        self.engine_enforcement.observe(all_enforce(&policies))
    }

    /// #3519: decides, from every partition's policy (`None` where this node
    /// has no replica), whether the gateway leaves engine-checked commands to
    /// the engine, fencing peers that may strip callers first.
    pub(crate) async fn latch_engine_commands(&self, cluster: &[Option<bool>]) {
        // #3519 review: an older leader may strip forwarded callers, so the
        // gateway also needs every peer to retain them; once latched, links
        // to a peer that does not are refused (it is fenced from this node).
        let all_enforce = all_partitions_enforce(cluster);
        let retention = all_enforce
            && self
                .peers
                .all_peers_support(
                    nano_falcon_protocol::cluster_join::FEATURE_AUTHZ_CALLER_RETENTION,
                )
                .await;
        // The fence goes up BEFORE the bypass latches (#3519 review): a
        // request racing the latch must never reuse a cached link to a peer
        // that may strip callers while the gateway already skips its check.
        let commands = commands_effective(all_enforce, retention);
        if commands {
            self.peers
                .require_feature(nano_falcon_protocol::cluster_join::FEATURE_AUTHZ_CALLER_RETENTION)
                .await;
        }
        self.engine_enforcement.observe_commands(commands);
    }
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
    fn strict_needs_enabled_and_has_its_own_env() {
        let s = |d, st| Setting {
            desired: d,
            strict: st,
        };
        assert_eq!(resolve_setting(None, None, None, None), Ok(s(None, false)));
        assert_eq!(
            resolve_setting(Some(true), None, Some(true), None),
            Ok(s(Some(true), true))
        );
        assert_eq!(
            resolve_setting(Some(true), None, Some(true), Some("off")),
            Ok(s(Some(true), false))
        );
        assert_eq!(
            resolve_setting(None, Some("on"), None, Some("1")),
            Ok(s(Some(true), true))
        );
        assert!(resolve_setting(None, None, Some(true), None).is_err());
        assert!(resolve_setting(Some(false), None, Some(true), None).is_err());
        let bad = resolve_setting(Some(true), None, None, Some("perhaps"));
        assert!(bad.is_err_and(|e| e.contains(STRICT_ENV)));
    }

    /// Every `(Action, ResourceType)`: identity set-up, reads, operator and
    /// cluster traffic always pass; every other write is held back only
    /// while strict mode is on and enforcement is not effective.
    #[test]
    fn strict_gate_over_every_classification() {
        use ResourceType as R;
        let identity = [R::Tenant, R::User, R::Group, R::Role, R::Authorization];
        for action in Action::ALL {
            for resource in ResourceType::ALL {
                let passes = matches!(action, Action::Read | Action::ClusterPeer | Action::Admin)
                    || identity.contains(&resource)
                    || matches!(resource, R::System | R::Console);
                assert_eq!(is_ordinary_client_write(action, resource), !passes);
                assert!(admits(false, false, action, resource));
                assert!(admits(true, true, action, resource));
                assert_eq!(admits(true, false, action, resource), passes);
            }
        }
        assert!(!admits(true, false, Action::Correlate, R::Message));
        assert!(!admits(
            true,
            false,
            Action::CreateProcessInstance,
            R::ProcessInstance
        ));
        assert!(admits(true, false, Action::Create, R::Authorization));
    }

    #[test]
    fn effective_needs_every_hosted_partition_and_latches() {
        assert!(!all_enforce(&[]));
        assert!(!all_enforce(&[Some(true), None]));
        assert!(!all_enforce(&[Some(true), Some(false)]));
        assert!(all_enforce(&[Some(true), Some(true)]));
    }

    /// #4092: a hosted partition whose actor is not registered yet (a paused
    /// raft bootstrap) holds `effective` off even when every registered
    /// partition enforces; a partition hosted elsewhere is skipped.
    #[test]
    fn an_unregistered_hosted_partition_is_not_in_force() {
        let mut policies = vec![Some(true)];
        policies.extend(unregistered_policy(true));
        assert!(!all_enforce(&policies));
        let mut remote = vec![Some(true)];
        remote.extend(unregistered_policy(false));
        assert!(all_enforce(&remote));
        let status = Status::default();
        status.configure(Setting {
            desired: Some(true),
            strict: true,
        });
        assert_eq!(status.requested(), Some(true));
        assert!(!status.admits(Action::Correlate, ResourceType::Message));
        assert!(!status.observe(false));
        assert!(status.observe(true));
        assert!(
            status.observe(false),
            "latched: the policy only rolls forward"
        );
        assert!(status.admits(Action::Correlate, ResourceType::Message));
        let text = status.prometheus_text();
        assert!(text.contains("nanobpm_engine_enforcement_requested 1\n"));
        assert!(text.contains("nanobpm_engine_enforcement_effective 1\n"));
        assert!(text.contains("nanobpm_engine_enforcement_strict 1\n"));
    }

    /// #3519: the gateway leaves a command to the engine only when all three
    /// hold; every other combination keeps the gateway check.
    #[test]
    fn engine_decides_only_when_checked_claimed_and_effective() {
        for checked in [false, true] {
            for caller in [false, true] {
                for effective in [false, true] {
                    assert_eq!(
                        engine_decides_command(checked, caller, effective),
                        checked && caller && effective
                    );
                }
            }
        }
        assert!(!all_partitions_enforce(&[]));
        assert!(!all_partitions_enforce(&[Some(true), None]));
        assert!(all_partitions_enforce(&[Some(true), Some(true)]));
        // A mixed-version cluster (a peer without caller retention) never
        // delegates, even with every partition enforcing.
        assert!(!commands_effective(true, false));
        assert!(!commands_effective(false, true));
        assert!(commands_effective(true, true));
        let status = Status::default();
        assert!(!status.commands_effective());
        assert!(status.observe_commands(true));
        assert!(status.observe_commands(false), "latched");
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
