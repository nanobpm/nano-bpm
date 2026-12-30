//! The single, shared `EngineError` → ProblemDetail mapping (#1937).
//!
//! Every surface that reports an engine rejection — the server's REST
//! handlers and Raft write path, and the in-browser wasm `TestEngine` — calls
//! [`EngineError::problem`], so the HTTP status, ProblemDetail `title` and
//! retryability of a rejection cannot drift between them (the #1931 class: a
//! transient error marked non-retryable on one surface).
//!
//! The mapping is keyed on a Zeebe rejection class ([`ProblemKind`]); status,
//! title and retryability are all *derived* from that class, so the only
//! per-variant decision is which class a variant belongs to. The match in
//! [`EngineError::problem_kind`] is exhaustive with no catch-all: a new
//! `EngineError` variant does not compile until it is classified.

use crate::EngineError;

/// The Zeebe/Camunda rejection class of an engine error. Determines the HTTP
/// status, the ProblemDetail title and whether a client may retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProblemKind {
    /// Malformed or unresolvable request data (Zeebe `INVALID_ARGUMENT`, 400).
    InvalidArgument,
    /// The referenced resource does not exist (Zeebe `NOT_FOUND`, 404).
    NotFound,
    /// The resource exists but its state conflicts with the request (Zeebe
    /// `INVALID_STATE`, 409).
    InvalidState,
    /// The resource being created already exists (Zeebe `ALREADY_EXISTS`, 409).
    AlreadyExists,
    /// A transient, environmental failure; retrying may succeed (Zeebe
    /// `UNAVAILABLE`, 503).
    Unavailable,
    /// The caller lacks the permission the command needs (Zeebe
    /// `FORBIDDEN`, 403; engine authorization, #2828).
    Forbidden,
}

impl ProblemKind {
    /// Every class, for table tests.
    pub const ALL: [ProblemKind; 6] = [
        ProblemKind::InvalidArgument,
        ProblemKind::NotFound,
        ProblemKind::InvalidState,
        ProblemKind::AlreadyExists,
        ProblemKind::Unavailable,
        ProblemKind::Forbidden,
    ];

    /// The class whose [`title`](Self::title) is `title`, derived from
    /// [`ALL`](Self::ALL) (the inverse of `title`).
    pub fn from_title(title: &str) -> Option<ProblemKind> {
        Self::ALL.into_iter().find(|k| k.title() == title)
    }

    /// HTTP status of this class.
    pub fn status(self) -> u16 {
        match self {
            ProblemKind::InvalidArgument => 400,
            ProblemKind::NotFound => 404,
            ProblemKind::InvalidState | ProblemKind::AlreadyExists => 409,
            ProblemKind::Unavailable => 503,
            ProblemKind::Forbidden => 403,
        }
    }

    /// ProblemDetail `title` (the Zeebe rejection-type spelling Camunda's REST
    /// API uses).
    pub fn title(self) -> &'static str {
        match self {
            ProblemKind::InvalidArgument => "INVALID_ARGUMENT",
            ProblemKind::NotFound => "NOT_FOUND",
            ProblemKind::InvalidState => "INVALID_STATE",
            ProblemKind::AlreadyExists => "ALREADY_EXISTS",
            ProblemKind::Unavailable => "UNAVAILABLE",
            ProblemKind::Forbidden => "FORBIDDEN",
        }
    }

    /// Whether a client may retry the same request (Zeebe: only transient
    /// failures are retryable; every rejection is final).
    pub fn retryable(self) -> bool {
        match self {
            ProblemKind::Unavailable => true,
            ProblemKind::InvalidArgument
            | ProblemKind::NotFound
            | ProblemKind::InvalidState
            | ProblemKind::AlreadyExists
            | ProblemKind::Forbidden => false,
        }
    }
}

/// A ProblemDetail-shaped description of an engine rejection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineProblem {
    /// The rejection class everything else is derived from.
    pub kind: ProblemKind,
    /// HTTP status.
    pub status: u16,
    /// ProblemDetail `title`.
    pub title: &'static str,
    /// ProblemDetail `detail` (human-readable message).
    pub detail: String,
    /// Whether the client may retry.
    pub retryable: bool,
}

impl EngineError {
    /// The rejection class of this error. Exhaustive, no catch-all (#1937).
    pub fn problem_kind(&self) -> ProblemKind {
        use EngineError as E;
        use ProblemKind as K;
        match self {
            // An identity rejection carries Camunda's class (#2701).
            E::IdentityRejected { kind, .. } => match kind {
                crate::identity::RejectionKind::InvalidArgument => ProblemKind::InvalidArgument,
                crate::identity::RejectionKind::NotFound => ProblemKind::NotFound,
                crate::identity::RejectionKind::AlreadyExists => ProblemKind::AlreadyExists,
                crate::identity::RejectionKind::InvalidState => ProblemKind::InvalidState,
                // Camunda's REST gateway rejects blank mapping-rule fields
                // with 400 before the broker's `NULL_VAL` is reached.
                crate::identity::RejectionKind::NullVal => ProblemKind::InvalidArgument,
            },
            // An authorization rejection carries Camunda's type (#2828).
            E::AuthorizationRejected { kind, .. } => match kind {
                crate::identity::authz::AuthorizationRejectionType::Forbidden => K::Forbidden,
                crate::identity::authz::AuthorizationRejectionType::NotFound => K::NotFound,
            },
            // Off-heap state transiently unreadable (#1388): retryable, never 404.
            // A routed start whose definition has not reached this partition
            // yet (#1954): retryable, but deterministic (not environmental).
            // A creation held back by a cross-partition deletion fence
            // (#2279): retryable once the deletion resolves.
            E::InstanceUnavailable { .. }
            | E::PartitionFenced { .. }
            | E::DefinitionNotYetInstalled { .. }
            | E::ResourceDeletionInProgress { .. }
            | E::StartDispatchAckPending { .. }
            | E::StartAdmissionShed { .. } => K::Unavailable,

            E::DecisionNotFound { .. }
            | E::ResourceNotFound { .. }
            | E::JobNotFound { .. }
            | E::ClusterVariableNotFound { .. }
            | E::GlobalTaskListenerNotFound { .. }
            | E::InstanceNotFound { .. }
            | E::IncidentNotFound { .. }
            | E::UserTaskNotFound { .. }
            | E::AdHocSubProcessNotFound { .. }
            | E::AdHocUnknownElement { .. }
            | E::TargetProcessDefinitionNotFound { .. }
            | E::AgentInstanceNotFound { .. }
            | E::AgentInstanceElementInstanceInactive { .. }
            | E::AgentInstanceJobNotActive { .. }
            | E::AgentInstanceJobLeaseMismatch { .. } => K::NotFound,

            E::ClusterVariableAlreadyExists { .. }
            | E::GlobalTaskListenerAlreadyExists { .. }
            | E::MessageAlreadyExists { .. }
            | E::MessageRetryMismatch { .. }
            | E::AgentInstanceAlreadyExists { .. } => K::AlreadyExists,

            E::JobNotActive { .. }
            | E::JobNotActivated { .. }
            | E::JobKindCannotThrowError { .. }
            | E::JobLeaseMismatch { .. }
            | E::AgentInstanceActiveWriter { .. }
            | E::AgentInstanceConflict { .. }
            | E::BusinessIdOnChildInstance { .. }
            | E::BusinessIdAlreadyAssigned { .. }
            | E::InstanceTransitionInvalid { .. }
            | E::ProcessDefinitionSuspended { .. }
            | E::ResourceHasLiveInstances { .. }
            | E::ResourceDeletionDraining { .. }
            | E::IncidentNotResolvable { .. }
            | E::UserTaskNotActive { .. }
            | E::UserTaskAlreadyAssigned { .. }
            | E::UnmappedActiveElement { .. }
            | E::MappedElementTypeChanged { .. }
            | E::MigratedParallelJoinArityChanged { .. }
            | E::MigratedJoinFlowMissing { .. }
            | E::MigratedGatewayRouteMissing { .. }
            | E::UnsupportedMigration { .. }
            | E::InstanceNotActive { .. }
            | E::MigrationFlowScopeChanged { .. }
            | E::MigrationMultiInstanceMismatch { .. }
            | E::MigrationLoopCharacteristicsChanged { .. }
            | E::MigrationCatchEventDetached { .. }
            | E::MigrationCatchEventsMerged { .. }
            | E::MigrationCompensationFlowScopeChanged { .. }
            | E::MigrationCatchEventSubscriptionFailed { .. } => K::InvalidState,

            // Process-id / scope references in the request body are invalid
            // data, not a missing addressed resource (Camunda returns 400).
            E::ProcessNotFound { .. }
            | E::ScopeNotFound { .. }
            | E::NoStartEvent { .. }
            | E::StartEventExpressionInvalid { .. }
            | E::InvalidProcessModel { .. }
            | E::JobUpdateInvalid { .. }
            | E::AgentHistoryInvalid { .. }
            | E::StagedInstallTooLarge { .. }
            | E::AgentInstanceElementNotEligible { .. }
            | E::AgentInstanceMissingAgentDefinition { .. }
            | E::AgentInstanceJobRequiredForHistory { .. }
            | E::AgentInstanceJobElementMismatch { .. }
            | E::AgentInstanceOwnershipMismatch { .. }
            | E::AgentInstanceStatusNotSettable { .. }
            | E::AgentInstanceAlreadyCompleted { .. }
            | E::AgentInstanceLimitExceeded { .. }
            | E::BusinessIdInvalid { .. }
            | E::ValueTooDeep { .. }
            | E::TaskListenerJobWithVariables { .. }
            | E::TaskListenerDenyWithCorrections { .. }
            | E::TaskListenerDenyNotSupported { .. }
            | E::TaskListenerAssigneeCorrectionOnCreating { .. }
            | E::AdHocActivateWithCompletion { .. }
            | E::AdHocNoActivationTargets { .. }
            | E::DuplicateMappingSourceElement { .. }
            | E::MappingSourceElementNotFound { .. }
            | E::MappingTargetElementNotFound { .. }
            | E::MigrationCompensationBoundaryTypeChanged { .. }
            | E::ElementNotFound { .. }
            | E::ElementInstanceNotFound { .. }
            | E::ModificationInstructionNotYetSupported { .. }
            | E::ModificationInstructionInvalid { .. }
            | E::AmbiguousFlowScope { .. }
            | E::AncestorScopeNotFound { .. }
            | E::AncestorNotAnAncestor { .. }
            | E::ElementNotActivatable { .. } => K::InvalidArgument,
        }
    }

    /// The canonical ProblemDetail for this rejection — the ONE mapping the
    /// server and the wasm `TestEngine` share (#1937).
    pub fn problem(&self) -> EngineProblem {
        self.problem_with_kind(self.problem_kind())
    }

    /// The rejection class of this error as reported by the command of kind
    /// `command_kind` ([`crate::Command::kind`]). A few errors are
    /// status-polymorphic across endpoints (#1308, #1981): on `complete_job`
    /// an unknown/contradictory ad-hoc activation target and an invalid
    /// business id are invalid request data (400) and a business-id conflict
    /// is a 409 — whereas `AdHocUnknownElement` is a 404 on
    /// `ActivateAdHocActivities`. Every other command uses [`Self::problem_kind`].
    pub fn problem_kind_for(&self, command_kind: &str) -> ProblemKind {
        use EngineError as E;
        if command_kind == crate::Command::COMPLETE_JOB_KIND {
            // The shared classes already give the other ad-hoc/business-id
            // rejections their `complete_job` status (400/409); only the
            // unknown activation target differs (404 elsewhere).
            if let E::AdHocUnknownElement { .. } = self {
                return ProblemKind::InvalidArgument;
            }
        }
        self.problem_kind()
    }

    /// [`Self::problem`] as reported by the command of kind `command_kind`
    /// (see [`Self::problem_kind_for`]).
    pub fn problem_for(&self, command_kind: &str) -> EngineProblem {
        self.problem_with_kind(self.problem_kind_for(command_kind))
    }

    fn problem_with_kind(&self, kind: ProblemKind) -> EngineProblem {
        let detail = match self {
            EngineError::ProcessNotFound { process_id } => {
                format!("No deployed process with id '{process_id}'.")
            }
            EngineError::JobNotFound { job_key } => format!("No job with key {job_key}."),
            EngineError::JobNotActive { job_key } => format!("Job {job_key} is not active."),
            EngineError::JobNotActivated { job_key } => {
                format!("Job {job_key} has not been activated.")
            }
            other => other.to_string(),
        };
        EngineProblem {
            kind,
            status: kind.status(),
            title: kind.title(),
            detail,
            retryable: kind.retryable(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #1981: the per-command override lives in the shared mapping. On
    /// `complete_job` an unknown ad-hoc activation target is invalid data
    /// (400); elsewhere it is not found (404). Other errors (e.g. the
    /// retryable UNAVAILABLE class) are unaffected by the command kind.
    #[test]
    fn problem_for_complete_job_override() {
        let unknown = EngineError::AdHocUnknownElement {
            instance_key: 1,
            element_id: "x".into(),
        };
        // Derive kinds from real commands so a rename of `Command::kind`
        // breaks this test instead of silently disabling the override.
        let complete = crate::Command::complete_job(1).kind();
        let other = crate::Command::UnassignUserTask { user_task_key: 1 }.kind();
        assert_eq!(unknown.problem_for(complete).status, 400);
        assert_eq!(unknown.problem_for(complete).title, "INVALID_ARGUMENT");
        assert_eq!(unknown.problem_for(other).status, 404);
        assert_eq!(unknown.problem_for(other), unknown.problem());
        let unavailable = EngineError::InstanceUnavailable { instance_key: 7 };
        for kind in [complete, other] {
            assert_eq!(unavailable.problem_for(kind), unavailable.problem());
            assert_eq!(unavailable.problem_for(kind).status, 503);
        }
    }

    /// The class table: status, title and retryability (Zeebe: only the
    /// transient `UNAVAILABLE` class is retryable).
    #[test]
    fn problem_kind_table() {
        let table = [
            (ProblemKind::InvalidArgument, 400, "INVALID_ARGUMENT", false),
            (ProblemKind::NotFound, 404, "NOT_FOUND", false),
            (ProblemKind::InvalidState, 409, "INVALID_STATE", false),
            (ProblemKind::AlreadyExists, 409, "ALREADY_EXISTS", false),
            (ProblemKind::Unavailable, 503, "UNAVAILABLE", true),
            (ProblemKind::Forbidden, 403, "FORBIDDEN", false),
        ];
        assert_eq!(table.len(), ProblemKind::ALL.len());
        for (kind, status, title, retryable) in table {
            assert_eq!(kind.status(), status, "{kind:?}");
            assert_eq!(kind.title(), title, "{kind:?}");
            assert_eq!(kind.retryable(), retryable, "{kind:?}");
            assert_eq!(ProblemKind::from_title(title), Some(kind), "{kind:?}");
        }
        assert_eq!(ProblemKind::from_title("CONFLICT"), None);
    }

    /// Representative variants per class, including every retryability edge.
    #[test]
    fn engine_error_problem_table() {
        let cases: Vec<(EngineError, u16, &str, bool)> = vec![
            (
                EngineError::InstanceUnavailable { instance_key: 7 },
                503,
                "UNAVAILABLE",
                true,
            ),
            (
                EngineError::JobNotFound { job_key: 1 },
                404,
                "NOT_FOUND",
                false,
            ),
            (
                EngineError::JobNotActive { job_key: 1 },
                409,
                "INVALID_STATE",
                false,
            ),
            (
                EngineError::ProcessNotFound {
                    process_id: "p".into(),
                },
                400,
                "INVALID_ARGUMENT",
                false,
            ),
            (
                EngineError::ClusterVariableAlreadyExists {
                    tenant_id: None,
                    name: "x".into(),
                },
                409,
                "ALREADY_EXISTS",
                false,
            ),
        ];
        for (err, status, title, retryable) in cases {
            let p = err.problem();
            assert_eq!(p.status, status, "{err:?}");
            assert_eq!(p.title, title, "{err:?}");
            assert_eq!(p.retryable, retryable, "{err:?}");
            assert_eq!(p.status, p.kind.status());
            // Retryability is pinned to the explicit retryable set; the
            // environmental set is pinned separately (#1931, #1954).
            assert_eq!(p.retryable, p.kind == ProblemKind::Unavailable, "{err:?}");
            assert!(!p.detail.is_empty());
        }
    }

    /// Every `EngineError` variant is classified explicitly in
    /// `problem_kind` (one `E::Variant` arm entry each) — guards against a
    /// catch-all creeping in and silently classifying new variants.
    #[test]
    fn every_variant_is_classified_explicitly() {
        let engine_src = include_str!("engine/mod.rs");
        let start = engine_src
            .find("pub enum EngineError {")
            .expect("EngineError enum");
        let body = &engine_src[start..];
        let body = &body[..body.find("\n}\n").expect("enum end")];
        let mut variants: Vec<&str> = body
            .lines()
            .skip(1)
            .filter_map(|l| {
                let t = l.strip_prefix("    ")?;
                if t.starts_with(' ') || t.starts_with("//") || t.starts_with('#') {
                    return None;
                }
                let name: &str = t.split(|c: char| !c.is_alphanumeric() && c != '_').next()?;
                (!name.is_empty()).then_some(name)
            })
            .collect();
        variants.sort_unstable();
        variants.dedup();

        let src = include_str!("problem.rs");
        let f = &src[src.find("fn problem_kind").expect("fn")..];
        let f = &f[..f.find("\n    }\n").expect("fn end")];
        assert!(!f.contains("_ =>"), "problem_kind must have no catch-all");
        let classified = f.matches("E::").count();
        assert_eq!(
            classified,
            variants.len(),
            "problem_kind arms vs EngineError variants: {variants:?}"
        );
        for v in &variants {
            assert!(f.contains(&format!("E::{v} ")), "{v} not classified");
        }
    }

    /// Variants per arm of a `match` whose arms are `E::A { .. } | … => RHS`.
    fn arm_sets<'a>(body: &'a str, prefix: &str) -> Vec<(String, Vec<&'a str>)> {
        let mut out = Vec::new();
        let mut cur: Vec<&str> = Vec::new();
        for line in body.lines() {
            let t = line.trim();
            if t.starts_with("//") {
                continue;
            }
            // An arm may list several variants on one line (`A | B => RHS`).
            let (lhs, rhs) = match t.split_once("=>") {
                Some((l, r)) => (l, Some(r)),
                None => (t, None),
            };
            for part in lhs.split('|') {
                if let Some(rest) = part.trim().strip_prefix(prefix) {
                    let name = rest
                        .split(|c: char| !c.is_alphanumeric() && c != '_')
                        .next()
                        .unwrap_or_default();
                    cur.push(name);
                }
            }
            if let Some(rhs) = rhs {
                if !cur.is_empty() {
                    out.push((
                        rhs.trim().trim_end_matches(',').to_string(),
                        std::mem::take(&mut cur),
                    ));
                }
            }
        }
        out
    }

    /// Behavioural guard on the retryable and environmental classes, each
    /// pinned explicitly (#1931, #1954). Retryable (`Unavailable`) = the
    /// transient set a client may retry; environmental (halts the replica) =
    /// the replica-local subset. Every environmental error must be retryable;
    /// a retryable error is not necessarily environmental
    /// (`DefinitionNotYetInstalled` is deterministic across replicas). Moving
    /// any variant into either set fails here until the pin is updated.
    #[test]
    fn retryable_and_environmental_sets_are_pinned() {
        let src = include_str!("problem.rs");
        let f = &src[src.find("fn problem_kind").expect("fn")..];
        let f = &f[..f.find("\n    }\n").expect("fn end")];
        let mut unavailable: Vec<&str> = arm_sets(f, "E::")
            .into_iter()
            .filter(|(rhs, _)| rhs == "K::Unavailable")
            .flat_map(|(_, v)| v)
            .collect();
        unavailable.sort_unstable();

        let engine_src = include_str!("engine/mod.rs");
        let g = &engine_src[engine_src.find("pub fn is_environmental").expect("fn")..];
        let g = &g[..g.find("\n    }\n").expect("fn end")];
        let mut environmental: Vec<&str> = arm_sets(g, "EngineError::")
            .into_iter()
            .filter(|(rhs, _)| rhs == "true")
            .flat_map(|(_, v)| v)
            .collect();
        environmental.sort_unstable();

        assert_eq!(
            unavailable,
            [
                "DefinitionNotYetInstalled",
                "InstanceUnavailable",
                "PartitionFenced",
                "ResourceDeletionInProgress",
                "StartAdmissionShed",
                "StartDispatchAckPending"
            ]
        );
        assert_eq!(environmental, ["InstanceUnavailable", "PartitionFenced"]);
        assert!(environmental.iter().all(|e| unavailable.contains(e)));
    }
}
