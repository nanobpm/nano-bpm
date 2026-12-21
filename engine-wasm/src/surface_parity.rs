//! Compile-time parity gate between `engine-core`'s command surface and the
//! in-browser [`crate::TestEngine`] wrapper.
//!
//! # Why this exists
//!
//! `TestEngine` is a hand-written wasm-bindgen facade: each modeler operation
//! (`deploy`, `completeJob`, `activateJobs`, …) is a bespoke method that applies
//! one [`Command`] to the embedded engine. Because the mapping is manual, a new
//! engine capability — a new [`Command`] variant — can land in `engine-core`
//! and the wasm build will keep compiling and publishing *without* the modeler
//! ever gaining the feature. That is a silent surface gap, and a package version
//! bump can't catch it (the code compiles either way).
//!
//! [`classify`] closes that gap with the one lever the compiler can't ignore: an
//! **exhaustive `match` with no wildcard arm** over every [`Command`] variant.
//! When someone adds a variant to `engine-core`, this match stops being
//! exhaustive and the crate fails to compile (`E0004`) on the `wasm32` type-check
//! (`make engine-wasm-check`, run in CI). The author is then forced to make a
//! *conscious* decision at the exact PR that adds the capability: surface it in
//! `TestEngine` and mark it [`Surface::Surfaced`], or record *why* it is left out
//! with [`Surface::NotSurfaced`].
//!
//! This is deliberately a build-time sentinel: `classify` is never called at
//! runtime (hence `#![allow(dead_code)]`). Its whole value is that the match body
//! is *type-checked*, so the exhaustiveness error fires. `NotSurfaced` is not a
//! verdict of "never" — it means a human decided the test engine doesn't need it
//! *yet*; revisit when the modeler does.
//!
//! Note on *field*-level drift (a new field on an already-surfaced command, e.g.
//! `customHeaders` on an activated job): variant exhaustiveness does not catch
//! that. Where the wrapper serialises engine types straight to JSON
//! (snapshots/events) new fields flow through serde automatically; where it maps
//! fields by hand in `lib.rs`, destructure without `..` so a new field also
//! breaks the build.
//!
//! # The read surface
//!
//! [`classify`] guards the **write** surface ([`Command`]). Its twin
//! [`classify_read`] guards the **read** surface: an exhaustive, wildcard-free
//! `match` over [`ReadQuery`] — the gateway's read-model-backed REST reads,
//! defined in `engine-core` alongside `Command`. Now that `TestEngine` answers
//! reads from an embedded read model (`getFormByKey`, `searchUserTasks`,
//! `searchProcessInstances`, `getResourceByKey`, `searchVariables`), a newly
//! served read must be classified here too, or the `wasm32` type-check fails —
//! the same conscious-decision gate `Command` has always had.
#![allow(dead_code)]

use nanobpmn_engine_core::{Command, ReadQuery};

/// How a given [`Command`] variant relates to the `TestEngine` wasm surface.
pub(crate) enum Surface {
    /// Exposed to the modeler via the named `TestEngine` method(s) — the JS
    /// name(s). Usually a single method; when one command is surfaced through
    /// more than one JS entry point this is their names joined with `/`
    /// (e.g. `advanceTime/tickNow`, which both fan out to the same command).
    Surfaced { js_method: &'static str },
    /// Deliberately not exposed, with the rationale. Revisit if the modeler ever
    /// needs it — this is a "not yet / not here", never a hard "never".
    NotSurfaced { reason: &'static str },
}

/// Exhaustive, wildcard-free classification of every `engine-core` command.
///
/// Adding a `Command` variant to `engine-core` without extending this match is a
/// hard compile error (`E0004: non-exhaustive patterns`) — that is the guard.
pub(crate) fn classify(cmd: &Command) -> Surface {
    match cmd {
        // ---- Predominantly surfaced (arms in Command-enum declaration order):
        // most have a #[wasm_bindgen] method on TestEngine. Arms are grouped by
        // enum order — not strictly partitioned by verdict — so each arm's own
        // Surfaced/NotSurfaced below is the single authoritative source. ----
        Command::DeployResources(..) => Surface::Surfaced {
            js_method: "deploy",
        },
        // Forms and generic resources each have their own JS deploy entry point
        // (the native host deploys a mixed deployment as one DeployBundle). deployForm
        // populates the read model so getFormByKey resolves in-browser; deployResource
        // does the same for getResourceByKey (#815).
        Command::DeployForms(..) => Surface::Surfaced {
            js_method: "deployForm/getFormByKey",
        },
        Command::DeployGenericResources(..) => Surface::Surfaced {
            js_method: "deployResource/getResourceByKey",
        },
        // The mixed-deployment command the native REST host issues for one
        // multi-resource `POST /deployments`; in-browser each kind has its own
        // JS entry point above, so there is no mixed-bundle JS method.
        Command::DeployBundle(..) => Surface::NotSurfaced {
            reason: "mixed multi-resource deployment is a REST-host path; the JS surface deploys per kind",
        },
        Command::CreateInstance { .. } => Surface::Surfaced {
            js_method: "createInstance",
        },
        Command::CompleteJob { .. } => Surface::Surfaced {
            // Also the substrate for completeAgentJob (agentic JobResult).
            js_method: "completeJob",
        },
        Command::FailJob { .. } => Surface::Surfaced {
            js_method: "failJob",
        },
        Command::ThrowJobError { .. } => Surface::Surfaced {
            js_method: "throwError",
        },
        Command::UpdateJobRetries { .. } => Surface::Surfaced {
            js_method: "updateRetries",
        },
        Command::ResolveIncident { .. } => Surface::Surfaced {
            js_method: "resolveIncident",
        },
        Command::ActivateJobs { .. } => Surface::Surfaced {
            js_method: "activateJobs",
        },
        Command::ActivateJobsByKey { .. } => Surface::NotSurfaced {
            reason: "authoritative activation plans are host-internal rather than a public worker API",
        },
        Command::CorrelateMessage { .. } => Surface::Surfaced {
            js_method: "correlateMessage",
        },
        Command::BroadcastSignal { .. } => Surface::Surfaced {
            js_method: "broadcastSignal",
        },
        Command::SetVariables { .. } => Surface::Surfaced {
            js_method: "setVariables",
        },
        Command::CancelInstance { .. } => Surface::Surfaced {
            js_method: "cancelInstance",
        },
        Command::ModifyInstance { .. } => Surface::Surfaced {
            js_method: "modify",
        },
        Command::MigrateInstance { .. } => Surface::Surfaced {
            js_method: "migrate",
        },
        Command::AssignUserTask { .. } => Surface::Surfaced {
            js_method: "assignUserTask",
        },
        Command::UnassignUserTask { .. } => Surface::Surfaced {
            js_method: "unassignUserTask",
        },
        Command::UpdateUserTask { .. } => Surface::Surfaced {
            js_method: "updateUserTask",
        },
        Command::CompleteUserTask { .. } => Surface::Surfaced {
            js_method: "completeUserTask",
        },
        // The virtual clock drives both timer + job-deadline expiry; advanceTime
        // and tickNow fan out to TriggerTimers + ExpireJobs.
        Command::TriggerTimers { .. } => Surface::Surfaced {
            js_method: "advanceTime/tickNow",
        },
        Command::ExpireJobs { .. } => Surface::Surfaced {
            js_method: "advanceTime/tickNow",
        },

        // ---- Predominantly not surfaced (arms continue in Command-enum
        // declaration order): mostly conscious exclusions from the modeler test
        // engine, with a few surfaced commands (e.g. DeployDecisionRequirements,
        // UpdateJobTimeout) interleaved to preserve enum order. As above, each
        // arm's own Surfaced/NotSurfaced verdict is authoritative. ----
        Command::DeployProcess(..) => Surface::NotSurfaced {
            reason: "single-process deploy; the wrapper deploys via the DeployResources superset",
        },
        Command::DeployDecisionRequirements(..) => Surface::Surfaced {
            js_method: "deploy/deployDecision",
        },
        Command::DeleteDecisionInstance { .. } => Surface::NotSurfaced {
            reason: "audit-only read-model deletion; no core engine state, irrelevant in-browser",
        },
        Command::DeleteProcessInstanceHistory { .. } => Surface::NotSurfaced {
            reason: "audit-only read-model history deletion (#1948); no core engine state, irrelevant in-browser",
        },
        // #2702: the identity management REST subset is served by the
        // `handle()` REST gateway (users, groups, roles, tenants, mapping
        // rules, authorizations); nothing authenticates in the browser.
        Command::Identity { .. } => Surface::Surfaced {
            js_method: "handle",
        },
        Command::CreateClusterVariable { .. }
        | Command::UpdateClusterVariable { .. }
        | Command::DeleteClusterVariable { .. } => Surface::NotSurfaced {
            reason: "operator-managed cluster variables (REST cluster-variables surface); not exposed by the in-browser test engine",
        },
        Command::CreateGlobalTaskListener { .. }
        | Command::UpdateGlobalTaskListener { .. }
        | Command::DeleteGlobalTaskListener { .. } => Surface::NotSurfaced {
            reason: "operator-managed global user-task listeners (REST global-task-listeners surface); not exposed by the in-browser test engine",
        },
        Command::AcknowledgeDistribution { .. } => Surface::NotSurfaced {
            reason: "host-internal: partition 0 acknowledges a completed cross-partition configuration distribution (#3606); the single-partition in-browser engine never distributes",
        },
        Command::EvaluateDecision { .. } => Surface::Surfaced {
            js_method: "evaluateDecision",
        },
        Command::UpdateJobTimeout { .. } => Surface::Surfaced {
            js_method: "updateTimeout",
        },
        Command::UpdateJob { .. } => Surface::NotSurfaced {
            reason: "combined REST property update; the simulation exposes updateRetries and updateTimeout separately",
        },
        Command::ExpireJobsByDurability { .. } => Surface::NotSurfaced {
            reason: "worker-specific expiration scan; the simulation clock expires both lease modes via ExpireJobs",
        },
        Command::EvaluateConditionalStartEvents { .. } => Surface::NotSurfaced {
            reason: "conditional-start evaluation is a server/REST seam (POST /conditionals/evaluation); \
                 the in-browser test engine exposes no evaluation driver yet",
        },
        Command::OpenMessageSubscription { .. } => Surface::NotSurfaced {
            reason: "internal subscription lifecycle the engine drives itself; not a user op",
        },
        Command::CorrelateMessageSubscription { .. } => Surface::NotSurfaced {
            reason: "internal subscription correlation; user-facing entry is correlateMessage",
        },
        Command::ResumeMessageSubscription { .. } => Surface::NotSurfaced {
            reason: "internal cross-partition resume handshake for a paced buffered delivery; \
                 single-partition test engine never paces",
        },
        Command::ConfirmMessageSubscriptionResume { .. } => Surface::NotSurfaced {
            reason: "internal cross-partition resume confirmation; \
                 single-partition test engine never paces",
        },
        Command::AcknowledgeStartInstanceDispatch { .. } => Surface::NotSurfaced {
            reason: "internal cross-partition receipt of a routed start dispatch; \
                 single-partition test engine never dispatches starts",
        },
        Command::SettleStartInstanceDispatch { .. } => Surface::NotSurfaced {
            reason: "internal cross-partition settlement of a routed start dispatch's \
                 dedup entry; single-partition test engine never dispatches starts",
        },
        Command::SettleMessageCorrelationReceipt { .. } => Surface::NotSurfaced {
            reason: "internal cross-partition settlement of a paced delivery's receipt; \
                 single-partition test engine never paces",
        },
        Command::AcknowledgeMessageCorrelation { .. } => Surface::NotSurfaced {
            reason: "internal cross-partition ack of a paced buffered delivery; single-partition \
                 test engine never paces",
        },
        Command::CloseMessageSubscription { .. } => Surface::NotSurfaced {
            reason: "internal subscription lifecycle the engine drives itself; not a user op",
        },
        Command::DispatchStartInstance { .. } => Surface::NotSurfaced {
            reason: "engine-internal message/timer start dispatch; instances start via createInstance",
        },
        Command::ReleaseMessageStartLock { .. } => Surface::NotSurfaced {
            reason: "internal cross-partition message-start lock release; the single-partition \
                 test engine releases inline",
        },
        Command::ActivateAdHocActivities { .. } => Surface::NotSurfaced {
            reason: "external ad-hoc activity activation is a server/REST seam; the studio wasm engine \
                 drives ad-hoc tools through the agent-job path, not this direct command",
        },
        // Process-instance suspend/resume is a server/REST seam (the gateway's
        // /process-instances/{key}/suspension + /resumption operations). The
        // in-browser studio engine has no suspend/resume driver — a future
        // console/Bojtos slice would add the `#[wasm_bindgen]` methods alongside
        // its own regenerated `pkg/` — so both stay NotSurfaced here.
        Command::SuspendInstance { .. } => Surface::NotSurfaced {
            reason: "process-instance suspend is a server/REST seam (POST /process-instances/{key}/suspension); \
                 the in-browser test engine exposes no suspend driver",
        },
        Command::DeleteResource { .. } => Surface::NotSurfaced {
            reason: "resource deletion is a server/REST seam (POST /resources/{resourceKey}/deletion, #1954); \
                 the in-browser test engine exposes no resource deletion driver",
        },
        Command::BeginResourceDeletion { .. } => Surface::NotSurfaced {
            reason: "opening a resource-deletion attempt is an internal step of the server's resource deletion \
                 (#2447), proposed on the deployment partition's Raft log; the in-browser test engine has no \
                 resource deletion driver",
        },
        Command::ReleaseResourceDeletionFenceThrough { .. } => Surface::NotSurfaced {
            reason: "the monotone deletion-fence release is delivered by the server's release outbox (#2447) \
                 through each partition's Raft log; the in-browser test engine has one partition and no \
                 resource deletion driver",
        },
        Command::CompleteDeferredHistoryCleanup { .. } => Surface::NotSurfaced {
            reason: "completing a deferred deleteHistory cleanup is an internal step of the server's resource \
                 deletion (#3273), proposed by the host once its history purge is done; the in-browser test \
                 engine has no resource deletion driver",
        },
        Command::FinalizeResourceDeletion { .. } => Surface::NotSurfaced {
            reason: "finalizing a drained resource deletion is an internal step of the server's resource \
                 deletion (#3209), proposed on each partition's Raft log; the in-browser test engine has no \
                 resource deletion driver",
        },
        Command::AckResourceDeletionRelease { .. } => Surface::NotSurfaced {
            reason: "release-outbox acknowledgements are an internal step of the server's resource deletion \
                 (#2447), proposed on the deployment partition's Raft log; the in-browser test engine has no \
                 resource deletion driver",
        },
        Command::FenceResourceDeletion { .. } => Surface::NotSurfaced {
            reason: "the cross-partition deletion fence is an internal step of the server's resource deletion \
                 (#2279), proposed on each partition's Raft log; the in-browser test engine has one partition \
                 and no resource deletion driver",
        },
        Command::SetProcessDefinitionSuspension { .. } => Surface::NotSurfaced {
            reason: "process-definition suspend/resume is a server/REST seam (POST /process-definitions/suspension|resumption, #2177); \
                 the in-browser test engine exposes no definition suspension driver",
        },
        Command::InstallDeployment { .. } => Surface::NotSurfaced {
            reason: "a cross-partition deployment install through a partition's Raft log (#2284) is a \
                 clustered-server seam; the single-partition in-browser test engine deploys directly",
        },
        Command::ResumeInstance { .. } => Surface::NotSurfaced {
            reason: "process-instance resume is a server/REST seam (POST /process-instances/{key}/resumption); \
                 the in-browser test engine exposes no resume driver",
        },
        // AgentInstance write commands (engine-native AgentInstance parity). The
        // CREATE/UPDATE/COMPLETE lifecycle processors landed in S3; their
        // `#[wasm_bindgen]` TestEngine drivers land here in S6 alongside the
        // regenerated `pkg/` artifact, so each is now `Surfaced`.
        Command::CreateAgentInstance { .. } => Surface::Surfaced {
            js_method: "createAgentInstance",
        },
        Command::UpdateAgentInstance { .. } => Surface::Surfaced {
            js_method: "updateAgentInstance",
        },
        Command::CompleteAgentInstance { .. } => Surface::Surfaced {
            js_method: "completeAgentInstance",
        },
        // Raised by the host's storage layer when it quarantines an off-heap
        // orphan (#1384), never by a worker/JS caller — there is no public
        // "quarantine" API to surface.
        Command::QuarantineOffheapOrphan { .. }
        | Command::QuarantineColdOrphan { .. } => Surface::NotSurfaced {
            reason: "host-internal durability command raised by the storage layer, not a public worker/JS API",
        },
        // Proposed by the host's stranded-completion safety net (#2087),
        // never by a worker/JS caller.
        // Proposed by a clustered host's leader tick to run the next chunk of
        // a chunked fan-out (#2578); the TestEngine runs every fan-out whole
        // (`simulator_engine`), so it never has one pending.
        Command::ContinueFanout { .. } => Surface::NotSurfaced {
            reason: "host-internal continuation command proposed by the partition leader's tick, not a public worker/JS API",
        },
        // Proposed by a clustered host's leader tick once every voter reads
        // the #3455 policy format (#3597); a single in-browser engine has no
        // older replica to fence off.
        Command::FenceEnforcementPolicy => Surface::NotSurfaced {
            reason: "host-internal downgrade fence proposed by the partition leader's tick, not a public worker/JS API",
        },
        Command::RecoverStrandedCompletions { .. } => Surface::NotSurfaced {
            reason: "host-internal recovery command proposed by the storage layer's stranded-completion safety net, not a public worker/JS API",
        },
        // Proposed by a clustered host's partition leader (#1661) to flip the
        // replicated lenient-completion mode; a single in-browser engine has
        // no leader-local activation to tolerate.
        Command::SetLenientCompletion { .. } => Surface::NotSurfaced {
            reason: "host-internal cluster replication command proposed by the partition leader, not a public worker/JS API",
        },
        // Proposed by a clustered host's REST `pauseExporting` /
        // `resumeExporting` (#3276); an in-browser engine has no exporters
        // and no log compaction to hold.
        Command::SetExportingPhase { .. } => Surface::NotSurfaced {
            reason: "host-internal admin command (pause/resume exporting) with no exporters in an in-browser engine",
        },
        // Proposed by a clustered host's deployment-partition leader (#2387)
        // to latch the staged-install upgrade boundary; a single in-browser
        // engine never stages installs across partitions.
        Command::ActivateDeploymentInstallStaging {} => Surface::NotSurfaced {
            reason: "host-internal cluster upgrade latch proposed by the deployment-partition leader, not a public worker/JS API",
        },
    }
}

/// Verdict for a read-model-backed read whose `#[wasm_bindgen]` getter lives
/// behind the off-by-default `read-model` feature.
///
/// It is [`Surface::Surfaced`] only in the `read-model` build — the build that
/// actually compiles the getter onto `TestEngine`; in the lean feature-off build
/// the getter is absent, so the read is *not* on the exported surface and the
/// verdict is [`Surface::NotSurfaced`]. This keeps [`classify_read`] honest to
/// what each build ships while leaving its exhaustiveness guard firing in both.
#[cfg(feature = "read-model")]
fn read_model_read(js_method: &'static str) -> Surface {
    Surface::Surfaced { js_method }
}

#[cfg(not(feature = "read-model"))]
fn read_model_read(_js_method: &'static str) -> Surface {
    Surface::NotSurfaced {
        reason: "read-model-backed getter compiled only under the `read-model` feature; \
                 absent from the lean feature-off build's exported surface",
    }
}

/// Exhaustive, wildcard-free classification of every gateway REST **read** the
/// read model serves ([`ReadQuery`]).
///
/// This is the read counterpart of [`classify`]. Adding a [`ReadQuery`] variant
/// in `engine-core` (i.e. the gateway begins serving a new read) without
/// extending this match is a hard compile error (`E0004: non-exhaustive
/// patterns`) — that is the guard. The author is then forced to decide, at the
/// exact PR that serves the read, whether `TestEngine` surfaces it (mapping it to
/// a `#[wasm_bindgen]` method, [`Surface::Surfaced`]) or records *why* it stays
/// out ([`Surface::NotSurfaced`]).
///
/// Like [`classify`], this is a build-time sentinel: never called at runtime, its
/// only value is that the match body is type-checked so the exhaustiveness error
/// fires. It references no `read-model` types, so it type-checks — and its
/// exhaustiveness guard fires — under *both* the lean feature-off and the
/// `read-model` `wasm32` builds, linking nothing new.
///
/// The `Surfaced` verdict is kept honest to each build: the read-model reads
/// resolve through [`read_model_read`], which reports [`Surface::Surfaced`] only
/// in the `read-model` build (where the `#[wasm_bindgen]` getter is actually
/// compiled) and [`Surface::NotSurfaced`] in the lean build (where it is absent).
pub(crate) fn classify_read(query: &ReadQuery) -> Surface {
    match query {
        // ---- Surfaced only in the `read-model` build: each has a
        // #[wasm_bindgen] read method on TestEngine compiled behind the
        // `read-model` feature (see `read_model_read`). ----
        ReadQuery::GetFormByKey => read_model_read("getFormByKey"),
        ReadQuery::GetResourceByKey => read_model_read("getResourceByKey"),
        ReadQuery::SearchProcessInstances => read_model_read("searchProcessInstances"),
        ReadQuery::SearchUserTasks => read_model_read("searchUserTasks"),
        ReadQuery::SearchVariables => read_model_read("searchVariables"),
        ReadQuery::SearchIncidents => read_model_read("searchIncidents"),

        // ---- Not surfaced: conscious exclusions from the modeler test engine.
        // Revisit each if the modeler grows a need for it; the read model already
        // holds the data, so surfacing is a mechanical addition of a
        // #[wasm_bindgen] getter, not new engine work. ----
        ReadQuery::SearchResources => Surface::NotSurfaced {
            reason: "resource-metadata listing; the modeler resolves resources by key \
                     (getResourceByKey), not by browsing the deployed catalogue",
        },
        ReadQuery::GetProcessInstance => Surface::NotSurfaced {
            reason: "single-instance lookup by key; the modeler drives one simulated instance it \
                     already holds the key for and reads it via the debug snapshot",
        },
        ReadQuery::GetUserTask => Surface::NotSurfaced {
            reason: "single user-task lookup by key; the modeler enumerates via searchUserTasks",
        },
        ReadQuery::GetVariable => Surface::NotSurfaced {
            reason: "single-variable lookup by key; the modeler enumerates via searchVariables",
        },
        ReadQuery::SearchJobs => Surface::NotSurfaced {
            reason: "job inventory listing; the modeler activates/completes jobs directly \
                     (activateJobs/completeJob) rather than browsing the job table",
        },
        ReadQuery::GetIncident => Surface::NotSurfaced {
            reason: "single-incident lookup by key; not needed by the in-browser test engine",
        },
        ReadQuery::SearchElementInstances => Surface::NotSurfaced {
            reason: "flow-node instance listing; the modeler reads element activation from the \
                     debug snapshot/event stream, not this read-model query",
        },
        ReadQuery::GetElementInstance => Surface::NotSurfaced {
            reason: "single element-instance lookup by key; covered by the debug snapshot",
        },
        ReadQuery::SearchElementInstanceIncidents => Surface::NotSurfaced {
            reason: "element-instance-scoped incident subtree query; incidents surface inline in \
                     the simulation's debug state (and via searchIncidents), so the modeler has no \
                     need to scope them by element-instance subtree",
        },
        ReadQuery::SearchElementInstanceWaitStates => Surface::NotSurfaced {
            reason: "element-instance wait-state listing; the modeler reads wait/activation state \
                     from the debug snapshot/event stream, not this composite read-model query",
        },
        ReadQuery::SearchMessageSubscriptions => Surface::NotSurfaced {
            reason:
                "subscription inventory; the modeler correlates via correlateMessage and reads \
                     subscription state from the debug snapshot",
        },
        ReadQuery::SearchCorrelatedMessageSubscriptions => Surface::NotSurfaced {
            reason: "audit-oriented correlated-subscription listing; not needed in-browser",
        },
        ReadQuery::SearchProcessDefinitions => Surface::NotSurfaced {
            reason: "deployment catalogue listing; the modeler deploys and drives a single known \
                     definition rather than browsing the catalogue",
        },
        ReadQuery::GetProcessDefinitionXml => Surface::NotSurfaced {
            reason: "the modeler already holds the BPMN XML it deployed; no need to read it back",
        },
        ReadQuery::SearchDecisionInstances => Surface::NotSurfaced {
            reason: "DMN evaluation history; the in-browser test engine exercises BPMN execution \
                     only",
        },
        ReadQuery::GetDecisionInstance => Surface::NotSurfaced {
            reason: "single DMN evaluation lookup; the in-browser test engine exercises BPMN only",
        },
        ReadQuery::SearchDecisionDefinitions => Surface::NotSurfaced {
            reason: "DMN definition catalogue; the in-browser test engine exercises BPMN only",
        },
        ReadQuery::GetDecisionDefinitionXml => Surface::NotSurfaced {
            reason: "DMN definition XML; the in-browser test engine exercises BPMN only",
        },
        ReadQuery::SearchDecisionRequirements => Surface::NotSurfaced {
            reason: "DMN requirements-graph catalogue; the in-browser test engine exercises BPMN \
                     only",
        },
        ReadQuery::GetDecisionRequirementsXml => Surface::NotSurfaced {
            reason: "DMN requirements-graph XML; the in-browser test engine exercises BPMN only",
        },

        // ---- AgentInstance / AgentHistory reads (Camunda 8.10 parity). The two
        // search surfaces are surfaced through the read-model build so the wasm
        // read-model TestEngine can query the projected agent state, and so is
        // the single-key get (the shared `nanobpmn_search::get` lookup, #1898). ----
        ReadQuery::SearchAgentInstances => read_model_read("searchAgentInstances"),
        ReadQuery::SearchAgentHistory => read_model_read("searchAgentInstanceHistory"),
        ReadQuery::GetAgentInstance => read_model_read("getAgentInstance"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A representative surfaced + not-surfaced pair, to exercise `classify` and
    // pin the intent. The real guard is the exhaustiveness of the match above,
    // enforced by the wasm32 type-check in CI — this test just validates that the
    // classification wiring is sound.
    #[test]
    fn classifies_known_commands() {
        assert!(matches!(
            classify(&Command::ExpireJobs { now: 0 }),
            Surface::Surfaced { .. }
        ));
        assert!(matches!(
            classify(&Command::UpdateJobTimeout {
                lease_token: None,
                job_key: 0,
                timeout: 0,
            }),
            Surface::Surfaced { .. }
        ));
    }

    // Forms and generic resources are surfaced via their own JS deploy entry
    // points (deployForm/deployResource), so getFormByKey/getResourceByKey resolve in-browser (#815).
    #[test]
    fn deploy_forms_and_resources_are_surfaced() {
        assert!(matches!(
            classify(&Command::DeployForms(Vec::new())),
            Surface::Surfaced { .. }
        ));
        assert!(matches!(
            classify(&Command::DeployGenericResources(Vec::new())),
            Surface::Surfaced { .. }
        ));
    }

    // Read counterpart: a representative surfaced + not-surfaced pair over the
    // REST read surface. The real guard is the exhaustiveness of `classify_read`.
    // A read-model-backed read is only `Surfaced` in the `read-model` build,
    // where its getter is compiled; in the lean build it is `NotSurfaced`.
    #[test]
    fn classifies_known_reads() {
        #[cfg(feature = "read-model")]
        assert!(matches!(
            classify_read(&ReadQuery::GetFormByKey),
            Surface::Surfaced { .. }
        ));
        #[cfg(not(feature = "read-model"))]
        assert!(matches!(
            classify_read(&ReadQuery::GetFormByKey),
            Surface::NotSurfaced { .. }
        ));
        assert!(matches!(
            classify_read(&ReadQuery::SearchDecisionInstances),
            Surface::NotSurfaced { .. }
        ));
    }
}
