//! Model-shape cluster capabilities (#2750).
//!
//! A deployment carries persisted model shapes ([`ElementKind`] variants
//! inside a [`ProcessDefinition`]) to every replica. During a rolling
//! upgrade an older replica cannot deserialize a shape that its release
//! predates, which stalls follower replication. Rather than adding a
//! hand-written feature flag per element, every [`ElementKind`] variant
//! declares, in ONE exhaustive match ([`element_kind_capability`]), the
//! cluster capability that introduced it (`None` = part of the released
//! baseline). The set a definition, command or install needs is DERIVED
//! from that table, and the server requires it both at deployment
//! admission and on the replication transport (`required_features_for`).
//!
//! **Adding an `ElementKind` variant:** the match below will not compile
//! until you classify it. A variant that is not yet in a released build
//! must return a new capability string (`"model-<element>-v1"`) that is
//! also listed in [`MODEL_CAPABILITIES`]; the server advertises every
//! entry of that list, and a test there pins that it does. It also needs a
//! cluster version (`model_capability_cluster_version` in `nano-server-raft`,
//! #4730), so an older binary refuses the log entry on reload.
//!
//! **Adding a gated FIELD** instead of a variant: older releases ignore an
//! unknown field, so also persist it where they fail to decode, as
//! `AdHocSubProcessDef::compensation` is (#4730). The same holds for a gated
//! SHAPE made of released variants, as [`NESTED_ADHOC_SUBPROCESS_CAPABILITY`]
//! (#4814) and [`ADHOC_EVENT_SUBPROCESS_CAPABILITY`] (#4717) are. The journal
//! and snapshots carry no cluster version.
//!
//! **Audit of the pre-registry additions (#3014).** Error end events
//! (`ErrorEndEvent`) and event sub-processes (`EventSubProcess`) shipped in
//! v0.0.28 and `activityRef` compensation (`CompensationActivityThrowEvent`)
//! in v0.20.0: all predate the v0.21.0 supported floor, so every supported
//! peer decodes them and they stay in the baseline with no gate. Receive
//! tasks (#2751) are the first gated shape; their per-element predicates
//! (`carries_receive_task`) are derived from this table, not hand-matched.

use crate::model::{AdHocSubProcessDef, ElementKind, ProcessDefinition};

/// Every capability [`element_kind_capability`] can return: the single
/// source of truth the cluster handshake advertises for model shapes.
pub const MODEL_CAPABILITIES: &[&str] = &[
    RECEIVE_TASK_CAPABILITY,
    JOB_PRIORITY_CAPABILITY,
    ADHOC_COMPENSATION_CAPABILITY,
    ADHOC_EVENT_SUBPROCESS_CAPABILITY,
    NESTED_ADHOC_SUBPROCESS_CAPABILITY,
    NESTED_ADHOC_END_LISTENERS_CAPABILITY,
];

/// The capability a peer must advertise to decode `ElementKind::ReceiveTask`
/// (#2751). The cluster handshake's `FEATURE_RECEIVE_TASK` is defined as this
/// constant, so the dedicated feature and the model-shape table share one
/// name: install fragments are stamped with it like any model shape, and the
/// sticky fragment latch keeps it required after a fragment-only recovery.
pub const RECEIVE_TASK_CAPABILITY: &str = "receive-task-v1";

/// Camunda job priority (#4663): a peer must advertise it to decode the job
/// priority of an ad-hoc tool, and to apply a priority update. Once every
/// member of a partition does, the generic activation latch turns on Camunda's
/// resolution (an undeclared priority is 0, an out-of-range one an incident).
pub const JOB_PRIORITY_CAPABILITY: &str = "job-priority-v1";

/// An ad-hoc sub-process that takes part in compensation (#633,
/// [`crate::model::AdHocSubProcessDef::compensation`]): an older peer can
/// neither decode its compensation-throw tool nor replay its execution paths.
pub const ADHOC_COMPENSATION_CAPABILITY: &str = "adhoc-compensation-v1";

/// An event sub-process directly inside an ad-hoc sub-process (#4717): an older
/// peer never arms it and would complete the container around it.
pub const ADHOC_EVENT_SUBPROCESS_CAPABILITY: &str = "adhoc-event-subprocess-v1";

/// An embedded sub-process tool of a *nested* ad-hoc container (#4729): an
/// older peer decodes the shape but takes the tool's flow scope to be the outer
/// container, so it would plan a modification or migration of it differently.
pub const NESTED_ADHOC_SUBPROCESS_CAPABILITY: &str = "adhoc-nested-subprocess-v1";

/// `end` execution listeners on a *nested* ad-hoc container (#4862): an older
/// peer completes the container without running them.
pub const NESTED_ADHOC_END_LISTENERS_CAPABILITY: &str = "adhoc-nested-end-listeners-v1";

/// The requirement a model capability this build does not know resolves to
/// ([`resolve_model_capability`]). No peer ever advertises it, so a record
/// stamped with a capability newer than this build fails closed: it is never
/// replicated or snapshot-shipped to anyone rather than to everyone.
pub const MODEL_CAPABILITY_UNKNOWN: &str = "model-capability-unknown";

/// The `'static` requirement for a capability name persisted as text (a
/// record fragment's stamp, #2750): the matching [`MODEL_CAPABILITIES`]
/// entry, or [`MODEL_CAPABILITY_UNKNOWN`] (fail closed) for any other name.
pub fn resolve_model_capability(name: &str) -> &'static str {
    for cap in MODEL_CAPABILITIES {
        if *cap == name {
            return cap;
        }
    }
    MODEL_CAPABILITY_UNKNOWN
}

fn push_unique(out: &mut Vec<&'static str>, cap: &'static str) {
    if !out.contains(&cap) {
        out.push(cap);
    }
}

/// The cluster capability a peer must advertise to decode `kind`, or
/// `None` when the shape is part of the released baseline every supported
/// peer decodes. Exhaustive by design: a new variant must be classified.
pub fn element_kind_capability(kind: &ElementKind) -> Option<&'static str> {
    match kind {
        // Released baseline (all shipped in v0.21.0 or earlier).
        ElementKind::StartEvent
        | ElementKind::EndEvent
        | ElementKind::TerminateEndEvent
        | ElementKind::ErrorEndEvent { .. }
        | ElementKind::ServiceTask { .. }
        | ElementKind::BusinessRuleTask { .. }
        | ElementKind::UserTask(_)
        | ElementKind::ExclusiveGateway
        | ElementKind::ParallelGateway
        | ElementKind::InclusiveGateway
        | ElementKind::EventBasedGateway
        | ElementKind::ErrorBoundaryEvent { .. }
        | ElementKind::TimerIntermediateCatchEvent { .. }
        | ElementKind::TimerBoundaryEvent { .. }
        | ElementKind::MessageIntermediateCatchEvent { .. }
        | ElementKind::MessageBoundaryEvent { .. }
        | ElementKind::MessageStartEvent { .. }
        | ElementKind::TimerStartEvent { .. }
        | ElementKind::ConditionalStartEvent { .. }
        | ElementKind::SubProcess { .. }
        | ElementKind::EventSubProcess { .. }
        | ElementKind::EscalationThrowEvent { .. }
        | ElementKind::EscalationBoundaryEvent { .. }
        | ElementKind::IntermediateThrowEvent
        | ElementKind::LinkIntermediateThrowEvent { .. }
        | ElementKind::LinkIntermediateCatchEvent { .. }
        | ElementKind::Task
        | ElementKind::ScriptTask { .. }
        | ElementKind::CallActivity { .. }
        | ElementKind::SignalIntermediateCatchEvent { .. }
        | ElementKind::SignalBoundaryEvent { .. }
        | ElementKind::ConditionalIntermediateCatchEvent { .. }
        | ElementKind::ConditionalBoundaryEvent { .. }
        | ElementKind::CompensationBoundaryEvent { .. }
        | ElementKind::CompensationThrowEvent
        | ElementKind::CompensationActivityThrowEvent { .. }
        | ElementKind::AgentTask { .. } => None,
        // #2751: the same name as the cluster feature `FEATURE_RECEIVE_TASK`,
        // so every install fragment of a receive-task record is stamped.
        ElementKind::ReceiveTask { .. } => Some(RECEIVE_TASK_CAPABILITY),
    }
}

/// A function classifying an [`ElementKind`] into the capability it needs.
/// Production uses [`element_kind_capability`]; tests substitute a mapping
/// that models a not-yet-released shape.
pub type CapabilityOf = fn(&ElementKind) -> Option<&'static str>;

/// Adds every capability `def`'s elements need (per `capability_of`) to
/// `out`, without duplicates.
pub fn collect_definition_capabilities(
    def: &ProcessDefinition,
    capability_of: CapabilityOf,
    out: &mut Vec<&'static str>,
) {
    for element in def.elements.values() {
        if let Some(cap) = capability_of(&element.kind) {
            push_unique(out, cap);
        }
    }
    for container in &def.adhoc {
        for cap in adhoc_container_capabilities(def, container) {
            push_unique(out, cap);
        }
    }
}

/// The capabilities the shape of one ad-hoc `container` of `def` needs. Empty =
/// released baseline: an older peer may hold it, so a command on it must be
/// decided as that peer decides it, or behind a replicated marker.
pub(crate) fn adhoc_container_capabilities(
    def: &ProcessDefinition,
    container: &AdHocSubProcessDef,
) -> impl Iterator<Item = &'static str> {
    [
        (container.has_prioritized_tool(), JOB_PRIORITY_CAPABILITY),
        (container.compensation, ADHOC_COMPENSATION_CAPABILITY),
        (
            def.hosts_event_subprocess(&container.container_id),
            ADHOC_EVENT_SUBPROCESS_CAPABILITY,
        ),
        (
            def.has_nested_subprocess_tool(container),
            NESTED_ADHOC_SUBPROCESS_CAPABILITY,
        ),
        (
            !container.end_listeners.is_empty(),
            NESTED_ADHOC_END_LISTENERS_CAPABILITY,
        ),
    ]
    .into_iter()
    .filter_map(|(needed, cap)| needed.then_some(cap))
}

/// The capabilities every definition in `defs` needs, in first-seen order.
pub fn definitions_capabilities<'a>(
    defs: impl IntoIterator<Item = &'a ProcessDefinition>,
    capability_of: CapabilityOf,
) -> Vec<&'static str> {
    let mut out = Vec::new();
    for def in defs {
        collect_definition_capabilities(def, capability_of, &mut out);
    }
    out
}

impl ProcessDefinition {
    /// The model-shape capabilities a peer must advertise to decode this
    /// definition (#2750).
    pub fn required_model_capabilities(&self) -> Vec<&'static str> {
        definitions_capabilities([self], element_kind_capability)
    }
}

/// The capabilities one deployment record needs (#2750): those of the
/// process definition it carries, directly or nested in a staged batch, plus
/// the stamp of a staged record fragment. The single classification of an
/// install record, shared by the transport, the fragmenter (which stamps
/// every fragment from the typed record) and the engine's retained-state
/// requirement.
pub fn event_model_capabilities(
    event: &crate::Event,
    capability_of: CapabilityOf,
) -> Vec<&'static str> {
    let mut out = Vec::new();
    collect_event_capabilities(event, capability_of, &mut out);
    out
}

fn collect_event_capabilities(
    event: &crate::Event,
    capability_of: CapabilityOf,
    out: &mut Vec<&'static str>,
) {
    match event {
        crate::Event::ProcessDeployed { process, .. } => {
            collect_definition_capabilities(process, capability_of, out)
        }
        crate::Event::DeploymentInstallStaged { records, .. } => {
            for r in records {
                collect_event_capabilities(r, capability_of, out);
            }
        }
        crate::Event::DeploymentInstallFragmentStaged {
            model_capabilities, ..
        } => {
            for name in model_capabilities {
                push_unique(out, resolve_model_capability(name));
            }
        }
        _ => {}
    }
}

impl crate::Command {
    /// The model-shape capabilities a peer must advertise to decode this
    /// command (#2750): those of every process definition it carries,
    /// whether deployed directly or installed (top-level or nested in a
    /// staged batch), plus the stamp a record fragment carries. A fragment is
    /// never classified from its bytes (an arbitrary JSON slice): the
    /// fragmenter stamps EVERY slice with its typed record's capabilities,
    /// so a fragment-only batch is gated like the whole record.
    pub fn required_model_capabilities_with(
        &self,
        capability_of: CapabilityOf,
    ) -> Vec<&'static str> {
        let mut out = Vec::new();
        match self {
            crate::Command::DeployProcess(def) => {
                collect_definition_capabilities(def, capability_of, &mut out)
            }
            crate::Command::DeployResources(defs) => {
                for def in defs {
                    collect_definition_capabilities(def, capability_of, &mut out);
                }
            }
            crate::Command::DeployBundle(bundle) => {
                for def in &bundle.processes {
                    collect_definition_capabilities(def, capability_of, &mut out);
                }
            }
            crate::Command::InstallDeployment {
                events, fragment, ..
            } => {
                for e in events {
                    collect_event_capabilities(e, capability_of, &mut out);
                }
                if let Some(f) = fragment {
                    for name in &f.model_capabilities {
                        push_unique(&mut out, resolve_model_capability(name));
                    }
                }
            }
            _ => {}
        }
        out
    }

    /// [`Self::required_model_capabilities_with`] under the production
    /// table, [`element_kind_capability`].
    pub fn required_model_capabilities(&self) -> Vec<&'static str> {
        self.required_model_capabilities_with(element_kind_capability)
    }
}

impl crate::state::State {
    /// Latches `record`'s model-shape capabilities (production table) into
    /// the sticky [`crate::state::State::model_capabilities_ever_used`].
    pub(crate) fn latch_model_capabilities(&mut self, record: &crate::Event) {
        for cap in event_model_capabilities(record, element_kind_capability) {
            if !self.model_capabilities_ever_used.contains(cap) {
                self.model_capabilities_ever_used.insert(cap.to_string());
            }
        }
    }

    /// The production requirement of the retained state, read from the
    /// sticky latch: O(latched capabilities), never a scan of the retained
    /// definitions, so it is cheap enough for every Raft tick.
    pub fn latched_model_capabilities(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        for name in &self.model_capabilities_ever_used {
            push_unique(&mut out, resolve_model_capability(name));
        }
        out
    }

    /// The model-shape capabilities this partition's RETAINED state needs
    /// (#2750): every definition a snapshot carries (latest, retained
    /// versions and the deleted-resource archive), every staged install
    /// record, and the sticky stamps of staged record fragments. The server
    /// requires them of peers before Raft starts and after a snapshot
    /// install, so a compacted deployment entry never lets a snapshot with
    /// a new shape ship to an older peer.
    pub fn required_model_capabilities_with(
        &self,
        capability_of: CapabilityOf,
    ) -> Vec<&'static str> {
        let mut out = Vec::new();
        let defs = self
            .processes
            .values()
            .chain(self.process_versions.values())
            .chain(self.deleted_resource_archive.processes.values());
        for deployed in defs {
            collect_definition_capabilities(&deployed.definition, capability_of, &mut out);
        }
        for record in &self.staged_deployment_install {
            collect_event_capabilities(record, capability_of, &mut out);
        }
        for name in &self.model_capabilities_ever_used {
            push_unique(&mut out, resolve_model_capability(name));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, DeploymentBundle, Event, ProcessBuilder};

    /// Models a not-yet-released shape (an abstract task).
    fn fake(kind: &ElementKind) -> Option<&'static str> {
        match kind {
            ElementKind::Task => Some("model-test-v1"),
            _ => None,
        }
    }

    fn def(new_shape: bool) -> ProcessDefinition {
        let b = ProcessBuilder::new("p").start_event("s");
        let b = if new_shape {
            b.task("a")
        } else {
            b.exclusive_gateway("a")
        };
        b.end_event("e")
            .connect("s", "a")
            .connect("a", "e")
            .build()
            .unwrap()
    }

    /// #3014: the receive-task predicate behind the cluster-version stamp,
    /// the latch and admission is derived from the registry: it holds
    /// exactly when the registry requires `receive-task-v1`.
    #[test]
    fn receive_task_predicate_is_derived_from_the_registry() {
        let rt = ProcessBuilder::new("p")
            .start_event("s")
            .receive_task("r", "m", "=k")
            .end_event("e")
            .connect("s", "r")
            .connect("r", "e")
            .build()
            .unwrap();
        assert!(rt.carries_receive_task());
        for d in [rt, def(true), def(false)] {
            assert_eq!(
                d.carries_receive_task(),
                d.required_model_capabilities()
                    .contains(&RECEIVE_TASK_CAPABILITY)
            );
        }
    }

    /// #3014: every capability the registry can return is a distinct,
    /// resolvable entry of `MODEL_CAPABILITIES`.
    #[test]
    fn every_model_capability_resolves_to_itself() {
        for (i, cap) in MODEL_CAPABILITIES.iter().enumerate() {
            assert_eq!(resolve_model_capability(cap), *cap);
            assert!(!MODEL_CAPABILITIES[..i].contains(cap), "duplicate {cap}");
        }
    }

    #[test]
    fn every_released_shape_needs_no_capability() {
        assert_eq!(
            MODEL_CAPABILITIES,
            &[
                RECEIVE_TASK_CAPABILITY,
                JOB_PRIORITY_CAPABILITY,
                ADHOC_COMPENSATION_CAPABILITY,
                ADHOC_EVENT_SUBPROCESS_CAPABILITY,
                NESTED_ADHOC_SUBPROCESS_CAPABILITY,
                NESTED_ADHOC_END_LISTENERS_CAPABILITY
            ]
        );
        assert!(def(true).required_model_capabilities().is_empty());
        assert!(def(false).required_model_capabilities().is_empty());
    }

    #[test]
    fn every_deploy_and_install_shape_carries_the_definition_capabilities() {
        let new = def(true);
        let installed = Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 2,
            version: 1,
            process: new.clone(),
        };
        let install = |events| Command::InstallDeployment {
            events,
            stage: Default::default(),
            fragment: None,
        };
        for command in [
            Command::DeployProcess(new.clone()),
            Command::DeployResources(vec![def(false), new.clone()]),
            Command::DeployBundle(DeploymentBundle {
                processes: vec![new.clone(), new.clone()],
                ..Default::default()
            }),
            install(vec![installed.clone()]),
            install(vec![Event::DeploymentInstallStaged {
                records: vec![installed.clone()],
                unit: 1,
                seq: 0,
                marked: true,
            }]),
        ] {
            assert_eq!(
                command.required_model_capabilities_with(fake),
                vec!["model-test-v1"],
                "{command:?}"
            );
        }
        for command in [
            Command::DeployProcess(def(false)),
            install(vec![]),
            Command::SetLenientCompletion { lenient: true },
        ] {
            assert!(command.required_model_capabilities_with(fake).is_empty());
        }
    }

    fn fragment_event(caps: &[&str]) -> Event {
        Event::DeploymentInstallFragmentStaged {
            unit: 1,
            seq: 0,
            bytes: "{".to_string(),
            identity: false,
            model_capabilities: caps.iter().map(|c| c.to_string()).collect(),
            revision: false,
        }
    }

    /// r4903612036: a fragment-only install batch (empty `events`) is gated
    /// by the stamp every slice carries, never by its bytes; a stamp this
    /// build does not know fails closed.
    #[test]
    fn a_fragment_only_install_carries_its_record_capabilities() {
        let frag = |caps: Vec<String>| Command::InstallDeployment {
            events: Vec::new(),
            stage: Default::default(),
            fragment: Some(crate::InstallFragment {
                bytes: "{".to_string(),
                last: false,
                identity: false,
                model_capabilities: caps,
                revision: false,
            }),
        };
        assert!(frag(Vec::new()).required_model_capabilities().is_empty());
        assert_eq!(
            frag(vec!["model-test-v1".to_string()]).required_model_capabilities(),
            vec![MODEL_CAPABILITY_UNKNOWN]
        );
        assert_eq!(
            event_model_capabilities(&fragment_event(&["model-test-v1"]), fake),
            vec![MODEL_CAPABILITY_UNKNOWN]
        );
        assert!(!MODEL_CAPABILITIES.contains(&MODEL_CAPABILITY_UNKNOWN));
    }

    /// r4903612066: the retained state (what a snapshot ships) carries the
    /// requirement of every definition it holds and every staged record or
    /// fragment, after the deploying log entry is compacted away and across
    /// a snapshot round trip.
    #[test]
    fn retained_state_requires_the_capabilities_it_holds() {
        let deployed = |new_shape| Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 2,
            version: 1,
            process: def(new_shape),
        };
        let mut state = crate::state::State::default();
        crate::state::apply(&mut state, &deployed(false));
        assert!(state.required_model_capabilities_with(fake).is_empty());
        crate::state::apply(&mut state, &deployed(true));
        assert_eq!(
            state.required_model_capabilities_with(fake),
            vec!["model-test-v1"]
        );

        let mut staged = crate::state::State::default();
        crate::state::apply(
            &mut staged,
            &Event::DeploymentInstallStaged {
                records: vec![deployed(true)],
                unit: 1,
                seq: 0,
                marked: true,
            },
        );
        assert_eq!(
            staged.required_model_capabilities_with(fake),
            vec!["model-test-v1"]
        );

        let mut fragmented = crate::state::State::default();
        crate::state::apply(&mut fragmented, &fragment_event(&["model-test-v1"]));
        assert_eq!(
            fragmented.required_model_capabilities_with(fake),
            vec![MODEL_CAPABILITY_UNKNOWN]
        );

        #[cfg(feature = "serde")]
        for s in [&state, &staged, &fragmented] {
            let json = serde_json::to_string(s).unwrap();
            let restored: crate::state::State = serde_json::from_str(&json).unwrap();
            assert_eq!(
                restored.required_model_capabilities_with(fake),
                s.required_model_capabilities_with(fake)
            );
            assert!(!restored.required_model_capabilities_with(fake).is_empty());
        }
    }

    /// r4903764533 / r4903764576: the production requirement is the sticky
    /// latch, so a whole staged record keeps its requirement after a
    /// replacement unit (or a clear) empties the buffer, across a snapshot
    /// round trip — and the latch always covers the full retained-state scan.
    #[test]
    fn the_latch_survives_a_cleared_buffer_and_covers_the_scan() {
        let stamped = Event::DeploymentInstallStaged {
            records: vec![fragment_event(&["model-test-v1"])],
            unit: 1,
            seq: 0,
            marked: true,
        };
        let mut state = crate::state::State::default();
        crate::state::apply(&mut state, &stamped);
        assert_eq!(
            state.latched_model_capabilities(),
            vec![MODEL_CAPABILITY_UNKNOWN]
        );
        crate::state::apply(&mut state, &Event::DeploymentInstallStagingCleared {});
        assert!(state.staged_deployment_install.is_empty());
        assert_eq!(
            state.latched_model_capabilities(),
            vec![MODEL_CAPABILITY_UNKNOWN]
        );
        #[cfg(feature = "serde")]
        {
            let json = serde_json::to_string(&state).unwrap();
            let restored: crate::state::State = serde_json::from_str(&json).unwrap();
            assert_eq!(
                restored.latched_model_capabilities(),
                vec![MODEL_CAPABILITY_UNKNOWN]
            );
        }

        // Equivalence: the latch is a superset of the full scan.
        let mut s2 = crate::state::State::default();
        for e in [
            Event::ProcessDeployed {
                deployment_key: 1,
                process_definition_key: 2,
                version: 1,
                process: def(true),
            },
            stamped.clone(),
            fragment_event(&["model-x"]),
        ] {
            crate::state::apply(&mut s2, &e);
            let latched = s2.latched_model_capabilities();
            for cap in s2.required_model_capabilities_with(element_kind_capability) {
                assert!(latched.contains(&cap), "{cap}");
            }
        }
    }

    /// r4906311469: a receive-task record is classified by the production
    /// table, so every install fragment of it is stamped, and a replica that
    /// only ever staged its fragments (fragment-only recovery, the whole
    /// record never applied) still requires the receive-task capability.
    #[test]
    fn receive_task_install_fragments_carry_and_latch_the_capability() {
        let rt = ProcessBuilder::new("p")
            .start_event("s")
            .receive_task("r", "M", "=k")
            .end_event("e")
            .connect("s", "r")
            .connect("r", "e")
            .build()
            .unwrap();
        assert_eq!(
            rt.required_model_capabilities(),
            vec![RECEIVE_TASK_CAPABILITY]
        );
        let record = Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 2,
            version: 1,
            process: rt,
        };
        let stamp: Vec<&str> = event_model_capabilities(&record, element_kind_capability);
        assert_eq!(stamp, vec![RECEIVE_TASK_CAPABILITY]);
        assert_eq!(resolve_model_capability(stamp[0]), RECEIVE_TASK_CAPABILITY);

        let mut state = crate::state::State::default();
        crate::state::apply(&mut state, &fragment_event(&stamp));
        assert_eq!(
            state.latched_model_capabilities(),
            vec![RECEIVE_TASK_CAPABILITY]
        );
        #[cfg(feature = "serde")]
        {
            let json = serde_json::to_string(&state).unwrap();
            let restored: crate::state::State = serde_json::from_str(&json).unwrap();
            assert_eq!(
                restored.latched_model_capabilities(),
                vec![RECEIVE_TASK_CAPABILITY]
            );
        }
    }
}
