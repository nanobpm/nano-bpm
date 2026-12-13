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
//! entry of that list, and a test there pins that it does.

use crate::model::{ElementKind, ProcessDefinition};

/// Every capability [`element_kind_capability`] can return: the single
/// source of truth the cluster handshake advertises for model shapes.
/// Empty while every shape is part of the released baseline (v0.21.0).
pub const MODEL_CAPABILITIES: &[&str] = &[];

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
            if !out.contains(&cap) {
                out.push(cap);
            }
        }
    }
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
        _ => {}
    }
}

impl crate::Command {
    /// The model-shape capabilities a peer must advertise to decode this
    /// command (#2750): those of every process definition it carries,
    /// whether deployed directly or installed (top-level or nested in a
    /// staged batch). A record fragment is never classified from its bytes;
    /// a fragmented definition is only ever cut from a deployment that
    /// deployment admission already gated on the same capabilities.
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
            crate::Command::InstallDeployment { events, .. } => {
                for e in events {
                    collect_event_capabilities(e, capability_of, &mut out);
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

    #[test]
    fn every_released_shape_needs_no_capability() {
        assert!(MODEL_CAPABILITIES.is_empty());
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
}
