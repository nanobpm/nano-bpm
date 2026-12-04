//! Deployment-resource metadata resolution (#2244).
//!
//! A deploy response reports the `(key, version)` of every *requested*
//! resource — including an idempotent redeploy, which emits no event and so
//! must be read back from state. That read MUST observe exactly the state the
//! deployment's own apply produced: under Raft (#2224) a post-apply read of
//! partition 0 issued after the proposal returns can interleave with a
//! concurrent redeploy (e.g. on a new leader after a failover) and mix metadata
//! across deployments. So the resolution is computed INSIDE the apply of the
//! `DeployBundle` command — atomically with it — and returned with the
//! proposal's result ([`crate::raft::ReplicatedItem::deployment`]). The local
//! (non-Raft) deploy path calls the same [`resolve_deployment`] inside its own
//! apply closure, so both modes share one canonical implementation.

use nanobpmn_engine_core::{Command, DeploymentBundle, State};
use serde::{Deserialize, Serialize};

/// The resource ids a deployment requested, captured from its command before
/// the command is consumed by the apply.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeploymentRequestIds {
    pub processes: Vec<String>,
    pub drgs: Vec<String>,
    pub forms: Vec<String>,
    pub resources: Vec<String>,
}

impl DeploymentRequestIds {
    /// The requested ids of `bundle`.
    pub fn of_bundle(bundle: &DeploymentBundle) -> Self {
        Self {
            processes: bundle.processes.iter().map(|p| p.id.clone()).collect(),
            drgs: bundle.decisions.iter().map(|d| d.id.clone()).collect(),
            forms: bundle.forms.iter().map(|f| f.id.clone()).collect(),
            resources: bundle
                .resources
                .iter()
                .map(|r| r.resource_id.clone())
                .collect(),
        }
    }

    /// The requested ids of `command` when it is a deployment, else `None`.
    pub fn of_command(command: &Command) -> Option<Self> {
        match command {
            Command::DeployBundle(bundle) => Some(Self::of_bundle(bundle)),
            _ => None,
        }
    }
}

/// The resolved metadata of every requested resource, read from the state the
/// deployment's own apply produced.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentResolution {
    /// `(process_id, key, version)`.
    pub processes: Vec<(String, u64, i32)>,
    /// `(drg_id, name, key, version)`.
    pub drgs: Vec<(String, String, u64, i32)>,
    /// `(decision_id, name, key, version, drg_id, drg_key)`.
    pub decisions: Vec<(String, String, u64, i32, String, u64)>,
    /// `(form_id, key, version, resource_name)`.
    pub forms: Vec<(String, u64, i32, String)>,
    /// `(resource_id, key, version, resource_name)`.
    pub resources: Vec<(String, u64, i32, String)>,
}

/// Resolves every requested resource of `ids` against `state`. Call it on the
/// state immediately after the deployment's apply, in the same engine turn.
pub fn resolve_deployment(state: &State, ids: &DeploymentRequestIds) -> DeploymentResolution {
    let processes = ids
        .processes
        .iter()
        .filter_map(|id| {
            state
                .processes
                .get(id)
                .map(|d| (id.clone(), d.key, d.version))
        })
        .collect();
    let drgs = ids
        .drgs
        .iter()
        .filter_map(|id| {
            state
                .decision_requirements
                .get(id)
                .map(|d| (id.clone(), d.drg.name.clone(), d.key, d.version))
        })
        .collect();
    let mut decisions = Vec::new();
    for drg in ids
        .drgs
        .iter()
        .filter_map(|id| state.decision_requirements.get(id))
    {
        for d in &drg.drg.decisions {
            if let Some(dep) = state.decisions.get(&d.id) {
                decisions.push((
                    dep.decision_id.clone(),
                    dep.decision_name.clone(),
                    dep.key,
                    dep.version,
                    drg.drg.id.clone(),
                    drg.key,
                ));
            }
        }
    }
    let forms = ids
        .forms
        .iter()
        .filter_map(|id| {
            state
                .forms
                .get(id)
                .map(|f| (id.clone(), f.key, f.version, f.resource_name.clone()))
        })
        .collect();
    let resources = ids
        .resources
        .iter()
        .filter_map(|id| {
            state
                .resources
                .get(id)
                .map(|r| (id.clone(), r.key, r.version, r.resource_name.clone()))
        })
        .collect();
    DeploymentResolution {
        processes,
        drgs,
        decisions,
        forms,
        resources,
    }
}
