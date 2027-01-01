//! Resource-family appliers: decision/form/generic-resource deploys and decision evaluation.

use crate::event::Event;
use crate::state::types::*;

pub(super) fn apply_resource(state: &mut State, event: &Event) {
    match event {
        Event::DecisionRequirementsDeployed {
            decision_requirements_key,
            version,
            drg,
            ..
        } => {
            let deployed = DeployedDrg {
                key: *decision_requirements_key,
                version: *version,
                drg: drg.clone(),
            };
            // Tombstoned (#1954): archive, never resolve (order-independent).
            if state
                .deleted_resources
                .contains_key(decision_requirements_key)
            {
                state
                    .deleted_resource_archive
                    .drgs
                    .entry(*decision_requirements_key)
                    .or_insert(deployed);
                return;
            }
            // Retain every version by its unique key so a decision that
            // references an older DRG (see the DecisionDeployed arm) resolves.
            state
                .decision_requirements_versions
                .insert(*decision_requirements_key, deployed.clone());
            // Maintain the latest-by-id index; the `>=` guard keeps an
            // out-of-order durable copy from regressing the latest pointer.
            let is_latest = state
                .decision_requirements
                .get(&drg.id)
                .map(|existing| *version >= existing.version)
                .unwrap_or(true);
            if is_latest {
                state.decision_requirements.insert(drg.id.clone(), deployed);
            }
        }

        Event::DecisionDeployed {
            decision_requirements_key,
            decision_key,
            decision_id,
            decision_name,
            version,
            ..
        } => {
            if state
                .deleted_resources
                .contains_key(decision_requirements_key)
            {
                // Tombstoned DRG (#1954): archive the decision against the
                // archived graph, so the archive is delivery-order independent.
                if let Some(drg) = state
                    .deleted_resource_archive
                    .drgs
                    .get(decision_requirements_key)
                    .map(|d| d.drg.clone())
                {
                    state
                        .deleted_resource_archive
                        .decisions
                        .entry(*decision_key)
                        .or_insert(DeployedDecision {
                            key: *decision_key,
                            version: *version,
                            decision_requirements_key: *decision_requirements_key,
                            decision_id: decision_id.clone(),
                            decision_name: decision_name.clone(),
                            drg,
                        });
                }
                return;
            }
            // The DRG carrying this decision was applied by the preceding
            // DecisionRequirementsDeployed event; look it up by its exact key in
            // the version-retention map (the latest-by-id index may already point
            // at a newer DRG) to bind for eval.
            if let Some(drg) = state
                .decision_requirements_versions
                .get(decision_requirements_key)
                .map(|d| d.drg.clone())
            {
                let deployed = DeployedDecision {
                    key: *decision_key,
                    version: *version,
                    decision_requirements_key: *decision_requirements_key,
                    decision_id: decision_id.clone(),
                    decision_name: decision_name.clone(),
                    drg,
                };
                // Retain every version by its unique key so an EvaluateDecision
                // pinned to an older decision key still resolves.
                state
                    .decision_versions
                    .insert(*decision_key, deployed.clone());
                let is_latest = state
                    .decisions
                    .get(decision_id)
                    .map(|existing| *version >= existing.version)
                    .unwrap_or(true);
                if is_latest {
                    state.decisions.insert(decision_id.clone(), deployed);
                }
            }
        }

        Event::FormDeployed {
            deployment_key,
            form_key,
            version,
            form_id,
            resource_name,
            schema,
            version_tag,
        } => {
            let deployed = DeployedForm {
                key: *form_key,
                version: *version,
                form_id: form_id.clone(),
                resource_name: resource_name.clone(),
                schema: schema.clone(),
                deployment_key: *deployment_key,
                version_tag: version_tag.clone(),
            };
            // Tombstoned (#1954): archive, never resolve (order-independent).
            if state.deleted_resources.contains_key(form_key) {
                state
                    .deleted_resource_archive
                    .forms
                    .entry(*form_key)
                    .or_insert(deployed);
                return;
            }
            // Retain every version by its unique key so a form binding pinned to
            // a specific version resolves.
            state.form_versions.insert(*form_key, deployed.clone());
            let is_latest = state
                .forms
                .get(form_id)
                .map(|existing| *version >= existing.version)
                .unwrap_or(true);
            if is_latest {
                state.forms.insert(form_id.clone(), deployed);
            }
        }

        Event::GenericResourceDeployed {
            deployment_key,
            resource_key,
            version,
            resource_id,
            resource_name,
            content,
            version_tag,
        } => {
            let deployed = DeployedResource {
                key: *resource_key,
                version: *version,
                resource_id: resource_id.clone(),
                resource_name: resource_name.clone(),
                content: content.clone(),
                deployment_key: *deployment_key,
                version_tag: version_tag.clone(),
            };
            // Tombstoned (#1954): archive, never resolve (order-independent).
            if state.deleted_resources.contains_key(resource_key) {
                state
                    .deleted_resource_archive
                    .resources
                    .entry(*resource_key)
                    .or_insert(deployed);
                return;
            }
            // Retain every version by its unique key so a linked-resource binding
            // pinned to a specific version (or an older key) resolves.
            state
                .resource_versions
                .insert(*resource_key, deployed.clone());
            let is_latest = state
                .resources
                .get(resource_id)
                .map(|existing| *version >= existing.version)
                .unwrap_or(true);
            if is_latest {
                state.resources.insert(resource_id.clone(), deployed);
            }
        }

        Event::DecisionEvaluated {
            evaluated_at,
            evaluated_decisions,
            failure,
            ..
        } => {
            // The decision output is propagated to the instance via a separate
            // VariablesUpdated event, and the record is surfaced to the
            // exporter. The only core state is the usage ledger (#3278): every
            // decision of a successful evaluation (the root and its required
            // decisions) is one evaluated decision instance (Zeebe's EDI).
            if failure.is_none() {
                for _ in evaluated_decisions.iter() {
                    crate::state::usage::fold(
                        state,
                        Some(*evaluated_at),
                        crate::cluster_vars::DEFAULT_TENANT,
                        crate::state::usage::UsageRecord::DecisionInstance,
                    );
                }
            }
        }

        Event::DecisionInstanceDeleted { .. } => {
            // Audit/projection-only: the read model deletes the retracted decision
            // instance rows. No core engine state to mutate.
        }

        Event::ProcessInstanceHistoryDeleted { instance_key } => {
            // Event-sourced deletion (#1948): remove the ended tree — the root
            // plus every call-activity descendant still RESIDENT on this
            // replica — from engine state, so no snapshot carries it and a
            // reseed from engine state cannot resurrect it. Residency is
            // replica-local, so the tree is resolved here at apply (a local
            // state effect), never journaled. Idempotent for absent keys.
            let victims = state.resident_instance_tree(*instance_key);
            state.purge_instance_tree(&victims);
            // Not part of the purge: evicting an ended instance keeps them.
            state.ended_elements.delete_instances(&victims);
        }

        // Cluster variables (#1657): replicated configuration state, folded
        // from the log so every replica and every replay reads the same set.
        Event::ClusterVariableCreated {
            tenant_id,
            name,
            value,
            kind,
            metadata,
            revision,
            distributed,
        } => {
            let cv = &mut state.cluster_variables;
            cv.insert(
                tenant_id.as_deref(),
                name,
                value.clone(),
                *kind,
                metadata.clone(),
            );
            cv.record_revision(tenant_id.as_deref(), name, *revision, *distributed);
        }
        Event::ClusterVariableUpdated {
            tenant_id,
            name,
            value,
            metadata,
            // The kind is preserved by an update (it is fixed at creation);
            // the event carries it for the response/fan-out projection, but
            // the state fold leaves the stored kind untouched.
            kind: _,
            revision,
            distributed,
        } => {
            let cv = &mut state.cluster_variables;
            cv.update(tenant_id.as_deref(), name, value.clone(), metadata.clone());
            cv.record_revision(tenant_id.as_deref(), name, *revision, *distributed);
        }
        Event::ClusterVariableDeleted {
            tenant_id,
            name,
            revision,
            distributed,
        } => {
            // The revision outlives the record: it is the tombstone (#3606).
            let cv = &mut state.cluster_variables;
            cv.remove(tenant_id.as_deref(), name);
            cv.record_revision(tenant_id.as_deref(), name, *revision, *distributed);
        }
        // Global task listeners (#3277): replicated configuration folded from
        // the log, merged into every user task's listener chain.
        Event::GlobalTaskListenerCreated {
            listener,
            revision,
            distributed,
        }
        | Event::GlobalTaskListenerUpdated {
            listener,
            revision,
            distributed,
        } => {
            let gl = &mut state.global_task_listeners;
            gl.record_revision(&listener.id, *revision, *distributed);
            gl.upsert(listener.clone());
        }
        Event::GlobalTaskListenerDeleted {
            id,
            revision,
            distributed,
        } => {
            let gl = &mut state.global_task_listeners;
            gl.remove(id);
            gl.record_revision(id, *revision, *distributed);
        }
        Event::DistributionAcknowledged { target, revision } => match target {
            crate::event::DistributionTarget::ClusterVariable { tenant_id, name } => state
                .cluster_variables
                .acknowledge(tenant_id.as_deref(), name, *revision),
            crate::event::DistributionTarget::GlobalTaskListener { id } => {
                state.global_task_listeners.acknowledge(id, *revision)
            }
        },
        _ => unreachable!(),
    }
}

/// Applies [`Event::ResourceDeletionFenceChanged`] (#2279): installs or lifts
/// the cross-partition start fence of a resource deletion. Idempotent.
///
/// #2447: a fence carries its deletion attempt. A release lifts the held fence
/// only when it is the same attempt (or either side is legacy, attempt `0`),
/// and raises the released high-water mark, so a delayed fence copy of a
/// released attempt stays stale.
pub(super) fn apply_resource_deletion_fence(
    state: &mut State,
    resource_key: Key,
    fenced: bool,
    attempt: u64,
) {
    state.resource_deletion_fence_used = true;
    if fenced {
        state.deletion_fenced_resources.insert(resource_key);
        if attempt == 0 {
            state.deletion_fence_attempt.remove(&resource_key);
        } else {
            state.deletion_fence_attempt.insert(resource_key, attempt);
        }
    } else {
        let held = state.deletion_fence_held_attempt(resource_key);
        if crate::engine::resource_deletion::release_lifts(held, attempt) {
            state.deletion_fenced_resources.remove(&resource_key);
            state.deletion_fence_attempt.remove(&resource_key);
        }
        if attempt != 0 {
            let released = state
                .deletion_fence_released
                .entry(resource_key)
                .or_insert(0);
            if attempt > *released {
                *released = attempt;
            }
        }
    }
}

/// Applies [`Event::ResourceDeletionFenceReleasedThrough`] (#2447): lifts a
/// held fence of any attempt at or below `through` and raises the released
/// high-water mark. Idempotent and monotone.
pub(super) fn apply_resource_deletion_fence_through(
    state: &mut State,
    resource_key: Key,
    through: u64,
) {
    state.resource_deletion_fence_used = true;
    let held = state.deletion_fence_held_attempt(resource_key);
    if crate::engine::resource_deletion::release_through_lifts(held, through) {
        state.deletion_fenced_resources.remove(&resource_key);
        state.deletion_fence_attempt.remove(&resource_key);
    }
    if through != 0 {
        let released = state
            .deletion_fence_released
            .entry(resource_key)
            .or_insert(0);
        if through > *released {
            *released = through;
        }
    }
}

/// Applies [`Event::ResourceDeletionReleaseQueued`] (#2447): merges the owed
/// release into the deployment partition's outbox.
pub(super) fn apply_release_queued(
    state: &mut State,
    resource_key: Key,
    target: u64,
    through: u64,
    tombstone: bool,
) {
    let owed = state.deletion_release_owed(resource_key, target);
    let merged = crate::engine::resource_deletion::outbox_merge(owed, through, tombstone);
    state
        .deletion_release_outbox
        .entry(resource_key)
        .or_default()
        .insert(target, merged);
}

/// Applies [`Event::ResourceDeletionReleaseAcked`] (#2447): removes the
/// outbox entry the acknowledgement covers.
pub(super) fn apply_release_acked(
    state: &mut State,
    resource_key: Key,
    target: u64,
    through: u64,
    tombstone: bool,
) {
    let owed = state.deletion_release_owed(resource_key, target);
    if !crate::engine::resource_deletion::outbox_ack_clears(owed, through, tombstone) {
        return;
    }
    if let Some(targets) = state.deletion_release_outbox.get_mut(&resource_key) {
        targets.remove(&target);
        if targets.is_empty() {
            state.deletion_release_outbox.remove(&resource_key);
        }
    }
}

/// Applies [`Event::ResourceDeleted`] (#1954): removes the deleted version,
/// re-points the latest-by-id index at the highest remaining version, retracts
/// a process version's start subscriptions and timers, and records the
/// tombstone that keeps an out-of-order deploy copy from resurrecting it.
/// Idempotent: re-applying (replay, re-seed) finds nothing left to remove.
pub(super) fn apply_resource_deleted(state: &mut State, event: &Event) {
    let Event::ResourceDeleted {
        resource_key,
        kind,
        delete_history,
    } = event
    else {
        return;
    };
    let key = *resource_key;
    state.deleted_resources.insert(key, *kind);
    // The durable `deleteHistory` cleanup intent (#2280), for the kinds whose
    // history a deletion cleans up: process definitions (process instances)
    // and DRDs (decision instances, #2306). Sticky: a re-applied record
    // without the flag never clears it.
    if crate::engine::resource_deletion::records_cleanup_intent(*kind, *delete_history) {
        state.history_cleanup_intents.insert(key);
    }
    // The deletion completes the fence (#2279): the tombstone now refuses
    // new instances on its own.
    state.deletion_fenced_resources.remove(&key);
    state.deletion_fence_attempt.remove(&key);
    state.deletion_fence_released.remove(&key);
    // A draining deletion (#3209) is finalized by this very record.
    state.draining_resource_deletions.remove(&key);
    match kind {
        crate::engine::resource_deletion::DeletedResourceKind::Process => {
            let removed = remove_version(
                &mut state.process_versions,
                &mut state.processes,
                key,
                |d| d.key,
                |d| d.version,
                |d| d.definition.id.clone(),
            );
            if let Some(d) = removed {
                // Instances pinned to the removed version, and legacy
                // unpinned ones, now resolve by id: re-read their cached
                // cancel slots (#3583).
                let process_id = d.definition.id.clone();
                state.deleted_resource_archive.processes.insert(key, d);
                state.resync_cancel_slots_of_process(&process_id, key);
            }
            state.suspended_process_definitions.remove(&key);
            state.process_definition_suspension_revisions.remove(&key);
            state
                .start_timers
                .retain(|_, t| t.process_definition_key != key);
            state
                .message_start_subscriptions
                .retain(|_, s| s.process_definition_key != key);
        }
        crate::engine::resource_deletion::DeletedResourceKind::DecisionRequirements => {
            let removed = remove_version(
                &mut state.decision_requirements_versions,
                &mut state.decision_requirements,
                key,
                |d| d.key,
                |d| d.version,
                |d| d.drg.id.clone(),
            );
            if let Some(d) = removed {
                state.deleted_resource_archive.drgs.insert(key, d);
            }
            let decision_keys: Vec<Key> = state
                .decision_versions
                .values()
                .filter(|d| d.decision_requirements_key == key)
                .map(|d| d.key)
                .chain(
                    state
                        .decisions
                        .values()
                        .filter(|d| d.decision_requirements_key == key)
                        .map(|d| d.key),
                )
                .collect();
            for decision_key in decision_keys {
                let removed = remove_version(
                    &mut state.decision_versions,
                    &mut state.decisions,
                    decision_key,
                    |d| d.key,
                    |d| d.version,
                    |d| d.decision_id.clone(),
                );
                if let Some(d) = removed {
                    state
                        .deleted_resource_archive
                        .decisions
                        .insert(decision_key, d);
                }
            }
        }
        crate::engine::resource_deletion::DeletedResourceKind::Form => {
            let removed = remove_version(
                &mut state.form_versions,
                &mut state.forms,
                key,
                |f| f.key,
                |f| f.version,
                |f| f.form_id.clone(),
            );
            if let Some(f) = removed {
                state.deleted_resource_archive.forms.insert(key, f);
            }
        }
        crate::engine::resource_deletion::DeletedResourceKind::Resource => {
            let removed = remove_version(
                &mut state.resource_versions,
                &mut state.resources,
                key,
                |r| r.key,
                |r| r.version,
                |r| r.resource_id.clone(),
            );
            if let Some(r) = removed {
                state.deleted_resource_archive.resources.insert(key, r);
            }
        }
    }
}

/// Removes version `key` from a `(versions-by-key, latest-by-id)` index pair
/// and, when it was the latest of its id, re-points the latest entry at the
/// highest remaining version (the pure [`crate::engine::resource_deletion::successor_latest`] kernel) or drops
/// it when none remains.
///
/// Returns the removed version (from `versions`, or from the latest index for
/// a pre-retention snapshot), for the deletion archive.
fn remove_version<T: Clone>(
    versions: &mut crate::shared_map::SharedMap<Key, T>,
    latest: &mut crate::shared_map::SharedMap<String, T>,
    key: Key,
    key_of: impl Fn(&T) -> Key,
    version_of: impl Fn(&T) -> i32,
    id_of: impl Fn(&T) -> String,
) -> Option<T> {
    let mut removed = versions.remove(&key);
    if removed.is_none() {
        removed = latest.values().find(|v| key_of(v) == key).cloned();
    }
    // The id: from the removed version, or (pre-retention snapshots, whose
    // `*_versions` is empty) from the latest entry carrying the key.
    let id = id_of(removed.as_ref()?);
    if latest.get(&id).map(&key_of) != Some(key) {
        return removed;
    }
    // Gather the remaining versions of the id (the deleted one is already
    // gone from `versions`, so no index is excluded) and let the kernel pick.
    let candidates: Vec<&T> = versions.values().filter(|v| id_of(v) == id).collect();
    let numbers: Vec<i32> = candidates.iter().map(|v| version_of(v)).collect();
    match crate::engine::resource_deletion::successor_latest(&numbers, usize::MAX)
        .and_then(|i| candidates.get(i))
    {
        Some(next) => {
            let next = (*next).clone();
            latest.insert(id, next);
        }
        None => {
            latest.remove(&id);
        }
    }
    removed
}
