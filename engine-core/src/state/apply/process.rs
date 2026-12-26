//! Deploy-family appliers: deployment + process-definition records.

use crate::event::Event;
use crate::state::types::*;

pub(super) fn apply_process(state: &mut State, event: &Event) {
    match event {
        Event::DeploymentCreated { .. } => {
            // No-op today. The event exists so every deploy has a persisted
            // deployment key (issue #47, Option B) — the key counter is
            // advanced via mint_key() at emit time, and replay derives it
            // from the max key in the log, so simply having the event in
            // the journal is enough. Applier promotion to record deployment
            // metadata (resource keys, timestamp, audit hooks) is Option A.
        }

        Event::ProcessDeployed {
            deployment_key,
            process_definition_key,
            version,
            process,
            ..
        } => {
            // #2750: latch the definition's model-shape requirement.
            state.latch_model_capabilities(event);
            let mut definition = process.clone();
            definition.normalize_legacy_agent_tasks();
            let deployed = DeployedProcess {
                key: *process_definition_key,
                version: *version,
                deployment_key: *deployment_key,
                definition,
            };
            // A deleted version (#1954) never comes back from an out-of-order
            // durable copy or a re-seed — but it is archived, so a replica
            // that saw the deletion BEFORE the deployment holds the same
            // deletion archive as one that saw them in deploy order.
            if state.deleted_resources.contains_key(process_definition_key) {
                state
                    .deleted_resource_archive
                    .processes
                    .entry(*process_definition_key)
                    .or_insert(deployed);
                return;
            }
            // Retain every version, keyed by its unique definition key, so a
            // running instance can always resolve the version it was created on.
            state
                .process_versions
                .insert(*process_definition_key, deployed.clone());
            // Maintain the latest-by-id index. In sequential replay versions
            // strictly increase, so the last applied wins; the `>=` guard makes
            // out-of-order snapshot merge (see `install_deployment_if_newer`)
            // monotonic — an older surviving durable copy never regresses the
            // latest pointer.
            let is_latest = state
                .processes
                .get(&process.id)
                .map(|existing| *version >= existing.version)
                .unwrap_or(true);
            if is_latest {
                state.processes.insert(process.id.clone(), deployed);
                // Retire the superseded version's start timers. Start timers are
                // keyed by a fresh `timer_key` per deploy, so re-versioning would
                // otherwise leave the prior version's timers armed alongside the
                // new ones — both fire on a tick and start duplicate instances
                // (#1193). The timers belonging to *this* deployment are armed by
                // the `ProcessStartTimerArmed` events that follow, so here we drop
                // every start timer for this process id that is not part of the
                // new definition. (Message-start subscriptions avoid this by being
                // keyed on the message name, which re-deploying replaces.)
                state.start_timers.retain(|_, timer| {
                    timer.process_id != process.id
                        || timer.process_definition_key == *process_definition_key
                });
            }
            // A legacy unpinned instance resolves its definition by id, so
            // its cached cancel slots follow a new latest; an instance pinned
            // to this version (a historical version restored after it fell
            // back to the latest) now resolves it exactly (#3583 review).
            state.resync_cancel_slots_of_process(&process.id, *process_definition_key);
        }
        Event::ProcessDefinitionSuspensionChanged {
            process_definition_key,
            suspended,
            revision,
        } => {
            // Only a strictly newer revision applies (#2177), so a reordered,
            // duplicated or re-seeded older transition never undoes a newer
            // one and every replica converges on the same state.
            // A transition for a deleted version (#1954) is a no-op in every
            // delivery order: deletion clears its suspension state, so a late
            // or replayed transition must not re-create it.
            if state.deleted_resources.contains_key(process_definition_key) {
                return;
            }
            let stored = state.definition_suspension_revision(*process_definition_key);
            if !crate::engine::definition_suspension::revision_applies(stored, *revision) {
                return;
            }
            // Recorded even at the legacy revision 0 (#2186): the entry marks
            // the version as transitioned, so the deployment seed carries a
            // legacy suspension (or resumption) instead of dropping it.
            state
                .process_definition_suspension_revisions
                .insert(*process_definition_key, *revision);
            if *suspended {
                state
                    .suspended_process_definitions
                    .insert(*process_definition_key);
            } else {
                state
                    .suspended_process_definitions
                    .remove(process_definition_key);
            }
        }
        _ => unreachable!(),
    }
}
