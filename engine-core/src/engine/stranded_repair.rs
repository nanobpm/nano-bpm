//! Stranded-completion safety net — the collector half (#2087).
//!
//! Gathers the plain facts [`super::stranded_completion::decide`] needs from
//! engine state, and replays the decided repair as ordinary steps. See the
//! kernel module for the failure mode this guards.

use std::collections::VecDeque;

use super::stranded_completion::{self, Facts, Lifecycle, Repair};
use super::{Engine, Step};
use crate::model::ElementKind;
use crate::state::{self, Key, ProcessInstanceState};

impl Engine {
    /// The repair (if any) the safety net would replay for `instance_key`.
    pub(super) fn stranded_completion_repair(&self, instance_key: Key) -> Repair {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Repair::None;
        };
        let lifecycle = match instance.state {
            ProcessInstanceState::Active => Lifecycle::Active,
            ProcessInstanceState::Completed => Lifecycle::Completed,
            _ => Lifecycle::Other,
        };
        let mut facts = Facts {
            lifecycle,
            tokens: 0,
            plain_end_tokens: 0,
            owns_work: false,
            parent_call_parked: false,
            live_children_on_call: 0,
            parent_call_owns_work: false,
        };
        match lifecycle {
            Lifecycle::Active => {
                facts.tokens = instance.active.len();
                for element_id in instance.active.values() {
                    // A listener-bearing end event is never "plain": a replay
                    // cut between two listener jobs leaves it with no pending
                    // work, yet completing it would skip the rest of a start
                    // chain or restart an end chain. Fail closed (#2104).
                    if matches!(
                        self.element_kind(instance_key, element_id),
                        Some(ElementKind::EndEvent)
                    ) && !self.has_execution_listeners(instance_key, element_id)
                    {
                        facts.plain_end_tokens += 1;
                    } else {
                        // Not all on end events: nothing to repair.
                        return Repair::None;
                    }
                }
                facts.owns_work = self.instance_owns_pending_work(instance);
            }
            Lifecycle::Completed => {
                let (Some(parent), Some(call_eik)) = (
                    instance.parent_process_instance_key,
                    instance.parent_element_instance_key,
                ) else {
                    return Repair::None;
                };
                facts.parent_call_parked = self.state.instances.get(&parent).is_some_and(|p| {
                    p.state == ProcessInstanceState::Active && p.active.contains_key(&call_eik)
                });
                if facts.parent_call_parked {
                    facts.live_children_on_call = self.live_children_on_call(parent, call_eik);
                    // A call activity with execution listeners may be mid-chain
                    // with no pending job (a cut between listeners); releasing
                    // it would restart the chain. Fail closed (#2104).
                    facts.parent_call_owns_work = self.element_owns_pending_work(parent, call_eik)
                        || self.state.instances.get(&parent).is_some_and(|p| {
                            p.active
                                .get(&call_eik)
                                .is_some_and(|id| self.has_execution_listeners(parent, id))
                        });
                }
            }
            Lifecycle::Other => {}
        }
        stranded_completion::decide(facts)
    }

    /// Whether `instance` owns a job that is still pending (created, locked or
    /// failed) or an open incident — the legitimate reasons an end event can
    /// rest ACTIVATED (an end-event execution listener, a failed output
    /// mapping).
    fn instance_owns_pending_work(&self, instance: &state::ProcessInstance) -> bool {
        let pending_job = self
            .state
            .jobs_by_instance
            .get(&instance.key)
            .into_iter()
            .flatten()
            .any(|k| {
                self.state.jobs.get(k).is_some_and(|j| {
                    matches!(
                        j.state,
                        state::JobState::Created
                            | state::JobState::Activated
                            | state::JobState::Failed
                    )
                })
            });
        pending_job
            || instance.incidents.iter().any(|k| {
                self.state
                    .incidents
                    .get(k)
                    .is_some_and(|i| i.state == state::IncidentState::Active)
            })
    }

    /// Whether the element instance `eik` of `instance_key` owns a pending job
    /// or an open incident — e.g. a call activity held by a failed output
    /// mapping or an end execution listener after its child completed. Such a
    /// token is parked legitimately and must not be released by the net.
    fn element_owns_pending_work(&self, instance_key: Key, eik: Key) -> bool {
        let pending_job = self
            .state
            .jobs_by_instance
            .get(&instance_key)
            .into_iter()
            .flatten()
            .any(|k| {
                self.state.jobs.get(k).is_some_and(|j| {
                    j.element_instance_key == eik
                        && matches!(
                            j.state,
                            state::JobState::Created
                                | state::JobState::Activated
                                | state::JobState::Failed
                        )
                })
            });
        pending_job
            || self.state.instances.get(&instance_key).is_some_and(|p| {
                p.incidents.iter().any(|k| {
                    self.state.incidents.get(k).is_some_and(|i| {
                        i.element_instance_key == eik && i.state == state::IncidentState::Active
                    })
                })
            })
    }

    /// Live children of `parent` parked on its call-activity token `call_eik`.
    fn live_children_on_call(&self, parent: Key, call_eik: Key) -> usize {
        self.state
            .children_by_parent
            .get(&parent)
            .into_iter()
            .flatten()
            .filter(|c| {
                self.state.instances.get(c).is_some_and(|i| {
                    i.parent_element_instance_key == Some(call_eik) && Self::is_live_child(i)
                })
            })
            .count()
    }

    /// Every resident instance the stranded-completion safety net (#2087)
    /// would repair, in key order. The host proposes them back as
    /// [`crate::Command::RecoverStrandedCompletions`], which re-decides each
    /// one against the state it applies to, so a stale or replica-local
    /// candidate list is harmless.
    pub fn stranded_completion_candidates(&self) -> Vec<Key> {
        self.state
            .instances
            .keys()
            .copied()
            .filter(|k| self.stranded_completion_repair(*k) != Repair::None)
            .collect()
    }

    /// Applies [`crate::Command::RecoverStrandedCompletions`]: re-decides each
    /// named instance and queues the lost step — completing its end-event
    /// tokens, or releasing its parent's call activity. Idempotent: an instance
    /// that is no longer stranded is skipped.
    pub(super) fn process_recover_stranded_completions(
        &mut self,
        queue: &mut VecDeque<Step>,
        instance_keys: &[Key],
    ) {
        let mut keys = instance_keys.to_vec();
        keys.sort_unstable();
        keys.dedup();
        for key in keys {
            match self.stranded_completion_repair(key) {
                Repair::None => {}
                Repair::CompleteEndEvents => {
                    if let Some(instance) = self.state.instances.get(&key) {
                        for (eik, element_id) in &instance.active {
                            queue.push_back(Step::Complete {
                                instance_key: key,
                                element_instance_key: *eik,
                                element_id: element_id.clone(),
                            });
                        }
                    }
                }
                Repair::ReleaseParent => {
                    if let Some(step) = self.call_activity_completion_step(key) {
                        queue.push_back(step);
                    }
                }
            }
        }
    }
}
