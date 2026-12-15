//! Stranded-completion safety net — the collector half (#2087).
//!
//! Gathers the plain facts [`super::stranded_completion::decide`] needs from
//! engine state, and replays the decided repair as ordinary steps. See the
//! kernel module for the failure mode this guards.

use std::collections::VecDeque;

use super::stranded_completion::{self, Facts, Lifecycle, Repair};
use super::{Engine, Step};
use crate::event::Event;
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
            last_step_completed_end: false,
        };
        match lifecycle {
            Lifecycle::Active => {
                facts.tokens = instance.active.len();
                for element_id in instance.active.values() {
                    if self.is_plain_end_event(instance_key, element_id) {
                        facts.plain_end_tokens += 1;
                    } else {
                        // Not all on end events: nothing to repair.
                        return Repair::None;
                    }
                }
                facts.owns_work = self.instance_owns_pending_work(instance);
                // A drained instance is safe to finish only when its last
                // journaled step completed a plain root-scope end event; any
                // other cut (e.g. between a task's completion and the next
                // activation) would skip an element, so it fails closed.
                facts.last_step_completed_end = facts.tokens == 0
                    && instance
                        .last_root_completed
                        .as_deref()
                        .is_some_and(|id| self.is_plain_end_event(instance_key, id));
            }
            Lifecycle::Completed => {
                let (Some(parent), Some(call_eik)) = (
                    instance.parent_process_instance_key,
                    instance.parent_element_instance_key,
                ) else {
                    return Repair::None;
                };
                self.gather_parent_call_facts(&mut facts, parent, call_eik);
            }
            Lifecycle::Other => {}
        }
        stranded_completion::decide(facts)
    }

    /// Fills the parent-side facts of a lost call-activity release: whether
    /// `parent` is still parked on `call_eik`, with no live child and no work
    /// of its own. Reads only the parent and its live children — state every
    /// replica holds identically (#2145) — never the completed child.
    fn gather_parent_call_facts(&self, facts: &mut Facts, parent: Key, call_eik: Key) {
        facts.parent_call_parked = self.state.instances.get(&parent).is_some_and(|p| {
            p.state == ProcessInstanceState::Active && p.active.contains_key(&call_eik)
        });
        if facts.parent_call_parked {
            facts.live_children_on_call = self.live_children_on_call(parent, call_eik);
            // A call activity with execution listeners may be mid-chain
            // with no pending job (a cut between listeners); releasing
            // it would restart the chain. Fail closed (#2104).
            //
            // #2145: a call activity that consumes the child's output
            // must not be released either — the completed child's
            // variables are gone, so the release would silently keep
            // the parent's stale values instead of the child's. Fail
            // closed; the healthy path (and the end-event replay,
            // where the child still holds its variables) is unaffected.
            // #2118: unless the child's output was retained durably
            // (`CallReleaseOutputsRetained`) — then the release replays it.
            facts.parent_call_owns_work = self.element_owns_pending_work(parent, call_eik)
                || self.state.instances.get(&parent).is_some_and(|p| {
                    p.active.get(&call_eik).is_some_and(|id| {
                        self.has_execution_listeners(parent, id)
                            || (self.call_consumes_child_output(parent, id)
                                && !self.state.pending_call_releases.contains_key(&call_eik))
                    })
                });
        }
    }

    /// The apply-side re-check of a leader-decided call release (#2145): the
    /// kernel's `ReleaseParent` rule over the parent-side facts only.
    pub(super) fn parent_call_release_allowed(&self, parent: Key, call_eik: Key) -> bool {
        let mut facts = Facts {
            lifecycle: Lifecycle::Completed,
            tokens: 0,
            plain_end_tokens: 0,
            owns_work: false,
            parent_call_parked: false,
            live_children_on_call: 0,
            parent_call_owns_work: false,
            last_step_completed_end: false,
        };
        self.gather_parent_call_facts(&mut facts, parent, call_eik);
        stranded_completion::decide(facts) == Repair::ReleaseParent
    }

    /// The parent release a legacy-shaped recovery entry naming the completed
    /// child `child_key` stands for (#2118): a pure function of replicated
    /// journal state. The `(parent, call activity)` pair and the released
    /// output come ONLY from the child's durably retained release record
    /// (`CallReleaseOutputsRetained`, written at every child completion whose
    /// parent is parked on its call activity), never from whether the child
    /// or the parent shell happens to be cached on this replica. A child
    /// with no record — cancelled, never completed, or already released —
    /// yields no repair on every replica alike.
    ///
    /// `by_child` is a lazily built `child instance key -> call activity`
    /// view of the retained releases, shared across one entry's keys, so an
    /// entry naming `N` children costs `O(R + N log R)` rather than a linear
    /// scan of all `R` releases per child.
    pub(super) fn legacy_call_release_step(
        &self,
        child_key: Key,
        by_child: &mut Option<std::collections::BTreeMap<Key, Key>>,
    ) -> Option<Step> {
        let index = by_child.get_or_insert_with(|| {
            self.state
                .pending_call_releases
                .iter()
                .map(|(eik, r)| (r.child_instance_key, *eik))
                .collect()
        });
        let call_eik = *index.get(&child_key)?;
        let record = self.state.pending_call_releases.get(&call_eik)?;
        if record.child_instance_key != child_key {
            return None;
        }
        let parent = record.parent_instance_key;
        if !self.parent_call_release_allowed(parent, call_eik) {
            return None;
        }
        let element_id = self
            .state
            .instances
            .get(&parent)?
            .active
            .get(&call_eik)?
            .clone();
        Some(Step::CompleteCallActivity {
            instance_key: parent,
            element_instance_key: call_eik,
            element_id,
            child_variables: record.variables.clone(),
        })
    }

    /// Whether the stranded-completion safety net would repair `instance_key`
    /// (#2145: such an instance is kept resident by eviction and cold spill).
    pub(super) fn is_stranded(&self, instance_key: Key) -> bool {
        self.stranded_completion_repair(instance_key) != Repair::None
    }

    /// Whether the call activity `element_id` of `instance_key` consumes its
    /// child's variables on release (propagation or output mappings). A
    /// completed child's variables are dropped at `ProcessInstanceCompleted`
    /// (ADR 0012), so a release replayed later would silently lose that
    /// output — the parent would continue with the values the child should
    /// have REPLACED (#2145). Unknown definitions count as consuming.
    pub(super) fn call_consumes_child_output(&self, instance_key: Key, element_id: &str) -> bool {
        self.process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .is_none_or(|e| match &e.kind {
                ElementKind::CallActivity {
                    propagate_all_child_variables,
                    ..
                } => *propagate_all_child_variables || !e.io.outputs.is_empty(),
                _ => true,
            })
    }

    /// Whether the token on `element_id` is a *plain* end event that the net
    /// may complete. Fails closed on every shape where a replay prefix can cut
    /// the activation short with no pending work left to show for it (#2104):
    ///
    /// - execution listeners: a cut between two listener jobs would skip the
    ///   rest of a start chain or restart an end chain;
    /// - input mappings: `ElementActivated` precedes the input-scope writes,
    ///   so a cut there leaves the inputs unapplied;
    /// - a process that can fork (a parallel/inclusive gateway, or any
    ///   non-exclusive element with several outgoing flows): `SequenceFlowTaken`
    ///   retains no pending activation, so a cut after the end token's
    ///   activation can lose a sibling branch that completing would skip.
    pub(super) fn is_plain_end_event(&self, instance_key: Key, element_id: &str) -> bool {
        let Some(process) = self.process_of_instance(instance_key) else {
            return false;
        };
        let Some(element) = process.element(element_id) else {
            return false;
        };
        matches!(element.kind, ElementKind::EndEvent)
            && element.start_listeners.is_empty()
            && element.end_listeners.is_empty()
            && element.io.inputs.is_empty()
            && !process.elements.values().any(|e| match e.kind {
                ElementKind::ParallelGateway | ElementKind::InclusiveGateway => true,
                ElementKind::ExclusiveGateway | ElementKind::EventBasedGateway => false,
                _ => e.outgoing.len() > 1,
            })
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

    /// The leader-side decision of the stranded-completion safety net
    /// (#2145): the [`crate::Command::RecoverStrandedCompletions`] to propose,
    /// or `None` when nothing is stranded. A lost release is named by its
    /// PARENT's call activity, so a follower whose cache no longer holds the
    /// completed child still applies the same release.
    ///
    /// This is the full-scan reference form (`O(resident instances)`); the
    /// periodic sweep uses [`Engine::stranded_completion_command_indexed`],
    /// which decides the same over the incremental suspect set (#3216).
    pub fn stranded_completion_command(&self) -> Option<crate::Command> {
        let keys: Vec<Key> = self.state.instances.keys().copied().collect();
        self.stranded_completion_command_over(&keys)
    }

    /// [`Engine::stranded_completion_command`] restricted to `keys` (in key
    /// order); keys no longer resident are skipped.
    pub(super) fn stranded_completion_command_over(&self, keys: &[Key]) -> Option<crate::Command> {
        self.stranded_completion_command_from(keys, None).0
    }

    /// Shared body of the full and indexed decisions. `release_parents`
    /// restricts the retained-release checks to those parents' records
    /// (`None`: every record). Returns the command and how many repair
    /// decisions plus release checks it made.
    pub(super) fn stranded_completion_command_from(
        &self,
        keys: &[Key],
        release_parents: Option<&[Key]>,
    ) -> (Option<crate::Command>, usize) {
        let mut decided = 0usize;
        let mut instance_keys = Vec::new();
        let mut call_releases = Vec::new();
        for key in keys {
            let Some(instance) = self.state.instances.get(key) else {
                continue;
            };
            decided = decided.saturating_add(1);
            match self.stranded_completion_repair(*key) {
                Repair::None => {}
                Repair::CompleteEndEvents | Repair::CompleteInstance => instance_keys.push(*key),
                Repair::ReleaseParent => {
                    if let (Some(parent), Some(call_eik)) = (
                        instance.parent_process_instance_key,
                        instance.parent_element_instance_key,
                    ) {
                        call_releases.push((parent, call_eik));
                    }
                }
            }
        }
        // #2118: a retained release is named by its parent's call activity,
        // so it is found even when the completed child's shell is gone.
        let mut check = |parent: Key, call_eik: Key| {
            decided = decided.saturating_add(1);
            if self.parent_call_release_allowed(parent, call_eik) {
                call_releases.push((parent, call_eik));
            }
        };
        match release_parents {
            None => {
                for (call_eik, record) in &self.state.pending_call_releases {
                    check(record.parent_instance_key, *call_eik);
                }
            }
            Some(parents) => {
                for parent in parents {
                    if let Some(eiks) = self.state.pending_call_releases_by_parent.get(parent) {
                        for call_eik in eiks {
                            check(*parent, *call_eik);
                        }
                    }
                }
            }
        }
        call_releases.sort_unstable();
        call_releases.dedup();
        if instance_keys.is_empty() && call_releases.is_empty() {
            return (None, decided);
        }
        (
            Some(crate::Command::RecoverStrandedCompletions {
                instance_keys,
                call_releases,
            }),
            decided,
        )
    }

    /// Applies [`crate::Command::RecoverStrandedCompletions`]: re-decides each
    /// named instance and queues the lost step — completing its end-event
    /// tokens, completing a drained instance, or releasing its parent's call activity. Idempotent: an instance
    /// that is no longer stranded is skipped.
    pub(super) fn process_recover_stranded_completions(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        instance_keys: &[Key],
        call_releases: &[(Key, Key)],
    ) {
        let mut keys = instance_keys.to_vec();
        keys.sort_unstable();
        keys.dedup();
        // Calls already released by a legacy-shaped key, so a mixed entry
        // never queues the same release twice.
        let mut released: Vec<(Key, Key)> = Vec::new();
        // Built on the first evicted legacy key only (#2118).
        let mut legacy_by_child = None;
        for key in keys {
            match self.stranded_completion_repair(key) {
                Repair::None | Repair::ReleaseParent => {}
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
                    continue;
                }
                Repair::CompleteInstance => {
                    if let Some(step) = self.finish_instance(key, log) {
                        queue.push_back(step);
                    }
                    continue;
                }
            }
            // Legacy entry shape (#2145 replay compatibility): a log entry
            // written by the previous release names a completed child in
            // `instance_keys` to mean "release its parent". Current leaders
            // never do — they put releases in `call_releases` — but an old
            // journal or a not-yet-upgraded leader's entry must apply exactly
            // as the previous release applied it, and identically on every
            // replica whether or not the completed child is still cached
            // (#2118): the release is resolved from replicated state only.
            if let Some(step) = self.legacy_call_release_step(key, &mut legacy_by_child) {
                if let Step::CompleteCallActivity {
                    instance_key,
                    element_instance_key,
                    ..
                } = &step
                {
                    released.push((*instance_key, *element_instance_key));
                }
                queue.push_back(step);
            }
        }
        let mut releases = call_releases.to_vec();
        releases.sort_unstable();
        releases.dedup();
        for (parent, call_eik) in releases {
            if released.contains(&(parent, call_eik)) {
                continue;
            }
            if !self.parent_call_release_allowed(parent, call_eik) {
                continue;
            }
            let Some(element_id) = self
                .state
                .instances
                .get(&parent)
                .and_then(|p| p.active.get(&call_eik))
                .cloned()
            else {
                continue;
            };
            // Either the call consumes no child output (checked above), or
            // the child's output was retained durably (#2118): release with it.
            let child_variables = self
                .state
                .pending_call_releases
                .get(&call_eik)
                .filter(|r| r.parent_instance_key == parent)
                .map(|r| r.variables.clone())
                .unwrap_or_default();
            queue.push_back(Step::CompleteCallActivity {
                instance_key: parent,
                element_instance_key: call_eik,
                element_id,
                child_variables,
            });
        }
    }
}
