//! Staged signal recipient output (#3611).
//!
//! An interrupting or catching signal recipient whose completion applies
//! many output mappings over a large payload writes, for that recipient
//! alone, more journal bytes than one command may emit
//! ([`super::fanout::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND`]). Those writes
//! must stay atomic, so they are not delivered piecemeal. Instead, a
//! byte-bounded broadcast:
//!
//! 1. computes the recipient's output-mapping writes (a pure function of the
//!    broadcast payload and the recipient's scope variables) and journals
//!    them in bounded [`Event::SignalOutputStaged`] chunks, one per command
//!    (the cut is the pure kernel [`super::signal_output_chunk`]); the
//!    instance is halted meanwhile (commands rejected, triggers held), so
//!    the scope the writes were computed against cannot change;
//! 2. once every chunk is staged, journals one small
//!    [`Event::SignalOutputCommitted`], which applies the staged writes
//!    atomically and lifts the halt, and delivers the recipient normally in
//!    the same command, its completion skipping the output mappings already
//!    applied.
//!
//! The writes are flattened into a token stream
//! ([`crate::state::staged_output`]) whose string pieces are bounded, so a
//! single variable larger than the budget is fragmented across chunks too,
//! and the commit rebuilds it. The mappings are evaluated under a FEEL
//! environment pinned by the first chunk (its clock and random stream), so
//! a cold engine recomputes exactly the staged prefix (a warm one reuses
//! the plan its staging built, so each continuation only slices its next
//! chunk, #4064); a sizing pass
//! that does not stage evaluates under a copy and consumes no draw of the
//! command's stream. A staging is keyed by its broadcast (`signal_key`, its
//! generation): a commit or clear of another broadcast never touches it.
//!
//! Only output mappings are staged: the payload itself is one copy of the
//! broadcast's own variables, delivered as before. A recipient is staged
//! only when its writes alone exceed the budget and the staged result is
//! exactly what its completion would write, computed from the view that
//! completion sees: no `start`/`end` listener on the catching element (a
//! listener job could change the scope before it completes), no input
//! mappings on an element the delivery activates (a boundary, an event
//! sub-process or its start, a gateway's catch: they could shadow the
//! payload or fail before completion), no local of an existing catch that
//! shadows a payload variable, and no output target named like a payload
//! variable (the payload is merged after the staged writes, so the two must
//! not overlap). Any other recipient is delivered exactly as before.
//!
//! The halt covers the instance and its called instances. A staging whose
//! instance (or an ancestor) has ANOTHER staging waits, cursor and buffer
//! kept, until that one commits; a staging whose recipient closed, whose
//! instance is being cancelled, or whose broadcast ends without committing
//! it is discarded. Lifting the halt (commit or discard) re-offers buffered
//! messages to the instance tree's open message subscriptions.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::fanout::{journal_bytes, PendingSignalDelivery};
use super::{signal_output_chunk, Engine};
use crate::event::Event;
use crate::feel::EvalEnv;
use crate::model::{ElementId, ElementKind, ListenerEventType, Value};
use crate::state::staged_output::{self, StagedToken};
use crate::state::{self, Key};

/// What a byte-bounded broadcast does with its next recipient (#3611).
pub(super) enum OutputStaging {
    /// Deliver it now (its output, if staged, has just been committed).
    Deliver,
    /// A chunk was staged (or must wait for a fresh command, or for an
    /// ancestor's staging to commit): end this command's chunk and resume
    /// at this recipient.
    Wait,
}

/// The output writes a staged recipient's completion would make.
#[derive(Debug)]
pub(super) struct StagePlan {
    instance_key: Key,
    element_id: ElementId,
    tokens: Vec<StagedToken>,
    /// The journal bytes of each token inside a `SignalOutputStaged`.
    sizes: Vec<u64>,
    /// The chunk budget left for tokens after the envelope.
    budget: u64,
    env: EvalEnv,
    /// The pre-commit variable view (payload overlaid) the outputs were
    /// evaluated against, and the outputs: the commit consumes their random
    /// draws from the command's stream against this view (#3611).
    view: BTreeMap<String, Value>,
    outputs: Vec<crate::model::Mapping>,
}

/// A recipient's [`StagePlan`], retained across the commands of its staging
/// (#4064) so a continuation slices its next chunk instead of re-evaluating,
/// re-serializing and re-encoding the whole output (O(K x N) for N bytes in
/// K chunks).
///
/// Not persisted and not journaled: it is a pure function of its key (the
/// broadcast, the pinned clock and random stream, the byte budget, and the
/// recipient's scope, which the staging's halt freezes), so a cold engine
/// (restart, replay, failover) simply rebuilds it once under the same pin
/// and gets identical chunks.
#[derive(Debug)]
pub(super) struct CachedStagePlan {
    signal_key: Key,
    now_ms: u64,
    rng_state: u64,
    bounds: crate::model::InputBounds,
    budget: u64,
    instance_key: Key,
    element_id: ElementId,
    view_eik: Key,
    flow_scope: Key,
    plan: Arc<StagePlan>,
    /// How many staged tokens are already known to equal the plan's prefix.
    verified: usize,
}

impl Engine {
    /// Whether `instance_key` (or an instance that, transitively, called it)
    /// has a signal recipient output staged (#3611): it is halted until the
    /// commit, like an instance under a chunked cancel.
    pub(super) fn signal_output_staging_halts(&self, instance_key: Key) -> bool {
        self.staging_halts_except(instance_key, None)
    }

    /// [`Self::signal_output_staging_halts`], ignoring the staging `except`
    /// (`(subscription, signal)`): whether ANOTHER staging halts it.
    fn staging_halts_except(&self, instance_key: Key, except: Option<(Key, Key)>) -> bool {
        if self.state.staged_signal_outputs.is_empty() {
            return false;
        }
        let staged: BTreeSet<Key> = self
            .state
            .staged_signal_outputs
            .iter()
            .filter(|(sub, s)| Some((**sub, s.signal_key)) != except)
            .map(|(_, s)| s.instance_key)
            .collect();
        if staged.is_empty() {
            return false;
        }
        let mut current = Some(instance_key);
        let mut hops = 0usize;
        while let Some(key) = current {
            if staged.contains(&key) {
                return true;
            }
            hops = hops.saturating_add(1);
            if hops > self.state.instances.len() {
                return false;
            }
            current = self
                .state
                .instances
                .get(&key)
                .and_then(|i| i.parent_process_instance_key);
        }
        false
    }

    /// Whether subscription `subscription_key` is the staged recipient of
    /// broadcast `signal_key`: the one recipient its own broadcast still
    /// selects while its instance is halted (it commits, or waits for an
    /// ancestor's staging, in [`Self::stage_signal_output`]).
    pub(super) fn is_own_staged_recipient(&self, subscription_key: Key, signal_key: Key) -> bool {
        self.state
            .staged_signal_outputs
            .get(&subscription_key)
            .is_some_and(|s| s.signal_key == signal_key)
    }

    /// Discards the staged outputs of broadcast `signal_key` that nothing
    /// will commit: every one when `all` (the broadcast is ending), else
    /// those whose recipient subscription is no longer open or whose
    /// instance is being cancelled (cancellation owns it: the broadcast
    /// skips it from now on). Lifts their halts.
    pub(super) fn clear_orphaned_signal_outputs(
        &mut self,
        log: &mut Vec<Event>,
        signal_key: Key,
        all: bool,
    ) {
        if self.state.staged_signal_outputs.is_empty() {
            return;
        }
        let orphaned: Vec<(Key, Key)> = self
            .state
            .staged_signal_outputs
            .iter()
            .filter(|(sub, s)| {
                s.signal_key == signal_key
                    && (all
                        || self.cancel_is_pending(s.instance_key)
                        || !self
                            .state
                            .signal_subscriptions
                            .get(sub)
                            .is_some_and(|s| s.state == state::MessageSubscriptionState::Open))
            })
            .map(|(sub, s)| (*sub, s.instance_key))
            .collect();
        for (subscription_key, instance_key) in orphaned {
            self.clear_staged_output(log, instance_key, subscription_key, signal_key);
        }
    }

    /// Whether `instance_key` or one of its calling ancestors is suspended.
    fn suspended_in_chain(&self, instance_key: Key) -> bool {
        let mut current = Some(instance_key);
        let mut hops = 0usize;
        while let Some(key) = current {
            let Some(instance) = self.state.instances.get(&key) else {
                return false;
            };
            if instance.state == state::ProcessInstanceState::Suspended {
                return true;
            }
            hops = hops.saturating_add(1);
            if hops > self.state.instances.len() {
                return false;
            }
            current = instance.parent_process_instance_key;
        }
        false
    }

    /// Whether a completion in flow scope `scope` runs inside an ad-hoc
    /// sub-process's inner instance (an ad-hoc tool's execution path).
    fn completes_in_adhoc_inner(&self, instance_key: Key, scope: Key) -> bool {
        scope != 0
            && self
                .element_id_of_instance(instance_key, scope)
                .is_some_and(|id| id.ends_with(super::ADHOC_INNER_INSTANCE_ID_POSTFIX))
    }

    fn clear_staged_output(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        subscription_key: Key,
        signal_key: Key,
    ) {
        self.signal_output_plan_cache.remove(&subscription_key);
        self.emit(
            log,
            Event::SignalOutputStagingCleared {
                instance_key,
                subscription_key,
                signal_key,
            },
        );
        self.requeue_after_staging(instance_key);
    }

    /// The halt on `instance_key`'s tree lifted: re-offer its (and its
    /// called instances') open local message subscriptions their buffered
    /// backlog, which a publication during the staging could not reach.
    fn requeue_after_staging(&mut self, instance_key: Key) {
        if self.state.buffered_messages.is_empty() {
            return;
        }
        let mut tree: BTreeSet<Key> = self.cancel_descendants(instance_key).into_iter().collect();
        tree.insert(instance_key);
        let open: Vec<Key> = self
            .state
            .message_subscriptions
            .values()
            .filter(|s| {
                tree.contains(&s.instance_key)
                    && s.state == state::MessageSubscriptionState::Open
                    && !self.buffer_requeue.contains(&s.key)
            })
            .map(|s| s.key)
            .collect();
        self.buffer_requeue.extend(open);
    }

    /// Stages, commits or passes through the output of the recipient a
    /// byte-bounded broadcast chunk is about to deliver (#3611).
    pub(super) fn stage_signal_output(
        &mut self,
        log: &mut Vec<Event>,
        pending: &PendingSignalDelivery,
        subscription_key: Key,
    ) -> OutputStaging {
        let signal_key = pending.signal_key;
        let staged = self
            .state
            .staged_signal_outputs
            .get(&subscription_key)
            .filter(|s| s.signal_key == signal_key)
            .map(|s| (s.instance_key, s.now_ms, s.rng_state));
        // An ancestor (or another recipient of this instance) has its own
        // staging: wait for it, keeping this one's cursor and buffer. Its
        // halt never waits on this one, so it commits first.
        if let Some((instance_key, ..)) = staged {
            if self.staging_halts_except(instance_key, Some((subscription_key, signal_key))) {
                return OutputStaging::Wait;
            }
            // A suspended instance (or ancestor) makes no progress: keep the
            // cursor and the buffer pending until it resumes, so no chunk is
            // staged and nothing commits or correlates meanwhile.
            if self.suspended_in_chain(instance_key) {
                return OutputStaging::Wait;
            }
        }
        let pinned = staged.map(|(_, now_ms, rng_state)| (now_ms, rng_state));
        // #4052: staging journals `SignalOutputStaged`, which a pre-#3611
        // replica cannot decode, so it runs only under the leader-decided
        // envelope bit or once the partition already latched it; otherwise
        // the recipient is delivered whole, as the previous release.
        let staging_enabled =
            self.signal_output_staging || self.state.signal_output_staging_required();
        let plan = if staging_enabled {
            self.signal_output_stage_plan(subscription_key, signal_key, &pending.variables, pinned)
        } else {
            None
        };
        let Some(plan) = plan else {
            // Not stageable (or it fits): anything staged earlier is stale.
            if let Some(stale) = self.state.staged_signal_outputs.get(&subscription_key) {
                let (instance_key, stale_signal) = (stale.instance_key, stale.signal_key);
                self.clear_staged_output(log, instance_key, subscription_key, stale_signal);
            }
            return OutputStaging::Deliver;
        };
        // The pinned environment and the halt keep the recomputed stream
        // equal to what is staged; anything else (defensively: a changed
        // budget, a buffer of another broadcast) restarts the staging.
        // Only the tokens staged since the last check are compared (#4064):
        // a retained plan already matched the earlier prefix.
        let verified = self
            .signal_output_plan_cache
            .get(&subscription_key)
            .filter(|c| Arc::ptr_eq(&c.plan, &plan))
            .map_or(0, |c| c.verified);
        let consistent = self
            .state
            .staged_signal_outputs
            .get(&subscription_key)
            .is_none_or(|s| {
                let from = if verified <= s.tokens.len() {
                    verified
                } else {
                    0
                };
                s.signal_key == signal_key
                    && plan.tokens.get(from..s.tokens.len()) == s.tokens.get(from..)
            });
        if consistent {
            let staged = self
                .state
                .staged_signal_outputs
                .get(&subscription_key)
                .map_or(0, |s| s.tokens.len());
            if let Some(c) = self.signal_output_plan_cache.get_mut(&subscription_key) {
                if Arc::ptr_eq(&c.plan, &plan) {
                    c.verified = staged;
                }
            }
        }
        if !consistent {
            if let Some(stale) = self.state.staged_signal_outputs.get(&subscription_key) {
                let (instance_key, stale_signal) = (stale.instance_key, stale.signal_key);
                self.clear_staged_output(log, instance_key, subscription_key, stale_signal);
            }
            if pinned.is_some() {
                // The plan was computed under the discarded pin: recompute
                // from a fresh one next command.
                return OutputStaging::Wait;
            }
        }
        let (done, seq) = self
            .state
            .staged_signal_outputs
            .get(&subscription_key)
            .map_or((0, 0), |s| (s.tokens.len(), s.chunks));
        if done > 0 && done >= plan.tokens.len() {
            // The staged writes were evaluated under the pinned environment,
            // which can equal this command's (a deferred first chunk with no
            // clock or key movement since). Consume the output's random
            // draws from this command's stream as the unbounded delivery
            // would, against the PRE-commit view the staging evaluated (the
            // committed writes can change which branches draw), so a later
            // `uuid()` never repeats a committed one. The result is
            // discarded: the committed writes apply through the commit.
            let _ = self.eval_io_mappings_in(&plan.view, &plan.outputs);
            self.signal_output_plan_cache.remove(&subscription_key);
            self.emit(
                log,
                Event::SignalOutputCommitted {
                    instance_key: plan.instance_key,
                    subscription_key,
                    signal_key,
                },
            );
            self.preapplied_signal_outputs
                .insert((plan.instance_key, plan.element_id.clone()));
            self.requeue_after_staging(plan.instance_key);
            return OutputStaging::Deliver;
        }
        // One chunk per command, sized against what the WHOLE command has
        // already emitted (the initial command carries `SignalBroadcast`,
        // earlier recipients, cleared stagings). When even its first token
        // does not fit the remainder, defer to the next command; an empty
        // command always takes at least one token, so the chain progresses.
        let emitted = pending.spent.saturating_add(journal_bytes(
            log.get(pending.measured_upto..).unwrap_or_default(),
        ));
        let room = plan.budget.saturating_sub(emitted);
        if emitted > 0 && plan.sizes.get(done).is_none_or(|first| *first > room) {
            // Nothing staged yet: retain no plan, so a recipient cancelled
            // before its first chunk leaves no cache entry behind (orphan
            // cleanup keys off the staged buffer, which does not exist).
            if done == 0 {
                self.signal_output_plan_cache.remove(&subscription_key);
            }
            return OutputStaging::Wait;
        }
        let end = signal_output_chunk::chunk_end(&plan.sizes, done, room);
        let tokens = plan.tokens.get(done..end).unwrap_or_default().to_vec();
        self.emit(
            log,
            Event::SignalOutputStaged {
                instance_key: plan.instance_key,
                subscription_key,
                signal_key,
                seq,
                now_ms: plan.env.now_ms,
                rng_state: plan.env.rng_state,
                tokens,
            },
        );
        OutputStaging::Wait
    }

    /// The output writes recipient `subscription_key`'s completion would
    /// make for `payload`, as a token stream, when they alone exceed the
    /// byte budget and are stageable (see the module docs); `None`
    /// otherwise. Evaluated under `pinned` (`(now_ms, rng_state)`) when
    /// staging has started, else under a copy of the command's environment.
    fn signal_output_stage_plan(
        &mut self,
        subscription_key: Key,
        signal_key: Key,
        payload: &BTreeMap<String, Value>,
        pinned: Option<(u64, u64)>,
    ) -> Option<Arc<StagePlan>> {
        let s = self
            .state
            .signal_subscriptions
            .get(&subscription_key)
            .filter(|s| s.state == state::MessageSubscriptionState::Open)?;
        let instance_key = s.instance_key;
        let eik = s.element_instance_key;
        // Delivery skips a frozen subscription (a deferred interrupting
        // boundary owns the scope), so its output must never be staged.
        if self.subscription_frozen(instance_key, eik) {
            return None;
        }
        // Payload delivery revokes a job's secret provenance before the
        // catch completes, which changes how its outputs propagate; a plan
        // computed before the payload cannot model that, so fail closed.
        if self.state.provenance_jobs_of(instance_key).next().is_some() {
            return None;
        }
        // The catching element whose outputs apply, the element instance
        // whose variable view its completion sees (the payload overlaid),
        // and the flow scope its outputs propagate from. An element the
        // delivery ACTIVATES must have no input mappings: they would apply
        // between the payload and the outputs (and could fail first).
        let (element_id, view_eik, flow_scope) = match &s.kind {
            state::MessageSubscriptionKind::IntermediateCatch => {
                let gated = self.event_gateway_trigger_target(instance_key, eik, &s.element_id);
                let scope = self.scope_of(instance_key, eik);
                if let Some(gateway_id) = gated {
                    // The gateway completes (its outputs, end listeners)
                    // between the payload and the catch's activation: they
                    // could change the catch's view, fail after the staged
                    // outputs committed, or defer the activation to another
                    // command (losing the skip mark).
                    if !self.io_inputs(instance_key, &s.element_id).is_empty()
                        || !self.io_outputs(instance_key, &gateway_id).is_empty()
                        || self.has_listeners(instance_key, &gateway_id)
                    {
                        return None;
                    }
                    (s.element_id.clone(), scope, scope)
                } else {
                    // An existing catch: a receive task takes the payload
                    // locally (its view sees it); a plain catch takes it
                    // from its flow scope up, where a local of the catch
                    // (an input mapping) would shadow it.
                    let receive_task = matches!(
                        self.element_kind(instance_key, &s.element_id),
                        Some(ElementKind::ReceiveTask { .. })
                    );
                    if !receive_task && eik != scope {
                        // Compare where each name RESOLVES, not its value:
                        // an equal-valued local still shadows the payload.
                        if payload.keys().any(|k| {
                            self.resolving_scope_of(instance_key, eik, k)
                                != self.resolving_scope_of(instance_key, scope, k)
                        }) {
                            return None;
                        }
                    }
                    (s.element_id.clone(), eik, scope)
                }
            }
            state::MessageSubscriptionKind::InterruptingBoundary {
                boundary_element_id,
            }
            | state::MessageSubscriptionKind::NonInterruptingBoundary {
                boundary_element_id,
            } => {
                if !self.io_inputs(instance_key, boundary_element_id).is_empty() {
                    return None;
                }
                let scope = self.scope_of(instance_key, eik);
                (boundary_element_id.clone(), scope, scope)
            }
            state::MessageSubscriptionKind::EventSubProcess { esp_element_id, .. } => {
                let Some(ElementKind::EventSubProcess { start_event, .. }) =
                    self.element_kind(instance_key, esp_element_id)
                else {
                    return None;
                };
                if !self.io_inputs(instance_key, esp_element_id).is_empty()
                    || !self.io_inputs(instance_key, &start_event).is_empty()
                    || self.has_listeners(instance_key, esp_element_id)
                    // Activation arms nested event sub-process triggers
                    // BEFORE the start event's outputs apply; staging would
                    // commit the outputs first, so a correlation key read
                    // from them could differ.
                    || !self
                        .armable_event_subprocesses(instance_key, Some(esp_element_id))
                        .is_empty()
                {
                    return None;
                }
                (start_event, eik, eik)
            }
        };
        // A catch completing inside an ad-hoc sub-process's inner instance
        // (an ad-hoc tool, or a boundary attached to one) completes through
        // the ad-hoc tool paths, which do not apply outputs the ordinary way
        // (a non-interrupting tool boundary applies none): never stage it.
        if self.completes_in_adhoc_inner(instance_key, flow_scope) {
            return None;
        }
        let current = crate::feel::current_env()?;
        let env = match pinned {
            Some((now_ms, rng_state)) => EvalEnv {
                now_ms,
                rng_state,
                bounds: current.bounds,
            },
            None => current,
        };
        // #4064: a continuation reuses the plan its staging already built
        // under the same pin and input bounds; only an exact key match is
        // reused. Looked up BEFORE `io_outputs`, which deep-clones every
        // mapping (a static output literal is itself N bytes), so a hit
        // copies nothing. The remaining eligibility checks below read only
        // the deployed model and this broadcast's payload, both fixed for
        // a given `(signal_key, instance_key, element_id)`.
        if let Some(c) = self.signal_output_plan_cache.get(&subscription_key) {
            if c.signal_key == signal_key
                && c.now_ms == env.now_ms
                && c.rng_state == env.rng_state
                && c.bounds == env.bounds
                && c.budget == self.fanout_byte_budget
                && c.instance_key == instance_key
                && c.element_id == element_id
                && c.view_eik == view_eik
                && c.flow_scope == flow_scope
            {
                return Some(Arc::clone(&c.plan));
            }
        }
        let outputs = self.io_outputs(instance_key, &element_id);
        if outputs.is_empty() || self.has_listeners(instance_key, &element_id) {
            return None;
        }
        let overlaps = outputs.iter().any(|m| {
            // The canonical segmentation `assign_io_target` writes by
            // (`.k` writes `k`); an unparseable target is never staged.
            super::resolve::io_target_segments(&m.target)
                .first()
                .is_none_or(|root| payload.contains_key(*root))
        });
        if overlaps {
            return None;
        }
        #[cfg(test)]
        self.signal_output_plan_builds
            .set(self.signal_output_plan_builds.get().saturating_add(1));
        let mut view = (*self.variables_for_element(instance_key, view_eik)).clone();
        view.extend(payload.iter().map(|(k, v)| (k.clone(), v.clone())));
        // Under a COPY: the command's own random stream is not advanced.
        let mut scratch = env;
        let updates =
            crate::feel::with_env(&mut scratch, || self.eval_io_mappings_in(&view, &outputs))
                .ok()?;
        let writes = self.propagated_updates(instance_key, flow_scope, updates, false, &[]);
        if journal_bytes(&writes) <= self.fanout_byte_budget {
            return None;
        }
        // Charge the `SignalOutputStaged` envelope against the budget, so a
        // chunk's tokens plus its wrapper (not the tokens alone) fit.
        let envelope = journal_bytes(&[Event::SignalOutputStaged {
            instance_key,
            subscription_key,
            signal_key: Key::MAX,
            seq: u64::MAX,
            now_ms: u64::MAX,
            rng_state: u64::MAX,
            tokens: Vec::new(),
        }]);
        let budget = self.fanout_byte_budget.saturating_sub(envelope);
        // A string piece's JSON escapes to at most six bytes per input
        // byte, so a piece of a seventh of the budget fits it with its
        // token wrapper. No floor while the budget can hold a chunk at all:
        // a floor above `budget / 7` would let one escaped piece outgrow the
        // command cap (#3611). Only a degenerate budget the envelope alone
        // exhausts (no chunk can fit it anyway) cuts `DEGENERATE_PIECE_BYTES`
        // pieces, so the chain still progresses without shredding the
        // output into single characters.
        let piece = if budget == 0 {
            DEGENERATE_PIECE_BYTES
        } else {
            usize::try_from(budget / 7).unwrap_or(usize::MAX).max(1)
        };
        let tokens = staged_output::encode(&writes, piece)?;
        let sizes = tokens.iter().map(token_bytes).collect();
        let plan = Arc::new(StagePlan {
            instance_key,
            element_id: element_id.clone(),
            tokens,
            sizes,
            budget,
            env,
            view,
            outputs,
        });
        self.signal_output_plan_cache.insert(
            subscription_key,
            CachedStagePlan {
                signal_key,
                now_ms: env.now_ms,
                rng_state: env.rng_state,
                bounds: env.bounds,
                budget: self.fanout_byte_budget,
                instance_key,
                element_id,
                view_eik,
                flow_scope,
                plan: Arc::clone(&plan),
                verified: 0,
            },
        );
        Some(plan)
    }

    fn has_listeners(&self, instance_key: Key, element_id: &str) -> bool {
        !self
            .listeners_of(instance_key, element_id, ListenerEventType::Start)
            .is_empty()
            || !self
                .listeners_of(instance_key, element_id, ListenerEventType::End)
                .is_empty()
    }

    /// Whether the completion of `element_id` in `instance_key` applies no
    /// output mappings because a staged signal output already applied them
    /// in this command (#3611). Consumes the mark.
    pub(super) fn take_preapplied_signal_output(
        &mut self,
        instance_key: Key,
        element_id: &str,
    ) -> bool {
        if self.preapplied_signal_outputs.is_empty() {
            return false;
        }
        self.preapplied_signal_outputs
            .remove(&(instance_key, element_id.to_owned()))
    }
}

/// The journal bytes `token` adds to a `SignalOutputStaged` (its JSON plus
/// the separating comma).
fn token_bytes(token: &StagedToken) -> u64 {
    super::fanout::staged_token_bytes(token).saturating_add(1)
}

/// The string piece size used only when the envelope alone exhausts the
/// byte budget, so no chunk can fit it (#3611).
const DEGENERATE_PIECE_BYTES: usize = 4096;
