//! Timers and catch events: timer firing and cycle re-arming, conditional re-evaluation, buffered message correlation and acknowledgement, event-based gateway subscriptions and triggers, and link catches.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::resolve::rearm_repetitions;
use super::{
    ack_outcome, definition_suspension, event_gateway_trigger, expression, start_message_guard,
    timer_cycle, Engine, PendingCorrelationAck, Step,
};
use crate::event::Event;
use crate::model::{ElementId, ElementKind, Value};
use crate::state::{self, Key, ProcessInstanceState};

impl Engine {
    /// The single place a message subscription is opened (#2198): the
    /// canonical [`Event::MessageSubscriptionCreated`] when the correlation key
    /// hashes to this partition (always so single-partition), else an
    /// [`Event::MessageSubscriptionOpening`] the host routes to the message
    /// partition, carrying a source-minted `delivery_key` (#1497). Both carry
    /// the instance's starting message ([`state::ProcessInstance::start_message_key`]),
    /// so no catch, boundary or event sub-process can re-consume the
    /// publication that created its instance — whichever partition buffered it.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn message_subscription_open_event(
        &mut self,
        subscription_key: Key,
        instance_key: Key,
        element_instance_key: Key,
        element_id: impl Into<ElementId>,
        message_name: String,
        correlation_key: String,
        kind: state::MessageSubscriptionKind,
    ) -> Event {
        let element_id = element_id.into();
        let start_message_key = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.start_message_key);
        if self.subscription_partition(&correlation_key) == self.partition_id {
            Event::MessageSubscriptionCreated {
                subscription_key,
                instance_key,
                element_instance_key,
                element_id,
                message_name,
                correlation_key,
                kind,
                start_message_key,
                // The instance is local: authorization resolves it directly.
                process_id: None,
            }
        } else {
            let delivery_key = self.mint_key();
            // #3927: the id rides only under the leader's replicated
            // decision (or the sticky latch it left), so every replica of a
            // mixed-version group journals the same opening bytes.
            let process_id = (self.subscription_process_id_envelope
                || self.state.subscription_process_id_latched)
                .then(|| {
                    self.state
                        .instances
                        .get(&instance_key)
                        .map(|i| i.process_id.clone())
                })
                .flatten();
            Event::MessageSubscriptionOpening {
                subscription_key,
                instance_key,
                element_instance_key,
                element_id,
                message_name,
                correlation_key,
                kind,
                delivery_key,
                start_message_key,
                process_id,
            }
        }
    }

    /// Fires one due in-instance timer (#1712): emits its `TimerTriggered` and
    /// queues / applies the trigger's behaviour. Called by the fixpoint loop at
    /// quiescence, one timer per drain, so each trigger runs to completion
    /// before the next (Zeebe processes each TIMER TRIGGER command fully).
    pub(super) fn fire_due_timer(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        timer_key: Key,
    ) {
        // An earlier fire in this batch may have interrupted an activity and
        // disarmed this timer; re-check it is still armed.
        let timer = match self.state.timers.get(&timer_key) {
            Some(t) if t.state == state::TimerState::Created => t,
            _ => return,
        };
        let instance_key = timer.instance_key;
        let element_instance_key = timer.element_instance_key;
        let element_id = timer.element_id.clone();
        let due_at = timer.due_at;
        let kind = timer.kind.clone();
        let repetitions = timer.repetitions;

        self.emit(
            log,
            Event::TimerTriggered {
                timer_key,
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
            },
        );

        match kind {
            // Catch event: completing it resumes the token along its
            // own outgoing flow.
            state::TimerKind::IntermediateCatch => {
                queue.push_back(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id,
                });
            }
            // Boundary timer: interrupt the attached activity (a
            // service task or sub-process) and run the boundary
            // event's outgoing flow. `element_instance_key`/
            // `element_id` are the activity here.
            state::TimerKind::InterruptingBoundary {
                boundary_element_id,
            } => {
                // A resting user task with `canceling` listeners runs that
                // chain first; its drain takes the boundary (#3277).
                if let Some(events) = self.defer_boundary_for_canceling_listeners(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    &boundary_element_id,
                ) {
                    for event in events {
                        self.emit(log, event);
                    }
                } else {
                    self.take_interrupting_boundary(
                        log,
                        queue,
                        instance_key,
                        element_instance_key,
                        &element_id,
                        boundary_element_id,
                    );
                }
            }
            // Non-interrupting boundary timer: leave the activity (and
            // its job) running and spawn a parallel token along the
            // boundary event's outgoing flow, in the activity's scope.
            // A repeating (cycle) timer re-arms for the next interval.
            state::TimerKind::NonInterruptingBoundary {
                boundary_element_id,
            } => {
                queue.push_back(Step::Activate {
                    instance_key,
                    element_id: boundary_element_id.clone(),
                    scope: self.scope_of(instance_key, element_instance_key),
                    via: None,
                });
                // A repeating cycle re-arms for the next interval; a
                // bounded `Rn/…` cycle stops after its n-th fire
                // (Zeebe parity, #1596).
                self.rearm_fired_cycle(
                    log,
                    instance_key,
                    element_instance_key,
                    element_id,
                    state::TimerKind::NonInterruptingBoundary {
                        boundary_element_id,
                    },
                    due_at,
                    repetitions,
                );
            }
            // Event sub-process timer: `element_instance_key` is the
            // enclosing scope, `element_id` the ESP start event. A
            // non-interrupting cycle re-arms for the next interval.
            state::TimerKind::EventSubProcess {
                esp_element_id,
                interrupting,
            } => {
                if !interrupting {
                    self.rearm_fired_cycle(
                        log,
                        instance_key,
                        element_instance_key,
                        element_id.clone(),
                        state::TimerKind::EventSubProcess {
                            esp_element_id: esp_element_id.clone(),
                            interrupting,
                        },
                        due_at,
                        repetitions,
                    );
                }
                self.trigger_event_subprocess(
                    log,
                    queue,
                    instance_key,
                    element_instance_key,
                    esp_element_id,
                    interrupting,
                );
            }
        }
    }

    /// Fires one due process-level start timer (#1712), creating a new
    /// instance. A cycle re-arms for the next interval; a one-shot is retained
    /// with no due time so it never fires again.
    pub(super) fn fire_start_timer(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        timer_key: Key,
    ) {
        let timer = match self.state.start_timers.get(&timer_key) {
            Some(t) => t,
            None => return,
        };
        let process_id = timer.process_id.clone();
        let start_element_id = timer.start_element_id.clone();
        let due_at = match timer.due_at {
            Some(d) => d,
            None => return,
        };
        // A bounded `Rn/…` start cycle stops re-arming after its
        // n-th fire (#1596).
        let next_due_at = if timer.repeating && rearm_repetitions(timer.repetitions).is_some() {
            // Re-evaluate the start event's cycle (Zeebe re-runs the timer
            // factory on reschedule): an interval cycle re-arms one period
            // after the fired due date, a cron cycle at its next match
            // (#1878). If the definition is gone or no longer evaluates, a
            // fixed period keeps its schedule and a cron cycle stops.
            let interval_millis = timer.interval_millis;
            let def = self
                .state
                .process_by_key(timer.process_definition_key)
                .and_then(|p| p.definition.element(&start_element_id))
                .and_then(|e| e.timer.clone());
            let vars = self.start_event_variables();
            match self.resolve_cycle_rearm(&vars, def.as_ref(), due_at, interval_millis) {
                Ok(next) => Some(next),
                // Collapse missed fires exactly as the evaluated path does.
                Err(_) if interval_millis > 0 => {
                    Some(timer_cycle::rearm_fixed(due_at, self.now, interval_millis))
                }
                Err(_) => None,
            }
        } else {
            None
        };
        let source_definition_key = timer.process_definition_key;
        let definition_suspended = self
            .state
            .suspended_process_definitions
            .contains(&source_definition_key);
        self.emit(
            log,
            Event::ProcessStartTimerFired {
                timer_key,
                next_due_at,
            },
        );
        // A suspended definition starts no instance (#2177): the timer still
        // fires and re-arms on schedule, so a resume picks up the next tick.
        if !definition_suspension::creation_allowed(definition_suspended) {
            return;
        }
        self.start_or_dispatch_instance(
            log,
            queue,
            process_id,
            start_element_id,
            BTreeMap::new(),
            Vec::new(),
            None,
            None,
            source_definition_key,
        )
    }

    /// Re-evaluates open conditional-event subscriptions against the variable
    /// changes and subscription openings recorded in `log[cursor..]`, firing every
    /// one whose FEEL condition now evaluates `true`. Returns the new cursor (the
    /// log length at entry) so the next pass only considers subsequently appended
    /// events. A no-op (cheap early return) when no conditional subscriptions
    /// exist, which is the common case.
    pub(super) fn reevaluate_conditionals(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        cursor: usize,
    ) -> usize {
        let scan_end = log.len();
        if self.state.conditional_subscriptions.is_empty() {
            return scan_end;
        }
        // Which variables changed — per instance, as name -> the set of scopes
        // that name was written in — and which conditional subscriptions were
        // opened, since the last pass. The scope is kept (#1335) so a write only
        // re-triggers subscriptions that can actually SEE it: a local write
        // invisible to (or shadowed from) a subscription's scope must not
        // re-fire it, or a non-interrupting boundary whose handler writes a
        // local of the same name would loop forever.
        let mut changed: BTreeMap<Key, BTreeMap<String, std::collections::BTreeSet<Key>>> =
            BTreeMap::new();
        let mut opened: std::collections::BTreeSet<Key> = std::collections::BTreeSet::new();
        // #3611: a `SignalOutputCommitted` writes the variable records it
        // staged, so they count as written where it is journaled.
        let mut expanded: Vec<&Event> = Vec::new();
        for event in &log[cursor..scan_end] {
            if let Event::SignalOutputCommitted {
                subscription_key, ..
            } = event
            {
                if let Some(records) = self.committed_signal_outputs.get(subscription_key) {
                    expanded.extend(records.iter());
                }
            }
            expanded.push(event);
        }
        for event in expanded {
            match event {
                Event::VariablesUpdated {
                    instance_key,
                    variables,
                }
                | Event::ProcessInstanceCreated {
                    instance_key,
                    variables,
                    ..
                } => {
                    // Root writes (initial variables count as a change: a
                    // conditional event may already hold at activation).
                    let entry = changed.entry(*instance_key).or_default();
                    for name in variables.keys() {
                        entry.entry(name.clone()).or_default().insert(*instance_key);
                    }
                }
                Event::ScopedVariablesUpdated {
                    instance_key,
                    scope_key,
                    variables,
                } => {
                    let scope = if *scope_key == 0 {
                        *instance_key
                    } else {
                        *scope_key
                    };
                    let entry = changed.entry(*instance_key).or_default();
                    for name in variables.keys() {
                        entry.entry(name.clone()).or_default().insert(scope);
                    }
                }
                Event::ConditionalSubscriptionCreated {
                    subscription_key, ..
                } => {
                    opened.insert(*subscription_key);
                }
                _ => {}
            }
        }
        if changed.is_empty() && opened.is_empty() {
            return scan_end;
        }
        // Collect the subscriptions to (re-)evaluate, deterministically by key: a
        // newly opened one, or one for which a referenced variable changed in the
        // scope that the subscription's own scope chain resolves that name to.
        // Each referenced name's resolving scope is computed ONCE per
        // subscription and the write check is two hash lookups (no scan, no
        // clone), so a large unrelated update batch costs O(referenced vars) per
        // subscription, never O(subscriptions x references x changed variables).
        // While a byte-bounded signal chunk drains recipient by recipient
        // (#2584), visit only the changed instances' subscriptions plus those
        // opened since the index was built (r4908279999): a full scan per
        // recipient would make a broadcast quadratic.
        if self.conditional_index.is_none() && self.signal_delivery_pending() {
            self.conditional_index = Some(Box::new(ConditionalIndex::build(
                &self.state.conditional_subscriptions,
            )));
        }
        // Fold subscriptions opened since the last evaluation into the index and
        // advance the watermark, so each one enters the index exactly once: a
        // fixed watermark would re-visit every drain-opened subscription for
        // every later recipient, making signal -> conditional catch quadratic.
        if let Some(index) = self.conditional_index.as_deref_mut() {
            index.absorb_fresh(&self.state.conditional_subscriptions);
        }
        let scope: Option<Vec<Key>> = self.conditional_index.as_deref().map(|index| {
            let mut keys: BTreeSet<Key> = opened.iter().copied().collect();
            for instance_key in changed.keys() {
                if let Some(subs) = index.by_instance.get(instance_key) {
                    keys.extend(subs.iter().copied());
                }
            }
            keys.into_iter().collect()
        });
        let subs: Box<dyn Iterator<Item = &state::ConditionalSubscription>> = match &scope {
            Some(keys) => Box::new(
                keys.iter()
                    .filter_map(|k| self.state.conditional_subscriptions.get(k)),
            ),
            None => Box::new(self.state.conditional_subscriptions.values()),
        };
        let mut candidates: Vec<Key> = subs
            .filter(|s| {
                #[cfg(test)]
                super::resolve::note_conditional_candidate_visit();
                s.state == state::MessageSubscriptionState::Open
                    // #3559: a scope halted by a pending teardown does not
                    // fire its conditions between chunks.
                    && !self.scope_teardown_halts(s.instance_key, s.element_instance_key)
                    && (opened.contains(&s.key)
                        || changed.get(&s.instance_key).is_some_and(|writes| {
                            s.referenced_vars.iter().any(|v| {
                                #[cfg(test)]
                                super::resolve::note_conditional_write_check();
                                writes.get(v).is_some_and(|scopes| {
                                    self.resolving_scope(s.instance_key, s.element_instance_key, v)
                                        .is_some_and(|scope| scopes.contains(&scope))
                                })
                            })
                        }))
            })
            .map(|s| s.key)
            .collect();
        candidates.sort_unstable();
        // Gateway-owned subscriptions (#2004): several conditions of ONE waiting
        // event-based gateway may become true together. The first (lowest
        // subscription key) wins; the others stay open and are deleted by the
        // gateway's trigger, never recorded as triggered.
        let mut claimed_gateways: BTreeSet<(Key, Key)> = BTreeSet::new();

        for key in candidates {
            // A prior fire in this batch may have interrupted the activity and
            // cancelled this subscription, so re-check it is still open.
            let Some(sub) = self.state.conditional_subscriptions.get(&key) else {
                continue;
            };
            if sub.state != state::MessageSubscriptionState::Open {
                continue;
            }
            let instance_key = sub.instance_key;
            let element_instance_key = sub.element_instance_key;
            let element_id = sub.element_id.clone();
            let condition = sub.condition.clone();
            let kind = sub.kind.clone();
            // Evaluate against the variables visible from the subscribed element's
            // scope (its sub-process / multi-instance locals layered over the
            // root), never the root alone (#1335, Zeebe parity).
            let vars = self.variables_for_element(instance_key, element_instance_key);
            if !matches!(crate::feel::eval_bool(&condition, &vars), Ok(true)) {
                continue;
            }
            if self
                .event_gateway_trigger_target(instance_key, element_instance_key, &element_id)
                .is_some()
                && !claimed_gateways.insert((instance_key, element_instance_key))
            {
                continue;
            }
            self.emit(
                log,
                Event::ConditionalTriggered {
                    subscription_key: key,
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                },
            );
            match kind {
                // Intermediate catch: releasing it resumes the token along its own
                // outgoing flow.
                state::MessageSubscriptionKind::IntermediateCatch => {
                    queue.push_back(Step::Complete {
                        instance_key,
                        element_instance_key,
                        element_id,
                    });
                }
                // Interrupting boundary: interrupt the attached activity, then run
                // the boundary event's outgoing flow.
                state::MessageSubscriptionKind::InterruptingBoundary {
                    boundary_element_id,
                } => {
                    let scope = self.scope_of(instance_key, element_instance_key);
                    self.interrupt_activity_via_boundary(
                        log,
                        instance_key,
                        element_instance_key,
                        &element_id,
                    );
                    queue.push_back(Step::Activate {
                        instance_key,
                        element_id: boundary_element_id,
                        scope,
                        via: None,
                    });
                }
                // Non-interrupting boundary: leave the activity running and spawn a
                // parallel token along the boundary's outgoing flow. The
                // subscription stays open (its applier does not settle it), so a
                // later change to a referenced variable can fire it again.
                state::MessageSubscriptionKind::NonInterruptingBoundary {
                    boundary_element_id,
                } => {
                    queue.push_back(Step::Activate {
                        instance_key,
                        element_id: boundary_element_id,
                        scope: self.scope_of(instance_key, element_instance_key),
                        via: None,
                    });
                }
                state::MessageSubscriptionKind::EventSubProcess {
                    esp_element_id,
                    interrupting,
                } => {
                    self.trigger_event_subprocess(
                        log,
                        queue,
                        instance_key,
                        element_instance_key,
                        esp_element_id,
                        interrupting,
                    );
                }
            }
        }
        scan_end
    }

    /// Correlates buffered messages (#1874) to the message subscriptions opened
    /// since `buffer_scan_from` — Zeebe `MessageSubscriptionCreateProcessor` →
    /// `correlateNextMessage`: each newly opened, still-open subscription takes
    /// the oldest (first-buffered, by [`state::BufferedMessage::seq`]) live
    /// buffered message with its name and correlation key that has not already
    /// correlated to its instance. Only a LOCAL instance (on this partition)
    /// takes a buffered message, advancing inline; a subscription whose
    /// instance lives on another partition takes nothing and the message stays
    /// buffered until TTL expiry (remote delivery is tracked in
    /// https://github.com/nanobpm/nano-bpm/issues/1949). A suspended or
    /// no-longer-active instance takes nothing either.
    ///
    /// At most ONE local correlation per call: its queued follow-ups (an
    /// event-based gateway withdrawing its losing alternatives, an interrupting
    /// boundary cancelling sibling catches) must drain before the remaining
    /// opened subscriptions are reconsidered, so a withdrawn sibling never
    /// takes a message too. `buffer_scan_from` is left at the next unprocessed
    /// opening, so the caller's next quiescent pass resumes there.
    pub(super) fn correlate_buffered_messages(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
    ) {
        let from = self.buffer_scan_from.min(log.len());
        let end = log.len();
        self.buffer_scan_from = end;
        if self.state.buffered_messages.is_empty() {
            self.buffer_requeue.clear();
            self.buffer_candidates.clear();
            return;
        }
        // Persistent subscriptions (non-interrupting boundary / event
        // sub-process) that took a buffered message on an earlier pass stay
        // open and get the next matching buffered message (Zeebe
        // `correlateNextMessage` after a non-interrupting correlation).
        while let Some(subscription_key) = self.buffer_requeue.pop_front() {
            if self.correlate_one_buffered(log, queue, subscription_key) {
                self.buffer_scan_from = from;
                return;
            }
        }
        // Incremental scan of the openings (no per-pass rebuild of the
        // remaining list): stop at the first local correlation and resume
        // right after it on the next pass.
        for i in from..end {
            let Event::MessageSubscriptionCreated {
                subscription_key, ..
            } = log[i]
            else {
                continue;
            };
            if self.correlate_one_buffered(log, queue, subscription_key) {
                self.buffer_scan_from = i + 1;
                return;
            }
        }
    }

    /// Whether any resident ancestor (call-activity parent chain) of
    /// `instance_key` is no longer live — its cancellation cascade is pending.
    pub(super) fn has_ended_ancestor(&self, instance_key: Key) -> bool {
        let mut current = instance_key;
        while let Some(parent) = self
            .state
            .instances
            .get(&current)
            .and_then(|i| i.parent_process_instance_key)
        {
            match self.state.instances.get(&parent) {
                Some(p)
                    if !matches!(
                        p.state,
                        ProcessInstanceState::Active | ProcessInstanceState::Suspended
                    ) =>
                {
                    return true;
                }
                Some(_) => current = parent,
                None => return false,
            }
        }
        false
    }

    /// The oldest live buffered message the subscription may still take:
    /// a lazy range over its (name, correlation key) index set, resumed from
    /// the instance's shared cursor (see `buffer_candidates`).
    pub(super) fn next_buffered_candidate(
        &mut self,
        subscription_key: Key,
        now: u64,
    ) -> Option<&state::BufferedMessage> {
        use std::ops::Bound;
        let subscription = self.state.message_subscriptions.get(&subscription_key)?;
        let instance_key = subscription.instance_key;
        // The instance's starting message (#2198): buffered on this partition
        // before the instance existed, so absent from its ledger.
        let start_message_key = subscription.start_message_key;
        let index_key = (
            subscription.message_name.clone(),
            subscription.correlation_key.clone(),
        );
        let set = self.state.buffered_by_correlation.get(&index_key)?;
        let cursor_key = (instance_key, index_key.0, index_key.1);
        let lower = match self.buffer_candidates.get(&cursor_key) {
            Some(&c) => Bound::Excluded(c),
            None => Bound::Unbounded,
        };
        let mut found = None;
        let mut last_skipped = None;
        for &entry in set.range((lower, Bound::Unbounded)) {
            #[cfg(test)]
            self.buffer_scan_count.set(self.buffer_scan_count.get() + 1);
            self.count_entries_examined(1);
            if self.state.buffered_messages.get(&entry.1).is_some_and(|m| {
                m.is_live_at(now)
                    && !m.correlated_instances.contains(&instance_key)
                    && !start_message_guard::is_starting_message(start_message_key, m.key)
            }) {
                found = Some(entry.1);
                break;
            }
            last_skipped = Some(entry);
        }
        if let Some(c) = last_skipped {
            self.buffer_candidates.insert(cursor_key, c);
        }
        self.state.buffered_messages.get(&found?)
    }

    /// Every buffered delivery this (message) partition has in flight to a
    /// remote instance and not yet seen acknowledged (#1949), rebuilt from
    /// durable state as the exact [`Event::RemoteMessageCorrelation`] that
    /// was first routed (same `delivery_key`). The host re-drives these
    /// periodically and after a restart or leader change, so a send — or an
    /// ack — lost to exhausted routing retries can never leave a
    /// subscription stuck awaiting it. Re-delivery is safe: the instance
    /// partition dedups on the delivery key and only re-sends its ack, and
    /// the ack is idempotent here. Ordered by subscription key.
    pub fn pending_buffered_deliveries(&self) -> Vec<Event> {
        self.state
            .message_subscriptions
            .values()
            .filter_map(|s| {
                let ack = s.awaiting_ack?;
                // A reserved message never expires while in flight, but a
                // reservation must never depend on that for liveness: if the
                // message is gone by ANY path, the delivery cannot be re-sent,
                // so the subscription would await an ack forever (#1949). It is
                // released instead, by an explicit ack this partition routes to
                // ITSELF: not consumed, subscription kept (a one-shot one is
                // re-opened) and offered its backlog again. Should the
                // instance in fact have taken the lost delivery, the next
                // offer is answered "not consumed, not waiting", which releases
                // that message and closes the subscription.
                let Some(message) = self.state.buffered_messages.get(&ack.message_key) else {
                    return Some(Event::MessageCorrelationAcknowledging {
                        subscription_key: s.key,
                        message_key: ack.message_key,
                        instance_key: s.instance_key,
                        accepted: true,
                        consumed: false,
                        deferred: true,
                        partition: self.partition_id,
                        target_partition: self.partition_id,
                        delivery_key: ack.delivery_key,
                        // A self-routed release: nothing was consumed, so
                        // there is no resolved consumption metadata.
                        element_id: None,
                    });
                };
                Some(Event::RemoteMessageCorrelation {
                    subscription_key: s.key,
                    message_key: ack.message_key,
                    instance_key: s.instance_key,
                    element_instance_key: s.element_instance_key,
                    element_id: s.element_id.clone(),
                    kind: s.kind.clone(),
                    variables: message.variables.clone(),
                    delivery_key: ack.delivery_key,
                    ack_partition: Some(self.partition_id),
                })
            })
            .collect()
    }

    /// The keyed cross-partition start dispatches this (sender) partition
    /// emitted whose delivery the target has not yet acknowledged (#2404),
    /// rebuilt from durable state as the exact
    /// [`Event::StartInstanceDispatched`] originally emitted. The host
    /// re-drives these, so a dispatch held only in memory when the sender
    /// restarted (or lost leadership) is not lost; the target deduplicates by
    /// delivery key and answers every delivery with
    /// [`Event::StartInstanceDispatchDelivered`]. Ordered by delivery key.
    pub fn pending_start_dispatches(&self) -> Vec<Event> {
        self.state
            .pending_start_dispatches
            .values()
            .cloned()
            .collect()
    }

    /// Whether the keyed start dispatch `delivery_key` is still awaiting its
    /// target's acknowledgement on this (sender) partition (#2404). The host
    /// checks it before every delivery attempt, so a queued or late retry of a
    /// dispatch already acknowledged — whose target dedup entry may since be
    /// unpinned and evicted — is never delivered again (r4786571325).
    pub fn is_start_dispatch_pending(&self, delivery_key: Key) -> bool {
        self.state
            .pending_start_dispatches
            .contains_key(&delivery_key)
    }

    /// The receipts this (target) partition gave to keyed start dispatches
    /// whose sender has not yet acknowledged them (#2404): every pinned
    /// start-dispatch ledger entry, rebuilt as the exact
    /// [`Event::StartInstanceDispatchDelivered`] that answered it. The host
    /// re-drives these, so a lost receipt or a lost
    /// [`Event::StartInstanceDispatchAcknowledged`] can never pin an entry
    /// forever: the sender answers every receipt. Ordered by applied order.
    pub fn pending_start_dispatch_receipts(&self) -> Vec<Event> {
        self.state
            .routed_deliveries
            .unacknowledged_start_dispatches()
            .map(|delivery_key| Event::StartInstanceDispatchDelivered {
                delivery_key,
                partition: self.partition_id,
            })
            .collect()
    }

    /// The answers this (instance) partition gave to ack-paced deliveries
    /// whose settlement it has not yet seen (#1949): every pinned receipt,
    /// rebuilt as the exact [`Event::MessageCorrelationAcknowledging`] that
    /// answered it. The host re-drives these, so a lost ack — or a lost
    /// [`Event::MessageCorrelationSettled`] — can never pin a receipt
    /// forever: the message partition applies the first ack it still awaits
    /// and answers every ack (duplicate or not) with a settlement. Ordered
    /// by applied order.
    pub fn pending_unsettled_receipts(&self) -> Vec<Event> {
        self.state
            .routed_deliveries
            .unsettled_receipts()
            .map(
                |(delivery_key, subscription_key, r)| Event::MessageCorrelationAcknowledging {
                    subscription_key,
                    message_key: r.message_key,
                    instance_key: r.instance_key,
                    accepted: r.accepted,
                    consumed: r.consumed,
                    deferred: r.deferred,
                    partition: self.partition_id,
                    target_partition: r.target_partition,
                    delivery_key,
                    element_id: r.element_id,
                },
            )
            .collect()
    }

    /// The resume handshakes this (instance) partition still owes a message
    /// partition (#1949): every cross-partition `Opening` subscription whose
    /// last buffered delivery was answered DEFERRED (`resume_pending`) and
    /// whose instance is no longer suspended. Rebuilt from durable state as
    /// the exact [`Event::MessageSubscriptionResuming`] the resume emits, so
    /// the host can re-drive a handshake lost to exhausted routing retries or
    /// a stop between `ResumeInstance` committing and its routing. Re-driving
    /// is idempotent on the message partition. The flag clears once the
    /// message partition confirms the handshake
    /// ([`Event::MessageSubscriptionResumed`]) or a later delivery to the
    /// subscription is answered without deferral. Empty while
    /// remote buffered delivery is off. Ordered by subscription key.
    pub fn pending_resume_handshakes(&self) -> Vec<Event> {
        if !self.remote_buffered_delivery_gate() {
            return Vec::new();
        }
        self.state
            .message_subscriptions
            .values()
            .filter(|s| {
                s.resume_pending
                    && s.state == state::MessageSubscriptionState::Opening
                    && state::subscription_partition(&s.correlation_key, self.num_partitions)
                        != self.partition_id
                    && self
                        .state
                        .instances
                        .get(&s.instance_key)
                        .is_some_and(|i| i.state == ProcessInstanceState::Active)
            })
            .map(|s| Event::MessageSubscriptionResuming {
                subscription_key: s.key,
                instance_key: s.instance_key,
                correlation_key: s.correlation_key.clone(),
                generation: s.resume_generation,
            })
            .collect()
    }

    /// One subscription's turn at the buffer (see
    /// [`Self::correlate_buffered_messages`]). Returns `true` when a LOCAL
    /// correlation advanced a token (the caller must drain before going on);
    /// a still-open local subscription is requeued for the next message. A
    /// remote subscription gets at most ONE delivery per turn (Zeebe
    /// `CORRELATING`, #1874): a one-shot kind settles; a kind that stays open
    /// awaits the instance partition's ack before the next message.
    pub(super) fn correlate_one_buffered(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        subscription_key: Key,
    ) -> bool {
        let now = self.now;
        let Some(subscription) = self
            .state
            .message_subscriptions
            .get(&subscription_key)
            .filter(|s| s.state == state::MessageSubscriptionState::Open)
        else {
            return false;
        };
        let instance_key = subscription.instance_key;
        let element_instance_key = subscription.element_instance_key;
        let element_id = subscription.element_id.clone();
        let kind = subscription.kind.clone();
        // A buffered message must never reach a child whose ancestor has
        // already ended (e.g. a top-level terminate end raced a call
        // activity): the pending cascade will terminate it, and a
        // correlation first could complete it instead (#1874).
        if self.has_ended_ancestor(instance_key) {
            return false;
        }
        // Zeebe `CORRELATING`: one buffered delivery in flight per
        // remote subscription until the instance partition acks it. A
        // one-shot re-opened by a deferral waits for the resume handshake
        // (#1949), which clears `deferred` before its re-offer runs.
        if subscription.awaiting_ack.is_some() || subscription.deferred {
            return false;
        }
        let local = state::partition_of(instance_key) == self.partition_id;
        // Rolling-upgrade gate (#1949): until every replica can apply
        // ack-paced delivery, a remote subscription takes nothing (the
        // pre-#1949 local-only behaviour) — the message stays buffered.
        if !local && !self.remote_buffered_delivery_gate() {
            return false;
        }
        let Some(message) = self.next_buffered_candidate(subscription_key, now) else {
            return false;
        };
        let message_key = message.key;
        let variables = message.variables.clone();
        if local
            && (self.element_is_halted(instance_key, element_instance_key)
                || self.subscription_frozen(instance_key, element_instance_key)
                || self
                    .state
                    .instances
                    .get(&instance_key)
                    .is_none_or(|i| i.state != ProcessInstanceState::Active))
        {
            return false;
        }
        self.emit(
            log,
            Event::BufferedMessageCorrelated {
                message_key,
                partition: self.partition_id,
                subscription_key,
                instance_key,
            },
        );
        if local {
            self.advance_correlated_token(
                log,
                queue,
                subscription_key,
                message_key,
                instance_key,
                element_instance_key,
                element_id,
                kind,
                &variables,
            );
            if self
                .state
                .message_subscriptions
                .get(&subscription_key)
                .is_some_and(|s| s.state == state::MessageSubscriptionState::Open)
            {
                self.buffer_requeue.push_back(subscription_key);
            }
            return true;
        }
        let delivery_key = self.mint_key();
        self.emit(
            log,
            Event::RemoteMessageCorrelation {
                subscription_key,
                message_key,
                instance_key,
                element_instance_key,
                element_id,
                kind,
                variables,
                delivery_key,
                ack_partition: Some(self.partition_id),
            },
        );
        // A remote delivery advances nothing here, so there is nothing to
        // drain. Every buffered remote delivery — one-shot or persistent —
        // is ack-paced (#1949): the reservation stays in flight until the
        // instance partition says whether the token consumed it, and a
        // persistent subscription gets the next message only once it does.
        false
    }

    /// Emits the ack an ack-paced `CorrelateMessageSubscription` owes the
    /// message partition (#1874, Zeebe `CORRELATING`), after the command has
    /// fully drained. Accepted = the token took the message AND the
    /// subscription still waits for more (its scope survived); otherwise the
    /// message partition stops this subscription and the backlog stays
    /// buffered for others.
    pub(super) fn emit_pending_correlation_ack(&mut self, log: &mut Vec<Event>) {
        if let Some(ack) = self.pending_correlation_ack.take() {
            self.emit_correlation_ack(log, ack);
        }
    }

    /// The single canonical derivation of an ack-paced delivery's answer
    /// (#1949), from the instance partition's DURABLE subscription record —
    /// so a first delivery and any re-driven duplicate are answered
    /// identically:
    ///
    /// - `consumed`: the token took this message — a persistent subscription
    ///   recorded it in `correlated_message_keys`; a one-shot one settled
    ///   (`Correlated`), which only this delivery can have done because the
    ///   message partition sends a one-shot subscription exactly one.
    /// - `accepted`: consumed AND the subscription still waits (`Opening`).
    /// - `deferred`: not consumed because the instance is suspended while
    ///   its scope still waits.
    pub(super) fn emit_correlation_ack(
        &mut self,
        log: &mut Vec<Event>,
        ack: PendingCorrelationAck,
    ) {
        let subscription = self.state.message_subscriptions.get(&ack.subscription_key);
        // Gather the durable facts; the decision is the pure kernel's.
        let facts = ack_outcome::AckFacts {
            subscription_present: subscription.is_some(),
            stays_open: subscription.is_some_and(|s| s.kind.stays_open_after_trigger()),
            message_recorded: subscription
                .is_some_and(|s| s.correlated_message_keys.contains(&ack.message_key)),
            correlated: subscription
                .is_some_and(|s| s.state == state::MessageSubscriptionState::Correlated),
            opening: subscription
                .is_some_and(|s| s.state == state::MessageSubscriptionState::Opening),
            instance_suspended: self.instance_is_halted(ack.instance_key),
        };
        let outcome = ack_outcome::ack_outcome(facts);
        // The RESOLVED consumption element (#2037), read from this
        // partition's durable state now — after any migration that ran
        // between the message partition's reservation and this consumption
        // re-pointed the subscription. v2 output only (#2037): before the
        // cluster-wide `message-correlation-ack-v2` latch the legacy v1 ack
        // is emitted unchanged, so no member lacking v2 receives it.
        let element_id = if self.state.message_correlation_ack_v2_latched {
            subscription.map(|s| s.element_id.clone())
        } else {
            None
        };
        let receipt = state::CorrelationReceipt {
            accepted: outcome.accepted,
            consumed: outcome.consumed,
            deferred: outcome.deferred,
            message_key: ack.message_key,
            instance_key: ack.instance_key,
            target_partition: ack.target_partition,
            element_id,
        };
        self.emit_receipt(log, &ack, receipt);
    }

    /// Emits `receipt` as the answer to `ack`'s delivery. Applying it records
    /// the receipt durably under the delivery key (first write wins), so
    /// every later duplicate is answered with this same outcome (#1949).
    pub(super) fn emit_receipt(
        &mut self,
        log: &mut Vec<Event>,
        ack: &PendingCorrelationAck,
        receipt: state::CorrelationReceipt,
    ) {
        self.emit(
            log,
            Event::MessageCorrelationAcknowledging {
                subscription_key: ack.subscription_key,
                message_key: ack.message_key,
                instance_key: ack.instance_key,
                accepted: receipt.accepted,
                consumed: receipt.consumed,
                deferred: receipt.deferred,
                partition: self.partition_id,
                target_partition: ack.target_partition,
                delivery_key: ack.delivery_key,
                element_id: receipt.element_id,
            },
        );
    }

    /// The resume handshake (#1949): a resumed instance's subscriptions are
    /// offered their buffered backlog again — a delivery deferred while it
    /// was suspended would otherwise wait for the next publication. A LOCAL
    /// canonical subscription is requeued for this command's quiescent pass;
    /// a cross-partition one is announced to its message partition with an
    /// [`Event::MessageSubscriptionResuming`] (only while remote buffered
    /// delivery is enabled: a legacy peer does not know the command, and
    /// without remote delivery nothing was deferred). Ordered by
    /// subscription key.
    pub(super) fn reoffer_buffered_after_resume(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
    ) {
        // Rolling-upgrade gate (#2012): BOTH re-offers are new in #1949, so a
        // pre-#1949 replica resuming the same instance only emits
        // `ProcessInstanceResumed`. Gating only the remote handshake would let
        // an upgraded replica consume a LOCAL backlog its legacy peer leaves
        // buffered — replicas diverging on the same committed command.
        if !self.remote_buffered_delivery_gate() {
            return;
        }
        let mut remote = Vec::new();
        for s in self.state.message_subscriptions.values() {
            if s.instance_key != instance_key {
                continue;
            }
            match s.state {
                state::MessageSubscriptionState::Open => self.buffer_requeue.push_back(s.key),
                state::MessageSubscriptionState::Opening
                    if state::subscription_partition(&s.correlation_key, self.num_partitions)
                        != self.partition_id =>
                {
                    remote.push(s.key);
                }
                _ => {}
            }
        }
        for subscription_key in remote {
            self.emit_subscription_resuming(log, subscription_key);
        }
    }

    /// Emits the [`Event::MessageSubscriptionResuming`] handshake for the
    /// (instance-partition) `Opening` record `subscription_key`.
    pub(super) fn emit_subscription_resuming(
        &mut self,
        log: &mut Vec<Event>,
        subscription_key: Key,
    ) {
        let Some(s) = self.state.message_subscriptions.get(&subscription_key) else {
            return;
        };
        if s.state != state::MessageSubscriptionState::Opening {
            return;
        }
        let event = Event::MessageSubscriptionResuming {
            subscription_key,
            instance_key: s.instance_key,
            correlation_key: s.correlation_key.clone(),
            generation: s.resume_generation,
        };
        self.emit(log, event);
    }

    /// Records a correlation against a subscription whose **instance lives on this
    /// partition** and advances its parked token: emits [`Event::MessageCorrelated`]
    /// (settling the subscription unless it is a non-interrupting boundary), merges
    /// the message's `variables`, then enqueues the catch/boundary outcome. Shared
    /// by the inline local correlation in `CorrelateMessage` and the
    /// `CorrelateMessageSubscription` continuation routed back from a message
    /// partition, so both produce identical token-advance behaviour.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn advance_correlated_token(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        subscription_key: Key,
        message_key: Key,
        instance_key: Key,
        element_instance_key: Key,
        element_id: ElementId,
        kind: state::MessageSubscriptionKind,
        variables: &BTreeMap<String, Value>,
    ) {
        self.emit(
            log,
            Event::MessageCorrelated {
                subscription_key,
                message_key,
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
                variables: variables.clone(),
                boundary_element_id: match &kind {
                    state::MessageSubscriptionKind::InterruptingBoundary {
                        boundary_element_id,
                    }
                    | state::MessageSubscriptionKind::NonInterruptingBoundary {
                        boundary_element_id,
                    } => Some(boundary_element_id.clone()),
                    state::MessageSubscriptionKind::IntermediateCatch
                    | state::MessageSubscriptionKind::EventSubProcess { .. } => None,
                },
            },
        );
        // The message's variables (if any) are merged into the correlated
        // instance before its token advances, propagating from the catching
        // element's enclosing (flow) scope upward (nearest defining ancestor,
        // else root). Root-only instances collapse to the flat `VariablesUpdated`.
        self.merge_event_payload(log, instance_key, element_instance_key, &kind, variables);

        match kind {
            // Catch event: completing it resumes the token along its own outgoing
            // flow.
            state::MessageSubscriptionKind::IntermediateCatch => {
                queue.push_back(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id,
                });
            }
            // Boundary subscription: interrupt the attached activity (a service
            // task or sub-process), then run the boundary event's outgoing flow.
            // `element_instance_key`/`element_id` are the activity here.
            state::MessageSubscriptionKind::InterruptingBoundary {
                boundary_element_id,
            } => {
                let scope = self.scope_of(instance_key, element_instance_key);
                self.interrupt_activity_via_boundary(
                    log,
                    instance_key,
                    element_instance_key,
                    &element_id,
                );
                queue.push_back(Step::Activate {
                    instance_key,
                    element_id: boundary_element_id,
                    scope,
                    via: None,
                });
            }
            // Non-interrupting boundary subscription: leave the activity (and its
            // job) running and spawn a parallel token along the boundary event's
            // outgoing flow, in the activity's scope. The subscription stays open
            // (its applier does not settle it), so the next matching message spawns
            // another token.
            state::MessageSubscriptionKind::NonInterruptingBoundary {
                boundary_element_id,
            } => {
                queue.push_back(Step::Activate {
                    instance_key,
                    element_id: boundary_element_id,
                    scope: self.scope_of(instance_key, element_instance_key),
                    via: None,
                });
            }
            state::MessageSubscriptionKind::EventSubProcess {
                esp_element_id,
                interrupting,
            } => {
                self.trigger_event_subprocess(
                    log,
                    queue,
                    instance_key,
                    element_instance_key,
                    esp_element_id,
                    interrupting,
                );
            }
        }
    }

    /// Advances a token whose signal subscription just correlated, mirroring
    /// [`Self::advance_correlated_token`] but for signals (name-only, always
    /// local). Emits [`Event::SignalCorrelated`] + variable merge, then queues
    /// the catch completion or boundary interrupt/spawn.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn advance_signal_correlated_token(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        subscription_key: Key,
        signal_key: Key,
        instance_key: Key,
        element_instance_key: Key,
        element_id: ElementId,
        kind: state::MessageSubscriptionKind,
        variables: &BTreeMap<String, Value>,
    ) {
        self.emit(
            log,
            Event::SignalCorrelated {
                subscription_key,
                signal_key,
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
            },
        );
        self.merge_event_payload(log, instance_key, element_instance_key, &kind, variables);

        match kind {
            state::MessageSubscriptionKind::IntermediateCatch => {
                queue.push_back(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id,
                });
            }
            state::MessageSubscriptionKind::InterruptingBoundary {
                boundary_element_id,
            } => {
                let scope = self.scope_of(instance_key, element_instance_key);
                self.interrupt_activity_via_boundary(
                    log,
                    instance_key,
                    element_instance_key,
                    &element_id,
                );
                queue.push_back(Step::Activate {
                    instance_key,
                    element_id: boundary_element_id,
                    scope,
                    via: None,
                });
            }
            state::MessageSubscriptionKind::NonInterruptingBoundary {
                boundary_element_id,
            } => {
                queue.push_back(Step::Activate {
                    instance_key,
                    element_id: boundary_element_id,
                    scope: self.scope_of(instance_key, element_instance_key),
                    via: None,
                });
            }
            state::MessageSubscriptionKind::EventSubProcess {
                esp_element_id,
                interrupting,
            } => {
                self.trigger_event_subprocess(
                    log,
                    queue,
                    instance_key,
                    element_instance_key,
                    esp_element_id,
                    interrupting,
                );
            }
        }
    }

    /// Re-arm a fired repeating cycle timer (a non-interrupting boundary or a
    /// non-interrupting event sub-process timer) for its next interval and emit
    /// the outcome into `log`: the next `TimerCreated`, nothing once a bounded
    /// `Rn/…` cycle is exhausted (#1596), or — when the cycle's FEEL expression
    /// no longer evaluates — the host's `EXTRACT_VALUE_ERROR` (#1398) carrying a
    /// [`state::IoMappingRedrive::TimerCycleRearm`] descriptor, so resolution
    /// retries exactly this re-arm with the partially consumed repetition count.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn rearm_fired_cycle(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        kind: state::TimerKind,
        previous_due_at: u64,
        remaining: Option<u32>,
    ) {
        for event in self.cycle_rearm_events(
            instance_key,
            element_instance_key,
            element_id,
            kind,
            previous_due_at,
            remaining,
        ) {
            self.emit(log, event);
        }
    }

    /// The single canonical cycle re-arm (#1596 review), shared by the timer
    /// fire path and the [`Step::RetryTimerCycleRearm`] incident redrive so
    /// both schedule from the same base with the same remaining count.
    pub(super) fn cycle_rearm_events(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        kind: state::TimerKind,
        previous_due_at: u64,
        remaining: Option<u32>,
    ) -> Vec<Event> {
        let rearmed = match &kind {
            state::TimerKind::NonInterruptingBoundary {
                boundary_element_id,
            } => self.rearm_boundary_cycle_timer(
                instance_key,
                element_instance_key,
                &element_id,
                boundary_element_id,
                previous_due_at,
                remaining,
            ),
            state::TimerKind::EventSubProcess {
                esp_element_id,
                interrupting: false,
            } => self.rearm_event_subprocess_timer(
                instance_key,
                element_instance_key,
                &element_id,
                esp_element_id,
                previous_due_at,
                remaining,
            ),
            // One-shot / interrupting timers never re-arm.
            _ => Ok(None),
        };
        match rearmed {
            Ok(event) => event.into_iter().collect(),
            Err(failure) => vec![self.expression_incident(
                instance_key,
                element_instance_key,
                element_id,
                failure,
                Some(state::IoMappingRedrive::TimerCycleRearm {
                    kind,
                    previous_due_at,
                    remaining,
                }),
            )],
        }
    }

    /// Re-arm a fired non-interrupting boundary cycle for its next interval.
    /// A FEEL cycle re-evaluates against current variables; a static cycle
    /// keeps its parsed interval. `Ok(None)` when the boundary is not a
    /// repeating cycle or a bounded cycle is exhausted (#1596).
    pub(super) fn rearm_boundary_cycle_timer(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        boundary_element_id: &str,
        previous_due_at: u64,
        remaining: Option<u32>,
    ) -> Result<Option<Event>, expression::Failure> {
        let Some(ElementKind::TimerBoundaryEvent {
            duration_millis,
            repeating: true,
            ..
        }) = self.element_kind(instance_key, boundary_element_id)
        else {
            return Ok(None);
        };
        let Some(repetitions) = rearm_repetitions(remaining) else {
            return Ok(None);
        };
        let timer_def = self.timer_def_of(instance_key, boundary_element_id);
        let vars = self.variables_for_element(instance_key, element_instance_key);
        let next_due_at =
            self.resolve_cycle_rearm(&vars, timer_def.as_ref(), previous_due_at, duration_millis)?;
        Ok(Some(Event::TimerCreated {
            timer_key: self.mint_key(),
            instance_key,
            element_instance_key,
            element_id: element_id.to_string(),
            due_at: next_due_at,
            kind: state::TimerKind::NonInterruptingBoundary {
                boundary_element_id: boundary_element_id.to_string(),
            },
            repetitions,
        }))
    }

    /// LEGACY (#1676, the pre-`event-gateway-runtime-v1` path, #2004):
    /// withdraws the losing siblings of an event-based gateway's deferred choice.
    ///
    /// An event-based gateway routes into several intermediate catch events and
    /// arms them all at once (its completion takes every outgoing flow). The
    /// first event to occur wins: this helper is called when that winning catch
    /// event completes and tears down the *other* targets of the same gateway —
    /// cancelling every armed timer and open (message/signal/conditional)
    /// subscription resting on each losing sibling, then completing its element
    /// instance so its token is consumed without taking an outgoing flow. Only
    /// active sibling instances in the same token `scope` are withdrawn, so a
    /// gateway reached again on a loop only ever withdraws the current race.
    ///
    /// Returns an empty vec — the overwhelmingly common path — when `winner`
    /// is not the immediate target of an event-based gateway, or when its owning
    /// gateway is ambiguous (more than one event-based gateway routes into the
    /// same catch event), in which case no siblings are withdrawn.
    pub(super) fn withdraw_event_gateway_siblings(
        &self,
        instance_key: Key,
        winner_eik: Key,
        winner_element_id: &str,
        scope: Key,
    ) -> Vec<Event> {
        let Some(def) = self.process_of_instance(instance_key) else {
            return Vec::new();
        };
        // Cheap kind check first: a completing task, gateway, or start/end
        // event is never a race winner, so it must not pay for the index.
        if !is_intermediate_catch(def, winner_element_id) {
            return Vec::new();
        }
        // One indexed pass over the definition, shared by the winner lookup
        // and sibling discovery (O(V + E), not a full rescan per branch).
        let race_index = event_gateway_race_index(def);
        let Some(owner) = race_index.owner_of(winner_element_id) else {
            return Vec::new();
        };
        let sibling_ids: Vec<&str> = race_index
            .members_of(owner)
            .into_iter()
            .filter(|id| *id != winner_element_id)
            .collect();
        if sibling_ids.is_empty() {
            return Vec::new();
        }
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Vec::new();
        };
        // Every active element instance of a losing sibling in this token scope.
        // Sorted by element-instance key for a deterministic, replay-stable log.
        // The winner's race (#1676): when it was armed by a recorded gateway
        // activation, only catches of that SAME activation are its siblings —
        // another activation of the gateway in this scope races on its own.
        // A catch armed before races were journaled carries none and falls back
        // to the element-id + scope match.
        let race = instance.races.get(&winner_eik).copied();
        let mut losers: Vec<(Key, String)> = instance
            .active
            .iter()
            .filter(|(eik, eid)| {
                **eik != winner_eik
                    && sibling_ids.contains(&eid.as_str())
                    && self.scope_of(instance_key, **eik) == scope
                    && race.is_none_or(|r| instance.races.get(eik) == Some(&r))
                    // Never withdraw a catch the new runtime activated from a
                    // recorded gateway trigger (#2047 review): it is no member
                    // of any legacy race.
                    && !self.is_triggered_catch(instance_key, **eik)
            })
            .map(|(eik, eid)| (*eik, eid.clone()))
            .collect();
        losers.sort_by_key(|(eik, _)| *eik);

        let mut events = Vec::new();
        for (eik, eid) in losers {
            events.extend(self.withdraw_catch_instance(instance_key, eik, eid));
        }
        events
    }

    /// Withdraws one armed intermediate-catch element instance: cancels every
    /// timer and (message/signal/conditional) subscription resting on it, then
    /// completes it without taking an outgoing flow. The single implementation
    /// shared by the event-based gateway's deferred choice (a losing sibling)
    /// and migration (an unmapped race member, whose subscriptions Zeebe
    /// deletes).
    pub(crate) fn withdraw_catch_instance(
        &self,
        instance_key: Key,
        eik: Key,
        eid: String,
    ) -> Vec<Event> {
        // A catch parked on a start-listener job or an activation incident
        // carries that work on its root: cancel/resolve it too (#1554).
        let mut events = self.boundary_root_teardown_events(instance_key, eik);
        events.extend(self.cancel_all_timers_on(eik));
        events.extend(self.cancel_all_subscriptions_on(eik));
        events.extend(self.cancel_all_signal_subscriptions_on(eik));
        events.extend(self.cancel_all_conditional_subscriptions_on(eik));
        events.push(Event::ElementCompleting {
            instance_key,
            element_instance_key: eik,
            element_id: eid.clone(),
        });
        events.push(Event::ElementCompleted {
            instance_key,
            element_instance_key: eik,
            element_id: eid,
            ended_at: 0,
        });
        events
    }

    /// Opens an event-based gateway's owned subscriptions (#1963 / #2004,
    /// Zeebe `EventBasedGatewayProcessor.onActivate` →
    /// `BpmnEventSubscriptionBehavior.subscribeToEvents`): one per outgoing
    /// catch target, in outgoing-flow (document) order, each resting on the
    /// GATEWAY's element instance and tagged with the target catch element id.
    /// Returns the events plus the first conditional target whose condition
    /// already holds — that one triggers at once, exactly as a conditional
    /// catch reached with a true condition passes straight through.
    pub(super) fn open_event_gateway_subscriptions(
        &mut self,
        instance_key: Key,
        gateway_eik: Key,
        gateway_id: &str,
        vars: &BTreeMap<String, Value>,
    ) -> Result<(Vec<Event>, Option<ElementId>), expression::Failure> {
        let targets: Vec<crate::model::Element> = self
            .process_of_instance(instance_key)
            .map(|def| {
                def.event_gateway_targets(gateway_id)
                    .into_iter()
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let mut events = vec![Event::EventGatewaySubscriptionsOpened {
            instance_key,
            gateway_element_instance_key: gateway_eik,
            gateway_element_id: gateway_id.to_string(),
            catch_element_ids: targets.iter().map(|t| t.id.clone()).collect(),
        }];
        let mut already_true = None;
        for target in &targets {
            if let ElementKind::ConditionalIntermediateCatchEvent { condition } = &target.kind {
                if already_true.is_none()
                    && matches!(crate::feel::eval_bool(condition, vars), Ok(true))
                {
                    already_true = Some(target.id.clone());
                }
            }
            events.extend(self.arm_catch_event(instance_key, gateway_eik, vars, target)?);
        }
        Ok((events, already_true))
    }

    /// Whether `element_instance_key` is a catch activated by its event-based
    /// gateway's recorded trigger (#2004): its event already occurred, so it
    /// completes instead of subscribing.
    pub(super) fn is_triggered_catch(&self, instance_key: Key, element_instance_key: Key) -> bool {
        self.triggered_catch_payload(instance_key, element_instance_key)
            .is_some()
    }

    /// The recorded trigger payload of a catch the gateway-owned trigger path
    /// activated (#2004, #2047 review), or `None` for any other element.
    pub(super) fn triggered_catch_payload(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Option<&BTreeMap<String, Value>> {
        self.state.instances.get(&instance_key).and_then(|i| {
            i.gateway_triggers
                .values()
                .find(|t| t.catch_element_instance_key == element_instance_key)
                .map(|t| &t.variables)
        })
    }

    /// The element id of `element_instance_key` when it is an ACTIVE
    /// event-based gateway and `catch_id` names another element — i.e. a
    /// `Step::Complete` carrying a fired gateway-owned subscription (its
    /// element instance is the gateway, its element id the target catch).
    pub(super) fn event_gateway_trigger_target(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        catch_id: &str,
    ) -> Option<ElementId> {
        let gateway_id = self
            .state
            .instances
            .get(&instance_key)?
            .active
            .get(&element_instance_key)?;
        (gateway_id != catch_id
            && matches!(
                self.element_kind(instance_key, gateway_id),
                Some(ElementKind::EventBasedGateway)
            ))
        .then(|| gateway_id.clone())
    }

    /// A gateway-owned subscription fired (#2004, Zeebe
    /// `EventBasedGatewayProcessor.onComplete`): record the trigger on the
    /// gateway (first trigger wins — the [`event_gateway_trigger`] kernel),
    /// delete every other subscription it owns, and complete the gateway. Its
    /// completion activates the triggered catch directly
    /// ([`Engine::take_completion_flows`]); no flow is taken between them.
    pub(super) fn trigger_event_gateway(
        &mut self,
        instance_key: Key,
        gateway_eik: Key,
        gateway_id: ElementId,
        catch_id: ElementId,
    ) -> (Vec<Event>, Vec<Step>) {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return (Vec::new(), Vec::new());
        };
        let targets = instance
            .gateway_subscriptions
            .get(&gateway_eik)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let catch = targets.iter().position(|t| *t == catch_id);
        let already = instance.gateway_triggers.contains_key(&gateway_eik);
        if event_gateway_trigger::decide(targets.len(), catch, already)
            == event_gateway_trigger::GatewayTrigger::Reject
        {
            return (Vec::new(), Vec::new());
        }
        let catch_element_instance_key = self.mint_key();
        let variables = self
            .gateway_trigger_payloads
            .remove(&(instance_key, gateway_eik))
            .unwrap_or_default();
        let mut events = vec![Event::EventGatewayTriggered {
            instance_key,
            gateway_element_instance_key: gateway_eik,
            catch_element_id: catch_id,
            catch_element_instance_key,
            variables,
        }];
        events.extend(self.cancel_all_timers_on(gateway_eik));
        events.extend(self.cancel_all_subscriptions_on(gateway_eik));
        events.extend(self.cancel_all_signal_subscriptions_on(gateway_eik));
        events.extend(self.cancel_all_conditional_subscriptions_on(gateway_eik));
        (
            events,
            vec![Step::Complete {
                instance_key,
                element_instance_key: gateway_eik,
                element_id: gateway_id,
            }],
        )
    }

    /// Resolves the matching link *catch* element for a link *throw*: the
    /// [`LinkIntermediateCatchEvent`](crate::model::ElementKind::LinkIntermediateCatchEvent)
    /// with the same `link_name` in the same scope (`parent`) as the throw. Deploy
    /// validation guarantees a matching, unique, **same-scope** catch exists (a
    /// cross-scope or empty-named pairing is rejected at deploy), so a well-formed
    /// model always resolves. Only a same-scope catch is returned: activating a
    /// different-scope catch in the throw's runtime scope would corrupt variable
    /// scoping, so that is never done. Returns the catch element id, or `None`
    /// when the process/element is unknown or (defensively) no same-scope catch
    /// exists.
    pub(super) fn resolve_link_catch(
        &self,
        instance_key: Key,
        throw_id: &str,
        link_name: &str,
    ) -> Option<String> {
        let def = self.process_of_instance(instance_key)?;
        let throw_parent = def.element(throw_id).and_then(|e| e.parent.clone());
        for element in def.elements.values() {
            if let ElementKind::LinkIntermediateCatchEvent { link_name: name } = &element.kind {
                if name == link_name && element.parent == throw_parent {
                    return Some(element.id.clone());
                }
            }
        }
        None
    }
}

/// Whether `element_id` is an intermediate catch event — the only element
/// class that takes part in an event-based gateway's deferred choice.
pub(crate) fn is_intermediate_catch(
    def: &crate::model::ProcessDefinition,
    element_id: &str,
) -> bool {
    // Delegates to the one shared classification (#2076). Callers such as
    // `event_gateway_race_index` add the legacy race model's extra
    // single-incoming requirements on top; `event_gateway_targets` does not
    // (Zeebe subscribes on every catch target) — an intended difference.
    def.elements
        .get(element_id)
        .is_some_and(|e| e.kind.is_intermediate_catch())
}

/// One O(V + E) pass over a definition's flow graph indexing which catch
/// events race in which event-based gateway's deferred choice, so a caller
/// resolving many catches (runtime sibling withdrawal, migration) pays the
/// scan once instead of per catch. Catches with no unambiguous owning gateway
/// are simply absent from the map — the one definition of "race membership"
/// shared by the runtime withdrawal of losing siblings and by migration
/// (#1554), so the two can never disagree:
///
/// * `catch_id` must be an intermediate catch event (a malformed model routing a
///   gateway into e.g. a service task must never have that node force-completed,
///   which would orphan its job);
/// * it must have exactly one incoming flow — otherwise its token may not have
///   arrived via the gateway;
/// * exactly one event-based gateway may route into it — otherwise the owning
///   race is ambiguous;
/// * that gateway must itself have exactly one incoming flow — otherwise several
///   concurrent activations could arm several instances of each sibling in one
///   scope, and siblings (matched by element id + scope) could not be isolated.
pub(crate) struct EventGatewayRaceIndex<'a> {
    owners: BTreeMap<&'a str, &'a crate::model::Element>,
}

impl<'a> EventGatewayRaceIndex<'a> {
    /// The gateway `catch_id` races in, or `None` when it is not an
    /// unambiguous race member.
    pub(crate) fn owner_of(&self, catch_id: &str) -> Option<&'a crate::model::Element> {
        self.owners.get(catch_id).copied()
    }

    /// The catch events racing in `owner`'s deferred choice, in declaration
    /// order (non-catch targets are never part of the race).
    pub(crate) fn members_of(&self, owner: &crate::model::Element) -> Vec<&'a str> {
        let mut members: Vec<&'a str> = Vec::new();
        for flow in &owner.outgoing {
            if let Some((id, _)) = self
                .owners
                .get_key_value(flow.to.as_str())
                .filter(|(_, o)| o.id == owner.id)
            {
                if !members.contains(id) {
                    members.push(id);
                }
            }
        }
        members
    }
}

/// Indexes every catch element's owning event-based gateway in one traversal
/// of the definition: incoming-flow counts first, then a single pass over the
/// gateways' outgoing flows recording each catch's owner — O(V + E) total,
/// where per-catch owner lookups would each rescan the whole graph (O(C ×
/// (V + E)) on catch-heavy models).
pub(crate) fn event_gateway_race_index(
    def: &crate::model::ProcessDefinition,
) -> EventGatewayRaceIndex<'_> {
    let mut incoming: BTreeMap<&str, usize> = BTreeMap::new();
    for element in def.elements.values() {
        for flow in &element.outgoing {
            *incoming.entry(flow.to.as_str()).or_default() += 1;
        }
    }
    let mut owners: BTreeMap<&str, &crate::model::Element> = BTreeMap::new();
    for gateway in def.elements.values() {
        if !matches!(gateway.kind, ElementKind::EventBasedGateway)
            || incoming.get(gateway.id.as_str()).copied().unwrap_or(0) != 1
        {
            continue;
        }
        for flow in &gateway.outgoing {
            let catch = flow.to.as_str();
            if !is_intermediate_catch(def, catch) || incoming.get(catch).copied().unwrap_or(0) != 1
            {
                continue;
            }
            // incoming(catch) == 1 makes this gateway's flow the catch's only
            // incoming flow, so no second gateway can claim it — a second
            // claimant would itself be a second incoming flow. The ambiguity
            // checks therefore reduce to the two incoming-count requirements.
            let previous = owners.insert(catch, gateway);
            debug_assert!(
                previous.is_none(),
                "catch {catch} claimed by two event-based gateways"
            );
        }
    }
    EventGatewayRaceIndex { owners }
}

/// Open conditional subscription keys grouped by owning instance, snapshotted
/// once per broadcast continuation chain (see `Engine::conditional_index`). Subscriptions minted
/// later have keys above `watermark` and are found by a range scan; removed or
/// settled ones are filtered by the caller's state re-check.
#[derive(Debug)]
pub(super) struct ConditionalIndex {
    pub(super) watermark: Option<Key>,
    pub(super) by_instance: BTreeMap<Key, Vec<Key>>,
}

impl ConditionalIndex {
    pub(super) fn build(
        subs: &crate::shared_map::SharedMap<Key, state::ConditionalSubscription>,
    ) -> Self {
        let mut by_instance: BTreeMap<Key, Vec<Key>> = BTreeMap::new();
        for (key, sub) in subs {
            #[cfg(test)]
            super::resolve::note_conditional_index_build_visit();
            if sub.state == state::MessageSubscriptionState::Open {
                by_instance.entry(sub.instance_key).or_default().push(*key);
            }
        }
        Self {
            watermark: subs.keys().next_back().copied(),
            by_instance,
        }
    }

    /// Index every subscription keyed above the watermark, then move the
    /// watermark to the current maximum key. Keys are minted monotonically, so
    /// each subscription is absorbed exactly once.
    pub(super) fn absorb_fresh(
        &mut self,
        subs: &crate::shared_map::SharedMap<Key, state::ConditionalSubscription>,
    ) {
        let fresh = match self.watermark {
            Some(w) => subs.range((std::ops::Bound::Excluded(w), std::ops::Bound::Unbounded)),
            None => subs.range(..),
        };
        for (key, sub) in fresh {
            if sub.state == state::MessageSubscriptionState::Open {
                self.by_instance
                    .entry(sub.instance_key)
                    .or_default()
                    .push(*key);
            }
            self.watermark = Some(*key);
        }
    }
}
