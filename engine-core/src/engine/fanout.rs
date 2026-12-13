//! Chunked fan-out collectors (#2578; the decisions live in the pure kernel
//! [`super::fanout_budget`]).
//!
//! - Truncating fan-outs (`ActivateJobs*`, `ExpireJobs*`, `TriggerTimers`)
//!   pick at most the cap per command through
//!   [`Engine::earliest_first_within_cap`]; the rest stays due for the next
//!   tick.
//! - `BroadcastSignal` and `CancelInstance` process one chunk and record a
//!   [`state::FanoutContinuation`] (durable engine state); the leader's tick
//!   proposes [`Command::ContinueFanout`] for each pending entry until the
//!   chain clears it.
//!
//! Below the cap every path is byte-identical to the pre-#2578 engine.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::{fanout_budget, Engine, EngineError, Step};
use crate::event::Event;
use crate::model::{ElementId, Value};
use crate::state::{self, Key, ProcessInstanceState};

/// The journal bytes one fan-out chunk may emit (#2584): an eighth of the
/// atomic journal frame, the same share the Raft admission bound
/// (`nano-server-raft`'s `ENTRY_OUTPUT_AMPLIFICATION`) leaves each command
/// of an entry, so a byte-chunked broadcast never needs more than its share
/// of the entry's frame.
pub const MAX_FANOUT_EMITTED_BYTES_PER_COMMAND: u64 =
    super::install_stage::MAX_ATOMIC_FRAME_BYTES / 8;

/// How many copies of a signal's payload one recipient journals at most
/// (#2584), with headroom: the payload variable records, a boundary's or
/// event-based gateway's staged local copy and its propagation (measured at
/// just over three for a gateway), plus the one copy the chunk's
/// continuation record carries to the next chunk (a chunk has at least one
/// recipient, so charging it per recipient covers it). Not assumed:
/// `engine::tests::fanout_bytes` measures every receiving shape against it.
pub const SIGNAL_PAYLOAD_COPIES_PER_RECIPIENT: u64 = 6;

/// The payload-independent journal bytes one signal recipient emits at most
/// (#2584): its correlation, element and flow records. Measured by the same
/// regression as [`SIGNAL_PAYLOAD_COPIES_PER_RECIPIENT`].
pub const SIGNAL_RECIPIENT_OVERHEAD_BYTES: u64 = 16 * 1024;

/// The extra payload copies each input or output mapping of a receiving
/// element can journal (#2584 review): a mapping may copy the whole payload
/// into its own target, recorded where it is written and again where it
/// propagates. Measured by `engine::tests::fanout_bytes`.
pub const SIGNAL_PAYLOAD_COPIES_PER_MAPPING: u64 = 2;

/// The payload-independent journal bytes one element instance an
/// interrupting signal trigger tears down emits at most (#2584 review): its
/// termination and the cancellation of its job, user task, timers and
/// subscriptions. Measured by `engine::tests::fanout_bytes`.
pub const SIGNAL_TORN_DOWN_ELEMENT_BYTES: u64 = 4 * 1024;

const _: () = assert!(
    MAX_FANOUT_EMITTED_BYTES_PER_COMMAND > 0
        && MAX_FANOUT_EMITTED_BYTES_PER_COMMAND < super::install_stage::MAX_ATOMIC_FRAME_BYTES
);

/// The records one cancel chunk cancels, in emission order.
const CANCEL_PHASES: usize = 7;

impl Engine {
    /// Selects at most the fan-out cap of `items` (`(deadline, key)`), oldest
    /// deadline first with ties broken by key, and returns their keys in
    /// ascending key order (the pre-#2578 emission order), so a backlog
    /// larger than the cap drains over successive ticks without starvation
    /// and every replica picks the same subset.
    pub(super) fn earliest_first_within_cap(&self, items: Vec<(u64, Key)>) -> Vec<Key> {
        let take = fanout_budget::truncate(items.len(), self.fanout_cap);
        earliest_first_within(items, take)
    }

    /// The prefix of a planned `ActivateJobsByKey` batch the engine applies
    /// under the current fan-out cap (#2578). The single source for both the
    /// engine's truncation and hosts' residency preparation, so a host never
    /// pages in (and fails on) a key the engine discards.
    pub fn activation_keys_within_cap<'a>(&self, job_keys: &'a [Key]) -> &'a [Key] {
        let take = fanout_budget::truncate(job_keys.len(), self.fanout_cap);
        job_keys.get(..take).unwrap_or(job_keys)
    }

    /// Whether `instance_key` is under a chunked cancel (#2578). Signal
    /// chunks skip such recipients, so hosts must not page them in either.
    ///
    /// A call-activity descendant of an instance under a chunked cancel is
    /// under it too (#2661): the whole tree halts from the first chunk, and
    /// the chunks tear the descendants down within the shared budget.
    pub fn cancel_is_pending(&self, instance_key: Key) -> bool {
        if self.state.pending_fanouts.is_empty() {
            return false;
        }
        // Walk the ancestor chain; the hop bound guards a (corrupt) cycle.
        let mut current = Some(instance_key);
        let mut hops = 0usize;
        while let Some(key) = current {
            if self.cancels_own_continuation(key) {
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

    /// Whether `instance_key` itself carries a chunked-cancel continuation.
    fn cancels_own_continuation(&self, instance_key: Key) -> bool {
        matches!(
            self.state.pending_fanouts.get(&instance_key),
            Some(state::FanoutContinuation::CancelInstance { .. })
        )
    }

    /// Whether `command` is decided by a chunked cancel (#2578) without
    /// reading any instance tree: a command the pending cancel rejects, or a
    /// repeated `CancelInstance` (a no-op). Hosts skip residency preparation
    /// for it, so an unreadable cold descendant cannot turn a deterministic
    /// rejection or no-op into a replica-local `InstanceUnavailable`. The one
    /// source of truth is [`Self::pending_cancel_rejection`], which the engine
    /// itself applies first.
    ///
    /// A routed `CorrelateMessageSubscription` for such an instance is in the
    /// same class (#2578 review): the halted instance never advances its
    /// token, so the command only records its receipt/ack and needs no tree.
    pub fn decided_by_pending_cancel(&self, command: &crate::Command) -> bool {
        match command {
            crate::Command::CancelInstance { instance_key, .. }
            | crate::Command::CorrelateMessageSubscription { instance_key, .. } => {
                self.cancel_is_pending(*instance_key)
            }
            _ => self.pending_cancel_rejection(command).is_some(),
        }
    }

    /// The rejection a command against an instance under a chunked cancel
    /// gets (#2578). The instance is terminating from the first chunk, and
    /// Zeebe terminates an element's job, user task and variable scope with
    /// it, so a command naming one of them is NOT_FOUND — the same rejection
    /// it gets once the cancel has finished, and the one `CancelInstance` and
    /// `ModifyInstance` already return for a terminating instance.
    pub(super) fn pending_cancel_rejection(&self, command: &crate::Command) -> Option<EngineError> {
        use crate::Command as C;
        if self.state.pending_fanouts.is_empty() {
            return None;
        }
        let job = |job_key: &Key| {
            self.state
                .jobs
                .get(job_key)
                .filter(|j| self.cancel_is_pending(j.instance_key))
                .map(|_| EngineError::JobNotFound { job_key: *job_key })
        };
        let user_task = |user_task_key: &Key| {
            self.state
                .user_tasks
                .get(user_task_key)
                .filter(|t| self.cancel_is_pending(t.instance_key))
                .map(|_| EngineError::UserTaskNotFound {
                    user_task_key: *user_task_key,
                })
        };
        match command {
            C::CompleteJob { job_key, .. }
            | C::FailJob { job_key, .. }
            | C::ThrowJobError { job_key, .. }
            | C::UpdateJobRetries { job_key, .. }
            | C::UpdateJobTimeout { job_key, .. }
            | C::UpdateJob { job_key, .. } => job(job_key),
            C::CompleteUserTask { user_task_key, .. }
            | C::AssignUserTask { user_task_key, .. }
            | C::UnassignUserTask { user_task_key, .. }
            | C::UpdateUserTask { user_task_key, .. } => user_task(user_task_key),
            C::SetVariables { scope_key, .. } => self
                .resolve_scope(*scope_key)
                .filter(|instance_key| self.cancel_is_pending(*instance_key))
                .map(|_| EngineError::ScopeNotFound {
                    scope_key: *scope_key,
                }),
            C::ResolveIncident { incident_key } => self
                .state
                .incidents
                .get(incident_key)
                .filter(|i| self.cancel_is_pending(i.instance_key))
                .map(|_| EngineError::IncidentNotFound {
                    incident_key: *incident_key,
                }),
            // An ad-hoc container of a terminating instance is gone to the
            // caller: activating its tools or completing it would mint new
            // work between cancel chunks.
            C::ActivateAdHocActivities {
                ad_hoc_instance_key,
                ..
            } => self
                .state
                .instances
                .iter()
                .find(|(_, inst)| inst.adhoc_instances.contains_key(ad_hoc_instance_key))
                .filter(|(ik, _)| self.cancel_is_pending(**ik))
                .map(|_| EngineError::AdHocSubProcessNotFound {
                    ad_hoc_instance_key: *ad_hoc_instance_key,
                }),
            // An agent element of a terminating instance is gone to the
            // caller: registering or updating its agent would mutate state
            // between cancel chunks (jobless requests bypass the job guard).
            C::CreateAgentInstance {
                element_instance_key,
                ..
            }
            | C::UpdateAgentInstance {
                element_instance_key,
                ..
            } => self
                .resolve_active_element_instance(*element_instance_key)
                .filter(|(instance_key, _)| self.cancel_is_pending(*instance_key))
                .map(|_| EngineError::AgentInstanceElementInstanceInactive {
                    element_instance_key: *element_instance_key,
                }),
            C::ModifyInstance { instance_key, .. } | C::MigrateInstance { instance_key, .. }
                if self.cancel_is_pending(*instance_key) =>
            {
                Some(EngineError::InstanceNotFound {
                    instance_key: *instance_key,
                })
            }
            _ => None,
        }
    }

    // ---- BroadcastSignal -------------------------------------------------

    /// Delivers one chunk of a signal broadcast (#2578): the open
    /// subscriptions named `signal_name` with keys above `cursor` and at or
    /// below the snapshot `watermark` (`None` on the first chunk: the highest
    /// subscription key now, so subscriptions opened later — by this chunk's
    /// tokens or between chunks — never receive it, Zeebe parity). Records or
    /// clears the continuation.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn broadcast_signal_chunk(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        signal_key: Key,
        signal_name: &str,
        variables: &BTreeMap<String, Value>,
        watermark: Option<Key>,
        cursor: Option<Key>,
    ) {
        // Derive the first-chunk watermark from the open subscriptions that
        // MATCH this signal only: a cold-hydrating replica loads matching
        // signal names only, so a key from any other subscription would make
        // the recorded continuation residency-dependent (replica drift).
        let watermark = watermark.or_else(|| {
            self.state
                .signal_subscriptions
                .iter()
                .rev()
                .find(|(_, s)| {
                    s.state == state::MessageSubscriptionState::Open && s.signal_name == signal_name
                })
                .map(|(k, _)| *k)
        });
        let Some(watermark) = watermark else {
            // No subscription at all: nothing to deliver (signals are not
            // buffered).
            return self.clear_fanout(log, signal_key);
        };
        let lower = cursor.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        // Collect: matching open subscriptions in key order, at most one past
        // the cap (enough for the kernel to see whether a chunk remains).
        // #2584: a chunk takes only as many recipients as their output fits
        // the emitted-bytes budget, so a large payload broadcast to many
        // catches spans several journal frames. Each recipient is charged its
        // own state-dependent bound (its mapping targets and the scope an
        // interrupting trigger tears down); costs are gathered only until the
        // budget is overrun, and the kernel picks the fitting prefix.
        let payload = Value::json_map_upper_bound(variables);
        let budget = self.fanout_byte_budget;
        let limit = fanout_budget::truncate(usize::MAX, self.fanout_cap).saturating_add(1);
        let mut matched: Vec<Key> = Vec::new();
        let mut costs: Vec<u64> = Vec::new();
        let mut spent = 0u64;
        for (key, sub) in self
            .state
            .signal_subscriptions
            .range((lower, std::ops::Bound::Included(watermark)))
        {
            // Stop at the cap+1 lookahead, or once the budget is overrun and
            // at least two keys are held: the kernel then takes at most the
            // costed prefix, so one more key already shows a chunk remains
            // (#2584 review: never rescan a 10k-key prefix per chunk).
            if matched.len() >= limit || (spent > budget && matched.len() >= 2) {
                break;
            }
            if sub.state != state::MessageSubscriptionState::Open
                || sub.signal_name != signal_name
                || self.cancel_is_pending(sub.instance_key)
            {
                continue;
            }
            matched.push(*key);
            if spent <= budget {
                let cost = self.signal_recipient_cost(sub, payload);
                spent = spent.saturating_add(cost);
                costs.push(cost);
            }
        }
        let cap = fanout_budget::fit_prefix(&costs, self.fanout_cap, budget);
        // Decide.
        let chunk = fanout_budget::plan_chunk(&matched, cursor, Some(watermark), cap);
        let this_chunk: Vec<Key> = matched
            .get(chunk.start..chunk.end)
            .map(<[Key]>::to_vec)
            .unwrap_or_default();
        // Gateway-owned subscriptions (#2004): one broadcast may match
        // several catches of ONE waiting event-based gateway. The first
        // (lowest subscription key) wins; the others stay open and are
        // deleted by the gateway's trigger, never recorded as correlated.
        let mut claimed_gateways: BTreeSet<(Key, Key)> = BTreeSet::new();
        for subscription_key in this_chunk {
            // An earlier boundary correlation in this batch may have
            // interrupted an activity that cancelled this subscription;
            // re-check it is still open.
            let subscription = match self.state.signal_subscriptions.get(&subscription_key) {
                Some(s) if s.state == state::MessageSubscriptionState::Open => s,
                _ => continue,
            };
            let instance_key = subscription.instance_key;
            let element_instance_key = subscription.element_instance_key;
            let element_id: ElementId = subscription.element_id.clone();
            let kind = subscription.kind.clone();
            if self
                .event_gateway_trigger_target(instance_key, element_instance_key, &element_id)
                .is_some()
                && !claimed_gateways.insert((instance_key, element_instance_key))
            {
                continue;
            }
            self.advance_signal_correlated_token(
                log,
                queue,
                subscription_key,
                signal_key,
                instance_key,
                element_instance_key,
                element_id,
                kind,
                variables,
            );
        }
        match chunk.next_cursor {
            Some(next) => self.emit(
                log,
                Event::FanoutContinuationRecorded {
                    partition: self.partition_id,
                    key: signal_key,
                    continuation: state::FanoutContinuation::SignalBroadcast {
                        signal_key,
                        signal_name: signal_name.to_owned(),
                        variables: variables.clone(),
                        watermark,
                        cursor: next,
                        operation_reference: self.operation_reference,
                    },
                },
            ),
            None => self.clear_fanout(log, signal_key),
        }
    }

    /// The upper bound on the journal bytes delivering a signal to `sub`
    /// emits (#2584 review): the per-recipient payload copies and overhead,
    /// plus a payload copy per mapping of the receiving elements and a fixed
    /// record budget per element instance an interrupting trigger tears down.
    pub(super) fn signal_recipient_cost(
        &self,
        sub: &state::SignalSubscription,
        payload: u64,
    ) -> u64 {
        fanout_budget::signal_recipient_bytes(
            payload,
            SIGNAL_PAYLOAD_COPIES_PER_RECIPIENT,
            self.signal_mapping_count(sub),
            SIGNAL_PAYLOAD_COPIES_PER_MAPPING,
            self.instance_variable_bytes(sub.instance_key),
            SIGNAL_RECIPIENT_OVERHEAD_BYTES,
            self.signal_teardown_count(sub),
            SIGNAL_TORN_DOWN_ELEMENT_BYTES,
        )
    }

    /// An upper bound on the serialized size of every variable visible to
    /// instance `instance_key` (root plus all scope-local variables): what a
    /// mapping or a dotted target can read and copy even when the signal
    /// payload is empty (#2584 review).
    fn instance_variable_bytes(&self, instance_key: Key) -> u64 {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return 0;
        };
        let mut bytes = Value::json_map_upper_bound(&instance.variables);
        for vars in instance.scope_variables.values() {
            bytes = bytes.saturating_add(Value::json_map_upper_bound(vars));
        }
        bytes
    }

    /// The records an element instance of `element_id` emits when torn down:
    /// its own termination plus one cancellation per boundary event attached
    /// to it (each owns a timer or subscription) and one for a job or user
    /// task it may own (#2584 review).
    fn owned_teardown_records(process: &crate::model::ProcessDefinition, element_id: &str) -> u64 {
        let mut n = 2u64;
        for e in process.elements.values() {
            if e.kind.attached_to() == Some(element_id) {
                n = n.saturating_add(1);
            }
        }
        n
    }

    /// How many input and output mappings the elements receiving a signal on
    /// `sub` run: the catch event (or, for an event-based gateway, every
    /// catch the gateway could trigger), the boundary event, or the event
    /// sub-process and its start event.
    fn signal_mapping_count(&self, sub: &state::SignalSubscription) -> u64 {
        let Some(process) = self.process_of_instance(sub.instance_key) else {
            return 0;
        };
        let io = |id: &str| {
            process.element(id).map_or(0u64, |e| {
                (e.io.inputs.len() as u64).saturating_add(e.io.outputs.len() as u64)
            })
        };
        match &sub.kind {
            state::MessageSubscriptionKind::IntermediateCatch => {
                let gateway = self
                    .state
                    .instances
                    .get(&sub.instance_key)
                    .and_then(|i| i.active.get(&sub.element_instance_key))
                    .filter(|id| {
                        matches!(
                            process.element(id).map(|e| &e.kind),
                            Some(crate::model::ElementKind::EventBasedGateway)
                        )
                    });
                match gateway {
                    // Any one catch of the gateway may be the one triggered:
                    // charge the most expensive.
                    Some(gw) => process
                        .element(gw)
                        .map(|g| g.outgoing.iter().map(|f| io(&f.to)).max().unwrap_or(0))
                        .unwrap_or(0)
                        .max(io(&sub.element_id)),
                    None => io(&sub.element_id),
                }
            }
            state::MessageSubscriptionKind::InterruptingBoundary {
                boundary_element_id,
            }
            | state::MessageSubscriptionKind::NonInterruptingBoundary {
                boundary_element_id,
            } => io(boundary_element_id),
            state::MessageSubscriptionKind::EventSubProcess { esp_element_id, .. } => {
                let start = match process.element(esp_element_id).map(|e| &e.kind) {
                    Some(crate::model::ElementKind::EventSubProcess { start_event, .. }) => {
                        io(start_event)
                    }
                    _ => 0,
                };
                io(esp_element_id).saturating_add(start)
            }
        }
    }

    /// How many teardown records delivering a signal on `sub` emits: for an
    /// interrupting boundary, the attached activity and everything nested in
    /// it; for an interrupting event sub-process, every other child of the
    /// enclosing scope; for a catch behind an event-based gateway, every
    /// sibling catch the gateway cancels — each including the live
    /// call-activity instances (transitively) under them, and each element
    /// charged for the resources it owns (attached boundaries' timers and
    /// subscriptions, a job or user task; #2584 review). Zero for a
    /// non-interrupting trigger.
    fn signal_teardown_count(&self, sub: &state::SignalSubscription) -> u64 {
        let Some(instance) = self.state.instances.get(&sub.instance_key) else {
            return 0;
        };
        let Some(process) = self.process_of_instance(sub.instance_key) else {
            return 0;
        };
        let torn: Vec<Key> = match &sub.kind {
            state::MessageSubscriptionKind::InterruptingBoundary { .. } => {
                let mut torn = self.scope_descendants(sub.instance_key, sub.element_instance_key);
                torn.push(sub.element_instance_key);
                torn
            }
            state::MessageSubscriptionKind::EventSubProcess {
                interrupting: true, ..
            } => {
                if sub.element_instance_key == 0 {
                    instance.active.keys().copied().collect()
                } else {
                    self.scope_descendants(sub.instance_key, sub.element_instance_key)
                }
            }
            state::MessageSubscriptionKind::IntermediateCatch => {
                // A gateway-owned catch: triggering it cancels every sibling
                // catch's timer or subscription and completes the gateway.
                return match instance.active.get(&sub.element_instance_key) {
                    Some(gw) => {
                        let siblings = process.event_gateway_targets(gw).len() as u64;
                        if siblings == 0 {
                            0
                        } else {
                            siblings.saturating_add(1)
                        }
                    }
                    None => 0,
                };
            }
            _ => return 0,
        };
        let torn_set: BTreeSet<Key> = torn.iter().copied().collect();
        let mut count = 0u64;
        for eik in &torn {
            let records = instance
                .active
                .get(eik)
                .map_or(1, |id| Self::owned_teardown_records(process, id));
            count = count.saturating_add(records);
        }
        // Call-activity instances under a torn-down element, transitively.
        let mut frontier: Vec<Key> = self
            .state
            .children_by_parent
            .get(&sub.instance_key)
            .into_iter()
            .flatten()
            .copied()
            .filter(|child| {
                self.state.instances.get(child).is_some_and(|i| {
                    Self::is_live_child(i)
                        && i.parent_element_instance_key
                            .is_some_and(|e| torn_set.contains(&e))
                })
            })
            .collect();
        let mut seen: BTreeSet<Key> = BTreeSet::new();
        while let Some(child) = frontier.pop() {
            if !seen.insert(child) {
                continue;
            }
            let Some(inst) = self.state.instances.get(&child) else {
                continue;
            };
            // Its tokens (with what each owns) plus its own terminal record.
            let child_process = self.process_of_instance(child);
            for id in inst.active.values() {
                let records = child_process.map_or(1, |p| Self::owned_teardown_records(p, id));
                count = count.saturating_add(records);
            }
            count = count.saturating_add(1);
            for grandchild in self
                .state
                .children_by_parent
                .get(&child)
                .into_iter()
                .flatten()
            {
                if self
                    .state
                    .instances
                    .get(grandchild)
                    .is_some_and(Self::is_live_child)
                {
                    frontier.push(*grandchild);
                }
            }
        }
        count
    }

    /// Clears a pending continuation at `key`, if one is recorded.
    fn clear_fanout(&mut self, log: &mut Vec<Event>, key: Key) {
        if self.state.pending_fanouts.contains_key(&key) {
            self.emit(
                log,
                Event::FanoutContinuationCleared {
                    partition: self.partition_id,
                    key,
                },
            );
        }
    }

    // ---- CancelInstance --------------------------------------------------

    /// `CancelInstance` (#2578: chunked past the fan-out cap). An instance
    /// already under a chunked cancel accepts a repeated cancel as a no-op
    /// (idempotent; never a second chain).
    pub(super) fn cancel_instance(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        terminate_suspended: bool,
    ) -> Result<(), EngineError> {
        if self.cancel_is_pending(instance_key) {
            return Ok(());
        }
        // An ACTIVE instance can be cancelled; a SUSPENDED one only when
        // the command opts in (Camunda parity: "only ACTIVE and
        // SUSPENDED root instances can be cancelled", #1863 — gated on
        // a cluster capability so pre-upgrade replicas, which reject it,
        // never diverge). An unknown key, or one that has already
        // completed/terminated/is terminating, is rejected so the caller
        // gets a clean 404.
        match self.state.instances.get(&instance_key) {
            Some(instance)
                if instance.state == ProcessInstanceState::Active
                    || (terminate_suspended
                        && instance.state == ProcessInstanceState::Suspended) => {}
            _ => return Err(EngineError::InstanceNotFound { instance_key }),
        }
        // The budget covers the whole tree (#2661): the root's records, every
        // live call-activity descendant's teardown (its records plus its
        // terminal record) and every `canceling` listener chain to start.
        // Each collector counts only up to the budget still unspent plus one
        // (#2663): the check stops at the first record past the cap instead
        // of materializing the backlog.
        let mut remaining = Some(fanout_budget::truncate(usize::MAX, self.fanout_cap));
        let mut phase = 0;
        while phase < CANCEL_PHASES {
            remaining = remaining.and_then(|left| {
                let count = self.cancel_phase_count_capped(
                    instance_key,
                    phase,
                    fanout_budget::probe_limit(left),
                );
                fanout_budget::charge(left, count)
            });
            phase += 1;
        }
        for child in self.cancel_descendants(instance_key) {
            remaining = remaining.and_then(|left| {
                let records =
                    self.descendant_teardown_count_capped(child, fanout_budget::probe_limit(left));
                fanout_budget::charge(left, records)
            });
        }
        remaining = remaining.and_then(|left| {
            let starts = self
                .cancel_listener_starts(instance_key, fanout_budget::probe_limit(left))
                .len();
            fanout_budget::charge(left, starts)
        });
        if remaining.is_some() {
            self.cancel_instance_at_once(log, instance_key);
            return Ok(());
        }
        // Chunked: the instance is terminating from the first chunk.
        self.emit(log, Event::ProcessInstanceTerminating { instance_key });
        self.cancel_instance_chunk(log, instance_key);
        Ok(())
    }

    /// One chunk of a chunked cancel: spends at most the fan-out cap on, in
    /// order, the live call-activity descendants' teardown (deepest first, so
    /// a child terminates only after its own descendants), the root's records
    /// phase by phase (each re-read after the previous one's events applied)
    /// and the `canceling` listener chain starts (one unit each; chains
    /// started by an earlier chunk keep running). Records the continuation
    /// while work remains; otherwise finishes the termination, or leaves it
    /// to the last running listener chain to drain (#2661).
    fn cancel_instance_chunk(&mut self, log: &mut Vec<Event>, instance_key: Key) {
        let mut budget = fanout_budget::truncate(usize::MAX, self.fanout_cap);
        for child in self.cancel_descendants(instance_key) {
            let records =
                self.descendant_teardown_events(child, fanout_budget::probe_limit(budget));
            if !self.spend_cancel_budget(log, &mut budget, records) {
                return self.record_cancel_continuation(log, instance_key);
            }
        }
        let mut phase = 0;
        while phase < CANCEL_PHASES {
            let events = self.chunked_cancel_phase_events(
                instance_key,
                phase,
                fanout_budget::probe_limit(budget),
            );
            if !self.spend_cancel_budget(log, &mut budget, events) {
                return self.record_cancel_continuation(log, instance_key);
            }
            phase += 1;
        }
        let starts = self.cancel_listener_starts(instance_key, fanout_budget::probe_limit(budget));
        for (key, eik, element_id, first) in starts {
            if budget == 0 {
                return self.record_cancel_continuation(log, instance_key);
            }
            self.start_canceling_chains(log, instance_key, vec![(key, eik, element_id, first)]);
            budget = budget.saturating_sub(1);
        }
        self.clear_fanout(log, instance_key);
        // Every chain is started: terminate now, or let the last running
        // chain to drain terminate the instance.
        if !self.canceling_chain_running(instance_key) {
            self.emit(log, Event::ProcessInstanceTerminated { instance_key });
        }
    }

    /// Emits as many of `events` as `budget` allows and charges them.
    /// Returns whether all of them fit.
    fn spend_cancel_budget(
        &mut self,
        log: &mut Vec<Event>,
        budget: &mut usize,
        events: Vec<Event>,
    ) -> bool {
        let len = events.len();
        let take = fanout_budget::truncate(len, *budget);
        // `truncate` treats a zero budget as one; a spent budget takes none.
        let take = if *budget == 0 { 0 } else { take };
        for event in events.into_iter().take(take) {
            self.emit(log, event);
        }
        *budget = budget.saturating_sub(take);
        take == len
    }

    fn record_cancel_continuation(&mut self, log: &mut Vec<Event>, instance_key: Key) {
        self.emit(
            log,
            Event::FanoutContinuationRecorded {
                partition: self.partition_id,
                key: instance_key,
                continuation: state::FanoutContinuation::CancelInstance {
                    instance_key,
                    operation_reference: self.operation_reference,
                },
            },
        );
    }

    /// Whether a user task of `instance_key` is running a `canceling`
    /// listener chain.
    pub(super) fn canceling_chain_running(&self, instance_key: Key) -> bool {
        self.state.user_tasks.values().any(|t| {
            t.instance_key == instance_key
                && t.state == state::UserTaskState::Created
                && Self::defers_canceling(t)
        })
    }

    fn defers_canceling(t: &state::UserTask) -> bool {
        matches!(
            t.pending.as_ref().map(|p| p.event_type),
            Some(crate::model::TaskListenerEventType::Canceling)
        )
    }

    /// The live call-activity descendants of `instance_key`, deepest first
    /// (every descendant of an instance precedes it).
    fn cancel_descendants(&self, instance_key: Key) -> Vec<Key> {
        let mut order: Vec<Key> = Vec::new();
        let mut seen: BTreeSet<Key> = BTreeSet::new();
        seen.insert(instance_key);
        let mut frontier = vec![instance_key];
        while !frontier.is_empty() {
            let mut next: Vec<Key> = Vec::new();
            for parent in &frontier {
                for child in self
                    .state
                    .children_by_parent
                    .get(parent)
                    .into_iter()
                    .flatten()
                {
                    let live = self.state.instances.get(child).is_some_and(|i| {
                        Self::is_live_child(i) && i.parent_process_instance_key == Some(*parent)
                    });
                    if live && seen.insert(*child) {
                        next.push(*child);
                    }
                }
            }
            order.extend(next.iter().copied());
            frontier = next;
        }
        order.reverse();
        order
    }

    /// [`Self::cancel_phase_events`] for a chunk: a user task already running
    /// a `canceling` chain (started by an earlier chunk) keeps its listener
    /// job and is not cancelled outright; the chain's drain cancels it.
    /// At most `limit` records (#2663), counted after that filter.
    fn chunked_cancel_phase_events(
        &self,
        instance_key: Key,
        phase: usize,
        limit: usize,
    ) -> Vec<Event> {
        let events = self.cancel_phase_iter(instance_key, phase);
        let kept = |user_task_key: &Key| {
            self.state.user_tasks.get(user_task_key).is_some_and(|t| {
                t.state == state::UserTaskState::Created && Self::defers_canceling(t)
            })
        };
        events
            .into_iter()
            .filter(|e| match e {
                Event::JobCanceled { job_key, .. } => {
                    !self.state.jobs.get(job_key).is_some_and(|j| match &j.kind {
                        state::JobKind::TaskListener {
                            event_type: crate::model::TaskListenerEventType::Canceling,
                            user_task_key,
                            ..
                        } => kept(user_task_key),
                        _ => false,
                    })
                }
                Event::UserTaskCanceled { user_task_key, .. } => !kept(user_task_key),
                // An incident raised by a retained chain (a failing listener
                // expression, or its job's retries running out) is that
                // chain's recovery path: resolving it would leave the task
                // pending forever. Earlier incidents on the element were
                // resolved by the chunk that ran this phase before starting
                // the chain, so every one still open here is the chain's.
                Event::IncidentResolved { incident_key, .. } => {
                    !self.state.incidents.get(incident_key).is_some_and(|i| {
                        self.state.user_tasks.values().any(|t| {
                            t.instance_key == instance_key
                                && t.element_instance_key == i.element_instance_key
                                && kept(&t.key)
                        })
                    })
                }
                _ => true,
            })
            .take(limit)
            .collect()
    }

    /// The next chunk of a continuation (`Command::ContinueFanout`). An
    /// unknown key — never recorded, or already cleared by an earlier
    /// proposal of the same chunk — is a no-op, so a duplicate proposal
    /// (e.g. across a leader change) never runs a chunk twice.
    pub(super) fn continue_fanout(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        key: Key,
    ) {
        match self.state.pending_fanouts.get(&key).cloned() {
            None => {}
            Some(state::FanoutContinuation::SignalBroadcast {
                signal_key,
                signal_name,
                variables,
                watermark,
                cursor,
                ..
            }) => self.broadcast_signal_chunk(
                log,
                queue,
                signal_key,
                &signal_name,
                &variables,
                Some(watermark),
                Some(cursor),
            ),
            Some(state::FanoutContinuation::CancelInstance { instance_key, .. }) => {
                // A teardown that finished outside this chain (e.g. a parent
                // cancel cascading into this terminating child) leaves the
                // continuation stale: clear it, never terminate twice.
                let terminating = self
                    .state
                    .instances
                    .get(&instance_key)
                    .is_some_and(|i| i.state == ProcessInstanceState::Terminating);
                if !terminating {
                    self.clear_fanout(log, key);
                    return;
                }
                self.cancel_instance_chunk(log, instance_key);
            }
        }
    }

    /// The `operationReference` a command runs under: its own, or — for a
    /// `ContinueFanout` chunk proposed by the tick (which carries none) —
    /// the originating command's, recorded on the continuation, so every
    /// chunk of a chunked cascade stays auditable to one operation.
    pub(super) fn effective_operation_reference(
        &self,
        command: &crate::Command,
        operation_reference: Option<i64>,
    ) -> Option<i64> {
        if operation_reference.is_some() {
            return operation_reference;
        }
        let crate::Command::ContinueFanout { key } = command else {
            return None;
        };
        match self.state.pending_fanouts.get(key)? {
            state::FanoutContinuation::SignalBroadcast {
                operation_reference,
                ..
            }
            | state::FanoutContinuation::CancelInstance {
                operation_reference,
                ..
            } => *operation_reference,
        }
    }

    /// The `operationReference` the next `ContinueFanout { key }` chunk runs
    /// under (#2578 review): the originating command's, recorded on the
    /// continuation. The host's tick reads it BEFORE applying the chunk (the
    /// final chunk clears the continuation) so the chunk's cross-partition
    /// follow-ups are routed under the same reference. `None` when nothing is
    /// pending at `key` or the originating command carried none.
    pub fn fanout_operation_reference(&self, key: Key) -> Option<i64> {
        self.effective_operation_reference(&crate::Command::ContinueFanout { key }, None)
    }

    /// The keys of every pending chunked fan-out (#2578), for the host's tick
    /// to propose a [`crate::Command::ContinueFanout`] for each.
    pub fn pending_fanout_keys(&self) -> Vec<Key> {
        self.state.pending_fanouts.keys().copied().collect()
    }

    /// The command a `ContinueFanout { key }` chunk acts like, for the
    /// host's cold-tier residency and proposal-time deadline resolution: the
    /// original `BroadcastSignal` (its recipient set is a superset of the
    /// chunk's) or `CancelInstance`. `None` when nothing is pending at `key`
    /// (the chunk is a no-op).
    pub fn fanout_residency_proxy(&self, key: Key) -> Option<crate::Command> {
        match self.state.pending_fanouts.get(&key)? {
            state::FanoutContinuation::SignalBroadcast {
                signal_key,
                signal_name,
                ..
            } => Some(crate::Command::BroadcastSignal {
                signal_name: signal_name.clone(),
                variables: BTreeMap::new(),
                signal_key: Some(*signal_key),
            }),
            state::FanoutContinuation::CancelInstance { instance_key, .. } => {
                Some(crate::Command::CancelInstance {
                    instance_key: *instance_key,
                    terminate_suspended: true,
                })
            }
        }
    }

    /// The remaining recipient window of a pending signal-broadcast chunk at
    /// `key` (#2578 review): subscription keys in `(cursor, watermark]`.
    /// Subscribers outside it — already delivered, or created after the
    /// broadcast — never receive this chunk, so the host must not page them
    /// in (an unreadable one would otherwise reject the chunk). `None` for a
    /// cancel continuation or nothing pending.
    pub fn fanout_signal_window(&self, key: Key) -> Option<(Key, Key)> {
        match self.state.pending_fanouts.get(&key)? {
            state::FanoutContinuation::SignalBroadcast {
                watermark, cursor, ..
            } => Some((*cursor, *watermark)),
            state::FanoutContinuation::CancelInstance { .. } => None,
        }
    }

    // ---- cancel phases (collectors) --------------------------------------

    /// How many records `phase` cancels, counted up to `limit` (#2663): a
    /// remaining-work check that stops at the first record past the budget
    /// and allocates nothing backlog-sized.
    pub(super) fn cancel_phase_count_capped(
        &self,
        instance_key: Key,
        phase: usize,
        limit: usize,
    ) -> usize {
        self.cancel_phase_iter(instance_key, phase)
            .take(limit)
            .count()
    }

    /// The cancel records of one phase, at most `limit` of them (#2663).
    pub(super) fn cancel_phase_events(
        &self,
        instance_key: Key,
        phase: usize,
        limit: usize,
    ) -> Vec<Event> {
        self.cancel_phase_iter(instance_key, phase)
            .take(limit)
            .collect()
    }

    /// How many records a call-activity descendant's teardown emits (its
    /// in-play tokens plus its `ProcessInstanceTerminated`), counted up to
    /// `limit` (#2663): stops at the first record past the budget instead of
    /// materializing the child's backlog.
    pub(super) fn descendant_teardown_count_capped(&self, child: Key, limit: usize) -> usize {
        self.descendant_teardown_iter(child).take(limit).count()
    }

    /// The first `limit` records of a descendant's teardown (#2663).
    pub(super) fn descendant_teardown_events(&self, child: Key, limit: usize) -> Vec<Event> {
        self.descendant_teardown_iter(child).take(limit).collect()
    }

    /// A descendant's teardown, lazily: exactly
    /// [`Self::discard_instance_token_events`] followed by its
    /// `ProcessInstanceTerminated`, in the same order (each source is a
    /// key-ordered map; jobs through `jobs_by_instance`). Pinned to the
    /// eager path by `descendant_teardown_iter_matches_discard_events`.
    fn descendant_teardown_iter(&self, child: Key) -> impl Iterator<Item = Event> + '_ {
        use super::boundary::{
            conditional_cancel_event, conditional_sub_open, job_cancel_event, job_in_play,
            message_sub_open, signal_cancel_event, signal_sub_open, timer_cancel_event, timer_live,
            user_task_cancel_event, user_task_live,
        };
        // Same predicates and constructors as the eager path (one source of
        // truth in `boundary`); only the iteration is lazy here.
        let now = self.now;
        let st = &self.state;
        let jobs = st
            .jobs_by_instance
            .get(&child)
            .into_iter()
            .flatten()
            .filter_map(|key| st.jobs.get(key))
            .filter(move |j| j.instance_key == child && job_in_play(j))
            .map(move |j| job_cancel_event(j, child, now));
        let timers = st
            .timers
            .values()
            .filter(move |t| t.instance_key == child && timer_live(t))
            .map(move |t| timer_cancel_event(t, child));
        let messages = st
            .message_subscriptions
            .values()
            .filter(move |s| s.instance_key == child && message_sub_open(s))
            .map(Self::disarm_subscription_event);
        let signals = st
            .signal_subscriptions
            .values()
            .filter(move |s| s.instance_key == child && signal_sub_open(s))
            .map(move |s| signal_cancel_event(s, child));
        let conditionals = st
            .conditional_subscriptions
            .values()
            .filter(move |s| s.instance_key == child && conditional_sub_open(s))
            .map(move |s| conditional_cancel_event(s, child));
        let user_tasks = st
            .user_tasks
            .values()
            .filter(move |t| t.instance_key == child && user_task_live(t))
            .map(move |t| user_task_cancel_event(t, child));
        jobs.chain(timers)
            .chain(messages)
            .chain(signals)
            .chain(conditionals)
            .chain(user_tasks)
            .chain(std::iter::once(Event::ProcessInstanceTerminated {
                instance_key: child,
            }))
    }

    /// The cancel records of one phase, lazily and ordered by key: 0 jobs, 1
    /// timers, 2 message subscriptions, 3 signal subscriptions, 4
    /// conditional subscriptions, 5 user tasks without a `canceling`
    /// listener, 6 open incidents. Each source is a key-ordered map (jobs
    /// through the per-instance `jobs_by_instance` index), so callers cap
    /// the walk with `take` instead of materializing and sorting the
    /// partition's records (#2663).
    fn cancel_phase_iter(
        &self,
        instance_key: Key,
        phase: usize,
    ) -> Box<dyn Iterator<Item = Event> + '_> {
        let now = self.now;
        match phase {
            0 => Box::new(
                self.state
                    .jobs_by_instance
                    .get(&instance_key)
                    .into_iter()
                    .flatten()
                    .filter_map(|key| self.state.jobs.get(key))
                    .filter(move |j| {
                        j.instance_key == instance_key
                            && matches!(
                                j.state,
                                state::JobState::Created
                                    | state::JobState::Activated
                                    | state::JobState::Failed
                            )
                    })
                    .map(move |j| Event::JobCanceled {
                        job_key: j.key,
                        instance_key,
                        canceled_at: now,
                        deadline: None, // stamped centrally in `emit` (#1440)
                    }),
            ),
            1 => Box::new(
                self.state
                    .timers
                    .values()
                    .filter(move |t| {
                        t.instance_key == instance_key && t.state == state::TimerState::Created
                    })
                    .map(move |t| Event::TimerCanceled {
                        timer_key: t.key,
                        instance_key,
                        element_instance_key: t.element_instance_key,
                        element_id: t.element_id.clone(),
                    }),
            ),
            2 => Box::new(
                self.state
                    .message_subscriptions
                    .values()
                    .filter(move |s| {
                        s.instance_key == instance_key
                            && matches!(
                                s.state,
                                state::MessageSubscriptionState::Open
                                    | state::MessageSubscriptionState::Opening
                            )
                    })
                    .map(Self::disarm_subscription_event),
            ),
            3 => Box::new(
                self.state
                    .signal_subscriptions
                    .values()
                    .filter(move |s| {
                        s.instance_key == instance_key
                            && s.state == state::MessageSubscriptionState::Open
                    })
                    .map(move |s| Event::SignalSubscriptionCanceled {
                        subscription_key: s.key,
                        instance_key,
                        element_instance_key: s.element_instance_key,
                        element_id: s.element_id.clone(),
                    }),
            ),
            4 => Box::new(
                self.state
                    .conditional_subscriptions
                    .values()
                    .filter(move |s| {
                        s.instance_key == instance_key
                            && s.state == state::MessageSubscriptionState::Open
                    })
                    .map(move |s| Event::ConditionalSubscriptionCanceled {
                        subscription_key: s.key,
                        instance_key,
                        element_instance_key: s.element_instance_key,
                        element_id: s.element_id.clone(),
                    }),
            ),
            5 => Box::new(
                self.cancel_user_task_iter(instance_key)
                    .filter(|(_, _, _, listener)| listener.is_none())
                    .map(move |(key, _, _, _)| Event::UserTaskCanceled {
                        user_task_key: key,
                        instance_key,
                    }),
            ),
            // Terminating the instance terminates every element carrying an
            // open incident, and Zeebe resolves those incidents with their
            // element (`JobWorkerElementIncidentTest#
            // shouldResolveIncidentIfTaskIsTerminated`) — none may linger on
            // a terminated instance.
            6 => Box::new(
                self.state
                    .incidents
                    .values()
                    .filter(move |i| {
                        i.instance_key == instance_key && i.state == state::IncidentState::Active
                    })
                    .map(move |i| Event::IncidentResolved {
                        incident_key: i.key,
                        instance_key,
                        job_key: i.job_key,
                        resolved_at: now,
                        operation_reference: None,
                    }),
            ),
            _ => Box::new(std::iter::empty()),
        }
    }

    /// The instance's live user tasks, by key, each with the first
    /// `canceling` task listener it must run before cancellation (ADR 0037
    /// §6), if any. A task already deferring another transition is
    /// cancelled immediately (its in-flight listener job is cancelled with
    /// the other jobs).
    fn cancel_user_task_iter(
        &self,
        instance_key: Key,
    ) -> impl Iterator<Item = (Key, Key, ElementId, Option<crate::model::TaskListener>)> + '_ {
        self.state
            .user_tasks
            .values()
            .filter(move |t| {
                t.instance_key == instance_key && t.state == state::UserTaskState::Created
            })
            .map(move |t| {
                let listener = if t.pending.is_none() {
                    self.task_listeners_of(
                        instance_key,
                        &t.element_id,
                        crate::model::TaskListenerEventType::Canceling,
                    )
                    .first()
                    .cloned()
                } else {
                    None
                };
                (
                    t.key,
                    t.element_instance_key,
                    t.element_id.clone(),
                    listener,
                )
            })
    }

    /// The `canceling` listener chains to start, by user-task key, at most
    /// `limit` of them (#2663).
    fn cancel_listener_starts(
        &self,
        instance_key: Key,
        limit: usize,
    ) -> Vec<(Key, Key, ElementId, crate::model::TaskListener)> {
        self.cancel_user_task_iter(instance_key)
            .filter_map(|(key, eik, element_id, listener)| {
                listener.map(|first| (key, eik, element_id, first))
            })
            .take(limit)
            .collect()
    }

    /// Defers termination: runs each user task's `canceling` chain; the last
    /// one to drain emits `ProcessInstanceTerminated`.
    fn start_canceling_chains(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        starts: Vec<(Key, Key, ElementId, crate::model::TaskListener)>,
    ) {
        for (key, element_instance_key, element_id, first) in starts {
            let pending = state::PendingUserTaskTransition {
                event_type: crate::model::TaskListenerEventType::Canceling,
                assignee: None,
                update: None,
                variables: BTreeMap::new(),
                corrections: crate::model::UserTaskCorrections::default(),
            };
            for event in self.start_task_listener_chain(
                key,
                instance_key,
                element_instance_key,
                &element_id,
                crate::model::TaskListenerEventType::Canceling,
                pending,
                &first,
                None,
            ) {
                self.emit(log, event);
            }
        }
    }

    /// The whole cancel in one command (at or below the cap): every record
    /// computed before any is emitted, incidents after — exactly the
    /// pre-#2578 sequence.
    fn cancel_instance_at_once(&mut self, log: &mut Vec<Event>, instance_key: Key) {
        let mut events: Vec<Event> = Vec::new();
        for phase in 0..6 {
            events.extend(self.cancel_phase_events(instance_key, phase, usize::MAX));
        }
        let canceling_starts = self.cancel_listener_starts(instance_key, usize::MAX);
        for event in events {
            self.emit(log, event);
        }
        for event in self.cancel_phase_events(instance_key, 6, usize::MAX) {
            self.emit(log, event);
        }
        if canceling_starts.is_empty() {
            // No canceling listeners: terminate synchronously, exactly as
            // the pre-task-listener engine did (byte-identical).
            self.emit(log, Event::ProcessInstanceTerminated { instance_key });
        } else {
            self.emit(log, Event::ProcessInstanceTerminating { instance_key });
            self.start_canceling_chains(log, instance_key, canceling_starts);
        }
    }
}

/// Selects at most `limit` of `items` (`(deadline, key)`), oldest deadline
/// first with ties broken by key, and returns their keys in ascending key
/// order. `limit` is used as given (zero selects nothing): callers pass a
/// cap already normalised by [`fanout_budget`].
pub(super) fn earliest_first_within(mut items: Vec<(u64, Key)>, limit: usize) -> Vec<Key> {
    if limit < items.len() {
        items.sort_unstable();
        items.truncate(limit);
    }
    let mut keys: Vec<Key> = items.into_iter().map(|(_, key)| key).collect();
    keys.sort_unstable();
    keys
}
