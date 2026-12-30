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

use super::signal_output_stage::OutputStaging;
use super::{fanout_budget, Engine, EngineError, Step};
use crate::event::Event;
use crate::model::{ElementId, Value};
use crate::state::element_index::CancelSlot;
use crate::state::{self, Key, ProcessInstanceState};

/// Output amplification bound (#2427/#2584): the journal bytes one applied
/// Raft entry may emit, as a multiple of the entry's serialized bytes. The
/// single source for both the Raft admission bound (`nano-server-raft`
/// derives its frame-derived entry cap from it) and the fan-out byte budget
/// below, so the two cannot drift apart.
pub const ENTRY_OUTPUT_AMPLIFICATION: u64 = 8;

/// What one chunk of a chunked cancel has left (#2578, #3589): the record
/// cap, and — when byte-bounded — the byte budget, the bytes it has
/// measurably emitted and how many records it has emitted.
struct CancelChunkBudget {
    records: usize,
    bytes: Option<u64>,
    spent: u64,
    emitted: usize,
}

impl CancelChunkBudget {
    /// Charges the records just emitted (side effects included).
    fn charge(&mut self, emitted: &[Event]) {
        if self.bytes.is_some() {
            self.spent = self.spent.saturating_add(journal_bytes(emitted));
        }
        self.emitted = self.emitted.saturating_add(emitted.len());
    }
}

/// The journal bytes one fan-out chunk may emit (#2584): the share of the
/// atomic journal frame the Raft admission bound
/// ([`ENTRY_OUTPUT_AMPLIFICATION`]) leaves each command of an entry, so a
/// byte-chunked broadcast never needs more than its share of the frame.
pub const MAX_FANOUT_EMITTED_BYTES_PER_COMMAND: u64 =
    super::install_stage::MAX_ATOMIC_FRAME_BYTES / ENTRY_OUTPUT_AMPLIFICATION;

/// The byte budget marking an entry a pre-#2584 leader wrote: replayed with
/// that release's exact signal-delivery order (every recipient triggered
/// first). Only the Raft apply loop sets it, for unstamped entries.
pub const LEGACY_FANOUT_BYTE_BUDGET: u64 = u64::MAX;

/// The byte budget tickless drivers run under ([`Engine::unbound_fanout`]):
/// effectively unbounded, but distinct from [`LEGACY_FANOUT_BYTE_BUDGET`] so
/// simulators deliver signals in the same order as an upgraded server
/// (#2584 review r4907687236).
pub const UNBOUNDED_FANOUT_BYTE_BUDGET: u64 = u64::MAX - 1;

/// The capability (#4055) under which a scope teardown clears its spent
/// announcement stages incrementally, a byte-admitted batch per
/// `ContinueFanout` chunk, before its trigger is delivered and its own record
/// cleared, instead of all of them in the command that clears the teardown.
/// A replicated partition activates it only through the generic one-way latch
/// (#4237): every replica then runs the new semantics from the same applied
/// entry on, and a release that does not know the name fails closed on the
/// `CapabilitiesActivated` record (the replay fence). A host no other binary
/// replicates runs them without the latch
/// ([`Engine::set_scope_teardown_stage_cleanup`]).
pub const SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY: &str = "scope-teardown-stage-cleanup-v1";

#[cfg(test)]
thread_local! {
    /// Announcement-stage clears sized by this thread (#4055): pins that a
    /// cleanup chunk stops sizing at the first one that does not fit.
    pub(crate) static STAGE_CLEARS_SIZED: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    /// Announcement stages of the queried teardown examined by this thread
    /// (#4058): pins that a running teardown with a member left to terminate
    /// does not reread its stages.
    pub(crate) static STAGES_EXAMINED: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

const _: () = assert!(
    MAX_FANOUT_EMITTED_BYTES_PER_COMMAND > 0
        && MAX_FANOUT_EMITTED_BYTES_PER_COMMAND < super::install_stage::MAX_ATOMIC_FRAME_BYTES
);

/// The number of members between `key` and the top of its scope (#4058),
/// given each member's enclosing member (`parent_of`, `None` at the top).
/// Every member on the walked chain is recorded in `depths`, so ranking N
/// nested containers costs O(N) steps, not one ancestor chain each. `members`
/// bounds the walk: a malformed (cyclic) chain yields `members + 1`.
fn memoized_depth(
    key: Key,
    members: usize,
    depths: &mut BTreeMap<Key, usize>,
    parent_of: impl Fn(Key) -> Option<Key>,
) -> usize {
    if let Some(known) = depths.get(&key) {
        return *known;
    }
    let cyclic = members.saturating_add(1);
    let mut chain = vec![key];
    let mut current = key;
    // The depth of the innermost chain entry not yet assigned.
    let mut depth = loop {
        let Some(parent) = parent_of(current) else {
            break 0;
        };
        if let Some(known) = depths.get(&parent) {
            break known.saturating_add(1).min(cyclic);
        }
        if chain.len() > members {
            break cyclic;
        }
        chain.push(parent);
        current = parent;
    };
    let mut result = depth;
    while let Some(entry) = chain.pop() {
        depths.insert(entry, depth);
        result = depth;
        depth = depth.saturating_add(1).min(cyclic);
    }
    result
}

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

    /// Whether element instance `element_instance_key` of `instance_key` is
    /// halted by a pending same-instance scope teardown (#3559): it is the
    /// interrupted scope, or nested (transitively) inside it. Commands
    /// against such an element are rejected and its triggers do not fire,
    /// so the scope cannot advance (or complete) between teardown chunks.
    pub(super) fn scope_teardown_halts(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        // #3611: an instance with a staged signal output is halted whole.
        if self.signal_output_staging_halts(instance_key) {
            return true;
        }
        if self.state.pending_fanouts.is_empty() {
            return false;
        }
        self.scope_teardown_halts_through_callers(instance_key, element_instance_key, None)
    }

    /// The one halt check shared by command, signal and whole-instance
    /// admission (#3612 review): element `element_instance_key` of
    /// `instance_key` is halted when a pending scope teardown covers it
    /// directly, or covers the call activity that (transitively) called its
    /// instance. A callee the teardown has not registered yet (a byte or
    /// record cap cut the chunk) is thus halted too and cannot complete
    /// between chunks. `skip_subscription` is the signal recipient whose own
    /// teardown continuation is judged by the caller instead.
    fn scope_teardown_halts_through_callers(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        skip_subscription: Option<Key>,
    ) -> bool {
        let mut current = Some((instance_key, element_instance_key));
        let mut hops = 0usize;
        while let Some((ik, eik)) = current {
            if self.scope_teardown_halts_directly(ik, eik, skip_subscription) {
                return true;
            }
            hops = hops.saturating_add(1);
            if hops > self.state.instances.len() {
                return false;
            }
            current = self.state.instances.get(&ik).and_then(|i| {
                i.parent_process_instance_key
                    .zip(i.parent_element_instance_key)
            });
        }
        false
    }

    fn scope_teardown_halts_directly(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        skip_subscription: Option<Key>,
    ) -> bool {
        self.state.pending_fanouts.values().any(|c| match c {
            state::FanoutContinuation::ScopeTeardown {
                instance_key: ik,
                scope_element_instance_key: scope,
                subscription_key,
                ..
            } => {
                Some(*subscription_key) != skip_subscription
                    && *ik == instance_key
                    && (*scope == element_instance_key
                        || self.is_ancestor_element_instance(
                            instance_key,
                            *scope,
                            element_instance_key,
                        ))
            }
            _ => false,
        })
    }

    /// Whether signal subscription `s` is halted for broadcast `signal_key`
    /// by a pending scope teardown (#3559): a broadcast skips it, as it
    /// skips an instance under a chunked cancel. The recipient whose
    /// teardown is being chunked stays deliverable, but only to the
    /// broadcast that started the teardown (#3559 review): another
    /// same-name broadcast must not take the trigger out from under it.
    fn signal_recipient_halted(&self, s: &state::SignalSubscription, broadcast: Key) -> bool {
        let own = self.state.pending_fanouts.values().any(|c| {
            matches!(c, state::FanoutContinuation::ScopeTeardown {
                subscription_key, signal_key, ..
            } if *subscription_key == s.key && *signal_key != 0 && *signal_key != broadcast)
        });
        // #3611: an instance with a staged signal output takes no other
        // signal; its staged recipient stays selected by its own broadcast,
        // which commits it (or waits, cursor kept, for another staging that
        // halts it).
        // A recipient whose scope teardown this broadcast started stays
        // selected too (#3611 review): skipping it would drop the
        // broadcast's cursor while its teardown still reserves the trigger.
        // The delivery loop waits on the staging instead.
        let staging = !self.is_own_staged_recipient(s.key, broadcast)
            && !self.is_own_teardown_recipient(s.key, broadcast)
            && self.signal_output_staging_halts(s.instance_key);
        own || staging
            || self.scope_teardown_halts_through_callers(
                s.instance_key,
                s.element_instance_key,
                Some(s.key),
            )
    }

    /// Whether subscription `subscription_key` has a scope teardown pending
    /// that broadcast `signal_key` started (its reserved trigger).
    fn is_own_teardown_recipient(&self, subscription_key: Key, signal_key: Key) -> bool {
        matches!(
            self.state.pending_fanouts.get(&subscription_key),
            Some(state::FanoutContinuation::ScopeTeardown { subscription_key: sub, signal_key: sig, .. })
                if *sub == subscription_key && *sig == signal_key
        )
    }

    fn signal_recipient_instance(&self, subscription_key: Key) -> Option<Key> {
        self.state
            .signal_subscriptions
            .get(&subscription_key)
            .map(|s| s.instance_key)
    }

    /// Whether `instance_key` has any scope teardown pending (#3559): in the
    /// instance itself, or halting the call activity that called it (#3612
    /// review). Whole-instance commands (modify, migrate) are rejected
    /// while one is: they could recreate or move the halted elements.
    pub(super) fn scope_teardown_pending_in(&self, instance_key: Key) -> bool {
        let own = self.state.pending_fanouts.values().any(|c| {
            matches!(
                c,
                state::FanoutContinuation::ScopeTeardown { instance_key: ik, .. }
                    if *ik == instance_key
            )
        });
        own || self.signal_output_staging_halts(instance_key)
            || self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| {
                    i.parent_process_instance_key
                        .zip(i.parent_element_instance_key)
                })
                .is_some_and(|(pik, peik)| self.scope_teardown_halts(pik, peik))
    }

    /// Whether element instance `element_instance_key` of `instance_key`
    /// makes no progress: its instance is halted
    /// ([`Self::instance_is_halted`]) or a pending scope teardown halts the
    /// element ([`Self::scope_teardown_halts`]).
    pub(super) fn element_is_halted(&self, instance_key: Key, element_instance_key: Key) -> bool {
        self.instance_is_halted(instance_key)
            || self.scope_teardown_halts(instance_key, element_instance_key)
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
        if self.state.pending_fanouts.is_empty() && self.state.staged_signal_outputs.is_empty() {
            return None;
        }
        let job = |job_key: &Key| {
            self.state
                .jobs
                .get(job_key)
                .filter(|j| {
                    self.cancel_is_pending(j.instance_key)
                        || self.scope_teardown_halts(j.instance_key, j.element_instance_key)
                })
                .map(|_| EngineError::JobNotFound { job_key: *job_key })
        };
        let user_task = |user_task_key: &Key| {
            self.state
                .user_tasks
                .get(user_task_key)
                .filter(|t| {
                    self.cancel_is_pending(t.instance_key)
                        || self.scope_teardown_halts(t.instance_key, t.element_instance_key)
                })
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
                .filter(|instance_key| {
                    self.cancel_is_pending(*instance_key)
                        || self.scope_teardown_halts(*instance_key, *scope_key)
                })
                .map(|_| EngineError::ScopeNotFound {
                    scope_key: *scope_key,
                }),
            C::ResolveIncident { incident_key } => self
                .state
                .incidents
                .get(incident_key)
                .filter(|i| {
                    self.cancel_is_pending(i.instance_key)
                        || self.scope_teardown_halts(i.instance_key, i.element_instance_key)
                })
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
                .filter(|(ik, _)| {
                    self.cancel_is_pending(**ik)
                        || self.scope_teardown_halts(**ik, *ad_hoc_instance_key)
                })
                .map(|_| EngineError::AdHocSubProcessNotFound {
                    ad_hoc_instance_key: *ad_hoc_instance_key,
                }),
            // An agent element of a terminating instance is gone to the
            // caller: registering or updating its agent would mutate state
            // between cancel chunks (jobless requests bypass the job guard).
            C::CreateAgentInstance {
                element_instance_key,
                ..
            } => self
                .resolve_active_element_instance(*element_instance_key)
                .filter(|(instance_key, _)| {
                    self.cancel_is_pending(*instance_key)
                        || self.scope_teardown_halts(*instance_key, *element_instance_key)
                })
                .map(|_| EngineError::AgentInstanceElementInstanceInactive {
                    element_instance_key: *element_instance_key,
                }),
            // UPDATE asserts its process instance, so probe it first (#3123):
            // one lookup instead of a scan of every resident instance.
            C::UpdateAgentInstance {
                element_instance_key,
                process_instance_key,
                ..
            } => self
                .resolve_active_element_instance_near(*process_instance_key, *element_instance_key)
                .filter(|(instance_key, _)| {
                    self.cancel_is_pending(*instance_key)
                        || self.scope_teardown_halts(*instance_key, *element_instance_key)
                })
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
            // #3559: a halted scope must not be modified or migrated between
            // its teardown chunks; the instance itself is still active, so
            // the request is retryable once the teardown finishes.
            C::ModifyInstance { instance_key, .. } | C::MigrateInstance { instance_key, .. }
                if self.scope_teardown_pending_in(*instance_key) =>
            {
                self.state
                    .instances
                    .get(instance_key)
                    .map(|i| EngineError::InstanceNotActive {
                        instance_key: *instance_key,
                        process_id: i.process_id.clone(),
                        state: "TERMINATING",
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
        if self.fanout_byte_budget != LEGACY_FANOUT_BYTE_BUDGET {
            // #2584: byte-bounded. The recipients are delivered one at a time
            // at quiescence, each drained to completion (downstream steps
            // included) before the next, and the command's ACTUAL emitted
            // bytes are measured before admitting each one; once they reach
            // the budget the rest are deferred to the continuation
            // (`deliver_next_signal_recipient`). Measuring, not estimating,
            // covers every output a recipient can produce (mappings, gateway
            // outputs, call activities, teardown). Candidates are found
            // lazily, one past the last taken, so a small budget never scans
            // the whole count-capped prefix it cannot deliver.
            self.pending_signal_delivery = Some(Box::new(PendingSignalDelivery {
                signal_key,
                signal_name: signal_name.to_owned(),
                variables: variables.clone(),
                watermark,
                scan_from: cursor,
                remaining: self.fanout_cap.max(1),
                last_taken: None,
                delivered: 0,
                measured_upto: 0,
                spent: 0,
                claimed_gateways: BTreeSet::new(),
            }));
            return;
        }
        let lower = cursor.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        // Collect: matching open subscriptions in key order, at most one past
        // the cap (enough for the kernel to see whether a chunk remains).
        let limit = self.fanout_cap.saturating_add(1);
        let matched: Vec<Key> = self
            .state
            .signal_subscriptions
            .range((lower, std::ops::Bound::Included(watermark)))
            .filter(|(_, s)| {
                s.state == state::MessageSubscriptionState::Open
                    && s.signal_name == signal_name
                    && !self.cancel_is_pending(s.instance_key)
                    && !self.signal_recipient_halted(s, signal_key)
            })
            .map(|(k, _)| *k)
            .take(limit)
            .collect();
        // Decide.
        let chunk = fanout_budget::plan_chunk(&matched, cursor, Some(watermark), self.fanout_cap);
        let this_chunk: Vec<Key> = matched
            .get(chunk.start..chunk.end)
            .map(<[Key]>::to_vec)
            .unwrap_or_default();
        // Unbounded (an entry a pre-#2584 leader wrote, or a tickless
        // driver): the previous release's exact event order — every
        // recipient triggered first, their follow-ups drained after.
        let mut claimed_gateways: BTreeSet<(Key, Key)> = BTreeSet::new();
        for subscription_key in this_chunk {
            self.deliver_signal_recipient(
                log,
                queue,
                signal_key,
                subscription_key,
                variables,
                &mut claimed_gateways,
            );
        }
        self.finish_signal_chunk(
            log,
            signal_key,
            signal_name,
            variables,
            watermark,
            chunk.next_cursor,
        );
    }

    /// Triggers the signal on one subscription of a broadcast chunk, if it is
    /// still open. Gateway-owned subscriptions (#2004): one broadcast may
    /// match several catches of ONE waiting event-based gateway. The first
    /// (lowest subscription key) wins; the others are deleted by the
    /// gateway's trigger, never recorded as correlated.
    fn deliver_signal_recipient(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        signal_key: Key,
        subscription_key: Key,
        variables: &BTreeMap<String, Value>,
        claimed_gateways: &mut BTreeSet<(Key, Key)>,
    ) {
        // An earlier recipient may have interrupted an activity that
        // cancelled this subscription; re-check it is still open.
        let subscription = match self.state.signal_subscriptions.get(&subscription_key) {
            Some(s) if s.state == state::MessageSubscriptionState::Open => s,
            _ => return,
        };
        let instance_key = subscription.instance_key;
        let element_instance_key = subscription.element_instance_key;
        let element_id: ElementId = subscription.element_id.clone();
        let kind = subscription.kind.clone();
        // #4055 review: the trigger tears down what is left, so the
        // recipient's own pending teardown (with its stages) is cleared
        // first on EVERY delivery path. The byte-bounded path does it when
        // it plans `Deliver`; a gate closed after activation (an unavailable
        // voter) routes delivery here through the legacy path instead, and an
        // uncleared teardown would then halt a scope the trigger finishes.
        if self.incremental_stage_cleanup()
            && matches!(
                self.state.pending_fanouts.get(&subscription_key),
                Some(state::FanoutContinuation::ScopeTeardown { .. })
            )
        {
            self.clear_fanout(log, subscription_key);
        }
        if self.subscription_frozen(instance_key, element_instance_key) {
            return;
        }
        if self
            .event_gateway_trigger_target(instance_key, element_instance_key, &element_id)
            .is_some()
            && !claimed_gateways.insert((instance_key, element_instance_key))
        {
            return;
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

    /// Records the broadcast's continuation at `next` (or clears it when the
    /// broadcast is done).
    fn finish_signal_chunk(
        &mut self,
        log: &mut Vec<Event>,
        signal_key: Key,
        signal_name: &str,
        variables: &BTreeMap<String, Value>,
        watermark: Key,
        next: Option<Key>,
    ) {
        match next {
            Some(next) => {
                let continuation = state::FanoutContinuation::SignalBroadcast {
                    signal_key,
                    signal_name: signal_name.to_owned(),
                    variables: variables.clone(),
                    watermark,
                    cursor: next,
                    operation_reference: self.operation_reference,
                };
                // A chunk that only waits on its recipient's teardown chains
                // (#3049) leaves the continuation as recorded: re-journaling
                // it each tick would carry the payload for nothing.
                if self.state.pending_fanouts.get(&signal_key) == Some(&continuation) {
                    return;
                }
                self.emit(
                    log,
                    Event::FanoutContinuationRecorded {
                        partition: self.partition_id,
                        key: signal_key,
                        continuation,
                    },
                );
            }
            None => self.clear_fanout(log, signal_key),
        }
    }

    /// Whether a byte-bounded broadcast chunk still has recipients to admit
    /// or its continuation to record (#2584).
    pub(super) fn signal_delivery_pending(&self) -> bool {
        self.pending_signal_delivery.is_some()
    }

    /// Run by the fixpoint loop at quiescence while a byte-bounded broadcast
    /// chunk is pending (#2584): measures the bytes the command has emitted
    /// so far (every previous recipient fully drained), then either admits
    /// the next recipient (its trigger's follow-ups are drained before the
    /// next call) or — once the budget is reached, or the chunk is
    /// exhausted — records the continuation and ends the chunk. Each call
    /// either emits an event or ends the chunk, so the loop terminates.
    pub(super) fn deliver_next_signal_recipient(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
    ) {
        let Some(mut pending) = self.pending_signal_delivery.take() else {
            return;
        };
        // #3611: a staged output whose recipient closed (or whose instance
        // a cancel now owns) meanwhile is dropped.
        self.clear_orphaned_signal_outputs(log, pending.signal_key, false);
        let measured = log.get(pending.measured_upto..).unwrap_or_default();
        pending.spent = pending.spent.saturating_add(journal_bytes(measured));
        pending.measured_upto = log.len();
        loop {
            if !fanout_budget::admit_recipient(
                pending.spent,
                self.fanout_byte_budget,
                pending.delivered,
            ) {
                // Budget reached: defer the rest to the continuation, which
                // resumes after the last subscription taken.
                let next = self.signal_continuation(&pending);
                return self.finish_pending_signal_chunk(log, &pending, next);
            }
            if pending.remaining == 0 {
                // Count cap reached: continue past the last taken if any
                // matching subscription remains.
                let next = self.signal_continuation(&pending);
                return self.finish_pending_signal_chunk(log, &pending, next);
            }
            let Some(subscription_key) = self.next_signal_candidate(&pending) else {
                return self.finish_pending_signal_chunk(log, &pending, None);
            };
            // #3611 review: this broadcast's own teardown recipient whose
            // instance another broadcast's staging halts waits for that
            // commit, cursor kept, rather than being skipped and dropped.
            if self.is_own_teardown_recipient(subscription_key, pending.signal_key)
                && !self.is_own_staged_recipient(subscription_key, pending.signal_key)
                && self
                    .signal_recipient_instance(subscription_key)
                    .is_some_and(|ik| self.signal_output_staging_halts(ik))
            {
                let next = Some(
                    pending
                        .last_taken
                        .or(pending.scan_from)
                        .unwrap_or_else(|| subscription_key.saturating_sub(1)),
                );
                return self.finish_pending_signal_chunk(log, &pending, next);
            }
            if self.fanout_teardown_continuations {
                // #3049: an interrupting recipient whose call-activity
                // descendants' teardown does not fit is retried later, first
                // in its chunk; one that exceeds a whole chunk has those
                // descendants torn down through their own chunked-cancel
                // continuations first.
                // Collected only once a waiting retry is ruled out below: it
                // enumerates the scope again (#4058).
                let mut roots: Vec<Key> = Vec::new();
                // #3559: plus the same-instance subtree the trigger tears
                // down (the members not parked on a live called instance).
                let scope = self.signal_recipient_scope(subscription_key);
                // A scope teardown already under way runs until only what
                // its chunks cannot take is left, so the trigger's own
                // records (correlation, the handler's path) are not added to
                // a nearly full remainder. Checked before sizing, so a
                // waiting retry does not rebuild the whole remaining
                // teardown just to defer (#3559 review).
                // It also clears its spent announcement stages first (#4055).
                let teardown_pending = matches!(
                    self.state.pending_fanouts.get(&subscription_key),
                    Some(state::FanoutContinuation::ScopeTeardown { .. })
                );
                let chunking = teardown_pending
                    && (scope.as_ref().is_some_and(|(instance_key, _, members, _)| {
                        !self
                            .chunkable_scope_members(*instance_key, members)
                            .is_empty()
                    }) || self.has_spent_stages(subscription_key));
                let plan = if chunking {
                    fanout_budget::RecipientTeardown::Defer
                } else {
                    roots = self.signal_recipient_call_roots(subscription_key);
                    let mut teardown = self.call_teardown_bytes_capped(
                        &roots,
                        self.fanout_byte_budget.saturating_add(1),
                    );
                    if let Some((instance_key, _, members, _)) = &scope {
                        teardown = teardown.saturating_add(
                            self.scope_members_teardown_bytes(*instance_key, members),
                        );
                    }
                    fanout_budget::plan_recipient_teardown(
                        teardown,
                        pending.spent,
                        self.fanout_byte_budget,
                        pending.delivered,
                    )
                };
                // Nothing left that a continuation can take (no called
                // instance to cancel, no member the scope chunks may
                // terminate — e.g. the one member the trigger must tear down
                // itself is oversized on its own): chunking could never make
                // progress, so the trigger goes, alone in its chunk, like an
                // oversized member of a scope chunk (#3559 review).
                // #4034 review: a staged scope teardown's fixed metadata (its
                // record and the replay fence) is admitted against what the
                // chunk has left; a later recipient whose start no longer
                // fits is deferred, first in a fresh chunk.
                let plan = if plan == fanout_budget::RecipientTeardown::ChunkTeardown
                    && !fanout_budget::admit_teardown_start(
                        pending.spent,
                        scope.as_ref().map_or(0, |s| {
                            self.scope_teardown_start_bytes(s, subscription_key, pending.signal_key)
                        }),
                        self.fanout_byte_budget,
                        pending.delivered,
                    ) {
                    fanout_budget::RecipientTeardown::Defer
                } else {
                    plan
                };
                let plan = if plan == fanout_budget::RecipientTeardown::ChunkTeardown
                    && roots.is_empty()
                    && scope.as_ref().is_none_or(|(instance_key, _, members, _)| {
                        self.chunkable_scope_members(*instance_key, members)
                            .is_empty()
                    }) {
                    fanout_budget::RecipientTeardown::Deliver
                } else {
                    plan
                };
                if plan == fanout_budget::RecipientTeardown::Deliver {
                    // What is left fits: the trigger tears it down, so the
                    // scope is no longer halted by its chunks.
                    if matches!(
                        self.state.pending_fanouts.get(&subscription_key),
                        Some(state::FanoutContinuation::ScopeTeardown { .. })
                    ) {
                        self.clear_fanout(log, subscription_key);
                    }
                } else {
                    if plan == fanout_budget::RecipientTeardown::ChunkTeardown {
                        // The scope is halted while its called instances
                        // are torn down too, even when every member parks
                        // one (#3559 review): nothing may advance the
                        // partially torn-down scope meanwhile. Recorded
                        // before the called instances' cancels start, so
                        // its containers' TERMINATING precede theirs.
                        // Its records share this chunk's byte budget with
                        // the registrations below (#3589).
                        let scope_from = log.len();
                        if let Some(scope) = scope {
                            if !roots.is_empty()
                                || !self.chunkable_scope_members(scope.0, &scope.2).is_empty()
                            {
                                self.start_scope_teardown_continuation(
                                    log,
                                    &scope,
                                    subscription_key,
                                    pending.signal_key,
                                    pending.spent,
                                );
                            }
                        }
                        let spent = pending.spent.saturating_add(journal_bytes(
                            log.get(scope_from..).unwrap_or_default(),
                        ));
                        let recorded = log.len() > scope_from;
                        self.start_call_teardown_continuations(
                            log,
                            &roots,
                            spent,
                            pending.delivered,
                            recorded,
                            subscription_key,
                        );
                    }
                    let next = Some(
                        pending
                            .last_taken
                            .or(pending.scan_from)
                            .unwrap_or_else(|| subscription_key.saturating_sub(1)),
                    );
                    return self.finish_pending_signal_chunk(log, &pending, next);
                }
            }
            // #3611: a recipient whose output writes alone exceed the
            // budget stages them chunk by chunk first, then commits them.
            if let OutputStaging::Wait = self.stage_signal_output(log, &pending, subscription_key) {
                let next = Some(
                    pending
                        .last_taken
                        .or(pending.scan_from)
                        .unwrap_or_else(|| subscription_key.saturating_sub(1)),
                );
                return self.finish_pending_signal_chunk(log, &pending, next);
            }
            pending.remaining -= 1;
            pending.last_taken = Some(subscription_key);
            let from = log.len();
            let variables = std::mem::take(&mut pending.variables);
            self.deliver_signal_recipient(
                log,
                queue,
                pending.signal_key,
                subscription_key,
                &variables,
                &mut pending.claimed_gateways,
            );
            pending.variables = variables;
            if log.len() > from {
                pending.delivered = pending.delivered.saturating_add(1);
                self.pending_signal_delivery = Some(pending);
                return;
            }
        }
    }

    /// The next matching open subscription of a byte-bounded chunk: the
    /// lowest key above the last taken (or the chunk's cursor) and at or
    /// below the watermark, whose instance is not under a chunked cancel.
    fn next_signal_candidate(&self, pending: &PendingSignalDelivery) -> Option<Key> {
        let lower = pending
            .last_taken
            .or(pending.scan_from)
            .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        self.state
            .signal_subscriptions
            .range((lower, std::ops::Bound::Included(pending.watermark)))
            .find(|(_, s)| {
                s.state == state::MessageSubscriptionState::Open
                    && s.signal_name == pending.signal_name
                    && !self.cancel_is_pending(s.instance_key)
                    && !self.signal_recipient_halted(s, pending.signal_key)
            })
            .map(|(k, _)| *k)
    }

    /// The continuation cursor of a byte-bounded chunk that stops early:
    /// the last subscription taken, if any matching subscription remains.
    fn signal_continuation(&self, pending: &PendingSignalDelivery) -> Option<Key> {
        self.next_signal_candidate(pending)?;
        pending.last_taken.or(pending.scan_from)
    }

    fn finish_pending_signal_chunk(
        &mut self,
        log: &mut Vec<Event>,
        pending: &PendingSignalDelivery,
        next: Option<Key>,
    ) {
        // #3611: a broadcast that ends leaves no staging of its own behind
        // (a recipient it skipped could otherwise stay halted forever).
        if next.is_none() {
            self.clear_orphaned_signal_outputs(log, pending.signal_key, true);
        }
        self.finish_signal_chunk(
            log,
            pending.signal_key,
            &pending.signal_name,
            &pending.variables,
            pending.watermark,
            next,
        );
    }

    /// The live call-activity children an interrupting signal recipient's
    /// trigger would tear down (#3049), in key order: the child of an
    /// interrupted call activity, and of every call activity inside an
    /// interrupted scope (a sub-process, a multi-instance body, an ad-hoc
    /// container, or an interrupting event sub-process's host scope). Empty
    /// for a non-interrupting recipient or a closed subscription.
    fn signal_recipient_call_roots(&self, subscription_key: Key) -> Vec<Key> {
        let Some(s) = self
            .state
            .signal_subscriptions
            .get(&subscription_key)
            .filter(|s| s.state == state::MessageSubscriptionState::Open)
        else {
            return Vec::new();
        };
        // The same members the trigger's teardown visits.
        let members: BTreeSet<Key> = match &s.kind {
            state::MessageSubscriptionKind::InterruptingBoundary { .. } => {
                std::iter::once(s.element_instance_key)
                    .chain(self.scope_descendants(s.instance_key, s.element_instance_key))
                    .collect()
            }
            state::MessageSubscriptionKind::EventSubProcess {
                interrupting: true, ..
            } => self
                .event_subprocess_scope_members(s.instance_key, s.element_instance_key)
                .into_iter()
                .collect(),
            _ => return Vec::new(),
        };
        self.call_activity_children_of(&members)
            .into_values()
            .collect::<BTreeSet<Key>>()
            .into_iter()
            .collect()
    }

    /// The journal bytes tearing down `roots` and their live call-activity
    /// descendants would emit (#3049), measured record by record — each as
    /// [`Self::emission_bytes`]: normalised and with its emission side
    /// effects (#3589) — and counted only up to `limit`: the scan stops at
    /// the first record past it.
    pub(super) fn call_teardown_bytes_capped(&self, roots: &[Key], limit: u64) -> u64 {
        let mut total = 0u64;
        for root in roots {
            let mut tree = self.cancel_descendants(*root);
            tree.push(*root);
            for instance_key in tree {
                for event in self.descendant_teardown_iter(instance_key) {
                    total = total.saturating_add(self.emission_bytes(&event));
                    if total > limit {
                        return total;
                    }
                }
            }
        }
        total
    }

    /// Starts a FORCED chunked cancel (#2578, #3589) of each of `roots` not
    /// already under one (#3049): the child is `TERMINATING` — halted, as
    /// under a chunked `CancelInstance` — and the tick drives its forced
    /// teardown (no `canceling` listeners: a descendant torn down with its
    /// parent's scope is discarded outright, as when the teardown fits), its
    /// own descendants included, one bounded chunk per command. The
    /// interrupting recipient is delivered once what is left of the
    /// teardown fits a chunk.
    ///
    /// Registration itself is bounded (#3589): each root's records are
    /// charged against the fan-out cap and what the chunk has left of the
    /// byte budget (`spent` so far, `delivered` recipients before it), so a
    /// recipient with many live calls registers them across commands. The
    /// progress is durable: a registered root carries its own continuation,
    /// so the retried recipient skips it and registers the next ones.
    fn start_call_teardown_continuations(
        &mut self,
        log: &mut Vec<Event>,
        roots: &[Key],
        spent: u64,
        delivered: usize,
        recorded: bool,
        scope_key: Key,
    ) {
        let mut spent = spent;
        let mut registered = 0usize;
        // Parent before child (#3612 review): a call activity of a pending
        // scope teardown (keyed `scope_key`) is announced together with its
        // callee's registration — its `ElementTerminating` ahead of the
        // callee's `ProcessInstanceTerminating`. The calls announced here
        // are recorded once at the end in an announcement stage of their
        // own (#3698), so no later site journals them again and the
        // teardown's record never grows. Each admission is charged that
        // stage's record as it would be with that call added (record sizes
        // only grow), so the last admission bounds what the chunk writes.
        let scope = match self.state.pending_fanouts.get(&scope_key) {
            Some(c @ state::FanoutContinuation::ScopeTeardown { .. }) => Some(c.clone()),
            _ => None,
        };
        // Unmarked entry (#3698): the previous release's emission — the calls
        // are added to the teardown's own `announced`, re-recorded at its
        // key, with no stage and no fence.
        let staged = self.staged_scope_teardowns();
        if staged && scope.is_some() {
            // Containers still to announce (#3698) may hold these calls:
            // their stages go first, so no call is announced ahead of them.
            let outstanding = self
                .signal_recipient_scope(scope_key)
                .is_some_and(|s| !self.outstanding_scope_announcements(&s).is_empty());
            if outstanding {
                return;
            }
        }
        let mut stage_key: Option<Key> = None;
        let mut stage = scope.clone().map(|mut c| {
            if let state::FanoutContinuation::ScopeTeardown { announced, .. } = &mut c {
                if staged {
                    announced.clear();
                }
            }
            c
        });
        // The replay fence a staged record needs (#3698), charged with the
        // first admission that would write one.
        let fence = if staged {
            self.scope_stage_fence(scope_key)
        } else {
            None
        };
        let mut restage = false;
        // Calls added by this loop (#3699): recorded `announced` entries
        // are in the state's keyed index already.
        let mut added: std::collections::BTreeSet<Key> = std::collections::BTreeSet::new();
        for root in roots {
            let startable = self.state.instances.get(root).is_some_and(|i| {
                matches!(
                    i.state,
                    ProcessInstanceState::Active | ProcessInstanceState::Suspended
                )
            });
            if !startable || self.cancel_is_pending(*root) {
                continue;
            }
            let call = self.unannounced_scope_call(scope.as_ref(), &added, *root);
            let mut cost = self.emission_bytes(&Event::ProcessInstanceTerminating {
                instance_key: *root,
            }) + self.emission_bytes(&self.forced_teardown_fence(*root))
                + self.emission_bytes(&self.cancel_continuation_record(*root, true));
            let mut with_call = stage.clone();
            if let Some((call_eik, terminating)) = &call {
                if let Some(state::FanoutContinuation::ScopeTeardown { announced, .. }) =
                    with_call.as_mut()
                {
                    announced.push(*call_eik);
                }
                cost = cost.saturating_add(self.emission_bytes(terminating));
            }
            if restage || call.is_some() {
                if let Some(c) = &with_call {
                    // Sized at the widest key: the stage's key is minted
                    // only once something is admitted.
                    let key = if staged {
                        stage_key.unwrap_or(Key::MAX)
                    } else {
                        scope_key
                    };
                    cost = cost.saturating_add(self.emission_bytes(
                        &Event::FanoutContinuationRecorded {
                            partition: self.partition_id,
                            key,
                            continuation: c.clone(),
                        },
                    ));
                    if let Some(fence) = &fence {
                        cost = cost.saturating_add(self.emission_bytes(fence));
                    }
                }
            }
            // A chunk that already recorded its scope teardown has
            // progressed (#4034 review): a registration then must fit what
            // is left of the budget, else it waits for a later chunk.
            if !fanout_budget::admit_registration(
                spent,
                cost,
                self.fanout_byte_budget,
                registered,
                delivered,
                self.fanout_cap,
            ) || (staged
                && recorded
                && registered == 0
                && spent.saturating_add(cost) > self.fanout_byte_budget)
            {
                break;
            }
            let from = log.len();
            if let Some((call_eik, terminating)) = call {
                added.insert(call_eik);
                self.emit(log, terminating);
                stage = with_call;
                restage = true;
                if stage_key.is_none() {
                    stage_key = Some(if staged { self.mint_key() } else { scope_key });
                }
            }
            self.emit(
                log,
                Event::ProcessInstanceTerminating {
                    instance_key: *root,
                },
            );
            self.record_forced_cancel_continuation(log, *root);
            spent = spent.saturating_add(journal_bytes(log.get(from..).unwrap_or_default()));
            registered = registered.saturating_add(1);
        }
        if let (true, Some(key), Some(continuation)) = (restage, stage_key, stage) {
            if let Some(fence) = fence {
                self.emit(log, fence);
            }
            self.emit(
                log,
                Event::FanoutContinuationRecorded {
                    partition: self.partition_id,
                    key,
                    continuation,
                },
            );
        }
    }

    /// The call activity parking `callee`, when it is a member of the
    /// pending scope teardown `scope` not yet announced (#3612 review) —
    /// neither by a recorded teardown or stage nor by a call in `added` (#3698,
    /// #3699): its element instance and the `ElementTerminating`
    /// to journal.
    fn unannounced_scope_call(
        &self,
        scope: Option<&state::FanoutContinuation>,
        added: &std::collections::BTreeSet<Key>,
        callee: Key,
    ) -> Option<(Key, Event)> {
        let Some(state::FanoutContinuation::ScopeTeardown { instance_key, .. }) = scope else {
            return None;
        };
        let child = self.state.instances.get(&callee)?;
        let call_eik = child.parent_element_instance_key?;
        if child.parent_process_instance_key != Some(*instance_key)
            || added.contains(&call_eik)
            || self.terminating_announced(*instance_key, call_eik)
        {
            return None;
        }
        let element_id = self
            .element_id_of_instance(*instance_key, call_eik)
            .unwrap_or_default();
        let [terminating, _] =
            super::boundary::termination_events(*instance_key, call_eik, element_id);
        Some((call_eik, terminating))
    }

    /// The journal bytes [`Self::emit`] would write for `event` (#3589): the
    /// record after the shared normalisation ([`Self::normalize_emission`]:
    /// terminal deadlines, audit references, a delivery key sized at its
    /// widest) plus the records its emission side effects add
    /// ([`Self::emission_side_effects`]). Sizing a teardown with this, not
    /// with the raw collector records, keeps a planner from choosing to
    /// deliver a recipient whose actual output exceeds the budget.
    pub(super) fn emission_bytes(&self, event: &Event) -> u64 {
        let delivery_key = if Self::needs_delivery_key(event) {
            Key::MAX
        } else {
            0
        };
        let record = self.normalize_emission(event.clone(), delivery_key);
        let mut total = journal_bytes(std::slice::from_ref(&record));
        for effect in self.emission_side_effects(&record) {
            total = total.saturating_add(journal_bytes(std::slice::from_ref(&effect)));
        }
        total
    }

    /// The records [`Self::emit`]'s side effects add for `event`, in their
    /// widest form (sizing only): a settled job's pending agent-history
    /// entries (one `AgentHistoryDiscarded`/`Committed` each), an ended
    /// instance's active agents (their pending history discarded, then
    /// `AgentInstanceCompleted`) and its message-start lock release.
    fn emission_side_effects(&self, event: &Event) -> Vec<Event> {
        let mut effects = Vec::new();
        match event {
            Event::JobCompleted {
                job_key,
                instance_key,
                ..
            }
            | Event::JobCanceled {
                job_key,
                instance_key,
                ..
            }
            | Event::JobErrorThrown {
                job_key,
                instance_key,
                ..
            } => {
                let Some(instance) = self.state.instances.get(instance_key) else {
                    return effects;
                };
                for records in instance.agent_history.values() {
                    for record in records {
                        if record.job_key == *job_key
                            && record.commit_status
                                == crate::agent::AgentHistoryCommitStatus::Pending
                        {
                            effects.push(Event::AgentHistoryDiscarded {
                                instance_key: *instance_key,
                                agent_instance_key: record.agent_instance_key,
                                agent_history_keys: vec![record.agent_history_key],
                            });
                        }
                    }
                }
            }
            Event::ProcessInstanceCompleted { instance_key }
            | Event::ProcessInstanceTerminated { instance_key, .. } => {
                if let Some(instance) = self.state.instances.get(instance_key) {
                    for agent in instance.agent_instances.values() {
                        if !agent.status.is_active() {
                            continue;
                        }
                        let pending: Vec<Key> = instance
                            .agent_history
                            .get(&agent.agent_instance_key)
                            .into_iter()
                            .flatten()
                            .filter(|r| {
                                r.commit_status == crate::agent::AgentHistoryCommitStatus::Pending
                            })
                            .map(|r| r.agent_history_key)
                            .collect();
                        if !pending.is_empty() {
                            effects.push(Event::AgentHistoryDiscarded {
                                instance_key: *instance_key,
                                agent_instance_key: agent.agent_instance_key,
                                agent_history_keys: pending,
                            });
                        }
                        // Sized in the form `cleanup_agent_instances`
                        // emits: completed, both timestamps stamped now.
                        let mut completed = agent.clone();
                        completed.status = crate::agent::AgentInstanceStatus::Completed;
                        completed.completed_at = self.now;
                        completed.last_updated_at = self.now;
                        effects.push(Event::AgentInstanceCompleted {
                            instance_key: *instance_key,
                            agent_instance: completed,
                        });
                    }
                }
                if let Some(holder) = self.state.message_start_lock_holders.get(instance_key) {
                    effects.push(Event::MessageStartLockReleaseDispatched {
                        lock_partition: holder.lock_partition,
                        process_id: holder.process_id.clone(),
                        correlation_key: holder.correlation_key.clone(),
                        message_key: holder.message_key,
                        instance_key: *instance_key,
                        delivery_key: Key::MAX,
                    });
                }
            }
            _ => {}
        }
        effects
    }

    /// The same-instance scope an interrupting signal recipient's trigger
    /// tears down (#3559): `(instance_key, scope_eik, members)`, where
    /// `scope_eik` is the attached activity of an interrupting boundary or
    /// the host scope of an interrupting event sub-process (`0`: the process
    /// root), and `members` are the element instances inside it, sorted.
    /// `None` for a non-interrupting recipient, a closed subscription, or a
    /// scope with nothing inside it.
    pub(super) fn signal_recipient_scope(
        &self,
        subscription_key: Key,
    ) -> Option<(Key, Key, Vec<Key>, bool)> {
        let s = self
            .state
            .signal_subscriptions
            .get(&subscription_key)
            .filter(|s| s.state == state::MessageSubscriptionState::Open)?;
        let (members, clears_compensation) = match &s.kind {
            state::MessageSubscriptionKind::InterruptingBoundary { .. } => (
                self.scope_descendants(s.instance_key, s.element_instance_key),
                true,
            ),
            state::MessageSubscriptionKind::EventSubProcess {
                interrupting: true, ..
            } => (
                self.event_subprocess_scope_members(s.instance_key, s.element_instance_key),
                false,
            ),
            _ => return None,
        };
        (!members.is_empty()).then_some((
            s.instance_key,
            s.element_instance_key,
            members,
            clears_compensation,
        ))
    }

    /// The members a scope-teardown chunk may terminate on their own (#3559):
    /// the innermost ones (no other member nested inside them) that do not
    /// park a live called instance (that one is torn down by its own
    /// chunked cancel first), newest first.
    pub(super) fn chunkable_scope_members(&self, instance_key: Key, members: &[Key]) -> Vec<Key> {
        let parents: BTreeSet<Key> = members
            .iter()
            .map(|m| self.scope_of(instance_key, *m))
            .collect();
        let member_set: BTreeSet<Key> = members.iter().copied().collect();
        // The per-parent index, not a scan of every resident instance
        // (#3612 review): this runs on every chunk and waiting retry.
        let calling: BTreeSet<Key> = self
            .live_callees_of_instance(instance_key)
            .into_keys()
            .filter(|k| member_set.contains(k))
            .collect();
        let mut leaves: Vec<Key> = members
            .iter()
            .copied()
            .filter(|m| !parents.contains(m) && !calling.contains(m))
            .collect();
        leaves.reverse();
        // The trigger tears down at least one member itself: emptying the
        // scope ahead of it would let the scope (the process root under an
        // event sub-process) complete instead of being interrupted.
        // Members of the same join in the same flow scope as the reserved
        // one are reserved with it (#3559 review): tearing one down emits a
        // `ParallelJoinReset`, which drops every parked key of that join and
        // scope (migration can merge several), the reserved one included.
        if leaves.len() == members.len() {
            if let Some(reserved) = leaves.pop() {
                if self.is_parked_join(instance_key, reserved) {
                    let group = |m: Key| {
                        let id = self.element_id_of_instance(instance_key, m);
                        let scope = self.scope_of(instance_key, m);
                        (id, scope)
                    };
                    let (id, scope) = group(reserved);
                    leaves.retain(|m| {
                        let resets = self.is_parked_join(instance_key, *m)
                            || id.as_deref().is_some_and(|id| {
                                self.join_eik(instance_key, scope, id) == Some(*m)
                            });
                        !(resets && group(*m) == (id.clone(), scope))
                    });
                }
            }
        }
        leaves
    }

    /// The journal bytes terminating `members` (a scope's members, nested
    /// ones included) would emit (#3559), counting only `instance_key`'s own
    /// records: a live called instance's teardown, nested in its call
    /// activity's, is already charged by `call_teardown_bytes_capped`
    /// (#3612 review).
    pub(super) fn scope_members_teardown_bytes(&self, instance_key: Key, members: &[Key]) -> u64 {
        let mut events = self.element_teardown_events(instance_key, members, None);
        events.retain(|e| e.instance_key().is_none_or(|k| k == instance_key));
        self.scope_teardown_bytes(&events)
    }

    /// The journal bytes a scope teardown's planners charge for `events`:
    /// what [`Self::emit`] writes for them ([`Self::emission_bytes`], the
    /// lifecycle instants included) once those instants are recorded (#4906).
    /// Until the partition activated them, the raw records' bytes, as the
    /// previous release sizes them: the estimate decides where a chunk ends,
    /// so replicas on both releases must agree on it.
    fn scope_teardown_bytes(&self, events: &[Event]) -> u64 {
        if !self.records_element_instants() {
            return journal_bytes(events);
        }
        events.iter().fold(0u64, |total, event| {
            total.saturating_add(self.emission_bytes(event))
        })
    }

    /// Halts `scope_eik` of `instance_key` for an interrupting signal
    /// recipient whose same-instance teardown exceeds a whole chunk (#3559):
    /// records a [`state::FanoutContinuation::ScopeTeardown`] keyed by the
    /// recipient's subscription, unless one is already recorded. The tick
    /// then terminates the scope's innermost members one bounded chunk per
    /// command, and the broadcast delivers the trigger once what is left
    /// fits.
    fn start_scope_teardown_continuation(
        &mut self,
        log: &mut Vec<Event>,
        scope: &(Key, Key, Vec<Key>, bool),
        subscription_key: Key,
        signal_key: Key,
        spent: u64,
    ) {
        if self.state.pending_fanouts.contains_key(&subscription_key) {
            return;
        }
        let (instance_key, scope_eik, members, includes_scope) = scope;
        let (instance_key, scope_eik, includes_scope) =
            (*instance_key, *scope_eik, *includes_scope);
        // Parent before child (#3559 review): the chunks terminate the
        // innermost members first, so each container's TERMINATING is
        // journaled ahead of every descendant's, and recorded so no later
        // site journals it again. Staged within the byte budget (#3698):
        // this command announces the containers that fit what it has left;
        // the chunks announce the rest before they terminate any member.
        let containers = self.scope_teardown_announcements(
            instance_key,
            scope_eik,
            members,
            includes_scope,
            false,
        );
        let template = state::FanoutContinuation::ScopeTeardown {
            instance_key,
            scope_element_instance_key: scope_eik,
            subscription_key,
            signal_key,
            operation_reference: self.operation_reference,
            announced: Vec::new(),
        };
        self.stage_scope_announcements(log, subscription_key, template, &containers, spent, false);
    }

    /// The fixed bytes starting a staged scope teardown for
    /// `subscription_key` journals before any container is announced
    /// (#4034 review): its record with nothing `announced` and the replay
    /// fence when this partition has none yet. Zero when the teardown is
    /// already recorded or not staged (the unmarked emission is unbudgeted).
    fn scope_teardown_start_bytes(
        &self,
        scope: &(Key, Key, Vec<Key>, bool),
        subscription_key: Key,
        signal_key: Key,
    ) -> u64 {
        if !self.staged_scope_teardowns()
            || self.state.pending_fanouts.contains_key(&subscription_key)
        {
            return 0;
        }
        let (instance_key, scope_eik, _, _) = scope;
        let record = Event::FanoutContinuationRecorded {
            partition: self.partition_id,
            key: subscription_key,
            continuation: state::FanoutContinuation::ScopeTeardown {
                instance_key: *instance_key,
                scope_element_instance_key: *scope_eik,
                subscription_key,
                signal_key,
                operation_reference: self.operation_reference,
                announced: Vec::new(),
            },
        };
        let fence = self
            .scope_stage_fence(*instance_key)
            .map_or(0, |f| self.emission_bytes(&f));
        self.emission_bytes(&record).saturating_add(fence)
    }

    /// Journals the `ElementTerminating` of the leading `containers` that
    /// fit the byte budget (#3698), parent first, then the
    /// [`state::FanoutContinuation::ScopeTeardown`] `template` at `key`
    /// recording them as `announced`: every container's entry in the
    /// record is charged with its announcement, so the continuation
    /// metadata is budgeted too. Emitted before the record: once it is
    /// pending, `emit` drops these keys' TERMINATING. With `must_progress`
    /// at least one container is announced. Returns how many were.
    fn stage_scope_announcements(
        &mut self,
        log: &mut Vec<Event>,
        key: Key,
        template: state::FanoutContinuation,
        containers: &[Key],
        spent: u64,
        must_progress: bool,
    ) -> usize {
        let state::FanoutContinuation::ScopeTeardown { instance_key, .. } = template else {
            return 0;
        };
        let partition = self.partition_id;
        let record = |continuation: state::FanoutContinuation| Event::FanoutContinuationRecorded {
            partition,
            key,
            continuation,
        };
        // Unmarked entry: the previous release announced every container at
        // once, unbudgeted and unfenced.
        let (budget, fence) = if self.staged_scope_teardowns() {
            (
                self.fanout_byte_budget,
                self.scope_stage_fence(instance_key),
            )
        } else {
            (u64::MAX, None)
        };
        let mut spent = spent.saturating_add(self.emission_bytes(&record(template.clone())));
        if let Some(fence) = &fence {
            spent = spent.saturating_add(self.emission_bytes(fence));
        }
        let mut staged: Vec<(Key, Event)> = Vec::new();
        for eik in containers {
            let element_id = self
                .element_id_of_instance(instance_key, *eik)
                .unwrap_or_default();
            let [terminating, _] =
                super::boundary::termination_events(instance_key, *eik, element_id);
            // The key's decimal digits plus its separator in `announced`.
            let entry = u64::try_from(eik.to_string().len())
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            let cost = self.emission_bytes(&terminating).saturating_add(entry);
            if !fanout_budget::admit_announcement(spent, cost, budget, staged.len(), must_progress)
            {
                break;
            }
            spent = spent.saturating_add(cost);
            staged.push((*eik, terminating));
        }
        let taken = staged.len();
        if let Some(fence) = fence {
            self.emit(log, fence);
        }
        let mut announced = Vec::with_capacity(taken);
        for (eik, terminating) in staged {
            self.emit(log, terminating);
            announced.push(eik);
        }
        let mut continuation = template;
        if let state::FanoutContinuation::ScopeTeardown {
            announced: slot, ..
        } = &mut continuation
        {
            *slot = announced;
        }
        let event = record(continuation);
        self.emit(log, event);
        taken
    }

    /// The containers of the pending scope teardown recorded for
    /// `subscription_key` whose `ElementTerminating` is not journaled yet
    /// (#3698), parent first. The chunks announce them before they
    /// terminate any member, so a member is never terminated ahead of a
    /// container holding it.
    fn outstanding_scope_announcements(&self, scope: &(Key, Key, Vec<Key>, bool)) -> Vec<Key> {
        let (instance_key, scope_eik, members, includes_scope) = scope;
        // Filtered before any depth is computed (#4034 review): once every
        // container is announced, a chunk walks no ancestor chain at all.
        self.scope_teardown_announcements(*instance_key, *scope_eik, members, *includes_scope, true)
    }

    /// Whether scope teardowns use the staged announcement semantics
    /// (#3698): under a marked entry, or once this partition's journal
    /// carries the replay fence (#4034 review). A teardown started staged
    /// stays staged when a later entry arrives unmarked (an unreachable
    /// peer closed the capability gate), and a pre-#3698 build can no
    /// longer read the partition anyway, so nothing is gained by reverting.
    fn staged_scope_teardowns(&self) -> bool {
        self.scope_teardown_stages || self.state.scope_teardown_staged
    }

    /// The [`Event::ScopeTeardownStaged`] replay fence (#3698) to journal
    /// before a scope-teardown record written under the staged semantics,
    /// unless this partition's journal already carries it: written once per
    /// partition, as replay is all-or-nothing from the first record.
    fn scope_stage_fence(&self, key: Key) -> Option<Event> {
        (!self.state.scope_teardown_staged).then_some(Event::ScopeTeardownStaged {
            partition: self.partition_id,
            key,
        })
    }

    /// Whether the continuation at `key` is an announcement stage of the
    /// scope teardown keyed by its `subscription_key` (#3698): recorded at
    /// a minted key, it only carries `announced` and runs no chunk.
    fn is_announcement_stage(key: Key, continuation: &state::FanoutContinuation) -> bool {
        matches!(
            continuation,
            state::FanoutContinuation::ScopeTeardown { subscription_key, .. } if *subscription_key != key
        )
    }

    /// One chunk of a same-instance scope teardown (#3559): terminates the
    /// scope's innermost members that fit the byte budget (at least one).
    /// Clears the continuation once the recipient's subscription is gone
    /// (delivered, or its scope ended another way) or nothing is left
    /// inside the scope; waits (emits nothing) while only members parked on
    /// a called instance under its own chunked cancel remain.
    fn scope_teardown_chunk(&mut self, log: &mut Vec<Event>, key: Key, subscription_key: Key) {
        let Some((instance_key, scope_eik, members, clears_compensation)) =
            self.signal_recipient_scope(subscription_key)
        else {
            // Nothing left to tear down: the stages go first, a batch per
            // chunk, and the teardown's own record last (#4055).
            if !self.clear_teardown_stages(log, subscription_key, false) {
                self.clear_fanout(log, key);
            }
            return;
        };
        // Suspended or cancelling. With no spent stage to clear, a waiting
        // retry has nothing to do, so it does not list the leaves (#4058).
        let halted = self.instance_is_halted(instance_key);
        if halted && !self.has_spent_stages(subscription_key) {
            return;
        }
        // #4055: bookkeeping only, so a halted instance does not hold it
        // back (its trigger waits for it). Unless halted, the stages are
        // read last: spent ones pile up while members remain, and a chunk
        // that still has one to terminate must not reread them all (#4058).
        // Without incremental cleanup there are none to clear, so the
        // leaves wait until a member is about to be terminated.
        let listed = self
            .incremental_stage_cleanup()
            .then(|| self.chunkable_scope_members(instance_key, &members));
        if listed.as_ref().is_some_and(Vec::is_empty)
            && (halted || self.has_spent_stages(subscription_key))
        {
            self.clear_teardown_stages(log, subscription_key, true);
            return;
        }
        if halted {
            // The instance makes no progress, and a cancel tears the scope down itself.
            return;
        }
        // Parent before child (#3698): containers the starting command had
        // no budget left to announce are announced first, one bounded
        // stage per chunk, before any member is terminated.
        let scope = (instance_key, scope_eik, members, clears_compensation);
        let staged = self.staged_scope_teardowns();
        let outstanding = if staged {
            self.outstanding_scope_announcements(&scope)
        } else {
            Vec::new()
        };
        let (instance_key, _, members, clears_compensation) = scope;
        if staged && !outstanding.is_empty() {
            let Some(template) = self.state.pending_fanouts.get(&key).cloned() else {
                return;
            };
            let stage = self.mint_key();
            self.stage_scope_announcements(log, stage, template, &outstanding, 0, true);
            return;
        }
        let leaves = listed.unwrap_or_else(|| self.chunkable_scope_members(instance_key, &members));
        let teardowns = self.scope_teardown_prefix(instance_key, &leaves, clears_compensation);
        // Charge what `emit` actually journals (#3559 review): the pre-emit
        // estimate (`scope_teardown_bytes`) only decides whether the next
        // member is tried; the bytes spent are measured off the log.
        let mut spent = 0u64;
        let mut taken = 0usize;
        for (estimate, events) in teardowns {
            if !fanout_budget::scope_teardown_member_fits(
                spent,
                estimate,
                self.fanout_byte_budget,
                taken,
            ) {
                break;
            }
            let from = log.len();
            for event in events {
                self.emit(log, event);
            }
            spent = spent.saturating_add(journal_bytes(log.get(from..).unwrap_or_default()));
            taken = taken.saturating_add(1);
        }
    }

    /// The teardown events of the leading `members` a scope-teardown chunk
    /// may take (#3559), each with its estimated journal bytes: built one
    /// member at a time and stopped after the first that no longer fits the
    /// byte budget, so a chunk never materializes the rest of a wide scope
    /// (#3559 review). With `clears_compensation` (an interrupting
    /// boundary), each member also drops the compensation state scoped to
    /// it: once it is gone, the trigger's scope-wide cleanup can no longer
    /// see it.
    pub(super) fn scope_teardown_prefix(
        &self,
        instance_key: Key,
        members: &[Key],
        clears_compensation: bool,
    ) -> Vec<(u64, Vec<Event>)> {
        let mut out = Vec::new();
        if members.is_empty() {
            return out;
        }
        let index = self.teardown_index(instance_key);
        let mut spent = 0u64;
        for (taken, member) in members.iter().enumerate() {
            let mut events = self.element_teardown_events(
                instance_key,
                std::slice::from_ref(member),
                Some(&index),
            );
            if clears_compensation {
                // An innermost member (`chunkable_scope_members`) has nothing
                // nested inside it.
                self.push_scoped_compensation_cleared(&mut events, instance_key, *member, &[]);
            }
            let bytes = self.scope_teardown_bytes(&events);
            let fits = fanout_budget::scope_teardown_member_fits(
                spent,
                bytes,
                self.fanout_byte_budget,
                taken,
            );
            out.push((bytes, events));
            if !fits {
                break;
            }
            spent = spent.saturating_add(bytes);
        }
        out
    }

    /// The containers a scope teardown halting `scope_eik` announces up
    /// front (#3559 review), parent first: `scope_eik` itself when the
    /// trigger terminates it (`includes_scope`: an interrupting boundary's
    /// attached activity; an event sub-process's host scope stays live),
    /// then every member with another member inside it, shallowest first.
    /// A call activity whose only descendant is its called instance is not
    /// announced: that instance's teardown is registered within the chunk's
    /// byte budget across commands (#3589), so announcing every live call
    /// up front would put an unbounded record set in one command.
    /// Each such call is announced instead with its callee's registration
    /// (`start_call_teardown_continuations`, #3612 review).
    /// With `outstanding_only`, containers whose `ElementTerminating` is
    /// already journaled are dropped before their depth is computed.
    fn scope_teardown_announcements(
        &self,
        instance_key: Key,
        scope_eik: Key,
        members: &[Key],
        includes_scope: bool,
        outstanding_only: bool,
    ) -> Vec<Key> {
        let pending = |m: Key| !outstanding_only || !self.terminating_announced(instance_key, m);
        let member_set: BTreeSet<Key> = members.iter().copied().collect();
        let parents: BTreeSet<Key> = members
            .iter()
            .map(|m| self.scope_of(instance_key, *m))
            .filter(|p| member_set.contains(p))
            .collect();
        // Depth inside the scope: the members between `m` and `scope_eik`.
        // Shared ancestors are walked once (#4058).
        let mut depths: BTreeMap<Key, usize> = BTreeMap::new();
        let mut containers: Vec<(usize, Key)> = members
            .iter()
            .copied()
            .filter(|m| parents.contains(m) && pending(*m))
            .map(|m| {
                let depth = memoized_depth(m, members.len(), &mut depths, |k| {
                    Some(self.scope_of(instance_key, k)).filter(|p| member_set.contains(p))
                });
                (depth, m)
            })
            .collect();
        containers.sort_unstable();
        let mut out = Vec::with_capacity(containers.len().saturating_add(1));
        if includes_scope && pending(scope_eik) {
            out.push(scope_eik);
        }
        out.extend(containers.into_iter().map(|(_, m)| m));
        out
    }

    /// Whether the `ElementTerminating` of `element_instance_key` was
    /// already journaled by a scope teardown (#3559 review): it is announced
    /// by a pending one, or by one cleared earlier in this command.
    pub(super) fn terminating_announced(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        if self
            .announced_terminating
            .contains(&(instance_key, element_instance_key))
        {
            return true;
        }
        self.state
            .scope_teardown_has_announced(instance_key, element_instance_key)
    }

    /// Clears a pending continuation at `key`, if one is recorded.
    fn clear_fanout(&mut self, log: &mut Vec<Event>, key: Key) {
        // A scope teardown is cleared with its announcement stages (#3698):
        // they only record what it announced.
        let mut keys = vec![key];
        if let Some(c @ state::FanoutContinuation::ScopeTeardown { .. }) =
            self.state.pending_fanouts.get(&key)
        {
            // Under incremental cleanup (#4055) the teardown's own chunks
            // cleared the spent stages already: only the few announcing an
            // element the trigger itself terminates are left.
            if !Self::is_announcement_stage(key, c) {
                keys.extend(self.state.pending_fanouts.iter().filter_map(
                    |(k, other)| match other {
                        state::FanoutContinuation::ScopeTeardown {
                            subscription_key, ..
                        } if *subscription_key == key && *k != key => Some(*k),
                        _ => None,
                    },
                ));
            }
        }
        for key in keys {
            if let Some(state::FanoutContinuation::ScopeTeardown {
                instance_key,
                announced,
                ..
            }) = self.state.pending_fanouts.get(&key)
            {
                // The trigger this clears for (or whatever ended the scope)
                // may still terminate the announced containers in this
                // command.
                let instance_key = *instance_key;
                for eik in announced.clone() {
                    self.announced_terminating.insert((instance_key, eik));
                }
            }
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
    ///
    /// Byte-bounded too (#3589) once teardown continuations are enabled and
    /// the engine runs a byte budget: each record is admitted only while the
    /// chunk's measured output plus that record's
    /// [`Self::emission_bytes`] fits the budget (the first record of a chunk
    /// always goes, so the chain progresses), and a listener chain starts
    /// only while the measured output is below it. A FORCED continuation
    /// (a call-activity descendant torn down with its parent's scope,
    /// #3049) discards its tree outright — no `canceling` listener starts,
    /// exactly as the unsplit teardown would — so it never waits on workers.
    fn cancel_instance_chunk(&mut self, log: &mut Vec<Event>, instance_key: Key) {
        let forced = matches!(
            self.state.pending_fanouts.get(&instance_key),
            Some(state::FanoutContinuation::CancelInstance { forced: true, .. })
        );
        let bytes = (self.fanout_teardown_continuations
            && self.fanout_byte_budget != LEGACY_FANOUT_BYTE_BUDGET)
            .then_some(self.fanout_byte_budget);
        let mut budget = CancelChunkBudget {
            records: fanout_budget::truncate(usize::MAX, self.fanout_cap),
            bytes,
            // What the command already logged (the initial chunk's
            // `ProcessInstanceTerminating`) counts against the budget; the
            // first record of the chunk still always goes (`emitted == 0`).
            spent: if bytes.is_some() {
                journal_bytes(log)
            } else {
                0
            },
            emitted: 0,
        };
        for child in self.cancel_descendants(instance_key) {
            let records =
                self.descendant_teardown_events(child, fanout_budget::probe_limit(budget.records));
            if !self.spend_cancel_budget(log, &mut budget, records) {
                return self.record_cancel_continuation_as(log, instance_key, forced);
            }
        }
        if forced {
            // The root's own discard, its terminal record held back so the
            // continuation clears first (as on the listener path below).
            let records: Vec<Event> = self
                .descendant_teardown_events(
                    instance_key,
                    fanout_budget::probe_limit(budget.records),
                )
                .into_iter()
                .filter(|e| !matches!(e, Event::ProcessInstanceTerminated { .. }))
                .collect();
            if !self.spend_cancel_budget(log, &mut budget, records)
                || !self.admit_cancel_finalization(&budget, instance_key)
            {
                return self.record_cancel_continuation_as(log, instance_key, true);
            }
            self.clear_fanout(log, instance_key);
            self.emit(
                log,
                Event::ProcessInstanceTerminated {
                    instance_key,
                    terminated_at: 0,
                },
            );
            return;
        }
        let mut phase = 0;
        while phase < CANCEL_PHASES {
            let events = self.chunked_cancel_phase_events(
                instance_key,
                phase,
                fanout_budget::probe_limit(budget.records),
            );
            if !self.spend_cancel_budget(log, &mut budget, events) {
                return self.record_cancel_continuation(log, instance_key);
            }
            phase += 1;
        }
        // The chain starts walk only the tasks whose chain is still to start
        // (#3583): a started chain leaves that slot, so the walk is bounded
        // by the budget however many chains are running.
        let starts =
            self.cancel_listener_starts(instance_key, fanout_budget::probe_limit(budget.records));
        for (key, eik, element_id, first) in starts {
            if budget.records == 0
                || !fanout_budget::admit_listener_start(budget.spent, budget.bytes, budget.emitted)
            {
                return self.record_cancel_continuation(log, instance_key);
            }
            let from = log.len();
            self.start_canceling_chains(log, instance_key, vec![(key, eik, element_id, first)]);
            budget.charge(log.get(from..).unwrap_or_default());
            budget.records = budget.records.saturating_sub(1);
        }
        if !self.canceling_chain_running(instance_key)
            && !self.admit_cancel_finalization(&budget, instance_key)
        {
            return self.record_cancel_continuation(log, instance_key);
        }
        self.clear_fanout(log, instance_key);
        // Every chain is started: terminate now, or let the last running
        // chain to drain terminate the instance.
        if !self.canceling_chain_running(instance_key) {
            self.emit(
                log,
                Event::ProcessInstanceTerminated {
                    instance_key,
                    terminated_at: 0,
                },
            );
        }
    }

    /// Whether a byte-bounded chunk can also finish the cancel of
    /// `instance_key`: clear its continuation and terminate it, with the
    /// termination's side effects (agent cleanup, message-start lock
    /// release) (#3589). Otherwise the chunk leaves the continuation pending
    /// and the next chunk finishes it. Always true when not byte-bounded.
    fn admit_cancel_finalization(&self, budget: &CancelChunkBudget, instance_key: Key) -> bool {
        let Some(limit) = budget.bytes else {
            return true;
        };
        let clear = Event::FanoutContinuationCleared {
            partition: self.partition_id,
            key: instance_key,
        };
        let mut cost = self
            .emission_bytes(&clear)
            .saturating_add(self.emission_bytes(&Event::ProcessInstanceTerminated {
                instance_key,
                terminated_at: 0,
            }));
        // r4980592912: the lock release may append a `DeferredStartDrain`
        // continuation for the released queue; reserve it here.
        if let Some(holder) = self.state.message_start_lock_holders.get(&instance_key) {
            let queued = self
                .state
                .message_start_deferred
                .get(&holder.process_id)
                .and_then(|m| m.get(&holder.correlation_key))
                .is_some_and(|q| !q.is_empty());
            if holder.lock_partition == self.partition_id && queued {
                cost =
                    cost.saturating_add(self.emission_bytes(&Event::FanoutContinuationRecorded {
                        partition: self.partition_id,
                        key: Key::MAX,
                        continuation: state::FanoutContinuation::DeferredStartDrain {
                            process_id: holder.process_id.clone(),
                            correlation_key: holder.correlation_key.clone(),
                            operation_reference: self.operation_reference,
                        },
                    }));
            }
        }
        fanout_budget::admit_record(budget.spent, cost, limit, budget.emitted)
    }

    /// Emits as many of `events` as `budget` allows (its record cap and, when
    /// byte-bounded, its bytes — each record's [`Self::emission_bytes`]
    /// admitted before it runs, its measured output charged after) and
    /// charges them. Returns whether all of them fit.
    fn spend_cancel_budget(
        &mut self,
        log: &mut Vec<Event>,
        budget: &mut CancelChunkBudget,
        events: Vec<Event>,
    ) -> bool {
        let len = events.len();
        let mut taken = 0usize;
        for event in events {
            if budget.records == 0 {
                break;
            }
            if let Some(limit) = budget.bytes {
                let cost = self.emission_bytes(&event);
                if !fanout_budget::admit_record(budget.spent, cost, limit, budget.emitted) {
                    break;
                }
            }
            let from = log.len();
            self.emit(log, event);
            budget.charge(log.get(from..).unwrap_or_default());
            budget.records = budget.records.saturating_sub(1);
            taken += 1;
        }
        taken == len
    }

    fn record_cancel_continuation(&mut self, log: &mut Vec<Event>, instance_key: Key) {
        self.record_cancel_continuation_as(log, instance_key, false);
    }

    /// Records a FORCED chunked-cancel continuation (#3589): see
    /// [`Self::cancel_instance_chunk`].
    fn record_forced_cancel_continuation(&mut self, log: &mut Vec<Event>, instance_key: Key) {
        self.record_cancel_continuation_as(log, instance_key, true);
    }

    fn record_cancel_continuation_as(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        forced: bool,
    ) {
        if forced && !self.state.fanout_teardown_fenced {
            // #3558: the replay fence a pre-#3049 reader rejects, written
            // once per partition (keyed on the journaled fence, not the
            // capability latch a drain or legacy restore sets unfenced): replay is all-or-nothing from the first
            // record (a pruned prefix fails closed, and a v11 snapshot is
            // refused), so the first fence already rejects every later
            // forced record. The registration cost reserves it regardless.
            let fence = self.forced_teardown_fence(instance_key);
            self.emit(log, fence);
        }
        let record = self.cancel_continuation_record(instance_key, forced);
        self.emit(log, record);
    }

    /// The replay fence (#3558) written before a forced cancel continuation
    /// of `instance_key`; see [`Event::FanoutTeardownForced`].
    fn forced_teardown_fence(&self, instance_key: Key) -> Event {
        Event::FanoutTeardownForced {
            partition: self.partition_id,
            key: instance_key,
        }
    }

    /// The `FanoutContinuationRecorded` of a chunked cancel of `instance_key`.
    fn cancel_continuation_record(&self, instance_key: Key, forced: bool) -> Event {
        Event::FanoutContinuationRecorded {
            partition: self.partition_id,
            key: instance_key,
            continuation: state::FanoutContinuation::CancelInstance {
                instance_key,
                operation_reference: self.operation_reference,
                forced,
            },
        }
    }

    /// Whether a user task of `instance_key` is running a `canceling`
    /// listener chain.
    pub(super) fn canceling_chain_running(&self, instance_key: Key) -> bool {
        self.state.any_canceling_chain(instance_key)
    }

    /// The live call-activity descendants of `instance_key`, deepest first
    /// (every descendant of an instance precedes it).
    pub(super) fn cancel_descendants(&self, instance_key: Key) -> Vec<Key> {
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
        let events = self.cancel_phase_iter(instance_key, phase, true);
        events
            .filter(|e| match e {
                // An incident raised by a retained chain (a failing listener
                // expression, or its job's retries running out) is that
                // chain's recovery path: resolving it would leave the task
                // pending forever. Earlier incidents on the element were
                // resolved by the chunk that ran this phase before starting
                // the chain, so every one still open here is the chain's.
                Event::IncidentResolved { incident_key, .. } => {
                    !self.state.incidents.get(incident_key).is_some_and(|i| {
                        self.state
                            .canceling_chain_on(instance_key, i.element_instance_key)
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
            Some(state::FanoutContinuation::DeferredStartDrain {
                process_id,
                correlation_key,
                ..
            }) => {
                // Cleared first: the chunk records a fresh continuation if
                // dead entries are still left after its slice.
                self.clear_fanout(log, key);
                self.drain_deferred_message_starts(log, queue, process_id, correlation_key, true);
            }
            Some(
                c @ state::FanoutContinuation::ScopeTeardown {
                    subscription_key, ..
                },
            ) => {
                if !Self::is_announcement_stage(key, &c) {
                    return self.scope_teardown_chunk(log, key, subscription_key);
                }
                // An announcement stage (#3698) is cleared with its scope
                // teardown; one outliving it (e.g. recorded by an older
                // leader) clears itself.
                if !matches!(
                    self.state.pending_fanouts.get(&subscription_key),
                    Some(state::FanoutContinuation::ScopeTeardown { .. })
                ) {
                    self.clear_fanout(log, key);
                }
            }
        }
    }

    /// Whether this partition clears a finished scope teardown's
    /// announcement stages incrementally (#4055): the host setting
    /// ([`Self::set_scope_teardown_stage_cleanup`]) or the durable
    /// activation of [`SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY`].
    fn incremental_stage_cleanup(&self) -> bool {
        self.scope_teardown_stage_cleanup
            || self
                .state
                .activated_capabilities
                .contains(SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY)
    }

    /// The announcement stages of the scope teardown keyed
    /// `subscription_key`, in key order, evaluated lazily (#4055). With
    /// `spent_only`, those still announcing a live element are left out:
    /// they suppress the duplicate `ElementTerminating` of whatever
    /// terminates it.
    fn teardown_stages(
        &self,
        subscription_key: Key,
        spent_only: bool,
    ) -> impl Iterator<Item = Key> + '_ {
        self.state
            .pending_fanouts
            .iter()
            .filter(move |(key, c)| match c {
                state::FanoutContinuation::ScopeTeardown {
                    instance_key,
                    subscription_key: sub,
                    announced,
                    ..
                } if *sub == subscription_key && **key != subscription_key => {
                    #[cfg(test)]
                    STAGES_EXAMINED.with(|c| c.set(c.get().saturating_add(1)));
                    !spent_only
                        || self.state.instances.get(instance_key).is_none_or(|i| {
                            !announced
                                .iter()
                                .any(|e| i.active.contains_key(e) || i.scopes.contains_key(e))
                        })
                }
                _ => false,
            })
            .map(|(key, _)| *key)
    }

    /// Whether the scope teardown keyed `subscription_key` still has spent
    /// announcement stages its chunks clear before the trigger is delivered
    /// (#4055). Delivering first would leave them to the delivering command
    /// (past its byte budget) or behind it (halting the scope while nothing
    /// revisits it once they are gone).
    pub(super) fn has_spent_stages(&self, subscription_key: Key) -> bool {
        self.incremental_stage_cleanup()
            && self
                .teardown_stages(subscription_key, true)
                .next()
                .is_some()
    }

    /// One chunk of incremental stage cleanup (#4055): clears, in key
    /// order, the leading [`Self::teardown_stages`] whose
    /// `FanoutContinuationCleared` records fit the byte budget (at least
    /// one, so the chain ends), sizing none past the first that does not
    /// fit. Returns whether it cleared any.
    fn clear_teardown_stages(
        &mut self,
        log: &mut Vec<Event>,
        subscription_key: Key,
        spent_only: bool,
    ) -> bool {
        if !self.incremental_stage_cleanup() {
            return false;
        }
        let mut batch: Vec<Key> = Vec::new();
        let mut spent = 0u64;
        for key in self.teardown_stages(subscription_key, spent_only) {
            let bytes = self.stage_clear_bytes(key);
            if !fanout_budget::scope_teardown_member_fits(
                spent,
                bytes,
                self.fanout_byte_budget,
                batch.len(),
            ) {
                break;
            }
            spent = spent.saturating_add(bytes);
            batch.push(key);
        }
        let cleared = !batch.is_empty();
        for key in batch {
            self.clear_fanout(log, key);
        }
        cleared
    }

    /// The journal bytes clearing the announcement stage at `key` emits.
    fn stage_clear_bytes(&self, key: Key) -> u64 {
        #[cfg(test)]
        STAGE_CLEARS_SIZED.with(|c| c.set(c.get().saturating_add(1)));
        self.emission_bytes(&Event::FanoutContinuationCleared {
            partition: self.partition_id,
            key,
        })
    }

    /// Records a [`state::FanoutContinuation::DeferredStartDrain`] (#3645)
    /// for `(process_id, correlation_key)` unless one is already pending.
    pub(super) fn record_deferred_start_drain(
        &mut self,
        log: &mut Vec<Event>,
        process_id: String,
        correlation_key: String,
    ) {
        // Indexed (r4979433785): no scan of every pending continuation.
        if self
            .state
            .deferred_start_drain_pending(&process_id, &correlation_key)
        {
            return;
        }
        let key = self.mint_key();
        self.emit(
            log,
            Event::FanoutContinuationRecorded {
                partition: self.partition_id,
                key,
                continuation: state::FanoutContinuation::DeferredStartDrain {
                    process_id,
                    correlation_key,
                    operation_reference: self.operation_reference,
                },
            },
        );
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
            }
            | state::FanoutContinuation::DeferredStartDrain {
                operation_reference,
                ..
            }
            | state::FanoutContinuation::ScopeTeardown {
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
    ///
    /// A live announcement stage (#3698) does no work on its own — it is
    /// cleared with its scope teardown — so it is left out while that
    /// teardown is pending (#4034 review); an orphaned one is listed so its
    /// chunk clears it.
    pub fn pending_fanout_keys(&self) -> Vec<Key> {
        self.state
            .pending_fanouts
            .iter()
            .filter(|(key, c)| match c {
                state::FanoutContinuation::ScopeTeardown {
                    subscription_key, ..
                } if Self::is_announcement_stage(**key, c) => !matches!(
                    self.state.pending_fanouts.get(subscription_key),
                    Some(state::FanoutContinuation::ScopeTeardown { .. })
                ),
                _ => true,
            })
            .map(|(key, _)| *key)
            .collect()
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
            // Drops queue entries and starts a fresh instance: nothing cold
            // to page in.
            state::FanoutContinuation::DeferredStartDrain { .. } => None,
            // #3559: a scope-teardown chunk reads (a part of) one instance's
            // tree, which a cancel of that instance pages in whole.
            state::FanoutContinuation::ScopeTeardown { instance_key, .. } => {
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
            state::FanoutContinuation::CancelInstance { .. }
            | state::FanoutContinuation::DeferredStartDrain { .. }
            | state::FanoutContinuation::ScopeTeardown { .. } => None,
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
        self.cancel_phase_iter(instance_key, phase, false)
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
        self.cancel_phase_iter(instance_key, phase, false)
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
    pub(super) fn descendant_teardown_iter(&self, child: Key) -> impl Iterator<Item = Event> + '_ {
        use super::boundary::{
            conditional_cancel_event, job_cancel_event, signal_cancel_event, timer_cancel_event,
            user_task_cancel_event,
        };
        // Same predicates and constructors as the eager path (one source of
        // truth in `boundary`); only the iteration is lazy here.
        let now = self.now;
        let st = &self.state;
        // Each source is the child's slice of the per-instance live index
        // (#2821), so the walk never visits another instance's records nor
        // the child's already-settled ones.
        let jobs = st
            .live_jobs_of(child)
            .map(move |j| job_cancel_event(j, child, now));
        let timers = st
            .live_timers_of(child)
            .map(move |t| timer_cancel_event(t, child));
        let messages = st
            .live_message_subscriptions_of(child)
            .map(Self::disarm_subscription_event);
        let signals = st
            .live_signal_subscriptions_of(child)
            .map(move |s| signal_cancel_event(s, child));
        let conditionals = st
            .live_conditional_subscriptions_of(child)
            .map(move |s| conditional_cancel_event(s, child));
        let user_tasks = st
            .live_user_tasks_of(child)
            .map(move |t| user_task_cancel_event(t, child, now));
        jobs.chain(timers)
            .chain(messages)
            .chain(signals)
            .chain(conditionals)
            .chain(user_tasks)
            .chain(std::iter::once(Event::ProcessInstanceTerminated {
                instance_key: child,
                terminated_at: 0,
            }))
    }

    /// The cancel records of one phase, lazily and ordered by key: 0 jobs, 1
    /// timers, 2 message subscriptions, 3 signal subscriptions, 4
    /// conditional subscriptions, 5 user tasks without a `canceling`
    /// listener, 6 open incidents. Each source is the instance's slice of
    /// the per-instance live index (#2821), key-ordered, so callers cap the
    /// walk with `take` (#2663) and the walk itself visits only the
    /// instance's still-live records: never another instance's, and never
    /// the prefix an earlier chunk already cancelled.
    ///
    /// `retain_chains` is set by a chunk of a chunked cancel only: the
    /// `canceling` chains an earlier chunk started keep their listener jobs
    /// and tasks, which their drain cancels. The at-once cancel (and its
    /// sizing count) cancels them outright, as a task deferring a
    /// `canceling` transition started before this cancel (e.g. after a
    /// multi-instance completion condition) must not survive termination.
    fn cancel_phase_iter(
        &self,
        instance_key: Key,
        phase: usize,
        retain_chains: bool,
    ) -> Box<dyn Iterator<Item = Event> + '_> {
        let now = self.now;
        match phase {
            0 if retain_chains => {
                Box::new(self.state.cancelable_jobs_of(instance_key).map(move |j| {
                    Event::JobCanceled {
                        job_key: j.key,
                        instance_key,
                        canceled_at: now,
                        deadline: None, // stamped centrally in `emit` (#1440)
                    }
                }))
            }
            0 => Box::new(self.state.live_jobs_of(instance_key).map(move |j| {
                Event::JobCanceled {
                    job_key: j.key,
                    instance_key,
                    canceled_at: now,
                    deadline: None, // stamped centrally in `emit` (#1440)
                }
            })),
            1 => Box::new(self.state.live_timers_of(instance_key).map(move |t| {
                Event::TimerCanceled {
                    timer_key: t.key,
                    instance_key,
                    element_instance_key: t.element_instance_key,
                    element_id: t.element_id.clone(),
                }
            })),
            2 => Box::new(
                self.state
                    .live_message_subscriptions_of(instance_key)
                    .map(Self::disarm_subscription_event),
            ),
            3 => Box::new(
                self.state
                    .live_signal_subscriptions_of(instance_key)
                    .map(move |s| Event::SignalSubscriptionCanceled {
                        subscription_key: s.key,
                        instance_key,
                        element_instance_key: s.element_instance_key,
                        element_id: s.element_id.clone(),
                    }),
            ),
            4 => Box::new(
                self.state
                    .live_conditional_subscriptions_of(instance_key)
                    .map(move |s| Event::ConditionalSubscriptionCanceled {
                        subscription_key: s.key,
                        instance_key,
                        element_instance_key: s.element_instance_key,
                        element_id: s.element_id.clone(),
                    }),
            ),
            5 if retain_chains => {
                Box::new(self.cancel_user_tasks(instance_key, false).map(move |t| {
                    Event::UserTaskCanceled {
                        user_task_key: t.key,
                        instance_key,
                        canceled_at: now,
                    }
                }))
            }
            5 => {
                let globals = self
                    .has_global_task_listeners_for(crate::model::TaskListenerEventType::Canceling);
                Box::new(
                    self.state
                        .at_once_cancel_tasks_of(instance_key, globals)
                        .map(move |t| Event::UserTaskCanceled {
                            user_task_key: t.key,
                            instance_key,
                            canceled_at: now,
                        }),
                )
            }
            // Terminating the instance terminates every element carrying an
            // open incident, and Zeebe resolves those incidents with their
            // element (`JobWorkerElementIncidentTest#
            // shouldResolveIncidentIfTaskIsTerminated`) — none may linger on
            // a terminated instance.
            6 => Box::new(self.state.live_incidents_of(instance_key).map(move |i| {
                Event::IncidentResolved {
                    incident_key: i.key,
                    instance_key,
                    job_key: i.job_key,
                    resolved_at: now,
                    operation_reference: None,
                }
            })),
            _ => Box::new(std::iter::empty()),
        }
    }

    /// The instance's live user tasks not yet running a `canceling` chain,
    /// by key, that a cancel cancels outright (`chains == false`, phase 5)
    /// or starts the `canceling` chain of (`chains == true`, ADR 0037 §6).
    /// A task already deferring another transition is cancelled outright
    /// (its in-flight listener job is cancelled with the other jobs). Each
    /// side walks only its own [`CancelSlot`]s (#3583), so neither visits
    /// the other's tasks nor the chains already running.
    fn cancel_user_tasks(
        &self,
        instance_key: Key,
        chains: bool,
    ) -> Box<dyn Iterator<Item = &state::UserTask> + '_> {
        let globals =
            self.has_global_task_listeners_for(crate::model::TaskListenerEventType::Canceling);
        let st = &self.state;
        match (chains, globals) {
            (false, false) => Box::new(st.cancel_slots_tasks_of(
                instance_key,
                CancelSlot::Free,
                CancelSlot::Plain,
            )),
            (false, true) => Box::new(st.cancel_slot_tasks_of(instance_key, CancelSlot::Free)),
            (true, false) => Box::new(st.cancel_slot_tasks_of(instance_key, CancelSlot::Listening)),
            (true, true) => Box::new(st.cancel_slots_tasks_of(
                instance_key,
                CancelSlot::Plain,
                CancelSlot::Listening,
            )),
        }
    }

    /// The `canceling` listener chains to start, by user-task key, at most
    /// `limit` of them (#2663).
    fn cancel_listener_starts(
        &self,
        instance_key: Key,
        limit: usize,
    ) -> Vec<(Key, Key, ElementId, crate::model::TaskListener)> {
        self.cancel_user_tasks(instance_key, true)
            .filter_map(|t| {
                self.task_listeners_of(
                    instance_key,
                    &t.element_id,
                    crate::model::TaskListenerEventType::Canceling,
                )
                .first()
                .cloned()
                .map(|first| (t.key, t.element_instance_key, t.element_id.clone(), first))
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
                chain: Vec::new(),
                interrupting_boundary: None,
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
            self.emit(
                log,
                Event::ProcessInstanceTerminated {
                    instance_key,
                    terminated_at: 0,
                },
            );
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

/// A byte-bounded broadcast chunk being delivered one recipient at a time
/// (#2584). Per-command scratch on the engine, never persisted: the chunk's
/// outcome is journaled as its recipients' events plus the continuation.
#[derive(Clone, Debug)]
pub(super) struct PendingSignalDelivery {
    pub(super) signal_key: Key,
    signal_name: String,
    pub(super) variables: BTreeMap<String, Value>,
    watermark: Key,
    /// The chunk's starting cursor (exclusive; `None`: from the first key).
    scan_from: Option<Key>,
    /// How many more candidates the count cap lets this chunk take.
    remaining: usize,
    /// The last subscription key taken (delivered or skipped).
    last_taken: Option<Key>,
    /// Recipients whose delivery emitted anything.
    pub(super) delivered: usize,
    /// How much of the command's log `spent` covers.
    pub(super) measured_upto: usize,
    /// The measured journal bytes of `log[..measured_upto]`.
    pub(super) spent: u64,
    claimed_gateways: BTreeSet<(Key, Key)>,
}

/// A writer that only counts (saturating) the bytes written to it.
#[cfg(feature = "serde")]
struct CountingSink(u64);

#[cfg(feature = "serde")]
impl std::io::Write for CountingSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len() as u64);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The journal bytes `events` occupy (#2584): each record's serialized JSON
/// body plus its per-record framing. An unserializable record counts as the
/// whole budget, so measurement fails closed. Without `serde` the engine
/// journals nothing, so there is no frame to bound: every record measures
/// zero bytes. (One function with a gated block, not a `not(feature)` twin:
/// the clippy matrix lints only the `serde` build, #1368.)
pub(crate) fn journal_bytes(events: &[Event]) -> u64 {
    let total = 0u64;
    #[cfg(feature = "serde")]
    let total = {
        let mut total = total;
        for event in events {
            // Count through a sink rather than allocating the body (#2584
            // review r4908027016).
            let mut sink = CountingSink(0);
            let body = serde_json::to_writer(&mut sink, event).map_or(u64::MAX, |()| sink.0);
            total = total
                .saturating_add(body)
                .saturating_add(super::install_stage::STAGED_INSTALL_RECORD_OVERHEAD_BYTES);
        }
        total
    };
    let _ = events;
    total
}

/// The JSON bytes of a staged signal-output token (0 without the `serde`
/// feature, like [`journal_bytes`]; an unserializable token fails closed at
/// the whole budget). One function with a gated block, not a
/// `not(feature)` twin: the clippy matrix lints only the `serde` build.
pub(crate) fn staged_token_bytes(token: &crate::state::staged_output::StagedToken) -> u64 {
    let total = 0u64;
    #[cfg(feature = "serde")]
    let total = {
        let mut sink = CountingSink(total);
        serde_json::to_writer(&mut sink, token).map_or(u64::MAX, |()| sink.0)
    };
    let _ = token;
    total
}

#[cfg(test)]
mod teardown_fence_tests {
    use super::Engine;
    use crate::Event;

    fn fences(log: &[Event]) -> usize {
        log.iter()
            .filter(|e| matches!(e, Event::FanoutTeardownForced { .. }))
            .count()
    }

    /// r4989223671 (#3558): the capability latch can be set WITHOUT a
    /// journaled fence — by a `DeferredStartDrain` record, or backfilled on a
    /// legacy v10 snapshot restore. A later forced record must still be
    /// fenced, or a pre-#3049 build replaying complete history drops `forced`.
    #[test]
    fn forced_record_is_fenced_when_latch_was_set_unfenced() {
        let mut engine = Engine::new();
        engine.state.fanout_teardown_latched = true;
        let mut log = Vec::new();
        engine.record_forced_cancel_continuation(&mut log, 7);
        assert_eq!(fences(&log), 1, "latched-but-unfenced state still fences");
        assert!(matches!(
            log.first(),
            Some(Event::FanoutTeardownForced { .. })
        ));
        engine.record_forced_cancel_continuation(&mut log, 8);
        assert_eq!(fences(&log), 1, "the fence is written once");
    }

    /// The unforced path never writes the fence.
    #[test]
    fn unforced_record_is_never_fenced() {
        let mut engine = Engine::new();
        let mut log = Vec::new();
        engine.record_cancel_continuation(&mut log, 7);
        assert_eq!(fences(&log), 0);
    }
}

#[cfg(test)]
mod memoized_depth_tests {
    use std::collections::BTreeMap;

    use super::{memoized_depth, Key};

    /// The per-member walk the memoized one replaced (#4058).
    fn naive(key: Key, members: usize, parent_of: impl Fn(Key) -> Option<Key>) -> usize {
        let mut depth = 0usize;
        let mut current = parent_of(key);
        while let Some(parent) = current {
            if depth > members {
                break;
            }
            depth += 1;
            current = parent_of(parent);
        }
        depth
    }

    /// Every parent mapping over 5 members, cyclic ones included, ranked in
    /// both visiting orders.
    #[test]
    fn matches_the_naive_walk_on_every_small_mapping() {
        const N: u64 = 5;
        for code in 0..(N + 1).pow(5) {
            // Digit k of `code`: 0 is "no enclosing member", else that key.
            let parent_of = |k: Key| {
                let digit = (1..k).fold(code, |c, _| c / (N + 1)) % (N + 1);
                (digit != 0).then_some(digit)
            };
            let up: Vec<Key> = (1..=N).collect();
            let down: Vec<Key> = (1..=N).rev().collect();
            for order in [up, down] {
                let mut depths = BTreeMap::new();
                for k in order {
                    assert_eq!(
                        memoized_depth(k, 5, &mut depths, parent_of),
                        naive(k, 5, parent_of),
                        "mapping {code}, member {k}"
                    );
                }
            }
        }
    }

    /// Ranking every member of a chain of N nested containers looks each
    /// enclosing member up at most twice, not once per ancestor (#4058).
    #[test]
    fn a_deep_chain_is_walked_once() {
        const N: u64 = 1_000;
        let lookups = std::cell::Cell::new(0usize);
        let mut depths = BTreeMap::new();
        for k in 1..=N {
            let depth = memoized_depth(k, N as usize, &mut depths, |k| {
                lookups.set(lookups.get() + 1);
                (k < N).then_some(k + 1)
            });
            assert_eq!(depth as u64, N - k);
        }
        assert!(lookups.get() <= 2 * N as usize, "{} lookups", lookups.get());
    }
}
