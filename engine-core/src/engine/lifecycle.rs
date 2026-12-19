//! The BPMN element lifecycle: instance start, activation, completion, flow routing through gateways and joins, sub-process/terminate ends and instance teardown.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use super::join_guard::JoinKind;
use super::resolve::JobProps;
use super::{
    boundary, call_activity, check_business_id, completion_step, expression, gateway_route,
    join_bookkeeping, join_guard, message_start_lock, Engine, EngineError, Step,
};
use crate::event::{Event, MessageStartCorrelation};
use crate::model::{ElementId, ElementKind, IncomingFlow, Value};
use crate::state::{self, Key, ProcessInstanceState};

impl Engine {
    /// Creates a fresh process instance and queues its start event for
    /// activation. Shared by `CreateInstance`, message-start correlation, and
    /// timer-start firing.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_instance(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        process_id: String,
        start_event: ElementId,
        variables: BTreeMap<String, Value>,
        tags: Vec<String>,
        business_id: Option<String>,
        process_definition_key: Key,
    ) -> Key {
        let instance_key = self.mint_key();
        // Pin to the given version; a `0` key (start-event / dispatch callers)
        // resolves to the current latest for this process id.
        let (process_definition_key, version) = self
            .state
            .process_versions
            .get(&process_definition_key)
            .or_else(|| self.state.processes.get(&process_id))
            .map(|d| (d.key, d.version))
            .unwrap_or((process_definition_key, 0));
        self.emit(
            log,
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                variables,
                created_at: self.now,
                tags,
                business_id,
                process_definition_key,
                version,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            },
        );
        queue.push_back(Step::Activate {
            instance_key,
            element_id: start_event,
            scope: 0,
            via: None,
        });
        instance_key
    }

    /// Places a start-triggered (message-start / timer-start) instance. On a
    /// single-partition host it creates it locally — byte-identical to the
    /// historical path. In a multi-partition cluster it round-robins a target
    /// partition: a local target creates inline; a remote target emits a routable
    /// [`Event::StartInstanceDispatched`] carrying the full creation payload, and
    /// the host routes a `DispatchStartInstance` to that partition (which mints
    /// the instance in its own namespace). This spreads start-triggered load
    /// across the cluster instead of piling every such instance onto the deploy
    /// partition.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_or_dispatch_instance(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        process_id: String,
        start_event: ElementId,
        variables: BTreeMap<String, Value>,
        tags: Vec<String>,
        business_id: Option<String>,
        message_start: Option<MessageStartCorrelation>,
        source_definition_key: Key,
    ) {
        let target = if self.num_partitions <= 1 {
            self.partition_id
        } else {
            let target = self.start_dispatch_rr % self.num_partitions;
            self.start_dispatch_rr = self.start_dispatch_rr.wrapping_add(1);
            target
        };
        if target == self.partition_id {
            self.start_message_or_plain_instance(
                log,
                queue,
                process_id,
                start_event,
                variables,
                tags,
                business_id,
                message_start,
            );
        } else {
            // Mint the stable delivery identity (#1497) on THIS (the source)
            // partition: a host re-delivery carries it to the target, whose
            // routed-delivery ledger dedups a re-delivery after a lost ack.
            let delivery_key = self.mint_key();
            // #2404: retained until acknowledged only past the replicated
            // `start-dispatch-ack-v1` latch (the rolling-upgrade boundary).
            let plan = super::start_dispatch::dispatch_plan(
                self.start_dispatch_ack_envelope,
                self.state.start_dispatch_ack_latched,
            );
            self.record_start_dispatch_latch(log, plan.record_activation);
            let ack_protocol = plan.ack_protocol;
            self.emit(
                log,
                Event::StartInstanceDispatched {
                    process_id,
                    start_element_id: start_event,
                    variables,
                    tags,
                    business_id,
                    target_partition: target,
                    message_start,
                    delivery_key,
                    source_definition_key,
                    ack_protocol,
                },
            );
        }
    }

    /// Creates a start-triggered instance locally and, when a message start
    /// event triggered it, records the correlation (#1300) right after the
    /// instance exists. The single creation path for message-start instances
    /// (inline and cross-partition dispatch), so no path can skip the record.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_message_or_plain_instance(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        process_id: String,
        start_event: ElementId,
        variables: BTreeMap<String, Value>,
        tags: Vec<String>,
        business_id: Option<String>,
        message_start: Option<MessageStartCorrelation>,
    ) {
        let instance_key = self.start_instance(
            log,
            queue,
            process_id.clone(),
            start_event.clone(),
            variables,
            tags,
            business_id,
            // A message start pins the definition whose subscription correlated
            // the message, so a redeploy between dispatch and delivery cannot
            // run a different version than the correlation record names.
            message_start
                .as_ref()
                .map_or(0, |m| m.process_definition_key),
        );
        if message_start.is_some() {
            // Every message-start instance this drain creates shares one
            // budget (#2391): a chain of deferred starts, each released by the
            // previous instance ending, cannot run a fresh budget per instance.
            let (root, shared) = super::step_budget::message_start_root(
                self.budget_scope,
                self.message_start_budget_root,
                instance_key,
            );
            self.message_start_budget_root = shared;
            if root != instance_key {
                self.budget_roots.insert(instance_key, root);
            }
        }
        if let Some(m) = message_start {
            self.emit(
                log,
                Event::MessageStartEventCorrelated {
                    message_key: m.message_key,
                    subscription_key: m.process_definition_key,
                    process_definition_key: m.process_definition_key,
                    process_id,
                    instance_key,
                    element_id: start_event,
                    message_name: m.message_name,
                    correlation_key: m.correlation_key,
                    lock_partition: m.lock_partition,
                },
            );
        }
    }

    /// Releases the message-start lock (#2137) `instance_key` holds, if any,
    /// as it ends: inline when the lock lives on this partition (and starts
    /// the next deferred message start on the next quiescent pass), else by a
    /// routed [`Event::MessageStartLockReleaseDispatched`].
    pub(super) fn release_message_start_lock_of(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
    ) {
        let Some(holder) = self
            .state
            .message_start_lock_holders
            .get(&instance_key)
            .cloned()
        else {
            return;
        };
        self.release_message_start_lock(
            log,
            holder.lock_partition,
            holder.process_id,
            holder.correlation_key,
            holder.message_key,
            instance_key,
        );
    }

    /// The single release path for a message-start lock (#2137): inline when
    /// the lock lives on this partition (the next deferred start runs on the
    /// next quiescent pass), else by a routed
    /// [`Event::MessageStartLockReleaseDispatched`]. Used both when a holder
    /// ends and when a lock-bearing start mints no instance (a dispatch
    /// suppressed by definition suspension), so no path can strand a lock.
    pub(super) fn release_message_start_lock(
        &mut self,
        log: &mut Vec<Event>,
        lock_partition: u64,
        process_id: String,
        correlation_key: String,
        message_key: Key,
        instance_key: Key,
    ) {
        if lock_partition == self.partition_id {
            self.emit(
                log,
                Event::MessageStartLockReleased {
                    partition: self.partition_id,
                    process_id: process_id.clone(),
                    correlation_key: correlation_key.clone(),
                    message_key,
                    instance_key,
                },
            );
            self.pending_lock_releases
                .push((process_id, correlation_key));
        } else {
            let delivery_key = self.mint_key();
            self.emit(
                log,
                Event::MessageStartLockReleaseDispatched {
                    lock_partition,
                    process_id,
                    correlation_key,
                    message_key,
                    instance_key,
                    delivery_key,
                },
            );
        }
    }

    /// Starts the next deferred message start (#2137) waiting on every lock
    /// released since the last pass, dropping the expired ones ahead of it.
    /// Returns whether any event was emitted.
    pub(super) fn start_next_deferred_message_starts(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
    ) -> bool {
        let from = log.len();
        let released = std::mem::take(&mut self.pending_lock_releases);
        // r4980592865/r4982436137: the byte memo is per-command scratch, so
        // every release of every quiescent pass measures only the suffix.
        for (process_id, correlation_key) in released {
            self.drain_deferred_message_starts(log, queue, process_id, correlation_key, false);
        }
        log.len() > from
    }

    /// The collector for one released lock: gathers the deferred queue's
    /// deadlines lazily, asks [`message_start_lock::next_startable_deferred`] which entry
    /// starts, drops the expired ones before it and starts that one under a
    /// fresh lock.
    pub(super) fn start_next_deferred_message_start(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        process_id: String,
        correlation_key: String,
    ) {
        self.drain_deferred_message_starts(log, queue, process_id, correlation_key, false);
    }

    /// The body of [`Self::start_next_deferred_message_start`]. `fresh` is
    /// true in a `DeferredStartDrain` continuation chunk (#3645): only a
    /// fresh chunk may force its first drop past the byte budget, since the
    /// releasing command's earlier output already counts against it.
    pub(super) fn drain_deferred_message_starts(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        process_id: String,
        correlation_key: String,
        fresh: bool,
    ) {
        let lock_held = self
            .state
            .message_start_locks
            .get(&process_id)
            .is_some_and(|m| m.contains_key(&correlation_key));
        if lock_held {
            return;
        }
        // Borrow the queue: read deadlines/keys only, and clone just the one
        // start we dispatch (not the whole backlog with its variables).
        let Some(deferred) = self
            .state
            .message_start_deferred
            .get(&process_id)
            .and_then(|m| m.get(&correlation_key))
        else {
            return;
        };
        if deferred.is_empty() {
            return;
        }
        // Scan lazily to the first live entry: no copy of the backlog, so
        // draining N live starts costs O(1) per release, not O(N).
        // A start whose pinned definition was suspended after it was
        // deferred is dropped like an expired one (r4749974818): a publish to
        // a suspended definition starts no instance either.
        let now = self.now;
        // Likewise a start pinned to a version deleted since (#1954): it is
        // dropped, never released onto the latest remaining version.
        let suspended = &self.state.suspended_process_definitions;
        let deleted = &self.state.deleted_resources;
        // #3209: nor is a start released onto a definition whose deletion
        // is draining.
        let draining = &self.state.draining_resource_deletions;
        // #3645 (r4979433881): with continuations on, a chunk drops at most
        // `records` entries, so scan and collect only that slice plus one
        // lookahead entry, never the whole dead prefix.
        // r4982436183: the record cap is shared by every release of the
        // command, so only what earlier releases left is available here.
        let records = super::fanout_budget::truncate(usize::MAX, self.fanout_cap)
            .saturating_sub(self.deferred_drain_drops);
        let window = if self.fanout_teardown_continuations {
            records.saturating_add(1)
        } else {
            usize::MAX
        };
        let next = message_start_lock::next_startable_deferred(
            deferred.iter().take(window).map(|d| {
                let k = d.process_definition_key;
                (
                    d.deadline,
                    suspended.contains(&k) || deleted.contains_key(&k) || draining.contains_key(&k),
                )
            }),
            now,
        );
        // Entries beyond the window are unscanned: `more` marks a dead
        // prefix that may continue past it.
        let more = next.is_none() && deferred.len() > window;
        let drop_until = next.unwrap_or(deferred.len().min(window));
        let removed: Vec<Key> = deferred
            .iter()
            .take(drop_until)
            .map(|d| d.message_key)
            .collect();
        // r4982436284: only the successor's position is kept; its entry (and
        // variables) is cloned once, by the chunk that actually starts it.
        let selected = next.filter(|&i| i < deferred.len());
        // #3645: the dropped prefix is unbounded, so once continuations are
        // enabled it is dropped a byte-/record-budgeted slice per command and
        // the rest resumes through a durable `DeferredStartDrain`
        // continuation, never inside the releasing command.
        let mut budget = self.fanout_teardown_continuations.then(|| {
            // Room is reserved for the trailing continuation record, so a
            // chunk that stops early still fits the budget.
            let reserve = super::fanout::journal_bytes(&[Event::FanoutContinuationRecorded {
                partition: self.partition_id,
                key: Key::MAX,
                continuation: crate::state::FanoutContinuation::DeferredStartDrain {
                    process_id: process_id.clone(),
                    correlation_key: correlation_key.clone(),
                    operation_reference: self.operation_reference,
                },
            }]);
            // r4982436228: the unbounded sentinel of a tickless driver is no
            // byte bound, so it never forces a continuation it cannot drive.
            let bytes = self
                .deferred_drain_byte_bounded()
                .then(|| self.fanout_byte_budget.saturating_sub(reserve));
            let spent = if bytes.is_some() {
                self.measure_command_log(log)
            } else {
                0
            };
            (records, bytes, spent)
        });
        let mut emitted = 0usize;
        let total = removed.len();
        for message_key in removed {
            let event = Event::MessageStartDeferredRemoved {
                partition: self.partition_id,
                process_id: process_id.clone(),
                correlation_key: correlation_key.clone(),
                message_key,
            };
            if let Some((records, bytes, spent)) = budget.as_mut() {
                let cost = bytes.map_or(0, |_| self.emission_bytes(&event));
                if !message_start_lock::admit_deferred_drop(
                    *records, emitted, *spent, cost, *bytes, fresh,
                ) {
                    break;
                }
                *spent = spent.saturating_add(cost);
            }
            self.emit(log, event);
            emitted = emitted.saturating_add(1);
        }
        self.deferred_drain_drops = self.deferred_drain_drops.saturating_add(emitted);
        // A live successor is started under a byte budget only by a chunk
        // that dropped nothing and has room for its removal, lock and start
        // (r4979434019, r4985072302); otherwise it goes to a fresh chunk,
        // which always starts it (forced progress).
        let start_fits = match budget {
            Some((_, Some(limit), spent)) => {
                emitted == 0
                    && (fresh
                        || selected.is_some_and(|i| {
                            self.deferred_start_fits(&process_id, &correlation_key, i, spent, limit)
                        }))
            }
            _ => true,
        };
        if emitted < total || more || (selected.is_some() && !start_fits) {
            self.record_deferred_start_drain(log, process_id, correlation_key);
            return;
        }
        // The dropped prefix is gone from the queue now: the successor moved
        // up by exactly the entries removed ahead of it.
        let Some(d) = selected.and_then(|i| {
            let i = i.saturating_sub(total);
            self.state
                .message_start_deferred
                .get(&process_id)
                .and_then(|m| m.get(&correlation_key))
                .and_then(|q| q.get(i))
                .cloned()
        }) else {
            return;
        };
        self.emit(
            log,
            Event::MessageStartDeferredRemoved {
                partition: self.partition_id,
                process_id: process_id.clone(),
                correlation_key: correlation_key.clone(),
                message_key: d.message_key,
            },
        );
        self.emit(
            log,
            Event::MessageStartLockAcquired {
                partition: self.partition_id,
                process_id: process_id.clone(),
                correlation_key: correlation_key.clone(),
                message_key: d.message_key,
            },
        );
        self.start_or_dispatch_instance(
            log,
            queue,
            process_id,
            d.start_element_id,
            d.variables,
            Vec::new(),
            d.business_id,
            Some(MessageStartCorrelation {
                message_key: d.message_key,
                process_definition_key: d.process_definition_key,
                message_name: d.message_name,
                correlation_key,
                lock_partition: Some(self.partition_id),
            }),
            d.process_definition_key,
        );
    }

    /// Whether deferred-start drains run under a real byte budget: neither
    /// the legacy nor the tickless unbounded sentinel (r4982436228).
    fn deferred_drain_byte_bounded(&self) -> bool {
        self.fanout_byte_budget != super::fanout::LEGACY_FANOUT_BYTE_BUDGET
            && self.fanout_byte_budget != super::fanout::UNBOUNDED_FANOUT_BYTE_BUDGET
    }

    /// The serialized size of the command log so far, measuring only the
    /// suffix appended since the last call (the log is append-only within a
    /// command; the memo is per-command scratch, r4982436137).
    fn measure_command_log(&mut self, log: &[Event]) -> u64 {
        let (len, measured) = self.deferred_drain_memo;
        let bytes = match log.get(len..) {
            Some(suffix) => measured.saturating_add(super::fanout::journal_bytes(suffix)),
            None => super::fanout::journal_bytes(log),
        };
        self.deferred_drain_memo = (log.len(), bytes);
        bytes
    }

    /// Whether starting the deferred entry at `index` fits the remaining
    /// byte budget of a releasing command (r4985072302): its removal, lock
    /// acquisition and an estimate of the start, at least its variables
    /// once more than the removal record already carries.
    fn deferred_start_fits(
        &self,
        process_id: &str,
        correlation_key: &str,
        index: usize,
        spent: u64,
        limit: u64,
    ) -> bool {
        let Some(d) = self
            .state
            .message_start_deferred
            .get(process_id)
            .and_then(|m| m.get(correlation_key))
            .and_then(|q| q.get(index))
        else {
            return false;
        };
        let removal = Event::MessageStartDeferredRemoved {
            partition: self.partition_id,
            process_id: process_id.to_string(),
            correlation_key: correlation_key.to_string(),
            message_key: d.message_key,
        };
        let acquired = Event::MessageStartLockAcquired {
            partition: self.partition_id,
            process_id: process_id.to_string(),
            correlation_key: correlation_key.to_string(),
            message_key: d.message_key,
        };
        // The start carries the payload at least once more.
        let start = Event::VariablesUpdated {
            instance_key: Key::MAX,
            variables: d.variables.clone(),
        };
        let cost = self
            .emission_bytes(&removal)
            .saturating_add(self.emission_bytes(&acquired))
            .saturating_add(self.emission_bytes(&start));
        spent.saturating_add(cost) <= limit
    }

    pub(super) fn activate(
        &mut self,
        instance_key: Key,
        element_id: String,
        scope: Key,
        via: Option<IncomingFlow>,
        pending: &VecDeque<Step>,
    ) -> (Vec<Event>, Vec<Step>) {
        // A parallel or inclusive gateway with more than one incoming flow is a
        // join: its activation is guarded instead of running per arrival.
        let join = self.join_kind(instance_key, &element_id);
        if let completion_step::ActivationRoute::Join =
            completion_step::activation_route(join.is_some(), false)
        {
            if let Some(join) = join {
                return self.activate_join(instance_key, element_id, scope, via, join, pending);
            }
        }
        let element_instance_key = self.mint_key();
        self.activate_with_key(instance_key, element_id, scope, element_instance_key)
    }

    /// [`Engine::activate`] for a LEGACY race member ([`Step::ActivateLegacyRaceMember`],
    /// #1676): tags the catch's [`Event::ElementActivating`] with the gateway
    /// activation that armed it, exactly as the pre-#2004 runtime did.
    pub(super) fn activate_legacy_race_member(
        &mut self,
        instance_key: Key,
        element_id: String,
        scope: Key,
        via: Option<IncomingFlow>,
        race: Key,
        pending: &VecDeque<Step>,
    ) -> (Vec<Event>, Vec<Step>) {
        let join = self.join_kind(instance_key, &element_id);
        let tag_race = match completion_step::activation_route(join.is_some(), true) {
            completion_step::ActivationRoute::Join => match join {
                Some(join) => {
                    return self.activate_join(instance_key, element_id, scope, via, join, pending)
                }
                None => false,
            },
            completion_step::ActivationRoute::Activate { tag_race } => tag_race,
        };
        let element_instance_key = self.mint_key();
        let (mut events, followups) =
            self.activate_with_key(instance_key, element_id, scope, element_instance_key);
        if tag_race {
            // Tag the catch with the gateway activation that armed it (#1676).
            for event in &mut events {
                if let Event::ElementActivating {
                    element_instance_key: eik,
                    race: tagged,
                    ..
                } = event
                {
                    if *eik == element_instance_key {
                        *tagged = Some(race);
                    }
                }
            }
        }
        (events, followups)
    }

    /// Activates `element_id` with a caller-minted `element_instance_key` (every
    /// caller mints its own key — [`activate`](Self::activate) does so after the
    /// join guard; the compensation-throw path mints its handler keys BEFORE
    /// emitting `CompensationTriggered`, so the journaled
    /// `handler_instance_keys` binding (#897) matches the instances the
    /// activations actually use).
    pub(super) fn activate_with_key(
        &mut self,
        instance_key: Key,
        element_id: String,
        scope: Key,
        element_instance_key: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let kind = self.element_kind(instance_key, &element_id);

        // A multi-instance activity: unless we are already inside its body (i.e.
        // this is one of its children, running in the body scope), this
        // activation opens the multi-instance body — it evaluates the input
        // collection and fans out one child per item instead of instantiating a
        // single activity.
        let is_mi_child = scope != 0
            && self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.multi_instances.get(&scope))
                .map(|mi| mi.element_id == element_id)
                .unwrap_or(false);
        if !is_mi_child {
            if let Some(mi) = self.multi_instance_of(instance_key, &element_id) {
                // A multi-instance activity runs as a body instance keyed by the
                // caller-minted `element_instance_key` — for a compensation
                // handler this is the exact key the throw journaled in
                // `handler_instance_keys` (#897), so the body's completion can
                // route back to that throw.
                return self.activate_multi_instance_body(
                    instance_key,
                    element_id,
                    scope,
                    mi,
                    element_instance_key,
                );
            }
        }

        let mut events = vec![Event::ElementActivating {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
            scope,
            race: None,
        }];
        let mut followups = Vec::new();

        // A sub-process is itself a variable scope: it always registers its scope
        // (so writes inside it can resolve/propagate correctly) and its inputs are
        // local to that scope, exactly like a leaf activity. An ad-hoc sub-process
        // container (a job-bearing ServiceTask that appears in the definition's
        // ad-hoc catalog) is likewise a variable scope — its activated tool
        // children run inside it and its `outputCollection` accumulates there — so
        // it always registers a scope (ADR 0023 seam 2). Registered here, on first
        // activation, BEFORE the input mappings run; a resolved input-mapping
        // incident re-runs only `activate_body`, which sees the scope already
        // registered and does not re-create it.
        let is_sub_process = kind.as_ref().is_some_and(ElementKind::owns_token_scope);
        let adhoc_def = self.adhoc_def_of(instance_key, &element_id);
        let is_adhoc_container = adhoc_def.is_some();
        // #1437 (Zeebe parity): an element declaring execution listeners is a
        // variable scope too — a listener job's completion variables are written
        // element-LOCAL (Zeebe VARIABLE CREATED at the element's scopeKey), so
        // the scope chain must exist for later listeners (and the element's own
        // completion-time view) to read them through. Registered up-front (not
        // lazily on the first listener write) so an incident-parked chain's
        // re-drive (`RetryActivation` / `RestartExecutionListenerChain`) and the
        // end chain see the same registered scope.
        let has_listeners =
            kind.is_some() && self.has_execution_listeners(instance_key, &element_id);
        // The registered variable scope enclosing `scope`: a non-scope
        // enclosing instance (an ad-hoc tool's `#innerInstance`, #632) is
        // walked through, so a new scope's parent is never an unregistered key
        // that would cut `visible_variables` off from the container's locals.
        let parent_variable_scope = self
            .state
            .instances
            .get(&instance_key)
            .filter(|i| {
                self.adhoc_tool_boundaries
                    && scope != 0
                    && scope != i.key
                    && !i.scope_parents.contains_key(&scope)
            })
            .map_or(scope, |i| self.variable_scope_of(i, scope));
        if is_sub_process || is_adhoc_container || has_listeners {
            events.push(Event::VariableScopeCreated {
                instance_key,
                scope_key: element_instance_key,
                parent_scope_key: parent_variable_scope,
            });
        }

        // An event sub-process container whose trigger carried a payload for
        // an output-mapped start event journals the hold against this
        // concrete container instance, so it survives a deferred start (a
        // container `start` listener) and replay.
        if matches!(kind, Some(ElementKind::EventSubProcess { .. })) {
            if let Some(variables) =
                self.esp_start_payloads
                    .remove(&(instance_key, scope, element_id.clone()))
            {
                events.push(Event::EventSubProcessPayloadHeld {
                    instance_key,
                    scope_key: element_instance_key,
                    variables,
                });
            }
        }
        // An event sub-process start event with output mappings receives its
        // trigger's payload as LOCAL variables before it runs (Zeebe parity),
        // visible to its own activation-time expressions (listener job types,
        // input mappings) as well.
        let mut view_overlay = None;
        // A boundary event's trigger payload (#1535) is likewise LOCAL to the
        // boundary instance; with no output mappings Zeebe then propagates the
        // whole payload to the flow scope (an output-mapped boundary
        // propagates only its mapped targets, on completion). Each queued
        // boundary activation pops ONE payload from the per-key FIFO (several
        // same-scope hosts of one activity each queue their own), so a broadcast
        // hands every host its own copy.
        let boundary_payload = self
            .boundary_payloads
            .get_mut(&(instance_key, scope, element_id.clone()))
            .and_then(VecDeque::pop_front);
        // A catch activated by its event-based gateway's recorded trigger
        // (#2004, #2047 review) receives the payload recorded at the trigger
        // the same way: LOCAL to the catch, then propagated (no outputs) — so
        // its listeners, workers and output mappings read the payload as
        // correlated, never a newer value of the enclosing scope.
        // Unlike a boundary, it propagates even with output mappings: the
        // same catch reached without a gateway merges its payload into the
        // flow scope at correlation regardless of outputs, and the gated
        // catch must end with the identical scope.
        let triggered_payload = self
            .triggered_catch_payload(instance_key, element_instance_key)
            .filter(|p| !p.is_empty())
            .cloned();
        let propagate_boundary_payload = match &triggered_payload {
            Some(payload) => Some(payload.clone()),
            None => boundary_payload.clone().filter(|_| {
                !self
                    .process_of_instance(instance_key)
                    .and_then(|p| p.element(&element_id))
                    .is_some_and(|e| !e.io.outputs.is_empty())
            }),
        };
        let boundary_payload = boundary_payload.or(triggered_payload);
        if let Some(payload) = boundary_payload
            .or_else(|| self.held_esp_start_payload(instance_key, &element_id, scope))
        {
            if !(is_sub_process || is_adhoc_container || has_listeners) {
                events.push(Event::VariableScopeCreated {
                    instance_key,
                    scope_key: element_instance_key,
                    parent_scope_key: parent_variable_scope,
                });
            }
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: element_instance_key,
                variables: payload.clone(),
            });
            view_overlay = Some(payload);
        }
        if let Some(payload) = propagate_boundary_payload {
            events.extend(self.propagated_updates(instance_key, scope, payload, false, &events));
        }
        let (body_events, body_followups) = match view_overlay {
            None => self.activate_body(
                instance_key,
                element_id.clone(),
                element_instance_key,
                scope,
            ),
            Some(payload) => {
                let mut vars = (*self.variables_for_element(instance_key, scope)).clone();
                vars.extend(payload);
                self.activate_body_with_vars(
                    instance_key,
                    element_id.clone(),
                    element_instance_key,
                    scope,
                    scope,
                    Arc::new(vars),
                    true,
                )
            }
        };
        events.extend(body_events);
        followups.extend(body_followups);
        // `ElementActivated` sits right after `ElementActivating` — unless the
        // activation body parked the token on an activation-time incident, or a
        // `start` execution-listener chain opened (#1429: the element then stays
        // ACTIVATING and the drained chain writes `ElementActivated`).
        if opens_start_chain(&events, element_instance_key) {
            return (events, followups);
        }
        let activated = Event::ElementActivated {
            instance_key,
            element_instance_key,
            element_id,
            scope,
        };
        (gate_activated(events, activated, 1), followups)
    }

    /// The element's activation body: everything between `ElementActivated` and
    /// the element's own behaviour. Seeds any ad-hoc `outputCollection`, applies
    /// the input `zeebe:ioMapping`s LOCAL to the element's own scope, runs the
    /// `start` execution-listener gate, then (listener-free) runs
    /// [`Engine::run_activation_body`]. Split out of [`Engine::activate`] so a resolved
    /// input-mapping incident can re-drive it ([`Step::RetryActivation`]) to
    /// re-apply the now-fixed mappings and re-enact the behaviour without
    /// re-emitting `ElementActivating`/`ElementActivated` or re-registering the
    /// scope.
    ///
    /// An input mapping whose source expression fails to evaluate raises an
    /// `IO_MAPPING_ERROR` incident and halts the element (returning only the
    /// incident event, no behaviour) rather than silently proceeding with the
    /// target variable unset — matching Zeebe (#939).
    pub(super) fn activate_body(
        &mut self,
        instance_key: Key,
        element_id: String,
        element_instance_key: Key,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        self.activate_body_in(instance_key, element_id, element_instance_key, scope, scope)
    }

    /// [`Engine::activate_body`] evaluating against the variable view of `view_scope`
    /// (the enclosing `scope` normally; the element's own seeded scope for a
    /// [`Step::ResumeSeededActivation`]).
    pub(super) fn activate_body_in(
        &mut self,
        instance_key: Key,
        element_id: String,
        element_instance_key: Key,
        scope: Key,
        view_scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        // The scoped variable view the activating element evaluates against: both
        // its input-mapping *source* expressions and its own FEEL attributes (job
        // type, retries, priority, timer/message/signal name, correlation key,
        // user-task fields). It is the element's enclosing flow scope — a
        // root-scope element gets the shared root Arc (a cheap refcount bump), so
        // evaluation is byte-identical to the flat engine; an element inside a
        // sub-process or multi-instance body additionally sees its enclosing
        // scope's locals, so an input mapping that reads an enclosing-scope-local
        // variable resolves correctly (Zeebe parity). A sub-process's own inputs
        // are evaluated here against its *parent* scope and then applied local to
        // the new sub-process scope.
        let element_vars = self.variables_for_element(instance_key, view_scope);
        self.activate_body_with_vars(
            instance_key,
            element_id,
            element_instance_key,
            scope,
            view_scope,
            element_vars,
            false,
        )
    }

    /// The payload held (journaled [`Event::EventSubProcessPayloadHeld`]) for
    /// `element_id` iff it is the start event of the event sub-process
    /// container instance `scope`.
    pub(super) fn held_esp_start_payload(
        &self,
        instance_key: Key,
        element_id: &str,
        scope: Key,
    ) -> Option<BTreeMap<String, Value>> {
        let held = self
            .state
            .instances
            .get(&instance_key)?
            .esp_held_payloads
            .get(&scope)?;
        let container_id = self.element_id_of_instance(instance_key, scope)?;
        match self.element_kind(instance_key, &container_id) {
            Some(ElementKind::EventSubProcess { start_event, .. }) if start_event == element_id => {
                Some(held.clone())
            }
            _ => None,
        }
    }

    /// [`Engine::activate_body_in`] against an explicit variable view. `view_scope` is
    /// the scope that view was built from (the mapping's evaluation scope): it
    /// decides which bindings shadow a trusted cluster-variable root for
    /// secret-reference provenance — only bindings on `view_scope`'s own
    /// visible chain, never a sibling branch's locals (#1652 round-5 review).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn activate_body_with_vars(
        &mut self,
        instance_key: Key,
        element_id: String,
        element_instance_key: Key,
        scope: Key,
        view_scope: Key,
        element_vars: Arc<BTreeMap<String, Value>>,
        scope_pre_registered: bool,
    ) -> (Vec<Event>, Vec<Step>) {
        // Every element activation is charged to its instance's per-drain
        // budget (#2301); once spent, park the activation before it does
        // anything — resolution re-runs it with a fresh budget.
        if self.charge_activation(instance_key) == super::step_budget::Admission::Park {
            return (
                vec![self.step_budget_incident(instance_key, element_instance_key, element_id)],
                Vec::new(),
            );
        }
        // Input mappings (zeebe:input): evaluate against the variables visible to
        // the activating element and create the mapped values LOCAL to the
        // element's own scope (Zeebe semantics) — visible to the element's job or
        // inner flow, not propagated to the parent, and dropped when the element
        // completes.
        let kind = self.element_kind(instance_key, &element_id);
        let is_sub_process = kind.as_ref().is_some_and(ElementKind::owns_token_scope);
        let is_call_activity = matches!(kind, Some(ElementKind::CallActivity { .. }));
        let adhoc_def = self.adhoc_def_of(instance_key, &element_id);
        let is_adhoc_container = adhoc_def.is_some();
        // The element's own scope is registered by `activate` for a
        // sub-process/ad-hoc container or a listener-bearing element (#1437)
        // (before this body runs); a leaf activity registers it lazily below,
        // only if its inputs produce values.
        // A modification may have registered it already (seeded locals), or
        // the caller may register it in the same activation (an event
        // sub-process start event seeded with its trigger payload).
        let scope_registered = scope_pre_registered
            || is_sub_process
            || is_adhoc_container
            || self.has_execution_listeners(instance_key, &element_id)
            || self
                .state
                .instances
                .get(&instance_key)
                .map(|i| i.scope_parents.contains_key(&element_instance_key))
                .unwrap_or(false);
        // A call activity's input mappings are applied in
        // `spawn_call_activity_child` (which writes them to the call activity's
        // local scope and seeds the child, #1536) — so they are NOT projected here. Routing
        // them through the spawn also means a failure re-drives the spawn
        // (`CallActivitySpawn`) rather than re-running this whole activation body
        // (which would re-arm the already-armed boundary events).
        let inputs = if is_call_activity {
            Vec::new()
        } else {
            self.io_inputs(instance_key, &element_id)
        };

        let mut events: Vec<Event> = Vec::new();
        let followups: Vec<Step> = Vec::new();

        // Seed the ad-hoc container's `outputCollection` to an empty array as a
        // local variable the moment it activates (Zeebe
        // `AdHocSubProcessProcessor.onActivate`), BEFORE the container's own input
        // mappings run — so the agent can read the growing collection mid-run, and
        // a mis-mapped non-array target is observable to the append-time type
        // guard. This variable is the single source of truth for the accumulated
        // tool outputs; `complete_adhoc_tool` appends to it and
        // `complete_adhoc_container` propagates it outward.
        if let Some(name) = adhoc_def.as_ref().and_then(|d| d.output_collection.clone()) {
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: element_instance_key,
                variables: BTreeMap::from([(name, Value::List(Vec::new()))]),
            });
        }
        // A source expression that fails to evaluate raises an `IO_MAPPING_ERROR`
        // incident and halts the element (no scope write, no behaviour) — the
        // resolution re-drives this body (#939).
        //
        // Value AND secret-reference provenance (#1640) are captured in ONE
        // evaluation per mapping (`eval_input_mappings_with_provenance`): a
        // nondeterministic source (`random number()`, `now()`) re-evaluated
        // for provenance after the value was computed could take a different
        // branch, decoupling the journaled value from its recorded trust
        // (#1652 round-5 review). The provenance is taken from the exact view
        // the mappings evaluated against — never re-derived later — and
        // journaled on the element's `JobCreated`.
        let (input_updates, secret_provenance) = if inputs.is_empty() {
            (BTreeMap::new(), Vec::new())
        } else {
            match self.eval_input_mappings_with_provenance(
                instance_key,
                view_scope,
                &element_vars,
                &inputs,
            ) {
                Ok(evaluated) => evaluated,
                Err(failure) => {
                    return (
                        vec![self.io_mapping_incident(
                            instance_key,
                            element_instance_key,
                            element_id,
                            failure,
                            state::IoMappingRedrive::Activation,
                        )],
                        Vec::new(),
                    );
                }
            }
        };
        if !input_updates.is_empty() {
            if !scope_registered {
                events.push(Event::VariableScopeCreated {
                    instance_key,
                    scope_key: element_instance_key,
                    parent_scope_key: scope,
                });
            }
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: element_instance_key,
                variables: input_updates.clone(),
            });
        }

        // Scope writes above have not been applied yet. Both listeners and the
        // activation body must evaluate against the same post-input view.
        let mut activation_vars = element_vars;
        if !input_updates.is_empty() {
            Arc::make_mut(&mut activation_vars).extend(input_updates);
        }

        // A split gateway's routing gate (#1402) runs BEFORE the `start`
        // listener chain opens: the chain defers the gateway's body, and a
        // listener completing with variable writes would otherwise be
        // re-evaluated into the route — the selection must be fixed while the
        // gateway is ACTIVATING, against the post-input view. On success the
        // selection is journaled (`GatewayRouteSelected`) so the drained chain
        // completes through exactly these flows; on failure the routing
        // incident parks the token ACTIVATING (`gate_activated` withholds
        // `ElementActivated`), ahead of any listener job.
        let gateway_selection = match kind {
            Some(ElementKind::ExclusiveGateway) => Some(
                self.select_exclusive_flow(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    Some(&activation_vars),
                )
                .map(|index| vec![index]),
            ),
            Some(ElementKind::InclusiveGateway) => Some(self.select_inclusive_flows(
                instance_key,
                element_instance_key,
                &element_id,
                Some(&activation_vars),
            )),
            _ => None,
        };
        if let Some(selection) = gateway_selection {
            match selection {
                Ok(flows) => events.push(Event::GatewayRouteSelected {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                    flows,
                }),
                Err(failure) => {
                    events.push(self.routing_incident(
                        instance_key,
                        element_instance_key,
                        element_id,
                        failure,
                        Some(state::IoMappingRedrive::Activation),
                    ));
                    return (events, followups);
                }
            }
        }

        // Start execution listeners (ADR 0037): before the element enacts its
        // own behaviour (creating a job, routing a gateway, opening a
        // sub-process) it runs a sequential chain of `start` listener jobs. The
        // element rests in ACTIVATING for the whole chain — `ElementActivated`
        // is written only once the chain drains (Zeebe parity, #1429; see
        // `advance_listener`), and the *behaviour* is deferred likewise.
        // Listener-free elements skip this entirely and fall straight through
        // to `run_activation_body`, so their journal is byte-identical.
        let start_listeners = self.listeners_of(
            instance_key,
            &element_id,
            crate::model::ListenerEventType::Start,
        );
        if !start_listeners.is_empty() {
            events.push(self.execution_listener_job_event(
                instance_key,
                element_instance_key,
                &element_id,
                crate::model::ListenerEventType::Start,
                0,
                scope,
                &activation_vars,
            ));
            return (events, followups);
        }

        let (kind_events, kind_followups) = self.run_activation_body(
            instance_key,
            element_id,
            element_instance_key,
            scope,
            activation_vars,
            secret_provenance,
        );
        events.extend(kind_events);
        (events, kind_followups)
    }

    /// Runs an element's own activation behaviour — everything after
    /// `ElementActivated`: create the service/agent/user-task job, route the
    /// gateway, open the sub-process/ad-hoc scope, arm boundary events, or
    /// schedule an immediate `Complete`. Split out of [`Engine::activate`] so it can be
    /// deferred until the element's `start` execution-listener chain drains
    /// (ADR 0037). Listener-free elements call it inline with the same key/event
    /// ordering, so their journal is unchanged.
    ///
    /// Every expression the body evaluates (job / user-task properties,
    /// boundary and catch-event triggers, the ad-hoc active-elements
    /// collection) goes through a `Result`; the first failure discards the
    /// planned events, rewinds the keys they consumed, and raises the
    /// element's incident with an [`state::IoMappingRedrive::ActivationBody`]
    /// redrive (Zeebe: the activation command fails with an
    /// `EXTRACT_VALUE_ERROR` and resolution re-runs it, #1398). The body-only
    /// redrive — never `Activation` — because this point is only reached once
    /// the element's input mappings and `start` listeners already succeeded:
    /// re-applying those on resolution would compound a non-idempotent mapping
    /// (`=counter + 1 -> counter`) or re-run a completed listener (#1398
    /// review). No arm can substitute a fallback, because there is no
    /// infallible arm to fall into.
    pub(super) fn run_activation_body(
        &mut self,
        instance_key: Key,
        element_id: String,
        element_instance_key: Key,
        scope: Key,
        element_vars: Arc<BTreeMap<String, Value>>,
        secret_provenance: Vec<state::SecretProvenance>,
    ) -> (Vec<Event>, Vec<Step>) {
        let key_mark = self.next_local;
        match self.try_activation_body(
            instance_key,
            element_id.clone(),
            element_instance_key,
            scope,
            element_vars,
            secret_provenance,
        ) {
            Ok(planned) => planned,
            Err(failure) => {
                self.next_local = key_mark;
                // The body-only redrive is `ActivationBodyPending` (not
                // `ActivationBody`) when the element has not reached ACTIVATED
                // yet — a job-property expression failing in a FRESH activation
                // (Zeebe `JobWorkerTaskProcessor.onActivate` fails before
                // `transitionToActivated`): the successful re-run then emits
                // `ElementActivated` first. Once the element IS activated (its
                // inputs and start listeners already ran), `ActivationBody`
                // re-runs only the behaviour — never the (possibly
                // non-idempotent) input mappings or the completed listeners
                // (#1398 review). A boundary failure (timer included) also
                // lands here: the host subscribes its boundaries before its
                // job / task exists (#1917).
                let redrive = if self
                    .state
                    .instances
                    .get(&instance_key)
                    .map(|i| i.active.contains_key(&element_instance_key))
                    .unwrap_or(false)
                {
                    state::IoMappingRedrive::ActivationBody
                } else {
                    state::IoMappingRedrive::ActivationBodyPending
                };
                let event = self.expression_incident(
                    instance_key,
                    element_instance_key,
                    element_id,
                    failure,
                    Some(redrive),
                );
                (vec![event], Vec::new())
            }
        }
    }

    /// Arms `element_id`'s boundary events for a host whose activation effect
    /// (its job / user-task record / inner-flow spawn) is planned in `events`.
    /// ANY boundary expression failure — a timer that does not parse included —
    /// propagates and fails the whole activation body, discarding the planned
    /// effect: Zeebe subscribes to the boundary events BEFORE creating the job
    /// (`JobWorkerTaskProcessor.onActivate` → `subscribeToEvents`), so the
    /// incident is raised with no job and no partially-armed boundaries, and
    /// resolution re-runs the body once (one job, every boundary armed; #1917).
    /// The legacy boundary-scoped [`state::IoMappingRedrive::BoundaryTimer`]
    /// redrive is still honoured for incidents recorded by older builds.
    pub(super) fn arm_host_boundaries(
        &mut self,
        events: &mut Vec<Event>,
        instance_key: Key,
        element_instance_key: Key,
        scope: Key,
        element_id: &str,
    ) -> Result<(), expression::Failure> {
        let (armed, failed) =
            self.arm_boundaries_from(instance_key, element_instance_key, scope, element_id, None);
        match failed {
            None => {
                events.extend(armed);
                Ok(())
            }
            Some((_, failure)) => Err(failure),
        }
    }

    pub(super) fn try_activation_body(
        &mut self,
        instance_key: Key,
        element_id: String,
        element_instance_key: Key,
        scope: Key,
        element_vars: Arc<BTreeMap<String, Value>>,
        secret_provenance: Vec<state::SecretProvenance>,
    ) -> Result<(Vec<Event>, Vec<Step>), expression::Failure> {
        let kind = self.element_kind(instance_key, &element_id);
        let adhoc_def = self.adhoc_def_of(instance_key, &element_id);
        let mut events: Vec<Event> = Vec::new();
        let mut followups: Vec<Step> = Vec::new();

        // The process-level start event activating opens the process scope:
        // arm the start-event triggers of the root's event sub-processes
        // (#1555). (An event sub-process's own start event activates in the
        // event sub-process scope, never scope 0.)
        if scope == 0 && kind.as_ref().is_some_and(ElementKind::is_start_event) {
            let root_vars = self.variables_for_element(instance_key, 0);
            events.extend(self.arm_event_subprocesses(instance_key, 0, None, &root_vars)?);
        }

        match kind {
            // A service task creates a job and parks the token.
            Some(ElementKind::ServiceTask {
                job_type, priority, ..
            }) => {
                // A declarative ad-hoc container (Camunda BPMN_TASK /
                // `activeElementsCollection`) is NOT a job worker: on activation
                // it evaluates the FEEL collection to the inner element ids and
                // activates them directly — no job is minted, and the container
                // completes once those elements drain (ADR 0023 v1.1;
                // `AdHocSubProcessProcessor.readActivateElementsCollection`). The
                // agentic JOB_WORKER variant keeps the job-worker path below.
                let declarative_adhoc = adhoc_def
                    .as_ref()
                    .map(|d| d.impl_type == crate::model::AdHocImplementationType::BpmnTask)
                    .unwrap_or(false);
                if declarative_adhoc {
                    #[allow(
                        clippy::expect_used,
                        reason = "declarative_adhoc implies adhoc_def is Some"
                    )]
                    let def = adhoc_def
                        .as_ref()
                        .expect("declarative_adhoc implies adhoc_def is Some");
                    events.push(Event::AdHocActivated {
                        instance_key,
                        container_key: element_instance_key,
                        element_id: element_id.clone(),
                        output_collection: def.output_collection.clone(),
                        output_element: def.output_element.clone(),
                    });
                    let ids = match def.active_elements_collection.as_deref() {
                        Some(expr) => self.eval_adhoc_active_elements(
                            expr,
                            &element_vars,
                            def,
                            element_instance_key,
                        )?,
                        None => Vec::new(),
                    };
                    for id in &ids {
                        followups.push(Step::ActivateAdHocTool {
                            instance_key,
                            container_key: element_instance_key,
                            element_id: id.clone(),
                            variables: BTreeMap::new(),
                        });
                    }
                    // An empty collection has nothing to run: the container
                    // completes at once, exactly as Camunda completes an ad-hoc
                    // sub-process whose active-elements collection is empty.
                    if ids.is_empty() {
                        followups.push(Step::CompleteAdHoc {
                            instance_key,
                            container_key: element_instance_key,
                            cancel: false,
                        });
                    }
                    self.arm_host_boundaries(
                        &mut events,
                        instance_key,
                        element_instance_key,
                        scope,
                        &element_id,
                    )?;
                    return Ok((events, followups));
                }
                // Zeebe `BpmnJobBehavior.evaluateJobExpressions`: a failed
                // type/retries expression is an EXTRACT_VALUE_ERROR incident and
                // no job (nor boundary subscription) is created (#1390).
                let retries_raw = self.retries_of(instance_key, &element_id);
                let JobProps {
                    job_type,
                    retries,
                    priority,
                } = self.resolve_job_props(
                    &element_vars,
                    &job_type,
                    retries_raw.as_deref(),
                    priority.as_deref(),
                )?;
                let job_key = self.mint_key();
                events.push(Event::JobCreated {
                    job_key,
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                    job_type,
                    created_at: self.now,
                    priority,
                    retries,
                    secret_provenance: secret_provenance.clone(),
                });
                // An ad-hoc container: register its runtime state alongside the
                // agent job. The container element instance is the ad-hoc scope
                // (created above); its tool children are activated by the agent's
                // activate-element instructions on job completion (ADR 0023).
                if let Some(def) = &adhoc_def {
                    events.push(Event::AdHocActivated {
                        instance_key,
                        container_key: element_instance_key,
                        element_id: element_id.clone(),
                        output_collection: def.output_collection.clone(),
                        output_element: def.output_element.clone(),
                    });
                    // Advertise the tool catalog to the agent (Camunda
                    // `AdHocSubProcessProcessor.onActivate` writes the local var
                    // `adHocSubProcessElements`): a list of `{ elementId,
                    // elementName }`, one per activatable tool in document order,
                    // so the agent can discover which tools it may activate. It is
                    // written LOCAL to the container scope (registered in
                    // `activate`), so it rides the agent job's variable snapshot
                    // without leaking to the parent instance. Per-tool
                    // documentation / `zeebe:properties` / `fromAi` parameter
                    // schema are not parsed by nano yet (deferred; see #614).
                    let mut catalog_var = BTreeMap::new();
                    catalog_var.insert(
                        "adHocSubProcessElements".to_string(),
                        Value::List(Self::advertised_adhoc_catalog(def)),
                    );
                    events.push(Event::ScopedVariablesUpdated {
                        instance_key,
                        scope_key: element_instance_key,
                        variables: catalog_var,
                    });
                }
                // Arm timers/subscriptions for every attached boundary event; a
                // failure discards the planned job (Zeebe subscribes first, #1917).
                self.arm_host_boundaries(
                    &mut events,
                    instance_key,
                    element_instance_key,
                    scope,
                    &element_id,
                )?;
            }
            // A user task creates a user task record and parks the token; a
            // CompleteUserTask releases it. The assignment/scheduling/priority
            // expressions declared on the element are resolved against the
            // element's scoped view at creation time.
            Some(ElementKind::UserTask(props)) => {
                if !self.activate_user_task(
                    &mut events,
                    instance_key,
                    &element_id,
                    element_instance_key,
                    &element_vars,
                    &props,
                    state::IoMappingRedrive::ActivationBody,
                )? {
                    return Ok((events, followups));
                }
                self.arm_host_boundaries(
                    &mut events,
                    instance_key,
                    element_instance_key,
                    scope,
                    &element_id,
                )?;
            }
            // A timer / message / signal intermediate catch event arms its
            // trigger (timer or subscription) and parks the token; the clock
            // tick, a matching CorrelateMessage or BroadcastSignal releases it.
            // The arming itself is shared with migration (#1374) via
            // `arm_catch_event`.
            Some(
                ElementKind::TimerIntermediateCatchEvent { .. }
                | ElementKind::MessageIntermediateCatchEvent { .. }
                | ElementKind::SignalIntermediateCatchEvent { .. },
            ) => {
                if self.is_triggered_catch(instance_key, element_instance_key) {
                    followups.push(Step::Complete {
                        instance_key,
                        element_instance_key,
                        element_id,
                    });
                } else if let Some(element) = self
                    .process_of_instance(instance_key)
                    .and_then(|p| p.element(&element_id))
                    .cloned()
                {
                    events.extend(self.arm_catch_event(
                        instance_key,
                        element_instance_key,
                        &element_vars,
                        &element,
                    )?);
                }
            }
            // A message receive task (#2751) opens its message subscription
            // (shared with the message catch event via `arm_catch_event`) and
            // arms its attached boundary events, then parks the token until a
            // matching CorrelateMessage completes it. Zeebe subscribes the task
            // and its boundaries together; an expression failure in either
            // raises an incident and leaves nothing armed.
            Some(ElementKind::ReceiveTask { .. }) => {
                if let Some(element) = self
                    .process_of_instance(instance_key)
                    .and_then(|p| p.element(&element_id))
                    .cloned()
                {
                    events.extend(self.arm_catch_event(
                        instance_key,
                        element_instance_key,
                        &element_vars,
                        &element,
                    )?);
                }
                self.arm_host_boundaries(
                    &mut events,
                    instance_key,
                    element_instance_key,
                    scope,
                    &element_id,
                )?;
            }
            // A conditional intermediate catch event evaluates its FEEL condition
            // on arrival: if already `true` the token passes straight through;
            // otherwise it parks on a conditional subscription, re-evaluated on
            // each change to a variable the condition references. A condition that
            // errors (e.g. a non-boolean result while a referenced variable is not
            // yet set) is treated as not-yet-satisfied and simply waits — a
            // conditional event is a wait-until, not an incident (a deliberate
            // flat-scope choice).
            Some(ElementKind::ConditionalIntermediateCatchEvent { condition }) => {
                // The enclosing-scope view (#1335): a sub-process-local variable
                // the condition reads is visible here, as in Zeebe.
                if self.is_triggered_catch(instance_key, element_instance_key)
                    || matches!(crate::feel::eval_bool(&condition, &element_vars), Ok(true))
                {
                    followups.push(Step::Complete {
                        instance_key,
                        element_instance_key,
                        element_id,
                    });
                } else if let Some(element) = self
                    .process_of_instance(instance_key)
                    .and_then(|p| p.element(&element_id))
                    .cloned()
                {
                    events.extend(self.arm_catch_event(
                        instance_key,
                        element_instance_key,
                        &element_vars,
                        &element,
                    )?);
                }
            }
            // An embedded sub-process opens a token scope: it activates its inner
            // start event inside its own scope (this element instance) and rests
            // while the inner flow runs. It completes once the scope drains (see
            // `complete_drained_subprocesses`) or is interrupted by an error
            // boundary.
            Some(ElementKind::SubProcess { start_event }) => {
                // A sub-process can also carry timer/message boundary events;
                // arm them just like a service task's. Any boundary arming failure
                // discards the planned inner-flow spawn (#1917).
                self.arm_host_boundaries(
                    &mut events,
                    instance_key,
                    element_instance_key,
                    scope,
                    &element_id,
                )?;
                // The sub-process scope opens: arm its event sub-processes.
                events.extend(self.arm_event_subprocesses(
                    instance_key,
                    element_instance_key,
                    Some(&element_id),
                    &element_vars,
                )?);
                followups.push(Step::Activate {
                    instance_key,
                    element_id: start_event,
                    scope: element_instance_key,
                    via: None,
                });
            }
            // A triggered event sub-process opens its own token scope and
            // activates its start event inside it (#1555); it completes once
            // that scope drains, exactly like an embedded sub-process. Nested
            // event sub-processes arm with it.
            Some(ElementKind::EventSubProcess { start_event, .. }) => {
                events.extend(self.arm_event_subprocesses(
                    instance_key,
                    element_instance_key,
                    Some(&element_id),
                    &element_vars,
                )?);
                followups.push(Step::Activate {
                    instance_key,
                    element_id: start_event,
                    scope: element_instance_key,
                    via: None,
                });
            }
            // A call activity spawns a distinct **child process instance** of its
            // `calledElement` (Zeebe parity) and parks its own token in ACTIVATED
            // while the child runs. The child carries `parentProcessInstanceKey`/
            // `parentElementInstanceKey` back to this element instance so tooling
            // can draw the parent↔child tree. Variable propagation across the
            // instance boundary defaults to Zeebe's full-scope behaviour: the
            // whole parent scope seeds the child on spawn and the whole child
            // scope merges back on completion. `propagateAllParentVariables=false`
            // suppresses the parent→child copy (only the input mappings seed the
            // child) and `propagateAllChildVariables=false` suppresses the
            // child→parent copy (only the output mappings merge back); input
            // mappings (seeding the child, isolated scope) and, on child
            // completion, output mappings (see `complete_call_activity`) are
            // applied on top of whichever propagation the flags leave enabled. The parent token completes when the
            // child finishes (see `complete_finished_instances`); cancelling the
            // parent cancels the in-flight child (see `cascade_cancel_children`).
            Some(ElementKind::CallActivity {
                called_process_id,
                propagate_all_parent_variables,
                ..
            }) => {
                // Boundary events on the call activity are armed like any other
                // activity (timers/messages interrupt the wait for the child).
                // Any boundary arming failure discards the planned child
                // spawn (#1917).
                self.arm_host_boundaries(
                    &mut events,
                    instance_key,
                    element_instance_key,
                    scope,
                    &element_id,
                )?;
                let (spawn_events, spawn_followups) = self.spawn_call_activity_child(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    &called_process_id,
                    propagate_all_parent_variables,
                    &element_vars,
                    // `activate` registers a listener-bearing element's scope
                    // earlier in this batch (#1437).
                    if self.has_execution_listeners(instance_key, &element_id) {
                        call_activity::CallScope::PreRegistered
                    } else {
                        call_activity::CallScope::Under(scope)
                    },
                );
                events.extend(spawn_events);
                followups.extend(spawn_followups);
            }
            // A compensation throw event triggers compensation of the completed
            // compensable activities in its scope, running each one's handler,
            // and rests until they finish. With nothing to compensate it is a
            // pass-through.
            //
            // #901 (Zeebe `BpmnCompensationSubscriptionBehaviour.
            // triggerCompensation`): a throw with no `activityRef` compensates
            // the WHOLE scope it runs in. The direct subscriptions of the throw
            // scope are triggered in subscription-creation order (oldest first:
            // Zeebe iterates its subscription column family by record key,
            // #2711); a *scope subscription* among
            // them (a completed sub-process that holds nested compensable
            // activities) runs no handler of its own — it fans the trigger out
            // top-to-bottom into the subscriptions recorded inside ITS scope
            // (`triggerCompensationFromTopToBottom`), recursively. The throw
            // rests until every triggered handler instance AND every triggered
            // scope subscription has drained.
            //
            // #2709 (Zeebe `ExecutableCompensation.referenceCompensationActivity`):
            // a throw with `activityRef` compensates only the referenced
            // activity's completed instances in that scope.
            Some(
                ref throw_kind @ (ElementKind::CompensationThrowEvent
                | ElementKind::CompensationActivityThrowEvent { .. }),
            ) => {
                let activity_ref: Option<ElementId> =
                    throw_kind.compensation_activity_ref().map(str::to_string);
                // A targeted throw inside an event sub-process may reference an
                // activity of the event sub-process's enclosing scope (Zeebe
                // `CompensationEventDefinitionValidator.hasCompensationActivityInSameScope`):
                // gather that activity's subscriptions there.
                let fanout_scope = match activity_ref.as_deref().and_then(|r| {
                    let process = self.process_of_instance(instance_key)?;
                    let throw_parent = process.element(&element_id)?.parent.clone();
                    let ref_parent = process.element(r)?.parent.clone();
                    Some(ref_parent != throw_parent && scope != 0)
                }) {
                    Some(true) => self.scope_of(instance_key, scope),
                    _ => scope,
                };
                // The whole fan-out, computed up front: `(handler element id,
                // minted handler key)` for every handler to activate and
                // `scope_subs` for the triggered scope subscriptions, in
                // trigger order. `consumed` is every subscription the trigger
                // removes (boundary AND scope subscriptions).
                let mut handlers: Vec<ElementId> = Vec::new();
                let mut handler_keys: Vec<Key> = Vec::new();
                let mut handler_scopes: Vec<Key> = Vec::new();
                let mut boundaries: Vec<(ElementId, Key)> = Vec::new();
                let mut scope_subs: Vec<Key> = Vec::new();
                let mut scope_sub_parents: Vec<Key> = Vec::new();
                let mut consumed: Vec<Key> = Vec::new();
                self.plan_compensation_fanout(
                    instance_key,
                    fanout_scope,
                    activity_ref.as_deref(),
                    &mut handlers,
                    &mut handler_keys,
                    &mut handler_scopes,
                    &mut boundaries,
                    &mut scope_subs,
                    &mut scope_sub_parents,
                    &mut consumed,
                );
                if consumed.is_empty() {
                    followups.push(Step::Complete {
                        instance_key,
                        element_instance_key,
                        element_id,
                    });
                } else {
                    // Compensate in subscription-creation order (oldest first,
                    // depth-first into scope subscriptions — Zeebe parity,
                    // #2711); every handler activates in this one batch and
                    // they run concurrently. Each
                    // handler's element-instance key was minted NOW and is
                    // journaled with the trigger (#897): the wait binds the
                    // throw to the exact handler instances it activated, so a
                    // handler completion later routes back to THIS throw even
                    // when another throw in the same scope waits on the same
                    // handler element id.
                    events.push(Event::CompensationTriggered {
                        instance_key,
                        throw_element_instance_key: element_instance_key,
                        throw_element_id: element_id.clone(),
                        scope,
                        handlers: handlers.clone(),
                        consumed,
                        handler_instance_keys: handler_keys.clone(),
                        scope_subscriptions: scope_subs,
                        handler_scopes,
                        scope_subscription_parents: scope_sub_parents,
                    });
                    // #1424 (Zeebe parity): every triggered compensation
                    // boundary event runs its full element lifecycle — in the
                    // throw's scope, in trigger order — before any handler
                    // activates. Boundaries and handlers run in `fanout_scope`
                    // (the referenced activity's scope, which differs from the
                    // throw's for an event-sub-process throw targeting its
                    // enclosing scope), so they see that scope's variables
                    // (#2720 review). A boundary is a pass-through here: it opens
                    // no scope and carries no state beyond the live token the
                    // lifecycle registers and retires.
                    for (boundary, boundary_key) in boundaries {
                        events.extend(Self::pass_through_lifecycle(
                            instance_key,
                            boundary_key,
                            boundary,
                            fanout_scope,
                        ));
                    }
                    // Subscriptions consumed but no handler to run (a
                    // targeted multi-instance body that completed zero
                    // instances): nothing will route back to this throw, so
                    // it completes now instead of waiting forever (#2720).
                    let no_handlers = handlers.is_empty();
                    for (handler, handler_key) in handlers.into_iter().zip(handler_keys) {
                        let (handler_events, handler_followups) = self.activate_with_key(
                            instance_key,
                            handler,
                            fanout_scope,
                            handler_key,
                        );
                        events.extend(handler_events);
                        followups.extend(handler_followups);
                    }
                    if no_handlers {
                        followups.push(Step::Complete {
                            instance_key,
                            element_instance_key,
                            element_id,
                        });
                    }
                }
            }
            // An inline-FEEL script task is a synchronous activity: it activates
            // and immediately completes (no job). Its FEEL expression is
            // evaluated at completion (see `complete`), where a failure raises
            // an ExpressionEvaluation incident that re-evaluates on resolution.
            // A split gateway (exclusive; inclusive fork — a join is routed by
            // `activate_join`) selects its outgoing flow(s) in Zeebe's
            // `onActivate`, BEFORE `transitionToActivated`
            // (`ExclusiveGatewayProcessor.findSequenceFlowToTake`,
            // `InclusiveGatewayProcessor.findSequenceFlowsToTake`). The
            // selection already ran in `activate_body_in` — against the
            // post-input view, ahead of any `start` listener chain — and is
            // journaled (`GatewayRouteSelected`): a routing failure raised its
            // incident while the gateway was still ACTIVATING (the `Activation`
            // redrive is re-tagged `ActivationPending` by `gate_activated`, so
            // resolution re-runs the gate and emits `ElementActivated` only
            // once a flow matches). Reaching this arm means the selection
            // succeeded; completion takes the journaled flows verbatim, so a
            // non-deterministic condition or a listener's variable write cannot
            // change the route after `ElementActivated`.
            Some(ElementKind::ExclusiveGateway | ElementKind::InclusiveGateway) => {
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id,
                });
            }
            // An event-based gateway is a wait state (#1963 / #2004, Zeebe
            // `EventBasedGatewayProcessor.onActivate`): it opens one
            // subscription per outgoing catch target, owned by ITS element
            // instance and tagged with the target catch element id, and rests.
            // No flow is taken and no catch is activated until one fires.
            // Before the `event-gateway-runtime-v1` latch the gateway is the
            // LEGACY #1676 pass-through: it completes at once and arms every
            // target catch as a race (`take_completion_flows`).
            Some(ElementKind::EventBasedGateway)
                if !self.event_gateway_runtime_decision(element_instance_key).0 =>
            {
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id,
                });
            }
            Some(ElementKind::EventBasedGateway) => {
                events.extend(self.event_gateway_runtime_decision(element_instance_key).1);
                let (opened, already_true) = self.open_event_gateway_subscriptions(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    &element_vars,
                )?;
                events.extend(opened);
                if let Some(catch_id) = already_true {
                    followups.push(Step::Complete {
                        instance_key,
                        element_instance_key,
                        element_id: catch_id,
                    });
                }
            }
            // Pass-through elements (events, parallel split) complete
            // immediately; routing happens at completion.
            Some(_) => {
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id,
                });
            }
            // Unknown element / instance: nothing to do.
            None => {}
        }

        Ok((events, followups))
    }

    /// The full ACTIVATING → ACTIVATED → COMPLETING → COMPLETED record run of
    /// an element that does no work of its own when it fires (a triggered
    /// compensation boundary event, #1424).
    pub(super) fn pass_through_lifecycle(
        instance_key: Key,
        element_instance_key: Key,
        element_id: ElementId,
        scope: Key,
    ) -> [Event; 4] {
        [
            Event::ElementActivating {
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
                scope,
                race: None,
            },
            Event::ElementActivated {
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
                scope,
            },
            Event::ElementCompleting {
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
            },
            Event::ElementCompleted {
                instance_key,
                element_instance_key,
                element_id,
            },
        ]
    }

    /// Tears down `root` and every element instance nested inside it,
    /// depth-first: each element's TERMINATING precedes the teardown of its
    /// DIRECT scope children (recursively), and its TERMINATED follows them
    /// (#1535 / #1528 review). Children are visited in key order.
    pub(super) fn cancel_scope_tree_events(
        &self,
        instance_key: Key,
        root: Key,
        teardown_idx: Option<&boundary::TeardownIndex<'_>>,
    ) -> Vec<Event> {
        // Build the parent → direct-children index ONCE (a single pass over the
        // instance's scope map) and recurse over it, so an N-deep tool is
        // O(scopes + N) rather than rescanning the scope map at every level
        // (#1528 review). `scopes` is key-ordered, so each child list is too.
        let mut children: BTreeMap<Key, Vec<Key>> = BTreeMap::new();
        if let Some(instance) = self.state.instances.get(&instance_key) {
            #[cfg(test)]
            self.scope_scan_count.set(self.scope_scan_count.get() + 1);
            self.count_entries_examined(instance.scopes.len());
            for (child, parent) in &instance.scopes {
                children.entry(*parent).or_default().push(*child);
            }
        }
        self.cancel_scope_subtree_events(instance_key, root, &children, teardown_idx)
    }

    pub(super) fn cancel_scope_subtree_events(
        &self,
        instance_key: Key,
        root: Key,
        children: &BTreeMap<Key, Vec<Key>>,
        teardown_idx: Option<&boundary::TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let mut inner = Vec::new();
        for &d in children.get(&root).map(Vec::as_slice).unwrap_or_default() {
            inner.extend(self.cancel_scope_subtree_events(instance_key, d, children, teardown_idx));
        }
        self.cancel_mi_child_events(instance_key, root, inner, teardown_idx)
    }

    pub(super) fn complete(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    ) -> (Vec<Event>, Vec<Step>) {
        // A completing element instance whose scope is a multi-instance body is
        // one of that body's children: its completion feeds the loop's output
        // collection and completion condition rather than taking the activity's
        // outgoing flow directly.
        let scope = self.scope_of(instance_key, element_instance_key);
        if scope != 0
            && self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.multi_instances.get(&scope))
                .map(|mi| mi.element_id == element_id)
                .unwrap_or(false)
        {
            return self.complete_mi_child(
                instance_key,
                element_instance_key,
                element_id,
                scope,
                None,
            );
        }

        // A completing element instance that is an ad-hoc tool: it hangs off an
        // `AD_HOC_SUB_PROCESS_INNER_INSTANCE` whose own scope is the ad-hoc
        // container that still lists the tool child active. Its completion feeds
        // the container's output collection and the activate-element loop rather
        // than taking an outgoing flow, and tears the inner instance down with it.
        // This covers both single-activity tools (service/user tasks) and an
        // embedded-`subProcess` tool whose multi-element body has drained to its
        // end event (#872) — the latter reaches here via
        // `complete_drained_subprocesses` routing the drained tool to
        // `Step::Complete`.
        if scope != 0 {
            let container = self.scope_of(instance_key, scope);
            if container != 0
                && self
                    .state
                    .instances
                    .get(&instance_key)
                    .and_then(|i| i.adhoc_instances.get(&container))
                    .map(|a| a.active.contains(&element_instance_key))
                    .unwrap_or(false)
            {
                return self.complete_adhoc_tool(
                    instance_key,
                    element_instance_key,
                    element_id,
                    container,
                    scope,
                    None,
                );
            }
            // A boundary event attached to an ad-hoc tool (#632) runs in the
            // tool's `#innerInstance`: its completion continues that inner
            // execution path through the container's structured-sequence flows
            // (it is not itself in the active set, and its outgoing flows are
            // pruned from the executable graph like every inner flow).
            if let Some(routed) = self.complete_adhoc_tool_boundary(
                instance_key,
                element_instance_key,
                &element_id,
                container,
                scope,
            ) {
                return routed;
            }
        }

        if matches!(
            self.element_kind(instance_key, &element_id),
            Some(ElementKind::ExclusiveGateway)
        ) {
            return self.complete_exclusive_gateway(instance_key, element_instance_key, element_id);
        }

        // An inclusive gateway reaching completion is a pure split (a join is
        // intercepted at `activate` and routed by `activate_join`).
        // It routes every outgoing flow whose condition holds (else the default).
        if matches!(
            self.element_kind(instance_key, &element_id),
            Some(ElementKind::InclusiveGateway)
        ) {
            return self.complete_inclusive_gateway(instance_key, element_instance_key, element_id);
        }

        // A terminate end event (`<endEvent>` with `<terminateEventDefinition>`):
        // it does not merely consume its own token — it kills every other active
        // token in its enclosing scope and completes that scope (Zeebe/Camunda
        // terminate semantics). Handled wholly here, off the normal end-event
        // completion path, because it drives a scope-wide teardown rather than
        // taking (non-existent) outgoing flows.
        if matches!(
            self.element_kind(instance_key, &element_id),
            Some(ElementKind::TerminateEndEvent)
        ) {
            return self.complete_terminate_end(
                instance_key,
                element_instance_key,
                element_id,
                scope,
            );
        }

        // Inline-FEEL script task: evaluate its `zeebe:script` expression now.
        // The instance variables already include any input mappings applied when
        // the task activated. On success the result is staged under
        // `resultVariable` and written before output mappings run (so a
        // `zeebe:output` can reference it); on failure an ExpressionEvaluation
        // incident is raised and the element stays active — matching Zeebe, which
        // re-evaluates the script when the incident is resolved (the resolution
        // re-runs completion), exactly as an exclusive gateway condition does.
        let mut script_update: Option<BTreeMap<String, Value>> = None;
        if let Some(ElementKind::ScriptTask {
            expression,
            result_variable,
        }) = self.element_kind(instance_key, &element_id)
        {
            let vars = self.variables_for_element(instance_key, element_instance_key);
            match crate::feel::eval(&expression, &vars) {
                Ok(value) => {
                    let mut update = BTreeMap::new();
                    update.insert(result_variable, value);
                    script_update = Some(update);
                }
                Err(err) => {
                    let incident_key = self.mint_key();
                    let reason = format!(
                        "failed to evaluate script expression '{expression}' at script task \
                         '{element_id}': {}",
                        err.0
                    );
                    return (
                        vec![Event::IncidentRaised {
                            incident_key,
                            instance_key,
                            element_instance_key,
                            element_id,
                            kind: state::IncidentKind::ExpressionEvaluation,
                            redrive: None,
                            reason,
                            job_key: None,
                            created_at: self.now,
                        }],
                        Vec::new(),
                    );
                }
            }
        }

        // Business rule task bound to a DMN decision: evaluate it natively now.
        // Like a script task this is a synchronous activity — its result is
        // staged under `result_variable` (or, when absent, a map output's entries
        // are spread) and merged before output mappings run. A failed evaluation
        // (unknown decision, FEEL/hit-policy error) raises a DecisionEvaluation
        // incident and leaves the element active, so resolving the incident
        // re-runs completion (mirrors the script-task/gateway pattern). On
        // success a `DecisionEvaluated` audit event is emitted for the exporter.
        let mut decision_event: Option<Event> = None;
        if let Some(ElementKind::BusinessRuleTask {
            decision_id,
            result_variable,
        }) = self.element_kind(instance_key, &element_id)
        {
            let vars = self.variables_for_element(instance_key, element_instance_key);
            // Zeebe `BpmnDecisionBehavior.evaluateDecision`: the decision id is
            // a string expression; a failure is an EXTRACT_VALUE_ERROR incident
            // (re-driven like any completion-time expression incident).
            let resolved_id = if expression::is_expression(&decision_id) {
                match expression::evaluate_string(&decision_id, &vars) {
                    Ok(id) => id,
                    Err(failure) => {
                        let event = self.expression_incident(
                            instance_key,
                            element_instance_key,
                            element_id,
                            failure,
                            None,
                        );
                        return (vec![event], Vec::new());
                    }
                }
            } else {
                decision_id.clone()
            };
            let Some(deployed) = self.state.decisions.get(&resolved_id).cloned() else {
                let incident_key = self.mint_key();
                return (
                    vec![Event::IncidentRaised {
                        incident_key,
                        instance_key,
                        element_instance_key,
                        element_id,
                        kind: state::IncidentKind::DecisionEvaluation,
                        redrive: None,
                        reason: format!(
                            "no deployed decision with id '{resolved_id}' for business rule task \
                             '{}'",
                            decision_id
                        ),
                        job_key: None,
                        created_at: self.now,
                    }],
                    Vec::new(),
                );
            };
            let result = crate::dmn::evaluate(&deployed.drg, &resolved_id, &vars);
            if let Some(failure) = result.failure.clone() {
                // Zeebe parity (#1292): a failed evaluation is still recorded
                // (`DecisionEvaluation:FAILED`, a FAILED decision instance) ahead
                // of the incident; each re-drive after resolution is a new
                // evaluation with its own key.
                let failed = self.decision_evaluated_event(
                    &deployed,
                    result,
                    instance_key,
                    element_instance_key,
                    element_id.clone(),
                );
                let incident_key = self.mint_key();
                return (
                    vec![
                        failed,
                        Event::IncidentRaised {
                            incident_key,
                            instance_key,
                            element_instance_key,
                            element_id: element_id.clone(),
                            kind: state::IncidentKind::DecisionEvaluation,
                            redrive: None,
                            reason: format!(
                                "failed to evaluate decision '{}' at business rule task \
                                 '{element_id}': {}",
                                failure.failed_decision_id, failure.message
                            ),
                            job_key: None,
                            created_at: self.now,
                        },
                    ],
                    Vec::new(),
                );
            }
            // Merge the output into the instance: an explicit result variable wraps
            // the output under that name; without one, a map output is spread into
            // the scope (Zeebe requires a resultVariable for a scalar output, but
            // spreading a context output is the natural no-name behaviour).
            let mut update = BTreeMap::new();
            match &result_variable {
                Some(name) if !name.is_empty() => {
                    update.insert(name.clone(), result.decision_output.clone());
                }
                _ => {
                    if let Value::Map(entries) = &result.decision_output {
                        for (k, v) in entries.iter() {
                            update.insert(k.clone(), v.clone());
                        }
                    }
                }
            }
            if !update.is_empty() {
                script_update = Some(update);
            }
            decision_event = Some(self.decision_evaluated_event(
                &deployed,
                result,
                instance_key,
                element_instance_key,
                element_id.clone(),
            ));
        }

        // Output mappings (zeebe:output): evaluated BEFORE the element completes so
        // a source expression that fails to evaluate (a FEEL parse/type error, or
        // an operation on a missing value like `"x" + missingVar`) halts the
        // element with an incident rather than silently dropping the target and
        // proceeding with it unset (#939). Evaluate against the variables visible
        // to this element instance — its own scope (including any input-mapped
        // locals) layered over the enclosing scopes, plus any job/message result
        // merged on completion, or a script task's result staged above. None of
        // the completion events built below are applied to state until this step
        // returns, so evaluating here sees the same variable view as merging below.
        let outputs = self.io_outputs(instance_key, &element_id);
        let output_updates = if outputs.is_empty() {
            BTreeMap::new()
        } else {
            let visible = self.variables_for_element(instance_key, element_instance_key);
            let eval = match &script_update {
                // The script result event is not applied to state until this
                // step returns, so overlay it onto the eval context by hand.
                Some(update) => {
                    let mut vars = (*visible).clone();
                    vars.extend(update.clone());
                    self.eval_io_mappings_in(&vars, &outputs)
                }
                None => self.eval_io_mappings_in(&visible, &outputs),
            };
            match eval {
                Ok(updates) => updates,
                Err(failure) => {
                    // Halt in the COMPLETING phase: the element stays active and
                    // parks on the incident, re-driven by `Complete` on resolution
                    // (the `Completion` re-drive) — the same lifecycle as a
                    // script/decision output failure in this function. The single
                    // `IoMapping` kind (REST `IO_MAPPING_ERROR`) carries the
                    // `Completion` phase so resolution re-projects the output
                    // without re-running the element's behaviour, whereas an
                    // input-mapping failure carries `Activation` and re-drives the
                    // activation body. Both surface the one `IO_MAPPING_ERROR`
                    // taxonomy (Zeebe parity: input and output mapping failures
                    // share it, re-driven uniformly by lifecycle phase).
                    // A businessRuleTask's decision WAS evaluated: record it ahead
                    // of the incident rather than dropping it (#1292 — every
                    // evaluation is a decision instance).
                    let mut events: Vec<Event> = decision_event.into_iter().collect();
                    events.push(self.io_mapping_incident(
                        instance_key,
                        element_instance_key,
                        element_id,
                        failure,
                        state::IoMappingRedrive::Completion,
                    ));
                    return (events, Vec::new());
                }
            }
        };

        // Default behaviour: complete and take every outgoing flow (a single flow
        // for ordinary elements; all flows for a parallel split).
        //
        // End execution listeners (ADR 0037): when the element declares `end`
        // listeners, defer `ElementCompleted` and the outgoing flows. The element
        // rests in COMPLETING while a sequential chain of end-listener jobs runs;
        // the deferred completion is emitted by `finalize_completion` once the
        // chain drains (see `advance_listener`). The parked listener job keeps the
        // element active, so `complete_finished_instances` won't finish the
        // instance mid-chain. A listener-free element pushes `ElementCompleted`
        // immediately, keeping its journal byte-identical.
        let end_listeners = self.listeners_of(
            instance_key,
            &element_id,
            crate::model::ListenerEventType::End,
        );
        let mut events = vec![Event::ElementCompleting {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
        }];
        if end_listeners.is_empty() {
            events.push(Event::ElementCompleted {
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
            });
        }
        // Emit the decision-evaluation audit record (after ElementCompleted, before
        // the variables it produced are merged).
        if let Some(event) = decision_event {
            events.push(event);
        }
        // If this element was an activity guarded by interrupting boundary timers,
        // completing it normally disarms them (and any boundary message subs).
        events.extend(self.disarm_boundaries_on(element_instance_key));
        // LEGACY event-based gateway deferred choice (#1676, pre-latch #2004):
        // when this completing element is a catch that won a legacy race
        // downstream of an event-based gateway, withdraw the losing sibling
        // catches (cancel their armed timers/subscriptions and consume their
        // tokens) so only the winning branch continues. A no-op for any
        // element not fed by such a gateway, and for a catch the
        // gateway-owned trigger path activated (its siblings never armed).
        if !self.is_triggered_catch(instance_key, element_instance_key) {
            events.extend(self.withdraw_event_gateway_siblings(
                instance_key,
                element_instance_key,
                &element_id,
                scope,
            ));
        }
        // A script task's (or business rule task's) result is merged before output
        // mappings so a `zeebe:output` can reference/remap it (Zeebe merges
        // `resultVariable` first, then applies output mappings). Like a job
        // result, the write starts at the task's completion scope — for a
        // multi-instance inner instance the child itself, which owns the
        // `inputElement`/`loopCounter`/seeded `outputElement` locals — and
        // propagates to the nearest ancestor scope defining the name, defaulting
        // to root. A root-only write would be shadowed by the child's seeded
        // null, so an MI sub-process running a script whose `resultVariable`
        // feeds the loop's `outputElement` would collect null for every child
        // (#1530 review). Root-only instances still collapse to the legacy flat
        // `VariablesUpdated`, keeping their journals byte-identical.
        if let Some(update) = &script_update {
            let flow_scope = self.completion_scope(instance_key, element_instance_key);
            events.extend(self.propagated_updates(
                instance_key,
                flow_scope,
                update.clone(),
                false,
                &events,
            ));
        }
        // Output mappings (zeebe:output): merge the projection evaluated above
        // (before the completion events) into the element's enclosing (flow) scope
        // and upward — each name updates the nearest ancestor scope that defines
        // it, defaulting to root. The element's own scope is being torn down by
        // `ElementCompleted` (built earlier in this vec), so propagating from the
        // parent avoids writing into the dying scope. Root-only instances collapse
        // to a single flat `VariablesUpdated`, unchanged from the flat engine.
        if !output_updates.is_empty() {
            let flow_scope = self.scope_of(instance_key, element_instance_key);
            events.extend(self.propagated_updates(
                instance_key,
                flow_scope,
                output_updates,
                false,
                &events,
            ));
        }
        let scope = self.scope_of(instance_key, element_instance_key);

        // End-listener gate: the element rests in COMPLETING. Mint the first
        // end-listener job (its type/retries resolved against the element's
        // completion-time variable view, including any script/DMN result and
        // output mappings staged above), and defer `ElementCompleted` + the
        // outgoing flows to `finalize_completion` when the chain drains.
        if !end_listeners.is_empty() {
            let mut listener_vars =
                (*self.variables_for_element(instance_key, element_instance_key)).clone();
            if let Some(update) = &script_update {
                listener_vars.extend(update.clone());
            }
            events.push(self.execution_listener_job_event(
                instance_key,
                element_instance_key,
                &element_id,
                crate::model::ListenerEventType::End,
                0,
                scope,
                &listener_vars,
            ));
            return (events, Vec::new());
        }

        // Compensation routing, compensation registration, link / escalation /
        // error handoffs and the outgoing flows: decided by the shared
        // completion kernel (inline, listener-free path).
        self.route_completion(
            completion_step::Phase::Inline,
            instance_key,
            element_instance_key,
            element_id,
            scope,
            events,
        )
    }

    /// Whether `element_id` is a SPLIT gateway — an exclusive gateway, or an
    /// inclusive gateway that is not a join — whose route is selected and
    /// journaled at activation (#1402).
    pub(super) fn is_split_gateway(&self, instance_key: Key, element_id: &str) -> bool {
        matches!(
            self.element_kind(instance_key, element_id),
            Some(ElementKind::ExclusiveGateway | ElementKind::InclusiveGateway)
        ) && self.join_kind(instance_key, element_id).is_none()
    }

    /// Emits the deferred completion of an element whose `end` execution-listener
    /// chain has drained (ADR 0037): `ElementCompleted` followed by taking every
    /// outgoing flow. The completing-time work (boundary disarm, result merge,
    /// output mappings) already ran in [`Engine::complete`]; this is only the tail that
    /// was parked behind the listener chain.
    pub(super) fn finalize_completion(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let events = vec![Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
        }];
        self.route_completion(
            completion_step::Phase::Deferred,
            instance_key,
            element_instance_key,
            element_id,
            scope,
            events,
        )
    }

    /// The single collector for a completion's routing, shared by the inline
    /// tail of [`complete`](Self::complete) and the deferred
    /// [`finalize_completion`](Self::finalize_completion): it gathers the
    /// inputs, and [`completion_step::completion_plan`] decides (#2049).
    /// `events` already carries the element's `ElementCompleted`.
    ///
    /// - A completing compensation handler routes back to the throw event
    ///   waiting on it (matched by element-INSTANCE key, #897, with the
    ///   element-id lookup only for waits replayed from pre-#897 journals).
    /// - A link throw hands its token to the matching link catch (#1157).
    /// - An escalation throw raises its escalation (#1173); an error end event
    ///   throws its BPMN error (#1592).
    /// - Anything else takes its outgoing flows (racing, for an event-based
    ///   gateway).
    pub(super) fn route_completion(
        &mut self,
        phase: completion_step::Phase,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
        mut events: Vec<Event>,
    ) -> (Vec<Event>, Vec<Step>) {
        use completion_step::{CompletionKind, CompletionRoute};
        let handler = self
            .pending_compensation_handler_by_instance(instance_key, element_instance_key)
            .or_else(|| self.pending_compensation_handler_by_id(instance_key, &element_id, scope));
        let element = self.element_kind(instance_key, &element_id);
        let kind = match &element {
            Some(ElementKind::LinkIntermediateThrowEvent { .. }) => CompletionKind::LinkThrow,
            Some(ElementKind::EscalationThrowEvent { .. }) => CompletionKind::EscalationThrow,
            Some(ElementKind::ErrorEndEvent { .. }) => CompletionKind::ErrorEnd,
            Some(ElementKind::EventBasedGateway) => CompletionKind::EventBasedGateway,
            _ => CompletionKind::Other,
        };
        let plan = completion_step::completion_plan(phase, handler.is_some(), kind);
        if plan.register_compensation {
            // #901: compensation registration has one canonical home.
            events.extend(self.completion_compensation_subscriptions(
                instance_key,
                element_instance_key,
                &element_id,
                scope,
            ));
        }
        let mut followups = Vec::new();
        match (plan.route, handler, element) {
            (CompletionRoute::CompensationHandler, Some(throw_eik), _) => match phase {
                completion_step::Phase::Inline => {
                    let (resume_events, resume_followups) = self.resume_compensation_throw(
                        instance_key,
                        &element_id,
                        throw_eik,
                        element_instance_key,
                    );
                    events.extend(resume_events);
                    (events, resume_followups)
                }
                completion_step::Phase::Deferred => self.finalize_compensation_handler(
                    instance_key,
                    element_instance_key,
                    element_id,
                    throw_eik,
                ),
            },
            (
                CompletionRoute::LinkHandoff,
                _,
                Some(ElementKind::LinkIntermediateThrowEvent { link_name }),
            ) => {
                if let Some(catch_id) =
                    self.resolve_link_catch(instance_key, &element_id, &link_name)
                {
                    followups.push(Step::Activate {
                        instance_key,
                        element_id: catch_id,
                        scope,
                        via: None,
                    });
                }
                (events, followups)
            }
            (
                CompletionRoute::RaiseEscalation,
                _,
                Some(ElementKind::EscalationThrowEvent { escalation_code }),
            ) => self.raise_escalation_from_throw(
                instance_key,
                element_instance_key,
                element_id,
                scope,
                escalation_code,
                events,
            ),
            (CompletionRoute::ThrowError, _, Some(ElementKind::ErrorEndEvent { error_code })) => {
                self.throw_error_from_end_event(
                    instance_key,
                    element_instance_key,
                    element_id,
                    scope,
                    error_code,
                    events,
                )
            }
            (route, _, _) => {
                // `TakeFlows` (the only route whose payload the collector does
                // not need to re-read; the others always match above).
                // An event-based gateway (`TakeFlows { race: true }`) is routed
                // by `take_completion_flows`: the triggered catch after the
                // #2004 latch, the legacy #1676 race before it.
                let _ = route;
                for (taken, step) in self.take_completion_flows(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    scope,
                ) {
                    events.extend(taken);
                    followups.push(step);
                }
                (events, followups)
            }
        }
    }

    /// whose `end` execution-listener chain has drained (ADR 0037). Its boundary
    /// events disarmed and its output mappings projected when it parked (in the
    /// drained-sub-process sweep); this emits the parked `ElementCompleted` and
    /// takes its outgoing flows. A newly-drained *enclosing* sub-process is picked
    /// up by the end-of-command sweep, so nesting composes.
    pub(super) fn finalize_subprocess(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = vec![Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
        }];
        // #901: a completing sub-process that holds compensable subscriptions
        // records its own handlerless scope subscription — or its explicit
        // boundary subscriptions instead (mirrors the listener-free path in
        // `complete_drained_subprocesses`).
        // Review r4478182821: a sub-process compensation handler resumes its
        // throw instead of recording subscriptions / taking flows.
        if let Some(throw_eik) =
            self.sub_process_handler_throw(instance_key, element_instance_key, &element_id, scope)
        {
            let (resume_events, followups) = self.resume_compensation_throw(
                instance_key,
                &element_id,
                throw_eik,
                element_instance_key,
            );
            events.extend(resume_events);
            return (events, followups);
        }
        events.extend(self.completion_compensation_subscriptions(
            instance_key,
            element_instance_key,
            &element_id,
            scope,
        ));
        let mut followups = Vec::new();
        for (taken, step) in self.take_all_flows(instance_key, &element_id, scope) {
            events.extend(taken);
            followups.push(step);
        }
        (events, followups)
    }

    /// Completes a terminate end event (`ElementKind::TerminateEndEvent`): it
    /// kills every other still-active token in its enclosing scope and then
    /// completes that scope (Zeebe/Camunda terminate semantics). `scope` is the
    /// terminate-end's enclosing scope — `0` for the top-level process, otherwise
    /// the enclosing sub-process element-instance key.
    ///
    /// * Top-level (`scope == 0`): the terminate-end completes, every other token
    ///   in the instance is discarded (its jobs/timers/subscriptions/user tasks
    ///   cancelled, its call-activity children terminated) and the whole instance
    ///   ends via `ProcessInstanceCompleted` (Zeebe parity, #1085: only the inner
    ///   element instances record TERMINATED; the process instance's own terminal
    ///   record is `ELEMENT_COMPLETED`). If this instance is itself a called
    ///   process (spawned by a call activity), its completion ends **only** this
    ///   instance — the parent's call activity completes normally and the parent
    ///   continues on its outgoing flow (Zeebe/BPMN: a terminate end never
    ///   propagates out of the process it fires in).
    /// * Sub-process-scoped (`scope != 0`): only the tokens inside that
    ///   sub-process scope die (this terminate-end among them); the now-childless
    ///   sub-process is then completed by the ordinary post-drain
    ///   [`complete_drained_subprocesses`](Self::complete_drained_subprocesses)
    ///   sweep — through its real completion path (plain / multi-instance child /
    ///   ad-hoc tool, with its output mappings, end-listener chain and boundary
    ///   disarm) — which also continues the parent on the sub-process's outgoing
    ///   flow. Deferring to that single completion path (rather than hand-building
    ///   it here) keeps one source of truth and avoids mis-handling an MI/ad-hoc
    ///   sub-process body.
    ///
    /// Returns events without emitting them so it composes inside the decide-only
    /// `process_step` result, reusing the same teardown primitives as the
    /// error-boundary / cancel paths ([`Engine::scope_teardown_events`],
    /// [`Engine::discard_instance_events`]).
    pub(super) fn complete_terminate_end(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        // End execution listeners (#985). Zeebe's `TerminateEndEventBehavior`
        // completes the terminate end through the NORMAL completion path — the
        // element enters COMPLETING, its `end` listener chain runs, and only
        // `finalizeCompletion` (after the chain drains) records COMPLETED and
        // terminates the sibling instances. So when the element declares `end`
        // listeners, rest it in COMPLETING behind the first listener job and
        // defer the scope-wide teardown to `finalize_terminate_end`, dispatched
        // by `finalize_end_transition` once the chain drains. A listener-free
        // terminate end keeps its byte-identical inline journal.
        let has_end_listeners = !self
            .listeners_of(
                instance_key,
                &element_id,
                crate::model::ListenerEventType::End,
            )
            .is_empty();
        if has_end_listeners {
            // Replay-safe recovery marker. `ElementCompleting` is a transient
            // transition with no state footprint, so it cannot tell a first
            // completion pass from a re-drive. The retained terminate-end
            // incident can: every re-drive follows a resolved
            // `TerminateEndCompletion` incident on this element instance
            // (incidents are kept as `Resolved` for audit, so the marker survives
            // the resolution that triggered the re-drive, and replays identically
            // from the journal).
            let completing_already_open = self.state.incidents.values().any(|i| {
                i.element_instance_key == element_instance_key
                    && matches!(
                        i.redrive,
                        Some(state::IoMappingRedrive::TerminateEndCompletion { .. })
                    )
            });
            // ADR 0037 (ordering pinned against Zeebe's `BpmnStreamProcessor`):
            // `end` listeners run AFTER the element's `zeebe:output` mappings,
            // and the listener job's own FEEL attributes resolve against the
            // output-mapped view. A terminate end is no exception: project its
            // output mappings into the flow scope before opening the chain.
            // (The listener-free path keeps its byte-identical journal, so the
            // projection lives behind this gate.)
            //
            // A re-drive re-projects them and restarts the chain at listener 0
            // (Zeebe parity, #1406 finding 7: its resolve re-runs the completing
            // step — pinned trace `execution-listener-retry-resumes-at-failure`).
            // `TerminateEndCompletion::outputs_applied` is therefore no longer
            // consulted; it is kept only so older journals still decode.
            let outputs = self.io_outputs(instance_key, &element_id);
            let mut output_updates = BTreeMap::new();
            if !outputs.is_empty() {
                let visible = self.variables_for_element(instance_key, element_instance_key);
                match self.eval_io_mappings_in(&visible, &outputs) {
                    Ok(updates) => output_updates = updates,
                    Err(failure) => {
                        // Same lifecycle as a mainstream output-mapping failure
                        // (#939): the element halts in COMPLETING on an
                        // IO_MAPPING_ERROR incident, re-driven by `Complete` on
                        // resolution. The chain never opened, so the re-drive
                        // re-projects the (now-fixed) mappings before minting
                        // listener 0 — no listener side effect is repeated.
                        // `ElementCompleting` is written once per element
                        // instance: a re-drive after resolution re-enters here
                        // with the element already resting in COMPLETING (the
                        // retained `TerminateEndCompletion` marker is the signal).
                        let mut events = Vec::new();
                        if !completing_already_open {
                            events.push(Event::ElementCompleting {
                                instance_key,
                                element_instance_key,
                                element_id: element_id.clone(),
                            });
                        }
                        events.extend(
                            self.cancel_all_conditional_subscriptions_on(element_instance_key),
                        );
                        events.push(self.io_mapping_incident(
                            instance_key,
                            element_instance_key,
                            element_id,
                            failure,
                            state::IoMappingRedrive::TerminateEndCompletion {
                                outputs_applied: false,
                            },
                        ));
                        return (events, Vec::new());
                    }
                }
            }
            // The listener job's `type`/`retries` resolve against the
            // completion-time view INCLUDING the output projection (not yet
            // applied to state), exactly like the mainstream path overlays a
            // staged script result.
            let mut listener_vars =
                (*self.variables_for_element(instance_key, element_instance_key)).clone();
            listener_vars.extend(output_updates.clone());
            // `ElementCompleting` is written once per element instance: on the
            // first completion pass. A re-drive after an incident resolution
            // re-enters here with the element already resting in COMPLETING —
            // repeating the record would double it on the journal (Zeebe has
            // exactly one). The already-open marker (the retained completion-phase
            // incident history) is the replay-safe signal: it covers a mid-chain
            // failure AND a failure that preceded the chain (the output projection
            // or listener 0's job type), where the resume index is still `None`.
            let mut events = Vec::new();
            if !completing_already_open {
                events.push(Event::ElementCompleting {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                });
            }
            if !output_updates.is_empty() {
                // An input-mapped local of the same name would otherwise SHADOW
                // the projected value for every later (and resumed) end listener:
                // the outward propagation below never touches the element's own
                // scope. Mirror the projected value onto any such shadowing local
                // ONCE, here (the single projection pass), so listeners 1..n and
                // an incident resume read the output-mapped view without
                // re-evaluating outputs; later listener writes still land after.
                let shadowed: BTreeMap<String, Value> = self
                    .state
                    .instances
                    .get(&instance_key)
                    .and_then(|i| i.scope_variables.get(&element_instance_key))
                    .map(|local| {
                        output_updates
                            .iter()
                            .filter(|(k, _)| local.contains_key(*k))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect()
                    })
                    .unwrap_or_default();
                if !shadowed.is_empty() {
                    events.push(Event::ScopedVariablesUpdated {
                        instance_key,
                        scope_key: element_instance_key,
                        variables: shadowed,
                    });
                }
                // Merge the projection into the enclosing (flow) scope and
                // upward — the element's own scope is torn down by its
                // completion, so propagating from the parent avoids writing
                // into the dying scope (mirrors the mainstream path).
                let flow_scope = self.scope_of(instance_key, element_instance_key);
                events.extend(self.propagated_updates(
                    instance_key,
                    flow_scope,
                    output_updates,
                    false,
                    &events,
                ));
            }
            // The chain always (re)starts at listener 0 (#1406); the outputs were
            // (re-)projected above.
            if let Some(first) = self.begin_end_listener_chain(
                instance_key,
                element_instance_key,
                &element_id,
                scope,
                &listener_vars,
            ) {
                events.push(first);
            }
            return (events, Vec::new());
        }
        let mut events = vec![Event::ElementCompleting {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
        }];
        let (tail, steps) =
            self.finalize_terminate_end(instance_key, element_instance_key, element_id, scope);
        events.extend(tail);
        (events, steps)
    }

    /// The COMPLETED tail of a terminate end event (#985): records the terminate
    /// end's own `ElementCompleted`, then kills every other token in its scope
    /// and completes that scope (see [`Engine::complete_terminate_end`]). Runs inline for
    /// a listener-free terminate end, or from [`Engine::finalize_end_transition`] once
    /// its `end` execution-listener chain has drained — the element then already
    /// rests in COMPLETING, so this emits no second `ElementCompleting`.
    pub(super) fn finalize_terminate_end(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        if scope == 0 {
            // Top-level terminate end: complete the terminate-end itself, then
            // discard every remaining token and COMPLETE the whole instance.
            // Zeebe parity (#1085): the terminate end kills every inner element
            // instance (its jobs/timers/subscriptions/user tasks cancelled, its
            // call-activity children terminated by the post-drain cascade) — only
            // those inner scopes record TERMINATED — but the process instance's
            // own terminal record is `ProcessInstanceCompleted`, matching Zeebe's
            // `PROCESS -> ELEMENT_COMPLETED`.
            // Capture the parent-release step (if this is a called process) now,
            // while the child's variables and the parent's call-activity token
            // are still live — the events below are decided, not yet applied.
            let release_parent = self.call_activity_completion_step(instance_key);
            let mut events = vec![Event::ElementCompleted {
                instance_key,
                element_instance_key,
                element_id,
            }];
            events.extend(self.discard_instance_token_events(instance_key));
            // Resolve every incident still open on the instance before the
            // terminal record. The `ProcessInstanceTerminated` reducer used to
            // close these implicitly; the parity switch to `ProcessInstanceCompleted`
            // (whose reducer must NOT close incidents — a normal completion may
            // retain one for later resolution) means the terminate end must resolve
            // them itself. Emitted after the `JobCanceled`s above so a failed
            // job's `IncidentResolved` cannot resurrect the just-cancelled job
            // (the reducer only re-pools a still-`Failed` job).
            events.extend(self.resolve_instance_incidents(instance_key));
            // #2118: retain the child's output for its parent's release.
            events.extend(self.call_release_retained_event(instance_key));
            events.push(Event::ProcessInstanceCompleted { instance_key });
            return (events, release_parent.into_iter().collect());
        }

        // Sub-process-scoped terminate end: tear down every token inside the
        // enclosing sub-process scope (this terminate-end included, as a
        // descendant of `scope`). The now-childless sub-process is completed by
        // the post-drain `complete_drained_subprocesses` sweep via its ordinary
        // completion path, which also continues the parent on the sub-process's
        // outgoing flow — one source of truth for sub-process completion.
        //
        // Record the scope as torn down for this drain so a sibling branch's
        // `Step::Activate` still queued behind this terminate cannot recreate a
        // token inside the dead scope (which would keep the sub-process from ever
        // draining) — the sub-process token stays active until the sweep, so the
        // dead-scope guard needs this marker, not just the `active` map.
        //
        // The terminate end is itself a descendant of `scope`, so the teardown
        // sweep would record its completion too — but the sweep visits
        // descendants in key order, so a sibling with a smaller
        // element-instance key would be canceled/completed BEFORE the terminate
        // end's own record. Zeebe's ordering is completion-before-teardown: the
        // terminate end's `ElementCompleted` is emitted FIRST here, and both of
        // its lifecycle records are filtered from the sweep (it already rests
        // in COMPLETING — the caller wrote that record, before any `end`
        // listener chain — so its duplicate `ElementCompleting` is dropped and
        // only one COMPLETING per element instance remains, as in Zeebe).
        self.torn_down_scopes.insert(scope);
        let mut events = vec![Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id,
        }];
        events.extend(
            self.scope_teardown_events(instance_key, scope, None)
                .into_iter()
                .filter(|event| {
                    !matches!(
                        event,
                        Event::ElementCompleting { element_instance_key: eik, .. }
                        | Event::ElementCompleted { element_instance_key: eik, .. }
                        | Event::ElementTerminating { element_instance_key: eik, .. }
                        | Event::ElementTerminated { element_instance_key: eik, .. }
                            if *eik == element_instance_key
                    )
                }),
        );
        (events, Vec::new())
    }

    /// Exclusive gateway: take exactly one outgoing flow — the first whose
    /// condition holds. If none qualifies, raise an incident and park the token.
    /// Selects the outgoing flow an exclusive gateway takes, evaluating each
    /// conditional flow in execution order
    /// ([`crate::model::Element::outgoing_in_execution_order`]: reverse document
    /// order, so of two matching conditions the one declared last wins, as in
    /// Zeebe's `findSequenceFlowToTake`) against the element's variables. A
    /// non-default flow **without** a condition is a nano extension (Zeebe
    /// rejects it at deploy unless it is the gateway's only flow): it is a
    /// fallback taken only when no condition holds, the first declared one
    /// first, ahead of the explicit `default` flow. Returns the
    /// chosen flow's index in the outgoing list, or the [`RoutingFailure`] (no
    /// match and no default, or a condition that failed to evaluate) the caller
    /// raises as an incident via [`Engine::routing_incident`].
    ///
    /// `vars` is the variable view to evaluate against: `Some` at activation
    /// time (the body's post-input view — input mappings are not yet applied to
    /// state when the body runs, so reading state would miss them), `None` to
    /// read the element's live scope (completion, incident retries, listener
    /// chains — every path whose inputs are already applied).
    pub(super) fn select_exclusive_flow(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        vars: Option<&BTreeMap<String, Value>>,
    ) -> Result<usize, RoutingFailure> {
        let owned;
        let variables = match vars {
            Some(v) => v,
            None => {
                owned = self.variables_for_element(instance_key, element_instance_key);
                &owned
            }
        };
        let flows = self.outgoing_in_execution_order(instance_key, element_id);
        let (guards, errors) = gather_route_guards(&flows, variables, true);
        match gateway_route::select_exclusive(&guards) {
            gateway_route::Route::Take(pos) => flows
                .get(pos)
                .map(|(index, _)| *index)
                .ok_or_else(|| RoutingFailure::no_match("exclusive", element_id)),
            gateway_route::Route::NoMatch => Err(RoutingFailure::no_match("exclusive", element_id)),
            gateway_route::Route::ConditionError(pos) => Err(route_condition_failure(
                "exclusive",
                element_id,
                &flows,
                &errors,
                pos,
            )),
        }
    }

    /// The outgoing-flow selection a split gateway completion must take: the
    /// one journaled at activation ([`Event::GatewayRouteSelected`], #1402) if
    /// present, else `None` — a gateway completing without a recorded
    /// selection (a legacy journal, or an incident retry whose re-run only
    /// re-gates activation) re-selects from its live scope exactly as before.
    pub(super) fn gateway_route(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Option<Vec<usize>> {
        self.state
            .instances
            .get(&instance_key)
            .and_then(|i| i.gateway_routes.get(&element_instance_key))
            .cloned()
            .filter(|flows| !flows.is_empty())
    }

    pub(super) fn complete_exclusive_gateway(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    ) -> (Vec<Event>, Vec<Step>) {
        let selected = match self.gateway_route(instance_key, element_instance_key) {
            Some(flows) => Ok(flows[0]),
            None => {
                self.select_exclusive_flow(instance_key, element_instance_key, &element_id, None)
            }
        };
        match selected {
            Ok(flow_index) => {
                let scope = self.scope_of(instance_key, element_instance_key);
                let mut events = vec![Event::ElementCompleting {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                }];
                // End-listener gate (ADR 0037): the gateway rests in COMPLETING
                // while its end chain runs; `finalize_exclusive_gateway` re-selects
                // the flow and emits the deferred completion once it drains.
                let vars = self.variables_for_element(instance_key, element_instance_key);
                if let Some(job) = self.begin_end_listener_chain(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    scope,
                    &vars,
                ) {
                    events.push(job);
                    return (events, Vec::new());
                }
                events.push(Event::ElementCompleted {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                });
                let (taken, step) = self.take_flow(instance_key, &element_id, flow_index, scope);
                events.extend(taken);
                (events, vec![step])
            }
            // Normally unreachable: the selection already succeeded while the
            // gateway was ACTIVATING (`run_activation_body`, #1402). Kept total:
            // the token stays parked on the incident so the instance does not
            // falsely complete.
            Err(failure) => (
                vec![self.routing_incident(
                    instance_key,
                    element_instance_key,
                    element_id,
                    failure,
                    None,
                )],
                Vec::new(),
            ),
        }
    }

    /// Deferred completion of an exclusive gateway whose `end` execution-listener
    /// chain has drained (ADR 0037). Takes the flow selected at activation
    /// ([`Event::GatewayRouteSelected`], #1402) when one is journaled — the
    /// chain's variable writes must not change the route chosen before
    /// `ElementActivated`. A gateway with no recorded selection (a legacy
    /// journal, or an incident retry) re-selects from the resident scope; if
    /// re-selection now matches nothing (or a condition fails to evaluate) the
    /// gateway raises the same incident its non-listener path would and keeps the
    /// token active, rather than emitting `ElementCompleted` with nowhere to go
    /// (which would drop the token / falsely complete the instance).
    pub(super) fn finalize_exclusive_gateway(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let selected = match self.gateway_route(instance_key, element_instance_key) {
            Some(flows) => Ok(flows[0]),
            None => {
                self.select_exclusive_flow(instance_key, element_instance_key, &element_id, None)
            }
        };
        match selected {
            Ok(flow_index) => {
                let (taken, step) = self.take_flow(instance_key, &element_id, flow_index, scope);
                let mut events = vec![Event::ElementCompleted {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                }];
                events.extend(taken);
                (events, vec![step])
            }
            // No flow matches now (a listener rewrote a condition variable), or
            // a condition fails: keep the token parked on an incident — do not
            // complete — mirroring the non-listener path.
            Err(failure) => (
                vec![self.routing_incident(
                    instance_key,
                    element_instance_key,
                    element_id,
                    failure,
                    None,
                )],
                Vec::new(),
            ),
        }
    }

    /// Inclusive gateway: selects **every** outgoing flow whose condition holds
    /// (an unconditional non-default flow is always taken), falling back to the
    /// explicit `default` flow only when no conditional flow matches. Returns the
    /// chosen flows' indices in the outgoing list (never empty), or the
    /// [`RoutingFailure`] (no match and no default, or a condition that failed
    /// to evaluate) the caller raises as an incident.
    ///
    /// `vars` is the variable view to evaluate against: `Some` at activation
    /// time (the body's post-input view — input mappings are not yet applied to
    /// state when the body runs, so reading state would miss them), `None` to
    /// read the element's live scope (completion, incident retries, listener
    /// chains — every path whose inputs are already applied).
    pub(super) fn select_inclusive_flows(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        vars: Option<&BTreeMap<String, Value>>,
    ) -> Result<Vec<usize>, RoutingFailure> {
        let owned;
        let variables = match vars {
            Some(v) => v,
            None => {
                owned = self.variables_for_element(instance_key, element_instance_key);
                &owned
            }
        };
        let flows = self.outgoing_in_execution_order(instance_key, element_id);
        let (guards, errors) = gather_route_guards(&flows, variables, false);
        let mut mask = vec![false; guards.len()];
        match gateway_route::select_inclusive(&guards, &mut mask) {
            gateway_route::Route::Take(_) => Ok(flows
                .iter()
                .zip(mask)
                .filter(|(_, taken)| *taken)
                .map(|((index, _), _)| *index)
                .collect()),
            gateway_route::Route::NoMatch => Err(RoutingFailure::no_match("inclusive", element_id)),
            gateway_route::Route::ConditionError(pos) => Err(route_condition_failure(
                "inclusive",
                element_id,
                &flows,
                &errors,
                pos,
            )),
        }
    }

    /// Completes an inclusive gateway re-driven through `Step::Complete`: a
    /// single-incoming split, or a gateway whose incident was resolved. A join
    /// parked by a build older than #1241 has not consumed its tokens yet, so it
    /// consumes them first ([`Engine::fire_open_inclusive_join`]).
    pub(super) fn complete_inclusive_gateway(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    ) -> (Vec<Event>, Vec<Step>) {
        let scope = self.scope_of(instance_key, element_instance_key);
        let mut events = Vec::new();
        self.fire_open_inclusive_join(
            instance_key,
            element_instance_key,
            &element_id,
            scope,
            &mut events,
        );
        let (routed, followups) =
            self.route_inclusive_gateway(instance_key, element_instance_key, element_id, scope);
        events.extend(routed);
        (events, followups)
    }

    /// Routes an activated inclusive gateway (split or accepted join): takes
    /// every selected outgoing flow, gating the completion behind the `end`
    /// execution-listener chain (ADR 0037). The selection journaled at
    /// activation ([`Event::GatewayRouteSelected`], #1402) is taken verbatim
    /// when present; otherwise (a join accepted by `activate_join`, a legacy
    /// journal, an incident retry) the flows are selected from the live scope.
    /// A condition that fails to evaluate raises an `ExpressionEvaluation`
    /// incident; a selection that matches no flow (and no default) raises a
    /// `NoMatchingSequenceFlow` incident and parks the token, mirroring the
    /// exclusive gateway and Zeebe's
    /// `InclusiveGatewayProcessor.finalizeActivation`.
    pub(super) fn route_inclusive_gateway(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let selected = match self.gateway_route(instance_key, element_instance_key) {
            Some(flows) => Ok(flows),
            None => {
                self.select_inclusive_flows(instance_key, element_instance_key, &element_id, None)
            }
        };
        let selected = match selected {
            Ok(sel) => sel,
            Err(failure) => {
                return (
                    vec![self.routing_incident(
                        instance_key,
                        element_instance_key,
                        element_id,
                        failure,
                        None,
                    )],
                    Vec::new(),
                );
            }
        };
        let mut events = vec![Event::ElementCompleting {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
        }];
        let vars = self.variables_for_element(instance_key, element_instance_key);
        if let Some(job) = self.begin_end_listener_chain(
            instance_key,
            element_instance_key,
            &element_id,
            scope,
            &vars,
        ) {
            events.push(job);
            return (events, Vec::new());
        }
        events.push(Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
        });
        let mut followups = Vec::new();
        for flow_index in selected {
            let (taken, step) = self.take_flow(instance_key, &element_id, flow_index, scope);
            events.extend(taken);
            followups.push(step);
        }
        (events, followups)
    }

    /// Deferred completion of an inclusive-gateway split whose `end`
    /// execution-listener chain has drained (ADR 0037). Takes the flows selected
    /// at activation ([`Event::GatewayRouteSelected`], #1402) when journaled —
    /// the chain's variable writes must not change the route chosen before
    /// `ElementActivated`. A gateway with no recorded selection (a legacy
    /// journal, or an incident retry) re-selects from the resident scope; a
    /// re-selection that now matches nothing (or fails to evaluate) parks the
    /// token on the same incident the non-listener path would raise rather than
    /// completing with nowhere to go.
    pub(super) fn finalize_inclusive_gateway(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = Vec::new();
        self.fire_open_inclusive_join(
            instance_key,
            element_instance_key,
            &element_id,
            scope,
            &mut events,
        );
        let selected = match self.gateway_route(instance_key, element_instance_key) {
            Some(flows) => Ok(flows),
            None => {
                self.select_inclusive_flows(instance_key, element_instance_key, &element_id, None)
            }
        };
        match selected {
            Ok(selected) => {
                events.push(Event::ElementCompleted {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                });
                let mut followups = Vec::new();
                for flow_index in selected {
                    let (taken, step) =
                        self.take_flow(instance_key, &element_id, flow_index, scope);
                    events.extend(taken);
                    followups.push(step);
                }
                (events, followups)
            }
            Err(failure) => {
                events.push(self.routing_incident(
                    instance_key,
                    element_instance_key,
                    element_id,
                    failure,
                    None,
                ));
                (events, Vec::new())
            }
        }
    }

    /// If `element_instance_key` is still the *open* join for `element_id`,
    /// append its firing to `events`: [`Event::ParallelJoinFired`] consumes one
    /// token per incoming flow, and a surplus reopens the join
    /// ([`Engine::fire_join`]). Since #1241 an accepted join consumes when it
    /// activates ([`Engine::activate_join`]), so its instance is no longer the
    /// open join and this is a no-op. It still fires a join that a build older
    /// than #1241 parked on an incident or an `end` listener chain before
    /// consuming, when that join's completion is re-driven from a restored
    /// snapshot or a replayed journal. It is also a no-op for a single-incoming
    /// inclusive split (no open join exists).
    pub(super) fn fire_open_inclusive_join(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        scope: Key,
        events: &mut Vec<Event>,
    ) {
        if self.join_eik(instance_key, scope, element_id) == Some(element_instance_key) {
            let arrivals = self.join_arrivals(instance_key, scope, element_id);
            self.fire_join(instance_key, element_id, scope, arrivals, events);
        }
    }

    /// The join-relevant class of `element_id` (collector for
    /// [`join_bookkeeping`]); `Other` when it is unknown.
    pub(super) fn gateway_class(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> join_bookkeeping::GatewayClass {
        match self
            .process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .map(|e| &e.kind)
        {
            Some(ElementKind::ParallelGateway) => join_bookkeeping::GatewayClass::Parallel,
            Some(ElementKind::InclusiveGateway) => join_bookkeeping::GatewayClass::Inclusive,
            _ => join_bookkeeping::GatewayClass::Other,
        }
    }

    /// Which join `element_id` is, if any: a parallel or inclusive gateway with
    /// more than one incoming flow.
    pub(super) fn join_kind(&self, instance_key: Key, element_id: &str) -> Option<JoinKind> {
        let class = self.gateway_class(instance_key, element_id);
        // Non-gateways are never joins: skip the whole-process incoming-flow
        // scan so ordinary activations stay O(1) here.
        if class == join_bookkeeping::GatewayClass::Other {
            return None;
        }
        join_bookkeeping::join_kind_of(class, self.incoming_count(instance_key, element_id))
    }

    /// Take `from`'s `index`-th outgoing sequence flow: the
    /// [`Event::SequenceFlowTaken`] fact plus the activation of its target,
    /// carrying the flow's [`IncomingFlow`] identity. A flow into a join is
    /// counted onto the join here, when it is taken, as Zeebe's
    /// `ProcessInstanceSequenceFlowTakenApplier` does, so the join's guard sees
    /// every flow taken before its activation is processed (#1233, #1241).
    /// Every sequence flow the engine takes is built here, so no taker can drop
    /// the identity or the count.
    pub(super) fn take_flow(
        &self,
        instance_key: Key,
        from: &str,
        index: usize,
        scope: Key,
    ) -> (Vec<Event>, Step) {
        let process = self.process_of_instance(instance_key);
        #[allow(
            clippy::expect_used,
            reason = "a taken flow is an outgoing flow of `from`"
        )]
        let (to, flow) = process
            .and_then(|p| p.incoming_flow(from, index))
            .expect("a taken flow is an outgoing flow of `from` in the instance's definition");
        let flow_id = process
            .and_then(|p| p.element(from))
            .and_then(|e| e.outgoing.get(index))
            .and_then(|f| f.id.clone());
        let mut events = vec![Event::SequenceFlowTaken {
            instance_key,
            from: from.to_string(),
            to: to.clone(),
            flow_id,
        }];
        // Only gateways can count arrivals: gather the (whole-process)
        // incoming count only for them.
        let class = self.gateway_class(instance_key, &to);
        if class != join_bookkeeping::GatewayClass::Other
            && join_bookkeeping::take_flow_counts_arrival(
                class,
                self.incoming_count(instance_key, &to),
            )
        {
            events.push(Event::ParallelJoinTokenArrived {
                instance_key,
                element_id: to.clone(),
                flow: Some(flow.clone()),
                scope: Some(scope),
            });
        }
        (
            events,
            Step::Activate {
                instance_key,
                element_id: to,
                scope,
                via: Some(flow),
            },
        )
    }

    /// The outgoing flows a completing flow-node element instance takes
    /// ([`Engine::take_all_flows`]) — the one implementation shared by
    /// `complete` and `finalize_completion`. An event-based gateway takes NO
    /// flow (#2004, Zeebe `BpmnEventSubscriptionBehavior.activateTriggeredEvent`):
    /// its completion activates the catch whose event triggered it directly,
    /// in the gateway's scope.
    pub(super) fn take_completion_flows(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        scope: Key,
    ) -> Vec<(Vec<Event>, Step)> {
        if matches!(
            self.element_kind(instance_key, element_id),
            Some(ElementKind::EventBasedGateway)
        ) {
            return self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.gateway_triggers.get(&element_instance_key))
                .map(|trigger| {
                    vec![(
                        Vec::new(),
                        Step::ActivateTriggeredCatch {
                            instance_key,
                            element_id: trigger.catch_element_id.clone(),
                            scope,
                            element_instance_key: trigger.catch_element_instance_key,
                        },
                    )]
                })
                .unwrap_or_else(|| {
                    // LEGACY (#1676, before the `event-gateway-runtime-v1`
                    // latch): a pass-through gateway arms every target catch
                    // as ONE deferred-choice race identified by its element
                    // instance, so a second activation of the same gateway in
                    // the same scope races independently.
                    self.take_all_flows(instance_key, element_id, scope)
                        .into_iter()
                        .map(|(events, step)| {
                            (events, Self::legacy_race_member(step, element_instance_key))
                        })
                        .collect()
                });
        }
        self.take_all_flows(instance_key, element_id, scope)
    }

    /// Re-tags a gateway flow activation as a LEGACY race member (#1676).
    pub(super) fn legacy_race_member(step: Step, race: Key) -> Step {
        match step {
            Step::Activate {
                instance_key,
                element_id,
                scope,
                via,
            } => Step::ActivateLegacyRaceMember {
                instance_key,
                element_id,
                scope,
                via,
                race,
            },
            other => other,
        }
    }

    /// [`Engine::take_flow`] for every outgoing flow of `from`, in execution
    /// order (reverse document order, as Zeebe's `takeOutgoingSequenceFlows`;
    /// a pass-through element or a parallel split).
    pub(super) fn take_all_flows(
        &self,
        instance_key: Key,
        from: &str,
        scope: Key,
    ) -> Vec<(Vec<Event>, Step)> {
        self.outgoing_in_execution_order(instance_key, from)
            .into_iter()
            .map(|(index, _)| self.take_flow(instance_key, from, index, scope))
            .collect()
    }

    /// A join's activation: Zeebe's `ACTIVATE_ELEMENT` for a parallel or
    /// inclusive gateway, guarded as in `ProcessInstanceStateTransitionGuard`
    /// (`canActivateParallelGateway` / `canActivateInclusiveGateway`). A flow's
    /// token was counted when the flow was taken ([`Engine::take_flow`]); an
    /// activation that did not come over a flow is counted here, unidentified.
    ///
    /// - A parallel join is accepted once every incoming flow has been taken.
    /// - An inclusive join is accepted once every incoming flow has been taken,
    ///   or once at least one has and no live path can still reach it
    ///   ([`Engine::has_active_path_to`]).
    ///
    /// An accepted join activates, consumes one token per taken flow and keeps
    /// the surplus (Zeebe's "Tetris principle",
    /// `ProcessInstanceElementActivatingV3Applier`), then completes and routes.
    /// A rejected activation writes no element-instance record; tokens still
    /// counted wait on a **parked** join ([`Engine::open_join`], #1244), which
    /// keeps the flow scope and the process instance alive as Zeebe's
    /// active-sequence-flow count does. The guard runs only here, so a join is
    /// re-evaluated only when another activation reaches it: a surplus nothing
    /// follows, or a competing path that ends elsewhere, strands the waiting
    /// tokens exactly as in Zeebe.
    pub(super) fn activate_join(
        &mut self,
        instance_key: Key,
        element_id: String,
        scope: Key,
        via: Option<IncomingFlow>,
        join: JoinKind,
        pending: &VecDeque<Step>,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = Vec::new();
        let mut unidentified = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| {
                i.join_counts
                    .get(&state::JoinKey::new(scope, element_id.as_str()))
                    .copied()
            })
            .unwrap_or(0);
        if via.is_none() {
            events.push(Event::ParallelJoinTokenArrived {
                instance_key,
                element_id: element_id.clone(),
                flow: None,
                scope: Some(scope),
            });
            unidentified += 1;
        }
        let arrivals = self.join_arrivals(instance_key, scope, &element_id);
        let taken = arrivals.distinct_flows() + unidentified;
        let accepted = match join_guard::join_decision(
            join,
            taken,
            self.incoming_count(instance_key, &element_id),
        ) {
            join_guard::JoinDecision::Accept => true,
            join_guard::JoinDecision::Reject => false,
            join_guard::JoinDecision::AcceptUnlessActivePath => {
                !self.has_active_path_to(instance_key, &element_id, scope, &arrivals, pending)
            }
        };

        let open = self.join_eik(instance_key, scope, &element_id);
        // A join firing is an activation too, charged to the per-drain budget
        // (#2301) — a cycle of joins never reaches an activation body. Once
        // spent, the join does not fire: the arrival waits on the parked join
        // like a rejected one (no token is lost) under a
        // `STEP_BUDGET_EXCEEDED` incident whose resolution re-evaluates it.
        // A join already parked under an active budget incident stays parked
        // until that incident resolves, even when a later command's fresh
        // budget would admit it: the arrival is retained, nothing fires.
        // Reads the instance's active-incident index (`instance.incidents`),
        // not the partition-wide incident history: a join re-evaluation can
        // run up to the step budget times per command, so the check must
        // scale with this instance's open incidents only.
        let budget_parked = |this: &Self, eik: Key| {
            this.state.instances.get(&instance_key).is_some_and(|inst| {
                inst.incidents.iter().any(|k| {
                    this.state.incidents.get(k).is_some_and(|i| {
                        i.element_instance_key == eik
                            && i.kind == state::IncidentKind::StepBudgetExceeded
                            && i.state == state::IncidentState::Active
                    })
                })
            })
        };
        if accepted && open.is_some_and(|eik| budget_parked(self, eik)) {
            return (events, Vec::new());
        }
        if accepted && self.charge_activation(instance_key) == super::step_budget::Admission::Park {
            let eik = match open {
                Some(eik) => eik,
                None => self.open_join(instance_key, &element_id, scope, &mut events),
            };
            if !budget_parked(self, eik) {
                let mut incident = self.step_budget_incident(instance_key, eik, element_id);
                if let Event::IncidentRaised { redrive, .. } = &mut incident {
                    *redrive = None;
                }
                events.push(incident);
            }
            return (events, Vec::new());
        }
        if !accepted {
            if taken > 0 && open.is_none() {
                self.open_join(instance_key, &element_id, scope, &mut events);
            }
            return (events, Vec::new());
        }

        // The accepted activation takes over the join instance holding the
        // waiting tokens, or activates a fresh one if none waited. A parked
        // join (#1244) activates now: this is its first lifecycle record, as
        // in Zeebe, where only the accepted `ACTIVATE_ELEMENT` creates the join.
        // A join opened before #1244 already activated visibly.
        let parked = open.filter(|eik| self.is_parked_join(instance_key, *eik));
        let element_instance_key = match open {
            Some(eik) if parked.is_none() => eik,
            _ => {
                let eik = parked.unwrap_or_else(|| self.mint_key());
                events.push(Event::ElementActivating {
                    instance_key,
                    element_instance_key: eik,
                    element_id: element_id.clone(),
                    scope,
                    race: None,
                });
                // #1437: a join bypasses `activate_with_key`, so the
                // listener-scope registration there never runs for it — register
                // the accepted join's scope here when it declares execution
                // listeners, or a listener's element-local completion write
                // would be unreadable to the rest of the chain.
                if self.has_execution_listeners(instance_key, &element_id) {
                    events.push(Event::VariableScopeCreated {
                        instance_key,
                        scope_key: eik,
                        parent_scope_key: scope,
                    });
                }
                events.push(Event::ElementActivated {
                    instance_key,
                    element_instance_key: eik,
                    element_id: element_id.clone(),
                    scope,
                });
                eik
            }
        };
        self.fire_join(instance_key, &element_id, scope, arrivals, &mut events);

        let followups = match join {
            JoinKind::Parallel => {
                events.push(Event::ElementCompleting {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                });
                // A parallel join's `end` execution-listener chain gates the
                // completion exactly like every other element's (ADR 0037):
                // `ElementCompleted` and the outgoing flows are deferred to
                // `finalize_completion` once the chain drains. The listener
                // resolves its FEEL attributes against the join's scope view.
                let vars = self.variables_for_element(instance_key, element_instance_key);
                if let Some(job) = self.begin_end_listener_chain(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    scope,
                    &vars,
                ) {
                    events.push(job);
                    return (events, Vec::new());
                }
                events.push(Event::ElementCompleted {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                });
                let mut followups = Vec::new();
                for (taken, step) in self.take_all_flows(instance_key, &element_id, scope) {
                    events.extend(taken);
                    followups.push(step);
                }
                followups
            }
            JoinKind::Inclusive => {
                let (routed, followups) = self.route_inclusive_gateway(
                    instance_key,
                    element_instance_key,
                    element_id,
                    scope,
                );
                events.extend(routed);
                followups
            }
        };
        (events, followups)
    }

    /// Zeebe's `BpmnInclusiveGatewayBehavior.hasActivePathToTheGateway`: can a
    /// live token in the join's flow scope still reach it? The sources are the
    /// scope's active element instances other than the join's own, plus the
    /// targets of flows taken but not yet activated (Zeebe's active sequence
    /// flows; here the flow activations still queued in `pending`). From each,
    /// the search follows outgoing flows, an activity's boundary events and a
    /// link throw's catch, and skips the join's incoming flows already in
    /// `taken`: every incoming flow needs to be taken only once.
    pub(super) fn has_active_path_to(
        &self,
        instance_key: Key,
        join: &str,
        scope: Key,
        taken: &state::FlowArrivals,
        pending: &VecDeque<Step>,
    ) -> bool {
        let (Some(process), Some(instance)) = (
            self.process_of_instance(instance_key),
            self.state.instances.get(&instance_key),
        ) else {
            return false;
        };
        let active = instance
            .active
            .iter()
            .filter(|(eik, id)| {
                join_bookkeeping::source_is_live(
                    join_bookkeeping::SourceClass::ActiveElement,
                    true,
                    self.scope_of(instance_key, **eik) == scope,
                    id.as_str() == join,
                )
            })
            .map(|(_, id)| id.as_str());
        let in_transit = pending.iter().filter_map(|step| {
            let (class, key, element_id, step_scope) = match step {
                Step::Activate {
                    instance_key: key,
                    element_id,
                    scope: step_scope,
                    via: Some(_),
                } => (
                    join_bookkeeping::SourceClass::FlowActivation,
                    *key,
                    element_id,
                    *step_scope,
                ),
                // A gateway-triggered catch (#2004) is in transit too: its
                // gateway has already completed, so it is the only live path
                // source.
                Step::ActivateTriggeredCatch {
                    instance_key: key,
                    element_id,
                    scope: step_scope,
                    ..
                } => (
                    join_bookkeeping::SourceClass::TriggeredCatch,
                    *key,
                    element_id,
                    *step_scope,
                ),
                _ => return None,
            };
            join_bookkeeping::source_is_live(
                class,
                key == instance_key,
                step_scope == scope,
                element_id == join,
            )
            .then_some(element_id.as_str())
        });
        // Fast path: no live or in-transit source means nothing can still
        // reach the join, so skip building the dense graph.
        let mut sources = active.chain(in_transit).peekable();
        if sources.peek().is_none() {
            return false;
        }
        let Some(graph) = JoinGraph::collect(process, join, taken) else {
            return false;
        };
        let resolved: Vec<Option<usize>> = sources.map(|source| graph.index_of(source)).collect();
        let live = join_bookkeeping::live_indices(&resolved);
        join_guard::has_active_path(&graph.succ, &live, graph.join, &graph.taken)
    }

    /// A join fires: [`Event::ParallelJoinFired`] consumes one token per incoming
    /// flow from `arrivals` (the join's per-flow tokens as they stand once the
    /// firing arrival is counted) and keeps the surplus, Zeebe's "Tetris
    /// principle". A surplus is still a live token, so it reopens the join on a
    /// fresh element instance, which keeps the instance alive. Shared by
    /// parallel and inclusive joins (#1233, #1237).
    pub(super) fn fire_join(
        &mut self,
        instance_key: Key,
        element_id: &str,
        scope: Key,
        mut arrivals: state::FlowArrivals,
        events: &mut Vec<Event>,
    ) {
        events.push(Event::ParallelJoinFired {
            instance_key,
            element_id: element_id.to_string(),
            scope: Some(scope),
        });
        arrivals.consume_one_each();
        if !arrivals.is_empty() {
            self.open_join(instance_key, element_id, scope, events);
        }
    }

    /// The per-flow tokens currently waiting on `element_id`'s open join in
    /// flow-scope instance `scope`.
    pub(crate) fn join_arrivals(
        &self,
        instance_key: Key,
        scope: Key,
        element_id: &str,
    ) -> state::FlowArrivals {
        self.state
            .instances
            .get(&instance_key)
            .and_then(|i| {
                i.join_flow_arrivals
                    .get(&state::JoinKey::new(scope, element_id))
            })
            .cloned()
            .unwrap_or_default()
    }

    /// Whether `element_instance_key` is a parked join: one holding waiting
    /// tokens that has not activated ([`state::ProcessInstance::parked_joins`]).
    pub(crate) fn is_parked_join(&self, instance_key: Key, element_instance_key: Key) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.parked_joins.contains(&element_instance_key))
    }

    /// Open a join (parallel or inclusive) on a token that did not make it
    /// ready: a fresh key, **parked** in `scope`, that holds the waiting tokens
    /// without activating (#1244). Returns its key.
    pub(super) fn open_join(
        &mut self,
        instance_key: Key,
        element_id: &str,
        scope: Key,
        events: &mut Vec<Event>,
    ) -> Key {
        let eik = self.mint_key();
        events.push(Event::ParallelJoinOpened {
            instance_key,
            element_instance_key: eik,
            element_id: element_id.to_string(),
            scope: Some(scope),
        });
        eik
    }

    /// After a command settles, any active instance with no remaining tokens has
    /// completed. Returns any follow-up steps that must run because of a
    /// completion — currently the [`Step::CompleteCallActivity`] that releases a
    /// parent's parked call-activity token when its spawned child finishes.
    pub(super) fn complete_finished_instances(&mut self, log: &mut Vec<Event>) -> Vec<Step> {
        let touched: BTreeSet<Key> = log[self.sweep_from..]
            .iter()
            .filter_map(|e| e.instance_key())
            .collect();
        let mut finished: Vec<Key> = touched
            .into_iter()
            .filter(|k| {
                self.state
                    .instances
                    .get(k)
                    .map(|i| i.state == ProcessInstanceState::Active && i.active.is_empty())
                    .unwrap_or(false)
            })
            .collect();
        // Deterministic completion order (a set iteration is unordered).
        finished.sort_unstable();

        let mut followups = Vec::new();
        for instance_key in finished {
            if let Some(step) = self.finish_instance(instance_key, log) {
                followups.push(step);
            }
        }
        followups
    }

    /// Completes the drained `instance_key`: disarms its process-level event
    /// sub-process triggers and emits `ProcessInstanceCompleted`. Returns the
    /// step that releases a calling parent, if any. The single completion path
    /// shared by the post-command sweep and the stranded-completion net
    /// (#2165).
    pub(super) fn finish_instance(
        &mut self,
        instance_key: Key,
        log: &mut Vec<Event>,
    ) -> Option<Step> {
        // A completing call-activity child releases its parent's parked token.
        // Captured before `ProcessInstanceCompleted` drops the child's
        // variables so the call activity's output mappings still see them.
        let step = self.call_activity_completion_step(instance_key);
        self.injected_backlog_scan();
        // #2118: retain the child's output durably until the parent consumes
        // it, so a release lost after the completion is replayed with it.
        let retained = self.call_release_retained_event(instance_key);
        // The process scope completes: disarm its event sub-process
        // start-event triggers (#1555).
        for event in self.disarm_event_subprocess_events(instance_key, 0) {
            self.emit(log, event);
        }
        if let Some(event) = retained {
            self.emit(log, event);
        }
        self.emit(log, Event::ProcessInstanceCompleted { instance_key });
        step
    }

    /// the current command that leaves its parent's call-activity token behind
    /// (Zeebe parity: cancelling the parent cancels the child), transitively down
    /// the parent-child tree. Called after the command drains, so it sees every
    /// terminal instance record the command produced. Two events seed the sweep:
    ///
    /// * `ProcessInstanceTerminated` — a direct `CancelInstance`, a scope
    ///   interruption, or a cascaded parent cancel.
    /// * `ProcessInstanceCompleted` — normally a completion has no live children
    ///   (an instance only completes with an empty `active` map, so no
    ///   call-activity token is parked), making the scan a no-op; the exception
    ///   is a **top-level terminate end event** (#1085), which completes the
    ///   instance while its sibling call-activity children are still live and
    ///   must be terminated here.
    ///
    /// Only `log[from..]` seeds the sweep (`0` for the whole command).
    pub(super) fn cascade_cancel_children(&mut self, log: &mut Vec<Event>, from: usize) {
        let mut ended: BTreeSet<Key> = log[from..]
            .iter()
            .filter_map(|e| match e {
                Event::ProcessInstanceTerminated { instance_key }
                | Event::ProcessInstanceCompleted { instance_key } => Some(*instance_key),
                _ => None,
            })
            .collect();
        // Only an instance whose definition contains a call activity can own a
        // child, so prune the rest before the index lookup (r4642363545). An instance
        // no longer resident (unknown definition) is kept — fail safe.
        ended.retain(|k| self.may_own_call_activity_child(*k));
        if ended.is_empty() {
            return;
        }
        // Walk the parent -> children index (#1827) one generation at a time:
        // each round looks up only the instances that ended in the previous
        // one, so the cascade costs O(children) instead of a scan of every
        // resident instance on every command that ends an instance.
        let mut frontier = ended;
        loop {
            let mut children: Vec<Key> = frontier
                .iter()
                .filter_map(|parent| self.state.children_by_parent.get(parent))
                .flatten()
                .copied()
                .filter(|child| {
                    #[cfg(test)]
                    self.cascade_scan_count
                        .set(self.cascade_scan_count.get() + 1);
                    self.count_entries_examined(1);
                    // The index is a superset of the live links; the instance
                    // itself is authoritative. A cascade cancel is not
                    // interruptible, so it must also sweep children already
                    // mid-drain (`Terminating`, e.g. a child whose own cancel
                    // deferred on a user-task canceling listener) — otherwise
                    // the parent's termination orphans them.
                    // `discard_and_terminate_instance` force-completes that
                    // deferred drain — and children an operator `Suspended`:
                    // suspension pauses progress, it does not detach the child
                    // from its ending parent.
                    self.state.instances.get(child).is_some_and(|i| {
                        matches!(
                            i.state,
                            ProcessInstanceState::Active
                                | ProcessInstanceState::Terminating
                                | ProcessInstanceState::Suspended
                        ) && i
                            .parent_process_instance_key
                            .is_some_and(|p| frontier.contains(&p))
                    })
                })
                .collect();
            if children.is_empty() {
                break;
            }
            children.sort_unstable();
            children.dedup();
            let mut next = BTreeSet::new();
            for child in children {
                self.discard_and_terminate_instance(log, child);
                if self.may_own_call_activity_child(child) {
                    next.insert(child);
                }
            }
            frontier = next;
        }
    }

    /// Immediately discards every token of `instance_key` (its in-play jobs,
    /// armed timers, open subscriptions and user tasks) and terminates it. This
    /// is the forced-cancel path used to cascade a parent cancellation to a
    /// call-activity child — unlike [`crate::Command::CancelInstance`] it never defers on
    /// user-task `canceling` listeners (a cascade cancel is not interruptible).
    pub(super) fn discard_and_terminate_instance(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
    ) {
        for event in self.discard_instance_events(instance_key) {
            self.emit(log, event);
        }
    }

    /// The events that discard and terminate a whole process instance: the
    /// cancellations of every in-play job, armed timer, open message/signal/
    /// conditional subscription and created user task on the instance, followed
    /// by `ProcessInstanceTerminated` (whose reducer clears the remaining active
    /// tokens and scopes). Returns the events (does not emit) so it composes
    /// inside an emit-driven command tail ([`Engine::discard_and_terminate_instance`]).
    pub(super) fn discard_instance_events(&self, instance_key: Key) -> Vec<Event> {
        self.discard_instance_events_with(instance_key, None)
    }

    /// [`Self::discard_instance_events`] sourcing the callee's resources from a
    /// shared per-teardown index when available (#1767).
    pub(crate) fn discard_instance_events_with(
        &self,
        instance_key: Key,
        teardown_idx: Option<&boundary::TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let mut cancels = self.discard_instance_token_events_with(instance_key, teardown_idx);
        cancels.push(Event::ProcessInstanceTerminated { instance_key });
        cancels
    }

    /// The cancellations of every in-play token of `instance_key` — its created/
    /// activated/failed jobs, armed timers, open message/signal/conditional
    /// subscriptions and created user tasks — **without** the terminal instance
    /// record. The caller appends the terminal event: `ProcessInstanceTerminated`
    /// for a cancel/cascade teardown ([`Engine::discard_instance_events`]), or
    /// `ProcessInstanceCompleted` for a top-level terminate end event (Zeebe
    /// parity: the terminate end kills every inner token yet the process instance
    /// itself ends COMPLETED — see [`Engine::complete_terminate_end`]). Returns the events
    /// (does not emit) so it composes inside a decide-only `process_step` result.
    pub(super) fn discard_instance_token_events(&self, instance_key: Key) -> Vec<Event> {
        self.discard_instance_token_events_with(instance_key, None)
    }

    /// [`Self::discard_instance_token_events`] reading the instance's live
    /// resources from a per-teardown [`boundary::TeardownIndex`] when it indexed
    /// `instance_key` as a callee (#1767), else from one scan of each map.
    pub(super) fn discard_instance_token_events_with(
        &self,
        instance_key: Key,
        teardown_idx: Option<&boundary::TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let scanned;
        let res = match teardown_idx.and_then(|i| i.callee_resources.get(&instance_key)) {
            Some(r) => r,
            None => {
                scanned = self.instance_resources(instance_key);
                &scanned
            }
        };
        use boundary::{
            conditional_cancel_event, job_cancel_event, signal_cancel_event, timer_cancel_event,
            user_task_cancel_event,
        };
        let mut cancels: Vec<Event> = Vec::new();

        let mut jobs = res.jobs.clone();
        jobs.sort_unstable_by_key(|j| j.key);
        cancels.extend(
            jobs.iter()
                .map(|j| job_cancel_event(j, instance_key, self.now)),
        );

        let mut timers = res.timers.clone();
        timers.sort_unstable_by_key(|t| t.key);
        cancels.extend(timers.iter().map(|t| timer_cancel_event(t, instance_key)));

        let mut subs = res.message_subscriptions.clone();
        subs.sort_unstable_by_key(|s| s.key);
        cancels.extend(subs.iter().map(|s| Self::disarm_subscription_event(s)));

        let mut sig_subs = res.signal_subscriptions.clone();
        sig_subs.sort_unstable_by_key(|s| s.key);
        cancels.extend(
            sig_subs
                .iter()
                .map(|s| signal_cancel_event(s, instance_key)),
        );

        let mut cond_subs = res.conditional_subscriptions.clone();
        cond_subs.sort_unstable_by_key(|s| s.key);
        cancels.extend(
            cond_subs
                .iter()
                .map(|s| conditional_cancel_event(s, instance_key)),
        );

        let mut user_tasks = res.user_tasks.clone();
        user_tasks.sort_unstable_by_key(|t| t.key);
        cancels.extend(
            user_tasks
                .iter()
                .map(|t| user_task_cancel_event(t, instance_key, self.now)),
        );

        cancels
    }

    pub(super) fn process_of_instance(
        &self,
        instance_key: Key,
    ) -> Option<&crate::model::ProcessDefinition> {
        let instance = self.state.instances.get(&instance_key)?;
        self.state.definition_for(instance).map(|p| &p.definition)
    }

    pub(super) fn element_kind(&self, instance_key: Key, element_id: &str) -> Option<ElementKind> {
        self.process_of_instance(instance_key)?
            .element(element_id)
            .map(|e| e.kind.clone())
    }

    /// Whether the process instance owning `instance_key` is currently
    /// suspended, or terminating under a chunked cancel (#2578). Such an
    /// instance makes no progress: its jobs are not
    /// activatable and its timers/other triggers do not fire (Camunda parity).
    pub(super) fn instance_is_halted(&self, instance_key: Key) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.state == ProcessInstanceState::Suspended)
            // #2578: an instance mid-way through a chunked cancel is
            // terminating; it makes no progress either (no timer fires, no job
            // activates, no message or signal correlates) while the
            // remaining chunks cancel what is left.
            || self.cancel_is_pending(instance_key)
    }

    /// Validates a `CompleteJob`'s optional business-id assignment against
    /// the job's process instance (Camunda 8.10). Returns the id to assign, or
    /// `None` when there is nothing to do (no id, or the identical id is
    /// already assigned — an idempotent no-op per the REST contract).
    pub(super) fn validate_business_id_assignment(
        &self,
        instance_key: Key,
        business_id: Option<String>,
    ) -> Result<Option<String>, EngineError> {
        let Some(business_id) = business_id else {
            return Ok(None);
        };
        let instance = self
            .state
            .instances
            .get(&instance_key)
            .ok_or(EngineError::InstanceNotFound { instance_key })?;
        if instance.parent_process_instance_key.is_some() {
            return Err(EngineError::BusinessIdOnChildInstance { instance_key });
        }
        check_business_id(Some(&business_id))?;
        match instance.business_id.as_deref() {
            Some(existing) if existing == business_id => Ok(None),
            Some(_) => Err(EngineError::BusinessIdAlreadyAssigned { instance_key }),
            None => Ok(Some(business_id)),
        }
    }
}

/// The dense, index-based view of a process graph the pure join guard
/// ([`join_guard`]) decides over: the impure *collector* half of the guard.
///
/// Nodes are the process's elements in id order. `succ[n]` holds, for element
/// `n`, its outgoing sequence flows (each with its own flow index into
/// `taken`) and an edge to every boundary event attached to it; a link throw
/// has instead only edges to its same-named catches in the same scope
/// ([`join_guard::NO_FLOW`] for both non-flow edges). `taken[f]` is the number
/// of tokens waiting on flow `f` into the join (`0` for every other flow).
pub(super) struct JoinGraph<'a> {
    pub(super) ids: Vec<&'a str>,
    pub(super) succ: Vec<Vec<(usize, usize)>>,
    pub(super) taken: Vec<u32>,
    pub(super) join: usize,
}

impl<'a> JoinGraph<'a> {
    /// The view of `process` for a guard at `join` with `arrivals` counted;
    /// `None` when `join` is not an element of `process`.
    pub(super) fn collect(
        process: &'a crate::model::ProcessDefinition,
        join: &str,
        arrivals: &state::FlowArrivals,
    ) -> Option<Self> {
        let ids: Vec<&'a str> = process.elements.keys().map(String::as_str).collect();
        let index_of = |id: &str| ids.binary_search(&id).ok();
        let join_index = index_of(join)?;
        let mut succ: Vec<Vec<(usize, usize)>> = vec![Vec::new(); ids.len()];
        let mut taken = Vec::new();
        let mut catches: Vec<(&str, Option<&str>, usize)> = Vec::new();
        for (node, element) in process.elements.values().enumerate() {
            if let ElementKind::LinkIntermediateCatchEvent { link_name } = &element.kind {
                catches.push((link_name.as_str(), element.parent.as_deref(), node));
            }
            if let Some(host) = element.kind.attached_to().and_then(index_of) {
                succ[host].push((node, join_guard::NO_FLOW));
            }
        }
        for (node, element) in process.elements.values().enumerate() {
            if let ElementKind::LinkIntermediateThrowEvent { link_name } = &element.kind {
                // A link throw hands its token to its catches only: no flows,
                // no boundary events.
                succ[node] = catches
                    .iter()
                    .filter(|(name, parent, _)| {
                        *name == link_name.as_str() && *parent == element.parent.as_deref()
                    })
                    .map(|(_, _, catch)| (*catch, join_guard::NO_FLOW))
                    .collect();
                continue;
            }
            let mut flows = Vec::with_capacity(element.outgoing.len());
            for (index, flow) in element.outgoing.iter().enumerate() {
                let Some(target) = index_of(&flow.to) else {
                    continue;
                };
                let into_join = target == join_index;
                let arrived = if into_join {
                    process
                        .incoming_flow(&element.id, index)
                        .map_or(0, |(_, incoming)| arrivals.count(&incoming))
                } else {
                    0
                };
                flows.push((target, taken.len()));
                taken.push(join_bookkeeping::flow_tokens(into_join, arrived));
            }
            // Flows first, then boundary edges (order is irrelevant to the
            // decision).
            flows.append(&mut succ[node]);
            succ[node] = flows;
        }
        Some(Self {
            ids,
            succ,
            taken,
            join: join_index,
        })
    }

    /// The node index of element `id`, if it is one.
    pub(super) fn index_of(&self, id: &str) -> Option<usize> {
        self.ids.binary_search(&id).ok()
    }
}

/// Why a split gateway could not select an outgoing flow (Zeebe
/// `CONDITION_ERROR`): a condition failed to evaluate
/// ([`state::IncidentKind::ExpressionEvaluation`]) or nothing matched and there
/// is no default ([`state::IncidentKind::NoMatchingSequenceFlow`]).
#[derive(Debug)]
pub(super) struct RoutingFailure {
    pub(super) kind: state::IncidentKind,
    pub(super) reason: String,
}

impl RoutingFailure {
    fn condition(gateway: &str, element_id: &str, expression: &str, err: &str) -> Self {
        RoutingFailure {
            kind: state::IncidentKind::ExpressionEvaluation,
            reason: format!(
                "failed to evaluate condition '{expression}' at {gateway} gateway \
                 '{element_id}': {err}"
            ),
        }
    }

    fn no_match(gateway: &str, element_id: &str) -> Self {
        RoutingFailure {
            kind: state::IncidentKind::NoMatchingSequenceFlow,
            reason: format!(
                "no matching outgoing sequence flow at {gateway} gateway '{element_id}'"
            ),
        }
    }
}

/// Whether `events` open a `start` execution-listener chain (ADR 0037) on the
/// element instance `eik`: an `ExecutionListenerJobCreated { event_type: Start }`
/// record — or an incident raised while creating the chain's first listener job
/// (`IoMappingRedrive::ExecutionListenerJob { event_type: Start }`), whose
/// resolution mints that job — means the element stays ACTIVATING behind the
/// chain, so its `ElementActivated` is deferred to the chain's drain (#1429) and
/// the caller must NOT insert it. Matches are restricted to `eik`: an activation
/// can carry OTHER element instances' records (a compensation throw appends its
/// handlers' activations), whose chains must not suppress this marker.
pub(super) fn opens_start_chain(events: &[Event], eik: state::Key) -> bool {
    events.iter().any(|e| match e {
        Event::ExecutionListenerJobCreated {
            element_instance_key,
            event_type: crate::model::ListenerEventType::Start,
            ..
        } => *element_instance_key == eik,
        Event::IncidentRaised {
            element_instance_key,
            redrive:
                Some(state::IoMappingRedrive::ExecutionListenerJob {
                    event_type: crate::model::ListenerEventType::Start,
                    ..
                }),
            ..
        } => *element_instance_key == eik,
        _ => false,
    })
}

/// Zeebe parity for activation-time failures: `onActivate` (input mappings, job
/// expressions) runs BEFORE `transitionToActivated`, so a failure leaves the
/// element in `ACTIVATING`. If `events` raise an [`state::IoMappingRedrive::Activation`]
/// incident on the activating element instance, that incident is re-tagged
/// [`state::IoMappingRedrive::ActivationPending`] (so its resolution emits
/// `ElementActivated` once the re-run succeeds) and `activated` is withheld;
/// otherwise `activated` is inserted at `at`. An
/// [`state::IoMappingRedrive::ActivationBody`] incident (a body-expression
/// failure after the inputs/listeners succeeded, #1398 review) is likewise
/// re-tagged [`state::IoMappingRedrive::ActivationBodyPending`] and withholds
/// `activated` — the body re-run then emits it once it succeeds.
pub(super) fn gate_activated(mut events: Vec<Event>, activated: Event, at: usize) -> Vec<Event> {
    let eik = match &activated {
        Event::ElementActivated {
            element_instance_key,
            ..
        } => *element_instance_key,
        _ => 0,
    };
    let mut parked = false;
    for e in &mut events {
        if let Event::IncidentRaised {
            element_instance_key,
            redrive: Some(redrive),
            ..
        } = e
        {
            if *element_instance_key == eik {
                match redrive {
                    state::IoMappingRedrive::Activation => {
                        *redrive = state::IoMappingRedrive::ActivationPending;
                        parked = true;
                    }
                    state::IoMappingRedrive::ActivationBody => {
                        *redrive = state::IoMappingRedrive::ActivationBodyPending;
                        parked = true;
                    }
                    // Already pending-tagged (the failure site detected the
                    // pre-activation state itself): still withhold `activated`.
                    state::IoMappingRedrive::ActivationPending
                    | state::IoMappingRedrive::ActivationBodyPending => {
                        parked = true;
                    }
                    _ => {}
                }
            }
        }
    }
    if !parked {
        events.insert(at.min(events.len()), activated);
    }
    events
}

/// The gathering half of split-gateway routing (#1983): evaluates every
/// outgoing flow's condition (in execution order) into the dense
/// [`gateway_route::Guard`] view the pure kernel decides over. Returns the
/// guards and each position's evaluation error message (if any).
///
/// Conditions are NOT side-effect free: FEEL's `random number()` / `uuid()`
/// advance the command's shared random stream. So the scan keeps the lazy
/// routing loop's stopping points and returns only the evaluated prefix: it
/// stops after the first condition error, and — when `stop_on_holds`
/// (exclusive routing) — after the first holding condition. Neither kernel's
/// decision depends on guards past those points (a hold / error wins outright),
/// so deciding over the prefix is exact.
pub(super) fn gather_route_guards(
    flows: &[(usize, crate::model::SequenceFlow)],
    variables: &BTreeMap<String, Value>,
    stop_on_holds: bool,
) -> (Vec<gateway_route::Guard>, Vec<Option<String>>) {
    let mut guards = Vec::with_capacity(flows.len());
    let mut errors = Vec::with_capacity(flows.len());
    for (_, flow) in flows {
        let (guard, error) = if flow.is_default {
            (gateway_route::Guard::Default, None)
        } else {
            match &flow.condition {
                None => (gateway_route::Guard::Unconditional, None),
                Some(condition) => match condition.eval(variables) {
                    Ok(true) => (gateway_route::Guard::Holds, None),
                    Ok(false) => (gateway_route::Guard::Fails, None),
                    Err(err) => (gateway_route::Guard::Errors, Some(err.0)),
                },
            }
        };
        let stop = match guard {
            gateway_route::Guard::Errors => true,
            gateway_route::Guard::Holds => stop_on_holds,
            _ => false,
        };
        guards.push(guard);
        errors.push(error);
        if stop {
            break;
        }
    }
    (guards, errors)
}

/// The [`RoutingFailure`] for the condition at kernel position `pos`.
pub(super) fn route_condition_failure(
    gateway: &str,
    element_id: &str,
    flows: &[(usize, crate::model::SequenceFlow)],
    errors: &[Option<String>],
    pos: usize,
) -> RoutingFailure {
    let expression = flows
        .get(pos)
        .and_then(|(_, f)| f.condition.as_ref())
        .map(|c| c.expression.as_str())
        .unwrap_or_default();
    let err = errors.get(pos).cloned().flatten().unwrap_or_default();
    RoutingFailure::condition(gateway, element_id, expression, &err)
}
