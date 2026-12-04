//! Incidents: io-mapping, routing and expression incidents, orphan quarantine (variables lost) and instance incident resolution.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use super::{expression, Engine, RoutingFailure};
use crate::event::Event;
use crate::state::{self, Key, ProcessInstanceState};

impl Engine {
    /// Builds an `IO_MAPPING_ERROR` [`Event::IncidentRaised`] for a
    /// `zeebe:ioMapping` (input **or** output) whose source expression failed to
    /// evaluate (#939 / #946). A single taxonomy ([`state::IncidentKind::IoMapping`],
    /// REST `IO_MAPPING_ERROR`) covers every ioMapping failure on every element
    /// type — the element parks on the incident and the recovery is chosen by the
    /// `redrive` **phase**, not the incident kind (Zeebe parity: ioMapping
    /// failures re-drive uniformly by lifecycle phase in
    /// `BpmnVariableMappingBehavior`). The caller passes the
    /// [`state::IoMappingRedrive`] describing the lifecycle phase to replay when
    /// the incident is resolved.
    pub(super) fn io_mapping_incident(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        failure: IoMappingFailure,
        redrive: state::IoMappingRedrive,
    ) -> Event {
        Event::IncidentRaised {
            incident_key: self.mint_key(),
            instance_key,
            element_instance_key,
            element_id,
            kind: state::IncidentKind::IoMapping,
            redrive: Some(redrive),
            reason: failure.reason,
            job_key: None,
            created_at: self.now,
        }
    }

    /// Builds the incident for an expression [`expression::Failure`] (Zeebe
    /// `BpmnIncidentBehavior.createIncident(failure, context)`): the failure's
    /// error type selects the incident kind, its message is the reason.
    /// The single construction site for a gateway routing incident (Zeebe
    /// `CONDITION_ERROR`): every exclusive/inclusive selection failure — at
    /// activation, completion, or after an `end` listener chain — raises it
    /// through here, so kind and reason cannot drift between paths.
    pub(super) fn routing_incident(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        failure: RoutingFailure,
        redrive: Option<state::IoMappingRedrive>,
    ) -> Event {
        Event::IncidentRaised {
            incident_key: self.mint_key(),
            instance_key,
            element_instance_key,
            element_id,
            kind: failure.kind,
            redrive,
            reason: failure.reason,
            job_key: None,
            created_at: self.now,
        }
    }

    pub(super) fn expression_incident(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        failure: expression::Failure,
        redrive: Option<state::IoMappingRedrive>,
    ) -> Event {
        Event::IncidentRaised {
            incident_key: self.mint_key(),
            instance_key,
            element_instance_key,
            element_id,
            kind: failure.error_type.incident_kind(),
            redrive,
            reason: failure.message,
            job_key: None,
            created_at: self.now,
        }
    }

    /// Charges one element activation of `instance_key` to the per-drain
    /// budget (#2301) through the pure [`super::step_budget::admit`] kernel.
    pub(super) fn charge_activation(&mut self, instance_key: Key) -> super::step_budget::Admission {
        let root = match self.budget_scope {
            super::step_budget::BudgetScope::CallTree => self.budget_root(instance_key),
            super::step_budget::BudgetScope::Instance => instance_key,
        };
        let used = self.activations_this_run.entry(root).or_insert(0);
        let (admission, next) = super::step_budget::admit(*used, self.activation_budget);
        *used = next;
        admission
    }

    /// The top-level ancestor of `instance_key`'s call tree (#2370): the whole
    /// tree shares one activation budget per drain, so a process forking into
    /// several calls to itself cannot grow exponentially within one command
    /// while each child stays within its own budget. Cached per drain; the walk
    /// is bounded by the number of instances (a cycle in parent links cannot
    /// loop forever).
    fn budget_root(&mut self, instance_key: Key) -> Key {
        if let Some(root) = self.budget_roots.get(&instance_key) {
            return *root;
        }
        let mut root = instance_key;
        let mut hops = self.state.instances.len();
        while hops > 0 {
            if let Some(cached) = self.budget_roots.get(&root) {
                root = *cached;
                break;
            }
            match self
                .state
                .instances
                .get(&root)
                .and_then(|i| i.parent_process_instance_key)
            {
                Some(parent) => root = parent,
                None => break,
            }
            hops -= 1;
        }
        self.budget_roots.insert(instance_key, root);
        root
    }

    /// The `STEP_BUDGET_EXCEEDED` incident (#2301) parking an activation the
    /// per-command budget refused, with an activation redrive (re-tagged
    /// `ActivationPending` by `gate_activated`, so the element rests in
    /// `ACTIVATING` until resolution re-runs it).
    pub(super) fn step_budget_incident(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    ) -> Event {
        Event::IncidentRaised {
            incident_key: self.mint_key(),
            instance_key,
            element_instance_key,
            reason: format!(
                "Process instance exceeded {} element activations in one command at '{element_id}' \
                 (a cycle without a wait state?). Resolve the incident to continue.",
                self.activation_budget
            ),
            element_id,
            kind: state::IncidentKind::StepBudgetExceeded,
            redrive: Some(state::IoMappingRedrive::Activation),
            job_key: None,
            created_at: self.now,
        }
    }

    /// Process a [`crate::Command::QuarantineOffheapOrphan`] (#1384): raise a durable,
    /// replicated [`state::IncidentKind::VariablesLost`] incident on an instance
    /// whose off-heap variable payload the host's storage layer found definitively
    /// absent (a readable store with no row). The incident parks on the instance
    /// root (`element_instance_key == instance_key`, `element_id == process_id`):
    /// the loss is instance-scoped, not tied to any single token, and the instance
    /// is not operator-resolvable into a retry (the data is gone), so the incident
    /// carries no `redrive` and no `job_key`.
    ///
    /// **Idempotent** (at-least-once safe across a leader retry / replay): a
    /// second application for an instance that already carries an active
    /// `VariablesLost` incident is a no-op, and an unknown or terminal instance
    /// (the orphan may have been cancelled between the quarantine note and this
    /// command landing) is a no-op too. Emits nothing in either case.
    pub(super) fn process_quarantine_offheap_orphan(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
    ) {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return;
        };
        // Live states only (`Active` or `Suspended`): a suspended instance is
        // resumable and retains all its runtime state, so its lost payload must
        // still surface as an incident — boot reconciliation clears the orphan's
        // spilled flag when it quarantines, making the loss undetectable after a
        // resume if it is skipped here. Terminal states are a no-op (the orphan
        // may have been cancelled between the quarantine note and this command).
        if !matches!(
            instance.state,
            ProcessInstanceState::Active | ProcessInstanceState::Suspended
        ) {
            return;
        }
        let already_raised = instance.incidents.iter().any(|k| {
            self.state.incidents.get(k).is_some_and(|i| {
                i.state == state::IncidentState::Active
                    && i.kind == state::IncidentKind::VariablesLost
            })
        });
        if already_raised {
            return;
        }
        let element_id = instance.process_id.clone();
        self.emit_variables_lost(
            log,
            instance_key,
            element_id,
            RESIDENT_ORPHAN_REASON.to_string(),
        );
    }

    /// Emits the single instance-root `VariablesLost` incident every orphan
    /// quarantine form shares (#1384/#1481/#1447): one canonical shape, so the
    /// local and replicated forms cannot drift.
    pub(super) fn emit_variables_lost(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        element_id: String,
        reason: String,
    ) -> Key {
        let incident_key = self.mint_key();
        self.emit(
            log,
            Event::IncidentRaised {
                incident_key,
                instance_key,
                element_instance_key: instance_key,
                element_id,
                kind: state::IncidentKind::VariablesLost,
                redrive: None,
                reason,
                job_key: None,
                created_at: self.now,
            },
        );
        incident_key
    }

    /// Whether an active `VariablesLost` incident already names `instance_key`
    /// in this engine's state.
    ///
    /// The quarantine idempotency guard must be **replica-identical** (#1574
    /// review), so it reads the replicated dedup tombstone
    /// ([`crate::state::State::variables_lost_quarantined`]) first: that set is recorded by the
    /// quarantine's own event and is independent of instance residency and
    /// terminal eviction, whereas the `VariablesLost` *incident record* leaves
    /// hot state when its instance cold-spills and is dropped on eviction — a
    /// guard reading only `incidents` would go blind on exactly the replica that
    /// tiered and mint a duplicate incident there. The tombstone is the
    /// authoritative answer; the incident scan below is the legacy fallback for
    /// an incident journaled before the tombstone event existed (a pre-#1574
    /// journal mid-replay) and for the resident fast path.
    pub fn has_active_variables_lost(&self, instance_key: Key) -> bool {
        if self
            .state
            .variables_lost_quarantined
            .contains_key(&instance_key)
        {
            return true;
        }
        self.state.incidents.values().any(|i| {
            i.instance_key == instance_key
                && i.state == state::IncidentState::Active
                && i.kind == state::IncidentKind::VariablesLost
        })
    }

    /// Resolves, from THIS (proposing leader's) state, the stamp a replicated
    /// [`crate::Command::QuarantineOffheapOrphan`] carries (#1447) — every replica then
    /// applies the identical incident. `None` means nothing should be proposed:
    /// the leader already holds an active `VariablesLost` incident for the
    /// instance, or holds it resident in a terminal state (the loss no longer
    /// matters to any live work). Pure read.
    pub fn orphan_incident_stamp(
        &self,
        instance_key: Key,
        kind: crate::command::OrphanKind,
    ) -> Option<crate::command::OrphanIncidentStamp> {
        if self.has_active_variables_lost(instance_key) {
            return None;
        }
        let element_id = match self.state.instances.get(&instance_key) {
            Some(instance)
                if !matches!(
                    instance.state,
                    ProcessInstanceState::Active | ProcessInstanceState::Suspended
                ) =>
            {
                return None;
            }
            Some(instance) => instance.process_id.clone(),
            None => String::new(),
        };
        let reason = match kind {
            crate::command::OrphanKind::Resident => RESIDENT_ORPHAN_REASON,
            crate::command::OrphanKind::Cold => COLD_ORPHAN_REASON,
        };
        Some(crate::command::OrphanIncidentStamp {
            kind,
            element_id,
            reason: reason.to_string(),
            terminal_epoch: self.state.terminal_epoch,
            // The target's own terminal epoch at stamp time, read from the
            // resident record OR the replicated terminal ring (a leader that
            // already evicted its terminal shell still proves the target's
            // terminal epoch from the ring). `0` while the target is live (a
            // resident terminal instance returns `None` above) or so old the
            // ring has wrapped past it. The cold apply path reads it to detect
            // the target terminating after the stamp.
            target_terminated_epoch: self.state.terminated_epoch_of(instance_key).unwrap_or(0),
            // The loss-episode id (#1587): the allocator's next key at stamp
            // time. Two stamped copies of one episode agree, and a delayed
            // duplicate of a resolved episode (whose tombstone lifted) is a
            // deterministic no-op. The allocator can advance between this stamp
            // and the proposal's commitment (unrelated key-minting work), so
            // the apply gate treats a position mismatch as a SUPERSEDED stamp —
            // re-stamped and re-proposed via `Event::OrphanStampSuperseded` —
            // never as authority to drop a still-pending report (#1587 review).
            episode: self.peek_next_key(),
        })
    }

    /// Process a [`crate::Command::QuarantineColdOrphan`] (#1481): record a durable
    /// `VariablesLost` incident for a cold (non-resident) instance whose cold row
    /// is definitively lost. A resident instance defers to
    /// [`process_quarantine_offheap_orphan`](Self::process_quarantine_offheap_orphan).
    /// Idempotent: an active `VariablesLost` incident already naming the
    /// instance makes this a no-op.
    pub(super) fn process_quarantine_cold_orphan(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
    ) {
        if self.state.instances.contains_key(&instance_key) {
            self.process_quarantine_offheap_orphan(log, instance_key);
            return;
        }
        if self.has_active_variables_lost(instance_key) {
            return;
        }
        self.emit_variables_lost(
            log,
            instance_key,
            String::new(),
            COLD_ORPHAN_REASON.to_string(),
        );
    }

    /// `IncidentResolved` events for every incident still `Active` anywhere on
    /// `instance_key` (deterministic by incident key). Used by the top-level
    /// terminate end event, which completes the instance via
    /// `ProcessInstanceCompleted` — whose reducer, unlike `ProcessInstanceTerminated`,
    /// deliberately leaves incident records untouched — so the terminate end must
    /// close its own open incidents. The caller emits these **after** the token
    /// cancellations ([`Engine::discard_instance_token_events`]) so a failed job's
    /// `JobCanceled` precedes its `IncidentResolved`; the reducer's job-resurrection
    /// guard then leaves the cancelled job terminal. Returns the events (does not
    /// emit) so it composes inside a decide-only `process_step` result.
    pub(super) fn resolve_instance_incidents(&self, instance_key: Key) -> Vec<Event> {
        // Use the instance's own `incidents` index (keys of its currently active
        // incidents) rather than scanning the global `state.incidents` map — that
        // scan is O(total incidents) and grows with unrelated concurrent
        // instances. The index is kept to only open incidents by the reducer, so
        // the `Active` filter below is belt-and-braces; the sort keeps the
        // `IncidentResolved` order deterministic regardless of index order.
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Vec::new();
        };
        let mut incidents: Vec<&state::Incident> = instance
            .incidents
            .iter()
            .filter_map(|k| self.state.incidents.get(k))
            .filter(|i| i.state == state::IncidentState::Active)
            .collect();
        incidents.sort_unstable_by_key(|i| i.key);
        incidents
            .into_iter()
            .map(|i| Event::IncidentResolved {
                incident_key: i.key,
                instance_key,
                job_key: i.job_key,
                resolved_at: self.now,
                operation_reference: None,
            })
            .collect()
    }
}

/// A `zeebe:ioMapping` source expression that failed to evaluate. Carries a
/// human-readable `reason` for the `IO_MAPPING_ERROR` incident the caller raises
/// (#939); the `reason` text embeds the failing mapping's `source` expression and
/// `target`. Discrimination of an *expected* body-level per-child-binding failure
/// (`loopCounter` / the configured `inputElement`, absent at the body level) from
/// a *genuine* failure is done inside [`Engine::eval_io_mappings_tolerating`] by
/// re-checking the mapping's referenced variables — not by the caller reading a
/// field off this struct (#946).
pub(crate) struct IoMappingFailure {
    pub(crate) reason: String,
}

/// `reason` of a resident off-heap orphan's `VariablesLost` incident (#1384).
pub(super) const RESIDENT_ORPHAN_REASON: &str = "variables lost: spill row missing";

/// `reason` of a cold off-heap orphan's `VariablesLost` incident (#1481).
pub(super) const COLD_ORPHAN_REASON: &str =
    "variables lost: cold instance row missing from the spill \
                                  store; the whole instance is unrecoverable";
