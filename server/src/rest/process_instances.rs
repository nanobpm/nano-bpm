//! Process instance REST handlers: create (with its placement, Raft and
//! forwarding steps), get, cancel, delete, suspend, resume, migrate and modify,
//! the wait state statistics, the call hierarchy and the batch operations over
//! process instances, with their area-only helpers. Moved verbatim out of
//! `main.rs` (#4169, ADR 0064); the only change is `pub(crate)` on items that
//! `main.rs`, the generated `stub_impls` or tests outside this module use. The
//! searches of this area live in `search/process.rs` and
//! `search/element_instances.rs`.

use crate::*;

/// Surface-independent outcome of [`ServerImpl::migrate_instance_core`].
pub(crate) enum MigrateInstanceOutcome {
    /// The instance was migrated onto the target process definition.
    Migrated,
    /// The migration request is invalid — a mapping references an unknown
    /// element or duplicates a source (400).
    BadRequest(String),
    /// No active process instance, or no target process definition, with the
    /// given key exists (404).
    NotFound(String),
    /// The migration is rejected by the engine — an active element is unmapped,
    /// a mapped element changes type, or the instance uses a construct not yet
    /// supported by migration (409).
    Conflict(String),
    /// A transient, retryable Raft condition (handoff pause / leader
    /// transition) rejected the write (503).
    Unavailable(String),
    /// An unexpected engine/peer error occurred (500).
    /// The caller is not authorized for the command (403, #2828): kept
    /// distinct so no adapter collapses an authorization denial into a 500.
    Forbidden(String),
    Internal(String),
}

/// Surface-independent outcome of [`ServerImpl::modify_instance_core`].
#[derive(Debug)]
pub(crate) enum ModifyInstanceOutcome {
    /// Every instruction was applied atomically.
    Modified,
    /// An instruction is invalid or not yet supported by the engine (400,
    /// Zeebe `INVALID_ARGUMENT`); carries the engine's message.
    BadRequest(String),
    /// No process instance with the given key exists (404).
    NotFound(String),
    /// The instance exists but is not active, e.g. suspended (409, Zeebe
    /// `INVALID_STATE`).
    Conflict(String),
    /// A transient, retryable Raft condition (handoff pause / leader
    /// transition) rejected the write (503).
    Unavailable(String),
    /// An unexpected engine/peer error occurred (500).
    /// The caller is not authorized for the command (403, #2828): kept
    /// distinct so no adapter collapses an authorization denial into a 500.
    Forbidden(String),
    Internal(String),
}

impl ModifyInstanceOutcome {
    /// Maps the shared `(status, detail)` rejection shape (local apply or peer
    /// `CommandResult`) onto the outcome, so the status mapping lives in one
    /// place for both the local and the leader-forwarded path.
    pub(crate) fn from_status(status: u16, detail: String) -> Self {
        match status {
            400 => Self::BadRequest(detail),
            404 => Self::NotFound(detail),
            409 => Self::Conflict(detail),
            503 => Self::Unavailable(detail),
            403 => Self::Forbidden(detail),
            _ => Self::Internal(detail),
        }
    }
}

/// Parses an element-instance key carried in a modification instruction.
/// A malformed key is invalid input (400).
fn parse_modification_key(field: &str, raw: &str) -> Result<u64, String> {
    raw.parse::<u64>()
        .map_err(|_| format!("{field} '{raw}' is not a valid key."))
}

/// Carries REST variable instructions into the engine verbatim, in request
/// order: an absent or empty `scopeId` maps to `None` (the process root
/// scope), any other `scopeId` is passed through untouched. The engine
/// resolves the root-scope aliases (absent / empty / the process id) and
/// applies the instructions in order, so a later instruction overwrites an
/// earlier one whichever alias it uses — merging the root-scoped entries into
/// one map here would reverse that precedence.
fn variable_instructions_from_rest(
    instructions: Option<&Vec<models::ModifyProcessInstanceVariableInstruction>>,
) -> Vec<nanobpmn_engine_core::VariableInstruction> {
    instructions
        .into_iter()
        .flatten()
        .map(|vi| nanobpmn_engine_core::VariableInstruction {
            variables: from_object_map(&vi.variables),
            scope_id: vi.scope_id.clone().filter(|s| !s.is_empty()),
        })
        .collect()
}

/// Maps the full `ProcessInstanceModificationInstruction` request
/// (spec/process-instances.yaml) onto the engine's `Command::ModifyInstance`
/// fields: activate instructions (variable instructions verbatim, in request
/// order; `ancestorElementInstanceKey` with `-1` = none), terminate by key and
/// by id, and move instructions. Fields the engine does not yet act on are
/// passed through faithfully so the engine — not this mapper — rejects them
/// (400 with the engine's message). Only a malformed key is rejected here
/// (400).
pub(crate) fn modify_instructions_from_rest(
    body: &models::ProcessInstanceModificationInstruction,
) -> Result<falcon::ModifyInstanceInstructions, String> {
    use nanobpmn_engine_core::{
        ActivateElementInstruction, AncestorScopeInstruction, MoveInstruction, MoveSource,
    };

    let mut out = falcon::ModifyInstanceInstructions::default();

    for a in body.activate_instructions.iter().flatten() {
        let ancestor_element_instance_key = match a.ancestor_element_instance_key.as_ref() {
            None => None,
            Some(k) if k.0 == "-1" => None,
            Some(k) => Some(parse_modification_key("ancestorElementInstanceKey", &k.0)?),
        };
        out.activate_instructions.push(ActivateElementInstruction {
            element_id: a.element_id.clone(),
            variables: std::collections::BTreeMap::new(),
            ancestor_element_instance_key,
            variable_instructions: variable_instructions_from_rest(
                a.variable_instructions.as_ref(),
            ),
        });
    }

    for t in body.terminate_instructions.iter().flatten() {
        match t {
            models::ProcessInstanceModificationTerminateInstruction::ProcessInstanceModificationTerminateByKeyInstruction(k) => {
                out.terminate_instructions.push(parse_modification_key(
                    "elementInstanceKey",
                    &k.element_instance_key.0,
                )?);
            }
            models::ProcessInstanceModificationTerminateInstruction::ProcessInstanceModificationTerminateByIdInstruction(i) => {
                out.terminate_element_ids.push(i.element_id.clone());
            }
        }
    }

    for m in body.move_instructions.iter().flatten() {
        let source = match &m.source_element_instruction {
            models::SourceElementInstruction::SourceElementIdInstruction(i) => {
                MoveSource::ById(i.source_element_id.clone())
            }
            models::SourceElementInstruction::SourceElementInstanceKeyInstruction(k) => {
                MoveSource::ByKey(parse_modification_key(
                    "sourceElementInstanceKey",
                    &k.source_element_instance_key.0,
                )?)
            }
        };
        // Spec: the default (absent) ancestor scope resembles a `direct`
        // instruction with key `-1`, i.e. the default find-or-create flow
        // scope resolution (`Direct(0)`) — NOT source-hierarchy inference,
        // which is reserved for an explicit `inferred` instruction (it would
        // silently pick the source's scope where the default rejects an
        // ambiguous target scope).
        let ancestor_scope = match &m.ancestor_scope_instruction {
            None => AncestorScopeInstruction::Direct(0),
            Some(models::AncestorScopeInstruction::DirectAncestorKeyInstruction(d)) => {
                if d.ancestor_element_instance_key.0 == "-1" {
                    AncestorScopeInstruction::Direct(0)
                } else {
                    AncestorScopeInstruction::Direct(parse_modification_key(
                        "ancestorElementInstanceKey",
                        &d.ancestor_element_instance_key.0,
                    )?)
                }
            }
            Some(models::AncestorScopeInstruction::InferredAncestorKeyInstruction(_)) => {
                AncestorScopeInstruction::Inferred
            }
            Some(models::AncestorScopeInstruction::UseSourceParentKeyInstruction(_)) => {
                AncestorScopeInstruction::SourceParent
            }
        };
        // Move instructions carry every variable instruction verbatim (an
        // empty `scopeId` = the process root scope), in request order.
        let variable_instructions =
            variable_instructions_from_rest(m.variable_instructions.as_ref());
        out.move_instructions.push(MoveInstruction {
            source,
            target_element_id: m.target_element_id.clone(),
            ancestor_scope,
            variable_instructions,
        });
    }

    Ok(out)
}

/// Upper bound on a call-hierarchy walk (#3206): a corrupt parent cycle
/// cannot loop forever.
const CALL_HIERARCHY_MAX_DEPTH: usize = 1024;

/// One process instance of a call hierarchy (#3206 review), resolved locally
/// or from its owner.
#[derive(Debug, PartialEq)]
pub(crate) struct CallHierarchyNode {
    pub(crate) key: u64,
    pub(crate) parent: Option<u64>,
    pub(crate) process_definition_key: String,
    pub(crate) process_definition_id: String,
}

/// Maps an owner's `GetByKey { ProcessInstance }` answer to a call-hierarchy
/// hop (#3206 review): 200 decodes the instance, 404 is an unknown instance,
/// anything else (or a malformed body) is an error — never an absent parent.
pub(crate) fn call_hierarchy_node_from_owner(
    owner: u32,
    status: u16,
    body: Option<serde_json::Value>,
) -> Result<Option<CallHierarchyNode>, String> {
    match (status, body) {
        (200, Some(b)) => {
            let inst: models::ProcessInstanceResult = serde_json::from_value(b)
                .map_err(|e| format!("owner node {owner} returned a malformed instance: {e}"))?;
            let key = inst
                .process_instance_key
                .0
                .parse::<u64>()
                .map_err(|e| format!("owner node {owner} returned a malformed key: {e}"))?;
            let parent = match inst.parent_process_instance_key {
                types::Nullable::Present(k) => Some(k.0.parse::<u64>().map_err(|e| {
                    format!("owner node {owner} returned a malformed parent key: {e}")
                })?),
                types::Nullable::Null => None,
            };
            Ok(Some(CallHierarchyNode {
                key,
                parent,
                process_definition_key: inst.process_definition_key.0,
                process_definition_id: inst.process_definition_id,
            }))
        }
        (404, _) => Ok(None),
        (status, _) => Err(format!(
            "owner node {owner} answered {status} for a process instance read"
        )),
    }
}

/// The 500 a process-instance batch answers when its all-owners selection
/// (#3282) fails closed, before any batch exists.
fn batch_selection_unavailable(detail: String) -> models::ProblemDetail {
    problem("Batch selection unavailable", 500, detail)
}

/// Maps a single-instance suspend/resume outcome onto a batch item outcome
/// (#3206): success is `COMPLETED`, anything else a `FAILED` item carrying
/// the rejection detail.
fn transition_batch_outcome(outcome: TransitionInstanceOutcome) -> Result<(), String> {
    match outcome {
        TransitionInstanceOutcome::Ok => Ok(()),
        TransitionInstanceOutcome::Conflict(d)
        | TransitionInstanceOutcome::NotFound(d)
        | TransitionInstanceOutcome::Unavailable(d)
        | TransitionInstanceOutcome::Internal(d)
        | TransitionInstanceOutcome::Forbidden(d) => Err(d),
    }
}

/// The 400 detail for a suspension/resumption batch whose filter carries both
/// `batchOperationId` and `batchOperationKey`, or requests a
/// top-level `state` other than `required` through `$eq` (or a bare value) or
/// `$in` (#3206, Camunda 8.10 parity). `$or` branches are not validated, as
/// on Camunda; they are overridden by the batch's state policy instead.
pub(crate) fn batch_state_filter_rejection(
    filter: &models::ProcessInstanceFilter,
    required: models::ProcessInstanceStateEnum,
) -> Option<String> {
    if let Some(detail) = conflicting_batch_operation_filter(filter) {
        return Some(detail);
    }
    let requested: Vec<models::ProcessInstanceStateEnum> = match filter.state.as_ref()? {
        models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum(s) => vec![*s],
        models::ProcessInstanceStateFilterProperty::AdvancedProcessInstanceStateFilter(a) => a
            .dollar_eq
            .iter()
            .copied()
            .chain(a.dollar_in.iter().flatten().copied())
            .collect(),
    };
    requested
        .iter()
        .find(|s| **s != required)
        .map(|s| format!("Batch operation only applies to {required} process instances, but the filter requests state {s}."))
}

/// The retryable 503 for a version-pinned create this node cannot commit
/// locally (it leads no partition): forwarding would drop the version (#2619).
fn version_pinned_unplaceable() -> apis::process_instance::CreateProcessInstanceResponse {
    apis::process_instance::CreateProcessInstanceResponse::Status503_TheServiceIsCurrentlyUnavailable(
        problem(
            "Service unavailable",
            503,
            "this node leads no partition for a version-pinned create; retry".to_string(),
        ),
    )
}

impl ServerImpl {
    pub(crate) async fn create_process_instance_impl(
        &self,
        body: &models::ProcessInstanceCreationInstruction,
    ) -> Result<apis::process_instance::CreateProcessInstanceResponse, ()> {
        self.create_process_instance_impl_placed(body, CreatePlacement::Cluster, "rest")
            .await
    }

    /// [`Self::create_process_instance_impl`] with an explicit placement policy.
    /// [`CreatePlacement::Local`] never forwards the create to a peer: a caller
    /// that then waits on THIS node's read store (FALCON `awaitCompletion`,
    /// #2619) needs the instance to live here.
    pub(crate) async fn create_process_instance_impl_placed(
        &self,
        body: &models::ProcessInstanceCreationInstruction,
        placement: CreatePlacement,
        protocol: &'static str,
    ) -> Result<apis::process_instance::CreateProcessInstanceResponse, ()> {
        use apis::process_instance::CreateProcessInstanceResponse as Resp;

        // Backpressure (latency-preservation gate): reject new work once the
        // engine's request-processing concurrency is at or above the current
        // limit. The gated quantity is the number of creates being *applied right
        // now* (the `processing` gauge), not the active backlog — so a no-drain
        // burst is absorbed (it converges to client concurrency, like
        // Zeebe/Camunda) and we shed only when the single engine thread genuinely
        // can't keep up. Memory under a large backlog is bounded independently by
        // the variable-spill tier. The 503 carries a `RESOURCE_EXHAUSTED` title
        // that the client SDK reads as a backpressure signal and answers with a
        // retry backoff. The limit is either a fixed watermark or an adaptive AIMD
        // value sized from measured latency; reading it (and the gauge) is a
        // relaxed atomic load, so this check costs no engine round-trip — a small
        // race against concurrent creates is irrelevant for an approximate limit.
        //
        // Armed in BOTH SLA modes. This is an engine-overload guard, not a backlog
        // bound: because creates and completions share the single writer, it sheds
        // creates when create-*processing* concurrency saturates, protecting the
        // writer thread. It does NOT bound the accumulated backlog (it keys off
        // processing concurrency, which stays low even while completions fall
        // behind), so under sustained overload the backlog grows to the
        // memory-safety rails regardless — the active-backlog governor (latency
        // mode only, in `admission_shed`) is the sole tight backlog bound. Keeping
        // this guard armed in `admission` still pays off: measured ~+6% throughput
        // and a ~40% tighter p90 tail vs suppressing it, at no cost (GCP 3-node
        // fresh-journal A/B; see PERFORMANCE.md 2026-07-10 / ADR 0013 Addendum). So
        // `admission` relaxes only the proactive backlog governor, not this guard.
        //
        // Then the active-backlog admission control (`admission_shed`). Both
        // rails live in [`Self::create_admission_shed`], the single create
        // admission policy every instance-creating endpoint shares.
        if let Some(message) = self.create_admission_shed() {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem(
                "RESOURCE_EXHAUSTED",
                503,
                message,
            )));
        }

        // Pull the await-completion controls (shared by both creation variants).
        // When `awaitCompletion` is set, the request blocks until the instance
        // reaches a terminal state or `requestTimeout` elapses.
        let (await_completion, fetch_variables, request_timeout) = match body {
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                b,
            ) => (
                b.await_completion,
                b.fetch_variables.as_ref(),
                b.request_timeout,
            ),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(
                b,
            ) => (
                b.await_completion,
                b.fetch_variables.as_ref(),
                b.request_timeout,
            ),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(
                b,
            ) => (
                b.await_completion,
                b.fetch_variables.as_ref(),
                b.request_timeout,
            ),
        };
        let await_completion = await_completion.unwrap_or(false);

        // The caller's `operationReference` (#1602): both instruction variants
        // carry it; it is threaded onto the command envelope so every record
        // the create produces — locally, through Raft, or on a forwarded peer —
        // is stamped with it (#1556's generic propagation).
        let operation_reference = match body {
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                b,
            ) => b.operation_reference,
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(
                b,
            ) => b.operation_reference,
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(
                b,
            ) => b.operation_reference,
        };

        // Decode the request variables off the engine thread so the 50 KB JSON →
        // engine `Value` conversion runs in parallel rather than serially on the
        // single command thread. The variables come from the request body and so
        // are available for both creation variants without touching the engine.
        let variables = match body {
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                b,
            ) => b.variables.as_ref(),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(
                b,
            ) => b.variables.as_ref(),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(
                b,
            ) => b.variables.as_ref(),
        }
        .map(from_object_map)
        .unwrap_or_default();

        // Extract tags and business_id from the request body (both variants have
        // these fields). Convert Option<Vec<Tag>> to Vec<String> for the engine.
        let (tags, business_id) = match body {
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                b,
            ) => (b.tags.clone(), b.business_id.clone()),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(
                b,
            ) => (b.tags.clone(), b.business_id.clone()),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(
                b,
            ) => (b.tags.clone(), b.business_id.clone()),
        };
        let tags_vec: Vec<String> = tags.unwrap_or_default().into_iter().map(|t| t.0).collect();
        let business_id_str = business_id;

        // Only the by-key variant needs the engine (to resolve a deployed key to a
        // process id); capture the lookup inputs the engine thread will need. The
        // by-id variant may pin an explicit `processDefinitionVersion` (Zeebe: the
        // latest version is used when omitted); by-key already identifies the
        // version through the key, so its `processDefinitionVersion` is ignored.
        let (by_id, by_key, by_version) = match body {
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                b,
            ) => (
                Some(b.process_definition_id.clone()),
                None,
                b.process_definition_version.filter(|v| *v > 0),
            ),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(
                b,
            ) => (None, Some(b.process_definition_key.0.clone()), None),
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(
                b,
            ) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    nanobpmn_search::convert::version_tag_create_rejection(
                        &b.process_definition_id,
                        &b.process_definition_version_tag,
                    ),
                )));
            }
        };

        // The create-forwarding seam (`ForwardCreate`) carries no definition
        // version, so a version-pinned create must never leave this node: a peer
        // would resolve it with `by_version = None` and start the LATEST version
        // (#2619).
        let placement = placement.pinned_to(by_version);

        // ADR-0020 Tier-1: shed if the engine's shared write path (raft-log fsync)
        // is saturated — the global bottleneck that hits every definition at once,
        // which per-definition Tier-2 cannot see. Checked first (cheaper, global).
        if let Some(message) = self.tier1_should_shed() {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem(
                "RESOURCE_EXHAUSTED",
                503,
                message,
            )));
        }
        // ADR-0020 Tier-2: shed this definition's create if it is accumulating
        // in-flight backlog past its end-to-end latency budget (latency mode only),
        // leaving healthy siblings — even ones sharing a job type — fully admitted.
        if let Some(message) = self.tier2_should_shed(by_id.as_deref(), by_key.as_deref()) {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem(
                "RESOURCE_EXHAUSTED",
                503,
                message,
            )));
        }

        // Under Raft (RF>=2) the create must be REPLICATED through a partition's
        // Raft log and placed by *leadership*, not statically-owned round-robin:
        // route through the shared Raft create core (leadership-following + leader
        // forward) instead of the stage-1 direct-apply path below. This closes the
        // durability gap where a locally-placed REST create was applied without a
        // quorum and would be lost on this node's failure. The Raft-off path below
        // is left untouched (byte-identical single-node / RF=1 behaviour).
        if self.raft_replicated() {
            let wire_vars = match body {
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(b) => {
                    b.variables.as_ref()
                }
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(b) => {
                    b.variables.as_ref()
                }
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(b) => {
                    b.variables.as_ref()
                }
            }
            .and_then(|m| wire_variables(Some(m)));
            // Cluster-wide create placement under Raft, mirroring the Raft-off
            // path below: round-robin across EVERY partition in the cluster so a
            // single gateway spreads creates over the whole cluster instead of
            // concentrating them on the partitions THIS node leads. A placement
            // that lands on a peer-owned partition is forwarded there; the peer's
            // `create_forwarded` is Raft-aware and replicates it through its own
            // partition leader's log (durability preserved). A local placement
            // (`None`) falls through to `create_rest_via_raft`, which proposes on
            // a led partition. Without this, a producer connected to one gateway
            // placed every instance on that node's led partitions only, starving
            // the rest of the cluster (RF>=2 create imbalance).
            //
            // With placement protection (ADR 0014) enabled the forward runs
            // through the reroute loop: a saturated owner sheds the create back
            // and it is re-placed onto an owner with headroom; `None` means fall
            // through to a local Raft create.
            if placement.may_forward() && self.placement_mode.protects() {
                let first = if self.placement_mode.balances() {
                    self.next_create_placement_weighted(&[])
                } else {
                    self.next_create_placement_leader_aware()
                };
                if let Some(resp) = self
                    .forward_create_rerouting(
                        first,
                        by_id.clone(),
                        by_key.clone(),
                        wire_vars.clone(),
                        tags_vec.clone(),
                        business_id_str.clone(),
                        await_completion,
                        fetch_variables.cloned(),
                        request_timeout,
                        operation_reference,
                        protocol,
                    )
                    .await
                {
                    return Ok(resp);
                }
            } else if placement.may_forward()
                && let Some(node) = self.next_create_placement_leader_aware()
            {
                return Ok(self
                    .forward_create(
                        node,
                        by_id,
                        by_key,
                        wire_vars,
                        tags_vec,
                        business_id_str,
                        await_completion,
                        fetch_variables.cloned(),
                        request_timeout,
                        operation_reference,
                        protocol,
                    )
                    .await);
            }
            return Ok(self
                .create_rest_via_raft(
                    by_id,
                    by_key,
                    by_version,
                    variables,
                    wire_vars,
                    tags_vec,
                    business_id_str,
                    await_completion,
                    fetch_variables.cloned(),
                    request_timeout,
                    operation_reference,
                    protocol,
                )
                .await);
        }

        // Run the command on the engine thread. The closure yields the success
        // fields plus the commit to await, or a ready `Resp` for an error path
        // (nothing written). Both arms produce `Send` values.
        //
        // The processing guard is held only across the engine round-trip (submit
        // → applied), not the later `awaitCompletion` wait, so the backpressure
        // gauge measures command-processing concurrency rather than how long a
        // client chooses to block for completion.

        // Cluster-wide create placement (stage 1): round-robin across EVERY
        // partition in the cluster so a single gateway drives the whole cluster.
        // When the chosen partition is owned by a peer, forward the create there
        // and map its answer back; otherwise (always, on a single node) fall
        // through to the in-process create below. Placement is decided after the
        // node-local backpressure/admission gates above, which remain the
        // admission point for the whole request.
        //
        // With placement protection (ADR 0014) enabled the forward runs through
        // the reroute loop: a saturated owner sheds the create back and it is
        // re-placed onto an owner with headroom (weighted by gossiped load in
        // `balanced`); `None` falls through to the local in-process create.
        if placement.may_forward() && self.placement_mode.protects() {
            let wire_vars = match body {
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(b) => {
                    b.variables.as_ref()
                }
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(b) => {
                    b.variables.as_ref()
                }
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(b) => {
                    b.variables.as_ref()
                }
            }
            .and_then(|m| wire_variables(Some(m)));
            let first = if self.placement_mode.balances() {
                self.next_create_placement_weighted(&[])
            } else {
                self.engine.next_create_placement()
            };
            if let Some(resp) = self
                .forward_create_rerouting(
                    first,
                    by_id.clone(),
                    by_key.clone(),
                    wire_vars,
                    tags_vec.clone(),
                    business_id_str.clone(),
                    await_completion,
                    fetch_variables.cloned(),
                    request_timeout,
                    operation_reference,
                    protocol,
                )
                .await
            {
                return Ok(resp);
            }
        } else if placement.may_forward()
            && let Some(node) = self.engine.next_create_placement()
        {
            let wire_vars = match body {
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(b) => {
                    b.variables.as_ref()
                }
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByKey(b) => {
                    b.variables.as_ref()
                }
                models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionByVersionTag(b) => {
                    b.variables.as_ref()
                }
            }
            .and_then(|m| wire_variables(Some(m)));
            return Ok(self
                .forward_create(
                    node,
                    by_id,
                    by_key,
                    wire_vars,
                    tags_vec,
                    business_id_str,
                    await_completion,
                    fetch_variables.cloned(),
                    request_timeout,
                    operation_reference,
                    protocol,
                )
                .await);
        }

        // Clone tags and business_id for use in the response after the engine
        // command completes (the closure moves them).
        let tags_for_response = tags_vec.clone();
        let business_id_for_response = business_id_str.clone();
        // The actor round-trip, commit wait, and commit-gated routing all run
        // inside ONE detached owner task (#1582): the engine actor executes a
        // queued command even after its reply receiver is dropped, so awaiting
        // the actor inline left a window where a cancelled caller persisted an
        // instance whose cross-partition follow-ups nobody routed. The detached
        // task owns the outcome end to end; awaiting the receiver here only
        // OBSERVES it.
        let created = {
            let payload_bytes = engine_vars_bytes(&variables);
            // The admission charge is TRANSFERRED into the detached owner
            // (#1582): it stays charged until the actor finishes the create,
            // even if this caller is cancelled first.
            let accounting = CreateAccounting::enter(self, payload_bytes);
            let rx = self.submit_create_detached(
                accounting,
                move |engine| {
                    // Resolve the version selector to a concrete process id +
                    // (key | version). A by-key request is matched across all
                    // retained versions; an unknown key is a 400 (the create
                    // endpoint has no 404 variant).
                    let (process_id, sel_key, sel_ver) =
                        resolve_create_selector(engine.state(), by_id, by_key, by_version)?;
                    let created = apply_create_instance_direct(
                        engine,
                        Command::create_instance_versioned(
                            process_id.clone(),
                            variables,
                            tags_vec,
                            business_id_str,
                            sel_key,
                            sel_ver,
                        ),
                        operation_reference,
                    )
                    .map_err(|e| CreateRejection::from(e.problem()))?;
                    Ok((process_id, created))
                },
                operation_reference,
            );
            Self::observe_create(rx).await
        };

        let (process_id, created) = match created {
            Ok(fields) => fields,
            Err(rejected) => return Ok(create_instance_rejection_response(rejected)),
        };
        let CreatedInstanceDirect {
            instance_key,
            definition_key,
            version,
            sync_completed,
            ..
        } = created;

        // Record the create under the client's transport (#2619: a FALCON
        // create carrying REST fields runs this path but is `stream` traffic).
        crate::metrics::record_create(protocol);

        // The detached owner blocked on durability before answering (#1582) and
        // routes afterwards: a returned 200 means the create is fsynced, and a
        // publish issued now waits on the publication gate (#1604) until its
        // subscription is open (the create-then-publish ordering clients rely
        // on); cancelling this handler at any point strands nothing.
        self.signal_jobs_available();

        // Resolve the final response. Without awaitCompletion we report whatever
        // completion state held synchronously and return no variables. With it,
        // we wait (off the engine lock) for the read model to show a terminal
        // state, then return the root-scope variables; on timeout we still return
        // 200 with the instance key and processCompleted=false (a deliberate
        // deviation from Camunda's 504, so callers can poll by key).
        let (variables_out, process_completed) = if await_completion {
            // Not replicated: this node's own shard shows the end.
            self.await_process_completion(
                instance_key,
                fetch_variables,
                request_timeout,
                HeldEnds::default(),
            )
            .await
        } else {
            (std::collections::HashMap::new(), sync_completed)
        };

        let result = models::CreateProcessInstanceResult::new(
            process_id,
            version,
            "<default>".to_string(),
            variables_out,
            models::ProcessDefinitionKey(definition_key),
            models::ProcessInstanceKey(instance_key.to_string()),
            tags_for_response.into_iter().map(models::Tag).collect(),
            business_id_for_response
                .map(nanobpm_gateway_rest::types::Nullable::Present)
                .unwrap_or(nanobpm_gateway_rest::types::Nullable::Null),
            process_completed,
        );
        Ok(Resp::Status200_TheProcessInstanceWasCreated(result))
    }

    /// `POST /v2/process-instances/{processInstanceKey}/cancellation` — cancel a
    /// running instance: discard every token (cancel pending jobs, disarm timers
    /// and message subscriptions, close any active incident) and transition the
    /// instance to `TERMINATED`. An unknown or already-finished instance is a 404.
    pub(crate) async fn cancel_process_instance_impl(
        &self,
        path_params: &models::CancelProcessInstancePathParams,
        body: &Option<models::CancelProcessInstanceRequest>,
    ) -> Result<apis::process_instance::CancelProcessInstanceResponse, ()> {
        use apis::process_instance::CancelProcessInstanceResponse as Resp;

        let instance_key: u64 = match path_params.process_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    format!(
                        "Process instance key '{}' is not a valid key.",
                        path_params.process_instance_key
                    ),
                )));
            }
        };

        // Camunda `CancelProcessInstanceRequest.operationReference` (#1606):
        // stamped on every record the cancel produces.
        let operation_reference = body.as_ref().and_then(|b| b.operation_reference);

        let outcome = self
            .cancel_instance_core(instance_key, operation_reference)
            .await;
        Ok(match outcome {
            CancelInstanceOutcome::Canceled => Resp::Status204_TheProcessInstanceIsCanceled,
            CancelInstanceOutcome::NotFound(detail) => {
                Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    detail,
                ))
            }
            CancelInstanceOutcome::Unavailable(detail) => {
                Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                ))
            }
            CancelInstanceOutcome::Forbidden(detail) => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                    ProblemKind::Forbidden,
                    detail,
                ))
            }
            CancelInstanceOutcome::Internal(detail) => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                    "Internal error",
                    500,
                    detail,
                ))
            }
        })
    }

    /// `POST /v2/process-instances/{processInstanceKey}/deletion` (#1948):
    /// deletes an ENDED instance's history. 404 for an unknown key, 409 for a
    /// live (ACTIVE / SUSPENDED / TERMINATING) instance.
    pub(crate) async fn delete_process_instance_impl(
        &self,
        path_params: &models::DeleteProcessInstancePathParams,
        body: &Option<models::DeleteProcessInstanceRequest>,
    ) -> Result<apis::process_instance::DeleteProcessInstanceResponse, ()> {
        use apis::process_instance::DeleteProcessInstanceResponse as Resp;
        let Ok(instance_key) = path_params.process_instance_key.parse::<u64>() else {
            return Ok(Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                ProblemKind::NotFound,
                format!(
                    "Process instance key '{}' is not a valid key.",
                    path_params.process_instance_key
                ),
            )));
        };
        let operation_reference = body.as_ref().and_then(|b| b.operation_reference);
        Ok(
            match self
                .delete_process_instance_history_core(instance_key, operation_reference)
                .await
            {
                TransitionInstanceOutcome::Ok => Resp::Status204_TheProcessInstanceIsMarkedForDeletion,
                TransitionInstanceOutcome::Conflict(d) => {
                    Resp::Status409_TheProcessInstanceIsNotInACompletedOrTerminatedStateAndCannotBeDeleted(
                        rejection(ProblemKind::InvalidState, d),
                    )
                }
                TransitionInstanceOutcome::NotFound(d) => {
                    Resp::Status404_TheProcessInstanceIsNotFound(rejection(ProblemKind::NotFound,
                        d,
                    ))
                }
                TransitionInstanceOutcome::Unavailable(d) => {
                    Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(ProblemKind::Unavailable, d))
                }
                TransitionInstanceOutcome::Forbidden(d) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Forbidden,
                        d,
                    ))
                }
                TransitionInstanceOutcome::Internal(d) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        d,
                    ))
                }
            },
        )
    }

    pub(crate) async fn suspend_process_instance_impl(
        &self,
        path_params: &models::SuspendProcessInstancePathParams,
        body: &Option<models::SuspendProcessInstanceRequest>,
    ) -> Result<apis::process_instance::SuspendProcessInstanceResponse, ()> {
        use apis::process_instance::SuspendProcessInstanceResponse as Resp;

        let instance_key: u64 = match path_params.process_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    format!(
                        "Process instance key '{}' is not a valid key.",
                        path_params.process_instance_key
                    ),
                )));
            }
        };

        // Camunda `SuspendProcessInstanceRequest.operationReference` (#1606):
        // stamped on every record the suspend produces.
        let operation_reference = body.as_ref().and_then(|b| b.operation_reference);

        let outcome = self
            .suspend_instance_core(instance_key, operation_reference)
            .await;
        Ok(match outcome {
            TransitionInstanceOutcome::Ok => Resp::Status204_TheProcessInstanceIsSuspended,
            TransitionInstanceOutcome::Conflict(detail) => {
                Resp::Status409_TheProcessInstanceIsNotInTheACTIVEStateAndCannotBeSuspended(
                    rejection(ProblemKind::InvalidState, detail),
                )
            }
            TransitionInstanceOutcome::NotFound(detail) => {
                Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    detail,
                ))
            }
            TransitionInstanceOutcome::Unavailable(detail) => {
                Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                ))
            }
            TransitionInstanceOutcome::Forbidden(detail) => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                    ProblemKind::Forbidden,
                    detail,
                ))
            }
            TransitionInstanceOutcome::Internal(detail) => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                    "Internal error",
                    500,
                    detail,
                ))
            }
        })
    }

    pub(crate) async fn resume_process_instance_impl(
        &self,
        path_params: &models::ResumeProcessInstancePathParams,
        body: &Option<models::ResumeProcessInstanceRequest>,
    ) -> Result<apis::process_instance::ResumeProcessInstanceResponse, ()> {
        use apis::process_instance::ResumeProcessInstanceResponse as Resp;

        let instance_key: u64 = match path_params.process_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    format!(
                        "Process instance key '{}' is not a valid key.",
                        path_params.process_instance_key
                    ),
                )));
            }
        };

        // Camunda `ResumeProcessInstanceRequest.operationReference` (#1606):
        // stamped on every record the resume produces.
        let operation_reference = body.as_ref().and_then(|b| b.operation_reference);

        let outcome = self
            .resume_instance_core(instance_key, operation_reference)
            .await;
        Ok(match outcome {
            TransitionInstanceOutcome::Ok => Resp::Status204_TheProcessInstanceIsResumed,
            TransitionInstanceOutcome::Conflict(detail) => {
                Resp::Status409_TheProcessInstanceIsNotInTheSUSPENDEDStateAndCannotBeResumed(
                    rejection(ProblemKind::InvalidState, detail),
                )
            }
            TransitionInstanceOutcome::NotFound(detail) => {
                Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    detail,
                ))
            }
            TransitionInstanceOutcome::Unavailable(detail) => {
                Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                ))
            }
            TransitionInstanceOutcome::Forbidden(detail) => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                    ProblemKind::Forbidden,
                    detail,
                ))
            }
            TransitionInstanceOutcome::Internal(detail) => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                    "Internal error",
                    500,
                    detail,
                ))
            }
        })
    }

    pub(crate) async fn migrate_process_instance_impl(
        &self,
        path_params: &models::MigrateProcessInstancePathParams,
        body: &models::ProcessInstanceMigrationInstruction,
    ) -> Result<apis::process_instance::MigrateProcessInstanceResponse, ()> {
        use apis::process_instance::MigrateProcessInstanceResponse as Resp;

        let instance_key: u64 = match path_params.process_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    format!(
                        "Process instance key '{}' is not a valid key.",
                        path_params.process_instance_key
                    ),
                )));
            }
        };

        let target_process_definition_key: u64 = match crate::falcon::parse_migration_target_key(
            &body.target_process_definition_key.0,
        ) {
            Ok(k) => k,
            // A malformed body field is invalid input, not a missing
            // resource: Zeebe parity returns 400 INVALID_ARGUMENT here and
            // reserves 404 for well-formed keys that don't resolve. Shared
            // with the intra-cluster frame handler so the two cannot drift.
            Err((_status, detail)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )));
            }
        };

        let mapping_instructions: Vec<(String, String)> = body
            .mapping_instructions
            .iter()
            .map(|m| (m.source_element_id.clone(), m.target_element_id.clone()))
            .collect();

        Ok(
            match self
                .migrate_instance_core(
                    instance_key,
                    target_process_definition_key,
                    mapping_instructions,
                )
                .await
            {
                MigrateInstanceOutcome::Migrated => Resp::Status204_TheProcessInstanceIsMigrated,
                MigrateInstanceOutcome::BadRequest(detail) => {
                    Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        detail,
                    ))
                }
                MigrateInstanceOutcome::NotFound(detail) => {
                    // This 404 covers two distinct missing resources — the
                    // process instance itself and the target process definition
                    // (both map to 404 in `migrate_instance_local`). Use a neutral
                    // title and let `detail` name the specific resource, rather
                    // than hard-coding "Process instance not found" (misleading
                    // when the target definition is what's missing).
                    Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                        ProblemKind::NotFound,
                        detail,
                    ))
                }
                MigrateInstanceOutcome::Conflict(detail) => {
                    Resp::Status409_TheProcessInstanceMigrationFailed(rejection(
                        ProblemKind::InvalidState,
                        detail,
                    ))
                }
                MigrateInstanceOutcome::Unavailable(detail) => {
                    Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                        ProblemKind::Unavailable,
                        detail,
                    ))
                }
                MigrateInstanceOutcome::Forbidden(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Forbidden,
                        detail,
                    ))
                }
                MigrateInstanceOutcome::Internal(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        detail,
                    ))
                }
            },
        )
    }

    pub(crate) async fn modify_process_instance_impl(
        &self,
        path_params: &models::ModifyProcessInstancePathParams,
        body: &models::ProcessInstanceModificationInstruction,
    ) -> Result<apis::process_instance::ModifyProcessInstanceResponse, ()> {
        use apis::process_instance::ModifyProcessInstanceResponse as Resp;

        let instance_key: u64 = match path_params.process_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    format!(
                        "Process instance key '{}' is not a valid key.",
                        path_params.process_instance_key
                    ),
                )));
            }
        };

        let instructions = match modify_instructions_from_rest(body) {
            Ok(i) => i,
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )));
            }
        };

        Ok(
            match self.modify_instance_core(instance_key, instructions).await {
                ModifyInstanceOutcome::Modified => Resp::Status204_TheProcessInstanceIsModified,
                ModifyInstanceOutcome::BadRequest(detail) => {
                    Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        detail,
                    ))
                }
                ModifyInstanceOutcome::NotFound(detail) => {
                    Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                        ProblemKind::NotFound,
                        detail,
                    ))
                }
                ModifyInstanceOutcome::Conflict(detail) => {
                    Resp::Status409_TheProcessInstanceIsNotInAStateThatAllowsModification(
                        rejection(ProblemKind::InvalidState, detail),
                    )
                }
                ModifyInstanceOutcome::Unavailable(detail) => {
                    Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                        ProblemKind::Unavailable,
                        detail,
                    ))
                }
                ModifyInstanceOutcome::Forbidden(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Forbidden,
                        detail,
                    ))
                }
                ModifyInstanceOutcome::Internal(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        detail,
                    ))
                }
            },
        )
    }

    /// Surface-independent core of "migrate a process instance": leader-forward
    /// when this node is not the instance's leader, else apply
    /// [`Command::MigrateInstance`] and wait for commit. Mirrors
    /// [`Self::cancel_instance_core`] so the v2 REST handler maps a single
    /// source of truth for the engine-command + clustering semantics.
    pub(crate) async fn migrate_instance_core(
        &self,
        instance_key: u64,
        target_process_definition_key: u64,
        mapping_instructions: Vec<(String, String)>,
    ) -> MigrateInstanceOutcome {
        use MigrateInstanceOutcome as Out;

        if let Some(node) = self.route_by_leader(instance_key) {
            return match self.peer_link(node).await {
                Ok(link) => match link
                    .migrate_instance(
                        instance_key.to_string(),
                        target_process_definition_key.to_string(),
                        mapping_instructions,
                    )
                    .await
                {
                    Ok(r) if is_ok_status(r.status) => Out::Migrated,
                    Ok(r) if r.status == 400 => Out::BadRequest(peer_detail(&r)),
                    Ok(r) if r.status == 404 => Out::NotFound(peer_detail(&r)),
                    Ok(r) if r.status == 409 => Out::Conflict(peer_detail(&r)),
                    Ok(r) if r.status == 503 => Out::Unavailable(peer_detail(&r)),
                    Ok(r) if r.status == 403 => Out::Forbidden(peer_detail(&r)),
                    Ok(r) => Out::Internal(peer_detail(&r)),
                    // A migration is not deduplicated: re-applying mappings to
                    // an already-migrated instance (e.g. `a→b, b→a`) can move
                    // it again, so an unknown-outcome failure stays
                    // non-retryable (#1931 review).
                    Err(e) if e.write_http_status(false) == 503 => Out::Unavailable(e.to_string()),
                    Err(e) => Out::Internal(e.to_string()),
                },
                Err((503, m)) => Out::Unavailable(m),
                Err((s, m)) => Out::Internal(format!("peer error ({s}): {m}")),
            };
        }

        match self
            .migrate_instance_local(
                instance_key,
                target_process_definition_key,
                mapping_instructions,
            )
            .await
        {
            Ok(()) => Out::Migrated,
            Err((400, detail)) => Out::BadRequest(detail),
            Err((404, detail)) => Out::NotFound(detail),
            Err((409, detail)) => Out::Conflict(detail),
            Err((503, detail)) => Out::Unavailable(detail),
            Err((403, detail)) => Out::Forbidden(detail),
            Err((_, detail)) => Out::Internal(detail),
        }
    }

    /// Applies a migration on this node's owning partition. Returns
    /// `Ok(())` on success, else `(status, detail)` where `status` is the
    /// HTTP code the migration [`EngineError`] maps to (400 invalid mapping,
    /// 404 unknown instance/target, 409 rejected migration, 500 otherwise) via
    /// the shared [`crate::raft::engine_error_status`], or 503 when
    /// [`Self::apply_partition_command`] rejects the write during a hand-off
    /// completion-pause or leader transition (retryable).
    pub(crate) async fn migrate_instance_local(
        &self,
        instance_key: u64,
        target_process_definition_key: u64,
        mapping_instructions: Vec<(String, String)>,
    ) -> Result<(), (u16, String)> {
        let command = Command::migrate_instance(
            instance_key,
            target_process_definition_key,
            mapping_instructions,
        );
        let _ = self.apply_partition_command(instance_key, command).await?;
        self.signal_jobs_available();
        Ok(())
    }

    /// Surface-independent core of "modify a process instance": leader-forward
    /// (as a [`falcon::ClientFrame::ModifyInstance`] frame) when this node is
    /// not the instance's leader, else apply [`Command::ModifyInstance`] via
    /// [`Self::modify_instance_local`] and wait for commit. The v2 REST handler
    /// and the intra-cluster frame handler share this single implementation;
    /// the instruction set is already mapped onto the engine's command fields
    /// ([`modify_instructions_from_rest`]).
    pub(crate) async fn modify_instance_core(
        &self,
        instance_key: u64,
        instructions: falcon::ModifyInstanceInstructions,
    ) -> ModifyInstanceOutcome {
        use ModifyInstanceOutcome as Out;

        if let Some(node) = self.route_by_leader(instance_key) {
            return match self.peer_link(node).await {
                Ok(link) => match link
                    .modify_instance(instance_key.to_string(), instructions)
                    .await
                {
                    Ok(r) if is_ok_status(r.status) => Out::Modified,
                    Ok(r) => Out::from_status(r.status, peer_detail(&r)),
                    // A modification activates fresh element instances (no
                    // dedup), so an unknown-outcome failure must stay
                    // non-retryable (#1931 review).
                    Err(e) if e.write_http_status(false) == 503 => Out::Unavailable(e.to_string()),
                    Err(e) => Out::Internal(e.to_string()),
                },
                Err((503, m)) => Out::Unavailable(m),
                Err((s, m)) => Out::Internal(format!("peer error ({s}): {m}")),
            };
        }

        match self.modify_instance_local(instance_key, instructions).await {
            Ok(()) => Out::Modified,
            Err((status, detail)) => Out::from_status(status, detail),
        }
    }

    /// Applies a modification on this node's owning partition. Returns `Ok(())`
    /// on success, else `(status, detail)` where `status` is the HTTP code the
    /// engine rejection maps to via the shared
    /// [`crate::raft::engine_error_status`] (400 invalid / not-yet-supported
    /// instruction, 404 unknown instance, 409 instance not active), or 503 when
    /// the write is rejected during a hand-off pause / leader transition.
    pub(crate) async fn modify_instance_local(
        &self,
        instance_key: u64,
        instructions: falcon::ModifyInstanceInstructions,
    ) -> Result<(), (u16, String)> {
        let falcon::ModifyInstanceInstructions {
            activate_instructions,
            terminate_instructions,
            terminate_element_ids,
            move_instructions,
        } = instructions;
        let command = Command::ModifyInstance {
            instance_key,
            activate_instructions,
            terminate_instructions,
            terminate_element_ids,
            move_instructions,
        };
        let _ = self.apply_partition_command(instance_key, command).await?;
        // Activating an element may create jobs; wake any long-pollers.
        self.signal_jobs_available();
        Ok(())
    }

    pub(crate) async fn get_process_instance_impl(
        &self,
        path_params: &models::GetProcessInstancePathParams,
    ) -> Result<apis::process_instance::GetProcessInstanceResponse, ()> {
        use apis::process_instance::GetProcessInstanceResponse as Resp;

        let key: u64 = match path_params.process_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheProcessInstanceWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!(
                            "Process instance key '{}' is not a valid key.",
                            path_params.process_instance_key
                        ),
                    )),
                );
            }
        };

        // #2704: a get of an instance the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        let forbidden = || Resp::Status403_Forbidden(ReadFamily::ProcessInstance.forbidden());
        let result = self.store.try_process_instance(key).map_err(|_| ())?;
        if result.is_none()
            && let Some(node) = self.read_route(key)
        {
            // The owner, or a survivor while it is unreachable (#4165, #4616).
            let (status, body) = self.forward_instance_get(node, key).await;
            return Ok(match (status, body) {
                (200, Some(b)) => match decode_peer_body::<models::ProcessInstanceResult>(b) {
                    Ok(r) if !visible.admits(&r.process_definition_id) => forbidden(),
                    Ok(r) => Resp::Status200_TheProcessInstanceIsSuccessfullyReturned(r),
                    Err(e) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        problem("Peer error", 500, e.to_string()),
                    ),
                },
                (404, _) => {
                    Resp::Status404_TheProcessInstanceWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!("No process instance with key {key}."),
                    ))
                }
                // No member could answer: the instance may exist on the
                // unreachable owner, so the answer is a retryable 503
                // (lifted from the 500 variant by `engine_forbidden::guard`).
                (s, _) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Unavailable,
                        format!("peer node {node} returned status {s}"),
                    ))
                }
            });
        }
        // #3732: a local miss on a promoted partition asks its engine.
        if result.is_none()
            && let Some(resp) = self.promoted_instance_miss(key, &visible).await
        {
            return Ok(resp);
        }
        match result {
            Some(instance) if !visible.admits(&instance.process_id) => Ok(forbidden()),
            // #4502, #4919: a live row the hosted Raft member does not confirm
            // may lag a change a survivor already served: unavailable, not stale.
            Some(instance) if !self.owner_row_current(key, instance.state).await => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                    ProblemKind::Unavailable,
                    format!(
                        "process instance {key}: this node's read model is catching up \
                             with its partition; retry"
                    ),
                )),
            ),
            Some(instance) => Ok(Resp::Status200_TheProcessInstanceIsSuccessfullyReturned(
                process_instance_result(
                    &instance,
                    &readstore::RootResolver::new(|k| self.store.process_instance(k)),
                ),
            )),
            None => Ok(
                Resp::Status404_TheProcessInstanceWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No process instance with key {key}."),
                )),
            ),
        }
    }

    /// Round-robin create placement over every partition, leader-aware under
    /// Raft ([`Self::create_target_of`]). Same cursor and same answer as
    /// `next_create_placement` without Raft.
    pub(crate) fn next_create_placement_leader_aware(&self) -> Option<u32> {
        if !self.raft_replicated() {
            return self.engine.next_create_placement();
        }
        let p = self.engine.next_create_partition()?;
        self.create_target_of(p)
    }

    /// The reroute sibling of [`Self::next_create_placement_leader_aware`]: the
    /// next placement whose target is not in `tried`, `None` when the sweep
    /// reaches a local slot or exhausts every partition.
    pub(crate) fn next_create_placement_leader_aware_avoiding(&self, tried: &[u32]) -> Option<u32> {
        if !self.raft_replicated() {
            return self.engine.next_create_placement_avoiding(tried);
        }
        for _ in 0..self.engine.partition_count() {
            let p = self.engine.next_create_partition()?;
            match self.create_target_of(p) {
                None => return None,
                Some(node) if !tried.contains(&node) => return Some(node),
                Some(_) => {}
            }
        }
        None
    }

    /// Ingress reroute loop for create-placement protection (ADR 0014). Forwards
    /// the create to `first`, and if the owner placement-sheds (or is
    /// unreachable) re-places onto another owner — blind round-robin skipping
    /// tried owners in `protect`, load-weighted in `balanced` — until a peer
    /// accepts, a terminal result arrives, or every owner is exhausted. Returns
    /// `Some(resp)` when the create is resolved remotely (success / 400 / error /
    /// final shed), or `None` to fall through to a **local** create — either
    /// because placement chose this node, or as the last-resort backstop when the
    /// whole cluster shed (the ingress node already passed its own admission gate,
    /// so a local create is the honest floor rather than a spurious 503).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn forward_create_rerouting(
        &self,
        first: Option<u32>,
        by_id: Option<String>,
        by_key: Option<String>,
        variables: Option<serde_json::Map<String, serde_json::Value>>,
        tags: Vec<String>,
        business_id: Option<String>,
        await_completion: bool,
        fetch_variables: Option<Vec<String>>,
        request_timeout: Option<i64>,
        operation_reference: Option<i64>,
        protocol: &'static str,
    ) -> Option<apis::process_instance::CreateProcessInstanceResponse> {
        use apis::process_instance::CreateProcessInstanceResponse as Resp;
        let mut tried: Vec<u32> = Vec::new();
        let bound = self.engine.partition_count().max(1) + 1;
        let mut target = first;
        for _ in 0..bound {
            let Some(node) = target else {
                // Local placement (or exhausted) -> caller does a local create.
                return None;
            };
            let outcome = self
                .forward_create_once(
                    node,
                    by_id.clone(),
                    by_key.clone(),
                    variables.clone(),
                    tags.clone(),
                    business_id.clone(),
                    await_completion,
                    fetch_variables.clone(),
                    request_timeout,
                    operation_reference,
                    protocol,
                )
                .await;
            match outcome {
                ForwardCreateOutcome::Created(result) => {
                    return Some(Resp::Status200_TheProcessInstanceWasCreated(result));
                }
                ForwardCreateOutcome::Reject400(detail) => {
                    return Some(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        detail,
                    )));
                }
                ForwardCreateOutcome::Conflict409(detail) => {
                    return Some(forwarded_create_conflict(detail));
                }
                ForwardCreateOutcome::Error(503, detail) => {
                    return Some(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                        ProblemKind::Unavailable,
                        detail,
                    )));
                }
                ForwardCreateOutcome::Error(status, detail) => {
                    return Some(create_failure("Peer error", status, detail));
                }
                // Rerouteable: the owner shed (saturated) or was unreachable.
                ForwardCreateOutcome::Shed(_) | ForwardCreateOutcome::Unreachable(_) => {
                    tried.push(node);
                    target = if self.placement_mode.balances() {
                        self.next_create_placement_weighted(&tried)
                    } else {
                        self.next_create_placement_leader_aware_avoiding(&tried)
                    };
                }
            }
        }
        // Every candidate shed: fall through to a local create (last resort).
        None
    }

    /// `getProcessInstanceWaitStateStatistics` (#3206): the open wait states
    /// of one process instance, counted per element id (sorted by element id).
    /// Reuses [`Self::collect_wait_states`], the collector behind
    /// `searchElementInstanceWaitStates`, so both report the same waits. An
    /// unknown instance has no waits, so it yields an empty list.
    pub(crate) async fn get_process_instance_wait_state_statistics_impl(
        &self,
        path_params: &models::GetProcessInstanceWaitStateStatisticsPathParams,
    ) -> Result<apis::process_instance::GetProcessInstanceWaitStateStatisticsResponse, ()> {
        use apis::process_instance::GetProcessInstanceWaitStateStatisticsResponse as Resp;
        let Ok(key) = path_params.process_instance_key.parse::<u64>() else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "Process instance key '{}' is not a valid key.",
                    path_params.process_instance_key
                ),
            )));
        };
        // #2704: an instance the caller cannot read is `403`.
        match self.instance_read_denied(key).await {
            Some(crate::read_authz::InstanceReadRefusal::Forbidden(p)) => {
                return Ok(Resp::Status403_Forbidden(p));
            }
            Some(crate::read_authz::InstanceReadRefusal::Unavailable(p)) => {
                return Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p));
            }
            None => {}
        }
        // Scoped to this instance through the `instance_key` indexes; the
        // filter below is a belt-and-braces guard on the scoped read.
        let states = self.collect_wait_states(&|_| true, Some(key))?;
        // #2704: re-authorize after the read, on the process each wait was
        // read under: the instance may have migrated since the preflight. A
        // wait no process is known for refuses nothing; it is not counted.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        if states
            .iter()
            .any(|w| w.process_id.as_deref().is_some_and(|p| !visible.admits(p)))
        {
            return Ok(Resp::Status403_Forbidden(
                ReadFamily::ProcessInstance.forbidden(),
            ));
        }
        let items = wait_state_statistics(
            states
                .iter()
                .filter(|w| w.process_instance_key == key && w.visible_in(&visible))
                .map(|w| (w.element_instance_key, w.element_id.as_str())),
        );
        Ok(Resp::Status200_TheProcessInstanceWaitStateStatisticsResult(
            models::ProcessInstanceWaitStateStatisticsQueryResult { items },
        ))
    }

    /// Forwards a REST create to a peer leader, returning the full REST response
    /// (the peer threads `awaitCompletion`). Used by
    /// [`create_rest_via_raft`](Self::create_rest_via_raft) when this node leads
    /// nothing or its local propose failed on a stale leadership view. Sheds a
    /// retryable 503 when no partition has a reachable leader yet.
    #[allow(clippy::too_many_arguments)]
    async fn forward_rest_create_to_leader(
        &self,
        by_id: Option<String>,
        by_key: Option<String>,
        wire_vars: Option<serde_json::Map<String, serde_json::Value>>,
        tags: Vec<String>,
        business_id: Option<String>,
        await_completion: bool,
        fetch_variables: Option<Vec<String>>,
        request_timeout: Option<i64>,
        operation_reference: Option<i64>,
        protocol: &'static str,
    ) -> apis::process_instance::CreateProcessInstanceResponse {
        use apis::process_instance::CreateProcessInstanceResponse as Resp;
        // Non-await creates use the bounded, leader-re-resolving forward so a
        // create racing a leader failure fails fast and retries on the new
        // leader instead of pinning for the 30s peer timeout. Await-completion
        // creates legitimately block until the instance completes, so they keep
        // the long-lived forward bounded only by the client's request timeout.
        if !await_completion {
            return self
                .forward_create_bounded(
                    by_id,
                    by_key,
                    wire_vars,
                    tags,
                    business_id,
                    fetch_variables,
                    request_timeout,
                    operation_reference,
                    protocol,
                )
                .await;
        }
        match self.leader_node_for_create() {
            Some(node) => {
                self.engine.advance_fallback_cursor();
                self.forward_create(
                    node,
                    by_id,
                    by_key,
                    wire_vars,
                    tags,
                    business_id,
                    await_completion,
                    fetch_variables,
                    request_timeout,
                    operation_reference,
                    protocol,
                )
                .await
            }
            None => Resp::Status503_TheServiceIsCurrentlyUnavailable(problem(
                "RESOURCE_EXHAUSTED",
                503,
                "no partition leader reachable; retry".to_string(),
            )),
        }
    }

    /// REST `createProcessInstance` through Raft (RF>=2). Mirrors the stream
    /// [`create_via_raft`](Self::create_via_raft) — leadership-following placement
    /// over the led partitions, with a leader-forward fallback when this node
    /// leads nothing or its leadership view of the chosen partition was stale —
    /// but returns the full REST result (definition identity + `awaitCompletion`
    /// variables) instead of just `(key, sync)`. Replication closes the durability
    /// gap of the legacy stage-1 direct-apply local path: a REST-created instance
    /// now survives this node's failure exactly like a stream-created one.
    ///
    /// `awaitCompletion` observes the read model by key
    /// ([`await_process_completion`](Self::await_process_completion)) and is wholly
    /// decoupled from how the instance was created, so it behaves identically to
    /// the direct-apply path with no lost-wakeup race: its register-before-read
    /// loop catches a synchronously-completed instance on the first iteration.
    #[allow(clippy::too_many_arguments)]
    async fn create_rest_via_raft(
        &self,
        by_id: Option<String>,
        by_key: Option<String>,
        by_version: Option<i32>,
        variables: std::collections::BTreeMap<String, Value>,
        wire_vars: Option<serde_json::Map<String, serde_json::Value>>,
        tags: Vec<String>,
        business_id: Option<String>,
        await_completion: bool,
        fetch_variables: Option<Vec<String>>,
        request_timeout: Option<i64>,
        operation_reference: Option<i64>,
        protocol: &'static str,
    ) -> apis::process_instance::CreateProcessInstanceResponse {
        use apis::process_instance::CreateProcessInstanceResponse as Resp;

        // This node leads nothing right now: forward instead of shedding a 503 —
        // unless the create is version-pinned, which the forward seam cannot
        // carry (#2619): shed a retryable 503 rather than start the latest version.
        if self.led_partitions().is_empty() {
            if !CreatePlacement::Cluster.pinned_to(by_version).may_forward() {
                return version_pinned_unplaceable();
            }
            return self
                .forward_rest_create_to_leader(
                    by_id,
                    by_key,
                    wire_vars,
                    tags,
                    business_id,
                    await_completion,
                    fetch_variables,
                    request_timeout,
                    operation_reference,
                    protocol,
                )
                .await;
        }

        let held = self.hold_instance_ends(await_completion);
        let core = self
            .raft_create_core(
                by_id.clone(),
                by_key.clone(),
                by_version,
                variables,
                tags.clone(),
                business_id.clone(),
                operation_reference,
            )
            .await;
        let (process_id, version, definition_key, instance_key, sync_completed, _routable) =
            match core {
                Ok(fields) => fields,
                // Stale leadership / leads-nothing-now: forward to the current
                // leader rather than surface a retryable error.
                Err(e) if Self::create_should_forward(&e) => {
                    // The leader waits for the end, not this node.
                    drop(held);
                    if !CreatePlacement::Cluster.pinned_to(by_version).may_forward() {
                        return version_pinned_unplaceable();
                    }
                    return self
                        .forward_rest_create_to_leader(
                            by_id,
                            by_key,
                            wire_vars,
                            tags,
                            business_id,
                            await_completion,
                            fetch_variables,
                            request_timeout,
                            operation_reference,
                            protocol,
                        )
                        .await;
                }
                Err((409, message)) => {
                    return Resp::Status409_TheProcessInstanceCreationWasRejectedDueToABusinessIDUniquenessConflict(
                        rejection(ProblemKind::InvalidState, message),
                    );
                }
                Err((400, message)) => {
                    return Resp::Status400_TheProvidedDataIsNotValid(problem(
                        "The provided data is not valid",
                        400,
                        message,
                    ));
                }
                Err((status, message)) => {
                    return create_failure("Internal error", status, message);
                }
            };

        crate::metrics::record_create(protocol);
        // Routing runs before the answer inside `raft_create_core`'s detached
        // task via `answer_and_route_create` (#1582 cancellation safety, #1604);
        // nothing further to route here.
        self.signal_jobs_available();

        let (variables_out, process_completed) = if await_completion {
            self.await_process_completion(
                instance_key,
                fetch_variables.as_ref(),
                request_timeout,
                held,
            )
            .await
        } else {
            (std::collections::HashMap::new(), sync_completed)
        };

        let result = models::CreateProcessInstanceResult::new(
            process_id,
            version,
            "<default>".to_string(),
            variables_out,
            models::ProcessDefinitionKey(definition_key),
            models::ProcessInstanceKey(instance_key.to_string()),
            tags.into_iter().map(models::Tag).collect(),
            business_id
                .map(nanobpm_gateway_rest::types::Nullable::Present)
                .unwrap_or(nanobpm_gateway_rest::types::Nullable::Null),
            process_completed,
        );
        Resp::Status200_TheProcessInstanceWasCreated(result)
    }

    /// `POST /v2/process-instances/cancellation` — mint a `CANCEL_PROCESS_INSTANCE`
    /// batch operation over every ACTIVE or SUSPENDED root process instance matched by the
    /// request filter and cancel each one (via the same
    /// [`Self::cancel_instance_core`] as the single-instance endpoint, #1863).
    pub(crate) async fn cancel_process_instances_batch_operation_impl(
        &self,
        body: &models::ProcessInstanceCancellationBatchOperationRequest,
    ) -> Result<apis::process_instance::CancelProcessInstancesBatchOperationResponse, ()> {
        use apis::process_instance::CancelProcessInstancesBatchOperationResponse as Resp;
        let op_type = models::BatchOperationTypeEnum::CancelProcessInstance;
        // Cancellation ignores/overrides the supplied parent filters and targets
        // only ACTIVE/SUSPENDED **root** instances (spec §443-445): the call-activity
        // hierarchy filters must not scope this batch to a parent's children, and
        // an unfiltered request must not enqueue active call-activity children.
        let items = match self
            .cluster_batch_selection_keys(
                &body.filter,
                ProcessInstanceStatePolicy::LiveOnly,
                BatchHierarchyPolicy::RootOnly,
            )
            .await
        {
            Ok(keys) => keys,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        batch_selection_unavailable(detail),
                    ),
                );
            }
        }
        .into_iter()
        .map(BatchItem::process_instance)
        .collect();
        // Execute (#1863) through the single-instance cancel core, stamping the
        // request's `operationReference` on every per-item record.
        let operation_reference = body.operation_reference;
        let key =
            self.drive_process_instance_batch(op_type, items, move |server, instance| async move {
                match server
                    .cancel_instance_core(instance, operation_reference)
                    .await
                {
                    CancelInstanceOutcome::Canceled => Ok(()),
                    CancelInstanceOutcome::NotFound(d)
                    | CancelInstanceOutcome::Unavailable(d)
                    | CancelInstanceOutcome::Internal(d)
                    | CancelInstanceOutcome::Forbidden(d) => Err(d),
                }
            });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }

    /// `POST /v2/process-instances/deletion` (#1948) — mint a
    /// `DELETE_PROCESS_INSTANCE` batch operation over every ENDED (COMPLETED or
    /// TERMINATED) process instance matched by the request filter and delete
    /// each one's history (with its call-activity descendants) through the same
    /// [`Self::delete_process_instance_history_core`] as the single-instance
    /// endpoint. The caller's `state` predicate is honoured on top of the
    /// ended-only override ([`ProcessInstanceStatePolicy::EndedOnly`]). Unlike
    /// cancellation, deletion honours the hierarchy filters
    /// (`parentProcessInstanceKey` / `parentElementInstanceKey`), so an ended
    /// child can be selected on its own; a selected instance whose ancestor is
    /// also selected is dropped, since the ancestor's deletion already removes
    /// it ([`dedupe_selected_descendants`]).
    pub(crate) async fn delete_process_instances_batch_operation_impl(
        &self,
        body: &models::ProcessInstanceDeletionBatchOperationRequest,
    ) -> Result<apis::process_instance::DeleteProcessInstancesBatchOperationResponse, ()> {
        use apis::process_instance::DeleteProcessInstancesBatchOperationResponse as Resp;
        let op_type = models::BatchOperationTypeEnum::DeleteProcessInstance;
        // Same contract validation as the other process-instance batches
        // (spec/process-instances.yaml): both deprecated `batchOperationId`
        // and `batchOperationKey` together is a 400, before any batch exists.
        if let Some(detail) = conflicting_batch_operation_filter(&body.filter) {
            return Ok(Resp::Status400_TheProcessInstanceBatchOperationFailed(
                rejection(ProblemKind::InvalidArgument, detail),
            ));
        }
        // Deletion's candidate set spans the live store AND the terminal
        // archive (#1948): retention prunes ended instances into the archive,
        // and the single-instance endpoint can still delete them via
        // `try_process_instance_any`, so a batch must select them too — unless
        // the filter reads live-only secondary data (see `live_only` below).
        // Fail closed (#1948): archive-only rows have no live secondary data
        // (root variables, elements, jobs, incidents), so a filter reading
        // such a facet cannot be evaluated against them — a negated predicate
        // (`$exists:false`, `$neq`, …) would match the ABSENT data and select
        // history the filter excludes. Such filters select live rows only
        // (`instance_collection::ServerImpl::local_instance_facts`). The selection (live store and, unless the filter reads live-only
        // facets, the terminal archive) spans EVERY owner (#3282).
        let selected = match self
            .cluster_batch_selection(
                &body.filter,
                ProcessInstanceStatePolicy::EndedOnly,
                BatchHierarchyPolicy::HonourFilters,
                false,
            )
            .await
        {
            Ok(facts) => facts,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        format!("Failed to enumerate process instances for deletion: {detail}"),
                    )),
                );
            }
        };
        // Ancestry spans the live store AND the terminal archive — the same
        // hierarchy deletion walks — so a selected grandchild under a pruned
        // (archive-only) child is still recognised as covered by its root. The
        // owners report each selected instance's parent; a failed lookup keeps
        // the item (it then fails or succeeds on its own).
        let items = instance_collection::dedupe_selected_facts(&selected, |key| {
            self.store
                .try_parent_process_instance_key_any(key)
                .ok()
                .flatten()
        })
        .into_iter()
        .map(BatchItem::process_instance)
        .collect();
        let operation_reference = body.operation_reference;
        let key =
            self.drive_process_instance_batch(op_type, items, move |server, instance| async move {
                server
                    .delete_history_batch_item(instance, operation_reference)
                    .await
            });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }

    /// `GET /v2/process-instances/{key}/call-hierarchy` (#3206): the chain of
    /// process instances from the root down to (and including) the requested
    /// one, following `parentProcessInstanceKey`.
    pub(crate) async fn get_process_instance_call_hierarchy_impl(
        &self,
        path_params: &models::GetProcessInstanceCallHierarchyPathParams,
    ) -> Result<apis::process_instance::GetProcessInstanceCallHierarchyResponse, ()> {
        use apis::process_instance::GetProcessInstanceCallHierarchyResponse as Resp;
        let raw = &path_params.process_instance_key;
        let Ok(key) = raw.parse::<u64>() else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!("Process instance key '{raw}' is not a valid key."),
            )));
        };
        let fail = |detail: String| {
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                "Call hierarchy unavailable",
                500,
                detail,
            ))
        };
        // #2704: an instance the caller cannot read is `403`; the walk
        // below stops at the first ancestor the caller cannot read.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        // Each hop resolves through its key's owner (#3206 review): a call
        // activity's parent can live on another partition, so a local-only
        // walk would 404 or truncate the chain on a cluster.
        // #4706 review: an owner that failed one hop is not waited on again.
        let mut owners_down = std::collections::BTreeSet::new();
        let first = match self.call_hierarchy_node(key, &mut owners_down).await {
            Ok(Some(node)) => node,
            Ok(None) => {
                return Ok(Resp::Status404_TheProcessInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("Process instance with key '{key}' not found."),
                )));
            }
            Err(detail) => return Ok(fail(detail)),
        };
        if !visible.admits(&first.process_definition_id) {
            return Ok(Resp::Status403_Forbidden(
                ReadFamily::ProcessInstance.forbidden(),
            ));
        }
        let mut chain = vec![first];
        // Bounded walk (a corrupt parent cycle cannot loop forever).
        while chain.len() < CALL_HIERARCHY_MAX_DEPTH {
            let Some(parent_key) = chain.last().and_then(|n| n.parent) else {
                break;
            };
            if chain.iter().any(|n| n.key == parent_key) {
                break;
            }
            match self.call_hierarchy_node(parent_key, &mut owners_down).await {
                Ok(Some(parent)) if !visible.admits(&parent.process_definition_id) => break,
                Ok(Some(parent)) => chain.push(parent),
                // A parent whose history is gone ends the chain at the
                // oldest ancestor still known.
                Ok(None) => break,
                Err(detail) => return Ok(fail(detail)),
            }
        }
        let entries = chain
            .into_iter()
            .rev()
            .map(|node| {
                let name = node
                    .process_definition_key
                    .parse::<u64>()
                    .ok()
                    .and_then(|k| self.store.process_definition_by_key(k))
                    .and_then(|d| d.name)
                    .unwrap_or_else(|| node.process_definition_id.clone());
                models::ProcessInstanceCallHierarchyEntry::new(
                    models::ProcessInstanceKey(node.key.to_string()),
                    models::ProcessDefinitionKey(node.process_definition_key),
                    name,
                )
            })
            .collect();
        Ok(Resp::Status200_TheCallHierarchyIsSuccessfullyReturned(
            entries,
        ))
    }

    /// One call-hierarchy hop (#3206 review): `key`'s instance from this
    /// node's read model, or from its owner's ([`Self::read_route`]) over the
    /// existing `GetByKey { ProcessInstance }` read, or a survivor's fenced
    /// answer: a lagging row could name the process the instance migrated
    /// away from, and so expose the chain (#4706 review). `Ok(None)` = unknown
    /// instance; `Err` = the owner could not answer (never shown as absent).
    /// Definitions are replicated to every node, so the gateway resolves the
    /// definition name itself.
    async fn call_hierarchy_node(
        &self,
        key: u64,
        owners_down: &mut std::collections::BTreeSet<u32>,
    ) -> Result<Option<CallHierarchyNode>, String> {
        let Some(owner) = self.read_route(key) else {
            return Ok(self
                .store
                .process_instance(key)
                .map(|inst| CallHierarchyNode {
                    key: inst.key,
                    parent: inst.parent_process_instance_key,
                    process_definition_key: inst.process_definition_key,
                    process_definition_id: inst.process_definition_id,
                }));
        };
        let (status, body) = self
            .forward_instance_get_with(owner, key, owners_down, replica_read::LegacyLeader::Refused)
            .await;
        call_hierarchy_node_from_owner(owner, status, body)
    }

    /// `POST /v2/process-instances/suspension` (#3206) — mint a
    /// `SUSPEND_PROCESS_INSTANCE` batch over every ACTIVE process instance the
    /// filter matches and suspend each one through the single-instance
    /// [`Self::suspend_instance_core`]. A top-level `state` other than ACTIVE
    /// (`$eq` / `$in`) is a 400, as on Camunda 8.10.
    pub(crate) async fn suspend_process_instances_batch_operation_impl(
        &self,
        body: &models::ProcessInstanceSuspensionBatchOperationRequest,
    ) -> Result<apis::process_instance::SuspendProcessInstancesBatchOperationResponse, ()> {
        use apis::process_instance::SuspendProcessInstancesBatchOperationResponse as Resp;
        if let Some(detail) =
            batch_state_filter_rejection(&body.filter, models::ProcessInstanceStateEnum::Active)
        {
            return Ok(Resp::Status400_TheProcessInstanceBatchOperationFailed(
                rejection(ProblemKind::InvalidArgument, detail),
            ));
        }
        let op_type = models::BatchOperationTypeEnum::SuspendProcessInstance;
        let items = match self
            .cluster_batch_selection_keys(
                &body.filter,
                ProcessInstanceStatePolicy::ActiveHonourFilter,
                BatchHierarchyPolicy::HonourFilters,
            )
            .await
        {
            Ok(keys) => keys,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        batch_selection_unavailable(detail),
                    ),
                );
            }
        }
        .into_iter()
        .map(BatchItem::process_instance)
        .collect();
        let operation_reference = body.operation_reference;
        let key =
            self.drive_process_instance_batch(op_type, items, move |server, instance| async move {
                transition_batch_outcome(
                    server
                        .suspend_instance_core(instance, operation_reference)
                        .await,
                )
            });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }

    /// `POST /v2/process-instances/resumption` (#3206) — mint a
    /// `RESUME_PROCESS_INSTANCE` batch over every SUSPENDED process instance
    /// the filter matches and resume each one through the single-instance
    /// [`Self::resume_instance_core`]. A top-level `state` other than
    /// SUSPENDED (`$eq` / `$in`) is a 400, as on Camunda 8.10.
    pub(crate) async fn resume_process_instances_batch_operation_impl(
        &self,
        body: &models::ProcessInstanceResumptionBatchOperationRequest,
    ) -> Result<apis::process_instance::ResumeProcessInstancesBatchOperationResponse, ()> {
        use apis::process_instance::ResumeProcessInstancesBatchOperationResponse as Resp;
        if let Some(detail) =
            batch_state_filter_rejection(&body.filter, models::ProcessInstanceStateEnum::Suspended)
        {
            return Ok(Resp::Status400_TheProcessInstanceBatchOperationFailed(
                rejection(ProblemKind::InvalidArgument, detail),
            ));
        }
        let op_type = models::BatchOperationTypeEnum::ResumeProcessInstance;
        let items = match self
            .cluster_batch_selection_keys(
                &body.filter,
                ProcessInstanceStatePolicy::SuspendedOnly,
                BatchHierarchyPolicy::HonourFilters,
            )
            .await
        {
            Ok(keys) => keys,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        batch_selection_unavailable(detail),
                    ),
                );
            }
        }
        .into_iter()
        .map(BatchItem::process_instance)
        .collect();
        let operation_reference = body.operation_reference;
        let key =
            self.drive_process_instance_batch(op_type, items, move |server, instance| async move {
                transition_batch_outcome(
                    server
                        .resume_instance_core(instance, operation_reference)
                        .await,
                )
            });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }

    /// `POST /v2/process-instances/migration` — mint a
    /// `MIGRATE_PROCESS_INSTANCE` batch operation over every ACTIVE process
    /// instance matched by the request filter and migrate each one with the
    /// request's `migrationPlan` (via the same [`Self::migrate_instance_core`]
    /// as the single-instance endpoint). Ineligible instances are recorded as
    /// `FAILED` items carrying the engine's rejection reason.
    ///
    /// The filter schema (spec/process-instances.yaml) deprecates
    /// `batchOperationId` in favour of `batchOperationKey` and requires a 400
    /// when BOTH are supplied; that contract is enforced up front, before any
    /// batch is minted.
    pub(crate) async fn migrate_process_instances_batch_operation_impl(
        &self,
        body: &models::ProcessInstanceMigrationBatchOperationRequest,
    ) -> Result<apis::process_instance::MigrateProcessInstancesBatchOperationResponse, ()> {
        use apis::process_instance::MigrateProcessInstancesBatchOperationResponse as Resp;
        // The filter schema (spec/process-instances.yaml) deprecates
        // `batchOperationId` in favour of `batchOperationKey` and requires a
        // 400 when BOTH are supplied. Enforce that here, before any batch is
        // minted — the matcher's fail-closed absent-value matching of the two
        // unprojected fields is not a substitute for the contract validation.
        if let Some(detail) = conflicting_batch_operation_filter(&body.filter) {
            return Ok(Resp::Status400_TheProcessInstanceBatchOperationFailed(
                rejection(ProblemKind::InvalidArgument, detail),
            ));
        }
        let target = match crate::falcon::parse_migration_target_key(
            &body.migration_plan.target_process_definition_key.0,
        ) {
            Ok(k) => k,
            Err((_status, detail)) => {
                return Ok(Resp::Status400_TheProcessInstanceBatchOperationFailed(
                    rejection(ProblemKind::InvalidArgument, detail),
                ));
            }
        };
        let mappings: Vec<(String, String)> = body
            .migration_plan
            .mapping_instructions
            .iter()
            .map(|m| (m.source_element_id.clone(), m.target_element_id.clone()))
            .collect();
        let op_type = models::BatchOperationTypeEnum::MigrateProcessInstance;
        // Migration honours the supplied filters; `state` is overridden to
        // ACTIVE by the matcher (only ACTIVE instances can be migrated).
        let items = match self
            .cluster_batch_selection_keys(
                &body.filter,
                ProcessInstanceStatePolicy::ActiveOnly,
                BatchHierarchyPolicy::HonourFilters,
            )
            .await
        {
            Ok(keys) => keys,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        batch_selection_unavailable(detail),
                    ),
                );
            }
        }
        .into_iter()
        .map(BatchItem::process_instance)
        .collect();
        let key = self.drive_process_instance_batch(op_type, items, move |server, instance| {
            let mappings = mappings.clone();
            async move {
                match server
                    .migrate_instance_core(instance, target, mappings)
                    .await
                {
                    MigrateInstanceOutcome::Migrated => Ok(()),
                    MigrateInstanceOutcome::BadRequest(d)
                    | MigrateInstanceOutcome::NotFound(d)
                    | MigrateInstanceOutcome::Conflict(d)
                    | MigrateInstanceOutcome::Unavailable(d)
                    | MigrateInstanceOutcome::Internal(d)
                    | MigrateInstanceOutcome::Forbidden(d) => Err(d),
                }
            }
        });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }

    /// `POST /v2/process-instances/modification` — mint a
    /// `MODIFY_PROCESS_INSTANCE` batch operation over every ACTIVE process
    /// instance matched by the request filter and apply the request's
    /// `moveInstructions` to each one (Zeebe
    /// `ModifyProcessInstanceBatchOperationExecutor` parity), via the same
    /// [`Self::modify_instance_core`] as the single-instance endpoint.
    /// Ineligible instances are recorded as `FAILED` items carrying the
    /// engine's rejection reason.
    ///
    /// Batch modification supports `moveInstructions` only (spec:
    /// `ProcessInstanceModificationBatchOperationRequest`); each batch move
    /// instruction carries a source/target element id pair, which maps onto
    /// the engine's [`nanobpmn_engine_core::MoveInstruction`] with the
    /// inferred ancestor scope — Zeebe maps the batch shape onto
    /// `setInferAncestorScopeFromSourceHierarchy(true)`
    /// (`ProcessInstanceMapper.mapProcessInstanceModificationMoveBatchInstruction`).
    ///
    /// Up-front 400s (no batch minted), matching Zeebe's
    /// `validateModifyProcessInstanceBatchOperationRequest`: an empty
    /// `moveInstructions`, a blank source/target element id, and the filter
    /// contract violation of supplying BOTH the deprecated
    /// `batchOperationId` and `batchOperationKey`.
    pub(crate) async fn modify_process_instances_batch_operation_impl(
        &self,
        body: &models::ProcessInstanceModificationBatchOperationRequest,
    ) -> Result<apis::process_instance::ModifyProcessInstancesBatchOperationResponse, ()> {
        use apis::process_instance::ModifyProcessInstancesBatchOperationResponse as Resp;
        let bad_request = |detail: String| {
            Ok(Resp::Status400_TheProcessInstanceBatchOperationFailed(
                rejection(ProblemKind::InvalidArgument, detail),
            ))
        };
        // The filter schema (spec/process-instances.yaml) deprecates
        // `batchOperationId` in favour of `batchOperationKey` and requires a
        // 400 when BOTH are supplied — the same contract the migration
        // endpoint enforces.
        if let Some(detail) = conflicting_batch_operation_filter(&body.filter) {
            return bad_request(detail);
        }
        // Zeebe `ERROR_MESSAGE_EMPTY_ATTRIBUTE.formatted("moveInstructions")`.
        if body.move_instructions.is_empty() {
            return bad_request("No moveInstructions provided.".to_string());
        }
        // Zeebe `validateMoveBatchInstructions`: every instruction needs a
        // non-blank source and target element id.
        if body
            .move_instructions
            .iter()
            .any(|m| m.source_element_id.trim().is_empty())
        {
            return bad_request("No sourceElementId provided.".to_string());
        }
        if body
            .move_instructions
            .iter()
            .any(|m| m.target_element_id.trim().is_empty())
        {
            return bad_request("No targetElementId provided.".to_string());
        }
        let move_instructions: Vec<nanobpmn_engine_core::MoveInstruction> = body
            .move_instructions
            .iter()
            .map(|m| nanobpmn_engine_core::MoveInstruction {
                source: nanobpmn_engine_core::MoveSource::ById(m.source_element_id.clone()),
                target_element_id: m.target_element_id.clone(),
                ancestor_scope: nanobpmn_engine_core::AncestorScopeInstruction::Inferred,
                variable_instructions: Vec::new(),
            })
            .collect();
        let op_type = models::BatchOperationTypeEnum::ModifyProcessInstance;
        // Modification honours the supplied filters; `state` is overridden to
        // ACTIVE by the matcher (only ACTIVE instances can be modified).
        let items = match self
            .cluster_batch_selection_keys(
                &body.filter,
                ProcessInstanceStatePolicy::ActiveOnly,
                BatchHierarchyPolicy::HonourFilters,
            )
            .await
        {
            Ok(keys) => keys,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        batch_selection_unavailable(detail),
                    ),
                );
            }
        }
        .into_iter()
        .map(BatchItem::process_instance)
        .collect();
        let key = self.drive_process_instance_batch(op_type, items, move |server, instance| {
            let move_instructions = move_instructions.clone();
            async move {
                match server
                    .modify_instance_core(
                        instance,
                        falcon::ModifyInstanceInstructions {
                            move_instructions,
                            ..Default::default()
                        },
                    )
                    .await
                {
                    ModifyInstanceOutcome::Modified => Ok(()),
                    ModifyInstanceOutcome::BadRequest(d)
                    | ModifyInstanceOutcome::NotFound(d)
                    | ModifyInstanceOutcome::Conflict(d)
                    | ModifyInstanceOutcome::Unavailable(d)
                    | ModifyInstanceOutcome::Internal(d)
                    | ModifyInstanceOutcome::Forbidden(d) => Err(d),
                }
            }
        });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }

    /// `POST /v2/process-instances/incident-resolution` — mint a `RESOLVE_INCIDENT`
    /// batch operation over every ACTIVE incident of the process instances
    /// matched by the request filter and resolve each one (#1863).
    pub(crate) async fn resolve_incidents_batch_operation_impl(
        &self,
        req: &models::ProcessInstanceIncidentResolutionBatchOperationRequest,
    ) -> Result<apis::process_instance::ResolveIncidentsBatchOperationResponse, ()> {
        use apis::process_instance::ResolveIncidentsBatchOperationResponse as Resp;
        let op_type = models::BatchOperationTypeEnum::ResolveIncident;
        // Incident resolution honours the call-activity hierarchy filters; `state`
        // is ignored/overridden to ACTIVE by the matcher (spec §416-418).
        // The matched instances' ACTIVE incidents come from every owner
        // (#3282), alongside the selection itself.
        let selected = match self
            .cluster_batch_selection(
                &req.filter,
                ProcessInstanceStatePolicy::ActiveOnly,
                BatchHierarchyPolicy::HonourFilters,
                true,
            )
            .await
        {
            Ok(facts) => facts,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        batch_selection_unavailable(detail),
                    ),
                );
            }
        };
        // The items are the ACTIVE incidents of the matched instances (Zeebe:
        // one item per incident key), each resolved through the single-incident
        // `resolve_incident_core` with the request's `operationReference` (#1863).
        let mut items: Vec<BatchItem> = selected
            .into_iter()
            .flat_map(|f| {
                let instance = f.key;
                f.active_incident_keys
                    .into_iter()
                    .map(move |incident| BatchItem {
                        item_key: incident,
                        process_instance_key: Some(instance),
                    })
            })
            .collect();
        items.sort_unstable_by_key(|item| item.item_key);
        let operation_reference = req.operation_reference;
        let key =
            self.drive_process_instance_batch(op_type, items, move |server, incident| async move {
                match server
                    .resolve_incident_core(incident, operation_reference)
                    .await
                {
                    ResolveIncidentOutcome::Resolved => Ok(()),
                    ResolveIncidentOutcome::NotFound(d)
                    | ResolveIncidentOutcome::NotResolvable(d)
                    | ResolveIncidentOutcome::Unavailable(d)
                    | ResolveIncidentOutcome::Internal(d)
                    | ResolveIncidentOutcome::Forbidden(d) => Err(d),
                }
            });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }
}
