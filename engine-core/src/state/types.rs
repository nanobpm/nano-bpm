//! State record types and key machinery.
//!
//! [`State`] is the engine's working memory together with every record type an
//! [`crate::Event`] payload embeds. This is the data-model half of the `state`
//! module: it **never references [`crate::event`]**, so both `event` and the
//! applier ([`super::apply`]) can depend on it without forming a cycle.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::model::{ElementId, IncomingFlow, ProcessDefinition, Value};
use crate::shared_map::{SharedMap, SharedQueue, SharedSet};
use crate::state::ended_elements::EndedElements;

/// A globally-unique identifier for instances, element instances and jobs.
///
/// Following Zeebe, the high [`PARTITION_BITS`] bits encode the id of the
/// partition that minted the key and the low [`LOCAL_BITS`] bits are a
/// per-partition monotonic counter. This makes every key globally unique across
/// partitions *and* self-routing: the owning partition is recoverable with
/// [`partition_of`]. A single-partition engine uses partition id `0`, so its
/// keys are just `1, 2, 3, …` (identical to the pre-partitioning scheme).
pub type Key = u64;

/// Number of high bits in a [`Key`] reserved for the partition id (Zeebe uses
/// the same split). `PARTITION_BITS + LOCAL_BITS == 64`.
pub const PARTITION_BITS: u32 = 13;
/// Number of low bits in a [`Key`] holding the per-partition local counter.
pub const LOCAL_BITS: u32 = 64 - PARTITION_BITS;
/// Mask selecting the local-counter portion of a [`Key`].
pub const LOCAL_MASK: u64 = (1u64 << LOCAL_BITS) - 1;
/// Largest partition id representable in a [`Key`].
pub const MAX_PARTITION_ID: u64 = (1u64 << PARTITION_BITS) - 1;

/// Extracts the id of the partition that minted `key` (its high bits).
#[inline]
pub const fn partition_of(key: Key) -> u64 {
    key >> LOCAL_BITS
}

/// Extracts the per-partition local counter portion of `key` (its low bits).
#[inline]
pub const fn local_of(key: Key) -> u64 {
    key & LOCAL_MASK
}

/// Composes a [`Key`] from a partition id and a local counter value.
#[inline]
pub const fn compose_key(partition_id: u64, local: u64) -> Key {
    (partition_id << LOCAL_BITS) | (local & LOCAL_MASK)
}

/// Stable 64-bit FNV-1a hash of `bytes`. Deterministic across processes,
/// architectures and restarts (unlike the standard-library `DefaultHasher`,
/// which is randomly seeded), so every node in a cluster derives the same
/// placement for the same input.
#[inline]
pub const fn stable_hash(bytes: &[u8]) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    let mut i = 0;
    while i < bytes.len() {
        hash ^= bytes[i] as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
        i += 1;
    }
    hash
}

/// Partition that owns the message subscription for `correlation_key` in a
/// `num_partitions`-wide cluster (Zeebe-style placement: a subscription and a
/// published message land on the same partition iff they share a correlation
/// key). Deterministic via [`stable_hash`]. With `num_partitions == 1` this is
/// always partition `0`, so a single-partition host behaves exactly as before.
#[inline]
pub fn subscription_partition(correlation_key: &str, num_partitions: u64) -> u64 {
    if num_partitions <= 1 {
        return 0;
    }
    stable_hash(correlation_key.as_bytes()) % num_partitions
}

/// Lifecycle state of a process instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ProcessInstanceState {
    Active,
    Completed,
    /// Cancelled by an operator before completing: every token was discarded.
    /// Terminal, like `Completed`, but reached via [`crate::Command::CancelInstance`].
    Terminated,
    /// Cancellation is in progress but one or more user tasks are running their
    /// `canceling` task listeners (ADR 0037 §6). The instance's other tokens are
    /// already discarded; it transitions to `Terminated` once the last canceling
    /// chain drains. Not a resting state a listener-free instance ever reaches,
    /// so the ordinary synchronous cancel path is unchanged.
    Terminating,
    /// Suspended by an operator ([`crate::Command::SuspendInstance`]). A
    /// suspended instance makes no progress: its jobs are not activatable and
    /// its timers/other triggers do not fire, but it retains all its runtime
    /// state. Resuming ([`crate::Command::ResumeInstance`]) returns it to
    /// `Active` with its exact prior running state. Only reachable from `Active`
    /// (the sole valid live-transition source); terminal states reject
    /// suspension. Tracked alongside [`ProcessInstance::suspended_at`], which
    /// records the most-recent suspension instant.
    Suspended,
}

impl ProcessInstanceState {
    /// The states that count as a *live* instance for resource deletion
    /// (#1954): the single source of truth shared by the engine's
    /// deploy-partition check and the server's cluster-wide check.
    pub const LIVE_FOR_DELETION: [ProcessInstanceState; 3] = [
        ProcessInstanceState::Active,
        ProcessInstanceState::Suspended,
        ProcessInstanceState::Terminating,
    ];

    /// Whether an instance in this state blocks deleting its definition.
    pub fn blocks_resource_deletion(self) -> bool {
        let mut i = 0;
        while i < Self::LIVE_FOR_DELETION.len() {
            if Self::LIVE_FOR_DELETION[i] == self {
                return true;
            }
            i += 1;
        }
        false
    }
}

#[cfg(test)]
mod live_for_deletion_tests {
    use super::ProcessInstanceState as S;

    #[test]
    fn live_for_deletion_is_exactly_the_non_terminal_states() {
        for s in [
            S::Active,
            S::Suspended,
            S::Terminating,
            S::Completed,
            S::Terminated,
        ] {
            let expected = !matches!(s, S::Completed | S::Terminated);
            assert_eq!(s.blocks_resource_deletion(), expected, "{s:?}");
        }
    }
}

/// An event-based gateway's recorded trigger (#2004): the catch whose event
/// fired and the element instance key its direct activation uses. See
/// `docs/adr/0067-event-gateway-runtime-latch.md` for the arbitration and
/// pre-/post-latch replay contract.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GatewayTrigger {
    pub catch_element_id: ElementId,
    pub catch_element_instance_key: Key,
    /// The winning event's payload (#2047 review), snapshotted at trigger
    /// time and written LOCAL to the catch element instance when it
    /// activates; its listeners, output mappings and propagation read it
    /// from there. Additive (`serde(default)`). Replay contract: ADR 0067.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub variables: BTreeMap<String, crate::Value>,
}

/// Arrivals at one parallel join, counted per identified incoming flow. The
/// single implementation of Zeebe's taken-sequence-flow bookkeeping (#1233): the
/// state applier and the engine's fire decision both go through it.
///
/// Kept sorted by flow with no zero counts, so its serialized form is
/// deterministic.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FlowArrivals(Vec<(IncomingFlow, usize)>);

impl FlowArrivals {
    /// Count one more token over `flow`.
    pub fn record(&mut self, flow: &IncomingFlow) {
        self.add(flow, 1);
    }

    /// Record `tokens` arrivals over `flow` at once.
    pub fn add(&mut self, flow: &IncomingFlow, tokens: usize) {
        if tokens == 0 {
            return;
        }
        match self.0.binary_search_by(|(f, _)| f.cmp(flow)) {
            Ok(i) => self.0[i].1 += tokens,
            Err(i) => self.0.insert(i, (flow.clone(), tokens)),
        }
    }

    /// How many distinct incoming flows have at least one waiting token.
    pub fn distinct_flows(&self) -> usize {
        self.0.len()
    }

    /// Tokens waiting on `flow`.
    pub fn count(&self, flow: &IncomingFlow) -> usize {
        self.0
            .binary_search_by(|(f, _)| f.cmp(flow))
            .map_or(0, |i| self.0[i].1)
    }

    /// The join fired: consume one token per flow and keep the surplus for the
    /// next activation (Zeebe's "Tetris principle").
    pub fn consume_one_each(&mut self) {
        for (_, count) in &mut self.0 {
            *count -= 1;
        }
        self.0.retain(|(_, count)| *count > 0);
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every counted flow with its token count, in flow order.
    pub fn iter(&self) -> impl Iterator<Item = (&IncomingFlow, usize)> {
        self.0.iter().map(|(f, c)| (f, *c))
    }

    /// Rename element ids inside the flow identities (process migration),
    /// merging flows that collapse onto the same identity.
    pub fn remap(&mut self, mut remap_id: impl FnMut(&mut ElementId)) {
        let old = std::mem::take(&mut self.0);
        for (mut flow, count) in old {
            remap_id(&mut flow.from);
            self.add(&flow, count);
        }
    }
}

/// The identity of one join's bookkeeping: the join gateway **in one runtime
/// flow-scope instance** (#1580). Zeebe counts a join's taken sequence flows
/// per flow-scope instance, so two live instances of the same scope (two
/// multi-instance children, an embedded sub-process entered by two concurrent
/// tokens, concurrent non-interrupting event sub-process executions) each own
/// an independent join: one execution's arrival can never satisfy another's.
///
/// `scope` is the enclosing flow-scope element instance (`0` = process root).
/// Serialized (within the join maps) as a list of `{scope, element_id, value}`
/// entries; see [`join_map_serde`] for the legacy element-keyed form.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JoinKey {
    pub scope: Key,
    pub element_id: ElementId,
}

impl JoinKey {
    pub fn new(scope: Key, element_id: impl Into<ElementId>) -> Self {
        Self {
            scope,
            element_id: element_id.into(),
        }
    }

    /// `element_id`'s join in the process root scope.
    pub fn root(element_id: impl Into<ElementId>) -> Self {
        Self::new(0, element_id)
    }
}

/// The placeholder scope a legacy (pre-#1580) element-keyed join entry decodes
/// with. [`ProcessInstance::resolve_legacy_join_scopes`] replaces it with the
/// real flow scope on load, and the state applier resolves a legacy event's
/// missing scope ([`ProcessInstance::collapse_legacy_join`]); it never survives
/// into a running engine.
pub const UNRESOLVED_JOIN_SCOPE: Key = Key::MAX;

/// Serde for the `BTreeMap<JoinKey, V>` join maps (#1580). Serializes as a list
/// of `{scope, element_id, value}` entries sorted by key (deterministic bytes).
/// Deserializes either that list or the legacy (pre-#1580) JSON object keyed
/// by element id, whose entries take [`UNRESOLVED_JOIN_SCOPE`] until
/// [`ProcessInstance::resolve_legacy_join_scopes`] runs.
#[cfg(feature = "serde")]
pub mod join_map_serde {
    use std::collections::BTreeMap;
    use std::fmt;
    use std::marker::PhantomData;

    use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
    use serde::ser::{Serialize, SerializeSeq, Serializer};

    use super::{JoinKey, UNRESOLVED_JOIN_SCOPE};
    use crate::model::ElementId;

    #[derive(serde::Serialize)]
    struct EntryRef<'a, V> {
        scope: u64,
        element_id: &'a str,
        value: &'a V,
    }

    #[derive(serde::Deserialize)]
    struct Entry<V> {
        scope: u64,
        element_id: ElementId,
        value: V,
    }

    pub fn serialize<S: Serializer, V: Serialize>(
        map: &BTreeMap<JoinKey, V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        // A `BTreeMap` iterates in key order already, so entries stream
        // straight to the serializer without an intermediate collection
        // (#4398): the encoded bytes are those of the former sorted copy.
        let mut seq = serializer.serialize_seq(Some(map.len()))?;
        for (key, value) in map {
            seq.serialize_element(&EntryRef {
                scope: key.scope,
                element_id: &key.element_id,
                value,
            })?;
        }
        seq.end()
    }

    pub fn deserialize<'de, D, V>(deserializer: D) -> Result<BTreeMap<JoinKey, V>, D::Error>
    where
        D: Deserializer<'de>,
        V: Deserialize<'de>,
    {
        struct JoinMapVisitor<V>(PhantomData<V>);
        impl<'de, V: Deserialize<'de>> Visitor<'de> for JoinMapVisitor<V> {
            type Value = BTreeMap<JoinKey, V>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a list of join entries or a legacy element-keyed join map")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut map = BTreeMap::new();
                while let Some(Entry {
                    scope,
                    element_id,
                    value,
                }) = seq.next_element::<Entry<V>>()?
                {
                    map.insert(JoinKey { scope, element_id }, value);
                }
                Ok(map)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let mut map = BTreeMap::new();
                while let Some((element_id, value)) = access.next_entry::<ElementId, V>()? {
                    map.insert(
                        JoinKey {
                            scope: UNRESOLVED_JOIN_SCOPE,
                            element_id,
                        },
                        value,
                    );
                }
                Ok(map)
            }
        }
        deserializer.deserialize_any(JoinMapVisitor(PhantomData))
    }
}

impl ProcessInstance {
    /// How many of `join`'s incoming flows have been taken: identified flows
    /// with a waiting token plus unidentified arrivals (each counted as one
    /// flow).
    pub fn join_flows_taken(&self, join: &JoinKey) -> usize {
        self.join_flow_arrivals
            .get(join)
            .map_or(0, FlowArrivals::distinct_flows)
            + self.join_counts.get(join).copied().unwrap_or(0)
    }

    /// Every join key holding bookkeeping (arrivals, unidentified counts or an
    /// open join instance), sorted and de-duplicated.
    pub fn join_keys(&self) -> Vec<JoinKey> {
        let mut keys: Vec<JoinKey> = self
            .join_counts
            .keys()
            .chain(self.join_flow_arrivals.keys())
            .chain(self.join_instances.keys())
            .cloned()
            .collect();
        keys.sort();
        keys.dedup();
        keys
    }

    /// Collapse every slot of `element_id` into the single element-wide slot a
    /// **legacy** (pre-#1580) record addresses, and return its key.
    ///
    /// Before #1580 each join element had exactly one slot, so a scope-less
    /// record (or a legacy migration) must see the element's bookkeeping as one
    /// slot — exactly what loading the matching legacy snapshot produces. The
    /// slot keeps the scope of its open join instance (the smallest
    /// element-instance key wins, as legacy migration merging did); with no
    /// open instance its scope is unknown ([`UNRESOLVED_JOIN_SCOPE`]) until the
    /// next `ParallelJoinOpened` or a load resolves it.
    pub fn collapse_legacy_join(&mut self, element_id: &str) -> JoinKey {
        let keys: Vec<JoinKey> = self
            .join_keys()
            .into_iter()
            .filter(|k| k.element_id == element_id)
            .collect();
        let open = keys
            .iter()
            .filter_map(|k| self.join_instances.get(k).map(|eik| (*eik, k.scope)))
            .min();
        let target = JoinKey::new(
            open.map_or(UNRESOLVED_JOIN_SCOPE, |(_, scope)| scope),
            element_id,
        );
        let mut count = 0usize;
        let mut arrivals = FlowArrivals::default();
        for key in &keys {
            count += self.join_counts.remove(key).unwrap_or(0);
            if let Some(a) = self.join_flow_arrivals.remove(key) {
                for (flow, n) in a.iter() {
                    arrivals.add(flow, n);
                }
            }
            self.join_instances.remove(key);
        }
        if count > 0 {
            self.join_counts.insert(target.clone(), count);
        }
        if !arrivals.is_empty() {
            self.join_flow_arrivals.insert(target.clone(), arrivals);
        }
        if let Some((eik, _)) = open {
            self.join_instances.insert(target.clone(), eik);
        }
        target
    }

    /// Move every [`UNRESOLVED_JOIN_SCOPE`] entry of `element_id` onto `scope`
    /// (merging into any entry already there).
    pub fn rekey_unresolved_join(&mut self, element_id: &str, scope: Key) {
        let from = JoinKey::new(UNRESOLVED_JOIN_SCOPE, element_id);
        let to = JoinKey::new(scope, element_id);
        if let Some(n) = self.join_counts.remove(&from) {
            *self.join_counts.entry(to.clone()).or_insert(0) += n;
        }
        if let Some(arrivals) = self.join_flow_arrivals.remove(&from) {
            let slot = self.join_flow_arrivals.entry(to.clone()).or_default();
            for (flow, n) in arrivals.iter() {
                slot.add(flow, n);
            }
        }
        if let Some(eik) = self.join_instances.remove(&from) {
            self.join_instances.insert(to, eik);
        }
    }

    /// Resolve the scope of every legacy (pre-#1580) element-keyed join entry
    /// decoded from an old snapshot: the scope of the open join instance
    /// holding it (`scopes`, root when absent), as each element had exactly one
    /// slot. Run wherever a snapshot instance is loaded; a no-op otherwise.
    pub fn resolve_legacy_join_scopes(&mut self) {
        let unresolved: Vec<ElementId> = self
            .join_keys()
            .into_iter()
            .filter(|k| k.scope == UNRESOLVED_JOIN_SCOPE)
            .map(|k| k.element_id)
            .collect();
        for element_id in unresolved {
            let scope = self
                .join_instances
                .get(&JoinKey::new(UNRESOLVED_JOIN_SCOPE, element_id.as_str()))
                .and_then(|eik| self.scopes.get(eik).copied())
                .unwrap_or(0);
            self.rekey_unresolved_join(&element_id, scope);
        }
    }
}

impl ProcessInstanceState {
    /// A stable, Camunda-style uppercase label for this state, used in error
    /// messages describing an illegal lifecycle transition.
    pub fn as_str(self) -> &'static str {
        match self {
            ProcessInstanceState::Active => "ACTIVE",
            ProcessInstanceState::Completed => "COMPLETED",
            ProcessInstanceState::Terminated => "TERMINATED",
            ProcessInstanceState::Terminating => "TERMINATING",
            ProcessInstanceState::Suspended => "SUSPENDED",
        }
    }
}

/// Lifecycle state of a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JobState {
    /// Created and activatable: available for a worker to activate. A job is
    /// also back in this state once its activation lock expires.
    Created,
    /// Activated and locked to a worker until its `deadline`. While locked it
    /// cannot be activated by another worker. Leased completion requires its token.
    Activated,
    /// Failed with no retries left: an incident was raised and the job is parked.
    /// It is neither activatable nor completable. Updating its retries
    /// ([`crate::Command::UpdateJobRetries`]) and then resolving the incident
    /// ([`crate::Command::ResolveIncident`]) returns it to `Created`.
    Failed,
    /// Consumed by a thrown business error: the job is terminal (the error was
    /// either caught by a boundary event or raised an incident).
    Errored,
    /// Cancelled because its activity was interrupted by a boundary event (here,
    /// an interrupting timer boundary event firing). Terminal: the job is neither
    /// activatable nor completable.
    Canceled,
    /// Completed by a worker.
    Completed,
}

impl JobState {
    /// Whether the job is still live (not terminal): `Created`, `Activated`
    /// or `Failed` (parked on an incident).
    pub fn is_live(self) -> bool {
        matches!(self, Self::Created | Self::Activated | Self::Failed)
    }
}

/// What a job represents. Ordinary service-task jobs are [`JobKind::BpmnElement`]
/// (the default, so records serialized before this field existed load as such);
/// [`JobKind::ExecutionListener`] jobs are the sequential execution-listener
/// chain that runs on an element's activation/completion transition (ADR 0037).
/// A listener job carries the transition it fires on, its 0-based position in
/// the element's listener list, and the element's enclosing scope (so the next
/// listener or the resumed lifecycle transition can be driven on completion).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JobKind {
    /// An ordinary job that backs a service task (or ad-hoc agent).
    #[default]
    BpmnElement,
    /// A job for one execution listener in an element's sequential chain.
    ExecutionListener {
        event_type: crate::model::ListenerEventType,
        index: usize,
        scope: Key,
    },
    /// A job for one task listener in a user task's sequential chain (ADR 0037
    /// §6). Carries the transition it fires on, its 0-based position in the
    /// user task's listener list (filtered to this event type), and the user
    /// task whose deferred transition it gates.
    TaskListener {
        event_type: crate::model::TaskListenerEventType,
        index: usize,
        user_task_key: Key,
    },
}

/// A job created for a service task, awaiting activation and completion.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Job {
    pub key: Key,
    pub instance_key: Key,
    /// The element instance that is parked waiting on this job.
    pub element_instance_key: Key,
    pub element_id: ElementId,
    pub job_type: String,
    pub state: JobState,
    /// Name of the worker holding the activation lock, if any — **except** on a
    /// terminal, incident-bearing park (`Failed`/`Errored`), where it is retained
    /// as the *last activating* worker for incident attribution (Zeebe parity), so
    /// a non-empty value on such a record is historical, not an active lock. It is
    /// cleared when the job returns to the activatable pool (`JobLockExpired`, or a
    /// `JobFailed` with retries remaining).
    pub worker: Option<String>,
    /// Logical instant at which the current activation lock expires, if locked.
    /// Compared against the caller-supplied `now`; the engine never reads a
    /// wall clock itself.
    pub deadline: Option<u64>,
    /// Logical instant at which the current activation lock was acquired, if
    /// locked (the `now` carried on the activating `ActivateJobs` command).
    /// Cleared whenever the lock is released. `None` for a job that is not
    /// currently activated, or for records serialized before this field existed.
    #[cfg_attr(feature = "serde", serde(default))]
    pub activated_at: Option<u64>,
    /// The lock duration the job was activated with (the activating command's
    /// `timeout`), frozen at activation. Unlike `deadline - activated_at`, this
    /// is immune to later `UpdateJobTimeout` lock extensions (which move
    /// [`Job::deadline`] but not the originally-requested timeout), so it always
    /// reflects what the worker asked for. Cleared when the lock is released;
    /// `None` when not activated or for pre-field records.
    #[cfg_attr(feature = "serde", serde(default))]
    pub activation_timeout: Option<u64>,
    /// Opaque per-activation token, issued only when the worker opts into leasing.
    /// Every job kind supports leases. The token survives failure/timeout and
    /// fences stale lifecycle commands until a leasing activation replaces it.
    /// Non-leasing workers cannot activate a previously leased job.
    /// Persistence accepts historical numeric tokens; public commands use strings.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(
        feature = "serde",
        serde(deserialize_with = "crate::lease::deserialize_optional")
    )]
    pub lease_token: Option<String>,
    /// Once authoritatively activated, this job stays in the durable domain
    /// across expiry and failure, even without a fencing token.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub durable_activation: bool,
    /// Whether this job has ever been activated. Completion is permitted for any
    /// job that has been activated at least once and is not yet completed —
    /// regardless of which worker currently holds (or held) the lock. This is
    /// what lets a slow worker still complete a job whose lock expired and was
    /// re-activated by someone else.
    pub activated: bool,
    /// Remaining retries. Set to [`DEFAULT_JOB_RETRIES`] when the job is created
    /// and updated by `FailJob`. A failure that drops it to zero raises an
    /// incident and parks the job ([`JobState::Failed`]).
    pub retries: i32,
    /// Activation priority (any `i32`, higher first), resolved
    /// from the element's or the process's `zeebe:jobPriorityDefinition` at job
    /// creation. Higher priority is activated first; equal priorities fall back
    /// to oldest-first (key order). `UpdateJob` can change it.
    #[cfg_attr(feature = "serde", serde(default = "default_job_priority"))]
    pub priority: i32,
    /// The logical instant the job was created (the `now` carried on the creating
    /// command), in milliseconds since the Unix epoch. Used to observe activation
    /// age. `0` for jobs created before the engine carried this field.
    #[cfg_attr(feature = "serde", serde(default))]
    pub created_at: u64,
    /// What this job represents (ordinary element job vs execution-listener job).
    /// Defaults to [`JobKind::BpmnElement`] for records serialized before
    /// execution listeners existed, so ordinary jobs are unaffected.
    #[cfg_attr(feature = "serde", serde(default))]
    pub kind: JobKind,
    /// The last worker-reported failure/thrown-error message (Zeebe job
    /// `errorMessage`, #1327), limited by [`crate::limit_error_message`]. Retained
    /// on the job so it survives a compaction-floor read-model rebuild, which
    /// re-seeds the row from engine state rather than the (compacted) events.
    /// `None` until the first `JobFailed`/`JobErrorThrown`, and for records
    /// serialized before this field existed.
    #[cfg_attr(feature = "serde", serde(default))]
    pub error_message: Option<String>,
    /// The last thrown error code (Zeebe job `errorCode`, #1327), from
    /// `JobErrorThrown`. Retained for the same compaction-floor-rebuild reason as
    /// [`Job::error_message`]. `None` until the first thrown error, and for
    /// pre-field records.
    #[cfg_attr(feature = "serde", serde(default))]
    pub error_code: Option<String>,
    /// Whether the last `JobFailed`/`JobErrorThrown` left the job with retries > 0
    /// (Zeebe exporter `jobFailedWithRetriesLeft`, #1327). Retained for the same
    /// rebuild-durability reason. `false` until the first fail/thrown error, and
    /// for pre-field records.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub has_failed_with_retries_left: bool,
    /// Camunda 8 v2 `retryBackOff` (#933): the logical instant (ms) before
    /// which this job — failed with retries left and a positive backoff — is
    /// not activatable. Set from [`crate::Event::JobFailed`], cleared on the
    /// next activation. `None` = no pending backoff (and for pre-field
    /// records).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub retry_backoff_until: Option<u64>,
    /// The settlements this job has already consumed (#1181): each lease token
    /// (per-activation fence) that settled it, with the outcome. This is the
    /// replay fence for a **live** job — unlike the bounded
    /// [`State::settled_jobs`] ledger it is never evicted while the job lives,
    /// so a retryable failure's replay is still answered idempotently after the
    /// ledger entry aged out, and a recorded token asserting a different
    /// outcome is rejected instead of settling the same activation twice.
    /// Populated by the same replicated `JobSettlementRecorded` event that
    /// feeds the ledger. `serde(default)`: jobs serialized before #1181 load
    /// with no consumed settlements.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub settled_tokens: Vec<JobSettlement>,
    /// Timing of the job's first terminal transition (#1440): the
    /// `JobCompleted`/`JobCanceled` instant and the deadline the job held just
    /// before it (Camunda keeps the last projected deadline on a completed /
    /// canceled job). The engine retains a terminal job until its owning
    /// instance is evicted, so a snapshot can carry a COMPLETED job of a still-
    /// active instance; this is what lets a snapshot-seeded read model recover
    /// `endTime`/`lastUpdateTime`/`deadline` without the (compacted) events.
    /// `None` while the job is live, and for jobs that went terminal before
    /// this field existed or via a pre-field event with no instant.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub terminal_end: Option<JobTerminalEnd>,
    /// Mapping-time secret-reference provenance (#1640): which value paths of
    /// the job's input-mapping targets hold a TRUSTED `camunda.secrets.<name>`
    /// reference, and which names. Copied from [`crate::Event::JobCreated`].
    /// Only paths and secret NAMES are stored — never plaintext. Empty (resolve
    /// nothing — fail closed) for jobs created before this field existed.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub secret_provenance: Vec<SecretProvenance>,
}

/// One trusted secret-reference site of a job's input mappings (#1640): the
/// dotted input-mapping target `path` (e.g. `token`, `payload.auth`) and the
/// secret names whose `camunda.secrets.<name>` references the mapping
/// structurally delivered there from a trusted source (a literal
/// `camunda.secrets.<name>` path or a direct read of a `SECRET_REFERENCE`
/// cluster variable — [`crate::feel::eval_with_provenance`]). Host-side
/// activation resolves only these names, only inside this path.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SecretProvenance {
    /// The dotted input-mapping target path.
    pub path: String,
    /// The trusted secret names (sorted).
    pub secrets: Vec<String>,
}

/// See [`Job::terminal_end`] (#1440).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JobTerminalEnd {
    /// Logical instant (ms since the Unix epoch) of the terminal transition.
    pub at: u64,
    /// The activation-lock deadline the job held when it went terminal.
    pub deadline: Option<u64>,
}

impl Job {
    /// Whether this job's current activation lock is journaled (replicated):
    /// leased or durably activated. The SINGLE predicate for soft-vs-durable
    /// lock state — used both to pick which deadlines a cascade stamps and to
    /// decide whether `job_terminal_deadline` reads the replicated lock or the
    /// stamp, so the two can never disagree (#1856 review). It deliberately
    /// reads live lock state, not model-derived eligibility: a soft-activated
    /// job migrated onto an agent-marked element is still a soft lock.
    pub fn has_replicated_lock(&self) -> bool {
        self.lease_token.is_some() || self.durable_activation
    }

    /// The activating worker as a durable **attribution**, or `None` when there
    /// is none. An *empty* worker string (`Some("")`) is not an attribution: it
    /// normalizes to `None` here so a terminal event captured from this job
    /// (`JobCompleted` / `JobFailed` / `JobErrorThrown`) never carries `Some("")`.
    ///
    /// The `JobActivated` reducer already normalizes an empty worker at the
    /// source, so a *freshly-activated* job can never hold `Some("")`. This guard
    /// closes the remaining path: a job **restored from a snapshot written before
    /// that normalization existed** can still carry `Some("")`, which would
    /// otherwise be captured verbatim into a terminal event and stamped as an
    /// empty attribution downstream (#1191). Likewise the digest-recovery
    /// sentinel [`crate::engine::LEASE_DIGEST_WORKER`] is a placeholder, not a
    /// worker, and is never attributed (#963). Single source for the three terminal
    /// capture sites in the engine, so the invariant cannot drift between them.
    pub fn attribution_worker(&self) -> Option<String> {
        self.worker
            .clone()
            .filter(|w| !w.is_empty() && w != crate::engine::LEASE_DIGEST_WORKER)
    }
}

/// The job-activation priority of a record that carries none: the default when
/// it was written. It stays 50 so an old journal replays unchanged (#4663); a
/// new job that declares no priority gets the engine's current default, 0 as in
/// Camunda.
pub const DEFAULT_JOB_PRIORITY: i32 = 50;

/// serde default for [`Job::priority`] / [`crate::Event::JobCreated`] on records
/// serialized before the field existed.
pub fn default_job_priority() -> i32 {
    DEFAULT_JOB_PRIORITY
}

/// serde default for `true`-by-default boolean fields (BPMN
/// `cancelRemainingInstances`) on records serialized before the field existed.
#[cfg(feature = "serde")]
pub fn default_true() -> bool {
    true
}

/// The ordering position of an activatable job in the per-type index: highest
/// priority first (stored negated so a `BTreeSet`'s ascending order yields it
/// first), then lowest key (oldest-first — keys are monotonic with creation
/// within a partition — as the SLA/age tiebreak).
///
/// The negation is computed in `i64` so it is **collision-free over the whole
/// accepted priority domain** (`i32::MIN..=i32::MAX`, see
/// [`crate::engine::expression::evaluate_job_priority`]): a plain `i32`
/// negation overflows at `i32::MIN`, and a saturating one maps both `i32::MIN`
/// and `i32::MIN + 1` to `i32::MAX`, letting an older minimum-priority job win
/// the key tiebreak over a newer, strictly-higher-priority one (#1398 review).
/// The index is in-memory only (rebuilt from `jobs` by [`resync_job_index`] /
/// [`restore_instance_snapshot`]), never persisted, so widening the stored key
/// is replay-safe.
#[inline]
pub fn activation_order(priority: i32, key: Key) -> (i64, Key) {
    (-i64::from(priority), key)
}

/// Retries a job starts with when first created.
pub const DEFAULT_JOB_RETRIES: i32 = 3;

/// serde default for [`Job::retries`] / [`crate::Event::JobCreated`] on records
/// serialized before the `retries` field existed on `JobCreated`.
#[cfg(feature = "serde")]
pub fn default_job_retries() -> i32 {
    DEFAULT_JOB_RETRIES
}

/// The in-flight lifecycle transition a user task is deferring while its task
/// listeners run (ADR 0037 §6). Held on [`UserTask::pending`] between the
/// command (or termination) that triggered the transition and the moment its
/// listener chain drains and the transition commits. Durable so replay and
/// failover resume the chain exactly; absent (the common case) for
/// listener-free user tasks, which transition synchronously and are
/// byte-identical to the pre-task-listener engine.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PendingUserTaskTransition {
    /// The transition being deferred (drives which listeners run and what final
    /// event commits).
    pub event_type: crate::model::TaskListenerEventType,
    /// Target assignee for an `Assigning` transition: `Some(name)` to assign,
    /// `None` to unassign. Ignored for other transitions.
    #[cfg_attr(feature = "serde", serde(default))]
    pub assignee: Option<String>,
    /// Normalised update fields for an `Updating` transition. Ignored otherwise.
    #[cfg_attr(feature = "serde", serde(default))]
    pub update: Option<PendingUserTaskUpdate>,
    /// Completion variables for a `Completing` transition, applied to the
    /// instance when the chain drains. Ignored otherwise.
    #[cfg_attr(feature = "serde", serde(default))]
    pub variables: BTreeMap<String, Value>,
    /// Corrections accumulated from listeners completed so far.
    #[cfg_attr(feature = "serde", serde(default))]
    pub corrections: crate::model::UserTaskCorrections,
    /// The transition's listener chain, pinned when the chain starts (#3277):
    /// the merged global + model-level listeners of `event_type`, so a
    /// global-listener CRUD change mid-chain never shifts the indices of the
    /// in-flight chain. Empty on records written before #3277 (and when the
    /// chain is re-derived), in which case the chain is read live.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub chain: Vec<crate::model::TaskListener>,
    /// The interrupting timer boundary whose firing started this `Canceling`
    /// chain (#3464): when the last chain the boundary deferred on drains,
    /// the boundary interrupts its element and takes its outgoing flow, like
    /// every other cancellation path that runs `canceling` listeners first.
    /// `None` for every other transition (and on older records). Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub interrupting_boundary: Option<BoundaryInterruptDeferral>,
}

/// An interrupting timer boundary interruption deferred behind the
/// `canceling` task-listener chains of the resting user tasks it interrupts
/// (#3464): the task's own element, or a sub-process / multi-instance body
/// the task is nested in.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct BoundaryInterruptDeferral {
    /// The interrupting boundary event whose flow is taken.
    pub boundary_element_id: ElementId,
    /// The element instance the boundary is attached to (the interrupted
    /// activity, or the multi-instance body).
    pub element_instance_key: Key,
    /// That element's id.
    pub element_id: ElementId,
}

/// The normalised update payload captured on a deferred `Updating` transition
/// (mirrors [`crate::Event::UserTaskUpdated`] fields).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PendingUserTaskUpdate {
    #[cfg_attr(feature = "serde", serde(default))]
    pub candidate_groups: Option<Vec<String>>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub candidate_users: Option<Vec<String>>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub due_date: Option<Option<String>>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub follow_up_date: Option<Option<String>>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub priority: Option<i32>,
}

/// Lifecycle state of a (native) user task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum UserTaskState {
    /// Created and available for a human to claim/complete.
    Created,
    /// Completed. Terminal: the parked token has resumed.
    Completed,
    /// Cancelled because its activity/instance was terminated. Terminal.
    Canceled,
}

/// A user task created for a `userTask` element, awaiting human completion.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UserTask {
    pub key: Key,
    pub instance_key: Key,
    /// The element instance that is parked waiting on this user task.
    pub element_instance_key: Key,
    pub element_id: ElementId,
    pub state: UserTaskState,
    /// The currently assigned user, if any.
    pub assignee: Option<String>,
    /// Candidate groups that may claim the task.
    pub candidate_groups: Vec<String>,
    /// Candidate users that may claim the task.
    pub candidate_users: Vec<String>,
    /// The due date (an ISO-8601 string), if set.
    pub due_date: Option<String>,
    /// The follow-up date (an ISO-8601 string), if set.
    pub follow_up_date: Option<String>,
    /// The task priority (0..=100); defaults to 50.
    pub priority: i32,
    /// The resolved numeric key of the task's form, if its
    /// `zeebe:formDefinition` declared a `formId` that resolved against a
    /// currently-deployed form (latest version) at creation. Surfaced as the v2
    /// user-task `formKey`; downstream `GetFormByKey` serves the schema. `None`
    /// when the task declares no embedded form (or its `formId` matched none).
    /// Snapshots written before form linkage load as `None`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub form_key: Option<Key>,
    /// The external form reference declared via `zeebe:formDefinition
    /// externalReference`, surfaced verbatim as the v2 user-task
    /// `externalFormReference`. `None` when the task declares no external form.
    /// Snapshots written before form linkage load as `None`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub external_form_reference: Option<String>,
    /// The logical instant the task was created (the `now` carried on the
    /// activating command), in milliseconds since the Unix epoch.
    pub created_at: u64,
    /// The lifecycle transition (if any) this user task is currently deferring
    /// while its task listeners run (ADR 0037 §6). `None` (the default, and the
    /// only value for listener-free user tasks) means no transition is in
    /// flight; serialized-before-task-listeners records load as `None`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub pending: Option<PendingUserTaskTransition>,
    /// The logical instant the task reached its terminal state (the
    /// `completed_at` / `canceled_at` of its first terminal event, #3026), so a
    /// snapshot-seeded read model derives the same `completionDate` as the
    /// event-driven projection. `None` while open, and for snapshots (or
    /// terminal events) written before this field existed.
    #[cfg_attr(feature = "serde", serde(default))]
    pub terminal_at: Option<u64>,
}
/// A running (or completed) process instance.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProcessInstance {
    pub key: Key,
    pub process_id: String,
    /// The unique key of the process **definition version** this instance was
    /// created on. Resolves the instance's executable definition through
    /// [`State::process_versions`], so the instance always runs the version it
    /// started on even after a newer version is redeployed (Zeebe parity).
    /// `0` for instances created before version pinning existed (or snapshots
    /// written before this field); [`State::definition_for`] falls back to the
    /// latest-by-id index for those. `serde(default)` for snapshot back-compat.
    #[cfg_attr(feature = "serde", serde(default))]
    pub process_definition_key: Key,
    pub state: ProcessInstanceState,
    /// The replicated terminal epoch ([`State::terminal_epoch`]) at which this
    /// instance reached a terminal state (`Completed` / `Terminated`), recorded
    /// by [`State::note_terminated`] in the same apply arm that set `state`.
    /// `0` while the instance is live (and for instances written before this
    /// field existed, via `serde(default)`). This is the **target-specific**
    /// replicated lifecycle-validity stamp the orphan-quarantine gate reads
    /// (#1574 review, review 5899722557): unlike the global epoch distance, it
    /// names THIS instance's terminal transition, so an unrelated instance
    /// completing between a stamp and its commitment is never misread as the
    /// target's termination. Replicated-only (derived in `apply_event`), so
    /// every replica records the identical value.
    #[cfg_attr(feature = "serde", serde(default))]
    pub terminated_epoch: u64,
    /// When this instance is currently `SUSPENDED`, the millisecond-since-epoch
    /// instant it most recently entered suspension (the `suspendedDate` surfaced
    /// on the REST result). `None` whenever the instance is not currently
    /// suspended — set on `ProcessInstanceSuspended`, cleared on
    /// `ProcessInstanceResumed` (and on any terminal transition). Moves in
    /// lockstep with `state == Suspended`. `serde(default)` so snapshots written
    /// before suspend/resume support deserialize as `None`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub suspended_at: Option<u64>,
    /// When the instance ended (`endDate`, #4791): the instant of the Raft entry
    /// that ended it, in milliseconds since the Unix epoch. The read model dates
    /// the end with the same instant, so a replica that answers from its engine
    /// reports what the projecting member does. `None` while the instance is
    /// live, without a Raft log, for an entry that carries no instant, and for
    /// an instance that ended before this field existed.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub ended_at: Option<u64>,
    /// The logical instant the instance was started (the `created_at` carried on
    /// the creating command), in milliseconds since the Unix epoch. This is the
    /// instance's start date. `0` for instances created before the engine
    /// recorded a start time.
    pub created_at: u64,
    /// User-defined tags associated with this instance. Empty for instances
    /// created before tags were supported.
    #[cfg_attr(feature = "serde", serde(default))]
    pub tags: Vec<String>,
    /// Optional user-defined business identifier for this instance. `None` for
    /// instances created without a business id or before business ids were
    /// supported.
    #[cfg_attr(feature = "serde", serde(default))]
    pub business_id: Option<String>,
    /// When this instance is a **child process instance** spawned by a call
    /// activity, the `processInstanceKey` of the calling (parent) instance and
    /// the element instance key of the spawning call-activity element (C8
    /// `parentProcessInstanceKey` / `parentElementInstanceKey`). Both `None` for
    /// a top-level instance (API/message/timer/signal start) and for instances
    /// created before native call activities existed (`serde(default)`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub parent_process_instance_key: Option<Key>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub parent_element_instance_key: Option<Key>,
    /// The `message_key` of the publication that STARTED this instance from a
    /// message start event (#2198), set by
    /// [`crate::Event::MessageStartEventCorrelated`]. Every message
    /// subscription the instance opens carries it, so the message partition
    /// never correlates the starting message back into the instance (Zeebe
    /// `existMessageCorrelation`) — even when that partition buffered the
    /// message before the instance existed. `None` for any other start and
    /// for snapshots written before #2198 (`serde(default)`, omitted when
    /// `None` so existing snapshots serialize byte-identically).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub start_message_key: Option<Key>,
    /// Currently-active element instances, keyed by element-instance key. An
    /// element instance is "active" from `ACTIVATED` until `COMPLETED`; a service
    /// task therefore stays here while its job is pending, as does a token parked
    /// on an incident. When this becomes empty the instance has no remaining
    /// tokens and is complete.
    pub active: BTreeMap<Key, ElementId>,
    /// Maps each active element instance to the element instance of the embedded
    /// sub-process that encloses it. Element instances in the process-level
    /// (root) scope are absent. Used to detect when a sub-process scope has
    /// drained (all its inner tokens consumed) and to terminate a scope when an
    /// error boundary interrupts it.
    pub scopes: BTreeMap<Key, Key>,
    /// When each active element instance started, as its `ElementActivating`
    /// recorded it (#4906): a read model seeded from a snapshot reports the
    /// real `startDate`. An element whose record carries no instant is absent.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub element_started_at: BTreeMap<Key, u64>,
    /// Process variables (used by exclusive-gateway conditions). Shared via `Arc`
    /// so activating a job (which snapshots the instance's variables) is a cheap
    /// refcount bump rather than a deep clone of the (up to 50 KB) decoded value
    /// tree. A mutation (`VariablesUpdated`) copies-on-write via `Arc::make_mut`.
    pub variables: Arc<BTreeMap<String, Value>>,
    /// For each open join: how many tokens have arrived over an *unidentified*
    /// flow (see [`Event::ParallelJoinTokenArrived`](crate::Event)'s `flow`):
    /// arrivals journaled before #1233 (#1237 for inclusive joins) and
    /// activations that did not come over a flow. A join counts each of these
    /// as one taken incoming flow; a firing clears them all.
    #[cfg_attr(feature = "serde", serde(with = "join_map_serde"))]
    pub join_counts: BTreeMap<JoinKey, usize>,
    /// For each open parallel- or inclusive-gateway join: arrivals per
    /// identified incoming flow (Zeebe's "number of taken sequence flows",
    /// #1233, #1237). Absent from
    /// pre-#1233 snapshots, hence `serde(default)`.
    #[cfg_attr(feature = "serde", serde(default, with = "join_map_serde"))]
    pub join_flow_arrivals: BTreeMap<JoinKey, FlowArrivals>,
    /// For each open parallel-gateway join: the element instance accumulating
    /// the arriving tokens.
    #[cfg_attr(feature = "serde", serde(with = "join_map_serde"))]
    pub join_instances: BTreeMap<JoinKey, Key>,
    /// The [`join_instances`](Self::join_instances) that are **parked**: they
    /// hold waiting tokens but have not activated (#1244). Zeebe keeps a join's
    /// waiting tokens as active sequence flows on the flow scope and writes no
    /// element-instance record until the join's guard accepts an activation.
    /// Nano parks those tokens on a key that is in `active` and `scopes`, so
    /// they keep the process instance and the enclosing scope alive and are
    /// torn down with it, but it emits no lifecycle event for it. The key leaves
    /// this set when the join activates (`ElementActivating`), and leaves
    /// `active` when the join is reset. Absent from pre-#1244 snapshots (whose
    /// open joins were activated visibly), hence `serde(default)`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub parked_joins: std::collections::BTreeSet<Key>,
    /// Element instances that are ACTIVATING but not yet ACTIVATED: inserted by
    /// `ElementActivating`, removed by `ElementActivated` (and on completion /
    /// teardown). The single source of truth for "is `ElementActivated` still
    /// owed?" (#1429): a drained `start` execution-listener chain writes the
    /// marker only for a key still in this set, so a modification-seeded
    /// activation, or a chain opened under a pre-#1429 build (which wrote the
    /// marker before the chain), never gets a second one. Absent from older
    /// snapshots (`serde(default)`), which therefore owe no marker.
    #[cfg_attr(feature = "serde", serde(default))]
    pub activating: std::collections::BTreeSet<Key>,
    /// The outgoing-flow selection a split gateway (exclusive, or an inclusive
    /// fork) made while ACTIVATING (#1402), keyed by the gateway's element
    /// instance. Completion takes exactly these flows instead of re-evaluating
    /// the conditions (FEEL is not required to be deterministic, and a
    /// listener may rewrite a condition variable). Inserted by
    /// [`crate::Event::GatewayRouteSelected`], removed when the gateway
    /// completes. Empty for instances with no in-flight split gateway and for
    /// snapshots written before the selection was journaled
    /// (`serde(default)`); a gateway completing without a recorded selection
    /// (a legacy journal, or an incident retry) re-selects from the current
    /// variables exactly as before.
    #[cfg_attr(feature = "serde", serde(default))]
    pub gateway_routes: BTreeMap<Key, Vec<usize>>,
    /// The event-based gateway race each armed catch element instance belongs
    /// to (#1676): catch element instance -> the gateway element instance whose
    /// deferred choice armed it. Inserted by an [`crate::Event::ElementActivating`]
    /// carrying a `race`, removed when the catch completes or terminates. A race
    /// winner withdraws only siblings sharing its race, so two activations of
    /// one gateway in the same scope never withdraw each other's catches.
    /// `serde(default)` and omitted when empty: older snapshots decode unchanged.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub races: BTreeMap<Key, Key>,
    /// The element id of the instance's most recent journaled step when that
    /// step completed a **root-scope** element (#2165): set by a root-scope
    /// `ElementCompleted`, cleared by any later activation, termination or
    /// taken flow of the instance. The stranded-completion net reads it to
    /// prove a zero-token `Active` instance is safe to finish (its last step
    /// completed an end event, so no activation was cut away). Derived in
    /// `apply_event`, hence replica-identical. `serde(default)` and omitted
    /// when `None`: older snapshots decode unchanged (and fail closed).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub last_root_completed: Option<ElementId>,
    /// Gateway-owned event subscriptions (#1963 slice i, #2003): event-based
    /// gateway element instance -> the target catch element ids it holds a
    /// subscription for, in outgoing-flow (document) order. This is the Zeebe
    /// model (`EventBasedGatewayProcessor.onActivate` subscribes the GATEWAY's
    /// element instance to each catch's event, tagged with the catch element
    /// id). Inserted by [`crate::Event::EventGatewaySubscriptionsOpened`],
    /// removed when the gateway is triggered
    /// ([`crate::Event::EventGatewayTriggered`]) or completes/terminates.
    /// `serde(default)` and omitted when empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub gateway_subscriptions: BTreeMap<Key, Vec<ElementId>>,
    /// The recorded event trigger of an event-based gateway (#2004): gateway
    /// element instance -> the catch whose event fired (Zeebe's `EventTrigger`
    /// on the gateway's event scope). Inserted by
    /// [`crate::Event::EventGatewayTriggered`]; the gateway's completion
    /// activates exactly that catch under the journaled key, and the catch,
    /// seeing its trigger here, completes instead of subscribing again. The
    /// entry dies when the catch completes/terminates, or when the gateway
    /// terminates before activating it. `serde(default)` and omitted when
    /// empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub gateway_triggers: BTreeMap<Key, GatewayTrigger>,
    /// Replay-safe provenance for the `event-gateway-runtime-v1` latch
    /// (#2004, #2047 review): the live element instances that were activated
    /// (`ElementActivating`/`ElementActivated`) or migrated
    /// (`ProcessInstanceMigrated`) while the partition was already LATCHED.
    /// Derived by the applier from the journal's own event order (the latch
    /// is itself a journaled event), so snapshot load and journal replay
    /// reproduce it identically. Such an element was created by the new
    /// runtime — e.g. an event-based gateway activated by `ModifyInstance`
    /// and paused on its start listener, or a catch activated or migrated
    /// onto a gateway-owned catch — so the latched load-time refusal
    /// ([`State::refused_legacy_event_gateway_race_instances`]) never
    /// mistakes it for legacy state. Nothing is recorded before the latch,
    /// so genuine pre-latch legacy state is still refused. Entries die with
    /// their element. `serde(default)` and omitted when empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")
    )]
    pub latched_activations: std::collections::BTreeSet<Key>,
    /// Keys of incidents currently **active** on this instance (parked tokens).
    /// The full records live in [`State::incidents`] and are retained after
    /// resolution; resolving an incident removes its key from this active index
    /// (so `hasIncident` reflects only open incidents).
    pub incidents: Vec<Key>,
    /// `true` when this instance's `variables` payload has been spilled to the
    /// host's disk-backed store to bound hot-state memory under a large backlog.
    /// While spilled, `variables` holds an empty placeholder; the host rehydrates
    /// it (see [`crate::Engine::rehydrate_variables`]) before any command that
    /// needs the real payload — notably job activation. Purely a host-managed
    /// memory optimisation: it never changes the engine's logical state, is not
    /// journaled, and is irrelevant to replay (a replayed instance starts
    /// resident with its variables from the log).
    pub variables_spilled: bool,
    /// Active multi-instance bodies in this instance, keyed by the body element
    /// instance. Empty (the default) for instances with no multi-instance
    /// activity and when deserializing snapshots written before multi-instance
    /// support existed. Rides along in [`InstanceSnapshot::instance`] on spill,
    /// so it needs no separate drain/rehydrate wiring.
    #[cfg_attr(feature = "serde", serde(default))]
    pub multi_instances: BTreeMap<Key, MultiInstanceState>,
    /// Active ad-hoc sub-process containers in this instance, keyed by the
    /// container element instance (which is also the ad-hoc token scope). Empty
    /// (the default) for instances with no ad-hoc activity and when
    /// deserializing snapshots written before ad-hoc runtime support existed.
    /// Rides along in [`InstanceSnapshot::instance`] on spill like
    /// `multi_instances`, so it needs no separate drain/rehydrate wiring.
    #[cfg_attr(feature = "serde", serde(default))]
    pub adhoc_instances: BTreeMap<Key, AdHocState>,
    /// Non-root variable scopes: each scope-owning element instance (embedded
    /// sub-process, multi-instance body, multi-instance child) mapped to its
    /// parent scope-owner. The root (process-instance) scope is implicit — its
    /// key is the instance key and it is never present here. Empty for instances
    /// with only the root scope. Together with `scope_variables` this is the
    /// Zeebe-style hierarchical variable tree (Part C). `serde(default)` so
    /// snapshots written before scoping deserialize as root-only.
    #[cfg_attr(feature = "serde", serde(default))]
    pub scope_parents: BTreeMap<Key, Key>,
    /// Local variables held directly by each non-root scope (keyed by the
    /// scope-owning element instance). This includes a multi-instance child's
    /// `inputElement`/`loopCounter` bindings and a multi-instance body's
    /// `outputCollection`. The root scope's variables live in `variables`. A read
    /// resolves a name from the local scope upward to the root (first hit wins); a
    /// write follows Zeebe variable propagation. Empty for root-only instances,
    /// keeping the flat fast path unchanged.
    #[cfg_attr(feature = "serde", serde(default))]
    pub scope_variables: BTreeMap<Key, BTreeMap<String, Value>>,
    /// Message / signal payloads held for event sub-process start events with
    /// output mappings, keyed by the event sub-process container instance
    /// (see [`crate::Event::EventSubProcessPayloadHeld`]). Seeded LOCAL to the
    /// container's start event when it activates; dropped with the
    /// container's scope.
    #[cfg_attr(feature = "serde", serde(default))]
    pub esp_held_payloads: BTreeMap<Key, BTreeMap<String, Value>>,
    /// Compensable activities that completed successfully and carry a
    /// compensation boundary event, in completion order (oldest first). A
    /// [`crate::model::ElementKind::CompensationThrowEvent`] in the same scope
    /// consumes these (oldest first, Zeebe parity) to run each one's compensation handler.
    /// Empty for instances with no compensation and for snapshots written
    /// before compensation support existed (`serde(default)`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub compensable: CompensationSubscriptions,
    /// In-flight compensation throw events, keyed by the throw event's element
    /// instance. Each records the handler activities it is still waiting on;
    /// when a throw's `pending_handlers` empties the throw completes. Empty for
    /// instances with no active compensation and for pre-compensation snapshots.
    #[cfg_attr(feature = "serde", serde(default))]
    pub compensation_waits: BTreeMap<Key, CompensationWait>,
    /// Engine-native AgentInstance objects owned by this process instance, keyed
    /// by their dedicated `agent_instance_key` (Camunda 8.10 AgentInstance, ADR
    /// Stage 3). Empty for instances with no agent element and for snapshots
    /// written before agent support existed (`serde(default)`). Rides along in
    /// [`InstanceSnapshot::instance`] on spill like `adhoc_instances`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub agent_instances: BTreeMap<Key, crate::agent::AgentInstance>,
    /// Append-only AgentHistory turn log, keyed by the owning
    /// `agent_instance_key` (Camunda 8.10 AgentHistory, ADR Stage 3 / slice S2).
    /// Each value is the ordered list of turns for that agent instance, sorted
    /// by `(loop_iteration, produced_at, agent_history_key)`; turns are only ever
    /// appended and their `commit_status` only ever transitions Pending ->
    /// Committed / Discarded. Empty for instances with no agent element and for
    /// snapshots written before agent-history support existed (`serde(default)`).
    /// Rides along in [`InstanceSnapshot::instance`] on spill like
    /// `agent_instances`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub agent_history: BTreeMap<Key, Vec<crate::agent::AgentHistoryRecord>>,
    /// Migration provenance (#3391): one entry per `ProcessInstanceMigrated`
    /// applied to this instance, oldest first. Each entry lists the dependent
    /// rows that migration re-homed, exactly as the event projection does:
    /// the ACTIVE element instances, and every job, user task and incident of
    /// the instance (any state) whose element the migration maps, each with
    /// its mapped element id. A snapshot-adopting read model then re-homes a
    /// row exactly where replaying the events would — see
    /// [`ProcessInstance::migrated_identity_of`].
    ///
    /// Bounded: a key still live at a later migration is dropped from every
    /// earlier entry (the latest entry naming it decides), and an earlier
    /// entry left empty is dropped. So each row key is stored at most once,
    /// in the last migration it was live for, and the log never outgrows
    /// the rows the instance ever had live across its migrations.
    ///
    /// Additive: `serde(default)` and omitted when empty, so snapshots written
    /// before #3391 (and instances never migrated) decode with an empty log
    /// and serialize byte-identically. An empty log means "no provenance":
    /// consumers fall back to the pre-#3391 behaviour.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub migrations: Vec<InstanceMigrationRecord>,
}

/// One entry of [`ProcessInstance::migrations`] (#3391).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InstanceMigrationRecord {
    /// The process id the migration moved the instance to.
    pub target_process_id: String,
    /// The definition key the migration moved the instance to.
    pub target_process_definition_key: Key,
    /// The rows this migration re-homed and not re-homed by any later one,
    /// sorted by key, each with the element id it carries AFTER this
    /// migration's remap (a renamed element names its target id).
    pub carried: Vec<CarriedRow>,
    /// The process id the instance had BEFORE this migration (#3391 review).
    /// Empty in a record written before the field existed.
    #[cfg_attr(feature = "serde", serde(default))]
    pub source_process_id: String,
    /// The definition key the instance had BEFORE this migration.
    #[cfg_attr(feature = "serde", serde(default))]
    pub source_process_definition_key: Key,
    /// The jobs, user tasks and incidents of the instance this migration did
    /// NOT re-home (their element is unmapped), sorted by key, each with its
    /// unchanged element id: replay keeps them on the source identity, so a
    /// snapshot-adopting read model that never saw them must not seed them
    /// under the instance's later identity (#3391 review). Pruned like
    /// `carried`: the latest entry naming a key decides.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub kept: Vec<CarriedRow>,
}

/// One dependent row a logged migration re-homed (#3391).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CarriedRow {
    /// The row's key (element instance, job, user task or incident).
    pub key: Key,
    /// The row's element id after the migration's remap.
    pub element_id: ElementId,
}

/// What [`ProcessInstance::migrated_identity_of`] reports for a row: the
/// identity and element id the latest logged migration that re-homed it gave
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigratedIdentity<'a> {
    /// The target process id.
    pub process_id: &'a str,
    /// The target definition key.
    pub definition_key: Key,
    /// The row's element id after that migration's remap.
    pub element_id: &'a str,
    /// `true` when the entry is a `kept` row (left on the source identity,
    /// not moved): its provenance only seeds a row that carries the
    /// instance's current identity, never overwrites a known one (#3391 review).
    pub kept: bool,
}

impl ProcessInstance {
    /// The ad-hoc container that lists `element_instance_key` as an active tool,
    /// and the tool's inner instance: `(container, inner instance)`. Two lookups
    /// up the scope chain, so its cost does not grow with the other containers.
    pub(crate) fn adhoc_tool_container_of(&self, element_instance_key: Key) -> Option<(Key, Key)> {
        let inner_key = *self.scopes.get(&element_instance_key)?;
        let container_key = *self.scopes.get(&inner_key)?;
        self.adhoc_instances
            .get(&container_key)?
            .active
            .contains(&element_instance_key)
            .then_some((container_key, inner_key))
    }

    /// Records a migration from the instance's CURRENT identity to
    /// `(target_process_id, target_definition_key)` that re-homed the `rows`
    /// `(key, mapped element id)` and left the `kept` rows `(key, element id)`
    /// on the source identity (#3391), pruning those keys from every earlier
    /// entry and dropping earlier entries left empty. A duplicate key keeps
    /// its first element id; a key in both lists counts as re-homed.
    ///
    /// A `kept` row an earlier entry already names keeps that earlier
    /// provenance: the migration did not move it, so replay leaves it where
    /// the earlier entry put it (#3391 review). `source_process_definition_key`
    /// is the instance's RESOLVED current definition key (a legacy unpinned
    /// instance stores `0`); when it is `0` (unresolvable) the new `kept`
    /// rows are not logged, so snapshot adoption never overwrites a row's
    /// known source key with `0`.
    pub fn record_migration(
        &mut self,
        target_process_id: &str,
        target_process_definition_key: Key,
        source_process_definition_key: Key,
        rows: Vec<(Key, ElementId)>,
        kept: Vec<(Key, ElementId)>,
    ) {
        let sorted = |rows: Vec<(Key, ElementId)>| {
            let mut v: Vec<CarriedRow> = rows
                .into_iter()
                .map(|(key, element_id)| CarriedRow { key, element_id })
                .collect();
            v.sort_by_key(|r| r.key);
            v.dedup_by_key(|r| r.key);
            v
        };
        let carried = sorted(rows);
        let mut kept = sorted(kept);
        let named = |v: &[CarriedRow], k: Key| v.binary_search_by_key(&k, |c| c.key).is_ok();
        // Every key an earlier entry names, collected once (#3391 review): a
        // per-row scan of the log is quadratic in the number of migrations.
        let earlier: std::collections::BTreeSet<Key> = self
            .migrations
            .iter()
            .flat_map(|e| e.carried.iter().chain(e.kept.iter()).map(|r| r.key))
            .collect();
        kept.retain(|r| {
            source_process_definition_key != 0
                && !named(&carried, r.key)
                && !earlier.contains(&r.key)
        });
        for entry in &mut self.migrations {
            entry.carried.retain(|r| !named(&carried, r.key));
            entry.kept.retain(|r| !named(&carried, r.key));
        }
        self.migrations
            .retain(|e| !e.carried.is_empty() || !e.kept.is_empty());
        self.migrations.push(InstanceMigrationRecord {
            target_process_id: target_process_id.to_string(),
            target_process_definition_key,
            carried,
            source_process_id: self.process_id.clone(),
            source_process_definition_key,
            kept,
        });
    }

    /// Every row the migration log names, with the identity it takes
    /// (#3391): built in one pass, oldest entry first so the latest entry
    /// naming a key wins. Use this instead of repeated
    /// [`Self::migrated_identity_of`] calls when resolving many rows.
    pub fn migrated_identities(&self) -> BTreeMap<Key, MigratedIdentity<'_>> {
        let mut out = BTreeMap::new();
        for e in &self.migrations {
            for c in &e.carried {
                out.insert(
                    c.key,
                    MigratedIdentity {
                        process_id: e.target_process_id.as_str(),
                        definition_key: e.target_process_definition_key,
                        element_id: c.element_id.as_str(),
                        kept: false,
                    },
                );
            }
            for c in &e.kept {
                out.insert(
                    c.key,
                    MigratedIdentity {
                        process_id: e.source_process_id.as_str(),
                        definition_key: e.source_process_definition_key,
                        element_id: c.element_id.as_str(),
                        kept: true,
                    },
                );
            }
        }
        out
    }

    /// The identity a dependent row `key` takes per the migration log
    /// (#3391): that of the latest migration that re-homed it, with the
    /// element id that migration mapped it to; `None` when no logged
    /// migration re-homed it (or the log is empty).
    pub fn migrated_identity_of(&self, key: Key) -> Option<MigratedIdentity<'_>> {
        fn find(v: &[CarriedRow], key: Key) -> Option<&CarriedRow> {
            v.binary_search_by_key(&key, |c| c.key)
                .ok()
                .and_then(|i| v.get(i))
        }
        self.migrations.iter().rev().find_map(|e| {
            find(&e.carried, key)
                .map(|c| MigratedIdentity {
                    process_id: e.target_process_id.as_str(),
                    definition_key: e.target_process_definition_key,
                    element_id: c.element_id.as_str(),
                    kept: false,
                })
                .or_else(|| {
                    find(&e.kept, key).map(|c| MigratedIdentity {
                        process_id: e.source_process_id.as_str(),
                        definition_key: e.source_process_definition_key,
                        element_id: c.element_id.as_str(),
                        kept: true,
                    })
                })
        })
    }
}

/// An instance's compensable subscriptions, in completion order (oldest
/// first), plus a per-scope index DERIVED from them.
///
/// The index answers "does scope `S` hold any subscription?" and "which
/// completed element instances recorded one in `S`?" without a scan. Every
/// completing sub-process and multi-instance child asks that question, so a
/// linear scan would make a large sequential multi-instance run quadratic on
/// the serialized engine path (#901 review). The index cannot drift from the
/// list: the list is private, every mutation (`push`, `retain`, `clear`) goes
/// through this type and updates both, and the serialized form is the plain
/// list (`serde(from/into)`), so the index is rebuilt on every snapshot
/// restore and the on-disk shape is unchanged. Read access is through `Deref`
/// to a slice; there is deliberately no `DerefMut`.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(
        from = "Vec<CompensationSubscription>",
        into = "Vec<CompensationSubscription>"
    )
)]
pub struct CompensationSubscriptions {
    items: Vec<CompensationSubscription>,
    /// Scope -> element instances that recorded a subscription in it -> how
    /// many each recorded. Never holds an empty map or a zero.
    by_scope: BTreeMap<Key, BTreeMap<Key, usize>>,
    /// Ad-hoc container -> how many of its execution paths recorded their scope
    /// subscription in it (#4798). Never holds a zero.
    adhoc_paths: BTreeMap<Key, usize>,
}

impl CompensationSubscriptions {
    /// Appends a subscription (completion order is significant).
    pub fn push(&mut self, subscription: CompensationSubscription) {
        *self
            .by_scope
            .entry(subscription.scope)
            .or_default()
            .entry(subscription.element_instance_key)
            .or_default() += 1;
        if subscription.is_adhoc_path() {
            *self.adhoc_paths.entry(subscription.scope).or_default() += 1;
        }
        self.items.push(subscription);
    }

    /// Keeps only the subscriptions `keep` accepts, preserving order.
    pub fn retain(&mut self, mut keep: impl FnMut(&CompensationSubscription) -> bool) {
        let by_scope = &mut self.by_scope;
        let adhoc_paths = &mut self.adhoc_paths;
        self.items.retain(|c| {
            let kept = keep(c);
            if !kept {
                if let Some(recorded) = by_scope.get_mut(&c.scope) {
                    if let Some(n) = recorded.get_mut(&c.element_instance_key) {
                        *n -= 1;
                        if *n == 0 {
                            recorded.remove(&c.element_instance_key);
                        }
                    }
                    if recorded.is_empty() {
                        by_scope.remove(&c.scope);
                    }
                }
                if c.is_adhoc_path() {
                    if let Some(n) = adhoc_paths.get_mut(&c.scope) {
                        *n -= 1;
                        if *n == 0 {
                            adhoc_paths.remove(&c.scope);
                        }
                    }
                }
            }
            kept
        });
    }

    /// Removes every subscription.
    pub fn clear(&mut self) {
        self.items.clear();
        self.by_scope.clear();
        self.adhoc_paths.clear();
    }

    /// Whether any subscription was recorded in `scope` (no scan).
    pub fn has_scope(&self, scope: Key) -> bool {
        self.by_scope.contains_key(&scope)
    }

    /// Whether an execution path of the ad-hoc container recorded its scope
    /// subscription in it (no scan). Unlike [`Self::has_scope`], not true for
    /// what an event sub-process of the container recorded there.
    pub fn has_adhoc_path(&self, container: Key) -> bool {
        self.adhoc_paths.contains_key(&container)
    }

    /// Whether the element instance has a subscription recorded in `scope`.
    pub fn has_element_instance(&self, scope: Key, element_instance_key: Key) -> bool {
        self.by_scope
            .get(&scope)
            .is_some_and(|r| r.contains_key(&element_instance_key))
    }

    /// Extends `scopes` with every scope nested in them that already completed:
    /// a completed element instance with a subscription in a scope may itself
    /// be the scope of further subscriptions, although it has left the live
    /// scope tree. Cost: the subscriptions reached, not the whole history.
    pub fn close_scopes(&self, scopes: &mut std::collections::BTreeSet<Key>) {
        let mut pending: Vec<Key> = scopes.iter().copied().collect();
        while let Some(scope) = pending.pop() {
            for nested in self.by_scope.get(&scope).into_iter().flat_map(|r| r.keys()) {
                if self.by_scope.contains_key(nested) && scopes.insert(*nested) {
                    pending.push(*nested);
                }
            }
        }
    }
}

impl std::ops::Deref for CompensationSubscriptions {
    type Target = [CompensationSubscription];
    fn deref(&self) -> &Self::Target {
        &self.items
    }
}

// Equality is over the canonical list only; the index is derived from it.
impl PartialEq for CompensationSubscriptions {
    fn eq(&self, other: &Self) -> bool {
        self.items == other.items
    }
}
impl Eq for CompensationSubscriptions {}

impl From<Vec<CompensationSubscription>> for CompensationSubscriptions {
    fn from(items: Vec<CompensationSubscription>) -> Self {
        let mut out = Self::default();
        for c in items {
            out.push(c);
        }
        out
    }
}

impl From<CompensationSubscriptions> for Vec<CompensationSubscription> {
    fn from(subs: CompensationSubscriptions) -> Self {
        subs.items
    }
}

impl FromIterator<CompensationSubscription> for CompensationSubscriptions {
    fn from_iter<I: IntoIterator<Item = CompensationSubscription>>(iter: I) -> Self {
        iter.into_iter().collect::<Vec<_>>().into()
    }
}

impl<'a> IntoIterator for &'a CompensationSubscriptions {
    type Item = &'a CompensationSubscription;
    type IntoIter = std::slice::Iter<'a, CompensationSubscription>;
    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

#[cfg(test)]
mod compensation_subscriptions_tests {
    use super::*;

    fn sub(key: Key, scope: Key) -> CompensationSubscription {
        CompensationSubscription {
            element_instance_key: key,
            element_id: format!("a{key}"),
            handler: "h".to_string(),
            scope,
            scope_subscription: false,
            boundary_id: String::new(),
            multi_instance_body: Some(false),
        }
    }

    /// The derived index must agree with a brute-force scan of the list after
    /// every kind of mutation.
    fn assert_index_consistent(subs: &CompensationSubscriptions) {
        let mut expected: BTreeMap<Key, BTreeMap<Key, usize>> = BTreeMap::new();
        for c in subs.iter() {
            *expected
                .entry(c.scope)
                .or_default()
                .entry(c.element_instance_key)
                .or_default() += 1;
        }
        assert_eq!(subs.by_scope, expected);
        let mut paths: BTreeMap<Key, usize> = BTreeMap::new();
        for c in subs.iter().filter(|c| c.is_adhoc_path()) {
            *paths.entry(c.scope).or_default() += 1;
        }
        assert_eq!(subs.adhoc_paths, paths);
    }

    /// Only an ad-hoc path's scope subscription counts as a recorded path, not
    /// that of another completed scope in the same container.
    #[test]
    fn adhoc_path_index_ignores_other_scope_subscriptions() {
        let scope_sub = |key, element_id: &str| CompensationSubscription {
            element_id: element_id.to_string(),
            handler: String::new(),
            scope_subscription: true,
            ..sub(key, 1)
        };
        let path = crate::adhoc_inner_instance_id("host");
        let mut subs: CompensationSubscriptions = vec![scope_sub(10, "esp")].into();
        assert_index_consistent(&subs);
        assert!(subs.has_scope(1) && !subs.has_adhoc_path(1));
        subs.push(scope_sub(11, &path));
        subs.push(scope_sub(12, &path));
        for (gone, left) in [(11, true), (12, false)] {
            assert!(subs.has_adhoc_path(1));
            subs.retain(|c| c.element_instance_key != gone);
            assert_index_consistent(&subs);
            assert_eq!(subs.has_adhoc_path(1), left);
        }
        assert!(subs.has_scope(1));
        subs.push(scope_sub(13, &path));
        subs.clear();
        assert_index_consistent(&subs);
        assert!(!subs.has_adhoc_path(1));
    }

    #[test]
    fn scope_index_tracks_push_retain_and_clear() {
        let mut subs = CompensationSubscriptions::default();
        assert!(!subs.has_scope(1));
        subs.push(sub(10, 1));
        subs.push(sub(11, 1));
        subs.push(sub(12, 2));
        assert_index_consistent(&subs);
        assert!(subs.has_scope(1) && subs.has_scope(2));

        subs.retain(|c| c.element_instance_key != 10);
        assert_index_consistent(&subs);
        assert!(subs.has_scope(1), "one scope-1 subscription remains");

        subs.retain(|c| c.scope != 1);
        assert_index_consistent(&subs);
        assert!(!subs.has_scope(1));
        assert_eq!(subs.len(), 1);

        subs.clear();
        assert_index_consistent(&subs);
        assert!(subs.is_empty() && !subs.has_scope(2));
    }

    /// Two subscriptions of one element instance: removing one keeps the scope
    /// reachable.
    #[test]
    fn close_scopes_reaches_every_completed_nested_scope() {
        let mut subs: CompensationSubscriptions =
            vec![sub(3, 2), sub(2, 1), sub(2, 1), sub(9, 8)].into();
        let close = |subs: &CompensationSubscriptions| {
            let mut scopes = std::collections::BTreeSet::from([1]);
            subs.close_scopes(&mut scopes);
            scopes.into_iter().collect::<Vec<_>>()
        };
        assert_eq!(close(&subs), vec![1, 2]);
        let mut first = true;
        subs.retain(|c| c.scope != 1 || !std::mem::take(&mut first));
        assert_index_consistent(&subs);
        assert_eq!(close(&subs), vec![1, 2]);
        subs.retain(|c| c.scope != 1);
        assert_index_consistent(&subs);
        assert_eq!(close(&subs), vec![1]);
    }

    #[test]
    fn order_is_preserved_and_from_vec_rebuilds_the_index() {
        let subs: CompensationSubscriptions = vec![sub(3, 7), sub(1, 7), sub(2, 8)].into();
        assert_index_consistent(&subs);
        let keys: Vec<Key> = subs.iter().map(|c| c.element_instance_key).collect();
        assert_eq!(keys, vec![3, 1, 2]);
    }

    /// The on-disk shape is the plain list (snapshot-compatible), and decoding
    /// rebuilds the index.
    #[cfg(feature = "serde")]
    #[test]
    fn serializes_as_the_plain_list_and_rebuilds_the_index_on_decode() {
        let subs: CompensationSubscriptions = vec![sub(1, 5), sub(2, 6)].into();
        let json = serde_json::to_value(&subs).unwrap();
        let plain: Vec<CompensationSubscription> = subs.iter().cloned().collect();
        assert_eq!(json, serde_json::to_value(&plain).unwrap());
        let back: CompensationSubscriptions = serde_json::from_value(json).unwrap();
        assert_eq!(back, subs);
        assert_index_consistent(&back);
        assert!(back.has_scope(5) && back.has_scope(6));
    }
}

/// A completed, compensable activity awaiting a possible compensation throw.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CompensationSubscription {
    /// The completed activity's element instance key.
    pub element_instance_key: Key,
    /// The completed activity's element id.
    pub element_id: ElementId,
    /// The compensation handler activity run to compensate it. Empty for a
    /// **scope subscription** (#901): a completed flow scope (sub-process)
    /// whose compensation is the fan-out into its nested subscriptions, not a
    /// handler of its own.
    pub handler: ElementId,
    /// The scope the activity completed in (`0` for the root scope).
    pub scope: Key,
    /// `true` for a flow-scope subscription (#901): recorded when a sub-process
    /// that holds at least one compensable subscription completes (Zeebe
    /// `isFlowScopeWithSubscriptions`), so a whole-scope throw can trigger the
    /// nested subscriptions through it. `serde(default)` decodes pre-#901
    /// snapshots as `false` — every pre-#901 subscription was a boundary one.
    #[cfg_attr(feature = "serde", serde(default))]
    pub scope_subscription: bool,
    /// The compensation boundary event this subscription belongs to (#1635);
    /// empty for a scope subscription or a pre-#1635 snapshot (resolution
    /// then falls back to boundary-id occurrence order).
    #[cfg_attr(feature = "serde", serde(default))]
    pub boundary_id: ElementId,
    /// Whether the completed element instance was a multi-instance body
    /// (#2720 review); `None` for a record that predates the field (the
    /// targeted-throw collector then falls back to the model). Carried
    /// unchanged through migration.
    #[cfg_attr(feature = "serde", serde(default))]
    pub multi_instance_body: Option<bool>,
}

impl CompensationSubscription {
    /// Whether this is the scope subscription of an ad-hoc container's
    /// execution path (#633), recorded in the container.
    pub fn is_adhoc_path(&self) -> bool {
        self.scope_subscription
            && self
                .element_id
                .ends_with(crate::ADHOC_INNER_INSTANCE_ID_POSTFIX)
    }
}

/// A compensation throw event's outstanding wait: the handler activities it
/// triggered that have not yet completed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CompensationWait {
    /// The throw event's element id (routed onward when the wait empties).
    pub throw_element_id: ElementId,
    /// The scope the throw event runs in.
    pub scope: Key,
    /// Handler activity ids still outstanding (one entry per triggered handler).
    pub pending_handlers: Vec<ElementId>,
    /// The element-instance key of each outstanding handler, positionally
    /// aligned with `pending_handlers` (#897). This is the handler-instance ->
    /// throw-instance binding: a completing handler instance is matched against
    /// these keys, so its completion retires the throw that activated IT — never
    /// another throw in the same scope waiting on the same handler element id.
    /// Empty for waits replayed from pre-#897 `CompensationTriggered` records
    /// (`serde(default)`); such a wait falls back to element-id completion
    /// matching, exactly the pre-#897 behaviour for that journal.
    #[cfg_attr(feature = "serde", serde(default))]
    pub pending_handler_keys: Vec<Key>,
    /// The compensable element-instance keys of the **scope subscriptions**
    /// (#901) this throw triggered and is still waiting on: completed
    /// sub-processes whose nested compensation fan-out has not fully drained.
    /// A scope subscription retires bottom-to-top (Zeebe
    /// `completeFlowScopeSubscriptionFromBottomToTop`) once every subscription
    /// inside its scope has completed; the throw completes only when both this
    /// list and `pending_handlers` are empty. `serde(default)` decodes
    /// pre-#901 waits with an empty list.
    #[cfg_attr(feature = "serde", serde(default))]
    pub pending_scope_subscriptions: Vec<Key>,
    /// Positionally aligned with `pending_handler_keys` (#901): the scope each
    /// outstanding handler's subscription was recorded in. A scope
    /// subscription is drained only once no outstanding handler sits in its
    /// scope. `serde(default)` decodes older waits with an empty list.
    #[cfg_attr(feature = "serde", serde(default))]
    pub pending_handler_scopes: Vec<Key>,
    /// Positionally aligned with `pending_scope_subscriptions` (#901): the
    /// scope each outstanding scope subscription was recorded in (its parent),
    /// so a parent scope drains only after its nested scope subscriptions.
    /// `serde(default)` decodes older waits with an empty list.
    #[cfg_attr(feature = "serde", serde(default))]
    pub pending_scope_subscription_parents: Vec<Key>,
}

/// Runtime state of an active multi-instance body (the element instance carrying
/// [`crate::model::MultiInstance`] characteristics). Reconstructed from the
/// multi-instance events, so it needs no bespoke snapshot handling beyond riding
/// along in the owning [`ProcessInstance`].
#[derive(Clone, Debug, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MultiInstanceState {
    /// The activity element id this body loops over.
    pub element_id: ElementId,
    /// `true` runs children one at a time; `false` runs all in parallel.
    pub sequential: bool,
    /// The evaluated input collection driving the loop (one child per item).
    pub items: Vec<Value>,
    /// Instance-level list variable the per-child output is collected into.
    pub output_collection: Option<String>,
    /// FEEL expression collected per child into `output_collection`.
    pub output_element: Option<String>,
    /// FEEL boolean evaluated after each child; `true` completes the body early.
    pub completion_condition: Option<String>,
    /// The BPMN `cancelRemainingInstances` attribute (default `true`), resolved
    /// at parse and carried by [`crate::Event::MultiInstanceActivated`]: whether
    /// a fired completion condition cancels the children still running (`true`)
    /// or latches and defers the body's completion until they drain (`false`).
    /// Additive with a serde default of `true` — a body recorded before this
    /// field existed completes exactly as the pre-field engine did.
    #[cfg_attr(feature = "serde", serde(default = "default_true"))]
    pub cancel_remaining_instances: bool,
    /// Local variable name each item binds to in its child scope.
    pub input_element: Option<String>,
    /// How many children have been spawned so far (drives sequential's next
    /// index and detects when all items have been started).
    pub spawned: usize,
    /// Element instances of the children that are still active.
    pub active: std::collections::BTreeSet<Key>,
    /// Authoritative 0-based loop index of each child element instance, recorded
    /// at activation and read back on completion to position the child's output.
    /// The index is engine-owned runtime state, NOT derived from the child's
    /// mutable `loopCounter` variable — so no write path into the child scope
    /// (`zeebe:input` mapping, a worker `SetVariables`, an inner output mapping)
    /// can corrupt `outputCollection` indexing / join bookkeeping.
    #[cfg_attr(feature = "serde", serde(default))]
    pub child_indices: std::collections::BTreeMap<Key, usize>,
    /// Collected per-child output, positioned by the child's 0-based index.
    pub output_values: Vec<Option<Value>>,
    /// Latched once the `<completionCondition>` evaluated `true` with
    /// `cancelRemainingInstances=false`: the loop stops evaluating the condition
    /// and the body completes once its outstanding children drain, even if a
    /// variable the condition reads later changes (or becomes unreadable) — a
    /// satisfied condition is not reneged (Zeebe
    /// `ElementInstance#isCompletionConditionFulfilled`, mirrored from the ad-hoc
    /// container's latch). Additive with a serde default: a body recorded before
    /// this field existed has no latched fulfilment.
    #[cfg_attr(feature = "serde", serde(default))]
    pub completion_condition_fulfilled: bool,
}

/// Runtime state of an active ad-hoc sub-process container (ADR 0023 seam 2).
/// The container element instance is itself the ad-hoc token scope: activated
/// "tool" children run inside it and the container's `outputCollection`
/// accumulates here. Reconstructed from the ad-hoc events, so it rides along in
/// the owning [`ProcessInstance`] with no bespoke snapshot handling.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AdHocState {
    /// The `adHocSubProcess` container element id.
    pub element_id: ElementId,
    /// The container's `zeebe:adHoc outputCollection` result-variable name, if
    /// declared — each activated tool's `output_element` is appended here.
    pub output_collection: Option<String>,
    /// The container's `zeebe:adHoc outputElement` FEEL expression, evaluated in
    /// each completed tool's scope and appended to `output_collection`.
    pub output_element: Option<String>,
    /// Element instances of tool children still running this turn. The container
    /// re-emits its agent job once this drains (and no completion was signalled).
    pub active: std::collections::BTreeSet<Key>,
    /// How many agent-job turns have run (drives the metrics + runaway guard).
    pub iterations: u32,
    /// Latched once the declared `<completionCondition>` has been satisfied with
    /// `cancelRemainingInstances=false`: the loop stops activating new tools and
    /// the container completes once its outstanding children drain, even if a
    /// later tool's output would no longer satisfy the condition (Zeebe
    /// `ElementInstance#isCompletionConditionFulfilled`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub completion_condition_fulfilled: bool,
    /// Execution-path seeds keyed by the tool's `#innerInstance` key (#2906):
    /// the activate-element variables a tool was started with, before its own
    /// input mappings. Reconstructed from `AdHocToolActivated::path_seed`; an
    /// entry is dropped when its inner instance completes or terminates (#3082).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub path_seeds: BTreeMap<Key, BTreeMap<String, Value>>,
    /// The execution path of each LIVE tool, as `#innerInstance` -> the inner
    /// instance that started the path (#633). Compensation subscriptions are
    /// recorded in the latter. An entry moves to `path_ends` when its inner
    /// instance ends, so earlier turns cost nothing here; empty unless the
    /// container takes part in compensation.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub path_roots: BTreeMap<Key, Key>,
    /// The path (`path_roots` value) of each inner instance that ended, in the
    /// order they ended (#633). A path finished at its LAST entry, whether or
    /// not its last tool is compensable: that is its compensation order.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub path_ends: Vec<Key>,
    /// The container's completion is due: its `end` listeners or a tool
    /// activated since hold it open. Recorded at `ElementCompleting` only for a
    /// container that takes part in compensation (#633), as previous releases
    /// do, since they read it from a snapshot. Any other container records it
    /// at `AdHocCompletionDeferred` (#4779).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub completing: bool,
    /// An interrupting event sub-process fired in the container (#4717): it
    /// accepts no more tools until it closes, also after that handler ended.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub interrupted: bool,
    /// The container's completion cancelled its remaining instances and waits
    /// for its `end` listeners (#4853); `AdHocCompleted` then reports it.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub cancelled: bool,
    /// A nested container applied its output mappings and opened its `end`
    /// listeners (#4862), and no tool was activated since: its hand-over to the
    /// parent must not apply them again. Recorded here because a migration may
    /// change the listeners the definition declares meanwhile.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub outputs_applied: bool,
}

/// Why an incident was raised. Maps to a recovery story and to the REST
/// `errorType` taxonomy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IncidentKind {
    /// A job exhausted its retries (`FailJob` with 0 left). Recoverable by
    /// updating retries and resolving.
    JobNoRetries,
    /// An exclusive gateway found no matching outgoing sequence flow.
    NoMatchingSequenceFlow,
    /// A sequence-flow condition (or other expression) failed to evaluate to the
    /// expected type — a FEEL parse error, a type error, or a non-boolean
    /// condition result.
    ExpressionEvaluation,
    /// A thrown business error was not caught by any boundary event.
    UnhandledError,
    /// A `businessRuleTask` failed to evaluate its decision — the decision id was
    /// not found, or evaluation produced an error (bad FEEL, hit-policy
    /// violation, missing input). Recoverable once the definition/inputs are
    /// fixed and the incident is resolved.
    DecisionEvaluation,
    /// A call activity could not spawn its child process: the resolved
    /// `calledElement` process id is not deployed (unknown definition), or the
    /// call-activity chain exceeded the recursion-depth cap. This is a
    /// missing-definition / execution problem, not a FEEL/type failure, so it
    /// maps to the C8 `CALLED_ELEMENT_ERROR` `errorType` (distinct from the
    /// `EXTRACT_VALUE_ERROR` a failed `calledElement` *expression* raises).
    /// Recoverable once the callee is deployed (or the recursion fixed) and the
    /// incident is resolved.
    CalledElementError,
    /// A `zeebe:ioMapping` source expression failed to evaluate — a FEEL parse
    /// error, a type error, or an operation on a missing value (e.g.
    /// `"x" + missingVar`). The element halts with the target variable unset
    /// rather than proceeding with a silent blank, matching Zeebe's
    /// `IO_MAPPING_ERROR`. This is the **single** taxonomy for every ioMapping
    /// failure — input (on activation) and output (on completion), on every
    /// element type (mainstream leaf activities, sub-processes, multi-instance
    /// bodies/children, ad-hoc tools and call activities).
    ///
    /// Recovery is **phase-driven**, not kind-driven: the incident carries an
    /// [`IoMappingRedrive`] descriptor recording the exact lifecycle phase to
    /// replay on resolution (`ACTIVATING` re-applies inputs, `COMPLETING`
    /// re-applies outputs), matching Zeebe's `BpmnVariableMappingBehavior`, which
    /// re-drives ioMapping failures uniformly by lifecycle phase. Recoverable
    /// once the mapping (or the missing variable it reads) is fixed and the
    /// incident is resolved.
    ///
    /// The `serde(alias = "IoMappingOutput")` keeps JSON journals written by the
    /// intermediate `IoMappingOutput` taxonomy (#939, never shipped in a release)
    /// deserializable so replay never fails to boot — mirroring the legacy
    /// numeric-code-7 → `IoMapping` mapping the read-model already carries. Such a
    /// legacy entry carries no `redrive`, so it replays via the activation phase
    /// (`redrive: None`); a still-open legacy *output* incident is the only case
    /// that differs, and can only exist in an intermediate-version dev journal.
    #[cfg_attr(feature = "serde", serde(alias = "IoMappingOutput"))]
    IoMapping,
    /// A value-extraction expression failed: a service-task / listener job
    /// `type` expression that does not evaluate to a non-empty string within
    /// [`crate::MAX_JOB_TYPE_LENGTH`] (Zeebe `EXTRACT_VALUE_ERROR`,
    /// `BpmnJobBehavior.evalTypeExp`). No job is created; the element parks on
    /// the incident, and resolving it (after fixing the variables the
    /// expression reads) retries the activation. Additive brand-new variant —
    /// old journals never carry it (#1390).
    ExtractValueError,
    /// An instance's off-heap variable payload was **definitively lost**: it was
    /// quarantined as an off-heap orphan (#1383/#1384) because its spill/cold
    /// row was absent from a readable store (e.g. state carried over from a
    /// pre-#1331 snapshot whose spill store was wiped). The instance keeps only
    /// its surviving resident variables; the spilled payload is unrecoverable.
    /// Raised by the host's storage layer (not by any BPMN element behaviour) via
    /// [`crate::Command::QuarantineOffheapOrphan`], so it is durable and
    /// replicated like any other incident. Not operator-resolvable into a retry —
    /// the data is gone — so it carries no `redrive` and no `job_key`. Additive
    /// brand-new variant — old journals never carry it (#1384).
    VariablesLost,
    /// A process instance ran more than
    /// [`crate::MAX_ACTIVATIONS_PER_COMMAND`] element activations in one
    /// command — a wait-free cycle (#2301). The activation that would exceed
    /// the budget is parked in `ACTIVATING`; resolving the incident re-runs it
    /// with a fresh budget. Zeebe has no analogue (it interleaves the loop with
    /// other work instead of stalling), so it surfaces as `UNKNOWN`. Additive
    /// brand-new variant — old journals never carry it.
    StepBudgetExceeded,
}

/// The lifecycle re-drive an incident replays when it is resolved. Carried by
/// every [`IncidentKind::IoMapping`] incident, and also by the ad-hoc
/// call-activity tool recovery paths (#1176) that park on an
/// [`IncidentKind::ExpressionEvaluation`] or [`IncidentKind::CalledElementError`]
/// incident. Recovery is **phase-driven** — the re-drive is chosen from the
/// element's lifecycle phase (activation vs completion) recorded here, not from
/// the incident *kind* — so a single `IoMapping` taxonomy can cover every
/// ioMapping failure (uniform `IO_MAPPING_ERROR`) while each specialized path
/// (multi-instance child/body, ad-hoc tool, call activity) still replays the
/// correct context-preserving step. Mirrors Zeebe's uniform re-drive of
/// ioMapping failures by lifecycle phase in `BpmnVariableMappingBehavior`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IoMappingRedrive {
    /// Mainstream **input**-mapping failure: re-run the element's activation body
    /// (re-apply inputs, then re-enact its behaviour) without re-emitting its
    /// `ElementActivating`/`ElementActivated` (engine `Step::RetryActivation`).
    Activation,
    /// Like [`Self::Activation`], but the failure happened BEFORE the element
    /// reached `ACTIVATED` (an input mapping or job-property expression failing
    /// in a fresh activation): the token is parked in `ACTIVATING`, as Zeebe's
    /// `onActivate` raises the incident before `transitionToActivated`. The
    /// redrive re-runs the activation body and emits `ElementActivated` only
    /// once it succeeds (a repeat failure stays in `ACTIVATING`). Additive
    /// brand-new variant — old journals (whose activation incidents always
    /// followed an `ElementActivated`) carry [`Self::Activation`].
    ActivationPending,
    /// **Output**-mapping failure that re-projects on completion: the mainstream
    /// leaf activity, a sub-process, a multi-instance child, an ad-hoc tool —
    /// anything parked in COMPLETING whose output re-projects via the element's
    /// normal completion (engine `Step::Complete`).
    Completion,
    /// A multi-instance **child** input-mapping failure: re-apply the child's
    /// inputs against its already-bound `inputElement`/`loopCounter` scope and
    /// re-enact its behaviour for the same child instance. Since #1724 a child
    /// whose first activation failed is parked in ACTIVATING (its
    /// `ElementActivated` withheld); the successful re-drive emits the marker
    /// once. Pre-#1724 journals activated the child first and owe no marker.
    MiChildActivation { body_key: Key, index: usize },
    /// A multi-instance **body** input-collection / body-input failure: re-run the
    /// body's fan-out (re-apply body input mappings, re-evaluate the input
    /// collection, spawn the children) for the same already-activated body.
    MiBodyActivation,
    /// **Legacy, replay-compat only.** A pre-#1999 multi-instance **body**
    /// output-mapping failure. Since #1999 the body applies no output mappings,
    /// so nothing creates this redrive any more; it exists so journals and
    /// snapshots written before #1999 still decode. Its re-drive completes the
    /// body (aggregate the output collection) without body-level mappings.
    MiBodyCompletion,
    /// An ad-hoc **tool** input-mapping failure: re-activate the tool child with
    /// its original seed `variables` (no tool child was created on the failed
    /// pass, so re-activation is a clean retry).
    AdHocToolActivation {
        element_id: ElementId,
        variables: BTreeMap<String, Value>,
        /// The execution path the tool continues (#633), see
        /// [`crate::Event::AdHocToolActivated`]'s `path_root`.
        #[cfg_attr(
            feature = "serde",
            serde(default, skip_serializing_if = "Option::is_none")
        )]
        path_root: Option<Key>,
    },
    /// A call-activity **input**-mapping failure: re-attempt spawning the child
    /// process for the already-activated call activity (its boundary events were
    /// armed on the first pass and must not be re-armed).
    CallActivitySpawn,
    /// An ad-hoc **call-activity tool** spawn failure (#1176): identical recovery
    /// to [`Self::CallActivitySpawn`] (re-attempt the still-activated tool's
    /// child-process spawn), but carries the tool's single-pass *input projection*
    /// (`child_seed`) captured on the failed first pass so the post-resolve
    /// respawn reuses it **verbatim** instead of re-evaluating the tool's
    /// (possibly chained, non-idempotent) input mappings against the
    /// already-mutated child scope. On the first pass the tool's input mappings
    /// were already folded into the tool child's local scope (via
    /// `AdHocToolActivated`'s `local_variables`), so re-projecting them at respawn
    /// time reads a view that already contains the first pass's applied targets —
    /// `eval_io_mappings_in` is single-pass, so a chained mapping (`x -> y`,
    /// `y -> z`) is not idempotent across the retry. Mirrors the "project once,
    /// reuse verbatim" pattern PR #1171 introduced for the output side. Additive
    /// brand-new variant — old journals never carry it.
    AdHocCallActivitySpawn { child_seed: BTreeMap<String, Value> },
    /// An ad-hoc **call-activity tool** output-collection *type* incident (#1176):
    /// the tool's completion parked because the container `outputCollection`
    /// target is not a list (Zeebe `EXTRACT_VALUE_ERROR`). Carries the tool's
    /// single-pass *output projection* (`precomputed_output`, already evaluated
    /// once against the child process's produced variables by
    /// `complete_adhoc_call_activity_tool`) so the post-resolve redrive reuses it
    /// **verbatim** instead of re-evaluating the tool's (possibly chained) output
    /// mappings against the seeded child scope — the double-eval PR #1171 fixed on
    /// the clean path by threading `precomputed_output` through
    /// `continue_adhoc_inner_flow`. Additive brand-new variant.
    AdHocToolOutputCollection {
        precomputed_output: BTreeMap<String, Value>,
    },
    /// An ad-hoc container's completion was deferred because its
    /// `outputCollection` binding is missing from the container scope (a
    /// migration renamed the collection, #1630 review). The incident sits on
    /// the CONTAINER; resolution re-drives the container completion
    /// (engine `Step::CompleteAdHoc`) with the same `cancel` flag, once the
    /// operator has repaired the binding. Additive brand-new variant.
    AdHocContainerCompletion { cancel: bool },
    /// A job-worker element's job properties (`zeebe:taskDefinition` type /
    /// retries) failed to evaluate when its job was to be created (#1390, Zeebe
    /// `BpmnJobBehavior.evaluateJobExpressions` -> `EXTRACT_VALUE_ERROR`). The
    /// element instance stays activated with no job; resolution re-attempts the
    /// job creation (engine `Step::CreateJob`) against the then-current
    /// variables. Additive brand-new variant — old journals never carry it.
    JobCreation,
    /// An ad-hoc (agent) container's agent-job `type` / `retries` expression
    /// failed when the job for the next agent turn was to be minted (#1398
    /// review). The container stays activated with its collected results,
    /// active tools and iteration state intact; resolution re-mints ONLY the
    /// agent job (engine `Step::MintAdHocAgentJob`) — re-running the
    /// container's activation would reset its `outputCollection` and
    /// `AdHocState`. Covers nested containers (the job type is resolved off the
    /// parent catalog). Additive brand-new variant — old journals never carry it.
    AdHocAgentJob,
    /// An **execution listener**'s job `type` / `retries` expression failed
    /// when listener `listener_index` of the element's `event_type` chain was
    /// to be minted (#1398 review). Resolution RESTARTS the chain at listener 0
    /// (Zeebe parity, #1406 finding 7): a `start` chain re-runs the activation
    /// (input mappings re-applied), an `end` chain re-mints listener 0 without
    /// re-running the completion-time work. `listener_index` is kept as the
    /// diagnostic record of which listener failed. Additive brand-new variant
    /// — old journals never carry it.
    ExecutionListenerJob {
        event_type: crate::model::ListenerEventType,
        listener_index: usize,
        scope: Key,
    },
    /// A terminate end event's `end` execution-listener chain parked on an
    /// incident (#985, #1430 review) — a listener job-type `EXTRACT_VALUE_ERROR`
    /// or an output-mapping `IO_MAPPING_ERROR`. Resolution re-drives the
    /// terminate end's completion: output mappings are re-projected and the
    /// chain restarts at listener 0 (Zeebe parity, #1406 finding 7). The marker
    /// also suppresses a duplicate `ElementCompleting` on the re-drive.
    /// `outputs_applied` is historical (it recorded whether the projection had
    /// already run, back when the re-drive skipped it); it is still written —
    /// always `false` now — and decoded so the persisted shape is unchanged, but
    /// is no longer consulted. Additive brand-new variant — old journals never
    /// carry it.
    TerminateEndCompletion { outputs_applied: bool },
    /// A multi-instance **child**'s job properties (type / retries) failed to
    /// evaluate after its per-child input mappings were already applied (#1390,
    /// #1399 review): resolution re-runs only the child's behaviour against its
    /// existing scope — it must **not** re-apply the (possibly non-idempotent,
    /// e.g. `=item + 1 -> item`) input mappings that already succeeded. Additive
    /// brand-new variant — old journals never carry it.
    MiChildBehaviour { body_key: Key, index: usize },
    /// A call-activity **output**-mapping failure: re-project the captured child
    /// result through the call activity's output mappings and complete it. The
    /// child variables are captured here because the completed child instance
    /// that produced them is gone by resolution time.
    CallActivityCompletion {
        child_variables: BTreeMap<String, Value>,
    },
    /// An ad-hoc **tool** job-type failure (#1390, `EXTRACT_VALUE_ERROR`): the
    /// tool child was never created, so resolution re-activates the tool with
    /// its original seed `variables` — the same clean-retry shape as
    /// [`Self::AdHocToolActivation`]. Additive brand-new variant.
    AdHocToolJobType {
        element_id: ElementId,
        variables: BTreeMap<String, Value>,
        /// The execution path the tool continues (#633), see
        /// [`crate::Event::AdHocToolActivated`]'s `path_root`.
        #[cfg_attr(
            feature = "serde",
            serde(default, skip_serializing_if = "Option::is_none")
        )]
        path_root: Option<Key>,
    },
    /// A task-listener job's `type` / `retries` expression failed (#1398): the
    /// user task rests with its deferred transition and no listener job; the
    /// incident sits on the user task's element instance. Resolution re-mints
    /// the job of listener `listener_index` of the `event_type` chain on task
    /// `user_task_key` (Zeebe raises the task-listener job's
    /// `EXTRACT_VALUE_ERROR` and retries the job creation on resolution).
    TaskListenerJob {
        user_task_key: Key,
        event_type: crate::model::TaskListenerEventType,
        listener_index: usize,
    },
    /// An activation-time **behaviour** expression failed AFTER the element's
    /// input mappings and `start` execution listeners already succeeded (a job
    /// type/retries, user-task assignee/candidate/date, boundary or catch-event
    /// trigger expression, ad-hoc active-elements collection — #1398 review):
    /// resolution re-runs ONLY the activation body (the behaviour), never the
    /// already-applied input mappings (which may be non-idempotent, e.g.
    /// `=counter + 1 -> counter`) or the already-run start listeners (Zeebe
    /// retries the failed behaviour, not the whole activation). Distinct from
    /// [`Self::Activation`], which re-applies inputs because THEY failed.
    /// Additive brand-new variant — old journals never carry it.
    ActivationBody,
    /// Like [`Self::ActivationBody`], but the failure happened BEFORE the
    /// element reached `ACTIVATED` (a job-property expression failing in a fresh
    /// activation, Zeebe `JobWorkerTaskProcessor.onActivate` failing before
    /// `transitionToActivated`): the successful body re-run emits
    /// `ElementActivated` first. Distinct from [`Self::ActivationPending`],
    /// which re-applies the input mappings (they are what failed there); here
    /// the inputs already succeeded, so only the behaviour re-runs. Additive
    /// brand-new variant — old journals never carry it.
    ActivationBodyPending,
    /// A **timer boundary event**'s expression failed while its host's other
    /// subscriptions were being armed (#1398 review): the host's job and any
    /// already-armed boundaries stay live, so a full activation re-drive would
    /// duplicate the host job and re-arm unrelated boundaries. Resolution
    /// resumes arming AT this boundary — it and every sibling after it in the
    /// deterministic arming order (`Engine::armable_boundaries`), which were
    /// left un-armed — re-evaluating their expressions against
    /// the host's scope with `base` as the scheduling base (the host's flow
    /// scope — the same view `Engine::arm_boundary_events` evaluates against).
    /// Additive brand-new variant — old journals never carry it.
    BoundaryTimer {
        /// Id of the boundary event whose timer is re-armed on resolution.
        boundary_element_id: ElementId,
        /// Scope the boundary's expression evaluates against (the host's flow
        /// scope), captured so the retry sees the same view arming did.
        base: Key,
    },
    /// A **repeating timer cycle**'s FEEL expression failed while the fired
    /// timer was being re-armed for its next interval (#1596 review): a
    /// non-interrupting boundary or non-interrupting event sub-process timer
    /// whose cycle no longer evaluates. Resolution retries ONLY that re-arm —
    /// never the host's activation, which would re-arm the cycle with the
    /// definition's full `Rn` repetition count and let a bounded cycle fire
    /// more than `n` times. Carries the fired timer's `kind`, its `due_at`
    /// (`previous_due_at`, the base the next interval is scheduled from) and its
    /// pre-fire `remaining` repetition count, so the re-armed timer resumes the
    /// partially consumed cycle exactly. Additive brand-new variant — old
    /// journals never carry it.
    TimerCycleRearm {
        kind: TimerKind,
        previous_due_at: u64,
        remaining: Option<u32>,
    },
    /// A multi-instance **child**'s completion failed (its `outputElement` or
    /// the body's `completionCondition` raised — #1398 review): resolution
    /// re-drives the child's completion. `output_overlay` preserves the
    /// already-projected outputs of a CALL-ACTIVITY child (the callee's
    /// propagated variables plus the activity's applied `zeebe:output` mappings)
    /// — the callee process instance that produced them is gone by resolution
    /// time, so without them the retry would collect `null` or fail again.
    /// `None` for a service-task / sub-process child, whose outputs still live
    /// in its own scope. Additive brand-new variant — old journals never
    /// carry it.
    MiChildCompletion {
        body_key: Key,
        output_overlay: Option<BTreeMap<String, Value>>,
    },
}

impl IoMappingRedrive {
    /// Whether this redrive parks its element instance in ACTIVATING — the
    /// failure was raised before `ElementActivated`, so the token is owed that
    /// marker once the resolved re-drive succeeds (#1429). A legacy snapshot
    /// (written before the `activating` set existed) carries this owed state
    /// only implicitly, in its active incidents; restore reconstructs the set
    /// from exactly these redrives.
    pub fn parks_in_activating(&self) -> bool {
        matches!(
            self,
            IoMappingRedrive::ActivationPending | IoMappingRedrive::ActivationBodyPending
        )
    }

    /// Whether resolving this redrive re-runs the element's **activation body**
    /// (the step that, for a process-level start event, arms the root's event
    /// sub-process triggers — `Engine::try_activation_body`). Migration's
    /// root-steadiness guard keys on this: only an activation-phase redrive
    /// (or a pending start-listener job) means the start event's body will run
    /// again, so arming now would be repeated. A completion-phase redrive
    /// (`Completion`, `TerminateEndCompletion`, an `End`-listener chain, the
    /// MI/call-activity completions) resumes completion instead — the start
    /// event's body already ran, so the root IS steady and may be armed
    /// (#1379 review).
    pub(crate) fn redrives_activation(&self) -> bool {
        match self {
            IoMappingRedrive::Activation
            | IoMappingRedrive::ActivationPending
            | IoMappingRedrive::ActivationBody
            | IoMappingRedrive::ActivationBodyPending => true,
            // A `start`-listener chain restarts the activation (`RetryActivation`);
            // an `end` chain resumes completion.
            IoMappingRedrive::ExecutionListenerJob { event_type, .. } => {
                *event_type == crate::model::ListenerEventType::Start
            }
            _ => false,
        }
    }
}

/// Lifecycle state of an incident. Incidents are retained after resolution (as
/// `Resolved`) so they remain queryable as an audit trail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IncidentState {
    /// Raised and parking a token; awaiting resolution.
    Active,
    /// Resolved: the failed work was retried. The record is kept for history.
    Resolved,
}

/// A raised incident: a token parked because something went wrong (a job
/// exhausted its retries, an exclusive gateway matched no flow, or a thrown
/// business error went uncaught). Incidents are resolved with
/// [`crate::Command::ResolveIncident`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Incident {
    pub key: Key,
    pub instance_key: Key,
    /// The parked element instance the incident sits on.
    pub element_instance_key: Key,
    pub element_id: ElementId,
    /// What went wrong.
    pub kind: IncidentKind,
    /// The lifecycle phase / projection to replay on resolution (phase-driven
    /// recovery — see [`IoMappingRedrive`]). Present for every
    /// [`IncidentKind::IoMapping`] incident, and also for the ad-hoc
    /// call-activity tool recovery paths (#1176) that park on an
    /// [`IncidentKind::ExpressionEvaluation`] (output-collection type) or
    /// [`IncidentKind::CalledElementError`] (child-spawn) incident while carrying
    /// a preserved single-pass projection to reuse verbatim on redrive. `None`
    /// for every other incident (whose recovery is derived from the kind).
    #[cfg_attr(feature = "serde", serde(default))]
    pub redrive: Option<IoMappingRedrive>,
    /// Human-readable explanation of why the incident was raised.
    pub reason: String,
    /// The job whose retry exhaustion caused this incident, if any. Only
    /// job-incidents (`Some`) can be recovered by updating retries and
    /// resolving; gateway/uncaught-error incidents carry `None`.
    pub job_key: Option<Key>,
    /// The logical instant at which the incident was raised, in the same units
    /// the host feeds the engine as `now` (Unix epoch milliseconds on the
    /// server). Sourced from the command's clock, recorded on the event, and so
    /// preserved exactly on replay.
    pub created_at: u64,
    /// Lifecycle state. `Active` while parking a token; `Resolved` once the
    /// failed work has been retried (the record is retained for audit).
    pub state: IncidentState,
    /// The logical instant at which the incident was resolved, if it has been.
    pub resolved_at: Option<u64>,
    /// A caller-supplied reference recorded against the resolution for
    /// traceability (the REST `operationReference`), if any.
    pub operation_reference: Option<i64>,
}

impl Incident {
    /// The element instance this incident leaves owed an `ElementActivated` at its
    /// listener-chain drain (#1429), if it does. Some only while the incident is
    /// [`IncidentState::Active`] and its redrive parks the token in ACTIVATING
    /// ([`IoMappingRedrive::parks_in_activating`]) — the single predicate behind
    /// [`reconstruct_owed_activations`], so a legacy snapshot's restore and a
    /// per-instance rehydrate can never drift on what counts as an owed marker.
    pub(crate) fn owed_activation(&self) -> Option<Key> {
        if self.state == IncidentState::Active
            && self
                .redrive
                .as_ref()
                .is_some_and(IoMappingRedrive::parks_in_activating)
        {
            Some(self.element_instance_key)
        } else {
            None
        }
    }
}

/// Lifecycle state of a timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TimerState {
    /// Armed and waiting: it fires once a clock tick finds it due.
    Created,
    /// Fired: its token has been released. Retained so it is not re-fired.
    Triggered,
    /// Cancelled before firing because the element it guarded left the flow
    /// first (e.g. a boundary timer whose activity completed, or a sibling
    /// boundary timer when another boundary on the same activity fired).
    /// Retained for audit; never fires.
    Canceled,
}

/// What a timer guards, which decides what firing it does.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TimerKind {
    /// A timer intermediate catch event: the timer's `element_instance_key` is
    /// the catch event itself, and firing completes it, resuming the token along
    /// the event's outgoing flow.
    IntermediateCatch,
    /// An interrupting timer boundary event attached to an activity: the timer's
    /// `element_instance_key`/`element_id` are the *attached activity*, and
    /// firing cancels the activity (and any job parked on it) and takes the
    /// boundary event's outgoing flow.
    InterruptingBoundary {
        /// Id of the boundary event whose outgoing flow runs when the timer fires.
        boundary_element_id: ElementId,
    },
    /// A non-interrupting timer boundary event attached to an activity: like
    /// [`InterruptingBoundary`], but firing leaves the activity (and its job)
    /// running and merely spawns a parallel token along the boundary event's
    /// outgoing flow.
    ///
    /// [`InterruptingBoundary`]: TimerKind::InterruptingBoundary
    NonInterruptingBoundary {
        /// Id of the boundary event whose outgoing flow runs when the timer fires.
        boundary_element_id: ElementId,
    },
    /// The timer start event of an **event sub-process** (#1555), armed when
    /// its enclosing scope activates. The timer's `element_instance_key` is the
    /// enclosing scope (the embedded sub-process instance, or `0` for the
    /// process root) and its `element_id` the event sub-process's start event.
    /// Firing activates the event sub-process in that scope — tearing the
    /// scope's other children down first when `interrupting`. A non-interrupting
    /// cycle re-arms after each fire.
    EventSubProcess {
        /// Id of the event sub-process element to activate.
        esp_element_id: ElementId,
        /// Whether firing interrupts the enclosing scope.
        interrupting: bool,
    },
}

/// An armed timer holding a token on a timer intermediate catch event until its
/// `due_at` instant passes. A clock tick ([`crate::Command::TriggerTimers`])
/// fires every due timer, releasing its token along the event's outgoing flow.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Timer {
    pub key: Key,
    pub instance_key: Key,
    /// The element instance the token rests on while waiting: the catch event
    /// itself for an intermediate timer, or the attached activity for a boundary
    /// timer.
    pub element_instance_key: Key,
    pub element_id: ElementId,
    /// The logical instant at which the timer becomes due, in the host's clock
    /// units (Unix epoch milliseconds on the server). Carried on the
    /// [`crate::Event::TimerCreated`] event, so replay reconstructs it exactly.
    pub due_at: u64,
    pub state: TimerState,
    /// What the timer guards, and so what firing it does.
    pub kind: TimerKind,
    /// Remaining fires of a bounded cycle (`Rn/…`) including the next one
    /// (#1596); `None` when unbounded or not a cycle.
    #[cfg_attr(feature = "serde", serde(default))]
    pub repetitions: Option<u32>,
}

/// Lifecycle state of a message subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MessageSubscriptionState {
    /// Open and waiting: a matching correlated message releases its token.
    Open,
    /// Pending placement: the catch element's token is parked on the **instance**
    /// partition, but the canonical subscription lives on a *different* partition
    /// (`hash(correlation_key)`). This record is the instance partition's local
    /// view, awaiting a [`crate::Command::CorrelateMessageSubscription`]
    /// continuation routed back from the message partition. Only ever produced
    /// when `num_partitions > 1` and the correlation key hashes off-partition; a
    /// single-partition host never opens an `Opening` subscription.
    Opening,
    /// Correlated: a matching message arrived and released its token. Retained
    /// so it is not correlated twice.
    Correlated,
    /// Cancelled before correlation because the element it guarded left the flow
    /// first (e.g. a boundary subscription whose activity completed, or a sibling
    /// boundary subscription when another boundary on the same activity fired).
    /// Retained for audit; never correlates.
    Canceled,
}

/// What a message subscription guards, which decides what correlating it does.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MessageSubscriptionKind {
    /// A message intermediate catch event: the subscription's
    /// `element_instance_key` is the catch event itself, and correlating
    /// completes it, resuming the token along the event's outgoing flow.
    IntermediateCatch,
    /// An interrupting message boundary event attached to an activity: the
    /// subscription's `element_instance_key`/`element_id` are the *attached
    /// activity*, and correlating cancels the activity (and any job parked on it)
    /// and takes the boundary event's outgoing flow.
    InterruptingBoundary {
        /// Id of the boundary event whose outgoing flow runs when a message is
        /// correlated.
        boundary_element_id: ElementId,
    },
    /// A non-interrupting message boundary event attached to an activity: like
    /// [`InterruptingBoundary`], but correlating leaves the activity (and its
    /// job) running and merely spawns a parallel token along the boundary event's
    /// outgoing flow. The subscription stays open, so every matching message
    /// spawns another token.
    ///
    /// [`InterruptingBoundary`]: MessageSubscriptionKind::InterruptingBoundary
    NonInterruptingBoundary {
        /// Id of the boundary event whose outgoing flow runs when a message is
        /// correlated.
        boundary_element_id: ElementId,
    },
    /// The message / signal / conditional start event of an **event
    /// sub-process** (#1555), armed when its enclosing scope activates. The
    /// subscription's `element_instance_key` is the enclosing scope (the
    /// embedded sub-process instance, or `0` for the process root) and its
    /// `element_id` the event sub-process's start event. Triggering activates
    /// the event sub-process in that scope (interrupting the scope's other
    /// children first when `interrupting`); a non-interrupting subscription
    /// stays open so every trigger spawns another event sub-process instance.
    EventSubProcess {
        /// Id of the event sub-process element to activate.
        esp_element_id: ElementId,
        /// Whether triggering interrupts the enclosing scope.
        interrupting: bool,
    },
}

impl MessageSubscriptionKind {
    /// Whether a subscription of this kind stays open after it triggers (a
    /// non-interrupting boundary or a non-interrupting event sub-process start
    /// fires repeatedly); every other kind settles on its first trigger. The
    /// single source of truth for the message / signal / conditional appliers.
    pub fn stays_open_after_trigger(&self) -> bool {
        matches!(
            self,
            MessageSubscriptionKind::NonInterruptingBoundary { .. }
                | MessageSubscriptionKind::EventSubProcess {
                    interrupting: false,
                    ..
                }
        )
    }
}

/// An open message subscription holding a token on a message catch element until
/// a matching message is correlated. A [`crate::Command::CorrelateMessage`] whose
/// name and correlation key match an open subscription releases its token (an
/// intermediate catch) or interrupts its activity (an interrupting boundary).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MessageSubscription {
    pub key: Key,
    pub instance_key: Key,
    /// The element instance the token rests on while waiting: the catch event
    /// itself for an intermediate subscription, or the attached activity for a
    /// boundary subscription.
    pub element_instance_key: Key,
    pub element_id: ElementId,
    /// The BPMN message name this subscription waits for.
    pub message_name: String,
    /// The resolved correlation value: the stringified value of the instance
    /// variable the catch element correlates on, captured when the subscription
    /// opened. A message correlates only when its `correlation_key` equals this.
    pub correlation_key: String,
    pub state: MessageSubscriptionState,
    /// What the subscription guards, and so what correlating it does.
    pub kind: MessageSubscriptionKind,
    /// The `message_key`s already correlated to this subscription — recorded
    /// only for a kind that [`stays_open_after_trigger`](MessageSubscriptionKind::stays_open_after_trigger)
    /// (a one-shot kind settles on its first correlation, which already makes a
    /// redelivered continuation a no-op). A routed
    /// [`crate::Command::CorrelateMessageSubscription`] is delivered
    /// at-least-once, so a persistent subscription must recognise a
    /// redelivered `message_key` and ignore it, while still accepting every
    /// *distinct* message. Bounded by the distinct messages the subscription
    /// actually correlated, and dropped with the subscription. Additive
    /// (`serde(default)`, omitted when empty), so older snapshots decode
    /// unchanged and one-shot subscriptions serialize byte-identically.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")
    )]
    pub correlated_message_keys: std::collections::BTreeSet<Key>,
    /// The subscribing instance's starting message (#2198, see
    /// [`ProcessInstance::start_message_key`]): never correlated to this
    /// subscription, live or buffered. `None` when the instance was not
    /// message-started (`serde(default)`, omitted when `None`).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub start_message_key: Option<Key>,
    /// The subscribing instance's BPMN process id (#3595), so the message
    /// partition can authorize a synchronous correlation against it while
    /// the instance lives on another partition. `None` on a record written
    /// before #3595 or routed while a peer lacked the capability (the
    /// check then fails closed to a wildcard grant). Additive
    /// (`serde(default)`, omitted when `None`).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub process_id: Option<String>,
    /// The buffered delivery this (message-partition, canonical) subscription
    /// sent to a REMOTE instance and is awaiting the instance partition's
    /// acknowledgement for (#1949, Zeebe `CORRELATING`): the in-flight
    /// delivery and its reservation, event-sourced so they survive routing
    /// failures, leader changes and restarts (the host re-drives it from
    /// [`crate::Engine::pending_buffered_deliveries`]). While set, the
    /// subscription takes nothing more and the reserved message never
    /// expires; a [`crate::Event::MessageCorrelationAcknowledged`] settles
    /// it. Additive (`serde(default)`, omitted when `None`).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub awaiting_ack: Option<AwaitingAck>,
    /// The earliest buffered entry `(seq, message_key)` whose reservation was
    /// released (#1949) while this subscription could not take it (it was
    /// awaiting its own ack): its next scan must start no later than this,
    /// so the released message is not skipped by the resume-after-consumed
    /// cursor. Cleared once that scan ran. Additive, omitted when `None`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub rescan_from: Option<(u64, Key)>,
    /// Instance-partition `Opening` record only (#1949): the last answer this
    /// partition gave a buffered delivery to it was a DEFERRAL (the instance
    /// was suspended), so the message partition holds a backlog this
    /// subscription has not seen. Set/cleared by applying
    /// [`crate::Event::MessageCorrelationAcknowledging`] (deferred / not).
    /// While set and the instance is active, the host re-drives the resume
    /// handshake from [`crate::Engine::pending_resume_handshakes`], so a
    /// handshake lost after `ResumeInstance` committed is recovered.
    /// Additive, omitted when `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub resume_pending: bool,
    /// Instance-partition `Opening` record only (#1949): bumped on every
    /// DEFERRED answer, carried through the resume handshake and its
    /// confirmation. Only a confirmation of the current generation clears
    /// `resume_pending`, so a delayed confirmation of an older resume cannot
    /// erase a newer obligation. Additive.
    #[cfg_attr(feature = "serde", serde(default))]
    pub resume_generation: u64,
    /// Message-partition (canonical) one-shot record only (#1949): its last
    /// ack-paced delivery was DEFERRED (the instance is suspended), which
    /// re-opened it while the deferred backlog still waits for the resume
    /// handshake. While set, an unpaced live publication must not settle it
    /// (the suspended instance would drop that delivery and the handshake
    /// would then find the record settled, stranding the backlog): the
    /// publication waits (buffered) like any other message. Cleared by
    /// [`crate::Event::MessageSubscriptionResumed`]. Additive, omitted when
    /// `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub deferred: bool,
    /// Instance-partition `Opening` record only (#1949): the newest
    /// `delivery_key` this subscription has answered. Delivery keys are
    /// minted monotonically by the subscription's single message partition,
    /// so an answer to an OLDER delivery (a late duplicate, even one whose
    /// ledger entry was evicted) never moves the resume state. Kept with the
    /// subscription, not in the bounded ledger. Additive, omitted when 0.
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "is_zero_key"))]
    pub last_answered_delivery: Key,
}

/// `serde` skip predicate for [`MessageSubscription::last_answered_delivery`].
#[cfg(feature = "serde")]
fn is_zero_key(key: &Key) -> bool {
    *key == 0
}

/// An in-flight buffered delivery awaiting its acknowledgement (#1949): see
/// [`MessageSubscription::awaiting_ack`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AwaitingAck {
    /// The reserved buffered message.
    pub message_key: Key,
    /// The routed delivery's stable key: a re-driven send reuses it, so the
    /// instance partition recognises the duplicate and only re-acks.
    pub delivery_key: Key,
}

/// A signal recipient's output-mapping variable writes staged across
/// commands (#3611, [`State::staged_signal_outputs`]).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct StagedSignalOutput {
    /// The halted recipient instance.
    pub instance_key: Key,
    /// The broadcast delivering it: the staging's generation. A commit or
    /// clear of another broadcast never touches this buffer.
    pub signal_key: Key,
    /// Chunks staged so far (the next chunk's `seq`).
    pub chunks: u64,
    /// The pinned FEEL clock every continuation evaluates the recipient's
    /// output mappings under, so `now()`/`today()` give the staged result
    /// again (the first chunk's command's).
    pub now_ms: u64,
    /// The pinned FEEL random stream (`random number()`, `uuid()`), as at
    /// the first chunk's evaluation.
    pub rng_state: u64,
    /// The staged token stream ([`crate::state::staged_output`]), in order.
    pub tokens: Vec<StagedToken>,
}

/// A fan-out command that has processed a chunk and has more to do (#2578):
/// durable engine state, written by [`crate::Event::FanoutContinuationRecorded`]
/// and removed by [`crate::Event::FanoutContinuationCleared`], so it survives
/// snapshots, replay and a leader change. The leader's tick reads
/// [`State::pending_fanouts`] and proposes a
/// [`crate::Command::ContinueFanout`] for each until it is cleared.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FanoutContinuation {
    /// A signal broadcast with subscriptions left to deliver. Snapshot
    /// semantics (Zeebe parity): only subscriptions that existed when the
    /// broadcast was processed (key at or below `watermark`) receive it.
    SignalBroadcast {
        signal_key: Key,
        signal_name: String,
        variables: BTreeMap<String, Value>,
        /// The highest matching subscription key at the first chunk.
        watermark: Key,
        /// The last subscription key already delivered (exclusive bound).
        cursor: Key,
        /// The caller's `operationReference` (#1556) of the originating
        /// command, stamped on every later chunk's records so the whole
        /// cascade stays auditable to one operation.
        #[cfg_attr(feature = "serde", serde(default))]
        operation_reference: Option<i64>,
    },
    /// An instance cancellation with records left to cancel. The instance is
    /// `TERMINATING` from the first chunk; each chunk recomputes what is
    /// still live, so no cursor is needed.
    CancelInstance {
        instance_key: Key,
        /// As [`FanoutContinuation::SignalBroadcast::operation_reference`].
        #[cfg_attr(feature = "serde", serde(default))]
        operation_reference: Option<i64>,
        /// A forced teardown (#3589): a call-activity descendant torn down
        /// with its parent's interrupted scope (#3049) is discarded outright
        /// — no `canceling` listeners start, as when the teardown fits one
        /// command. `false` for a `CancelInstance` command's chunked cancel
        /// (and every record written before the field existed).
        #[cfg_attr(
            feature = "serde",
            serde(default, skip_serializing_if = "std::ops::Not::not")
        )]
        forced: bool,
    },
    /// A message-start deferred-queue drain (#3645) with expired, suspended
    /// or deleted entries left to drop after the lock on
    /// `(process_id, correlation_key)` was released. Each chunk drops a
    /// budgeted slice and, once the dead prefix is gone, starts the next
    /// live deferred start under a fresh lock.
    DeferredStartDrain {
        process_id: String,
        correlation_key: String,
        /// As [`FanoutContinuation::SignalBroadcast::operation_reference`]:
        /// the releasing command's, inherited by every chunk (r4985072274).
        #[cfg_attr(
            feature = "serde",
            serde(default, skip_serializing_if = "Option::is_none")
        )]
        operation_reference: Option<i64>,
    },
    /// A same-instance scope teardown an interrupting signal recipient's
    /// trigger would emit, split across commands (#3559) because it exceeds
    /// the fan-out byte budget on its own. Keyed by the recipient's signal
    /// subscription. While it is pending, the scope (`scope_element_instance_key`
    /// and everything inside it; `0` is the whole instance) is halted:
    /// commands against its elements are rejected and its triggers do not
    /// fire, while the instance itself stays active. Each chunk terminates the
    /// innermost live members within the budget; the broadcast delivers the
    /// trigger once what is left fits, and clears this continuation first.
    ScopeTeardown {
        instance_key: Key,
        /// The interrupted scope: the attached activity of an interrupting
        /// boundary, or the host scope of an interrupting event sub-process.
        scope_element_instance_key: Key,
        /// The recipient's signal subscription (also the continuation key).
        subscription_key: Key,
        /// The broadcast whose delivery started this teardown (#3559
        /// review): only that broadcast may deliver to the reserved
        /// recipient while the teardown is pending. `0` (a record written
        /// before the field existed) reserves it for no particular one.
        #[cfg_attr(feature = "serde", serde(default))]
        signal_key: Key,
        /// As [`FanoutContinuation::SignalBroadcast::operation_reference`].
        #[cfg_attr(feature = "serde", serde(default))]
        operation_reference: Option<i64>,
        /// The containers whose `ElementTerminating` the first chunk already
        /// journaled, parent first (#3559 review): the interrupted activity
        /// of a boundary and every member with another member (or a called
        /// instance) inside it. Zeebe's parent-before-child lifecycle order
        /// needs a container's TERMINATING ahead of its first descendant's,
        /// which a chunk terminating innermost members first would invert;
        /// while the continuation is pending (and for the rest of the
        /// command that clears it) every termination site skips the
        /// duplicate TERMINATING of these keys. Empty for a record written
        /// before the field existed.
        ///
        /// Staged within the byte budget (#3698): a record whose
        /// `subscription_key` differs from its own key is an announcement
        /// stage of the teardown keyed by that subscription. It carries only
        /// the containers one later command announced (or the calls one
        /// registration announced), runs no chunk and is cleared with its
        /// teardown, so no single record or command grows with the number
        /// of containers.
        #[cfg_attr(feature = "serde", serde(default))]
        announced: Vec<Key>,
    },
}

impl FanoutContinuation {
    /// Whether this is a forced (#3589) `CancelInstance` teardown, the one
    /// shape a pre-#3049 reader misreads (#3558): it drops `forced` and runs
    /// the descendants' `canceling` listeners.
    pub fn is_forced_teardown(&self) -> bool {
        matches!(
            self,
            FanoutContinuation::CancelInstance { forced: true, .. }
        )
    }

    /// Whether this continuation depends on
    /// `fanout-teardown-continuations-v1` (#3558): a forced teardown (see
    /// [`Self::is_forced_teardown`]) or a [`Self::DeferredStartDrain`]
    /// (#3645, r4988784874) or a [`Self::ScopeTeardown`] (#3559), variants
    /// an older reader cannot decode. Any of them latches `State::fanout_teardown_latched`, so the requirement survives
    /// compaction and restart.
    pub fn requires_teardown_capability(&self) -> bool {
        self.is_forced_teardown()
            || matches!(
                self,
                FanoutContinuation::DeferredStartDrain { .. }
                    | FanoutContinuation::ScopeTeardown { .. }
            )
    }
}

/// An open **signal** subscription holding a token on a signal catch element (or
/// guarding an activity via a signal boundary) until a matching signal is
/// broadcast. Unlike a [`MessageSubscription`], a signal correlates by **name
/// only** (there is no correlation key): a [`crate::Command::BroadcastSignal`]
/// whose `signal_name` matches an open subscription releases its token (an
/// intermediate catch) or interrupts its activity (an interrupting boundary).
/// A broadcast fans out to **every** matching open subscription across all
/// instances. The `kind` reuses [`MessageSubscriptionKind`] (the token-advance
/// semantics are identical to messages).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SignalSubscription {
    pub key: Key,
    pub instance_key: Key,
    /// The element instance the token rests on while waiting: the catch event
    /// itself for an intermediate subscription, or the attached activity for a
    /// boundary subscription.
    pub element_instance_key: Key,
    pub element_id: ElementId,
    /// The BPMN signal name this subscription waits for.
    pub signal_name: String,
    pub state: MessageSubscriptionState,
    /// What the subscription guards, and so what correlating it does. Reuses the
    /// message subscription kind — the outcomes are identical.
    pub kind: MessageSubscriptionKind,
}

/// An open **conditional** subscription holding a token on a conditional
/// intermediate catch event (or guarding an activity via a conditional boundary)
/// until its FEEL `condition` becomes `true`. Unlike message/signal
/// subscriptions there is no external trigger: the engine evaluates `condition`
/// against the instance variables when the subscription opens and again whenever
/// one of `referenced_vars` changes, firing when it yields `true`. An
/// interrupting subscription (intermediate catch or interrupting boundary) fires
/// once; a non-interrupting boundary stays open and can fire repeatedly. The
/// `kind` reuses [`MessageSubscriptionKind`] (the token-advance semantics are
/// identical to messages/signals).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ConditionalSubscription {
    pub key: Key,
    pub instance_key: Key,
    /// The element instance the token rests on while waiting: the catch event
    /// itself for an intermediate subscription, or the attached activity for a
    /// boundary subscription.
    pub element_instance_key: Key,
    pub element_id: ElementId,
    /// The FEEL condition (as authored, `=`-marker included) evaluated to decide
    /// whether the event fires.
    pub condition: String,
    /// The root variable names `condition` references, sorted. The engine
    /// re-evaluates the condition only when a variable in this set changes; an
    /// empty set means the condition depends on no variable (evaluated on open
    /// only).
    pub referenced_vars: Vec<String>,
    pub state: MessageSubscriptionState,
    /// What the subscription guards, and so what firing it does.
    pub kind: MessageSubscriptionKind,
}

/// A process-level subscription on a **message start event**: a correlating
/// message whose name matches creates a new instance of `process_id` (starting
/// at `start_element_id`). Unlike a [`MessageSubscription`] it is not bound to an
/// instance and never settles — it stays open for the life of the deployment,
/// minting a new instance on every matching message. Keyed in [`State`] by
/// message name; re-deploying a process with the same start message replaces it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MessageStartSubscription {
    /// The definition (and version) whose instances this start event creates.
    pub process_definition_key: Key,
    pub process_id: String,
    /// The BPMN message name that triggers a new instance.
    pub message_name: String,
    /// The start event element a new instance begins at.
    pub start_element_id: ElementId,
    /// The MCP tool name declared on the start event via the
    /// `io.camunda.tool:name` zeebe:property (Camunda 8.10 MCP gateway, #1499),
    /// when present. Additive: `None` for subscriptions serialized before this
    /// field existed.
    #[cfg_attr(feature = "serde", serde(default))]
    pub tool_name: Option<String>,
    /// The start event's `zeebe:properties` subset whose keys carry the
    /// `io.camunda.tool:` prefix, retained so API surfaces (the
    /// `/mcp/processes` tool list, the REST `toolProperties` field) can read
    /// the tool description / input schema without re-parsing the BPMN XML.
    /// Empty when the start event declares no tool properties and for
    /// subscriptions serialized before this field existed.
    #[cfg_attr(feature = "serde", serde(default))]
    pub tool_properties: std::collections::BTreeMap<String, String>,
}

/// A process-level **timer start event**: an armed timer that creates a new
/// instance of `process_id` when it becomes due. A `repeating` timer (a BPMN
/// cycle) re-arms for another `interval_millis` after each fire; a one-shot (a
/// BPMN duration) fires exactly once and is then retained as `due_at = None`.
/// Keyed in [`State`] by its own `timer_key`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct StartTimer {
    pub timer_key: Key,
    /// The definition (and version) whose instances this start event creates.
    pub process_definition_key: Key,
    pub process_id: String,
    /// The start event element a new instance begins at.
    pub start_element_id: ElementId,
    /// The instant the timer is next due, or `None` once a one-shot has fired.
    pub due_at: Option<u64>,
    /// The period between fires (and the initial delay), in the host's clock units.
    pub interval_millis: u64,
    /// Whether the timer re-arms after firing (a cycle) or fires once.
    pub repeating: bool,
    /// Remaining fires of a bounded cycle (`Rn/…`) including the next one
    /// (#1596); `None` when unbounded or not a cycle.
    #[cfg_attr(feature = "serde", serde(default))]
    pub repetitions: Option<u32>,
}

/// A deployed process definition together with the identity the engine assigned
/// it at deploy time.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeployedProcess {
    /// Unique key for this specific process definition (and version).
    pub key: Key,
    /// Version number, incremented per process id across deployments (starts 1).
    pub version: i32,
    /// The deployment this definition was registered under (Zeebe
    /// `deploymentKey`): the membership handle a `deployment`-bound form or
    /// linked resource resolves against (#1193). `0` for a definition restored
    /// from a pre-#1193 snapshot (or seeded from one), whose deployment
    /// membership is unknown — such a definition matches no `deployment`
    /// binding and surfaces a resolvable incident instead of a mis-binding.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deployment_key: Key,
    /// The static, executable definition.
    pub definition: ProcessDefinition,
}

/// How a leased job was settled — the outcome half of the idempotency key, so a
/// replay is recognized only when it re-asserts the *same* outcome (#1181).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum JobSettlementOutcome {
    Completed,
    Failed,
    ErrorThrown,
}

/// One settlement-ledger entry ([`State::settled_jobs`]): the outcome half of
/// the idempotency key, so a replay is recognized only when it re-asserts the
/// *same* outcome under the *same* lease token (#1181).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JobSettlement {
    /// The lease token of the activation that settled the job.
    pub lease_token: String,
    pub outcome: JobSettlementOutcome,
}

/// Upper bound on [`State::settled_jobs`]. Beyond it the entries with the
/// smallest job keys (the oldest jobs) are dropped; a replay that old degrades
/// to the pre-#1181 answer (409/404), never to a double settlement.
pub const SETTLED_JOB_LEDGER_CAP: usize = 65_536;

/// Upper bound on the lease tokens retained **per job** in
/// [`State::settled_jobs`] (#1181). Repeated fail/reactivate cycles append one
/// token per activation; beyond this the oldest token of that job is dropped,
/// so the ledger's total size is bounded by
/// `SETTLED_JOB_LEDGER_CAP * SETTLED_TOKENS_PER_JOB_CAP` entries. A replay of a
/// dropped token on a still-live job remains fenced by [`Job::settled_tokens`].
pub const SETTLED_TOKENS_PER_JOB_CAP: usize = 8;

/// Upper bound on the **settled** entries of [`State::routed_deliveries`]
/// (#1497). Beyond it the settled entries this partition **applied earliest**
/// are dropped (FIFO in the recipient's own applied order — never by key
/// value: keys sort by source partition first, so key-order eviction would let
/// a fresh delivery from a low partition evict itself the moment it is
/// recorded). A re-delivery that old degrades to the pre-#1497 answer (applied
/// again), never to a lost first delivery — the same
/// degrade-to-previous-behaviour rule as [`SETTLED_JOB_LEDGER_CAP`].
///
/// An entry carrying an **unsettled receipt** (#1949) is exempt: it is
/// pinned outside the cap until the message partition confirms it applied the
/// ack ([`crate::Event::MessageCorrelationReceiptSettled`]). Until then the
/// sender may still re-drive the delivery, and answering it from current state
/// instead of the receipt could release a reservation the token already
/// consumed — a duplicate correlation, not a degraded dedup. The pinned set is
/// bounded by the deliveries still awaiting their ack on a message partition
/// (at most one per subscription).
///
/// A keyed start-instance dispatch is pinned the same way (#2404,
/// [`RoutedDelivery::awaiting_ack`]) until its sender acknowledges the
/// receipt: the sender re-drives the dispatch from durable state until then,
/// so evicting its dedup entry would let a re-drive mint a second instance.
/// That pinned set is bounded by the dispatches still awaiting an ack.
pub const ROUTED_DELIVERY_LEDGER_CAP: usize = 65_536;

/// One routed-delivery ledger entry (#1497): the source-minted `delivery_key`
/// (the dedup key) plus, for a subscription follow-up, the `subscription_key`
/// it concerned, and whether it is a **close tombstone** (a
/// `CloseMessageSubscription`) that rejects a delayed `OpenMessageSubscription`
/// for that subscription (which bears its own, different `delivery_key`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RoutedDelivery {
    pub delivery_key: Key,
    /// `Some` for a subscription open/close/correlate; `None` for a
    /// start-instance dispatch.
    #[cfg_attr(feature = "serde", serde(default))]
    pub subscription_key: Option<Key>,
    /// `true` only for a `CloseMessageSubscription` delivery.
    #[cfg_attr(feature = "serde", serde(default))]
    pub close_tombstone: bool,
    /// For an ack-paced `CorrelateMessageSubscription` (#1949): the answer
    /// this (instance) partition gave, recorded when its
    /// [`crate::Event::MessageCorrelationAcknowledging`] is applied. A
    /// duplicate (re-driven) delivery is answered with exactly this receipt,
    /// independent of the subscription's later lifetime (resume, terminal
    /// eviction). Additive, omitted when `None`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub receipt: Option<CorrelationReceipt>,
    /// The receipt was recorded AND settled (#1949): a later duplicate ack
    /// of this delivery must neither re-pin a receipt nor count as its first
    /// answer. Additive, omitted when `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub settled: bool,
    /// A keyed start-instance dispatch whose sender has not yet acknowledged
    /// the receipt (#2404): pinned outside the cap, because the sender
    /// re-drives the dispatch until it sees the receipt, and an evicted entry
    /// would let that re-drive mint a second process instance. Cleared by
    /// [`RoutedDeliveries::settle_start_dispatch`]. Additive, omitted when
    /// `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub awaiting_ack: bool,
}

/// The durable answer to one ack-paced buffered delivery (#1949): see
/// [`RoutedDelivery::receipt`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CorrelationReceipt {
    pub accepted: bool,
    pub consumed: bool,
    pub deferred: bool,
    /// The delivered message (the routing data of the ack, so a pinned
    /// receipt can re-drive its answer until it is settled). Additive.
    #[cfg_attr(feature = "serde", serde(default))]
    pub message_key: Key,
    /// The instance the delivery targeted. Additive.
    #[cfg_attr(feature = "serde", serde(default))]
    pub instance_key: Key,
    /// The message partition awaiting the ack. Additive.
    #[cfg_attr(feature = "serde", serde(default))]
    pub target_partition: u64,
    /// The resolved (post-migration) element the delivery was consumed at
    /// (#2037), re-driven with the receipt. Additive, omitted when `None`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub element_id: Option<ElementId>,
}

/// The routed-delivery ledger (#1497): dedup set + applied-order FIFO + a
/// close-tombstone index, kept consistent by [`RoutedDeliveries::record`]
/// (the only mutator). Derived solely from replicated
/// [`crate::Event::RoutedDeliveryRecorded`] records applied in log order, so
/// every replica — and every snapshot/replay — holds the identical ledger.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Deserialize),
    serde(from = "std::collections::VecDeque<RoutedDelivery>")
)]
pub struct RoutedDeliveries {
    /// Entries in the order this partition APPLIED them (oldest first), keyed
    /// by a ledger-local applied sequence number. The eviction order and the
    /// serialized source of truth (serialized as the plain applied-order list).
    order: crate::shared_map::SharedMap<u64, RoutedDelivery>,
    /// Next applied sequence number (ledger-local; never serialized).
    next_seq: u64,
    /// `delivery_key -> applied seq` membership index (derived from `order`).
    keys: crate::shared_map::SharedMap<Key, u64>,
    /// Applied seqs of every UNPINNED (evictable) entry, oldest first
    /// (derived from `order`): eviction pops its front in O(log n), so pinned
    /// receipts never add per-delivery scan work, however many are retained.
    evictable: crate::shared_map::SharedSet<u64>,
    /// `subscription_key -> delivery_key` of the live close tombstone (derived
    /// from `order`): an O(1) lookup instead of a ledger scan per open.
    tombstones: crate::shared_map::SharedMap<Key, Key>,
    /// `delivery_key -> receipt` of every retained entry carrying one
    /// (derived from `order`, #1949). Exactly the **unsettled, pinned**
    /// entries: settling a receipt removes it (see [`Self::settle_receipt`]).
    receipts: crate::shared_map::SharedMap<Key, CorrelationReceipt>,
    /// Upper bound on the settled (unpinned) entries. Not serialized: a
    /// restored ledger uses [`ROUTED_DELIVERY_LEDGER_CAP`].
    cap: usize,
}

impl Default for RoutedDeliveries {
    fn default() -> Self {
        Self {
            order: crate::shared_map::SharedMap::new(),
            next_seq: 0,
            keys: crate::shared_map::SharedMap::new(),
            evictable: crate::shared_map::SharedSet::new(),
            tombstones: crate::shared_map::SharedMap::new(),
            receipts: crate::shared_map::SharedMap::new(),
            cap: ROUTED_DELIVERY_LEDGER_CAP,
        }
    }
}

impl PartialEq for RoutedDeliveries {
    /// The cap and the ledger-local seq numbering are not replicated state:
    /// two ledgers are equal when they retain the same entries in the same
    /// applied order.
    fn eq(&self, other: &Self) -> bool {
        self.order.values().eq(other.order.values())
    }
}

impl Eq for RoutedDeliveries {}

impl RoutedDeliveries {
    /// Whether `delivery_key` was already applied (and is still retained).
    pub fn contains(&self, delivery_key: Key) -> bool {
        self.keys.contains_key(&delivery_key)
    }
    /// Whether a retained close tombstone exists for `subscription_key`.
    pub fn is_tombstoned(&self, subscription_key: Key) -> bool {
        self.tombstones.contains_key(&subscription_key)
    }
    pub fn len(&self) -> usize {
        self.order.len()
    }
    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
    /// Retained entries, oldest-applied first.
    pub fn iter(&self) -> impl Iterator<Item = &RoutedDelivery> {
        self.order.values()
    }
    /// The durable answer recorded for ack-paced delivery `delivery_key`
    /// (#1949), while it is unsettled (pinned).
    pub fn receipt(&self, delivery_key: Key) -> Option<CorrelationReceipt> {
        self.receipts.get(&delivery_key).cloned()
    }
    /// Every unsettled receipt, `(delivery_key, subscription_key, receipt)`,
    /// in applied order (#1949).
    pub fn unsettled_receipts(&self) -> impl Iterator<Item = (Key, Key, CorrelationReceipt)> + '_ {
        self.order.values().filter_map(|e| {
            e.receipt
                .clone()
                .map(|r| (e.delivery_key, e.subscription_key.unwrap_or(0), r))
        })
    }
    /// Delivery keys of every start-instance dispatch still awaiting its
    /// sender's acknowledgement (#2404), in applied order.
    pub fn unacknowledged_start_dispatches(&self) -> impl Iterator<Item = Key> + '_ {
        self.order
            .values()
            .filter(|e| e.awaiting_ack)
            .map(|e| e.delivery_key)
    }
    /// Whether `delivery_key` is a start dispatch still awaiting its sender's
    /// acknowledgement (#2404).
    pub fn is_awaiting_ack(&self, delivery_key: Key) -> bool {
        self.keys
            .get(&delivery_key)
            .and_then(|seq| self.order.get(seq))
            .is_some_and(|e| e.awaiting_ack)
    }
    /// The sender acknowledged start dispatch `delivery_key` (#2404): it no
    /// longer re-drives it, so the entry becomes an ordinary, cap-bounded
    /// dedup entry. Returns whether it was pinned.
    pub fn settle_start_dispatch(&mut self, delivery_key: Key) -> bool {
        let Some(&seq) = self.keys.get(&delivery_key) else {
            return false;
        };
        let Some(entry) = self.order.get_mut(&seq) else {
            return false;
        };
        if !entry.awaiting_ack {
            return false;
        }
        entry.awaiting_ack = false;
        if entry.receipt.is_none() {
            self.evictable.insert(seq);
        }
        self.evict();
        true
    }
    /// Number of unpinned (evictable) entries; exposed for invariant tests.
    pub fn evictable_len(&self) -> usize {
        self.evictable.len()
    }
    /// Overrides the settled-entry cap (tests exercise eviction with a small
    /// one; production uses [`ROUTED_DELIVERY_LEDGER_CAP`]).
    pub fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
        self.evict();
    }
    /// Attach `receipt` to the retained entry for `delivery_key` (#1949),
    /// pinning it outside the cap until [`Self::settle_receipt`]. First write
    /// wins: a receipt, once recorded, is the delivery's immutable outcome. A
    /// key not (or no longer) retained, or whose receipt was already settled,
    /// is a no-op. Returns whether this call recorded the delivery's FIRST
    /// answer (a duplicate ack returns `false`).
    pub fn set_receipt(&mut self, delivery_key: Key, receipt: CorrelationReceipt) -> bool {
        if self.receipts.contains_key(&delivery_key) {
            return false;
        }
        let Some(&seq) = self.keys.get(&delivery_key) else {
            return false;
        };
        let Some(entry) = self.order.get_mut(&seq) else {
            return false;
        };
        if entry.receipt.is_some() || entry.settled {
            return false;
        }
        entry.receipt = Some(receipt.clone());
        self.receipts.insert(delivery_key, receipt);
        self.evictable.remove(&seq);
        true
    }
    /// The message partition applied the ack of `delivery_key` (#1949): no
    /// re-drive of it can change a reservation any more (a late duplicate's
    /// ack is ignored there), so its receipt is dropped and the entry becomes
    /// an ordinary, cap-bounded dedup entry. Returns whether it was pinned.
    pub fn settle_receipt(&mut self, delivery_key: Key) -> bool {
        if self.receipts.remove(&delivery_key).is_none() {
            return false;
        }
        if let Some(&seq) = self.keys.get(&delivery_key) {
            if let Some(entry) = self.order.get_mut(&seq) {
                entry.receipt = None;
                entry.settled = true;
                if !entry.awaiting_ack {
                    self.evictable.insert(seq);
                }
            }
        }
        self.evict();
        true
    }
    /// Record an applied delivery, evicting the earliest-APPLIED settled
    /// entries beyond the cap. A key already present is a no-op (never
    /// re-ordered).
    pub fn record(&mut self, entry: RoutedDelivery) {
        if self.keys.contains_key(&entry.delivery_key) {
            return;
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.keys.insert(entry.delivery_key, seq);
        if entry.close_tombstone {
            if let Some(sub) = entry.subscription_key {
                self.tombstones.insert(sub, entry.delivery_key);
            }
        }
        if let Some(receipt) = &entry.receipt {
            self.receipts.insert(entry.delivery_key, receipt.clone());
        }
        if entry.receipt.is_none() && !entry.awaiting_ack {
            self.evictable.insert(seq);
        }
        self.order.insert(seq, entry);
        self.evict();
    }
    /// Drops the earliest-applied SETTLED entries while more than `cap` are
    /// retained. A pinned (unsettled-receipt) entry is never evicted. Each
    /// eviction is O(log n) regardless of how many entries are pinned.
    fn evict(&mut self) {
        while self.evictable.len() > self.cap {
            let Some(seq) = self.evictable.pop_first() else {
                break;
            };
            let Some(old) = self.order.remove(&seq) else {
                continue;
            };
            self.keys.remove(&old.delivery_key);
            if let Some(sub) = old.subscription_key {
                if self.tombstones.get(&sub) == Some(&old.delivery_key) {
                    self.tombstones.remove(&sub);
                }
            }
        }
    }
}

/// Serialized form is the applied-order list only; the indexes are rebuilt on
/// load, so a snapshot can never carry an index that drifted from `order`.
impl From<std::collections::VecDeque<RoutedDelivery>> for RoutedDeliveries {
    fn from(order: std::collections::VecDeque<RoutedDelivery>) -> Self {
        let mut l = Self {
            cap: usize::MAX,
            ..Self::default()
        };
        for e in order {
            l.record(e);
        }
        l.cap = ROUTED_DELIVERY_LEDGER_CAP;
        l
    }
}

/// Streams the applied-order list straight from the ledger (#4398): no clone
/// of the ledger and no intermediate `VecDeque`, so serializing (and hashing
/// the engine digest) costs no memory proportional to the pinned backlog. The
/// bytes equal those of the former `into = VecDeque` form.
#[cfg(feature = "serde")]
impl serde::Serialize for RoutedDeliveries {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = serializer.serialize_seq(Some(self.order.len()))?;
        for entry in self.order.values() {
            seq.serialize_element(entry)?;
        }
        seq.end()
    }
}

impl From<RoutedDeliveries> for std::collections::VecDeque<RoutedDelivery> {
    fn from(l: RoutedDeliveries) -> Self {
        l.order.into_values().collect()
    }
}

/// Record a routed delivery in `state`'s ledger (bounded by its cap).
pub fn record_routed_delivery(state: &mut State, entry: RoutedDelivery) {
    state.routed_deliveries.record(entry);
}

/// Record a settlement in the ledger, evicting the oldest entries beyond `cap`.
///
/// Entries are keyed by job but **retained per lease token** (#1181): a later
/// settlement under a newer activation's token must not erase the replay key of
/// an earlier settlement (a worker that lost the response under token T1 still
/// gets its idempotent no-op after token T2 settled the next activation). The
/// replay fence for a settlement whose job is still *live* does not depend on
/// this bounded map at all — it is kept on the job itself
/// ([`Job::settled_tokens`]) — so ledger eviction can never re-admit a
/// settlement the live job already consumed. Deterministic (keyed `BTreeMap`,
/// evicts lowest keys) so every replica applying the same events holds the same
/// ledger.
pub fn record_job_settlement(state: &mut State, job_key: Key, entry: JobSettlement, cap: usize) {
    match state.settled_jobs.get_mut(&job_key) {
        Some(known) => {
            if !known.iter().any(|s| s.lease_token == entry.lease_token) {
                known.push(entry);
                if known.len() > SETTLED_TOKENS_PER_JOB_CAP {
                    let excess = known.len() - SETTLED_TOKENS_PER_JOB_CAP;
                    known.drain(..excess);
                }
            }
        }
        None => {
            state.settled_jobs.insert(job_key, vec![entry]);
        }
    }
    while state.settled_jobs.len() > cap {
        if state.settled_jobs.pop_first().is_none() {
            break;
        }
    }
}

/// A message start waiting for its `(process_id, correlation_key)` lock
/// (#2137); see [`crate::Event::MessageStartDeferred`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeferredMessageStart {
    pub message_key: Key,
    pub message_name: String,
    pub start_element_id: ElementId,
    pub process_definition_key: Key,
    #[cfg_attr(feature = "serde", serde(default))]
    pub variables: BTreeMap<String, Value>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub business_id: Option<String>,
    pub deadline: u64,
}

/// One `(process_id, correlation_key)` queue of deferred message starts
/// (#2137), in publish order. Removal by message key is `O(log n)` (#2204):
/// TTL expiry removes entries from the middle of the queue when TTLs are
/// mixed, and a positional scan there made expiry — and its replay —
/// quadratic. Serialized as the plain sequence of entries (the snapshot shape
/// of the former `VecDeque`), and compared by that sequence: the internal
/// slot numbers are a replica-local detail.
#[derive(Clone, Debug, Default)]
pub struct DeferredStartQueue {
    entries: SharedMap<u64, DeferredMessageStart>,
    slot_by_key: SharedMap<Key, u64>,
    next_slot: u64,
}

impl DeferredStartQueue {
    /// Appends `start` at the back (publish order).
    pub fn push_back(&mut self, start: DeferredMessageStart) {
        if let Some(old) = self.slot_by_key.remove(&start.message_key) {
            self.entries.remove(&old);
        }
        let slot = self.next_slot;
        self.next_slot = slot.saturating_add(1);
        self.slot_by_key.insert(start.message_key, slot);
        self.entries.insert(slot, start);
    }

    /// Removes the entry for `message_key`, wherever it sits.
    pub fn remove(&mut self, message_key: Key) -> Option<DeferredMessageStart> {
        let slot = self.slot_by_key.remove(&message_key)?;
        self.entries.remove(&slot)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entries in publish order.
    pub fn iter(&self) -> impl Iterator<Item = &DeferredMessageStart> {
        self.entries.values()
    }

    /// The `index`-th entry in publish order.
    pub fn get(&self, index: usize) -> Option<&DeferredMessageStart> {
        self.entries.values().nth(index)
    }

    /// The publish-order position key of `message_key` (orders entries
    /// within this queue).
    pub fn slot_of(&self, message_key: Key) -> Option<u64> {
        self.slot_by_key.get(&message_key).copied()
    }
}

impl PartialEq for DeferredStartQueue {
    fn eq(&self, other: &Self) -> bool {
        self.entries.len() == other.entries.len() && self.iter().eq(other.iter())
    }
}

impl Eq for DeferredStartQueue {}

impl FromIterator<DeferredMessageStart> for DeferredStartQueue {
    fn from_iter<I: IntoIterator<Item = DeferredMessageStart>>(iter: I) -> Self {
        let mut queue = Self::default();
        for start in iter {
            queue.push_back(start);
        }
        queue
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for DeferredStartQueue {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for DeferredStartQueue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let entries = Vec::<DeferredMessageStart>::deserialize(deserializer)?;
        Ok(entries.into_iter().collect())
    }
}

/// The message-start lock a live instance holds (#2137).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MessageStartLockHolder {
    pub lock_partition: u64,
    pub process_id: String,
    pub correlation_key: String,
    pub message_key: Key,
}

/// A published message held in the buffer until `deadline` (#1874, Zeebe
/// `MessageState`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct BufferedMessage {
    pub key: Key,
    pub message_name: String,
    pub correlation_key: String,
    /// Absolute expiry (ms): `publish time + time_to_live`. The message is
    /// correlatable only while `now < deadline`.
    pub deadline: u64,
    pub message_id: Option<String>,
    pub variables: BTreeMap<String, crate::model::Value>,
    /// Instances this message already correlated to (Zeebe
    /// `existMessageCorrelation`): never correlated to them again.
    pub correlated_instances: SharedSet<Key>,
    /// Message-partition-local enqueue order (#1874): the position of this
    /// message's `MessageBuffered` among every message this partition ever
    /// buffered. Buffered correlation takes the OLDEST eligible message by
    /// this, never by `key` — a key pre-minted by another partition (#1434)
    /// does not sort in arrival order. Derived on apply, so replay restores it.
    #[cfg_attr(feature = "serde", serde(default))]
    pub seq: u64,
    /// The requested time-to-live (ms) of the original publication (#1943),
    /// so a retry with a different TTL is rejected. `0` = unknown (a legacy
    /// record), never compared.
    #[cfg_attr(feature = "serde", serde(default))]
    pub time_to_live: u64,
    /// The original publication's business id (#1943 review), so a retry
    /// with a different one is rejected. Compared only on a record that also
    /// knows its TTL (a legacy record knows neither).
    #[cfg_attr(feature = "serde", serde(default))]
    pub business_id: Option<String>,
}

impl BufferedMessage {
    /// `true` while the message may still correlate at `now`.
    pub fn is_live_at(&self, now: u64) -> bool {
        now < self.deadline
    }
}

/// The complete working state of the engine.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct State {
    /// Latest deployed version of each process, keyed by BPMN process id. New
    /// instances created by id (with no explicit version) start the latest
    /// version. This is a fast latest-by-id index over `process_versions`.
    pub processes: SharedMap<String, DeployedProcess>,
    /// Every deployed process definition ever seen, keyed by its unique
    /// process-definition key (so historical versions are retained, not
    /// overwritten by a redeploy). A running instance resolves *its* definition
    /// through here by its pinned `process_definition_key`, so replaying it
    /// against a newer redeployed version is impossible (Zeebe parity: an
    /// instance runs the version it was created on). `serde(default)` so
    /// snapshots written before version retention deserialize empty and fall
    /// back to the latest-by-id index via [`State::definition_for`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub process_versions: SharedMap<Key, DeployedProcess>,
    /// Process-definition versions (by definition key) currently suspended
    /// (Camunda 8.11 definition suspension): no new instance may be created
    /// from them. Maintained by `ProcessDefinitionSuspensionChanged`.
    /// `serde(default)` so older snapshots deserialize with none suspended.
    #[cfg_attr(feature = "serde", serde(default))]
    pub suspended_process_definitions: SharedSet<Key>,
    /// The revision of the last applied `ProcessDefinitionSuspensionChanged`
    /// per definition key (#2177): only a strictly newer revision applies, so
    /// reordered or re-seeded transitions converge on every replica. Absent =
    /// never transitioned (revision `0`); present with `0` = only pre-revision
    /// legacy records applied, which the deployment seed must still carry
    /// (#2186).
    #[cfg_attr(feature = "serde", serde(default))]
    pub process_definition_suspension_revisions: SharedMap<Key, u64>,
    /// Deployment records staged by an install unit too large for one
    /// replicated command (#2387), in seed order: invisible to definition
    /// resolution until the unit's `Commit` batch publishes them. Maintained
    /// by `DeploymentInstallStaged` / `DeploymentInstallStagingCleared`.
    /// `serde(default)` so older snapshots deserialize with nothing staged;
    /// omitted when empty so a snapshot without a unit in flight keeps its
    /// pre-#2387 encoding.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedQueue::is_empty")
    )]
    pub staged_deployment_install: SharedQueue<crate::event::Event>,
    /// The unit id the staging buffer holds records of (#2387; `0` when
    /// empty): a `Continue`/`Commit` batch of any other unit stages and
    /// publishes nothing. Omitted when `0`, like the buffer.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "crate::state::types::is_zero_u64")
    )]
    pub staged_deployment_install_unit: u64,
    /// Whether this partition has EVER staged a deployment install unit
    /// (#2387). One-way and snapshot-persisted, so the
    /// `staged-deployment-install-v1` peer requirement (and the leader's
    /// staged-install latch) survives a process restart after the buffer has
    /// drained. Omitted when `false` so an unused partition keeps its
    /// pre-#2387 snapshot encoding.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub staged_deployment_install_ever_used: bool,
    /// The last batch position staged into the buffer (#2387; `0` after a
    /// `Begin` or when empty): only position `seq + 1` of the staged unit is
    /// accepted next. Omitted when `0`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "crate::state::types::is_zero_u64")
    )]
    pub staged_deployment_install_seq: u64,
    /// The staged records' total atomic-frame footprint (#2387, summed
    /// [`crate::Event::install_record_frame_bytes`]; `0` when empty): a
    /// staged batch that would push it past
    /// [`crate::engine::install_stage::MAX_STAGED_INSTALL_BYTES`] is
    /// refused for a legacy unit, since its `Commit` re-emits the whole unit
    /// into one frame (a #2423 marker-published unit is not bounded by it).
    /// Omitted when `0`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "crate::state::types::is_zero_u64")
    )]
    pub staged_deployment_install_bytes: u64,
    /// Whether the staged unit publishes through the durable commit marker
    /// (#2423) rather than by re-emitting its records: only a batch of the
    /// same publication mode is accepted next, and the byte bound above
    /// applies only to a legacy (unmarked) unit. Omitted when `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub staged_deployment_install_marked: bool,
    /// Whether this partition has EVER staged a marker-published unit
    /// (#2423). One-way and snapshot-persisted, so the
    /// `deployment-install-commit-marker-v1` peer requirement survives the
    /// unit's commit and a restart while an older retained snapshot may still
    /// hold the unit mid-stage. Omitted when `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub staged_deployment_install_marker_ever_used: bool,
    /// The leading fragments of one deployment record staged so far (#2420,
    /// [`crate::InstallFragment`]; empty when none is pending): the record's
    /// last fragment completes it and stages it, and while it is non-empty
    /// the unit cannot commit. Omitted when empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "String::is_empty")
    )]
    pub staged_deployment_install_fragment: String,
    /// Whether this partition has EVER staged a record fragment (#2420).
    /// One-way and snapshot-persisted, like
    /// `staged_deployment_install_marker_ever_used`, so the
    /// `deployment-install-fragment-v1` peer requirement covers a retained
    /// snapshot holding a half-staged record. Omitted when `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub staged_deployment_install_fragment_ever_used: bool,
    /// Whether this partition has EVER staged or applied an
    /// `IdentityChanged` record (#2701), whole or as a fragment (the name
    /// predates the direct-record latch). A direct record latches too, since
    /// a create-then-delete nets `identity` back to unused while a snapshot
    /// retained in between still holds identity data. One-way and snapshot-persisted: a
    /// staged identity record sits in the buffer (and so in every snapshot)
    /// before the unit commits and `identity` records it, so the
    /// `identity-v1` peer requirement must cover it from the moment it is
    /// staged, across restarts. Omitted when `false`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub staged_identity_ever_used: bool,
    /// The model-shape capabilities (#2750) of every definition EVER
    /// deployed here and every install record EVER staged here (whole, or as
    /// a fragment's stamp). One-way and snapshot-persisted: it outlives the
    /// staging buffer (a replacement unit clears it), compaction and
    /// restart, and it is the O(1) cache the per-tick peer requirement
    /// reads instead of rescanning every retained definition. Omitted when
    /// empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedSet::is_empty")
    )]
    pub model_capabilities_ever_used: SharedSet<String>,
    /// Tombstones of deleted resources (#1954): resource key → the kind
    /// `ResourceDeleted` removed. A deploy record for a tombstoned key is
    /// ignored, so an out-of-order durable copy or a re-seed can never
    /// resurrect a deleted version, and the deployment seed carries the
    /// deletions so a seeded replica drops them too. `serde(default)` so older
    /// snapshots deserialize with none deleted.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deleted_resources: SharedMap<Key, crate::engine::resource_deletion::DeletedResourceKind>,
    /// Deleted process definitions whose deletion was requested with
    /// `deleteHistory: true` (#2280): the durable history-cleanup intent,
    /// recorded by the same `ResourceDeleted` record that tombstones them, so
    /// it can never be lost between the deletion and the scheduling of its
    /// cleanup batch. A retried deletion of such a key re-drives the cleanup
    /// instead of answering 404. `serde(default)` so older snapshots
    /// deserialize with none recorded.
    #[cfg_attr(feature = "serde", serde(default))]
    pub history_cleanup_intents: SharedSet<Key>,
    /// Resource keys held by a cross-partition deletion fence on this
    /// partition (#2279): no new instance of them is created here until the
    /// deletion tombstones them or the fence is released. Maintained by
    /// `ResourceDeletionFenceChanged` (and cleared by `ResourceDeleted`).
    /// Per-partition, never part of the deployment seed. `serde(default)` so
    /// older snapshots deserialize with none fenced.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deletion_fenced_resources: SharedSet<Key>,
    /// #2447: the deletion attempt of each held fence in
    /// `deletion_fenced_resources` that carries one (a key without an entry
    /// holds a legacy, attempt-less fence). Read through
    /// [`State::deletion_fence_held_attempt`]. `serde(default)` so older
    /// snapshots deserialize with none.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deletion_fence_attempt: SharedMap<Key, u64>,
    /// #2447: the highest deletion attempt released on this partition, per
    /// resource. A fence copy of an attempt at or below it is stale and never
    /// re-installs the fence; on the deployment partition a released (aborted)
    /// attempt refuses the deciding `DeleteResource`. Cleared by the
    /// tombstone. `serde(default)` so older snapshots deserialize with none.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deletion_fence_released: SharedMap<Key, u64>,
    /// #2447: the deployment partition's durable release outbox: per
    /// resource, per target partition, the release (or deletion copy) still
    /// owed there. Appended by `ResourceDeletionReleaseQueued` in the same
    /// command as the abort or the deciding deletion, drained by
    /// `ResourceDeletionReleaseAcked`. Survives the tombstone (the deletion
    /// copies are owed then). Only ever populated on the deployment
    /// partition. `serde(default)` so older snapshots deserialize with none.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deletion_release_outbox:
        SharedMap<Key, SharedMap<u64, crate::engine::resource_deletion::ReleaseOutboxEntry>>,
    /// #3209 (Zeebe `DRAINING`): deletions accepted on this partition while
    /// instances of the process definition were still live here, by resource
    /// key. The definition refuses new instances while it drains; the
    /// partition's `ResourceDeleted` (emitted by
    /// `Command::FinalizeResourceDeletion` once no local instance is live)
    /// removes the entry. Per-partition, maintained by
    /// `ResourceDeletionDraining`. Omitted when empty, so older snapshots
    /// deserialize with none and unaffected snapshots keep their bytes.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub draining_resource_deletions:
        SharedMap<Key, crate::engine::resource_deletion::DrainingDeletion>,
    /// One-way latch (#3209): this partition has applied a
    /// `ResourceDeletionDraining` record. See
    /// `Engine::resource_deletion_drain_ever_used`. Omitted while unlatched,
    /// so older snapshots deserialize unlatched and unaffected snapshots
    /// keep their bytes.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub resource_deletion_drain_used: bool,
    /// #3273: the drain-stamped `deleteHistory` deletions whose history
    /// cleanup the deployment partition deferred until every partition has
    /// finalized the drain (`HistoryCleanupDeferral { pending: true }`), and
    /// not yet completed (`pending: false`). Only ever populated on the
    /// deployment partition. Omitted when empty, so older snapshots
    /// deserialize with none and unaffected snapshots keep their bytes.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedSet::is_empty")
    )]
    pub deferred_history_cleanups: SharedSet<Key>,
    /// #3480: the `operationReference` of each pending deferred cleanup in
    /// [`Self::deferred_history_cleanups`] whose deletion request carried
    /// one, so the deferred history batch and its completion carry it.
    /// Omitted when empty, so older snapshots deserialize with none and
    /// unaffected snapshots keep their bytes.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub deferred_history_cleanup_references: SharedMap<Key, i64>,
    /// One-way latch (#3273): this partition has applied a
    /// `HistoryCleanupDeferral` record. See
    /// `Engine::resource_deletion_deferred_history_ever_used`. Omitted while
    /// unlatched, so older snapshots deserialize unlatched and unaffected
    /// snapshots keep their bytes.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub resource_deletion_deferred_history_used: bool,
    /// One-way latch (#2279): this partition has applied a
    /// `ResourceDeletionFenceChanged` record. See
    /// `Engine::resource_deletion_fence_ever_used`. `serde(default)` so older
    /// snapshots deserialize unlatched.
    #[cfg_attr(feature = "serde", serde(default))]
    pub resource_deletion_fence_used: bool,
    /// The versions `ResourceDeleted` removed (#1954), kept so the deployment
    /// seed can still hand a freshly built replica every definition its
    /// partition's log may reference. Deployments reach partitions other than
    /// the deployment partition outside their logs, so a replica rebuilt
    /// empty replays its log against the seed; a `CreateInstance` committed
    /// before the deletion must still resolve there, and the log's own
    /// deletion copy removes the version afterwards. Never read for
    /// resolution; only its process ids are consulted, to prove a
    /// key-less dispatched start of a deleted process final.
    /// `serde(default)`: older snapshots carry none.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deleted_resource_archive: DeletedResourceArchive,
    pub instances: SharedMap<Key, ProcessInstance>,
    pub jobs: SharedMap<Key, Job>,
    /// The **settlement ledger** (#1181): for each *leased* job, every recorded
    /// settlement — the lease token (per-activation fence) and the outcome it
    /// produced. A replayed `CompleteJob`/`FailJob`/`ThrowJobError` bearing a
    /// recorded token and the same outcome is answered as an idempotent no-op
    /// instead of a 409, on any replica; a recorded token asserting a
    /// *different* outcome is rejected outright (a token settles one activation
    /// exactly once). Derived only from the replicated
    /// [`crate::Event::JobSettlementRecorded`], so every replica (including one
    /// that never saw a leader-local activation) holds the same ledger. Kept
    /// apart from [`State::jobs`] so it outlives host-driven instance eviction;
    /// bounded by [`SETTLED_JOB_LEDGER_CAP`] (live jobs additionally fence
    /// themselves via [`Job::settled_tokens`], so eviction of a live job's
    /// entry never re-admits its settlement). `serde(default)`: snapshots
    /// written before #1181 load with an empty ledger.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub settled_jobs: SharedMap<Key, Vec<JobSettlement>>,
    /// The **routed-delivery ledger** (#1497): the source-minted
    /// `delivery_key` of every routed cross-partition follow-up this partition
    /// applied (`OpenMessageSubscription` / `CorrelateMessageSubscription` /
    /// `CloseMessageSubscription` / `DispatchStartInstance`). A re-delivered
    /// command carrying an already-recorded key is acknowledged without being
    /// re-applied (at-least-once transport ⇒ exactly-once effect); a
    /// `CloseMessageSubscription` records its key even when no canonical
    /// subscription exists yet, and its entry carries the `subscription_key`
    /// so it doubles as the **close tombstone** that rejects a delayed open
    /// landing after its close. Derived only from the replicated
    /// [`crate::Event::RoutedDeliveryRecorded`], so every replica holds the
    /// same ledger; bounded by [`ROUTED_DELIVERY_LEDGER_CAP`].
    /// `serde(default)`: snapshots written before #1497 load with an empty
    /// ledger.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "RoutedDeliveries::is_empty")
    )]
    pub routed_deliveries: RoutedDeliveries,
    /// The **cluster variables** (#1657): global + per-tenant configuration
    /// values FEEL resolves beneath instance variables. Replicated engine state,
    /// derived only from the `ClusterVariableCreated` / `Updated` / `Deleted`
    /// events, so every replica and every replay reads the same values (and
    /// `SECRET_REFERENCE` kinds) at the same log position. `serde(default)`:
    /// snapshots written before #1657 load with none.
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "crate::cluster_vars::ClusterVariableState::is_unused"
        )
    )]
    pub cluster_variables: crate::cluster_vars::ClusterVariableState,
    /// The **global user-task listeners** (#3277): replicated configuration
    /// merged into every user task's listener chain. Derived only from the
    /// `GlobalTaskListenerCreated` / `Updated` / `Deleted` events.
    /// `serde(default)`: snapshots written before #3277 load with none.
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "crate::global_listeners::GlobalTaskListenerState::is_unused"
        )
    )]
    pub global_task_listeners: crate::global_listeners::GlobalTaskListenerState,
    /// **Identity** (ADR 0071, #2701): users, groups, roles, tenants,
    /// mapping rules, authorizations and memberships. Replicated engine
    /// state, folded only from [`crate::Event::IdentityChanged`].
    /// `serde(default)`: snapshots written before #2701 load with none.
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "crate::identity::IdentityState::is_unused"
        )
    )]
    pub identity: crate::identity::IdentityState,
    /// User tasks created for `userTask` elements, keyed by user-task key. A
    /// completed task is retained (transitioned to [`UserTaskState::Completed`])
    /// as an audit trail.
    pub user_tasks: SharedMap<Key, UserTask>,
    /// All incidents ever raised, keyed by incident key, retained after
    /// resolution as an audit trail (each carries its [`IncidentState`]).
    pub incidents: SharedMap<Key, Incident>,
    /// Armed and fired timers, keyed by timer key. A fired timer is retained
    /// (transitioned to [`TimerState::Triggered`]) so a clock tick never fires
    /// it twice.
    pub timers: SharedMap<Key, Timer>,
    /// Open and settled message subscriptions, keyed by subscription key. A
    /// correlated subscription is retained (transitioned to
    /// [`MessageSubscriptionState::Correlated`]) so a later message never
    /// correlates it twice.
    pub message_subscriptions: SharedMap<Key, MessageSubscription>,
    /// Messages **buffered** with a time-to-live (#1874), keyed by message key,
    /// awaiting a subscription to open before their deadline. Derived only from
    /// [`crate::Event::MessageBuffered`] / [`crate::Event::BufferedMessageCorrelated`]
    /// / [`crate::Event::MessageExpired`]. `serde(default)`: snapshots written
    /// before #1874 load with an empty buffer.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub buffered_messages: SharedMap<Key, BufferedMessage>,
    /// Partition-0 deliveries of buffered publications with a `message_id`
    /// (#1943), keyed by message key → deadline. Derived only from
    /// [`crate::Event::MessageDeliveryRecorded`]. `serde(default)`: snapshots
    /// written before it load empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub delivered_messages: SharedMap<Key, u64>,
    /// Message-start locks held on this partition (#2137, Zeebe
    /// `MessageCorrelationKeyCheck`): `process_id` → `correlation_key` → the
    /// message key whose start holds it. Derived only from
    /// [`crate::Event::MessageStartLockAcquired`] /
    /// [`crate::Event::MessageStartLockReleased`].
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub message_start_locks: SharedMap<String, SharedMap<String, Key>>,
    /// Keyed cross-partition start dispatches this (sender) partition
    /// emitted but whose delivery the target has not yet acknowledged (#2404):
    /// `delivery_key` → the exact [`crate::Event::StartInstanceDispatched`].
    /// The routing pump only holds a dispatch in memory, so without this a
    /// sender restart before delivery lost the start (and could leave a
    /// message-start correlation key locked). Derived only from
    /// [`crate::Event::StartInstanceDispatched`] (insert, non-zero key) and
    /// [`crate::Event::StartInstanceDispatchAcknowledged`] (remove); the host
    /// re-drives every entry ([`crate::Engine::pending_start_dispatches`]),
    /// and the target deduplicates by delivery key. `serde(default)`:
    /// snapshots written before #2404 load with none.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub pending_start_dispatches: SharedMap<Key, crate::Event>,
    /// Message starts waiting for a held lock (#2137), in publish order:
    /// `process_id` → `correlation_key` → queue. Derived only from
    /// [`crate::Event::MessageStartDeferred`] /
    /// [`crate::Event::MessageStartDeferredRemoved`]. A `VecDeque` so the
    /// common removal (the queue head: released in publish order) is O(1).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub message_start_deferred: SharedMap<String, SharedMap<String, DeferredStartQueue>>,
    /// Expiry index of [`State::message_start_deferred`] (#2204):
    /// `(deadline, message key)` → the `(process_id, correlation_key)` queues
    /// holding it, so the TTL sweep costs `O(expired × log n)` instead of a
    /// scan of every queue. Keyed by the full queue identity, never the
    /// message key alone, so two queues holding one message key cannot
    /// overwrite or erase each other's entry.
    /// Maintained only by the `MessageStartDeferred` /
    /// `MessageStartDeferredRemoved` appliers. In-memory only: rebuilt by
    /// [`State::rebuild_message_expiry_indexes`] on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub deferred_starts_by_deadline: SharedMap<(u64, Key), SharedSet<(String, String)>>,
    /// Deadline of each deferred start, by `(process_id, correlation_key,
    /// message key)` (#2204): locates its
    /// [`State::deferred_starts_by_deadline`] entry on removal (the removal
    /// event carries no deadline). Same maintenance as that index.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub deferred_start_deadlines: SharedMap<(String, String, Key), u64>,
    /// Index of pending [`FanoutContinuation::DeferredStartDrain`]s (#3645):
    /// `(process_id, correlation_key)` → the continuation's key in
    /// [`State::pending_fanouts`]. Makes "is a drain pending for this queue"
    /// `O(log n)` — both for deduplicating a continuation and for reserving
    /// the queue against a publication that would overtake it. Maintained
    /// only by the `FanoutContinuationRecorded` / `FanoutContinuationCleared`
    /// appliers. In-memory only: rebuilt by
    /// [`State::rebuild_message_expiry_indexes`] on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub deferred_start_drains: SharedMap<(String, String), Key>,
    /// Keyed membership index over the `announced` vectors of every pending
    /// [`FanoutContinuation::ScopeTeardown`] (#3699): `(instance_key,
    /// element_instance_key)` → how many pending entries name it. Makes the
    /// per-`ElementTerminating` "already announced" check `O(log n)` instead
    /// of a linear scan of every continuation's vector (`O(N²)` over a
    /// teardown of N nested containers). The ordered vectors stay the
    /// persisted source of truth. Maintained only by the
    /// `FanoutContinuationRecorded` / `FanoutContinuationCleared` appliers;
    /// in-memory only, rebuilt by
    /// [`State::rebuild_scope_teardown_announced`] on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub scope_teardown_announced: SharedMap<(Key, Key), u32>,
    /// The distinct scopes under a pending [`FanoutContinuation::ScopeTeardown`]
    /// (#4799) and how many entries (the teardown's own and its announcement
    /// stages) name each. A teardown records a stage per chunk, so the "is
    /// this halted?" checks read this instead of every pending entry.
    /// Maintained and rebuilt with [`State::scope_teardown_announced`].
    #[cfg_attr(feature = "serde", serde(skip))]
    pub scope_teardown_targets: SharedMap<ScopeTeardownTarget, u32>,
    /// Instances on this partition holding a message-start lock (#2137),
    /// keyed by instance key: released when the instance ends. Derived from
    /// [`crate::Event::MessageStartEventCorrelated`] (with a lock partition)
    /// and removed by the release events.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub message_start_lock_holders: SharedMap<Key, MessageStartLockHolder>,
    /// Index of buffered messages carrying a `messageId` (#1874), keyed by
    /// `(message_name, correlation_key, message_id)` → message key (Zeebe's
    /// messageId column family). Makes publish-time dedup `O(log n)` instead
    /// of a scan of the whole buffer. Derived from `buffered_messages` and
    /// maintained only by [`State::insert_buffered_message`] /
    /// [`State::remove_buffered_message`]. In-memory only: rebuilt by
    /// [`State::rebuild_buffered_message_id_index`] on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub buffered_message_ids: SharedMap<(String, String, String), Key>,
    /// Index of buffered messages by `(message_name, correlation_key)` →
    /// ordered `(seq, message key)` set (#1874, Zeebe's name + correlation
    /// key message index). A subscription's buffered candidates are read from
    /// its matching set — `O(log n + matches)` — instead of a scan of the
    /// whole buffer. Derived from `buffered_messages` and maintained only by
    /// [`State::insert_buffered_message`] / [`State::remove_buffered_message`].
    /// In-memory only: rebuilt by [`State::rebuild_buffered_message_id_index`]
    /// on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub buffered_by_correlation: SharedMap<(String, String), SharedSet<(u64, Key)>>,
    /// Expiry index of buffered messages (#2204): ordered
    /// `(deadline, message key)` pairs, so the TTL sweep costs
    /// `O(expired × log n)` instead of a scan of the whole buffer. Maintained
    /// only by [`State::insert_buffered_message`] /
    /// [`State::remove_buffered_message`]. In-memory only: rebuilt by
    /// [`State::rebuild_buffered_message_id_index`] on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub buffered_by_deadline: SharedSet<(u64, Key)>,
    /// Due index of armed timers (#3215): `(due_at, timer key)` for every
    /// [`State::timers`] entry in [`TimerState::Created`], so the tick
    /// precheck ([`State::has_due_timer`]) is `O(log n)` instead of a scan
    /// of every timer ever created (fired/cancelled ones are retained).
    /// Maintained by [`State::index_timer`] / [`State::deindex_timer`];
    /// in-memory only: rebuilt by [`State::rebuild_armed_timer_index`].
    #[cfg_attr(feature = "serde", serde(skip))]
    pub armed_timers_by_due: SharedSet<(u64, Key)>,
    /// Element-instance index of every job, timer and message / signal /
    /// conditional subscription record (#3349): `(element_instance_key,
    /// record key)` pairs, so the per-completion boundary and event
    /// sub-process disarm reads `O(log n + records on that element)` instead
    /// of scanning every resource ever created. It also keys every timer,
    /// subscription and user task by its owning instance (#3010), so instance
    /// teardown reads only that instance's records. Maintained by the
    /// `State::put_*` writers and [`State::forget_element_resources`];
    /// in-memory only: rebuilt by [`State::rebuild_element_resource_index`].
    #[cfg_attr(feature = "serde", serde(skip))]
    pub element_resources: super::element_index::ElementResourceIndex,
    /// Next [`BufferedMessage::seq`] to assign (#1874): bumped by every
    /// applied `MessageBuffered`, never reused (an expired or removed message
    /// leaves its slot behind), so enqueue order is total and replayable.
    #[cfg_attr(feature = "serde", serde(default))]
    pub next_buffered_seq: u64,
    /// Whether this partition has EVER routed an ack-paced buffered delivery
    /// to a remote instance (#1949). One-way: the host's sticky
    /// `message-correlation-ack-v1` peer requirement keys on it. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub message_correlation_ack_used: bool,
    /// Whether a replicated envelope has EVER enabled remote buffered
    /// delivery on this partition (#1949). One-way and snapshotted, so a
    /// replica restored from a snapshot keeps the same sticky decision as one
    /// that applied the enabling envelope live. Set only by applying
    /// [`crate::Event::RemoteBufferedDeliveryActivated`], so journal replay
    /// restores it too. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub remote_buffered_delivery_latched: bool,
    /// Whether the `event-gateway-runtime-v1` latch (#2004) is recorded on
    /// this partition: set only by applying
    /// [`crate::Event::EventGatewayRuntimeActivated`], so a snapshot and a
    /// journal replay agree. One-way. Before it, event-based gateways run the
    /// legacy #1676 race path; after it, the gateway-owned trigger path, and
    /// legacy race state is refused on load. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub event_gateway_runtime_latched: bool,
    /// Whether the `boundary-canceling-listeners-v1` latch (#3464) is
    /// recorded on this partition: set only by applying
    /// [`crate::Event::BoundaryCancelingListenersActivated`], so a snapshot
    /// and a journal replay agree. One-way. After it, an interrupting timer
    /// boundary runs the `canceling` task listeners of the resting user tasks
    /// it interrupts before taking its flow. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub boundary_canceling_listeners_latched: bool,
    /// Whether a replicated envelope has EVER enabled
    /// `message-correlation-ack-v2` on this partition (#2037): from then on
    /// the ack output carries the resolved consumption element. One-way and
    /// snapshotted; set only by applying
    /// [`crate::Event::MessageCorrelationAckV2Activated`], so journal replay
    /// restores it too. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub message_correlation_ack_v2_latched: bool,
    /// Whether this partition's retained state has EVER depended on
    /// `subscription-process-id-v1` (#3927): set by any applied subscription
    /// record (canonical or opening) carrying a `process_id`. One-way and snapshotted,
    /// so the requirement survives the subscription's close, compaction,
    /// restart and snapshot install (see
    /// [`Self::subscription_process_id_required`]). Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub subscription_process_id_latched: bool,
    /// Whether a replicated envelope has EVER enabled `start-dispatch-ack-v1`
    /// on this partition (#2404): from then on a keyed start dispatch is
    /// retained until acknowledged and every delivery is answered. One-way
    /// and snapshotted; set only by applying
    /// [`crate::Event::StartDispatchAckActivated`], so journal replay
    /// restores it too. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub start_dispatch_ack_latched: bool,
    /// Per sender partition, the highest low watermark (#2501) a
    /// [`crate::Event::StartInstanceDispatchSettled`] carried: every
    /// acknowledgement-protocol dispatch key that sender minted below it was
    /// acknowledged, so a late copy of one is a duplicate even once its
    /// routed-delivery entry is evicted. Monotonic. Additive; populated only
    /// past the `start-dispatch-ack-v1` latch, so it rides the same snapshot
    /// format boundary ([`crate::SNAPSHOT_FORMAT_VERSION`] 6).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub start_dispatch_watermarks: SharedMap<u64, Key>,
    /// Open and settled **signal** subscriptions, keyed by subscription key. A
    /// correlated subscription is retained (transitioned to
    /// [`MessageSubscriptionState::Correlated`]) as an audit trail.
    pub signal_subscriptions: SharedMap<Key, SignalSubscription>,
    /// In-flight chunked fan-outs (#2578), keyed by the signal key of a
    /// broadcast or the instance key of a cancellation. Additive
    /// (`serde(default)`): older snapshots have none.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub pending_fanouts: SharedMap<Key, FanoutContinuation>,
    /// Signal recipient outputs staged across commands (#3611), keyed by
    /// the recipient's subscription key: written by
    /// [`crate::Event::SignalOutputStaged`], applied and removed by
    /// [`crate::Event::SignalOutputCommitted`], discarded by
    /// [`crate::Event::SignalOutputStagingCleared`]. An instance with an
    /// entry here is halted. Additive (`serde(default)`): older snapshots
    /// have none.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub staged_signal_outputs: SharedMap<Key, StagedSignalOutput>,
    /// Whether this partition has EVER recorded a chunked fan-out
    /// continuation (#2660): set by applying
    /// [`crate::Event::FanoutContinuationRecorded`], never cleared (sticky
    /// across `FanoutContinuationCleared`, compaction and restart), so journal
    /// replay restores it too. A snapshot of a latched state is written at
    /// [`crate::SNAPSHOT_FORMAT_VERSION`] 7, which a pre-#2578 reader refuses
    /// (`FormatMismatch`) instead of silently dropping
    /// [`Self::pending_fanouts`]; the host also re-derives the
    /// `fanout-bounds-v1` peer requirement from it after a restart. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub fanout_continuations_latched: bool,
    /// Whether this partition has EVER applied or staged a record carrying
    /// the replicated authorization enforcement policy (#2827). Never
    /// cleared, so a staged-but-uncommitted policy record is covered too. A
    /// snapshot of a latched state is written at
    /// [`crate::SNAPSHOT_FORMAT_VERSION`] 11 (under the `enforcement_control`
    /// streaming key, #3455), which every pre-enforcement reader refuses
    /// instead of silently dropping the policy or applying commands
    /// unchecked; the host also re-derives the `authz-enforcement-policy`
    /// peer requirement from it after a restart. Read through [`Self::enforcement_policy_required`]. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub enforcement_policy_latched: bool,
    /// Whether this partition has EVER applied or staged (whole or as a
    /// fragment) a record carrying partition 0's identity revisions
    /// (#2803). Never cleared, so the host re-derives the
    /// `identity-revision-v1` peer requirement after a restart even when
    /// the stamped entries were compacted into a snapshot. Read through
    /// [`Self::identity_revision_required`]. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub identity_revision_latched: bool,
    /// Whether this partition has EVER applied or staged a process definition
    /// carrying an inline-FEEL script-task ad-hoc tool (#2906,
    /// [`crate::Event::carries_adhoc_script_tools`]). Never cleared (sticky
    /// across resource deletion, compaction and restart), so journal replay
    /// restores it too. A snapshot of a latched state is written at
    /// [`crate::SNAPSHOT_FORMAT_VERSION`] 10, which a pre-#2906 reader refuses
    /// (`FormatMismatch`) instead of failing to decode the unknown tool kind;
    /// the host also re-derives the `adhoc-script-tools-v1` peer requirement
    /// from it after a restart. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub adhoc_script_tools_latched: bool,
    /// Whether this partition has EVER recorded a forced (#3589)
    /// `CancelInstance` fan-out continuation, the chunked teardown of a
    /// signal recipient's call-activity descendants under the #3049 fan-out
    /// teardown continuations. Never cleared (sticky across the
    /// continuation clearing, compaction and restart), so journal replay
    /// restores it too. A pre-#3049 build silently drops the unknown
    /// `forced` flag and would run the descendants' `canceling` listeners
    /// instead of discarding them, so a snapshot of a latched state is
    /// written at [`crate::SNAPSHOT_FORMAT_VERSION`] 11, which such a reader
    /// refuses (`FormatMismatch`); the host also re-derives the
    /// `fanout-teardown-continuations-v1` peer requirement from it after a
    /// restart or snapshot install. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub fanout_teardown_latched: bool,
    /// Whether this partition's journal carries an
    /// [`crate::Event::FanoutTeardownForced`] replay fence (#3558). Tracked
    /// apart from `fanout_teardown_latched`: that capability latch is also
    /// set by a `DeferredStartDrain` record or backfilled on a legacy
    /// snapshot restore, neither of which journals the fence, so gating the
    /// fence on it would let a later forced record reach the journal
    /// unfenced. Set only by applying the fence itself. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub fanout_teardown_fenced: bool,
    /// Whether this partition's journal carries an
    /// [`crate::Event::ScopeTeardownStaged`] replay fence (#3698): a scope
    /// teardown was recorded under the staged announcement semantics, so
    /// pending continuations may hold a partial `announced` prefix or
    /// announcement-stage records a pre-#3698 reader would misread. Never
    /// cleared. A snapshot of a latched state is written at
    /// [`crate::SNAPSHOT_FORMAT_VERSION`] 15, which such a reader refuses,
    /// and the host re-derives the `scope-teardown-stages-v1` peer
    /// requirement from it. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub scope_teardown_staged: bool,
    /// Whether this partition has EVER journaled a
    /// [`crate::Event::SignalOutputStaged`] (#3611, #4052): a signal
    /// recipient's output was staged across commands here, so the retained
    /// log and snapshots carry staging records a pre-#3611 reader cannot
    /// decode. Never cleared (sticky across the commit or clear of the
    /// staging, compaction and restart), so journal replay restores it too.
    /// Once set, staging stays enabled whatever the host's envelope bit says,
    /// a snapshot is written at [`crate::SNAPSHOT_FORMAT_VERSION`] 16, which
    /// such a reader refuses, and the host re-derives the
    /// `signal-output-staging-v1` peer requirement from it. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub signal_output_staging_latched: bool,
    /// Whether a replicated envelope has EVER enabled
    /// `adhoc-container-outputs-v1` on this partition (#4222): from then on
    /// a completing ad-hoc sub-process applies its own `zeebe:output`
    /// mappings whatever a later entry's envelope says. One-way and
    /// snapshotted; set only by applying
    /// [`crate::Event::AdhocContainerOutputsActivated`], so journal replay
    /// restores it too. Once set, a snapshot is written at
    /// [`crate::SNAPSHOT_FORMAT_VERSION`] 17, which a pre-#4222 reader
    /// refuses (falling back to replay, which rejects the latch record), and
    /// the host requires the capability of every peer. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub adhoc_container_outputs_latched: bool,
    /// The capabilities a replicated envelope has EVER activated on this
    /// partition through the generic one-way activation latch (#4237), by
    /// stable capability name. From then on the host applies every entry
    /// under each of them whatever a later entry's envelope says. One-way
    /// and snapshotted; grown only by applying
    /// [`crate::Event::CapabilitiesActivated`], so journal replay restores it
    /// too. Once non-empty, a snapshot is written at
    /// [`crate::SNAPSHOT_FORMAT_VERSION`] 18, which a pre-#4237 reader
    /// refuses (falling back to replay, which rejects the latch record), and
    /// the host requires every named capability of every peer. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedSet::is_empty")
    )]
    pub activated_capabilities: SharedSet<String>,
    /// Whether this partition's journal carries an
    /// [`crate::Event::EnforcementPolicyFenced`] downgrade fence (#3597):
    /// the one-way switch from the pre-#3455 policy stamp and snapshot
    /// format (still readable by v0.24.1, written during a rolling upgrade)
    /// to the #3455 ones. Set only by applying the fence itself. A snapshot
    /// of a fenced state is written at
    /// [`crate::PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION`]
    /// (or newer), which every pre-#3455 reader refuses; the host requires
    /// `authz-enforcement-policy-v3` (not `-v2`) of its peers once set.
    /// Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub enforcement_policy_fenced: bool,
    /// Whether this partition has EVER applied or staged a process definition
    /// holding an [`crate::model::ElementKind::ReceiveTask`] (#2751). Never
    /// cleared (a deleted definition still sits in a retained snapshot or log
    /// prefix), so the host re-derives the `receive-task-v1` peer requirement
    /// from it after a restart or snapshot install. A pre-#2751 build refuses
    /// such a snapshot on the unknown variant. Read through
    /// [`Self::receive_task_required`]. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub receive_task_latched: bool,
    /// The **usage ledger** (#3278): per-interval, per-tenant counts of
    /// started root process instances, evaluated decision instances and the
    /// distinct user-task assignees, folded by the applier from the events
    /// that create usage. Never pruned with instance history, so
    /// `getUsageMetrics` keeps counting retained-away instances. Always
    /// written, so a snapshot round-trips it exactly (a restored follower's
    /// state equals the live replica's); an older reader ignores the field.
    /// A snapshot WITHOUT it (written before #3278) restores with unknown
    /// coverage, so windows before the next recorded usage are reported
    /// incomplete rather than exact. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default = "crate::state::usage::UsageLedger::unknown_coverage")
    )]
    pub usage: crate::state::usage::UsageLedger,
    /// Open and settled **conditional** subscriptions, keyed by subscription key.
    /// A fired interrupting subscription is retained (transitioned to
    /// [`MessageSubscriptionState::Correlated`]) so it never fires twice; a
    /// non-interrupting boundary stays [`MessageSubscriptionState::Open`].
    pub conditional_subscriptions: SharedMap<Key, ConditionalSubscription>,
    /// Process-level message start subscriptions, keyed by message name. A
    /// correlating message whose name matches creates a new instance.
    pub message_start_subscriptions: SharedMap<String, MessageStartSubscription>,
    /// Process-level timer start events, keyed by timer key. Each creates a new
    /// instance when due; a cycle re-arms, a one-shot is retained with
    /// `due_at = None`.
    pub start_timers: SharedMap<Key, StartTimer>,
    /// Index of jobs eligible to be *considered* for activation, grouped by job
    /// type and ordered by `(−priority, key)` (priority negated in `i64`, so
    /// every accepted `i32` priority keeps a distinct slot) — highest priority
    /// first, then oldest (lowest key) as the age/SLA tiebreak. A job is a
    /// member iff its
    /// state is `Created` (an `Activated` job is removed when it locks and re-added
    /// by `JobLockExpired` when its lock expires). This lets `ActivateJobs` serve a
    /// worker poll in roughly `O(max_jobs)` instead of scanning every job in the
    /// system — critical when a large backlog of pending jobs accumulates under
    /// load. It is fully derived from `jobs` and kept in lockstep by
    /// [`resync_job_index`].
    pub activatable_jobs: SharedMap<String, SharedSet<(i64, Key)>>,
    /// Jobs deferred by a Camunda 8 v2 `retryBackOff` (#933), ordered by their
    /// eligibility deadline (`retry_backoff_until`) then key. A job is a member
    /// iff it is `Created` with a pending (future) backoff. Keeping deferred
    /// jobs OUT of `activatable_jobs` means a worker poll never scans the
    /// delayed prefix: it promotes only the due prefix of this index (O(due))
    /// and then walks the ready set in O(max_jobs). Derived from `jobs`, kept in
    /// lockstep by [`resync_job_index`]. In-memory only — rebuilt from `jobs` on
    /// snapshot restore, so it needs no serde field.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub deferred_jobs: SharedSet<(u64, Key)>,
    /// Reverse index of [`State::deferred_jobs`]: job key → the exact deadline
    /// slot it occupies there. Lets a transition remove or replace a job's
    /// deferred entry in O(log n) without scanning the whole deferred backlog,
    /// and guarantees a re-deferred job never leaves a stale `(old, key)` tuple
    /// behind. In-memory only, rebuilt with `deferred_jobs` on restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub deferred_job_deadlines: SharedMap<Key, u64>,
    /// The keys of all jobs currently in the `Activated` state (holding a lock).
    /// Bounded by the number of concurrently working workers, so it lets
    /// `ExpireJobs` find expired locks in `O(activated)` rather than scanning
    /// every job. Derived from `jobs`, kept in lockstep by [`resync_job_index`].
    pub activated_jobs: SharedSet<Key>,
    /// Reverse index of instance key → the keys of every job that instance owns,
    /// regardless of job state. Jobs are only removed from `jobs` in bulk when
    /// their owning instance is evicted, so this index lets eviction drop an
    /// instance's jobs in `O(jobs of that instance)` instead of scanning every
    /// job in the system — the difference between bounded and `O(total backlog)`
    /// eviction under sustained overload. Derived from `jobs`: a key is inserted
    /// when a job is created and the whole entry is removed when the instance is
    /// evicted.
    pub jobs_by_instance: SharedMap<Key, SharedSet<Key>>,
    /// Reverse index of process instance key → the keys of its resident
    /// call-activity child instances (#1827). Ending an instance cascades a
    /// cancel to its children; with this index that is `O(its children)`
    /// rather than a scan of every resident instance, which made each
    /// completion cost `O(total backlog)`. Derived from
    /// `instances[*].parent_process_instance_key` and maintained only by
    /// [`State::insert_instance`] / [`State::remove_instance`], the sole
    /// writers of `instances` in this crate. In-memory only: rebuilt by
    /// [`State::rebuild_children_index`] on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub children_by_parent: SharedMap<Key, SharedSet<Key>>,
    /// Reverse index of agent-instance key → the process instance whose
    /// [`ProcessInstance::agent_instances`] holds it (#3123). Lets
    /// `PATCH /v2/agent-instances/{key}` resolve its agent instance in
    /// `O(log n)` instead of scanning every resident instance. Derived from
    /// `instances[*].agent_instances`, maintained by [`State::insert_instance`],
    /// [`State::remove_instance`] and the agent-instance apply arms. Readers
    /// validate a hit against `instances`, so the index is a fast path, never
    /// a source of truth. In-memory only: rebuilt by
    /// [`State::rebuild_children_index`] on snapshot restore.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub agent_instance_owners: SharedMap<Key, Key>,
    /// Per-process-definition **in-flight instance count** (created but not yet
    /// terminal), keyed by BPMN process id. Maintained by [`apply_event`] at
    /// `ProcessInstanceCreated` (+1) and the terminal transitions
    /// `ProcessInstanceCompleted`/`ProcessInstanceTerminated` (−1) — the *logical*
    /// lifecycle, unaffected by cold spill/rehydrate (those never change
    /// `instance.state`). This is the ADR-0020 Tier-2 signal `L_P`: bounding it
    /// bounds each definition's e2e instance sojourn `W_P = L_P/λ_P`. A definition
    /// drops out of the map once its count returns to zero.
    #[cfg_attr(feature = "serde", serde(default))]
    pub inflight_by_process: SharedMap<String, u64>,
    /// Per-process-definition cumulative **created** count (monotonic), keyed by
    /// BPMN process id. The monitor differences it across ticks to get each
    /// definition's create rate `λ_P` for the Tier-2 throughput-scaled band
    /// `L*_P = W_target·λ_P`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub created_by_process: SharedMap<String, u64>,
    /// Latest deployed decision requirements graph (parsed `.dmn`), keyed by DRG
    /// id. Versioned per DRG id across deployments, like processes. A fast
    /// latest-by-id index over [`State::decision_requirements_versions`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub decision_requirements: SharedMap<String, DeployedDrg>,
    /// Every deployed DRG version ever seen, keyed by its unique
    /// decision-requirements key (so historical versions are retained, not
    /// overwritten by a redeploy). A `businessRuleTask` binding pinned to a
    /// specific version, or an EvaluateDecision by an older decision key,
    /// resolves through here. `serde(default)` so pre-retention snapshots
    /// deserialize empty and fall back to the latest-by-id index.
    #[cfg_attr(feature = "serde", serde(default))]
    pub decision_requirements_versions: SharedMap<Key, DeployedDrg>,
    /// Latest deployed decision, keyed by decision id, for
    /// `businessRuleTask`/EvaluateDecision lookup. Points at the DRG it belongs
    /// to so required-decision chains resolve. A fast latest-by-id index over
    /// [`State::decision_versions`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub decisions: SharedMap<String, DeployedDecision>,
    /// Every deployed decision version ever seen, keyed by its unique decision
    /// key, so an EvaluateDecision request pinned to an older decision key can
    /// still resolve the exact version. `serde(default)` for legacy snapshots.
    #[cfg_attr(feature = "serde", serde(default))]
    pub decision_versions: SharedMap<Key, DeployedDecision>,
    /// Latest deployed form (`form-js` `.form` JSON), keyed by form id. Versioned
    /// per form id across deployments, like processes. The engine does not execute
    /// forms; it retains them so `GetFormByKey` can serve the stored schema. A
    /// fast latest-by-id index over [`State::form_versions`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub forms: SharedMap<String, DeployedForm>,
    /// Every deployed form version ever seen, keyed by its unique form key, so a
    /// `userTask` form binding pinned to a specific version resolves the exact
    /// schema. `serde(default)` for legacy snapshots.
    #[cfg_attr(feature = "serde", serde(default))]
    pub form_versions: SharedMap<Key, DeployedForm>,
    /// Latest deployed generic resource (any non-BPMN/DMN/form file, e.g. a
    /// Markdown agent prompt), keyed by `resource_id` (the filename). Versioned
    /// per `resource_id` across deployments, like forms. The engine does not
    /// execute generic resources; it retains them so `GetResourceByKey` and
    /// `searchResources` can serve the stored content. A fast latest-by-id index
    /// over [`State::resource_versions`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub resources: SharedMap<String, DeployedResource>,
    /// Every deployed generic-resource version ever seen, keyed by its unique
    /// resource key, so a `zeebe:linkedResource` binding pinned to a specific
    /// version (or an older key) resolves the exact content. `serde(default)`
    /// for legacy snapshots.
    #[cfg_attr(feature = "serde", serde(default))]
    pub resource_versions: SharedMap<Key, DeployedResource>,
    /// Instance key → the [`VariablesLostTombstone`] of its active loss
    /// episode (`Event::VariablesLostQuarantined`), retained as a **replicated dedup
    /// tombstone** (#1574 review). The `VariablesLost` incident record itself
    /// leaves hot state when its instance cold-spills
    /// ([`crate::Engine::snapshot_instance`] drains `incidents` into the cold
    /// row) and is dropped on terminal eviction, so a dedup guard that reads
    /// only `incidents` goes blind on exactly the replica that tiered — a
    /// duplicate committed quarantine then mints a second incident on that
    /// replica while a resident replica skips it, diverging the journals. This
    /// set is independent of instance residency and eviction, so the guard
    /// stays identical on every replica. `serde(default)` so snapshots written
    /// before it deserialize empty (such a snapshot predates the quarantine
    /// event, so there is nothing to dedup yet). The value deserializer accepts
    /// BOTH the legacy encoding (`"7": 9` — the bare incident key, pre-#1587)
    /// and the current tombstone object, so a legacy snapshot holding an ACTIVE
    /// quarantine still loads (as episode `0`, the episode-blind sentinel);
    /// `serde(default)` alone does not convert an existing numeric value.
    #[cfg_attr(feature = "serde", serde(default))]
    pub variables_lost_quarantined: SharedMap<Key, VariablesLostTombstone>,
    /// Loss reports whose stamped quarantine applied SUPERSEDED
    /// (`Event::OrphanStampSuperseded`) and whose re-stamped retry has not yet
    /// committed (#1608), keyed by instance with the off-heap tier the report
    /// was detected against. A **replicated** record — inserted by the
    /// supersede, cleared by `VariablesLostQuarantined` or the instance's
    /// terminal event — so it survives every snapshot/compaction checkpoint
    /// and engine adoption: the host's in-memory orphan backlog is rebuilt from
    /// it after recovery, so a crash or failover between a supersede and its
    /// retry never silently drops the loss. `serde(default)` (additive): a
    /// snapshot written before it deserializes empty.
    /// Omitted when empty, so a snapshot with nothing pending keeps the
    /// pre-#1608 shape byte-for-byte.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub pending_orphan_supersedes: SharedMap<Key, crate::command::OrphanKind>,
    /// Instance key → the loss-episode id of its most recently quarantined
    /// (`VariablesLostQuarantined`) episode (#1608 review). A **replicated**
    /// record that outlives the tombstone (lifted on resolve), so a delayed
    /// duplicate of an already-settled episode — which applies superseded —
    /// is recognised and NOT recorded in `pending_orphan_supersedes`;
    /// otherwise recovery would re-park, re-stamp and raise a second
    /// `VariablesLost` without a new loss. Cleared on the instance's terminal
    /// event. Additive; omitted when empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub settled_orphan_episodes: SharedMap<Key, Key>,
    /// The most recent instance keys to reach a terminal state
    /// (`ProcessInstanceCompleted` / `ProcessInstanceTerminated`), oldest
    /// first, bounded by [`RECENTLY_TERMINATED_CAP`] (#1574 review). A
    /// **replicated** record — appended only by `apply_event`, so identical on
    /// every replica and independent of host-driven terminal eviction (which is
    /// replica-local in timing). It closes the orphan-quarantine cancellation
    /// race: a stamped `QuarantineOffheapOrphan` queued before a cancel can
    /// commit after it, when one replica still holds the terminal instance and
    /// another has already evicted it; both must no-op identically.
    /// `serde(default)`: older snapshots load empty.
    #[cfg_attr(feature = "serde", serde(default))]
    pub recently_terminated: SharedQueue<Key>,
    /// Element instances that ended but are not projected into the read model
    /// yet (#4957), so a replica that installs this state as a snapshot can
    /// report them. Not part of the state's identity: see [`EndedElements`].
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "EndedElements::is_empty")
    )]
    pub ended_elements: EndedElements,
    /// Total terminal transitions ever applied (`ProcessInstanceCompleted` /
    /// `ProcessInstanceTerminated`) — a **replicated** monotonic epoch
    /// (#1574 review). The [`recently_terminated`](Self::recently_terminated)
    /// ring is bounded, so once it wraps it can no longer answer "did this key
    /// terminate after the leader stamped its orphan proposal?" for an evicted
    /// instance. The epoch can: the leader stamps the value it saw, and the
    /// apply gate compares the distance against the ring's coverage
    /// (`terminal_epoch - stamp_epoch <= recently_terminated.len()` ⇒ every
    /// transition since the stamp is still in the ring). Replicated-only, so
    /// every replica computes the identical distance and decides identically.
    /// `serde(default)`: older snapshots load `0` (they predate the quarantine
    /// command, so no stamped proposal can be outstanding against them).
    #[cfg_attr(feature = "serde", serde(default))]
    pub terminal_epoch: u64,
    /// Lenient completion (#1661, ADR 0066 slice 2): when `true`, a
    /// `CompleteJob` / `FailJob` / `ThrowJobError` is accepted for a job that was
    /// never activated on this replica (the `activated` latch is not required).
    /// This supports a clustered mode where the activation lock is
    /// *leader-local* (not replicated through Raft): a follower never observes
    /// the `JobActivated` event, so a replicated completion would otherwise fail
    /// `JobNotActivated` and diverge from the leader. Possession of the job key
    /// *is* the capability (keys are only handed out by activation), so this
    /// stays within the at-least-once contract.
    ///
    /// Replicated engine state, derived only from
    /// [`crate::Event::LenientCompletionSet`] (emitted by the replicated
    /// [`crate::Command::SetLenientCompletion`]), so every replica flips it at
    /// the same log index — never host config a node changes on its own clock.
    /// `serde(default)`: older snapshots load strict (`false`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub lenient_completion: bool,
    /// The partition's exporting phase (#3276), derived only from
    /// [`crate::Event::ExportingPhaseSet`]. `serde(default)`: older
    /// snapshots load `Exporting`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub exporting_phase: crate::ExportingPhase,
    /// The revision of the last applied exporting-phase request (#3427),
    /// derived only from [`crate::Event::ExportingPhaseSet`]; an older
    /// request is ignored. `serde(default)`: older snapshots load 0.
    #[cfg_attr(feature = "serde", serde(default))]
    pub exporting_revision: u64,
    /// Whether this partition has EVER applied an
    /// [`crate::Event::ExportingPhaseSet`] (#3429). Never cleared (sticky
    /// across a resume, log purge, compaction and restart), so the host
    /// re-derives the `exporting-control-v1` peer requirement from it after a
    /// restart or snapshot install: an older peer would install a paused
    /// snapshot and ignore its phase. Read through
    /// [`Self::exporting_control_required`]. Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub exporting_control_latched: bool,
    /// Whether this partition has EVER applied a soft pause (#3430). Never
    /// cleared, so the host re-derives the `exporting-soft-pause-v1` peer
    /// requirement after a restart or snapshot-only recovery: an older peer
    /// would install a soft-paused snapshot without the hold and phase-restore
    /// guarantees. Read through [`Self::exporting_soft_pause_required`].
    /// Additive.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub exporting_soft_pause_latched: bool,
    /// Retained child outputs of call-activity releases not yet consumed
    /// (#2118), keyed by the parent's call-activity element-instance key.
    /// A **replicated** record derived only from
    /// [`crate::Event::CallReleaseOutputsRetained`]; removed when that
    /// element instance completes or terminates, when
    /// [`crate::Event::CallReleaseStarted`] marks the ad-hoc tool bridge
    /// seeding the call scope from it, or when the parent reaches a terminal
    /// state. Lets the stranded-completion net release a parent with
    /// the child's real output, independent of the completed child's shell.
    /// Additive; omitted when empty.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "SharedMap::is_empty")
    )]
    pub pending_call_releases: SharedMap<Key, PendingCallRelease>,
    /// Reverse index of parent process instance key → the call element
    /// instance keys of its [`State::pending_call_releases`] (#2118). A
    /// terminal parent drops its releases in `O(its releases)` rather than a
    /// scan of every pending release. Derived only from
    /// `pending_call_releases` and maintained by
    /// [`State::insert_pending_call_release`] /
    /// [`State::remove_pending_call_release`], their sole writers. In-memory
    /// only: rebuilt by [`State::rebuild_pending_call_release_index`] on
    /// snapshot restore, so every replica derives the same index.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub pending_call_releases_by_parent: SharedMap<Key, SharedSet<Key>>,
    /// Reverse index of completed child instance key → the call element
    /// instance key of the [`State::pending_call_releases`] record holding its
    /// output (#2118). A terminated child invalidates its record in
    /// `O(log R)` without needing the child's (possibly evicted) shell.
    /// Derived like [`State::pending_call_releases_by_parent`]; in-memory only.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub pending_call_releases_by_child: SharedMap<Key, Key>,
}

/// One retained call-activity release (#2118): see
/// [`State::pending_call_releases`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PendingCallRelease {
    /// The parent process instance parked on the call activity.
    pub parent_instance_key: Key,
    /// The completed child whose output this is.
    pub child_instance_key: Key,
    /// The child's variables at completion.
    pub variables: BTreeMap<String, Value>,
}

/// Bound on [`State::recently_terminated`]. The window it must cover is one
/// orphan proposal's round trip (enqueue → commit), so a few thousand terminal
/// transitions is ample while keeping the snapshot cost tiny (8 bytes/key).
pub const RECENTLY_TERMINATED_CAP: usize = 4_096;

/// The replicated dedup tombstone one active off-heap-orphan loss episode
/// leaves in [`State::variables_lost_quarantined`] (#1574, episode id #1587).
/// Recorded by [`crate::Event::VariablesLostQuarantined`]; lifted when the
/// episode's incident is resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct VariablesLostTombstone {
    /// The `VariablesLost` incident the quarantine raised: resolving exactly
    /// this incident lifts the tombstone, keyed on the replicated
    /// `IncidentResolved.incident_key` so the lift does not depend on whether
    /// the incident record is resident.
    pub incident_key: Key,
    /// The replicated loss-episode id the quarantine's stamp carried (#1587).
    /// A delayed duplicate of the SAME episode applies after the incident was
    /// resolved (and the tombstone lifted) and must be a no-op: with no live
    /// tombstone its episode matches nothing, so the apply gate suppresses it
    /// instead of raising a fresh incident. A genuinely new loss stamps a
    /// fresh, distinct episode id and is still reported. `0` for a tombstone
    /// written before this field existed (episode-blind, pre-#1587 behaviour).
    /// The id is the leader's allocator position at stamp time — unrelated
    /// key-minting work can advance the allocator before the proposal commits,
    /// so a position mismatch at apply time supersedes the stamp (re-stamp +
    /// re-propose via [`crate::Event::OrphanStampSuperseded`]) rather than
    /// dropping the report (#1587 review).
    #[cfg_attr(feature = "serde", serde(default))]
    pub episode: u64,
    /// The quarantined instance reached a terminal state while this tombstone
    /// was live (#1608 review). Set by the replicated terminal fold
    /// ([`State::note_terminated`]) so a later `IncidentResolved` decides
    /// "already terminal" from replicated state alone — never from whether the
    /// terminal shell is still resident (it may be evicted) or still in the
    /// bounded `recently_terminated` ring (it may have wrapped). Additive:
    /// omitted when `false`, defaulted on read.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub terminal: bool,
}

/// Backward-compatible deserialization for [`VariablesLostTombstone`]: a
/// snapshot written before #1587 encodes each map entry as the bare incident
/// key (`"7": 9`), which cannot deserialize into the struct — and
/// `serde(default)` does not convert an EXISTING numeric value, so without
/// this a legacy snapshot holding an active quarantine fails to load through
/// every direct `EngineSnapshot` reader, including Raft snapshot installation.
/// Accept the legacy bare key (as `{ incident_key, episode: 0 }` — the
/// episode-blind sentinel, matching the pre-#1587 behaviour that snapshot ran
/// under) alongside the current object form.
#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for VariablesLostTombstone {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Repr {
            /// Current form: the tombstone object.
            Current {
                incident_key: Key,
                #[serde(default)]
                episode: u64,
                #[serde(default)]
                terminal: bool,
            },
            /// Legacy (pre-#1587) form: the bare incident key.
            Legacy(Key),
        }
        Ok(match Repr::deserialize(deserializer)? {
            Repr::Current {
                incident_key,
                episode,
                terminal,
            } => VariablesLostTombstone {
                incident_key,
                episode,
                terminal,
            },
            Repr::Legacy(incident_key) => VariablesLostTombstone {
                incident_key,
                episode: 0,
                terminal: false,
            },
        })
    }
}

impl State {
    /// Instances carrying an armed LEGACY event-based gateway race (#1676
    /// `races` membership): catches the legacy runtime activated from an
    /// already-completed gateway, still waiting for the race winner to
    /// withdraw them. Ascending, deduplicated.
    pub fn legacy_event_gateway_race_instances(&self) -> Vec<Key> {
        self.instances
            .iter()
            .filter(|(_, i)| !i.races.is_empty())
            .map(|(k, _)| *k)
            .collect()
    }

    /// Whether a LEGACY event-based gateway other than `except` is still in
    /// flight (#2004, #2047 review): an active element instance of an
    /// event-based gateway that owns no gateway-owned subscriptions. Such a
    /// gateway was activated under the legacy #1676 pass-through and has not
    /// finished yet (paused on an `end` listener, a completion incident, …);
    /// once it completes it arms its catches as a race, so the runtime latch
    /// must not be recorded while one exists.
    pub fn legacy_event_gateway_in_flight(&self, except: Key) -> bool {
        self.instances
            .values()
            .any(|i| self.legacy_event_gateway_in_flight_in(i, except))
    }

    /// Whether `instance` blocks the `event-gateway-runtime-v1` cutover
    /// (#2004): it holds a legacy race or a legacy gateway still in flight.
    /// The cutover decision scans resident instances only, so these are kept
    /// out of cold spill until they settle (#2047 review); this is the ONE
    /// per-instance predicate shared by that pin and the cutover scans.
    pub fn is_legacy_event_gateway_blocker(&self, instance: &ProcessInstance) -> bool {
        !instance.races.is_empty() || self.legacy_event_gateway_in_flight_in(instance, 0)
    }

    fn legacy_event_gateway_in_flight_in(&self, i: &ProcessInstance, except: Key) -> bool {
        let Some(def) = self.definition_for(i) else {
            return false;
        };
        if Self::has_raceless_legacy_catch(&def.definition, i) {
            return true;
        }
        i.active
            .iter()
            .any(|(eik, id)| *eik != except && Self::is_legacy_gateway(&def.definition, i, eik, id))
    }

    /// The element instances of `instance` that ARE legacy event-gateway
    /// state (#2047 review): race members (`races`), legacy gateways still in
    /// flight and race-less legacy gateway catches — the per-key form of
    /// [`is_legacy_event_gateway_blocker`](Self::is_legacy_event_gateway_blocker),
    /// built from the same predicates. Migration on a latched partition marks
    /// every OTHER active element as latched-activation provenance, so a
    /// genuine legacy element is never laundered into new-runtime state.
    pub fn legacy_event_gateway_keys(
        &self,
        instance: &ProcessInstance,
    ) -> std::collections::BTreeSet<Key> {
        let mut keys: std::collections::BTreeSet<Key> = instance.races.keys().copied().collect();
        let Some(def) = self.definition_for(instance) else {
            return keys;
        };
        let def = &def.definition;
        let mut index = None;
        for (eik, id) in &instance.active {
            if Self::is_legacy_gateway(def, instance, eik, id) {
                keys.insert(*eik);
            } else if Self::is_raceless_catch_candidate(def, instance, eik, id) {
                let index =
                    index.get_or_insert_with(|| crate::engine::event_gateway_race_index(def));
                if index.owner_of(id).is_some() {
                    keys.insert(*eik);
                }
            }
        }
        keys
    }

    /// Whether active element `eik` (`id`) is a legacy event-based gateway
    /// still in flight: no new-runtime subscriptions or trigger, not
    /// activated on a latched partition and not still activating.
    fn is_legacy_gateway(
        def: &crate::model::ProcessDefinition,
        i: &ProcessInstance,
        eik: &Key,
        id: &str,
    ) -> bool {
        // Activated on an already-latched partition (e.g. by
        // `ModifyInstance`): new-runtime state, never legacy.
        !i.latched_activations.contains(eik)
            // Still activating (e.g. parked on a start listener): it has
            // not chosen a runtime yet — it decides when its activation
            // body runs, so it is not legacy state.
            && !i.activating.contains(eik)
            && !i.gateway_subscriptions.contains_key(eik)
            // A new-runtime gateway already triggered (its subscriptions
            // closed, e.g. parked on its end listener) carries the
            // recorded trigger instead.
            && !i.gateway_triggers.contains_key(eik)
            && def
                .element(id)
                .is_some_and(|e| matches!(e.kind, crate::model::ElementKind::EventBasedGateway))
    }

    /// Whether active element `eik` (`id`) could be a race-less legacy
    /// gateway catch, before the (costlier) gateway-ownership check.
    fn is_raceless_catch_candidate(
        def: &crate::model::ProcessDefinition,
        instance: &ProcessInstance,
        eik: &Key,
        id: &str,
    ) -> bool {
        !instance.races.contains_key(eik)
            && !instance
                .gateway_triggers
                .values()
                .any(|t| t.catch_element_instance_key == *eik)
            // Activated or migrated on an already-latched partition:
            // a new-runtime catch, not a pre-#1676 race-less one.
            && !instance.latched_activations.contains(eik)
            // Only an intermediate catch can be gateway-owned: skip
            // tasks etc. before building the race index, so a scan
            // over ordinary workloads never traverses the model.
            && crate::engine::is_intermediate_catch(def, id)
    }

    /// Whether `instance` holds a RACE-LESS legacy gateway catch (#2047
    /// review): an active intermediate catch owned by an event-based gateway
    /// (the one race-membership definition, `event_gateway_race_index`) that
    /// carries no `races` entry and is not a catch the new runtime activated
    /// from a recorded trigger. A pre-#1676 snapshot arms gateway catches
    /// without race tags; on completion such a catch withdraws its siblings
    /// by element id + scope, so the new runtime must not latch while one
    /// remains.
    fn has_raceless_legacy_catch(
        def: &crate::model::ProcessDefinition,
        instance: &ProcessInstance,
    ) -> bool {
        let candidates: Vec<&str> = instance
            .active
            .iter()
            .filter(|(eik, id)| Self::is_raceless_catch_candidate(def, instance, eik, id))
            .map(|(_, id)| id.as_str())
            .collect();
        if candidates.is_empty() {
            return false;
        }
        let index = crate::engine::event_gateway_race_index(def);
        candidates.iter().any(|id| index.owner_of(id).is_some())
    }

    /// Active instances that have drained every token but carry no
    /// `last_root_completed` evidence (#2165). A snapshot written before
    /// format version 5 never recorded that evidence, so on such a snapshot
    /// each of these is a stranded-completion candidate the net cannot judge;
    /// the loader routes it to the replay migrator (#1071), which rebuilds the
    /// evidence from the journal. Ascending.
    pub fn drained_instances_lacking_root_completion(&self) -> Vec<Key> {
        self.instances
            .iter()
            .filter(|(_, i)| {
                i.state == ProcessInstanceState::Active
                    && i.active.is_empty()
                    && i.last_root_completed.is_none()
            })
            .map(|(k, _)| *k)
            .collect()
    }

    /// The legacy event-gateway state a loader must REFUSE (#2004, #2047
    /// review): once the `event-gateway-runtime-v1` latch is recorded, every
    /// instance that [`Self::is_legacy_event_gateway_blocker`] flags — any of
    /// the three kinds of legacy state the latch decision waits on: an armed
    /// legacy race (`races` membership), a race-less pre-#1676 gateway catch,
    /// or a legacy event-based gateway still in flight. None before the
    /// latch: the legacy runtime still owns these (a mixed-version cluster,
    /// or a pre-latch journal replaying under legacy semantics), so they load
    /// and settle as before. The engine records the latch only when none of
    /// them is left (`Engine::event_gateway_runtime_decision`, the same
    /// predicate), so a latched snapshot or journal holding one is corrupt or
    /// hand-edited, and is refused rather than run under semantics it was not
    /// written for. Ascending. Run after snapshot load AND after journal
    /// replay.
    pub fn refused_legacy_event_gateway_race_instances(&self) -> Vec<Key> {
        if !self.event_gateway_runtime_latched {
            return Vec::new();
        }
        self.instances
            .iter()
            .filter(|(_, i)| self.is_legacy_event_gateway_blocker(i))
            .map(|(k, _)| *k)
            .collect()
    }

    /// The settlement half of the live `VariablesLostQuarantined` fold
    /// (#1608): record `episode` as `instance_key`'s settled loss episode.
    /// The ONE canonical derivation of `settled_orphan_episodes`, shared by
    /// the live applier and [`State::backfill_settled_orphan_episodes`].
    pub(crate) fn fold_settlement_quarantined(&mut self, instance_key: Key, episode: Key) {
        if episode > 0 {
            self.settled_orphan_episodes.insert(instance_key, episode);
        }
    }

    /// The settlement half of the live terminal fold (#1608): a terminal
    /// instance's settled episode no longer matters.
    pub(crate) fn fold_settlement_terminal(&mut self, instance_key: Key) {
        self.settled_orphan_episodes.remove(&instance_key);
    }

    /// Best-effort backfill of `settled_orphan_episodes` from retained history
    /// that a snapshot covers (#1608 review). A snapshot written before #1608
    /// carries no settlement map, and an episode resolved before the upgrade
    /// has also lifted its tombstone — so a delayed duplicate's supersede in
    /// the replayed tail would be recorded pending and re-raise
    /// `VariablesLost` without a new loss. Recovery calls this with whatever
    /// prefix `[0, covered)` it still holds (cold archive + hot prefix)
    /// BEFORE replaying the tail. It folds the history through the same
    /// helpers the live applier uses, then merges by high-water mark (episodes
    /// grow monotonically per instance), so on a post-#1608 snapshot it is a
    /// no-op: the live fold already recorded exactly these values.
    ///
    /// Residual window (documented, accepted): when the prefix holding the
    /// quarantine was pruned, nothing can be backfilled and a delayed
    /// duplicate straddling the upgrade raises ONE extra, resolvable
    /// `VariablesLost` incident — never data loss.
    pub fn backfill_settled_orphan_episodes<'a, I>(&mut self, history: I)
    where
        I: IntoIterator<Item = &'a crate::Event>,
    {
        // Fold the retained history through the LIVE applier (the one
        // canonical derivation of settlement and pending supersedes), on a
        // scratch state that sees only the loss-lifecycle events.
        let mut folded = State::default();
        let mut superseded_at: BTreeMap<Key, Key> = BTreeMap::new();
        let mut terminated_in_history: BTreeSet<Key> = BTreeSet::new();
        for event in history {
            if !event.is_loss_lifecycle() {
                continue;
            }
            if let Some(instance_key) = event.terminal_instance_key() {
                terminated_in_history.insert(instance_key);
            }
            if let crate::Event::OrphanStampSuperseded {
                instance_key,
                episode,
                ..
            } = event
            {
                // Keep the HIGHEST superseded episode per instance, not
                // the last in journal order (#1608 review): a delayed
                // duplicate E5 arriving after the fresh supersede E9 must
                // not replace E9 here — the pending-supersede
                // reconstruction below would then compare E5 against the
                // settlement mark and drop the genuinely unresolved E9
                // report, leaving the dormant loss unreported.
                superseded_at
                    .entry(*instance_key)
                    .and_modify(|e| *e = (*e).max(*episode))
                    .or_insert(*episode);
            }
            crate::state::apply(&mut folded, event);
        }
        // A legacy (pre-#1608) tombstone carries `terminal: false` even when
        // the instance completed after its quarantine. Normalize it from the
        // retained terminal history BEFORE the snapshot's terminal shell can
        // be evicted or the bounded ring wraps, so a later `IncidentResolved`
        // decides terminality identically on every replica (#1608 review).
        self.normalize_legacy_tombstones(&terminated_in_history);
        // The snapshot is AUTHORITATIVE over the retained history: it may be
        // newer than it (an adopted leader snapshot) or the history may have a
        // pruned gap. Never resurrect an entry for an instance the snapshot
        // already knows terminated (a later termination the local history
        // does not hold) — the terminal fold cleared it there.
        for (instance_key, episode) in folded.settled_orphan_episodes {
            if self.snapshot_shows_terminal(instance_key) {
                continue;
            }
            let entry = self
                .settled_orphan_episodes
                .entry(instance_key)
                .or_insert(0);
            *entry = (*entry).max(episode);
        }
        // A legacy (pre-#1608) snapshot carries no pending-supersede map, so a
        // covered supersede whose retry never committed would stay dormant:
        // reconstruct it — unless the snapshot shows it settled (an active
        // tombstone or a settlement mark at/above its episode) or terminated.
        for (instance_key, kind) in folded.pending_orphan_supersedes {
            let episode = superseded_at.get(&instance_key).copied().unwrap_or(0);
            if self.snapshot_shows_terminal(instance_key)
                || self.variables_lost_quarantined.contains_key(&instance_key)
                || (episode > 0
                    && super::apply::settled_orphan_episode(self, instance_key)
                        .is_some_and(|s| episode <= s))
            {
                continue;
            }
            self.pending_orphan_supersedes
                .entry(instance_key)
                .or_insert(kind);
        }
    }

    /// Sets the replicated `terminal` flag on every loss tombstone whose
    /// instance the snapshot's own lifecycle records ([`Self::snapshot_shows_terminal`])
    /// or `terminated` (retained terminal history) prove terminal (#1608
    /// review). A tombstone restored from a pre-#1608 snapshot defaults the
    /// flag to `false`; without this, terminality after shell eviction / ring
    /// wrap would depend on residency and split replicas. Idempotent, and a
    /// no-op on a post-#1608 snapshot (the live terminal fold already set it).
    pub(crate) fn normalize_legacy_tombstones(&mut self, terminated: &BTreeSet<Key>) {
        let to_mark: Vec<Key> = self
            .variables_lost_quarantined
            .iter()
            .filter(|(k, t)| {
                !t.terminal && (terminated.contains(k) || self.snapshot_shows_terminal(**k))
            })
            .map(|(k, _)| *k)
            .collect();
        for key in to_mark {
            if let Some(t) = self.variables_lost_quarantined.get_mut(&key) {
                t.terminal = true;
            }
        }
    }

    /// Whether the SNAPSHOT's own lifecycle records prove `instance_key`
    /// reached a terminal state (#1608 review): the replicated terminal
    /// record ([`State::terminated_epoch_of`] — the resident instance's
    /// stamped epoch or its position in the bounded terminal ring), or the
    /// instance's own resident lifecycle state (`Completed` / `Terminated`).
    ///
    /// The state check closes the bounded-ring hole: once a terminal instance
    /// falls out of the 4,096-entry `recently_terminated` ring,
    /// `terminated_epoch_of` returns `None` even though the snapshot still
    /// holds the instance's terminal shell, and without it a lagging
    /// receiver's earlier supersede/quarantine would be restored as pending
    /// or settled — resurrecting a loss report for work the authoritative
    /// snapshot shows COMPLETED. `Terminating` is not terminal (the instance
    /// is still draining its canceling listeners), and a missing instance
    /// (genuinely cold / pruned) is not proven terminal either — a cold
    /// target's report must still be preserved.
    pub(crate) fn snapshot_shows_terminal(&self, instance_key: Key) -> bool {
        if self.terminated_epoch_of(instance_key).is_some() {
            return true;
        }
        self.instances.get(&instance_key).is_some_and(|i| {
            matches!(
                i.state,
                crate::state::types::ProcessInstanceState::Completed
                    | crate::state::types::ProcessInstanceState::Terminated
            )
        })
    }

    /// Records `instance_key` as terminal in the bounded replicated ring and
    /// advances the replicated terminal epoch. Also stamps the instance's own
    /// [`ProcessInstance::terminated_epoch`] with the new epoch — the
    /// target-specific lifecycle-validity record the orphan-quarantine gate
    /// reads (#1574 review). The epoch is advanced FIRST so the instance records
    /// the value its own terminal transition produced.
    pub(crate) fn note_terminated(&mut self, instance_key: Key) {
        if self.recently_terminated.len() >= RECENTLY_TERMINATED_CAP {
            self.recently_terminated.pop_front();
        }
        self.recently_terminated.push_back(instance_key);
        // #1608: a terminal instance's pending loss report no longer matters.
        self.pending_orphan_supersedes.remove(&instance_key);
        // #2118: a terminal parent consumes no retained release.
        self.remove_pending_call_releases_of_parent(instance_key);
        self.fold_settlement_terminal(instance_key);
        if let Some(t) = self.variables_lost_quarantined.get_mut(&instance_key) {
            t.terminal = true;
        }
        self.terminal_epoch += 1;
        if let Some(instance) = self.instances.get_mut(&instance_key) {
            instance.terminated_epoch = self.terminal_epoch;
            self.ended_elements.note_ended_instance(instance_key);
        }
    }

    /// The events applied since the last call are those of the Raft entry
    /// `entry`, which carries the instant `at_ms` (`0`: none). The instant
    /// follows the events in the log, so the instances that ended are dated
    /// here (#4791).
    pub(crate) fn raft_entry_applied(
        &mut self,
        entry: crate::state::ended_elements::RaftEntryId,
        at_ms: u64,
    ) {
        for key in self.ended_elements.take_ended_instances() {
            if at_ms == 0 {
                continue;
            }
            if let Some(instance) = self.instances.get_mut(&key) {
                instance
                    .ended_at
                    .get_or_insert(at_ms.max(instance.created_at));
            }
        }
        self.ended_elements.applied(entry);
    }

    /// The replicated terminal epoch at which `instance_key` reached a terminal
    /// state, read from whichever replicated record still holds it: the resident
    /// instance's own [`ProcessInstance::terminated_epoch`], or — for an
    /// instance already evicted from hot state — its position in the bounded
    /// [`recently_terminated`](Self::recently_terminated) ring (the oldest
    /// retained entry is `terminal_epoch - len + 1`, so index `i` is epoch
    /// `terminal_epoch - len + 1 + i`). `None` when no replicated record can
    /// prove the instance terminated (live, or terminated so long ago the ring
    /// has wrapped past it). Replicated-only, so every replica computes the
    /// identical value for an instance it can still see.
    pub(crate) fn terminated_epoch_of(&self, instance_key: Key) -> Option<u64> {
        if let Some(instance) = self.instances.get(&instance_key) {
            return (instance.terminated_epoch > 0).then_some(instance.terminated_epoch);
        }
        let len = self.recently_terminated.len() as u64;
        self.recently_terminated
            .iter()
            .position(|k| *k == instance_key)
            .map(|i| self.terminal_epoch - len + 1 + i as u64)
    }
}

/// A deployed decision requirements graph together with the identity the engine
/// assigned it at deploy time.
/// Deleted resource versions by key (#1954): see
/// [`State::deleted_resource_archive`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeletedResourceArchive {
    #[cfg_attr(feature = "serde", serde(default))]
    pub processes: crate::shared_map::SharedMap<Key, DeployedProcess>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub drgs: crate::shared_map::SharedMap<Key, DeployedDrg>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub decisions: crate::shared_map::SharedMap<Key, DeployedDecision>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub forms: crate::shared_map::SharedMap<Key, DeployedForm>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub resources: crate::shared_map::SharedMap<Key, DeployedResource>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeployedDrg {
    /// Unique key for this specific DRG (and version).
    pub key: Key,
    /// Version, incremented per DRG id across deployments (starts 1).
    pub version: i32,
    /// The parsed graph.
    pub drg: crate::dmn::DecisionRequirementsGraph,
}

/// A deployed decision, indexed by id for evaluation lookup.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeployedDecision {
    /// Unique key for this specific decision (and version).
    pub key: Key,
    /// Version, incremented per decision id across deployments (starts 1).
    pub version: i32,
    /// The DRG this decision belongs to (needed to evaluate required decisions).
    pub decision_requirements_key: Key,
    /// The decision's id (the lookup key).
    pub decision_id: String,
    /// Human-readable name.
    pub decision_name: String,
    /// The full DRG this decision is part of, so evaluation can follow
    /// `requiredDecision` references natively.
    pub drg: crate::dmn::DecisionRequirementsGraph,
}

/// A deployed form together with the identity the engine assigned it at deploy
/// time. The engine stores forms but does not execute them — they are served
/// verbatim by `GetFormByKey`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeployedForm {
    /// Unique key for this specific form (and version).
    pub key: Key,
    /// Version, incremented per form id across deployments (starts 1).
    pub version: i32,
    /// The user-provided form identifier (the form-js document's `id`).
    pub form_id: String,
    /// The deploy resource name (e.g. `greeting.form`).
    pub resource_name: String,
    /// The verbatim form-js JSON document.
    pub schema: String,
    /// The deployment this form version was registered under (Zeebe
    /// `deploymentKey`): the membership handle a `deployment`-bound user-task
    /// form resolves against (#1193). `0` for a form restored from a pre-#1193
    /// snapshot (or seeded from one), whose membership is unknown — it never
    /// matches a `deployment` binding.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deployment_key: Key,
    /// The optional version tag this form version carries (form-js
    /// `versionTag`), matched by a `versionTag`-bound user-task form (#1193).
    /// `None` when the form declares no tag (or predates tag tracking).
    #[cfg_attr(feature = "serde", serde(default))]
    pub version_tag: Option<String>,
}

/// A deployed generic resource together with the identity the engine assigned it
/// at deploy time. The engine stores generic resources but does not execute
/// them — they are served verbatim by `GetResourceByKey` / `searchResources`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeployedResource {
    /// Unique key for this specific resource (and version).
    pub key: Key,
    /// Version, incremented per `resource_id` across deployments (starts 1).
    pub version: i32,
    /// The resource identifier (its filename, for a generic resource).
    pub resource_id: String,
    /// The deploy resource name (the filename).
    pub resource_name: String,
    /// The verbatim resource content.
    pub content: String,
    /// The deployment this resource version was registered under (Zeebe
    /// `deploymentKey`): the membership handle a `deployment`-bound
    /// `zeebe:linkedResource` resolves against (#1193). `0` for a resource
    /// restored from a pre-#1193 snapshot (or seeded from one), whose
    /// membership is unknown — it never matches a `deployment` binding.
    #[cfg_attr(feature = "serde", serde(default))]
    pub deployment_key: Key,
    /// The optional version tag this resource version carries (Zeebe
    /// `versionTag` deploy metadata), matched by a `versionTag`-bound
    /// `zeebe:linkedResource` (#1193). `None` when the deploy carried no tag
    /// (or predates tag tracking).
    #[cfg_attr(feature = "serde", serde(default))]
    pub version_tag: Option<String>,
}

/// A self-contained snapshot of one process instance and every entity it owns
/// (jobs, timers, message subscriptions, user tasks, incidents), captured for
/// **cold spill**: the host-managed eviction of an idle but still-running
/// instance's full control state to disk, to be rehydrated on demand when an
/// event targets it.
///
/// Distinct from variable spill (which sheds only the `variables` payload of a
/// job-parked instance, rehydrated on activation): a cold snapshot moves the
/// *whole* instance — including instances parked on a timer or a message, the
/// genuinely long-lived waits — out of hot state, so a backlog of dormant
/// instances stops costing RAM. The snapshot is authoritative and self-contained
/// (its `instance.variables` hold the real payload, never a spilled
/// placeholder), so [`crate::Engine::rehydrate_instance`] reconstructs hot state
/// exactly. Like every spill artefact it is a cache, not a system of record: the
/// journal already holds the durable history, so a lost snapshot is replayable.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InstanceSnapshot {
    pub instance: ProcessInstance,
    pub jobs: Vec<Job>,
    pub timers: Vec<Timer>,
    pub message_subscriptions: Vec<MessageSubscription>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub signal_subscriptions: Vec<SignalSubscription>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub conditional_subscriptions: Vec<ConditionalSubscription>,
    pub user_tasks: Vec<UserTask>,
    pub incidents: Vec<Incident>,
}

impl State {
    /// Process-level start timers due at `now` (#1712), ascending by key: the
    /// single due filter `TriggerTimers` fires and the host's tick precheck
    /// gates on (#2277), so a start held under shedding is never stranded.
    pub fn due_start_timers(&self, now: u64) -> Vec<Key> {
        self.start_timers
            .values()
            .filter(|t| t.due_at.is_some_and(|d| d <= now))
            .map(|t| t.timer_key)
            .collect()
    }

    /// Whether any process-level start timer is due at `now`.
    pub fn has_due_start_timer(&self, now: u64) -> bool {
        self.start_timers
            .values()
            .any(|t| t.due_at.is_some_and(|d| d <= now))
    }

    /// Whether any armed (`Created`) timer is due at `now` — the same filter
    /// `TriggerTimers` fires on — read from [`State::armed_timers_by_due`]
    /// in `O(log n)` (#3215).
    pub fn has_due_timer(&self, now: u64) -> bool {
        self.armed_timers_by_due
            .first()
            .is_some_and(|&(due_at, _)| due_at <= now)
    }

    /// Adds `timer` to the armed-timer due index when it is armed. Callers
    /// overwriting an existing key deindex the old value first.
    pub fn index_timer(&mut self, timer: &Timer) {
        if timer.state == TimerState::Created {
            self.armed_timers_by_due.insert((timer.due_at, timer.key));
        }
    }

    /// Removes `timer` from the armed-timer due index (it was removed from
    /// [`State::timers`] or left `Created`).
    pub fn deindex_timer(&mut self, timer: &Timer) {
        self.armed_timers_by_due.remove(&(timer.due_at, timer.key));
    }

    /// The armed-timer due index derived from [`State::timers`]: the single
    /// derivation shared by the rebuild and the drift assertion.
    fn derive_armed_timer_index(&self) -> SharedSet<(u64, Key)> {
        self.timers
            .values()
            .filter(|t| t.state == TimerState::Created)
            .map(|t| (t.due_at, t.key))
            .collect()
    }

    /// Re-derives the serde-skipped armed-timer due index (#3215).
    pub fn rebuild_armed_timer_index(&mut self) {
        self.armed_timers_by_due = self.derive_armed_timer_index();
    }

    /// Test-build drift assertion (#3215): the armed-timer due index equals
    /// its derivation from [`State::timers`].
    #[cfg(test)]
    pub(crate) fn assert_armed_timer_index_consistent(&self) {
        assert_eq!(
            self.armed_timers_by_due,
            self.derive_armed_timer_index(),
            "armed-timer due index (#3215) drifted from the timers"
        );
    }

    /// Whether any deferred message start (#2137) has passed its TTL at
    /// `now` — the same `deadline <= now` boundary the `TriggerTimers` sweep
    /// expires on. Hosts that gate `TriggerTimers` on due work must include
    /// this, or expired payloads accumulate behind a long-running holder.
    pub fn has_expired_deferred_start(&self, now: u64) -> bool {
        self.deferred_starts_by_deadline
            .first_key_value()
            .is_some_and(|(&(deadline, _), _)| deadline <= now)
    }

    /// Whether a `TriggerTimers(now)` would sweep at least one buffered
    /// message (#2578 review): one past its deadline and not reserved by an
    /// in-flight remote delivery. The Raft tick gate consults this so a
    /// capped sweep's backlog keeps being swept after the last timer fires.
    pub fn has_expired_buffered_message(&self, now: u64) -> bool {
        !self.expired_buffered_messages(now, 1).is_empty()
    }

    /// Buffered messages past their deadline at `now` (`!is_live_at(now)`),
    /// ascending by message key, read from [`State::buffered_by_deadline`]:
    /// `O(expired × log n)`.
    /// At most `cap` are returned (#2578): the oldest deadlines first, the
    /// rest left for the next sweep.
    pub fn expired_buffered_messages(&self, now: u64, cap: usize) -> Vec<Key> {
        let mut expired: Vec<Key> = self
            .expired_buffered_messages_by_deadline(now, cap)
            .into_iter()
            .map(|(_, key)| key)
            .collect();
        expired.sort_unstable();
        expired
    }

    /// [`State::expired_buffered_messages`] as `(deadline, key)` pairs in
    /// deadline order (the index order), so a caller can see the oldest
    /// deadline (#2662: the tick budget's oldest-first rotation).
    pub fn expired_buffered_messages_by_deadline(&self, now: u64, cap: usize) -> Vec<(u64, Key)> {
        // A message reserved by an in-flight remote delivery (#1949)
        // outlives its deadline until the ack settles it. Reserved keys are
        // skipped *inside* the capped walk, so the cap counts only messages
        // that really expire: otherwise `cap` reserved oldest messages would
        // starve every later expiry (#2578). No due entry → no
        // subscription scan on an ordinary tick.
        if self
            .buffered_by_deadline
            .range(..=(now, Key::MAX))
            .next()
            .is_none()
        {
            return Vec::new();
        }
        let reserved: BTreeSet<Key> = self
            .message_subscriptions
            .values()
            .filter_map(|s| s.awaiting_ack.map(|a| a.message_key))
            .collect();
        self.buffered_by_deadline
            .range(..=(now, Key::MAX))
            .filter(|&&(_, key)| !reserved.contains(&key))
            .take(cap)
            .copied()
            .collect()
    }

    /// The oldest deadline among deferred message starts past their TTL at
    /// `now`, if any (#2662: the tick budget's oldest-first rotation).
    pub fn oldest_expired_deferred_start_deadline(&self, now: u64) -> Option<u64> {
        self.deferred_starts_by_deadline
            .range(..=(now, Key::MAX))
            .next()
            .map(|(&(deadline, _), _)| deadline)
    }

    /// Deferred message starts past their TTL at `now` (`deadline <= now`),
    /// in `(process_id, correlation_key, publish order)` order, read from
    /// [`State::deferred_starts_by_deadline`]: `O(expired × log n)`.
    /// At most `cap` are returned (#2578): the oldest deadlines first.
    pub fn expired_deferred_starts(&self, now: u64, cap: usize) -> Vec<(String, String, Key)> {
        let mut expired: Vec<(&String, &String, u64, Key)> = Vec::new();
        'deadlines: for (&(_, key), queues) in
            self.deferred_starts_by_deadline.range(..=(now, Key::MAX))
        {
            for (process_id, correlation_key) in queues {
                if expired.len() >= cap {
                    break 'deadlines;
                }
                let slot = self
                    .message_start_deferred
                    .get(process_id)
                    .and_then(|m| m.get(correlation_key))
                    .and_then(|q| q.slot_of(key))
                    .unwrap_or(u64::MAX);
                expired.push((process_id, correlation_key, slot, key));
            }
        }
        expired.sort_unstable();
        expired
            .into_iter()
            .map(|(p, c, _, k)| (p.clone(), c.clone(), k))
            .collect()
    }

    /// Records a deferred start (#2137) in its queue and in the expiry
    /// index (#2204).
    pub fn push_deferred_start(
        &mut self,
        process_id: &str,
        correlation_key: &str,
        start: DeferredMessageStart,
    ) {
        self.remove_deferred_start(process_id, correlation_key, start.message_key);
        self.index_deferred_start(
            process_id,
            correlation_key,
            start.message_key,
            start.deadline,
        );
        self.message_start_deferred
            .entry(process_id.to_string())
            .or_default()
            .entry(correlation_key.to_string())
            .or_default()
            .push_back(start);
    }

    /// Removes a deferred start from its queue and the expiry index:
    /// `O(log n)` wherever it sits in the queue (#2204).
    pub fn remove_deferred_start(
        &mut self,
        process_id: &str,
        correlation_key: &str,
        message_key: Key,
    ) -> Option<DeferredMessageStart> {
        let by_key = self.message_start_deferred.get_mut(process_id)?;
        let queue = by_key.get_mut(correlation_key)?;
        let removed = queue.remove(message_key);
        if queue.is_empty() {
            by_key.remove(correlation_key);
        }
        if by_key.is_empty() {
            self.message_start_deferred.remove(process_id);
        }
        if removed.is_some() {
            let id = (
                process_id.to_string(),
                correlation_key.to_string(),
                message_key,
            );
            if let Some(deadline) = self.deferred_start_deadlines.remove(&id) {
                let slot = (deadline, message_key);
                if let Some(queues) = self.deferred_starts_by_deadline.get_mut(&slot) {
                    queues.remove(&(id.0, id.1));
                    if queues.is_empty() {
                        self.deferred_starts_by_deadline.remove(&slot);
                    }
                }
            }
        }
        removed
    }

    /// Re-derives the serde-skipped deferred-start expiry indexes (#2204)
    /// from [`State::message_start_deferred`] in one pass.
    pub fn rebuild_message_expiry_indexes(&mut self) {
        let (by_deadline, deadlines) = self.derive_deferred_start_indexes();
        self.deferred_starts_by_deadline = by_deadline;
        self.deferred_start_deadlines = deadlines;
        self.deferred_start_drains = self.derive_deferred_start_drains();
    }

    /// Derives [`State::deferred_start_drains`] from
    /// [`State::pending_fanouts`] (the single source of truth).
    pub fn derive_deferred_start_drains(&self) -> SharedMap<(String, String), Key> {
        let mut out = SharedMap::new();
        for (key, continuation) in &self.pending_fanouts {
            if let FanoutContinuation::DeferredStartDrain {
                process_id,
                correlation_key,
                ..
            } = continuation
            {
                out.insert((process_id.clone(), correlation_key.clone()), *key);
            }
        }
        out
    }

    /// Derives [`State::scope_teardown_announced`]
    /// and [`State::scope_teardown_targets`] from
    /// [`State::pending_fanouts`] (the single source of truth).
    pub fn derive_scope_teardown_indexes(
        &self,
    ) -> (
        SharedMap<(Key, Key), u32>,
        SharedMap<ScopeTeardownTarget, u32>,
    ) {
        let mut announced = SharedMap::new();
        let mut targets = SharedMap::new();
        for continuation in self.pending_fanouts.values() {
            index_scope_teardown(&mut announced, &mut targets, continuation, true);
        }
        (announced, targets)
    }

    /// The distinct scope teardowns pending in `instance_key` (#4799).
    pub fn scope_teardowns_in(
        &self,
        instance_key: Key,
    ) -> impl Iterator<Item = &ScopeTeardownTarget> {
        let from = ScopeTeardownTarget {
            instance_key,
            scope_element_instance_key: 0,
            subscription_key: 0,
            signal_key: 0,
        };
        self.scope_teardown_targets
            .range(from..)
            .map(|(target, _)| target)
            .take_while(move |target| target.instance_key == instance_key)
    }

    /// Re-derives the serde-skipped scope-teardown indexes.
    pub fn rebuild_scope_teardown_announced(&mut self) {
        (self.scope_teardown_announced, self.scope_teardown_targets) =
            self.derive_scope_teardown_indexes();
    }

    /// Whether a pending scope teardown has announced the
    /// `ElementTerminating` of `element_instance_key` (#3699).
    pub fn scope_teardown_has_announced(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        self.scope_teardown_announced
            .contains_key(&(instance_key, element_instance_key))
    }

    /// Test-build drift assertion (#3699).
    #[cfg(test)]
    pub(crate) fn assert_scope_teardown_announced_consistent(&self) {
        assert_eq!(
            (
                self.scope_teardown_announced.clone(),
                self.scope_teardown_targets.clone()
            ),
            self.derive_scope_teardown_indexes(),
            "scope-teardown indexes (#3699, #4799) drifted from pending_fanouts"
        );
    }

    /// Whether a [`FanoutContinuation::DeferredStartDrain`] is pending for
    /// `(process_id, correlation_key)` (#3645).
    pub fn deferred_start_drain_pending(&self, process_id: &str, correlation_key: &str) -> bool {
        self.deferred_start_drains
            .contains_key(&(process_id.to_string(), correlation_key.to_string()))
    }

    /// Adds one deferred start to both expiry indexes.
    fn index_deferred_start(
        &mut self,
        process_id: &str,
        correlation_key: &str,
        message_key: Key,
        deadline: u64,
    ) {
        self.deferred_start_deadlines.insert(
            (
                process_id.to_string(),
                correlation_key.to_string(),
                message_key,
            ),
            deadline,
        );
        self.deferred_starts_by_deadline
            .entry((deadline, message_key))
            .or_default()
            .insert((process_id.to_string(), correlation_key.to_string()));
    }

    /// The deferred-start expiry indexes derived from the queues: the single
    /// derivation shared by the restore rebuild and the drift assertion.
    #[allow(clippy::type_complexity)]
    fn derive_deferred_start_indexes(
        &self,
    ) -> (
        SharedMap<(u64, Key), SharedSet<(String, String)>>,
        SharedMap<(String, String, Key), u64>,
    ) {
        let mut by_deadline: SharedMap<(u64, Key), SharedSet<(String, String)>> = SharedMap::new();
        let mut deadlines = SharedMap::new();
        for (process_id, by_key) in &self.message_start_deferred {
            for (correlation_key, queue) in by_key {
                for d in queue.iter() {
                    deadlines.insert(
                        (process_id.clone(), correlation_key.clone(), d.message_key),
                        d.deadline,
                    );
                    by_deadline
                        .entry((d.deadline, d.message_key))
                        .or_default()
                        .insert((process_id.clone(), correlation_key.clone()));
                }
            }
        }
        (by_deadline, deadlines)
    }

    /// A fresh, empty state.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts (or overwrites) a process instance, keeping
    /// [`State::children_by_parent`] in lockstep. With
    /// [`State::remove_instance`], the only writer of `instances` in this crate
    /// (#1827); the test-build invariant
    /// [`State::assert_children_index_covers_instances`] catches a bypass.
    pub fn insert_instance(&mut self, instance: ProcessInstance) {
        let key = instance.key;
        if let Some(parent) = instance.parent_process_instance_key {
            self.children_by_parent
                .entry(parent)
                .or_default()
                .insert(key);
        }
        // Drop the overwritten instance's owner entries first: a replacement
        // with fewer agents (e.g. a snapshot restore) must not leave stale
        // owners that a later `remove_instance` can no longer see (#3123).
        if let Some(previous) = self.instances.get(&key) {
            for agent_instance_key in previous.agent_instances.keys() {
                if self.agent_instance_owners.get(agent_instance_key) == Some(&key) {
                    self.agent_instance_owners.remove(agent_instance_key);
                }
            }
        }
        for agent_instance_key in instance.agent_instances.keys() {
            self.agent_instance_owners.insert(*agent_instance_key, key);
        }
        if let Some(previous) = self.instances.insert(key, instance) {
            // An overwrite that re-parented the instance (never expected, but
            // keep the index exact rather than leak the old link).
            let new_parent = self.instances[&key].parent_process_instance_key;
            if previous.parent_process_instance_key != new_parent {
                if let Some(old) = previous.parent_process_instance_key {
                    self.unlink_child(old, key);
                }
            }
        }
    }

    /// Removes every instance in `victims` and every instance-scoped entity it
    /// owns — jobs (via the `jobs_by_instance` reverse index, deindexed),
    /// user tasks, incidents, timers and message / signal / conditional
    /// subscriptions — from state. The apply step of
    /// `Event::ProcessInstanceHistoryDeleted` (#1948). Keys not resident are
    /// ignored, so re-applying the event is a no-op. The `settled_jobs`
    /// ledger is deliberately kept: it fences duplicate settlements and is
    /// not instance history.
    pub fn purge_instance_tree(&mut self, victims: &BTreeSet<Key>) {
        if victims.is_empty() {
            return;
        }
        for key in victims {
            // `remove_instance` unlinks the victim from its parent, so an entry
            // empties (and is dropped) with its last child; a non-victim child's
            // ancestry edge is never discarded here.
            self.remove_instance(*key);
            if let Some(job_keys) = self.jobs_by_instance.remove(key) {
                for job_key in job_keys {
                    if let Some(job) = self.jobs.remove(&job_key) {
                        self.deindex_job(&job.job_type, job_key, job.priority);
                        self.element_resources.jobs.remove(&(
                            job.element_instance_key,
                            job.instance_key,
                            job_key,
                        ));
                        self.element_resources
                            .live
                            .jobs
                            .remove(&(job.instance_key, job_key));
                        self.element_resources
                            .live
                            .retained_jobs
                            .remove(&(job.instance_key, job_key));
                        self.element_resources
                            .provenance_jobs
                            .remove(&(job.instance_key, job_key));
                        if let JobKind::TaskListener { user_task_key, .. } = &job.kind {
                            self.element_resources
                                .live
                                .canceling_listener_jobs
                                .remove(&(*user_task_key, job_key));
                        }
                    }
                }
            }
        }
        let ix = &mut self.element_resources;
        self.user_tasks.retain(|_, t| {
            let keep = !victims.contains(&t.instance_key);
            if !keep {
                ix.user_tasks.remove(&(t.instance_key, t.key));
                ix.live.user_tasks.remove(&(t.instance_key, t.key));
                for slot in &mut ix.live.cancel_slots {
                    slot.remove(&(t.instance_key, t.key));
                }
                ix.live.canceling_user_tasks.remove(&(
                    t.instance_key,
                    t.element_instance_key,
                    t.key,
                ));
                ix.live
                    .canceling_user_task_keys
                    .remove(&(t.instance_key, t.key));
                if let Some((ik, eik)) = super::element_index::deferred_boundary_chain(t) {
                    ix.live.deferred_boundary_chains.remove(&(ik, eik, t.key));
                    ix.live
                        .deferred_boundary_chains_by_task
                        .remove(&(t.key, ik, eik));
                }
            }
            keep
        });
        self.incidents.retain(|_, i| {
            let keep = !victims.contains(&i.instance_key);
            if !keep {
                ix.live.incidents.remove(&(i.instance_key, i.key));
            }
            keep
        });
        self.timers.retain(|_, t| {
            let keep = !victims.contains(&t.instance_key);
            if !keep {
                ix.timers
                    .remove(&(t.element_instance_key, t.instance_key, t.key));
                ix.live.timers.remove(&(t.instance_key, t.key));
            }
            keep
        });
        let timers = &self.timers;
        self.armed_timers_by_due
            .retain(|(_, key)| timers.contains_key(key));
        self.message_subscriptions.retain(|_, s| {
            let keep = !victims.contains(&s.instance_key);
            if !keep {
                ix.message_subscriptions
                    .remove(&(s.element_instance_key, s.instance_key, s.key));
                ix.live
                    .message_subscriptions
                    .remove(&(s.instance_key, s.key));
            }
            keep
        });
        self.signal_subscriptions.retain(|_, s| {
            let keep = !victims.contains(&s.instance_key);
            if !keep {
                ix.signal_subscriptions
                    .remove(&(s.element_instance_key, s.instance_key, s.key));
                ix.live
                    .signal_subscriptions
                    .remove(&(s.instance_key, s.key));
            }
            keep
        });
        self.conditional_subscriptions.retain(|_, s| {
            let keep = !victims.contains(&s.instance_key);
            if !keep {
                ix.conditional_subscriptions.remove(&(
                    s.element_instance_key,
                    s.instance_key,
                    s.key,
                ));
                ix.live
                    .conditional_subscriptions
                    .remove(&(s.instance_key, s.key));
            }
            keep
        });
    }

    /// `root` plus every call-activity descendant reachable through
    /// [`State::children_by_parent`], transitively. Residency is replica-local,
    /// so the result must only drive local state effects, never an event.
    pub fn resident_instance_tree(&self, root: Key) -> BTreeSet<Key> {
        let mut tree = BTreeSet::new();
        let mut stack = vec![root];
        while let Some(k) = stack.pop() {
            if tree.insert(k) {
                if let Some(children) = self.children_by_parent.get(&k) {
                    stack.extend(children.iter().copied());
                }
            }
        }
        tree
    }

    /// Removes a process instance, unlinking it from its parent's entry in
    /// [`State::children_by_parent`]. Its own entry as a parent is kept: its
    /// children may stay resident (e.g. the parent alone was spilled to cold
    /// storage and will be rehydrated), and each child unlinks itself when it is
    /// removed, so an entry empties (and is dropped) with its last child.
    pub fn remove_instance(&mut self, key: Key) -> Option<ProcessInstance> {
        let instance = self.instances.remove(&key)?;
        for agent_instance_key in instance.agent_instances.keys() {
            if self.agent_instance_owners.get(agent_instance_key) == Some(&key) {
                self.agent_instance_owners.remove(agent_instance_key);
            }
        }
        if let Some(parent) = instance.parent_process_instance_key {
            self.unlink_child(parent, key);
        }
        Some(instance)
    }

    pub(crate) fn unlink_child(&mut self, parent: Key, child: Key) {
        if let Some(children) = self.children_by_parent.get_mut(&parent) {
            children.remove(&child);
            if children.is_empty() {
                self.children_by_parent.remove(&parent);
            }
        }
    }

    /// Records a retained call release (#2118), keeping
    /// [`State::pending_call_releases_by_parent`] in step.
    pub fn insert_pending_call_release(&mut self, call_eik: Key, release: PendingCallRelease) {
        self.remove_pending_call_release(call_eik);
        self.pending_call_releases_by_parent
            .entry(release.parent_instance_key)
            .or_default()
            .insert(call_eik);
        self.pending_call_releases_by_child
            .insert(release.child_instance_key, call_eik);
        self.pending_call_releases.insert(call_eik, release);
    }

    /// Drops the retained call release of `call_eik` (#2118), keeping
    /// [`State::pending_call_releases_by_parent`] in step.
    pub fn remove_pending_call_release(&mut self, call_eik: Key) -> Option<PendingCallRelease> {
        let release = self.pending_call_releases.remove(&call_eik)?;
        if self
            .pending_call_releases_by_child
            .get(&release.child_instance_key)
            == Some(&call_eik)
        {
            self.pending_call_releases_by_child
                .remove(&release.child_instance_key);
        }
        if let Some(eiks) = self
            .pending_call_releases_by_parent
            .get_mut(&release.parent_instance_key)
        {
            eiks.remove(&call_eik);
            if eiks.is_empty() {
                self.pending_call_releases_by_parent
                    .remove(&release.parent_instance_key);
            }
        }
        Some(release)
    }

    /// Drops every retained call release owed to `parent` (#2118) in
    /// `O(its releases)` through [`State::pending_call_releases_by_parent`].
    /// Returns how many release records it visited (all of them its own).
    pub fn remove_pending_call_releases_of_parent(&mut self, parent: Key) -> usize {
        let mut visited = 0;
        if let Some(eiks) = self.pending_call_releases_by_parent.remove(&parent) {
            for eik in eiks {
                visited += 1;
                if let Some(release) = self.pending_call_releases.remove(&eik) {
                    if self
                        .pending_call_releases_by_child
                        .get(&release.child_instance_key)
                        == Some(&eik)
                    {
                        self.pending_call_releases_by_child
                            .remove(&release.child_instance_key);
                    }
                }
            }
        }
        visited
    }

    /// Drops the retained call release holding `child`'s output (#2118): a
    /// cancelled child must never release its parent's call activity.
    pub fn remove_pending_call_release_of_child(
        &mut self,
        child: Key,
    ) -> Option<PendingCallRelease> {
        let call_eik = *self.pending_call_releases_by_child.get(&child)?;
        self.remove_pending_call_release(call_eik)
    }

    /// Whether `parent` has any retained, unconsumed call release (#2118).
    pub fn has_pending_call_release_for_parent(&self, parent: Key) -> bool {
        self.pending_call_releases_by_parent.contains_key(&parent)
    }

    /// Re-derives [`State::pending_call_releases_by_parent`] from
    /// `pending_call_releases`. The index is serde-skipped, so a restored
    /// snapshot carries it empty.
    pub fn rebuild_pending_call_release_index(&mut self) {
        self.pending_call_releases_by_parent.clear();
        self.pending_call_releases_by_child.clear();
        for (eik, release) in &self.pending_call_releases {
            self.pending_call_releases_by_child
                .insert(release.child_instance_key, *eik);
            self.pending_call_releases_by_parent
                .entry(release.parent_instance_key)
                .or_default()
                .insert(*eik);
        }
    }

    /// Re-derives [`State::children_by_parent`] from `instances` in one pass.
    /// The index is serde-skipped, so a restored snapshot carries it empty.
    /// Also re-derives [`State::agent_instance_owners`] (#3123), the other
    /// serde-skipped index over `instances`.
    pub fn rebuild_children_index(&mut self) {
        self.children_by_parent.clear();
        self.agent_instance_owners.clear();
        for instance in self.instances.values() {
            for agent_instance_key in instance.agent_instances.keys() {
                self.agent_instance_owners
                    .insert(*agent_instance_key, instance.key);
            }
        }
        for instance in self.instances.values() {
            if let Some(parent) = instance.parent_process_instance_key {
                self.children_by_parent
                    .entry(parent)
                    .or_default()
                    .insert(instance.key);
            }
        }
    }

    /// Buffers `message`, keeping [`State::buffered_message_ids`] in step.
    pub fn insert_buffered_message(&mut self, message: BufferedMessage) {
        self.remove_buffered_message(message.key);
        if let Some(id) = &message.message_id {
            self.buffered_message_ids.insert(
                (
                    message.message_name.clone(),
                    message.correlation_key.clone(),
                    id.clone(),
                ),
                message.key,
            );
        }
        self.buffered_by_correlation
            .entry((
                message.message_name.clone(),
                message.correlation_key.clone(),
            ))
            .or_default()
            .insert((message.seq, message.key));
        self.buffered_by_deadline
            .insert((message.deadline, message.key));
        self.buffered_messages.insert(message.key, message);
    }

    /// Removes a buffered message, keeping [`State::buffered_message_ids`] in step.
    pub fn remove_buffered_message(&mut self, key: Key) -> Option<BufferedMessage> {
        let removed = self.buffered_messages.remove(&key)?;
        self.unindex_buffered_message(&removed);
        Some(removed)
    }

    /// Drops `message`'s index entry only if it still points at `message`
    /// (a newer message may have reused the id after this one expired).
    fn unindex_buffered_message(&mut self, message: &BufferedMessage) {
        self.buffered_by_deadline
            .remove(&(message.deadline, message.key));
        let ck = (
            message.message_name.clone(),
            message.correlation_key.clone(),
        );
        if let Some(set) = self.buffered_by_correlation.get_mut(&ck) {
            set.remove(&(message.seq, message.key));
            if set.is_empty() {
                self.buffered_by_correlation.remove(&ck);
            }
        }
        if let Some(id) = &message.message_id {
            let k = (
                message.message_name.clone(),
                message.correlation_key.clone(),
                id.clone(),
            );
            if self.buffered_message_ids.get(&k) == Some(&message.key) {
                self.buffered_message_ids.remove(&k);
            }
        }
    }

    /// Whether partition 0 already delivered the publication `message_key`
    /// and its record is still live at `now` (#1943).
    /// The deadline of a partition-0 delivery record still live at `now`.
    pub fn message_delivery_deadline(&self, message_key: Key, now: u64) -> Option<u64> {
        self.delivered_messages
            .get(&message_key)
            .copied()
            .filter(|deadline| *deadline > now)
    }

    pub fn message_delivery_recorded(&self, message_key: Key, now: u64) -> bool {
        self.message_delivery_deadline(message_key, now).is_some()
    }

    /// The buffered message with this `messageId` for `name` + `correlation_key`
    /// that is still live at `now`, via the index (no buffer scan).
    pub fn live_buffered_message_by_id(
        &self,
        name: &str,
        correlation_key: &str,
        message_id: &str,
        now: u64,
    ) -> Option<&BufferedMessage> {
        let k = (
            name.to_string(),
            correlation_key.to_string(),
            message_id.to_string(),
        );
        self.buffered_message_ids
            .get(&k)
            .and_then(|key| self.buffered_messages.get(key))
            .filter(|m| m.is_live_at(now))
    }

    /// Re-derives [`State::buffered_message_ids`] from `buffered_messages`
    /// (the index is serde-skipped, so a restored snapshot carries it empty).
    /// When several entries share an id, the newest (highest `seq`) wins —
    /// the only one that can still be live.
    pub fn rebuild_buffered_message_id_index(&mut self) {
        self.buffered_message_ids.clear();
        self.buffered_by_correlation.clear();
        self.buffered_by_deadline = self
            .buffered_messages
            .values()
            .map(|m| (m.deadline, m.key))
            .collect();
        for m in self.buffered_messages.values() {
            self.buffered_by_correlation
                .entry((m.message_name.clone(), m.correlation_key.clone()))
                .or_default()
                .insert((m.seq, m.key));
        }
        let mut by_seq: Vec<&BufferedMessage> = self.buffered_messages.values().collect();
        by_seq.sort_by_key(|m| m.seq);
        for m in by_seq {
            if let Some(id) = &m.message_id {
                self.buffered_message_ids.insert(
                    (
                        m.message_name.clone(),
                        m.correlation_key.clone(),
                        id.clone(),
                    ),
                    m.key,
                );
            }
        }
    }

    /// Test-build invariant (#1874): every [`State::buffered_message_ids`]
    /// entry points at a buffered message carrying that exact
    /// `(name, correlation key, messageId)` and is the newest (highest `seq`)
    /// such message, and a triple held by exactly one buffered message is
    /// indexed. A write that bypassed [`State::insert_buffered_message`] /
    /// [`State::remove_buffered_message`] fails every engine test. (An older,
    /// necessarily expired duplicate may be left unindexed once its newer
    /// twin is removed: it can never make a publish a duplicate.)
    #[cfg(test)]
    pub(crate) fn assert_buffered_message_id_index_consistent(&self) {
        let mut by_triple: BTreeMap<(String, String, String), Vec<&BufferedMessage>> =
            BTreeMap::new();
        for m in self.buffered_messages.values() {
            if let Some(id) = &m.message_id {
                by_triple
                    .entry((
                        m.message_name.clone(),
                        m.correlation_key.clone(),
                        id.clone(),
                    ))
                    .or_default()
                    .push(m);
            }
        }
        for (triple, key) in &self.buffered_message_ids {
            let group = by_triple
                .get(triple)
                .unwrap_or_else(|| panic!("index entry {triple:?} has no buffered message"));
            let newest = group.iter().max_by_key(|m| m.seq).map(|m| m.key);
            assert_eq!(
                newest,
                Some(*key),
                "index entry {triple:?} is not the newest"
            );
        }
        let mut by_correlation: SharedMap<(String, String), SharedSet<(u64, Key)>> =
            SharedMap::new();
        for m in self.buffered_messages.values() {
            by_correlation
                .entry((m.message_name.clone(), m.correlation_key.clone()))
                .or_default()
                .insert((m.seq, m.key));
        }
        assert_eq!(
            self.buffered_by_correlation, by_correlation,
            "buffered (name, correlation key) index drifted from the buffer"
        );
        let by_deadline: SharedSet<(u64, Key)> = self
            .buffered_messages
            .values()
            .map(|m| (m.deadline, m.key))
            .collect();
        assert_eq!(
            self.buffered_by_deadline, by_deadline,
            "buffered expiry index (#2204) drifted from the buffer"
        );
        let (starts_by_deadline, start_deadlines) = self.derive_deferred_start_indexes();
        assert_eq!(
            self.deferred_starts_by_deadline, starts_by_deadline,
            "deferred-start expiry index (#2204) drifted from the queues"
        );
        assert_eq!(
            self.deferred_start_deadlines, start_deadlines,
            "deferred-start deadline map (#2204) drifted from the queues"
        );
        for (triple, group) in &by_triple {
            if group.len() == 1 {
                assert!(
                    self.buffered_message_ids.contains_key(triple),
                    "buffered message {triple:?} missing from the messageId index"
                );
            }
        }
    }

    /// Test-build invariant (#1827): every resident instance with a parent is
    /// listed under that parent in [`State::children_by_parent`]. A missing
    /// link would let a cancelled parent orphan its child, so any write to
    /// `instances` that bypasses [`State::insert_instance`] fails here.
    #[cfg(test)]
    pub(crate) fn assert_children_index_covers_instances(&self) {
        for instance in self.instances.values() {
            if let Some(parent) = instance.parent_process_instance_key {
                assert!(
                    self.children_by_parent
                        .get(&parent)
                        .is_some_and(|c| c.contains(&instance.key)),
                    "children_by_parent misses child {} of parent {parent}: an \
                     `instances` write bypassed State::insert_instance",
                    instance.key
                );
            }
        }
    }

    /// The executable definition an instance runs against — resolved through the
    /// instance's pinned `process_definition_key` so it is always the version the
    /// instance was created on, even after a newer version is redeployed (Zeebe
    /// parity). Falls back to the latest-by-id index for instances (or snapshots)
    /// created before version pinning, whose `process_definition_key` is `0`.
    /// The source definition key a migration logs for `instance` (#3391):
    /// the pinned key whenever it is nonzero — even when that definition was
    /// deleted, so a later version is never logged as the source — and the
    /// latest deployment by process id only for a legacy unpinned instance.
    pub fn migration_source_key(&self, instance: &ProcessInstance) -> Key {
        if instance.process_definition_key != 0 {
            return instance.process_definition_key;
        }
        self.processes
            .get(&instance.process_id)
            .map_or(0, |d| d.key)
    }

    pub fn definition_for(&self, instance: &ProcessInstance) -> Option<&DeployedProcess> {
        if instance.process_definition_key != 0 {
            if let Some(deployed) = self.process_versions.get(&instance.process_definition_key) {
                return Some(deployed);
            }
        }
        self.processes.get(&instance.process_id)
    }

    /// The exact deployed definition identified by its process-definition
    /// `key`, if retained. Checks the full version-retention map first, then
    /// falls back to the latest-by-id index for engines restored from
    /// pre-retention snapshots — where `process_versions` deserializes empty
    /// (`serde(default)`) but `processes` still holds the latest deployed
    /// definition (including its key). Without the fallback, a valid by-key
    /// create would spuriously 400 after an upgrade until a redeploy
    /// repopulated `process_versions`.
    pub fn process_by_key(&self, key: Key) -> Option<&DeployedProcess> {
        if let Some(deployed) = self.process_versions.get(&key) {
            return Some(deployed);
        }
        self.processes.values().find(|d| d.key == key)
    }

    /// The current suspension revision of a definition version (`0` = none).
    pub fn definition_suspension_revision(&self, key: Key) -> u64 {
        self.process_definition_suspension_revisions
            .get(&key)
            .copied()
            .unwrap_or(0)
    }

    /// The deployment-seed records of every version's suspension state
    /// (#2177, #2186): one `ProcessDefinitionSuspensionChanged` per version
    /// that carries state, stamped with its stored revision so applying it
    /// never overrides a newer transition the receiver holds. The single
    /// derivation the server's deployment seed and the replica tests use.
    pub fn definition_suspension_seed(&self) -> Vec<crate::event::Event> {
        let mut keys: Vec<Key> = self
            .process_definition_suspension_revisions
            .keys()
            .chain(self.suspended_process_definitions.iter())
            .copied()
            .collect();
        keys.sort_unstable();
        keys.dedup();
        keys.into_iter()
            .filter(|key| {
                crate::engine::definition_suspension::seed_carries_suspension(
                    self.process_definition_suspension_revisions
                        .contains_key(key),
                    self.suspended_process_definitions.contains(key),
                )
            })
            .map(
                |key| crate::event::Event::ProcessDefinitionSuspensionChanged {
                    process_definition_key: key,
                    suspended: self.suspended_process_definitions.contains(&key),
                    revision: self.definition_suspension_revision(key),
                },
            )
            .collect()
    }

    /// Classifies `key` against the deployed resource versions (#1954): the
    /// kind of deployed resource it names, or `None`. A decision key is not a
    /// deletable resource (Camunda deletes the whole DRG by its key).
    pub fn deployed_resource_kind(
        &self,
        key: Key,
    ) -> Option<crate::engine::resource_deletion::DeletedResourceKind> {
        if self.process_by_key(key).is_some() {
            Some(crate::engine::resource_deletion::DeletedResourceKind::Process)
        } else if self.decision_requirements_versions.contains_key(&key)
            || self.decision_requirements.values().any(|d| d.key == key)
        {
            Some(crate::engine::resource_deletion::DeletedResourceKind::DecisionRequirements)
        } else if self.form_versions.contains_key(&key) || self.forms.values().any(|f| f.key == key)
        {
            Some(crate::engine::resource_deletion::DeletedResourceKind::Form)
        } else if self.resource_versions.contains_key(&key)
            || self.resources.values().any(|r| r.key == key)
        {
            Some(crate::engine::resource_deletion::DeletedResourceKind::Resource)
        } else {
            None
        }
    }

    /// Whether a new instance of the definition `key` is refused here because
    /// a deletion fence is held on it (#2279) or its deletion is draining
    /// (#3209). The single gather for the `creation_fenced` kernel.
    pub fn creation_blocked_by_deletion(&self, key: &Key) -> bool {
        crate::engine::resource_deletion::creation_fenced(
            self.deletion_fenced_resources.contains(key),
            self.draining_resource_deletions.contains_key(key),
        )
    }

    /// The kind of the deletion this partition has decided or applied for
    /// `key` (#3209): its tombstone, else its draining record. `None` when
    /// no deletion of `key` was decided here.
    pub fn decided_deletion_kind(
        &self,
        key: &Key,
    ) -> Option<crate::engine::resource_deletion::DeletedResourceKind> {
        match self.deleted_resources.get(key) {
            Some(kind) => Some(*kind),
            None => self.draining_resource_deletions.get(key).map(|d| d.kind),
        }
    }

    /// The attempt of the deletion fence held on `key` (#2447): `None` when
    /// no fence is held, `Some(0)` for a legacy, attempt-less fence.
    pub fn deletion_fence_held_attempt(&self, key: Key) -> Option<u64> {
        if self.deletion_fenced_resources.contains(&key) {
            Some(self.deletion_fence_attempt.get(&key).copied().unwrap_or(0))
        } else {
            None
        }
    }

    /// The highest deletion attempt released on `key` here (#2447), `0` when
    /// none was.
    /// #2447: the outbox entry the deployment partition still owes `target`
    /// for `key`, if any.
    pub fn deletion_release_owed(
        &self,
        key: Key,
        target: u64,
    ) -> Option<crate::engine::resource_deletion::ReleaseOutboxEntry> {
        self.deletion_release_outbox
            .get(&key)
            .and_then(|m| m.get(&target))
            .copied()
    }

    pub fn deletion_fence_released_attempt(&self, key: Key) -> u64 {
        self.deletion_fence_released.get(&key).copied().unwrap_or(0)
    }

    /// The number of resident live (active, suspended or terminating)
    /// instances that may be executing process-definition version `key`
    /// (#1954). A legacy instance created before definition-key pinning
    /// (`process_definition_key == 0`) resolves its definition by process id
    /// ([`Self::definition_for`]), so its exact version is unknown: it counts
    /// against EVERY version of its process id (fail closed), never against
    /// none.
    pub fn live_instances_of_definition(&self, key: Key) -> usize {
        let process_id = self.process_by_key(key).map(|d| d.definition.id.as_str());
        self.instances
            .values()
            .filter(|i| {
                i.state.blocks_resource_deletion()
                    && (i.process_definition_key == key
                        || (i.process_definition_key == 0
                            && process_id == Some(i.process_id.as_str())))
            })
            .count()
    }

    /// The single deferred-history-cleanup decision for `resource_key` at
    /// this log position (#3273): gathers the deferral, the tombstone and
    /// whether a deletion copy (another partition's finalize) is still owed
    /// in the release outbox, and asks the pure kernel.
    pub fn deferred_history_cleanup_step(
        &self,
        resource_key: Key,
    ) -> crate::engine::resource_deletion::DeferredCleanupStep {
        let copy_owed = self
            .deletion_release_outbox
            .get(&resource_key)
            .is_some_and(|targets| targets.values().any(|e| e.tombstone));
        crate::engine::resource_deletion::deferred_cleanup_step(
            self.deferred_history_cleanups.contains(&resource_key),
            self.deleted_resources.contains_key(&resource_key),
            copy_owed,
        )
    }

    /// The deferred history cleanups whose drain has finalized on every
    /// partition (#3273): the host schedules each one's history batch, then
    /// completes it with `Command::CompleteDeferredHistoryCleanup`.
    pub fn deferred_history_cleanups_ready(&self) -> Vec<Key> {
        self.deferred_history_cleanups
            .iter()
            .copied()
            .filter(|k| {
                self.deferred_history_cleanup_step(*k)
                    == crate::engine::resource_deletion::DeferredCleanupStep::Complete
            })
            .collect()
    }

    /// Whether the history cleanup of `resource_key` is deferred (#3273).
    pub fn has_deferred_history_cleanup(&self, resource_key: Key) -> bool {
        self.deferred_history_cleanups.contains(&resource_key)
    }

    /// The `operationReference` of the deletion request that deferred the
    /// history cleanup of `resource_key` (#3480), if it carried one.
    pub fn deferred_history_cleanup_reference(&self, resource_key: Key) -> Option<i64> {
        self.deferred_history_cleanup_references
            .get(&resource_key)
            .copied()
    }

    /// Whether the deletion of `resource_key` recorded a durable
    /// `deleteHistory` cleanup intent (#2280).
    pub fn has_history_cleanup_intent(&self, resource_key: Key) -> bool {
        self.history_cleanup_intents.contains(&resource_key)
    }

    /// The tombstoned kind of `resource_key` when its deletion recorded a
    /// durable `deleteHistory` cleanup intent (#2280, #2306), so a retry
    /// re-drives the cleanup for the kind that was actually deleted.
    pub fn history_cleanup_intent_kind(
        &self,
        resource_key: Key,
    ) -> Option<crate::engine::resource_deletion::DeletedResourceKind> {
        if !self.history_cleanup_intents.contains(&resource_key) {
            return None;
        }
        self.deleted_resources.get(&resource_key).copied()
    }

    /// The deployment-seed records of every deleted resource (#1954): one
    /// `ResourceDeleted` per tombstone, so a seeded replica that already holds
    /// a deleted version drops it, and never re-installs it from the seed's
    /// own deploy records (which no longer carry it). Empty when nothing was
    /// ever deleted, which keeps such a seed decodable by old-binary peers.
    /// Each record carries its durable `deleteHistory` intent (#2280).
    pub fn resource_deletion_seed(&self) -> Vec<crate::event::Event> {
        self.deleted_resources
            .iter()
            .map(|(key, kind)| crate::event::Event::ResourceDeleted {
                resource_key: *key,
                kind: *kind,
                delete_history: self.history_cleanup_intents.contains(key),
            })
            .collect()
    }

    /// The highest deployed version of `process_id` that is NOT suspended
    /// (Camunda 8.11 definition suspension, #2177): what an unpinned (by-id,
    /// latest) creation — `CreateInstance` without key/version, a call activity
    /// — resolves to. Falls back to the latest-by-id index for engines restored
    /// from pre-retention snapshots (empty `process_versions`).
    pub fn latest_active_process(&self, process_id: &str) -> Option<&DeployedProcess> {
        let active = |d: &&DeployedProcess| !self.suspended_process_definitions.contains(&d.key);
        // Fast path: the latest-by-id entry is the answer whenever it is not
        // suspended, so ordinary creation stays an indexed lookup. Only a
        // suspended latest pays for the scan over historical versions.
        let latest = self.processes.get(process_id);
        if let Some(deployed) = latest.filter(active) {
            return Some(deployed);
        }
        if let Some(deployed) = self
            .process_versions
            .values()
            .filter(|d| d.definition.id == process_id)
            .filter(active)
            .max_by_key(|d| d.version)
        {
            return Some(deployed);
        }
        self.processes.get(process_id).filter(active)
    }

    /// The exact deployed version of `process_id` with version number `version`,
    /// if one is retained. Used to resolve an explicit by-id + version create
    /// request to a concrete definition. Checks the full version-retention map
    /// first, then falls back to the latest-by-id index for engines restored
    /// from pre-retention snapshots (empty `process_versions`), where only the
    /// latest version per id — the only version legacy snapshots can preserve —
    /// is still available in `processes`.
    pub fn process_version(&self, process_id: &str, version: i32) -> Option<&DeployedProcess> {
        if let Some(deployed) = self
            .process_versions
            .values()
            .find(|d| d.definition.id == process_id && d.version == version)
        {
            return Some(deployed);
        }
        self.processes
            .get(process_id)
            .filter(|d| d.version == version)
    }

    /// The exact deployed DRG identified by its unique `key`, if retained.
    /// Checks the version-retention map first, then falls back to the
    /// latest-by-id index for engines restored from pre-retention snapshots
    /// (where `decision_requirements_versions` deserializes empty).
    pub fn drg_by_key(&self, key: Key) -> Option<&DeployedDrg> {
        if let Some(deployed) = self.decision_requirements_versions.get(&key) {
            return Some(deployed);
        }
        self.decision_requirements.values().find(|d| d.key == key)
    }

    /// The exact deployed version of DRG `drg_id` with version number `version`,
    /// if retained. Falls back to the latest-by-id index for pre-retention
    /// snapshots (only the latest version is available there).
    pub fn drg_version(&self, drg_id: &str, version: i32) -> Option<&DeployedDrg> {
        if let Some(deployed) = self
            .decision_requirements_versions
            .values()
            .find(|d| d.drg.id == drg_id && d.version == version)
        {
            return Some(deployed);
        }
        self.decision_requirements
            .get(drg_id)
            .filter(|d| d.version == version)
    }

    /// The exact deployed decision identified by its unique `key`, if retained.
    /// Checks the version-retention map first, then falls back to the
    /// latest-by-id index for pre-retention snapshots.
    pub fn decision_by_key(&self, key: Key) -> Option<&DeployedDecision> {
        if let Some(deployed) = self.decision_versions.get(&key) {
            return Some(deployed);
        }
        self.decisions.values().find(|d| d.key == key)
    }

    /// The decision `decision_id` exactly as deployed in the DRG version
    /// `decision_requirements_key` — how each decision evaluated within one
    /// DRG is identified (Zeebe resolves an evaluated decision's key and version
    /// from the evaluated DRG, not from the latest version of its id). Falls
    /// back to the latest-by-id index for pre-retention snapshots.
    pub fn decision_in_drg(
        &self,
        decision_requirements_key: Key,
        decision_id: &str,
    ) -> Option<&DeployedDecision> {
        let in_drg = |d: &&DeployedDecision| {
            d.decision_requirements_key == decision_requirements_key && d.decision_id == decision_id
        };
        self.decision_versions
            .values()
            .find(in_drg)
            .or_else(|| self.decisions.get(decision_id).filter(in_drg))
    }

    /// The exact deployed version of decision `decision_id` with version number
    /// `version`, if retained. Falls back to the latest-by-id index for
    /// pre-retention snapshots.
    pub fn decision_version(&self, decision_id: &str, version: i32) -> Option<&DeployedDecision> {
        if let Some(deployed) = self
            .decision_versions
            .values()
            .find(|d| d.decision_id == decision_id && d.version == version)
        {
            return Some(deployed);
        }
        self.decisions
            .get(decision_id)
            .filter(|d| d.version == version)
    }

    /// The exact deployed form identified by its unique `key`, if retained.
    /// Checks the version-retention map first, then falls back to the
    /// latest-by-id index for pre-retention snapshots.
    pub fn form_by_key(&self, key: Key) -> Option<&DeployedForm> {
        if let Some(deployed) = self.form_versions.get(&key) {
            return Some(deployed);
        }
        self.forms.values().find(|f| f.key == key)
    }

    /// The exact deployed version of form `form_id` with version number
    /// `version`, if retained. Falls back to the latest-by-id index for
    /// pre-retention snapshots.
    pub fn form_version(&self, form_id: &str, version: i32) -> Option<&DeployedForm> {
        if let Some(deployed) = self
            .form_versions
            .values()
            .find(|f| f.form_id == form_id && f.version == version)
        {
            return Some(deployed);
        }
        self.forms.get(form_id).filter(|f| f.version == version)
    }

    /// The exact deployed generic resource identified by its unique `key`, if
    /// retained. Checks the version-retention map first, then falls back to the
    /// latest-by-id index for pre-retention snapshots.
    pub fn resource_by_key(&self, key: Key) -> Option<&DeployedResource> {
        if let Some(deployed) = self.resource_versions.get(&key) {
            return Some(deployed);
        }
        self.resources.values().find(|r| r.key == key)
    }

    /// The exact deployed version of resource `resource_id` with version number
    /// `version`, if retained. Falls back to the latest-by-id index for
    /// pre-retention snapshots.
    pub fn resource_version(&self, resource_id: &str, version: i32) -> Option<&DeployedResource> {
        if let Some(deployed) = self
            .resource_versions
            .values()
            .find(|r| r.resource_id == resource_id && r.version == version)
        {
            return Some(deployed);
        }
        self.resources
            .get(resource_id)
            .filter(|r| r.version == version)
    }

    /// Count of jobs that represent *live* runnable congestion — `Created`
    /// (waiting for a worker, in the activatable index) plus `Activated`
    /// (leased, in-flight at a worker, in the activated index). Terminal jobs
    /// (`Completed`/`Failed`/`Errored`) are deliberately excluded: they are
    /// deindexed from both sets the instant they settle (see
    /// [`resync_job_index`]) but linger in `jobs` until their owning instance is
    /// evicted by the exporter. Counting `jobs.len()` instead would fold those
    /// dead, un-evicted terminal jobs into the backpressure reading, so an
    /// exporter that falls behind (or is stalled by a locked read-model store)
    /// silently inflates the admission/governor congestion signal and sheds
    /// legitimate new work — a self-inflicted throughput collapse that never
    /// clears, since the leaked terminal jobs are never re-exported. The two
    /// indices are disjoint and kept in lockstep with `jobs`, so their combined
    /// size is the exact live backlog at `O(#job_types)`.
    pub fn live_job_count(&self) -> usize {
        // Deferred (`retryBackOff`, #933) jobs are `Created` and live: they sit
        // in `deferred_jobs` instead of `activatable_jobs`, never in both.
        self.activated_jobs.len()
            + self.deferred_jobs.len()
            + self
                .activatable_jobs
                .values()
                .map(|set| set.len())
                .sum::<usize>()
    }

    /// Waiting (activatable) job counts per job type at logical instant `now`:
    /// the ready index plus every deferred (`retryBackOff`, #933) job whose
    /// deadline has been reached. Each job is counted once (a job is in exactly
    /// one of the two indices). The single canonical waiting-count derivation
    /// for monitors, so the deferred index can never be silently omitted.
    pub fn waiting_job_counts(&self, now: u64) -> BTreeMap<String, u64> {
        let mut counts: BTreeMap<String, u64> = self
            .activatable_jobs
            .iter()
            .filter(|(_, set)| !set.is_empty())
            .map(|(job_type, set)| (job_type.clone(), set.len() as u64))
            .collect();
        for &(until, key) in &self.deferred_jobs {
            if until > now {
                break;
            }
            if let Some(job) = self.jobs.get(&key) {
                *counts.entry(job.job_type.clone()).or_insert(0) += 1;
            }
        }
        counts
    }

    /// Removes `key` from all three job indices (the activatable set under
    /// `job_type`, the deferred set, and the activated set), pruning an emptied
    /// per-type set. Used when a job is dropped from `jobs` entirely (eviction),
    /// where [`resync_job_index`] cannot run because the job is already gone.
    /// `priority` is the dropped job's priority, needed to locate its ordering
    /// slot.
    pub fn deindex_job(&mut self, job_type: &str, key: Key, priority: i32) {
        if let Some(set) = self.activatable_jobs.get_mut(job_type) {
            set.remove(&activation_order(priority, key));
            if set.is_empty() {
                self.activatable_jobs.remove(job_type);
            }
        }
        // The job is gone from `jobs`, so its exact deferred slot may be
        // unknown (a prior transition could have cleared the deadline); remove
        // by key to be safe.
        remove_deferred_job(self, key);
        self.activated_jobs.remove(&key);
    }
}

/// Reconstructs the element instances a legacy snapshot leaves ACTIVATING with
/// their `ElementActivated` still owed (#1429). The `activating` set is
/// `serde(default)`, so a snapshot written before it existed deserializes it
/// empty — but such a snapshot can still carry a token parked in ACTIVATING on
/// an activation-time incident (a split gateway's routing failure, an input /
/// job-property expression failure before `ElementActivated`). That owed state
/// survives only implicitly, as the incident's [`IoMappingRedrive::ActivationPending`]
/// / [`IoMappingRedrive::ActivationBodyPending`] tag. Without reconstruction the
/// resolved re-drive defers the marker to the start-listener drain, which sees
/// no pending key and completes the element without ever emitting it. Idempotent:
/// keys already in the set are re-inserted, and a resolved incident contributes
/// nothing.
pub(crate) fn reconstruct_owed_activations<'a>(
    instance: &mut ProcessInstance,
    incidents: impl IntoIterator<Item = &'a Incident>,
) {
    for incident in incidents {
        if incident.instance_key == instance.key {
            if let Some(element_key) = incident.owed_activation() {
                instance.activating.insert(element_key);
            }
        }
    }
}

/// Re-inserts a lifted-out [`InstanceSnapshot`] into `state`: the instance and
/// every owned entity, rebuilding the derived job indices. The single canonical
/// implementation behind both live cold rehydration
/// ([`Engine::rehydrate_instance`](crate::Engine::rehydrate_instance)) and the
/// host's folding of cold instances into a self-contained snapshot, so the two
/// can never drift. Re-inserting keys that already exist overwrites them.
pub fn restore_instance_snapshot(state: &mut State, snapshot: InstanceSnapshot) {
    let InstanceSnapshot {
        mut instance,
        jobs,
        timers,
        message_subscriptions,
        signal_subscriptions,
        conditional_subscriptions,
        user_tasks,
        incidents,
    } = snapshot;
    reconstruct_owed_activations(&mut instance, &incidents);
    instance.resolve_legacy_join_scopes();
    let key = instance.key;
    state.insert_instance(instance);
    for job in jobs {
        let job_key = job.key;
        state
            .jobs_by_instance
            .entry(key)
            .or_default()
            .insert(job_key);
        state.put_job(job);
        resync_job_index(state, job_key);
    }
    for timer in timers {
        if let Some(old) = state.timers.get(&timer.key).cloned() {
            state.deindex_timer(&old);
        }
        state.index_timer(&timer);
        state.put_timer(timer);
    }
    for sub in message_subscriptions {
        state.put_message_subscription(sub);
    }
    for sub in signal_subscriptions {
        state.put_signal_subscription(sub);
    }
    for sub in conditional_subscriptions {
        state.put_conditional_subscription(sub);
    }
    for task in user_tasks {
        state.put_user_task(task);
    }
    for incident in incidents {
        state.put_incident(incident);
    }
    reconcile_incident_index(state, key);
}

/// Folds the ACTIVE incident raised while `instance_key` was cold into that
/// instance's `incidents` index (#1574 review). The only incident that can be
/// raised against a non-resident instance is the off-heap-orphan
/// `VariablesLost` quarantine, and it is always recorded in the replicated
/// tombstone [`State::variables_lost_quarantined`] (instance → incident). That
/// map is the O(1) instance-keyed lookup, so restore never scans the
/// partition-wide incident map (which would make bulk snapshot loading
/// quadratic). Restoring the stale cold row alone would leave the incident
/// unindexed and a later termination would resolve it only on peers that held
/// the instance resident — diverging the event log.
fn reconcile_incident_index(state: &mut State, instance_key: Key) {
    let Some(&tombstone) = state.variables_lost_quarantined.get(&instance_key) else {
        return;
    };
    let incident_key = tombstone.incident_key;
    let Some(incident) = state.incidents.get(&incident_key) else {
        return;
    };
    if incident.instance_key != instance_key || incident.state != IncidentState::Active {
        return;
    }
    let owed = incident.owed_activation();
    if let Some(instance) = state.instances.get_mut(&instance_key) {
        if instance.incidents.contains(&incident_key) {
            return;
        }
        instance.incidents.push(incident_key);
        instance.activating.extend(owed);
    }
}

/// Re-syncs the index membership of one job to match its current state.
/// Idempotent: a `Created` job is in the activatable index, an `Activated` job
/// is in the activated index, and anything else (or a missing job) is removed
/// from both. Call after any arm that changes a job's state. Keeping membership
/// a pure function of the job's current state means the indices can never drift
/// from `jobs`.
///
/// `Activated` jobs are deliberately *not* kept in the activatable index: a job
/// whose lock expires is returned to `Created` by [`Event::JobLockExpired`]
/// (driven by the host's periodic tick), which re-adds it here. Excluding locked
/// jobs keeps `activate_jobs`'s walk O(`max_jobs`) instead of O(in-flight
/// backlog) — without it, a large pool of locked jobs (lower keys) is rescanned
/// and skipped on every poll, which degrades into a throughput death spiral once
/// a backlog builds.
pub(crate) fn resync_job_index(state: &mut State, job_key: Key) {
    let Some(job) = state.jobs.get(&job_key) else {
        return;
    };
    let job_type = job.job_type.clone();
    let job_state = job.state;
    let order = activation_order(job.priority, job_key);
    let membership = job_index_membership(job_state, job.retry_backoff_until);
    if membership.activatable {
        state
            .activatable_jobs
            .entry(job_type)
            .or_default()
            .insert(order);
    } else if let Some(set) = state.activatable_jobs.get_mut(&job_type) {
        set.remove(&order);
        if set.is_empty() {
            state.activatable_jobs.remove(&job_type);
        }
    }
    if let Some(until) = membership.deferred_until {
        if let Some(old) = state.deferred_job_deadlines.insert(job_key, until) {
            state.deferred_jobs.remove(&(old, job_key));
        }
        state.deferred_jobs.insert((until, job_key));
    } else {
        remove_deferred_job(state, job_key);
    }
    if membership.activated {
        state.activated_jobs.insert(job_key);
    } else {
        state.activated_jobs.remove(&job_key);
    }
    state.resync_live_job(job_key);
}

/// Which derived job indexes a job belongs to, as a pure function of its state
/// and retry backoff: the single decision [`resync_job_index`] applies, shared
/// with the Kani stand-in model (`state::kani_model`) so the two cannot drift.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct JobIndexMembership {
    /// In `activatable_jobs` (a `Created` job with no pending backoff).
    pub activatable: bool,
    /// In `deferred_jobs` / `deferred_job_deadlines` at this deadline.
    pub deferred_until: Option<u64>,
    /// In `activated_jobs`.
    pub activated: bool,
}

/// See [`JobIndexMembership`]. A `Created` job with a pending backoff is
/// deferred, not activatable: it leaves the hot ready set and is indexed by its
/// eligibility deadline so a poll promotes only the due prefix instead of
/// scanning the delayed prefix.
#[inline]
pub(crate) fn job_index_membership(
    job_state: JobState,
    retry_backoff_until: Option<u64>,
) -> JobIndexMembership {
    let created = job_state == JobState::Created;
    JobIndexMembership {
        activatable: created && retry_backoff_until.is_none(),
        deferred_until: retry_backoff_until.filter(|_| created),
        activated: job_state == JobState::Activated,
    }
}

/// Removes `job_key` from the deferred index whatever its (possibly already
/// cleared) deadline slot. A transition out of deferred (activation, eviction,
/// terminal settle) may clear `retry_backoff_until` before re-syncing, so the
/// exact slot is looked up in the [`State::deferred_job_deadlines`] reverse
/// index — O(log n), never a scan of the deferred backlog.
fn remove_deferred_job(state: &mut State, job_key: Key) {
    if let Some(until) = state.deferred_job_deadlines.remove(&job_key) {
        state.deferred_jobs.remove(&(until, job_key));
    }
}

#[cfg(test)]
mod deferred_index_tests {
    use super::{resync_job_index, JobState, State};

    #[test]
    fn deferred_jobs_are_live_and_waiting_once_due() {
        let state = state_with_deferred_job(7, 1_000);
        let job_type = state.jobs[&7].job_type.clone();
        assert_eq!(state.live_job_count(), 1, "a deferred job is live");
        assert_eq!(
            state.waiting_job_counts(999).get(&job_type),
            None,
            "not waiting before its deadline"
        );
        assert_eq!(
            state.waiting_job_counts(1_000).get(&job_type),
            Some(&1),
            "waiting (counted once) once its deadline is reached"
        );
    }

    fn state_with_deferred_job(key: u64, until: u64) -> State {
        let mut job = super::job_attribution_worker_tests::job_with_worker(None);
        job.key = key;
        job.state = JobState::Created;
        job.retry_backoff_until = Some(until);
        let mut state = State::default();
        state.jobs.insert(key, job);
        resync_job_index(&mut state, key);
        state
    }

    /// Re-deferring a job with a new deadline replaces its slot instead of
    /// leaving a stale `(old, key)` tuple behind (#933 review).
    #[test]
    fn re_deferring_a_job_replaces_its_deadline_slot() {
        let mut state = state_with_deferred_job(7, 1_000);
        for until in [2_000, 500, 9_000] {
            if let Some(job) = state.jobs.get_mut(&7) {
                job.retry_backoff_until = Some(until);
            }
            resync_job_index(&mut state, 7);
            assert_eq!(
                state.deferred_jobs.iter().copied().collect::<Vec<_>>(),
                vec![(until, 7)]
            );
            assert_eq!(state.deferred_job_deadlines.get(&7), Some(&until));
        }
    }

    /// Leaving deferral (even with the deadline already cleared) removes the
    /// exact slot via the reverse index, for every job in a large backlog.
    #[test]
    fn undeferring_removes_the_exact_slot_in_a_large_backlog() {
        let mut state = State::default();
        for key in 1..=2_000u64 {
            let mut job = super::job_attribution_worker_tests::job_with_worker(None);
            job.key = key;
            job.state = JobState::Created;
            job.retry_backoff_until = Some(10_000 - key);
            state.jobs.insert(key, job);
            resync_job_index(&mut state, key);
        }
        assert_eq!(state.deferred_jobs.len(), 2_000);
        for key in 1..=2_000u64 {
            if let Some(job) = state.jobs.get_mut(&key) {
                job.retry_backoff_until = None;
            }
            resync_job_index(&mut state, key);
        }
        assert!(state.deferred_jobs.is_empty());
        assert!(state.deferred_job_deadlines.is_empty());
    }
}

#[cfg(test)]
mod job_attribution_worker_tests {
    use super::{Job, JobKind, JobState};

    pub(super) fn job_with_worker(worker: Option<&str>) -> Job {
        Job {
            key: 1,
            instance_key: 2,
            element_instance_key: 3,
            element_id: "t".to_string(),
            job_type: "review-round".to_string(),
            state: JobState::Activated,
            worker: worker.map(str::to_string),
            deadline: Some(60_000),
            activated_at: Some(1),
            activation_timeout: Some(60_000),
            lease_token: None,
            durable_activation: false,
            activated: true,
            retries: 3,
            priority: 0,
            created_at: 1,
            kind: JobKind::BpmnElement,
            error_message: None,
            error_code: None,
            has_failed_with_retries_left: false,
            retry_backoff_until: None,
            settled_tokens: Vec::new(),
            terminal_end: None,
            secret_provenance: Vec::new(),
        }
    }

    /// #1640: a job's mapping-time secret provenance survives the snapshot
    /// round-trip (paths + names only), and a pre-#1640 job record without
    /// the field decodes to EMPTY provenance (resolve nothing — fail closed).
    #[cfg(feature = "serde")]
    #[test]
    fn secret_provenance_snapshot_round_trip() {
        let mut job = job_with_worker(Some("w"));
        job.secret_provenance = vec![super::SecretProvenance {
            path: "payload.auth".to_string(),
            secrets: vec!["TOKEN".to_string()],
        }];
        let json = serde_json::to_string(&job).expect("serialize");
        assert!(json.contains("\"secret_provenance\""));
        let back: Job = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, job);

        let mut legacy: serde_json::Value = serde_json::from_str(&json).expect("json");
        legacy
            .as_object_mut()
            .expect("object")
            .remove("secret_provenance");
        let old: Job = serde_json::from_value(legacy).expect("legacy record decodes");
        assert!(old.secret_provenance.is_empty());
    }

    /// #1191 — the single-source capture helper the three terminal sites use must
    /// treat an *empty* worker as no attribution. The `JobActivated` reducer
    /// normalizes a fresh activation, but a job **restored from a snapshot written
    /// before that normalization** can still hold `Some("")`; capturing it
    /// verbatim would stamp an empty attribution onto the terminal event. The
    /// helper closes that gap: `Some("")` → `None`, while a genuine worker and a
    /// truly-absent worker pass through unchanged.
    #[test]
    fn empty_worker_normalizes_to_none_but_real_and_absent_pass_through() {
        assert_eq!(job_with_worker(Some("")).attribution_worker(), None);
        assert_eq!(
            job_with_worker(Some("w1")).attribution_worker(),
            Some("w1".to_string())
        );
        assert_eq!(job_with_worker(None).attribution_worker(), None);
    }
}

#[cfg(test)]
mod placement_tests {
    use super::{stable_hash, subscription_partition};

    #[test]
    fn stable_hash_is_deterministic_and_input_sensitive() {
        assert_eq!(stable_hash(b"order-42"), stable_hash(b"order-42"));
        assert_ne!(stable_hash(b"order-42"), stable_hash(b"order-43"));
        // FNV-1a offset basis for the empty input.
        assert_eq!(stable_hash(b""), 0xcbf2_9ce4_8422_2325);
    }

    #[test]
    fn single_partition_places_every_key_on_zero() {
        for key in ["", "a", "order-1", "customer-99"] {
            assert_eq!(subscription_partition(key, 1), 0);
        }
    }

    #[test]
    fn placement_is_stable_and_within_range() {
        let n = 4;
        for key in [
            "order-1",
            "order-2",
            "x",
            "really-long-correlation-key-value",
        ] {
            let p = subscription_partition(key, n);
            assert!(p < n);
            // Stable across calls.
            assert_eq!(p, subscription_partition(key, n));
        }
    }

    #[test]
    fn placement_spreads_across_partitions() {
        let n = 4;
        let mut seen = [0u32; 4];
        for i in 0..1000 {
            let key = format!("correlation-{i}");
            seen[subscription_partition(&key, n) as usize] += 1;
        }
        // Every partition gets a non-trivial share (no degenerate hashing).
        for count in seen {
            assert!(count > 150, "uneven placement: {seen:?}");
        }
    }
}

#[cfg(test)]
mod version_lookup_tests {
    use super::{DeployedProcess, State};
    use crate::model::ProcessBuilder;

    fn deployed(id: &str, key: u64, version: i32) -> DeployedProcess {
        let definition = ProcessBuilder::new(id)
            .start_event("start")
            .build()
            .expect("valid definition");
        DeployedProcess {
            key,
            version,
            deployment_key: 0,
            definition,
        }
    }

    /// A pre-retention snapshot deserializes `process_versions` empty (it is
    /// `serde(default)`), but `processes` still holds the latest deployed
    /// definition and its key. A by-key create for that key must still resolve.
    #[test]
    fn process_by_key_falls_back_to_latest_by_id_index_for_legacy_snapshots() {
        let mut state = State::default();
        let latest = deployed("order", 42, 3);
        state.processes.insert("order".to_string(), latest.clone());
        // process_versions is intentionally empty (legacy snapshot).
        assert!(state.process_versions.is_empty());

        let resolved = state
            .process_by_key(42)
            .expect("by-key resolves via fallback");
        assert_eq!(resolved.key, 42);
        assert_eq!(resolved.version, 3);
        // An unknown key is still absent.
        assert!(state.process_by_key(99).is_none());
    }

    /// By-id + version create for the *latest* version must resolve from the
    /// latest-by-id index when `process_versions` is empty (legacy snapshot);
    /// only that version is recoverable from such a snapshot.
    #[test]
    fn process_version_falls_back_to_latest_by_id_index_for_legacy_snapshots() {
        let mut state = State::default();
        let latest = deployed("order", 42, 3);
        state.processes.insert("order".to_string(), latest);
        assert!(state.process_versions.is_empty());

        let resolved = state
            .process_version("order", 3)
            .expect("latest version resolves via fallback");
        assert_eq!(resolved.version, 3);
        assert_eq!(resolved.key, 42);
        // A non-latest version is genuinely unrecoverable from a legacy snapshot.
        assert!(state.process_version("order", 2).is_none());
        assert!(state.process_version("order", 4).is_none());
    }

    /// When `process_versions` is populated it takes precedence and retains
    /// historical versions the latest-by-id index has overwritten.
    #[test]
    fn version_retention_map_takes_precedence_and_retains_history() {
        let mut state = State::default();
        let v1 = deployed("order", 10, 1);
        let v2 = deployed("order", 20, 2);
        state.processes.insert("order".to_string(), v2.clone());
        state.process_versions.insert(10, v1);
        state.process_versions.insert(20, v2);

        assert_eq!(state.process_by_key(10).expect("v1 retained").version, 1);
        assert_eq!(state.process_by_key(20).expect("v2 retained").version, 2);
        assert_eq!(state.process_version("order", 1).expect("v1").key, 10);
        assert_eq!(state.process_version("order", 2).expect("v2").key, 20);
    }
}

#[cfg(test)]
mod flow_arrivals_tests {
    use super::*;

    fn flow(from: &str, ordinal: usize) -> IncomingFlow {
        IncomingFlow {
            from: from.into(),
            ordinal,
        }
    }

    #[test]
    fn remap_merges_flows_that_collapse_onto_one_identity() {
        let mut arrivals = FlowArrivals::default();
        arrivals.add(&flow("a", 0), 2);
        arrivals.add(&flow("b", 0), 3);
        arrivals.record(&flow("c", 0));
        arrivals.remap(|id| {
            if id == "b" {
                *id = "a".into();
            }
        });
        assert_eq!(arrivals.count(&flow("a", 0)), 5);
        assert_eq!(arrivals.count(&flow("c", 0)), 1);
        assert_eq!(arrivals.distinct_flows(), 2);
    }

    #[test]
    fn consume_one_each_keeps_only_the_surplus() {
        let mut arrivals = FlowArrivals::default();
        arrivals.add(&flow("a", 0), 2);
        arrivals.record(&flow("a", 1));
        arrivals.add(&flow("b", 0), 0);
        assert_eq!(
            arrivals.distinct_flows(),
            2,
            "a zero-token add records nothing"
        );
        arrivals.consume_one_each();
        assert_eq!(
            arrivals.iter().collect::<Vec<_>>(),
            vec![(&flow("a", 0), 1)]
        );
    }
}

#[cfg(test)]
mod routed_ledger_eviction_tests {
    use super::*;

    fn entry(k: Key, receipt: Option<CorrelationReceipt>) -> RoutedDelivery {
        RoutedDelivery {
            delivery_key: k,
            subscription_key: Some(k),
            close_tombstone: false,
            receipt,
            settled: false,
            awaiting_ack: false,
        }
    }

    fn receipt() -> CorrelationReceipt {
        CorrelationReceipt {
            accepted: true,
            consumed: true,
            deferred: false,
            message_key: 1,
            instance_key: 2,
            target_partition: 0,
            element_id: None,
        }
    }

    /// #1949 review: pinned receipts must not sit in the eviction path. With
    /// a pinned backlog ahead of them, settled entries still evict FIFO, the
    /// evictable index tracks exactly the unpinned entries, and settling an
    /// interior pinned entry makes it evictable in its applied position.
    #[test]
    fn pinned_backlog_is_skipped_by_an_indexed_evictable_fifo() {
        let mut l = RoutedDeliveries::default();
        l.set_cap(3);
        for k in 0..100 {
            l.record(entry(k, Some(receipt())));
        }
        for k in 100..110 {
            l.record(entry(k, None));
        }
        assert_eq!(l.len(), 103);
        assert_eq!(l.evictable_len(), 3);
        assert!((0..100).all(|k| l.contains(k)));
        assert!((107..110).all(|k| l.contains(k)));
        assert!(!l.contains(106));
        // Settling an old pinned entry: it is the earliest-applied evictable
        // entry, so it is the one evicted to restore the cap.
        assert!(l.settle_receipt(5));
        assert!(!l.contains(5));
        assert_eq!(l.evictable_len(), 3);
        // Pinning a retained settled-less entry removes it from the FIFO.
        assert!(l.set_receipt(108, receipt()));
        assert_eq!(l.evictable_len(), 2);
        // Round-trip through the serialized form preserves order and indexes.
        let order: std::collections::VecDeque<_> = l.clone().into();
        let back = RoutedDeliveries::from(order);
        assert_eq!(back, l);
        assert_eq!(back.evictable_len(), 2);
    }
}

#[cfg(test)]
mod pending_call_release_index_tests {
    use super::{Key, PendingCallRelease, State};

    fn release(parent: Key, child: Key) -> PendingCallRelease {
        PendingCallRelease {
            parent_instance_key: parent,
            child_instance_key: child,
            variables: Default::default(),
        }
    }

    fn rebuilt(state: &State) -> State {
        let mut copy = state.clone();
        copy.rebuild_pending_call_release_index();
        copy
    }

    /// #2118: terminating a parent visits only its own pending releases, no
    /// matter how many other parents' releases have accumulated.
    #[test]
    fn terminating_a_parent_visits_only_its_own_releases() {
        const OTHERS: Key = 10_000;
        let mut state = State::default();
        for i in 0..OTHERS {
            state.insert_pending_call_release(1_000_000 + i, release(i, 2_000_000 + i));
        }
        let parent = 5_000_000;
        state.insert_pending_call_release(7_000_001, release(parent, 8_000_001));
        state.insert_pending_call_release(7_000_002, release(parent, 8_000_002));
        assert_eq!(state.remove_pending_call_releases_of_parent(parent), 2);
        assert!(!state.has_pending_call_release_for_parent(parent));
        assert_eq!(state.pending_call_releases.len(), OTHERS as usize);
        // The terminal path goes through the index too.
        state.note_terminated(3);
        assert_eq!(state.pending_call_releases.len(), OTHERS as usize - 1);
        assert!(!state.pending_call_releases.contains_key(&1_000_003));
        assert_eq!(state, rebuilt(&state));
    }

    /// The index stays identical to its from-scratch derivation (the
    /// snapshot-restore path) across every writer.
    #[test]
    fn index_matches_rebuild_across_writers() {
        let mut state = State::default();
        state.insert_pending_call_release(10, release(1, 100));
        state.insert_pending_call_release(11, release(1, 101));
        state.insert_pending_call_release(12, release(2, 102));
        assert_eq!(state, rebuilt(&state));
        // Re-inserting a key under a different parent moves it.
        state.insert_pending_call_release(11, release(2, 103));
        assert_eq!(state, rebuilt(&state));
        assert!(state.remove_pending_call_release(10).is_some());
        assert!(!state.has_pending_call_release_for_parent(1));
        assert_eq!(state, rebuilt(&state));
        assert!(state.remove_pending_call_release(10).is_none());
        state.remove_pending_call_releases_of_parent(2);
        assert!(state.pending_call_releases.is_empty());
        assert!(state.pending_call_releases_by_parent.is_empty());
    }
}

/// serde `skip_serializing_if` helper for a `u64` that defaults to `0`.
#[cfg(feature = "serde")]
pub(crate) fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// The scope one pending [`FanoutContinuation::ScopeTeardown`] tears down
/// (#4799). Ordered by instance first, for [`State::scope_teardowns_in`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScopeTeardownTarget {
    pub instance_key: Key,
    pub scope_element_instance_key: Key,
    pub subscription_key: Key,
    pub signal_key: Key,
}

/// Adds (`add`) or removes one count per `announced` entry of a
/// [`FanoutContinuation::ScopeTeardown`] in the announcement index (#3699),
/// and one for the scope it tears down in the target index (#4799); other
/// continuations are ignored. The count step is the pure
/// [`crate::state::announce_count::next_count`] kernel.
pub(crate) fn index_scope_teardown(
    index: &mut SharedMap<(Key, Key), u32>,
    targets: &mut SharedMap<ScopeTeardownTarget, u32>,
    continuation: &FanoutContinuation,
    add: bool,
) {
    let FanoutContinuation::ScopeTeardown {
        instance_key,
        scope_element_instance_key,
        subscription_key,
        signal_key,
        announced,
        ..
    } = continuation
    else {
        return;
    };
    let target = ScopeTeardownTarget {
        instance_key: *instance_key,
        scope_element_instance_key: *scope_element_instance_key,
        subscription_key: *subscription_key,
        signal_key: *signal_key,
    };
    step_count(targets, target, add);
    for eik in announced {
        step_count(index, (*instance_key, *eik), add);
    }
}

fn step_count<K: Ord + Clone>(index: &mut SharedMap<K, u32>, key: K, add: bool) {
    let current = index.get(&key).copied().unwrap_or(0);
    match crate::state::announce_count::next_count(current, add) {
        Some(n) => {
            index.insert(key, n);
        }
        None => {
            index.remove(&key);
        }
    }
}

/// One token of a staged output stream (see [`crate::state::staged_output`]).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum StagedToken {
    /// Starts one variable record: a `VariablesUpdated` of `instance_key`
    /// when `scope_key` is `None`, else a `ScopedVariablesUpdated`. The
    /// variable name (a string) and its value follow.
    Record {
        instance_key: Key,
        scope_key: Option<Key>,
    },
    /// Starts a string: a variable name, a context key or a string value.
    Str(String),
    /// Continues the string the previous token started.
    StrMore(String),
    /// A value that is neither a string, a list nor a context.
    Scalar(Value),
    /// Starts a list; its items follow until [`StagedToken::End`].
    ListStart,
    /// Starts a context; its `(key, value)` entries follow until
    /// [`StagedToken::End`].
    MapStart,
    /// Ends the innermost open list or context.
    End,
}

/// #4398: the join-map and routed-delivery serializers stream their entries
/// (no in-memory copy of the collection), with bytes identical to the former
/// collect-then-serialize forms. Peak heap during serialization is measured by
/// a per-thread counting allocator and reported (`--nocapture`).
#[cfg(all(test, feature = "serde"))]
mod streaming_serializer_tests {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::collections::{BTreeMap, VecDeque};

    use super::*;

    struct PerThreadPeak;

    thread_local! {
        static LIVE: Cell<usize> = const { Cell::new(0) };
        static PEAK: Cell<usize> = const { Cell::new(0) };
    }

    fn grow(n: usize) {
        let _ = LIVE.try_with(|l| {
            let v = l.get().saturating_add(n);
            l.set(v);
            let _ = PEAK.try_with(|p| p.set(p.get().max(v)));
        });
    }

    fn shrink(n: usize) {
        let _ = LIVE.try_with(|l| l.set(l.get().saturating_sub(n)));
    }

    // SAFETY: delegates every call to `System` unchanged; only counts bytes.
    unsafe impl GlobalAlloc for PerThreadPeak {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            grow(layout.size());
            // SAFETY: same contract as the caller's.
            unsafe { System.alloc(layout) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            shrink(layout.size());
            // SAFETY: same contract as the caller's.
            unsafe { System.dealloc(ptr, layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            shrink(layout.size());
            grow(new_size);
            // SAFETY: same contract as the caller's.
            unsafe { System.realloc(ptr, layout, new_size) }
        }
    }

    #[global_allocator]
    static GLOBAL: PerThreadPeak = PerThreadPeak;

    /// Peak heap growth (bytes above the starting live size) while `f` runs
    /// on this thread.
    fn peak_during(f: impl FnOnce()) -> usize {
        let base = LIVE.with(Cell::get);
        PEAK.with(|p| p.set(base));
        f();
        PEAK.with(Cell::get).saturating_sub(base)
    }

    const N: u64 = 50_000;
    /// Streaming must not allocate per entry; a fixed small allowance.
    const STREAM_BUDGET: usize = 4 * 1024;

    /// #5222 review: the digest leaves out `ended_at` without copying the
    /// dated instances into a second map.
    #[test]
    fn the_full_digest_copies_one_dated_instance_at_a_time() {
        use crate::{Command, Engine, ProcessBuilder};
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("build");
        let mut engine = Engine::new();
        let commands = [Command::DeployProcess(def), Command::create_instance("p")];
        for command in commands {
            engine.apply_command_at(command, 1).expect("applies");
        }
        let mut undated = engine.snapshot();
        let (key, instance) = undated.state.instances.pop_first().expect("an instance");
        for i in 0..5_000 {
            let mut copy = instance.clone();
            copy.key = key + i;
            undated.state.instances.insert(copy.key, copy);
        }
        let mut dated = undated.clone();
        for instance in dated.state.instances.values_mut() {
            instance.ended_at = Some(7);
        }
        let digest = |s: &crate::engine::EngineSnapshot| {
            crate::digest::full_engine_digest(s).expect("digest")
        };
        let mut of_dated = 0;
        let peak = peak_during(|| of_dated = digest(&dated));
        assert_eq!(of_dated, digest(&undated));
        assert!(peak < 64 * 1024, "the digest held {peak} bytes");
        // Everything else about an instance still counts.
        if let Some(instance) = dated.state.instances.get_mut(&key) {
            instance.created_at += 1;
        }
        assert_ne!(digest(&dated), of_dated);
    }

    #[derive(serde::Serialize)]
    struct Joins {
        #[serde(with = "join_map_serde")]
        map: BTreeMap<JoinKey, u32>,
    }

    /// The pre-#4398 serializer: collect, sort, then serialize.
    #[derive(serde::Serialize)]
    struct LegacyEntry<'a> {
        scope: u64,
        element_id: &'a str,
        value: &'a u32,
    }

    fn legacy_join_json(map: &BTreeMap<JoinKey, u32>) -> Vec<u8> {
        let mut entries: Vec<_> = map.iter().collect();
        entries.sort_by(|a, b| a.0.cmp(b.0));
        let entries: Vec<_> = entries
            .into_iter()
            .map(|(k, v)| LegacyEntry {
                scope: k.scope,
                element_id: &k.element_id,
                value: v,
            })
            .collect();
        #[derive(serde::Serialize)]
        struct LegacyJoins<'a> {
            map: Vec<LegacyEntry<'a>>,
        }
        serde_json::to_vec(&LegacyJoins { map: entries }).unwrap_or_default()
    }

    fn joins(n: u64) -> Joins {
        let mut map = BTreeMap::new();
        for i in 0..n {
            map.insert(
                JoinKey::new(n - i, format!("join_{}", i % 7)),
                (i % 3) as u32,
            );
        }
        Joins { map }
    }

    fn pinned_ledger(n: u64) -> RoutedDeliveries {
        let mut l = RoutedDeliveries::default();
        for k in 0..n {
            l.record(RoutedDelivery {
                delivery_key: n - k,
                subscription_key: Some(k),
                close_tombstone: k % 5 == 0,
                receipt: Some(CorrelationReceipt {
                    accepted: true,
                    consumed: true,
                    deferred: false,
                    message_key: k,
                    instance_key: k,
                    target_partition: 0,
                    element_id: None,
                }),
                settled: false,
                awaiting_ack: k % 2 == 0,
            });
        }
        l
    }

    #[test]
    fn join_map_bytes_match_the_collecting_form() {
        let j = joins(500);
        let streamed = serde_json::to_vec(&j).unwrap();
        assert!(
            streamed == legacy_join_json(&j.map),
            "join-map bytes drifted"
        );
    }

    #[test]
    fn routed_ledger_bytes_match_the_collecting_form() {
        let l = pinned_ledger(500);
        let streamed = serde_json::to_vec(&l).unwrap();
        let legacy: VecDeque<RoutedDelivery> = l.clone().into();
        assert!(
            streamed == serde_json::to_vec(&legacy).unwrap(),
            "routed-ledger bytes drifted"
        );
        let back: RoutedDeliveries = serde_json::from_slice(&streamed).unwrap();
        assert_eq!(back, l);
    }

    #[test]
    fn large_open_join_set_serializes_in_constant_memory() {
        let j = joins(N);
        let streamed = peak_during(|| {
            serde_json::to_writer(std::io::sink(), &j).unwrap();
        });
        let collecting = peak_during(|| {
            let mut entries: Vec<_> = j.map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            std::hint::black_box(&entries);
        });
        eprintln!(
            "#4398 join map, {N} open joins: streaming peak {streamed} B, \
             collecting peak {collecting} B"
        );
        assert!(streamed <= STREAM_BUDGET, "streaming peak {streamed} B");
        assert!(
            collecting > (N as usize) * 8,
            "collecting peak {collecting} B"
        );
    }

    #[test]
    fn large_pinned_delivery_backlog_serializes_in_constant_memory() {
        let l = pinned_ledger(N);
        let streamed = peak_during(|| {
            serde_json::to_writer(std::io::sink(), &l).unwrap();
        });
        let collecting = peak_during(|| {
            let v: VecDeque<RoutedDelivery> = l.clone().into();
            std::hint::black_box(&v);
        });
        eprintln!(
            "#4398 routed ledger, {N} pinned deliveries: streaming peak {streamed} B, \
             collecting peak {collecting} B"
        );
        assert!(streamed <= STREAM_BUDGET, "streaming peak {streamed} B");
        assert!(
            collecting > (N as usize) * 8,
            "collecting peak {collecting} B"
        );
    }
}
