//! All-owners instance fact collection (#3282).
//!
//! Every process-instance statistics endpoint and every filter-based
//! process-instance batch selection reads facts that live in the read model of
//! the node OWNING each instance's partition. Evaluated against the receiving
//! gateway's shards only, totals and batch membership would depend on which
//! gateway received the request. This module fixes the class once: one tagged
//! [`InstanceFactQuery`], one local evaluator
//! ([`ServerImpl::local_instance_facts`]) that both the gateway and each peer
//! run, and one fail-closed collector ([`ServerImpl::cluster_instance_facts`])
//! that unions every owner's answer and errors when any owner cannot answer
//! completely — never a partial total or a partial batch. The peer side is the
//! intra-cluster `CollectInstanceFacts` frame, gated on
//! `FEATURE_CLUSTER_INSTANCE_COLLECTION`.

use nano_falcon_protocol::collection_page::KeyedFact;
use nanobpmn_search::process_instance::{
    BatchHierarchyPolicy, ProcessInstanceMatcher, ProcessInstanceStatePolicy,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    DELETE_HISTORY_PROJECTION_TIMEOUT, IncidentState, ProcessInstanceState, ServerImpl, models,
    readstore,
};

/// Wire spelling of [`ProcessInstanceStatePolicy`] (the search crate's enum
/// carries no serde derive). Exhaustive both ways, so a new policy cannot be
/// silently dropped on the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum WireStatePolicy {
    HonourFilter,
    ActiveOnly,
    LiveOnly,
    SuspendedOnly,
    ActiveHonourFilter,
    EndedOnly,
    RunningHonourFilter,
}

impl From<ProcessInstanceStatePolicy> for WireStatePolicy {
    fn from(p: ProcessInstanceStatePolicy) -> Self {
        use ProcessInstanceStatePolicy as P;
        match p {
            P::HonourFilter => Self::HonourFilter,
            P::ActiveOnly => Self::ActiveOnly,
            P::LiveOnly => Self::LiveOnly,
            P::SuspendedOnly => Self::SuspendedOnly,
            P::ActiveHonourFilter => Self::ActiveHonourFilter,
            P::EndedOnly => Self::EndedOnly,
            P::RunningHonourFilter => Self::RunningHonourFilter,
        }
    }
}

impl From<WireStatePolicy> for ProcessInstanceStatePolicy {
    fn from(p: WireStatePolicy) -> Self {
        use WireStatePolicy as W;
        match p {
            W::HonourFilter => Self::HonourFilter,
            W::ActiveOnly => Self::ActiveOnly,
            W::LiveOnly => Self::LiveOnly,
            W::SuspendedOnly => Self::SuspendedOnly,
            W::ActiveHonourFilter => Self::ActiveHonourFilter,
            W::EndedOnly => Self::EndedOnly,
            W::RunningHonourFilter => Self::RunningHonourFilter,
        }
    }
}

/// Wire spelling of [`BatchHierarchyPolicy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum WireHierarchyPolicy {
    HonourFilters,
    RootOnly,
}

impl From<BatchHierarchyPolicy> for WireHierarchyPolicy {
    fn from(p: BatchHierarchyPolicy) -> Self {
        match p {
            BatchHierarchyPolicy::HonourFilters => Self::HonourFilters,
            BatchHierarchyPolicy::RootOnly => Self::RootOnly,
        }
    }
}

impl From<WireHierarchyPolicy> for BatchHierarchyPolicy {
    fn from(p: WireHierarchyPolicy) -> Self {
        match p {
            WireHierarchyPolicy::HonourFilters => Self::HonourFilters,
            WireHierarchyPolicy::RootOnly => Self::RootOnly,
        }
    }
}

/// What a gateway asks every owner for. Each variant answers a JSON array of
/// one fact type (documented per variant).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(crate) enum InstanceFactQuery {
    /// The process instances a filter-based batch selects
    /// ([`SelectedInstanceFact`]): `filter` (a `ProcessInstanceFilter`)
    /// under the batch's state and hierarchy overrides. Under
    /// [`WireStatePolicy::EndedOnly`] (deletion) the candidates include the
    /// terminal archive unless the filter reads live-only facets.
    BatchSelection {
        filter: Value,
        state: WireStatePolicy,
        hierarchy: WireHierarchyPolicy,
        /// Resolve each selected instance's ACTIVE incident keys
        /// (incident-resolution batches only). Off by default, so every
        /// other batch skips the incident scan entirely.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        with_incidents: bool,
    },
    /// The element instances ([`ElementFact`]) of `process_definition_key`
    /// under every still-running instance `filter` matches.
    DefinitionElements {
        process_definition_key: String,
        filter: Value,
    },
    /// Every ACTIVE process instance ([`InstanceFact`]).
    ActiveInstances,
    /// Every active incident of an ACTIVE process instance
    /// ([`IncidentErrorFact`]).
    ActiveIncidentErrors,
}

/// One instance a batch selection matched.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SelectedInstanceFact {
    pub key: u64,
    /// The instance's FULL ancestry (live store or terminal archive), nearest
    /// parent first, so the gateway can drop a selected descendant whose
    /// ancestor is selected on another owner even when the intermediate
    /// ancestors are not selected (and so not reported). Only resolved for
    /// deletion selections; empty for a root.
    #[serde(default)]
    pub ancestor_keys: Vec<u64>,
    /// The instance's ACTIVE incidents (incident-resolution batch items).
    #[serde(default)]
    pub active_incident_keys: Vec<u64>,
}

/// Which per-element statistics bucket an element instance counts in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ElementSlot {
    Active,
    Canceled,
    Incidents,
    Completed,
}

impl ElementSlot {
    pub(crate) fn of(row: &readstore::ElementInstanceRow) -> Self {
        match row.state {
            readstore::ElementInstanceState::Active if row.has_incident => Self::Incidents,
            readstore::ElementInstanceState::Active => Self::Active,
            readstore::ElementInstanceState::Terminated => Self::Canceled,
            readstore::ElementInstanceState::Completed => Self::Completed,
        }
    }
}

/// One element instance counted by definition element statistics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ElementFact {
    pub element_instance_key: u64,
    pub element_id: String,
    pub slot: ElementSlot,
}

impl ElementFact {
    pub(crate) fn of(row: &readstore::ElementInstanceRow) -> Self {
        Self {
            element_instance_key: row.element_instance_key,
            element_id: row.element_id.clone(),
            slot: ElementSlot::of(row),
        }
    }
}

/// One process instance counted by the definition instance statistics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InstanceFact {
    pub key: u64,
    pub process_definition_id: String,
    pub process_definition_key: String,
    pub version: i32,
    pub has_incident: bool,
}

impl InstanceFact {
    fn of(row: &readstore::ProcessInstanceRow) -> Self {
        Self {
            key: row.key,
            process_definition_id: row.process_definition_id.clone(),
            process_definition_key: row.process_definition_key.clone(),
            version: row.version,
            has_incident: row.has_incident,
        }
    }
}

/// One active incident of an active instance, with its error message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct IncidentErrorFact {
    pub incident_key: u64,
    pub message: String,
    pub instance: InstanceFact,
}

/// The identity a fact is deduplicated on when owners' answers are unioned:
/// a row a replica also holds is counted once, never twice.
pub(crate) trait FactKey {
    fn fact_key(&self) -> u64;
}

impl FactKey for SelectedInstanceFact {
    fn fact_key(&self) -> u64 {
        self.key
    }
}
impl FactKey for ElementFact {
    fn fact_key(&self) -> u64 {
        self.element_instance_key
    }
}
impl FactKey for InstanceFact {
    fn fact_key(&self) -> u64 {
        self.key
    }
}
impl FactKey for IncidentErrorFact {
    fn fact_key(&self) -> u64 {
        self.incident_key
    }
}

/// Unions owners' answers, keeping the first fact per [`FactKey`], ordered by
/// key — so the result is independent of which gateway collected it.
pub(crate) fn union_facts<T: FactKey>(batches: Vec<Vec<T>>) -> Vec<T> {
    let mut by_key: std::collections::BTreeMap<u64, T> = std::collections::BTreeMap::new();
    for batch in batches {
        for fact in batch {
            by_key.entry(fact.fact_key()).or_insert(fact);
        }
    }
    by_key.into_values().collect()
}

/// Per-element counts over element facts — the one implementation behind
/// both element statistics endpoints.
pub(crate) fn element_statistics_from_facts(
    facts: &[ElementFact],
) -> Vec<models::ProcessElementStatisticsResult> {
    let mut by_element: std::collections::BTreeMap<&str, [i64; 4]> =
        std::collections::BTreeMap::new();
    for fact in facts {
        let counts = by_element.entry(fact.element_id.as_str()).or_default();
        let slot = match fact.slot {
            ElementSlot::Active => 0,
            ElementSlot::Canceled => 1,
            ElementSlot::Incidents => 2,
            ElementSlot::Completed => 3,
        };
        counts[slot] += 1;
    }
    by_element
        .into_iter()
        .map(|(id, [active, canceled, incidents, completed])| {
            models::ProcessElementStatisticsResult {
                element_id: id.to_string(),
                active,
                canceled,
                incidents,
                completed,
            }
        })
        .collect()
}

/// Drops every selected instance whose ancestor is also selected (its
/// ancestor's deletion removes it). Parent links come from the owners'
/// reported ancestry chains first, then from `local_parent_of` for links no
/// owner reported.
pub(crate) fn dedupe_selected_facts(
    selected: &[SelectedInstanceFact],
    local_parent_of: impl Fn(u64) -> Option<u64>,
) -> Vec<u64> {
    let mut parents: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
    for fact in selected {
        let mut child = fact.key;
        for &ancestor in &fact.ancestor_keys {
            parents.entry(child).or_insert(ancestor);
            child = ancestor;
        }
    }
    crate::dedupe_selected_descendants(selected.iter().map(|f| f.key).collect(), |key| {
        parents.get(&key).copied().or_else(|| local_parent_of(key))
    })
}

/// The bounded, cycle-safe, memoised ancestry walk behind
/// [`ServerImpl::deletion_ancestry`]; `lookup` is consulted only for keys
/// absent from `known`, and its answer is cached there.
pub(crate) fn deletion_ancestry_with(
    key: u64,
    known: &mut std::collections::HashMap<u64, Option<u64>>,
    chains: &mut std::collections::HashMap<u64, Vec<u64>>,
    mut lookup: impl FnMut(u64) -> Option<u64>,
) -> Vec<u64> {
    const MAX_DEPTH: usize = 4096;
    if let Some(c) = chains.get(&key) {
        return c.clone();
    }
    let mut chain: Vec<u64> = Vec::new();
    // O(1) cycle checks: `chain.contains` on reused suffixes was cubic.
    let mut seen: std::collections::HashSet<u64> = std::collections::HashSet::new();
    seen.insert(key);
    let mut cur = key;
    while chain.len() < MAX_DEPTH {
        let parent = match known.get(&cur) {
            Some(p) => *p,
            None => {
                let p = lookup(cur);
                known.insert(cur, p);
                p
            }
        };
        match parent {
            Some(p) if seen.insert(p) => {
                chain.push(p);
                // Reuse a memoised suffix (cycle-checked against this chain).
                if let Some(rest) = chains.get(&p) {
                    for &a in rest {
                        if chain.len() >= MAX_DEPTH || !seen.insert(a) {
                            break;
                        }
                        chain.push(a);
                    }
                    break;
                }
                cur = p;
            }
            _ => break,
        }
    }
    chains.insert(key, chain.clone());
    chain
}

fn decode_filter(filter: &Value) -> Result<models::ProcessInstanceFilter, (u16, String)> {
    serde_json::from_value(filter.clone())
        .map_err(|e| (400, format!("malformed process instance filter: {e}")))
}

/// Encodes `facts` as keyed facts, keyed by their [`FactKey`] — the cursor a
/// paged `CollectInstanceFacts` answer (#3411) pages by.
fn encode<T: Serialize + FactKey>(facts: &[T]) -> Result<Vec<KeyedFact>, (u16, String)> {
    facts
        .iter()
        .map(|f| {
            Ok(KeyedFact {
                key: f.fact_key(),
                fact: serde_json::to_value(f).map_err(|e| (500, format!("instance facts: {e}")))?,
            })
        })
        .collect()
}

impl ServerImpl {
    /// `key`'s ancestry across the live store and the terminal archive,
    /// nearest parent first. Parent links come from `known` (the already
    /// enumerated candidates) and are otherwise looked up once and memoised
    /// in `known`; each resolved chain is memoised in `chains`, so a deep
    /// selected chain costs one lookup per instance, not one walk per
    /// selected instance. Bounded (a corrupt parent cycle cannot hang the
    /// selection); a failed lookup ends the chain there.
    fn deletion_ancestry(
        &self,
        key: u64,
        known: &mut std::collections::HashMap<u64, Option<u64>>,
        chains: &mut std::collections::HashMap<u64, Vec<u64>>,
    ) -> Vec<u64> {
        deletion_ancestry_with(key, known, chains, |k| {
            self.store
                .try_parent_process_instance_key_any(k)
                .ok()
                .flatten()
        })
    }

    /// This node's facts for `query`, read from its own shards (no fence: the
    /// callers fence). The one evaluator both the gateway and every peer run,
    /// so the local and remote halves of a collection cannot drift.
    pub(crate) fn local_instance_facts(
        &self,
        query: &InstanceFactQuery,
    ) -> Result<Vec<KeyedFact>, (u16, String)> {
        match query {
            InstanceFactQuery::BatchSelection {
                filter,
                state,
                hierarchy,
                with_incidents,
            } => {
                let filter = decode_filter(filter)?;
                let state = ProcessInstanceStatePolicy::from(*state);
                let deletion = state == ProcessInstanceStatePolicy::EndedOnly;
                // Deletion selects ended history from the live store AND the
                // terminal archive (#1948), unless the filter reads facets the
                // archive does not keep (see the deletion endpoint).
                let candidates =
                    if deletion && !ProcessInstanceMatcher::reads_live_secondary_data(&filter) {
                        self.store.try_process_instances_any().map_err(|e| {
                            (500, format!("Failed to enumerate process instances: {e}"))
                        })?
                    } else {
                        self.store.process_instances()
                    };
                let mut known: std::collections::HashMap<u64, Option<u64>> = if deletion {
                    candidates
                        .iter()
                        .map(|inst| (inst.key, inst.parent_process_instance_key))
                        .collect()
                } else {
                    std::collections::HashMap::new()
                };
                let mut chains = std::collections::HashMap::new();
                let keys = self.batch_matched_process_instances_from(
                    candidates,
                    &filter,
                    state,
                    BatchHierarchyPolicy::from(*hierarchy),
                );
                let wanted: std::collections::HashSet<u64> = keys.iter().copied().collect();
                let mut incidents: std::collections::HashMap<u64, Vec<u64>> =
                    std::collections::HashMap::new();
                if *with_incidents && !wanted.is_empty() {
                    for inc in self.store.incidents() {
                        if inc.state == IncidentState::Active && wanted.contains(&inc.instance_key)
                        {
                            incidents.entry(inc.instance_key).or_default().push(inc.key);
                        }
                    }
                }
                let facts: Vec<SelectedInstanceFact> = keys
                    .into_iter()
                    .map(|key| SelectedInstanceFact {
                        key,
                        ancestor_keys: if deletion {
                            self.deletion_ancestry(key, &mut known, &mut chains)
                        } else {
                            Vec::new()
                        },
                        active_incident_keys: {
                            let mut v = incidents.remove(&key).unwrap_or_default();
                            v.sort_unstable();
                            v
                        },
                    })
                    .collect();
                encode(&facts)
            }
            InstanceFactQuery::DefinitionElements {
                process_definition_key,
                filter,
            } => {
                let filter = decode_filter(filter)?;
                let matcher = ProcessInstanceMatcher::new(&filter, &self.read_source());
                let instances: std::collections::HashSet<u64> = self
                    .store
                    .process_instances()
                    .into_iter()
                    .filter(|inst| {
                        matcher.matches(
                            inst,
                            ProcessInstanceStatePolicy::RunningHonourFilter,
                            BatchHierarchyPolicy::HonourFilters,
                        )
                    })
                    .map(|inst| inst.key)
                    .collect();
                let facts: Vec<ElementFact> = self
                    .store
                    .element_instances()
                    .iter()
                    // A migrated instance keeps its ended source-definition
                    // element rows under the source key: count only this
                    // definition's rows.
                    .filter(|row| {
                        instances.contains(&row.instance_key)
                            && row.process_definition_key == *process_definition_key
                    })
                    .map(ElementFact::of)
                    .collect();
                encode(&facts)
            }
            InstanceFactQuery::ActiveInstances => {
                let facts: Vec<InstanceFact> = self
                    .store
                    .process_instances()
                    .iter()
                    .filter(|inst| inst.state == ProcessInstanceState::Active)
                    .map(InstanceFact::of)
                    .collect();
                encode(&facts)
            }
            InstanceFactQuery::ActiveIncidentErrors => {
                // One batched read for the owning instances (#3286), never a
                // per-incident point lookup.
                let incidents: Vec<((u64, String), u64)> = self
                    .store
                    .incidents()
                    .into_iter()
                    .filter(|inc| inc.state == IncidentState::Active)
                    .map(|inc| ((inc.key, inc.reason), inc.instance_key))
                    .collect();
                let keys: Vec<u64> = incidents
                    .iter()
                    .map(|(_, k)| *k)
                    .collect::<std::collections::BTreeSet<u64>>()
                    .into_iter()
                    .collect();
                // Chunk at the canonical pushdown limit: a larger key list
                // would drop the `IN` predicate and scan every instance row.
                let mut instances = Vec::new();
                for chunk in crate::pushdown_key_chunks(&keys) {
                    instances.extend(self.store.process_instances_matching(
                        &nanobpmn_read_model::RowPushdown {
                            keys: Some(chunk.to_vec()),
                            instance_keys: None,
                            definition_keys: None,
                            states: None,
                        },
                    ));
                }
                let facts: Vec<IncidentErrorFact> =
                    crate::join_active_incident_errors(incidents, instances)
                        .into_iter()
                        .map(|((incident_key, message), inst)| IncidentErrorFact {
                            incident_key,
                            message,
                            instance: InstanceFact::of(&inst),
                        })
                        .collect();
                encode(&facts)
            }
        }
    }

    /// Peer side of `CollectInstanceFacts` (#3282): decodes the wire query
    /// (400 when malformed) and answers [`Self::local_instance_facts`] after
    /// the owned-partition Raft fence and projection barrier, so a lagging
    /// owner answers 503 instead of a partial list.
    pub(crate) async fn local_instance_facts_json(
        &self,
        query: Value,
    ) -> Result<Vec<KeyedFact>, (u16, String)> {
        let query: InstanceFactQuery = serde_json::from_value(query)
            .map_err(|e| (400, format!("malformed instance fact query: {e}")))?;
        self.local_instance_facts_with(
            &query,
            self.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
        )
        .await
    }

    /// [`Self::local_instance_facts`] behind `raft_fence` (the owned-partition
    /// Raft fence in production) and the projection barrier.
    pub(crate) async fn local_instance_facts_with(
        &self,
        query: &InstanceFactQuery,
        raft_fence: impl std::future::Future<Output = Result<(), (u16, String)>>,
    ) -> Result<Vec<KeyedFact>, (u16, String)> {
        self.raft_fenced_read_model_projection(raft_fence).await?;
        self.local_instance_facts(query)
    }

    /// The facts for `query` across EVERY owner (#3282): this node's facts
    /// unioned with every peer's `CollectInstanceFacts` answer, deduplicated
    /// by [`FactKey`]. Any peer that is unreachable, does not advertise
    /// `FEATURE_CLUSTER_INSTANCE_COLLECTION`, or cannot answer completely —
    /// and a lagging local owner — fails the whole collection (503), never a
    /// partial total or batch. A single-node deployment reads its own shards
    /// directly, exactly as before.
    pub(crate) async fn cluster_instance_facts<T: DeserializeOwned + FactKey>(
        &self,
        query: InstanceFactQuery,
    ) -> Result<Vec<T>, (u16, String)> {
        let peers = self.engine.peer_nodes();
        let local = if peers.is_empty() {
            self.local_instance_facts(&query)?
        } else {
            self.local_instance_facts_with(
                &query,
                self.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
            )
            .await?
        };
        let decode = |facts: Vec<KeyedFact>, from: &str| -> Result<Vec<T>, (u16, String)> {
            facts
                .into_iter()
                .map(|f| serde_json::from_value(f.fact))
                .collect::<Result<Vec<T>, _>>()
                .map_err(|e| (502, format!("malformed instance facts from {from}: {e}")))
        };
        let mut batches = vec![decode(local, "this node")?];
        if !peers.is_empty() {
            let wire = serde_json::to_value(&query)
                .map_err(|e| (500, format!("instance fact query: {e}")))?;
            for node in peers {
                batches.push(decode(
                    self.peer_instance_facts(node, wire.clone()).await?,
                    &format!("peer {node}"),
                )?);
            }
        }
        Ok(union_facts(batches))
    }

    /// One peer's answer to a `CollectInstanceFacts` query, failing closed.
    /// A peer advertising `FEATURE_PAGED_INSTANCE_FACTS` is walked page by
    /// page (#3411), so no reply exceeds the peer WebSocket message limit; an
    /// older peer answers its whole fact array in one message.
    async fn peer_instance_facts(
        &self,
        node: u32,
        query: Value,
    ) -> Result<Vec<KeyedFact>, (u16, String)> {
        use nano_falcon_protocol::cluster_join::{
            FEATURE_CLUSTER_INSTANCE_COLLECTION, FEATURE_PAGED_INSTANCE_FACTS,
        };
        use nano_falcon_protocol::collection_page::{
            FactPage, PagedCollectError, collect_paged_facts,
        };
        let link = self.peer_link(node).await.map_err(|(_, m)| {
            (
                503,
                format!("cluster instance collection: peer {node} unreachable: {m}"),
            )
        })?;
        if !link.supports(FEATURE_CLUSTER_INSTANCE_COLLECTION) {
            return Err((
                503,
                format!(
                    "cluster instance collection unavailable: peer {node} cannot answer it yet \
                     (rolling upgrade in progress)"
                ),
            ));
        }
        let check = |res: Result<
            nano_server_raft::peer::PeerResult,
            nano_server_raft::peer::PeerError,
        >|
         -> Result<Value, (u16, String)> {
            let res = res.map_err(|e| {
                (
                    503,
                    format!("cluster instance collection from peer {node} failed: {e}"),
                )
            })?;
            if res.status != 200 {
                return Err((
                    503,
                    format!(
                        "cluster instance collection from peer {node} answered {}: {}",
                        res.status,
                        res.body.map(|b| b.to_string()).unwrap_or_default()
                    ),
                ));
            }
            Ok(res.body.unwrap_or(Value::Array(Vec::new())))
        };
        if !link.supports(FEATURE_PAGED_INSTANCE_FACTS) {
            // Legacy whole-array answer: its facts are keyed on decode by
            // the gateway's union, so key 0 is a placeholder never paged on.
            let body = check(link.collect_instance_facts(query, None).await)?;
            let facts: Vec<Value> = serde_json::from_value(body).map_err(|e| {
                (
                    502,
                    format!("malformed instance facts from peer {node}: {e}"),
                )
            })?;
            return Ok(facts
                .into_iter()
                .map(|fact| KeyedFact { key: 0, fact })
                .collect());
        }
        collect_paged_facts(
            nano_server_raft::raft_net::max_cluster_ws_message_bytes(),
            |req| {
                let fut = link.collect_instance_facts(query.clone(), Some(req));
                async {
                    let body = check(fut.await)?;
                    serde_json::from_value::<FactPage>(body).map_err(|e| {
                        (
                            502,
                            format!("malformed instance fact page from peer {node}: {e}"),
                        )
                    })
                }
            },
        )
        .await
        .map_err(|e| match e {
            PagedCollectError::Fetch(err) => err,
            PagedCollectError::Protocol(m) => (
                502,
                format!("cluster instance collection from peer {node}: {m}"),
            ),
        })
    }

    /// Every filter-based process-instance batch selection (#3282): the
    /// instances `filter` matches on EVERY owner under the batch's state and
    /// hierarchy overrides, sorted by key. Fails closed (see
    /// [`Self::cluster_instance_facts`]).
    pub(crate) async fn cluster_batch_selection(
        &self,
        filter: &models::ProcessInstanceFilter,
        state: ProcessInstanceStatePolicy,
        hierarchy: BatchHierarchyPolicy,
        with_incidents: bool,
    ) -> Result<Vec<SelectedInstanceFact>, (u16, String)> {
        let filter = serde_json::to_value(filter)
            .map_err(|e| (500, format!("process instance filter: {e}")))?;
        self.cluster_instance_facts(InstanceFactQuery::BatchSelection {
            filter,
            state: state.into(),
            hierarchy: hierarchy.into(),
            with_incidents,
        })
        .await
    }

    /// [`Self::cluster_batch_selection`] as the selected keys.
    pub(crate) async fn cluster_batch_selection_keys(
        &self,
        filter: &models::ProcessInstanceFilter,
        state: ProcessInstanceStatePolicy,
        hierarchy: BatchHierarchyPolicy,
    ) -> Result<Vec<u64>, (u16, String)> {
        Ok(self
            .cluster_batch_selection(filter, state, hierarchy, false)
            .await?
            .into_iter()
            .map(|f| f.key)
            .collect())
    }
}
