//! Chunking deployment installs into replicated batches.

use super::*;

/// One [`Command::InstallDeployment`] batch built by
/// [`chunk_install_deployment`]: its records and where it sits in its unit
/// (#2387). Proposed in order; a staged unit publishes only on its `Commit`.
#[derive(Debug, Clone, PartialEq)]
pub struct InstallBatch {
    pub events: Vec<nanobpmn_engine_core::Event>,
    pub stage: nanobpmn_engine_core::InstallStage,
    /// A slice of one near-limit record's JSON (#2420), carried instead of
    /// whole records.
    pub fragment: Option<nanobpmn_engine_core::InstallFragment>,
}

impl InstallBatch {
    /// The command proposing this batch.
    pub fn command(&self) -> Command {
        Command::InstallDeployment {
            events: self.events.clone(),
            stage: self.stage,
            fragment: self.fragment.clone(),
        }
    }
}

/// Splits ordered deployment records into consecutive
/// [`Command::InstallDeployment`] batches whose replicated entry each fits
/// `limit` as [`admit_submission`] measures it (#2284).
///
/// Each batch applies — and publishes — atomically. Records are grouped by
/// [`install_group`] (same deployment key, or for a key-less DMN seed the
/// same DRG), groups keep their first-appearance order and each group keeps
/// its internal order (a DRG still precedes its decisions). The seed leads
/// with suspension records, so they land no later than the versions they
/// govern. Groups whose seed spans interleave are merged into one unit kept
/// in seed order (#2284 round 10). Whole units are packed greedily into
/// [`InstallStage::Publish`](nanobpmn_engine_core::InstallStage::Publish)
/// batches.
///
/// **A unit too large for one batch is STAGED, never published piecemeal**
/// (#2387): an interleaved unit over the limit, or a (legacy) deployment that
/// alone exceeds it — which deploy admission ([`oversized_install_record`])
/// refuses for every new deployment — is cut record by record in seed order
/// into a `Begin`, `Continue`…, `Commit` run. The receiving partition stages
/// every batch but the last and publishes the whole unit when the `Commit`
/// commits, so a create landing between two commits can observe neither a
/// caller ahead of its callee nor a process ahead of its own deployment's
/// records — whichever way the unit is cut. The bound is computed per
/// record from the same two measures admission takes the max of — the exact
/// serialized length and the `approx_bytes` estimate — plus the empty
/// envelope at the batch's stage, so a batch built here is never rejected
/// for size.
pub fn chunk_install_deployment(
    events: Vec<nanobpmn_engine_core::Event>,
    limit: u64,
) -> Vec<InstallBatch> {
    chunk_install_deployment_for(events, limit, true, false, false)
}

/// [`chunk_install_deployment`] on either side of the staging upgrade
/// boundary (#2387). `staging` is `true` only once every cluster member
/// advertises
/// [`FEATURE_STAGED_DEPLOYMENT_INSTALL`](nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL);
/// below it the SAME cut is proposed in the previous format — every batch a
/// [`Publish`](nanobpmn_engine_core::InstallStage::Publish) one, as a
/// pre-#2387 replica understands — so a mixed-version cluster never sees a
/// staged entry. A staged batch's envelope is never smaller than a
/// `Publish` one's, so the downgraded batches still fit `limit`.
///
/// `marker` (#2423, only meaningful with `staging`) is `true` once every
/// member advertises
/// [`FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER`](nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER):
/// the staged run is proposed in the marker-published family
/// (`MarkedBegin`, `MarkedContinue`…, `MarkedCommit`), whose commit journals
/// one small `DeploymentInstallCommitted` instead of re-emitting the unit,
/// so the unit is not bounded by one atomic journal frame. Below it the
/// legacy (re-emitting) staged family is proposed. The cut is identical;
/// [`staged_install_envelope_bytes`] measures both families.
///
/// `fragments` (#2420, only meaningful with `staging` and `marker`) is
/// `true` once every member advertises
/// [`FEATURE_DEPLOYMENT_INSTALL_FRAGMENT`](nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_INSTALL_FRAGMENT):
/// a staged record too large for a staged batch on its own (it fits a
/// `Publish` batch, whose envelope is narrower, but not the staged one) is
/// cut into [`InstallFragment`](nanobpmn_engine_core::InstallFragment)s of
/// its serialized JSON across consecutive batches of its unit, which the
/// partition reassembles before staging it. The unit still publishes only
/// through its marker, so no partial record or unit is ever visible.
pub fn chunk_install_deployment_for(
    events: Vec<nanobpmn_engine_core::Event>,
    limit: u64,
    staging: bool,
    marker: bool,
    fragments: bool,
) -> Vec<InstallBatch> {
    let fragments = staging && marker && fragments;
    let mut batches = chunk_install_deployment_staged(events, limit, fragments);
    for batch in &mut batches {
        batch.stage = if staging {
            batch.stage.with_marker(marker)
        } else {
            nanobpmn_engine_core::InstallStage::Publish
        };
    }
    batches
}

pub(super) fn chunk_install_deployment_staged(
    events: Vec<nanobpmn_engine_core::Event>,
    limit: u64,
    fragments: bool,
) -> Vec<InstallBatch> {
    use nanobpmn_engine_core::InstallStage;
    let (env_exact, env_approx) = install_envelope_bytes(InstallStage::Publish);
    let staged_env = staged_install_envelope_bytes();
    // Group by deployment, in first-appearance order.
    let mut index: std::collections::HashMap<InstallGroup, usize> =
        std::collections::HashMap::new();
    let mut raw: Vec<Vec<(usize, nanobpmn_engine_core::Event, u64, u64)>> = Vec::new();
    for (i, event) in events.into_iter().enumerate() {
        let (e_exact, e_approx) = install_record_bytes(&event);
        let slot = *index.entry(install_group(&event, i)).or_insert_with(|| {
            raw.push(Vec::new());
            raw.len() - 1
        });
        if let Some(group) = raw.get_mut(slot) {
            group.push((i, event, e_exact, e_approx));
        }
    }
    // Interleaved groups merge into one atomic unit (#2284 round 10): if a
    // group's seed span `[first, last]` overlaps a later group's, publishing
    // either whole group first would expose a record before something the
    // seed placed ahead of it (e.g. `[form(D2), callee(D1), caller(D2)]`
    // would publish the caller before its callee). Merging overlapping spans
    // and keeping seed order inside each unit means every batch boundary is a
    // prefix cut of the seed, so the seed's dependency order is preserved.
    // A merged unit that cannot fit one batch is cut per record in seed
    // order: dependency order outranks keeping its deployments whole.
    type Rec = (usize, nanobpmn_engine_core::Event, u64, u64);
    let mut units: Vec<Vec<Vec<Rec>>> = Vec::new();
    let mut unit_last = 0usize;
    for group in raw {
        let first = group.first().map_or(0, |r| r.0);
        let last = group.last().map_or(0, |r| r.0);
        match units.last_mut() {
            Some(unit) if first <= unit_last => unit.push(group),
            _ => units.push(vec![group]),
        }
        unit_last = unit_last.max(last);
    }
    // A unit is either packed whole, or (too large for one batch) staged.
    type Sized = (nanobpmn_engine_core::Event, u64, u64);
    let mut packables: Vec<(Vec<Sized>, bool)> = Vec::new();
    for unit in units {
        let (u_exact, u_approx) = unit.iter().flatten().fold((0u64, 0u64), |(x, a), r| {
            (x.saturating_add(r.2), a.saturating_add(r.3))
        });
        let strip = |g: Vec<Rec>| g.into_iter().map(|(_, e, x, a)| (e, x, a)).collect();
        if unit.len() > 1 {
            // Interleaved groups publish together, in seed order: whole when
            // they fit one batch, else staged (#2387).
            let fits = env_exact.saturating_add(u_exact) <= limit
                && env_approx.saturating_add(u_approx) <= limit;
            let mut merged: Vec<Rec> = unit.into_iter().flatten().collect();
            merged.sort_by_key(|r| r.0);
            packables.push((strip(merged), !fits));
        } else {
            packables.extend(unit.into_iter().map(|g| (strip(g), false)));
        }
    }
    let mut batches: Vec<InstallBatch> = Vec::new();
    let publish = |events: Vec<nanobpmn_engine_core::Event>| InstallBatch {
        events,
        stage: InstallStage::Publish,
        fragment: None,
    };
    let mut current = Vec::new();
    let (mut exact, mut approx) = (env_exact, env_approx);
    for (group, stage_it) in packables {
        let (g_exact, g_approx) = group.iter().fold((0u64, 0u64), |(x, a), (_, e, p)| {
            (x.saturating_add(*e), a.saturating_add(*p))
        });
        if !stage_it {
            // Conservative (per-record) accounting packs groups together.
            if exact.saturating_add(g_exact) <= limit && approx.saturating_add(g_approx) <= limit {
                exact = exact.saturating_add(g_exact);
                approx = approx.saturating_add(g_approx);
                current.extend(group.into_iter().map(|(e, _, _)| e));
                continue;
            }
            if !current.is_empty() {
                batches.push(publish(std::mem::take(&mut current)));
                (exact, approx) = (env_exact, env_approx);
            }
            if env_exact.saturating_add(g_exact) <= limit
                && env_approx.saturating_add(g_approx) <= limit
            {
                exact = exact.saturating_add(g_exact);
                approx = approx.saturating_add(g_approx);
                current.extend(group.into_iter().map(|(e, _, _)| e));
                continue;
            }
            // The group alone, measured EXACTLY as admission (and deploy-time
            // [`oversized_install_record`]) measures it: its own batch.
            let records: Vec<_> = group.iter().map(|(e, _, _)| e.clone()).collect();
            let item = ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: records.clone(),
                    stage: InstallStage::Publish,
                    fragment: None,
                },
                u64::MAX,
            );
            if submission_bytes(&item) <= limit {
                batches.push(publish(records));
                continue;
            }
            // An oversized (legacy) group: staged like an over-limit unit.
        }
        // A staged unit (#2387): cut per record in seed order onto fresh
        // batches (no other unit shares them), published only by the last.
        if !current.is_empty() {
            batches.push(publish(std::mem::take(&mut current)));
        }
        let first = batches.len();
        let unit = install_unit_id(install_attempt_nonce(), &group);
        let (mut sx, mut sa) = staged_env;
        for (event, e_exact, e_approx) in group {
            // A record too large for a staged batch on its own (#2420): its
            // JSON rides in fragments on batches of their own.
            let alone_over = staged_env.0.saturating_add(e_exact) > limit
                || staged_env.1.saturating_add(e_approx) > limit;
            let pieces = if fragments && alone_over {
                install_fragments(&event, limit)
            } else {
                None
            };
            if let Some(pieces) = pieces {
                if !current.is_empty() {
                    batches.push(InstallBatch {
                        events: std::mem::take(&mut current),
                        stage: InstallStage::Continue { unit, seq: 0 },
                        fragment: None,
                    });
                }
                for fragment in pieces {
                    batches.push(InstallBatch {
                        events: Vec::new(),
                        stage: InstallStage::Continue { unit, seq: 0 },
                        fragment: Some(fragment),
                    });
                }
                (sx, sa) = staged_env;
                continue;
            }
            let over = sx.saturating_add(e_exact) > limit || sa.saturating_add(e_approx) > limit;
            if !current.is_empty() && over {
                batches.push(InstallBatch {
                    events: std::mem::take(&mut current),
                    // Renumbered below, once the run's length is known.
                    stage: InstallStage::Continue { unit, seq: 0 },
                    fragment: None,
                });
                (sx, sa) = staged_env;
            }
            sx = sx.saturating_add(e_exact);
            sa = sa.saturating_add(e_approx);
            current.push(event);
        }
        // A fragment never rides the commit (the partition refuses it), so
        // a run ending in one commits through an empty batch.
        let ends_in_fragment =
            batches.last().is_some_and(|b| b.fragment.is_some()) && batches.len() > first;
        if !current.is_empty() || ends_in_fragment || batches.len() == first {
            batches.push(InstallBatch {
                events: std::mem::take(&mut current),
                stage: InstallStage::Commit { unit, seq: 0 },
                fragment: None,
            });
        }
        (exact, approx) = (env_exact, env_approx);
        let staged = batches.get_mut(first..).unwrap_or_default();
        if let [only] = staged {
            // One batch after all: nothing to stage.
            only.stage = InstallStage::Publish;
        } else {
            // Each batch carries its position, so the partition accepts only
            // the unit's next batch: a delayed or duplicated proposal never
            // publishes a partial unit (#2387).
            let last = staged.len().saturating_sub(1);
            for (pos, batch) in staged.iter_mut().enumerate() {
                let seq = pos as u64;
                batch.stage = if pos == 0 {
                    InstallStage::Begin { unit }
                } else if pos == last {
                    InstallStage::Commit { unit, seq }
                } else {
                    InstallStage::Continue { unit, seq }
                };
            }
        }
    }
    if !current.is_empty() {
        batches.push(publish(current));
    }
    batches
}

/// Cuts one near-limit record's serialized JSON into the
/// [`InstallFragment`](nanobpmn_engine_core::InstallFragment)s of a staged
/// run (#2420), each sized so its batch — at the widest marker-published
/// envelope, in BOTH admission measures (the exact serialized length, with
/// the fragment's JSON escaping, and `approx_bytes`) — fits `limit`. Cuts
/// fall on char boundaries, so every fragment is a valid string; the last
/// one is flagged. `None` when not even a one-char fragment fits.
pub(super) fn install_fragments(
    event: &nanobpmn_engine_core::Event,
    limit: u64,
) -> Option<Vec<nanobpmn_engine_core::InstallFragment>> {
    use nanobpmn_engine_core::{InstallFragment, InstallStage};
    let json = serde_json::to_string(event).ok()?;
    let identity = matches!(event, nanobpmn_engine_core::Event::IdentityChanged { .. });
    // #2750: every slice carries its typed record's model-shape capabilities,
    // so the transport gates a fragment-only batch like the whole record.
    let model_capabilities: Vec<String> =
        nanobpmn_engine_core::model_capability::event_model_capabilities(
            event,
            nanobpmn_engine_core::model_capability::element_kind_capability,
        )
        .into_iter()
        .map(str::to_string)
        .collect();
    let revision = event.carries_identity_revision();
    let empty = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: Vec::new(),
            stage: InstallStage::MarkedContinue {
                unit: u64::MAX,
                seq: u64::MAX,
            },
            fragment: Some(InstallFragment {
                bytes: String::new(),
                last: true,
                identity: true,
                model_capabilities: model_capabilities.clone(),
                revision: true,
            }),
        },
        u64::MAX,
    );
    let (env_exact, env_approx) = (serialized_len(&empty), empty.approx_bytes());
    let budget_exact = limit.checked_sub(env_exact)?;
    let budget_approx = limit.checked_sub(env_approx)?;
    let mut pieces = Vec::new();
    let mut start = 0usize;
    let (mut exact, mut raw) = (0u64, 0u64);
    for (i, c) in json.char_indices() {
        let c_exact = json_escaped_len(c);
        let c_raw = c.len_utf8() as u64;
        if exact.saturating_add(c_exact) > budget_exact || raw.saturating_add(c_raw) > budget_approx
        {
            if i == start {
                return None;
            }
            pieces.push(InstallFragment {
                bytes: json.get(start..i)?.to_string(),
                last: false,
                identity,
                model_capabilities: model_capabilities.clone(),
                revision,
            });
            start = i;
            (exact, raw) = (0, 0);
            if c_exact > budget_exact || c_raw > budget_approx {
                return None;
            }
        }
        exact = exact.saturating_add(c_exact);
        raw = raw.saturating_add(c_raw);
    }
    pieces.push(InstallFragment {
        bytes: json.get(start..)?.to_string(),
        last: true,
        identity,
        model_capabilities,
        revision,
    });
    Some(pieces)
}

/// The length of `c` inside a JSON string as `serde_json` writes it.
pub(super) fn json_escaped_len(c: char) -> u64 {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8() as u64,
    }
}

/// A fresh nonce for one staging ATTEMPT (#2387): two reconciler runs of an
/// identical seed must not share a unit id, or `A.Begin, A.Continue,
/// B.Begin, A.Commit` would publish A's tail over B's partial buffer. Unique
/// per process (a counter) and across nodes/restarts (wall clock and pid
/// mixed in). Only the proposer draws it; the id is replicated in the
/// command, so apply stays deterministic.
pub(super) fn install_attempt_nonce() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or_default();
    let mut z =
        nanos ^ (u64::from(std::process::id()) << 32) ^ n.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The id of a staged install unit (#2387): FNV-1a over the attempt `nonce`
/// and the canonical JSON of every record, so every batch of one attempt
/// carries the same id and the receiving partition refuses a batch of any
/// other unit — or of another attempt at the same unit. Never `0` (no unit).
pub(super) fn install_unit_id(
    nonce: u64,
    records: &[(nanobpmn_engine_core::Event, u64, u64)],
) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in nonce.to_le_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    for (event, _, _) in records {
        let bytes = serde_json::to_vec(event).unwrap_or_default();
        for b in bytes.iter().chain(b"\n") {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
    }
    h.max(1)
}

/// The unit [`chunk_install_deployment`] publishes atomically (#2284 round
/// 8): in one batch, or — when it (or the interleaved unit it belongs to) is
/// too large for one — staged across batches and published by the last
/// (#2387).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum InstallGroup {
    /// Every record of one deployment (its non-zero deployment key).
    Deployment(u64),
    /// A key-less (`deployment_key: 0`) DRG and its decisions, as the
    /// reconciliation seed emits them.
    Drg(u64),
    /// Any other record, on its own (by input position).
    Solo(usize),
}

pub(super) fn install_group(event: &nanobpmn_engine_core::Event, position: usize) -> InstallGroup {
    use nanobpmn_engine_core::Event as E;
    match event {
        E::ProcessDeployed { deployment_key, .. }
        | E::FormDeployed { deployment_key, .. }
        | E::GenericResourceDeployed { deployment_key, .. }
        | E::DecisionRequirementsDeployed { deployment_key, .. }
        | E::DecisionDeployed { deployment_key, .. }
            if *deployment_key != 0 =>
        {
            InstallGroup::Deployment(*deployment_key)
        }
        E::DecisionRequirementsDeployed {
            decision_requirements_key,
            ..
        }
        | E::DecisionDeployed {
            decision_requirements_key,
            ..
        } => InstallGroup::Drg(*decision_requirements_key),
        _ => InstallGroup::Solo(position),
    }
}

/// The empty [`Command::InstallDeployment`] envelope, in both admission
/// measures (exact serialized length, `approx_bytes`).
pub(super) fn install_envelope_bytes(stage: nanobpmn_engine_core::InstallStage) -> (u64, u64) {
    let empty = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: Vec::new(),
            stage,
            fragment: None,
        },
        u64::MAX,
    );
    (serialized_len(&empty), empty.approx_bytes())
}

/// The widest empty envelope of a STAGED install batch (#2387), in both
/// admission measures: a staged batch's envelope also carries its stage, so
/// measure the widest (`u64::MAX` unit and position). The single source of
/// truth for the chunker's staged bound and deploy admission's per-record
/// check ([`oversized_install_record`]).
pub(super) fn staged_install_envelope_bytes() -> (u64, u64) {
    use nanobpmn_engine_core::InstallStage;
    [
        InstallStage::Begin { unit: u64::MAX },
        InstallStage::Continue {
            unit: u64::MAX,
            seq: u64::MAX,
        },
        InstallStage::Commit {
            unit: u64::MAX,
            seq: u64::MAX,
        },
    ]
    .into_iter()
    // Both publication families (#2423): the marker-published one names
    // longer variants, so its envelope is the wider.
    .flat_map(|stage| [stage, stage.with_marker(true)])
    .map(install_envelope_bytes)
    .fold((0u64, 0u64), |(x, a), (ex, ea)| (x.max(ex), a.max(ea)))
}

/// One record's contribution to an install batch, in both admission measures.
pub(super) fn install_record_bytes(event: &nanobpmn_engine_core::Event) -> (u64, u64) {
    // `+ 1` for the array separator.
    let exact = serde_json::to_vec(event).map_or(u64::MAX, |v| v.len() as u64 + 1);
    let approx = Command::InstallDeployment {
        events: vec![event.clone()],
        stage: nanobpmn_engine_core::InstallStage::Publish,
        fragment: None,
    }
    .approx_bytes();
    // #2827: a batch holding a policy record is stamped with the
    // enforcement-policy cluster version, which neither the empty envelope
    // nor the bare record measures. Charge it to the record (once per
    // carrying record, an upper bound) in both measures, so a batch that
    // passes chunk sizing also passes Raft admission.
    let stamp = if event.carries_enforcement_policy() {
        AUTHZ_ENFORCEMENT_POLICY_CLUSTER_VERSION_FIELD_BYTES
    } else {
        0
    } + if event.carries_receive_task() {
        // #2751: likewise the receive-task cluster version.
        RECEIVE_TASK_CLUSTER_VERSION_FIELD_BYTES
    } else {
        0
    };
    // #2803: likewise the identity-revision cluster version.
    let stamp = stamp.saturating_add(if event.carries_identity_revision() {
        IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES
    } else {
        0
    });
    // #4730: likewise the cluster version of a stamped model shape.
    let shapes = nanobpmn_engine_core::model_capability::event_model_capabilities(
        event,
        nanobpmn_engine_core::model_capability::element_kind_capability,
    );
    let stamp = stamp.saturating_add(
        if model_shape_cluster_version(&shapes) == CLUSTER_VERSION_BASE {
            0
        } else {
            MODEL_SHAPE_CLUSTER_VERSION_FIELD_BYTES
        },
    );
    (exact.saturating_add(stamp), approx.saturating_add(stamp))
}

/// The bound of a deployment that could never be installed into another
/// partition's log (#2284): its deployment records together in ONE
/// [`Command::InstallDeployment`] envelope — the atomic unit
/// [`chunk_install_deployment`] keeps whole when it can (round 8) — would
/// exceed `limit` as [`admit_submission`] measures it, so every fan-out and
/// reconcile would have to stage it across batches (#2387). `headroom` is added per record to
/// cover key/version digits differing between a dry run and the real deploy.
/// Returns that bound in bytes. Deploy admission calls this BEFORE partition 0
/// commits, so such a deployment is refused instead of being stranded on
/// partition 0 or published piecemeal.
pub fn oversized_install_record(
    events: &[nanobpmn_engine_core::Event],
    limit: u64,
    headroom: u64,
) -> Option<u64> {
    let records: Vec<_> = events
        .iter()
        .filter(|e| e.is_deployment())
        .cloned()
        .collect();
    if records.is_empty() {
        return None;
    }
    let count = records.len() as u64;
    let mut staged_need = 0u64;
    // Each record must ALSO fit a staged batch on its own (#2387): a unit
    // that is interleaved with another or re-cut by the chunker may stage any
    // record alone, and a record that fits a `Publish` envelope but not the
    // wider staged one would leave its unit stuck staged forever.
    let (sx, sa) = staged_install_envelope_bytes();
    for event in &records {
        let (e_exact, e_approx) = install_record_bytes(event);
        let one = sx
            .saturating_add(e_exact)
            .max(sa.saturating_add(e_approx))
            .saturating_add(headroom);
        staged_need = staged_need.max(one);
    }
    // Measure exactly as admission does.
    let item = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: records,
            stage: nanobpmn_engine_core::InstallStage::Publish,
            fragment: None,
        },
        u64::MAX,
    );
    let need = submission_bytes(&item)
        .saturating_add(headroom.saturating_mul(count))
        .max(staged_need);
    (need > limit).then_some(need)
}

/// The size of `command` as [`admit_submission`] measures it, when that
/// exceeds `limit` (#2815): such a command could never be proposed, so the
/// caller refuses it as a permanent size refusal BEFORE proposing instead of
/// surfacing the batcher's untyped (retryable-looking) propose error. Sized
/// with the widest timestamp and the authenticated `caller` the propose will
/// replicate next to it ([`ReplicatedCommand::caller`]), so it never
/// under-measures the real proposal: an attributed command near the limit is
/// refused here, not by admission.
pub fn oversized_replicated_command(
    command: &Command,
    caller: Option<nanobpmn_engine_core::CallerClaims>,
    limit: u64,
) -> Option<u64> {
    let mut item = ReplicatedCommand::new(command.clone(), u64::MAX);
    item.caller = caller;
    let need = submission_bytes(&item);
    (need > limit).then_some(need)
}
