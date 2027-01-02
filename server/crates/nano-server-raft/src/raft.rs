//! Per-partition Raft (stage 3): every partition is a Raft group with a movable
//! leader; a command commits when a quorum of the replica set has the log entry,
//! then applies to the engine. This module wires [openraft] over our existing
//! durable [`Journal`] (the state machine) and — in a later milestone — the
//! Falcon protocol (the network).
//!
//! # Milestone status (RF=1, single voter)
//!
//! This first slice proves the integration end to end for a single-node Raft
//! group: a [`ReplicatedCommand`] flows through `client_write` → the replicated
//! log → [`RaftStateMachine::apply`], which applies it to the partition's
//! [`Journal`] and awaits its durable [`Commit`]. With one voter the quorum is
//! itself, so commit is immediate and the network layer is never exercised.
//!
//! Deliberately **additive**: this does not yet replace the server's
//! [`DeepthiHandle`](crate::deepthi::DeepthiHandle) write path.
//!
//! # Milestone B: crash-durable log (done)
//!
//! [`bootstrap_single_durable`](RaftPartition::bootstrap_single_durable) backs the
//! Raft log with [`RaftLogStore`](crate::raft_logstore::RaftLogStore), an
//! `fsync`-on-append disk log. By the Raft model the **log is the source of
//! truth**: a client-acked command is durable once it is in that log, and a
//! restart replays the durable log back through the (volatile) state machine to
//! reconstruct engine state — so the engine [`Journal`] itself can stay
//! in-memory. [`bootstrap_single`](RaftPartition::bootstrap_single) keeps the
//! original in-memory [`MemLogStore`] for tests that don't need durability.
//!
//! # Milestone C: multi-voter network (done)
//!
//! [`bootstrap_member`](RaftPartition::bootstrap_member) +
//! [`initialize`](RaftPartition::initialize) form an RF>1 group whose replicas
//! exchange AppendEntries/Vote/InstallSnapshot through a
//! [`RaftTransport`](crate::raft_net::RaftTransport) (see [`crate::raft_net`]).
//! The transport is pluggable: the in-process
//! [`LocalCluster`](crate::raft_net::LocalCluster) proves replication + commit
//! across a real 3-voter group, and a falcon-backed carrier mounts the
//! same network onto the cluster WebSocket once the server hosts the Raft groups.
//!
//! # Remaining
//!
//! Leader routing: host the Raft groups in the server, carry the
//! [`RaftTransport`](crate::raft_net::RaftTransport) over the Falcon protocol, and
//! route client writes to the partition leader — replacing the additive
//! [`DeepthiHandle`](crate::deepthi::DeepthiHandle) write path.

// This Raft subsystem (raft / raft_logstore / raft_net) is built up across
// stage-3 milestones and is deliberately *additive*: it is fully exercised by
// its own unit tests but not yet mounted on the server's production write path
// (that lands with leader routing). Until then, several public items are unused
// in a plain `cargo build`, so dead-code is allowed at the module level.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::io::Write as _;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use nano_server_storage::digest::{ChainDigest, EntryDigest, entry_digest_of, journaled_index};
use nano_server_storage::durable_fs::{FileIdentity, ensure_path_names_handle};
use nanobpmn_engine_core::{Command, Event};
use openraft::async_runtime::WatchReceiver;
use openraft::error::{ClientWriteError, RaftError};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftStateMachine,
};
use openraft::{BasicNode, Config, ErrorSubject, ErrorVerb, OptionalSend, RaftSnapshotBuilder};
use serde::{Deserialize, Serialize};

use crate::deepthi::{DeepthiHandle, LifecycleExclusive, LifecycleShared, SnapshotPublishGuard};
use crate::journal::Journal;
use crate::oraft::{
    Entry, EntryPayload, LogId, Membership, Snapshot, SnapshotMeta, StorageError, StoredMembership,
    Vote, err_source,
};
use crate::raft_net::{NullTransport, PartitionNetwork, RaftTransport, SnapshotSendProgress};

/// Raft node id. We key the cluster by the topology's `node_id` (a `u32`),
/// widened to openraft's expected `u64`.
pub type NodeId = u64;

openraft::declare_raft_types!(
    /// The Raft type configuration for a nanobpmn partition group.
    pub RaftConfig:
        D = ReplicatedBatch,
        R = ReplicatedResponse,
        NodeId = NodeId,
        Node = BasicNode,
        AsyncRuntime = TaskRuntime,
);

#[cfg(any(test, feature = "test-hooks"))]
type TaskRuntime = abort_runtime::AbortOnPanicRuntime;
#[cfg(not(any(test, feature = "test-hooks")))]
type TaskRuntime = openraft::TokioRuntime;

/// Tracing target for every event emitted by the `raft` submodules: the
/// pre-split module path, so alerts/filters keyed on
/// `nano_server_raft::raft` keep matching after the module split.
const LOG_TARGET: &str = module_path!();

#[cfg(any(test, feature = "test-hooks"))]
mod abort_runtime;
pub(crate) mod append_timeouts;
mod batch;
mod batcher;
mod caller_gate;
mod capability_activation;
mod command;
mod debug_cut;
mod debug_stall;
mod digest_ledger;
mod discarded_write;
pub(crate) mod election;
mod event_disposal;
mod first_copy;
mod halt;
mod inbound;
mod install;
mod level_purge;
mod live_leader;
mod mem_log;
mod orphan;
mod partition;
mod read_index;
mod registry;
pub(crate) mod replayed_vote;
mod resume_leadership;
mod snapshot_cadence;
mod snapshot_files;
mod state_machine;
mod tuning;

pub use batch::*;
pub use batcher::*;
pub use capability_activation::{
    FEATURE_CAPABILITY_ACTIVATION_LATCH, LATCHABLE_FEATURES, due_activations, first_unknown,
    is_latchable,
};
pub use command::*;
pub use debug_cut::{Cut, DEBUG_CUT_COPY_ENV, cut_copy, debug_copy_limit};
pub use debug_stall::{DEBUG_CORE_RELEASED_LINE, DEBUG_CORE_STALLED_LINE, DEBUG_STALL_CORE_ENV};
pub use digest_ledger::*;
pub use event_disposal::free_off_worker;
pub use first_copy::{LeaderCommit, PartialCopy};
#[cfg(any(test, feature = "test-hooks"))]
pub use halt::InstallBarrier;
pub use halt::{DEBUG_INSTALL_PARKED_LINE, DEBUG_PARK_INSTALL_ENV};
pub use inbound::MAX_OUTSTANDING_INBOUND_RPCS;
pub use install::*;
pub use level_purge::LevelPurge;
pub use live_leader::{named_leader, running_leader};
pub use mem_log::*;
use orphan::*;
pub use partition::*;
pub use read_index::MAX_OUTSTANDING_READ_INDEX_CHECKS;
pub use registry::*;
use snapshot_cadence::spawn_snapshot_cadence;
pub use snapshot_cadence::{
    set_snapshot_logs_multiplier_permille, snapshot_logs_multiplier_permille,
};
pub use snapshot_files::*;
pub use state_machine::*;
pub use tuning::*;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod install_fragment_identity_tests {
    use super::install_fragments;

    /// #2701 review: the fragmenter stamps the typed identity flag on EVERY
    /// slice of an `IdentityChanged` record and on none of any other record,
    /// so the transport never classifies a fragment from its bytes.
    #[test]
    fn every_slice_carries_the_records_typed_identity_flag() {
        use nanobpmn_engine_core::Event;
        use nanobpmn_engine_core::identity::IdentityRecord;
        let id = Event::IdentityChanged {
            revision: 0,
            record: IdentityRecord::Initialized,
        };
        let other = Event::DeploymentInstallFragmentStaged {
            unit: 1,
            seq: 0,
            bytes: r#"{"IdentityChanged":{"id":"x"}}"#.repeat(40),
            identity: false,
            model_capabilities: Vec::new(),
            revision: false,
        };
        for (event, want) in [(id, true), (other, false)] {
            let mut pieces = None;
            for limit in 300..4096u64 {
                if let Some(p) = install_fragments(&event, limit) {
                    pieces = Some(p);
                    break;
                }
            }
            let pieces = pieces.expect("some limit fragments the record");
            assert!(!pieces.is_empty());
            assert!(pieces.iter().all(|p| p.identity == want), "{event:?}");
        }
    }
    /// #2803 review: the fragmenter stamps the typed revision flag on EVERY
    /// slice of a record carrying identity revisions and on none of an
    /// unstamped one, so a fragmented stamped sync still requires
    /// `identity-revision-v1` from the peer.
    #[test]
    fn every_slice_carries_the_records_typed_revision_flag() {
        use nanobpmn_engine_core::Event;
        use nanobpmn_engine_core::identity::IdentityRecord;
        let record = |revision| Event::IdentityChanged {
            revision,
            record: IdentityRecord::Initialized,
        };
        for (event, want) in [(record(5), true), (record(0), false)] {
            let mut pieces = None;
            for limit in 300..4096u64 {
                if let Some(p) = install_fragments(&event, limit)
                    && p.len() > 1
                {
                    pieces = Some(p);
                    break;
                }
            }
            let pieces = pieces.expect("some limit fragments the record");
            assert!(pieces.iter().all(|p| p.revision == want), "{event:?}");
        }
    }
}

/// On-disk format pin (#111) for `current-snapshot.json`: the golden is the
/// exact form the openraft 0.9.24 build writes, so an openraft upgrade that
/// changes `LogId`/`StoredMembership` serialization fails here before a node
/// reopens its snapshot pointer.
#[cfg(test)]
mod snapshot_ptr_format_compat_tests {
    use super::*;

    const PTR: &str = r#"{"file":"snap-3-2-77-0.bin","last_log_id":{"leader_id":{"term":3,"node_id":2},"index":77},"last_membership":{"log_id":{"leader_id":{"term":3,"node_id":2},"index":7},"membership":{"configs":[[1,2,3]],"nodes":{"1":{"addr":"a:1"},"2":{"addr":"b:2"},"3":{"addr":"c:3"}}}},"snapshot_id":"3-2-77-0"}"#;
    const PTR_EMPTY: &str = r#"{"file":"snap-0.bin","last_log_id":null,"last_membership":{"log_id":null,"membership":{"configs":[],"nodes":{}}},"snapshot_id":"--0"}"#;

    #[test]
    fn snapshot_pointer_json_is_stable() {
        for golden in [PTR, PTR_EMPTY] {
            let decoded: PersistedSnapshotPtr = serde_json::from_str(golden)
                .unwrap_or_else(|e| panic!("golden no longer decodes: {e}\n{golden}"));
            assert_eq!(serde_json::to_string(&decoded).unwrap(), golden);
        }
    }

    /// openraft 0.10 has no `SnapshotMeta::snapshot_id` (#3399): the id the
    /// pointer still records keeps the pre-0.10 `<term>-<node>-<index>` shape.
    #[test]
    fn written_snapshot_id_keeps_the_pre_0_10_shape() {
        let decoded: PersistedSnapshotPtr = serde_json::from_str(PTR).unwrap();
        let meta = SnapshotMeta {
            last_log_id: decoded.last_log_id,
            last_membership: decoded.last_membership,
        };
        assert_eq!(snapshot_id_of(&meta), "3-2-77");
        assert_eq!(snapshot_id_of(&SnapshotMeta::default()), "--");
    }
}

/// The leader commit an AppendEntries proves (#3723): only one Raft accepted
/// (`Success`/`PartialSuccess`). A rejected request (`HigherVote` from a stale
/// leader or superseded lineage, or a log `Conflict`) proves nothing.
fn accepted_leader_commit<T>(
    leader_commit: Option<T>,
    resp: &crate::raft_net::RaftRpcResponse,
) -> Option<T> {
    match resp {
        crate::raft_net::RaftRpcResponse::AppendEntries(
            crate::raft_net::AppendEntriesResponse::Success
            | crate::raft_net::AppendEntriesResponse::PartialSuccess(_),
        ) => leader_commit,
        _ => None,
    }
}

/// A member awaits the leader's state (#3723) while it is a recovery receiver,
/// or, until it has latched `caught_up`: a leader until it has applied an
/// entry of its own term; any other member until it has seen an accepted
/// leader commit and applied through it. `applied` and `leader_commit` are
/// `index + 1` (`0` = none). Restored or snapshot-first state with no accepted
/// AppendEntries yet (`leader_commit == 0`) is NOT authoritative. A `defunct`
/// member (Raft `Shutdown`, or divergence-latched) always awaits, even past
/// the catch-up latch: it no longer applies the leader's log.
fn awaiting_leader_state(
    defunct: bool,
    recovering: bool,
    caught_up: bool,
    leader_applied_own_term: bool,
    applied: u64,
    leader_commit: u64,
) -> bool {
    if defunct || recovering {
        return true;
    }
    if caught_up || leader_applied_own_term {
        return false;
    }
    leader_commit == 0 || applied < leader_commit
}

#[cfg(test)]
mod leader_log_retry_tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use openraft::LogId;
    use openraft::error::{ChangeMembershipError, ClientWriteError, ForwardToLeader, RaftError};
    use openraft::errors::UncommittedLeaderLog;

    use super::*;

    fn uncommitted() -> RaftError<RaftConfig, ClientWriteError<RaftConfig>> {
        RaftError::APIError(ClientWriteError::ChangeMembershipError(
            ChangeMembershipError::UncommittedLeaderLog(UncommittedLeaderLog {
                committed: None,
                leader_log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
            }),
        ))
    }

    #[test]
    fn classifies_only_uncommitted_leader_log() {
        assert!(is_uncommitted_leader_log(&uncommitted()));
        let fwd = ClientWriteError::ForwardToLeader(ForwardToLeader::empty());
        let fwd = RaftError::<RaftConfig, _>::APIError(fwd);
        assert!(!is_uncommitted_leader_log(&fwd));
    }

    /// A membership change proposed before a new leader commits its blank log
    /// (openraft 0.10 rejects it) succeeds once the log commits, instead of
    /// failing the caller.
    #[tokio::test]
    async fn retries_until_the_leader_log_commits() {
        let calls = AtomicU32::new(0);
        let r = retry_while_leader_log_uncommitted(|| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move { if n < 3 { Err(uncommitted()) } else { Ok(n) } }
        })
        .await;
        assert_eq!(r.ok(), Some(3));
    }

    /// Any other error is returned at once, not retried.
    #[tokio::test]
    async fn does_not_retry_other_errors() {
        let calls = AtomicU32::new(0);
        let r = retry_while_leader_log_uncommitted::<RaftConfig, (), _, _>(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            async {
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(
                    ForwardToLeader::empty(),
                )))
            }
        })
        .await;
        assert!(r.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
mod awaiting_leader_state_tests {
    use super::{accepted_leader_commit, awaiting_leader_state};
    use crate::raft_net::AppendEntriesResponse;
    use crate::raft_net::RaftRpcResponse;

    #[test]
    fn fresh_or_recovering_receivers_await_leader_state() {
        assert!(awaiting_leader_state(false, false, false, false, 0, 0));
        assert!(awaiting_leader_state(false, true, false, false, 0, 0));
        assert!(awaiting_leader_state(false, true, true, true, 5, 5));
    }

    #[test]
    fn restored_or_snapshot_first_follower_awaits_a_leader_commit() {
        // Restart before any RPC, or a snapshot delivered before the first
        // AppendEntries: applied > 0 but no leader commit accepted yet.
        assert!(awaiting_leader_state(false, false, false, false, 1, 0));
        assert!(awaiting_leader_state(false, false, false, false, 500, 0));
    }

    #[test]
    fn leader_is_confirmed_by_applying_its_own_term() {
        assert!(!awaiting_leader_state(false, false, false, true, 7, 0));
        assert!(awaiting_leader_state(false, false, false, false, 7, 0));
    }

    #[test]
    fn receiver_paused_between_catch_up_batches_still_awaits() {
        assert!(awaiting_leader_state(false, false, false, false, 1, 10));
        assert!(awaiting_leader_state(false, false, false, false, 9, 10));
        assert!(!awaiting_leader_state(false, false, false, false, 10, 10));
    }

    #[test]
    fn defunct_member_awaits_even_after_catch_up_latch() {
        // Shutdown or divergence-latched: never authoritative, latched or not.
        assert!(awaiting_leader_state(true, false, true, false, 10, 10));
        assert!(awaiting_leader_state(true, false, false, true, 10, 10));
        assert!(awaiting_leader_state(true, false, true, true, 7, 0));
    }

    #[test]
    fn caught_up_latch_tolerates_normal_follower_lag() {
        assert!(!awaiting_leader_state(false, false, true, false, 9, 10));
    }

    #[test]
    fn only_accepted_append_entries_record_commit_evidence() {
        let ae = |r| RaftRpcResponse::AppendEntries(r);
        assert_eq!(
            accepted_leader_commit(Some(9), &ae(AppendEntriesResponse::Success)),
            Some(9)
        );
        assert_eq!(
            accepted_leader_commit(Some(9), &ae(AppendEntriesResponse::PartialSuccess(None))),
            Some(9)
        );
        assert_eq!(
            accepted_leader_commit(Some(9), &ae(AppendEntriesResponse::Conflict(None))),
            None
        );
        assert_eq!(
            accepted_leader_commit(
                Some(9),
                &ae(AppendEntriesResponse::HigherVote(crate::oraft::Vote::new(
                    1, 0
                )))
            ),
            None
        );
    }
}
