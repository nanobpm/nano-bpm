//! openraft 0.10 type aliases pinned to [`RaftConfig`] (issue #3399).
//!
//! openraft 0.10 parameterises its data types by the committed leader id and
//! membership type instead of `NodeId`/`Node`. These concrete aliases keep the
//! crate's call sites on one canonical spelling, so the type config is the
//! single source of truth for every openraft type the crate names.

use openraft::alias;

use crate::raft::RaftConfig;

/// A log id (`{leader_id: {term, node_id}, index}` on the wire).
pub type LogId = alias::LogIdOf<RaftConfig>;
/// The committed leader id carried in a [`LogId`].
pub type CommittedLeaderId = alias::CommittedLeaderIdOf<RaftConfig>;
/// A persisted vote.
pub type Vote = alias::VoteOf<RaftConfig>;
/// A replicated log entry.
pub type Entry = alias::EntryOf<RaftConfig>;
/// A log entry payload.
pub type EntryPayload = alias::EntryPayloadOf<RaftConfig>;
/// A membership config.
pub type Membership = alias::MembershipOf<RaftConfig>;
/// A membership config with the log id it was stored at.
pub type StoredMembership = alias::StoredMembershipOf<RaftConfig>;
/// Snapshot metadata.
pub type SnapshotMeta = alias::SnapshotMetaOf<RaftConfig>;
/// A storage error.
pub type StorageError = openraft::StorageError<RaftConfig>;

/// Wraps any error as the configured storage-error source.
pub fn err_source<E: std::error::Error + 'static>(e: &E) -> alias::ErrorSourceOf<RaftConfig> {
    openraft::errors::ErrorSource::from_error(e)
}

/// A partition snapshot, streamed from the file-backed snapshot data.
pub type Snapshot = alias::SnapshotOf<RaftConfig, crate::raft::SnapshotFile>;
/// A partition Raft handle.
pub type Raft = openraft::Raft<RaftConfig, std::sync::Arc<crate::raft::PartitionStateMachine>>;

/// The raft state the core shows to `with_raft_state`.
pub type RaftState = openraft::RaftState<RaftConfig>;

/// Builds a committed leader id (`{term, node_id}` on the wire). openraft 0.10
/// moved the constructor onto the `RaftLeaderId` trait; this is the one call
/// site that names it.
pub fn leader_id(term: u64, node_id: crate::raft::NodeId) -> CommittedLeaderId {
    <CommittedLeaderId as openraft::vote::RaftLeaderId>::new(term, node_id)
}
