//! The cross-partition distribution guard as a pure kernel (#3606): the
//! decisions behind ordered, durable distribution of partition-0
//! configuration records (cluster variables, global task listeners) to every
//! other partition.
//!
//! Partition 0 is the sole authority. Every authoritative create / update /
//! delete there is stamped with a fresh, monotonic **revision**
//! ([`next_revision`]). The copies fanned out to the other partitions carry
//! that revision, and a partition keeps the last revision it applied per
//! record — for a deleted record too (a **tombstone**). A copy is applied only
//! when it is newer than what the partition holds ([`accept_copy`]), so copies
//! delivered out of authoritative order (two gateways racing, or a resumed
//! distribution overtaking a live one) can never let a stale value, or a stale
//! update after a delete, win. The authoritative write also records a
//! **pending distribution** in the same proposal; it is cleared only by an
//! acknowledgement covering its revision ([`ack_clears`]), once every other
//! partition holds the copy, so an interrupted fan-out is resumed.
//!
//! The gathering half (keying records, reading stored revisions) stays in
//! `Engine::apply_command` and the state applier. Keep this module
//! dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code").

/// The revision of a record written before revisions existed (or by a peer
/// that does not stamp them). A legacy copy carries no ordering information.
pub const LEGACY_REVISION: u64 = 0;

/// The revision the next authoritative write is stamped with, given the
/// highest revision handed out so far. `None` once the space is exhausted
/// (the write is then rejected rather than reusing a revision).
pub fn next_revision(last: u64) -> Option<u64> {
    last.checked_add(1)
}

/// Whether a distributed copy stamped `incoming` is applied on a partition
/// whose last applied revision for the record (live or tombstoned) is
/// `stored`. A newer copy wins; an equal one is a re-delivery (no-op); an
/// older one is stale and rejected. A legacy copy (`incoming ==
/// LEGACY_REVISION`, from a gateway that predates revisions during a rolling
/// upgrade) keeps the pre-#3606 last-writer-wins behaviour only while the
/// record has no revisioned history (`stored == LEGACY_REVISION`): once a
/// revisioned copy landed, an unordered legacy copy could only be stale, and
/// partition 0's own (revisioned) distribution already carries the write.
pub fn accept_copy(incoming: u64, stored: u64) -> bool {
    incoming > stored || (incoming == LEGACY_REVISION && stored == LEGACY_REVISION)
}

/// Whether an acknowledgement of revision `acked` clears a pending
/// distribution of revision `pending`: only when it covers it. An ack of an
/// older revision (a distribution overtaken by a newer write to the same
/// record) leaves the newer one pending.
pub fn ack_clears(pending: u64, acked: u64) -> bool {
    acked >= pending
}

/// Whether a record journaling configuration revision `revision` must be
/// preceded by the one-time `ConfigDistributionActivated` journal fence
/// (#3606): it is revisioned and this partition has not yet depended on
/// revisions. Without the fence a pre-#3606 reader replaying the journal of
/// a partition that only ever received copies would silently drop the
/// revisions and tombstones (unknown fields) instead of failing closed.
pub fn needs_journal_fence(revision: u64, already_required: bool) -> bool {
    revision != LEGACY_REVISION && !already_required
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
