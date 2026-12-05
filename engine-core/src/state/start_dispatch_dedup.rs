//! The start-dispatch dedup decision as a pure kernel (#2501).
//!
//! A keyed cross-partition start dispatch (#1497, #2404) is deduplicated on
//! the target by its routed-delivery ledger entry, pinned until the sender
//! acknowledges the receipt. The host may still hold an in-flight copy of the
//! dispatch after that: its "already acknowledged?" check ran before another
//! copy completed the handshake. A ledger entry alone cannot reject that late
//! copy once it is evicted, so the sender's acknowledgement carries a **low
//! watermark**: the smallest dispatch key it still holds as pending, or the
//! next key it will mint. Every acknowledgement-protocol dispatch the sender
//! minted below it was acknowledged, hence delivered, so the target rejects a
//! late copy below the watermark as a duplicate, and keeps an entry pinned
//! until the watermark covers its key. Keys are minted in increasing order per
//! partition, and a dispatch enters the pending set in the event that mints it.
//!
//! This module is the *decision* half. The *gathering* half (ledger lookup,
//! pending set, key allocator, the per-sender watermark map) stays in
//! `Engine::apply_command` and the event apply. Keep it dependency-free and in the subset
//! Aeneas extracts (see AGENTS.md, "Write Provable Code").

/// What the target does with a routed `DispatchStartInstance`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DispatchGate {
    /// Not seen before: run the start (or its suppression) and record it.
    Fresh,
    /// Already applied: answer with a receipt, mint nothing.
    Duplicate,
}

/// The target's dedup decision for a dispatch keyed `delivery_key` (`0` is
/// unkeyed, never deduplicated). `recorded`: the ledger still holds the key.
/// `watermark`: the highest low watermark this partition applied for the
/// dispatch's sender (`0` when none). The watermark only rejects
/// acknowledgement-protocol dispatches: a legacy dispatch is never pending on
/// its sender, so the watermark says nothing about it.
pub fn dispatch_gate(
    delivery_key: u64,
    ack_protocol: bool,
    recorded: bool,
    watermark: u64,
) -> DispatchGate {
    if delivery_key == 0 {
        return DispatchGate::Fresh;
    }
    if recorded || (ack_protocol && delivery_key < watermark) {
        DispatchGate::Duplicate
    } else {
        DispatchGate::Fresh
    }
}

/// The sender's low watermark once `acked` leaves its pending set: the
/// smallest other pending key, or `next_key` (the key it will mint next) when
/// none is smaller. `pending` holds the pending keys (in any order).
pub fn low_watermark(pending: &[u64], acked: u64, next_key: u64) -> u64 {
    let mut low = next_key;
    let mut i = 0;
    while i < pending.len() {
        let k = pending[i];
        if k != acked && k < low {
            low = k;
        }
        i += 1;
    }
    low
}

/// The watermark after applying `proposed`: watermarks only rise, so a stale
/// (reordered) acknowledgement never lowers it.
pub fn raise(current: u64, proposed: u64) -> u64 {
    if proposed > current {
        proposed
    } else {
        current
    }
}

/// Whether a settlement carrying `low_watermark` unpins the entry of
/// `delivery_key`, given the target's (already raised) `watermark`. A
/// settlement from an older sender (`low_watermark == 0`) unpins as before;
/// otherwise only a watermark that covers the key does, since below it no
/// copy can mint again.
pub fn settles(delivery_key: u64, low_watermark: u64, watermark: u64) -> bool {
    low_watermark == 0 || delivery_key < watermark
}

/// Whether a settlement must be journaled: it unpins the entry, or it raises
/// the watermark (an entry that stays pinned is settled by the re-driven
/// receipt's later answer).
pub fn settlement_changes(
    pinned: bool,
    delivery_key: u64,
    low_watermark: u64,
    watermark: u64,
) -> bool {
    pinned
        && (settles(delivery_key, low_watermark, raise(watermark, low_watermark))
            || low_watermark > watermark)
}

#[cfg(kani)]
mod kani_proofs;

#[cfg(test)]
mod tests;

#[cfg(any(test, kani))]
pub(crate) mod model;
