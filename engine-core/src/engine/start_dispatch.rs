//! The cross-partition start-dispatch decisions as pure kernels (#2452).
//!
//! A start-triggered instance placed on another partition travels as a
//! routable `StartInstanceDispatched` (#1497) that the sender re-drives until
//! the target acknowledges it (#2404, the `start-dispatch-ack-v1` protocol).
//! The decisions that make the dispatch exactly-once used to live inline in
//! the whole-`Engine` planner (`Engine::start_or_dispatch_instance`, the
//! `DispatchStartInstance` / `AcknowledgeStartInstanceDispatch` /
//! `SettleStartInstanceDispatch` command arms, and the pending-set apply),
//! where Kani and Aeneas cannot check them. The engine now gathers a few
//! booleans and calls these kernels, which decide:
//!
//! - [`latch_step`]: whether the `start-dispatch-ack-v1` latch is recorded now
//!   and whether the protocol is active (`Engine::start_dispatch_ack_active`);
//! - [`dispatch_plan`]: the sender's `ack_protocol` stamp;
//! - [`retains_pending`]: whether the sender keeps the dispatch pending for
//!   re-drive (the `StartInstanceDispatched` apply);
//! - [`receive_gate`]: the target's dedup / not-yet-latched gate;
//! - [`receipt_plan`]: what the target journals once the start is decided;
//! - [`answers_receipt`] / [`settles`]: the sender's answer to a receipt and
//!   the target's settlement of its pinned dedup entry.
//!
//! The Kani harnesses (`start_dispatch/kani_proofs.rs`) prove, over a small
//! explicit per-key state (pending dispatch, pinned dedup entry, receipt,
//! latch): at most one start per dispatch key across redelivery, a receipt
//! always clears its pending dispatch, and below the latch nothing new is
//! journaled.
//!
//! Keep this module dependency-free and in the subset Aeneas extracts (see
//! AGENTS.md, "Write Provable Code"): booleans in, fieldless enums / plain
//! structs out, no panics.

/// The outcome of consulting the `start-dispatch-ack-v1` latch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatchStep {
    /// Journal `StartDispatchAckActivated` now (the first command applied
    /// under the activation envelope on a not-yet-latched partition).
    pub record_activation: bool,
    /// The acknowledgement protocol is active for this command.
    pub active: bool,
}

/// The latch decision. `envelope` is the host's activation envelope, `latched`
/// the durable latch. One-way: once latched, active forever.
pub fn latch_step(envelope: bool, latched: bool) -> LatchStep {
    LatchStep {
        record_activation: envelope && !latched,
        active: envelope || latched,
    }
}

/// The sender's decision when it places a start on a remote partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DispatchPlan {
    /// Journal `StartDispatchAckActivated` before the dispatch.
    pub record_activation: bool,
    /// The `ack_protocol` stamp: the sender re-drives until acknowledged.
    pub ack_protocol: bool,
}

/// The sender's dispatch decision (`Engine::start_or_dispatch_instance`).
pub fn dispatch_plan(envelope: bool, latched: bool) -> DispatchPlan {
    let latch = latch_step(envelope, latched);
    DispatchPlan {
        record_activation: latch.record_activation,
        ack_protocol: latch.active,
    }
}

/// Whether the sender retains a journaled dispatch as pending (re-driven
/// until acknowledged). A legacy (pre-protocol) dispatch is never retained:
/// it was never acknowledged, so retaining it would re-drive a delivered start.
pub fn retains_pending(delivery_key_nonzero: bool, ack_protocol: bool) -> bool {
    delivery_key_nonzero && ack_protocol
}

/// The target's gate on a routed `DispatchStartInstance`, before any start
/// decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiveGate {
    /// Already recorded: mint nothing. Re-acknowledge (journaling the latch
    /// activation first if it is due) exactly when the protocol is active.
    Duplicate {
        record_activation: bool,
        reack: bool,
    },
    /// An `ack_protocol` dispatch reached a partition that cannot pin its
    /// dedup entry: reject retryably, journal nothing.
    RejectAckPending,
    /// A first delivery: decide the start, then journal [`receipt_plan`].
    Proceed,
}

/// The target's receive gate. `already_recorded` is the routed-delivery
/// ledger's verdict for the delivery key.
pub fn receive_gate(
    delivery_key_nonzero: bool,
    already_recorded: bool,
    ack_protocol: bool,
    envelope: bool,
    latched: bool,
) -> ReceiveGate {
    let latch = latch_step(envelope, latched);
    if delivery_key_nonzero && already_recorded {
        return ReceiveGate::Duplicate {
            record_activation: latch.record_activation,
            reack: latch.active,
        };
    }
    if ack_protocol && delivery_key_nonzero && !latch.active {
        return ReceiveGate::RejectAckPending;
    }
    ReceiveGate::Proceed
}

/// What the target journals after a first delivery's start was decided
/// (started or suppressed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceiptPlan {
    /// Journal `StartDispatchAckActivated`.
    pub record_activation: bool,
    /// Journal `RoutedDeliveryRecorded` (the dedup entry).
    pub record_delivery: bool,
    /// The dedup entry is pinned until the sender acknowledges (#2404).
    pub awaiting_ack: bool,
    /// Journal `StartInstanceDispatchDelivered` (the receipt).
    pub emit_receipt: bool,
}

/// The target's post-start journaling decision.
pub fn receipt_plan(delivery_key_nonzero: bool, envelope: bool, latched: bool) -> ReceiptPlan {
    if !delivery_key_nonzero {
        return ReceiptPlan {
            record_activation: false,
            record_delivery: false,
            awaiting_ack: false,
            emit_receipt: false,
        };
    }
    let latch = latch_step(envelope, latched);
    ReceiptPlan {
        record_activation: latch.record_activation,
        record_delivery: true,
        awaiting_ack: latch.active,
        emit_receipt: latch.active,
    }
}

/// Whether the sender answers a receipt (journals
/// `StartInstanceDispatchAcknowledged`, which clears the pending dispatch).
/// Every receipt for a key minted here is answered, pending or not; a foreign
/// key is ignored.
pub fn answers_receipt(delivery_key_nonzero: bool, minted_here: bool) -> bool {
    delivery_key_nonzero && minted_here
}

/// Whether the target settles (unpins) its dedup entry: only a still-pinned
/// entry, so a duplicate settlement is a no-op.
pub fn settles(awaiting_ack: bool) -> bool {
    awaiting_ack
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
