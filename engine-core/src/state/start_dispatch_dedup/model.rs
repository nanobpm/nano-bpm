//! A bounded model of the start-dispatch acknowledgement protocol (#2404,
//! #2501): one sender, one target with a ledger cap of `0` (an unpinned entry
//! is evicted at once, the adversarial case), and `N` dispatches minted up
//! front with keys `1..=N`. Every decision is delegated to the production
//! kernels in [`super`]; the model holds only the bookkeeping.
//!
//! **In-flight copies are first-class:** [`Op::Deliver`] is enabled at every
//! step for every dispatch, so a copy of a dispatch the host still holds can
//! land after any receipt, acknowledgement, settlement and eviction. This is
//! the TOCTOU of #2501 that the earlier harness excluded by delivering only
//! while the dispatch was pending.
//!
//! The model is tied to the production reducers (the real `Engine` command
//! handlers and event applies) by the exhaustive refinement test
//! `engine::tests::start_dispatch_redelivery::protocol_model_refines_the_engine`,
//! which drives both through every op sequence up to a bound and compares
//! every observable after each step.
use super::{dispatch_gate, low_watermark, raise, settlement_changes, settles, DispatchGate};

/// Dispatches in the model.
pub const N: usize = 2;

/// One protocol step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    /// A copy of dispatch `i` lands on the target (always enabled).
    Deliver(usize),
    /// The sender applies the target's receipt of `i` (enabled once the
    /// target answered `i`).
    Ack(usize),
    /// The target applies the sender's latest acknowledgement of `i`
    /// (enabled once the sender acknowledged `i`; repeatable).
    Settle(usize),
}

impl Op {
    /// Every op, for exhaustive enumeration.
    pub const ALL: [Op; 3 * N] = [
        Op::Deliver(0),
        Op::Deliver(1),
        Op::Ack(0),
        Op::Ack(1),
        Op::Settle(0),
        Op::Settle(1),
    ];
}

/// The model state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Model {
    /// Sender: dispatch `i` is still pending.
    pub pending: [bool; N],
    /// Target: the ledger holds `i` (cap 0: exactly while pinned).
    pub recorded: [bool; N],
    /// Target: the receipt of `i` was produced (an `Ack(i)` may be applied).
    pub answered: [bool; N],
    /// The low watermark of the sender's latest acknowledgement of `i`.
    pub acked: [u64; N],
    /// Target: the sender's watermark.
    pub watermark: u64,
    /// Target: instances minted for `i`.
    pub starts: [u8; N],
}

/// The model key of dispatch `i`.
pub const fn key(i: usize) -> u64 {
    i as u64 + 1
}

/// The key the sender mints next (above every dispatch).
pub const NEXT_KEY: u64 = N as u64 + 1;

impl Model {
    pub const fn new() -> Self {
        Self {
            pending: [true; N],
            recorded: [false; N],
            answered: [false; N],
            acked: [0; N],
            watermark: 0,
            starts: [0; N],
        }
    }

    /// Whether `op` is enabled.
    pub fn enabled(&self, op: Op) -> bool {
        match op {
            Op::Deliver(i) => i < N,
            Op::Ack(i) => i < N && self.answered[i],
            Op::Settle(i) => i < N && self.acked[i] != 0,
        }
    }

    /// Applies `op` if enabled; returns whether it was.
    pub fn step(&mut self, op: Op) -> bool {
        if !self.enabled(op) {
            return false;
        }
        match op {
            Op::Deliver(i) => {
                if dispatch_gate(key(i), true, self.recorded[i], self.watermark)
                    == DispatchGate::Fresh
                {
                    self.starts[i] = self.starts[i].saturating_add(1);
                    self.recorded[i] = true;
                }
                self.answered[i] = true;
            }
            Op::Ack(i) => {
                let mut pending = [0u64; N];
                let mut j = 0;
                while j < N {
                    if self.pending[j] {
                        pending[j] = key(j);
                    } else {
                        pending[j] = u64::MAX;
                    }
                    j += 1;
                }
                self.acked[i] = low_watermark(&pending, key(i), NEXT_KEY);
                self.pending[i] = false;
            }
            Op::Settle(i) => {
                let lw = self.acked[i];
                if settlement_changes(self.recorded[i], key(i), lw, self.watermark) {
                    self.watermark = raise(self.watermark, lw);
                    if settles(key(i), lw, self.watermark) {
                        // Unpinned under cap 0: evicted at once.
                        self.recorded[i] = false;
                    }
                }
            }
        }
        true
    }
}

impl Default for Model {
    fn default() -> Self {
        Self::new()
    }
}
