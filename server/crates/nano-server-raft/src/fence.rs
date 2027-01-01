//! The leader-durable **fence epoch** register (ADR 0019).
//!
//! Every partition carries a monotonic fence value `(epoch, leader)` — the
//! "term/lock" of the leadership handoff + reclaim protocol. A node claims the
//! partition by promoting itself into the register at a fresh epoch, and peers
//! adopt the winning value, fencing off any stale leader. The two decisions
//! that keep leadership single-valued live here as one canonical, side-effect-
//! free implementation so the gateway binary (`ServerImpl::handle_promotion`,
//! `ServerImpl::next_promotion_epoch` in `server/src/main.rs`) and the
//! conformance test share exactly one fence rule — no drift surface:
//!
//! * [`wins`] — the total order over register values: a strictly higher epoch
//!   wins, and an equal epoch is broken by the **lowest node id**. The
//!   deterministic tie-break collapses a symmetric multi-way split (two
//!   survivors that each promote at the same epoch) back to a single leader.
//! * [`next_epoch`] — the epoch a node claims when it (self-)promotes: it
//!   re-asserts the SAME epoch if it already holds the register (idempotent
//!   reclaim re-entry — an unconditional `+1` there is the unbounded epoch
//!   climb / `leader_reject` storm), else overtakes a peer at `cur_epoch + 1`.
//!   [`next_self_promotion_epoch`] also skips the epoch an operator hand-back
//!   assigns when the peer is a manually promoted observer.
//!
//! The register's safety and reclaim-liveness properties are model-checked in
//! `formal/tla/raft/RaftHandoff.tla` (the `RaftHandoff` TLA+ spec). This module
//! is the anti-drift anchor for that spec: `tests` below replays the spec's
//! transition system against these exact functions, so the model and the
//! production fence rule cannot silently diverge.

/// Sentinel `leader` for a register with no known leader (`u64::MAX`). Any real
/// node id compares below it, so the very first promotion (at epoch >= 1) always
/// wins over the implicit `(0, NO_LEADER)` incumbent state.
pub const NO_LEADER: u64 = u64::MAX;

/// Does an inbound promotion `(epoch, leader)` win the fence over the current
/// register value `(cur_epoch, cur_leader)`?
///
/// `true` iff the promotion is strictly newer, or ties the epoch with a lower
/// node id (the deterministic tie-break). This is the exact predicate
/// `ServerImpl::handle_promotion` uses to decide whether to adopt an announced
/// promotion (and, on adopting a value that names a different leader, fence a
/// stale leader down).
#[inline]
#[must_use]
pub fn wins(cur_epoch: u64, cur_leader: u64, epoch: u64, leader: u64) -> bool {
    epoch > cur_epoch || (epoch == cur_epoch && leader < cur_leader)
}

/// The epoch node `me` claims when it (self-)promotes a partition whose current
/// register value is `(cur_epoch, cur_leader)`.
///
/// Re-asserts `cur_epoch` when `me` already holds the register (the reclaim path
/// can legitimately re-enter before its self-election surfaces in the metrics
/// the recovery tick reads); otherwise overtakes the incumbent at `cur_epoch +
/// 1`. Tying the increment to "overtake a peer", not "promote again", keeps the
/// reclaim epoch deterministic (`incumbent + 1`) regardless of scheduling
/// jitter. Mirrors `ServerImpl::next_promotion_epoch`.
#[inline]
#[must_use]
pub fn next_epoch(cur_epoch: u64, cur_leader: u64, me: u64) -> u64 {
    if cur_leader == me {
        cur_epoch
    } else {
        // Exhaustion policy: the fence epoch is strictly monotone, so an
        // unchecked `+ 1` at `u64::MAX` would wrap to 0 and regress the fence —
        // an older announcement could then win and stale leadership be accepted.
        // `cur_epoch` is not bounded below `u64::MAX` here (it can be adopted
        // directly from a peer's `Promote` frame), so we fail closed rather than
        // corrupt the fence. The space is unreachable in practice (it takes
        // 2^64 overtakes to exhaust), so this is a defence-in-depth assertion,
        // not a live failure mode.
        #[allow(
            clippy::expect_used,
            reason = "defence-in-depth: exhausting the u64 fence-epoch space is unreachable; wrapping would silently regress the fence"
        )]
        cur_epoch.checked_add(1).expect(
            "fence epoch space exhausted at u64::MAX; refusing to wrap and regress the fence",
        )
    }
}

/// The epoch an operator hand-back (#4104) assigns to the new voter of a
/// promoted observer's lineage at `epoch`: the superseding one. It names the
/// INHERITED log. `None` when the epoch space is exhausted.
#[inline]
#[must_use]
pub fn hand_back_epoch(epoch: u64) -> Option<u64> {
    epoch.checked_add(1)
}

/// The epoch node `me` claims when it self-promotes with a FRESH log over the
/// register `(cur_epoch, cur_leader)`: [`next_epoch`], except over a manually
/// promoted observer (`leader_is_observer`), whose [`hand_back_epoch`] it
/// skips. An operator hand-back to `me` may be committing at the same time,
/// and every node that applies it derives `(hand_back_epoch, me)` for the
/// inherited log, so a fresh log at that epoch would give two logs one
/// identity (#4104). It stays far below the next recovery generation
/// ([`RECOVERY_EPOCH_STRIDE`]).
#[inline]
#[must_use]
pub fn next_self_promotion_epoch(
    cur_epoch: u64,
    cur_leader: u64,
    me: u64,
    leader_is_observer: bool,
) -> u64 {
    let superseded = if leader_is_observer && cur_leader != me {
        // On exhaustion `next_epoch` fails closed.
        hand_back_epoch(cur_epoch).unwrap_or(cur_epoch)
    } else {
        cur_epoch
    };
    next_epoch(superseded, cur_leader, me)
}

/// The epoch stride of one manual-recovery GENERATION (ADR 0072, #3590):
/// generation `g` promotes at epoch `g * RECOVERY_EPOCH_STRIDE`.
pub const RECOVERY_EPOCH_STRIDE: u64 = 1 << 32;

/// Why an operator-supplied recovery generation (#3590) cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryGenerationError {
    /// Generation 0 is the voters' own lineage, never a recovery.
    Zero,
    /// `generation * RECOVERY_EPOCH_STRIDE` overflows the fence epoch.
    TooLarge { max: u64 },
    /// The generation's epoch does not supersede the epoch this observer
    /// already saw: the operator must choose at least `min`.
    NotAbove { seen_epoch: u64, min: u64 },
    /// The generation's epoch is below the formed-epoch watermark this
    /// observer retains (#4231 review): the operator must choose at least
    /// `min`.
    BelowFormed { formed_epoch: u64, min: u64 },
}

impl std::fmt::Display for RecoveryGenerationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Zero => write!(
                f,
                "recovery generation must be at least 1: choose one higher than every \
                 generation used in an earlier observer promotion of this cluster"
            ),
            Self::TooLarge { max } => write!(f, "recovery generation must be at most {max}"),
            Self::NotAbove { seen_epoch, min } => write!(
                f,
                "recovery generation is not above the fence epoch {seen_epoch} this observer \
                 already saw: choose at least {min}, and higher than every generation used in \
                 an earlier observer promotion of this cluster"
            ),
            Self::BelowFormed { formed_epoch, min } => write!(
                f,
                "recovery generation is below the epoch {formed_epoch} an earlier promotion \
                 attempt recorded on this observer, so a restart could not resume it: choose \
                 at least {min}, and higher than every generation used in an earlier observer \
                 promotion of this cluster"
            ),
        }
    }
}

impl std::error::Error for RecoveryGenerationError {}

/// The epoch a manually promoted observer claims at the operator-supplied
/// recovery `generation`, for a partition whose register it last saw at
/// `seen_epoch` (#3590).
///
/// The generation is chosen by the operator, never guessed: two observers
/// that both last saw the same epoch cannot tell their recoveries apart
/// locally, so any derived epoch could tie (and the lower node id would win,
/// leaving a returning voter unfenced). Distinct generations give distinct
/// epochs, and the later recovery (the higher generation) always wins. Fails
/// closed when the generation is 0, overflows, or does not supersede what
/// this observer already saw.
#[inline]
pub fn recovery_epoch(generation: u64, seen_epoch: u64) -> Result<u64, RecoveryGenerationError> {
    if generation == 0 {
        return Err(RecoveryGenerationError::Zero);
    }
    let max = u64::MAX / RECOVERY_EPOCH_STRIDE;
    let Some(epoch) = generation.checked_mul(RECOVERY_EPOCH_STRIDE) else {
        return Err(RecoveryGenerationError::TooLarge { max });
    };
    if epoch <= seen_epoch {
        return Err(RecoveryGenerationError::NotAbove {
            seen_epoch,
            min: (seen_epoch / RECOVERY_EPOCH_STRIDE).saturating_add(1),
        });
    }
    Ok(epoch)
}

/// Whether a durable recovery at `epoch` may be formed over the formed-epoch
/// watermark `formed` this observer retains (#4231 review). The watermark
/// never moves down, and a restart resumes a lineage only when its epoch IS
/// the watermark, so a lower epoch would commit a lineage the next boot
/// refuses, losing its acknowledged writes. An equal epoch is a retry.
#[inline]
pub fn admit_over_formed(epoch: u64, formed: Option<u64>) -> Result<(), RecoveryGenerationError> {
    match formed {
        Some(formed_epoch) if epoch < formed_epoch => Err(RecoveryGenerationError::BelowFormed {
            formed_epoch,
            min: formed_epoch.div_ceil(RECOVERY_EPOCH_STRIDE),
        }),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
