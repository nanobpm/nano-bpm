//! Start admission for engine-internal instance starts (#2277).
//!
//! The host's disk-pressure rail (#1781) sheds client creates at the REST
//! edge, but instances the engine starts on its own — a message start event
//! fired by `CorrelateMessage`, a timer start fired by `TriggerTimers`, and a
//! cross-partition `DispatchStartInstance` — never pass that edge. The
//! proposing leader therefore decides "shed starts" ONCE, before the command
//! enters the Raft log, and stamps it on the replicated envelope; every
//! replica applies it as written via [`crate::Engine::set_start_admission_shed`]
//! (a host that does not replicate applies its local decision the same way).
//! Under shedding, a command still advances EXISTING instances — catch and
//! boundary correlations, catch timers, buffering — and only the start is
//! withheld, as decided here.
//!
//! This module is the single decision of what "withheld" means per trigger:
//!
//! - a **message start** is dropped (the publish still correlates open
//!   subscriptions and still buffers; a buffered message never starts an
//!   instance later, so the shed start is rejected, like a shed client
//!   create);
//! - a **timer start** is held: the timer stays armed and due, and fires on
//!   the first tick after pressure clears, so a one-shot (date) start is not
//!   lost and a cycle collapses its missed fires as usual;
//! - a **dispatched start** (already admitted by the sending partition) is
//!   rejected retryably on the target, so the sender's re-drive delivers it
//!   once the target has room again — never dropped.
//!
//! Kept dependency-free and in the subset Aeneas extracts (AGENTS.md, "Write
//! Provable Code"): a `bool` and a fieldless enum in, a fieldless enum out.

/// The engine-internal path that would start an instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartTrigger {
    /// A process-level message start event matched a published message.
    MessageStart,
    /// A process-level timer start event is due.
    TimerStart,
    /// A start routed from another partition (`DispatchStartInstance`).
    DispatchedStart,
}

/// What the engine does with one engine-internal start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartDecision {
    /// Start the instance (no pressure).
    Start,
    /// Do not start it; the trigger is consumed (message start).
    Drop,
    /// Do not fire the trigger now; it stays armed for a later tick.
    Hold,
    /// Refuse the command retryably; the sender re-drives it.
    RejectRetryable,
}

/// The start decision for `trigger` under the envelope's `shed` stamp.
pub fn decide(shed: bool, trigger: StartTrigger) -> StartDecision {
    if !shed {
        return StartDecision::Start;
    }
    match trigger {
        StartTrigger::MessageStart => StartDecision::Drop,
        StartTrigger::TimerStart => StartDecision::Hold,
        StartTrigger::DispatchedStart => StartDecision::RejectRetryable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRIGGERS: [StartTrigger; 3] = [
        StartTrigger::MessageStart,
        StartTrigger::TimerStart,
        StartTrigger::DispatchedStart,
    ];

    #[test]
    fn without_shedding_every_trigger_starts() {
        for t in TRIGGERS {
            assert_eq!(decide(false, t), StartDecision::Start);
        }
    }

    #[test]
    fn shedding_never_starts_and_never_loses_an_admitted_start() {
        for t in TRIGGERS {
            let d = decide(true, t);
            assert_ne!(d, StartDecision::Start, "{t:?}");
        }
        // A dispatched start was admitted by its sender: it must be retried,
        // never dropped. A timer start must stay armed.
        assert_eq!(
            decide(true, StartTrigger::DispatchedStart),
            StartDecision::RejectRetryable
        );
        assert_eq!(decide(true, StartTrigger::TimerStart), StartDecision::Hold);
        assert_eq!(decide(true, StartTrigger::MessageStart), StartDecision::Drop);
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    fn any_trigger() -> StartTrigger {
        match kani::any::<u8>() % 3 {
            0 => StartTrigger::MessageStart,
            1 => StartTrigger::TimerStart,
            _ => StartTrigger::DispatchedStart,
        }
    }

    /// #2277: shedding never starts an instance, never drops an admitted
    /// (dispatched) start, and no shedding never withholds one.
    #[kani::proof]
    fn start_admission_shed_never_starts_nor_loses_dispatch() {
        let shed: bool = kani::any();
        let trigger = any_trigger();
        let d = decide(shed, trigger);
        kani::cover!(shed && d == StartDecision::Hold);
        kani::cover!(!shed && d == StartDecision::Start);
        assert_eq!(d == StartDecision::Start, !shed);
        if trigger == StartTrigger::DispatchedStart && shed {
            assert!(d == StartDecision::RejectRetryable);
        }
    }
}
