//! Bounded admission for inbound commands (#4020).
//!
//! Every queue in front of the engine (the engine actor's mailbox, the Raft
//! propose batcher's lanes) used to be unbounded. Under a large drain the
//! workers held far more completes in flight than the engine commits within the
//! client's result timeout, so a complete waited 6–13 s before it committed and
//! the worker recorded it as "outcome unknown".
//!
//! The policy here bounds **queue wait**, which is load-independent, rather
//! than raw depth:
//!
//! * **Admission** ([`admit_on_enqueue`]): a client command is rejected at once
//!   when the queue in front of it is already known to be slower than the wait
//!   budget (the last dequeued entry waited at least the budget while work is
//!   still queued), or when an optional hard depth cap is reached.
//! * **Deadline shedding** ([`shed_on_dequeue`]): a queued client command whose
//!   wait budget elapsed before it reached the engine is dropped *unexecuted*
//!   and answered with the retryable rejection.
//!
//!   The deadline is *driven by a timer* on the waiting side
//!   ([`await_or_cancel`], #4043), not only noticed on dequeue, so a stalled
//!   engine or Raft write never delays the rejection. The waiter and the queue's
//!   consumer settle who wins through one atomic [`QueueClaim`].
//!
//! Both outcomes mean the command never ran, so the client can safely retry it.
//! Engine-generated work (ticks, routing, distribution) carries no deadline and
//! is never shed.
//!
//! The decision kernels are pure and total (plain integers in, `bool` out), per
//! the "Write Provable Code" rules; the queues gather the inputs.

use std::future::Future;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

/// Default client-command queue-wait budget. Well under the SDKs' result
/// timeouts, so a command that is admitted is answered before the client gives
/// up on it.
pub const DEFAULT_MAX_QUEUE_WAIT: Duration = Duration::from_millis(5_000);

/// The detail every admission rejection carries. The REST layer maps it to
/// `503 RESOURCE_EXHAUSTED`, Falcon to a `CommandResult` with status `503`,
/// which every client treats as "not applied, retry after a backoff".
pub const OVERLOADED_DETAIL: &str = "Admission control: the engine command queue is \
     saturated (queue wait exceeds the bound); the command was not applied. Retry after a \
     backoff.";

/// The process-wide inbound-command admission policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandAdmission {
    /// Longest a client command may wait in a queue before reaching the
    /// engine, in milliseconds (`0` = off).
    pub max_wait_ms: u64,
    /// Optional hard cap on a queue's depth for client commands (`0` = off).
    pub max_depth: usize,
}

impl CommandAdmission {
    /// Parses the policy from `NANOBPMN_COMMAND_MAX_QUEUE_WAIT_MS` and
    /// `NANOBPMN_COMMAND_MAX_QUEUE_DEPTH` (unset or unparsable → defaults).
    pub fn from_raw(wait: Option<&str>, depth: Option<&str>) -> Self {
        let max_wait_ms = wait
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_MAX_QUEUE_WAIT.as_millis() as u64);
        let max_depth = depth
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(0);
        Self {
            max_wait_ms,
            max_depth,
        }
    }

    /// The process-wide policy, read once from the environment.
    pub fn get() -> Self {
        static POLICY: OnceLock<CommandAdmission> = OnceLock::new();
        *POLICY.get_or_init(|| {
            Self::from_raw(
                std::env::var("NANOBPMN_COMMAND_MAX_QUEUE_WAIT_MS")
                    .ok()
                    .as_deref(),
                std::env::var("NANOBPMN_COMMAND_MAX_QUEUE_DEPTH")
                    .ok()
                    .as_deref(),
            )
        })
    }

    /// The queue deadline of a client command entering a queue now, or `None`
    /// when wait bounding is off.
    pub fn deadline_from(&self, now: Instant) -> Option<Instant> {
        (self.max_wait_ms > 0).then(|| now + Duration::from_millis(self.max_wait_ms))
    }
}

/// Admission kernel: may a client command join a queue of `depth` entries
/// whose most recently dequeued entry waited `last_wait_ms`?
///
/// Rejects when the hard depth cap (`max_depth > 0`) is reached, or when work
/// is still queued and the queue's observed wait already meets the budget
/// (`max_wait_ms > 0`): a FIFO newcomer would wait at least that long.
pub fn admit_on_enqueue(depth: usize, last_wait_ms: u64, policy: CommandAdmission) -> bool {
    if policy.max_depth > 0 && depth >= policy.max_depth {
        return false;
    }
    !(policy.max_wait_ms > 0 && depth > 0 && last_wait_ms >= policy.max_wait_ms)
}

/// Shedding kernel: should a client command that waited `waited_ms` against a
/// budget of `budget_ms` be dropped unexecuted? A zero budget means no bound.
pub fn shed_on_dequeue(waited_ms: u64, budget_ms: u64) -> bool {
    budget_ms > 0 && waited_ms >= budget_ms
}

/// Whether a command with queue `deadline` has outlived it at `now`.
pub fn deadline_passed(deadline: Option<Instant>, now: Instant) -> bool {
    deadline.is_some_and(|d| now >= d)
}

/// The queue deadline of a command entering a queue at `now`: `now` plus the
/// wait budget for a client's inbound command
/// ([`nano_server_storage::caller_scope::ingress`]), `None` for
/// engine-generated work (never shed) or when wait bounding is off.
pub fn enqueue_deadline(now: Instant) -> Option<Instant> {
    enqueue_deadline_under(CommandAdmission::get(), now)
}

/// [`enqueue_deadline`] under an explicit `policy`.
pub fn enqueue_deadline_under(policy: CommandAdmission, now: Instant) -> Option<Instant> {
    if nano_server_storage::caller_scope::is_client_command() {
        policy.deadline_from(now)
    } else {
        None
    }
}

/// Who owns a queued command: its waiter (which may still withdraw it) or the
/// queue's consumer (which is executing it). Exactly one of
/// [`try_start`](Self::try_start) and [`try_cancel`](Self::try_cancel) ever
/// succeeds, so a command answered "not applied" can never run afterwards, and
/// one that started is never reported as unapplied (#3723, #4043).
#[derive(Debug, Default)]
pub struct QueueClaim(AtomicU8);

impl QueueClaim {
    const PENDING: u8 = 0;
    const STARTED: u8 = 1;
    const CANCELLED: u8 = 2;

    fn settle(&self, to: u8) -> bool {
        self.0
            .compare_exchange(Self::PENDING, to, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// The consumer takes the command to execute it. `false`: the waiter
    /// already withdrew it, so it must not run.
    #[must_use]
    pub fn try_start(&self) -> bool {
        self.settle(Self::STARTED)
    }

    /// The waiter withdraws the command. `false`: it already started (or was
    /// already withdrawn).
    pub fn try_cancel(&self) -> bool {
        self.settle(Self::CANCELLED)
    }

    /// The consumer takes the command unless it outlived `deadline` at `now`.
    #[must_use]
    pub fn try_start_before(&self, deadline: Option<Instant>, now: Instant) -> bool {
        !deadline_passed(deadline, now) && self.try_start()
    }
}

/// Awaits `reply` to a queued command, withdrawing the command at `deadline`
/// if it is still pending (#4043). `None` means it was withdrawn and will never
/// run. A command that had already started is waited for: its outcome is not
/// "unapplied". No deadline waits for the reply unconditionally.
pub async fn await_or_cancel<F: Future + Unpin>(
    deadline: Option<Instant>,
    claim: &QueueClaim,
    mut reply: F,
) -> Option<F::Output> {
    let Some(deadline) = deadline else {
        return Some(reply.await);
    };
    match tokio::time::timeout_at(deadline.into(), &mut reply).await {
        Ok(answer) => Some(answer),
        Err(_) if claim.try_cancel() => None,
        Err(_) => Some(reply.await),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ON: CommandAdmission = CommandAdmission {
        max_wait_ms: 100,
        max_depth: 0,
    };

    #[test]
    fn admission_rejects_only_a_queue_already_slower_than_the_budget() {
        assert!(admit_on_enqueue(0, 10_000, ON), "an empty queue admits");
        assert!(admit_on_enqueue(500, 99, ON), "a fast queue admits");
        assert!(
            !admit_on_enqueue(1, 100, ON),
            "a slow, non-empty queue rejects"
        );
        let off = CommandAdmission {
            max_wait_ms: 0,
            max_depth: 0,
        };
        assert!(admit_on_enqueue(1_000_000, u64::MAX, off), "off admits all");
    }

    #[test]
    fn admission_honours_the_hard_depth_cap() {
        let capped = CommandAdmission {
            max_wait_ms: 0,
            max_depth: 3,
        };
        assert!(admit_on_enqueue(2, 0, capped));
        assert!(!admit_on_enqueue(3, 0, capped));
    }

    #[test]
    fn shedding_drops_only_commands_past_their_budget() {
        assert!(!shed_on_dequeue(99, 100));
        assert!(shed_on_dequeue(100, 100));
        assert!(!shed_on_dequeue(u64::MAX, 0), "a zero budget never sheds");
    }

    #[test]
    fn policy_parses_with_defaults() {
        let d = CommandAdmission::from_raw(None, None);
        assert_eq!(d.max_wait_ms, DEFAULT_MAX_QUEUE_WAIT.as_millis() as u64);
        assert_eq!(d.max_depth, 0);
        let p = CommandAdmission::from_raw(Some(" 250 "), Some("9"));
        assert_eq!((p.max_wait_ms, p.max_depth), (250, 9));
        assert_eq!(CommandAdmission::from_raw(Some("x"), None), d);
        assert_eq!(
            CommandAdmission::from_raw(Some("0"), None).deadline_from(Instant::now()),
            None
        );
    }

    #[test]
    fn only_client_commands_get_a_queue_deadline() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let now = Instant::now();
        assert_eq!(enqueue_deadline(now), None, "engine work is never shed");
        let client = rt.block_on(nano_server_storage::caller_scope::ingress(None, async {
            enqueue_deadline(now)
        }));
        assert_eq!(client, CommandAdmission::get().deadline_from(now));
        let d = Instant::now();
        assert!(deadline_passed(Some(d), d));
        assert!(!deadline_passed(None, d));
    }

    #[test]
    fn a_queue_claim_is_settled_exactly_once() {
        let started = QueueClaim::default();
        assert!(started.try_start());
        assert!(!started.try_cancel(), "running work is never withdrawn");
        assert!(!started.try_start());
        let cancelled = QueueClaim::default();
        assert!(cancelled.try_cancel());
        assert!(!cancelled.try_start(), "withdrawn work never runs");
        let now = Instant::now();
        let late = QueueClaim::default();
        assert!(!late.try_start_before(Some(now), now));
        assert!(late.try_cancel(), "a refused start leaves it pending");
        assert!(QueueClaim::default().try_start_before(None, now));
    }

    #[tokio::test]
    async fn the_deadline_withdraws_pending_work_but_waits_for_started_work() {
        let soon = || Some(Instant::now() + Duration::from_millis(20));
        let pending = QueueClaim::default();
        let never = Box::pin(std::future::pending::<()>());
        assert_eq!(await_or_cancel(soon(), &pending, never).await, None);
        assert!(!pending.try_start());

        let started = QueueClaim::default();
        assert!(started.try_start());
        let late = Box::pin(async {
            tokio::time::sleep(Duration::from_millis(60)).await;
            7
        });
        assert_eq!(await_or_cancel(soon(), &started, late).await, Some(7));
    }
}
