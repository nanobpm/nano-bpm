//! The ambient caller of the command being handled (#2700, ADR 0071).
//!
//! Each ingress (the REST request, the Falcon frame) runs its handler inside
//! [`scope`]; the command funnels read [`current`] instead of every handler
//! threading the caller by hand, so no handler can forget it:
//!
//! * the Raft propose reads it on the proposing task and replicates it on the
//!   command envelope;
//! * the peer forward reads it and sends it on the frame;
//! * a local apply runs on the partition's engine thread, which is not the
//!   request task, so the engine mailbox captures it when the job is queued
//!   and re-establishes it on the engine thread around the job ([`run_as`]);
//!   [`Journal::apply_command_stamped_at`](crate::journal::Journal::apply_command_stamped_at)
//!   reads it there through [`engine_caller`].
//!
//! A task spawned from a scope does not inherit it: use [`spawn`] for work
//! that still runs on the caller's behalf. Engine- and cluster-generated
//! commands (ticks, routing, distribution) run outside any scope and so carry
//! no caller, exactly as ADR 0071 rule 1 requires.

use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;

use nanobpmn_engine_core::CallerClaims;

/// The ambient context one ingress scopes on its task: the caller, and two
/// independent marks. One task-local, so a scope adds a single future layer
/// (deep request futures are stack-bound).
#[derive(Clone, Default)]
struct Ambient {
    caller: Option<Arc<CallerClaims>>,
    /// A client's inbound command (#4020). Set by [`ingress`], carried by
    /// [`spawn`], cleared by [`internal`]. Every queue in front of the engine
    /// bounds the queue wait of client commands only; engine-generated work is
    /// never shed.
    client: bool,
    /// The rest of a request some partition already accepted, set only by
    /// [`continuation`] (#4575). The one kind of work exempt from strict engine
    /// enforcement on the owner it is forwarded to. Says nothing about
    /// shedding, and unscoped work never has it: a client path that lost its
    /// scope looks exactly like that, so it earns no exemption.
    continuation: bool,
}

tokio::task_local! {
    static AMBIENT: Ambient;
}

thread_local! {
    static ENGINE_CALLER: RefCell<Option<Arc<CallerClaims>>> = const { RefCell::new(None) };
}

fn ambient() -> Ambient {
    AMBIENT.try_with(Clone::clone).unwrap_or_default()
}

/// The caller scoped on this task, shared (cheap to capture into a job).
pub fn current_shared() -> Option<Arc<CallerClaims>> {
    AMBIENT.try_with(|a| a.caller.clone()).ok().flatten()
}

/// The caller of the command being handled on this task, if any.
pub fn current() -> Option<CallerClaims> {
    current_shared().as_deref().cloned()
}

/// Runs `fut` as `caller`: every command funnel it reaches attributes its
/// command to `caller` (or to no one, for `None`, which also shadows an outer
/// scope). The marks ([`is_client_command`], [`is_continuation`]) are inherited.
pub async fn scope<F: Future>(caller: Option<CallerClaims>, fut: F) -> F::Output {
    let ambient = Ambient {
        caller: caller.map(Arc::new),
        ..ambient()
    };
    AMBIENT.scope(ambient, fut).await
}

/// Runs `fut` as a client's inbound command (the REST request, the Falcon
/// frame) issued by `caller` (#2700, #4020): like [`scope`], and also marks
/// the work as a client command, so the bounded command admission applies to
/// every queue it reaches ([`is_client_command`]).
pub async fn ingress<F: Future>(caller: Option<CallerClaims>, fut: F) -> F::Output {
    ingress_as(caller, true, fut).await
}

/// [`ingress`] for work that arrived over a connection, which carries no
/// task-local: `client` says whether it is a client's command or the peer's
/// own internal work, which must never be shed (#4043).
pub async fn ingress_as<F: Future>(
    caller: Option<CallerClaims>,
    client: bool,
    fut: F,
) -> F::Output {
    forwarded(caller, client, false, fut).await
}

/// [`ingress_as`] for a command a peer forwarded on the authenticated cluster
/// channel, which may also be marked as the [`continuation`] of an accepted
/// request (#4575). It stays one here, so what it forwards in turn keeps the
/// mark. Whether it may be shed is decided by `client` alone.
pub async fn forwarded<F: Future>(
    caller: Option<CallerClaims>,
    client: bool,
    continuation: bool,
    fut: F,
) -> F::Output {
    AMBIENT
        .scope(
            Ambient {
                caller: caller.map(Arc::new),
                client,
                continuation,
            },
            fut,
        )
        .await
}

/// A request's ambient context, captured with [`capture`] for a detached owner
/// that runs only SOME of its steps on the requester's behalf (#4043). The
/// owner is spawned with a plain `tokio::spawn`, so its internal steps
/// (fences, partition copies) stay unattributed and are never shed, and runs
/// the authoritative apply through [`Captured::run`], which restores the caller
/// AND the client-command mark. Restoring only the caller with [`scope`] would
/// silently bypass admission.
#[derive(Clone)]
pub struct Captured(Ambient);

/// Captures this task's ambient context (see [`Captured`]).
pub fn capture() -> Captured {
    Captured(ambient())
}

impl Captured {
    /// The captured caller, if any.
    pub fn caller(&self) -> Option<&CallerClaims> {
        self.0.caller.as_deref()
    }

    /// Runs `fut` in the captured context.
    pub async fn run<F: Future>(self, fut: F) -> F::Output {
        AMBIENT.scope(self.0, fut).await
    }
}

/// Whether this task runs a client's inbound command (see [`ingress`]).
pub fn is_client_command() -> bool {
    AMBIENT.try_with(|a| a.client).unwrap_or(false)
}

/// Whether this task runs inside an explicit [`continuation`] scope, so a
/// frame it forwards is exempt from strict engine enforcement (#4575).
pub fn is_continuation() -> bool {
    AMBIENT.try_with(|a| a.continuation).unwrap_or(false)
}

/// `tokio::spawn` that carries the current caller into the spawned task, for
/// work that still runs on the caller's behalf (a fire-and-forget create).
pub fn spawn<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(AMBIENT.scope(ambient(), fut))
}

/// Runs `fut` with no caller: internal work a request triggers but that is
/// not the requester's own command (routing, distribution, partition copies,
/// ADR 0071 rule 1) — even when it runs inside a caller-carrying [`spawn`].
pub async fn internal<F: Future>(fut: F) -> F::Output {
    AMBIENT.scope(Ambient::default(), fut).await
}

/// Runs `fut` as the rest of a request some partition already accepted
/// (#4575): with no caller and never shed, like [`internal`], and also exempt
/// from strict engine enforcement on every node it is forwarded to.
/// Enter it only on this request's own proof of acceptance.
pub async fn continuation<F: Future>(fut: F) -> F::Output {
    let ambient = Ambient {
        continuation: true,
        ..Ambient::default()
    };
    AMBIENT.scope(ambient, fut).await
}

/// Runs the synchronous engine job `f` as `caller` on this (engine) thread,
/// restoring the previous ambient caller afterwards, even on unwind.
pub fn run_as<R>(caller: Option<Arc<CallerClaims>>, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<Arc<CallerClaims>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            ENGINE_CALLER.with(|slot| *slot.borrow_mut() = previous);
        }
    }
    let previous = ENGINE_CALLER.with(|slot| slot.replace(caller));
    let _restore = Restore(previous);
    f()
}

/// The caller a journal apply on this thread records: the engine job's
/// ([`run_as`]) or, for a journal driven directly on an async task, the
/// task's [`scope`].
pub fn engine_caller() -> Option<CallerClaims> {
    ENGINE_CALLER
        .with(|slot| slot.borrow().clone())
        .or_else(current_shared)
        .as_deref()
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_scope_is_visible_to_funnels_and_inherited_only_by_spawn() {
        assert_eq!(current(), None);
        let alice = CallerClaims::user("basic:alice");
        let (inside, spawned, bare) = scope(Some(alice.clone()), async {
            let spawned = spawn(async { current() }).await.unwrap();
            let bare = tokio::spawn(async { current() }).await.unwrap();
            (current(), spawned, bare)
        })
        .await;
        assert_eq!(inside, Some(alice.clone()));
        assert_eq!(spawned, Some(alice));
        assert_eq!(bare, None, "a plain spawn is engine work: no caller");
        let shadowed = scope(
            Some(CallerClaims::client("x")),
            scope(None, async { current() }),
        )
        .await;
        assert_eq!(shadowed, None, "a `None` scope shadows an outer caller");
        let x = CallerClaims::client("x");
        let (inherited, cleared) = scope(Some(x.clone()), async {
            let inherited = spawn(async { current() }).await.unwrap();
            let cleared = spawn(internal(async { current() })).await.unwrap();
            (inherited, cleared)
        })
        .await;
        assert_eq!(inherited, Some(x), "the spawn inherits the outer caller");
        assert_eq!(
            cleared, None,
            "internal work inside a spawned scope has no caller"
        );
    }

    #[tokio::test]
    async fn the_client_command_mark_is_carried_by_spawn_and_cleared_by_internal() {
        assert!(!is_client_command(), "engine work is not a client command");
        let (inside, spawned, bare, cleared) = ingress(None, async {
            let spawned = spawn(async { is_client_command() }).await.unwrap();
            let bare = tokio::spawn(async { is_client_command() }).await.unwrap();
            let cleared = internal(async { is_client_command() }).await;
            (is_client_command(), spawned, bare, cleared)
        })
        .await;
        assert!(inside && spawned);
        assert!(!bare, "a plain spawn is engine work");
        assert!(!cleared, "internal work is not the client's command");
        assert!(!scope(None, async { is_client_command() }).await);
    }

    /// #4575 (R9335): only the explicit scope is a continuation. Losing a
    /// client's scope (a bare spawn) or clearing it ([`internal`]) is not.
    #[tokio::test]
    async fn only_the_explicit_scope_is_a_continuation() {
        assert!(!is_continuation(), "unscoped work");
        let kinds = ingress(Some(CallerClaims::user("x")), async {
            (
                is_continuation(),
                tokio::spawn(async { is_continuation() }).await.unwrap(),
                internal(async { is_continuation() }).await,
            )
        })
        .await;
        assert_eq!(kinds, (false, false, false));
        let (inside, client, caller, spawned, scoped, bare, cleared) = scope(
            Some(CallerClaims::user("x")),
            continuation(async {
                (
                    is_continuation(),
                    is_client_command(),
                    current(),
                    spawn(async { is_continuation() }).await.unwrap(),
                    scope(None, async { is_continuation() }).await,
                    tokio::spawn(async { is_continuation() }).await.unwrap(),
                    internal(async { is_continuation() }).await,
                )
            }),
        )
        .await;
        assert!(inside && spawned && scoped);
        assert!(!client && !bare && !cleared);
        assert_eq!(caller, None);
    }

    /// #4575 (R9356): a forwarded frame's two marks are independent on the
    /// owner: neither one sets or clears the other.
    #[tokio::test]
    async fn forwarded_keeps_both_marks_apart() {
        let x = Some(CallerClaims::user("x"));
        for client in [true, false] {
            for marked in [true, false] {
                let seen = forwarded(x.clone(), client, marked, async {
                    (current(), is_client_command(), is_continuation())
                })
                .await;
                assert_eq!(seen, (x.clone(), client, marked));
            }
        }
    }

    /// #4043: a detached owner's authoritative step keeps the caller and the
    /// client mark; its other steps have neither.
    #[tokio::test]
    async fn a_captured_context_restores_the_caller_and_the_client_mark() {
        let alice = CallerClaims::user("basic:alice");
        let seen = || async { (current(), is_client_command()) };
        let (bare, restored) = ingress(Some(alice.clone()), async {
            let request = capture();
            assert_eq!(request.caller(), current().as_ref());
            tokio::spawn(async move { (seen().await, request.run(seen()).await) })
                .await
                .unwrap()
        })
        .await;
        assert_eq!(bare, (None, false));
        assert_eq!(restored, (Some(alice.clone()), true));
        let internal = ingress_as(Some(alice.clone()), false, async { capture() }).await;
        assert_eq!(internal.run(seen()).await, (Some(alice), false));
    }

    #[test]
    fn run_as_sets_the_engine_thread_caller_and_restores_it() {
        assert_eq!(engine_caller(), None);
        let bob = Arc::new(CallerClaims::client("static:bob"));
        let seen = run_as(Some(bob.clone()), engine_caller);
        assert_eq!(seen.as_ref(), Some(&*bob));
        assert_eq!(engine_caller(), None, "restored after the job");
        let unwound = std::panic::catch_unwind(|| run_as(Some(bob), || panic!("job")));
        assert!(unwound.is_err());
        assert_eq!(engine_caller(), None, "restored after an unwinding job");
    }
}
