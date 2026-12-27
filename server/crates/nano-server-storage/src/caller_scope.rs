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

/// What kind of work a task runs. Carried by [`spawn`] and [`scope`].
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Work {
    /// Engine work, or work outside any scope. Never shed locally, but a peer
    /// it is forwarded to treats it as a client command: a client path that
    /// lost its scope looks exactly like this, so it earns no exemption.
    #[default]
    Unscoped,
    /// A client's inbound command, set by [`ingress`] (#4020). Every queue in
    /// front of the engine bounds the queue wait of these only.
    Client,
    /// The rest of a request some partition already accepted, set only by
    /// [`continuation`] (#4575). The one kind marked as internal work when
    /// forwarded, so it stays outside client admission on the owner too.
    Continuation,
}

/// The ambient context one ingress scopes on its task: the caller and the
/// kind of work. One task-local, so a scope adds a single future layer (deep
/// request futures are stack-bound).
#[derive(Clone, Default)]
struct Ambient {
    caller: Option<Arc<CallerClaims>>,
    work: Work,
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
/// scope). The kind of work is inherited.
pub async fn scope<F: Future>(caller: Option<CallerClaims>, fut: F) -> F::Output {
    let work = ambient_work();
    AMBIENT
        .scope(
            Ambient {
                caller: caller.map(Arc::new),
                work,
            },
            fut,
        )
        .await
}

/// Runs `fut` as a client's inbound command (the REST request, the Falcon
/// frame) issued by `caller` (#2700, #4020): like [`scope`], and also marks
/// the work as a client command, so the bounded command admission applies to
/// every queue it reaches ([`is_client_command`]).
pub async fn ingress<F: Future>(caller: Option<CallerClaims>, fut: F) -> F::Output {
    AMBIENT
        .scope(
            Ambient {
                caller: caller.map(Arc::new),
                work: Work::Client,
            },
            fut,
        )
        .await
}

/// Runs a command a peer forwarded on the authenticated cluster channel as
/// `caller`: a client's inbound command ([`ingress`]) unless the forwarding
/// node marked it as the [`continuation`] of an accepted request (#4575),
/// which it stays here, outside client admission.
pub async fn forwarded<F: Future>(
    caller: Option<CallerClaims>,
    internal_work: bool,
    fut: F,
) -> F::Output {
    AMBIENT
        .scope(
            Ambient {
                caller: caller.map(Arc::new),
                work: if internal_work {
                    Work::Continuation
                } else {
                    Work::Client
                },
            },
            fut,
        )
        .await
}

/// Whether this task runs a client's inbound command (see [`ingress`]).
pub fn is_client_command() -> bool {
    ambient_work() == Work::Client
}

/// Whether this task runs inside an explicit [`continuation`] scope, so a
/// frame it forwards is marked as internal work (#4575).
pub fn is_continuation() -> bool {
    ambient_work() == Work::Continuation
}

fn ambient_work() -> Work {
    AMBIENT.try_with(|a| a.work).unwrap_or_default()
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
/// (#4575): with no caller, like [`internal`], and exempt from client
/// admission and strict engine enforcement on every node it is forwarded to.
/// Enter it only on this request's own proof of acceptance.
pub async fn continuation<F: Future>(fut: F) -> F::Output {
    let ambient = Ambient {
        caller: None,
        work: Work::Continuation,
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

    /// #4575: a forwarded frame stays internal work on the owner only when
    /// the forwarding node marked it so; otherwise it is a client command.
    #[tokio::test]
    async fn forwarded_keeps_the_forwarding_nodes_work_kind() {
        let x = CallerClaims::user("x");
        let kind = || async { (is_client_command(), is_continuation(), current()) };
        let client = forwarded(Some(x.clone()), false, kind()).await;
        assert_eq!(client, (true, false, Some(x.clone())));
        let internal_work = forwarded(Some(x.clone()), true, kind()).await;
        assert_eq!(internal_work, (false, true, Some(x)));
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
