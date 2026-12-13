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

tokio::task_local! {
    static CALLER: Option<Arc<CallerClaims>>;
}

thread_local! {
    static ENGINE_CALLER: RefCell<Option<Arc<CallerClaims>>> = const { RefCell::new(None) };
}

/// The caller scoped on this task, shared (cheap to capture into a job).
pub fn current_shared() -> Option<Arc<CallerClaims>> {
    CALLER.try_with(Clone::clone).ok().flatten()
}

/// The caller of the command being handled on this task, if any.
pub fn current() -> Option<CallerClaims> {
    current_shared().as_deref().cloned()
}

/// Runs `fut` as `caller`: every command funnel it reaches attributes its
/// command to `caller` (or to no one, for `None`, which also shadows an outer
/// scope).
pub async fn scope<F: Future>(caller: Option<CallerClaims>, fut: F) -> F::Output {
    CALLER.scope(caller.map(Arc::new), fut).await
}

/// `tokio::spawn` that carries the current caller into the spawned task, for
/// work that still runs on the caller's behalf (a fire-and-forget create).
pub fn spawn<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let caller = current_shared();
    tokio::spawn(CALLER.scope(caller, fut))
}

/// Runs `fut` with no caller: internal work a request triggers but that is
/// not the requester's own command (routing, distribution, partition copies,
/// ADR 0071 rule 1) — even when it runs inside a caller-carrying [`spawn`].
pub async fn internal<F: Future>(fut: F) -> F::Output {
    CALLER.scope(None, fut).await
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
