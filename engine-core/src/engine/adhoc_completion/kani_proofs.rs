//! Kani harnesses for the pure ad-hoc completion kernels (#4779, #4717, #4853,
//! #4768, #4826). See `formal/kani/README.md`.
use super::*;

/// A drained container starts another turn exactly when it has an agent and
/// nothing says its completion is due; before the wait is active an open
/// listener job changes nothing.
#[kani::proof]
fn adhoc_drained_step_total_and_exact() {
    let declarative: bool = kani::any();
    let marked: bool = kani::any();
    let wait_active: bool = kani::any();
    let listener: bool = kani::any();
    let step = drained_step(declarative, marked, wait_active, listener);
    if declarative || marked {
        assert!(step == DrainedStep::Complete);
    } else {
        assert_eq!(step == DrainedStep::NextTurn, !(wait_active && listener));
    }
    if !wait_active {
        assert!(step == drained_step(declarative, marked, false, !listener));
    }
    kani::cover!(step == DrainedStep::NextTurn);
    kani::cover!(step == DrainedStep::Complete && !declarative && !marked);
}

/// A completion never waits with nothing outstanding, always waits for an
/// open path, waits for every kind of outstanding work once the wait is
/// active (which implies the container is tracked), and ignores running tools
/// before that.
#[kani::proof]
fn adhoc_waits_for_tools_total_and_exact() {
    let paths: bool = kani::any();
    let wait_active: bool = kani::any();
    let tools: bool = kani::any();
    let tracked: bool = kani::any();
    let blocked: bool = kani::any();
    let waits = waits_for_tools(paths, wait_active, tools, tracked, blocked);
    if paths {
        assert!(waits);
    }
    if !paths && !tools && !blocked {
        assert!(!waits);
    }
    if wait_active && tracked {
        assert_eq!(waits, paths || tools || blocked);
    }
    if !wait_active {
        assert_eq!(waits, paths || (tracked && blocked));
    }
    kani::cover!(waits && !paths && tools && !blocked);
    kani::cover!(waits && !paths && !tools);
    kani::cover!(!waits && tools);
}

fn any_facts() -> HostFacts {
    HostFacts {
        fulfilled: kani::any(),
        live_child: kani::any(),
        live_agent_job: kani::any(),
        live_listener_job: kani::any(),
        incident: kani::any(),
        outstanding: kani::any(),
        halted: kani::any(),
    }
}

/// Over every input: a container never drains around a child, a listener's
/// job, an incident, outstanding work or a halted scope; its agent job holds it
/// exactly until the completion condition is met; nothing else holds it (no
/// wedge); and a further holding fact never turns "waits" into "drained", which
/// is what lets the collector stop early. `cover!`s keep both sides of the
/// agent-job rule and the listener-job case non-vacuous.
#[kani::proof]
fn adhoc_event_host_drains_only_when_idle() {
    let f = any_facts();
    let drained = event_host_drained(f);
    let held = f.live_child || f.live_listener_job || f.incident || f.outstanding || f.halted;
    if held {
        assert!(!drained);
    } else if f.live_agent_job {
        assert!(drained == f.fulfilled);
    } else {
        assert!(drained);
    }

    let more = any_facts();
    let grown = HostFacts {
        fulfilled: f.fulfilled,
        live_child: f.live_child || more.live_child,
        live_agent_job: f.live_agent_job || more.live_agent_job,
        live_listener_job: f.live_listener_job || more.live_listener_job,
        incident: f.incident || more.incident,
        outstanding: f.outstanding || more.outstanding,
        halted: f.halted || more.halted,
    };
    assert!(drained || !event_host_drained(grown));

    kani::cover!(drained && f.live_agent_job);
    kani::cover!(!drained && !held && f.live_agent_job);
    kani::cover!(!drained && f.fulfilled && f.live_listener_job);
    kani::cover!(drained && !event_host_drained(grown));
}

/// Over every input: a cancelled container always closes, any other exactly
/// when no tool and no event sub-process is left.
#[kani::proof]
fn adhoc_closes_after_listeners_exactly_when_idle() {
    let (cancelled, outstanding, live): (bool, bool, bool) =
        (kani::any(), kani::any(), kani::any());
    let closes = closes_after_listeners(cancelled, outstanding, live);
    if cancelled {
        assert!(closes);
    } else {
        assert!(closes != (outstanding || live));
    }
    kani::cover!(closes && cancelled && live);
    kani::cover!(closes && !cancelled);
    kani::cover!(!closes && !outstanding);
}

/// Over every input: a container without `end` listeners never runs any; one
/// that completes naturally always runs them; one that cancels its remaining
/// instances runs them exactly once that rule is active.
#[kani::proof]
fn adhoc_runs_end_listeners_total_and_exact() {
    let (cancelling, after_cancel, has): (bool, bool, bool) =
        (kani::any(), kani::any(), kani::any());
    let runs = runs_end_listeners(cancelling, after_cancel, has);
    if !has {
        assert!(!runs);
    } else if cancelling {
        assert_eq!(runs, after_cancel);
    } else {
        assert!(runs);
    }
    kani::cover!(runs && cancelling);
    kani::cover!(runs && !after_cancel);
    kani::cover!(!runs && has);
}

/// Over every input: a cancel request is dropped only while an `end` listener
/// is open and the rule is active, never around anything it could cancel, and
/// always when the listener is all that is left.
#[kani::proof]
fn adhoc_cancel_keeps_end_listener_total_and_exact() {
    let after_cancel: bool = kani::any();
    let open: bool = kani::any();
    let tools: bool = kani::any();
    let live: bool = kani::any();
    let blocked: bool = kani::any();
    let keeps = cancel_keeps_end_listener(after_cancel, open, tools, live, blocked);
    if !after_cancel || !open || tools || live || blocked {
        assert!(!keeps);
    } else {
        assert!(keeps);
    }
    kani::cover!(keeps);
    kani::cover!(!keeps && after_cancel && open && tools && !live && !blocked);
    kani::cover!(!keeps && after_cancel && open && !tools && live && !blocked);
    kani::cover!(!keeps && after_cancel && open && !tools && !live && blocked);
    kani::cover!(!keeps && !after_cancel && open && !tools && !live && !blocked);
}

/// Over every input: a completion that cancelled nothing, was accepted, or
/// already recorded the cancellation before its `end` listeners records none;
/// any other refusal records it exactly while the wait is active.
#[kani::proof]
fn adhoc_refusal_records_cancel_total_and_exact() {
    let cancelling: bool = kani::any();
    let refused: bool = kani::any();
    let listeners_done: bool = kani::any();
    let wait_active: bool = kani::any();
    let records = refusal_records_cancel(cancelling, refused, listeners_done, wait_active);
    if !cancelling || !refused || listeners_done {
        assert!(!records);
    } else {
        assert_eq!(records, wait_active);
    }
    kani::cover!(records);
    kani::cover!(!records && !cancelling && refused && !listeners_done && wait_active);
    kani::cover!(!records && cancelling && !refused && !listeners_done && wait_active);
    kani::cover!(!records && cancelling && refused && listeners_done && wait_active);
    kani::cover!(!records && cancelling && refused && !listeners_done && !wait_active);
}

/// Over every input, for the rules composed as the engine composes them: a
/// cancelling completion always goes ahead; a natural one exactly when no
/// incident blocks the container and nothing [`waits_for_tools`] counts is
/// outstanding; and a container that waits records it exactly once, never
/// before the wait is active.
#[kani::proof]
fn adhoc_completes_now_total_and_exact() {
    let cancelling: bool = kani::any();
    let wait_active: bool = kani::any();
    let compensation: bool = kani::any();
    let paths: bool = kani::any();
    let tools: bool = kani::any();
    let blocked: bool = kani::any();
    let marked: bool = kani::any();
    let tracked = tracks_completion(wait_active, compensation);
    assert_eq!(!tracked, !wait_active && !compensation);
    let outstanding = waits_for_tools(paths, wait_active, tools, tracked, blocked);
    let now = completes_now(cancelling, blocked, outstanding);
    if cancelling {
        assert!(now);
    } else if wait_active {
        assert_eq!(now, !paths && !tools && !blocked);
    } else {
        assert_eq!(now, !paths && !blocked);
    }
    let records = records_deferral(wait_active, marked);
    if !wait_active || marked {
        assert!(!records);
    } else {
        assert!(records);
    }
    kani::cover!(now && cancelling && blocked && tools);
    kani::cover!(now && !cancelling && tools);
    kani::cover!(!now && !paths && !blocked);
    kani::cover!(!now && !tracked);
    kani::cover!(!now && records);
    kani::cover!(!now && wait_active && !records);
}

/// Over every job state (a failed job is live) and input: a terminal job is
/// never cancelled; a tracked container, or a teardown that may start `end`
/// listeners, leaves no live job behind; otherwise only a cancelling teardown
/// cancels one, and only a failed one.
#[kani::proof]
fn adhoc_cancels_container_job_total_and_exact() {
    let tracked: bool = kani::any();
    let cancelling: bool = kani::any();
    let after_cancel: bool = kani::any();
    let live: bool = kani::any();
    let failed: bool = kani::any();
    kani::assume(live || !failed);
    let cancels = cancels_container_job(tracked, cancelling, after_cancel, live, failed);
    if !live {
        assert!(!cancels);
    } else if tracked || (cancelling && after_cancel) {
        assert!(cancels);
    } else {
        assert_eq!(cancels, cancelling && failed);
    }
    kani::cover!(cancels && tracked && !cancelling);
    kani::cover!(cancels && !tracked && !failed);
    kani::cover!(cancels && !tracked && !after_cancel);
    kani::cover!(!cancels && live && cancelling);
    kani::cover!(!cancels && live && failed);
}
