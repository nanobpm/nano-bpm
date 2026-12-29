//! Kani harnesses for the pure ad-hoc completion kernels (#4779, #4717). See
//! `formal/kani/README.md`.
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
