//! Kani harness for the ad-hoc completion kernels (#4717). See
//! `formal/kani/README.md`.
use super::*;

fn any_facts() -> HostFacts {
    HostFacts {
        fulfilled: kani::any(),
        live_child: kani::any(),
        live_agent_job: kani::any(),
        live_listener_job: kani::any(),
        incident: kani::any(),
        open_path: kani::any(),
        halted: kani::any(),
    }
}

/// Over every input: a container never drains around a child, a listener's
/// job, an incident, an open path or a halted scope; its agent job holds it
/// exactly until the completion condition is met; nothing else holds it (no
/// wedge); and a further holding fact never turns "waits" into "drained", which
/// is what lets the collector stop early. `cover!`s keep both sides of the
/// agent-job rule and the listener-job case non-vacuous.
#[kani::proof]
fn adhoc_event_host_drains_only_when_idle() {
    let f = any_facts();
    let drained = event_host_drained(f);
    let held = f.live_child || f.live_listener_job || f.incident || f.open_path || f.halted;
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
        open_path: f.open_path || more.open_path,
        halted: f.halted || more.halted,
    };
    assert!(drained || !event_host_drained(grown));

    kani::cover!(drained && f.live_agent_job);
    kani::cover!(!drained && !held && f.live_agent_job);
    kani::cover!(!drained && f.fulfilled && f.live_listener_job);
    kani::cover!(drained && !event_host_drained(grown));
}

/// Over every input: a cancelled container always closes, any other exactly
/// when no path and no event sub-process is left.
#[kani::proof]
fn adhoc_closes_after_listeners_exactly_when_idle() {
    let (cancelled, open_path, live): (bool, bool, bool) = (kani::any(), kani::any(), kani::any());
    let closes = closes_after_listeners(cancelled, open_path, live);
    if cancelled {
        assert!(closes);
    } else {
        assert!(closes != (open_path || live));
    }
    kani::cover!(closes && cancelled && live);
    kani::cover!(closes && !cancelled);
    kani::cover!(!closes && !open_path);
}
