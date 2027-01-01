//! Equivalence of the extracted kernels with the pre-extraction inline
//! derivations of `Engine::adhoc_path_drained` / `adhoc_completion_due` and
//! `Engine::adhoc_waits_for_tools`, and of those for a container hosting an event
//! sub-process (#4717), over every input. Likewise for the inline conditions of
//! `Engine::adhoc_tracks_completion`, `adhoc_completion_deferred`,
//! `cancel_container_jobs` and `complete_adhoc_container_now` (#4826).
use super::*;

/// The `N` lowest bits of `bits` as booleans.
fn flags<const N: usize>(bits: u32) -> [bool; N] {
    std::array::from_fn(|i| bits & (1 << i) != 0)
}

#[test]
fn drained_step_matches_pre_extraction_exhaustively() {
    // The pre-extraction `adhoc_completion_due`, verbatim over the same facts.
    let completion_due =
        |marked: bool, wait: bool, listener: bool| -> bool { marked || (wait && listener) };
    let mut completes = 0;
    for bits in 0..1 << 4 {
        let [declarative, marked, wait, listener] = flags(bits);
        let pre = if declarative || completion_due(marked, wait, listener) {
            DrainedStep::Complete
        } else {
            DrainedStep::NextTurn
        };
        let got = drained_step(declarative, marked, wait, listener);
        assert_eq!(got, pre, "{bits:04b}");
        completes += u32::from(got == DrainedStep::Complete);
    }
    // Only an unmarked agent container without a counting listener continues.
    assert_eq!(completes, 13);
}

#[test]
fn waits_for_tools_matches_pre_extraction_exhaustively() {
    let mut waits = 0;
    for bits in 0..1 << 5 {
        let [paths_empty, wait, active_empty, tracked, blocked] = flags(bits);
        // The pre-extraction guard, verbatim over the same facts.
        #[allow(
            clippy::nonminimal_bool,
            reason = "kept in the shape of the replaced code"
        )]
        let pre = !paths_empty || (wait && !active_empty) || (tracked && blocked);
        let got = waits_for_tools(!paths_empty, wait, !active_empty, tracked, blocked);
        assert_eq!(got, pre, "{bits:05b}");
        waits += u32::from(got);
    }
    // 16 with an open path; without one, 7 of 16 (3 x 3 do not wait).
    assert_eq!(waits, 16 + 7);
}

fn all_facts() -> impl Iterator<Item = HostFacts> {
    (0u32..128).map(|bits| {
        let b = |i: u32| bits & (1 << i) != 0;
        HostFacts {
            fulfilled: b(0),
            live_child: b(1),
            live_agent_job: b(2),
            live_listener_job: b(3),
            incident: b(4),
            outstanding: b(5),
            halted: b(6),
        }
    })
}

/// The pre-extraction body of `Engine::adhoc_event_host_drained`, over the same
/// facts: `jobs` holds, per live job, whether it is the agent's.
fn pre_extraction(f: HostFacts) -> bool {
    if f.live_child {
        return false;
    }
    let mut jobs = Vec::new();
    if f.live_agent_job {
        jobs.push(true);
    }
    if f.live_listener_job {
        jobs.push(false);
    }
    !jobs.iter().any(|&agent| !(f.fulfilled && agent)) && !f.incident && !f.outstanding && !f.halted
}

#[test]
fn drained_matches_the_pre_extraction_derivation_exhaustively() {
    for f in all_facts() {
        assert_eq!(event_host_drained(f), pre_extraction(f), "{f:?}");
    }
}

/// The collector asks twice: with the cheap facts alone, then with all.
#[test]
fn stopping_after_the_cheap_facts_never_changes_the_answer() {
    for f in all_facts() {
        let cheap = HostFacts {
            incident: false,
            outstanding: false,
            halted: false,
            ..f
        };
        let staged = event_host_drained(cheap) && event_host_drained(f);
        assert_eq!(staged, event_host_drained(f), "{f:?}");
    }
}

#[test]
fn closing_after_listeners_matches_the_pre_extraction_derivation_exhaustively() {
    for bits in 0u32..8 {
        let b = |i: u32| bits & (1 << i) != 0;
        let (cancelled, outstanding, live) = (b(0), b(1), b(2));
        let waits = !cancelled && (outstanding || live);
        assert_eq!(closes_after_listeners(cancelled, outstanding, live), !waits);
    }
}

#[test]
fn running_end_listeners_matches_the_pre_extraction_gate_exhaustively() {
    for bits in 0..1 << 3 {
        let [cancel, active, none_declared] = flags(bits);
        // The pre-extraction gate, verbatim over the same facts.
        let pre = (!cancel || active) && !none_declared;
        assert_eq!(
            runs_end_listeners(cancel, active, !none_declared),
            pre,
            "{bits:03b}"
        );
    }
}

#[test]
fn a_cancel_request_keeps_the_listener_as_pre_extraction_exhaustively() {
    let mut keeps = 0;
    for bits in 0..1 << 5 {
        let [active, open, no_tools, blocked, no_event_subprocess] = flags(bits);
        // The pre-extraction predicate, verbatim over the same facts.
        let pre = active && open && no_tools && !blocked && no_event_subprocess;
        let got = cancel_keeps_end_listener(active, open, !no_tools, !no_event_subprocess, blocked);
        assert_eq!(got, pre, "{bits:05b}");
        keeps += u32::from(got);
    }
    assert_eq!(keeps, 1);
}

#[test]
fn a_refusal_records_the_cancellation_as_pre_extraction_exhaustively() {
    let mut records = 0;
    for bits in 0..1 << 4 {
        let [cancel, refused, end_listeners_done, wait] = flags(bits);
        // The pre-extraction condition, verbatim over the same facts.
        let pre = cancel && refused && !end_listeners_done && wait;
        let got = refusal_records_cancel(cancel, refused, end_listeners_done, wait);
        assert_eq!(got, pre, "{bits:04b}");
        records += u32::from(got);
    }
    assert_eq!(records, 1);
}

#[test]
fn tracking_a_completion_matches_the_pre_extraction_rule_exhaustively() {
    for bits in 0..1 << 2 {
        let [wait, compensation] = flags(bits);
        // The pre-extraction rule, verbatim over the same facts.
        let pre = wait || compensation;
        assert_eq!(tracks_completion(wait, compensation), pre, "{bits:02b}");
    }
}

#[test]
fn completing_now_matches_the_pre_extraction_guard_exhaustively() {
    let mut completes = 0;
    for bits in 0..1 << 3 {
        let [cancel, blocked, outstanding] = flags(bits);
        // The pre-extraction guard that parked the completion, verbatim.
        let parks = !cancel && (blocked || outstanding);
        let got = completes_now(cancel, blocked, outstanding);
        assert_eq!(got, !parks, "{bits:03b}");
        completes += u32::from(got);
    }
    assert_eq!(completes, 5);
}

#[test]
fn recording_a_deferral_matches_the_pre_extraction_condition_exhaustively() {
    for bits in 0..1 << 2 {
        let [completing, wait] = flags(bits);
        // The pre-extraction condition, verbatim over the same facts.
        let unmarked = !completing;
        let pre = unmarked && wait;
        assert_eq!(records_deferral(wait, completing), pre, "{bits:02b}");
    }
}

#[test]
fn cancelling_a_container_job_matches_the_pre_extraction_filter_exhaustively() {
    let mut cancels = 0;
    for bits in 0..1 << 5 {
        let [tracks, cancel, after_cancel, live, failed] = flags(bits);
        // The pre-extraction filter, verbatim over the same facts.
        let tracked = tracks || (cancel && after_cancel);
        let pre = if tracked { live } else { cancel && failed };
        let got = cancels_container_job(tracks, cancel, after_cancel, live, failed);
        assert_eq!(got, pre, "{bits:05b}");
        cancels += u32::from(got);
    }
    // Half of the 20 tracked inputs, and 2 of the 4 untracked cancelling ones.
    assert_eq!(cancels, 10 + 2);
}
