//! Equivalence of the extracted kernels with the inline derivations they
//! replaced, exhaustively over every input.
use super::*;

fn all_facts() -> impl Iterator<Item = HostFacts> {
    (0u32..128).map(|bits| {
        let b = |i: u32| bits & (1 << i) != 0;
        HostFacts {
            fulfilled: b(0),
            live_child: b(1),
            live_agent_job: b(2),
            live_listener_job: b(3),
            incident: b(4),
            open_path: b(5),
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
    !jobs.iter().any(|&agent| !(f.fulfilled && agent)) && !f.incident && !f.open_path && !f.halted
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
            open_path: false,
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
        let (cancelled, open_path, live) = (b(0), b(1), b(2));
        let waits = !cancelled && (open_path || live);
        assert_eq!(closes_after_listeners(cancelled, open_path, live), !waits);
    }
}
