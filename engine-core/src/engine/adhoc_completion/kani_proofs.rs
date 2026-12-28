//! Kani harnesses for the pure ad-hoc completion kernels (#4779). See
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
