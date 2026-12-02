//! Kani harnesses for the join bookkeeping kernels (#2048). Compiled only
//! under `cargo kani`; see `formal/kani/README.md`.

use super::*;

fn any_class() -> GatewayClass {
    match kani::any::<u8>() % 3 {
        0 => GatewayClass::Parallel,
        1 => GatewayClass::Inclusive,
        _ => GatewayClass::Other,
    }
}

fn any_source() -> SourceClass {
    match kani::any::<u8>() % 3 {
        0 => SourceClass::ActiveElement,
        1 => SourceClass::FlowActivation,
        _ => SourceClass::TriggeredCatch,
    }
}

/// `take_flow`'s arrival decision and `join_kind_of` are total and exact: a
/// flow counts an arrival iff its target is a parallel/inclusive gateway with
/// more than one incoming flow, and the kind is preserved.
#[kani::proof]
fn take_flow_arrival_total_and_exact() {
    let class = any_class();
    let incoming: usize = kani::any();
    let kind = join_kind_of(class, incoming);
    let counts = take_flow_counts_arrival(class, incoming);
    kani::cover!(counts);
    kani::cover!(!counts && class != GatewayClass::Other);
    assert!(counts == (incoming > 1 && class != GatewayClass::Other));
    assert!(counts == kind.is_some());
    if let Some(k) = kind {
        assert!((k == JoinKind::Parallel) == (class == GatewayClass::Parallel));
    }
}

/// The active-path collector's decisions are total and exact: a live source is
/// in the join's instance and scope, is not the join; a flow token count is zero off the join and saturates.
#[kani::proof]
#[kani::unwind(4)]
fn active_path_collector_total_and_exact() {
    let class = any_source();
    let (same_instance, same_scope, is_join): (bool, bool, bool) =
        (kani::any(), kani::any(), kani::any());
    let live = source_is_live(class, same_instance, same_scope, is_join);
    kani::cover!(live && class == SourceClass::TriggeredCatch);
    kani::cover!(!live && class == SourceClass::ActiveElement);
    assert!(live == (same_instance && same_scope && !is_join));

    let into_join: bool = kani::any();
    let arrivals: usize = kani::any();
    let tokens = flow_tokens(into_join, arrivals);
    assert!(into_join || tokens == 0);
    if into_join {
        assert!(
            tokens as usize == arrivals || (tokens == u32::MAX && arrivals > u32::MAX as usize)
        );
    }

    let resolved: [Option<usize>; 3] = [kani::any(), kani::any(), kani::any()];
    let out = live_indices(&resolved);
    let expected = resolved.iter().filter(|r| r.is_some()).count();
    kani::cover!(out.len() == 2);
    assert!(out.len() == expected);
    if let Some(first) = out.first() {
        assert!(resolved.iter().find_map(|r| *r) == Some(*first));
    }
}
