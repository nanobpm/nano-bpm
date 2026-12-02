//! Equivalence tests: each kernel against the pre-#2048 inline derivation in
//! `Engine::join_kind` / `take_flow` / `has_active_path_to` /
//! `JoinGraph::collect`, exhaustively over a bound.

use super::*;

const CLASSES: [GatewayClass; 3] = [
    GatewayClass::Parallel,
    GatewayClass::Inclusive,
    GatewayClass::Other,
];

/// The old `join_kind`: match the kind, then `(incoming > 1).then_some(join)`.
fn old_join_kind(class: GatewayClass, incoming: usize) -> Option<JoinKind> {
    let join = match class {
        GatewayClass::Parallel => JoinKind::Parallel,
        GatewayClass::Inclusive => JoinKind::Inclusive,
        GatewayClass::Other => return None,
    };
    (incoming > 1).then_some(join)
}

#[test]
fn join_kind_matches_old_derivation() {
    for class in CLASSES {
        for incoming in [0, 1, 2, 3, usize::MAX] {
            assert!(join_kind_of(class, incoming) == old_join_kind(class, incoming));
            assert_eq!(
                take_flow_counts_arrival(class, incoming),
                old_join_kind(class, incoming).is_some()
            );
        }
    }
}

/// The old `has_active_path_to` filters: an active instance passes when in
/// scope and not the join; a queued step only as a flow activation or a
/// triggered catch of the same instance and scope that is not the join.
fn old_live(class: SourceClass, same_instance: bool, same_scope: bool, is_join: bool) -> bool {
    match class {
        SourceClass::ActiveElement => !is_join && same_scope && same_instance,
        SourceClass::FlowActivation | SourceClass::TriggeredCatch => {
            same_instance && same_scope && !is_join
        }
    }
}

#[test]
fn source_is_live_matches_old_derivation() {
    for class in [
        SourceClass::ActiveElement,
        SourceClass::FlowActivation,
        SourceClass::TriggeredCatch,
    ] {
        for bits in 0..8u8 {
            let (a, b, c) = (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0);
            assert_eq!(source_is_live(class, a, b, c), old_live(class, a, b, c));
        }
    }
}

#[test]
fn flow_tokens_matches_old_derivation() {
    for into_join in [false, true] {
        for arrivals in [0usize, 1, 2, u32::MAX as usize, usize::MAX] {
            let old = u32::try_from(if into_join { arrivals } else { 0 }).unwrap_or(u32::MAX);
            assert_eq!(flow_tokens(into_join, arrivals), old);
        }
    }
}

#[test]
fn live_indices_matches_filter_map() {
    let opts = [None, Some(0usize), Some(3)];
    for len in 0..=4usize {
        let total = 3usize.pow(len as u32);
        for mut code in 0..total {
            let mut resolved = Vec::new();
            for _ in 0..len {
                resolved.push(opts[code % 3]);
                code /= 3;
            }
            let old: Vec<usize> = resolved.iter().filter_map(|r| *r).collect();
            assert_eq!(live_indices(&resolved), old);
        }
    }
}
