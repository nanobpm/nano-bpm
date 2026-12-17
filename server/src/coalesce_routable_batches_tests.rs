use super::*;

fn ev(signal_key: u64) -> Event {
    Event::SignalBroadcast {
        signal_key,
        signal_name: "s".into(),
    }
}

fn keys(batches: &[RoutableBatch]) -> Vec<(Vec<u64>, Option<i64>)> {
    batches
        .iter()
        .map(|(events, r)| {
            let ks = events
                .iter()
                .map(|e| match e {
                    Event::SignalBroadcast { signal_key, .. } => *signal_key,
                    _ => unreachable!(),
                })
                .collect();
            (ks, *r)
        })
        .collect()
}

/// #2578 review: an earlier tagged chunk must stay ahead of a later
/// untagged one (grouping by reference used to route untagged first).
#[test]
fn preserves_order_across_references() {
    let out = coalesce_routable_batches(vec![
        (vec![ev(1)], Some(7)),
        (vec![ev(2)], None),
        (vec![ev(3)], None),
        (vec![], Some(7)),
        (vec![ev(4)], Some(7)),
        (vec![ev(5)], Some(8)),
    ]);
    assert_eq!(
        keys(&out),
        vec![
            (vec![1], Some(7)),
            (vec![2, 3], None),
            (vec![4], Some(7)),
            (vec![5], Some(8)),
        ]
    );
}
