use super::pick_successor;

/// RF3, 3 nodes. Owner is node `p % 3`; replica order is
/// `[owner, owner+1, owner+2]`. When node 2 (owner of 2,5,8,11) dies, its
/// four orphaned partitions must fan out 2/2 across the two survivors —
/// NOT all land on node 0 (the old first-reachable behaviour).
#[test]
fn dead_owner_partitions_split_evenly_across_survivors() {
    let num_nodes = 3;
    // node 2 down, nodes 0 and 1 up.
    let assign = |p: u64| {
        let owner = (p % 3) as u32;
        let replicas: Vec<u32> = (0..3).map(|i| (owner + i) % 3).collect();
        let reachable: Vec<bool> = replicas.iter().map(|&n| n != 2).collect();
        pick_successor(&replicas, &reachable, num_nodes, p)
    };
    let mut counts = [0usize; 3];
    for p in [2u64, 5, 8, 11] {
        let s = assign(p).expect("a survivor is reachable");
        assert_ne!(s, 2, "never promote the dead owner");
        counts[s as usize] += 1;
    }
    assert_eq!(counts[0], 2, "node0 should inherit 2 of node2's partitions");
    assert_eq!(counts[1], 2, "node1 should inherit 2 of node2's partitions");
}

/// A reachable owner is always the successor — a live head is never displaced.
#[test]
fn reachable_owner_is_never_displaced() {
    let replicas = [2u32, 0, 1];
    let reachable = [true, true, true];
    assert_eq!(pick_successor(&replicas, &reachable, 3, 8), Some(2));
}

/// All survivors compute the same successor for a given partition (agreement),
/// so at most one node promotes.
#[test]
fn all_survivors_agree_on_the_successor() {
    // Owner (node2) down; nodes 0 and 1 evaluate the same inputs.
    let replicas = [2u32, 0, 1];
    let reachable = [false, true, true];
    for p in [2u64, 5, 8, 11] {
        let pick = pick_successor(&replicas, &reachable, 3, p);
        // Deterministic function of shared inputs → identical on every node.
        assert_eq!(pick, pick_successor(&replicas, &reachable, 3, p));
        assert!(matches!(pick, Some(0) | Some(1)));
    }
}

/// With only one survivor reachable, it inherits everything (no even split
/// possible) but the dead owner is still never chosen.
#[test]
fn single_survivor_inherits_all() {
    let replicas = [2u32, 0, 1];
    // Only node 1 up.
    let reachable = [false, false, true];
    for p in [2u64, 5, 8, 11] {
        assert_eq!(pick_successor(&replicas, &reachable, 3, p), Some(1));
    }
}

/// No reachable replica → no successor.
#[test]
fn no_reachable_replica_yields_none() {
    let replicas = [2u32, 0, 1];
    let reachable = [false, false, false];
    assert_eq!(pick_successor(&replicas, &reachable, 3, 5), None);
}
