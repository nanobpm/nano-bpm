//! Grouping of the cluster publish fan-out into sends (#3454 review).

use super::publish_fanout_group_sends;

#[test]
fn groups_by_node_for_a_plain_publish() {
    let sends = publish_fanout_group_sends(&[(2, 0), (2, 1), (3, 2)], false);
    assert_eq!(sends, vec![(2, vec![0, 1]), (3, vec![2])]);
}

#[test]
fn synchronous_correlation_sends_one_partition_per_request() {
    // Split leadership: node 2 is addressed for both partitions but may
    // lead only one; each must be proven by its own reply (#3454 review).
    let sends = publish_fanout_group_sends(&[(2, 0), (2, 1)], true);
    assert_eq!(sends, vec![(2, vec![0]), (2, vec![1])]);
}
