import type { ObserverReplica } from "../gen";

/**
 * Label for an observer replica of a partition (ADR 0072, #3591):
 * `node 3 (lag 0)`. The lag is known only when the answering gateway leads the
 * partition, so otherwise it is just `node 3`.
 */
export function observerLabel(o: ObserverReplica): string {
  return o.replication_lag === null
    ? `node ${o.node_id}`
    : `node ${o.node_id} (lag ${o.replication_lag})`;
}
