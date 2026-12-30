# Ad-hoc sub-processes run their `end` listeners when they cancel remaining instances (#4853)

As in Camunda, an ad-hoc sub-process that completes by cancelling its remaining
instances now runs its `end` execution listeners. This applies when:

- its agent job completes with `completionConditionFulfilled: true` or
  `cancelRemainingInstances: true`;
- its completion condition is met and `cancelRemainingInstances` is `true` (the
  default);
- cancelling the remaining instances is requested over the API.

Before, Nano created no listener job and went straight to the next element.

**What to do**

Make sure a worker serves the `end` listener job types of your ad-hoc
sub-processes. Without one, these sub-processes now wait at the listener.
Instances that already left the sub-process are not affected.

**Rolling upgrade**

There is no new cluster version. A partition switches once every member supports
`adhoc-cancelled-end-listeners-v1`, through the one-way latch described in
[cluster version 23](cluster-version-23.md). Until then the listeners are skipped
as in the previous release. A single node without replication switches at once.
Existing logs replay unchanged, because they hold the resulting events rather than
the commands.
