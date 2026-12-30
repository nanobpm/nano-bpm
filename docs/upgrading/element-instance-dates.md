# Element instance `startDate` and `endDate` come from the log (#4906)

Each element instance's `startDate` and `endDate` are now recorded in the log
when the element starts and ends. Before, each node used the time at which it
projected the record, so the dates could differ between replicas and changed
when a node rebuilt its read model. The API fields, their format and their
nullability are unchanged.

**What to do**

Nothing. Elements that started or ended before the upgrade have no recorded
instant. They keep the date already stored, and a read model rebuilt from the
log dates them at the time of the rebuild, as before.

**Rolling upgrade**

There is no new cluster version. A partition starts recording the instants once
every member supports `element-lifecycle-instants-v1`, through the one-way latch
described in [cluster version 23](cluster-version-23.md). Until then its records
keep the shape the previous release writes. A single node without replication
records them at once.
