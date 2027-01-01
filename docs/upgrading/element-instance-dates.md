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

**After a snapshot install (#4957)**

A replica that fell behind and catches up from a Raft snapshot now reports the
elements that ended in the gap with their real state and dates, including those
that also started there. Each replica keeps an ended element in memory and in its
snapshots until the member that projects the partition has projected it, at most
the last 262,144 per partition. With a remote read-model exporter, that is when
the remote target has acknowledged it. A promoted observer projects into memory, so
it keeps them after that too, within the same limit and together with their ended
process instances, and still has them after a restart. Deleting an instance's history also deletes them. A snapshot written before the upgrade
does not have them: elements that ended in its gap are reported as before.

**Rolling upgrade**

There is no new cluster version. A partition starts recording the instants once
every member supports `element-lifecycle-instants-v1`, through the one-way latch
described in [cluster version 23](cluster-version-23.md). Until then its records
keep the shape the previous release writes. A single node without replication
records them at once.

**Process instances (#4791)**

A replica now also keeps the `endDate` of a process instance that ended, so a
member that answers for an unreachable owner reports the same date as the owner.
Before, it reported `null` until it had evicted the instance. Instances that a
member saw end before its upgrade keep `null` in such an answer.
