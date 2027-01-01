# Listener jobs can no longer throw a BPMN error (#4839)

As in Camunda, a BPMN error thrown from an execution listener or task listener
job is now rejected with `INVALID_STATE` (HTTP 409):

> Cannot throw BPMN error from EXECUTION_LISTENER job with key '…', type '…' and
> processInstanceKey '…'

The job is unchanged: it keeps its lock and retries, and the worker can still
complete or fail it. Before, Nano accepted the error. A matching boundary event or
event sub-process caught it; otherwise it raised an incident whose resolution
skipped the remaining listeners and could skip a sub-process altogether.

**What to do**

- **Workers:** a listener worker that throws BPMN errors must fail the job
  instead. A model that relied on catching a listener's error must throw it from
  the element's own job or from an error end event.
- **Existing incidents:** an unhandled-error incident that a listener job left
  before the upgrade can be resolved as usual. Resolving it creates that
  listener's job again; earlier listeners do not run again. In a cluster, resolve
  these incidents after the switch described below. An incident resolved before
  the upgrade is not repaired.

**Rolling upgrade**

There is no new cluster version. A partition switches to the new rules once every
member supports `listener-job-error-rejection-v1`, through the one-way latch
described in [cluster version 23](cluster-version-23.md). Until then errors and
incidents are handled as in the previous release. A single node without
replication switches at once. Existing logs replay unchanged, because they hold
the resulting events rather than the commands.
