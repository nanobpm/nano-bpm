# Process id on canonical message subscriptions (#3927)

A message subscription whose canonical copy lives on another partition
records the subscribing process id (capability `subscription-process-id-v1`,
first shipped in v0.27.0), so a synchronous correlation is authorized against
a process-scoped grant. This release keeps cluster version 19.

- **Rolling upgrade from v0.27.0 is supported.** While every member advertises
  `subscription-process-id-v1` (v0.27.0 and later do), every routed
  subscription opening carries the process id, as v0.27.0 always journals it,
  so a mixed v0.27.0/current group journals identical bytes whoever leads.
- **While some member lacks the capability**, the leader marks its entries
  `subscription_process_id_withheld` and openings omit the process id. Upgrade
  through v0.27.0 rather than straight from an earlier release: a v0.27.0
  member carries the id regardless.
- **Once a partition has recorded a process id** (live, from a retained log or
  from a snapshot alone), the node keeps requiring the capability from every
  peer, even after the subscription closes.
