# Process id on canonical message subscriptions (#3927)

A message subscription whose canonical copy lives on another partition
records the subscribing process id (capability `subscription-process-id-v1`,
first shipped in v0.27.0), so a synchronous correlation is authorized against
a process-scoped grant. This change does not bump the cluster version: the new
behaviour is gated instead by the capability
`subscription-process-id-envelope-v1`.

- **The leader decides, in the committed entry.** A routed subscription
  opening carries the process id only when the entry's
  `subscription_process_id` bit is set. The leader sets it only once every
  member advertises `subscription-process-id-envelope-v1` (this release and
  later), and an entry carrying it never ships to a peer without that
  capability. Every replica applies the bit as committed, so the group
  journals identical bytes whoever leads.
- **While some member lacks the envelope capability**, entries carry no bit
  and openings omit the process id (the message partition fails closed to a
  wildcard grant), as a pre-#3595 member journals them. The bit is never
  written while such a member is present, and an entry carrying it is never
  sent to a peer lacking the capability: the transport
  (`required_features_for`) refuses it. The reason for this gate is that an
  older binary would drop the bit on decode and re-encode its log without it,
  so its committed bytes would diverge from the leader's.
- **v0.27.0 journals the process id unconditionally**, so in a group mixing
  v0.27.0 with this release routed openings differ between the two binaries
  until every member runs this release. Finish such a rolling upgrade before
  message catch events open subscriptions on other partitions.
- **Once a partition has recorded a process id** (live, from a retained log or
  from a snapshot alone), the node keeps requiring the capability from every
  peer, even after the subscription closes, and routed openings keep carrying
  it.
- **There is no command-derived Raft version fence for id-bearing openings
  (#4062).** Such a fence would make the entries undecodable by v0.27.0,
  which journals the process id unconditionally and must keep decoding them
  for a rolling upgrade from it. Instead, the transport refuses to ship an
  id-bearing `OpenMessageSubscription` to a peer without
  `subscription-process-id-v1`, or an entry carrying the envelope bit to a peer
  without `subscription-process-id-envelope-v1`, and the sticky latch keeps
  requiring the capability after compaction and snapshot install. A
  pre-#3595 binary therefore never receives an id-bearing entry. Once a member
  has journaled one, do not roll that member back to a release before v0.27.0:
  it would drop the process id from its unapplied entries.

The rolling-upgrade scenario
`clustered_startup_tests::subscription_process_id_envelope_rf3` (#4079) pins
this: in an RF=3 group where one member withholds
`subscription-process-id-envelope-v1`, a routed opening commits and applies
on every replica without the process id, no replica latches an id-bearing
subscription, and nothing requires the envelope capability. Once that member
upgrades and every member sees its capability, the next routed opening carries
the process id on every replica.
