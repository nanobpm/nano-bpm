# Cluster version 17: authorization enforcement policy stamp (#3455, #3597)

The release that ships #3455 supports cluster version **17**
(`CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2`) and snapshot format **12**.
The capability `authz-enforcement-policy-v3` covers only reading that stamp
and snapshot format. Fenced commands and state (the downgrade fence below,
and the stamp-17 entries and format-12 snapshots written after it) require
`authz-enforcement-policy-fence-v1`, which implies `-v3`. Releases v0.21
through v0.24.0 decode the replicated authorization enforcement policy but do
not check commands against it, so a node downgraded to one of them would apply
commands its peers refuse. v0.24.1 enforces the policy. The policy rolls in two
steps (#3597):

- **Rolling transition (v0.24.1 compatible).** This release advertises both
  `authz-enforcement-policy-v2` (enforces the policy per command, as v0.24.1
  does), `-v3` and `authz-enforcement-policy-fence-v1`. Until the downgrade
  fence below is applied, a policy-bearing entry
  keeps the stamp v0.24.1 reads, snapshots keep the format v0.24.1 reads
  (8, or 9 with identity revisions), and the policy command and the peer
  requirement need only `-v2`. So a cluster that already enforces the policy
  on v0.24.1 rolls one node at a time without losing quorum, and v0.24.1
  members keep rejecting unauthorized writes throughout. v0.21 through
  v0.24.0 advertise only `-v1`, so they still block the policy and cannot join
  a cluster that enforces it.
- **Downgrade fence (one way).** Once the policy is in force and every voter
  advertises `authz-enforcement-policy-fence-v1` (a #3455 release advertises
  `-v3` but cannot decode the fence, so it does not count), the leader commits
  `Command::FenceEnforcementPolicy`. Every partition records the sticky
  `EnforcementPolicyFenced` event. From then on, policy-bearing entries are
  stamped 17 (decided from the applied fence, so every leader stamps alike),
  snapshots are written at format 12, and every member must advertise the
  fence capability. A single node records the fence inline with the first
  policy write, or on start-up when the policy is already in force (#3569).
- **The fence survives compaction.** v0.24.1 and earlier refuse format 12.
  Their fallback, the replay migrator, then meets the `EnforcementPolicyFenced`
  record in the journal (hot tail or cold archive), a variant they do not
  know, and fails closed. They never silently reload the policy-bearing log as
  a policy they do not honour (`a_previous_release_refuses_to_restart_after_compaction`).
  Before the fence, a downgrade to v0.24.1 stays possible, which is safe
  because v0.24.1 enforces the policy.
