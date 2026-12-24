# Determinism corpus (ADR 0066 slice 6)

`corpus.rs` builds the command corpus, `runner.rs` replays it (and is copied
into a previous-release checkout by `scripts/determinism-ci.sh prev-release`),
`compare.rs` compares record files.

## Previous-release gate (#1698)

The previous release replays the same corpus as HEAD. Nothing is dropped or
ignored silently:

1. **Explained drops.** Every entry the previous release cannot decode — an
   unknown command variant, an unknown model shape, or a *lossy* decode (a
   non-default field its `Command` type ignores) — must be explained by the
   additive set `vocabulary(golden @ HEAD) − vocabulary(golden @ prev tag)`
   over `tests/fixtures/golden/` (`command_shapes` / `event_shapes` pin the
   corpus's own vocabulary). An unexplained drop fails, and the kept share
   must clear `corpus::MIN_KEPT_PERCENT`. A lossy field that holds HEAD's
   default is kept (ignoring it is the field's own back-compatible meaning).
2. **Erased additive fields.** Golden-added fields the previous release never
   emits are erased from both sides before comparison.
3. **`divergence-allowlist.json`** ratifies behavioural changes:
   * `observational_variants` — new event variants filtered from the HEAD
     stream; any other golden-added variant HEAD emits fails.
   * `divergences` — per corpus scenario (`Gen::scenario`), the declared
     `expected` normalizations (`reorder`, `remint_keys`, `only_in_prev` /
     `only_in_head` event patterns, each matching a `variant` and optionally
     its `element_id`, `from` flow source, or a `variable` name it writes).
     An entry still differing after them is an *undeclared extra divergence*
     and fails. The `only_in_*` patterns
     reconcile at **scenario level**: a ratified `reorder` divergence may
     move an event across entries (#1244 fires a parallel join's activation
     in a later entry than the first arriving token's), so the multiset of
     matched events on one side must equal the other side's — a cross-entry
     move balances, a pattern removed but never re-added still fails. The
     balance keeps lifecycle kind, canonical entity, scope and occurrence
     counts, so a deleted, duplicated or re-scoped event fails. The one
     exception is a #1244 *parked* join: prev's exactly-one
     `ElementActivating` + `ElementActivated` for an entity head only opens
     (`ParallelJoinOpened`) and never activates.

   Every entry names its `issue`, the `introduced_in` release, an `upgrade`
   mode and a `rationale` that names that mode and says why it applies.
   `introduced_in` is DERIVED, never hand-guessed: it must be the next
   gateway release (the pending `server/Cargo.toml` bump). With no bump
   committed, an entry need only be unreleased (after the latest tag); the
   release-bump PR then requires every entry to equal exactly the version it
   cuts, before any boundary is recorded. CI's `check-allowlist-introduced-in`
   step (`scripts/check-allowlist-introduced-in.mjs`, #1801) fails the PR
   otherwise — a guessed future version becomes a spurious append-only
   `upgrade-boundaries.json` entry the ledger can never remove (#1528's
   entries were labelled v0.0.29 but shipped in v0.0.28).
   Raft members **re-execute** committed commands (ADR 0066, "Rolling
   upgrade", option C), so an allowlisted divergence makes mixed-version
   members disagree unless gated. `upgrade` is required and is exactly one of:
   * `feature-gated` — the new behaviour runs only once every voter AND
     learner advertises the capability (#1661 cluster-join feature
     advertisement); the old behaviour runs until then.
   * `upgrade-boundary` — the release requires an all-nodes-same-version
     (quiesced) upgrade; no rolling upgrade across it. Every such entry must
     be called out in the release notes (RELEASE.md §1a). Since #1702 the
     cluster-join handshake ENFORCES the boundary: record the entry in the
     append-only `upgrade-boundaries.json` ledger too (the gateway build
     fails otherwise); `nano-falcon-protocol/build.rs` derives the boundary
     table from that ledger, so expiring the allowlist entry never lifts the
     restriction. A member whose version straddles a recorded boundary — or
     that advertises no version at all — is refused at join.

   A divergence whose declared `only_in_*` events have NO counterpart on the
   other build — the change adds (or stops emitting) events outright rather
   than moving them (#1528: an MI user task's `UserTaskCreated` per child,
   which the previous release never emits) — can never balance. Ratify it
   with the explicit `"unbalanced": {"reason": "…"}` marker on the scenario's
   `expected`: the marker is valid only with a non-empty `reason` and the
   divergence's `issue` named, stays scoped to its scenario, and everything
   outside the declared patterns is still compared strictly per entry. Use
   it only for an upgrade-boundary behavioural change a human has reviewed;
   it weakens the lost-event guard for that scenario.

   Release-note line for the current `upgrade-boundary` entries (the
   `cross-release` command also prints each one as an `UPGRADE BOUNDARY`
   line to call out): "**Behaviour change at the upgrade boundary: this
   release changes what a task does when one of its boundary timers cannot
   be armed (e.g. an unparsable `timeCycle`): the task's activation now fails
   with an incident and creates no job or user task, as Zeebe does, where the
   previous release created the job and raised the incident beside it
   (https://github.com/nanobpm/nano-bpm/issues/1917). Raft members re-execute
   committed commands, so a rolling upgrade would leave replicas' journals
   and state permanently divergent — do NOT roll this release across the
   cluster. Upgrade only with the cluster quiesced and ALL members on this
   release; upgrading the remaining members afterwards does not undo a
   divergence a mixed-version window already wrote.**"

   and: "**Behaviour change at the upgrade boundary: this
   release changes when a call activity's child process is activated (Zeebe
   parity, #2107 — https://github.com/nanobpm/nano-bpm/issues/2107): the
   child's activation is now a queued follow-up that runs behind activations
   already queued, and a call activity torn down before that turn (e.g. by a
   terminate end on a sibling branch) spawns no child. Raft members re-execute
   committed commands, so a rolling upgrade would leave replicas' journals and
   state permanently divergent — do NOT roll this release across the cluster.
   Upgrade only with the cluster quiesced and ALL members on this release;
   upgrading the remaining members afterwards does not undo a divergence a
   mixed-version window already wrote.**"

   Release-note line for the #2108 entry (`forked-parallel-multi-instance`,
   next release after v0.15.0): "**Behaviour change at the upgrade boundary:
   a parallel multi-instance activity now activates its instances through a
   batch step, as Zeebe does, so a branch forked alongside it can activate
   before the first instance and the same command assigns its element and job
   keys to different elements than the previous release did
   (https://github.com/nanobpm/nano-bpm/issues/2108). Raft members re-execute
   committed commands, so do NOT roll this release across the cluster.
   Upgrade only with the cluster quiesced and ALL members on this release.**"

   Release-note line for the #1999 entry (`multi-instance-body-output-mapping`):
   "**Behaviour change at the upgrade boundary: a
   multi-instance activity's output mappings now run per inner instance only;
   the multi-instance body no longer re-applies them at body completion
   (Zeebe parity, #1999). Raft members re-execute committed commands, so a
   rolling upgrade would leave replicas' journals and state permanently
   divergent — do NOT roll this release across the cluster. Upgrade only with
   the cluster quiesced and ALL members on this release; upgrading the
   remaining members afterwards does not undo a divergence a mixed-version
   window already wrote.**"

   Release-note line for the #2137 entry (`message-start-lock`):
   "**Behaviour change at the upgrade boundary: a message start event now
   allows only one ACTIVE instance per non-empty correlation key, as Zeebe
   does — a message published with the same key while that instance is
   active starts no second instance (it waits for the holder to end when it
   has a time-to-live, and is dropped otherwise), where the previous release
   started another instance (https://github.com/nanobpm/nano-bpm/issues/2137).
   Raft members re-execute committed commands, so a rolling upgrade would
   leave replicas' journals and state permanently divergent — do NOT roll
   this release across the cluster. Upgrade only with the cluster quiesced
   and ALL members on this release.**"

   Release-note line for the #1943 ledger entry (`message-delivery-record`,
   v0.16.0): "**Behaviour change at the upgrade boundary: partition 0 now
   records each multi-partition buffered publication carrying a `messageId`
   (`MessageDeliveryRecorded`) and rejects a re-delivery of the same
   publication as ALREADY_EXISTS, so a retried publish never starts its
   message-start instances twice
   (https://github.com/nanobpm/nano-bpm/issues/1943). Raft members
   re-execute committed commands, so do NOT roll this release across the
   cluster. Upgrade only with the cluster quiesced and ALL members on this
   release.**" It has no allowlist entry: the corpus runs a single-partition
   engine, where partition 0 is always the buffering partition and never
   emits the record, so an entry would be stale; the ledger records the
   boundary (already enforced at v0.16.0).

   Release-note line for the #2229 ledger entry (`deployment-raft-log`,
   v0.16.0): "**Behaviour change at the upgrade boundary: under Raft
   (RF>1) a deployment (and a definition suspension) is now a command in
   partition 0's Raft log, proposed through partition 0's current leader,
   so every replica of partition 0 folds the same deployment events —
   message-start subscriptions and timer-start arming included — and a
   message start after a partition-0 leader change starts exactly one
   instance (https://github.com/nanobpm/nano-bpm/issues/2229). The previous
   release applied the deployment outside the log on partition 0's owner
   only. Do NOT roll this release across the cluster. Upgrade only with the
   cluster quiesced and ALL members on this release.**" It has no allowlist
   entry: the corpus replays engine commands, whose events do not change —
   only the server path that carries the deploy does — so an entry would be
   stale; the ledger records the boundary.

   Release-note line for the #2370 ledger entry
   (`call-tree-activation-budget`, v0.16.0): "**Behaviour change at the
   upgrade boundary: the per-command activation budget is now shared by a
   whole call tree (a process and every process it calls), so a process that
   forks into several calls to itself parks under a `STEP_BUDGET_EXCEEDED`
   incident instead of growing exponentially within one command
   (https://github.com/nanobpm/nano-bpm/issues/2370). The leader stamps the
   budget semantics into every Raft entry (the command travels under
   `call_tree_command` instead of `command`) and every replica applies the
   entry under the stamp, so an entry a previous-release leader wrote
   re-applies with per-instance budgets on every member, and a
   previous-release member REJECTS (fails closed on) every entry this
   release's leader writes rather than applying it differently. Do NOT
   roll this release across the cluster. Upgrade only with the cluster
   quiesced and ALL members on this release.**" It has no allowlist entry:
   the corpus has no call tree near the budget, so its events do not change
   and an entry would be stale; the ledger records the boundary.

   An entry **expires** (must be removed) once the
   previous release is at or past `introduced_in`, and a **stale** entry —
   one the run never needs — fails too, so the file cannot drift. The
   gateway release workflow prunes the expired entries itself: its
   `prune-allowlist` job opens the removal PR at the tag push (#1801,
   RELEASE.md §2a).

Self-tests: `tests/determinism_corpus.rs` (`prev_release_gate_*`).

## Event replay across releases (ADR 0074 section 1, #4334)

The gate above re-executes **commands** on both releases. A standby (ADR 0074)
never re-executes: it loads the source's snapshot and **applies** the source's
recorded events with `Engine::apply_replayed_events`, as recovery does. So the
last step of `scripts/determinism-ci.sh prev-release` runs
`examples/event_replay_check.rs`: HEAD takes the previous release's own
records with a state checkpoint after every entry (`prev-final.jsonl`, run
with `--state-every 1`), its snapshot at the mixed-binary split
(`prev-snap.json`) and its final live snapshot (`prev-final.json`), rebuilds
the engine twice — snapshot + tail, and a full `Engine::replay` — and requires
both to equal the previous release's state after **every** entry (and its
live state at the end). A final-state-only comparison would let a later event
(a deletion, a lease expiry) erase a wrongly applied effect. Every state is decoded and
re-encoded by HEAD, so the comparison is release-neutral; `now` is masked
(replay starts at 0 by design), and the key allocator only has to be `>=` the
live one (replay advances past a caller-named key, e.g. the cold-orphan
quarantine incident's instance key, that the live engine never minted).

A change to what `state::apply` does with an event, with its serde shape
unchanged, fails it. So does a corpus that stops emitting one of the areas a
standby must carry (`REQUIRED_KINDS`: leased jobs, timers, user tasks,
messages, incidents, decisions, multi-instance, identity, cluster variables).
`engine-core/tests/event_replay_check.rs` guards the check itself (green on
HEAD's own records; red on a changed event effect, an erased wrong value or lease
deadline, a missing checkpoint, a missing area, a key allocator below the live
one).
