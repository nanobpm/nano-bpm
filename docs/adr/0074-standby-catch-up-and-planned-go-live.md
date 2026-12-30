# ADR 0074 — Standby catch-up with history, and planned go-live

Status: **Accepted**, 2026-12-24.
Date: 2026-12-24
Relates to: issue https://github.com/nanobpm/nano-bpm/issues/4317 (this decision), epic
https://github.com/nanobpm/nano-bpm/issues/4316; ADR 0072 (`0072-observer-nodes.md`), ADR 0070
(`0070-dedicated-internal-cluster-listener.md`), ADR 0066 (`0066-replication-model.md`), ADR 0003
(write-path durability tiers). Blocking for step 6: https://github.com/nanobpm/nano-bpm/issues/3704,
https://github.com/nanobpm/nano-bpm/issues/4303. Related: https://github.com/nanobpm/nano-bpm/issues/1784,
https://github.com/nanobpm/nano-bpm/issues/3732.

Line references are to `main` at `c7eae302`. Claims marked **(open)** were not verified while
writing this ADR. They must be settled before the slice that depends on them is built.

## Context

A single-node server (no Raft) can only be upgraded by stopping it. In a rehearsal on a 9.4 GB data
directory, the first start of a newer release took 562 s, almost all of it with the API down. Changing
the replication mode of an existing data directory is not supported, so there is no way from one node
to RF=3 that keeps the data.

Observers (ADR 0072) come close, but they do not do this:

- they need Raft;
- they hold engine state but no read-model history;
- promotion is for disasters and refuses while a voter is reachable;
- changing the observer set needs a full-cluster restart.

The epic proposes a **standby**. A new node attaches to a running source, copies its state and
history, tails its journal by applying events, and takes over when the operator says so. This ADR
settles the design and answers the epic's questions from the code.

## How the single node stores its state today

- **Journal.** The active segment is `journal.jsonl`. It is sealed into
  `journal.seg.<start:020>.jsonl` past `NANOBPMN_JOURNAL_SEGMENT_BYTES` (default 128 MiB) or when a
  snapshot rotates it (`server/crates/nano-server-storage/src/seglog.rs:49-81`). A record is one JSON
  line, or `<partition>\t<json>` on the multi-partition path. It may be wrapped in a CRC-checked
  compressed frame (`seglog.rs:90-120`).
- **Snapshot.** `snapshot.<covered:020>.bin` in the v3 chunked streaming framing
  (`seglog.rs:1057`, `write_snapshot` `seglog.rs:2242`, `write_snapshot_streaming` `seglog.rs:2261`).
  The engine snapshot format is `SNAPSHOT_FORMAT_VERSION = 18`
  (`engine-core/src/engine/memory.rs:1743`). A newer one is refused (`seglog.rs:1627`, `:1869`).
- **Compaction.** `compact` / `compact_multi` (`seglog.rs:2314`, `:3969`) remove sealed segments
  covered both by the snapshot and by the read model's exported position. They archive each one into
  `journal.cold.<start>.<end>.jsonl.z` before deleting it (`archive_cold_segment`, `seglog.rs:2465`).
- **Recovery applies events. It never re-executes commands.** `recover` (`seglog.rs:1991-2203`) loads
  the latest snapshot with `Engine::from_snapshot` and applies the tail with
  `Engine::apply_replayed_events` (`engine-core/src/engine/memory.rs:357-382`), which runs
  `state::apply` per event and advances the key allocator. Without a usable snapshot it runs
  `Engine::replay_partition` (`engine-core/src/engine/setup.rs:1296-1336`) or `migrate_by_replay`
  over the cold archive plus the hot tail, and fails closed when history has a gap.
- **Read model.** The read model is a projection of the event stream: it "can always be rebuilt by
  replaying the journal" (`read-model/src/store.rs:10-17`). Its cursor is `exported_position`
  (`store.rs:6471`), and batches are written by `export_at` (`store.rs:6825`), one exporter thread
  per partition (`server/src/main.rs:6232`, `:6464-6492`). After compaction a rebuild also needs
  the terminal archive (`replay_terminal_archive`, `store.rs:7349`; `store.rs:2887-2902`). So in
  practice the read model is **not** rebuildable from the hot journal alone.

This is what makes the standby possible. The source already writes everything the engine needs as an
ordered, versioned event log, and recovery already proves that "snapshot + events" rebuilds the
engine.

## Experiment: does applying the event tail reproduce live state?

A throwaway program (not committed) was built three times: against `engine-core` at `v0.27.0`, at
`v0.29.0`, and at `main`. Each build ran the same workload through **commands**, as a live engine
does:

- deploy a process `start → service task → 60 s timer → user task → end`;
- create 40 instances, take a snapshot after 20 of them (event 191);
- activate 30 jobs with a 30 s lease, complete 20 of them, and fire the timers at `t + 70 s`.

That gives 672 events, with live instances in every waiting state (job open, job leased, timer
fired, user task open). Each build wrote its events, its mid-run snapshot and its final live
snapshot as JSON. A second program, built on `main` only, read each of the three outputs.

| Check | main → main | v0.29.0 → main | v0.27.0 → main |
|---|---|---|---|
| On the generating release: live `State` == full replay of its events | equal | equal | equal |
| On the generating release: snapshot@191 + events 191..672 == live `State` and key high-water | equal | equal | equal |
| Old events decode under `main` serde | yes, 672/672 | yes | yes |
| Old snapshot decodes under `main` | yes | yes | yes |
| On `main`: old snapshot + old tail == `main` full replay (`State`, `next_local`) | equal | equal | equal |
| Old live snapshot JSON vs `main` full replay snapshot JSON | only `now` differs | only `now` differs | only `now` differs |
| `main` continues: `complete_job` on the 30 leased jobs | 10 accepted, 20 rejected as already completed | same | same |

`now` differs by design. Replay starts with `now: 0` (`setup.rs:1325-1336`), and the server sets the
clock from its wall clock on the next command.

**Result.** For this workload, applying the recorded events reproduces the live engine state
exactly, on the same release and across two release gaps. A newer engine continues correctly on the
result.

**What the experiment does not cover (open):**

- Only one workload. Gateways, messages, call activities, multi-instance bodies, boundary events,
  incidents, identity and cluster variables were not exercised. The cross-release harness (issue I5
  below) must use the determinism and golden-replay corpora (`engine-core/tests/golden_replay.rs`,
  `engine-core/tests/determinism_corpus.rs`), not this workload.
- Engine only. Nothing went through the server's `seglog` recovery, the read model, lean snapshots
  (`var-store.sqlite`, `server/src/main.rs:42754-42767`) or the variable spill.
- State that recovery rebuilds outside the event fold was not compared: `terminal_deadline_stamps`
  (empty after `from_snapshot`, `memory.rs:165`), `stranded_watch`, `spill_index`, `feel_env`
  (`setup.rs:1325-1336`).
- Partition 0 only. Multi-partition `recover_multi` (`seglog.rs:3377`) was not exercised.

It also confirms the shape of the problem. Events carry outcomes, not decisions, so a newer release
applying old events reproduces the old release's decisions. It does not re-decide them. This is the
property the cross-release takeover relies on. Its limit: if the newer release changes the *meaning*
of an event (what `state::apply` does with it), the standby diverges silently. That is what the
attach check below must prevent.

## Decision

### 1. Applying events is the replication primitive, with a checked release window

The standby applies the source's events with `apply_replayed_events`. It never re-executes commands.
This is the same code path as recovery, so the standby is "recovery that never ends".

Allowed release pairs: **source release ≤ standby release**, and the standby can decode and apply
every event variant and snapshot format the source writes. Concretely, at attach the standby checks:

1. the source's snapshot format version is ≤ its own `SNAPSHOT_FORMAT_VERSION`; otherwise it refuses
   (the existing `FormatMismatch` rule, `seglog.rs:1627`);
2. the source's model-capability set (`engine-core/src/model_capability.rs`, `MODEL_CAPABILITIES`)
   is a subset of its own;
3. the source release is not older than the oldest release in the golden replay corpus that the
   standby's build passes (the corpus is the evidence that old events still apply with the same
   meaning).

A newer source than standby is refused. Downgrade is not supported this way. During catch-up,
any event the standby cannot decode is the typed `EventDecodeError::UnknownVariant`
(`engine-core/src/event.rs:4601`). The standby stops applying, reports it, and refuses to go live.
It never skips an event.

**(open)** Whether rule 3 can be a recorded minimum release number, or must be a capability
handshake. The corpus today pins serde shapes. It does not, by itself, prove that `state::apply`
gives an event the same meaning across releases. Issue I5 must add that check.

### 2. Inventory: what is copied, replicated or not moved

"Copied" means part of the base copy at one journal position. "Replicated" means kept current during
catch-up by the event tail. "Not moved" means documented as staying behind.

| Item | Where | Decision | Reason |
|---|---|---|---|
| Engine snapshot (`snapshot.*.bin`, `msnapshot.bin`) | data dir (`seglog.rs:56`, `:2280`) | Copied | The base of engine state. |
| Sealed segments from the lowest copied read-model shard cursor `R_min` (or the snapshot, if lower) through the base position | data dir | Copied | The tail between the snapshot and `B`, plus the events from each shard's cursor to `B`, which the standby projects into that shard without reapplying them to the engine (section 3). |
| Events after the base position | source journal | Replicated | The tail stream. |
| Cold archive `journal.cold.*.jsonl.z` | data dir (`seglog.rs:2425-2431`) | Copied | `migrate_by_replay` needs it to rebuild on a format break. Without it, the standby's first breaking upgrade fails closed. |
| Journal sidecars: `journal.head`, `journal.pphead`, `.ppmeta`, `journal.incarnation`, rebase and backfill floors, reseed markers (`seglog.rs:54-62`, `:1084`, `:1129`, `:1198`, `:4366`, `:4577`) | data dir | **Not copied, regenerated** | They describe the source's own files. The standby writes its own when it lays down the copy. **(open)** Whether the rebase floor must carry over. Issue I2 decides, with a test that recovery accepts the copy. |
| Read model `read-model.sqlite` and shards `read-model.p<N>.sqlite` | data dir (`main.rs:45470`, `:5173-5186`) | Copied, then replicated | It holds history the journal no longer has. The standby projects the tail through its own exporter from the copy's `exported_position`. If ADR 0075's split is adopted, the hot and history files must be copied by one coordinated procedure (ADR 0075, invariant L3). |
| `<shard>.archive-epoch` | data dir (`main.rs:6838-6844`) | Copied | It belongs to the shard it sits next to. |
| Terminal archive | **(open)**: the path was not located (named in a comment at `seglog.rs:2399`) | Copied | `replay_terminal_archive` needs it to rebuild history. |
| Variable spill `var-spill.sqlite` | data dir (`main.rs:3490`, `:9689`) | Copied | Snapshots refer into it. **(open)** Whether the event tail keeps it current, or the spill writes are side-effects outside events. Issue I3 must test it. |
| Lean-snapshot variable store `var-store.sqlite` | data dir (`main.rs:42767`) | Copied | It is authoritative when lean snapshots are on. **(open)** Same question as the spill. |
| Identity (users, roles, tokens) | engine state; `Event::IdentityChanged` (`event.rs:656`) | Replicated | It is in the journal. |
| Cluster variables | engine state; `Event::ClusterVariableCreated/Updated` (`event.rs:672`, `:701`) | Replicated | It is in the journal. |
| Job statistics | process memory, `JobStatisticsState` (`server/src/main.rs:1898-1909`) | Not moved | Already lost on every restart (`recording_since_ms`). The standby starts a new recording window. |
| Stored secrets | environment only (`server/src/secrets.rs:80-104`) | Not moved | Nothing on disk. The operator must configure the same environment on the standby. Attach reports whether secret resolution is enabled on each side. |
| Console settings `console-settings.json` | data dir (`nano-server-console/src/terminal_settings.rs:27`, `:180`) | Copied | Small, operator-facing. |
| Console workspace and projects (`NANOBPMN_WORKSPACE_DIR`, default `./nanobpm-workspace`) | outside the data dir (`nano-server-console/src/workspace.rs:1-26`; `projects.rs:755`, `extensions.rs:708`, `app_log.rs:60`) | Not moved | It is a separate directory by design, and is source code under the operator's own version control. Documented. |
| Document store (`NANOBPM_DOCUMENT_STORE_PATH`) | outside the data dir (`server/src/documents.rs:95-123`) | **Copied** when configured | Running instances refer to documents by id. Without them, completed jobs lose their attachments. It is copied at the base position. Catch-up must carry **additions, deletions (`documents.rs:403-432`) and same-id replacements (delete then `create`, `documents.rs:295-335`)**, not only new ids, so a deleted document cannot reappear and a reused id cannot keep stale content after takeover. A final reconciliation pass (id plus content hash, both sides) runs in S1 before `F` is recorded. **Settled** (https://github.com/nanobpm/nano-bpm/issues/4454): document writes are not journaled, so the source keeps a change log that records each one with the journal position it was made at; see the implementation notes on the document tail. |
| History archive target | `NANOBPMN_HISTORY_ARCHIVE_DIR` is a local or mounted directory the server writes itself (`ArchiveTarget::Dir`, `main.rs:6894-6898`, `:9094-9102`); the endpoint and S3 targets are remote | Dir: **Copied, then replicated**, unless the operator mounts the same storage on the standby. Endpoint/S3: not moved | A source-local directory is lost with the old host. Attach requires either copying it (base copy plus new archive segments during catch-up) or an operator assertion that the destination mounts the same archive; it refuses otherwise. I4: they are not, so a single node takes an exclusive lock on the archive directory (`.nano-writer.lock`) for its whole life, and a second one refuses to start. |
| Raft dirs `raft/p<N>/`, promotion files | data dir (`main.rs:45510`; `server/src/promoted_lineage.rs:32-34`) | Not moved | A single-node source has none. Step 6 creates them fresh on the new leader. |
| Cluster CA and TLS files | CLI `--out` directory (`nano-server-net/src/cluster_ca.rs:647-649`) | Not moved | The operator provisions them. The standby needs the cluster secret to attach anyway. |
| Trace store (`NANOBPMN_TRACE_FILE`) | outside the data dir (`nano-trace-store/src/sink.rs:98`) | Not moved | Diagnostics only. |
| Configuration and environment | process | Not moved | The operator's job. Attach compares a fingerprint of the replication-relevant settings (partition count, durability tier, lean snapshots, journal compression) and refuses on a mismatch. |

**(open)** The data-directory inventory comes from code search, not from listing a real data
directory. Issue I2 must add a test that walks a real loaded data directory and fails on any file
that this table does not classify, so a new file cannot silently stay behind.

### 3. Attach, base copy and catch-up

- **Transport.** The standby connects to the source's dedicated internal cluster listener (ADR 0070;
  `nano-server-net/src/cluster_channel_kernel.rs:21`, `:79`) and authenticates with the cluster
  secret, compared in constant time (`server/src/falcon.rs:1003-1022`). Today a node with no secret
  configured skips the check (`falcon.rs:1009`). **Attach must refuse unless a secret is
  configured**, and the internal listener must exist on a single node, which today it does only on a
  multi-node node. The source needs no Raft and no restart.
- **Base copy.** The source pins one journal position `B`: it takes a snapshot covering `B`, holds
  compaction at or below `B`, and streams the files marked Copied, each with a checksum. The read
  model and the SQLite stores are copied with SQLite's online backup, at an `exported_position` `R` ≤ `B` per shard. The source pins and sends the journal events from each shard's `R` through `B`; the standby projects them into that shard only (they are already in the engine snapshot at `B`), so no history gap opens between `R` and `B`. Alternatively the source may align every shard at `B` before the copy; either way, the copy is rejected if any shard's cursor is below the lowest pinned event.
- **Projection timestamps.** Projecting an event is not a pure function of the event: the exporter
  stamps rows with its own wall clock (`now_ms()` at `read-model/src/store.rs:6928`), and for example
  a completion sets `end_date_ms` from it (`store.rs:14779-14800`), because `ProcessInstanceCompleted`
  carries no timestamp (`engine-core/src/event.rs:1627`). If the standby projected the `R`..`B` gap or
  the tail with its own clock, `endDate` and every date-filtered search would drift from the source,
  even with matching digests and row counts. So the standby must never take time from its own clock
  when projecting transferred events. Two options, decided in issue I2: (a) the source sends the
  projected row changes for `R`..`B` and the tail, not only the events; or (b) every transferred event
  batch carries the source exporter's `now_ms` for that batch, and the projector takes it as a
  parameter instead of reading the clock. Option (b) keeps one projector and is preferred. **(open)**
  Whether every other projector clock read (not only completion) is covered; I2 must list them all
  from a search of `now_ms` uses in `read-model/src/store.rs`.
  The copy is resumable per file and rate-limited (bytes per second, set by the operator).
- **Offline migration.** The standby lays down the copy and runs its own normal `recover` once. On a
  newer release this is where `migrate_by_replay` and any read-model migration run, **while the
  source is still serving**. This is what moves the 562 s first start out of the outage.
- **Tail.** The standby then asks for events after `B` and applies them in order with
  `apply_replayed_events`, writing them to its own journal first so that its restart resumes from its
  own position. Its exporter projects them into its read model.
- **Source cost.** The source keeps every segment after the standby's acknowledged position. If the
  standby falls behind more than a configured byte budget (default: the size of 4 segments, 512 MiB),
  the source releases the hold and the standby must start a new base copy. The source never blocks
  writes or fills its disk for a standby. Disk overhead on the source is one extra snapshot plus the
  held segments. CPU and I/O come from the backup reads, capped by the rate limit. **(open)** Measured
  numbers on a 9 GB data directory. Issue I2 reports them.

### 4. Ready

The standby reports lag in events and bytes, and `ready` only when:

- lag is below a bound (default 1 000 events) for a minimum time;
- a consistency check passes at one position both sides name: a digest of the canonical engine
  snapshot without `now` (canonical encoding exists, `engine-core/tests/canonical_snapshot_encoding.rs`),
  and, per read-model table, row counts plus a digest of row values (including timestamps such as
  `end_date_ms`), so a history that has the right rows with wrong dates fails the check. Across releases the engine digest can differ only by format;
  the check then compares a release-neutral projection (instance, job, timer, incident and message
  keys with their states). The read-model side needs the same treatment: offline migration
  rewrites storage metadata (`meta.schema_version`, `meta.schema_fingerprint`, backfill keys,
  `read-model/src/store.rs:6440-6465`) and can add or backfill columns, so raw row-value equality
  would reject a valid upgrade. The read-model digest is therefore computed over a schema-normalized
  history projection: the `meta` table and other storage bookkeeping are excluded, and each table
  contributes only the columns both release schemas define, with columns a migration backfills
  compared after the same backfill runs on both sides. Checks at one schema version and one set of
  hashing rules use the full digest.
  At one schema version, the full digest hashes the columns the store repairs on every open
  (`UNGATED_REPAIRS`) as their repaired values, so a copy not yet opened by the current release
  still matches. Two releases at one schema version may still hash differently, so the full digest is
  also keyed on a hashing-rules version (`HISTORY_DIGEST_RULES`,
  https://github.com/nanobpm/nano-bpm/issues/4418). When the rules differ, the comparison uses the
  normalized projection, which leaves the repaired columns out, and is a partial match at most. A
  test pins the digests of a fixed history, so a change to the rules fails until the version is
  bumped. The base copy's manifest records the source's rules. It holds only the full digest, so the
  standby refuses a copy digested under other rules and names both versions; a release that bumps
  the rules must keep computing the older ones if it is to accept copies from older sources.
  **(open)** I3 (https://github.com/nanobpm/nano-bpm/issues/4332) defines both projections. The
  engine's are in `engine-core/src/digest.rs` (`full_engine_digest`, `neutral_engine_digest`). The
  read model's is in `read-model/src/digest.rs`: each version-gated migration declares the columns
  it rewrites, or the table whose rows it adds or removes, in `MIGRATION_CHANGES` (a test fails on
  an undeclared gate). I3 does not yet run the same backfill on both sides: for now it leaves the
  declared columns and tables out of a cross-version comparison. The result names everything it did
  not compare and is a partial match, never a full one. The maintainer has not yet decided whether
  that is enough. A migration that may delete rows in any table (v30) makes the two versions
  incomparable, and the check fails instead of comparing an empty projection. The base copy itself
  is checked with the full digest (https://github.com/nanobpm/nano-bpm/issues/4397): the source
  digests the read model on the pinned snapshot it copies, at `B`, and records the digest and the
  schema in the manifest; the standby recomputes it over the copied file before anything migrates
  it, so both sides hash the same schema and a shifted `end_date_ms` or a missing row fails there.
  The standby's readiness status (`STANDBY_READINESS=`) names what a cross-version comparison after
  the copy leaves out. **(open)** Values in those left-out columns for events applied after the
  copy are still not compared.
- **The history is compared again at the fence position `F`**
  (https://github.com/nanobpm/nano-bpm/issues/4542), so a difference that appears during the tail
  stops the go-live. Reading the whole history does not fit in the write pause, so both sides read
  it before the drain, in the background and from a pinned snapshot, and keep the totals current
  with temporary triggers on the projection's connection
  (`read-model/src/history_tracker.rs`). A row's hash is added when it is written and taken out when
  it changes or goes, so the totals at `F` cost one small read whatever the size of the history.
  The source's totals must equal the standby's before it writes the fence; otherwise it names the
  tables that differ and serves on. The totals use the same columns as the digest above, so
  a cross-version comparison leaves out the same ones. Two schemas that cannot be compared cannot
  go live. The source evicts history by its own clock and the standby evicts nothing, so the source
  pauses its retention for the comparison and tells the standby which of its terminal instances it
  no longer has. Neither side counts those. Nor do they count the audit entries of rejected
  commands: such a command journals nothing, so the standby never receives its entry. The pause ends with the go-live, or 60 seconds after the
  standby last asked. The standby asks every second from a task of its own, so a long checkpoint or
  batch does not end the comparison.

### 5. Go-live state machine and the durable fence

Both sides keep a small file next to the journal, `handover.json`, written by temp file, fsync,
rename and directory fsync (the same discipline as `promoted_lineage.rs:118-130`). It holds the
state, the handover id, the other side's node identity and the fence position. A process that acts on
a record it finds writes it again first: its writer may have died before the directory fsync, and a
fence, or a release, that a power loss can take back proves nothing. Windows has no directory fsync,
so go-live and rollback refuse to run there.

Evidence: `server/tests/power_loss/` (Linux) cuts the power around the syncs of each handover record
and of the standby's journal append and seal, in the real server and commands. It also cuts it after
every sync of `standby attach`, and around the marker and manifest writes of the source's outbox as
it replaces a stale copy (#4438). It simulates the loss above the file system: it keeps only the file
contents and names that were synced, the least that POSIX promises. It does not test a kernel, a file
system or a disk that breaks that promise.

A journal can already be fenced in memory: a fenced journal's partition is out of service and the
tick skips it (`server/src/main.rs:32229-32232`, #2447). The handover fence should reuse that flag at
runtime and add the durable file for boot. Settled by I4
(https://github.com/nanobpm/nano-bpm/issues/4333): the poison flag of #2447 cannot, because it also
says that memory may differ from disk and is never lifted. The drain sets a second, reversible flag
that the same write gate (`Journal::admit_write`) checks. After the durable fence the source process
replaces itself with a fresh one, which finds the fence at boot and serves nothing but the 503.

| # | State | Source | Standby |
|---|---|---|---|
| S0 | `Tailing` | serves | applies the tail, may be `ready` |
| S1 | `Draining` | stops accepting writes (503 with `Retry-After`), finishes in-flight commands, stops ticking timers and lease expiry, records its final position `F` | keeps applying |
| S2 | `Applied` | waits | has applied and fsynced through `F`, replies `applied(F, digests)`: those of the engine state, the continuation metadata, the job locks and the history |
| S3 | `Fenced` | compares the digests with its own at `F`, writes `fenced(F, standby id)` durably, **the commit point**, then replies | waits for the fence acknowledgement |
| S4 | `Leading` | refuses writes and redirects; never starts as a leader again | writes `leading(F)`, then starts ticking and accepting writes |

What each side does after a crash, by the state it finds in its own file:

- **Source crashes before S3** (file says `Tailing` or `Draining`, no fence): it starts as a normal
  leader. Draining is not durable on purpose, so a crash returns the source to service. The standby
  sees the connection drop and goes back to `Tailing` when the source returns.
  **As built:** the source keeps its journal identity and the hold's acknowledged position in
  `standby-source.json` in its data directory (issue https://github.com/nanobpm/nano-bpm/issues/4543)
  and installs the hold again at boot, before its first compaction, so the standby tails again
  without a new base copy. A source started on another data directory has another identity and
  refuses the standby; a hold released past its budget, compacted records, or document changes
  (still held only in memory) tell the standby to take a new base copy (exit code 3). The outbox
  copy itself is never handed out again after a restart: a new attach takes a new one.
  The file also holds the highest position served to any standby, durable before the records leave
  the source. A power loss can take back records served before their fsync (`async` durability) or
  the read model's last commits, and what replaces them differs. So every boot compares that
  position with the recovered journal and read model before it writes anything, and gives the
  journal a new identity when either ends below it: the standby is then told to take a new base
  copy, however far the source has moved on since.
- **Source crashes after S3** (file says `Fenced`): it refuses to start as a leader and starts in a
  read-only "fenced" mode that only reports where the new leader is. To serve again, the operator must
  run an explicit command, or delete the data directory.
- **Standby crashes before S3**: `standby go-live` is run again and starts in `Tailing` from its own
  journal. The source, which has
  not fenced, aborts the go-live after a timeout (default 30 s) and resumes writes.
- **Standby crashes between S3 and S4** (the source is fenced, the standby has not written
  `leading`): on restart it finds the source's fence through the internal listener, or, if the source
  is down, from its own durably recorded fence proof (below). If it recorded `applied(F)` but no proof,
  it stays non-serving. It may lead only when its own applied position is
  ≥ `F`, which it is, because S2 fsynced it. It then writes `leading` and leads.
- **Fence acknowledgement lost** (the source wrote the fence but the reply did not arrive): the
  standby keeps asking the source. A fenced source answers `fenced(F, this standby)`. The answer
  "not fenced, and never will be" returns the standby to `Tailing`, so it needs a recorded
  abort: the process that ends a drain unfenced durably lists the attempt in `handover-aborts.json`.
  A missing fence is not enough, because a backup taken between the drain and the fence has none
  either. Any directory without that record, and any HTTP error, leave the standby in `Applied` (exit
  code 5). This includes a source killed during the drain; it needs a new base copy anyway. If the source
  is unreachable, the standby does **not** lead on its own: the operator runs
  `go-live --source-unreachable`, which is the same command and path as observer promotion (section 7).
  Failed reachability does not stop a standalone source from serving or restarting, so this command
  also requires **independent fencing**: the operator confirms the source host is stopped and its data
  directory is fenced (power off, volume detached, or `handover.json` written `fenced` by hand), and
  moves the client address. The command refuses without that confirmation. I4 found no
  machine-checkable fence that works for two hosts without shared storage, so the statement is the
  operator's (`--confirm-source-stopped`). The command only refuses when the source's address still
  accepts connections.
- **Automatic leadership requires proof of the source's durable fence.** `applied(F)` proves only S2
  on the standby, not S3 on the source. The standby therefore leads automatically only after it holds
  the source's `fenced(F, standby id)` reply (which the source sends after its fsync), and records that
  proof in its own `handover.json` before `leading(F)`. Without the proof it stays non-serving in
  `Applied` and keeps asking; the only other way out is the independently fenced
  `--source-unreachable` path above. The case "standby crashes between S3 and S4" above uses this
  recorded proof, not `applied(F)`, when the source is down.
- **The new leader opens only the stores it took over.** The handed-over directory is a one-partition,
  single-node, segmented store. Under other settings a server would open other files and serve without
  acknowledged instances, with the source already fenced. `go-live` therefore checks its own settings
  before S1, in every mode. A server start checks them again under the data-directory lock whenever
  `handover.json` says that the directory took over, and changes nothing when it refuses. `leading`
  says so; `fenced` and `resumed` keep it as `took_over`, for a new leader that hands over again and
  gets the lead back.

So exactly one node can lead at any time: before the fence, only the source; after the fence, only a
standby that has applied through `F`. Killing either process at any point never yields two leaders,
and yields none only until the operator runs the command. The go-live acceptance test kills each
process in each state.

**Timers and outbound work around the switch.** On a single node, timer firing and lease expiry are
journaled commands with no leader check (`server/src/main.rs:32227-32293`), driven by the local wall
clock. In S1 the source stops its tick loop before it records `F`, so nothing fires after `F` on the
source. The standby starts ticking only in S4. Each timer firing is an event, so a timer the source
fired before `F` is in the tail, and the standby will not fire it again. Two engines never tick at the
same time.

Outbound connectors and job workers run outside the engine. A job activated on the source before `F`
is in the tail with its lease (`Event::JobActivated`). After the switch the standby honours that
lease. A worker that completes it against the new address succeeds. One that does not, has it expire
and retried by the standby, as on a restart. So nothing is fired twice by the engine. An external
side effect can still run twice if a worker ran it and then failed to report it. That is the
at-least-once contract jobs already have, and the guide must say so.

### 6. How clients follow the move

- **Address.** Neither node changes its address. The operator moves the address (DNS, a load
  balancer or a reverse proxy in front of the engine) during the pause. After S3 the fenced source
  answers every API call with 503 and a header naming the new leader, so a client that ignores the
  address change fails fast instead of hanging.
- **Held jobs and leases.** As above: leases are engine state and move with it.
- **Long polls.** `activateJobs` long polls (default 5 s, `main.rs:210-216`) on the source end in S1
  with an empty response. Workers poll again and reach the new leader.
- **Falcon streams.** Given no new jobs from S1 on, and closed when the source fences (S3). The
  client reconnects. I4 settled whether a
  pushed job can be lost: it cannot. A stream's grant is engine state before the push. The drain
  writes every such grant to the journal before it records `F`, so the new leader honours the lock
  and accepts the completion.
- **Console.** It reconnects. Workspace projects stay with the old host (section 2).

### 7. One takeover path: shared with observer promotion

Compared options:

- **A. Extend ADR 0072 observers.** It would need Raft on the source, a full restart to add an
  observer, read-model history added to observers (issue 3732), and a planned mode for promotion,
  whose kernel exists to refuse while a voter is reachable (`observer_promotion.rs:71-95`). That is a
  migration of the source before it can be migrated, which is the outage we want to avoid. It also
  replicates commands, which a standby on a newer release cannot do safely (ADR 0066).
- **B. A standby over events, as above.** It works on a plain single node, carries history, and is the
  only option that supports a newer release on the standby.

**Recommendation: B**, with one takeover path. "Become the leader" is one kernel with two inputs:

- the handover fence (`planned`: the source is reachable and fenced at `F`);
- the unreachable-witness check (`disaster`: what `decide_promotion` checks today).

Both end in the same steps: write the durable lineage marker (`promoted_lineage.rs` `commit_marker`,
`:207`), raise the epoch (`nano-server-raft/src/fence.rs:128-143`), refuse old leaders at boot
(`recover_at_boot`, `promoted_lineage.rs:349`). Observer promotion becomes the `disaster` input of
this kernel. Observers stay as an RF>1 disaster-recovery replica, and step 6 (grow to RF=3) uses the
standby base copy to seed new learners with history. Issue I4 includes moving `decide_promotion`
behind the shared kernel, so there is one implementation and two triggers, not two paths.

### 8. Rollback

- **Before the fence:** abort, and the source resumes. No data moves.
- **After the fence, before any write on the standby:** the operator can run go-live in reverse, with
  the old source as a standby, **only for a compatible reverse release pair** (the old source's
  release may attach to the new node under section 1). For an upgrade it may not: the old release
  would be a standby of a newer one, which section 1 refuses even if no write happened. In that case
  the rollback is a separate no-write protocol: fence the new node durably (its `handover.json` says
  `fenced`), verify its journal end is still `F`, then clear the old source's fence with the explicit
  command and restart it as leader. I4 designed it as two
  commands. `standby rollback-release` runs on the stopped new node: under the data-directory lock it
  checks that the journal still ends at `F` and that no job was handed out (a soft lock is not
  journaled, so the first one is noted in `handover.json` before the job leaves), durably records
  `rolled_back` (final: that directory never leads again) and writes the release file. `standby rollback-resume` runs on the stopped old
  source and lifts the fence only when the release names the same handover. A crash before the
  release is durable leaves the new node leading. A crash after it leaves no node leading, and
  running the two commands again ends with the old source leading. A crash after the fence is lifted
  leaves the old source leading, and running them again changes nothing. Both steps are in the takeover
  kernel's model.
- **After the standby has accepted writes:** going back means a new handover in the other direction.
  The old source becomes a standby of the new leader and must apply the new events. If the new leader
  runs a newer release than the old source, this is a downgrade and is refused (section 1). Then the
  only way back is a restore from backup, losing the writes since the switch. The guide must say this
  before the operator upgrades.

## Consequences

- One new on-disk file per side (`handover.json`) and one new protocol on the internal listener.
- A single node must open the internal cluster listener and require a cluster secret to be a source.
- The source keeps journal segments for a standby, bounded by a byte budget.
- The 562 s first start moves to the standby, off the outage. The write pause is S1 to S4: one drain,
  one apply of the last events, two fsyncs and two round trips. The target of under 10 s is plausible
  but **(open)**: it is not yet measured on a 9 GB data directory.
- Observer promotion moves behind a shared takeover kernel.

## Implementation issues

I2 and I3 are split in two, and an end-to-end test of the whole path is https://github.com/nanobpm/nano-bpm/issues/4335.

- **I1. Shared takeover kernel.** (https://github.com/nanobpm/nano-bpm/issues/4328) Extract a pure kernel `decide_takeover(planned | disaster, …)`
  following the "provable code" rules in `AGENTS.md`, and move `decide_promotion` behind it. Acceptance:
  an equivalence test against today's `decide_promotion` over all inputs up to a bound, and a Kani
  harness for "never two leaders" over the state table above.
- **I2. Attach and base copy.** (https://github.com/nanobpm/nano-bpm/issues/4329, https://github.com/nanobpm/nano-bpm/issues/4330) Internal listener on a single node, attach handshake (release window,
  capability set, settings fingerprint), resumable rate-limited copy at position `B`, offline
  `recover` on the standby. Acceptance: a real-process test copies a loaded single node with history,
  the standby's recovery accepts it, engine digest and read-model counts match at `B`; a test that
  fails on any unclassified file in a real data directory; measured source cost on 9 GB.
- **I3. Tail, lag and ready.** (https://github.com/nanobpm/nano-bpm/issues/4331, https://github.com/nanobpm/nano-bpm/issues/4332) Event tail with journal-first apply, exporter projection, lag metrics,
  segment hold with byte budget, and the release-neutral consistency projections (engine, and
  schema-normalized read-model history). Acceptance: across a read-model schema migration the
  normalized digests match while metadata differs; under
  load, the standby's digest equals the source's at matching positions; a standby that falls behind
  the budget is told to re-copy and the source's disk stays bounded; an unknown event variant stops
  the tail.
- **I4. Go-live with fence.** (https://github.com/nanobpm/nano-bpm/issues/4333) States S0 to S4, `handover.json`, fenced read-only mode, redirect
  header, the operator command. Acceptance: kill either process in each state and check exactly one
  node can lead; no acknowledged write is lost; no timer or job fires twice; search results and counts
  match; write pause measured on ≥ 9 GB and documented.
- **I5. Cross-release harness.** (https://github.com/nanobpm/nano-bpm/issues/4334) Generalise this ADR's experiment over the golden-replay and
  determinism corpora: generate journals with the previous release, apply on the current one, compare
  the release-neutral projection. Acceptance: runs in CI for the previous release; a change to an
  event's meaning fails it.
- **I6. Grow to RF=3.** (https://github.com/nanobpm/nano-bpm/issues/4337) Waits for https://github.com/nanobpm/nano-bpm/issues/3704 and
  https://github.com/nanobpm/nano-bpm/issues/4303. The live node starts a Raft lineage from its
  state; new nodes join as learners seeded by the I2 base copy, then become voters. Acceptance: a
  single node with history becomes RF=3 with the same partition count, and search results match on
  every node.
- **I7. Operator guide.** (https://github.com/nanobpm/nano-bpm/issues/4336) Upgrade and move procedures, what is not moved (section 2), rollback limits.

## Open questions (summary)

1. Whether the release window can be a minimum release number or needs a semantic check (section 1).
2. Settled: the variable spill and the lean variable store are kept current by events; the document
   store has its own tail (section 2 and the implementation notes).
3. Where the terminal archive lives, and whether the rebase floor must be copied (section 2).
4. Whether a Falcon stream can lose a pushed, unjournaled activation at the switch (section 6).
5. Source cost of the base copy on a 9 GB data directory (section 3). The write pause is settled: 2.6 s
   on 15.9 GB (implementation notes, https://github.com/nanobpm/nano-bpm/issues/4537).
6. Whether two exporters on one history archive directory are safe (section 2).

## Implementation notes: attach and base copy (#4330)

- **Source.** A single node started with `NANOBPMN_STANDBY_SOURCE=1`,
  `NANOBPMN_INTERNAL_ADDR` and `NANOBPMN_STANDBY_OUTBOX` (a directory outside
  the data directory) serves the standby routes, and only them, on its
  internal listener. It runs no Raft. Every route is refused unless
  `NANOBPMN_CLUSTER_SECRET` is configured and presented.
- **Standby.** `nanobpm-gateway-rest-server standby attach --source <url>
  --data-dir <dir> [--rate-bytes-per-sec <n>]` exchanges the attach
  handshake (`nano_server_storage::standby_attach`), pulls the base copy file
  by file (resumable, SHA-256 checked, rate-limited:
  `nano_server_storage::basecopy_transfer`), then recovers it and opens its
  read model, so migrations run while the source keeps serving. Run it again
  after an interruption to resume.

## Implementation notes: tail, lag and segment hold (#4331)

- **Tail.** `standby follow --source <url> --data-dir <attached dir>
  [--until-caught-up]` asks the source's `GET /standby/v1/tail?after=<n>`
  (behind the cluster secret) from its own position: the lower of its
  journal's end and its read model's cursor, so the `R`..`B` gap is
  projected first. Each round it appends the new records to its own journal
  and fsyncs (`standby_tail::append_records`), then applies them with
  `apply_replayed_events`, then projects them. A restart recovers the
  directory and asks again from its own position: no gap, no repeat.
- **Projection time: option (b).** Every export batch records its `now` at
  the position it ends at, in the read model's `export_clock` table (schema
  v56, the newest 262 144 batches). The tail is served in whole batches with
  their times, only up to what the source has projected, and the standby
  projects each one with `export_at_time`. A standby so far behind that its
  position has no recorded batch boundary is told to take a new base copy.
- **The other clock reads in `read-model/src/store.rs`.** None is reached by
  `follow`, which only calls `export_at_time`. At `attach`:
  `backfill_pending_event_waits` (a newer standby's read-model upgrade) now
  stamps rows with the source's batch time at the copy's cursor. The schema
  rebuild and its deletion-coverage stamp, and the terminal-archive backfill
  (`delete_history_from_archive`), run only when a copied store is rebuilt
  by an upgrade; they stamp node-local bookkeeping, not projected history.
  The live exporter (`export`), `seed_from_engine_state`,
  `reconcile_from_engine_state`, `reconcile_orphaned_active_scoped` and the
  tombstone pruner run only on a serving node, so a standby reaches them only
  after go-live, when its own clock is the serving clock.
- **What events keep current.** Settled by the `follow` end-to-end tests
  (`server/tests/standby_attach_e2e.rs`): with variable spill parking
  payloads and with the lean snapshot's variable store, the standby's engine
  state equals the source's at the same position. The events carry the
  values, so neither `var-spill.sqlite` (a derived cache) nor
  `var-store.sqlite` (rewritten at the standby's own checkpoints) needs a
  tail. The document store is not kept current by events (its writes and
  deletions are file operations); it has its own tail, below.
- **Lag.** Each round prints `STANDBY_LAG position= head= events= bytes= documents=`
  and logs the same: events behind the source's journal end, the bytes of the
  source's segments and documents after the standby's position, and the
  document changes behind.
- **Segment hold.** A base copy holds compaction at the lower of `R` and
  `B`; each tail request moves the hold to the standby's position. When the
  held segment and document bytes pass `NANOBPMN_STANDBY_HOLD_BYTES` (default 512 MiB)
  the hold is released, at the next compaction or tail request, and every
  later tail answers 410 until a new base copy. The source never waits on
  the standby. An attach applies the same budget: a copy already past it is never handed out.
  Before a new copy the source waits up to 60 s for its exporter, then refuses
  (https://github.com/nanobpm/nano-bpm/issues/4777). A copy that a standby followed past its start
  is not handed out again either. The decision is the pure kernel `standby_tail::decide_hold`
  (Kani harness `decide_hold_is_total_and_bounded`).
- **Document tail.** (https://github.com/nanobpm/nano-bpm/issues/4454)
  While a standby is held, the source's `local` document store records every
  change (stored, deleted, expired) in order, in memory, with the journal
  head at that moment (`server/src/document_tail.rs`). The content is held
  by a hard link in a private directory inside the store, so a document that
  was replaced or deleted since can still be sent; a file system without
  hard links gets a copy. The base copy links the documents, waits until its
  position `B` covers them, and replays the changes up to `B` onto the links:
  `external/documents` holds exactly the documents at `B`, and the manifest
  names the last change (`documents_seq`). Each tail response carries the
  changes up to the position its records end at, and no record past a
  document change still to be sent (`standby_tail::select_documents`). The
  standby applies them to `<data-dir>/external/documents` before the records
  and records the last one durably, so a restart resumes there; applying a
  change twice is harmless. The next request frees them on the source.
  Documents share the segment-hold budget: past it the source frees
  everything it held and the standby needs a new base copy. The log is per
  process, like the hold. It sees only the source process's own writes, so
  the source must be the only writer of its document directory. A node
  started on the standby's directory needs
  `NANOBPM_DOCUMENT_STORE=local` and
  `NANOBPM_DOCUMENT_STORE_PATH=<data-dir>/external/documents`.
- **Documents at go-live.** (https://github.com/nanobpm/nano-bpm/issues/4548)
  The drain also stops uploads, deletions and the expiry sweep (503;
  downloads go on). It waits for the change under way before it reads `F`,
  so no document change is later than `F`, and the ticket names the last one
  (`documents`). The standby applies every change up to it, syncs the
  directory, and sends an inventory digest (each document's id, metadata,
  which holds the content hash, and content size) with its engine digest;
  the source fences only when both match its own. Content is hashed before
  the drain, not during the pause: the standby checks every document once
  while it tails, and each later change as it applies it. An aborted drain
  lifts the pause. `go-live`, and every start of a node that took over,
  refuse a document store other than `<data-dir>/external/documents` when
  that directory exists. An attach creates it, also for an empty store.
  From then on `follow`, `go-live` (also with `--source-unreachable`) and
  a server start fail when it is missing, and never create it again. The new leader notes its first stored, deleted or
  expired document in `handover.json` (`documents_changed`) before it makes
  the change, and a rollback is then refused. It sets `activated` with it,
  which a release from before `documents_changed` honours, so that release
  refuses too. The source counts the document changes the standby lacks,
  with the events, before it pauses anything. An upload or deletion is
  answered only once it is durable, and the attach syncs the documents
  stored before it, so a rollback after a power loss finds them all. The
  standby applies only the last change of a batch to each document and
  keeps the old content until the new one is on disk: a follower cut off
  there leaves the document whole, or visibly incomplete, which
  `--source-unreachable` refuses.
- **Unknown events.** A record this release cannot decode stops `follow`
  with the typed `TailError::UnknownVariant` and exit code 4. Nothing after
  it is journaled or applied, so the standby cannot reach the source's
  position and cannot go live.
- **Retention.** The source's history retention (moving terminal history
  to the archive, deleting old history and tombstones) runs on its own
  schedule and is not in the event journal. A following standby runs none
  of it. Every date it compares is the source's (projection time above), so
  the age rules give the same answer on both sides; the standby applies
  them from its first pass after go-live, with the source's configuration.
  Until then its history is the source's at the same position plus what the
  source's retention removed since the base copy. The ready check (https://github.com/nanobpm/nano-bpm/issues/4332)
  must compare history through the retention cutoff, not raw row counts.
  Section 4 says how the check at the fence position does it.
  **As built** (https://github.com/nanobpm/nano-bpm/issues/4339): the drain
  request carries the standby's retention settings (mode, instance cap,
  configured budget, kind of archive). The source refuses it before it pauses
  writes when they differ from its own. The archive's location is not
  compared, because two nodes may not share one.
- **Continuation.** Everything the engine needs to go on after the last
  applied event (key allocators per partition, timers, subscriptions,
  in-flight jobs) is engine state, rebuilt by the snapshot at `B` plus
  `apply_replayed_events`. The `follow` tests compare the whole engine
  snapshot, key allocators included, with the source's at the same position.
  A go-live compares it again at `F`
  (https://github.com/nanobpm/nano-bpm/issues/4339): equal positions do not
  prove an equal allocator. The digest covers the allocator, every
  field of each armed timer (when it fires, what that does, whether it
  re-arms), the buffered messages and their sequence counter, message starts
  waiting for a correlation lock and those locks, and pending fan-outs and
  start dispatches. A
  rejected command leaves no gap in the allocator, so the two sides must be
  equal.
- **Job locks at go-live.** A lock is granted in memory, so the drain journals
  every one still held before it names `F`. The check at `F` compares the locks
  with their deadlines (https://github.com/nanobpm/nano-bpm/issues/4339). It
  leaves out locks that ended before the source's drain, whose expiry is not
  journaled.

## Implementation notes: measured write pause (#4537)

Target: under 10 s from the start of the source's drain to the new leader's first accepted write, on at
least 9 GB. **Measured: 2.64 s on 15.9 GB** (one run).

| Part | Time |
|---|---|
| Source: drain, last position and digest | 27 ms |
| Standby: last tail round and digest | 490 ms |
| Standby: fence proof and `leading` record | 19 ms |
| New leader: start (journal recovery, read-model open) | 2,024 ms |
| New leader: first accepted write | 81 ms |
| **Source's own pause (`paused_ms`)** | **517 ms** |
| **Start of the pause to the first accepted write** | **2,640 ms** |

The source's restart as a fenced node took 606 ms. It runs beside the new leader's start, so it is not
part of the total.

- **Data.** 658,944 process instances: a read model of 8.7 GB, a terminal archive of 6.5 GB and a
  snapshot of 303 MB. Two clients created instances on the source throughout.
- **Conditions.** Release build, both nodes on one 3-core machine, so no network and no client address
  change in the figure. A low-priority test run shared the machine. The standby, the go-live and the new
  leader ran the build with the changes below; the source ran the build before them. The standby's read
  model had been read into the page cache shortly before the pause: on a cold cache the start may take
  longer.
- **Not measured.** There is no total for the same data without the changes below: those runs ended in
  the base copy. The changes rest on the costs seen on their own and on their tests.
  The run also predates the history comparison (section 4), which reads the history before the pause and
  adds only the comparison of its totals to it.
- **The attach is long.** It took 45 minutes on this data, 28 of them after the last file had
  arrived. The source serves meanwhile, and the segment hold must last that long.

What keeps the pause short:

- **Checkpoint before the drain.** The new leader replayed everything since the base copy inside the
  pause. A start with a 1.9 GB tail took about 46 s. `go-live` now writes a snapshot and compacts
  the standby's journal once its lag is low, while the source still serves
  (`standby_tail::checkpoint`). Older events are in the standby's cold archive.
  Compaction removes what would rebuild the read model and the journal's start position, so both are
  synced to disk first: a power loss may not take them back.
- **No settlement backfill from the cold archive** under a single-node snapshot whose writer already
  folded it (snapshot format 5 or later). Decoding 1.4 GB of archive took 28 s of a 33 s start
  (before https://github.com/nanobpm/nano-bpm/pull/4579 made that read lighter; not measured since).
- **A drain is refused while the source's own read model is behind**, by the same limit as the
  standby (`--max-lag-events`): the pause lasts until both reach the last event.
- **The base copy's WAL budget counts growth.** SQLite keeps a WAL file at its largest size, so one
  earlier burst made every later attach fail.

To repeat it, or to measure your own data, see `server/tests/standby_write_pause/mod.rs`. CI runs it on
small data, where it checks the measurement and not the target.

## Implementation notes: base copy of several partitions (#4343)

- **Scope.** `POST /debug/base-copy` also copies a single node with several
  partitions on the segmented journal. The standby protocol still follows one
  partition and refuses such a source. A cluster node is not a source.
- **One journal position.** The partitions share one journal, but each
  read-model shard has its own cursor, and under load the cursors never
  describe the same journal position. The copy pauses the journal writer
  between two write cycles, waits until every shard has projected all its
  events, and pins every store there. `B` is the end of the journal; the
  manifest records a base position, a snapshot coverage and a read-model
  digest per partition. Writes wait during the pause. It lasts at most
  500 ms for the shards to catch up, plus the time to pin the stores; if
  they do not catch up, or a store stays busy, the copy releases the writer
  and tries again, for 30 s in all.
- **One layout.** A directory that holds files of the other layout (one
  partition beside several, or the reverse) is refused: its copy would leave
  data behind.
- **Format.** Such a manifest has version 2, which an older release refuses.
  The manifest of a single-partition copy is unchanged (version 1).
- **Opening it.** The node must run with the source's `NANOBPMN_PARTITIONS`.
  `recover_multi_base_copy` checks that every partition ends at its base
  position.
