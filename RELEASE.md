# Releasing nano-bpm

This repo ships **three release trains**, each with its own tag scheme, workflow, and destination. Cutting a "complete" release means tagging every bumped train from the same merged commit on `main` with `make release-tags` (below). The script derives each tag from its train's version source and pushes **one tag per `git push`**.

| # | Product | Tag | Workflow | Destination |
|---|---------|-----|----------|-------------|
| 1 | Nano gateway (`nanobpm-gateway-rest-server`) + `@nanobpm/engine-wasm` (in-browser engine) + `@nanobpm/engine-testkit` (assertion DSL), all at the same version | `v*` | `publish-c8ctl-binaries.yml`, `publish-release-notes.yml`, `release-bojtos-npm.yml`, `release-engine-testkit-npm.yml` | Gateway: the `nanobpmn-<tag>` release of `jwulf/c8ctl-plugin-nano` (immutable once published only while that repo has immutable releases enabled, see Prerequisites; the publish script itself never replaces an asset), which then cuts its own plugin release. Release notes: this repo's `v*` release. engine-wasm: npmjs.com (see [`docs/releasing-bojtos-npm.md`](docs/releasing-bojtos-npm.md)) |
| 2 | `@nanobpm/nano-bernd` (embedded engine, npm) | `nano-bernd-npm-v*` | `release-nano-bernd-npm.yml` | npmjs.com |
| 3 | `io.github.jwulf:nano-bernd` (embedded engine, JVM) | `nano-bernd-jvm-v*` | `release-nano-bernd-jvm.yml` | Maven Central |

The train table lives in code: `TRAINS` in [`scripts/release-tags.mjs`](scripts/release-tags.mjs). Its tests fail CI if a workflow's tag trigger drifts from it, or if a new tag-triggered release workflow isn't registered.

**Only a release tag on `main` publishes.** Every publishing job is gated on a tag ref and first runs [`assert-release-ref`](.github/actions/assert-release-ref/action.yml), which fails unless the tag matches its train's pattern and its commit is on `main`. A manual "Run workflow" from a branch builds but publishes nothing. (Such a run once put a side-branch server into the c8ctl plugin for seven weeks: #1830.) `scripts/release-ref-gate.test.mjs` fails CI if any publishing job, including one in a new workflow, lacks either gate.

**A security gate runs before every publish** (#2673). See [Security gate](#security-gate) below.

Details on each are in the per-package `RELEASING.md` (see below); this document is the orchestration checklist.

## Version streams

The trains share one `nano_engine` codebase (compiled to native for #1, wasm for #2–#4) but move at different cadences:

- **Gateway** (`v*`) is the engine's own SemVer. Bump on any user-visible change to the gateway server.
- **nano-bernd** (`nano-bernd-{npm,jvm}-v*`) is versioned by the **FFI ABI** its host wraps, not by the engine crate:
  - **Major**: ABI break.
  - **Minor**: additive ABI change (this is why the current release is `0.2.0` — ABI v1 → v2 added the job worker surface).
  - **Patch**: host-side fixes with the same ABI.
- The two `nano-bernd` packages (npm + JVM) **always share a version** — they're two hosts wrapping the same wasm blob. Never release one without the other.

- **engine-wasm** shares the gateway version (#1871): `server vX.Y.Z` ⇔ `@nanobpm/engine-wasm X.Y.Z`, published from the same `v*` tag. Its version is stamped from `server/Cargo.toml` at build time; `engine-wasm/pkg.package.json` carries none. A running server reports it as `nano.engineWasmVersion` in `GET /v2/topology`.
- **engine-testkit** shares the gateway version too (#3833): `server vX.Y.Z` ⇔ `@nanobpm/engine-testkit X.Y.Z`, published from the same `v*` tag. Its `package.json` carries only the placeholder `0.0.0-engine`; the release workflow stamps the version from `server/Cargo.toml`.

The versions are independent — bumping one does not require bumping another.

## Prerequisites (one-time)

Each train has its own credentials, documented in place:

- **Gateway**: no long-lived publish credential (#2288). Plugin-repo writes use a DEDICATED plugin-release GitHub App installed only on `jwulf/c8ctl-plugin-nano` (not the shared release-automation App, so a leak of that key grants no plugin write access): its client ID is the `PLUGIN_RELEASE_APP_CLIENT_ID` variable and its key the `PLUGIN_RELEASE_APP_PRIVATE_KEY` secret, both on the protected `gateway-release` environment (deployment rule restricted to `v*` tags). Restrict `v*` tag creation to release operators. See the header comments in `.github/workflows/publish-c8ctl-binaries.yml`. The old `C8CTL_PLUGIN_REPO_TOKEN`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` secrets and the `AWS_RELEASE_ROLE_ARN` variable are unused: delete them and revoke the PAT and IAM key.
- **Gateway: immutable releases on the plugin repo** (#2460): enable *Immutable releases* in the settings of `jwulf/c8ctl-plugin-nano`. `scripts/publish-release-assets.sh` never replaces an asset, but only that setting stops anyone else holding write access from changing a published release's assets or tag. Without it, "immutable" in this document means "never replaced by our workflows", nothing more.
- **npm nano-bernd**: no secret — publishing uses npm OIDC trusted publishing (a Trusted Publisher configured on npmjs.com, no `NPM_TOKEN`); see [`clients/nano-bernd/RELEASING.md`](clients/nano-bernd/RELEASING.md).
- **JVM nano-bernd**: `CENTRAL_USERNAME`, `CENTRAL_PASSWORD`, `GPG_PRIVATE_KEY`, `GPG_PASSPHRASE` — see [`clients/nano-bernd-jvm/RELEASING.md`](clients/nano-bernd-jvm/RELEASING.md).

You don't check these by hand: `make release-tags` runs a **pre-flight** (`scripts/release-preflight.mjs`, #2522) that derives every `vars.*` / `secrets.*` name the about-to-run release workflows reference, together with the `environment:` of the job using it, from the workflow files themselves, so there is no separate list to keep in sync. Through `gh api` it then checks that each name exists on that environment, at repo level or at org level. It refuses to tag if anything is missing, and lists each missing name, where to set it and which workflow needs it. It reads names only, never values, and listing secrets needs repo admin. It parses the workflows with a real YAML parser (the `yaml` package, #2559), so quoting, escapes, block and flow scalars and comments are read exactly as GitHub reads them; run `npm ci --prefix scripts` once before using it by hand (`make release-tags` does this for you). To run it by hand: `node scripts/release-preflight.mjs` checks every release workflow, and `--workflow <file.yml>` checks one. A reference the workflow deliberately tolerates being unset (it skips the step) carries a trailing `# release-preflight: optional` comment. CI (`scripts/release-preflight.test.mjs`) fails if a release workflow references a credential the derivation cannot see, such as `secrets[...]`, `toJSON(secrets)`, `secrets: inherit`, a dynamic `environment:`, a YAML anchor, alias or tag, or YAML that does not parse.

## Security gate

Every workflow that publishes calls [`.github/workflows/security-gate.yml`](.github/workflows/security-gate.yml) as a `security-gate` job, and its publish job `needs` it. The gate lists open alerts and judges them:

- **Dependabot**: runtime-scope alerts of severity high and above (development-scope ones are listed, not counted).
- **Secret scanning**: every open alert.
- **Code scanning**: alerts with a security severity of high and above, once code scanning has analysed the tagged commit on `main` (it waits up to 20 min). Code scanning does not analyse tags, so tag-triggered callers pass `ref: refs/heads/main` and the tagged `sha`.

The run summary of the `security-gate` job shows each type and every finding.

**Mode.** The gate runs in **enforce mode** (https://github.com/nanobpm/nano-bpm/issues/2682): findings and gate errors block the publish. `scripts/security-gate-wiring.mjs` fails CI if a publishing workflow calls it in any other mode. Report mode remains only for the manual check, `.github/workflows/security-gate-check.yml` (`gh workflow run security-gate-check.yml -f mode=enforce` previews what a release would see).

**Failures.** A token that cannot be minted, or a 401/403/404 from the alert APIs, is our own configuration (the `RELEASE_APP_ID` variable, the `RELEASE_APP_PRIVATE_KEY` secret, or the `nanobpm-release` App's Dependabot / secret scanning read permissions) and counts as a gate error, which blocks in enforce mode. Only a GitHub outage (5xx, 429, timeout) fails open, listed as "Not checked (GitHub outage)" in the summary; check those types by hand. Rationale: [ADR 0069](docs/adr/0069-security-gate-fork.md).

**Override (hotfixes only).** Fix the alert, or dismiss a false positive in the Security tab with a reason; neither needs an override. When a hotfix must ship over a finding, set both repo variables, then re-run the release workflow:

```bash
gh variable set SECURITY_GATE_OVERRIDE_REASON -R nanobpm/nano-bpm --body "hotfix for <issue URL>: <why it cannot wait>"
gh variable set SECURITY_GATE_OVERRIDE_EXPIRES -R nanobpm/nano-bpm --body 2026-12-15   # YYYY-MM-DD, at most 30 days ahead
```

While valid, findings and errors become warnings and the summary records the reason. An expired, over-long or half-set override is ignored (and says so). Delete both variables after the release (`gh variable delete …`); the gate warns when an override is set that nothing needed.

**Checking the gate without releasing.** Run [Security gate (manual check)](https://github.com/nanobpm/nano-bpm/actions/workflows/security-gate-check.yml) (`gh workflow run security-gate-check.yml -R nanobpm/nano-bpm`); it runs the same gate against `main` and publishes nothing.

**Provenance.** The gate is a fork of `camunda/sdk-infra`'s `sdk-security-gate.yml`, its script and its test, at commit `1a4d2e5` (recorded in `scripts/security-gate-upstream.json`; each forked file's header lists our changes). A weekly workflow, `security-gate-upstream-drift.yml`, opens one tracking issue with the diff whenever upstream changes those files; port or decline each change, then bump the pin and the headers together. `scripts/security-gate-wiring.test.mjs` fails CI if a publishing job, including one in a new workflow, does not need the gate.

## Cutting a coordinated release

Do this from a clean `main` after all release-worthy PRs have merged.

### 1. Bump versions in a single PR

- **Gateway**: bump the workspace/`server/Cargo.toml` `version = "…"` fields. This is also the `@nanobpm/engine-wasm` version (#1871); refresh `console/package-lock.json`'s recorded `../engine-wasm/pkg` version with `make console-wasm && (cd console && npm install)`.
- **Cross-release storage fixture** (#3964): regenerate the frozen compacted-storage fixture for the new gateway version in the same PR, and delete the previous one: `rm -r server/crates/nano-server-storage/tests/fixtures/cross_release/v* && (cd server && CROSS_RELEASE_FIXTURE_RELEASE=vX.Y.Z cargo test -p nano-server-storage --test cross_release_recovery -- --ignored generate_fixture)`. `fixture_is_the_current_release` fails the release PR until you do. The next builds then check that they recover this release's storage and that it refuses their fenced storage.
- **nano-bernd npm**: bump `clients/nano-bernd/package.json` `"version"`, then run `npm install` in that directory so `package-lock.json` stays in sync.
- **nano-bernd JVM**: bump `clients/nano-bernd-jvm/pom.xml` `<version>`.

If the FFI ABI changed on this train, also update `EXPECTED_ABI_VERSION` in `clients/nano-bernd/src/index.ts` and `EmbeddedEngine.EXPECTED_ABI_VERSION` in `clients/nano-bernd-jvm/src/main/java/io/github/jwulf/nano/bernd/EmbeddedEngine.java`, and bump `ABI_VERSION` in `engine-core/scripts/emit-dist.mjs` + `engine-core/scripts/verify-wasm-ffi.mjs`. CI enforces the match.

**Upgrade boundaries (mandatory).** Every `upgrade-boundary` entry in
`engine-core/examples/determinism/divergence-allowlist.json` means the release
must **not** be rolled across a cluster (Raft members re-execute committed
commands, so a mixed-version window leaves replicas permanently divergent).
List them — the `prev-release` determinism gate prints each as an
`UPGRADE BOUNDARY` line (`scripts/determinism-ci.sh prev-release OUTDIR`) —
and put the operator-facing warning from the "Release-note line" in
`engine-core/examples/determinism/README.md` into the release PR description
**and** the release-notes draft `docs/releases/v<version>.md` (§1f). The
publish workflow appends the ledger's `UPGRADE BOUNDARY` lines to the release
body itself. The console
changelog is generated from commit subjects and does not carry it. A release
with an unpublished boundary warning must not be distributed.

Open a PR titled e.g. `chore(release): gateway v0.0.24 + nano-bernd 0.3.0`, converge review, merge.

### 1a. Call out every determinism upgrade boundary in the release notes

Raft members **re-execute** committed commands (ADR 0066, "Rolling upgrade",
option C), so a release whose previous-release determinism allowlist
(`engine-core/examples/determinism/divergence-allowlist.json`) carries any
`"upgrade": "upgrade-boundary"` entry **forbids rolling upgrades across it**:
a mixed-version cluster spanning that release would journal different events
for the same command. Since #1702 the cluster-join handshake **enforces** this
— a member whose version straddles a declared boundary is refused at join with
a typed `JoinRejection::UpgradeBoundary` error naming both versions and the
boundary. The boundary table is derived at build time from the append-only
ledger `engine-core/examples/determinism/upgrade-boundaries.json`, and the build
fails if a live allowlist `upgrade-boundary` entry is missing from it — so
ratifying a boundary forces the ledger append, and the later (mandatory)
allowlist expiry never lifts the join restriction. A peer that advertises no
version (pre-#1702) is refused by every release build once any boundary exists.

Every `upgrade-boundary` entry **must be called out in the release notes** as:
"no rolling upgrade across this release; quiesce and upgrade all nodes". The
`determinism_corpus cross-release` CLI already prints the lines to source this
from — one per boundary entry:

```
determinism_corpus: UPGRADE BOUNDARY (no rolling upgrade across this release; call out in the release notes): <entry>
```

Run it (CI's previous-release determinism gate does) and copy each
`UPGRADE BOUNDARY` line into the release notes verbatim, with the entry's
issue link.

### 1b. Upgrade note: off-heap orphan settlement backfill (#1608)

Call this out in the release notes of the release that first ships #1608
(https://github.com/nanobpm/nano-bpm/issues/1608), next to the no-rolling-upgrade
warning above. A pre-#1608 snapshot carries no `settled_orphan_episodes`. On
every snapshot-based recovery — single- and multi-partition recovery, and Raft
snapshot adoption — the engine backfills that map from the retained covered
history (the cold archive plus the hot prefix) before it replays the tail,
using the live fold. Adoption needs it too: during a rolling upgrade a
pre-#1608 leader can send a snapshot with no settlement map, and the
receiver's retained prefix is the same replicated log, so the same fold
applies. **Residual
window:** a pre-#1608 snapshot, a pruned cold prefix, and a delayed duplicate
orphan report straddling the upgrade together raise **one extra, resolvable
`VariablesLost` incident** for that instance. Data is never lost. Resolve the
incident as usual.

### 1c. Upgrade note: snapshot format v5, root-completion evidence (#2165)

Call this out in the release notes of the v0.16.0 upgrade boundary
(https://github.com/nanobpm/nano-bpm/issues/2165). `SNAPSHOT_FORMAT_VERSION` is
now 5: snapshots record root-scope completion evidence
(`ProcessInstance::last_root_completed`) for the stranded-completion net. A
pre-v5 snapshot that holds a drained active instance (a candidate the net cannot
judge without that evidence) is refused at load with the typed, migratable
`SnapshotLoadError::MissingRootCompletionEvidence`, so recovery rebuilds the
engine by journal replay (#1071) and every replica derives the same evidence.
A pre-v5 snapshot with no such instance loads unchanged. This is part of the
single v0.16.0 boundary: no rolling upgrade across it, and no capability latch.

### 1d. Upgrade note: retained call-activity release output (#2118)

Call this out in the release notes of the v0.16.0 upgrade boundary
(https://github.com/nanobpm/nano-bpm/issues/2118). A call-activity child whose
parent is parked on its call activity now journals the additive
`Event::CallReleaseOutputsRetained` just before its `ProcessInstanceCompleted`
(always carrying the child's complete variable map, even when propagation is
disabled and there are no output mappings, because a later migration can make
the parked call consume that output). A repair
resolves a lost release from this record alone, never from whether the child
or parent shell is cached on a replica. The record holds the child's variables
until the parent's call activity consumes them, so the stranded-completion net
can release a parent with the child's real output, independent of the
completed child's shell. The ad-hoc tool bridge journals the additive
`Event::CallReleaseStarted` when it seeds a call scope from that record. A
previous-release binary decodes neither. The stranded-completion repair
itself (`Command::RecoverStrandedCompletions`, #2087 / #2145) is new in this
release too. All of this is part of the single v0.16.0 boundary: a quiesced,
all-nodes-same-version upgrade with no rolling upgrade across it, and no
capability gate or latch (there is no `stranded-completion-recovery-*`
cluster feature). The determinism gate pins the new events as a ratified
upgrade-boundary divergence (`call-release-output-retained` in
`engine-core/examples/determinism/divergence-allowlist.json`).

### 1e. Upgrade note: read-model backfill on schema 29, resource deletion (#1954)

Call this out in the release notes of the release that ships resource deletion
(https://github.com/nanobpm/nano-bpm/issues/1954). Read-model schema 29 keeps
every retained decision-requirements version in its version tables, but the
in-place migration from an older schema can only copy the latest DRG per id.
So the first start on schema 29 flags a one-time, strictly additive backfill:
at boot each read-model shard inserts every DRG/decision version the engine
snapshot retains into the two version tables only (`INSERT OR IGNORE`), then
clears the flag. It is not a full reseed: every other projection (decision
evaluations, element and terminal history) and the export cursor are kept as
they are. The server logs it once.
Afterwards an older retained DRG version is queryable and deletable through
`POST /v2/resources/{resourceKey}/deletion`. Resource deletion reaches every
partition through that partition's own Raft log (`Command::DeleteResource`
with a `distributed` kind), never by an out-of-log install.

### 1e2. Mixed-version check for every new cluster version (#3695)

Unit tests pin each cluster-version gate with *simulated* previous-release
capabilities and reader shapes. Before tagging a gateway release that bumps
the supported cluster version (a new `CLUSTER_VERSION_*` constant in
`server/crates/nano-server-raft/src/raft.rs`), check the gate once against the
**real previous-release binary** (from the `nanobpmn-<prev-tag>` release of
`jwulf/c8ctl-plugin-nano`). For example, for cluster version 15
(`CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS`, capability
`fanout-teardown-continuations-v1`):

1. Start a three-member cluster with one member on the previous release and
   two on the candidate. Run a workload that exercises the feature (for
   version 15: an interrupting signal recipient with call-activity
   descendants). Confirm that the leader proposes **no** marked entry
   (no `"fanout_teardown_continuations":true` / `"cluster_version":15` in the
   Raft log) and that all three members journal the same events.
2. Upgrade the previous-release member. Rerun the workload and confirm marked
   entries now appear. Marked entries alone do not prove the new path ran: a
   teardown that fits the byte budget still runs inline. Make the teardown
   oversized (enough descendants to exceed the budget) and confirm the log
   holds a forced `CancelInstance` continuation and a `FanoutTeardownForced`
   event before going on.
3. Force a compaction, restart every member, and confirm each replays to the
   same state (the same event count and the same instance states).
4. Stop one member, note its last-applied log index, run more of the
   workload, and compact the leader's log. Compaction alone may not force a
   snapshot transfer: the leader keeps a tail of snapshotted entries and
   extra entries for a lagging member (see `raft_config` in
   `server/crates/nano-server-raft/src/raft.rs`). Confirm the leader's purge
   point is past the stopped member's last-applied index, restart it, and
   confirm from its log that it installed a snapshot (not log replication).
   Confirm its replayed state matches the others.
5. Start the previous-release binary on a copy of an upgraded member's data
   directory. It must refuse to start with an explicit upgraded-data
   incompatibility error: one naming the newer cluster version, a snapshot
   format mismatch, or an unknown event variant (such as
   `FanoutTeardownForced`) on replay. Any other startup failure (port in use,
   bad config, missing files) does not count; fix it and rerun.

Record the result (pass, or the issue filed) in the release PR. Any
divergence is a release blocker.

### 1f. Release notes draft

Gateway release bodies are derived, never pasted (#2520). Draft the notes in
`docs/releases/v<version>.md` (for example [`docs/releases/v0.16.0.md`](docs/releases/v0.16.0.md))
in the release PR, with a "Breaking changes / Upgrade notes" section first.
`publish-release-notes.yml` creates the `v*` release with the body
`node scripts/release-notes.mjs body v<version>` renders: the draft (its `# `
title line and HTML comments stripped), then one `UPGRADE BOUNDARY` line per
entry the ledger `engine-core/examples/determinism/upgrade-boundaries.json`
records for the version. `make release-tags` refuses to tag a gateway version
whose draft is missing when the ledger records boundaries for it or a commit
since the last `v*` tag is breaking (`type!:` or a `BREAKING CHANGE:` footer);
check it ahead with `node scripts/release-notes.mjs check v<version>`.
User-facing upgrade steps go in a new page under [`docs/upgrading/`](docs/upgrading/), linked from [`docs/upgrading.md`](docs/upgrading.md).
`scripts/docs-env-drift.test.mjs` (CI) fails if these documents name an
environment variable the code does not read.

### 2. Tag every bumped train from the merge commit

```bash
git checkout main
git pull --ff-only

make release-tags          # dry run: lists each train's tag as NEW or exists
make release-tags PUSH=1   # tag HEAD and push each NEW tag, one push per tag
```

The script (`scripts/release-tags.mjs`):

- **Derives** each tag from the train's version source, so a tag can't disagree with the version it publishes. It refuses to run if the nano-bernd npm and JVM versions differ.
- **Only cuts trains whose version isn't already tagged on the remote.** Trains you didn't bump are skipped.
- **Pre-flights credentials** before anything is tagged: every variable and secret the trains' workflows need must exist (see Prerequisites, #2522). v0.16.0 failed 70 minutes after tagging because two `gateway-release` credentials had never been created.
- **Requires** a clean tree whose `HEAD` is `origin/main`.
- **Pushes each tag in its own `git push`.** Never batch release tags: **GitHub creates no push events when more than three tags are pushed at once**, so every workflow is silently skipped. v0.0.24 pushed four tags in one push and nothing ran (#1289).
- **Confirms each train's workflows actually started**, and exits non-zero naming any that didn't.

Don't hand-push release tags. If you must, push one tag per command.

### 2a. The gateway tag prunes the determinism allowlist itself (#1801)

The previous-release determinism gate expires every
`divergence-allowlist.json` entry whose `introduced_in` the previous release
has reached and **fails on the stale entries** — so an unpruned allowlist
turns `main` (and every open PR) red the moment a gateway tag lands. The
`publish-c8ctl-binaries` workflow therefore opens the pruning PR itself: its
`prune-allowlist` job runs at the `v*` tag push, drops every entry with
`introduced_in <= the new tag` (`scripts/prune-divergence-allowlist.mjs`),
opens `chore(determinism): expire allowlist entries shipped in <tag>` against
`main`, and comments `@mergifyio queue` so the red window is only as long as
one queued CI run. It is idempotent — re-running the tag's workflow re-queues
the existing PR instead of opening a duplicate, and a release with nothing to
prune opens nothing. The append-only `upgrade-boundaries.json` ledger is never
touched: expiring an allowlist entry never lifts the cluster-join restriction
it recorded (#1702).

The job authenticates with a GitHub App installation token minted by
`actions/create-github-app-token` from the `RELEASE_APP_ID` repository
variable and the `RELEASE_APP_PRIVATE_KEY` repository secret (the App needs
Contents + Pull requests write on this repo). `GITHUB_TOKEN` cannot be used:
GitHub Actions is not permitted to create pull requests here (#1907), and a
PR it opened would not trigger the required CI anyway. Without the App the job
fails at its first step, before pushing anything.
`scripts/no-github-token-pr-create.test.mjs` (CI) fails any workflow step that
runs `gh pr create` with `GITHUB_TOKEN`. A re-run after a failed
`gh pr create` reuses the already-pushed branch.

**If the pruning PR never appears** (the job failed or was skipped): run the
prune by hand from a clean `main` and open the PR yourself:

```bash
git checkout -b chore/prune-determinism-allowlist-<tag> origin/main
node scripts/prune-divergence-allowlist.mjs <tag> --write   # drops the expired entries
git commit -sam "chore(determinism): expire allowlist entries shipped in <tag>"
git push -u origin chore/prune-determinism-allowlist-<tag>
gh pr create --base main   # title as the commit; Refs #1801
```

Until that PR merges, every PR's required `determinism
(seed/profile/platform/previous-release)` check fails on the STALE entries —
queue the pruning PR first.

**Authoring new entries:** an entry's `introduced_in` is **derived, never
hand-guessed** — it must be the *next* gateway release (the version your
release PR will cut: the pending `server/Cargo.toml` bump). With no bump
committed yet (a normal feature PR — the release bump is its own PR), an entry
need only be labelled with an *unreleased* version (strictly after the latest
`v*` tag); an already-shipped label fails. The release-bump PR then fails until
**every** entry equals exactly the version it cuts, so a provisional label
(e.g. `v0.0.29` when the release becomes `v0.1.0`) is corrected before the tag
cuts and before the ledger can record a boundary under it. The
`check-allowlist-introduced-in` step of the determinism CI job
(`scripts/check-allowlist-introduced-in.mjs`) fails the PR otherwise. A
guessed future version is exactly how #1528's entries ended up labelled
`v0.0.29` while shipping in v0.0.28 — and the append-only ledger recorded the
spurious boundary permanently.

### 3. Watch the workflows

- <https://github.com/nanobpm/nano-bpm/actions/workflows/publish-c8ctl-binaries.yml>
- <https://github.com/nanobpm/nano-bpm/actions/workflows/publish-release-notes.yml>
- <https://github.com/nanobpm/nano-bpm/actions/workflows/release-nano-bernd-npm.yml>
- <https://github.com/nanobpm/nano-bpm/actions/workflows/release-nano-bernd-jvm.yml>
- <https://github.com/nanobpm/nano-bpm/actions/workflows/release-bojtos-npm.yml>

Typical durations:
- npm nano-bernd: 3–5 min.
- JVM nano-bernd: 10–20 min (Central Portal validation dominates).
- engine-wasm: 5–10 min.
- Gateway: 15–40 min (matrix cross-compilation).

### 3a. Pull-request dry runs of the gateway build (#2451, #2974)

`publish-c8ctl-binaries.yml` also runs, without publishing, on pull requests that touch `server/Cargo.lock`, `server/crates/nano-tls/**`, `rust-toolchain.toml` or the workflow itself. On a PR:

- The Linux and Windows cross-build legs always run.
- The darwin targets run only when `scripts/darwin-dry-run-gate.mjs` says the change can break a darwin build: the workflow file, `rust-toolchain.toml`, `server/crates/nano-tls/**`, or a lockfile diff that adds or changes a native crate (a `*-sys` crate, `cc`/`cmake`/`bindgen`, or a crate that depends on them, such as `aws-lc-sys` or `ring`). They then build in one `macos-15` job, with `--release`, because LTO-stage link failures only show in a release build.
- A new push stops the previous run's darwin build: `scripts/run-unless-superseded.sh` exits 0 when the PR head moves, so no CANCELLED check blocks the merge.
- Skipped darwin work reports as skipped. None of these jobs is a required check.

Tag pushes and `workflow_dispatch` always build the full release matrix.

### 4. Verify

- **Gateway binaries**: the workflow uploads them, with `SHA256SUMS`, to the immutable `nanobpmn-<tag>` release of `jwulf/c8ctl-plugin-nano` (#2288; earlier versions used a rolling `binaries` release). It then merges a `fix(binary): bundle nanobpmn <version>` PR that bumps `nanobpmn-binary.json`, and that PR triggers the plugin's semantic-release to publish its own version (for example v0.0.24 shipped as plugin **v1.69.4**). Check: `gh api repos/jwulf/c8ctl-plugin-nano/contents/nanobpmn-binary.json -q .content | base64 -d`. These binaries are not mirrored to S3.
- **Release notes**: <https://github.com/nanobpm/nano-bpm/releases> — the `v*` release body.
- **Integrity (#2288)**: every gateway binary has a build-provenance attestation. Verify a download against its release tag and publishing workflow, so an attestation from another release does not pass: `gh attestation verify <file> --repo nanobpm/nano-bpm --source-ref refs/tags/<tag> --signer-workflow nanobpm/nano-bpm/.github/workflows/publish-c8ctl-binaries.yml`, and the complete set: download every asset, confirm the file names match the `SHA256SUMS` entries exactly (no extra, no missing), then run `sha256sum --check --strict SHA256SUMS` (never `--ignore-missing`, which passes an incomplete set and ignores unlisted files).
- **Release gates (#2288)**: the publish jobs fail closed: `scripts/verify-release-dir.sh` checks the exact `SHA256SUMS` set, the checksums and each binary's pinned attestation before anything is published, and `scripts/verify-published-release.sh` re-downloads the published (never draft) release, re-runs those checks and requires its `SHA256SUMS` to match the locally verified build set byte for byte before the plugin marker points at it.
- **npm**: `npm view @nanobpm/nano-bernd version` `npm view @nanobpm/engine-wasm version` and `npm view @nanobpm/engine-testkit version` → should be the new versions. Each package page shows a **Provenance** badge linking to the publishing workflow run (#2288).
- **Maven Central**: <https://central.sonatype.com> shows the new version immediately; <https://search.maven.org/artifact/io.github.jwulf/nano-bernd> propagates within ~30 min. Test with `mvn dependency:get -Dartifact=io.github.jwulf:nano-bernd:0.2.0`.

## Releasing only some trains

`make release-tags` cuts only the trains whose version is bumped and not yet tagged, so a partial release needs no special handling. Just bump what you're releasing. To restrict explicitly, run `node scripts/release-tags.mjs --only gateway --push` (this also publishes `@nanobpm/engine-wasm`). Selecting just one nano-bernd host is rejected: name both or neither.

- Engine bugfix → bump the gateway; `@nanobpm/engine-wasm` releases with it at the same version.
- Host-side fix in `EmbeddedEngine` (either language) → bump the nano-bernd patch version in **both** hosts. They must stay in sync, and the script refuses to run if they differ.
- FFI-only change with no host update → bump nano-bernd minor and release every train (the gateway also embeds the FFI code path via the console feature).

## If something goes wrong

- **A tag was pushed but its workflow never started** (the script reports `… did not start for <tag>`). Nothing was published by the missing run. Re-trigger it by deleting the remote tag and pushing it **alone**: `git push origin --delete <tag> && git push origin refs/tags/<tag>`. The most common cause is more than three tags in one push.

- **A binary publish job failed partway (`scripts/publish-release-assets.sh`, #2403)**: the script creates the release as a **draft**, uploads, re-verifies the stored bytes against `SHA256SUMS`, and only then publishes. A run that fails or is cancelled **before** that final publish call leaves at most a draft; a run that fails or is cancelled **during or after** it may already have made the release public. So never assume publication was prevented: first check `gh release view <tag> --repo <repo> --json isDraft -q .isDraft`. If it prints `false`, the release is public and immutable; verify its assets against its `SHA256SUMS` and, if anything is wrong, cut a new version. If it prints `true`, recovery depends on the error:
  - *Transient failure* (network, rate limit, runner cancelled): **re-run the workflow**. The script adopts the leftover draft automatically: it verifies every asset already uploaded (state `uploaded`, digest equal to this build's), uploads only what is missing, and publishes the draft with this run's notes. No manual cleanup is needed.
  - *Mismatch* (`differs from this build's`, `not listed in this build's SHA256SUMS`, `has digest …`, `not fully uploaded`, `not covered by its published SHA256SUMS`): the draft holds assets from a different build, or a broken upload, and the script never replaces assets. Delete the **draft** and re-run: `gh release view <tag> --repo <repo> --json isDraft -q .isDraft` must print `true`, then `gh release delete <tag> --repo <repo> --yes` (keep the git tag: do not pass `--cleanup-tag`). Never delete a **published** release to retry: anything public is immutable. Cut a new version instead.
  - *`already public but lacks`*: a published release is missing assets. It cannot be filled in. Cut a new version.
  - The script is portable bash (GNU and BSD userland, so it runs on Linux CI and macOS); it needs `gh`, `jq` and `sha256sum`. Check with `command -v sha256sum`; if it is absent (older macOS ships only `shasum`), run `brew install coreutils`, which provides `sha256sum` unprefixed in `$(brew --prefix)/bin` (put that on `PATH`). Its fixture tests run with `cd scripts && npm ci && node --test release-supply-chain.test.mjs`.
- **npm publish fails after tag**: fix the underlying issue on `main`, delete the failed tag locally + on origin (`git push --delete origin nano-bernd-npm-v0.2.0`), then re-tag from the fixed commit. `npm publish` refuses to overwrite an already-published version; if it partially succeeded, cut a `.1` patch instead.
- **Maven Central deployment stuck at validation**: check the portal at <https://central.sonatype.com/publishing/deployments>. Common failures are missing GPG signature or a namespace not yet verified. The Central Portal keeps failed deployments — you can inspect them, drop them, and re-run the workflow.
- **Tag pushed to wrong commit**: delete on origin, re-tag correctly. Both workflows are idempotent up to the actual `publish`/`deploy` step, which is guarded by a `tag == version` check.
