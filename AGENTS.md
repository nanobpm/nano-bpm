## Fresh clone? Stub the console bundles first

Before any `server/` build, `cargo clippy --all-features`, or a pr-review round
in a fresh clone, create both console stubs (`console/dist` **and**
`console/dist-observe`) exactly as CI does. Otherwise the build fails with
``no associated function `get` found for struct `Assets` ``:

```bash
make stubs   # = scripts/stub-console-dist.sh; never clobbers a real bundle
```

`make bootstrap` and `scripts/new-worktree.sh` run it for you.

## No Such Thing as "Flaky Tests"

Intermittently failing tests must always be root-caused and addressed as a product defect (code) or a production-line defect (test). We do not acknowledge the existence of such a thing as "flaky tests".

**The intermittent-test age gate (#2531).** The watcher
(`.github/workflows/intermittent-test-watcher.yml`) files every suspected
intermittent failure as an `intermittent-test` issue. The check
`intermittent-tests (age gate)` lists every open `intermittent-test` issue
**older than 3 days**, with its URL and age. The age counts from the issue's
creation or its latest reopen, whichever is later. Fix the test or the code it
exercises (red/green), in a PR that closes the issue (`Fixes #N`): that PR is
exempt for the issues it closes, so the fix can always merge. Never retry or
re-run to get past it. One implementation, shared by reference:
`node scripts/intermittent-tests.mjs gate --repo OWNER/NAME --pr N
[--max-age-days 3] [--enforce true]`.

The gate ships **report-only**: overdue issues (and an unreadable issue list)
become warning annotations and the job summary, and the check passes. It blocks
only when the repo variable `INTERMITTENT_GATE_ENFORCE` is `true`; then an
overdue issue fails the check and an unreadable issue list fails closed. To
enable enforcement, in order: (1) land the watcher false-positive fixes
(https://github.com/nanobpm/nano-bpm/pull/2692); (2) triage the open
`intermittent-test` backlog so no issue is overdue; (3) set the repo variable
`INTERMITTENT_GATE_ENFORCE=true`; (4) add `intermittent-tests (age gate)` as a
required status check in branch protection.

## No Test Retries

Tests must pass on the first run. We do not configure test retries anywhere (nextest `retries`, CI re-run-on-fail, etc.) — a retry only masks a real defect (product or test) and lets it reach `main`. If a test only passes on a retry, that is a defect to root-cause, not to paper over.

## Red/Green Discipline

All bug fixes must have a test that reproduces the defect before modifying code. Red/Green—always.

## Fix the Failure Mode, Don't Just Squash the Bug

Whenever we detect an issue, reason broadly about the defect class and write a test guard for the defect class. Prefer securing surfaces — including suggesting an architectural refactor to eliminate the failure mode categorically — over squashing individual bugs.

## Feature Test Coverage

When adding new features, ensure test coverage over the new surface to prevent undetected regressions.

## Derivation Over Duplication: No Drift Surfaces

Identify and eliminate drift surfaces — duplicate sources of truth. Ensure that everything that can be derived is derived from a single source of truth and has a single canonical implementation. Do not introduce duplication.

## Zero Tolerance for Warnings, Errors, and Test Failures

We do not tolerate warnings, errors, or test failures in this project.

There are no pre-existing failures or warnings, and you will not allow any to enter the codebase. Thank you.

## Write Provable Code

We prove engine semantics at the code level, not only on the TLA+ model: Kani
(bounded model checking, `formal/kani/`) and Aeneas (Rust → Lean refinement
proofs against Zeebe, `formal/lean/Refinement/`). A proof is only tractable if
the code was shaped for it. The engine's stateful methods are not: they take
`&self`/`&mut self` on the whole `Engine`, use B-tree collections and use
string-keyed lookups. Kani runs out of memory on them or never finishes building
the formula, and Aeneas cannot extract them (see `formal/lean/Refinement/SPIKE.md`
and `formal/kani/README.md`). So when you add or change engine **decision logic**
in `engine-core` (gateway and join readiness, token and flow bookkeeping,
activate/complete/finalize step decisions, job state and index transitions,
scope and boundary decisions):

- **Separate deciding from gathering.** Split the logic into an *impure
  collector*, which reads `Engine`/`State`, resolves ids and filters scopes, and a
  *pure kernel*, which takes plain inputs and returns a decision or the steps and
  events to emit. The kernel never takes `Engine`, `State`, `&self` or
  `&mut self`, and does no I/O, clock reads, randomness or logging. The engine
  method gathers the inputs and calls the kernel. Reference shape: the
  `join_guard.rs` proposal in `SPIKE.md`.
- **Kernel inputs are small, dense and borrowed.** Use `usize` indices into
  slices (`&[T]`, `&[Vec<(usize, usize)>]`), `Vec<bool>` visited sets, integer
  counts and fieldless enums. Do not use `BTreeMap`/`BTreeSet`/`VecDeque`/
  `HashMap`, owned `String`s or string-keyed lookups. Build the index mapping in
  the collector.
- **Keep the kernel in the subset Aeneas extracts.** Safe Rust only: no
  `unsafe`, no interior mutability, no trait objects, no generics beyond what is
  needed. Loops are explicit indexed `while`/`for` loops over slices, with a
  visible bound. Avoid long closure and iterator-adaptor chains. Kernels go in
  small dependency-free modules (one decision per module, e.g.
  `engine-core/src/engine/join_guard.rs`) so the tools can be pointed at the
  module alone.
- **Make kernels total.** No `panic!`, `unwrap`/`expect`, unchecked indexing
  or unchecked arithmetic. Return `Option`/`Result` or saturate, so Kani's
  no-panic and no-overflow checks pass by construction.
- **Pin the refactor with a test before the proof exists.** When you extract a
  kernel from existing code, add an equivalence test (a `proptest`, or an
  exhaustive test up to a bound) that runs the old path and the kernel over the
  same inputs. The existing engine tests, the golden replay corpus and the TLA+
  trace validation must stay green, so the refactor is behaviour-preserving by
  test first.
- **Add or extend a harness for the kernel.** Put the Kani harness in a
  `cfg(kani)` module, with a `cover!` so the property cannot pass vacuously.
  Keep bounds small enough to fit a GitHub-hosted runner with headroom, record
  the harness in `formal/kani/README.md` (property, bound, cost), and run it with
  `formal/kani/check.sh <harness>`. Kani runs nightly and does not gate merges.
  Two checks do: the harness crates must compile under Kani
  (`formal/kani/check.sh --compile`, #5279), and the cost guard
  (`formal/kani/cost-guard.sh`) fails a harness without a measured peak RSS in
  the README (#4228).
  A harness that only passes sometimes is a defect in the harness bound.
- **If proofs need a stand-in type** (a fixed-size array in place of a
  production collection), keep it out of production and tie it to production
  with a refinement test that runs both through every operation sequence up
  to a bound (see `engine-core/src/state/kani_model.rs`). Prefer making the
  kernel itself provable: a stand-in is a second implementation, and so a
  possible drift surface.

Do not count the work as done if a proof needs the whole engine, or needs an
unwind bound sized to the full command path. Factor the code until the proof is
small.

## No Internal Infrastructure in Public Artefacts

Never put internal infrastructure details in issues, PRs, comments, commit
messages, code, tests or docs: host or machine names, network or VPN names and
providers, IP addresses, ports, tunnels, URLs of private instances, or account
names. Describe them by role ("the engine host", "a worker host", "a reverse
proxy in front of the engine"). Use `example.com` / `localhost` in samples.

## Formatting: pinned nightly rustfmt (never bare `cargo fmt`)

The canonical Rust style relies on **unstable** rustfmt options — `rustfmt.toml`
sets `group_imports = "StdExternalCrate"`. Stable rustfmt **silently ignores**
that option (only a stderr warning), so a bare `cargo fmt` / `rustfmt` *appears*
to work but produces import-ordering drift that fails the
`rustfmt (pinned nightly)` CI gate. There is no `rust-toolchain.toml`, so the
default toolchain on your machine decides what `cargo fmt` does — never rely on
it. Always format through the pinned nightly:

- **Format:** `make fmt`
- **Verify (the CI gate):** `make fmt-check`

Both run `rustup run $(FMT_TOOLCHAIN) cargo fmt` with
`FMT_TOOLCHAIN := nightly-2026-06-26` (Makefile) over `engine-core`, `server`,
`engine-wasm`, and `read-model` — the same invocation CI uses, so a
local `make fmt-check` pass is exactly what the gate checks. If the toolchain is
missing, install it once:
`rustup toolchain install nightly-2026-06-26 --component rustfmt`.

`make fmt` / `make fmt-check` **fail** when rustfmt prints the "unstable features
are only available in nightly" warning. On some hosts `rustup run <nightly> cargo
fmt` resolves the `cargo-fmt` shim to *stable*, which silently skips
`group_imports`. If you hit it, invoke the toolchain binary directly:
`$(rustup which --toolchain nightly-2026-06-26 cargo-fmt) -- --check`.

`cargo fmt` runs `cargo metadata` over the `server` workspace, so the gitignored
codegen inputs must exist on disk first. `make fmt` / `make fmt-check` handle
this themselves (#2222): they run through `scripts/with-fmt-stubs.sh`, which
drops throwaway parse-only stubs (`scripts/fmt-stub-codegen.sh`) for any missing
codegen file, never clobbers a real one, and removes exactly the stubs it
created afterwards — so a fresh clone formats and is left clean. While a
generated crate is a stub, the wrapper also puts `server/Cargo.lock` back as it
was before the command (#5289): cargo drops the real crate's dependencies from
it. With real generated code, a lock change is kept. To format
with bare `cargo fmt` in `server/`, create/remove the stubs by hand:

```bash
./scripts/fmt-stub-codegen.sh           # create stubs (never clobbers real files)
./scripts/fmt-stub-codegen.sh --cleanup # remove the stubs it created
```

**Install the git hooks** so the same gate runs locally before every push —
catching drift before it reaches CI:

```bash
make install-hooks   # sets core.hooksPath -> .githooks (pre-push runs `make fmt-check`)
```

The pre-push hook creates and cleans up the codegen stubs automatically. Bypass
in an emergency with `git push --no-verify`.

## Denying `unwrap`/`expect` in a crate (the clippy ratchet)

Every first-party crate gates `clippy::unwrap_used` / `clippy::expect_used` at
`deny` (epic #1357). When you enable the gate on a **new** crate — or clean a
crate that is failing it — these are the traps the fleet hit:

- **`clippy.toml` `allow-unwrap-in-tests` / `allow-expect-in-tests` only exempts
  `#[cfg(test)]` modules and `#[test]` fns.** It does **not** cover
  integration-test *helper* fns (non-`#[test]`) in `tests/*.rs`, nor anything in
  `examples/`. Since the CI gate runs `cargo clippy --all-targets`, those are
  flagged. Fix: add a file-level inner attribute to each `tests/*.rs` and
  `examples/*.rs`, placed after any leading `//!` doc and `#![cfg(...)]` lines:

  ```rust
  #![allow(
      clippy::unwrap_used,
      clippy::expect_used,
      reason = "non-production target (integration tests / examples)"
  )]
  ```

- **Get the ground-truth site list from clippy, not a text grep.** A text count
  of `.unwrap(`/`.expect(` that "stops at the first `#[cfg(test)]`" both
  **over-counts** (~2x: matches test helpers, comments, `unwrap_or`) and
  **under-counts** (a `#[cfg(test)]` `use`-import or a lone `#[cfg(test)]` const
  mid-file ends the count early, hiding the real production sites below it —
  read-model was estimated at ~5 and actually had 123; nano-server-raft ~8 vs
  43). After enabling the gate, run
  `cargo clippy --all-targets --message-format=json` and count the actual
  `unwrap_used`/`expect_used` diagnostics — that is the number the gate enforces.

- **Lock-poisoning on a recoverable path → recover, don't propagate.** The
  established conversion for a poisoned `Mutex`/`RwLock` whose operations are
  atomic under the lock is total and needs no `#[allow]` or import:

  ```rust
  .lock().unwrap_or_else(|e| e.into_inner())
  // .read() / .write() likewise
  ```

  A poisoned lock here is recoverable (the guard's data is still consistent), so
  we take the inner value rather than panic or bubble a `?`. After converting,
  run the pinned-nightly `make fmt` — it reflows the longer chains.

- **Windows-only code is clippy-gated too (#1372).** `cfg(windows)` /
  `not(unix)` / `target_env = "msvc"` code in `server` and `read-model` is linted
  by the `*-windows*` entries of `scripts/clippy-matrix.json`, which cross-check
  `x86_64-pc-windows-msvc` from the Linux runner via `cargo xwin clippy`
  (check only, no link) inside the existing `server` required
  job — no extra required check. Locally: `rustup target add
  x86_64-pc-windows-msvc && cargo install --locked cargo-xwin`, then
  `node scripts/clippy-matrix.mjs run --id server-windows-all-features`. cargo-xwin also needs `clang` and
  `llvm-lib` on PATH (cc-rs's MSVC archiver) — install the distro `llvm` /
  `clang` packages (CI does via the build-tools action's `apt: llvm`). The
  matrix guard fails if an MSVC entry
  does not set `xwin`, or if a new Windows-only site is frozen instead of linted.

## Long builds and test runs (agent sessions)

Agent harnesses bound a single tool command by a configured execution limit
(check your harness's configured command timeout), and separately may idle-kill
a run that goes silent — e.g. the c8ctl-nano worker idle-kills after 300 s of
no output while nano-coder's provider-stream read timeout defaults to 600 s, so
a stalled LLM request loses the whole run before a retry (#1514). A killed or
idle-killed run loses everything not yet pushed. A cold `server` build, a full
or a full `cargo nextest run` can each exceed the command limit. Therefore:

- **Scope first, widen last.** Run the crate/test you touched
  (`cargo nextest run -p <crate> <filter>`, `cargo check -p <crate>`) while
  iterating; run the full suite once, at the end.
- **Run the server suite with `cargo nextest run`, never as one `cargo test`
  process** (#5177). nextest runs each test in its own process, as CI does, so
  whatever a test leaves behind ends with it. `cargo test` runs the
  ~2,400 unit tests of `nanobpm-gateway-rest-server` in one process, where
  leftover threads and engines add up: a leak once took that process past
  12 GB and 7,000 threads, and a 52-minute run was killed at its memory limit
  without a result. `cargo test -p <crate> <filter>` is fine for a few tests, and
  `cargo test --doc` for doctests, which nextest does not run. A dropped
  server must release its threads and stores
  (`server/src/server_release_tests.rs`): a thread that an engine or the read
  model feeds holds a weak handle to it, never a strong one.
- **Compile the gateway crate once at a time** (#5236). One `rustc` for
  `nanobpm-gateway-rest-server` needs 6-9 GB, and the crate compiles twice for a
  full test run: the plain binary the e2e tests spawn, and the unit-test binary.
  `cargo test` / `cargo nextest run` with `--workspace` or
  `-p nanobpm-gateway-rest-server` and no target selection compiles both at once;
  a name filter does not change that. That takes 11 GB or more, and agent runs
  are killed at 12 GB. Use:

  | To | Run | Peak from a clean target |
  |---|---|---|
  | type-check / lint | `cargo check`, `cargo clippy` | 4 GB |
  | build the binary | `cargo build -p nanobpm-gateway-rest-server` | 6 GB |
  | run gateway unit tests | `cargo nextest run -p nanobpm-gateway-rest-server --bin nanobpm-gateway-rest-server <filter>` | 9 GB |
  | run one gateway e2e file | `cargo nextest run -p nanobpm-gateway-rest-server --test <file> <filter>` | 6 GB |
  | compile / run the full suite | `make server-test-build` / `make server-test` | 9 GB |
  | optimized binary | `cargo build --release -p nanobpm-gateway-rest-server` | 9 GB |

  Run only one of these at a time. Do not run `make server-test-release` under a
  12 GB limit: it compiles the binary and the unit tests together with fat LTO,
  and the binary alone needs 9 GB.
- **Keep the full log.** Write long output to a file and read the end
  (`cargo nextest run > /tmp/test.log 2>&1; echo "exit $?"; tail -40 /tmp/test.log`)
  rather than `| tail`, so a failure can be inspected without re-running.
- **Commit and push early** on your task branch once a coherent step compiles, so
  a killed run resumes from your work instead of starting over.
- **Never background a job and `sleep` on it.** Patterns like
  `cmd > /tmp/x.log 2>&1 & sleep 600; tail /tmp/x.log` are silent for the whole
  sleep, so the idle watchdog kills the run (#1664 lost a 156-minute run this
  way, #1705). Benchmarks are long commands too: run them scoped, with a
  bounded iteration count.
- **Scope tests to the changed crate and test:** `cargo test -p <crate> <filter>`
  (or `cargo nextest run -p <crate> <filter>`; for the gateway crate add `--bin` or
  `--test`, see the table above), from the right workspace
  directory (see the crate table below). Exact package names matter — a guessed
  name fails with `package ID specification … did not match any packages`.
- **Anything that may outlast the bash timeout (e.g. nano-coder's 1800 s) goes
  through the harness `process` tool, not one blocking bash call.** That covers
  any full-workspace build or test (`make server-test`, a cold `server`
  build, a full `cargo nextest run`). Start it with `process` `start`
  (`make server-test > /tmp/test.log 2>&1`), then poll with
  `wait_for` (a short `interval`, e.g. `until` on the exit) or `process` `tail`
  — each poll produces output, so the idle watchdog stays fed, unlike a bare
  `sleep`. Read the log file at the end.

### Workspace crates: exact package and bin names

`nanobpm-gateway-rest-server` is **binary-only** (no `[lib]` target): files under
`server/tests/` and `server/benches/` cannot import `main.rs`, its handlers or
`server/src/search/*`. Reach the server from integration tests over HTTP by spawning
the binary (as `server/tests/*_e2e.rs` do), and take the canonical REST route set
from the generated crate / OpenAPI spec, not from the router. Plan tests and
registries that need server internals as unit tests inside `server/src/` instead.
Server source-scanning guards scan more than `server/src/main.rs`. The bare-spawn
and direct-engine-apply guards also scan the files listed in
`search::FAMILY_SOURCES` and `rest::AREA_SOURCES`: add a new `server/src/search/*.rs`
or `server/src/rest/*.rs` handler file to its list (a test fails if you forget). The
sort-dispatcher guard lists `server/src/search/` from disk.

There is no root workspace; run cargo from the directory listed.

| Directory (run cargo here) | Package (`-p`) | Bin targets |
|---|---|---|
| `engine-core/` | `nanobpmn-engine-core` | — |
| `read-model/` | `nanobpmn-read-model` (tests need `--all-features`) | — |
| `engine-wasm/` | `nanobpmn-engine-wasm` | — |
| `server/` (the server binary) | `nanobpm-gateway-rest-server` | `nanobpm-gateway-rest-server`, `nano-exporter` |
| `server/crates/nano-agent-command` | `nanobpmn-agent-command` | — |
| `server/crates/nano-data-envelope` | `nano-data-envelope` | — |
| `server/crates/nano-document-store` | `nanobpmn-document-store` | — |
| `server/crates/nano-falcon-protocol` | `nano-falcon-protocol` | — |
| `server/crates/nano-provisioning-advisor` | `nano-provisioning-advisor` | — |
| `server/crates/nano-request-diagnostics` | `nanobpmn-request-diagnostics` | — |
| `server/crates/nano-search` | `nanobpmn-search` | — |
| `server/crates/nano-secret-eq` | `nanobpmn-secret-eq` | — |
| `server/crates/nano-server-console` | `nano-server-console` | — |
| `server/crates/nano-server-net` | `nano-server-net` | — |
| `server/crates/nano-server-raft` | `nano-server-raft` | — |
| `server/crates/nano-server-runtime` | `nano-server-runtime` | — |
| `server/crates/nano-server-storage` | `nano-server-storage` | — |
| `server/crates/nano-tls` | `nano-tls` | — |
| `server/crates/nano-trace-store` | `nano-trace-store` | — |
| `server/crates/nano-version-stamp` | `nano-version-stamp` | — |

`server/crates/*` are members of the `server/` workspace: run them from `server/`
with `-p`. There is no `nano-server`, `nano-bpm-server` or `nanobpmn-server`.

Canonical server commands (after `make bootstrap`):

- Build: `cd server && cargo build -p nanobpm-gateway-rest-server`
- Test one crate: `cd server && cargo test -p <package> <filter>` (the gateway
  crate also needs `--bin nanobpm-gateway-rest-server` or `--test <file>`, #5236)
- Test all (long — use `process`): `make server-test`
- Run: `make run` (or `cd server && cargo run --bin nanobpm-gateway-rest-server`;
  `PORT` overrides the default 8080)

## BPMN Models need DI

All BPMN Models need DI for rendering for humans.

## Adding Support for a New BPMN Element

A BPMN element type touches several layers. Because most of these are
compile-time exhaustive matches, the compiler will force some (but **not** all)
of the updates — the non-exhaustive ones (parsers, thin JSON pass-throughs,
regenerated artifacts) are silent and are the usual source of "it parsed but
didn't execute" or drift bugs. Work through **every** surface below. Reference
implementation: the `eventBasedGateway` support (`feat/event-based-gateway`).

**1. `engine-core` — the executable model (always required):**

- `engine-core/src/model.rs`
  - Add a variant to `enum ElementKind` (the engine's real element type), with
    any payload fields, and a doc comment describing its runtime semantics.
  - Add a `ProcessBuilder` constructor method (mirror `exclusive_gateway` /
    `parallel_gateway`) so the element can be built programmatically.
  - Classify it in `engine-core/src/model_capability.rs`
    (`element_kind_capability`, exhaustive). An unreleased variant returns a
    new capability string (also listed in `MODEL_CAPABILITIES`), so rolling
    upgrades refuse to deploy or replicate it to an older peer (#2750).
  - Some model transforms match on `ElementKind` (`inline_call_activities`,
    `remap_kind_ids`, …) — only relevant if the element carries embedded ids to
    remap; the compiler flags any exhaustive match.
- `engine-core/src/bpmn.rs` (the XML parser — **not** compiler-checked, easy to
  forget):
  - Add a variant to the parser-local `enum NodeKind`.
  - Add a tag-match arm recognizing the BPMN tag (near `exclusiveGateway` /
    `parallelGateway`). An unrecognized tag is silently dropped, so a flow into
    it fails deploy with a misleading "unknown target element" error at the
    *flow*, not the element.
  - Add the `NodeKind` → `ProcessBuilder` dispatch arm.
  - Update the `## Supported subset` doc comment at the top of the file.
- `engine-core/src/engine/mod.rs` (runtime execution):
  - Pass-through elements (gateways, none events) fall through the `Some(_)` arm
    in `run_activation_body` (activate → immediately `Complete`) and take their
    outgoing flow(s) in `finalize_completion`. Bespoke behaviour goes in
    `activate` / `complete` / `finalize_completion`.
  - `engine-core/src/engine/boundary.rs` only if the element is boundary-like.
- Tests: parser test in `bpmn.rs` (inline `#[cfg(test)]`), execution test in
  `engine/tests.rs`. Update `engine-core/README.md`'s supported-subset list.

- Add the element to the `element-kinds` table in
  `docs/camunda-compatibility.md`; `engine-core/tests/compatibility_doc.rs`
  fails if the table drifts from `ElementKind`.

**2. `engine-wasm` — thin pass-through (silent):**

- `engine-core/src/ffi.rs` and `engine-wasm/src/lib.rs` enumerate no element
  types (JSON snapshots), so no code change. The compiled wasm package
  `engine-wasm/pkg/` is a **gitignored build output — never commit it** (#668).
  Build it locally with `make console-wasm` (needs wasm-pack: `make
  install-wasm-pack`). CI builds it from the PR's own source
  (`.github/actions/engine-wasm-pkg`, shared with the jobs that need it as the
  `engine-wasm-pkg` artifact) and fails if anything under it is tracked. The
  published `@nanobpm/engine-wasm` is built from the tag at release. The Bojtos framework packages that consume
  it (`@nanobpm/bojtos-kit` / `-react`) live in the separate `nanobpm/bojtos`
  repo and are element-type-agnostic, so they need no change here.
- "Thin pass-through" applies to the `pkg/` **artifact**, not to
  `engine-wasm/src/`. If the element also adds an engine-core `Command` or
  `ReadQuery` variant, you must add its arm to `engine-wasm/src/surface_parity.rs`
  in the same PR (see *The wasm32 surface-parity gate* below).

**3. `console` — only if the element needs modeller/palette support:**

- `console/src/components/BpmnModeler.tsx` / `console/src/lib/urbanComponents.ts`
  (element templates). Standard BPMN elements that `bpmn-js` already knows need
  no change; only bespoke `nano:` shapes do.

**Verify end-to-end** by deploying a model using the new element through the
freshly-built wasm (a Node probe against `@nanobpm/engine-wasm`'s `TestEngine`:
`engine.deploy(xml)` → `engine.createInstance(...)`), not just the Rust unit
tests — that is the surface the console (and Bojtos) actually consume.

## Adding or Changing an Event (event-frame replay-compatibility)

The `Event` enum (`engine-core/src/event.rs`) is a **persisted, replayed on-disk
shape**, not just an in-memory type. Migration-by-replay (#1071) rebuilds the
engine by replaying an old journal under the current binary, so every historical
record must still deserialize under new code — the property that broke in
incident #1065. The serde derives are feature-gated (`cfg_attr(feature =
"serde", …)`); **everything replay-related is built/tested with `--features
serde`** (the `engine-core (clippy + test)` CI job passes it — do not add a
second serde job). Two rules, enforced by the #1069 CI drift guard
(`engine-core/tests/golden_serde_drift.rs`), keep the frame replay-safe:

- **Additive change → safe, NO version bump.** Adding a field to an existing
  variant is forward-compatible **only if it carries `#[serde(default)]`** (an
  older record without the field then decodes with `None`/`0`). Adding a
  brand-new variant is likewise additive (old journals never contain it). After
  an additive change, refresh the golden corpus and commit the diff:
  `UPDATE_GOLDEN=1 cargo test --features serde --test golden_serde_drift`.
- **Breaking change → REQUIRES a version bump + migrator handling.** Renaming or
  removing a variant, retagging, changing a field's type, or reordering in a way
  that changes the serialized form is **not** rescued by serde defaults. It
  requires bumping `SNAPSHOT_FORMAT_VERSION` (`engine-core/src/engine/memory.rs`,
  #1068) — which the snapshot loader surfaces as a typed `SnapshotLoadError`:
  `FormatMismatch` when the on-disk snapshot is *newer* than this build supports
  (`check_format_version`), or `Corrupt` when an *older* snapshot no longer
  deserializes under the bumped format. `recover`/`recover_multi` trigger
  migration on **any** `SnapshotLoadError`, so both cases route to the replay
  path. You do **not** hand-write a per-version migration ladder:
  #1071's replay-migrator (`recover`/`recover_multi` in
  `server/crates/nano-server-storage/src/seglog.rs`) transparently rebuilds the
  engine by REPLAYING the event journal — the compacted prefix is kept in a
  bounded rolling **cold archive** (`compact`/`compact_multi` now archive it
  instead of hard-deleting) plus the surviving hot tail — under the new code and
  rewrites a fresh new-format snapshot. It falls back to fail-closed (#1066) only
  when replay genuinely cannot reconstruct the full `[0, total_events)` history (a
  pruned gap, or an unreadable `UnknownVariant` frame) — never a silent rewind
  (#1065). This means a breaking snapshot change is safe **iff** the event frame
  itself still replays under the new build; a breaking EVENT-frame change must
  follow the reject-don't-drop rule below. The #1069 drift guard fails CI until
  you make the version decision explicitly.

A **removed/renamed** variant also means an old journal may carry a variant this
build no longer knows. Replay must **reject it explicitly**, never drop it
silently (a silent skip is exactly the #1065 class): read journal records through
`nanobpmn_engine_core::decode_event_json`, which classifies an unrecognized
externally-tagged variant as the typed `EventDecodeError::UnknownVariant`
(operator-actionable, downcastable from the `io::Error` the storage reader
returns, routed to fail-closed #1066 / the migrator #1071). Regression coverage:
`engine-core/tests/golden_replay.rs` (decoder + whole-journal replay parity) and
the `read_segment_events*` rejection tests in
`server/crates/nano-server-storage/src/seglog.rs`.

## Claim Your Task Before You Start

Work here runs in **parallel worktrees across several agents** — an epic routinely
fans a dozen slices out at once. Your worktree is invisible to everyone else, so
the issue (or PR) is the only shared bus, and a claim signal on it is the only
thing preventing two agents from silently building the same slice and colliding
in the same files. Post the signal *before* writing code, not when you open the
PR — by then the duplicate work already happened.

- **Check first.** Before starting any planned task, look for an existing issue
  or PR covering it. If one is **already claimed** — a claim comment, an
  assignee, or an open PR — do **not** start. Stop and flag it to the user with a
  link. Never work a task in parallel with an untracked, unclaimed, or
  already-claimed item.
- **Then check the code, not just the issue.** An unclaimed issue does not mean
  unfinished work: at this velocity a slice can land while its issue stays open,
  and it is worse for a **cross-repo** slice, where the diff lands somewhere the
  issue does not live. So before claiming, confirm the work is actually absent —
  `git fetch` and look for the file, the field, the flag; check the other repo's
  `main`; check remote branches. Two of these have already been claimed after they
  were done. Claiming a finished task wastes an agent and, worse, tells everyone
  else the task is being handled when it needs nothing.
- **Nothing tracked yet → create it, then claim it.** Open the issue before
  writing any code, so the work is visible at the velocity this repo moves at.
- **Claim it by commenting your worktree name.** The comment is the canonical
  signal, because an agent is not always a repo collaborator and therefore cannot
  always assign or label. Lead with the marker word so claims are greppable
  (`gh issue view <n> --comments | grep Claimed`):

  ```
  Claimed — worktree `guided-journeys-contract`, branch `feat/guided-journeys-contract`.
  ```

  Name the worktree exactly as it appears in `git worktree list` (ours live in
  `~/workspace/nanobpmn-worktrees/<name>`) so a human can find the work in
  progress on disk. Add the PR link to the same thread once you open one, and
  assign yourself **if you have the permissions** — that reinforces the comment,
  it does not replace it. (There is deliberately no `in progress` label to
  maintain: one signal, in one place, cannot drift out of sync with itself.)
- **Release what you drop.** If you abandon or hand off a task, say so in the
  same thread (`Released — worktree <name>, <reason>`). A claim that outlives the
  work is worse than no claim: it deadlocks the slice behind an agent that is
  gone.
- **Reclaiming a stale claim.** A claim is stale when its worktree is absent from
  `git worktree list` **and** its branch has no unmerged commits. Say that in a
  comment, with what you checked, then claim it yourself. Never silently
  double-claim — if the evidence is ambiguous, ask the user rather than risk two
  agents in one file.
- **Cross-repo slices claim in the hub.** Work that lands in `nanobpm/nano-ide`,
  `jwulf/c8ctl-plugin-nano` or a demo app is still claimed on its
  `nanobpm/nano-bpm` issue, and the resulting PRs link back to it — one place
  to look, whatever repo the diff ends up in.

## Creating a Worktree: `scripts/new-worktree.sh`

Create agent worktrees with the script, not a bare `git worktree add`:

```
scripts/new-worktree.sh <name> [<branch>] [<base, default origin/main>]
```

It puts the worktree in `~/workspace/nanobpmn-worktrees/<name>`, runs the code
generation the build needs (`generated/`, `generated-console/`, `stub_impls.rs`,
the response contract), stubs `console/dist` and `console/dist-observe` as CI does, and seeds
`server/target/debug` with a copy-on-write clone of the main checkout's, so
crates.io dependencies arrive already compiled and only our path crates build.

What it saves is **CPU**, not wall time or disk. A first `cargo test --workspace
--no-run` costs ~280 CPU-seconds, setup included, against ~400 for a plain
worktree: about 30% less, which is what matters when a dozen agents build at
once and compete for cores. Wall time on an idle machine is about the same
(~2.3 min); the clone adds ~20s to setup and the build saves about as much. Disk
is barely smaller either: the clone itself is free, but our own crates' output,
mostly their ~4.5 GB incremental cache, is written fresh in every worktree.

The seed is only as warm as the main checkout. After pulling `main`, run
`make server-test-build` in it so new worktrees inherit current dependencies. Never copy `generated/` between worktrees: copied files get
fresh mtimes, so Make would skip regenerating them on a branch whose spec differs.

## Building from a fresh clone (agent workspaces)

`scripts/new-worktree.sh` (above) does all of this for you. Agent workers that
clone fresh do not, and hit these traps:

- **Fresh-clone quick reference.** `make fmt` / `make fmt-check` need no setup
  (they stub codegen themselves). For anything that *compiles* `server/`
  (tests, `cargo check`, clippy) or `engine-wasm` tests, the normal first step
  is `make bootstrap`: `make generate` (Java and uv are installed on every
  worker host and it runs in the agent sandbox) plus a placeholder
  `console/dist` when the frontend is unbuilt. Do not improvise around it. The
  fast path for a single non-generated server crate is
  `scripts/with-codegen-stubs.sh` (see *Checking a server crate in a fresh
  clone* below). `read-model` tests need `--all-features`
  (`cd read-model && cargo test --all-features`).

- **`scripts/*.test.mjs` needs `cd scripts && npm ci` first.** The scripts
  tests (`node --test scripts/*.test.mjs`) and `scripts/intermittent-tests.mjs`
  parse Playwright configs with `@typescript/typescript6` from
  `scripts/node_modules`. Without the install they fail with
  `scripts/ dependencies are missing: run \`cd scripts && npm ci\`` (#3248).
- **There is no workspace root.** `engine-core`, `read-model` and
  `engine-wasm` are each their own workspace (own `Cargo.lock`), and `server/` is
  a separate workspace (ADR 0064). Run cargo from the crate directory
  (`cd engine-core && cargo test`), not the repo root, or use the `make`
  targets.
- **`server/` needs codegen first.** Its manifest has path deps on the
  gitignored `generated/` and `generated-console/` crates, produced by
  `make generate` (needs Java + uv). Until then every `server/` build fails with
  `failed to read …/generated-console/Cargo.toml`: that means "run codegen", not
  a broken dependency. `make generate` also writes `server/src/stub_impls.rs`;
  never hand-edit it. The delegation source of truth is the `OVERRIDES` table in
  `scripts/gen-stub-server.py`.
- **`--features serde` is `engine-core`-only.** Without it, the golden drift
  guard and the serde-gated tests compile to nothing and silently pass.
  `nano-server-storage` has no `serde` feature (it enables serde on
  `engine-core` as a dependency), so passing the flag there is an error.
- **The `console` feature needs `console/dist`.** It is a gitignored, CI-built
  frontend embedded via `rust_embed`. Without it, any build that pulls the
  `console` feature aborts with
  ``no associated function `get` found for struct `Assets` `` — a missing
  artifact, not a code error. Build the frontend
  (`cd console && npm install && npm run build`) or, when you only need
  check/clippy/test builds to compile, use the documented placeholder: `make
  bootstrap` (or `make stubs`) writes both `console/dist` and
  `console/dist-observe` placeholders when missing, and
  `scripts/with-codegen-stubs.sh` creates one for the duration of its command
  and removes it afterwards. A binary built against the placeholder serves a
  placeholder page instead of the console.

- **PTY tests skip in sandboxes.** `nano-server-console` tests that need a
  pseudo-terminal print `SKIPPED: cannot open a PTY …` and pass where the
  sandbox denies one (#4576); with `CI` set they fail instead. Tests must not
  read the real `$HOME` either: point it at a temp dir.

### Checking a server crate in a fresh clone

To `cargo check` / `test` / `clippy` one `server/` member without running
`make generate`, run it through the wrapper (from the repo root):

```bash
scripts/with-codegen-stubs.sh cargo check --manifest-path server/Cargo.toml -p nano-server-net
```

It creates the missing parse-only codegen stubs (never clobbering real files)
and a placeholder `console/dist`, runs the command, then removes exactly what
it created and, if a generated crate was a stub, restores `server/Cargo.lock`. The command's
exit code is kept, and `git status` stays clean. Never hand-run
`fmt-stub-codegen.sh` for a build or add a temporary `[workspace]` table to a
member crate: both leave a dirty lockfile behind.

The stubs are empty, so crates that depend on generated code cannot
type-check against them. The wrapper refuses such a `-p` target with an error
naming `make generate`. The list is derived from `cargo metadata`; print it
with `scripts/with-codegen-stubs.sh --list-generated-dependents`. Today it is
the `nanobpm-gateway-rest-server` binary crate (`server/` itself),
`nanobpmn-search` and `nanobpmn-agent-command`. For those, run
`make bootstrap` first. CI guard: `scripts/with-codegen-stubs.test.mjs`.

### Host footguns

- **The scripts need bash >= 4.4** (`scripts/lib-require-bash.sh` enforces it). macOS ships bash 3.2 in `/bin`: `brew install bash` and put its bin directory ahead of `/bin` in PATH.
- **Quota-capped `/tmp`.** On hosts where `/tmp` is a small tmpfs, builds fail
  with `Disk quota exceeded (os error 122)` / `EDQUOT` /
  `Unknown system error -122`. Point `CARGO_TARGET_DIR` at a directory under
  `$HOME`, and export `TMPDIR`/`TMP`/`TEMP` (plus
  `MAVEN_OPTS=-Djava.io.tmpdir=…`) there too, for vitest and maven.
- **A disk-full build leaves corrupted artifacts**, for example a bogus E0277 or
  "multiple versions of crate `serde_core`". Delete the target dir and rebuild.
- **A checkout path containing a space** (macOS agent workspaces under
  `~/Library/Application Support/…`) is supported (#1716). The guards are
  `scripts/spaced-path-guard.sh` and `scripts/server-test-build.test.mjs`, run in
  CI. Invoke make as `make -C <dir>` or
  `cd <dir> && make`, not `make -f <spaced path>/Makefile`.
  `tikv-jemalloc-sys`'s configure still can't take a spaced target dir, so the
  Makefile and `scripts/new-worktree.sh` redirect `CARGO_TARGET_DIR` to a
  space-free path. Scripts that need build artifacts must resolve the
  *effective* target dir through `scripts/lib-cargo-target-dir.sh` (or its
  `.mjs` twin), never a hard-coded `<crate>/target`. In the Makefile, name the
  files in targets and prerequisites relative to the checkout
  (`generated/Cargo.toml`), never through `$(PROJECT_ROOT)`: GNU make splits an
  absolute path at the space.

## The wasm32 surface-parity gate: every new `Command`/`ReadQuery` needs an arm

`engine-wasm/src/surface_parity.rs` holds two exhaustive matches with no
catch-all arm: `classify(&Command)` and `classify_read(&ReadQuery)`. They exist
to fail the wasm32 type-check (E0004) the moment a new engine capability lands,
whether or not a new BPMN element is involved.

- **Add the arm in the same PR that adds the variant**, with a deliberate
  `Surfaced` / `NotSurfaced` decision (`Surfaced` if it should be reachable
  through the wasm `TestEngine` / read-model surface). A missing arm turns the
  required `engine-wasm-ffi (dist + verify)` check red on your PR and on every
  later PR on the branch.
- This edits `engine-wasm/src/` **source**, which is allowed. Do not commit the
  `engine-wasm/pkg/` artifact (#668).
- **Verify before opening the PR:**
  `cargo check --manifest-path engine-wasm/Cargo.toml --target wasm32-unknown-unknown`
  (the package is `nanobpmn-engine-wasm` and there is no root workspace). `classify` and
  `classify_read` are separate functions, so parallel write-side and read-side
  slices don't collide.

## Wire-faithful OpenAPI schemas: discriminated `oneOf` wire values

The rust-axum OpenAPI generator, left alone, serializes a `oneOf` discriminator
as the schema **struct name** (e.g. `"JobWaitStateDetails"`), not the `mapping`
key (e.g. `"JOB"`). `scripts/postprocess-generated.py` repairs this during
generation (`fix_discriminator_mapping_values` rewrites each member's tag helper
to its mapping key, failing closed on ambiguity), so a mapped `oneOf` is fine.
Whenever a tag must match a fixed Camunda/spec spelling, add a contract test
that round-trips the exact wire spelling, so a generator change that defeats the
repair is caught. A flat object with an explicit enum tag field remains a
simpler alternative when the repair does not apply (e.g. no `mapping`).

The Camunda `c8-orchestration-cluster-e2e-test-suite` Playwright specs (the v2
API parity harness) run against a live cluster and are **not** vendored here.
Don't hunt for them or block on them. Verify v2 REST endpoints with the Rust
`rest_*` tests instead.

## Fan-out epics: pre-land shared surfaces, don't collide on them

Parallel slices that append to the same hunks produce a textual conflict for
every PR after the first. The usual shared surfaces are `ServerImpl` fields and
their init (`server/src/main.rs`), the `OVERRIDES` table in
`scripts/gen-stub-server.py`, helpers in `server/crates/nano-search/src/query.rs`, and the manifest
and publish of a shared npm package.

- **Land the shared surface first, in a dedicated wave-0 scaffold task** (no
  feature work), and make every slice that touches it `dependsOn` the scaffold.
  The scaffold pre-declares one region per slice (e.g. `# --- BEGIN/END
  issue-N ---` blocks in `OVERRIDES`, one per-feature sub-struct on
  `ServerImpl`), so each slice edits only its own region. Don't fold the
  scaffold into a feature slice: that serialises everything behind the heaviest
  slice. Reference: epic #903.
- **Placeholder state must compile under `warnings = "deny"`.** Annotate
  scaffolded fields that no slice reads yet with `#[allow(dead_code)]`.
- **`server/crates/nano-search/src/query.rs`: append, don't interleave.** Add new matchers after
  the existing ones (before `pub struct SortKey`).
- **A shared published package has one owner per wave.** One slice bumps the
  version, extends the `exports` map and publishes; siblings `dependsOn` it and
  bump to the *next* version. Never schedule two manifest-editing slices in the
  same wave: they conflict textually and race the publish.
- **Add to an existing package as a subpath export, not a new package**, unless
  the new artifact has distinct consumers or a distinct release cadence. Name
  the target package and subpath in the slice prompt; a prompt that says only
  "a published module" lets the agent invent a new package (epic #1005).

## Merging PRs

**One exception: Dependabot.** A Dependabot PR is queued automatically by
`.github/workflows/dependabot-auto-queue.yml` once CI completes with every
required check green and nothing failing or pending: it posts `@mergifyio queue`
(once per head SHA). After a Dependabot rebase or recreate, the same workflow
closes and reopens the PR so CI runs on the new head (a secret-free
`.github/workflows/dependabot-push.yml` records the push, since Dependabot-actor
`pull_request_target` runs get no secrets). It still goes through the
queue and the required gates. A red Dependabot PR stays open for triage: fix it
on its branch, or close it and add an `ignore` to `.github/dependabot.yml` if the
bump is not wanted. Mergify `pull_request_rules` are sunset and never fire, so
`.mergify.yml` must not contain them; `scripts/merge-gates.test.mjs`
guards this and the workflow's triggers and conditions.

**Closed PRs release their runners (#3146).** CI and Publish c8ctl binaries give
each `pull_request` run its own concurrency group (#2768), so closing a PR does
not cancel its runs. `.github/workflows/cancel-closed-pr-runs.yml` does: on
`pull_request: closed` (and on deletion of a `mergify/merge-queue/*` branch) it
cancels every queued or in-progress CI / Publish c8ctl binaries run of that PR or
branch, so an evicted Mergify batch draft no longer holds the macOS runners. The
selection (`scripts/cancel-closed-pr-runs.mjs`, tested by its `.test.mjs`) never
touches the default branch or a run linked to another PR; the job has
`actions: write` only and runs the default branch's script, never PR code.
Publish c8ctl binaries also skips Mergify batch drafts outright: the PR already
ran that non-required dry run.

This repository does **not** auto-merge pull requests. Opening a PR is *not* the
same as committing to `main` — a PR sits open until a human or agent deliberately
merges it:

<!-- Machine-readable merge protocol (consumed by any merge-driving agent —
     jwulf/urban-pr-review#43). This block is the single, AUTHORITATIVE source of truth
     automation reads to land a PR here; the prose below is a human-readable gloss that
     may lag and never overrides this block. Update this block first, then the prose. -->
```merge-protocol
{
  "autoMerge": false,
  "freshHeadRun": "ready-or-reopen",
  "waitForChecks": true,
  "land": { "method": "mergify-queue", "comment": "@mergifyio queue" },
  "requiredChecks": [
    { "name": "rustfmt (pinned nightly)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "engine-core (clippy + test)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "engine-wasm-ffi (dist + verify)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "engine-wasm (read-model wasm32 type-check)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "engine-testkit (build + test)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "server (clippy + test)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "nano-bernd (build + test)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "io.github.jwulf:nano-bernd (JVM, Chicory)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "console-ts (server TS typecheck + test)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "console (typecheck + test)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "console (journey e2e)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "formal (tlc)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "parity-coverage (nano llvm-cov)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "determinism (seed/profile/platform/previous-release)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "site (pages build)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "spec-app (Urban App manifest)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "merge-gates (CI job classification)", "acceptedConclusions": ["success", "skipped"] },
    { "name": "intermittent-tests (age gate)", "acceptedConclusions": ["success", "skipped"] }
  ],
  "optionalChecks": [
    { "name": "detect changes", "reason": "Path-filter plumbing; every required job needs it, so its failure already fails them." },
    { "name": "workflow guards (merge gates + CI tiers)", "reason": "Needed by the required 'merge-gates (CI job classification)', which fails when it fails." },
    { "name": "merge-gates (draft, quick checks only)", "reason": "The name 'merge-gates (CI job classification)' takes on an ordinary draft, so that the required name stays missing until a full run (#4660)." },
    { "name": "upgrade-harness", "reason": "Runs on merge batches and PRs labelled ci:upgrade-harness; needed by the required 'merge-gates (CI job classification)', which fails when it fails, so it blocks a batch without its absence blocking an ordinary PR (#4660)." },
    { "name": "determinism cell (${{ matrix.os }}, ${{ matrix.profile }})", "reason": "Matrix leg aggregated by the required 'determinism (seed/profile/platform/previous-release)' (always(), fails on a failed leg)." },
    { "name": "server (clippy)", "reason": "Member of the required aggregate 'server (clippy + test)'." },
    { "name": "server (build test archive)", "reason": "Member of the required aggregate 'server (clippy + test)'." },
    { "name": "server (test ${{ matrix.shard }}/${{ strategy.job-total }})", "reason": "Matrix leg (test shard, #4882); member of the required aggregate 'server (clippy + test)'." },
    { "name": "server (console login TLS e2e)", "reason": "Member of the required aggregate 'server (clippy + test)'." },
    { "name": "server (security e2e)", "reason": "Member of the required aggregate 'server (clippy + test)'." },
    { "name": "read-model (test)", "reason": "Member of the required aggregate 'server (clippy + test)'." },
    { "name": "rust-worker (clippy + test)", "reason": "Member of the required aggregate 'server (clippy + test)'." },
    { "name": "server (windows data-worker runtime test)", "reason": "Native Windows runtime test (#2611); needed by the required 'merge-gates (CI job classification)', which fails when it fails (#5021)." },
    { "name": "kani (compile harness crates)", "reason": "Compiles the Kani harness crates without proving them (#5279); needed by the required 'merge-gates (CI job classification)', which fails when it fails (#5021)." },
    { "name": "@nanobpm/ai-assert (build + test)", "reason": "Cannot be required by name: Mergify reads a leading @ as an app-qualified check (#1138). It is needed by the required 'merge-gates (CI job classification)', which fails when it fails (#5021)." },
    { "name": "schemas (nanobpm.io publish build)", "reason": "Needed by the required 'merge-gates (CI job classification)', which fails when it fails (#5021)." },
    { "name": "nano-coder docs (live fetch)", "reason": "Fetches the docs of nano-coder's latest release, so a network failure must not block a merge (#5021); pages.yml fails the deploy on the same error." },
    { "name": "website snippet (typecheck)", "reason": "Needed by the required 'merge-gates (CI job classification)', which fails when it fails (#5021)." },
    { "name": "dap-adapter (typecheck + test)", "reason": "Change-gated to the DAP adapter; needed by the required 'merge-gates (CI job classification)', which fails when it fails (#5021)." },
    { "name": "parity-runtime (two-backend)", "reason": "Deliberately optional: its live Camunda 8 differential depends on an external runtime, so a skip or missing runtime must never block a sibling PR." },
    { "workflow": "ai-agent-connector-nightly.yml", "name": "ai-agent-connector (connector runtime + stub model, 3-node raft)", "reason": "Path-gated PR smoke of a nightly harness that pulls the pinned external connector runtime; not a merge gate (#3388)." },
    { "workflow": "cancel-closed-pr-runs.yml", "name": "cancel the closed PR's runs", "reason": "Runs on pull_request: closed only, after the merge decision; housekeeping, not a gate." },
    { "workflow": "dependabot-push.yml", "name": "record Dependabot push", "reason": "Dependabot bookkeeping on synchronize; records state for the auto-queue, validates nothing." },
    { "workflow": "dependency-audit.yml", "name": "cargo deny (${{ matrix.workspace }})", "reason": "Advisory-database audit: a new upstream advisory fails it regardless of the PR, so gating would block unrelated PRs." },
    { "workflow": "dependency-audit.yml", "name": "npm audit (${{ matrix.package }})", "reason": "Advisory-database audit: a new upstream advisory fails it regardless of the PR, so gating would block unrelated PRs." },
    { "workflow": "kani-nightly.yml", "name": "kani (list harnesses)", "reason": "Path-gated PR smoke of a nightly/daily lane; Kani runs nightly and does not gate merges (AGENTS.md Write Provable Code)." },
    { "workflow": "kani-nightly.yml", "name": "kani (${{ matrix.harness }})", "reason": "Path-gated PR smoke of a nightly/daily lane; Kani runs nightly and does not gate merges (AGENTS.md Write Provable Code)." },
    { "workflow": "kani-nightly.yml", "name": "kani (report failures)", "reason": "Path-gated PR smoke of a nightly/daily lane; aggregate of the non-gating Kani legs." },
    { "workflow": "parity-camunda-daily.yml", "name": "parity-runtime (nano vs live Camunda 8)", "reason": "Runs on merge batches and PRs labelled ci:parity-camunda, else skipped (#4660); depends on a live Camunda 8 runtime, so it must never block a sibling PR." },
    { "workflow": "parity-camunda-daily.yml", "name": "parity-coverage (zeebe JaCoCo)", "reason": "Runs on merge batches and PRs labelled ci:parity-camunda, else skipped (#4660); the Zeebe half of the coverage ratchet needs the live runtime; the nano half is the required 'parity-coverage (nano llvm-cov)'." },
    { "workflow": "parity-exhaustive-nightly.yml", "name": "parity (bounded-exhaustive, TLC + nano + live Camunda 8)", "reason": "Path-gated PR smoke of a nightly/daily lane; depends on a live Camunda 8 runtime." },
    { "workflow": "parity-fuzz-nightly.yml", "name": "parity (differential fuzz, PR smoke)", "reason": "Path-gated PR smoke of a nightly/daily lane; runs only when its own workflow or the fuzzer changes." },
    { "workflow": "parity-fuzz-nightly.yml", "name": "parity (differential fuzz, nano + live Camunda 8)", "reason": "Never runs on pull_request (if: event != pull_request); depends on a live Camunda 8 runtime." },
    { "workflow": "parity-identity-daily.yml", "name": "parity-identity (harness unit tests)", "reason": "Path-gated PR smoke of a nightly/daily lane; runs only when the identity harness changes." },
    { "workflow": "parity-identity-daily.yml", "name": "parity-identity (nano vs live Camunda)", "reason": "Never runs on pull_request (if: event != pull_request); depends on a live Camunda runtime." },
    { "workflow": "parity-mutation-nightly.yml", "name": "spec guard mutants (TokenFlow + ZeebeTokenFlow)", "reason": "Path-gated PR smoke of a nightly/daily lane; mutation testing is too slow to gate every PR." },
    { "workflow": "parity-mutation-nightly.yml", "name": "engine guard mutants (join / gateway / teardown vs parity corpus, shard ${{ matrix.shard }}/${{ strategy.job-total }})", "reason": "Path-gated PR smoke of a nightly/daily lane; mutation testing is too slow to gate every PR." },
    { "workflow": "parity-mutation-nightly.yml", "name": "alert on a failed scheduled run", "reason": "Never runs on pull_request (if: event == schedule); opens, updates or closes the tracking issue of the nightly lane." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "Generate REST layer + build console", "reason": "Release-pipeline PR dry run (AGENTS.md: the non-required dry run); skipped on Mergify batch drafts." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "Darwin dry run needed?", "reason": "Release-pipeline PR dry run plumbing; decides whether the darwin dry run is needed." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "Build ${{ matrix.asset }}", "reason": "Release-pipeline PR dry run; skipped on Mergify batch drafts, so it could never satisfy a required check there." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "Build darwin (PR dry run)", "reason": "Release-pipeline PR dry run on scarce macOS runners; conditional on the darwin gate." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "Prune expired determinism allowlist entries", "reason": "Tag-only release job (if: ref_type == tag); never runs on a PR." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "security-gate", "reason": "Tag-only release job (if: ref_type == tag); never runs on a PR." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "Release build legs all succeeded", "reason": "Tag-only release job (if: always() && ref_type == tag); never runs on a PR." },
    { "workflow": "publish-c8ctl-binaries.yml", "name": "Upload binaries + trigger plugin release", "reason": "Tag-only release job (if: ref_type == tag); never runs on a PR." },
    { "workflow": "raft-windows.yml", "name": "nano-server-raft snapshot durability (native Windows)", "reason": "Path-gated native NTFS evidence for the snapshot install path (#4059), the promotion directory swap (#4828), the crash-point exit status (#4891), the harness's report of a reaped child's crash (#4973) and the layout group's store (#4840), and for the command admission races (#4781); skipped on drafts, so it could never satisfy a required check on a Mergify batch." },
    { "workflow": "raft-windows.yml", "name": "REST codegen for the native Windows history tests", "reason": "Plumbing of 'split history files (native Windows)', which needs it." },
    { "workflow": "raft-windows.yml", "name": "split history files (native Windows)", "reason": "Path-gated native NTFS evidence for the read model's history files (#4593, #4873); skipped on drafts, so it could never satisfy a required check on a Mergify batch." },
    { "workflow": "security-gate-check.yml", "name": "resolve", "reason": "Path-gated self-test of the release security gate; runs only when the gate itself changes." },
    { "workflow": "security-gate-check.yml", "name": "security-gate", "reason": "Path-gated self-test of the release security gate; runs only when the gate itself changes." },
    { "workflow": "zeebe-conformance-nightly.yml", "name": "warm", "reason": "Path-gated PR smoke of a nightly/daily lane; cache warm-up plumbing for the conformance leg." },
    { "workflow": "zeebe-conformance-nightly.yml", "name": "zeebe-conformance (pinned Zeebe traces vs ZeebeTokenFlow.tla)", "reason": "Path-gated PR smoke of a nightly/daily lane; needs captured Zeebe traces; the required 'formal (tlc)' gates the TLA+ model." },
    { "workflow": "zeebe-fuzz-nightly.yml", "name": "warm", "reason": "Path-gated PR smoke of a nightly/daily lane; cache warm-up plumbing for the fuzz leg." },
    { "workflow": "zeebe-fuzz-nightly.yml", "name": "zeebe-fuzz (nano vs pinned Zeebe, rotating seeds)", "reason": "Path-gated PR smoke of a nightly/daily lane; rotating seeds by design, so it is a discovery lane, not a deterministic gate." }
  ],
  "checksSemantics": "Every entry in requiredChecks gates the merge and must reach one of its acceptedConclusions. Sixteen of the eighteen checks are change-gated in ci.yml ('spec-app (Urban App manifest)', required since #3307 after Dependabot's #3291 merged it red, has its own `specapp` filter); 'merge-gates (CI job classification)' is the last job of every full CI run and never skips: it fails when any job it needs failed or was cancelled: every other required job, the workflow guards (#3307), the upgrade harness, and the jobs that block only through it (#5021; their optionalChecks reasons say so). An ordinary draft's run (quick checks only, #4660) posts it under another name, so on that head this check is MISSING, which means pending, not passed: the 'skipped' results of a draft run never allow a merge, and marking the PR ready starts the full run that posts it; 'intermittent-tests (age gate)' (#2531) is never change-gated (it runs on every PR and merge-queue run and is skipped only on push to main), and reports every open `intermittent-test` issue older than 3 days unless the PR closes it; it is report-only (passes) unless the repo variable INTERMITTENT_GATE_ENFORCE is `true`, when it fails on them: 'site (pages build)' runs the same `.github/actions/site-build` that pages.yml deploys (without the live nano-coder docs fetch, #5021), gated by the `site` filter (pages.yml's `push.paths` plus ci.yml; merge-gates.test.mjs guards that the lists agree, #2592), the eight code checks share the `code` filter (`*code_gate`) — 'engine-wasm (read-model wasm32 type-check)' among them, required since #3086 after a read-model search-parity regression (#2932, #3026) merged through it and turned main red —, 'determinism (seed/profile/platform/previous-release)' runs on the same `code` gate but with `always()` so a failed `determinism-cell` matrix leg FAILS it rather than skipping it (ADR 0066 slice 6, #1665), 'console-ts (server TS typecheck + test)' runs on the `code` OR `console` filter (the embedded TS lives under `server/crates/nano-server-console/src/`, but its `typescript`/`@types/node` resolve from `console/node_modules`), 'parity-coverage (nano llvm-cov)' (the nano half of the parity-corpus coverage ratchet, #1247; required since #1977 after #1944 merged it red) has its own `paritycoverage` filter (`formal/parity/coverage/**`, the parity corpora, `engine-core/**`, `rust-toolchain.toml`, `.github/workflows/ci.yml`) and runs unconditionally only on push, workflow_dispatch and GitHub-native `merge_group` events (unused here) — Mergify batches validate via `pull_request` runs, so they stay change-gated by that filter like every PR, 'formal (tlc)' has its own `formal` filter (`formal/**`, `engine-core/src/**`, `engine-core/tests/**` — tests cited as Zeebe-parity evidence — `engine-core/examples/**` — the FEEL differential-fuzz harness the Lean layer diffs against — `engine-core/Cargo.toml` — a dependency or feature change there can alter compiled FEEL behaviour without touching `src/**`, so it must trigger the differential gate too — `engine-core/Cargo.lock` — a resolved-dependency version bump can alter compiled FEEL behaviour the differential-fuzz gate diffs without touching `Cargo.toml` — `rust-toolchain.toml` — the pinned Rust toolchain compiles that harness — and `.github/workflows/ci.yml`), and both console jobs ('console (typecheck + test)' and 'console (journey e2e)') are gated by the `console` filter (inputs `console/**`, `process-explorer/**` — the shared Process Explorer package the console builds from source —, `spec-console/**`, `spec-app/**`, `spec/**` — the console's generated Camunda REST subset client derives from it —, `.github/workflows/ci.yml`, `AGENTS.md`, and `.mergify.yml`; the typecheck job additionally runs on the `docs` filter for its bundled-docs guard), so each is SKIPPED for PRs (and merge_group batches) that don't touch its inputs (e.g. a Rust-only PR skips both console jobs; a console-only PR skips every code check) and RUNS when they do. A skipped check never reports success, so each accepts 'skipped' too (required-when-run, skip-tolerant). Without this, a merge orchestrator that treats a skipped required check as unsatisfied blocks console-only PRs that GitHub itself reports as CLEAN. 'console (typecheck + test)' is required because it is the only gate on the console `tsc -p tsconfig.test.json` type surface and the `src/gen` / `src/gen-c8` client-drift guard; leaving it non-required let a foundation slice that added a REQUIRED field to a console generated type (without updating the e2e fixture defaults in console/e2e/fixtures.ts) land on main red, forcing each following slice to repair the prior slice's break (epic #1119).",
  "doc": "AGENTS.md#merging-prs"
}
```

Required check names must not start with `@`: Mergify interprets
`@scope/name` as a GitHub App-qualified check, not an npm package name.
`scripts/merge-gates.test.mjs` guards required job names and Mergify's
success-or-skipped conditions against the canonical protocol above. It also
fails when a job of **any** workflow triggered by `pull_request` /
`pull_request_target` is in neither `requiredChecks` nor `optionalChecks` (each
optional entry states why; `workflow` names its file and defaults to `ci.yml`),
so a new or renamed job cannot silently stay non-required (#3086, #3307).
`scripts/ci-tiers.test.mjs` fails when a `ci.yml` job can fail without failing
`merge-gates` and is not in its `NON_BLOCKING` list (#5021). The classification test
runs in the `workflow guards (merge gates + CI tiers)` job, which has no path
filter, so it cannot skip on the PR that needs it, and the required
`merge-gates (CI job classification)` job fails when it fails.

When required checks change, synchronize **live GitHub branch protection** too.
From the repository root, with `scripts/` dependencies installed (`cd scripts && npm ci`) and an admin-capable
`gh` login, derive the update from this protocol rather than hand-copying names:

```bash
gh api repos/nanobpm/nano-bpm/branches/main/protection/required_status_checks > /tmp/nano-checks-before.json
node scripts/merge-gates.mjs --protection-update /tmp/nano-checks-before.json > /tmp/nano-checks-update.json
gh api --method PATCH repos/nanobpm/nano-bpm/branches/main/protection/required_status_checks --input /tmp/nano-checks-update.json
gh api repos/nanobpm/nano-bpm/branches/main/protection/required_status_checks > /tmp/nano-checks-after.json
node scripts/merge-gates.mjs --check-protection /tmp/nano-checks-after.json
```

The update preserves `strict` and pins every required check to GitHub Actions.
For a rename, wait for the replacement job to pass on the migration PR's fresh
head before atomically switching the required context; never remove a gate
without its replacement. Other open PRs must incorporate the renamed workflow
and produce fresh head CI before merging. Reading/updating branch protection
requires admin permission, so this live check is an explicit admin operation,
not a check run with the read-only CI token.

- Merge is a manual act. **Open the PR as a draft** (`gh pr create --draft`),
  converge Copilot review, then **mark it ready at convergence** (`gh pr ready
  <n>`). Follow-up pushes do not run CI. Once the full run is green (and review
  threads are resolved), merge with a **`@mergifyio queue`** comment or the UI
  **Merge** button. Only the queue runs the batch-only checks below.
- **CI tiers (#4660).** The `tier` step in `ci.yml` decides; `scripts/ci-tiers.test.mjs`
  pins it.

  | Run | Jobs |
  |---|---|
  | Ordinary draft | rustfmt, `server (clippy)`, `server (build test archive)`, the always-on guards |
  | Ready PR | Full suite (change-gated) |
  | Mergify batch draft (`mergify/merge-queue/*`) | Full suite, upgrade harness (path-gated, blocks), live Camunda parity (path-gated, does not block) |
  | Push to `main` | Full suite; live Camunda parity (path-gated) |

  A draft's skipped jobs cannot allow a merge: only a full run posts the required
  `merge-gates (CI job classification)` check. The draft run posts
  `merge-gates (draft, quick checks only)` instead, so the required check stays
  "Expected" from the draft run, through marking the PR ready, until the full run
  on that head passes. To make a new job run on drafts, gate it on a `quick_*`
  output of `changes` and add it to the `needs` of `merge-gates`.
- **Server tests run in shards (#4882).** `server-test` runs the one build archive
  in `matrix.shard` jobs (`cargo nextest run --partition slice:i/N`). `server
  (clippy + test)` fails unless every shard passed and their test lists cover the
  full list exactly once (`scripts/nextest-shards.mjs`). When a shard nears 25
  minutes, append a number to the matrix; do not raise the 40 minute step limit.
- **Upgrade harness and live Camunda parity do not run on ordinary PRs.** To run
  one early, add the **`ci:upgrade-harness`** or **`ci:parity-camunda`** label
  before marking the PR ready (or close and reopen it); their path filters still
  apply. A labelled PR is blocked by a failing upgrade harness. `.mergify.yml`
  sets `merge_conditions` so that Mergify always validates in a batch; without it,
  an up-to-date PR would merge directly and skip the harness.
- **Do not use `workflow_dispatch` as the merge finalizer** — its runs do NOT
  satisfy branch-protection required status checks (GitHub only counts the PR's
  own push/pull_request check suite). If a PR wasn't opened as a draft, produce
  the head run instead by **closing and reopening it** (`gh pr close <n> && gh pr
  reopen <n>` → `reopened` event). Symptom of getting this wrong: Mergify enters
  the queue, validates the batch, then dequeues with "N of N required status
  checks are expected". Nothing merges on its own.
- **macOS determinism cells are not run on ordinary PR runs** (#3149): macOS
  runners are the CI bottleneck. The `determinism-cell` matrix schedules its
  `macos-15` legs only on Mergify batch drafts (`pull_request` runs on
  `mergify/merge-queue/*` heads), push to `main`, `merge_group` and
  `workflow_dispatch`; elsewhere the legs are absent from the matrix (not
  skipped), and the required `determinism (seed/profile/platform/previous-release)`
  aggregate compares the Linux digests only. Every batch still proves macOS
  before merge. For a platform-sensitive change, opt a PR in with the
  **`ci:macos`** label; CI does not re-run on label changes, so add it before
  marking the PR ready (or close and reopen it).
- Because a PR stays open until merged, it is **safe to push follow-up commits**
  to an open PR (address review feedback, fix CI, iterate) before you merge it.
- Still keep each PR focused: land unrelated scope in its own PR rather than
  piling it onto an open one.
- Do not merge a branch you know to be in a broken intermediate state; merge only
  when the change is complete and correct.

### Converge Copilot review before merging

Every PR must be driven to **review convergence** before it is merged — use the
`pr-copilot-review-loop` skill (the "review convergence" loop) to do this:

- After opening a PR (and after each round of fixes), **re-request the GitHub
  Copilot review** and wait for its verdict.
- Triage and address each Copilot comment (fix, silently apply nitpicks, or push
  back with evidence on false positives), reply in-thread, then **re-request the
  review again**.
- **Keep looping** until Copilot's review comes back with **no actionable
  comments** — its PR-level summary reports nothing new (Copilot reviews are
  `COMMENTED`, never `APPROVED`, so the summary body is the verdict) — or the
  Copilot review is **exhausted** (it reiterates a point already addressed or
  pushed back on; two rounds of the same substantive point = converged).
- At convergence, **rebase the PR if it is behind `main`, resolve any conflicts
  and review threads**, then produce a fresh head CI run via a `pull_request`
  event — **mark a draft PR ready** (`gh pr ready <n>`) or **close+reopen** it —
  wait for green, and **merge** (UI button or `@mergifyio queue`).
- Stop early and sync with the user only if a comment genuinely **needs their
  input** (a design/product tradeoff you can't decide) — after resolving
  everything else in the round.

## Two web surfaces: the public site vs. the in-app console

There are **two** distinct HTML surfaces in this repo. Don't confuse them — a
change to one does **not** appear on the other.

1. **The public marketing/docs site — [`nanobpm.io`](https://nanobpm.io).**
   - Source: `website/`. Generated by `website/build.mjs` into `website/_site`
     and deployed to **GitHub Pages** by `.github/workflows/pages.yml` (on push
     to `main` touching `website/**`, `docs/**`, `USERGUIDE.md`, the schema
     sources, etc.).
   - Pages: landing `/` (`homePage()`), **`/architecture/`** (`architectureHtml()`
     — the *"One stack, four layers"* positioning page; its `ARCH_LAYERS` array is
     the single source of truth for the layer diagram + detail), `/demo/` (the
     Bojtos in-browser WASM demo), `/docs/` (rendered from `USERGUIDE.md` +
     `docs/*.md` via `console/scripts/build-docs.mjs`), `/whitepaper/`, and
     `/schemas/` (published JSON Schemas / OpenAPI). The shared header is
     `siteNav()` in `build.mjs`.
   - **This is where product positioning / "where Nano fits in the stack" lives.**
     Edit `architectureHtml()` (and its `ARCH_LAYERS`) rather than adding a new
     page, unless a genuinely separate page is wanted.

2. **The in-app console served by the gateway binary** (a running node at
   `:8080`). Self-contained pages under `server/src/console/*.html`, each
   `include_str!`'d and routed in `server/src/console/mod.rs`: `/`
   (`landing.html`), `/features`, `/optimization`, `/stack`, plus the `/console`
   SPA, `/swagger`, `/docs`. These ship *inside* the binary and are only visible
   on a running node — **not** on nanobpm.io.

**The landscape positioning table is shared, not duplicated.** The "Where Nano
sits in the landscape" comparison table appears on *both* surfaces (public
`/architecture#landscape` and the console `/stack` page), so it has a single
source of truth: `website/data/landscape.json`. `website/build.mjs` renders it
into `/architecture` **and** writes `server/src/console/landscape.gen.html`, a
checked-in derived artifact the server splices into `stack.html` at the
`<!--LANDSCAPE_TABLE-->` marker (`STACK_PAGE` in `mod.rs`). Edit the JSON, then
run `node website/build.mjs` to regenerate — never hand-edit either rendered
table. The `schemas` CI job runs the build and `git diff --exit-code`s the
artifact, so a forgotten regeneration fails the build instead of shipping drift.
