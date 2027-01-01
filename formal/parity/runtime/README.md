# Two-backend runtime parity runner

Slice 5 of the differential runtime for [#1240] (part of [#1224]). Implements
[#1260].

One scenario **driver**, two **backends**:

- **nano** — the `engine-wasm` read-model `TestEngine`, in-process (no Docker).
  It runs every command to BPMN run-to-completion (RTC) quiescence
  synchronously, so nano needs no timing serialisation and is deterministic by
  construction. It exposes the full event stream, so it authoritatively reports
  every observation field and doubles as the always-on **reference oracle**
  (each scenario's `expect` block is checked against nano).
- **camunda** — a live **Camunda 8** reached over the **Camunda v2 REST API**
  (c8run, Testcontainers, or a service container). A real client, never a stub.

The driver plays an identical scenario against a backend and normalises the
outcome into a shared observation vocabulary. When both backends run, the
**differential oracle** asserts they are identical on the fields both expose.

## Product rule (why "identical", not "close")

Nano is a strict superset of Camunda 8: on Camunda's surface there is **no
tolerated divergence** — a difference is a Nano defect. And there are **no
retries**: a nondeterministic scenario is a *driver* defect to root-cause, not to
paper over.

## Layout

```
formal/parity/runtime/
  observation.mjs      shared observation vocabulary + differential/expect oracles
  nano-backend.mjs     engine-wasm TestEngine adapter (reference, always on)
  camunda-backend.mjs  Camunda v2 REST adapter (live C8; real, skip-tolerant)
  driver.mjs           scenario loader + step dispatcher (serialised, no retries)
  run.mjs              CLI: --backend nano|camunda|both  --corpus DIR
  driver.test.mjs      node --test: nano corpus + oracle logic (no Docker)
  corpus/<name>/        seed scenarios: process.bpmn (+DI) + scenario.json
```

## Scenario format

`corpus/<name>/scenario.json`:

```json
{
  "name": "linear-service-task",
  "bpmn": "process.bpmn",
  "processId": "parity-linear",
  "variables": {},
  "steps": [
    { "op": "activateAndComplete", "jobType": "work", "variables": { "result": "done" } }
  ],
  "expect": { "completed": true, "variables": { "result": "done" } }
}
```

Step ops (each fully settles before the next — this is the timing
serialisation): `activateAndComplete`, `correlateMessage`, `broadcastSignal`,
`advanceTime`. An `activateAndComplete` step may pin the number of jobs it
activates with `expectJobs` (#1971). A run that activates a different number
fails on every backend.

By default the observed instance is created through a none start
(`createInstance`). A scenario that declares a `start` instead creates it
through a **message start event** (#1971):

```json
"start": { "op": "publishMessage", "name": "M", "correlationKey": "k",
           "variables": { "order": 1 }, "timeToLive": 600000 }
```

The publication is sent as given (TTL and optional `messageId`, as in
`publishMessage`). The observed instance is the first instance of `processId`
that it starts, and the instance's variables come from the publication, so
such a scenario has no top-level `variables`. Nano reads the instance key from
its event stream. Camunda learns it from the first activated job. Because there
is no `awaitCompletion` create, the Camunda adapter then reads the end state and
the root-scope variables from the v2 query API (`GET /process-instances/{key}`,
`POST /variables/search`). The daily container has H2 secondary storage for
that, and the adapter waits, bounded, for the exporter to catch up.
`message-start-buffered` is the seed scenario. Zeebe's rule of one active
instance per message-start correlation key is a known Nano defect,
tracked with its red scenario in
[#2137](https://github.com/nanobpm/nano-bpm/issues/2137). Every BPMN carries DI (repo rule: all BPMN models need DI for
human rendering).

Every BPMN must also be valid against the BPMN schema, or Camunda refuses to
deploy it. The usual mistake is element order: artifacts (`association`,
`textAnnotation`) come after **all** flow elements of their scope. Nano's parser
does not check this. `node formal/parity/schema/check-schema.mjs` does, without a
Camunda, and the required `formal (tlc)` job runs it over every model under
`formal/`. It needs a JDK, and downloads the pinned model jars on first use.

The seed corpus is a small MC-derived sample — a linear service task, an
exclusive-gateway route, and a parallel diamond — enough to exercise the spine —
plus three timer-cycle scenarios (#1916; Zeebe `timeCycle` semantics from #1878):
`timer-cycle-cron` (Spring cron steps, ranges, `L`, `W`, `#`, macros),
`timer-cycle-iso-start` (`R<n>/<start>/<period>` incl. offsets and calendar
periods) and `timer-cycle-feel` (FEEL `cycle()`), each a service task with
non-interrupting cycle boundary timers fired by `advanceTime` from the epoch.
Six message-buffering scenarios (#1969; Zeebe `timeToLive` / `messageId`
semantics from #1874) use `publishMessage` with an explicit `timeToLive` (ms),
optional `messageId` and `expectRejected` (the publish must be refused — Zeebe's
`ALREADY_EXISTS`). Such a publication is sent as given on both backends, with no
`settled` barrier: `message-buffered-before-subscription`,
`message-ttl-zero-not-buffered`, `message-buffered-dedup-message-id`,
`message-buffered-non-interrupting-boundary-drain` (several buffered messages
drained in publish order), `message-buffered-interrupting-boundary-one` (exactly
one taken) and `message-buffered-expired` (nano-only: it advances the clock).
`inclusive-join-timer-tick-per-trigger` (#2024) is the one tick scenario that
also runs on live Camunda: one tick fires a timer catch and an interrupting
timer boundary whose tokens both reach an inclusive join, and the `fires`
variable counts the join's firings. Zeebe drains each TIMER TRIGGER's
follow-ups before the next, so the first arrival is held by the still-live
path and the join fires **once** (confirmed on `camunda/camunda:8.10.11`). It
declares its readiness barrier in `timersArmedBy` (a job activated in the
creation batch that arms both timers, completed before the tick).
Two ad-hoc sub-process scenarios (#633) cover compensation of dynamically
activated tools: `adhoc-compensation-after-completion` (a throw in the enclosing
scope undoes every tool of the completed container, including the start of a path
that ends in a non-compensable tool) and `adhoc-compensation-inside-path` (a throw
on a tool's own path undoes only that path).
The **single-source corpus generator** ([#1258], `formal/corpus/`) has since
landed; wiring this runner to its output (pointing `--corpus` at the generated
directory) is a follow-up, with the scenario schema above as the contract.

## Observation vocabulary

The spec vocabulary may only use what **both** engines expose. A bare Camunda 8
gateway (no Elasticsearch / secondary storage) exposes, over v2 REST, only
process **completion** and the final process **variables** (via
`createProcessInstance` with `awaitCompletion`). Nano additionally exposes the
full element-instance history (`completedElements`), taken `sequenceFlows`,
`jobsCreated`, and `incidents` through its event stream.

Each backend declares which fields it can `provide`. The differential oracle
compares only the **intersection** — the honest Camunda-surface contract
(`completed` + `variables` today) — while the per-scenario `expect` block pins
the richer element/flow multiset against nano. Extending the Camunda side to the
richer fields needs the v2 **query** API (secondary storage) and is future work
(see below).

## Running locally

```sh
# nano only (no runtime needed):
node formal/parity/runtime/run.mjs --backend nano

# both backends against a live Camunda 8:
CAMUNDA_REST_ADDRESS=http://localhost:8080/v2 \
  node formal/parity/runtime/run.mjs --backend both

# unit tests (nano + oracle logic):
node --test formal/parity/runtime/*.test.mjs
```

A failing scenario, including one an engine refuses to deploy, does not stop the
run. The remaining scenarios still run, all failures are listed at the end, and
the exit code is non-zero. Only a failed backend cleanup stops the run, because
later scenarios would no longer be isolated. On Camunda that includes a scenario
that failed after its start when the runner cannot confirm that its instance is
gone, for example because no job was activated and the instance key is unknown.

Env for the Camunda backend: `CAMUNDA_REST_ADDRESS` (required to run it — unset
⇒ skip-tolerant skip), optional `CAMUNDA_AUTH_TOKEN` (Bearer) or
`CAMUNDA_BASIC_AUTH` (`user:pass`).

## CI

The `parity-runtime (two-backend)` job in `.github/workflows/ci.yml` is a
**distinct** block from the `formal (tlc)` job and is **change-gated** (the
`parityruntime` paths filter) and **non-required** — it is deliberately *not* in
branch protection or `.mergify.yml`, so a skip or an absent Camunda runtime never
blocks a sibling PR. It always runs the nano half and the oracle unit tests; the
live Camunda 8 step runs only when the `RUN_CAMUNDA_PARITY` repo variable is
`true`. The live differential itself runs daily in its own workflow (below).

## Live Camunda 8 differential (daily)

The live differential runs **daily** (and on demand, on merge batches that
touch its inputs, and on PRs labelled `ci:parity-camunda`) in [`.github/workflows/parity-camunda-daily.yml`][wf] (#1408). It is a
report, not a merge gate. Each run:

1. resolves the Camunda image **from the Zeebe pin**: `camunda-image.mjs` maps
   `zeebe.ref` in `formal/parity/zeebe-surface.json` (e.g. `stable/8.10`) to the
   highest released `camunda/camunda:8.10.N`, so the runtime we diff against
   cannot drift from the sources the parity matrix was extracted from;
2. starts a **dedicated, throwaway** container with `start-camunda.sh`
   (controlled clock, H2 in-memory secondary storage, unprotected API) and
   waits for a healthy partition leader;
3. runs `run.mjs --backend both --require-camunda`. `--require-camunda` turns
   the usual Camunda skip into a failure, so the job can never be a green run
   that compared nothing.

The same job also runs `camunda-observation.live.test.mjs` (#2143), an
integration test of the Camunda adapter's message-start observation path against
the live runtime: root resolution when the first activated job belongs to a
called child, and final-variable readiness (variables are reported only after the
root completed). Its fixtures are in `live/`. Without `CAMUNDA_REST_ADDRESS` it
skips; the daily job sets `CAMUNDA_LIVE_REQUIRED=1` so it cannot skip there.

It also runs `job-priority.live.test.mjs` (#4663): job priority resolution,
activation order, and single and batch updates. The scenario is data
(`live/job-priority.json`), and `server/tests/job_priority_e2e.rs` runs the same
data against the real Nano server on every PR. Set `NANO_REST_ADDRESS` to run
the file against a Nano server directly.

It also runs `history-search.live.test.mjs` (#4594): searches over active,
completed and terminated instances, whole and page by page. The scenario is data
(`live/history-search.json`), and `server/tests/history_split_e2e.rs` runs the
same data over REST against the real Nano server with separate history files on
every PR.

Run it locally the same way:

```bash
formal/parity/runtime/start-camunda.sh "" 18080
CAMUNDA_REST_ADDRESS=http://localhost:18080 \
  node formal/parity/runtime/run.mjs --backend both --require-camunda
docker rm -f parity-camunda
```

The per-PR `parity-runtime` job in `ci.yml` stays nano-only by default. Its
optional `RUN_CAMUNDA_PARITY` step points at an externally provisioned runtime;
that runtime **must be dedicated to the parity runner** (each run pins the
cluster-global clock and activates jobs by type), and the job's `concurrency`
group serialises parity runs while the step is on.

To extend the differential to element-instance history / sequence flows /
incidents, wire the v2 query API (the container already has H2 secondary
storage) into `camunda-backend.mjs`'s `provides` + `observe`.

[wf]: ../../../.github/workflows/parity-camunda-daily.yml

[#1224]: https://github.com/nanobpm/nano-bpm/issues/1224
[#1240]: https://github.com/nanobpm/nano-bpm/issues/1240
[#1258]: https://github.com/nanobpm/nano-bpm/issues/1258
[#1260]: https://github.com/nanobpm/nano-bpm/issues/1260
