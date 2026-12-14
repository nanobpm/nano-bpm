# Identity and authorization differential (Nano vs a real Camunda 8.9+)

https://github.com/nanobpm/nano-bpm/issues/2707, part of the identity-parity plan
([ADR 0071](../../../docs/adr/0071-engine-identity-authorization-parity.md)).

The same identity and authorization scenarios are played over the v2 REST API
against Nano and a throwaway Camunda, both with Basic authentication and
authorizations enabled. Every compared step's **status code and response body**
must be identical after normalisation:

- key values (fields named `key` / `*Key`, or any 13–20 digit string) become
  `<key:N>`, numbered by first appearance in the scenario, so "the same key
  twice" still has to match "the same key twice";
- ISO-8601 timestamps become `<timestamp>`;
- the per-run unique suffix (`${run}`, used in every entity id so runs never
  collide) becomes `<run>`;
- object field order is ignored; a step may narrow the compared body to named
  top-level `fields` (for example only `items` of a search page).

A difference is a Nano defect, or a deviation that must be documented in
[`docs/camunda-compatibility.md`](../../../docs/camunda-compatibility.md). There
are no retries: a step that waits for Camunda's eventually consistent read model
says so with `until` (a bounded poll on a condition).

Every request has a deadline (`--request-timeout-ms`, default 30000, covering
the response body). A request that misses it, or fails at the network level,
ends that scenario with verdict `request-timeout` / `request-failed` — a
failure even for a pending scenario — and the run continues with the next
scenario, so one stalled backend request never costs the whole run's report.

## Layout

```
formal/parity/identity/
  scenarios.mjs                  the scenario registry + the coverage areas it must cover
  lib.mjs                        normalise / diff / play one scenario against one backend
  run.mjs                        CLI
  start-camunda.sh               throwaway Camunda (Basic, authorizations on, demo/demo admin)
  start-nano.sh                  Nano with the matching security config
  observe-defaults.mjs           reads camunda.security.* defaults from the running Camunda
  camunda-security-defaults.json the recorded defaults (source of the docs table)
  identity.test.mjs              unit tests (no Docker)
```

## Coverage

`COVERAGE` in `scenarios.mjs` lists the areas the issue requires: each built-in
role, direct grants, grants through a group, a role or a mapping rule, the `*`
wildcard, creating process instances, job operations, user-task grants by
property, search filtering, `/v2/authentication/me`, identity CRUD validation
errors, audit-log entries, and unauthenticated access. The registry check fails
if an area has no scenario. Completion is probed on its own: completing a job or
a user task without the grant (`job-completion-needs-grant`,
`user-task-completion-needs-grant`), and searches over a second, ungranted
process (`search-does-not-leak-across-processes`) must not return its instances,
definitions or counts.

Mapping rules apply to token claims, which Basic authentication does not carry,
so the mapping-rule scenario checks the entity wiring (rule, role assignment,
grant) rather than its effect on an OIDC caller.

`task-worker-activates-and-completes-a-job` proves the task-worker role's
permissions work end to end: a principal with only that role activates and
completes a job (and the instance reaches the next element), while a principal
without any role gets no job and cannot complete it.

## Pending scenarios

A scenario whose Nano side has not landed carries
`pending: { issues: [N, ...], reason }`. It still runs against Camunda (a setup
step failing there is a scenario defect and fails the run), but Nano is not
compared. With `--include-pending` the runner also plays it on Nano and prints
`READY <name>` when it already matches: then delete its `pending` marker in the
PR that lands the issue, so it is enforced from then on.

## Running it

Opt-in; it is not part of any unit-test run. Needs Docker and a Nano server
binary.

```sh
formal/parity/identity/start-camunda.sh            # :8080, management :9600
(cd server && cargo build --bin nanobpm-gateway-rest-server)
formal/parity/identity/start-nano.sh server/target/debug/nanobpm-gateway-rest-server 8090
CAMUNDA_REST_ADDRESS=http://localhost:8080 NANO_REST_ADDRESS=http://localhost:8090 \
  node formal/parity/identity/run.mjs --backend both --require --include-pending
node formal/parity/identity/observe-defaults.mjs   # camunda-security-library defaults
docker rm -f identity-camunda; kill "$(cat "${TMPDIR:-/tmp}/identity-nano/pid")"
```

`--backend camunda` validates new scenarios against Camunda alone. `--scenario
NAME` (repeatable) narrows the run; `--out FILE` writes the full JSON report.
Unit tests: `node --test formal/parity/identity/identity.test.mjs`.

CI: `.github/workflows/parity-identity-daily.yml` runs the differential and the
defaults check daily (and on dispatch); a pull request touching the harness
runs only the unit tests.

## Camunda security defaults

`camunda-security-defaults.json` records the `camunda.security.*` defaults that
live in `camunda-security-library` rather than in the REST spec (OIDC claim
names, scopes, multi-tenancy switches). `observe-defaults.mjs` compares them
with the running Camunda's `/actuator/configprops` and fails on drift;
`--update` rewrites the file with the observed values and stamps `observed`
with `CAMUNDA_IMAGE`. The table in `docs/camunda-compatibility.md` must match
the file (checked by the unit tests).
