// Live integration test for the Camunda observation path of message-start
// instances (#2143, follow-up to #1971 / https://github.com/nanobpm/nano-bpm/pull/2138).
//
// The driver tests (driver.test.mjs) check `CamundaBackend.startByMessage` and
// its query-API observation against a MOCK server. This file runs the same
// adapter against the REAL pinned Camunda runtime (start-camunda.sh: the Zeebe
// pin's camunda/camunda image, H2 secondary storage) and checks the two
// properties the mocks cannot prove:
//
//   1. message-start ROOT RESOLUTION — the first job the scenario activates
//      belongs to a called CHILD instance, so the adapter must walk the child's
//      real `rootProcessInstanceKey` / `parentProcessInstanceKey` to the
//      message-started root and observe that root's state and variables;
//   2. FINAL-VARIABLE READINESS — variables are reported only once the root has
//      COMPLETED: while it is still ACTIVE the observation is
//      `completed: false` with `variables` unobserved, and after completion the
//      observed variables include the value written by the LAST job.
//
// Deterministic: no sleeps. Job activation long-polls, and the adapter's
// exporter wait is a bounded poll on the query state (QUERY_SETTLE_TIMEOUT_MS).
// No retries.
//
// Skip-tolerant like the rest of the runner: without `CAMUNDA_REST_ADDRESS` the
// tests skip (the per-PR `parity-runtime` job runs `*.test.mjs` without a
// runtime). The daily live lane (parity-camunda-daily.yml) sets
// `CAMUNDA_LIVE_REQUIRED=1`, which turns that skip into a failure so the lane
// can never be green without having exercised the runtime.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";

import { CamundaBackend } from "./camunda-backend.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const fixture = (name) => readFileSync(join(here, "live", name), "utf8");

const address = process.env.CAMUNDA_REST_ADDRESS;
const required = process.env.CAMUNDA_LIVE_REQUIRED === "1";

if (!address && required) {
  throw new Error(
    "CAMUNDA_LIVE_REQUIRED=1 but CAMUNDA_REST_ADDRESS is unset: the live " +
      "observation tests must run, not skip",
  );
}
const skip = address ? false : "CAMUNDA_REST_ADDRESS unset (no live Camunda runtime)";

let backend;

before(async () => {
  if (skip) return;
  backend = new CamundaBackend({
    address,
    token: process.env.CAMUNDA_AUTH_TOKEN,
    basicAuth: process.env.CAMUNDA_BASIC_AUTH,
  });
  // A configured but unreachable runtime is a failure here, never a skip.
  assert.equal(await backend.ping(), true, `Camunda at ${address} is unreachable`);
});

after(async () => {
  // Cancels any instance a failed test left running and resets the clock.
  if (backend) await backend.close();
});

// Read a process instance from the query API. The query side is eventually
// consistent with the broker, so a 404 (not exported yet) is polled for, with a
// bounded deadline; any other status fails at once.
const EXPORT_DEADLINE_MS = 30_000;
const EXPORT_POLL_MS = 100;
async function rootState(key) {
  const deadline = Date.now() + EXPORT_DEADLINE_MS;
  for (;;) {
    const res = await fetch(`${backend.base}/process-instances/${key}`, {
      headers: backend.headers(),
      signal: AbortSignal.timeout(EXPORT_DEADLINE_MS),
    });
    if (res.status === 404 && Date.now() < deadline) {
      await res.text();
      await new Promise((r) => setTimeout(r, EXPORT_POLL_MS));
      continue;
    }
    assert.equal(res.status, 200, `GET process instance ${key}: HTTP ${res.status}`);
    return res.json();
  }
}

test("message-start root resolution: a child's first job resolves to the message-started root", { skip }, async () => {
  await backend.reset();
  await backend.deploy(fixture("child.bpmn"));
  await backend.deploy(fixture("root.bpmn"));
  const handle = await backend.startByMessage("parity-live-obs-root", {
    name: "parity-live-obs-root-start",
    correlationKey: "parity-live-obs-root",
    timeToLive: 600_000,
    variables: { order: 7 },
  });

  // The FIRST learned key is the called child's (its job is the first one).
  assert.equal(await backend.activateAndComplete(handle, "live-obs-child-job", { childResult: "c" }), 1);
  const [childKey] = [...handle.instanceKeys];
  const child = await rootState(childKey);
  assert.equal(child.processDefinitionId, "parity-live-obs-child");

  assert.equal(await backend.activateAndComplete(handle, "live-obs-root-tail", { tail: true }), 1);

  const obs = await backend.observe(handle);
  assert.equal(obs.completed, true);
  // Root-scope variables of the ROOT: the start publication's, the child's
  // propagated output and the tail job's. A mis-resolved observation (the
  // child's scope) would lack `tail` and `order`.
  assert.deepEqual(obs.variables, { order: 7, childResult: "c", tail: true });

  // The adapter resolved and retained the real root key, distinct from the child.
  const rootKeys = [];
  for (const k of handle.instanceKeys) {
    const pi = await rootState(k);
    if (pi.processDefinitionId === "parity-live-obs-root") rootKeys.push(k);
  }
  assert.equal(rootKeys.length, 1, "exactly one root instance of the message-started process");
  assert.notEqual(rootKeys[0], childKey);
  assert.equal(String(child.rootProcessInstanceKey ?? child.parentProcessInstanceKey), rootKeys[0]);
  assert.equal((await rootState(rootKeys[0])).state, "COMPLETED");
  await backend.reset();
});

test("final-variable readiness: variables are observed only after the instance completed", { skip }, async () => {
  await backend.reset();
  await backend.deploy(fixture("readiness.bpmn"));
  const handle = await backend.startByMessage("parity-live-obs-ready", {
    name: "parity-live-obs-ready-start",
    correlationKey: "parity-live-obs-ready",
    timeToLive: 600_000,
    variables: { order: 1 },
  });
  assert.equal(await backend.activateAndComplete(handle, "live-obs-ready-a", { a: 1 }), 1);

  // Still waiting on B: the observation must not report variables. The
  // adapter's wait for a non-ACTIVE state is bounded, then reports ACTIVE.
  const mid = await backend.observe(handle);
  assert.equal(mid.completed, false);
  assert.deepEqual(mid.unobserved, ["variables"]);
  assert.deepEqual(mid.variables, {});

  assert.equal(await backend.activateAndComplete(handle, "live-obs-ready-b", { b: 2 }), 1);
  const done = await backend.observe(handle);
  assert.equal(done.completed, true);
  assert.equal(done.unobserved, undefined);
  // `b` is written by the last job, just before the end event: it is present
  // only if the variables were read after the completion was exported.
  assert.deepEqual(done.variables, { order: 1, a: 1, b: 2 });
  await backend.reset();
});
