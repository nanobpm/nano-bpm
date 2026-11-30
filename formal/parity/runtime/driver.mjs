// Scenario driver for the two-backend parity runner (#1260).
//
// ONE driver, TWO backends: it plays an identical scenario (a deploy, a start,
// then an ordered list of steps) against any backend implementing the common
// interface (`nano-backend.mjs`, `camunda-backend.mjs`) and returns a normalised
// observation. Timing is serialised STEP BY STEP — each step fully settles
// before the next is issued — which is what makes the Zeebe side deterministic.
// There are no retries anywhere.

import { readFileSync } from "node:fs";
import { join } from "node:path";

/**
 * A scenario is a directory under the corpus containing a `scenario.json`:
 *
 *   {
 *     "name": "linear-service-task",
 *     "bpmn": "process.bpmn",         // resource next to scenario.json
 *     "processId": "Process_...",
 *     "variables": { },               // start variables (optional)
 *     "start": {                      // optional (#1971): start the observed
 *       "op": "publishMessage",       // instance through a message start event
 *       "name": "M", "correlationKey": "k", "variables": { },
 *       "timeToLive": 600000, "messageId": "m1"
 *     },                              // instead of createInstance (none start)
 *     "steps": [                      // ordered, serialised
 *       { "op": "activateAndComplete", "jobType": "a", "variables": { "a": 1 } },
 *       { "op": "activateAndComplete", "jobType": "a", "expectJobs": 1 },
 *       { "op": "completeOneJob", "jobType": "a", "variables": { "a": 1 } },
 *       { "op": "setVariables", "variables": { "route_G1": [["f2"]] } },
 *       { "op": "correlateMessage", "name": "M", "correlationKey": "k", "variables": {} },
 *       { "op": "publishMessage", "name": "M", "correlationKey": "k", "variables": {} },
 *       { "op": "publishMessage", "name": "M", "correlationKey": "k", "variables": {},
 *         "timeToLive": 60000, "messageId": "m1", "expectRejected": false },
 *       { "op": "broadcastSignal", "name": "S", "variables": {} },
 *       { "op": "advanceTime", "ms": 1000 },
 *       { "op": "cancelInstance" }
 *     ],
 *     "expect": { "completed": true, "variables": { }, "completedElements": { } }
 *   }
 */
export function loadScenario(dir) {
  const scenario = JSON.parse(readFileSync(join(dir, "scenario.json"), "utf8"));
  scenario.dir = dir;
  scenario.xml = readFileSync(join(dir, scenario.bpmn), "utf8");
  return scenario;
}

async function dispatchStep(backend, handle, step) {
  switch (step.op) {
    case "activateAndComplete": {
      const n = await backend.activateAndComplete(handle, step.jobType, step.variables ?? {});
      // `expectJobs` (#1971) pins how many jobs the step activates, so a run
      // with an extra instance or token fails on both backends alike.
      if (step.expectJobs != null && n !== step.expectJobs) {
        throw new Error(
          `activateAndComplete '${step.jobType}' activated ${n} job(s), expected ${step.expectJobs}`,
        );
      }
      return n;
    }
    case "completeOneJob":
      return backend.completeOneJob(handle, step.jobType, step.variables ?? {});
    case "setVariables":
      return backend.setVariables(handle, step.variables ?? {});
    case "correlateMessage":
      return backend.correlateMessage(
        handle,
        step.name,
        step.correlationKey,
        step.variables ?? {},
      );
    case "publishMessage":
      return backend.publishMessage(
        handle,
        step.name,
        step.correlationKey,
        step.variables ?? {},
        step.settled,
        {
          timeToLive: step.timeToLive,
          messageId: step.messageId,
          expectRejected: step.expectRejected === true,
        },
      );
    case "broadcastSignal":
      return backend.broadcastSignal(handle, step.name, step.variables ?? {});
    case "advanceTime":
      return backend.advanceTime(handle, step.ms);
    case "cancelInstance":
      return backend.cancelInstance(handle);
    default:
      throw new Error(`unknown scenario step op: ${JSON.stringify(step.op)}`);
  }
}

/**
 * Create the observed instance: a none start (`createInstance`) by default, or
 * — when the scenario declares `start` (#1971) — a message publication that a
 * message start event correlates. A message-start scenario carries its
 * variables on the publication, so a top-level `variables` is a malformed
 * scenario.
 */
export async function startInstance(backend, scenario) {
  const start = scenario.start;
  if (start == null) return backend.start(scenario.processId, scenario.variables ?? {});
  if (start.op !== "publishMessage") {
    throw new Error(`unknown scenario start op: ${JSON.stringify(start.op)}`);
  }
  if (scenario.variables != null) {
    throw new Error("a message-start scenario carries its variables on the start publication");
  }
  return backend.startByMessage(scenario.processId, start);
}

/**
 * Run one scenario against one backend, returning its normalised observation.
 * The backend is reset first so a shared/in-process engine starts clean.
 */
export async function runScenario(backend, scenario) {
  await backend.reset();
  await backend.deploy(scenario.xml);
  const handle = await startInstance(backend, scenario);
  for (const step of scenario.steps ?? []) {
    await dispatchStep(backend, handle, step);
  }
  return backend.observe(handle);
}
