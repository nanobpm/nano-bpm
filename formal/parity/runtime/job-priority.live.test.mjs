// Live job-priority parity (#4663): resolution, activation order and updates of
// `zeebe:jobPriorityDefinition`, driven over the v2 REST API.
//
// The scenario is data (live/job-priority.json). This file runs it against the
// pinned Camunda runtime; `server/tests/job_priority_e2e.rs` runs the same data
// against the real Nano server on every PR. Set NANO_REST_ADDRESS to run this
// file against a Nano server too.
//
// Skips without a runtime; CAMUNDA_LIVE_REQUIRED=1 (the daily lane) turns the
// Camunda skip into a failure. Deterministic: activation long-polls, and the
// only waits are bounded polls on exported (search) state. No retries.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const live = (name) => readFileSync(join(here, "live", name), "utf8");
const scenario = JSON.parse(live("job-priority.json"));
const template = live("job-priority.bpmn");

const RUNTIMES = {
  camunda: process.env.CAMUNDA_REST_ADDRESS,
  nano: process.env.NANO_REST_ADDRESS,
};
if (!RUNTIMES.camunda && process.env.CAMUNDA_LIVE_REQUIRED === "1") {
  throw new Error("CAMUNDA_LIVE_REQUIRED=1 but CAMUNDA_REST_ADDRESS is unset");
}

const EXPORT_DEADLINE_MS = 30_000;
const EXPORT_POLL_MS = 100;
const JOB_TIMEOUT_MS = 600_000;

const definition = (priority) =>
  priority == null ? "" : `<zeebe:jobPriorityDefinition priority="${priority}" />`;
const model = (id, jobType, { process, task }) =>
  template
    .replaceAll("PROCESS_ID", id)
    .replace("JOB_TYPE", jobType)
    .replace("<!--PROCESS_PRIORITY-->", definition(process))
    .replace("<!--TASK_PRIORITY-->", definition(task));

class Runtime {
  constructor(address) {
    this.base = `${address.replace(/\/$/, "")}/v2`;
  }

  async request(method, path, body) {
    const form = body instanceof FormData;
    const res = await fetch(this.base + path, {
      method,
      headers: form || !body ? {} : { "content-type": "application/json" },
      body: form ? body : body && JSON.stringify(body),
      signal: AbortSignal.timeout(EXPORT_DEADLINE_MS),
    });
    const text = await res.text();
    return { status: res.status, body: text ? JSON.parse(text) : null };
  }

  async ok(method, path, body) {
    const res = await this.request(method, path, body);
    assert.ok(res.status < 300, `${method} ${path}: ${res.status} ${JSON.stringify(res.body)}`);
    return res.body;
  }

  deploy(name, xml) {
    const form = new FormData();
    form.append("resources", new Blob([xml]), `${name}.bpmn`);
    return this.request("POST", "/deployments", form);
  }

  async create(processDefinitionId) {
    const created = await this.ok("POST", "/process-instances", {
      processDefinitionId,
      variables: scenario.variables,
    });
    return String(created.processInstanceKey);
  }

  /** Activates ONE job and returns it. */
  async next(type) {
    const { jobs } = await this.ok("POST", "/jobs/activation", {
      type,
      worker: "job-priority",
      maxJobsToActivate: 1,
      timeout: JOB_TIMEOUT_MS,
      requestTimeout: 10_000,
    });
    assert.equal(jobs.length, 1, `a waiting job of ${type}`);
    return { ...jobs[0], instance: String(jobs[0].processInstanceKey) };
  }

  /** The exported job matching `filter`, once there is one. */
  async exported(filter) {
    const deadline = Date.now() + EXPORT_DEADLINE_MS;
    for (;;) {
      const { items } = await this.ok("POST", "/jobs/search", { filter });
      if (items.length > 0) return items[0];
      assert.ok(Date.now() < deadline, `no job exported for ${JSON.stringify(filter)}`);
      await new Promise((r) => setTimeout(r, EXPORT_POLL_MS));
    }
  }
}

for (const [name, address] of Object.entries(RUNTIMES)) {
  const skip = address ? false : `no live ${name} runtime configured`;

  test(`${name}: job priority resolution, activation order and updates`, { skip }, async () => {
    const rt = new Runtime(address);
    const run = `jp${Date.now()}`;
    const type = `${run}-work`;
    const processId = (id) => `${run}-${id}`;
    const expected = Object.fromEntries(scenario.processes.map((p) => [p.id, p.priority]));

    for (const p of scenario.processes) {
      const id = processId(p.id);
      const { status, body } = await rt.deploy(id, model(id, type, p));
      assert.equal(status, 200, `${p.id}: ${JSON.stringify(body)}`);
    }
    for (const bad of scenario.rejected) {
      for (const at of [{ process: bad }, { task: bad }]) {
        const { status } = await rt.deploy(`${run}-bad`, model(`${run}-bad`, type, at));
        assert.equal(status, 400, `priority ${JSON.stringify(at)} must be rejected`);
      }
    }

    // Order: highest priority first, then oldest first.
    const created = [];
    for (const id of scenario.createOrder) created.push(await rt.create(processId(id)));
    const served = [];
    for (const _ of created) served.push(await rt.next(type));
    assert.deepEqual(
      served.map((j) => [created.indexOf(j.instance), j.priority]),
      scenario.activationOrder.map((i) => [i, expected[scenario.createOrder[i]]]),
    );

    // A single update re-orders a waiting job.
    const unset = await rt.create(processId("unset"));
    const own = await rt.create(processId("own"));
    const { jobKey } = await rt.exported({ processInstanceKey: unset });
    await rt.ok("PATCH", `/jobs/${jobKey}`, { changeset: { priority: 500 } });
    let job = await rt.next(type);
    assert.deepEqual([job.instance, job.priority], [unset, 500]);

    // An update of an activated job is kept for its next activation.
    await rt.ok("PATCH", `/jobs/${jobKey}`, { changeset: { priority: -7 } });
    await rt.ok("POST", `/jobs/${jobKey}/failure`, { retries: 1 });
    job = await rt.next(type);
    assert.deepEqual([job.instance, job.priority], [own, 70]);
    job = await rt.next(type);
    assert.deepEqual([job.instance, job.priority], [unset, -7]);

    // A batch update applies to every selected job, and search sees it.
    const batched = await rt.create(processId("negative"));
    await rt.create(processId("own"));
    await rt.exported({ processInstanceKey: batched });
    await rt.ok("POST", "/jobs/batch-update", {
      filter: { processInstanceKey: batched },
      changeset: { priority: 90 },
    });
    const found = await rt.exported({ type, priority: { $eq: 90 } });
    assert.deepEqual([String(found.processInstanceKey), found.priority], [batched, 90]);
    job = await rt.next(type);
    assert.deepEqual([job.instance, job.priority], [batched, 90]);
  });
}
