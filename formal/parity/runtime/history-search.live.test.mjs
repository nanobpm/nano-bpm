// Live search parity over active, completed and terminated instances (#4594):
// what every client sees must not depend on where a store keeps an instance.
//
// The scenario is data (live/history-search.json). This file runs it against
// the pinned Camunda runtime; `server/tests/history_split_e2e.rs` runs the same
// data against the real Nano server with separate history files on every PR.
// Set NANO_REST_ADDRESS to run this file against a Nano server too.
//
// Skips without a runtime; CAMUNDA_LIVE_REQUIRED=1 (the daily lane) turns the
// Camunda skip into a failure. The only waits are bounded polls on exported
// (search) state. No retries.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const live = (name) => readFileSync(join(here, "live", name), "utf8");
const scenario = JSON.parse(live("history-search.json"));

const RUNTIMES = {
  camunda: process.env.CAMUNDA_REST_ADDRESS,
  nano: process.env.NANO_REST_ADDRESS,
};
if (!RUNTIMES.camunda && process.env.CAMUNDA_LIVE_REQUIRED === "1") {
  throw new Error("CAMUNDA_LIVE_REQUIRED=1 but CAMUNDA_REST_ADDRESS is unset");
}

const EXPORT_DEADLINE_MS = 30_000;
const EXPORT_POLL_MS = 100;

/** `$process` and `$instance:N` in a search body become this run's ids. */
function fill(value, process, instances) {
  if (Array.isArray(value)) return value.map((v) => fill(v, process, instances));
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [k, fill(v, process, instances)]),
    );
  }
  if (value === "$process") return process;
  if (typeof value === "string" && value.startsWith("$instance:")) {
    return instances[Number(value.slice("$instance:".length))];
  }
  return value;
}

for (const [name, address] of Object.entries(RUNTIMES)) {
  const skip = address ? false : `no live ${name} runtime configured`;

  test(`${name}: searches over active, completed and terminated instances`, { skip }, async () => {
    const base = `${address.replace(/\/$/, "")}/v2`;
    const post = async (path, body) => {
      const form = body instanceof FormData;
      const res = await fetch(base + path, {
        method: "POST",
        headers: form ? {} : { "content-type": "application/json" },
        body: form ? body : JSON.stringify(body),
        signal: AbortSignal.timeout(EXPORT_DEADLINE_MS),
      });
      const text = await res.text();
      assert.ok(res.status < 300, `${path}: ${res.status} ${text}`);
      return text ? JSON.parse(text) : null;
    };

    const process = `hs${Date.now()}`;
    const form = new FormData();
    const xml = live("job-priority.bpmn")
      .replaceAll("PROCESS_ID", process)
      .replace("JOB_TYPE", `${process}-work`);
    form.append("resources", new Blob([xml]), `${process}.bpmn`);
    await post("/deployments", form);

    const instances = [];
    for (const { order } of scenario.instances) {
      const created = await post("/process-instances", {
        processDefinitionId: process,
        variables: { order },
      });
      instances.push(String(created.processInstanceKey));
    }
    const ends = scenario.instances.map((i) => i.end);

    /** Every page of a search, projected to the fields the scenario names. */
    const walk = async ({ path, body, fields }, limit) => {
      const rows = [];
      let after;
      for (;;) {
        const { items, page } = await post(path, {
          ...fill(body, process, instances),
          page: after ? { limit, after } : { limit },
        });
        assert.ok(items.length <= limit);
        for (const item of items) {
          rows.push(
            fields.map((f) =>
              f === "processInstanceKey" ? instances.indexOf(String(item[f])) : item[f],
            ),
          );
        }
        if (items.length < limit || !page.endCursor) return rows;
        after = page.endCursor;
      }
    };
    const until = async (what, check) => {
      const deadline = Date.now() + EXPORT_DEADLINE_MS;
      while (!(await check())) {
        assert.ok(Date.now() < deadline, `not exported: ${what}`);
        await new Promise((r) => setTimeout(r, EXPORT_POLL_MS));
      }
    };

    // Jobs are found by search, so no waiting job is activated on the way and
    // the jobs of the active instances stay CREATED.
    const jobs = { path: "/jobs/search", body: { filter: { processDefinitionId: "$process" } } };
    await until("the jobs", async () => {
      return (await walk({ ...jobs, fields: ["jobKey"] }, 100)).length === instances.length;
    });
    for (const [index, key] of await walk(
      { ...jobs, fields: ["processInstanceKey", "jobKey"] },
      100,
    )) {
      if (ends[index] === "completed") await post(`/jobs/${key}/completion`, {});
      if (ends[index] === "terminated") {
        await post(`/process-instances/${instances[index]}/cancellation`, {});
      }
    }

    for (const search of scenario.searches) {
      let seen;
      await until(search.name, async () => {
        seen = await walk(search, 100);
        return JSON.stringify(seen) === JSON.stringify(search.expect);
      }).catch(() => assert.deepEqual(seen, search.expect, search.name));
      for (const limit of scenario.pageLimits) {
        assert.deepEqual(await walk(search, limit), search.expect, `${search.name}, by ${limit}`);
      }
    }
  });
}
