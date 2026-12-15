import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { cronPeriodMs, parseCron, scheduleCrons, scheduledWorkflows, staleReason } from "./schedule-liveness.mjs";

const H = 3_600_000;
const wfDir = new URL("../.github/workflows/", import.meta.url);

test("cron periods: hourly, every 4h, daily, weekly", () => {
  assert.equal(cronPeriodMs(["17 * * * *"]), H);
  assert.equal(cronPeriodMs(["17 */4 * * *"]), 4 * H);
  assert.equal(cronPeriodMs(["43 3 * * *"]), 24 * H);
  assert.equal(cronPeriodMs(["17 5 * * 1"]), 7 * 24 * H);
  // No invented wrap-around gap for any weekday.
  for (let d = 0; d <= 6; d++) assert.equal(cronPeriodMs([`17 5 * * ${d}`]), 7 * 24 * H, `dow ${d}`);
  assert.equal(cronPeriodMs(["0 0 * * 0", "0 0 * * 3"]), 4 * 24 * H);
});

test("parseCron rejects syntax it does not understand", () => {
  assert.throws(() => parseCron("17 * * *"));
  assert.throws(() => parseCron("@hourly x x x x"));
  assert.throws(() => parseCron("61 * * * *"));
});

test("scheduleCrons reads every cron under on.schedule", () => {
  const src = 'on:\n  schedule:\n    - cron: "1 2 * * *"\n    # note\n    - cron: \'3 4 * * 1\'\n  workflow_dispatch:\n';
  assert.deepEqual(scheduleCrons(src), ["1 2 * * *", "3 4 * * 1"]);
  assert.deepEqual(scheduleCrons("on:\n  push:\n"), []);
});

// The #3179 incident, from the observed data: the hourly sweep merged at
// 16:11Z and had no schedule run 8h later.
test("a cron with no schedule run past 2x its period is stale (#3179)", () => {
  const w = { file: "dependabot-auto-queue.yml", crons: ["17 * * * *"] };
  const now = Date.parse("2026-12-15T00:00:00Z");
  assert.match(staleReason(w, { lastRunAt: null, changedAt: "2026-12-14T16:11:23Z", now }), /no schedule run/);
  assert.match(
    staleReason(w, { lastRunAt: "2026-12-14T20:17:00Z", changedAt: "2026-12-14T16:11:23Z", now }),
    /last schedule run/,
  );
  assert.equal(staleReason(w, { lastRunAt: "2026-12-14T23:17:00Z", changedAt: "2026-12-14T16:11:23Z", now }), null);
  // A freshly changed file has its window to fire first.
  assert.equal(staleReason(w, { lastRunAt: null, changedAt: "2026-12-14T23:30:00Z", now }), null);
});

test("every scheduled workflow's crons parse and fire", () => {
  const ws = scheduledWorkflows(wfDir);
  assert.ok(ws.length > 0);
  for (const w of ws) assert.ok(Number.isFinite(cronPeriodMs(w.crons)), w.file);
});

// #3179: dependabot-auto-queue.yml combined `schedule` with a busy
// `workflow_run` trigger and GitHub never fired its cron, while every
// workflow without a workflow_run trigger ran. A scheduled workflow must
// never also trigger on workflow_run.
test("scheduled workflows never also trigger on workflow_run", () => {
  for (const { file } of scheduledWorkflows(wfDir)) {
    const src = readFileSync(new URL(file, wfDir), "utf8");
    const on = src.slice(src.search(/^on:/m), src.search(/^(permissions|jobs|concurrency|env):/m));
    const triggers = [...on.matchAll(/^ {2}([a-z_]+):/gm)].map((m) => m[1]).sort();
    assert.ok(triggers.includes("schedule"), `${file}: schedule trigger not found under on:`);
    assert.ok(!triggers.includes("workflow_run"), `${file} mixes schedule with workflow_run`);
  }
});

test("the startup guard workflow runs the liveness check daily", () => {
  const wf = readFileSync(new URL("workflow-startup-guard.yml", wfDir), "utf8");
  assert.match(wf, /node scripts\/schedule-liveness\.mjs/);
});
