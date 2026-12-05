import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { startupFailures, usesForbiddenTrigger } from "./workflow-startup-guard.mjs";

const wfDir = new URL("../.github/workflows/", import.meta.url);
const workflows = readdirSync(wfDir)
  .filter((f) => /\.ya?ml$/.test(f))
  .map((f) => [f, readFileSync(new URL(f, wfDir), "utf8")]);

test("startupFailures reports startup_failure runs grouped per workflow", () => {
  const runs = [
    { path: ".github/workflows/a.yml", event: "pull_request", conclusion: "success", html_url: "u0" },
    { path: ".github/workflows/b.yml", event: "pull_request_target", conclusion: "startup_failure", html_url: "u1" },
    { path: ".github/workflows/b.yml", event: "pull_request_target", conclusion: "startup_failure", html_url: "u2" },
    { path: ".github/workflows/c.yml", event: "push", conclusion: "failure", html_url: "u3" },
  ];
  assert.deepEqual(startupFailures(runs), [
    { workflow: ".github/workflows/b.yml", event: "pull_request_target", url: "u1", count: 2 },
  ]);
  assert.deepEqual(startupFailures(runs.filter((r) => r.conclusion !== "startup_failure")), []);
});

test("no workflow uses pull_request_target (#2505)", () => {
  // GitHub restricts `pull_request_target` on public repositories by default:
  // every run ends in startup_failure before a job starts, silently.
  for (const [f, src] of workflows)
    assert.ok(
      !usesForbiddenTrigger(src),
      `${f} uses pull_request_target, which this public repo's Actions policy rejects`,
    );
});

test("usesForbiddenTrigger catches every trigger spelling, ignores comments", () => {
  for (const src of [
    "on:\n  pull_request_target:\n",
    "'on':\n  'pull_request_target':\n",
    '"on":\n  "pull_request_target": {}\n',
    "on: pull_request_target\n",
    "on: [push, pull_request_target]\n",
    "on: { pull_request_target: { types: [opened] } }\n",
    "on:\n  - push\n  - 'pull_request_target'\n",
  ])
    assert.equal(usesForbiddenTrigger(src), true, src);
  for (const src of [
    "# pull_request_target is restricted\non:\n  pull_request:\n",
    "on:\n  pull_request: # not pull_request_target\n",
  ])
    assert.equal(usesForbiddenTrigger(src), false, src);
});

test("Dependabot signal run is a block scalar so `#` is not a YAML comment", () => {
  const src = readFileSync(new URL("dependabot-push.yml", wfDir), "utf8");
  assert.match(src, /run: \|\n\s+echo "Dependabot pushed \$HEAD_SHA to PR #\$PR_NUMBER"/);
});

test("the scheduled guard runs daily and feeds recent runs to the script", () => {
  const src = readFileSync(new URL("workflow-startup-guard.yml", wfDir), "utf8");
  assert.match(src, /schedule:/);
  assert.match(src, /workflow_dispatch:/);
  assert.match(src, /actions\/runs\?created=/);
  assert.match(src, /node scripts\/workflow-startup-guard\.mjs runs\.json/);
});
