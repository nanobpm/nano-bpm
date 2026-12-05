import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { collectRecentRuns, startupFailures, usesForbiddenTrigger } from "./workflow-startup-guard.mjs";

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
  assert.doesNotMatch(src, /created=/, "a created filter caps the search at 1,000 runs");
  assert.match(src, /node scripts\/workflow-startup-guard\.mjs "\$since"/);
});

test("collectRecentRuns pages past 1,000 runs until it reaches `since`", async () => {
  const base = Date.parse("2026-12-05T00:00:00Z");
  // 2,500 runs, one per minute, newest first.
  const all = Array.from({ length: 2500 }, (_, i) => ({
    id: i,
    created_at: new Date(base - i * 60_000).toISOString(),
  }));
  const pages = [];
  const fetchPage = async (n) => (pages.push(n), all.slice((n - 1) * 100, n * 100));
  const since = new Date(base - 1800 * 60_000).toISOString();
  const got = await collectRecentRuns(fetchPage, since);
  assert.equal(got.length, 1801);
  assert.equal(pages.at(-1), 19, "stops at the page that crosses `since`");
  assert.deepEqual(await collectRecentRuns(fetchPage, new Date(0).toISOString()), all);
  await assert.rejects(collectRecentRuns(fetchPage, "nope"));
});
