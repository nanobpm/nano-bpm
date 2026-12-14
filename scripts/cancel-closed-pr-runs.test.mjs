import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { selectRuns } from "./cancel-closed-pr-runs.mjs";

const REPO = "nanobpm/nano-bpm";
const pr = { repo: REPO, number: "42", headSha: "a".repeat(40), headBranch: "feat/x", defaultBranch: "main" };
let nextId = 1;
const run = (over = {}) => ({
  id: nextId++,
  name: "CI",
  event: "pull_request",
  status: "queued",
  head_sha: pr.headSha,
  head_branch: pr.headBranch,
  head_repository: { full_name: REPO },
  pull_requests: [{ number: 42 }],
  ...over,
});

test("selects the closed PR's queued and in-progress CI and publish runs", () => {
  const a = run();
  const b = run({ status: "in_progress", name: "Publish c8ctl binaries" });
  assert.deepEqual(selectRuns([a, b], pr), [a.id, b.id]);
});

test("never selects main, another PR, push runs, other workflows or finished runs", () => {
  const runs = [
    run({ head_branch: "main", pull_requests: [] }),
    run({ event: "push", pull_requests: [] }),
    run({ pull_requests: [{ number: 43 }] }),
    run({ pull_requests: [{ number: 43 }], head_branch: "feat/y" }),
    run({ name: "Dependency audit" }),
    run({ status: "completed" }),
    run({ head_repository: { full_name: "fork/nano-bpm" } }),
    run({ pull_requests: [], head_sha: "b".repeat(40), head_branch: "feat/other" }),
  ];
  assert.deepEqual(selectRuns(runs, pr), []);
});

test("a Mergify draft run (no linked PR) matches on head SHA or branch", () => {
  const draft = { repo: REPO, number: "99", headSha: "c".repeat(40), headBranch: "mergify/merge-queue/abc", defaultBranch: "main" };
  const bySha = run({ pull_requests: [], head_sha: draft.headSha, head_branch: "elsewhere" });
  const byBranch = run({ pull_requests: [], head_sha: "d".repeat(40), head_branch: draft.headBranch });
  assert.deepEqual(selectRuns([bySha, byBranch], draft), [bySha.id, byBranch.id]);
});

test("branch delete (no PR number, no SHA) selects only that branch's unlinked runs", () => {
  const del = { repo: REPO, number: "", headSha: "", headBranch: "mergify/merge-queue/abc", defaultBranch: "main" };
  const mine = run({ pull_requests: [], head_branch: del.headBranch });
  const linkedElsewhere = run({ head_branch: del.headBranch, pull_requests: [{ number: 7 }] });
  const other = run({ pull_requests: [], head_branch: "mergify/merge-queue/zzz" });
  assert.deepEqual(selectRuns([mine, linkedElsewhere, other], del), [mine.id]);
});

test("a PR whose head branch is the default branch never matches by branch", () => {
  const p = { ...pr, headBranch: "main", headSha: "" };
  assert.deepEqual(selectRuns([run({ pull_requests: [], head_branch: "main" })], p), []);
});

test("the workflow is privilege-minimal and never runs PR code", () => {
  const wf = readFileSync(new URL("../.github/workflows/cancel-closed-pr-runs.yml", import.meta.url), "utf8");
  assert.match(wf, /pull_request:\n\s+types: \[closed\]/);
  assert.doesNotMatch(wf, /pull_request_target/);
  assert.match(wf, /permissions:\n\s+actions: write\n/);
  assert.match(wf, /ref: \$\{\{ github\.event\.repository\.default_branch \}\}/);
});

test("a close/reopen never cancels runs started after the close (#3146 review)", () => {
  const closedAt = "2026-12-15T10:00:00Z";
  const before = run({ created_at: "2026-12-15T09:59:00Z" });
  const atClose = run({ created_at: closedAt });
  const after = run({ created_at: "2026-12-15T10:00:05Z" });
  const undated = run({ created_at: undefined });
  assert.deepEqual(selectRuns([before, atClose, after, undated], { ...pr, closedAt }), [before.id, atClose.id]);
  // An unparseable cutoff fails closed: nothing is selected.
  assert.deepEqual(selectRuns([before], { ...pr, closedAt: "garbage" }), []);
});

test("the workflow re-checks the PR is still closed and passes the close time", () => {
  const wf = readFileSync(new URL("../.github/workflows/cancel-closed-pr-runs.yml", import.meta.url), "utf8");
  assert.match(wf, /CLOSED_AT: \$\{\{ github\.event\.pull_request\.closed_at \}\}/);
  assert.match(wf, /pulls\/\$PR_NUMBER" --jq \.state/);
});

test("a run linked to the closed PR and another PR is never selected (#3147 review)", () => {
  const mixed = run({ pull_requests: [{ number: 42 }, { number: 43 }] });
  const mixedRev = run({ pull_requests: [{ number: 43 }, { number: 42 }] });
  assert.deepEqual(selectRuns([mixed, mixedRev], pr), []);
});
